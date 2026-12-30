package service

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// managerAddStuckRun stores a RUNNING (or PAUSED) run of the fixture's unit with n segments, the
// first `running` of them RUNNING and the rest STARTED, all on 127.0.0.1.
func managerAddStuckRun(t *testing.T, f *repairRunnerFixture, state core.RunState, n, running int) (core.RepairRun, []core.RepairSegment) {
	t.Helper()
	run, segs := enginetest.AddRunWithSegments(t, f.ctx.Storage, f.unit, n)
	now := f.ctx.Clock.Now()
	b := run.With().WithRunState(state).WithStartTime(now)
	if state == core.RunStatePaused {
		b = b.WithPauseTime(now)
	}
	run, err := b.Build(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ctx.Storage.RepairRunDao().UpdateRepairRun(context.Background(), run); err != nil {
		t.Fatal(err)
	}
	for i := range segs {
		st := core.SegmentStateStarted
		if i < running {
			st = core.SegmentStateRunning
		}
		segs[i] = managerSetSegment(t, f.ctx, segs[i], func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
			return b.WithState(st).WithStartTime(now).WithCoordinatorHost("127.0.0.1")
		})
	}
	return run, segs
}

func managerAssertSegments(t *testing.T, f *repairRunnerFixture, run core.RepairRun, segs []core.RepairSegment, want core.SegmentState) {
	t.Helper()
	for _, s := range segs {
		if got := managerGetSegment(t, f.ctx, run.ID, s.ID).State; got != want {
			t.Errorf("run %s segment %s = %s, want %s", run.ID, s.ID, got, want)
		}
	}
}

// Every segment without a leader, of every running run, is aborted.
func TestRepairManager_abortsSegmentsOfEveryRunningRunGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "reaper", 1)
	segmentsBusyCluster(t, f.ctx)
	run1, segs1 := managerAddStuckRun(t, f, core.RunStateRunning, 3, 2)
	run2, segs2 := managerAddStuckRun(t, f, core.RunStateRunning, 3, 2)

	if err := f.manager.abortAllRunningSegmentsWithNoLeader(context.Background(), []core.RepairRun{run1, run2}); err != nil {
		t.Fatal(err)
	}

	managerAssertSegments(t, f, run1, segs1, core.SegmentStateNotStarted)
	managerAssertSegments(t, f, run2, segs2, core.SegmentStateNotStarted)
}

// A segment whose replicas are locked has a leader and is left alone, for a full repair.
func TestRepairManager_keepsSegmentWithLeaderGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "reaper", 1)
	segmentsBusyCluster(t, f.ctx)
	run, segs := managerAddStuckRun(t, f, core.RunStateRunning, 2, 2)
	if !f.ctx.Storage.LockRunningRepairsForNodes(run.ID, segs[0].ID, []string{"127.0.0.1"}) {
		t.Fatal("could not lock the segment")
	}

	if err := f.manager.abortAllRunningSegmentsWithNoLeader(context.Background(), []core.RepairRun{run}); err != nil {
		t.Fatal(err)
	}

	managerAssertSegments(t, f, run, segs[:1], core.SegmentStateRunning)
	managerAssertSegments(t, f, run, segs[1:], core.SegmentStateNotStarted)
}

// managerNoLocksStore cannot read the locks.
type managerNoLocksStore struct{ storage.Store }

func (managerNoLocksStore) GetLockedSegmentsForRun(context.Context, core.UUID) ([]core.UUID, error) {
	return nil, errors.New("no quorum")
}

// Without the locks no segment is known to have no leader: another instance may be repairing it.
func TestRepairManager_keepsSegmentsWithoutTheLocksGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "reaper", 1)
	segmentsBusyCluster(t, f.ctx)
	run, segs := managerAddStuckRun(t, f, core.RunStateRunning, 2, 2)
	real := f.ctx.Storage
	f.ctx.Storage = managerNoLocksStore{real}
	err := f.manager.abortAllRunningSegmentsWithNoLeader(context.Background(), []core.RepairRun{run})
	f.ctx.Storage = real
	if err == nil || !strings.Contains(err.Error(), "no quorum") {
		t.Errorf("abort = %v, want the storage error", err)
	}
	managerAssertSegments(t, f, run, segs, core.SegmentStateRunning)
}

type managerFailingSegmentDao struct{ storage.RepairSegmentDAO }

func (managerFailingSegmentDao) UpdateRepairSegmentUnsafe(context.Context, core.RepairSegment) (bool, error) {
	return false, errors.New("disk on fire")
}

// A segment that cannot be reset stops the abort, running and started segments alike.
func TestRepairManager_abortFailureGoExtra(t *testing.T) {
	for _, running := range []int{2, 0} {
		checkNoGoroutineLeak(t)
		f := newRepairRunnerFixture(t, "reaper", 1)
		segmentsBusyCluster(t, f.ctx)
		run, _ := managerAddStuckRun(t, f, core.RunStateRunning, 2, running)
		storage.WithFaults(testStorage(t, f.ctx), storage.Faults{RepairSegmentDao: func(real storage.RepairSegmentDAO) storage.RepairSegmentDAO {
			return managerFailingSegmentDao{real}
		}})

		if err := f.manager.abortAllRunningSegmentsWithNoLeader(context.Background(), []core.RepairRun{run}); err == nil {
			t.Errorf("%d running segments: abort = nil, want the storage error", running)
		}
	}
}

// Resuming starts a runner for every running and every paused run that has none, and aborts the
// segments of the paused runs it already knows; it leaves unknown paused runs' segments alone.
func TestRepairManager_resumeEveryRunGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "reaper", 1)
	segmentsBusyCluster(t, f.ctx)
	running1, _ := managerAddStuckRun(t, f, core.RunStateRunning, 2, 1)
	running2, _ := managerAddStuckRun(t, f, core.RunStateRunning, 2, 1)
	knownPaused, knownSegs := managerAddStuckRun(t, f, core.RunStatePaused, 3, 2)
	unknownPaused, unknownSegs := managerAddStuckRun(t, f, core.RunStatePaused, 2, 1)
	otherPaused, _ := managerAddStuckRun(t, f, core.RunStatePaused, 2, 1)
	knownPaused2, knownSegs2 := managerAddStuckRun(t, f, core.RunStatePaused, 2, 1)
	f.manager.addRunner(&RepairRunner{repairRunID: knownPaused.ID, clusterName: knownPaused.ClusterName})
	f.manager.addRunner(&RepairRunner{repairRunID: knownPaused2.ID, clusterName: knownPaused2.ClusterName})

	if err := f.manager.ResumeRunningRepairRuns(context.Background()); err != nil {
		t.Fatal(err)
	}

	managerAssertSegments(t, f, knownPaused, knownSegs, core.SegmentStateNotStarted)
	managerAssertSegments(t, f, knownPaused2, knownSegs2, core.SegmentStateNotStarted)
	for _, s := range unknownSegs {
		if got := managerGetSegment(t, f.ctx, unknownPaused.ID, s.ID).State; got != s.State {
			t.Errorf("segment of an unknown paused run changed from %s to %s", s.State, got)
		}
	}
	for _, r := range []core.RepairRun{running1, running2, unknownPaused, otherPaused} {
		if !segmentsHasRunner(f.manager, r.ID) {
			t.Errorf("run %s (%s) has no runner", r.ID, r.RunState)
		}
	}
}

// A run with no coordinator for its segment is reset without looking the run up.
func TestRepairManager_abortSegmentWithoutCoordinatorNeedsNoRunGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "reaper", 1)
	_, segs := managerAddStuckRun(t, f, core.RunStateRunning, 1, 1)
	segs[0] = managerSetSegment(t, f.ctx, segs[0], func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
		return b.WithCoordinatorHost("")
	})
	f.manager.repairRunDao = managerRunDaoWithoutRuns{f.manager.repairRunDao}

	got, err := f.manager.AbortSegment(context.Background(), segs[0].RunID, segs[0].ID)
	if err != nil {
		t.Fatalf("AbortSegment: %v", err)
	}
	if got.State != core.SegmentStateNotStarted {
		t.Errorf("state = %s, want NOT_STARTED", got.State)
	}
}

type managerRunDaoWithoutRuns struct{ storage.RepairRunDAO }

func (managerRunDaoWithoutRuns) GetRepairRun(context.Context, core.UUID) (core.RepairRun, bool, error) {
	return core.RepairRun{}, false, errors.New("the run must not be read")
}

// StartRepairRun answers the run it started, not an empty one.
func TestRepairManager_startRepairRunReturnsTheRunGoExtra(t *testing.T) {
	for _, from := range []core.RunState{core.RunStateNotStarted, core.RunStateError} {
		t.Run(from.String(), func(t *testing.T) {
			checkNoGoroutineLeak(t)
			f := newRepairRunnerFixture(t, "test", 1)
			segmentsBusyCluster(t, f.ctx)
			run := f.setRunState(t, from)

			got, err := f.manager.StartRepairRun(context.Background(), run)

			if err != nil || got.ID != run.ID {
				t.Errorf("StartRepairRun = %s, %v; want run %s", got.ID, err, run.ID)
			}
		})
	}
}
