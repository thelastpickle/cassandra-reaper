package service

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// newRepairManagerForTest returns a RepairManager on ctx, set as ctx.RepairManager and closed
// at cleanup.
func newRepairManagerForTest(t *testing.T, ctx *AppContext, retryDelay time.Duration) *RepairManager {
	t.Helper()
	m := NewRepairManager(ctx, ctx.ClusterFacade, retryDelay, ctx.Config.MaxParallelRepairs, ctx.Storage.RepairRunDao())
	ctx.RepairManager = m
	t.Cleanup(m.Close)
	return m
}

// The channel submitSegment returns closes once the SegmentRunner's Run returned (Java's
// ListenableFuture completing).
func TestRepairManager_submitSegmentGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	f := newSegmentRunnerFixture(t)
	m := newRepairManagerForTest(t, f.ctx, time.Hour)
	f.setSegment(t, func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
		return b.WithState(core.SegmentStateStarted).WithStartTime(f.ctx.Clock.Now())
	})

	done, err := m.submitSegment(f.newRunner(t, time.Second, 0.5))
	if err != nil {
		t.Fatalf("submitSegment: %v", err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("submitSegment's channel did not close")
	}
	if got := f.proxy.CallCount("TriggerRepair"); got != 0 {
		t.Errorf("TriggerRepair calls = %d, want 0", got)
	}
}

func TestRepairManager_removeRunnerGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx := newTestContext(t)
	m := newRepairManagerForTest(t, ctx, time.Hour)
	a := &RepairRunner{repairRunID: core.NewTimeUUID(), clusterName: "c"}
	b := &RepairRunner{repairRunID: core.NewTimeUUID(), clusterName: "c"}
	if !m.addRunner(a) || !m.addRunner(b) {
		t.Fatal("addRunner refused a new id")
	}
	if m.addRunner(&RepairRunner{repairRunID: a.repairRunID}) {
		t.Fatal("addRunner overwrote a registered id")
	}
	if got := m.repairRunnersSnapshot()[a.repairRunID]; got != a {
		t.Fatal("addRunner replaced the first runner")
	}

	m.removeRunner(a)
	snap := m.repairRunnersSnapshot()
	if _, ok := snap[a.repairRunID]; ok || len(snap) != 1 || snap[b.repairRunID] != b {
		t.Fatalf("after removeRunner(a): %v", snap)
	}
	m.removeRunner(a) // unknown id: no-op

	// the snapshot is a copy
	delete(snap, b.repairRunID)
	if len(m.repairRunnersSnapshot()) != 1 {
		t.Fatal("deleting from the snapshot changed the registry")
	}

	m.clearAllRepairRunners()
	if len(m.repairRunnersSnapshot()) != 0 {
		t.Fatal("clearAllRepairRunners left runners")
	}
}

// Review Focus 3: Close stops armed retries without running them, cancels running goroutines,
// waits for them, and refuses new work.
func TestRepairManager_closeGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	f := newSegmentRunnerFixture(t)
	m := newRepairManagerForTest(t, f.ctx, time.Hour)

	// A runner with no AppContext would panic if its retry ever ran.
	for range 3 {
		m.scheduleRetry(&RepairRunner{repairRunID: core.NewTimeUUID()})
	}
	if got := m.pendingRetries(); got != 3 {
		t.Fatalf("pendingRetries = %d, want 3", got)
	}

	triggered := make(chan struct{})
	f.proxy.TriggerRepairFn = func(context.Context, string, core.RepairParallelism, []string, core.RepairType,
		[]string, management.RepairStatusHandler, []core.RingRange, int) (int, error) {
		close(triggered)
		return 1, nil
	}
	done, err := m.submitSegment(f.newRunner(t, 30*time.Second, 0.5))
	if err != nil {
		t.Fatalf("submitSegment: %v", err)
	}
	select {
	case <-triggered:
	case <-time.After(5 * time.Second):
		t.Fatal("segment never triggered")
	}

	start := time.Now()
	m.Close()
	if el := time.Since(start); el > 10*time.Second {
		t.Fatalf("Close took %v", el)
	}
	select {
	case <-done:
	default:
		t.Fatal("Close returned before the SegmentRunner did")
	}
	if got := m.pendingRetries(); got != 0 {
		t.Errorf("pendingRetries after Close = %d, want 0", got)
	}
	f.assertState(t, core.SegmentStateNotStarted, 1)

	m.scheduleRetry(&RepairRunner{repairRunID: core.NewTimeUUID()})
	if got := m.pendingRetries(); got != 0 {
		t.Errorf("scheduleRetry after Close armed a retry")
	}
	if _, err := m.submitSegment(f.newRunner(t, time.Second, 0.5)); !errors.Is(err, ErrRepairManagerClosed) {
		t.Errorf("submitSegment after Close = %v, want ErrRepairManagerClosed", err)
	}
	m.Close() // idempotent
}

// scheduleRetry runs the runner again after the retry delay: a PAUSED run is retried, and its
// retry arms the next one.
func TestRepairManager_scheduleRetryGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.manager.retryDelay = 10 * time.Millisecond
	f.setRunState(t, core.RunStatePaused)
	r := f.newRunner(t)
	f.manager.addRunner(r)

	f.manager.scheduleRetry(r)

	line := "run() called for repair run #" + f.run.ID.String() + " with run state PAUSED"
	testutil.Eventually(t, func() bool { return logs.Count(line) >= 2 }, 2*time.Second,
		"the PAUSED runner did not run twice")
	f.manager.Close()
	if n := f.manager.pendingRetries(); n != 0 {
		t.Errorf("pendingRetries after Close = %d", n)
	}
}

// segmentsHasRunner reports whether m holds a runner for runID.
func segmentsHasRunner(m *RepairManager, runID core.UUID) bool {
	_, ok := m.repairRunnersSnapshot()[runID]
	return ok
}

func TestRepairManager_startRepairRunGoExtra(t *testing.T) {
	cases := []struct {
		from      core.RunState
		newRunner bool
	}{
		{core.RunStateNotStarted, true},
		{core.RunStatePaused, false},
		{core.RunStateError, true},
	}
	for _, c := range cases {
		t.Run(c.from.String(), func(t *testing.T) {
			checkNoGoroutineLeak(t)
			f := newRepairRunnerFixture(t, "test", 1)
			segmentsBusyCluster(t, f.ctx)
			run := f.setRunState(t, c.from)
			testClock(t, f.ctx).Advance(time.Minute)

			got, err := f.manager.StartRepairRun(context.Background(), run)
			if err != nil {
				t.Fatalf("StartRepairRun: %v", err)
			}
			stored := f.getRun(t)
			for _, r := range []core.RepairRun{got, stored} {
				if r.RunState != core.RunStateRunning || !r.PauseTime.IsZero() || !r.EndTime.IsZero() {
					t.Errorf("run = %s paused %v ended %v, want RUNNING with no pause or end time",
						r.RunState, r.PauseTime, r.EndTime)
				}
			}
			if c.from == core.RunStateNotStarted && !stored.StartTime.Equal(f.ctx.Clock.Now()) {
				t.Errorf("start time = %v, want %v", stored.StartTime, f.ctx.Clock.Now())
			}
			if has := segmentsHasRunner(f.manager, run.ID); has != c.newRunner {
				t.Errorf("runner registered = %v, want %v", has, c.newRunner)
			}
		})
	}
	t.Run("DONE", func(t *testing.T) {
		checkNoGoroutineLeak(t)
		f := newRepairRunnerFixture(t, "test", 1)
		run := f.setRunState(t, core.RunStateDone)
		_, err := f.manager.StartRepairRun(context.Background(), run)
		var re *core.ReaperError
		if !errors.As(err, &re) || re.Message != "cannot start run with state: DONE" {
			t.Errorf("StartRepairRun(DONE) = %v", err)
		}
	})
}

// startRunner refuses a second runner for the same run (Java's checkState).
func TestRepairManager_startRunnerTwiceGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	segmentsBusyCluster(t, f.ctx)
	run := f.setRunState(t, core.RunStatePaused)
	bg := context.Background()
	if err := f.manager.startRunner(bg, run); err != nil {
		t.Fatalf("startRunner: %v", err)
	}
	err := f.manager.startRunner(bg, run)
	var ise *IllegalStateError
	want := "there is already a repair runner for run with id " + run.ID.String() + ". This should not happen."
	if !errors.As(err, &ise) || ise.Message != want {
		t.Errorf("second startRunner = %v, want %q", err, want)
	}
}

func TestRepairManager_resumeRunningRepairRunsGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	segmentsBusyCluster(t, f.ctx)
	bg := context.Background()
	// A RUNNING run whose segment is RUNNING, with no runner: the segment is orphaned.
	f.setRunState(t, core.RunStateRunning)
	segs, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(bg, f.run.ID)
	if err != nil || len(segs) != 1 {
		t.Fatalf("segments = %v, %v", segs, err)
	}
	runningSeg, err := segs[0].With().WithState(core.SegmentStateRunning).WithStartTime(f.ctx.Clock.Now()).
		WithCoordinatorHost("127.0.0.1").Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ctx.Storage.RepairSegmentDao().UpdateRepairSegment(bg, runningSeg); err != nil {
		t.Fatal(err)
	}
	// A PAUSED run with no runner.
	paused, _ := enginetest.AddRunWithSegments(t, f.ctx.Storage, f.unit, 1)
	pausedRun, err := paused.With().WithRunState(core.RunStatePaused).WithStartTime(f.ctx.Clock.Now()).
		WithPauseTime(f.ctx.Clock.Now()).Build(paused.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ctx.Storage.RepairRunDao().UpdateRepairRun(bg, pausedRun); err != nil {
		t.Fatal(err)
	}

	if err := f.manager.ResumeRunningRepairRuns(bg); err != nil {
		t.Fatalf("ResumeRunningRepairRuns: %v", err)
	}

	seg, ok, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegment(bg, f.run.ID, segs[0].ID)
	if err != nil || !ok || seg.State != core.SegmentStateNotStarted {
		t.Errorf("orphaned segment = %v (%v, %v), want NOT_STARTED", seg.State, ok, err)
	}
	if !segmentsHasRunner(f.manager, f.run.ID) || !segmentsHasRunner(f.manager, paused.ID) {
		t.Errorf("runners = %v, want both runs", f.manager.repairRunnersSnapshot())
	}
}

func TestRepairManager_pauseAbortGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	run := f.setRunState(t, core.RunStateRunning)
	bg := context.Background()
	clock := testClock(t, f.ctx)

	clock.Advance(time.Minute)
	paused, err := f.manager.PauseRepairRun(bg, run)
	if err != nil {
		t.Fatalf("PauseRepairRun: %v", err)
	}
	if s := f.getRun(t); s.RunState != core.RunStatePaused || !s.PauseTime.Equal(clock.Now()) || paused.RunState != core.RunStatePaused {
		t.Errorf("paused run = %s paused %v", s.RunState, s.PauseTime)
	}

	clock.Advance(time.Minute)
	aborted, err := f.manager.AbortRepairRun(bg, paused)
	if err != nil {
		t.Fatalf("AbortRepairRun: %v", err)
	}
	if s := f.getRun(t); s.RunState != core.RunStateAborted || !s.EndTime.Equal(clock.Now()) || aborted.RunState != core.RunStateAborted {
		t.Errorf("aborted run = %s ended %v", s.RunState, s.EndTime)
	}
	if n := testMetrics(t, f.ctx).CounterValue("io.cassandrareaper.service.RepairManager.repairDone.ABORTED"); n != 1 {
		t.Errorf("repairDone.ABORTED = %d, want 1", n)
	}
}

// managerSetSegment stores seg changed by edit and returns it.
func managerSetSegment(t *testing.T, ctx *AppContext, seg core.RepairSegment,
	edit func(core.RepairSegmentBuilder) core.RepairSegmentBuilder) core.RepairSegment {
	t.Helper()
	updated, err := edit(seg.With()).WithID(seg.ID).Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ctx.Storage.RepairSegmentDao().UpdateRepairSegmentUnsafe(context.Background(), updated); err != nil {
		t.Fatal(err)
	}
	return updated
}

// managerGetSegment returns the stored segment id of runID.
func managerGetSegment(t *testing.T, ctx *AppContext, runID, id core.UUID) core.RepairSegment {
	t.Helper()
	seg, ok, err := ctx.Storage.RepairSegmentDao().GetRepairSegment(context.Background(), runID, id)
	if err != nil || !ok {
		t.Fatalf("GetRepairSegment(%s) = %v, %v", id, ok, err)
	}
	return seg
}

func TestRepairManager_updateRepairRunIntensityTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	if f.run.Intensity != 0.5 {
		t.Fatalf("fixture intensity = %v, want 0.5", f.run.Intensity)
	}
	updated, err := f.manager.UpdateRepairRunIntensity(context.Background(), f.run, 0.1)
	if err != nil {
		t.Fatalf("UpdateRepairRunIntensity: %v", err)
	}
	if updated.ID != f.run.ID || updated.Intensity != 0.1 {
		t.Errorf("updated = %s intensity %v, want %s intensity 0.1", updated.ID, updated.Intensity, f.run.ID)
	}
	if got := f.getRun(t).Intensity; got != 0.1 {
		t.Errorf("stored intensity = %v, want 0.1", got)
	}
}

func TestRepairManager_updateRepairRunIntensityMissingGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	missing, err := f.run.With().Build(core.NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.manager.UpdateRepairRunIntensity(context.Background(), missing, 0.1)
	var re *core.ReaperError
	if want := "failed updating repair run " + missing.ID.String(); !errors.As(err, &re) || re.Message != want {
		t.Errorf("UpdateRepairRunIntensity(missing) = %v, want %q", err, want)
	}
}

// Java's loop bound re-draws random.nextInt(10) + 2 on every iteration; Go draws each cluster's
// count once.
func TestRepairManager_countRepairRunnersPerClusterTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx := newTestContext(t)
	segmentsBusyCluster(t, ctx)
	m := NewRepairManager(ctx, ctx.ClusterFacade, time.Hour, 100, ctx.Storage.RepairRunDao())
	ctx.RepairManager = m
	t.Cleanup(m.Close)

	counts := map[string]int{"cluster1": rand.IntN(10) + 2, "cluster2": rand.IntN(10) + 2}
	seeds := map[string]string{"cluster1": "127.0.0.1", "cluster2": "127.0.0.2"}
	total := 0
	for name, n := range counts {
		cluster := enginetest.AddCluster(t, ctx.Storage, name, seeds[name])
		for i := range n {
			unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, fmt.Sprintf("ks%d", i))
			run, _ := enginetest.AddRunWithSegments(t, ctx.Storage, unit, 1)
			if _, err := m.StartRepairRun(context.Background(), run); err != nil {
				t.Fatalf("StartRepairRun: %v", err)
			}
			total++
		}
	}
	testutil.Eventually(t, func() bool { return m.pendingRetries() == total }, 5*time.Second,
		"not every runner armed its retry")

	for name, n := range counts {
		if got := m.CountRepairRunnersForCluster(name); got != n {
			t.Errorf("CountRepairRunnersForCluster(%s) = %d, want %d", name, got, n)
		}
	}
	if got := m.CountRepairRunnersForCluster("unknown"); got != 0 {
		t.Errorf("CountRepairRunnersForCluster(unknown) = %d, want 0", got)
	}
}

func TestRepairManager_abortSegmentGoExtra(t *testing.T) {
	type tc struct {
		name    string
		edit    func(now time.Time, b core.RepairSegmentBuilder) core.RepairSegmentBuilder
		runID   func(f *repairRunnerFixture) core.UUID
		segID   func(seg core.RepairSegment) core.UUID
		wantErr bool
	}
	runningOn := func(now time.Time, b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
		return b.WithState(core.SegmentStateRunning).WithStartTime(now).WithCoordinatorHost("127.0.0.1")
	}
	cases := []tc{
		{name: "no coordinator", edit: func(_ time.Time, b core.RepairSegmentBuilder) core.RepairSegmentBuilder { return b }},
		{name: "done", edit: func(now time.Time, b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
			return b.WithState(core.SegmentStateDone).WithStartTime(now).WithEndTime(now).WithCoordinatorHost("127.0.0.1")
		}},
		{name: "running", edit: runningOn},
		{name: "unknown segment", edit: runningOn, wantErr: true,
			segID: func(core.RepairSegment) core.UUID { return core.NewTimeUUID() }},
		{name: "unknown run", edit: runningOn, wantErr: true,
			runID: func(*repairRunnerFixture) core.UUID { return core.NewTimeUUID() }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			f := newRepairRunnerFixture(t, "test", 1)
			bg := context.Background()
			segs, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(bg, f.run.ID)
			if err != nil || len(segs) != 1 {
				t.Fatalf("segments = %v, %v", segs, err)
			}
			before := managerSetSegment(t, f.ctx, segs[0], func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
				return c.edit(f.ctx.Clock.Now(), b)
			})
			before = managerGetSegment(t, f.ctx, f.run.ID, before.ID)
			runID, segID := f.run.ID, before.ID
			if c.runID != nil {
				runID = c.runID(f)
			}
			if c.segID != nil {
				segID = c.segID(before)
			}

			got, err := f.manager.AbortSegment(bg, runID, segID)

			after := managerGetSegment(t, f.ctx, f.run.ID, before.ID)
			if c.wantErr {
				var re *core.ReaperError
				if !errors.As(err, &re) || re.Message != "No value present" {
					t.Errorf("AbortSegment = %v, want No value present", err)
				}
				if after.State != before.State || after.FailCount != before.FailCount {
					t.Errorf("segment changed: %s/%d, was %s/%d", after.State, after.FailCount, before.State, before.FailCount)
				}
				return
			}
			if err != nil {
				t.Fatalf("AbortSegment: %v", err)
			}
			if after.State != core.SegmentStateNotStarted || after.CoordinatorHost != "" ||
				after.FailCount != before.FailCount+1 {
				t.Errorf("segment = %s on %q fail count %d, want NOT_STARTED on no host, fail count %d",
					after.State, after.CoordinatorHost, after.FailCount, before.FailCount+1)
			}
			if !reflect.DeepEqual(got, after) {
				t.Errorf("returned %+v, stored %+v", got, after)
			}
		})
	}
}

func TestRepairManager_newRepairManagerFromContextGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx := newTestContext(t)
	m := NewRepairManagerFromContext(ctx, time.Second, 3, ctx.Storage.RepairRunDao())
	t.Cleanup(m.Close)
	if m.clusterFacade != ctx.ClusterFacade || m.appCtx != ctx || m.retryDelay != time.Second ||
		m.maxParallelRepairs != 3 || m.repairRunDao != ctx.Storage.RepairRunDao() {
		t.Errorf("manager = %+v", m)
	}
}

// managerStuckSegments stores f's run RUNNING with its first segment RUNNING and its second
// STARTED, both on coordinator 127.0.0.1: Java's mocked getSegmentsWithState answering one
// segment for each state.
func managerStuckSegments(t *testing.T, f *repairRunnerFixture) (core.RepairRun, []core.RepairSegment) {
	t.Helper()
	run := f.setRunState(t, core.RunStateRunning)
	segs, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(context.Background(), f.run.ID)
	if err != nil || len(segs) != 2 {
		t.Fatalf("segments = %v, %v", segs, err)
	}
	now := f.ctx.Clock.Now()
	for i, state := range []core.SegmentState{core.SegmentStateRunning, core.SegmentStateStarted} {
		segs[i] = managerSetSegment(t, f.ctx, segs[i], func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
			return b.WithState(state).WithStartTime(now).WithCoordinatorHost("127.0.0.1")
		})
	}
	return run, segs
}

// managerCheckAborted checks that the stored segs were put back to NOT_STARTED where aborted says so,
// and are as they were elsewhere.
func managerCheckAborted(t *testing.T, f *repairRunnerFixture, segs []core.RepairSegment, aborted ...bool) {
	t.Helper()
	for i, s := range segs {
		got := managerGetSegment(t, f.ctx, s.RunID, s.ID)
		want, fails := s.State, s.FailCount
		if aborted[i] {
			want, fails = core.SegmentStateNotStarted, s.FailCount+1
		}
		if got.State != want || got.FailCount != fails {
			t.Errorf("segment %d = %s, fail count %d; want %s, %d", i, got.State, got.FailCount, want, fails)
		}
	}
}

// Java spies on abortSegments ("invoked twice with a non-empty list"): Go checks both segments are
// NOT_STARTED. A runner of the run does not matter on distributed storage.
func TestRepairManager_abortRunningSegmentWithNoLeader(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "reaper", 2)
	run, segs := managerStuckSegments(t, f)
	f.manager.addRunner(&RepairRunner{repairRunID: run.ID, clusterName: run.ClusterName})
	distribute(f.ctx, 2)

	if err := f.manager.ResumeRunningRepairRuns(context.Background()); err != nil {
		t.Fatalf("ResumeRunningRepairRuns: %v", err)
	}
	managerCheckAborted(t, f, segs, true, true)
}

// Java: abortSegments is "invoked twice with an empty list".
func TestRepairManager_doNotAbortRunningSegmentWithLeader(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "reaper", 2)
	run, segs := managerStuckSegments(t, f)
	f.manager.addRunner(&RepairRunner{repairRunID: run.ID, clusterName: run.ClusterName})
	distribute(f.ctx, 2)
	for i, s := range segs {
		if !f.ctx.Storage.LockRunningRepairsForNodes(run.ID, s.ID, []string{fmt.Sprintf("127.0.0.%d", i+1)}) {
			t.Fatalf("segment %d not locked", i)
		}
	}

	if err := f.manager.ResumeRunningRepairRuns(context.Background()); err != nil {
		t.Fatalf("ResumeRunningRepairRuns: %v", err)
	}
	managerCheckAborted(t, f, segs, false, false)
}

// Java: abortSegmentsWithNoLeaderIncremental keeps the segments whose id, or whose run's, has a
// leader.
func TestRepairManager_abortIncrementalWithNoLeaderGoExtra(t *testing.T) {
	for _, c := range []struct {
		name    string
		leaders func(run core.RepairRun, segs []core.RepairSegment) []core.UUID
		aborted []bool
	}{
		{"none", func(core.RepairRun, []core.RepairSegment) []core.UUID { return nil }, []bool{true, true}},
		{"the run", func(run core.RepairRun, _ []core.RepairSegment) []core.UUID { return []core.UUID{run.ID} }, []bool{false, false}},
		{"a segment", func(_ core.RepairRun, segs []core.RepairSegment) []core.UUID { return []core.UUID{segs[0].ID} }, []bool{false, true}},
	} {
		t.Run(c.name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			f := newRepairRunnerFixture(t, "reaper", 2, enginetest.UnitIncremental(true))
			run, segs := managerStuckSegments(t, f)
			f.manager.addRunner(&RepairRunner{repairRunID: run.ID, clusterName: run.ClusterName})
			d := distribute(f.ctx, 2)
			for _, id := range c.leaders(run, segs) {
				d.leads[id] = false
			}
			if err := f.manager.ResumeRunningRepairRuns(context.Background()); err != nil {
				t.Fatalf("ResumeRunningRepairRuns: %v", err)
			}
			managerCheckAborted(t, f, segs, c.aborted...)
		})
	}
	t.Run("unknown", func(t *testing.T) {
		checkNoGoroutineLeak(t)
		f := newRepairRunnerFixture(t, "reaper", 2, enginetest.UnitIncremental(true))
		_, segs := managerStuckSegments(t, f)
		down := errors.New("storage down")
		distribute(f.ctx, 2).leadErr = down
		if err := f.manager.ResumeRunningRepairRuns(context.Background()); !errors.Is(err, down) {
			t.Errorf("ResumeRunningRepairRuns = %v, want %v", err, down)
		}
		managerCheckAborted(t, f, segs, false, false)
	})
}

// A segment that ends, or starts anew, after the running ones were read and before the leaders were is
// not orphaned: whoever ran it gave its lead up. Java aborts it, so that it is repaired twice.
func TestRepairManager_segmentEndsDuringCheckGoExtra(t *testing.T) {
	for _, incremental := range []bool{false, true} {
		for _, state := range []core.SegmentState{core.SegmentStateDone, core.SegmentStateRunning} {
			t.Run(fmt.Sprint(incremental, state), func(t *testing.T) {
				checkNoGoroutineLeak(t)
				f := newRepairRunnerFixture(t, "reaper", 2, enginetest.UnitIncremental(incremental))
				run, segs := managerStuckSegments(t, f)
				f.manager.addRunner(&RepairRunner{repairRunID: run.ID, clusterName: run.ClusterName})
				later := f.ctx.Clock.Now().Add(time.Second)
				distribute(f.ctx, 2).onLeaders = sync.OnceFunc(func() {
					segs[0] = managerSetSegment(t, f.ctx, segs[0], func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
						if state == core.SegmentStateDone {
							return b.WithState(state).WithEndTime(later)
						}
						return b.WithStartTime(later)
					})
				})
				if err := f.manager.ResumeRunningRepairRuns(context.Background()); err != nil {
					t.Fatalf("ResumeRunningRepairRuns: %v", err)
				}
				managerCheckAborted(t, f, segs, false, true)
			})
		}
	}
}

// A segment without a coordinator is aborted under its lead, or its run's for an incremental
// repair. When another instance has the lead it is left alone, and the caller is told, as Java does
// with assertions on.
func TestRepairManager_abortSegmentLeadGoExtra(t *testing.T) {
	down := errors.New("storage down")
	for _, c := range []struct {
		name    string
		unit    []enginetest.UnitOption
		byRun   bool // the lead is the run's
		held    bool // an instance has the lead
		mine    bool // it is this one
		err     error
		calls   []string
		failed  []int // takeLead.failed, renewLead.failed
		wantErr string
	}{
		{name: "full", calls: []string{"take", "release"}, failed: []int{0, 0}},
		{name: "incremental", unit: []enginetest.UnitOption{enginetest.UnitIncremental(true)}, byRun: true,
			calls: []string{"take", "release"}, failed: []int{0, 0}},
		{name: "subrange incremental", unit: []enginetest.UnitOption{enginetest.UnitIncremental(true), enginetest.UnitSubrangeIncremental(true)},
			calls: []string{"take", "release"}, failed: []int{0, 0}},
		{name: "mine", held: true, mine: true, calls: []string{"take", "renew", "release"}, failed: []int{1, 0}},
		{name: "another's", held: true, calls: []string{"take", "renew"}, failed: []int{1, 1}, wantErr: "lead is already taken on "},
		{name: "storage down", err: down, calls: []string{"take"}, failed: []int{0, 0}, wantErr: "storage down"},
	} {
		t.Run(c.name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			f := newRepairRunnerFixture(t, "test", 1, c.unit...)
			segs, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(context.Background(), f.run.ID)
			if err != nil {
				t.Fatal(err)
			}
			id := segs[0].ID
			if c.byRun {
				id = f.run.ID
			}
			d := distribute(f.ctx, 2)
			if c.held {
				d.leads[id] = c.mine
			}
			d.leadErr = c.err

			_, err = f.manager.AbortSegment(context.Background(), f.run.ID, segs[0].ID)

			if (err != nil) != (c.wantErr != "") || err != nil && !strings.Contains(err.Error(), c.wantErr) {
				t.Errorf("AbortSegment = %v, want %q", err, c.wantErr)
			}
			managerCheckAborted(t, f, segs, c.wantErr == "")
			var calls []string
			for _, call := range c.calls {
				calls = append(calls, call+" "+id.String())
			}
			if !slices.Equal(d.leadCalls, calls) {
				t.Errorf("lead calls = %v, want %v", d.leadCalls, calls)
			}
			for i, name := range []string{"takeLead", "renewLead"} {
				class := "io.cassandrareaper.service.RepairManager." + name
				if n := testMetrics(t, f.ctx).CounterValue(class + ".failed"); int(n) != c.failed[i] {
					t.Errorf("%s.failed = %d, want %d", name, n, c.failed[i])
				}
			}
			if n := testMetrics(t, f.ctx).TimerCount("io.cassandrareaper.service.RepairManager.takeLead"); n != 1 {
				t.Errorf("takeLead timer count = %d, want 1", n)
			}
		})
	}
}

// Java spies on abortSegments ("never invoked"): Go checks both segments keep their states.
func TestRepairManager_doNotAbortRunningSegmentWithRepairRunnerAndNoDistributedStorage(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "reaper", 2)
	segmentsBusyCluster(t, f.ctx)
	run, segs := managerStuckSegments(t, f)
	runner := &RepairRunner{repairRunID: run.ID, clusterName: run.ClusterName}
	f.manager.addRunner(runner)

	if err := f.manager.ResumeRunningRepairRuns(context.Background()); err != nil {
		t.Fatalf("ResumeRunningRepairRuns: %v", err)
	}

	for _, s := range segs {
		if got := managerGetSegment(t, f.ctx, run.ID, s.ID); got.State != s.State || got.CoordinatorHost != "127.0.0.1" {
			t.Errorf("segment %s = %s on %q, want %s on 127.0.0.1", s.ID, got.State, got.CoordinatorHost, s.State)
		}
	}
	if got := f.manager.repairRunnersSnapshot()[run.ID]; got != runner {
		t.Errorf("registered runner = %p, want %p", got, runner)
	}
}

// Java spies on abortSegments ("invoked twice with a non-empty list"): Go checks both segments
// are NOT_STARTED. Java stubs startRepairRun; Go lets the runner start on a busy cluster, so its
// first pass arms a retry and starts nothing.
func TestRepairManager_abortRunningSegmentWithNoRepairRunnerAndNoDistributedStorage(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "reaper", 2)
	segmentsBusyCluster(t, f.ctx)
	run, segs := managerStuckSegments(t, f)

	if err := f.manager.ResumeRunningRepairRuns(context.Background()); err != nil {
		t.Fatalf("ResumeRunningRepairRuns: %v", err)
	}

	for _, s := range segs {
		if got := managerGetSegment(t, f.ctx, run.ID, s.ID); got.State != core.SegmentStateNotStarted || got.CoordinatorHost != "" {
			t.Errorf("segment %s = %s on %q, want NOT_STARTED on no host", s.ID, got.State, got.CoordinatorHost)
		}
	}
	if !segmentsHasRunner(f.manager, run.ID) {
		t.Error("no runner registered")
	}
}

// Acceptance criterion: on restart with a RUNNING run in a file DB, the run resumes, its RUNNING
// segment is aborted (fail count 1), then retried until the run is DONE.
func TestRepairManager_resumeAfterRestartFileDBGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	dir := t.TempDir()
	bg := context.Background()

	// Phase 1: a Reaper stored a RUNNING run with a RUNNING segment and stopped.
	clock := testutil.NewFakeClock(enginetest.FixedNow)
	store1, err := storage.NewStorage(dir, storage.Options{Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	cluster := enginetest.AddCluster(t, store1, "test_restart")
	unit := enginetest.AddRepairUnit(t, store1, cluster, "reaper", enginetest.UnitTables("reaper"),
		enginetest.UnitNodes("127.0.0.1"), enginetest.UnitTimeout(30))
	run, segs := enginetest.AddRunWithSegments(t, store1, unit, 1)
	running, err := run.With().WithRunState(core.RunStateRunning).WithStartTime(clock.Now()).Build(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store1.RepairRunDao().UpdateRepairRun(bg, running); err != nil {
		t.Fatal(err)
	}
	seg, err := segs[0].With().WithState(core.SegmentStateRunning).WithStartTime(clock.Now()).
		WithCoordinatorHost("127.0.0.1").WithID(segs[0].ID).Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store1.RepairSegmentDao().UpdateRepairSegment(bg, seg); err != nil {
		t.Fatal(err)
	}
	if err := store1.Close(); err != nil {
		t.Fatal(err)
	}

	// Phase 2: a new Reaper opens the same file DB and resumes.
	ctx := newTestContext(t)
	store2, err := storage.NewStorage(dir, storage.Options{Clock: testClock(t, ctx)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store2.Close() })
	// The facade's real ClusterFacade keeps newTestContext's cluster DAO; every call the run
	// makes on it is stubbed below.
	ctx.Storage = store2
	segmentsStubRing(t, ctx, 0, "127.0.0.1")
	segmentsRepairs(t, ctx, 0, nil, "127.0.0.1")
	m := newRepairManagerForTest(t, ctx, time.Millisecond)

	if err := m.ResumeRunningRepairRuns(bg); err != nil {
		t.Fatalf("ResumeRunningRepairRuns: %v", err)
	}

	proxy := testFactory(t, ctx).Proxy("127.0.0.1")
	testutil.Eventually(t, func() bool {
		return proxy.CallCount("TriggerRepair") >= 1 && segmentsRunState(t, ctx, run.ID).RunState == core.RunStateDone
	}, 10*time.Second, "the resumed run did not repair its segment and finish")
	got := managerGetSegment(t, ctx, run.ID, seg.ID)
	if got.State != core.SegmentStateDone || got.FailCount != 1 {
		t.Errorf("segment = %s fail count %d, want DONE fail count 1 (aborted once, then repaired)", got.State, got.FailCount)
	}
}

// Review Focus 4: Close stops waiting for a goroutine that ignores cancellation after
// closeTimeout and logs it.
func TestRepairManager_closeTimeoutGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	ctx := newTestContext(t)
	m := newRepairManagerForTest(t, ctx, time.Hour)
	m.closeTimeout = 50 * time.Millisecond
	release := make(chan struct{})
	m.mu.Lock()
	m.startTrackedLocked(func(context.Context) { <-release })
	m.mu.Unlock()

	start := time.Now()
	m.Close()
	if el := time.Since(start); el > time.Second {
		t.Errorf("Close took %v", el)
	}
	if n := logs.Count("Repair manager stopped waiting for its goroutines after 50ms"); n != 1 {
		t.Errorf("timeout warnings = %d, want 1", n)
	}
	close(release)
}

func TestRepairManager_closeTwiceGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx := newTestContext(t)
	m := newRepairManagerForTest(t, ctx, time.Hour)
	if m.closeTimeout != defaultRepairManagerCloseTimeout || defaultRepairManagerCloseTimeout != 30*time.Second {
		t.Errorf("closeTimeout = %v, want 30s", m.closeTimeout)
	}
	m.scheduleRetry(&RepairRunner{repairRunID: core.NewTimeUUID()})
	m.Close()
	m.Close()
}
