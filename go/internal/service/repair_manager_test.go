package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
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
