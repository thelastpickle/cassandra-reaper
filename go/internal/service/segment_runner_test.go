package service

import (
	"context"
	"errors"
	"math/big"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// fakeSegmentParent is Java's mock(RepairRunner.class) with getRepairRunId stubbed. It records
// UpdateLastEvent and closes triggered on the "Triggered repair" event, which processTriggeredSegment
// sends right after TriggerRepair returned and repairNo was stored: tests wait on it before they
// call Handle, so the notification never races the repairNo assignment.
type fakeSegmentParent struct {
	runID core.UUID

	mu        sync.Mutex
	events    []string
	triggered chan struct{}
}

func newFakeSegmentParent(runID core.UUID) *fakeSegmentParent {
	return &fakeSegmentParent{runID: runID, triggered: make(chan struct{})}
}

func (p *fakeSegmentParent) GetRepairRunID() core.UUID { return p.runID }

func (p *fakeSegmentParent) UpdateLastEvent(newEvent string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, newEvent)
	if strings.HasPrefix(newEvent, "Triggered repair of segment") {
		close(p.triggered)
	}
}

func (p *fakeSegmentParent) Events() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.events...)
}

// segmentRunnerFixture is the storage setup every SegmentRunnerTest case writes out: cluster
// "reaper", a full-repair unit of keyspace "reaper" on node 127.0.0.1 (timeout 30), and a run
// with one segment (1, 0] replicated on 127.0.0.1 in dc1.
type segmentRunnerFixture struct {
	ctx       *AppContext
	unit      core.RepairUnit
	runID     core.UUID
	segmentID core.UUID
	proxy     *enginetest.FakeProxy
	parent    *fakeSegmentParent
}

func newSegmentRunnerFixture(t *testing.T, opts ...enginetest.UnitOption) *segmentRunnerFixture {
	t.Helper()
	ctx := newTestContext(t)
	cluster := enginetest.AddCluster(t, ctx.Storage, "reaper")
	opts = append([]enginetest.UnitOption{enginetest.UnitTables("reaper"), enginetest.UnitNodes("127.0.0.1"),
		enginetest.UnitTimeout(30)}, opts...)
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "reaper", opts...)
	seg, err := core.NewSegmentBuilder().
		WithTokenRange(core.NewRingRange(big.NewInt(1), big.NewInt(0))).
		WithReplicas(map[string]string{"127.0.0.1": "dc1"}).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	bg := context.Background()
	run, err := ctx.Storage.RepairRunDao().AddRepairRun(bg, core.NewRepairRunBuilder("reaper", unit.ID).
		WithIntensity(0.5).
		WithSegmentCount(1).
		WithRepairParallelism(core.RepairParallelismParallel).
		WithTables([]string{"table1"}),
		[]core.RepairSegmentBuilder{core.NewRepairSegmentBuilder(seg, unit.ID)})
	if err != nil {
		t.Fatal(err)
	}
	free, err := ctx.Storage.RepairSegmentDao().GetNextFreeSegments(bg, run.ID)
	if err != nil || len(free) != 1 {
		t.Fatalf("GetNextFreeSegments = %v, %v", free, err)
	}
	proxy := enginetest.NewFakeProxy("127.0.0.1")
	testFacade(t, ctx).ConnectEndpointsFn = func(context.Context, core.Cluster, []string) (management.CassandraManagementProxy, error) {
		return proxy, nil
	}
	return &segmentRunnerFixture{
		ctx: ctx, unit: unit, runID: run.ID, segmentID: free[0].ID, proxy: proxy,
		parent: newFakeSegmentParent(run.ID),
	}
}

// newRunner is SegmentRunner.create(context, clusterFacade, segmentId, COORDS, timeout,
// intensity, PARALLEL, "reaper", ru, TABLES, rr) with Java's mocked ru (only the keyspace set).
func (f *segmentRunnerFixture) newRunner(t *testing.T, timeout time.Duration, intensity float64) *SegmentRunner {
	t.Helper()
	sr, err := NewSegmentRunner(f.ctx, f.ctx.ClusterFacade, f.segmentID, []string{""}, timeout, intensity,
		core.RepairParallelismParallel, "reaper", core.RepairUnit{KeyspaceName: "reaper"},
		[]string{"table1"}, f.parent)
	if err != nil {
		t.Fatal(err)
	}
	return sr
}

func (f *segmentRunnerFixture) segment(t *testing.T) core.RepairSegment {
	t.Helper()
	s, ok, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegment(context.Background(), f.runID, f.segmentID)
	if err != nil || !ok {
		t.Fatalf("GetRepairSegment = %v, %v", ok, err)
	}
	return s
}

func (f *segmentRunnerFixture) assertState(t *testing.T, state core.SegmentState, failCount int) {
	t.Helper()
	s := f.segment(t)
	if s.State != state || s.FailCount != failCount {
		t.Fatalf("segment state, fail count = %s, %d; want %s, %d", s.State, s.FailCount, state, failCount)
	}
}

// assertLocksReleased checks no replica lock of the run is left (Review Focus 4).
func (f *segmentRunnerFixture) assertLocksReleased(t *testing.T) {
	t.Helper()
	if got := f.ctx.Storage.GetLockedSegmentsForRun(f.runID); len(got) != 0 {
		t.Fatalf("locked segments after run: %v", got)
	}
	if got := f.ctx.Storage.GetLockedNodesForRun(f.runID); len(got) != 0 {
		t.Fatalf("locked nodes after run: %v", got)
	}
}

// shortSleeps shrinks the post-postpone sleep and the intensity delay tick for the test.
func shortSleeps(t *testing.T) {
	t.Helper()
	oldPostpone, oldTick := sleepTimeAfterPostpone, intensityDelayTick
	sleepTimeAfterPostpone, intensityDelayTick = 10*time.Millisecond, 10*time.Millisecond
	t.Cleanup(func() { sleepTimeAfterPostpone, intensityDelayTick = oldPostpone, oldTick })
}

func progress(p management.ProgressEventType) *management.ProgressEventType { return &p }

func TestSegmentRunner_parseRepairIdTest(t *testing.T) {
	cases := []struct{ msg, want string }{
		{"Repair session 883fd090-12f1-11e5-94c5-03d4762e50b7 for range (1,2] failed with", "883fd090-12f1-11e5-94c5-03d4762e50b7"},
		{"Two IDs: 883fd090-12f1-11e5-94c5-03d4762e50b7 883fd090-12f1-11e5-94c5-03d4762e50b7", "883fd090-12f1-11e5-94c5-03d4762e50b7"},
		{"No ID: foo bar baz", ""},
		{"A message with bad ID 883fd090-fooo-11e5-94c5-03d4762e50b7", ""},
		{"A message with good ID 883fd090-baad-11e5-94c5-03d4762e50b7", "883fd090-baad-11e5-94c5-03d4762e50b7"},
	}
	for _, c := range cases {
		if got := parseRepairID(c.msg); got != c.want {
			t.Errorf("parseRepairID(%q) = %q, want %q", c.msg, got, c.want)
		}
	}
}

func TestSegmentRunner_alreadyRunningSegmentRunnerCreationFailure(t *testing.T) {
	resetSegmentRunners(t)
	segmentID := core.NewTimeUUID()
	segmentRunners.mu.Lock()
	segmentRunners.m[segmentID] = &SegmentRunner{}
	segmentRunners.mu.Unlock()
	_, err := NewSegmentRunner(NewAppContext(), &enginetest.FakeClusterFacade{}, segmentID, nil, time.Millisecond, 1,
		core.RepairParallelismDatacenterAware, "clusterName", core.RepairUnit{}, nil, newFakeSegmentParent(core.NewTimeUUID()))
	assertReaperError(t, err, "SegmentRunner already exists for segment with ID: "+segmentID.String())
}

func TestSegmentRunner_timeoutTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	f := newSegmentRunnerFixture(t)
	var wg sync.WaitGroup
	f.proxy.TriggerRepairFn = func(_ context.Context, _ string, _ core.RepairParallelism, _ []string, _ core.RepairType,
		_ []string, handler management.RepairStatusHandler, _ []core.RingRange, _ int) (int, error) {
		if s := f.segment(t); s.State != core.SegmentStateStarted {
			t.Errorf("state at trigger = %s, want STARTED", s.State)
		}
		wg.Go(func() {
			<-f.parent.triggered
			handler.Handle(1, progress(management.ProgressEventStart), "Repair command 1 has started", f.proxy)
			if s := f.segment(t); s.State != core.SegmentStateRunning {
				t.Errorf("state after START = %s, want RUNNING", s.State)
			}
		})
		return 1, nil
	}
	sr := f.newRunner(t, 100*time.Millisecond, 0.5)

	sr.Run(context.Background())
	wg.Wait() // future.getValue().get()

	f.assertState(t, core.SegmentStateNotStarted, 1)
	f.assertLocksReleased(t)
	m := testMetrics(t, f.ctx)
	if got := m.CounterValue("io.cassandrareaper.service.SegmentRunner.abort.127-0-0-1"); got != 1 {
		t.Errorf("abort counter = %d, want 1", got)
	}
	if got := m.CounterValue("io.cassandrareaper.service.SegmentRunner.postpone.127-0-0-1.reaper.reaper"); got != 1 {
		t.Errorf("postpone counter = %d, want 1", got)
	}
	if got := m.TimerCount("io.cassandrareaper.service.SegmentRunner.runRepair.null.reaper.reaper"); got != 1 {
		t.Errorf("runRepair timer count = %d, want 1 (names: %v)", got, m.Names())
	}
	if got := len(m.HistogramValues("io.cassandrareaper.service.SegmentRunner.openFiles")); got != 1 {
		t.Errorf("openFiles updates = %d, want 1", got)
	}
	if got := f.proxy.CallCount("CancelAllRepairs"); got != 1 {
		t.Errorf("CancelAllRepairs calls = %d, want 1", got)
	}
	if f.proxy.Handler(1) != nil {
		t.Error("repair status handler not removed")
	}
}

func TestSegmentRunner_triggerFailureTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	f := newSegmentRunnerFixture(t)
	f.proxy.TriggerRepairFn = func(context.Context, string, core.RepairParallelism, []string, core.RepairType,
		[]string, management.RepairStatusHandler, []core.RingRange, int) (int, error) {
		return 0, &core.ReaperError{Message: "failure"}
	}
	sr := f.newRunner(t, 5000*time.Millisecond, 0.5)

	sr.Run(context.Background())

	f.assertState(t, core.SegmentStateNotStarted, 1)
	f.assertLocksReleased(t)
	if got, want := f.parent.Events(), []string{"Postponed a segment because no coordinator was reachable"}; len(got) != 1 || got[0] != want[0] {
		t.Errorf("events = %q, want %q", got, want)
	}
}

func TestSegmentRunner_nothingToRepairTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	f := newSegmentRunnerFixture(t)
	f.proxy.TriggerRepairFn = func(context.Context, string, core.RepairParallelism, []string, core.RepairType,
		[]string, management.RepairStatusHandler, []core.RingRange, int) (int, error) {
		return 0, nil
	}
	sr := f.newRunner(t, 5000*time.Millisecond, 0.5)

	sr.Run(context.Background())

	f.assertState(t, core.SegmentStateDone, 0)
	f.assertLocksReleased(t)
}

func TestSegmentRunner_clearSnapshotTest(t *testing.T) {
	resetSegmentRunners(t)
	f := newSegmentRunnerFixture(t)
	f.proxy.ClearSnapshotFn = func(context.Context, string, ...string) error {
		return errors.New("failure") // doThrow(new IOException("failure"))
	}
	sr := f.newRunner(t, 5000*time.Millisecond, 0.5)
	repairID := core.NewTimeUUID().String()

	if err := sr.tryClearSnapshots(context.Background(), repairID); err != nil {
		t.Fatalf("tryClearSnapshots = %v", err)
	}

	calls := f.proxy.Calls("ClearSnapshot")
	if len(calls) != 1 {
		t.Fatalf("ClearSnapshot calls = %d, want 1", len(calls))
	}
	if name, ks := calls[0].Args[0], calls[0].Args[1].([]string); name != repairID || len(ks) != 1 || ks[0] != "reaper" {
		t.Errorf("ClearSnapshot(%v, %v), want (%s, [reaper])", name, ks, repairID)
	}
}

func TestSegmentRunner_clearSnapshotFailTest(t *testing.T) {
	resetSegmentRunners(t)
	f := newSegmentRunnerFixture(t)
	testFacade(t, f.ctx).ConnectEndpointsFn = func(context.Context, core.Cluster, []string) (management.CassandraManagementProxy, error) {
		return nil, &core.ReaperError{Message: "failure"}
	}
	f.proxy.ClearSnapshotFn = func(context.Context, string, ...string) error { return errors.New("failure") }
	sr := f.newRunner(t, 5000*time.Millisecond, 0.5)

	if err := sr.tryClearSnapshots(context.Background(), core.NewTimeUUID().String()); err != nil {
		t.Fatalf("tryClearSnapshots = %v", err)
	}

	if got := f.proxy.CallCount("ClearSnapshot"); got != 0 {
		t.Errorf("ClearSnapshot calls = %d, want 0", got)
	}
}

// clearSnapshot (Java SnapshotProxy.clearSnapshot) refuses an empty repair id, which would clear
// every snapshot on the host, and swallows the proxy's error.
func TestClearSnapshot_GoExtra(t *testing.T) {
	proxy := enginetest.NewFakeProxy("127.0.0.1")
	assertIllegalArgumentMsg(t, clearSnapshot(context.Background(), proxy, "", "ks"),
		"repairId cannot be null or empty string")
	proxy.ClearSnapshotFn = func(context.Context, string, ...string) error { return errors.New("failure") }
	if err := clearSnapshot(context.Background(), proxy, "id", "ks"); err != nil {
		t.Fatalf("clearSnapshot = %v, want nil", err)
	}
	if got := proxy.CallCount("ClearSnapshot"); got != 1 {
		t.Errorf("ClearSnapshot calls = %d, want 1", got)
	}
}

// Review Focus 1: COMPLETE before SUCCESS wakes the wait only once both arrived.
func TestSegmentRunner_completeBeforeSuccessWakesGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	f := newSegmentRunnerFixture(t)
	var wg sync.WaitGroup
	f.proxy.TriggerRepairFn = func(_ context.Context, _ string, _ core.RepairParallelism, _ []string, _ core.RepairType,
		_ []string, handler management.RepairStatusHandler, _ []core.RingRange, _ int) (int, error) {
		wg.Go(func() {
			<-f.parent.triggered
			handler.Handle(1, progress(management.ProgressEventStart), "Repair command 1 has started", f.proxy)
			handler.Handle(1, progress(management.ProgressEventComplete), "Repair command 1 has finished", f.proxy)
			if s := f.segment(t); s.State != core.SegmentStateRunning {
				t.Errorf("state after COMPLETE alone = %s, want RUNNING", s.State)
			}
			handler.Handle(1, progress(management.ProgressEventSuccess), "Repair session succeeded in command 1", f.proxy)
		})
		return 1, nil
	}
	sr := f.newRunner(t, 30*time.Second, 0.5)

	start := time.Now()
	sr.Run(context.Background())
	wg.Wait()

	if el := time.Since(start); el > 10*time.Second {
		t.Fatalf("Run took %v; the wait was not woken", el)
	}
	f.assertState(t, core.SegmentStateDone, 0)
	f.assertLocksReleased(t)
	if f.proxy.Handler(1) != nil {
		t.Error("repair status handler not removed")
	}
	if got := f.proxy.CallCount("CancelAllRepairs"); got != 0 {
		t.Errorf("CancelAllRepairs calls = %d, want 0", got)
	}
}

// Review Focus 3: cancelling Run's context during the wait (shutdown) ends the wait; the handler
// is removed and the segment aborted, as Java's finally does after an InterruptedException.
func TestSegmentRunner_cancelDuringWaitGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	f := newSegmentRunnerFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	f.proxy.TriggerRepairFn = func(_ context.Context, _ string, _ core.RepairParallelism, _ []string, _ core.RepairType,
		_ []string, handler management.RepairStatusHandler, _ []core.RingRange, _ int) (int, error) {
		wg.Go(func() {
			<-f.parent.triggered
			handler.Handle(1, progress(management.ProgressEventStart), "Repair command 1 has started", f.proxy)
			cancel()
		})
		return 1, nil
	}
	sr := f.newRunner(t, 30*time.Second, 0.5)

	start := time.Now()
	sr.Run(ctx)
	wg.Wait()

	if el := time.Since(start); el > 10*time.Second {
		t.Fatalf("Run took %v after cancel", el)
	}
	f.assertState(t, core.SegmentStateNotStarted, 1)
	f.assertLocksReleased(t)
	if f.proxy.Handler(1) != nil {
		t.Error("repair status handler not removed")
	}
	if got := f.proxy.CallCount("CancelAllRepairs"); got != 1 {
		t.Errorf("CancelAllRepairs calls = %d, want 1", got)
	}
}

// Review Focus 5: postponeSegment clears the coordinator for full and subrange incremental
// repair, keeps it for incremental repair, and adds one to the fail count.
func TestSegmentRunner_postponeSegmentCoordinatorGoExtra(t *testing.T) {
	cases := []struct {
		name        string
		opts        []enginetest.UnitOption
		coordinator string
	}{
		{"full", nil, ""},
		{"incremental", []enginetest.UnitOption{enginetest.UnitIncremental(true)}, "10.0.0.1"},
		{"subrangeIncremental", []enginetest.UnitOption{enginetest.UnitIncremental(true),
			enginetest.UnitSubrangeIncremental(true)}, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newSegmentRunnerFixture(t, c.opts...)
			bg := context.Background()
			started, err := f.segment(t).With().WithState(core.SegmentStateRunning).WithCoordinatorHost("10.0.0.1").
				WithStartTime(f.ctx.Clock.Now()).WithFailCount(2).Build()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.ctx.Storage.RepairSegmentDao().UpdateRepairSegment(bg, started); err != nil {
				t.Fatal(err)
			}
			if err := postponeSegment(bg, f.ctx, started); err != nil {
				t.Fatal(err)
			}
			s := f.segment(t)
			if s.State != core.SegmentStateNotStarted || s.FailCount != 3 || s.CoordinatorHost != c.coordinator ||
				s.HasStartTime() {
				t.Fatalf("postponed segment = state %s, fail count %d, coordinator %q, start %v; want NOT_STARTED, 3, %q, none",
					s.State, s.FailCount, s.CoordinatorHost, s.StartTime, c.coordinator)
			}
		})
	}
}

// abortSegment fails without touching the proxy when the repair unit is gone (Java's
// RuntimeException out of getRepairUnit).
func TestAbortSegment_missingUnitGoExtra(t *testing.T) {
	resetSegmentRunners(t)
	f := newSegmentRunnerFixture(t)
	s := f.segment(t)
	s.RepairUnitID = core.NewTimeUUID()
	if err := abortSegment(context.Background(), f.ctx, s, f.proxy); err == nil {
		t.Fatal("abortSegment with an unknown unit did not fail")
	}
	if got := f.proxy.CallCount("CancelAllRepairs"); got != 0 {
		t.Errorf("CancelAllRepairs calls = %d, want 0", got)
	}
}

// A segment not NOT_STARTED is left alone: Run waits sleepTimeAfterPostpone and returns
// without triggering a repair.
func TestSegmentRunner_segmentAlreadyStartedGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	f := newSegmentRunnerFixture(t)
	started, err := f.segment(t).With().WithState(core.SegmentStateStarted).WithStartTime(f.ctx.Clock.Now()).Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ctx.Storage.RepairSegmentDao().UpdateRepairSegment(context.Background(), started); err != nil {
		t.Fatal(err)
	}
	f.newRunner(t, time.Second, 0.5).Run(context.Background())
	if got := f.proxy.CallCount("TriggerRepair"); got != 0 {
		t.Errorf("TriggerRepair calls = %d, want 0", got)
	}
	f.assertState(t, core.SegmentStateStarted, 0)
	f.assertLocksReleased(t)
}

// takeLead fails when another segment of the run holds the replica: Run does nothing and
// counts takeLead.failed.
func TestSegmentRunner_takeLeadFailsGoExtra(t *testing.T) {
	resetSegmentRunners(t)
	f := newSegmentRunnerFixture(t)
	other := core.NewTimeUUID()
	if !f.ctx.Storage.LockRunningRepairsForNodes(f.runID, other, []string{"127.0.0.1"}) {
		t.Fatal("could not take the replica lock")
	}
	f.newRunner(t, time.Second, 0.5).Run(context.Background())
	if got := f.proxy.CallCount("TriggerRepair"); got != 0 {
		t.Errorf("TriggerRepair calls = %d, want 0", got)
	}
	if got := testMetrics(t, f.ctx).CounterValue("io.cassandrareaper.service.SegmentRunner.takeLead.failed"); got != 1 {
		t.Errorf("takeLead.failed = %d, want 1", got)
	}
}

// Handle on a NOT_STARTED segment fails Java's checkState and changes nothing; so does a
// notification with a repair number the runner did not trigger.
func TestSegmentRunner_handleRejectsGoExtra(t *testing.T) {
	resetSegmentRunners(t)
	f := newSegmentRunnerFixture(t)
	sr := f.newRunner(t, time.Second, 0.5)
	sr.Handle(0, progress(management.ProgressEventStart), "Repair command 0 has started", f.proxy)
	sr.Handle(7, progress(management.ProgressEventStart), "Repair command 7 has started", f.proxy)
	sr.Handle(0, nil, "no progress", f.proxy)
	f.assertState(t, core.SegmentStateNotStarted, 0)
}

// intensityBasedDelayMillis: no times → 0; both times → duration/intensity - duration.
func TestSegmentRunner_intensityBasedDelayMillisGoExtra(t *testing.T) {
	resetSegmentRunners(t)
	f := newSegmentRunnerFixture(t)
	sr := f.newRunner(t, time.Second, 0.5)
	bg := context.Background()
	if d, err := sr.intensityBasedDelayMillis(bg, 0.5); err != nil || d != 0 {
		t.Fatalf("delay without times = %d, %v; want 0", d, err)
	}
	now := f.ctx.Clock.Now()
	done, err := f.segment(t).With().WithState(core.SegmentStateDone).WithStartTime(now).
		WithEndTime(now.Add(4 * time.Second)).Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ctx.Storage.RepairSegmentDao().UpdateRepairSegment(bg, done); err != nil {
		t.Fatal(err)
	}
	if d, err := sr.intensityBasedDelayMillis(bg, 0.5); err != nil || d != 4000 {
		t.Fatalf("delay = %d, %v; want 4000", d, err)
	}
	if d, err := sr.intensityBasedDelayMillis(bg, 0.25); err != nil || d != 12000 {
		t.Fatalf("delay at 0.25 = %d, %v; want 12000", d, err)
	}
}

func TestGetOpenFilesAmountGoExtra(t *testing.T) {
	if n := getOpenFilesAmount(); n == 0 || n < -1 {
		t.Fatalf("getOpenFilesAmount() = %d", n)
	}
}
