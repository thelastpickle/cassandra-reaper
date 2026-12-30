package service

import (
	"context"
	"errors"
	"math"
	"math/big"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

func TestJavaIntSaturatesGoExtra(t *testing.T) {
	cases := map[float32]int32{
		float32(math.NaN()): 0,
		3e9:                 math.MaxInt32,
		-3e9:                math.MinInt32,
		2147483648:          math.MaxInt32,
		-2147483648:         math.MinInt32,
		7.9:                 7,
		-7.9:                -7,
		0:                   0,
	}
	for in, want := range cases {
		if got := javaInt(in); got != want {
			t.Errorf("javaInt(%v) = %d, want %d", in, got, want)
		}
	}
}

func TestJavaFloatGoExtra(t *testing.T) {
	for in, want := range map[float32]string{3: "3.0", 0: "0.0", 2.5: "2.5", 0.25: "0.25"} {
		if got := javaFloat(in); got != want {
			t.Errorf("javaFloat(%v) = %q, want %q", in, got, want)
		}
	}
}

func TestRepairRunner_mapsEqualGoExtra(t *testing.T) {
	cases := []struct {
		name string
		a, b map[string]bool
		want bool
	}{
		{"both empty", map[string]bool{}, map[string]bool{}, true},
		{"same", map[string]bool{"a": true, "b": true}, map[string]bool{"b": true, "a": true}, true},
		{"subset", map[string]bool{"a": true}, map[string]bool{"a": true, "b": true}, false},
		{"superset", map[string]bool{"a": true, "b": true}, map[string]bool{"a": true}, false},
		{"same size, other key", map[string]bool{"a": true}, map[string]bool{"b": true}, false},
	}
	for _, c := range cases {
		if got := mapsEqual(c.a, c.b); got != c.want {
			t.Errorf("%s: mapsEqual = %v, want %v", c.name, got, c.want)
		}
	}
}

// A moderate share of extended segments, down to exactly 1%, raises the timeout.
func TestRepairRunner_tuneAdaptiveRepairOnePercentGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f, schedule := repairRunnerAdaptiveFixture(t, 100, true, nil)
	if err := f.newRunner(t).tuneAdaptiveRepair(context.Background(), 1, 10); err != nil {
		t.Fatal(err)
	}
	f.assertTuning(t, schedule.ID, 64, 60)
}

// vanishAfter makes the next n GetRepairRun calls succeed and every later one fail.
func (d *repairRunnerVanishingRunDao) vanishAfter(n int32) { d.from = d.calls.Load() + n + 1 }

// repairRunnerVanishingRunDao answers GetRepairRun from its n-th call on with `missing`, or with
// err when set.
type repairRunnerVanishingRunDao struct {
	storage.RepairRunDAO
	from  int32
	err   error
	calls atomic.Int32
}

func (d *repairRunnerVanishingRunDao) GetRepairRun(ctx context.Context, id core.UUID) (core.RepairRun, bool, error) {
	if d.calls.Add(1) >= d.from {
		return core.RepairRun{}, false, d.err
	}
	return d.RepairRunDAO.GetRepairRun(ctx, id)
}

// A run that disappears while it is being ended is left alone: no DONE row, no error.
func TestRepairRunner_endRepairRunVanishesGoExtra(t *testing.T) {
	for from := int32(0); from <= 2; from++ {
		checkNoGoroutineLeak(t)
		f := newRepairRunnerFixture(t, "test", 1)
		f.setRunState(t, core.RunStateRunning)
		dao := &repairRunnerVanishingRunDao{RepairRunDAO: f.ctx.Storage.RepairRunDao(), from: 1 << 30}
		r, err := NewRepairRunner(context.Background(), f.ctx, f.run.ID, f.ctx.ClusterFacade, dao)
		if err != nil {
			t.Fatal(err)
		}
		dao.vanishAfter(from)

		if err := r.endRepairRun(context.Background()); err != nil {
			t.Fatalf("from %d: endRepairRun = %v", from, err)
		}
		if got := f.getRun(t).RunState; got == core.RunStateDone {
			t.Errorf("from %d: the run was marked DONE although it vanished", from)
		}
	}
}

// failRepairDueToOutdatedSegment ignores a run that is gone and keeps the runner registered.
func TestRepairRunner_failRepairRunVanishedGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.setRunState(t, core.RunStateRunning)
	dao := &repairRunnerVanishingRunDao{RepairRunDAO: f.ctx.Storage.RepairRunDao(), from: 1 << 30}
	r, err := NewRepairRunner(context.Background(), f.ctx, f.run.ID, f.ctx.ClusterFacade, dao)
	if err != nil {
		t.Fatal(err)
	}
	dao.vanishAfter(0)
	f.manager.addRunner(r)
	segs, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(context.Background(), f.run.ID)
	if err != nil {
		t.Fatal(err)
	}

	if err := r.failRepairDueToOutdatedSegment(context.Background(), segs[0].ID, segs[0].TokenRange); err != nil {
		t.Fatalf("failRepairDueToOutdatedSegment = %v", err)
	}
	if _, ok := f.manager.repairRunnersSnapshot()[f.run.ID]; !ok {
		t.Error("the runner of a vanished run was removed")
	}
}

// repairSegment answers the error of failing a run that has no coordinator for the segment.
func TestRepairRunner_repairSegmentNoCoordinatorErrorGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.setRunState(t, core.RunStateRunning)
	testFacade(t, f.ctx).TokenRangeToEndpointFn = func(context.Context, core.Cluster, string, core.Segment) []string { return nil }
	dao := &repairRunnerVanishingRunDao{RepairRunDAO: f.ctx.Storage.RepairRunDao(), from: 1 << 30, err: errSegmentFault}
	r, err := NewRepairRunner(context.Background(), f.ctx, f.run.ID, f.ctx.ClusterFacade, dao)
	if err != nil {
		t.Fatal(err)
	}
	dao.vanishAfter(1)
	segs, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(context.Background(), f.run.ID)
	if err != nil {
		t.Fatal(err)
	}

	started, err := r.repairSegment(context.Background(), segs[0].ID, segs[0].TokenRange, nil)

	if !errors.Is(err, errSegmentFault) || started {
		t.Errorf("repairSegment = %v, %v; want false and the storage error", started, err)
	}
}

// repairSegment hands the segment to the executor, reports the progress, and checks the segment's
// state once the runner is done.
func TestRepairRunner_repairSegmentSubmitGoExtra(t *testing.T) {
	cases := []struct {
		name        string
		submitErr   error
		state       core.SegmentState
		wantChecked bool
		wantFailure bool
	}{
		{name: "left not started", state: core.SegmentStateNotStarted, wantChecked: true},
		{name: "left running", state: core.SegmentStateRunning, wantChecked: true, wantFailure: true},
		{name: "refused by the executor", submitErr: errors.New("closed"), wantFailure: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			resetSegmentRunners(t)
			logs := repairRunnerLogs(t)
			f := newRepairRunnerFixture(t, "test", 4)
			f.setRunState(t, core.RunStateRunning)
			segmentsBusyCluster(t, f.ctx)
			bg := context.Background()
			segs, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(bg, f.run.ID)
			if err != nil {
				t.Fatal(err)
			}
			repairRunnerMarkDone(t, f.ctx, segs[1])
			if c.state == core.SegmentStateRunning {
				running, err := segs[0].With().WithState(core.SegmentStateRunning).
					WithStartTime(f.ctx.Clock.Now()).Build()
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.ctx.Storage.RepairSegmentDao().UpdateRepairSegment(bg, running); err != nil {
					t.Fatal(err)
				}
			}
			f.manager.submitSegmentHook = func(*SegmentRunner) (<-chan struct{}, error) {
				ch := make(chan struct{})
				close(ch)
				return ch, c.submitErr
			}
			r := f.newRunner(t)

			started, err := r.repairSegment(bg, segs[0].ID, segs[0].TokenRange, []string{"127.0.0.1"})
			if err != nil || !started {
				t.Fatalf("repairSegment = %v, %v", started, err)
			}

			if c.wantChecked {
				testutil.Eventually(t, func() bool {
					return strings.Contains(logs.String(), "triggerRepair on segment "+segs[0].ID.String()+" ended with state")
				}, 10*time.Second, "handleResult called")
			}
			// The failure of a segment left RUNNING is logged by the callback goroutine, after the
			// debug line above.
			if c.wantFailure {
				testutil.Eventually(t, func() bool { return strings.Contains(logs.String(), "Executing SegmentRunner failed") },
					10*time.Second, "failure logged")
			} else if strings.Contains(logs.String(), "Executing SegmentRunner failed") {
				t.Errorf("logged a failure for a segment left NOT_STARTED:\n%s", logs)
			}
			if c.submitErr != nil && strings.Contains(logs.String(), "ended with state") {
				t.Errorf("the result of a refused segment was checked:\n%s", logs)
			}
			got, ok := testMetrics(t, f.ctx).GaugeValue("io.cassandrareaper.service.RepairRunner.repairProgress.test." + f.unit.ID.String())
			if !ok || got != 0.25 {
				t.Errorf("repairProgress = %v, %v; want 0.25 (1 of 4 segments done)", got, ok)
			}
		})
	}
}

// repairRunnerEmptyReplicas answers no replica for any segment.
type repairRunnerEmptyReplicas struct{}

func (repairRunnerEmptyReplicas) getDCsByNodeForRepairSegment(context.Context, core.Cluster, core.Segment, string,
	core.RepairUnit) (map[string]string, error) {
	return map[string]string{}, nil
}

// A segment with no potential replica fails the run, and, as in Java, startNextSegment still goes
// on to connect to the (empty) replica list.
func TestRepairRunner_startNextSegmentNoReplicasGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.setRunState(t, core.RunStateRunning)
	segmentsBusyCluster(t, f.ctx)
	facade := testFacade(t, f.ctx)
	r, err := newRepairRunnerWithService(context.Background(), f.ctx, f.run.ID, facade,
		f.ctx.Storage.RepairRunDao(), repairRunnerEmptyReplicas{})
	if err != nil {
		t.Fatal(err)
	}
	f.manager.addRunner(r)

	_ = r.startNextSegment(context.Background())

	if got := f.getRun(t).RunState; got != core.RunStateError {
		t.Errorf("run state = %s, want ERROR", got)
	}
	if n := len(facade.Calls("ConnectEndpoints")); n == 0 {
		t.Error("ConnectEndpoints was not called after the run was failed")
	}
}

// With the matching host only, a non-subrange incremental segment connects to that endpoint.
func TestRepairRunner_startNextSegmentIncrementalHostGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	segmentsNoIncrementalSleep(t)
	f := newRepairRunnerFixture(t, "test", 1, enginetest.UnitIncremental(true), enginetest.UnitSubrangeIncremental(false))
	hostID := core.NewTimeUUID()
	seg, err := core.NewSegmentBuilder().WithTokenRange(core.NewRingRange(big.NewInt(0), big.NewInt(100))).Build()
	if err != nil {
		t.Fatal(err)
	}
	run, err := f.ctx.Storage.RepairRunDao().AddRepairRun(context.Background(),
		core.NewRepairRunBuilder(f.cluster.Name, f.unit.ID).WithIntensity(0.5).WithSegmentCount(1).
			WithRepairParallelism(core.RepairParallelismParallel).WithTables([]string{"table1"}),
		[]core.RepairSegmentBuilder{core.NewRepairSegmentBuilder(seg, f.unit.ID).WithHostID(hostID)})
	if err != nil {
		t.Fatal(err)
	}
	f.run = run
	f.setRunState(t, core.RunStateRunning)
	segmentsBusyCluster(t, f.ctx)
	facade := testFacade(t, f.ctx)
	facade.GetEndpointToHostIDFn = func(context.Context, core.Cluster) (map[string]string, error) {
		return map[string]string{"127.0.0.1": hostID.String(), "127.0.0.2": core.NewTimeUUID().String()}, nil
	}
	r := f.newRunner(t)

	if err := r.startNextSegment(context.Background()); err != nil {
		t.Fatal(err)
	}

	calls := facade.Calls("ConnectEndpoints")
	if len(calls) == 0 {
		t.Fatal("ConnectEndpoints was not called")
	}
	if got := calls[0].Args[1].([]string); len(got) != 1 || got[0] != "127.0.0.1" {
		t.Errorf("connected to %v, want only the node of the segment's host", got)
	}
}

// With nothing to start, startNextSegment publishes the progress; once every segment is done it
// ends the run and arms no retry.
func TestRepairRunner_startNextSegmentProgressGoExtra(t *testing.T) {
	for _, doneSegments := range []int{2, 4} {
		checkNoGoroutineLeak(t)
		f := newRepairRunnerFixture(t, "test", 4)
		f.setRunState(t, core.RunStateRunning)
		segmentsBusyCluster(t, f.ctx)
		bg := context.Background()
		segs, err := f.ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(bg, f.run.ID)
		if err != nil {
			t.Fatal(err)
		}
		repairRunnerMarkDone(t, f.ctx, segs[:doneSegments]...)
		r := f.newRunner(t)
		f.manager.addRunner(r)

		if err := r.startNextSegment(bg); err != nil {
			t.Fatal(err)
		}

		want := float64(doneSegments) / 4
		got, ok := testMetrics(t, f.ctx).GaugeValue("io.cassandrareaper.service.RepairRunner.repairProgress.test." + f.unit.ID.String())
		if !ok || got != want {
			t.Errorf("%d done: repairProgress = %v, %v; want %v", doneSegments, got, ok, want)
		}
		wantRetries := 1
		wantState := core.RunStateRunning
		if doneSegments == 4 {
			wantRetries, wantState = 0, core.RunStateDone
		}
		if n := f.manager.pendingRetries(); n != wantRetries {
			t.Errorf("%d done: pendingRetries = %d, want %d", doneSegments, n, wantRetries)
		}
		if got := f.getRun(t).RunState; got != wantState {
			t.Errorf("%d done: run state = %s, want %s", doneSegments, got, wantState)
		}
	}
}

// A node with exactly the maximum of pending compactions is still fit for a repair.
func TestRepairRunner_pendingCompactionsLimitGoExtra(t *testing.T) {
	for _, c := range []struct {
		pending int
		want    int
	}{{5, 1}, {6, 0}} {
		checkNoGoroutineLeak(t)
		resetSegmentRunners(t)
		f := newRepairRunnerFixture(t, "test", 1)
		f.setRunState(t, core.RunStateRunning)
		f.ctx.Config.MaxPendingCompactions = 5
		segmentsBusyCluster(t, f.ctx)
		testFacade(t, f.ctx).ListActiveCompactionsFn = segmentsCompactions(c.pending)
		submits := &segmentsSubmitRecorder{}
		f.manager.submitSegmentHook = submits.hook
		r := f.newRunner(t)

		if err := r.startNextSegment(context.Background()); err != nil {
			t.Fatal(err)
		}

		if got := submits.count(); got != c.want {
			t.Errorf("%d pending: segments submitted = %d, want %d", c.pending, got, c.want)
		}
	}
}

// UpdateLastEvent logs the event it stored, and only that.
func TestRepairRunner_updateLastEventLogGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.setRunState(t, core.RunStateRunning)

	f.newRunner(t).UpdateLastEvent("something happened")

	if !strings.Contains(logs.String(), "msg=\"something happened\"") {
		t.Errorf("event not logged:\n%s", logs)
	}
	if strings.Contains(logs.String(), "Failed to update lastEvent") {
		t.Errorf("failure logged for a stored event:\n%s", logs)
	}
}

// A schedule cause without an id does not make a schedule lookup that fails.
func TestRepairRunner_updateScheduleMetricsEmptyIDGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newRepairRunnerFixture(t, "test", 1)
	r := f.newRunner(t)
	for _, cause := range []string{"scheduled run (schedule id )", "scheduled run (schedule id "} {
		run := f.getRun(t)
		run.Cause = cause
		r.updateScheduleMetricsIfScheduled(context.Background(), run, f.ctx.Clock.Now())
	}
	if strings.Contains(logs.String(), "Failed to update schedule metrics") {
		t.Errorf("an empty id was looked up:\n%s", logs)
	}
}

// repairRunnerMarkDone stores segs as DONE, started and ended now.
func repairRunnerMarkDone(t *testing.T, ctx *AppContext, segs ...core.RepairSegment) {
	t.Helper()
	for _, s := range segs {
		done, err := s.With().WithState(core.SegmentStateDone).
			WithStartTime(ctx.Clock.Now()).WithEndTime(ctx.Clock.Now()).Build()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ctx.Storage.RepairSegmentDao().UpdateRepairSegment(context.Background(), done); err != nil {
			t.Fatal(err)
		}
	}
}

// repairRunnerNoStateRunDao fails the test on an update that writes the run's state.
type repairRunnerNoStateRunDao struct {
	storage.RepairRunDAO
	t    *testing.T
	kept atomic.Int32
}

func (d *repairRunnerNoStateRunDao) UpdateRepairRun(context.Context, core.RepairRun) (bool, error) {
	d.t.Error("the update writes the run's state")
	return true, nil
}

func (d *repairRunnerNoStateRunDao) UpdateRepairRunKeepingState(ctx context.Context, run core.RepairRun) (bool, error) {
	d.kept.Add(1)
	return d.RepairRunDAO.UpdateRepairRunKeepingState(ctx, run)
}

// Java passes Optional.of(false) to updateRepairRun in these two places, so that on Cassandra they
// do not undo a pause or an abort by another instance.
func TestRepairRunner_updatesThatKeepStateGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newRepairRunnerFixture(t, "test", 1)
	dao := &repairRunnerNoStateRunDao{RepairRunDAO: f.ctx.Storage.RepairRunDao(), t: t}
	f.manager.repairRunDao = dao
	if _, err := f.manager.UpdateRepairRunIntensity(context.Background(), f.run, 0.1); err != nil {
		t.Fatal(err)
	}
	r, err := NewRepairRunner(context.Background(), f.ctx, f.run.ID, f.ctx.ClusterFacade, dao)
	if err != nil {
		t.Fatal(err)
	}
	run := f.run
	run.Tables = nil
	if _, err := r.fixMissingRepairRunTables(context.Background(), run, f.unit); err != nil {
		t.Fatal(err)
	}
	if n := dao.kept.Load(); n != 2 {
		t.Errorf("%d updates that keep the state, want 2", n)
	}
}
