package service

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// Java's SchedulingManagerTest mocks storage, RepairManager and RepairRunService. Here storage is
// a real SQLite store, the RepairManager is real (retry delay 1 h, a cluster too busy to repair,
// so a started runner arms a retry and does nothing), and RepairRunService is
// schedulingRegistrar, which stores a NOT_STARTED run and counts calls. "startRepairRun called
// once" is checked as: the registrar's run is RUNNING in storage and has a runner.

// schedulingRegistrar stands in for Java's mocked RepairRunService: it stores a NOT_STARTED run
// of the unit with the given cause and owner.
type schedulingRegistrar struct {
	t     *testing.T
	ctx   *AppContext
	mu    sync.Mutex
	calls int
	runs  []core.RepairRun
	err   error // returned instead of registering, when set
}

func (r *schedulingRegistrar) RegisterRepairRun(_ context.Context, _ core.Cluster, unit core.RepairUnit,
	cause *string, owner string, _ int, _ core.RepairParallelism, _ float64, _ bool) (core.RepairRun, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	if r.err != nil {
		return core.RepairRun{}, r.err
	}
	run, _ := enginetest.AddRunWithSegments(r.t, r.ctx.Storage, unit, 1)
	b := run.With().WithOwner(owner)
	if cause != nil {
		b = b.WithCause(*cause)
	}
	run, err := b.Build(run.ID)
	if err != nil {
		return core.RepairRun{}, err
	}
	if _, err := r.ctx.Storage.RepairRunDao().UpdateRepairRun(context.Background(), run); err != nil {
		return core.RepairRun{}, err
	}
	r.runs = append(r.runs, run)
	return run, nil
}

func (r *schedulingRegistrar) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func (r *schedulingRegistrar) registered() []core.RepairRun {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.runs)
}

// schedulingFixture is a stored cluster "test" with a unit of keyspace "test", a RepairManager on
// the context and a SchedulingManager built with the registrar.
type schedulingFixture struct {
	ctx       *AppContext
	manager   *RepairManager
	unit      core.RepairUnit
	registrar *schedulingRegistrar
	sm        *SchedulingManager
}

func newSchedulingFixture(t *testing.T, opts ...enginetest.UnitOption) *schedulingFixture {
	t.Helper()
	ctx := newTestContext(t)
	m := newRepairManagerForTest(t, ctx, time.Hour)
	segmentsBusyCluster(t, ctx)
	cluster := enginetest.AddCluster(t, ctx.Storage, "test")
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "test", opts...)
	reg := &schedulingRegistrar{t: t, ctx: ctx}
	return &schedulingFixture{
		ctx: ctx, manager: m, unit: unit, registrar: reg,
		sm: newSchedulingManagerWith(ctx, reg, ctx.Storage.RepairRunDao()),
	}
}

// schedulingIncremental is the Java tests' incremental, subrange-incremental unit.
func schedulingIncremental() []enginetest.UnitOption {
	return []enginetest.UnitOption{enginetest.UnitIncremental(true), enginetest.UnitSubrangeIncremental(true)}
}

// schedulingAddSchedule stores a schedule of the fixture's unit: every day, next activation now,
// PARALLEL, intensity 1, 10 segments per node, then mod.
func schedulingAddSchedule(t *testing.T, f *schedulingFixture,
	mod func(core.RepairScheduleBuilder) core.RepairScheduleBuilder) core.RepairSchedule {
	t.Helper()
	b := core.NewRepairScheduleBuilder(f.unit.ID).
		WithDaysBetween(1).
		WithNextActivation(f.ctx.Clock.Now()).
		WithRepairParallelism(core.RepairParallelismParallel).
		WithIntensity(1).
		WithSegmentCountPerNode(10)
	if mod != nil {
		b = mod(b)
	}
	s, err := f.ctx.Storage.RepairScheduleDao().AddRepairSchedule(context.Background(), b)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// schedulingCause is the cause of a run started by the schedule (Java test's literal).
func schedulingCause(id core.UUID) string {
	return "scheduled run (schedule id " + id.String() + ")"
}

// schedulingAddRun stores a run of the fixture's unit in state with cause; a started run began an
// hour ago and a terminated one ended `ended` ago.
func schedulingAddRun(t *testing.T, f *schedulingFixture, state core.RunState, cause string, ended time.Duration) core.RepairRun {
	t.Helper()
	run, _ := enginetest.AddRunWithSegments(t, f.ctx.Storage, f.unit, 1)
	now := f.ctx.Clock.Now()
	b := run.With().WithRunState(state).WithCause(cause)
	if state != core.RunStateNotStarted {
		b = b.WithStartTime(now.Add(-time.Hour))
	}
	if state.IsTerminated() {
		b = b.WithEndTime(now.Add(-ended))
	}
	if state == core.RunStatePaused {
		b = b.WithPauseTime(now.Add(-time.Minute))
	}
	run, err := b.Build(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ctx.Storage.RepairRunDao().UpdateRepairRun(context.Background(), run); err != nil {
		t.Fatal(err)
	}
	return run
}

func schedulingGetSchedule(t *testing.T, f *schedulingFixture, id core.UUID) core.RepairSchedule {
	t.Helper()
	s, ok, err := f.ctx.Storage.RepairScheduleDao().GetRepairSchedule(context.Background(), id)
	if err != nil || !ok {
		t.Fatalf("GetRepairSchedule(%s): ok=%v err=%v", id, ok, err)
	}
	return s
}

// schedulingLeads makes ctx distributed with the running reapers and answers whether it leads.
func schedulingLeads(t *testing.T, f *schedulingFixture, reapers []core.UUID) bool {
	t.Helper()
	distribute(f.ctx, len(reapers)).running = reapers
	f.ctx.IsDistributed.Store(true)
	leads, err := f.sm.currentReaperIsSchedulingLeader(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return leads
}

// schedulingReapers are the ids of five instances.
func schedulingReapers() []core.UUID {
	ids := make([]core.UUID, 5)
	for i := range ids {
		ids[i] = core.NewTimeUUID()
	}
	return ids
}

func TestSchedulingManager_testCurrentReaperIsSchedulingLeader(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	f.ctx.ReaperInstanceID = core.NewTimeUUID()
	if !schedulingLeads(t, f, append(schedulingReapers(), f.ctx.ReaperInstanceID)) {
		t.Fatal("The eldest Reaper instance should be the scheduling leader")
	}
}

func TestSchedulingManager_testCurrentReaperIsNotSchedulingLeader(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	others := schedulingReapers()
	f.ctx.ReaperInstanceID = core.NewTimeUUID()
	if schedulingLeads(t, f, append(others, f.ctx.ReaperInstanceID)) {
		t.Fatal("The eldest Reaper instance should be the scheduling leader")
	}
}

func TestSchedulingManager_testCurrentReaperIsSchedulingLeaderEmptyList(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	if schedulingLeads(t, newSchedulingFixture(t), nil) {
		t.Fatal("If we cannot get the list of running reapers, none should be scheduling leader")
	}
	if want := "No running reapers found but running in distributed mode. No scheduling leader can be elected and no scheduled run will start."; logs.Count(want) != 1 {
		t.Errorf("log lacks %q:\n%s", want, logs)
	}
}

// The instances agree on Java's order of UUIDs, which compares signed numbers, so that Java and Go
// instances on one keyspace have one leader. An instance that is alone leads whatever is stored.
func TestSchedulingManager_leaderAsJavaGoExtra(t *testing.T) {
	negative, positive := core.MustParseUUID("f0000000-0494-11f2-8d75-13a6748773c2"), core.MustParseUUID("10000000-0494-11f2-8d75-13a6748773c2")
	for _, c := range []struct {
		id    core.UUID
		leads bool
	}{{negative, true}, {positive, false}} {
		f := newSchedulingFixture(t)
		f.ctx.ReaperInstanceID = c.id
		if got := schedulingLeads(t, f, []core.UUID{positive, negative}); got != c.leads {
			t.Errorf("%s leads = %v, want %v", c.id, got, c.leads)
		}
		f.ctx.IsDistributed.Store(false)
		if leads, err := f.sm.currentReaperIsSchedulingLeader(context.Background()); err != nil || !leads {
			t.Errorf("%s alone: leads = %v, %v", c.id, leads, err)
		}
	}
}

// Without the list of instances no schedule is started; the failure is logged.
func TestSchedulingManager_leaderUnknownGoExtra(t *testing.T) {
	logs := repairRunnerLogs(t)
	f := newSchedulingFixture(t)
	schedulingAddSchedule(t, f, nil)
	distribute(f.ctx, 2).countErr = errors.New("storage down")
	f.ctx.IsDistributed.Store(true)
	f.ctx.IsRunning.Store(true)
	f.sm.Run(context.Background())
	if n := f.registrar.callCount(); n != 0 {
		t.Errorf("%d runs registered", n)
	}
	if logs.Count("Failed managing repair schedules") != 1 || logs.Count("storage down") != 1 {
		t.Errorf("log:\n%s", logs)
	}
}

func TestSchedulingManager_lastRepairRunIsOldEnoughTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	f.ctx.Config.PercentRepairedCheckIntervalMinutes = 1
	run := schedulingAddRun(t, f, core.RunStateDone, "", 5*time.Minute)
	schedule := schedulingAddSchedule(t, f, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithLastRun(run.ID).WithPercentUnrepairedThreshold(5)
	})
	ok, err := f.sm.lastRepairRunIsOldEnough(context.Background(), schedule)
	if err != nil || !ok {
		t.Fatalf("Enough time must pass since last run to trigger a new one: got %v, %v", ok, err)
	}
}

func TestSchedulingManager_lastRepairRunIsNotOldEnoughTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	f.ctx.Config.PercentRepairedCheckIntervalMinutes = 10
	run := schedulingAddRun(t, f, core.RunStateDone, "", time.Minute)
	schedule := schedulingAddSchedule(t, f, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithLastRun(run.ID).WithPercentUnrepairedThreshold(5)
	})
	ok, err := f.sm.lastRepairRunIsOldEnough(context.Background(), schedule)
	if err != nil || ok {
		t.Fatalf("Enough time must pass since last run to trigger a new one: got %v, %v", ok, err)
	}
}

// A schedule without threshold or last run, or whose last run is gone, is always old enough;
// isAfter is strict.
func TestSchedulingManager_lastRepairRunIsOldEnoughGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	f.ctx.Config.PercentRepairedCheckIntervalMinutes = 10
	run := schedulingAddRun(t, f, core.RunStateDone, "", 20*time.Minute) // exactly end + 2*10 min
	cases := []struct {
		name string
		mod  func(core.RepairScheduleBuilder) core.RepairScheduleBuilder
		want bool
	}{
		{"no threshold", func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder { return b.WithLastRun(run.ID) }, true},
		{"no last run", func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
			return b.WithPercentUnrepairedThreshold(5)
		}, true},
		{"unknown last run", func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
			return b.WithPercentUnrepairedThreshold(5).WithLastRun(core.NewTimeUUID())
		}, true},
		{"now equals next allowed time", func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
			return b.WithPercentUnrepairedThreshold(5).WithLastRun(run.ID)
		}, false},
	}
	for _, c := range cases {
		got, err := f.sm.lastRepairRunIsOldEnough(context.Background(), schedulingAddSchedule(t, f, c.mod))
		if err != nil || got != c.want {
			t.Errorf("%s: got %v, %v; want %v", c.name, got, err, c.want)
		}
	}
}

func TestSchedulingManager_cleanupMetricsRegistryTest(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	f.ctx.Config.PercentRepairedCheckIntervalMinutes = 10
	reg := testMetrics(t, f.ctx)
	// Java's test registers names without the class prefix, which no real gauge has (the Java bug,
	// fixed 2026-12-16): Go registers both schedule gauges under their real names.
	var schedules []core.RepairSchedule
	gaugeNames := func(id core.UUID) []string {
		return []string{
			scheduleMetricName(MillisSinceLastRepairMetricName, "test", "test", id),
			scheduleMetricName(UnfulfilledRepairScheduleMetricName, "test", "test", id),
		}
	}
	for range 4 {
		id := core.NewTimeUUID()
		for _, name := range gaugeNames(id) {
			if err := reg.Gauge(name, func() float64 { return 0 }); err != nil {
				t.Fatal(err)
			}
		}
		s, err := core.NewRepairScheduleBuilder(id).
			WithDaysBetween(1).
			WithNextActivation(f.ctx.Clock.Now().AddDate(0, 0, 1)).
			WithRepairParallelism(core.RepairParallelismParallel).
			WithIntensity(1).
			WithSegmentCountPerNode(10).
			WithLastRun(core.NewTimeUUID()).
			WithPercentUnrepairedThreshold(5).
			Build(id)
		if err != nil {
			t.Fatal(err)
		}
		schedules = append(schedules, s)
	}

	// Removing a schedule should trigger the removal of its metrics
	f.sm.cleanupMetricsRegistry(schedules[1:])
	var want []string
	for _, s := range schedules[1:] {
		want = append(want, gaugeNames(s.ID)...)
	}
	slices.Sort(want)
	if got := reg.Names(); !slices.Equal(got, want) {
		t.Fatalf("Names() = %v, want %v", got, want)
	}
}

// Only RepairScheduleService's two schedule gauges are cleaned up: other metrics, including
// names that merely contain the metric name, are left alone.
func TestSchedulingManager_cleanupMetricsRegistryGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	reg := testMetrics(t, f.ctx)
	others := []string{
		metrics.Name(MillisSinceLastRepairMetricName, "test", "test", core.NewTimeUUID().String()),
		metrics.Name(repairRunnerClass, "millisSinceLastRepair", "test", core.NewTimeUUID().String()),
		metrics.Name(repairScheduleServiceClass, "otherMetric", "test", "test", core.NewTimeUUID().String()),
	}
	for _, name := range others {
		if err := reg.Gauge(name, func() float64 { return 0 }); err != nil {
			t.Fatal(err)
		}
	}
	f.sm.cleanupMetricsRegistry(nil)
	want := slices.Sorted(slices.Values(others))
	if got := reg.Names(); !slices.Equal(got, want) {
		t.Fatalf("Names() = %v, want %v", got, want)
	}
}

// MaybeRegisterRepairRunCompleted sets lastRun on the schedule the run comes from and leaves the
// cluster's other schedules alone.
func TestSchedulingManager_maybeRegisterRepairRunCompletedGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	a := schedulingAddSchedule(t, f, nil)
	b := schedulingAddSchedule(t, f, nil)
	run := schedulingAddRun(t, f, core.RunStateDone, schedulingCause(a.ID), time.Minute)

	if err := f.sm.MaybeRegisterRepairRunCompleted(context.Background(), run); err != nil {
		t.Fatal(err)
	}
	if got := schedulingGetSchedule(t, f, a.ID).LastRun; got != run.ID {
		t.Errorf("schedule a lastRun = %s, want %s", got, run.ID)
	}
	if got := schedulingGetSchedule(t, f, b.ID).LastRun; !got.IsZero() {
		t.Errorf("schedule b lastRun = %s, want none", got)
	}

	manual := schedulingAddRun(t, f, core.RunStateDone, "manual", time.Minute)
	if err := f.sm.MaybeRegisterRepairRunCompleted(context.Background(), manual); err != nil {
		t.Fatal(err)
	}
	if got := schedulingGetSchedule(t, f, a.ID).LastRun; got != run.ID {
		t.Errorf("a run from no schedule changed schedule a lastRun to %s", got)
	}
}

func TestSchedulingManager_pauseResumeGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	s := schedulingAddSchedule(t, f, nil)
	now := f.ctx.Clock.Now()

	paused, err := f.sm.PauseRepairSchedule(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	stored := schedulingGetSchedule(t, f, s.ID)
	for _, got := range []core.RepairSchedule{paused, stored} {
		if got.State != core.ScheduleStatePaused || !got.PauseTime.Equal(now) {
			t.Errorf("paused: state %s pause time %v, want PAUSED at %v", got.State, got.PauseTime, now)
		}
	}

	resumed, err := f.sm.ResumeRepairSchedule(context.Background(), stored)
	if err != nil {
		t.Fatal(err)
	}
	stored = schedulingGetSchedule(t, f, s.ID)
	for _, got := range []core.RepairSchedule{resumed, stored} {
		if got.State != core.ScheduleStateActive || !got.PauseTime.IsZero() {
			t.Errorf("resumed: state %s pause time %v, want ACTIVE with none", got.State, got.PauseTime)
		}
	}

	unknown, err := s.With().Build(core.NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	for name, call := range map[string]func(context.Context, core.RepairSchedule) (core.RepairSchedule, error){
		"pause": f.sm.PauseRepairSchedule, "resume": f.sm.ResumeRepairSchedule,
	} {
		_, err := call(context.Background(), unknown)
		var ise *IllegalStateError
		if !errors.As(err, &ise) || ise.Message != "failed updating repair schedule "+unknown.ID.String() {
			t.Errorf("%s unknown: err = %v, want IllegalStateError 'failed updating repair schedule %s'", name, err, unknown.ID)
		}
	}
}

// schedulingAssertStarted checks ManageSchedule's answer and whether a run was registered and
// started: Java's verify(repairManager, times(n)).startRepairRun(any()).
func schedulingAssertStarted(t *testing.T, f *schedulingFixture, got bool, err error, want bool) {
	t.Helper()
	if err != nil {
		t.Fatalf("ManageSchedule: %v", err)
	}
	if got != want {
		t.Errorf("ManageSchedule = %v, want %v", got, want)
	}
	if !want {
		if n := f.registrar.callCount(); n != 0 {
			t.Errorf("registerRepairRun called %d times, want never", n)
		}
		if n := len(f.manager.repairRunnersSnapshot()); n != 0 {
			t.Errorf("%d runners started, want none", n)
		}
		return
	}
	runs := f.registrar.registered()
	if len(runs) != 1 {
		t.Fatalf("registerRepairRun called %d times, want once", len(runs))
	}
	stored, ok, err := f.ctx.Storage.RepairRunDao().GetRepairRun(context.Background(), runs[0].ID)
	if err != nil || !ok {
		t.Fatalf("GetRepairRun: ok=%v err=%v", ok, err)
	}
	if stored.RunState != core.RunStateRunning || !segmentsHasRunner(f.manager, stored.ID) {
		t.Errorf("registered run: state %s, runner %v; want RUNNING with a runner",
			stored.RunState, segmentsHasRunner(f.manager, stored.ID))
	}
}

func schedulingStorePercent(f *schedulingFixture, scheduleID core.UUID, percent int) {
	f.ctx.Storage.StorePercentRepairedMetric(core.PercentRepairedMetric{
		Cluster: "test", KeyspaceName: "test", Node: "127.0.0.1", RepairScheduleID: scheduleID,
		TableName: "test", PercentRepaired: percent,
	})
}

func TestSchedulingManager_manageIncRepairAbovePercentThresholdSchedule(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t, schedulingIncremental()...)
	f.ctx.Config.PercentRepairedCheckIntervalMinutes = 10
	// Last repair ended 25 minutes ago (needs to be > 2 * percentRepairedCheckIntervalMinutes)
	last := schedulingAddRun(t, f, core.RunStateDone, "", 25*time.Minute)
	schedule := schedulingAddSchedule(t, f, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithLastRun(last.ID).WithPercentUnrepairedThreshold(5).WithState(core.ScheduleStateActive)
	})
	schedulingStorePercent(f, schedule.ID, 90)

	started, err := f.sm.ManageSchedule(context.Background(), schedule)
	// We're above the threshold and the repair should've started
	schedulingAssertStarted(t, f, started, err, true)
}

func TestSchedulingManager_manageIncRepairBelowPercentThresholdSchedule(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t, schedulingIncremental()...)
	f.ctx.Config.PercentRepairedCheckIntervalMinutes = 10
	last := schedulingAddRun(t, f, core.RunStateDone, "", 5*time.Minute)
	schedule := schedulingAddSchedule(t, f, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithNextActivation(f.ctx.Clock.Now().AddDate(0, 0, 1)).
			WithLastRun(last.ID).WithPercentUnrepairedThreshold(5).WithState(core.ScheduleStateActive)
	})
	schedulingStorePercent(f, schedule.ID, 99)

	started, err := f.sm.ManageSchedule(context.Background(), schedule)
	// We're below the threshold and the repair shouldn't start
	schedulingAssertStarted(t, f, started, err, false)
}

func TestSchedulingManager_managePausedRepairSchedule(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t, schedulingIncremental()...)
	last := schedulingAddRun(t, f, core.RunStateDone, "", 5*time.Minute)
	schedule := schedulingAddSchedule(t, f, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithNextActivation(f.ctx.Clock.Now().AddDate(0, 0, 1)).
			WithLastRun(last.ID).WithPercentUnrepairedThreshold(5).WithState(core.ScheduleStatePaused)
	})

	started, err := f.sm.ManageSchedule(context.Background(), schedule)
	schedulingAssertStarted(t, f, started, err, false)
}

// schedulingDueSchedule is Java's dueSchedule: every 7 days, next activation a minute ago.
func schedulingDueSchedule(t *testing.T, f *schedulingFixture) core.RepairSchedule {
	t.Helper()
	return schedulingAddSchedule(t, f, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithDaysBetween(7).WithNextActivation(f.ctx.Clock.Now().Add(-time.Minute)).
			WithState(core.ScheduleStateActive)
	})
}

// A terminated run (DONE/ERROR/ABORTED) must not block the schedule from firing again.
func TestSchedulingManager_manageScheduleStartsNewRunWhenPreviousRunIsDone(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	schedule := schedulingDueSchedule(t, f)
	schedulingAddRun(t, f, core.RunStateDone, schedulingCause(schedule.ID), 30*time.Minute)

	started, err := f.sm.ManageSchedule(context.Background(), schedule)
	schedulingAssertStarted(t, f, started, err, true)
}

// Deviation (decision 2026-12-17): Java's test of this name asserts that an in-flight run that
// does not come from this schedule (a manual run, or another schedule on the same unit) does NOT
// postpone the schedule, so two runs of one repair unit run at once. That contradicts the intent
// stated in Java's own commit (a7143057, "any active run on the unit, or a not-started run from
// this schedule"). Go postpones: any RUNNING or PAUSED run of the unit blocks the schedule.
func TestSchedulingManager_manageScheduleStartsNewRunWhenActiveRunIsFromAnotherCause(t *testing.T) {
	for _, state := range []core.RunState{core.RunStateRunning, core.RunStatePaused} {
		t.Run(state.String(), func(t *testing.T) {
			checkNoGoroutineLeak(t)
			f := newSchedulingFixture(t)
			schedule := schedulingDueSchedule(t, f)
			for _, cause := range []string{"manual run", schedulingCause(core.NewTimeUUID())} {
				schedulingAddRun(t, f, state, cause, 0)
			}

			started, err := f.sm.ManageSchedule(context.Background(), schedule)
			schedulingAssertStarted(t, f, started, err, false)
		})
	}
}

// A NOT_STARTED run from another cause is not in flight: it does not postpone the schedule
// (pre-#1672 Java, and Java's #1686 intent).
func TestSchedulingManager_manageScheduleNotStartedRunFromAnotherCauseGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	schedule := schedulingDueSchedule(t, f)
	schedulingAddRun(t, f, core.RunStateNotStarted, "manual run", 0)

	started, err := f.sm.ManageSchedule(context.Background(), schedule)
	schedulingAssertStarted(t, f, started, err, true)
}

// Counterpart to the above: an in-flight run from this schedule must postpone the trigger rather
// than start a concurrent run.
//
// Deviation (decision 2026-12-18): the postponed schedule keeps its next activation (Java moves it
// to the following one; Java's test does not check it).
func TestSchedulingManager_manageScheduleDoesNotStartNewRunWhenPreviousRunIsActive(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	schedule := schedulingDueSchedule(t, f)
	schedulingAddRun(t, f, core.RunStateRunning, schedulingCause(schedule.ID), 0)

	started, err := f.sm.ManageSchedule(context.Background(), schedule)
	schedulingAssertStarted(t, f, started, err, false)
	if got := schedulingGetSchedule(t, f, schedule.ID).NextActivation; !got.Equal(schedule.NextActivation) {
		t.Errorf("stored nextActivation = %v, want it kept at %v", got, schedule.NextActivation)
	}
}

// Deviation (decision 2026-12-18): a due schedule postponed by an in-flight (RUNNING or PAUSED)
// run of its unit keeps its next activation, so it stays due and starts a run on the first
// ManageSchedule after the blocking run ends, then moves to its following activation. Java moves
// the activation before the check and silently skips a whole cycle.
func TestSchedulingManager_manageSchedulePostponedTriggerStaysDueGoExtra(t *testing.T) {
	for _, blocker := range []core.RunState{core.RunStateRunning, core.RunStatePaused} {
		for _, end := range []core.RunState{core.RunStateDone, core.RunStateAborted} {
			t.Run(blocker.String()+"_then_"+end.String(), func(t *testing.T) {
				checkNoGoroutineLeak(t)
				f := newSchedulingFixture(t)
				schedule := schedulingDueSchedule(t, f)
				run := schedulingAddRun(t, f, blocker, "manual run", 0)

				for tick := 0; tick < 2; tick++ { // every tick while blocked: postponed, still due
					started, err := f.sm.ManageSchedule(context.Background(), schedulingGetSchedule(t, f, schedule.ID))
					schedulingAssertStarted(t, f, started, err, false)
					if got := schedulingGetSchedule(t, f, schedule.ID).NextActivation; !got.Equal(schedule.NextActivation) {
						t.Fatalf("tick %d: stored nextActivation = %v, want it kept at %v", tick, got, schedule.NextActivation)
					}
				}

				ended, err := run.With().WithRunState(end).WithEndTime(f.ctx.Clock.Now()).Build(run.ID)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.ctx.Storage.RepairRunDao().UpdateRepairRun(context.Background(), ended); err != nil {
					t.Fatal(err)
				}
				started, err := f.sm.ManageSchedule(context.Background(), schedulingGetSchedule(t, f, schedule.ID))
				schedulingAssertStarted(t, f, started, err, true)
				want := schedule.NextActivation.AddDate(0, 0, 7)
				if got := schedulingGetSchedule(t, f, schedule.ID).NextActivation; !got.Equal(want) {
					t.Errorf("after the run started: nextActivation = %v, want %v", got, want)
				}
			})
		}
	}
}

// A NOT_STARTED run from the schedule blocks it too; a schedule not due records itself as the
// next activated one.
func TestSchedulingManager_manageScheduleGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	due := schedulingDueSchedule(t, f)
	schedulingAddRun(t, f, core.RunStateNotStarted, schedulingCause(due.ID), 0)
	started, err := f.sm.ManageSchedule(context.Background(), due)
	schedulingAssertStarted(t, f, started, err, false)

	later := schedulingAddSchedule(t, f, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithNextActivation(f.ctx.Clock.Now().Add(2 * time.Hour))
	})
	sooner := schedulingAddSchedule(t, f, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithNextActivation(f.ctx.Clock.Now().Add(time.Hour))
	})
	for _, s := range []core.RepairSchedule{later, sooner, later} {
		if started, err := f.sm.ManageSchedule(context.Background(), s); started || err != nil {
			t.Fatalf("ManageSchedule(not due) = %v, %v", started, err)
		}
	}
	if f.sm.nextActivatedSchedule == nil || f.sm.nextActivatedSchedule.ID != sooner.ID {
		t.Errorf("nextActivatedSchedule = %v, want %s", f.sm.nextActivatedSchedule, sooner.ID)
	}

	deleted, err := sooner.With().WithState(core.ScheduleStateDeleted).Build(sooner.ID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.sm.ManageSchedule(context.Background(), deleted)
	if err == nil || err.Error() != "illegal schedule state in call to manageSchedule(..): DELETED" {
		t.Errorf("ManageSchedule(DELETED) err = %v", err)
	}
}

// A ReaperException from registering the run is logged and the schedule is not started; an
// IllegalStateException reaches run(), which logs it as a database connection problem.
func TestSchedulingManager_manageScheduleRegisterErrorsGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newSchedulingFixture(t)
	schedule := schedulingDueSchedule(t, f)

	f.registrar.err = core.NewReaperError("cannot register")
	started, err := f.sm.ManageSchedule(context.Background(), schedule)
	if started || err != nil {
		t.Fatalf("ManageSchedule = %v, %v; want false, nil", started, err)
	}
	if !strings.Contains(logs.String(), "cannot register") {
		t.Errorf("log lacks the ReaperException message:\n%s", logs)
	}

	f.registrar.err = &IllegalStateError{Message: "closed"}
	schedulingDueSchedule(t, f)
	f.sm.Run(context.Background())
	if !strings.Contains(logs.String(), "Error while scheduling repairs due to a connection problem with the database") {
		t.Errorf("log lacks the connection problem line:\n%s", logs)
	}
}

func TestSchedulingManager_shouldLogErrorAndContinueRunningWhenSchedulingExceptionOccurs(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newSchedulingFixture(t)
	if err := f.ctx.Storage.Close(); err != nil {
		t.Fatal(err)
	}

	f.sm.Run(context.Background())

	if !f.ctx.IsRunning.Load() {
		t.Error("Reaper context should remain running after scheduling exception")
	}
	if !strings.Contains(logs.String(), "Failed managing repair schedules") {
		t.Errorf("log lacks 'Failed managing repair schedules':\n%s", logs)
	}
}

// Java's loop is inside the try: one failing schedule ends the pass, and later schedules wait
// for the next one.
func TestSchedulingManager_runStopsPassOnErrorGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newSchedulingFixture(t)
	broken := schedulingAddSchedule(t, f, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithState(core.ScheduleStateDeleted)
	})
	due := schedulingDueSchedule(t, f)

	f.sm.Run(context.Background())

	if !strings.Contains(logs.String(), "Failed managing repair schedule with id '"+broken.ID.String()+"'") {
		t.Errorf("log lacks the failing schedule's line:\n%s", logs)
	}
	if n := f.registrar.callCount(); n != 0 {
		t.Errorf("registerRepairRun called %d times, want 0", n)
	}
	if got := schedulingGetSchedule(t, f, due.ID).NextActivation; !got.Equal(due.NextActivation) {
		t.Errorf("due schedule was managed: nextActivation %v, want %v", got, due.NextActivation)
	}
}

// Run starts every due schedule, and does nothing once Reaper stops running.
func TestSchedulingManager_runGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	f.ctx.IsRunning.Store(false)
	schedule := schedulingDueSchedule(t, f)
	f.sm.Run(context.Background())
	if n := f.registrar.callCount(); n != 0 {
		t.Fatalf("Run while not running registered %d runs", n)
	}

	f.ctx.IsRunning.Store(true)
	f.sm.Run(context.Background())
	schedulingAssertStarted(t, f, true, nil, true)
	if got := schedulingGetSchedule(t, f, schedule.ID).NextActivation; !got.Equal(schedule.NextActivation.AddDate(0, 0, 7)) {
		t.Errorf("nextActivation = %v, want a week later", got)
	}
}

// schedulingCountingMetrics counts Names calls, one per Run (cleanupMetricsRegistry), and
// panics on the first.
type schedulingCountingMetrics struct {
	*enginetest.MetricsRegistry
	calls atomic.Int64
}

func (r *schedulingCountingMetrics) Names() []string {
	if r.calls.Add(1) == 1 {
		panic("first run fails")
	}
	return r.MetricsRegistry.Names()
}

// Start runs Run after the initial delay and then every period, a failing Run does not stop
// later ones, and Stop returns promptly with nothing left running.
func TestSchedulingManager_startStopGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newSchedulingFixture(t)
	reg := &schedulingCountingMetrics{MetricsRegistry: enginetest.NewMetricsRegistry()}
	f.ctx.Metrics = reg
	f.sm.initialDelay = func() time.Duration { return time.Millisecond }
	f.sm.period = 10 * time.Millisecond

	f.sm.Stop() // before Start: a no-op
	f.sm.Start(context.Background())
	f.sm.Start(context.Background()) // already started: a no-op
	deadline := time.Now().Add(5 * time.Second)
	for reg.calls.Load() < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("Run ran %d times in 5 s", reg.calls.Load())
		}
		time.Sleep(time.Millisecond)
	}
	stopped := make(chan struct{})
	go func() { f.sm.Stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not return")
	}
	n := reg.calls.Load()
	time.Sleep(50 * time.Millisecond)
	if got := reg.calls.Load(); got != n {
		t.Errorf("Run ran %d more times after Stop", got-n)
	}
	if !strings.Contains(logs.String(), "Failed managing repair schedules") ||
		!strings.Contains(logs.String(), "Starting new SchedulingManager instance") {
		t.Errorf("log lacks the start line or the first run's failure:\n%s", logs)
	}
	f.sm.Stop() // twice: a no-op
}

// The default initial delay is in [1000, 2000) ms and the default period 60 s.
func TestSchedulingManager_startDefaultsGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	if f.sm.period != 60*time.Second {
		t.Errorf("period = %v, want 60s", f.sm.period)
	}
	for range 1000 {
		if d := f.sm.initialDelay(); d < time.Second || d >= 2*time.Second {
			t.Fatalf("initial delay %v outside [1s, 2s)", d)
		}
	}
}

// schedulingTrace records, in order, the calls ManageSchedule makes to the storage DAOs, the clock
// and the RepairRunService, and fails the call named by fail. Storage.GetPercentRepairedMetrics is
// not a DAO call and is not traced.
type schedulingTrace struct {
	*eventTrace
	fail string
	// lostUpdate makes UpdateRepairSchedule answer false and store nothing.
	lostUpdate bool
}

func (s *schedulingTrace) call(name string) error {
	s.add(name)
	if name == s.fail {
		return errSegmentFault
	}
	return nil
}

type tracedSchedulingUnitDao struct {
	storage.RepairUnitDAO
	trace *schedulingTrace
}

func (d tracedSchedulingUnitDao) GetRepairUnit(ctx context.Context, id core.UUID) (core.RepairUnit, error) {
	if err := d.trace.call("GetRepairUnit"); err != nil {
		return core.RepairUnit{}, err
	}
	return d.RepairUnitDAO.GetRepairUnit(ctx, id)
}

type tracedSchedulingClusterDao struct {
	storage.ClusterDAO
	trace *schedulingTrace
}

func (d tracedSchedulingClusterDao) GetCluster(ctx context.Context, name string) (core.Cluster, error) {
	if err := d.trace.call("GetCluster"); err != nil {
		return core.Cluster{}, err
	}
	return d.ClusterDAO.GetCluster(ctx, name)
}

type tracedSchedulingScheduleDao struct {
	storage.RepairScheduleDAO
	trace *schedulingTrace
}

func (d tracedSchedulingScheduleDao) UpdateRepairSchedule(ctx context.Context, s core.RepairSchedule) (bool, error) {
	if err := d.trace.call("UpdateRepairSchedule"); err != nil {
		return false, err
	}
	if d.trace.lostUpdate {
		return false, nil
	}
	return d.RepairScheduleDAO.UpdateRepairSchedule(ctx, s)
}

type tracedSchedulingRunDao struct {
	storage.RepairRunDAO
	trace *schedulingTrace
}

func (d tracedSchedulingRunDao) GetRepairRun(ctx context.Context, id core.UUID) (core.RepairRun, bool, error) {
	if err := d.trace.call("GetRepairRun"); err != nil {
		return core.RepairRun{}, false, err
	}
	return d.RepairRunDAO.GetRepairRun(ctx, id)
}

func (d tracedSchedulingRunDao) GetRepairRunsForUnit(ctx context.Context, unitID core.UUID) ([]core.RepairRun, error) {
	if err := d.trace.call("GetRepairRunsForUnit"); err != nil {
		return nil, err
	}
	return d.RepairRunDAO.GetRepairRunsForUnit(ctx, unitID)
}

func (d tracedSchedulingRunDao) UpdateRepairRun(ctx context.Context, run core.RepairRun) (bool, error) {
	if err := d.trace.call("UpdateRepairRun"); err != nil {
		return false, err
	}
	return d.RepairRunDAO.UpdateRepairRun(ctx, run)
}

type tracedSchedulingClock struct {
	Clock
	trace *schedulingTrace
}

func (c tracedSchedulingClock) Now() time.Time {
	c.trace.add("clock")
	return c.Clock.Now()
}

// tracedSchedulingRegistrar answers run, or err.
type tracedSchedulingRegistrar struct {
	trace *schedulingTrace
	run   core.RepairRun
	err   error
}

func (r tracedSchedulingRegistrar) RegisterRepairRun(context.Context, core.Cluster, core.RepairUnit,
	*string, string, int, core.RepairParallelism, float64, bool) (core.RepairRun, error) {
	r.trace.add("RegisterRepairRun")
	return r.run, r.err
}

// The exact sequence of reads, writes and logs of ManageSchedule on every path, and what each
// path leaves behind: the stored activation and the remembered next schedule. The unit is
// incremental, 90% repaired, and its last run ended 25 minutes ago. The run that is registered is
// PAUSED, so that starting it spawns no runner, whose logs would interleave.
func TestSchedulingManager_manageScheduleSideEffectsGoExtra(t *testing.T) {
	const (
		unrepaired = "DEBUG Current unrepaired percent for schedule SCHEDULE is 10 and threshold is 5"
		shouldRun  = "INFO repair unit 'UNIT' should be repaired based on RepairSchedule with id 'SCHEDULE'"
	)
	// Java: DateTime.now().minusMinutes(..), for the metrics it reads
	checked := []string{"GetRepairUnit", "clock", unrepaired}
	due := slices.Concat(checked, []string{"clock", shouldRun, "GetRepairRunsForUnit"})
	moved := slices.Concat(due, []string{"UpdateRepairSchedule"})
	registered := slices.Concat(moved, []string{"GetCluster", "RegisterRepairRun"})
	starting := slices.Concat(registered, []string{"INFO Starting a run with id #RUN with current state 'PAUSED'"})
	started := slices.Concat(starting, []string{"UpdateRepairRun"})
	lastRunRead := slices.Concat(checked, []string{"clock", "GetRepairRun"})
	lastRunChecked := slices.Concat(lastRunRead, []string{"clock"})
	registerErr := errors.New("cannot register")

	cases := []struct {
		name         string
		state        core.ScheduleState // default ACTIVE
		in           time.Duration      // next activation, from now
		threshold    int                // default 5
		noActivation bool               // a schedule without next activation, which cannot be moved
		lastRunEnded time.Duration      // default 25 min
		blocked      bool               // a RUNNING run of the unit
		fail         string
		lostUpdate   bool
		registerErr  error
		runState     core.RunState // of the registered run, default PAUSED
		events       []string
		started      bool
		err          string
		moved        bool // the stored next activation is the following one
		remembered   bool // the schedule is now the next activated one
	}{
		{name: "unit read fails", in: -time.Minute, fail: "GetRepairUnit",
			events: []string{"GetRepairUnit"}, err: errSegmentFault.Error()},
		{name: "paused, although due", in: -time.Minute, state: core.ScheduleStatePaused,
			events: slices.Concat(checked, []string{"INFO Repair schedule 'SCHEDULE' is paused"})},
		{name: "deleted, although due", in: -time.Minute, state: core.ScheduleStateDeleted,
			events: checked, err: "illegal schedule state in call to manageSchedule(..): DELETED"},
		{name: "not due, under the threshold", in: time.Hour, threshold: 11,
			events: []string{"GetRepairUnit", "clock", "DEBUG Current unrepaired percent for schedule SCHEDULE is 10 and threshold is 11",
				"clock"},
			remembered: true},
		{name: "not due, last run read fails", in: time.Hour, fail: "GetRepairRun",
			events: lastRunRead, err: errSegmentFault.Error()},
		{name: "not due, last run too recent", in: time.Hour, lastRunEnded: time.Minute,
			events: lastRunChecked, remembered: true},
		{name: "not due, over the threshold", in: time.Hour,
			events:  slices.Concat(lastRunChecked, started[len(checked)+1:]),
			started: true, moved: true},
		{name: "due, does not read the last run", in: -time.Minute,
			events: started, started: true, moved: true},
		{name: "due, cannot be moved", noActivation: true,
			events: slices.Concat(checked, []string{"clock"}), err: "nextActivation(..) must be called before build(..)"},
		{name: "due, runs read fails", in: -time.Minute, fail: "GetRepairRunsForUnit",
			events: due, err: errSegmentFault.Error()},
		{name: "due, postponed", in: -time.Minute, blocked: true,
			events: slices.Concat(due, []string{"INFO there is repair (id BLOCKER) in state 'RUNNING' for repair unit 'UNIT', " +
				"postponing current schedule trigger until next scheduling"})},
		{name: "due, update fails", in: -time.Minute, fail: "UpdateRepairSchedule",
			events: moved, err: errSegmentFault.Error()},
		{name: "due, update stores nothing", in: -time.Minute, lostUpdate: true,
			events: started, started: true},
		{name: "due, cluster read fails", in: -time.Minute, fail: "GetCluster",
			events: slices.Concat(moved, []string{"GetCluster"}), err: errSegmentFault.Error(), moved: true},
		{name: "due, register fails", in: -time.Minute, registerErr: registerErr,
			events: registered, err: registerErr.Error(), moved: true},
		{name: "due, register fails with a ReaperException", in: -time.Minute, registerErr: core.NewReaperError("no nodes"),
			events: slices.Concat(registered, []string{"ERROR no nodes"}), moved: true},
		{name: "due, start fails", in: -time.Minute, fail: "UpdateRepairRun",
			events: started, err: errSegmentFault.Error(), moved: true},
		{name: "due, start fails with a ReaperException", in: -time.Minute, runState: core.RunStateDone,
			events: slices.Concat(registered, []string{"INFO Starting a run with id #RUN with current state 'DONE'",
				"ERROR cannot start run with state: DONE"}), moved: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			f := newSchedulingFixture(t, schedulingIncremental()...)
			f.ctx.Config.PercentRepairedCheckIntervalMinutes = 10
			last := schedulingAddRun(t, f, core.RunStateDone, "", cmp.Or(c.lastRunEnded, 25*time.Minute))
			schedule := schedulingAddSchedule(t, f, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
				return b.WithNextActivation(f.ctx.Clock.Now().Add(c.in)).WithLastRun(last.ID).
					WithPercentUnrepairedThreshold(cmp.Or(c.threshold, 5)).
					WithState(cmp.Or(c.state, core.ScheduleStateActive))
			})
			stored := schedule
			if c.noActivation {
				schedule.NextActivation, schedule.DaysBetween = time.Time{}, 0
			}
			schedulingStorePercent(f, schedule.ID, 90)
			var blocker core.RepairRun
			if c.blocked {
				blocker = schedulingAddRun(t, f, core.RunStateRunning, "manual run", 0)
			}
			other := *f
			other.unit = enginetest.AddRepairUnit(t, f.ctx.Storage, enginetest.AddCluster(t, f.ctx.Storage, "other"), "test")
			run := schedulingAddRun(t, &other, cmp.Or(c.runState, core.RunStatePaused), "", 0)

			trace := &schedulingTrace{eventTrace: traceEvents(t), fail: c.fail, lostUpdate: c.lostUpdate}
			runDao := tracedSchedulingRunDao{f.ctx.Storage.RepairRunDao(), trace}
			f.sm = newSchedulingManagerWith(f.ctx, tracedSchedulingRegistrar{trace, run, c.registerErr}, runDao)
			f.manager.repairRunDao = runDao
			f.ctx.Clock = tracedSchedulingClock{f.ctx.Clock, trace}
			storage.WithFaults(testStorage(t, f.ctx), storage.Faults{
				RepairUnitDao: func(real storage.RepairUnitDAO) storage.RepairUnitDAO {
					return tracedSchedulingUnitDao{real, trace}
				},
				ClusterDao: func(real storage.ClusterDAO) storage.ClusterDAO {
					return tracedSchedulingClusterDao{real, trace}
				},
				RepairScheduleDao: func(real storage.RepairScheduleDAO) storage.RepairScheduleDAO {
					return tracedSchedulingScheduleDao{real, trace}
				},
			})

			got, err := f.sm.ManageSchedule(context.Background(), schedule)

			trace.assert(t, c.events, schedule.ID.String(), "SCHEDULE", f.unit.ID.String(), "UNIT",
				run.ID.String(), "RUN", blocker.ID.String(), "BLOCKER")
			if got != c.started {
				t.Errorf("ManageSchedule = %v, want %v", got, c.started)
			}
			if c.err == "" && err != nil || c.err != "" && (err == nil || err.Error() != c.err) {
				t.Errorf("err = %v, want %q", err, c.err)
			}
			want := stored.NextActivation
			if c.moved {
				want = stored.FollowingActivation()
			}
			if next := schedulingGetSchedule(t, f, schedule.ID).NextActivation; !next.Equal(want) {
				t.Errorf("stored nextActivation = %v, want %v", next, want)
			}
			if next := f.sm.nextActivatedSchedule; (next != nil) != c.remembered || next != nil && next.ID != schedule.ID {
				t.Errorf("nextActivatedSchedule = %v, want it set: %v", next, c.remembered)
			}
		})
	}
}
