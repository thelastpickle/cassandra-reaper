package service

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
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
}

func (r *schedulingRegistrar) RegisterRepairRun(_ context.Context, _ core.Cluster, unit core.RepairUnit,
	cause *string, owner string, _ int, _ core.RepairParallelism, _ float64, _ bool) (core.RepairRun, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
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

// Java's case makes the current instance the eldest of the running Reapers in distributed mode.
// Single instance: the current Reaper is always the leader.
func TestSchedulingManager_testCurrentReaperIsSchedulingLeader(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	if !f.sm.currentReaperIsSchedulingLeader() {
		t.Fatal("The eldest Reaper instance should be the scheduling leader")
	}
}

func TestSchedulingManager_testCurrentReaperIsNotSchedulingLeader(t *testing.T) {
	checkNoGoroutineLeak(t)
	t.Skip("dropped: distributed-only: needs IDistributedStorage.getRunningReapers")
}

// Java returns false for an empty list of running Reapers, in distributed mode only.
func TestSchedulingManager_testCurrentReaperIsSchedulingLeaderEmptyList(t *testing.T) {
	checkNoGoroutineLeak(t)
	t.Skip("dropped: distributed-only: needs IDistributedStorage.getRunningReapers")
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
		{"no last run", func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder { return b.WithPercentUnrepairedThreshold(5) }, true},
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
	var names []string
	var schedules []core.RepairSchedule
	for range 4 {
		id := core.NewTimeUUID()
		name := metrics.Name(MillisSinceLastRepairMetricName, "test", "test", id.String())
		if err := reg.Gauge(name, func() float64 { return 0 }); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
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

	// Removing a schedule should trigger the removal of one metric
	if err := f.sm.cleanupMetricsRegistry(schedules[1:]); err != nil {
		t.Fatal(err)
	}
	slices.Sort(names)
	want := slices.DeleteFunc(slices.Clone(names), func(n string) bool { return n == metrics.Name(MillisSinceLastRepairMetricName, "test", "test", schedules[0].ID.String()) })
	if got := reg.Names(); !slices.Equal(got, want) {
		t.Fatalf("Names() = %v, want %v", got, want)
	}
}

// Real gauge names carry the RepairScheduleService class prefix, so Java's filter matches none
// of them (kept). A matching name with fewer than 4 parts is Java's
// ArrayIndexOutOfBoundsException.
func TestSchedulingManager_cleanupMetricsRegistryGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	reg := testMetrics(t, f.ctx)
	real := scheduleMetricName(MillisSinceLastRepairMetricName, "test", "test", core.NewTimeUUID())
	if err := reg.Gauge(real, func() float64 { return 0 }); err != nil {
		t.Fatal(err)
	}
	if err := f.sm.cleanupMetricsRegistry(nil); err != nil {
		t.Fatal(err)
	}
	if got := reg.Names(); !slices.Equal(got, []string{real}) {
		t.Fatalf("Names() = %v, want the real gauge kept", got)
	}
	if err := reg.Gauge(MillisSinceLastRepairMetricName+".short", func() float64 { return 0 }); err != nil {
		t.Fatal(err)
	}
	if err := f.sm.cleanupMetricsRegistry(nil); err == nil {
		t.Fatal("want an error for a name with fewer than 4 parts")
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
