package service

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

const scheduleSvcDay = 24 * time.Hour

// scheduleSvcFixture stores cluster test-cluster and a unit of keyspace test-keyspace on
// {table1}.
func scheduleSvcFixture(t *testing.T) (*AppContext, core.RepairUnit) {
	t.Helper()
	ctx := newTestContext(t)
	cluster := enginetest.AddCluster(t, ctx.Storage, "test-cluster")
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "test-keyspace")
	return ctx, unit
}

// scheduleSvcAddSchedule stores a schedule of unit built from Java's createScheduleBuilder(),
// changed by edit.
func scheduleSvcAddSchedule(t *testing.T, ctx *AppContext, unit core.RepairUnit,
	edit func(core.RepairScheduleBuilder) core.RepairScheduleBuilder) core.RepairSchedule {
	t.Helper()
	b := core.NewRepairScheduleBuilder(unit.ID).
		WithState(core.ScheduleStateActive).
		WithDaysBetween(7).
		WithNextActivation(ctx.Clock.Now().Add(scheduleSvcDay)).
		WithRepairParallelism(core.RepairParallelismParallel).
		WithIntensity(0.9).
		WithSegmentCountPerNode(16).
		WithOwner("test-owner").
		WithAdaptive(false).
		WithPercentUnrepairedThreshold(10)
	if edit != nil {
		b = edit(b)
	}
	s, err := ctx.Storage.RepairScheduleDao().AddRepairSchedule(context.Background(), b)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// scheduleSvcAddRun stores a run of unit built from Java's createRepairRunBuilder(), changed
// by edit.
func scheduleSvcAddRun(t *testing.T, ctx *AppContext, unit core.RepairUnit,
	edit func(core.RepairRunBuilder) core.RepairRunBuilder) core.RepairRun {
	t.Helper()
	b := core.NewRepairRunBuilder("test-cluster", unit.ID).
		WithIntensity(0.9).
		WithSegmentCount(16).
		WithRepairParallelism(core.RepairParallelismParallel).
		WithTables([]string{"table1"})
	if edit != nil {
		b = edit(b)
	}
	r, err := ctx.Storage.RepairRunDao().AddRepairRun(context.Background(), b, nil)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func scheduleSvcNew(t *testing.T, ctx *AppContext) *RepairScheduleService {
	t.Helper()
	svc, err := NewRepairScheduleService(context.Background(), ctx, ctx.Storage.RepairRunDao())
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

// scheduleSvcUnfulfilled creates the service and reads getUnfulfilledRepairSchedule(id).
func scheduleSvcUnfulfilled(t *testing.T, ctx *AppContext, id core.UUID) int {
	t.Helper()
	v, err := scheduleSvcNew(t, ctx).getUnfulfilledRepairSchedule(id)()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func scheduleSvcAssert(t *testing.T, got, want int, msg string) {
	t.Helper()
	if got != want {
		t.Errorf("%s: got %d, want %d", msg, got, want)
	}
}

// scheduleSvcWithRun stores run (from edit) and a schedule of daysBetween whose lastRun is it.
func scheduleSvcWithRun(t *testing.T, daysBetween int, nextActivation time.Duration,
	edit func(core.RepairRunBuilder) core.RepairRunBuilder) (*AppContext, core.RepairSchedule) {
	t.Helper()
	ctx, unit := scheduleSvcFixture(t)
	run := scheduleSvcAddRun(t, ctx, unit, edit)
	now := ctx.Clock.Now()
	s := scheduleSvcAddSchedule(t, ctx, unit, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithState(core.ScheduleStateActive).WithDaysBetween(daysBetween).
			WithNextActivation(now.Add(nextActivation)).WithLastRun(run.ID)
	})
	return ctx, s
}

// scheduleSvcNoRun stores a schedule without lastRun.
func scheduleSvcNoRun(t *testing.T, state core.ScheduleState, daysBetween int,
	nextActivation time.Duration) (*AppContext, core.RepairSchedule) {
	t.Helper()
	ctx, unit := scheduleSvcFixture(t)
	now := ctx.Clock.Now()
	s := scheduleSvcAddSchedule(t, ctx, unit, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithState(state).WithDaysBetween(daysBetween).WithNextActivation(now.Add(nextActivation))
	})
	return ctx, s
}

func scheduleSvcDone(t *testing.T, ctx *AppContext, ago time.Duration) func(core.RepairRunBuilder) core.RepairRunBuilder {
	t.Helper()
	end := ctx.Clock.Now().Add(-ago)
	return func(b core.RepairRunBuilder) core.RepairRunBuilder {
		return b.WithRunState(core.RunStateDone).WithStartTime(end.Add(-2 * time.Hour)).WithEndTime(end)
	}
}

// scheduleSvcDoneAgo is scheduleSvcWithRun with a DONE run that ended ago before now.
func scheduleSvcDoneAgo(t *testing.T, daysBetween int, nextActivation, ago time.Duration) (*AppContext, core.RepairSchedule) {
	t.Helper()
	ctx, unit := scheduleSvcFixture(t)
	run := scheduleSvcAddRun(t, ctx, unit, scheduleSvcDone(t, ctx, ago))
	now := ctx.Clock.Now()
	s := scheduleSvcAddSchedule(t, ctx, unit, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithState(core.ScheduleStateActive).WithDaysBetween(daysBetween).
			WithNextActivation(now.Add(nextActivation)).WithLastRun(run.ID)
	})
	return ctx, s
}

func scheduleSvcGaugeName(metric string, id core.UUID) string {
	return "io.cassandrareaper.service.RepairScheduleService." + metric + ".test-cluster.test-keyspace." + id.String()
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_scheduleNotFound(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, _ := scheduleSvcFixture(t)
	_, err := scheduleSvcNew(t, ctx).getUnfulfilledRepairSchedule(core.NewTimeUUID())()
	var iae *IllegalArgumentError
	if !errors.As(err, &iae) || iae.Message != "Repair schedule not found" {
		t.Fatalf("err = %v, want IllegalArgumentError \"Repair schedule not found\"", err)
	}
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_daysBetweenZero(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, s := scheduleSvcNoRun(t, core.ScheduleStateActive, 0, scheduleSvcDay)
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 0, "Schedule with daysBetween=0 should return 0")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_pausedState(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, s := scheduleSvcNoRun(t, core.ScheduleStatePaused, 7, -10*scheduleSvcDay)
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 0, "Paused schedule should return 0")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_deletedState(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, s := scheduleSvcNoRun(t, core.ScheduleStateDeleted, 7, -10*scheduleSvcDay)
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 0, "Deleted schedule should return 0")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_pastActivationWithin10Percent(t *testing.T) {
	checkNoGoroutineLeak(t)
	ninePercentOfCycle := time.Duration(float64(10*scheduleSvcDay) * 0.09)
	ctx, s := scheduleSvcNoRun(t, core.ScheduleStateActive, 10, -ninePercentOfCycle)
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 0, "Within 10% threshold should return 0")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_pastActivationMoreThan10Percent(t *testing.T) {
	checkNoGoroutineLeak(t)
	tenPercentOfCycle := time.Duration(float64(10*scheduleSvcDay) * 0.1)
	ctx, s := scheduleSvcNoRun(t, core.ScheduleStateActive, 10, -(tenPercentOfCycle + time.Second))
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 0,
		"Past 10% threshold but within interval plus grace should return 0")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_pastActivationBeyondIntervalAndGrace(t *testing.T) {
	checkNoGoroutineLeak(t)
	interval := 10 * scheduleSvcDay
	grace := interval / 10
	ctx, s := scheduleSvcNoRun(t, core.ScheduleStateActive, 10, -(interval + grace + time.Second))
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 1, "Past interval plus grace threshold should return 1")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_noLastRun(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, s := scheduleSvcNoRun(t, core.ScheduleStateActive, 7, scheduleSvcDay)
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 0, "No last run should return 0")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_lastRunNotFoundInDatabase(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, unit := scheduleSvcFixture(t)
	now := ctx.Clock.Now()
	s := scheduleSvcAddSchedule(t, ctx, unit, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithDaysBetween(7).WithNextActivation(now.Add(scheduleSvcDay)).WithLastRun(core.NewTimeUUID())
	})
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 0, "Last run not found should return 0")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_lastRunStillRunning(t *testing.T) {
	checkNoGoroutineLeak(t)
	now := enginetest.FixedNow
	ctx, s := scheduleSvcWithRun(t, 7, scheduleSvcDay, func(b core.RepairRunBuilder) core.RepairRunBuilder {
		return b.WithRunState(core.RunStateRunning).WithStartTime(now.Add(-scheduleSvcDay))
	})
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 0, "Running repair should return 0")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_lastRunInError(t *testing.T) {
	checkNoGoroutineLeak(t)
	now := enginetest.FixedNow
	ctx, s := scheduleSvcWithRun(t, 7, scheduleSvcDay, func(b core.RepairRunBuilder) core.RepairRunBuilder {
		return b.WithRunState(core.RunStateError).WithStartTime(now.Add(-10 * scheduleSvcDay)).
			WithEndTime(now.Add(-10 * scheduleSvcDay))
	})
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 1, "Error repair should return 1")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_lastRunDoneButEndTimeNull(t *testing.T) {
	checkNoGoroutineLeak(t)
	now := enginetest.FixedNow
	ctx, s := scheduleSvcWithRun(t, 7, scheduleSvcDay, func(b core.RepairRunBuilder) core.RepairRunBuilder {
		return b.WithRunState(core.RunStateRunning).WithStartTime(now.Add(-5 * scheduleSvcDay))
	})
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 0, "Running repair should return 0")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_lastRepairWithinInterval(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, s := scheduleSvcDoneAgo(t, 7, scheduleSvcDay, 3*scheduleSvcDay)
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 0, "Repair within interval should return 0")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_lastRepairJustWithinInterval(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, s := scheduleSvcDoneAgo(t, 7, scheduleSvcDay, 7*scheduleSvcDay-5*time.Second)
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 0, "Repair just within interval should return 0")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_lastRepairBeyondIntervalWithinGracePeriod(t *testing.T) {
	checkNoGoroutineLeak(t)
	interval := 7 * scheduleSvcDay
	grace := interval / 10
	ctx, s := scheduleSvcDoneAgo(t, 7, scheduleSvcDay, interval+grace-time.Second)
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 0, "Repair within interval plus grace should return 0")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_lastRepairBeyondIntervalAndGracePeriod(t *testing.T) {
	checkNoGoroutineLeak(t)
	interval := 7 * scheduleSvcDay
	grace := interval / 10
	ctx, s := scheduleSvcDoneAgo(t, 7, scheduleSvcDay, interval+grace+time.Second)
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 1, "Repair beyond interval plus grace should return 1")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_lastRepairSignificantlyBeyondInterval(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, s := scheduleSvcDoneAgo(t, 7, scheduleSvcDay, 14*scheduleSvcDay)
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 1, "Repair significantly beyond interval should return 1")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_activeScheduleNextActivationInFuture(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, s := scheduleSvcNoRun(t, core.ScheduleStateActive, 7, 3*scheduleSvcDay)
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 0, "Active schedule with future activation should return 0")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_lastRunPaused(t *testing.T) {
	checkNoGoroutineLeak(t)
	now := enginetest.FixedNow
	ctx, s := scheduleSvcWithRun(t, 7, scheduleSvcDay, func(b core.RepairRunBuilder) core.RepairRunBuilder {
		return b.WithRunState(core.RunStatePaused).WithStartTime(now.Add(-10 * scheduleSvcDay)).
			WithPauseTime(now.Add(-9 * scheduleSvcDay))
	})
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 0, "Paused repair should return 0")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_lastRunNotStarted(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, s := scheduleSvcWithRun(t, 7, scheduleSvcDay, func(b core.RepairRunBuilder) core.RepairRunBuilder {
		return b.WithRunState(core.RunStateNotStarted)
	})
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 0, "Not started repair should return 0")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_lastRunAborted(t *testing.T) {
	checkNoGoroutineLeak(t)
	now := enginetest.FixedNow
	ctx, s := scheduleSvcWithRun(t, 7, scheduleSvcDay, func(b core.RepairRunBuilder) core.RepairRunBuilder {
		return b.WithRunState(core.RunStateAborted).WithStartTime(now.Add(-10 * scheduleSvcDay)).
			WithEndTime(now.Add(-10 * scheduleSvcDay))
	})
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 1, "Aborted repair should return 1")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_complexCasePastActivationButWithinThreshold(t *testing.T) {
	checkNoGoroutineLeak(t)
	fivePercentOfCycle := time.Duration(float64(10*scheduleSvcDay) * 0.05)
	ctx, s := scheduleSvcDoneAgo(t, 10, -fivePercentOfCycle, 15*scheduleSvcDay)
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 1,
		"Old repair should return 1 even if activation time within threshold")
}

func TestRepairScheduleService_testGetUnfulfilledRepairSchedule_shortInterval(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, s := scheduleSvcDoneAgo(t, 1, 12*time.Hour, 2*scheduleSvcDay)
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 1, "Short interval with old repair should return 1")
}

func TestRepairScheduleService_testMetricInitialization_populatesLastRunFromHistory(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, unit := scheduleSvcFixture(t)
	now := ctx.Clock.Now()
	run := scheduleSvcAddRun(t, ctx, unit, scheduleSvcDone(t, ctx, 2*scheduleSvcDay))
	s := scheduleSvcAddSchedule(t, ctx, unit, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithDaysBetween(7).WithNextActivation(now.Add(5 * scheduleSvcDay))
	})

	scheduleSvcNew(t, ctx)

	got, ok, err := ctx.Storage.RepairScheduleDao().GetRepairSchedule(context.Background(), s.ID)
	if err != nil || !ok {
		t.Fatalf("GetRepairSchedule = %v, %v", ok, err)
	}
	if got.LastRun != run.ID {
		t.Errorf("LastRun = %s, want %s", got.LastRun, run.ID)
	}
	m := testMetrics(t, ctx)
	millis, ok := m.GaugeValue(scheduleSvcGaugeName(MillisSinceLastRepairMetricName, s.ID))
	if !ok || millis != float64((2*scheduleSvcDay).Milliseconds()) {
		t.Errorf("millis gauge = %v, %v; want %d", millis, ok, (2 * scheduleSvcDay).Milliseconds())
	}
	if v, ok := m.GaugeValue(scheduleSvcGaugeName(UnfulfilledRepairScheduleMetricName, s.ID)); !ok || v != 0 {
		t.Errorf("unfulfilled gauge = %v, %v; want 0", v, ok)
	}
}

func TestRepairScheduleService_testMetricInitialization_doesNotOverwriteExistingLastRun(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, unit := scheduleSvcFixture(t)
	now := ctx.Clock.Now()
	existing := core.NewTimeUUID()
	// A DONE run in the unit's history must not replace a lastRun that is already set (Java
	// overwrites it; Go does what Java's comment says, decision 2026-12-16).
	scheduleSvcAddRun(t, ctx, unit, scheduleSvcDone(t, ctx, scheduleSvcDay))
	s := scheduleSvcAddSchedule(t, ctx, unit, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithDaysBetween(7).WithNextActivation(now.Add(6 * scheduleSvcDay)).WithLastRun(existing)
	})

	scheduleSvcNew(t, ctx)

	got, ok, err := ctx.Storage.RepairScheduleDao().GetRepairSchedule(context.Background(), s.ID)
	if err != nil || !ok {
		t.Fatalf("GetRepairSchedule = %v, %v", ok, err)
	}
	if got.LastRun != existing {
		t.Errorf("LastRun = %s, want %s", got.LastRun, existing)
	}
}

// The recent-repair window is one real year. Java computes 365*24*60*60*1000 in int, which
// overflows to ~17 days; Go fixes that (decision 2026-12-16, tickets README "Open decisions").
func TestRepairScheduleService_unfulfilledYearWindowGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, s := scheduleSvcDoneAgo(t, 10, scheduleSvcDay, 20*scheduleSvcDay)
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 1, "20 days ago is within a year and past 11 days")
	ctx, s = scheduleSvcDoneAgo(t, 10, scheduleSvcDay, 300*scheduleSvcDay)
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 1, "300 days ago is within a year and past 11 days")
	ctx, s = scheduleSvcDoneAgo(t, 10, scheduleSvcDay, 400*scheduleSvcDay)
	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 0, "400 days ago falls to the nextActivation check")
}

// Review Focus 4: a gauge of a schedule deleted behind the service's back reads NaN.
func TestRepairScheduleService_gaugeMissingScheduleGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, s := scheduleSvcNoRun(t, core.ScheduleStateActive, 7, scheduleSvcDay)
	scheduleSvcNew(t, ctx)
	if _, _, err := ctx.Storage.RepairScheduleDao().DeleteRepairSchedule(context.Background(), s.ID); err != nil {
		t.Fatal(err)
	}
	m := testMetrics(t, ctx)
	for _, metric := range []string{MillisSinceLastRepairMetricName, UnfulfilledRepairScheduleMetricName} {
		v, ok := m.GaugeValue(scheduleSvcGaugeName(metric, s.ID))
		if !ok || !math.IsNaN(v) {
			t.Errorf("%s = %v, %v; want NaN", metric, v, ok)
		}
	}
}

// Review Focus 5: a second service does not fail on the gauges the first registered.
func TestRepairScheduleService_createTwiceGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, s := scheduleSvcNoRun(t, core.ScheduleStateActive, 7, scheduleSvcDay)
	scheduleSvcNew(t, ctx)
	scheduleSvcNew(t, ctx)
	m := testMetrics(t, ctx)
	for _, metric := range []string{MillisSinceLastRepairMetricName, UnfulfilledRepairScheduleMetricName} {
		if _, ok := m.GaugeValue(scheduleSvcGaugeName(metric, s.ID)); !ok {
			t.Errorf("%s not registered", metric)
		}
	}
}

func scheduleSvcCluster() core.Cluster { return core.Cluster{Name: "test-cluster"} }

func scheduleSvcCount(t *testing.T, ctx *AppContext) int {
	t.Helper()
	all, err := ctx.Storage.RepairScheduleDao().GetAllRepairSchedules(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return len(all)
}

func scheduleSvcAssertGauges(t *testing.T, ctx *AppContext, id core.UUID, want bool) {
	t.Helper()
	for _, metric := range []string{MillisSinceLastRepairMetricName, UnfulfilledRepairScheduleMetricName} {
		if _, ok := testMetrics(t, ctx).GaugeValue(scheduleSvcGaugeName(metric, id)); ok != want {
			t.Errorf("%s registered = %v, want %v", metric, ok, want)
		}
	}
}

// Review Focus 1: a second schedule on the same tables is refused unless forced.
func TestRepairScheduleService_storeNewRepairScheduleGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, unit := scheduleSvcFixture(t)
	svc := scheduleSvcNew(t, ctx)
	bg := context.Background()
	next := ctx.Clock.Now().Add(scheduleSvcDay)

	s, err := svc.StoreNewRepairSchedule(bg, scheduleSvcCluster(), unit, 3, next, "alice", 32,
		core.RepairParallelismDatacenterAware, 0.5, false, true, 42)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := ctx.Storage.RepairScheduleDao().GetRepairSchedule(bg, s.ID)
	if err != nil || !ok {
		t.Fatalf("GetRepairSchedule = %v, %v", ok, err)
	}
	if got.RepairUnitID != unit.ID || got.DaysBetween != 3 || !got.NextActivation.Equal(next) ||
		got.Owner != "alice" || got.SegmentCountPerNode != 32 ||
		got.RepairParallelism != core.RepairParallelismDatacenterAware || got.Intensity != 0.5 ||
		!got.Adaptive || got.PercentUnrepairedThreshold != 42 || got.State != core.ScheduleStateActive {
		t.Errorf("stored schedule = %+v", got)
	}
	scheduleSvcAssertGauges(t, ctx, s.ID, true)

	_, err = svc.StoreNewRepairSchedule(bg, scheduleSvcCluster(), unit, 3, next, "alice", 32,
		core.RepairParallelismDatacenterAware, 0.5, false, true, 42)
	assertIllegalArgumentMsg(t, err, `A repair schedule already exists for cluster "test-cluster", keyspace "test-keyspace", and column families: [table1]`)
	if n := scheduleSvcCount(t, ctx); n != 1 {
		t.Errorf("schedules = %d, want 1", n)
	}

	forced, err := svc.StoreNewRepairSchedule(bg, scheduleSvcCluster(), unit, 3, next, "alice", 32,
		core.RepairParallelismDatacenterAware, 0.5, true, true, 42)
	if err != nil {
		t.Fatal(err)
	}
	if n := scheduleSvcCount(t, ctx); n != 2 {
		t.Errorf("schedules = %d, want 2", n)
	}
	scheduleSvcAssertGauges(t, ctx, forced.ID, true)
}

// Review Focus 2: deleting removes both gauges and the row; an unknown id is a no-op.
func TestRepairScheduleService_deleteRepairScheduleGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, unit := scheduleSvcFixture(t)
	s := scheduleSvcAddSchedule(t, ctx, unit, nil)
	svc := scheduleSvcNew(t, ctx)
	bg := context.Background()
	scheduleSvcAssertGauges(t, ctx, s.ID, true)

	if err := svc.DeleteRepairSchedule(bg, s.ID); err != nil {
		t.Fatal(err)
	}
	scheduleSvcAssertGauges(t, ctx, s.ID, false)
	if _, ok, err := ctx.Storage.RepairScheduleDao().GetRepairSchedule(bg, s.ID); err != nil || ok {
		t.Errorf("GetRepairSchedule after delete = %v, %v; want not found", ok, err)
	}
	if err := svc.DeleteRepairSchedule(bg, core.NewTimeUUID()); err != nil {
		t.Errorf("delete unknown = %v, want nil", err)
	}
}

// Review Focus 3: a completed repair re-registers the millis gauge from its completion time.
func TestRepairScheduleService_updateScheduleMetricsAfterRepairGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, unit := scheduleSvcFixture(t)
	s := scheduleSvcAddSchedule(t, ctx, unit, nil)
	svc := scheduleSvcNew(t, ctx)
	bg := context.Background()
	m := testMetrics(t, ctx)
	clock := testClock(t, ctx)

	if err := svc.UpdateScheduleMetricsAfterRepair(bg, s.ID, clock.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	name := scheduleSvcGaugeName(MillisSinceLastRepairMetricName, s.ID)
	if v, ok := m.GaugeValue(name); !ok || v != 3600000 {
		t.Errorf("millis = %v, %v; want 3600000", v, ok)
	}
	clock.Advance(time.Minute)
	if v, ok := m.GaugeValue(name); !ok || v != 3660000 {
		t.Errorf("millis after 1 min = %v, %v; want 3660000", v, ok)
	}
	if v, ok := m.GaugeValue(scheduleSvcGaugeName(UnfulfilledRepairScheduleMetricName, s.ID)); !ok || v != 0 {
		t.Errorf("unfulfilled = %v, %v; want 0", v, ok)
	}

	before := len(m.Names())
	if err := svc.UpdateScheduleMetricsAfterRepair(bg, core.NewTimeUUID(), clock.Now()); err != nil {
		t.Errorf("unknown schedule = %v, want nil", err)
	}
	if after := len(m.Names()); after != before {
		t.Errorf("metrics %d → %d for an unknown schedule", before, after)
	}
}

// A builder on more tables conflicts without being identical; the same unit is both; another
// keyspace is neither.
func TestRepairScheduleService_conflictingAndIdenticalGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, unit := scheduleSvcFixture(t)
	s := scheduleSvcAddSchedule(t, ctx, unit, nil)
	svc := scheduleSvcNew(t, ctx)
	bg := context.Background()
	cluster := scheduleSvcCluster()

	check := func(b core.RepairUnitBuilder, wantConflict, wantIdentical bool) {
		t.Helper()
		c, ok, err := svc.ConflictingRepairSchedule(bg, cluster, b)
		if err != nil || ok != wantConflict || (ok && c.ID != s.ID) {
			t.Errorf("ConflictingRepairSchedule(%v) = %s, %v, %v; want %v", b.ColumnFamilies, c.ID, ok, err, wantConflict)
		}
		i, ok, err := svc.IdenticalRepairUnit(bg, cluster, b)
		if err != nil || ok != wantIdentical || (ok && i.ID != s.ID) {
			t.Errorf("IdenticalRepairUnit(%v) = %s, %v, %v; want %v", b.ColumnFamilies, i.ID, ok, err, wantIdentical)
		}
	}
	check(unit.With().WithColumnFamilies([]string{"table1", "table2"}), true, false)
	check(unit.With(), true, true)
	check(unit.With().WithKeyspaceName("other-keyspace"), false, false)
}

// scheduleSvcReads records the reads of ConflictingRepairSchedule and IdenticalRepairUnit. It
// answers schedules (or listErr), and for each unit id what units says.
type scheduleSvcReads struct {
	storage.RepairScheduleDAO
	schedules []core.RepairSchedule
	listErr   error
	events    []string
}

func (r *scheduleSvcReads) GetRepairSchedulesForClusterAndKeyspace(_ context.Context, cluster, keyspace string) ([]core.RepairSchedule, error) {
	r.events = append(r.events, "schedules of "+cluster+"/"+keyspace)
	return r.schedules, r.listErr
}

type scheduleSvcUnitReads struct {
	storage.RepairUnitDAO
	reads *scheduleSvcReads
	units map[core.UUID]core.RepairUnit
	names map[core.UUID]string
}

func (r scheduleSvcUnitReads) GetRepairUnit(_ context.Context, id core.UUID) (core.RepairUnit, error) {
	r.reads.events = append(r.reads.events, "unit "+r.names[id])
	unit, ok := r.units[id]
	if !ok {
		return core.RepairUnit{}, errSegmentFault
	}
	return unit, nil
}

// Both lookups read the schedules, then one unit at a time until the first match or failure, and
// a failure returns no schedule. The builder is "same"; "different" repairs another table.
func TestRepairScheduleService_scheduleLookupPathsGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, same := scheduleSvcFixture(t)
	svc := scheduleSvcNew(t, ctx)
	var illegalState *IllegalStateError

	edited := func(edit func(*core.RepairUnit)) core.RepairUnit {
		u := same
		u.ID = core.NewTimeUUID()
		edit(&u)
		return u
	}
	fixtures := map[string]core.RepairUnit{
		"same":           same,
		"same again":     edited(func(*core.RepairUnit) {}),
		"different":      edited(func(u *core.RepairUnit) { u.ColumnFamilies = []string{"table2"} }),
		"other cluster":  edited(func(u *core.RepairUnit) { u.ClusterName = "other" }),
		"other keyspace": edited(func(u *core.RepairUnit) { u.KeyspaceName = "other" }),
		"unreadable":     {ID: core.NewTimeUUID()},
	}
	units, names := map[core.UUID]core.RepairUnit{}, map[core.UUID]string{}
	for name, u := range fixtures {
		names[u.ID] = name
		if name != "unreadable" {
			units[u.ID] = u
		}
	}

	lookups := map[string]func(context.Context, core.Cluster, core.RepairUnitBuilder) (core.RepairSchedule, bool, error){
		"ConflictingRepairSchedule": svc.ConflictingRepairSchedule,
		"IdenticalRepairUnit":       svc.IdenticalRepairUnit,
	}
	for _, tc := range []struct {
		name      string
		scheduled []string // the units of the stored schedules
		listErr   error
		found     int // index in scheduled, -1 when none is returned
		wantState bool
		wantErr   error
		reads     int // how many units are read
	}{
		{"no schedule", nil, nil, -1, false, nil, 0},
		{"schedules not readable", []string{"same"}, errSegmentFault, -1, false, errSegmentFault, 0},
		{"no match", []string{"different", "different"}, nil, -1, false, nil, 2},
		{"first of two matches", []string{"different", "same", "same again", "unreadable"}, nil, 1, false, nil, 2},
		{"unit not readable", []string{"different", "unreadable", "same"}, nil, -1, false, errSegmentFault, 2},
		{"unit of another cluster", []string{"different", "other cluster", "same"}, nil, -1, true, nil, 2},
		{"unit of another keyspace", []string{"different", "other keyspace", "same"}, nil, -1, true, nil, 2},
	} {
		for lookupName, lookup := range lookups {
			t.Run(tc.name+"/"+lookupName, func(t *testing.T) {
				reads := &scheduleSvcReads{listErr: tc.listErr}
				want := []string{"schedules of test-cluster/test-keyspace"}
				for i, name := range tc.scheduled {
					reads.schedules = append(reads.schedules, core.RepairSchedule{ID: core.NewTimeUUID(), RepairUnitID: fixtures[name].ID})
					if i < tc.reads {
						want = append(want, "unit "+name)
					}
				}
				storage.WithFaults(testStorage(t, ctx), storage.Faults{
					RepairScheduleDao: func(real storage.RepairScheduleDAO) storage.RepairScheduleDAO {
						reads.RepairScheduleDAO = real
						return reads
					},
					RepairUnitDao: func(real storage.RepairUnitDAO) storage.RepairUnitDAO {
						return scheduleSvcUnitReads{RepairUnitDAO: real, reads: reads, units: units, names: names}
					},
				})

				got, found, err := lookup(context.Background(), scheduleSvcCluster(), same.With())
				if tc.wantState {
					if !errors.As(err, &illegalState) || illegalState.Error() != "" {
						t.Errorf("err = %v, want an IllegalStateError without message", err)
					}
				} else if err != tc.wantErr { //nolint:errorlint // the storage error must come back itself, not wrapped
					t.Errorf("err = %v, want %v", err, tc.wantErr)
				}
				var wantID core.UUID
				if tc.found >= 0 {
					wantID = reads.schedules[tc.found].ID
				}
				if found != (tc.found >= 0) || got.ID != wantID {
					t.Errorf("schedule = %s, %v; want %s, %v", got.ID, found, wantID, tc.found >= 0)
				}
				if !slices.Equal(reads.events, want) {
					t.Errorf("reads = %q, want %q", reads.events, want)
				}
			})
		}
	}
}
