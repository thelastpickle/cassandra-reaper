package service

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// Every stored schedule gets its gauges when the service starts.
func TestRepairScheduleService_registersGaugesOfEverySchedule(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, unit := scheduleSvcFixture(t)
	first := scheduleSvcAddSchedule(t, ctx, unit, nil)
	second := scheduleSvcAddSchedule(t, ctx, unit, nil)
	third := scheduleSvcAddSchedule(t, ctx, unit, nil)

	scheduleSvcNew(t, ctx)

	for _, s := range []core.RepairSchedule{first, second, third} {
		scheduleSvcAssertGauges(t, ctx, s.ID, true)
	}
}

// A last run that has not ended counts as no run at all: the time since is the epoch.
func TestRepairScheduleService_millisSinceUnendedRunGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, s := scheduleSvcWithRun(t, 7, scheduleSvcDay, func(b core.RepairRunBuilder) core.RepairRunBuilder {
		return b.WithRunState(core.RunStateRunning).WithStartTime(enginetest.FixedNow.Add(-time.Hour))
	})
	got, err := scheduleSvcNew(t, ctx).getMillisSinceLastRepairForScheduleAsLong(context.Background(), s.ID)
	if err != nil || got != ctx.Clock.Now().UnixMilli() {
		t.Errorf("millis since = %d, %v; want the epoch distance %d", got, err, ctx.Clock.Now().UnixMilli())
	}
}

// The cycle window is exclusive at its end: a run that ended exactly interval+10% ago, or a
// next activation exactly that far past, is not yet unfulfilled; one millisecond more is.
func TestRepairScheduleService_unfulfilledExactBoundariesGoExtra(t *testing.T) {
	const allowed = 11 * scheduleSvcDay // 10 days between, plus 10% grace
	cases := []struct {
		name string
		make func(t *testing.T) (*AppContext, core.RepairSchedule)
		want int
	}{
		{"last run exactly at the limit", func(t *testing.T) (*AppContext, core.RepairSchedule) {
			return scheduleSvcDoneAgo(t, 10, scheduleSvcDay, allowed)
		}, 0},
		{"last run just past the limit", func(t *testing.T) (*AppContext, core.RepairSchedule) {
			return scheduleSvcDoneAgo(t, 10, scheduleSvcDay, allowed+time.Millisecond)
		}, 1},
		{"last run exactly a year ago falls to the next activation", func(t *testing.T) (*AppContext, core.RepairSchedule) {
			return scheduleSvcDoneAgo(t, 10, scheduleSvcDay, 365*scheduleSvcDay)
		}, 0},
		{"next activation exactly at the limit", func(t *testing.T) (*AppContext, core.RepairSchedule) {
			return scheduleSvcNoRun(t, core.ScheduleStateActive, 10, -allowed)
		}, 0},
		{"next activation just past the limit", func(t *testing.T) (*AppContext, core.RepairSchedule) {
			return scheduleSvcNoRun(t, core.ScheduleStateActive, 10, -allowed-time.Millisecond)
		}, 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			ctx, s := c.make(t)
			scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), c.want, c.name)
		})
	}
}

// The log of an unfulfilled schedule tells how far past its next activation it is.
func TestRepairScheduleService_unfulfilledLogGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	ctx, s := scheduleSvcDoneAgo(t, 10, -2*scheduleSvcDay, 20*scheduleSvcDay)

	scheduleSvcAssert(t, scheduleSvcUnfulfilled(t, ctx, s.ID), 1, "unfulfilled")

	want := fmt.Sprintf("millisPastNextActivation=%d", (2 * scheduleSvcDay).Milliseconds())
	if !strings.Contains(logs.String(), want) {
		t.Errorf("log lacks %q:\n%s", want, logs)
	}
}

// Of a unit's runs, the latest DONE one with an end time is the last completed.
func TestRepairScheduleService_findLastCompletedRepairRunGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, unit := scheduleSvcFixture(t)
	older := scheduleSvcAddRun(t, ctx, unit, scheduleSvcDone(t, ctx, 5*time.Hour))
	newer := scheduleSvcAddRun(t, ctx, unit, scheduleSvcDone(t, ctx, 3*time.Hour))
	scheduleSvcAddRun(t, ctx, unit, func(b core.RepairRunBuilder) core.RepairRunBuilder {
		end := ctx.Clock.Now().Add(-time.Hour)
		return b.WithRunState(core.RunStateError).WithStartTime(end.Add(-time.Hour)).WithEndTime(end)
	})
	svc := scheduleSvcNew(t, ctx)

	got, found, err := svc.findLastCompletedRepairRun(context.Background(), unit.ID)

	if err != nil || !found || got != newer.ID {
		t.Errorf("findLastCompletedRepairRun = %s, %v, %v; want %s (older is %s)", got, found, err, newer.ID, older.ID)
	}
}

// Runs that ended at the same time: the first one listed is the last completed.
func TestRepairScheduleService_findLastCompletedRepairRunTieGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, unit := scheduleSvcFixture(t)
	done := scheduleSvcDone(t, ctx, 3*time.Hour)
	scheduleSvcAddRun(t, ctx, unit, done)
	scheduleSvcAddRun(t, ctx, unit, done)
	listed, err := ctx.Storage.RepairRunDao().GetRepairRunsForUnit(context.Background(), unit.ID)
	if err != nil || len(listed) != 2 {
		t.Fatalf("runs = %v, %v", listed, err)
	}

	got, found, err := scheduleSvcNew(t, ctx).findLastCompletedRepairRun(context.Background(), unit.ID)

	if err != nil || !found || got != listed[0].ID {
		t.Errorf("findLastCompletedRepairRun = %s, %v, %v; want the first listed run %s", got, found, err, listed[0].ID)
	}
}

// The unfulfilled gauge is registered again after a repair, even if it was gone.
func TestRepairScheduleService_updateMetricsRegistersUnfulfilledGaugeGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, unit := scheduleSvcFixture(t)
	s := scheduleSvcAddSchedule(t, ctx, unit, nil)
	svc := scheduleSvcNew(t, ctx)
	m := testMetrics(t, ctx)
	m.Remove(scheduleSvcGaugeName(UnfulfilledRepairScheduleMetricName, s.ID))

	if err := svc.UpdateScheduleMetricsAfterRepair(context.Background(), s.ID, ctx.Clock.Now()); err != nil {
		t.Fatal(err)
	}

	scheduleSvcAssertGauges(t, ctx, s.ID, true)
}
