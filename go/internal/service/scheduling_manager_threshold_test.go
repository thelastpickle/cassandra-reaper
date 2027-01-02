package service

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// schedulingStoreNodePercent stores one node's percent repaired metric for the schedule.
func schedulingStoreNodePercent(f *schedulingFixture, scheduleID core.UUID, node string, percent int) {
	f.ctx.Storage.StorePercentRepairedMetric(core.PercentRepairedMetric{
		Cluster: "test", KeyspaceName: "test", Node: node, RepairScheduleID: scheduleID,
		TableName: "test", PercentRepaired: percent,
	})
}

// A schedule that is not due starts only when the unit is incremental, the schedule has a
// threshold and the worst node (the lowest percent repaired among the metrics) is at or over it.
func TestSchedulingManager_manageScheduleUnrepairedThresholdGoExtra(t *testing.T) {
	cases := []struct {
		name        string
		incremental bool
		threshold   int
		percents    []int // one node each, in node order
		want        bool
	}{
		{"non incremental unit ignores the threshold", false, 5, []int{50}, false},
		{"zero threshold is disabled", true, 0, []int{50}, false},
		{"unrepaired exactly at the threshold starts", true, 10, []int{90}, true},
		{"unrepaired below the threshold waits", true, 11, []int{90}, false},
		{"unrepaired well below the threshold waits", true, 50, []int{90}, false},
		{"the highest percent repaired decides", true, 30, []int{90, 50}, false},
		{"the highest percent repaired decides, other order", true, 30, []int{50, 90}, false},
		{"the highest percent repaired decides, over", true, 5, []int{95, 80}, true},
		{"no metric means fully repaired", true, 5, nil, false},
		{"a first metric below 100 counts", true, 30, []int{50}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			var f *schedulingFixture
			if c.incremental {
				f = newSchedulingFixture(t, schedulingIncremental()...)
			} else {
				f = newSchedulingFixture(t)
			}
			f.ctx.Config.PercentRepairedCheckIntervalMinutes = 10
			schedule := schedulingAddSchedule(t, f, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
				return b.WithPercentUnrepairedThreshold(c.threshold).WithState(core.ScheduleStateActive)
			})
			for i, p := range c.percents {
				schedulingStoreNodePercent(f, schedule.ID, "127.0.0."+string(rune('1'+i)), p)
			}

			started, err := f.sm.ManageSchedule(context.Background(), schedule)
			schedulingAssertStarted(t, f, started, err, c.want)
		})
	}
}

// With no last run, or none that ended long enough ago, a threshold trigger waits; a zero
// threshold never waits for the last run.
func TestSchedulingManager_lastRepairRunIsOldEnoughZeroThresholdGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t)
	f.ctx.Config.PercentRepairedCheckIntervalMinutes = 10
	recent := schedulingAddRun(t, f, core.RunStateDone, "", time.Minute)
	schedule := schedulingAddSchedule(t, f, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithLastRun(recent.ID).WithPercentUnrepairedThreshold(0)
	})
	got, err := f.sm.lastRepairRunIsOldEnough(context.Background(), schedule)
	if err != nil || !got {
		t.Errorf("zero threshold with a recent last run: got %v, %v; want true", got, err)
	}
}

const schedulingNotYetMessage = "not scheduling new repairs yet, next activation is"

// A pass that starts nothing logs the soonest next activation.
func TestSchedulingManager_runLogsNextActivationGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newSchedulingFixture(t)
	later := schedulingAddSchedule(t, f, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
		return b.WithNextActivation(f.ctx.Clock.Now().AddDate(0, 0, 2)).WithState(core.ScheduleStateActive)
	})

	f.sm.Run(context.Background())

	if !strings.Contains(logs.String(), schedulingNotYetMessage) ||
		!strings.Contains(logs.String(), "for schedule id '"+later.ID.String()+"'") {
		t.Errorf("log lacks the next activation of %s:\n%s", later.ID, logs)
	}
}

// A pass that started a run does not log the next activation, whatever the order of schedules.
func TestSchedulingManager_runStartedRunDoesNotLogNextActivationGoExtra(t *testing.T) {
	for _, dueFirst := range []bool{true, false} {
		t.Run(map[bool]string{true: "due first", false: "due last"}[dueFirst], func(t *testing.T) {
			checkNoGoroutineLeak(t)
			logs := repairRunnerLogs(t)
			f := newSchedulingFixture(t)
			addLater := func() {
				schedulingAddSchedule(t, f, func(b core.RepairScheduleBuilder) core.RepairScheduleBuilder {
					return b.WithNextActivation(f.ctx.Clock.Now().AddDate(0, 0, 2)).WithState(core.ScheduleStateActive)
				})
			}
			if dueFirst {
				schedulingDueSchedule(t, f)
				addLater()
			} else {
				addLater()
				schedulingDueSchedule(t, f)
			}

			f.sm.Run(context.Background())

			schedulingAssertStarted(t, f, true, nil, true)
			if strings.Contains(logs.String(), schedulingNotYetMessage) {
				t.Errorf("dueFirst=%v: logged the next activation although a run started:\n%s", dueFirst, logs)
			}
		})
	}
}

// Nothing to schedule is not an error and logs no next activation.
func TestSchedulingManager_runWithoutSchedulesGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newSchedulingFixture(t)

	f.sm.Run(context.Background())

	if strings.Contains(logs.String(), schedulingNotYetMessage) || strings.Contains(logs.String(), "Failed") {
		t.Errorf("unexpected log for an empty pass:\n%s", logs)
	}
}

// schedulingSinceStore records the `since` of the percent-repaired reads.
type schedulingSinceStore struct {
	storage.Store
	since []int64
}

func (s *schedulingSinceStore) GetPercentRepairedMetrics(clusterName string, scheduleID core.UUID, since int64) []core.PercentRepairedMetric {
	s.since = append(s.since, since)
	return s.Store.GetPercentRepairedMetrics(clusterName, scheduleID, since)
}

// The metrics are asked for the check interval and one minute, as in Java: Cassandra storage reads
// every ten minutes since then.
func TestSchedulingManager_percentRepairedSinceGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newSchedulingFixture(t, schedulingIncremental()...)
	f.ctx.Config.PercentRepairedCheckIntervalMinutes = 30
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	testClock(t, f.ctx).Set(now)
	store := &schedulingSinceStore{Store: f.ctx.Storage}
	f.ctx.Storage = store
	f.sm.isOverUnrepairedThreshold(core.RepairUnit{ClusterName: "test", IncrementalRepair: true}, core.RepairSchedule{PercentUnrepairedThreshold: 5})
	if want := []int64{now.Add(-31 * time.Minute).UnixMilli()}; !slices.Equal(store.since, want) {
		t.Errorf("since = %v, want %v", store.since, want)
	}
}
