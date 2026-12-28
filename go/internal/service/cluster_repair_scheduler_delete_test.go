package service

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// Every vanished keyspace loses all its schedules, and the new keyspaces are scheduled after.
func TestClusterRepairScheduler_deletesEveryVanishedScheduleGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newAutoSchedFixture(t)
	f.addCluster(t)
	f.addOneRepairSchedule(t, "keyspace1", f.twoHoursAgo())
	f.addOneRepairSchedule(t, "keyspace2", f.twoHoursAgo())
	f.addOneRepairSchedule(t, "keyspace2", f.twoHoursAgo()) // a second schedule of the same keyspace
	f.addOneRepairSchedule(t, "keyspace3", f.twoHoursAgo())
	f.stub([]string{"keyspace4"}, map[string][]string{"keyspace4": {"table1"}})

	f.scheduleRepairs(t)

	f.assertAllCount(t, 1)
	f.assertClusterSchedules(t).hasScheduleCount(1).forKeyspace("keyspace4")
	if n := strings.Count(logs.String(), "Scheduled repair deleted"); n != 4 {
		t.Errorf("deleted-schedule logs = %d, want 4:\n%s", n, logs)
	}
	if !strings.Contains(logs.String(), "Scheduled repair created") {
		t.Errorf("created-schedule log missing:\n%s", logs)
	}
}

type autoSchedFailingScheduleDao struct{ storage.RepairScheduleDAO }

func (autoSchedFailingScheduleDao) DeleteRepairSchedule(context.Context, core.UUID) (core.RepairSchedule, bool, error) {
	return core.RepairSchedule{}, false, errors.New("disk on fire")
}

// A schedule that cannot be deleted stops the pass with its error.
func TestClusterRepairScheduler_deleteFailureGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	f := newAutoSchedFixture(t)
	f.addCluster(t)
	f.addOneRepairSchedule(t, "keyspace1", f.twoHoursAgo())
	f.stub(nil, nil)
	storage.WithFaults(testStorage(t, f.ctx), storage.Faults{RepairScheduleDao: func(real storage.RepairScheduleDAO) storage.RepairScheduleDAO {
		return autoSchedFailingScheduleDao{real}
	}})

	if err := f.scheduler.ScheduleRepairs(context.Background(), f.cluster); err == nil {
		t.Fatal("ScheduleRepairs = nil, want the delete error")
	}
}
