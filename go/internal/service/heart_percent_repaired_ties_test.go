package service

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// Of two tables with the same percent repaired, the first one is stored.
func TestHeart_percentRepairedTieKeepsFirstTableGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, sched := heartFixture(t)
	f := testFacade(t, ctx)
	stubLiveNodes(f, "127.0.0.1")
	heartStubMetrics(f, heartBarrier(1), map[string][]management.GenericMetric{
		"127.0.0.1": {heartMetric("127.0.0.1", "t2", 50), heartMetric("127.0.0.1", "t1", 50)},
	})

	heart := NewHeart(ctx)
	heartBeat(t, heart)
	heart.Close()

	want := []core.PercentRepairedMetric{heartWant(sched, "127.0.0.1", "t2", 50)}
	if got := heartStored(ctx, sched); !slices.Equal(got, want) {
		t.Errorf("stored = %+v, want %+v", got, want)
	}
}

type heartFailingScheduleDao struct{ storage.RepairScheduleDAO }

func (heartFailingScheduleDao) GetRepairSchedulesForClusterIncremental(context.Context, string, bool) ([]core.RepairSchedule, error) {
	return nil, errors.New("disk on fire")
}

// A node whose schedules cannot be read is logged, and only then.
func TestHeart_percentRepairedStorageFailureLogGoExtra(t *testing.T) {
	for _, failing := range []bool{false, true} {
		t.Run(map[bool]string{false: "all fine", true: "storage fails"}[failing], func(t *testing.T) {
			checkNoGoroutineLeak(t)
			logs := repairRunnerLogs(t)
			ctx, _ := heartFixture(t)
			f := testFacade(t, ctx)
			stubLiveNodes(f, "127.0.0.1", "127.0.0.2")
			heartStubMetrics(f, heartBarrier(2), heartByHost)
			want := 0
			if failing {
				want = 2
				storage.WithFaults(testStorage(t, ctx), storage.Faults{RepairScheduleDao: func(real storage.RepairScheduleDAO) storage.RepairScheduleDAO {
					return heartFailingScheduleDao{real}
				}})
			}

			heart := NewHeart(ctx)
			heartBeat(t, heart)
			heart.Close()

			if n := logs.Count("Couldn't extract metrics for node"); n != want {
				t.Errorf("extraction failures logged = %d, want %d:\n%s", n, want, logs)
			}
		})
	}
}
