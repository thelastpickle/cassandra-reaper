package service

import (
	"context"
	"errors"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// Purging by date alone, with no depth limit, deletes only the old runs.
func TestPurgeService_dateOnlyKeepsRecentRunsGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, cluster := purgeFixture(t, 2, 0)
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "ks")
	var runs []core.RepairRun
	for i := range 5 {
		runs = append(runs, purgeAddRun(t, ctx, unit, i, core.RunStateDone))
	}

	purgeRun(t, ctx, 3)
	purgeAssertStored(t, ctx, runs, func(i int) bool { return i < 2 })
}

// The count is the total over every cluster, for both passes.
func TestPurgeService_countsEveryClusterGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, cluster := purgeFixture(t, 1, 1)
	other := enginetest.AddCluster(t, ctx.Storage, "other")
	for _, c := range []core.Cluster{cluster, other} {
		unit := enginetest.AddRepairUnit(t, ctx.Storage, c, "ks")
		for i := range 4 {
			purgeAddRun(t, ctx, unit, i, core.RunStateDone)
		}
	}

	// Per cluster: 3 by date, and none by depth (one run is left, and the limit is 1).
	purgeRun(t, ctx, 6)
}

type purgeFailingRunDao struct{ storage.RepairRunDAO }

func (purgeFailingRunDao) DeleteRepairRun(context.Context, core.UUID) (core.RepairRun, bool, error) {
	return core.RepairRun{}, false, errors.New("disk on fire")
}

// A failing delete stops the purge and is returned, by date and by depth.
func TestPurgeService_deleteFailureGoExtra(t *testing.T) {
	for _, c := range []struct {
		name         string
		days, keep   int
		runDaysAgo   int
		runsInserted int
	}{{"by date", 1, 0, 3, 1}, {"by depth", 0, 1, 0, 3}} {
		t.Run(c.name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			ctx, cluster := purgeFixture(t, c.days, c.keep)
			unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "ks")
			for i := range c.runsInserted {
				purgeAddRun(t, ctx, unit, c.runDaysAgo+i, core.RunStateDone)
			}
			dao := purgeFailingRunDao{ctx.Storage.RepairRunDao()}

			got, err := NewPurgeService(ctx, dao).PurgeDatabase(context.Background())

			if err == nil || got != 0 {
				t.Errorf("PurgeDatabase = %d, %v; want 0 and the delete error", got, err)
			}
		})
	}
}
