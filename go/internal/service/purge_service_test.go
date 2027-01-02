package service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// Java: PurgeServiceTest. Java mocks the storage; Go stores the cluster, units and runs in the
// test context's SQLite and checks which runs are gone.

const purgeDay = 24 * time.Hour

// purgeFixture returns a test context with cluster "test" stored and the purge settings set.
func purgeFixture(t *testing.T, recordsAfterInDays, runsToKeep int) (*AppContext, core.Cluster) {
	t.Helper()
	ctx := newTestContext(t)
	ctx.Config.PurgeRecordsAfterInDays = recordsAfterInDays
	ctx.Config.NumberOfRunsToKeepPerUnit = runsToKeep
	return ctx, enginetest.AddCluster(t, ctx.Storage, "test")
}

// purgeAddRun stores a run of unit started i days and 1 hour before now: DONE and ended a second
// after its start, or PAUSED a second after its start (Java's test loops), or in another state.
func purgeAddRun(t *testing.T, ctx *AppContext, unit core.RepairUnit, i int, state core.RunState) core.RepairRun {
	t.Helper()
	start := ctx.Clock.Now().Add(-time.Duration(i)*purgeDay - time.Hour)
	b := core.NewRepairRunBuilder(unit.ClusterName, unit.ID).
		WithIntensity(0.9).
		WithSegmentCount(10).
		WithRepairParallelism(core.RepairParallelismDatacenterAware).
		WithTables([]string{"table1"}).
		WithRunState(state)
	switch {
	case state.IsTerminated():
		b = b.WithStartTime(start).WithEndTime(start.Add(time.Second))
	case state == core.RunStatePaused:
		b = b.WithStartTime(start).WithPauseTime(start.Add(time.Second))
	case state == core.RunStateRunning:
		b = b.WithStartTime(start)
	}
	r, err := ctx.Storage.RepairRunDao().AddRepairRun(context.Background(), b, nil)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// purgeRun runs PurgeDatabase and checks the returned count.
func purgeRun(t *testing.T, ctx *AppContext, want int) {
	t.Helper()
	got, err := NewPurgeService(ctx, ctx.Storage.RepairRunDao()).PurgeDatabase(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Errorf("PurgeDatabase() = %d, want %d", got, want)
	}
}

// purgeAssertStored checks, for each run, that it is still stored (want true) or gone.
func purgeAssertStored(t *testing.T, ctx *AppContext, runs []core.RepairRun, want func(i int) bool) {
	t.Helper()
	for i, r := range runs {
		_, found, err := ctx.Storage.RepairRunDao().GetRepairRun(context.Background(), r.ID)
		if err != nil {
			t.Fatal(err)
		}
		if found != want(i) {
			t.Errorf("run %d (state %v, end %v): stored = %v, want %v", i, r.RunState, r.EndTime, found, want(i))
		}
	}
}

func TestPurgeService_testPurgeByDate(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, cluster := purgeFixture(t, 1, 50)
	var runs []core.RepairRun
	for i := range 10 {
		unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, fmt.Sprintf("ks%d", i))
		runs = append(runs, purgeAddRun(t, ctx, unit, i, core.RunStateDone))
	}

	purgeRun(t, ctx, 9)
	purgeAssertStored(t, ctx, runs, func(i int) bool { return i == 0 })
}

func TestPurgeService_testPurgeByHistoryDepth(t *testing.T) {
	checkNoGoroutineLeak(t)
	// Java's test sets only numberOfRunsToKeepPerUnit; purgeRecordsAfterInDays keeps its default.
	ctx, cluster := purgeFixture(t, 30, 5)
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "ks")
	var runs []core.RepairRun
	for i := range 20 {
		runs = append(runs, purgeAddRun(t, ctx, unit, i, core.RunStateDone))
	}

	purgeRun(t, ctx, 15)
	purgeAssertStored(t, ctx, runs, func(i int) bool { return i < 5 })
}

func TestPurgeService_testSkipPurgeOngoingRuns(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, cluster := purgeFixture(t, 1, 50)
	var runs []core.RepairRun
	for i := range 10 {
		unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, fmt.Sprintf("ks%d", i))
		runs = append(runs, purgeAddRun(t, ctx, unit, i, core.RunStatePaused))
	}

	purgeRun(t, ctx, 0)
	purgeAssertStored(t, ctx, runs, func(int) bool { return true })
}

// Both settings 0: purging is off, nothing is deleted.
func TestPurgeService_disabledGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, cluster := purgeFixture(t, 0, 0)
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "ks")
	var runs []core.RepairRun
	for i := range 5 {
		runs = append(runs, purgeAddRun(t, ctx, unit, 100+i, core.RunStateDone))
	}

	purgeRun(t, ctx, 0)
	purgeAssertStored(t, ctx, runs, func(int) bool { return true })
}

// Depth applies per unit; RUNNING and NOT_STARTED runs are never deleted.
func TestPurgeService_depthPerUnitGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, cluster := purgeFixture(t, 0, 2)
	type entry struct {
		run  core.RepairRun
		keep bool
	}
	var entries []entry
	for _, ks := range []string{"ks1", "ks2"} {
		unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, ks)
		// Stored oldest first so storage order differs from end-time order.
		for i := 4; i >= 0; i-- {
			entries = append(entries, entry{purgeAddRun(t, ctx, unit, i, core.RunStateDone), i < 2})
		}
		entries = append(entries,
			entry{purgeAddRun(t, ctx, unit, 10, core.RunStateRunning), true},
			entry{purgeAddRun(t, ctx, unit, 0, core.RunStateNotStarted), true})
	}

	purgeRun(t, ctx, 6)
	runs := make([]core.RepairRun, len(entries))
	for i, e := range entries {
		runs[i] = e.run
	}
	purgeAssertStored(t, ctx, runs, func(i int) bool { return entries[i].keep })
}

// A run deleted by date is not deleted again by depth, and the count is the number of runs
// actually deleted. Java runs both passes on the same list and counts the second deletion too;
// Go does not carry that bug over (decision 2026-12-16).
func TestPurgeService_dateAndDepthCountOnceGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, cluster := purgeFixture(t, 1, 2)
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "ks")
	var runs []core.RepairRun
	for i := range 5 {
		runs = append(runs, purgeAddRun(t, ctx, unit, i, core.RunStateDone))
	}

	// By date: the runs that ended 1 to 4 days ago (4). By depth: of the one left, none.
	// Java answers 7: the 4, plus 3 of them deleted again by depth.
	purgeRun(t, ctx, 4)
	purgeAssertStored(t, ctx, runs, func(i int) bool { return i == 0 })
}

// Depth keeps the latest runs among those the date pass left.
func TestPurgeService_depthAfterDateGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, cluster := purgeFixture(t, 3, 1)
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "ks")
	var runs []core.RepairRun
	for i := range 5 {
		runs = append(runs, purgeAddRun(t, ctx, unit, i, core.RunStateDone))
	}

	// By date: ended 3 and 4 days ago (2). By depth (keep 1): of the 3 left, the 2 oldest.
	purgeRun(t, ctx, 4)
	purgeAssertStored(t, ctx, runs, func(i int) bool { return i == 0 })
}

// Only a SIDECAR instance on shared storage purges the metrics and the nodes' operations.
//
// Java: PurgeService.purgeMetrics
func TestPurgeService_metricsGoExtra(t *testing.T) {
	down := errors.New("storage down")
	for _, c := range []struct {
		mode   config.DatacenterAvailability
		shared bool
		err    error
		want   []string
	}{
		{config.DatacenterAvailabilitySidecar, true, nil, []string{"metrics", "operations"}},
		{config.DatacenterAvailabilitySidecar, true, down, []string{"metrics"}},
		{config.DatacenterAvailabilityEach, true, nil, nil},
		{config.DatacenterAvailabilitySidecar, false, nil, nil},
	} {
		ctx, _ := purgeFixture(t, 0, 0)
		ctx.Config.DatacenterAvailability = c.mode
		var d fakeDistributed
		if c.shared {
			d.Store, d.purgeErr = ctx.Storage, c.err
			ctx.Storage = &d
		}
		if _, err := NewPurgeService(ctx, ctx.Storage.RepairRunDao()).PurgeDatabase(context.Background()); !errors.Is(err, c.err) {
			t.Errorf("%s: err = %v, want %v", c.mode, err, c.err)
		}
		if !slices.Equal(d.purges, c.want) {
			t.Errorf("%s, shared %v: purged %v, want %v", c.mode, c.shared, d.purges, c.want)
		}
	}
}
