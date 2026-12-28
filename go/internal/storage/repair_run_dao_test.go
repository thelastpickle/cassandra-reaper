package storage

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// fixedNow is the clock the run DAO tests install.
var fixedNow = time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

// runEnv is MemoryRepairRunDaoTest.setUp: cluster "test_cluster" and one repair unit.
type runEnv struct {
	db     *DB
	units  *SQLRepairUnitDAO
	segs   *SQLRepairSegmentDAO
	runs   *SQLRepairRunDAO
	unitID core.UUID
}

func newRunEnv(t *testing.T, db *DB) runEnv {
	t.Helper()
	clusters, _ := newClusterDAOT(db)
	mustAddCluster(t, clusters, activeCluster(t, "test_cluster", "127.0.0.1"))
	units := NewRepairUnitDAO(db)
	unit := mustAddUnit(t, units, core.NewRepairUnitBuilder().
		WithClusterName("test_cluster").
		WithKeyspaceName("test_keyspace").
		WithColumnFamilies([]string{"table1", "table2"}).
		WithIncrementalRepair(false).
		WithSubrangeIncrementalRepair(false).
		WithRepairThreadCount(1).
		WithTimeout(30))
	segs := NewRepairSegmentDAO(db, fakeLocks{})
	runs := NewRepairRunDAO(db, units, segs)
	runs.now = func() time.Time { return fixedNow }
	return runEnv{db: db, units: units, segs: segs, runs: runs, unitID: unit.ID}
}

// javaRunBuilder is the builder every MemoryRepairRunDaoTest case uses.
func (e runEnv) javaRunBuilder(cause string) core.RepairRunBuilder {
	return core.NewRepairRunBuilder("test_cluster", e.unitID).
		WithIntensity(0.5).
		WithSegmentCount(10).
		WithRepairParallelism(core.RepairParallelismSequential).
		WithCause(cause).
		WithOwner("test_owner").
		WithTables([]string{"table1", "table2"})
}

func (e runEnv) mustAddRun(t *testing.T, b core.RepairRunBuilder, segments ...core.RepairSegmentBuilder) core.RepairRun {
	t.Helper()
	r, err := e.runs.AddRepairRun(context.Background(), b, segments)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func (e runEnv) mustUpdateRun(t *testing.T, r core.RepairRun) {
	t.Helper()
	ok, err := e.runs.UpdateRepairRun(context.Background(), r)
	if err != nil || !ok {
		t.Fatalf("UpdateRepairRun = %v, %v", ok, err)
	}
}

func mustBuildRun(t *testing.T, b core.RepairRunBuilder, id core.UUID) core.RepairRun {
	t.Helper()
	r, err := b.Build(id)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func runIDs(runs []core.RepairRun) []core.UUID {
	ids := make([]core.UUID, len(runs))
	for i, r := range runs {
		ids[i] = r.ID
	}
	return ids
}

// utcRun puts every time of r in UTC, as the DAO reads them, so runs compare with DeepEqual.
func utcRun(r core.RepairRun) core.RepairRun {
	r.CreationTime, r.StartTime, r.EndTime, r.PauseTime =
		r.CreationTime.UTC(), r.StartTime.UTC(), r.EndTime.UTC(), r.PauseTime.UTC()
	return r
}

func wantRun(t *testing.T, got, want core.RepairRun) {
	t.Helper()
	if !reflect.DeepEqual(utcRun(got), utcRun(want)) {
		t.Errorf("run:\n got %+v\nwant %+v", utcRun(got), utcRun(want))
	}
}

func TestMemoryRepairRunDao_testCaseInsensitiveClusterNameQuery(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newRunEnv(t, db)
		run := e.mustAddRun(t, e.javaRunBuilder("test"))
		for _, name := range []string{"test_cluster", "TEST_CLUSTER", "TeSt_ClUsTeR"} {
			runs, err := e.runs.GetRepairRunsForCluster(ctx, name, 10)
			if err != nil {
				t.Fatal(err)
			}
			if len(runs) != 1 || runs[0].ID != run.ID {
				t.Errorf("GetRepairRunsForCluster(%q) = %v, want [%v]", name, runIDs(runs), run.ID)
			}
			ids, err := e.runs.GetRepairRunIDsForCluster(ctx, name, 0)
			if err != nil {
				t.Fatal(err)
			}
			if len(ids) != 1 {
				t.Errorf("GetRepairRunIDsForCluster(%q) = %v, want 1 id", name, ids)
			}
		}
	})
}

func TestMemoryRepairRunDao_testConcurrentRepairRunAccess(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newRunEnv(t, db)
		const numRuns, numThreads = 10, 10
		var ids []core.UUID
		for i := range numRuns {
			ids = append(ids, e.mustAddRun(t, e.javaRunBuilder("test_"+string(rune('0'+i)))).ID)
		}
		var wg sync.WaitGroup
		var mu sync.Mutex
		success := 0
		for range numThreads {
			wg.Add(1)
			go func() {
				defer wg.Done()
				runs, err := e.runs.GetRepairRunsForCluster(ctx, "test_cluster", 100)
				if err != nil {
					t.Error(err)
					return
				}
				if len(runs) == numRuns {
					mu.Lock()
					success++
					mu.Unlock()
				}
				for _, id := range ids {
					if _, _, err := e.runs.GetRepairRun(ctx, id); err != nil {
						t.Error(err)
					}
				}
			}()
		}
		wg.Wait()
		if success != numThreads {
			t.Errorf("All threads should successfully query repair runs: %d of %d", success, numThreads)
		}
	})
}

func TestMemoryRepairRunDao_testUpdateRepairRun(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newRunEnv(t, db)
		run := e.mustAddRun(t, e.javaRunBuilder("test"))
		if run.RunState != core.RunStateNotStarted {
			t.Fatalf("state = %v", run.RunState)
		}
		e.mustUpdateRun(t, mustBuildRun(t, run.With().WithRunState(core.RunStateRunning).
			WithStartTime(time.Now()).WithLastEvent("Started repair"), run.ID))
		got, ok, err := e.runs.GetRepairRun(ctx, run.ID)
		if err != nil || !ok {
			t.Fatalf("GetRepairRun = %v, %v", ok, err)
		}
		if got.RunState != core.RunStateRunning || got.LastEvent != "Started repair" {
			t.Errorf("got %v %q", got.RunState, got.LastEvent)
		}
	})
}

func TestMemoryRepairRunDao_testGetRepairRunsWithState(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newRunEnv(t, db)
		run1 := e.mustAddRun(t, e.javaRunBuilder("test1"))
		e.mustUpdateRun(t, mustBuildRun(t, run1.With().WithRunState(core.RunStateRunning).WithStartTime(time.Now()), run1.ID))
		e.mustAddRun(t, e.javaRunBuilder("test2"))
		for state, want := range map[core.RunState]int{
			core.RunStateRunning: 1, core.RunStateNotStarted: 1, core.RunStateDone: 0,
		} {
			runs, err := e.runs.GetRepairRunsWithState(ctx, state)
			if err != nil {
				t.Fatal(err)
			}
			if len(runs) != want {
				t.Errorf("GetRepairRunsWithState(%v) = %d runs, want %d", state, len(runs), want)
			}
		}
	})
}

func TestMemoryRepairRunDao_testDeleteRepairRun(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newRunEnv(t, db)
		run := e.mustAddRun(t, e.javaRunBuilder("test"))
		deleted, ok, err := e.runs.DeleteRepairRun(ctx, run.ID)
		if err != nil || !ok {
			t.Fatalf("DeleteRepairRun = %v, %v", ok, err)
		}
		if deleted.RunState != core.RunStateDeleted {
			t.Errorf("state = %v", deleted.RunState)
		}
		runs, err := e.runs.GetRepairRunsForCluster(ctx, "test_cluster", 10)
		if err != nil || len(runs) != 0 {
			t.Errorf("GetRepairRunsForCluster = %v, %v", runIDs(runs), err)
		}
	})
}

func TestMemoryRepairRunDao_testGetRepairRunsForUnit(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newRunEnv(t, db)
		for i := range 5 {
			e.mustAddRun(t, e.javaRunBuilder("test_"+string(rune('0'+i))))
		}
		runs, err := e.runs.GetRepairRunsForUnit(context.Background(), e.unitID)
		if err != nil || len(runs) != 5 {
			t.Errorf("GetRepairRunsForUnit = %d runs, %v", len(runs), err)
		}
	})
}

func TestMemoryRepairRunDao_testGetRepairRunsForClusterPrioritiseRunning(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newRunEnv(t, db)
		e.mustAddRun(t, e.javaRunBuilder("not_started"))
		running := e.mustAddRun(t, e.javaRunBuilder("running"))
		e.mustUpdateRun(t, mustBuildRun(t, running.With().WithRunState(core.RunStateRunning).WithStartTime(time.Now()), running.ID))
		runs, err := e.runs.GetRepairRunsForClusterPrioritiseRunning(context.Background(), "test_cluster", 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(runs) != 2 || runs[0].RunState != core.RunStateRunning {
			t.Errorf("got %d runs, first %v", len(runs), runs[0].RunState)
		}
	})
}

func TestRepairRunDAO_roundTrip(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newRunEnv(t, db)
		created := time.Date(2026, 1, 2, 3, 4, 5, 678e6, time.UTC)
		start, pause, end := created.Add(time.Hour), created.Add(2*time.Hour), created.Add(3*time.Hour)
		base := core.NewRepairRunBuilder("test_cluster", e.unitID).
			WithIntensity(0.75).
			WithSegmentCount(42).
			WithRepairParallelism(core.RepairParallelismDatacenterAware).
			WithCause("a cause").
			WithOwner("an owner").
			WithLastEvent("an event").
			WithCreationTime(created).
			WithTables([]string{"t2", "t1"}).
			WithAdaptiveSchedule(true)
		for _, b := range []core.RepairRunBuilder{
			base,
			base.WithRunState(core.RunStatePaused).WithStartTime(start).WithPauseTime(pause),
			base.WithRunState(core.RunStateDone).WithStartTime(start).WithEndTime(end),
			base.WithTables(nil).WithAdaptiveSchedule(false).WithCause("").WithOwner(""),
		} {
			added := e.mustAddRun(t, b)
			wantRun(t, added, mustBuildRun(t, b, added.ID))
			got, ok, err := e.runs.GetRepairRun(ctx, added.ID)
			if err != nil || !ok {
				t.Fatalf("GetRepairRun = %v, %v", ok, err)
			}
			wantRun(t, got, added)
		}

		paused := e.mustAddRun(t, base.WithRunState(core.RunStatePaused).WithStartTime(start).WithPauseTime(pause))
		var par, state, tables string
		var intensity float64
		var adaptive, pauseMillis int64
		if err := db.SQL.QueryRow("SELECT repair_parallelism, state, intensity, tables, adaptive_schedule, pause_time "+
			"FROM repair_run WHERE id = ?", uuidToBlob(paused.ID)).
			Scan(&par, &state, &intensity, &tables, &adaptive, &pauseMillis); err != nil {
			t.Fatal(err)
		}
		if par != "DATACENTER_AWARE" || state != "PAUSED" || intensity != 0.75 || tables != `["t1","t2"]` ||
			adaptive != 1 || pauseMillis != pause.UnixMilli() {
			t.Errorf("raw = %q %q %v %q %d %d", par, state, intensity, tables, adaptive, pauseMillis)
		}
		var typ string
		if err := db.SQL.QueryRow("SELECT typeof(intensity) FROM repair_run WHERE id = ?", uuidToBlob(paused.ID)).Scan(&typ); err != nil || typ != "real" {
			t.Errorf("typeof(intensity) = %q, %v", typ, err)
		}

		if _, ok, err := e.runs.GetRepairRun(ctx, core.NewTimeUUID()); ok || err != nil {
			t.Errorf("GetRepairRun(missing) = %v, %v", ok, err)
		}
	})
}

// addRunAt adds a run of e's unit with the given state and creation time.
func (e runEnv) addRunAt(t *testing.T, state core.RunState, created time.Time) core.RepairRun {
	t.Helper()
	b := e.javaRunBuilder(state.String()).WithCreationTime(created).WithRunState(state)
	if state != core.RunStateNotStarted {
		b = b.WithStartTime(created.Add(time.Minute))
	}
	if state == core.RunStatePaused {
		b = b.WithPauseTime(created.Add(2 * time.Minute))
	}
	if state.IsTerminated() {
		b = b.WithEndTime(created.Add(3 * time.Minute))
	}
	return e.mustAddRun(t, b)
}

func TestRepairRunDAO_prioritiseRunningLimitCutsGroup(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newRunEnv(t, db)
		at := func(h int) time.Time { return fixedNow.Add(time.Duration(h) * time.Hour) }
		running1 := e.addRunAt(t, core.RunStateRunning, at(1))
		paused1 := e.addRunAt(t, core.RunStatePaused, at(2))
		done := e.addRunAt(t, core.RunStateDone, at(3))
		running2 := e.addRunAt(t, core.RunStateRunning, at(4))
		paused2 := e.addRunAt(t, core.RunStatePaused, at(5))

		runs, err := e.runs.GetRepairRunsForClusterPrioritiseRunning(ctx, "TEST_CLUSTER", 3)
		if err != nil {
			t.Fatal(err)
		}
		if want := []core.UUID{running2.ID, running1.ID, paused2.ID}; !reflect.DeepEqual(runIDs(runs), want) {
			t.Errorf("limit 3 = %v, want %v", runIDs(runs), want)
		}
		runs, err = e.runs.GetRepairRunsForClusterPrioritiseRunning(ctx, "test_cluster", 0)
		if err != nil {
			t.Fatal(err)
		}
		if want := []core.UUID{running2.ID, running1.ID, paused2.ID, paused1.ID, done.ID}; !reflect.DeepEqual(runIDs(runs), want) {
			t.Errorf("no limit = %v, want %v", runIDs(runs), want)
		}
		runs, err = e.runs.GetRepairRunsForCluster(ctx, "test_cluster", 2)
		if err != nil {
			t.Fatal(err)
		}
		if want := []core.UUID{paused2.ID, running2.ID}; !reflect.DeepEqual(runIDs(runs), want) {
			t.Errorf("GetRepairRunsForCluster limit 2 = %v, want %v", runIDs(runs), want)
		}
		ids, err := e.runs.GetRepairRunIDsForCluster(ctx, "test_cluster", 0)
		if err != nil {
			t.Fatal(err)
		}
		if want := []core.UUID{paused2.ID, running2.ID, done.ID, paused1.ID, running1.ID}; !reflect.DeepEqual(ids, want) {
			t.Errorf("GetRepairRunIDsForCluster = %v, want %v", ids, want)
		}
	})
}

func runRowCount(t *testing.T, db *DB, id core.UUID) (runs, segments int) {
	t.Helper()
	return countRows(t, db, "SELECT COUNT(*) FROM repair_run WHERE id = ?", uuidToBlob(id)),
		countRows(t, db, "SELECT COUNT(*) FROM repair_segment WHERE run_id = ?", uuidToBlob(id))
}

func TestRepairRunDAO_deleteRules(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newRunEnv(t, db)
		created := fixedNow.Add(-24 * time.Hour)

		t.Run("running segments", func(t *testing.T) {
			b := e.javaRunBuilder("busy").WithRunState(core.RunStateRunning).WithStartTime(created)
			run := e.mustAddRun(t, b, segmentBuilder(t, e.unitID, core.SegmentStateRunning),
				segmentBuilder(t, e.unitID, core.SegmentStateDone))
			got, ok, err := e.runs.DeleteRepairRun(ctx, run.ID)
			if err != nil || !ok {
				t.Fatalf("DeleteRepairRun = %v, %v", ok, err)
			}
			wantRun(t, got, run)
			if r, s := runRowCount(t, db, run.ID); r != 1 || s != 2 {
				t.Errorf("rows left = %d runs, %d segments; want 1, 2", r, s)
			}
		})

		t.Run("paused", func(t *testing.T) {
			// Java's runState(DELETED) clears the pause time, so the delete succeeds (checked
			// against Java: see testdata/ordercompat, paused_delete).
			b := e.javaRunBuilder("paused").WithRunState(core.RunStatePaused).WithStartTime(created).
				WithPauseTime(created.Add(time.Hour))
			run := e.mustAddRun(t, b, segmentBuilder(t, e.unitID, core.SegmentStateNotStarted))
			got, ok, err := e.runs.DeleteRepairRun(ctx, run.ID)
			if err != nil || !ok {
				t.Fatalf("DeleteRepairRun = %v, %v", ok, err)
			}
			want := run
			want.RunState, want.PauseTime, want.EndTime = core.RunStateDeleted, time.Time{}, fixedNow
			wantRun(t, got, want)
			if r, s := runRowCount(t, db, run.ID); r != 0 || s != 0 {
				t.Errorf("rows left = %d runs, %d segments; want 0, 0", r, s)
			}
		})

		t.Run("not started", func(t *testing.T) {
			run := e.mustAddRun(t, e.javaRunBuilder("new"), segmentBuilder(t, e.unitID, core.SegmentStateNotStarted))
			got, ok, err := e.runs.DeleteRepairRun(ctx, run.ID)
			if err != nil || !ok {
				t.Fatalf("DeleteRepairRun = %v, %v", ok, err)
			}
			want := run
			want.RunState, want.StartTime, want.EndTime = core.RunStateDeleted, fixedNow, fixedNow
			wantRun(t, got, want)
			if r, s := runRowCount(t, db, run.ID); r != 0 || s != 0 {
				t.Errorf("rows left = %d runs, %d segments; want 0, 0", r, s)
			}
		})

		t.Run("done", func(t *testing.T) {
			b := e.javaRunBuilder("done").WithRunState(core.RunStateDone).WithStartTime(created).
				WithEndTime(created.Add(time.Hour))
			run := e.mustAddRun(t, b, segmentBuilder(t, e.unitID, core.SegmentStateDone))
			got, ok, err := e.runs.DeleteRepairRun(ctx, run.ID)
			if err != nil || !ok {
				t.Fatalf("DeleteRepairRun = %v, %v", ok, err)
			}
			want := run
			want.RunState, want.EndTime = core.RunStateDeleted, fixedNow
			wantRun(t, got, want)
			if r, s := runRowCount(t, db, run.ID); r != 0 || s != 0 {
				t.Errorf("rows left = %d runs, %d segments; want 0, 0", r, s)
			}
		})

		t.Run("missing", func(t *testing.T) {
			got, ok, err := e.runs.DeleteRepairRun(ctx, core.NewTimeUUID())
			if err != nil || ok || !got.ID.IsZero() {
				t.Errorf("DeleteRepairRun(missing) = %v, %v, %v", got, ok, err)
			}
		})
	})
}

func TestRepairRunDAO_updateMissing(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newRunEnv(t, db)
		run := mustBuildRun(t, e.javaRunBuilder("ghost"), core.NewTimeUUID())
		ok, err := e.runs.UpdateRepairRun(context.Background(), run)
		if ok || err != nil {
			t.Errorf("UpdateRepairRun(missing) = %v, %v", ok, err)
		}
		if n := countRows(t, db, "SELECT COUNT(*) FROM repair_run"); n != 0 {
			t.Errorf("%d rows", n)
		}
	})
}

func TestRepairRunDAO_clusterRunStatuses(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newRunEnv(t, db)
		unit, err := e.units.GetRepairUnit(ctx, e.unitID)
		if err != nil {
			t.Fatal(err)
		}
		older := e.mustAddRun(t, e.javaRunBuilder("older").WithCreationTime(fixedNow.Add(-time.Hour)),
			segmentBuilder(t, e.unitID, core.SegmentStateDone),
			segmentBuilder(t, e.unitID, core.SegmentStateDone),
			segmentBuilder(t, e.unitID, core.SegmentStateRunning))
		newer := e.mustAddRun(t, e.javaRunBuilder("newer").WithCreationTime(fixedNow),
			segmentBuilder(t, e.unitID, core.SegmentStateNotStarted))

		rows, err := e.runs.GetClusterRunStatuses(ctx, "TEST_CLUSTER", 10)
		if err != nil {
			t.Fatal(err)
		}
		want := []RepairRunStatusRow{
			{Run: newer, Unit: unit, SegmentsRepaired: 0, TotalSegments: 1},
			{Run: older, Unit: unit, SegmentsRepaired: 2, TotalSegments: 3},
		}
		if len(rows) != len(want) {
			t.Fatalf("got %d rows", len(rows))
		}
		for i := range want {
			wantRun(t, rows[i].Run, want[i].Run)
			if !reflect.DeepEqual(rows[i].Unit, want[i].Unit) || rows[i].SegmentsRepaired != want[i].SegmentsRepaired ||
				rows[i].TotalSegments != want[i].TotalSegments {
				t.Errorf("row %d = %+v, want %+v", i, rows[i], want[i])
			}
		}

		rows, err = e.runs.GetClusterRunStatuses(ctx, "test_cluster", 1)
		if err != nil || len(rows) != 1 || rows[0].Run.ID != newer.ID {
			t.Errorf("limit 1 = %d rows, %v", len(rows), err)
		}
		// Java passes Optional.of(limit): 0 is LIMIT 0, not the 1000 default.
		rows, err = e.runs.GetClusterRunStatuses(ctx, "test_cluster", 0)
		if err != nil || len(rows) != 0 {
			t.Errorf("limit 0 = %d rows, %v", len(rows), err)
		}
	})
}

func TestRepairRunDAO_caseInsensitiveCluster(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newRunEnv(t, db)
		run := e.mustAddRun(t, core.NewRepairRunBuilder("test", e.unitID).
			WithIntensity(0.5).WithSegmentCount(1).WithRepairParallelism(core.RepairParallelismParallel).WithTables(nil))
		for _, f := range []func() ([]core.UUID, error){
			func() ([]core.UUID, error) {
				r, err := e.runs.GetRepairRunsForCluster(ctx, "TEST", 0)
				return runIDs(r), err
			},
			func() ([]core.UUID, error) {
				r, err := e.runs.GetRepairRunsForClusterPrioritiseRunning(ctx, "TEST", 0)
				return runIDs(r), err
			},
			func() ([]core.UUID, error) { return e.runs.GetRepairRunIDsForCluster(ctx, "TEST", 0) },
		} {
			ids, err := f()
			if err != nil || !reflect.DeepEqual(ids, []core.UUID{run.ID}) {
				t.Errorf("got %v, %v; want [%v]", ids, err, run.ID)
			}
		}
	})
}

func TestRepairRunDAO_nullColumnsReadAsJava(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newRunEnv(t, db)
		run := e.mustAddRun(t, e.javaRunBuilder("x"))
		if _, err := db.SQL.Exec("UPDATE repair_run SET cause = NULL, owner = NULL, last_event = NULL, "+
			"creation_time = NULL, tables = NULL WHERE id = ?", uuidToBlob(run.ID)); err != nil {
			t.Fatal(err)
		}
		got, ok, err := e.runs.GetRepairRun(ctx, run.ID)
		if err != nil || !ok {
			t.Fatalf("GetRepairRun = %v, %v", ok, err)
		}
		if got.Cause != "" || got.Owner != "" || got.LastEvent != "" || !got.CreationTime.IsZero() || got.Tables != nil {
			t.Errorf("got %+v", got)
		}
	})
}

// The unit read under db.mu reports a missing unit the way GetRepairUnit does.
func TestRepairUnitDAO_unlockedGetMatchesLocked(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		units := NewRepairUnitDAO(db)
		u := mustAddUnit(t, units, unitBuilder())
		got, err := units.getRepairUnit(ctx, u.ID)
		if err != nil || !reflect.DeepEqual(got, u) {
			t.Errorf("getRepairUnit = %+v, %v", got, err)
		}
		_, err = units.getRepairUnit(ctx, core.NewTimeUUID())
		var nf NotFoundError
		if !errors.As(err, &nf) {
			t.Errorf("getRepairUnit(missing) err = %v", err)
		}
	})
}

// UpdateRepairRunLastEvent writes only last_event, so a state change written between a
// caller's read and this write survives (the lost-abort race of RepairRunner.updateLastEvent).
func TestRepairRunDAO_updateLastEventKeepsOtherColumns(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newRunEnv(t, db)
		run := e.mustAddRun(t, e.javaRunBuilder("test"))
		e.mustUpdateRun(t, mustBuildRun(t, run.With().WithRunState(core.RunStatePaused).
			WithStartTime(time.Now()).WithPauseTime(time.Now()).WithLastEvent("paused"), run.ID))
		before, _, err := e.runs.GetRepairRun(ctx, run.ID)
		if err != nil {
			t.Fatal(err)
		}
		ok, err := e.runs.UpdateRepairRunLastEvent(ctx, run.ID, "postponed")
		if err != nil || !ok {
			t.Fatalf("UpdateRepairRunLastEvent = %v, %v; want true, nil", ok, err)
		}
		got, _, err := e.runs.GetRepairRun(ctx, run.ID)
		if err != nil {
			t.Fatal(err)
		}
		want := mustBuildRun(t, before.With().WithLastEvent("postponed"), run.ID)
		wantRun(t, got, want)
	})
}

// A terminated run keeps its last event, as RepairRunner.updateLastEvent's isTerminated check.
func TestRepairRunDAO_updateLastEventSkipsTerminated(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newRunEnv(t, db)
		for _, state := range []core.RunState{core.RunStateDone, core.RunStateError, core.RunStateAborted, core.RunStateDeleted} {
			run := e.mustAddRun(t, e.javaRunBuilder("test"))
			e.mustUpdateRun(t, mustBuildRun(t, run.With().WithRunState(state).WithStartTime(time.Now()).
				WithEndTime(time.Now()).WithLastEvent("final"), run.ID))
			ok, err := e.runs.UpdateRepairRunLastEvent(ctx, run.ID, "late")
			if err != nil || ok {
				t.Errorf("%s: UpdateRepairRunLastEvent = %v, %v; want false, nil", state, ok, err)
			}
			got, _, err := e.runs.GetRepairRun(ctx, run.ID)
			if err != nil {
				t.Fatal(err)
			}
			if got.LastEvent != "final" || got.RunState != state {
				t.Errorf("%s: got %s %q, want %s \"final\"", state, got.RunState, got.LastEvent, state)
			}
		}
		if ok, err := e.runs.UpdateRepairRunLastEvent(ctx, core.NewTimeUUID(), "x"); err != nil || ok {
			t.Errorf("missing run: = %v, %v; want false, nil", ok, err)
		}
	})
}
