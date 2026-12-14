package storage

import (
	"context"
	"database/sql"
	"reflect"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// scheduleEnv is MemoryRepairScheduleDaoTest.setUp: cluster "test_cluster", no unit yet.
type scheduleEnv struct {
	db        *DB
	units     *SQLRepairUnitDAO
	schedules *SQLRepairScheduleDAO
}

func newScheduleEnv(t *testing.T, db *DB) scheduleEnv {
	t.Helper()
	clusters, _ := newClusterDAOT(db)
	mustAddCluster(t, clusters, activeCluster(t, "test_cluster", "127.0.0.1"))
	units := NewRepairUnitDAO(db)
	return scheduleEnv{db: db, units: units, schedules: NewRepairScheduleDAO(db, units)}
}

// javaUnit is the unit builder every MemoryRepairScheduleDaoTest case uses.
func javaUnit(cluster, keyspace string) core.RepairUnitBuilder {
	return core.NewRepairUnitBuilder().
		WithClusterName(cluster).
		WithKeyspaceName(keyspace).
		WithColumnFamilies([]string{"table1", "table2"}).
		WithIncrementalRepair(false).
		WithSubrangeIncrementalRepair(false).
		WithRepairThreadCount(1).
		WithTimeout(30)
}

// javaSchedule is the schedule builder the MemoryRepairScheduleDaoTest cases use.
func javaSchedule(unitID core.UUID, owner string) core.RepairScheduleBuilder {
	return core.NewRepairScheduleBuilder(unitID).
		WithDaysBetween(7).
		WithNextActivation(time.Now().AddDate(0, 0, 1)).
		WithRepairParallelism(core.RepairParallelismSequential).
		WithIntensity(0.5).
		WithSegmentCountPerNode(10).
		WithOwner(owner)
}

func (e scheduleEnv) mustAddSchedule(t *testing.T, b core.RepairScheduleBuilder) core.RepairSchedule {
	t.Helper()
	s, err := e.schedules.AddRepairSchedule(context.Background(), b)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func (e scheduleEnv) mustGetSchedule(t *testing.T, id core.UUID) core.RepairSchedule {
	t.Helper()
	s, ok, err := e.schedules.GetRepairSchedule(context.Background(), id)
	if err != nil || !ok {
		t.Fatalf("GetRepairSchedule = %v, %v", ok, err)
	}
	return s
}

func mustBuildSchedule(t *testing.T, b core.RepairScheduleBuilder, id core.UUID) core.RepairSchedule {
	t.Helper()
	s, err := b.Build(id)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func scheduleIDs(ss []core.RepairSchedule) []core.UUID {
	ids := make([]core.UUID, len(ss))
	for i, s := range ss {
		ids[i] = s.ID
	}
	return ids
}

func utcSchedule(s core.RepairSchedule) core.RepairSchedule {
	s.NextActivation, s.CreationTime, s.PauseTime = s.NextActivation.UTC(), s.CreationTime.UTC(), s.PauseTime.UTC()
	return s
}

func wantSchedule(t *testing.T, got, want core.RepairSchedule) {
	t.Helper()
	if !reflect.DeepEqual(utcSchedule(got), utcSchedule(want)) {
		t.Errorf("schedule:\n got %+v\nwant %+v", utcSchedule(got), utcSchedule(want))
	}
}

func TestMemoryRepairScheduleDao_testAddAndRetrieveRepairSchedule(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newScheduleEnv(t, db)
		unit := mustAddUnit(t, e.units, javaUnit("test_cluster", "test_keyspace"))
		s := e.mustAddSchedule(t, javaSchedule(unit.ID, "test_owner").WithAdaptive(false).WithPercentUnrepairedThreshold(10))
		if s.ID.IsZero() {
			t.Fatal("zero id")
		}
		got := e.mustGetSchedule(t, s.ID)
		if got.RepairUnitID != unit.ID || got.DaysBetween != 7 || got.Intensity != 0.5 || got.SegmentCountPerNode != 10 ||
			got.Owner != "test_owner" || got.Adaptive || got.PercentUnrepairedThreshold != 10 {
			t.Errorf("got %+v", got)
		}
	})
}

func TestMemoryRepairScheduleDao_testUpdateRepairSchedule(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newScheduleEnv(t, db)
		unit := mustAddUnit(t, e.units, javaUnit("test_cluster", "test_keyspace"))
		s := e.mustAddSchedule(t, javaSchedule(unit.ID, "test_owner"))
		updated := mustBuildSchedule(t, s.With().WithState(core.ScheduleStateActive).
			WithNextActivation(time.Now().AddDate(0, 0, 2)).WithIntensity(0.7), s.ID)
		ok, err := e.schedules.UpdateRepairSchedule(context.Background(), updated)
		if err != nil || !ok {
			t.Fatalf("UpdateRepairSchedule = %v, %v", ok, err)
		}
		got := e.mustGetSchedule(t, s.ID)
		if got.State != core.ScheduleStateActive || got.Intensity != 0.7 {
			t.Errorf("got %v %v", got.State, got.Intensity)
		}
		wantSchedule(t, got, updated)
	})
}

func TestMemoryRepairScheduleDao_testDeleteRepairSchedule(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newScheduleEnv(t, db)
		unit := mustAddUnit(t, e.units, javaUnit("test_cluster", "test_keyspace"))
		s := e.mustAddSchedule(t, javaSchedule(unit.ID, "test_owner"))
		if _, ok, err := e.schedules.DeleteRepairSchedule(ctx, s.ID); err != nil || !ok {
			t.Fatalf("DeleteRepairSchedule = %v, %v", ok, err)
		}
		if _, ok, err := e.schedules.GetRepairSchedule(ctx, s.ID); ok || err != nil {
			t.Errorf("GetRepairSchedule after delete = %v, %v", ok, err)
		}
	})
}

func TestMemoryRepairScheduleDao_testGetAllRepairSchedules(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newScheduleEnv(t, db)
		unit := mustAddUnit(t, e.units, javaUnit("test_cluster", "test_keyspace"))
		for i := range 5 {
			e.mustAddSchedule(t, javaSchedule(unit.ID, "test_owner_"+string(rune('0'+i))).
				WithDaysBetween(7+i).WithNextActivation(time.Now().AddDate(0, 0, i+1)))
		}
		all, err := e.schedules.GetAllRepairSchedules(context.Background())
		if err != nil || len(all) != 5 {
			t.Errorf("GetAllRepairSchedules = %d, %v", len(all), err)
		}
	})
}

func TestMemoryRepairScheduleDao_testGetRepairSchedulesForCluster(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newScheduleEnv(t, db)
		unit1 := mustAddUnit(t, e.units, javaUnit("test_cluster", "test_keyspace"))
		clusters, _ := newClusterDAOT(db)
		mustAddCluster(t, clusters, activeCluster(t, "cluster2", "127.0.0.2"))
		unit2 := mustAddUnit(t, e.units, javaUnit("cluster2", "test_keyspace"))
		e.mustAddSchedule(t, javaSchedule(unit1.ID, "owner1"))
		e.mustAddSchedule(t, javaSchedule(unit2.ID, "owner2"))
		for _, name := range []string{"test_cluster", "cluster2"} {
			got, err := e.schedules.GetRepairSchedulesForCluster(ctx, name)
			if err != nil || len(got) != 1 {
				t.Errorf("GetRepairSchedulesForCluster(%s) = %d, %v", name, len(got), err)
			}
		}
	})
}

func TestMemoryRepairScheduleDao_testGetRepairSchedulesForKeyspace(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newScheduleEnv(t, db)
		unit1 := mustAddUnit(t, e.units, javaUnit("test_cluster", "keyspace1"))
		unit2 := mustAddUnit(t, e.units, javaUnit("test_cluster", "keyspace2"))
		e.mustAddSchedule(t, javaSchedule(unit1.ID, "owner1"))
		e.mustAddSchedule(t, javaSchedule(unit2.ID, "owner2"))
		for _, ks := range []string{"keyspace1", "keyspace2"} {
			got, err := e.schedules.GetRepairSchedulesForClusterAndKeyspace(ctx, "test_cluster", ks)
			if err != nil || len(got) != 1 {
				t.Errorf("GetRepairSchedulesForClusterAndKeyspace(%s) = %d, %v", ks, len(got), err)
			}
		}
	})
}

func TestMemoryRepairScheduleDao_testAdaptiveSchedule(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newScheduleEnv(t, db)
		unit := mustAddUnit(t, e.units, javaUnit("test_cluster", "test_keyspace"))
		s := e.mustAddSchedule(t, javaSchedule(unit.ID, "test_owner").WithAdaptive(true).WithPercentUnrepairedThreshold(20))
		got := e.mustGetSchedule(t, s.ID)
		if !got.Adaptive || got.PercentUnrepairedThreshold != 20 {
			t.Errorf("got adaptive=%v threshold=%d", got.Adaptive, got.PercentUnrepairedThreshold)
		}
	})
}

type rawScheduleCols struct {
	threshold, pause, segmentCount sql.NullInt64
	runHistory                     sql.NullString
	lastRun                        []byte
	thresholdType                  string
}

func readScheduleCols(t *testing.T, db *DB, id core.UUID) rawScheduleCols {
	t.Helper()
	var c rawScheduleCols
	if err := db.SQL.QueryRow("SELECT percent_unrepaired_threshold, typeof(percent_unrepaired_threshold), pause_time, "+
		"segment_count, run_history, last_run FROM repair_schedule WHERE id = ?", uuidToBlob(id)).
		Scan(&c.threshold, &c.thresholdType, &c.pause, &c.segmentCount, &c.runHistory, &c.lastRun); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestRepairScheduleDAO_optionalFields(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newScheduleEnv(t, db)
		unit := mustAddUnit(t, e.units, javaUnit("test_cluster", "test_keyspace"))
		next := time.Date(2026, 12, 15, 1, 2, 3, 456e6, time.UTC)
		base := javaSchedule(unit.ID, "o").WithNextActivation(next).
			WithCreationTime(next.Add(-time.Hour)).WithRepairParallelism(core.RepairParallelismDatacenterAware)

		t.Run("unset", func(t *testing.T) {
			s := e.mustAddSchedule(t, base)
			raw := readScheduleCols(t, db, s.ID)
			if raw.threshold.Valid || raw.pause.Valid || raw.segmentCount.Valid || raw.lastRun != nil ||
				!raw.runHistory.Valid || raw.runHistory.String != "[]" {
				t.Errorf("raw = %+v", raw)
			}
			got := e.mustGetSchedule(t, s.ID)
			if got.PercentUnrepairedThreshold != -1 || got.RunHistory != nil || !got.LastRun.IsZero() || !got.PauseTime.IsZero() {
				t.Errorf("got %+v", got)
			}
			wantSchedule(t, got, s)
		})

		t.Run("set", func(t *testing.T) {
			h1, h2, last := core.NewTimeUUID(), core.NewTimeUUID(), core.NewTimeUUID()
			pause := next.Add(-time.Minute)
			s := e.mustAddSchedule(t, base.WithState(core.ScheduleStatePaused).WithPauseTime(pause).
				WithPercentUnrepairedThreshold(15).WithRunHistory([]core.UUID{h2, h1}).WithLastRun(last).WithAdaptive(true))
			raw := readScheduleCols(t, db, s.ID)
			if raw.threshold.Int64 != 15 || raw.thresholdType != "integer" || raw.pause.Int64 != pause.UnixMilli() ||
				raw.segmentCount.Valid || blobToUUID(raw.lastRun) != last ||
				raw.runHistory.String != `["`+h2.String()+`","`+h1.String()+`"]` {
				t.Errorf("raw = %+v", raw)
			}
			wantSchedule(t, e.mustGetSchedule(t, s.ID), s)

			// Update back to unset values writes NULLs again.
			cleared := mustBuildSchedule(t, s.With().WithPauseTime(time.Time{}).WithPercentUnrepairedThreshold(-1).
				WithRunHistory(nil).WithLastRun(core.UUID{}), s.ID)
			if ok, err := e.schedules.UpdateRepairSchedule(ctx, cleared); err != nil || !ok {
				t.Fatalf("UpdateRepairSchedule = %v, %v", ok, err)
			}
			raw = readScheduleCols(t, db, s.ID)
			if raw.threshold.Valid || raw.pause.Valid || raw.lastRun != nil || raw.runHistory.String != "[]" {
				t.Errorf("raw after clear = %+v", raw)
			}
			wantSchedule(t, e.mustGetSchedule(t, s.ID), cleared)
		})

		t.Run("zero threshold", func(t *testing.T) {
			s := e.mustAddSchedule(t, base.WithPercentUnrepairedThreshold(0))
			if raw := readScheduleCols(t, db, s.ID); !raw.threshold.Valid || raw.threshold.Int64 != 0 {
				t.Errorf("raw = %+v", raw)
			}
			if got := e.mustGetSchedule(t, s.ID); got.PercentUnrepairedThreshold != 0 {
				t.Errorf("threshold = %d", got.PercentUnrepairedThreshold)
			}
		})

		t.Run("malformed and null history", func(t *testing.T) {
			s := e.mustAddSchedule(t, base.WithRunHistory([]core.UUID{core.NewTimeUUID()}))
			for _, v := range []any{"not json", nil, ""} {
				if _, err := db.SQL.Exec("UPDATE repair_schedule SET run_history = ? WHERE id = ?", v, uuidToBlob(s.ID)); err != nil {
					t.Fatal(err)
				}
				if got := e.mustGetSchedule(t, s.ID); got.RunHistory != nil {
					t.Errorf("run_history %v read as %v", v, got.RunHistory)
				}
			}
		})

		t.Run("null ints", func(t *testing.T) {
			s := e.mustAddSchedule(t, base)
			if _, err := db.SQL.Exec("UPDATE repair_schedule SET days_between = NULL, segment_count_per_node = NULL, "+
				"owner = NULL, creation_time = NULL WHERE id = ?", uuidToBlob(s.ID)); err != nil {
				t.Fatal(err)
			}
			got := e.mustGetSchedule(t, s.ID)
			if got.DaysBetween != 0 || got.SegmentCountPerNode != 0 || got.Owner != "" || !got.CreationTime.IsZero() {
				t.Errorf("got %+v", got)
			}
		})

		var par string
		if err := db.SQL.QueryRow("SELECT repair_parallelism FROM repair_schedule LIMIT 1").Scan(&par); err != nil || par != "DATACENTER_AWARE" {
			t.Errorf("repair_parallelism = %q, %v", par, err)
		}
	})
}

func TestRepairScheduleDAO_queries(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newScheduleEnv(t, db)
		type key struct {
			cluster, keyspace string
			incremental       bool
		}
		var keys []key
		for _, c := range []string{"test", "other"} {
			for _, ks := range []string{"ks1", "ks2"} {
				for _, inc := range []bool{false, true} {
					keys = append(keys, key{c, ks, inc})
				}
			}
		}
		unitOf := map[key]core.RepairUnit{}
		for _, k := range keys {
			unitOf[k] = mustAddUnit(t, e.units, javaUnit(k.cluster, k.keyspace).WithIncrementalRepair(k.incremental))
		}
		// Schedules are added in reverse unit order, so schedule rowid order and unit rowid
		// order differ.
		scheduleOf := map[key]core.RepairSchedule{}
		for i := len(keys) - 1; i >= 0; i-- {
			scheduleOf[keys[i]] = e.mustAddSchedule(t, javaSchedule(unitOf[keys[i]].ID, "o"))
		}
		// want lists the matching schedules in unit order. SQLite's plan reads repair_unit
		// first (through idx_repair_unit_cluster_keyspace, so by keyspace then rowid within a
		// cluster, or by rowid for the keyspace-only query), then repair_schedule through
		// idx_repair_schedule_unit. keys is sorted so that every one of those orders is keys'
		// order. The Java fixture (ordercompat) checks Java's SQLite agrees.
		want := func(match func(key) bool) []core.UUID {
			ids := []core.UUID{}
			for _, k := range keys {
				if match(k) {
					ids = append(ids, scheduleOf[k].ID)
				}
			}
			return ids
		}
		check := func(name string, got []core.RepairSchedule, err error, want []core.UUID) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(scheduleIDs(got), want) {
				t.Errorf("%s = %v\nwant %v", name, scheduleIDs(got), want)
			}
		}
		got, err := e.schedules.GetRepairSchedulesForCluster(ctx, "test")
		check("ForCluster(test)", got, err, want(func(k key) bool { return k.cluster == "test" }))
		got, err = e.schedules.GetRepairSchedulesForCluster(ctx, "TEST")
		check("ForCluster(TEST)", got, err, []core.UUID{})
		got, err = e.schedules.GetRepairSchedulesForClusterIncremental(ctx, "other", true)
		check("ForCluster(other, true)", got, err, want(func(k key) bool { return k.cluster == "other" && k.incremental }))
		got, err = e.schedules.GetRepairSchedulesForClusterIncremental(ctx, "test", false)
		check("ForCluster(test, false)", got, err, want(func(k key) bool { return k.cluster == "test" && !k.incremental }))
		got, err = e.schedules.GetRepairSchedulesForKeyspace(ctx, "ks2")
		check("ForKeyspace(ks2)", got, err, want(func(k key) bool { return k.keyspace == "ks2" }))
		got, err = e.schedules.GetRepairSchedulesForClusterAndKeyspace(ctx, "other", "ks1")
		check("ForClusterAndKeyspace(other, ks1)", got, err, want(func(k key) bool { return k.cluster == "other" && k.keyspace == "ks1" }))
		got, err = e.schedules.GetRepairSchedulesForClusterAndKeyspace(ctx, "TEST", "ks1")
		check("ForClusterAndKeyspace(TEST, ks1)", got, err, []core.UUID{})

		all, err := e.schedules.GetAllRepairSchedules(ctx)
		allWant := []core.UUID{}
		for i := len(keys) - 1; i >= 0; i-- {
			allWant = append(allWant, scheduleOf[keys[i]].ID)
		}
		check("GetAllRepairSchedules", all, err, allWant)

		statuses, err := e.schedules.GetClusterScheduleStatuses(ctx, "test")
		if err != nil {
			t.Fatal(err)
		}
		forCluster, _ := e.schedules.GetRepairSchedulesForCluster(ctx, "test")
		if len(statuses) != len(forCluster) {
			t.Fatalf("%d statuses, want %d", len(statuses), len(forCluster))
		}
		for i, st := range statuses {
			wantSchedule(t, st.Schedule, forCluster[i])
			unit, _ := e.units.GetRepairUnit(ctx, forCluster[i].RepairUnitID)
			if !reflect.DeepEqual(st.Unit, unit) {
				t.Errorf("status %d unit = %+v, want %+v", i, st.Unit, unit)
			}
		}
		if statuses, err := e.schedules.GetClusterScheduleStatuses(ctx, "none"); err != nil || len(statuses) != 0 {
			t.Errorf("statuses(none) = %v, %v", statuses, err)
		}
	})
}

func TestRepairScheduleDAO_updateMissing(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		e := newScheduleEnv(t, db)
		unit := mustAddUnit(t, e.units, javaUnit("test_cluster", "test_keyspace"))
		s := mustBuildSchedule(t, javaSchedule(unit.ID, "ghost"), core.NewTimeUUID())
		ok, err := e.schedules.UpdateRepairSchedule(context.Background(), s)
		if ok || err != nil {
			t.Errorf("UpdateRepairSchedule(missing) = %v, %v", ok, err)
		}
		if n := countRows(t, db, "SELECT COUNT(*) FROM repair_schedule"); n != 0 {
			t.Errorf("%d rows", n)
		}
	})
}

func TestRepairScheduleDAO_deleteReturnsDeleted(t *testing.T) {
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newScheduleEnv(t, db)
		unit := mustAddUnit(t, e.units, javaUnit("test_cluster", "test_keyspace"))
		s := e.mustAddSchedule(t, javaSchedule(unit.ID, "o").WithState(core.ScheduleStatePaused).
			WithPauseTime(time.Now()).WithRunHistory([]core.UUID{core.NewTimeUUID()}).WithPercentUnrepairedThreshold(5))
		got, ok, err := e.schedules.DeleteRepairSchedule(ctx, s.ID)
		if err != nil || !ok {
			t.Fatalf("DeleteRepairSchedule = %v, %v", ok, err)
		}
		want := s
		want.State = core.ScheduleStateDeleted
		wantSchedule(t, got, want)
		if n := countRows(t, db, "SELECT COUNT(*) FROM repair_schedule WHERE id = ?", uuidToBlob(s.ID)); n != 0 {
			t.Errorf("row left: %d", n)
		}
		got, ok, err = e.schedules.DeleteRepairSchedule(ctx, s.ID)
		if ok || err != nil || !got.ID.IsZero() {
			t.Errorf("DeleteRepairSchedule(missing) = %v, %v, %v", got, ok, err)
		}
	})
}
