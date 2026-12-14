package storage

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// orderFixture is testdata/ordercompat/fixture.json, generated from Java (see its README).
type orderFixture struct {
	Runs               map[string]string   `json:"runs"`      // case name → run id
	Schedules          map[string]string   `json:"schedules"` // case name → schedule id
	Orders             map[string][]string `json:"orders"`    // listing → ids, in Java's order
	RepairUnitRows     [][]rawCol          `json:"repair_unit_rows"`
	RepairRunRows      [][]rawCol          `json:"repair_run_rows"`
	RepairScheduleRows [][]rawCol          `json:"repair_schedule_rows"`
	PausedDelete       struct {
		Present       bool   `json:"present"`
		State         string `json:"state"`
		PauseTimeNull bool   `json:"pause_time_null"`
		StartTimeKept bool   `json:"start_time_kept"`
		EndTimeNull   bool   `json:"end_time_null"`
		RowLeft       bool   `json:"row_left"`
		Exception     string `json:"exception"`
	} `json:"paused_delete"`
}

const orderFixtureCluster = "orders"

func loadOrderFixture(t *testing.T) orderFixture {
	t.Helper()
	raw, err := os.ReadFile("testdata/ordercompat/fixture.json")
	if err != nil {
		t.Fatal(err)
	}
	var f orderFixture
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

// loadOrderRows inserts Java's rows raw, table by table in rowid order.
func loadOrderRows(t *testing.T, db *DB, f orderFixture) {
	t.Helper()
	for _, r := range f.RepairUnitRows {
		insertRawRow(t, db, "repair_unit", r)
	}
	for _, r := range f.RepairRunRows {
		insertRawRow(t, db, "repair_run", r)
	}
	for _, r := range f.RepairScheduleRows {
		insertRawRow(t, db, "repair_schedule", r)
	}
}

func uuidStrings(ids []core.UUID) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = id.String()
	}
	return out
}

// goColText renders a value the DAO writes the way rawCol.text renders a dumped column.
func goColText(v any) string {
	switch x := v.(type) {
	case nil:
		return "null:<nil>"
	case int64:
		return fmt.Sprintf("integer:%d", x)
	case float64:
		return fmt.Sprintf("real:%v", x)
	case string:
		return "text:" + x
	case []byte:
		return "blob:" + hex.EncodeToString(x)
	case core.UUID:
		return "blob:" + hex.EncodeToString(x[:])
	}
	panic(fmt.Sprintf("unexpected %T", v))
}

func millisOrNil(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UnixMilli()
}

// runFields is every repair_run column of r as Java's row holds it.
func runFields(r core.RepairRun) map[string]any {
	return map[string]any{
		"id": r.ID, "cluster_name": r.ClusterName, "repair_unit_id": r.RepairUnitID,
		"cause": r.Cause, "owner": r.Owner, "state": r.RunState.String(),
		"creation_time": millisOrNil(r.CreationTime), "start_time": millisOrNil(r.StartTime),
		"end_time": millisOrNil(r.EndTime), "pause_time": millisOrNil(r.PauseTime),
		"intensity": r.Intensity, "last_event": r.LastEvent, "segment_count": int64(r.SegmentCount),
		"repair_parallelism": r.RepairParallelism.String(), "tables": jsonStrings(r.Tables),
		"adaptive_schedule": boolToInt(r.AdaptiveSchedule),
	}
}

// scheduleFields is every repair_schedule column of s as Java's row holds it.
func scheduleFields(s core.RepairSchedule) map[string]any {
	var threshold, lastRun any
	if s.PercentUnrepairedThreshold != -1 {
		threshold = int64(s.PercentUnrepairedThreshold)
	}
	if !s.LastRun.IsZero() {
		lastRun = s.LastRun
	}
	return map[string]any{
		"id": s.ID, "repair_unit_id": s.RepairUnitID, "owner": s.Owner, "state": s.State.String(),
		"days_between": int64(s.DaysBetween), "next_activation": millisOrNil(s.NextActivation),
		"creation_time": millisOrNil(s.CreationTime), "pause_time": millisOrNil(s.PauseTime),
		"intensity": s.Intensity, "segment_count": nil, "segment_count_per_node": int64(s.SegmentCountPerNode),
		"repair_parallelism": s.RepairParallelism.String(), "adaptive": boolToInt(s.Adaptive),
		"percent_unrepaired_threshold": threshold, "run_history": jsonUUIDs(s.RunHistory), "last_run": lastRun,
	}
}

// checkFields compares a value read by Go, field for field, with Java's row. tables is compared
// as a set: Java wrote the set's iteration order, Go keeps tables sorted.
func checkFields(t *testing.T, what string, fields map[string]any, row []rawCol) {
	t.Helper()
	if len(fields) != len(row) {
		t.Errorf("%s: %d fields for %d columns", what, len(fields), len(row))
	}
	for _, c := range row {
		v, ok := fields[c.Name]
		if !ok {
			t.Errorf("%s: no field for column %s", what, c.Name)
			continue
		}
		if c.Name == "tables" {
			s := v.(string)
			goCol := rawCol{Name: c.Name, Type: "text", Value: json.RawMessage(fmt.Sprintf("%q", s))}
			if !sameJSONSet(t, goCol, c) {
				t.Errorf("%s: tables = %s, Java %s", what, s, c.text(t))
			}
			continue
		}
		if got, want := goColText(v), c.text(t); got != want {
			t.Errorf("%s: %s = %s, Java %s", what, c.Name, got, want)
		}
	}
}

// TestDaoFixture_runOrderingMatchesJava loads the rows Java wrote, with runs sharing creation
// times, and checks that every Go listing returns Java's ids in Java's order, and that every run
// and schedule reads back field for field.
func TestDaoFixture_runOrderingMatchesJava(t *testing.T) {
	f := loadOrderFixture(t)
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		loadOrderRows(t, db, f)
		units := NewRepairUnitDAO(db)
		runs := NewRepairRunDAO(db, units, NewRepairSegmentDAO(db, fakeLocks{}))
		schedules := NewRepairScheduleDAO(db, units)

		r0, ok, err := runs.GetRepairRun(ctx, core.MustParseUUID(f.Runs["r0"]))
		if err != nil || !ok {
			t.Fatalf("GetRepairRun(r0) = %v, %v", ok, err)
		}
		unit1 := r0.RepairUnitID

		listRuns := func(rs []core.RepairRun, err error) ([]string, error) { return uuidStrings(runIDs(rs)), err }
		listSchedules := func(ss []core.RepairSchedule, err error) ([]string, error) {
			return uuidStrings(scheduleIDs(ss)), err
		}
		listings := map[string]func() ([]string, error){
			"runs_for_cluster": func() ([]string, error) {
				return listRuns(runs.GetRepairRunsForCluster(ctx, orderFixtureCluster, 0))
			},
			"runs_for_cluster_limit_4": func() ([]string, error) {
				return listRuns(runs.GetRepairRunsForCluster(ctx, orderFixtureCluster, 4))
			},
			"prioritise_running": func() ([]string, error) {
				return listRuns(runs.GetRepairRunsForClusterPrioritiseRunning(ctx, orderFixtureCluster, 0))
			},
			"prioritise_running_limit_4": func() ([]string, error) {
				return listRuns(runs.GetRepairRunsForClusterPrioritiseRunning(ctx, orderFixtureCluster, 4))
			},
			"cluster_run_statuses_limit_5": func() ([]string, error) {
				rows, err := runs.GetClusterRunStatuses(ctx, orderFixtureCluster, 5)
				ids := make([]core.UUID, len(rows))
				for i, r := range rows {
					ids[i] = r.Run.ID
				}
				return uuidStrings(ids), err
			},
			"runs_with_state_running": func() ([]string, error) {
				return listRuns(runs.GetRepairRunsWithState(ctx, core.RunStateRunning))
			},
			"runs_for_unit1": func() ([]string, error) { return listRuns(runs.GetRepairRunsForUnit(ctx, unit1)) },
			"all_schedules":  func() ([]string, error) { return listSchedules(schedules.GetAllRepairSchedules(ctx)) },
			"schedules_for_cluster": func() ([]string, error) {
				return listSchedules(schedules.GetRepairSchedulesForCluster(ctx, orderFixtureCluster))
			},
			"schedules_for_cluster_full": func() ([]string, error) {
				return listSchedules(schedules.GetRepairSchedulesForClusterIncremental(ctx, orderFixtureCluster, false))
			},
			"schedules_for_keyspace_alpha": func() ([]string, error) {
				return listSchedules(schedules.GetRepairSchedulesForKeyspace(ctx, "alpha"))
			},
			"schedules_for_cluster_and_keyspace_zeta": func() ([]string, error) {
				return listSchedules(schedules.GetRepairSchedulesForClusterAndKeyspace(ctx, orderFixtureCluster, "zeta"))
			},
		}
		if len(listings) != len(f.Orders) {
			t.Errorf("%d Go listings for %d Java orders", len(listings), len(f.Orders))
		}
		for name, want := range f.Orders {
			list, ok := listings[name]
			if !ok {
				t.Errorf("no Go listing for %s", name)
				continue
			}
			got, err := list()
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s:\n got %v\nwant %v", name, got, want)
			}
		}

		for _, row := range f.RepairRunRows {
			id := blobToUUID(colByName(row, "id").sqlValue(t).([]byte))
			r, ok, err := runs.GetRepairRun(ctx, id)
			if err != nil || !ok {
				t.Fatalf("GetRepairRun(%v) = %v, %v", id, ok, err)
			}
			checkFields(t, "run "+r.Cause, runFields(r), row)
			// Writing it back leaves Java's row unchanged (tables as a set).
			if ok, err := runs.UpdateRepairRun(ctx, r); err != nil || !ok {
				t.Fatalf("UpdateRepairRun = %v, %v", ok, err)
			}
			checkFields(t, "rewritten run "+r.Cause, runFields(r),
				readRawRow(t, db, "repair_run", row, "id = ?", uuidToBlob(id)))
		}
		for _, row := range f.RepairScheduleRows {
			id := blobToUUID(colByName(row, "id").sqlValue(t).([]byte))
			s, ok, err := schedules.GetRepairSchedule(ctx, id)
			if err != nil || !ok {
				t.Fatalf("GetRepairSchedule(%v) = %v, %v", id, ok, err)
			}
			checkFields(t, "schedule "+s.Owner, scheduleFields(s), row)
			if ok, err := schedules.UpdateRepairSchedule(ctx, s); err != nil || !ok {
				t.Fatalf("UpdateRepairSchedule = %v, %v", ok, err)
			}
			readBack := readRawRow(t, db, "repair_schedule", row, "id = ?", uuidToBlob(id))
			for i, c := range row {
				if c.text(t) != readBack[i].text(t) {
					t.Errorf("rewritten schedule %s: %s = %s, Java %s", s.Owner, c.Name, readBack[i].text(t), c.text(t))
				}
			}
		}
	})
}

// TestDaoFixture_pausedDeleteMatchesJava: Java deletes a PAUSED run and returns it DELETED with
// no pause time (runState(DELETED) clears it), its start time kept and an end time set. Go does
// the same.
func TestDaoFixture_pausedDeleteMatchesJava(t *testing.T) {
	java := loadOrderFixture(t).PausedDelete
	if java.Exception != "" {
		t.Fatalf("Java threw: %s", java.Exception)
	}
	forEachStore(t, func(t *testing.T, db *DB) {
		ctx := context.Background()
		e := newRunEnv(t, db)
		created := fixedNow.Add(-time.Hour)
		run := e.mustAddRun(t, e.javaRunBuilder("paused").WithCreationTime(created).WithRunState(core.RunStatePaused).
			WithStartTime(created.Add(time.Minute)).WithPauseTime(created.Add(2*time.Minute)))
		got, present, err := e.runs.DeleteRepairRun(ctx, run.ID)
		if err != nil {
			t.Fatal(err)
		}
		_, rowLeft, err := e.runs.GetRepairRun(ctx, run.ID)
		if err != nil {
			t.Fatal(err)
		}
		if present != java.Present || got.RunState.String() != java.State || got.PauseTime.IsZero() != java.PauseTimeNull ||
			got.StartTime.Equal(run.StartTime) != java.StartTimeKept || got.EndTime.IsZero() != java.EndTimeNull ||
			rowLeft != java.RowLeft {
			t.Errorf("Go: present=%v state=%v pauseNull=%v startKept=%v endNull=%v rowLeft=%v; Java %+v",
				present, got.RunState, got.PauseTime.IsZero(), got.StartTime.Equal(run.StartTime), got.EndTime.IsZero(), rowLeft, java)
		}
	})
}
