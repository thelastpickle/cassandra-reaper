package storage

import (
	"context"
	"errors"
	"math/big"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// closedDBText is database/sql's error for a statement on a closed *sql.DB. The error value is
// unexported, so tests match its text.
const closedDBText = "sql: database is closed"

// TestDAOs_sqlErrorsAreReturned closes the database under every DAO and checks that each SQL
// method returns the failure as an error with a zero result, rather than panicking or
// reporting success.
func TestDAOs_sqlErrorsAreReturned(t *testing.T) {
	ctx := context.Background()
	s := newStorageT(t, "", nil)
	// Real rows and builders, so every call gets past its argument checks to the SQL.
	sd := seedStorage(t, s, []string{"127.0.0.1"})
	segs, err := s.RepairSegmentDao().GetRepairSegmentsForRun(ctx, sd.run.ID)
	if err != nil || len(segs) != 1 {
		t.Fatalf("GetRepairSegmentsForRun = %v, %v", segs, err)
	}
	seg := segs[0]
	cluster := activeCluster(t, "test_cluster", "127.0.0.1")
	unit := javaUnit("other_cluster", "other_keyspace")
	runBuilder := core.NewRepairRunBuilder("test_cluster", sd.unit.ID).
		WithIntensity(0.5).
		WithSegmentCount(10).
		WithRepairParallelism(core.RepairParallelismSequential).
		WithTables([]string{"table1"})
	if err := s.db.SQL.Close(); err != nil {
		t.Fatal(err)
	}
	id, runID := sd.schedule.ID, sd.run.ID
	cl, un, rr, sc, sg := s.ClusterDao(), s.RepairUnitDao(), s.RepairRunDao(), s.RepairScheduleDao(), s.RepairSegmentDao()

	// Each call returns its results as a slice; the last is the error.
	calls := map[string]func() []any{
		"GetClusters":    func() []any { return results(cl.GetClusters(ctx)) },
		"AddCluster":     func() []any { return results(cl.AddCluster(ctx, cluster)) },
		"UpdateCluster":  func() []any { return results(cl.UpdateCluster(ctx, cluster)) },
		"GetCluster":     func() []any { return results(cl.GetCluster(ctx, "test_cluster")) },
		"DeleteCluster":  func() []any { return results(cl.DeleteCluster(ctx, "test_cluster")) },
		"AddRepairUnit":  func() []any { return results(un.AddRepairUnit(ctx, unit)) },
		"GetRepairUnit":  func() []any { return results(un.GetRepairUnit(ctx, sd.unit.ID)) },
		"FindRepairUnit": func() []any { return results3(un.FindRepairUnit(ctx, unit)) },
		"UpdateRepairUnit": func() []any {
			return []any{un.UpdateRepairUnit(ctx, sd.unit)}
		},
		"AddRepairRun": func() []any {
			return results(rr.AddRepairRun(ctx, runBuilder, []core.RepairSegmentBuilder{storageSegment(t, sd.unit.ID, 1000, "127.0.0.1")}))
		},
		"UpdateRepairRun":         func() []any { return results(rr.UpdateRepairRun(ctx, sd.run)) },
		"GetRepairRun":            func() []any { return results3(rr.GetRepairRun(ctx, runID)) },
		"GetRepairRunsForCluster": func() []any { return results(rr.GetRepairRunsForCluster(ctx, "test_cluster", 10)) },
		"GetRepairRunsForClusterPrioritiseRunning": func() []any {
			return results(rr.GetRepairRunsForClusterPrioritiseRunning(ctx, "test_cluster", 10))
		},
		"GetRepairRunsForUnit":      func() []any { return results(rr.GetRepairRunsForUnit(ctx, sd.unit.ID)) },
		"GetRepairRunsWithState":    func() []any { return results(rr.GetRepairRunsWithState(ctx, core.RunStateRunning)) },
		"GetRepairRunIDsForCluster": func() []any { return results(rr.GetRepairRunIDsForCluster(ctx, "test_cluster", 10)) },
		"DeleteRepairRun":           func() []any { return results3(rr.DeleteRepairRun(ctx, runID)) },
		"GetClusterRunStatuses":     func() []any { return results(rr.GetClusterRunStatuses(ctx, "test_cluster", 10)) },
		"AddRepairSchedule": func() []any {
			return results(sc.AddRepairSchedule(ctx, javaSchedule(sd.unit.ID, "o")))
		},
		"GetRepairSchedule":            func() []any { return results3(sc.GetRepairSchedule(ctx, id)) },
		"GetRepairSchedulesForCluster": func() []any { return results(sc.GetRepairSchedulesForCluster(ctx, "test_cluster")) },
		"GetRepairSchedulesForClusterIncremental": func() []any {
			return results(sc.GetRepairSchedulesForClusterIncremental(ctx, "test_cluster", true))
		},
		"GetRepairSchedulesForKeyspace": func() []any { return results(sc.GetRepairSchedulesForKeyspace(ctx, "test_keyspace")) },
		"GetRepairSchedulesForClusterAndKeyspace": func() []any {
			return results(sc.GetRepairSchedulesForClusterAndKeyspace(ctx, "test_cluster", "test_keyspace"))
		},
		"GetAllRepairSchedules":      func() []any { return results(sc.GetAllRepairSchedules(ctx)) },
		"UpdateRepairSchedule":       func() []any { return results(sc.UpdateRepairSchedule(ctx, sd.schedule)) },
		"GetClusterScheduleStatuses": func() []any { return results(sc.GetClusterScheduleStatuses(ctx, "test_cluster")) },
		"DeleteRepairSchedule":       func() []any { return results3(sc.DeleteRepairSchedule(ctx, id)) },
		"UpdateRepairSegment": func() []any {
			return results(sg.UpdateRepairSegment(ctx, seg))
		},
		"UpdateRepairSegmentUnsafe": func() []any {
			return results(sg.UpdateRepairSegmentUnsafe(ctx, seg))
		},
		"GetRepairSegment":             func() []any { return results3(sg.GetRepairSegment(ctx, runID, seg.ID)) },
		"GetRepairSegmentsForRun":      func() []any { return results(sg.GetRepairSegmentsForRun(ctx, runID)) },
		"GetNextFreeSegments":          func() []any { return results(sg.GetNextFreeSegments(ctx, runID)) },
		"GetSegmentsWithState":         func() []any { return results(sg.GetSegmentsWithState(ctx, runID, core.SegmentStateNotStarted)) },
		"GetSegmentAmountForRepairRun": func() []any { return results(sg.GetSegmentAmountForRepairRun(ctx, runID)) },
		"GetSegmentAmountForRepairRunWithState": func() []any {
			return results(sg.GetSegmentAmountForRepairRunWithState(ctx, runID, core.SegmentStateDone))
		},
		"AddRepairSegments": func() []any {
			return []any{sg.AddRepairSegments(ctx, []core.RepairSegmentBuilder{storageSegment(t, sd.unit.ID, 2000, "127.0.0.1")}, runID)}
		},
		"GetRepairSegmentByTokenRange": func() []any {
			return results3(sg.GetRepairSegmentByTokenRange(ctx, runID, sd.unit.ID, big.NewInt(0), big.NewInt(10)))
		},
		"UpdateRepairSegmentStateConditional": func() []any {
			return results(sg.UpdateRepairSegmentStateConditional(ctx, runID, seg.ID, core.SegmentStateRunning, core.SegmentStateNotStarted))
		},
		"ClearDatabase": func() []any { return []any{s.ClearDatabase(ctx)} },
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			out := call()
			err, _ := out[len(out)-1].(error)
			if err == nil {
				t.Fatalf("err = nil, want the SQL failure (results %v)", out[:len(out)-1])
			}
			if !strings.Contains(err.Error(), closedDBText) {
				t.Errorf("err = %v, want it to carry %q", err, closedDBText)
			}
			for i, v := range out[:len(out)-1] {
				if v != nil && !reflect.ValueOf(v).IsZero() {
					t.Errorf("result %d = %v, want the zero value", i, v)
				}
			}
		})
	}
}

// results packs a method's return values, the error last.
func results[T any](v T, err error) []any { return []any{v, err} }

// results3 packs a method's three return values, the error last.
func results3[T, U any](v T, w U, err error) []any { return []any{v, w, err} }

func TestMigrate_errors(t *testing.T) {
	ctx := context.Background()
	cases := map[string]struct {
		setup []string
		want  string
	}{
		"non-numeric schema version": {
			setup: []string{
				"CREATE TABLE schema_version (version TEXT, applied_at INTEGER)",
				"INSERT INTO schema_version VALUES ('one', 1)",
			},
			want: "converting",
		},
		"schema_version without applied_at": {
			setup: []string{"CREATE TABLE schema_version (version INTEGER)"},
			want:  "applied_at",
		},
		"corrupt negative version stops the upgrade": {
			setup: []string{
				"CREATE TABLE schema_version (version INTEGER)",
				"INSERT INTO schema_version VALUES (-1)",
			},
			want: "Migration file not found: /db/sqlite/000_init_schema.sql",
		},
		"conflicting table makes a statement fail": {
			setup: []string{"CREATE TABLE repair_unit (id BLOB)"},
			want:  "cluster_name",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			db := rawMemDB(t)
			for _, q := range tc.setup {
				if _, err := db.Exec(q); err != nil {
					t.Fatal(err)
				}
			}
			err := Migrate(ctx, db)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %v, want one containing %q", err, tc.want)
			}
		})
	}

	t.Run("closed database", func(t *testing.T) {
		db := rawMemDB(t)
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		if err := Migrate(ctx, db); err == nil || !strings.Contains(err.Error(), closedDBText) {
			t.Errorf("err = %v, want %q", err, closedDBText)
		}
	})
}

func TestInitError_keepsJavaTextAndCause(t *testing.T) {
	cause := errors.New("disk on fire")
	err := initError(cause)
	if !errors.Is(err, cause) {
		t.Errorf("initError does not wrap its cause: %v", err)
	}
	if want := "Failed to initialize SQLite storage: disk on fire"; err.Error() != want {
		t.Errorf("err = %q, want %q", err, want)
	}
}

func TestOpen_unusableDirectory(t *testing.T) {
	// A regular file where the directory should be: reaper.db cannot be created under it.
	file := t.TempDir() + "/not-a-dir"
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := Open(file)
	if err == nil || !strings.HasPrefix(err.Error(), "Failed to initialize SQLite storage: ") {
		t.Fatalf("err = %v, want Java's initialization failure", err)
	}
}

func TestRealClock_isWallClock(t *testing.T) {
	got := realClock{}.Now()
	if d := time.Since(got); d < 0 || d > time.Second {
		t.Errorf("realClock.Now() = %v, %v from time.Now()", got, d)
	}
}
