package storage

import (
	"context"
	"math/big"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
)

// newStorageT opens a Storage on dir ("" for in-memory) with clock and closes it at cleanup.
func newStorageT(t *testing.T, dir string, clock Clock) *Storage {
	t.Helper()
	s, err := NewStorage(dir, Options{Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// forEachStorage runs f as two subtests: on an in-memory Storage and on a file Storage, each
// with a fake clock.
func forEachStorage(t *testing.T, f func(t *testing.T, s *Storage, clock *testutil.FakeClock)) {
	t.Helper()
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			dir := ""
			if mode == "file" {
				dir = t.TempDir()
			}
			clock := testutil.NewFakeClock(lockT0)
			f(t, newStorageT(t, dir, clock), clock)
		})
	}
}

var storageTables = []string{"cluster", "repair_unit", "repair_run", "repair_schedule", "repair_segment", "diag_event_subscription"}

func wantTableCounts(t *testing.T, s *Storage, want int) {
	t.Helper()
	for _, table := range storageTables {
		if n := countRows(t, s.db, "SELECT COUNT(*) FROM "+table); n != want {
			t.Errorf("%s rows = %d, want %d", table, n, want)
		}
	}
}

// seeded is what seedStorage adds.
type seeded struct {
	unit     core.RepairUnit
	run      core.RepairRun
	schedule core.RepairSchedule
}

func storageSegment(t *testing.T, unitID core.UUID, start int64, replicas ...string) core.RepairSegmentBuilder {
	t.Helper()
	m := map[string]string{}
	for _, r := range replicas {
		m[r] = "dc1"
	}
	return core.NewRepairSegmentBuilder(tokenSegment(t, m, big.NewInt(start), big.NewInt(start+10)), unitID)
}

// seedStorage is the setup of MemoryStorageFacadeTest.testClearDatabaseRemovesAllData, through
// the Storage accessors: a cluster, a unit, a run with the given segments, a schedule and a diag
// event subscription (written in SQL: the events DAO is dropped).
func seedStorage(t *testing.T, s *Storage, segments ...[]string) seeded {
	t.Helper()
	ctx := context.Background()
	if ok, err := s.ClusterDao().AddCluster(ctx, activeCluster(t, "test_cluster", "127.0.0.1")); err != nil || !ok {
		t.Fatalf("AddCluster = %v, %v", ok, err)
	}
	unit, err := s.RepairUnitDao().AddRepairUnit(ctx, javaUnit("test_cluster", "test_keyspace"))
	if err != nil {
		t.Fatal(err)
	}
	var segs []core.RepairSegmentBuilder
	for i, reps := range segments {
		segs = append(segs, storageSegment(t, unit.ID, int64(i*100), reps...))
	}
	run, err := s.RepairRunDao().AddRepairRun(ctx, core.NewRepairRunBuilder("test_cluster", unit.ID).
		WithIntensity(0.5).
		WithSegmentCount(10).
		WithRepairParallelism(core.RepairParallelismSequential).
		WithCause("test").
		WithOwner("test_owner").
		WithTables([]string{"table1"}), segs)
	if err != nil {
		t.Fatal(err)
	}
	schedule, err := s.RepairScheduleDao().AddRepairSchedule(ctx, javaSchedule(unit.ID, "test_owner"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.SQL.Exec("INSERT INTO diag_event_subscription (id, cluster, description, nodes, events, export_sse) VALUES (?, ?, ?, ?, ?, ?)",
		uuidToBlob(core.NewTimeUUID()), "test_cluster", "test event", `["127.0.0.1"]`, `["test_event"]`, 1); err != nil {
		t.Fatal(err)
	}
	return seeded{unit: unit, run: run, schedule: schedule}
}

func mustClear(t *testing.T, s *Storage) {
	t.Helper()
	if err := s.ClearDatabase(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestMemoryStorageFacade_testClearDatabaseRemovesAllData(t *testing.T) {
	forEachStorage(t, func(t *testing.T, s *Storage, _ *testutil.FakeClock) {
		ctx := context.Background()
		sd := seedStorage(t, s, []string{"127.0.0.1"})
		wantTableCounts(t, s, 1)
		mustClear(t, s)
		wantTableCounts(t, s, 0)
		if cs, err := s.ClusterDao().GetClusters(ctx); err != nil || len(cs) != 0 {
			t.Errorf("GetClusters = %v, %v; want none", cs, err)
		}
		if runs, err := s.RepairRunDao().GetRepairRunsForCluster(ctx, "test_cluster", 10); err != nil || len(runs) != 0 {
			t.Errorf("GetRepairRunsForCluster = %v, %v; want none", runs, err)
		}
		if _, ok, err := s.RepairScheduleDao().GetRepairSchedule(ctx, sd.schedule.ID); err != nil || ok {
			t.Errorf("GetRepairSchedule = %v, %v; want absent", ok, err)
		}
	})
}

func TestMemoryStorageFacade_testClearDatabaseRespectsForeignKeyConstraints(t *testing.T) {
	forEachStorage(t, func(t *testing.T, s *Storage, _ *testutil.FakeClock) {
		// A run with segments and a schedule: every child row references a parent.
		seedStorage(t, s, []string{"127.0.0.1"}, []string{"127.0.0.2"})
		if n := countRows(t, s.db, "SELECT COUNT(*) FROM repair_segment"); n != 2 {
			t.Fatalf("segments = %d, want 2", n)
		}
		mustClear(t, s)
		wantTableCounts(t, s, 0)
		// Foreign keys are back on: a run with an unknown unit is refused.
		_, err := s.RepairRunDao().AddRepairRun(context.Background(),
			core.NewRepairRunBuilder("test_cluster", core.NewTimeUUID()).
				WithIntensity(0.5).WithSegmentCount(1).
				WithRepairParallelism(core.RepairParallelismSequential).
				WithTables([]string{"t"}), nil)
		if err == nil {
			t.Fatal("AddRepairRun with an unknown unit after ClearDatabase succeeded; foreign keys are off")
		}
	})
}

func TestMemoryStorageFacade_testClearDatabaseMultipleTimes(t *testing.T) {
	forEachStorage(t, func(t *testing.T, s *Storage, _ *testutil.FakeClock) {
		ctx := context.Background()
		for i := range 3 {
			name := "test_cluster_" + string(rune('0'+i))
			if _, err := s.ClusterDao().AddCluster(ctx, activeCluster(t, name, "127.0.0.1")); err != nil {
				t.Fatal(err)
			}
			if cs, err := s.ClusterDao().GetClusters(ctx); err != nil || len(cs) != 1 {
				t.Fatalf("GetClusters = %d, %v; want 1", len(cs), err)
			}
			mustClear(t, s)
			if cs, err := s.ClusterDao().GetClusters(ctx); err != nil || len(cs) != 0 {
				t.Fatalf("GetClusters after clear = %d, %v; want 0", len(cs), err)
			}
		}
	})
}

func TestMemoryStorageFacade_testIsStorageConnected(t *testing.T) {
	s := newStorageT(t, "", nil)
	if !s.IsStorageConnected() {
		t.Fatal("Storage should be connected after initialization")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestMemoryStorageFacade_testGetSqliteConnection(t *testing.T) {
	t.Skip("dropped: Storage does not expose the SQL connection (RGO-11 acceptance: callers never touch *sql.DB)")
}

func TestMemoryStorageFacade_testIsPersistentForInMemoryStorage(t *testing.T) {
	if newStorageT(t, "", nil).IsPersistent() {
		t.Fatal("In-memory storage should not be persistent")
	}
	if !newStorageT(t, t.TempDir(), nil).IsPersistent() {
		t.Fatal("file storage should be persistent")
	}
}

func TestStorage_wiring(t *testing.T) {
	forEachStorage(t, func(t *testing.T, s *Storage, _ *testutil.FakeClock) {
		ctx := context.Background()
		sd := seedStorage(t, s, []string{"127.0.0.1"}, []string{"127.0.0.2"})
		metric := core.PercentRepairedMetric{Cluster: "test_cluster", Node: "127.0.0.1",
			RepairScheduleID: sd.schedule.ID, KeyspaceName: "test_keyspace", TableName: "table1", PercentRepaired: 42}
		s.StorePercentRepairedMetric(metric)

		if c, err := s.ClusterDao().GetCluster(ctx, "test_cluster"); err != nil || c.Name != "test_cluster" {
			t.Errorf("GetCluster = %v, %v", c.Name, err)
		}
		if u, err := s.RepairUnitDao().GetRepairUnit(ctx, sd.unit.ID); err != nil || u.ID != sd.unit.ID {
			t.Errorf("GetRepairUnit = %v, %v", u.ID, err)
		}
		if _, ok, err := s.RepairScheduleDao().GetRepairSchedule(ctx, sd.schedule.ID); err != nil || !ok {
			t.Errorf("GetRepairSchedule = %v, %v", ok, err)
		}
		if _, ok, err := s.RepairRunDao().GetRepairRun(ctx, sd.run.ID); err != nil || !ok {
			t.Errorf("GetRepairRun = %v, %v", ok, err)
		}
		if segs, err := s.RepairSegmentDao().GetRepairSegmentsForRun(ctx, sd.run.ID); err != nil || len(segs) != 2 {
			t.Errorf("GetRepairSegmentsForRun = %d, %v; want 2", len(segs), err)
		}
		if got := s.GetPercentRepairedMetrics("test_cluster", sd.schedule.ID, 0); !reflect.DeepEqual(got, []core.PercentRepairedMetric{metric}) {
			t.Errorf("GetPercentRepairedMetrics = %+v", got)
		}

		if _, err := s.ClusterDao().DeleteCluster(ctx, "test_cluster"); err != nil {
			t.Fatal(err)
		}
		wantTableCounts(t, s, 0)
	})
}

// Review Focus 3: GetNextFreeSegments reads the Storage's replica locks.
func TestStorage_nextFreeSegmentsHonourLocks(t *testing.T) {
	forEachStorage(t, func(t *testing.T, s *Storage, _ *testutil.FakeClock) {
		ctx := context.Background()
		sd := seedStorage(t, s, []string{"127.0.0.1", "127.0.0.2"}, []string{"127.0.0.3"})
		all, err := s.RepairSegmentDao().GetRepairSegmentsForRun(ctx, sd.run.ID)
		if err != nil || len(all) != 2 {
			t.Fatalf("GetRepairSegmentsForRun = %d, %v", len(all), err)
		}
		var seg1 core.RepairSegment
		for _, sg := range all {
			if _, ok := sg.Replicas["127.0.0.1"]; ok {
				seg1 = sg
			}
		}
		free := func() int {
			t.Helper()
			f, err := s.RepairSegmentDao().GetNextFreeSegments(ctx, sd.run.ID)
			if err != nil {
				t.Fatal(err)
			}
			for _, sg := range f {
				if _, ok := sg.Replicas["127.0.0.1"]; ok && len(s.GetLockedNodesForRun(sd.run.ID)) > 0 {
					t.Errorf("free segment %v holds the locked replica", sg.ID)
				}
			}
			return len(f)
		}
		if n := free(); n != 2 {
			t.Fatalf("free before lock = %d, want 2", n)
		}
		// A lock on another run does not affect this run.
		if !s.LockRunningRepairsForNodes(core.NewTimeUUID(), core.NewTimeUUID(), []string{"127.0.0.1", "127.0.0.3"}) {
			t.Fatal("lock on other run = false")
		}
		if n := free(); n != 2 {
			t.Fatalf("free with other run's lock = %d, want 2", n)
		}
		if !s.LockRunningRepairsForNodes(sd.run.ID, seg1.ID, []string{"127.0.0.1"}) {
			t.Fatal("lock = false")
		}
		if got, err := s.GetLockedSegmentsForRun(context.Background(), sd.run.ID); err != nil || !reflect.DeepEqual(got, []core.UUID{seg1.ID}) {
			t.Fatalf("GetLockedSegmentsForRun = %v, want [%v]", got, seg1.ID)
		}
		if n := free(); n != 1 {
			t.Fatalf("free with lock = %d, want 1", n)
		}
		if !s.ReleaseRunningRepairsForNodes(sd.run.ID, seg1.ID, []string{"127.0.0.1"}) {
			t.Fatal("release = false")
		}
		if n := free(); n != 2 {
			t.Fatalf("free after release = %d, want 2", n)
		}
	})
}

// Review Focus 4: locks, cleanup, DAO methods holding db.mu and GetNextFreeSegments under
// db.mu, from 20 goroutines, without deadlock.
func TestStorage_noDeadlockUnderLoad(t *testing.T) {
	clock := testutil.NewFakeClock(lockT0)
	s := newStorageT(t, "", clock)
	ctx := context.Background()
	sd := seedStorage(t, s, []string{"127.0.0.1", "127.0.0.2"}, []string{"127.0.0.2", "127.0.0.3"})
	segs, err := s.RepairSegmentDao().GetRepairSegmentsForRun(ctx, sd.run.ID)
	if err != nil {
		t.Fatal(err)
	}

	finished := make(chan struct{})
	go func() {
		defer close(finished)
		var wg sync.WaitGroup
		for g := range 20 {
			wg.Go(func() {
				for i := range 50 {
					seg := segs[(g+i)%len(segs)]
					reps := make([]string, 0, len(seg.Replicas))
					for r := range seg.Replicas {
						reps = append(reps, r)
					}
					switch g % 4 {
					case 0:
						if s.LockRunningRepairsForNodes(sd.run.ID, seg.ID, reps) {
							_, _ = s.RenewRunningRepairsForNodes(ctx, sd.run.ID, seg.ID, reps)
							s.ReleaseRunningRepairsForNodes(sd.run.ID, seg.ID, reps)
						}
					case 1:
						// GetNextFreeSegments while db.mu is held, as a run-DAO method would.
						s.db.mu.Lock()
						_, err := s.RepairSegmentDao().GetNextFreeSegments(ctx, sd.run.ID)
						s.db.mu.Unlock()
						if err != nil {
							t.Error(err)
						}
					case 2:
						if _, err := s.RepairRunDao().GetClusterRunStatuses(ctx, "test_cluster", 10); err != nil {
							t.Error(err)
						}
						if _, err := s.RepairSegmentDao().UpdateRepairSegmentStateConditional(ctx, sd.run.ID, seg.ID,
							core.SegmentStateNotStarted, core.SegmentStateNotStarted); err != nil {
							t.Error(err)
						}
					case 3:
						clock.Advance(10 * time.Second)
						s.locks.CleanupExpiredLocks()
						_, _ = s.GetLockedSegmentsForRun(context.Background(), sd.run.ID)
						_ = s.GetLockedNodesForRun(sd.run.ID)
					}
				}
			})
		}
		wg.Wait()
	}()
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Fatal("deadlock: goroutines did not finish within 10s")
	}
}

// Review Focus 5.
func TestStorage_closeIdempotent(t *testing.T) {
	s, err := NewStorage(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("first Close = %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
	}
	if s.IsStorageConnected() {
		t.Error("IsStorageConnected after Close = true")
	}
	select {
	case <-s.cleanupDone:
	case <-time.After(5 * time.Second):
		t.Fatal("cleanup goroutine still running after Close")
	}
	if _, err := s.ClusterDao().GetClusters(context.Background()); err == nil {
		t.Error("GetClusters after Close succeeded, want an error")
	}
}

func TestStorage_defaultLeadTTL(t *testing.T) {
	clock := testutil.NewFakeClock(lockT0)
	s := newStorageT(t, "", clock)
	run := core.NewTimeUUID()
	if !s.LockRunningRepairsForNodes(run, core.NewTimeUUID(), []string{"127.0.0.1"}) {
		t.Fatal("lock = false")
	}
	clock.Advance(89_999 * time.Millisecond)
	s.locks.CleanupExpiredLocks()
	if got := s.GetLockedNodesForRun(run); len(got) != 1 {
		t.Fatalf("locked nodes at 89999ms = %v, want 1", got)
	}
	clock.Advance(time.Millisecond)
	s.locks.CleanupExpiredLocks()
	if got := s.GetLockedNodesForRun(run); len(got) != 0 {
		t.Fatalf("locked nodes at 90000ms = %v, want none", got)
	}
	if got, err := s.GetLockedSegmentsForRun(context.Background(), run); err != nil || len(got) != 0 {
		t.Fatalf("locked segments at 90000ms = %v, want none", got)
	}
}
