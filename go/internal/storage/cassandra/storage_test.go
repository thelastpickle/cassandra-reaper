package cassandra

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/cassandratest"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/storagetest"
)

var (
	_ storage.Store       = (*Storage)(nil)
	_ storage.Distributed = (*Storage)(nil)
)

// openStorage opens a Storage on keyspace as the instance.
func openStorage(t *testing.T, keyspace string, instance core.UUID) *Storage {
	t.Helper()
	cfg := nodeConfig(t)
	cfg.SessionKeyspaceName = keyspace
	s, err := Open(context.Background(), cfg, Options{InstanceID: instance, HangingRepairTimeoutMins: javaDefaultTimeout,
		LeadWait: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// Two instances open one keyspace, which the first initialises, and share what is in it.
func TestStorage(t *testing.T) {
	keyspace, ctx := cassandratest.Keyspace(t), context.Background()
	a := openStorage(t, strings.ToUpper(keyspace), instanceA) // the name folds, as in Java
	b := openStorage(t, keyspace, instanceB)
	if !a.IsStorageConnected() || !a.IsPersistent() {
		t.Errorf("connected %v, persistent %v; want both", a.IsStorageConnected(), a.IsPersistent())
	}

	t.Run("engine fixtures", func(t *testing.T) {
		cluster := enginetest.AddCluster(t, a, "engine")
		unit := enginetest.AddRepairUnit(t, a, cluster, "ks")
		run, segments := enginetest.AddRunWithSegments(t, a, unit, 3)
		got, ok, err := b.RepairRunDao().GetRepairRun(ctx, run.ID)
		if got.CreationTime.Equal(run.CreationTime) {
			got.CreationTime = run.CreationTime // the same time in another zone
		}
		if err != nil || !ok || !reflect.DeepEqual(got, run) {
			t.Errorf("b reads %#v, %v, %v; want %#v", got, ok, err, run)
		}
		free, err := b.GetNextFreeSegmentsForRanges(ctx, run.ID, []core.RingRange{segments[1].TokenRange.BaseRange})
		if err != nil || !reflect.DeepEqual(free, segments[1:2]) {
			t.Errorf("GetNextFreeSegmentsForRanges = %+v, %v; want %+v", free, err, segments[1])
		}
	})
	t.Run("locks", func(t *testing.T) {
		run, segment, nodes := core.NewTimeUUID(), core.NewTimeUUID(), []string{"n1", "n2"}
		if !a.LockRunningRepairsForNodes(run, segment, nodes) || b.LockRunningRepairsForNodes(run, segment, nodes) {
			t.Error("a does not have the locks to itself")
		}
		if ok, err := a.RenewRunningRepairsForNodes(ctx, run, segment, nodes); err != nil || !ok {
			t.Errorf("a renews the locks: %v, %v; want true", ok, err)
		}
		if ok, err := b.RenewRunningRepairsForNodes(ctx, run, segment, nodes); err != nil || ok {
			t.Errorf("b renews a's locks: %v, %v; want false", ok, err)
		}
		if got, err := b.GetLockedSegmentsForRun(ctx, run); err != nil || !reflect.DeepEqual(got, []core.UUID{segment}) {
			t.Errorf("GetLockedSegmentsForRun = %v, %v", got, err)
		}
		if b.ReleaseRunningRepairsForNodes(run, segment, nodes) || !a.ReleaseRunningRepairsForNodes(run, segment, nodes) {
			t.Error("not a releases the locks")
		}
	})
	t.Run("leads", func(t *testing.T) {
		id := core.NewTimeUUID()
		if ok, err := a.TakeLead(ctx, id); err != nil || !ok {
			t.Errorf("TakeLead = %v, %v", ok, err)
		}
		if ok, err := b.TakeLeadTTL(ctx, id, time.Minute); err != nil || ok {
			t.Errorf("b's TakeLeadTTL = %v, %v", ok, err)
		}
	})
	t.Run("percent repaired", func(t *testing.T) {
		m := core.PercentRepairedMetric{Cluster: "engine", RepairScheduleID: core.NewTimeUUID(), Node: "n1", KeyspaceName: "ks", TableName: "t", PercentRepaired: 42}
		a.StorePercentRepairedMetric(m)
		got := b.GetPercentRepairedMetrics(m.Cluster, m.RepairScheduleID, time.Now().Add(-10*time.Minute).UnixMilli())
		if len(got) != 1 || got[0].PercentRepaired != 42 {
			t.Errorf("GetPercentRepairedMetrics = %+v", got)
		}
	})
	t.Run("operations", func(t *testing.T) {
		if err := a.OperationsDao().StoreOperations(ctx, "engine", storage.OpStreaming, "n1", "[]"); err != nil {
			t.Fatal(err)
		}
		if got, err := b.OperationsDao().ListOperations(ctx, "engine", storage.OpStreaming, "n1"); err != nil || got != "[]" {
			t.Errorf("ListOperations = %q, %v", got, err)
		}
		if err := a.PurgeMetrics(ctx); err != nil {
			t.Error(err)
		}
	})
	t.Run("faults", func(t *testing.T) {
		failing := errors.New("injected")
		storage.WithFaults(b, storage.Faults{RepairSegmentDao: func(real storage.RepairSegmentDAO) storage.RepairSegmentDAO { return failingCount{real, failing} }})
		defer storage.WithFaults(b, storage.Faults{})
		if _, err := b.RepairSegmentDao().GetSegmentAmountForRepairRun(ctx, core.NewTimeUUID()); !errors.Is(err, failing) {
			t.Errorf("err = %v, want the injected one", err)
		}
	})
	t.Run("clear", func(t *testing.T) { clearStorage(ctx, t, a) })
	t.Run("suite", func(t *testing.T) { // on the DAOs that the storage hands out
		backend := newDAOBehaviour()
		backend.Clusters, backend.Units, backend.Runs, backend.Schedules, backend.Segments = a.ClusterDao(), a.RepairUnitDao(), a.RepairRunDao(), a.RepairScheduleDao(), a.RepairSegmentDao()
		storagetest.TestRepairUnitDAO(t, backend)
		storagetest.TestRepairScheduleDAO(t, backend)
	})
	t.Run("close", func(t *testing.T) { closeStorage(ctx, t, a, b) })
}

type failingCount struct {
	storage.RepairSegmentDAO
	err error
}

func (f failingCount) GetSegmentAmountForRepairRun(context.Context, core.UUID) (int, error) {
	return 0, f.err
}

// clearStorage checks that ClearDatabase empties the tables that it empties on SQLite, and what
// is cached of them, and no other table.
func clearStorage(ctx context.Context, t *testing.T, s *Storage) {
	t.Helper()
	cluster := enginetest.AddCluster(t, s, "cleared")
	unit := enginetest.AddRepairUnit(t, s, cluster, "ks")
	run, _ := enginetest.AddRunWithSegments(t, s, unit, 2)
	if _, err := s.RepairScheduleDao().AddRepairSchedule(ctx, core.NewRepairScheduleBuilder(unit.ID).WithDaysBetween(1).
		WithNextActivation(time.Now()).WithRepairParallelism(core.RepairParallelismParallel).WithIntensity(1).WithSegmentCountPerNode(1).WithOwner("o")); err != nil {
		t.Fatal(err)
	}
	mustExec(t, s.session, "INSERT INTO diagnostic_event_subscription(id, cluster) VALUES (uuid(), 'cleared')")
	if err := s.SaveHeartbeat(ctx); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.TakeLead(ctx, run.ID); err != nil || !ok || !s.LockRunningRepairsForNodes(run.ID, run.ID, []string{"n1"}) {
		t.Fatalf("TakeLead = %v, %v", ok, err)
	}
	if got, err := s.ClusterDao().GetClusters(ctx); err != nil || len(got) == 0 {
		t.Fatalf("GetClusters = %v, %v", got, err)
	}
	cleared := []string{"cluster", "repair_unit_v1", "repair_run", "repair_run_by_cluster_v2", "repair_run_by_unit", "repair_schedule_v1",
		"repair_schedule_by_cluster_and_keyspace", "diagnostic_event_subscription"}
	kept := []string{"leader", "running_reapers", "running_repairs", "percent_repaired_by_schedule", "node_operations", "schema_migration"}
	for _, table := range append(cleared, kept...) {
		if rowCount(t, s.session, table) == 0 {
			t.Errorf("%s is empty before", table)
		}
	}
	if err := s.ClearDatabase(ctx); err != nil {
		t.Fatal(err)
	}
	for _, table := range cleared {
		if n := rowCount(t, s.session, table); n != 0 {
			t.Errorf("%s has %d rows", table, n)
		}
	}
	for _, table := range kept {
		if rowCount(t, s.session, table) == 0 {
			t.Errorf("%s was cleared", table)
		}
	}
	if got, err := s.ClusterDao().GetClusters(ctx); err != nil || len(got) != 0 {
		t.Errorf("GetClusters = %v, %v; want none", got, err)
	}
	if got, err := s.RepairUnitDao().GetRepairUnit(ctx, unit.ID); !errors.Is(err, storage.ErrNotFound) {
		t.Errorf("GetRepairUnit = %+v, %v; want none", got, err)
	}
}

// closeStorage checks that a, once closed, is no longer counted, and what its calls answer then.
func closeStorage(ctx context.Context, t *testing.T, a, b *Storage) {
	t.Helper()
	for _, s := range []*Storage{a, b} {
		if err := s.SaveHeartbeat(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := b.CountRunningReapers(ctx); err != nil || n != 2 {
		t.Errorf("CountRunningReapers = %d, %v; want 2", n, err)
	}
	log := captureLog(t)
	for range 2 {
		if err := a.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}
	if n := strings.Count(log.String(), "Reaper is stopping, removing this instance from running reapers..."); n != 1 {
		t.Errorf("logged %d times: %s", n, log.String())
	}
	if a.IsStorageConnected() {
		t.Error("connected after Close")
	}
	if got, err := b.GetRunningReapers(ctx); err != nil || !reflect.DeepEqual(got, []core.UUID{instanceB}) {
		t.Errorf("GetRunningReapers = %v, %v; want b", got, err)
	}

	run, segment := core.NewTimeUUID(), core.NewTimeUUID()
	for name, call := range map[string]func(core.UUID, core.UUID, []string) bool{"lock": a.LockRunningRepairsForNodes,
		"release": a.ReleaseRunningRepairsForNodes} {
		log.Reset()
		if call(run, segment, []string{"n1"}) {
			t.Errorf("%s: true without a session", name)
		}
		if text := log.String(); !strings.Contains(text, "level=ERROR") || !strings.Contains(text, run.String()) {
			t.Errorf("%s: logged %q", name, text)
		}
	}
	if ok, err := a.RenewRunningRepairsForNodes(ctx, run, segment, []string{"n1"}); err == nil || ok {
		t.Errorf("renew without a session: %v, %v; want an error, which is not \"lost\"", ok, err)
	}
	if _, err := a.GetLockedSegmentsForRun(ctx, run); err == nil {
		t.Error("GetLockedSegmentsForRun answers without a session")
	}
	if err := a.ClearDatabase(ctx); err == nil || !strings.Contains(err.Error(), "clear the table") {
		t.Errorf("ClearDatabase without a session: %v", err)
	}
}

func TestOpen_refusals(t *testing.T) {
	cfg := nodeConfig(t)
	cfg.SessionKeyspaceName = "Reaper_Missing"
	if s, err := Open(context.Background(), cfg, Options{InstanceID: instanceA}); err == nil || err.Error() != "Invalid keyspace reaper_missing" || s != nil {
		t.Errorf("missing keyspace: %v", err)
	}
	keyspace := cassandratest.Keyspace(t)
	cfg.SessionKeyspaceName = keyspace
	if _, err := Open(context.Background(), cfg, Options{InstanceID: instanceA, SkipMigration: true}); err == nil || !strings.Contains(err.Error(), "REAPER_SKIP_SCHEMA_MIGRATION") {
		t.Errorf("no schema, migration skipped: %v", err)
	}
	cfg.SSL = true
	if _, err := Open(context.Background(), cfg, Options{InstanceID: instanceA}); err == nil || !strings.Contains(err.Error(), "TLS") {
		t.Errorf("TLS without its configuration: %v", err)
	}
	if err := cassandratest.Session(t).Query("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?", keyspace).Scan(new(string)); !errors.Is(err, gocql.ErrNotFound) {
		t.Errorf("a refused keyspace has tables: %v", err)
	}
}
