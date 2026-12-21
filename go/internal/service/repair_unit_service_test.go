package service

// Ports RepairUnitServiceTest. Java mocks the storage DAOs; these tests use newTestContext's
// in-memory SQLite store. Java's `service` goes through a real ClusterFacade over a mocked JMX
// proxy; here the FakeClusterFacade is a plain mock (Real = nil) whose Fn fields return what
// Java's proxy mock returns, since the facade's own caching is RGO-19's concern.

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

const (
	stcs = "SizeTieredCompactionStrategy"
	twcs = "TimeWindowCompactionStrategy"
)

// unitTestCluster is Java's `cluster` field (testcluster_<random>, murmur3, seed 127.0.0.1;
// the JMX port is not ported).
func unitTestCluster(t *testing.T) core.Cluster {
	t.Helper()
	c, err := core.NewClusterBuilder().WithName("testcluster_abcdef").WithPartitioner("murmur3").
		WithSeedHosts([]string{"127.0.0.1"}).Build()
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// newUnitServiceTest is Java's setUp: blacklistTwcsTables on, a mocked facade (Real = nil).
func newUnitServiceTest(t *testing.T) (*AppContext, *enginetest.FakeClusterFacade) {
	t.Helper()
	ctx := newTestContext(t)
	ctx.Config.BlacklistTwcsTables = true
	f := testFacade(t, ctx)
	f.Real = nil
	return ctx, f
}

// stubProxy is the per-test `proxy.getCassandraVersion()` / `proxy.getTablesForKeyspace()` setup.
func stubProxy(f *enginetest.FakeClusterFacade, version string, tables ...core.Table) {
	f.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) { return version, nil }
	f.GetTablesForKeyspaceFn = func(context.Context, core.Cluster, string) ([]core.Table, error) {
		return slices.Clone(tables), nil
	}
}

func stubLiveNodes(f *enginetest.FakeClusterFacade, nodes ...string) {
	f.GetLiveNodesFn = func(context.Context, core.Cluster) ([]string, error) { return slices.Clone(nodes), nil }
}

func tables(strategy string, names ...string) []core.Table {
	out := make([]core.Table, 0, len(names))
	for _, n := range names {
		out = append(out, core.NewTable(n, strategy))
	}
	return out
}

// unitBuilder is RepairUnit.builder().clusterName(..).keyspaceName(..).repairThreadCount(threads).timeout(30).
func unitBuilder(cluster core.Cluster, keyspace string, threads int) core.RepairUnitBuilder {
	return core.NewRepairUnitBuilder().WithClusterName(cluster.Name).WithKeyspaceName(keyspace).
		WithRepairThreadCount(threads).WithTimeout(30)
}

func buildUnit(t *testing.T, b core.RepairUnitBuilder) core.RepairUnit {
	t.Helper()
	u, err := b.Build(core.NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func full(b core.RepairUnitBuilder) core.RepairUnitBuilder {
	return b.WithIncrementalRepair(false).WithSubrangeIncrementalRepair(false)
}

func assertTables(t *testing.T, got []string, err error, want ...string) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("tables = %v, want %v", got, want)
	}
}

func assertIllegalState(t *testing.T, err error) *IllegalStateError {
	t.Helper()
	var ise *IllegalStateError
	if !errors.As(err, &ise) {
		t.Fatalf("err = %v (%T), want *IllegalStateError", err, err)
	}
	return ise
}

func assertBool(t *testing.T, got bool, err error, want bool, msg string) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatal(msg)
	}
}

func TestRepairUnitService_getTablesToRepairRemoveOneTableTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", tables(stcs, "table1", "table2", "table3")...)
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).WithBlacklistedTables([]string{"table1"}))

	got, err := service.GetTablesToRepair(context.Background(), cluster, unit)
	assertTables(t, got, err, "table2", "table3")
}

func TestRepairUnitService_getTablesToRepairDefaultCompactionStrategyTable(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", tables("", "table1", "table2", "table3")...)
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).WithBlacklistedTables([]string{"table1"}))

	got, err := service.GetTablesToRepair(context.Background(), cluster, unit)
	assertTables(t, got, err, "table2", "table3")
}

func TestRepairUnitService_getTablesToRepairRemoveOneTableWithTwcsTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", append(tables(twcs, "table1"), tables(stcs, "table2", "table3")...)...)
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)))

	got, err := service.GetTablesToRepair(context.Background(), cluster, unit)
	assertTables(t, got, err, "table2", "table3")
}

func TestRepairUnitService_getTablesToRepairRemoveTwoTablesTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", tables(stcs, "table1", "table2", "table3")...)
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).WithBlacklistedTables([]string{"table1", "table3"}))

	got, err := service.GetTablesToRepair(context.Background(), cluster, unit)
	assertTables(t, got, err, "table2")
}

func TestRepairUnitService_getTablesToRepairRemoveTwoTablesOneWithTwcsTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", append(tables(stcs, "table1", "table2"), tables(twcs, "table3")...)...)
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).WithBlacklistedTables([]string{"table1"}))

	got, err := service.GetTablesToRepair(context.Background(), cluster, unit)
	assertTables(t, got, err, "table2")
}

func TestRepairUnitService_getTablesToRepairRemoveOneTableFromListTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", tables(stcs, "table1", "table2", "table3")...)
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2"}).WithBlacklistedTables([]string{"table1"}))

	got, err := service.GetTablesToRepair(context.Background(), cluster, unit)
	assertTables(t, got, err, "table2")
}

func TestRepairUnitService_getTablesToRepairRemoveOneTableFromListOneWithTwcsTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", append(append(tables(stcs, "table1"), tables(twcs, "table2")...), tables(stcs, "table3")...)...)
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2"}).WithBlacklistedTables([]string{"table1"}))

	got, err := service.GetTablesToRepair(context.Background(), cluster, unit)
	assertTables(t, got, err, "table2")
}

func TestRepairUnitService_getTablesToRepairRemoveAllFailingTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", tables(stcs, "table1", "table2", "table3")...)
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}))

	_, err := service.GetTablesToRepair(context.Background(), cluster, unit)
	ise := assertIllegalState(t, err)
	if want := "Invalid blacklist definition. It filtered out all tables in the keyspace."; ise.Message != want {
		t.Fatalf("message = %q, want %q", ise.Message, want)
	}
}

func TestRepairUnitService_getTablesToRepairRemoveAllFromListFailingTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", tables(stcs, "table1", "table2", "table3", "table4")...)
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}))

	_, err := service.GetTablesToRepair(context.Background(), cluster, unit)
	_ = assertIllegalState(t, err)
}

func TestRepairUnitService_findBlacklistedCompactionStrategyTablesTest(t *testing.T) {
	// Java builds a localContext with blacklistTwcsTables=false but passes the shared context
	// (blacklistTwcsTables=true) to create. Ported literally: version 2.0 < 2.1, so the result is
	// empty either way. The unused localContext is not built.
	ctx, f := newUnitServiceTest(t)
	f.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) { return "2.0", nil }
	service := NewRepairUnitService(ctx)

	got, err := service.FindBlacklistedCompactionStrategyTables(context.Background(), unitTestCluster(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("Blacklisted tables list isn't empty: %v", got)
	}
}

// Review focus 4: Cassandra reports fully qualified class names; the match ignores case.
func TestRepairUnitService_twcsFullyQualifiedNameGoExtra(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4",
		core.NewTable("table1", "org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy"),
		core.NewTable("table2", "org.apache.cassandra.db.compaction.datetieredcompactionstrategy"),
		core.NewTable("table3", "org.apache.cassandra.db.compaction."+stcs))
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)

	got, err := service.GetTablesToRepair(context.Background(), cluster, buildUnit(t, full(unitBuilder(cluster, "test", 4))))
	assertTables(t, got, err, "table3")

	// With blacklistTwcsTables off nothing is auto-blacklisted.
	ctx.Config.BlacklistTwcsTables = false
	got, err = service.GetTablesToRepair(context.Background(), cluster, buildUnit(t, full(unitBuilder(cluster, "test", 4))))
	assertTables(t, got, err, "table1", "table2", "table3")
}

func assertIllegalArgument(t *testing.T, err error) *IllegalArgumentError {
	t.Helper()
	var iae *IllegalArgumentError
	if !errors.As(err, &iae) {
		t.Fatalf("err = %v (%T), want *IllegalArgumentError", err, err)
	}
	return iae
}

func TestRepairUnitService_conflictingRepairUnitsDiffKSTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", tables(stcs, "table1", "table2", "table3", "table4")...)
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}))
	builder := unitBuilder(cluster, "test2", 4).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}).
		WithIncrementalRepair(false)

	_, err := service.ConflictingUnits(context.Background(), cluster, unit, builder)
	_ = assertIllegalState(t, err)
}

func TestRepairUnitService_conflictingRepairUnitsNoTablesTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", tables(stcs, "table1", "table2", "table3", "table4")...)
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)))
	builder := unitBuilder(cluster, "test", 3).WithIncrementalRepair(false)

	got, err := service.ConflictingUnits(context.Background(), cluster, unit, builder)
	assertBool(t, got, err, true, "Units are not conflicting")
}

func TestRepairUnitService_notConflictingRepairUnitsTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", tables(stcs, "table1", "table2", "table3", "table4")...)
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)))
	builder := unitBuilder(cluster, "test", 4).WithIncrementalRepair(false)

	got, err := service.ConflictingUnits(context.Background(), cluster, unit, builder)
	assertBool(t, got, err, true, "Units are not conflicting")
}

func TestRepairUnitService_createRepairUnitIncrPrior21Test(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	f.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) { return "2.0", nil }
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	builder := unitBuilder(cluster, "test", 4).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}).
		WithIncrementalRepair(true)

	_, _, err := service.GetOrCreateRepairUnit(context.Background(), cluster, builder, false)
	iae := assertIllegalArgument(t, err)
	if want := "Incremental repair does not work with Cassandra versions before 2.1"; iae.Message != want {
		t.Fatalf("message = %q, want %q", iae.Message, want)
	}
}

func TestRepairUnitService_createRepairUnitIncrUnknownVersionTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	f.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) {
		return "", &core.ReaperError{Message: "ouch"}
	}
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	builder := unitBuilder(cluster, "test", 4).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}).
		WithIncrementalRepair(true).WithSubrangeIncrementalRepair(false)

	unit, ok, err := service.GetOrCreateRepairUnit(context.Background(), cluster, builder, false)
	if err != nil || !ok {
		t.Fatalf("GetOrCreateRepairUnit = %v, %v, %v; want a unit", unit, ok, err)
	}
	stored, err := ctx.Storage.RepairUnitDao().GetRepairUnit(context.Background(), unit.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !stored.With().Equal(builder) {
		t.Fatalf("stored unit %+v does not match the builder", stored)
	}
}

func TestRepairUnitService_unitScheduleConflictsTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	f.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) {
		return "", &core.ReaperError{Message: "ouch"}
	}
	cluster := unitTestCluster(t)
	builder := unitBuilder(cluster, "test", 4).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}).
		WithIncrementalRepair(true).WithSubrangeIncrementalRepair(false)
	addSchedule(t, ctx, builder)
	service := NewRepairUnitService(ctx)

	got, err := service.UnitConflicts(context.Background(), cluster, builder)
	assertBool(t, got, err, true, "Unit is not conflicting with existing schedules")
}

// addSchedule stores the unit built from b and a daily schedule on it.
func addSchedule(t *testing.T, ctx *AppContext, b core.RepairUnitBuilder) core.RepairUnit {
	t.Helper()
	unit, err := ctx.Storage.RepairUnitDao().AddRepairUnit(context.Background(), b)
	if err != nil {
		t.Fatal(err)
	}
	sb := core.NewRepairScheduleBuilder(unit.ID).WithDaysBetween(1).WithNextActivation(ctx.Clock.Now()).
		WithRepairParallelism(core.RepairParallelismParallel).WithIntensity(1).WithSegmentCountPerNode(10)
	if _, err := ctx.Storage.RepairScheduleDao().AddRepairSchedule(context.Background(), sb); err != nil {
		t.Fatal(err)
	}
	return unit
}

// Review focus 1: the version strings Cassandra reports go through the gates.
func TestRepairUnitService_incrementalVersionGateGoExtra(t *testing.T) {
	cases := []struct {
		version  string
		subrange bool
		refused  string
	}{
		{"2.0.17", false, "Incremental repair does not work with Cassandra versions before 2.1"},
		{"2.1.0", false, ""},
		{"4.0-beta1", false, ""},
		{"3.11.4", true, "Subrange incremental repair does not work with Cassandra versions before 4.0.0"},
		{"4.0.0", true, ""},
	}
	for _, tc := range cases {
		t.Run(tc.version, func(t *testing.T) {
			ctx, f := newUnitServiceTest(t)
			f.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) { return tc.version, nil }
			service := NewRepairUnitService(ctx)
			cluster := unitTestCluster(t)
			builder := unitBuilder(cluster, "test", 4).WithColumnFamilies([]string{"table1"}).
				WithIncrementalRepair(!tc.subrange).WithSubrangeIncrementalRepair(tc.subrange)

			unit, ok, err := service.GetOrCreateRepairUnit(context.Background(), cluster, builder, false)
			if tc.refused != "" {
				if iae := assertIllegalArgument(t, err); iae.Message != tc.refused {
					t.Fatalf("message = %q, want %q", iae.Message, tc.refused)
				}
				return
			}
			if err != nil || !ok || !unit.IncrementalRepair {
				t.Fatalf("GetOrCreateRepairUnit = %+v, %v, %v; want an incremental unit", unit, ok, err)
			}
		})
	}
}

// Review focus 5: a unit conflicting with a schedule is refused (Optional.empty), unless forced.
func TestRepairUnitService_forceCreatesConflictingUnitGoExtra(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", tables(stcs, "table1", "table2")...)
	cluster := unitTestCluster(t)
	addSchedule(t, ctx, full(unitBuilder(cluster, "test", 4)))
	service := NewRepairUnitService(ctx)
	builder := full(unitBuilder(cluster, "test", 4)).WithColumnFamilies([]string{"table1"})

	if u, ok, err := service.GetOrCreateRepairUnit(context.Background(), cluster, builder, false); err != nil || ok {
		t.Fatalf("unforced = %+v, %v, %v; want no unit and no error", u, ok, err)
	}
	u, ok, err := service.GetOrCreateRepairUnit(context.Background(), cluster, builder, true)
	if err != nil || !ok || !slices.Equal(u.ColumnFamilies, []string{"table1"}) {
		t.Fatalf("forced = %+v, %v, %v; want the new unit", u, ok, err)
	}
}

func TestRepairUnitService_unknownTablesTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	f.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) { return "3.11.4", nil }
	f.GetTablesForKeyspaceFn = func(context.Context, core.Cluster, string) ([]core.Table, error) {
		return nil, &core.ReaperError{Message: "Fake failure"}
	}
	stubLiveNodes(f, "node1", "node2")
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)))
	builder := full(unitBuilder(cluster, "test", 3))

	got, err := service.IdenticalUnits(context.Background(), cluster, unit, builder)
	assertBool(t, got, err, true, "Units are not identical")
}

func TestRepairUnitService_conflictingRepairUnitsTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", tables(stcs, "table1", "table2", "table3", "table4")...)
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}))
	builder := full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"})

	got, err := service.IdenticalUnits(context.Background(), cluster, unit, builder)
	assertBool(t, got, err, true, "Units are not conflicting")
}

func TestRepairUnitService_identicalRepairUnitsIncrFullTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", tables(stcs, "table1", "table2", "table3", "table4")...)
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, unitBuilder(cluster, "test", 4).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}).
		WithIncrementalRepair(true).WithSubrangeIncrementalRepair(false))
	builder := full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"})

	got, err := service.IdenticalUnits(context.Background(), cluster, unit, builder)
	assertBool(t, got, err, false, "Units are identical")
}

func TestRepairUnitService_identicalRepairUnitsDiffTablesTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", tables(stcs, "table1", "table2", "table3", "table4")...)
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}))
	builder := full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table4"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"})

	got, err := service.ConflictingUnits(context.Background(), cluster, unit, builder)
	assertBool(t, got, err, false, "Units are identical")

	builder2 := full(unitBuilder(cluster, "test", 4)).
		WithBlacklistedTables([]string{"table1", "table2", "table3"})
	got, err = service.IdenticalUnits(context.Background(), cluster, unit, builder2)
	assertBool(t, got, err, false, "Units are identical")
}

func TestRepairUnitService_identicalRepairUnitsDiffNodesTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", tables(stcs, "table1", "table2", "table3", "table4")...)
	stubLiveNodes(f, "node1", "node2")
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}).
		WithNodes([]string{"node1"}))
	builder := full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}).
		WithNodes([]string{"node2"})

	got, err := service.IdenticalUnits(context.Background(), cluster, unit, builder)
	assertBool(t, got, err, false, "Units are identical")
}

func TestRepairUnitService_conflictingRepairUnitsSameDcsTest(t *testing.T) {
	// Java: a mock(ClusterFacade.class) whose getDatacenter(any()) returns dc1.
	ctx, f := newUnitServiceTest(t)
	f.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) { return "3.11.4", nil }
	f.GetDatacenterForNodeFn = func(context.Context, core.Node) (string, error) { return "dc1", nil }
	repairUnitService := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}).
		WithDatacenters([]string{"dc1"}).WithNodes([]string{"node1"}))
	builder := full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}).
		WithNodes([]string{"node1"})

	got, err := repairUnitService.IdenticalUnits(context.Background(), cluster, unit, builder)
	assertBool(t, got, err, true, "Units are not identical")
}

func TestRepairUnitService_identicalRepairUnitsDifferentDcsTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", tables(stcs, "table1", "table2", "table3", "table4")...)
	stubLiveNodes(f, "node1", "node2")
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}).
		WithDatacenters([]string{"dc1"}).WithNodes([]string{"node1"}))
	builder := full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}).
		WithDatacenters([]string{"dc2"}).WithNodes([]string{"node1"})

	got, err := service.IdenticalUnits(context.Background(), cluster, unit, builder)
	assertBool(t, got, err, false, "Units are identical")
}

func TestRepairUnitService_identicalRepairUnitsNonExistentNodesTest(t *testing.T) {
	// Java: a mock(ClusterFacade.class); getDatacenter fails, getLiveNodes returns node1, node2.
	ctx, f := newUnitServiceTest(t)
	f.GetDatacenterForNodeFn = func(context.Context, core.Node) (string, error) {
		return "", &core.ReaperError{Message: "fake exception"}
	}
	stubLiveNodes(f, "node1", "node2")
	repairUnitService := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}))
	builder := full(unitBuilder(cluster, "test", 3)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"})

	got, err := repairUnitService.IdenticalUnits(context.Background(), cluster, unit, builder)
	assertBool(t, got, err, true, "Units are not identical")
}

func TestRepairUnitService_identicalRepairUnitsFailGetDcsTest(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	stubProxy(f, "3.11.4", tables(stcs, "table1", "table2", "table3", "table4")...)
	stubLiveNodes(f, "node1", "node2")
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}).
		WithNodes([]string{"node1"}))
	builder := full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}).
		WithNodes([]string{"node3"})

	got, err := service.IdenticalUnits(context.Background(), cluster, unit, builder)
	assertBool(t, got, err, false, "Units are identical")
}

func TestRepairUnitService_missingLiveNodesTest(t *testing.T) {
	// Java: a mock(ClusterFacade.class); getDatacenter and getLiveNodes both fail.
	ctx, f := newUnitServiceTest(t)
	f.GetDatacenterForNodeFn = func(context.Context, core.Node) (string, error) {
		return "", &core.ReaperError{Message: "fake exception"}
	}
	f.GetLiveNodesFn = func(context.Context, core.Cluster) ([]string, error) {
		return nil, &core.ReaperError{Message: "ouch"}
	}
	repairUnitService := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"}))
	builder := full(unitBuilder(cluster, "test", 3)).
		WithColumnFamilies([]string{"table1", "table2", "table3"}).
		WithBlacklistedTables([]string{"table1", "table2", "table3"})

	got, err := repairUnitService.IdenticalUnits(context.Background(), cluster, unit, builder)
	assertBool(t, got, err, true, "Units are not identical")
}

// Review focus 3: builder sets set directly (unsorted, with duplicates) compare as sets.
func TestRepairUnitService_identicalUnitsIgnoresOrderGoExtra(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	f.GetDatacenterForNodeFn = func(context.Context, core.Node) (string, error) { return "dc1", nil }
	service := NewRepairUnitService(ctx)
	cluster := unitTestCluster(t)
	unit := buildUnit(t, full(unitBuilder(cluster, "test", 4)).
		WithColumnFamilies([]string{"a", "b"}).WithNodes([]string{"n1", "n2"}))
	builder := full(unitBuilder(cluster, "test", 3))
	builder.ColumnFamilies = []string{"b", "a", "a"}
	builder.Nodes = []string{"n2", "n1", "n1"}

	got, err := service.IdenticalUnits(context.Background(), cluster, unit, builder)
	assertBool(t, got, err, true, "{b,a,a} is not identical to {a,b}")
}
