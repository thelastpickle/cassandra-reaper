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
	assertIllegalState(t, err)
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
