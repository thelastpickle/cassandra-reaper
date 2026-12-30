package enginetest

import (
	"context"
	"math/big"
	"slices"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// The fixtures below mirror the setups Java engine tests write out by hand (RepairRunnerTest,
// SegmentRunnerTest). Each takes the test first, stops it with Fatal on any error, and returns
// what was stored.

// AddCluster stores an ACTIVE cluster named name with seeds (default 127.0.0.1), as Java's
// Cluster.builder().withName(..).withSeedHosts(..).withState(ACTIVE) then addCluster. It has a
// partitioner, which the Cassandra storage asks for.
func AddCluster(t testing.TB, s storage.Store, name string, seeds ...string) core.Cluster {
	t.Helper()
	if len(seeds) == 0 {
		seeds = []string{"127.0.0.1"}
	}
	c, err := core.NewClusterBuilder().WithName(name).WithSeedHosts(seeds).WithState(core.ClusterStateActive).
		WithPartitioner("org.apache.cassandra.dht.Murmur3Partitioner").Build()
	if err != nil {
		t.Fatalf("AddCluster(%q): %v", name, err)
	}
	ctx := context.Background()
	if _, err := s.ClusterDao().AddCluster(ctx, c); err != nil {
		t.Fatalf("AddCluster(%q): %v", name, err)
	}
	stored, err := s.ClusterDao().GetCluster(ctx, c.Name)
	if err != nil {
		t.Fatalf("AddCluster(%q): %v", name, err)
	}
	return stored
}

// UnitOption changes the repair unit AddRepairUnit stores.
type UnitOption func(*core.RepairUnitBuilder)

// UnitTables sets the column families (default: table1, Java's TABLES).
func UnitTables(tables ...string) UnitOption {
	return func(b *core.RepairUnitBuilder) { b.ColumnFamilies = tables }
}

// UnitIncremental sets incrementalRepair (default false).
func UnitIncremental(v bool) UnitOption {
	return func(b *core.RepairUnitBuilder) { b.IncrementalRepair = &v }
}

// UnitSubrangeIncremental sets subrangeIncrementalRepair (default false).
func UnitSubrangeIncremental(v bool) UnitOption {
	return func(b *core.RepairUnitBuilder) { b.SubrangeIncrementalRepair = &v }
}

// UnitNodes sets the nodes (default none).
func UnitNodes(nodes ...string) UnitOption {
	return func(b *core.RepairUnitBuilder) { b.Nodes = nodes }
}

// UnitDatacenters sets the datacenters (default none).
func UnitDatacenters(dcs ...string) UnitOption {
	return func(b *core.RepairUnitBuilder) { b.Datacenters = dcs }
}

// UnitBlacklistedTables sets the blacklisted tables (default none).
func UnitBlacklistedTables(tables ...string) UnitOption {
	return func(b *core.RepairUnitBuilder) { b.BlacklistedTables = tables }
}

// UnitRepairThreadCount sets repairThreadCount (default 1).
func UnitRepairThreadCount(n int) UnitOption {
	return func(b *core.RepairUnitBuilder) { b.RepairThreadCount = &n }
}

// UnitTimeout sets the segment timeout in minutes (default 30).
func UnitTimeout(minutes int) UnitOption {
	return func(b *core.RepairUnitBuilder) { b.Timeout = &minutes }
}

// AddRepairUnit stores a repair unit of keyspace on cluster: tables {table1}, full repair, no
// node, datacenter or blacklist restriction, 1 repair thread, 30 minute timeout, then opts.
func AddRepairUnit(t testing.TB, s storage.Store, cluster core.Cluster, keyspace string, opts ...UnitOption) core.RepairUnit {
	t.Helper()
	incremental, subrange, threads, timeout := false, false, 1, 30
	b := core.RepairUnitBuilder{
		ClusterName:               cluster.Name,
		KeyspaceName:              keyspace,
		ColumnFamilies:            []string{"table1"},
		IncrementalRepair:         &incremental,
		SubrangeIncrementalRepair: &subrange,
		RepairThreadCount:         &threads,
		Timeout:                   &timeout,
	}
	for _, o := range opts {
		o(&b)
	}
	u, err := s.RepairUnitDao().AddRepairUnit(context.Background(), b)
	if err != nil {
		t.Fatalf("AddRepairUnit(%q): %v", keyspace, err)
	}
	return u
}

// AddRunWithSegments stores a NOT_STARTED run of unit (intensity 0.5, PARALLEL, the unit's
// tables) with n NOT_STARTED segments. With tokens, segment i is (tokens[i], tokens[i+1]] and
// len(tokens) must be n+1; without, the segments split [0, 100n) into ranges of 100. It returns
// the stored run and its segments ordered by start token.
func AddRunWithSegments(t testing.TB, s storage.Store, unit core.RepairUnit, n int, tokens ...*big.Int) (core.RepairRun, []core.RepairSegment) {
	t.Helper()
	if len(tokens) == 0 {
		for i := range n + 1 {
			tokens = append(tokens, big.NewInt(int64(100*i)))
		}
	}
	if len(tokens) != n+1 {
		t.Fatalf("AddRunWithSegments: %d segments need %d tokens, got %d", n, n+1, len(tokens))
	}
	segs := make([]core.RepairSegmentBuilder, n)
	for i := range n {
		seg, err := core.NewSegmentBuilder().WithTokenRange(core.NewRingRange(tokens[i], tokens[i+1])).Build()
		if err != nil {
			t.Fatalf("AddRunWithSegments: %v", err)
		}
		segs[i] = core.NewRepairSegmentBuilder(seg, unit.ID)
	}
	ctx := context.Background()
	run, err := s.RepairRunDao().AddRepairRun(ctx, core.NewRepairRunBuilder(unit.ClusterName, unit.ID).
		WithIntensity(0.5).
		WithSegmentCount(n).
		WithRepairParallelism(core.RepairParallelismParallel).
		WithTables(unit.ColumnFamilies), segs)
	if err != nil {
		t.Fatalf("AddRunWithSegments: %v", err)
	}
	stored, err := s.RepairSegmentDao().GetRepairSegmentsForRun(ctx, run.ID)
	if err != nil {
		t.Fatalf("AddRunWithSegments: %v", err)
	}
	slices.SortFunc(stored, func(a, b core.RepairSegment) int { return a.StartToken().Cmp(b.StartToken()) })
	return run, stored
}
