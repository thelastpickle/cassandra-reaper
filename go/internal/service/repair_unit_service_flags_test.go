package service

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// A request that does not mention incremental repair, or turns it off, is not held to the
// incremental version gate.
func TestRepairUnitService_noIncrementalRequestSkipsVersionGateGoExtra(t *testing.T) {
	cluster := unitTestCluster(t)
	cases := map[string]func(core.RepairUnitBuilder) core.RepairUnitBuilder{
		"flags unset": func(b core.RepairUnitBuilder) core.RepairUnitBuilder { return b },
		"flags off":   full,
	}
	for name, edit := range cases {
		t.Run(name, func(t *testing.T) {
			ctx, f := newUnitServiceTest(t)
			stubProxy(f, "2.0", tables(stcs, "table1")...)
			stubLiveNodes(f, "127.0.0.1")
			service := NewRepairUnitService(ctx)

			unit, ok, err := service.GetOrCreateRepairUnit(context.Background(), cluster,
				edit(unitBuilder(cluster, "test", 4)).WithColumnFamilies([]string{"table1"}), false)

			if name == "flags unset" {
				// The unit cannot be built without the flags, but the gate must not trip, or panic.
				var iae *IllegalArgumentError
				if err == nil || errors.As(err, &iae) {
					t.Fatalf("GetOrCreateRepairUnit without flags = %v, %v; want the builder's error", ok, err)
				}
				return
			}
			if err != nil || !ok {
				t.Fatalf("GetOrCreateRepairUnit on 2.0 = %v, %v, %v; want a unit", unit, ok, err)
			}
		})
	}
}

// IdenticalUnits compares the incremental settings of the unit with the builder's, an unset
// setting meaning off.
func TestRepairUnitService_identicalUnitsIncrementalFlagsGoExtra(t *testing.T) {
	cluster := unitTestCluster(t)
	cases := []struct {
		name          string
		unit, builder func(core.RepairUnitBuilder) core.RepairUnitBuilder
		want          bool
	}{
		{"both unset", func(b core.RepairUnitBuilder) core.RepairUnitBuilder { return full(b) },
			func(b core.RepairUnitBuilder) core.RepairUnitBuilder { return b }, true},
		{"incremental on both sides",
			func(b core.RepairUnitBuilder) core.RepairUnitBuilder {
				return b.WithIncrementalRepair(true).WithSubrangeIncrementalRepair(false)
			},
			func(b core.RepairUnitBuilder) core.RepairUnitBuilder {
				return b.WithIncrementalRepair(true).WithSubrangeIncrementalRepair(false)
			}, true},
		{"subrange on both sides",
			func(b core.RepairUnitBuilder) core.RepairUnitBuilder {
				return b.WithIncrementalRepair(true).WithSubrangeIncrementalRepair(true)
			},
			func(b core.RepairUnitBuilder) core.RepairUnitBuilder {
				return b.WithIncrementalRepair(true).WithSubrangeIncrementalRepair(true)
			}, true},
		{"subrange only on the unit",
			func(b core.RepairUnitBuilder) core.RepairUnitBuilder {
				return b.WithIncrementalRepair(true).WithSubrangeIncrementalRepair(true)
			},
			func(b core.RepairUnitBuilder) core.RepairUnitBuilder {
				return b.WithIncrementalRepair(true).WithSubrangeIncrementalRepair(false)
			}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx, f := newUnitServiceTest(t)
			stubProxy(f, "4.0.1", tables(stcs, "table1", "table2")...)
			stubLiveNodes(f, "127.0.0.1")
			service := NewRepairUnitService(ctx)
			unit := buildUnit(t, c.unit(unitBuilder(cluster, "test", 4)).WithColumnFamilies([]string{"table1"}))
			// A different timeout keeps the builders from being equal outright.
			builder := c.builder(unitBuilder(cluster, "test", 4)).WithColumnFamilies([]string{"table1"}).WithTimeout(99)

			got, err := service.IdenticalUnits(context.Background(), cluster, unit, builder)

			assertBool(t, got, err, c.want, c.name)
		})
	}
}

// The nodes of a unit are the requested ones, else the live ones; an unreachable cluster has none.
func TestRepairUnitService_getRepairUnitNodesGoExtra(t *testing.T) {
	cluster := unitTestCluster(t)
	ctx, f := newUnitServiceTest(t)
	service := NewRepairUnitService(ctx)
	stubLiveNodes(f, "127.0.0.3", "127.0.0.1")

	if got := service.getRepairUnitNodes(context.Background(), cluster, unitBuilder(cluster, "test", 4)); !slices.Equal(got, []string{"127.0.0.1", "127.0.0.3"}) {
		t.Errorf("live nodes = %v", got)
	}
	if got := service.getRepairUnitNodes(context.Background(), cluster,
		unitBuilder(cluster, "test", 4).WithNodes([]string{"b", "a"})); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("requested nodes = %v", got)
	}
	f.GetLiveNodesFn = func(context.Context, core.Cluster) ([]string, error) { return nil, errors.New("down") }
	if got := service.getRepairUnitNodes(context.Background(), cluster, unitBuilder(cluster, "test", 4)); len(got) != 0 {
		t.Errorf("nodes of an unreachable cluster = %v, want none", got)
	}
}

// Cassandra 2.1 itself is the first version whose TWCS and DTCS tables are blacklisted.
func TestRepairUnitService_blacklistedFromVersion21GoExtra(t *testing.T) {
	ctx, f := newUnitServiceTest(t)
	f.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) { return "2.1", nil }
	service := NewRepairUnitService(ctx)

	got, err := service.FindBlacklistedCompactionStrategyTables(context.Background(), unitTestCluster(t),
		tables("TimeWindowCompactionStrategy", "table1"))

	assertTables(t, got, err, "table1")
}
