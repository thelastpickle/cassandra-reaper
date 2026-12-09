package core

import (
	"reflect"
	"testing"
)

func fullRepairUnitBuilder() RepairUnitBuilder {
	return NewRepairUnitBuilder().
		WithClusterName("cluster").
		WithKeyspaceName("ks").
		WithColumnFamilies([]string{"t2", "t1"}).
		WithIncrementalRepair(false).
		WithSubrangeIncrementalRepair(false).
		WithNodes([]string{"n2", "n1"}).
		WithDatacenters([]string{"dc1"}).
		WithBlacklistedTables([]string{"b"}).
		WithRepairThreadCount(4).
		WithTimeout(30)
}

func mustBuildRepairUnit(t *testing.T, b RepairUnitBuilder) RepairUnit {
	t.Helper()
	u, err := b.Build(MustParseUUID("00000000-0000-0000-0000-000000000001"))
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func TestRepairUnitBuilder_MissingRequired(t *testing.T) {
	cases := []struct {
		name  string
		unset func(*RepairUnitBuilder)
		want  string
	}{
		{"clusterName", func(b *RepairUnitBuilder) { b.ClusterName = "" }, "clusterName(..) must be called before build(..)"},
		{"keyspaceName", func(b *RepairUnitBuilder) { b.KeyspaceName = "" }, "keyspaceName(..) must be called before build(..)"},
		{"incrementalRepair", func(b *RepairUnitBuilder) { b.IncrementalRepair = nil }, "incrementalRepair(..) must be called before build(..)"},
		{"subrangeIncrementalRepair", func(b *RepairUnitBuilder) { b.SubrangeIncrementalRepair = nil }, "subrangeIncrementalRepair(..) must be called before build(..)"},
		{"repairThreadCount", func(b *RepairUnitBuilder) { b.RepairThreadCount = nil }, "repairThreadCount(..) must be called before build(..)"},
		{"timeout", func(b *RepairUnitBuilder) { b.Timeout = nil }, "timeout(..) must be called before build(..)"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			b := fullRepairUnitBuilder()
			c.unset(&b)
			_, err := b.Build(UUID{})
			if err == nil || err.Error() != c.want {
				t.Fatalf("got %v, want %q", err, c.want)
			}
		})
	}
	// Java checks in order: with everything unset, clusterName is reported first.
	if _, err := NewRepairUnitBuilder().Build(UUID{}); err == nil || err.Error() != cases[0].want {
		t.Fatalf("got %v", err)
	}
}

func TestRepairUnit_SubrangeIncrementalImpliesIncremental(t *testing.T) {
	u := mustBuildRepairUnit(t, fullRepairUnitBuilder().WithIncrementalRepair(false).WithSubrangeIncrementalRepair(true))
	if !u.IncrementalRepair || !u.SubrangeIncrementalRepair {
		t.Fatalf("got incremental=%v subrange=%v", u.IncrementalRepair, u.SubrangeIncrementalRepair)
	}
}

func TestRepairUnit_SetsSortedAndDeduplicated(t *testing.T) {
	u := mustBuildRepairUnit(t, fullRepairUnitBuilder().WithColumnFamilies([]string{"b", "a", "b"}))
	if want := []string{"a", "b"}; !reflect.DeepEqual(u.ColumnFamilies, want) {
		t.Fatalf("got %v, want %v", u.ColumnFamilies, want)
	}
}

func TestRepairUnitBuilder_Equal(t *testing.T) {
	a := fullRepairUnitBuilder()
	b := fullRepairUnitBuilder()
	if !a.Equal(b) {
		t.Fatal("identical builders must be equal")
	}

	// Exported fields can be assigned unsorted, bypassing the setters.
	b.BlacklistedTables = []string{"y", "x", "x"}
	a.BlacklistedTables = []string{"x", "y"}
	if !a.Equal(b) {
		t.Fatal("set fields must compare independent of order and duplicates")
	}

	mutations := map[string]func(*RepairUnitBuilder){
		"clusterName":       func(b *RepairUnitBuilder) { b.ClusterName = "other" },
		"keyspaceName":      func(b *RepairUnitBuilder) { b.KeyspaceName = "other" },
		"columnFamilies":    func(b *RepairUnitBuilder) { b.ColumnFamilies = []string{"t1"} },
		"incremental":       func(b *RepairUnitBuilder) { *b = b.WithIncrementalRepair(true) },
		"subrange":          func(b *RepairUnitBuilder) { *b = b.WithSubrangeIncrementalRepair(true) },
		"nodes":             func(b *RepairUnitBuilder) { b.Nodes = nil },
		"datacenters":       func(b *RepairUnitBuilder) { b.Datacenters = []string{"dc2"} },
		"blacklistedTables": func(b *RepairUnitBuilder) { b.BlacklistedTables = []string{"z"} },
		"repairThreadCount": func(b *RepairUnitBuilder) { *b = b.WithRepairThreadCount(5) },
		"timeout":           func(b *RepairUnitBuilder) { *b = b.WithTimeout(31) },
	}
	for name, m := range mutations {
		o := fullRepairUnitBuilder()
		m(&o)
		if fullRepairUnitBuilder().Equal(o) || o.Equal(fullRepairUnitBuilder()) {
			t.Errorf("%s: builders differing in this field must not be equal", name)
		}
	}

	// Unset differs from a set false / 0.
	for name, m := range map[string]func(*RepairUnitBuilder){
		"incremental": func(b *RepairUnitBuilder) { b.IncrementalRepair = nil },
		"subrange":    func(b *RepairUnitBuilder) { b.SubrangeIncrementalRepair = nil },
		"threads":     func(b *RepairUnitBuilder) { b.RepairThreadCount = nil },
		"timeout":     func(b *RepairUnitBuilder) { b.Timeout = nil },
	} {
		set := fullRepairUnitBuilder().WithRepairThreadCount(0).WithTimeout(0)
		unset := set
		m(&unset)
		if set.Equal(unset) || unset.Equal(set) {
			t.Errorf("%s: unset must differ from set false/0", name)
		}
		if !unset.Equal(unset) {
			t.Errorf("%s: unset builder must equal itself", name)
		}
	}
}

func TestRepairUnit_BuildCopiesSlices(t *testing.T) {
	cfs := []string{"a", "b"}
	b := fullRepairUnitBuilder()
	b.ColumnFamilies = cfs
	u := mustBuildRepairUnit(t, b)
	cfs[0] = "mutated"
	b.ColumnFamilies[1] = "mutated"
	if want := []string{"a", "b"}; !reflect.DeepEqual(u.ColumnFamilies, want) {
		t.Fatalf("Build aliased the input: got %v", u.ColumnFamilies)
	}

	w := u.With()
	w.ColumnFamilies[0] = "mutated"
	w.Nodes[0] = "mutated"
	w.Datacenters[0] = "mutated"
	w.BlacklistedTables[0] = "mutated"
	if u.ColumnFamilies[0] != "a" || u.Nodes[0] != "n1" || u.Datacenters[0] != "dc1" || u.BlacklistedTables[0] != "b" {
		t.Fatalf("With aliased the unit: %+v", u)
	}
}

func TestRepairUnit_WithRoundTrips(t *testing.T) {
	for _, sub := range []bool{false, true} {
		u := mustBuildRepairUnit(t, fullRepairUnitBuilder().WithSubrangeIncrementalRepair(sub))
		got, err := u.With().Build(u.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, u) {
			t.Fatalf("got %+v, want %+v", got, u)
		}
	}
	// Empty sets round-trip too.
	u := mustBuildRepairUnit(t, NewRepairUnitBuilder().WithClusterName("c").WithKeyspaceName("k").
		WithIncrementalRepair(true).WithSubrangeIncrementalRepair(false).WithRepairThreadCount(1).WithTimeout(1))
	got, err := u.With().Build(u.ID)
	if err != nil || !reflect.DeepEqual(got, u) {
		t.Fatalf("got %+v, %v; want %+v", got, err, u)
	}
}
