package core

import (
	"errors"
	"slices"
)

// Java field / member                      | Go field / member                      | Notes
// RepairUnit.id                            | RepairUnit.ID                          | UUID; the zero UUID stands for null.
// RepairUnit.clusterName                   | RepairUnit.ClusterName                 | string.
// RepairUnit.keyspaceName                  | RepairUnit.KeyspaceName                | string.
// RepairUnit.columnFamilies (Set<String>)  | RepairUnit.ColumnFamilies              | Sorted, deduplicated []string, copied on the way in and out of builders.
// RepairUnit.incrementalRepair             | RepairUnit.IncrementalRepair           | Build sets it to incremental || subrangeIncremental, as the Java constructor does.
// RepairUnit.subrangeIncrementalRepair     | RepairUnit.SubrangeIncrementalRepair   | bool.
// RepairUnit.nodes (Set<String>)           | RepairUnit.Nodes                       | Sorted, deduplicated []string.
// RepairUnit.datacenters (Set<String>)     | RepairUnit.Datacenters                 | Sorted, deduplicated []string.
// RepairUnit.blacklistedTables (Set)       | RepairUnit.BlacklistedTables           | Sorted, deduplicated []string.
// RepairUnit.repairThreadCount             | RepairUnit.RepairThreadCount           | int.
// RepairUnit.timeout                       | RepairUnit.Timeout                     | int.
// RepairUnit.builder()                     | NewRepairUnitBuilder()                 | Empty sets, everything else unset.
// RepairUnit.with()                        | RepairUnit.With()                      | Seeds every field; slices are copied.
// Builder (public fields)                  | RepairUnitBuilder (exported fields)    | Boolean/Integer become *bool/*int so that unset differs from false/0. A "" ClusterName or KeyspaceName stands for null.
// Builder.columnFamilies/nodes/... (Set)   | WithColumnFamilies/WithNodes/...       | Copy, sort and deduplicate instead of Collections.unmodifiableSet. Null check dropped.
// Builder.build(UUID)                      | RepairUnitBuilder.Build(id)            | The six checkState messages, in Java's order, verbatim.
// Builder.equals                           | RepairUnitBuilder.Equal                | Sets compare as sets (order and duplicates ignored); pointer fields by presence, then value.
// Builder.hashCode                         | (none)                                 | Not ported: Equal covers its only use (getRepairUnit(Builder)).

// RepairUnit describes what a repair run repairs.
type RepairUnit struct {
	ID                        UUID
	ClusterName, KeyspaceName string
	ColumnFamilies            []string
	IncrementalRepair         bool
	SubrangeIncrementalRepair bool
	Nodes, Datacenters        []string
	BlacklistedTables         []string
	RepairThreadCount         int
	Timeout                   int
}

// RepairUnitBuilder builds a RepairUnit. The fields are exported because
// Java's builder fields are public and services read them.
type RepairUnitBuilder struct {
	ClusterName, KeyspaceName string
	ColumnFamilies            []string
	IncrementalRepair         *bool
	SubrangeIncrementalRepair *bool
	Nodes, Datacenters        []string
	BlacklistedTables         []string
	RepairThreadCount         *int
	Timeout                   *int
}

// NewRepairUnitBuilder returns a builder with empty sets and nothing else set.
func NewRepairUnitBuilder() RepairUnitBuilder {
	return RepairUnitBuilder{}
}

// With returns a builder seeded from u. The slices are copies.
func (u RepairUnit) With() RepairUnitBuilder {
	incremental, subrange := u.IncrementalRepair, u.SubrangeIncrementalRepair
	threads, timeout := u.RepairThreadCount, u.Timeout
	return RepairUnitBuilder{
		ClusterName:               u.ClusterName,
		KeyspaceName:              u.KeyspaceName,
		ColumnFamilies:            slices.Clone(u.ColumnFamilies),
		IncrementalRepair:         &incremental,
		SubrangeIncrementalRepair: &subrange,
		Nodes:                     slices.Clone(u.Nodes),
		Datacenters:               slices.Clone(u.Datacenters),
		BlacklistedTables:         slices.Clone(u.BlacklistedTables),
		RepairThreadCount:         &threads,
		Timeout:                   &timeout,
	}
}

// WithClusterName sets the cluster name.
func (b RepairUnitBuilder) WithClusterName(v string) RepairUnitBuilder {
	b.ClusterName = v
	return b
}

// WithKeyspaceName sets the keyspace name.
func (b RepairUnitBuilder) WithKeyspaceName(v string) RepairUnitBuilder {
	b.KeyspaceName = v
	return b
}

// WithColumnFamilies sets the column families (copied, sorted, deduplicated).
func (b RepairUnitBuilder) WithColumnFamilies(v []string) RepairUnitBuilder {
	b.ColumnFamilies = sortedUnique(v)
	return b
}

// WithIncrementalRepair sets the incremental repair flag.
func (b RepairUnitBuilder) WithIncrementalRepair(v bool) RepairUnitBuilder {
	b.IncrementalRepair = &v
	return b
}

// WithSubrangeIncrementalRepair sets the subrange incremental repair flag.
func (b RepairUnitBuilder) WithSubrangeIncrementalRepair(v bool) RepairUnitBuilder {
	b.SubrangeIncrementalRepair = &v
	return b
}

// WithNodes sets the nodes (copied, sorted, deduplicated).
func (b RepairUnitBuilder) WithNodes(v []string) RepairUnitBuilder {
	b.Nodes = sortedUnique(v)
	return b
}

// WithDatacenters sets the datacenters (copied, sorted, deduplicated).
func (b RepairUnitBuilder) WithDatacenters(v []string) RepairUnitBuilder {
	b.Datacenters = sortedUnique(v)
	return b
}

// WithBlacklistedTables sets the blacklisted tables (copied, sorted, deduplicated).
func (b RepairUnitBuilder) WithBlacklistedTables(v []string) RepairUnitBuilder {
	b.BlacklistedTables = sortedUnique(v)
	return b
}

// WithRepairThreadCount sets the repair thread count.
func (b RepairUnitBuilder) WithRepairThreadCount(v int) RepairUnitBuilder {
	b.RepairThreadCount = &v
	return b
}

// WithTimeout sets the timeout.
func (b RepairUnitBuilder) WithTimeout(v int) RepairUnitBuilder {
	b.Timeout = &v
	return b
}

// Build returns the RepairUnit with the given id, or an error naming the
// first required field that was never set.
func (b RepairUnitBuilder) Build(id UUID) (RepairUnit, error) {
	switch {
	case b.ClusterName == "":
		return RepairUnit{}, errors.New("clusterName(..) must be called before build(..)")
	case b.KeyspaceName == "":
		return RepairUnit{}, errors.New("keyspaceName(..) must be called before build(..)")
	case b.IncrementalRepair == nil:
		return RepairUnit{}, errors.New("incrementalRepair(..) must be called before build(..)")
	case b.SubrangeIncrementalRepair == nil:
		return RepairUnit{}, errors.New("subrangeIncrementalRepair(..) must be called before build(..)")
	case b.RepairThreadCount == nil:
		return RepairUnit{}, errors.New("repairThreadCount(..) must be called before build(..)")
	case b.Timeout == nil:
		return RepairUnit{}, errors.New("timeout(..) must be called before build(..)")
	}
	return RepairUnit{
		ID:                        id,
		ClusterName:               b.ClusterName,
		KeyspaceName:              b.KeyspaceName,
		ColumnFamilies:            sortedUnique(b.ColumnFamilies),
		IncrementalRepair:         *b.IncrementalRepair || *b.SubrangeIncrementalRepair,
		SubrangeIncrementalRepair: *b.SubrangeIncrementalRepair,
		Nodes:                     sortedUnique(b.Nodes),
		Datacenters:               sortedUnique(b.Datacenters),
		BlacklistedTables:         sortedUnique(b.BlacklistedTables),
		RepairThreadCount:         *b.RepairThreadCount,
		Timeout:                   *b.Timeout,
	}, nil
}

// Equal reports whether two builders hold the same content. Set fields compare
// as sets, so order and duplicates do not matter.
func (b RepairUnitBuilder) Equal(o RepairUnitBuilder) bool {
	return b.ClusterName == o.ClusterName &&
		b.KeyspaceName == o.KeyspaceName &&
		sameSet(b.ColumnFamilies, o.ColumnFamilies) &&
		samePtr(b.IncrementalRepair, o.IncrementalRepair) &&
		samePtr(b.SubrangeIncrementalRepair, o.SubrangeIncrementalRepair) &&
		sameSet(b.Nodes, o.Nodes) &&
		sameSet(b.Datacenters, o.Datacenters) &&
		sameSet(b.BlacklistedTables, o.BlacklistedTables) &&
		samePtr(b.RepairThreadCount, o.RepairThreadCount) &&
		samePtr(b.Timeout, o.Timeout)
}

func sameSet(a, b []string) bool {
	return slices.Equal(sortedUnique(a), sortedUnique(b))
}

func samePtr[T comparable](a, b *T) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
