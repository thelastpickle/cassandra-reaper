package core

import (
	"errors"
	"slices"
	"strings"
	"time"
)

// Java field / member                  | Go field / member                 | Notes
// Cluster.name                         | Cluster.Name                      | Stored as ToSymbolicName(name), as in the Java constructor.
// Cluster.partitioner (Optional)       | Cluster.Partitioner               | "" stands for Optional.empty().
// Cluster.seedHosts (Set<String>)      | Cluster.SeedHosts                 | Sorted, deduplicated []string, copied on the way in.
// Cluster.state                        | Cluster.State                     | ClusterState; builder default UNKNOWN.
// Cluster.lastContact (LocalDate)      | Cluster.LastContact               | time.Time at 00:00 UTC of the date; zero stands for LocalDate.MIN.
// Cluster.properties / jmxPort         | (dropped)                         | JMX is not ported; the API JSON exposes no jmx_port. RGO-08 keeps the jmx_* columns unchanged.
// Cluster.getJmxCredentials()          | (dropped)                         | JMX is not ported (JmxCredentials, ClusterProperties).
// Cluster.DEFAULT_JMX_PORT             | (dropped)                         | JMX is not ported.
// Cluster.State                        | ClusterState                      | See enums.go.
// Cluster.toSymbolicName(String)       | ToSymbolicName                    | Lower-case, then drop every rune outside [a-z0-9_\-.]. Null check dropped (Go strings are never nil).
// Cluster.builder()                    | NewClusterBuilder()               | State UNKNOWN, LastContact zero.
// Cluster.with()                       | Cluster.With()                    | Seeds name, seed hosts, state, last contact and, when set, partitioner. Name and partitioner are call-once, so WithName/WithPartitioner afterwards record an error, as in Java.
// Builder.withName                     | ClusterBuilder.WithName           | checkState(null == name): error if already set.
// Builder.withPartitioner              | ClusterBuilder.WithPartitioner    | checkState(null == partitioner): error if already set.
// Builder.withSeedHosts                | ClusterBuilder.WithSeedHosts      | checkArgument(!isEmpty): error if empty.
// Builder.withState                    | ClusterBuilder.WithState          | Null check dropped.
// Builder.withLastContact              | ClusterBuilder.WithLastContact    | Truncated to the UTC date. A zero time stays zero.
// Builder.withJmxPort/withJmxCredentials | (dropped)                       | JMX is not ported.
// Builder.build()                      | ClusterBuilder.Build()            | Errors (Java NPE) when name or seed hosts were never set.
// Cluster.compareTo                    | Cluster.Compare                   | State ordinal, then name. Names compare bytewise; Java compares UTF-16 units, identical for the ASCII symbolic names.
// Cluster.equals/hashCode (by name)    | (none)                            | Compare by Name where needed.

// Cluster is a Cassandra cluster known to Reaper.
type Cluster struct {
	Name        string
	Partitioner string
	SeedHosts   []string
	State       ClusterState
	LastContact time.Time
}

// ToSymbolicName lower-cases name and removes every rune outside [a-z0-9_\-.].
func ToSymbolicName(name string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '_', r == '-', r == '.':
			return r
		}
		return -1
	}, strings.ToLower(name))
}

// Compare orders by state ordinal, then by name.
func (c Cluster) Compare(o Cluster) int {
	if c.State != o.State {
		if c.State < o.State {
			return -1
		}
		return 1
	}
	return strings.Compare(c.Name, o.Name)
}

// ClusterBuilder builds a Cluster.
type ClusterBuilder struct {
	name        string
	nameSet     bool
	partitioner string
	partSet     bool
	seedHosts   []string
	state       ClusterState
	lastContact time.Time
	err         error
}

// NewClusterBuilder returns a builder with state UNKNOWN and no last contact.
func NewClusterBuilder() ClusterBuilder {
	return ClusterBuilder{state: ClusterStateUnknown}
}

// With returns a builder seeded from c.
func (c Cluster) With() ClusterBuilder {
	b := NewClusterBuilder().WithName(c.Name).
		WithSeedHosts(c.SeedHosts).
		WithState(c.State).
		WithLastContact(c.LastContact)
	if c.Partitioner != "" {
		b = b.WithPartitioner(c.Partitioner)
	}
	return b
}

func (b ClusterBuilder) fail(msg string) ClusterBuilder {
	if b.err == nil {
		b.err = errors.New(msg)
	}
	return b
}

// WithName sets the cluster name; it may only be called once.
func (b ClusterBuilder) WithName(name string) ClusterBuilder {
	if b.nameSet {
		return b.fail("name can only be set once")
	}
	b.name, b.nameSet = name, true
	return b
}

// WithPartitioner sets the partitioner class name; it may only be called once.
func (b ClusterBuilder) WithPartitioner(partitioner string) ClusterBuilder {
	if b.partSet {
		return b.fail("partitioner can only be set once")
	}
	b.partitioner, b.partSet = partitioner, true
	return b
}

// WithSeedHosts sets the seed hosts, which must not be empty. The slice is copied.
func (b ClusterBuilder) WithSeedHosts(seedHosts []string) ClusterBuilder {
	if len(seedHosts) == 0 {
		return b.fail("seed hosts must not be empty")
	}
	b.seedHosts = sortedUnique(seedHosts)
	return b
}

// WithState sets the cluster state.
func (b ClusterBuilder) WithState(state ClusterState) ClusterBuilder {
	b.state = state
	return b
}

// WithLastContact sets the last contact, truncated to its UTC date. A zero time stays zero.
func (b ClusterBuilder) WithLastContact(t time.Time) ClusterBuilder {
	if t.IsZero() {
		b.lastContact = time.Time{}
		return b
	}
	u := t.UTC()
	b.lastContact = time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)
	return b
}

// Build returns the Cluster, or the first recorded error.
func (b ClusterBuilder) Build() (Cluster, error) {
	if b.err != nil {
		return Cluster{}, b.err
	}
	if !b.nameSet {
		return Cluster{}, errors.New("name must be set")
	}
	if b.seedHosts == nil {
		return Cluster{}, errors.New("seed hosts must be set")
	}
	return Cluster{
		Name:        ToSymbolicName(b.name),
		Partitioner: b.partitioner,
		SeedHosts:   slices.Clone(b.seedHosts),
		State:       b.state,
		LastContact: b.lastContact,
	}, nil
}

// sortedUnique returns a sorted, deduplicated copy of in.
func sortedUnique(in []string) []string {
	out := slices.Clone(in)
	slices.Sort(out)
	return slices.Compact(out)
}
