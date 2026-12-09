package core

import (
	"reflect"
	"testing"
	"time"
)

func clusterDay(n time.Time) time.Time {
	n = n.UTC()
	return time.Date(n.Year(), n.Month(), n.Day(), 0, 0, 0, 0, time.UTC)
}

func clusterToday() time.Time { return clusterDay(time.Now()) }

func mustBuildCluster(t *testing.T, b ClusterBuilder) Cluster {
	t.Helper()
	c, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return c
}

func TestCluster_testGetSymbolicName(t *testing.T) {
	if got := ToSymbolicName("Example2 Cluster"); got != "example2cluster" {
		t.Errorf("got %q", got)
	}
	if got := ToSymbolicName("Example2_Cluster"); got != "example2_cluster" {
		t.Errorf("got %q", got)
	}
}

func checkCluster(t *testing.T, c Cluster, seeds []string, partitioner string, state ClusterState, last time.Time) {
	t.Helper()
	if c.Name != "test" {
		t.Errorf("name %q", c.Name)
	}
	if !reflect.DeepEqual(c.SeedHosts, seeds) {
		t.Errorf("seeds %v, want %v", c.SeedHosts, seeds)
	}
	if c.Partitioner != partitioner {
		t.Errorf("partitioner %q, want %q", c.Partitioner, partitioner)
	}
	if c.State != state {
		t.Errorf("state %v, want %v", c.State, state)
	}
	if !c.LastContact.Equal(last) {
		t.Errorf("lastContact %v, want %v", c.LastContact, last)
	}
}

func TestCluster_testCreate_0(t *testing.T) {
	c := mustBuildCluster(t, NewClusterBuilder().WithName("test").WithSeedHosts([]string{"127.0.0.1"}))
	checkCluster(t, c, []string{"127.0.0.1"}, "", ClusterStateUnknown, time.Time{})
	if !c.LastContact.IsZero() {
		t.Error("lastContact should be zero")
	}
}

func TestCluster_testCreate_1(t *testing.T) {
	c := mustBuildCluster(t, NewClusterBuilder().WithName("test").WithSeedHosts([]string{"127.0.0.1", "127.0.0.2"}))
	checkCluster(t, c, []string{"127.0.0.1", "127.0.0.2"}, "", ClusterStateUnknown, time.Time{})
}

func TestCluster_testCreate_2(t *testing.T) {
	c := mustBuildCluster(t, NewClusterBuilder().WithName("test").
		WithSeedHosts([]string{"127.0.0.1", "127.0.0.2"}).WithPartitioner("murmur3"))
	checkCluster(t, c, []string{"127.0.0.1", "127.0.0.2"}, "murmur3", ClusterStateUnknown, time.Time{})
}

func TestCluster_testCreate_3(t *testing.T) {
	c := mustBuildCluster(t, NewClusterBuilder().WithName("test").
		WithSeedHosts([]string{"127.0.0.1", "127.0.0.2"}).WithPartitioner("murmur3"))
	checkCluster(t, c, []string{"127.0.0.1", "127.0.0.2"}, "murmur3", ClusterStateUnknown, time.Time{})
}

func TestCluster_testCreate_4(t *testing.T) {
	c := mustBuildCluster(t, NewClusterBuilder().WithName("test").
		WithSeedHosts([]string{"127.0.0.1", "127.0.0.2"}).WithPartitioner("murmur3").
		WithState(ClusterStateActive))
	checkCluster(t, c, []string{"127.0.0.1", "127.0.0.2"}, "murmur3", ClusterStateActive, time.Time{})
}

func TestCluster_testCreate_5(t *testing.T) {
	now := time.Now().UTC() // time of day must be dropped
	c := mustBuildCluster(t, NewClusterBuilder().WithName("test").
		WithSeedHosts([]string{"127.0.0.1", "127.0.0.2"}).WithPartitioner("murmur3").
		WithState(ClusterStateActive).WithLastContact(now))
	checkCluster(t, c, []string{"127.0.0.1", "127.0.0.2"}, "murmur3", ClusterStateActive, clusterDay(now))
}

func TestCluster_testCreate_6(t *testing.T) {
	yesterday := clusterToday().AddDate(0, 0, -1)
	c := mustBuildCluster(t, NewClusterBuilder().WithName("test").
		WithSeedHosts([]string{"127.0.0.1", "127.0.0.2"}).WithPartitioner("murmur3").
		WithState(ClusterStateUnreachable).WithLastContact(yesterday))
	checkCluster(t, c, []string{"127.0.0.1", "127.0.0.2"}, "murmur3", ClusterStateUnreachable, yesterday)
}

func TestCluster_testCreate_fail_0(t *testing.T) {
	_, err := NewClusterBuilder().
		WithSeedHosts([]string{"127.0.0.1", "127.0.0.2"}).WithPartitioner("murmur3").
		WithState(ClusterStateUnreachable).WithLastContact(clusterToday().AddDate(0, 0, -1)).Build()
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestCluster_testCreate_fail_1(t *testing.T) {
	_, err := NewClusterBuilder().WithName("test").WithPartitioner("murmur3").
		WithState(ClusterStateUnreachable).WithLastContact(clusterToday().AddDate(0, 0, -1)).Build()
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestCluster_testCreate_fail_2(t *testing.T) {
	_, err := NewClusterBuilder().WithName("test").WithSeedHosts([]string{}).WithPartitioner("murmur3").
		WithState(ClusterStateUnreachable).WithLastContact(clusterToday().AddDate(0, 0, -1)).Build()
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestCluster_WithNameTwiceFails(t *testing.T) {
	_, err := NewClusterBuilder().WithName("a").WithName("b").WithSeedHosts([]string{"h"}).Build()
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestCluster_WithAfterWithNameFails(t *testing.T) {
	c := mustBuildCluster(t, NewClusterBuilder().WithName("a").WithPartitioner("p").WithSeedHosts([]string{"h"}))
	if _, err := c.With().WithName("b").Build(); err == nil {
		t.Fatal("expected error: With() seeds the name")
	}
	if _, err := c.With().WithPartitioner("q").Build(); err == nil {
		t.Fatal("expected error: With() seeds the partitioner")
	}
	c2, err := c.With().WithState(ClusterStateActive).Build()
	if err != nil || c2.Name != "a" || c2.Partitioner != "p" || c2.State != ClusterStateActive {
		t.Fatalf("got %+v, %v", c2, err)
	}
}

func TestCluster_NameIsSymbolic(t *testing.T) {
	c := mustBuildCluster(t, NewClusterBuilder().WithName("Example2 Cluster").WithSeedHosts([]string{"h"}))
	if c.Name != "example2cluster" {
		t.Errorf("got %q", c.Name)
	}
}

func TestCluster_SeedHostsSortedAndCopied(t *testing.T) {
	in := []string{"b", "a", "b"}
	c := mustBuildCluster(t, NewClusterBuilder().WithName("n").WithSeedHosts(in))
	in[0] = "z"
	if !reflect.DeepEqual(c.SeedHosts, []string{"a", "b"}) {
		t.Errorf("got %v", c.SeedHosts)
	}
}

func TestCluster_Compare(t *testing.T) {
	seeds := []string{"h"}
	activeB := mustBuildCluster(t, NewClusterBuilder().WithName("b").WithSeedHosts(seeds).WithState(ClusterStateActive))
	unreachA := mustBuildCluster(t, NewClusterBuilder().WithName("a").WithSeedHosts(seeds).WithState(ClusterStateUnreachable))
	if activeB.Compare(unreachA) >= 0 || unreachA.Compare(activeB) <= 0 {
		t.Error("ACTIVE b should sort before UNREACHABLE a")
	}
	a := mustBuildCluster(t, NewClusterBuilder().WithName("a").WithSeedHosts(seeds))
	b := mustBuildCluster(t, NewClusterBuilder().WithName("b").WithSeedHosts(seeds))
	if a.Compare(b) >= 0 || b.Compare(a) <= 0 || a.Compare(a) != 0 {
		t.Error("same state should order by name")
	}
}
