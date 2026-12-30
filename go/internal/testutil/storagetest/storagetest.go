// Package storagetest holds the DAO tests that every storage backend passes. What a backend does
// its own way, as the Java DAO it ports does, is stated in its Behaviour.
package storagetest

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// Backend is one storage backend under test. A suite only relies on the rows it writes, so the
// backend may hold others.
type Backend struct {
	Clusters  storage.ClusterDAO
	Units     storage.RepairUnitDAO
	Runs      storage.RepairRunDAO
	Schedules storage.RepairScheduleDAO
	Segments  storage.RepairSegmentDAO
	// LockNodes locks nodes for a segment of a run.
	LockNodes func(t *testing.T, runID, segmentID core.UUID, nodes ...string)
	// ExpireCaches makes the next read see every write; nil when nothing is cached.
	ExpireCaches func()
	// Now is the clock that the DAOs read.
	Now       func() time.Time
	Behaviour Behaviour
}

// Behaviour is where the Java DAOs of the two backends differ.
type Behaviour struct {
	// NormalisesNames: a cluster is found and deleted by its name as the user wrote it, not only
	// by its symbolic name.
	NormalisesNames bool
	// MissingCluster and MissingUnit come before the name or id in the NotFoundError.
	MissingCluster, MissingUnit string
	// ReusesUnits: AddRepairUnit returns the matching unit instead of adding another.
	ReusesUnits bool
	// FindsByTarget: FindRepairUnit compares the cluster, keyspace, tables, nodes and datacenters.
	// Otherwise it compares every field.
	FindsByTarget bool
	// WritesMissingRuns: UpdateRepairRun adds a run that is not stored instead of returning false.
	WritesMissingRuns bool
	// KeepsState: UpdateRepairRunKeepingState leaves the state and the times as stored.
	KeepsState bool
	// DeletesBusyRuns: DeleteRepairRun deletes a run with RUNNING segments too.
	DeletesBusyRuns bool
	// ReturnsDeletedAsStored: DeleteRepairRun and DeleteRepairSchedule return what they deleted as
	// it was, not as DELETED.
	ReturnsDeletedAsStored bool
	// WritesMissingSchedules: UpdateRepairSchedule adds a schedule that is not stored instead of
	// returning false.
	WritesMissingSchedules bool
	// DropsRunHistory: the run history of a schedule is not stored.
	DropsRunHistory bool
	// DropsNewCoordinator: AddRepairSegments does not store the coordinator host.
	DropsNewCoordinator bool
	// UpdatesHostID: UpdateRepairSegment stores the host id too.
	UpdatesHostID bool
	// WritesMissingSegments: UpdateRepairSegment writes a segment that is not stored instead of
	// returning false.
	WritesMissingSegments bool
}

const partitioner = "org.apache.cassandra.dht.Murmur3Partitioner"

func cluster(t *testing.T, name string, seeds ...string) core.Cluster {
	t.Helper()
	c, err := core.NewClusterBuilder().WithName(name).WithPartitioner(partitioner).WithSeedHosts(seeds).
		WithState(core.ClusterStateActive).WithLastContact(time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)).Build()
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func addCluster(ctx context.Context, t *testing.T, b Backend, c core.Cluster) {
	t.Helper()
	if ok, err := b.Clusters.AddCluster(ctx, c); err != nil || !ok {
		t.Fatalf("AddCluster(%s) = %v, %v", c.Name, ok, err)
	}
}

func unit(clusterName string) core.RepairUnitBuilder {
	return core.NewRepairUnitBuilder().WithClusterName(clusterName).WithKeyspaceName("ks").
		WithColumnFamilies([]string{"t2", "t1"}).WithIncrementalRepair(false).WithSubrangeIncrementalRepair(false).
		WithNodes([]string{"n1", "n2"}).WithDatacenters([]string{"dc1"}).WithBlacklistedTables([]string{"bt"}).
		WithRepairThreadCount(2).WithTimeout(30)
}

func addUnit(ctx context.Context, t *testing.T, b Backend, u core.RepairUnitBuilder) core.RepairUnit {
	t.Helper()
	added, err := b.Units.AddRepairUnit(ctx, u)
	if err != nil {
		t.Fatalf("AddRepairUnit: %v", err)
	}
	return added
}

// wantMissing checks that err is a NotFoundError with text.
func wantMissing(t *testing.T, err error, text string) {
	t.Helper()
	if !errors.Is(err, storage.ErrNotFound) || err.Error() != text {
		t.Errorf("err = %v, want the NotFoundError %q", err, text)
	}
}

// wantSame checks that got, in any order, is want.
func wantSame[T any](t *testing.T, name string, id func(T) core.UUID, got []T, err error, want []T) {
	t.Helper()
	byID := func(list []T) map[core.UUID]T {
		m := map[core.UUID]T{}
		for _, v := range list {
			m[id(v)] = v
		}
		return m
	}
	if err != nil || len(got) != len(want) || !reflect.DeepEqual(byID(got), byID(want)) {
		t.Errorf("%s = %+v, %v; want %+v", name, got, err, want)
	}
}

// wantUnit checks what GetRepairUnit returns for want's id.
func wantUnit(ctx context.Context, t *testing.T, b Backend, want core.RepairUnit) {
	t.Helper()
	if got, err := b.Units.GetRepairUnit(ctx, want.ID); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("GetRepairUnit = %+v, %v; want %+v", got, err, want)
	}
}

// TestClusterDAO is the suite of storage.ClusterDAO.
func TestClusterDAO(t *testing.T, b Backend) {
	t.Run("add, update, get, list", func(t *testing.T) { clusterReadWrite(context.Background(), t, b) })
	t.Run("missing", func(t *testing.T) { clusterMissing(context.Background(), t, b) })
	t.Run("name as written", func(t *testing.T) { clusterNameAsWritten(context.Background(), t, b) })
	t.Run("delete", func(t *testing.T) { clusterDelete(context.Background(), t, b) })
}

// clusterReadWrite checks that clusters read back as last written, alone and in the list.
func clusterReadWrite(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	first, second := cluster(t, "suite_first", "10.0.0.2", "10.0.0.1"), cluster(t, "suite_second", "h")
	addCluster(ctx, t, b, first)
	addCluster(ctx, t, b, second)
	first.State, first.SeedHosts = core.ClusterStateUnreachable, []string{"10.0.0.1", "10.0.0.3"}
	first.LastContact = first.LastContact.AddDate(0, 0, 1)
	if ok, err := b.Clusters.UpdateCluster(ctx, first); err != nil || !ok {
		t.Fatalf("UpdateCluster = %v, %v", ok, err)
	}
	if b.ExpireCaches != nil {
		b.ExpireCaches()
	}
	all, err := b.Clusters.GetClusters(ctx)
	if err != nil {
		t.Fatal(err)
	}
	listed := map[string]core.Cluster{}
	for _, c := range all {
		listed[c.Name] = c
	}
	for _, want := range []core.Cluster{first, second} {
		if got, err := b.Clusters.GetCluster(ctx, want.Name); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("GetCluster = %+v, %v; want %+v", got, err, want)
		}
		if !reflect.DeepEqual(listed[want.Name], want) {
			t.Errorf("GetClusters has %+v, want %+v", listed[want.Name], want)
		}
	}
}

// clusterMissing checks the error for an unknown cluster.
func clusterMissing(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	_, err := b.Clusters.GetCluster(ctx, "suite_none")
	wantMissing(t, err, b.Behaviour.MissingCluster+"suite_none")
}

// clusterNameAsWritten looks a cluster up by the name its user wrote.
func clusterNameAsWritten(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	addCluster(ctx, t, b, cluster(t, "Suite Cluster!", "h"))
	if _, err := b.Clusters.GetCluster(ctx, "suitecluster"); err != nil {
		t.Errorf("symbolic name: %v", err)
	}
	_, getErr := b.Clusters.GetCluster(ctx, "Suite Cluster!")
	_, deleteErr := b.Clusters.DeleteCluster(ctx, "Suite Cluster!")
	if b.Behaviour.NormalisesNames {
		if getErr != nil || deleteErr != nil {
			t.Errorf("get: %v, delete: %v", getErr, deleteErr)
		}
		return
	}
	wantMissing(t, getErr, b.Behaviour.MissingCluster+"Suite Cluster!")
	wantMissing(t, deleteErr, b.Behaviour.MissingCluster+"Suite Cluster!")
}

// clusterDelete checks what DeleteCluster removes, with and without a cluster row.
func clusterDelete(ctx context.Context, t *testing.T, b Backend) {
	t.Helper()
	gone := cluster(t, "suite_gone", "h")
	addCluster(ctx, t, b, gone)
	addCluster(ctx, t, b, cluster(t, "suite_kept", "h"))
	kept := addUnit(ctx, t, b, unit("suite_kept"))
	units := []core.RepairUnit{addUnit(ctx, t, b, unit("suite_gone")), addUnit(ctx, t, b, unit("suite_gone").WithKeyspaceName("ks2")),
		addUnit(ctx, t, b, unit("suite_absent"))}
	if got, err := b.Clusters.DeleteCluster(ctx, "suite_gone"); err != nil || !reflect.DeepEqual(got, gone) {
		t.Errorf("DeleteCluster = %+v, %v; want %+v", got, err, gone)
	}
	// Without a cluster row its units still go, and the error comes last.
	_, err := b.Clusters.DeleteCluster(ctx, "suite_absent")
	wantMissing(t, err, b.Behaviour.MissingCluster+"suite_absent")
	_, err = b.Clusters.GetCluster(ctx, "suite_gone")
	wantMissing(t, err, b.Behaviour.MissingCluster+"suite_gone")
	for _, u := range units {
		_, err := b.Units.GetRepairUnit(ctx, u.ID)
		wantMissing(t, err, b.Behaviour.MissingUnit+u.ID.String())
	}
	wantUnit(ctx, t, b, kept)
	if _, err := b.Clusters.GetCluster(ctx, "suite_kept"); err != nil {
		t.Errorf("the other cluster: %v", err)
	}
}

// TestRepairUnitDAO is the suite of storage.RepairUnitDAO.
func TestRepairUnitDAO(t *testing.T, b Backend) {
	ctx := context.Background()
	t.Run("add, get, update", func(t *testing.T) {
		for _, builder := range []core.RepairUnitBuilder{
			unit("suite_u1"),
			unit("suite_u1").WithKeyspaceName("ks2").WithIncrementalRepair(true).WithSubrangeIncrementalRepair(true),
			core.NewRepairUnitBuilder().WithClusterName("suite_u1").WithKeyspaceName("empty").WithIncrementalRepair(false).
				WithSubrangeIncrementalRepair(false).WithRepairThreadCount(0).WithTimeout(0),
		} {
			added := addUnit(ctx, t, b, builder)
			want, err := builder.Build(added.ID)
			if err != nil {
				t.Fatal(err)
			}
			if added.ID.IsZero() || !reflect.DeepEqual(added, want) {
				t.Errorf("added %+v, want %+v", added, want)
			}
			wantUnit(ctx, t, b, want)
			want.Timeout = 99
			if err := b.Units.UpdateRepairUnit(ctx, want); err != nil {
				t.Fatal(err)
			}
			wantUnit(ctx, t, b, want)
		}
	})
	t.Run("missing", func(t *testing.T) {
		id := core.NewTimeUUID()
		_, err := b.Units.GetRepairUnit(ctx, id)
		wantMissing(t, err, b.Behaviour.MissingUnit+id.String())
	})
	t.Run("incomplete", func(t *testing.T) {
		if _, err := b.Units.AddRepairUnit(ctx, core.NewRepairUnitBuilder().WithClusterName("suite_u1").WithKeyspaceName("x")); err == nil {
			t.Error("added a unit without its flags")
		}
	})
	t.Run("add twice", func(t *testing.T) {
		a, again := addUnit(ctx, t, b, unit("suite_u2")), addUnit(ctx, t, b, unit("suite_u2"))
		if same := a.ID == again.ID; same != b.Behaviour.ReusesUnits {
			t.Errorf("same unit = %v, want %v", same, b.Behaviour.ReusesUnits)
		}
	})
	t.Run("find", func(t *testing.T) {
		stored, byTarget := addUnit(ctx, t, b, unit("suite_u3")), b.Behaviour.FindsByTarget
		duplicates := unit("suite_u3")
		duplicates.Nodes = []string{"n2", "n1", "n1"} // past the builder's own deduplication
		for _, c := range []struct {
			name    string
			builder core.RepairUnitBuilder
			match   bool
		}{
			{"same", unit("suite_u3"), true},
			{"sets reordered", unit("suite_u3").WithColumnFamilies([]string{"t1", "t2"}).WithNodes([]string{"n2", "n1"}), true},
			{"sets with duplicates", duplicates, true},
			{"other tables", unit("suite_u3").WithColumnFamilies([]string{"t1"}), false},
			{"other nodes", unit("suite_u3").WithNodes([]string{"n1"}), false},
			{"other datacenters", unit("suite_u3").WithDatacenters([]string{"dc2"}), false},
			{"other keyspace", unit("suite_u3").WithKeyspaceName("ks2"), false},
			{"other cluster", unit("suite_none"), false},
			{"other blacklisted tables", unit("suite_u3").WithBlacklistedTables([]string{"x"}), byTarget},
			{"other thread count", unit("suite_u3").WithRepairThreadCount(7), byTarget},
			{"other timeout", unit("suite_u3").WithTimeout(99), byTarget},
			{"other incremental flag", unit("suite_u3").WithIncrementalRepair(true), byTarget},
			{"other subrange flag", unit("suite_u3").WithSubrangeIncrementalRepair(true), byTarget},
		} {
			got, ok, err := b.Units.FindRepairUnit(ctx, c.builder)
			if err != nil || ok != c.match || ok && !reflect.DeepEqual(got, stored) {
				t.Errorf("%s: %+v, %v, %v; want found=%v", c.name, got, ok, err, c.match)
			}
		}
	})
}
