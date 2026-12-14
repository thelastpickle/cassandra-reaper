package enginetest

import (
	"context"
	"math/big"
	"runtime"
	"slices"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

func newStore(t *testing.T) *storage.Storage {
	t.Helper()
	s, err := storage.NewStorage("", storage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestAddCluster_roundTrips(t *testing.T) {
	s := newStore(t)
	c := AddCluster(t, s, "test_cluster", "127.0.0.1", "127.0.0.2")
	got, err := s.ClusterDao().GetCluster(context.Background(), "test_cluster")
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != c.Name || !slices.Equal(got.SeedHosts, []string{"127.0.0.1", "127.0.0.2"}) || got.State != core.ClusterStateActive {
		t.Fatalf("stored %+v, returned %+v", got, c)
	}
}

func TestAddCluster_defaultSeed(t *testing.T) {
	c := AddCluster(t, newStore(t), "c1")
	if !slices.Equal(c.SeedHosts, []string{"127.0.0.1"}) {
		t.Fatalf("SeedHosts = %v", c.SeedHosts)
	}
}

func TestAddRepairUnit_defaultsAndOptions(t *testing.T) {
	s := newStore(t)
	c := AddCluster(t, s, "c1")
	u := AddRepairUnit(t, s, c, "ks")
	if u.ClusterName != "c1" || u.KeyspaceName != "ks" || !slices.Equal(u.ColumnFamilies, []string{"table1"}) ||
		u.IncrementalRepair || u.SubrangeIncrementalRepair || u.RepairThreadCount != 1 || u.Timeout != 30 {
		t.Fatalf("default unit = %+v", u)
	}
	u2 := AddRepairUnit(t, s, c, "ks2",
		UnitTables("a", "b"), UnitIncremental(true), UnitSubrangeIncremental(true),
		UnitNodes("n1"), UnitDatacenters("dc1"), UnitBlacklistedTables("c"),
		UnitRepairThreadCount(4), UnitTimeout(60))
	got, err := s.RepairUnitDao().GetRepairUnit(context.Background(), u2.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got.ColumnFamilies, []string{"a", "b"}) || !got.IncrementalRepair || !got.SubrangeIncrementalRepair ||
		!slices.Equal(got.Nodes, []string{"n1"}) || !slices.Equal(got.Datacenters, []string{"dc1"}) ||
		!slices.Equal(got.BlacklistedTables, []string{"c"}) || got.RepairThreadCount != 4 || got.Timeout != 60 {
		t.Fatalf("stored unit = %+v", got)
	}
}

func TestAddRunWithSegments_tokens(t *testing.T) {
	s := newStore(t)
	u := AddRepairUnit(t, s, AddCluster(t, s, "c1"), "ks")
	run, segs := AddRunWithSegments(t, s, u, 2, big.NewInt(0), big.NewInt(100), big.NewInt(200))
	if run.SegmentCount != 2 || run.RunState != core.RunStateNotStarted || run.RepairUnitID != u.ID {
		t.Fatalf("run = %+v", run)
	}
	stored, err := s.RepairSegmentDao().GetRepairSegmentsForRun(context.Background(), run.ID)
	if err != nil || len(stored) != 2 || len(segs) != 2 {
		t.Fatalf("stored %d segments (%v), returned %d", len(stored), err, len(segs))
	}
	want := [][2]int64{{0, 100}, {100, 200}}
	for i, sg := range segs {
		r := sg.TokenRange.BaseRange
		if r.Start.Int64() != want[i][0] || r.End.Int64() != want[i][1] || sg.State != core.SegmentStateNotStarted || sg.RunID != run.ID {
			t.Errorf("segment %d = %+v", i, sg)
		}
	}
}

func TestAddRunWithSegments_equalRangesWithoutTokens(t *testing.T) {
	s := newStore(t)
	u := AddRepairUnit(t, s, AddCluster(t, s, "c1"), "ks")
	_, segs := AddRunWithSegments(t, s, u, 3)
	want := [][2]int64{{0, 100}, {100, 200}, {200, 300}}
	if len(segs) != 3 {
		t.Fatalf("got %d segments", len(segs))
	}
	for i, sg := range segs {
		r := sg.TokenRange.BaseRange
		if r.Start.Int64() != want[i][0] || r.End.Int64() != want[i][1] {
			t.Errorf("segment %d = (%v, %v]", i, r.Start, r.End)
		}
	}
}

// fatalTB records Fatalf and stops the calling goroutine, like testing.T.
type fatalTB struct {
	testing.TB
	failed bool
}

func (f *fatalTB) Helper() {}
func (f *fatalTB) Fatalf(string, ...any) {
	f.failed = true
	runtime.Goexit()
}
func (f *fatalTB) Fatal(...any) {
	f.failed = true
	runtime.Goexit()
}

// runFatal runs fn on its own goroutine with a fatalTB and reports whether it failed.
func runFatal(fn func(tb testing.TB)) bool {
	tb := &fatalTB{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn(tb)
	}()
	<-done
	return tb.failed
}

func TestFixtures_failOnErrors(t *testing.T) {
	s := newStore(t)
	u := AddRepairUnit(t, s, AddCluster(t, s, "c1"), "ks")
	if !runFatal(func(tb testing.TB) { AddRunWithSegments(tb, s, u, 2, big.NewInt(0)) }) {
		t.Error("AddRunWithSegments with too few tokens did not fail")
	}
	if !runFatal(func(tb testing.TB) { AddRepairUnit(tb, s, core.Cluster{}, "ks") }) {
		t.Error("AddRepairUnit without a cluster name did not fail")
	}
	_ = s.Close()
	if !runFatal(func(tb testing.TB) { AddCluster(tb, s, "c2") }) {
		t.Error("AddCluster on a closed store did not fail")
	}
	if !runFatal(func(tb testing.TB) { AddRunWithSegments(tb, s, u, 1) }) {
		t.Error("AddRunWithSegments on a closed store did not fail")
	}
}
