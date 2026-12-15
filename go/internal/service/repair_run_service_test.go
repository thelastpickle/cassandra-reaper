package service

// Ports RepairRunServiceTest (21 cases). Java mocks storage and the ClusterFacade; these tests
// use newTestContext's in-memory SQLite store and the FakeClusterFacade as a plain mock
// (Real = nil, as newUnitServiceTest sets it up), whose Fn fields return what Java's mocks return.

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// runServiceCluster is the tests' Cluster.builder(): test_<random>, three seeds, murmur3.
func runServiceCluster(t *testing.T) core.Cluster {
	t.Helper()
	c, err := core.NewClusterBuilder().WithName("test_abcdefghijkl").
		WithSeedHosts([]string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}).
		WithState(core.ClusterStateActive).WithPartitioner("Murmur3Partitioner").Build()
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// newRunServiceTest returns a context whose facade is a plain mock, and the service on it.
func newRunServiceTest(t *testing.T) (*AppContext, *enginetest.FakeClusterFacade, *RepairRunService) {
	t.Helper()
	ctx, f := newUnitServiceTest(t)
	return ctx, f, NewRepairRunService(ctx, ctx.Storage.RepairRunDao())
}

func rte(entries ...management.RangeEndpoints) management.RangeToEndpoints { return entries }

func re(start, end string, endpoints ...string) management.RangeEndpoints {
	return management.RangeEndpoints{Range: []string{start, end}, Endpoints: endpoints}
}

func rr(t *testing.T, start, end string) core.RingRange {
	t.Helper()
	r, err := core.ParseRingRange(start, end)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func seg(t *testing.T, start, end string) core.Segment {
	t.Helper()
	s, err := core.NewSegmentBuilder().WithTokenRange(rr(t, start, end)).Build()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func assertIllegalArgumentMsg(t *testing.T, err error, want string) {
	t.Helper()
	if iae := assertIllegalArgument(t, err); iae.Message != want {
		t.Fatalf("message = %q, want %q", iae.Message, want)
	}
}

func assertReaperErrorAny(t *testing.T, err error) *core.ReaperError {
	t.Helper()
	var re *core.ReaperError
	if !errors.As(err, &re) {
		t.Fatalf("err = %v (%T), want *core.ReaperError", err, err)
	}
	return re
}

func fourRanges() management.RangeToEndpoints {
	return rte(
		re("1", "2", "node1", "node2", "node3"),
		re("2", "4", "node1", "node2", "node3"),
		re("4", "6", "node1"),
		re("6", "8", "node1", "node2"),
	)
}

func TestRepairRunService_buildEndpointToRangeMapTest(t *testing.T) {
	m, err := buildEndpointToRangeMap(fourRanges())
	if err != nil {
		t.Fatal(err)
	}
	if len(m) != 3 {
		t.Fatalf("entries = %d, want 3", len(m))
	}
	for node, want := range map[string]int{"node1": 4, "node2": 3, "node3": 2} {
		if len(m[node]) != want {
			t.Errorf("%s: %d ranges, want %d", node, len(m[node]), want)
		}
	}
}

func TestRepairRunService_filterSegmentsByNodesTest(t *testing.T) {
	endpointToRange, err := buildEndpointToRangeMap(fourRanges())
	if err != nil {
		t.Fatal(err)
	}
	segments := []core.Segment{
		seg(t, "1", "2"), seg(t, "2", "3"), seg(t, "3", "4"),
		seg(t, "4", "5"), seg(t, "5", "6"), seg(t, "6", "8"),
	}
	for _, tc := range []struct {
		nodes []string
		want  int
	}{
		{[]string{"node3", "node2"}, 4},
		{[]string{"node1"}, 6},
		{[]string{"node3"}, 3},
		{nil, 6},
	} {
		unit := core.RepairUnit{Nodes: tc.nodes}
		if got := filterSegmentsByNodes(segments, unit, endpointToRange); len(got) != tc.want {
			t.Errorf("nodes %v: %d segments, want %d", tc.nodes, len(got), tc.want)
		}
	}
}

// threeNodeEndpointToRange is the tests' endpointToRange: three nodes with no ranges.
func threeNodeEndpointToRange() map[string][]core.RingRange {
	return map[string][]core.RingRange{"node1": {}, "node2": {}, "node3": {}}
}

func assertGlobalSegmentCount(t *testing.T, perNode, want int) {
	t.Helper()
	got, err := computeGlobalSegmentCount(perNode, threeNodeEndpointToRange())
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("computeGlobalSegmentCount(%d) = %d, want %d", perNode, got, want)
	}
}

// The four computeGlobalSegmentCount tests build a rangeToEndpoint map that the method never
// reads (Java passes only endpointToRange); the Go ports leave it out.

func TestRepairRunService_computeGlobalSegmentCountSubdivisionOkTest(t *testing.T) {
	assertGlobalSegmentCount(t, 10, 30)
}

func TestRepairRunService_computeGlobalSegmentCountSubdivisionNotOkTest(t *testing.T) {
	assertGlobalSegmentCount(t, 10, 30)
}

func TestRepairRunService_computeGlobalSegmentCountSingleTokenPerNodeTest(t *testing.T) {
	assertGlobalSegmentCount(t, 0, 192)
}

func TestRepairRunService_computeGlobalSegmentCount256TokenPerNodeTest(t *testing.T) {
	assertGlobalSegmentCount(t, 0, 192)
}

func TestComputeGlobalSegmentCount_noEndpointsGoExtra(t *testing.T) {
	_, err := computeGlobalSegmentCount(10, map[string][]core.RingRange{})
	assertIllegalArgumentMsg(t, err, "")
}

func TestRepairRunService_buildReplicasToRangeMapTest(t *testing.T) {
	m := append(fourRanges(),
		re("9", "10", "node1", "node2"),
		re("11", "12", "node2", "node3", "node1"),
	)
	got, err := buildReplicasToRangeMap(m)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("entries = %d, want 3", len(got))
	}
	sizes := map[string]int{}
	for _, g := range got {
		sizes[javaList(g.Replicas)] = len(g.Ranges)
	}
	for k, want := range map[string]int{"[node1, node2, node3]": 3, "[node1]": 1, "[node1, node2]": 2} {
		if sizes[k] != want {
			t.Errorf("%s: %d ranges, want %d", k, sizes[k], want)
		}
	}
}

func TestRepairRunService_getTableNamesBasedOnParamFailTest(t *testing.T) {
	_, f, s := newRunServiceTest(t)
	f.GetTablesForKeyspaceFn = func(context.Context, core.Cluster, string) ([]core.Table, error) {
		return nil, nil
	}
	_, err := s.GetTableNamesBasedOnParam(context.Background(), runServiceCluster(t), "keyspace", "")
	assertIllegalArgumentMsg(t, err, "no column families found for keyspace")
}

func TestRepairRunService_getTableNamesBasedOnParamNoMatchTest(t *testing.T) {
	_, f, s := newRunServiceTest(t)
	f.GetTablesForKeyspaceFn = func(context.Context, core.Cluster, string) ([]core.Table, error) {
		return tables("", "table1"), nil
	}
	_, err := s.GetTableNamesBasedOnParam(context.Background(), runServiceCluster(t), "keyspace", "table2")
	assertIllegalArgumentMsg(t, err, `keyspace doesn't contain a table named "table2"`)
}

func TestGetTableNamesBasedOnParam_matchGoExtra(t *testing.T) {
	_, f, s := newRunServiceTest(t)
	f.GetTablesForKeyspaceFn = func(context.Context, core.Cluster, string) ([]core.Table, error) {
		return tables("", "t1", "t2", "t3"), nil
	}
	got, err := s.GetTableNamesBasedOnParam(context.Background(), runServiceCluster(t), "ks", "t3, t1,t3")
	assertTables(t, got, err, "t1", "t3")
	got, err = s.GetTableNamesBasedOnParam(context.Background(), runServiceCluster(t), "ks", "")
	assertTables(t, got, err)
}

func TestRepairRunService_getNodesToRepairBasedOnParamEmptyFailTest(t *testing.T) {
	_, f, s := newRunServiceTest(t)
	f.GetEndpointToHostIDFn = func(context.Context, core.Cluster) (map[string]string, error) {
		return map[string]string{}, nil
	}
	_, err := s.GetNodesToRepairBasedOnParam(context.Background(), runServiceCluster(t), "")
	assertIllegalArgumentMsg(t, err, "no nodes found in cluster")
}

func TestRepairRunService_getNodesToRepairBasedOnParamNoMatchFailTest(t *testing.T) {
	_, f, s := newRunServiceTest(t)
	f.GetEndpointToHostIDFn = func(context.Context, core.Cluster) (map[string]string, error) {
		return map[string]string{"127.0.0.4": "whatever"}, nil
	}
	_, err := s.GetNodesToRepairBasedOnParam(context.Background(), runServiceCluster(t), "127.0.0.1")
	assertIllegalArgumentMsg(t, err, `cluster "test_abcdefghijkl" doesn't contain a node named "127.0.0.1"`)
}

// Java checks the names in HashSet order, so with two unknown names the one reported is the
// first in that order ("a" hashes to bin 1, "b" to bin 2), not the first in the parameter.
func TestGetNodesToRepairBasedOnParam_javaOrderGoExtra(t *testing.T) {
	_, f, s := newRunServiceTest(t)
	f.GetEndpointToHostIDFn = func(context.Context, core.Cluster) (map[string]string, error) {
		return map[string]string{"127.0.0.4": "whatever"}, nil
	}
	_, err := s.GetNodesToRepairBasedOnParam(context.Background(), runServiceCluster(t), "b,a")
	assertIllegalArgumentMsg(t, err, `cluster "test_abcdefghijkl" doesn't contain a node named "a"`)

	got, err := s.GetNodesToRepairBasedOnParam(context.Background(), runServiceCluster(t), "[127.0.0.4]")
	assertTables(t, got, err, "127.0.0.4")
}

func TestRepairRunService_getDatacentersToRepairBasedOnParamTest(t *testing.T) {
	if got := GetDatacentersToRepairBasedOnParam("dc1,dc2"); len(got) != 2 {
		t.Fatalf("Datacenters were not parsed correctly: %v", got)
	}
	if got := GetDatacentersToRepairBasedOnParam(""); len(got) != 0 {
		t.Fatalf("empty param: %v", got)
	}
}

// Review Focus 5.
func TestSplitCommaListGoExtra(t *testing.T) {
	for in, want := range map[string][]string{
		`[ks1, 'ks2' ,(ks3)]`: {"ks1", "ks2", "ks3"},
		`"a",,b, ,`:           {"a", "b"},
		``:                    nil,
		`b,a,b`:               {"b", "a", "b"},
		` x y `:               {"x y"},
	} {
		if got := splitCommaList(in); !slices.Equal(got, want) {
			t.Errorf("splitCommaList(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestSortByRunStateGoExtra(t *testing.T) {
	ids := make([]core.UUID, 4)
	for i := range ids {
		ids[i] = core.NewTimeUUID()
	}
	runs := []core.RepairRun{
		{ID: ids[3], RunState: core.RunStateDone},
		{ID: ids[1], RunState: core.RunStateRunning},
		{ID: ids[0], RunState: core.RunStateAborted},
		{ID: ids[2], RunState: core.RunStateNotStarted},
	}
	SortByRunState(runs)
	for i, r := range runs {
		if r.RunState.IsTerminated() != (i >= 2) {
			t.Fatalf("position %d is %v: non-terminated runs must come first", i, r.RunState)
		}
	}
	if runs[0].ID.Compare(runs[1].ID) > 0 || runs[2].ID.Compare(runs[3].ID) > 0 {
		t.Fatalf("ties not ordered by ID: %v", runs)
	}
}
