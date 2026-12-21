package service

// Ports RepairRunServiceTest (21 cases). Java mocks storage and the ClusterFacade; these tests
// use newTestContext's in-memory SQLite store and the FakeClusterFacade as a plain mock
// (Real = nil, as newUnitServiceTest sets it up), whose Fn fields return what Java's mocks return.

import (
	"context"
	"errors"
	"math/big"
	"slices"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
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

var threeNodes = []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}

// stubRing is the generateSegments tests' facade setup: tokens 0/100/200, version 3.11.6, the
// given range map, a proxy answering dc1 for every node, and tokenRangeToEndpoint = NODES.
func stubRing(f *enginetest.FakeClusterFacade, rangeToEndpoint management.RangeToEndpoints, rangeErr error) *enginetest.FakeProxy {
	proxy := enginetest.NewFakeProxy("127.0.0.1")
	proxy.GetDatacenterFn = func(context.Context, string) (string, error) { return "dc1", nil }
	f.ConnectFn = func(context.Context, core.Cluster) (management.CassandraManagementProxy, error) { return proxy, nil }
	f.NodeIsDirectlyAccessibleFn = func(string, string) bool { return true }
	f.TokenRangeToEndpointFn = func(context.Context, core.Cluster, string, core.Segment) []string {
		return slices.Clone(threeNodes)
	}
	f.GetRangeToEndpointMapFn = func(context.Context, core.Cluster, string) (management.RangeToEndpoints, error) {
		return rangeToEndpoint, rangeErr
	}
	f.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) { return "3.11.6", nil }
	f.GetTokensFn = func(context.Context, core.Cluster) ([]*big.Int, error) {
		return []*big.Int{big.NewInt(0), big.NewInt(100), big.NewInt(200)}, nil
	}
	return proxy
}

// generateSegmentsUnit is the generateSegments tests' unit: keyspace "test", table1 blacklisted, full repair.
func generateSegmentsUnit(t *testing.T, cluster core.Cluster) core.RepairUnit {
	t.Helper()
	return buildUnit(t, full(unitBuilder(cluster, "test", 4)).WithBlacklistedTables([]string{"table1"}))
}

func TestRepairRunService_generateSegmentsFail1Test(t *testing.T) {
	_, f, s := newRunServiceTest(t)
	cluster := runServiceCluster(t)
	stubRing(f, nil, core.NewReaperError("fail"))

	_, err := s.generateSegments(context.Background(), cluster, 10, generateSegmentsUnit(t, cluster))
	re := assertReaperErrorAny(t, err)
	if re.Message != `failed to generate repair segments for cluster "test_abcdefghijkl"` {
		t.Fatalf("message = %q", re.Message)
	}
}

func TestRepairRunService_generateSegmentsTest(t *testing.T) {
	_, f, s := newRunServiceTest(t)
	cluster := runServiceCluster(t)
	stubRing(f, rte(re("0", "100", threeNodes...)), nil)

	segments, err := s.generateSegments(context.Background(), cluster, 10, generateSegmentsUnit(t, cluster))
	if err != nil {
		t.Fatal(err)
	}
	if len(segments) != 32 {
		t.Fatalf("segments = %d, want 32", len(segments))
	}
	if len(segments[0].Replicas) != 3 {
		t.Fatalf("replicas = %v, want 3", segments[0].Replicas)
	}
	if segments[0].Replicas["127.0.0.1"] != "dc1" {
		t.Fatalf("replicas = %v", segments[0].Replicas)
	}
}

func TestRepairRunService_generateSegmentsTestEmpty(t *testing.T) {
	_, f, s := newRunServiceTest(t)
	cluster := runServiceCluster(t)
	stubRing(f, rte(re("0", "100")), nil)

	_, err := s.generateSegments(context.Background(), cluster, 0, generateSegmentsUnit(t, cluster))
	re := assertReaperErrorAny(t, err)
	if re.Message != "Couldn't get endpoints for tokens" {
		t.Fatalf("message = %q", re.Message)
	}
}

func TestGenerateSegments_noPartitionerGoExtra(t *testing.T) {
	_, _, s := newRunServiceTest(t)
	cluster, err := core.NewClusterBuilder().WithName("nopart").WithSeedHosts([]string{"127.0.0.1"}).Build()
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.generateSegments(context.Background(), cluster, 10, generateSegmentsUnit(t, cluster))
	if ise := assertIllegalState(t, err); ise.Message != "no partitioner for cluster: nopart" {
		t.Fatalf("message = %q", ise.Message)
	}
}

// failingRunDao is Java's mocked IRepairRunDao whose addRepairRun returns null. The Go DAO
// cannot return a nil run, so it returns an error, which RegisterRepairRun propagates.
type failingRunDao struct {
	storage.RepairRunDAO
	calls int
}

func (d *failingRunDao) AddRepairRun(context.Context, core.RepairRunBuilder, []core.RepairSegmentBuilder) (core.RepairRun, error) {
	d.calls++
	return core.RepairRun{}, core.NewReaperError("failed storing repair run")
}

// registerUnit is the registerRepairRun tests' unit: keyspace reaper, table reaper, NODES.
func registerUnit(t *testing.T, cluster core.Cluster, incremental bool) core.RepairUnit {
	t.Helper()
	return buildUnit(t, unitBuilder(cluster, "reaper", 1).WithColumnFamilies([]string{"reaper"}).
		WithIncrementalRepair(incremental).WithSubrangeIncrementalRepair(false).
		WithNodes(threeNodes).WithDatacenters(nil).WithBlacklistedTables(nil))
}

// storedRegisterUnit stores the cluster and the registerUnit in ctx's database, as Java's tests
// do with addCluster/addRepairUnit, so the run's foreign keys hold.
func storedRegisterUnit(t *testing.T, ctx *AppContext, cluster core.Cluster, incremental bool) core.RepairUnit {
	t.Helper()
	if _, err := ctx.Storage.ClusterDao().AddCluster(context.Background(), cluster); err != nil {
		t.Fatal(err)
	}
	unit, err := ctx.Storage.RepairUnitDao().AddRepairUnit(context.Background(),
		unitBuilder(cluster, "reaper", 1).WithColumnFamilies([]string{"reaper"}).
			WithIncrementalRepair(incremental).WithSubrangeIncrementalRepair(false).
			WithNodes(threeNodes).WithDatacenters(nil).WithBlacklistedTables(nil))
	if err != nil {
		t.Fatal(err)
	}
	return unit
}

func hostIDs() map[string]string {
	m := map[string]string{}
	for _, n := range threeNodes {
		m[n] = core.NewTimeUUID().String()
	}
	return m
}

func TestRepairRunService_failRepairRunCreationTest(t *testing.T) {
	ctx, f, _ := newRunServiceTest(t)
	cluster := runServiceCluster(t)
	stubRing(f, rte(re("0", "100", threeNodes...)), nil)
	dao := &failingRunDao{}
	s := NewRepairRunService(ctx, dao)

	cause := "cause"
	_, err := s.RegisterRepairRun(context.Background(), cluster, registerUnit(t, cluster, false), &cause, "owner",
		10, core.RepairParallelismSequential, 1, false)
	_ = assertReaperErrorAny(t, err)
	if dao.calls != 1 {
		t.Fatalf("AddRepairRun calls = %d, want 1", dao.calls)
	}
}

func TestRepairRunService_failIncrRepairRunCreationTest(t *testing.T) {
	ctx, f, _ := newRunServiceTest(t)
	cluster := runServiceCluster(t)
	stubRing(f, rte(re("0", "100", threeNodes...)), nil)
	ids := hostIDs()
	f.GetEndpointToHostIDFn = func(context.Context, core.Cluster) (map[string]string, error) { return ids, nil }
	dao := &failingRunDao{}
	s := NewRepairRunService(ctx, dao)

	cause := "cause"
	_, err := s.RegisterRepairRun(context.Background(), cluster, registerUnit(t, cluster, true), &cause, "owner",
		10, core.RepairParallelismSequential, 1, false)
	_ = assertReaperErrorAny(t, err)
	if dao.calls != 1 {
		t.Fatalf("AddRepairRun calls = %d, want 1", dao.calls)
	}
}

// Java's two getDCsByNodeForRepairSegment tests go through a ClusterFacade over a mocked JMX
// proxy; here the fake facade's Connect returns a FakeProxy whose getDatacenter answers.
func TestRepairRunService_getDCsByNodeForRepairSegmentPath1Test(t *testing.T) {
	_, f, s := newRunServiceTest(t)
	cluster := runServiceCluster(t)
	stubRing(f, nil, nil)
	unit := buildUnit(t, unitBuilder(cluster, "reaper", 1).WithColumnFamilies([]string{"reaper"}).
		WithIncrementalRepair(true).WithSubrangeIncrementalRepair(false).
		WithNodes(threeNodes).WithDatacenters([]string{"dc1"}))
	r := rr(t, "1", "2")
	segment, err := core.NewSegmentBuilder().WithBaseRange(r).WithTokenRange(r).Build()
	if err != nil {
		t.Fatal(err)
	}
	dcByNode, err := s.getDCsByNodeForRepairSegment(context.Background(), cluster, segment, "reaper", unit)
	if err != nil {
		t.Fatal(err)
	}
	if len(dcByNode) == 0 {
		t.Fatal("Didn't get dc by node map")
	}
}

// Java's tokenRangeToEndpoint throws RuntimeException; the Go facade method has no error
// return, so the RuntimeException comes from the snitch lookup instead.
func TestRepairRunService_getDCsByNodeForRepairSegmentFailPathTest(t *testing.T) {
	_, f, s := newRunServiceTest(t)
	cluster := runServiceCluster(t)
	proxy := stubRing(f, nil, nil)
	proxy.GetDatacenterFn = func(context.Context, string) (string, error) { return "", errors.New("fail") }
	unit := buildUnit(t, unitBuilder(cluster, "reaper", 1).WithColumnFamilies([]string{"reaper"}).
		WithIncrementalRepair(true).WithSubrangeIncrementalRepair(false).
		WithNodes(threeNodes).WithDatacenters([]string{"dc1"}))
	r := rr(t, "1", "2")
	segment, err := core.NewSegmentBuilder().WithBaseRange(r).WithTokenRange(r).Build()
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.getDCsByNodeForRepairSegment(context.Background(), cluster, segment, "reaper", unit)
	if re := assertReaperErrorAny(t, err); re.Message != "Failed getting replicas for token range (1, 2)" {
		t.Fatalf("message = %q", re.Message)
	}
	if n := f.CallCount("Connect"); n != 2 {
		t.Fatalf("Connect calls = %d, want 2 attempts", n)
	}
}

func TestGetDCsByNodeForRepairSegment_filtersDatacentersGoExtra(t *testing.T) {
	_, f, s := newRunServiceTest(t)
	cluster := runServiceCluster(t)
	proxy := stubRing(f, nil, nil)
	proxy.GetDatacenterFn = func(_ context.Context, host string) (string, error) {
		if host == "127.0.0.2" {
			return "dc2", nil
		}
		return "dc1", nil
	}
	r := rr(t, "1", "2")
	segment, err := core.NewSegmentBuilder().WithTokenRange(r).Build()
	if err != nil {
		t.Fatal(err)
	}
	for dcs, want := range map[string]int{"": 3, "dc1": 2, "dc2": 1} {
		unit := buildUnit(t, full(unitBuilder(cluster, "reaper", 1)).WithDatacenters(splitCommaList(dcs)))
		got, err := s.getDCsByNodeForRepairSegment(context.Background(), cluster, segment, "reaper", unit)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != want {
			t.Errorf("datacenters %q: %v, want %d nodes", dcs, got, want)
		}
	}
}

func TestRepairRunService_createRepairSegmentsForIncrementalRepairTest(t *testing.T) {
	_, f, _ := newRunServiceTest(t)
	cluster := runServiceCluster(t)
	nodes := []NodeRange{{"127.0.0.1", rr(t, "1", "2")}, {"127.0.0.2", rr(t, "3", "4")}}
	ids := hostIDs()
	f.GetEndpointToHostIDFn = func(context.Context, core.Cluster) (map[string]string, error) { return ids, nil }
	unit := buildUnit(t, unitBuilder(cluster, "reaper", 1).WithColumnFamilies([]string{"reaper"}).
		WithIncrementalRepair(true).WithSubrangeIncrementalRepair(false).
		WithNodes(threeNodes).WithDatacenters([]string{"dc1"}))

	builders, err := createRepairSegmentsForIncrementalRepair(context.Background(), nodes, unit, cluster, f)
	if err != nil {
		t.Fatal(err)
	}
	if len(builders) != 2 {
		t.Fatalf("Not enough segment builders were created: %d", len(builders))
	}
	for i, b := range builders {
		got, err := b.WithRunID(core.NewTimeUUID()).Build()
		if err != nil {
			t.Fatal(err)
		}
		if got.CoordinatorHost != nodes[i].Node || got.HostID.String() != ids[nodes[i].Node] ||
			got.TokenRange.BaseRange.String() != nodes[i].Range.String() || got.RepairUnitID != unit.ID {
			t.Errorf("segment %d = %+v", i, got)
		}
	}

	// Deviation: Java NPEs on a node without a host ID; Go returns a ReaperError.
	delete(ids, "127.0.0.2")
	_, err = createRepairSegmentsForIncrementalRepair(context.Background(), nodes, unit, cluster, f)
	_ = assertReaperErrorAny(t, err)
}

func TestRepairRunService_getClusterNodesFailTest(t *testing.T) {
	_, f, s := newRunServiceTest(t)
	f.GetRangeToEndpointMapFn = func(context.Context, core.Cluster, string) (management.RangeToEndpoints, error) {
		return nil, core.NewReaperError("fail")
	}
	_, err := s.getClusterNodes(context.Background(), runServiceCluster(t), core.RepairUnit{KeyspaceName: "keyspace"})
	if re := assertReaperErrorAny(t, err); re.Message != "fail" {
		t.Fatalf("message = %q", re.Message)
	}
}

// Go-extra: the happy paths store what Java's registerRepairRun builds.
func TestRegisterRepairRun_fullGoExtra(t *testing.T) {
	ctx, f, s := newRunServiceTest(t)
	cluster := runServiceCluster(t)
	stubRing(f, rte(re("0", "100", threeNodes...), re("100", "200", threeNodes...), re("200", "0", threeNodes...)), nil)
	unit := storedRegisterUnit(t, ctx, cluster, false)

	run, err := s.RegisterRepairRun(context.Background(), cluster, unit, nil, "owner",
		10, core.RepairParallelismSequential, 0.5, true)
	if err != nil {
		t.Fatal(err)
	}
	if run.Cause != "no cause specified" || run.Owner != "owner" || run.Intensity != 0.5 || !run.AdaptiveSchedule ||
		!slices.Equal(run.Tables, []string{"reaper"}) || run.ClusterName != cluster.Name || run.RepairUnitID != unit.ID {
		t.Fatalf("run = %+v", run)
	}
	segments, err := ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(context.Background(), run.ID)
	if err != nil {
		t.Fatal(err)
	}
	// 3 nodes × 10 = 30 requested; each range's share is rounded up, so 32, as in generateSegmentsTest.
	if run.SegmentCount != 32 || len(segments) != run.SegmentCount {
		t.Fatalf("SegmentCount = %d, stored %d, want 32", run.SegmentCount, len(segments))
	}
	for _, sg := range segments {
		if len(sg.Replicas) != 3 || sg.CoordinatorHost != "" {
			t.Fatalf("segment %+v", sg)
		}
	}
}

func TestRegisterRepairRun_incrementalGoExtra(t *testing.T) {
	ctx, f, s := newRunServiceTest(t)
	cluster := runServiceCluster(t)
	stubRing(f, rte(
		re("0", "100", "127.0.0.1", "127.0.0.2"),
		re("100", "200", "127.0.0.2", "127.0.0.3"),
		re("200", "0", "127.0.0.1", "127.0.0.3"),
	), nil)
	ids := hostIDs()
	f.GetEndpointToHostIDFn = func(context.Context, core.Cluster) (map[string]string, error) { return ids, nil }
	unit := storedRegisterUnit(t, ctx, cluster, true)
	cause := "manual"

	run, err := s.RegisterRepairRun(context.Background(), cluster, unit, &cause, "owner",
		10, core.RepairParallelismParallel, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	if run.Cause != "manual" {
		t.Fatalf("cause = %q", run.Cause)
	}
	segments, err := ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(context.Background(), run.ID)
	if err != nil {
		t.Fatal(err)
	}
	// First endpoints are 127.0.0.1 and 127.0.0.2 only: one segment per node seen first.
	if run.SegmentCount != 2 || len(segments) != 2 {
		t.Fatalf("SegmentCount = %d, stored %d, want 2", run.SegmentCount, len(segments))
	}
	if f.CallCount("GetTokens") != 0 {
		t.Fatal("non-subrange incremental repair must not generate token segments")
	}
	for _, sg := range segments {
		if sg.HostID.String() != ids[sg.CoordinatorHost] {
			t.Fatalf("segment %+v: host ID mismatch", sg)
		}
	}
}
