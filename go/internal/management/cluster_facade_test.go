package management

import (
	"context"
	"errors"
	"math/big"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
)

// fakeFactory returns proxy (or err) from every ConnectAny and records the nodes it was given.
type fakeFactory struct {
	proxy CassandraManagementProxy
	err   error
	dcs   []string

	mu       sync.Mutex
	connects [][]core.Node
}

func (f *fakeFactory) ConnectAny(_ context.Context, nodes []core.Node) (CassandraManagementProxy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.connects = append(f.connects, nodes)
	if f.err != nil {
		return nil, f.err
	}
	return f.proxy, nil
}

func (f *fakeFactory) GetAccessibleDatacenters() []string { return f.dcs }

func (f *fakeFactory) GetHostConnectionCounters() *HostConnectionCounters {
	return NewHostConnectionCounters(nil)
}

func (f *fakeFactory) connectCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.connects)
}

func (f *fakeFactory) lastConnect() []core.Node {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.connects[len(f.connects)-1]
}

// recordingClusterDAO records UpdateCluster calls; other methods panic through the nil embed.
type recordingClusterDAO struct {
	storage.ClusterDAO
	mu      sync.Mutex
	updates []core.Cluster
	done    chan struct{} // receives after each update when non-nil
}

func (d *recordingClusterDAO) UpdateCluster(_ context.Context, c core.Cluster) (bool, error) {
	d.mu.Lock()
	d.updates = append(d.updates, c)
	d.mu.Unlock()
	if d.done != nil {
		d.done <- struct{}{}
	}
	return true, nil
}

func (d *recordingClusterDAO) recorded() []core.Cluster {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]core.Cluster(nil), d.updates...)
}

// localNoon is 2026-12-14 12:00 in the local zone, so "today" is 2026-12-14.
var localNoon = time.Date(2026, 12, 14, 12, 0, 0, 0, time.Local)

func utcDate(y int, m time.Month, d int) time.Time { return time.Date(y, m, d, 0, 0, 0, 0, time.UTC) }

var today = utcDate(2026, 12, 14)

type facadeFixture struct {
	f       *ClusterFacade
	factory *fakeFactory
	dao     *recordingClusterDAO
	clock   *testutil.FakeClock
	proxy   *scriptedProxy
}

func newFixture(avail config.DatacenterAvailability, proxy *scriptedProxy, dcs ...string) facadeFixture {
	if proxy == nil {
		proxy = &scriptedProxy{host: "127.0.0.1"}
	}
	factory := &fakeFactory{proxy: proxy, dcs: dcs}
	dao := &recordingClusterDAO{}
	clock := testutil.NewFakeClock(localNoon)
	f := NewClusterFacade(ClusterFacadeConfig{DatacenterAvailability: avail}, factory, dao, clock)
	f.async = func(fn func()) { fn() }
	return facadeFixture{f: f, factory: factory, dao: dao, clock: clock, proxy: proxy}
}

func testCluster() core.Cluster {
	return core.Cluster{Name: "test", SeedHosts: []string{"127.0.0.1"}, State: core.ClusterStateActive, LastContact: today}
}

func rng(start, end int64) core.RingRange {
	return core.NewRingRange(big.NewInt(start), big.NewInt(end))
}

func segment(t *testing.T, ranges ...core.RingRange) core.Segment {
	t.Helper()
	s, err := core.NewSegmentBuilder().WithTokenRanges(ranges).Build()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// ---- Ported ClusterFacadeTest ----

func TestClusterFacade_nodeIsAccessibleThroughJmxSidecarTest(t *testing.T) {
	f := NewClusterFacade(ClusterFacadeConfig{DatacenterAvailability: config.DatacenterAvailabilitySidecar, LocalNode: "127.0.0.1"},
		&fakeFactory{dcs: []string{"dc1"}}, &recordingClusterDAO{}, nil)
	if !f.NodeIsDirectlyAccessible("dc1", "127.0.0.1") {
		t.Error("the local node is not accessible under SIDECAR")
	}
	if f.NodeIsDirectlyAccessible("dc1", "127.0.0.2") {
		t.Error("another node is accessible under SIDECAR")
	}
}

func TestClusterFacade_nodeIsAccessibleThroughJmxAllTest(t *testing.T) {
	f := newFixture(config.DatacenterAvailabilityAll, nil, "dc1").f
	if !f.NodeIsDirectlyAccessible("dc1", "127.0.0.1") {
		t.Fatal("dc1 not accessible under ALL")
	}
	if !f.NodeIsDirectlyAccessible("dc2", "127.0.0.2") {
		t.Fatal("dc2 not accessible under ALL")
	}
}

func TestClusterFacade_nodeIsAccessibleThroughJmxLocalTest(t *testing.T) {
	f := newFixture(config.DatacenterAvailabilityLocal, nil, "dc1").f
	if f.NodeIsDirectlyAccessible("dc2", "127.0.0.2") {
		t.Fatal("dc2 accessible under LOCAL")
	}
	if !f.NodeIsDirectlyAccessible("dc1", "127.0.0.2") {
		t.Fatal("dc1 not accessible under LOCAL")
	}
}

func TestClusterFacade_nodeIsAccessibleThroughJmxEachTest(t *testing.T) {
	f := newFixture(config.DatacenterAvailabilityEach, nil, "dc1").f
	if f.NodeIsDirectlyAccessible("dc2", "127.0.0.2") {
		t.Fatal("dc2 accessible under EACH")
	}
	if !f.NodeIsDirectlyAccessible("dc1", "127.0.0.2") {
		t.Fatal("dc1 not accessible under EACH")
	}
}

// Only SIDECAR looks at the local node.
func TestClusterFacade_nodeIsAccessibleLocalNodeOtherModes(t *testing.T) {
	f := NewClusterFacade(ClusterFacadeConfig{DatacenterAvailability: config.DatacenterAvailabilityLocal, LocalNode: "127.0.0.1"},
		&fakeFactory{dcs: []string{"dc1"}}, &recordingClusterDAO{}, nil)
	if f.NodeIsDirectlyAccessible("dc2", "127.0.0.1") {
		t.Error("dc2 accessible under LOCAL")
	}
}

// javaCompaction is the compaction of the Java tests, as Java writes it.
const javaCompaction = `{"id":"foo","type":"Validation","keyspace":"ks","table":"t","progress":64,"total":128,"unit":"unit"}`

var storedCompaction = core.Compaction{ID: "foo", Type: "Validation", Keyspace: "ks", Table: "t", Progress: 64, Total: 128, Unit: "unit"}

func TestClusterFacade_parseListCompactionTest(t *testing.T) {
	stats, err := parseCompactionStats("[" + javaCompaction + "]")
	if err != nil || stats.PendingCompactions != nil || !slices.Equal(stats.ActiveCompactions, []core.Compaction{storedCompaction}) {
		t.Fatalf("stats = %+v, %v", stats, err)
	}
}

func TestClusterFacade_parseCompactionStatsTest(t *testing.T) {
	stats, err := parseCompactionStats(`{"pendingCompactions":42,"activeCompactions":[` + javaCompaction + `]}`)
	if err != nil || stats.PendingCompactions == nil || *stats.PendingCompactions != 42 || !slices.Equal(stats.ActiveCompactions, []core.Compaction{storedCompaction}) {
		t.Fatalf("stats = %+v, %v", stats, err)
	}
}

func TestClusterFacade_parseCompactionStatsErrorTest(t *testing.T) {
	for _, text := range []string{`{"json": "thats_not_compactionstats"}`, `[{"json": 1}]`, `{"pendingCompactions":`} {
		if stats, err := parseCompactionStats(text); err == nil {
			t.Errorf("%s: %+v, want an error", text, stats)
		}
	}
}

func TestClusterFacade_parseEmptyCompactionStats(t *testing.T) {
	stats, err := parseCompactionStats("")
	if err != nil || stats.PendingCompactions != nil || stats.ActiveCompactions == nil || len(stats.ActiveCompactions) != 0 {
		t.Fatalf("stats = %+v, %v", stats, err)
	}
}

// storedOperations answers ListOperations.
type storedOperations struct {
	storage.OperationsDAO
	json  string
	err   error
	calls []string
}

func (o *storedOperations) ListOperations(_ context.Context, cluster string, opType storage.OpType, host string) (string, error) {
	o.calls = append(o.calls, cluster+" "+string(opType)+" "+host)
	return o.json, o.err
}

// The compactions of a node in another datacenter are those that an instance there stored.
func TestClusterFacade_ListActiveCompactionsStored(t *testing.T) {
	down := errors.New("storage down")
	for _, avail := range []config.DatacenterAvailability{config.DatacenterAvailabilityEach, config.DatacenterAvailabilityLocal} {
		for _, err := range []error{nil, down} {
			proxy := &scriptedProxy{datacenters: map[string]string{"10.0.0.2": "dc2"}}
			fx := newFixture(avail, proxy, "dc1")
			stored := &storedOperations{json: `{"pendingCompactions":42,"activeCompactions":[` + javaCompaction + `]}`, err: err}
			fx.f.cfg.Operations = stored
			stats, got := fx.f.ListActiveCompactions(context.Background(), testCluster(), core.Node{ClusterName: "test", Hostname: "10.0.0.2"})
			if !errors.Is(got, err) || err == nil && (stats.PendingCompactions == nil || *stats.PendingCompactions != 42 || len(stats.ActiveCompactions) != 1) {
				t.Errorf("%s: %+v, %v; want 42 pending, %v", avail, stats, got, err)
			}
			if want := []string{"test " + string(storage.OpCompaction) + " 10.0.0.2"}; !slices.Equal(stored.calls, want) || proxy.callCount("GetCompactions") != 0 {
				t.Errorf("%s: read %v, want %v and nothing from the node", avail, stored.calls, want)
			}
		}
	}
}

func threeNodeClusterWithIps() RangeToEndpoints {
	return RangeToEndpoints{
		{Range: []string{"0", "100"}, Endpoints: []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}},
		{Range: []string{"100", "200"}, Endpoints: []string{"127.0.0.2", "127.0.0.3", "127.0.0.1"}},
		{Range: []string{"200", "0"}, Endpoints: []string{"127.0.0.3", "127.0.0.1", "127.0.0.2"}},
	}
}

func scyllaThreeNodeClusterWithIps() RangeToEndpoints {
	return RangeToEndpoints{
		{Range: []string{"", "0"}, Endpoints: []string{"127.0.0.3", "127.0.0.1", "127.0.0.2"}},
		{Range: []string{"0", "100"}, Endpoints: []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}},
		{Range: []string{"100", "200"}, Endpoints: []string{"127.0.0.2", "127.0.0.3", "127.0.0.1"}},
		{Range: []string{"200", ""}, Endpoints: []string{"127.0.0.3", "127.0.0.1", "127.0.0.2"}},
	}
}

func TestClusterFacade_endpointCleanupCassandra(t *testing.T) {
	got := maybeCleanupEndpointFromScylla(threeNodeClusterWithIps())
	if !reflect.DeepEqual(got, threeNodeClusterWithIps()) {
		t.Fatalf("got %v", got)
	}
}

func TestClusterFacade_endpointCleanupScylla(t *testing.T) {
	got := maybeCleanupEndpointFromScylla(scyllaThreeNodeClusterWithIps())
	if !reflect.DeepEqual(got, threeNodeClusterWithIps()) {
		t.Fatalf("got %v", got)
	}
}

func TestClusterFacade_endpointCleanupScyllaOnlyOneEdge(t *testing.T) {
	in := RangeToEndpoints{
		{Range: []string{"", "0"}, Endpoints: []string{"a"}},
		{Range: []string{"0", "100"}, Endpoints: []string{"b"}},
	}
	want := RangeToEndpoints{{Range: []string{"0", "100"}, Endpoints: []string{"b"}}}
	if got := maybeCleanupEndpointFromScylla(in); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func facadeWithRing(ring RangeToEndpoints) *ClusterFacade {
	return newFixture(config.DatacenterAvailabilityAll, &scriptedProxy{host: "127.0.0.1", rangeMap: ring}).f
}

func TestClusterFacade_tokenRangeToEndpoint_allRangesEnclosedSameReplicas_returnsReplicas(t *testing.T) {
	f := facadeWithRing(RangeToEndpoints{
		{Range: []string{"0", "100"}, Endpoints: []string{"127.0.0.1", "127.0.0.2"}},
		{Range: []string{"100", "200"}, Endpoints: []string{"127.0.0.1", "127.0.0.2"}},
	})
	got := f.TokenRangeToEndpoint(context.Background(), testCluster(), "ks", segment(t, rng(10, 50), rng(110, 150)))
	if want := []string{"127.0.0.1", "127.0.0.2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestClusterFacade_tokenRangeToEndpoint_secondRangeSpansTwoRingEntries_returnsEmpty(t *testing.T) {
	f := facadeWithRing(RangeToEndpoints{
		{Range: []string{"0", "50"}, Endpoints: []string{"127.0.0.1", "127.0.0.2"}},
		{Range: []string{"50", "100"}, Endpoints: []string{"127.0.0.1", "127.0.0.2"}},
	})
	got := f.TokenRangeToEndpoint(context.Background(), testCluster(), "ks", segment(t, rng(10, 40), rng(20, 80)))
	if len(got) != 0 {
		t.Fatalf("got %v; want empty when the second range crosses a ring boundary", got)
	}
}

func TestClusterFacade_tokenRangeToEndpoint_rangesEnclosedButDifferentReplicaSets_returnsEmpty(t *testing.T) {
	f := facadeWithRing(RangeToEndpoints{
		{Range: []string{"0", "100"}, Endpoints: []string{"127.0.0.1", "127.0.0.2"}},
		{Range: []string{"100", "200"}, Endpoints: []string{"127.0.0.3", "127.0.0.4"}},
	})
	got := f.TokenRangeToEndpoint(context.Background(), testCluster(), "ks", segment(t, rng(10, 50), rng(110, 150)))
	if len(got) != 0 {
		t.Fatalf("got %v; want empty when sub-ranges have different replica sets", got)
	}
}

func TestClusterFacade_tokenRangeToEndpoint_singleRangeSegment_returnsReplicas(t *testing.T) {
	f := facadeWithRing(RangeToEndpoints{
		{Range: []string{"0", "100"}, Endpoints: []string{"127.0.0.1", "127.0.0.2"}},
	})
	got := f.TokenRangeToEndpoint(context.Background(), testCluster(), "ks", segment(t, rng(10, 50)))
	if want := []string{"127.0.0.1", "127.0.0.2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

// Java throws AssertionError from the JMX proxy; the Go proxy returns an error instead.
func TestClusterFacade_getRangeToEndpointMapArgumentExceptionTest(t *testing.T) {
	boom := errors.New("boom")
	fx := newFixture(config.DatacenterAvailabilityAll, &scriptedProxy{rangeMapErr: boom})
	if _, err := fx.f.GetRangeToEndpointMap(context.Background(), testCluster(), "fake-ks"); !errors.Is(err, boom) {
		t.Fatalf("err = %v; want boom", err)
	}
}

// ---- tokenRangeToEndpoint, more cases ----

func TestClusterFacade_TokenRangeToEndpoint_threeRangesOneStraddles(t *testing.T) {
	f := facadeWithRing(RangeToEndpoints{
		{Range: []string{"0", "100"}, Endpoints: []string{"a", "b"}},
		{Range: []string{"100", "200"}, Endpoints: []string{"a", "b"}},
		{Range: []string{"200", "0"}, Endpoints: []string{"a", "b"}},
	})
	got := f.TokenRangeToEndpoint(context.Background(), testCluster(), "ks",
		segment(t, rng(10, 20), rng(150, 250), rng(30, 40)))
	if len(got) != 0 {
		t.Fatalf("got %v; want empty", got)
	}
}

func TestClusterFacade_TokenRangeToEndpoint_sameReplicasInOtherOrderAreEqual(t *testing.T) {
	f := facadeWithRing(RangeToEndpoints{
		{Range: []string{"0", "100"}, Endpoints: []string{"a", "b", "c"}},
		{Range: []string{"100", "200"}, Endpoints: []string{"c", "a", "b"}},
	})
	got := f.TokenRangeToEndpoint(context.Background(), testCluster(), "ks", segment(t, rng(10, 50), rng(110, 150)))
	if want := []string{"a", "b", "c"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v (the first range's replicas)", got, want)
	}
}

func TestClusterFacade_TokenRangeToEndpoint_wrappingEntry(t *testing.T) {
	f := facadeWithRing(threeNodeClusterWithIps())
	got := f.TokenRangeToEndpoint(context.Background(), testCluster(), "ks", segment(t, rng(250, 0)))
	if want := []string{"127.0.0.3", "127.0.0.1", "127.0.0.2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestClusterFacade_TokenRangeToEndpoint_mapErrorReturnsEmpty(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, &scriptedProxy{rangeMapErr: errors.New("boom")})
	if got := fx.f.TokenRangeToEndpoint(context.Background(), testCluster(), "ks", segment(t, rng(1, 2))); len(got) != 0 {
		t.Fatalf("got %v; want empty", got)
	}
}

func TestClusterFacade_TokenRangeToEndpoint_noEnclosingEntryReturnsEmpty(t *testing.T) {
	f := facadeWithRing(RangeToEndpoints{{Range: []string{"0", "100"}, Endpoints: []string{"a"}}})
	if got := f.TokenRangeToEndpoint(context.Background(), testCluster(), "ks", segment(t, rng(150, 160))); len(got) != 0 {
		t.Fatalf("got %v; want empty", got)
	}
}

func TestClusterFacade_TokenRangeToEndpoint_malformedEntryReturnsEmpty(t *testing.T) {
	f := facadeWithRing(RangeToEndpoints{{Range: []string{"x", "100"}, Endpoints: []string{"a"}}})
	if got := f.TokenRangeToEndpoint(context.Background(), testCluster(), "ks", segment(t, rng(10, 20))); len(got) != 0 {
		t.Fatalf("got %v; want empty", got)
	}
}

func TestClusterFacade_TokenRangeToEndpoint_noRangesReturnsEmpty(t *testing.T) {
	f := facadeWithRing(threeNodeClusterWithIps())
	if got := f.TokenRangeToEndpoint(context.Background(), testCluster(), "ks", core.Segment{}); len(got) != 0 {
		t.Fatalf("got %v; want empty", got)
	}
}

// ---- caches ----

func TestClusterFacade_RangeToEndpointMapCached(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, &scriptedProxy{host: "h", rangeMap: threeNodeClusterWithIps()})
	ctx := context.Background()
	get := func() {
		t.Helper()
		got, err := fx.f.GetRangeToEndpointMap(ctx, testCluster(), "ks")
		if err != nil || !reflect.DeepEqual(got, threeNodeClusterWithIps()) {
			t.Fatalf("GetRangeToEndpointMap = %v, %v", got, err)
		}
	}
	get()
	get()
	if n := fx.proxy.callCount("GetRangeToEndpointMap"); n != 1 {
		t.Fatalf("calls within 60s = %d; want 1", n)
	}
	fx.clock.Advance(60 * time.Second)
	get()
	if n := fx.proxy.callCount("GetRangeToEndpointMap"); n != 2 {
		t.Fatalf("calls after 60s = %d; want 2", n)
	}
	fx.f.ClearCaches()
	get()
	if n := fx.proxy.callCount("GetRangeToEndpointMap"); n != 3 {
		t.Fatalf("calls after ClearCaches = %d; want 3", n)
	}
	// Another keyspace is another key.
	_, _ = fx.f.GetRangeToEndpointMap(ctx, testCluster(), "ks2")
	if n := fx.proxy.callCount("GetRangeToEndpointMap"); n != 4 {
		t.Fatalf("calls for ks2 = %d; want 4", n)
	}
}

func TestClusterFacade_RangeToEndpointMapAppliesScyllaCleanup(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, &scriptedProxy{rangeMap: scyllaThreeNodeClusterWithIps()})
	got, err := fx.f.GetRangeToEndpointMap(context.Background(), testCluster(), "ks")
	if err != nil || !reflect.DeepEqual(got, threeNodeClusterWithIps()) {
		t.Fatalf("got %v, %v", got, err)
	}
}

func TestClusterFacade_RangeToEndpointMapConnectErrorNotCached(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, &scriptedProxy{rangeMap: threeNodeClusterWithIps()})
	boom := errors.New("no host could be reached through HTTP")
	fx.factory.err = boom
	if _, err := fx.f.GetRangeToEndpointMap(context.Background(), testCluster(), "ks"); !errors.Is(err, boom) {
		t.Fatalf("err = %v; want boom", err)
	}
	fx.factory.err = nil
	if _, err := fx.f.GetRangeToEndpointMap(context.Background(), testCluster(), "ks"); err != nil {
		t.Fatalf("after recovery err = %v", err)
	}
}

func TestClusterFacade_RangeToEndpointMapConcurrentColdCallsLoadOnce(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, &scriptedProxy{rangeMap: threeNodeClusterWithIps()})
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = fx.f.GetRangeToEndpointMap(context.Background(), testCluster(), "ks")
		}()
	}
	wg.Wait()
	if n := fx.proxy.callCount("GetRangeToEndpointMap"); n != 1 {
		t.Fatalf("proxy calls = %d; want 1", n)
	}
}

func TestClusterFacade_TablesForKeyspaceCached(t *testing.T) {
	tables := []core.Table{core.NewTable("a", ""), core.NewTable("b", "")}
	fx := newFixture(config.DatacenterAvailabilityAll, &scriptedProxy{tables: tables})
	ctx := context.Background()
	for range 2 {
		got, err := fx.f.GetTablesForKeyspace(ctx, testCluster(), "ks")
		if err != nil || !reflect.DeepEqual(got, tables) {
			t.Fatalf("GetTablesForKeyspace = %v, %v", got, err)
		}
	}
	if n := fx.proxy.callCount("GetTablesForKeyspace"); n != 1 {
		t.Fatalf("calls = %d; want 1", n)
	}
	fx.clock.Advance(61 * time.Second)
	_, _ = fx.f.GetTablesForKeyspace(ctx, testCluster(), "ks")
	if n := fx.proxy.callCount("GetTablesForKeyspace"); n != 2 {
		t.Fatalf("calls after expiry = %d; want 2", n)
	}
}

func TestClusterFacade_TablesForKeyspaceErrorNotCached(t *testing.T) {
	boom := errors.New("boom")
	fx := newFixture(config.DatacenterAvailabilityAll, &scriptedProxy{tablesErr: boom})
	if _, err := fx.f.GetTablesForKeyspace(context.Background(), testCluster(), "ks"); !errors.Is(err, boom) {
		t.Fatalf("err = %v; want boom", err)
	}
	fx.proxy.tablesErr = nil
	_, _ = fx.f.GetTablesForKeyspace(context.Background(), testCluster(), "ks")
	if n := fx.proxy.callCount("GetTablesForKeyspace"); n != 2 {
		t.Fatalf("calls = %d; want 2", n)
	}
}

func TestClusterFacade_CassandraVersionCachedByProxyHost(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, &scriptedProxy{host: "10.0.0.5", version: "4.1.3"})
	ctx := context.Background()
	c := testCluster()
	v, err := fx.f.GetCassandraVersion(ctx, c)
	if err != nil || v != "4.1.3" {
		t.Fatalf("GetCassandraVersion = %q, %v", v, err)
	}
	if got := fx.factory.lastConnect(); !reflect.DeepEqual(got, []core.Node{{ClusterName: "test", Hostname: "127.0.0.1"}}) {
		t.Fatalf("connected to %v; want the seed host", got)
	}
	// The seed host is not the proxy's host: a cache miss, connect again.
	_, _ = fx.f.GetCassandraVersion(ctx, c)
	if fx.factory.connectCount() != 2 {
		t.Fatalf("connects = %d; want 2", fx.factory.connectCount())
	}
	// The proxy's host hits the cache without connecting.
	v, err = fx.f.GetCassandraVersionEndpoints(ctx, c, []string{"10.0.0.9", "10.0.0.5"})
	if err != nil || v != "4.1.3" || fx.factory.connectCount() != 2 {
		t.Fatalf("cached lookup = %q, %v, connects %d", v, err, fx.factory.connectCount())
	}
	fx.clock.Advance(60 * time.Second)
	_, _ = fx.f.GetCassandraVersionEndpoints(ctx, c, []string{"10.0.0.5"})
	if fx.factory.connectCount() != 3 {
		t.Fatalf("connects after expiry = %d; want 3", fx.factory.connectCount())
	}
}

func TestClusterFacade_CassandraVersionConnectError(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, nil)
	fx.factory.err = errors.New("down")
	if _, err := fx.f.GetCassandraVersion(context.Background(), testCluster()); err == nil {
		t.Fatal("want error")
	}
}

// ---- cluster state marking ----

func TestClusterFacade_MarkUnreachableAfterTimeout(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, nil)
	fx.factory.err = errors.New("no host could be reached through HTTP")
	c := testCluster()
	c.LastContact = utcDate(2026, 12, 6) // 8 days ago
	if _, err := fx.f.Connect(context.Background(), c); err == nil {
		t.Fatal("want error")
	}
	want := c
	want.State = core.ClusterStateUnreachable
	if got := fx.dao.recorded(); !reflect.DeepEqual(got, []core.Cluster{want}) {
		t.Fatalf("updates = %v; want %v", got, []core.Cluster{want})
	}
}

func TestClusterFacade_NotUnreachableWithinTimeout(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, nil)
	fx.factory.err = errors.New("down")
	c := testCluster()
	c.LastContact = utcDate(2026, 12, 7) // 7 days ago: today-7 is not after it
	_, _ = fx.f.Connect(context.Background(), c)
	if got := fx.dao.recorded(); len(got) != 0 {
		t.Fatalf("updates = %v; want none", got)
	}
}

func TestClusterFacade_UnreachableOnlyFromActive(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, nil)
	fx.factory.err = errors.New("down")
	c := testCluster()
	c.State = core.ClusterStateUnknown
	c.LastContact = utcDate(2026, 1, 1)
	_, _ = fx.f.Connect(context.Background(), c)
	if got := fx.dao.recorded(); len(got) != 0 {
		t.Fatalf("updates = %v; want none", got)
	}
}

func TestClusterFacade_ClusterTimeoutInDaysConfigured(t *testing.T) {
	factory := &fakeFactory{err: errors.New("down")}
	dao := &recordingClusterDAO{}
	f := NewClusterFacade(ClusterFacadeConfig{DatacenterAvailability: config.DatacenterAvailabilityAll, ClusterTimeoutInDays: 2},
		factory, dao, testutil.NewFakeClock(localNoon))
	f.async = func(fn func()) { fn() }
	c := testCluster()
	c.LastContact = utcDate(2026, 12, 11) // 3 days ago
	_, _ = f.Connect(context.Background(), c)
	if len(dao.recorded()) != 1 {
		t.Fatalf("updates = %v; want one", dao.recorded())
	}
}

// A failed connection marks an ACTIVE cluster UNREACHABLE once its last contact is more than
// ClusterTimeoutInDays old. A ClusterTimeoutInDays of 0 takes the fallback of 7.
//
// Deviation (CFG-06, file mode only): Java's clusterTimeoutInDays: 0 is a zero-day timeout, so
// any failed contact after the day of the last one marks the cluster UNREACHABLE; Go keeps the
// facade's fallback of 7 for 0, as the ticket says. This test pins it so a change is deliberate.
//
// Java: ClusterFacade.Async.markClusterUnreachable
func TestClusterFacade_clusterTimeoutInDays(t *testing.T) {
	for _, tc := range []struct {
		days            int
		lastContact     time.Time
		wantUnreachable bool
	}{
		{2, utcDate(2026, 12, 11), true},  // 3 days ago
		{2, utcDate(2026, 12, 13), false}, // 1 day ago
		{0, utcDate(2026, 12, 11), false}, // 3 days ago, within the fallback of 7
		{0, utcDate(2026, 12, 7), false},  // 7 days ago
		{0, utcDate(2026, 12, 6), true},   // 8 days ago
	} {
		dao := &recordingClusterDAO{}
		f := NewClusterFacade(ClusterFacadeConfig{DatacenterAvailability: config.DatacenterAvailabilityAll, ClusterTimeoutInDays: tc.days},
			&fakeFactory{err: errors.New("down")}, dao, testutil.NewFakeClock(localNoon))
		f.async = func(fn func()) { fn() }
		c := testCluster()
		c.LastContact = tc.lastContact
		_, _ = f.Connect(context.Background(), c)
		want := []core.Cluster(nil)
		if tc.wantUnreachable {
			u := c
			u.State = core.ClusterStateUnreachable
			want = []core.Cluster{u}
		}
		if got := dao.recorded(); !reflect.DeepEqual(got, want) {
			t.Errorf("days %d, last contact %s: updates = %v; want %v", tc.days, tc.lastContact.Format(time.DateOnly), got, want)
		}
	}
}

func TestClusterFacade_CanceledContextDoesNotMarkUnreachable(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	fx.factory.err = ctx.Err()
	c := testCluster()
	c.LastContact = utcDate(2026, 1, 1)
	if _, err := fx.f.Connect(ctx, c); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v; want context.Canceled", err)
	}
	if got := fx.dao.recorded(); len(got) != 0 {
		t.Fatalf("updates = %v; want none", got)
	}
}

func TestClusterFacade_UnknownNeverMarkedActive(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, nil)
	c := testCluster()
	c.State = core.ClusterStateUnknown
	c.LastContact = utcDate(2026, 12, 1)
	if _, err := fx.f.Connect(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	if got := fx.dao.recorded(); len(got) != 0 {
		t.Fatalf("updates = %v; want none", got)
	}
}

func TestClusterFacade_ActiveContactedTodayNotWritten(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, nil)
	if _, err := fx.f.Connect(context.Background(), testCluster()); err != nil {
		t.Fatal(err)
	}
	if got := fx.dao.recorded(); len(got) != 0 {
		t.Fatalf("updates = %v; want none", got)
	}
}

func TestClusterFacade_MarkActiveWithTodaysContact(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, nil)
	c := testCluster()
	c.State = core.ClusterStateUnreachable
	c.LastContact = utcDate(2026, 12, 1)
	if _, err := fx.f.Connect(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	want := c
	want.State = core.ClusterStateActive
	want.LastContact = today
	if got := fx.dao.recorded(); !reflect.DeepEqual(got, []core.Cluster{want}) {
		t.Fatalf("updates = %v; want %v", got, []core.Cluster{want})
	}
}

func TestClusterFacade_NodeConnectDoesNotMark(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, nil)
	fx.factory.err = errors.New("down")
	if _, err := fx.f.ConnectNode(context.Background(), core.Node{ClusterName: "test", Hostname: "h"}); err == nil {
		t.Fatal("want error")
	}
	if got := fx.dao.recorded(); len(got) != 0 {
		t.Fatalf("updates = %v; want none", got)
	}
}

func TestClusterFacade_DefaultAsyncRunsUpdatesInOrder(t *testing.T) {
	factory := &fakeFactory{proxy: &scriptedProxy{}}
	dao := &recordingClusterDAO{done: make(chan struct{}, 2)}
	f := NewClusterFacade(ClusterFacadeConfig{DatacenterAvailability: config.DatacenterAvailabilityAll},
		factory, dao, testutil.NewFakeClock(localNoon))
	a, b := testCluster(), testCluster()
	a.Name, b.Name = "a", "b"
	a.LastContact, b.LastContact = utcDate(2026, 12, 1), utcDate(2026, 12, 1)
	_, _ = f.Connect(context.Background(), a)
	_, _ = f.Connect(context.Background(), b)
	for range 2 {
		select {
		case <-dao.done:
		case <-time.After(5 * time.Second):
			t.Fatal("async update did not run")
		}
	}
	got := dao.recorded()
	if len(got) != 2 || got[0].Name != "a" || got[1].Name != "b" {
		t.Fatalf("updates = %v; want a then b", got)
	}
}

// ---- connections ----

func TestClusterFacade_ConnectEndpoints(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, nil)
	ctx := context.Background()
	c := testCluster()
	nodes := func(cluster string, hosts ...string) []core.Node {
		var ns []core.Node
		for _, h := range hosts {
			ns = append(ns, core.Node{ClusterName: cluster, Hostname: h})
		}
		return ns
	}
	cases := []struct {
		name    string
		connect func() (CassandraManagementProxy, error)
		want    []core.Node
	}{
		{"Connect", func() (CassandraManagementProxy, error) { return fx.f.Connect(ctx, c) }, nodes("test", "127.0.0.1")},
		{"ConnectEndpoints", func() (CassandraManagementProxy, error) {
			return fx.f.ConnectEndpoints(ctx, c, []string{"10.0.0.1", "10.0.0.2"})
		}, nodes("test", "10.0.0.1", "10.0.0.2")},
		{"ConnectToManagementMechanism", func() (CassandraManagementProxy, error) {
			return fx.f.ConnectToManagementMechanism(ctx, c, []string{"10.0.0.3"})
		}, nodes("test", "10.0.0.3")},
		{"ConnectNode", func() (CassandraManagementProxy, error) {
			return fx.f.ConnectNode(ctx, core.Node{ClusterName: "other", Hostname: "10.0.0.4"})
		}, nodes("other", "10.0.0.4")},
		{"ConnectNodeEndpoints", func() (CassandraManagementProxy, error) {
			return fx.f.ConnectNodeEndpoints(ctx, core.Node{ClusterName: "other", Hostname: "x"}, []string{"10.0.0.5", "10.0.0.6"})
		}, nodes("other", "10.0.0.5", "10.0.0.6")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := tc.connect()
			if err != nil || p != CassandraManagementProxy(fx.proxy) {
				t.Fatalf("got %v, %v; want the factory's proxy", p, err)
			}
			if got := fx.factory.lastConnect(); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("connected to %v; want %v", got, tc.want)
			}
		})
	}
}

// In SIDECAR every connection goes to the local node, whatever the endpoints: enforcedLocalNode, else
// 127.0.0.1. Java: ClusterFacade.enforceLocalNodeForSidecar
func TestClusterFacade_SidecarConnectsToLocalNode(t *testing.T) {
	ctx, others := context.Background(), []string{"10.0.0.1", "10.0.0.2"}
	c := testCluster()
	c.SeedHosts = others
	node := core.Node{ClusterName: "test", Hostname: "10.0.0.1"}
	for enforced, want := range map[string]string{"": "127.0.0.1", "10.0.0.9": "10.0.0.9"} {
		factory := &fakeFactory{proxy: &scriptedProxy{}}
		f := NewClusterFacade(ClusterFacadeConfig{DatacenterAvailability: config.DatacenterAvailabilitySidecar, EnforcedLocalNode: enforced},
			factory, &recordingClusterDAO{}, testutil.NewFakeClock(localNoon))
		for name, connect := range map[string]func() (CassandraManagementProxy, error){
			"Connect":              func() (CassandraManagementProxy, error) { return f.Connect(ctx, c) },
			"ConnectEndpoints":     func() (CassandraManagementProxy, error) { return f.ConnectEndpoints(ctx, c, others) },
			"ConnectNode":          func() (CassandraManagementProxy, error) { return f.ConnectNode(ctx, node) },
			"ConnectNodeEndpoints": func() (CassandraManagementProxy, error) { return f.ConnectNodeEndpoints(ctx, node, others) },
		} {
			if _, err := connect(); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if got := factory.lastConnect(); !reflect.DeepEqual(got, []core.Node{{ClusterName: "test", Hostname: want}}) {
				t.Errorf("enforcedLocalNode %q: %s connected to %v, want %s", enforced, name, got, want)
			}
		}
		// Java: Preconditions.checkArgument(!context.config.isInSidecarMode())
		before := factory.connectCount()
		if _, err := f.ConnectToManagementMechanism(ctx, c, others); err == nil || factory.connectCount() != before {
			t.Errorf("ConnectToManagementMechanism = %v after %d connections, want an error and none", err, factory.connectCount()-before)
		}
	}
}

// Java: ClusterFacade.getRangesForLocalEndpoint
func TestClusterFacade_GetRangesForLocalEndpoint(t *testing.T) {
	ctx, boom := context.Background(), errors.New("boom")
	ring := RangeToEndpoints{
		{Range: []string{"0", "100"}, Endpoints: []string{"10.0.0.1", "10.0.0.2"}},
		{Range: []string{"100", "200"}, Endpoints: []string{"10.0.0.2", "10.0.0.3"}},
		{Range: []string{"200", "0"}, Endpoints: []string{"10.0.0.3", "10.0.0.1"}},
	}
	get := func(mode config.DatacenterAvailability, p *scriptedProxy) ([]core.RingRange, error) {
		return newFixture(mode, p).f.GetRangesForLocalEndpoint(ctx, testCluster(), "ks")
	}
	sidecar := config.DatacenterAvailabilitySidecar
	got, err := get(sidecar, &scriptedProxy{localEndpoint: "10.0.0.1", rangeMap: ring})
	if want := []core.RingRange{rng(0, 100), rng(200, 0)}; err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, %v; want %v", got, err, want)
	}
	if got, err := get(sidecar, &scriptedProxy{localEndpoint: "10.0.0.4", rangeMap: ring}); err != nil || len(got) != 0 {
		t.Errorf("not a replica: got %v, %v; want none", got, err)
	}
	if _, err := get(config.DatacenterAvailabilityEach, &scriptedProxy{localEndpoint: "10.0.0.1", rangeMap: ring}); err == nil ||
		err.Error() != "This method is only allowed in sidecar mode" {
		t.Errorf("EACH: %v", err)
	}
	if _, err := get(sidecar, &scriptedProxy{localEndpoint: "10.0.0.1", rangeMapErr: boom}); !errors.Is(err, boom) {
		t.Errorf("range map error: %v", err)
	}
	if _, err := get(sidecar, &scriptedProxy{localEndpointErr: boom, rangeMap: ring}); !errors.Is(err, boom) {
		t.Errorf("local endpoint error: %v", err)
	}
	for _, bad := range [][]string{{"1", "2", "3"}, {"x", "2"}} {
		if _, err := get(sidecar, &scriptedProxy{localEndpoint: "h", rangeMap: RangeToEndpoints{{Range: bad, Endpoints: []string{"h"}}}}); err == nil {
			t.Errorf("range %v: no error", bad)
		}
	}
	fx := newFixture(sidecar, &scriptedProxy{localEndpoint: "h", rangeMap: ring})
	if _, err := fx.f.GetRangeToEndpointMap(ctx, testCluster(), "ks"); err != nil { // cached
		t.Fatal(err)
	}
	fx.factory.err = boom
	if _, err := fx.f.GetRangesForLocalEndpoint(ctx, testCluster(), "ks"); !errors.Is(err, boom) {
		t.Errorf("connection error: %v", err)
	}
}

// ---- pass-through methods ----

func TestClusterFacade_PassThrough(t *testing.T) {
	status := view.NodesStatus{EndpointStates: []view.GossipInfo{{SourceNode: "127.0.0.1"}}}
	proxy := &scriptedProxy{
		host:            "127.0.0.1",
		untranslated:    "127.0.0.1",
		clusterName:     "Test Cluster",
		partitioner:     "org.apache.cassandra.dht.Murmur3Partitioner",
		liveNodes:       []string{"127.0.0.1", "127.0.0.2"},
		nodesStatus:     status,
		tokens:          []*big.Int{big.NewInt(-3), big.NewInt(4)},
		tablesByKs:      map[string][]string{"ks": {"t"}},
		keyspaces:       []string{"ks", "system"},
		hostIDs:         map[string]string{"127.0.0.1": "id1"},
		localEndpoint:   "127.0.0.1",
		datacenters:     map[string]string{"127.0.0.1": "dc1", "127.0.0.2": "dc2"},
		tokenToEndpoint: map[string]string{"4": "127.0.0.2", "-3": "127.0.0.2"},
	}
	fx := newFixture(config.DatacenterAvailabilityAll, proxy)
	ctx := context.Background()
	c := testCluster()
	node := core.Node{ClusterName: "test", Hostname: "127.0.0.1"}
	check := func(name string, got, want any, err error) {
		t.Helper()
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s = %v, %v; want %v", name, got, err, want)
		}
	}
	v1, err := fx.f.GetClusterName(ctx, c, []string{"127.0.0.1"})
	check("GetClusterName", v1, "Test Cluster", err)
	v2, err := fx.f.GetClusterNameForNode(ctx, node)
	check("GetClusterNameForNode", v2, "Test Cluster", err)
	v3, err := fx.f.GetPartitioner(ctx, c, []string{"127.0.0.1"})
	check("GetPartitioner", v3, proxy.partitioner, err)
	v4, err := fx.f.GetLiveNodes(ctx, c)
	check("GetLiveNodes", v4, proxy.liveNodes, err)
	v5, err := fx.f.GetLiveNodesEndpoints(ctx, c, []string{"127.0.0.2"})
	check("GetLiveNodesEndpoints", v5, proxy.liveNodes, err)
	v6, err := fx.f.GetNodesStatus(ctx, c)
	check("GetNodesStatus", v6, status, err)
	v7, err := fx.f.GetTokens(ctx, c)
	check("GetTokens", v7, proxy.tokens, err)
	v8, err := fx.f.ListTablesByKeyspace(ctx, c)
	check("ListTablesByKeyspace", v8, proxy.tablesByKs, err)
	v9, err := fx.f.GetKeyspaces(ctx, c)
	check("GetKeyspaces", v9, proxy.keyspaces, err)
	v10, err := fx.f.GetEndpointToHostID(ctx, c)
	check("GetEndpointToHostID", v10, proxy.hostIDs, err)
	v11, err := fx.f.GetDatacenter(ctx, c, "127.0.0.2")
	check("GetDatacenter", v11, "dc2", err)
	v12, err := fx.f.GetDatacenterForNode(ctx, node)
	check("GetDatacenterForNode", v12, "dc1", err)
	v13, err := fx.f.GetLocalEndpoint(ctx, node)
	check("GetLocalEndpoint", v13, "127.0.0.1", err)
	v14, err := fx.f.GetTokensByNode(ctx, c)
	check("GetTokensByNode", v14, map[string][]string{"127.0.0.2": {"-3", "4"}}, err)
	if fx.f.SnitchInfo() == nil {
		t.Error("SnitchInfo is nil")
	}
}

func TestClusterFacade_PassThroughErrors(t *testing.T) {
	boom := errors.New("boom")
	fx := newFixture(config.DatacenterAvailabilityAll, &scriptedProxy{partitionerErr: boom, liveNodesErr: boom})
	ctx := context.Background()
	c := testCluster()
	if _, err := fx.f.GetPartitioner(ctx, c, c.SeedHosts); !errors.Is(err, boom) {
		t.Errorf("GetPartitioner err = %v", err)
	}
	if _, err := fx.f.GetLiveNodes(ctx, c); !errors.Is(err, boom) {
		t.Errorf("GetLiveNodes err = %v", err)
	}
	if _, err := fx.f.GetTokensByNode(ctx, c); err == nil {
		t.Error("GetTokensByNode with a nil token map: want error")
	}
	fx.factory.err = boom
	node := core.Node{ClusterName: "test", Hostname: "h"}
	calls := map[string]func() error{
		"GetClusterName":         func() error { _, err := fx.f.GetClusterName(ctx, c, c.SeedHosts); return err },
		"GetClusterNameForNode":  func() error { _, err := fx.f.GetClusterNameForNode(ctx, node); return err },
		"GetPartitioner":         func() error { _, err := fx.f.GetPartitioner(ctx, c, c.SeedHosts); return err },
		"GetLiveNodesEndpoints":  func() error { _, err := fx.f.GetLiveNodesEndpoints(ctx, c, c.SeedHosts); return err },
		"GetNodesStatus":         func() error { _, err := fx.f.GetNodesStatus(ctx, c); return err },
		"GetTokens":              func() error { _, err := fx.f.GetTokens(ctx, c); return err },
		"ListTablesByKeyspace":   func() error { _, err := fx.f.ListTablesByKeyspace(ctx, c); return err },
		"GetKeyspaces":           func() error { _, err := fx.f.GetKeyspaces(ctx, c); return err },
		"GetEndpointToHostID":    func() error { _, err := fx.f.GetEndpointToHostID(ctx, c); return err },
		"GetDatacenter":          func() error { _, err := fx.f.GetDatacenter(ctx, c, "h"); return err },
		"GetDatacenterForNode":   func() error { _, err := fx.f.GetDatacenterForNode(ctx, node); return err },
		"GetLocalEndpoint":       func() error { _, err := fx.f.GetLocalEndpoint(ctx, node); return err },
		"GetTokensByNode":        func() error { _, err := fx.f.GetTokensByNode(ctx, c); return err },
		"ListCompactionStatsDir": func() error { _, err := fx.f.ListCompactionStatsDirect(ctx, node); return err },
		"CollectPercentRepaired": func() error { _, err := fx.f.CollectPercentRepairedMetrics(ctx, node, "ks"); return err },
	}
	for name, call := range calls {
		if err := call(); !errors.Is(err, boom) {
			t.Errorf("%s err = %v; want the connect error", name, err)
		}
	}
}

func TestClusterFacade_DatacenterCachedAcrossCalls(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, &scriptedProxy{datacenters: map[string]string{"h": "dc1"}})
	ctx := context.Background()
	for range 3 {
		if dc, err := fx.f.GetDatacenter(ctx, testCluster(), "h"); err != nil || dc != "dc1" {
			t.Fatalf("GetDatacenter = %q, %v", dc, err)
		}
	}
	if n := fx.proxy.callCount("GetDatacenter"); n != 1 {
		t.Fatalf("proxy calls = %d; want 1", n)
	}
	if _, err := fx.f.GetDatacenter(ctx, testCluster(), "unknown"); err == nil {
		t.Fatal("unknown host: want error")
	}
}

// ---- compactions ----

func compactionMap(completed, total string) map[string]string {
	return map[string]string{
		"compactionId": "id1", "keyspace": "ks", "columnfamily": "t",
		"completed": completed, "total": total, "unit": "bytes", "taskType": "Validation",
	}
}

func TestClusterFacade_ListActiveCompactionsDirect(t *testing.T) {
	proxy := &scriptedProxy{
		host:        "10.0.0.1",
		datacenters: map[string]string{"10.0.0.1": "dc1"},
		pending:     3,
		compactions: []map[string]string{compactionMap("64", "128")},
	}
	fx := newFixture(config.DatacenterAvailabilityLocal, proxy, "dc1")
	node := core.Node{ClusterName: "test", Hostname: "10.0.0.1"}
	got, err := fx.f.ListActiveCompactions(context.Background(), testCluster(), node)
	if err != nil {
		t.Fatal(err)
	}
	three := 3
	want := core.CompactionStats{
		PendingCompactions: &three,
		ActiveCompactions: []core.Compaction{{
			ID: "id1", Type: "Validation", Keyspace: "ks", Table: "t", Progress: 64, Total: 128, Unit: "bytes",
		}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if last := fx.factory.lastConnect(); !reflect.DeepEqual(last, []core.Node{node}) {
		t.Fatalf("connected to %v; want the node", last)
	}
}

func TestClusterFacade_ListCompactionStatsDirectNoCompactions(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, &scriptedProxy{pending: 0})
	got, err := fx.f.ListCompactionStatsDirect(context.Background(), core.Node{Hostname: "h"})
	if err != nil || got.PendingCompactions == nil || *got.PendingCompactions != 0 || got.ActiveCompactions == nil || len(got.ActiveCompactions) != 0 {
		t.Fatalf("got %+v, %v; want 0 pending and an empty list", got, err)
	}
}

func TestClusterFacade_PendingCompactionsErrorIsMinusOne(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, &scriptedProxy{pendingErr: errors.New("boom")})
	got, err := fx.f.ListCompactionStatsDirect(context.Background(), core.Node{Hostname: "h"})
	if err != nil || got.PendingCompactions == nil || *got.PendingCompactions != -1 {
		t.Fatalf("got %+v, %v; want pending -1", got, err)
	}
}

func TestClusterFacade_MalformedCompactionIsError(t *testing.T) {
	for _, m := range []map[string]string{compactionMap("x", "1"), compactionMap("1", "")} {
		fx := newFixture(config.DatacenterAvailabilityAll, &scriptedProxy{compactions: []map[string]string{m}})
		if _, err := fx.f.ListCompactionStatsDirect(context.Background(), core.Node{Hostname: "h"}); err == nil {
			t.Fatalf("%v: want error", m)
		}
	}
}

func TestClusterFacade_ListActiveCompactionsInaccessibleDC(t *testing.T) {
	proxy := &scriptedProxy{datacenters: map[string]string{"10.0.0.2": "dc2"}}
	fx := newFixture(config.DatacenterAvailabilityLocal, proxy, "dc1")
	_, err := fx.f.ListActiveCompactions(context.Background(), testCluster(), core.Node{ClusterName: "test", Hostname: "10.0.0.2"})
	if err == nil || err.Error() != "node 10.0.0.2 in DC dc2 is not accessible through the management API" {
		t.Fatalf("err = %v", err)
	}
	if proxy.callCount("GetCompactions") != 0 {
		t.Fatal("compactions read from an inaccessible node")
	}
}

func TestClusterFacade_ListActiveCompactionsDatacenterError(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, &scriptedProxy{datacenters: map[string]string{}})
	if _, err := fx.f.ListActiveCompactions(context.Background(), testCluster(), core.Node{Hostname: "h"}); err == nil {
		t.Fatal("want error")
	}
}

// ---- percent repaired ----

type fakeMetricsProxy struct {
	MetricsProxy
	keyspace string
	metrics  []GenericMetric
	err      error
}

func (m *fakeMetricsProxy) CollectPercentRepairedMetrics(_ context.Context, keyspace string) ([]GenericMetric, error) {
	m.keyspace = keyspace
	return m.metrics, m.err
}

type metricsCapableProxy struct {
	*scriptedProxy
	mp   *fakeMetricsProxy
	node core.Node
}

func (p *metricsCapableProxy) MetricsProxy(node core.Node) MetricsProxy {
	p.node = node
	return p.mp
}

func TestClusterFacade_CollectPercentRepairedMetrics(t *testing.T) {
	metrics := []GenericMetric{{MetricScope: "t1", Value: 42}}
	mcp := &metricsCapableProxy{scriptedProxy: &scriptedProxy{}, mp: &fakeMetricsProxy{metrics: metrics}}
	factory := &fakeFactory{proxy: mcp}
	f := NewClusterFacade(ClusterFacadeConfig{DatacenterAvailability: config.DatacenterAvailabilityAll}, factory, &recordingClusterDAO{}, nil)
	node := core.Node{ClusterName: "test", Hostname: "h"}
	got, err := f.CollectPercentRepairedMetrics(context.Background(), node, "ks")
	if err != nil || !reflect.DeepEqual(got, metrics) {
		t.Fatalf("got %v, %v", got, err)
	}
	if mcp.node != node || mcp.mp.keyspace != "ks" {
		t.Fatalf("metrics proxy for %v, keyspace %q", mcp.node, mcp.mp.keyspace)
	}
}

func TestClusterFacade_CollectPercentRepairedMetricsError(t *testing.T) {
	boom := errors.New("boom")
	mcp := &metricsCapableProxy{scriptedProxy: &scriptedProxy{}, mp: &fakeMetricsProxy{err: boom}}
	f := NewClusterFacade(ClusterFacadeConfig{}, &fakeFactory{proxy: mcp}, &recordingClusterDAO{}, nil)
	if _, err := f.CollectPercentRepairedMetrics(context.Background(), core.Node{Hostname: "h"}, "ks"); !errors.Is(err, boom) {
		t.Fatalf("err = %v; want boom", err)
	}
}

func TestClusterFacade_CollectPercentRepairedMetricsUnknownProxy(t *testing.T) {
	fx := newFixture(config.DatacenterAvailabilityAll, nil)
	_, err := fx.f.CollectPercentRepairedMetrics(context.Background(), core.Node{Hostname: "h"}, "ks")
	if err == nil || !strings.Contains(err.Error(), "Unknown ICassandraManagementProxy implementation") {
		t.Fatalf("err = %v", err)
	}
}

func TestClusterFacade_SetAsyncRunsUpdatesWithTheGivenRunner(t *testing.T) {
	dao := &recordingClusterDAO{}
	f := NewClusterFacade(ClusterFacadeConfig{DatacenterAvailability: config.DatacenterAvailabilityAll},
		&fakeFactory{proxy: &scriptedProxy{}}, dao, testutil.NewFakeClock(localNoon))
	f.SetAsync(func(fn func()) { fn() })
	c := testCluster()
	c.LastContact = utcDate(2026, 12, 1)
	_, _ = f.Connect(context.Background(), c)
	if got := dao.recorded(); len(got) != 1 {
		t.Fatalf("updates right after Connect = %v; want one (synchronous)", got)
	}
}

func TestClusterFacade_SetAsyncNilRestoresTheWorker(t *testing.T) {
	dao := &recordingClusterDAO{done: make(chan struct{}, 1)}
	f := NewClusterFacade(ClusterFacadeConfig{DatacenterAvailability: config.DatacenterAvailabilityAll},
		&fakeFactory{proxy: &scriptedProxy{}}, dao, testutil.NewFakeClock(localNoon))
	f.SetAsync(func(func()) { t.Error("replaced runner was used") })
	f.SetAsync(nil)
	c := testCluster()
	c.LastContact = utcDate(2026, 12, 1)
	_, _ = f.Connect(context.Background(), c)
	select {
	case <-dao.done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not run the update")
	}
}
