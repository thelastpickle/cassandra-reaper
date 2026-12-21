package httpproxy

// Port of HttpCassandraManagementProxyTest's cases for the topology and schema reads. Where Java
// mocks DefaultApi to return an object, the fake server serves that object as JSON; where Java
// mocks an ApiException, it answers 500. Then the plan's review-focus cases and every method
// against the payloads recorded from a real Management API (testdata/RECORDING.md).

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management/mgmtapi"
)

// The request keys the fake server knows.
const (
	reqEndpoints   = "GET /api/v0/metadata/endpoints"
	reqKeyspaces   = "GET /api/v0/ops/keyspace?keyspaceName="
	reqRelease     = "GET /api/v0/metadata/versions/release"
	reqCompactions = "GET /api/v1/ops/tables/compactions"
	reqDeleteRep   = "DELETE /api/v2/repairs"
)

func reqTablesV0(ks string) string { return "GET /api/v0/ops/tables?keyspaceName=" + ks }
func reqTablesV1(ks string) string { return "GET /api/v1/ops/tables?keyspaceName=" + ks }
func reqRangeToEndpoint(ks string) string {
	return "GET /api/v2/tokens/rangetoendpoint?keyspaceName=" + ks
}

type response struct {
	status      int
	contentType string
	body        []byte
}

// fakeAPI is an httptest.Server answering "METHOD path?query" keys with canned responses and
// recording every request, so tests can assert on interactions as the Java tests do with verify.
type fakeAPI struct {
	t      *testing.T
	srv    *httptest.Server
	mu     sync.Mutex
	routes map[string]response
	calls  []string
}

func newFakeAPI(t *testing.T) *fakeAPI {
	t.Helper()
	f := &fakeAPI{t: t, routes: map[string]response{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeAPI) serve(w http.ResponseWriter, r *http.Request) {
	key := r.Method + " " + r.URL.Path
	if r.URL.RawQuery != "" {
		key += "?" + r.URL.RawQuery
	}
	f.mu.Lock()
	f.calls = append(f.calls, key)
	resp, ok := f.routes[key]
	f.mu.Unlock()
	if !ok {
		f.t.Errorf("unexpected request %q", key)
		http.NotFound(w, r)
		return
	}
	if resp.contentType != "" {
		w.Header().Set("Content-Type", resp.contentType)
	}
	w.WriteHeader(resp.status)
	_, _ = w.Write(resp.body)
}

// json serves v as a 200 JSON response to key.
func (f *fakeAPI) json(key string, v any) {
	f.t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		f.t.Fatal(err)
	}
	f.routes[key] = response{status: http.StatusOK, contentType: "application/json", body: b}
}

// endpointStates serves entity as the endpoint states.
func (f *fakeAPI) endpointStates(entity ...map[string]string) {
	if entity == nil {
		entity = []map[string]string{}
	}
	f.json(reqEndpoints, map[string]any{"entity": entity})
}

// fail answers key with a 500, Java's ApiException.
func (f *fakeAPI) fail(key string) {
	f.routes[key] = response{status: http.StatusInternalServerError, contentType: "text/plain", body: []byte("doh!")}
}

func (f *fakeAPI) file(key, name, contentType string) {
	f.t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		f.t.Fatal(err)
	}
	f.routes[key] = response{status: http.StatusOK, contentType: contentType, body: b}
}

// recordedHTTP serves a response recorded with curl -si (status line, headers, body).
func (f *fakeAPI) recordedHTTP(key, name string) {
	f.t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		f.t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(b)), nil)
	if err != nil {
		f.t.Fatal(err)
	}
	defer resp.Body.Close() //nolint:errcheck // body of an in-memory response
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		f.t.Fatal(err)
	}
	f.routes[key] = response{status: resp.StatusCode, contentType: resp.Header.Get("Content-Type"), body: body}
}

// verifyCalls is Mockito's verify(...) followed by verifyNoMoreInteractions, ignoring order.
func (f *fakeAPI) verifyCalls(want ...string) {
	f.t.Helper()
	f.mu.Lock()
	got := slices.Clone(f.calls)
	f.mu.Unlock()
	slices.Sort(got)
	want = slices.Clone(want)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		f.t.Errorf("requests = %q, want %q", got, want)
	}
}

func (f *fakeAPI) client() *mgmtapi.APIClient {
	f.t.Helper()
	c, err := mgmtapi.NewClient(f.srv.URL, f.srv.Client())
	if err != nil {
		f.t.Fatal(err)
	}
	return c
}

// mockProxy is HttpCassandraManagementProxyTest.mockProxy: host "localhost".
func (f *fakeAPI) mockProxy() *Proxy {
	return New("localhost", f.client(), nil)
}

type fakeMetrics struct {
	metrics []management.GenericMetric
	err     error
}

func (m fakeMetrics) CollectTpPendingTasks(context.Context) ([]management.GenericMetric, error) {
	return m.metrics, m.err
}

func bigInts(t *testing.T, s ...string) []*big.Int {
	t.Helper()
	out := make([]*big.Int, 0, len(s))
	for _, v := range s {
		n, ok := new(big.Int).SetString(v, 10)
		if !ok {
			t.Fatalf("bad token %q", v)
		}
		out = append(out, n)
	}
	return out
}

func equalBigInts(a, b []*big.Int) bool {
	return slices.EqualFunc(a, b, func(x, y *big.Int) bool { return x.Cmp(y) == 0 })
}

var ctx = context.Background()

// ---- Ported Java cases ----

func TestHttpCassandraManagementProxy_testGetKeyspaces(t *testing.T) {
	f := newFakeAPI(t)
	f.json(reqKeyspaces, []string{"ks1", "ks2", "ks3"})

	keyspaces := f.mockProxy().GetKeyspaces(ctx)

	if want := []string{"ks1", "ks2", "ks3"}; !slices.Equal(keyspaces, want) {
		t.Errorf("keyspaces = %v, want %v", keyspaces, want)
	}
	f.verifyCalls(reqKeyspaces)
}

func TestHttpCassandraManagementProxy_testGetTablesForKeyspace(t *testing.T) {
	f := newFakeAPI(t)
	f.json(reqTablesV1("ks"), []map[string]any{
		{"name": "tbl1", "compaction": map[string]string{"class": "Compaction1"}},
		{"name": "tbl2", "compaction": map[string]string{"class": "Compaction2"}},
		{"name": "tbl3", "compaction": map[string]string{"class": "Compaction3"}},
	})

	tables, err := f.mockProxy().GetTablesForKeyspace(ctx, "ks")
	if err != nil {
		t.Fatal(err)
	}

	want := []core.Table{
		core.NewTable("tbl1", "Compaction1"),
		core.NewTable("tbl2", "Compaction2"),
		core.NewTable("tbl3", "Compaction3"),
	}
	if !slices.Equal(tables, want) {
		t.Errorf("tables = %v, want %v", tables, want)
	}
	f.verifyCalls(reqTablesV1("ks"))
}

func TestHttpCassandraManagementProxy_testCancelAllRepairs(t *testing.T) {
	f := newFakeAPI(t)
	f.routes[reqDeleteRep] = response{status: http.StatusAccepted}

	f.mockProxy().CancelAllRepairs(ctx)

	f.verifyCalls(reqDeleteRep)
}

// Java has no HttpCassandraManagementProxyTest case for clearSnapshot: the request carries the
// snapshot name and every keyspace as repeated query parameters, and an ApiException (500) is an
// error (Java's IOException).
func TestProxy_ClearSnapshot(t *testing.T) {
	const req = "DELETE /api/v0/ops/node/snapshots?keyspaces=ks1&keyspaces=ks2&snapshotNames=snap"
	f := newFakeAPI(t)
	f.routes[req] = response{status: http.StatusOK, contentType: "text/plain", body: []byte("OK")}

	if err := f.mockProxy().ClearSnapshot(ctx, "snap", "ks1", "ks2"); err != nil {
		t.Fatalf("ClearSnapshot = %v", err)
	}
	f.verifyCalls(req)

	f = newFakeAPI(t)
	const req1 = "DELETE /api/v0/ops/node/snapshots?keyspaces=reaper&snapshotNames=snap"
	f.fail(req1)
	if err := f.mockProxy().ClearSnapshot(ctx, "snap", "reaper"); err == nil {
		t.Fatal("ClearSnapshot on a 500 returned no error")
	}
	f.verifyCalls(req1)
}

func TestHttpCassandraManagementProxy_testForceKeyspaceCompaction(t *testing.T) {
	t.Skip("dropped: forced compaction (forceKeyspaceCompaction is not in the Go interface)")
}

func TestHttpCassandraManagementProxy_testConvertSnapshots(t *testing.T) {
	t.Skip("dropped: snapshots")
}

func TestHttpCassandraManagementProxy_testGetCompactions(t *testing.T) {
	f := newFakeAPI(t)
	f.json(reqCompactions, []map[string]any{
		{"compactionId": "c1", "keyspace": "ks1", "columnfamily": "tbl1", "sstables": "sst1, sst2"},
		{"compactionId": "c2", "keyspace": "ks2", "columnfamily": "tbl2", "sstables": "sst3, sst4"},
	})

	compactions := f.mockProxy().GetCompactions(ctx)

	want := []map[string]string{
		{"compactionId": "c1", "keyspace": "ks1", "columnfamily": "tbl1", "sstables": "sst1, sst2"},
		{"compactionId": "c2", "keyspace": "ks2", "columnfamily": "tbl2", "sstables": "sst3, sst4"},
	}
	if !reflect.DeepEqual(compactions, want) {
		t.Errorf("compactions = %v, want %v", compactions, want)
	}
	f.verifyCalls(reqCompactions)
}

// Compactions.asMap on every field: numbers as Long.toString, absent fields left out.
func TestHttpCassandraManagementProxy_getCompactionsAllFields(t *testing.T) {
	f := newFakeAPI(t)
	f.json(reqCompactions, []map[string]any{{
		"columnfamily": "t", "compactionId": "c", "completed": 12, "description": "d", "id": "i",
		"keyspace": "k", "operationId": "o", "operationType": "Compaction", "sstables": "s",
		"targetDirectory": "/x", "taskType": "Compaction", "total": 9000000000, "unit": "bytes",
	}, {}})

	compactions := f.mockProxy().GetCompactions(ctx)

	want := []map[string]string{{
		"columnfamily": "t", "compactionId": "c", "completed": "12", "description": "d", "id": "i",
		"keyspace": "k", "operationId": "o", "operationType": "Compaction", "sstables": "s",
		"targetDirectory": "/x", "taskType": "Compaction", "total": "9000000000", "unit": "bytes",
	}, {}}
	if !reflect.DeepEqual(compactions, want) {
		t.Errorf("compactions = %v, want %v", compactions, want)
	}
}

func TestHttpCassandraManagementProxy_testGetNodesStatus(t *testing.T) {
	f := newFakeAPI(t)
	// Only mocking minimal data here; for more detailed coverage, see NodesStatus' own unit tests.
	f.endpointStates(map[string]string{"DC": "dc1", "RACK": "rack1", "ENDPOINT_IP": "10.0.0.1"})

	nodesStatus, err := f.mockProxy().GetNodesStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gossipInfo := nodesStatus.EndpointStates[0]

	if gossipInfo.SourceNode != "localhost" { // from address provided in mockProxy()
		t.Errorf("sourceNode = %q", gossipInfo.SourceNode)
	}
	if !slices.Equal(gossipInfo.EndpointNames, []string{"10.0.0.1"}) {
		t.Errorf("endpointNames = %v", gossipInfo.EndpointNames)
	}
	rack := gossipInfo.Endpoints["dc1"]["rack1"]
	if len(rack) != 1 || rack[0].Endpoint != "10.0.0.1" {
		t.Errorf("dc1/rack1 = %+v", rack)
	}
	f.verifyCalls(reqEndpoints)
}

func TestHttpCassandraManagementProxy_testListTablesByKeyspace(t *testing.T) {
	f := newFakeAPI(t)
	f.json(reqKeyspaces, []string{"ks1", "ks2"})
	f.json(reqTablesV0("ks1"), []string{"table1", "table2"})
	f.json(reqTablesV0("ks2"), []string{"table3", "table4"})

	tablesByKeyspace, err := f.mockProxy().ListTablesByKeyspace(ctx)
	if err != nil {
		t.Fatal(err)
	}

	f.verifyCalls(reqKeyspaces, reqTablesV0("ks1"), reqTablesV0("ks2"))
	want := map[string][]string{"ks1": {"table1", "table2"}, "ks2": {"table3", "table4"}}
	if !reflect.DeepEqual(tablesByKeyspace, want) {
		t.Errorf("tablesByKeyspace = %v, want %v", tablesByKeyspace, want)
	}
}

func TestHttpCassandraManagementProxy_testListTablesByKeyspacePartialFailure(t *testing.T) {
	f := newFakeAPI(t)
	f.json(reqKeyspaces, []string{"ks1", "ks2"})
	f.fail(reqTablesV0("ks1"))
	f.json(reqTablesV0("ks2"), []string{"table3", "table4"})

	got, err := f.mockProxy().ListTablesByKeyspace(ctx)

	if err == nil {
		t.Fatalf("ListTablesByKeyspace = %v, nil; want error (Java ReaperException)", got)
	}
	if got != nil {
		t.Errorf("partial map %v returned with the error", got)
	}
}

func TestHttpCassandraManagementProxy_testListTablesByKeyspaceFailure(t *testing.T) {
	f := newFakeAPI(t)
	f.fail(reqKeyspaces)

	if got, err := f.mockProxy().ListTablesByKeyspace(ctx); err == nil {
		t.Fatalf("ListTablesByKeyspace = %v, nil; want error (Java ReaperException)", got)
	}
}

func TestHttpCassandraManagementProxy_testGetPartitioner(t *testing.T) {
	f := newFakeAPI(t)
	f.endpointStates(map[string]string{"PARTITIONER": "org.apache.cassandra.dht.Murmur3Partitioner"})

	partitioner, err := f.mockProxy().GetPartitioner(ctx)
	if err != nil {
		t.Fatal(err)
	}

	f.verifyCalls(reqEndpoints)
	if partitioner != "org.apache.cassandra.dht.Murmur3Partitioner" {
		t.Errorf("Partitioner didn't match the expected value: %q", partitioner)
	}
}

func TestHttpCassandraManagementProxy_testGetPartitionerNoEntity(t *testing.T) {
	f := newFakeAPI(t)
	f.endpointStates()

	if p, err := f.mockProxy().GetPartitioner(ctx); err == nil {
		t.Fatalf("GetPartitioner = %q, nil; want error (Java ReaperException)", p)
	}
}

func TestHttpCassandraManagementProxy_testGetPartitionerException(t *testing.T) {
	f := newFakeAPI(t)
	f.fail(reqEndpoints)

	if p, err := f.mockProxy().GetPartitioner(ctx); err == nil {
		t.Fatalf("GetPartitioner = %q, nil; want error (Java ReaperException)", p)
	}
}

func TestHttpCassandraManagementProxy_testGetTokens(t *testing.T) {
	f := newFakeAPI(t)
	f.endpointStates(
		map[string]string{"TOKENS": "1,2,3,4", "IS_LOCAL": "true"},
		map[string]string{"TOKENS": "5,6,7,8", "IS_LOCAL": "false"},
		map[string]string{"TOKENS": "null", "IS_LOCAL": "false"},
		map[string]string{"IS_LOCAL": "false"},
	)

	got := f.mockProxy().GetTokens(ctx)

	if want := bigInts(t, "1", "2", "3", "4", "5", "6", "7", "8"); !equalBigInts(got, want) {
		t.Errorf("tokens = %v, want %v", got, want)
	}
}

func TestHttpCassandraManagementProxy_getEndpointToHostId(t *testing.T) {
	f := newFakeAPI(t)
	f.endpointStates(
		map[string]string{"ENDPOINT_IP": "127.0.0.1", "HOST_ID": "fakehostID1"},
		map[string]string{"ENDPOINT_IP": "127.0.0.2", "HOST_ID": "fakehostID2"},
	)

	got := f.mockProxy().GetEndpointToHostID(ctx)

	if want := map[string]string{"127.0.0.1": "fakehostID1", "127.0.0.2": "fakehostID2"}; !reflect.DeepEqual(got, want) {
		t.Errorf("endpointToHostId = %v, want %v", got, want)
	}
}

func TestHttpCassandraManagementProxy_testGetLocalEndpoint(t *testing.T) {
	f := newFakeAPI(t)
	f.endpointStates(
		map[string]string{"ENDPOINT_IP": "10.0.0.1", "IS_LOCAL": "false"},
		map[string]string{"ENDPOINT_IP": "10.0.0.2", "IS_LOCAL": "true"},
	)

	localEndpoint, err := f.mockProxy().GetLocalEndpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if localEndpoint != "10.0.0.2" {
		t.Errorf("localEndpoint = %q", localEndpoint)
	}
	f.verifyCalls(reqEndpoints)
}

func TestHttpCassandraManagementProxy_testGetUntranslatedHost(t *testing.T) {
	f := newFakeAPI(t)
	f.endpointStates(
		map[string]string{"ENDPOINT_IP": "10.0.0.1", "IS_LOCAL": "false"},
		map[string]string{"ENDPOINT_IP": "10.0.0.2", "IS_LOCAL": "true"},
	)

	untranslatedHost, err := f.mockProxy().GetUntranslatedHost(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if untranslatedHost != "10.0.0.2" {
		t.Errorf("untranslatedHost = %q", untranslatedHost)
	}
	f.verifyCalls(reqEndpoints)
}

func TestHttpCassandraManagementProxy_testGetDatacenter(t *testing.T) {
	f := newFakeAPI(t)
	f.endpointStates(
		map[string]string{"ENDPOINT_IP": "10.0.0.1", "DC": "mydc1"},
		map[string]string{"ENDPOINT_IP": "10.0.0.2", "DC": "mydc2"},
	)

	datacenter, err := f.mockProxy().GetDatacenter(ctx, "10.0.0.2")
	if err != nil {
		t.Fatal(err)
	}

	if datacenter != "mydc2" {
		t.Errorf("datacenter = %q", datacenter)
	}
	f.verifyCalls(reqEndpoints)
}

func TestHttpCassandraManagementProxy_testGetTokenToEndpointMap(t *testing.T) {
	f := newFakeAPI(t)
	f.endpointStates(
		map[string]string{"ENDPOINT_IP": "10.0.0.1", "TOKENS": "1,2"},
		map[string]string{"ENDPOINT_IP": "10.0.0.2", "TOKENS": "3,4"},
	)

	got := f.mockProxy().GetTokenToEndpointMap(ctx)

	want := map[string]string{"1": "10.0.0.1", "2": "10.0.0.1", "3": "10.0.0.2", "4": "10.0.0.2"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("tokenToEndpoint = %v, want %v", got, want)
	}
	f.verifyCalls(reqEndpoints)
}

func TestHttpCassandraManagementProxy_testGetEndpointToHostId(t *testing.T) {
	f := newFakeAPI(t)
	f.endpointStates(
		map[string]string{"ENDPOINT_IP": "10.0.0.1", "HOST_ID": "1"},
		map[string]string{"ENDPOINT_IP": "10.0.0.2", "HOST_ID": "2"},
	)

	got := f.mockProxy().GetEndpointToHostID(ctx)

	if want := map[string]string{"10.0.0.1": "1", "10.0.0.2": "2"}; !reflect.DeepEqual(got, want) {
		t.Errorf("endpointToHostId = %v, want %v", got, want)
	}
	f.verifyCalls(reqEndpoints)
}

func threadPoolMetric(scope string, value float64) management.GenericMetric {
	return management.GenericMetric{MetricName: "PendingTasks", MetricScope: scope, Value: value}
}

func TestHttpCassandraManagementProxy_testGetPendingCompactions(t *testing.T) {
	f := newFakeAPI(t)
	metrics := fakeMetrics{metrics: []management.GenericMetric{
		threadPoolMetric("CompactionExecutor", 5),
		threadPoolMetric("TPC", 10),
		threadPoolMetric("ValidationExecutor", 10),
	}}
	proxy := New("localhost", f.client(), metrics)

	got, err := proxy.GetPendingCompactions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got != 5 {
		t.Errorf("Number of pending compactions isn't the expected value: %d", got)
	}
	f.verifyCalls()
}

func TestHttpCassandraManagementProxy_testGetPendingCompactionsNotFound(t *testing.T) {
	f := newFakeAPI(t)
	metrics := fakeMetrics{metrics: []management.GenericMetric{
		threadPoolMetric("AntiCompactionExecutor", 5),
		threadPoolMetric("TPC", 10),
		threadPoolMetric("ValidationExecutor", 10),
	}}
	proxy := New("localhost", f.client(), metrics)

	got, err := proxy.GetPendingCompactions(ctx)
	if err == nil || err.Error() != "Failed to retrieve pending compactions" {
		t.Fatalf("GetPendingCompactions = %d, %v; want Java's ReaperException message", got, err)
	}
}

func TestHttpCassandraManagementProxy_testGetPendingCompactionsFail(t *testing.T) {
	f := newFakeAPI(t)
	collectErr := errors.New("Failed to collect metrics")
	proxy := New("localhost", f.client(), fakeMetrics{err: collectErr})

	got, err := proxy.GetPendingCompactions(ctx)
	if !errors.Is(err, collectErr) {
		t.Fatalf("GetPendingCompactions = %d, %v; want the collect error wrapped", got, err)
	}
}

// Java's (int) cast truncates toward zero.
func TestHttpCassandraManagementProxy_getPendingCompactionsTruncates(t *testing.T) {
	f := newFakeAPI(t)
	proxy := New("localhost", f.client(), fakeMetrics{metrics: []management.GenericMetric{
		{MetricName: "PendingTasks", MetricScope: "CompactionExecutor", Value: 7.9},
	}})
	if got, err := proxy.GetPendingCompactions(ctx); err != nil || got != 7 {
		t.Errorf("GetPendingCompactions = %d, %v; want 7, nil", got, err)
	}
}

func TestHttpCassandraManagementProxy_testIsCoordinatorNode_WhenTokensNonNull(t *testing.T) {
	if isCoordinatorNode(map[string]string{"TOKENS": "12345"}) {
		t.Error("isCoordinatorNode = true")
	}
}

func TestHttpCassandraManagementProxy_testIsCoordinatorNode_WhenTokensNull(t *testing.T) {
	if !isCoordinatorNode(map[string]string{"TOKENS": "null"}) {
		t.Error("isCoordinatorNode = false")
	}
}

func TestHttpCassandraManagementProxy_testIsCoordinatorNode_NoTokens(t *testing.T) {
	if !isCoordinatorNode(map[string]string{"OTHER": "value"}) {
		t.Error("isCoordinatorNode = false")
	}
}

// ---- Review focus 1: Stargate / coordinator entries ----

func TestProxy_coordinatorEntries(t *testing.T) {
	f := newFakeAPI(t)
	f.endpointStates(
		map[string]string{"ENDPOINT_IP": "10.0.0.1", "TOKENS": "-5,10", "IS_ALIVE": "true", "DC": "dc1", "RACK": "r1"},
		map[string]string{"ENDPOINT_IP": "10.0.0.2", "TOKENS": "null", "IS_ALIVE": "true", "DC": "dc1", "RACK": "r1", "X10": "stargate"},
		map[string]string{"ENDPOINT_IP": "10.0.0.3", "IS_ALIVE": "true", "DC": "dc1", "RACK": "r1", "X10": "stargate"},
		map[string]string{"ENDPOINT_IP": "10.0.0.4", "TOKENS": "3", "IS_ALIVE": "TRUE", "DC": "dc1", "RACK": "r1"},
		map[string]string{"ENDPOINT_IP": "10.0.0.5", "TOKENS": "7", "IS_ALIVE": "false", "DC": "dc1", "RACK": "r1"},
		map[string]string{"ENDPOINT_IP": "10.0.0.6", "TOKENS": "8", "DC": "dc1", "RACK": "r1"},
	)
	p := f.mockProxy()

	if got, want := p.GetTokens(ctx), bigInts(t, "-5", "3", "7", "8", "10"); !equalBigInts(got, want) {
		t.Errorf("GetTokens = %v, want %v", got, want)
	}
	live, err := p.GetLiveNodes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"10.0.0.1", "10.0.0.4"}; !slices.Equal(live, want) {
		t.Errorf("GetLiveNodes = %v, want %v", live, want)
	}
	wantMap := map[string]string{"-5": "10.0.0.1", "10": "10.0.0.1", "3": "10.0.0.4", "7": "10.0.0.5", "8": "10.0.0.6"}
	if got := p.GetTokenToEndpointMap(ctx); !reflect.DeepEqual(got, wantMap) {
		t.Errorf("GetTokenToEndpointMap = %v, want %v", got, wantMap)
	}
	ns, err := p.GetNodesStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	types := map[string]view.NodeType{}
	for _, s := range ns.EndpointStates[0].Endpoints["dc1"]["r1"] {
		types[s.Endpoint] = s.Type
	}
	wantTypes := map[string]view.NodeType{
		"10.0.0.1": view.NodeTypeCassandra, "10.0.0.2": view.NodeTypeStargate, "10.0.0.3": view.NodeTypeStargate,
		"10.0.0.4": view.NodeTypeCassandra, "10.0.0.5": view.NodeTypeCassandra, "10.0.0.6": view.NodeTypeCassandra,
	}
	if !reflect.DeepEqual(types, wantTypes) {
		t.Errorf("node types = %v, want %v", types, wantTypes)
	}
}

// ---- Review focus 3: server errors ----

// failingProxies returns a proxy whose server answers 500 to everything, and one whose server is
// unreachable.
func failingProxies(t *testing.T) map[string]*Proxy {
	t.Helper()
	f := newFakeAPI(t)
	for _, k := range []string{reqEndpoints, reqKeyspaces, reqRelease, reqCompactions, reqDeleteRep,
		reqTablesV0("ks"), reqTablesV1("ks"), reqRangeToEndpoint("ks")} {
		f.fail(k)
	}
	down := httptest.NewServer(http.NotFoundHandler())
	downURL := down.URL
	down.Close()
	c, err := mgmtapi.NewClient(downURL, &http.Client{})
	if err != nil {
		t.Fatal(err)
	}
	return map[string]*Proxy{
		"500":         f.mockProxy(),
		"unreachable": New("localhost", c, nil),
	}
}

func TestProxy_serverErrors(t *testing.T) {
	for name, p := range failingProxies(t) {
		t.Run(name, func(t *testing.T) {
			// Methods that swallow the failure: zero values, no panic.
			if got := p.GetTokens(ctx); len(got) != 0 {
				t.Errorf("GetTokens = %v", got)
			}
			if got := p.GetEndpointToHostID(ctx); got == nil || len(got) != 0 {
				t.Errorf("GetEndpointToHostID = %#v, want empty map", got)
			}
			if got := p.GetClusterName(ctx); got != "" {
				t.Errorf("GetClusterName = %q", got)
			}
			if got := p.GetKeyspaces(ctx); got == nil || len(got) != 0 {
				t.Errorf("GetKeyspaces = %#v, want empty slice", got)
			}
			if got := p.GetCassandraVersion(ctx); got != "UNKNOWN" {
				t.Errorf("GetCassandraVersion = %q", got)
			}
			if got := p.GetTokenToEndpointMap(ctx); got != nil {
				t.Errorf("GetTokenToEndpointMap = %#v, want nil (Java null)", got)
			}
			if got := p.GetCompactions(ctx); got == nil || len(got) != 0 {
				t.Errorf("GetCompactions = %#v, want empty slice", got)
			}
			p.CancelAllRepairs(ctx)

			// Methods that throw in Java: an error naming the operation.
			checkErr := func(method string, err error, want string) {
				t.Helper()
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("%s error = %v, want it to contain %q", method, err, want)
				}
			}
			_, err := p.GetUntranslatedHost(ctx)
			checkErr("GetUntranslatedHost", err, "Error getting local endpoint")
			_, err = p.GetLocalEndpoint(ctx)
			checkErr("GetLocalEndpoint", err, "Error getting local endpoint")
			_, err = p.GetRangeToEndpointMap(ctx, "ks")
			checkErr("GetRangeToEndpointMap", err, "Failed to retrieve token range to endpoint mapping")
			_, err = p.GetPartitioner(ctx)
			checkErr("GetPartitioner", err, "Failed to retrieve partitioner")
			_, err = p.GetTablesForKeyspace(ctx, "ks")
			checkErr("GetTablesForKeyspace", err, "Error querying table data")
			_, err = p.ListTablesByKeyspace(ctx)
			checkErr("ListTablesByKeyspace", err, "Failed to list keyspaces")
			_, err = p.GetLiveNodes(ctx)
			checkErr("GetLiveNodes", err, "Failed to fetch live nodes")
			_, err = p.GetNodesStatus(ctx)
			checkErr("GetNodesStatus", err, "Failed to retrieve endpoint state data")
			_, err = p.GetDatacenter(ctx, "10.0.0.1")
			checkErr("GetDatacenter", err, "Failed to get Datacenter from endpoint states")
			_, err = p.GetPendingCompactions(ctx)
			checkErr("GetPendingCompactions", err, "Failed to retrieve pending compactions")
		})
	}
}

// The proxy passes ctx to the client: a cancelled context fails the call.
func TestProxy_contextIsPassed(t *testing.T) {
	f := newFakeAPI(t)
	f.json(reqKeyspaces, []string{"ks1"})
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if got := f.mockProxy().GetKeyspaces(cancelled); len(got) != 0 {
		t.Errorf("GetKeyspaces with a cancelled context = %v", got)
	}
	f.verifyCalls()
}

// ---- Review focus 4: empty entity ----

func TestProxy_emptyEntity(t *testing.T) {
	f := newFakeAPI(t)
	f.endpointStates()
	p := f.mockProxy()

	if got, err := p.GetPartitioner(ctx); err == nil {
		t.Errorf("GetPartitioner = %q, nil; want error", got)
	}
	if got := p.GetClusterName(ctx); got != "" {
		t.Errorf("GetClusterName = %q", got)
	}
	_, err := p.GetLocalEndpoint(ctx)
	if err == nil || err.Error() != "Could not find local endpoint state (IS_LOCAL=true)" {
		t.Errorf("GetLocalEndpoint error = %v", err)
	}
	if got := p.GetTokens(ctx); len(got) != 0 {
		t.Errorf("GetTokens = %v", got)
	}
	if got := p.GetTokenToEndpointMap(ctx); got == nil || len(got) != 0 {
		t.Errorf("GetTokenToEndpointMap = %#v, want empty non-nil map", got)
	}
	if got, err := p.GetLiveNodes(ctx); err != nil || got == nil || len(got) != 0 {
		t.Errorf("GetLiveNodes = %#v, %v; want empty slice", got, err)
	}
}

// ---- Other Java edge behavior ----

// An empty 200 body: Java's client returns null EndpointStates.
func TestProxy_emptyEndpointStatesBody(t *testing.T) {
	f := newFakeAPI(t)
	f.routes[reqEndpoints] = response{status: http.StatusOK, contentType: "application/json"}
	p := f.mockProxy()

	if _, err := p.GetLocalEndpoint(ctx); err == nil || err.Error() != "No endpoint state data retrieved" {
		t.Errorf("GetLocalEndpoint error = %v", err)
	}
	if got := p.GetClusterName(ctx); got != "" {
		t.Errorf("GetClusterName = %q", got)
	}
	if _, err := p.GetNodesStatus(ctx); err == nil || err.Error() != "No endpoint state data retrieved." {
		t.Errorf("GetNodesStatus error = %v", err)
	}
	if got := p.GetTokens(ctx); len(got) != 0 {
		t.Errorf("GetTokens = %v", got)
	}
	if _, err := p.GetPartitioner(ctx); err == nil {
		t.Error("GetPartitioner: no error")
	}
}

func TestProxy_getLocalEndpointMissingIP(t *testing.T) {
	f := newFakeAPI(t)
	f.endpointStates(map[string]string{"IS_LOCAL": "true"})
	_, err := f.mockProxy().GetLocalEndpoint(ctx)
	if err == nil || err.Error() != "Missing ENDPOINT_IP field in local endpoint state" {
		t.Errorf("error = %v", err)
	}
}

func TestProxy_getClusterNameMissing(t *testing.T) {
	f := newFakeAPI(t)
	f.endpointStates(map[string]string{"ENDPOINT_IP": "10.0.0.1"})
	if got := f.mockProxy().GetClusterName(ctx); got != "" {
		t.Errorf("GetClusterName = %q", got)
	}
}

// A malformed token: Java's BigInteger throws out of getTokens; Go logs and returns empty.
// getTokenToEndpointMap does not parse tokens in Java and keeps the string.
func TestProxy_malformedToken(t *testing.T) {
	f := newFakeAPI(t)
	f.endpointStates(map[string]string{"ENDPOINT_IP": "10.0.0.1", "TOKENS": "1,abc"})
	p := f.mockProxy()
	if got := p.GetTokens(ctx); got == nil || len(got) != 0 {
		t.Errorf("GetTokens = %#v, want empty slice", got)
	}
	if got, want := p.GetTokenToEndpointMap(ctx), map[string]string{"1": "10.0.0.1", "abc": "10.0.0.1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("GetTokenToEndpointMap = %v, want %v", got, want)
	}
}

// String.split(",") drops trailing empty strings.
func TestProxy_tokensTrailingComma(t *testing.T) {
	f := newFakeAPI(t)
	f.endpointStates(map[string]string{"ENDPOINT_IP": "10.0.0.1", "TOKENS": "2,1,,"})
	p := f.mockProxy()
	if got, want := p.GetTokens(ctx), bigInts(t, "1", "2"); !equalBigInts(got, want) {
		t.Errorf("GetTokens = %v, want %v", got, want)
	}
	if got, want := p.GetTokenToEndpointMap(ctx), map[string]string{"1": "10.0.0.1", "2": "10.0.0.1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("GetTokenToEndpointMap = %v, want %v", got, want)
	}
}

// Collectors.toMap throws on a missing HOST_ID or a duplicate ENDPOINT_IP; Go logs and returns
// an empty map.
func TestProxy_getEndpointToHostIDRuntimeFailures(t *testing.T) {
	for name, entity := range map[string][]map[string]string{
		"missing HOST_ID":       {{"ENDPOINT_IP": "10.0.0.1"}},
		"duplicate ENDPOINT_IP": {{"ENDPOINT_IP": "10.0.0.1", "HOST_ID": "a"}, {"ENDPOINT_IP": "10.0.0.1", "HOST_ID": "b"}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeAPI(t)
			f.endpointStates(entity...)
			if got := f.mockProxy().GetEndpointToHostID(ctx); got == nil || len(got) != 0 {
				t.Errorf("GetEndpointToHostID = %#v, want empty map", got)
			}
		})
	}
}

func TestProxy_getTablesForKeyspaceSortsAndDedupes(t *testing.T) {
	f := newFakeAPI(t)
	f.json(reqTablesV1("ks"), []map[string]any{
		{"name": "b", "compaction": map[string]string{"class": "X"}},
		{"name": "a", "compaction": map[string]string{"class": "Y"}},
		{"name": "b", "compaction": map[string]string{"class": "X"}},
		{"name": "c"},
	})
	got, err := f.mockProxy().GetTablesForKeyspace(ctx, "ks")
	if err != nil {
		t.Fatal(err)
	}
	want := []core.Table{core.NewTable("a", "Y"), core.NewTable("b", "X"), core.NewTable("c", "")}
	if !slices.Equal(got, want) {
		t.Errorf("tables = %v, want %v", got, want)
	}
}

func TestProxy_getDatacenter(t *testing.T) {
	f := newFakeAPI(t)
	f.endpointStates(
		map[string]string{"ENDPOINT_IP": "127.0.0.1", "DC": "local"},
		map[string]string{"ENDPOINT_IP": "0:0:0:0:0:0:0:1", "DC": "v6"},
		map[string]string{"ENDPOINT_IP": "10.0.0.9"},
	)
	p := f.mockProxy()
	for _, c := range []struct{ host, want string }{
		{"127.0.0.1", "local"},
		{"localhost", "local"}, // resolved; the first IPv4 address wins, as in Java
		{"::1", "v6"},
		{"[::1]", "v6"},
		{"0:0:0:0:0:0:0:1", "v6"},
		{"10.0.0.9", ""}, // DC missing: Java null
		{"10.0.0.8", ""}, // no matching ENDPOINT_IP: Java logs and returns null
	} {
		got, err := p.GetDatacenter(ctx, c.host)
		if err != nil || got != c.want {
			t.Errorf("GetDatacenter(%q) = %q, %v; want %q, nil", c.host, got, err, c.want)
		}
	}
	if got, err := p.GetDatacenter(ctx, "no-such-host.invalid"); err == nil {
		t.Errorf("GetDatacenter(unresolvable) = %q, nil; want error (Java UnknownHostException)", got)
	}
}

func TestJavaHostAddress(t *testing.T) {
	for in, want := range map[string]string{
		"10.0.0.1":               "10.0.0.1",
		"::ffff:10.0.0.1":        "10.0.0.1", // Java turns IPv4-mapped addresses into Inet4Address
		"::1":                    "0:0:0:0:0:0:0:1",
		"2001:db8::ff00:42:8329": "2001:db8:0:0:0:ff00:42:8329",
		"FE80::0A":               "fe80:0:0:0:0:0:0:a",
	} {
		if got := javaHostAddress(net.ParseIP(in)); got != want {
			t.Errorf("javaHostAddress(%s) = %q, want %q", in, got, want)
		}
	}
}

func TestProxy_isRepairRunningAndHost(t *testing.T) {
	p := newFakeAPI(t).mockProxy()
	if running, err := p.IsRepairRunning(ctx); !running || err != nil {
		t.Errorf("IsRepairRunning = %v, %v; want true, nil", running, err)
	}
	if p.GetHost() != "localhost" {
		t.Errorf("GetHost = %q", p.GetHost())
	}
}

// A duplicated range replaces the earlier one in place, as HashMap.put does.
func TestProxy_getRangeToEndpointMapDuplicateRange(t *testing.T) {
	f := newFakeAPI(t)
	f.json(reqRangeToEndpoint("ks"), map[string]any{"token_range_to_endpoints": []map[string]any{
		{"tokens": []int64{1, 2}, "endpoints": []string{"a"}},
		{"tokens": []int64{2, 3}, "endpoints": []string{"b"}},
		{"tokens": []int64{1, 2}, "endpoints": []string{"c"}},
	}})
	got, err := f.mockProxy().GetRangeToEndpointMap(ctx, "ks")
	if err != nil {
		t.Fatal(err)
	}
	want := management.RangeToEndpoints{
		{Range: []string{"1", "2"}, Endpoints: []string{"c"}},
		{Range: []string{"2", "3"}, Endpoints: []string{"b"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("GetRangeToEndpointMap = %v, want %v", got, want)
	}
}

// ---- Review focus 2: recorded payloads ----

// recorded reads a recorded JSON file with encoding/json, independently of the generated client,
// to compute expected values.
func recorded[T any](t *testing.T, name string) T {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	var v T
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestProxy_recordedPayloads(t *testing.T) {
	f := newFakeAPI(t)
	f.file(reqEndpoints, "endpoints.json", "application/json")
	f.file(reqRangeToEndpoint("reaper_test"), "rangetoendpoint_reaper_test.json", "application/json")
	f.file(reqKeyspaces, "keyspaces.json", "application/json")
	f.file(reqTablesV1("reaper_test"), "tables_v1_reaper_test.json", "application/json")
	f.file(reqRelease, "release_version.txt", "text/plain")
	f.file(reqCompactions, "compactions.json", "application/json")
	f.recordedHTTP(reqDeleteRep, "delete_repairs_v2.http")
	keyspaces := recorded[[]string](t, "keyspaces.json")
	for _, ks := range keyspaces {
		if ks == "reaper_test" {
			f.file(reqTablesV0(ks), "tables_v0_reaper_test.json", "application/json")
		} else {
			f.json(reqTablesV0(ks), []string{"t_" + ks})
		}
	}
	p := f.mockProxy()

	state := recorded[struct{ Entity []map[string]string }](t, "endpoints.json").Entity[0]
	ip := state["ENDPOINT_IP"]

	// Tokens: sorted ascending as big integers.
	var wantTokens []*big.Int
	for _, s := range strings.Split(state["TOKENS"], ",") {
		wantTokens = append(wantTokens, bigInts(t, s)...)
	}
	slices.SortFunc(wantTokens, (*big.Int).Cmp)
	tokens := p.GetTokens(ctx)
	if !equalBigInts(tokens, wantTokens) {
		t.Errorf("GetTokens = %v, want %v", tokens, wantTokens)
	}
	if len(tokens) != 16 || tokens[0].Sign() >= 0 || tokens[len(tokens)-1].Sign() <= 0 {
		t.Errorf("GetTokens = %v: want 16 tokens, negative first and positive last", tokens)
	}

	wantTokenMap := map[string]string{}
	for _, s := range strings.Split(state["TOKENS"], ",") {
		wantTokenMap[s] = ip
	}
	if got := p.GetTokenToEndpointMap(ctx); !reflect.DeepEqual(got, wantTokenMap) {
		t.Errorf("GetTokenToEndpointMap = %v, want %v", got, wantTokenMap)
	}

	rte := recorded[struct {
		TokenRangeToEndpoints []struct {
			Tokens    []json.Number `json:"tokens"`
			Endpoints []string      `json:"endpoints"`
		} `json:"token_range_to_endpoints"`
	}](t, "rangetoendpoint_reaper_test.json").TokenRangeToEndpoints
	var wantRanges management.RangeToEndpoints
	for _, e := range rte {
		var r []string
		for _, n := range e.Tokens {
			r = append(r, n.String())
		}
		wantRanges = append(wantRanges, management.RangeEndpoints{Range: r, Endpoints: e.Endpoints})
	}
	ranges, err := p.GetRangeToEndpointMap(ctx, "reaper_test")
	if err != nil || !reflect.DeepEqual(ranges, wantRanges) {
		t.Errorf("GetRangeToEndpointMap = %v, %v; want %v", ranges, err, wantRanges)
	}

	if got, err := p.GetLocalEndpoint(ctx); err != nil || got != ip || ip != "127.0.0.1" {
		t.Errorf("GetLocalEndpoint = %q, %v; want %q", got, err, ip)
	}
	if got, err := p.GetUntranslatedHost(ctx); err != nil || got != ip {
		t.Errorf("GetUntranslatedHost = %q, %v; want %q", got, err, ip)
	}
	if got, want := p.GetEndpointToHostID(ctx), map[string]string{ip: state["HOST_ID"]}; !reflect.DeepEqual(got, want) {
		t.Errorf("GetEndpointToHostID = %v, want %v", got, want)
	}
	if got, err := p.GetPartitioner(ctx); err != nil || got != "org.apache.cassandra.dht.Murmur3Partitioner" {
		t.Errorf("GetPartitioner = %q, %v", got, err)
	}
	if got := p.GetClusterName(ctx); got != "Test Cluster" {
		t.Errorf("GetClusterName = %q", got)
	}
	if got := p.GetKeyspaces(ctx); !slices.Equal(got, keyspaces) || !slices.Contains(got, "reaper_test") {
		t.Errorf("GetKeyspaces = %v, want %v", got, keyspaces)
	}

	tables, err := p.GetTablesForKeyspace(ctx, "reaper_test")
	wantTables := []core.Table{
		core.NewTable("t_stcs", "org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy"),
		core.NewTable("t_twcs", "org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy"),
	}
	if err != nil || !slices.Equal(tables, wantTables) {
		t.Errorf("GetTablesForKeyspace = %v, %v; want %v", tables, err, wantTables)
	}

	byKeyspace, err := p.ListTablesByKeyspace(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := byKeyspace["reaper_test"]; !slices.Equal(got, []string{"t_stcs", "t_twcs"}) {
		t.Errorf("ListTablesByKeyspace[reaper_test] = %v", got)
	}
	if len(byKeyspace) != len(keyspaces) {
		t.Errorf("ListTablesByKeyspace has %d keyspaces, want %d", len(byKeyspace), len(keyspaces))
	}

	if got := p.GetCassandraVersion(ctx); got != "4.1.12" {
		t.Errorf("GetCassandraVersion = %q", got)
	}
	if got, err := p.GetLiveNodes(ctx); err != nil || !slices.Equal(got, []string{ip}) {
		t.Errorf("GetLiveNodes = %v, %v", got, err)
	}

	ns, err := p.GetNodesStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	g := ns.EndpointStates[0]
	wantState := view.EndpointState{
		Endpoint: ip, HostID: state["HOST_ID"], DC: "datacenter1", Rack: "rack1", Status: "NORMAL - UP",
		Severity: 0, ReleaseVersion: "4.1.12", Tokens: state["TOKENS"], Type: view.NodeTypeCassandra,
	}
	var load float64
	if err := json.Unmarshal([]byte(state["LOAD"]), &load); err != nil {
		t.Fatal(err)
	}
	wantState.Load = load
	if rack := g.Endpoints["datacenter1"]["rack1"]; len(rack) != 1 || rack[0] != wantState {
		t.Errorf("NodesStatus endpoints = %+v, want [%+v]", g.Endpoints, wantState)
	}
	if g.SourceNode != "localhost" || g.TotalLoad != load || !slices.Equal(g.EndpointNames, []string{ip}) {
		t.Errorf("NodesStatus gossip info = %+v", g)
	}

	if got, err := p.GetDatacenter(ctx, ip); err != nil || got != "datacenter1" {
		t.Errorf("GetDatacenter = %q, %v", got, err)
	}
	if got := p.GetCompactions(ctx); got == nil || len(got) != 0 {
		t.Errorf("GetCompactions = %#v, want empty slice", got)
	}
	p.CancelAllRepairs(ctx)
	f.mu.Lock()
	deletes := slices.Index(f.calls, reqDeleteRep)
	f.mu.Unlock()
	if deletes < 0 {
		t.Error("CancelAllRepairs sent no DELETE /api/v2/repairs")
	}
	if running, err := p.IsRepairRunning(ctx); !running || err != nil {
		t.Errorf("IsRepairRunning = %v, %v", running, err)
	}
}

func TestResolveHostAddress(t *testing.T) {
	ctx := context.Background()
	// Java: InetAddress.getByName("") is the loopback address.
	if got, err := resolveHostAddress(ctx, ""); err != nil || got != "127.0.0.1" {
		t.Errorf(`resolveHostAddress("") = %q, %v; want 127.0.0.1`, got, err)
	}
	// .invalid never resolves (RFC 6761): Java's UnknownHostException, naming the host.
	const host = "no-such-host.invalid"
	if got, err := resolveHostAddress(ctx, host); err == nil || !strings.HasPrefix(err.Error(), host+": ") {
		t.Errorf("resolveHostAddress(%q) = %q, %v; want an error naming the host", host, got, err)
	}
}
