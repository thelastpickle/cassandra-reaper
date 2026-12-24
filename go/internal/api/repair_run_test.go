package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"math"
	"math/big"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/auth"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// newRepairRunResource is the resource of a resourceEnv, for the tests that call Java's
// @VisibleForTesting helpers directly.
func (e *resourceEnv) repairRunResource() *repairRunResource {
	return newRepairRunResource(e.app, e.server.root)
}

func TestRepairRunResource_testSplitStateParam(t *testing.T) {
	for _, tc := range []struct {
		param string
		want  []string
	}{
		{"RUNNING", []string{"RUNNING"}},
		{"PAUSED,RUNNING", []string{"PAUSED", "RUNNING"}},
		{"RUNNING,PAUSED,", []string{"PAUSED", "RUNNING"}},
		{",RUNNING,PAUSED,", []string{"PAUSED", "RUNNING"}},
		{"PAUSED ,RUNNING", []string{"PAUSED", "RUNNING"}},
	} {
		got, ok := splitStateParam(tc.param, true)
		if !ok || !slices.Equal(slices.Sorted(maps.Keys(got)), tc.want) {
			t.Errorf("splitStateParam(%q) = %v, %v; want %v", tc.param, got, ok, tc.want)
		}
	}
}

func TestRepairRunResource_splitStateParamGoExtra(t *testing.T) {
	if got, ok := splitStateParam("", false); !ok || len(got) != 0 {
		t.Errorf("absent: %v %v", got, ok)
	}
	// valueOf(chunk.toUpperCase()) validates; the set keeps the chunk as given.
	if got, ok := splitStateParam("running,Deleted", true); !ok || !slices.Equal(slices.Sorted(maps.Keys(got)), []string{"Deleted", "running"}) {
		t.Errorf("mixed case: %v %v", got, ok)
	}
	for _, bad := range []string{"foo", "RUNNING,foo", "NOT STARTED"} {
		if _, ok := splitStateParam(bad, true); ok {
			t.Errorf("splitStateParam(%q) accepted", bad)
		}
	}
}

func TestRepairRunResource_testGetIncrementalRepair(t *testing.T) {
	r := newResourceServer(t).repairRunResource()
	if r.getIncrementalRepair("false", true) {
		t.Error(`"false" gave true`)
	}
	if !r.getIncrementalRepair("true", true) {
		t.Error(`"true" gave false`)
	}
	if r.getIncrementalRepair("", false) {
		t.Error("absent gave true (config default is false)")
	}
}

func TestRepairRunResource_testGetSubrangeIncrementalRepair(t *testing.T) {
	r := newResourceServer(t).repairRunResource()
	if r.getSubrangeIncrementalRepair("false", true) {
		t.Error(`"false" gave true`)
	}
}

func TestRepairRunResource_testGetIntensity(t *testing.T) {
	r := newResourceServer(t).repairRunResource()
	if got := r.getIntensity("0.8", true); float32(got) != 0.8 {
		t.Errorf("getIntensity(0.8) = %v", got)
	}
	if got := r.getIntensity("", false); got != 0.9 {
		t.Errorf("default = %v, want the config's 0.9", got)
	}
}

// The values were checked against a live Java Reaper (PUT /repair_run/<unknown>/intensity/<v>:
// 404 when parseIntensity accepts, 400 with the message otherwise).
func TestRepairRunResource_parseIntensityGoExtra(t *testing.T) {
	const rangeMsg = `query parameter "intensity" must be in range (0.0, 1.0]: `
	const invalidMsg = `invalid value for query parameter "intensity": `
	for _, tc := range []struct {
		in   string
		want float64
		msg  string
	}{
		{"0.5", 0.5, ""},
		{"1e-1", 0.1, ""},
		{"0x1p-1", 0.5, ""},
		{"0.5d", 0.5, ""},
		{"0.5f", 0.5, ""},
		{"+0.5", 0.5, ""},
		{".5", 0.5, ""},
		{" 0.5 ", 0.5, ""},
		{"1", 1, ""},
		{"0", 0, rangeMsg + "0"},
		{"-0", 0, rangeMsg + "-0"},
		{"2", 0, rangeMsg + "2"},
		{"5.", 0, rangeMsg + "5."},
		{"Infinity", 0, rangeMsg + "Infinity"},
		{"1e400", 0, rangeMsg + "1e400"},
		// Deviation (decision 2026-12-16): Java's range check lets NaN through (every comparison
		// with NaN is false) and stores a NaN intensity; Go refuses it.
		{"NaN", 0, rangeMsg + "NaN"},
		{"abc", 0, invalidMsg + "abc"},
		{"inf", 0, invalidMsg + "inf"},
		{"infinity", 0, invalidMsg + "infinity"},
		{"nan", 0, invalidMsg + "nan"},
		{"1_0", 0, invalidMsg + "1_0"},
		{"0x1p-1_0", 0, invalidMsg + "0x1p-1_0"},
		{"0x1", 0, invalidMsg + "0x1"},
		{"", 0, invalidMsg},
	} {
		got, msg := parseIntensity(tc.in)
		if msg != tc.msg || (msg == "" && got != tc.want) {
			t.Errorf("parseIntensity(%q) = %v, %q; want %v, %q", tc.in, got, msg, tc.want, tc.msg)
		}
	}
}

func TestRepairRunResource_javaParseDoubleGoExtra(t *testing.T) {
	for in, want := range map[string]float64{"NaN": math.NaN(), "-NaN": math.NaN(), "-Infinity": math.Inf(-1), "+Infinity": math.Inf(1), "1e400": math.Inf(1), "0x1.8p1": 3, "1D": 1, "\t2F\n": 2} {
		got, ok := javaParseDouble(in)
		if !ok || !(got == want || math.IsNaN(got) && math.IsNaN(want)) {
			t.Errorf("javaParseDouble(%q) = %v, %v; want %v", in, got, ok, want)
		}
	}
	for _, in := range []string{"", " ", "Inf", "+inf", "NAN", "1e", "d", "0x", "0xp1", "1__0", "0b1", "1dd", "NaNd", "Infinityd"} {
		if got, ok := javaParseDouble(in); ok {
			t.Errorf("javaParseDouble(%q) = %v, want an error", in, got)
		}
	}
}

func TestParams_pathUUIDGoExtra(t *testing.T) {
	var got core.UUID
	var ok bool
	h := func(name string) capturedResponse {
		r := httptest.NewRequest("GET", "/x", nil)
		r.SetPathValue("id", name)
		rec := httptest.NewRecorder()
		got, ok = pathUUID(rec, r, "id")
		return capturedResponse{Response: rec.Result(), Body: rec.Body.Bytes()}
	}
	if resp := h("0ba57910-f95b-11f1-8eb2-f95e190d5177"); !ok || got.String() != "0ba57910-f95b-11f1-8eb2-f95e190d5177" || len(resp.Body) != 0 {
		t.Errorf("valid: %v %v %s", got, ok, resp.Body)
	}
	if resp := h("1-2-3-4-5"); !ok || got.String() != "00000001-0002-0003-0004-000000000005" || len(resp.Body) != 0 {
		t.Errorf("Java's short groups: %v %v %s", got, ok, resp.Body)
	}
	if resp := h("notauuid"); ok || resp.StatusCode != 404 || string(resp.Body) != `{"code":404,"message":"HTTP 404 Not Found"}` {
		t.Errorf("invalid: %v %d %s", ok, resp.StatusCode, resp.Body)
	}
}

// addRepairEnv is a resource server with testcluster stored and a facade whose Cassandra version
// is version (or the error versionErr).
func addRepairEnv(t *testing.T, version string, versionErr error) *resourceEnv {
	t.Helper()
	e := newResourceServer(t)
	e.addCluster(t, "testcluster", core.ClusterStateActive, "127.0.0.1")
	e.facade.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) { return version, versionErr }
	return e
}

func TestRepairRunResource_checkRequestForAddRepairGoExtra(t *testing.T) {
	const base = "clusterName=testcluster&keyspace=reaper_test&owner=me"
	for _, tc := range []struct {
		name       string
		query      string
		version    string
		versionErr error
		status     int
		msg        string
	}{
		{"ok", base, "4.1.0", nil, 0, ""},
		{"no cluster", "keyspace=k&owner=me&segmentCountPerNode=5000", "", nil, 400, "clusterName argument missing"},
		{"empty cluster", "clusterName=&keyspace=k&owner=me", "", nil, 400, "clusterName argument missing"},
		{"no keyspace", "clusterName=nope&owner=me&segmentCountPerNode=5000", "", nil, 400, "keyspace argument missing"},
		{"no owner", "clusterName=nope&keyspace=k&segmentCountPerNode=5000", "", nil, 400, "owner argument missing"},
		{"empty owner", "clusterName=nope&keyspace=k&owner=", "", nil, 400, "owner argument missing"},
		{"segments high", base + "&segmentCountPerNode=1001&repairParallelism=foo", "", nil, 400, `invalid query parameter "segmentCountPerNode", maximum value is 100000`},
		{"segments negative", base + "&segmentCountPerNode=-1", "", nil, 400, `invalid query parameter "segmentCountPerNode", maximum value is 100000`},
		{"segments bounds", base + "&segmentCountPerNode=0", "", nil, 0, ""},
		{"segments max", base + "&segmentCountPerNode=1000", "", nil, 0, ""},
		{"parallelism", base + "&repairParallelism=foo&intensity=abc", "", nil, 400, `invalid repair parallelism given "foo", must be one of: [sequential, parallel, dc_parallel]`},
		{"parallelism case", base + "&repairParallelism=datacenter_aware", "", nil, 0, ""},
		{"parallelism wire name", base + "&repairParallelism=dc_parallel", "", nil, 400, `invalid repair parallelism given "dc_parallel", must be one of: [sequential, parallel, dc_parallel]`},
		{"intensity zero", base + "&intensity=0&incrementalRepair=yes", "", nil, 400, `query parameter "intensity" must be in range (0.0, 1.0]: 0`},
		{"intensity nan", base + "&intensity=abc", "", nil, 400, `invalid value for query parameter "intensity": abc`},
		{"incremental", base + "&incrementalRepair=yes&subrangeIncrementalRepair=yes", "", nil, 400, `invalid query parameter "incrementalRepair", expecting [True,False]`},
		{"subrange", base + "&subrangeIncrementalRepair=yes&clusterName=nope", "", nil, 400, `invalid query parameter "subrangeIncrementalStr", expecting [True,False]`},
		{"unknown cluster", "clusterName=nope&keyspace=k&owner=me&datacenters=a&nodes=b", "", nil, 404, `Cluster "nope" not found`},
		{"cluster symbolic name", "clusterName=TestCluster&keyspace=k&owner=me", "", nil, 0, ""},
		{"dc and nodes", base + "&datacenters=a&nodes=b&incrementalRepair=true", "1.2.0", nil, 400, `Parameters "datacenters" and "nodes" are mutually exclusive.`},
		{"subrange old", base + "&subrangeIncrementalRepair=TRUE&incrementalRepair=true&tables=a&blacklistedTables=b", "3.11.4", nil, 400, "Subrange incremental repair does not work with Cassandra versions before 4.0.0"},
		{"subrange version error", base + "&subrangeIncrementalRepair=true", "", errors.New("down"), 500, "find version of cluster testcluster failed"},
		{"subrange version unknown", base + "&subrangeIncrementalRepair=true", "", nil, 0, ""},
		{"subrange version unparseable", base + "&subrangeIncrementalRepair=true", "x.y", nil, 404, `No cluster found with name "testcluster"`},
		{"subrange false then incremental", base + "&subrangeIncrementalRepair=false&incrementalRepair=True", "2.0.17", nil, 400, "Incremental repair does not work with Cassandra versions before 2.1"},
		{"incremental version error", base + "&incrementalRepair=true", "", errors.New("down"), 500, "find version of cluster testcluster failed"},
		{"incremental new", base + "&incrementalRepair=true", "2.1.0", nil, 0, ""},
		{"tables and blacklist", base + "&tables=a&blacklistedTables=b&force=yes", "", nil, 400, "invalid to specify a table list and a blacklist"},
		{"force", base + "&force=yes&timeout=0", "", nil, 400, `invalid query parameter "force", expecting [True,False]`},
		{"force ok", base + "&force=False", "", nil, 0, ""},
		{"timeout", base + "&timeout=0", "", nil, 400, `invalid query parameter "timeout", should be higher than 0`},
		{"timeout negative", base + "&timeout=-1", "", nil, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := addRepairEnv(t, tc.version, tc.versionErr)
			q, err := url.ParseQuery(tc.query)
			if err != nil {
				t.Fatal(err)
			}
			status, msg, err := checkRequestForAddRepair(context.Background(), e.app, q)
			if err != nil {
				t.Fatal(err)
			}
			if status != tc.status || msg != tc.msg {
				t.Errorf("got %d %q, want %d %q", status, msg, tc.status, tc.msg)
			}
		})
	}
}

func TestRepairRunResource_queryIntsGoExtra(t *testing.T) {
	for q, want := range map[string]bool{
		"":                                   true,
		"segmentCountPerNode=":               true,
		"segmentCountPerNode=%2B5&timeout=1": true,
		"segmentCountPerNode=+5":             false, // " 5"
		"segmentCountPerNode=abc":            false,
		"repairThreadCount=1.5":              false,
		"timeout=99999999999":                false,
	} {
		v, _ := url.ParseQuery(q)
		if got := queryIntsParse(v, addRepairIntParams...); got != want {
			t.Errorf("queryIntsParse(%q) = %v, want %v", q, got, want)
		}
	}
}

// The setup of RepairRunResourceTest: a cluster (RandomPartitioner, seed 127.0.0.1) whose node
// answers Cassandra 3.11.4, the tokens 0/100/200 on three nodes, keyspace rrKeyspace with the STCS
// table testTable, and a RepairManager. Config: intensity 0.5, segment timeout 30.
const (
	rrCluster  = "testcluster_abcdef"
	rrKeyspace = "testkeyspace_abcdef"
	rrOwner    = "test"
	rrSTCS     = "SizeTieredCompactionStrategy"
)

var rrThreeNodes = []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}

func newRepairRunEnv(t *testing.T) *resourceEnv {
	t.Helper()
	e := newResourceServer(t)
	e.app.Config.RepairIntensity = 0.5
	e.app.Config.HangingRepairTimeoutMins = 30
	e.addCluster(t, rrCluster, core.ClusterStateActive, "127.0.0.1")
	e.setTables(rrKeyspace, core.Table{Name: "testTable", CompactionStrategy: rrSTCS})
	f := e.facade
	f.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) { return "3.11.4", nil }
	f.GetEndpointToHostIDFn = func(context.Context, core.Cluster) (map[string]string, error) {
		return map[string]string{"node1": "127.0.0.1"}, nil
	}
	f.GetTokensFn = func(context.Context, core.Cluster) ([]*big.Int, error) {
		return []*big.Int{big.NewInt(0), big.NewInt(100), big.NewInt(200)}, nil
	}
	f.GetRangeToEndpointMapFn = func(context.Context, core.Cluster, string) (management.RangeToEndpoints, error) {
		return management.RangeToEndpoints{ // RepairRunnerTest.threeNodeClusterWithIps
			{Range: []string{"0", "100"}, Endpoints: []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}},
			{Range: []string{"100", "200"}, Endpoints: []string{"127.0.0.2", "127.0.0.3", "127.0.0.1"}},
			{Range: []string{"200", "0"}, Endpoints: []string{"127.0.0.3", "127.0.0.1", "127.0.0.2"}},
		}, nil
	}
	f.TokenRangeToEndpointFn = func(context.Context, core.Cluster, string, core.Segment) []string {
		return slices.Clone(rrThreeNodes)
	}
	proxy := enginetest.NewFakeProxy("127.0.0.1")
	proxy.GetDatacenterFn = func(context.Context, string) (string, error) { return "dc1", nil }
	f.ConnectFn = func(context.Context, core.Cluster) (management.CassandraManagementProxy, error) { return proxy, nil }
	f.NodeIsDirectlyAccessibleFn = func(string, string) bool { return true }
	f.GetDatacenterFn = func(context.Context, core.Cluster, string) (string, error) { return "dc1", nil }
	return e
}

// setTables makes the facade answer tables for keyspace.
func (e *resourceEnv) setTables(keyspace string, tables ...core.Table) {
	e.facade.GetTablesForKeyspaceFn = func(_ context.Context, _ core.Cluster, ks string) ([]core.Table, error) {
		if ks != keyspace {
			return nil, nil
		}
		return slices.Clone(tables), nil
	}
	e.facade.GetKeyspacesFn = func(context.Context, core.Cluster) ([]string, error) { return []string{keyspace}, nil }
}

// rrQuery is addRepairRun's query (Java's test helper): SEQUENTIAL, timeout 30.
func rrQuery(cluster, keyspace string, tables []string, owner string, segments int, nodes, blacklist []string, threads int) url.Values {
	q := url.Values{"repairParallelism": {"SEQUENTIAL"}, "timeout": {"30"}, "repairThreadCount": {strconv.Itoa(threads)},
		"segmentCountPerNode": {strconv.Itoa(segments)}}
	set := func(k, v string) {
		if v != "" {
			q.Set(k, v)
		}
	}
	set("clusterName", cluster)
	set("keyspace", keyspace)
	set("owner", owner)
	set("tables", strings.Join(tables, ","))
	set("nodes", strings.Join(nodes, ","))
	set("blacklistedTables", strings.Join(blacklist, ","))
	return q
}

func (e *resourceEnv) addRepairRun(q url.Values) capturedResponse {
	return e.do("POST", "/repair_run?"+q.Encode(), nil)
}

// addDefaultRepairRun is Java's addDefaultRepairRun: cause "" (Optional.of("")).
func (e *resourceEnv) addDefaultRepairRun() capturedResponse {
	q := rrQuery(rrCluster, rrKeyspace, []string{"testTable"}, rrOwner, 6, nil, nil, 2)
	return e.addRepairRun(q)
}

// rrStatus is the part of a RepairRunStatus body the tests read.
type rrStatus struct {
	ID                string   `json:"id"`
	Cause             string   `json:"cause"`
	Owner             string   `json:"owner"`
	State             string   `json:"state"`
	Intensity         float64  `json:"intensity"`
	ColumnFamilies    []string `json:"column_families"`
	BlacklistedTables []string `json:"blacklisted_tables"`
	IncrementalRepair bool     `json:"incremental_repair"`
	TotalSegments     int      `json:"total_segments"`
	RepairParallelism string   `json:"repair_parallelism"`
	SegmentsRepaired  int      `json:"segments_repaired"`
	RepairThreadCount int      `json:"repair_thread_count"`
	SegmentTimeout    int      `json:"segment_timeout"`
	RepairUnitID      string   `json:"repair_unit_id"`
}

// runStatus decodes a RepairRunStatus body.
func runStatus(t *testing.T, got capturedResponse) rrStatus {
	t.Helper()
	var s rrStatus
	if err := json.Unmarshal(got.Body, &s); err != nil {
		t.Fatalf("%d %s: %v", got.StatusCode, got.Body, err)
	}
	return s
}

func TestRepairRunResource_testAddRepairRun(t *testing.T) {
	e := newRepairRunEnv(t)
	ctx := context.Background()
	timeCreate := e.clock.Now()
	got := e.addDefaultRepairRun()
	if got.StatusCode != 201 {
		t.Fatalf("status = %d %s", got.StatusCode, got.Body)
	}
	status := runStatus(t, got)
	if loc := got.Header.Get("Location"); loc != "http://example.com/repair_run/"+status.ID {
		t.Errorf("Location = %q", loc)
	}
	if status.SegmentsRepaired != 0 {
		t.Errorf("segments_repaired = %d", status.SegmentsRepaired)
	}
	dao := e.app.Storage.RepairRunDao()
	if n := e.clusterCount(t); n != 1 {
		t.Errorf("clusters = %d", n)
	}
	count := func(f func() (int, error)) int {
		t.Helper()
		n, err := f()
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	forCluster := func(limit int) []core.RepairRun {
		t.Helper()
		runs, err := dao.GetRepairRunsForCluster(ctx, rrCluster, limit)
		if err != nil {
			t.Fatal(err)
		}
		return runs
	}
	if n := len(forCluster(2)); n != 1 {
		t.Errorf("runs for cluster = %d", n)
	}
	if n := count(func() (int, error) {
		r, err := dao.GetRepairRunsForClusterPrioritiseRunning(ctx, rrCluster, 2)
		return len(r), err
	}); n != 1 {
		t.Errorf("prioritised runs = %d", n)
	}
	ids, err := dao.GetRepairRunIDsForCluster(ctx, rrCluster, 0)
	if err != nil || len(ids) != 1 {
		t.Fatalf("ids = %v %v", ids, err)
	}
	run, ok, err := dao.GetRepairRun(ctx, ids[0])
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	unit, err := e.app.Storage.RepairUnitDao().GetRepairUnit(ctx, run.RepairUnitID)
	if err != nil {
		t.Fatal(err)
	}
	if run.RunState != core.RunStateNotStarted || !run.CreationTime.Equal(timeCreate) || run.Intensity != 0.5 ||
		!run.StartTime.IsZero() || !run.EndTime.IsZero() || unit.RepairThreadCount != 2 {
		t.Errorf("run = %+v, unit threads %d", run, unit.RepairThreadCount)
	}
	// tokens [0, 100, 200], 6 requested segments per node and 3 nodes causes generating 20
	// RepairSegments
	if n := count(func() (int, error) {
		return e.app.Storage.RepairSegmentDao().GetSegmentAmountForRepairRunWithState(ctx, run.ID, core.SegmentStateNotStarted)
	}); n != 20 {
		t.Errorf("segments = %d, want 20", n)
	}

	// adding another repair run should work as well
	e.clock.Advance(time.Second)
	if got := e.addDefaultRepairRun(); got.StatusCode != 201 {
		t.Fatalf("second: %d %s", got.StatusCode, got.Body)
	}
	if n := e.clusterCount(t); n != 1 {
		t.Errorf("clusters = %d", n)
	}
	if a, b, c := len(forCluster(1)), len(forCluster(2)), len(forCluster(3)); a != 1 || b != 2 || c != 2 {
		t.Errorf("runs for cluster with limits 1, 2, 3 = %d %d %d", a, b, c)
	}
	if forCluster(3)[0].ID != forCluster(1)[0].ID || forCluster(2)[0].ID != forCluster(1)[0].ID {
		t.Error("the newest run is not first")
	}
}

func blacklistTables() []core.Table {
	return []core.Table{
		{Name: "table1", CompactionStrategy: "org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy"},
		{Name: "table2", CompactionStrategy: "org.apache.cassandra.db.compaction.DateTieredCompactionStrategy"},
		{Name: "table3", CompactionStrategy: "org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy"},
	}
}

func TestRepairRunResource_doesNotDisplayBlacklistedCompactionStrategies(t *testing.T) {
	e := newRepairRunEnv(t)
	e.app.Config.BlacklistTwcsTables = true
	e.setTables(rrKeyspace, blacklistTables()...)
	got := e.addRepairRun(rrQuery(rrCluster, rrKeyspace, nil, rrOwner, 6, nil, nil, 2))
	status := runStatus(t, got)
	if len(status.BlacklistedTables) != 0 || slices.Contains(status.ColumnFamilies, "table1") ||
		slices.Contains(status.ColumnFamilies, "table2") || !slices.Contains(status.ColumnFamilies, "table3") {
		t.Errorf("blacklisted %v, column families %v", status.BlacklistedTables, status.ColumnFamilies)
	}
}

func TestRepairRunResource_displaysExplicitBlacklistedCompactionStrategies(t *testing.T) {
	e := newRepairRunEnv(t)
	e.app.Config.BlacklistTwcsTables = true
	e.setTables(rrKeyspace, blacklistTables()...)
	got := e.addRepairRun(rrQuery(rrCluster, rrKeyspace, []string{"table1"}, rrOwner, 6, nil, nil, 2))
	status := runStatus(t, got)
	for _, tbl := range []string{"table1", "table2", "table3"} {
		if slices.Contains(status.BlacklistedTables, tbl) {
			t.Errorf("blacklisted contains %s", tbl)
		}
	}
	if !slices.Equal(status.ColumnFamilies, []string{"table1"}) {
		t.Errorf("column families = %v", status.ColumnFamilies)
	}
}

func TestRepairRunResource_testAddRunClusterNotInStorage(t *testing.T) {
	e := newRepairRunEnv(t)
	got := e.addRepairRun(rrQuery("othercluster", rrKeyspace, []string{"testTable"}, rrOwner, 6, nil, nil, 2))
	if got.StatusCode != 404 || string(got.Body) != `Cluster "othercluster" not found` {
		t.Errorf("%d %s", got.StatusCode, got.Body)
	}
}

func TestRepairRunResource_testAddRunMissingArgument(t *testing.T) {
	e := newRepairRunEnv(t)
	got := e.addRepairRun(rrQuery(rrCluster, "", []string{"testTable"}, rrOwner, 6, nil, nil, 2))
	if got.StatusCode != 400 || string(got.Body) != "keyspace argument missing" || got.Header.Get("Content-Type") != "application/json" {
		t.Errorf("%d %s", got.StatusCode, got.Body)
	}
}

func TestRepairRunResource_testAddRunMalformedForceParam(t *testing.T) {
	e := newRepairRunEnv(t)
	q := rrQuery(rrCluster, rrKeyspace, []string{"testTable"}, rrOwner, 6, nil, nil, 2)
	q.Set("force", "foo")
	got := e.addRepairRun(q)
	if got.StatusCode != 400 || string(got.Body) != `invalid query parameter "force", expecting [True,False]` {
		t.Errorf("%d %s", got.StatusCode, got.Body)
	}
}

func TestRepairRunResource_addRepairRunGoExtra(t *testing.T) {
	const base = "/repair_run?clusterName=" + rrCluster + "&keyspace=" + rrKeyspace + "&owner=me"
	t.Run("bad integer is 404 before any check", func(t *testing.T) {
		e := newRepairRunEnv(t)
		for _, p := range []string{"segmentCountPerNode=abc", "repairThreadCount=x", "timeout=1.5"} {
			got := e.do("POST", "/repair_run?"+p, nil) // no clusterName either
			if got.StatusCode != 404 || string(got.Body) != `{"code":404,"message":"HTTP 404 Not Found"}` {
				t.Errorf("%s: %d %s", p, got.StatusCode, got.Body)
			}
		}
	})
	t.Run("defaults", func(t *testing.T) {
		e := newRepairRunEnv(t)
		got := e.do("POST", base+"&cause=why", nil)
		s := runStatus(t, got)
		if got.StatusCode != 201 || s.Cause != "why" || s.Owner != "me" || s.RepairParallelism != "DATACENTER_AWARE" ||
			s.RepairThreadCount != 1 || s.SegmentTimeout != 30 || !slices.Equal(s.ColumnFamilies, []string{"testTable"}) || s.IncrementalRepair {
			t.Errorf("%d %s", got.StatusCode, got.Body)
		}
	})
	t.Run("no cause", func(t *testing.T) {
		e := newRepairRunEnv(t)
		if s := runStatus(t, e.do("POST", base, nil)); s.Cause != "no cause specified" {
			t.Errorf("cause = %q", s.Cause)
		}
	})
	t.Run("incremental forces PARALLEL and one segment per node", func(t *testing.T) {
		e := newRepairRunEnv(t)
		e.facade.GetEndpointToHostIDFn = func(context.Context, core.Cluster) (map[string]string, error) {
			m := map[string]string{}
			for _, n := range rrThreeNodes {
				m[n] = core.NewTimeUUID().String()
			}
			return m, nil
		}
		got := e.do("POST", base+"&incrementalRepair=true&repairParallelism=sequential&segmentCountPerNode=10&timeout=5", nil)
		s := runStatus(t, got)
		if got.StatusCode != 201 || s.RepairParallelism != "PARALLEL" || !s.IncrementalRepair || s.TotalSegments != 3 || s.SegmentTimeout != 5 {
			t.Errorf("%d %s", got.StatusCode, got.Body)
		}
		// FindRepairUnit ignores the incremental flags; Java refuses the found unit only when both
		// flags differ from the request's.
		e.facade.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) { return "4.0.1", nil }
		got = e.do("POST", base+"&incrementalRepair=false&subrangeIncrementalRepair=true", nil)
		want := "A repair unit " + s.RepairUnitID + " already exist for the same cluster/keyspace/tables but with a different incremental repair value. Requested value false | Existing value: true"
		if got.StatusCode != 409 || string(got.Body) != want {
			t.Errorf("both flags differ: %d %s", got.StatusCode, got.Body)
		}
		got = e.do("POST", base+"&incrementalRepair=false", nil)
		if s := runStatus(t, got); got.StatusCode != 201 || !s.IncrementalRepair {
			t.Errorf("one flag differs: %d %s", got.StatusCode, got.Body)
		}
	})
	t.Run("intensity and parallelism from the query", func(t *testing.T) {
		e := newRepairRunEnv(t)
		got := e.do("POST", base+"&intensity=0x1p-2&repairParallelism=parallel", nil)
		s := runStatus(t, got)
		if s.Intensity != 0.25 || s.RepairParallelism != "PARALLEL" {
			t.Errorf("%s", got.Body)
		}
	})
	t.Run("unknown table, node, keyspace", func(t *testing.T) {
		e := newRepairRunEnv(t)
		for q, want := range map[string]string{
			"&tables=nope":            `keyspace doesn't contain a table named "nope"`,
			"&blacklistedTables=nope": `keyspace doesn't contain a table named "nope"`,
			"&nodes=10.9.9.9":         `cluster "` + rrCluster + `" doesn't contain a node named "10.9.9.9"`,
		} {
			if got := e.do("POST", base+q, nil); got.StatusCode != 404 || string(got.Body) != want {
				t.Errorf("%s: %d %s", q, got.StatusCode, got.Body)
			}
		}
		got := e.do("POST", "/repair_run?clusterName="+rrCluster+"&keyspace=nope&owner=me", nil)
		if got.StatusCode != 404 || string(got.Body) != "no column families found for keyspace" {
			t.Errorf("keyspace: %d %s", got.StatusCode, got.Body)
		}
	})
	t.Run("facade error is 500 text", func(t *testing.T) {
		e := newRepairRunEnv(t)
		e.facade.GetTablesForKeyspaceFn = func(context.Context, core.Cluster, string) ([]core.Table, error) {
			return nil, core.NewReaperError("node down")
		}
		if got := e.do("POST", base, nil); got.StatusCode != 500 || string(got.Body) != "node down" {
			t.Errorf("%d %s", got.StatusCode, got.Body)
		}
	})
	t.Run("register error is 500 text", func(t *testing.T) {
		e := newRepairRunEnv(t)
		e.facade.GetTokensFn = func(context.Context, core.Cluster) ([]*big.Int, error) { return nil, core.NewReaperError("no tokens") }
		got := e.do("POST", base, nil)
		if got.StatusCode != 500 || string(got.Body) != `failed to generate repair segments for cluster "`+rrCluster+`"` {
			t.Errorf("%d %s", got.StatusCode, got.Body)
		}
	})
	t.Run("unit conflicting with a schedule", func(t *testing.T) {
		e := newRepairRunEnv(t)
		e.setTables(rrKeyspace, core.Table{Name: "testTable", CompactionStrategy: rrSTCS}, core.Table{Name: "other", CompactionStrategy: rrSTCS})
		unit := enginetest.AddRepairUnit(t, e.app.Storage, e.cluster(t, rrCluster), rrKeyspace, enginetest.UnitTables()) // every table
		if _, err := e.app.Storage.RepairScheduleDao().AddRepairSchedule(context.Background(),
			core.NewRepairScheduleBuilder(unit.ID).WithDaysBetween(7).WithNextActivation(enginetest.FixedNow).
				WithRepairParallelism(core.RepairParallelismParallel).WithIntensity(0.9).WithSegmentCountPerNode(0)); err != nil {
			t.Fatal(err)
		}
		got := e.do("POST", base+"&tables=testTable", nil)
		if got.StatusCode != 409 || string(got.Body) != "An existing repair unit conflicts with your repair run." {
			t.Errorf("%d %s", got.StatusCode, got.Body)
		}
		if got := e.do("POST", base+"&tables=testTable&force=TRUE", nil); got.StatusCode != 201 {
			t.Errorf("force: %d %s", got.StatusCode, got.Body)
		}
	})
}

// addDefaultRun adds the default run and returns its id.
func (e *resourceEnv) addDefaultRun(t *testing.T) string {
	t.Helper()
	got := e.addDefaultRepairRun()
	if got.StatusCode != 201 {
		t.Fatalf("add: %d %s", got.StatusCode, got.Body)
	}
	return runStatus(t, got).ID
}

func (e *resourceEnv) modifyRunState(id, state string) capturedResponse {
	return e.do("PUT", "/repair_run/"+id+"/state/"+state, nil)
}

func (e *resourceEnv) storedRun(t *testing.T, id string) core.RepairRun {
	t.Helper()
	uuid, err := core.ParseUUID(id)
	if err != nil {
		t.Fatal(err)
	}
	run, ok, err := e.app.Storage.RepairRunDao().GetRepairRun(context.Background(), uuid)
	if err != nil || !ok {
		t.Fatalf("run %s: %v %v", id, ok, err)
	}
	return run
}

func TestRepairRunResource_testTriggerNotExistingRun(t *testing.T) {
	e := newRepairRunEnv(t)
	id := core.NewTimeUUID().String()
	got := e.modifyRunState(id, "RUNNING")
	if got.StatusCode != 404 || string(got.Body) != "repair run "+id+" doesn't exist" {
		t.Errorf("%d %s", got.StatusCode, got.Body)
	}
}

func TestRepairRunResource_testTriggerAlreadyRunningRun(t *testing.T) {
	e := newRepairRunEnv(t)
	id := e.addDefaultRun(t)
	e.clock.Advance(time.Millisecond)
	if got := e.modifyRunState(id, "RUNNING"); got.StatusCode != 200 {
		t.Fatalf("start: %d %s", got.StatusCode, got.Body)
	}
	got := e.modifyRunState(id, "RUNNING")
	if got.StatusCode != 204 {
		t.Errorf("again: %d %s", got.StatusCode, got.Body)
	}
}

func TestRepairRunResource_testTriggerNewRunAlreadyRunningRun(t *testing.T) {
	e := newRepairRunEnv(t)
	id := e.addDefaultRun(t)
	e.clock.Advance(time.Millisecond)
	if got := e.modifyRunState(id, "RUNNING"); got.StatusCode != 200 {
		t.Fatalf("start: %d %s", got.StatusCode, got.Body)
	}
	if got := e.modifyRunState(id, "RUNNING"); got.StatusCode != 204 {
		t.Fatalf("again: %d %s", got.StatusCode, got.Body)
	}
	// Adding a second run that we'll try to set to RUNNING status
	newID := e.addDefaultRun(t)
	got := e.modifyRunState(newID, "RUNNING")
	// We expect it to fail as we cannot have 2 running runs for the same repair unit at once
	if want := "repair unit already has run " + e.storedRun(t, newID).RepairUnitID.String() + " in RUNNING state"; got.StatusCode != 409 || string(got.Body) != want {
		t.Errorf("%d %s", got.StatusCode, got.Body)
	}
}

func TestRepairRunResource_testPauseNotRunningRun(t *testing.T) {
	e := newRepairRunEnv(t)
	id := e.addDefaultRun(t)
	got := e.modifyRunState(id, "PAUSED")
	if got.StatusCode != 409 || string(got.Body) != "Transition NOT_STARTED->PAUSED not supported." {
		t.Errorf("%d %s", got.StatusCode, got.Body)
	}
	if run := e.storedRun(t, id); run.RunState != core.RunStateNotStarted {
		t.Errorf("state = %v", run.RunState)
	}
	n, err := e.app.Storage.RepairSegmentDao().GetSegmentAmountForRepairRunWithState(context.Background(), e.storedRun(t, id).ID, core.SegmentStateRunning)
	if err != nil || n != 0 {
		t.Errorf("running segments = %d %v", n, err)
	}
}

func TestRepairRunResource_testPauseNotExistingRun(t *testing.T) {
	e := newRepairRunEnv(t)
	if got := e.modifyRunState(core.NewTimeUUID().String(), "PAUSED"); got.StatusCode != 404 {
		t.Errorf("%d %s", got.StatusCode, got.Body)
	}
	runs, err := e.app.Storage.RepairRunDao().GetRepairRunsWithState(context.Background(), core.RunStateRunning)
	if err != nil || len(runs) != 0 {
		t.Errorf("running = %d %v", len(runs), err)
	}
}

func TestRepairRunResource_testModifyIntensity(t *testing.T) {
	e := newRepairRunEnv(t)
	id := e.addDefaultRun(t)
	if got := e.modifyRunState(id, "RUNNING"); got.StatusCode != 200 {
		t.Fatalf("start: %d %s", got.StatusCode, got.Body)
	}
	if got := e.modifyRunState(id, "PAUSED"); got.StatusCode != 200 {
		t.Fatalf("pause: %d %s", got.StatusCode, got.Body)
	}
	got := e.do("PUT", "/repair_run/"+id+"/intensity/0.1", nil)
	if got.StatusCode != 200 || len(got.Body) != 0 || got.Header.Get("Location") != "http://example.com/repair_run/"+id {
		t.Errorf("%d %q %v", got.StatusCode, got.Body, got.Header)
	}
	if run := e.storedRun(t, id); run.Intensity != 0.1 {
		t.Errorf("intensity = %v", run.Intensity)
	}
}

func TestRepairRunResource_modifyRunStateGoExtra(t *testing.T) {
	e := newRepairRunEnv(t)
	id := e.addDefaultRun(t)
	loc := "http://example.com/repair_run/" + id

	got := e.modifyRunState(id, "not_started")
	if got.StatusCode != 204 || len(got.Body) != 0 || got.Header.Get("Location") != loc || got.Header.Get("Content-Type") != "application/json" {
		t.Errorf("same state: %d %q %v", got.StatusCode, got.Body, got.Header)
	}
	if got := e.modifyRunState(id, "foo"); got.StatusCode != 400 || string(got.Body) != `invalid "state" argument: foo` {
		t.Errorf("bad state: %d %s", got.StatusCode, got.Body)
	}
	if got := e.modifyRunState("notauuid", "RUNNING"); got.StatusCode != 404 || string(got.Body) != `{"code":404,"message":"HTTP 404 Not Found"}` {
		t.Errorf("bad uuid: %d %s", got.StatusCode, got.Body)
	}
	if got := e.modifyRunState(core.NewTimeUUID().String(), "foo"); got.StatusCode != 404 {
		t.Errorf("the run is read before the state is parsed: %d %s", got.StatusCode, got.Body)
	}
	// Java's RepairRun.Builder refuses ABORTED without a start time: an uncaught exception.
	if got := e.modifyRunState(id, "aborted"); got.StatusCode != 500 || !internalErrorBody.Match(got.Body) {
		t.Errorf("abort NOT_STARTED: %d %s", got.StatusCode, got.Body)
	}

	for _, step := range []struct{ state, want string }{{"running", "RUNNING"}, {"PAUSED", "PAUSED"}, {"RUNNING", "RUNNING"}, {"ABORTED", "ABORTED"}} {
		got := e.modifyRunState(id, step.state)
		if got.StatusCode != 200 || len(got.Body) != 0 || got.Header.Get("Location") != loc {
			t.Errorf("%s: %d %q", step.state, got.StatusCode, got.Body)
		}
		if run := e.storedRun(t, id); run.RunState.String() != step.want {
			t.Errorf("%s: stored %v", step.state, run.RunState)
		}
	}
	if got := e.modifyRunState(id, "RUNNING"); got.StatusCode != 409 || string(got.Body) != "Transition ABORTED->RUNNING not supported." {
		t.Errorf("from ABORTED: %d %s", got.StatusCode, got.Body)
	}
}

func TestRepairRunResource_modifyRunIntensityGoExtra(t *testing.T) {
	e := newRepairRunEnv(t)
	id := e.addDefaultRun(t)
	intensity := func(id, v string) capturedResponse { return e.do("PUT", "/repair_run/"+id+"/intensity/"+v, nil) }

	if got := intensity(id, "0.7"); got.StatusCode != 200 || len(got.Body) != 0 || got.Header.Get("Location") != "http://example.com/repair_run/"+id {
		t.Errorf("NOT_STARTED: %d %q", got.StatusCode, got.Body)
	}
	if run := e.storedRun(t, id); float32(run.Intensity) != 0.7 {
		t.Errorf("intensity = %v", run.Intensity)
	}
	// The intensity is parsed before the run is read.
	if got := intensity(core.NewTimeUUID().String(), "2"); got.StatusCode != 400 || string(got.Body) != `query parameter "intensity" must be in range (0.0, 1.0]: 2` {
		t.Errorf("bad value: %d %s", got.StatusCode, got.Body)
	}
	missing := core.NewTimeUUID().String()
	if got := intensity(missing, "0.5"); got.StatusCode != 404 || string(got.Body) != "repair run "+missing+" doesn't exist" {
		t.Errorf("unknown run: %d %s", got.StatusCode, got.Body)
	}
	if got := intensity("notauuid", "0.5"); got.StatusCode != 404 || string(got.Body) != `{"code":404,"message":"HTTP 404 Not Found"}` {
		t.Errorf("bad uuid: %d %s", got.StatusCode, got.Body)
	}
	if got := e.modifyRunState(id, "RUNNING"); got.StatusCode != 200 {
		t.Fatalf("start: %d %s", got.StatusCode, got.Body)
	}
	if got := intensity(id, "0.5"); got.StatusCode != 409 || string(got.Body) != "repair run must first be paused" {
		t.Errorf("RUNNING: %d %s", got.StatusCode, got.Body)
	}
}

func TestRepairRunResource_testGetSegments(t *testing.T) {
	r := newRepairRunEnv(t).repairRunResource()
	// subrange incremental
	if got := r.getSegments(10, true, true, true); got != 10 {
		t.Errorf("subrange incremental = %d", got)
	}
	// non-subrange incremental
	if got := r.getSegments(10, true, false, true); got != -1 {
		t.Errorf("incremental = %d", got)
	}
	// non-incremental
	if got := r.getSegments(10, true, false, false); got != 10 {
		t.Errorf("full = %d", got)
	}
	if got := r.getSegments(0, false, false, false); got != r.appCtx.Config.SegmentCountPerNode {
		t.Errorf("absent = %d", got)
	}
}

// setRunState stores run in state, with the times the builder needs.
func (e *resourceEnv) setRunState(t *testing.T, run core.RepairRun, state core.RunState) core.RepairRun {
	t.Helper()
	now := e.clock.Now()
	b := run.With().WithRunState(state)
	if state != core.RunStateNotStarted {
		b = b.WithStartTime(now)
	}
	switch state {
	case core.RunStatePaused:
		b = b.WithPauseTime(now)
	case core.RunStateDone, core.RunStateError, core.RunStateAborted:
		b = b.WithEndTime(now)
	}
	updated, err := b.Build(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.app.Storage.RepairRunDao().UpdateRepairRun(context.Background(), updated); err != nil {
		t.Fatal(err)
	}
	return updated
}

// setSegmentState stores seg in state.
func (e *resourceEnv) setSegmentState(t *testing.T, seg core.RepairSegment, state core.SegmentState) {
	t.Helper()
	b := seg.With().WithState(state)
	if state != core.SegmentStateNotStarted {
		b = b.WithStartTime(e.clock.Now()).WithCoordinatorHost("127.0.0.1")
	}
	if state == core.SegmentStateDone {
		b = b.WithEndTime(e.clock.Now())
	}
	updated, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.app.Storage.RepairSegmentDao().UpdateRepairSegment(context.Background(), updated); err != nil {
		t.Fatal(err)
	}
}

func TestRepairRunResource_getRepairRunGoExtra(t *testing.T) {
	e := newRepairRunEnv(t)
	unit := enginetest.AddRepairUnit(t, e.app.Storage, e.cluster(t, rrCluster), rrKeyspace)
	run, segs := enginetest.AddRunWithSegments(t, e.app.Storage, unit, 3)
	e.setSegmentState(t, segs[0], core.SegmentStateDone)

	got := e.do("GET", "/repair_run/"+run.ID.String(), nil)
	s := runStatus(t, got)
	if got.StatusCode != 200 || s.ID != run.ID.String() || s.SegmentsRepaired != 1 || s.TotalSegments != 3 || s.State != "NOT_STARTED" {
		t.Errorf("%d %s", got.StatusCode, got.Body)
	}
	missing := core.NewTimeUUID().String()
	if got := e.do("GET", "/repair_run/"+missing, nil); got.StatusCode != 404 || string(got.Body) != "repair run "+missing+" doesn't exist" {
		t.Errorf("missing: %d %s", got.StatusCode, got.Body)
	}
	if got := e.do("GET", "/repair_run/notauuid", nil); got.StatusCode != 404 || string(got.Body) != `{"code":404,"message":"HTTP 404 Not Found"}` {
		t.Errorf("bad uuid: %d %s", got.StatusCode, got.Body)
	}
}

func TestRepairRunResource_getRepairRunSegmentsGoExtra(t *testing.T) {
	e := newRepairRunEnv(t)
	unit := enginetest.AddRepairUnit(t, e.app.Storage, e.cluster(t, rrCluster), rrKeyspace)
	run, _ := enginetest.AddRunWithSegments(t, e.app.Storage, unit, 3)

	got := e.do("GET", "/repair_run/"+run.ID.String()+"/segments", nil)
	var segs []struct {
		ID, RunID, State string
		CoordinatorHost  *string
	}
	if err := json.Unmarshal(got.Body, &segs); err != nil || got.StatusCode != 200 || len(segs) != 3 {
		t.Fatalf("%d %s %v", got.StatusCode, got.Body, err)
	}
	for _, s := range segs {
		if s.RunID != run.ID.String() || s.State != "NOT_STARTED" || s.CoordinatorHost != nil {
			t.Errorf("segment %+v", s)
		}
	}
	missing := core.NewTimeUUID().String()
	if got := e.do("GET", "/repair_run/"+missing+"/segments", nil); got.StatusCode != 404 || string(got.Body) != "repair run "+missing+" doesn't exist" {
		t.Errorf("missing: %d %s", got.StatusCode, got.Body)
	}

	empty, _ := enginetest.AddRunWithSegments(t, e.app.Storage, unit, 0)
	if got := e.do("GET", "/repair_run/"+empty.ID.String()+"/segments", nil); got.StatusCode != 200 || string(got.Body) != "[]" {
		t.Errorf("no segments: %d %s", got.StatusCode, got.Body)
	}
}

func TestRepairRunResource_abortRepairRunSegmentGoExtra(t *testing.T) {
	e := newRepairRunEnv(t)
	unit := enginetest.AddRepairUnit(t, e.app.Storage, e.cluster(t, rrCluster), rrKeyspace)
	run, segs := enginetest.AddRunWithSegments(t, e.app.Storage, unit, 2)
	abort := func(runID, segID string) capturedResponse {
		return e.do("POST", "/repair_run/"+runID+"/segments/abort/"+segID, nil)
	}
	seg := segs[0].ID.String()

	if got := abort(run.ID.String(), seg); got.StatusCode != 409 || string(got.Body) != "Cannot abort segment on repair run with status NOT_STARTED" {
		t.Errorf("NOT_STARTED: %d %s", got.StatusCode, got.Body)
	}
	run = e.setRunState(t, run, core.RunStatePaused)
	got := abort(run.ID.String(), seg)
	var s struct{ ID, State string }
	if err := json.Unmarshal(got.Body, &s); err != nil || got.StatusCode != 200 || s.ID != seg || s.State != "NOT_STARTED" {
		t.Errorf("PAUSED: %d %s", got.StatusCode, got.Body)
	}
	// RGO-30 note: an unknown segment is Java's uncaught NoSuchElementException.
	if got := abort(run.ID.String(), core.NewTimeUUID().String()); got.StatusCode != 500 || !internalErrorBody.Match(got.Body) {
		t.Errorf("unknown segment: %d %s", got.StatusCode, got.Body)
	}
	missing := core.NewTimeUUID().String()
	if got := abort(missing, seg); got.StatusCode != 404 || string(got.Body) != "repair run "+missing+" doesn't exist" {
		t.Errorf("missing run: %d %s", got.StatusCode, got.Body)
	}
	for _, p := range [][2]string{{"notauuid", seg}, {run.ID.String(), "notauuid"}} {
		if got := abort(p[0], p[1]); got.StatusCode != 404 || string(got.Body) != `{"code":404,"message":"HTTP 404 Not Found"}` {
			t.Errorf("bad uuid %v: %d %s", p, got.StatusCode, got.Body)
		}
	}
	run = e.setRunState(t, run, core.RunStateRunning)
	e.setSegmentState(t, segs[1], core.SegmentStateRunning)
	if got := abort(run.ID.String(), segs[1].ID.String()); got.StatusCode != 200 {
		t.Errorf("RUNNING: %d %s", got.StatusCode, got.Body)
	}
}

// listEnv stores runs on two clusters: testcluster (keyspace ks1) has NOT_STARTED r1, RUNNING
// r2 and DONE r3 (one of two segments DONE each); other (keyspace ks2) has PAUSED r4.
func listEnv(t *testing.T) (*resourceEnv, []core.RepairRun) {
	t.Helper()
	e := newResourceServer(t)
	e.addCluster(t, "testcluster", core.ClusterStateActive, "127.0.0.1")
	e.addCluster(t, "other", core.ClusterStateActive, "127.0.0.2")
	u1 := enginetest.AddRepairUnit(t, e.app.Storage, e.cluster(t, "testcluster"), "ks1")
	u2 := enginetest.AddRepairUnit(t, e.app.Storage, e.cluster(t, "other"), "ks2")
	var runs []core.RepairRun
	for i, tc := range []struct {
		unit  core.RepairUnit
		state core.RunState
	}{{u1, core.RunStateNotStarted}, {u1, core.RunStateRunning}, {u1, core.RunStateDone}, {u2, core.RunStatePaused}} {
		e.clock.Advance(time.Duration(i+1) * time.Second)
		run, segs := enginetest.AddRunWithSegments(t, e.app.Storage, tc.unit, 2)
		e.setSegmentState(t, segs[0], core.SegmentStateDone)
		runs = append(runs, e.setRunState(t, run, tc.state))
	}
	return e, runs
}

// listIDs decodes a list of RepairRunStatus and returns the ids and the segments_repaired.
func listIDs(t *testing.T, got capturedResponse) ([]string, []int) {
	t.Helper()
	var list []rrStatus
	if err := json.Unmarshal(got.Body, &list); err != nil || got.StatusCode != 200 {
		t.Fatalf("%d %s %v", got.StatusCode, got.Body, err)
	}
	var ids []string
	var repaired []int
	for _, s := range list {
		ids = append(ids, s.ID)
		repaired = append(repaired, s.SegmentsRepaired)
	}
	return ids, repaired
}

func TestRepairRunResource_getRepairRunsForClusterGoExtra(t *testing.T) {
	e, runs := listEnv(t)
	id := func(i int) string { return runs[i].ID.String() }

	ids, repaired := listIDs(t, e.do("GET", "/repair_run/cluster/testcluster", nil))
	// RUNNING, then NOT_STARTED, then the rest; segments_repaired is the DONE count, even for DONE.
	if !slices.Equal(ids, []string{id(1), id(0), id(2)}) || !slices.Equal(repaired, []int{1, 1, 1}) {
		t.Errorf("ids %v repaired %v", ids, repaired)
	}
	if ids, _ := listIDs(t, e.do("GET", "/repair_run/cluster/TestCluster?limit=1", nil)); !slices.Equal(ids, []string{id(1)}) {
		t.Errorf("limit 1: %v", ids)
	}
	for target, want := range map[string]string{
		"/repair_run/cluster/testcluster?limit=0": "[]",
		"/repair_run/cluster/nope":                "[]",
	} {
		if got := e.do("GET", target, nil); got.StatusCode != 200 || string(got.Body) != want {
			t.Errorf("%s: %d %s", target, got.StatusCode, got.Body)
		}
	}
	if got := e.do("GET", "/repair_run/cluster/testcluster?limit=-1", nil); got.StatusCode != 500 || !internalErrorBody.Match(got.Body) {
		t.Errorf("negative limit: %d %s", got.StatusCode, got.Body)
	}
	if got := e.do("GET", "/repair_run/cluster/testcluster?limit=x", nil); got.StatusCode != 404 || string(got.Body) != `{"code":404,"message":"HTTP 404 Not Found"}` {
		t.Errorf("bad limit: %d %s", got.StatusCode, got.Body)
	}
}

func TestRepairRunResource_listRepairRunsGoExtra(t *testing.T) {
	e, runs := listEnv(t)
	id := func(i int) string { return runs[i].ID.String() }

	ids, repaired := listIDs(t, e.do("GET", "/repair_run", nil))
	// Not terminated first, by id (time); DONE last with segments_repaired = its segment count.
	if !slices.Equal(ids, []string{id(0), id(1), id(3), id(2)}) || !slices.Equal(repaired, []int{1, 1, 1, 2}) {
		t.Errorf("all: ids %v repaired %v", ids, repaired)
	}
	for _, tc := range []struct {
		query string
		want  []int
	}{
		{"state=RUNNING,PAUSED", []int{1, 3}},
		{"state=%5BRUNNING%5D", []int{1}},
		{"state=running", nil}, // valid, but matched case-sensitively
		{"cluster_name=testcluster", []int{0, 1, 2}},
		{"cluster_name=all&limit=1", []int{1}},
		{"cluster_name=TestCluster&limit=2", []int{0, 1}},
		{"keyspace_name=ks2", []int{3}},
		{"keyspace_name=nope", nil},
		{"limit=0", nil},
		{"state=DONE&limit=3", nil}, // the state filter applies after the limit
		{"state=DONE&limit=4", []int{2}},
	} {
		ids, _ := listIDs(t, e.do("GET", "/repair_run?"+tc.query, nil))
		var want []string
		for _, i := range tc.want {
			want = append(want, id(i))
		}
		if !slices.Equal(ids, want) {
			t.Errorf("%s: %v, want %v", tc.query, ids, want)
		}
	}
	for _, tc := range []struct{ query, body string }{
		{"limit=0", "[]"},
		{"keyspace_name=nope", "[]"},
	} {
		if got := e.do("GET", "/repair_run?"+tc.query, nil); string(got.Body) != tc.body {
			t.Errorf("%s: %s", tc.query, got.Body)
		}
	}
	for _, tc := range []struct {
		query  string
		status int
		body   string
	}{
		// Deviation: Java answers Jetty's HTML 400 page (no entity); Go answers Jersey's JSON.
		{"state=foo&limit=-1", 400, `{"code":400,"message":"HTTP 400 Bad Request"}`},
		{"cluster_name=nope&limit=-1", 404, `Cluster "nope" not found`},
		{"cluster_name=testcluster&limit=-1", 500, "Failed find cluster testcluster"},
		{"cluster_name=all&limit=-1", 500, "Failed find cluster all"},
		{"limit=x", 404, `{"code":404,"message":"HTTP 404 Not Found"}`},
	} {
		if got := e.do("GET", "/repair_run?"+tc.query, nil); got.StatusCode != tc.status || string(got.Body) != tc.body {
			t.Errorf("%s: %d %s", tc.query, got.StatusCode, got.Body)
		}
	}
	if got := e.do("GET", "/repair_run?limit=-1", nil); got.StatusCode != 500 || !internalErrorBody.Match(got.Body) {
		t.Errorf("negative limit: %d %s", got.StatusCode, got.Body)
	}

	empty := newResourceServer(t)
	if got := empty.do("GET", "/repair_run", nil); got.StatusCode != 200 || string(got.Body) != "[]" {
		t.Errorf("empty: %d %s", got.StatusCode, got.Body)
	}
}

func TestRepairRunResource_routesGoExtra(t *testing.T) {
	e, _ := listEnv(t)
	for _, target := range []string{"/repair_run/cluster/segments", "/repair_run/foo/testcluster", "/repair_run/cluster/testcluster/x"} {
		if got := e.do("GET", target, nil); got.StatusCode != 404 || string(got.Body) != `{"code":404,"message":"HTTP 404 Not Found"}` {
			t.Errorf("%s: %d %s", target, got.StatusCode, got.Body)
		}
	}
	if got := e.do("POST", "/repair_run/cluster/testcluster", nil); got.StatusCode != 405 {
		t.Errorf("POST cluster runs: %d %s", got.StatusCode, got.Body)
	}
}

func TestRepairRunResource_deleteRepairRunGoExtra(t *testing.T) {
	e, runs := listEnv(t)
	ctx := context.Background()
	unit := enginetest.AddRepairUnit(t, e.app.Storage, e.cluster(t, "testcluster"), "ks3")
	owned := func(state core.RunState) (core.RepairRun, []core.RepairSegment) {
		t.Helper()
		run, segs := enginetest.AddRunWithSegments(t, e.app.Storage, unit, 2)
		run, err := run.With().WithOwner("me").Build(run.ID)
		if err != nil {
			t.Fatal(err)
		}
		return e.setRunState(t, run, state), segs
	}
	del := func(id, query string) capturedResponse { return e.do("DELETE", "/repair_run/"+id+query, nil) }

	notStarted, _ := owned(core.RunStateNotStarted)
	id := notStarted.ID.String()
	for _, q := range []string{"", "?owner="} {
		if got := del(id, q); got.StatusCode != 400 || string(got.Body) != `required query parameter "owner" is missing` {
			t.Errorf("owner %q: %d %s", q, got.StatusCode, got.Body)
		}
	}
	if got := del(id, "?owner=other"); got.StatusCode != 409 || string(got.Body) != "Repair run "+id+" is not owned by the user you defined other" {
		t.Errorf("wrong owner: %d %s", got.StatusCode, got.Body)
	}
	running := runs[1]
	if got := del(running.ID.String(), "?owner=other"); got.StatusCode != 409 ||
		string(got.Body) != `Repair run with id "`+running.ID.String()+`" is currently running, and must be stopped before deleting` {
		t.Errorf("running: %d %s", got.StatusCode, got.Body)
	}
	paused, segs := owned(core.RunStatePaused)
	e.setSegmentState(t, segs[0], core.SegmentStateRunning)
	if got := del(paused.ID.String(), "?owner=me"); got.StatusCode != 409 ||
		string(got.Body) != "Repair run "+paused.ID.String()+" has running segments, which must finish before deleting" {
		t.Errorf("running segments: %d %s", got.StatusCode, got.Body)
	}

	got := del(id, "?owner=ME")
	if got.StatusCode != 202 || len(got.Body) != 0 || got.Header.Get("Content-Length") != "0" || got.Header.Get("Content-Type") != "" {
		t.Errorf("ok: %d %q %v", got.StatusCode, got.Body, got.Header)
	}
	if _, found, err := e.app.Storage.RepairRunDao().GetRepairRun(ctx, notStarted.ID); err != nil || found {
		t.Errorf("still stored: %v %v", found, err)
	}
	if got := del(id, "?owner=me"); got.StatusCode != 404 || string(got.Body) != "Repair run %s"+id+" not found" {
		t.Errorf("missing: %d %s", got.StatusCode, got.Body)
	}
	if got := del("notauuid", "?owner=me"); got.StatusCode != 404 || string(got.Body) != `{"code":404,"message":"HTTP 404 Not Found"}` {
		t.Errorf("bad uuid: %d %s", got.StatusCode, got.Body)
	}
}

func TestRepairRunResource_purgeRepairRunsGoExtra(t *testing.T) {
	e, _ := listEnv(t)
	e.app.Config.PurgeRecordsAfterInDays = 0
	e.app.Config.NumberOfRunsToKeepPerUnit = 0
	got := e.do("POST", "/repair_run/purge", nil)
	if got.StatusCode != 200 || string(got.Body) != "0" || got.Header.Get("Content-Type") != "application/json" {
		t.Errorf("nothing to purge: %d %s %v", got.StatusCode, got.Body, got.Header)
	}

	unit := enginetest.AddRepairUnit(t, e.app.Storage, e.cluster(t, "testcluster"), "ks3")
	for range 3 {
		e.clock.Advance(time.Second)
		run, _ := enginetest.AddRunWithSegments(t, e.app.Storage, unit, 1)
		e.setRunState(t, run, core.RunStateDone)
	}
	e.app.Config.NumberOfRunsToKeepPerUnit = 1
	if got := e.do("POST", "/repair_run/purge", nil); got.StatusCode != 200 || string(got.Body) != "2" {
		t.Errorf("purge: %d %s", got.StatusCode, got.Body)
	}
}

func TestRepairRunResource_rolesGoExtra(t *testing.T) {
	a, err := auth.New(config.AccessControl{
		Enabled:        true,
		SessionTimeout: 10 * time.Minute,
		JWTSecret:      "MySecretKeyForJWTWhichMustBeLongEnoughForHS256Algorithm",
		Users: []config.User{
			{Username: "admin", Password: "adminpw", Roles: []string{"operator"}},
			{Username: "reader", Password: "readerpw", Roles: []string{"user"}},
		},
	}, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	e := newResourceServer(t, func(o *Options) { o.Auth = a })
	admin := loginToken(t, e.server, "admin", "adminpw")
	reader := loginToken(t, e.server, "reader", "readerpw")
	h := e.server.AppHandler()
	id := core.NewTimeUUID().String()

	// RGO-36: auth runs before the path is parsed.
	if got := serve(h, httptest.NewRequest("GET", "/repair_run/notauuid", nil)); got.StatusCode != 401 {
		t.Errorf("GET /repair_run/notauuid without a token: %d", got.StatusCode)
	}
	reads := []string{"/repair_run", "/repair_run/" + id, "/repair_run/" + id + "/segments", "/repair_run/cluster/x"}
	for _, path := range reads {
		if got := serve(h, httptest.NewRequest("GET", path, nil)); got.StatusCode != 401 {
			t.Errorf("GET %s without a token: %d", path, got.StatusCode)
		}
		if got := serve(h, withBearer(httptest.NewRequest("GET", path, nil), reader)); got.StatusCode == 401 || got.StatusCode == 403 {
			t.Errorf("GET %s as user: %d", path, got.StatusCode)
		}
	}
	writes := [][2]string{{"POST", "/repair_run"}, {"PUT", "/repair_run/" + id + "/state/RUNNING"},
		{"PUT", "/repair_run/" + id + "/intensity/0.5"}, {"POST", "/repair_run/" + id + "/segments/abort/" + id},
		{"DELETE", "/repair_run/" + id + "?owner=me"}, {"POST", "/repair_run/purge"}}
	for _, mp := range writes {
		if got := serve(h, httptest.NewRequest(mp[0], mp[1], nil)); got.StatusCode != 401 {
			t.Errorf("%s %s without a token: %d", mp[0], mp[1], got.StatusCode)
		}
		got := serve(h, withBearer(httptest.NewRequest(mp[0], mp[1], nil), reader))
		if got.StatusCode != 403 || string(got.Body) != `{"code":403,"message":"User not authorized."}` {
			t.Errorf("%s %s as user: %d %s", mp[0], mp[1], got.StatusCode, got.Body)
		}
		if got := serve(h, withBearer(httptest.NewRequest(mp[0], mp[1], nil), admin)); got.StatusCode == 401 || got.StatusCode == 403 {
			t.Errorf("%s %s as operator: %d", mp[0], mp[1], got.StatusCode)
		}
	}
}

// addRepairTrace records, in order, the reads checkRequestForAddRepair makes and, as the writer
// of a text log handler, the lines it logs.
type addRepairTrace struct{ events []string }

func (a *addRepairTrace) Write(line []byte) (int, error) {
	a.events = append(a.events, strings.TrimSpace(string(line)))
	return len(line), nil
}

// tracedAddRepairClusters records GetCluster and answers err when it is set.
type tracedAddRepairClusters struct {
	storage.ClusterDAO
	trace *addRepairTrace
	err   error
}

func (c tracedAddRepairClusters) GetCluster(ctx context.Context, name string) (core.Cluster, error) {
	c.trace.events = append(c.trace.events, "GetCluster "+name)
	if c.err != nil {
		return core.Cluster{}, c.err
	}
	return c.ClusterDAO.GetCluster(ctx, name)
}

// Requests that break two rules at once get the answer of the first check, and each request reads
// the cluster and its version, and logs, only when the checks before those pass.
func TestRepairRunResource_checkRequestForAddRepairOrderGoExtra(t *testing.T) {
	const (
		base          = "clusterName=testcluster&keyspace=reaper_test&owner=me"
		segmentsMsg   = `invalid query parameter "segmentCountPerNode", maximum value is 100000`
		incMsg        = `invalid query parameter "incrementalRepair", expecting [True,False]`
		subrangeMsg   = `invalid query parameter "subrangeIncrementalStr", expecting [True,False]`
		exclusiveMsg  = `Parameters "datacenters" and "nodes" are mutually exclusive.`
		subrangeOld   = "Subrange incremental repair does not work with Cassandra versions before 4.0.0"
		incOld        = "Incremental repair does not work with Cassandra versions before 2.1"
		blacklistMsg  = "invalid to specify a table list and a blacklist"
		forceMsg      = `invalid query parameter "force", expecting [True,False]`
		timeoutMsg    = `invalid query parameter "timeout", should be higher than 0`
		versionFailed = "find version of cluster testcluster failed"
	)
	down := errors.New("down")
	cluster := []string{"GetCluster testcluster"}
	clusterAndVersion := []string{"GetCluster testcluster", "GetCassandraVersion testcluster"}
	for _, tc := range []struct {
		name       string
		query      string
		version    string
		versionErr error
		storageErr error
		status     int
		msg        string
		events     []string
	}{
		{"nothing at all", "", "", nil, nil, 400, "clusterName argument missing", nil},
		{"no cluster, no keyspace", "owner=me", "", nil, nil, 400, "clusterName argument missing", nil},
		{"no keyspace, no owner", "clusterName=nope", "", nil, nil, 400, "keyspace argument missing", nil},
		{"empty keyspace", "clusterName=nope&keyspace=&owner=me", "", nil, nil, 400, "keyspace argument missing", nil},
		{"no owner, segments", "clusterName=nope&keyspace=k&segmentCountPerNode=1001", "", nil, nil, 400, "owner argument missing", nil},
		{"segments, parallelism", base + "&segmentCountPerNode=-1&repairParallelism=foo", "", nil, nil, 400, segmentsMsg, nil},
		{"parallelism, intensity", base + "&repairParallelism=foo&intensity=0", "", nil, nil, 400,
			`invalid repair parallelism given "foo", must be one of: [sequential, parallel, dc_parallel]`,
			[]string{`level=ERROR msg="invalid repair parallelism given \"foo\", must be one of: [sequential, parallel, dc_parallel]"`}},
		{"intensity, incremental", base + "&intensity=2&incrementalRepair=yes", "", nil, nil, 400, `query parameter "intensity" must be in range (0.0, 1.0]: 2`, nil},
		{"incremental, subrange", base + "&incrementalRepair=yes&subrangeIncrementalRepair=yes", "", nil, nil, 400, incMsg, nil},
		{"subrange, unknown cluster", "clusterName=nope&keyspace=k&owner=me&subrangeIncrementalRepair=yes", "", nil, nil, 400, subrangeMsg, nil},
		{"subrange, storage failure", base + "&subrangeIncrementalRepair=yes", "", nil, down, 400, subrangeMsg, nil},
		{"storage failure, dc and nodes", base + "&datacenters=a&nodes=b", "", nil, down, 0, "", cluster},
		{"unknown cluster, dc and nodes", "clusterName=Nope&keyspace=k&owner=me&datacenters=a&nodes=b", "", nil, nil, 404,
			`Cluster "Nope" not found`, []string{"GetCluster nope"}},
		{"dc and nodes, version", base + "&datacenters=a&nodes=b&subrangeIncrementalRepair=true", "", down, nil, 400, exclusiveMsg, cluster},
		{"dc and nodes, tables", base + "&datacenters=a&nodes=b&tables=a&blacklistedTables=b", "", nil, nil, 400, exclusiveMsg, cluster},
		{"subrange old, incremental old", base + "&subrangeIncrementalRepair=true&incrementalRepair=true", "2.0.17", nil, nil, 400, subrangeOld, clusterAndVersion},
		{"subrange true, incremental not checked", base + "&subrangeIncrementalRepair=true&incrementalRepair=true", "4.0.0", nil, nil, 0, "", clusterAndVersion},
		{"subrange, just too old", base + "&subrangeIncrementalRepair=true", "3.11.99", nil, nil, 400, subrangeOld, clusterAndVersion},
		{"incremental old, tables", base + "&incrementalRepair=TRUE&tables=a&blacklistedTables=b", "2.0.17", nil, nil, 400, incOld, clusterAndVersion},
		{"incremental version unparseable, tables", "clusterName=TestCluster&keyspace=k&owner=me&incrementalRepair=true&tables=a&blacklistedTables=b", "x.y", nil, nil, 404,
			`No cluster found with name "TestCluster"`, clusterAndVersion},
		{"version failure, tables", "clusterName=TestCluster&keyspace=k&owner=me&incrementalRepair=true&tables=a&blacklistedTables=b", "", down, nil, 500, versionFailed,
			append(slices.Clone(clusterAndVersion), `level=ERROR msg="`+versionFailed+`" error=down`)},
		{"version unknown, tables", base + "&incrementalRepair=true&tables=a&blacklistedTables=b", "", nil, nil, 400, blacklistMsg, clusterAndVersion},
		{"version not read when both are false", base + "&subrangeIncrementalRepair=false&incrementalRepair=FALSE", "", down, nil, 0, "", cluster},
		{"tables, timeout", base + "&tables=a&blacklistedTables=b&timeout=0", "", nil, nil, 400, blacklistMsg, cluster},
		{"force, timeout", base + "&force=yes&timeout=0", "", nil, nil, 400, forceMsg, cluster},
		{"timeout", base + "&timeout=0&force=TRUE", "", nil, nil, 400, timeoutMsg, cluster},
		{"empty is absent", base + "&segmentCountPerNode=&repairParallelism=&intensity=&incrementalRepair=&subrangeIncrementalRepair=" +
			"&datacenters=&nodes=b&tables=&blacklistedTables=b&force=&timeout=", "", down, nil, 0, "", cluster},
		{"empty is absent, other side", base + "&datacenters=a&nodes=&tables=a&blacklistedTables=", "", nil, nil, 0, "", cluster},
		// Both callers refuse integers that do not parse before this function; it reads them as 0.
		{"segments that do not parse", base + "&segmentCountPerNode=99999999999", "", nil, nil, 0, "", cluster},
		{"timeout that does not parse", base + "&timeout=abc", "", nil, nil, 400, timeoutMsg, cluster},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trace := &addRepairTrace{}
			e := newResourceServer(t)
			e.addCluster(t, "testcluster", core.ClusterStateActive, "127.0.0.1")
			storage.WithFaults(e.app.Storage, storage.Faults{ClusterDao: func(real storage.ClusterDAO) storage.ClusterDAO {
				return tracedAddRepairClusters{ClusterDAO: real, trace: trace, err: tc.storageErr}
			}})
			e.facade.GetCassandraVersionFn = func(_ context.Context, c core.Cluster) (string, error) {
				trace.events = append(trace.events, "GetCassandraVersion "+c.Name)
				return tc.version, tc.versionErr
			}
			// The capture checks the logger name; the trace leaves it out with the time.
			loggingtest.Capture(t, slog.NewTextHandler(trace, &slog.HandlerOptions{
				Level: slog.LevelDebug,
				ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
					if a.Key == slog.TimeKey || a.Key == logging.LoggerAttr {
						return slog.Attr{}
					}
					return a
				},
			}))
			q, err := url.ParseQuery(tc.query)
			if err != nil {
				t.Fatal(err)
			}

			status, msg, err := checkRequestForAddRepair(context.Background(), e.app, q)
			wantErr := tc.storageErr
			if tc.status != 0 {
				wantErr = nil // the request was refused before the failing read
			}
			if status != tc.status || msg != tc.msg || err != wantErr { //nolint:errorlint // the storage error must come back itself, not wrapped
				t.Errorf("got %d %q %v, want %d %q %v", status, msg, err, tc.status, tc.msg, wantErr)
			}
			if !slices.Equal(trace.events, tc.events) {
				t.Errorf("events:\n  %s\nwant:\n  %s", strings.Join(trace.events, "\n  "), strings.Join(tc.events, "\n  "))
			}
		})
	}
}

// A request without repairThreadCount takes the configured repairThreadCount; a request with
// one keeps it, even when it equals the default.
//
// Java: RepairRunResource.addRepairRun (repairThreadCountParam.orElse(config.getRepairThreadCount()))
func TestAddRepairRun_repairThreadCountFromConfig(t *testing.T) {
	const base = "/repair_run?clusterName=" + rrCluster + "&keyspace=" + rrKeyspace + "&owner=me"
	for _, tc := range []struct {
		query string
		want  int
	}{
		{"", 4},
		{"&repairThreadCount=2", 2},
		{"&repairThreadCount=1", 1},
	} {
		e := newRepairRunEnv(t)
		e.app.Config.RepairThreadCount = 4
		got := e.do("POST", base+tc.query, nil)
		if got.StatusCode != 201 {
			t.Fatalf("%q: %d %s", tc.query, got.StatusCode, got.Body)
		}
		s := runStatus(t, got)
		unit, err := e.app.Storage.RepairUnitDao().GetRepairUnit(context.Background(), core.MustParseUUID(s.RepairUnitID))
		if err != nil {
			t.Fatal(err)
		}
		if s.RepairThreadCount != tc.want || unit.RepairThreadCount != tc.want {
			t.Errorf("%q: status threads %d, unit threads %d, want %d", tc.query, s.RepairThreadCount, unit.RepairThreadCount, tc.want)
		}
	}
}

// The configured repairThreadCount does not pick the unit: Java's SQLite DAO looks a unit up
// by cluster, keyspace, tables, nodes and datacenters only, so a request without the parameter
// reuses an existing unit with another thread count, and its run has the unit's count. So does
// a request naming yet another count.
//
// Java: RepairUnitService.getOrCreateRepairUnit, MemoryRepairUnitDao.getRepairUnit(Builder)
// ("SELECT * FROM repair_unit WHERE cluster_name = ? AND keyspace_name = ? AND column_families
// = ? AND nodes = ? AND datacenters = ?")
func TestAddRepairRun_existingUnitWithOtherThreadCount(t *testing.T) {
	const base = "/repair_run?clusterName=" + rrCluster + "&keyspace=" + rrKeyspace + "&owner=me"
	e := newRepairRunEnv(t)
	first := e.do("POST", base, nil) // config default 1
	if first.StatusCode != 201 {
		t.Fatalf("first: %d %s", first.StatusCode, first.Body)
	}
	old := runStatus(t, first)
	if old.RepairThreadCount != 1 {
		t.Fatalf("first threads = %d", old.RepairThreadCount)
	}

	e.app.Config.RepairThreadCount = 4
	for _, query := range []string{"", "&repairThreadCount=2"} {
		got := e.do("POST", base+query, nil)
		if got.StatusCode != 201 {
			t.Fatalf("%q: %d %s", query, got.StatusCode, got.Body)
		}
		if s := runStatus(t, got); s.RepairUnitID != old.RepairUnitID || s.RepairThreadCount != 1 {
			t.Errorf("%q: unit %s threads %d, want the old unit %s with 1", query, s.RepairUnitID, s.RepairThreadCount, old.RepairUnitID)
		}
	}
}

// getSegments's debug line prints the deprecated segmentCount as the "configured value", as
// Java does, not segmentCountPerNode.
//
// Java: RepairRunResource.getSegments
func TestGetSegments_debugLinePrintsSegmentCount(t *testing.T) {
	e := newRepairRunEnv(t)
	e.app.Config.SegmentCount = 5
	e.app.Config.SegmentCountPerNode = 64
	rec := loggingtest.NewRecorder()
	r := newRepairRunResource(e.app, slog.New(rec))
	if got := r.getSegments(10, true, false, false); got != 10 {
		t.Errorf("segments = %d", got)
	}
	const want = "using given segment count 10 instead of configured value 5"
	records := rec.Records()
	if len(records) != 1 || records[0].Message != want || records[0].Level != slog.LevelDebug ||
		records[0].Logger() != repairRunResourceLogger {
		t.Errorf("records = %+v, want one DEBUG %q", records, want)
	}
}
