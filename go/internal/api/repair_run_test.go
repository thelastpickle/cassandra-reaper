package api

import (
	"context"
	"errors"
	"maps"
	"math"
	"net/http/httptest"
	"net/url"
	"slices"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// newRepairRunResource is the resource of a resourceEnv, for the tests that call Java's
// @VisibleForTesting helpers directly.
func (e *resourceEnv) repairRunResource() *repairRunResource {
	return newRepairRunResource(e.app, e.server.logger)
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
