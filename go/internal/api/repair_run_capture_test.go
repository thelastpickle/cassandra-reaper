package api

// Replays the requests of testdata/java/repair_run (captured from a live Java Reaper, see the
// RGO-39 plan) against the Go server. The fake facade answers like the captured node: one node
// 127.0.0.1 in datacenter1 with the vnode tokens of cluster/tokens.txt, Murmur3Partitioner, and
// keyspace reaper_test holding t_stcs (STCS) and t_twcs (TWCS, blacklisted).
//
// Ids are only stable within a recording, so every UUID is masked in text bodies and Location.
// Status, Content-Type and Location are compared; text bodies byte for byte after masking (the
// 500 error ID by pattern); JSON bodies by shape: the same keys, value types and nulls.

import (
	"context"
	"encoding/json"
	"maps"
	"math/big"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

const (
	captureBaseQuery = "clusterName=testcluster&keyspace=reaper_test&owner=me"
	zeroUUID         = "00000000-0000-0000-0000-000000000000"
)

var uuidPattern = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)

func maskUUIDs(s string) string { return uuidPattern.ReplaceAllString(s, "<uuid>") }

// newRunCaptureEnv is a resource server with testcluster stored and a facade answering like the
// captured node, with the captured configuration (TWCS blacklisted, intensity 0.9, 16 segments
// per node, DATACENTER_AWARE, 30 minutes timeout).
func newRunCaptureEnv(t *testing.T) *resourceEnv {
	t.Helper()
	e := newResourceServer(t)
	cfg := e.app.Config
	cfg.BlacklistTwcsTables = true
	cfg.RepairIntensity = 0.9
	cfg.SegmentCountPerNode = 16
	cfg.RepairParallelism = core.RepairParallelismDatacenterAware
	cfg.HangingRepairTimeoutMins = 30

	cluster, err := core.NewClusterBuilder().WithName("testcluster").
		WithPartitioner("org.apache.cassandra.dht.Murmur3Partitioner").
		WithSeedHosts([]string{"127.0.0.1"}).WithState(core.ClusterStateActive).Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.app.Storage.ClusterDao().AddCluster(context.Background(), cluster); err != nil {
		t.Fatal(err)
	}

	var raw []string
	if err := json.Unmarshal(loadJavaCapture(t, "cluster/tokens.txt").Body, &raw); err != nil {
		t.Fatal(err)
	}
	var tokens []*big.Int
	for _, s := range raw {
		n, _ := new(big.Int).SetString(s, 10)
		tokens = append(tokens, n)
	}
	slices.SortFunc(tokens, (*big.Int).Cmp)
	var ring management.RangeToEndpoints
	for i, tok := range tokens {
		ring = append(ring, management.RangeEndpoints{
			Range:     []string{tok.String(), tokens[(i+1)%len(tokens)].String()},
			Endpoints: []string{"127.0.0.1"},
		})
	}
	hostID := core.NewTimeUUID().String()

	f := e.facade
	f.GetCassandraVersionFn = func(context.Context, core.Cluster) (string, error) { return "4.1.4", nil }
	f.GetTokensFn = func(context.Context, core.Cluster) ([]*big.Int, error) { return slices.Clone(tokens), nil }
	f.GetRangeToEndpointMapFn = func(context.Context, core.Cluster, string) (management.RangeToEndpoints, error) {
		return slices.Clone(ring), nil
	}
	f.GetEndpointToHostIDFn = func(context.Context, core.Cluster) (map[string]string, error) {
		return map[string]string{"127.0.0.1": hostID}, nil
	}
	f.TokenRangeToEndpointFn = func(context.Context, core.Cluster, string, core.Segment) []string { return []string{"127.0.0.1"} }
	f.NodeIsDirectlyAccessibleFn = func(string, string) bool { return true }
	f.GetDatacenterFn = func(context.Context, core.Cluster, string) (string, error) { return "datacenter1", nil }
	proxy := enginetest.NewFakeProxy("127.0.0.1")
	proxy.GetDatacenterFn = func(context.Context, string) (string, error) { return "datacenter1", nil }
	f.ConnectFn = func(context.Context, core.Cluster) (management.CassandraManagementProxy, error) { return proxy, nil }
	e.setTables("reaper_test",
		core.Table{Name: "t_stcs", CompactionStrategy: "org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy"},
		core.Table{Name: "t_twcs", CompactionStrategy: "org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy"})
	return e
}

// captureRun is the setup a capture needs: R1 is a run created with
// POST /repair_run?<base>&cause=capture&intensity=0.5&segmentCountPerNode=4, then put in state.
type captureRun struct {
	state   core.RunState
	present bool
}

func (e *resourceEnv) createCaptureRun(t *testing.T, state core.RunState) (core.RepairRun, core.RepairSegment) {
	t.Helper()
	got := e.do("POST", captureBase+"/repair_run?"+captureBaseQuery+"&cause=capture&intensity=0.5&segmentCountPerNode=4", nil)
	if got.StatusCode != 201 {
		t.Fatalf("create R1: %d %s", got.StatusCode, got.Body)
	}
	run := e.storedRun(t, runStatus(t, got).ID)
	if state != core.RunStateNotStarted {
		run = e.setRunState(t, run, state)
	}
	segs, err := e.app.Storage.RepairSegmentDao().GetRepairSegmentsForRun(context.Background(), run.ID)
	if err != nil || len(segs) == 0 {
		t.Fatalf("segments of R1: %d %v", len(segs), err)
	}
	return run, segs[0]
}

// jsonShape replaces every scalar of v by its JSON type name. Arrays keep their first element
// only (the number of elements depends on the recording); an array of scalars is "array" (the
// listed run may have datacenters in one recording and none in the other).
func jsonShape(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, val := range x {
			out[k] = jsonShape(val)
		}
		return out
	case []any:
		if len(x) == 0 {
			return "array"
		}
		if _, isObject := x[0].(map[string]any); !isObject {
			return "array"
		}
		return []any{jsonShape(x[0])}
	case nil:
		return "null"
	case string:
		return "string"
	case float64:
		return "number"
	case bool:
		return "bool"
	}
	return "?"
}

func shapeOf(t *testing.T, b []byte) string {
	t.Helper()
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatalf("%v: %s", err, b)
	}
	out, _ := json.Marshal(jsonShape(v))
	return string(out)
}

func TestRepairRunResource_matchesJavaCaptures(t *testing.T) {
	r1 := func(state core.RunState) captureRun { return captureRun{state: state, present: true} }
	none := captureRun{}
	for _, tc := range []struct {
		capture string
		setup   captureRun
		method  string
		target  string // {R} is R1's id, {S} one of its segments
		json    bool   // compare the body's shape
	}{
		{"post-no-cluster", none, "POST", "/repair_run?keyspace=reaper_test&owner=me", false},
		{"post-no-keyspace", none, "POST", "/repair_run?clusterName=testcluster&owner=me", false},
		{"post-no-owner", none, "POST", "/repair_run?clusterName=testcluster&keyspace=reaper_test", false},
		{"post-owner-empty", none, "POST", "/repair_run?clusterName=testcluster&keyspace=reaper_test&owner=", false},
		{"post-segcount-bad", none, "POST", "/repair_run?" + captureBaseQuery + "&segmentCountPerNode=1001", false},
		{"post-segcount-nan", none, "POST", "/repair_run?" + captureBaseQuery + "&segmentCountPerNode=abc", false},
		{"post-parallelism-bad", none, "POST", "/repair_run?" + captureBaseQuery + "&repairParallelism=foo", false},
		{"post-intensity-zero", none, "POST", "/repair_run?" + captureBaseQuery + "&intensity=0", false},
		{"post-intensity-nan", none, "POST", "/repair_run?" + captureBaseQuery + "&intensity=abc", false},
		{"post-incremental-bad", none, "POST", "/repair_run?" + captureBaseQuery + "&incrementalRepair=yes", false},
		{"post-subrange-bad", none, "POST", "/repair_run?" + captureBaseQuery + "&subrangeIncrementalRepair=yes", false},
		{"post-unknown-cluster", none, "POST", "/repair_run?clusterName=nope&keyspace=reaper_test&owner=me", false},
		{"post-dc-and-nodes", none, "POST", "/repair_run?" + captureBaseQuery + "&datacenters=datacenter1&nodes=127.0.0.1", false},
		{"post-tables-and-blacklist", none, "POST", "/repair_run?" + captureBaseQuery + "&tables=t_stcs&blacklistedTables=t_twcs", false},
		{"post-force-bad", none, "POST", "/repair_run?" + captureBaseQuery + "&force=yes", false},
		{"post-timeout-zero", none, "POST", "/repair_run?" + captureBaseQuery + "&timeout=0", false},
		{"post-unknown-keyspace", none, "POST", "/repair_run?clusterName=testcluster&keyspace=nope&owner=me", false},
		{"post-unknown-table", none, "POST", "/repair_run?" + captureBaseQuery + "&tables=nope", false},
		{"post-unknown-node", none, "POST", "/repair_run?" + captureBaseQuery + "&nodes=10.9.9.9", false},
		{"post-unknown-dc", none, "POST", "/repair_run?" + captureBaseQuery + "&datacenters=nodc", true},
		{"post-ok", none, "POST", "/repair_run?" + captureBaseQuery + "&cause=capture&intensity=0.5&segmentCountPerNode=4", true},
		{"post-ok-default", none, "POST", "/repair_run?" + captureBaseQuery, true},
		{"post-incremental", none, "POST", "/repair_run?" + captureBaseQuery + "&incrementalRepair=true", true},

		{"get-run", r1(core.RunStateNotStarted), "GET", "/repair_run/{R}", true},
		{"get-run-paused", r1(core.RunStatePaused), "GET", "/repair_run/{R}", true},
		{"get-run-aborted", r1(core.RunStateAborted), "GET", "/repair_run/{R}", true},
		{"get-run-missing", none, "GET", "/repair_run/" + zeroUUID, false},
		{"get-run-baduuid", none, "GET", "/repair_run/notauuid", false},
		{"get-segments", r1(core.RunStateNotStarted), "GET", "/repair_run/{R}/segments", true},
		{"get-segments-missing", none, "GET", "/repair_run/" + zeroUUID + "/segments", false},

		{"state-same", r1(core.RunStateNotStarted), "PUT", "/repair_run/{R}/state/NOT_STARTED", false},
		{"state-bad", r1(core.RunStateNotStarted), "PUT", "/repair_run/{R}/state/foo", false},
		{"state-missing-run", none, "PUT", "/repair_run/" + zeroUUID + "/state/RUNNING", false},
		{"state-unsupported", r1(core.RunStateNotStarted), "PUT", "/repair_run/{R}/state/PAUSED", false},
		{"state-start", r1(core.RunStateNotStarted), "PUT", "/repair_run/{R}/state/RUNNING", false},
		{"state-pause", r1(core.RunStateRunning), "PUT", "/repair_run/{R}/state/PAUSED", false},
		{"state-resume", r1(core.RunStatePaused), "PUT", "/repair_run/{R}/state/RUNNING", false},
		{"state-abort", r1(core.RunStatePaused), "PUT", "/repair_run/{R}/state/ABORTED", false},
		{"state-from-aborted", r1(core.RunStateAborted), "PUT", "/repair_run/{R}/state/RUNNING", false},
		{"state-lowercase", r1(core.RunStateNotStarted), "PUT", "/repair_run/{R}/state/aborted", false},

		{"intensity-ok", r1(core.RunStateNotStarted), "PUT", "/repair_run/{R}/intensity/0.7", false},
		{"intensity-paused", r1(core.RunStatePaused), "PUT", "/repair_run/{R}/intensity/0.7", false},
		{"intensity-running", r1(core.RunStateRunning), "PUT", "/repair_run/{R}/intensity/0.7", false},
		{"intensity-bad", r1(core.RunStateNotStarted), "PUT", "/repair_run/{R}/intensity/2", false},
		{"intensity-missing-run", none, "PUT", "/repair_run/" + zeroUUID + "/intensity/0.7", false},

		{"abort-seg-notrunning", r1(core.RunStateNotStarted), "POST", "/repair_run/{R}/segments/abort/{S}", false},
		{"abort-seg-paused", r1(core.RunStatePaused), "POST", "/repair_run/{R}/segments/abort/{S}", true},
		{"abort-seg-unknown", r1(core.RunStatePaused), "POST", "/repair_run/{R}/segments/abort/" + zeroUUID, false},
		{"abort-seg-missing-run", none, "POST", "/repair_run/" + zeroUUID + "/segments/abort/" + zeroUUID, false},
		{"abort-seg-baduuid", none, "POST", "/repair_run/notauuid/segments/abort/" + zeroUUID, false},

		{"delete-no-owner", r1(core.RunStateNotStarted), "DELETE", "/repair_run/{R}", false},
		{"delete-wrong-owner", r1(core.RunStateNotStarted), "DELETE", "/repair_run/{R}?owner=other", false},
		{"delete-running", r1(core.RunStateRunning), "DELETE", "/repair_run/{R}?owner=me", false},
		{"delete-missing", none, "DELETE", "/repair_run/" + zeroUUID + "?owner=me", false},
		{"delete-ok", r1(core.RunStateNotStarted), "DELETE", "/repair_run/{R}?owner=ME", false},
		{"purge", r1(core.RunStateNotStarted), "POST", "/repair_run/purge", false},

		{"list-all", r1(core.RunStateNotStarted), "GET", "/repair_run", true},
		{"list-state", r1(core.RunStateNotStarted), "GET", "/repair_run?state=NOT_STARTED,running", true},
		{"list-cluster-missing", none, "GET", "/repair_run?cluster_name=nope", false},
		{"list-cluster-all", r1(core.RunStateNotStarted), "GET", "/repair_run?cluster_name=all&limit=1", true},
		{"list-keyspace", r1(core.RunStateNotStarted), "GET", "/repair_run?keyspace_name=nope", false},
		{"list-limit-bad", none, "GET", "/repair_run?limit=x", false},
		{"list-limit-zero", r1(core.RunStateNotStarted), "GET", "/repair_run?limit=0", false},
		{"list-limit-neg", r1(core.RunStateNotStarted), "GET", "/repair_run?limit=-1", false},
		{"cluster-runs", r1(core.RunStateNotStarted), "GET", "/repair_run/cluster/testcluster", true},
		{"cluster-runs-limit", r1(core.RunStateNotStarted), "GET", "/repair_run/cluster/testcluster?limit=1", true},
		{"cluster-runs-limit-zero", r1(core.RunStateNotStarted), "GET", "/repair_run/cluster/testcluster?limit=0", false},
		{"cluster-runs-limit-neg", r1(core.RunStateNotStarted), "GET", "/repair_run/cluster/testcluster?limit=-1", false},
		{"cluster-runs-missing", r1(core.RunStateNotStarted), "GET", "/repair_run/cluster/nope", false},
	} {
		t.Run(tc.capture, func(t *testing.T) {
			want := loadJavaCapture(t, "repair_run/"+tc.capture+".txt")
			e := newRunCaptureEnv(t)
			target := tc.target
			if tc.setup.present {
				run, seg := e.createCaptureRun(t, tc.setup.state)
				target = strings.NewReplacer("{R}", run.ID.String(), "{S}", seg.ID.String()).Replace(target)
			}
			got := serve(e.server.AppHandler(), httptest.NewRequest(tc.method, captureBase+target, nil))
			compareRunCapture(t, got, want, tc.json)
		})
	}
}

// compareRunCapture compares got with the Java capture want (see the file comment).
func compareRunCapture(t *testing.T, got, want capturedResponse, asJSON bool) {
	t.Helper()
	if got.StatusCode != want.StatusCode {
		t.Errorf("status = %d, want %d (%s)", got.StatusCode, want.StatusCode, got.Body)
	}
	for _, h := range []string{"Content-Type"} {
		if g, w := got.Header.Get(h), want.Header.Get(h); g != w {
			t.Errorf("%s = %q, want %q", h, g, w)
		}
	}
	if g, w := maskUUIDs(got.Header.Get("Location")), maskUUIDs(want.Header.Get("Location")); g != w {
		t.Errorf("Location = %q, want %q", g, w)
	}
	switch {
	case asJSON:
		if g, w := shapeOf(t, got.Body), shapeOf(t, want.Body); g != w {
			t.Errorf("body shape = %s\nwant         %s", g, w)
		}
	case internalErrorBody.Match(want.Body):
		if !internalErrorBody.Match(got.Body) {
			t.Errorf("body = %s, want Dropwizard's 500", got.Body)
		}
	default:
		if g, w := maskUUIDs(string(got.Body)), maskUUIDs(string(want.Body)); g != w {
			t.Errorf("body = %q, want %q", g, w)
		}
	}
}

// post-incremental-conflict.txt: an incremental run exists, then the same tables are asked with
// incremental off and subrange on.
func TestRepairRunResource_matchesJavaCaptureIncrementalConflict(t *testing.T) {
	e := newRunCaptureEnv(t)
	if got := e.do("POST", captureBase+"/repair_run?"+captureBaseQuery+"&incrementalRepair=true", nil); got.StatusCode != 201 {
		t.Fatalf("incremental run: %d %s", got.StatusCode, got.Body)
	}
	got := e.do("POST", captureBase+"/repair_run?"+captureBaseQuery+"&incrementalRepair=false&subrangeIncrementalRepair=true", nil)
	compareRunCapture(t, got, loadJavaCapture(t, "repair_run/post-incremental-conflict.txt"), false)
}

// state-start-same-unit.txt: R1 RUNNING, then a second run of the same unit is started.
func TestRepairRunResource_matchesJavaCaptureStartSameUnit(t *testing.T) {
	e := newRunCaptureEnv(t)
	e.createCaptureRun(t, core.RunStateRunning)
	r2, _ := e.createCaptureRun(t, core.RunStateNotStarted)
	got := e.do("PUT", captureBase+"/repair_run/"+r2.ID.String()+"/state/RUNNING", nil)
	compareRunCapture(t, got, loadJavaCapture(t, "repair_run/state-start-same-unit.txt"), false)
}

// list-state-bad.txt is Jetty's HTML error page: Go answers Jersey's JSON 400 instead
// (deviation, see listRepairRuns). Only the status is compared.
func TestRepairRunResource_matchesJavaCaptureStateBad(t *testing.T) {
	want := loadJavaCapture(t, "repair_run/list-state-bad.txt")
	e := newRunCaptureEnv(t)
	got := e.do("GET", captureBase+"/repair_run?state=foo", nil)
	if got.StatusCode != want.StatusCode || string(got.Body) != `{"code":400,"message":"HTTP 400 Bad Request"}` {
		t.Errorf("%d %s", got.StatusCode, got.Body)
	}
}

// The values the captured POSTs and the Go server must agree on beyond the shape.
func TestRepairRunResource_matchesJavaCaptureValues(t *testing.T) {
	for _, tc := range []struct{ capture, query string }{
		{"post-ok", "&cause=capture&intensity=0.5&segmentCountPerNode=4"},
		{"post-ok-default", ""},
		{"post-incremental", "&incrementalRepair=true"},
	} {
		t.Run(tc.capture, func(t *testing.T) {
			e := newRunCaptureEnv(t)
			got := e.do("POST", captureBase+"/repair_run?"+captureBaseQuery+tc.query, nil)
			var g, w map[string]any
			if err := json.Unmarshal(got.Body, &g); err != nil {
				t.Fatalf("%v: %s", err, got.Body)
			}
			if err := json.Unmarshal(loadJavaCapture(t, "repair_run/"+tc.capture+".txt").Body, &w); err != nil {
				t.Fatal(err)
			}
			for _, k := range slices.Sorted(maps.Keys(w)) {
				switch k {
				case "id", "repair_unit_id", "creation_time", "current_time":
					continue
				}
				gv, _ := json.Marshal(g[k])
				wv, _ := json.Marshal(w[k])
				if string(gv) != string(wv) {
					t.Errorf("%s = %s, want %s", k, gv, wv)
				}
			}
		})
	}
}
