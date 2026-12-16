package api

// Replays the requests of testdata/java/cluster (captured from a live Java Reaper, see the RGO-38
// plan) against the Go server. The fake facade answers like the captured node: cluster name
// "Test Cluster", live node 127.0.0.1, and the nodes status, tables and tokens of the captures.
// Status, Content-Type, Location and the body are compared; text bodies byte for byte (the 500
// error ID by pattern), JSON bodies as JSON. Java's Vary: Accept-Encoding is not compared (no
// gzip in Go, RGO-35).

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"maps"
	"math/big"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

const captureBase = "http://127.0.0.1:18080" // the captured server; Location is built from it

// captureState is what is stored before the request.
type captureState int

const (
	stateEmpty       captureState = iota
	stateRegistered               // testcluster, seed 127.0.0.1
	stateSchedule                 // + a unit and a schedule
	stateScheduleRun              // + a run of that unit
)

// newCaptureEnv is a resource server whose facade answers like the captured node.
func newCaptureEnv(t *testing.T, state captureState) *resourceEnv {
	t.Helper()
	e := newResourceServer(t)
	f := e.facade
	f.GetClusterNameFn = func(_ context.Context, _ core.Cluster, endpoints []string) (string, error) {
		if !slices.Contains(endpoints, "127.0.0.1") {
			return "", io.ErrUnexpectedEOF // Java: the host does not resolve
		}
		return "Test Cluster", nil
	}
	f.GetPartitionerFn = func(context.Context, core.Cluster, []string) (string, error) {
		return "org.apache.cassandra.dht.Murmur3Partitioner", nil
	}
	e.setLiveNodes("127.0.0.1")
	var status struct {
		NodesStatus view.NodesStatus `json:"nodes_status"`
	}
	if err := json.Unmarshal(loadJavaCapture(t, "cluster/get-cluster.txt").Body, &status); err != nil {
		t.Fatal(err)
	}
	f.GetNodesStatusFn = func(context.Context, core.Cluster) (view.NodesStatus, error) { return status.NodesStatus, nil }
	var tables map[string][]string
	if err := json.Unmarshal(loadJavaCapture(t, "cluster/get-tables.txt").Body, &tables); err != nil {
		t.Fatal(err)
	}
	f.ListTablesByKeyspaceFn = func(context.Context, core.Cluster) (map[string][]string, error) { return tables, nil }
	var tokens []string
	if err := json.Unmarshal(loadJavaCapture(t, "cluster/tokens.txt").Body, &tokens); err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(tokens, func(a, b string) int { // the facade's numeric order (RGO-19)
		x, _ := new(big.Int).SetString(a, 10)
		y, _ := new(big.Int).SetString(b, 10)
		return x.Cmp(y)
	})
	f.GetTokensByNodeFn = func(context.Context, core.Cluster) (map[string][]string, error) {
		return map[string][]string{"127.0.0.1": tokens}, nil
	}

	if state >= stateRegistered {
		e.addCluster(t, "testcluster", core.ClusterStateActive, "127.0.0.1")
	}
	if state >= stateSchedule {
		unit := enginetest.AddRepairUnit(t, e.app.Storage, e.cluster(t, "testcluster"), "reaper_test")
		if _, err := e.app.Storage.RepairScheduleDao().AddRepairSchedule(context.Background(),
			core.NewRepairScheduleBuilder(unit.ID).WithDaysBetween(7).WithNextActivation(enginetest.FixedNow).
				WithRepairParallelism(core.RepairParallelismDatacenterAware).WithIntensity(0.9).WithSegmentCountPerNode(0)); err != nil {
			t.Fatal(err)
		}
		if state >= stateScheduleRun {
			enginetest.AddRunWithSegments(t, e.app.Storage, unit, 16)
		}
	}
	return e
}

// jsonEqual reports whether a and b hold the same JSON value.
func jsonEqual(t *testing.T, a, b []byte) bool {
	t.Helper()
	var x, y any
	if err := json.Unmarshal(a, &x); err != nil {
		t.Fatalf("%v: %s", err, a)
	}
	if err := json.Unmarshal(b, &y); err != nil {
		t.Fatalf("%v: %s", err, b)
	}
	return reflect.DeepEqual(x, y)
}

func TestClusterResource_matchesJavaCaptures(t *testing.T) {
	form := func(v url.Values) io.Reader { return strings.NewReader(v.Encode()) }
	for _, tc := range []struct {
		capture string
		state   captureState
		method  string
		target  string
		body    io.Reader // a form when set
		json    bool      // compare the body as JSON
	}{
		{"get-clusters-empty", stateEmpty, "GET", "/cluster", nil, false},
		{"get-clusters-after-delete", stateEmpty, "GET", "/cluster", nil, false},
		{"get-cluster-after-del-mixed", stateEmpty, "GET", "/cluster", nil, false},
		{"get-clusters", stateRegistered, "GET", "/cluster", nil, false},
		{"get-clusters-seed", stateRegistered, "GET", "/cluster?seedHost=127.0.0.1", nil, false},
		{"get-clusters-seed-ip", stateRegistered, "GET", "/cluster?seedHost=172.17.0.2", nil, false},
		{"post-no-seed", stateEmpty, "POST", "/cluster", nil, false},
		{"put-no-seed", stateRegistered, "PUT", "/cluster/testcluster", nil, false},
		{"post-empty-seed", stateEmpty, "POST", "/cluster?seedHost=", nil, false},
		{"post-unresolvable", stateEmpty, "POST", "/cluster?seedHost=nosuchhost.invalid", nil, false},
		{"post-bad-seed", stateEmpty, "POST", "/cluster?seedHost=127.0.0.1", nil, false},
		{"post-ok", stateRegistered, "POST", "/cluster?seedHost=127.0.0.1", nil, false},
		{"post-again", stateRegistered, "POST", "/cluster?seedHost=127.0.0.1", nil, false},
		{"post-at-name", stateRegistered, "POST", "/cluster?seedHost=127.0.0.1%40foo", nil, false},
		{"post-two-seeds", stateEmpty, "POST", "/cluster?seedHost=127.0.0.1,%20nosuchhost.invalid", nil, false},
		{"post-jmxport-bad", stateRegistered, "POST", "/cluster?seedHost=127.0.0.1&jmxPort=abc", nil, false},
		{"post-jmxport-empty", stateRegistered, "POST", "/cluster?seedHost=127.0.0.1&jmxPort=", nil, false},
		{"put-same", stateRegistered, "PUT", "/cluster/testcluster?seedHost=127.0.0.1", nil, false},
		{"put-other-name", stateRegistered, "PUT", "/cluster/other?seedHost=127.0.0.1", nil, false},
		{"post-auth", stateRegistered, "POST", "/cluster/auth", form(url.Values{"seedHost": {"127.0.0.1"}}), false},
		{"put-auth", stateRegistered, "PUT", "/cluster/auth/testcluster", form(url.Values{"seedHost": {"127.0.0.1"}}), false},
		{"post-auth-jmx", stateRegistered, "POST", "/cluster/auth", form(url.Values{"seedHost": {"127.0.0.1"}, "jmxUsername": {"u"}, "jmxPassword": {"p"}}), false},
		{"post-auth-bad-port", stateRegistered, "POST", "/cluster/auth", form(url.Values{"seedHost": {"127.0.0.1"}, "jmxPort": {"abc"}}), false},
		{"get-cluster", stateRegistered, "GET", "/cluster/testcluster", nil, true},
		{"get-cluster-limit", stateRegistered, "GET", "/cluster/testcluster?limit=1", nil, true},
		{"get-cluster-mixed-case", stateRegistered, "GET", "/cluster/TestCluster", nil, true},
		{"get-cluster-after-two", stateRegistered, "GET", "/cluster/testcluster", nil, true},
		{"get-cluster-limit-bad", stateRegistered, "GET", "/cluster/testcluster?limit=abc", nil, false},
		{"get-cluster-missing", stateRegistered, "GET", "/cluster/nope", nil, false},
		{"get-cluster-auth", stateRegistered, "GET", "/cluster/auth", nil, false},
		{"get-tables", stateRegistered, "GET", "/cluster/testcluster/tables", nil, true},
		{"get-tables-missing", stateRegistered, "GET", "/cluster/nope/tables", nil, false},
		{"delete-missing", stateRegistered, "DELETE", "/cluster/nope", nil, false},
		{"delete-force-bad", stateRegistered, "DELETE", "/cluster/nope?force=maybe", nil, false},
		{"delete-with-schedule", stateSchedule, "DELETE", "/cluster/testcluster", nil, false},
		{"delete-with-run", stateScheduleRun, "DELETE", "/cluster/testcluster", nil, false},
		{"delete-force", stateScheduleRun, "DELETE", "/cluster/testcluster?force=true", nil, false},
		{"delete-mixed-case", stateRegistered, "DELETE", "/cluster/TESTCLUSTER", nil, false},
		{"dc-availability", stateEmpty, "GET", "/reaper/datacenterAvailability", nil, false},
		{"tokens-unknown-host", stateRegistered, "GET", "/node/tokens/testcluster/10.9.9.9", nil, false},
		{"tokens-unknown-cluster", stateRegistered, "GET", "/node/tokens/nope/127.0.0.1", nil, false},
	} {
		t.Run(tc.capture, func(t *testing.T) {
			want := loadJavaCapture(t, "cluster/"+tc.capture+".txt")
			e := newCaptureEnv(t, tc.state)
			r := httptest.NewRequest(tc.method, captureBase+tc.target, tc.body)
			if tc.body != nil {
				r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			}
			got := serve(e.server.AppHandler(), r)

			switch {
			case tc.json:
				assertLikeCapture(t, capturedResponse{Response: got.Response}, capturedResponse{Response: want.Response}, "Content-Type", "Location")
				if !jsonEqual(t, got.Body, want.Body) {
					t.Errorf("body = %s\nwant   %s", got.Body, want.Body)
				}
			case internalErrorBody.Match(want.Body):
				assertLikeCapture(t, capturedResponse{Response: got.Response}, capturedResponse{Response: want.Response}, "Content-Type", "Location")
				if !internalErrorBody.Match(got.Body) {
					t.Errorf("body = %s, want Dropwizard's 500", got.Body)
				}
			default:
				assertLikeCapture(t, got, want, "Content-Type", "Location")
				if len(want.Body) == 0 && len(got.Body) != 0 {
					t.Errorf("body = %q, want none", got.Body)
				}
			}
		})
	}
}

// get-cluster-with-run.txt holds a run and a schedule whose ids and times only the live
// recording knows: compare the shape (top-level keys, the keys of each run and schedule) and
// the node-independent values.
func TestClusterResource_matchesJavaCaptureWithRun(t *testing.T) {
	want := loadJavaCapture(t, "cluster/get-cluster-with-run.txt")
	e := newCaptureEnv(t, stateScheduleRun)
	got := serve(e.server.AppHandler(), httptest.NewRequest("GET", captureBase+"/cluster/testcluster", nil))
	assertLikeCapture(t, capturedResponse{Response: got.Response}, capturedResponse{Response: want.Response}, "Content-Type")

	type status struct {
		Name            string           `json:"name"`
		SeedHosts       []string         `json:"seed_hosts"`
		RepairRuns      []map[string]any `json:"repair_runs"`
		RepairSchedules []map[string]any `json:"repair_schedules"`
		NodesStatus     json.RawMessage  `json:"nodes_status"`
		Rest            map[string]any   `json:"-"`
	}
	decode := func(b []byte) (status, []string) {
		var s status
		if err := json.Unmarshal(b, &s); err != nil {
			t.Fatal(err)
		}
		var top map[string]json.RawMessage
		if err := json.Unmarshal(b, &top); err != nil {
			t.Fatal(err)
		}
		return s, slices.Sorted(maps.Keys(top))
	}
	g, gKeys := decode(got.Body)
	w, wKeys := decode(want.Body)
	if !slices.Equal(gKeys, wKeys) || g.Name != w.Name || !slices.Equal(g.SeedHosts, w.SeedHosts) {
		t.Errorf("got %v %q %q, want %v %q %q", gKeys, g.Name, g.SeedHosts, wKeys, w.Name, w.SeedHosts)
	}
	if !jsonEqual(t, g.NodesStatus, w.NodesStatus) {
		t.Errorf("nodes_status = %s", g.NodesStatus)
	}
	if len(g.RepairRuns) != 1 || len(g.RepairSchedules) != 1 {
		t.Fatalf("runs %d, schedules %d", len(g.RepairRuns), len(g.RepairSchedules))
	}
	for _, pair := range [][2]map[string]any{{g.RepairRuns[0], w.RepairRuns[0]}, {g.RepairSchedules[0], w.RepairSchedules[0]}} {
		if gk, wk := slices.Sorted(maps.Keys(pair[0])), slices.Sorted(maps.Keys(pair[1])); !slices.Equal(gk, wk) {
			t.Errorf("keys = %v\nwant   %v", gk, wk)
		}
	}
	if g.RepairRuns[0]["total_segments"] != w.RepairRuns[0]["total_segments"] {
		t.Errorf("total_segments = %v, want %v", g.RepairRuns[0]["total_segments"], w.RepairRuns[0]["total_segments"])
	}
}

// tokens.txt lists the tokens in Java's hash order; Go keeps the facade's numeric order (user
// decision 2026-12-16), so the lists are compared as sets.
func TestNodeStatsResource_matchesJavaCaptureTokens(t *testing.T) {
	want := loadJavaCapture(t, "cluster/tokens.txt")
	e := newCaptureEnv(t, stateRegistered)
	got := serve(e.server.AppHandler(), httptest.NewRequest("GET", captureBase+"/node/tokens/testcluster/127.0.0.1", nil))
	assertLikeCapture(t, capturedResponse{Response: got.Response}, capturedResponse{Response: want.Response}, "Content-Type")
	var g, w []string
	if err := json.Unmarshal(got.Body, &g); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(want.Body, &w); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(slices.Sorted(slices.Values(g)), slices.Sorted(slices.Values(w))) {
		t.Errorf("tokens = %q, want the set %q", g, w)
	}
	if bytes.Equal(got.Body, want.Body) {
		t.Log("same order as Java")
	}
}
