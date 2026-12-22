//go:build e2e

package tlse2e

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/e2e"
)

// run is the part of a RepairRunStatus the scenarios read.
type run struct {
	ID               string `json:"id"`
	State            string `json:"state"`
	TotalSegments    int    `json:"total_segments"`
	SegmentsRepaired int    `json:"segments_repaired"`
	LastEvent        string `json:"last_event"`
}

type segment struct {
	ID    string `json:"id"`
	State string `json:"state"`
}

func reaperLogs(svc string) (string, error) {
	return compose("logs", "--no-color", "--no-log-prefix", svc)
}

// scenario starts a scenario on Reaper service svc: it logs the scenario's duration at the end and
// fails it on any level=ERROR line svc wrote since then that matches none of expected (each
// expected pattern is listed with its reason in the scenario).
func scenario(t *testing.T, svc string, expected ...*regexp.Regexp) {
	t.Helper()
	start := time.Now()
	logsSince := start.Add(-time.Second) // tolerate a little clock skew with the Docker VM
	t.Cleanup(func() {
		t.Logf("%s took %s", t.Name(), time.Since(start).Round(time.Second))
		logs, err := reaperLogs(svc)
		if err != nil {
			t.Errorf("reading %s's log: %v", svc, err)
			return
		}
		if bad := e2e.UnexpectedErrors(logs, logsSince, expected); len(bad) > 0 {
			t.Errorf("unexpected errors in %s's log:\n%s", svc, strings.Join(bad, "\n"))
		}
	})
}

// reaperLogLines returns svc's log records since `since` that match re.
func reaperLogLines(t *testing.T, svc string, since time.Time, re *regexp.Regexp) []string {
	t.Helper()
	logs, err := reaperLogs(svc)
	if err != nil {
		t.Fatalf("reading %s's log: %v", svc, err)
	}
	return e2e.LogLines(logs, since.Add(-time.Second), re)
}

func call(t *testing.T, svc, method, path string, query url.Values, out any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := reapers[svc].Call(ctx, method, path, query, out); err != nil {
		t.Fatalf("%s: %v", svc, err)
	}
}

// register is POST /cluster?seedHost=seedHost on svc; it returns the status and body.
func register(t *testing.T, svc, seedHost string) (status int, body string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	st, b, err := reapers[svc].Do(ctx, http.MethodPost, "/cluster", url.Values{"seedHost": {seedHost}})
	if err != nil {
		t.Fatalf("%s: POST /cluster?seedHost=%s: %v", svc, seedHost, err)
	}
	return st, string(b)
}

// assertNodesUp checks that GET /cluster/testcluster on svc lists both nodes NORMAL - UP.
func assertNodesUp(t *testing.T, svc string) {
	t.Helper()
	var cl struct {
		Name        string `json:"name"`
		NodesStatus struct {
			EndpointStates []struct {
				Endpoints map[string]map[string][]struct {
					Endpoint string `json:"endpoint"`
					Status   string `json:"status"`
				} `json:"endpoints"`
			} `json:"endpointStates"`
		} `json:"nodes_status"`
	}
	call(t, svc, http.MethodGet, "/cluster/"+clusterName, nil, &cl)
	if cl.Name != clusterName {
		t.Errorf("cluster name = %q, want %q", cl.Name, clusterName)
	}
	if len(cl.NodesStatus.EndpointStates) == 0 {
		t.Fatal("no endpoint states")
	}
	statuses := map[string]string{}
	for _, dc := range cl.NodesStatus.EndpointStates[0].Endpoints {
		for _, rack := range dc {
			for _, e := range rack {
				statuses[e.Endpoint] = e.Status
			}
		}
	}
	if len(statuses) != len(nodes) {
		t.Errorf("endpoints = %v, want %d", statuses, len(nodes))
	}
	for ep, st := range statuses {
		if st != "NORMAL - UP" {
			t.Errorf("endpoint %s is %q, want \"NORMAL - UP\"", ep, st)
		}
	}
}

// repairToDone runs a full subrange repair of keyspace on svc (4 segments per node, PARALLEL,
// intensity 1.0) to DONE within 10 minutes and checks every segment is DONE.
func repairToDone(t *testing.T, svc, keyspace string) {
	t.Helper()
	var r run
	call(t, svc, http.MethodPost, "/repair_run", url.Values{
		"clusterName": {clusterName}, "keyspace": {keyspace}, "owner": {owner}, "cause": {"e2e-tls"},
		"repairParallelism": {"PARALLEL"}, "segmentCountPerNode": {"4"}, "intensity": {"1.0"},
		"incrementalRepair": {"false"},
	}, &r)
	t.Logf("run %s on %s: %d segments", r.ID, keyspace, r.TotalSegments)
	call(t, svc, http.MethodPut, "/repair_run/"+r.ID+"/state/RUNNING", nil, nil)
	err := e2e.Poll(context.Background(), fmt.Sprintf("run %s to be DONE", r.ID), 2*time.Second, 10*time.Minute, func() (bool, error) {
		call(t, svc, http.MethodGet, "/repair_run/"+r.ID, nil, &r)
		switch r.State {
		case "DONE":
			return true, nil
		case "ERROR", "ABORTED", "DELETED":
			return false, fmt.Errorf("run ended %s (last event %q)", r.State, r.LastEvent)
		}
		return false, nil
	})
	if err != nil {
		t.Fatalf("%v; last seen %s, %d/%d segments", err, r.State, r.SegmentsRepaired, r.TotalSegments)
	}
	var segs []segment
	call(t, svc, http.MethodGet, "/repair_run/"+r.ID+"/segments", nil, &segs)
	if len(segs) == 0 {
		t.Fatalf("run %s has no segments", r.ID)
	}
	done := 0
	for _, s := range segs {
		if s.State == "DONE" {
			done++
		}
	}
	if done != len(segs) {
		t.Errorf("run %s: %d of %d segments DONE", r.ID, done, len(segs))
	}
}

// assertRefused registers cassandra-1 as cluster name on svc, whose stores for name are wrong on
// one side: the registration must be refused, svc must list no cluster, and every "Unreachable
// host" line svc logged meanwhile must give a TLS cause (cause), so the refusal comes from the
// certificate and not from some other misconfiguration.
func assertRefused(t *testing.T, svc, name string, cause *regexp.Regexp) {
	t.Helper()
	since := time.Now()
	st, body := register(t, svc, "cassandra-1@"+name)
	t.Logf("register as %s: %d %s", name, st, body)
	if st >= 200 && st <= 299 {
		t.Fatalf("registration through untrusted TLS succeeded: %d %s", st, body)
	}
	var clusters []string
	call(t, svc, http.MethodGet, "/cluster", nil, &clusters)
	if len(clusters) != 0 {
		t.Errorf("clusters = %v, want none", clusters)
	}
	lines := reaperLogLines(t, svc, since, regexp.MustCompile(`msg="?Unreachable host`))
	if len(lines) == 0 {
		t.Fatalf("%s logged no Unreachable host line", svc)
	}
	for _, l := range lines {
		if !cause.MatchString(l) {
			t.Errorf("Unreachable host without a TLS cause matching %s: %s", cause, l)
		} else {
			t.Logf("cause: %s", l)
		}
	}
}
