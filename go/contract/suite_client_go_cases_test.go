//go:build contract

package contract

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"testing"
	"time"
)

// Cases for every HTTP call of reaper-client-go (client_go_calls.md), in the order a client
// lifecycle goes: register a cluster, schedule, run, pause, resume, abort, delete. Every request
// carries the client's Accept header. The file sorts after smoke_test.go (which expects no
// cluster) and before suite_client_go_client_test.go; it leaves no cluster, run or schedule.

// clientAccept is the Accept header reaper-client-go sends on every request.
const clientAccept = "application/json;q=0.9,text/plain"

const (
	zeroUUID = "00000000-0000-0000-0000-000000000000"
	runOwner = "contract"
	// waitState bounds the waits for a run or segment state.
	waitState = 90 * time.Second
)

// cg is a request as reaper-client-go sends it.
func cg(method, path string, query url.Values) Request {
	return Request{Method: method, Path: path, Query: query, Header: map[string]string{"Accept": clientAccept}}
}

func withCapture(r Request, capture map[string]string) Request {
	r.Capture = capture
	return r
}

func withUntil(r Request, path string, values ...string) Request {
	r.Until = &Until{Path: path, Values: values, Timeout: waitState}
	return r
}

// createRunQuery is CreateRepairRun(cluster, testKeyspace, runOwner, options) with the options
// below, as the client encodes them (lists comma-joined, segmentCount repeated). 64 segments per
// node at intensity 0.1 keep the run RUNNING for a minute or more on one node.
func createRunQuery() url.Values {
	return url.Values{
		"clusterName": {clusterName}, "keyspace": {testKeyspace}, "owner": {runOwner},
		"tables": {"t1,t2"}, "cause": {"contract"}, "segmentCountPerNode": {"64"}, "segmentCount": {"64"},
		"repairParallelism": {"PARALLEL"}, "intensity": {"0.1"}, "repairThreadCount": {"1"},
	}
}

var (
	// text compares a plain message sent under a JSON Content-Type, UUIDs masked.
	text = CompareOpts{TextBody: true, Text: TextMaskUUIDs}
	// runMoving masks what changes while a run runs: both servers repair the same ring, but
	// not in lock step.
	runMoving = CompareOpts{MaskKeys: []string{"state", "segments_repaired"}}
	// segmentsCompared compares the segments of a run as a set: same token ranges and replicas
	// (both servers cut the same ring), states and counters masked as they move.
	segmentsCompared = CompareOpts{UnorderedRoot: true, UnmaskKeys: []string{"baseRange", "tokenRanges"},
		MaskKeys: []string{"state", "failCount", "coordinatorHost", "hostID"}}
)

func TestClientGoCalls(t *testing.T) {
	ensureSchema(t)
	t.Cleanup(func() {
		if t.Failed() {
			cleanupClientGo(t)
		}
	})
	cluster := "/cluster/" + clusterName
	runPath := "/repair_run/{{run}}"
	scheduleQuery := url.Values{
		"clusterName": {clusterName}, "keyspace": {scheduleKeyspace}, "owner": {runOwner},
		"scheduleDaysBetween": {"7"}, "intensity": {"0.5"}, "segmentCountPerNode": {"4"},
		"repairParallelism": {"PARALLEL"},
	}

	runCases(t, []Case{
		// IsReaperUp, Login (the operator logs in on every reconcile).
		{Name: "is-reaper-up", Request: func() Request { r := cg(http.MethodHead, "/ping", nil); r.NoAuth = true; return r }()},
		{Name: "login-form", Request: func() Request {
			r := cg(http.MethodPost, "/login", nil)
			r.NoAuth, r.Form = true, url.Values{"username": {"admin"}, "password": {"admin"}, "rememberMe": {"false"}}
			return r
		}(), Compare: CompareOpts{Headers: []string{"Set-Cookie"}}},
		{Name: "login-wrong-password", Request: func() Request {
			r := cg(http.MethodPost, "/login", nil)
			r.NoAuth, r.Form = true, url.Values{"username": {"admin"}, "password": {"wrong"}, "rememberMe": {"false"}}
			return r
		}(), Compare: CompareOpts{Headers: []string{"Set-Cookie"}}},

		// GetClusterNames, AddCluster (operator), GetCluster.
		{Name: "cluster-names-empty", Request: cg(http.MethodGet, "/cluster", nil)},
		{Name: "cluster-add-unresolvable-seed", Request: cg(http.MethodPut, "/cluster/nosuchcluster",
			url.Values{"seedHost": {"nosuchhost.invalid"}}), Compare: text},
		{Name: "cluster-add-other-name", Request: cg(http.MethodPut, "/cluster/othername",
			url.Values{"seedHost": {seedHost}}), Compare: text},
		{Name: "cluster-add", Request: cg(http.MethodPut, cluster, url.Values{"seedHost": {seedHost}})},
		// The operator sends AddCluster on every reconcile.
		{Name: "cluster-add-existing", Request: cg(http.MethodPut, cluster, url.Values{"seedHost": {seedHost}})},
		{Name: "cluster-names", Request: cg(http.MethodGet, "/cluster", nil)},
		{Name: "cluster-get", Request: cg(http.MethodGet, cluster, nil)},
		{Name: "cluster-get-unknown", Request: cg(http.MethodGet, "/cluster/nosuchcluster", nil), Compare: text},

		// RepairSchedules, RepairSchedulesForCluster (the schedule itself is set up by hand).
		{Name: "schedules-empty", Request: cg(http.MethodGet, "/repair_schedule", nil)},
		{Name: "schedules-cluster-empty", Request: cg(http.MethodGet, "/repair_schedule/cluster/"+clusterName, nil)},
		{Name: "schedules-cluster-unknown", Request: cg(http.MethodGet, "/repair_schedule/cluster/nosuchcluster", nil)},
		{Name: "schedules", Setup: []Request{cg(http.MethodPost, "/repair_schedule", scheduleQuery)},
			Request: cg(http.MethodGet, "/repair_schedule", nil)},
		{Name: "schedules-cluster", Request: withCapture(cg(http.MethodGet, "/repair_schedule/cluster/"+clusterName, nil),
			map[string]string{"schedule": "0.id"})},

		// CreateRepairRun, RepairRuns, RepairRun.
		{Name: "run-create-unknown-keyspace", Request: cg(http.MethodPost, "/repair_run", url.Values{
			"clusterName": {clusterName}, "keyspace": {"nosuchkeyspace"}, "owner": {runOwner}}), Compare: text},
		{Name: "run-create", Request: withCapture(cg(http.MethodPost, "/repair_run", createRunQuery()),
			map[string]string{"run": "id"})},
		{Name: "runs-list-filtered", Request: cg(http.MethodGet, "/repair_run", url.Values{
			"cluster_name": {clusterName}, "keyspace_name": {testKeyspace}, "state": {"NOT_STARTED,RUNNING"}})},
		// RGO-39: Java's 400 is Jetty's HTML page, Go's Jersey's JSON.
		{Name: "runs-list-bad-state", Request: cg(http.MethodGet, "/repair_run", url.Values{"state": {"BOGUS"}}),
			Compare: CompareOpts{StatusOnly: true}},
		{Name: "run-get", Request: cg(http.MethodGet, runPath, nil)},
		{Name: "run-get-unknown", Request: cg(http.MethodGet, "/repair_run/"+zeroUUID, nil), Compare: text},

		// UpdateRepairRun, Start/Pause/ResumeRepairRun.
		{Name: "run-pause-not-started", Request: cg(http.MethodPut, runPath+"/state/PAUSED", nil), Compare: text},
		{Name: "run-intensity", Request: cg(http.MethodPut, runPath+"/intensity/0.5", nil)},
		{Name: "run-start", Request: cg(http.MethodPut, runPath+"/state/RUNNING", nil)},
		{Name: "run-pause", Request: cg(http.MethodPut, runPath+"/state/PAUSED", nil)},
		{Name: "run-get-paused", Request: withUntil(cg(http.MethodGet, runPath, nil), "state", "PAUSED"),
			Compare: CompareOpts{MaskKeys: []string{"segments_repaired"}}},
		{Name: "run-pause-paused", Request: cg(http.MethodPut, runPath+"/state/PAUSED", nil)},
		{Name: "run-intensity-paused", Request: cg(http.MethodPut, runPath+"/intensity/0.1", nil)},
		{Name: "run-resume", Request: cg(http.MethodPut, runPath+"/state/RUNNING", nil)},
		{Name: "run-get-running", Request: withUntil(cg(http.MethodGet, runPath, nil), "state", "RUNNING"),
			Compare: runMoving},

		// RepairRunSegments (wait for a started segment: its startTime is epoch millis),
		// AbortRepairRunSegment.
		{Name: "run-segments", Request: withCapture(withUntil(cg(http.MethodGet, runPath+"/segments", nil),
			"*.state", "RUNNING", "DONE"), map[string]string{"segment": "0.id"}), Compare: segmentsCompared},
		{Name: "run-segments-unknown", Request: cg(http.MethodGet, "/repair_run/"+zeroUUID+"/segments", nil), Compare: text},
		{Name: "segment-abort", Request: cg(http.MethodPost, runPath+"/segments/abort/{{segment}}", nil),
			Compare: CompareOpts{UnmaskKeys: []string{"baseRange", "tokenRanges"}}},
		// Both log the error under a random id.
		{Name: "segment-abort-unknown", Request: cg(http.MethodPost, runPath+"/segments/abort/"+zeroUUID, nil),
			Compare: CompareOpts{MaskKeys: []string{"message"}}},

		// Errors on a RUNNING run.
		{Name: "run-intensity-running", Request: cg(http.MethodPut, runPath+"/intensity/0.5", nil), Compare: text},
		{Name: "run-delete-running", Request: cg(http.MethodDelete, runPath, url.Values{"owner": {runOwner}}), Compare: text},
		// DeleteCluster without force (as the client sends it): the schedule refuses it first.
		{Name: "cluster-delete-with-schedule-and-run", Request: cg(http.MethodDelete, cluster, nil), Compare: text},

		// AbortRepairRun, DeleteRepairRun, PurgeRepairRuns.
		{Name: "run-abort", Request: cg(http.MethodPut, runPath+"/state/ABORTED", nil)},
		{Name: "run-delete-wrong-owner", Setup: []Request{withUntil(cg(http.MethodGet, runPath, nil), "state", "ABORTED")},
			Request: cg(http.MethodDelete, runPath, url.Values{"owner": {"someone-else"}}), Compare: text},
		{Name: "run-delete", Request: cg(http.MethodDelete, runPath, url.Values{"owner": {runOwner}})},
		{Name: "run-delete-unknown", Request: cg(http.MethodDelete, runPath, url.Values{"owner": {runOwner}}), Compare: text},
		// The client parses the body with strconv.Atoi: compared byte for byte.
		{Name: "runs-purge", Request: cg(http.MethodPost, "/repair_run/purge", nil), Compare: CompareOpts{TextBody: true}},

		// DELETE /cluster?force=true with a RUNNING run: Java deletes the cluster and its run,
		// Go refuses (Java bug fixed, decision 2026-12-16, RGO-38). The client never sends force.
		{Name: "cluster-delete-force-running-run",
			Setup: []Request{
				cg(http.MethodPut, "/repair_schedule/{{schedule}}", url.Values{"state": {"PAUSED"}}),
				cg(http.MethodDelete, "/repair_schedule/{{schedule}}", url.Values{"owner": {runOwner}}),
				withCapture(cg(http.MethodPost, "/repair_run", createRunQuery()), map[string]string{"run2": "id"}),
				cg(http.MethodPut, "/repair_run/{{run2}}/state/RUNNING", nil),
				withUntil(cg(http.MethodGet, "/repair_run/{{run2}}", nil), "state", "RUNNING"),
			},
			Request: cg(http.MethodDelete, cluster, url.Values{"force": {"true"}}),
			Compare: CompareOpts{TextBody: true, ExpectDifferent: &Different{
				Reason: "Java bug fixed: DELETE /cluster refuses while runs are RUNNING (decision 2026-12-16, RGO-38)",
				Go:     Expect{Status: http.StatusConflict, Body: `cluster "` + clusterName + `" cannot be deleted, as it has running repairs. Stop them first.`},
			}}},
	})

	// Bring Go to where Java is: run2 and the cluster gone.
	goOnly(t,
		cg(http.MethodPut, "/repair_run/{{run2}}/state/ABORTED", nil),
		withUntil(cg(http.MethodGet, "/repair_run/{{run2}}", nil), "state", "ABORTED"),
		cg(http.MethodDelete, "/repair_run/{{run2}}", url.Values{"owner": {runOwner}}),
		cg(http.MethodDelete, cluster, nil),
	)

	runCases(t, []Case{
		{Name: "cluster-names-after-force", Request: cg(http.MethodGet, "/cluster", nil)},
		{Name: "cluster-add-again", Request: cg(http.MethodPut, cluster, url.Values{"seedHost": {seedHost}})},
		{Name: "cluster-delete", Request: cg(http.MethodDelete, cluster, nil)},
		{Name: "cluster-delete-unknown", Request: cg(http.MethodDelete, "/cluster/nosuchcluster", nil)},
		{Name: "cluster-names-after-delete", Request: cg(http.MethodGet, "/cluster", nil)},
	})
}

// goOnly sends requests to the Go server only (each must answer below 400), for the cases
// where Java's state moved on by itself (an expected difference).
func goOnly(t *testing.T, reqs ...Request) {
	t.Helper()
	ctx := context.Background()
	for _, req := range reqs {
		resp, err := runner.sendUntil(ctx, runner.Go, req)
		if err != nil {
			t.Fatalf("go only: %v", err)
		}
		if resp.status >= 400 {
			t.Fatalf("go only: %s: status %d: %s", describe(req), resp.status, resp.body)
		}
	}
}

// cleanupClientGo removes, on both servers, what the client-go tests may have left after a
// failure: runs (aborted first), schedules (paused first) and the cluster. Errors are logged.
func cleanupClientGo(t *testing.T, extra ...Server) {
	ctx := context.Background()
	for _, s := range append([]Server{runner.Java, runner.Go}, extra...) {
		ids := func(path string) []map[string]any {
			resp, err := runner.do(ctx, s, Request{Path: path})
			if err != nil || resp.status != http.StatusOK {
				return nil
			}
			var list []map[string]any
			_ = json.Unmarshal(resp.body, &list)
			return list
		}
		do := func(method, path string, query url.Values) {
			resp, err := runner.do(ctx, s, Request{Method: method, Path: path, Query: query})
			if err != nil {
				t.Logf("cleanup %s: %s %s: %v", s.Name, method, path, err)
			} else if resp.status >= 400 {
				t.Logf("cleanup %s: %s %s: %d %s", s.Name, method, path, resp.status, resp.body)
			}
		}
		for _, run := range ids("/repair_run?cluster_name=" + clusterName) {
			id, _ := run["id"].(string)
			owner, _ := run["owner"].(string)
			if st, _ := run["state"].(string); st == "RUNNING" || st == "PAUSED" {
				do(http.MethodPut, "/repair_run/"+id+"/state/ABORTED", nil)
				time.Sleep(time.Second)
			}
			do(http.MethodDelete, "/repair_run/"+id, url.Values{"owner": {owner}})
		}
		for _, sch := range ids("/repair_schedule") {
			id, _ := sch["id"].(string)
			owner, _ := sch["owner"].(string)
			do(http.MethodPut, "/repair_schedule/"+id, url.Values{"state": {"PAUSED"}})
			do(http.MethodDelete, "/repair_schedule/"+id, url.Values{"owner": {owner}})
		}
		do(http.MethodDelete, "/cluster/"+clusterName, nil)
	}
}
