//go:build contract

package contract

import (
	"maps"
	"net/http"
	"net/url"
	"testing"
	"time"
)

// Cases for every REST call of the web UI (webui_calls.md), each sent as the UI sends it: the
// headers jQuery adds, form bodies where $.ajax posts `data`, query strings as $.param builds
// them, path segments as encodeURIComponent leaves them. TestWebUICalls has a case per kept call
// (and the errors the UI shows); TestWebUIFlow runs the UI's main flow in sequence with the
// token its own login returned. The file sorts after the suite_client_go_* files; it leaves no
// cluster, run or schedule.

const (
	// Accept headers of $.ajax: no dataType, dataType 'json', dataType 'text'.
	jqAccept     = "*/*"
	jqAcceptJSON = "application/json, text/javascript, */*; q=0.01"
	jqAcceptText = "text/plain, */*; q=0.01"
	// jqFormType is the Content-Type of $.ajax with a `data` object.
	jqFormType = "application/x-www-form-urlencoded; charset=UTF-8"
	webuiOwner = "webui"
)

// scheduleTriggerTime is the repair form's start time as it sends it (moment's
// "YYYY-MM-DDTHH:mm" in UTC): tomorrow, so the schedule never fires by itself during the suite.
var scheduleTriggerTime = time.Now().UTC().Add(24 * time.Hour).Format("2006-01-02T15:04")

// jq is a $.ajax call from a UI page: same origin (X-Requested-With), Accept */*, the token
// installed by $.ajaxSetup (the runner's Authorization).
func jq(method, path string, query url.Values) Request {
	return Request{Method: method, Path: path, Query: query,
		Header: map[string]string{"X-Requested-With": "XMLHttpRequest", "Accept": jqAccept}}
}

// jqForm is $.ajax({method: 'POST', data: form}).
func jqForm(path string, form url.Values) Request {
	r := withHeader(jq(http.MethodPost, path, nil), "Content-Type", jqFormType)
	r.Form = form
	return r
}

// withHeader returns r with one header set (the header map is copied).
func withHeader(r Request, name, value string) Request {
	h := maps.Clone(r.Header)
	if h == nil {
		h = map[string]string{}
	}
	h[name] = value
	r.Header = h
	return r
}

func noAuth(r Request) Request {
	r.NoAuth = true
	return r
}

// page is a browser loading a static UI page, with the jwtToken cookie when token is set.
func page(path, token string) Request {
	r := Request{Path: path, NoAuth: true, Header: map[string]string{"Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"}}
	if token != "" {
		r = withHeader(r, "Cookie", "jwtToken="+token)
	}
	return r
}

// loginForm is the login form's POST (rememberMe is the checkbox's checked value).
func loginForm(password, rememberMe string) Request {
	return noAuth(jqForm("/login", url.Values{"username": {"admin"}, "password": {password}, "rememberMe": {rememberMe}}))
}

// Add-cluster form bodies: with the JMX fields (the UI against Java, features say jmx) and
// without (the UI against Go).
func addClusterJavaForm(seed string) url.Values {
	return url.Values{"seedHost": {seed}, "jmxPort": {"7199"}, "jmxUsername": {""}, "jmxPassword": {""}}
}

func addClusterGoForm(seed string) url.Values { return url.Values{"seedHost": {seed}} }

// repairFormQuery is $.param(repair.params) of repair-form.jsx for a full repair with these
// fields filled (lists comma-joined); the fields the form always sends are included. 64 segments
// per node at intensity 0.1 keep a run going for a minute or more.
func repairFormQuery(keyspace, tables string) url.Values {
	return url.Values{
		"clusterName": {clusterName}, "keyspace": {keyspace}, "owner": {webuiOwner}, "tables": {tables},
		"segmentCountPerNode": {"64"}, "repairParallelism": {"PARALLEL"}, "intensity": {"0.1"},
		"cause": {"contract web ui"}, "incrementalRepair": {"false"}, "repairThreadCount": {"1"},
		"force": {"false"}, "adaptive": {"false"}, "percentUnrepairedThreshold": {"-1"},
	}
}

// scheduleFormQuery is the same form for a schedule.
func scheduleFormQuery() url.Values {
	q := repairFormQuery(scheduleKeyspace, "t1")
	q.Set("scheduleTriggerTime", scheduleTriggerTime)
	q.Set("scheduleDaysBetween", "7")
	return q
}

// schedulePatch is the edit dialog's fetch: JSON body, Authorization and Content-Type set by
// hand, no X-Requested-With. Unedited fields carry the schedule's JSON values, edited ones the
// input's string (here intensity and the interval).
func schedulePatch(authorization string) Request {
	return Request{Method: http.MethodPatch, Path: "/repair_schedule/{{schedule}}",
		Header: map[string]string{"Accept": jqAccept, "Authorization": authorization},
		JSON: map[string]any{"owner": webuiOwner, "repair_parallelism": "PARALLEL", "intensity": "0.2",
			"scheduled_days_between": "3", "segment_count_per_node": 64, "percent_unrepaired_threshold": -1,
			"adaptive": false}}
}

func runListQuery(cluster string) url.Values {
	return url.Values{"cluster_name": {cluster}, "limit": {"10"}}
}

// staticPage compares a static page by status and headers: the images embed different UI builds.
var staticPage = CompareOpts{IgnoreBody: true}

func TestWebUICalls(t *testing.T) {
	ensureSchema(t)
	t.Cleanup(func() {
		if t.Failed() {
			cleanupClientGo(t)
		}
	})
	cluster := "/cluster/" + clusterName
	runPath := "/repair_run/{{uiRun}}"

	runCases(t, []Case{
		// The login page: features, the navbar's ping, the page itself, the guard on the others.
		{Name: "webui-features", Request: noAuth(withHeader(jq(http.MethodGet, "/reaper/features", nil), "Accept", jqAcceptJSON)),
			Compare: CompareOpts{ExpectDifferent: &Different{Reason: "Go-only: UI feature flags (RGO-42)",
				Go: Expect{Status: http.StatusOK, Body: `{"snapshots":false,"diagEvents":false,"nodeStats":false,"jmx":false}`}}}},
		{Name: "webui-ping-logged-out", Request: noAuth(jq(http.MethodGet, "/ping", nil))},
		{Name: "webui-page-login", Request: page("/webui/login.html", ""), Compare: staticPage},
		{Name: "webui-page-root-no-cookie", Request: page("/webui", "")},
		{Name: "webui-page-index-no-cookie", Request: page("/webui/index.html", "")},
		{Name: "webui-login-wrong-password", Request: loginForm("wrong", "false"), Compare: CompareOpts{Headers: []string{"Set-Cookie"}}},
		{Name: "webui-login-remember-me", Request: loginForm("admin", "true"), Compare: CompareOpts{Headers: []string{"Set-Cookie"}}},
		{Name: "webui-login", Request: withCapture(loginForm("admin", "false"), map[string]string{"jwt": "token"}),
			Compare: CompareOpts{Headers: []string{"Set-Cookie"}}},

		// The pages with the jwtToken cookie the login set.
		{Name: "webui-page-root", Request: page("/webui", "{{jwt}}"),
			Compare: CompareOpts{ExpectDifferent: &Different{
				Reason: "Go redirects /webui to the relative webui/: the UI's relative asset paths miss at /webui (decision 2026-12-20, webui rewrite)",
				Go:     Expect{Status: http.StatusFound}}}},
		{Name: "webui-page-root-slash", Request: page("/webui/", "{{jwt}}"), Compare: staticPage},
		{Name: "webui-page-index", Request: page("/webui/index.html", "{{jwt}}"), Compare: staticPage},
		{Name: "webui-page-repair", Request: page("/webui/repair.html", "{{jwt}}"), Compare: staticPage},
		{Name: "webui-page-schedules", Request: page("/webui/schedules.html", "{{jwt}}"), Compare: staticPage},
		{Name: "webui-page-segments", Request: page("/webui/segments.html", "{{jwt}}"), Compare: staticPage},
		{Name: "webui-ping", Request: jq(http.MethodGet, "/ping", nil)},

		// Clusters: list, add-cluster form (both encodings), cluster view, node popup.
		{Name: "webui-cluster-names-empty", Request: jq(http.MethodGet, "/cluster", nil)},
		{Name: "webui-cluster-add-bad-seed-java-form", Request: jqForm("/cluster/auth", addClusterJavaForm("nosuchhost.invalid")), Compare: text},
		{Name: "webui-cluster-add-bad-seed-go-form", Request: jqForm("/cluster/auth", addClusterGoForm("nosuchhost.invalid")), Compare: text},
		{Name: "webui-cluster-add-java-form", Request: jqForm("/cluster/auth", addClusterJavaForm(seedHost))},
		{Name: "webui-cluster-names-java-form", Request: jq(http.MethodGet, "/cluster", nil)},
		{Name: "webui-cluster-delete-empty", Request: jq(http.MethodDelete, cluster, nil)},
		{Name: "webui-cluster-add-go-form", Request: jqForm("/cluster/auth", addClusterGoForm(seedHost))},
		{Name: "webui-cluster-add-again", Request: jqForm("/cluster/auth", addClusterGoForm(seedHost))},
		{Name: "webui-cluster-names", Request: jq(http.MethodGet, "/cluster", nil)},
		{Name: "webui-cluster-status", Request: withCapture(jq(http.MethodGet, cluster, nil),
			map[string]string{"uiHost": "nodes_status.endpointStates.0.endpointNames.0"})},
		{Name: "webui-cluster-status-unknown", Request: jq(http.MethodGet, "/cluster/nosuchcluster", nil), Compare: text},
		{Name: "webui-cluster-tables", Request: jq(http.MethodGet, cluster+"/tables", nil)},
		{Name: "webui-datacenter-availability", Request: jq(http.MethodGet, "/reaper/datacenterAvailability", nil)},
		// Token order: Go ascending, Java hash order (decision 2026-12-16): compared as sets.
		{Name: "webui-node-tokens", Request: jq(http.MethodGet, "/node/tokens/"+clusterName+"/{{uiHost}}", nil),
			Compare: CompareOpts{UnorderedRoot: true}},

		// Hidden features (N/A on Go): the Go UI never calls them, and Go keeps them dropped.
		{Name: "webui-na-snapshots", Request: jq(http.MethodGet, "/snapshot/cluster/"+clusterName+"/{{uiHost}}", nil),
			Compare: CompareOpts{ExpectDifferent: Dropped("snapshots")}},
		{Name: "webui-na-diag-events", Request: jq(http.MethodGet, "/diag_event/subscription", url.Values{"clusterName": {clusterName}}),
			Compare: CompareOpts{ExpectDifferent: Dropped("diagnostic events")}},
		{Name: "webui-na-node-tpstats", Request: withHeader(jq(http.MethodGet, "/node/tpstats/"+clusterName+"/{{uiHost}}", nil), "Accept", jqAcceptJSON),
			Compare: CompareOpts{ExpectDifferent: Dropped("node stats")}},
		{Name: "webui-na-node-dropped", Request: withHeader(jq(http.MethodGet, "/node/dropped/"+clusterName+"/{{uiHost}}", nil), "Accept", jqAcceptJSON),
			Compare: CompareOpts{ExpectDifferent: Dropped("node stats")}},
		{Name: "webui-na-node-latencies", Request: withHeader(jq(http.MethodGet, "/node/clientRequestLatencies/"+clusterName+"/{{uiHost}}", nil), "Accept", jqAcceptJSON),
			Compare: CompareOpts{ExpectDifferent: Dropped("node stats")}},
		{Name: "webui-na-node-compactions", Request: withHeader(jq(http.MethodGet, "/node/compactions/"+clusterName+"/{{uiHost}}", nil), "Accept", jqAcceptJSON),
			Compare: CompareOpts{ExpectDifferent: Dropped("node stats")}},

		// Repair runs: the repair form, the run list (both of its queries), the run's buttons.
		{Name: "webui-runs-empty", Request: jq(http.MethodGet, "/repair_run", nil)},
		{Name: "webui-runs-all-empty", Request: jq(http.MethodGet, "/repair_run", runListQuery("all"))},
		{Name: "webui-run-create-unknown-keyspace", Request: jq(http.MethodPost, "/repair_run", repairFormQuery("nosuchkeyspace", "t1")), Compare: text},
		{Name: "webui-run-create", Request: withCapture(jq(http.MethodPost, "/repair_run", repairFormQuery(testKeyspace, "t1,t2")),
			map[string]string{"uiRun": "id"})},
		{Name: "webui-runs", Request: jq(http.MethodGet, "/repair_run", nil)},
		{Name: "webui-runs-all", Request: jq(http.MethodGet, "/repair_run", runListQuery("all"))},
		{Name: "webui-runs-cluster", Request: jq(http.MethodGet, "/repair_run", runListQuery(clusterName))},
		{Name: "webui-run-segments-not-started", Request: jq(http.MethodGet, runPath+"/segments", nil), Compare: segmentsCompared},
		{Name: "webui-run-start", Request: jq(http.MethodPut, runPath+"/state/RUNNING", nil)},
		{Name: "webui-runs-running", Request: withUntil(jq(http.MethodGet, "/repair_run", runListQuery(clusterName)), "0.state", "RUNNING"),
			Compare: runMoving},
		{Name: "webui-run-segments", Request: withCapture(withUntil(jq(http.MethodGet, runPath+"/segments", nil),
			"*.state", "RUNNING", "DONE"), map[string]string{"uiSegment": "0.id"}), Compare: segmentsCompared},
		{Name: "webui-segment-abort", Request: jq(http.MethodPost, runPath+"/segments/abort/{{uiSegment}}", nil),
			Compare: CompareOpts{UnmaskKeys: []string{"baseRange", "tokenRanges"}}},
		{Name: "webui-segment-abort-unknown", Request: jq(http.MethodPost, runPath+"/segments/abort/"+zeroUUID, nil),
			Compare: CompareOpts{MaskKeys: []string{"message"}}},
		{Name: "webui-run-pause", Request: jq(http.MethodPut, runPath+"/state/PAUSED", nil)},
		{Name: "webui-runs-paused", Request: withUntil(jq(http.MethodGet, "/repair_run", runListQuery(clusterName)), "0.state", "PAUSED"),
			Compare: CompareOpts{MaskKeys: []string{"segments_repaired"}}},
		{Name: "webui-run-intensity", Request: jq(http.MethodPut, runPath+"/intensity/0.5", nil)},
		{Name: "webui-run-resume", Request: jq(http.MethodPut, runPath+"/state/RUNNING", nil)},
		{Name: "webui-runs-resumed", Request: withUntil(jq(http.MethodGet, "/repair_run", runListQuery(clusterName)), "0.state", "RUNNING"),
			Compare: runMoving},
		// The UI offers neither on a RUNNING run; a stale page can still send them.
		{Name: "webui-run-intensity-running", Request: jq(http.MethodPut, runPath+"/intensity/0.2", nil), Compare: text},
		{Name: "webui-run-delete-running", Request: jq(http.MethodDelete, runPath, url.Values{"owner": {webuiOwner}}), Compare: text},
		{Name: "webui-run-abort", Request: jq(http.MethodPut, runPath+"/state/ABORTED", nil)},
		{Name: "webui-runs-aborted", Request: withUntil(jq(http.MethodGet, "/repair_run", runListQuery(clusterName)), "0.state", "ABORTED"),
			Compare: CompareOpts{MaskKeys: []string{"segments_repaired"}}},
		{Name: "webui-run-delete", Request: jq(http.MethodDelete, runPath, url.Values{"owner": {webuiOwner}})},
		{Name: "webui-runs-after-delete", Request: jq(http.MethodGet, "/repair_run", runListQuery(clusterName))},

		// Schedules: the schedule form, the list, its buttons and the edit dialog.
		{Name: "webui-schedules-empty", Request: jq(http.MethodGet, "/repair_schedule", nil)},
		{Name: "webui-schedule-create", Request: jq(http.MethodPost, "/repair_schedule", scheduleFormQuery())},
		{Name: "webui-schedules", Request: withCapture(jq(http.MethodGet, "/repair_schedule", nil), map[string]string{"schedule": "0.id"})},
		{Name: "webui-schedule-create-again", Request: jq(http.MethodPost, "/repair_schedule", scheduleFormQuery()), Compare: text},
		{Name: "webui-schedule-pause", Request: jq(http.MethodPut, "/repair_schedule/{{schedule}}", url.Values{"state": {"PAUSED"}})},
		{Name: "webui-schedule-activate", Request: jq(http.MethodPut, "/repair_schedule/{{schedule}}", url.Values{"state": {"ACTIVE"}})},
		{Name: "webui-schedule-edit", Request: schedulePatch("Bearer {{jwt}}")},
		{Name: "webui-schedules-edited", Request: jq(http.MethodGet, "/repair_schedule", nil)},
		{Name: "webui-schedule-run-now", Request: withHeader(jq(http.MethodPost, "/repair_schedule/start/{{schedule}}", nil), "Accept", jqAcceptText)},
		{Name: "webui-schedule-run-now-unknown", Request: withHeader(jq(http.MethodPost, "/repair_schedule/start/"+zeroUUID, nil), "Accept", jqAcceptText), Compare: text},
		{Name: "webui-schedule-run", Request: withCapture(withUntil(jq(http.MethodGet, "/repair_run", runListQuery(clusterName)), "0.state", "RUNNING"),
			map[string]string{"uiSchedRun": "0.id"}), Compare: runMoving},
		{Name: "webui-cluster-delete-with-schedule", Request: jq(http.MethodDelete, cluster, nil), Compare: text},
		{Name: "webui-schedule-delete-active", Request: jq(http.MethodDelete, "/repair_schedule/{{schedule}}", url.Values{"owner": {webuiOwner}}), Compare: text},
		{Name: "webui-schedule-run-abort", Request: jq(http.MethodPut, "/repair_run/{{uiSchedRun}}/state/ABORTED", nil)},
		{Name: "webui-schedule-run-delete",
			Setup:   []Request{withUntil(jq(http.MethodGet, "/repair_run", runListQuery(clusterName)), "0.state", "ABORTED")},
			Request: jq(http.MethodDelete, "/repair_run/{{uiSchedRun}}", url.Values{"owner": {webuiOwner}})},
		{Name: "webui-schedule-pause-again", Request: jq(http.MethodPut, "/repair_schedule/{{schedule}}", url.Values{"state": {"PAUSED"}})},
		{Name: "webui-schedule-delete", Request: jq(http.MethodDelete, "/repair_schedule/{{schedule}}", url.Values{"owner": {webuiOwner}})},
		{Name: "webui-schedules-after-delete", Request: jq(http.MethodGet, "/repair_schedule", nil)},

		{Name: "webui-cluster-delete", Request: jq(http.MethodDelete, cluster, nil)},
		{Name: "webui-cluster-delete-unknown", Request: jq(http.MethodDelete, cluster, nil)},
		{Name: "webui-cluster-names-after-delete", Request: jq(http.MethodGet, "/cluster", nil)},
	})
}

// TestWebUIFlow is the UI's main flow, in order, with the token the flow's own login returned:
// login → add cluster → cluster view → create schedule → pause and activate it → run it now →
// the run and its segments → pause, change intensity, resume → abort a segment → abort the
// run → delete the run, the schedule and the cluster.
func TestWebUIFlow(t *testing.T) {
	ensureSchema(t)
	t.Cleanup(func() {
		if t.Failed() {
			cleanupClientGo(t)
		}
	})
	const bearer = "Bearer {{flowJWT}}"
	ui := func(method, path string, query url.Values) Request {
		return withHeader(jq(method, path, query), "Authorization", bearer)
	}
	cluster := "/cluster/" + clusterName
	runPath := "/repair_run/{{flowRun}}"
	runs := func() Request { return ui(http.MethodGet, "/repair_run", runListQuery(clusterName)) }

	runCases(t, []Case{
		{Name: "flow-login", Request: withCapture(loginForm("admin", "false"), map[string]string{"flowJWT": "token"})},
		{Name: "flow-page-index", Request: page("/webui/index.html", "{{flowJWT}}"), Compare: staticPage},
		{Name: "flow-cluster-add", Request: withHeader(jqForm("/cluster/auth", addClusterGoForm(seedHost)), "Authorization", bearer)},
		{Name: "flow-cluster-names", Request: ui(http.MethodGet, "/cluster", nil)},
		// The cluster view with nodes_status, read twice: nothing in it is masked.
		{Name: "flow-cluster-status", Request: ui(http.MethodGet, cluster, nil)},
		{Name: "flow-cluster-status-again", Request: ui(http.MethodGet, cluster, nil)},
		{Name: "flow-cluster-tables", Request: ui(http.MethodGet, cluster+"/tables", nil)},

		{Name: "flow-schedule-create", Request: ui(http.MethodPost, "/repair_schedule", scheduleFormQuery())},
		{Name: "flow-schedules", Request: withCapture(ui(http.MethodGet, "/repair_schedule", nil), map[string]string{"schedule": "0.id"})},
		{Name: "flow-schedule-pause", Request: ui(http.MethodPut, "/repair_schedule/{{schedule}}", url.Values{"state": {"PAUSED"}})},
		{Name: "flow-schedule-activate", Request: ui(http.MethodPut, "/repair_schedule/{{schedule}}", url.Values{"state": {"ACTIVE"}})},
		{Name: "flow-schedule-start", Request: withHeader(ui(http.MethodPost, "/repair_schedule/start/{{schedule}}", nil), "Accept", jqAcceptText)},
		{Name: "flow-run", Request: withCapture(withUntil(runs(), "0.state", "RUNNING"), map[string]string{"flowRun": "0.id"}),
			Compare: runMoving},
		{Name: "flow-run-segments", Request: withUntil(ui(http.MethodGet, runPath+"/segments", nil), "*.state", "RUNNING", "DONE"),
			Compare: segmentsCompared},

		{Name: "flow-run-pause", Request: ui(http.MethodPut, runPath+"/state/PAUSED", nil)},
		{Name: "flow-run-paused", Request: withUntil(runs(), "0.state", "PAUSED"), Compare: CompareOpts{MaskKeys: []string{"segments_repaired"}}},
		{Name: "flow-run-intensity", Request: ui(http.MethodPut, runPath+"/intensity/0.5", nil)},
		{Name: "flow-run-resume", Request: ui(http.MethodPut, runPath+"/state/RUNNING", nil)},
		{Name: "flow-run-running", Request: withUntil(runs(), "0.state", "RUNNING"), Compare: runMoving},

		// The first segment of the list: running or not, both servers put it back to
		// NOT_STARTED with failCount + 1.
		{Name: "flow-run-segments-running", Request: withCapture(withUntil(ui(http.MethodGet, runPath+"/segments", nil),
			"*.state", "RUNNING", "DONE"), map[string]string{"flowSegment": "0.id"}), Compare: segmentsCompared},
		{Name: "flow-segment-abort", Request: ui(http.MethodPost, runPath+"/segments/abort/{{flowSegment}}", nil),
			Compare: CompareOpts{UnmaskKeys: []string{"baseRange", "tokenRanges"}}},

		{Name: "flow-run-abort", Request: ui(http.MethodPut, runPath+"/state/ABORTED", nil)},
		{Name: "flow-run-aborted", Request: withUntil(runs(), "0.state", "ABORTED"), Compare: CompareOpts{MaskKeys: []string{"segments_repaired"}}},
		{Name: "flow-run-delete", Request: ui(http.MethodDelete, runPath, url.Values{"owner": {webuiOwner}})},
		{Name: "flow-runs-after-delete", Request: runs()},
		{Name: "flow-schedule-pause-for-delete", Request: ui(http.MethodPut, "/repair_schedule/{{schedule}}", url.Values{"state": {"PAUSED"}})},
		{Name: "flow-schedule-delete", Request: ui(http.MethodDelete, "/repair_schedule/{{schedule}}", url.Values{"owner": {webuiOwner}})},
		{Name: "flow-schedules-after-delete", Request: ui(http.MethodGet, "/repair_schedule", nil)},
		{Name: "flow-cluster-delete", Request: ui(http.MethodDelete, cluster, nil)},
		{Name: "flow-cluster-names-after-delete", Request: ui(http.MethodGet, "/cluster", nil)},
	})
}
