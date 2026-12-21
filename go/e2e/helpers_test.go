//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"
)

// run is the part of a RepairRunStatus the scenarios read.
type run struct {
	ID               string `json:"id"`
	State            string `json:"state"`
	Cause            string `json:"cause"`
	KeyspaceName     string `json:"keyspace_name"`
	RepairUnitID     string `json:"repair_unit_id"`
	TotalSegments    int    `json:"total_segments"`
	SegmentsRepaired int    `json:"segments_repaired"`
	Incremental      bool   `json:"incremental_repair"`
	LastEvent        string `json:"last_event"`
}

type segment struct {
	ID    string `json:"id"`
	State string `json:"state"`
}

type schedule struct {
	ID           string `json:"id"`
	KeyspaceName string `json:"keyspace_name"`
	State        string `json:"state"`
	RepairUnitID string `json:"repair_unit_id"`
	Owner        string `json:"owner"`
}

// scenario starts a scenario: it logs the scenario's duration at the end and fails it on any
// level=ERROR line Reaper wrote since then that matches none of expected (each expected pattern
// is listed with its reason in the scenario). The returned function moves the start of the log
// check (the restart scenario checks only the log written after the restart).
func scenario(t *testing.T, expected ...*regexp.Regexp) (resetLogStart func()) {
	t.Helper()
	start := time.Now()
	logsSince := start.Add(-time.Second) // tolerate a little clock skew with the Docker VM
	t.Cleanup(func() {
		t.Logf("%s took %s", t.Name(), time.Since(start).Round(time.Second))
		logs, err := compose("logs", "--no-color", "--no-log-prefix", "reaper")
		if err != nil {
			t.Errorf("reading Reaper's log: %v", err)
			return
		}
		if bad := UnexpectedErrors(logs, logsSince, expected); len(bad) > 0 {
			t.Errorf("unexpected errors in Reaper's log:\n%s", strings.Join(bad, "\n"))
		}
	})
	return func() { logsSince = time.Now().Add(-time.Second) }
}

// reaperLogLines returns Reaper's log records since `since` that match re.
func reaperLogLines(t *testing.T, since time.Time, re *regexp.Regexp) []string {
	t.Helper()
	logs, err := compose("logs", "--no-color", "--no-log-prefix", "reaper")
	if err != nil {
		t.Fatalf("reading Reaper's log: %v", err)
	}
	return LogLines(logs, since.Add(-time.Second), re)
}

func call(t *testing.T, method, path string, query url.Values, out any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := reaper.Call(ctx, method, path, query, out); err != nil {
		t.Fatal(err)
	}
}

// runQuery is POST /repair_run's query for keyspace with the given options on top of the
// common ones.
func runQuery(keyspace string, opts map[string]string) url.Values {
	q := url.Values{
		"clusterName": {clusterName}, "keyspace": {keyspace}, "owner": {owner}, "cause": {"e2e"},
		"repairParallelism": {"PARALLEL"},
	}
	for k, v := range opts {
		q.Set(k, v)
	}
	return q
}

func createRun(t *testing.T, keyspace string, opts map[string]string) run {
	t.Helper()
	var r run
	call(t, http.MethodPost, "/repair_run", runQuery(keyspace, opts), &r)
	t.Logf("run %s on %s: %d segments, unit %s", r.ID, keyspace, r.TotalSegments, r.RepairUnitID)
	return r
}

func setRunState(t *testing.T, id, state string) {
	t.Helper()
	call(t, http.MethodPut, "/repair_run/"+id+"/state/"+state, nil, nil)
}

func getRun(t *testing.T, id string) run {
	t.Helper()
	var r run
	call(t, http.MethodGet, "/repair_run/"+id, nil, &r)
	return r
}

func getSegments(t *testing.T, id string) []segment {
	t.Helper()
	var s []segment
	call(t, http.MethodGet, "/repair_run/"+id+"/segments", nil, &s)
	return s
}

func countSegments(segs []segment, state string) int {
	n := 0
	for _, s := range segs {
		if s.State == state {
			n++
		}
	}
	return n
}

// waitRun waits until the run is in state; a run that ends in another terminal state fails at once.
func waitRun(t *testing.T, id, state string, limit time.Duration) run {
	t.Helper()
	var r run
	err := Poll(context.Background(), fmt.Sprintf("run %s to be %s", id, state), 2*time.Second, limit, func() (bool, error) {
		r = getRun(t, id)
		if r.State == state {
			return true, nil
		}
		switch r.State {
		case "DONE", "ERROR", "ABORTED", "DELETED":
			return false, fmt.Errorf("run ended %s (last event %q)", r.State, r.LastEvent)
		}
		return false, nil
	})
	if err != nil {
		t.Fatalf("%v; last seen %s, %d/%d segments", err, r.State, r.SegmentsRepaired, r.TotalSegments)
	}
	return r
}

// waitSegmentsDone waits for at least n DONE segments of a RUNNING run.
func waitSegmentsDone(t *testing.T, id string, n int, limit time.Duration) {
	t.Helper()
	err := Poll(context.Background(), fmt.Sprintf("%d segment(s) of run %s DONE", n, id), time.Second, limit, func() (bool, error) {
		return countSegments(getSegments(t, id), "DONE") >= n, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func assertAllSegmentsDone(t *testing.T, id string) []segment {
	t.Helper()
	segs := getSegments(t, id)
	if len(segs) == 0 {
		t.Fatalf("run %s has no segments", id)
	}
	if done := countSegments(segs, "DONE"); done != len(segs) {
		t.Errorf("run %s: %d of %d segments DONE", id, done, len(segs))
	}
	return segs
}

// runsOfKeyspace lists the runs of a keyspace (each scenario has its own, so its own unit).
func runsOfKeyspace(t *testing.T, keyspace string) []run {
	t.Helper()
	var rs []run
	call(t, http.MethodGet, "/repair_run", url.Values{"cluster_name": {clusterName}, "keyspace_name": {keyspace}}, &rs)
	return rs
}

// scrape reads /prometheusMetrics on the admin port.
func scrape(t *testing.T) []byte {
	t.Helper()
	resp, err := http.Get(adminURL + "/prometheusMetrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close() //nolint:errcheck // response body, only read
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /prometheusMetrics: %d %v", resp.StatusCode, err)
	}
	return body
}

// triggerTime formats a schedule trigger time as the UI sends it, in UTC (Reaper's TZ).
func triggerTime(at time.Time) string {
	return at.UTC().Format("2006-01-02T15:04:05")
}

func createSchedule(t *testing.T, keyspace string, trigger time.Time, opts map[string]string) schedule {
	t.Helper()
	q := url.Values{
		"clusterName": {clusterName}, "keyspace": {keyspace}, "owner": {owner},
		"scheduleDaysBetween": {"1"}, "scheduleTriggerTime": {triggerTime(trigger)},
		"repairParallelism": {"PARALLEL"},
	}
	for k, v := range opts {
		q.Set(k, v)
	}
	// 201 with an empty body and a Location, as Java: find it by keyspace (one per scenario).
	call(t, http.MethodPost, "/repair_schedule", q, nil)
	var all []schedule
	call(t, http.MethodGet, "/repair_schedule/cluster/"+clusterName, nil, &all)
	var s schedule
	for _, x := range all {
		if x.KeyspaceName == keyspace {
			s = x
		}
	}
	if s.ID == "" {
		t.Fatalf("no schedule on %s in %+v", keyspace, all)
	}
	t.Logf("schedule %s on %s, unit %s", s.ID, keyspace, s.RepairUnitID)
	return s
}

// deleteSchedule pauses and deletes a schedule, so it fires no more.
func deleteSchedule(t *testing.T, id string) {
	t.Helper()
	call(t, http.MethodPut, "/repair_schedule/"+id, url.Values{"state": {"PAUSED"}}, nil)
	call(t, http.MethodDelete, "/repair_schedule/"+id, url.Values{"owner": {owner}}, nil)
}
