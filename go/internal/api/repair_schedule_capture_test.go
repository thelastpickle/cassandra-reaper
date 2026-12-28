package api

// Replays the requests of testdata/java/repair_schedule (captured from a live Java Reaper, see the
// RGO-40 plan) against the Go server, on newScheduleEnv (the captured node and configuration).
// The JVM ran in UTC, so time.Local is UTC during these tests.
//
// Java took the captures in one sequence: S1 (reaper_test) was paused, resumed and patched many
// times, S2 is reaper_inc (incremental, adaptive, threshold 10), S3 system_auth and S4
// system_distributed. Each case here sets up only the schedules it needs, in the state the
// capture shows. Status, Content-Type and Location (UUIDs masked) are always compared; text bodies
// byte for byte (UUIDs masked); a schedule body as JSON with UUIDs and the listed time
// properties masked; a PATCH that succeeded by the values its body sets, and by shape; a list by
// shape.

import (
	"encoding/json"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

// utcLocal makes time.Local UTC for the test, as the captured JVM's zone. TestMain already sets
// it, so this writes only if a test changed it: a write while an earlier test's connection
// goroutines read time.Local (net/http's setState calls time.Now) is a data race.
func utcLocal(t *testing.T) {
	t.Helper()
	if time.Local == time.UTC {
		return
	}
	saved := time.Local
	time.Local = time.UTC
	t.Cleanup(func() { time.Local = saved })
}

// captureSchedules creates the schedules a capture needs: "S1" (post-ok.txt's query), "S1p"
// (S1 paused), "S2" (post-incremental-ok.txt's), "S3p" (post-trigger-offset.txt's, paused).
func (e *resourceEnv) captureSchedules(t *testing.T, setup string) map[string]string {
	t.Helper()
	ids := map[string]string{}
	post := func(name, query string) {
		got := e.postSchedule(query)
		if got.StatusCode != 201 {
			t.Fatalf("%s: %d %s", name, got.StatusCode, got.Body)
		}
		ids[name] = e.scheduleFrom(t, got).ID.String()
	}
	pause := func(name string) {
		if got := e.scheduleDo("PUT", "/repair_schedule/"+ids[name]+"?state=PAUSED"); got.StatusCode != 200 {
			t.Fatalf("pause %s: %d %s", name, got.StatusCode, got.Body)
		}
	}
	for _, s := range strings.Fields(setup) {
		switch s {
		case "S1", "S1p":
			post("S1", scheduleQuery+"&scheduleDaysBetween=7&scheduleTriggerTime=2030-01-01T10:00:00&intensity=0.75&segmentCountPerNode=8")
			if s == "S1p" {
				pause("S1")
			}
		case "S2":
			post("S2", "clusterName=testcluster&keyspace=reaper_inc&owner=me&scheduleDaysBetween=7&incrementalRepair=true"+
				"&repairParallelism=PARALLEL&percentUnrepairedThreshold=10&adaptive=true&scheduleTriggerTime=2030-01-01")
		case "S3p":
			post("S3", "clusterName=testcluster&keyspace=system_auth&owner=me&scheduleDaysBetween=7&scheduleTriggerTime=2030-01-01T10:00:00%2B02:00")
			pause("S3")
		default:
			t.Fatalf("unknown setup %q", s)
		}
	}
	return ids
}

// captureBody says how a capture's body is compared.
type captureBody struct {
	mask   []string       // a schedule body: compared as JSON, these time properties masked
	fields map[string]any // a successful PATCH: these values and the shape
	shape  bool           // a list: the shape
}

func TestRepairScheduleResource_matchesJavaCaptures(t *testing.T) {
	text := captureBody{}
	created := []string{"creation_time"}
	for _, tc := range []struct {
		capture, setup, method, target string // target: {S1}, {S2}, {S3} are the schedules' ids
		contentType, body              string
		cmp                            captureBody
	}{
		{"post-no-owner", "", "POST", "/repair_schedule?clusterName=testcluster&keyspace=reaper_test", "", "", text},
		{"post-unknown-cluster", "", "POST", "/repair_schedule?clusterName=nope&keyspace=reaper_test&owner=me", "", "", text},
		{"post-unknown-table", "", "POST", "/repair_schedule?" + scheduleQuery + "&scheduleDaysBetween=7&tables=nope", "", "", text},
		{"post-days-bad", "", "POST", "/repair_schedule?" + scheduleQuery + "&scheduleDaysBetween=x", "", "", text},
		{"post-trigger-bad", "", "POST", "/repair_schedule?" + scheduleQuery + "&scheduleDaysBetween=7&scheduleTriggerTime=tomorrow", "", "", text},
		{"post-trigger-past", "", "POST", "/repair_schedule?" + scheduleQuery + "&scheduleDaysBetween=7&scheduleTriggerTime=2020-01-01T00:00:00", "", "", text},
		{"post-no-days", "", "POST", "/repair_schedule?" + scheduleQuery, "", "", text},
		{"post-incremental-seq", "", "POST", "/repair_schedule?" + scheduleQuery + "&scheduleDaysBetween=7&incrementalRepair=true&repairParallelism=SEQUENTIAL", "", "", text},
		{"post-threshold-full", "", "POST", "/repair_schedule?" + scheduleQuery + "&scheduleDaysBetween=7&percentUnrepairedThreshold=10", "", "", text},
		{"post-ok", "", "POST", "/repair_schedule?" + scheduleQuery + "&scheduleDaysBetween=7&scheduleTriggerTime=2030-01-01T10:00:00&intensity=0.75&segmentCountPerNode=8", "", "", text},
		{"post-identical", "S1", "POST", "/repair_schedule?" + scheduleQuery + "&scheduleDaysBetween=7&scheduleTriggerTime=2030-01-01T10:00:00&intensity=0.75&segmentCountPerNode=8", "", "", text},
		{"post-conflict", "S1", "POST", "/repair_schedule?" + scheduleQuery + "&scheduleDaysBetween=3&tables=t_stcs", "", "", text},
		{"post-conflict-same", "S1", "POST", "/repair_schedule?" + scheduleQuery + "&scheduleDaysBetween=7&tables=t_stcs", "", "", text},
		{"post-incremental-ok", "", "POST", "/repair_schedule?clusterName=testcluster&keyspace=reaper_inc&owner=me&scheduleDaysBetween=7&incrementalRepair=true" +
			"&repairParallelism=PARALLEL&percentUnrepairedThreshold=10&adaptive=true&scheduleTriggerTime=2030-01-01", "", "", text},
		{"post-trigger-offset", "", "POST", "/repair_schedule?clusterName=testcluster&keyspace=system_auth&owner=me&scheduleDaysBetween=7&scheduleTriggerTime=2030-01-01T10:00:00%2B02:00", "", "", text},
		{"post-trigger-default", "", "POST", "/repair_schedule?clusterName=testcluster&keyspace=system_distributed&owner=me&scheduleDaysBetween=7", "", "", text},

		{"get-s1-paused", "S1p", "GET", "/repair_schedule/{S1}", "", "", captureBody{mask: []string{"creation_time", "pause_time"}}},
		{"get-s2", "S2", "GET", "/repair_schedule/{S2}", "", "", captureBody{mask: created}},
		{"get-s3", "S3p", "PUT", "/repair_schedule/{S3}?state=ACTIVE", "", "", text}, // resumes S3, then compared below
		{"get-missing", "", "GET", "/repair_schedule/" + zeroUUID, "", "", text},
		{"get-baduuid", "", "GET", "/repair_schedule/notauuid", "", "", text},
		{"list-all", "S1", "GET", "/repair_schedule", "", "", captureBody{shape: true}},
		{"list-cluster", "S1 S2", "GET", "/repair_schedule?clusterName=testcluster", "", "", captureBody{shape: true}},
		{"list-cluster-keyspace", "S1 S2", "GET", "/repair_schedule?clusterName=testcluster&keyspace=reaper_test", "", "", captureBody{shape: true}},
		{"list-keyspace", "S1 S2", "GET", "/repair_schedule?keyspace=reaper_inc", "", "", captureBody{shape: true}},
		{"list-cluster-missing", "S1", "GET", "/repair_schedule?clusterName=nope", "", "", text},
		{"cluster-schedules", "S1 S2", "GET", "/repair_schedule/cluster/testcluster", "", "", captureBody{shape: true}},
		{"cluster-schedules-missing", "S1", "GET", "/repair_schedule/cluster/nope", "", "", text},

		{"put-no-state", "S1", "PUT", "/repair_schedule/{S1}", "", "", text},
		{"put-bad-state", "S1", "PUT", "/repair_schedule/{S1}?state=foo", "", "", text},
		{"put-missing", "", "PUT", "/repair_schedule/" + zeroUUID + "?state=PAUSED", "", "", text},
		{"put-same", "S1", "PUT", "/repair_schedule/{S1}?state=active", "", "", text},
		{"put-pause", "S1", "PUT", "/repair_schedule/{S1}?state=PAUSED", "", "", text},
		{"put-resume", "S3p", "PUT", "/repair_schedule/{S3}?state=ACTIVE", "", "", text},
		{"put-resume2", "S3p", "PUT", "/repair_schedule/{S3}?state=active", "", "", text},
		{"put-deleted", "S1p", "PUT", "/repair_schedule/{S1}?state=DELETED", "", "", text},

		{"start", "S2", "POST", "/repair_schedule/start/{S2}", "", "", captureBody{shape: true}},
		{"start-missing", "", "POST", "/repair_schedule/start/" + zeroUUID, "", "", text},

		{"delete-active", "S1", "DELETE", "/repair_schedule/{S1}?owner=me", "", "", text},
		{"delete-no-owner", "S1p", "DELETE", "/repair_schedule/{S1}", "", "", text},
		{"delete-wrong-owner", "S1p", "DELETE", "/repair_schedule/{S1}?owner=bob", "", "", text},
		{"delete-missing", "", "DELETE", "/repair_schedule/" + zeroUUID + "?owner=me", "", "", text},
		{"delete-ok", "S1p", "DELETE", "/repair_schedule/{S1}?owner=ME", "", "", text},

		{"percent", "S2", "GET", "/repair_schedule/testcluster/{S2}/percent_repaired", "", "", text},
		{"percent-unknown", "", "GET", "/repair_schedule/testcluster/" + zeroUUID + "/percent_repaired", "", "", text},
		{"percent-baduuid", "", "GET", "/repair_schedule/testcluster/notauuid/percent_repaired", "", "", text},

		{"patch-ok", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json",
			`{"owner":" bob ","intensity":0.5,"scheduled_days_between":3,"segment_count_per_node":10,"repair_parallelism":"PARALLEL"}`,
			captureBody{fields: map[string]any{"owner": "bob", "intensity": 0.5, "scheduled_days_between": 3.0, "segment_count_per_node": 10.0, "repair_parallelism": "PARALLEL"}}},
		{"patch-threshold-only", "S2", "PATCH", "/repair_schedule/{S2}", "application/json", `{"percent_unrepaired_threshold":10}`, text},
		{"patch-adaptive-only", "S2", "PATCH", "/repair_schedule/{S2}", "application/json", `{"adaptive":true}`, text},
		{"patch-empty-object", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", `{}`, text},
		{"patch-camel", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", `{"daysBetween":5}`, text},
		{"patch-blank-owner", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", `{"owner":"  "}`, text},
		{"patch-ranges", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json",
			`{"intensity":2,"scheduled_days_between":32,"segment_count_per_node":-1,"percent_unrepaired_threshold":100}`, text},
		{"patch-unknown-field", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", `{"owner":"x","foo":1}`,
			captureBody{fields: map[string]any{"owner": "x"}}},
		{"patch-bad-enum", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", `{"repair_parallelism":"nope"}`, text},
		{"patch-bad-json", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", `{"owner":`, text},
		{"patch-lower-enum", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", `{"repair_parallelism":"parallel"}`,
			captureBody{fields: map[string]any{"repair_parallelism": "PARALLEL"}}},
		{"patch-string-int", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", `{"scheduled_days_between":"5"}`,
			captureBody{fields: map[string]any{"scheduled_days_between": 5.0}}},
		{"patch-float-int", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", `{"scheduled_days_between":5.5}`,
			captureBody{fields: map[string]any{"scheduled_days_between": 5.0}}},
		{"patch-no-body", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", ``, text},
		{"patch-null-body", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", `null`, text},
		{"patch-text", "S1p", "PATCH", "/repair_schedule/{S1}", "text/plain", `{"owner":"x"}`, text},
		{"patch-no-content-type", "S1p", "PATCH", "/repair_schedule/{S1}", "", `{"owner":"x"}`, text},
		{"patch-json-charset", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json; charset=utf-8", `{"owner":"me"}`,
			captureBody{fields: map[string]any{"owner": "me"}}},
		{"patch-owner-number", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", `{"owner":1}`,
			captureBody{fields: map[string]any{"owner": "1"}}},
		{"patch-adaptive-string", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", `{"owner":"x","adaptive":"yes"}`, text},
		{"patch-adaptive-true-string", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", `{"owner":"x","adaptive":"true"}`,
			captureBody{fields: map[string]any{"owner": "x", "adaptive": true}}},
		{"patch-intensity-string", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", `{"owner":"x","intensity":"0.5"}`,
			captureBody{fields: map[string]any{"owner": "x", "intensity": 0.5}}},
		{"patch-days-bool", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", `{"scheduled_days_between":true}`, text},
		{"patch-array", "S1p", "PATCH", "/repair_schedule/{S1}", "application/json", `[{"owner":"x"}]`, text},
		{"patch-missing", "", "PATCH", "/repair_schedule/" + zeroUUID, "application/json", `{"owner":"x"}`, text},
		{"patch-baduuid", "", "PATCH", "/repair_schedule/notauuid", "application/json", `{"owner":"x"}`, text},
	} {
		t.Run(tc.capture, func(t *testing.T) {
			utcLocal(t)
			want := loadJavaCapture(t, "repair_schedule/"+tc.capture+".txt")
			e := newScheduleEnv(t)
			ids := e.captureSchedules(t, tc.setup)
			target := strings.NewReplacer("{S1}", ids["S1"], "{S2}", ids["S2"], "{S3}", ids["S3"]).Replace(tc.target)
			r := httptest.NewRequest(tc.method, captureBase+target, strings.NewReader(tc.body))
			if tc.contentType != "" {
				r.Header.Set("Content-Type", tc.contentType)
			}
			got := serve(e.server.AppHandler(), r)
			if tc.capture == "get-s3" { // the resumed S3, as Java read it
				got = e.scheduleDo("GET", "/repair_schedule/"+ids["S3"])
				tc.cmp = captureBody{mask: created}
			}
			compareScheduleCapture(t, got, want, tc.cmp)
		})
	}
}

// get-s4.txt: the default next activation is tomorrow 00:00 in the JVM zone.
func TestRepairScheduleResource_matchesJavaCaptureDefaultTrigger(t *testing.T) {
	utcLocal(t)
	want := loadJavaCapture(t, "repair_schedule/get-s4.txt")
	e := newScheduleEnv(t)
	got := e.postSchedule("clusterName=testcluster&keyspace=system_distributed&owner=me&scheduleDaysBetween=7")
	got = e.scheduleDo("GET", "/repair_schedule/"+e.scheduleFrom(t, got).ID.String())
	compareScheduleCapture(t, got, want, captureBody{mask: []string{"creation_time", "next_activation"}})
	if next := scheduleStatus(t, got)["next_activation"]; next != "2026-01-02T00:00:00Z" {
		t.Errorf("next_activation = %v", next)
	}
}

// patch-owner-only.txt with the decided fix (decision 2026-12-16): Java resets S2's adaptive and
// threshold, Go keeps them; everything else is Java's.
func TestRepairScheduleResource_matchesJavaCapturePatchOwnerOnly(t *testing.T) {
	utcLocal(t)
	want := loadJavaCapture(t, "repair_schedule/patch-owner-only.txt")
	var m map[string]any
	if err := json.Unmarshal(want.Body, &m); err != nil {
		t.Fatal(err)
	}
	if m["adaptive"] != false || m["percent_unrepaired_threshold"] != -1.0 {
		t.Fatalf("capture: %s", want.Body)
	}
	m["adaptive"], m["percent_unrepaired_threshold"] = true, 10
	want.Body, _ = json.Marshal(m)

	e := newScheduleEnv(t)
	ids := e.captureSchedules(t, "S2")
	got := e.patchSchedule(ids["S2"], `{"owner":"me"}`)
	compareScheduleCapture(t, got, want, captureBody{mask: []string{"creation_time"}})
}

// compareScheduleCapture compares got with the Java capture want (see the file comment).
func compareScheduleCapture(t *testing.T, got, want capturedResponse, cmp captureBody) {
	t.Helper()
	if got.StatusCode != want.StatusCode {
		t.Errorf("status = %d, want %d (%s)", got.StatusCode, want.StatusCode, got.Body)
	}
	for _, h := range []string{"Content-Type", "Cache-Control"} {
		if g, w := got.Header.Get(h), want.Header.Get(h); g != w {
			t.Errorf("%s = %q, want %q", h, g, w)
		}
	}
	if g, w := maskUUIDs(got.Header.Get("Location")), maskUUIDs(want.Header.Get("Location")); g != w {
		t.Errorf("Location = %q, want %q", g, w)
	}
	switch {
	case cmp.mask != nil:
		g, w := maskedSchedule(t, got.Body, cmp.mask), maskedSchedule(t, want.Body, cmp.mask)
		if !reflect.DeepEqual(g, w) {
			t.Errorf("body = %v\nwant   %v", g, w)
		}
	case cmp.fields != nil:
		if g, w := shapeOf(t, got.Body), shapeOf(t, want.Body); g != w {
			t.Errorf("body shape = %s\nwant         %s", g, w)
		}
		gm, wm := scheduleMap(t, got.Body), scheduleMap(t, want.Body)
		for k, v := range cmp.fields {
			if gm[k] != v || wm[k] != v {
				t.Errorf("%s = %v (Java %v), want %v", k, gm[k], wm[k], v)
			}
		}
	case cmp.shape:
		if g, w := shapeOf(t, got.Body), shapeOf(t, want.Body); g != w {
			t.Errorf("body shape = %s\nwant         %s", g, w)
		}
	default:
		if g, w := maskUUIDs(string(got.Body)), maskUUIDs(string(want.Body)); g != w {
			t.Errorf("body = %q, want %q", g, w)
		}
	}
}

func scheduleMap(t *testing.T, b []byte) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("%v: %s", err, b)
	}
	return m
}

// maskedSchedule is a schedule body with its UUIDs and the masked time properties replaced
// (a null time stays null).
func maskedSchedule(t *testing.T, b []byte, mask []string) map[string]any {
	t.Helper()
	m := scheduleMap(t, []byte(maskUUIDs(string(b))))
	for _, k := range mask {
		if m[k] != nil {
			m[k] = "<time>"
		}
	}
	return m
}
