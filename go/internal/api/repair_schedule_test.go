package api

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/api/view"
	"github.com/thelastpickle/cassandra-reaper/go/internal/auth"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// The accepted forms were checked on the live Java (RGO-40): each was sent as a past
// scheduleTriggerTime and Java's "too far in the past" message showed the parsed instant.
func TestRepairScheduleResource_parseScheduleTriggerTimeGoExtra(t *testing.T) {
	loc := time.FixedZone("local", -3*3600)
	plus2 := time.FixedZone("", 2*3600)
	utc := time.UTC
	for _, tc := range []struct {
		in      string
		want    time.Time
		printed string // Java's dateTimeToIso8601 of the parsed DateTime
	}{
		{"2020", time.Date(2020, 1, 1, 0, 0, 0, 0, loc), "2020-01-01T00:00:00-03:00"},
		{"2020-02", time.Date(2020, 2, 1, 0, 0, 0, 0, loc), "2020-02-01T00:00:00-03:00"},
		{"2020-02-03", time.Date(2020, 2, 3, 0, 0, 0, 0, loc), "2020-02-03T00:00:00-03:00"},
		{"2020-2-3", time.Date(2020, 2, 3, 0, 0, 0, 0, loc), ""},
		{"02020-02-03", time.Date(2020, 2, 3, 0, 0, 0, 0, loc), ""},
		{"+2020-02-03", time.Date(2020, 2, 3, 0, 0, 0, 0, loc), ""},
		{"2020-02-03T", time.Date(2020, 2, 3, 0, 0, 0, 0, loc), ""},
		{"2020-02-03T10", time.Date(2020, 2, 3, 10, 0, 0, 0, loc), ""},
		{"2020-02-03T1:00", time.Date(2020, 2, 3, 1, 0, 0, 0, loc), ""},
		{"2020-02-03T10:0", time.Date(2020, 2, 3, 10, 0, 0, 0, loc), ""},
		{"2020-02-03T10:11", time.Date(2020, 2, 3, 10, 11, 0, 0, loc), ""},
		{"2020-02-03T10:11:12", time.Date(2020, 2, 3, 10, 11, 12, 0, loc), ""},
		{"2020-02-03T10:11:12.5", time.Date(2020, 2, 3, 10, 11, 12, 500e6, loc), ""},
		{"2020-02-03T10:11:12,5", time.Date(2020, 2, 3, 10, 11, 12, 500e6, loc), ""},
		{"2020-02-03T10:11:12.123456789", time.Date(2020, 2, 3, 10, 11, 12, 123e6, loc), ""},
		{"2020-02-03T10.5", time.Date(2020, 2, 3, 10, 30, 0, 0, loc), ""},
		{"2020-02-03T10:30.5", time.Date(2020, 2, 3, 10, 30, 30, 0, loc), ""},
		{"2020-02-03t10:00", time.Date(2020, 2, 3, 10, 0, 0, 0, loc), ""},
		{"T10:00", time.Date(1970, 1, 1, 10, 0, 0, 0, loc), "1970-01-01T10:00:00-03:00"},
		{"2020-02-03TZ", time.Date(2020, 2, 3, 0, 0, 0, 0, utc), "2020-02-03T00:00:00Z"},
		{"2020-02-03T10Z", time.Date(2020, 2, 3, 10, 0, 0, 0, utc), "2020-02-03T10:00:00Z"},
		{"2020-02-03T10:00z", time.Date(2020, 2, 3, 10, 0, 0, 0, utc), "2020-02-03T10:00:00Z"},
		{"2020-02-03T10:00+00:00", time.Date(2020, 2, 3, 10, 0, 0, 0, utc), "2020-02-03T10:00:00Z"},
		{"2020-02-03T10:00+02", time.Date(2020, 2, 3, 10, 0, 0, 0, plus2), "2020-02-03T10:00:00+02:00"},
		{"2030-01-01T10:00:00+02:00", time.Date(2030, 1, 1, 8, 0, 0, 0, utc), "2030-01-01T10:00:00+02:00"},
		{"2020-02-03T10:00+0230", time.Date(2020, 2, 3, 7, 30, 0, 0, utc), "2020-02-03T10:00:00+02:30"},
		{"2020-02-03T10:00-02:30", time.Date(2020, 2, 3, 12, 30, 0, 0, utc), "2020-02-03T10:00:00-02:30"},
		{"2020-02-03T10:00+02:30:15", time.Date(2020, 2, 3, 7, 29, 45, 0, utc), "2020-02-03T10:00:00+02:30:15"},
	} {
		t.Run(tc.in, func(t *testing.T) {
			got, err := parseScheduleTriggerTime(tc.in, loc)
			if err != nil {
				t.Fatalf("refused: %v", err)
			}
			if !got.Equal(tc.want) {
				t.Errorf("got %v, want %v", got, tc.want)
			}
			if tc.printed != "" {
				if p := jodaDateTimeNoMillis(got); p != tc.printed {
					t.Errorf("printed %q, want %q", p, tc.printed)
				}
			}
		})
	}
	for _, in := range []string{
		"", "tomorrow", " 2020-02-03", "2020-02-03 ", "2020-02-03 10:00", "2020-02-03Z", "2020-02-03T10:00 +02:00",
		"2020-02-30", "2020-13-01", "2020-00-01", "2020-02-00", "2020-02-03T24:00", "2020-02-03T10:60", "2020-02-03T10:00:60",
		"2020-02-03T10:00+24", "2020-02-03T10:00+02:60", "2020-02-03T100", "2020-002-03", "2020-02-003", "2020-02-03T10:",
		"2020-02-03T10:00:00.", "2020-02-03T10:00ZZ", "1234567890-01-01", "T", "TZ", "T+02:00",
		// Joda accepts week and ordinal dates; Go refuses them (deviation, see parseScheduleTriggerTime)
		"2020-W05-1", "2020-W05", "2020-034",
	} {
		if got, err := parseScheduleTriggerTime(in, loc); err == nil {
			t.Errorf("%q accepted: %v", in, got)
		}
	}
}

func TestRepairScheduleResource_getNextActivationTimeGoExtra(t *testing.T) {
	loc := time.FixedZone("local", 5*3600)
	now := time.Date(2026, 12, 16, 20, 30, 0, 0, time.UTC) // 01:30 on the 17th in loc
	got, err := getNextActivationTime("", false, now, loc)
	if err != nil || !got.Equal(time.Date(2026, 12, 18, 0, 0, 0, 0, loc)) {
		t.Errorf("absent: %v %v", got, err)
	}
	got, err = getNextActivationTime("2030-01-01", true, now, loc)
	if err != nil || !got.Equal(time.Date(2030, 1, 1, 0, 0, 0, 0, loc)) {
		t.Errorf("present: %v %v", got, err)
	}
	if _, err := getNextActivationTime("x", true, now, loc); err == nil {
		t.Error("x accepted")
	}
}

// newScheduleEnv is newRunCaptureEnv (testcluster as captured, DATACENTER_AWARE, intensity 0.9,
// Cassandra 4.1.4) with the captured keyspaces: reaper_test (t_stcs, t_twcs), reaper_inc (t1), and one table in
// system_auth and system_distributed.
func newScheduleEnv(t *testing.T) *resourceEnv {
	t.Helper()
	e := newRunCaptureEnv(t)
	tables := map[string][]core.Table{
		"reaper_test": {
			{Name: "t_stcs", CompactionStrategy: "org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy"},
			{Name: "t_twcs", CompactionStrategy: "org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy"},
		},
		"reaper_inc":         {{Name: "t1", CompactionStrategy: "org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy"}},
		"system_auth":        {{Name: "roles", CompactionStrategy: "org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy"}},
		"system_distributed": {{Name: "repair_history", CompactionStrategy: "org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy"}},
	}
	e.facade.GetTablesForKeyspaceFn = func(_ context.Context, _ core.Cluster, ks string) ([]core.Table, error) {
		return slices.Clone(tables[ks]), nil
	}
	e.facade.GetKeyspacesFn = func(context.Context, core.Cluster) ([]string, error) {
		return []string{"reaper_inc", "reaper_test", "system_auth", "system_distributed"}, nil
	}
	return e
}

const scheduleQuery = "clusterName=testcluster&keyspace=reaper_test&owner=me"

func (e *resourceEnv) postSchedule(query string) capturedResponse {
	return e.do("POST", captureBase+"/repair_schedule?"+query, nil)
}

// scheduleFrom reads the schedule a response's Location names.
func (e *resourceEnv) scheduleFrom(t *testing.T, got capturedResponse) core.RepairSchedule {
	t.Helper()
	loc := got.Header.Get("Location")
	prefix := captureBase + "/repair_schedule/"
	if !strings.HasPrefix(loc, prefix) {
		t.Fatalf("Location = %q (%d %s)", loc, got.StatusCode, got.Body)
	}
	return e.storedSchedule(t, strings.TrimPrefix(loc, prefix))
}

func (e *resourceEnv) storedSchedule(t *testing.T, id string) core.RepairSchedule {
	t.Helper()
	s, found, err := e.app.Storage.RepairScheduleDao().GetRepairSchedule(context.Background(), core.MustParseUUID(id))
	if err != nil || !found {
		t.Fatalf("schedule %s: %v %v", id, found, err)
	}
	return s
}

func (e *resourceEnv) unitOf(t *testing.T, s core.RepairSchedule) core.RepairUnit {
	t.Helper()
	u, err := e.app.Storage.RepairUnitDao().GetRepairUnit(context.Background(), s.RepairUnitID)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func TestRepairScheduleResource_addRepairScheduleErrorsGoExtra(t *testing.T) {
	for _, tc := range []struct {
		name, query string
		status      int
		body        string
	}{
		{"no owner", "clusterName=testcluster&keyspace=reaper_test", 400, "owner argument missing"},
		{"unknown cluster", "clusterName=nope&keyspace=reaper_test&owner=me", 404, `Cluster "nope" not found`},
		{"unknown table", scheduleQuery + "&scheduleDaysBetween=7&tables=nope", 404, `keyspace doesn't contain a table named "nope"`},
		{"unknown node", scheduleQuery + "&scheduleDaysBetween=7&nodes=10.9.9.9", 404, ""},
		{"days not an int", scheduleQuery + "&scheduleDaysBetween=x", 404, `{"code":404,"message":"HTTP 404 Not Found"}`},
		{"threshold not an int, before owner", "clusterName=testcluster&percentUnrepairedThreshold=x", 404, `{"code":404,"message":"HTTP 404 Not Found"}`},
		{"shared check before trigger", scheduleQuery + "&intensity=2&scheduleTriggerTime=x", 400, `query parameter "intensity" must be in range (0.0, 1.0]: 2`},
		{"trigger bad", scheduleQuery + "&scheduleTriggerTime=tomorrow", 400, "invalid schedule_trigger_time"},
		{"trigger before days", scheduleQuery + "&scheduleTriggerTime=tomorrow", 400, "invalid schedule_trigger_time"},
		{"trigger past", scheduleQuery + "&scheduleDaysBetween=7&scheduleTriggerTime=2020-01-01T00:00:00", 400, // in time.Local
			"given schedule_trigger_time is too far in the past: " + jodaDateTimeNoMillis(time.Date(2020, 1, 1, 0, 0, 0, 0, time.Local))},
		{"trigger past offset", scheduleQuery + "&scheduleTriggerTime=2020-01-01T00:00:00%2B02:00", 400,
			"given schedule_trigger_time is too far in the past: 2020-01-01T00:00:00+02:00"},
		{"trigger 16 minutes ago", scheduleQuery + "&scheduleTriggerTime=2025-12-31T23:44:00Z", 400,
			"given schedule_trigger_time is too far in the past: 2025-12-31T23:44:00Z"},
		{"no days", scheduleQuery, 400, "missing required parameter: scheduleDaysBetween"},
		{"no days, 15 minutes ago", scheduleQuery + "&scheduleTriggerTime=2025-12-31T23:45:00Z", 400, "missing required parameter: scheduleDaysBetween"},
		{"incremental sequential", scheduleQuery + "&scheduleDaysBetween=7&incrementalRepair=true&repairParallelism=SEQUENTIAL", 400,
			"Incremental repairs only supports PARALLEL parallelism mode."},
		{"incremental default parallelism", scheduleQuery + "&scheduleDaysBetween=7&incrementalRepair=true", 400,
			"Incremental repairs only supports PARALLEL parallelism mode."},
		{"subrange sequential", scheduleQuery + "&scheduleDaysBetween=7&subrangeIncrementalRepair=true&repairParallelism=sequential", 400,
			"Incremental repairs only supports PARALLEL parallelism mode."},
		{"threshold full", scheduleQuery + "&scheduleDaysBetween=7&percentUnrepairedThreshold=10", 400,
			"Triggering schedules on % unrepaired threshold is only allowed for incremental repairs."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newScheduleEnv(t)
			got := e.postSchedule(tc.query)
			if got.StatusCode != tc.status || (tc.body != "" && string(got.Body) != tc.body) {
				t.Errorf("got %d %s, want %d %s", got.StatusCode, got.Body, tc.status, tc.body)
			}
			if ct := got.Header.Get("Content-Type"); ct != "application/json" {
				t.Errorf("Content-Type = %q", ct)
			}
			if n := e.countSchedules(t); n != 0 {
				t.Errorf("%d schedules stored", n)
			}
		})
	}
}

func (e *resourceEnv) countSchedules(t *testing.T) int {
	t.Helper()
	all, err := e.app.Storage.RepairScheduleDao().GetAllRepairSchedules(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return len(all)
}

func TestRepairScheduleResource_addRepairScheduleGoExtra(t *testing.T) {
	e := newScheduleEnv(t)
	got := e.postSchedule(scheduleQuery + "&scheduleDaysBetween=7&scheduleTriggerTime=2030-01-01T10:00:00Z&intensity=0.75&segmentCountPerNode=8")
	if got.StatusCode != 201 || len(got.Body) != 0 || got.Header.Get("Content-Type") != "" || got.Header.Get("Content-Length") != "0" {
		t.Fatalf("%d %q %q %s", got.StatusCode, got.Header.Get("Content-Type"), got.Header.Get("Content-Length"), got.Body)
	}
	s1 := e.scheduleFrom(t, got)
	unit := e.unitOf(t, s1)
	if s1.State != core.ScheduleStateActive || s1.DaysBetween != 7 || s1.Owner != "me" || s1.Intensity != 0.75 ||
		s1.SegmentCountPerNode != 8 || s1.RepairParallelism != core.RepairParallelismDatacenterAware ||
		s1.Adaptive || s1.PercentUnrepairedThreshold != -1 ||
		!s1.NextActivation.Equal(time.Date(2030, 1, 1, 10, 0, 0, 0, time.UTC)) {
		t.Errorf("schedule: %+v", s1)
	}
	if unit.ClusterName != "testcluster" || unit.KeyspaceName != "reaper_test" || len(unit.ColumnFamilies) != 0 ||
		unit.IncrementalRepair || unit.SubrangeIncrementalRepair || unit.RepairThreadCount != 1 || unit.Timeout != 30 ||
		!slices.Equal(unit.BlacklistedTables, []string{}) && unit.BlacklistedTables != nil {
		t.Errorf("unit: %+v", unit)
	}

	// the same unit again: 204 with the existing schedule's Location
	got = e.postSchedule(scheduleQuery + "&scheduleDaysBetween=3&owner=other")
	if got.StatusCode != 204 || len(got.Body) != 0 || e.scheduleFrom(t, got).ID != s1.ID {
		t.Errorf("identical: %d %s %s", got.StatusCode, got.Header.Get("Location"), got.Body)
	}

	// a conflicting unit: 409 with the existing schedule's Location
	got = e.postSchedule(scheduleQuery + "&scheduleDaysBetween=3&tables=t_stcs")
	want := `A repair schedule already exists for cluster "testcluster", keyspace "reaper_test", and column families: [t_stcs]`
	if got.StatusCode != 409 || string(got.Body) != want || got.Header.Get("Content-Type") != "application/json" || e.scheduleFrom(t, got).ID != s1.ID {
		t.Errorf("conflict: %d %s %s", got.StatusCode, got.Header.Get("Location"), got.Body)
	}
	// same days, owner and parallelism: 204 with its Location; the owner is case-sensitive
	got = e.postSchedule(scheduleQuery + "&scheduleDaysBetween=7&tables=t_stcs&repairParallelism=datacenter_aware")
	if got.StatusCode != 204 || e.scheduleFrom(t, got).ID != s1.ID {
		t.Errorf("conflict same: %d %s %s", got.StatusCode, got.Header.Get("Location"), got.Body)
	}
	got = e.postSchedule("clusterName=testcluster&keyspace=reaper_test&owner=ME&scheduleDaysBetween=7&tables=t_stcs")
	if got.StatusCode != 409 {
		t.Errorf("conflict owner case: %d %s", got.StatusCode, got.Body)
	}
	got = e.postSchedule(scheduleQuery + "&scheduleDaysBetween=7&tables=t_stcs&repairParallelism=PARALLEL")
	if got.StatusCode != 409 {
		t.Errorf("conflict parallelism: %d %s", got.StatusCode, got.Body)
	}
	if n := e.countSchedules(t); n != 1 {
		t.Errorf("%d schedules", n)
	}

	// force stores the conflicting schedule
	got = e.postSchedule(scheduleQuery + "&scheduleDaysBetween=3&tables=t_stcs&force=TRUE")
	if got.StatusCode != 201 {
		t.Fatalf("force: %d %s", got.StatusCode, got.Body)
	}
	s2 := e.scheduleFrom(t, got)
	if s2.ID == s1.ID || !slices.Equal(e.unitOf(t, s2).ColumnFamilies, []string{"t_stcs"}) || s2.DaysBetween != 3 || s2.SegmentCountPerNode != 0 {
		t.Errorf("forced: %+v", s2)
	}
}

func TestRepairScheduleResource_addIncrementalRepairScheduleGoExtra(t *testing.T) {
	e := newScheduleEnv(t)
	got := e.postSchedule("clusterName=testcluster&keyspace=reaper_inc&owner=me&scheduleDaysBetween=7&incrementalRepair=true" +
		"&repairParallelism=PARALLEL&percentUnrepairedThreshold=10&adaptive=True&scheduleTriggerTime=2030-01-01&intensity=0.9&timeout=5&repairThreadCount=2")
	if got.StatusCode != 201 {
		t.Fatalf("%d %s", got.StatusCode, got.Body)
	}
	s := e.scheduleFrom(t, got)
	u := e.unitOf(t, s)
	if !s.Adaptive || s.PercentUnrepairedThreshold != 10 || s.SegmentCountPerNode != 0 || s.RepairParallelism != core.RepairParallelismParallel ||
		!s.NextActivation.Equal(time.Date(2030, 1, 1, 0, 0, 0, 0, time.Local)) {
		t.Errorf("schedule: %+v", s)
	}
	if !u.IncrementalRepair || u.SubrangeIncrementalRepair || u.Timeout != 5 || u.RepairThreadCount != 2 {
		t.Errorf("unit: %+v", u)
	}

	// subrange alone makes the schedule incremental; the unit keeps incremental true too
	got = e.postSchedule("clusterName=testcluster&keyspace=reaper_test&owner=me&scheduleDaysBetween=7&subrangeIncrementalRepair=true&repairParallelism=PARALLEL&percentUnrepairedThreshold=5")
	if got.StatusCode != 201 {
		t.Fatalf("subrange: %d %s", got.StatusCode, got.Body)
	}
	if u := e.unitOf(t, e.scheduleFrom(t, got)); !u.IncrementalRepair || !u.SubrangeIncrementalRepair {
		t.Errorf("subrange unit: %+v", u)
	}
}

func TestRepairScheduleResource_addRepairScheduleTriggerTimeGoExtra(t *testing.T) {
	e := newScheduleEnv(t)
	got := e.postSchedule(scheduleQuery + "&scheduleDaysBetween=7&scheduleTriggerTime=2030-01-01T10:00:00%2B02:00")
	if s := e.scheduleFrom(t, got); !s.NextActivation.Equal(time.Date(2030, 1, 1, 8, 0, 0, 0, time.UTC)) {
		t.Errorf("offset: %v", s.NextActivation)
	}
	got = e.postSchedule("clusterName=testcluster&keyspace=reaper_inc&owner=me&scheduleDaysBetween=7")
	n := e.clock.Now().In(time.Local)
	if s := e.scheduleFrom(t, got); !s.NextActivation.Equal(time.Date(n.Year(), n.Month(), n.Day()+1, 0, 0, 0, 0, time.Local)) {
		t.Errorf("default: %v", s.NextActivation)
	}
}

// addS1 posts the captured S1 (reaper_test, all tables, 7 days, intensity 0.75, 8 segments)
// and returns it.
func (e *resourceEnv) addS1(t *testing.T) core.RepairSchedule {
	t.Helper()
	got := e.postSchedule(scheduleQuery + "&scheduleDaysBetween=7&scheduleTriggerTime=2030-01-01T10:00:00Z&intensity=0.75&segmentCountPerNode=8")
	if got.StatusCode != 201 {
		t.Fatalf("S1: %d %s", got.StatusCode, got.Body)
	}
	return e.scheduleFrom(t, got)
}

// addS2 posts the captured S2 (reaper_inc, incremental, adaptive, threshold 10).
func (e *resourceEnv) addS2(t *testing.T) core.RepairSchedule {
	t.Helper()
	got := e.postSchedule("clusterName=testcluster&keyspace=reaper_inc&owner=me&scheduleDaysBetween=7&incrementalRepair=true" +
		"&repairParallelism=PARALLEL&percentUnrepairedThreshold=10&adaptive=true&scheduleTriggerTime=2030-01-01")
	if got.StatusCode != 201 {
		t.Fatalf("S2: %d %s", got.StatusCode, got.Body)
	}
	return e.scheduleFrom(t, got)
}

func (e *resourceEnv) scheduleDo(method, path string) capturedResponse {
	return e.do(method, captureBase+path, nil)
}

// scheduleStatus decodes a RepairScheduleStatus body into a map.
func scheduleStatus(t *testing.T, got capturedResponse) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(got.Body, &m); err != nil {
		t.Fatalf("%d %s: %v", got.StatusCode, got.Body, err)
	}
	return m
}

func wantText(t *testing.T, got capturedResponse, status int, body string) {
	t.Helper()
	if got.StatusCode != status || string(got.Body) != body || got.Header.Get("Content-Type") != "application/json" {
		t.Errorf("got %d %q %s, want %d %s", got.StatusCode, got.Header.Get("Content-Type"), got.Body, status, body)
	}
}

func TestRepairScheduleResource_modifyStateGoExtra(t *testing.T) {
	e := newScheduleEnv(t)
	s1 := e.addS1(t)
	path := "/repair_schedule/" + s1.ID.String()
	location := captureBase + path

	wantText(t, e.scheduleDo("PUT", path), 400, `"state" argument missing`)
	wantText(t, e.scheduleDo("PUT", path+"?state="), 400, `"state" argument missing`)
	// the schedule is read before the state is parsed
	wantText(t, e.scheduleDo("PUT", "/repair_schedule/"+zeroUUID+"?state=foo"), 404, "repair schedule with id "+zeroUUID+" not found")
	wantText(t, e.scheduleDo("PUT", path+"?state=foo"), 400, `invalid "state" argument: foo`)
	wantText(t, e.scheduleDo("PUT", "/repair_schedule/notauuid?state=PAUSED"), 404, `{"code":404,"message":"HTTP 404 Not Found"}`)

	got := e.scheduleDo("PUT", path+"?state=active")
	if got.StatusCode != 204 || got.Header.Get("Location") != location || got.Header.Get("Content-Type") != "" || len(got.Body) != 0 {
		t.Errorf("same: %d %v %s", got.StatusCode, got.Header, got.Body)
	}
	got = e.scheduleDo("PUT", path+"?state=Paused")
	if got.StatusCode != 200 || got.Header.Get("Location") != location || got.Header.Get("Content-Type") != "" || len(got.Body) != 0 {
		t.Errorf("pause: %d %v %s", got.StatusCode, got.Header, got.Body)
	}
	if s := e.storedSchedule(t, s1.ID.String()); s.State != core.ScheduleStatePaused || !s.PauseTime.Equal(e.clock.Now()) {
		t.Errorf("paused: %v %v", s.State, s.PauseTime)
	}
	wantText(t, e.scheduleDo("PUT", path+"?state=DELETED"), 400, "Transition PAUSED->DELETED not supported.")
	got = e.scheduleDo("PUT", path+"?state=ACTIVE")
	if got.StatusCode != 200 || got.Header.Get("Location") != location || len(got.Body) != 0 {
		t.Errorf("resume: %d %v %s", got.StatusCode, got.Header, got.Body)
	}
	if s := e.storedSchedule(t, s1.ID.String()); s.State != core.ScheduleStateActive || !s.PauseTime.IsZero() {
		t.Errorf("resumed: %v %v", s.State, s.PauseTime)
	}
	wantText(t, e.scheduleDo("PUT", path+"?state=DELETED"), 400, "Transition ACTIVE->DELETED not supported.")
}

func TestRepairScheduleResource_modifyStateWithoutSchedulingManagerGoExtra(t *testing.T) {
	e := newResourceServer(t, func(o *Options) { o.SchedulingManager = nil })
	e.addCluster(t, "testcluster", core.ClusterStateActive, "127.0.0.1")
	unit, err := e.app.Storage.RepairUnitDao().AddRepairUnit(context.Background(), core.NewRepairUnitBuilder().
		WithClusterName("testcluster").WithKeyspaceName("ks").WithIncrementalRepair(false).WithSubrangeIncrementalRepair(false).
		WithRepairThreadCount(1).WithTimeout(30))
	if err != nil {
		t.Fatal(err)
	}
	s, err := e.app.Storage.RepairScheduleDao().AddRepairSchedule(context.Background(), core.NewRepairScheduleBuilder(unit.ID).
		WithDaysBetween(1).WithNextActivation(e.clock.Now()).WithRepairParallelism(core.RepairParallelismParallel).
		WithIntensity(1).WithSegmentCountPerNode(0).WithOwner("me"))
	if err != nil {
		t.Fatal(err)
	}
	got := e.do("PUT", "/repair_schedule/"+s.ID.String()+"?state=PAUSED", nil)
	if got.StatusCode != 500 || !internalErrorBody.Match(got.Body) {
		t.Errorf("%d %s", got.StatusCode, got.Body)
	}
}

func TestRepairScheduleResource_getRepairScheduleGoExtra(t *testing.T) {
	e := newScheduleEnv(t)
	s2 := e.addS2(t)
	got := e.scheduleDo("GET", "/repair_schedule/"+s2.ID.String())
	if got.StatusCode != 200 || got.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("%d %s", got.StatusCode, got.Body)
	}
	want := `{"id":"` + s2.ID.String() + `","owner":"me","state":"ACTIVE","intensity":0.8999999761581421,"cluster_name":"testcluster",` +
		`"keyspace_name":"reaper_inc","column_families":[],"incremental_repair":true,"subrange_incremental_repair":false,` +
		`"repair_parallelism":"PARALLEL","scheduled_days_between":7,"nodes":[],"datacenters":[],"blacklisted_tables":[],` +
		`"segment_count_per_node":0,"repair_thread_count":1,"repair_unit_id":"` + s2.RepairUnitID.String() + `","segment_timeout":30,` +
		`"adaptive":true,"percent_unrepaired_threshold":10,"creation_time":"` + jodaDateTimeNoMillis(s2.CreationTime.UTC()) + `",` +
		`"pause_time":null,"next_activation":"` + jodaDateTimeNoMillis(s2.NextActivation.UTC()) + `"}`
	if string(got.Body) != want {
		t.Errorf("got  %s\nwant %s", got.Body, want)
	}
	wantText(t, e.scheduleDo("GET", "/repair_schedule/"+zeroUUID), 404, "repair schedule with id "+zeroUUID+" doesn't exist")
	wantText(t, e.scheduleDo("GET", "/repair_schedule/notauuid"), 404, `{"code":404,"message":"HTTP 404 Not Found"}`)
}

func TestRepairScheduleResource_startRepairScheduleGoExtra(t *testing.T) {
	e := newScheduleEnv(t)
	s1 := e.addS1(t)
	e.clock.Advance(time.Hour)
	got := e.scheduleDo("POST", "/repair_schedule/start/"+s1.ID.String())
	if got.StatusCode != 200 || scheduleStatus(t, got)["next_activation"] != jodaDateTimeNoMillis(e.clock.Now().UTC()) {
		t.Errorf("%d %s", got.StatusCode, got.Body)
	}
	if s := e.storedSchedule(t, s1.ID.String()); !s.NextActivation.Equal(e.clock.Now()) {
		t.Errorf("stored next activation %v", s.NextActivation)
	}
	wantText(t, e.scheduleDo("POST", "/repair_schedule/start/"+zeroUUID), 404, "repair schedule with id "+zeroUUID+" doesn't exist")
	wantText(t, e.scheduleDo("POST", "/repair_schedule/start/x"), 404, `{"code":404,"message":"HTTP 404 Not Found"}`)
}

// scheduleIDs reads the ids of a list of schedule statuses.
func scheduleIDs(t *testing.T, got capturedResponse) []string {
	t.Helper()
	if got.StatusCode != 200 || got.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("%d %s", got.StatusCode, got.Body)
	}
	var l []map[string]any
	if err := json.Unmarshal(got.Body, &l); err != nil {
		t.Fatalf("%s: %v", got.Body, err)
	}
	ids := []string{}
	for _, s := range l {
		ids = append(ids, s["id"].(string))
	}
	slices.Sort(ids)
	return ids
}

func TestRepairScheduleResource_listSchedulesGoExtra(t *testing.T) {
	e := newScheduleEnv(t)
	if got := e.scheduleDo("GET", "/repair_schedule"); string(got.Body) != "[]" {
		t.Errorf("empty: %s", got.Body)
	}
	s1, s2 := e.addS1(t).ID.String(), e.addS2(t).ID.String()
	both := []string{s1, s2}
	slices.Sort(both)
	for _, tc := range []struct {
		path string
		want []string
	}{
		{"/repair_schedule", both},
		{"/repair_schedule?clusterName=&keyspace=", both},
		{"/repair_schedule?clusterName=testcluster", both},
		{"/repair_schedule?clusterName=testcluster&keyspace=reaper_inc", []string{s2}},
		{"/repair_schedule?keyspace=reaper_test", []string{s1}},
		{"/repair_schedule?clusterName=nope", []string{}},
		{"/repair_schedule?clusterName=nope&keyspace=reaper_test", []string{}},
		{"/repair_schedule/cluster/testcluster", both},
		{"/repair_schedule/cluster/nope", []string{}},
	} {
		if got := scheduleIDs(t, e.scheduleDo("GET", tc.path)); !slices.Equal(got, tc.want) {
			t.Errorf("%s: %v, want %v", tc.path, got, tc.want)
		}
	}
}

func TestRepairScheduleResource_deleteRepairScheduleGoExtra(t *testing.T) {
	e := newScheduleEnv(t)
	s1 := e.addS1(t)
	path := "/repair_schedule/" + s1.ID.String()
	// the owner is checked before the schedule is read
	wantText(t, e.scheduleDo("DELETE", "/repair_schedule/"+zeroUUID), 400, `required query parameter "owner" is missing`)
	wantText(t, e.scheduleDo("DELETE", path+"?owner="), 400, `required query parameter "owner" is missing`)
	wantText(t, e.scheduleDo("DELETE", "/repair_schedule/"+zeroUUID+"?owner=me"), 404, `Repair schedule with id "`+zeroUUID+`" not found`)
	wantText(t, e.scheduleDo("DELETE", path+"?owner=bob"), 409, "Repair schedule "+s1.ID.String()+" currently running. Must be first stopped")
	if got := e.scheduleDo("PUT", path+"?state=PAUSED"); got.StatusCode != 200 {
		t.Fatalf("pause: %d %s", got.StatusCode, got.Body)
	}
	wantText(t, e.scheduleDo("DELETE", path+"?owner=bob"), 409, "Repair schedule "+s1.ID.String()+" is not owned by bob")
	got := e.scheduleDo("DELETE", path+"?owner=ME")
	if got.StatusCode != 202 || len(got.Body) != 0 || got.Header.Get("Content-Type") != "" || got.Header.Get("Content-Length") != "0" {
		t.Errorf("delete: %d %v %s", got.StatusCode, got.Header, got.Body)
	}
	if n := e.countSchedules(t); n != 0 {
		t.Errorf("%d schedules left", n)
	}
	wantText(t, e.scheduleDo("DELETE", "/repair_schedule/x?owner=me"), 404, `{"code":404,"message":"HTTP 404 Not Found"}`)
}

func TestRepairScheduleResource_getPercentRepairedMetricsGoExtra(t *testing.T) {
	e := newScheduleEnv(t)
	id := core.NewTimeUUID()
	e.app.Storage.StorePercentRepairedMetric(core.PercentRepairedMetric{
		Cluster: "testcluster", Node: "127.0.0.1", RepairScheduleID: id, KeyspaceName: "reaper_inc", TableName: "t1", PercentRepaired: 42})
	got := e.scheduleDo("GET", "/repair_schedule/testcluster/"+id.String()+"/percent_repaired")
	want := `[{"cluster":"testcluster","node":"127.0.0.1","repairScheduleId":"` + id.String() + `","keyspaceName":"reaper_inc","tableName":"t1","percentRepaired":42}]`
	if got.StatusCode != 200 || string(got.Body) != want || got.Header.Get("Content-Type") != "application/json" {
		t.Errorf("%d %s", got.StatusCode, got.Body)
	}
	wantText(t, e.scheduleDo("GET", "/repair_schedule/other/"+id.String()+"/percent_repaired"), 200, "[]")
	wantText(t, e.scheduleDo("GET", "/repair_schedule/testcluster/"+zeroUUID+"/percent_repaired"), 200, "[]")
	wantText(t, e.scheduleDo("GET", "/repair_schedule/testcluster/x/percent_repaired"), 404, `{"code":404,"message":"HTTP 404 Not Found"}`)
}

// Ports of RepairScheduleResourceTest. Java calls the resource method directly; Go sends the
// request through the server, so Jersey's and Dropwizard's own answers apply where Java's direct
// call hits the method's defensive branches (noted on each test).

// buildBasicTestRepairSchedule is Java's helper.
func buildBasicTestRepairSchedule(t *testing.T) core.RepairSchedule {
	t.Helper()
	s, err := core.NewRepairScheduleBuilder(core.NewTimeUUID()).
		WithNextActivation(time.Now()).
		WithOwner("test").
		WithRepairParallelism(core.RepairParallelismParallel).
		WithIntensity(1.0).
		WithDaysBetween(1).
		WithSegmentCountPerNode(2).
		Build(core.NewTimeUUID())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// basicTestEditableBody is Java's buildBasicTestEditableRepairSchedule as a PATCH body.
const basicTestEditableBody = `{"intensity":1.0,"owner":"owner-test-2","scheduled_days_between":10,"segment_count_per_node":20,"repair_parallelism":"SEQUENTIAL"}`

// initInMemoryMocks stores Java's unit (cluster-test/keyspace-test) and an ACTIVE schedule
// (1 day, 2 segments, owner-test, PARALLEL, intensity 0.5).
func initInMemoryMocks(t *testing.T) (*resourceEnv, core.RepairSchedule) {
	t.Helper()
	e := newResourceServer(t)
	ctx := context.Background()
	unit, err := e.app.Storage.RepairUnitDao().AddRepairUnit(ctx, core.NewRepairUnitBuilder().
		WithIncrementalRepair(false).WithSubrangeIncrementalRepair(false).WithRepairThreadCount(1).
		WithClusterName("cluster-test").WithKeyspaceName("keyspace-test").WithTimeout(30))
	if err != nil {
		t.Fatal(err)
	}
	s, err := e.app.Storage.RepairScheduleDao().AddRepairSchedule(ctx, core.NewRepairScheduleBuilder(unit.ID).
		WithDaysBetween(1).WithNextActivation(time.Now()).WithSegmentCountPerNode(2).WithOwner("owner-test").
		WithRepairParallelism(core.RepairParallelismParallel).WithCreationTime(time.Now()).WithIntensity(0.5).
		WithState(core.ScheduleStateActive))
	if err != nil {
		t.Fatal(err)
	}
	return e, s
}

func (e *resourceEnv) patchSchedule(id, body string) capturedResponse {
	return e.do("PATCH", captureBase+"/repair_schedule/"+id, strings.NewReader(body), "Content-Type", "application/json")
}

// Java passes a null id and gets the method's 400; over HTTP an id that is not a UUID is
// Jersey's 404 before the method runs (patch-baduuid.txt).
func TestRepairScheduleResource_testPatchRepairScheduleBadPathParam(t *testing.T) {
	e, _ := initInMemoryMocks(t)
	wantText(t, e.patchSchedule("notauuid", basicTestEditableBody), 404, `{"code":404,"message":"HTTP 404 Not Found"}`)
}

// Java passes a null body and gets the method's 400; over HTTP @NotNull answers first: 422 with
// a non-empty error list (patch-null-body.txt).
func TestRepairScheduleResource_testPatchRepairScheduleEmptyBody(t *testing.T) {
	e, s := initInMemoryMocks(t)
	got := e.patchSchedule(s.ID.String(), "")
	wantText(t, got, 422, `{"errors":["The request body must not be null"]}`)
}

// failingUpdateDAO is Java's mock whose updateRepairSchedule answers false.
type failingUpdateDAO struct{ storage.RepairScheduleDAO }

func (failingUpdateDAO) UpdateRepairSchedule(context.Context, core.RepairSchedule) (bool, error) {
	return false, nil
}

// newPatchResource is the env's schedule resource on dao, served alone.
func newPatchResource(e *resourceEnv, dao storage.RepairScheduleDAO) http.Handler {
	r := &repairScheduleResource{appCtx: e.app, repairScheduleDao: dao, logger: slog.New(slog.DiscardHandler), exceptions: slog.New(slog.DiscardHandler)}
	mux := http.NewServeMux()
	mux.HandleFunc("PATCH /repair_schedule/{id}", r.patchRepairSchedule)
	return mux
}

func TestRepairScheduleResource_testPatchRepairScheduleFailedUpdate(t *testing.T) {
	e, s := initInMemoryMocks(t)
	h := newPatchResource(e, failingUpdateDAO{e.app.Storage.RepairScheduleDao()})
	req := httptest.NewRequest("PATCH", "/repair_schedule/"+s.ID.String(), strings.NewReader(basicTestEditableBody))
	req.Header.Set("Content-Type", "application/json")
	got := serve(h, req)
	if got.StatusCode != 500 || len(got.Body) != 0 || got.Header.Get("Content-Type") != "" {
		t.Errorf("%d %v %s", got.StatusCode, got.Header, got.Body)
	}
}

func TestRepairScheduleResource_testPatchRepairScheduleNotFoundSchedule(t *testing.T) {
	e, _ := initInMemoryMocks(t)
	got := e.patchSchedule(core.NewTimeUUID().String(), basicTestEditableBody)
	// Java: Response.status(NOT_FOUND).build(), answered by Jetty without a body (patch-missing.txt)
	if got.StatusCode != 404 || len(got.Body) != 0 || got.Header.Get("Content-Type") != "" ||
		got.Header.Get("Cache-Control") != "must-revalidate,no-cache,no-store" {
		t.Errorf("%d %v %s", got.StatusCode, got.Header, got.Body)
	}
}

func TestRepairScheduleResource_testPatchRepairSchedule(t *testing.T) {
	e, mock := initInMemoryMocks(t)
	got := e.patchSchedule(mock.ID.String(), basicTestEditableBody)
	if got.StatusCode != 200 {
		t.Fatalf("%d %s", got.StatusCode, got.Body)
	}
	p := scheduleStatus(t, got)
	// the edited fields
	for k, want := range map[string]any{"owner": "owner-test-2", "intensity": 1.0, "segment_count_per_node": 20.0,
		"scheduled_days_between": 10.0, "repair_parallelism": "SEQUENTIAL"} {
		if p[k] != want {
			t.Errorf("%s = %v, want %v", k, p[k], want)
		}
	}
	// the others are untouched
	for k, want := range map[string]any{"id": mock.ID.String(), "repair_unit_id": mock.RepairUnitID.String(),
		"creation_time": jodaDateTimeNoMillis(mock.CreationTime.UTC()), "state": "ACTIVE"} {
		if p[k] != want {
			t.Errorf("%s = %v, want %v", k, p[k], want)
		}
	}
	if s := e.storedSchedule(t, mock.ID.String()); s.Owner != "owner-test-2" || s.DaysBetween != 10 {
		t.Errorf("stored: %+v", s)
	}
}

func TestRepairScheduleResource_testApplyRepairPatchBadParams(t *testing.T) {
	patched, err := applyRepairPatchParams(nil, ptr("test2"), ptr(core.RepairParallelismSequential), ptr(0.0), ptr(2), ptr(3), ptr(false), nil)
	if patched != nil || err != nil {
		t.Errorf("%v %v", patched, err)
	}
}

// Java's assertions; the adaptive and threshold fields Java resets are checked by
// applyRepairPatchParamsKeepsGoExtra (decision 2026-12-16).
func TestRepairScheduleResource_testApplyRepairPatchParamsEmpty(t *testing.T) {
	s := buildBasicTestRepairSchedule(t)
	patched, err := applyRepairPatchParams(&s, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !patched.NextActivation.Equal(s.NextActivation) || patched.RepairUnitID != s.RepairUnitID || patched.ID != s.ID ||
		patched.Owner != s.Owner || patched.RepairParallelism != s.RepairParallelism || patched.Intensity != s.Intensity ||
		patched.DaysBetween != s.DaysBetween || patched.SegmentCountPerNode != s.SegmentCountPerNode {
		t.Errorf("patched %+v\nfrom %+v", *patched, s)
	}
}

func TestRepairScheduleResource_testApplyRepairPatchParams(t *testing.T) {
	s := buildBasicTestRepairSchedule(t)
	patched, err := applyRepairPatchParams(&s, ptr("test2"), ptr(core.RepairParallelismSequential), ptr(0.0), ptr(2), ptr(3), ptr(false), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !patched.NextActivation.Equal(s.NextActivation) || patched.RepairUnitID != s.RepairUnitID || patched.ID != s.ID ||
		patched.Owner != "test2" || patched.RepairParallelism != core.RepairParallelismSequential || patched.Intensity != 0.0 ||
		patched.DaysBetween != 2 || patched.SegmentCountPerNode != 3 {
		t.Errorf("patched %+v", *patched)
	}
}

// Deviation (decision 2026-12-16): an omitted adaptive or threshold keeps the stored value; Java
// sets adaptive to false and the threshold to -1 (patch-owner-only.txt).
func TestRepairScheduleResource_applyRepairPatchParamsKeepsGoExtra(t *testing.T) {
	s := buildBasicTestRepairSchedule(t)
	s.Adaptive, s.PercentUnrepairedThreshold = true, 10
	patched, err := applyRepairPatchParams(&s, ptr(" me "), nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if patched.Owner != "me" || !patched.Adaptive || patched.PercentUnrepairedThreshold != 10 {
		t.Errorf("patched %+v", *patched)
	}
	patched, err = applyRepairPatchParams(&s, nil, nil, nil, nil, nil, ptr(false), ptr(-1))
	if err != nil {
		t.Fatal(err)
	}
	if patched.Adaptive || patched.PercentUnrepairedThreshold != -1 {
		t.Errorf("explicit values not applied: %+v", *patched)
	}
}

func TestRepairScheduleResource_patchRepairScheduleGoExtra(t *testing.T) {
	e := newScheduleEnv(t)
	s2 := e.addS2(t)
	id := s2.ID.String()
	const unprocessable = `{"code":400,"message":"Unable to process JSON"}`
	for _, tc := range []struct {
		name, contentType, body string
		status                  int
		want                    string // the exact body, or for a 200 the fields checked
	}{
		{"text", "text/plain", `{"owner":"x"}`, 415, `{"code":415,"message":"HTTP 415 Unsupported Media Type"}`},
		{"no content type", "", `{"owner":"x"}`, 415, `{"code":415,"message":"HTTP 415 Unsupported Media Type"}`},
		{"vendor json", "application/vnd.foo+json", `{"owner":"x"}`, 415, `{"code":415,"message":"HTTP 415 Unsupported Media Type"}`},
		{"no body", "application/json", ``, 422, `{"errors":["The request body must not be null"]}`},
		{"null body", "application/json", `null`, 422, `{"errors":["The request body must not be null"]}`},
		{"bad json", "application/json", `{"owner":`, 400, unprocessable},
		{"bad enum", "application/json", `{"repair_parallelism":"nope"}`, 400, unprocessable},
		{"array", "application/json", `[{"owner":"x"}]`, 400, unprocessable},
		{"days bool", "application/json", `{"scheduled_days_between":true}`, 400, unprocessable},
		{"empty object", "application/json", `{}`, 422, `{"errors":["The request body must contain at least one valid field value"]}`},
		{"threshold only", "application/json", `{"percent_unrepaired_threshold":5}`, 422, `{"errors":["The request body must contain at least one valid field value"]}`},
		{"camel case", "application/json", `{"daysBetween":5}`, 422, `{"errors":["The request body must contain at least one valid field value"]}`},
		{"blank owner", "application/json", `{"owner":"  "}`, 422, `{"errors":["owner must not be empty if it is provided"]}`},
		{"ranges", "application/json", `{"intensity":2,"scheduled_days_between":32,"segment_count_per_node":-1,"percent_unrepaired_threshold":100}`, 422,
			`{"errors":["daysBetween must be less than or equal to 31","intensity must be less than or equal to 1",` +
				`"percentUnrepairedThreshold must be less than or equal to 99","segmentCountPerNode must be greater than or equal to 0"]}`},
		{"owner only keeps adaptive and threshold", "application/json", `{"owner":" bob ","foo":1}`, 200,
			`owner=bob adaptive=true threshold=10 days=7 parallelism=PARALLEL`},
		{"charset", "Application/JSON; charset=utf-8", `{"owner":1,"repair_parallelism":"dc_parallel","scheduled_days_between":"5"}`, 200,
			`owner=1 adaptive=true threshold=10 days=5 parallelism=DATACENTER_AWARE`},
		{"explicit adaptive and threshold", "application/json", `{"owner":"me","adaptive":"false","percent_unrepaired_threshold":-1,"scheduled_days_between":5.5}`, 200,
			`owner=me adaptive=false threshold=-1 days=5 parallelism=DATACENTER_AWARE`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var headers []string
			if tc.contentType != "" {
				headers = []string{"Content-Type", tc.contentType}
			}
			got := e.do("PATCH", captureBase+"/repair_schedule/"+id, strings.NewReader(tc.body), headers...)
			if got.StatusCode != tc.status {
				t.Fatalf("%d %s", got.StatusCode, got.Body)
			}
			if tc.status != 200 {
				wantText(t, got, tc.status, tc.want)
				return
			}
			p := scheduleStatus(t, got)
			fields := fmt.Sprintf("owner=%v adaptive=%v threshold=%v days=%v parallelism=%v",
				p["owner"], p["adaptive"], p["percent_unrepaired_threshold"], p["scheduled_days_between"], p["repair_parallelism"])
			if fields != tc.want {
				t.Errorf("got  %s\nwant %s", fields, tc.want)
			}
			stored := view.NewRepairScheduleStatus(e.storedSchedule(t, id), e.unitOf(t, e.storedSchedule(t, id)))
			if b, _ := marshalJSON(stored); string(b) != string(got.Body) {
				t.Errorf("stored %s\nanswered %s", b, got.Body)
			}
		})
	}
	// the Content-Type is checked before the id, the id before the body
	if got := e.do("PATCH", captureBase+"/repair_schedule/notauuid", strings.NewReader("{"), "Content-Type", "text/plain"); got.StatusCode != 415 {
		t.Errorf("text, bad id: %d", got.StatusCode)
	}
	wantText(t, e.do("PATCH", captureBase+"/repair_schedule/notauuid", strings.NewReader("{"), "Content-Type", "application/json"),
		404, `{"code":404,"message":"HTTP 404 Not Found"}`)
	// a validation failure is answered before the schedule is read
	wantText(t, e.patchSchedule(zeroUUID, `{}`), 422, `{"errors":["The request body must contain at least one valid field value"]}`)
	// a Content-Type that does not parse: Jetty's bare 400
	for _, ct := range []string{"application/json;foo", ""} {
		r := httptest.NewRequest("PATCH", captureBase+"/repair_schedule/"+id, strings.NewReader(`{"owner":"x"}`))
		r.Header["Content-Type"] = []string{ct}
		got := serve(e.server.AppHandler(), r)
		if got.StatusCode != 400 || len(got.Body) != 0 || got.Header.Get("Cache-Control") != "must-revalidate,no-cache,no-store" {
			t.Errorf("Content-Type %q: %d %v %s", ct, got.StatusCode, got.Header, got.Body)
		}
	}
}

func TestRepairScheduleResource_rolesGoExtra(t *testing.T) {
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
	request := func(method, path, token string) *http.Request {
		r := httptest.NewRequest(method, path, strings.NewReader(`{"owner":"x"}`))
		r.Header.Set("Content-Type", "application/json")
		if token != "" {
			r = withBearer(r, token)
		}
		return r
	}

	// RGO-36: auth runs before the path is parsed.
	if got := serve(h, request("GET", "/repair_schedule/notauuid", "")); got.StatusCode != 401 {
		t.Errorf("GET /repair_schedule/notauuid without a token: %d", got.StatusCode)
	}
	reads := []string{"/repair_schedule", "/repair_schedule/" + id, "/repair_schedule/cluster/x", "/repair_schedule/x/" + id + "/percent_repaired"}
	for _, path := range reads {
		if got := serve(h, request("GET", path, "")); got.StatusCode != 401 {
			t.Errorf("GET %s without a token: %d", path, got.StatusCode)
		}
		if got := serve(h, request("GET", path, reader)); got.StatusCode == 401 || got.StatusCode == 403 {
			t.Errorf("GET %s as user: %d", path, got.StatusCode)
		}
	}
	writes := [][2]string{{"POST", "/repair_schedule"}, {"PUT", "/repair_schedule/" + id + "?state=PAUSED"},
		{"PATCH", "/repair_schedule/" + id}, {"POST", "/repair_schedule/start/" + id}, {"DELETE", "/repair_schedule/" + id + "?owner=me"}}
	for _, mp := range writes {
		if got := serve(h, request(mp[0], mp[1], "")); got.StatusCode != 401 {
			t.Errorf("%s %s without a token: %d", mp[0], mp[1], got.StatusCode)
		}
		got := serve(h, request(mp[0], mp[1], reader))
		if got.StatusCode != 403 || string(got.Body) != `{"code":403,"message":"User not authorized."}` {
			t.Errorf("%s %s as user: %d %s", mp[0], mp[1], got.StatusCode, got.Body)
		}
		if got := serve(h, request(mp[0], mp[1], admin)); got.StatusCode == 401 || got.StatusCode == 403 {
			t.Errorf("%s %s as operator: %d", mp[0], mp[1], got.StatusCode)
		}
	}
	// Jersey matches @Consumes before the auth filters: a wrong media type is 415 even without a token.
	r := httptest.NewRequest("PATCH", "/repair_schedule/"+id, strings.NewReader(`{"owner":"x"}`))
	r.Header.Set("Content-Type", "text/plain")
	if got := serve(h, r); got.StatusCode != 415 {
		t.Errorf("PATCH text/plain without a token: %d", got.StatusCode)
	}
}

// A schedule request without repairThreadCount takes the configured repairThreadCount; a
// request with one keeps it.
//
// Java: RepairScheduleResource.addRepairSchedule (repairThreadCountParam.orElse(config.getRepairThreadCount()))
func TestAddRepairSchedule_repairThreadCountFromConfig(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  int
	}{
		{"", 4},
		{"&repairThreadCount=2", 2},
		{"&repairThreadCount=1", 1},
	} {
		e := newScheduleEnv(t)
		e.app.Config.RepairThreadCount = 4
		got := e.postSchedule(scheduleQuery + "&scheduleDaysBetween=7" + tc.query)
		if got.StatusCode != 201 {
			t.Fatalf("%q: %d %s", tc.query, got.StatusCode, got.Body)
		}
		if unit := e.unitOf(t, e.scheduleFrom(t, got)); unit.RepairThreadCount != tc.want {
			t.Errorf("%q: unit threads %d, want %d", tc.query, unit.RepairThreadCount, tc.want)
		}
	}
}
