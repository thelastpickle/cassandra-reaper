package api

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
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
// Cassandra 4.1.4) with the captured keyspaces: reaper_test (t_stcs, t_twcs) and reaper_inc (t1).
func newScheduleEnv(t *testing.T) *resourceEnv {
	t.Helper()
	e := newRunCaptureEnv(t)
	tables := map[string][]core.Table{
		"reaper_test": {
			{Name: "t_stcs", CompactionStrategy: "org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy"},
			{Name: "t_twcs", CompactionStrategy: "org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy"},
		},
		"reaper_inc": {{Name: "t1", CompactionStrategy: "org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy"}},
	}
	e.facade.GetTablesForKeyspaceFn = func(_ context.Context, _ core.Cluster, ks string) ([]core.Table, error) {
		return slices.Clone(tables[ks]), nil
	}
	e.facade.GetKeyspacesFn = func(context.Context, core.Cluster) ([]string, error) {
		return []string{"reaper_inc", "reaper_test"}, nil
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
		unit.IncrementalRepair || unit.SubrangeIncrementalRepair || unit.RepairThreadCount != defaultRepairThreadCount || unit.Timeout != 30 ||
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
