package view

// Golden tests: each case rebuilds, from Go core objects, the input ViewGoldenFixture.java built
// from Java ones, and compares the JSON byte for byte with testdata/javaviews.

import (
	"bytes"
	"encoding/json"
	"math/big"
	"reflect"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

var (
	fixtureNow   = time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	runID        = core.MustParseUUID("11111111-1111-1111-1111-111111111111")
	unitID       = core.MustParseUUID("22222222-2222-2222-2222-222222222222")
	scheduleID   = core.MustParseUUID("33333333-3333-3333-3333-333333333333")
	segmentID1   = core.MustParseUUID("44444444-4444-4444-4444-444444444441")
	segmentID2   = core.MustParseUUID("44444444-4444-4444-4444-444444444442")
	hostID       = core.MustParseUUID("55555555-5555-5555-5555-555555555555")
	oddString    = "<b>&\"q\" é日本  \n\u0001/"
	creationTime = time.Date(2026, 12, 1, 8, 30, 0, 0, time.UTC)
)

// encode is what the API's writeJSON sends: encoding/json without HTML escaping, no newline.
// encoding/json always escapes U+2028 and U+2029, which Jackson writes raw, so only goldens without
// them are byte-equal through encode; marshalList is the byte-exact path.
func encode(t *testing.T, v any) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		t.Fatal(err)
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
}

// assertGolden compares got with the golden file byte for byte and, on failure, says where they
// first differ and whether they are at least JSON-equal.
func assertGolden(t *testing.T, name string, got []byte) {
	t.Helper()
	want := golden(t, name)
	if bytes.Equal(got, want) {
		return
	}
	i := 0
	for i < len(got) && i < len(want) && got[i] == want[i] {
		i++
	}
	var g, w any
	jsonEqual := json.Unmarshal(got, &g) == nil && json.Unmarshal(want, &w) == nil && reflect.DeepEqual(g, w)
	t.Errorf("%s: differs at byte %d (JSON-equal: %v)\n got: ...%s\nwant: ...%s", name, i, jsonEqual, excerpt(got, i), excerpt(want, i))
}

func excerpt(b []byte, i int) string {
	from, to := max(i-40, 0), min(i+60, len(b))
	return string(b[from:to])
}

// marshalList is a JSON array of the elements' own MarshalJSON output.
func marshalList[T interface{ MarshalJSON() ([]byte, error) }](l []T) []byte {
	return appendArray(nil, l)
}

// assertJSONEqual checks that got and the golden decode to the same value.
func assertJSONEqual(t *testing.T, name string, got []byte) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal(got, &g); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if err := json.Unmarshal(golden(t, name), &w); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Errorf("%s: not JSON-equal:\n got: %s", name, got)
	}
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func fixtureUnit(incremental, subrangeIncremental bool) core.RepairUnitBuilder {
	return core.NewRepairUnitBuilder().
		WithClusterName("test").
		WithKeyspaceName("ks").
		WithColumnFamilies([]string{"t1", "t2"}).
		WithIncrementalRepair(incremental).
		WithSubrangeIncrementalRepair(subrangeIncremental).
		WithRepairThreadCount(2).
		WithTimeout(30)
}

func fixtureRun(state core.RunState, intensity float64, segmentCount int) core.RepairRunBuilder {
	return core.NewRepairRunBuilder("test", unitID).
		WithRunState(state).
		WithCreationTime(creationTime).
		WithIntensity(intensity).
		WithSegmentCount(segmentCount).
		WithRepairParallelism(core.RepairParallelismDatacenterAware).
		WithTables([]string{"t2", "t1"})
}

func runningStatus() RepairRunStatus {
	run := must(fixtureRun(core.RunStateRunning, 0.5, 100).
		WithStartTime(fixtureNow.Add(-(time.Hour + 2*time.Minute + 3*time.Second))).
		WithCause(oddString).
		WithOwner("o'wner <x@y>").
		WithLastEvent("segment 7 started").
		Build(runID))
	return NewRepairRunStatus(run, must(fixtureUnit(false, false).Build(unitID)), 10, fixtureNow)
}

func activeScheduleStatus() RepairScheduleStatus {
	return NewRepairScheduleStatus(must(fixtureSchedule(core.ScheduleStateActive, 0.75).Build(scheduleID)), must(fixtureUnit(false, false).Build(unitID)))
}

func fixtureSchedule(state core.ScheduleState, intensity float64) core.RepairScheduleBuilder {
	return core.NewRepairScheduleBuilder(unitID).
		WithState(state).
		WithDaysBetween(7).
		WithNextActivation(fixtureNow.AddDate(0, 0, 1)).
		WithRunHistory([]core.UUID{runID}).
		WithRepairParallelism(core.RepairParallelismSequential).
		WithIntensity(intensity).
		WithCreationTime(time.Date(2026, 11, 30, 23, 59, 59, 999e6, time.UTC)).
		WithOwner("alice").
		WithSegmentCountPerNode(64)
}

func TestRepairRunStatus_goldenGoExtra(t *testing.T) {
	unit := must(fixtureUnit(false, false).Build(unitID))
	start := fixtureNow.AddDate(0, 0, -2)
	cases := map[string]func() RepairRunStatus{
		"running": runningStatus,
		"not_started": func() RepairRunStatus {
			return NewRepairRunStatus(must(fixtureRun(core.RunStateNotStarted, 0.75, 16).Build(runID)), unit, 0, fixtureNow)
		},
		"done_long": func() RepairRunStatus {
			run := must(fixtureRun(core.RunStateDone, 1.0, 100).WithStartTime(start).WithEndTime(start.AddDate(0, 0, 1).Add(time.Second)).Build(runID))
			return NewRepairRunStatus(run, unit, 100, fixtureNow)
		},
		"paused": func() RepairRunStatus {
			run := must(fixtureRun(core.RunStatePaused, 0.9, 7).
				WithStartTime(fixtureNow.Add(-21*time.Minute - time.Millisecond)).
				WithPauseTime(fixtureNow.Add(-time.Minute)).
				Build(runID))
			return NewRepairRunStatus(run, unit, 3, fixtureNow)
		},
		"error": func() RepairRunStatus {
			run := must(fixtureRun(core.RunStateError, 0.12345678, 10).WithStartTime(fixtureNow.Add(-11 * time.Second)).WithEndTime(fixtureNow).Build(runID))
			return NewRepairRunStatus(run, unit, 4, fixtureNow)
		},
		"incremental": func() RepairRunStatus {
			u := must(fixtureUnit(true, true).WithNodes([]string{"node2", "node1"}).WithDatacenters([]string{"dc1"}).WithBlacklistedTables([]string{"bl"}).Build(unitID))
			run := must(fixtureRun(core.RunStateRunning, 0.25, 30).
				WithStartTime(fixtureNow.Add(-59*time.Second - 999*time.Millisecond)).
				WithRepairParallelism(core.RepairParallelismParallel).
				WithAdaptiveSchedule(true).
				Build(runID))
			return NewRepairRunStatus(run, u, 0, fixtureNow)
		},
		"null_collections": func() RepairRunStatus {
			return newRepairRunStatus(RepairRunStatus{}, fixtureNow)
		},
	}
	for name, build := range cases {
		t.Run(name, func(t *testing.T) {
			s := build()
			got, err := s.MarshalJSON()
			if err != nil {
				t.Fatal(err)
			}
			assertGolden(t, "repair_run_status-"+name, got)
			assertJSONEqual(t, "repair_run_status-"+name, encode(t, s))
		})
	}
}

func TestRepairScheduleStatus_goldenGoExtra(t *testing.T) {
	cases := map[string]func() RepairScheduleStatus{
		"active": activeScheduleStatus,
		"paused": func() RepairScheduleStatus {
			u := must(fixtureUnit(false, true).WithNodes([]string{"n1"}).WithDatacenters([]string{"dc2", "dc1"}).Build(unitID))
			s := must(fixtureSchedule(core.ScheduleStatePaused, 1.0).
				WithPauseTime(fixtureNow.Add(-3 * time.Hour)).
				WithAdaptive(true).
				WithPercentUnrepairedThreshold(10).
				Build(scheduleID))
			return NewRepairScheduleStatus(s, u)
		},
		"test_data": repairScheduleStatusTestData,
	}
	for name, build := range cases {
		t.Run(name, func(t *testing.T) {
			s := build()
			assertGolden(t, "repair_schedule_status-"+name, must(s.MarshalJSON()))
			assertGolden(t, "repair_schedule_status-"+name, encode(t, s))
		})
	}
}

func fixtureNodesStatus(source string, states []map[string]string) NodesStatus {
	return NewNodesStatusFromEndpointStates(source, states)
}

func fixtureEndpoint(dc, rack, ip, alive, status, load string) map[string]string {
	return map[string]string{
		"DC": dc, "RACK": rack, "ENDPOINT_IP": ip, "IS_ALIVE": alive, "STATUS_WITH_PORT": status,
		"LOAD": load, "HOST_ID": hostID.String(), "RELEASE_VERSION": "4.1.3", "TOKENS": "<hidden>",
		"SEVERITY": "0.0",
	}
}

func TestClusterStatus_goldenGoExtra(t *testing.T) {
	cluster := must(core.NewClusterBuilder().
		WithName("test<&>cluster").
		WithSeedHosts([]string{"127.0.0.2", "127.0.0.1"}).
		WithPartitioner("org.apache.cassandra.dht.Murmur3Partitioner").
		Build())

	full := NewClusterStatus(cluster, "", false,
		[]RepairRunStatus{runningStatus()},
		[]RepairScheduleStatus{activeScheduleStatus()},
		fixtureNodesStatus("127.0.0.1", []map[string]string{
			fixtureEndpoint("dc1", "rack1", "127.0.0.1", "true", "NORMAL,-9223372036854775808", "1.5"),
			fixtureEndpoint("dc2", "rack1", "127.0.0.2", "false", "NORMAL,0", "100"),
		}))
	assertGolden(t, "cluster_status-full", must(full.MarshalJSON()))
	assertJSONEqual(t, "cluster_status-full", encode(t, full))

	empty := NewClusterStatus(cluster, "", false, nil, nil, fixtureNodesStatus("127.0.0.1", nil))
	assertGolden(t, "cluster_status-empty", must(empty.MarshalJSON()))
	assertGolden(t, "cluster_status-empty", encode(t, empty))
}

func ringRange(start, end string) core.RingRange {
	return must(core.ParseRingRange(start, end))
}

func TestRepairSegmentJSON_goldenGoExtra(t *testing.T) {
	notStartedRange := must(core.NewSegmentBuilder().WithTokenRanges([]core.RingRange{ringRange("-9223372036854775808", "0")}).Build())
	notStarted := must(core.NewRepairSegmentBuilder(notStartedRange, unitID).WithRunID(runID).WithID(segmentID1).Build())

	doneRange := must(core.NewSegmentBuilder().
		WithTokenRanges([]core.RingRange{
			ringRange("9223372036854775807", "9223372036854775808"),
			ringRange("100000000000000000000", "170141183460469231731687303715884105727"),
		}).
		WithReplicas(map[string]string{"10.0.0.3": "dc2", "10.0.0.1": "dc1"}).
		Build())
	done := must(core.NewRepairSegmentBuilder(doneRange, unitID).
		WithRunID(runID).
		WithID(segmentID2).
		WithState(core.SegmentStateDone).
		WithFailCount(2).
		WithCoordinatorHost("10.0.0.1").
		WithStartTime(fixtureNow.Add(-5*time.Minute + 123*time.Millisecond)).
		WithEndTime(fixtureNow).
		WithReplicas(map[string]string{"10.0.0.1": "dc1"}).
		WithHostID(hostID).
		Build())

	segments := []RepairSegmentJSON{NewRepairSegmentJSON(notStarted), NewRepairSegmentJSON(done)}
	assertGolden(t, "repair_segments", marshalList(segments))
	assertGolden(t, "repair_segments", encode(t, segments))
}

// A token that is not set (never the case for a built segment) is written as null.
func TestRepairSegmentJSON_nilTokenGoExtra(t *testing.T) {
	seg := core.RepairSegment{TokenRange: core.Segment{BaseRange: core.RingRange{Start: big.NewInt(1)}}}
	got := string(must(NewRepairSegmentJSON(seg).MarshalJSON()))
	want := `{"id":null,"runId":null,"repairUnitId":null,"tokenRange":{"baseRange":{"start":1,"end":null},"tokenRanges":[],"replicas":{}},"failCount":0,"state":"NOT_STARTED","coordinatorHost":null,"startTime":null,"endTime":null,"replicas":{},"hostID":null}`
	if got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

// The small bodies need no view type: encoding/json without HTML escaping writes what Jackson does.
func TestSmallBodies_goldenGoExtra(t *testing.T) {
	assertGolden(t, "datacenter_availability", encode(t, map[string]string{"datacenterAvailability": "ALL"}))
	assertGolden(t, "cluster_names", encode(t, []string{"a<b>&c", "cluster2"}))
}
