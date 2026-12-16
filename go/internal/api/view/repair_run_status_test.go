package view

// Port of RepairRunStatusTest's duration cases (testRoundIntensity and testDateTimeToIso8601 are in
// json_types_test.go). Java calls DateTime.now() inside the constructor; Go passes now.

import (
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

func ptr[T any](v T) *T { return &v }

// testStatus is the 25-argument constructor call shared by the Java tests.
func testStatus(state core.RunState, start, end, pause time.Time, now time.Time) RepairRunStatus {
	return newRepairRunStatus(RepairRunStatus{
		ID:                core.NewTimeUUID(),
		ClusterName:       ptr("test"),
		KeyspaceName:      ptr("test"),
		ColumnFamilies:    []string{},
		SegmentsRepaired:  10,
		TotalSegments:     100,
		State:             &state,
		StartTime:         start,
		EndTime:           end,
		Cause:             ptr("test"),
		Owner:             ptr("alex"),
		LastEvent:         ptr(""),
		CreationTime:      time.Date(2018, 4, 11, 15, 0, 0, 0, time.UTC),
		PauseTime:         pause,
		Intensity:         0.9,
		RepairParallelism: ptr(core.RepairParallelismParallel),
		Nodes:             []string{},
		Datacenters:       []string{},
		BlacklistedTables: []string{},
		RepairThreadCount: 1,
		RepairUnitID:      core.NewTimeUUID(),
		SegmentTimeout:    30,
	}, now)
}

func assertDuration(t *testing.T, s RepairRunStatus, want string) {
	t.Helper()
	if s.Duration == nil || *s.Duration != want {
		t.Errorf("duration = %v, want %q", s.Duration, want)
	}
}

func TestRepairRunStatus_testRunningRepairDuration(t *testing.T) {
	now := time.Now()
	s := testStatus(core.RunStateRunning, now.Add(-time.Minute), time.Time{}, time.Time{}, now)
	assertDuration(t, s, "1 minute 0 seconds")
}

func TestRepairRunStatus_testFinishedRepairDuration(t *testing.T) {
	now := time.Now()
	s := testStatus(core.RunStateDone, now.Add(-time.Minute-30*time.Second), now, time.Time{}, now)
	assertDuration(t, s, "1 minute 30 seconds")
}

func TestRepairRunStatus_testPausedRepairDuration(t *testing.T) {
	now := time.Now()
	s := testStatus(core.RunStatePaused, now.Add(-time.Minute-50*time.Second), now, now.Add(-time.Minute), now)
	assertDuration(t, s, "1 minute 50 seconds")
}

func TestRepairRunStatus_testAbortedRepairDuration(t *testing.T) {
	now := time.Now()
	s := testStatus(core.RunStateAborted, now.Add(-time.Minute-30*time.Second), now, now.Add(-time.Minute), now)
	assertDuration(t, s, "1 minute 30 seconds")
}

// Review focus 2: no start time, or RUNNING with no segment repaired, gives null duration and/or
// ETA (written as null, not left out).
func TestRepairRunStatus_noProgressGoExtra(t *testing.T) {
	now := time.Now()
	noStart := testStatus(core.RunStateRunning, time.Time{}, time.Time{}, time.Time{}, now)
	if noStart.Duration != nil || !noStart.EstimatedTimeOfArrival.IsZero() {
		t.Errorf("no start: duration %v, ETA %v", noStart.Duration, noStart.EstimatedTimeOfArrival)
	}
	s := testStatus(core.RunStateRunning, now.Add(-time.Minute), time.Time{}, time.Time{}, now)
	s = newRepairRunStatus(func() RepairRunStatus { s.SegmentsRepaired = 0; return s }(), now)
	if !s.EstimatedTimeOfArrival.IsZero() {
		t.Errorf("0 repaired: ETA %v", s.EstimatedTimeOfArrival)
	}
	b := string(must(s.MarshalJSON()))
	for _, want := range []string{`"estimated_time_of_arrival":null`, `"duration":"1 minute 0 seconds"`} {
		if !strings.Contains(b, want) {
			t.Errorf("%s not in %s", want, b)
		}
	}
	// DONE without end time (not buildable from core, possible with the 25-argument constructor).
	done := testStatus(core.RunStateDone, now.Add(-time.Minute), time.Time{}, time.Time{}, now)
	if done.Duration != nil {
		t.Errorf("DONE without end: duration %v", *done.Duration)
	}
	// A start in the future (clock skew): Java throws, Go clamps the duration to 0.
	future := testStatus(core.RunStateRunning, now.Add(time.Minute), time.Time{}, time.Time{}, now)
	assertDuration(t, future, "0 seconds")
}
