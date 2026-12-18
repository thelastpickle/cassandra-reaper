//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"
)

// schedulingPeriod is the SchedulingManager's period (60 s, not configurable), plus slack for
// its initial delay and the run's start.
const schedulingPeriod = 70 * time.Second

func scheduledCause(scheduleID string) string {
	return "scheduled run (schedule id " + scheduleID + ")"
}

// waitScheduledRun waits for a run of keyspace started by the schedule.
func waitScheduledRun(t *testing.T, keyspace, scheduleID string, limit time.Duration) run {
	t.Helper()
	var found run
	err := Poll(context.Background(), "a run of schedule "+scheduleID, 2*time.Second, limit, func() (bool, error) {
		for _, r := range runsOfKeyspace(t, keyspace) {
			if r.Cause == scheduledCause(scheduleID) {
				found = r
				return true, nil
			}
		}
		return false, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return found
}

// Test06_schedule: a schedule with a trigger time in the past starts a run within one
// SchedulingManager period, by itself (no POST /repair_schedule/start), and the run reaches DONE.
func Test06_schedule(t *testing.T) {
	scenario(t)
	created := time.Now()
	s := createSchedule(t, ksSched, created.Add(-time.Minute), map[string]string{
		"segmentCountPerNode": "4", "intensity": "1.0",
	})
	t.Cleanup(func() { deleteSchedule(t, s.ID) })
	r := waitScheduledRun(t, ksSched, s.ID, schedulingPeriod)
	t.Logf("schedule fired after %s: run %s", time.Since(created).Round(time.Second), r.ID)
	waitRun(t, r.ID, "DONE", 10*time.Minute)
	assertAllSegmentsDone(t, r.ID)
}

// Test07_no_overlap (batch 8): a due schedule on the repair unit of a RUNNING, then PAUSED,
// manual run postpones its trigger (the log says so in both states) and starts nothing; two runs
// of the unit are never RUNNING at once. The postponed trigger stays due (decision 2026-12-18):
// once the manual run is ABORTED, the schedule fires within one period and its run reaches DONE.
// 5 segments per node (17 segments) keep the manual run RUNNING past the first postponement
// (one segment per 10 s interval) and the schedule's run short.
func Test07_no_overlap(t *testing.T) {
	scenario(t)
	manual := createRun(t, ksOverlap, map[string]string{"segmentCountPerNode": "5", "intensity": "0.5"})
	setRunState(t, manual.ID, "RUNNING")
	waitRun(t, manual.ID, "RUNNING", time.Minute)

	created := time.Now()
	s := createSchedule(t, ksOverlap, created.Add(-time.Minute), map[string]string{
		"segmentCountPerNode": "5", "intensity": "0.5",
	})
	t.Cleanup(func() { deleteSchedule(t, s.ID) })
	if s.RepairUnitID != manual.RepairUnitID {
		t.Fatalf("schedule unit %s, manual run unit %s: the scenario needs one unit", s.RepairUnitID, manual.RepairUnitID)
	}

	// checkNoOverlap fails if two runs of the unit are RUNNING, or if the schedule started a run.
	checkNoOverlap := func() {
		running := 0
		for _, r := range runsOfKeyspace(t, ksOverlap) {
			if r.State == "RUNNING" {
				running++
			}
			if r.Cause == scheduledCause(s.ID) {
				t.Fatalf("the schedule started run %s (%s) while manual run %s is in flight", r.ID, r.State, manual.ID)
			}
		}
		if running > 1 {
			t.Fatalf("%d runs of unit %s RUNNING at once", running, manual.RepairUnitID)
		}
	}
	postponedIn := func(state string) *regexp.Regexp {
		return regexp.MustCompile(`there is repair \(id ` + manual.ID + `\) in state '` + state + `' for repair unit '` +
			manual.RepairUnitID + `', postponing current schedule trigger until next scheduling`)
	}
	postponed := postponedIn("RUNNING")
	err := Poll(context.Background(), "the schedule's trigger postponed", 2*time.Second, schedulingPeriod, func() (bool, error) {
		checkNoOverlap()
		return len(reaperLogLines(t, created, postponed)) > 0, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if st := getRun(t, manual.ID).State; st != "RUNNING" {
		t.Fatalf("manual run is %s, want RUNNING still: raise its segment count", st)
	}
	t.Logf("postponed: %s", strings.Join(reaperLogLines(t, created, postponed), "\n"))

	// PAUSED: the trigger, still due, is postponed again; no second run for one period.
	setRunState(t, manual.ID, "PAUSED")
	waitRun(t, manual.ID, "PAUSED", time.Minute)
	paused := time.Now()
	for end := paused.Add(schedulingPeriod); time.Now().Before(end); time.Sleep(2 * time.Second) {
		checkNoOverlap()
	}
	if lines := reaperLogLines(t, paused, postponedIn("PAUSED")); len(lines) == 0 {
		t.Fatalf("no postponement while the manual run was PAUSED (the trigger must stay due)")
	} else {
		t.Logf("postponed while PAUSED: %s", lines[0])
	}

	// ABORTED: the schedule fires within one period.
	setRunState(t, manual.ID, "ABORTED")
	waitRun(t, manual.ID, "ABORTED", time.Minute)
	aborted := time.Now()
	r := waitScheduledRun(t, ksOverlap, s.ID, schedulingPeriod)
	t.Logf("schedule fired %s after the abort: run %s", time.Since(aborted).Round(time.Second), r.ID)
	waitRun(t, r.ID, "DONE", 10*time.Minute)
	assertAllSegmentsDone(t, r.ID)
}

// Test08_rf1_clean_logs (batch 8): on RF=1 Cassandra answers "nothing to repair" (repair-0) for
// every segment. One schedule started three times, each run to DONE, leaves the log clean: in
// particular no "illegal multiple 'COMPLETE'" and no "RepairRun FAILURE, scheduling retry", at
// any level.
func Test08_rf1_clean_logs(t *testing.T) {
	start := time.Now()
	scenario(t)
	// Tomorrow: only the explicit starts below run it. One segment per node keeps the runs short
	// (segments are coalesced from the vnode ranges).
	s := createSchedule(t, ksRF1, time.Now().Add(24*time.Hour), map[string]string{
		"segmentCountPerNode": "1", "intensity": "1.0",
	})
	t.Cleanup(func() { deleteSchedule(t, s.ID) })
	seen := map[string]bool{}
	for i := 1; i <= 3; i++ {
		// The start sets the schedule's next activation to now, as Java: the SchedulingManager
		// starts the run within one period.
		call(t, http.MethodPost, "/repair_schedule/start/"+s.ID, nil, nil)
		var r run
		err := Poll(context.Background(), fmt.Sprintf("run %d of schedule %s", i, s.ID), time.Second, schedulingPeriod, func() (bool, error) {
			for _, x := range runsOfKeyspace(t, ksRF1) {
				if !seen[x.ID] && x.Cause == scheduledCause(s.ID) {
					r = x
					return true, nil
				}
			}
			return false, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		seen[r.ID] = true
		waitRun(t, r.ID, "DONE", 5*time.Minute)
		assertAllSegmentsDone(t, r.ID)
		t.Logf("run %d: %s DONE, %d segments", i, r.ID, r.TotalSegments)
	}
	// Let a few RepairManager intervals pass after the last DONE: the batch 8 errors came after.
	time.Sleep(30 * time.Second)
	bad := regexp.MustCompile(`illegal multiple 'COMPLETE'|RepairRun FAILURE, scheduling retry`)
	if lines := reaperLogLines(t, start, bad); len(lines) > 0 {
		t.Errorf("Reaper logged:\n%s", strings.Join(lines, "\n"))
	}
}
