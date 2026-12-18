//go:build e2e

package e2e

import (
	"testing"
	"time"
)

// Test02_full: a full subrange repair at intensity 1.0, 4 segments per node, to DONE; every
// segment DONE and the RepairRunner gauges agree (segmentsDone == segmentsTotal, labelled with
// the repair unit id, RGO-41).
func Test02_full(t *testing.T) {
	scenario(t)
	r := createRun(t, ksFull, map[string]string{
		"segmentCountPerNode": "4", "intensity": "1.0", "incrementalRepair": "false",
	})
	setRunState(t, r.ID, "RUNNING")
	done := waitRun(t, r.ID, "DONE", 10*time.Minute)
	segs := assertAllSegmentsDone(t, r.ID)
	if done.SegmentsRepaired != len(segs) || done.TotalSegments != len(segs) {
		t.Errorf("run says %d/%d segments repaired, it has %d", done.SegmentsRepaired, done.TotalSegments, len(segs))
	}
	body := scrape(t)
	labels := map[string]string{"cluster": clusterName, "keyspace": ksFull, "repairid": r.RepairUnitID}
	doneV, okDone, err := GaugeValue(body, "io_cassandrareaper_service_RepairRunner_segmentsDone", labels)
	if err != nil {
		t.Fatal(err)
	}
	totalV, okTotal, err := GaugeValue(body, "io_cassandrareaper_service_RepairRunner_segmentsTotal", labels)
	if err != nil {
		t.Fatal(err)
	}
	if !okDone || !okTotal {
		t.Fatalf("no segmentsDone/segmentsTotal sample with labels %v", labels)
	}
	if doneV != totalV || int(totalV) != len(segs) {
		t.Errorf("segmentsDone = %v, segmentsTotal = %v, segments %d", doneV, totalV, len(segs))
	}
}

// Test03_incremental: an incremental (not subrange) repair has one segment per node and reaches
// DONE.
func Test03_incremental(t *testing.T) {
	scenario(t)
	r := createRun(t, ksIncr, map[string]string{"incrementalRepair": "true", "intensity": "1.0"})
	if !r.Incremental {
		t.Errorf("run %s is not incremental", r.ID)
	}
	setRunState(t, r.ID, "RUNNING")
	waitRun(t, r.ID, "DONE", 10*time.Minute)
	if segs := assertAllSegmentsDone(t, r.ID); len(segs) != len(nodes) {
		t.Errorf("incremental run has %d segments, want one per node (%d)", len(segs), len(nodes))
	}
}

// Test04_pause_resume: pausing mid-run stops new segments from starting for three scheduling
// intervals; resuming takes the run to DONE.
func Test04_pause_resume(t *testing.T) {
	scenario(t)
	r := createRun(t, ksPause, map[string]string{"segmentCountPerNode": "16", "intensity": "0.5"})
	setRunState(t, r.ID, "RUNNING")
	waitSegmentsDone(t, r.ID, 1, 5*time.Minute)
	setRunState(t, r.ID, "PAUSED")
	waitRun(t, r.ID, "PAUSED", time.Minute)
	atPause := getSegments(t, r.ID)
	notStarted := map[string]bool{}
	for _, s := range atPause {
		if s.State == "NOT_STARTED" {
			notStarted[s.ID] = true
		}
	}
	t.Logf("paused with %d DONE, %d RUNNING, %d STARTED, %d NOT_STARTED", countSegments(atPause, "DONE"),
		countSegments(atPause, "RUNNING"), countSegments(atPause, "STARTED"), len(notStarted))
	if len(notStarted) == 0 {
		t.Fatal("no segment left NOT_STARTED at pause time: nothing to check")
	}
	// Three scheduling intervals (REAPER_REPAIR_MANAGER_SCHEDULING_INTERVAL_SECONDS=10).
	for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(2 * time.Second) {
		if st := getRun(t, r.ID).State; st != "PAUSED" {
			t.Fatalf("run left PAUSED by itself: %s", st)
		}
		for _, s := range getSegments(t, r.ID) {
			if notStarted[s.ID] && s.State != "NOT_STARTED" {
				t.Fatalf("segment %s went %s while the run was PAUSED", s.ID, s.State)
			}
		}
	}
	setRunState(t, r.ID, "RUNNING")
	waitRun(t, r.ID, "DONE", 15*time.Minute)
	assertAllSegmentsDone(t, r.ID)
}

// Test05_restart: SIGKILL Reaper while a run is RUNNING; started again on the same storage, it
// resumes the run (RGO-30) and takes it to DONE. Only the log written after the restart is
// checked: Cassandra-side failures of the interrupted sessions are not Reaper's.
func Test05_restart(t *testing.T) {
	resetLogStart := scenario(t)
	r := createRun(t, ksRestart, map[string]string{"segmentCountPerNode": "16", "intensity": "0.5"})
	setRunState(t, r.ID, "RUNNING")
	waitSegmentsDone(t, r.ID, 1, 5*time.Minute)
	if st := getRun(t, r.ID).State; st != "RUNNING" {
		t.Fatalf("run is %s before the kill, want RUNNING", st)
	}
	before := countSegments(getSegments(t, r.ID), "DONE")
	if _, err := compose("kill", "-s", "KILL", "reaper"); err != nil {
		t.Fatal(err)
	}
	resetLogStart()
	if _, err := compose("start", "reaper"); err != nil {
		t.Fatal(err)
	}
	if err := startReaper(); err != nil { // the host port may change: read it again
		t.Fatal(err)
	}
	t.Logf("restarted with %d of %d segments DONE", before, r.TotalSegments)
	waitRun(t, r.ID, "DONE", 15*time.Minute)
	assertAllSegmentsDone(t, r.ID)
}
