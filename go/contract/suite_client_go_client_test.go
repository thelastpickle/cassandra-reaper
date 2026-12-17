//go:build contract

package contract

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	reaper "github.com/k8ssandra/reaper-client-go/reaper"
)

// TestClientGo runs every method of reaper-client-go's own Client (the operator's client) against
// Java, then Go, so a JSON answer the client cannot parse fails here. A failure on Java means the
// test is wrong; a failure on Go only is a finding. It runs after TestClientGoCalls (file order)
// and leaves no cluster, run or schedule behind.
func TestClientGo(t *testing.T) {
	ensureSchema(t)
	t.Cleanup(func() {
		if t.Failed() {
			cleanupClientGo(t)
		}
	})
	for _, s := range []Server{runner.Java, runner.Go} {
		t.Run(s.Name, func(t *testing.T) { clientLifecycle(t, s) })
	}
}

// clientLifecycle calls each Client method in the order of TestClientGoCalls.
func clientLifecycle(t *testing.T, s Server) {
	ctx := context.Background()
	base, err := url.Parse(s.BaseURL)
	if err != nil {
		t.Fatal(err)
	}
	c := reaper.NewClient(base)
	must := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	mustFail := func(what string, err error) {
		t.Helper()
		if err == nil {
			t.Errorf("%s: no error, want one", what)
		} else {
			t.Logf("%s: %v (expected)", what, err)
		}
	}

	up, err := c.IsReaperUp(ctx)
	must("IsReaperUp", err)
	if !up {
		t.Fatal("IsReaperUp = false")
	}
	mustFail("Login with a wrong password", reaper.NewClient(base).Login(ctx, s.User, "wrong"))
	// A JSESSIONID cookie would make Login call GET /jwt, which neither server has.
	must("Login", c.Login(ctx, s.User, s.Password))

	// The operator: GetClusterNames, then AddCluster (on every reconcile).
	names, err := c.GetClusterNames(ctx)
	must("GetClusterNames", err)
	if slices.Contains(names, clusterName) {
		t.Fatalf("GetClusterNames = %v before AddCluster", names)
	}
	must("AddCluster", c.AddCluster(ctx, clusterName, seedHost))
	must("AddCluster again", c.AddCluster(ctx, clusterName, seedHost))
	mustFail("AddCluster with another cluster's seed", c.AddCluster(ctx, "othername", seedHost))
	names, err = c.GetClusterNames(ctx)
	must("GetClusterNames", err)
	if !slices.Contains(names, clusterName) {
		t.Fatalf("GetClusterNames = %v, want %s", names, clusterName)
	}

	cl, err := c.GetCluster(ctx, clusterName)
	must("GetCluster", err)
	checkCluster(t, cl)
	all, err := c.GetClustersSync(ctx)
	must("GetClustersSync", err)
	if len(all) != 1 || all[0].Name != clusterName {
		t.Errorf("GetClustersSync = %+v", all)
	}
	for r := range c.GetClusters(ctx) {
		if r.Error != nil || r.Cluster == nil || r.Cluster.Name != clusterName {
			t.Errorf("GetClusters result = %+v", r)
		}
	}
	_, err = c.GetCluster(ctx, "nosuchcluster")
	mustFail("GetCluster of an unknown cluster", err)

	// Schedules: created by hand (the client has no call for it).
	schedules, err := c.RepairSchedules(ctx)
	must("RepairSchedules", err)
	if len(schedules) != 0 {
		t.Fatalf("RepairSchedules = %+v, want none", schedules)
	}
	rawOK(t, s, http.MethodPost, "/repair_schedule", url.Values{
		"clusterName": {clusterName}, "keyspace": {scheduleKeyspace}, "owner": {runOwner},
		"scheduleDaysBetween": {"7"}, "intensity": {"0.5"}, "segmentCountPerNode": {"4"},
		"repairParallelism": {"PARALLEL"},
	})
	schedules, err = c.RepairSchedules(ctx)
	must("RepairSchedules", err)
	checkSchedules(t, schedules)
	forCluster, err := c.RepairSchedulesForCluster(ctx, clusterName)
	must("RepairSchedulesForCluster", err)
	checkSchedules(t, forCluster)
	none, err := c.RepairSchedulesForCluster(ctx, "nosuchcluster")
	must("RepairSchedulesForCluster of an unknown cluster", err)
	if len(none) != 0 {
		t.Errorf("RepairSchedulesForCluster(nosuchcluster) = %+v", none)
	}

	// A run, as in TestClientGoCalls (createRunQuery).
	opts := &reaper.RepairRunCreateOptions{
		Tables: []string{"t1", "t2"}, Cause: "contract", SegmentCountPerNode: 64,
		RepairParallelism: reaper.RepairParallelismParallel, Intensity: 0.1, RepairThreadCount: 1,
	}
	_, err = c.CreateRepairRun(ctx, clusterName, "nosuchkeyspace", runOwner, nil)
	mustFail("CreateRepairRun on an unknown keyspace", err)
	id, err := c.CreateRepairRun(ctx, clusterName, testKeyspace, runOwner, opts)
	must("CreateRepairRun", err)
	if id == uuid.Nil {
		t.Fatal("CreateRepairRun returned the nil UUID")
	}
	runs, err := c.RepairRuns(ctx, &reaper.RepairRunSearchOptions{Cluster: clusterName, Keyspace: testKeyspace,
		States: []reaper.RepairRunState{reaper.RepairRunStateNotStarted, reaper.RepairRunStateRunning}})
	must("RepairRuns", err)
	if runs[id] == nil || len(runs) != 1 {
		t.Errorf("RepairRuns = %v, want only %s", runs, id)
	}
	runs, err = c.RepairRuns(ctx, &reaper.RepairRunSearchOptions{States: []reaper.RepairRunState{reaper.RepairRunStateDone}})
	must("RepairRuns DONE", err)
	if len(runs) != 0 {
		t.Errorf("RepairRuns(DONE) = %v, want none", runs)
	}
	_, err = c.RepairRuns(ctx, &reaper.RepairRunSearchOptions{States: []reaper.RepairRunState{"BOGUS"}})
	mustFail("RepairRuns with an unknown state", err)
	run, err := c.RepairRun(ctx, id)
	must("RepairRun", err)
	checkRun(t, run, id, reaper.RepairRunStateNotStarted, 0.1)
	_, err = c.RepairRun(ctx, uuid.Nil)
	mustFail("RepairRun of an unknown run", err)

	mustFail("PauseRepairRun before start", c.PauseRepairRun(ctx, id))
	must("UpdateRepairRun", c.UpdateRepairRun(ctx, id, 0.5))
	run, err = c.RepairRun(ctx, id)
	must("RepairRun", err)
	checkRun(t, run, id, reaper.RepairRunStateNotStarted, 0.5)
	must("StartRepairRun", c.StartRepairRun(ctx, id))
	must("PauseRepairRun", c.PauseRepairRun(ctx, id))
	waitRunState(t, c, id, reaper.RepairRunStatePaused)
	must("PauseRepairRun when paused", c.PauseRepairRun(ctx, id))
	must("UpdateRepairRun when paused", c.UpdateRepairRun(ctx, id, 0.1))
	must("ResumeRepairRun", c.ResumeRepairRun(ctx, id))
	run = waitRunState(t, c, id, reaper.RepairRunStateRunning)
	checkRun(t, run, id, reaper.RepairRunStateRunning, 0.1)

	segments := waitStartedSegment(t, c, id)
	var segID uuid.UUID
	for sid := range segments {
		segID = sid
		break
	}
	must("AbortRepairRunSegment", c.AbortRepairRunSegment(ctx, id, segID))
	mustFail("AbortRepairRunSegment of an unknown segment", c.AbortRepairRunSegment(ctx, id, uuid.Nil))
	_, err = c.RepairRunSegments(ctx, uuid.Nil)
	mustFail("RepairRunSegments of an unknown run", err)

	mustFail("UpdateRepairRun when running", c.UpdateRepairRun(ctx, id, 0.5))
	mustFail("DeleteRepairRun when running", c.DeleteRepairRun(ctx, id, runOwner))
	mustFail("DeleteCluster with a schedule and a run", c.DeleteCluster(ctx, clusterName))

	must("AbortRepairRun", c.AbortRepairRun(ctx, id))
	waitRunState(t, c, id, reaper.RepairRunStateAborted)
	mustFail("DeleteRepairRun by another owner", c.DeleteRepairRun(ctx, id, "someone-else"))
	must("DeleteRepairRun", c.DeleteRepairRun(ctx, id, runOwner))
	mustFail("DeleteRepairRun again", c.DeleteRepairRun(ctx, id, runOwner))
	purged, err := c.PurgeRepairRuns(ctx)
	must("PurgeRepairRuns", err)
	if purged < 0 {
		t.Errorf("PurgeRepairRuns = %d", purged)
	}

	sch := schedules[0]
	rawOK(t, s, http.MethodPut, "/repair_schedule/"+sch.Id, url.Values{"state": {"PAUSED"}})
	rawOK(t, s, http.MethodDelete, "/repair_schedule/"+sch.Id, url.Values{"owner": {runOwner}})
	must("DeleteCluster", c.DeleteCluster(ctx, clusterName))
	must("DeleteCluster of an unknown cluster", c.DeleteCluster(ctx, "nosuchcluster"))
	names, err = c.GetClusterNames(ctx)
	must("GetClusterNames", err)
	if len(names) != 0 {
		t.Errorf("GetClusterNames after DeleteCluster = %v", names)
	}
}

// rawOK sends a request the client has no method for, with the harness's token.
func rawOK(t *testing.T, s Server, method, path string, query url.Values) {
	t.Helper()
	resp, err := runner.do(context.Background(), s, Request{Method: method, Path: path, Query: query})
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	if resp.status >= 400 {
		t.Fatalf("%s %s: status %d: %s", method, path, resp.status, resp.body)
	}
}

func checkCluster(t *testing.T, cl *reaper.Cluster) {
	t.Helper()
	if cl.Name != clusterName || len(cl.Seeds) == 0 || cl.JmxPasswordSet {
		t.Errorf("GetCluster = %+v", cl)
	}
	if len(cl.NodeState.GossipStates) == 0 {
		t.Fatalf("GetCluster: no gossip state in %+v", cl)
	}
	gs := cl.NodeState.GossipStates[0]
	var eps []reaper.EndpointState
	for _, dc := range gs.DataCenters {
		for _, rack := range dc.Racks {
			eps = append(eps, rack.Endpoints...)
		}
	}
	if gs.SourceNode == "" || len(gs.EndpointNames) == 0 || gs.TotalLoad <= 0 || len(eps) == 0 {
		t.Fatalf("GetCluster gossip state = %+v", gs)
	}
	for _, ep := range eps {
		if ep.Endpoint == "" || ep.Status == "" || ep.HostId == "" || ep.DataCenter == "" || ep.Rack == "" ||
			ep.ReleaseVersion == "" || ep.Tokens == "" || ep.Load <= 0 {
			t.Errorf("GetCluster endpoint = %+v", ep)
		}
	}
}

func checkSchedules(t *testing.T, schedules []reaper.RepairSchedule) {
	t.Helper()
	if len(schedules) != 1 {
		t.Fatalf("schedules = %+v, want one", schedules)
	}
	s := schedules[0]
	if s.Id == "" || s.Owner != runOwner || s.State != "ACTIVE" || s.ClusterName != clusterName ||
		s.KeyspaceName != scheduleKeyspace || s.Intensity != 0.5 || s.RepairParallelism != "PARALLEL" ||
		s.DaysBetween != 7 || s.RepairUnitId == "" || s.RepairThreadCount < 1 ||
		s.Created.IsZero() || !s.Paused.IsZero() || s.NextActivation.IsZero() {
		t.Errorf("schedule = %+v", s)
	}
}

func checkRun(t *testing.T, run *reaper.RepairRun, id uuid.UUID, state reaper.RepairRunState, intensity float64) {
	t.Helper()
	ok := run.Id == id && run.Cluster == clusterName && run.Keyspace == testKeyspace && run.Owner == runOwner &&
		run.State == state && run.Cause == "contract" && run.RepairParallelism == reaper.RepairParallelismParallel &&
		run.RepairThreadCount == 1 && run.TotalSegments > 0 && run.RepairUnitId != uuid.Nil &&
		slices.Equal(sorted(run.Tables), []string{"t1", "t2"}) && fmt.Sprintf("%.3f", run.Intensity) == fmt.Sprintf("%.3f", intensity)
	if !ok {
		t.Errorf("RepairRun = %+v, want id %s, state %s, intensity %v", run, id, state, intensity)
	}
}

func sorted(s []string) []string {
	c := slices.Clone(s)
	slices.Sort(c)
	return c
}

func waitRunState(t *testing.T, c reaper.Client, id uuid.UUID, state reaper.RepairRunState) *reaper.RepairRun {
	t.Helper()
	deadline := time.Now().Add(waitState)
	for {
		run, err := c.RepairRun(context.Background(), id)
		if err != nil {
			t.Fatalf("RepairRun: %v", err)
		}
		if run.State == state {
			return run
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s is %s, not %s after %s", id, run.State, state, waitState)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// waitStartedSegment waits for a segment with a start time (epoch millis in the JSON) and
// checks every segment parsed.
func waitStartedSegment(t *testing.T, c reaper.Client, id uuid.UUID) map[uuid.UUID]*reaper.RepairSegment {
	t.Helper()
	deadline := time.Now().Add(waitState)
	for {
		segs, err := c.RepairRunSegments(context.Background(), id)
		if err != nil {
			t.Fatalf("RepairRunSegments: %v", err)
		}
		if len(segs) == 0 {
			t.Fatal("RepairRunSegments: none")
		}
		started := false
		for sid, seg := range segs {
			if seg.Id != sid || seg.RunId != id || seg.RepairUnitId == uuid.Nil || seg.State == "" ||
				seg.TokenRange == nil || seg.TokenRange.BaseRange == nil || seg.TokenRange.BaseRange.Start == nil ||
				seg.TokenRange.BaseRange.End == nil || len(seg.TokenRange.TokenRanges) == 0 || len(seg.Replicas) == 0 {
				t.Fatalf("segment = %+v (token range %+v)", seg, seg.TokenRange)
			}
			if seg.StartTime != nil {
				started = true
				if seg.StartTime.Before(time.Now().Add(-time.Hour)) || seg.StartTime.After(time.Now().Add(time.Minute)) {
					t.Errorf("segment %s start time %s is not now", sid, seg.StartTime)
				}
			}
		}
		if started {
			return segs
		}
		if time.Now().After(deadline) {
			t.Fatalf("no segment of run %s started after %s", id, waitState)
		}
		time.Sleep(500 * time.Millisecond)
	}
}
