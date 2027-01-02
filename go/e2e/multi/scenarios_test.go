//go:build e2e

package multi

import (
	"context"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/e2e"
)

// One test per datacenterAvailability. Each runs the scenarios of Java's ReaperCassandraIT,
// ReaperCassandraEachIT and ReaperCassandraSidecarIT (suite), then what is particular to the mode.

// published is an instance that publishes the ports itself, or with network joins that service.
func published(service, network string) *instance {
	return &instance{service: service, network: network, app: "8080", admin: "8081"}
}

func sidecar(service, node string) *instance {
	return &instance{service: service, network: node, app: "8090", admin: "8091"}
}

func TestALL(t *testing.T) {
	m := mode{name: "ALL", instances: []*instance{published("all-1", "all-1"), published("all-2", "all-2")}}
	startMode(t, m)
	m.suite(t)
	t.Run("instances come and go", m.flapping)
	t.Run("take over from a killed instance", m.takeOver)
}

func TestLOCAL(t *testing.T) {
	m := mode{name: "LOCAL", instances: []*instance{published("local-1", "local-net-1"), published("local-2", "local-net-2")}, expected: unreachable[:1]}
	startMode(t, m)
	m.suite(t)
}

func TestEACH(t *testing.T) {
	m := mode{name: "EACH", instances: []*instance{published("each-1", "each-net-1"), published("each-2", "each-net-2")}, expected: unreachable}
	startMode(t, m)
	m.suite(t)
	t.Run("keyspace of one DC", func(t *testing.T) {
		r := m.createRun(t, ksDC2, nil)
		m.setRunState(t, r.ID, "RUNNING")
		for _, s := range m.waitDone(t, r.ID, 10*time.Minute) {
			if s.Coordinator != nodeIP["cassandra-3"] && s.Coordinator != nodeIP["cassandra-4"] {
				t.Errorf("segment %s repaired through %s, which is not in dc2", s.ID, s.Coordinator)
			}
		}
		m.deleteRuns(t)
	})
}

func TestSIDECAR(t *testing.T) {
	m := mode{name: "SIDECAR", instances: []*instance{
		sidecar("sidecar-1", "cassandra-1"), sidecar("sidecar-2", "cassandra-2"),
		sidecar("sidecar-3", "cassandra-3"), sidecar("sidecar-4", "cassandra-4"),
	}}
	startMode(t, m)
	t.Run("the cluster registers itself", func(t *testing.T) { m.waitCluster(t, true) })
	m.suite(t)
	t.Run("each node repairs itself once", m.ownNodes)
}

func (m *mode) suite(t *testing.T) {
	for _, s := range []struct {
		name string
		fn   func(t *testing.T)
	}{
		{"register the cluster", m.register},
		{"schedules", m.schedules},
		{"schedule states", m.scheduleStates},
		{"list of runs", m.listRuns},
		{"full repair", m.full},
		{"incremental repair", m.incremental},
		{"two runs at once", m.twoRuns},
		{"scheduled run", m.scheduledRun},
		{"percent repaired", m.percentRepaired},
	} {
		if !t.Run(s.name, s.fn) {
			t.FailNow() // the next scenarios need a clean Reaper
		}
	}
}

// waitCluster waits until every instance has the cluster, or no longer has it.
func (m *mode) waitCluster(t *testing.T, want bool) {
	t.Helper()
	m.everywhere(t, "the cluster's registration", time.Minute, func(i *instance) bool {
		var names []string
		i.call(t, http.MethodGet, "/cluster", nil, &names)
		return slices.Contains(names, clusterName) == want
	})
}

func (m *mode) registerCluster(t *testing.T) {
	t.Helper()
	// As in Java, through the first instance: in EACH the second does not reach the seed.
	first := slices.MinFunc(m.instances, func(a, b *instance) int { return strings.Compare(a.service, b.service) })
	first.call(t, http.MethodPost, "/cluster", map[string][]string{"seedHost": {nodes[0]}}, nil)
	m.waitCluster(t, true)
}

// Java: "Force deleting a cluster", with a schedule that forbids the plain deletion.
func (m *mode) register(t *testing.T) {
	m.registerCluster(t)
	m.addSchedule(t, ksSchedule, nil, http.StatusCreated)
	m.waitSchedules(t, 1)
	m.any().do(t, http.MethodDelete, "/cluster/"+clusterName, nil, http.StatusConflict)
	m.waitCluster(t, true)
	m.any().do(t, http.MethodDelete, "/cluster/"+clusterName, url.Values{"force": {"true"}}, http.StatusAccepted)
	m.waitCluster(t, false)
	m.registerCluster(t)
	m.waitSchedules(t, 0)
}

// Java: "Registering multiple scheduled repairs", "Adding a scheduled full repair and a scheduled
// incremental repair for the same keyspace", without and with the force option.
func (m *mode) schedules(t *testing.T) {
	incremental := map[string]string{"incrementalRepair": "true"}
	m.addSchedule(t, ksSchedule, nil, http.StatusCreated)
	m.addSchedule(t, ksSpread, nil, http.StatusCreated)
	m.addSchedule(t, ksEverywhere, incremental, http.StatusCreated)
	m.waitSchedules(t, 3)
	m.addSchedule(t, ksSchedule, nil, http.StatusNoContent)
	// SEQUENTIAL as in Java's step: with the same owner, days and parallelism the answer is 204.
	full := map[string]string{"repairParallelism": "SEQUENTIAL"}
	m.addSchedule(t, ksEverywhere, full, http.StatusConflict)
	m.waitSchedules(t, 3)
	m.addSchedule(t, ksEverywhere, map[string]string{"repairParallelism": "SEQUENTIAL", "force": "true"}, http.StatusCreated)
	m.waitSchedules(t, 4)
	m.any().do(t, http.MethodDelete, "/cluster/"+clusterName, nil, http.StatusConflict)
	m.deleteSchedules(t)
}

// Java: "Exhaustive testing on schedules". What one instance sets, the others read.
func (m *mode) scheduleStates(t *testing.T) {
	m.addSchedule(t, ksSchedule, nil, http.StatusCreated)
	s := m.waitSchedules(t, 1)[0]
	path := "/repair_schedule/" + s.ID
	for _, q := range []url.Values{{"clusterName": {clusterName}, "keyspace": {ksSchedule}}, {"keyspace": {ksSchedule}}, {"clusterName": {clusterName}}, nil} {
		var found []schedule
		m.any().call(t, http.MethodGet, "/repair_schedule", q, &found)
		if len(found) != 1 {
			t.Errorf("schedules of %v: %+v", q, found)
		}
	}
	remove := func(query url.Values, statuses ...int) { m.any().do(t, http.MethodDelete, path, query, statuses...) }
	remove(url.Values{"owner": {owner}}, http.StatusConflict) // ACTIVE
	for _, state := range []string{"PAUSED", "ACTIVE", "PAUSED"} {
		m.any().call(t, http.MethodPut, path, url.Values{"state": {state}}, nil)
		m.everywhere(t, "the schedule "+state, time.Minute, func(i *instance) bool { return i.schedules(t)[0].State == state })
	}
	for _, state := range []string{"UNKNOWN", "DELETED"} {
		m.any().do(t, http.MethodPut, path, url.Values{"state": {state}}, http.StatusBadRequest)
	}
	const unknown = "/repair_schedule/11111111-1111-1111-1111-111111111111"
	m.any().do(t, http.MethodPut, unknown, url.Values{"state": {"ACTIVE"}}, http.StatusNotFound)
	m.any().do(t, http.MethodPost, "/repair_schedule/start/11111111-1111-1111-1111-111111111111", nil, http.StatusNotFound)
	remove(nil, http.StatusBadRequest)
	remove(url.Values{"owner": {"fake"}}, http.StatusForbidden, http.StatusBadRequest, http.StatusConflict)
	m.deleteSchedules(t)
}

// Java: "Verify that ongoing repairs are prioritized over finished ones when listing the runs", on
// the one real cluster.
func (m *mode) listRuns(t *testing.T) {
	for n := range 12 {
		r := m.createRun(t, ksSpread, nil)
		m.setRunState(t, r.ID, "RUNNING")
		if n == 0 {
			m.setRunState(t, r.ID, "PAUSED")
		} else {
			m.setRunState(t, r.ID, "ABORTED")
		}
	}
	m.everywhere(t, "the PAUSED run first of 10", time.Minute, func(i *instance) bool {
		var runs []run
		i.call(t, http.MethodGet, "/repair_run", url.Values{"cluster_name": {clusterName}, "limit": {"10"}}, &runs)
		states := map[string]int{}
		for _, r := range runs {
			states[r.State]++
		}
		return len(runs) == 10 && states["PAUSED"] == 1 && states["ABORTED"] == 9
	})
	m.deleteRuns(t)
}

// Java: "Create a cluster and a repair run and delete them", to the end. The segments have
// different replicas, so the instances work at once; in every mode but LOCAL, through both DCs.
func (m *mode) full(t *testing.T) {
	r := m.createRun(t, ksSpread, map[string]string{"blacklistedTables": "t2"})
	for _, i := range m.instances {
		var seen run
		i.call(t, http.MethodGet, "/repair_run/"+r.ID, nil, &seen)
		if !slices.Equal(seen.BlacklistedTables, []string{"t2"}) || !slices.Equal(seen.ColumnFamilies, []string{"t1"}) {
			t.Errorf("%s: tables %v without %v", i.service, seen.ColumnFamilies, seen.BlacklistedTables)
		}
	}
	m.any().do(t, http.MethodDelete, "/cluster/"+clusterName, nil, http.StatusConflict)
	m.setRunState(t, r.ID, "RUNNING")
	holders := map[string]bool{}
	i := m.any()
	if err := e2e.Poll(context.Background(), "the run to end", 200*time.Millisecond, 10*time.Minute, func() (bool, error) {
		if host, _ := lockHolder(t, r.ID); host != "" {
			holders[host] = true
		}
		var seen run
		i.call(t, http.MethodGet, "/repair_run/"+r.ID, nil, &seen)
		return seen.State == "DONE", nil
	}); err != nil {
		t.Fatal(err)
	}
	coordinators := map[string]int{}
	for _, s := range m.waitDone(t, r.ID, time.Minute) {
		coordinators[s.Coordinator]++
	}
	t.Logf("segments by coordinator: %v; instances seen with a lock: %v", coordinators, holders)
	switch m.name {
	case "ALL":
	case "LOCAL":
		if coordinators[nodeIP["cassandra-3"]]+coordinators[nodeIP["cassandra-4"]] > 0 {
			t.Error("repaired through dc2")
		}
	case "EACH":
		if coordinators[nodeIP["cassandra-1"]]+coordinators[nodeIP["cassandra-2"]] == 0 || coordinators[nodeIP["cassandra-3"]]+coordinators[nodeIP["cassandra-4"]] == 0 {
			t.Error("one DC's instance took no part")
		}
	case "SIDECAR":
		if len(coordinators) < 2 {
			t.Error("one instance did it all")
		}
	}
	m.deleteRuns(t)
}

// incrementalOpts asks for an incremental repair that the mode can finish. A segment is all of one
// node, and no instance of LOCAL could repair those of dc2 (as in Java, whose incremental scenarios
// need all nodes reachable), so LOCAL repairs by subrange.
func (m *mode) incrementalOpts() map[string]string {
	if m.name == "LOCAL" {
		return map[string]string{"subrangeIncrementalRepair": "true", "segmentCountPerNode": "1"}
	}
	return map[string]string{"incrementalRepair": "true"}
}

// Java: "Create a cluster and an incremental repair run and delete them", to the end.
func (m *mode) incremental(t *testing.T) {
	r := m.createRun(t, ksEverywhere, m.incrementalOpts())
	m.setRunState(t, r.ID, "RUNNING")
	if segs := m.waitDone(t, r.ID, 10*time.Minute); len(segs) != len(nodes) && m.name != "LOCAL" {
		t.Errorf("%d segments, want one per node", len(segs))
	}
	m.deleteRuns(t)
}

// Java: "Create a cluster and one incremental repair run and one full repair run", which pauses and
// resumes the last and purges.
func (m *mode) twoRuns(t *testing.T) {
	incremental := m.createRun(t, ksEverywhere, m.incrementalOpts())
	m.setRunState(t, incremental.ID, "RUNNING")
	full := m.createRun(t, ksSpread, nil)
	m.setRunState(t, full.ID, "RUNNING")
	m.waitSegmentsDone(t, full.ID, 1)
	m.setRunState(t, full.ID, "PAUSED")
	m.any().waitRun(t, full.ID, "PAUSED", time.Minute)
	m.setRunState(t, full.ID, "RUNNING")
	m.any().do(t, http.MethodPost, "/repair_run/purge", nil, http.StatusOK)
	m.waitDone(t, incremental.ID, 10*time.Minute)
	m.waitDone(t, full.ID, 10*time.Minute)
	m.deleteRuns(t)
}

// Java: "Create a cluster and a scheduled repair run with repair run history and delete them". Every
// instance has the due schedule, and one starts it.
func (m *mode) scheduledRun(t *testing.T) {
	m.addSchedule(t, ksSchedule, map[string]string{
		"scheduleTriggerTime": time.Now().UTC().Add(-time.Minute).Format("2006-01-02T15:04:05"), "segmentCountPerNode": "4",
	}, http.StatusCreated)
	s := m.waitSchedules(t, 1)[0]
	ofSchedule := func() []run {
		var runs, out []run
		m.any().call(t, http.MethodGet, "/repair_run", url.Values{"cluster_name": {clusterName}, "keyspace_name": {ksSchedule}}, &runs)
		for _, r := range runs {
			if strings.Contains(r.Cause, s.ID) {
				out = append(out, r)
			}
		}
		return out
	}
	if err := e2e.Poll(context.Background(), "the scheduled run", time.Second, 3*time.Minute, func() (bool, error) { return len(ofSchedule()) > 0, nil }); err != nil {
		t.Fatal(err)
	}
	r := ofSchedule()[0]
	m.waitSegmentsDone(t, r.ID, 1)
	m.setRunState(t, r.ID, "PAUSED")
	// A DONE segment that is aborted is to be repaired again.
	segs := m.any().segments(t, r.ID)
	done := segs[slices.IndexFunc(segs, func(s segment) bool { return s.State == "DONE" })]
	m.resetSegment(t, r.ID, done)
	time.Sleep(70 * time.Second) // a period of the scheduling manager, 60 s, in which no other instance starts it
	if runs := ofSchedule(); len(runs) != 1 {
		t.Errorf("the schedule started %d runs, want 1: %+v", len(runs), runs)
	}
	m.setRunState(t, r.ID, "RUNNING")
	m.waitDone(t, r.ID, 10*time.Minute)
	m.any().do(t, http.MethodDelete, "/cluster/"+clusterName, nil, http.StatusConflict)
	m.deleteRuns(t)
	m.deleteSchedules(t)
}

// resetSegment aborts a DONE segment through an instance that can: it needs the segment's locks
// and its coordinator, which not every instance reaches.
func (m *mode) resetSegment(t *testing.T, runID string, s segment) {
	t.Helper()
	path := "/repair_run/" + runID + "/segments/abort/" + s.ID
	err := e2e.Poll(context.Background(), "segment "+s.ID+" NOT_STARTED", time.Second, 2*time.Minute, func() (bool, error) {
		i := m.any()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		status, body, err := i.client.Do(ctx, http.MethodPost, path, nil)
		if err != nil {
			return false, err
		}
		segs := i.segments(t, runID)
		state := segs[slices.IndexFunc(segs, func(x segment) bool { return x.ID == s.ID })].State
		t.Logf("%s aborts the segment: %d %s, %s", i.service, status, body, state)
		return state == "NOT_STARTED", nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Java: "Add a scheduled incremental repair and collect percent repaired metrics". The image checks
// them every 30 minutes, first when it starts: hence the restart.
func (m *mode) percentRepaired(t *testing.T) {
	m.addSchedule(t, ksEverywhere, map[string]string{"incrementalRepair": "true"}, http.StatusCreated)
	s := m.waitSchedules(t, 1)[0]
	for _, i := range m.instances {
		i.restart(t)
	}
	m.everywhere(t, "percent repaired of every node", 5*time.Minute, func(i *instance) bool {
		body := string(i.do(t, http.MethodGet, "/repair_schedule/"+clusterName+"/"+s.ID+"/percent_repaired", nil, http.StatusOK))
		for _, n := range nodes {
			local := n == nodes[0] || n == nodes[1]
			if !strings.Contains(body, nodeIP[n]) && (m.name != "LOCAL" || local) {
				return false
			}
		}
		return strings.Contains(body, s.ID)
	})
	m.deleteSchedules(t)
}

// flapping: a third instance starts, takes part and stops in the middle of a run (Java's "flapping"
// CI job adds and removes instances as its scenarios run).
func (m *mode) flapping(t *testing.T) {
	third := published("all-3", "all-3")
	t.Cleanup(func() {
		checkLog(t, third.service, m.expected)
		_, _ = compose("rm", "-sfv", third.service)
	})
	r := m.createRun(t, ksSpread, map[string]string{"segmentCountPerNode": "16"})
	m.setRunState(t, r.ID, "RUNNING")
	for range 2 {
		if _, err := compose("up", "-d", third.service); err != nil {
			t.Fatal(err)
		}
		third.await(t)
		time.Sleep(15 * time.Second)
		if _, err := compose("stop", third.service); err != nil {
			t.Fatal(err)
		}
	}
	m.waitDone(t, r.ID, 15*time.Minute)
	m.deleteRuns(t)
}

// takeOver kills the instance that is repairing a segment: the other takes the segment over once
// the dead one's locks have expired, and finishes the run.
func (m *mode) takeOver(t *testing.T) {
	throttle := func(mb string) {
		for _, n := range nodes {
			if _, err := nodetool(n, "setcompactionthroughput", mb); err != nil {
				t.Fatal(err)
			}
		}
	}
	throttle("1") // validation goes at this rate too, so a segment lasts seconds
	defer throttle("64")
	r := m.createRun(t, ksBig, map[string]string{"segmentCountPerNode": "1"})
	m.setRunState(t, r.ID, "RUNNING")
	m.waitSegmentsDone(t, r.ID, 1)

	services := map[string]*instance{}
	for _, i := range m.instances {
		ip, err := containerIP(i.service)
		if err != nil {
			t.Fatal(err)
		}
		services[ip] = i
	}
	var victim *instance
	var interrupted segment
	err := e2e.Poll(context.Background(), "an instance in the middle of a segment", 100*time.Millisecond, 5*time.Minute, func() (bool, error) {
		host, id := lockHolder(t, r.ID)
		if host == "" {
			return false, nil
		}
		if victim = services[host]; victim == nil {
			t.Fatalf("the locks belong to %s, not one of %v", host, services)
		}
		for _, s := range m.any().segments(t, r.ID) {
			if s.ID == id && (s.State == "STARTED" || s.State == "RUNNING") {
				interrupted = s
				return true, nil
			}
		}
		return false, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	victim.kill(t)
	killed := time.Now()
	survivor := m.instances[slices.IndexFunc(m.instances, func(i *instance) bool { return i != victim })]
	state := func() segment {
		segs := survivor.segments(t, r.ID)
		return segs[slices.IndexFunc(segs, func(s segment) bool { return s.ID == interrupted.ID })]
	}
	if s := state(); s.State != "STARTED" && s.State != "RUNNING" {
		t.Fatalf("the segment was %s when its instance %s died: it ended before the kill", s.State, victim.service)
	}
	t.Logf("killed %s in the middle of segment %s", victim.service, interrupted.ID)
	survivor.waitRun(t, r.ID, "DONE", 15*time.Minute)
	s := state()
	t.Logf("%s finished the run %s after the kill; the segment failed %d time(s)", survivor.service, time.Since(killed).Round(time.Second), s.FailCount)
	if s.State != "DONE" || s.StartTime <= interrupted.StartTime || s.FailCount == 0 {
		t.Errorf("the interrupted segment was not repaired again: %+v, then %+v", interrupted, s)
	}
	(&mode{name: m.name, instances: []*instance{survivor}}).waitDone(t, r.ID, time.Minute)

	if _, err := compose("start", victim.service); err != nil {
		t.Fatal(err)
	}
	victim.await(t)
	m.deleteRuns(t)
}

// ownNodes: with incremental repair a segment is all of one node. Every node replicates all of
// ksEverywhere, but each instance repairs its own node, once. A segment whose instance is down
// waits for it. Deviation: in Java an instance may repair its own node for another node's segment.
func (m *mode) ownNodes(t *testing.T) {
	slices.SortFunc(m.instances, func(a, b *instance) int { return strings.Compare(a.service, b.service) })
	hostIP := map[string]string{} // by host id
	iter := session.Query("SELECT host_id, broadcast_address FROM system.local").Iter()
	var id, address string
	for iter.Scan(&id, &address) {
		hostIP[id] = address
	}
	if err := iter.Close(); err != nil {
		t.Fatal(err)
	}
	iter = session.Query("SELECT host_id, peer FROM system.peers").Iter()
	for iter.Scan(&id, &address) {
		hostIP[id] = address
	}
	if err := iter.Close(); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	r := m.createRun(t, ksEverywhere, map[string]string{"incrementalRepair": "true"})
	slices.SortFunc(m.instances, func(a, b *instance) int { return strings.Compare(a.service, b.service) })
	down := m.instances[3]
	up := &mode{name: m.name, instances: slices.Clone(m.instances[:3])}
	if _, err := compose("stop", down.service); err != nil {
		t.Fatal(err)
	}
	up.setRunState(t, r.ID, "RUNNING")
	up.waitSegmentsDone(t, r.ID, 3)
	time.Sleep(20 * time.Second) // some scheduling intervals
	for _, s := range up.any().segments(t, r.ID) {
		if want := map[bool]string{true: "NOT_STARTED", false: "DONE"}[hostIP[s.HostID] == nodeIP["cassandra-4"]]; s.State != want {
			t.Errorf("without %s, the segment of %s is %s, want %s", down.service, hostIP[s.HostID], s.State, want)
		}
	}
	if _, err := compose("start", down.service); err != nil {
		t.Fatal(err)
	}
	down.await(t)
	for _, s := range m.waitDone(t, r.ID, 10*time.Minute) {
		if hostIP[s.HostID] == "" || s.Coordinator != hostIP[s.HostID] {
			t.Errorf("the segment of %s (host id %s) was repaired by %s", hostIP[s.HostID], s.HostID, s.Coordinator)
		}
	}
	// Cassandra's own record agrees.
	repairs := incrementalRepairs(t, ksEverywhere, start)
	for _, n := range nodes {
		if repairs[nodeIP[n]] != 1 {
			t.Errorf("%s coordinated %d repairs, want 1: %v", n, repairs[nodeIP[n]], repairs)
		}
	}
	m.deleteRuns(t)
}
