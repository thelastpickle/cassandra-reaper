//go:build e2e

package multi

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/e2e"
)

type run struct {
	ID                string   `json:"id"`
	State             string   `json:"state"`
	Cause             string   `json:"cause"`
	TotalSegments     int      `json:"total_segments"`
	SegmentsRepaired  int      `json:"segments_repaired"`
	LastEvent         string   `json:"last_event"`
	ColumnFamilies    []string `json:"column_families"`
	BlacklistedTables []string `json:"blacklisted_tables"`
}

type segment struct {
	ID          string            `json:"id"`
	State       string            `json:"state"`
	FailCount   int               `json:"failCount"`
	Coordinator string            `json:"coordinatorHost"`
	StartTime   int64             `json:"startTime"` // ms
	EndTime     int64             `json:"endTime"`
	Replicas    map[string]string `json:"replicas"`
	HostID      string            `json:"hostID"`
}

type schedule struct {
	ID       string `json:"id"`
	Keyspace string `json:"keyspace_name"`
	State    string `json:"state"`
}

// do sends a request to the instance and fails the test unless it answers one of statuses.
func (i *instance) do(t *testing.T, method, path string, query url.Values, statuses ...int) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	status, body, err := i.client.Do(ctx, method, path, query)
	if err != nil {
		t.Fatalf("%s: %s %s: %v", i.service, method, path, err)
	}
	if !slices.Contains(statuses, status) {
		t.Fatalf("%s: %s %s %v: %d %s, want %v", i.service, method, path, query, status, body, statuses)
	}
	return body
}

// call sends a request to the instance that must succeed, and decodes the answer into out.
func (i *instance) call(t *testing.T, method, path string, query url.Values, out any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := i.client.Call(ctx, method, path, query, out); err != nil {
		t.Fatalf("%s: %v", i.service, err)
	}
}

// any returns the instances in turn, so that a scenario's requests go to all of them.
func (m *mode) any() *instance {
	i := m.instances[0]
	m.instances = append(m.instances[1:], i)
	return i
}

// everywhere waits until cond holds on every instance: what one stores, the others may read from a
// cache for some seconds.
func (m *mode) everywhere(t *testing.T, what string, limit time.Duration, cond func(i *instance) bool) {
	t.Helper()
	for _, i := range m.instances {
		if err := e2e.Poll(context.Background(), what+" on "+i.service, time.Second, limit, func() (bool, error) { return cond(i), nil }); err != nil {
			t.Fatal(err)
		}
	}
}

func (m *mode) createRun(t *testing.T, keyspace string, opts map[string]string) run {
	t.Helper()
	q := url.Values{
		"clusterName": {clusterName}, "keyspace": {keyspace}, "owner": {owner}, "cause": {"e2e"},
		"repairParallelism": {"PARALLEL"}, "intensity": {"1.0"}, "segmentCountPerNode": {"4"},
	}
	for k, v := range opts {
		q.Set(k, v)
	}
	var r run
	m.any().call(t, http.MethodPost, "/repair_run", q, &r)
	t.Logf("run %s on %s %v: %d segments", r.ID, keyspace, opts, r.TotalSegments)
	return r
}

func (m *mode) setRunState(t *testing.T, id, state string) {
	t.Helper()
	m.any().call(t, http.MethodPut, "/repair_run/"+id+"/state/"+state, nil, nil)
}

func (i *instance) segments(t *testing.T, id string) []segment {
	t.Helper()
	var s []segment
	i.call(t, http.MethodGet, "/repair_run/"+id+"/segments", nil, &s)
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

// waitRun waits until the run is in state for the instance; a run that ends otherwise fails at once.
func (i *instance) waitRun(t *testing.T, id, state string, limit time.Duration) run {
	t.Helper()
	var r run
	err := e2e.Poll(context.Background(), fmt.Sprintf("run %s to be %s", id, state), time.Second, limit, func() (bool, error) {
		r = run{}
		i.call(t, http.MethodGet, "/repair_run/"+id, nil, &r)
		if r.State != state && slices.Contains([]string{"DONE", "ERROR", "ABORTED", "DELETED"}, r.State) {
			return false, fmt.Errorf("run ended %s (last event %q)", r.State, r.LastEvent)
		}
		return r.State == state, nil
	})
	if err != nil {
		t.Fatalf("%s: %v; last seen %s, %d/%d segments, last event %q", i.service, err, r.State, r.SegmentsRepaired, r.TotalSegments, r.LastEvent)
	}
	return r
}

// waitDone waits until the run is DONE for every instance, checks its segments (all DONE, no replica
// in two at once) and returns them.
func (m *mode) waitDone(t *testing.T, id string, limit time.Duration) []segment {
	t.Helper()
	for _, i := range m.instances {
		i.waitRun(t, id, "DONE", limit)
	}
	segs := m.any().segments(t, id)
	if done := countSegments(segs, "DONE"); done != len(segs) || done == 0 {
		t.Errorf("run %s: %d of %d segments DONE", id, done, len(segs))
	}
	for a, s := range segs {
		for _, other := range segs[a+1:] {
			if node := commonReplica(s, other); node != "" && s.StartTime < other.EndTime && other.StartTime < s.EndTime {
				t.Errorf("%s in two segments at once: %+v and %+v", node, s, other)
			}
		}
	}
	return segs
}

func commonReplica(a, b segment) string {
	for node := range a.Replicas {
		if _, ok := b.Replicas[node]; ok {
			return node
		}
	}
	return ""
}

func (m *mode) waitSegmentsDone(t *testing.T, id string, n int) {
	t.Helper()
	i := m.any()
	err := e2e.Poll(context.Background(), fmt.Sprintf("%d segment(s) of run %s DONE", n, id), time.Second, 5*time.Minute, func() (bool, error) {
		return countSegments(i.segments(t, id), "DONE") >= n, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// deleteRuns stops and deletes every run of the cluster. An aborted run finishes the segment it is
// repairing, and until then Reaper refuses to delete the run: as Java's steps, ask again for a minute.
func (m *mode) deleteRuns(t *testing.T) {
	t.Helper()
	var runs []run
	m.any().call(t, http.MethodGet, "/repair_run/cluster/"+clusterName, nil, &runs)
	for _, r := range runs {
		if r.State == "RUNNING" || r.State == "PAUSED" {
			m.setRunState(t, r.ID, "ABORTED")
		}
		if err := e2e.Poll(context.Background(), "run "+r.ID+" deleted", time.Second, time.Minute, func() (bool, error) {
			i := m.any()
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			status, body, err := i.client.Do(ctx, http.MethodDelete, "/repair_run/"+r.ID, url.Values{"owner": {owner}})
			if err != nil {
				return false, err
			}
			switch {
			case status == http.StatusAccepted:
				return true, nil
			case status == http.StatusConflict && strings.Contains(string(body), "has running segments"):
				t.Logf("%s: %s", i.service, body)
				return false, nil
			}
			return false, fmt.Errorf("%s: DELETE /repair_run/%s: %d %s", i.service, r.ID, status, body)
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// addSchedule asks for a daily schedule with opts, whose answer must be one of statuses.
func (m *mode) addSchedule(t *testing.T, keyspace string, opts map[string]string, statuses ...int) {
	t.Helper()
	q := url.Values{
		"clusterName": {clusterName}, "keyspace": {keyspace}, "owner": {owner}, "scheduleDaysBetween": {"1"},
		"repairParallelism": {"PARALLEL"}, "intensity": {"1.0"}, "segmentCountPerNode": {"1"},
		"scheduleTriggerTime": {time.Now().UTC().Add(24 * time.Hour).Format("2006-01-02T15:04:05")},
	}
	for k, v := range opts {
		q.Set(k, v)
	}
	m.any().do(t, http.MethodPost, "/repair_schedule", q, statuses...)
}

func (i *instance) schedules(t *testing.T) []schedule {
	t.Helper()
	var s []schedule
	i.call(t, http.MethodGet, "/repair_schedule/cluster/"+clusterName, nil, &s)
	return s
}

// waitSchedules waits until every instance lists n schedules, and returns them.
func (m *mode) waitSchedules(t *testing.T, n int) []schedule {
	t.Helper()
	m.everywhere(t, fmt.Sprintf("%d schedules", n), time.Minute, func(i *instance) bool { return len(i.schedules(t)) == n })
	return m.instances[0].schedules(t)
}

func (m *mode) deleteSchedules(t *testing.T) {
	t.Helper()
	for _, s := range m.any().schedules(t) {
		if s.State == "ACTIVE" {
			m.any().call(t, http.MethodPut, "/repair_schedule/"+s.ID, url.Values{"state": {"PAUSED"}}, nil)
		}
		m.any().do(t, http.MethodDelete, "/repair_schedule/"+s.ID, url.Values{"owner": {owner}}, http.StatusAccepted, http.StatusOK, http.StatusNoContent)
	}
	m.waitSchedules(t, 0)
}

// lockHolder is the address of the instance that has the locks of a segment of the run, "" when
// none has.
func lockHolder(t *testing.T, runID string) (host, segmentID string) {
	t.Helper()
	id, err := gocql.ParseUUID(runID)
	if err != nil {
		t.Fatal(err)
	}
	iter := session.Query("SELECT reaper_instance_host, segment_id FROM "+reaperKeyspace+".running_repairs WHERE repair_id = ?", id).Iter()
	var h string
	var seg gocql.UUID
	for iter.Scan(&h, &seg) {
		if h != "" && seg != (gocql.UUID{}) {
			host, segmentID = h, seg.String()
		}
	}
	if err := iter.Close(); err != nil {
		t.Fatal(err)
	}
	return host, segmentID
}

// incrementalRepairs counts Cassandra's own incremental repairs of keyspace since `since`, by the
// node that coordinated them.
func incrementalRepairs(t *testing.T, keyspace string, since time.Time) map[string]int {
	t.Helper()
	parents := map[gocql.UUID]string{}
	for _, table := range []string{"t1", "t2"} {
		iter := session.Query("SELECT parent_id, coordinator, started_at FROM system_distributed.repair_history WHERE keyspace_name = ? AND columnfamily_name = ?",
			keyspace, table).Consistency(gocql.Quorum).Iter()
		var parent gocql.UUID
		var coordinator string
		var started time.Time
		for iter.Scan(&parent, &coordinator, &started) {
			if started.After(since) {
				parents[parent] = coordinator
			}
		}
		if err := iter.Close(); err != nil {
			t.Fatal(err)
		}
	}
	counts := map[string]int{}
	for _, coordinator := range parents {
		counts[coordinator]++
	}
	return counts
}
