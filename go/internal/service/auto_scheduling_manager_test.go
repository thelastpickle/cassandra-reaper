package service

// Java's AutoSchedulingManagerTest mocks ClusterRepairScheduler; here autoSchedRecorder stands
// in for it through the clusterRepairScheduling seam and records the clusters it is called with.

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

type autoSchedRecorder struct {
	mu      sync.Mutex
	called  []string
	failFor map[string]error // cluster name → error returned
	panicOn string           // cluster name that panics
}

func (r *autoSchedRecorder) ScheduleRepairs(_ context.Context, cluster core.Cluster) error {
	r.mu.Lock()
	r.called = append(r.called, cluster.Name)
	err := r.failFor[cluster.Name]
	panicOn := r.panicOn
	r.mu.Unlock()
	if cluster.Name == panicOn {
		panic("panic for test purposes")
	}
	return err
}

func (r *autoSchedRecorder) calls() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.called)
}

// newAutoSchedManagerFixture is Java's setup with CLUSTER_1 and CLUSTER_2 stored.
func newAutoSchedManagerFixture(t *testing.T) (*AppContext, *autoSchedRecorder, *AutoSchedulingManager) {
	t.Helper()
	ctx := newTestContext(t)
	enginetest.AddCluster(t, ctx.Storage, "cluster1")
	enginetest.AddCluster(t, ctx.Storage, "cluster2")
	rec := &autoSchedRecorder{}
	return ctx, rec, NewAutoSchedulingManager(ctx, rec)
}

func autoSchedAssertCalled(t *testing.T, rec *autoSchedRecorder, want ...string) {
	t.Helper()
	got := rec.calls()
	for _, w := range want {
		if !slices.Contains(got, w) {
			t.Fatalf("scheduleRepairs calls = %v, want %s among them", got, w)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("scheduleRepairs calls = %v, want exactly %v", got, want)
	}
}

func TestAutoSchedulingManager_schedulesRepairForAllKeyspacesInAllClusters(t *testing.T) {
	checkNoGoroutineLeak(t)
	_, rec, m := newAutoSchedManagerFixture(t)

	if err := m.Run(context.Background()); err != nil {
		t.Fatal(err)
	}

	autoSchedAssertCalled(t, rec, "cluster1", "cluster2")
}

func TestAutoSchedulingManager_continueProcessingOtherClusterWhenSchedulingFailsForACluster(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	_, rec, m := newAutoSchedManagerFixture(t)
	rec.failFor = map[string]error{"cluster1": errors.New("throw for test purposes")}

	if err := m.Run(context.Background()); err != nil {
		t.Fatal(err)
	}

	autoSchedAssertCalled(t, rec, "cluster1", "cluster2")
	if !strings.Contains(logs.String(), "Error while scheduling repairs for cluster cluster1") {
		t.Errorf("log lacks the failure line:\n%s", logs)
	}
}

// A panic from one cluster is logged like an error and the next cluster still runs.
func TestAutoSchedulingManager_panicGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	_, rec, m := newAutoSchedManagerFixture(t)
	rec.panicOn = "cluster1"

	if err := m.Run(context.Background()); err != nil {
		t.Fatal(err)
	}

	autoSchedAssertCalled(t, rec, "cluster1", "cluster2")
	if !strings.Contains(logs.String(), "Error while scheduling repairs for cluster cluster1") {
		t.Errorf("log lacks the failure line:\n%s", logs)
	}
}

func autoSchedWait(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// Review focus 5: Start runs after the initial delay, then every period; a second Start warns;
// Stop returns promptly and leaves nothing running.
func TestAutoSchedulingManager_startStopGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	ctx, rec, m := newAutoSchedManagerFixture(t)
	ctx.Config.AutoScheduling.InitialDelayPeriod = time.Millisecond
	ctx.Config.AutoScheduling.PeriodBetweenPolls = 10 * time.Millisecond

	m.Stop() // before Start: a no-op
	m.Start(context.Background())
	m.Start(context.Background()) // already started: warns, no second loop
	autoSchedWait(t, "three polls", func() bool { return len(rec.calls()) >= 6 })

	stopped := make(chan struct{})
	go func() { m.Stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not return")
	}
	n := len(rec.calls())
	time.Sleep(50 * time.Millisecond)
	if got := len(rec.calls()); got != n {
		t.Errorf("ScheduleRepairs ran %d more times after Stop", got-n)
	}
	out := logs.String()
	for _, want := range []string{
		"Starting new AutoSchedulingManager instance. First check in 1ms. Subsequent polls every 10ms",
		"there is already one instance of AutoSchedulingManager running, not starting new one",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %q:\n%s", want, out)
		}
	}
	if c := strings.Count(out, "Starting new AutoSchedulingManager instance"); c != 1 {
		t.Errorf("start line logged %d times, want 1", c)
	}
	m.Stop() // twice: a no-op
}

// Review focus 5: a GetClusters failure ends the loop for good, as it kills Java's Timer thread.
func TestAutoSchedulingManager_getClustersFailureStopsGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	ctx, rec, m := newAutoSchedManagerFixture(t)
	ctx.Config.AutoScheduling.InitialDelayPeriod = time.Millisecond
	ctx.Config.AutoScheduling.PeriodBetweenPolls = time.Millisecond
	if err := ctx.Storage.Close(); err != nil {
		t.Fatal(err)
	}

	if err := m.Run(context.Background()); err == nil {
		t.Fatal("Run with closed storage returned nil")
	}

	m.Start(context.Background())
	m.mu.Lock()
	done := m.done
	m.mu.Unlock()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the loop did not end after GetClusters failed")
	}
	if len(rec.calls()) != 0 {
		t.Errorf("ScheduleRepairs called %v", rec.calls())
	}
	if !strings.Contains(logs.String(), "AutoSchedulingManager stopped") {
		t.Errorf("log lacks the stop line:\n%s", logs)
	}
	m.Start(context.Background()) // Java's singleton stays set: warns, does not restart
	if c := strings.Count(logs.String(), "there is already one instance of AutoSchedulingManager running"); c != 1 {
		t.Errorf("second Start warned %d times, want 1", c)
	}
	m.Stop()
}
