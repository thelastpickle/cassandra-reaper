package service

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// Java: HeartTest. Only testBeat_memoryStorage is ported; the distributed cases are skipped.

func TestHeart_testBeat_memoryStorage(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx := newTestContext(t)
	enginetest.AddCluster(t, ctx.Storage, "test")

	heart := NewHeart(ctx)
	heart.Beat()
	heart.Close()

	// Java verifies getClusters() once on the mocked DAO; Go's storage is real, so it checks the
	// one live-nodes lookup the listed ACTIVE cluster gets.
	if n := testFacade(t, ctx).CallCount("GetLiveNodes"); n != 1 {
		t.Errorf("GetLiveNodes calls = %d, want 1", n)
	}
	if n := testMetrics(t, ctx).TimerCount("io.cassandrareaper.service.Heart.updatingNodeMetrics"); n != 1 {
		t.Errorf("updatingNodeMetrics timer count = %d, want 1", n)
	}
}

func TestHeart_testBeat_distributedStorage_noDatacenterAvailability(t *testing.T) {
	t.Skip("dropped: distributed")
}

func TestHeart_testBeat_distributedStorage_allDatacenterAvailability(t *testing.T) {
	t.Skip("dropped: distributed")
}

func TestHeart_testBeat_distributedStorage_eachDatacenterAvailability(t *testing.T) {
	t.Skip("dropped: distributed")
}

func TestHeart_testBeat_distributedStorage_eachDatacenterAvailability_repairs(t *testing.T) {
	t.Skip("dropped: distributed")
}

func TestHeart_testBeat_distributedStorage_eachDatacenterAvailability_repairs_noMetrics(t *testing.T) {
	t.Skip("dropped: distributed")
}

func TestHeart_testBeat_distributedStorage_eachDatacenterAvailability_repairs_noRequests(t *testing.T) {
	t.Skip("dropped: distributed")
}

func TestHeart_testBeat_distributedStorage_eachDatacenterAvailability_repairs_requests(t *testing.T) {
	t.Skip("dropped: distributed")
}

// heartFixture stores cluster "test", an incremental unit of keyspace "ks" on tables t1 and t2,
// and a schedule of it.
func heartFixture(t *testing.T) (*AppContext, core.RepairSchedule) {
	t.Helper()
	ctx := newTestContext(t)
	cluster := enginetest.AddCluster(t, ctx.Storage, "test")
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "ks",
		enginetest.UnitTables("t1", "t2"), enginetest.UnitIncremental(true))
	return ctx, heartAddSchedule(t, ctx, unit)
}

// heartAddSchedule stores an ACTIVE schedule of unit.
func heartAddSchedule(t *testing.T, ctx *AppContext, unit core.RepairUnit) core.RepairSchedule {
	t.Helper()
	s, err := ctx.Storage.RepairScheduleDao().AddRepairSchedule(context.Background(),
		core.NewRepairScheduleBuilder(unit.ID).
			WithState(core.ScheduleStateActive).
			WithDaysBetween(1).
			WithNextActivation(ctx.Clock.Now()).
			WithRepairParallelism(core.RepairParallelismParallel).
			WithIntensity(1).
			WithSegmentCountPerNode(10))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// heartMetric is a percent-repaired metric of table with value.
func heartMetric(host, table string, value float64) management.GenericMetric {
	return management.GenericMetric{
		ClusterName: "test", MetricDomain: "org.apache.cassandra.metrics", MetricType: "Table",
		MetricScope: table, MetricName: "PercentRepaired", Host: host, Value: value,
	}
}

// heartBarrier returns a function whose first n calls each block until all n have arrived (at
// most 5 s); later calls return at once. It makes the nodes' metrics calls overlap.
func heartBarrier(n int) func() {
	var mu sync.Mutex
	arrived := 0
	all := make(chan struct{})
	return func() {
		mu.Lock()
		arrived++
		if arrived == n {
			close(all)
		}
		mu.Unlock()
		select {
		case <-all:
		case <-time.After(5 * time.Second):
		}
	}
}

// heartStubMetrics answers CollectPercentRepairedMetrics from byHost (an error for a host in
// failing), after waiting on barrier.
func heartStubMetrics(f *enginetest.FakeClusterFacade, barrier func(), byHost map[string][]management.GenericMetric,
	failing ...string) {
	f.CollectPercentRepairedMetricsFn = func(_ context.Context, node core.Node, keyspace string) ([]management.GenericMetric, error) {
		barrier()
		if keyspace != "ks" {
			return nil, errors.New("unexpected keyspace " + keyspace)
		}
		if slices.Contains(failing, node.Hostname) {
			return nil, errors.New("metrics endpoint down")
		}
		return byHost[node.Hostname], nil
	}
}

// heartStored returns the stored percent-repaired metrics of the schedule, sorted by node.
func heartStored(ctx *AppContext, sched core.RepairSchedule) []core.PercentRepairedMetric {
	got := ctx.Storage.GetPercentRepairedMetrics("test", sched.ID, 0)
	slices.SortFunc(got, func(a, b core.PercentRepairedMetric) int { return strings.Compare(a.Node, b.Node) })
	return got
}

func heartWant(sched core.RepairSchedule, node, table string, percent int) core.PercentRepairedMetric {
	return core.PercentRepairedMetric{
		Cluster: "test", Node: node, RepairScheduleID: sched.ID, KeyspaceName: "ks",
		TableName: table, PercentRepaired: percent,
	}
}

var heartByHost = map[string][]management.GenericMetric{
	"127.0.0.1": {heartMetric("127.0.0.1", "t1", 80), heartMetric("127.0.0.1", "t2", 40.7), heartMetric("127.0.0.1", "other", 10)},
	"127.0.0.2": {heartMetric("127.0.0.2", "t1", 55.9), heartMetric("127.0.0.2", "t2", 70), heartMetric("127.0.0.2", "other", 5)},
}

// Acceptance: with an incremental schedule and a fake metrics source, a beat stores, per node,
// the smallest percent repaired among the unit's tables, truncated.
func TestHeart_percentRepairedGoExtra(t *testing.T) {
	t.Run("all nodes", func(t *testing.T) {
		checkNoGoroutineLeak(t)
		ctx, sched := heartFixture(t)
		f := testFacade(t, ctx)
		stubLiveNodes(f, "127.0.0.1", "127.0.0.2")
		heartStubMetrics(f, heartBarrier(2), heartByHost)

		heart := NewHeart(ctx)
		heart.Beat()
		heart.Close()

		want := []core.PercentRepairedMetric{
			heartWant(sched, "127.0.0.1", "t2", 40),
			heartWant(sched, "127.0.0.2", "t1", 55),
		}
		if got := heartStored(ctx, sched); !slices.Equal(got, want) {
			t.Errorf("stored = %+v, want %+v", got, want)
		}
	})

	t.Run("host with failed connections skipped", func(t *testing.T) {
		checkNoGoroutineLeak(t)
		ctx, sched := heartFixture(t)
		f := testFacade(t, ctx)
		stubLiveNodes(f, "127.0.0.1", "127.0.0.2")
		heartStubMetrics(f, heartBarrier(1), heartByHost)
		testFactory(t, ctx).GetHostConnectionCounters().DecrementSuccessfulConnections("127.0.0.2")

		heart := NewHeart(ctx)
		heart.Beat()
		heart.Close()

		want := []core.PercentRepairedMetric{heartWant(sched, "127.0.0.1", "t2", 40)}
		if got := heartStored(ctx, sched); !slices.Equal(got, want) {
			t.Errorf("stored = %+v, want %+v", got, want)
		}
		if n := f.CallCount("CollectPercentRepairedMetrics"); n != 1 {
			t.Errorf("CollectPercentRepairedMetrics calls = %d, want 1", n)
		}
	})

	// Review Focus 3: one node's metrics call fails.
	t.Run("one node fails", func(t *testing.T) {
		checkNoGoroutineLeak(t)
		logs := repairRunnerLogs(t)
		ctx, sched := heartFixture(t)
		f := testFacade(t, ctx)
		stubLiveNodes(f, "127.0.0.1", "127.0.0.2")
		heartStubMetrics(f, heartBarrier(2), heartByHost, "127.0.0.2")

		heart := NewHeart(ctx)
		heart.Beat()
		heart.Close()

		want := []core.PercentRepairedMetric{heartWant(sched, "127.0.0.1", "t2", 40)}
		if got := heartStored(ctx, sched); !slices.Equal(got, want) {
			t.Errorf("stored = %+v, want %+v", got, want)
		}
		if n := logs.Count("Couldn't extract % repaired metrics for node 127.0.0.2 in cluster test"); n != 1 {
			t.Errorf("failure logs = %d, want 1:\n%s", n, logs.String())
		}
		if heart.isCurrentlyUpdatingNodeMetrics() {
			t.Error("still updating node metrics after the beat")
		}
	})
}

// heartWaitIdle waits until the heart's beat goroutine is done.
func heartWaitIdle(t *testing.T, heart *Heart) {
	t.Helper()
	autoSchedWait(t, "the beat to finish", func() bool { return !heart.isCurrentlyUpdatingNodeMetrics() })
}

// Review Focus 4: percent repaired is collected at most once per check interval.
func TestHeart_percentRepairedIntervalGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, _ := heartFixture(t)
	f := testFacade(t, ctx)
	stubLiveNodes(f, "127.0.0.1")
	heartStubMetrics(f, heartBarrier(1), heartByHost)
	heart := NewHeart(ctx)
	defer heart.Close()

	heart.Beat()
	heartWaitIdle(t, heart)
	if n := f.CallCount("CollectPercentRepairedMetrics"); n != 1 {
		t.Fatalf("first beat: CollectPercentRepairedMetrics calls = %d, want 1", n)
	}

	testClock(t, ctx).Advance(29 * time.Minute)
	heart.Beat()
	heartWaitIdle(t, heart)
	if n := f.CallCount("GetLiveNodes"); n != 2 {
		t.Errorf("second beat: GetLiveNodes calls = %d, want 2", n)
	}
	if n := f.CallCount("CollectPercentRepairedMetrics"); n != 1 {
		t.Errorf("second beat within the interval: CollectPercentRepairedMetrics calls = %d, want 1", n)
	}

	testClock(t, ctx).Advance(time.Minute)
	heart.Beat()
	heartWaitIdle(t, heart)
	if n := f.CallCount("CollectPercentRepairedMetrics"); n != 2 {
		t.Errorf("beat after the interval: CollectPercentRepairedMetrics calls = %d, want 2", n)
	}
}

// Review Focus 5: full-repair schedules and clusters that are not ACTIVE are ignored.
func TestHeart_skipsNonIncrementalGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx := newTestContext(t)
	active := enginetest.AddCluster(t, ctx.Storage, "test")
	heartAddSchedule(t, ctx, enginetest.AddRepairUnit(t, ctx.Storage, active, "ks", enginetest.UnitIncremental(false)))
	down, err := core.NewClusterBuilder().WithName("down").WithSeedHosts([]string{"127.0.0.9"}).
		WithState(core.ClusterStateUnreachable).Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ctx.Storage.ClusterDao().AddCluster(context.Background(), down); err != nil {
		t.Fatal(err)
	}
	heartAddSchedule(t, ctx, enginetest.AddRepairUnit(t, ctx.Storage, down, "ks", enginetest.UnitIncremental(true)))
	f := testFacade(t, ctx)
	stubLiveNodes(f, "127.0.0.1")
	heartStubMetrics(f, heartBarrier(1), heartByHost)

	heart := NewHeart(ctx)
	heart.Beat()
	heart.Close()

	calls := f.Calls("GetLiveNodes")
	if len(calls) != 1 || calls[0].Args[0].(core.Cluster).Name != "test" {
		t.Errorf("GetLiveNodes calls = %+v, want one for cluster test", calls)
	}
	if n := f.CallCount("CollectPercentRepairedMetrics"); n != 0 {
		t.Errorf("CollectPercentRepairedMetrics calls = %d, want 0", n)
	}
}

// A beat while the previous one still runs starts nothing.
func TestHeart_beatWhileUpdatingGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx := newTestContext(t)
	enginetest.AddCluster(t, ctx.Storage, "test")
	f := testFacade(t, ctx)
	started, release := make(chan struct{}), make(chan struct{})
	f.GetLiveNodesFn = func(context.Context, core.Cluster) ([]string, error) {
		close(started)
		<-release
		return nil, nil
	}

	heart := NewHeart(ctx)
	heart.Beat()
	<-started
	heart.Beat()
	if !heart.isCurrentlyUpdatingNodeMetrics() {
		t.Error("not updating node metrics while the first beat runs")
	}
	close(release)
	heart.Close()
	if n := f.CallCount("GetLiveNodes"); n != 1 {
		t.Errorf("GetLiveNodes calls = %d, want 1", n)
	}
	if heart.isCurrentlyUpdatingNodeMetrics() {
		t.Error("still updating node metrics after Close")
	}
}

// Close stops waiting for a beat that ignores cancellation after closeTimeout and logs it; a
// beat after Close does nothing; Close is idempotent.
func TestHeart_closeTimeoutGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	ctx := newTestContext(t)
	enginetest.AddCluster(t, ctx.Storage, "test")
	f := testFacade(t, ctx)
	started, release := make(chan struct{}), make(chan struct{})
	f.GetLiveNodesFn = func(context.Context, core.Cluster) ([]string, error) {
		close(started)
		<-release
		return nil, nil
	}

	heart := NewHeart(ctx)
	if heart.closeTimeout != heartCloseTimeout || heartCloseTimeout != 10*time.Second {
		t.Errorf("closeTimeout = %v, want 10s", heart.closeTimeout)
	}
	heart.closeTimeout = 50 * time.Millisecond
	heart.Beat()
	<-started

	start := time.Now()
	heart.Close()
	if el := time.Since(start); el > time.Second {
		t.Errorf("Close took %v", el)
	}
	if n := logs.Count("Heart stopped waiting for its goroutines after 50ms"); n != 1 {
		t.Errorf("timeout warnings = %d, want 1", n)
	}
	close(release)
	heartWaitIdle(t, heart)

	heart.Beat()
	heart.Close()
	if n := f.CallCount("GetLiveNodes"); n != 1 {
		t.Errorf("GetLiveNodes calls = %d, want 1 (no beat after Close)", n)
	}
}

// Every live node of every cluster is collected when the percent-repaired check is due, however
// late its goroutine runs. Java checks and sets the Heart-wide timestamp per node, so a node
// whose check comes after another node finished is skipped until the next interval; Go decides
// once per beat and sets the timestamp when all nodes are done (decision 2026-12-16).
func TestHeart_lateNodeStillCollectedGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, sched := heartFixture(t)
	cluster2 := enginetest.AddCluster(t, ctx.Storage, "test2")
	unit2 := enginetest.AddRepairUnit(t, ctx.Storage, cluster2, "ks",
		enginetest.UnitTables("t1", "t2"), enginetest.UnitIncremental(true))
	sched2 := heartAddSchedule(t, ctx, unit2)
	f := testFacade(t, ctx)
	heart := NewHeart(ctx)
	initial := heart.lastPercentRepairedBeat.Load()
	f.GetLiveNodesFn = func(_ context.Context, c core.Cluster) ([]string, error) {
		if c.Name == "test" {
			return []string{"127.0.0.1"}, nil
		}
		// test2's node starts late: after test's node has finished, if the timestamp moves
		// before the whole beat is done (Java's behaviour), else after 300 ms.
		deadline := time.Now().Add(300 * time.Millisecond)
		for heart.lastPercentRepairedBeat.Load() == initial && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		return []string{"127.0.0.2"}, nil
	}
	heartStubMetrics(f, func() {}, heartByHost)

	heart.Beat()
	heart.Close()

	if got := heartStored(ctx, sched); !slices.Equal(got, []core.PercentRepairedMetric{heartWant(sched, "127.0.0.1", "t2", 40)}) {
		t.Errorf("cluster test stored = %+v", got)
	}
	want := heartWant(sched2, "127.0.0.2", "t1", 55)
	want.Cluster = "test2"
	if got := ctx.Storage.GetPercentRepairedMetrics("test2", sched2.ID, 0); !slices.Equal(got, []core.PercentRepairedMetric{want}) {
		t.Errorf("cluster test2 stored = %+v, want %+v", got, want)
	}
	if heart.lastPercentRepairedBeat.Load() == initial {
		t.Error("the beat timestamp was not set after the beat")
	}
}
