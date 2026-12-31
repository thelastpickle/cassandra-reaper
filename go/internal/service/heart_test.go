package service

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// Java: HeartTest.

func TestHeart_testBeat_memoryStorage(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx := newTestContext(t)
	enginetest.AddCluster(t, ctx.Storage, "test")

	heart := NewHeart(ctx)
	heartBeat(t, heart)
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

// heartBeat beats once and fails the test on an error.
func heartBeat(t *testing.T, heart *Heart) {
	t.Helper()
	if err := heart.Beat(context.Background()); err != nil {
		t.Fatalf("Beat: %v", err)
	}
}

// heartDistributed beats once on distributed storage, already distributed when so, and returns
// the storage after checking the one heartbeat that every distributed case of HeartTest verifies.
func heartDistributed(t *testing.T, ctx *AppContext, availability config.DatacenterAvailability, distributed bool) *fakeDistributed {
	t.Helper()
	ctx.Config.DatacenterAvailability = availability
	f := distribute(ctx, 1)
	heart := NewHeart(ctx)
	ctx.IsDistributed.Store(distributed)
	heartBeat(t, heart)
	heart.Close()
	if f.heartbeats != 1 {
		t.Errorf("heartbeats = %d, want 1", f.heartbeats)
	}
	return f
}

// Java: noDatacenterAvailability leaves the configuration's default, ALL.
func TestHeart_testBeat_distributedStorage_noDatacenterAvailability(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx := newTestContext(t)
	enginetest.AddCluster(t, ctx.Storage, "test")
	heartDistributed(t, ctx, ctx.Config.DatacenterAvailability, false)
	if n := testFacade(t, ctx).CallCount("GetLiveNodes"); n != 1 {
		t.Errorf("GetLiveNodes calls = %d, want 1", n)
	}
}

func TestHeart_testBeat_distributedStorage_allDatacenterAvailability(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx := newTestContext(t)
	enginetest.AddCluster(t, ctx.Storage, "test")
	heartDistributed(t, ctx, config.DatacenterAvailabilityAll, false)
	if n := testFacade(t, ctx).CallCount("GetLiveNodes"); n != 1 {
		t.Errorf("GetLiveNodes calls = %d, want 1", n)
	}
}

func TestHeart_testBeat_distributedStorage_eachDatacenterAvailability(t *testing.T) {
	checkNoGoroutineLeak(t)
	heartDistributed(t, newTestContext(t), config.DatacenterAvailabilityEach, true)
}

// Java's four "repairs" cases put two mocked runners in the repair manager, which the heart no
// longer reads, and mock no cluster: they verify one heartbeat, and no connection to a node.
func TestHeart_testBeat_distributedStorage_eachDatacenterAvailability_repairs(t *testing.T) {
	heartRepairs(t)
}

func TestHeart_testBeat_distributedStorage_eachDatacenterAvailability_repairs_noMetrics(t *testing.T) {
	heartRepairs(t)
}

func TestHeart_testBeat_distributedStorage_eachDatacenterAvailability_repairs_noRequests(t *testing.T) {
	heartRepairs(t)
}

func TestHeart_testBeat_distributedStorage_eachDatacenterAvailability_repairs_requests(t *testing.T) {
	heartRepairs(t)
}

func heartRepairs(t *testing.T) {
	t.Helper()
	checkNoGoroutineLeak(t)
	ctx := newTestContext(t)
	ctx.RepairManager = NewRepairManagerFromContext(ctx, 10*time.Second, 1, ctx.Storage.RepairRunDao())
	t.Cleanup(ctx.RepairManager.Close)
	for range 2 {
		ctx.RepairManager.addRunner(&RepairRunner{repairRunID: core.NewTimeUUID()})
	}
	heartDistributed(t, ctx, config.DatacenterAvailabilityEach, true)
	if n := testFacade(t, ctx).CallCount("GetLiveNodes"); n != 0 {
		t.Errorf("GetLiveNodes calls = %d, want 0", n)
	}
}

// The heart saves a heartbeat every maxBeatFrequency, and its instance is distributed from the
// first count above one on, even once it is alone again.
func TestHeart_becomesDistributedGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx := newTestContext(t)
	f := distribute(ctx, 1)
	heart := NewHeart(ctx)
	defer heart.Close()
	for _, step := range []struct {
		advance     time.Duration
		reapers     int
		heartbeats  int
		distributed bool
	}{
		{0, 1, 1, false},
		{10 * time.Second, 2, 1, false}, // counted at a heartbeat only
		{50 * time.Second, 2, 1, false}, // Java: lastBeat + 60 s < now
		{time.Millisecond, 2, 2, true},
		{61 * time.Second, 1, 3, true},
	} {
		testClock(t, ctx).Advance(step.advance)
		f.mu.Lock()
		f.reapers = step.reapers
		f.mu.Unlock()
		heartBeat(t, heart)
		if f.heartbeats != step.heartbeats || ctx.IsDistributed.Load() != step.distributed {
			t.Errorf("%+v: heartbeats = %d, distributed = %v", step, f.heartbeats, ctx.IsDistributed.Load())
		}
	}
}

// Java: an exception of the storage leaves beat before the metrics; ReaperApplication logs it.
func TestHeart_heartbeatFailsGoExtra(t *testing.T) {
	for name, fail := range map[string]func(*fakeDistributed, error){
		"save":  func(f *fakeDistributed, err error) { f.saveErr = err },
		"count": func(f *fakeDistributed, err error) { f.countErr = err },
	} {
		t.Run(name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			ctx := newTestContext(t)
			enginetest.AddCluster(t, ctx.Storage, "test")
			f, down := distribute(ctx, 2), errors.New("storage down")
			fail(f, down)
			heart := NewHeart(ctx)
			if err := heart.Beat(context.Background()); !errors.Is(err, down) {
				t.Errorf("Beat = %v, want %v", err, down)
			}
			heart.Close()
			if n := testFacade(t, ctx).CallCount("GetLiveNodes"); n != 0 || ctx.IsDistributed.Load() {
				t.Errorf("GetLiveNodes calls = %d, distributed = %v; want 0, false", n, ctx.IsDistributed.Load())
			}
		})
	}
}

// Distributed and collocated, each beat stores every live node's compactions, as Java writes them
// (captured from CompactionStats with Java's ObjectMapper).
func TestHeart_compactionStatsGoExtra(t *testing.T) {
	const wantJSON = `{"pendingCompactions":3,"activeCompactions":[{"id":"id1","type":"Validation","keyspace":"ks","table":"t","progress":1,"total":2,"unit":"bytes"}]}`
	for _, tc := range []struct {
		availability config.DatacenterAvailability
		distributed  bool
		want         int
	}{
		{config.DatacenterAvailabilityAll, true, 0},
		{config.DatacenterAvailabilityEach, false, 0},
		{config.DatacenterAvailabilityEach, true, 1},
		{config.DatacenterAvailabilityLocal, true, 1},
		{config.DatacenterAvailabilitySidecar, true, 1},
	} {
		t.Run(fmt.Sprint(tc.availability, tc.distributed), func(t *testing.T) {
			checkNoGoroutineLeak(t)
			ctx, sched := heartFixture(t)
			ctx.LocalNode = core.Node{ClusterName: "test", Hostname: "127.0.0.1"} // read in SIDECAR only
			fc := testFacade(t, ctx)
			stubLiveNodes(fc, "127.0.0.1")
			heartStubMetrics(fc, func() {}, heartByHost)
			pending := 3
			fc.ListCompactionStatsDirectFn = func(context.Context, core.Node) (core.CompactionStats, error) {
				return core.CompactionStats{PendingCompactions: &pending, ActiveCompactions: []core.Compaction{
					{ID: "id1", Type: "Validation", Keyspace: "ks", Table: "t", Progress: 1, Total: 2, Unit: "bytes"}}}, nil
			}
			f := heartDistributed(t, ctx, tc.availability, tc.distributed)
			want := slices.Repeat([]string{"test compaction 127.0.0.1 " + wantJSON}, tc.want)
			if !slices.Equal(f.operations, want) {
				t.Errorf("stored operations = %q, want %q", f.operations, want)
			}
			if got := heartStored(ctx, sched); len(got) != 1 {
				t.Errorf("percent repaired = %+v, want one", got)
			}
		})
	}
}

// A beat skips a node with failed connections, and tries it again when percent repaired is due.
func TestHeart_failedNodeSkippedBetweenChecksGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, _ := heartFixture(t)
	ctx.Config.DatacenterAvailability = config.DatacenterAvailabilityLocal
	distribute(ctx, 2)
	ctx.IsDistributed.Store(true)
	fc := testFacade(t, ctx)
	stubLiveNodes(fc, "127.0.0.1", "127.0.0.2")
	heartStubMetrics(fc, func() {}, heartByHost)
	var mu sync.Mutex
	tried := map[string]int{}
	fc.ListCompactionStatsDirectFn = func(_ context.Context, node core.Node) (core.CompactionStats, error) {
		mu.Lock()
		defer mu.Unlock()
		tried[node.Hostname]++
		return core.CompactionStats{}, nil
	}
	testFactory(t, ctx).GetHostConnectionCounters().DecrementSuccessfulConnections("127.0.0.2")
	heart := NewHeart(ctx)
	defer heart.Close()

	for i, step := range []struct {
		advance time.Duration
		want    map[string]int
	}{
		{0, map[string]int{"127.0.0.1": 1, "127.0.0.2": 1}},
		{29 * time.Minute, map[string]int{"127.0.0.1": 2, "127.0.0.2": 1}},
		{time.Minute, map[string]int{"127.0.0.1": 3, "127.0.0.2": 2}},
	} {
		testClock(t, ctx).Advance(step.advance)
		heartBeat(t, heart)
		heartWaitIdle(t, heart)
		mu.Lock()
		if !maps.Equal(tried, step.want) {
			t.Errorf("beat %d: tried = %v, want %v", i+1, tried, step.want)
		}
		mu.Unlock()
	}
}

// Java: whatever fails for a node is logged, and its percent repaired is not collected.
func TestHeart_compactionStatsFailGoExtra(t *testing.T) {
	for name, fail := range map[string]func(*fakeDistributed, *enginetest.FakeClusterFacade){
		"node": func(_ *fakeDistributed, fc *enginetest.FakeClusterFacade) {
			fc.ListCompactionStatsDirectFn = func(context.Context, core.Node) (core.CompactionStats, error) {
				return core.CompactionStats{}, errors.New("node down")
			}
		},
		"storage": func(f *fakeDistributed, _ *enginetest.FakeClusterFacade) { f.storeErr = errors.New("storage down") },
	} {
		t.Run(name, func(t *testing.T) {
			checkNoGoroutineLeak(t)
			logs := repairRunnerLogs(t)
			ctx, sched := heartFixture(t)
			fc := testFacade(t, ctx)
			stubLiveNodes(fc, "127.0.0.1")
			heartStubMetrics(fc, func() {}, heartByHost)
			fc.ListCompactionStatsDirectFn = func(context.Context, core.Node) (core.CompactionStats, error) {
				return core.CompactionStats{}, nil
			}
			ctx.Config.DatacenterAvailability = config.DatacenterAvailabilityEach
			ctx.IsDistributed.Store(true)
			fail(distribute(ctx, 2), fc)
			heart := NewHeart(ctx)
			heartBeat(t, heart)
			heart.Close()
			if n := logs.Count("Couldn't extract metrics for node 127.0.0.1 in cluster test"); n != 1 {
				t.Errorf("failure logs = %d, want 1:\n%s", n, logs.String())
			}
			if got := heartStored(ctx, sched); len(got) != 0 {
				t.Errorf("percent repaired = %+v, want none", got)
			}
		})
	}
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
		heartBeat(t, heart)
		heart.Close()

		want := []core.PercentRepairedMetric{
			heartWant(sched, "127.0.0.1", "t2", 40),
			heartWant(sched, "127.0.0.2", "t1", 55),
		}
		if got := heartStored(ctx, sched); !slices.Equal(got, want) {
			t.Errorf("stored = %+v, want %+v", got, want)
		}
	})

	// A node that failed may be back: the check, when due, tries it too.
	t.Run("host with failed connections tried", func(t *testing.T) {
		checkNoGoroutineLeak(t)
		ctx, sched := heartFixture(t)
		f := testFacade(t, ctx)
		stubLiveNodes(f, "127.0.0.1", "127.0.0.2")
		heartStubMetrics(f, heartBarrier(2), heartByHost)
		testFactory(t, ctx).GetHostConnectionCounters().DecrementSuccessfulConnections("127.0.0.2")

		heart := NewHeart(ctx)
		heartBeat(t, heart)
		heart.Close()

		want := []core.PercentRepairedMetric{
			heartWant(sched, "127.0.0.1", "t2", 40),
			heartWant(sched, "127.0.0.2", "t1", 55),
		}
		if got := heartStored(ctx, sched); !slices.Equal(got, want) {
			t.Errorf("stored = %+v, want %+v", got, want)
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
		heartBeat(t, heart)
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

	heartBeat(t, heart)
	heartWaitIdle(t, heart)
	if n := f.CallCount("CollectPercentRepairedMetrics"); n != 1 {
		t.Fatalf("first beat: CollectPercentRepairedMetrics calls = %d, want 1", n)
	}

	testClock(t, ctx).Advance(29 * time.Minute)
	heartBeat(t, heart)
	heartWaitIdle(t, heart)
	if n := f.CallCount("GetLiveNodes"); n != 2 {
		t.Errorf("second beat: GetLiveNodes calls = %d, want 2", n)
	}
	if n := f.CallCount("CollectPercentRepairedMetrics"); n != 1 {
		t.Errorf("second beat within the interval: CollectPercentRepairedMetrics calls = %d, want 1", n)
	}

	testClock(t, ctx).Advance(time.Minute)
	heartBeat(t, heart)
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
	heartBeat(t, heart)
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
	heartBeat(t, heart)
	<-started
	heartBeat(t, heart)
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
	heartBeat(t, heart)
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

	heartBeat(t, heart)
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

	heartBeat(t, heart)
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

// In SIDECAR a beat collects the metrics of the local node only, for the schedules of its cluster,
// whatever other clusters the storage holds. The percent repaired waits for its interval.
//
// Java: Heart.updateMetricsForCollocatedModes, which takes the storage's first cluster
func TestHeart_sidecarLocalNodeGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx, sched := heartFixture(t)
	other := enginetest.AddCluster(t, ctx.Storage, "another")
	otherSched := heartAddSchedule(t, ctx, enginetest.AddRepairUnit(t, ctx.Storage, other, "ks",
		enginetest.UnitTables("t1"), enginetest.UnitIncremental(true)))
	ctx.Config.DatacenterAvailability = config.DatacenterAvailabilitySidecar
	ctx.Config.PercentRepairedCheckIntervalMinutes = 10
	ctx.IsDistributed.Store(true)
	ctx.LocalNode = core.Node{ClusterName: "test", Hostname: "127.0.0.2"}
	fc := testFacade(t, ctx)
	stubLiveNodes(fc, "127.0.0.1", "127.0.0.2")
	heartStubMetrics(fc, func() {}, heartByHost)
	fc.ListCompactionStatsDirectFn = func(context.Context, core.Node) (core.CompactionStats, error) {
		return core.CompactionStats{ActiveCompactions: []core.Compaction{}}, nil
	}
	f := distribute(ctx, 1)
	heart := NewHeart(ctx)
	defer heart.Close()
	beat := func() {
		t.Helper()
		heartBeat(t, heart)
		testutil.Eventually(t, func() bool { return !heart.isCurrentlyUpdatingNodeMetrics() }, 5*time.Second, "the beat did not end")
	}
	for range 2 {
		beat()
	}
	if len(f.operations) != 2 || !strings.HasPrefix(f.operations[0], "test compaction 127.0.0.2 ") || f.operations[1] != f.operations[0] {
		t.Errorf("stored operations = %q, want the local node's at each beat", f.operations)
	}
	if got, want := heartStored(ctx, sched), []core.PercentRepairedMetric{heartWant(sched, "127.0.0.2", "t1", 55)}; !slices.Equal(got, want) {
		t.Errorf("percent repaired = %+v, want %+v", got, want)
	}
	if got := ctx.Storage.GetPercentRepairedMetrics("another", otherSched.ID, 0); len(got) != 0 {
		t.Errorf("percent repaired of another cluster = %+v, want none", got)
	}
	if n := fc.CallCount("CollectPercentRepairedMetrics"); n != 1 {
		t.Errorf("percent repaired read %d times within the interval, want 1", n)
	}
	testClock(t, ctx).Advance(10 * time.Minute)
	beat()
	if n := fc.CallCount("CollectPercentRepairedMetrics"); n != 2 {
		t.Errorf("percent repaired read %d times after the interval, want 2", n)
	}
	if n := fc.CallCount("GetLiveNodes"); n != 0 {
		t.Errorf("live nodes listed %d times, want 0", n)
	}
}

// Java: Heart.updateMetricsForCollocatedModes logs what fails at WARN.
func TestHeart_sidecarFailsGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	ctx, _ := heartFixture(t)
	ctx.LocalNode = core.Node{ClusterName: "test", Hostname: "127.0.0.1"}
	fc := testFacade(t, ctx)
	heartStubMetrics(fc, func() {}, heartByHost)
	fc.ListCompactionStatsDirectFn = func(context.Context, core.Node) (core.CompactionStats, error) {
		return core.CompactionStats{}, errors.New("node down")
	}
	heartDistributed(t, ctx, config.DatacenterAvailabilitySidecar, true)
	if got := logs.String(); strings.Count(got, "Failed metric collection during heartbeat") != 1 || !strings.Contains(got, "node down") {
		t.Errorf("log = %s", got)
	}
}
