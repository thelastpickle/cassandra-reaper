package service

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage/cassandra"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/cassandratest"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// replicaWatch finds repairs that overlap on a node, whichever instance runs them.
type replicaWatch struct {
	mu       sync.Mutex
	busy     map[string]string // node: who repairs it
	overlaps []string
	repairs  map[string][]string // range: the instances that repaired it
}

func (w *replicaWatch) start(instance, tokens string, nodes []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.repairs[tokens] = append(w.repairs[tokens], instance)
	for _, node := range nodes {
		if other, ok := w.busy[node]; ok {
			w.overlaps = append(w.overlaps, fmt.Sprintf("%s: %s and %s %s", node, other, instance, tokens))
		}
		w.busy[node] = instance + " " + tokens
	}
}

func (w *replicaWatch) end(nodes []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, node := range nodes {
		delete(w.busy, node)
	}
}

// Two instances repair the segments of one run, whose replicas overlap: no node is ever in two
// repairs, both instances take part, and each segment is repaired once.
func TestRepairManager_twoInstancesShareRunGoExtra(t *testing.T) {
	keyspace, bg := cassandratest.Keyspace(t), context.Background()
	resetSegmentRunners(t)
	shortSleeps(t)
	nodes := []string{"127.0.0.1", "127.0.0.2", "127.0.0.3", "127.0.0.4"}
	const segments = 12
	replicasOf := func(start int64) []string { // two of the four nodes, as in a ring
		i := int(start / 100)
		return []string{nodes[i%4], nodes[(i+1)%4]}
	}
	watch := &replicaWatch{busy: map[string]string{}, repairs: map[string][]string{}}
	var repairs sync.WaitGroup
	t.Cleanup(repairs.Wait)
	var instances [2]*AppContext
	var managers [2]*RepairManager
	for i := range instances {
		ctx, name := newTestContext(t), fmt.Sprintf("instance %d", i)
		onCassandra(t, ctx, keyspace)
		ctx.IsDistributed.Store(true)
		segmentsStubRing(t, ctx, 0, nodes...)
		facade := testFacade(t, ctx)
		facade.TokenRangeToEndpointFn = func(_ context.Context, _ core.Cluster, _ string, s core.Segment) []string {
			return replicasOf(s.BaseRange.Start.Int64())
		}
		for _, node := range nodes {
			p := testFactory(t, ctx).Proxy(node)
			p.TriggerRepairFn = func(_ context.Context, _ string, _ core.RepairParallelism, _ []string, _ core.RepairType, _ []string,
				handler management.RepairStatusHandler, ranges []core.RingRange, _ int) (int, error) {
				replicas := replicasOf(ranges[0].Start.Int64())
				watch.start(name, ranges[0].String(), replicas)
				repairs.Go(func() {
					awaitRepairNo(handler, 1)
					start, success, complete := management.ProgressEventStart, management.ProgressEventSuccess, management.ProgressEventComplete
					handler.Handle(1, &start, "", p)
					time.Sleep(100 * time.Millisecond)
					watch.end(replicas) // before the instance may give the locks up
					handler.Handle(1, &success, "", p)
					handler.Handle(1, &complete, "", p)
				})
				return 1, nil
			}
		}
		instances[i], managers[i] = ctx, newRepairManagerForTest(t, ctx, 20*time.Millisecond)
	}

	ctx := instances[0]
	cluster := enginetest.AddCluster(t, ctx.Storage, "test")
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "reaper", enginetest.UnitTables("reaper"), enginetest.UnitTimeout(30))
	var builders []core.RepairSegmentBuilder
	for i := range int64(segments) {
		replicas := map[string]string{}
		for _, node := range replicasOf(100 * i) {
			replicas[node] = "dc1"
		}
		seg, err := core.NewSegmentBuilder().WithTokenRange(core.NewRingRange(big.NewInt(100*i), big.NewInt(100*i+100))).WithReplicas(replicas).Build()
		if err != nil {
			t.Fatal(err)
		}
		builders = append(builders, core.NewRepairSegmentBuilder(seg, unit.ID))
	}
	run, err := ctx.Storage.RepairRunDao().AddRepairRun(bg, core.NewRepairRunBuilder(cluster.Name, unit.ID).WithIntensity(1).
		WithSegmentCount(segments).WithRepairParallelism(core.RepairParallelismParallel).WithTables([]string{"reaper"}), builders)
	if err != nil {
		t.Fatal(err)
	}
	segmentsSetRunning(t, ctx, run)

	testutil.Eventually(t, func() bool {
		for _, m := range managers {
			if err := m.ResumeRunningRepairRuns(bg); err != nil {
				t.Fatalf("ResumeRunningRepairRuns: %v", err)
			}
		}
		return segmentsRunState(t, ctx, run.ID).RunState == core.RunStateDone
	}, 90*time.Second, "the run did not finish")

	watch.mu.Lock()
	defer watch.mu.Unlock()
	if len(watch.overlaps) > 0 {
		t.Errorf("nodes in two repairs at once: %v", watch.overlaps)
	}
	took := map[string]int{}
	for tokens, by := range watch.repairs {
		if len(by) != 1 {
			t.Errorf("%s repaired by %v, want once", tokens, by)
		}
		took[by[0]]++
	}
	if len(watch.repairs) != segments || len(took) != 2 {
		t.Errorf("%d segments repaired, by %v; want %d, by both", len(watch.repairs), took, segments)
	}
	stored, err := ctx.Storage.RepairSegmentDao().GetSegmentsWithState(bg, run.ID, core.SegmentStateDone)
	if err != nil || len(stored) != segments {
		t.Errorf("%d segments DONE, %v; want %d", len(stored), err, segments)
	}
}

// In EACH an instance reaches the nodes of its own datacenter. It repairs a segment that has a replica
// in another once the compactions stored for that one allow it, through a node of its own.
func TestRepairRunner_eachDatacenterGoExtra(t *testing.T) {
	const near, far = "127.0.0.1", "127.0.0.2"
	keyspace, bg := cassandratest.Keyspace(t), context.Background()
	resetSegmentRunners(t)
	shortSleeps(t)
	ctx := newTestContext(t)
	store := onCassandra(t, ctx, keyspace)
	ctx.Config.DatacenterAvailability = config.DatacenterAvailabilityEach
	factory := testFactory(t, ctx)
	factory.AccessibleDatacenters = []string{"dc1"}
	factory.Fail(far)
	real := management.NewClusterFacade(management.ClusterFacadeConfig{DatacenterAvailability: config.DatacenterAvailabilityEach, Operations: store.OperationsDao()},
		factory, store.ClusterDao(), testClock(t, ctx))
	real.SetAsync(func(fn func()) { fn() })
	facade := &enginetest.FakeClusterFacade{Real: real}
	facade.TokenRangeToEndpointFn = func(context.Context, core.Cluster, string, core.Segment) []string { return []string{far, near} }
	ctx.ClusterFacade = facade
	nearRepairs, farRepairs := segmentsRepairs(t, ctx, 0, nil, near), segmentsRepairs(t, ctx, 0, nil, far)
	factory.Proxy(near).GetDatacenterFn = func(_ context.Context, host string) (string, error) {
		return map[string]string{near: "dc1", far: "dc2"}[host], nil
	}
	factory.Proxy(near).GetUntranslatedHostFn = func(context.Context) (string, error) { return near, nil }
	m := newRepairManagerForTest(t, ctx, 20*time.Millisecond)

	cluster := enginetest.AddCluster(t, ctx.Storage, "test")
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "reaper", enginetest.UnitTables("reaper"), enginetest.UnitTimeout(30))
	run, _ := enginetest.AddRunWithSegments(t, ctx.Storage, unit, 1)
	segmentsSetRunning(t, ctx, run)
	storePending := func(pending int) {
		if err := store.OperationsDao().StoreOperations(bg, "test", storage.OpCompaction, far,
			fmt.Sprintf(`{"pendingCompactions":%d,"activeCompactions":[]}`, pending)); err != nil {
			t.Fatal(err)
		}
	}
	storePending(100)
	if err := m.ResumeRunningRepairRuns(bg); err != nil {
		t.Fatal(err)
	}
	testutil.Eventually(t, func() bool {
		return strings.Contains(segmentsRunState(t, ctx, run.ID).LastEvent, "too many pending compactions")
	}, 10*time.Second, "the far node's compactions did not postpone the segment")
	if n := nearRepairs(); n != 0 {
		t.Errorf("%d repairs while the far node is busy", n)
	}

	testClock(t, ctx).Advance(time.Second) // a newer row
	storePending(0)
	testutil.Eventually(t, func() bool { return segmentsRunState(t, ctx, run.ID).RunState == core.RunStateDone }, 20*time.Second, "the run did not finish")
	if n, other := nearRepairs(), farRepairs(); n != 1 || other != 0 {
		t.Errorf("repairs through dc1 = %d, dc2 = %d; want 1, 0", n, other)
	}
}

// An instance dies while it repairs a segment. Another leaves the segment alone as long as the dead
// one's locks or lead last, then aborts it and finishes the run. Java's 90 s are cut to 3 s.
func TestRepairManager_takesOverGoExtra(t *testing.T) {
	const node, ttl = "127.0.0.1", 3 * time.Second
	for _, c := range []struct {
		name        string
		incremental bool
		hold        func(t *testing.T, dead *cassandra.Storage, keyspace string, run core.RepairRun, segment core.RepairSegment)
	}{
		{"full", false, func(t *testing.T, dead *cassandra.Storage, keyspace string, run core.RepairRun, segment core.RepairSegment) {
			if !dead.LockRunningRepairsForNodes(run.ID, segment.ID, []string{node}) {
				t.Fatal("node not locked")
			}
			// The same lock again, for a shorter time.
			session := cassandratest.Session(t)
			var instance [16]byte
			if err := session.Query("SELECT reaper_instance_id FROM "+keyspace+".running_repairs WHERE repair_id = ? AND node = ?",
				[16]byte(run.ID), node).Scan(&instance); err != nil {
				t.Fatal(err)
			}
			if err := session.Query("UPDATE "+keyspace+".running_repairs USING TTL ? SET reaper_instance_host = 'dead', reaper_instance_id = ?, segment_id = ? "+
				"WHERE repair_id = ? AND node = ?", int(ttl.Seconds()), instance, [16]byte(segment.ID), [16]byte(run.ID), node).Exec(); err != nil {
				t.Fatal(err)
			}
		}},
		{"incremental", true, func(t *testing.T, dead *cassandra.Storage, _ string, run core.RepairRun, _ core.RepairSegment) {
			if ok, err := dead.TakeLeadTTL(context.Background(), run.ID, ttl); err != nil || !ok {
				t.Fatalf("TakeLeadTTL = %v, %v", ok, err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			keyspace, bg := cassandratest.Keyspace(t), context.Background()
			resetSegmentRunners(t)
			shortSleeps(t)
			segmentsNoIncrementalSleep(t)
			dead, ctx := newTestContext(t), newTestContext(t)
			deadStorage := onCassandra(t, dead, keyspace)
			onCassandra(t, ctx, keyspace)
			ctx.IsDistributed.Store(true)
			segmentsStubRing(t, ctx, 0, node)
			segmentsRepairs(t, ctx, 0, nil, node)
			hostID := core.NewTimeUUID() // names the node of an incremental segment
			testFacade(t, ctx).GetEndpointToHostIDFn = func(context.Context, core.Cluster) (map[string]string, error) {
				return map[string]string{node: hostID.String()}, nil
			}
			m := newRepairManagerForTest(t, ctx, 100*time.Millisecond)

			cluster := enginetest.AddCluster(t, ctx.Storage, "test")
			unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "reaper", enginetest.UnitTables("reaper"),
				enginetest.UnitNodes(node), enginetest.UnitTimeout(30), enginetest.UnitIncremental(c.incremental))
			// With its replica, or there would be no node to lock.
			seg, err := core.NewSegmentBuilder().WithTokenRange(core.NewRingRange(big.NewInt(0), big.NewInt(100))).
				WithReplicas(map[string]string{node: "dc1"}).Build()
			if err != nil {
				t.Fatal(err)
			}
			run, err := ctx.Storage.RepairRunDao().AddRepairRun(bg, core.NewRepairRunBuilder(cluster.Name, unit.ID).
				WithIntensity(0.5).WithSegmentCount(1).WithRepairParallelism(core.RepairParallelismParallel).WithTables([]string{"reaper"}),
				[]core.RepairSegmentBuilder{core.NewRepairSegmentBuilder(seg, unit.ID).WithHostID(hostID)})
			if err != nil {
				t.Fatal(err)
			}
			segs, err := ctx.Storage.RepairSegmentDao().GetRepairSegmentsForRun(bg, run.ID)
			if err != nil || len(segs) != 1 {
				t.Fatalf("segments = %v, %v", segs, err)
			}
			running, err := run.With().WithRunState(core.RunStateRunning).WithStartTime(ctx.Clock.Now()).Build(run.ID)
			if err != nil {
				t.Fatal(err)
			}
			if ok, err := deadStorage.RepairRunDao().UpdateRepairRun(bg, running); err != nil || !ok {
				t.Fatalf("UpdateRepairRun = %v, %v", ok, err)
			}
			managerSetSegment(t, dead, segs[0], func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
				return b.WithState(core.SegmentStateRunning).WithStartTime(ctx.Clock.Now()).WithCoordinatorHost(node)
			})
			held := time.Now()
			c.hold(t, deadStorage, keyspace, run, segs[0])

			if err := m.ResumeRunningRepairRuns(bg); err != nil {
				t.Fatalf("ResumeRunningRepairRuns: %v", err)
			}
			if got := managerGetSegment(t, ctx, run.ID, segs[0].ID); time.Since(held) < ttl-time.Second && (got.State != core.SegmentStateRunning || got.FailCount != 0) {
				t.Errorf("aborted while the other instance holds it: %s, fail count %d", got.State, got.FailCount)
			}
			testutil.Eventually(t, func() bool {
				if err := m.ResumeRunningRepairRuns(bg); err != nil {
					t.Fatalf("ResumeRunningRepairRuns: %v", err)
				}
				return segmentsRunState(t, ctx, run.ID).RunState == core.RunStateDone
			}, 30*time.Second, "the run did not finish")
			if got := managerGetSegment(t, ctx, run.ID, segs[0].ID); got.State != core.SegmentStateDone || got.FailCount != 1 {
				t.Errorf("segment = %s, fail count %d; want DONE, 1", got.State, got.FailCount)
			}
			if d := time.Since(held); d < ttl-time.Second { // Cassandra counts in whole seconds
				t.Errorf("taken over after %s, before the lock's end", d)
			}
		})
	}
}

// sidecars starts one SIDECAR instance on keyspace next to each of nodes, unable to reach the others.
// watch records the repairs their nodes run; hostIDs are the nodes' host ids.
func sidecars(t *testing.T, keyspace string, nodes []string, hostIDs map[string]string, ring management.RangeToEndpoints) ([]*AppContext, []*RepairManager, *replicaWatch) {
	t.Helper()
	watch := &replicaWatch{busy: map[string]string{}, repairs: map[string][]string{}}
	var repairs sync.WaitGroup
	t.Cleanup(repairs.Wait)
	var instances []*AppContext
	var managers []*RepairManager
	for _, node := range nodes {
		ctx := newTestContext(t)
		store := onCassandra(t, ctx, keyspace)
		ctx.IsDistributed.Store(true)
		ctx.Config.DatacenterAvailability = config.DatacenterAvailabilitySidecar
		ctx.LocalNode = core.Node{ClusterName: "test", Hostname: node}
		factory := testFactory(t, ctx)
		for _, other := range nodes {
			if other != node {
				factory.Fail(other)
			}
		}
		real := management.NewClusterFacade(management.ClusterFacadeConfig{DatacenterAvailability: config.DatacenterAvailabilitySidecar,
			EnforcedLocalNode: node, LocalNode: node, Operations: store.OperationsDao()}, factory, store.ClusterDao(), testClock(t, ctx))
		real.SetAsync(func(fn func()) { fn() })
		ctx.ClusterFacade = real
		p := factory.Proxy(node)
		// Java's proxies may name the host otherwise than the local node's address.
		p.GetHostFn = func() string { return "proxy-of-" + node }
		p.GetLocalEndpointFn = func(context.Context) (string, error) { return node, nil }
		p.GetUntranslatedHostFn = func(context.Context) (string, error) { return node, nil }
		p.GetEndpointToHostIDFn = func(context.Context) map[string]string { return hostIDs }
		p.GetDatacenterFn = func(context.Context, string) (string, error) { return "dc1", nil }
		p.GetRangeToEndpointMapFn = func(context.Context, string) (management.RangeToEndpoints, error) { return ring, nil }
		p.TriggerRepairFn = func(_ context.Context, _ string, _ core.RepairParallelism, _ []string, _ core.RepairType, _ []string,
			handler management.RepairStatusHandler, ranges []core.RingRange, _ int) (int, error) {
			watch.start(node, ranges[0].String(), []string{node})
			repairs.Go(func() {
				awaitRepairNo(handler, 1)
				start, success, complete := management.ProgressEventStart, management.ProgressEventSuccess, management.ProgressEventComplete
				handler.Handle(1, &start, "", p)
				watch.end([]string{node})
				handler.Handle(1, &success, "", p)
				handler.Handle(1, &complete, "", p)
			})
			return 1, nil
		}
		instances, managers = append(instances, ctx), append(managers, newRepairManagerForTest(t, ctx, 20*time.Millisecond))
	}
	return instances, managers, watch
}

// Three SIDECAR instances, each next to one node of a three-node cluster and unable to reach the
// others, repair one run together: each the segments its own node replicates, through that node.
func TestRepairManager_sidecarsRepairOwnRangesGoExtra(t *testing.T) {
	keyspace, bg := cassandratest.Keyspace(t), context.Background()
	resetSegmentRunners(t)
	shortSleeps(t)
	nodes := []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}
	ring := management.RangeToEndpoints{
		{Range: []string{"0", "100"}, Endpoints: nodes[:1]},
		{Range: []string{"100", "200"}, Endpoints: nodes[1:2]},
		{Range: []string{"200", "300"}, Endpoints: nodes[2:]},
	}
	instances, managers, watch := sidecars(t, keyspace, nodes, nil, ring)

	ctx := instances[0]
	cluster := enginetest.AddCluster(t, ctx.Storage, "test")
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "reaper", enginetest.UnitTables("reaper"), enginetest.UnitTimeout(30))
	const segments = 6
	owner := map[string]string{} // by range
	var builders []core.RepairSegmentBuilder
	for i := range int64(segments) {
		tokens := core.NewRingRange(big.NewInt(50*i), big.NewInt(50*i+50))
		owner[tokens.String()] = nodes[i/2]
		seg, err := core.NewSegmentBuilder().WithTokenRange(tokens).WithReplicas(map[string]string{nodes[i/2]: "dc1"}).Build()
		if err != nil {
			t.Fatal(err)
		}
		builders = append(builders, core.NewRepairSegmentBuilder(seg, unit.ID))
	}
	run, err := ctx.Storage.RepairRunDao().AddRepairRun(bg, core.NewRepairRunBuilder(cluster.Name, unit.ID).WithIntensity(1).
		WithSegmentCount(segments).WithRepairParallelism(core.RepairParallelismParallel).WithTables([]string{"reaper"}), builders)
	if err != nil {
		t.Fatal(err)
	}
	segmentsSetRunning(t, ctx, run)

	testutil.Eventually(t, func() bool {
		for _, m := range managers {
			if err := m.ResumeRunningRepairRuns(bg); err != nil {
				t.Fatalf("ResumeRunningRepairRuns: %v", err)
			}
		}
		return segmentsRunState(t, ctx, run.ID).RunState == core.RunStateDone
	}, 90*time.Second, "the run did not finish")

	watch.mu.Lock()
	defer watch.mu.Unlock()
	if len(watch.repairs) != segments {
		t.Errorf("%d segments repaired, want %d", len(watch.repairs), segments)
	}
	for tokens, by := range watch.repairs {
		if len(by) != 1 || by[0] != owner[tokens] {
			t.Errorf("%s repaired by %v, want once by %s", tokens, by, owner[tokens])
		}
	}
	stored, err := ctx.Storage.RepairSegmentDao().GetSegmentsWithState(bg, run.ID, core.SegmentStateDone)
	if err != nil || len(stored) != segments {
		t.Errorf("%d segments DONE, %v; want %d", len(stored), err, segments)
	}
	for _, s := range stored {
		if want := owner[s.TokenRange.BaseRange.String()]; s.CoordinatorHost != want {
			t.Errorf("%s: coordinator %q, want %s", s.TokenRange.BaseRange, s.CoordinatorHost, want)
		}
	}
}

// With non-subrange incremental repair a segment is all of one node: although every node replicates
// every range, each of three SIDECAR instances repairs its own node's segment and no other.
func TestRepairManager_sidecarsRepairOwnNodeIncrementallyGoExtra(t *testing.T) {
	keyspace, bg := cassandratest.Keyspace(t), context.Background()
	resetSegmentRunners(t)
	shortSleeps(t)
	nodes, hostIDs := []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}, map[string]string{}
	owner := map[string]string{} // by range
	var ring management.RangeToEndpoints
	var ranges []NodeRange
	for i, node := range nodes {
		hostIDs[node] = core.NewTimeUUID().String()
		tokens := core.NewRingRange(big.NewInt(int64(100*i)), big.NewInt(int64(100*i+100)))
		owner[tokens.String()] = node
		ring = append(ring, management.RangeEndpoints{Range: []string{tokens.Start.String(), tokens.End.String()}, Endpoints: nodes})
		ranges = append(ranges, NodeRange{Node: node, Range: tokens})
	}
	instances, managers, watch := sidecars(t, keyspace, nodes, hostIDs, ring)

	ctx := instances[0]
	cluster := enginetest.AddCluster(t, ctx.Storage, "test")
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "reaper", enginetest.UnitTables("reaper"), enginetest.UnitTimeout(30),
		enginetest.UnitIncremental(true))
	builders, err := createRepairSegmentsForIncrementalRepair(bg, ranges, unit, cluster, ctx.ClusterFacade)
	if err != nil {
		t.Fatal(err)
	}
	run, err := ctx.Storage.RepairRunDao().AddRepairRun(bg, core.NewRepairRunBuilder(cluster.Name, unit.ID).WithIntensity(1).
		WithSegmentCount(len(nodes)).WithRepairParallelism(core.RepairParallelismParallel).WithTables([]string{"reaper"}), builders)
	if err != nil {
		t.Fatal(err)
	}
	segmentsSetRunning(t, ctx, run)

	testutil.Eventually(t, func() bool {
		for _, m := range managers {
			if err := m.ResumeRunningRepairRuns(bg); err != nil {
				t.Fatalf("ResumeRunningRepairRuns: %v", err)
			}
		}
		return segmentsRunState(t, ctx, run.ID).RunState == core.RunStateDone
	}, 90*time.Second, "the run did not finish")

	watch.mu.Lock()
	defer watch.mu.Unlock()
	if len(watch.repairs) != len(nodes) {
		t.Errorf("%d segments repaired, want %d", len(watch.repairs), len(nodes))
	}
	for tokens, by := range watch.repairs {
		if len(by) != 1 || by[0] != owner[tokens] {
			t.Errorf("%s repaired by %v, want once by %s", tokens, by, owner[tokens])
		}
	}
}

// The segments a SIDECAR instance may start in a non-subrange incremental run: its own node's, or
// when there is none, those of nodes that left the cluster, which fail the run.
func TestRepairRunner_sidecarIncrementalSegmentsGoExtra(t *testing.T) {
	const node, other, left = "127.0.0.1", "127.0.0.2", "127.0.0.3"
	ids := map[string]core.UUID{node: core.NewTimeUUID(), other: core.NewTimeUUID(), left: core.NewTimeUUID()}
	present := map[string]string{node: ids[node].String(), other: ids[other].String()}
	down := errors.New("node down")
	for _, c := range []struct {
		name     string
		segments []string // the node of each
		hostIDs  map[string]string
		hostErr  error
		localErr error
		want     []string
		wantErr  string
	}{
		{name: "own node only", segments: []string{node, other}, hostIDs: present, want: []string{node}},
		{name: "another node's", segments: []string{other}, hostIDs: present},
		{name: "own before a gone node's", segments: []string{left, node, other}, hostIDs: present, want: []string{node}},
		{name: "a gone node's", segments: []string{other, left}, hostIDs: present, want: []string{left}},
		{name: "host ids unknown", segments: []string{node, other}, hostIDs: map[string]string{}, wantErr: "no host ID for the local node " + node},
		{name: "host ids fail", segments: []string{node}, hostErr: down, wantErr: down.Error()},
		{name: "local endpoint fails", segments: []string{node}, hostIDs: present, localErr: down, wantErr: down.Error()},
	} {
		t.Run(c.name, func(t *testing.T) {
			bg := context.Background()
			ctx := newTestContext(t)
			onCassandra(t, ctx, cassandratest.Keyspace(t))
			ctx.Config.DatacenterAvailability = config.DatacenterAvailabilitySidecar
			ctx.LocalNode = core.Node{ClusterName: "test", Hostname: "localhost"} // enforcedLocalNode may be another name of the node
			cluster := enginetest.AddCluster(t, ctx.Storage, "test")
			unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "reaper", enginetest.UnitTables("reaper"), enginetest.UnitIncremental(true))
			var builders []core.RepairSegmentBuilder
			for i, owner := range c.segments {
				seg, err := core.NewSegmentBuilder().WithTokenRange(core.NewRingRange(big.NewInt(int64(100*i)), big.NewInt(int64(100*i+100)))).Build()
				if err != nil {
					t.Fatal(err)
				}
				builders = append(builders, core.NewRepairSegmentBuilder(seg, unit.ID).WithReplicas(map[string]string{}).
					WithCoordinatorHost(owner).WithHostID(ids[owner]))
			}
			run, err := ctx.Storage.RepairRunDao().AddRepairRun(bg, core.NewRepairRunBuilder(cluster.Name, unit.ID).WithIntensity(1).
				WithSegmentCount(len(builders)).WithRepairParallelism(core.RepairParallelismParallel).WithTables([]string{"reaper"}), builders)
			if err != nil {
				t.Fatal(err)
			}
			facade := testFacade(t, ctx)
			facade.GetRangesForLocalEndpointFn = func(context.Context, core.Cluster, string) ([]core.RingRange, error) {
				return []core.RingRange{core.NewRingRange(big.NewInt(0), big.NewInt(1000))}, nil
			}
			facade.GetEndpointToHostIDFn = func(context.Context, core.Cluster) (map[string]string, error) { return c.hostIDs, c.hostErr }
			facade.GetLocalEndpointFn = func(_ context.Context, n core.Node) (string, error) {
				if n != ctx.LocalNode {
					t.Errorf("local endpoint of %v", n)
				}
				return node, c.localErr
			}
			runner, err := NewRepairRunner(bg, ctx, run.ID, facade, ctx.Storage.RepairRunDao())
			if err != nil {
				t.Fatal(err)
			}
			free, err := runner.nextFreeSegments(bg)
			if c.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), c.wantErr) {
					t.Errorf("error = %v, want %q", err, c.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, s := range free {
				got = append(got, s.CoordinatorHost)
			}
			if !slices.Equal(got, c.want) {
				t.Errorf("segments of %v, want %v", got, c.want)
			}
		})
	}
}

// A SIDECAR runner needs the ranges of its node, and storage that several instances share.
func TestRepairRunner_sidecarNeedsGoExtra(t *testing.T) {
	bg := context.Background()
	ctx := newTestContext(t)
	ctx.Config.DatacenterAvailability = config.DatacenterAvailabilitySidecar
	cluster := enginetest.AddCluster(t, ctx.Storage, "test")
	unit := enginetest.AddRepairUnit(t, ctx.Storage, cluster, "reaper", enginetest.UnitTables("reaper"))
	run, _ := enginetest.AddRunWithSegments(t, ctx.Storage, unit, 1)
	facade := testFacade(t, ctx)
	down := errors.New("node down")
	facade.GetRangesForLocalEndpointFn = func(context.Context, core.Cluster, string) ([]core.RingRange, error) { return nil, down }
	if _, err := NewRepairRunner(bg, ctx, run.ID, facade, ctx.Storage.RepairRunDao()); !errors.Is(err, down) {
		t.Errorf("ranges unknown: %v, want %v", err, down)
	}
	facade.GetRangesForLocalEndpointFn = nil
	facade.Real = nil
	runner, err := NewRepairRunner(bg, ctx, run.ID, facade, ctx.Storage.RepairRunDao())
	if err != nil {
		t.Fatal(err)
	}
	if err := runner.startNextSegment(bg); err == nil || !strings.Contains(err.Error(), "SIDECAR needs storage that several instances share") {
		t.Errorf("SQLite: %v", err)
	}
}
