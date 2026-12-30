package service

import (
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage/cassandra"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/cassandratest"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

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
