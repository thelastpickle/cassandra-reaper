package service

import (
	"context"
	"net"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage/cassandra"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/cassandratest"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"
)

// onCassandra replaces ctx's storage by Cassandra storage on keyspace, for ctx's instance.
func onCassandra(t *testing.T, ctx *AppContext, keyspace string) *cassandra.Storage {
	t.Helper()
	host, portText, err := net.SplitHostPort(cassandratest.Addr(t))
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	s, err := cassandra.Open(context.Background(), config.Cassandra{
		SessionKeyspaceName: keyspace, ContactPoints: []config.ContactPoint{{Host: host, Port: port}}, LocalDataCenter: "dc1",
		RequestTimeout: 30 * time.Second, // the default of 2 s is too short for DDL on a busy machine
		Schema:         config.SchemaOptions{AgreementTimeout: 10 * time.Second, AgreementInterval: 200 * time.Millisecond, AgreementWarnOnFailure: true},
	}, cassandra.Options{InstanceID: ctx.ReaperInstanceID, HangingRepairTimeoutMins: 30, Clock: ctx.Clock, LeadWait: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx.Storage = s
	return s
}

// Two instances on one keyspace find each other as two Java instances do: the second at its first
// beat, the first at its next heartbeat. One that dies without a goodbye is gone with its row's TTL.
func TestHeart_twoInstancesGoExtra(t *testing.T) {
	keyspace := cassandratest.Keyspace(t)
	a, b := newTestContext(t), newTestContext(t)
	storageA := onCassandra(t, a, keyspace)
	onCassandra(t, b, keyspace)
	heartA, heartB := NewHeart(a), NewHeart(b)
	defer heartA.Close()
	defer heartB.Close()

	check := func(step string, wantA, wantB bool) {
		t.Helper()
		if a.IsDistributed.Load() != wantA || b.IsDistributed.Load() != wantB {
			t.Errorf("%s: distributed = %v, %v; want %v, %v", step, a.IsDistributed.Load(), b.IsDistributed.Load(), wantA, wantB)
		}
	}
	heartBeat(t, heartA)
	check("A alone", false, false)
	heartBeat(t, heartB)
	check("B starts", false, true)
	testClock(t, a).Advance(61 * time.Second)
	heartBeat(t, heartA)
	check("A's next heartbeat", true, true)

	// Java's 180 s, cut to 1 s for B's last heartbeat.
	if err := cassandratest.Session(t).Query("ALTER TABLE " + keyspace + ".running_reapers WITH default_time_to_live = 1").Exec(); err != nil {
		t.Fatal(err)
	}
	testClock(t, b).Advance(61 * time.Second)
	heartBeat(t, heartB)
	autoSchedWait(t, "B's heartbeat to expire", func() bool {
		ids, err := storageA.GetRunningReapers(context.Background())
		return err == nil && slices.Equal(ids, []core.UUID{a.ReaperInstanceID})
	})
	check("B is gone", true, true)
}

// Of two instances one starts the schedules that are due; once it is gone the other does.
func TestSchedulingManager_twoInstancesGoExtra(t *testing.T) {
	keyspace, bg := cassandratest.Keyspace(t), context.Background()
	type instance struct {
		ctx       *AppContext
		storage   *cassandra.Storage
		registrar *schedulingRegistrar
		sm        *SchedulingManager
	}
	var instances [2]instance
	for i := range instances {
		ctx := newTestContext(t)
		s := onCassandra(t, ctx, keyspace)
		newRepairManagerForTest(t, ctx, time.Hour)
		segmentsBusyCluster(t, ctx)
		if err := s.SaveHeartbeat(bg); err != nil {
			t.Fatal(err)
		}
		ctx.IsDistributed.Store(true)
		ctx.IsRunning.Store(true)
		reg := &schedulingRegistrar{t: t, ctx: ctx}
		instances[i] = instance{ctx, s, reg, newSchedulingManagerWith(ctx, reg, ctx.Storage.RepairRunDao())}
	}
	ctx := instances[0].ctx
	unit := enginetest.AddRepairUnit(t, ctx.Storage, enginetest.AddCluster(t, ctx.Storage, "test"), "test")
	if _, err := ctx.Storage.RepairScheduleDao().AddRepairSchedule(bg, core.NewRepairScheduleBuilder(unit.ID).WithDaysBetween(1).
		WithNextActivation(ctx.Clock.Now().Add(-time.Minute)).WithRepairParallelism(core.RepairParallelismParallel).WithIntensity(1).WithSegmentCountPerNode(10)); err != nil {
		t.Fatal(err)
	}
	started := func() [2]int { return [2]int{instances[0].registrar.callCount(), instances[1].registrar.callCount()} }

	leader := 0
	if instances[1].ctx.ReaperInstanceID.Compare(instances[0].ctx.ReaperInstanceID) < 0 {
		leader = 1
	}
	want := [2]int{}
	instances[1-leader].sm.Run(bg)
	if got := started(); got != want {
		t.Errorf("runs before the leader looked = %v, want none", got)
	}
	want[leader] = 1
	for _, i := range instances {
		i.sm.Run(bg)
	}
	if got := started(); got != want {
		t.Errorf("runs = %v, want %v", got, want)
	}

	for _, run := range instances[leader].registrar.registered() { // or it blocks the next one
		if _, _, err := ctx.Storage.RepairRunDao().DeleteRepairRun(bg, run.ID); err != nil {
			t.Fatal(err)
		}
	}
	if err := instances[leader].storage.Close(); err != nil {
		t.Fatal(err)
	}
	other := instances[1-leader]
	testClock(t, other.ctx).Advance(25 * time.Hour)
	other.sm.Run(bg)
	want[1-leader] = 1
	if got := started(); got != want {
		t.Errorf("runs after the leader left = %v, want %v", got, want)
	}
}
