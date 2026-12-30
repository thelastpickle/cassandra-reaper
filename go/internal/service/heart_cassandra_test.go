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
