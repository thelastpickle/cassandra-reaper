package cassandra

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
)

var _ storage.OperationsDAO = (*OperationsDAO)(nil)

// The answers are those of operation-behaviour.txt.
func TestOperationsDAO_asJava(t *testing.T) {
	session := daoSession(t)
	ctx := context.Background()
	tokyo := time.FixedZone("JST", 9*3600)
	clock := testutil.NewFakeClock(time.Date(2026, 12, 30, 0, 0, 30, 0, tokyo)) // 2026-12-29 15:00:30 UTC
	d, other := NewOperationsDAO(session, clock), NewOperationsDAO(session, clock)
	store := func(opType storage.OpType, host, data string) {
		t.Helper()
		if err := d.StoreOperations(ctx, "c", opType, host, data); err != nil {
			t.Fatal(err)
		}
	}
	want := func(opType storage.OpType, cluster, host, data string) {
		t.Helper()
		if got, err := other.ListOperations(ctx, cluster, opType, host); err != nil || got != data {
			t.Errorf("%s of %s on %s = %q, %v; want %q", opType, cluster, host, got, err, data)
		}
	}
	store(storage.OpStreaming, "h1", "[1]")
	store(storage.OpCompaction, "h1", "{2}")
	want(storage.OpStreaming, "c", "h1", "[1]")
	want(storage.OpCompaction, "c", "h1", "{2}")
	want(storage.OpStreaming, "c", "h2", "")
	want(storage.OpStreaming, "c2", "h1", "")
	store(storage.OpStreaming, "h1", "[3]")
	want(storage.OpStreaming, "c", "h1", "[3]")

	var (
		bucket string
		ts     time.Time
		ttl    int
	)
	if err := session.Query("SELECT time_bucket, ts, ttl(data) FROM node_operations WHERE cluster = 'c' AND type = 'streaming' AND time_bucket = '202612291500'").
		Scan(&bucket, &ts, &ttl); err != nil {
		t.Fatal(err)
	}
	if !ts.Equal(clock.Now()) || ttl < 240 || ttl > 300 {
		t.Errorf("stored at %s for %d s", ts, ttl)
	}

	clock.Advance(time.Minute)
	want(storage.OpStreaming, "c", "h1", "[3]")
	store(storage.OpStreaming, "h1", "[4]")
	want(storage.OpStreaming, "c", "h1", "[4]")
	clock.Advance(2 * time.Minute)
	want(storage.OpStreaming, "c", "h1", "")

	rows := rowCount(t, session, "node_operations")
	if err := d.PurgeNodeOperations(ctx); err != nil {
		t.Fatal(err)
	}
	if n := rowCount(t, session, "node_operations"); n != rows || n == 0 {
		t.Errorf("%d rows after the purge, want %d", n, rows)
	}
	mustExec(t, session, "DROP TABLE node_operations")
	if err := d.StoreOperations(ctx, "c", storage.OpStreaming, "h1", "x"); err == nil || !strings.Contains(err.Error(), "store the streaming operations of h1") {
		t.Errorf("StoreOperations without the table: %v", err)
	}
	if _, err := d.ListOperations(ctx, "c", storage.OpStreaming, "h1"); err == nil || !strings.Contains(err.Error(), "read the streaming operations of h1") {
		t.Errorf("ListOperations without the table: %v", err)
	}
}
