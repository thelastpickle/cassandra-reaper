package storage

import (
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
)

var lockT0 = time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

// lockEnv is ReplicaLockManagerWithTtlTest.setUp, with a fake clock in place of
// System.currentTimeMillis().
type lockEnv struct {
	clock           *testutil.FakeClock
	m               *ReplicaLockManager
	runID           core.UUID
	segmentID       core.UUID
	replicas        []string
	replicasOverlap []string
}

func newLockEnv() lockEnv {
	clock := testutil.NewFakeClock(lockT0)
	return lockEnv{
		clock:           clock,
		m:               NewReplicaLockManager(time.Second, clock),
		runID:           core.NewTimeUUID(),
		segmentID:       core.NewTimeUUID(),
		replicas:        []string{"replica1", "replica2", "replica3"},
		replicasOverlap: []string{"replica4", "replica2", "replica5"},
	}
}

func TestReplicaLockManagerWithTtl_testLockRunningRepairsForNodes(t *testing.T) {
	e := newLockEnv()
	if !e.m.LockRunningRepairsForNodes(e.runID, e.segmentID, e.replicas) {
		t.Fatal("lock = false, want true")
	}
}

func TestReplicaLockManagerWithTtl_testLockRunningRepairsForNodesAlreadyLocked(t *testing.T) {
	e := newLockEnv()
	if !e.m.LockRunningRepairsForNodes(e.runID, e.segmentID, e.replicas) {
		t.Fatal("first lock = false, want true")
	}
	if e.m.LockRunningRepairsForNodes(e.runID, e.segmentID, e.replicas) {
		t.Fatal("second lock = true, want false")
	}
}

func TestReplicaLockManagerWithTtl_testRenewRunningRepairsForNodes(t *testing.T) {
	e := newLockEnv()
	if !e.m.LockRunningRepairsForNodes(e.runID, e.segmentID, e.replicas) {
		t.Fatal("lock = false, want true")
	}
	if !e.m.RenewRunningRepairsForNodes(e.runID, e.segmentID, e.replicas) {
		t.Fatal("renew = false, want true")
	}
}

func TestReplicaLockManagerWithTtl_testRenewRunningRepairsForNodesNotLocked(t *testing.T) {
	e := newLockEnv()
	if e.m.RenewRunningRepairsForNodes(e.runID, e.segmentID, e.replicas) {
		t.Fatal("renew = true, want false")
	}
}

func TestReplicaLockManagerWithTtl_testReleaseRunningRepairsForNodes(t *testing.T) {
	e := newLockEnv()
	if !e.m.LockRunningRepairsForNodes(e.runID, e.segmentID, e.replicas) {
		t.Fatal("lock = false, want true")
	}
	// Same replicas can't be locked twice
	if e.m.LockRunningRepairsForNodes(e.runID, core.NewTimeUUID(), e.replicas) {
		t.Fatal("second lock = true, want false")
	}
	if !e.m.ReleaseRunningRepairsForNodes(e.runID, e.segmentID, e.replicas) {
		t.Fatal("release = false, want true")
	}
	// After unlocking, we can lock again
	if !e.m.LockRunningRepairsForNodes(e.runID, core.NewTimeUUID(), e.replicas) {
		t.Fatal("lock after release = false, want true")
	}
}

func TestReplicaLockManagerWithTtl_testGetLockedSegmentsForRun(t *testing.T) {
	e := newLockEnv()
	if !e.m.LockRunningRepairsForNodes(e.runID, e.segmentID, e.replicas) {
		t.Fatal("lock = false, want true")
	}
	if got := e.m.GetLockedSegmentsForRun(e.runID); !reflect.DeepEqual(got, []core.UUID{e.segmentID}) {
		t.Fatalf("GetLockedSegmentsForRun = %v, want [%v]", got, e.segmentID)
	}
}

func TestReplicaLockManagerWithTtl_testCleanupExpiredLocks(t *testing.T) {
	e := newLockEnv()
	if !e.m.LockRunningRepairsForNodes(e.runID, e.segmentID, e.replicas) {
		t.Fatal("lock = false, want true")
	}
	// We can lock the replica for a different run id
	if !e.m.LockRunningRepairsForNodes(core.NewTimeUUID(), core.NewTimeUUID(), e.replicas) {
		t.Fatal("lock for another run = false, want true")
	}
	// The following lock should fail because overlapping replicas are already locked
	if e.m.LockRunningRepairsForNodes(e.runID, core.NewTimeUUID(), e.replicasOverlap) {
		t.Fatal("overlapping lock = true, want false")
	}
	e.clock.Advance(time.Second) // Wait for TTL to expire
	e.m.CleanupExpiredLocks()
	// The following lock should succeed as the lock expired
	if !e.m.LockRunningRepairsForNodes(e.runID, e.segmentID, e.replicasOverlap) {
		t.Fatal("lock after expiry = false, want true")
	}
}

// Review Focus 1: same run blocks until the TTL passes; another run never blocks.
func TestReplicaLockManager_sameRunBlocksDifferentRunDoesNot(t *testing.T) {
	e := newLockEnv()
	run2 := core.NewTimeUUID()
	if !e.m.LockRunningRepairsForNodes(e.runID, e.segmentID, []string{"r1", "r2"}) {
		t.Fatal("first lock = false, want true")
	}
	if e.m.LockRunningRepairsForNodes(e.runID, core.NewTimeUUID(), []string{"r2", "r3"}) {
		t.Fatal("same-run overlapping lock = true, want false")
	}
	if !e.m.LockRunningRepairsForNodes(run2, core.NewTimeUUID(), []string{"r2", "r3"}) {
		t.Fatal("other-run lock = false, want true")
	}
	e.clock.Advance(999 * time.Millisecond)
	if e.m.LockRunningRepairsForNodes(e.runID, core.NewTimeUUID(), []string{"r2"}) {
		t.Fatal("lock before TTL = true, want false")
	}
	e.clock.Advance(time.Millisecond)
	// Expired, no release and no cleanup needed.
	if !e.m.LockRunningRepairsForNodes(e.runID, core.NewTimeUUID(), []string{"r2"}) {
		t.Fatal("lock after TTL = false, want true")
	}
}

// Review Focus 2: renew must not resurrect an expired lock, nor succeed on a partly locked set.
func TestReplicaLockManager_renewExpiredOrPartialFails(t *testing.T) {
	e := newLockEnv()
	if !e.m.LockRunningRepairsForNodes(e.runID, e.segmentID, e.replicas) {
		t.Fatal("lock = false, want true")
	}
	if e.m.RenewRunningRepairsForNodes(e.runID, e.segmentID, []string{"replica1", "replica4"}) {
		t.Fatal("renew of partly locked set = true, want false")
	}
	e.clock.Advance(500 * time.Millisecond)
	if !e.m.RenewRunningRepairsForNodes(e.runID, e.segmentID, e.replicas) {
		t.Fatal("renew = false, want true")
	}
	e.clock.Advance(999 * time.Millisecond) // renewed until t0+1500
	if !e.m.RenewRunningRepairsForNodes(e.runID, e.segmentID, e.replicas) {
		t.Fatal("renew before expiry = false, want true")
	}
	e.clock.Advance(time.Second) // expired, not cleaned up
	if e.m.RenewRunningRepairsForNodes(e.runID, e.segmentID, e.replicas) {
		t.Fatal("renew after expiry = true, want false")
	}
}

// Decision 2: a run's segments are pruned only when no replica lock of the run remains.
func TestReplicaLockManager_cleanupPrunesWholeRun(t *testing.T) {
	e := newLockEnv()
	seg2 := core.NewTimeUUID()
	if !e.m.LockRunningRepairsForNodes(e.runID, e.segmentID, []string{"a"}) {
		t.Fatal("lock seg1 = false")
	}
	e.clock.Advance(500 * time.Millisecond)
	if !e.m.LockRunningRepairsForNodes(e.runID, seg2, []string{"b"}) {
		t.Fatal("lock seg2 = false")
	}
	want := []core.UUID{e.segmentID, seg2}
	if want[0].Compare(want[1]) > 0 {
		want[0], want[1] = want[1], want[0]
	}
	e.clock.Advance(600 * time.Millisecond) // "a" expired, "b" not
	e.m.CleanupExpiredLocks()
	if got := e.m.GetLockedNodesForRun(e.runID); !reflect.DeepEqual(got, []string{"b" + e.runID.String()}) {
		t.Fatalf("GetLockedNodesForRun = %v, want [b%v]", got, e.runID)
	}
	if got := e.m.GetLockedSegmentsForRun(e.runID); !reflect.DeepEqual(got, want) {
		t.Fatalf("GetLockedSegmentsForRun = %v, want %v", got, want)
	}
	e.clock.Advance(500 * time.Millisecond) // "b" expired
	e.m.CleanupExpiredLocks()
	if got := e.m.GetLockedSegmentsForRun(e.runID); len(got) != 0 {
		t.Fatalf("GetLockedSegmentsForRun = %v, want none", got)
	}
	if got := e.m.GetLockedNodesForRun(e.runID); len(got) != 0 {
		t.Fatalf("GetLockedNodesForRun = %v, want none", got)
	}
}

func TestReplicaLockManager_lockedNodesAreKeysSortedAndCopied(t *testing.T) {
	e := newLockEnv()
	other := core.NewTimeUUID()
	e.m.LockRunningRepairsForNodes(e.runID, e.segmentID, []string{"z", "a", "a"})
	e.m.LockRunningRepairsForNodes(other, core.NewTimeUUID(), []string{"m"})
	r := e.runID.String()
	got := e.m.GetLockedNodesForRun(e.runID)
	if want := []string{"a" + r, "z" + r}; !reflect.DeepEqual(got, want) {
		t.Fatalf("GetLockedNodesForRun = %v, want %v", got, want)
	}
	got[0] = "mutated"
	if again := e.m.GetLockedNodesForRun(e.runID); again[0] != "a"+r {
		t.Fatalf("GetLockedNodesForRun returned shared state: %v", again)
	}
	segs := e.m.GetLockedSegmentsForRun(e.runID)
	segs[0] = core.UUID{}
	if again := e.m.GetLockedSegmentsForRun(e.runID); again[0] != e.segmentID {
		t.Fatalf("GetLockedSegmentsForRun returned shared state: %v", again)
	}
	// Release of the run's last segment drops the run's segment entry.
	e.m.ReleaseRunningRepairsForNodes(e.runID, e.segmentID, []string{"a", "z"})
	if got := e.m.GetLockedSegmentsForRun(e.runID); len(got) != 0 {
		t.Fatalf("GetLockedSegmentsForRun after release = %v, want none", got)
	}
	if got := e.m.GetLockedNodesForRun(other); len(got) != 1 {
		t.Fatalf("other run's locks = %v, want 1", got)
	}
}

// Review Focus 4: lock, renew, release, cleanup and reads from 20 goroutines under -race.
func TestReplicaLockManager_concurrent(t *testing.T) {
	e := newLockEnv()
	runs := []core.UUID{core.NewTimeUUID(), core.NewTimeUUID()}
	replicas := [][]string{{"r1", "r2"}, {"r2", "r3"}, {"r3", "r4"}}
	var wg sync.WaitGroup
	for g := range 20 {
		wg.Go(func() {
			run := runs[g%len(runs)]
			for i := range 200 {
				seg := core.NewTimeUUID()
				reps := replicas[(g+i)%len(replicas)]
				if e.m.LockRunningRepairsForNodes(run, seg, reps) {
					e.m.RenewRunningRepairsForNodes(run, seg, reps)
					_ = e.m.GetLockedNodesForRun(run)
					_ = e.m.GetLockedSegmentsForRun(run)
					e.m.ReleaseRunningRepairsForNodes(run, seg, reps)
				}
				if i%10 == 0 {
					e.clock.Advance(100 * time.Millisecond)
					e.m.CleanupExpiredLocks()
				}
			}
		})
	}
	wg.Wait()
}
