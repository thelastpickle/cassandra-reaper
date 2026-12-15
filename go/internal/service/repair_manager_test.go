package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
)

// newRepairManagerForTest returns a RepairManager on ctx, set as ctx.RepairManager and closed
// at cleanup.
func newRepairManagerForTest(t *testing.T, ctx *AppContext, retryDelay time.Duration) *RepairManager {
	t.Helper()
	m := NewRepairManager(ctx, ctx.ClusterFacade, retryDelay, ctx.Config.MaxParallelRepairs, ctx.Storage.RepairRunDao())
	ctx.RepairManager = m
	t.Cleanup(m.Close)
	return m
}

// The channel submitSegment returns closes once the SegmentRunner's Run returned (Java's
// ListenableFuture completing).
func TestRepairManager_submitSegmentGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	f := newSegmentRunnerFixture(t)
	m := newRepairManagerForTest(t, f.ctx, time.Hour)
	f.setSegment(t, func(b core.RepairSegmentBuilder) core.RepairSegmentBuilder {
		return b.WithState(core.SegmentStateStarted).WithStartTime(f.ctx.Clock.Now())
	})

	done, err := m.submitSegment(f.newRunner(t, time.Second, 0.5))
	if err != nil {
		t.Fatalf("submitSegment: %v", err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("submitSegment's channel did not close")
	}
	if got := f.proxy.CallCount("TriggerRepair"); got != 0 {
		t.Errorf("TriggerRepair calls = %d, want 0", got)
	}
}

func TestRepairManager_removeRunnerGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	ctx := newTestContext(t)
	m := newRepairManagerForTest(t, ctx, time.Hour)
	a := &RepairRunner{repairRunID: core.NewTimeUUID(), clusterName: "c"}
	b := &RepairRunner{repairRunID: core.NewTimeUUID(), clusterName: "c"}
	if !m.addRunner(a) || !m.addRunner(b) {
		t.Fatal("addRunner refused a new id")
	}
	if m.addRunner(&RepairRunner{repairRunID: a.repairRunID}) {
		t.Fatal("addRunner overwrote a registered id")
	}
	if got := m.repairRunnersSnapshot()[a.repairRunID]; got != a {
		t.Fatal("addRunner replaced the first runner")
	}

	m.removeRunner(a)
	snap := m.repairRunnersSnapshot()
	if _, ok := snap[a.repairRunID]; ok || len(snap) != 1 || snap[b.repairRunID] != b {
		t.Fatalf("after removeRunner(a): %v", snap)
	}
	m.removeRunner(a) // unknown id: no-op

	// the snapshot is a copy
	delete(snap, b.repairRunID)
	if len(m.repairRunnersSnapshot()) != 1 {
		t.Fatal("deleting from the snapshot changed the registry")
	}

	m.clearAllRepairRunners()
	if len(m.repairRunnersSnapshot()) != 0 {
		t.Fatal("clearAllRepairRunners left runners")
	}
}

// Review Focus 3: Close stops armed retries without running them, cancels running goroutines,
// waits for them, and refuses new work.
func TestRepairManager_closeGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	resetSegmentRunners(t)
	shortSleeps(t)
	f := newSegmentRunnerFixture(t)
	m := newRepairManagerForTest(t, f.ctx, time.Hour)

	// A runner with no AppContext would panic if its retry ever ran.
	for range 3 {
		m.scheduleRetry(&RepairRunner{repairRunID: core.NewTimeUUID()})
	}
	if got := m.pendingRetries(); got != 3 {
		t.Fatalf("pendingRetries = %d, want 3", got)
	}

	triggered := make(chan struct{})
	f.proxy.TriggerRepairFn = func(context.Context, string, core.RepairParallelism, []string, core.RepairType,
		[]string, management.RepairStatusHandler, []core.RingRange, int) (int, error) {
		close(triggered)
		return 1, nil
	}
	done, err := m.submitSegment(f.newRunner(t, 30*time.Second, 0.5))
	if err != nil {
		t.Fatalf("submitSegment: %v", err)
	}
	select {
	case <-triggered:
	case <-time.After(5 * time.Second):
		t.Fatal("segment never triggered")
	}

	start := time.Now()
	m.Close()
	if el := time.Since(start); el > 10*time.Second {
		t.Fatalf("Close took %v", el)
	}
	select {
	case <-done:
	default:
		t.Fatal("Close returned before the SegmentRunner did")
	}
	if got := m.pendingRetries(); got != 0 {
		t.Errorf("pendingRetries after Close = %d, want 0", got)
	}
	f.assertState(t, core.SegmentStateNotStarted, 1)

	m.scheduleRetry(&RepairRunner{repairRunID: core.NewTimeUUID()})
	if got := m.pendingRetries(); got != 0 {
		t.Errorf("scheduleRetry after Close armed a retry")
	}
	if _, err := m.submitSegment(f.newRunner(t, time.Second, 0.5)); !errors.Is(err, ErrRepairManagerClosed) {
		t.Errorf("submitSegment after Close = %v, want ErrRepairManagerClosed", err)
	}
	m.Close() // idempotent
}

// scheduleRetry runs the runner again after the retry delay: a PAUSED run is retried, and its
// retry arms the next one.
func TestRepairManager_scheduleRetryGoExtra(t *testing.T) {
	checkNoGoroutineLeak(t)
	logs := repairRunnerLogs(t)
	f := newRepairRunnerFixture(t, "test", 1)
	f.manager.retryDelay = 10 * time.Millisecond
	f.setRunState(t, core.RunStatePaused)
	r := f.newRunner(t)
	f.manager.addRunner(r)

	f.manager.scheduleRetry(r)

	line := "run() called for repair run #" + f.run.ID.String() + " with run state PAUSED"
	testutil.Eventually(t, func() bool { return logs.Count(line) >= 2 }, 2*time.Second,
		"the PAUSED runner did not run twice")
	f.manager.Close()
	if n := f.manager.pendingRetries(); n != 0 {
		t.Errorf("pendingRetries after Close = %d", n)
	}
}
