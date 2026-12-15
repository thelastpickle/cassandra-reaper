package service

// Java member                          | Go member                     | Notes
// repairRunners (ConcurrentMap)        | repairRunners                 | Guarded by repairRunnersMu (Java's repairRunnersLock). Read through repairRunnersSnapshot.
// repairRunnersLock                    | repairRunnersMu               |
// context, clusterFacade               | appCtx, clusterFacade         |
// executor (ListeningScheduledExecutorService) | ctx, cancel, timers, wg | No pool (concurrency-caps decision, 2026-12-15): submit starts a tracked goroutine, schedule arms a timer that starts one. No executor metrics.
// retryDelayMillis                     | retryDelay                    | time.Duration. Wiring passes RepairManagerSchedulingIntervalSeconds, as Java.
// maxParallelRepairs, repairRunDao     | same                          |
// create                               | NewRepairManager              | Takes no executor; Config.RepairRunThreadCount is not read.
// scheduleRetry                        | scheduleRetry                 | After Close: Debug log, nothing armed.
// submitSegment                        | submitSegment                 | The channel closes when the runner returns (ListenableFuture). After Close: ErrRepairManagerClosed (RejectedExecutionException).
// removeRunner, clearAllRepairRunners  | same                          |
// close                                | Close                         | shutdownNow: cancel running work, drop armed retries; Go also waits for the goroutines.
// (repairRunners.putIfAbsent in startRunner) | addRunner               | Registry put for tests and RGO-30's startRunner.
// The rest of RepairManager            | (none yet)                    | RGO-30.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"sync"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// ErrRepairManagerClosed is returned by submitSegment after Close (Java's
// RejectedExecutionException from a shut down executor).
var ErrRepairManagerClosed = errors.New("repair manager is closed")

// RepairManager keeps the active RepairRunners and runs them and their SegmentRunners, each in
// its own goroutine.
//
// Java: RepairManager
type RepairManager struct {
	appCtx             *AppContext
	clusterFacade      ClusterFacade
	retryDelay         time.Duration
	maxParallelRepairs int
	repairRunDao       storage.RepairRunDAO

	repairRunnersMu sync.Mutex
	repairRunners   map[core.UUID]*RepairRunner

	// ctx is what every goroutine runs under; Close cancels it.
	ctx    context.Context
	cancel context.CancelFunc
	// mu guards closed and timers, and orders wg.Add before Close's wg.Wait.
	mu     sync.Mutex
	closed bool
	timers map[*time.Timer]struct{}
	wg     sync.WaitGroup

	// submitSegmentHook, when set, replaces what submitSegment does. Tests only (Java mocks
	// repairManager.submitSegment).
	submitSegmentHook func(*SegmentRunner) (<-chan struct{}, error)
}

// NewRepairManager returns a RepairManager with no runner.
//
// Java: RepairManager.create
func NewRepairManager(appCtx *AppContext, clusterFacade ClusterFacade, retryDelay time.Duration,
	maxParallelRepairs int, repairRunDao storage.RepairRunDAO) *RepairManager {
	ctx, cancel := context.WithCancel(context.Background())
	return &RepairManager{
		appCtx:             appCtx,
		clusterFacade:      clusterFacade,
		retryDelay:         retryDelay,
		maxParallelRepairs: maxParallelRepairs,
		repairRunDao:       repairRunDao,
		repairRunners:      map[core.UUID]*RepairRunner{},
		ctx:                ctx,
		cancel:             cancel,
		timers:             map[*time.Timer]struct{}{},
	}
}

// startTrackedLocked starts fn in a goroutine Close waits for. Call it holding m.mu, with
// m.closed false.
func (m *RepairManager) startTrackedLocked(fn func(ctx context.Context)) {
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		fn(m.ctx)
	}()
}

// scheduleRetry runs runner again after the retry delay.
//
// Java: RepairManager.scheduleRetry
func (m *RepairManager) scheduleRetry(runner *RepairRunner) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		slog.Default().Debug(fmt.Sprintf("Repair manager closed, not retrying repair run %s", runner.GetRepairRunID()))
		return
	}
	var t *time.Timer
	t = time.AfterFunc(m.retryDelay, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		if _, armed := m.timers[t]; !armed {
			return // stopped by Close after it fired
		}
		delete(m.timers, t)
		m.startTrackedLocked(runner.Run)
	})
	m.timers[t] = struct{}{}
}

// pendingRetries returns the number of armed retries (for tests).
func (m *RepairManager) pendingRetries() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.timers)
}

// submitSegment runs runner in a new goroutine. The returned channel closes when its Run
// returns.
//
// Java: RepairManager.submitSegment
func (m *RepairManager) submitSegment(runner *SegmentRunner) (<-chan struct{}, error) {
	if m.submitSegmentHook != nil {
		return m.submitSegmentHook(runner)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, ErrRepairManagerClosed
	}
	done := make(chan struct{})
	m.startTrackedLocked(func(ctx context.Context) {
		defer close(done)
		runner.Run(ctx)
	})
	return done, nil
}

// onSegmentDone runs callback in a goroutine Close waits for, once done closes: Java's
// Futures.addCallback(segmentResult, onSuccess) with a direct executor. The callback's context
// is not cancelled by Close, as Java's callback runs after shutdownNow too; when Close comes
// first and done is still open, the callback does not run. After Close it does nothing.
func (m *RepairManager) onSegmentDone(done <-chan struct{}, callback func(ctx context.Context)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	m.startTrackedLocked(func(ctx context.Context) {
		select {
		case <-done:
		case <-ctx.Done():
			select {
			case <-done:
			default:
				return
			}
		}
		callback(context.WithoutCancel(ctx))
	})
}

// Java: RepairManager.removeRunner
func (m *RepairManager) removeRunner(runner *RepairRunner) {
	m.repairRunnersMu.Lock()
	defer m.repairRunnersMu.Unlock()
	delete(m.repairRunners, runner.GetRepairRunID())
}

// clearAllRepairRunners empties the registry without stopping the runners. Test isolation only.
//
// Java: RepairManager.clearAllRepairRunners
func (m *RepairManager) clearAllRepairRunners() {
	m.repairRunnersMu.Lock()
	defer m.repairRunnersMu.Unlock()
	slog.Default().Info(fmt.Sprintf("Clearing all %d active repair runners for test isolation", len(m.repairRunners)))
	clear(m.repairRunners)
}

// repairRunnersSnapshot returns a copy of the registry.
func (m *RepairManager) repairRunnersSnapshot() map[core.UUID]*RepairRunner {
	m.repairRunnersMu.Lock()
	defer m.repairRunnersMu.Unlock()
	return maps.Clone(m.repairRunners)
}

// addRunner registers runner under its run id. It returns false, changing nothing, when the id
// is already registered.
func (m *RepairManager) addRunner(runner *RepairRunner) bool {
	m.repairRunnersMu.Lock()
	defer m.repairRunnersMu.Unlock()
	if _, ok := m.repairRunners[runner.GetRepairRunID()]; ok {
		return false
	}
	m.repairRunners[runner.GetRepairRunID()] = runner
	return true
}

// Close cancels the running goroutines, drops the armed retries without running them, and
// waits for the goroutines to return. Later scheduleRetry and submitSegment calls do nothing.
//
// Java: RepairManager.close (executor.shutdownNow)
func (m *RepairManager) Close() {
	m.mu.Lock()
	m.closed = true
	m.cancel()
	for t := range m.timers {
		t.Stop()
	}
	clear(m.timers)
	m.mu.Unlock()
	m.wg.Wait()
}
