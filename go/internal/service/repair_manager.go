package service

// Java member                          | Go member                     | Notes
// repairRunners (ConcurrentMap)        | repairRunners                 | Guarded by repairRunnersMu (Java's repairRunnersLock). Read through repairRunnersSnapshot.
// repairRunnersLock                    | repairRunnersMu               |
// context, clusterFacade               | appCtx, clusterFacade         |
// executor (ListeningScheduledExecutorService) | ctx, cancel, timers, wg | No pool (concurrency-caps decision, 2026-12-15): submit starts a tracked goroutine, schedule arms a timer that starts one. No executor metrics.
// retryDelayMillis                     | retryDelay                    | time.Duration. Wiring passes RepairManagerSchedulingIntervalSeconds, as Java.
// maxParallelRepairs, repairRunDao     | same                          |
// create (@VisibleForTesting overload)  | NewRepairManager              | Takes no executor and no thread count: REAPER_REPAIR_RUN_THREADS is an ignored variable.
// create (public overload)             | NewRepairManagerFromContext   | Uses appCtx.ClusterFacade (Java: ClusterFacade.create(context)). No executor, no thread count.
// scheduleRetry                        | scheduleRetry                 | After Close: Debug log, nothing armed.
// submitSegment                        | submitSegment                 | The channel closes when the runner returns (ListenableFuture). After Close: ErrRepairManagerClosed (RejectedExecutionException).
// removeRunner, clearAllRepairRunners  | same                          |
// close                                | Close                         | shutdownNow: cancel running work, drop armed retries; Go also waits for the goroutines, at most closeTimeout (Dropwizard's lifecycle stop).
// (repairRunners.putIfAbsent in startRunner) | addRunner               | Registry put for tests.
// resumeRunningRepairRuns              | ResumeRunningRepairRuns       | Moved here from RGO-30: RepairRunner tests drive it. A runtime error is wrapped in *core.ReaperError, as Java.
// abortAllRunningSegmentsWithNoLeader, resumeUnknownRunningRepairRuns, abortAllRunningSegmentsInKnownPausedRepairRuns, resumeUnknownPausedRepairRuns | same |
// abortSegmentsWithNoLeader, repairUnitIsNonSubrangeIncremental, abortSegmentsWithNoLeaderIncremental, abortSegmentsWithNoLeaderNonIncremental, abortSegments | same | Leaders: dropped: distributed-only.
// startRepairRun                       | StartRepairRun, startRepairRunLocked | Java's lock is reentrant, Go's is not: the Locked variants run with repairRunnersMu held.
// startRunner                          | startRunner, startRunnerLocked | checkState → *IllegalStateError, returned. The runner runs in a tracked goroutine.
// pauseRepairRun, abortRepairRun       | PauseRepairRun, AbortRepairRun |
// abortSegment                         | AbortSegment                  | takeLead/renewLead/releaseLead dropped: distributed-only. A missing run or segment is a *core.ReaperError "No value present".
// updateRepairRunIntensity             | UpdateRepairRunIntensity      | No state check, as Java (the resource checks PAUSED).
// countRepairRunnersForCluster         | CountRepairRunnersForCluster  | Reads repairRunnersSnapshot.
// takeLead, renewLead, releaseLead     | (none)                        | dropped: distributed-only, with their timers and counters.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// repairManagerLogger is the Java logger name of the code ported from RepairManager.
const repairManagerLogger = "io.cassandrareaper.service.RepairManager"

// ErrRepairManagerClosed is returned by submitSegment after Close (Java's
// RejectedExecutionException from a shut down executor).
var ErrRepairManagerClosed = errors.New("repair manager is closed")

// defaultRepairManagerCloseTimeout is how long Close waits for the goroutines: Dropwizard's
// default shutdownGracePeriod.
const defaultRepairManagerCloseTimeout = 30 * time.Second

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
	// closeTimeout bounds Close's wait; waitOnce starts the one goroutine that closes waitDone
	// when wg is done.
	closeTimeout time.Duration
	waitOnce     sync.Once
	waitDone     chan struct{}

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
		closeTimeout:       defaultRepairManagerCloseTimeout,
		waitDone:           make(chan struct{}),
	}
}

// NewRepairManagerFromContext returns a RepairManager using appCtx's cluster facade.
//
// Java: RepairManager.create (public overload)
func NewRepairManagerFromContext(appCtx *AppContext, retryDelay time.Duration, maxParallelRepairs int,
	repairRunDao storage.RepairRunDAO) *RepairManager {
	return NewRepairManager(appCtx, appCtx.ClusterFacade, retryDelay, maxParallelRepairs, repairRunDao)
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
		logging.For(repairManagerLogger).Debug(fmt.Sprintf("Repair manager closed, not retrying repair run %s", runner.GetRepairRunID()))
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
	logging.For(repairManagerLogger).Info(fmt.Sprintf("Clearing all %d active repair runners for test isolation", len(m.repairRunners)))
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

// ResumeRunningRepairRuns consults storage to see if any repairs are running, and resumes those
// repair runs.
//
// Java: RepairManager.resumeRunningRepairRuns
func (m *RepairManager) ResumeRunningRepairRuns(ctx context.Context) error {
	err := func() error {
		runningRepairRuns, err := m.repairRunDao.GetRepairRunsWithState(ctx, core.RunStateRunning)
		if err != nil {
			return err
		}
		pausedRepairRuns, err := m.repairRunDao.GetRepairRunsWithState(ctx, core.RunStatePaused)
		if err != nil {
			return err
		}
		if err := m.abortAllRunningSegmentsWithNoLeader(ctx, runningRepairRuns); err != nil {
			return err
		}
		if err := m.abortAllRunningSegmentsInKnownPausedRepairRuns(ctx, pausedRepairRuns); err != nil {
			return err
		}
		if err := m.resumeUnknownRunningRepairRuns(ctx, runningRepairRuns); err != nil {
			return err
		}
		return m.resumeUnknownPausedRepairRuns(ctx, pausedRepairRuns)
	}()
	var reaperErr *core.ReaperError
	if err != nil && !errors.As(err, &reaperErr) {
		return core.WrapReaperError(err) // Java: catch (RuntimeException e) → ReaperException
	}
	return err
}

// runningAndStartedSegments returns the RUNNING then the STARTED segments of run.
func (m *RepairManager) runningAndStartedSegments(ctx context.Context, runID core.UUID) (running, started []core.RepairSegment, err error) {
	segmentDao := m.appCtx.Storage.RepairSegmentDao()
	if running, err = segmentDao.GetSegmentsWithState(ctx, runID, core.SegmentStateRunning); err != nil {
		return nil, nil, err
	}
	if started, err = segmentDao.GetSegmentsWithState(ctx, runID, core.SegmentStateStarted); err != nil {
		return nil, nil, err
	}
	return running, started, nil
}

// Java: RepairManager.abortAllRunningSegmentsWithNoLeader
func (m *RepairManager) abortAllRunningSegmentsWithNoLeader(ctx context.Context, runningRepairRuns []core.RepairRun) error {
	for _, repairRun := range runningRepairRuns {
		runningSegments, startedSegments, err := m.runningAndStartedSegments(ctx, repairRun.ID)
		if err != nil {
			return err
		}
		if err := m.abortSegmentsWithNoLeader(ctx, repairRun, runningSegments); err != nil {
			return err
		}
		if err := m.abortSegmentsWithNoLeader(ctx, repairRun, startedSegments); err != nil {
			return err
		}
	}
	return nil
}

// Java: RepairManager.resumeUnknownRunningRepairRuns
func (m *RepairManager) resumeUnknownRunningRepairRuns(ctx context.Context, runningRepairRuns []core.RepairRun) error {
	m.repairRunnersMu.Lock()
	defer m.repairRunnersMu.Unlock()
	for _, repairRun := range runningRepairRuns {
		if _, ok := m.repairRunners[repairRun.ID]; !ok {
			logging.For(repairManagerLogger).Info(fmt.Sprintf("Restarting run id %s that has no runner", repairRun.ID))
			// it may be that this repair is already "running" actively on other reaper instances
			// nonetheless we need to make it actively running on this reaper instance as well
			// so to help in running the queued segments
			if _, err := m.startRepairRunLocked(ctx, repairRun); err != nil {
				return err
			}
		}
	}
	return nil
}

// Java: RepairManager.abortAllRunningSegmentsInKnownPausedRepairRuns
func (m *RepairManager) abortAllRunningSegmentsInKnownPausedRepairRuns(ctx context.Context, pausedRepairRuns []core.RepairRun) error {
	m.repairRunnersMu.Lock()
	defer m.repairRunnersMu.Unlock()
	for _, pausedRepairRun := range pausedRepairRuns {
		if _, ok := m.repairRunners[pausedRepairRun.ID]; !ok {
			continue
		}
		// Abort all running and started segments for paused repair runs
		runningSegments, startedSegments, err := m.runningAndStartedSegments(ctx, pausedRepairRun.ID)
		if err != nil {
			return err
		}
		if err := m.abortSegments(ctx, runningSegments, pausedRepairRun); err != nil {
			return err
		}
		if err := m.abortSegments(ctx, startedSegments, pausedRepairRun); err != nil {
			return err
		}
	}
	return nil
}

// Java: RepairManager.resumeUnknownPausedRepairRuns
func (m *RepairManager) resumeUnknownPausedRepairRuns(ctx context.Context, pausedRepairRuns []core.RepairRun) error {
	m.repairRunnersMu.Lock()
	defer m.repairRunnersMu.Unlock()
	for _, pausedRepairRun := range pausedRepairRuns {
		if _, ok := m.repairRunners[pausedRepairRun.ID]; ok {
			continue
		}
		// add "paused" repair run to this reaper instance, so it can be visualized in UI
		if err := m.startRunnerLocked(ctx, pausedRepairRun); err != nil {
			return err
		}
	}
	return nil
}

// Java: RepairManager.abortSegmentsWithNoLeader
func (m *RepairManager) abortSegmentsWithNoLeader(ctx context.Context, repairRun core.RepairRun, runningSegments []core.RepairSegment) error {
	repairUnit, err := m.appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, repairRun.RepairUnitID)
	if err != nil {
		return err
	}
	if repairUnitIsNonSubrangeIncremental(repairUnit) {
		return m.abortSegmentsWithNoLeaderIncremental(ctx, repairRun, runningSegments)
	}
	return m.abortSegmentsWithNoLeaderNonIncremental(ctx, repairRun, runningSegments)
}

// Java: RepairManager.repairUnitIsNonSubrangeIncremental
func repairUnitIsNonSubrangeIncremental(repairUnit core.RepairUnit) bool {
	return repairUnit.IncrementalRepair && !repairUnit.SubrangeIncrementalRepair
}

func segmentIDs(segments []core.RepairSegment) []core.UUID {
	ids := make([]core.UUID, len(segments))
	for i, s := range segments {
		ids[i] = s.ID
	}
	return ids
}

// Java: RepairManager.abortSegmentsWithNoLeaderIncremental
func (m *RepairManager) abortSegmentsWithNoLeaderIncremental(ctx context.Context, repairRun core.RepairRun, runningSegments []core.RepairSegment) error {
	log := logging.For(repairManagerLogger)
	log.Debug(fmt.Sprintf("Checking leadership on the following segments : %s", javaList(segmentIDs(runningSegments))))
	m.repairRunnersMu.Lock()
	defer m.repairRunnersMu.Unlock()
	// dropped: distributed-only (context.storage instanceof IDistributedStorage ||)
	if _, ok := m.repairRunners[repairRun.ID]; ok {
		return nil
	}
	// When multiple Reapers are in use, we can get stuck segments when one instance is rebooted
	// Any segment in RUNNING or STARTED state but with no leader should be killed
	// dropped: distributed-only (getLeaders): the leader list is empty, every segment is orphaned.
	orphanedSegments := runningSegments
	log.Debug(fmt.Sprintf("No leader on the following segments : %s", javaList(segmentIDs(orphanedSegments))))
	return m.abortSegments(ctx, orphanedSegments, repairRun)
}

// Java: RepairManager.abortSegmentsWithNoLeaderNonIncremental
func (m *RepairManager) abortSegmentsWithNoLeaderNonIncremental(ctx context.Context, repairRun core.RepairRun, runningSegments []core.RepairSegment) error {
	log := logging.For(repairManagerLogger)
	log.Debug(fmt.Sprintf("Checking leadership on the following segments : %s", javaList(segmentIDs(runningSegments))))
	m.repairRunnersMu.Lock()
	defer m.repairRunnersMu.Unlock()
	// dropped: distributed-only (context.storage instanceof IDistributedStorage ||)
	if _, ok := m.repairRunners[repairRun.ID]; ok {
		return nil
	}
	// When multiple Reapers are in use, we can get stuck segments when one instance is rebooted
	// Any segment in RUNNING or STARTED state but with no leader should be killed
	leaders, err := m.appCtx.Storage.GetLockedSegmentsForRun(ctx, repairRun.ID)
	if err != nil {
		return err
	}
	var orphanedSegments []core.RepairSegment
	for _, segment := range runningSegments {
		if !slices.Contains(leaders, segment.ID) {
			orphanedSegments = append(orphanedSegments, segment)
		}
	}
	log.Debug(fmt.Sprintf("No leader on the following segments : %s", javaList(segmentIDs(orphanedSegments))))
	return m.abortSegments(ctx, orphanedSegments, repairRun)
}

// AbortSegment puts segment segmentID of run runID back to NOT_STARTED and returns it as stored.
//
// Java: RepairManager.abortSegment
func (m *RepairManager) AbortSegment(ctx context.Context, runID, segmentID core.UUID) (core.RepairSegment, error) {
	segmentDao := m.appCtx.Storage.RepairSegmentDao()
	segment, ok, err := segmentDao.GetRepairSegment(ctx, runID, segmentID)
	if err != nil {
		return core.RepairSegment{}, err
	}
	if !ok {
		return core.RepairSegment{}, &core.ReaperError{Message: "No value present"} // Java: Optional.get()
	}
	if segment.CoordinatorHost == "" || segment.State == core.SegmentStateDone {
		// Java reads the unit for the leader election id; a missing unit is still an error there.
		if _, err := m.appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, segment.RepairUnitID); err != nil {
			return core.RepairSegment{}, err
		}
		// dropped: distributed-only (leaderElectionId, takeLead || renewLead, releaseLead): a
		// single instance always takes the lead.
		if err := postponeSegment(ctx, m.appCtx, segment); err != nil {
			return core.RepairSegment{}, err
		}
	} else {
		run, ok, err := m.repairRunDao.GetRepairRun(ctx, runID)
		if err != nil {
			return core.RepairSegment{}, err
		}
		if !ok {
			return core.RepairSegment{}, &core.ReaperError{Message: "No value present"} // Java: Optional.get()
		}
		if err := m.abortSegments(ctx, []core.RepairSegment{segment}, run); err != nil {
			return core.RepairSegment{}, err
		}
	}
	segment, ok, err = segmentDao.GetRepairSegment(ctx, runID, segmentID)
	if err != nil {
		return core.RepairSegment{}, err
	}
	if !ok {
		return core.RepairSegment{}, &core.ReaperError{Message: "No value present"} // Java: Optional.get()
	}
	// dropped: distributed-only (catch AssertionError → "lead is already taken on ...")
	return segment, nil
}

// abortSegments puts runningSegments back to NOT_STARTED.
//
// Java: RepairManager.abortSegments
func (m *RepairManager) abortSegments(ctx context.Context, runningSegments []core.RepairSegment, repairRun core.RepairRun) error {
	// Java reads the unit and does not use it; a missing unit is still an error there.
	if _, err := m.appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, repairRun.RepairUnitID); err != nil {
		return err
	}
	for _, segment := range runningSegments {
		logging.For(repairManagerLogger).Debug(fmt.Sprintf("Trying to abort stuck segment %s in repair run %s", segment.ID, repairRun.ID))
		if err := postponeSegment(ctx, m.appCtx, segment); err != nil {
			return err
		}
	}
	return nil
}

// StartRepairRun starts or resumes runToBeStarted according to its state and returns the run as
// stored.
//
// Java: RepairManager.startRepairRun
func (m *RepairManager) StartRepairRun(ctx context.Context, runToBeStarted core.RepairRun) (core.RepairRun, error) {
	return m.startRepairRunWith(ctx, runToBeStarted, m.startRunner)
}

// startRepairRunLocked is StartRepairRun for callers holding repairRunnersMu.
func (m *RepairManager) startRepairRunLocked(ctx context.Context, runToBeStarted core.RepairRun) (core.RepairRun, error) {
	return m.startRepairRunWith(ctx, runToBeStarted, m.startRunnerLocked)
}

// updateRepairRun stores run; Java's false answer is a *core.ReaperError.
func (m *RepairManager) updateRepairRun(ctx context.Context, run core.RepairRun) error {
	return updateRunWith(ctx, m.repairRunDao.UpdateRepairRun, run)
}

func updateRunWith(ctx context.Context, update func(context.Context, core.RepairRun) (bool, error), run core.RepairRun) error {
	ok, err := update(ctx, run)
	if err != nil {
		return err
	}
	if !ok {
		return &core.ReaperError{Message: fmt.Sprintf("failed updating repair run %s", run.ID)}
	}
	return nil
}

func (m *RepairManager) startRepairRunWith(ctx context.Context, runToBeStarted core.RepairRun,
	startRunner func(context.Context, core.RepairRun) error) (core.RepairRun, error) {
	// dropped: assert null != executor (no executor)
	runID := runToBeStarted.ID
	logging.For(repairManagerLogger).Info(fmt.Sprintf("Starting a run with id #%s with current state '%s'", runID, runToBeStarted.RunState))
	var b core.RepairRunBuilder
	switch runToBeStarted.RunState {
	case core.RunStateNotStarted:
		b = runToBeStarted.With().WithRunState(core.RunStateRunning).WithStartTime(m.appCtx.Clock.Now())
	case core.RunStatePaused:
		b = runToBeStarted.With().WithRunState(core.RunStateRunning).WithPauseTime(time.Time{})
	case core.RunStateRunning:
		logging.For(repairManagerLogger).Info(fmt.Sprintf("re-trigger a running run after restart, with id %s", runID))
		return runToBeStarted, startRunner(ctx, runToBeStarted)
	case core.RunStateError:
		b = runToBeStarted.With().WithRunState(core.RunStateRunning).WithEndTime(time.Time{})
	default:
		return core.RepairRun{}, &core.ReaperError{Message: fmt.Sprintf("cannot start run with state: %s", runToBeStarted.RunState)}
	}
	updatedRun, err := b.Build(runID)
	if err != nil {
		return core.RepairRun{}, err
	}
	if err := m.updateRepairRun(ctx, updatedRun); err != nil {
		return core.RepairRun{}, err
	}
	if runToBeStarted.RunState != core.RunStatePaused {
		if err := startRunner(ctx, updatedRun); err != nil {
			return core.RepairRun{}, err
		}
	}
	return updatedRun, nil
}

// UpdateRepairRunIntensity stores repairRun with intensity and returns it.
//
// Java: RepairManager.updateRepairRunIntensity
func (m *RepairManager) UpdateRepairRunIntensity(ctx context.Context, repairRun core.RepairRun, intensity float64) (core.RepairRun, error) {
	updatedRun, err := repairRun.With().WithIntensity(intensity).Build(repairRun.ID)
	if err != nil {
		return core.RepairRun{}, err
	}
	// Java: updateRepairRun(run, Optional.of(false))
	if err := updateRunWith(ctx, m.repairRunDao.UpdateRepairRunKeepingState, updatedRun); err != nil {
		return core.RepairRun{}, err
	}
	return updatedRun, nil
}

// startRunner creates a RepairRunner for run, registers it and runs it.
//
// Java: RepairManager.startRunner
func (m *RepairManager) startRunner(ctx context.Context, run core.RepairRun) error {
	m.repairRunnersMu.Lock()
	defer m.repairRunnersMu.Unlock()
	return m.startRunnerLocked(ctx, run)
}

// startRunnerLocked is startRunner for callers holding repairRunnersMu. A second runner for the
// same run is an *IllegalStateError (Java's Preconditions.checkState). A runner that can't be
// created is logged at Warn and not registered. After Close the runner is registered but not run,
// and ErrRepairManagerClosed is returned (Java: RejectedExecutionException from submit).
func (m *RepairManager) startRunnerLocked(ctx context.Context, run core.RepairRun) error {
	if _, ok := m.repairRunners[run.ID]; ok {
		return &IllegalStateError{Message: fmt.Sprintf(
			"there is already a repair runner for run with id %s. This should not happen.", run.ID)}
	}
	logging.For(repairManagerLogger).Debug(fmt.Sprintf("scheduling repair for repair run #%s", run.ID))
	newRunner, err := NewRepairRunner(ctx, m.appCtx, run.ID, m.clusterFacade, m.repairRunDao)
	if err != nil {
		logging.For(repairManagerLogger).Warn(fmt.Sprintf("Failed to schedule repair for repair run #%s", run.ID), "error", err)
		return nil
	}
	m.repairRunners[run.ID] = newRunner
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrRepairManagerClosed
	}
	m.startTrackedLocked(newRunner.Run)
	return nil
}

// CountRepairRunnersForCluster returns the number of registered runners of clusterName.
//
// Java: RepairManager.countRepairRunnersForCluster
func (m *RepairManager) CountRepairRunnersForCluster(clusterName string) int {
	count := 0
	for _, runner := range m.repairRunnersSnapshot() {
		if runner.GetClusterName() == clusterName {
			count++
		}
	}
	return count
}

// PauseRepairRun marks runToBePaused PAUSED.
//
// Java: RepairManager.pauseRepairRun
func (m *RepairManager) PauseRepairRun(ctx context.Context, runToBePaused core.RepairRun) (core.RepairRun, error) {
	updatedRun, err := runToBePaused.With().
		WithRunState(core.RunStatePaused).
		WithPauseTime(m.appCtx.Clock.Now()).
		Build(runToBePaused.ID)
	if err != nil {
		return core.RepairRun{}, err
	}
	if err := m.updateRepairRun(ctx, updatedRun); err != nil {
		return core.RepairRun{}, err
	}
	return updatedRun, nil
}

// AbortRepairRun marks runToBeAborted ABORTED and counts it.
//
// Java: RepairManager.abortRepairRun
func (m *RepairManager) AbortRepairRun(ctx context.Context, runToBeAborted core.RepairRun) (core.RepairRun, error) {
	updatedRun, err := runToBeAborted.With().
		WithRunState(core.RunStateAborted).
		WithEndTime(m.appCtx.Clock.Now()).
		Build(runToBeAborted.ID)
	if err != nil {
		return core.RepairRun{}, err
	}
	if err := m.updateRepairRun(ctx, updatedRun); err != nil {
		return core.RepairRun{}, err
	}
	m.appCtx.Metrics.Counter(metrics.Name(repairManagerClass, "repairDone", core.RunStateAborted.String())).Inc()
	return updatedRun, nil
}

// Close cancels the running goroutines, drops the armed retries without running them, and
// waits for the goroutines to return, at most closeTimeout. Later scheduleRetry and
// submitSegment calls do nothing. Close may be called more than once.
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
	// No wg.Add can follow: startTrackedLocked runs under m.mu with closed false.
	m.waitOnce.Do(func() {
		go func() {
			m.wg.Wait()
			close(m.waitDone)
		}()
	})
	timer := time.NewTimer(m.closeTimeout)
	defer timer.Stop()
	select {
	case <-m.waitDone:
	case <-timer.C:
		logging.For(repairManagerLogger).Warn(fmt.Sprintf("Repair manager stopped waiting for its goroutines after %s", m.closeTimeout))
	}
}
