package service

// RepairRunner, parts 1 (RGO-25: construction, metrics, run(), the parallel-repairs cap, start,
// end state, retry on error, adaptive tuning, last event and cleanup) and 2 (RGO-26: segment
// selection, node readiness, segment submission). Part 3 (RGO-27, topology recovery) is in
// repair_runner_topology.go, except failRepairDueToOutdatedSegment and updateRunSegmentCount.
//
// Java member                          | Go member                         | Notes
// LOG                                  | logging.For(repairRunnerLogger)   | Same message texts; the exception goes in an "error" attribute.
// METRICS_GRABBER_EXECUTOR             | (none)                            | Removed by the concurrency-caps decision: one goroutine per node in nodesReadyForNewRepair.
// PERCENT_EXTENDED_THRESHOLD, MIN_SEGMENTS_PER_NODE_REDUCTION, SEGMENT_DURATION_FOR_REDUCTION_THRESHOLD | same, lower camel case |
// context, clusterFacade, repairRunService, repairRunId, clusterName | appCtx, clusterFacade, repairRunService, repairRunID, clusterName |
// metricNameForMillisSinceLastRepair(PerKeyspace) | same                   |
// cluster, repairUnit, repairRunDao    | same                              |
// repairProgress, segmentsDone, segmentsTotal (float) | same (atomic.Uint32) | float32 bits: the gauges read them from other goroutines.
// localEndpointRanges                  | localEndpointRanges               | SIDECAR only. Not used for non-subrange incremental repair (deviation: nextFreeSegmentsOfLocalNode).
// isRunning (AtomicBoolean)            | isRunning (atomic.Bool)           |
// synchronized (this)                  | mu                                | Not reentrant: UpdateLastEvent must not be called holding it.
// (the thread running run())           | cancelRun                         | killAndCleanupRunner cancels the current Run's context (Java interrupts its thread).
// <init>, create                       | newRepairRunnerWithService, NewRepairRunner |
// okToRepairSegment, getClusterName, isRunning, getRepairRunId, getCluster | okToRepairSegment, GetClusterName, IsRunning, GetRepairRunID, GetCluster |
// registerMetric, metricName (2)       | registerMetric, metricName, metricNameForCluster |
// run                                  | Run, runTry                       | runTry is the try block; its error or panic takes the catch branch.
// getRunningRepairRunIds, isAllowedToRun, start, updateClusterNodeList | same |
// endRepairRun, maybeScheduleRetryOnError, maybeAdaptRepairSchedule, tuneAdaptiveRepair | same |
// reduceSegmentsPerNodeToScheduleForUnit, raiseTimeoutOfUnit, addSegmentsPerNodeToScheduleForUnit, getScheduleForRun | same |
// updateRunSegmentCount                | updateRunSegmentCount             | Ported here: endRepairRun needs it.
// handleResult, updateLastEvent, killAndCleanupRunner, updateScheduleMetricsIfScheduled | handleResult, UpdateLastEvent, killAndCleanupRunner, updateScheduleMetricsIfScheduled | UpdateLastEvent writes only last_event (deviation, decision 2026-12-16: the lost-abort race).
// (Thread.currentThread().setName)     | (none)                            | Logs carry repairRun and cluster attributes instead.
// startNextSegment, getNodeMetrics, nodesReadyForNewRepair, getNodesInvolvedInSegment, repairSegment | same | getNodeMetrics returns (node, func); its error is Java's absent result.
// failRepairDueToOutdatedSegment, filterPotentialCoordinatorsByDatacenters, getNodeDatacenterPair, fixMissingRepairRunTables | same |
// detectAndHandleTopologyChange and the rest of part 3 | repair_runner_topology.go | Its own port table.
// (Futures.addCallback → handleResult) | RepairManager.onSegmentDone       |
// (ThreadLocalRandom sleep in repairSegment) | incrementalCoordinatorSleep  | Package variable so tests can zero it.
// RepairRunService (field type)        | repairRunServiceForRunner         | Interface: Java's test constructor takes a mock.
//
// Storage errors (Java's unchecked exceptions) are returned and reach Run's catch branch.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// repairRunnerLogger is the Java logger name of the code ported from RepairRunner.
const repairRunnerLogger = "io.cassandrareaper.service.RepairRunner"

// repairRunnerClass is the Java class name RepairRunner's metric names start with.
const repairRunnerClass = "io.cassandrareaper.service.RepairRunner"

// repairManagerClass is the Java class name of the repairDone counters.
const repairManagerClass = "io.cassandrareaper.service.RepairManager"

const (
	// Threshold over which adaptive schedules will get tuned for more segments.
	percentExtendedThreshold = 20
	// Minimun number of segments per nodes for adaptive schedule auto-tune.
	minSegmentsPerNodeReduction = 16
	// Segment duration under which adaptive schedules will get a reduction in segments per node.
	segmentDurationForReductionThreshold = 5
)

// RepairRunner drives one repair run: each Run call does one step of it and asks the
// RepairManager to run it again later.
//
// Java: RepairRunner
type RepairRunner struct {
	appCtx                                        *AppContext
	clusterFacade                                 ClusterFacade
	repairRunService                              repairRunServiceForRunner
	repairRunID                                   core.UUID
	clusterName                                   string
	metricNameForMillisSinceLastRepairPerKeyspace string
	metricNameForMillisSinceLastRepair            string
	cluster                                       core.Cluster
	repairProgress                                atomic.Uint32    // float32 bits
	segmentsDone                                  atomic.Uint32    // float32 bits
	segmentsTotal                                 atomic.Uint32    // float32 bits
	localEndpointRanges                           []core.RingRange // what the local node replicates; SIDECAR only
	repairUnit                                    core.RepairUnit
	isRunning                                     atomic.Bool
	repairRunDao                                  storage.RepairRunDAO

	// mu is Java's synchronized (this). Not reentrant.
	mu sync.Mutex

	cancelMu  sync.Mutex
	cancelRun context.CancelFunc
}

var _ segmentRunnerParent = (*RepairRunner)(nil)

// repairRunServiceForRunner is what RepairRunner calls on RepairRunService; Java's test
// constructor takes a mock RepairRunService.
type repairRunServiceForRunner interface {
	getDCsByNodeForRepairSegment(ctx context.Context, cluster core.Cluster, segment core.Segment, keyspace string,
		unit core.RepairUnit) (map[string]string, error)
}

var _ repairRunServiceForRunner = (*RepairRunService)(nil)

// incrementalCoordinatorSleep is the random sleep of repairSegment's incremental branch, Java's
// ThreadLocalRandom.current().nextInt(10, 100) * 100 ms. Tests replace it.
var incrementalCoordinatorSleep = func() time.Duration {
	return time.Duration(10+rand.IntN(90)) * 100 * time.Millisecond //nolint:gosec // G404: random sleep that spreads coordinators, not a secret
}

func loadFloat32(a *atomic.Uint32) float32     { return math.Float32frombits(a.Load()) }
func storeFloat32(a *atomic.Uint32, v float32) { a.Store(math.Float32bits(v)) }

// NewRepairRunner returns a runner for the stored run repairRunID.
//
// Java: RepairRunner.create
func NewRepairRunner(ctx context.Context, appCtx *AppContext, repairRunID core.UUID, clusterFacade ClusterFacade,
	repairRunDao storage.RepairRunDAO) (*RepairRunner, error) {
	return newRepairRunnerWithService(ctx, appCtx, repairRunID, clusterFacade, repairRunDao,
		NewRepairRunService(appCtx, repairRunDao))
}

// newRepairRunnerWithService reads the run, its cluster and unit, and registers the progress
// gauges.
//
// Java: RepairRunner.<init>(AppContext, UUID, ClusterFacade, IRepairRunDao, RepairRunService)
func newRepairRunnerWithService(ctx context.Context, appCtx *AppContext, repairRunID core.UUID,
	clusterFacade ClusterFacade, repairRunDao storage.RepairRunDAO, repairRunService repairRunServiceForRunner) (*RepairRunner, error) {
	logging.For(repairRunnerLogger).Debug(fmt.Sprintf("Creating RepairRunner for run with ID %s", repairRunID))
	r := &RepairRunner{
		appCtx:           appCtx,
		clusterFacade:    clusterFacade,
		repairRunService: repairRunService,
		repairRunID:      repairRunID,
	}
	repairRun, ok, err := repairRunDao.GetRepairRun(ctx, repairRunID)
	if err != nil {
		return nil, err
	}
	if !ok {
		// Java: assert repairRun.isPresent()
		return nil, &core.ReaperError{Message: fmt.Sprintf("No RepairRun with ID %s found from storage", repairRunID)}
	}
	r.isRunning.Store(repairRun.RunState == core.RunStateRunning)
	if r.cluster, err = appCtx.Storage.ClusterDao().GetCluster(ctx, repairRun.ClusterName); err != nil {
		return nil, err
	}
	if r.repairUnit, err = appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, repairRun.RepairUnitID); err != nil {
		return nil, err
	}
	r.clusterName = r.cluster.Name
	r.repairRunDao = repairRunDao

	if appCtx.Config.DatacenterAvailability == config.DatacenterAvailabilitySidecar {
		if r.localEndpointRanges, err = clusterFacade.GetRangesForLocalEndpoint(ctx, r.cluster, r.repairUnit.KeyspaceName); err != nil {
			return nil, err
		}
	}

	repairUnitClusterName := r.repairUnit.ClusterName
	repairUnitKeyspaceName := r.repairUnit.KeyspaceName

	// below four metric names are duplicated, so monitoring systems can follow per cluster or per
	// cluster and keyspace
	metricNameForRepairProgressPerKeyspace := metricName("repairProgress", repairUnitClusterName,
		repairUnitKeyspaceName, repairRun.RepairUnitID)
	metricNameForRepairProgress := metricNameForCluster("repairProgress", repairUnitClusterName, repairRun.RepairUnitID)

	progress := func() float64 { return float64(loadFloat32(&r.repairProgress)) }
	if err := r.registerMetric(metricNameForRepairProgressPerKeyspace, progress); err != nil {
		return nil, err
	}
	if err := r.registerMetric(metricNameForRepairProgress, progress); err != nil {
		return nil, err
	}
	appCtx.Metrics.Ignore(metricNameForRepairProgress)

	r.metricNameForMillisSinceLastRepairPerKeyspace = metricName("millisSinceLastRepair", repairUnitClusterName,
		repairUnitKeyspaceName, repairRun.RepairUnitID)
	r.metricNameForMillisSinceLastRepair = metricNameForCluster("millisSinceLastRepair", repairUnitClusterName,
		repairRun.RepairUnitID)

	metricNameForDoneSegmentsPerKeyspace := metricName("segmentsDone", repairUnitClusterName,
		repairUnitKeyspaceName, repairRun.RepairUnitID)
	metricNameForDoneSegments := metricNameForCluster("segmentsDone", repairUnitClusterName, repairRun.RepairUnitID)

	if err := r.registerMetric(metricNameForDoneSegmentsPerKeyspace,
		func() float64 { return float64(loadFloat32(&r.segmentsDone)) }); err != nil {
		return nil, err
	}
	if err := r.registerMetric(metricNameForDoneSegments,
		func() float64 { return float64(javaInt(loadFloat32(&r.segmentsDone))) }); err != nil {
		return nil, err
	}
	appCtx.Metrics.Ignore(metricNameForDoneSegments)

	metricNameForTotalSegmentsPerKeyspace := metricName("segmentsTotal", repairUnitClusterName,
		repairUnitKeyspaceName, repairRun.RepairUnitID)
	metricNameForTotalSegments := metricNameForCluster("segmentsTotal", repairUnitClusterName, repairRun.RepairUnitID)

	if err := r.registerMetric(metricNameForTotalSegmentsPerKeyspace,
		func() float64 { return float64(javaInt(loadFloat32(&r.segmentsTotal))) }); err != nil {
		return nil, err
	}
	if err := r.registerMetric(metricNameForTotalSegments,
		func() float64 { return float64(loadFloat32(&r.segmentsTotal)) }); err != nil {
		return nil, err
	}
	appCtx.Metrics.Ignore(metricNameForTotalSegments)
	return r, nil
}

// javaInt is Java's (int) cast of a float: truncation, NaN to 0, saturating at the int range.
func javaInt(f float32) int32 {
	if f != f {
		return 0
	}
	return int32(max(math.MinInt32, min(math.MaxInt32, float64(f))))
}

// Java: RepairRunner.okToRepairSegment
func okToRepairSegment(allHostsChecked, allLocalDcHostsChecked bool, dcAvailability config.DatacenterAvailability) bool {
	return allHostsChecked ||
		(allLocalDcHostsChecked && config.DatacenterAvailabilityLocal == dcAvailability)
}

// GetClusterName returns the name of the run's cluster.
//
// Java: RepairRunner.getClusterName
func (r *RepairRunner) GetClusterName() string { return r.clusterName }

// registerMetric registers gauge under metricName, replacing any metric of that name.
//
// Java: RepairRunner.registerMetric
func (r *RepairRunner) registerMetric(metricName string, gauge func() float64) error {
	r.appCtx.Metrics.Remove(metricName)
	return r.appCtx.Metrics.Gauge(metricName, gauge)
}

// IsRunning reports whether the run was RUNNING when last read.
//
// Java: RepairRunner.isRunning
func (r *RepairRunner) IsRunning() bool { return r.isRunning.Load() }

// GetRepairRunID returns the run's id.
//
// Java: RepairRunner.getRepairRunId
func (r *RepairRunner) GetRepairRunID() core.UUID { return r.repairRunID }

// setCancelRun records the cancel func of the current Run, nil when none runs.
func (r *RepairRunner) setCancelRun(cancel context.CancelFunc) {
	r.cancelMu.Lock()
	defer r.cancelMu.Unlock()
	r.cancelRun = cancel
}

// Run starts or resumes the run: it does one step according to the run's state.
//
// Java: RepairRunner.run
func (r *RepairRunner) Run(ctx context.Context) {
	runCtx, cancel := context.WithCancel(ctx)
	r.setCancelRun(cancel)
	defer func() {
		r.setCancelRun(nil)
		cancel()
	}()
	log := logging.For(repairRunnerLogger).With("repairRun", r.repairRunID.String(), "cluster", r.clusterName)
	currentRunners := r.appCtx.RepairManager.repairRunnersSnapshot()
	// We only want the repair runners that are in RUNNING state for the same cluster
	repairRunIDs := getRunningRepairRunIds(currentRunners, r.clusterName)

	if err := r.runTry(runCtx, log, repairRunIDs); err != nil {
		log.Error("RepairRun FAILURE, scheduling retry", "error", err)
		r.appCtx.RepairManager.scheduleRetry(r)
	}
	// Adding this here to catch a deadlock
	log.Debug(fmt.Sprintf("run() exiting for repair run #%s", r.repairRunID))
}

// runTry is the try block of Java's run(). A panic is returned as an error, as Java's catch
// takes every RuntimeException.
func (r *RepairRunner) runTry(ctx context.Context, log *slog.Logger, repairRunIDs []core.UUID) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	repairRun, ok, err := r.repairRunDao.GetRepairRun(ctx, r.repairRunID)
	if err != nil {
		return err
	}
	if !ok || repairRun.RunState.IsTerminated() {
		// this might happen if a run is deleted while paused etc.
		log.Warn(fmt.Sprintf("RepairRun \"%s\" does not exist. Killing RepairRunner for this run instance.", r.repairRunID))
		r.killAndCleanupRunner()
		return nil
	}

	state := repairRun.RunState
	r.isRunning.Store(repairRun.RunState == core.RunStateRunning)
	log.Debug(fmt.Sprintf("run() called for repair run #%s with run state %s", r.repairRunID, state))
	switch state {
	case core.RunStateNotStarted:
		return r.start(ctx)
	case core.RunStateRunning:
		// The number of parallel repairs is bounded to avoid overwhelming nodes.
		// Only the oldest repairs can run if we're over the max limit.
		if r.isAllowedToRun(repairRunIDs, r.repairRunID) {
			if err := r.startNextSegment(ctx); err != nil {
				return err
			}
			// startNextSegment may have ended the repair: endRepairRun's killAndCleanupRunner
			// cancels ctx (Java interrupts this thread, which does not stop the refresh below).
			// A killed runner has nothing left to refresh for, and refreshing with the cancelled
			// ctx failed with "context canceled": a FAILURE log and a retry of a finished run.
			if ctx.Err() != nil {
				return nil
			}
			// We're updating the node list of the cluster at the start of each new run.
			// Helps keeping up with topology changes.
			return r.updateClusterNodeList(ctx)
		}
		// There are too many concurrent repairs already and this one hasn't got priority.
		log.Info(fmt.Sprintf("Maximum number of concurrent repairs reached. Repair %s will resume later.", r.repairRunID))
		pairs := make([]string, len(repairRunIDs))
		for i, id := range repairRunIDs {
			pairs[i] = fmt.Sprintf("(%s,%d)", id, id.UnixTimestamp())
		}
		log.Info(fmt.Sprintf("Current active repair runners: [%s]", strings.Join(pairs, ", ")))
		r.appCtx.RepairManager.scheduleRetry(r)
	case core.RunStatePaused:
		r.appCtx.RepairManager.scheduleRetry(r)
	default:
		return &IllegalStateError{Message: fmt.Sprintf("un-known/implemented state %s", state)}
	}
	return nil
}

// Java: RepairRunner.getRunningRepairRunIds
func getRunningRepairRunIds(currentRunners map[core.UUID]*RepairRunner, currentClusterName string) []core.UUID {
	ids := []core.UUID{}
	for id, runner := range currentRunners {
		if runner.IsRunning() && runner.GetClusterName() == currentClusterName {
			ids = append(ids, id)
		}
	}
	return ids
}

// isAllowedToRun reports whether currentID is among the MaxParallelRepairs oldest running
// ids. It sorts a copy, stably, by millisecond timestamp.
//
// Deviation: with fewer ids than MaxParallelRepairs and currentID not among them, Java indexes
// past the list and its IndexOutOfBoundsException makes run() log "FAILURE, scheduling retry".
// Go stops at the end of the list and returns false: the run is retried the same way, logged
// at Info as "Maximum number of concurrent repairs reached".
//
// Java: RepairRunner.isAllowedToRun
func (r *RepairRunner) isAllowedToRun(runningRepairRunIds []core.UUID, currentID core.UUID) bool {
	log := logging.For(repairRunnerLogger)
	sorted := slices.Clone(runningRepairRunIds)
	slices.SortStableFunc(sorted, func(id1, id2 core.UUID) int {
		return cmp.Compare(id1.UnixTimestamp(), id2.UnixTimestamp())
	})
	for i := range min(r.appCtx.Config.MaxParallelRepairs, len(sorted)) {
		log.Debug(fmt.Sprintf("Repair run #%s is in the list of running repair runs in position %d", sorted[i], i))
		if sorted[i] == currentID {
			log.Debug(fmt.Sprintf("Repair run #%s is allowed to run", currentID))
			return true
		}
	}
	log.Debug(fmt.Sprintf("Repair run #%s is not allowed to run", currentID))
	return false
}

// start marks the run RUNNING, then starts its first segment.
//
// Java: RepairRunner.start
func (r *RepairRunner) start(ctx context.Context) error {
	logging.For(repairRunnerLogger).Info(fmt.Sprintf("Repairs for repair run #%s starting", r.repairRunID))
	if err := r.markRunning(ctx); err != nil {
		return err
	}
	return r.startNextSegment(ctx)
}

// markRunning is the synchronized block of start.
func (r *RepairRunner) markRunning(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	repairRun, ok, err := r.repairRunDao.GetRepairRun(ctx, r.repairRunID)
	if err != nil {
		return err
	}
	if !ok {
		return &core.ReaperError{Message: "No value present"} // Java: Optional.get()
	}
	running, err := repairRun.With().
		WithRunState(core.RunStateRunning).
		WithStartTime(r.appCtx.Clock.Now()).
		Build(repairRun.ID)
	if err != nil {
		return err
	}
	_, err = r.repairRunDao.UpdateRepairRun(ctx, running)
	return err
}

// updateClusterNodeList updates the seed list stored for the cluster being repaired.
//
// Java: RepairRunner.updateClusterNodeList
func (r *RepairRunner) updateClusterNodeList(ctx context.Context) error {
	live, err := r.clusterFacade.GetLiveNodes(ctx, r.cluster)
	if err != nil {
		return err
	}
	liveNodes := map[string]bool{}
	for _, n := range live {
		liveNodes[n] = true
	}
	cluster, err := r.appCtx.Storage.ClusterDao().GetCluster(ctx, r.clusterName)
	if err != nil {
		return err
	}
	seeds := map[string]bool{}
	for _, n := range cluster.SeedHosts {
		seeds[n] = true
	}
	// Note that the seed hosts only get updated if enableDynamicSeedList is true. This is
	// consistent with the logic in ClusterResource.findClusterWithSeedHost.
	if r.appCtx.Config.EnableDynamicSeedList && !mapsEqual(seeds, liveNodes) && len(liveNodes) > 0 {
		// Updating storage only if the seed lists has changed
		logging.For(repairRunnerLogger).Info(fmt.Sprintf(
			"Updating the seed list for cluster %s as topology changed since the last repair.", r.clusterName))
		updated, err := cluster.With().WithSeedHosts(live).Build()
		if err != nil {
			return err
		}
		_, err = r.appCtx.Storage.ClusterDao().UpdateCluster(ctx, updated)
		return err
	}
	return nil
}

func mapsEqual(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}

// endRepairRun marks the run DONE, publishes the time since the last repair, tunes an adaptive
// schedule, tells the SchedulingManager, and unregisters the runner.
//
// Java: RepairRunner.endRepairRun
func (r *RepairRunner) endRepairRun(ctx context.Context) error {
	logging.For(repairRunnerLogger).Info(fmt.Sprintf("Repairs for repair run #%s done", r.repairRunID))
	r.mu.Lock()
	defer r.mu.Unlock()
	// if the segment has been removed ignore. should only happen in tests on backends that delete
	// repair segments.
	if _, ok, err := r.repairRunDao.GetRepairRun(ctx, r.repairRunID); err != nil || !ok {
		return err
	}
	defer r.killAndCleanupRunner() // Java: finally
	repairRunCompleted := r.appCtx.Clock.Now()

	// Recompute the segment count before marking DONE so that any topology-change recovery
	// that ran during this repair (and may have been clobbered by a racing stale-copy write
	// from a concurrent pause/intensity update on another Reaper instance) is reflected in
	// the final DONE row.  updateRunSegmentCount() re-reads from the segment DAO, so it is
	// safe to call unconditionally; it is a no-op when the count is already correct.
	if err := r.updateRunSegmentCount(ctx); err != nil {
		return err
	}
	// Re-read after the count update so the DONE write carries the fresh value.
	repairRun, ok, err := r.repairRunDao.GetRepairRun(ctx, r.repairRunID)
	if err != nil || !ok {
		return err
	}

	done, err := repairRun.With().
		WithRunState(core.RunStateDone).
		WithEndTime(repairRunCompleted).
		WithLastEvent("All done").
		Build(repairRun.ID)
	if err != nil {
		return err
	}
	if _, err := r.repairRunDao.UpdateRepairRun(ctx, done); err != nil {
		return err
	}

	reg := r.appCtx.Metrics
	reg.Remove(r.metricNameForMillisSinceLastRepairPerKeyspace)
	reg.Remove(r.metricNameForMillisSinceLastRepair)
	reg.Unignore(r.metricNameForMillisSinceLastRepair)

	millisSince := func() float64 {
		return float64(r.appCtx.Clock.Now().UnixMilli() - repairRunCompleted.UnixMilli())
	}
	if err := reg.Gauge(r.metricNameForMillisSinceLastRepairPerKeyspace, millisSince); err != nil {
		return err
	}
	if err := reg.Gauge(r.metricNameForMillisSinceLastRepair, millisSince); err != nil {
		return err
	}
	reg.Ignore(r.metricNameForMillisSinceLastRepair)
	reg.Counter(metrics.Name(repairManagerClass, "repairDone", core.RunStateDone.String())).Inc()

	// Update schedule metrics if this repair was triggered by a schedule
	r.updateScheduleMetricsIfScheduled(ctx, repairRun, repairRunCompleted)

	if err := r.maybeAdaptRepairSchedule(ctx); err != nil {
		return err
	}
	if r.appCtx.SchedulingManager != nil {
		return r.appCtx.SchedulingManager.MaybeRegisterRepairRunCompleted(ctx, repairRun)
	}
	return nil
}

// schedulesForUnit returns the schedules of the runner's unit: those of its cluster and
// keyspace with its unit id.
func (r *RepairRunner) schedulesForUnit(ctx context.Context) ([]core.RepairSchedule, error) {
	schedulesForKeyspace, err := r.appCtx.Storage.RepairScheduleDao().
		GetRepairSchedulesForClusterAndKeyspace(ctx, r.clusterName, r.repairUnit.KeyspaceName)
	if err != nil {
		return nil, err
	}
	var schedules []core.RepairSchedule
	for _, s := range schedulesForKeyspace {
		if s.RepairUnitID == r.repairUnit.ID {
			schedules = append(schedules, s)
		}
	}
	return schedules, nil
}

// singleScheduleError is the Preconditions.checkArgument failure when n schedules match.
func (r *RepairRunner) singleScheduleError(n int) error {
	return &IllegalArgumentError{Message: fmt.Sprintf(
		"Update for repair run %s and unit %s should impact a single schedule. %d were found",
		r.repairRunID, r.repairUnit.ID, n)}
}

// maybeScheduleRetryOnError brings the unit's schedule forward to now plus the retry delay,
// when scheduleRetryOnError is on and that is sooner than its next activation.
//
// Java: RepairRunner.maybeScheduleRetryOnError
func (r *RepairRunner) maybeScheduleRetryOnError(ctx context.Context) error {
	if !r.appCtx.Config.ScheduleRetryOnError {
		return nil
	}
	// Check if a schedule exists for this keyspace and cluster before rescheduling
	repairSchedules, err := r.schedulesForUnit(ctx)
	if err != nil || len(repairSchedules) == 0 {
		return err
	}
	// Set precondition that only a single schedule should match
	if len(repairSchedules) != 1 {
		return r.singleScheduleError(len(repairSchedules))
	}
	scheduleToTune := repairSchedules[0]

	minuteRetryDelay := int(r.appCtx.Config.ScheduleRetryDelay / time.Minute)
	nextRepairRun := r.appCtx.Clock.Now().Add(time.Duration(minuteRetryDelay) * time.Minute)

	if nextRepairRun.Before(scheduleToTune.NextActivation) {
		logging.For(repairRunnerLogger).Debug(fmt.Sprintf("Scheduling next repair run at %s for repair schedule %s",
			javaDateTime(nextRepairRun), scheduleToTune.ID))
		newSchedule, err := scheduleToTune.With().WithNextActivation(nextRepairRun).Build(scheduleToTune.ID)
		if err != nil {
			return err
		}
		_, err = r.appCtx.Storage.RepairScheduleDao().UpdateRepairSchedule(ctx, newSchedule)
		return err
	}
	return nil
}

// errNoSuchElement is Java's NoSuchElementException from an empty stream's
// max().orElseThrow().
var errNoSuchElement = errors.New("java.util.NoSuchElementException")

// maybeAdaptRepairSchedule tunes segment timeout and number of segments for adaptive
// schedules: it checks that the run was triggered by an adaptive schedule and gathers info on
// the run to apply tunings.
//
// Java: RepairRunner.maybeAdaptRepairSchedule
func (r *RepairRunner) maybeAdaptRepairSchedule(ctx context.Context) error {
	repairRun, ok, err := r.repairRunDao.GetRepairRun(ctx, r.repairRunID)
	if err != nil {
		return err
	}
	if !ok || !repairRun.AdaptiveSchedule {
		return nil
	}
	segments, err := r.appCtx.Storage.RepairSegmentDao().GetSegmentsWithState(ctx, r.repairRunID, core.SegmentStateDone)
	if err != nil {
		return err
	}
	if len(segments) == 0 {
		return errNoSuchElement
	}
	maxSegmentDurationInMins := math.MinInt
	extendedSegments := 0
	for _, segment := range segments {
		// Java: (int) (end millis - start millis) / 60_000, the cast before the division
		d := int(int32(segment.EndTime.UnixMilli()-segment.StartTime.UnixMilli())) / 60_000 //nolint:gosec // G115: Java's (int) cast, which wraps the same way
		maxSegmentDurationInMins = max(maxSegmentDurationInMins, d)
		if segment.FailCount > 0 {
			extendedSegments++
		}
	}
	// Java divides floats, then multiplies by a double.
	percentExtendedSegments := float64(float32(extendedSegments)/float32(repairRun.SegmentCount)) * 100.0
	logging.For(repairRunnerLogger).Info(fmt.Sprintf("extendedSegments = %d, total segments = %d, percent extended = %v",
		extendedSegments, repairRun.SegmentCount, percentExtendedSegments))
	return r.tuneAdaptiveRepair(ctx, percentExtendedSegments, maxSegmentDurationInMins)
}

// Java: RepairRunner.tuneAdaptiveRepair
func (r *RepairRunner) tuneAdaptiveRepair(ctx context.Context, percentExtendedSegments float64, maxSegmentDuration int) error {
	logging.For(repairRunnerLogger).Info(fmt.Sprintf("Percent extended segments: %v", percentExtendedSegments))
	switch {
	case percentExtendedSegments > percentExtendedThreshold:
		// Too many segments were extended, meaning that the number of segments is too low
		return r.addSegmentsPerNodeToScheduleForUnit(ctx)
	case javaLong(percentExtendedSegments) <= percentExtendedThreshold && percentExtendedSegments >= 1:
		// The number of extended segments is moderate and timeout should be extended
		return r.raiseTimeoutOfUnit(ctx)
	case percentExtendedSegments == 0 && maxSegmentDuration < segmentDurationForReductionThreshold:
		// Segments are being executed very fast so segment count could be lowered
		return r.reduceSegmentsPerNodeToScheduleForUnit(ctx)
	}
	return nil
}

// Java: RepairRunner.reduceSegmentsPerNodeToScheduleForUnit
func (r *RepairRunner) reduceSegmentsPerNodeToScheduleForUnit(ctx context.Context) error {
	logging.For(repairRunnerLogger).Debug(fmt.Sprintf("Reducing segments per node for adaptive schedule on repair unit %s", r.repairUnit.ID))
	scheduleToTune, err := r.getScheduleForRun(ctx)
	if err != nil {
		return err
	}

	// Reduce segments by decrements of 10%
	newSegmentCountPerNode := int(math.Max(minSegmentsPerNodeReduction, float64(scheduleToTune.SegmentCountPerNode)/1.1))

	// update schedule with new segment per node value
	return r.updateSegmentCountPerNode(ctx, scheduleToTune, newSegmentCountPerNode)
}

func (r *RepairRunner) updateSegmentCountPerNode(ctx context.Context, scheduleToTune core.RepairSchedule, n int) error {
	newSchedule, err := scheduleToTune.With().WithSegmentCountPerNode(n).Build(scheduleToTune.ID)
	if err != nil {
		return err
	}
	_, err = r.appCtx.Storage.RepairScheduleDao().UpdateRepairSchedule(ctx, newSchedule)
	return err
}

// Java: RepairRunner.raiseTimeoutOfUnit
func (r *RepairRunner) raiseTimeoutOfUnit(ctx context.Context) error {
	// Build updated repair unit
	updatedUnit, err := r.repairUnit.With().WithTimeout(r.repairUnit.Timeout * 2).Build(r.repairUnit.ID)
	if err != nil {
		return err
	}

	// update unit with new timeout
	return r.appCtx.Storage.RepairUnitDao().UpdateRepairUnit(ctx, updatedUnit)
}

// Java: RepairRunner.addSegmentsPerNodeToScheduleForUnit
func (r *RepairRunner) addSegmentsPerNodeToScheduleForUnit(ctx context.Context) error {
	logging.For(repairRunnerLogger).Debug(fmt.Sprintf("Adding segments per node for adaptive schedule on repair unit %s", r.repairUnit.ID))
	scheduleToTune, err := r.getScheduleForRun(ctx)
	if err != nil {
		return err
	}

	// Reduce segments by increments of 20%
	newSegmentCountPerNode := int(math.Max(minSegmentsPerNodeReduction, float64(scheduleToTune.SegmentCountPerNode)*1.2))

	// update schedule with new segment per node value
	return r.updateSegmentCountPerNode(ctx, scheduleToTune, newSegmentCountPerNode)
}

// getScheduleForRun returns the single schedule of the runner's unit; any other count is an
// *IllegalArgumentError.
//
// Java: RepairRunner.getScheduleForRun
func (r *RepairRunner) getScheduleForRun(ctx context.Context) (core.RepairSchedule, error) {
	// find schedule
	schedulesToTune, err := r.schedulesForUnit(ctx)
	if err != nil {
		return core.RepairSchedule{}, err
	}
	// Set precondition that only a single schedule should match
	if len(schedulesToTune) != 1 {
		return core.RepairSchedule{}, r.singleScheduleError(len(schedulesToTune))
	}
	return schedulesToTune[0], nil
}

// updateRunSegmentCount stores the run's actual number of segments when its segment count
// differs.
//
// Java: RepairRunner.updateRunSegmentCount
func (r *RepairRunner) updateRunSegmentCount(ctx context.Context) error {
	log := logging.For(repairRunnerLogger)
	actualCount, err := r.appCtx.Storage.RepairSegmentDao().GetSegmentAmountForRepairRun(ctx, r.repairRunID)
	if err != nil {
		return err
	}
	run, ok, err := r.repairRunDao.GetRepairRun(ctx, r.repairRunID)
	if err != nil {
		return err
	}
	if !ok {
		log.Warn(fmt.Sprintf("Cannot update segment count: repair run %s not found", r.repairRunID))
		return nil
	}
	if run.SegmentCount == actualCount {
		log.Debug(fmt.Sprintf("Repair run %s segment count already correct (%d), no update needed",
			r.repairRunID, actualCount))
		return nil
	}
	log.Info(fmt.Sprintf("Updating repair run %s segment count from %d to %d after topology change recovery",
		r.repairRunID, run.SegmentCount, actualCount))
	updated, err := run.With().WithSegmentCount(actualCount).Build(r.repairRunID)
	if err != nil {
		return err
	}
	_, err = r.repairRunDao.UpdateRepairRun(ctx, updated)
	return err
}

// startNextSegment gets the next segment and repairs it. If there is none, we're done.
//
// The bookkeeping after the segment choice reads storage with context.WithoutCancel(ctx):
// failRepairDueToOutdatedSegment and endRepairRun cancel ctx (Java interrupts the thread), and
// Java's storage calls after that interrupt still run.
//
// Java: RepairRunner.startNextSegment
func (r *RepairRunner) startNextSegment(ctx context.Context) error {
	log := logging.For(repairRunnerLogger)
	segmentDao := r.appCtx.Storage.RepairSegmentDao()
	scheduleRetry := true

	// We want to know whether a repair was started,
	// so that a rescheduling of this runner will happen.
	repairStarted := false

	// We have an empty slot, so let's start new segment runner if possible.
	log.Info("Attempting to run new segment...")
	nextRepairSegments, err := r.nextFreeSegments(ctx)
	if err != nil {
		return err
	}
	// Shuffle the list of segments
	rand.Shuffle(len(nextRepairSegments), func(i, j int) {
		nextRepairSegments[i], nextRepairSegments[j] = nextRepairSegments[j], nextRepairSegments[i]
	})
	log.Debug(fmt.Sprintf("Next repair segments: %d", len(nextRepairSegments)))
	nextRepairSegment, potentialReplicas, err := r.chooseSegmentReadyForRepair(ctx, nextRepairSegments)
	if err != nil {
		return err
	}
	if nextRepairSegment == nil {
		msg := "All nodes are busy or have too many pending compactions for the remaining candidate segments."
		log.Info(msg)
		r.UpdateLastEvent(msg) //nolint:contextcheck // the event is stored even when ctx is cancelled: a Java interrupt does not stop the write
	} else {
		log.Info(fmt.Sprintf("Next segment to run : %s", nextRepairSegment.ID))
		if scheduleRetry, err = r.repairSegment(ctx, nextRepairSegment.ID, nextRepairSegment.TokenRange,
			slices.Sorted(maps.Keys(potentialReplicas))); err != nil {
			return err
		}
		if scheduleRetry {
			total, err := segmentDao.GetSegmentAmountForRepairRun(context.WithoutCancel(ctx), r.repairRunID)
			if err != nil {
				return err
			}
			storeFloat32(&r.segmentsTotal, float32(total))
			repairStarted = true
		}
	}

	bookkeeping := context.WithoutCancel(ctx)
	done, err := segmentDao.GetSegmentAmountForRepairRunWithState(bookkeeping, r.repairRunID, core.SegmentStateDone)
	if err != nil {
		return err
	}
	storeFloat32(&r.segmentsDone, float32(done))
	if !repairStarted {
		ended, err := r.endRepairRunIfAllSegmentsDone(bookkeeping, done)
		if err != nil {
			return err
		}
		if ended {
			scheduleRetry = false
		}
	}

	if scheduleRetry {
		r.appCtx.RepairManager.scheduleRetry(r)
	}
	return nil
}

// nextFreeSegments returns the run's segments that may start: in SIDECAR only those within the ranges
// that the local node replicates, or the local node's own for non-subrange incremental repair.
func (r *RepairRunner) nextFreeSegments(ctx context.Context) ([]core.RepairSegment, error) {
	if r.appCtx.Config.DatacenterAvailability != config.DatacenterAvailabilitySidecar {
		return r.appCtx.Storage.RepairSegmentDao().GetNextFreeSegments(ctx, r.repairRunID)
	}
	distributed, ok := storage.AsDistributed(r.appCtx.Storage)
	if !ok {
		return nil, errors.New("SIDECAR needs storage that several instances share") // Java: ClassCastException
	}
	if isIncrementalNonSubrange(r.repairUnit) {
		return r.nextFreeSegmentsOfLocalNode(ctx)
	}
	return distributed.GetNextFreeSegmentsForRanges(ctx, r.repairRunID, r.localEndpointRanges)
}

// nextFreeSegmentsOfLocalNode returns the segments that may start of a non-subrange incremental run
// in SIDECAR. Such a segment is all of one node, named by its host ID, and this instance can only
// repair the local node. Without a segment of the local node, it returns those of nodes that left
// the cluster: no other instance would take them, and they fail the run.
//
// deviation: Java takes any segment whose base range the local node replicates, and repairs the
// local node for it: some nodes are repaired twice, others never, and the run is DONE.
func (r *RepairRunner) nextFreeSegmentsOfLocalNode(ctx context.Context) ([]core.RepairSegment, error) {
	localEndpoint, err := r.clusterFacade.GetLocalEndpoint(ctx, r.appCtx.LocalNode)
	if err != nil {
		return nil, err
	}
	endpointToHostID, err := r.clusterFacade.GetEndpointToHostID(ctx, r.cluster)
	if err != nil {
		return nil, err
	}
	localHostID, ok := endpointToHostID[localEndpoint]
	if !ok { // the map is empty when the node did not answer
		return nil, core.NewReaperError("no host ID for the local node " + localEndpoint)
	}
	segments, err := r.appCtx.Storage.RepairSegmentDao().GetNextFreeSegments(ctx, r.repairRunID)
	if err != nil {
		return nil, err
	}
	var own, orphans []core.RepairSegment
	hostIDs := slices.Collect(maps.Values(endpointToHostID))
	for _, s := range segments {
		switch id := s.HostID.String(); {
		case id == localHostID:
			own = append(own, s)
		case !slices.Contains(hostIDs, id):
			orphans = append(orphans, s)
		}
	}
	if len(own) > 0 {
		return own, nil
	}
	return orphans, nil
}

// chooseSegmentReadyForRepair returns the first of candidates whose nodes are ready for a repair,
// or nil when there is none, and the potential replicas of the candidates it looked at.
func (r *RepairRunner) chooseSegmentReadyForRepair(ctx context.Context, candidates []core.RepairSegment) (*core.RepairSegment, map[string]bool, error) {
	// Java declares potentialReplicas before the loop: it accumulates across candidates.
	potentialReplicas := map[string]bool{}
	for _, segment := range candidates {
		ready, err := r.segmentReadyForRepair(ctx, segment, potentialReplicas)
		if err != nil {
			return nil, nil, err
		}
		if ready {
			return &segment, potentialReplicas, nil
		}
	}
	return nil, potentialReplicas, nil
}

// segmentReadyForRepair adds segment's potential replicas to potentialReplicas, connects to one
// of them and reports whether the segment's nodes are ready for a repair. A segment that leaves
// potentialReplicas empty is handled as outdated first.
func (r *RepairRunner) segmentReadyForRepair(ctx context.Context, segment core.RepairSegment, potentialReplicas map[string]bool) (bool, error) {
	log := logging.For(repairRunnerLogger)
	potentialReplicaMap, err := r.addPotentialReplicas(ctx, segment, potentialReplicas)
	if err != nil {
		return false, err
	}
	replicas := javaHashSetOrder(slices.Sorted(maps.Keys(potentialReplicas)))
	if len(potentialReplicas) == 0 {
		log.Debug(fmt.Sprintf("No potential replicas for segment %s: %s", segment.ID, javaList(replicas)))
		// Java goes on after this call, with no replica to connect to.
		if err := r.failRepairDueToOutdatedSegment(ctx, segment.ID, segment.TokenRange); err != nil {
			return false, err
		}
	}
	log.Debug(fmt.Sprintf("Potential replicas for segment %s: %s", segment.ID, javaList(replicas)))
	coordinator, err := r.clusterFacade.ConnectEndpoints(ctx, r.cluster, slices.Sorted(maps.Keys(potentialReplicas)))
	if err != nil {
		return false, err
	}
	ready, err := r.nodesReadyForNewRepair(ctx, coordinator, segment, potentialReplicaMap, r.repairRunID)
	if err != nil {
		return false, err
	}
	if ready {
		log.Debug(fmt.Sprintf("Ready for segment %s: %s", segment.ID, javaList(replicas)))
		return true, nil
	}
	log.Debug(fmt.Sprintf("Not ready for segment %s: %s", segment.ID, javaList(replicas)))
	lockedSegments, err := r.appCtx.Storage.GetLockedSegmentsForRun(ctx, r.repairRunID)
	if err != nil {
		return false, err
	}
	log.Debug(fmt.Sprintf("Locked segments for run %s: %s", r.repairRunID, javaList(lockedSegments)))
	return false, nil
}

// addPotentialReplicas adds the nodes that can repair segment to potentialReplicas: its replicas,
// or the node of its host ID for non-subrange incremental repair. It returns the datacenter of
// each replica.
func (r *RepairRunner) addPotentialReplicas(ctx context.Context, segment core.RepairSegment, potentialReplicas map[string]bool) (map[string]string, error) {
	nonSubrangeIncremental := r.repairUnit.IncrementalRepair && !r.repairUnit.SubrangeIncrementalRepair
	// Non-subrange incremental segments hold all of a node's ranges, which have different
	// replica sets and cannot be validated as one; only the base range's replicas are used.
	segmentForReplicas := segment.TokenRange
	if nonSubrangeIncremental {
		var err error
		if segmentForReplicas, err = core.NewSegmentBuilder().WithTokenRange(segment.TokenRange.BaseRange).Build(); err != nil {
			return nil, err
		}
	}
	potentialReplicaMap, err := r.repairRunService.getDCsByNodeForRepairSegment(
		ctx, r.cluster, segmentForReplicas, r.repairUnit.KeyspaceName, r.repairUnit)
	if err != nil {
		return nil, err
	}
	if nonSubrangeIncremental {
		endpointHostIDMap, err := r.clusterFacade.GetEndpointToHostID(ctx, r.cluster)
		if err != nil {
			return nil, err
		}
		if segment.HostID.IsZero() {
			return nil, &core.ReaperError{Message: fmt.Sprintf("No host ID for repair segment %s", segment.ID)}
		}
		for endpoint, hostID := range endpointHostIDMap {
			if hostID == segment.HostID.String() {
				potentialReplicas[endpoint] = true
			}
		}
	} else {
		for node := range potentialReplicaMap {
			potentialReplicas[node] = true
		}
	}
	return potentialReplicaMap, nil
}

// endRepairRunIfAllSegmentsDone publishes the run's segment count and progress, given its number
// of DONE segments, and ends the run when they all are. It returns whether it ended the run.
func (r *RepairRunner) endRepairRunIfAllSegmentsDone(ctx context.Context, done int) (bool, error) {
	total, err := r.appCtx.Storage.RepairSegmentDao().GetSegmentAmountForRepairRun(ctx, r.repairRunID)
	if err != nil {
		return false, err
	}
	storeFloat32(&r.segmentsTotal, float32(total))

	logging.For(repairRunnerLogger).Info(fmt.Sprintf("Repair amount done %v", javaFloat(float32(done))))
	// float32 division as Java: 0/0 is NaN.
	storeFloat32(&r.repairProgress, loadFloat32(&r.segmentsDone)/loadFloat32(&r.segmentsTotal))

	if loadFloat32(&r.segmentsDone) != loadFloat32(&r.segmentsTotal) {
		return false, nil
	}
	if err := r.endRepairRun(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// javaFloat formats f as Java's Float.toString does for whole numbers ("3.0").
func javaFloat(f float32) string {
	if f == float32(int64(f)) {
		return fmt.Sprintf("%.1f", f)
	}
	return fmt.Sprint(f)
}

// getNodeMetrics returns node and a func reading its compactions. The func's error is Java's
// absent result: Go's ListActiveCompactions has no null answer.
//
// Java: RepairRunner.getNodeMetrics
func (r *RepairRunner) getNodeMetrics(node, localDc, nodeDc string) (string, func(ctx context.Context) (core.CompactionStats, error)) {
	return node, func(ctx context.Context) (core.CompactionStats, error) {
		logging.For(repairRunnerLogger).Debug(fmt.Sprintf("getMetricsForHost %s / %s / %s", node, localDc, nodeDc))
		return r.clusterFacade.ListActiveCompactions(ctx, r.cluster,
			core.Node{ClusterName: r.cluster.Name, Hostname: node})
	}
}

// nodesReadyForNewRepair reports whether every node of the segment (or, with LOCAL
// availability, of the coordinator's datacenter) answered its metrics without too many pending
// compactions. Otherwise it updates the last event and returns false.
//
// METRICS_GRABBER_EXECUTOR is gone (concurrency-caps decision): one goroutine per node, all
// awaited before deciding, results read in node order as Java reads its futures.
//
// Java: RepairRunner.nodesReadyForNewRepair
func (r *RepairRunner) nodesReadyForNewRepair(ctx context.Context, coordinator management.CassandraManagementProxy,
	segment core.RepairSegment, dcByNode map[string]string, segmentID core.UUID) (bool, error) {
	log := logging.For(repairRunnerLogger)
	nodes := r.getNodesInvolvedInSegment(dcByNode)
	log.Debug(fmt.Sprintf("Nodes involved in segment %s: %s", segmentID, javaList(nodes)))
	dc, err := r.clusterFacade.SnitchInfo().GetDataCenterOfProxy(ctx, coordinator)
	if err != nil {
		// Java's getDataCenter() answers null when the lookup fails.
		log.Debug("Couldn't get the datacenter of the coordinator", "error", err)
		dc = ""
	}
	maxPendingCompactions := r.appCtx.Config.MaxPendingCompactions
	requireAllHostMetrics := config.DatacenterAvailabilityLocal != r.appCtx.Config.DatacenterAvailability
	allLocalDcHostsChecked := true
	allHostsChecked := true
	unreachableNodes := []string{}

	type nodeMetrics struct {
		stats core.CompactionStats
		err   error
	}
	results := make([]nodeMetrics, len(nodes))
	var wg sync.WaitGroup
	for i, node := range nodes {
		_, call := r.getNodeMetrics(node, dc, dcByNode[node])
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i].stats, results[i].err = call(ctx)
		}()
	}
	wg.Wait()

	for i, node := range nodes {
		if results[i].err == nil {
			pendingCompactions := results[i].stats.PendingCompactions
			if pendingCompactions != nil && *pendingCompactions > maxPendingCompactions {
				msg := fmt.Sprintf(
					"postponed repair segment %s because of too many pending compactions (Optional[%d] > %d) on host %s",
					segmentID, *pendingCompactions, maxPendingCompactions, node)
				r.UpdateLastEvent(msg) //nolint:contextcheck // the event is stored even when ctx is cancelled: a Java interrupt does not stop the write
				return false, nil
			}
			continue
		}
		// Java's absent result and its ExecutionException both end here.
		log.Info(fmt.Sprintf("Failed grabbing metrics from %s", node), "error", results[i].err)
		allHostsChecked = false
		if dcByNode[node] == dc {
			allLocalDcHostsChecked = false
		}
		if requireAllHostMetrics || dcByNode[node] == dc {
			if !slices.Contains(unreachableNodes, node) {
				unreachableNodes = append(unreachableNodes, node)
			}
		}
	}

	if okToRepairSegment(allHostsChecked, allLocalDcHostsChecked, r.appCtx.Config.DatacenterAvailability) {
		log.Debug(fmt.Sprintf("Ok to repair segment '%s' on repair run with id '%s'", segment.ID, segment.RunID))
		return true, nil
	}
	unreachable := javaHashSetOrder(unreachableNodes) // Java: a HashSet
	log.Debug(fmt.Sprintf("Couldn't get metrics for hosts %s, will retry later", javaList(unreachable)))
	datacenter := "datacenter "
	if requireAllHostMetrics {
		datacenter = ""
	}
	msg := fmt.Sprintf(
		"Postponed repair segment %s on repair run with id %s because we couldn't get %shosts metrics on %s",
		segment.ID, segment.RunID, datacenter, strings.Join(unreachable, " "))
	r.UpdateLastEvent(msg) //nolint:contextcheck // the event is stored even when ctx is cancelled: a Java interrupt does not stop the write
	return false, nil
}

// getNodesInvolvedInSegment returns the nodes of dcByNode in the unit's datacenters (all of them
// when the unit names none), in Java's HashMap key order.
//
// Java: RepairRunner.getNodesInvolvedInSegment
func (r *RepairRunner) getNodesInvolvedInSegment(dcByNode map[string]string) []string {
	datacenters := r.repairUnit.Datacenters
	var nodes []string
	for _, node := range javaHashSetOrder(slices.Sorted(maps.Keys(dcByNode))) {
		if len(datacenters) == 0 || slices.Contains(datacenters, dcByNode[node]) {
			nodes = append(nodes, node)
		}
	}
	return nodes
}

// repairSegment starts the repair of a segment. It returns whether the next run must be
// scheduled.
//
// Java: RepairRunner.repairSegment
func (r *RepairRunner) repairSegment(ctx context.Context, segmentID core.UUID, segment core.Segment,
	segmentReplicas []string) (bool, error) {
	log := logging.For(repairRunnerLogger)
	repairRun, ok, err := r.repairRunDao.GetRepairRun(ctx, r.repairRunID)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, &core.ReaperError{Message: "No value present"} // Java: Optional.get()
	}
	unitID := repairRun.RepairUnitID
	intensity := repairRun.Intensity
	validationParallelism := repairRun.RepairParallelism

	amountDone, err := r.appCtx.Storage.RepairSegmentDao().
		GetSegmentAmountForRepairRunWithState(ctx, r.repairRunID, core.SegmentStateDone)
	if err != nil {
		return false, err
	}
	storeFloat32(&r.repairProgress, float32(amountDone)/float32(repairRun.SegmentCount))

	repairUnit, err := r.appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, unitID)
	if err != nil {
		return false, err
	}
	if repairRun, err = r.fixMissingRepairRunTables(ctx, repairRun, repairUnit); err != nil {
		return false, err
	}
	keyspace := repairUnit.KeyspaceName
	log.Debug(fmt.Sprintf("preparing to repair segment %s on run with id %s", segmentID, r.repairRunID))

	var potentialCoordinators []string
	if !repairUnit.IncrementalRepair || repairUnit.SubrangeIncrementalRepair {
		// full repair or subrange incremental
		// Java catches RuntimeException here; Go has one error for every failure of the lookups.
		potentialCoordinators, err = r.filterPotentialCoordinatorsByDatacenters(ctx, repairUnit.Datacenters,
			r.clusterFacade.TokenRangeToEndpoint(ctx, r.cluster, keyspace, segment))
		if err != nil {
			log.Warn("Couldn't get token ranges from coordinator", "error", err)
			return true, nil
		}
		if len(potentialCoordinators) == 0 {
			if err := r.failRepairDueToOutdatedSegment(ctx, segmentID, segment); err != nil {
				return false, err
			}
			return false, nil
		}
	} else {
		// Add random sleep time to avoid one Reaper instance locking all others during multi DC
		// incremental repairs
		if !sleepCtx(ctx, incrementalCoordinatorSleep()) {
			return false, ctx.Err() // Java: InterruptedException
		}
		_, ok, err := r.appCtx.Storage.RepairSegmentDao().GetRepairSegment(ctx, r.repairRunID, segmentID)
		if err != nil {
			return false, err
		}
		if !ok {
			// the segment has been removed. should only happen in tests on backends that delete
			// repair segments.
			return false, nil
		}
		potentialCoordinators = append(potentialCoordinators, segmentReplicas...)
	}

	segmentRunner, err := NewSegmentRunner(r.appCtx, r.clusterFacade, segmentID, potentialCoordinators,
		time.Duration(repairUnit.Timeout)*time.Minute, intensity, validationParallelism, r.clusterName,
		repairUnit, repairRun.Tables, r)
	if err != nil {
		log.Error("Executing SegmentRunner failed", "error", err)
		return true, nil
	}
	segmentResult, err := r.appCtx.RepairManager.submitSegment(segmentRunner)
	if err != nil {
		log.Error("Executing SegmentRunner failed", "error", err)
		return true, nil
	}
	// Java: Futures.addCallback(segmentResult, onSuccess → handleResult(segmentId))
	r.appCtx.RepairManager.onSegmentDone(segmentResult, func(ctx context.Context) {
		if err := r.handleResult(ctx, segmentID); err != nil {
			log.Error("Executing SegmentRunner failed", "error", err)
		}
	})
	return true, nil
}

// segmentString is the segment in log and lastEvent texts. Deviation: Java's Segment has no
// toString, so Java prints io.cassandrareaper.core.Segment@<identity hash>; Go prints its token
// ranges, "[(0,100]]".
func segmentString(segment core.Segment) string { return fmt.Sprint(segment.TokenRanges) }

// failRepairDueToOutdatedSegment handles a segment with no potential coordinator, possibly
// because of an additive topology change during the repair: it tries to handle the topology
// change, and otherwise sets the run ERROR and kills the runner. It holds r.mu (Java
// synchronized).
//
// Java: RepairRunner.failRepairDueToOutdatedSegment
func (r *RepairRunner) failRepairDueToOutdatedSegment(ctx context.Context, segmentID core.UUID, segment core.Segment) error {
	log := logging.For(repairRunnerLogger)
	r.mu.Lock()
	defer r.mu.Unlock()
	// This segment has a faulty token range possibly due to an additive change in cluster
	// topology during repair. Try to handle topology change before aborting.
	log.Warn(fmt.Sprintf("Segment #%s is faulty, no potential coordinators for range: %s", segmentID, segmentString(segment)))

	// Try to handle topology change by splitting the segment. Java's catch of RuntimeException
	// around it is inside detectAndHandleTopologyChange.
	if r.detectAndHandleTopologyChange(ctx, segmentID, segment) {
		log.Info(fmt.Sprintf("Successfully handled topology change for segment #%s, repair will continue", segmentID))
		return nil // Topology change handled, don't fail the repair
	}

	// If topology change handling failed or wasn't applicable, abort the repair run
	log.Warn(fmt.Sprintf("Aborting repair run %s due to segment #%s failure", r.repairRunID, segmentID))

	// If the segment has been removed, ignore. Should only happen in tests on backends
	// that delete repair segments.
	repairRun, ok, err := r.repairRunDao.GetRepairRun(ctx, r.repairRunID)
	if err != nil || !ok {
		return err
	}
	defer r.killAndCleanupRunner() // Java: finally
	failed, err := repairRun.With().
		WithRunState(core.RunStateError).
		WithLastEvent(fmt.Sprintf("No coordinators for range %s", segmentString(segment))).
		WithEndTime(r.appCtx.Clock.Now()).
		Build(r.repairRunID)
	if err != nil {
		return err
	}
	if _, err := r.repairRunDao.UpdateRepairRun(ctx, failed); err != nil {
		return err
	}
	r.appCtx.Metrics.Counter(metrics.Name(repairManagerClass, "repairDone", core.RunStateError.String())).Inc()
	return r.maybeScheduleRetryOnError(ctx)
}

// filterPotentialCoordinatorsByDatacenters keeps the coordinators in datacenters, or all of them
// when datacenters is empty.
//
// Java: RepairRunner.filterPotentialCoordinatorsByDatacenters
func (r *RepairRunner) filterPotentialCoordinatorsByDatacenters(ctx context.Context, datacenters []string,
	potentialCoordinators []string) ([]string, error) {
	type nodeDc struct{ node, dc string }
	coordinatorsWithDc := make([]nodeDc, 0, len(potentialCoordinators))
	for _, coordinator := range potentialCoordinators {
		node, dc, err := r.getNodeDatacenterPair(ctx, coordinator)
		if err != nil {
			return nil, err
		}
		coordinatorsWithDc = append(coordinatorsWithDc, nodeDc{node, dc})
	}
	coordinators := []string{}
	for _, c := range coordinatorsWithDc {
		if slices.Contains(datacenters, c.dc) || len(datacenters) == 0 {
			coordinators = append(coordinators, c.node)
		}
	}
	logging.For(repairRunnerLogger).Debug(fmt.Sprintf(
		"[filterPotentialCoordinatorsByDatacenters] coordinators filtered by dc %s. Before : %s / After : %s",
		javaList(datacenters), javaList(potentialCoordinators), javaList(coordinators)))
	return coordinators, nil
}

// Java: RepairRunner.getNodeDatacenterPair
func (r *RepairRunner) getNodeDatacenterPair(ctx context.Context, node string) (node2, dc string, err error) {
	if dc, err = r.clusterFacade.GetDatacenter(ctx, r.cluster, node); err != nil {
		return "", "", err
	}
	logging.For(repairRunnerLogger).Debug(fmt.Sprintf("[getNodeDatacenterPair] node/datacenter association (%s,%s)", node, dc))
	return node, dc, nil
}

// fixMissingRepairRunTables stores the unit's tables to repair on a run that has none.
//
// Java: RepairRunner.fixMissingRepairRunTables
func (r *RepairRunner) fixMissingRepairRunTables(ctx context.Context, run core.RepairRun, unit core.RepairUnit) (core.RepairRun, error) {
	if len(run.Tables) != 0 {
		return run, nil
	}
	tables, err := NewRepairUnitService(r.appCtx).GetTablesToRepair(ctx, r.cluster, unit)
	if err != nil {
		return core.RepairRun{}, err
	}
	newRepairRun, err := run.With().WithTables(tables).Build(run.ID)
	if err != nil {
		return core.RepairRun{}, err
	}
	// Java: updateRepairRun(run, Optional.of(false))
	if _, err := r.repairRunDao.UpdateRepairRunKeepingState(ctx, newRepairRun); err != nil {
		return core.RepairRun{}, err
	}
	return newRepairRun, nil
}

// handleResult checks the state a segment was left in after its SegmentRunner returned. A
// state other than NOT_STARTED or DONE is Java's AssertionError, returned as an error.
//
// Java: RepairRunner.handleResult
func (r *RepairRunner) handleResult(ctx context.Context, segmentID core.UUID) error {
	log := logging.For(repairRunnerLogger)
	segment, ok, err := r.appCtx.Storage.RepairSegmentDao().GetRepairSegment(ctx, r.repairRunID, segmentID)
	if err != nil {
		return err
	}

	// Don't do rescheduling here, not to spawn uncontrolled amount of threads
	if ok {
		state := segment.State
		log.Debug(fmt.Sprintf("In repair run #%s, triggerRepair on segment %s ended with state %s",
			r.repairRunID, segmentID, state))
		switch state {
		case core.SegmentStateNotStarted:
			// Unsuccessful repair
		case core.SegmentStateDone:
			// Successful repair
		default:
			// Another thread has started a new repair on this segment already
			// Or maybe the same repair segment id should never be re-run in which case this is an
			// error
			msg := fmt.Sprintf("handleResult called with a segment state (%s) that it "+
				"should not have after segmentRunner has tried a repair", state)
			log.Error(msg)
			return &core.ReaperError{Message: msg}
		}
	} else {
		log.Warn(fmt.Sprintf("In repair run #%s, triggerRepair on segment %s ended, but run is missing",
			r.repairRunID, segmentID))
	}
	return nil
}

// UpdateLastEvent stores newEvent as the run's last event, unless the run is gone or
// terminated. A storage error is logged (Java throws it into the caller, which has no
// handling for it).
//
// Java: RepairRunner.updateLastEvent
func (r *RepairRunner) UpdateLastEvent(newEvent string) {
	ctx := context.Background()
	log := logging.For(repairRunnerLogger)
	r.mu.Lock()
	defer r.mu.Unlock()
	repairRun, ok, err := r.repairRunDao.GetRepairRun(ctx, r.repairRunID)
	if err != nil {
		log.Error(fmt.Sprintf("Failed to update lastEvent of repair run %s", r.repairRunID), "error", err)
		return
	}
	// absent if deleted. should only happen in tests on backends that delete repair segments.
	if !ok || repairRun.RunState.IsTerminated() {
		log.Warn(fmt.Sprintf("Will not update lastEvent of run that has already terminated. The message was: \"%s\"",
			newEvent))
		return
	}
	// Deviation (decision 2026-12-16): Java writes the whole run it read
	// (updateRepairRun(run.with().lastEvent(newEvent))), which overwrote an abort or pause made
	// by RepairManager between the read and the write. Only last_event is written, and not on a
	// run that terminated meanwhile.
	updated, err := r.repairRunDao.UpdateRepairRunLastEvent(ctx, r.repairRunID, newEvent)
	if err != nil {
		log.Error(fmt.Sprintf("Failed to update lastEvent of repair run %s", r.repairRunID), "error", err)
		return
	}
	if !updated {
		log.Warn(fmt.Sprintf("Will not update lastEvent of run that has already terminated. The message was: \"%s\"",
			newEvent))
		return
	}
	log.Info(newEvent)
}

// killAndCleanupRunner unregisters the runner and cancels the context of its current Run, as
// Java interrupts the thread running it.
//
// Java: RepairRunner.killAndCleanupRunner
func (r *RepairRunner) killAndCleanupRunner() {
	r.appCtx.RepairManager.removeRunner(r)
	r.cancelMu.Lock()
	defer r.cancelMu.Unlock()
	if r.cancelRun != nil {
		r.cancelRun()
	}
}

// scheduledRunCausePrefix starts the cause of a run a schedule triggered.
const scheduledRunCausePrefix = "scheduled run (schedule id "

// updateScheduleMetricsIfScheduled updates the schedule's metrics when the run was triggered
// by a schedule, reading the schedule id from the run's cause. Any failure is logged at Warn.
//
// Java: RepairRunner.updateScheduleMetricsIfScheduled
func (r *RepairRunner) updateScheduleMetricsIfScheduled(ctx context.Context, repairRun core.RepairRun, repairRunCompleted time.Time) {
	cause := repairRun.Cause
	if !strings.HasPrefix(cause, scheduledRunCausePrefix) {
		return
	}
	err := func() (err error) {
		defer func() { // Java: catch (Exception e) takes runtime exceptions too
			if p := recover(); p != nil {
				err = fmt.Errorf("%v", p)
			}
		}()
		// Extract schedule ID from cause string: "scheduled run (schedule id <UUID>)"
		rest := strings.TrimPrefix(cause, scheduledRunCausePrefix)
		if endIdx := strings.IndexByte(rest, ')'); endIdx > 0 {
			scheduleID, err := core.ParseUUID(rest[:endIdx])
			if err != nil {
				return err
			}
			scheduleService, err := NewRepairScheduleService(ctx, r.appCtx, r.repairRunDao)
			if err != nil {
				return err
			}
			if err := scheduleService.UpdateScheduleMetricsAfterRepair(ctx, scheduleID, repairRunCompleted); err != nil {
				return err
			}
			logging.For(repairRunnerLogger).Debug(fmt.Sprintf("Updated schedule metrics for schedule %s after repair run %s completed",
				scheduleID, repairRun.ID))
		}
		return nil
	}()
	if err != nil {
		logging.For(repairRunnerLogger).Warn(fmt.Sprintf("Failed to update schedule metrics for repair run %s: %s", repairRun.ID, err))
	}
}

// Java: RepairRunner.metricName(String, String, String, UUID)
func metricName(metric, clusterName, keyspaceName string, repairRunID core.UUID) string {
	return metrics.Name(repairRunnerClass, metric, metrics.CleanName(clusterName), metrics.CleanName(keyspaceName),
		repairRunID.String())
}

// Java: RepairRunner.metricName(String, String, UUID)
func metricNameForCluster(metric, clusterName string, repairRunID core.UUID) string {
	return metrics.Name(repairRunnerClass, metric, metrics.CleanName(clusterName), repairRunID.String())
}

// GetCluster returns the run's cluster, as read at construction.
//
// Java: RepairRunner.getCluster
func (r *RepairRunner) GetCluster() core.Cluster { return r.cluster }
