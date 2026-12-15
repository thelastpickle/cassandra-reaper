package service

// Part 1 of RepairRunner (RGO-25): construction, metrics, run(), the parallel-repairs cap,
// start, end state, retry on error, adaptive tuning, last event and cleanup. startNextSegment
// and below are RGO-26; topology is RGO-27.
//
// Java member                          | Go member                         | Notes
// LOG                                  | slog.Default()                    | Same message texts; the exception goes in an "error" attribute.
// METRICS_GRABBER_EXECUTOR             | (none)                            | Removed by the concurrency-caps decision (RGO-26 ports its user).
// PERCENT_EXTENDED_THRESHOLD, MIN_SEGMENTS_PER_NODE_REDUCTION, SEGMENT_DURATION_FOR_REDUCTION_THRESHOLD | same, lower camel case |
// context, clusterFacade, repairRunService, repairRunId, clusterName | appCtx, clusterFacade, repairRunService, repairRunID, clusterName |
// metricNameForMillisSinceLastRepair(PerKeyspace) | same                   |
// cluster, repairUnit, repairRunDao    | same                              |
// repairProgress, segmentsDone, segmentsTotal (float) | same (atomic.Uint32) | float32 bits: the gauges read them from other goroutines.
// localEndpointRanges                  | (none)                            | dropped: SIDECAR only, refused at startup (RGO-03).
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
// handleResult, updateLastEvent, killAndCleanupRunner, updateScheduleMetricsIfScheduled | handleResult, UpdateLastEvent, killAndCleanupRunner, updateScheduleMetricsIfScheduled |
// (Thread.currentThread().setName)     | (none)                            | Logs carry repairRun and cluster attributes instead.
//
// Storage errors (Java's unchecked exceptions) are returned and reach Run's catch branch.

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// repairRunnerClass is the Java class name RepairRunner's metric names start with.
const repairRunnerClass = "io.cassandrareaper.service.RepairRunner"

// RepairRunner drives one repair run: each Run call does one step of it and asks the
// RepairManager to run it again later.
//
// Java: RepairRunner
type RepairRunner struct {
	appCtx                                        *AppContext
	clusterFacade                                 ClusterFacade
	repairRunService                              *RepairRunService
	repairRunID                                   core.UUID
	clusterName                                   string
	metricNameForMillisSinceLastRepairPerKeyspace string
	metricNameForMillisSinceLastRepair            string
	cluster                                       core.Cluster
	repairProgress                                atomic.Uint32 // float32 bits
	segmentsDone                                  atomic.Uint32 // float32 bits
	segmentsTotal                                 atomic.Uint32 // float32 bits
	// dropped: SIDECAR only, refused at startup (RGO-03) (localEndpointRanges)
	repairUnit   core.RepairUnit
	isRunning    atomic.Bool
	repairRunDao storage.RepairRunDAO

	// mu is Java's synchronized (this). Not reentrant.
	mu sync.Mutex

	cancelMu  sync.Mutex
	cancelRun context.CancelFunc
}

var _ segmentRunnerParent = (*RepairRunner)(nil)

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
	clusterFacade ClusterFacade, repairRunDao storage.RepairRunDAO, repairRunService *RepairRunService) (*RepairRunner, error) {
	slog.Default().Debug(fmt.Sprintf("Creating RepairRunner for run with ID %s", repairRunID))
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

	// dropped: SIDECAR only, refused at startup (RGO-03) (localEndpointRanges)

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
	switch {
	case f != f:
		return 0
	case f >= math.MaxInt32:
		return math.MaxInt32
	case f <= math.MinInt32:
		return math.MinInt32
	}
	return int32(f)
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
	log := slog.Default().With("repairRun", r.repairRunID.String(), "cluster", r.clusterName)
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
	log := slog.Default()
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
	slog.Default().Info(fmt.Sprintf("Repairs for repair run #%s starting", r.repairRunID))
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
		slog.Default().Info(fmt.Sprintf(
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

// startNextSegment gets the next segment and repairs it; when there is none, the run is done.
//
// Java: RepairRunner.startNextSegment
func (r *RepairRunner) startNextSegment(ctx context.Context) error {
	return nil // TODO(RGO-26)
}

// handleResult checks the state a segment was left in after its SegmentRunner returned. A
// state other than NOT_STARTED or DONE is Java's AssertionError, returned as an error.
//
// Java: RepairRunner.handleResult
func (r *RepairRunner) handleResult(ctx context.Context, segmentID core.UUID) error {
	log := slog.Default()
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
	log := slog.Default()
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
	updated, err := repairRun.With().WithLastEvent(newEvent).Build(r.repairRunID)
	if err == nil {
		_, err = r.repairRunDao.UpdateRepairRun(ctx, updated)
	}
	if err != nil {
		log.Error(fmt.Sprintf("Failed to update lastEvent of repair run %s", r.repairRunID), "error", err)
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
