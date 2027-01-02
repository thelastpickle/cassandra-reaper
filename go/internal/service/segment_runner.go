package service

// Java member                          | Go member                         | Notes
// SEGMENT_RUNNERS                      | segmentRunners                    | Mutex-guarded map. Production only checks and removes, as Java.
// LOG                                  | logging.For(segmentRunnerLogger)  | Same message texts; the exception goes in an "error" attribute.
// MAX_TIMEOUT_EXTENSIONS               | maxTimeoutExtensions              |
// REPAIR_UUID_PATTERN                  | repairUUIDPattern                 |
// SLEEP_TIME_AFTER_POSTPONE_IN_MS      | sleepTimeAfterPostpone            | Java reads a system property; Go has no REAPER_* for it (not configurable). Tests shrink it.
// (Thread.sleep(1000) in run())        | intensityDelayTick                | Tests shrink it.
// context                              | appCtx                            |
// segmentId, potentialCoordinators,    | segmentID, potentialCoordinators, | Collection/Set → []string.
//   timeoutMillis, intensity,          |   timeout, intensity,             | long millis → time.Duration.
//   validationParallelism, clusterName |   validationParallelism, clusterName |
// condition (SimpleCondition)          | condition (*simpleCondition)      | synchronized (condition) → condition.Lock/Unlock. Not reentrant: nothing below locks twice.
// repairRunner (RepairRunner)          | parent (segmentRunnerParent)      | RepairRunner arrives in RGO-25; this is what SegmentRunner reads of it.
// repairUnit, clusterFacade,           | unit, clusterFacade,              |
//   tablesToRepair                     |   tablesToRepair                  |
// repairNo (volatile int)              | repairNo (atomic.Int64)           |
// segmentFailed, successOrFailedNotified, completeNotified | same, atomic.Bool |
// leaderElectionId                     | (inline)                          | Only read for incremental (non-subrange) repairs, where it is the run's id.
// <ctor>, create                       | NewSegmentRunner                  |
// postponeSegment (static)             | postponeSegment                   | Returns the storage error Java throws as RuntimeException.
// postpone (static)                    | postpone                          | Same.
// abort (static)                       | abortSegment                      | Same.
// abort (instance)                     | (*SegmentRunner).abort            |
// getOpenFilesAmount                   | getOpenFilesAmount                | Counts /proc/self/fd (Linux) or /dev/fd (darwin); -1 elsewhere or when unreadable.
// metricNameForPostpone                | metricNameForPostpone             |
// parseRepairId                        | parseRepairID                     | "" is Java's null.
// run                                  | Run, applyIntensityDelay          | ctx cancellation is Java's thread interrupt. applyIntensityDelay is the try block of run's finally.
// postponeCurrentSegment               | postponeCurrentSegment,           | Returns the storage error Java throws. The Locked half is the synchronized block.
//                                      |   postponeCurrentSegmentLocked    |
// runRepair                            | runRepair, tryRunRepair           | tryRunRepair is Java's try block; its error takes the catch branch.
// processTriggeredSegment              | processTriggeredSegment,          | waitForSegment is the wait loop (Java's try block).
//                                      |   waitForSegment                  |
// metricNameForRepairing, metricNameForRunRepair | same                    |
// handle                               | Handle, handleLocked              | Java's checkArgument/checkState throw into the notifying thread; Go logs them at Error and returns (no caller to return to). handleLocked is the synchronized block.
// (repairRunner…getRepairSegment.get()) | getSegment, getRepairSegment     | A missing segment is a *core.ReaperError "No value present" (Java's NoSuchElementException).
// handleJmxNotificationForCassandra22  | handleJmxNotificationForCassandra22 | The AssertionErrors Java catches are a lost lead (false here) and storage.ErrNotLeader.
// tryClearSnapshots                    | tryClearSnapshots                 | Returns the storage error Java throws as RuntimeException.
// (SnapshotProxy.clearSnapshot(String, String)) | clearSnapshot            | The rest of SnapshotProxy is dropped (snapshots).
// intensityBasedDelayMillis            | intensityBasedDelayMillis         | Adds an error return for the storage read (Java's RuntimeException).
// takeLead, renewLead, releaseLead     | same                              | A take or release that fails is logged and false (Java: RuntimeException). A renewal that fails is tried again, then an error.
// countRunningReapers                  | (none)                            | Private and never called in Java; on single-instance storage it is always 1.
// (Thread.currentThread().setName)     | (none)                            | Goroutines have no names.
//
// Contexts: storage writes Java makes after an interrupt (processTriggeredSegment's finally,
// runRepair's catch, the lead release) use context.WithoutCancel(ctx), so shutdown still leaves
// the segment postponed and the coordinator's repairs cancelled, as Java does. Sleeps and the
// wait honour ctx. Handle has no ctx (Java's notification thread) and uses context.Background().

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"regexp"
	"runtime"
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

// segmentRunnerLogger is the Java logger name of the code ported from SegmentRunner.
const segmentRunnerLogger = "io.cassandrareaper.service.SegmentRunner"

// snapshotProxyLogger is the Java logger name of the code ported from SnapshotProxy.
const snapshotProxyLogger = "io.cassandrareaper.management.SnapshotProxy"

// segmentRunnerClass is the Java class name metric names start with.
const segmentRunnerClass = "io.cassandrareaper.service.SegmentRunner"

const maxTimeoutExtensions = 10

var repairUUIDPattern = regexp.MustCompile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")

var (
	// sleepTimeAfterPostpone is how long a runner sleeps after it postponed its segment or
	// found it already taken. Java: SegmentRunner.sleep_time_after_postpone_in_ms (10000).
	sleepTimeAfterPostpone = 10 * time.Second
	// intensityDelayTick is the sleep between checks of the intensity based delay in Run.
	intensityDelayTick = time.Second
	// leadRenewPeriod is how often a runner that waits for its repair renews its lead.
	leadRenewPeriod = time.Minute
	// leadRetryDelay is the wait after a renewal that failed, of which the storage may yet have done
	// its part.
	leadRetryDelay = 2 * time.Second
	// leadHold is how long a lead is relied on after it was last renewed: 10 s less than it lasts, in
	// which to abort.
	leadHold = 80 * time.Second
)

// segmentRunners caches the active SegmentRunners by segment id.
//
// Java: SegmentRunner.SEGMENT_RUNNERS
var segmentRunners = struct {
	mu sync.Mutex
	m  map[core.UUID]*SegmentRunner
}{m: map[core.UUID]*SegmentRunner{}}

func segmentRunnersContains(id core.UUID) bool {
	segmentRunners.mu.Lock()
	defer segmentRunners.mu.Unlock()
	_, ok := segmentRunners.m[id]
	return ok
}

func segmentRunnersRemove(id core.UUID) {
	segmentRunners.mu.Lock()
	defer segmentRunners.mu.Unlock()
	delete(segmentRunners.m, id)
}

// segmentRunnerParent is what SegmentRunner reads of RepairRunner (RGO-25 implements it).
type segmentRunnerParent interface {
	GetRepairRunID() core.UUID       // Java: RepairRunner.getRepairRunId
	UpdateLastEvent(newEvent string) // Java: RepairRunner.updateLastEvent
}

// SegmentRunner repairs one segment: it takes the segment's replica locks, triggers the repair
// on a coordinator, and waits for its notifications or a timeout.
//
// Java: SegmentRunner
type SegmentRunner struct {
	appCtx                  *AppContext
	segmentID               core.UUID
	condition               *simpleCondition
	potentialCoordinators   []string
	timeout                 time.Duration
	intensity               float64
	validationParallelism   core.RepairParallelism
	clusterName             string
	parent                  segmentRunnerParent
	unit                    core.RepairUnit
	repairNo                atomic.Int64
	segmentFailed           atomic.Bool
	successOrFailedNotified atomic.Bool
	leadRenewed             atomic.Pointer[time.Time] // just before the lead was taken or last renewed
	completeNotified        atomic.Bool
	clusterFacade           ClusterFacade
	tablesToRepair          []string
}

var _ management.RepairStatusHandler = (*SegmentRunner)(nil)

// NewSegmentRunner returns a runner for segmentID. It fails with a *core.ReaperError when a
// runner for the segment is already registered.
//
// Java: SegmentRunner.create, SegmentRunner.<init>
func NewSegmentRunner(appCtx *AppContext, clusterFacade ClusterFacade, segmentID core.UUID,
	potentialCoordinators []string, timeout time.Duration, intensity float64,
	validationParallelism core.RepairParallelism, clusterName string, unit core.RepairUnit,
	tablesToRepair []string, parent segmentRunnerParent) (*SegmentRunner, error) {
	if segmentRunnersContains(segmentID) {
		logging.For(segmentRunnerLogger).Error(fmt.Sprintf("SegmentRunner already exists for segment with ID: %s", segmentID))
		return nil, &core.ReaperError{Message: "SegmentRunner already exists for segment with ID: " + segmentID.String()}
	}
	return &SegmentRunner{
		appCtx:                appCtx,
		clusterFacade:         clusterFacade,
		segmentID:             segmentID,
		condition:             newSimpleCondition(),
		potentialCoordinators: potentialCoordinators,
		timeout:               timeout,
		intensity:             intensity,
		validationParallelism: validationParallelism,
		clusterName:           clusterName,
		unit:                  unit,
		parent:                parent,
		tablesToRepair:        tablesToRepair,
	}, nil
}

// isIncrementalNonSubrange is Java's repairUnit.getIncrementalRepair() &&
// !repairUnit.getSubrangeIncrementalRepair().
func isIncrementalNonSubrange(u core.RepairUnit) bool {
	return u.IncrementalRepair && !u.SubrangeIncrementalRepair
}

// postponedSegment is segment.reset() with the coordinator cleared unless the unit is
// incremental (non-subrange), and the fail count incremented.
func postponedSegment(segment core.RepairSegment, unit core.RepairUnit) (core.RepairSegment, error) {
	coordinator := "" // set coordinator host to null only for full repairs
	if isIncrementalNonSubrange(unit) {
		coordinator = segment.CoordinatorHost
	}
	return segment.Reset().
		WithCoordinatorHost(coordinator).
		WithFailCount(segment.FailCount + 1).
		WithID(segment.ID).
		Build()
}

// postponeSegment resets segment to NOT_STARTED and increments its fail count.
//
// Java: SegmentRunner.postponeSegment
func postponeSegment(ctx context.Context, appCtx *AppContext, segment core.RepairSegment) error {
	logging.For(segmentRunnerLogger).Info(fmt.Sprintf("Reset segment %s", segment.ID))
	unit, err := appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, segment.RepairUnitID)
	if err != nil {
		return err
	}
	postponed, err := postponedSegment(segment, unit)
	if err != nil {
		return err
	}
	_, err = appCtx.Storage.RepairSegmentDao().UpdateRepairSegmentUnsafe(ctx, postponed)
	return err
}

// Java: SegmentRunner.postpone
func postpone(ctx context.Context, appCtx *AppContext, segment core.RepairSegment, unit core.RepairUnit) error {
	logging.For(segmentRunnerLogger).Info(fmt.Sprintf("Postponing segment %s", segment.ID))
	defer func() {
		segmentRunnersRemove(segment.ID)
		appCtx.Metrics.Counter(metricNameForPostpone(unit, segment)).Inc()
	}()
	postponed, err := postponedSegment(segment, unit)
	if err != nil {
		return err
	}
	_, err = appCtx.Storage.RepairSegmentDao().UpdateRepairSegment(ctx, postponed)
	return err
}

// abortSegment postpones segment and cancels every repair on proxy's node.
//
// Java: SegmentRunner.abort (static)
func abortSegment(ctx context.Context, appCtx *AppContext, segment core.RepairSegment, proxy management.CassandraManagementProxy) error {
	unit, err := appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, segment.RepairUnitID)
	if err != nil {
		return err
	}
	if err := postpone(ctx, appCtx, segment, unit); err != nil {
		return err
	}
	logging.For(segmentRunnerLogger).Info(fmt.Sprintf("Aborting repair on segment with id %s on coordinator %s",
		segment.ID, javaNullString(segment.CoordinatorHost)))

	metric := metrics.Name(segmentRunnerClass, "abort",
		strings.ReplaceAll(javaNullString(segment.CoordinatorHost), ".", "-"))
	appCtx.Metrics.Counter(metric).Inc()
	proxy.CancelAllRepairs(ctx)
	return nil
}

// Java: SegmentRunner.abort (instance)
func (r *SegmentRunner) abort(ctx context.Context, segment core.RepairSegment, proxy management.CassandraManagementProxy) error {
	return abortSegment(ctx, r.appCtx, segment, proxy)
}

// javaNullString renders "" as Java renders a null String.
func javaNullString(s string) string {
	if s == "" {
		return "null"
	}
	return s
}

// getOpenFilesAmount returns the process's open file descriptor count, -1 when unknown.
//
// Java: SegmentRunner.getOpenFilesAmount
func getOpenFilesAmount() int64 {
	var dir string
	switch runtime.GOOS {
	case "linux":
		dir = "/proc/self/fd"
	case "darwin":
		dir = "/dev/fd"
	default:
		return -1
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return -1
	}
	return int64(len(entries))
}

// Java: SegmentRunner.metricNameForPostpone
func metricNameForPostpone(unit core.RepairUnit, segment core.RepairSegment) string {
	return metrics.Name(segmentRunnerClass, "postpone",
		metrics.CleanHostName(segment.CoordinatorHost),
		metrics.CleanName(unit.ClusterName),
		metrics.CleanName(unit.KeyspaceName))
}

// parseRepairID returns the first repair UUID in message, "" when there is none.
//
// Java: SegmentRunner.parseRepairId
func parseRepairID(message string) string {
	return repairUUIDPattern.FindString(message)
}

// getSegment reads this runner's segment; a missing one is an error (Java's Optional.get()).
func (r *SegmentRunner) getSegment(ctx context.Context) (core.RepairSegment, error) {
	return getRepairSegment(ctx, r.appCtx, r.parent.GetRepairRunID(), r.segmentID)
}

func getRepairSegment(ctx context.Context, appCtx *AppContext, runID, segmentID core.UUID) (core.RepairSegment, error) {
	s, ok, err := appCtx.Storage.RepairSegmentDao().GetRepairSegment(ctx, runID, segmentID)
	if err != nil {
		return core.RepairSegment{}, err
	}
	if !ok {
		return core.RepairSegment{}, &core.ReaperError{Message: "No value present"}
	}
	return s, nil
}

// sleepCtx sleeps for d, or until ctx is done; it reports whether the sleep completed.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// Run repairs the segment, holding its lead for the intensity based delay afterwards.
// Cancelling ctx is Java's thread interrupt.
//
// Java: SegmentRunner.run
func (r *SegmentRunner) Run(ctx context.Context) {
	segment, err := r.getSegment(ctx)
	if err != nil {
		logging.For(segmentRunnerLogger).Error(fmt.Sprintf("Failed to read segment %s", r.segmentID), "error", err)
		return
	}
	if r.takeLead(ctx, segment) {
		if r.runRepair(ctx) {
			// keep the lease to apply intensity based delay
			_, _ = r.renewLead(ctx, segment) // logged; nothing of the repair depends on it any more
			if err := r.applyIntensityDelay(ctx, segment); err != nil {
				logging.For(segmentRunnerLogger).Warn(fmt.Sprintf("Failed to apply intensity based delay after segment %s", r.segmentID),
					"error", err)
			}
		}
		r.releaseLead(ctx, segment)
	}
}

// applyIntensityDelay is the try block of Java's run() finally clause.
func (r *SegmentRunner) applyIntensityDelay(ctx context.Context, segment core.RepairSegment) error {
	endTime := time.Now()
	delay, err := r.intensityBasedDelayMillis(context.WithoutCancel(ctx), r.intensity)
	if err != nil {
		return err
	}
	logging.For(segmentRunnerLogger).Info(fmt.Sprintf("Blocking for %d ms to apply intensity based delay after segment %s in repair %s",
		delay, r.segmentID, r.parent.GetRepairRunID()))

	for time.Since(endTime).Milliseconds() < delay {
		if !sleepCtx(ctx, intensityDelayTick) {
			return ctx.Err()
		}
		// Renew lead every 1 minute
		if (time.Since(endTime).Milliseconds()/1000)%60 == 0 {
			_, _ = r.renewLead(ctx, segment)
		}
	}
	return nil
}

// postponeCurrentSegment postpones this runner's segment, then sleeps sleepTimeAfterPostpone.
// Call it without holding r.condition.
//
// Java: SegmentRunner.postponeCurrentSegment
func (r *SegmentRunner) postponeCurrentSegment(ctx context.Context) error {
	if err := r.postponeCurrentSegmentLocked(context.WithoutCancel(ctx)); err != nil {
		return err
	}
	if !sleepCtx(ctx, sleepTimeAfterPostpone) {
		logging.For(segmentRunnerLogger).Debug("Interrupted while sleeping after a segment was postponed... weird stuff...")
	}
	return nil
}

// postponeCurrentSegmentLocked is the synchronized (condition) block of postponeCurrentSegment.
func (r *SegmentRunner) postponeCurrentSegmentLocked(ctx context.Context) error {
	r.condition.Lock()
	defer r.condition.Unlock()
	segment, err := r.getSegment(ctx)
	if err != nil {
		return err
	}
	unit, err := r.appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, segment.RepairUnitID)
	if err != nil {
		return err
	}
	return postpone(ctx, r.appCtx, segment, unit)
}

// Java: SegmentRunner.runRepair
func (r *SegmentRunner) runRepair(ctx context.Context) bool {
	log := logging.For(segmentRunnerLogger)
	log.Debug(fmt.Sprintf("Run repair for segment #%s", r.segmentID))
	segment, err := r.getSegment(ctx)
	if err != nil {
		// Java: the exception escapes runRepair; run's finally releases the lead.
		log.Error(fmt.Sprintf("Failed to read segment %s", r.segmentID), "error", err)
		return false
	}

	ran, err := r.tryRunRepair(ctx, &segment)
	switch {
	case errors.Is(err, storage.ErrNotLeader):
		// Another instance may have the segment by now. Java: the AssertionError escapes runRepair.
		log.Warn(fmt.Sprintf("Lost the locks of segment %s", r.segmentID), "error", err)
	case err != nil:
		log.Warn(fmt.Sprintf("Failed to connect to a coordinator node for segment %s", r.segmentID), "error", err)
		msg := "Postponed a segment because no coordinator was reachable"
		r.parent.UpdateLastEvent(msg)
		if perr := r.postponeCurrentSegment(ctx); perr != nil {
			log.Error(fmt.Sprintf("Failed to postpone segment %s", r.segmentID), "error", perr)
		} else {
			log.Warn(fmt.Sprintf("Open files amount for process: %d", getOpenFilesAmount()))
		}
	}
	segmentRunnersRemove(segment.ID)
	r.appCtx.Metrics.Histogram(metrics.Name(segmentRunnerClass, "openFiles")).Update(getOpenFilesAmount())
	return ran
}

// tryRunRepair is the try block of Java's runRepair: false, nil is its early "return false";
// an error takes the catch (RuntimeException | ReaperException) branch. It updates *segment as
// Java reassigns segment, which runRepair's finally reads.
func (r *SegmentRunner) tryRunRepair(ctx context.Context, segment *core.RepairSegment) (bool, error) {
	log := logging.For(segmentRunnerLogger)
	stop := r.appCtx.Metrics.Timer(r.metricNameForRunRepair(*segment)).Time()
	defer stop()

	if segmentRunnersContains(r.segmentID) {
		log.Error(fmt.Sprintf("SegmentRunner already exists for segment with ID: %s", r.segmentID))
		return false, &core.ReaperError{Message: "SegmentRunner already exists for segment with ID: " + r.segmentID.String()}
	}

	if segment.State != core.SegmentStateNotStarted {
		log.Info(fmt.Sprintf("Cannot run segment %s for repair %s at the moment. Will try again later",
			r.segmentID, segment.RunID))
		sleepCtx(ctx, sleepTimeAfterPostpone)
		return false, nil
	}

	cluster, err := r.appCtx.Storage.ClusterDao().GetCluster(ctx, r.clusterName)
	if err != nil {
		return false, err
	}
	coordinator, err := r.clusterFacade.ConnectEndpoints(ctx, cluster, r.potentialCoordinators)
	if err != nil {
		return false, err
	}
	keyspace := r.unit.KeyspaceName
	repairType := core.RepairTypeSubrangeFull
	if r.unit.SubrangeIncrementalRepair {
		repairType = core.RepairTypeSubrangeIncremental
	} else if r.unit.IncrementalRepair {
		repairType = core.RepairTypeIncremental
	}

	stop1 := r.appCtx.Metrics.Timer(r.metricNameForRepairing(*segment)).Time()
	defer stop1()
	log.Debug(fmt.Sprintf("Enter synchronized section with segment ID %s", r.segmentID))
	defer log.Debug(fmt.Sprintf("Exiting synchronized section with segment ID %s", r.segmentID))
	r.condition.Lock()
	defer r.condition.Unlock()

	coordinatorHost := coordinator.GetHost()
	if r.appCtx.Config.DatacenterAvailability == config.DatacenterAvailabilitySidecar {
		coordinatorHost = r.appCtx.LocalNode.Hostname
	}
	started, err := segment.With().
		WithState(core.SegmentStateStarted).
		WithCoordinatorHost(coordinatorHost).
		WithStartTime(r.appCtx.Clock.Now()).
		WithID(r.segmentID).
		Build()
	if err != nil {
		return false, err
	}
	*segment = started

	if _, err := r.appCtx.Storage.RepairSegmentDao().UpdateRepairSegment(ctx, *segment); err != nil {
		return false, err
	}

	repairNo, err := coordinator.TriggerRepair(ctx, keyspace, r.validationParallelism, r.tablesToRepair,
		repairType, r.unit.Datacenters, r, segment.TokenRange.TokenRanges, r.unit.RepairThreadCount)
	if err != nil {
		return false, err
	}
	r.repairNo.Store(int64(repairNo))

	if repairNo != 0 {
		if err := r.processTriggeredSegment(ctx, *segment, coordinator, repairNo); err != nil {
			return false, err
		}
	} else {
		log.Info(fmt.Sprintf("Nothing to repair for segment %s in keyspace %s", r.segmentID, keyspace))

		done, err := segment.With().
			WithState(core.SegmentStateDone).
			WithEndTime(r.appCtx.Clock.Now()).
			WithID(r.segmentID).
			Build()
		if err != nil {
			return false, err
		}
		if _, err := r.appCtx.Storage.RepairSegmentDao().UpdateRepairSegment(ctx, done); err != nil {
			return false, err
		}

		segmentRunnersRemove(segment.ID)
	}
	return true, nil
}

// processTriggeredSegment waits for the repair's notifications or its timeout, then aborts the
// segment unless it is DONE. r.condition must be held; the wait releases it.
//
// Java: SegmentRunner.processTriggeredSegment
func (r *SegmentRunner) processTriggeredSegment(ctx context.Context, segment core.RepairSegment,
	coordinator management.CassandraManagementProxy, repairNo int) error {
	log := logging.For(segmentRunnerLogger)

	r.parent.UpdateLastEvent(fmt.Sprintf("Triggered repair of segment %s via host %s", segment.ID, coordinator.GetHost()))

	// Timeout is extended for each attempt to prevent repairs from blocking if settings aren't
	// accurate
	attempt := time.Duration(segment.FailCount + 1)
	segmentTimeout := r.timeout * attempt //nolint:durationcheck // attempt is a count (FailCount+1), not a duration
	if isIncrementalNonSubrange(r.unit) {
		segmentTimeout = r.timeout * maxTimeoutExtensions * attempt //nolint:durationcheck // attempt and maxTimeoutExtensions are counts, not durations
	}
	log.Info(fmt.Sprintf("Repair for segment %s started, status wait will timeout in %d millis",
		r.segmentID, segmentTimeout.Milliseconds()))

	waitErr := r.waitForSegment(ctx, segment, segmentTimeout)
	if waitErr != nil && ctx.Err() != nil {
		log.Warn(fmt.Sprintf("Repair command %d on segment %s interrupted", r.repairNo.Load(), r.segmentID),
			"error", waitErr)
		waitErr = nil
	}

	// finally
	cleanupCtx := context.WithoutCancel(ctx)
	coordinator.RemoveRepairStatusHandler(repairNo)
	// Deviation: a repair whose segment cannot be read or written any more is cancelled all the same.
	// Java leaves it running, though another instance may soon repair the segment.
	resultingSegment, err := r.getSegment(cleanupCtx)
	if err != nil {
		coordinator.CancelAllRepairs(cleanupCtx)
		return err
	}

	log.Info(fmt.Sprintf("Repair command %d on segment %s returned with state %s",
		r.repairNo.Load(), r.segmentID, resultingSegment.State))

	switch resultingSegment.State {
	case core.SegmentStateStarted, core.SegmentStateRunning:
		log.Info(fmt.Sprintf("Repair command %d on segment %s has been cancelled while running",
			r.repairNo.Load(), r.segmentID))
		r.segmentFailed.Store(true)
		if err := r.abort(cleanupCtx, resultingSegment, coordinator); err != nil {
			coordinator.CancelAllRepairs(cleanupCtx)
			return err
		}

	case core.SegmentStateDone:
		log.Debug(fmt.Sprintf("Repair segment with id '%s' was repaired in %d seconds",
			resultingSegment.ID, int64(resultingSegment.EndTime.Sub(resultingSegment.StartTime)/time.Second)))

		segmentRunnersRemove(resultingSegment.ID)

	default:
		// Something went wrong on the coordinator node and we never got the RUNNING notification
		// or we are in an undetermined state.
		// Let's just abort and reschedule the segment.
		log.Info(fmt.Sprintf("Repair command %d on segment %s never managed to start within timeout.",
			r.repairNo.Load(), r.segmentID))
		r.segmentFailed.Store(true)
		if err := r.abort(cleanupCtx, resultingSegment, coordinator); err != nil {
			coordinator.CancelAllRepairs(cleanupCtx)
			return err
		}
	}
	// Repair is still running, we'll renew lead on the segment when using Cassandra as storage
	// backend
	_, _ = r.renewLead(ctx, segment)
	return waitErr
}

// waitForSegment is the try block of processTriggeredSegment: it waits in slices of at most a
// minute, renewing the lead between them, until the condition is signalled, the segment is
// DONE, segmentTimeout has passed, or the lead is lost or may soon be. An error is ctx's (Java's
// InterruptedException) or a storage error (Java's RuntimeException).
func (r *SegmentRunner) waitForSegment(ctx context.Context, segment core.RepairSegment, segmentTimeout time.Duration) error {
	startTime := time.Now()
	maxTime := startTime.Add(segmentTimeout)

	waitTime := min(segmentTimeout, leadRenewPeriod)

	for time.Now().Before(maxTime) {
		isDoneOrFailed, err := r.condition.await(ctx, waitTime)
		if err != nil {
			return err
		}

		current, err := getRepairSegment(ctx, r.appCtx, segment.RunID, r.segmentID)
		if err != nil {
			return err
		}
		isDoneOrFailed = isDoneOrFailed || current.State == core.SegmentStateDone

		if isDoneOrFailed {
			break
		}
		// Java: a lead that is lost or cannot be renewed is an exception, which ends the wait.
		leads, err := r.renewLead(ctx, segment)
		if err != nil && r.leadLeft() > 0 {
			waitTime = min(segmentTimeout, leadRetryDelay) // notifications are handled meanwhile
			continue
		}
		if !leads {
			logging.For(segmentRunnerLogger).Warn(fmt.Sprintf("Lost the lead of segment %s, stopping its repair", r.segmentID))
			return nil
		}
		waitTime = min(segmentTimeout, leadRenewPeriod)
	}
	return nil
}

// Java: SegmentRunner.metricNameForRepairing
func (r *SegmentRunner) metricNameForRepairing(rs core.RepairSegment) string {
	return metrics.Name(segmentRunnerClass, "repairing",
		metrics.CleanHostName(rs.CoordinatorHost),
		metrics.CleanName(r.clusterName),
		metrics.CleanName(r.unit.KeyspaceName))
}

// Java: SegmentRunner.metricNameForRunRepair
func (r *SegmentRunner) metricNameForRunRepair(rs core.RepairSegment) string {
	return metrics.Name(segmentRunnerClass, "runRepair",
		metrics.CleanHostName(rs.CoordinatorHost),
		metrics.CleanName(r.clusterName),
		metrics.CleanName(r.unit.KeyspaceName))
}

// javaOptional renders progress as Java's Optional.toString.
func javaOptional(progress *management.ProgressEventType) string {
	if progress == nil {
		return "Optional.empty"
	}
	return "Optional[" + progress.String() + "]"
}

// Handle is called when there is an event coming either from the Management API or this runner
// regarding on-going repairs. Do not call it while holding r.condition (the Go lock is not
// reentrant, unlike Java's monitor).
//
// Java: SegmentRunner.handle
func (r *SegmentRunner) Handle(repairNo int, progress *management.ProgressEventType, message string,
	proxy management.CassandraManagementProxy) {
	log := logging.For(segmentRunnerLogger)
	ctx := context.Background()

	segment, err := r.getSegment(ctx)
	if err != nil {
		log.Error(fmt.Sprintf("Failed to read segment %s", r.segmentID), "error", err)
		return
	}
	// SLF4J leaves the fourth {} as is: Java passes three arguments.
	log.Debug(fmt.Sprintf("handle called for repairCommandId %d, outcome %s / %s and message: {}",
		repairNo, javaOptional(progress), message))

	// Java evaluates progress.get() for the message eagerly: an empty progress always throws.
	if progress == nil {
		log.Error(fmt.Sprintf("No value present: notification without progress for repair command %d on segment %s",
			repairNo, r.segmentID))
		return
	}
	if int64(repairNo) != r.repairNo.Load() {
		err := &IllegalArgumentError{Message: fmt.Sprintf("Handler for command id %d not handling message %s with number %d",
			r.repairNo.Load(), *progress, repairNo)}
		log.Error(err.Message, "error", err)
		return
	}

	failOutsideSynchronizedBlock, err := r.handleLocked(ctx, progress, repairNo, proxy)
	if err != nil {
		log.Error(err.Error(), "error", err)
		return
	}

	if failOutsideSynchronizedBlock {
		leads := r.takeLead(ctx, segment)
		if !leads {
			leads, _ = r.renewLead(ctx, segment) // on an error, the end of the wait postpones the segment
		}
		if leads {
			// if someone else does hold the lease, ie renewLead(..) was true,
			// then their writes to repair_run table and any call to releaseLead(..) will throw an
			// exception
			if err := r.postponeCurrentSegment(ctx); err != nil {
				log.Error(fmt.Sprintf("Failed to postpone segment %s", r.segmentID), "error", err)
			} else if err := r.tryClearSnapshots(ctx, message); err != nil {
				log.Error(fmt.Sprintf("Failed to clear snapshots for segment %s", r.segmentID), "error", err)
			}
			r.releaseLead(ctx, segment)
		}
	}
}

// handleLocked is Handle's synchronized (condition) block.
// DO NOT ADD EXTERNAL CALLS INSIDE THIS SYNCHRONIZED BLOCK (JMX PROXY ETC)
func (r *SegmentRunner) handleLocked(ctx context.Context, progress *management.ProgressEventType, repairNo int,
	proxy management.CassandraManagementProxy) (bool, error) {
	r.condition.Lock()
	defer r.condition.Unlock()
	currentSegment, err := r.getSegment(ctx)
	if err != nil {
		return false, err
	}

	if currentSegment.State == core.SegmentStateNotStarted && !r.successOrFailedNotified.Load() {
		return false, &IllegalStateError{Message: fmt.Sprintf("received %s on unstarted segment %s", *progress, r.segmentID)}
	}

	// New repair API – Cassandra-2.2 onwards
	return r.handleJmxNotificationForCassandra22(ctx, progress, currentSegment, repairNo, false, proxy)
}

// handleJmxNotificationForCassandra22 applies one progress notification. Called with
// r.condition held. Only the progress path is reachable through the Management API: the HTTP
// proxy (httpproxy/repair.go, the only production caller of Handle) always passes a non-nil
// progress, so the empty-status case never gets here. The Cassandra-2.2 (JMX) naming is kept so
// the outOfOrder*Cass22 tests port 1:1.
//
// Java: SegmentRunner.handleJmxNotificationForCassandra22
func (r *SegmentRunner) handleJmxNotificationForCassandra22(ctx context.Context, progress *management.ProgressEventType,
	currentSegment core.RepairSegment, repairNumber int, failOutsideSynchronizedBlock bool,
	proxy management.CassandraManagementProxy) (bool, error) {
	log := logging.For(segmentRunnerLogger)
	runID := r.parent.GetRepairRunID()

	switch *progress {
	case management.ProgressEventStart:
		return failOutsideSynchronizedBlock, r.setSegmentRunningOrFailed(ctx, currentSegment)

	case management.ProgressEventSuccess:
		if r.successOrFailedNotified.Load() {
			return failOutsideSynchronizedBlock, &IllegalStateError{
				Message: fmt.Sprintf("illegal multiple 'SUCCESS' and 'FAILURE', %s:%s", runID, r.segmentID)}
		}
		r.successOrFailedNotified.Store(true)

		return failOutsideSynchronizedBlock, r.setSegmentDoneOrFailed(ctx, currentSegment, repairNumber, proxy)

	case management.ProgressEventError, management.ProgressEventAbort:
		if r.successOrFailedNotified.Load() {
			return failOutsideSynchronizedBlock, &IllegalStateError{
				Message: fmt.Sprintf("illegal multiple 'SUCCESS' and 'FAILURE', %s:%s", runID, r.segmentID)}
		}

		log.Warn(fmt.Sprintf("repair session failed for segment with id '%s' and repair number '%d'",
			r.segmentID, repairNumber))
		failOutsideSynchronizedBlock = true
		r.successOrFailedNotified.Store(true)
		// Since we can get out of order notifications,
		// we need to exit if we already got the COMPLETE notification.
		if r.completeNotified.Load() {
			r.condition.signalAll()
			proxy.RemoveRepairStatusHandler(repairNumber)
		}

	case management.ProgressEventComplete:
		// This gets called through the JMX proxy at the end
		// regardless of succeeded or failed sessions.
		// Since we can get out of order notifications,
		// we won't exit unless we already got a SUCCESS or ERROR notification.

		if r.completeNotified.Load() {
			return failOutsideSynchronizedBlock, &IllegalStateError{
				Message: fmt.Sprintf("illegal multiple 'COMPLETE', %s:%s", runID, r.segmentID)}
		}

		r.completeNotified.Store(true)
		log.Debug(fmt.Sprintf("repair session finished for segment with id '%s' and repair number '%d'",
			r.segmentID, repairNumber))

		if r.successOrFailedNotified.Load() {
			log.Debug(fmt.Sprintf("Success was already notified for segment %s. Signaling the condition object...",
				r.segmentID))
			r.condition.signalAll()
			proxy.RemoveRepairStatusHandler(repairNumber)
		}

	default:
		log.Debug(fmt.Sprintf("Unidentified progressStatus %s for segment with id '%s' and repair number '%d'",
			*progress, r.segmentID, repairNumber))
	}
	return failOutsideSynchronizedBlock, nil
}

// setSegmentRunningOrFailed applies a START notification: it sets the segment RUNNING, or marks
// it failed when the segment can no longer start. Called with r.condition held.
func (r *SegmentRunner) setSegmentRunningOrFailed(ctx context.Context, currentSegment core.RepairSegment) error {
	// avoid changing state to RUNNING if later notifications have already arrived
	if r.successOrFailedNotified.Load() || currentSegment.State != core.SegmentStateStarted {
		r.segmentFailed.Store(true)
		return nil
	}
	leads, err := r.renewLead(ctx, currentSegment)
	if err != nil {
		return err // as Java's exception: the repair goes on, and its SUCCESS may still end it
	}
	if leads {
		running, err := currentSegment.With().WithState(core.SegmentStateRunning).WithID(r.segmentID).Build()
		if err != nil {
			return err
		}
		if _, err := r.appCtx.Storage.RepairSegmentDao().UpdateRepairSegment(ctx, running); err != nil {
			return r.failIfNotLeader(err, "START")
		}

		logging.For(segmentRunnerLogger).Debug(fmt.Sprintf("updated segment %s with state %s", r.segmentID, core.SegmentStateRunning))
		return nil
	}
	r.segmentFailed.Store(true)
	return nil
}

// setSegmentDoneOrFailed applies the first SUCCESS notification: it sets the segment DONE, or
// marks it failed when it had already timed out or its lead is lost. Called with r.condition held.
func (r *SegmentRunner) setSegmentDoneOrFailed(ctx context.Context, currentSegment core.RepairSegment, repairNumber int,
	proxy management.CassandraManagementProxy) error {
	log := logging.For(segmentRunnerLogger)
	if r.segmentFailed.Load() {
		log.Debug(fmt.Sprintf("Got SUCCESS for segment with id '%s' and repair number '%d', but it had already timed out",
			r.segmentID, repairNumber))
	} else if leads, err := r.renewLead(ctx, currentSegment); err != nil {
		return err // as Java's exception: the end of the wait aborts the segment
	} else if leads {
		log.Debug(fmt.Sprintf("repair session succeeded for segment with id '%s' and repair number '%d'",
			r.segmentID, repairNumber))

		done, err := currentSegment.With().
			WithState(core.SegmentStateDone).
			WithEndTime(r.appCtx.Clock.Now()).
			WithID(r.segmentID).
			Build()
		if err != nil {
			return err
		}
		if _, err := r.appCtx.Storage.RepairSegmentDao().UpdateRepairSegment(ctx, done); err != nil {
			return r.failIfNotLeader(err, "SUCCESS")
		}

		// Since we can get out of order notifications,
		// we need to exit if we already got the COMPLETE notification.
		if r.completeNotified.Load() {
			log.Debug(fmt.Sprintf("Complete was already notified for segment %s. Signaling the condition object...",
				r.segmentID))
			r.condition.signalAll()
			proxy.RemoveRepairStatusHandler(repairNumber)
		}
		return nil
	}
	r.segmentFailed.Store(true)
	return nil
}

// failIfNotLeader marks the segment failed when err, of an update for a notification, says that this
// instance lost its locks; it returns any other error. Java catches the update's AssertionError.
func (r *SegmentRunner) failIfNotLeader(err error, notification string) error {
	if !errors.Is(err, storage.ErrNotLeader) {
		return err
	}
	logging.For(segmentRunnerLogger).Debug(fmt.Sprintf("Failed processing %s notification for segment %s", notification, r.segmentID), "error", err)
	r.segmentFailed.Store(true)
	return nil
}

// tryClearSnapshots attempts to clear snapshots that are possibly left behind after failed
// repair sessions. A coordinator it cannot connect to is logged and skipped (Java catches
// ReaperException); a storage error stops it and is returned (Java's RuntimeException escapes).
//
// Java: SegmentRunner.tryClearSnapshots
func (r *SegmentRunner) tryClearSnapshots(ctx context.Context, message string) error {
	keyspace := r.unit.KeyspaceName
	repairID := parseRepairID(message)
	if repairID != "" {
		for _, involvedNode := range r.potentialCoordinators {
			cluster, err := r.appCtx.Storage.ClusterDao().GetCluster(ctx, r.clusterName)
			if err != nil {
				return err
			}
			proxy, err := r.clusterFacade.ConnectEndpoints(ctx, cluster, []string{involvedNode})
			if err != nil {
				logging.For(segmentRunnerLogger).Warn(fmt.Sprintf("Failed to clear snapshot after failed session for host %s, keyspace %s: %s",
					involvedNode, keyspace, err.Error()), "error", err)
				continue
			}
			// there is no way of telling if the snapshot was cleared or not :(
			if err := clearSnapshot(ctx, proxy, repairID, keyspace); err != nil {
				return err
			}
		}
	}
	return nil
}

// clearSnapshot clears the snapshot named repairID in keyspaceName. An empty repairID is an
// *IllegalArgumentError, since it would clear every snapshot on the host; the proxy's error is
// logged and swallowed. The rest of SnapshotProxy is dropped with the snapshot feature.
//
// Java: SnapshotProxy.clearSnapshot(String, String)
func clearSnapshot(ctx context.Context, proxy management.CassandraManagementProxy, repairID, keyspaceName string) error {
	if repairID == "" {
		// Passing in null or empty string will clear all snapshots on the host
		return &IllegalArgumentError{Message: "repairId cannot be null or empty string"}
	}
	if err := proxy.ClearSnapshot(ctx, repairID, keyspaceName); err != nil {
		logging.For(snapshotProxyLogger).Error("failed to clear snapshot "+repairID+" in keyspace "+keyspaceName, "error", err)
	}
	return nil
}

// intensityBasedDelayMillis calculates the delay, in milliseconds, that should be used before
// starting the next repair segment.
//
// Java: SegmentRunner.intensityBasedDelayMillis
func (r *SegmentRunner) intensityBasedDelayMillis(ctx context.Context, intensity float64) (int64, error) {
	repairSegment, err := r.getSegment(ctx)
	if err != nil {
		return 0, err
	}
	switch {
	case !repairSegment.HasEndTime() && !repairSegment.HasStartTime():
		return 0, nil
	case repairSegment.HasEndTime() && repairSegment.HasStartTime():
		repairEnd := repairSegment.EndTime.UnixMilli()
		repairStart := repairSegment.StartTime.UnixMilli()
		repairDuration := max(1, repairEnd-repairStart)
		delay := javaLong(float64(repairDuration)/intensity - float64(repairDuration))
		logging.For(segmentRunnerLogger).Debug(fmt.Sprintf("Scheduling next runner run() with delay %d ms", delay))
		return delay, nil
	default:
		logging.For(segmentRunnerLogger).Error(fmt.Sprintf("Segment %s returned with startTime %s and endTime %s. This should not happen."+
			"Intensity cannot apply, so next run will start immediately.",
			repairSegment.ID, javaDateTime(repairSegment.StartTime), javaDateTime(repairSegment.EndTime)))
		return 0, nil
	}
}

// javaLong is Java's (long) cast of a double: NaN is 0, out of range values saturate.
func javaLong(f float64) int64 {
	switch {
	case math.IsNaN(f):
		return 0
	case f >= math.MaxInt64:
		return math.MaxInt64
	}
	return int64(max(math.MinInt64, f))
}

// javaIntFromDouble is Java's (int) cast of a double: truncation, NaN to 0, saturating at the
// int range.
func javaIntFromDouble(f float64) int32 {
	if math.IsNaN(f) {
		return 0
	}
	return int32(max(math.MinInt32, min(math.MaxInt32, f)))
}

// javaDateTime renders t as Joda's DateTime.toString, "null" for the zero time.
func javaDateTime(t time.Time) string {
	if t.IsZero() {
		return "null"
	}
	return t.Format("2006-01-02T15:04:05.000Z07:00")
}

// replicaNodes returns the segment's replica nodes (Java's getReplicas().keySet()), sorted.
func replicaNodes(segment core.RepairSegment) []string {
	nodes := make([]string, 0, len(segment.Replicas))
	for n := range segment.Replicas {
		nodes = append(nodes, n)
	}
	slices.Sort(nodes)
	return nodes
}

// leadTimeout bounds a lead call. It is well below the 90 s that a lead lasts.
const leadTimeout = 30 * time.Second

// renewAttempts is how often renewLead tries.
const renewAttempts = 3

// runLead makes call for the lead of the run, under which its segments run one at a time. It is true
// on storage that is not shared, and false when call fails. The end of ctx does not stop it: a runner
// that is stopped still gives its lead up.
func (r *SegmentRunner) runLead(ctx context.Context, action string, call func(storage.Distributed, context.Context, core.UUID) (bool, error)) bool {
	distributed, ok := storage.AsDistributed(r.appCtx.Storage)
	if !ok {
		return true
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), leadTimeout)
	defer cancel()
	leaderElectionID := r.parent.GetRepairRunID()
	result, err := call(distributed, ctx, leaderElectionID)
	if err != nil {
		logging.For(segmentRunnerLogger).Error(fmt.Sprintf("Failed to %s the lead of %s", action, leaderElectionID), "error", err)
		return false
	}
	return result
}

// Java: SegmentRunner.takeLead
func (r *SegmentRunner) takeLead(ctx context.Context, segment core.RepairSegment) bool {
	stop := r.appCtx.Metrics.Timer(metrics.Name(segmentRunnerClass, "takeLead")).Time()
	defer stop()

	start := time.Now()
	var result bool
	if isIncrementalNonSubrange(r.unit) {
		result = r.runLead(ctx, "take", storage.Distributed.TakeLead)
	} else {
		result = r.appCtx.Storage.LockRunningRepairsForNodes(r.parent.GetRepairRunID(), segment.ID, replicaNodes(segment))
	}
	if !result {
		r.appCtx.Metrics.Counter(metrics.Name(segmentRunnerClass, "takeLead", "failed")).Inc()
	} else {
		r.leadRenewed.Store(&start)
	}
	return result
}

// renewLead keeps the lead for as long again. It is false when this instance no longer has it, and gives
// up what is left of it. An error says neither: the lead is kept, and may be renewed later, for
// leadLeft. Before it returns one, it tries again.
//
// Java: SegmentRunner.renewLead
func (r *SegmentRunner) renewLead(ctx context.Context, segment core.RepairSegment) (bool, error) {
	stop := r.appCtx.Metrics.Timer(metrics.Name(segmentRunnerClass, "renewLead")).Time()
	defer stop()

	for attempt := 1; ; attempt++ {
		start := time.Now()
		held, err := r.tryRenewLead(ctx, segment)
		if held && err == nil {
			r.leadRenewed.Store(&start)
			return true, nil
		}
		if err != nil {
			logging.For(segmentRunnerLogger).Error(fmt.Sprintf("Failed to renew the lead of segment %s", segment.ID), "error", err)
			if attempt < renewAttempts && r.leadLeft() > leadRetryDelay && sleepCtx(ctx, leadRetryDelay) {
				continue
			}
		}
		r.appCtx.Metrics.Counter(metrics.Name(segmentRunnerClass, "renewLead", "failed")).Inc()
		if err == nil && !isIncrementalNonSubrange(r.unit) {
			r.releaseLead(ctx, segment)
		}
		return false, err
	}
}

// tryRenewLead is one renewal. The end of ctx does not stop it.
func (r *SegmentRunner) tryRenewLead(ctx context.Context, segment core.RepairSegment) (bool, error) {
	// An answer that comes after the lead has passed is of no use.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), max(time.Second, min(leadTimeout, r.leadLeft())))
	defer cancel()
	if !isIncrementalNonSubrange(r.unit) {
		return r.appCtx.Storage.RenewRunningRepairsForNodes(ctx, r.parent.GetRepairRunID(), segment.ID, replicaNodes(segment))
	}
	distributed, ok := storage.AsDistributed(r.appCtx.Storage)
	if !ok {
		return true, nil
	}
	return distributed.RenewLead(ctx, r.parent.GetRepairRunID())
}

// leadLeft is how long the lead is still relied on: leadHold after it was taken or last renewed.
func (r *SegmentRunner) leadLeft() time.Duration {
	renewed := r.leadRenewed.Load()
	if renewed == nil {
		return leadHold
	}
	return leadHold - time.Since(*renewed)
}

// Java: SegmentRunner.releaseLead
func (r *SegmentRunner) releaseLead(ctx context.Context, segment core.RepairSegment) {
	stop := r.appCtx.Metrics.Timer(metrics.Name(segmentRunnerClass, "releaseLead")).Time()
	defer stop()

	if isIncrementalNonSubrange(r.unit) {
		r.runLead(ctx, "release", func(d storage.Distributed, ctx context.Context, id core.UUID) (bool, error) {
			return true, d.ReleaseLead(ctx, id)
		})
		return
	}
	r.appCtx.Storage.ReleaseRunningRepairsForNodes(r.parent.GetRepairRunID(), segment.ID, replicaNodes(segment))
}
