package service

// Java member                          | Go member                         | Notes
// LOG                                  | logging.For(schedulingManagerLogger) | Java's message texts, rendered with fmt.Sprintf.
// extends TimerTask                    | Start / Stop                      | One goroutine with a fixed-delay timer; Stop is Go-only (Java's Timer is never cancelled).
// context                              | appCtx                            |
// repairRunService                     | repairRunService                  | repairRunRegistrar: the one RepairRunService method used, so tests can stand in for Java's mock.
// nextActivatedSchedule                | nextActivatedSchedule             | Touched only from Run's goroutine.
// repairRunDao                         | repairRunDao                      |
// create(context, repairRunDao)        | NewSchedulingManager              |
// create(context, supplier, dao)       | newSchedulingManagerWith          | @VisibleForTesting.
// repairRunComesFromSchedule           | repairRunComesFromSchedule        |
// repairRunBlocksSchedule              | repairRunBlocksSchedule           |
// getCauseName                         | getCauseName                      |
// start                                | Start                             | period_seconds system property → unexported period (no env var).
// pauseRepairSchedule                  | PauseRepairSchedule               | IllegalStateException → *IllegalStateError; DAO errors returned.
// resumeRepairSchedule                 | ResumeRepairSchedule              | As PauseRepairSchedule.
// run                                  | Run                               | Exceptions are returned errors (and recovered panics), logged as Java logs them.
// cleanupMetricsRegistry               | cleanupMetricsRegistry            | Java bug fixed (2026-12-16): matches the real RepairScheduleService gauge names, both schedule gauges.
// manageSchedule                       | ManageSchedule                    | AssertionError and RuntimeExceptions → returned errors; ReaperException logged, as Java.
// repairRunAlreadyScheduled            | repairRunAlreadyScheduled         | Deviation (2026-12-18): checked before the following activation is stored; a postponed trigger stays due.
// createNewRunForUnit                  | createNewRunForUnit               |
// currentReaperIsSchedulingLeader      | currentReaperIsSchedulingLeader   | Returns the storage error Java throws.
// lastRepairRunIsOldEnough             | lastRepairRunIsOldEnough          | A last run without end time is an error (Java's NullPointerException).
// maybeRegisterRepairRunCompleted      | MaybeRegisterRepairRunCompleted   | RepairRunCompletionListener; DAO errors returned.

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// schedulingManagerLogger is the Java logger name of the code ported from SchedulingManager.
const schedulingManagerLogger = "io.cassandrareaper.service.SchedulingManager"

// repairRunRegistrar is what SchedulingManager needs of RepairRunService.
type repairRunRegistrar interface {
	RegisterRepairRun(ctx context.Context, cluster core.Cluster, unit core.RepairUnit, cause *string,
		owner string, segmentsPerNode int, repairParallelism core.RepairParallelism, intensity float64,
		adaptiveSchedule bool) (core.RepairRun, error)
}

// SchedulingManager starts the repair runs of due repair schedules, every period.
//
// Java: SchedulingManager
type SchedulingManager struct {
	appCtx           *AppContext
	repairRunService repairRunRegistrar
	repairRunDao     storage.RepairRunDAO

	// nextActivatedSchedule is used for nicer logging only. Only Run's goroutine touches it
	// (Java's single Timer thread), so it needs no lock.
	nextActivatedSchedule *core.RepairSchedule

	// period is Java's io.cassandrareaper.service.SchedulingManager.period_seconds (default 60).
	period time.Duration
	// initialDelay picks the delay before the first Run.
	initialDelay func() time.Duration

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

var _ RepairRunCompletionListener = (*SchedulingManager)(nil)

// NewSchedulingManager returns a SchedulingManager that registers runs through a new
// RepairRunService.
//
// Java: SchedulingManager.create(context, repairRunDao)
func NewSchedulingManager(appCtx *AppContext, repairRunDao storage.RepairRunDAO) *SchedulingManager {
	return newSchedulingManagerWith(appCtx, NewRepairRunService(appCtx, repairRunDao), repairRunDao)
}

// Java: SchedulingManager.create(context, repairRunServiceSupplier, repairRunDao)
func newSchedulingManagerWith(appCtx *AppContext, repairRunService repairRunRegistrar, repairRunDao storage.RepairRunDAO) *SchedulingManager {
	return &SchedulingManager{
		appCtx:           appCtx,
		repairRunService: repairRunService,
		repairRunDao:     repairRunDao,
		period:           60 * time.Second,
		initialDelay:     randomInitialDelay,
	}
}

// Java: SchedulingManager.repairRunComesFromSchedule
func repairRunComesFromSchedule(repairRun core.RepairRun, schedule core.RepairSchedule) bool {
	return repairRun.Cause == getCauseName(schedule)
}

// repairRunBlocksSchedule postpones a schedule while its repair unit has a run in flight: any
// RUNNING or PAUSED run of the unit, whatever its cause, or a NOT_STARTED run from this
// schedule. Terminated runs must not block it, else the schedule stays stuck until the
// completed run is purged.
//
// Deviation (decision 2026-12-17): Java (#1686) also requires an active run to come from this
// schedule, so a schedule fires while a manual run (or another schedule's run) of the same unit
// is RUNNING or PAUSED, and two runs repair the same tables at once. Go restores the pre-#1672
// rule, which is what #1686's own description says it meant to restore.
//
// Java: SchedulingManager.repairRunBlocksSchedule
func repairRunBlocksSchedule(repairRun core.RepairRun, schedule core.RepairSchedule) bool {
	return repairRun.RunState.IsActive() ||
		(repairRun.RunState == core.RunStateNotStarted && repairRunComesFromSchedule(repairRun, schedule))
}

// Java: SchedulingManager.getCauseName
func getCauseName(schedule core.RepairSchedule) string {
	return "scheduled run (schedule id " + schedule.ID.String() + ")"
}

// Start runs Run after a random delay of 1 to 2 s, then period after each Run ends (Java's
// Timer.schedule(task, delay, period) is fixed-delay on one thread, so runs never overlap), until
// ctx is done or Stop is called. Calling Start again while started does nothing.
//
// Java: SchedulingManager.start
func (m *SchedulingManager) Start(ctx context.Context) {
	logging.For(schedulingManagerLogger).Info("Starting new SchedulingManager instance")
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.done != nil {
		return // Java: Timer.schedule of a scheduled TimerTask throws IllegalStateException
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	m.cancel, m.done = cancel, done
	initialDelay, period := m.initialDelay(), m.period
	go func() {
		defer close(done)
		timer := time.NewTimer(initialDelay)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
			m.Run(ctx)
			timer.Reset(period)
		}
	}()
}

// Stop cancels the loop Start began and waits for a Run in progress to return. Go-only: Java's
// Timer is never cancelled; wiring (RGO-43) calls it at shutdown.
func (m *SchedulingManager) Stop() {
	m.mu.Lock()
	cancel, done := m.cancel, m.done
	m.cancel, m.done = nil, nil
	m.mu.Unlock()
	if done == nil {
		return
	}
	cancel()
	<-done
}

// PauseRepairSchedule stores schedule as PAUSED since now and returns it.
//
// Java: SchedulingManager.pauseRepairSchedule
func (m *SchedulingManager) PauseRepairSchedule(ctx context.Context, schedule core.RepairSchedule) (core.RepairSchedule, error) {
	updatedSchedule, err := schedule.With().
		WithState(core.ScheduleStatePaused).
		WithPauseTime(m.appCtx.Clock.Now()).
		Build(schedule.ID)
	if err != nil {
		return core.RepairSchedule{}, err
	}
	return updatedSchedule, m.updateOrFail(ctx, updatedSchedule)
}

// ResumeRepairSchedule stores schedule as ACTIVE without pause time and returns it.
//
// Java: SchedulingManager.resumeRepairSchedule
func (m *SchedulingManager) ResumeRepairSchedule(ctx context.Context, schedule core.RepairSchedule) (core.RepairSchedule, error) {
	updatedSchedule, err := schedule.With().
		WithState(core.ScheduleStateActive).
		WithPauseTime(time.Time{}).
		Build(schedule.ID)
	if err != nil {
		return core.RepairSchedule{}, err
	}
	return updatedSchedule, m.updateOrFail(ctx, updatedSchedule)
}

// updateOrFail stores the schedule; Java's false answer is an *IllegalStateError.
func (m *SchedulingManager) updateOrFail(ctx context.Context, updatedSchedule core.RepairSchedule) error {
	ok, err := m.appCtx.Storage.RepairScheduleDao().UpdateRepairSchedule(ctx, updatedSchedule)
	if err != nil {
		return err
	}
	if !ok {
		return &IllegalStateError{Message: fmt.Sprintf("failed updating repair schedule %s", updatedSchedule.ID)}
	}
	return nil
}

// Run checks every schedule and starts the runs that are due. Called regularly, do not block!
// Errors are logged, never returned, so the next period runs again.
//
// Java: SchedulingManager.run
func (m *SchedulingManager) Run(ctx context.Context) {
	if !m.appCtx.IsRunning.Load() {
		return
	}
	logging.For(schedulingManagerLogger).Debug("Checking for repair schedules...")
	var lastID core.UUID
	err := func() (err error) {
		// Java catches Throwable, Errors included: a panic is logged like any other failure.
		defer func() {
			if p := recover(); p != nil {
				err = fmt.Errorf("panic: %v", p)
			}
		}()
		schedules, err := m.appCtx.Storage.RepairScheduleDao().GetAllRepairSchedules(ctx)
		if err != nil {
			return err
		}
		// Cleanup metric registry from deleted schedules
		m.cleanupMetricsRegistry(schedules)
		// Start repairs for schedules that require it
		leads, err := m.currentReaperIsSchedulingLeader(ctx)
		if err != nil {
			return err
		}
		if leads {
			anyRunStarted := false
			for _, schedule := range schedules {
				lastID = schedule.ID
				started, err := m.ManageSchedule(ctx, schedule)
				if err != nil {
					return err
				}
				anyRunStarted = started || anyRunStarted
			}
			if !anyRunStarted && m.nextActivatedSchedule != nil {
				logging.For(schedulingManagerLogger).Debug(fmt.Sprintf(
					"not scheduling new repairs yet, next activation is '%s' for schedule id '%s'",
					javaDateTime(m.nextActivatedSchedule.NextActivation), m.nextActivatedSchedule.ID))
			}
		}
		return nil
	}()
	if err == nil {
		return
	}
	// dropped: NoNodeAvailableException (Cassandra storage)
	var ise *IllegalStateError
	switch {
	case errors.As(err, &ise):
		// Reaper is shutting down and the session is closed already
		logging.For(schedulingManagerLogger).Error("Error while scheduling repairs due to a connection problem with the database", "error", err)
	case lastID.IsZero():
		logging.For(schedulingManagerLogger).Error("Failed managing repair schedules", "error", err)
	default:
		logging.For(schedulingManagerLogger).Error(fmt.Sprintf("Failed managing repair schedule with id '%s'", lastID), "error", err)
	}
}

// cleanupMetricsRegistry removes the gauges of deleted schedules: RepairScheduleService's
// "<class>.millisSinceLastRepairForSchedule.<cluster>.<keyspace>.<schedule id>" and
// "<class>.unfulfilledRepairSchedule.<cluster>.<keyspace>.<schedule id>".
//
// Deviation (decision 2026-12-16): Java filters on names starting with
// "millisSinceLastRepairForSchedule", which no real gauge has (they carry the class prefix), so
// it never removes anything. Go matches the real names, both schedule gauges, and reads the
// schedule id from the last part (cleaned cluster and keyspace names hold no '.').
//
// Java: SchedulingManager.cleanupMetricsRegistry
func (m *SchedulingManager) cleanupMetricsRegistry(schedules []core.RepairSchedule) {
	prefixes := []string{
		metrics.Name(repairScheduleServiceClass, MillisSinceLastRepairMetricName) + ".",
		metrics.Name(repairScheduleServiceClass, UnfulfilledRepairScheduleMetricName) + ".",
	}
	// Cycle through the metrics registry and delete any metrics that are not in the current
	// schedules
	for _, key := range m.appCtx.Metrics.Names() {
		if !slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(key, p) }) {
			continue
		}
		id := key[strings.LastIndexByte(key, '.')+1:]
		if !slices.ContainsFunc(schedules, func(s core.RepairSchedule) bool { return s.ID.String() == id }) {
			m.appCtx.Metrics.Remove(key)
		}
	}
}

// ManageSchedule checks whether a new repair run should be started with this schedule, and
// starts it. It answers whether a new run was created and started.
//
// Java: SchedulingManager.manageSchedule
func (m *SchedulingManager) ManageSchedule(ctx context.Context, schdle core.RepairSchedule) (bool, error) {
	unit, err := m.appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, schdle.RepairUnitID)
	if err != nil {
		return false, err
	}
	overUnrepairedThreshold := m.isOverUnrepairedThreshold(unit, schdle)
	switch schdle.State {
	// Java: case ACTIVE
	case core.ScheduleStateActive:
		due, err := m.isDue(ctx, schdle, overUnrepairedThreshold)
		if err != nil {
			return false, err
		}
		if due {
			return m.startRunUnlessPostponed(ctx, schdle, unit)
		}
		// Java: else: remember the soonest activation, for logging
		if m.nextActivatedSchedule == nil || m.nextActivatedSchedule.NextActivation.After(schdle.NextActivation) {
			next := schdle
			m.nextActivatedSchedule = &next
		}
		return false, nil
	// Java: case PAUSED
	case core.ScheduleStatePaused:
		logging.For(schedulingManagerLogger).Info(fmt.Sprintf("Repair schedule '%s' is paused", schdle.ID))
		return false, nil
	// Java: default: throw new AssertionError(..)
	default:
		return false, fmt.Errorf("illegal schedule state in call to manageSchedule(..): %s", schdle.State)
	}
}

// isOverUnrepairedThreshold tells whether an incremental schedule has a percent unrepaired
// threshold and its metrics reach it.
func (m *SchedulingManager) isOverUnrepairedThreshold(unit core.RepairUnit, schdle core.RepairSchedule) bool {
	// Java: if (unit.getIncrementalRepair() && schdle.getPercentUnrepairedThreshold() > 0)
	if unit.IncrementalRepair && schdle.PercentUnrepairedThreshold > 0 {
		since := m.appCtx.Clock.Now().Add(-time.Duration(m.appCtx.Config.PercentRepairedCheckIntervalMinutes+1) * time.Minute)
		percentRepairedMetrics := m.appCtx.Storage.GetPercentRepairedMetrics(unit.ClusterName, schdle.ID, since.UnixMilli())
		maxRepaired := 100 // Java: .max().orElse(100)
		if len(percentRepairedMetrics) > 0 {
			maxRepaired = percentRepairedMetrics[0].PercentRepaired
		}
		for _, metric := range percentRepairedMetrics {
			maxRepaired = max(maxRepaired, metric.PercentRepaired)
		}
		maxUnrepairedPercent := 100 - maxRepaired
		logging.For(schedulingManagerLogger).Debug(fmt.Sprintf("Current unrepaired percent for schedule %s is %d and threshold is %d",
			schdle.ID, maxUnrepairedPercent, schdle.PercentUnrepairedThreshold))
		// Java: if (maxUnrepairedPercent >= schdle.getPercentUnrepairedThreshold())
		return maxUnrepairedPercent >= schdle.PercentUnrepairedThreshold
	}
	return false
}

// isDue tells whether an active schedule must start a run now: its next activation has passed,
// or it is over its unrepaired threshold and its last run is old enough. The last run is read
// only in the second case.
func (m *SchedulingManager) isDue(ctx context.Context, schdle core.RepairSchedule, overUnrepairedThreshold bool) (bool, error) {
	// Java: if (schdle.getNextActivation().isBeforeNow() || (overUnrepairedThreshold && ...))
	due := schdle.NextActivation.Before(m.appCtx.Clock.Now())
	if !due && overUnrepairedThreshold {
		// Java: || (overUnrepairedThreshold && lastRepairRunIsOldEnough(schdle)), short-circuited
		return m.lastRepairRunIsOldEnough(ctx, schdle)
	}
	return due, nil
}

// startRunUnlessPostponed moves the due schedule to its following activation, then creates and
// starts a run. It stores nothing when a run of the unit postpones the schedule. A ReaperError
// from creating or starting the run is logged, not returned: the answer is then false.
func (m *SchedulingManager) startRunUnlessPostponed(ctx context.Context, schdle core.RepairSchedule, unit core.RepairUnit) (bool, error) {
	schedule, err := schdle.With().WithNextActivation(schdle.FollowingActivation()).Build(schdle.ID)
	if err != nil {
		return false, err
	}

	logging.For(schedulingManagerLogger).Info(fmt.Sprintf("repair unit '%s' should be repaired based on RepairSchedule with id '%s'",
		schedule.RepairUnitID, schedule.ID))

	// Java: if (repairRunAlreadyScheduled(schedule, unit)) return false
	//
	// Deviation (decision 2026-12-18): Java stores the following activation first, so a
	// trigger postponed by an in-flight run of the unit (a manual run, another schedule's
	// run, or this schedule's own) is lost: the schedule silently skips a whole cycle
	// (scheduleDaysBetween days). Go checks first and stores nothing when postponed, so
	// the schedule stays due and fires on the first tick after the blocking run ends.
	// Every other path keeps Java's order: the activation moves before the run is
	// created, so a schedule whose run creation fails does not retry every tick.
	alreadyScheduled, err := m.repairRunAlreadyScheduled(ctx, schedule, unit)
	if err != nil {
		return false, err
	}
	if alreadyScheduled {
		return false, nil
	}

	// Java ignores updateRepairSchedule's answer.
	if _, err := m.appCtx.Storage.RepairScheduleDao().UpdateRepairSchedule(ctx, schedule); err != nil {
		return false, err
	}

	// Java: try { createNewRunForUnit; startRepairRun; return true } catch (ReaperException e)
	newRepairRun, err := m.createNewRunForUnit(ctx, schedule, unit)
	if err == nil {
		_, err = m.appCtx.RepairManager.StartRepairRun(ctx, newRepairRun)
	}
	if err == nil {
		return true, nil
	}
	var reaperErr *core.ReaperError
	if !errors.As(err, &reaperErr) {
		return false, err // Java: a RuntimeException propagates to run()
	}
	logging.For(schedulingManagerLogger).Error(reaperErr.Error(), "error", err)
	return false, nil
}

// Java: SchedulingManager.repairRunAlreadyScheduled
func (m *SchedulingManager) repairRunAlreadyScheduled(ctx context.Context, schedule core.RepairSchedule, repairUnit core.RepairUnit) (bool, error) {
	repairRuns, err := m.repairRunDao.GetRepairRunsForUnit(ctx, schedule.RepairUnitID)
	if err != nil {
		return false, err
	}
	for _, repairRun := range repairRuns {
		if repairRunBlocksSchedule(repairRun, schedule) {
			logging.For(schedulingManagerLogger).Info(fmt.Sprintf("there is repair (id %s) in state '%s' for repair unit '%s', "+
				"postponing current schedule trigger until next scheduling",
				repairRun.ID, repairRun.RunState, repairUnit.ID))
			return true, nil
		}
	}
	return false, nil
}

// Java: SchedulingManager.createNewRunForUnit
func (m *SchedulingManager) createNewRunForUnit(ctx context.Context, schedule core.RepairSchedule, repairUnit core.RepairUnit) (core.RepairRun, error) {
	cluster, err := m.appCtx.Storage.ClusterDao().GetCluster(ctx, repairUnit.ClusterName)
	if err != nil {
		return core.RepairRun{}, err
	}
	cause := getCauseName(schedule)
	return m.repairRunService.RegisterRepairRun(
		ctx,
		cluster,
		repairUnit,
		&cause,
		schedule.Owner,
		schedule.SegmentCountPerNode,
		schedule.RepairParallelism,
		schedule.Intensity,
		schedule.Adaptive)
}

// currentReaperIsSchedulingLeader tells whether this Reaper may start schedules: when several are
// running only the first of them, by Java's order of their ids, which Java calls the eldest.
//
// Java: SchedulingManager.currentReaperIsSchedulingLeader
func (m *SchedulingManager) currentReaperIsSchedulingLeader(ctx context.Context) (bool, error) {
	if !m.appCtx.IsDistributed.Load() {
		return true, nil
	}
	distributed, ok := storage.AsDistributed(m.appCtx.Storage)
	if !ok {
		return true, nil
	}
	runningReapers, err := distributed.GetRunningReapers(ctx)
	if err != nil {
		return false, err
	}
	if len(runningReapers) == 0 {
		// this should never happen, but if it does, we don't want to start a repair run
		logging.For(schedulingManagerLogger).Warn("No running reapers found but running in distributed mode." +
			" No scheduling leader can be elected and no scheduled run will start.")
		return false, nil
	}
	return m.appCtx.ReaperInstanceID == slices.MinFunc(runningReapers, core.UUID.Compare), nil
}

// lastRepairRunIsOldEnough tells whether a schedule triggered by percent repaired metrics may
// run again: it must wait for those metrics to refresh between runs, so two metrics refresh
// cycles must pass after the last run ended.
//
// Java: SchedulingManager.lastRepairRunIsOldEnough
func (m *SchedulingManager) lastRepairRunIsOldEnough(ctx context.Context, schedule core.RepairSchedule) (bool, error) {
	if schedule.PercentUnrepairedThreshold > 0 && !schedule.LastRun.IsZero() {
		lastRun, ok, err := m.repairRunDao.GetRepairRun(ctx, schedule.LastRun)
		if err != nil {
			return false, err
		}
		if ok {
			lastRunEndTime := lastRun.EndTime
			if lastRunEndTime.IsZero() {
				// Java: lastRunEndTime.plusMinutes(..) throws NullPointerException
				return false, fmt.Errorf("last run %s has no end time", lastRun.ID)
			}
			nextAllowedRunTime := lastRunEndTime.Add(
				time.Duration(m.appCtx.Config.PercentRepairedCheckIntervalMinutes*2) * time.Minute)
			currentTime := m.appCtx.Clock.Now()
			canRun := currentTime.After(nextAllowedRunTime)
			return canRun, nil
		}
	}
	return true, nil
}

// MaybeRegisterRepairRunCompleted records repairRun as the last run of the schedule it comes
// from, if any.
//
// Java: SchedulingManager.maybeRegisterRepairRunCompleted
func (m *SchedulingManager) MaybeRegisterRepairRunCompleted(ctx context.Context, repairRun core.RepairRun) error {
	dao := m.appCtx.Storage.RepairScheduleDao()
	repairSchedulesForCluster, err := dao.GetRepairSchedulesForCluster(ctx, repairRun.ClusterName)
	if err != nil {
		return err
	}
	for _, schedule := range repairSchedulesForCluster {
		if !repairRunComesFromSchedule(repairRun, schedule) {
			continue
		}
		updated, err := schedule.With().WithLastRun(repairRun.ID).Build(schedule.ID)
		if err != nil {
			return err
		}
		_, err = dao.UpdateRepairSchedule(ctx, updated)
		return err
	}
	return nil
}

// randomInitialDelay is Java's ThreadLocalRandom.current().nextLong(1000, 2000) milliseconds.
func randomInitialDelay() time.Duration {
	return time.Duration(1000+rand.Int64N(1000)) * time.Millisecond //nolint:gosec // G404: start-up jitter of the scheduler, not a secret
}
