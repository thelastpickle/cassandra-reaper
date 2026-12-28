package service

// Java member                                | Go member                                    | Notes
// LOG                                        | logging.For(repairScheduleServiceLogger)     | Java's message texts, rendered with fmt.Sprintf.
// MILLIS_SINCE_LAST_REPAIR_METRIC_NAME       | MillisSinceLastRepairMetricName              |
// UNFULFILLED_REPAIR_SCHEDULE_METRIC_NAME    | UnfulfilledRepairScheduleMetricName          |
// context, repairUnitService, repairRunDao   | appCtx, repairUnitService, repairRunDao      |
// create (and the private constructor)       | NewRepairScheduleService                     | Registers every stored schedule's gauges on each call, as Java; storage errors are returned.
// conflictingRepairSchedule                  | ConflictingRepairSchedule                    | Optional → (schedule, found, err). checkState → *IllegalStateError{""}.
// identicalRepairUnit                        | IdenticalRepairUnit                          | As ConflictingRepairSchedule.
// storeNewRepairSchedule                     | StoreNewRepairSchedule                       | checkArgument → *IllegalArgumentError with Guava's filled message; the conflict check runs only when !force.
// deleteRepairSchedule                       | DeleteRepairSchedule                         | The DAO's found flag is ignored, as Java ignores the return.
// registerRepairScheduleMetrics              | registerRepairScheduleMetrics                |
// registerScheduleMetrics                    | registerScheduleMetrics                      | containsKey + register → Gauge with its name-taken error ignored. A missing schedule is a *core.ReaperError "No value present" (Optional.get()).
// unregisterScheduleMetrics                  | unregisterScheduleMetrics                    | containsKey + remove → Remove (a no-op on an unknown name).
// getMillisSinceLastRepairForScheduleAsLong  | getMillisSinceLastRepairForScheduleAsLong    | orElseThrow → *IllegalArgumentError "Repair schedule not found". Time from appCtx.Clock.
// getMillisSinceLastRepairForSchedule        | getMillisSinceLastRepairForSchedule          | Gauge<Long> → func() float64; an error is logged at Debug and reads NaN (Java throws from getValue()).
// getUnfulfilledRepairSchedule               | getUnfulfilledRepairSchedule                 | Gauge<Integer> → func() (int, error); the registered gauge wraps it as above.
// findLastCompletedRepairRun                 | findLastCompletedRepairRun                   | Optional<UUID> → (id, found, err). min(RepairRun::compareTo) → core.RepairRun.CompareAt with appCtx.Clock.Now(). Only called when lastRun is not set (Java bug fixed, 2026-12-16).
// updateScheduleMetricsAfterRepair           | UpdateScheduleMetricsAfterRepair             | Returns the DAO error or the Gauge error.
// metricName                                 | scheduleMetricName                           | Renamed: repair_runner.go already declares metricName in this package.

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// repairScheduleServiceLogger is the Java logger name of the code ported from RepairScheduleService.
const repairScheduleServiceLogger = "io.cassandrareaper.service.RepairScheduleService"

const (
	// MillisSinceLastRepairMetricName names the gauge of the millis since a schedule's last
	// completed repair.
	MillisSinceLastRepairMetricName = "millisSinceLastRepairForSchedule"
	// UnfulfilledRepairScheduleMetricName names the gauge that is 1 when a schedule missed its
	// cycle window.
	UnfulfilledRepairScheduleMetricName = "unfulfilledRepairSchedule"

	repairScheduleServiceClass = "io.cassandrareaper.service.RepairScheduleService"

	// unfulfilledRecentRepairWindowMillis is one year. Java writes 365 * 24 * 60 * 60 * 1000 as an
	// int expression, which overflows to 1471228928 ms (~17.03 days); Go uses the year Java meant
	// (decision 2026-12-16, tickets README "Open decisions").
	unfulfilledRecentRepairWindowMillis int64 = 365 * 24 * 60 * 60 * 1000
)

// RepairScheduleService stores and deletes repair schedules and keeps their gauges.
//
// Java: RepairScheduleService
type RepairScheduleService struct {
	appCtx            *AppContext
	repairUnitService *RepairUnitService
	repairRunDao      storage.RepairRunDAO
}

// NewRepairScheduleService returns a service and registers the gauges of every stored
// schedule.
//
// Java: RepairScheduleService.create
func NewRepairScheduleService(ctx context.Context, appCtx *AppContext, repairRunDao storage.RepairRunDAO) (*RepairScheduleService, error) {
	s := &RepairScheduleService{
		appCtx:            appCtx,
		repairUnitService: NewRepairUnitService(appCtx),
		repairRunDao:      repairRunDao,
	}
	all, err := appCtx.Storage.RepairScheduleDao().GetAllRepairSchedules(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.registerRepairScheduleMetrics(ctx, all); err != nil {
		return nil, err
	}
	return s, nil
}

// ConflictingRepairSchedule returns the first schedule on the builder's cluster and keyspace
// whose unit conflicts with the builder.
//
// Java: RepairScheduleService.conflictingRepairSchedule
func (s *RepairScheduleService) ConflictingRepairSchedule(ctx context.Context, cluster core.Cluster, repairUnit core.RepairUnitBuilder) (core.RepairSchedule, bool, error) {
	return s.firstMatchingSchedule(ctx, cluster, repairUnit, s.repairUnitService.ConflictingUnits)
}

// IdenticalRepairUnit returns the first schedule on the builder's cluster and keyspace whose
// unit is identical to the builder.
//
// Java: RepairScheduleService.identicalRepairUnit
func (s *RepairScheduleService) IdenticalRepairUnit(ctx context.Context, cluster core.Cluster, repairUnit core.RepairUnitBuilder) (core.RepairSchedule, bool, error) {
	return s.firstMatchingSchedule(ctx, cluster, repairUnit, s.repairUnitService.IdenticalUnits)
}

// unitMatcher compares a stored unit with a builder on the same cluster and keyspace.
type unitMatcher func(ctx context.Context, cluster core.Cluster, unit core.RepairUnit, builder core.RepairUnitBuilder) (bool, error)

// firstMatchingSchedule returns the first schedule on the builder's cluster and keyspace whose
// unit matches the builder. The units of the schedules after it are not read.
func (s *RepairScheduleService) firstMatchingSchedule(ctx context.Context, cluster core.Cluster, repairUnit core.RepairUnitBuilder, matches unitMatcher) (core.RepairSchedule, bool, error) {
	repairSchedules, err := s.appCtx.Storage.RepairScheduleDao().
		GetRepairSchedulesForClusterAndKeyspace(ctx, repairUnit.ClusterName, repairUnit.KeyspaceName)
	if err != nil {
		return core.RepairSchedule{}, false, err
	}
	for _, sched := range repairSchedules {
		repairUnitForSched, err := s.appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, sched.RepairUnitID)
		if err != nil {
			return core.RepairSchedule{}, false, err
		}
		if repairUnitForSched.ClusterName != repairUnit.ClusterName {
			return core.RepairSchedule{}, false, &IllegalStateError{}
		}
		if repairUnitForSched.KeyspaceName != repairUnit.KeyspaceName {
			return core.RepairSchedule{}, false, &IllegalStateError{}
		}

		// if the schedule is identical, return immediately (conflicting, for ConflictingRepairSchedule)
		matching, err := matches(ctx, cluster, repairUnitForSched, repairUnit)
		if err != nil {
			return core.RepairSchedule{}, false, err
		}
		if matching {
			return sched, true, nil
		}
	}
	return core.RepairSchedule{}, false, nil
}

// StoreNewRepairSchedule stores a new schedule of repairUnit and registers its gauges. Unless
// force is set, a schedule conflicting with the unit is an *IllegalArgumentError.
//
// Expected to have called first ConflictingRepairSchedule.
//
// Java: RepairScheduleService.storeNewRepairSchedule
func (s *RepairScheduleService) StoreNewRepairSchedule(
	ctx context.Context,
	cluster core.Cluster,
	repairUnit core.RepairUnit,
	daysBetween int,
	nextActivation time.Time,
	owner string,
	segmentCountPerNode int,
	repairParallelism core.RepairParallelism,
	intensity float64,
	force bool,
	adaptive bool,
	percentUnrepairedThreshold int,
) (core.RepairSchedule, error) {
	if !force { // Java: force || !conflicting... short-circuits
		_, conflicting, err := s.ConflictingRepairSchedule(ctx, cluster, repairUnit.With())
		if err != nil {
			return core.RepairSchedule{}, err
		}
		if conflicting {
			return core.RepairSchedule{}, &IllegalArgumentError{Message: fmt.Sprintf(
				"A repair schedule already exists for cluster \"%s\", keyspace \"%s\", and column families: %s",
				cluster.Name, repairUnit.KeyspaceName, javaList(repairUnit.ColumnFamilies))}
		}
	}

	scheduleBuilder := core.NewRepairScheduleBuilder(repairUnit.ID).
		WithDaysBetween(daysBetween).
		WithNextActivation(nextActivation).
		WithRepairParallelism(repairParallelism).
		WithIntensity(intensity).
		WithSegmentCountPerNode(segmentCountPerNode).
		WithOwner(owner).
		WithAdaptive(adaptive).
		WithPercentUnrepairedThreshold(percentUnrepairedThreshold)

	repairSchedule, err := s.appCtx.Storage.RepairScheduleDao().AddRepairSchedule(ctx, scheduleBuilder)
	if err != nil {
		return core.RepairSchedule{}, err
	}
	if err := s.registerScheduleMetrics(ctx, repairSchedule.ID); err != nil {
		return core.RepairSchedule{}, err
	}
	return repairSchedule, nil
}

// DeleteRepairSchedule unregisters the schedule's gauges and deletes it. An unknown id is a
// no-op.
//
// Java: RepairScheduleService.deleteRepairSchedule
func (s *RepairScheduleService) DeleteRepairSchedule(ctx context.Context, repairScheduleID core.UUID) error {
	if err := s.unregisterScheduleMetrics(ctx, repairScheduleID); err != nil {
		return err
	}
	_, _, err := s.appCtx.Storage.RepairScheduleDao().DeleteRepairSchedule(ctx, repairScheduleID) // Java ignores the result
	return err
}

// Java: RepairScheduleService.registerRepairScheduleMetrics
func (s *RepairScheduleService) registerRepairScheduleMetrics(ctx context.Context, allRepairSchedules []core.RepairSchedule) error {
	for _, schedule := range allRepairSchedules {
		if err := s.registerScheduleMetrics(ctx, schedule.ID); err != nil {
			return err
		}
	}
	return nil
}

// Java: RepairScheduleService.registerScheduleMetrics
func (s *RepairScheduleService) registerScheduleMetrics(ctx context.Context, repairScheduleID core.UUID) error {
	schedule, ok, err := s.appCtx.Storage.RepairScheduleDao().GetRepairSchedule(ctx, repairScheduleID)
	if err != nil {
		return err
	}
	if !ok {
		return &core.ReaperError{Message: "No value present"} // Java: Optional.get()
	}
	repairUnit, err := s.appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, schedule.RepairUnitID)
	if err != nil {
		return err
	}

	// Initialize lastRun from repair history if not set
	// This ensures metrics are accurate after restart
	logging.For(repairScheduleServiceLogger).Debug(fmt.Sprintf("Last run for schedule %s is %s", schedule.ID, javaUUID(schedule.LastRun)))

	// Deviation (decision 2026-12-16): Java overwrites lastRun whenever history has a DONE run,
	// contrary to its own comment; Go only fills a lastRun that is not set.
	var lastCompletedRun core.UUID
	found := false
	if schedule.LastRun.IsZero() {
		lastCompletedRun, found, err = s.findLastCompletedRepairRun(ctx, repairUnit.ID)
		if err != nil {
			return err
		}
	}
	if found {
		updatedSchedule, err := schedule.With().WithLastRun(lastCompletedRun).Build(schedule.ID)
		if err != nil {
			return err
		}
		if _, err := s.appCtx.Storage.RepairScheduleDao().UpdateRepairSchedule(ctx, updatedSchedule); err != nil {
			return err
		}
		schedule = updatedSchedule
	}

	metricName := scheduleMetricName(MillisSinceLastRepairMetricName, repairUnit.ClusterName,
		repairUnit.KeyspaceName, schedule.ID)
	// Java: containsKey check. Gauge only errors when the name is taken.
	_ = s.appCtx.Metrics.Gauge(metricName, s.getMillisSinceLastRepairForSchedule(schedule.ID)) //nolint:contextcheck // a gauge is read by scrapes, long after ctx has ended

	unfulfilledRepairScheduleMetricName := scheduleMetricName(UnfulfilledRepairScheduleMetricName,
		repairUnit.ClusterName, repairUnit.KeyspaceName, schedule.ID)
	// Java: containsKey check. Gauge only errors when the name is taken.
	_ = s.appCtx.Metrics.Gauge(unfulfilledRepairScheduleMetricName,
		s.unfulfilledGauge(schedule.ID)) //nolint:contextcheck // a gauge is read by scrapes, long after ctx has ended
	return nil
}

// Java: RepairScheduleService.unregisterScheduleMetrics
func (s *RepairScheduleService) unregisterScheduleMetrics(ctx context.Context, repairScheduleID core.UUID) error {
	sched, ok, err := s.appCtx.Storage.RepairScheduleDao().GetRepairSchedule(ctx, repairScheduleID)
	if err != nil || !ok {
		return err
	}
	repairUnit, err := s.appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, sched.RepairUnitID)
	if err != nil {
		return err
	}
	// Java: containsKey check before each remove; Remove of an unknown name is a no-op.
	s.appCtx.Metrics.Remove(scheduleMetricName(MillisSinceLastRepairMetricName,
		repairUnit.ClusterName, repairUnit.KeyspaceName, sched.ID))
	s.appCtx.Metrics.Remove(scheduleMetricName(UnfulfilledRepairScheduleMetricName,
		repairUnit.ClusterName, repairUnit.KeyspaceName, sched.ID))
	return nil
}

// Java: RepairScheduleService.getMillisSinceLastRepairForScheduleAsLong
func (s *RepairScheduleService) getMillisSinceLastRepairForScheduleAsLong(ctx context.Context, repairSchedule core.UUID) (int64, error) {
	schedule, ok, err := s.appCtx.Storage.RepairScheduleDao().GetRepairSchedule(ctx, repairSchedule)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, &IllegalArgumentError{Message: "Repair schedule not found"}
	}

	now := s.appCtx.Clock.Now().UnixMilli()
	latestRepairUUID := schedule.LastRun
	if latestRepairUUID.IsZero() {
		return now, nil // Return epoch if no repairs from this schedule were completed
	}
	run, found, err := s.repairRunDao.GetRepairRun(ctx, latestRepairUUID)
	if err != nil {
		return 0, err
	}
	if !found || run.EndTime.IsZero() {
		return now, nil // Return epoch if no repairs from this schedule were completed
	}
	return now - run.EndTime.UnixMilli(), nil
}

// Java: RepairScheduleService.getMillisSinceLastRepairForSchedule
func (s *RepairScheduleService) getMillisSinceLastRepairForSchedule(repairSchedule core.UUID) func() float64 {
	return func() float64 {
		v, err := s.getMillisSinceLastRepairForScheduleAsLong(context.Background(), repairSchedule)
		if err != nil {
			logging.For(repairScheduleServiceLogger).Debug(fmt.Sprintf("Gauge %s failed for schedule %s: %s", MillisSinceLastRepairMetricName,
				repairSchedule, err))
			return math.NaN()
		}
		return float64(v)
	}
}

// unfulfilledGauge is getUnfulfilledRepairSchedule as a registered gauge: an error reads NaN.
func (s *RepairScheduleService) unfulfilledGauge(repairSchedule core.UUID) func() float64 {
	f := s.getUnfulfilledRepairSchedule(repairSchedule)
	return func() float64 {
		v, err := f()
		if err != nil {
			logging.For(repairScheduleServiceLogger).Debug(fmt.Sprintf("Gauge %s failed for schedule %s: %s", UnfulfilledRepairScheduleMetricName,
				repairSchedule, err))
			return math.NaN()
		}
		return float64(v)
	}
}

// getUnfulfilledRepairSchedule returns the body of the unfulfilled gauge: 1 when the schedule
// missed its cycle window plus 10% grace, else 0.
//
// Java: RepairScheduleService.getUnfulfilledRepairSchedule
func (s *RepairScheduleService) getUnfulfilledRepairSchedule(repairSchedule core.UUID) func() (int, error) {
	return func() (int, error) {
		ctx := context.Background()
		schedule, ok, err := s.appCtx.Storage.RepairScheduleDao().GetRepairSchedule(ctx, repairSchedule)
		if err != nil {
			return 0, err
		}
		if !ok {
			return 0, &IllegalArgumentError{Message: "Repair schedule not found"}
		}

		// Cases where it is not relevant to check if the repair schedule is unfulfilled
		if schedule.DaysBetween == 0 ||
			schedule.State == core.ScheduleStatePaused ||
			schedule.State == core.ScheduleStateDeleted {
			return 0, nil
		}

		now := s.appCtx.Clock.Now().UnixMilli()
		intervalInMillis := int64(schedule.DaysBetween) * 24 * 60 * 60 * 1000
		graceInMillis := intervalInMillis / 10
		allowedDelayInMillis := intervalInMillis + graceInMillis
		nextActivation := schedule.NextActivation
		millisSinceLastRepair, err := s.getMillisSinceLastRepairForScheduleAsLong(ctx, repairSchedule)
		if err != nil {
			return 0, err
		}

		// If the last repair was more than a year ago, we don't care about the cycle window, means it
		// didn't run at all
		if millisSinceLastRepair < unfulfilledRecentRepairWindowMillis {
			unfulfilled := millisSinceLastRepair > allowedDelayInMillis
			if unfulfilled {
				millisPastNextActivation := "null"
				if !nextActivation.IsZero() {
					millisPastNextActivation = fmt.Sprint(now - nextActivation.UnixMilli())
				}
				logging.For(repairScheduleServiceLogger).Debug(fmt.Sprintf(
					"Setting %s=1 for schedule %s because last completed repair is older than the allowed cycle window "+
						"(state=%s, daysBetween=%d, intervalInMillis=%d, graceInMillis=%d, allowedDelayInMillis=%d, "+
						"now=%d,"+
						"millisSinceLastRepair=%d, nextActivation=%s, millisPastNextActivation=%s)",
					UnfulfilledRepairScheduleMetricName, schedule.ID, schedule.State, schedule.DaysBetween,
					intervalInMillis, graceInMillis, allowedDelayInMillis, now, millisSinceLastRepair,
					javaDateTime(nextActivation), millisPastNextActivation))
			}
			return boolToInt(unfulfilled), nil
		}

		if !nextActivation.IsZero() {
			millisPastNextActivation := now - nextActivation.UnixMilli()
			unfulfilled := millisPastNextActivation > allowedDelayInMillis
			if unfulfilled {
				logging.For(repairScheduleServiceLogger).Debug(fmt.Sprintf(
					"Setting %s=1 for schedule %s because there is no completed repair in the schedule state and the "+
						"next activation is older than the allowed cycle window "+
						"(state=%s, daysBetween=%d, intervalInMillis=%d, graceInMillis=%d, allowedDelayInMillis=%d, "+
						"now=%d, "+
						"nextActivation=%s, millisPastNextActivation=%d)",
					UnfulfilledRepairScheduleMetricName, schedule.ID, schedule.State, schedule.DaysBetween,
					intervalInMillis, graceInMillis, allowedDelayInMillis, now,
					javaDateTime(nextActivation), millisPastNextActivation))
			}
			return boolToInt(unfulfilled), nil
		}

		return 0, nil
	}
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// javaUUID renders a nullable UUID as Java's string concatenation does: "null" for zero.
func javaUUID(id core.UUID) string {
	if id.IsZero() {
		return "null"
	}
	return id.String()
}

// findLastCompletedRepairRun returns the id of the latest DONE run of the unit that has an
// end time. RepairRun.compareTo sorts latest first, so Java's min is the latest run.
//
// Java: RepairScheduleService.findLastCompletedRepairRun
func (s *RepairScheduleService) findLastCompletedRepairRun(ctx context.Context, repairUnitID core.UUID) (core.UUID, bool, error) {
	repairRuns, err := s.repairRunDao.GetRepairRunsForUnit(ctx, repairUnitID)
	if err != nil {
		return core.UUID{}, false, err
	}
	now := s.appCtx.Clock.Now()
	var latest core.RepairRun
	found := false
	for _, run := range repairRuns {
		if run.RunState != core.RunStateDone || run.EndTime.IsZero() {
			continue
		}
		if !found || run.CompareAt(latest, now) < 0 {
			latest, found = run, true
		}
	}
	return latest.ID, found, nil
}

// UpdateScheduleMetricsAfterRepair re-registers the schedule's gauges after a run completed:
// the millis gauge counts from repairRunCompleted, the unfulfilled gauge is registered afresh.
// An unknown schedule does nothing.
//
// Java: RepairScheduleService.updateScheduleMetricsAfterRepair
func (s *RepairScheduleService) UpdateScheduleMetricsAfterRepair(ctx context.Context, scheduleID core.UUID, repairRunCompleted time.Time) error {
	schedule, ok, err := s.appCtx.Storage.RepairScheduleDao().GetRepairSchedule(ctx, scheduleID)
	if err != nil || !ok {
		return err
	}
	repairUnit, err := s.appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, schedule.RepairUnitID)
	if err != nil {
		return err
	}

	metricName := scheduleMetricName(MillisSinceLastRepairMetricName, repairUnit.ClusterName,
		repairUnit.KeyspaceName, scheduleID)

	// Remove the old dynamic gauge and register a new static one with the completion time
	s.appCtx.Metrics.Remove(metricName)
	completedMillis := repairRunCompleted.UnixMilli()
	clock := s.appCtx.Clock
	if err := s.appCtx.Metrics.Gauge(metricName, func() float64 {
		return float64(clock.Now().UnixMilli() - completedMillis)
	}); err != nil {
		return err
	}

	unfulfilledRepairScheduleMetricName := scheduleMetricName(UnfulfilledRepairScheduleMetricName,
		repairUnit.ClusterName, repairUnit.KeyspaceName, scheduleID)

	// Re-register the unfulfilled metric as well to reflect the latest state
	s.appCtx.Metrics.Remove(unfulfilledRepairScheduleMetricName)
	return s.appCtx.Metrics.Gauge(unfulfilledRepairScheduleMetricName,
		s.unfulfilledGauge(scheduleID)) //nolint:contextcheck // a gauge is read by scrapes, long after ctx has ended
}

// Java: RepairScheduleService.metricName
func scheduleMetricName(metric, clusterName, keyspaceName string, scheduleID core.UUID) string {
	return metrics.Name(repairScheduleServiceClass, metric, metrics.CleanName(clusterName),
		metrics.CleanName(keyspaceName), scheduleID.String())
}
