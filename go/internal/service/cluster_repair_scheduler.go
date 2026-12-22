package service

// Java member                                   | Go member                         | Notes
// LOG                                           | logging.For(clusterRepairSchedulerLogger) | Java's message texts, rendered with fmt.Sprintf.
// REPAIR_OWNER                                  | autoSchedulingRepairOwner         |
// SYSTEM_KEYSPACE_PREFIX                        | systemKeyspacePrefix              |
// context, repairUnitService, repairScheduleService | appCtx, repairUnitService, repairScheduleService |
// ClusterRepairScheduler(context, repairRunDao) | NewClusterRepairScheduler         | Returns RepairScheduleService's construction error (gauge registration).
// scheduleRepairs                               | ScheduleRepairs                   | ReaperException and the lambdas' RuntimeExceptions → returned error.
// nextActivationStartDate                       | nextActivationStartDate           | Time from appCtx.Clock. hasScheduleSpreadPeriod() dropped: a zero spread adds nothing.
// deleteRepairSchedule                          | deleteRepairSchedule              | DAO and service errors returned.
// keyspaceCandidateForRepair                    | keyspaceCandidateForRepair        |
// createRepairSchedule                          | createRepairSchedule              | subrangeIncrementalRepair and repairThreadCount are Java's defaults (see below).
// ScheduledRepairDiffView                       | scheduledRepairDiffView           | Guava/Java HashSet iteration orders kept (javaHashSetOrder): they decide the spread slots.
// ScheduledRepairDiffView.compareWithExistingSchedules | compareWithExistingSchedules |
// ScheduledRepairDiffView.keyspacesWithoutSchedules | keyspacesThatRequireSchedules (field) |
// ScheduledRepairDiffView.keyspacesDeleted      | keyspacesDeleted (field)          |
// ScheduledRepairDiffView.keyspacesThatHaveSchedules | keyspacesThatHaveSchedules   |
// ScheduledRepairDiffView.keyspacesInCluster    | keyspacesInCluster                | IllegalArgumentException → *IllegalArgumentError.

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// clusterRepairSchedulerLogger is the Java logger name of the code ported from ClusterRepairScheduler.
const clusterRepairSchedulerLogger = "io.cassandrareaper.service.ClusterRepairScheduler"

const (
	autoSchedulingRepairOwner = "auto-scheduling"
	systemKeyspacePrefix      = "system"

	// autoSchedulingSubrangeIncrementalRepair is autoScheduling.subrangeIncrementalRepair, which
	// the Docker image's cassandra-reaper.yml never sets, so it is always Java's default.
	autoSchedulingSubrangeIncrementalRepair = false
	// autoSchedulingRepairThreadCount is the top-level repairThreadCount, which the image's
	// cassandra-reaper.yml never sets, so it is always Java's default.
	autoSchedulingRepairThreadCount = 1
)

// ClusterRepairScheduler creates repair schedules for the keyspaces of a cluster that have none,
// and deletes the schedules of keyspaces that no longer exist.
//
// Java: ClusterRepairScheduler
type ClusterRepairScheduler struct {
	appCtx                *AppContext
	repairUnitService     *RepairUnitService
	repairScheduleService *RepairScheduleService
}

// NewClusterRepairScheduler builds the repair unit and repair schedule services on appCtx.
//
// Java: ClusterRepairScheduler.<init>
func NewClusterRepairScheduler(ctx context.Context, appCtx *AppContext, repairRunDao storage.RepairRunDAO) (*ClusterRepairScheduler, error) {
	repairScheduleService, err := NewRepairScheduleService(ctx, appCtx, repairRunDao)
	if err != nil {
		return nil, err
	}
	return &ClusterRepairScheduler{
		appCtx:                appCtx,
		repairUnitService:     NewRepairUnitService(appCtx),
		repairScheduleService: repairScheduleService,
	}, nil
}

// ScheduleRepairs deletes the schedules of the cluster's vanished keyspaces and schedules every
// candidate keyspace without one, spreading their first activations. An excluded cluster is
// left alone.
//
// Java: ClusterRepairScheduler.scheduleRepairs
func (s *ClusterRepairScheduler) ScheduleRepairs(ctx context.Context, cluster core.Cluster) error {
	excludedClusters := make([]string, 0, len(s.appCtx.Config.AutoScheduling.ExcludedClusters))
	for _, name := range s.appCtx.Config.AutoScheduling.ExcludedClusters {
		excludedClusters = append(excludedClusters, core.ToSymbolicName(name))
	}
	if slices.Contains(excludedClusters, cluster.Name) {
		logging.For(clusterRepairSchedulerLogger).Debug(fmt.Sprintf("Not creating schedules for excluded cluster %s.", cluster.Name))
		return nil
	}
	scheduleIndex := 0
	schedulesDiff, err := compareWithExistingSchedules(ctx, s.appCtx, cluster)
	if err != nil {
		return err
	}
	for _, keyspace := range schedulesDiff.keyspacesDeleted {
		if err := s.deleteRepairSchedule(ctx, cluster, keyspace); err != nil {
			return err
		}
	}
	for _, keyspace := range schedulesDiff.keyspacesThatRequireSchedules {
		if !s.keyspaceCandidateForRepair(ctx, cluster, keyspace) {
			continue
		}
		next := s.nextActivationStartDate(scheduleIndex) // Java: scheduleIndex.getAndIncrement()
		scheduleIndex++
		if err := s.createRepairSchedule(ctx, cluster, keyspace, next); err != nil {
			return err
		}
	}
	return nil
}

// Java: ClusterRepairScheduler.nextActivationStartDate
func (s *ClusterRepairScheduler) nextActivationStartDate(scheduleIndex int) time.Time {
	auto := s.appCtx.Config.AutoScheduling
	timeBeforeFirstSchedule := s.appCtx.Clock.Now().Add(auto.TimeBeforeFirstSchedule)

	// Java: if (hasScheduleSpreadPeriod()) — the period is null only when unset, and Go's zero
	// value adds nothing, so the sum is the same either way.
	return timeBeforeFirstSchedule.Add(time.Duration(scheduleIndex) * auto.ScheduleSpreadPeriod)
}

// Java: ClusterRepairScheduler.deleteRepairSchedule
func (s *ClusterRepairScheduler) deleteRepairSchedule(ctx context.Context, cluster core.Cluster, keyspace string) error {
	scheduleCollection, err := s.appCtx.Storage.RepairScheduleDao().
		GetRepairSchedulesForClusterAndKeyspace(ctx, cluster.Name, keyspace)
	if err != nil {
		return err
	}
	for _, repairSchedule := range scheduleCollection {
		if err := s.repairScheduleService.DeleteRepairSchedule(ctx, repairSchedule.ID); err != nil {
			return err
		}
		logging.For(clusterRepairSchedulerLogger).Info(fmt.Sprintf("Scheduled repair deleted: %s", repairSchedule))
	}
	return nil
}

// Java: ClusterRepairScheduler.keyspaceCandidateForRepair
func (s *ClusterRepairScheduler) keyspaceCandidateForRepair(ctx context.Context, cluster core.Cluster, keyspace string) bool {
	if strings.HasPrefix(strings.ToLower(keyspace), systemKeyspacePrefix) ||
		slices.Contains(s.appCtx.Config.AutoScheduling.ExcludedKeyspaces, keyspace) {
		logging.For(clusterRepairSchedulerLogger).Debug(fmt.Sprintf("Scheduled repair skipped for system keyspace %s in cluster %s.",
			keyspace, cluster.Name))
		return false
	}
	if len(s.repairUnitService.GetTableNamesForKeyspace(ctx, cluster, keyspace)) == 0 {
		logging.For(clusterRepairSchedulerLogger).Warn(fmt.Sprintf(
			"No tables found for keyspace %s in cluster %s. No repair will be scheduled for this keyspace.",
			keyspace, cluster.Name))
		return false
	}
	return true
}

// Java: ClusterRepairScheduler.createRepairSchedule
func (s *ClusterRepairScheduler) createRepairSchedule(ctx context.Context, cluster core.Cluster, keyspace string, nextActivationTime time.Time) error {
	cfg := s.appCtx.Config
	incrementalRepair := cfg.AutoScheduling.Incremental
	subrangeIncrementalRepair := autoSchedulingSubrangeIncrementalRepair

	builder := core.NewRepairUnitBuilder().
		WithClusterName(cluster.Name).
		WithKeyspaceName(keyspace).
		WithIncrementalRepair(incrementalRepair).
		WithSubrangeIncrementalRepair(subrangeIncrementalRepair).
		WithRepairThreadCount(autoSchedulingRepairThreadCount).
		WithTimeout(cfg.HangingRepairTimeoutMins)

	repairUnit, ok, err := s.repairUnitService.GetOrCreateRepairUnit(ctx, cluster, builder, false)
	if err != nil {
		return err
	}
	if !ok {
		return &core.ReaperError{Message: "No value present"} // Java: Optional.get()
	}
	repairSchedule, err := s.repairScheduleService.StoreNewRepairSchedule(
		ctx,
		cluster,
		repairUnit,
		cfg.ScheduleDaysBetween,
		nextActivationTime,
		autoSchedulingRepairOwner,
		cfg.SegmentCountPerNode,
		cfg.RepairParallelism,
		cfg.RepairIntensity,
		false,
		cfg.AutoScheduling.Adaptive,
		cfg.AutoScheduling.PercentUnrepairedThreshold)
	if err != nil {
		return err
	}
	logging.For(clusterRepairSchedulerLogger).Info(fmt.Sprintf("Scheduled repair created: %s", repairSchedule))
	return nil
}

// scheduledRepairDiffView compares a cluster's keyspaces with the keyspaces that have a
// schedule. Both lists keep the iteration order of Java's ImmutableSet copies.
//
// Java: ClusterRepairScheduler.ScheduledRepairDiffView
type scheduledRepairDiffView struct {
	keyspacesThatRequireSchedules []string
	keyspacesDeleted              []string
}

// Java: ScheduledRepairDiffView.compareWithExistingSchedules (and its constructor)
func compareWithExistingSchedules(ctx context.Context, appCtx *AppContext, cluster core.Cluster) (scheduledRepairDiffView, error) {
	allKeyspacesInCluster, err := keyspacesInCluster(ctx, appCtx, cluster)
	if err != nil {
		return scheduledRepairDiffView{}, err
	}
	keyspacesThatHaveSchedules, err := keyspacesThatHaveSchedules(ctx, appCtx, cluster)
	if err != nil {
		return scheduledRepairDiffView{}, err
	}
	return scheduledRepairDiffView{
		keyspacesThatRequireSchedules: setDifference(allKeyspacesInCluster, keyspacesThatHaveSchedules),
		keyspacesDeleted:              setDifference(keyspacesThatHaveSchedules, allKeyspacesInCluster),
	}, nil
}

// setDifference is Guava's Sets.difference(a, b): a's elements not in b, in a's order.
func setDifference(a, b []string) []string {
	var out []string
	for _, e := range a {
		if !slices.Contains(b, e) {
			out = append(out, e)
		}
	}
	return out
}

// Java: ScheduledRepairDiffView.keyspacesThatHaveSchedules
func keyspacesThatHaveSchedules(ctx context.Context, appCtx *AppContext, cluster core.Cluster) ([]string, error) {
	currentSchedules, err := appCtx.Storage.RepairScheduleDao().GetRepairSchedulesForCluster(ctx, cluster.Name)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(currentSchedules))
	for _, repairSchedule := range currentSchedules {
		unit, err := appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, repairSchedule.RepairUnitID)
		if err != nil {
			return nil, err
		}
		names = append(names, unit.KeyspaceName)
	}
	return javaHashSetOrder(names), nil // Java: Collectors.toSet()
}

// Java: ScheduledRepairDiffView.keyspacesInCluster
func keyspacesInCluster(ctx context.Context, appCtx *AppContext, cluster core.Cluster) ([]string, error) {
	keyspaces, err := appCtx.ClusterFacade.GetKeyspaces(ctx, cluster)
	if err != nil {
		return nil, err
	}
	if len(keyspaces) == 0 {
		message := fmt.Sprintf("No keyspace found in cluster %s", cluster.Name)
		logging.For(clusterRepairSchedulerLogger).Debug(message)
		return nil, &IllegalArgumentError{Message: message}
	}
	return javaHashSetOrder(keyspaces), nil // Java: Sets.newHashSet(keyspaces)
}
