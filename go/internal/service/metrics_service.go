package service

// Only the percent-repaired part of MetricsService is ported: Heart's single-instance path calls
// nothing else. MetricsServiceTest is not ported (it covers tpstats, dropped messages and
// latencies only).
//
// Java member                          | Go member                          | Notes
// LOG                                  | logging.For(metricsServiceLogger)  | Java's message text.
// context, repairUnitService           | appCtx, repairUnitService          |
// clusterFacade (ClusterFacade.create) | appCtx.ClusterFacade               | One facade built at wiring.
// localClusterName                     | (none)                             | dropped: SIDECAR only (getNode's local node).
// objectMapper                         | (none)                             | Served only the dropped compaction stats.
// create                               | NewMetricsService                  | Java looks up the local cluster name in SIDECAR mode: dropped.
// getTpStats, getDroppedMessages, getClientRequestLatencies | (none)    | Dropped: tpstats, dropped messages and latencies are not ported (RGO-17).
// grabAndStoreGenericMetrics           | (none)                             | dropped: distributed-only (IDistributedStorage.storeMetrics).
// grabAndStoreCompactionStats          | (none)                             | dropped: distributed-only (operations DAO).
// getNode                              | (none)                             | The node is always given: the empty Optional (local node) is SIDECAR only, dropped.
// grabAndStorePercentRepairedMetrics   | GrabAndStorePercentRepairedMetrics | Errors from the steps Java declares as ReaperException are returned as *core.ReaperError. The cluster is read from storage (Go's Node carries only its name).

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// metricsServiceLogger is the Java logger name of the code ported from MetricsService.
const metricsServiceLogger = "io.cassandrareaper.service.MetricsService"

// MetricsService collects and stores percent-repaired metrics for incremental schedules.
//
// Java: MetricsService
type MetricsService struct {
	appCtx            *AppContext
	repairUnitService *RepairUnitService
}

// NewMetricsService returns a metrics service using appCtx's storage and cluster facade.
//
// Java: MetricsService.create
func NewMetricsService(appCtx *AppContext) *MetricsService {
	return &MetricsService{appCtx: appCtx, repairUnitService: NewRepairUnitService(appCtx)}
}

// asReaperError returns err as a *core.ReaperError, wrapping it unless it already is one: what
// Java declares as `throws ReaperException`.
func asReaperError(err error) error {
	var re *core.ReaperError
	if errors.As(err, &re) {
		return re
	}
	return core.WrapReaperError(err)
}

// GrabAndStorePercentRepairedMetrics collects node's percent-repaired metrics for the keyspace
// of sched's unit and stores the smallest among the unit's tables, truncated to an int.
//
// Java: MetricsService.grabAndStorePercentRepairedMetrics
func (s *MetricsService) GrabAndStorePercentRepairedMetrics(ctx context.Context, node core.Node, sched core.RepairSchedule) error {
	// dropped: SIDECAR only (getNode's local node when no node is given)
	repairUnit, err := s.appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, sched.RepairUnitID)
	if err != nil {
		return err
	}
	// Java: node.getCluster().get()
	cluster, err := s.appCtx.Storage.ClusterDao().GetCluster(ctx, node.ClusterName)
	if err != nil {
		return err
	}
	tables, err := s.repairUnitService.GetTablesToRepair(ctx, cluster, repairUnit)
	if err != nil {
		return asReaperError(err)
	}

	// Collect percent repaired metrics for all tables in the keyspace
	metrics, err := s.appCtx.ClusterFacade.CollectPercentRepairedMetrics(ctx, node, repairUnit.KeyspaceName)
	if err != nil {
		return asReaperError(err)
	}
	logging.For(metricsServiceLogger).Debug(fmt.Sprintf("Grabbed the following percent repaired metrics: %v", metrics))

	// Metrics are filtered to retain only tables of interest, sorted and reduced to keep the
	// smallest percent repaired. The first of equal values wins, as Java's stable sort then
	// reduce((a, b) -> a). Double.compareTo puts NaN last.
	var percentRepairedForSchedule *core.GenericMetric
	for i, metric := range metrics {
		if !slices.Contains(tables, metric.MetricScope) {
			continue
		}
		best := percentRepairedForSchedule
		if best == nil || metric.Value < best.Value || (math.IsNaN(best.Value) && !math.IsNaN(metric.Value)) {
			percentRepairedForSchedule = &metrics[i]
		}
	}
	if percentRepairedForSchedule != nil {
		s.appCtx.Storage.StorePercentRepairedMetric(core.PercentRepairedMetric{
			Cluster:          repairUnit.ClusterName,
			KeyspaceName:     repairUnit.KeyspaceName,
			TableName:        percentRepairedForSchedule.MetricScope,
			Node:             node.Hostname,
			RepairScheduleID: sched.ID,
			PercentRepaired:  int(javaIntFromDouble(percentRepairedForSchedule.Value)),
		})
	}
	return nil
}
