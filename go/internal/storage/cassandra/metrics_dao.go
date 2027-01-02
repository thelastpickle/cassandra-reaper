package cassandra

// Java member (CassandraMetricsDao)        | Go member                              | Notes
// CassandraMetricsDao(session)             | NewMetricsDAO                          |
// getPercentRepairedMetrics                | MetricsDAO.GetPercentRepairedMetrics   | The buckets are asked newest first until one has rows (Java asks all at once). An error is logged and gives no metrics (storage.Store; Java throws).
// storePercentRepairedMetric               | MetricsDAO.StorePercentRepairedMetric  | Kept for an hour: the table's default_time_to_live. An error is logged (Java throws).
// TIME_BUCKET_FORMATTER, substring(0, 11) + "0" | timeBucket                        | Deviation: in UTC (Java: the JVM's zone), so that instances in several zones share buckets.
// METRICS_PARTITIONING_TIME_MINS           | bucketLength                           |
// getMetrics, storeMetrics, purgeMetrics   | (dropped)                              | node_metrics_v3 has no caller in Go.

import (
	"context"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

const (
	metricsDaoLogger = "io.cassandrareaper.storage.metrics.CassandraMetricsDao"

	insertPercentRepaired = "INSERT INTO percent_repaired_by_schedule (cluster_name, repair_schedule_id, time_bucket, node, " +
		"keyspace_name, table_name, percent_repaired, ts) values(?, ?, ?, ?, ?, ?, ?, ?)"
	getPercentRepaired = "SELECT node, keyspace_name, table_name, percent_repaired FROM percent_repaired_by_schedule " +
		"WHERE cluster_name = ? and repair_schedule_id = ? AND time_bucket = ?"

	bucketLength = 10 * time.Minute
	// metricsTimeout bounds a call: its callers have no context to give.
	metricsTimeout = 30 * time.Second
)

// MetricsDAO is CassandraMetricsDao: the percent-repaired metrics that every instance shares.
type MetricsDAO struct {
	session *gocql.Session
	clock   storage.Clock
}

// NewMetricsDAO returns the DAO on session, which is open on Reaper's keyspace.
func NewMetricsDAO(session *gocql.Session, clock storage.Clock) *MetricsDAO {
	return &MetricsDAO{session: session, clock: clock}
}

// timeBucket names the ten minutes that hold t.
func timeBucket(t time.Time) string {
	return t.UTC().Format("200601021504")[:11] + "0"
}

// GetPercentRepairedMetrics returns the schedule's metrics from the newest ten minutes that have
// any, by node. The ten minutes looked at hold since (in milliseconds) or a multiple of ten minutes
// after it, up to now.
//
// Java: CassandraMetricsDao.getPercentRepairedMetrics
func (d *MetricsDAO) GetPercentRepairedMetrics(clusterName string, scheduleID core.UUID, since int64) []core.PercentRepairedMetric {
	ctx, cancel := context.WithTimeout(context.Background(), metricsTimeout)
	defer cancel()
	start, now := time.UnixMilli(since), d.clock.Now()
	metrics := []core.PercentRepairedMetric{}
	for at := now.Add(-(now.Sub(start) % bucketLength)); !at.Before(start) && len(metrics) == 0; at = at.Add(-bucketLength) {
		iter := d.session.Query(getPercentRepaired, clusterName, gocql.UUID(scheduleID), timeBucket(at)).IterContext(ctx)
		m := core.PercentRepairedMetric{Cluster: clusterName, RepairScheduleID: scheduleID}
		for iter.Scan(&m.Node, &m.KeyspaceName, &m.TableName, &m.PercentRepaired) {
			metrics = append(metrics, m)
		}
		if err := iter.Close(); err != nil {
			logging.For(metricsDaoLogger).Error("Failed to read the percent repaired metrics of schedule "+scheduleID.String(), "error", err)
			return []core.PercentRepairedMetric{}
		}
	}
	return metrics
}

// StorePercentRepairedMetric stores m in the current ten minutes, over the metric of the same node.
//
// Java: CassandraMetricsDao.storePercentRepairedMetric
func (d *MetricsDAO) StorePercentRepairedMetric(m core.PercentRepairedMetric) {
	ctx, cancel := context.WithTimeout(context.Background(), metricsTimeout)
	defer cancel()
	now := d.clock.Now()
	if err := d.session.Query(insertPercentRepaired, m.Cluster, gocql.UUID(m.RepairScheduleID), timeBucket(now), m.Node,
		m.KeyspaceName, m.TableName, m.PercentRepaired, now).ExecContext(ctx); err != nil {
		logging.For(metricsDaoLogger).Error("Failed to store the percent repaired metric of schedule "+m.RepairScheduleID.String(), "error", err)
	}
}
