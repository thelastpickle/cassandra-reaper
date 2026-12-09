package core

import "time"

// Java field / member                      | Go field / member                 | Notes
// PercentRepairedMetric.cluster            | PercentRepairedMetric.Cluster     | string.
// PercentRepairedMetric.node               | PercentRepairedMetric.Node        | string.
// PercentRepairedMetric.repairScheduleId   | PercentRepairedMetric.RepairScheduleID | UUID; the zero UUID stands for null.
// PercentRepairedMetric.keyspaceName       | PercentRepairedMetric.KeyspaceName | string.
// PercentRepairedMetric.tableName          | PercentRepairedMetric.TableName   | string.
// PercentRepairedMetric.percentRepaired    | PercentRepairedMetric.PercentRepaired | int.
// PercentRepairedMetric.Builder            | (struct literal)                  | Java's builder validates nothing, so a literal replaces it. @JsonDeserialize/@JsonPOJOBuilder are RGO-37.
//
// GenericMetric.clusterName                | GenericMetric.ClusterName         | string.
// GenericMetric.metricDomain               | GenericMetric.MetricDomain        | string.
// GenericMetric.metricType                 | GenericMetric.MetricType          | string.
// GenericMetric.metricScope                | GenericMetric.MetricScope         | string. Java's builder maps a null scope to " "; the Go struct literal has no builder, so MetricFullID writes an empty scope as " ".
// GenericMetric.metricName                 | GenericMetric.MetricName          | string.
// GenericMetric.metricAttribute            | GenericMetric.MetricAttribute     | string.
// GenericMetric.host                       | GenericMetric.Host                | string.
// GenericMetric.ts (Joda DateTime)         | GenericMetric.Ts                  | time.Time. With no builder there is no truncation point: callers truncate to ms (Truncate(time.Millisecond)) themselves.
// GenericMetric.value                      | GenericMetric.Value               | float64.
// GenericMetric.getMetricFullId            | GenericMetric.MetricFullID        | domain:type=..,scope=..,name=..
// GenericMetric.toString                   | (dropped)                         | Only used for logging.
// GenericMetric.Builder                    | (struct literal)                  | Builder validates nothing.
//
// CompactionStats.pendingCompactions       | CompactionStats.PendingCompactions | *int; nil stands for an empty Optional<Integer>.
// CompactionStats.activeCompactions        | (dropped)                         | The engine never reads it.
// CompactionStats.Builder                  | (struct literal)                  | Builder validates nothing.
//
// Compaction (id, type, keyspace, table, progress, total, unit, Builder) | (dropped) | Only reachable through CompactionStats.activeCompactions, which is not ported.

// PercentRepairedMetric is the percent repaired of one table on one node.
type PercentRepairedMetric struct {
	Cluster          string
	Node             string
	RepairScheduleID UUID
	KeyspaceName     string
	TableName        string
	PercentRepaired  int
}

// GenericMetric is a single sampled JMX metric value.
type GenericMetric struct {
	ClusterName     string
	MetricDomain    string
	MetricType      string
	MetricScope     string
	MetricName      string
	MetricAttribute string
	Host            string
	Ts              time.Time
	Value           float64
}

// MetricFullID returns domain:type=<type>,scope=<scope>,name=<name>. An empty
// scope is written as " ", as Java's builder maps a null scope.
func (m GenericMetric) MetricFullID() string {
	scope := m.MetricScope
	if scope == "" {
		scope = " "
	}
	return m.MetricDomain + ":type=" + m.MetricType + ",scope=" + scope + ",name=" + m.MetricName
}

// CompactionStats holds the compaction figures the engine reads.
type CompactionStats struct {
	PendingCompactions *int
}
