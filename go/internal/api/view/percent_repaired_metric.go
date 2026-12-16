package view

// Java member                        | Go member                 | Notes
// PercentRepairedMetric (Jackson)    | PercentRepairedMetric     | Java serializes the core object through its getters, in field order.
// List<PercentRepairedMetric>        | NewPercentRepairedMetrics | Never null: [] when empty.

import "github.com/thelastpickle/cassandra-reaper/go/internal/core"

// PercentRepairedMetric is the JSON of a core.PercentRepairedMetric
// (GET /repair_schedule/{clusterName}/{id}/percent_repaired).
type PercentRepairedMetric struct {
	core.PercentRepairedMetric
}

// NewPercentRepairedMetrics wraps metrics for writing; nil gives an empty list.
func NewPercentRepairedMetrics(metrics []core.PercentRepairedMetric) []PercentRepairedMetric {
	out := make([]PercentRepairedMetric, 0, len(metrics))
	for _, m := range metrics {
		out = append(out, PercentRepairedMetric{m})
	}
	return out
}

// MarshalJSON writes Java's getter names in field declaration order; a zero schedule id is null.
func (m PercentRepairedMetric) MarshalJSON() ([]byte, error) {
	o := newObject()
	o.str("cluster", m.Cluster)
	o.str("node", m.Node)
	o.raw("repairScheduleId", appendUUID(nil, m.RepairScheduleID))
	o.str("keyspaceName", m.KeyspaceName)
	o.str("tableName", m.TableName)
	o.int("percentRepaired", int64(m.PercentRepaired))
	return o.bytes(), nil
}
