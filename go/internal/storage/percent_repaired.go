package storage

// Java member                                  | Go member                                       | Notes
// MemoryMetricsDao                             | PercentRepairedStore                            | In memory only, as in Java. The zero value is ready to use.
// MemoryMetricsDao.percentRepairedMetrics      | PercentRepairedStore.metrics                    | Key cluster + "-" + scheduleID.String(), then node.
// MemoryMetricsDao.getPercentRepairedMetrics   | PercentRepairedStore.GetPercentRepairedMetrics  | since is ignored, as in Java. Sorted by Node (Java: HashMap order, unspecified).
// MemoryMetricsDao.storePercentRepairedMetric  | PercentRepairedStore.StorePercentRepairedMetric | Replaces the node's entry; mu is synchronized (MemoryMetricsDao.class).

import (
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
)

// PercentRepairedStore is MemoryMetricsDao: the latest percent-repaired metric per node, per
// cluster and schedule.
type PercentRepairedStore struct {
	mu      sync.Mutex
	metrics map[string]map[string]core.PercentRepairedMetric
}

func percentRepairedKey(clusterName string, scheduleID core.UUID) string {
	return clusterName + "-" + scheduleID.String()
}

// GetPercentRepairedMetrics returns the metrics of clusterName and scheduleID, sorted by node.
//
// Java: MemoryMetricsDao.getPercentRepairedMetrics
func (p *PercentRepairedStore) GetPercentRepairedMetrics(clusterName string, scheduleID core.UUID, since int64) []core.PercentRepairedMetric {
	// The scheduler (SchedulingManager.isOverUnrepairedThreshold) passes since = 0 and relies on it
	// being ignored: revisit that caller if this ever filters on since.
	_ = since // ignored, as in Java
	p.mu.Lock()
	defer p.mu.Unlock()
	out := slices.Collect(maps.Values(p.metrics[percentRepairedKey(clusterName, scheduleID)]))
	slices.SortFunc(out, func(a, b core.PercentRepairedMetric) int { return strings.Compare(a.Node, b.Node) })
	return out
}

// StorePercentRepairedMetric stores m, replacing the metric of the same node.
//
// Java: MemoryMetricsDao.storePercentRepairedMetric
func (p *PercentRepairedStore) StorePercentRepairedMetric(m core.PercentRepairedMetric) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.metrics == nil {
		p.metrics = map[string]map[string]core.PercentRepairedMetric{}
	}
	key := percentRepairedKey(m.Cluster, m.RepairScheduleID)
	next := maps.Clone(p.metrics[key])
	if next == nil {
		next = map[string]core.PercentRepairedMetric{}
	}
	next[m.Node] = m
	p.metrics[key] = next
}
