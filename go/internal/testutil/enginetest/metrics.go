package enginetest

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
)

// MetricsRegistry is a metrics.Registry that keeps what is registered so tests can read it:
// Java tests read a fresh MetricRegistry the same way. It is safe for concurrent use.
type MetricsRegistry struct {
	mu       sync.Mutex
	counters map[string]*counter
	gauges   map[string]func() float64
}

var _ metrics.Registry = (*MetricsRegistry)(nil)

type counter struct{ v atomic.Int64 }

func (c *counter) Inc() { c.v.Add(1) }
func (c *counter) Dec() { c.v.Add(-1) }

// NewMetricsRegistry returns an empty registry.
func NewMetricsRegistry() *MetricsRegistry {
	return &MetricsRegistry{counters: map[string]*counter{}, gauges: map[string]func() float64{}}
}

// Counter returns the counter named name, creating it on first use.
func (r *MetricsRegistry) Counter(name string) metrics.Counter {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.counters[name]
	if !ok {
		c = &counter{}
		r.counters[name] = c
	}
	return c
}

// Gauge registers f under name; it errors if a counter or gauge already has the name.
func (r *MetricsRegistry) Gauge(name string, f func() float64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.gauges[name]; ok {
		return fmt.Errorf("a metric named %s already exists", name)
	}
	if _, ok := r.counters[name]; ok {
		return fmt.Errorf("a metric named %s already exists", name)
	}
	r.gauges[name] = f
	return nil
}

// CounterValue returns the counter's value, 0 when no counter has the name.
func (r *MetricsRegistry) CounterValue(name string) int64 {
	r.mu.Lock()
	c, ok := r.counters[name]
	r.mu.Unlock()
	if !ok {
		return 0
	}
	return c.v.Load()
}

// GaugeValue calls the gauge's func; false when no gauge has the name.
func (r *MetricsRegistry) GaugeValue(name string) (float64, bool) {
	r.mu.Lock()
	f, ok := r.gauges[name]
	r.mu.Unlock()
	if !ok {
		return 0, false
	}
	return f(), true
}

// Names returns every registered counter and gauge name, sorted.
func (r *MetricsRegistry) Names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	names := make([]string, 0, len(r.counters)+len(r.gauges))
	for n := range r.counters {
		names = append(names, n)
	}
	for n := range r.gauges {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}
