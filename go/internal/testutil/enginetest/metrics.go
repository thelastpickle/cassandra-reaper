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
	timers   map[string]*timer
	histos   map[string]*histogram
	ignored  map[string]bool
}

var _ metrics.Registry = (*MetricsRegistry)(nil)

type counter struct{ v atomic.Int64 }

func (c *counter) Inc() { c.v.Add(1) }
func (c *counter) Dec() { c.v.Add(-1) }

// timer counts completed measurements: Dropwizard's Timer.getCount.
type timer struct{ n atomic.Int64 }

func (t *timer) Time() func() {
	var once sync.Once
	return func() { once.Do(func() { t.n.Add(1) }) }
}

type histogram struct {
	mu     sync.Mutex
	values []int64
}

func (h *histogram) Update(v int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.values = append(h.values, v)
}

// NewMetricsRegistry returns an empty registry.
func NewMetricsRegistry() *MetricsRegistry {
	return &MetricsRegistry{
		counters: map[string]*counter{},
		gauges:   map[string]func() float64{},
		timers:   map[string]*timer{},
		histos:   map[string]*histogram{},
		ignored:  map[string]bool{},
	}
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

// Timer returns the timer named name, creating it on first use.
func (r *MetricsRegistry) Timer(name string) metrics.Timer {
	r.mu.Lock()
	defer r.mu.Unlock()
	t, ok := r.timers[name]
	if !ok {
		t = &timer{}
		r.timers[name] = t
	}
	return t
}

// Histogram returns the histogram named name, creating it on first use.
func (r *MetricsRegistry) Histogram(name string) metrics.Histogram {
	r.mu.Lock()
	defer r.mu.Unlock()
	h, ok := r.histos[name]
	if !ok {
		h = &histogram{}
		r.histos[name] = h
	}
	return h
}

// Remove unregisters the counter, gauge, timer or histogram named name; an unknown name is a
// no-op (MetricRegistry.remove).
func (r *MetricsRegistry) Remove(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.counters, name)
	delete(r.gauges, name)
	delete(r.timers, name)
	delete(r.histos, name)
}

// Ignore records name in the ignore set (PrometheusMetricsFilter.ignoreMetric).
func (r *MetricsRegistry) Ignore(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ignored[name] = true
}

// Unignore drops name from the ignore set (PrometheusMetricsFilter.removeIgnoredMetric).
func (r *MetricsRegistry) Unignore(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.ignored, name)
}

// Ignored reports whether name is in the ignore set.
func (r *MetricsRegistry) Ignored(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ignored[name]
}

// TimerCount returns how many measurements of the timer were stopped, 0 when no timer has the
// name.
func (r *MetricsRegistry) TimerCount(name string) int64 {
	r.mu.Lock()
	t, ok := r.timers[name]
	r.mu.Unlock()
	if !ok {
		return 0
	}
	return t.n.Load()
}

// HistogramValues returns the values recorded by the histogram, in order; nil when no
// histogram has the name.
func (r *MetricsRegistry) HistogramValues(name string) []int64 {
	r.mu.Lock()
	h, ok := r.histos[name]
	r.mu.Unlock()
	if !ok {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.values)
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

// Names returns every registered counter, gauge, timer and histogram name, sorted.
func (r *MetricsRegistry) Names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	names := make([]string, 0, len(r.counters)+len(r.gauges)+len(r.timers)+len(r.histos))
	for n := range r.counters {
		names = append(names, n)
	}
	for n := range r.gauges {
		names = append(names, n)
	}
	for n := range r.timers {
		names = append(names, n)
	}
	for n := range r.histos {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}
