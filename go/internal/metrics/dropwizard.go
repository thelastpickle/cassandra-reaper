package metrics

// Java member                                   | Go member                         | Notes
// ----------------------------------------------|-----------------------------------|------------------------------
// MetricRegistry                                | DropwizardRegistry                | one map, one RWMutex
// MetricRegistry.counter                        | DropwizardRegistry.Counter        | other kind: no-op + Error log
// MetricRegistry.register(name, Gauge)          | DropwizardRegistry.Gauge          | error on any taken name
// MetricRegistry.timer / histogram              | DropwizardRegistry.Timer/Histogram| other kind: no-op + Error log
// MetricRegistry.remove                         | DropwizardRegistry.Remove         |
// MetricRegistry.getMetrics().keySet()          | DropwizardRegistry.Names          | sorted
// PrometheusMetricsFilter.ignoreMetric          | DropwizardRegistry.Ignore         | per registry, not static
// PrometheusMetricsFilter.removeIgnoredMetric   | DropwizardRegistry.Unignore       |
// PrometheusMetricsFilter.matches               | DropwizardRegistry.ignored        | negated
// ExponentiallyDecayingReservoir (size 1028)    | reservoir                         | latest 1028, no decay
// WeightedSnapshot.getValue                     | snapshotValues.value              | equal weights
// Timer.update / Timer.time                     | dwTimer.Update / dwTimer.Time     | nanoseconds

import (
	"fmt"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// reservoirSize is Dropwizard's ExponentiallyDecayingReservoir default size.
const reservoirSize = 1028

// summaryQuantiles are the quantiles DropwizardExports exports for timers and histograms.
var summaryQuantiles = []float64{0.5, 0.75, 0.95, 0.98, 0.99, 0.999}

type metricKind int

const (
	kindCounter metricKind = iota + 1
	kindGauge
	kindTimer
	kindHistogram
)

func (k metricKind) String() string {
	switch k {
	case kindCounter:
		return "counter"
	case kindGauge:
		return "gauge"
	case kindTimer:
		return "timer"
	case kindHistogram:
		return "histogram"
	}
	return "unknown"
}

// DropwizardRegistry is the Registry the Prometheus exporter reads: Dropwizard's
// MetricRegistry plus Reaper's PrometheusMetricsFilter ignore set. It is safe for concurrent
// use.
//
// Java: com.codahale.metrics.MetricRegistry, io.cassandrareaper.metrics.PrometheusMetricsFilter
type DropwizardRegistry struct {
	mu      sync.RWMutex
	metrics map[string]*entry
	ignore  map[string]bool
}

var _ Registry = (*DropwizardRegistry)(nil)

// entry is one registered metric; exactly the field matching kind is set.
type entry struct {
	kind    metricKind
	counter *dwCounter
	gauge   func() float64
	timer   *dwTimer
	histo   *dwHistogram
}

// NewDropwizardRegistry returns an empty registry.
func NewDropwizardRegistry() *DropwizardRegistry {
	return &DropwizardRegistry{metrics: map[string]*entry{}, ignore: map[string]bool{}}
}

// getOrCreate returns the entry named name, creating it with create on first use. When another
// kind holds the name it returns nil: Java's MetricRegistry throws IllegalArgumentException
// there; the engine never does it, so Go logs at Error and the caller hands back a no-op.
func (r *DropwizardRegistry) getOrCreate(name string, kind metricKind, create func() *entry) *entry {
	r.mu.RLock()
	e, ok := r.metrics[name]
	r.mu.RUnlock()
	if !ok {
		r.mu.Lock()
		e, ok = r.metrics[name]
		if !ok {
			e = create()
			r.metrics[name] = e
		}
		r.mu.Unlock()
	}
	if e.kind != kind {
		logging.For(metricRegistryLogger).Error("metric name already registered as another kind; using a no-op",
			"name", name, "registered", e.kind.String(), "requested", kind.String())
		return nil
	}
	return e
}

// Counter returns the counter named name, creating it on first use.
//
// Java: MetricRegistry.counter
func (r *DropwizardRegistry) Counter(name string) Counter {
	e := r.getOrCreate(name, kindCounter, func() *entry { return &entry{kind: kindCounter, counter: &dwCounter{}} })
	if e == nil {
		return noopCounter{}
	}
	return e.counter
}

// Gauge registers f under name; it errors if any metric already has the name.
//
// Java: MetricRegistry.register
func (r *DropwizardRegistry) Gauge(name string, f func() float64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.metrics[name]; ok {
		return fmt.Errorf("a metric named %s already exists", name)
	}
	r.metrics[name] = &entry{kind: kindGauge, gauge: f}
	return nil
}

// Timer returns the timer named name, creating it on first use. The returned Timer is a DwTimer.
//
// Java: MetricRegistry.timer
func (r *DropwizardRegistry) Timer(name string) Timer {
	e := r.getOrCreate(name, kindTimer, func() *entry { return &entry{kind: kindTimer, timer: &dwTimer{r: newReservoir()}} })
	if e == nil {
		return noopDwTimer{}
	}
	return e.timer
}

// Histogram returns the histogram named name, creating it on first use.
//
// Java: MetricRegistry.histogram
func (r *DropwizardRegistry) Histogram(name string) Histogram {
	e := r.getOrCreate(name, kindHistogram, func() *entry { return &entry{kind: kindHistogram, histo: &dwHistogram{r: newReservoir()}} })
	if e == nil {
		return noopHistogram{}
	}
	return e.histo
}

// Remove unregisters the metric named name; an unknown name is a no-op.
//
// Java: MetricRegistry.remove
func (r *DropwizardRegistry) Remove(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.metrics, name)
}

// Ignore leaves name out of the Prometheus export.
//
// Java: PrometheusMetricsFilter.ignoreMetric (a static set in Java; per registry here)
func (r *DropwizardRegistry) Ignore(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ignore[name] = true
}

// Unignore puts name back into the Prometheus export.
//
// Java: PrometheusMetricsFilter.removeIgnoredMetric
func (r *DropwizardRegistry) Unignore(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.ignore, name)
}

// ignored reports whether name is in the ignore set.
//
// Java: !PrometheusMetricsFilter.matches
func (r *DropwizardRegistry) ignored(name string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.ignore[name]
}

// Names returns the name of every registered metric, sorted.
//
// Java: MetricRegistry.getMetrics().keySet()
func (r *DropwizardRegistry) Names() []string {
	r.mu.RLock()
	names := make([]string, 0, len(r.metrics))
	for n := range r.metrics {
		names = append(names, n)
	}
	r.mu.RUnlock()
	slices.Sort(names)
	return names
}

// metricSnapshot is one metric as the exporter reads it.
type metricSnapshot struct {
	name   string
	kind   metricKind
	gauge  func() float64 // kindGauge: called by the exporter, outside the registry lock
	count  int64          // counter value, or the number of timer/histogram updates
	sum    int64          // sum of every timer/histogram value (ns for timers)
	sample snapshotValues // timer/histogram reservoir
}

// snapshot returns every metric that is not ignored, sorted by name. Gauge funcs are not
// called here, so a gauge that takes the engine's locks cannot deadlock against the registry.
func (r *DropwizardRegistry) snapshot() []metricSnapshot {
	r.mu.RLock()
	out := make([]metricSnapshot, 0, len(r.metrics))
	for name, e := range r.metrics {
		if r.ignore[name] {
			continue
		}
		out = append(out, metricSnapshot{name: name, kind: e.kind, gauge: e.gauge})
		m := &out[len(out)-1]
		switch e.kind {
		case kindCounter:
			m.count = e.counter.v.Load()
		case kindTimer:
			m.count, m.sum, m.sample = e.timer.r.read()
		case kindHistogram:
			m.count, m.sum, m.sample = e.histo.r.read()
		}
	}
	r.mu.RUnlock()
	slices.SortFunc(out, func(a, b metricSnapshot) int {
		switch {
		case a.name < b.name:
			return -1
		case a.name > b.name:
			return 1
		}
		return 0
	})
	return out
}

// dwCounter is a Dropwizard Counter.
type dwCounter struct{ v atomic.Int64 }

func (c *dwCounter) Inc() { c.v.Add(1) }
func (c *dwCounter) Dec() { c.v.Add(-1) }

// DwTimer is the Timer DropwizardRegistry.Timer returns. Update records a duration directly.
//
// Java: com.codahale.metrics.Timer
type DwTimer interface {
	Timer
	// Update records d. Java: Timer.update(long, TimeUnit)
	Update(d time.Duration)
}

type dwTimer struct{ r *reservoir }

// Time starts a measurement; the returned func records the elapsed time on its first call only.
//
// Java: Timer.time() and Timer.Context.close()
func (t *dwTimer) Time() func() {
	start := time.Now()
	var once sync.Once
	return func() { once.Do(func() { t.Update(time.Since(start)) }) }
}

// Update records d in nanoseconds; negative durations are dropped as Java does.
//
// Java: Timer.update(long, TimeUnit)
func (t *dwTimer) Update(d time.Duration) {
	if d >= 0 {
		t.r.update(int64(d))
	}
}

type noopDwTimer struct{}

func (noopDwTimer) Time() func()         { return func() {} }
func (noopDwTimer) Update(time.Duration) {}

// dwHistogram is a Dropwizard Histogram.
type dwHistogram struct{ r *reservoir }

// Update records v. Java: Histogram.update(long)
func (h *dwHistogram) Update(v int64) { h.r.update(v) }

// reservoir keeps the latest reservoirSize values, the number of updates and their sum.
//
// Java: ExponentiallyDecayingReservoir. Deviation: no exponential decay, so recent values are
// not weighted above older ones; quantiles equal Java's when every value was recorded within
// one rescale window (an hour) and the reservoir has not overflowed.
type reservoir struct {
	mu     sync.Mutex
	values [reservoirSize]int64
	n      int // values filled
	next   int // next slot to overwrite
	count  int64
	sum    int64
}

func newReservoir() *reservoir { return &reservoir{} }

func (r *reservoir) update(v int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.values[r.next] = v
	r.next = (r.next + 1) % reservoirSize
	if r.n < reservoirSize {
		r.n++
	}
	r.count++
	r.sum += v
}

func (r *reservoir) snapshot() snapshotValues {
	_, _, s := r.read()
	return s
}

func (r *reservoir) read() (count, sum int64, s snapshotValues) {
	r.mu.Lock()
	vals := slices.Clone(r.values[:r.n])
	count, sum = r.count, r.sum
	r.mu.Unlock()
	return count, sum, newSnapshotValues(vals)
}

// snapshotValues is a WeightedSnapshot whose samples all weigh the same.
//
// Java: com.codahale.metrics.WeightedSnapshot
type snapshotValues struct {
	values    []int64   // sorted ascending
	quantiles []float64 // cumulative normalised weight before each value
}

func newSnapshotValues(vals []int64) snapshotValues {
	slices.Sort(vals)
	n := len(vals)
	q := make([]float64, n)
	if n > 0 {
		// Same float arithmetic as Java: normWeight = weight / sumWeight, accumulated.
		w := 1.0 / float64(n)
		for i := 1; i < n; i++ {
			q[i] = q[i-1] + w
		}
	}
	return snapshotValues{values: vals, quantiles: q}
}

// value returns the value at quantile q (0 <= q <= 1); 0 with no values.
//
// Java: WeightedSnapshot.getValue
func (s snapshotValues) value(q float64) float64 {
	if len(s.values) == 0 {
		return 0
	}
	// Java's Arrays.binarySearch: the index of q, else the insertion point minus one.
	posx := sort.SearchFloat64s(s.quantiles, q)
	if posx == len(s.quantiles) || s.quantiles[posx] != q {
		posx--
	}
	if posx < 1 {
		return float64(s.values[0])
	}
	if posx >= len(s.values) {
		return float64(s.values[len(s.values)-1])
	}
	return float64(s.values[posx])
}

// metricRegistryLogger names the registry's Go-only line after Dropwizard's MetricRegistry,
// which throws where Go logs.
const metricRegistryLogger = "com.codahale.metrics.MetricRegistry"
