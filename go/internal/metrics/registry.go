package metrics

// Registry is the small slice of Dropwizard's MetricRegistry that the Management API connection
// factory (RGO-18) and the engine register through. DropwizardRegistry implements it and feeds
// the Prometheus exporter; NewNoop stands in where nothing is exported (tests).

// Counter is a Dropwizard Counter: a value moved up and down by one.
type Counter interface {
	Inc()
	Dec()
}

// Registry holds metrics under Dropwizard dotted names (MetricRegistry.name(Class, ...)).
type Registry interface {
	// Counter returns the counter named name, creating it on first use (MetricRegistry.counter).
	Counter(name string) Counter
	// Gauge registers f under name. It errors if the name is already taken
	// (MetricRegistry.register's IllegalArgumentException).
	Gauge(name string, f func() float64) error
	// Timer returns the timer named name, creating it on first use (MetricRegistry.timer).
	Timer(name string) Timer
	// Histogram returns the histogram named name, creating it on first use
	// (MetricRegistry.histogram).
	Histogram(name string) Histogram
	// Remove unregisters the metric named name; an unknown name is a no-op
	// (MetricRegistry.remove).
	Remove(name string)
	// Ignore adds name to the set of metrics the Prometheus exporter leaves out
	// (PrometheusMetricsFilter.ignoreMetric). RGO-41 makes the exporter honour it.
	Ignore(name string)
	// Unignore takes name out of that set (PrometheusMetricsFilter.removeIgnoredMetric).
	Unignore(name string)
	// Names returns the name of every registered metric (MetricRegistry.getMetrics().keySet()).
	Names() []string
}

// Timer is a Dropwizard Timer: Time starts a measurement, and calling the returned func ends
// it (Timer.time() and Timer.Context.close()).
type Timer interface {
	Time() (stop func())
}

// Histogram is a Dropwizard Histogram.
type Histogram interface {
	Update(v int64)
}

// NewNoop returns a Registry that records nothing and accepts every name.
func NewNoop() Registry { return noopRegistry{} }

type noopRegistry struct{}

type noopCounter struct{}

func (noopCounter) Inc() {}
func (noopCounter) Dec() {}

func (noopRegistry) Counter(string) Counter { return noopCounter{} }

func (noopRegistry) Gauge(string, func() float64) error { return nil }

type noopTimer struct{}

func (noopTimer) Time() func() { return func() {} }

type noopHistogram struct{}

func (noopHistogram) Update(int64) {}

func (noopRegistry) Timer(string) Timer { return noopTimer{} }

func (noopRegistry) Histogram(string) Histogram { return noopHistogram{} }

func (noopRegistry) Remove(string) {}

func (noopRegistry) Ignore(string) {}

func (noopRegistry) Unignore(string) {}

func (noopRegistry) Names() []string { return nil }
