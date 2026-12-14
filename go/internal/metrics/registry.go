package metrics

// Registry is the small slice of Dropwizard's MetricRegistry that the Management API connection
// factory (RGO-18) registers through. RGO-41's Prometheus facade implements it; until then
// NewNoop stands in.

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
}

// NewNoop returns a Registry that records nothing and accepts every name.
func NewNoop() Registry { return noopRegistry{} }

type noopRegistry struct{}

type noopCounter struct{}

func (noopCounter) Inc() {}
func (noopCounter) Dec() {}

func (noopRegistry) Counter(string) Counter { return noopCounter{} }

func (noopRegistry) Gauge(string, func() float64) error { return nil }
