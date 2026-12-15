package enginetest

import (
	"slices"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
)

var _ metrics.Registry = (*MetricsRegistry)(nil)

func TestMetricsRegistry_counters(t *testing.T) {
	r := NewMetricsRegistry()
	c := r.Counter("a.b")
	c.Inc()
	c.Inc()
	c.Dec()
	r.Counter("a.b").Inc() // same counter on second lookup
	if got := r.CounterValue("a.b"); got != 2 {
		t.Fatalf("CounterValue(a.b) = %d, want 2", got)
	}
	if got := r.CounterValue("missing"); got != 0 {
		t.Fatalf("CounterValue(missing) = %d, want 0", got)
	}
}

func TestMetricsRegistry_gauges(t *testing.T) {
	r := NewMetricsRegistry()
	v := 1.5
	if err := r.Gauge("g", func() float64 { return v }); err != nil {
		t.Fatal(err)
	}
	v = 2.5 // read at GaugeValue time, not registration time
	if got, ok := r.GaugeValue("g"); !ok || got != 2.5 {
		t.Fatalf("GaugeValue(g) = %v, %v; want 2.5, true", got, ok)
	}
	if _, ok := r.GaugeValue("missing"); ok {
		t.Fatal("GaugeValue(missing) found a gauge")
	}
	if err := r.Gauge("g", func() float64 { return 0 }); err == nil {
		t.Fatal("registering g twice did not fail")
	}
}

func TestMetricsRegistry_gaugeNameTakenByCounter(t *testing.T) {
	r := NewMetricsRegistry()
	r.Counter("x")
	if err := r.Gauge("x", func() float64 { return 0 }); err == nil {
		t.Fatal("Gauge on a counter's name did not fail")
	}
}

func TestMetricsRegistry_names(t *testing.T) {
	r := NewMetricsRegistry()
	r.Counter("z")
	_ = r.Gauge("a", func() float64 { return 0 })
	r.Counter("m")
	if got, want := r.Names(), []string{"a", "m", "z"}; !slices.Equal(got, want) {
		t.Fatalf("Names() = %v, want %v", got, want)
	}
}

func TestMetricsRegistry_concurrentUse(t *testing.T) {
	r := NewMetricsRegistry()
	done := make(chan struct{})
	for range 8 {
		go func() {
			defer func() { done <- struct{}{} }()
			for range 100 {
				r.Counter("c").Inc()
				_ = r.Names()
			}
		}()
	}
	for range 8 {
		<-done
	}
	if got := r.CounterValue("c"); got != 800 {
		t.Fatalf("CounterValue(c) = %d, want 800", got)
	}
}

func TestMetricsRegistry_timers(t *testing.T) {
	r := NewMetricsRegistry()
	stop := r.Timer("t").Time()
	if got := r.TimerCount("t"); got != 0 {
		t.Fatalf("TimerCount before stop = %d, want 0", got)
	}
	stop()
	r.Timer("t").Time()()
	if got := r.TimerCount("t"); got != 2 {
		t.Fatalf("TimerCount(t) = %d, want 2", got)
	}
	if got := r.TimerCount("missing"); got != 0 {
		t.Fatalf("TimerCount(missing) = %d, want 0", got)
	}
	if got, want := r.Names(), []string{"t"}; !slices.Equal(got, want) {
		t.Fatalf("Names() = %v, want %v", got, want)
	}
}

func TestMetricsRegistry_histograms(t *testing.T) {
	r := NewMetricsRegistry()
	r.Histogram("h").Update(3)
	r.Histogram("h").Update(-1)
	if got, want := r.HistogramValues("h"), []int64{3, -1}; !slices.Equal(got, want) {
		t.Fatalf("HistogramValues(h) = %v, want %v", got, want)
	}
	if got := r.HistogramValues("missing"); got != nil {
		t.Fatalf("HistogramValues(missing) = %v, want nil", got)
	}
}

func TestMetricsRegistry_remove(t *testing.T) {
	r := NewMetricsRegistry()
	f := func() float64 { return 1 }
	if err := r.Gauge("a", f); err != nil {
		t.Fatal(err)
	}
	r.Remove("a")
	if _, ok := r.GaugeValue("a"); ok {
		t.Fatal("gauge a still registered after Remove")
	}
	if err := r.Gauge("a", f); err != nil {
		t.Fatalf("Gauge after Remove: %v", err)
	}
	r.Counter("c").Inc()
	r.Remove("c")
	if got := r.CounterValue("c"); got != 0 {
		t.Fatalf("CounterValue(c) after Remove = %d, want 0", got)
	}
	r.Remove("missing") // no-op
}

func TestMetricsRegistry_ignore(t *testing.T) {
	r := NewMetricsRegistry()
	if r.Ignored("a") {
		t.Fatal("a ignored before Ignore")
	}
	r.Ignore("a")
	if !r.Ignored("a") {
		t.Fatal("a not ignored after Ignore")
	}
	r.Unignore("a")
	if r.Ignored("a") {
		t.Fatal("a still ignored after Unignore")
	}
	r.Unignore("never") // no-op
}
