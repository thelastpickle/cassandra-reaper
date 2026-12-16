package metrics

import (
	"slices"
	"sync"
	"testing"
	"time"
)

var _ Registry = (*DropwizardRegistry)(nil)

func counterValue(t *testing.T, r *DropwizardRegistry, name string) int64 {
	t.Helper()
	for _, m := range r.snapshot() {
		if m.name == name && m.kind == kindCounter {
			return m.count
		}
	}
	t.Fatalf("no counter %q", name)
	return 0
}

func TestDropwizardRegistry_counters(t *testing.T) {
	r := NewDropwizardRegistry()
	r.Counter("a.b").Inc()
	r.Counter("a.b").Inc()
	r.Counter("a.b").Inc()
	r.Counter("a.b").Dec()
	if got := counterValue(t, r, "a.b"); got != 2 {
		t.Fatalf("counter a.b = %d, want 2", got)
	}
}

func TestDropwizardRegistry_gauges(t *testing.T) {
	r := NewDropwizardRegistry()
	if err := r.Gauge("g", func() float64 { return 2.5 }); err != nil {
		t.Fatal(err)
	}
	if err := r.Gauge("g", func() float64 { return 1 }); err == nil {
		t.Fatal("registering g twice did not fail")
	}
	snap := r.snapshot()
	if len(snap) != 1 || snap[0].kind != kindGauge || snap[0].gauge() != 2.5 {
		t.Fatalf("snapshot = %+v, want one gauge g = 2.5", snap)
	}
}

func TestDropwizardRegistry_nameTakenByAnotherKind(t *testing.T) {
	r := NewDropwizardRegistry()
	r.Counter("c").Inc()
	if err := r.Gauge("c", func() float64 { return 1 }); err == nil {
		t.Fatal("Gauge on a counter's name did not fail")
	}
	// Java throws IllegalArgumentException; Go hands back a no-op metric and logs at Error.
	r.Timer("c").Time()()
	r.Histogram("c").Update(1)
	if err := r.Gauge("g", func() float64 { return 1 }); err != nil {
		t.Fatal(err)
	}
	r.Counter("g").Inc()
	if got, want := r.Names(), []string{"c", "g"}; !slices.Equal(got, want) {
		t.Fatalf("Names() = %v, want %v", got, want)
	}
	if got := counterValue(t, r, "c"); got != 1 {
		t.Fatalf("counter c = %d, want 1", got)
	}
}

func TestDropwizardRegistry_names(t *testing.T) {
	r := NewDropwizardRegistry()
	r.Counter("z")
	_ = r.Gauge("a", func() float64 { return 0 })
	r.Timer("m")
	r.Histogram("h")
	if got, want := r.Names(), []string{"a", "h", "m", "z"}; !slices.Equal(got, want) {
		t.Fatalf("Names() = %v, want %v", got, want)
	}
}

func TestDropwizardRegistry_remove(t *testing.T) {
	r := NewDropwizardRegistry()
	_ = r.Gauge("a", func() float64 { return 0 })
	r.Counter("c").Inc()
	r.Remove("a")
	r.Remove("c")
	r.Remove("missing")
	if got := r.Names(); len(got) != 0 {
		t.Fatalf("Names() after Remove = %v, want none", got)
	}
	if err := r.Gauge("a", func() float64 { return 0 }); err != nil {
		t.Fatalf("Gauge after Remove: %v", err)
	}
	r.Counter("c").Inc()
	if got := counterValue(t, r, "c"); got != 1 {
		t.Fatalf("counter c after Remove = %d, want 1 (a new counter)", got)
	}
}

func TestDropwizardRegistry_ignore(t *testing.T) {
	r := NewDropwizardRegistry()
	if r.ignored("a") {
		t.Fatal("a ignored before Ignore")
	}
	r.Ignore("a")
	if !r.ignored("a") {
		t.Fatal("a not ignored after Ignore")
	}
	r.Unignore("a")
	if r.ignored("a") {
		t.Fatal("a still ignored after Unignore")
	}
}

func TestDropwizardRegistry_timer(t *testing.T) {
	r := NewDropwizardRegistry()
	tm := r.Timer("t").(DwTimer)
	stop := tm.Time()
	stop()
	stop() // a second stop records nothing (Timer.Context.close is idempotent in effect)
	tm.Update(2 * time.Second)
	m := r.snapshot()[0]
	if m.kind != kindTimer || m.count != 2 {
		t.Fatalf("timer = %+v, want a timer with count 2", m)
	}
	if got := m.sample.values[len(m.sample.values)-1]; got != int64(2*time.Second) {
		t.Fatalf("largest value = %d, want %d ns", got, int64(2*time.Second))
	}
}

func TestDropwizardRegistry_histogramSum(t *testing.T) {
	r := NewDropwizardRegistry()
	for _, v := range []int64{120, 80, 100} {
		r.Histogram("h").Update(v)
	}
	m := r.snapshot()[0]
	if m.kind != kindHistogram || m.count != 3 || m.sum != 300 {
		t.Fatalf("histogram = %+v, want count 3, sum 300", m)
	}
}

func TestDropwizardRegistry_concurrentUse(t *testing.T) {
	r := NewDropwizardRegistry()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				r.Counter("c").Inc()
				r.Timer("t").Time()()
				r.Histogram("h").Update(1)
				_ = r.Gauge("g", func() float64 { return 1 })
				r.Ignore("g")
				r.Unignore("g")
				_ = r.Names()
				_ = r.snapshot()
			}
		})
	}
	wg.Wait()
	if got := counterValue(t, r, "c"); got != 800 {
		t.Fatalf("counter c = %d, want 800", got)
	}
}

func quantiles(vals ...int64) snapshotValues {
	s := newReservoir()
	for _, v := range vals {
		s.update(v)
	}
	return s.snapshot()
}

func TestWeightedSnapshot_empty(t *testing.T) {
	s := quantiles()
	for _, q := range summaryQuantiles {
		if got := s.value(q); got != 0 {
			t.Errorf("value(%v) of no values = %v, want 0", q, got)
		}
	}
}

func TestWeightedSnapshot_oneValue(t *testing.T) {
	s := quantiles(250)
	for _, q := range summaryQuantiles {
		if got := s.value(q); got != 250 {
			t.Errorf("value(%v) = %v, want 250", q, got)
		}
	}
}

func TestWeightedSnapshot_threeValues(t *testing.T) {
	// Sorted 45, 150, 2000; cumulative weights 0, 1/3, 2/3.
	s := quantiles(150, 2000, 45)
	want := map[float64]float64{0.5: 150, 0.75: 2000, 0.95: 2000, 0.98: 2000, 0.99: 2000, 0.999: 2000, 0: 45, 1.0 / 3: 150}
	for q, w := range want {
		if got := s.value(q); got != w {
			t.Errorf("value(%v) = %v, want %v", q, got, w)
		}
	}
}

func TestWeightedSnapshot_reservoirKeepsLatest1028(t *testing.T) {
	r := newReservoir()
	for v := int64(1); v <= 2000; v++ {
		r.update(v)
	}
	s := r.snapshot()
	if r.count != 2000 || len(s.values) != 1028 || s.values[0] != 973 || s.values[1027] != 2000 {
		t.Fatalf("count %d, kept %d values [%d..%d], want 2000, 1028 [973..2000]",
			r.count, len(s.values), s.values[0], s.values[len(s.values)-1])
	}
	// q*1028 rounded down indexes the sorted values when it is not an integer.
	want := map[float64]float64{0.95: 973 + 976, 0.98: 973 + 1007, 0.99: 973 + 1017, 0.999: 973 + 1026}
	for q, w := range want {
		if got := s.value(q); got != w {
			t.Errorf("value(%v) = %v, want %v", q, got, w)
		}
	}
	if got := s.value(0.5); got != 973+513 && got != 973+514 {
		t.Errorf("value(0.5) = %v, want %v or %v", got, 973+513, 973+514)
	}
}
