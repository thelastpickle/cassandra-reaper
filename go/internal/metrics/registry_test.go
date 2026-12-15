package metrics

import "testing"

func TestNoopRegistry(t *testing.T) {
	r := NewNoop()
	c := r.Counter("io.cassandrareaper.x")
	c.Inc()
	c.Dec()
	if err := r.Gauge("io.cassandrareaper.g", func() float64 { return 1 }); err != nil {
		t.Fatalf("Gauge: %v", err)
	}
	if err := r.Gauge("io.cassandrareaper.g", func() float64 { return 1 }); err != nil {
		t.Fatalf("second Gauge: %v", err)
	}
}

func TestNoopRegistry_removeIgnoreUnignore(t *testing.T) {
	r := NewNoop()
	r.Remove("io.cassandrareaper.g")
	r.Ignore("io.cassandrareaper.g")
	r.Unignore("io.cassandrareaper.g")
}

func TestNoopRegistry_namesEmpty(t *testing.T) {
	r := NewNoop()
	_ = r.Gauge("io.cassandrareaper.g", func() float64 { return 1 })
	if got := r.Names(); len(got) != 0 {
		t.Fatalf("Names() = %v, want none", got)
	}
}
