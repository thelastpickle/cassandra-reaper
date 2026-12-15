package metrics

import "testing"

func TestName(t *testing.T) {
	cases := []struct {
		class string
		parts []string
		want  string
	}{
		{"a.B", []string{"x", "", "y"}, "a.B.x.y"},
		{"a.B", nil, "a.B"},
		{"a.B", []string{""}, "a.B"},
		{"a.B", []string{"takeLead", "failed"}, "a.B.takeLead.failed"},
	}
	for _, c := range cases {
		if got := Name(c.class, c.parts...); got != c.want {
			t.Errorf("Name(%q, %q) = %q, want %q", c.class, c.parts, got, c.want)
		}
	}
}

func TestCleanName(t *testing.T) {
	cases := map[string]string{
		"my.cluster!":  "mycluster",
		"Test_Cluster": "Test_Cluster",
		"a-b c":        "a-bc",
		"":             "",
	}
	for in, want := range cases {
		if got := CleanName(in); got != want {
			t.Errorf("CleanName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCleanHostName(t *testing.T) {
	cases := map[string]string{
		"":           "null",
		"10.0.0.1":   "10-0-0-1",
		"host:7199":  "host7199",
		"node1.dc_a": "node1-dc_a",
	}
	for in, want := range cases {
		if got := CleanHostName(in); got != want {
			t.Errorf("CleanHostName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNoopRegistry_timerAndHistogram(t *testing.T) {
	r := NewNoop()
	stop := r.Timer("t").Time()
	stop()
	r.Histogram("h").Update(3)
}
