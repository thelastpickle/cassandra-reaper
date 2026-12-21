package httpproxy

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// FuzzParsePrometheusMetrics checks that parsePrometheusMetrics never panics on the body of a
// node's /metrics response and that the same body gives the same metrics, in the same order, and
// the same error text twice. The prefix is fixed to the thread pools one, the keyspace is nil.
func FuzzParsePrometheusMetrics(f *testing.F) {
	for _, name := range []string{"metrics_edge_cases.txt", "metrics_pending_tasks.txt", "metrics_percent_repaired.txt"} {
		body, err := os.ReadFile(filepath.Join("testdata", name))
		if err != nil {
			f.Fatal(err)
		}
		f.Add(string(body))
	}
	for _, s := range []string{
		threadPoolMetricsPrefix + "_x{pool_name=\"p\"} 1.0\n", threadPoolMetricsPrefix + "_x{pool_name=\"p\"} 1e999\n",
		threadPoolMetricsPrefix + "_x{pool_name=\"p\"} NaN\n", threadPoolMetricsPrefix + "_a__b{pool_name=\"p\"} 1.0\n",
		threadPoolMetricsPrefix + "_x 7\n", "# HELP x y\n", "", "{", "\n\n",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, body string) {
		parse := func() string {
			p := newTestMetricsProxy()
			p.now = func() time.Time { return time.Unix(0, 0).UTC() } // the clock is not the input
			got, err := p.parsePrometheusMetrics(threadPoolMetricsPrefix, body, nil)
			// %#v prints a NaN value as NaN, so two equal results print the same, which
			// reflect.DeepEqual and == would refuse.
			return fmt.Sprintf("%#v, %v", got, err)
		}
		if first, second := parse(), parse(); first != second {
			t.Fatalf("parsePrometheusMetrics(%q) = %s then %s", body, first, second)
		}
	})
}
