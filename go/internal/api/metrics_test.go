package api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/metrics"
)

func TestServer_prometheusMetricsOnAdmin(t *testing.T) {
	reg := metrics.NewDropwizardRegistry()
	reg.Counter("io.cassandrareaper.service.RepairManager.repairDone.DONE").Inc()
	s, err := New(Options{Config: testConfig(), Storage: newTestStorage(t), Metrics: metrics.Handler(reg, nil)})
	if err != nil {
		t.Fatal(err)
	}
	got := serve(s.AdminHandler(), httptest.NewRequest(http.MethodGet, "/prometheusMetrics", nil))
	if got.StatusCode != http.StatusOK {
		t.Fatalf("status %d: %s", got.StatusCode, got.Body)
	}
	if ct := got.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Errorf("Content-Type = %q, want text/plain; version=0.0.4...", ct)
	}
	for _, want := range []string{"go_goroutines", "io_cassandrareaper_service_RepairManager_repairDone_DONE 1"} {
		if !bytes.Contains(got.Body, []byte(want)) {
			t.Errorf("body lacks %q", want)
		}
	}
	// Not on the app port, and no trailing-slash form (Dropwizard's admin servlet has none).
	if got := serve(s.AppHandler(), httptest.NewRequest(http.MethodGet, "/prometheusMetrics", nil)); got.StatusCode != http.StatusNotFound {
		t.Errorf("app /prometheusMetrics: %d, want 404", got.StatusCode)
	}
	if got := serve(s.AdminHandler(), httptest.NewRequest(http.MethodGet, "/prometheusMetrics/", nil)); got.StatusCode != http.StatusNotFound {
		t.Errorf("admin /prometheusMetrics/: %d, want 404", got.StatusCode)
	}
}

func TestServer_prometheusMetricsAbsentWithoutHandler(t *testing.T) {
	s := newTestServer(t, testConfig())
	if got := serve(s.AdminHandler(), httptest.NewRequest(http.MethodGet, "/prometheusMetrics", nil)); got.StatusCode != http.StatusNotFound {
		t.Errorf("admin /prometheusMetrics with no Metrics: %d, want 404", got.StatusCode)
	}
}
