package metrics

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
)

func TestMain(m *testing.M) { os.Exit(loggingtest.Install(m)) }

// checkOneLogger fails the test unless records holds messages, in order, each with exactly the
// one logger name want.
func checkOneLogger(t *testing.T, records []loggingtest.Record, want string, messages ...string) {
	t.Helper()
	if len(records) != len(messages) {
		t.Fatalf("records = %+v, want %q", records, messages)
	}
	for i, r := range records {
		if r.Message != messages[i] || len(r.Loggers) != 1 || r.Loggers[0] != want {
			t.Errorf("record %d = %+v, want %q under %q (once)", i, r, messages[i], want)
		}
	}
}

func TestLoggerNames_exporter(t *testing.T) {
	r := NewDropwizardRegistry()
	mustGauge(t, r, "a-b", 1)
	mustGauge(t, r, "a.b", 2)
	rec := loggingtest.NewRecorder()
	h := Handler(r, slog.New(rec))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/prometheusMetrics", nil))
	checkOneLogger(t, rec.Records(), dropwizardExportsLogger,
		"metric clashes with one already exported under the same Prometheus name; skipped")
}

// A nil logger is the default logger, as it is when NewExporter is called.
func TestLoggerNames_exporterNilLogger(t *testing.T) {
	r := NewDropwizardRegistry()
	mustGauge(t, r, "a-b", 1)
	mustGauge(t, r, "a.b", 2)
	rec := loggingtest.NewRecorder()
	loggingtest.Capture(t, rec)
	h := Handler(r, nil)
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/prometheusMetrics", nil))
	checkOneLogger(t, rec.Records(), dropwizardExportsLogger,
		"metric clashes with one already exported under the same Prometheus name; skipped")
}

func TestLoggerNames_handlerErrorLog(t *testing.T) {
	rec := loggingtest.NewRecorder()
	handlerErrorLog(slog.New(rec)).Print("error gathering metrics")
	checkOneLogger(t, rec.Records(), jettyServerLogger, "error gathering metrics")
}

func TestLoggerNames_registry(t *testing.T) {
	rec := loggingtest.NewRecorder()
	loggingtest.Capture(t, rec)
	r := NewDropwizardRegistry()
	r.Counter("c").Inc()
	r.Histogram("c").Update(1)
	checkOneLogger(t, rec.Records(), metricRegistryLogger, "metric name already registered as another kind; using a no-op")
}
