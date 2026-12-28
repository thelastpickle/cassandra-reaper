package api

import (
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
)

// TestMain sets the process zone to UTC, the captured JVM's, before any test or server
// goroutine runs (see utcLocal), and checks every record carries a logger name.
func TestMain(m *testing.M) {
	time.Local = time.UTC
	os.Exit(loggingtest.Install(m))
}

// wantLogger maps a message prefix to the Java logger its records must carry.
type wantLogger struct{ prefix, logger string }

// checkLoggerNames fails the test unless every record has exactly one logger name, each prefix
// of want matches at least one record, and every record a prefix matches has that prefix's name.
func checkLoggerNames(t *testing.T, records []loggingtest.Record, want []wantLogger) {
	t.Helper()
	seen := make([]bool, len(want))
	for _, r := range records {
		if len(r.Loggers) != 1 {
			t.Errorf("record %q has logger names %q, want exactly one", r.Message, r.Loggers)
		}
		for i, w := range want {
			if strings.HasPrefix(r.Message, w.prefix) {
				seen[i] = true
				if r.Logger() != w.logger {
					t.Errorf("record %q: logger %q, want %q", r.Message, r.Loggers, w.logger)
				}
			}
		}
	}
	for i, w := range want {
		if !seen[i] {
			t.Errorf("no record starting %q (records: %+v)", w.prefix, records)
		}
	}
}

// One request to each resource family, a panic, a net/http error-log line and a stopped
// connector: each record carries its Java class's logger, once.
func TestLoggerNames_resources(t *testing.T) {
	rec := loggingtest.NewRecorder()
	e := newResourceServer(t, func(o *Options) { o.Logger = slog.New(rec) })
	e.server.HandleApp("GET /panic", http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") }))
	const id = "7d5d3c30-0000-11ee-0000-000000000000"
	for _, path := range []string{"/ping", "/cluster", "/repair_run/" + id, "/repair_schedule/" + id, "/node/tokens/nope/h", "/panic"} {
		e.do("GET", path, nil)
	}
	e.server.app.ErrorLog.Print("http: TLS handshake error from 127.0.0.1:1: EOF")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_ = ln.Close()
	e.server.serve(e.server.admin, ln, "admin")

	checkLoggerNames(t, rec.Records(), []wantLogger{
		{"ping called", pingResourceLogger},
		{"get cluster list called", clusterResourceLogger},
		{"get repair_run called", repairRunResourceLogger},
		{"get repair_schedule called", repairScheduleResourceLogger},
		{javaNullClusterMessage, nodeStatsResourceLogger},
		{"Error handling a request", loggingExceptionMapperLogger},
		{"HTTP request", requestLogger},
		{"http: TLS handshake error", jettyServerLogger},
		{"HTTP server stopped", jettyServerLogger},
	})
}

// writeInternalError of a resource logs under Dropwizard's exception mapper, not the resource.
func TestLoggerNames_internalError(t *testing.T) {
	rec := loggingtest.NewRecorder()
	e := newResourceServer(t, func(o *Options) { o.Logger = slog.New(rec) })
	_ = e.app.Storage.Close()
	if got := e.do("GET", "/cluster", nil); got.StatusCode != http.StatusInternalServerError {
		t.Fatalf("GET /cluster on closed storage: %d %s", got.StatusCode, got.Body)
	}
	checkLoggerNames(t, rec.Records(), []wantLogger{
		{"get cluster list called", clusterResourceLogger},
		{"Error handling a request", loggingExceptionMapperLogger},
	})
}

// Start logs Jetty's "Started <connector>" lines under its connector logger.
func TestLoggerNames_connectors(t *testing.T) {
	rec := loggingtest.NewRecorder()
	s, err := New(Options{Config: testConfig(), Storage: newTestStorage(t), Logger: slog.New(rec)})
	if err != nil {
		t.Fatal(err)
	}
	startServer(t, s)
	checkLoggerNames(t, rec.Records(), []wantLogger{
		{"Started application connector", jettyConnectorLogger},
		{"Started admin connector", jettyConnectorLogger},
	})
}

// A nil Options.Logger is the default logger, resolved by New, and the records are named all
// the same.
func TestLoggerNames_nilLogger(t *testing.T) {
	rec := loggingtest.NewRecorder()
	loggingtest.Capture(t, rec)
	e := newResourceServer(t, func(o *Options) { o.Logger = nil })
	e.do("GET", "/ping", nil)
	e.do("GET", "/cluster", nil)
	checkLoggerNames(t, rec.Records(), []wantLogger{
		{"ping called", pingResourceLogger},
		{"get cluster list called", clusterResourceLogger},
		{"HTTP request", requestLogger},
	})
}
