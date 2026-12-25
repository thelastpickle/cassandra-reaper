package api

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
)

var internalErrorBody = regexp.MustCompile(`^\{"code":500,"message":"There was an error processing your request\. It has been logged \(ID ([0-9a-f]{16})\)\."\}$`)

// logRecords is a slog handler collecting records, for asserting on log output.
type logRecords struct {
	buf bytes.Buffer
}

func (l *logRecords) logger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(&l.buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func (l *logRecords) records(t *testing.T) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(l.buf.String()), "\n") {
		if line == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		out = append(out, m)
	}
	return out
}

func TestServer_recoverPanicGoExtra(t *testing.T) {
	var logs logRecords
	h := recoverMiddleware(logs.logger(), http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("boom")
	}))
	got := serve(h, httptest.NewRequest(http.MethodGet, "/x", nil))
	if got.StatusCode != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", got.StatusCode)
	}
	m := internalErrorBody.FindStringSubmatch(string(got.Body))
	if m == nil {
		t.Fatalf("body = %q", got.Body)
	}
	if ct := got.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	var errs []map[string]any
	for _, r := range logs.records(t) {
		if r["level"] == "ERROR" {
			errs = append(errs, r)
		}
	}
	if len(errs) != 1 {
		t.Fatalf("error records = %v", errs)
	}
	if want := "Error handling a request: " + m[1]; errs[0]["msg"] != want {
		t.Errorf("log msg = %q, want %q", errs[0]["msg"], want)
	}
	if errs[0]["panic"] != "boom" {
		t.Errorf("panic attr = %v", errs[0]["panic"])
	}
}

func TestServer_recoverAfterWriteGoExtra(t *testing.T) {
	var logs logRecords
	h := recoverMiddleware(logs.logger(), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeText(w, http.StatusOK, "text/plain", "partial")
		panic("late")
	}))
	got := serve(h, httptest.NewRequest(http.MethodGet, "/x", nil))
	if got.StatusCode != http.StatusOK || string(got.Body) != "partial" {
		t.Errorf("got %d %q, want the already written response", got.StatusCode, got.Body)
	}
}

func TestServer_recoverAbortHandlerPropagatesGoExtra(t *testing.T) {
	var logs logRecords
	h := recoverMiddleware(logs.logger(), http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	}))
	defer func() {
		if v := recover(); v != http.ErrAbortHandler { //nolint:errorlint // v is a recover() value
			t.Errorf("recovered %v, want http.ErrAbortHandler", v)
		}
	}()
	serve(h, httptest.NewRequest(http.MethodGet, "/x", nil))
	t.Error("panic did not propagate")
}

func TestServer_loggingMiddlewareGoExtra(t *testing.T) {
	var logs logRecords
	h := loggingMiddleware(logs.logger(), accessLog{}, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeText(w, http.StatusTeapot, "text/plain", "abc")
	}))
	serve(h, httptest.NewRequest(http.MethodPost, "/some/path", nil))
	recs := logs.records(t)
	if len(recs) != 1 {
		t.Fatalf("records = %v", recs)
	}
	r := recs[0]
	if r["level"] != "DEBUG" || r["method"] != "POST" || r["path"] != "/some/path" ||
		r["status"] != float64(http.StatusTeapot) || r["bytes"] != float64(3) {
		t.Errorf("record = %v", r)
	}
	if _, ok := r["duration"]; !ok {
		t.Errorf("record has no duration: %v", r)
	}
}

func TestServer_loggingDefaultStatusGoExtra(t *testing.T) {
	var logs logRecords
	h := loggingMiddleware(logs.logger(), accessLog{}, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("x"))
	}))
	serve(h, httptest.NewRequest(http.MethodGet, "/", nil))
	if r := logs.records(t); len(r) != 1 || r[0]["status"] != float64(200) {
		t.Errorf("records = %v", r)
	}
}

// The status-recording writer unwraps, so http.ResponseController reaches the real writer.
func TestServer_statusWriterUnwrapsGoExtra(t *testing.T) {
	var logs logRecords
	h := loggingMiddleware(logs.logger(), accessLog{}, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Errorf("Flush: %v", err)
		}
	}))
	serve(h, httptest.NewRequest(http.MethodGet, "/", nil))
}
