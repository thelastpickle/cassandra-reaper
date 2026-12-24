package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
)

func TestServer_writeJSONNoHTMLEscapingGoExtra(t *testing.T) {
	rec := httptest.NewRecorder()
	if err := writeJSON(rec, http.StatusOK, map[string]string{"a": "<&>"}); err != nil {
		t.Fatal(err)
	}
	if got := rec.Body.String(); got != `{"a":"<&>"}` {
		t.Errorf("body = %q", got)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d", rec.Code)
	}
}

func TestServer_writeJSONMarshalErrorGoExtra(t *testing.T) {
	var logs logRecords
	loggingtest.Capture(t, logs.logger().Handler())
	rec := httptest.NewRecorder()
	if err := writeJSON(rec, http.StatusOK, map[string]any{"c": make(chan int)}); err == nil {
		t.Fatal("want marshal error")
	}
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", rec.Code)
	}
	if !internalErrorBody.MatchString(rec.Body.String()) {
		t.Errorf("body = %q", rec.Body.String())
	}
	if r := logs.records(t); len(r) != 1 || r[0]["level"] != "ERROR" {
		t.Errorf("log records = %v", r)
	}
}

func TestServer_writeErrorGoExtra(t *testing.T) {
	rec := httptest.NewRecorder()
	writeError(rec, http.StatusBadRequest, "m")
	if got := rec.Body.String(); got != `{"code":400,"message":"m"}` {
		t.Errorf("body = %q", got)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d", rec.Code)
	}
}

func TestServer_writeStatusErrorGoExtra(t *testing.T) {
	rec := httptest.NewRecorder()
	writeStatusError(rec, http.StatusConflict)
	if got := rec.Body.String(); got != `{"code":409,"message":"HTTP 409 Conflict"}` {
		t.Errorf("body = %q", got)
	}
}

func TestServer_writeTextGoExtra(t *testing.T) {
	rec := httptest.NewRecorder()
	writeText(rec, http.StatusNotFound, "application/json", `Cluster with name "x" not found`)
	if got := rec.Body.String(); got != `Cluster with name "x" not found` {
		t.Errorf("body = %q", got)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	if rec.Code != http.StatusNotFound {
		t.Errorf("status = %d", rec.Code)
	}
}
