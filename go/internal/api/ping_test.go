package api

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
)

func pingMux(t *testing.T) (*http.ServeMux, func()) {
	t.Helper()
	s := newTestStorage(t)
	mux := http.NewServeMux()
	mux.Handle("GET /ping", pingHandler(NewHealthCheck(s, testutil.NewFakeClock(healthTestStart)), slog.New(slog.DiscardHandler)))
	return mux, func() { _ = s.Close() }
}

// testPing checks status, body and Content-Type: Java's explicit @HEAD method gets the
// resource's @Produces type (text/plain) on its bodiless answer, GET gets none (seen on the
// live Java 5.2.1 by the contract suite, RGO-45).
func testPing(t *testing.T, method, contentType string) {
	mux, closeStorage := pingMux(t)
	got := serve(mux, httptest.NewRequest(method, "/ping", nil))
	if got.StatusCode != http.StatusNoContent || len(got.Body) != 0 {
		t.Errorf("healthy: %d %q, want 204", got.StatusCode, got.Body)
	}
	if ct := got.Header.Get("Content-Type"); ct != contentType {
		t.Errorf("healthy: Content-Type %q, want %q", ct, contentType)
	}
	closeStorage()
	got = serve(mux, httptest.NewRequest(method, "/ping", nil))
	if got.StatusCode != http.StatusInternalServerError || len(got.Body) != 0 {
		t.Errorf("unhealthy: %d %q, want 500 with no body", got.StatusCode, got.Body)
	}
	if ct := got.Header.Get("Content-Type"); ct != contentType {
		t.Errorf("unhealthy: Content-Type %q, want %q", ct, contentType)
	}
}

func TestPingResource_getPing(t *testing.T)  { testPing(t, http.MethodGet, "") }
func TestPingResource_headPing(t *testing.T) { testPing(t, http.MethodHead, "text/plain") }
