package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
)

func pingMux(t *testing.T) (*http.ServeMux, func()) {
	t.Helper()
	s := newTestStorage(t)
	mux := http.NewServeMux()
	mux.Handle("GET /ping", pingHandler(NewHealthCheck(s, testutil.NewFakeClock(healthTestStart))))
	return mux, func() { _ = s.Close() }
}

func testPing(t *testing.T, method string) {
	mux, closeStorage := pingMux(t)
	got := serve(mux, httptest.NewRequest(method, "/ping", nil))
	if got.StatusCode != http.StatusNoContent || len(got.Body) != 0 {
		t.Errorf("healthy: %d %q, want 204", got.StatusCode, got.Body)
	}
	closeStorage()
	got = serve(mux, httptest.NewRequest(method, "/ping", nil))
	if got.StatusCode != http.StatusInternalServerError || len(got.Body) != 0 {
		t.Errorf("unhealthy: %d %q, want 500 with no body", got.StatusCode, got.Body)
	}
}

func TestPingResource_getPing(t *testing.T)  { testPing(t, http.MethodGet) }
func TestPingResource_headPing(t *testing.T) { testPing(t, http.MethodHead) }
