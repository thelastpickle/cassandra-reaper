package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
)

func adminMux(s *storage.Storage, clock Clock) *http.ServeMux {
	mux := http.NewServeMux()
	registerAdmin(mux, NewHealthCheck(s, clock), clock)
	return mux
}

func TestServer_adminHealthcheckLikeJava(t *testing.T) {
	got := serve(adminMux(newTestStorage(t), testutil.RealClock{}), httptest.NewRequest(http.MethodGet, "/healthcheck", nil))
	want := loadJavaCapture(t, "admin-healthcheck.txt")
	assertLikeCapture(t, got, capturedResponse{Response: want.Response}, "Content-Type", "Cache-Control")

	var gotBody, wantBody map[string]map[string]any
	if err := json.Unmarshal(got.Body, &gotBody); err != nil {
		t.Fatalf("body %q: %v", got.Body, err)
	}
	if err := json.Unmarshal(want.Body, &wantBody); err != nil {
		t.Fatal(err)
	}
	for name, wr := range wantBody {
		gr, ok := gotBody[name]
		if !ok {
			t.Errorf("no %q entry in %s", name, got.Body)
			continue
		}
		gotKeys, wantKeys := keys(gr), keys(wr)
		if !slices.Equal(gotKeys, wantKeys) {
			t.Errorf("%s keys = %v, want %v", name, gotKeys, wantKeys)
		}
		if gr["healthy"] != true {
			t.Errorf("%s healthy = %v", name, gr["healthy"])
		}
		ts, _ := gr["timestamp"].(string)
		if _, err := time.Parse(healthTimestampLayout, ts); err != nil {
			t.Errorf("%s timestamp %q: %v", name, ts, err)
		}
	}
	if len(gotBody) != len(wantBody) {
		t.Errorf("entries = %v, want %v", keys(gotBody), keys(wantBody))
	}
}

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func TestServer_adminHealthcheckExactBytes(t *testing.T) {
	got := serve(adminMux(newTestStorage(t), testutil.NewFakeClock(healthTestStart)),
		httptest.NewRequest(http.MethodGet, "/healthcheck", nil))
	want := `{"deadlocks":{"healthy":true,"duration":0,"timestamp":"2026-12-16T10:20:48.644Z"},"reaper":{"healthy":true,"duration":0,"timestamp":"2026-12-16T10:20:48.644Z"}}`
	if got.StatusCode != http.StatusOK || string(got.Body) != want {
		t.Errorf("got %d %s\nwant 200 %s", got.StatusCode, got.Body, want)
	}
}

func TestServer_adminHealthcheckStorageClosed(t *testing.T) {
	s := newTestStorage(t)
	mux := adminMux(s, testutil.NewFakeClock(healthTestStart))
	_ = s.Close()
	got := serve(mux, httptest.NewRequest(http.MethodGet, "/healthcheck", nil))
	want := `{"deadlocks":{"healthy":true,"duration":0,"timestamp":"2026-12-16T10:20:48.644Z"},"reaper":{"healthy":false,"message":"storage not connected","duration":0,"timestamp":"2026-12-16T10:20:48.644Z"}}`
	if got.StatusCode != http.StatusInternalServerError || string(got.Body) != want {
		t.Errorf("got %d %s\nwant 500 %s", got.StatusCode, got.Body, want)
	}
}

func TestServer_adminHealthcheckDaoErrorObject(t *testing.T) {
	s := newTestStorage(t)
	_, fail := withCountingClusters(s)
	boom := fmt.Errorf("wrap: %w", errors.New("boom"))
	fail.Store(&boom)
	got := serve(adminMux(s, testutil.NewFakeClock(healthTestStart)), httptest.NewRequest(http.MethodGet, "/healthcheck", nil))
	if got.StatusCode != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", got.StatusCode)
	}
	var body struct {
		Reaper struct {
			Healthy bool   `json:"healthy"`
			Message string `json:"message"`
			Error   struct {
				Type    string `json:"type"`
				Message string `json:"message"`
				Stack   []any  `json:"stack"`
				Cause   *struct {
					Type    string `json:"type"`
					Message string `json:"message"`
					Cause   any    `json:"cause"`
				} `json:"cause"`
			} `json:"error"`
		} `json:"reaper"`
	}
	if err := json.Unmarshal(got.Body, &body); err != nil {
		t.Fatalf("%s: %v", got.Body, err)
	}
	r := body.Reaper
	if r.Healthy || r.Message != "wrap: boom" || r.Error.Type != "*fmt.wrapError" ||
		r.Error.Message != "wrap: boom" || r.Error.Stack == nil || len(r.Error.Stack) != 0 {
		t.Errorf("reaper = %+v (%s)", r, got.Body)
	}
	if r.Error.Cause == nil || r.Error.Cause.Message != "boom" || r.Error.Cause.Type != "*errors.errorString" || r.Error.Cause.Cause != nil {
		t.Errorf("cause = %+v (%s)", r.Error.Cause, got.Body)
	}
}

func TestServer_adminPing(t *testing.T) {
	got := serve(adminMux(newTestStorage(t), testutil.RealClock{}), httptest.NewRequest(http.MethodGet, "/ping", nil))
	assertLikeCapture(t, got, loadJavaCapture(t, "admin-ping.txt"), "Content-Type", "Cache-Control")
}

func TestServer_adminHealthcheckTrailingSlashNotFound(t *testing.T) {
	got := serve(adminMux(newTestStorage(t), testutil.RealClock{}), httptest.NewRequest(http.MethodGet, "/healthcheck/", nil))
	if got.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d, want 404", got.StatusCode)
	}
}
