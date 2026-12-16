package api

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
)

// stubMux holds only GET /ping answering 204, enough to compare with the Java captures.
func stubMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ping", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

// routed is the app chain without CORS and middleware: normalisation, then the router.
func routed(mux *http.ServeMux) http.Handler { return normalisePath(mux, newRouter(mux)) }

func TestRouter_notFound(t *testing.T) {
	got := serve(routed(stubMux()), httptest.NewRequest(http.MethodGet, "/nonexistent", nil))
	assertLikeCapture(t, got, loadJavaCapture(t, "not-found.txt"), "Content-Type")
}

func TestRouter_methodNotAllowed(t *testing.T) {
	got := serve(routed(stubMux()), httptest.NewRequest(http.MethodPost, "/ping", nil))
	assertLikeCapture(t, got, loadJavaCapture(t, "method-not-allowed.txt"), "Content-Type", "Allow")
}

func TestRouter_options(t *testing.T) {
	got := serve(routed(stubMux()), httptest.NewRequest(http.MethodOptions, "/ping", nil))
	want := loadJavaCapture(t, "options-no-origin.txt")
	assertLikeCapture(t, got, capturedResponse{Response: want.Response}, "Content-Type", "Allow")
	if g, w := methodSet(string(got.Body)), methodSet(string(want.Body)); !slices.Equal(g, w) {
		t.Errorf("body = %q, want the methods of %q", got.Body, want.Body)
	}
}

func TestRouter_optionsUnknownPathGoExtra(t *testing.T) {
	got := serve(routed(stubMux()), httptest.NewRequest(http.MethodOptions, "/nonexistent", nil))
	assertLikeCapture(t, got, loadJavaCapture(t, "not-found.txt"), "Content-Type")
}

func TestRouter_trailingSlash(t *testing.T) {
	got := serve(routed(stubMux()), httptest.NewRequest(http.MethodGet, "/ping/", nil))
	assertLikeCapture(t, got, loadJavaCapture(t, "get-trailing-slash.txt"))
}

func TestRouter_headMatchesGetGoExtra(t *testing.T) {
	got := serve(routed(stubMux()), httptest.NewRequest(http.MethodHead, "/ping", nil))
	if got.StatusCode != http.StatusNoContent {
		t.Errorf("status = %d, want 204", got.StatusCode)
	}
}

func TestRouter_droppedRoutes(t *testing.T) {
	notFound := loadJavaCapture(t, "not-found.txt")
	cases := map[string]capturedResponse{
		"/snapshot/foo":                    loadJavaCapture(t, "dropped-snapshot.txt"),
		"/diag_event/subscription":         loadJavaCapture(t, "dropped-diag-event.txt"),
		"/crypto/encrypt/x":                notFound,
		"/node/tpstats/c/h":                notFound,
		"/node/dropped/c/h":                notFound,
		"/node/clientRequestLatencies/c/h": notFound,
		"/node/compactions/c/h":            notFound,
	}
	for path, want := range cases {
		t.Run(path, func(t *testing.T) {
			got := serve(routed(stubMux()), httptest.NewRequest(http.MethodGet, path, nil))
			assertLikeCapture(t, got, want, "Content-Type")
		})
	}
}

// Review Focus 1: a handler's own 404 is not rewritten into the router's JSON 404.
func TestRouter_handlerNotFoundUntouchedGoExtra(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /thing/{id}", func(w http.ResponseWriter, r *http.Request) {
		writeText(w, http.StatusNotFound, "application/json", "thing "+r.PathValue("id")+" not found")
	})
	got := serve(routed(mux), httptest.NewRequest(http.MethodGet, "/thing/x", nil))
	if got.StatusCode != http.StatusNotFound || string(got.Body) != "thing x not found" {
		t.Errorf("got %d %q", got.StatusCode, got.Body)
	}
}

// Review Focus 2: escapes and trailing slashes in path parameters.
func TestRouter_pathNormalisationGoExtra(t *testing.T) {
	mux := http.NewServeMux()
	var gotID string
	mux.HandleFunc("GET /thing/{id}", func(w http.ResponseWriter, r *http.Request) {
		gotID = r.PathValue("id")
		w.WriteHeader(http.StatusNoContent)
	})
	h := routed(mux)

	got := serve(h, httptest.NewRequest(http.MethodGet, "/thing/a%20b/", nil))
	if got.StatusCode != http.StatusNoContent || gotID != "a b" {
		t.Errorf("/thing/a%%20b/: status %d, id %q", got.StatusCode, gotID)
	}

	cases := map[string]string{
		"/thing/a%2Fb": `{"code":400,"message":"Ambiguous URI path separator"}`,
		"/thing/a%2fb": `{"code":400,"message":"Ambiguous URI path separator"}`,
		"/thing//":     `{"code":400,"message":"Ambiguous URI empty segment"}`,
		"//thing/x":    `{"code":400,"message":"Ambiguous URI empty segment"}`,
	}
	for path, body := range cases {
		got := serve(h, httptest.NewRequest(http.MethodGet, path, nil))
		if got.StatusCode != http.StatusBadRequest || string(got.Body) != body {
			t.Errorf("%s: got %d %q, want 400 %q", path, got.StatusCode, got.Body, body)
		}
		if ct := got.Header.Get("Content-Type"); ct != "application/json" {
			t.Errorf("%s: Content-Type = %q", path, ct)
		}
	}
}

// A registered subtree pattern such as RGO-42's "/webui/" keeps its trailing slash, so the mux
// does not redirect /webui/ to /webui and back.
func TestRouter_registeredTrailingSlashKeptGoExtra(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /webui/", func(w http.ResponseWriter, r *http.Request) {
		writeText(w, http.StatusOK, "text/plain", r.URL.Path)
	})
	got := serve(routed(mux), httptest.NewRequest(http.MethodGet, "/webui/", nil))
	if got.StatusCode != http.StatusOK || string(got.Body) != "/webui/" {
		t.Errorf("got %d %q", got.StatusCode, got.Body)
	}
}

func TestRouter_rootNotStrippedGoExtra(t *testing.T) {
	got := serve(routed(stubMux()), httptest.NewRequest(http.MethodGet, "/", nil))
	assertLikeCapture(t, got, loadJavaCapture(t, "not-found.txt"), "Content-Type")
}
