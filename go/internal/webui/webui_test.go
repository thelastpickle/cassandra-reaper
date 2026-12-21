package webui

import (
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"testing/fstest"
	"time"
)

var testModTime = time.Date(2026, 12, 16, 10, 20, 30, 0, time.UTC)

func testFS() fstest.MapFS {
	return fstest.MapFS{
		"index.html":       {Data: []byte("<html>index</html>")},
		"login.html":       {Data: []byte("<html>login</html>")},
		"index.js":         {Data: []byte("var x = 1;")},
		"style.css":        {Data: []byte("body{}")},
		"logo.png":         {Data: []byte("\x89PNG")},
		"fonts/a.woff2":    {Data: []byte("wOF2")},
		"sub/index.html":   {Data: []byte("<html>sub</html>")},
		"unknown.weirdext": {Data: []byte("?")},
	}
}

func newTestHandler(t *testing.T) http.Handler {
	t.Helper()
	h, err := newHandler(testFS(), testModTime.Add(123*time.Millisecond), BuildInfo{})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

type response struct {
	*http.Response
	body string
}

func do(h http.Handler, r *http.Request) response {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	resp := rec.Result()
	b, _ := io.ReadAll(resp.Body)
	return response{resp, string(b)}
}

func get(h http.Handler, path string, hdr ...string) response {
	r := httptest.NewRequest("GET", path, nil)
	for i := 0; i+1 < len(hdr); i += 2 {
		r.Header.Set(hdr[i], hdr[i+1])
	}
	return do(h, r)
}

// /webui/ and /webui/index.html answer index.html with the same ETag.
func TestHandler_indexPaths(t *testing.T) {
	h := newTestHandler(t)
	var etag string
	for _, p := range []string{"/webui/", "/webui/index.html"} {
		got := get(h, p)
		if got.StatusCode != 200 || got.body != "<html>index</html>" {
			t.Fatalf("%s: %d %q", p, got.StatusCode, got.body)
		}
		if ct := got.Header.Get("Content-Type"); ct != "text/html;charset=utf-8" {
			t.Errorf("%s Content-Type %q", p, ct)
		}
		if lm := got.Header.Get("Last-Modified"); lm != "Wed, 16 Dec 2026 10:20:30 GMT" {
			t.Errorf("%s Last-Modified %q", p, lm)
		}
		if cl := got.Header.Get("Content-Length"); cl != "18" {
			t.Errorf("%s Content-Length %q", p, cl)
		}
		e := got.Header.Get("ETag")
		if !regexp.MustCompile(`^"[0-9a-f]{8}"$`).MatchString(e) {
			t.Errorf("%s ETag %q", p, e)
		}
		if etag != "" && e != etag {
			t.Errorf("%s ETag %q differs from %q", p, e, etag)
		}
		etag = e
	}
	if e := get(h, "/webui/login.html").Header.Get("ETag"); e == etag {
		t.Errorf("login.html has index.html's ETag %q", e)
	}
}

// /webui (no slash) redirects to the relative webui/, so the page's relative asset paths resolve
// and a URL prefix in front is kept; HEAD the same, without a body.
func TestHandler_rootRedirect(t *testing.T) {
	h := newTestHandler(t)
	for _, m := range []string{"GET", "HEAD"} {
		got := do(h, httptest.NewRequest(m, "/webui", nil))
		if got.StatusCode != 302 || got.Header.Get("Location") != "webui/" || got.body != "" {
			t.Errorf("%s /webui: %d %q %q", m, got.StatusCode, got.Header.Get("Location"), got.body)
		}
	}
}

func TestHandler_contentTypes(t *testing.T) {
	h := newTestHandler(t)
	for path, want := range map[string]string{
		"/webui/index.html":       "text/html;charset=utf-8",
		"/webui/index.js":         "text/javascript;charset=utf-8",
		"/webui/index.js?abc123":  "text/javascript;charset=utf-8",
		"/webui/style.css":        "text/css;charset=utf-8",
		"/webui/logo.png":         "image/png",
		"/webui/fonts/a.woff2":    "font/woff2",
		"/webui/unknown.weirdext": "text/html;charset=utf-8",
	} {
		got := get(h, path)
		if got.StatusCode != 200 {
			t.Errorf("%s: %d", path, got.StatusCode)
			continue
		}
		if ct := got.Header.Get("Content-Type"); ct != want {
			t.Errorf("%s Content-Type %q, want %q", path, ct, want)
		}
	}
}

// A missing file, a directory with or without a slash and an escape attempt answer 404 with an
// empty body, as AssetServlet does.
func TestHandler_notFoundEmpty(t *testing.T) {
	h := newTestHandler(t)
	for _, p := range []string{"/webui/nope.js", "/webui/sub/", "/webui/fonts/", "/webui/fonts", "/webui/../etc/passwd", "/webuix", "/other"} {
		r := httptest.NewRequest("GET", "/webui/", nil)
		r.URL.Path = p
		got := do(h, r)
		if got.StatusCode != 404 || got.body != "" || got.Header.Get("Content-Length") != "0" {
			t.Errorf("%s: %d %q CL=%q", p, got.StatusCode, got.body, got.Header.Get("Content-Length"))
		}
	}
}

func TestHandler_conditional(t *testing.T) {
	h := newTestHandler(t)
	etag := get(h, "/webui/").Header.Get("ETag")

	got := get(h, "/webui/", "If-None-Match", etag)
	if got.StatusCode != 304 || got.body != "" {
		t.Errorf("matching If-None-Match: %d %q", got.StatusCode, got.body)
	}
	if got.Header.Get("ETag") != etag {
		t.Errorf("304 ETag %q", got.Header.Get("ETag"))
	}
	if got := get(h, "/webui/", "If-None-Match", `"00000000"`); got.StatusCode != 200 {
		t.Errorf("other If-None-Match: %d", got.StatusCode)
	}
	if got := get(h, "/webui/", "If-Modified-Since", "Wed, 16 Dec 2026 10:20:30 GMT"); got.StatusCode != 304 || got.body != "" {
		t.Errorf("If-Modified-Since = Last-Modified: %d %q", got.StatusCode, got.body)
	}
	if got := get(h, "/webui/", "If-Modified-Since", "Thu, 17 Dec 2026 00:00:00 GMT"); got.StatusCode != 304 {
		t.Errorf("If-Modified-Since later: %d", got.StatusCode)
	}
	if got := get(h, "/webui/", "If-Modified-Since", "Tue, 15 Dec 2026 00:00:00 GMT"); got.StatusCode != 200 {
		t.Errorf("If-Modified-Since earlier: %d", got.StatusCode)
	}
	if got := get(h, "/webui/", "If-Modified-Since", "garbage"); got.StatusCode != 200 {
		t.Errorf("If-Modified-Since unparseable: %d", got.StatusCode)
	}
}

func TestHandler_head(t *testing.T) {
	h := newTestHandler(t)
	got := do(h, httptest.NewRequest("HEAD", "/webui/index.js", nil))
	if got.StatusCode != 200 || got.body != "" || got.Header.Get("Content-Length") != "10" ||
		got.Header.Get("Content-Type") != "text/javascript;charset=utf-8" || got.Header.Get("ETag") == "" {
		t.Errorf("HEAD: %d %q %v", got.StatusCode, got.body, got.Header)
	}
}

// The real Handler serves the committed UI shells, and 404s anything unknown.
func TestHandler_embedded(t *testing.T) {
	h := Handler("4.0.0-test")
	for p, want := range map[string]string{
		"/webui/":           "js/app.js",
		"/webui/index.html": "js/app.js",
		"/webui/login.html": "js/login.js",
	} {
		got := get(h, p)
		if got.StatusCode != 200 || !strings.Contains(got.body, "Content-Security-Policy") || !strings.Contains(got.body, want) {
			t.Errorf("%s: %d %.80q", p, got.StatusCode, got.body)
		}
	}
	if got := get(h, "/webui/nope.js"); got.StatusCode != 404 || got.body != "" {
		t.Errorf("nope.js: %d %q", got.StatusCode, got.body)
	}
}

func TestHandler_cacheControl(t *testing.T) {
	h := newTestHandler(t)
	got := get(h, "/webui/index.js")
	if cc := got.Header.Get("Cache-Control"); cc != "no-cache" {
		t.Fatalf("200 Cache-Control %q", cc)
	}
	got = get(h, "/webui/index.js", "If-None-Match", got.Header.Get("ETag"))
	if got.StatusCode != 304 || got.Header.Get("Cache-Control") != "no-cache" {
		t.Fatalf("304: %d %q", got.StatusCode, got.Header.Get("Cache-Control"))
	}
}

func TestNewHandler_noIndex(t *testing.T) {
	if _, err := newHandler(fstest.MapFS{"a.js": {Data: []byte("x")}}, testModTime, BuildInfo{}); err == nil {
		t.Error("no error without index.html")
	}
}

func TestNewHandler_fillsBuildInfo(t *testing.T) {
	fsys := fstest.MapFS{"index.html": {Data: []byte(`<meta content="{{VERSION}}|{{GIT_SHA}}|{{BUILD_DATE}}">`)},
		"a.js": {Data: []byte(`"{{VERSION}}"`)}}
	h, err := newHandler(fsys, testModTime, BuildInfo{Version: `4.0.0"<x>`, GitSHA: "abc123", BuildDate: "2026-12-20T10:00:00Z"})
	if err != nil {
		t.Fatal(err)
	}
	if got := get(h, "/webui/").body; got != `<meta content="4.0.0&#34;&lt;x&gt;|abc123|2026-12-20T10:00:00Z">` {
		t.Fatalf("index %q", got)
	}
	if got := get(h, "/webui/a.js").body; got != `"{{VERSION}}"` {
		t.Fatalf("only index.html is filled: %q", got)
	}
}

func TestHandler_embeddedFillsVersion(t *testing.T) {
	body := get(Handler("4.0.0-test"), "/webui/").body
	if !strings.Contains(body, `<meta name="reaper-version" content="4.0.0-test">`) || strings.Contains(body, "{{") {
		t.Fatalf("placeholders not filled: %s", body)
	}
}
