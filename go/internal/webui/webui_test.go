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
	h, err := newHandler(testFS(), testModTime.Add(123*time.Millisecond))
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

// /webui, /webui/ and /webui/index.html all answer index.html with the same ETag, no redirect.
func TestHandler_indexPaths(t *testing.T) {
	h := newTestHandler(t)
	var etag string
	for _, p := range []string{"/webui", "/webui/", "/webui/index.html"} {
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

// With or without a UI build (the placeholder is served without one), the real Handler serves
// index.html and login.html, and 404s anything unknown.
func TestHandler_embedded(t *testing.T) {
	h := Handler()
	for _, p := range []string{"/webui", "/webui/", "/webui/login.html"} {
		got := get(h, p)
		if got.StatusCode != 200 || !strings.Contains(got.body, "<html") {
			t.Errorf("%s: %d %.60q", p, got.StatusCode, got.body)
		}
	}
	if got := get(h, "/webui/nope.js"); got.StatusCode != 404 || got.body != "" {
		t.Errorf("nope.js: %d %q", got.StatusCode, got.body)
	}
}

func TestNewHandler_noIndex(t *testing.T) {
	if _, err := newHandler(fstest.MapFS{"a.js": {Data: []byte("x")}}, testModTime); err == nil {
		t.Error("no error without index.html")
	}
}

// Without a UI build, dist holds only .gitkeep and the committed placeholder is served; with a
// build, dist is served. .gitkeep is never an asset.
func TestPickUI(t *testing.T) {
	placeholder := fstest.MapFS{
		"index.html": {Data: []byte("<html>placeholder</html>")},
		"login.html": {Data: []byte("<html>placeholder login</html>")},
	}
	empty := fstest.MapFS{".gitkeep": {}}
	built := fstest.MapFS{".gitkeep": {}, "index.html": {Data: []byte("<html>built</html>")}, "index.js": {Data: []byte("x")}}

	for _, c := range []struct {
		name  string
		dist  fstest.MapFS
		index string
		js    int
	}{
		{"no build", empty, "placeholder", 404},
		{"build", built, "built", 200},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, err := newHandler(pickUI(c.dist, placeholder), testModTime)
			if err != nil {
				t.Fatal(err)
			}
			if got := get(h, "/webui/"); got.StatusCode != 200 || !strings.Contains(got.body, c.index) {
				t.Errorf("index: %d %q, want %s", got.StatusCode, got.body, c.index)
			}
			if got := get(h, "/webui/index.js"); got.StatusCode != c.js {
				t.Errorf("index.js: %d, want %d", got.StatusCode, c.js)
			}
			if got := get(h, "/webui/.gitkeep"); got.StatusCode != 404 {
				t.Errorf(".gitkeep: %d, want 404", got.StatusCode)
			}
		})
	}
}
