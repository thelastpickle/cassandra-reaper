package api

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// The UI is served at /webui/ through the whole app chain: /webui redirects to the relative
// webui/ (deviation: Java's AssetsBundle answers both with index.html), no trailing-slash
// stripping of /webui/, and other methods get the router's 405.
func TestServer_webui(t *testing.T) {
	h := newTestServer(t, testConfig()).AppHandler()
	if got := serve(h, httptest.NewRequest("GET", "/webui", nil)); got.StatusCode != 302 || got.Header.Get("Location") != "webui/" {
		t.Errorf("GET /webui: %d %q", got.StatusCode, got.Header.Get("Location"))
	}
	for _, p := range []string{"/webui/", "/webui/index.html", "/webui/login.html"} {
		got := serve(h, httptest.NewRequest("GET", p, nil))
		if got.StatusCode != 200 || got.Header.Get("Content-Type") != "text/html;charset=utf-8" {
			t.Errorf("GET %s: %d %q", p, got.StatusCode, got.Header.Get("Content-Type"))
		}
	}
	if got := serve(h, httptest.NewRequest("HEAD", "/webui/", nil)); got.StatusCode != 200 || len(got.Body) != 0 {
		t.Errorf("HEAD /webui/: %d %q", got.StatusCode, got.Body)
	}
	for _, p := range []string{"/webui/nope.js", "/webui/sub/", "/webui/fonts/"} {
		got := serve(h, httptest.NewRequest("GET", p, nil))
		if got.StatusCode != 404 || len(got.Body) != 0 {
			t.Errorf("GET %s: %d %q", p, got.StatusCode, got.Body)
		}
	}
	// Deviation: Jetty answers the 405 with an HTML page; Go sends the router's JSON 405.
	for _, p := range []string{"/webui/", "/webui/index.html"} {
		got := serve(h, httptest.NewRequest("POST", p, nil))
		if got.StatusCode != 405 || string(got.Body) != `{"code":405,"message":"HTTP 405 Method Not Allowed"}` {
			t.Errorf("POST %s: %d %q", p, got.StatusCode, got.Body)
		}
	}
	// Java does not redirect / to the UI.
	if got := serve(h, httptest.NewRequest("GET", "/", nil)); got.StatusCode != 404 || string(got.Body) != `{"code":404,"message":"HTTP 404 Not Found"}` {
		t.Errorf("GET /: %d %q", got.StatusCode, got.Body)
	}
}

// With access control on, the UI guard redirects pages to the login page without a token and
// lets the login page and assets through.
func TestServer_webuiAuth(t *testing.T) {
	s := newAuthServer(t)
	h := s.AppHandler()
	for _, p := range []string{"/webui", "/webui/", "/webui/index.html"} {
		got := serve(h, httptest.NewRequest("GET", p, nil))
		if got.StatusCode != 302 || got.Header.Get("Location") != "/webui/login.html" || len(got.Body) != 0 {
			t.Errorf("GET %s without token: %d %q %q", p, got.StatusCode, got.Header.Get("Location"), got.Body)
		}
	}
	if got := serve(h, httptest.NewRequest("GET", "/webui/login.html", nil)); got.StatusCode != 200 {
		t.Errorf("login.html without token: %d", got.StatusCode)
	}
	// An asset passes the guard; it is then served or 404, not a 302.
	if got := serve(h, httptest.NewRequest("GET", "/webui/index.js", nil)); got.StatusCode == 302 {
		t.Errorf("index.js without token redirected")
	}
	tok := loginToken(t, s, "reader", "readerpw")
	r := httptest.NewRequest("GET", "/webui/index.html", nil)
	r.AddCookie(&http.Cookie{Name: "jwtToken", Value: tok})
	if got := serve(h, r); got.StatusCode != 200 {
		t.Errorf("index.html with jwtToken cookie: %d", got.StatusCode)
	}
	if got := serve(h, withBearer(httptest.NewRequest("GET", "/webui/", nil), tok)); got.StatusCode != 200 {
		t.Errorf("/webui/ with Bearer: %d", got.StatusCode)
	}
	// The features endpoint is open: the login page may read it.
	if got := serve(h, httptest.NewRequest("GET", "/reaper/features", nil)); got.StatusCode != 200 {
		t.Errorf("features without token: %d", got.StatusCode)
	}
}

func TestServer_featuresGoExtra(t *testing.T) {
	h := newTestServer(t, testConfig()).AppHandler()
	got := serve(h, httptest.NewRequest("GET", "/reaper/features", nil))
	if got.StatusCode != 200 || got.Header.Get("Content-Type") != "application/json" ||
		string(got.Body) != `{"snapshots":false,"diagEvents":false,"nodeStats":false,"jmx":false}` {
		t.Errorf("features: %d %q %q", got.StatusCode, got.Header.Get("Content-Type"), got.Body)
	}
}
