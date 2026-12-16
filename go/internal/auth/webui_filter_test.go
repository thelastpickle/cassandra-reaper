package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
)

// newWebuiTestAuth is WebuiAuthenticationFilterTest.setUp: one user, testuser (operator).
func newWebuiTestAuth(t *testing.T) *Auth {
	t.Helper()
	ac := testAccessControl()
	ac.Users = []config.User{{Username: "testuser", Password: "testpass", Roles: []string{"operator"}}}
	a, _ := newTestAuth(t, ac, testNow)
	return a
}

func mintWebuiToken(t *testing.T, user string, iat, exp time.Time) string {
	t.Helper()
	return mint(t, mustKey(t, defaultSecret), tokenClaims{Subject: user, IssuedAt: jwt.NewNumericDate(iat), ExpiresAt: jwt.NewNumericDate(exp)})
}

func createValidJwtToken(t *testing.T, user string) string {
	return mintWebuiToken(t, user, testNow, testNow.Add(time.Hour))
}

func createExpiredJwtToken(t *testing.T, user string) string {
	return mintWebuiToken(t, user, testNow.Add(-2*time.Hour), testNow.Add(-time.Hour))
}

func checkPassed(t *testing.T, name string, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != 200 || rec.Body.String() != "ok" {
		t.Errorf("%s: got %d %v, want passed through", name, rec.Code, rec.Header())
	}
}

func checkRedirected(t *testing.T, name string, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != "/webui/login.html" || rec.Body.Len() != 0 {
		t.Errorf("%s: got %d %v %q, want a 302 to /webui/login.html", name, rec.Code, rec.Header(), rec.Body.String())
	}
}

func webuiRequest(path, authz string, cookie *http.Cookie) *http.Request {
	r := httptest.NewRequest("GET", path, nil)
	if authz != "" {
		r.Header.Set("Authorization", authz)
	}
	if cookie != nil {
		r.AddCookie(cookie)
	}
	return r
}

func TestWebuiAuthenticationFilter_testAllowsLoginPage(t *testing.T) {
	a := newWebuiTestAuth(t)
	checkPassed(t, "login page", serve(a.WebuiFilter(okHandler), webuiRequest("/webui/login.html", "", nil)))
}

func TestWebuiAuthenticationFilter_testAllowsStaticAssets(t *testing.T) {
	a := newWebuiTestAuth(t)
	checkPassed(t, "asset", serve(a.WebuiFilter(okHandler), webuiRequest("/webui/assets/style.css", "", nil)))
}

func TestWebuiAuthenticationFilter_testRedirectsUnauthenticatedRequest(t *testing.T) {
	a := newWebuiTestAuth(t)
	checkRedirected(t, "no token", serve(a.WebuiFilter(okHandler), webuiRequest("/webui/index.html", "", nil)))
}

func TestWebuiAuthenticationFilter_testAllowsValidJwtInHeader(t *testing.T) {
	a := newWebuiTestAuth(t)
	tok := createValidJwtToken(t, "testuser")
	checkPassed(t, "header", serve(a.WebuiFilter(okHandler), webuiRequest("/webui/index.html", "Bearer "+tok, nil)))
}

func TestWebuiAuthenticationFilter_testAllowsValidJwtInCookie(t *testing.T) {
	a := newWebuiTestAuth(t)
	tok := createValidJwtToken(t, "testuser")
	checkPassed(t, "cookie", serve(a.WebuiFilter(okHandler), webuiRequest("/webui/index.html", "", &http.Cookie{Name: "jwtToken", Value: tok})))
}

func TestWebuiAuthenticationFilter_testRejectsInvalidJwtToken(t *testing.T) {
	a := newWebuiTestAuth(t)
	checkRedirected(t, "invalid", serve(a.WebuiFilter(okHandler), webuiRequest("/webui/index.html", "Bearer invalid_token", nil)))
}

func TestWebuiAuthenticationFilter_testRejectsExpiredJwtToken(t *testing.T) {
	a := newWebuiTestAuth(t)
	tok := createExpiredJwtToken(t, "testuser")
	checkRedirected(t, "expired", serve(a.WebuiFilter(okHandler), webuiRequest("/webui/index.html", "Bearer "+tok, nil)))
}

func TestWebuiAuthenticationFilter_pathsGoExtra(t *testing.T) {
	a := newWebuiTestAuth(t)
	h := a.WebuiFilter(okHandler)
	for _, p := range []string{
		"/webui/login.html", "/webui/x/login.html", "/webui/assets/a", "/webui/foo/assets/x.html",
		"/webui/a.css", "/webui/a.js", "/webui/a.png", "/webui/a.jpg", "/webui/a.gif", "/webui/a.ico",
		"/webui/a.woff", "/webui/a.woff2", "/webui/a.ttf",
	} {
		checkPassed(t, p, serve(h, webuiRequest(p, "", nil)))
	}
	for _, p := range []string{
		"/webui", "/webui/", "/webui/index.html", "/webui/login.htm", "/webui/a.JS", "/webui/a.jpeg",
		"/webui/a.svg", "/webui/assets", "/webui/a.json",
	} {
		checkRedirected(t, p, serve(h, webuiRequest(p, "", nil)))
	}
}

func TestWebuiAuthenticationFilter_tokensGoExtra(t *testing.T) {
	a := newWebuiTestAuth(t)
	h := a.WebuiFilter(okHandler)
	valid := createValidJwtToken(t, "testuser")
	cookie := &http.Cookie{Name: "jwtToken", Value: valid}
	ghost := createValidJwtToken(t, "ghost")

	checkRedirected(t, "lower-case bearer", serve(h, webuiRequest("/webui/index.html", "bearer "+valid, nil)))
	checkRedirected(t, "unknown user", serve(h, webuiRequest("/webui/index.html", "Bearer "+ghost, nil)))
	checkRedirected(t, "no subject", serve(h, webuiRequest("/webui/index.html", "Bearer "+mint(t, mustKey(t, defaultSecret), map[string]any{"x": 1}), nil)))
	// A Bearer header is used even if it is invalid: the cookie is not tried.
	checkRedirected(t, "invalid header, valid cookie", serve(h, webuiRequest("/webui/index.html", "Bearer junk", cookie)))
	// Another scheme is ignored and the cookie used.
	checkPassed(t, "Basic header, valid cookie", serve(h, webuiRequest("/webui/index.html", "Basic YWJj", cookie)))
	checkRedirected(t, "other cookie", serve(h, webuiRequest("/webui/index.html", "", &http.Cookie{Name: "token", Value: valid})))
	checkPassed(t, "valid header on /webui", serve(h, webuiRequest("/webui", "Bearer "+valid, nil)))
}
