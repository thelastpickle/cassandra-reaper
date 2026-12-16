package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/auth"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
)

const challengeBody = "Credentials are required to access this resource."

// newAuthServer is the server with access control on: admin (operator), reader (user), the
// default secret, and a protected stub resource: GET /thing/{id} for user and operator,
// POST /thing for operator.
func newAuthServer(t *testing.T) *Server {
	t.Helper()
	a, err := auth.New(config.AccessControl{
		Enabled:        true,
		SessionTimeout: 10 * time.Minute,
		JWTSecret:      "MySecretKeyForJWTWhichMustBeLongEnoughForHS256Algorithm",
		Users: []config.User{
			{Username: "admin", Password: "adminpw", Roles: []string{"operator"}},
			{Username: "reader", Password: "readerpw", Roles: []string{"user"}},
		},
	}, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(Options{Config: testConfig(), Storage: newTestStorage(t), Auth: a})
	if err != nil {
		t.Fatal(err)
	}
	if s.Auth() != a {
		t.Fatal("Server.Auth() is not the Auth passed in")
	}
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, _ := auth.UserFrom(r.Context())
		writeText(w, http.StatusOK, "text/plain", u.Name+" "+r.PathValue("id"))
	})
	s.HandleApp("GET /thing/{id}", s.Auth().RolesAllowed("user", "operator")(ok))
	s.HandleApp("POST /thing", s.Auth().RolesAllowed("operator")(ok))
	return s
}

func loginToken(t *testing.T, s *Server, user, pass string) string {
	t.Helper()
	r := httptest.NewRequest("POST", "/login", strings.NewReader(url.Values{"username": {user}, "password": {pass}}.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	got := serve(s.AppHandler(), r)
	if got.StatusCode != 200 {
		t.Fatalf("login %s: %d %s", user, got.StatusCode, got.Body)
	}
	var lr struct{ Token string }
	if err := json.Unmarshal(got.Body, &lr); err != nil {
		t.Fatal(err)
	}
	return lr.Token
}

func withBearer(r *http.Request, tok string) *http.Request {
	r.Header.Set("Authorization", "Bearer "+tok)
	return r
}

func TestAuth_throughAppHandlerGoExtra(t *testing.T) {
	s := newAuthServer(t)
	h := s.AppHandler()
	admin := loginToken(t, s, "admin", "adminpw")
	reader := loginToken(t, s, "reader", "readerpw")

	if got := serve(h, withBearer(httptest.NewRequest("GET", "/thing/42", nil), admin)); got.StatusCode != 200 || string(got.Body) != "admin 42" {
		t.Errorf("admin GET: %d %q", got.StatusCode, got.Body)
	}
	if got := serve(h, withBearer(httptest.NewRequest("GET", "/thing/42", nil), reader)); got.StatusCode != 200 || string(got.Body) != "reader 42" {
		t.Errorf("reader GET: %d %q", got.StatusCode, got.Body)
	}
	if got := serve(h, withBearer(httptest.NewRequest("POST", "/thing", nil), admin)); got.StatusCode != 200 {
		t.Errorf("admin POST: %d %q", got.StatusCode, got.Body)
	}

	got := serve(h, httptest.NewRequest("GET", "/thing/42", nil))
	if got.StatusCode != 401 || got.Header.Get("WWW-Authenticate") != `Bearer realm="realm"` ||
		got.Header.Get("Content-Type") != "text/plain" || string(got.Body) != challengeBody {
		t.Errorf("no credentials: %d %v %q", got.StatusCode, got.Header, got.Body)
	}
	got = serve(h, withBearer(httptest.NewRequest("POST", "/thing", nil), reader))
	if got.StatusCode != 403 || string(got.Body) != `{"code":403,"message":"User not authorized."}` {
		t.Errorf("reader POST: %d %q", got.StatusCode, got.Body)
	}

	// The router answers before auth: OPTIONS, preflights, unknown paths, wrong methods.
	if got := serve(h, httptest.NewRequest("OPTIONS", "/thing", nil)); got.StatusCode != 200 {
		t.Errorf("OPTIONS: %d %q", got.StatusCode, got.Body)
	}
	got = serve(h, corsRequest("OPTIONS", "/thing", map[string]string{
		"Origin": exampleOrigin, "Access-Control-Request-Method": "POST", "Access-Control-Request-Headers": "Authorization",
	}))
	if got.StatusCode != 200 || got.Header.Get("Access-Control-Allow-Origin") != exampleOrigin {
		t.Errorf("preflight: %d %v", got.StatusCode, got.Header)
	}
	if got := serve(h, httptest.NewRequest("GET", "/nonexistent", nil)); got.StatusCode != 404 || string(got.Body) != `{"code":404,"message":"HTTP 404 Not Found"}` {
		t.Errorf("unknown path: %d %q", got.StatusCode, got.Body)
	}
	if got := serve(h, httptest.NewRequest("PATCH", "/thing", nil)); got.StatusCode != 405 {
		t.Errorf("PATCH: %d %q", got.StatusCode, got.Body)
	}
	// /ping and /login ignore Authorization.
	if got := serve(h, withBearer(httptest.NewRequest("GET", "/ping", nil), "garbage")); got.StatusCode != 204 {
		t.Errorf("ping with garbage Bearer: %d %q", got.StatusCode, got.Body)
	}
	if got := serve(h, httptest.NewRequest("GET", "/login", nil)); got.StatusCode != 405 || string(got.Body) != `{"code":405,"message":"HTTP 405 Method Not Allowed"}` {
		t.Errorf("GET /login: %d %q", got.StatusCode, got.Body)
	}
	for _, p := range []string{"/jwt", "/logout"} {
		if got := serve(h, httptest.NewRequest("GET", p, nil)); got.StatusCode != 404 {
			t.Errorf("GET %s: %d", p, got.StatusCode)
		}
	}
}

// TestAuthDisabledGoExtra (api half): without Auth there is no /login and routes are open.
func TestAuthDisabledGoExtra(t *testing.T) {
	s := newTestServer(t, testConfig())
	if s.Auth() != nil {
		t.Fatal("Auth() is not nil")
	}
	s.HandleApp("POST /thing", s.Auth().RolesAllowed("operator")(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})))
	r := httptest.NewRequest("POST", "/login", strings.NewReader("username=admin&password=admin"))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if got := serve(s.AppHandler(), r); got.StatusCode != 404 || string(got.Body) != `{"code":404,"message":"HTTP 404 Not Found"}` {
		t.Errorf("POST /login: %d %q", got.StatusCode, got.Body)
	}
	if got := serve(s.AppHandler(), httptest.NewRequest("POST", "/thing", nil)); got.StatusCode != 204 {
		t.Errorf("open route: %d %q", got.StatusCode, got.Body)
	}
}
