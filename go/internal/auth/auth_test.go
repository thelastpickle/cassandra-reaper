package auth

import (
	"bytes"
	"encoding/base64"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
)

// testAccessControl is the image's configuration with a read user: admin (operator) and
// reader (user), the default secret, PT10M.
func testAccessControl() config.AccessControl {
	return config.AccessControl{
		Enabled:        true,
		SessionTimeout: 10 * time.Minute,
		JWTSecret:      defaultSecret,
		Users: []config.User{
			{Username: "admin", Password: "adminpw", Roles: []string{"operator"}},
			{Username: "reader", Password: "readerpw", Roles: []string{"user"}},
		},
	}
}

func newTestAuth(t *testing.T, ac config.AccessControl, now time.Time) (*Auth, *bytes.Buffer) {
	t.Helper()
	var logs bytes.Buffer
	a, err := New(ac, testutil.NewFakeClock(now), slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	if err != nil {
		t.Fatal(err)
	}
	return a, &logs
}

// okHandler answers 200 "ok" and, when there is one, the authenticated user's name in X-User.
var okHandler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
	if u, ok := UserFrom(r.Context()); ok {
		w.Header().Set("X-User", u.Name)
	}
	_, _ = w.Write([]byte("ok"))
})

func serve(h http.Handler, r *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec
}

func checkUnauthorized(t *testing.T, name string, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != 401 ||
		rec.Header().Get("WWW-Authenticate") != `Bearer realm="realm"` ||
		rec.Header().Get("Content-Type") != "text/plain" ||
		rec.Body.String() != "Credentials are required to access this resource." {
		t.Errorf("%s: got %d %v %q, want the 401 challenge", name, rec.Code, rec.Header(), rec.Body.String())
	}
}

func checkForbidden(t *testing.T, name string, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != 403 ||
		rec.Header().Get("Content-Type") != "application/json" ||
		rec.Body.String() != `{"code":403,"message":"User not authorized."}` {
		t.Errorf("%s: got %d %v %q, want the 403", name, rec.Code, rec.Header(), rec.Body.String())
	}
}

func checkOK(t *testing.T, name string, rec *httptest.ResponseRecorder, user string) {
	t.Helper()
	if rec.Code != 200 || rec.Header().Get("X-User") != user {
		t.Errorf("%s: got %d (user %q) %q, want 200 as %s", name, rec.Code, rec.Header().Get("X-User"), rec.Body.String(), user)
	}
}

func bearer(r *http.Request, header string) *http.Request {
	r.Header.Set("Authorization", header)
	return r
}

// TestRolesAllowed_storeRolesGoExtra: roles come from the store, not the token (Review Focus 3).
func TestRolesAllowed_storeRolesGoExtra(t *testing.T) {
	a, _ := newTestAuth(t, testAccessControl(), testNow)
	k := mustKey(t, defaultSecret)
	claimsOperator := mint(t, k, tokenClaims{Subject: "reader", Roles: []string{"operator"}})
	ghost := mint(t, k, tokenClaims{Subject: "ghost", Roles: []string{"operator"}})
	write := a.RolesAllowed("operator")(okHandler)
	read := a.RolesAllowed("user", "operator")(okHandler)

	checkForbidden(t, "reader claiming operator, POST", serve(write, bearer(httptest.NewRequest("POST", "/thing", nil), "Bearer "+claimsOperator)))
	checkOK(t, "reader claiming operator, GET", serve(read, bearer(httptest.NewRequest("GET", "/thing/1", nil), "Bearer "+claimsOperator)), "reader")
	checkOK(t, "reader HEAD on a GET route", serve(read, bearer(httptest.NewRequest("HEAD", "/thing/1", nil), "Bearer "+claimsOperator)), "reader")
	checkUnauthorized(t, "user not in the store", serve(read, bearer(httptest.NewRequest("GET", "/thing/1", nil), "Bearer "+ghost)))

	admin := mint(t, k, tokenClaims{Subject: "admin", Roles: []string{"user"}})
	checkOK(t, "admin claiming user, POST", serve(write, bearer(httptest.NewRequest("POST", "/thing", nil), "Bearer "+admin)), "admin")
}

// TestRolesAllowed_credentialsGoExtra: Dropwizard's OAuthCredentialAuthFilter (Review Focus 4).
func TestRolesAllowed_credentialsGoExtra(t *testing.T) {
	a, _ := newTestAuth(t, testAccessControl(), testNow)
	tok := mint(t, mustKey(t, defaultSecret), tokenClaims{Subject: "admin"})
	h := a.RolesAllowed("operator")(okHandler)
	basic := "Basic " + base64.StdEncoding.EncodeToString([]byte("admin:adminpw"))

	checkOK(t, "Bearer", serve(h, bearer(httptest.NewRequest("GET", "/thing", nil), "Bearer "+tok)), "admin")
	checkOK(t, "lower-case bearer", serve(h, bearer(httptest.NewRequest("GET", "/thing", nil), "bearer "+tok)), "admin")
	checkOK(t, "BEARER", serve(h, bearer(httptest.NewRequest("GET", "/thing", nil), "BEARER "+tok)), "admin")
	checkUnauthorized(t, "two spaces", serve(h, bearer(httptest.NewRequest("GET", "/thing", nil), "Bearer  "+tok)))
	checkUnauthorized(t, "Basic of a valid user", serve(h, bearer(httptest.NewRequest("GET", "/thing", nil), basic)))
	checkOK(t, "access_token", serve(h, httptest.NewRequest("GET", "/thing?access_token="+tok, nil)), "admin")
	checkOK(t, "Basic plus access_token", serve(h, bearer(httptest.NewRequest("GET", "/thing?access_token="+tok, nil), basic)), "admin")
	checkUnauthorized(t, "bad Bearer, good access_token", serve(h, bearer(httptest.NewRequest("GET", "/thing?access_token="+tok, nil), "Bearer garbage")))
	checkUnauthorized(t, "no credentials", serve(h, httptest.NewRequest("GET", "/thing", nil)))
	checkUnauthorized(t, "empty access_token", serve(h, httptest.NewRequest("GET", "/thing?access_token=", nil)))
	checkUnauthorized(t, "Bearer alone", serve(h, bearer(httptest.NewRequest("GET", "/thing", nil), "Bearer")))
	checkUnauthorized(t, "Bearer and a space", serve(h, bearer(httptest.NewRequest("GET", "/thing", nil), "Bearer ")))
	checkUnauthorized(t, "leading space", serve(h, bearer(httptest.NewRequest("GET", "/thing", nil), " Bearer "+tok)))
	checkUnauthorized(t, "garbage", serve(h, bearer(httptest.NewRequest("GET", "/thing", nil), "Bearer garbage")))
}

func TestRolesAllowed_rolesGoExtra(t *testing.T) {
	a, _ := newTestAuth(t, testAccessControl(), testNow)
	k := mustKey(t, defaultSecret)
	reader := "Bearer " + mint(t, k, tokenClaims{Subject: "reader"})
	for _, m := range []string{"POST", "PUT", "DELETE", "PATCH"} {
		checkForbidden(t, "reader "+m, serve(a.RolesAllowed("user", "operator")(okHandler), bearer(httptest.NewRequest(m, "/thing", nil), reader)))
	}
	checkOK(t, "reader GET operator route", serve(a.RolesAllowed("operator")(okHandler), bearer(httptest.NewRequest("GET", "/thing", nil), reader)), "reader")
	checkOK(t, "reader OPTIONS", serve(a.RolesAllowed("operator")(okHandler), bearer(httptest.NewRequest("OPTIONS", "/thing", nil), reader)), "reader")
}

// TestAuthDisabledGoExtra (auth half): Review Focus 5.
func TestAuthDisabledGoExtra(t *testing.T) {
	var logs bytes.Buffer
	ac := testAccessControl()
	ac.Enabled = false
	a, err := New(ac, nil, slog.New(slog.NewTextHandler(&logs, nil)))
	if a != nil || err != nil {
		t.Fatalf("New = %v, %v; want nil, nil", a, err)
	}
	if !strings.Contains(logs.String(), "level=WARN") ||
		!strings.Contains(logs.String(), "ACCESS CONTROL: No accessControl configuration found - authentication disabled!") {
		t.Errorf("logs = %q", logs.String())
	}
	checkOK(t, "RolesAllowed", serve(a.RolesAllowed("operator")(okHandler), httptest.NewRequest("POST", "/thing", nil)), "")
	checkOK(t, "WebuiFilter", serve(a.WebuiFilter(okHandler), httptest.NewRequest("GET", "/webui/index.html", nil)), "")
}

func TestNew_validationGoExtra(t *testing.T) {
	cases := []struct {
		name string
		edit func(*config.AccessControl)
		want string
	}{
		{"no users", func(ac *config.AccessControl) { ac.Users = nil },
			"ACCESS CONTROL: Authentication is enabled but no users are configured. Please configure at least one user in the 'accessControl.users' section or disable authentication by setting 'accessControl.enabled: false'."},
		{"blank username", func(ac *config.AccessControl) { ac.Users[1].Username = "  " },
			"ACCESS CONTROL: User configuration missing username. All users must have a non-empty username."},
		{"blank password", func(ac *config.AccessControl) { ac.Users[0].Password = " " },
			"ACCESS CONTROL: User 'admin' is missing password. All users must have a non-empty password for security reasons."},
		{"no roles", func(ac *config.AccessControl) { ac.Users[1].Roles = nil },
			"ACCESS CONTROL: User 'reader' has no roles assigned. All users must have at least one role ('user' or 'operator')."},
		{"short secret", func(ac *config.AccessControl) { ac.JWTSecret = strings.Repeat("s", 31) },
			"The specified key byte array is 248 bits which is not secure enough for any JWT HMAC-SHA algorithm."},
		{"empty secret", func(ac *config.AccessControl) { ac.JWTSecret = "" },
			"The specified key byte array is 0 bits which is not secure enough for any JWT HMAC-SHA algorithm."},
		// Java validates user by user: the first bad user stops startup.
		{"order", func(ac *config.AccessControl) { ac.Users[0].Roles = nil; ac.Users[1].Username = "" },
			"ACCESS CONTROL: User 'admin' has no roles assigned. All users must have at least one role ('user' or 'operator')."},
	}
	for _, c := range cases {
		ac := testAccessControl()
		c.edit(&ac)
		a, err := New(ac, nil, slog.New(slog.DiscardHandler))
		if a != nil || err == nil || err.Error() != c.want {
			t.Errorf("%s: New = %v, %v; want %q", c.name, a, err, c.want)
		}
	}
}

func TestNew_logsGoExtra(t *testing.T) {
	ac := testAccessControl()
	ac.SessionTimeout = 0 // Java's null: 10 minutes
	a, logs := newTestAuth(t, ac, testNow)
	if a.sessionTimeout != 10*time.Minute {
		t.Errorf("sessionTimeout = %v, want 10m", a.sessionTimeout)
	}
	for _, want := range []string{
		"ACCESS CONTROL: Setting up authentication - accessControl config found",
		"ACCESS CONTROL: Adding 2 users from configuration",
		"ACCESS CONTROL: Added user admin with roles [operator]",
		"ACCESS CONTROL: Added user reader with roles [user]",
		"ACCESS CONTROL: Using JWT secret: [REDACTED - length: 55]",
		"JWT token expiration time set to: PT10M",
	} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs lack %q:\n%s", want, logs.String())
		}
	}
	if strings.Contains(logs.String(), defaultSecret) {
		t.Error("the secret was logged")
	}
}

func TestJavaDurationGoExtra(t *testing.T) {
	for d, want := range map[time.Duration]string{
		0:                          "PT0S",
		10 * time.Minute:           "PT10M",
		5 * time.Minute:            "PT5M",
		90 * time.Minute:           "PT1H30M",
		26*time.Hour + time.Second: "PT26H1S",
		1500 * time.Millisecond:    "PT1.5S",
	} {
		if got := javaDuration(d); got != want {
			t.Errorf("javaDuration(%v) = %q, want %q", d, got, want)
		}
	}
}

// RolesAllowed writes the user it authenticates into the request's user note, whether a role
// then allows the request or not, as Jetty's classic request log prints it (%u: the logged-in
// and forbidden requests of internal/api/testdata/requestlog/classic-utc.log); nothing without
// valid credentials or on an open route.
func TestNoteUser(t *testing.T) {
	a, _ := newTestAuth(t, testAccessControl(), testNow)
	k := mustKey(t, defaultSecret)
	reader := "Bearer " + mint(t, k, tokenClaims{Subject: "reader"})
	write := a.RolesAllowed("operator")(okHandler)
	for _, c := range []struct {
		name string
		h    http.Handler
		r    *http.Request
		want string
	}{
		{"allowed", write, bearer(httptest.NewRequest("GET", "/thing", nil), reader), "reader"},
		{"forbidden", write, bearer(httptest.NewRequest("POST", "/thing", nil), reader), "reader"},
		{"no credentials", write, httptest.NewRequest("GET", "/thing", nil), ""},
		{"bad token", write, bearer(httptest.NewRequest("GET", "/thing", nil), "Bearer garbage"), ""},
		{"open route", okHandler, bearer(httptest.NewRequest("GET", "/thing", nil), reader), ""},
	} {
		ctx, user := NoteUser(c.r.Context())
		serve(c.h, c.r.WithContext(ctx))
		if got := user(); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
	// Without a note, RolesAllowed works as before.
	checkOK(t, "no note", serve(write, bearer(httptest.NewRequest("GET", "/thing", nil), reader)), "reader")
}
