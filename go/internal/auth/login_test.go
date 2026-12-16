package auth

import (
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const formType = "application/x-www-form-urlencoded"

func loginRequest(form url.Values) *http.Request {
	r := httptest.NewRequest("POST", "/login", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", formType)
	return r
}

func decodeLogin(t *testing.T, rec *httptest.ResponseRecorder) loginResponse {
	t.Helper()
	if rec.Code != 200 || rec.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("login: %d %v %q", rec.Code, rec.Header(), rec.Body.String())
	}
	var lr loginResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &lr); err != nil {
		t.Fatal(err)
	}
	return lr
}

// tokenExpiry parses tok with the default secret and returns its exp.
func tokenExpiry(t *testing.T, tok string, now time.Time) time.Time {
	t.Helper()
	c, err := mustKey(t, defaultSecret).parse(tok, now)
	if err != nil {
		t.Fatal(err)
	}
	if c.ExpiresAt == nil {
		t.Fatal("no exp")
	}
	return c.ExpiresAt.Time
}

func login(user, pass, rememberMe string) url.Values {
	v := url.Values{"username": {user}, "password": {pass}}
	if rememberMe != "" {
		v.Set("rememberMe", rememberMe)
	}
	return v
}

func TestLoginResource_testLogin(t *testing.T) {
	a, _ := newTestAuth(t, testAccessControl(), testNow)
	lr := decodeLogin(t, serve(a.LoginHandler(), loginRequest(login("admin", "adminpw", "false"))))
	if lr.Token == "" || lr.Username != "admin" || len(lr.Roles) != 1 || lr.Roles[0] != "operator" {
		t.Fatalf("login = %+v", lr)
	}
}

func TestLoginResource_testLoginFailure(t *testing.T) {
	a, logs := newTestAuth(t, testAccessControl(), testNow)
	rec := serve(a.LoginHandler(), loginRequest(login("admin", "wrong_password", "false")))
	if rec.Code != 401 || rec.Header().Get("Content-Type") != "application/json" ||
		rec.Body.String() != `{"code":401,"message":"Invalid credentials"}` || rec.Header().Get("WWW-Authenticate") != "" {
		t.Fatalf("got %d %v %q", rec.Code, rec.Header(), rec.Body.String())
	}
	if !strings.Contains(logs.String(), "level=WARN") || !strings.Contains(logs.String(), "Authentication failed for user: admin") {
		t.Errorf("logs = %q", logs.String())
	}
}

func TestLoginResource_testJwtTokenWithConfiguredExpirationTime(t *testing.T) {
	ac := testAccessControl()
	ac.SessionTimeout = 5 * time.Minute
	a, _ := newTestAuth(t, ac, testNow)
	lr := decodeLogin(t, serve(a.LoginHandler(), loginRequest(login("admin", "adminpw", "false"))))
	if got, want := tokenExpiry(t, lr.Token, testNow), testNow.Add(5*time.Minute); !got.Equal(want) {
		t.Fatalf("exp = %v, want %v", got, want)
	}
}

func TestLoginResource_testJwtTokenWithRememberMeIgnoresConfiguration(t *testing.T) {
	ac := testAccessControl()
	ac.SessionTimeout = 5 * time.Minute
	a, _ := newTestAuth(t, ac, testNow)
	lr := decodeLogin(t, serve(a.LoginHandler(), loginRequest(login("admin", "adminpw", "true"))))
	if got, want := tokenExpiry(t, lr.Token, testNow), testNow.Add(30*24*time.Hour); !got.Equal(want) {
		t.Fatalf("exp = %v, want %v", got, want)
	}
}

func TestLogin_casesGoExtra(t *testing.T) {
	a, logs := newTestAuth(t, testAccessControl(), testNow.Add(500*time.Millisecond))
	missingUser := `{"code":400,"message":"Invalid credentials: missing username."}`
	missingPass := `{"code":400,"message":"Invalid credentials: missing password."}`
	invalid := `{"code":401,"message":"Invalid credentials"}`
	unsupported := `{"code":415,"message":"HTTP 415 Unsupported Media Type"}`

	var mp bytes.Buffer
	mw := multipart.NewWriter(&mp)
	_ = mw.WriteField("username", "admin")
	_ = mw.WriteField("password", "adminpw")
	_ = mw.Close()
	multi := httptest.NewRequest("POST", "/login", &mp)
	multi.Header.Set("Content-Type", mw.FormDataContentType())
	jsonReq := httptest.NewRequest("POST", "/login", strings.NewReader(`{"username":"admin","password":"adminpw"}`))
	jsonReq.Header.Set("Content-Type", "application/json")
	charset := loginRequest(login("admin", "adminpw", ""))
	charset.Header.Set("Content-Type", formType+"; charset=UTF-8")
	upper := loginRequest(login("admin", "adminpw", ""))
	upper.Header.Set("Content-Type", "Application/X-WWW-Form-URLEncoded")
	queryOnly := httptest.NewRequest("POST", "/login?username=admin&password=adminpw", strings.NewReader(""))
	queryOnly.Header.Set("Content-Type", formType)

	cases := []struct {
		name   string
		r      *http.Request
		status int
		body   string
	}{
		{"missing username", loginRequest(url.Values{"password": {"adminpw"}}), 400, missingUser},
		{"blank username", loginRequest(login("   ", "adminpw", "")), 400, missingUser},
		{"blank username and password", loginRequest(login("", "", "")), 400, missingUser},
		{"missing password", loginRequest(url.Values{"username": {"admin"}}), 400, missingPass},
		{"blank password", loginRequest(login("admin", " \t", "")), 400, missingPass},
		{"wrong password", loginRequest(login("admin", "nope", "")), 401, invalid},
		{"unknown user", loginRequest(login("ghost", "adminpw", "")), 401, invalid},
		{"JSON", jsonReq, 415, unsupported},
		{"multipart", multi, 415, unsupported},
		{"no body", httptest.NewRequest("POST", "/login", nil), 415, unsupported},
		{"query parameters are not form parameters", queryOnly, 400, missingUser},
		{"charset parameter", charset, 200, ""},
		{"media type case", upper, 200, ""},
	}
	for _, c := range cases {
		rec := serve(a.LoginHandler(), c.r)
		if rec.Code != c.status || (c.body != "" && (rec.Body.String() != c.body || rec.Header().Get("Content-Type") != "application/json")) {
			t.Errorf("%s: got %d %q, want %d %q", c.name, rec.Code, rec.Body.String(), c.status, c.body)
		}
	}
	if !strings.Contains(logs.String(), "Authentication failed for user: ghost") {
		t.Errorf("no Warn for ghost: %s", logs.String())
	}

	// rememberMe is Boolean.valueOf: "true" in any case.
	for v, want := range map[string]time.Duration{"TRUE": 30 * 24 * time.Hour, "True": 30 * 24 * time.Hour, "yes": 10 * time.Minute, "1": 10 * time.Minute, "": 10 * time.Minute} {
		lr := decodeLogin(t, serve(a.LoginHandler(), loginRequest(login("reader", "readerpw", v))))
		// iat and exp are whole seconds: the clock's 500 ms are truncated, as Date in jjwt.
		if got := tokenExpiry(t, lr.Token, testNow); !got.Equal(testNow.Add(want)) {
			t.Errorf("rememberMe=%q: exp = %v, want now + %v", v, got, want)
		}
		if lr.Username != "reader" || len(lr.Roles) != 1 || lr.Roles[0] != "user" {
			t.Errorf("rememberMe=%q: %+v", v, lr)
		}
	}
	if !strings.Contains(logs.String(), "User reader logged in successfully with token expiry: 2026-12-16T12:10:00.500Z") {
		t.Errorf("no success log line: %s", logs.String())
	}
}

func TestLogin_tokenClaimsGoExtra(t *testing.T) {
	a, _ := newTestAuth(t, testAccessControl(), testNow)
	lr := decodeLogin(t, serve(a.LoginHandler(), loginRequest(login("admin", "adminpw", ""))))
	parts := strings.Split(lr.Token, ".")
	if len(parts) != 3 {
		t.Fatalf("token %q", lr.Token)
	}
	h, _ := jwt.NewParser().DecodeSegment(parts[0])
	p, _ := jwt.NewParser().DecodeSegment(parts[1])
	if string(h) != `{"alg":"HS384"}` {
		t.Errorf("header = %s", h)
	}
	want := `{"sub":"admin","roles":["operator"],"iat":` + strconv.FormatInt(testNow.Unix(), 10) + `,"exp":` + strconv.FormatInt(testNow.Add(10*time.Minute).Unix(), 10) + `}`
	if string(p) != want {
		t.Errorf("payload = %s, want %s", p, want)
	}
}
