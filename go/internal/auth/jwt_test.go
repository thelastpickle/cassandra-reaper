package auth

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
)

// defaultSecret is the image's default JWT secret (55 bytes, so HS384), as in the Java tests.
const defaultSecret = "MySecretKeyForJWTWhichMustBeLongEnoughForHS256Algorithm"

func mustKey(t *testing.T, secret string) jwtKey {
	t.Helper()
	k, err := newJwtKey(secret)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// mint is Jwts.builder() with the given claims, signed with k.
func mint(t *testing.T, k jwtKey, claims any) string {
	t.Helper()
	tok, err := k.sign(claims)
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

// javaTokens is testdata/java/tokens.json: POST /login responses from the Java server.
type javaTokens struct {
	Secret string `json:"secret"`
	Tokens []struct {
		RememberMe bool   `json:"remember_me"`
		Iat        int64  `json:"iat"`
		Exp        int64  `json:"exp"`
		Response   string `json:"response"`
		Token      string `json:"token"`
	} `json:"tokens"`
}

func loadJavaTokens(t *testing.T) javaTokens {
	t.Helper()
	b, err := os.ReadFile("testdata/java/tokens.json")
	if err != nil {
		t.Fatal(err)
	}
	var jt javaTokens
	if err := json.Unmarshal(b, &jt); err != nil {
		t.Fatal(err)
	}
	if len(jt.Tokens) != 2 {
		t.Fatalf("tokens.json has %d tokens, want 2", len(jt.Tokens))
	}
	return jt
}

// newTestAuthenticator is JwtAuthenticatorTest.setUp, with a real store standing in for the
// mocked one (the mock only returned users).
func newTestAuthenticator(t *testing.T, store *UserStore, now time.Time) *JwtAuthenticator {
	t.Helper()
	return NewJwtAuthenticator(mustKey(t, defaultSecret), store, testutil.NewFakeClock(now), nil)
}

var testNow = time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

func TestJwtAuthenticator_testAuthenticateValidToken(t *testing.T) {
	store := NewUserStore()
	store.AddUser("test-user", "pw", []string{"user"})
	a := newTestAuthenticator(t, store, testNow)
	tok := mint(t, mustKey(t, defaultSecret), tokenClaims{Subject: "test-user", Roles: []string{"user"}})

	u, ok := a.Authenticate(tok)
	if !ok || u.Name != "test-user" || !u.HasRole("user") {
		t.Fatalf("Authenticate = %+v, %v", u, ok)
	}
}

func TestJwtAuthenticator_testAuthenticateTokenWithMultipleRoles(t *testing.T) {
	store := NewUserStore()
	store.AddUser("admin-user", "pw", []string{"user", "operator"})
	a := newTestAuthenticator(t, store, testNow)
	tok := mint(t, mustKey(t, defaultSecret), tokenClaims{Subject: "admin-user", Roles: []string{"user", "operator"}})

	u, ok := a.Authenticate(tok)
	if !ok || u.Name != "admin-user" || !u.HasRole("user") || !u.HasRole("operator") {
		t.Fatalf("Authenticate = %+v, %v", u, ok)
	}
}

func TestJwtAuthenticator_testAuthenticateTokenWithoutRoles(t *testing.T) {
	store := NewUserStore()
	store.AddUser("test-user", "pw", nil)
	a := newTestAuthenticator(t, store, testNow)
	tok := mint(t, mustKey(t, defaultSecret), tokenClaims{Subject: "test-user"})

	u, ok := a.Authenticate(tok)
	if !ok || u.Name != "test-user" || len(u.Roles) != 0 {
		t.Fatalf("Authenticate = %+v, %v", u, ok)
	}
}

func TestJwtAuthenticator_testAuthenticateInvalidToken(t *testing.T) {
	a := newTestAuthenticator(t, NewUserStore(), testNow)
	if u, ok := a.Authenticate("invalid.jwt.token"); ok {
		t.Fatalf("Authenticate = %+v, true", u)
	}
}

func TestJwtAuthenticator_testAuthenticateTokenWithoutSubject(t *testing.T) {
	a := newTestAuthenticator(t, NewUserStore(), testNow)
	tok := mint(t, mustKey(t, defaultSecret), map[string]any{"someOtherClaim": "value"})
	if u, ok := a.Authenticate(tok); ok {
		t.Fatalf("Authenticate = %+v, true", u)
	}
}

func TestJwtAuthenticator_testAuthenticateWrongSignature(t *testing.T) {
	store := NewUserStore()
	store.AddUser("test-user", "pw", []string{"user"})
	a := newTestAuthenticator(t, store, testNow)
	wrong := mustKey(t, "WrongSecretKeyForJWTWhichMustBeLongEnoughForHS256Algorithm")
	tok := mint(t, wrong, tokenClaims{Subject: "test-user"})
	if u, ok := a.Authenticate(tok); ok {
		t.Fatalf("Authenticate = %+v, true", u)
	}
}

func TestJwtAuthentication_testValidJwtAuthentication(t *testing.T) {
	store := NewUserStore()
	store.AddUser("test-user", "pw", []string{"user"})
	a := newTestAuthenticator(t, store, testNow)
	tok := mint(t, mustKey(t, defaultSecret), tokenClaims{Subject: "test-user", Roles: []string{"user"}})

	u, ok := a.Authenticate(tok)
	if !ok || u.Name != "test-user" || !u.HasRole("user") {
		t.Fatalf("Authenticate = %+v, %v", u, ok)
	}
}

func TestJwtAuthentication_testInvalidJwtAuthentication(t *testing.T) {
	a := newTestAuthenticator(t, NewUserStore(), testNow)
	if u, ok := a.Authenticate("invalid.jwt.token"); ok {
		t.Fatalf("Authenticate = %+v, true", u)
	}
}

func TestJwtAuthenticator_edgeCasesGoExtra(t *testing.T) {
	store := NewUserStore()
	store.AddUser("admin", "pw", []string{"operator"})
	a := newTestAuthenticator(t, store, testNow)
	k := mustKey(t, defaultSecret)
	at := func(d time.Duration) *jwt.NumericDate { return jwt.NewNumericDate(testNow.Add(d)) }

	valid := mint(t, k, tokenClaims{Subject: "admin", IssuedAt: at(-time.Minute), ExpiresAt: at(time.Minute)})
	cases := []struct {
		name  string
		token string
		want  bool
	}{
		{"valid", valid, true},
		{"no exp is valid", mint(t, k, tokenClaims{Subject: "admin"}), true},
		{"blank", "   ", false},
		{"empty", "", false},
		{"expired", mint(t, k, tokenClaims{Subject: "admin", ExpiresAt: at(-time.Second)}), false},
		{"not yet valid", mint(t, k, map[string]any{"sub": "admin", "nbf": testNow.Add(time.Hour).Unix()}), false},
		{"unknown user", mint(t, k, tokenClaims{Subject: "ghost"}), false},
		{"empty subject", mint(t, k, map[string]any{"sub": ""}), false},
		{"embedded whitespace", valid[:10] + " " + valid[10:], false},
		{"trailing whitespace", valid + " ", false},
	}
	for _, c := range cases {
		if _, ok := a.Authenticate(c.token); ok != c.want {
			t.Errorf("%s: Authenticate ok = %v, want %v", c.name, ok, c.want)
		}
	}
}

func b64(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }

// TestJwtKeyGoExtra checks jjwt's Keys.hmacShaKeyFor and verifyWith rules (Review Focus 2).
func TestJwtKeyGoExtra(t *testing.T) {
	for _, c := range []struct {
		n   int
		alg string
	}{{32, "HS256"}, {47, "HS256"}, {48, "HS384"}, {55, "HS384"}, {63, "HS384"}, {64, "HS512"}, {100, "HS512"}} {
		k := mustKey(t, strings.Repeat("k", c.n))
		if k.method.Alg() != c.alg {
			t.Errorf("%d-byte secret: alg %s, want %s", c.n, k.method.Alg(), c.alg)
		}
	}
	for _, n := range []int{0, 1, 31} {
		_, err := newJwtKey(strings.Repeat("k", n))
		want := "The specified key byte array is " + strconv.Itoa(n*8) + " bits which is not secure enough for any JWT HMAC-SHA algorithm."
		if err == nil || err.Error() != want {
			t.Errorf("%d-byte secret: err = %v, want %q", n, err, want)
		}
	}
	// Bytes, not runes: "é" is two bytes in UTF-8, as String.getBytes() on a UTF-8 JVM.
	if _, err := newJwtKey(strings.Repeat("é", 16)); err != nil {
		t.Errorf("16 × é (32 bytes): %v", err)
	}

	store := NewUserStore()
	store.AddUser("admin", "pw", []string{"operator"})
	a := newTestAuthenticator(t, store, testNow)
	secret := []byte(defaultSecret)
	payload := `{"sub":"admin"}`
	hs256 := jwtKey{secret: secret, method: jwt.SigningMethodHS256}
	hs512 := jwtKey{secret: secret, method: jwt.SigningMethodHS512}
	cases := []struct {
		name  string
		token string
		want  bool
	}{
		{"HS256 with the default secret", mint(t, hs256, json.RawMessage(payload)), true},
		{"HS384 with the default secret", mint(t, mustKey(t, defaultSecret), json.RawMessage(payload)), true},
		{"HS512 with a 440-bit key", mint(t, hs512, json.RawMessage(payload)), false},
		{"alg none", b64(`{"alg":"none"}`) + "." + b64(payload) + ".", false},
		{"RS256 header", b64(`{"alg":"RS256"}`) + "." + b64(payload) + "." + b64("sig"), false},
	}
	for _, c := range cases {
		if _, ok := a.Authenticate(c.token); ok != c.want {
			t.Errorf("%s: Authenticate ok = %v, want %v", c.name, ok, c.want)
		}
	}
}

// TestJavaTokenCompatGoExtra (Review Focus 1): Go's login with the clock at the Java token's
// iat answers byte for byte what Java answered, and Go accepts Java's tokens until they expire.
// The reverse direction of the acceptance criterion (Java accepts Go's tokens) rests on the
// byte-identical output: Go mints exactly the strings Java minted and verified.
func TestJavaTokenCompatGoExtra(t *testing.T) {
	jt := loadJavaTokens(t)
	store := NewUserStore()
	store.AddUser("admin", "adminpw", []string{"operator"})
	for _, tok := range jt.Tokens {
		// Login half: Java's login was within the second of iat; any instant in it gives the same token.
		ac := config.AccessControl{
			Enabled: true, SessionTimeout: 10 * time.Minute, JWTSecret: jt.Secret,
			Users: []config.User{{Username: "admin", Password: "adminpw", Roles: []string{"operator"}}},
		}
		auth, _ := newTestAuth(t, ac, time.Unix(tok.Iat, 123_000_000))
		rec := serve(auth.LoginHandler(), loginRequest(login("admin", "adminpw", strconv.FormatBool(tok.RememberMe))))
		if rec.Code != 200 || rec.Body.String() != tok.Response {
			t.Errorf("rememberMe=%v: Go login answered %d\n%s\nJava answered\n%s", tok.RememberMe, rec.Code, rec.Body.String(), tok.Response)
		}

		// Authenticator half.
		key := mustKey(t, jt.Secret)
		if key.method.Alg() != "HS384" {
			t.Fatalf("alg = %s, want HS384", key.method.Alg())
		}
		ok := func(at int64) bool {
			a := NewJwtAuthenticator(key, store, testutil.NewFakeClock(time.Unix(at, 0)), nil)
			_, ok := a.Authenticate(tok.Token)
			return ok
		}
		if !ok(tok.Iat + 1) {
			t.Errorf("rememberMe=%v: Java token rejected at iat+1s", tok.RememberMe)
		}
		if ok(tok.Exp + 1) {
			t.Errorf("rememberMe=%v: Java token accepted at exp+1s", tok.RememberMe)
		}
	}
}
