package auth

// Java member                                  | Go member                        | Notes
// ---------------------------------------------|----------------------------------|-----------------------------------------
// Keys.hmacShaKeyFor(secret.getBytes())        | newJwtKey                        | jjwt picks HS512/HS384/HS256 from the key length; the default secret (55 bytes) gives HS384.
// Jwts.builder()...signWith(key).compact()     | jwtKey.sign                      | Header {"alg":...} only (no typ), claims in Java's order.
// Jwts.parser().verifyWith(key)...parse        | jwtKey.parse                     | Any HS algorithm the key is long enough for; no clock skew; exp and nbf checked when present.
// JwtAuthenticator(jwtSecret, userStore)       | NewJwtAuthenticator              | Takes the key built once by New, a clock and a logger.
// JwtAuthenticator.authenticate                | JwtAuthenticator.Authenticate    | Optional<User> becomes (User, bool). Roles come from the store, never the token.

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// Clock tells the current time; tests use testutil.FakeClock.
type Clock interface{ Now() time.Time }

type wallClock struct{}

func (wallClock) Now() time.Time { return time.Now() }

// jwtKey is the HMAC key Java derives from the JWT secret and the algorithm it signs with.
type jwtKey struct {
	secret []byte
	method *jwt.SigningMethodHMAC
}

// newJwtKey uses the secret's bytes as the key and picks the algorithm from their number:
// ≥ 64 HS512, ≥ 48 HS384, ≥ 32 HS256; shorter keys are refused with jjwt's message (its first
// sentence).
//
// Java: Keys.hmacShaKeyFor
func newJwtKey(secret string) (jwtKey, error) {
	b := []byte(secret)
	k := jwtKey{secret: b}
	switch n := len(b); {
	case n >= 64:
		k.method = jwt.SigningMethodHS512
	case n >= 48:
		k.method = jwt.SigningMethodHS384
	case n >= 32:
		k.method = jwt.SigningMethodHS256
	default:
		//lint:ignore ST1005 jjwt's message, verbatim
		return jwtKey{}, fmt.Errorf("The specified key byte array is %d bits which is not secure enough for any JWT HMAC-SHA algorithm.", n*8)
	}
	return k, nil
}

// tokenClaims are the claims Java writes, in its order. NotBefore is only read: jjwt rejects a
// token whose nbf is in the future.
type tokenClaims struct {
	Subject   string           `json:"sub,omitempty"`
	Roles     []string         `json:"roles,omitempty"`
	IssuedAt  *jwt.NumericDate `json:"iat,omitempty"`
	ExpiresAt *jwt.NumericDate `json:"exp,omitempty"`
	NotBefore *jwt.NumericDate `json:"nbf,omitempty"`
}

func (c tokenClaims) GetExpirationTime() (*jwt.NumericDate, error) { return c.ExpiresAt, nil }
func (c tokenClaims) GetIssuedAt() (*jwt.NumericDate, error)       { return c.IssuedAt, nil }
func (c tokenClaims) GetNotBefore() (*jwt.NumericDate, error)      { return c.NotBefore, nil }
func (c tokenClaims) GetIssuer() (string, error)                   { return "", nil }
func (c tokenClaims) GetSubject() (string, error)                  { return c.Subject, nil }
func (c tokenClaims) GetAudience() (jwt.ClaimStrings, error)       { return nil, nil }

// sign builds a compact JWS of claims: header {"alg":"HSnnn"}, the claims as JSON the way
// Jackson writes them (no HTML escaping), the HMAC signature; all base64url without padding.
// It does not go through jwt.Token.SignedString because encoding/json would add a "typ"
// header and escape <, > and & in the claims.
//
// Java: Jwts.builder()...signWith(key).compact()
func (k jwtKey) sign(claims any) (string, error) {
	header, err := marshalJSON(map[string]string{"alg": k.method.Alg()})
	if err != nil {
		return "", err
	}
	payload, err := marshalJSON(claims)
	if err != nil {
		return "", err
	}
	enc := base64.RawURLEncoding
	signing := enc.EncodeToString(header) + "." + enc.EncodeToString(payload)
	sig, err := k.method.Sign(signing, k.secret)
	if err != nil {
		return "", err
	}
	return signing + "." + enc.EncodeToString(sig), nil
}

// parse verifies token's signature and its exp and nbf claims against now, with no leeway.
// Like jjwt's verifyWith, it accepts any HMAC algorithm whose minimum key size the key meets:
// with the default secret, HS256 and HS384 but not HS512.
//
// Java: Jwts.parser().verifyWith(key).build().parseSignedClaims(token)
func (k jwtKey) parse(token string, now time.Time) (tokenClaims, error) {
	var claims tokenClaims
	p := jwt.NewParser(
		jwt.WithValidMethods([]string{"HS256", "HS384", "HS512"}),
		jwt.WithTimeFunc(func() time.Time { return now }),
	)
	_, err := p.ParseWithClaims(token, &claims, func(t *jwt.Token) (any, error) {
		m, ok := t.Method.(*jwt.SigningMethodHMAC)
		if !ok {
			return nil, fmt.Errorf("unexpected signing method %s", t.Method.Alg())
		}
		if bits := m.Hash.Size() * 8; bits > len(k.secret)*8 {
			return nil, fmt.Errorf("the signing key's size is %d bits which is not secure enough for the %s algorithm", len(k.secret)*8, m.Alg())
		}
		return k.secret, nil
	})
	if err != nil {
		return tokenClaims{}, err
	}
	return claims, nil
}

// marshalJSON encodes v the way Jackson does: no HTML escaping, no trailing newline. It is the
// same as api.marshalJSON, which auth cannot import (api imports auth).
func marshalJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// JwtAuthenticator turns a Bearer token into the user it names.
type JwtAuthenticator struct {
	key    jwtKey
	store  *UserStore
	clock  Clock
	logger *slog.Logger
}

// NewJwtAuthenticator returns an authenticator verifying tokens with key and looking users up
// in store. A nil clock is the wall clock. logger is the root logger, without a logger name
// (nil: slog.Default() as it is now): the authenticator names its records.
func NewJwtAuthenticator(key jwtKey, store *UserStore, clock Clock, logger *slog.Logger) *JwtAuthenticator {
	if clock == nil {
		clock = wallClock{}
	}
	return &JwtAuthenticator{key: key, store: store, clock: clock, logger: logging.Named(logger, jwtAuthenticatorLogger)}
}

// Authenticate verifies token and returns the user its subject names, with the roles the
// store holds: the token's roles claim is ignored.
//
// Java: JwtAuthenticator.authenticate
func (a *JwtAuthenticator) Authenticate(token string) (User, bool) {
	if strings.TrimSpace(token) == "" {
		a.logger.Debug("JWT AUTHENTICATOR: Token is null or empty - authentication failed")
		return User{}, false
	}
	claims, err := a.key.parse(token, a.clock.Now())
	if err != nil {
		a.logger.Warn(fmt.Sprintf("Invalid JWT token: %v", err))
		return User{}, false
	}
	username := claims.Subject
	if username == "" {
		// jjwt returns null for an empty "sub" too.
		a.logger.Debug("JWT AUTHENTICATOR: No subject found in JWT claims")
		return User{}, false
	}
	user, ok := a.store.FindUser(username)
	if !ok {
		a.logger.Info(fmt.Sprintf("JWT AUTHENTICATOR: User %s not found in user store", username))
		return User{}, false
	}
	a.logger.Debug(fmt.Sprintf("JWT AUTHENTICATOR: User %s found with roles: %v", username, user.Roles))
	return user, true
}

// jwtAuthenticatorLogger is the Java logger of JwtAuthenticator.
const jwtAuthenticatorLogger = "io.cassandrareaper.auth.JwtAuthenticator"
