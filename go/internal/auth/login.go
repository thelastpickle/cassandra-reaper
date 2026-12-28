package auth

// Java member                            | Go member         | Notes
// ---------------------------------------|-------------------|-------------------------------------------
// AuthLoginResource(constructor)         | New               | The key and the session timeout are built once by New.
// AuthLoginResource.login                | Auth.LoginHandler | POST /login; the router checks the method (GET → 405).
// @Consumes(APPLICATION_FORM_URLENCODED) | Auth.LoginHandler | Other media types → 415 {"code":415,"message":"HTTP 415 Unsupported Media Type"}.
// LoginResponse                          | loginResponse     | Fields in Java's order: token, username, roles.

import (
	"fmt"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const rememberMeDuration = 30 * 24 * time.Hour

// loginResponse is AuthLoginResource.LoginResponse.
type loginResponse struct {
	Token    string   `json:"token"`
	Username string   `json:"username"`
	Roles    []string `json:"roles"`
}

// LoginHandler serves POST /login: form fields username, password and rememberMe; it answers a
// JWT for the user.
//
// Java: AuthLoginResource.login
func (a *Auth) LoginHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || mt != "application/x-www-form-urlencoded" {
			writeErrorJSON(w, http.StatusUnsupportedMediaType, "HTTP 415 Unsupported Media Type")
			return
		}
		if err := r.ParseForm(); err != nil {
			// Jersey rejects a body it cannot decode with a bare 400.
			writeErrorJSON(w, http.StatusBadRequest, "HTTP 400 Bad Request")
			return
		}
		// @FormParam reads the body only; r.Form would mix in the query string.
		username := r.PostForm.Get("username")
		password := r.PostForm.Get("password")
		rememberMe := strings.EqualFold(r.PostForm.Get("rememberMe"), "true") // Boolean.valueOf

		if strings.TrimSpace(username) == "" {
			writeErrorJSON(w, http.StatusBadRequest, "Invalid credentials: missing username.")
			return
		}
		if strings.TrimSpace(password) == "" {
			writeErrorJSON(w, http.StatusBadRequest, "Invalid credentials: missing password.")
			return
		}

		if !a.store.Authenticate(username, password) {
			a.login.Warn("Authentication failed for user: " + username)
			writeErrorJSON(w, http.StatusUnauthorized, "Invalid credentials")
			return
		}

		user, ok := a.store.FindUser(username)
		if !ok {
			// Unreachable (same store as Authenticate), kept as in Java.
			writeErrorJSON(w, http.StatusUnauthorized, "User not found")
			return
		}

		// Generate JWT token using configured expiration time
		now := a.clock.Now()
		var expiry time.Time
		if rememberMe {
			// For "remember me", use 30 days as a reasonable default
			expiry = now.Add(rememberMeDuration)
		} else {
			expiry = now.Add(a.sessionTimeout)
		}

		// jwt.TimePrecision is one second: iat and exp truncate like java.util.Date in jjwt.
		token, err := a.key.sign(tokenClaims{
			Subject:   username,
			Roles:     user.Roles,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(expiry),
		})
		if err != nil {
			a.login.Error("Error signing the JWT", "error", err)
			writeErrorJSON(w, http.StatusInternalServerError, "HTTP 500 Internal Server Error")
			return
		}

		a.login.Info(fmt.Sprintf("User %s logged in successfully with token expiry: %s", username, javaInstant(expiry)))
		body, err := marshalJSON(loginResponse{Token: token, Username: user.Name, Roles: user.Roles})
		if err != nil { // cannot happen: strings only
			writeErrorJSON(w, http.StatusInternalServerError, "HTTP 500 Internal Server Error")
			return
		}
		writeBody(w, http.StatusOK, "application/json", body)
	})
}

// javaInstant formats t as java.time.Instant.toString: UTC, fraction in groups of three digits
// only when non-zero.
func javaInstant(t time.Time) string {
	t = t.UTC()
	s := t.Format("2006-01-02T15:04:05")
	switch ns := t.Nanosecond(); {
	case ns == 0:
	case ns%1_000_000 == 0:
		s += fmt.Sprintf(".%03d", ns/1_000_000)
	case ns%1_000 == 0:
		s += fmt.Sprintf(".%06d", ns/1_000)
	default:
		s += fmt.Sprintf(".%09d", ns)
	}
	return s + "Z"
}

// authLoginResourceLogger is the Java logger of AuthLoginResource, its constructor's "JWT token
// expiration time set to" line included.
const authLoginResourceLogger = "io.cassandrareaper.auth.AuthLoginResource"
