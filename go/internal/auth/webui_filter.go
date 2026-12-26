package auth

// Java member                             | Go member           | Notes
// ----------------------------------------|---------------------|-------------------------------------------------
// WebuiAuthenticationFilter(secret, store)| New                 | Shares the key and store built by New.
// doFilter                                | Auth.WebuiFilter    | Wraps the UI handler for /webui and /webui/* (RGO-42). Context path is always empty.
// extractToken                            | webuiToken          |
// isValidToken                            | Auth.isValidToken   |
// init / destroy                          | (none)              | Empty in Java.

import (
	"fmt"
	"net/http"
	"strings"
)

const webuiLoginPage = "/webui/login.html"

// webuiPublicSuffixes are the endings that pass without a token.
var webuiPublicSuffixes = []string{
	"/login.html", ".css", ".js", ".png", ".jpg", ".gif", ".ico", ".woff", ".woff2", ".ttf",
}

// WebuiFilter guards the web UI: the login page and static assets pass, every other request
// needs a valid token in an "Authorization: Bearer " header or the jwtToken cookie, or it is
// redirected to /webui/login.html. On a nil *Auth it returns next.
//
// Java's getRequestURI is the raw (escaped) path; this checks the decoded r.URL.Path, which is
// also what the file server serves. They differ only for percent-escaped characters.
//
// Java: WebuiAuthenticationFilter.doFilter
func (a *Auth) WebuiFilter(next http.Handler) http.Handler {
	if a == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		uri := r.URL.Path
		// Allow access to login page and static assets
		if strings.Contains(uri, "/assets/") || hasAnySuffix(uri, webuiPublicSuffixes) {
			next.ServeHTTP(w, r)
			return
		}
		if token, ok := webuiToken(r); ok && a.isValidToken(token) {
			next.ServeHTTP(w, r)
			return
		}
		a.webui.Debug(fmt.Sprintf("Redirecting unauthenticated request %s to login page", uri))
		// Not http.Redirect: Jetty's sendRedirect answers no body and no content type.
		w.Header().Set("Location", webuiLoginPage)
		w.WriteHeader(http.StatusFound)
	})
}

func hasAnySuffix(s string, suffixes []string) bool {
	for _, suf := range suffixes {
		if strings.HasSuffix(s, suf) {
			return true
		}
	}
	return false
}

// webuiToken returns the token after an exact "Bearer " prefix of the Authorization header,
// else the jwtToken cookie's value.
//
// Java: WebuiAuthenticationFilter.extractToken
func webuiToken(r *http.Request) (string, bool) {
	if h := r.Header.Get("Authorization"); strings.HasPrefix(h, "Bearer ") {
		return h[len("Bearer "):], true
	}
	for _, c := range r.Cookies() {
		if c.Name == "jwtToken" {
			return c.Value, true
		}
	}
	return "", false
}

// isValidToken reports whether token verifies and names a user in the store.
//
// Java: WebuiAuthenticationFilter.isValidToken
func (a *Auth) isValidToken(token string) bool {
	claims, err := a.key.parse(token, a.clock.Now())
	if err != nil {
		a.webui.Debug(fmt.Sprintf("Invalid JWT token: %v", err))
		return false
	}
	if claims.Subject == "" {
		return false
	}
	_, ok := a.store.FindUser(claims.Subject)
	return ok
}

// webuiAuthenticationFilterLogger is the Java logger of WebuiAuthenticationFilter.
const webuiAuthenticationFilterLogger = "io.cassandrareaper.auth.WebuiAuthenticationFilter"
