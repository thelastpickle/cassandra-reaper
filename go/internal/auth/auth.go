package auth

// Java member                                        | Go member             | Notes
// ---------------------------------------------------|-----------------------|-----------------------------------------------
// ReaperApplication.run, access control block        | New                   | Validation and log lines in Java's order; errors instead of exceptions. nil *Auth = access control off.
// "JWT secret is not configured" checks              | (none)                | Unreachable: the image's YAML always has a secret, and "" fails the key-length check.
// SessionHandler (JSESSIONID)                        | (none)                | Set by Java but nothing reads sessions.
// AuthDynamicFeature(OAuthCredentialAuthFilter)      | Auth.RolesAllowed     | Bearer header (prefix case-insensitive), else ?access_token.
// AuthDynamicFeature(BasicCredentialAuthFilter)      | (none)                | Jersey keeps only the first AuthDynamicFeature: Basic never authenticates in Java (captured 401).
// BasicAuthenticator                                 | (none)                | Same reason; porting it would accept requests Java rejects.
// RolesAllowedDynamicFeature + @RolesAllowed         | Auth.RolesAllowed     | Wraps one route; passes if any role authorizes.
// AuthValueFactoryProvider (@Auth User)              | UserFrom              |
// DefaultUnauthorizedHandler                         | writeUnauthorized     | 401, WWW-Authenticate: Bearer realm="realm", text/plain.
// Jersey ForbiddenException for @RolesAllowed        | writeErrorJSON(403)   | {"code":403,"message":"User not authorized."}
// AuthLoginResource registration                     | Auth.LoginHandler     | api.New registers POST /login only when access control is on.
// WebuiAuthenticationFilter on /webui/*              | Auth.WebuiFilter      |
// "No accessControl configuration found" Warn        | New                   |

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// Auth is access control: the configured users, the JWT key and the session timeout. A nil
// *Auth means access control is off; its methods then let everything through, so routes are
// written the same way either way.
type Auth struct {
	store          *UserStore
	key            jwtKey
	authenticator  *JwtAuthenticator
	sessionTimeout time.Duration
	clock          Clock
	login          *slog.Logger // AuthLoginResource
	webui          *slog.Logger // WebuiAuthenticationFilter
}

// New sets up access control from ac. With ac.Enabled false it logs Java's warning and returns
// (nil, nil). Otherwise it validates the users and the secret in Java's order and returns the
// first problem with Java's message. A nil clock is the wall clock. logger is the root logger,
// without a logger name (nil: slog.Default() as it is when New is called): New names each
// class's records after it.
//
// Java: ReaperApplication.run (access control block), AuthLoginResource constructor
func New(ac config.AccessControl, clock Clock, logger *slog.Logger) (*Auth, error) {
	if clock == nil {
		clock = wallClock{}
	}
	app := logging.Named(logger, reaperApplicationLogger)
	if !ac.Enabled {
		app.Warn("ACCESS CONTROL: No accessControl configuration found - authentication disabled!")
		return nil, nil
	}
	app.Info("ACCESS CONTROL: Setting up authentication - accessControl config found")

	store := NewUserStore()
	if len(ac.Users) == 0 {
		//lint:ignore ST1005 Java's exception message, verbatim
		return nil, errors.New("ACCESS CONTROL: Authentication is enabled but no users are configured. " +
			"Please configure at least one user in the 'accessControl.users' section or disable authentication by setting 'accessControl.enabled: false'.")
	}
	app.Info(fmt.Sprintf("ACCESS CONTROL: Adding %d users from configuration", len(ac.Users)))
	for _, u := range ac.Users {
		if strings.TrimSpace(u.Username) == "" {
			//lint:ignore ST1005 Java's exception message, verbatim
			return nil, errors.New("ACCESS CONTROL: User configuration missing username. All users must have a non-empty username.")
		}
		if strings.TrimSpace(u.Password) == "" {
			//lint:ignore ST1005 Java's exception message, verbatim
			return nil, fmt.Errorf("ACCESS CONTROL: User '%s' is missing password. All users must have a non-empty password for security reasons.", u.Username)
		}
		if len(u.Roles) == 0 {
			//lint:ignore ST1005 Java's exception message, verbatim
			return nil, fmt.Errorf("ACCESS CONTROL: User '%s' has no roles assigned. All users must have at least one role ('user' or 'operator').", u.Username)
		}
		store.AddUser(u.Username, u.Password, u.Roles)
		app.Info(fmt.Sprintf("ACCESS CONTROL: Added user %s with roles [%s]", u.Username, strings.Join(u.Roles, ", ")))
	}

	// String.length(): UTF-16 code units.
	app.Info(fmt.Sprintf("ACCESS CONTROL: Using JWT secret: [REDACTED - length: %d]", len(utf16.Encode([]rune(ac.JWTSecret)))))
	key, err := newJwtKey(ac.JWTSecret)
	if err != nil {
		return nil, err
	}

	timeout := ac.SessionTimeout
	if timeout == 0 {
		timeout = 10 * time.Minute // Java: sessionTimeout != null ? sessionTimeout : Duration.ofMinutes(10)
	}
	login := logging.Named(logger, authLoginResourceLogger)
	login.Info("JWT token expiration time set to: " + javaDuration(timeout))

	return &Auth{
		store:          store,
		key:            key,
		authenticator:  NewJwtAuthenticator(key, store, clock, logger),
		sessionTimeout: timeout,
		clock:          clock,
		login:          login,
		webui:          logging.Named(logger, webuiAuthenticationFilterLogger),
	}, nil
}

type userKey struct{}

// UserFrom returns the user RolesAllowed authenticated for this request (Java's @Auth User).
func UserFrom(ctx context.Context) (User, bool) {
	u, ok := ctx.Value(userKey{}).(User)
	return u, ok
}

// userNoteKey holds a request's *userNote.
type userNoteKey struct{}

// userNote is where RolesAllowed writes the name of the user it authenticated.
type userNote struct{ name string }

// NoteUser returns ctx with a note that RolesAllowed fills with the name of the user it
// authenticates, and the func that reads it ("" when no user was authenticated): the request
// log prints it (Jetty's %u). The note is read once the request is answered, in its goroutine.
func NoteUser(ctx context.Context) (context.Context, func() string) {
	n := &userNote{}
	return context.WithValue(ctx, userNoteKey{}, n), func() string { return n.name }
}

// RolesAllowed returns middleware that lets a request through only when it carries a valid
// Bearer token of a user any of roles authorizes (Java's @RolesAllowed with Dropwizard's
// OAuthCredentialAuthFilter). Without valid credentials it answers the 401 challenge; with a
// user no role authorizes, 403. On a nil *Auth it lets everything through.
//
// Authentication runs before the handler, so a protected route answers 401 before parsing its
// path parameters (Java: GET /repair_run/notauuid without credentials → 401, not 404). Unknown
// paths, wrong methods and OPTIONS never reach it: the router answers them first, as Jersey.
//
// Java: AuthFilter.authenticate, OAuthCredentialAuthFilter.filter, RolesAllowedRequestFilter
func (a *Auth) RolesAllowed(roles ...string) func(http.Handler) http.Handler {
	if a == nil {
		return func(next http.Handler) http.Handler { return next }
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token, ok := bearerCredentials(r)
			if !ok {
				writeUnauthorized(w)
				return
			}
			user, ok := a.authenticator.Authenticate(token)
			if !ok {
				writeUnauthorized(w)
				return
			}
			if n, ok := r.Context().Value(userNoteKey{}).(*userNote); ok {
				n.name = user.Name
			}
			// Jersey hands RoleAuthorizer GET for a HEAD request that a GET resource answers
			// (captured: a "user" HEAD → 200).
			method := r.Method
			if method == http.MethodHead {
				method = http.MethodGet
			}
			for _, role := range roles {
				if Authorize(user, role, method) {
					next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), userKey{}, user)))
					return
				}
			}
			writeErrorJSON(w, http.StatusForbidden, "User not authorized.")
		})
	}
}

// bearerCredentials extracts the token the way OAuthCredentialAuthFilter does: if the
// Authorization header's part before its first space is "Bearer" (any case), everything after
// that space; otherwise the access_token query parameter, if present.
//
// Java: OAuthCredentialAuthFilter.getCredentials (Dropwizard)
func bearerCredentials(r *http.Request) (string, bool) {
	if header := r.Header.Get("Authorization"); header != "" {
		if space := strings.IndexByte(header, ' '); space > 0 && strings.EqualFold(header[:space], "Bearer") {
			return header[space+1:], true
		}
	}
	q := r.URL.Query()
	if q.Has("access_token") {
		return q.Get("access_token"), true
	}
	return "", false
}

const unauthorizedBody = "Credentials are required to access this resource."

// writeUnauthorized answers Dropwizard's DefaultUnauthorizedHandler response for the Bearer
// filter.
func writeUnauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", `Bearer realm="realm"`)
	writeBody(w, http.StatusUnauthorized, "text/plain", []byte(unauthorizedBody))
}

type errorMessage struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// writeErrorJSON answers Dropwizard's ErrorMessage, {"code":status,"message":msg}. It is the
// same as api.writeError, which auth cannot import (api imports auth).
func writeErrorJSON(w http.ResponseWriter, status int, msg string) {
	body, _ := marshalJSON(errorMessage{Code: status, Message: msg}) // cannot fail
	writeBody(w, status, "application/json", body)
}

func writeBody(w http.ResponseWriter, status int, contentType string, body []byte) {
	h := w.Header()
	h.Set("Content-Type", contentType)
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// javaDuration formats d as java.time.Duration.toString does for non-negative durations:
// PT10M, PT1H30M, PT1.5S, PT0S.
func javaDuration(d time.Duration) string {
	if d == 0 {
		return "PT0S"
	}
	var b strings.Builder
	b.WriteString("PT")
	if h := d / time.Hour; h > 0 {
		fmt.Fprintf(&b, "%dH", h)
		d -= h * time.Hour //nolint:durationcheck // h is a count of hours (d / time.Hour)
	}
	if m := d / time.Minute; m > 0 {
		fmt.Fprintf(&b, "%dM", m)
		d -= m * time.Minute //nolint:durationcheck // m is a count of minutes (d / time.Minute)
	}
	if d > 0 {
		s := strconv.FormatFloat(d.Seconds(), 'f', -1, 64)
		b.WriteString(s + "S")
	}
	return b.String()
}

// reaperApplicationLogger is the Java logger of the "ACCESS CONTROL: …" lines, which Java logs
// in ReaperApplication.run.
const reaperApplicationLogger = "io.cassandrareaper.ReaperApplication"
