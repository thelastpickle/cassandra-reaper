package auth

import (
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
	"github.com/thelastpickle/cassandra-reaper/go/internal/testutil"
)

func TestMain(m *testing.M) { os.Exit(loggingtest.Install(m)) }

// wantLogger maps a message prefix to the Java logger its records must carry.
type wantLogger struct{ prefix, logger string }

// checkLoggerNames fails the test unless every record has exactly one logger name, each prefix
// of want matches at least one record, and every record a prefix matches has that prefix's name.
func checkLoggerNames(t *testing.T, records []loggingtest.Record, want []wantLogger) {
	t.Helper()
	seen := make([]bool, len(want))
	for _, r := range records {
		if len(r.Loggers) != 1 {
			t.Errorf("record %q has logger names %q, want exactly one", r.Message, r.Loggers)
		}
		for i, w := range want {
			if strings.HasPrefix(r.Message, w.prefix) {
				seen[i] = true
				if r.Logger() != w.logger {
					t.Errorf("record %q: logger %q, want %q", r.Message, r.Loggers, w.logger)
				}
			}
		}
	}
	for i, w := range want {
		if !seen[i] {
			t.Errorf("no record starting %q (records: %+v)", w.prefix, records)
		}
	}
}

// exerciseAuth sets up a, then logs a failed login, a good one, a bad JWT and a UI redirect.
func exerciseAuth(t *testing.T, a *Auth) {
	t.Helper()
	serve(a.LoginHandler(), loginRequest(login("admin", "wrong", "false")))
	serve(a.LoginHandler(), loginRequest(login("admin", "adminpw", "false")))
	serve(a.RolesAllowed("user")(okHandler), bearer(httptest.NewRequest("GET", "/cluster", nil), "Bearer abc.def.ghi"))
	serve(a.WebuiFilter(okHandler), webuiRequest("/webui/index.html", "Bearer abc.def.ghi", nil))
}

var wantAuthLoggers = []wantLogger{
	{"ACCESS CONTROL: ", reaperApplicationLogger},
	{"JWT token expiration time set to", authLoginResourceLogger},
	{"Authentication failed for user", authLoginResourceLogger},
	{"User admin logged in successfully", authLoginResourceLogger},
	{"Redirecting unauthenticated request", webuiAuthenticationFilterLogger},
}

// checkAuthLoggers checks wantAuthLoggers, and that "Invalid JWT token" is logged once by the
// authenticator and once by the UI filter (both Java classes log that text).
func checkAuthLoggers(t *testing.T, records []loggingtest.Record) {
	t.Helper()
	var jwt, webui int
	for _, r := range records {
		if strings.HasPrefix(r.Message, "Invalid JWT token") {
			switch r.Logger() {
			case jwtAuthenticatorLogger:
				jwt++
			case webuiAuthenticationFilterLogger:
				webui++
			default:
				t.Errorf("record %q: logger %q", r.Message, r.Loggers)
			}
		}
	}
	if jwt != 1 || webui != 1 {
		t.Errorf("Invalid JWT token: %d under JwtAuthenticator, %d under WebuiAuthenticationFilter; want 1 and 1", jwt, webui)
	}
	checkLoggerNames(t, records, wantAuthLoggers)
}

func TestLoggerNames(t *testing.T) {
	rec := loggingtest.NewRecorder()
	a, err := New(testAccessControl(), testutil.NewFakeClock(testNow), slog.New(rec))
	if err != nil {
		t.Fatal(err)
	}
	exerciseAuth(t, a)
	checkAuthLoggers(t, rec.Records())
}

// A nil logger is the default logger, resolved by New, and the records are named all the same.
func TestLoggerNames_nilLogger(t *testing.T) {
	rec := loggingtest.NewRecorder()
	loggingtest.Capture(t, rec)
	a, err := New(testAccessControl(), testutil.NewFakeClock(testNow), nil)
	if err != nil {
		t.Fatal(err)
	}
	exerciseAuth(t, a)
	checkAuthLoggers(t, rec.Records())
}

func TestLoggerNames_disabled(t *testing.T) {
	rec := loggingtest.NewRecorder()
	if _, err := New(config.AccessControl{}, nil, slog.New(rec)); err != nil {
		t.Fatal(err)
	}
	checkLoggerNames(t, rec.Records(), []wantLogger{{"ACCESS CONTROL: No accessControl", reaperApplicationLogger}})
}

// NewJwtAuthenticator names its records when built on its own, with a nil logger too.
func TestLoggerNames_jwtAuthenticator(t *testing.T) {
	rec := loggingtest.NewRecorder()
	NewJwtAuthenticator(mustKey(t, defaultSecret), NewUserStore(), nil, slog.New(rec)).Authenticate("")
	loggingtest.Capture(t, rec)
	NewJwtAuthenticator(mustKey(t, defaultSecret), NewUserStore(), nil, nil).Authenticate("x")
	checkLoggerNames(t, rec.Records(), []wantLogger{
		{"JWT AUTHENTICATOR: Token is null", jwtAuthenticatorLogger},
		{"Invalid JWT token", jwtAuthenticatorLogger},
	})
}
