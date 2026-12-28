package api

import (
	"bytes"
	"context"
	"crypto/tls"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
)

// connectorsConfig is testConfig with the given connector lists.
func connectorsConfig(app, admin []config.Connector) *config.Config {
	cfg := testConfig()
	cfg.Server.ApplicationConnectors, cfg.Server.AdminConnectors = app, admin
	return cfg
}

func httpConnector(host string, port int) config.Connector {
	return config.Connector{Type: "http", BindHost: host, Port: port}
}

// httpsConnector serves testdata/connectors/server.jks (the 127.0.0.1 key) as a file's https
// connector would.
func httpsConnector(port int) config.Connector {
	return config.Connector{Type: "https", BindHost: "127.0.0.1", Port: port, HTTPS: &config.HTTPSConnector{
		KeyStorePath: filepath.Join(connectorTestdata, "server.jks"), KeyStorePassword: "changeit",
	}}
}

// insecureClient trusts any server certificate: these tests check what is served, not trust.
func insecureClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, DisableKeepAlives: true},
		Timeout:   5 * time.Second,
	}
}

func TestServerConnectors_several(t *testing.T) {
	var logs bytes.Buffer
	rec := loggingtest.NewRecorder()
	cfg := connectorsConfig(
		[]config.Connector{httpConnector("127.0.0.1", 0), httpsConnector(0)},
		[]config.Connector{httpConnector("127.0.0.1", 0), httpConnector("127.0.0.1", 0)},
	)
	s, err := New(Options{Config: cfg, Storage: newTestStorage(t), Logger: slog.New(teeHandler{slog.NewTextHandler(&logs, nil), rec})})
	if err != nil {
		t.Fatal(err)
	}
	startServer(t, s)
	started := logs.String() // before any request: net/http's error log writes to logs later
	apps, admins := s.AppAddrs(), s.AdminAddrs()
	if len(apps) != 2 || len(admins) != 2 {
		t.Fatalf("AppAddrs %v, AdminAddrs %v, want two each", apps, admins)
	}
	if s.AppAddr() != apps[0] || s.AdminAddr() != admins[0] {
		t.Errorf("AppAddr %v, AdminAddr %v, want the first of each", s.AppAddr(), s.AdminAddr())
	}
	client := insecureClient()
	for i, url := range []string{"http://" + apps[0].String(), "https://" + apps[1].String()} {
		if got := get(t, client, url+"/ping"); got.StatusCode != http.StatusNoContent {
			t.Errorf("application connector %d: /ping %d", i, got.StatusCode)
		}
	}
	for i, a := range admins {
		if got := get(t, client, "http://"+a.String()+"/healthcheck"); got.StatusCode != http.StatusOK {
			t.Errorf("admin connector %d: /healthcheck %d", i, got.StatusCode)
		}
	}
	// net/http's answer to plain HTTP on a TLS listener.
	if got := get(t, client, "http://"+apps[1].String()+"/ping"); got.StatusCode != http.StatusBadRequest {
		t.Errorf("plain HTTP on the https connector: %d, want 400", got.StatusCode)
	}
	// One line per connector, application ones first, in list order (as Jetty logs them).
	var lines []string
	for l := range strings.SplitSeq(strings.TrimSpace(started), "\n") {
		if strings.Contains(l, "Started ") {
			lines = append(lines, l)
		}
	}
	want := []string{
		`msg="Started application connector" logger=` + jettyConnectorLogger + ` scheme=http address=` + apps[0].String(),
		`msg="Started application connector" logger=` + jettyConnectorLogger + ` scheme=https address=` + apps[1].String(),
		`msg="Started admin connector" logger=` + jettyConnectorLogger + ` scheme=http address=` + admins[0].String(),
		`msg="Started admin connector" logger=` + jettyConnectorLogger + ` scheme=http address=` + admins[1].String(),
	}
	if len(lines) != len(want) {
		t.Fatalf("Started lines:\n%s", strings.Join(lines, "\n"))
	}
	for i := range want {
		if !strings.Contains(lines[i], want[i]) {
			t.Errorf("line %d: %s, want %s", i, lines[i], want[i])
		}
	}
	for _, r := range rec.Records() {
		if strings.HasPrefix(r.Message, "Started ") && r.Logger() != jettyConnectorLogger {
			t.Errorf("%q is named %v", r.Message, r.Loggers)
		}
	}
}

// teeHandler sends every record to both handlers.
type teeHandler struct{ a, b slog.Handler }

func (h teeHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return h.a.Enabled(ctx, l) || h.b.Enabled(ctx, l)
}

func (h teeHandler) Handle(ctx context.Context, r slog.Record) error {
	_ = h.a.Handle(ctx, r.Clone())
	return h.b.Handle(ctx, r)
}

func (h teeHandler) WithAttrs(as []slog.Attr) slog.Handler {
	return teeHandler{h.a.WithAttrs(as), h.b.WithAttrs(as)}
}

func (h teeHandler) WithGroup(n string) slog.Handler {
	return teeHandler{h.a.WithGroup(n), h.b.WithGroup(n)}
}

func TestServerConnectors_portZeroTwice(t *testing.T) {
	s := newTestServer(t, connectorsConfig(
		[]config.Connector{httpConnector("127.0.0.1", 0), httpConnector("127.0.0.1", 0)},
		[]config.Connector{httpConnector("127.0.0.1", 0)},
	))
	startServer(t, s)
	a := s.AppAddrs()
	if a[0].String() == a[1].String() {
		t.Errorf("both port-0 connectors bound %s", a[0])
	}
}

// Review Focus 1: the second bind fails, the first listener is closed, the error names the
// address; nothing is logged as started.
func TestServerConnectors_bindFailureClosesTheOthers(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = occupied.Close() }()
	port := occupied.Addr().(*net.TCPAddr).Port
	for name, lists := range map[string][2][]config.Connector{
		"second application connector": {{httpConnector("127.0.0.1", 0), httpConnector("127.0.0.1", port)}, nil},
		"admin connector":              {{httpConnector("127.0.0.1", 0), httpConnector("127.0.0.1", 0)}, {httpConnector("127.0.0.1", port)}},
	} {
		t.Run(name, func(t *testing.T) {
			rec := loggingtest.NewRecorder()
			s, err := New(Options{Config: connectorsConfig(lists[0], lists[1]), Storage: newTestStorage(t), Logger: slog.New(rec)})
			if err != nil {
				t.Fatal(err)
			}
			err = s.Start()
			if err == nil {
				_ = s.Shutdown(context.Background())
				t.Fatal("Start succeeded on an occupied port")
			}
			if want := "listen on " + net.JoinHostPort("127.0.0.1", strconv.Itoa(port)) + ": "; !strings.HasPrefix(err.Error(), want) {
				t.Errorf("error %q, want it to start with %q", err, want)
			}
			for _, a := range s.AppAddrs() {
				ln, err := net.Listen("tcp", a.String())
				if err != nil {
					t.Errorf("%s is still bound: %v", a, err)
					continue
				}
				_ = ln.Close()
			}
			for _, r := range rec.Records() {
				if strings.HasPrefix(r.Message, "Started ") {
					t.Errorf("logged %q after a failed start", r.Message)
				}
			}
		})
	}
}

// Review Focus 1: two connectors on one address, as Java's same-port capture.
func TestServerConnectors_sameAddress(t *testing.T) {
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := free.Addr().(*net.TCPAddr).Port
	_ = free.Close()
	s := newTestServer(t, connectorsConfig(
		[]config.Connector{httpConnector("127.0.0.1", port), httpConnector("127.0.0.1", port)},
		[]config.Connector{httpConnector("127.0.0.1", 0)},
	))
	err = s.Start()
	if err == nil {
		_ = s.Shutdown(context.Background())
		t.Fatal("two connectors bound one address")
	}
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	if !strings.Contains(err.Error(), addr) {
		t.Errorf("error %q does not name %s", err, addr)
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("the first connector was not closed: %v", err)
	}
	_ = ln.Close()
}

// Review Focus 2: an empty list is valid and serves nothing.
func TestServerConnectors_none(t *testing.T) {
	s := newTestServer(t, connectorsConfig(nil, []config.Connector{httpConnector("127.0.0.1", 0)}))
	startServer(t, s)
	if s.AppAddr() != nil || len(s.AppAddrs()) != 0 {
		t.Errorf("AppAddr %v, AppAddrs %v, want none", s.AppAddr(), s.AppAddrs())
	}
	if got := get(t, http.DefaultClient, "http://"+s.AdminAddr().String()+"/healthcheck"); got.StatusCode != http.StatusOK {
		t.Errorf("admin /healthcheck: %d", got.StatusCode)
	}

	s = newTestServer(t, connectorsConfig(nil, nil))
	startServer(t, s)
	if s.AppAddr() != nil || s.AdminAddr() != nil {
		t.Errorf("no connectors: AppAddr %v, AdminAddr %v", s.AppAddr(), s.AdminAddr())
	}
}

// otherLocalIPv4 is an address of this host that is not loopback, or "".
func otherLocalIPv4(t *testing.T) string {
	t.Helper()
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return ""
	}
	for _, a := range addrs {
		if n, ok := a.(*net.IPNet); ok && n.IP.To4() != nil && !n.IP.IsLoopback() && !n.IP.IsLinkLocalUnicast() {
			return n.IP.String()
		}
	}
	return ""
}

// Review Focus 3: bindHost forms. 127.0.0.1 binds loopback only, as Java's multi capture shows.
func TestServerConnectors_bindHost(t *testing.T) {
	other := otherLocalIPv4(t)
	hosts := []string{"127.0.0.1", "localhost", "0.0.0.0", ""}
	if ln, err := net.Listen("tcp", "[::1]:0"); err == nil {
		_ = ln.Close()
		hosts = append(hosts, "::1")
	}
	cs := make([]config.Connector, len(hosts))
	for i, h := range hosts {
		cs[i] = httpConnector(h, 0)
	}
	s := newTestServer(t, connectorsConfig(cs, nil))
	startServer(t, s)
	client := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	for i, a := range s.AppAddrs() {
		port := strconv.Itoa(a.(*net.TCPAddr).Port)
		loop := "127.0.0.1"
		if hosts[i] == "::1" {
			loop = "::1"
		}
		if got := get(t, client, "http://"+net.JoinHostPort(loop, port)+"/ping"); got.StatusCode != http.StatusNoContent {
			t.Errorf("bindHost %q on loopback: %d", hosts[i], got.StatusCode)
		}
		if other == "" {
			continue
		}
		resp, err := client.Get("http://" + net.JoinHostPort(other, port) + "/ping")
		reachable := err == nil
		if reachable {
			_ = resp.Body.Close()
		}
		if wantReachable := hosts[i] == "0.0.0.0" || hosts[i] == ""; reachable != wantReachable {
			t.Errorf("bindHost %q on %s: reachable %v, want %v", hosts[i], other, reachable, wantReachable)
		}
	}
	if other == "" {
		t.Log("no non-loopback IPv4 address: the loopback-only checks were skipped")
	}
}

// TLS errors name the connector, in Docker mode too since CFG-15 (GoTLSDefaults kept tlsstore's
// own).
func TestServerConnectors_tlsErrors(t *testing.T) {
	bad := httpsConnector(0)
	bad.HTTPS.KeyStorePassword = "not-the-password"
	_, err := New(Options{Config: connectorsConfig([]config.Connector{httpConnector("127.0.0.1", 0)}, []config.Connector{bad}), Storage: newTestStorage(t)})
	if err == nil || !strings.HasPrefix(err.Error(), "server.adminConnectors.[0]: ") ||
		!strings.Contains(err.Error(), bad.HTTPS.KeyStorePath) || strings.Contains(err.Error(), "not-the-password") {
		t.Errorf("err = %v", err)
	}

	missing := filepath.Join(t.TempDir(), "missing.jks")
	_, err = New(Options{Config: tlsConfig(t, false, missing), Storage: newTestStorage(t)})
	if err == nil || !strings.HasPrefix(err.Error(), "server.applicationConnectors.[0]: read keystore "+missing+": ") {
		t.Errorf("Docker mode: err = %v, want tlsstore's, under the connector's path", err)
	}
}
