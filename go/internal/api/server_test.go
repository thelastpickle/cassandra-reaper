package api

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	pkcs12 "software.sslmate.com/src/go-pkcs12"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
)

const tlsTestdata = "../management/tlsstore/testdata"

func testConfig() *config.Config {
	return &config.Config{
		EnableCrossOrigin: true,
		Server: config.Server{
			ApplicationConnectors: []config.Connector{{Type: "http", BindHost: "127.0.0.1", Port: 0}},
			AdminConnectors:       []config.Connector{{Type: "http", BindHost: "127.0.0.1", Port: 0}},
		},
	}
}

func newTestServer(t *testing.T, cfg *config.Config) *Server {
	t.Helper()
	s, err := New(Options{Config: cfg, Storage: newTestStorage(t)})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func startServer(t *testing.T, s *Server) {
	t.Helper()
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.Shutdown(ctx)
	})
}

func get(t *testing.T, client *http.Client, url string) capturedResponse {
	t.Helper()
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("GET %s body: %v", url, err)
	}
	return capturedResponse{Response: resp, Body: body}
}

func TestServer_startAndServe(t *testing.T) {
	s := newTestServer(t, testConfig())
	startServer(t, s)
	app, admin := "http://"+s.AppAddr().String(), "http://"+s.AdminAddr().String()

	got := get(t, http.DefaultClient, app+"/ping")
	if got.StatusCode != http.StatusNoContent || !hasVaryOrigin(got.Header) {
		t.Errorf("app /ping: %d %v, want 204 with Vary: Origin", got.StatusCode, got.Header)
	}
	if got := get(t, http.DefaultClient, admin+"/healthcheck"); got.StatusCode != http.StatusOK {
		t.Errorf("admin /healthcheck: %d", got.StatusCode)
	}
	got = get(t, http.DefaultClient, app+"/healthcheck")
	assertLikeCapture(t, got, loadJavaCapture(t, "not-found.txt"), "Content-Type")
	got = get(t, http.DefaultClient, admin+"/ping")
	assertLikeCapture(t, got, loadJavaCapture(t, "admin-ping.txt"), "Content-Type")
	if s.HealthCheck() == nil {
		t.Error("HealthCheck() = nil")
	}
}

func TestServer_corsDisabledGoExtra(t *testing.T) {
	cfg := testConfig()
	cfg.EnableCrossOrigin = false
	s := newTestServer(t, cfg)
	if s.corsEnabled {
		t.Error("corsEnabled = true")
	}
	r := corsRequest(http.MethodGet, "/ping", map[string]string{"Origin": exampleOrigin})
	if got := serve(s.AppHandler(), r); hasVaryOrigin(got.Header) || got.StatusCode != http.StatusNoContent {
		t.Errorf("got %d %v", got.StatusCode, got.Header)
	}
}

func TestServer_bindError(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = occupied.Close() }()
	cfg := testConfig()
	cfg.Server.AdminConnectors[0].Port = occupied.Addr().(*net.TCPAddr).Port
	s := newTestServer(t, cfg)

	err = s.Start()
	if err == nil {
		_ = s.Shutdown(context.Background())
		t.Fatal("Start succeeded on an occupied port")
	}
	if want := net.JoinHostPort("127.0.0.1", strconv.Itoa(cfg.Server.AdminConnectors[0].Port)); !strings.Contains(err.Error(), want) {
		t.Errorf("error %q does not name %s", err, want)
	}
	if conn, err := net.Dial("tcp", s.AppAddr().String()); err == nil {
		_ = conn.Close()
		t.Error("app listener still accepts connections")
	}
}

// serverKeystore writes a PKCS12 keystore holding the 127.0.0.1 server key, as an operator's
// keystore.jks would.
func serverKeystore(t *testing.T) string {
	t.Helper()
	cert := readPEM(t, "server.pem")
	c, err := x509.ParseCertificate(cert)
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.ParsePKCS8PrivateKey(readPEM(t, "server-key.pem"))
	if err != nil {
		t.Fatal(err)
	}
	data, err := pkcs12.Modern.Encode(key, c, nil, "changeit")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "keystore.p12")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func readPEM(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(tlsTestdata, name))
	if err != nil {
		t.Fatal(err)
	}
	b, _ := pem.Decode(data)
	if b == nil {
		t.Fatalf("%s: no PEM block", name)
	}
	return b.Bytes
}

func tlsClient(t *testing.T, withCert bool) *http.Client {
	t.Helper()
	pool := x509.NewCertPool()
	caPEM, err := os.ReadFile(filepath.Join(tlsTestdata, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	pool.AppendCertsFromPEM(caPEM)
	cfg := &tls.Config{RootCAs: pool}
	if withCert {
		pair, err := tls.LoadX509KeyPair(filepath.Join(tlsTestdata, "client.pem"), filepath.Join(tlsTestdata, "client-key.pem"))
		if err != nil {
			t.Fatal(err)
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return &http.Client{Transport: &http.Transport{TLSClientConfig: cfg}, Timeout: 5 * time.Second}
}

// dockerHTTPS is the https application connector Docker mode serves: config.FromImage's, with
// the test trust store.
func dockerHTTPS(t *testing.T, clientAuth bool, keystore string) *config.HTTPSConnector {
	t.Helper()
	env := map[string]string{
		"REAPER_SERVER_TLS_ENABLE":          "true",
		"REAPER_SERVER_TLS_KEYSTORE_PATH":   keystore,
		"REAPER_SERVER_TLS_TRUSTSTORE_PATH": filepath.Join(tlsTestdata, "truststore.p12"),
		"REAPER_SERVER_TLS_CLIENT_AUTH":     strconv.FormatBool(clientAuth),
	}
	c, _, err := config.FromImage(func(name string) (string, bool) { v, ok := env[name]; return v, ok })
	if err != nil {
		t.Fatal(err)
	}
	return c.Server.ApplicationConnectors[0].HTTPS
}

// tlsConfig is testConfig with Docker mode's https application connector.
func tlsConfig(t *testing.T, clientAuth bool, keystore string) *config.Config {
	cfg := testConfig()
	app := &cfg.Server.ApplicationConnectors[0]
	app.Type = "https"
	app.HTTPS = dockerHTTPS(t, clientAuth, keystore)
	return cfg
}

func TestServer_tls(t *testing.T) {
	s := newTestServer(t, tlsConfig(t, false, serverKeystore(t)))
	startServer(t, s)
	if got := get(t, tlsClient(t, false), "https://"+s.AppAddr().String()+"/ping"); got.StatusCode != http.StatusNoContent {
		t.Errorf("https /ping: %d", got.StatusCode)
	}
	if got := get(t, http.DefaultClient, "http://"+s.AdminAddr().String()+"/ping"); got.StatusCode != http.StatusOK {
		t.Errorf("admin http /ping: %d", got.StatusCode)
	}
}

func TestServer_tlsClientAuth(t *testing.T) {
	s := newTestServer(t, tlsConfig(t, true, serverKeystore(t)))
	startServer(t, s)
	url := "https://" + s.AppAddr().String() + "/ping"
	if resp, err := tlsClient(t, false).Get(url); err == nil {
		_ = resp.Body.Close()
		t.Errorf("client without a certificate got %d, want a TLS failure", resp.StatusCode)
	}
	if got := get(t, tlsClient(t, true), url); got.StatusCode != http.StatusNoContent {
		t.Errorf("client with a certificate: %d", got.StatusCode)
	}
}

func TestServer_tlsBadKeystore(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.jks")
	_, err := New(Options{Config: tlsConfig(t, false, missing), Storage: newTestStorage(t)})
	if err == nil || !strings.Contains(err.Error(), missing) {
		t.Errorf("err = %v, want one naming %s", err, missing)
	}
}

// CFG-15 (decided change 2): Docker mode reads the key store as Java does: one without a usable
// key starts and fails each handshake (GoTLSDefaults refused it at startup).
func TestServer_tlsKeystoreWithoutKeyGoExtra(t *testing.T) {
	trust := filepath.Join(tlsTestdata, "truststore.p12")
	s := newTestServer(t, tlsConfig(t, false, trust))
	startServer(t, s)
	if resp, err := tlsClient(t, false).Get("https://" + s.AppAddr().String() + "/ping"); err == nil {
		_ = resp.Body.Close()
		t.Errorf("a key store without a key served %d, want a TLS failure", resp.StatusCode)
	}
}

func TestServer_tlsBadTruststoreGoExtra(t *testing.T) {
	cfg := tlsConfig(t, false, serverKeystore(t))
	h := cfg.Server.ApplicationConnectors[0].HTTPS
	h.TrustStorePath = filepath.Join(t.TempDir(), "missing-trust.jks")
	_, err := New(Options{Config: cfg, Storage: newTestStorage(t)})
	if err == nil || !strings.Contains(err.Error(), h.TrustStorePath) {
		t.Errorf("err = %v, want one naming the truststore", err)
	}
}

func TestServer_handleAppGoExtra(t *testing.T) {
	s := newTestServer(t, testConfig())
	s.HandleApp("GET /thing/{id}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeText(w, http.StatusOK, "text/plain", r.PathValue("id"))
	}))
	s.HandleAdmin("GET /extra", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	got := serve(s.AppHandler(), corsRequest(http.MethodGet, "/thing/x/", map[string]string{"Origin": exampleOrigin}))
	if got.StatusCode != http.StatusOK || string(got.Body) != "x" ||
		got.Header.Get("Access-Control-Allow-Origin") != exampleOrigin {
		t.Errorf("got %d %q %v", got.StatusCode, got.Body, got.Header)
	}
	if got := serve(s.AdminHandler(), corsRequest(http.MethodGet, "/extra", nil)); got.StatusCode != http.StatusAccepted {
		t.Errorf("admin /extra: %d", got.StatusCode)
	}
}

func TestServer_panicThroughChainGoExtra(t *testing.T) {
	s := newTestServer(t, testConfig())
	s.HandleApp("GET /panic", http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") }))
	got := serve(s.AppHandler(), corsRequest(http.MethodGet, "/panic", map[string]string{"Origin": exampleOrigin}))
	if got.StatusCode != http.StatusInternalServerError || !internalErrorBody.Match(got.Body) {
		t.Errorf("got %d %q", got.StatusCode, got.Body)
	}
	if got.Header.Get("Access-Control-Allow-Origin") != exampleOrigin {
		t.Error("CORS headers lost on the panic 500")
	}
}

// Review Focus 5: Shutdown waits for an in-flight request, then both ports refuse connections.
func TestServer_shutdownGracefulGoExtra(t *testing.T) {
	s := newTestServer(t, testConfig())
	started, release := make(chan struct{}), make(chan struct{})
	s.HandleApp("GET /slow", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		<-release
		writeText(w, http.StatusOK, "text/plain", "done")
	}))
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	appAddr, adminAddr := s.AppAddr().String(), s.AdminAddr().String()

	type result struct {
		resp capturedResponse
		err  error
	}
	results := make(chan result, 1)
	go func() {
		resp, err := http.Get("http://" + appAddr + "/slow")
		if err != nil {
			results <- result{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		results <- result{capturedResponse{resp, body}, err}
	}()
	<-started

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- s.Shutdown(context.Background()) }()
	select {
	case err := <-shutdownDone:
		t.Fatalf("Shutdown returned %v with a request in flight", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)

	r := <-results
	if r.err != nil || r.resp.StatusCode != http.StatusOK || string(r.resp.Body) != "done" {
		t.Errorf("in-flight request: %v %+v", r.err, r.resp)
	}
	if err := <-shutdownDone; err != nil {
		t.Errorf("Shutdown: %v", err)
	}
	for _, addr := range []string{appAddr, adminAddr} {
		if conn, err := net.Dial("tcp", addr); err == nil {
			_ = conn.Close()
			t.Errorf("%s still accepts connections", addr)
		}
	}
}

func TestServer_shutdownTimeoutGoExtra(t *testing.T) {
	s := newTestServer(t, testConfig())
	release := make(chan struct{})
	started := make(chan struct{})
	s.HandleApp("GET /stuck", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(started)
		<-release
	}))
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer close(release)
	go func() {
		if resp, err := http.Get("http://" + s.AppAddr().String() + "/stuck"); err == nil {
			_ = resp.Body.Close()
		}
	}()
	<-started
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := s.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Shutdown = %v, want deadline exceeded", err)
	}
}
