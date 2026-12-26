package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// CFG-18: the running server honors a configuration file. Each test starts runServer in-process
// from a temporary file (configFile) and checks one behavior from outside, over HTTP(S) or in
// the log.

// connectorTestdata holds CFG-08's Java captures: stores, configurations and outcomes.
const connectorTestdata = "../../internal/api/testdata/connectors"

// abs is path made absolute: a file's relative paths resolve against the working directory, as
// in Java, and the tests' files live in temporary directories.
func abs(t *testing.T, path string) string {
	t.Helper()
	p, err := filepath.Abs(path)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// fileWithServer is configFile with its server block replaced by server (indented under
// "server:") and extra appended.
func fileWithServer(t *testing.T, server, extra string) string {
	t.Helper()
	path := configFile(t, "")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	i := strings.Index(s, "server:\n")
	if i < 0 {
		t.Fatal("configFile has no server block")
	}
	if err := os.WriteFile(path, []byte(s[:i]+"server:\n"+server+extra), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// testCA is the test CA that signs the connector stores' keys and the client certificate.
func testCA(t *testing.T) *x509.CertPool {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(tlsTestdata, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(b) {
		t.Fatal("ca.pem holds no certificate")
	}
	return pool
}

// verifiedAs is a TLS client that sends no SNI (an IP address, as curl and Go send none) and
// accepts only a chain from the test CA naming name. served receives the leaf's subject CN.
func verifiedAs(t *testing.T, name string, served *string) *tls.Config {
	t.Helper()
	roots := testCA(t)
	return &tls.Config{
		InsecureSkipVerify: true, // verified below, against name rather than the dialed address
		VerifyConnection: func(cs tls.ConnectionState) error {
			inter := x509.NewCertPool()
			for _, c := range cs.PeerCertificates[1:] {
				inter.AddCert(c)
			}
			leaf := cs.PeerCertificates[0]
			*served = leaf.Subject.CommonName
			_, err := leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: inter, DNSName: name})
			return err
		},
	}
}

func httpsClient(cfg *tls.Config) *http.Client {
	return &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DisableKeepAlives: true, TLSClientConfig: cfg}}
}

// status is the status of GET target through c, or the request's error.
func status(c *http.Client, target string) (int, error) {
	resp, err := c.Get(target)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

// TestFileE2E_connectors: two application connectors (http, and https from a JKS store with
// certAlias) and two admin connectors (http, and https from a PKCS12 store) all serve, as
// Java's multi capture; two connectors on one address fail the start, naming it (same-port).
func TestFileE2E_connectors(t *testing.T) {
	t.Run("several", func(t *testing.T) {
		goroutinesBefore := runtime.NumGoroutine()
		ports := [4]int{freePort(t), freePort(t), freePort(t), freePort(t)}
		path := fileWithServer(t, fmt.Sprintf(`  type: default
  applicationConnectors:
    - type: http
      port: %d
      bindHost: 127.0.0.1
    - type: https
      port: %d
      bindHost: 127.0.0.1
      keyStorePath: %s
      keyStorePassword: changeit
      certAlias: wrong
  adminConnectors:
    - type: http
      port: %d
      bindHost: 127.0.0.1
    - type: https
      port: %d
      bindHost: 127.0.0.1
      keyStorePath: %s
      keyStorePassword: changeit
      keyStoreType: PKCS12
`, ports[0], ports[1], abs(t, filepath.Join(connectorTestdata, "two-keys.jks")), ports[2], ports[3],
			abs(t, filepath.Join(connectorTestdata, "server.p12"))), "")
		s := startServerFile(t, path, nil)
		at := func(scheme string, port int, path string) string {
			return scheme + "://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(port)) + path
		}
		if code, err := status(client, at("http", ports[0], "/ping")); err != nil || code != 204 {
			t.Errorf("http application /ping = %d %v, want 204", code, err)
		}
		// certAlias: wrong serves wrong.example's key to a client without SNI (alias-wrong-jks:
		// "s_client SNI none: subject=CN=wrong.example"). Java's Jetty then answers 400 (its SNI
		// host check); Go has none (CFG-08's accepted deviation) and serves the request.
		var served string
		if code, err := status(httpsClient(verifiedAs(t, "wrong.example", &served)), at("https", ports[1], "/ping")); err != nil || code != 204 {
			t.Errorf("https application /ping = %d %v, want 204", code, err)
		}
		if served != "wrong.example" {
			t.Errorf("https application served CN=%q, want wrong.example (certAlias)", served)
		}
		if code, err := status(client, at("http", ports[2], "/healthcheck")); err != nil || code != 200 {
			t.Errorf("http admin /healthcheck = %d %v, want 200", code, err)
		}
		served = ""
		if code, err := status(httpsClient(verifiedAs(t, "127.0.0.1", &served)), at("https", ports[3], "/healthcheck")); err != nil || code != 200 {
			t.Errorf("https admin /healthcheck = %d %v, want 200", code, err)
		}
		if served != "127.0.0.1" {
			t.Errorf("https admin served CN=%q, want 127.0.0.1", served)
		}
		// The https connectors are TLS only: a plain-HTTP request gets no HTTP answer.
		for _, port := range []int{ports[1], ports[3]} {
			if code, err := status(client, at("http", port, "/ping")); err == nil && code < 400 {
				t.Errorf("plain HTTP to the https port %d = %d, want a failure", port, code)
			}
		}
		if code := s.stop(t, 5*time.Second); code != 0 {
			t.Errorf("exit code = %d, want 0", code)
		}
		waitGoroutines(t, goroutinesBefore)
	})
	t.Run("same port", func(t *testing.T) {
		port := freePort(t)
		path := fileWithServer(t, fmt.Sprintf(`  type: default
  applicationConnectors:
    - type: http
      port: %[1]d
      bindHost: 127.0.0.1
    - type: http
      port: %[1]d
      bindHost: 127.0.0.1
  adminConnectors:
    - type: http
      port: 0
      bindHost: 127.0.0.1
`, port), "")
		var out, errOut syncBuffer
		if code := runServer(context.Background(), path, nil, &out, &errOut, appDeps{factory: fakeCluster()}); code != 1 {
			t.Fatalf("exit code = %d, want 1", code)
		}
		addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
		if !strings.Contains(out.String(), "Reaper failed to start") || !strings.Contains(out.String(), addr) {
			t.Errorf("the log does not name %s:\n%s", addr, out.String())
		}
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatalf("the first connector was not closed: %v", err)
		}
		_ = ln.Close()
	})
}

// TestFileE2E_clientAuth: needClientAuth refuses a handshake without a client certificate and
// accepts one the trust store's CA signed; wantClientAuth accepts both (Java's need and want
// captures).
func TestFileE2E_clientAuth(t *testing.T) {
	pair, err := tls.LoadX509KeyPair(filepath.Join(tlsTestdata, "client.pem"), filepath.Join(tlsTestdata, "client-key.pem"))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		key        string
		withoutOK  bool
		withCertOK bool
	}{
		{"needClientAuth", false, true},
		{"wantClientAuth", true, true},
	} {
		t.Run(c.key, func(t *testing.T) {
			goroutinesBefore := runtime.NumGoroutine()
			path := fileWithServer(t, fmt.Sprintf(`  type: default
  applicationConnectors:
    - type: https
      port: 0
      bindHost: 127.0.0.1
      keyStorePath: %s
      keyStorePassword: changeit
      trustStorePath: %s
      trustStorePassword: changeit
      %s: true
  adminConnectors:
    - type: http
      port: 0
      bindHost: 127.0.0.1
`, abs(t, filepath.Join(connectorTestdata, "server.jks")), abs(t, filepath.Join(tlsTestdata, "truststore.jks")), c.key), "")
			s := startServerFile(t, path, nil)
			target := "https://" + s.appAddr.String() + "/ping"
			var served string
			without := verifiedAs(t, "127.0.0.1", &served)
			code, err := status(httpsClient(without), target)
			if ok := err == nil && code == 204; ok != c.withoutOK {
				t.Errorf("without a client certificate: %d %v, want success %v", code, err, c.withoutOK)
			}
			with := verifiedAs(t, "127.0.0.1", &served)
			with.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &pair, nil }
			code, err = status(httpsClient(with), target)
			if ok := err == nil && code == 204; ok != c.withCertOK {
				t.Errorf("with the CA-signed client certificate: %d %v, want success %v", code, err, c.withCertOK)
			}
			if code := s.stop(t, 5*time.Second); code != 0 {
				t.Errorf("exit code = %d, want 0", code)
			}
			waitGoroutines(t, goroutinesBefore)
		})
	}
}

// TestFileE2E_bindHost: bindHost 127.0.0.1 listens on loopback only; without bindHost the
// connector listens on every address (Java's multi capture: 0.0.0.0).
func TestFileE2E_bindHost(t *testing.T) {
	goroutinesBefore := runtime.NumGoroutine()
	path := configFile(t, "")
	s := startServerFile(t, path, nil)
	ip := s.appAddr.(*net.TCPAddr).IP
	if !ip.Equal(net.IPv4(127, 0, 0, 1)) {
		t.Errorf("bindHost 127.0.0.1 listens on %v", s.appAddr)
	}
	if other := otherLocalIPv4(); other != "" {
		port := strconv.Itoa(s.appAddr.(*net.TCPAddr).Port)
		if _, err := status(client, "http://"+net.JoinHostPort(other, port)+"/ping"); err == nil {
			t.Errorf("bindHost 127.0.0.1 answers on %s", other)
		}
	}
	if code := s.stop(t, 5*time.Second); code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}

	path = fileWithServer(t, `  type: default
  applicationConnectors:
    - type: http
      port: 0
  adminConnectors:
    - type: http
      port: 0
      bindHost: 127.0.0.1
`, "")
	s = startServerFile(t, path, nil)
	if ip := s.appAddr.(*net.TCPAddr).IP; !ip.IsUnspecified() {
		t.Errorf("without bindHost the connector listens on %v, want every address", s.appAddr)
	}
	if code := s.stop(t, 5*time.Second); code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
	waitGoroutines(t, goroutinesBefore)
}

// otherLocalIPv4 is an address of this host that is not loopback, or "".
func otherLocalIPv4() string {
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

// TestFileE2E_usersAndRoles: three users from a users: list, passwords from ${…}. Each logs in;
// a read (GET /cluster) and a write (POST /cluster) answer as internal/auth's rules say:
// operator may do everything, user only reads, and a user holding both is an operator. An
// unknown user gets 401 at login and without a token.
func TestFileE2E_usersAndRoles(t *testing.T) {
	goroutinesBefore := runtime.NumGoroutine()
	path := configFile(t, `accessControl:
  enabled: true
  sessionTimeout: PT10M
  jwt:
    secret: "MySecretKeyForJWTWhichMustBeLongEnoughForHS256Algorithm"
  users:
    - username: ops
      password: "${OPS_PASSWORD}"
      roles: [operator]
    - username: reader
      password: "${READER_PASSWORD}"
      roles: [user]
    - username: both
      password: "${BOTH_PASSWORD}"
      roles: [user, operator]
`)
	s := startServerFile(t, path, []string{"OPS_PASSWORD=ops-pw", "READER_PASSWORD=reader-pw", "BOTH_PASSWORD=both-pw"})
	authorized := func(method, target, token string) int {
		t.Helper()
		req, err := http.NewRequest(method, target, nil)
		if err != nil {
			t.Fatal(err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	write := s.app + "/cluster?seedHost=" + seed
	for _, c := range []struct {
		user, password string
		read, write    int
	}{
		{"ops", "ops-pw", 200, 201},       // adds the cluster
		{"reader", "reader-pw", 200, 403}, // reads only
		{"both", "both-pw", 200, 204},     // operator: updates the cluster ops added
	} {
		code, body, _ := do(t, "POST", s.app+"/login", url.Values{"username": {c.user}, "password": {c.password}})
		if code != 200 {
			t.Fatalf("%s: login = %d %s", c.user, code, body)
		}
		var login struct {
			Token string `json:"token"`
		}
		if err := json.Unmarshal([]byte(body), &login); err != nil || login.Token == "" {
			t.Fatalf("%s: login body %s: %v", c.user, body, err)
		}
		if got := authorized("GET", s.app+"/cluster", login.Token); got != c.read {
			t.Errorf("%s: GET /cluster = %d, want %d", c.user, got, c.read)
		}
		if got := authorized("POST", write, login.Token); got != c.write {
			t.Errorf("%s: POST /cluster = %d, want %d", c.user, got, c.write)
		}
	}
	if code, body, _ := do(t, "POST", s.app+"/login", url.Values{"username": {"nobody"}, "password": {"x"}}); code != 401 {
		t.Errorf("unknown user: login = %d %s, want 401", code, body)
	}
	if got := authorized("GET", s.app+"/cluster", ""); got != 401 {
		t.Errorf("no token: GET /cluster = %d, want 401", got)
	}
	if got := authorized("GET", s.app+"/cluster", "not-a-token"); got != 401 {
		t.Errorf("bad token: GET /cluster = %d, want 401", got)
	}
	if code := s.stop(t, 5*time.Second); code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
	waitGoroutines(t, goroutinesBefore)
	for _, pw := range []string{"ops-pw", "reader-pw", "both-pw"} {
		if strings.Contains(s.out.String(), pw) {
			t.Errorf("the log shows a password")
		}
	}
}

// TestFileE2E_perLoggerDebug: a DEBUG level on one logger, root at INFO, shows that logger's
// DEBUG lines and no other's. The same requests at root DEBUG show the others' (the control).
func TestFileE2E_perLoggerDebug(t *testing.T) {
	const logger = "io.cassandrareaper.resources.ClusterResource"
	goroutinesBefore := runtime.NumGoroutine()
	debugLoggers := func(logging string) map[string]int {
		t.Helper()
		s := startServerFile(t, configFile(t, logging), nil)
		if code, body, _ := do(t, "POST", s.app+"/cluster?seedHost="+seed, nil); code != 201 {
			t.Fatalf("POST /cluster = %d %s", code, body)
		}
		do(t, "GET", s.app+"/cluster", nil)
		if code := s.stop(t, 5*time.Second); code != 0 {
			t.Errorf("exit code = %d, want 0", code)
		}
		waitGoroutines(t, goroutinesBefore)
		seen := map[string]int{}
		for line := range strings.SplitSeq(s.out.String(), "\n") {
			if f := strings.Fields(line); len(f) > 1 && f[0] == "DEBUG" {
				seen[f[1]]++
			}
		}
		return seen
	}
	const appender = `  appenders:
    - type: console
      logFormat: "%-5level %logger - %msg%n"
`
	all := debugLoggers("logging:\n  level: DEBUG\n" + appender)
	if all[logger] == 0 || len(all) < 2 {
		t.Fatalf("control: root DEBUG logs DEBUG lines of %v, want %s's and others'", all, logger)
	}
	one := debugLoggers("logging:\n  level: INFO\n  loggers:\n    " + logger + ": DEBUG\n" + appender)
	if one[logger] != all[logger] {
		t.Errorf("%s: %d DEBUG lines, want %d", logger, one[logger], all[logger])
	}
	delete(one, logger)
	if len(one) > 0 {
		t.Errorf("DEBUG lines of other loggers: %v", one)
	}
}

// fakeLogClock is the log files' clock: it reads now until advanced.
type fakeLogClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeLogClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeLogClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// packagedLogging is the logging block of Java's packaged cassandra-reaper-memory.yaml, with
// /var/log/cassandra-reaper replaced by dir and the archive pattern by pattern.
func packagedLogging(t *testing.T, dir, pattern string) string {
	t.Helper()
	b, err := os.ReadFile("testdata/cassandra-reaper-memory.yaml")
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	i := strings.Index(s, "\nlogging:\n")
	if i < 0 {
		t.Fatal("the sample has no logging block")
	}
	block := s[i+1:]
	if j := regexp.MustCompile(`\n[a-zA-Z]`).FindStringIndex(block[1:]); j != nil {
		block = block[:j[0]+2]
	}
	const archive = "/var/log/cassandra-reaper/reaper-%d.log.gz"
	if !strings.Contains(block, archive) {
		t.Fatalf("the sample's logging block lacks %s:\n%s", archive, block)
	}
	block = strings.Replace(block, archive, pattern, 1)
	return strings.ReplaceAll(block, "/var/log/cassandra-reaper", dir)
}

// TestFileE2E_fileAppenderRotates: the packaged sample's file appender, archived minutely, with
// the log clock fake. The startup's lines fill reaper.log; once the clock passes the minute the
// next line rolls them into reaper-<minute>.log.gz (the rolling captures' minutely and sample
// rules: the elapsed period's name, gzip), and the file left at exit ends with the last shutdown
// line. %d{…,UTC}: archive names use the system zone otherwise, which is the first command's
// time.Local in a test process.
func TestFileE2E_fileAppenderRotates(t *testing.T) {
	goroutinesBefore := runtime.NumGoroutine()
	dir := t.TempDir()
	clock := &fakeLogClock{now: time.Date(2026, 12, 25, 10, 0, 30, 0, time.UTC)}
	path := configFile(t, packagedLogging(t, dir, dir+"/reaper-%d{yyyy-MM-dd_HH-mm,UTC}.log.gz"))
	s := startServerDeps(t, path, nil, appDeps{logClock: clock.Now})
	active := filepath.Join(dir, "reaper.log")
	before, err := os.ReadFile(active)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"Reading configuration from " + path, "Reaper is ready to get things done!"} {
		if !strings.Contains(string(before), want) {
			t.Errorf("reaper.log lacks %q:\n%s", want, before)
		}
	}
	if regexp.MustCompile(`(?m)^INFO   \[[0-9-]+ [0-9:,]+\] \[main\] i\.c\.ReaperApplication - Initialization complete! $`).FindIndex(before) == nil {
		t.Errorf("reaper.log is not in the sample's pattern:\n%s", before)
	}

	clock.advance(time.Minute)
	if code, body, _ := do(t, "POST", s.app+"/cluster?seedHost="+seed, nil); code != 201 {
		t.Fatalf("POST /cluster = %d %s", code, body)
	}
	if code := s.stop(t, 5*time.Second); code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
	waitGoroutines(t, goroutinesBefore)

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if want := []string{"reaper-2026-12-25_10-00.log.gz", "reaper.log"}; strings.Join(names, " ") != strings.Join(want, " ") {
		t.Fatalf("log directory holds %v, want %v", names, want)
	}
	archived := gunzip(t, filepath.Join(dir, "reaper-2026-12-25_10-00.log.gz"))
	if !strings.HasPrefix(archived, string(before)) || !strings.Contains(archived, "Reaper is ready to get things done!") {
		t.Errorf("the archive does not start with the startup's lines:\n%s", archived)
	}
	after, err := os.ReadFile(active)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(after), "Reaper is ready to get things done!") {
		t.Errorf("reaper.log still holds the startup's lines after the rollover:\n%s", after)
	}
	lines := strings.Split(strings.TrimSuffix(string(after), "\n"), "\n")
	if last := lines[len(lines)-1]; !strings.HasSuffix(last, "i.c.ReaperApplication - Reaper stopped ") {
		t.Errorf("reaper.log's last line is %q, want Reaper stopped:\n%s", last, after)
	}
	if !strings.Contains(string(after), "Reaper is shutting down") {
		t.Errorf("reaper.log lacks the shutdown:\n%s", after)
	}
}

func gunzip(t *testing.T, path string) string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close() //nolint:errcheck // read only
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(z)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// TestFileE2E_requestLog (CFG-14 note): a console request-log appender writes one line per
// request, an application one with a query, a 404 and an admin /healthcheck, each as Java's
// access-utc capture writes it but for the time and the duration (and /healthcheck's length:
// apiDifferences in internal/api). Docker mode (appenders: []) writes none.
func TestFileE2E_requestLog(t *testing.T) {
	goroutinesBefore := runtime.NumGoroutine()
	java := map[string]string{}
	raw, err := os.ReadFile("../../internal/api/testdata/requestlog/access-utc.log")
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range strings.Split(string(raw), "\n") {
		for _, req := range []string{`"GET /ping?a=1&b=x%20y HTTP/1.1"`, `"GET /nope HTTP/1.1"`, `"GET /healthcheck HTTP/1.1"`} {
			if strings.Contains(l, req) {
				java[req] = l
			}
		}
	}
	if len(java) != 3 {
		t.Fatalf("access-utc.log lacks a request: %v", java)
	}
	masked := func(l string) string {
		l = regexp.MustCompile(`\[\d\d/[A-Z][a-z]{2}/\d{4}:\d\d:\d\d:\d\d \+0000\]`).ReplaceAllString(l, "[<time>]")
		l = regexp.MustCompile(` \d+$`).ReplaceAllString(l, " <ms>")
		return regexp.MustCompile(`("GET /healthcheck HTTP/1\.1" 200) \d+`).ReplaceAllString(l, "$1 <differs>")
	}
	get := func(target string) {
		t.Helper()
		req, err := http.NewRequest("GET", target, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("User-Agent", "curl/8.7.1") // as the capture's requests
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	access := regexp.MustCompile(`(?m)^127\.0\.0\.1 - - \[.*$`)

	s := startServerFile(t, configFile(t, "  requestLog:\n    appenders:\n      - type: console\n"), nil)
	get(s.app + "/ping?a=1&b=x%20y")
	get(s.app + "/nope")
	get(s.admin + "/healthcheck")
	if code := s.stop(t, 5*time.Second); code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
	got := access.FindAllString(s.out.String(), -1)
	if len(got) != 3 {
		t.Fatalf("%d access lines, want 3:\n%s", len(got), s.out)
	}
	for i, req := range []string{`"GET /ping?a=1&b=x%20y HTTP/1.1"`, `"GET /nope HTTP/1.1"`, `"GET /healthcheck HTTP/1.1"`} {
		if g, j := masked(got[i]), masked(java[req]); g != j {
			t.Errorf("line %d:\n  Go %s\nJava %s", i, g, j)
		}
	}

	d := startServer(t, validEnviron(t))
	get(d.app + "/ping?a=1")
	get(d.admin + "/healthcheck")
	if code := d.stop(t, 5*time.Second); code != 0 {
		t.Errorf("Docker mode: exit code = %d, want 0", code)
	}
	waitGoroutines(t, goroutinesBefore)
	if got := access.FindAllString(d.out.String(), -1); len(got) != 0 {
		t.Errorf("Docker mode wrote access lines: %q", got)
	}
}

// TestDockerE2E_tlsSuites (CFG-15 note): Docker mode's https application connector negotiates
// Java's suites (docker-tls-suites.txt): TLS 1.2 with TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA is
// refused, with TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA256 accepted (the store's key is RSA).
func TestDockerE2E_tlsSuites(t *testing.T) {
	goroutinesBefore := runtime.NumGoroutine()
	raw, err := os.ReadFile(filepath.Join(connectorTestdata, "docker-tls-suites.txt"))
	if err != nil {
		t.Fatal(err)
	}
	section := map[string]string{}
	var name string
	sc := bufio.NewScanner(strings.NewReader(string(raw)))
	for sc.Scan() {
		switch l := sc.Text(); {
		case strings.HasPrefix(l, "["):
			name = l
		case l != "" && !strings.HasPrefix(l, "#"):
			section[l] = name
		}
	}
	const refused, accepted = "TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA", "TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA256"
	if section[refused] != "[only in go-default: Docker mode would stop accepting these]" ||
		section[accepted] != "[only in jetty-default: Docker mode would start accepting these]" {
		t.Fatalf("docker-tls-suites.txt: %s in %q, %s in %q", refused, section[refused], accepted, section[accepted])
	}
	env := append(validEnviron(t),
		"REAPER_SERVER_TLS_ENABLE=true",
		"REAPER_SERVER_TLS_KEYSTORE_PATH="+filepath.Join(tlsTestdata, "keystore.p12"),
		"REAPER_SERVER_TLS_TRUSTSTORE_PATH="+filepath.Join(tlsTestdata, "truststore.p12"),
	)
	s := startServer(t, env)
	handshake := func(suite uint16) error {
		c, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", s.appAddr.String(), &tls.Config{
			InsecureSkipVerify: true, // only the suite matters
			MaxVersion:         tls.VersionTLS12,
			CipherSuites:       []uint16{suite},
		})
		if err != nil {
			return err
		}
		if got := c.ConnectionState().CipherSuite; got != suite {
			err = fmt.Errorf("negotiated %s", tls.CipherSuiteName(got))
		}
		_ = c.Close()
		return err
	}
	if err := handshake(tls.TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA); err == nil {
		t.Errorf("%s was negotiated", refused)
	}
	if err := handshake(tls.TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA256); err != nil {
		t.Errorf("%s: %v", accepted, err)
	}
	if code := s.stop(t, 5*time.Second); code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
	waitGoroutines(t, goroutinesBefore)
}
