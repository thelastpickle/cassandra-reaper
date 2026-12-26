package api

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/auth"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// requestLogTestdata holds the Java captures of the request log (CFG-14).
const requestLogTestdata = "testdata/requestlog"

// lockedBuffer is a bytes.Buffer the request log writes while the test reads it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// next returns the next line without its newline, "" for none. The line is written before the
// client has the whole response: net/http sends its end once the handler chain has returned.
func (b *lockedBuffer) next() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	line, err := b.buf.ReadString('\n')
	if err != nil {
		b.buf.Reset()
		b.buf.WriteString(line)
		return ""
	}
	return strings.TrimSuffix(line, "\n")
}

// requestLogEnv is a running server configured from a capture's YAML, its request log on out.
type requestLogEnv struct {
	server      *Server
	out         *lockedBuffer
	app, admin  string // host:port
	https, ipv6 string // "" when the host has no IPv6 loopback
}

// newRequestLogEnv loads testdata/requestlog/<name>.yaml (its access control and request log),
// on ports chosen by the system: an http and an https application connector on 127.0.0.1, an
// http one on [::1] when the host has it, an http admin connector on 127.0.0.1.
func newRequestLogEnv(t *testing.T, name string, edits ...func(*config.Config)) *requestLogEnv {
	t.Helper()
	src, err := os.ReadFile(filepath.Join(requestLogTestdata, name+".yaml"))
	if err != nil {
		t.Fatal(err)
	}
	root, err := yamldoc.Parse(src)
	if err != nil {
		t.Fatal(err)
	}
	cfg, _, err := config.FromYAML(root)
	if err != nil {
		t.Fatal(err)
	}
	https := cfg.Server.ApplicationConnectors[1]
	https.Port = 0
	https.HTTPS.KeyStorePath = filepath.Join(requestLogTestdata, https.HTTPS.KeyStorePath)
	apps := []config.Connector{{Type: "http", BindHost: "127.0.0.1"}, https}
	if ln, err := net.Listen("tcp", "[::1]:0"); err == nil {
		_ = ln.Close()
		apps = append(apps, config.Connector{Type: "http", BindHost: "::1"})
	}
	cfg.Server.ApplicationConnectors = apps
	cfg.Server.AdminConnectors = []config.Connector{{Type: "http", BindHost: "127.0.0.1"}}
	for _, edit := range edits {
		edit(cfg)
	}
	a, err := auth.New(cfg.AccessControl, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	out := &lockedBuffer{}
	_, rl, closer, err := logging.NewHandlers(logging.Config{}, cfg.Server.RequestLog, out, out)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = closer.Close() })
	e := newResourceServer(t, func(o *Options) {
		o.Config.Server = cfg.Server
		o.Auth = a
		o.RequestLog = rl
	})
	startServer(t, e.server)
	env := &requestLogEnv{server: e.server, out: out, app: e.server.AppAddrs()[0].String(),
		https: e.server.AppAddrs()[1].String(), admin: e.server.AdminAddrs()[0].String()}
	if len(apps) == 3 {
		env.ipv6 = e.server.AppAddrs()[2].String()
	}
	return env
}

// raw sends one request over conn, as curl writes it (Host, User-Agent and Accept unless the
// headers say otherwise; "User-Agent:" alone sends none), closes conn and returns the body.
func raw(t *testing.T, conn net.Conn, method, target, proto string, headers []string, body string) []byte {
	t.Helper()
	defer func() { _ = conn.Close() }()
	host := conn.RemoteAddr().String()
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s %s\r\nHost: %s\r\n", method, target, proto, host)
	ua, accept := true, true
	for _, h := range headers {
		if strings.HasPrefix(h, "User-Agent:") {
			ua = false
		}
		if strings.HasPrefix(h, "Accept:") {
			accept = false
		}
		if h != "User-Agent:" {
			b.WriteString(h + "\r\n")
		}
	}
	if ua {
		b.WriteString("User-Agent: curl/8.7.1\r\n")
	}
	if accept {
		b.WriteString("Accept: */*\r\n")
	}
	if body != "" {
		fmt.Fprintf(&b, "Content-Length: %d\r\nContent-Type: application/x-www-form-urlencoded\r\n", len(body))
	}
	b.WriteString("\r\n" + body)
	if _, err := io.WriteString(conn, b.String()); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: method})
	if err != nil {
		t.Fatalf("%s %s: %v", method, target, err)
	}
	b2, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return b2
}

func (e *requestLogEnv) dial(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// dialTLS offers h2 and http/1.1, as curl --http2 does: the server must not take h2, as Jetty
// without h2 configured does not (the https-h2 capture: HTTP/1.1).
func (e *requestLogEnv) dialTLS(t *testing.T) net.Conn {
	t.Helper()
	c, err := tls.Dial("tcp", e.https, &tls.Config{InsecureSkipVerify: true, NextProtos: []string{"h2", "http/1.1"}})
	if err != nil {
		t.Fatal(err)
	}
	if p := c.ConnectionState().NegotiatedProtocol; p == "h2" {
		t.Errorf("negotiated %q", p)
	}
	return c
}

// lineFields drops what differs between two runs of a request: %t, the duration, a token.
var (
	lineTime  = regexp.MustCompile(`\[\d\d/\w{3}/\d{4}:\d\d:\d\d:\d\d [+-]\d{4}\]`)
	lineEnd   = regexp.MustCompile(` \d+$`)
	lineToken = regexp.MustCompile(`access_token=[^ ]+`)
)

func normalized(line string) string {
	line = lineTime.ReplaceAllString(line, "[T]")
	line = lineToken.ReplaceAllString(line, "access_token=<token>")
	return lineEnd.ReplaceAllString(line, " <ms>")
}

// javaLines is a capture's request lines, logback's status lines dropped.
func javaLines(t *testing.T, file string) []string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(requestLogTestdata, file))
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for l := range strings.SplitSeq(string(b), "\n") {
		if l != "" && !strings.Contains(l, " |-") {
			out = append(out, l)
		}
	}
	return out
}

// replayRequests makes requests.sh's requests (after run.sh's probe) and returns the line the
// server logs for each.
func replayRequests(t *testing.T, e *requestLogEnv) []string {
	t.Helper()
	var lines []string
	do := func(conn net.Conn, method, target, proto string, headers []string, body string) []byte {
		t.Helper()
		b := raw(t, conn, method, target, proto, headers, body)
		lines = append(lines, e.out.next())
		return b
	}
	app := func() net.Conn { return e.dial(t, e.app) }
	token := func(user string) string {
		var lr struct{ Token string }
		if err := json.Unmarshal(do(app(), "POST", "/login", "HTTP/1.1", nil, "username="+user+"&password=secret"), &lr); err != nil {
			t.Fatal(err)
		}
		return lr.Token
	}
	g := func(target string, headers ...string) { do(app(), "GET", target, "HTTP/1.1", headers, "") }
	do(e.dial(t, e.admin), "GET", "/ping", "HTTP/1.1", nil, "") // run.sh's probe
	g("/ping?a=1&b=x%20y")
	g("/ping", "Referer: http://example.com/from", "User-Agent: test-agent/1.0")
	g("/ping", "User-Agent:")
	do(app(), "HEAD", "/ping", "HTTP/1.1", nil, "")
	g("/nope")
	g("/cluster")
	do(app(), "POST", "/login", "HTTP/1.1", nil, "username=admin&password=wrong")
	admin := token("admin")
	g("/cluster", "Authorization: Bearer "+admin)
	g("/webui/")
	if e.ipv6 != "" {
		do(e.dial(t, e.ipv6), "GET", "/ping", "HTTP/1.1", nil, "")
	} else {
		lines = append(lines, "<no IPv6>")
	}
	do(e.dial(t, e.admin), "GET", "/healthcheck", "HTTP/1.1", nil, "")
	do(e.dial(t, e.admin), "GET", "/ping", "HTTP/1.1", nil, "")
	do(e.dialTLS(t), "GET", "/ping", "HTTP/1.1", nil, "")
	do(e.dialTLS(t), "GET", "/ping", "HTTP/1.1", nil, "")
	do(app(), "GET", "/ping", "HTTP/1.0", nil, "")
	g("/ping", "User-Agent: a", "User-Agent: b")
	g("/x/../ping")
	g("/ping?")
	g("/ping", "Referer:")
	g("/ping", `User-Agent: say "hi", \ ok`)
	g("/ping%22x")
	g("http://" + e.app + "/ping?q=1")
	do(app(), "POST", "/ping", "HTTP/1.1", nil, "x=1")
	do(app(), "OPTIONS", "/ping", "HTTP/1.1", []string{"Origin: http://example.com", "Access-Control-Request-Method: GET"}, "")
	viewer := token("viewer")
	do(app(), "POST", "/cluster?seedHost=127.0.0.2", "HTTP/1.1", []string{"Authorization: Bearer " + viewer}, "")
	g("/cluster?access_token=" + admin)
	g("/ping", "Authorization: Bearer "+admin)
	return lines
}

// apiDifferences are the requests Go answers otherwise than Java, outside the request log: their
// status and bytes (the regexp's match after its group) are not compared.
//   - /healthcheck: its timestamps print the JVM's zone, +01:00 in the captures (Europe/Paris), Z
//     in Go's UTC: 10 bytes fewer.
//   - /x/../ping: Go's ServeMux redirects to the clean path (307), Jetty answers 404.
var apiDifferences = map[string]*regexp.Regexp{
	` /healthcheck HTTP/1.1" 200`: regexp.MustCompile(`("(?:GET|HEAD) /healthcheck HTTP/1\.1" 200) \d+`),
	`"GET /x/../ping HTTP/1.1"`:   regexp.MustCompile(`("GET /x/\.\./ping HTTP/1\.1") \d+ \d+`),
}

// compareLines compares Go's lines with Java's, but for the times and apiDifferences. A
// "<no IPv6>" line is skipped.
func compareLines(t *testing.T, got, java []string) {
	t.Helper()
	for i := range java {
		if got[i] == "<no IPv6>" {
			continue
		}
		g, j := normalized(got[i]), normalized(java[i])
		for request, re := range apiDifferences {
			if strings.Contains(j, request) {
				g, j = re.ReplaceAllString(g, "$1 <differs>"), re.ReplaceAllString(j, "$1 <differs>")
			}
		}
		if g != j {
			t.Errorf("line %d:\n  Go %s\nJava %s", i, g, j)
		}
	}
}

// One line per request of every connector, as Java writes it: every field but the time and
// the duration, which TestAccessLine_* in internal/logging check with a fixed clock (the
// access-utc and classic-utc captures).
func TestRequestLog_captures(t *testing.T) {
	for _, name := range []string{"access-utc", "classic-utc", "absent", "filter"} {
		t.Run(name, func(t *testing.T) {
			e := newRequestLogEnv(t, name)
			got := replayRequests(t, e)
			java := javaLines(t, name+".log")
			if name == "filter" { // the dropped requests log nothing: compare what is written
				var kept []string
				for _, l := range got {
					if l != "" {
						kept = append(kept, l)
					}
				}
				got = kept
			}
			if len(got) != len(java) {
				t.Fatalf("%d lines, Java %d:\n%s", len(got), len(java), strings.Join(got, "\n"))
			}
			compareLines(t, got, java)
		})
	}
}

// requestLogOf builds the request log of rl on out.
func requestLogOf(t *testing.T, rl logging.RequestLogConfig, out io.Writer) *logging.RequestLog {
	t.Helper()
	_, l, closer, err := logging.NewHandlers(logging.Config{}, rl, out, out)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = closer.Close() })
	return l
}

var accessConsole = logging.RequestLogConfig{Type: logging.RequestLogAccess, Appenders: []logging.Appender{
	{Type: "console", Threshold: logging.LevelAll, Target: "stdout"}}}

// The request's times are the clock's, before and after the chain: %t is the end,
// %D the milliseconds between them.
func TestRequestLog_clock(t *testing.T) {
	var out bytes.Buffer
	rl := requestLogOf(t, accessConsole, &out)
	clock := &stepClock{now: time.Date(2026, 12, 25, 20, 54, 15, 900_000_000, time.UTC), step: 1234 * time.Millisecond}
	h := loggingMiddleware(slog.New(slog.DiscardHandler), accessLog{log: rl, clock: clock}, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeText(w, http.StatusTeapot, "text/plain", "abc")
	}))
	r := httptest.NewRequest(http.MethodGet, "/a%2Fb?x=1", nil)
	r.RemoteAddr = "[::1]:5000"
	r.Header.Set("Referer", "r")
	serve(h, r)
	want := `[0:0:0:0:0:0:0:1] - - [25/Dec/2026:20:54:18 +0000] "GET /a%2Fb?x=1 HTTP/1.1" 418 3 "r" "-" 1234` + "\n"
	if out.String() != want {
		t.Errorf("got  %q\nwant %q", out.String(), want)
	}
}

// What a handler that panics, streams or serves a range answers is what the line holds.
func TestRequestLog_statusAndBytes(t *testing.T) {
	var out bytes.Buffer
	rl := requestLogOf(t, accessConsole, &out)
	content := strings.Repeat("0123456789", 10)
	for _, c := range []struct {
		name   string
		h      http.HandlerFunc
		method string
		header string
		admin  bool
		want   string
	}{
		{"panic", func(http.ResponseWriter, *http.Request) { panic("boom") }, "GET", "", false, `" 500 110 `}, // internalErrorBody
		{"panic after a write", func(w http.ResponseWriter, _ *http.Request) {
			writeText(w, http.StatusOK, "text/plain", "partial")
			panic("late")
		}, "GET", "", false, `" 200 7 `},
		{"stream", func(w http.ResponseWriter, _ *http.Request) {
			for range 3 {
				_, _ = io.WriteString(w, "chunk")
				_ = http.NewResponseController(w).Flush()
			}
		}, "GET", "", false, `" 200 15 `},
		{"range", func(w http.ResponseWriter, r *http.Request) {
			http.ServeContent(w, r, "x.txt", time.Time{}, strings.NewReader(content))
		}, "GET", "bytes=10-19", false, `" 206 10 `},
		{"no write", func(http.ResponseWriter, *http.Request) {}, "GET", "", false, `" 200 0 `},
		{"HEAD, application", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, content) }, "HEAD", "", false, `" 200 0 `},
		{"HEAD, admin", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, content) }, "HEAD", "", true, `" 200 100 `},
	} {
		h := loggingMiddleware(slog.New(slog.DiscardHandler), accessLog{log: rl, admin: c.admin},
			recoverMiddleware(slog.New(slog.DiscardHandler), c.h))
		srv := httptest.NewServer(h)
		req, _ := http.NewRequest(c.method, srv.URL+"/x", nil)
		if c.header != "" {
			req.Header.Set("Range", c.header)
		}
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		srv.Close()
		if !strings.Contains(out.String(), c.want) {
			t.Errorf("%s: %q, want %q", c.name, out.String(), c.want)
		}
		out.Reset()
	}
}

// appenders: [] (the image's) writes nothing (the empty capture).
func TestRequestLog_empty(t *testing.T) {
	e := newRequestLogEnv(t, "empty")
	if e.server == nil {
		t.Fatal("no server")
	}
	raw(t, e.dial(t, e.app), "GET", "/ping", "HTTP/1.1", nil, "")
	raw(t, e.dial(t, e.admin), "GET", "/ping", "HTTP/1.1", nil, "")
	if l := e.out.next(); l != "" || len(javaLines(t, "empty.log")) != 0 {
		t.Errorf("a line: %q", l)
	}
}

// The Go-only "HTTP request" debug line is logged on http.request: it reaches root's appenders
// when the request log is off, only http.request's own when it is on.
func TestRequestLog_debugLine(t *testing.T) {
	root := logging.Appender{Type: "console", Threshold: logging.LevelAll, LogFormat: "%-5level %logger: %msg%n", TimeZone: time.UTC, Target: "stdout"}
	own := root
	own.LogFormat = "own %logger: %msg%n"
	for _, c := range []struct {
		name string
		cfg  logging.Config
		rl   logging.RequestLogConfig
		want string
	}{
		{"off", logging.Config{Level: slog.LevelDebug, Appenders: []logging.Appender{root}}, logging.RequestLogConfig{},
			"DEBUG http.request: HTTP request method=GET path=/ping status=200 bytes=5 duration="},
		{"on", logging.Config{Level: slog.LevelDebug, Appenders: []logging.Appender{root}}, accessConsole, ""},
		{"on, own appenders", logging.Config{Level: slog.LevelInfo, Appenders: []logging.Appender{root}, Loggers: []logging.LoggerConfig{
			{Name: "http.request", Level: slog.LevelDebug, Additive: true, Appenders: []logging.Appender{own}}}}, accessConsole,
			"own http.request: HTTP request method=GET path=/ping status=200 bytes=5 duration="},
	} {
		// The logging block on appOut; the access lines go to stderr, out.
		var appOut, out bytes.Buffer
		rl := c.rl
		rl.Appenders = slices.Clone(rl.Appenders)
		for i := range rl.Appenders {
			rl.Appenders[i].Target = "stderr"
		}
		h, rl2, closer, err := logging.NewHandlers(c.cfg, rl, &appOut, &out)
		if err != nil {
			t.Fatal(err)
		}
		s, err := New(Options{Config: testConfig(), Storage: newTestStorage(t), Logger: slog.New(h), RequestLog: rl2})
		if err != nil {
			t.Fatal(err)
		}
		serve(s.AdminHandler(), httptest.NewRequest(http.MethodGet, "/ping", nil))
		_ = closer.Close()
		if got := appOut.String(); (c.want == "") != (got == "") || !strings.HasPrefix(got, c.want) {
			t.Errorf("%s: %q, want %q", c.name, appOut.String(), c.want)
		}
		if (rl2 != nil) != (out.Len() > 0) {
			t.Errorf("%s: request log %q", c.name, out.String())
		}
	}
}

// HEAD counts no bytes on the application connectors (Jersey writes no body) and the body's on
// the admin ones (the requests-head captures).
func TestRequestLog_head(t *testing.T) {
	for _, name := range []string{"access-utc", "classic-utc"} {
		t.Run(name, func(t *testing.T) {
			e := newRequestLogEnv(t, name)
			var lr struct{ Token string }
			if err := json.Unmarshal(raw(t, e.dial(t, e.app), "POST", "/login", "HTTP/1.1", nil, "username=admin&password=secret"), &lr); err != nil {
				t.Fatal(err)
			}
			got := []string{e.out.next()}
			for _, r := range []struct{ addr, method, target string }{
				{e.app, "GET", "/cluster"}, {e.app, "HEAD", "/cluster"}, {e.admin, "GET", "/healthcheck"}, {e.admin, "HEAD", "/healthcheck"},
			} {
				raw(t, e.dial(t, r.addr), r.method, r.target, "HTTP/1.1", []string{"Authorization: Bearer " + lr.Token}, "")
				got = append(got, e.out.next())
			}
			java := javaLines(t, "requests-head-"+name+".log")[1:6] // after the probe
			compareLines(t, got, java)
			if !strings.Contains(got[4], `"HEAD /healthcheck HTTP/1.1" 200 160 `) { // what GET answers
				t.Errorf("HEAD on admin: %s", got[4])
			}
		})
	}
}

// Concurrent requests on both chains each get one whole line.
func TestRequestLog_concurrent(t *testing.T) {
	e := newRequestLogEnv(t, "access-utc")
	var wg sync.WaitGroup
	for i := range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			addr := e.app
			if i%2 == 1 {
				addr = e.admin
			}
			for range 5 {
				raw(t, e.dial(t, addr), "GET", "/ping", "HTTP/1.1", nil, "")
			}
		}()
	}
	wg.Wait()
	line := regexp.MustCompile(`^127\.0\.0\.1 - - \[[^]]+\] "GET /ping HTTP/1\.1" 20[04] [05] "-" "curl/8\.7\.1" \d+$`)
	n := 0
	for l := e.out.next(); l != ""; l = e.out.next() {
		n++
		if !line.MatchString(l) {
			t.Errorf("line %q", l)
		}
	}
	if n != 200 {
		t.Errorf("%d lines", n)
	}
}

// The acceptance criterion: a request log file appender writes one line per request, as Java's
// (the file capture's file.file), and the log closer closes it.
func TestRequestLog_fileAppender(t *testing.T) {
	file := filepath.Join(t.TempDir(), "access.log")
	e := newRequestLogEnv(t, "file", func(c *config.Config) {
		c.Server.RequestLog.Appenders[0].File.CurrentLogFilename = file
	})
	got := replayRequests(t, e)
	for _, l := range got {
		if l != "" && l != "<no IPv6>" {
			t.Fatalf("a console line: %q", l)
		}
	}
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
	java := javaLines(t, "file.file")
	if e.ipv6 == "" {
		java = slices.Delete(java, 11, 12)
	}
	if len(lines) != len(java) {
		t.Fatalf("%d lines, Java %d", len(lines), len(java))
	}
	compareLines(t, lines, java)
}
