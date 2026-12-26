package logging

import (
	"bufio"
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// requestLogCaptures is the Java captures of the request log (internal/api/testdata/requestlog).
const requestLogCaptures = "../api/testdata/requestlog"

// capturedRequests are the requests of the captures' requests.sh, in order, after run.sh's
// readiness probe: the event Go builds for each, but for its times (taken from each line).
var capturedRequests = []struct {
	name string
	ev   AccessEvent
}{
	{"probe", get("/ping", 200, 5)},
	{"get-query", withQuery(get("/ping", 204, 0), "a=1&b=x%20y")},
	{"get-ua-referer", withHeader(withHeader(withoutUA(get("/ping", 204, 0)), "Referer", "http://example.com/from"), "User-Agent", "test-agent/1.0")},
	{"get-no-headers", withoutUA(get("/ping", 204, 0))},
	{"head", method(get("/ping", 204, 0), "HEAD")},
	{"not-found", get("/nope", 404, 43)},
	{"unauthorized", get("/cluster", 401, 49)},
	{"post-login-bad", method(get("/login", 401, 44), "POST")},
	{"post-login", method(get("/login", 200, 232), "POST")},
	{"logged-in", user(get("/cluster", 200, 2), "admin")},
	{"webui", get("/webui/", 302, 0)},
	{"ipv6", from(get("/ping", 204, 0), "[::1]:50123")},
	{"admin-healthcheck", get("/healthcheck", 200, 170)},
	{"admin-ping", get("/ping", 200, 5)},
	{"https", get("/ping", 204, 0)},
	{"https-h2", get("/ping", 204, 0)},
	{"http10", proto(get("/ping", 204, 0), "HTTP/1.0")},
	{"two-ua", withHeader(withoutUA(get("/ping", 204, 0)), "User-Agent", "a", "b")},
	{"path-as-is", get("/x/../ping", 404, 43)},
	{"empty-query", withQuery(get("/ping", 204, 0), "")},
	{"empty-referer", withHeader(get("/ping", 204, 0), "Referer", "")},
	{"quote-ua", withHeader(withoutUA(get("/ping", 204, 0)), "User-Agent", `say "hi", \ ok`)},
	{"encoded-path", get("/ping%22x", 404, 43)},
	{"absolute-form", withQuery(get("/ping", 204, 0), "q=1")},
	{"post-not-allowed", method(get("/ping", 405, 52), "POST")},
	{"cors-preflight", method(get("/ping", 200, 18), "OPTIONS")},
	{"post-login-viewer", method(get("/login", 200, 225), "POST")},
	{"forbidden", user(method(withQuery(get("/cluster", 403, 45), "seedHost=127.0.0.2"), "POST"), "viewer")},
	{"token-in-query", user(withQuery(get("/cluster", 200, 2), "access_token=<token>"), "admin")},
	{"token-on-open", get("/ping", 204, 0)},
}

func get(path string, status int, bytes int64) AccessEvent {
	return AccessEvent{RemoteAddr: "127.0.0.1:50123", Method: "GET", Path: path, Protocol: "HTTP/1.1",
		Status: status, Bytes: bytes, Header: http.Header{"User-Agent": {"curl/8.7.1"}}}
}

func withQuery(e AccessEvent, q string) AccessEvent { e.Query, e.HasQuery = q, true; return e }
func method(e AccessEvent, m string) AccessEvent    { e.Method = m; return e }
func proto(e AccessEvent, p string) AccessEvent     { e.Protocol = p; return e }
func user(e AccessEvent, u string) AccessEvent      { e.User = u; return e }
func from(e AccessEvent, addr string) AccessEvent   { e.RemoteAddr = addr; return e }

func withHeader(e AccessEvent, name string, values ...string) AccessEvent {
	h := e.Header.Clone()
	h[name] = append(h[name], values...)
	e.Header = h
	return e
}

func withoutUA(e AccessEvent) AccessEvent {
	h := e.Header.Clone()
	delete(h, "User-Agent")
	e.Header = h
	return e
}

// captureLines is the request lines of a capture file: logback's status lines and blank lines
// dropped; for the external case, the message of each org.eclipse.jetty.server.RequestLog line.
func captureLines(t *testing.T, file string) []string {
	t.Helper()
	out := captureFile(t, file)
	if len(out) != len(capturedRequests) {
		t.Fatalf("%s: %d lines, want %d", file, len(out), len(capturedRequests))
	}
	return out
}

// captureFile is the request lines of a capture file.
func captureFile(t *testing.T, file string) []string {
	t.Helper()
	f, err := os.Open(filepath.Join(requestLogCaptures, file))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var out []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		l := sc.Text()
		switch {
		case strings.HasSuffix(file, ".err"):
			const marker = "] org.eclipse.jetty.server.RequestLog - "
			if i := strings.Index(l, marker); i >= 0 {
				out = append(out, strings.TrimSuffix(l[i+len(marker):], " "))
			}
		case l == "" || strings.Contains(l, " |-"):
		default:
			out = append(out, l)
		}
	}
	return out
}

var (
	accessTimes  = regexp.MustCompile(`\[(\d\d/\w{3}/\d{4}:\d\d:\d\d:\d\d [+-]\d{4})\] .* (\d+)$`)
	tokenInQuery = regexp.MustCompile(`access_token=([^ ]+) `)
)

// timed returns e with the times of a captured line: %t is the end of the request for
// logback-access (start for classic), at an arbitrary millisecond of its second; the duration is
// the line's last field, plus 0.4 ms that both formats truncate.
func timed(t *testing.T, e AccessEvent, line string, classic bool) AccessEvent {
	t.Helper()
	m := accessTimes.FindStringSubmatch(line)
	if m == nil {
		t.Fatalf("no time in %q", line)
	}
	at, err := time.Parse("02/Jan/2006:15:04:05 -0700", m[1])
	if err != nil {
		t.Fatal(err)
	}
	ms, _ := strconv.Atoi(m[2])
	d := time.Duration(ms)*time.Millisecond + 400*time.Microsecond
	if classic {
		e.Start = at.Add(123 * time.Millisecond)
		e.End = e.Start.Add(d)
	} else {
		// logback-access subtracts the two times in milliseconds.
		e.End = at.Add(987*time.Millisecond + 100*time.Microsecond)
		e.Start = e.End.Add(-time.Duration(ms) * time.Millisecond)
	}
	if tok := tokenInQuery.FindStringSubmatch(line); tok != nil {
		e.Query = "access_token=" + tok[1]
	}
	return e
}

// requestLogOn builds the request log of rl on a buffer (both console targets).
func requestLogOn(t *testing.T, cfg Config, rl RequestLogConfig) (*slog.Logger, *RequestLog, *bytes.Buffer) {
	t.Helper()
	var out bytes.Buffer
	h, l, closer, err := NewHandlers(cfg, rl, &out, &out)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = closer.Close() })
	return slog.New(h), l, &out
}

func consoleAt(zone string) Appender {
	loc, err := time.LoadLocation(zone)
	if err != nil {
		panic(err)
	}
	return Appender{Type: "console", Threshold: LevelAll, TimeZone: loc, Target: "stdout"}
}

// checkCapture logs every captured request and compares the lines with the capture's.
func checkCapture(t *testing.T, file string, cfg Config, rl RequestLogConfig) {
	t.Helper()
	want := captureLines(t, file)
	_, l, out := requestLogOn(t, cfg, rl)
	classic := rl.Type != RequestLogAccess
	for i, c := range capturedRequests {
		l.Log(context.Background(), timed(t, c.ev, want[i], classic))
		got := strings.TrimSuffix(out.String(), "\n")
		out.Reset()
		if rl.Type == RequestLogExternal {
			got = got[strings.Index(got, "RequestLog: ")+len("RequestLog: "):]
		}
		if got != want[i] {
			t.Errorf("%s:\n got %q\nwant %q", c.name, got, want[i])
		}
	}
}

// Every field of logback-access's line, as LogbackAccessRequestLayout prints it, in the
// appender's zone (access-utc, access-paris, absent, file captures).
func TestAccessLine_logbackAccess(t *testing.T) {
	for file, zone := range map[string]string{"access-utc.log": "UTC", "access-paris.log": "Europe/Paris",
		"absent.log": "UTC", "file.file": "UTC"} {
		t.Run(file, func(t *testing.T) {
			checkCapture(t, file, Config{}, RequestLogConfig{Type: RequestLogAccess, Appenders: []Appender{consoleAt(zone)}})
		})
	}
}

// Every field of the classic line, Jetty's CustomRequestLog with ClassicLogFormat, in the
// factory's zone: the appender's zone and layout do not apply (classic-utc, classic-paris).
func TestAccessLine_classic(t *testing.T) {
	for file, zone := range map[string]string{"classic-utc.log": "UTC", "classic-paris.log": "Europe/Paris"} {
		t.Run(file, func(t *testing.T) {
			loc, _ := time.LoadLocation(zone)
			checkCapture(t, file, Config{}, RequestLogConfig{Type: RequestLogClassic, TimeZone: loc,
				Appenders: []Appender{consoleAt("America/New_York")}})
		})
	}
}

// The external request log is the classic line in UTC, at INFO, on Jetty's logger
// org.eclipse.jetty.server.RequestLog, through the logging block's appenders (external.err).
func TestAccessLine_external(t *testing.T) {
	cfg := Config{Level: slog.LevelInfo, Appenders: []Appender{{Type: "console", Threshold: LevelAll,
		LogFormat: "%-6level %logger: %msg", TimeZone: time.UTC, Target: "stdout"}}}
	checkCapture(t, "external.err", cfg, RequestLogConfig{Type: RequestLogExternal})

	// Its logger's level applies: org.eclipse.jetty at WARN silences it.
	cfg.Loggers = []LoggerConfig{{Name: "org.eclipse.jetty", Level: slog.LevelWarn, Additive: true}}
	_, l, out := requestLogOn(t, cfg, RequestLogConfig{Type: RequestLogExternal})
	l.Log(context.Background(), get("/ping", 200, 5))
	if out.Len() != 0 {
		t.Errorf("WARN: %q", out.String())
	}
}

func TestRequestLog_disabled(t *testing.T) {
	for _, rl := range []RequestLogConfig{{}, {Type: RequestLogAccess}, {Type: RequestLogClassic, Appenders: []Appender{}}} {
		_, l, _ := requestLogOn(t, Config{}, rl)
		if l != nil {
			t.Errorf("%+v: a request log", rl)
		}
		l.Log(context.Background(), get("/ping", 200, 5)) // a nil request log writes nothing
	}
}

// A uri filter drops a request whose path (without the query) is one of its URIs (filter.log).
func TestRequestLog_uriFilter(t *testing.T) {
	a := consoleAt("UTC")
	a.DenyURIs = []string{"/ping", "/nope?x", "/webui"}
	_, l, out := requestLogOn(t, Config{}, RequestLogConfig{Type: RequestLogAccess, Appenders: []Appender{a}})
	// Go keeps the requests whose lines the capture holds, in order.
	requestOf := regexp.MustCompile(`"[A-Z]+ \S* HTTP/[\d.]+" \d+`)
	all := captureLines(t, "access-utc.log")
	var kept, java []string
	for i, c := range capturedRequests {
		l.Log(context.Background(), c.ev)
		if out.Len() > 0 {
			kept = append(kept, tokenInQuery.ReplaceAllString(requestOf.FindString(all[i]), "access_token=<token> "))
		}
		out.Reset()
	}
	for _, l := range captureFile(t, "filter.log") {
		java = append(java, tokenInQuery.ReplaceAllString(requestOf.FindString(l), "access_token=<token> "))
	}
	if strings.Join(java, "\n") != strings.Join(kept, "\n") {
		t.Errorf("Java kept\n%s\nGo kept\n%s", strings.Join(java, "\n"), strings.Join(kept, "\n"))
	}
}

// A threshold does not apply to access events (Dropwizard's NullLevelFilterFactory: threshold.log).
func TestRequestLog_threshold(t *testing.T) {
	a := consoleAt("UTC")
	a.Threshold = LevelOff
	_, l, out := requestLogOn(t, Config{}, RequestLogConfig{Type: RequestLogAccess, Appenders: []Appender{a}})
	l.Log(context.Background(), get("/ping", 200, 5))
	if out.Len() == 0 {
		t.Error("nothing written")
	}
}

// Each appender of the request log writes each line; lines of concurrent requests never tear.
func TestRequestLog_concurrent(t *testing.T) {
	dir := t.TempDir()
	file := Appender{Type: "file", TimeZone: time.UTC, File: &FileAppender{CurrentLogFilename: filepath.Join(dir, "access.log")}}
	_, l, out := requestLogOn(t, Config{}, RequestLogConfig{Type: RequestLogAccess, Appenders: []Appender{consoleAt("UTC"), file}})
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				l.Log(context.Background(), get("/ping/"+strconv.Itoa(i), 200, 5))
			}
		}()
	}
	wg.Wait()
	line := regexp.MustCompile(`^127\.0\.0\.1 - - \[01/Jan/0001:00:00:00 \+0000\] "GET /ping/\d+ HTTP/1\.1" 200 5 "-" "curl/8\.7\.1" 0$`)
	disk, err := os.ReadFile(file.File.CurrentLogFilename)
	if err != nil {
		t.Fatal(err)
	}
	for name, b := range map[string][]byte{"console": out.Bytes(), "file": disk} {
		ls := strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
		if len(ls) != 1000 {
			t.Errorf("%s: %d lines", name, len(ls))
		}
		for _, s := range ls {
			if !line.MatchString(s) {
				t.Fatalf("%s: torn line %q", name, s)
			}
		}
	}
}

// The client address as Jetty prints it: IPv6 in full, in brackets; an IPv4-mapped address as
// IPv4; an address that is no IP as it is.
func TestClientHost(t *testing.T) {
	for addr, want := range map[string]string{
		"127.0.0.1:1":         "127.0.0.1",
		"[::1]:1":             "[0:0:0:0:0:0:0:1]",
		"[2001:db8::a:0]:1":   "[2001:db8:0:0:0:0:a:0]",
		"[::ffff:10.0.0.1]:1": "10.0.0.1",
		"[fe80::1%en0]:1":     "[fe80:0:0:0:0:0:0:1%en0]",
		"pipe":                "pipe",
		"":                    "",
	} {
		if got := clientHost(addr); got != want {
			t.Errorf("%q: %q, want %q", addr, got, want)
		}
	}
}

// Jetty's quoting: in a quoted field, nothing for empty, '"' and '\' escaped; unquoted, '-' for
// empty, and a value holding '"', '\' or ',' in quotes.
func TestJettyAppend(t *testing.T) {
	for _, c := range []struct {
		s      string
		quoted bool
		want   string
	}{
		{"", true, ""}, {"", false, "-"}, {"a b", true, "a b"}, {"a b", false, "a b"},
		{`a"b\c`, true, `a\"b\\c`}, {`a"b`, false, `"a\"b"`}, {"a,b", false, `"a,b"`}, {"a,b", true, "a,b"},
	} {
		if got := string(jettyAppend(nil, c.s, c.quoted)); got != c.want {
			t.Errorf("%q quoted=%v: %q, want %q", c.s, c.quoted, got, c.want)
		}
	}
}

// A request log file appender writes its file, and rolls it as CFG-13's file appender does.
func TestRequestLog_file(t *testing.T) {
	dir := t.TempDir()
	f := &FileAppender{CurrentLogFilename: filepath.Join(dir, "access.log"), Archive: true,
		ArchivedLogFilenamePattern: filepath.Join(dir, "access-%i.log"), ArchivedFileCount: 3, MaxFileSize: 1024}
	_, l, _ := requestLogOn(t, Config{}, RequestLogConfig{Type: RequestLogAccess,
		Appenders: []Appender{{Type: "file", TimeZone: time.UTC, File: f}}})
	for range 30 {
		l.Log(context.Background(), get("/ping", 200, 5)) // 81 bytes a line
	}
	for _, name := range []string{"access.log", "access-1.log"} {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.HasPrefix(b, []byte(`127.0.0.1 - - [01/Jan/0001:00:00:00 +0000] "GET /ping HTTP/1.1" 200 5 "-" "curl/8.7.1" 0`+"\n")) {
			t.Errorf("%s: %q", name, b)
		}
	}
}

// A request log file appender on the file of an application appender shares its sink (one
// lock, one rollover); with other settings, it is refused at its path.
func TestRequestLog_sharedFile(t *testing.T) {
	dir := t.TempDir()
	f := FileAppender{CurrentLogFilename: filepath.Join(dir, "reaper.log")}
	app := Appender{Type: "file", Threshold: LevelAll, LogFormat: "%msg%n", TimeZone: time.UTC, File: &f}
	cfg := Config{Level: slog.LevelInfo, Appenders: []Appender{app}}
	rlFile := f
	rlFile.CurrentLogFilename = filepath.Join(dir, ".", "reaper.log")
	var out bytes.Buffer
	h, l, closer, err := NewHandlers(cfg, RequestLogConfig{Type: RequestLogAccess,
		Appenders: []Appender{{Type: "file", TimeZone: time.UTC, File: &rlFile}}}, &out, &out)
	if err != nil {
		t.Fatal(err)
	}
	slog.New(h).Info("app")
	l.Log(context.Background(), get("/ping", 200, 5))
	slog.New(h).Info("app again")
	if err := closer.Close(); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(f.CurrentLogFilename)
	want := "app\n" + `127.0.0.1 - - [01/Jan/0001:00:00:00 +0000] "GET /ping HTTP/1.1" 200 5 "-" "curl/8.7.1" 0` + "\napp again\n"
	if string(b) != want {
		t.Errorf("file: %q, want %q", b, want)
	}

	other := rlFile
	other.ArchivedFileCount = 9
	_, l, closer, err = NewHandlers(cfg, RequestLogConfig{Type: RequestLogAccess,
		Appenders: []Appender{consoleAt("UTC"), {Type: "file", TimeZone: time.UTC, File: &other}}}, &out, &out)
	if err == nil || l != nil || closer != nil ||
		err.Error() != "server.requestLog.appenders.[1]: writes the file of logging.appenders.[0] with other settings: give each file one set of settings" {
		t.Errorf("other settings: %v", err)
	}
}

// When the request log is on (logback-access or classic), the logger http.request is not
// additive, as LogbackAccessRequestLogFactory.build makes it, and keeps its level; off, or
// external, nothing changes.
func TestHandler_nonAdditive(t *testing.T) {
	root := Appender{Type: "console", Threshold: LevelAll, LogFormat: "R %logger %msg%n", TimeZone: time.UTC, Target: "stdout"}
	own := root
	own.LogFormat = "O %logger %msg%n"
	// The access lines go to stderr, apart.
	on := RequestLogConfig{Type: RequestLogAccess, Appenders: []Appender{{Type: "console", Target: "stderr", TimeZone: time.UTC}}}
	classic := RequestLogConfig{Type: RequestLogClassic, Appenders: on.Appenders}
	atInfo := Config{Level: slog.LevelInfo, Appenders: []Appender{root}}
	for _, c := range []struct {
		name string
		cfg  Config
		rl   RequestLogConfig
		want string
	}{
		{"off", atInfo, RequestLogConfig{}, "R http.request info | R http.request.sub sub | R http http info | R other other"},
		{"external", atInfo, RequestLogConfig{Type: RequestLogExternal}, "R http.request info | R http.request.sub sub | R http http info | R other other"},
		{"on", atInfo, on, "R http http info | R other other"},
		{"classic", atInfo, classic, "R http http info | R other other"},
		{"own appenders", Config{Level: slog.LevelInfo, Appenders: []Appender{root}, Loggers: []LoggerConfig{
			{Name: RequestLogger, Level: slog.LevelDebug, Additive: true, Appenders: []Appender{own}}}}, on,
			"O http.request debug | O http.request info | O http.request.sub sub | R http http info | R other other"},
		// http.request inherits http's INFO and stops at itself: neither http's appenders nor
		// root's get its records.
		{"inherited level", Config{Level: slog.LevelWarn, Appenders: []Appender{root}, Loggers: []LoggerConfig{
			{Name: "http", Level: slog.LevelInfo, Additive: true, Appenders: []Appender{own}}}}, on, "O http http info | R http http info"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var out, errOut bytes.Buffer
			h, _, closer, err := NewHandlers(c.cfg, c.rl, &out, &errOut)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = closer.Close() }()
			log := slog.New(h)
			named := Named(log, RequestLogger)
			named.Debug("debug")
			named.Info("info")
			Named(log, RequestLogger+".sub").Info("sub")
			Named(log, "http").Info("http info")
			Named(log, "other").Info("other")
			got := strings.ReplaceAll(strings.TrimSuffix(out.String(), "\n"), "\n", " | ")
			if got != c.want {
				t.Errorf("got  %q\nwant %q", got, c.want)
			}
		})
	}
}
