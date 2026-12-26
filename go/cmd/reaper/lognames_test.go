package main

import (
	"crypto/tls"
	"net"
	"net/http"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"
)

const tlsTestdata = "../../internal/management/tlsstore/testdata"

// Every record the server logs, from the first startup warning to the last shutdown line, holds
// exactly one logger name. The startup warns (REAPER_REPAIR_RUN_THREADS), logs
// at DEBUG, serves HTTPS on the app port, gets a plain-text write there (net/http's error log)
// and stops.
func TestServer_everyRecordNamed(t *testing.T) {
	goroutinesBefore := runtime.NumGoroutine()
	env := append(validEnviron(t),
		"REAPER_REPAIR_RUN_THREADS=7",
		"REAPER_LOGGING_ROOT_LEVEL=DEBUG",
		"REAPER_LOGGING_APPENDERS_CONSOLE_THRESHOLD=DEBUG",
		"REAPER_SERVER_TLS_ENABLE=true",
		"REAPER_SERVER_TLS_KEYSTORE_PATH="+filepath.Join(tlsTestdata, "keystore.p12"),
		"REAPER_SERVER_TLS_TRUSTSTORE_PATH="+filepath.Join(tlsTestdata, "truststore.p12"),
	)
	s := startServer(t, env)
	app := "https://" + strings.TrimPrefix(s.app, "http://")
	tlsClient := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
		DisableKeepAlives: true,
		TLSClientConfig:   &tls.Config{InsecureSkipVerify: true}, // test server, self-signed
	}}
	get := func(c *http.Client, method, url string) {
		t.Helper()
		req, err := http.NewRequest(method, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := c.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, url, err)
		}
		_ = resp.Body.Close()
	}
	get(tlsClient, "GET", app+"/ping")
	get(client, "GET", s.admin+"/healthcheck")
	get(client, "GET", s.admin+"/prometheusMetrics")
	get(tlsClient, "POST", app+"/cluster?seedHost="+seed)
	get(tlsClient, "POST", app+"/login?username=nobody&password=x")
	get(tlsClient, "GET", app+"/repair_run/7d5d3c30-0000-11ee-0000-000000000000")

	conn, err := net.DialTimeout("tcp", strings.TrimPrefix(s.app, "http://"), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = conn.Write([]byte("GARBAGE\r\n\r\n"))
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, _ = conn.Read(make([]byte, 512))
	_ = conn.Close()
	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(s.out.String(), "http: TLS handshake error") && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	if code := s.stop(t, 5*time.Second); code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
	waitGoroutines(t, goroutinesBefore)

	// CFG-15 (decided change 1): Docker mode prints the image's pattern,
	// "%-6level [%d] [%t] %logger{5} - %msg %n": each record starts with its level, and %logger
	// prints the name (logback's ROOT when there is none). A message or an error may continue on
	// lines of their own, which start with no level.
	log := s.out.String()
	for _, want := range []string{"var=REAPER_REPAIR_RUN_THREADS ", "\nDEBUG  [", "http: TLS handshake error", "Reaper stopped"} {
		if !strings.Contains(log, want) {
			t.Errorf("log lacks %q", want)
		}
	}
	record := regexp.MustCompile(`^(TRACE|DEBUG|INFO|WARN|ERROR) +\[[^]]+\] \[main\] (\S+) - `)
	var bad []string
	records := 0
	for line := range strings.SplitSeq(strings.TrimSuffix(log, "\n"), "\n") {
		m := record.FindStringSubmatch(line)
		if m == nil {
			continue // a continuation line
		}
		records++
		if m[2] == "ROOT" || strings.Contains(line, " logger=") {
			bad = append(bad, line)
		}
	}
	if records < 20 {
		t.Errorf("only %d records in the log:\n%s", records, log)
	}
	if len(bad) > 0 {
		t.Errorf("%d of the records lack exactly one logger name:\n%s", len(bad), strings.Join(bad, "\n"))
	}
}
