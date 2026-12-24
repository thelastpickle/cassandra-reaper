package main

import (
	"crypto/tls"
	"net"
	"net/http"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

const tlsTestdata = "../../internal/management/tlsstore/testdata"

// Every line the server logs, from the first startup warning to the last shutdown line, holds
// exactly one non-empty logger attribute. The startup warns (REAPER_REPAIR_RUN_THREADS), logs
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

	log := s.out.String()
	for _, want := range []string{"REAPER_REPAIR_RUN_THREADS", "level=DEBUG", "http: TLS handshake error", "Reaper stopped"} {
		if !strings.Contains(log, want) {
			t.Errorf("log lacks %q", want)
		}
	}
	var bad []string
	for line := range strings.SplitSeq(strings.TrimSuffix(log, "\n"), "\n") {
		if strings.Count(line, " logger=") != 1 || strings.Contains(line, " logger= ") || strings.HasSuffix(line, " logger=") {
			bad = append(bad, line)
		}
	}
	if len(bad) > 0 {
		t.Errorf("%d of the log lines lack exactly one non-empty logger attribute:\n%s", len(bad), strings.Join(bad, "\n"))
	}
}
