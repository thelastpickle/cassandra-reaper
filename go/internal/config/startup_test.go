package config

import (
	"bytes"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

func environOf(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k, v := range m {
		out = append(out, k+"="+v)
	}
	return out
}

func TestStartup_imageDefaultsClean(t *testing.T) {
	env := dockerfileEnv(t)
	env["REAPER_HTTP_MANAGEMENT_ENABLE"] = "true"
	env["REAPER_MEMORY_STORAGE_DIRECTORY"] = t.TempDir()
	var buf bytes.Buffer
	cfg, log, _, _, err := Startup(StartupOptions{}, environOf(env), &buf)
	if err != nil {
		t.Fatalf("Startup: %v", err)
	}
	if cfg == nil || log == nil {
		t.Fatalf("Startup returned cfg=%v log=%v", cfg, log)
	}
	if buf.Len() != 0 {
		t.Errorf("log output = %q, want none", buf.String())
	}
}

// The closer of the log files: env mode has only the console, which it never closes.
func TestStartup_returnsCloser(t *testing.T) {
	env := map[string]string{"REAPER_HTTP_MANAGEMENT_ENABLE": "true", "REAPER_MEMORY_STORAGE_DIRECTORY": t.TempDir()}
	var buf bytes.Buffer
	_, log, _, closer, err := Startup(StartupOptions{}, environOf(env), &buf)
	if err != nil || closer == nil {
		t.Fatalf("Startup: closer %v, %v", closer, err)
	}
	if err := closer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := closer.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
	log.Warn("after Close")
	if !strings.Contains(buf.String(), "after Close") {
		t.Errorf("the console was closed: %q", buf.String())
	}
}

func TestStartup_operatorLocalStorage(t *testing.T) {
	env := map[string]string{
		"REAPER_STORAGE_TYPE":             "memory",
		"REAPER_HTTP_MANAGEMENT_ENABLE":   "true",
		"REAPER_MEMORY_STORAGE_DIRECTORY": t.TempDir(),
		"REAPER_CASS_KEYSPACE":            "reaper_db",
		"REAPER_CASS_LOCAL_DC":            "dc1",
		"REAPER_HEAP_SIZE":                "536870912",
		"REAPER_SKIP_SCHEMA_MIGRATION":    "true",
	}
	var buf bytes.Buffer
	if _, _, _, _, err := Startup(StartupOptions{}, environOf(env), &buf); err != nil {
		t.Fatalf("Startup: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	want := []string{"REAPER_CASS_LOCAL_DC", "REAPER_HEAP_SIZE", "REAPER_SKIP_SCHEMA_MIGRATION"}
	if len(lines) != len(want) {
		t.Fatalf("log =\n%s\nwant %d lines", buf.String(), len(want))
	}
	for i, name := range want {
		// CFG-15 (decided change 1): the image's pattern, "%-6level [%d] [%t] %logger{5} - %msg %n".
		if !strings.HasPrefix(lines[i], "WARN   [") || !strings.Contains(lines[i], " var="+name+" ") {
			t.Errorf("line %d = %q, want a WARN with var=%s", i, lines[i], name)
		}
	}
	if strings.Contains(buf.String(), "dc1") || strings.Contains(buf.String(), "536870912") {
		t.Errorf("log leaks a value: %s", buf.String())
	}
}

// CFG-15: REAPER_LOGGING_LOGGERS applies (decided change 1), so it is no longer warned about:
// the per-logger level takes effect instead. Load's warning about it was this test's subject; a
// FromImage warning (REAPER_SERVER_TLS_ENABLE's) is logged as Load's was.
func TestStartup_loadWarningsLogged(t *testing.T) {
	env := map[string]string{
		"REAPER_HTTP_MANAGEMENT_ENABLE":   "true",
		"REAPER_MEMORY_STORAGE_DIRECTORY": t.TempDir(),
		"REAPER_LOGGING_LOGGERS":          "{io.cassandrareaper.service: DEBUG}",
		// The console's threshold (INFO in the image) drops DEBUG lines, as logback's does.
		"REAPER_LOGGING_APPENDERS_CONSOLE_THRESHOLD": "ALL",
	}
	var buf bytes.Buffer
	_, log, _, _, err := Startup(StartupOptions{}, environOf(env), &buf)
	if err != nil {
		t.Fatalf("Startup: %v", err)
	}
	if buf.Len() != 0 {
		t.Errorf("log = %q, want no warning", buf.String())
	}
	logging.Named(log, "io.cassandrareaper.service.RepairRunner").Debug("debug on")
	logging.Named(log, "io.cassandrareaper.ReaperApplication").Debug("debug off")
	if got := buf.String(); !strings.HasPrefix(got, "DEBUG  [") || !strings.Contains(got, " i.c.s.RepairRunner - debug on \n") ||
		strings.Contains(got, "debug off") {
		t.Errorf("log = %q, want the service logger at DEBUG only", got)
	}

	env["REAPER_LOGGING_LOGGERS"] = "{}"
	env["REAPER_SERVER_TLS_ENABLE"] = "yes"
	env["REAPER_SERVER_TLS_KEYSTORE_PATH"] = "/ks"
	buf.Reset()
	if _, _, _, _, err := Startup(StartupOptions{}, environOf(env), &buf); err != nil {
		t.Fatalf("Startup: %v", err)
	}
	if got := buf.String(); !strings.HasPrefix(got, "WARN   [") || !strings.Contains(got, " var=REAPER_SERVER_TLS_ENABLE ") {
		t.Errorf("log = %q, want the FromImage warning for REAPER_SERVER_TLS_ENABLE", got)
	}
}

func TestStartup_loadErrorAndRefusal(t *testing.T) {
	cases := []struct {
		env     map[string]string
		wantVar string
	}{
		{map[string]string{"REAPER_HTTP_MANAGEMENT_ENABLE": "true", "REAPER_REPAIR_INTENSITY": "lots"}, "REAPER_REPAIR_INTENSITY"},
		{map[string]string{"REAPER_HTTP_MANAGEMENT_ENABLE": "false"}, "REAPER_HTTP_MANAGEMENT_ENABLE"},
	}
	for _, tc := range cases {
		var buf bytes.Buffer
		cfg, log, _, closer, err := Startup(StartupOptions{}, environOf(tc.env), &buf)
		if err == nil || !strings.HasPrefix(err.Error(), tc.wantVar) {
			t.Errorf("%v: err = %v, want one naming %s", tc.env, err, tc.wantVar)
		}
		if cfg != nil || log != nil || closer != nil {
			t.Errorf("%v: cfg=%v log=%v closer=%v, want nil", tc.env, cfg, log, closer)
		}
	}
}

// Startup's warnings, logged before main sets the default logger, carry ReaperApplication's name
// once; the logger it returns is the root logger, without a name.
func TestStartup_warningsNamed(t *testing.T) {
	env := map[string]string{
		"REAPER_HTTP_MANAGEMENT_ENABLE":   "true",
		"REAPER_MEMORY_STORAGE_DIRECTORY": t.TempDir(),
		"REAPER_REPAIR_RUN_THREADS":       "7",
	}
	var buf bytes.Buffer
	_, log, _, _, err := Startup(StartupOptions{}, environOf(env), &buf)
	if err != nil {
		t.Fatalf("Startup: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) == 0 || lines[0] == "" {
		t.Fatal("no warning logged")
	}
	// CFG-15 (decided change 1): %logger{5} prints the name abbreviated, as logback does.
	for _, line := range lines {
		if strings.Count(line, "ReaperApplication") != 1 || !strings.Contains(line, "] [main] i.c.ReaperApplication - ") {
			t.Errorf("line %q: want one i.c.ReaperApplication", line)
		}
	}
	buf.Reset()
	log.Info("x")
	if got := buf.String(); strings.Contains(got, "ReaperApplication") || !strings.HasSuffix(got, "] [main] ROOT - x \n") {
		t.Errorf("the returned logger is named: %q", got)
	}
}

// Env mode (Docker) has no request log: the template writes requestLog: appenders: [] (CFG-14).
func TestStartup_noRequestLog(t *testing.T) {
	env := dockerfileEnv(t)
	env["REAPER_HTTP_MANAGEMENT_ENABLE"] = "true"
	env["REAPER_MEMORY_STORAGE_DIRECTORY"] = t.TempDir()
	var buf bytes.Buffer
	cfg, _, requestLog, _, err := Startup(StartupOptions{}, environOf(env), &buf)
	if err != nil {
		t.Fatal(err)
	}
	if requestLog != nil || cfg.Server.RequestLog.Type != "" || len(cfg.Server.RequestLog.Appenders) != 0 {
		t.Errorf("request log %v, config %+v", requestLog, cfg.Server.RequestLog)
	}
}

// JMX_ADDRESS_TRANSLATOR_* (decided change 3): the container starts, the translator is never
// rendered, and the ignored-variable warning names each variable, never its value.
func TestStartup_jmxAddressTranslatorIgnored(t *testing.T) {
	env := map[string]string{
		"REAPER_HTTP_MANAGEMENT_ENABLE":   "true",
		"REAPER_MEMORY_STORAGE_DIRECTORY": t.TempDir(),
		"JMX_ADDRESS_TRANSLATOR_TYPE":     "multiIpPerNode",
		"JMX_ADDRESS_TRANSLATOR_MAPPING":  "10.0.0.1:192.0.2.1",
	}
	var buf bytes.Buffer
	if _, _, _, _, err := Startup(StartupOptions{}, environOf(env), &buf); err != nil {
		t.Fatalf("Startup: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	want := []string{"JMX_ADDRESS_TRANSLATOR_MAPPING", "JMX_ADDRESS_TRANSLATOR_TYPE"}
	if len(lines) != len(want) {
		t.Fatalf("log =\n%s\nwant %d lines", buf.String(), len(want))
	}
	for i, name := range want {
		if !strings.HasPrefix(lines[i], "WARN   [") || !strings.Contains(lines[i], " - "+name+" is set but ignored by Go Reaper (JMX is not supported) var="+name+" ") {
			t.Errorf("line %d = %q", i, lines[i])
		}
	}
	if strings.Contains(buf.String(), "192.0.2.1") || strings.Contains(buf.String(), "multiIpPerNode") {
		t.Errorf("log leaks a value: %s", buf.String())
	}
}
