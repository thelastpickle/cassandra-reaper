package config

import (
	"bytes"
	"strings"
	"testing"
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
	cfg, log, _, _, err := Startup(environOf(env), &buf)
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
	_, log, _, closer, err := Startup(environOf(env), &buf)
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
	if _, _, _, _, err := Startup(environOf(env), &buf); err != nil {
		t.Fatalf("Startup: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	want := []string{"REAPER_CASS_LOCAL_DC", "REAPER_HEAP_SIZE", "REAPER_SKIP_SCHEMA_MIGRATION"}
	if len(lines) != len(want) {
		t.Fatalf("log =\n%s\nwant %d lines", buf.String(), len(want))
	}
	for i, name := range want {
		if !strings.Contains(lines[i], "level=WARN") || !strings.Contains(lines[i], "var="+name) {
			t.Errorf("line %d = %q, want a WARN with var=%s", i, lines[i], name)
		}
	}
	if strings.Contains(buf.String(), "dc1") || strings.Contains(buf.String(), "536870912") {
		t.Errorf("log leaks a value: %s", buf.String())
	}
}

func TestStartup_loadWarningsLogged(t *testing.T) {
	env := map[string]string{
		"REAPER_HTTP_MANAGEMENT_ENABLE":   "true",
		"REAPER_MEMORY_STORAGE_DIRECTORY": t.TempDir(),
		"REAPER_LOGGING_LOGGERS":          "{io.cassandrareaper: DEBUG}",
	}
	var buf bytes.Buffer
	if _, _, _, _, err := Startup(environOf(env), &buf); err != nil {
		t.Fatalf("Startup: %v", err)
	}
	if !strings.Contains(buf.String(), "level=WARN") || !strings.Contains(buf.String(), "var=REAPER_LOGGING_LOGGERS") {
		t.Errorf("log = %q, want the Load warning for REAPER_LOGGING_LOGGERS", buf.String())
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
		cfg, log, _, closer, err := Startup(environOf(tc.env), &buf)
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
	_, log, _, _, err := Startup(environOf(env), &buf)
	if err != nil {
		t.Fatalf("Startup: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(buf.String(), "\n"), "\n")
	if len(lines) == 0 || lines[0] == "" {
		t.Fatal("no warning logged")
	}
	for _, line := range lines {
		if strings.Count(line, " logger=") != 1 || !strings.Contains(line, " logger="+reaperApplicationLogger+" ") {
			t.Errorf("line %q: want one logger=%s", line, reaperApplicationLogger)
		}
	}
	buf.Reset()
	log.Info("x")
	if strings.Contains(buf.String(), "logger=") {
		t.Errorf("the returned logger is named: %q", buf.String())
	}
}

// Env mode (Docker) has no request log: Load leaves Server.RequestLog empty (CFG-14).
func TestStartup_noRequestLog(t *testing.T) {
	env := dockerfileEnv(t)
	env["REAPER_HTTP_MANAGEMENT_ENABLE"] = "true"
	env["REAPER_MEMORY_STORAGE_DIRECTORY"] = t.TempDir()
	var buf bytes.Buffer
	cfg, _, requestLog, _, err := Startup(environOf(env), &buf)
	if err != nil {
		t.Fatal(err)
	}
	if requestLog != nil || cfg.Server.RequestLog.Type != "" || len(cfg.Server.RequestLog.Appenders) != 0 {
		t.Errorf("request log %v, config %+v", requestLog, cfg.Server.RequestLog)
	}
}
