package logging

import (
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestParseLevel(t *testing.T) {
	want := map[string]slog.Level{
		"OFF": LevelOff, "ERROR": slog.LevelError, "WARN": slog.LevelWarn, "INFO": slog.LevelInfo,
		"DEBUG": slog.LevelDebug, "TRACE": LevelTrace, "ALL": LevelAll,
	}
	for name, lv := range want {
		lower := strings.ToLower(name)
		mixed := strings.ToUpper(name[:1]) + lower[1:]
		for _, in := range []string{name, lower, mixed} {
			got, err := ParseLevel(in)
			if err != nil || got != lv {
				t.Errorf("ParseLevel(%q) = %v, %v; want %v", in, got, err, lv)
			}
		}
	}
	if LevelTrace >= slog.LevelDebug || LevelAll >= slog.LevelDebug {
		t.Error("TRACE and ALL must be below Debug")
	}
	if LevelOff <= slog.LevelError {
		t.Error("OFF must be above Error")
	}
	for _, in := range []string{"VERBOSE", "", "WARNING"} {
		if _, err := ParseLevel(in); err == nil {
			t.Errorf("ParseLevel(%q): want error", in)
		}
	}
}

// Dropwizard 5.0.2's defaults: DefaultLoggingFactory (level INFO, one ConsoleAppenderFactory),
// AbstractAppenderFactory (threshold TRACE, which is ALL in Go, zone UTC), ConsoleAppenderFactory
// (stdout), and DropwizardLayout's pattern.
func TestDefaultConfig(t *testing.T) {
	want := Config{Level: slog.LevelInfo, Appenders: []Appender{{
		Type: "console", Threshold: LevelAll, LogFormat: DefaultLogFormat, TimeZone: time.UTC, Target: "stdout",
	}}}
	if got := DefaultConfig(); !reflect.DeepEqual(got, want) {
		t.Errorf("DefaultConfig() = %+v, want %+v", got, want)
	}
	if DefaultLogFormat != "%-5p [%d{ISO8601,%dwTimeZone}] %c: %m%n%dwREx" {
		t.Errorf("DefaultLogFormat = %q", DefaultLogFormat)
	}
	a, b := DefaultConfig(), DefaultConfig()
	a.Appenders[0].Target = "stderr"
	if b.Appenders[0].Target != "stdout" {
		t.Error("DefaultConfig shares its appenders between calls")
	}
}
