package config

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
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

func TestNewLogger(t *testing.T) {
	cases := []struct {
		name            string
		root, threshold slog.Level
		logAt           slog.Level
		written         bool
	}{
		{"root DEBUG, threshold INFO drops Debug", slog.LevelDebug, slog.LevelInfo, slog.LevelDebug, false},
		{"root DEBUG, threshold INFO writes Info", slog.LevelDebug, slog.LevelInfo, slog.LevelInfo, true},
		{"root WARN, threshold INFO drops Info", slog.LevelWarn, slog.LevelInfo, slog.LevelInfo, false},
		{"root WARN, threshold INFO writes Warn", slog.LevelWarn, slog.LevelInfo, slog.LevelWarn, true},
		{"root OFF drops Error", LevelOff, slog.LevelInfo, slog.LevelError, false},
		{"root TRACE, threshold ALL writes trace", LevelTrace, LevelAll, LevelTrace, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var buf bytes.Buffer
			l := Logging{RootLevel: c.root, ConsoleThreshold: c.threshold}
			NewLogger(l, &buf).Log(t.Context(), c.logAt, "hello")
			if got := strings.Contains(buf.String(), "msg=hello"); got != c.written {
				t.Errorf("written = %v (%q), want %v", got, buf.String(), c.written)
			}
		})
	}
	l := Logging{RootLevel: slog.LevelDebug, ConsoleThreshold: slog.LevelWarn}
	if got := l.EffectiveLevel(); got != slog.LevelWarn {
		t.Errorf("EffectiveLevel = %v, want WARN", got)
	}
}
