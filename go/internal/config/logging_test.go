package config

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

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
		{"root OFF drops Error", logging.LevelOff, slog.LevelInfo, slog.LevelError, false},
		{"root TRACE, threshold ALL writes trace", logging.LevelTrace, logging.LevelAll, logging.LevelTrace, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var buf bytes.Buffer
			l := logging.Config{Level: c.root, Appenders: []logging.Appender{{Threshold: c.threshold}}}
			NewLogger(l, &buf).Log(t.Context(), c.logAt, "hello")
			if got := strings.Contains(buf.String(), "msg=hello"); got != c.written {
				t.Errorf("written = %v (%q), want %v", got, buf.String(), c.written)
			}
		})
	}
	l := logging.Config{Level: slog.LevelDebug, Appenders: []logging.Appender{{Threshold: slog.LevelWarn}}}
	if got := EffectiveLevel(l); got != slog.LevelWarn {
		t.Errorf("EffectiveLevel = %v, want WARN", got)
	}
}
