package config

import (
	"fmt"
	"io"
	"log/slog"
	"math"
	"strings"
)

// slog levels for Logback's TRACE, ALL and OFF; the others map to slog's own.
const (
	LevelTrace = slog.LevelDebug - 4
	LevelAll   = LevelTrace
	LevelOff   = slog.Level(math.MaxInt32)
)

// ParseLevel reads a Logback level name, any case. Unknown names are an error, where
// Logback would fall back silently.
func ParseLevel(s string) (slog.Level, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "OFF":
		return LevelOff, nil
	case "ERROR":
		return slog.LevelError, nil
	case "WARN":
		return slog.LevelWarn, nil
	case "INFO":
		return slog.LevelInfo, nil
	case "DEBUG":
		return slog.LevelDebug, nil
	case "TRACE":
		return LevelTrace, nil
	case "ALL":
		return LevelAll, nil
	}
	return 0, fmt.Errorf("invalid log level %q: want OFF, ERROR, WARN, INFO, DEBUG, TRACE or ALL", s)
}

// EffectiveLevel is the higher of the root level and the console threshold: Logback filters
// at both.
func (l Logging) EffectiveLevel() slog.Level {
	return max(l.RootLevel, l.ConsoleThreshold)
}

// NewLogger returns a text logger writing to w at l's effective level. No REAPER_* variable
// selects JSON output, so none is offered.
func NewLogger(l Logging, w io.Writer) *slog.Logger {
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: l.EffectiveLevel()}))
}
