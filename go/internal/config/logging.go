package config

import (
	"fmt"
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
