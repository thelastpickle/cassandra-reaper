package config

import (
	"io"
	"log/slog"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// EffectiveLevel is the higher of the root level and the first appender's threshold (env mode
// has one console appender): Logback filters at both.
func EffectiveLevel(l logging.Config) slog.Level {
	return max(l.Level, l.Appenders[0].Threshold)
}

// NewLogger returns a text logger writing to w at l's effective level. No REAPER_* variable
// selects JSON output, so none is offered.
func NewLogger(l logging.Config, w io.Writer) *slog.Logger {
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: EffectiveLevel(l)}))
}
