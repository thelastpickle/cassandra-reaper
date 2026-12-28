package logging

import (
	"io"
	"log/slog"
	"time"
)

// NewHandlerAt is NewHandler with the file appenders' clock and system zone, for the tests of
// package logging_test.
func NewHandlerAt(cfg Config, stdout, stderr io.Writer, clock func() time.Time, local *time.Location) (slog.Handler, io.Closer, error) {
	return newHandlerAt(cfg, stdout, stderr, appenderFormatter, clock, local)
}
