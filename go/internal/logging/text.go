package logging

import (
	"bytes"
	"context"
	"io"
	"log/slog"
)

// NewHandler returns the slog.Handler that routes records by logger name as logback routes
// cfg's loggers and appenders, and the io.Closer of its sinks. Console appenders write to
// stdout or stderr, which Close never closes. Every appender prints Go's text format (the
// placeholder formatter) until CFG-12 reads LogFormat; a file appender is an error until CFG-13.
func NewHandler(cfg Config, stdout, stderr io.Writer) (slog.Handler, io.Closer, error) {
	return newHandler(cfg, stdout, stderr, func(Appender) Formatter { return textFormatter{} })
}

// textFormatter is the placeholder formatter: the bytes slog.TextHandler prints for the record,
// so that Docker mode's log lines stay what they were. CFG-12 replaces it.
type textFormatter struct{}

// Format prints r as slog.TextHandler does; logger is already one of r's attributes.
func (textFormatter) Format(r slog.Record, _ string) []byte {
	var b bytes.Buffer
	// TextHandler.Handle fails only when its writer does; a bytes.Buffer never does.
	_ = slog.NewTextHandler(&b, &slog.HandlerOptions{Level: LevelAll}).Handle(context.Background(), r)
	return b.Bytes()
}
