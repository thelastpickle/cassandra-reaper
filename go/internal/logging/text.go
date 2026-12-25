package logging

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"time"
)

// NewHandler returns the slog.Handler that routes records by logger name as logback routes
// cfg's loggers and appenders, and the io.Closer of its sinks. Console appenders write to
// stdout or stderr, which Close never closes. Each appender prints its LogFormat (ParsePattern
// with its TimeZone); an empty LogFormat prints Go's text format (env mode, until CFG-15). File
// appenders open their files here and roll them as logback does (file.go); Close closes them,
// after their pending compression. A file that cannot be opened, or settings logback fails with,
// are an error at the appender's path.
func NewHandler(cfg Config, stdout, stderr io.Writer) (slog.Handler, io.Closer, error) {
	return newHandler(cfg, stdout, stderr, appenderFormatter)
}

// NewHandlers is NewHandler with the request log of requestLog (server.requestLog), built
// with the same sinks: a file both write is opened once, and its writes and rollovers are
// serialized. The *RequestLog is nil when the request log writes nothing. Its errors are at the
// appender's path (server.requestLog.appenders.[i]). The closer closes the sinks of both.
func NewHandlers(cfg Config, requestLog RequestLogConfig, stdout, stderr io.Writer) (slog.Handler, *RequestLog, io.Closer, error) {
	return newHandlersAt(cfg, requestLog, stdout, stderr, appenderFormatter, time.Now, time.Local)
}

// appenderFormatter is the formatter of a's LogFormat.
func appenderFormatter(a Appender) (Formatter, error) {
	if a.LogFormat == "" {
		return textFormatter{}, nil
	}
	return ParsePattern(a.LogFormat, a.TimeZone)
}

// textFormatter is the placeholder formatter: the bytes slog.TextHandler prints for the record,
// so that Docker mode's log lines stay what they were. Env mode uses it until CFG-15.
type textFormatter struct{}

// Format prints r as slog.TextHandler does; logger is already one of r's attributes.
func (textFormatter) Format(r slog.Record, _ string) []byte {
	var b bytes.Buffer
	// TextHandler.Handle fails only when its writer does; a bytes.Buffer never does.
	_ = slog.NewTextHandler(&b, &slog.HandlerOptions{Level: LevelAll}).Handle(context.Background(), r)
	return b.Bytes()
}
