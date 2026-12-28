package logging

import (
	"io"
	"log/slog"
	"time"
)

// NewHandler returns the slog.Handler that routes records by logger name as logback routes
// cfg's loggers and appenders, and the io.Closer of its sinks. Console appenders write to
// stdout or stderr, which Close never closes. Each appender prints its LogFormat (ParsePattern
// with its TimeZone); an empty one is refused, as ParsePattern refuses it (config fills a null
// logFormat with DefaultLogFormat, as Dropwizard does). File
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
	return NewHandlersIn(cfg, requestLog, stdout, stderr, time.Local, nil)
}

// NewHandlersIn is NewHandlers with the JVM's system zone given: logback prints a %d without a
// zone, names archives and reads timeZone: system (time.Local in a Config) in the JVM's default
// zone, which DateTimeZone.setDefault(UTC) leaves alone. cmd/reaper reads it before it sets
// time.Local to UTC. clock is the file appenders' clock, which decides their rollovers (nil:
// time.Now; tests give a fake one).
func NewHandlersIn(cfg Config, requestLog RequestLogConfig, stdout, stderr io.Writer, system *time.Location,
	clock func() time.Time,
) (slog.Handler, *RequestLog, io.Closer, error) {
	formatter := func(a Appender) (Formatter, error) {
		f, err := parsePattern(a.LogFormat, a.TimeZone, system)
		if err != nil {
			return nil, err
		}
		return f, nil
	}
	if clock == nil {
		clock = time.Now
	}
	return newHandlersAt(cfg, requestLog, stdout, stderr, formatter, clock, system)
}

// appenderFormatter is the formatter of a's LogFormat.
func appenderFormatter(a Appender) (Formatter, error) { return ParsePattern(a.LogFormat, a.TimeZone) }
