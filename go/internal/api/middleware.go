package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/auth"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// requestLogger names the Go-only "HTTP request" debug line after Dropwizard's request log
// logger, so that loggers: {http.request: OFF} silences it as it silences Java's request log.
// When the request log is on, the logger is not additive (logging.NewHandlers), as in Java: the
// line then reaches only http.request's own appenders.
const requestLogger = logging.RequestLogger

// statusWriter records the status and the number of body bytes written. The logging and
// recovery middlewares share one, so recovery knows whether headers already went out.
type statusWriter struct {
	http.ResponseWriter
	status int // 0 until WriteHeader or Write
	bytes  int
}

// wrapStatus returns w itself if it already records the status, else a new recorder around it.
func wrapStatus(w http.ResponseWriter) *statusWriter {
	if sw, ok := w.(*statusWriter); ok {
		return sw
	}
	return &statusWriter{ResponseWriter: w}
}

func (w *statusWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(b)
	w.bytes += n
	return n, err
}

// Unwrap lets http.ResponseController reach the underlying writer (Flush, deadlines).
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// accessLog is what loggingMiddleware needs for the request log: the log (nil: none), the clock
// of the requests' times (nil: the wall clock), and whether the chain is the admin one.
type accessLog struct {
	log   *logging.RequestLog
	clock Clock
	admin bool
}

// loggingMiddleware logs every request once it is answered: its request log line, then the
// Go-only debug line.
func loggingMiddleware(logger *slog.Logger, access accessLog, next http.Handler) http.Handler {
	clock := access.clock
	if clock == nil {
		clock = wallClock{}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := clock.Now()
		sw := wrapStatus(w)
		user := func() string { return "" }
		if access.log != nil {
			var ctx context.Context
			ctx, user = auth.NoteUser(r.Context())
			r = r.WithContext(ctx)
		}
		next.ServeHTTP(sw, r)
		end := clock.Now()
		status := sw.status
		if status == 0 {
			status = http.StatusOK
		}
		if access.log != nil {
			access.log.Log(r.Context(), accessEvent(r, status, sw.bytes, start, end, user(), access.admin))
		}
		logger.Debug("HTTP request", "method", r.Method, "path", r.URL.Path, "status", status,
			"bytes", sw.bytes, "duration", end.Sub(start))
	})
}

// accessEvent is the request log's event of an answered request. On the application chain a
// HEAD request counts no body bytes: Jersey writes none, while Jetty counts the bytes an admin
// servlet writes for HEAD though it does not send them (requests-head captures).
func accessEvent(r *http.Request, status, bytes int, start, end time.Time, user string, admin bool) logging.AccessEvent {
	if r.Method == http.MethodHead && !admin {
		bytes = 0
	}
	path, query, hasQuery := requestTarget(r)
	return logging.AccessEvent{
		Start: start, End: end, RemoteAddr: r.RemoteAddr, Method: r.Method, Path: path, Query: query, HasQuery: hasQuery,
		Protocol: r.Proto, Status: status, Bytes: int64(bytes), User: user, Header: r.Header,
	}
}

// requestTarget is the path and query of r's request target as the client sent them, still
// escaped (Jetty's getRequestURI and getQueryString). An absolute-form target logs its path.
func requestTarget(r *http.Request) (path, query string, hasQuery bool) {
	target := r.RequestURI
	if target == "" { // a request built in process
		return r.URL.EscapedPath(), r.URL.RawQuery, r.URL.ForceQuery || r.URL.RawQuery != ""
	}
	path, query, hasQuery = strings.Cut(target, "?")
	if !strings.HasPrefix(path, "/") && r.URL.IsAbs() {
		path = r.URL.EscapedPath()
	}
	return path, query, hasQuery
}

// recoverMiddleware turns a handler panic into Dropwizard LoggingExceptionMapper's 500: an Error
// log line and, if nothing was written yet, {"code":500,"message":"There was an error ... (ID
// <id>)."}. http.ErrAbortHandler is re-panicked so net/http aborts the connection as asked.
func recoverMiddleware(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sw := wrapStatus(w)
		defer func() {
			v := recover()
			if v == nil {
				return
			}
			if v == http.ErrAbortHandler { //nolint:errorlint // v is a recover() value, not an error chain; net/http compares it the same way
				panic(v)
			}
			id := newErrorID()
			logger.Error(fmt.Sprintf("Error handling a request: %016x", id), "panic", v,
				"stack", string(debug.Stack()))
			if sw.status == 0 {
				writeError(sw, http.StatusInternalServerError, internalErrorMessage(id))
			}
		}()
		next.ServeHTTP(sw, r)
	})
}
