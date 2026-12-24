package api

import (
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"time"
)

// requestLogger names the Go-only "HTTP request" debug line after Dropwizard's request log
// logger, so that loggers: {http.request: OFF} silences it as it silences Java's request log.
const requestLogger = "http.request"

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

// loggingMiddleware logs every request at Debug level once it is answered.
func loggingMiddleware(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := wrapStatus(w)
		next.ServeHTTP(sw, r)
		status := sw.status
		if status == 0 {
			status = http.StatusOK
		}
		logger.Debug("HTTP request", "method", r.Method, "path", r.URL.Path, "status", status,
			"bytes", sw.bytes, "duration", time.Since(start))
	})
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
