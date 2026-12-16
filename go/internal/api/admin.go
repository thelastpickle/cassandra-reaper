package api

import (
	"errors"
	"fmt"
	"net/http"
)

// The admin port serves what Dropwizard's admin servlet serves and k8ssandra-operator or a probe
// reads: /healthcheck (HealthCheckServlet) and /ping (PingServlet). Dropwizard's admin menu (/),
// /threads, /metrics and /pprof are not served (deviation); RGO-41 adds /prometheusMetrics.
// Unknown paths get the mux's plain-text 404 (Java: a Jetty HTML page; deviation).

// healthTimestampLayout is metrics-json's yyyy-MM-dd'T'HH:mm:ss.SSSXXX.
const healthTimestampLayout = "2006-01-02T15:04:05.000Z07:00"

// adminCacheControl is the Cache-Control both admin servlets send.
const adminCacheControl = "must-revalidate,no-cache,no-store"

// registerAdmin registers the admin endpoints on mux.
func registerAdmin(mux *http.ServeMux, h *HealthCheck, clock Clock) {
	mux.Handle("GET /healthcheck", adminHealthHandler(h, clock))
	mux.Handle("GET /ping", adminPingHandler())
}

// healthChecks is the HealthCheckServlet body: results by name, in name order.
type healthChecks struct {
	Deadlocks healthResultJSON `json:"deadlocks"`
	Reaper    healthResultJSON `json:"reaper"`
}

// healthResultJSON is a result as metrics-json's HealthCheckModule writes it.
type healthResultJSON struct {
	Healthy   bool       `json:"healthy"`
	Message   string     `json:"message,omitempty"`
	Error     *errorJSON `json:"error,omitempty"`
	Duration  int64      `json:"duration"` // milliseconds
	Timestamp string     `json:"timestamp"`
}

// errorJSON is HealthCheckModule's Throwable. Deviation: the type is the Go type (%T) and the
// stack is empty.
type errorJSON struct {
	Type    string     `json:"type"`
	Message string     `json:"message"`
	Stack   []string   `json:"stack"`
	Cause   *errorJSON `json:"cause,omitempty"`
}

func newErrorJSON(err error) *errorJSON {
	if err == nil {
		return nil
	}
	return &errorJSON{
		Type:    fmt.Sprintf("%T", err),
		Message: err.Error(),
		Stack:   []string{},
		Cause:   newErrorJSON(errors.Unwrap(err)),
	}
}

func newHealthResultJSON(r HealthResult) healthResultJSON {
	return healthResultJSON{
		Healthy:   r.Healthy,
		Message:   r.Message,
		Error:     newErrorJSON(r.Err),
		Duration:  r.Duration.Milliseconds(),
		Timestamp: r.Timestamp.Format(healthTimestampLayout),
	}
}

// adminHealthHandler is Dropwizard's HealthCheckServlet with the two checks Reaper has: the
// always-healthy deadlocks check and ReaperHealthCheck. 200 when all are healthy, else 500.
func adminHealthHandler(h *HealthCheck, clock Clock) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reaper := h.Execute(r.Context())
		body := healthChecks{
			Deadlocks: newHealthResultJSON(HealthResult{Healthy: true, Timestamp: clock.Now()}),
			Reaper:    newHealthResultJSON(reaper),
		}
		status := http.StatusOK
		if !reaper.Healthy {
			status = http.StatusInternalServerError
		}
		w.Header().Set("Cache-Control", adminCacheControl)
		_ = writeJSON(w, status, body)
	})
}

// adminPingHandler is Dropwizard's PingServlet.
func adminPingHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Cache-Control", adminCacheControl)
		writeText(w, http.StatusOK, "text/plain;charset=iso-8859-1", "pong\n")
	})
}
