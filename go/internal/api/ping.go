package api

// Java member              | Go member   | Notes
// -------------------------|-------------|--------------------------------------------------------
// PingResource.getPing     | pingHandler | GET /ping; no auth annotations in Java.
// PingResource.headPing    | pingHandler | HEAD is served by the GET route (the mux maps it).
//                          |             | Jersey gives the explicit @HEAD method's bodiless answer
//                          |             | @Produces' Content-Type (text/plain), GET's none (RGO-45).

import (
	"log/slog"
	"net/http"
)

// pingResourceLogger is the Java logger of PingResource.
const pingResourceLogger = "io.cassandrareaper.resources.PingResource"

// pingHandler answers 204 when the health check is healthy, else 500 with no body. A HEAD
// answer carries Content-Type: text/plain, as Java's.
//
// Java: PingResource.getPing, PingResource.headPing
func pingHandler(h *HealthCheck, logger *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		logger.Debug("ping called")
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Type", "text/plain")
		}
		if h.Execute(r.Context()).Healthy {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	})
}
