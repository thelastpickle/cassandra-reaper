package api

// Java member              | Go member   | Notes
// -------------------------|-------------|--------------------------------------------------------
// PingResource.getPing     | pingHandler | GET /ping; no auth annotations in Java.
// PingResource.headPing    | pingHandler | HEAD is served by the GET route (the mux maps it).

import (
	"log/slog"
	"net/http"
)

// pingHandler answers 204 when the health check is healthy, else 500 with no body.
//
// Java: PingResource.getPing, PingResource.headPing
func pingHandler(h *HealthCheck) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		slog.Default().Debug("ping called")
		if h.Execute(r.Context()).Healthy {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	})
}
