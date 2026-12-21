// Package api holds the HTTP handlers, one file per Java resource. It mirrors
// io.cassandrareaper.resources.
//
// Server runs two http.Servers, as Dropwizard's two connectors: the app server (the REST API,
// HTTPS when server TLS is enabled) and the admin server (/healthcheck, /ping, and
// /prometheusMetrics when Options.Metrics is set; plain HTTP). The app chain is logging → panic
// recovery → CORS (when enabled) → path normalisation → router; the router answers unmatched
// routes, wrong methods and OPTIONS the way Jersey does. The admin chain is logging → panic
// recovery → mux. Routes are added with HandleApp and HandleAdmin.
//
// New also registers the web UI (package webui) at /webui and /webui/, behind auth.WebuiFilter,
// and the Go-only GET /reaper/features, kept for API compatibility (the bundled UI no longer
// calls it).
package api
