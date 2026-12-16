package metrics

import (
	"log/slog"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Handler serves /prometheusMetrics: r through NewExporter, plus the Go runtime and process
// collectors that replace Java's jvm_* families.
//
// Java: ReaperApplication.run registers DropwizardExports and MetricsServlet on the admin port.
func Handler(r *DropwizardRegistry, logger *slog.Logger) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		NewExporter(r, logger),
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{
		ErrorLog: slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
		// Serve what was gathered even if one collector failed, rather than a 500.
		ErrorHandling: promhttp.ContinueOnError,
	})
}
