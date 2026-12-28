package metrics

import (
	"log"
	"log/slog"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// Handler serves /prometheusMetrics: r through NewExporter, plus the Go runtime and process
// collectors that replace Java's jvm_* families.
//
// logger is the root logger, without a logger name (nil: slog.Default() as it is when Handler is
// called): the exporter and the error log name their records.
//
// Java: ReaperApplication.run registers DropwizardExports and MetricsServlet on the admin port.
func Handler(r *DropwizardRegistry, logger *slog.Logger) http.Handler {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		NewExporter(r, logger),
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{
		ErrorLog: handlerErrorLog(logger),
		// Serve what was gathered even if one collector failed, rather than a 500.
		ErrorHandling: promhttp.ContinueOnError,
	})
}

// jettyServerLogger names the handler's error log: Java serves /prometheusMetrics from Jetty.
const jettyServerLogger = "org.eclipse.jetty.server.Server"

// handlerErrorLog is the promhttp error log of Handler: root (unnamed, nil for the default
// logger) named jettyServerLogger, at WARN.
func handlerErrorLog(root *slog.Logger) *log.Logger {
	return slog.NewLogLogger(logging.Named(root, jettyServerLogger).Handler(), slog.LevelWarn)
}
