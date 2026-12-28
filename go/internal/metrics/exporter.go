package metrics

// Java member                                     | Go member                 | Notes
// ------------------------------------------------|---------------------------|--------------------------------
// DropwizardExports                               | exporter                  | unchecked prometheus.Collector
// DropwizardExports.collect                       | exporter.Collect          | gauges, counters, histograms, timers
// DropwizardExports.addToMap                      | family (first one wins)   | type clash or duplicate: skipped
// DropwizardExports.fromCounter                   | exporter.Collect          | counter -> gauge
// DropwizardExports.fromGauge                     | exporter.Collect          | NaN or panic: skipped (Java fails)
// DropwizardExports.fromTimer / fromHistogram     | exporter.summary          | + _sum (client_golang writes it)
// DropwizardExports.fromMeter                     | -                         | Go registers no meters
// DropwizardExports.getHelpMessage                | helpMessage               | Go-side class names
// CustomMappingSampleBuilder.createSample          | mapName + sanitize        |
// PrometheusMetricsFilter.matches                 | DropwizardRegistry.snapshot | ignored names left out

import (
	"fmt"
	"log/slog"
	"math"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// nanosToSeconds is Java's 1.0D / TimeUnit.SECONDS.toNanos(1L), the factor DropwizardExports
// multiplies timer values by; computed the same way so the doubles match.
var nanosToSeconds = 1.0 / float64(time.Second)

// javaClass is the Dropwizard class each kind is in Java, for the HELP text.
var javaClass = map[metricKind]string{
	kindCounter:   "com.codahale.metrics.Counter",
	kindGauge:     "com.codahale.metrics.Gauge",
	kindTimer:     "com.codahale.metrics.Timer",
	kindHistogram: "com.codahale.metrics.Histogram",
}

// NewExporter returns a collector that exports r like Java's DropwizardExports does with
// PrometheusMetricsFilter and PrometheusMetricsConfiguration's sample builder: mapped or
// sanitised names; counters and gauges as gauges; timers (in seconds) and histograms as
// summaries with quantiles 0.5, 0.75, 0.95, 0.98, 0.99, 0.999 and _count.
//
// Deviations: a summary also has _sum (client_golang always writes one; simpleclient writes
// none), the sum of every recorded value. A gauge returning NaN or panicking is skipped and
// logged at Debug (Java's scrape fails when a gauge throws). A metric whose name and labels
// another one already exported, or whose family another type already took, is skipped and
// logged at Warn (Java writes a family Prometheus rejects).
//
// logger is the root logger, without a logger name (nil: slog.Default() as it is now): the
// exporter names its records dropwizardExportsLogger.
//
// Java: io.prometheus.client.dropwizard.DropwizardExports
func NewExporter(r *DropwizardRegistry, logger *slog.Logger) prometheus.Collector {
	return &exporter{r: r, logger: logging.Named(logger, dropwizardExportsLogger)}
}

type exporter struct {
	r      *DropwizardRegistry
	logger *slog.Logger
}

// Describe sends nothing: the exporter is an unchecked collector, its metrics change with the
// registry.
func (e *exporter) Describe(chan<- *prometheus.Desc) {}

// family is one exported metric family: its type and HELP come from the first metric added,
// as in Java's addToMap.
type family struct {
	kind metricKind // kindGauge for gauges and counters, kindTimer for summaries
	help string
	seen map[string]bool // label values already exported
}

// Collect exports every metric not ignored.
//
// Java: DropwizardExports.collect
func (e *exporter) Collect(ch chan<- prometheus.Metric) {
	snap := e.r.snapshot()
	families := map[string]*family{}
	// Java's order: gauges, counters, histograms, timers; each sorted by name.
	for _, kind := range []metricKind{kindGauge, kindCounter, kindHistogram, kindTimer} {
		for i := range snap {
			if snap[i].kind == kind {
				e.collectOne(ch, families, &snap[i])
			}
		}
	}
}

func (e *exporter) collectOne(ch chan<- prometheus.Metric, families map[string]*family, m *metricSnapshot) {
	var value float64
	if m.kind == kindGauge {
		v, ok := e.gaugeValue(m)
		if !ok {
			return
		}
		value = v
	}
	mapped, labelNames, labelValues := mapName(m.name)
	name := sanitize(mapped)
	famKind := kindGauge
	if m.kind == kindTimer || m.kind == kindHistogram {
		famKind = kindTimer
	}
	f, ok := families[name]
	if !ok {
		f = &family{kind: famKind, help: helpMessage(m.name, m.kind), seen: map[string]bool{}}
		families[name] = f
	}
	key := strings.Join(labelNames, "\xff") + "\xfe" + strings.Join(labelValues, "\xff")
	if f.kind != famKind || f.seen[key] {
		e.logger.Warn("metric clashes with one already exported under the same Prometheus name; skipped",
			"metric", m.name, "prometheus_name", name)
		return
	}
	f.seen[key] = true
	desc := prometheus.NewDesc(name, f.help, labelNames, nil)
	var (
		metric prometheus.Metric
		err    error
	)
	switch m.kind {
	case kindGauge:
		metric, err = prometheus.NewConstMetric(desc, prometheus.GaugeValue, value, labelValues...)
	case kindCounter:
		metric, err = prometheus.NewConstMetric(desc, prometheus.GaugeValue, float64(m.count), labelValues...)
	case kindTimer:
		metric, err = summary(desc, m, nanosToSeconds, labelValues)
	case kindHistogram:
		metric, err = summary(desc, m, 1, labelValues)
	}
	if err != nil {
		e.logger.Warn("cannot export metric", "metric", m.name, "error", err)
		return
	}
	ch <- metric
}

// gaugeValue calls the gauge; false when it returns NaN or panics.
func (e *exporter) gaugeValue(m *metricSnapshot) (v float64, ok bool) {
	defer func() {
		if p := recover(); p != nil {
			e.logger.Debug("gauge panicked; skipped", "metric", m.name, "panic", fmt.Sprint(p))
			ok = false
		}
	}()
	v = m.gauge()
	if math.IsNaN(v) {
		e.logger.Debug("gauge returned NaN; skipped", "metric", m.name)
		return 0, false
	}
	return v, true
}

// summary builds a timer's or histogram's summary, multiplying every value by factor.
//
// Java: DropwizardExports.fromSnapshotAndCount
func summary(desc *prometheus.Desc, m *metricSnapshot, factor float64, labelValues []string) (prometheus.Metric, error) {
	qs := make(map[float64]float64, len(summaryQuantiles))
	for _, q := range summaryQuantiles {
		qs[q] = m.sample.value(q) * factor
	}
	return prometheus.NewConstSummary(desc, uint64(max(m.count, 0)), float64(m.sum)*factor, qs, labelValues...)
}

// helpMessage is DropwizardExports' HELP text, with the Dropwizard interface name as the type
// (Java prints the runtime class, e.g. a lambda's for gauges).
//
// Java: DropwizardExports.getHelpMessage
func helpMessage(dotted string, kind metricKind) string {
	return fmt.Sprintf("Generated from Dropwizard metric import (metric=%s, type=%s)", dotted, javaClass[kind])
}

// dropwizardExportsLogger names the exporter's Go-only lines after the Java class it ports.
const dropwizardExportsLogger = "io.prometheus.client.dropwizard.DropwizardExports"
