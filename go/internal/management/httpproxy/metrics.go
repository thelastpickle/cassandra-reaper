package httpproxy

// MetricsProxy is Java's HttpMetricsProxy: it reads a node's Prometheus endpoint on the
// Management API metrics port and parses it with Java's regexes.
//
// Dropped, and why:
//   - collectTpStats, collectDroppedMessages, collectLatencyMetrics: their only callers serve the
//     dropped /node/{tpstats,dropped,clientRequestLatencies} endpoints. Their prefixes stay in the
//     parser so Java's parse tests port unchanged.
//   - collectGenericMetrics: Java's HTTP proxy returns an empty list, and it only feeds dropped
//     generic-metric storage. (RGO-34: Heart reads percent repaired only.)
//   - The "Got metrics" debug log of the whole body.
//
// Java's regexes are kept, translated to Go's syntax (regexp is leftmost-first like
// java.util.regex, and FindAll is Java's find() loop): Java's \s also matches \x0B, and Java's .
// (no DOTALL) excludes \r, U+0085, U+2028 and U+2029 as well as \n. \w and \d are ASCII in both.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
)

// httpMetricsProxyLogger is the Java logger name of the code ported from HttpMetricsProxy.
const httpMetricsProxyLogger = "io.cassandrareaper.management.http.HttpMetricsProxy"

const (
	threadPoolMetricsPrefix           = "org_apache_cassandra_metrics_thread_pools"
	tpstatsPendingMetricName          = "org_apache_cassandra_metrics_thread_pools_pending_tasks"
	droppedMessagesMetricsPrefix      = "org_apache_cassandra_metrics_dropped_message"
	clientRequestLatencyMetricsPrefix = "org_apache_cassandra_metrics_client_request_latency"
	percentRepairedMetricsPrefix      = "org_apache_cassandra_metrics_table_percent_repaired"
)

// javaDot is Java's . without DOTALL.
const javaDot = `[^\n\r\x{85}\x{2028}\x{2029}]`

var (
	// Java: (\w+)(\{.*\})?\s(\d+\.\d+)
	metricLinePattern = regexp.MustCompile(`(\w+)(\{` + javaDot + `*\})?[ \t\n\x0B\f\r](\d+\.\d+)`)
	// Java: (\w+)="(.*?)"
	labelPattern = regexp.MustCompile(`(\w+)="(` + javaDot + `*?)"`)

	// Java: HttpMetricsProxy.getMetricParsePattern, compiled once per known prefix.
	metricParsePatterns = map[string]*regexp.Regexp{
		threadPoolMetricsPrefix:           regexp.MustCompile(threadPoolMetricsPrefix + `_(` + javaDot + `*)$`),
		tpstatsPendingMetricName:          regexp.MustCompile(tpstatsPendingMetricName),
		droppedMessagesMetricsPrefix:      regexp.MustCompile(droppedMessagesMetricsPrefix + `_(` + javaDot + `*)$`),
		clientRequestLatencyMetricsPrefix: regexp.MustCompile(clientRequestLatencyMetricsPrefix + `_(` + javaDot + `*)$`),
		percentRepairedMetricsPrefix:      regexp.MustCompile(percentRepairedMetricsPrefix),
	}
)

// MetricsConfig is how to reach a node's metrics endpoint.
type MetricsConfig struct {
	Port       int          // REAPER_MGMT_API_METRICS_PORT
	TLSEnabled bool         // REAPER_MGMT_API_METRICS_TLS: https, else http
	Client     *http.Client // nil means http.DefaultClient; RGO-18 passes one with the Management API TLS config
}

// MetricsProxy reads one node's metrics.
type MetricsProxy struct {
	host string
	node core.Node
	cfg  MetricsConfig
	now  func() time.Time
}

var _ management.MetricsProxy = (*MetricsProxy)(nil)

// NewMetricsProxy returns the metrics proxy for host (the management proxy's GetHost). node
// gives each metric's ClusterName and Host.
//
// Java: HttpMetricsProxy.create
func NewMetricsProxy(host string, node core.Node, cfg MetricsConfig) *MetricsProxy {
	return &MetricsProxy{host: host, node: node, cfg: cfg, now: time.Now}
}

// CollectPercentRepairedMetrics returns the percent repaired of each table of keyspaceName.
//
// Java: HttpMetricsProxy.collectPercentRepairedMetrics
func (m *MetricsProxy) CollectPercentRepairedMetrics(ctx context.Context, keyspaceName string) ([]management.GenericMetric, error) {
	return m.collectMetrics(ctx, percentRepairedMetricsPrefix, &keyspaceName)
}

// CollectTpPendingTasks returns the CompactionExecutor pending-tasks metric.
//
// Java: HttpMetricsProxy.collectTpPendingTasks
func (m *MetricsProxy) CollectTpPendingTasks(ctx context.Context) ([]management.GenericMetric, error) {
	genericMetrics, err := m.collectMetrics(ctx, tpstatsPendingMetricName, nil)
	if err != nil {
		return nil, fmt.Errorf("Error collecting metrics: %w", err) //lint:ignore ST1005 Java's exception message
	}
	var out []management.GenericMetric
	for _, metric := range genericMetrics {
		if metric.MetricType == "ThreadPools" {
			out = append(out, metric)
		}
	}
	return out, nil
}

// metricsURL is <scheme>://<host>:<port>/metrics?name=<prefix>.
func (m *MetricsProxy) metricsURL(metricNamePrefix string) string {
	scheme := "http"
	if m.cfg.TLSEnabled {
		scheme = "https"
	}
	u := url.URL{
		Scheme:   scheme,
		Host:     net.JoinHostPort(m.host, strconv.Itoa(m.cfg.Port)),
		Path:     "/metrics",
		RawQuery: url.Values{"name": {metricNamePrefix}}.Encode(),
	}
	return u.String()
}

// keyspaceName nil is Java's Optional.empty().
//
// Java: HttpMetricsProxy.collectMetrics
func (m *MetricsProxy) collectMetrics(ctx context.Context, metricNamePrefix string, keyspaceName *string) ([]management.GenericMetric, error) {
	u := m.metricsURL(metricNamePrefix)
	logging.For(httpMetricsProxyLogger).Debug("Collecting metrics from", "url", u)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	client := m.cfg.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, fmt.Errorf("Unexpected code %d from %s", resp.StatusCode, u) //lint:ignore ST1005 Java's exception message
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	return m.parsePrometheusMetrics(metricNamePrefix, string(body), keyspaceName)
}

// Java: HttpMetricsProxy.parsePrometheusMetrics
func (m *MetricsProxy) parsePrometheusMetrics(metricPrefix, metrics string, keyspaceName *string) ([]management.GenericMetric, error) {
	var parsedMetrics []management.GenericMetric
	for _, match := range metricLinePattern.FindAllStringSubmatchIndex(metrics, -1) {
		metricName := metrics[match[2]:match[3]]
		// Double.parseDouble overflows to Infinity; ParseFloat returns ±Inf with ErrRange.
		value, err := strconv.ParseFloat(metrics[match[6]:match[7]], 64)
		if err != nil && !errors.Is(err, strconv.ErrRange) {
			return nil, err
		}

		// check if there are any labels and parse them
		labels := map[string]string{}
		if match[4] != -1 {
			for _, l := range labelPattern.FindAllStringSubmatch(metrics[match[4]:match[5]], -1) {
				labels[l[1]] = l[2]
			}
		}
		metric, ok, err := m.parseMetric(m.node, metricName, labels, value, metricPrefix, keyspaceName)
		if err != nil {
			return nil, err
		}
		if ok {
			parsedMetrics = append(parsedMetrics, metric)
		}
	}
	return parsedMetrics, nil
}

// convertToUpperCamelCase ports Java's split("_") (trailing empty parts dropped) and
// substring-based casing. An empty part, where Java's substring(0, 1) throws, is an error.
//
// Java: HttpMetricsProxy.convertToUpperCamelCase
func convertToUpperCamelCase(str string) (string, error) {
	if str == "" {
		return "", nil
	}
	parts := strings.Split(str, "_")
	for len(parts) > 0 && parts[len(parts)-1] == "" {
		parts = parts[:len(parts)-1]
	}
	var sb strings.Builder
	for _, part := range parts {
		if part == "" {
			return "", fmt.Errorf("convertToUpperCamelCase(%q): empty part", str)
		}
		sb.WriteString(strings.ToUpper(part[:1]))
		sb.WriteString(strings.ToLower(part[1:]))
	}
	return sb.String(), nil
}

// parseMetric returns the metric when metricName matches metricPrefix's pattern, and false when
// it doesn't. A missing scope label gives an empty MetricScope.
//
// Java: HttpMetricsProxy.parseMetric
func (m *MetricsProxy) parseMetric(node core.Node, metricName string, labels map[string]string, value float64,
	metricPrefix string, keyspaceName *string) (management.GenericMetric, bool, error) {
	pattern, err := getMetricParsePattern(metricPrefix)
	if err != nil {
		return management.GenericMetric{}, false, err
	}
	matcher := pattern.FindStringSubmatch(metricName)
	if !metricMatches(matcher, labels, keyspaceName, metricPrefix) {
		return management.GenericMetric{}, false, nil
	}
	name, err := getMetricNameFromMatcher(matcher, metricPrefix)
	if err != nil {
		return management.GenericMetric{}, false, err
	}
	metricType, err := getMetricType(metricPrefix)
	if err != nil {
		return management.GenericMetric{}, false, err
	}
	scope, err := getMetricScope(metricPrefix)
	if err != nil {
		return management.GenericMetric{}, false, err
	}
	return management.GenericMetric{
		ClusterName:     node.ClusterName,
		Host:            node.Hostname,
		MetricDomain:    "org.apache.cassandra.metrics",
		MetricType:      metricType,
		MetricScope:     labels[scope],
		MetricName:      name,
		MetricAttribute: "Count",
		Value:           value,
		Ts:              m.now(),
	}, true, nil
}

func unsupportedPrefix(metricPrefix string) error {
	return errors.New("Unsupported metric prefix: " + metricPrefix)
}

// Java: HttpMetricsProxy.getMetricType
func getMetricType(metricPrefix string) (string, error) {
	switch metricPrefix {
	case tpstatsPendingMetricName, threadPoolMetricsPrefix:
		return "ThreadPools", nil
	case droppedMessagesMetricsPrefix:
		return "DroppedMessage", nil
	case clientRequestLatencyMetricsPrefix:
		return "ClientRequest", nil
	case percentRepairedMetricsPrefix:
		return "ColumnFamily", nil
	default:
		return "", unsupportedPrefix(metricPrefix)
	}
}

// Java: HttpMetricsProxy.getMetricScope
func getMetricScope(metricPrefix string) (string, error) {
	switch metricPrefix {
	case tpstatsPendingMetricName, threadPoolMetricsPrefix:
		return "pool_name", nil
	case droppedMessagesMetricsPrefix:
		return "message_type", nil
	case clientRequestLatencyMetricsPrefix:
		return "request_type", nil
	case percentRepairedMetricsPrefix:
		return "table", nil
	default:
		return "", unsupportedPrefix(metricPrefix)
	}
}

// Java compiles metricPrefix itself, or metricPrefix + "_(.*)$"; the known prefixes are
// precompiled, any other is compiled here as Java does.
//
// Java: HttpMetricsProxy.getMetricParsePattern
func getMetricParsePattern(metricPrefix string) (*regexp.Regexp, error) {
	if p, ok := metricParsePatterns[metricPrefix]; ok {
		return p, nil
	}
	return regexp.Compile(metricPrefix + `_(` + javaDot + `*)$`)
}

// Java: HttpMetricsProxy.getMetricNameFromMatcher
func getMetricNameFromMatcher(matcher []string, metricPrefix string) (string, error) {
	if metricPrefix == percentRepairedMetricsPrefix {
		return "PercentRepaired", nil
	}
	if metricPrefix == tpstatsPendingMetricName {
		return "PendingTasks", nil
	}
	return convertToUpperCamelCase(matcher[1])
}

// matcher nil is Java's failed find().
//
// Java: HttpMetricsProxy.metricMatches
func metricMatches(matcher []string, labels map[string]string, keyspaceName *string, metricPrefix string) bool {
	if matcher != nil {
		if metricPrefix == percentRepairedMetricsPrefix {
			ks, ok := labels["keyspace"] // absent is Java's null, which no keyspace equals
			return keyspaceName != nil && ok && *keyspaceName == ks
		}
		if metricPrefix == tpstatsPendingMetricName {
			return labels["pool_name"] == "CompactionExecutor"
		}
		return true
	}
	// no match
	return false
}
