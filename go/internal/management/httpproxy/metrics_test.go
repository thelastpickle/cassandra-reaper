package httpproxy

// Port of HttpMetricsProxyTest and MetricsProxyTest. Java mocks OkHttpClient to return a body;
// here an httptest.Server serves it, so the scheme tests check the request that really arrives.
// Then Go's parse of every input in metrics_java_parse_*.json against Java's, the recorded
// /metrics bodies end to end, and the plan's review-focus cases.

import (
	"encoding/json"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging/loggingtest"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
)

// promMetricsSample is a Cassandra node's Prometheus scrape (copied from the Java Reaper's test
// resources).
var promMetricsSample = filepath.Join("testdata", "prom-metrics.txt")

var testNode = core.Node{ClusterName: "test", Hostname: "172.18.0.3"}

func strPtr(s string) *string { return &s }

func newTestMetricsProxy() *MetricsProxy {
	return NewMetricsProxy("172.18.0.3", testNode, MetricsConfig{Port: 9000})
}

// metricsServer serves body for /metrics and records each request it receives.
type metricsServer struct {
	srv  *httptest.Server
	mu   sync.Mutex
	reqs []*http.Request
}

func newMetricsServer(t *testing.T, tls bool, status int, body string) *metricsServer {
	t.Helper()
	m := &metricsServer{}
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		m.reqs = append(m.reqs, r)
		m.mu.Unlock()
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	})
	if tls {
		m.srv = httptest.NewUnstartedServer(h)
		m.srv.Config.ErrorLog = loggingtest.ServerErrorLog()
		m.srv.StartTLS()
	} else {
		m.srv = httptest.NewServer(h)
	}
	t.Cleanup(m.srv.Close)
	return m
}

// proxy returns a MetricsProxy pointed at the server, with the server's client for TLS.
func (m *metricsServer) proxy(t *testing.T) *MetricsProxy {
	t.Helper()
	u, err := url.Parse(m.srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatal(err)
	}
	return NewMetricsProxy(u.Hostname(), testNode, MetricsConfig{
		Port:       port,
		TLSEnabled: u.Scheme == "https",
		Client:     m.srv.Client(),
	})
}

// onlyRequest returns the single request the server got.
func (m *metricsServer) onlyRequest(t *testing.T) *http.Request {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.reqs) != 1 {
		t.Fatalf("server got %d requests, want 1", len(m.reqs))
	}
	return m.reqs[0]
}

func checkMetricsRequest(t *testing.T, r *http.Request, wantTLS bool, wantName string) {
	t.Helper()
	if (r.TLS != nil) != wantTLS {
		t.Errorf("request over TLS = %v, want %v", r.TLS != nil, wantTLS)
	}
	if r.Method != http.MethodGet || r.URL.Path != "/metrics" {
		t.Errorf("request = %s %s, want GET /metrics", r.Method, r.URL.Path)
	}
	if got := r.URL.Query()["name"]; len(got) != 1 || got[0] != wantName {
		t.Errorf("name query = %v, want [%s]", got, wantName)
	}
}

func readTestdata(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestHttpMetricsProxy_testParsePrometheusMetrics(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile(promMetricsSample)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := newTestMetricsProxy().parsePrometheusMetrics(threadPoolMetricsPrefix, string(data), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(parsed) == 0 {
		t.Fatal("Metrics were parsed")
	}
	pending := 0
	for _, m := range parsed {
		if m.MetricType == "ThreadPools" && m.MetricName == "PendingTasks" {
			pending++
		}
	}
	if pending != 148 {
		t.Errorf("Right number of metrics for org_apache_cassandra_metrics_thread_pools_pending_tasks: got %d, want 148", pending)
	}
	if len(parsed) != 2370 {
		t.Errorf("Right number of thread pools metrics: got %d, want 2370", len(parsed))
	}
}

func TestHttpMetricsProxy_testConvertToUpperCamelCase(t *testing.T) {
	for _, tc := range []struct{ java, in, want string }{
		{"testConvertToUpperCamelCase_allLowerCase", "hello_world", "HelloWorld"},
		{"testConvertToUpperCamelCase_allUpperCase", "HELLO_WORLD", "HelloWorld"},
		{"testConvertToUpperCamelCase_mixedCase", "HeLLo_WoRLd", "HelloWorld"},
		{"testConvertToUpperCamelCase_noUnderscoreSingleWord", "hello", "Hello"},
		{"testConvertToUpperCamelCase_EmptyString", "", ""},
	} {
		t.Run(tc.java, func(t *testing.T) {
			got, err := convertToUpperCamelCase(tc.in)
			if err != nil || got != tc.want {
				t.Errorf("convertToUpperCamelCase(%q) = %q, %v; want %q, nil", tc.in, got, err, tc.want)
			}
		})
	}
}

// Java's split("_") drops trailing empty strings and keeps the others ("_" splits to no parts at
// all); an empty part makes substring(0, 1) throw, which Go returns as an error.
func TestConvertToUpperCamelCase_emptyPart(t *testing.T) {
	for _, in := range []string{"a__b", "_a"} {
		if got, err := convertToUpperCamelCase(in); err == nil {
			t.Errorf("convertToUpperCamelCase(%q) = %q, nil; want an error", in, got)
		}
	}
	for in, want := range map[string]string{"a_": "A", "a__": "A", "ab_cd_": "AbCd", "_": "", "__": ""} {
		if got, err := convertToUpperCamelCase(in); err != nil || got != want {
			t.Errorf("convertToUpperCamelCase(%q) = %q, %v; want %q, nil", in, got, err, want)
		}
	}
}

func checkParsedMetric(t *testing.T, got management.GenericMetric, wantType, wantScope, wantName string, wantValue float64) {
	t.Helper()
	if got.MetricDomain != "org.apache.cassandra.metrics" {
		t.Errorf("MetricDomain = %q", got.MetricDomain)
	}
	if got.MetricType != wantType {
		t.Errorf("MetricType = %q, want %q", got.MetricType, wantType)
	}
	if got.MetricScope != wantScope {
		t.Errorf("MetricScope = %q, want %q", got.MetricScope, wantScope)
	}
	if got.MetricName != wantName {
		t.Errorf("MetricName = %q, want %q", got.MetricName, wantName)
	}
	if got.MetricAttribute != "Count" {
		t.Errorf("MetricAttribute = %q, want Count", got.MetricAttribute)
	}
	if d := got.Value - wantValue; d > 0.0001 || d < -0.0001 {
		t.Errorf("Value = %v, want %v", got.Value, wantValue)
	}
}

func TestHttpMetricsProxy_testParseThreadPoolMetric_withMatch(t *testing.T) {
	got, ok, err := newTestMetricsProxy().parseMetric(testNode,
		"org_apache_cassandra_metrics_thread_pools_pending_tasks",
		map[string]string{"pool_name": "TestPool"}, 10.0, threadPoolMetricsPrefix, nil)
	if err != nil || !ok {
		t.Fatalf("parseMetric = %v, %v; want a metric", ok, err)
	}
	checkParsedMetric(t, got, "ThreadPools", "TestPool", "PendingTasks", 10.0)
}

func TestHttpMetricsProxy_testParseDroppedMessage_withMatch(t *testing.T) {
	got, ok, err := newTestMetricsProxy().parseMetric(testNode,
		"org_apache_cassandra_metrics_dropped_message_dropped_total",
		map[string]string{"message_type": "TestMessage"}, 123.45, droppedMessagesMetricsPrefix, nil)
	if err != nil || !ok {
		t.Fatalf("parseMetric = %v, %v; want a metric", ok, err)
	}
	checkParsedMetric(t, got, "DroppedMessage", "TestMessage", "DroppedTotal", 123.45)
}

func TestHttpMetricsProxy_testParsePercentRepaired_withMatch(t *testing.T) {
	got, ok, err := newTestMetricsProxy().parseMetric(testNode,
		"org_apache_cassandra_metrics_table_percent_repaired",
		map[string]string{"table": "my_table", "keyspace": "my_keyspace"}, 123.45,
		percentRepairedMetricsPrefix, strPtr("my_keyspace"))
	if err != nil || !ok {
		t.Fatalf("expected metrics in result but result was empty (%v)", err)
	}
	checkParsedMetric(t, got, "ColumnFamily", "my_table", "PercentRepaired", 123.45)
}

func TestHttpMetricsProxy_testParseThreadPoolMetric_withoutMatch(t *testing.T) {
	_, ok, err := newTestMetricsProxy().parseMetric(testNode, "incorrect_metric_name",
		map[string]string{"pool_name": "TestPool"}, 10.0, threadPoolMetricsPrefix, nil)
	if err != nil || ok {
		t.Errorf("parseMetric = %v, %v; want no metric", ok, err)
	}
}

// Java's percent-repaired match needs the keyspace present and equal to the label; an absent
// label is null, which no keyspace equals, not even "".
func TestParseMetric_percentRepairedKeyspace(t *testing.T) {
	p := newTestMetricsProxy()
	name := percentRepairedMetricsPrefix
	for _, tc := range []struct {
		desc     string
		labels   map[string]string
		keyspace *string
		want     bool
	}{
		{"no keyspace asked", map[string]string{"keyspace": "ks"}, nil, false},
		{"other keyspace", map[string]string{"keyspace": "ks"}, strPtr("other"), false},
		{"empty keyspace, no label", map[string]string{}, strPtr(""), false},
		{"empty keyspace, empty label", map[string]string{"keyspace": ""}, strPtr(""), true},
	} {
		_, ok, err := p.parseMetric(testNode, name, tc.labels, 1.0, percentRepairedMetricsPrefix, tc.keyspace)
		if err != nil || ok != tc.want {
			t.Errorf("%s: parseMetric = %v, %v; want %v", tc.desc, ok, err, tc.want)
		}
	}
}

func TestParseMetric_unknownPrefix(t *testing.T) {
	_, _, err := newTestMetricsProxy().parseMetric(testNode, "foo_bar", nil, 1.0, "foo", nil)
	if err == nil || !strings.Contains(err.Error(), "Unsupported metric prefix: foo") {
		t.Errorf("parseMetric with an unknown prefix: err = %v", err)
	}
}

func TestParseMetric_fillsNodeAndTime(t *testing.T) {
	p := newTestMetricsProxy()
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	p.now = func() time.Time { return now }
	got, ok, err := p.parseMetric(core.Node{ClusterName: "c", Hostname: "h"},
		tpstatsPendingMetricName, map[string]string{"pool_name": "CompactionExecutor"}, 3, tpstatsPendingMetricName, nil)
	if err != nil || !ok {
		t.Fatalf("parseMetric = %v, %v", ok, err)
	}
	if got.ClusterName != "c" || got.Host != "h" || !got.Ts.Equal(now) {
		t.Errorf("metric = %+v; want cluster c, host h, ts %v", got, now)
	}
}

// testCollectTpStats's body, with collectTpStats's prefix, through the kept parser.
const collectTpStatsBody = `org_apache_cassandra_metrics_thread_pools_pending_tasks{host="eae3481e-f803-49b5-8516-7ff271104db5",instance="172.18.0.3",cluster="test",datacenter="dc1",rack="default",pod_name="test-dc1-default-sts-0",node_name="mc-0-worker3",pool_type="internal",pool_name="TPC",} 0.0
org_apache_cassandra_metrics_thread_pools_pending_tasks{host="eae3481e-f803-49b5-8516-7ff271104db5",instance="172.18.0.3",cluster="test",datacenter="dc1",rack="default",pod_name="test-dc1-default-sts-0",node_name="mc-0-worker3",pool_type="internal",pool_name="ValidationExecutor",} 0.0
org_apache_cassandra_metrics_thread_pools_pending_tasks{host="eae3481e-f803-49b5-8516-7ff271104db5",instance="172.18.0.3",cluster="test",datacenter="dc1",rack="default",pod_name="test-dc1-default-sts-0",node_name="mc-0-worker3",pool_type="internal",pool_name="AntiCompactionExecutor",} 0.0
org_apache_cassandra_metrics_thread_pools_pending_tasks{host="eae3481e-f803-49b5-8516-7ff271104db5",instance="172.18.0.3",cluster="test",datacenter="dc1",rack="default",pod_name="test-dc1-default-sts-0",node_name="mc-0-worker3",pool_type="internal",pool_name="AntiEntropyStage",} 0.0
org_apache_cassandra_metrics_thread_pools_pending_tasks{host="eae3481e-f803-49b5-8516-7ff271104db5",instance="172.18.0.3",cluster="test",datacenter="dc1",rack="default",pod_name="test-dc1-default-sts-0",node_name="mc-0-worker3",pool_type="internal",pool_name="TPC",} 0.0
`

const collectTpStatsTrailer = `org_apache_cassandra_metrics_keyspace_view_read_time_solr_admin_bucket{host="eae3481e-f803-49b5-8516-7ff271104db5",instance="172.18.0.3",cluster="test",datacenter="dc1",rack="default",pod_name="test-dc1-default-sts-0",node_name="mc-0-worker3",le="3379391",} 0.0
`

func TestHttpMetricsProxy_testCollectTpStats(t *testing.T) {
	t.Skip("dropped: collectTpStats serves the dropped /node/tpstats endpoint; its parse is TestCollectTpStats_parse")
}

func TestCollectTpStats_parse(t *testing.T) {
	tpStats, err := newTestMetricsProxy().parsePrometheusMetrics(threadPoolMetricsPrefix, collectTpStatsBody+collectTpStatsTrailer, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(tpStats) != 5 {
		t.Fatalf("got %d metrics, want 5", len(tpStats))
	}
	checkParsedMetric(t, tpStats[0], "ThreadPools", "TPC", "PendingTasks", 0)
}

func TestHttpMetricsProxy_testCollectTpPendingTasks(t *testing.T) {
	body := collectTpStatsBody +
		`org_apache_cassandra_metrics_thread_pools_pending_tasks{host="eae3481e-f803-49b5-8516-7ff271104db5",instance="172.18.0.3",cluster="test",datacenter="dc1",rack="default",pod_name="test-dc1-default-sts-0",node_name="mc-0-worker3",pool_type="internal",pool_name="CompactionExecutor",} 0.0
` + collectTpStatsTrailer
	srv := newMetricsServer(t, false, http.StatusOK, body)

	pendingTasks, err := srv.proxy(t).CollectTpPendingTasks(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(pendingTasks) != 1 { // there's only 1 that is a CompactionExecutor metric
		t.Fatalf("got %d metrics, want 1", len(pendingTasks))
	}
	checkParsedMetric(t, pendingTasks[0], "ThreadPools", "CompactionExecutor", "PendingTasks", 0)
	checkMetricsRequest(t, srv.onlyRequest(t), false, tpstatsPendingMetricName)
}

// Java checks scheme, host and port through collectTpStats; Go through the kept collect methods.
func TestHttpMetricsProxy_testCollectMetricsUsesHttpSchemeWhenTlsDisabled(t *testing.T) {
	srv := newMetricsServer(t, false, http.StatusOK,
		"org_apache_cassandra_metrics_thread_pools_pending_tasks{pool_name=\"TestPool\"} 0.0\n")
	if _, err := srv.proxy(t).CollectTpPendingTasks(ctx); err != nil {
		t.Fatal(err)
	}
	checkMetricsRequest(t, srv.onlyRequest(t), false, tpstatsPendingMetricName)
}

func TestHttpMetricsProxy_testCollectMetricsUsesHttpsSchemeWhenTlsEnabled(t *testing.T) {
	srv := newMetricsServer(t, true, http.StatusOK,
		"org_apache_cassandra_metrics_thread_pools_pending_tasks{pool_name=\"TestPool\"} 0.0\n")
	if _, err := srv.proxy(t).CollectTpPendingTasks(ctx); err != nil {
		t.Fatal(err)
	}
	checkMetricsRequest(t, srv.onlyRequest(t), true, tpstatsPendingMetricName)
}

func TestHttpMetricsProxy_testCollectDroppedMessagesUsesHttpWhenTlsDisabled(t *testing.T) {
	srv := newMetricsServer(t, false, http.StatusOK,
		"org_apache_cassandra_metrics_table_percent_repaired{keyspace=\"ks\",table=\"t\"} 5.0\n")
	got, err := srv.proxy(t).CollectPercentRepairedMetrics(ctx, "ks")
	if err != nil || len(got) != 1 {
		t.Fatalf("CollectPercentRepairedMetrics = %v, %v; want 1 metric", got, err)
	}
	checkMetricsRequest(t, srv.onlyRequest(t), false, percentRepairedMetricsPrefix)
}

func TestHttpMetricsProxy_testCollectLatencyMetricsUsesHttpsWhenTlsEnabled(t *testing.T) {
	srv := newMetricsServer(t, true, http.StatusOK,
		"org_apache_cassandra_metrics_table_percent_repaired{keyspace=\"ks\",table=\"t\"} 10.0\n")
	got, err := srv.proxy(t).CollectPercentRepairedMetrics(ctx, "ks")
	if err != nil || len(got) != 1 {
		t.Fatalf("CollectPercentRepairedMetrics = %v, %v; want 1 metric", got, err)
	}
	checkMetricsRequest(t, srv.onlyRequest(t), true, percentRepairedMetricsPrefix)
}

func TestMetricsProxy_UpdateGenericMetricAttributeForThreadPoolStatBuilder(t *testing.T) {
	t.Skip("dropped: MetricsProxy.updateGenericMetricAttribute only serves the dropped /node/tpstats endpoint")
}

func TestMetricsProxy_testUpdateGenericMetricAttributeForDroppedMessagesBuilder(t *testing.T) {
	t.Skip("dropped: MetricsProxy.updateGenericMetricAttribute only serves the dropped /node/dropped endpoint")
}

func TestMetricsProxy_testUpdateGenericMetricAttributeForMetricsHistogramBuilder(t *testing.T) {
	t.Skip("dropped: MetricsProxy.updateGenericMetricAttribute only serves the dropped /node/clientRequestLatencies endpoint")
}

type javaParsedMetric struct {
	MetricType      string  `json:"metricType"`
	MetricScope     string  `json:"metricScope"`
	MetricName      string  `json:"metricName"`
	MetricAttribute string  `json:"metricAttribute"`
	Value           float64 `json:"value"`
}

// Every metrics_java_parse_<input>_<prefix>.json (java/CaptureMetricsParse.java) equals Go's
// parse of the same input with the same prefix, in order.
func TestParsePrometheusMetrics_javaGolden(t *testing.T) {
	t.Parallel()
	prefixes := map[string]string{
		"thread_pools":           threadPoolMetricsPrefix,
		"pending_tasks":          tpstatsPendingMetricName,
		"dropped_message":        droppedMessagesMetricsPrefix,
		"client_request_latency": clientRequestLatencyMetricsPrefix,
		"percent_repaired":       percentRepairedMetricsPrefix,
	}
	keyspaces := map[string]string{"metrics_percent_repaired": "reaper_test", "metrics_edge_cases": "ks"}
	inputs := map[string]string{
		"metrics_pending_tasks":    filepath.Join("testdata", "metrics_pending_tasks.txt"),
		"metrics_percent_repaired": filepath.Join("testdata", "metrics_percent_repaired.txt"),
		"metrics_edge_cases":       filepath.Join("testdata", "metrics_edge_cases.txt"),
		"prom-metrics":             promMetricsSample,
	}
	files, err := filepath.Glob(filepath.Join("testdata", "metrics_java_parse_*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 9 {
		t.Fatalf("found %d golden files, want 9", len(files))
	}
	for _, file := range files {
		name := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(file), "metrics_java_parse_"), ".json")
		t.Run(name, func(t *testing.T) {
			t.Parallel() // prom-metrics.txt is 6.8 MB: about 14 s per parse under -race
			var input, short string
			for in := range inputs {
				if rest, ok := strings.CutPrefix(name, in+"_"); ok {
					input, short = in, rest
				}
			}
			prefix, ok := prefixes[short]
			if input == "" || !ok {
				t.Fatalf("can't tell input and prefix from %s", name)
			}
			var keyspace *string
			if prefix == percentRepairedMetricsPrefix {
				keyspace = strPtr(keyspaces[input])
			}
			data, err := os.ReadFile(inputs[input])
			if err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			var want []javaParsedMetric
			if err := json.Unmarshal(raw, &want); err != nil {
				t.Fatal(err)
			}

			got, err := newTestMetricsProxy().parsePrometheusMetrics(prefix, string(data), keyspace)
			if err != nil {
				t.Fatal(err)
			}

			if len(got) != len(want) {
				t.Fatalf("got %d metrics, Java %d", len(got), len(want))
			}
			for i, w := range want {
				if w.MetricScope == " " { // Java's builder writes a null scope as " "
					w.MetricScope = ""
				}
				g := javaParsedMetric{got[i].MetricType, got[i].MetricScope, got[i].MetricName, got[i].MetricAttribute, got[i].Value}
				if g != w {
					t.Errorf("metric %d = %+v, Java %+v", i, g, w)
				}
			}
		})
	}
}

// The recorded /metrics bodies, served as the node served them, through both collect methods
// and RGO-15's GetPendingCompactions.
func TestMetricsProxy_realFixture(t *testing.T) {
	pendingSrv := newMetricsServer(t, false, http.StatusOK, readTestdata(t, "metrics_pending_tasks.txt"))
	pending, err := pendingSrv.proxy(t).CollectTpPendingTasks(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].MetricScope != "CompactionExecutor" {
		t.Fatalf("CollectTpPendingTasks = %+v; want the single CompactionExecutor metric", pending)
	}
	checkParsedMetric(t, pending[0], "ThreadPools", "CompactionExecutor", "PendingTasks", 0)
	if pending[0].ClusterName != testNode.ClusterName || pending[0].Host != testNode.Hostname {
		t.Errorf("metric node = %s/%s, want %s/%s", pending[0].ClusterName, pending[0].Host, testNode.ClusterName, testNode.Hostname)
	}

	compactions, err := New("localhost", newFakeAPI(t).client(), pendingSrv.proxy(t)).GetPendingCompactions(ctx)
	if err != nil || compactions != 0 {
		t.Errorf("GetPendingCompactions = %d, %v; want 0, nil", compactions, err)
	}

	percentSrv := newMetricsServer(t, false, http.StatusOK, readTestdata(t, "metrics_percent_repaired.txt"))
	percent, err := percentSrv.proxy(t).CollectPercentRepairedMetrics(ctx, "reaper_test")
	if err != nil {
		t.Fatal(err)
	}
	if len(percent) != 2 {
		t.Fatalf("CollectPercentRepairedMetrics(reaper_test) = %+v; want t_stcs and t_twcs", percent)
	}
	checkParsedMetric(t, percent[0], "ColumnFamily", "t_stcs", "PercentRepaired", 0)
	checkParsedMetric(t, percent[1], "ColumnFamily", "t_twcs", "PercentRepaired", 100)

	other, err := percentSrv.proxy(t).CollectPercentRepairedMetrics(ctx, "no_such_keyspace")
	if err != nil || len(other) != 0 {
		t.Errorf("CollectPercentRepairedMetrics(no_such_keyspace) = %+v, %v; want none", other, err)
	}
}

func parseOne(t *testing.T, prefix, body string) []management.GenericMetric {
	t.Helper()
	got, err := newTestMetricsProxy().parsePrometheusMetrics(prefix, body, nil)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// Review focus 1: Java's label regex is (\w+)="(.*?)" over the whole {...} group.
func TestParsePrometheusMetrics_labelEdgeCases(t *testing.T) {
	const p = threadPoolMetricsPrefix
	for _, tc := range []struct{ desc, line, wantScope string }{
		{"trailing comma", p + `_x{pool_name="TPC",} 1.0`, "TPC"},
		{"spaces, braces and equals in a value", p + `_x{pool_name="a b {c} =d"} 1.0`, "a b {c} =d"},
		{"duplicated label, last wins", p + `_x{pool_name="first",pool_name="second"} 1.0`, "second"},
		{"escaped quote ends the value", p + `_x{pool_name="esc\"aped"} 1.0`, `esc\`},
		{"no labels", p + `_x 1.0`, ""},
	} {
		got := parseOne(t, p, tc.line+"\n")
		if len(got) != 1 || got[0].MetricScope != tc.wantScope {
			t.Errorf("%s: got %+v, want one metric with scope %q", tc.desc, got, tc.wantScope)
		}
	}
}

// Review focus 2: only \d+\.\d+ values match; anything else is skipped or truncated as in Java.
func TestParsePrometheusMetrics_values(t *testing.T) {
	const p = threadPoolMetricsPrefix + "_x{pool_name=\"p\"} "
	for _, tc := range []struct {
		value string
		want  []float64
	}{
		{"NaN", nil},
		{"+Inf", nil},
		{"1e+06", nil},
		{"0", nil},
		{"-1.5", nil},
		{"1.0E7", []float64{1.0}},
		{"12.25", []float64{12.25}},
		{strings.Repeat("9", 400) + ".0", []float64{math.Inf(1)}}, // Double.parseDouble overflows to Infinity
	} {
		got := parseOne(t, threadPoolMetricsPrefix, p+tc.value+"\n")
		var values []float64
		for _, m := range got {
			values = append(values, m.Value)
		}
		if len(values) != len(tc.want) || (len(values) == 1 && values[0] != tc.want[0]) {
			t.Errorf("value %s: parsed %v, want %v", tc.value, values, tc.want)
		}
	}
}

// Review focus 3: \r\n line ends parse as \n does, and Java's \s includes \x0B (Go's does not).
// Java's . excludes U+0085, so a label group holding it doesn't match.
func TestParsePrometheusMetrics_lineEndsAndSeparators(t *testing.T) {
	const p = threadPoolMetricsPrefix
	crlf := parseOne(t, p, p+"_a{pool_name=\"a\"} 1.0\r\n"+p+"_b{pool_name=\"b\"} 2.0\r\n")
	lf := parseOne(t, p, p+"_a{pool_name=\"a\"} 1.0\n"+p+"_b{pool_name=\"b\"} 2.0\n")
	if len(crlf) != 2 || len(lf) != 2 || crlf[0].MetricScope != lf[0].MetricScope || crlf[1].Value != lf[1].Value {
		t.Errorf("CRLF parse %+v != LF parse %+v", crlf, lf)
	}
	if vt := parseOne(t, p, p+"_a{pool_name=\"a\"}\x0B6.0\n"); len(vt) != 1 || vt[0].Value != 6.0 {
		t.Errorf("\\x0B separator: got %+v, want one metric of 6.0", vt)
	}
	if nel := parseOne(t, p, p+"_a{pool_name=\"n\u0085l\"} 8.0\n"); len(nel) != 0 {
		t.Errorf("U+0085 in labels: got %+v, want none", nel)
	}
}

// Review focus 4.
func TestMetricsProxy_metricsURL(t *testing.T) {
	for _, tc := range []struct {
		host string
		tls  bool
		want string
	}{
		{"::1", false, "http://[::1]:9000/metrics?name=" + tpstatsPendingMetricName},
		{"10.0.0.1", true, "https://10.0.0.1:9000/metrics?name=" + tpstatsPendingMetricName},
	} {
		p := NewMetricsProxy(tc.host, testNode, MetricsConfig{Port: 9000, TLSEnabled: tc.tls})
		if got := p.metricsURL(tpstatsPendingMetricName); got != tc.want {
			t.Errorf("metricsURL on %s = %s, want %s", tc.host, got, tc.want)
		}
	}
}

// Review focus 5: an error status or an unreachable port is an error from both collect methods,
// and GetPendingCompactions wraps it.
func TestMetricsProxy_serverErrors(t *testing.T) {
	failing := newMetricsServer(t, false, http.StatusInternalServerError, "boom").proxy(t)
	// Every server this test needs starts before the refused port is freed: a server started
	// after it could be given that port, and would then answer the "connection refused" proxy.
	apis := map[string]*fakeAPI{"500": newFakeAPI(t), "connection refused": newFakeAPI(t)}

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	refusedPort := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	refused := NewMetricsProxy("127.0.0.1", testNode, MetricsConfig{Port: refusedPort})

	for desc, p := range map[string]*MetricsProxy{"500": failing, "connection refused": refused} {
		if got, err := p.CollectTpPendingTasks(ctx); err == nil || !strings.HasPrefix(err.Error(), "Error collecting metrics") {
			t.Errorf("%s: CollectTpPendingTasks = %v, %v; want Error collecting metrics", desc, got, err)
		}
		if got, err := p.CollectPercentRepairedMetrics(ctx, "ks"); err == nil {
			t.Errorf("%s: CollectPercentRepairedMetrics = %v, nil; want an error", desc, got)
		}
		_, err := New("localhost", apis[desc].client(), p).GetPendingCompactions(ctx)
		if err == nil || !strings.HasPrefix(err.Error(), "Failed to retrieve pending compactions: Error collecting metrics") {
			t.Errorf("%s: GetPendingCompactions err = %v", desc, err)
		}
	}
	if _, err := failing.CollectPercentRepairedMetrics(ctx, "ks"); err == nil || !strings.Contains(err.Error(), "Unexpected code 500") {
		t.Errorf("500: err = %v, want Unexpected code 500", err)
	}
}

// A parse error (an empty name part) comes back from the collect method, where Java throws.
func TestMetricsProxy_parseErrorPropagates(t *testing.T) {
	_, err := newTestMetricsProxy().parsePrometheusMetrics(threadPoolMetricsPrefix,
		threadPoolMetricsPrefix+"_a__b{pool_name=\"p\"} 1.0\n", nil)
	if err == nil {
		t.Error("parsePrometheusMetrics with an empty name part: want an error")
	}
}
