package metrics

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

const (
	rr       = "io.cassandrareaper.service.RepairRunner"
	rss      = "io.cassandrareaper.service.RepairScheduleService"
	sr       = "io.cassandrareaper.service.SegmentRunner"
	cluster  = "test-cluster"
	keyspace = "ks1"
	unit1    = "11111111-1111-1111-1111-111111111111"
	unit2    = "22222222-2222-2222-2222-222222222222"
	schedule = "33333333-3333-3333-3333-333333333333"
	host     = "127-0-0-1"
)

func discardLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

func mustGauge(t *testing.T, r *DropwizardRegistry, name string, v float64) {
	t.Helper()
	if err := r.Gauge(name, func() float64 { return v }); err != nil {
		t.Fatal(err)
	}
}

func updateTimer(r *DropwizardRegistry, name string, millis ...int64) {
	tm := r.Timer(name).(DwTimer)
	for _, m := range millis {
		tm.Update(time.Duration(m) * time.Millisecond)
	}
}

// goldenRegistry registers what PromGoldenFixture.java does, with the same values.
func goldenRegistry(t *testing.T) *DropwizardRegistry {
	r := NewDropwizardRegistry()
	mustGauge(t, r, Name(rr, "segmentsDone", cluster, keyspace, unit1), 3)
	mustGauge(t, r, Name(rr, "segmentsTotal", cluster, keyspace, unit1), 10)
	mustGauge(t, r, Name(rr, "millisSinceLastRepair", cluster, keyspace, unit1), 123456)
	mustGauge(t, r, Name(rr, "repairProgress", cluster, keyspace, unit1), 0.3)
	mustGauge(t, r, Name(rr, "segmentsDone", cluster, keyspace, unit2), 5)
	mustGauge(t, r, Name(rr, "segmentsTotal", cluster, keyspace, unit2), 20)
	mustGauge(t, r, Name(rr, "millisSinceLastRepair", cluster, keyspace, unit2), 654321)
	mustGauge(t, r, Name(rr, "repairProgress", cluster, keyspace, unit2), 0.25)
	mustGauge(t, r, Name(rr, "segmentsDone", cluster, unit1), 3)
	mustGauge(t, r, Name(rr, "segmentsTotal", cluster, unit1), 10)
	mustGauge(t, r, Name(rr, "millisSinceLastRepair", cluster, unit1), 123456)
	mustGauge(t, r, Name(rr, "repairProgress", cluster, unit1), 0.3)
	r.Ignore(Name(rr, "repairProgress", cluster, unit1))
	r.Ignore(Name(rr, "millisSinceLastRepair", cluster, unit1))

	mustGauge(t, r, Name(rss, "millisSinceLastRepairForSchedule", cluster, keyspace, schedule), 86400000)
	mustGauge(t, r, Name(rss, "unfulfilledRepairSchedule", cluster, keyspace, schedule), 1)

	r.Counter(Name(sr, "postpone", host, cluster, keyspace)).Inc()
	r.Counter(Name(sr, "postpone", host, cluster, keyspace)).Inc()
	r.Counter(Name(sr, "abort", host)).Inc()
	r.Counter(Name(sr, "takeLead", "failed")).Inc()
	updateTimer(r, Name(sr, "runRepair", host, cluster, keyspace), 150, 2000, 45)
	updateTimer(r, Name(sr, "repairing", host, cluster, keyspace), 1000, 3000, 2000)
	updateTimer(r, Name(sr, "takeLead"))
	for _, v := range []int64{120, 80, 100} {
		r.Histogram(Name(sr, "openFiles")).Update(v)
	}

	r.Counter("io.cassandrareaper.service.RepairManager.repairDone.DONE").Inc()
	r.Counter("io.cassandrareaper.service.RepairManager.repairDone.DONE").Inc()
	r.Counter("io.cassandrareaper.management.ICassandraManagementProxy.connections.127x0x0x1").Inc()
	mustGauge(t, r, "io.cassandrareaper.management.http.HttpManagementConnectionFactory.openHttpManagementConnections", 1)
	updateTimer(r, "io.cassandrareaper.service.Heart.updatingNodeMetrics", 250)
	return r
}

// scrape gathers the exporter alone and returns the text exposition.
func scrape(t *testing.T, r *DropwizardRegistry) string {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(NewExporter(r, discardLogger()))
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	var b bytes.Buffer
	for _, mf := range mfs {
		if _, err := expfmt.MetricFamilyToText(&b, mf); err != nil {
			t.Fatal(err)
		}
	}
	return b.String()
}

func parse(t *testing.T, text string) map[string]*dto.MetricFamily {
	t.Helper()
	p := expfmt.NewTextParser(model.UTF8Validation)
	mfs, err := p.TextToMetricFamilies(strings.NewReader(text))
	if err != nil {
		t.Fatalf("parse: %v\n%s", err, text)
	}
	return mfs
}

// labelKey is a metric's labels other than quantile, sorted, as one string.
func labelKey(m *dto.Metric) string {
	var parts []string
	for _, l := range m.GetLabel() {
		if l.GetName() != "quantile" {
			parts = append(parts, l.GetName()+"="+l.GetValue())
		}
	}
	slices.Sort(parts)
	return strings.Join(parts, ",")
}

func closeEnough(a, b float64) bool {
	return a == b || math.Abs(a-b) <= 1e-9*math.Max(math.Abs(a), math.Abs(b))
}

// compareFamilies reports how got differs from want: family names, types, label sets and
// values (exact for gauges, 1e-9 relative for summary quantiles). HELP is not compared, and
// neither is a summary's _sum: simpleclient writes none, client_golang always writes one.
func compareFamilies(want, got map[string]*dto.MetricFamily) []string {
	var diffs []string
	for name := range want {
		if _, ok := got[name]; !ok {
			diffs = append(diffs, "missing family "+name)
		}
	}
	for name := range got {
		if _, ok := want[name]; !ok {
			diffs = append(diffs, "extra family "+name)
		}
	}
	for name, w := range want {
		g, ok := got[name]
		if !ok {
			continue
		}
		if w.GetType() != g.GetType() {
			diffs = append(diffs, fmt.Sprintf("%s: type %v, want %v", name, g.GetType(), w.GetType()))
			continue
		}
		gm := map[string]*dto.Metric{}
		for _, m := range g.GetMetric() {
			gm[labelKey(m)] = m
		}
		if len(gm) != len(w.GetMetric()) {
			diffs = append(diffs, fmt.Sprintf("%s: %d label sets, want %d", name, len(gm), len(w.GetMetric())))
		}
		for _, wm := range w.GetMetric() {
			k := labelKey(wm)
			m, ok := gm[k]
			if !ok {
				diffs = append(diffs, fmt.Sprintf("%s{%s}: missing", name, k))
				continue
			}
			switch w.GetType() {
			case dto.MetricType_GAUGE:
				if m.GetGauge().GetValue() != wm.GetGauge().GetValue() {
					diffs = append(diffs, fmt.Sprintf("%s{%s} = %v, want %v", name, k, m.GetGauge().GetValue(), wm.GetGauge().GetValue()))
				}
			case dto.MetricType_SUMMARY:
				ws, gs := wm.GetSummary(), m.GetSummary()
				if ws.GetSampleCount() != gs.GetSampleCount() {
					diffs = append(diffs, fmt.Sprintf("%s{%s} count = %d, want %d", name, k, gs.GetSampleCount(), ws.GetSampleCount()))
				}
				gq := map[float64]float64{}
				for _, q := range gs.GetQuantile() {
					gq[q.GetQuantile()] = q.GetValue()
				}
				if len(gq) != len(ws.GetQuantile()) {
					diffs = append(diffs, fmt.Sprintf("%s{%s}: %d quantiles, want %d", name, k, len(gq), len(ws.GetQuantile())))
				}
				for _, q := range ws.GetQuantile() {
					if v, ok := gq[q.GetQuantile()]; !ok || !closeEnough(v, q.GetValue()) {
						diffs = append(diffs, fmt.Sprintf("%s{%s} quantile %v = %v, want %v", name, k, q.GetQuantile(), v, q.GetValue()))
					}
				}
			default:
				diffs = append(diffs, fmt.Sprintf("%s: unexpected type %v", name, w.GetType()))
			}
		}
	}
	slices.Sort(diffs)
	return diffs
}

// TestExporter_golden compares the exporter with Java's DropwizardExports output for the same
// registry (testdata/javaprom/golden.txt). The comparison is semantic, after parsing both with
// expfmt: client_golang does not format like simpleclient 0.x (float formatting, label order,
// trailing commas, family order), and Prometheus parses both alike.
func TestExporter_golden(t *testing.T) {
	golden, err := os.ReadFile("testdata/javaprom/golden.txt")
	if err != nil {
		t.Fatal(err)
	}
	text := scrape(t, goldenRegistry(t))
	if diffs := compareFamilies(parse(t, string(golden)), parse(t, text)); len(diffs) > 0 {
		t.Fatalf("exporter differs from Java's golden:\n%s\n\nGo output:\n%s", strings.Join(diffs, "\n"), text)
	}
}

func TestExporter_twoRunsOneFamily(t *testing.T) {
	mfs := parse(t, scrape(t, goldenRegistry(t)))
	mf := mfs["io_cassandrareaper_service_RepairRunner_segmentsDone"]
	var ids []string
	for _, m := range mf.GetMetric() {
		for _, l := range m.GetLabel() {
			if l.GetName() == "repairid" {
				ids = append(ids, l.GetValue())
			}
		}
	}
	slices.Sort(ids)
	if !slices.Equal(ids, []string{unit1, unit2}) {
		t.Fatalf("segmentsDone repairids = %v, want %v", ids, []string{unit1, unit2})
	}
}

func TestExporter_helpAndSum(t *testing.T) {
	mfs := parse(t, scrape(t, goldenRegistry(t)))
	mf := mfs["io_cassandrareaper_service_RepairRunner_segmentsDone"]
	want := "Generated from Dropwizard metric import (metric=" + Name(rr, "segmentsDone", cluster, keyspace, unit1) +
		", type=com.codahale.metrics.Gauge)"
	if mf.GetHelp() != want {
		t.Errorf("HELP = %q, want %q (the first name of the family)", mf.GetHelp(), want)
	}
	// _sum is the sum of every value, in seconds for timers.
	s := mfs["io_cassandrareaper_service_SegmentRunner_runRepair"].GetMetric()[0].GetSummary()
	if !closeEnough(s.GetSampleSum(), 2.195) {
		t.Errorf("runRepair _sum = %v, want 2.195", s.GetSampleSum())
	}
	h := mfs["io_cassandrareaper_service_SegmentRunner_openFiles"].GetMetric()[0].GetSummary()
	if h.GetSampleSum() != 300 {
		t.Errorf("openFiles _sum = %v, want 300", h.GetSampleSum())
	}
}

func TestExporter_ignoreAndUnignore(t *testing.T) {
	r := goldenRegistry(t)
	const fam = "io_cassandrareaper_service_RepairRunner_repairProgress_test_cluster_11111111_1111_1111_1111_111111111111"
	if _, ok := parse(t, scrape(t, r))[fam]; ok {
		t.Fatalf("ignored %s exported", fam)
	}
	r.Unignore(Name(rr, "repairProgress", cluster, unit1))
	mf, ok := parse(t, scrape(t, r))[fam]
	if !ok {
		t.Fatalf("%s absent after Unignore", fam)
	}
	if got := mf.GetMetric()[0]; len(got.GetLabel()) != 0 || got.GetGauge().GetValue() != 0.3 {
		t.Fatalf("%s = %v, want 0.3 with no labels", fam, got)
	}
}

func TestExporter_nanGaugeSkipped(t *testing.T) {
	r := goldenRegistry(t)
	mustGauge(t, r, Name(rss, "unfulfilledRepairSchedule", cluster, keyspace, "deleted"), math.NaN())
	mustGauge(t, r, "nan.alone", math.NaN())
	mfs := parse(t, scrape(t, r))
	if got := len(mfs["io_cassandrareaper_service_RepairScheduleService_unfulfilledRepairSchedule"].GetMetric()); got != 1 {
		t.Fatalf("unfulfilledRepairSchedule has %d samples, want 1 (NaN skipped)", got)
	}
	if _, ok := mfs["nan_alone"]; ok {
		t.Fatal("NaN gauge exported")
	}
	if _, ok := mfs["io_cassandrareaper_service_SegmentRunner_runRepair"]; !ok {
		t.Fatal("other samples missing")
	}
}

func TestExporter_panickingGaugeSkipped(t *testing.T) {
	r := NewDropwizardRegistry()
	if err := r.Gauge("boom", func() float64 { panic("gone") }); err != nil {
		t.Fatal(err)
	}
	mustGauge(t, r, "ok", 1)
	mfs := parse(t, scrape(t, r))
	if _, ok := mfs["boom"]; ok {
		t.Fatal("panicking gauge exported")
	}
	if _, ok := mfs["ok"]; !ok {
		t.Fatal("other gauge missing")
	}
}

func TestExporter_collisionsSkipped(t *testing.T) {
	r := NewDropwizardRegistry()
	// Both sanitise to a_b with no labels: the first (sorted) wins.
	mustGauge(t, r, "a-b", 1)
	mustGauge(t, r, "a.b", 2)
	// A timer whose family a gauge already took: Java writes a broken family; Go skips it.
	mustGauge(t, r, "x.y", 3)
	updateTimer(r, "x-y", 5)
	mfs := parse(t, scrape(t, r))
	if got := mfs["a_b"].GetMetric(); len(got) != 1 || got[0].GetGauge().GetValue() != 1 {
		t.Fatalf("a_b = %v, want one sample 1", got)
	}
	if got := mfs["x_y"]; got.GetType() != dto.MetricType_GAUGE || len(got.GetMetric()) != 1 {
		t.Fatalf("x_y = %v, want the gauge alone", got)
	}
}

func TestExporter_counterAndSummaryOrderFollowsJava(t *testing.T) {
	// Java adds gauges, then counters, then histograms, then timers: a counter and a gauge
	// sharing a family name take the gauge's HELP.
	r := NewDropwizardRegistry()
	r.Counter("z.b").Inc()
	mustGauge(t, r, "z-b", 2)
	mf := parse(t, scrape(t, r))["z_b"]
	if !strings.Contains(mf.GetHelp(), "metric=z-b,") || len(mf.GetMetric()) != 1 || mf.GetMetric()[0].GetGauge().GetValue() != 2 {
		t.Fatalf("z_b = %v, want the gauge z-b", mf)
	}
}

func TestExporter_concurrentRegistrationAndScrape(t *testing.T) {
	r := goldenRegistry(t)
	reg := prometheus.NewRegistry()
	reg.MustRegister(NewExporter(r, discardLogger()))
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := range 4 {
		wg.Go(func() {
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				name := Name(rr, "segmentsDone", cluster, keyspace, fmt.Sprintf("u%d-%d", i, n%5))
				_ = r.Gauge(name, func() float64 { return float64(n) })
				r.Ignore(name)
				r.Unignore(name)
				r.Counter(Name(sr, "postpone", fmt.Sprint(i), cluster, keyspace)).Inc()
				r.Timer(Name(sr, "runRepair", fmt.Sprint(i), cluster, keyspace)).Time()()
				r.Remove(name)
			}
		})
	}
	for range 50 {
		if _, err := reg.Gather(); err != nil {
			t.Errorf("Gather: %v", err)
		}
	}
	close(stop)
	wg.Wait()
}

func TestHandler(t *testing.T) {
	h := Handler(goldenRegistry(t), discardLogger())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/prometheusMetrics", nil))
	body, _ := io.ReadAll(rec.Body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, body)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Errorf("Content-Type = %q, want text/plain; version=0.0.4...", ct)
	}
	for _, want := range []string{"go_goroutines", "process_", "io_cassandrareaper_service_RepairRunner_segmentsDone{"} {
		if !bytes.Contains(body, []byte(want)) {
			t.Errorf("body lacks %q", want)
		}
	}
}
