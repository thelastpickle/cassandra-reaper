package io.cassandrareaper.metrics;

import java.io.FileWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

import com.codahale.metrics.Gauge;
import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.Timer;
import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.dropwizard.DropwizardExports;
import io.prometheus.client.exporter.common.TextFormat;

/**
 * Writes golden.txt: what Reaper's Prometheus exporter (DropwizardExports with
 * PrometheusMetricsFilter and PrometheusMetricsConfiguration's sample builder, as wired in
 * ReaperApplication.run) produces for a registry populated like a running repair. The Go test
 * internal/metrics/exporter_test.go registers the same metrics with the same values.
 */
public final class PromGoldenFixture {

  static final String RR = "io.cassandrareaper.service.RepairRunner";
  static final String RSS = "io.cassandrareaper.service.RepairScheduleService";
  static final String SR = "io.cassandrareaper.service.SegmentRunner";
  static final String CLUSTER = "test-cluster";
  static final String KEYSPACE = "ks1";
  static final String UNIT1 = "11111111-1111-1111-1111-111111111111";
  static final String UNIT2 = "22222222-2222-2222-2222-222222222222";
  static final String SCHEDULE = "33333333-3333-3333-3333-333333333333";
  static final String HOST = "127-0-0-1";

  private PromGoldenFixture() {}

  static void gauge(MetricRegistry r, String name, Number value) {
    r.register(name, (Gauge<Number>) () -> value);
  }

  static void timer(MetricRegistry r, String name, long... millis) {
    Timer t = r.timer(name);
    for (long m : millis) {
      t.update(m, TimeUnit.MILLISECONDS);
    }
  }

  public static void main(String[] args) throws Exception {
    MetricRegistry r = new MetricRegistry();

    // RepairRunner gauges, two runs (repair units) on one cluster and keyspace.
    gauge(r, MetricRegistry.name(RR, "segmentsDone", CLUSTER, KEYSPACE, UNIT1), 3);
    gauge(r, MetricRegistry.name(RR, "segmentsTotal", CLUSTER, KEYSPACE, UNIT1), 10);
    gauge(r, MetricRegistry.name(RR, "millisSinceLastRepair", CLUSTER, KEYSPACE, UNIT1), 123456L);
    gauge(r, MetricRegistry.name(RR, "repairProgress", CLUSTER, KEYSPACE, UNIT1), 0.3);
    gauge(r, MetricRegistry.name(RR, "segmentsDone", CLUSTER, KEYSPACE, UNIT2), 5);
    gauge(r, MetricRegistry.name(RR, "segmentsTotal", CLUSTER, KEYSPACE, UNIT2), 20);
    gauge(r, MetricRegistry.name(RR, "millisSinceLastRepair", CLUSTER, KEYSPACE, UNIT2), 654321L);
    gauge(r, MetricRegistry.name(RR, "repairProgress", CLUSTER, KEYSPACE, UNIT2), 0.25);
    // Per-cluster forms (no mapper config matches: only sanitised); two are ignored.
    gauge(r, MetricRegistry.name(RR, "segmentsDone", CLUSTER, UNIT1), 3);
    gauge(r, MetricRegistry.name(RR, "segmentsTotal", CLUSTER, UNIT1), 10);
    gauge(r, MetricRegistry.name(RR, "millisSinceLastRepair", CLUSTER, UNIT1), 123456L);
    gauge(r, MetricRegistry.name(RR, "repairProgress", CLUSTER, UNIT1), 0.3);
    PrometheusMetricsFilter.ignoreMetric(MetricRegistry.name(RR, "repairProgress", CLUSTER, UNIT1));
    PrometheusMetricsFilter.ignoreMetric(
        MetricRegistry.name(RR, "millisSinceLastRepair", CLUSTER, UNIT1));

    // RepairScheduleService gauges for one schedule.
    gauge(r, MetricRegistry.name(RSS, "millisSinceLastRepairForSchedule", CLUSTER, KEYSPACE, SCHEDULE),
        86400000L);
    gauge(r, MetricRegistry.name(RSS, "unfulfilledRepairSchedule", CLUSTER, KEYSPACE, SCHEDULE), 1);

    // SegmentRunner counters, timers and histogram.
    r.counter(MetricRegistry.name(SR, "postpone", HOST, CLUSTER, KEYSPACE)).inc(2);
    r.counter(MetricRegistry.name(SR, "abort", HOST)).inc();
    r.counter(MetricRegistry.name(SR, "takeLead", "failed")).inc();
    timer(r, MetricRegistry.name(SR, "runRepair", HOST, CLUSTER, KEYSPACE), 150, 2000, 45);
    timer(r, MetricRegistry.name(SR, "repairing", HOST, CLUSTER, KEYSPACE), 1000, 3000, 2000);
    timer(r, MetricRegistry.name(SR, "takeLead"));
    r.histogram(MetricRegistry.name(SR, "openFiles")).update(120);
    r.histogram(MetricRegistry.name(SR, "openFiles")).update(80);
    r.histogram(MetricRegistry.name(SR, "openFiles")).update(100);

    // RepairManager, connection factory and Heart.
    r.counter("io.cassandrareaper.service.RepairManager.repairDone.DONE").inc(2);
    r.counter("io.cassandrareaper.management.ICassandraManagementProxy.connections.127x0x0x1").inc();
    gauge(r,
        "io.cassandrareaper.management.http.HttpManagementConnectionFactory.openHttpManagementConnections",
        1);
    timer(r, "io.cassandrareaper.service.Heart.updatingNodeMetrics", 250);

    CollectorRegistry prom = new CollectorRegistry();
    prom.register(new DropwizardExports(
        r, new PrometheusMetricsFilter(), PrometheusMetricsConfiguration.getCustomSampleMethodBuilder()));
    try (Writer w = new FileWriter(args[0], StandardCharsets.UTF_8)) {
      TextFormat.write004(w, prom.metricFamilySamples());
    }
  }
}
