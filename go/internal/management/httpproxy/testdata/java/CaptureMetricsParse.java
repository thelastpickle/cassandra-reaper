// Records what Java's HttpMetricsProxy.parsePrometheusMetrics returns for the recorded /metrics
// bodies, Java's own prom-metrics.txt sample and the hand-written edge cases, for RGO-17's
// TestParsePrometheusMetrics_javaGolden. See README.md next to this file.

import com.datastax.mgmtapi.client.api.DefaultApi;
import com.datastax.mgmtapi.client.invoker.ApiClient;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.cassandrareaper.core.Cluster;
import io.cassandrareaper.core.GenericMetric;
import io.cassandrareaper.core.Node;
import io.cassandrareaper.management.http.HttpCassandraManagementProxy;
import io.cassandrareaper.management.http.HttpMetricsProxy;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import okhttp3.OkHttpClient;

public class CaptureMetricsParse {

  // HttpMetricsProxy's package-private constants, by the short name used in file names.
  static final String THREAD_POOLS = "org_apache_cassandra_metrics_thread_pools";
  static final String PENDING_TASKS = "org_apache_cassandra_metrics_thread_pools_pending_tasks";
  static final String DROPPED_MESSAGE = "org_apache_cassandra_metrics_dropped_message";
  static final String CLIENT_REQUEST_LATENCY = "org_apache_cassandra_metrics_client_request_latency";
  static final String PERCENT_REPAIRED = "org_apache_cassandra_metrics_table_percent_repaired";

  public static void main(String[] args) throws Exception {
    Path testdata = Paths.get(args[0]);
    Path promSample = Paths.get(args[1]);

    ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
    try {
      Node node =
          Node.builder()
              .withHostname("127.0.0.1")
              .withCluster(
                  Cluster.builder()
                      .withName("test")
                      .withSeedHosts(Collections.singleton("127.0.0.1"))
                      .build())
              .build();
      HttpCassandraManagementProxy proxy =
          new HttpCassandraManagementProxy(
              null,
              "/",
              InetSocketAddress.createUnresolved("127.0.0.1", 8080),
              executor,
              new DefaultApi(new ApiClient().setBasePath("http://127.0.0.1:8080")),
              9000,
              node,
              new OkHttpClient.Builder(),
              false);
      HttpMetricsProxy metrics = HttpMetricsProxy.create(proxy, node);

      Path pending = testdata.resolve("metrics_pending_tasks.txt");
      Path percent = testdata.resolve("metrics_percent_repaired.txt");
      Path edge = testdata.resolve("metrics_edge_cases.txt");

      capture(metrics, testdata, pending, "pending_tasks", PENDING_TASKS, null);
      capture(metrics, testdata, pending, "thread_pools", THREAD_POOLS, null);
      capture(metrics, testdata, percent, "percent_repaired", PERCENT_REPAIRED, "reaper_test");
      capture(metrics, testdata, promSample, "thread_pools", THREAD_POOLS, null);
      capture(metrics, testdata, promSample, "pending_tasks", PENDING_TASKS, null);
      capture(metrics, testdata, promSample, "dropped_message", DROPPED_MESSAGE, null);
      capture(metrics, testdata, promSample, "client_request_latency", CLIENT_REQUEST_LATENCY, null);
      capture(metrics, testdata, edge, "thread_pools", THREAD_POOLS, null);
      capture(metrics, testdata, edge, "percent_repaired", PERCENT_REPAIRED, "ks");
    } finally {
      executor.shutdownNow();
    }
  }

  private static void capture(
      HttpMetricsProxy metrics, Path out, Path input, String shortName, String prefix, String keyspace)
      throws Exception {
    String body = new String(Files.readAllBytes(input), StandardCharsets.UTF_8);
    List<GenericMetric> parsed =
        metrics.parsePrometheusMetrics(prefix, body, Optional.ofNullable(keyspace));
    List<Map<String, Object>> rows = new ArrayList<>();
    for (GenericMetric m : parsed) {
      Map<String, Object> row = new LinkedHashMap<>();
      row.put("metricType", m.getMetricType());
      row.put("metricScope", m.getMetricScope());
      row.put("metricName", m.getMetricName());
      row.put("metricAttribute", m.getMetricAttribute());
      row.put("value", m.getValue());
      rows.add(row);
    }
    String base = input.getFileName().toString().replaceFirst("\\.txt$", "");
    Path file = out.resolve("metrics_java_parse_" + base + "_" + shortName + ".json");
    new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT).writeValue(file.toFile(), rows);
    System.out.println("captured " + file.getFileName() + " (" + rows.size() + " metrics)");
  }
}
