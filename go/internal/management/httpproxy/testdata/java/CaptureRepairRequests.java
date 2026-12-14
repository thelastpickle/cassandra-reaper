// Captures the PUT /api/v2/repairs bodies that Java's HttpCassandraManagementProxy.triggerRepair
// sends, for RGO-16's TestTriggerRepair_javaBodies. See README.md next to this file.

import com.datastax.mgmtapi.client.api.DefaultApi;
import com.datastax.mgmtapi.client.invoker.ApiClient;
import com.sun.net.httpserver.HttpServer;
import io.cassandrareaper.core.RepairType;
import io.cassandrareaper.management.http.HttpCassandraManagementProxy;
import io.cassandrareaper.service.RingRange;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.cassandra.repair.RepairParallelism;

public class CaptureRepairRequests {

  public static void main(String[] args) throws Exception {
    Path out = Paths.get(args[0]);
    AtomicReference<byte[]> lastBody = new AtomicReference<>();

    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/api/v2/repairs",
        exchange -> {
          if (!"PUT".equals(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(405, -1);
            exchange.close();
            return;
          }
          try (InputStream in = exchange.getRequestBody()) {
            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            in.transferTo(buf);
            lastBody.set(buf.toByteArray());
          }
          byte[] resp = "{\"repair_id\":\"repair-1\"}".getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, resp.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(resp);
          }
        });
    server.start();

    ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
    try {
      ApiClient apiClient =
          new ApiClient().setBasePath("http://127.0.0.1:" + server.getAddress().getPort());
      DefaultApi api = new DefaultApi(apiClient);
      HttpCassandraManagementProxy proxy =
          new HttpCassandraManagementProxy(
              null,
              "/",
              InetSocketAddress.createUnresolved("localhost", 8080),
              executor,
              api,
              9000,
              null,
              (io.cassandrareaper.management.http.HttpMetricsProxy) null);

      RingRange r1 = new RingRange(BigInteger.valueOf(-10), BigInteger.valueOf(10));
      RingRange r2 = new RingRange(BigInteger.valueOf(100), BigInteger.valueOf(200));
      BigInteger two63 = BigInteger.ONE.shiftLeft(63);
      BigInteger two64 = BigInteger.ONE.shiftLeft(64);
      RingRange overflow =
          new RingRange(two63.add(BigInteger.valueOf(5)), two64.subtract(BigInteger.ONE));

      capture(proxy, lastBody, out, "subrange_full", RepairParallelism.PARALLEL,
          Arrays.asList("t1", "t2"), RepairType.SUBRANGE_FULL, Arrays.asList("dc1"),
          Arrays.asList(r1, r2), 1);
      capture(proxy, lastBody, out, "incremental", RepairParallelism.SEQUENTIAL,
          Arrays.asList("t1"), RepairType.INCREMENTAL, Collections.emptyList(),
          Arrays.asList(r1, r2), 2);
      capture(proxy, lastBody, out, "subrange_incremental", RepairParallelism.DATACENTER_AWARE,
          Arrays.asList("t1"), RepairType.SUBRANGE_INCREMENTAL, Collections.emptyList(),
          Arrays.asList(r1), 4);
      capture(proxy, lastBody, out, "no_tables", RepairParallelism.PARALLEL,
          Collections.emptyList(), RepairType.SUBRANGE_FULL, Collections.emptyList(),
          Arrays.asList(r1), 1);
      capture(proxy, lastBody, out, "token_overflow", RepairParallelism.PARALLEL,
          Arrays.asList("t1"), RepairType.SUBRANGE_FULL, Collections.emptyList(),
          Arrays.asList(overflow), 1);
    } finally {
      executor.shutdownNow();
      server.stop(0);
    }
  }

  private static void capture(
      HttpCassandraManagementProxy proxy,
      AtomicReference<byte[]> lastBody,
      Path out,
      String name,
      RepairParallelism parallelism,
      List<String> tables,
      RepairType type,
      List<String> datacenters,
      List<RingRange> tokens,
      int threads)
      throws Exception {
    lastBody.set(null);
    proxy.triggerRepair(
        "ks", parallelism, tables, type, datacenters,
        (repairNumber, progress, message, p) -> {}, tokens, threads);
    byte[] body = lastBody.get();
    if (body == null) {
      throw new IllegalStateException("no body captured for " + name);
    }
    Path file = out.resolve("put_repair_v2_" + name + ".json");
    Files.write(file, body);
    System.out.println("captured " + file.getFileName());
  }
}
