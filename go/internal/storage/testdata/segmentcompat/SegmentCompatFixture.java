/*
 * Generates go/internal/storage/testdata/segmentcompat/fixture.json from Java's repair segment
 * DAO. See README.md in this directory for how to build and run it. Not part of the Maven build.
 */
package io.cassandrareaper.storage;

import io.cassandrareaper.core.Cluster;
import io.cassandrareaper.core.RepairRun;
import io.cassandrareaper.core.RepairSegment;
import io.cassandrareaper.core.RepairUnit;
import io.cassandrareaper.core.Segment;
import io.cassandrareaper.service.RingRange;
import io.cassandrareaper.storage.sqlite.UuidUtil;

import java.io.File;
import java.math.BigInteger;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.datastax.oss.driver.api.core.uuid.Uuids;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.cassandra.repair.RepairParallelism;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;

public final class SegmentCompatFixture {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String CLUSTER = "segments";
  private static final DateTime START = new DateTime(2026, 12, 14, 10, 0, 0, 123, DateTimeZone.UTC);
  private static final DateTime END = START.plusMinutes(5);
  private static final UUID HOST_ID = UUID.fromString("6f1c1a52-1b3e-4c4f-9a39-0d1e2f3a4b5c");

  private SegmentCompatFixture() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 1) {
      throw new IllegalArgumentException("usage: SegmentCompatFixture <output.json>");
    }
    File dir = Files.createTempDirectory("segmentcompat").toFile();
    ObjectNode root = MAPPER.createObjectNode();
    ArrayNode inputs = root.putArray("inputs");
    MemoryStorageFacade storage = new MemoryStorageFacade(dir.getAbsolutePath());
    try {
      storage.getClusterDao().addCluster(
          Cluster.builder()
              .withName(CLUSTER)
              .withPartitioner("org.apache.cassandra.dht.Murmur3Partitioner")
              .withSeedHosts(Collections.singleton("127.0.0.1"))
              .withState(Cluster.State.ACTIVE)
              .build());
      RepairUnit unit =
          storage.getRepairUnitDao().addRepairUnit(
              RepairUnit.builder()
                  .clusterName(CLUSTER)
                  .keyspaceName("ks")
                  .columnFamilies(new LinkedHashSet<>(Arrays.asList("t1")))
                  .incrementalRepair(false)
                  .subrangeIncrementalRepair(false)
                  .nodes(Collections.emptySet())
                  .datacenters(Collections.emptySet())
                  .blacklistedTables(Collections.emptySet())
                  .repairThreadCount(1)
                  .timeout(30));
      RepairRun run =
          storage.getRepairRunDao().addRepairRun(
              RepairRun.builder(CLUSTER, unit.getId())
                  .intensity(0.5)
                  .segmentCount(5)
                  .repairParallelism(RepairParallelism.PARALLEL)
                  .tables(Collections.singleton("t1")),
              Collections.emptyList());
      UUID runId = run.getId();

      List<RepairSegment.Builder> builders = new ArrayList<>();
      // (a) a single Murmur3 range, replicas in non-sorted insertion order, NOT_STARTED.
      builders.add(
          segment(unit, inputs, "a", replicas("127.0.0.2", "dc1", "127.0.0.1", "dc1"),
              "-100", "100"));
      // (b) three ranges, the last one reaching Long.MAX_VALUE.
      builders.add(
          segment(unit, inputs, "b", replicas("127.0.0.3", "dc2"),
              "-9223372036854775808", "-9223372036854775000",
              "0", "100",
              "9223372036854775000", "9223372036854775807"));
      // (c) a RandomPartitioner range above 2^63.
      builders.add(
          segment(unit, inputs, "c", replicas("127.0.0.1", "dc1"),
              "18446744073709551616", "170141183460469231731687303715884105727"));
      // (d) updated below through updateRepairSegment.
      builders.add(segment(unit, inputs, "d", replicas("127.0.0.4", "dc1"), "200", "300"));
      // (e) hostID set.
      RepairSegment.Builder e =
          segment(unit, inputs, "e", replicas("127.0.0.5", "dc1"), "300", "400");
      e.withHostID(HOST_ID);
      ((ObjectNode) inputs.get(inputs.size() - 1)).put("host_id", HOST_ID.toString());
      builders.add(e);
      storage.getRepairSegmentDao().addRepairSegments(builders, runId);

      List<RepairSegment> added = new ArrayList<>(storage.getRepairSegmentDao().getRepairSegmentsForRun(runId));
      RepairSegment d = added.get(3);
      storage.getRepairSegmentDao().updateRepairSegment(
          d.with()
              .withCoordinatorHost("127.0.0.9")
              .withStartTime(START)
              .withEndTime(END)
              .withFailCount(2)
              .withState(RepairSegment.State.DONE)
              .withId(d.getId())
              .build());
      ObjectNode dUpdate = ((ObjectNode) inputs.get(3)).putObject("update");
      dUpdate.put("coordinator_host", "127.0.0.9");
      dUpdate.put("start_time", START.getMillis());
      dUpdate.put("end_time", END.getMillis());
      dUpdate.put("fail_count", 2);
      dUpdate.put("state", "DONE");

      // A legacy row, as written before token_ranges was filled in.
      try (PreparedStatement ps =
          storage.getSqliteConnection().prepareStatement(
              "INSERT INTO repair_segment (id, run_id, repair_unit_id, start_token, end_token, "
                  + "token_ranges, state, coordinator_host, start_time, end_time, fail_count, "
                  + "replicas, host_id) VALUES (?, ?, ?, '500', '600', '[]', 'NOT_STARTED', NULL, "
                  + "NULL, NULL, 0, '{\"127.0.0.6\":\"dc1\"}', NULL)")) {
        ps.setBytes(1, UuidUtil.toBytes(Uuids.timeBased()));
        ps.setBytes(2, UuidUtil.toBytes(runId));
        ps.setBytes(3, UuidUtil.toBytes(unit.getId()));
        ps.executeUpdate();
      }

      ArrayNode expected = root.putArray("expected");
      for (RepairSegment s : storage.getRepairSegmentDao().getRepairSegmentsForRun(runId)) {
        expected.add(view(s));
      }
    } finally {
      storage.stop();
    }

    try (Connection c =
        DriverManager.getConnection("jdbc:sqlite:" + new File(dir, "reaper.db").getAbsolutePath())) {
      dump(c, "cluster", root.putArray("cluster_rows"));
      dump(c, "repair_unit", root.putArray("repair_unit_rows"));
      dump(c, "repair_run", root.putArray("repair_run_rows"));
      dump(c, "repair_segment", root.putArray("repair_segment_rows"));
    }

    MAPPER.writerWithDefaultPrettyPrinter().writeValue(new File(args[0]), root);
    // The storage facade leaves a non-daemon scheduler thread running after stop().
    System.exit(0);
  }

  private static Map<String, String> replicas(String... kv) {
    Map<String, String> m = new LinkedHashMap<>();
    for (int i = 0; i < kv.length; i += 2) {
      m.put(kv[i], kv[i + 1]);
    }
    return m;
  }

  // A NOT_STARTED segment builder over the given (start, end) token pairs, recorded in inputs.
  private static RepairSegment.Builder segment(
      RepairUnit unit, ArrayNode inputs, String name, Map<String, String> replicas, String... tokens) {
    List<RingRange> ranges = new ArrayList<>();
    ObjectNode in = inputs.addObject().put("case", name);
    ArrayNode r = in.putArray("ranges");
    for (int i = 0; i < tokens.length; i += 2) {
      ranges.add(new RingRange(new BigInteger(tokens[i]), new BigInteger(tokens[i + 1])));
      r.addArray().add(tokens[i]).add(tokens[i + 1]);
    }
    ObjectNode rep = in.putObject("replicas");
    replicas.forEach(rep::put);
    return RepairSegment.builder(
        Segment.builder().withTokenRanges(ranges).withReplicas(replicas).build(), unit.getId());
  }

  private static ObjectNode view(RepairSegment s) {
    ObjectNode o = MAPPER.createObjectNode();
    o.put("id", s.getId().toString());
    o.put("run_id", s.getRunId().toString());
    o.put("repair_unit_id", s.getRepairUnitId().toString());
    o.put("start_token", s.getStartToken().toString());
    o.put("end_token", s.getEndToken().toString());
    ArrayNode ranges = o.putArray("ranges");
    for (RingRange r : s.getTokenRange().getTokenRanges()) {
      ranges.addArray().add(r.getStart().toString()).add(r.getEnd().toString());
    }
    ObjectNode rep = o.putObject("replicas");
    s.getReplicas().forEach(rep::put);
    o.put("state", s.getState().name());
    o.put("coordinator_host", s.getCoordinatorHost());
    if (s.getStartTime() != null) {
      o.put("start_time", s.getStartTime().getMillis());
    } else {
      o.putNull("start_time");
    }
    if (s.getEndTime() != null) {
      o.put("end_time", s.getEndTime().getMillis());
    } else {
      o.putNull("end_time");
    }
    o.put("fail_count", s.getFailCount());
    o.put("host_id", s.getHostID() != null ? s.getHostID().toString() : null);
    return o;
  }

  // Every row of table in rowid order; each column as {name, type: typeof(col), value}.
  private static void dump(Connection c, String table, ArrayNode out) throws SQLException {
    List<String> cols = new ArrayList<>();
    try (Statement s = c.createStatement();
        ResultSet rs = s.executeQuery("PRAGMA table_info(" + table + ")")) {
      while (rs.next()) {
        cols.add(rs.getString("name"));
      }
    }
    StringBuilder q = new StringBuilder("SELECT ");
    for (int i = 0; i < cols.size(); i++) {
      q.append(i > 0 ? ", " : "").append("typeof(").append(cols.get(i)).append("), ").append(cols.get(i));
    }
    q.append(" FROM ").append(table).append(" ORDER BY rowid");
    try (Statement s = c.createStatement();
        ResultSet rs = s.executeQuery(q.toString())) {
      while (rs.next()) {
        ArrayNode row = out.addArray();
        for (int i = 0; i < cols.size(); i++) {
          String type = rs.getString(2 * i + 1);
          ObjectNode col = row.addObject().put("name", cols.get(i)).put("type", type);
          switch (type) {
            case "null":
              col.putNull("value");
              break;
            case "integer":
              col.put("value", rs.getLong(2 * i + 2));
              break;
            case "real":
              col.put("value", rs.getDouble(2 * i + 2));
              break;
            case "blob":
              StringBuilder hex = new StringBuilder();
              for (byte x : rs.getBytes(2 * i + 2)) {
                hex.append(String.format("%02x", x));
              }
              col.put("value", hex.toString());
              break;
            default:
              col.put("value", rs.getString(2 * i + 2));
          }
        }
      }
    }
  }
}
