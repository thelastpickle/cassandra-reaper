/*
 * Generates go/internal/storage/testdata/java-db/reaper.db and golden.json from Java's
 * MemoryStorageFacade. See README.md in this directory. Not part of the Maven build.
 */
package io.cassandrareaper.storage;

import io.cassandrareaper.core.Cluster;
import io.cassandrareaper.core.DiagEventSubscription;
import io.cassandrareaper.core.JmxCredentials;
import io.cassandrareaper.core.RepairRun;
import io.cassandrareaper.core.RepairSchedule;
import io.cassandrareaper.core.RepairSegment;
import io.cassandrareaper.core.RepairUnit;
import io.cassandrareaper.core.Segment;
import io.cassandrareaper.service.RingRange;

import java.io.File;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableList;
import org.apache.cassandra.repair.RepairParallelism;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;

public final class JavaDbFixture {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  // Non-zero millis on purpose: the Go side must keep them.
  private static final DateTime T0 = new DateTime(2026, 12, 1, 10, 0, 0, 123, DateTimeZone.UTC);
  private static final UUID HOST_ID = UUID.fromString("5f1c4e2a-8d3b-4c7e-9a10-2b3c4d5e6f70");

  private static final RepairRun.RunState[] RUN_STATES = RepairRun.RunState.values();

  private JavaDbFixture() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 1) {
      throw new IllegalArgumentException("usage: JavaDbFixture <output dir>");
    }
    File out = new File(args[0]);
    out.mkdirs();
    File dir = Files.createTempDirectory("javadb").toFile();

    Map<String, UUID> unitIds = new LinkedHashMap<>();
    Map<String, UUID> runIds = new LinkedHashMap<>();
    Map<String, UUID> scheduleIds = new LinkedHashMap<>();

    MemoryStorageFacade storage = new MemoryStorageFacade(dir.getAbsolutePath());
    try {
      write(storage, unitIds, runIds, scheduleIds);
    } finally {
      storage.stop();
    }

    ObjectNode root = MAPPER.createObjectNode();
    MemoryStorageFacade reopened = new MemoryStorageFacade(dir.getAbsolutePath());
    try {
      readGolden(reopened, root, unitIds, runIds, scheduleIds);
    } finally {
      reopened.stop();
    }

    File db = new File(dir, "reaper.db");
    try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + db.getAbsolutePath())) {
      dump(
          c,
          "cluster",
          Arrays.asList("name", "properties", "jmx_username", "jmx_password"),
          "name",
          root.putArray("cluster_jmx_rows"));
      dump(c, "diag_event_subscription", columns(c, "diag_event_subscription"), "rowid",
          root.putArray("diag_event_subscription_rows"));
    }
    for (String suffix : new String[] {"-wal", "-journal"}) {
      File side = new File(dir, "reaper.db" + suffix);
      if (side.exists() && side.length() > 0) {
        throw new IllegalStateException(side + " is not empty after close");
      }
    }
    Files.copy(db.toPath(), new File(out, "reaper.db").toPath(), StandardCopyOption.REPLACE_EXISTING);
    MAPPER.writerWithDefaultPrettyPrinter().writeValue(new File(out, "golden.json"), root);
    // The storage facade leaves a non-daemon scheduler thread running after stop().
    System.exit(0);
  }

  // ---------------------------------------------------------------- writing

  private static void write(
      MemoryStorageFacade storage,
      Map<String, UUID> unitIds,
      Map<String, UUID> runIds,
      Map<String, UUID> scheduleIds) {
    storage
        .getClusterDao()
        .addCluster(
            Cluster.builder()
                .withName("seeds")
                .withPartitioner("org.apache.cassandra.dht.Murmur3Partitioner")
                .withSeedHosts(set("10.0.0.2", "10.0.0.1"))
                .withState(Cluster.State.ACTIVE)
                .withLastContact(LocalDate.of(2026, 12, 14))
                .withJmxPort(Cluster.DEFAULT_JMX_PORT)
                .build());
    storage
        .getClusterDao()
        .addCluster(
            Cluster.builder()
                .withName("jmx")
                .withSeedHosts(set("10.1.0.1"))
                .withState(Cluster.State.UNREACHABLE)
                .withLastContact(LocalDate.of(2026, 11, 30))
                .withJmxPort(7100)
                .withJmxCredentials(
                    JmxCredentials.builder().withUsername("admin").withPassword("s3cret").build())
                .build());

    addUnit(storage, unitIds, "full", unit("seeds", "ks_full")
        .columnFamilies(set("tb", "ta"))
        .repairThreadCount(2)
        .timeout(30));
    addUnit(storage, unitIds, "incremental", unit("seeds", "ks_inc").incrementalRepair(true));
    addUnit(storage, unitIds, "subrange_incremental", unit("seeds", "ks_subinc")
        .incrementalRepair(true)
        .subrangeIncrementalRepair(true));
    addUnit(storage, unitIds, "nodes", unit("seeds", "ks_nodes").nodes(set("10.0.0.2", "10.0.0.1")));
    addUnit(storage, unitIds, "datacenters", unit("seeds", "ks_dcs").datacenters(set("dc2", "dc1")));
    addUnit(storage, unitIds, "blacklist", unit("seeds", "ks_bl").blacklistedTables(set("bt2", "bt1")));
    addUnit(storage, unitIds, "jmx_unit", unit("jmx", "ks_jmx").columnFamilies(set("t1")).timeout(90));

    String[] runUnits = {
      "full", "incremental", "subrange_incremental", "nodes", "datacenters", "blacklist", "jmx_unit"
    };
    RepairParallelism[] parallelisms = {
      RepairParallelism.SEQUENTIAL, RepairParallelism.PARALLEL, RepairParallelism.DATACENTER_AWARE
    };
    for (int i = 0; i < RUN_STATES.length; i++) {
      RepairRun.RunState state = RUN_STATES[i];
      String unitName = runUnits[i];
      String clusterName = unitName.equals("jmx_unit") ? "jmx" : "seeds";
      DateTime created = T0.plusMinutes(i).plusMillis(7 * i);
      RepairRun.Builder b =
          RepairRun.builder(clusterName, unitIds.get(unitName))
              .runState(state)
              .creationTime(created)
              .intensity(0.25 + 0.125 * i)
              .segmentCount(4)
              .repairParallelism(parallelisms[i % parallelisms.length])
              .tables(i % 2 == 0 ? set("t2", "t1") : set())
              .adaptiveSchedule(i % 3 == 1)
              .cause("cause " + state.name())
              .owner("owner-" + i)
              .lastEvent("event " + state.name());
      if (state == RepairRun.RunState.ERROR) {
        // null vs empty: Java writes NULL for these.
        b.owner(null).cause(null).lastEvent(null);
      }
      if (state == RepairRun.RunState.DONE) {
        b.owner("").cause("");
      }
      if (state != RepairRun.RunState.NOT_STARTED) {
        b.startTime(created.plusSeconds(30).plusMillis(1));
      }
      if (state == RepairRun.RunState.PAUSED) {
        b.pauseTime(created.plusMinutes(5).plusMillis(2));
      }
      if (state == RepairRun.RunState.ERROR
          || state == RepairRun.RunState.DONE
          || state == RepairRun.RunState.ABORTED
          || state == RepairRun.RunState.DELETED) {
        b.endTime(created.plusHours(1).plusMillis(3));
      }
      RepairRun run =
          storage
              .getRepairRunDao()
              .addRepairRun(b, segments(unitIds.get(unitName), i, state, created));
      runIds.put(state.name(), run.getId());
    }

    RepairSchedule active =
        storage
            .getRepairScheduleDao()
            .addRepairSchedule(
                RepairSchedule.builder(unitIds.get("full"))
                    .state(RepairSchedule.State.ACTIVE)
                    .daysBetween(7)
                    .nextActivation(T0.plusDays(7).plusMillis(11))
                    .runHistory(ImmutableList.of(runIds.get("DONE"), runIds.get("ERROR")))
                    .repairParallelism(RepairParallelism.PARALLEL)
                    .intensity(0.8)
                    .creationTime(T0.minusDays(30).plusMillis(5))
                    .owner("alice")
                    .segmentCountPerNode(64)
                    .lastRun(runIds.get("DONE")));
    scheduleIds.put("active", active.getId());
    RepairSchedule paused =
        storage
            .getRepairScheduleDao()
            .addRepairSchedule(
                RepairSchedule.builder(unitIds.get("nodes"))
                    .state(RepairSchedule.State.PAUSED)
                    .daysBetween(1)
                    .nextActivation(T0.plusDays(1))
                    .repairParallelism(RepairParallelism.SEQUENTIAL)
                    .intensity(1.0)
                    .creationTime(T0.minusDays(3))
                    .owner(null)
                    .pauseTime(T0.plusHours(2).plusMillis(999))
                    .segmentCountPerNode(16));
    scheduleIds.put("paused", paused.getId());
    RepairSchedule adaptive =
        storage
            .getRepairScheduleDao()
            .addRepairSchedule(
                RepairSchedule.builder(unitIds.get("datacenters"))
                    .state(RepairSchedule.State.ACTIVE)
                    .daysBetween(3)
                    .nextActivation(T0.plusDays(3).plusMillis(42))
                    .repairParallelism(RepairParallelism.DATACENTER_AWARE)
                    .intensity(0.5)
                    .creationTime(T0.minusDays(10))
                    .owner("bob")
                    .segmentCountPerNode(32)
                    .adaptive(true)
                    .percentUnrepairedThreshold(10));
    scheduleIds.put("adaptive", adaptive.getId());

    storage
        .getEventsDao()
        .addEventSubscription(
            new DiagEventSubscription(
                Optional.empty(),
                "seeds",
                Optional.of("compaction and repair events"),
                set("10.0.0.2", "10.0.0.1"),
                set("RepairEvent", "CompactionEvent"),
                true,
                "/var/log/reaper/diag.log",
                "http://collector.example:8080/events"));
  }

  private static RepairUnit.Builder unit(String cluster, String keyspace) {
    return RepairUnit.builder()
        .clusterName(cluster)
        .keyspaceName(keyspace)
        .incrementalRepair(false)
        .subrangeIncrementalRepair(false)
        .repairThreadCount(1)
        .timeout(60);
  }

  private static void addUnit(
      MemoryStorageFacade storage, Map<String, UUID> ids, String name, RepairUnit.Builder b) {
    ids.put(name, storage.getRepairUnitDao().addRepairUnit(b).getId());
  }

  // Four segments, one per RepairSegment.State. The RUNNING run's segments carry replicas, a host
  // ID, a coordinator, a fail count and a coalesced (two range) segment.
  private static List<RepairSegment.Builder> segments(
      UUID unitId, int runIndex, RepairRun.RunState runState, DateTime created) {
    boolean rich = runState == RepairRun.RunState.RUNNING;
    Map<String, String> replicas = new LinkedHashMap<>();
    if (rich) {
      replicas.put("10.0.0.3", "dc2");
      replicas.put("10.0.0.1", "dc1");
      replicas.put("10.0.0.2", "dc1");
    }
    List<RepairSegment.Builder> out = new ArrayList<>();
    RepairSegment.State[] states = RepairSegment.State.values();
    for (int j = 0; j < states.length; j++) {
      RepairSegment.State st = states[j];
      BigInteger start = BigInteger.valueOf(runIndex * 1000L + j * 100L);
      if (runIndex == 0 && j == 0) {
        start = BigInteger.valueOf(Long.MIN_VALUE);
      }
      BigInteger end = BigInteger.valueOf(runIndex * 1000L + j * 100L + 50);
      if (runIndex == 0 && j == 3) {
        end = new BigInteger("170141183460469231731687303715884105727");
      }
      Segment.Builder sb = Segment.builder();
      if (rich && st == RepairSegment.State.DONE) {
        sb.withTokenRanges(
            Arrays.asList(
                new RingRange(start, end),
                new RingRange(end, end.add(BigInteger.valueOf(25)))));
      } else {
        sb.withTokenRange(new RingRange(start, end));
      }
      sb.withReplicas(replicas);
      RepairSegment.Builder b = RepairSegment.builder(sb.build(), unitId).withState(st);
      DateTime segStart = created.plusMinutes(1 + j).plusMillis(17 * j + 1);
      switch (st) {
        case RUNNING:
          b.withStartTime(segStart).withCoordinatorHost("10.0.0.1");
          if (rich) {
            b.withHostID(HOST_ID).withFailCount(2);
          }
          break;
        case DONE:
          b.withStartTime(segStart).withEndTime(segStart.plusMinutes(2).plusMillis(9));
          if (rich) {
            b.withHostID(HOST_ID).withCoordinatorHost("10.0.0.2").withFailCount(1);
          }
          break;
        case STARTED:
          b.withStartTime(segStart);
          break;
        default:
          break;
      }
      out.add(b);
    }
    return out;
  }

  // ---------------------------------------------------------------- golden

  private static void readGolden(
      MemoryStorageFacade storage,
      ObjectNode root,
      Map<String, UUID> unitIds,
      Map<String, UUID> runIds,
      Map<String, UUID> scheduleIds) {
    ArrayNode clusters = root.putArray("clusters");
    for (Cluster c : storage.getClusterDao().getClusters()) {
      ObjectNode o = clusters.addObject();
      o.put("Name", c.getName());
      o.put("Partitioner", c.getPartitioner().orElse(null));
      putSet(o, "SeedHosts", c.getSeedHosts());
      o.put("State", c.getState().name());
      o.put("LastContact", c.getLastContact().equals(LocalDate.MIN) ? "MIN" : c.getLastContact().toString());
      o.put("jmxPort", c.getJmxPort());
      o.put("jmxUsername", c.getJmxCredentials().map(JmxCredentials::getUsername).orElse(null));
    }

    ObjectNode units = root.putObject("repair_units");
    unitIds.forEach((name, id) -> {
      RepairUnit u = storage.getRepairUnitDao().getRepairUnit(id);
      ObjectNode o = units.putObject(name);
      o.put("ID", u.getId().toString());
      o.put("ClusterName", u.getClusterName());
      o.put("KeyspaceName", u.getKeyspaceName());
      putSet(o, "ColumnFamilies", u.getColumnFamilies());
      o.put("IncrementalRepair", u.getIncrementalRepair());
      o.put("SubrangeIncrementalRepair", u.getSubrangeIncrementalRepair());
      putSet(o, "Nodes", u.getNodes());
      putSet(o, "Datacenters", u.getDatacenters());
      putSet(o, "BlacklistedTables", u.getBlacklistedTables());
      o.put("RepairThreadCount", u.getRepairThreadCount());
      o.put("Timeout", u.getTimeout());
    });

    ObjectNode runs = root.putObject("repair_runs");
    runIds.forEach((name, id) -> {
      RepairRun r = storage.getRepairRunDao().getRepairRun(id).get();
      ObjectNode o = runs.putObject(name);
      o.put("ID", r.getId().toString());
      o.put("RepairUnitID", r.getRepairUnitId().toString());
      o.put("ClusterName", r.getClusterName());
      o.put("Cause", r.getCause());
      o.put("Owner", r.getOwner());
      o.put("RunState", r.getRunState().name());
      putTime(o, "CreationTime", r.getCreationTime());
      putTime(o, "StartTime", r.getStartTime());
      putTime(o, "EndTime", r.getEndTime());
      putTime(o, "PauseTime", r.getPauseTime());
      o.put("Intensity", r.getIntensity());
      o.put("LastEvent", r.getLastEvent());
      o.put("SegmentCount", r.getSegmentCount());
      o.put("RepairParallelism", r.getRepairParallelism().name());
      putSet(o, "Tables", r.getTables());
      o.put("AdaptiveSchedule", r.getAdaptiveSchedule());
      ArrayNode segs = o.putArray("segments");
      Collection<RepairSegment> segments = storage.getRepairSegmentDao().getRepairSegmentsForRun(id);
      for (RepairSegment s : segments) {
        ObjectNode so = segs.addObject();
        so.put("ID", s.getId().toString());
        so.put("RunID", s.getRunId().toString());
        so.put("RepairUnitID", s.getRepairUnitId().toString());
        ObjectNode tr = so.putObject("TokenRange");
        tr.set("BaseRange", range(s.getTokenRange().getBaseRange()));
        ArrayNode trs = tr.putArray("TokenRanges");
        s.getTokenRange().getTokenRanges().forEach(rr -> trs.add(range(rr)));
        putMap(tr, "Replicas", s.getTokenRange().getReplicas());
        so.put("FailCount", s.getFailCount());
        so.put("State", s.getState().name());
        so.put("CoordinatorHost", s.getCoordinatorHost());
        putTime(so, "StartTime", s.getStartTime());
        putTime(so, "EndTime", s.getEndTime());
        putMap(so, "Replicas", s.getReplicas());
        so.put("HostID", s.getHostID() == null ? null : s.getHostID().toString());
      }
    });

    ObjectNode schedules = root.putObject("repair_schedules");
    Map<UUID, String> scheduleNames = new LinkedHashMap<>();
    scheduleIds.forEach((name, id) -> scheduleNames.put(id, name));
    for (RepairSchedule s : storage.getRepairScheduleDao().getAllRepairSchedules()) {
      ObjectNode o = schedules.putObject(scheduleNames.get(s.getId()));
      o.put("ID", s.getId().toString());
      o.put("RepairUnitID", s.getRepairUnitId().toString());
      o.put("State", s.getState().name());
      o.put("DaysBetween", s.getDaysBetween());
      putTime(o, "NextActivation", s.getNextActivation());
      ArrayNode h = o.putArray("RunHistory");
      s.getRunHistory().forEach(u -> h.add(u.toString()));
      o.put("RepairParallelism", s.getRepairParallelism().name());
      o.put("Intensity", s.getIntensity());
      putTime(o, "CreationTime", s.getCreationTime());
      o.put("Owner", s.getOwner());
      putTime(o, "PauseTime", s.getPauseTime());
      o.put("SegmentCountPerNode", s.getSegmentCountPerNode());
      o.put("Adaptive", s.getAdaptive());
      o.put("PercentUnrepairedThreshold", s.getPercentUnrepairedThreshold());
      o.put("LastRun", s.getLastRun() == null ? null : s.getLastRun().toString());
    }

    if (storage.getEventsDao().getEventSubscriptions().size() != 1) {
      throw new IllegalStateException("expected one diag event subscription");
    }
  }

  private static ArrayNode range(RingRange r) {
    ArrayNode a = MAPPER.createArrayNode();
    a.add(r.getStart().toString());
    a.add(r.getEnd().toString());
    return a;
  }

  private static void putTime(ObjectNode o, String field, DateTime t) {
    if (t == null) {
      o.putNull(field);
    } else {
      o.put(field, t.getMillis());
    }
  }

  private static void putSet(ObjectNode o, String field, Collection<String> items) {
    ArrayNode a = o.putArray(field);
    items.forEach(a::add);
  }

  private static void putMap(ObjectNode o, String field, Map<String, String> m) {
    if (m == null) {
      o.putNull(field);
      return;
    }
    ObjectNode n = o.putObject(field);
    m.forEach(n::put);
  }

  private static Set<String> set(String... items) {
    return new LinkedHashSet<>(Arrays.asList(items));
  }

  // ---------------------------------------------------------------- raw rows

  private static List<String> columns(Connection c, String table) throws SQLException {
    List<String> cols = new ArrayList<>();
    try (Statement s = c.createStatement();
        ResultSet rs = s.executeQuery("PRAGMA table_info(" + table + ")")) {
      while (rs.next()) {
        cols.add(rs.getString("name"));
      }
    }
    return cols;
  }

  // Rows of table ordered by orderBy; each column as {name, type: typeof(col), value}, in the
  // daocompat format (text as a string, integer as a number, blob as lower-case hex, null as null).
  private static void dump(
      Connection c, String table, List<String> cols, String orderBy, ArrayNode out)
      throws SQLException {
    StringBuilder q = new StringBuilder("SELECT ");
    for (int i = 0; i < cols.size(); i++) {
      q.append(i > 0 ? ", " : "").append("typeof(").append(cols.get(i)).append("), ").append(cols.get(i));
    }
    q.append(" FROM ").append(table).append(" ORDER BY ").append(orderBy);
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
