/*
 * Generates go/internal/storage/testdata/ordercompat/fixture.json from Java's repair run and repair
 * schedule DAOs. See README.md in this directory for how to build and run it. Not part of the Maven
 * build.
 */
package io.cassandrareaper.storage;

import io.cassandrareaper.core.Cluster;
import io.cassandrareaper.core.RepairRun;
import io.cassandrareaper.core.RepairSchedule;
import io.cassandrareaper.core.RepairUnit;
import io.cassandrareaper.resources.view.RepairRunStatus;

import java.io.File;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.datastax.oss.driver.api.core.uuid.Uuids;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableList;
import org.apache.cassandra.repair.RepairParallelism;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;

public final class OrderCompatFixture {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String CLUSTER = "orders";

  // Creation times. Three runs share T1, three share T2; T3 and T4 are used once each.
  private static final DateTime T1 = new DateTime(2026, 12, 10, 8, 0, DateTimeZone.UTC);
  private static final DateTime T2 = new DateTime(2026, 12, 12, 8, 0, DateTimeZone.UTC);
  private static final DateTime T3 = new DateTime(2026, 12, 11, 8, 0, DateTimeZone.UTC);
  private static final DateTime T4 = new DateTime(2026, 12, 9, 8, 0, DateTimeZone.UTC);

  private OrderCompatFixture() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 1) {
      throw new IllegalArgumentException("usage: OrderCompatFixture <output.json>");
    }
    File dir = Files.createTempDirectory("ordercompat").toFile();
    ObjectNode root = MAPPER.createObjectNode();
    MemoryStorageFacade storage = new MemoryStorageFacade(dir.getAbsolutePath());
    try {
      storage.getClusterDao().addCluster(
          Cluster.builder()
              .withName(CLUSTER)
              .withPartitioner("org.apache.cassandra.dht.Murmur3Partitioner")
              .withSeedHosts(Collections.singleton("127.0.0.1"))
              .withState(Cluster.State.ACTIVE)
              .build());
      // unit1's keyspace sorts after unit2's, so the (cluster_name, keyspace_name) index order
      // differs from rowid order.
      RepairUnit unit1 = storage.getRepairUnitDao().addRepairUnit(unit("zeta", false));
      RepairUnit unit2 = storage.getRepairUnitDao().addRepairUnit(unit("alpha", true));

      ObjectNode runs = root.putObject("runs");
      addRun(storage, runs, "r0", unit1, T1, RepairRun.RunState.RUNNING);
      addRun(storage, runs, "r1", unit2, T2, RepairRun.RunState.PAUSED);
      addRun(storage, runs, "r2", unit1, T1, RepairRun.RunState.RUNNING);
      addRun(storage, runs, "r3", unit1, T2, RepairRun.RunState.PAUSED);
      addRun(storage, runs, "r4", unit2, T3, RepairRun.RunState.NOT_STARTED);
      addRun(storage, runs, "r5", unit1, T1, RepairRun.RunState.DONE);
      addRun(storage, runs, "r6", unit2, T2, RepairRun.RunState.DONE);
      addRun(storage, runs, "r7", unit1, T4, RepairRun.RunState.RUNNING);

      ObjectNode schedules = root.putObject("schedules");
      addSchedule(storage, schedules, "s0", unit2, 1);
      addSchedule(storage, schedules, "s1", unit1, 2);
      addSchedule(storage, schedules, "s2", unit2, 3);
      addSchedule(storage, schedules, "s3", unit1, 4);

      ObjectNode orders = root.putObject("orders");
      putRuns(orders, "runs_for_cluster",
          storage.getRepairRunDao().getRepairRunsForCluster(CLUSTER, Optional.empty()));
      putRuns(orders, "runs_for_cluster_limit_4",
          storage.getRepairRunDao().getRepairRunsForCluster(CLUSTER, Optional.of(4)));
      putRuns(orders, "prioritise_running",
          storage.getRepairRunDao().getRepairRunsForClusterPrioritiseRunning(CLUSTER, Optional.empty()));
      putRuns(orders, "prioritise_running_limit_4",
          storage.getRepairRunDao().getRepairRunsForClusterPrioritiseRunning(CLUSTER, Optional.of(4)));
      ArrayNode statuses = orders.putArray("cluster_run_statuses_limit_5");
      for (RepairRunStatus s : storage.getRepairRunDao().getClusterRunStatuses(CLUSTER, 5)) {
        statuses.add(s.getId().toString());
      }
      putRuns(orders, "runs_with_state_running",
          storage.getRepairRunDao().getRepairRunsWithState(RepairRun.RunState.RUNNING));
      putRuns(orders, "runs_for_unit1", storage.getRepairRunDao().getRepairRunsForUnit(unit1.getId()));
      putSchedules(orders, "all_schedules", storage.getRepairScheduleDao().getAllRepairSchedules());
      putSchedules(orders, "schedules_for_cluster",
          storage.getRepairScheduleDao().getRepairSchedulesForCluster(CLUSTER));
      putSchedules(orders, "schedules_for_cluster_full",
          storage.getRepairScheduleDao().getRepairSchedulesForCluster(CLUSTER, false));
      putSchedules(orders, "schedules_for_keyspace_alpha",
          storage.getRepairScheduleDao().getRepairSchedulesForKeyspace("alpha"));
      putSchedules(orders, "schedules_for_cluster_and_keyspace_zeta",
          storage.getRepairScheduleDao().getRepairSchedulesForClusterAndKeyspace(CLUSTER, "zeta"));
    } finally {
      storage.stop();
    }

    try (Connection c =
        DriverManager.getConnection("jdbc:sqlite:" + new File(dir, "reaper.db").getAbsolutePath())) {
      dump(c, "repair_unit", root.putArray("repair_unit_rows"));
      dump(c, "repair_run", root.putArray("repair_run_rows"));
      dump(c, "repair_schedule", root.putArray("repair_schedule_rows"));
    }

    root.set("paused_delete", pausedDelete());
    MAPPER.writerWithDefaultPrettyPrinter().writeValue(new File(args[0]), root);
    // The storage facade leaves a non-daemon scheduler thread running after stop().
    System.exit(0);
  }

  private static RepairUnit.Builder unit(String keyspace, boolean incremental) {
    return RepairUnit.builder()
        .clusterName(CLUSTER)
        .keyspaceName(keyspace)
        .columnFamilies(new LinkedHashSet<>(Arrays.asList("t1", "t2")))
        .incrementalRepair(incremental)
        .subrangeIncrementalRepair(false)
        .nodes(Collections.emptySet())
        .datacenters(Collections.emptySet())
        .blacklistedTables(Collections.emptySet())
        .repairThreadCount(1)
        .timeout(30);
  }

  private static RepairRun.Builder runBuilder(
      RepairUnit unit, String cause, DateTime created, RepairRun.RunState state) {
    RepairRun.Builder b =
        RepairRun.builder(CLUSTER, unit.getId())
            .creationTime(created)
            .intensity(0.75)
            .segmentCount(16)
            .repairParallelism(RepairParallelism.DATACENTER_AWARE)
            .cause(cause)
            .owner("owner")
            .lastEvent("event " + cause)
            .tables(new LinkedHashSet<>(Arrays.asList("t2", "t1")))
            .adaptiveSchedule(state == RepairRun.RunState.DONE)
            .runState(state);
    if (state != RepairRun.RunState.NOT_STARTED) {
      b.startTime(created.plusMinutes(1));
    }
    if (state == RepairRun.RunState.PAUSED) {
      b.pauseTime(created.plusMinutes(2));
    }
    if (state.isTerminated()) {
      b.endTime(created.plusMinutes(3));
    }
    return b;
  }

  private static void addRun(
      MemoryStorageFacade storage,
      ObjectNode out,
      String name,
      RepairUnit unit,
      DateTime created,
      RepairRun.RunState state) {
    RepairRun r =
        storage.getRepairRunDao()
            .addRepairRun(runBuilder(unit, name, created, state), Collections.emptyList());
    out.put(name, r.getId().toString());
  }

  private static void addSchedule(
      MemoryStorageFacade storage, ObjectNode out, String name, RepairUnit unit, int days) {
    RepairSchedule.Builder b =
        RepairSchedule.builder(unit.getId())
            .daysBetween(days)
            .nextActivation(T1.plusDays(days))
            .creationTime(T4.plusDays(days))
            .repairParallelism(RepairParallelism.PARALLEL)
            .intensity(0.5)
            .segmentCountPerNode(days * 8)
            .owner("owner " + name)
            .adaptive(days % 2 == 0);
    if (days % 2 == 0) {
      b.percentUnrepairedThreshold(10 * days)
          .runHistory(ImmutableList.of(newId(), newId()))
          .lastRun(newId())
          .state(RepairSchedule.State.PAUSED)
          .pauseTime(T1.plusHours(days));
    }
    RepairSchedule s = storage.getRepairScheduleDao().addRepairSchedule(b);
    out.put(name, s.getId().toString());
  }

  private static UUID newId() {
    return Uuids.timeBased();
  }

  // Deletes a PAUSED run in a separate storage and records what deleteRepairRun returned.
  private static ObjectNode pausedDelete() throws Exception {
    File dir = Files.createTempDirectory("ordercompat-paused").toFile();
    MemoryStorageFacade storage = new MemoryStorageFacade(dir.getAbsolutePath());
    ObjectNode out = MAPPER.createObjectNode();
    try {
      RepairUnit unit = storage.getRepairUnitDao().addRepairUnit(unit("ks", false));
      RepairRun run =
          storage.getRepairRunDao()
              .addRepairRun(runBuilder(unit, "paused", T1, RepairRun.RunState.PAUSED), Collections.emptyList());
      try {
        Optional<RepairRun> deleted = storage.getRepairRunDao().deleteRepairRun(run.getId());
        out.put("present", deleted.isPresent());
        out.put("state", deleted.get().getRunState().name());
        out.put("pause_time_null", deleted.get().getPauseTime() == null);
        out.put("start_time_kept", run.getStartTime().isEqual(deleted.get().getStartTime()));
        out.put("end_time_null", deleted.get().getEndTime() == null);
      } catch (RuntimeException e) {
        out.put("exception", e.toString());
      }
      out.put("row_left", storage.getRepairRunDao().getRepairRun(run.getId()).isPresent());
    } finally {
      storage.stop();
    }
    return out;
  }

  private static void putRuns(ObjectNode out, String field, Collection<RepairRun> runs) {
    ArrayNode a = out.putArray(field);
    runs.forEach(r -> a.add(r.getId().toString()));
  }

  private static void putSchedules(ObjectNode out, String field, Collection<RepairSchedule> ss) {
    ArrayNode a = out.putArray(field);
    ss.forEach(s -> a.add(s.getId().toString()));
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
