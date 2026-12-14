/*
 * Generates go/internal/storage/testdata/daocompat/fixture.json from Java's cluster and repair unit
 * DAOs. See README.md in this directory for how to build and run it. Not part of the Maven build.
 */
package io.cassandrareaper.storage;

import io.cassandrareaper.core.Cluster;
import io.cassandrareaper.core.JmxCredentials;
import io.cassandrareaper.core.RepairUnit;

import java.io.File;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

public final class DaoCompatFixture {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private DaoCompatFixture() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 1) {
      throw new IllegalArgumentException("usage: DaoCompatFixture <output.json>");
    }
    File dir = Files.createTempDirectory("daocompat").toFile();
    ObjectNode root = MAPPER.createObjectNode();
    MemoryStorageFacade storage = new MemoryStorageFacade(dir.getAbsolutePath());
    try {
      ArrayNode clusters = root.putArray("clusters");
      addCluster(
          storage, clusters, "plain", "org.apache.cassandra.dht.Murmur3Partitioner",
          set("10.0.0.2", "10.0.0.1"), Cluster.State.ACTIVE, LocalDate.of(2026, 12, 14),
          Cluster.DEFAULT_JMX_PORT, null, null);
      addCluster(
          storage, clusters, "nopartitioner", null, set("10.0.1.1"), Cluster.State.UNREACHABLE,
          LocalDate.MIN, Cluster.DEFAULT_JMX_PORT, null, null);
      addCluster(
          storage, clusters, "jmx", "org.apache.cassandra.dht.Murmur3Partitioner",
          set("10.0.2.1"), Cluster.State.ACTIVE, LocalDate.of(2026, 12, 14), 7100, "u", "p");

      ArrayNode units = root.putArray("repair_units");
      addUnit(
          storage, units, "unsorted",
          RepairUnit.builder()
              .clusterName("plain")
              .keyspaceName("ks")
              .columnFamilies(set("tb", "ta"))
              .incrementalRepair(false)
              .subrangeIncrementalRepair(false)
              .nodes(set("n2", "n1"))
              .datacenters(set("dc2", "dc1"))
              .blacklistedTables(set("bt2", "bt1"))
              .repairThreadCount(2)
              .timeout(30));
      addUnit(
          storage, units, "empty",
          RepairUnit.builder()
              .clusterName("plain")
              .keyspaceName("ks_empty")
              .columnFamilies(set())
              .incrementalRepair(false)
              .subrangeIncrementalRepair(false)
              .nodes(set())
              .datacenters(set())
              .blacklistedTables(set())
              .repairThreadCount(1)
              .timeout(60));
      addUnit(
          storage, units, "incremental",
          RepairUnit.builder()
              .clusterName("jmx")
              .keyspaceName("ks_inc")
              .columnFamilies(set("t1"))
              .incrementalRepair(true)
              .subrangeIncrementalRepair(true)
              .nodes(set())
              .datacenters(set("dc1"))
              .blacklistedTables(set())
              .repairThreadCount(4)
              .timeout(90));
    } finally {
      storage.stop();
    }

    try (Connection c =
        DriverManager.getConnection("jdbc:sqlite:" + new File(dir, "reaper.db").getAbsolutePath())) {
      dump(c, "cluster", root.putArray("cluster_rows"));
      dump(c, "repair_unit", root.putArray("repair_unit_rows"));
    }
    MAPPER.writerWithDefaultPrettyPrinter().writeValue(new File(args[0]), root);
    // The storage facade leaves a non-daemon scheduler thread running after stop().
    System.exit(0);
  }

  private static Set<String> set(String... items) {
    return new LinkedHashSet<>(Arrays.asList(items));
  }

  private static void addCluster(
      MemoryStorageFacade storage,
      ArrayNode out,
      String name,
      String partitioner,
      Set<String> seeds,
      Cluster.State state,
      LocalDate lastContact,
      int jmxPort,
      String user,
      String password) {
    Cluster.Builder b =
        Cluster.builder()
            .withName(name)
            .withSeedHosts(seeds)
            .withState(state)
            .withLastContact(lastContact)
            .withJmxPort(jmxPort);
    if (partitioner != null) {
      b.withPartitioner(partitioner);
    }
    if (user != null) {
      b.withJmxCredentials(
          JmxCredentials.builder().withUsername(user).withPassword(password).build());
    }
    storage.getClusterDao().addCluster(b.build());

    ObjectNode c = out.addObject();
    c.put("name", name);
    c.put("partitioner", partitioner);
    ArrayNode s = c.putArray("seed_hosts");
    seeds.forEach(s::add);
    c.put("state", state.name());
    c.put("last_contact", lastContact.equals(LocalDate.MIN) ? "MIN" : lastContact.toString());
    c.put("jmx_port", jmxPort);
    c.put("jmx_username", user);
    c.put("jmx_password", password);
  }

  private static void addUnit(
      MemoryStorageFacade storage, ArrayNode out, String name, RepairUnit.Builder b) {
    RepairUnit u = storage.getRepairUnitDao().addRepairUnit(b);
    ObjectNode c = out.addObject();
    c.put("case", name);
    c.put("id", u.getId().toString());
    c.put("cluster_name", u.getClusterName());
    c.put("keyspace_name", u.getKeyspaceName());
    putSet(c, "column_families", u.getColumnFamilies());
    c.put("incremental_repair", u.getIncrementalRepair());
    c.put("subrange_incremental", u.getSubrangeIncrementalRepair());
    putSet(c, "nodes", u.getNodes());
    putSet(c, "datacenters", u.getDatacenters());
    putSet(c, "blacklisted_tables", u.getBlacklistedTables());
    c.put("repair_thread_count", u.getRepairThreadCount());
    c.put("timeout", u.getTimeout());
  }

  private static void putSet(ObjectNode c, String field, Set<String> items) {
    ArrayNode a = c.putArray(field);
    items.forEach(a::add);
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
