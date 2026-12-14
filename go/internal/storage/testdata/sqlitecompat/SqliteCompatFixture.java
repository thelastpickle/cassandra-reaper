/*
 * Generates go/internal/storage/testdata/sqlitecompat/fixture.json from Java's SQLite storage
 * helpers. See README.md in this directory for how to build and run it. Not part of the Maven build.
 */
package io.cassandrareaper.storage.sqlite;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

public final class SqliteCompatFixture {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  // Strings that exercise Jackson's escaping: quotes, backslashes, control characters, DEL,
  // HTML characters, U+2028/U+2029 and non-ASCII including a supplementary code point.
  private static final List<List<String>> STRING_SETS =
      Arrays.asList(
          Arrays.asList(),
          Arrays.asList("a"),
          Arrays.asList("b", "a", "c"),
          Arrays.asList("quote\"", "back\\slash", "slash/"),
          Arrays.asList("ctl\b\f\n\r\t", "nul\u0000", "us\u001f", "del\u007f"),
          Arrays.asList("<>&", "line sep", "para "),
          Arrays.asList("é", "日本", "emoji😀"));

  private SqliteCompatFixture() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 1) {
      throw new IllegalArgumentException("usage: SqliteCompatFixture <output.json>");
    }
    ObjectNode root = MAPPER.createObjectNode();
    schema(root);
    uuids(root.putArray("uuids"));
    stringSets(root.putArray("json_string_sets"));
    stringMaps(root.putArray("json_string_maps"));
    uuidLists(root.putArray("json_uuid_lists"));

    ArrayNode ts = root.putArray("timestamps_read");
    for (long x : new long[] {-1, 0, 1, 1700000000000L}) {
      ts.addObject().put("millis", x).put("present", SqliteHelper.fromEpochMilli(x) != null);
    }

    // MemoryClusterDao write formula for last_contact.
    ArrayNode dw = root.putArray("local_dates_write");
    for (LocalDate d :
        new LocalDate[] {
          LocalDate.MIN, LocalDate.of(1970, 1, 1), LocalDate.of(1970, 1, 2), LocalDate.of(2026, 12, 14)
        }) {
      dw.addObject().put("date", dateText(d)).put("millis", d.toEpochDay() * 86400000L);
    }

    // MemoryClusterDao read formula for last_contact.
    ArrayNode dr = root.putArray("local_dates_read");
    for (long m : new long[] {-1, 0, 1, 86399999L, 86400000L, 1765670400000L}) {
      LocalDate d = m > 0 ? LocalDate.ofEpochDay(m / 86400000L) : LocalDate.MIN;
      dr.addObject().put("millis", m).put("date", dateText(d));
    }

    MAPPER.writerWithDefaultPrettyPrinter().writeValue(new File(args[0]), root);
  }

  private static String dateText(LocalDate d) {
    return d.equals(LocalDate.MIN) ? "MIN" : d.toString();
  }

  private static void schema(ObjectNode root) throws IOException, SQLException {
    File tmp = Files.createTempFile("sqlitecompat", ".db").toFile();
    tmp.deleteOnExit();
    try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + tmp.getAbsolutePath())) {
      ObjectNode fk = root.putObject("foreign_keys");
      fk.put("fresh_connection", foreignKeys(c));
      SqliteMigrationManager.initializeSchema(c);
      fk.put("after_initialize", foreignKeys(c));

      ArrayNode schema = root.putArray("schema");
      try (Statement s = c.createStatement();
          ResultSet rs =
              s.executeQuery(
                  "SELECT type, name, tbl_name, sql FROM sqlite_master"
                      + " WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name")) {
        while (rs.next()) {
          String sql = rs.getString("sql");
          schema
              .addObject()
              .put("type", rs.getString("type"))
              .put("name", rs.getString("name"))
              .put("tbl_name", rs.getString("tbl_name"))
              .put("sql", sql == null ? "" : sql);
        }
      }
    }
  }

  private static int foreignKeys(Connection c) throws SQLException {
    try (Statement s = c.createStatement();
        ResultSet rs = s.executeQuery("PRAGMA foreign_keys")) {
      rs.next();
      return rs.getInt(1);
    }
  }

  private static void uuids(ArrayNode out) {
    List<UUID> ids = new ArrayList<>();
    ids.add(UUID.fromString("00000000-0000-0000-0000-000000000001"));
    ids.add(UUID.fromString("ffffffff-ffff-ffff-ffff-ffffffffffff"));
    ids.add(UUID.fromString("80000000-0000-0000-8000-000000000000"));
    for (int i = 0; i < 5; i++) {
      ids.add(UUID.randomUUID());
    }
    for (int i = 0; i < 3; i++) {
      ids.add(com.datastax.driver.core.utils.UUIDs.timeBased());
    }
    for (UUID id : ids) {
      StringBuilder hex = new StringBuilder();
      for (byte b : UuidUtil.toBytes(id)) {
        hex.append(String.format("%02x", b));
      }
      out.addObject().put("uuid", id.toString()).put("hex", hex.toString());
    }
  }

  private static void stringSets(ArrayNode out) {
    for (List<String> items : STRING_SETS) {
      TreeSet<String> set = new TreeSet<>(items);
      ObjectNode c = out.addObject();
      ArrayNode a = c.putArray("items");
      set.forEach(a::add);
      c.put("json", SqliteHelper.toJson(set));
    }
  }

  private static void stringMaps(ArrayNode out) {
    List<Map<String, String>> maps = new ArrayList<>();
    maps.add(new TreeMap<>());
    TreeMap<String, String> one = new TreeMap<>();
    one.put("127.0.0.1", "dc1");
    maps.add(one);
    TreeMap<String, String> two = new TreeMap<>();
    two.put("b", "2");
    two.put("a", "1");
    maps.add(two);
    TreeMap<String, String> special = new TreeMap<>();
    special.put("quote\"", "back\\slash");
    special.put("ctl\b\f\n\r\t", "nul\u0000");
    special.put("<>&", "line sep");
    special.put("é", "日本");
    special.put("emoji😀", "del\u007f");
    special.put("us\u001f", "para ");
    special.put("slash/", "");
    maps.add(special);
    for (Map<String, String> m : maps) {
      ObjectNode c = out.addObject();
      ArrayNode entries = c.putArray("entries");
      m.forEach((k, v) -> entries.addArray().add(k).add(v));
      c.put("json", SqliteHelper.toJson(m));
    }
  }

  private static void uuidLists(ArrayNode out) {
    List<List<UUID>> lists =
        Arrays.asList(
            Arrays.asList(),
            Arrays.asList(UUID.fromString("5f2a7b1e-0c3d-11ee-be56-0242ac120002")),
            Arrays.asList(
                UUID.fromString("c0000000-0000-4000-8000-000000000003"),
                UUID.fromString("00000000-0000-4000-8000-000000000001"),
                UUID.fromString("a0000000-0000-4000-8000-000000000002")));
    for (List<UUID> ids : lists) {
      ObjectNode c = out.addObject();
      ArrayNode a = c.putArray("items");
      ids.forEach(id -> a.add(id.toString()));
      c.put("json", SqliteHelper.toJson(ids));
    }
  }
}
