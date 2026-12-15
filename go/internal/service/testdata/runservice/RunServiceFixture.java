/*
 * Generates go/internal/service/testdata/runservice/fixture.json from the JDK collections and the
 * Java RepairRunService. See README.md in this directory for how to build and run it. Not part of
 * the Maven build.
 */
package io.cassandrareaper.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;

public final class RunServiceFixture {

  private static final long SEED = 20261215L;

  private RunServiceFixture() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 1) {
      throw new IllegalArgumentException("usage: RunServiceFixture <output.json>");
    }
    StringBuilder out = new StringBuilder();
    out.append("{\n  \"generator\": \"RunServiceFixture.java\",\n  \"seed\": ")
        .append(SEED)
        .append(",\n  \"hash_orders\": [\n");
    out.append(String.join(",\n", hashOrders(new Random(SEED))));
    out.append("\n  ]\n}\n");
    Files.write(Paths.get(args[0]), out.toString().getBytes(StandardCharsets.UTF_8));
  }

  // ---------------------------------------------------------------------------------------------
  // hash_orders: iteration orders of HashMap / HashMap(n) / ConcurrentHashMap for random key sets

  private static List<String> hashOrders(Random rnd) {
    List<String> sets = new ArrayList<>();
    String[] kinds = {"ascii", "unicode", "ip", "tokens", "replicas"};
    int[] fixedSizes = {0, 1, 2, 3, 12, 13, 24, 25};
    for (int i = 0; i < 60; i++) {
      String kind = kinds[i % kinds.length];
      int size = i < fixedSizes.length ? fixedSizes[i] : rnd.nextInt(301);
      LinkedHashSet<Object> keys = new LinkedHashSet<>();
      int guard = 0;
      while (keys.size() < size && guard++ < 100000) {
        keys.add(randomKey(kind, rnd));
      }
      sets.add(hashOrderSet(String.format("%s-%02d", kind, i), kind, new ArrayList<>(keys)));
    }
    // Review Focus 2: keys that all land in bin 0 of a 16-slot table, so a bin fills up while the
    // table is smaller than 64 and HashMap resizes from treeifyBin.
    for (int n : new int[] {9, 12}) {
      List<Object> keys = new ArrayList<>();
      for (int k = 0; keys.size() < n; k++) {
        String s = "k" + k;
        int h = s.hashCode();
        if (((h ^ (h >>> 16)) & 15) == 0) {
          keys.add(s);
        }
      }
      sets.add(hashOrderSet("collide-bin0-" + n, "ascii", keys));
    }
    return sets;
  }

  private static Object randomKey(String kind, Random rnd) {
    switch (kind) {
      case "ascii":
        {
          StringBuilder sb = new StringBuilder();
          int len = 1 + rnd.nextInt(12);
          for (int i = 0; i < len; i++) {
            sb.append((char) (32 + rnd.nextInt(95)));
          }
          return sb.toString();
        }
      case "unicode":
        {
          StringBuilder sb = new StringBuilder();
          int len = 1 + rnd.nextInt(6);
          for (int i = 0; i < len; i++) {
            int r = rnd.nextInt(4);
            int cp;
            if (r == 0) {
              cp = 'a' + rnd.nextInt(26);
            } else if (r == 1) {
              cp = 0xA0 + rnd.nextInt(0x700); // Latin-1 .. Cyrillic etc.
            } else if (r == 2) {
              cp = 0x4E00 + rnd.nextInt(0x5000); // CJK
            } else {
              cp = 0x1F300 + rnd.nextInt(0x300); // supplementary plane (surrogate pairs)
            }
            sb.appendCodePoint(cp);
          }
          return sb.toString();
        }
      case "ip":
        return ip(rnd);
      case "tokens":
        return Arrays.asList(Long.toString(rnd.nextLong()), Long.toString(rnd.nextLong()));
      case "replicas":
        {
          int n = 3 + rnd.nextInt(4);
          LinkedHashSet<String> s = new LinkedHashSet<>();
          while (s.size() < n) {
            s.add(ip(rnd));
          }
          List<String> l = new ArrayList<>(s);
          Collections.sort(l);
          return l;
        }
      default:
        throw new IllegalArgumentException(kind);
    }
  }

  private static String ip(Random rnd) {
    return "10." + rnd.nextInt(4) + "." + rnd.nextInt(4) + "." + (1 + rnd.nextInt(254));
  }

  private static String hashOrderSet(String name, String kind, List<Object> keys) {
    Map<Object, Integer> hm = new HashMap<>();
    Map<Object, Integer> hmCap = new HashMap<>(keys.size());
    Map<Object, Integer> chm = new ConcurrentHashMap<>();
    List<String> keyJson = new ArrayList<>();
    List<String> hashes = new ArrayList<>();
    for (int i = 0; i < keys.size(); i++) {
      Object k = keys.get(i);
      hm.put(k, i);
      hmCap.put(k, i);
      chm.put(k, i);
      hashes.add(Integer.toString(k.hashCode()));
      keyJson.add(keyJson(k));
    }
    StringBuilder sb = new StringBuilder();
    sb.append("    {\"name\": ").append(str(name));
    sb.append(", \"kind\": ").append(str(kind));
    sb.append(",\n     \"keys\": [").append(String.join(", ", keyJson)).append("]");
    sb.append(",\n     \"hashes\": [").append(String.join(", ", hashes)).append("]");
    sb.append(",\n     \"hashmap\": ").append(order(hm));
    sb.append(",\n     \"hashmap_capacity\": ").append(order(hmCap));
    sb.append(",\n     \"concurrent_hashmap\": ").append(order(chm));
    sb.append("}");
    return sb.toString();
  }

  private static String order(Map<Object, Integer> m) {
    List<String> idx = new ArrayList<>();
    for (Integer v : m.values()) {
      idx.add(Integer.toString(v));
    }
    return "[" + String.join(", ", idx) + "]";
  }

  @SuppressWarnings("unchecked")
  private static String keyJson(Object k) {
    if (k instanceof String) {
      return str((String) k);
    }
    List<String> parts = new ArrayList<>();
    for (String s : (List<String>) k) {
      parts.add(str(s));
    }
    return "[" + String.join(", ", parts) + "]";
  }

  // JSON string with every non-ASCII UTF-16 unit escaped, so surrogate pairs survive as \\uD83C\\uDF00.
  static String str(String s) {
    StringBuilder sb = new StringBuilder("\"");
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (c == '"' || c == '\\') {
        sb.append('\\').append(c);
      } else if (c < 0x20 || c > 0x7e) {
        sb.append(String.format("\\u%04x", (int) c));
      } else {
        sb.append(c);
      }
    }
    return sb.append('"').toString();
  }
}
