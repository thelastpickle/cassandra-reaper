/*
 * Generates go/internal/service/testdata/runservice/fixture.json from the JDK collections and the
 * Java RepairRunService. See README.md in this directory for how to build and run it. Not part of
 * the Maven build.
 */
package io.cassandrareaper.service;

import io.cassandrareaper.core.RepairUnit;
import io.cassandrareaper.core.Segment;
import io.cassandrareaper.management.ClusterFacade;

import java.lang.reflect.Method;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.UUID;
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
    out.append("\n  ],\n  \"rings\": [\n");
    // A separate Random, so the hash_orders section does not change when the rings do.
    Random ringRnd = new Random(SEED + 1);
    List<String> rings = new ArrayList<>();
    // The ticket's ring: 6 nodes, 2 DCs, 16 vnodes each, RF 3 per DC.
    rings.add(ring("six-nodes-two-dcs-16-vnodes", 3, 16, 3, ringRnd));
    // A small ring (6 ranges): the proxy's HashMap<>(6) has 8 bins, the Scylla cleanup copy
    // (Maps.newHashMap()) 16, so the order Java iterates is the copy's.
    rings.add(ring("small-one-dc-2-vnodes", 3, 2, 3, ringRnd));
    // The same topology with RF 2 per DC: ranges fall into several replica groups (so the
    // ConcurrentHashMap group order matters) and the nodes filter drops segments.
    rings.add(ring("six-nodes-two-dcs-16-vnodes-rf2", 3, 16, 2, ringRnd));
    out.append(String.join(",\n", rings));
    out.append("\n  ]\n}\n");
    Files.write(Paths.get(args[0]), out.toString().getBytes(StandardCharsets.UTF_8));
  }

  // ---------------------------------------------------------------------------------------------
  // rings: Java's segments for a recorded ring

  private static final String MURMUR3 = "org.apache.cassandra.dht.Murmur3Partitioner";

  /**
   * A ring of nodesPerDc nodes in each of dcCount DCs (10.0.<dc>.<n>, DC "dc<dc>"); the small ring
   * has one DC. rangeToEndpoint is in ring order (the Management API's order); replicas come from
   * an NetworkTopologyStrategy walk: clockwise from the range end, the first rf distinct nodes of
   * each DC, in the order met.
   */
  private static String ring(String name, int nodesPerDc, int vnodes, int rf, Random rnd)
      throws Exception {
    int dcCount = name.startsWith("small") ? 1 : 2;
    List<String> nodes = new ArrayList<>();
    Map<String, String> dcOf = new HashMap<>();
    for (int dc = 1; dc <= dcCount; dc++) {
      for (int n = 1; n <= nodesPerDc; n++) {
        String node = "10.0." + dc + "." + n;
        nodes.add(node);
        dcOf.put(node, "dc" + dc);
      }
    }
    TreeMap<BigInteger, String> owner = new TreeMap<>();
    for (String node : nodes) {
      for (int v = 0; v < vnodes; ) {
        if (owner.putIfAbsent(BigInteger.valueOf(rnd.nextLong()), node) == null) {
          v++;
        }
      }
    }
    List<BigInteger> tokens = new ArrayList<>(owner.keySet());
    int n = tokens.size();

    List<List<String>> responseRanges = new ArrayList<>();
    List<List<String>> responseEndpoints = new ArrayList<>();
    for (int k = 0; k < n; k++) {
      List<String> endpoints = new ArrayList<>();
      Map<String, Integer> perDc = new HashMap<>();
      for (int step = 1; step <= n; step++) {
        String o = owner.get(tokens.get((k + step) % n));
        String dc = dcOf.get(o);
        if (!endpoints.contains(o) && perDc.getOrDefault(dc, 0) < rf) {
          endpoints.add(o);
          perDc.merge(dc, 1, Integer::sum);
        }
      }
      responseRanges.add(
          Arrays.asList(tokens.get(k).toString(), tokens.get((k + 1) % n).toString()));
      responseEndpoints.add(endpoints);
    }

    StringBuilder sb = new StringBuilder();
    sb.append("    {\"name\": ").append(str(name)).append(",\n");
    sb.append("     \"partitioner\": ").append(str(MURMUR3)).append(",\n");
    List<String> tokenJson = new ArrayList<>();
    for (BigInteger t : tokens) {
      tokenJson.add(str(t.toString()));
    }
    sb.append("     \"tokens\": [").append(String.join(", ", tokenJson)).append("],\n");
    List<String> rte = new ArrayList<>();
    for (int k = 0; k < n; k++) {
      rte.add(
          "       {\"range\": "
              + strList(responseRanges.get(k))
              + ", \"endpoints\": "
              + strList(responseEndpoints.get(k))
              + "}");
    }
    sb.append("     \"rangeToEndpoint\": [\n").append(String.join(",\n", rte)).append("\n     ],\n");

    List<String> cases = new ArrayList<>();
    for (int perNode : new int[] {0, 1, 4, 64}) {
      for (String version : new String[] {"4.0.0", "2.2.19", "2.1.22"}) {
        for (String unitKind : new String[] {"full", "nodes", "subrange-incremental"}) {
          cases.add(ringCase(perNode, version, unitKind, tokens, responseRanges, responseEndpoints));
        }
      }
    }
    sb.append("     \"cases\": [\n").append(String.join(",\n", cases)).append("\n     ],\n");
    sb.append("     \"clusterNodes\": ")
        .append(clusterNodes(responseRanges, responseEndpoints))
        .append("}");
    return sb.toString();
  }

  /** What Java's ClusterFacade.getRangeToEndpointMap returns for this response. */
  @SuppressWarnings("unchecked")
  private static Map<List<String>, List<String>> facadeMap(
      List<List<String>> ranges, List<List<String>> endpoints) throws Exception {
    // HttpCassandraManagementProxy.getRangeToEndpointMap
    Map<List<String>, List<String>> map = new HashMap<>(ranges.size());
    for (int k = 0; k < ranges.size(); k++) {
      map.put(new ArrayList<>(ranges.get(k)), endpoints.get(k));
    }
    // ClusterFacade.getRangeToEndpointMapImpl
    Method cleanup =
        ClusterFacade.class.getDeclaredMethod("maybeCleanupEndpointFromScylla", Map.class);
    cleanup.setAccessible(true);
    return (Map<List<String>, List<String>>) cleanup.invoke(null, map);
  }

  /** The try block of RepairRunService.generateSegments, without the facade. */
  private static String ringCase(
      int perNode,
      String version,
      String unitKind,
      List<BigInteger> tokens,
      List<List<String>> ranges,
      List<List<String>> endpoints)
      throws Exception {
    RepairUnit unit =
        RepairUnit.builder()
            .clusterName("fixture")
            .keyspaceName("ks")
            .incrementalRepair(unitKind.equals("subrange-incremental"))
            .subrangeIncrementalRepair(unitKind.equals("subrange-incremental"))
            .nodes(
                unitKind.equals("nodes")
                    ? new HashSet<>(Arrays.asList("10.0.1.1", "10.0.2.2"))
                    : Collections.emptySet())
            .repairThreadCount(1)
            .timeout(30)
            .build(UUID.randomUUID());

    Map<List<String>, List<String>> rangeToEndpoint = facadeMap(ranges, endpoints);
    Map<String, List<RingRange>> endpointToRange =
        RepairRunService.buildEndpointToRangeMap(rangeToEndpoint);
    Map<List<String>, List<RingRange>> replicasToRange =
        RepairRunService.buildReplicasToRangeMap(rangeToEndpoint);
    int globalSegmentCount = RepairRunService.computeGlobalSegmentCount(perNode, endpointToRange);
    SegmentGenerator sg = new SegmentGenerator(MURMUR3);
    List<Segment> segments =
        RepairRunService.filterSegmentsByNodes(
            sg.generateSegments(
                globalSegmentCount,
                tokens,
                unit.getIncrementalRepair() && !unit.getSubrangeIncrementalRepair(),
                replicasToRange,
                version),
            unit,
            endpointToRange);

    StringBuilder sb = new StringBuilder();
    sb.append("       {\"segmentCountPerNode\": ").append(perNode);
    sb.append(", \"cassandraVersion\": ").append(str(version));
    sb.append(", \"unit\": ").append(str(unitKind));
    sb.append(", \"globalSegmentCount\": ").append(globalSegmentCount).append(",\n");
    List<String> groups = new ArrayList<>();
    for (Map.Entry<List<String>, List<RingRange>> e : replicasToRange.entrySet()) {
      groups.add(
          "         {\"replicas\": "
              + strList(e.getKey())
              + ", \"ranges\": "
              + rangesJson(e.getValue())
              + "}");
    }
    sb.append("        \"replicasToRange\": [\n")
        .append(String.join(",\n", groups))
        .append("],\n");
    List<String> segs = new ArrayList<>();
    for (Segment s : segments) {
      segs.add("         " + rangesJson(s.getTokenRanges()));
    }
    sb.append("        \"segments\": [\n").append(String.join(",\n", segs)).append("]}");
    return sb.toString();
  }

  /** The loop of RepairRunService.getClusterNodes over the facade's map. */
  private static String clusterNodes(List<List<String>> ranges, List<List<String>> endpoints)
      throws Exception {
    ConcurrentHashMap<String, RingRange> nodesWithRanges = new ConcurrentHashMap<>();
    for (Map.Entry<List<String>, List<String>> e : facadeMap(ranges, endpoints).entrySet()) {
      String node = e.getValue().get(0);
      RingRange range = new RingRange(e.getKey().get(0), e.getKey().get(1));
      nodesWithRanges.putIfAbsent(node, range);
    }
    List<String> out = new ArrayList<>();
    for (Map.Entry<String, RingRange> e : nodesWithRanges.entrySet()) {
      out.add(
          "{\"node\": "
              + str(e.getKey())
              + ", \"range\": "
              + rangesJson(Collections.singletonList(e.getValue())).replaceAll("^\\[|\\]$", "")
              + "}");
    }
    return "[" + String.join(", ", out) + "]";
  }

  private static String rangesJson(List<RingRange> rs) {
    List<String> out = new ArrayList<>();
    for (RingRange r : rs) {
      out.add("[" + str(r.getStart().toString()) + ", " + str(r.getEnd().toString()) + "]");
    }
    return "[" + String.join(", ", out) + "]";
  }

  private static String strList(List<String> l) {
    List<String> out = new ArrayList<>();
    for (String s : l) {
      out.add(str(s));
    }
    return "[" + String.join(", ", out) + "]";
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
