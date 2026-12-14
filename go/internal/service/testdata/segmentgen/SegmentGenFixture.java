/*
 * Generates go/internal/service/testdata/segmentgen/fixture.json from the Java SegmentGenerator.
 * See README.md in this directory for how to build and run it. Not part of the Maven build.
 */
package io.cassandrareaper.service;

import io.cassandrareaper.ReaperException;
import io.cassandrareaper.core.Segment;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

public final class SegmentGenFixture {

  private static final long SEED = 20261213L;
  private static final String MURMUR3 = "org.apache.cassandra.dht.Murmur3Partitioner";
  private static final String RANDOM = "org.apache.cassandra.dht.RandomPartitioner";

  private SegmentGenFixture() {}

  public static void main(String[] args) throws IOException {
    if (args.length != 1) {
      throw new IllegalArgumentException("usage: SegmentGenFixture <output.json>");
    }
    Random rnd = new Random(SEED);
    List<String> cases = new ArrayList<>();

    for (int i = 0; i < 20; i++) {
      String partitioner = i % 2 == 0 ? MURMUR3 : RANDOM;
      int nodes = 1 + rnd.nextInt(6);
      int vnodes = new int[] {1, 4, 8, 16}[rnd.nextInt(4)];
      TreeSet<BigInteger> set = new TreeSet<>();
      while (set.size() < nodes * vnodes) {
        set.add(
            partitioner.equals(MURMUR3)
                ? BigInteger.valueOf(rnd.nextLong())
                : new BigInteger(127, rnd));
      }
      List<BigInteger> ring = new ArrayList<>(set);
      int n = ring.size();

      List<BigInteger> shuffled = new ArrayList<>(ring);
      Collections.shuffle(shuffled, rnd);
      Map<BigInteger, String> owner = new HashMap<>();
      for (int k = 0; k < n; k++) {
        owner.put(shuffled.get(k), "127.0.0." + (1 + k % nodes));
      }

      int rf = Math.min(3, nodes);
      Map<List<String>, List<String>> rangeToEndpoint = new HashMap<>();
      for (int k = 0; k < n; k++) {
        List<String> endpoints = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (int step = 1; endpoints.size() < rf; step++) {
          String o = owner.get(ring.get((k + step) % n));
          if (seen.add(o)) {
            endpoints.add(o);
          }
        }
        rangeToEndpoint.put(
            Arrays.asList(ring.get(k).toString(), ring.get((k + 1) % n).toString()), endpoints);
      }
      Map<List<String>, List<RingRange>> replicasToRange =
          RepairRunService.buildReplicasToRangeMap(rangeToEndpoint);

      int total = new int[] {1, Math.max(1, n / 3), n, n + 1, 3 * n}[rnd.nextInt(5)];
      String version = new String[] {"2.1.22", "3.11.16", "4.0.11", "4.1.4"}[rnd.nextInt(4)];
      boolean incremental = rnd.nextInt(4) == 0;

      cases.add(
          runCase(
              String.format("random-%02d", i),
              partitioner,
              total,
              ring,
              incremental,
              version,
              replicasToRange));
    }

    List<BigInteger> disordered =
        tokens(
            "0",
            "113427455640312821154458202477256070485",
            "1",
            "56713727820156410577229101238628035242",
            "56713727820156410577229101238628035243",
            "113427455640312821154458202477256070484");
    cases.add(runCase("disordered-full", RANDOM, 10, disordered, false, "2.2.10", new HashMap<>()));
    cases.add(
        runCase("disordered-incremental", RANDOM, 10, disordered, true, "2.2.10", new HashMap<>()));
    cases.add(
        runCase(
            "single-token-murmur3",
            MURMUR3,
            4,
            tokens("-9223372036854775808"),
            false,
            "2.1.22",
            new HashMap<>()));
    cases.add(
        runCase(
            "murmur3-extremes",
            MURMUR3,
            4,
            tokens("-9223372036854775808", "9223372036854775807"),
            false,
            "2.1.22",
            new HashMap<>()));

    StringBuilder out = new StringBuilder();
    out.append("{\n  \"generator\": \"SegmentGenFixture.java\",\n  \"seed\": ")
        .append(SEED)
        .append(",\n  \"cases\": [\n");
    out.append(String.join(",\n", cases));
    out.append("\n  ]\n}\n");
    Files.write(Paths.get(args[0]), out.toString().getBytes(StandardCharsets.UTF_8));
  }

  private static List<BigInteger> tokens(String... s) {
    List<BigInteger> out = new ArrayList<>();
    for (String v : s) {
      out.add(new BigInteger(v));
    }
    return out;
  }

  private static String runCase(
      String name,
      String partitioner,
      int total,
      List<BigInteger> ring,
      boolean incremental,
      String version,
      Map<List<String>, List<RingRange>> replicasToRange) {
    StringBuilder sb = new StringBuilder();
    sb.append("    {\n");
    sb.append("      \"name\": ").append(str(name)).append(",\n");
    sb.append("      \"partitioner\": ").append(str(partitioner)).append(",\n");
    sb.append("      \"totalSegmentCount\": ").append(total).append(",\n");
    List<String> tokenStrs = new ArrayList<>();
    for (BigInteger t : ring) {
      tokenStrs.add(str(t.toString()));
    }
    sb.append("      \"ringTokens\": [").append(String.join(", ", tokenStrs)).append("],\n");
    sb.append("      \"incrementalRepair\": ").append(incremental).append(",\n");
    sb.append("      \"cassandraVersion\": ").append(str(version)).append(",\n");

    // Record the map in the order Java iterates it; generateSegments iterates the same way.
    List<String> groups = new ArrayList<>();
    for (Map.Entry<List<String>, List<RingRange>> e : replicasToRange.entrySet()) {
      List<String> replicas = new ArrayList<>();
      for (String r : e.getKey()) {
        replicas.add(str(r));
      }
      groups.add(
          "        {\"replicas\": ["
              + String.join(", ", replicas)
              + "], \"ranges\": "
              + ranges(e.getValue())
              + "}");
    }
    sb.append("      \"replicasToRange\": [");
    if (!groups.isEmpty()) {
      sb.append("\n").append(String.join(",\n", groups)).append("\n      ");
    }
    sb.append("],\n");

    String error = "";
    List<String> segments = new ArrayList<>();
    try {
      SegmentGenerator sg = new SegmentGenerator(partitioner);
      for (Segment s : sg.generateSegments(total, ring, incremental, replicasToRange, version)) {
        segments.add("        " + ranges(s.getTokenRanges()));
      }
    } catch (ReaperException | IllegalStateException e) {
      error = e.getMessage();
      segments.clear();
    }
    sb.append("      \"segments\": [");
    if (!segments.isEmpty()) {
      sb.append("\n").append(String.join(",\n", segments)).append("\n      ");
    }
    sb.append("],\n");
    sb.append("      \"error\": ").append(str(error)).append("\n");
    sb.append("    }");
    return sb.toString();
  }

  private static String ranges(List<RingRange> rs) {
    List<String> out = new ArrayList<>();
    for (RingRange r : rs) {
      out.add("[" + str(r.getStart().toString()) + ", " + str(r.getEnd().toString()) + "]");
    }
    return "[" + String.join(", ", out) + "]";
  }

  private static String str(String s) {
    return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
  }
}
