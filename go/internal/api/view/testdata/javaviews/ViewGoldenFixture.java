/*
 * Generates the golden JSON files in go/internal/api/view/testdata/javaviews/ from Java's view
 * classes and the server's ObjectMapper. See README.md in this directory for how to build and run
 * it. Not part of the Maven build.
 */
package io.cassandrareaper.resources.view;

import io.cassandrareaper.ReaperApplicationConfiguration.DatacenterAvailability;
import io.cassandrareaper.core.Cluster;
import io.cassandrareaper.core.RepairRun;
import io.cassandrareaper.core.RepairSchedule;
import io.cassandrareaper.core.RepairSegment;
import io.cassandrareaper.core.RepairUnit;
import io.cassandrareaper.core.Segment;
import io.cassandrareaper.service.RingRange;

import java.io.File;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;

import com.datastax.mgmtapi.client.model.EndpointStates;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.joda.JodaModule;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.dropwizard.jackson.Jackson;
import org.apache.cassandra.repair.RepairParallelism;
import org.apache.commons.lang3.time.DurationFormatUtils;
import org.joda.time.DateTime;
import org.joda.time.DateTimeUtils;
import org.joda.time.DateTimeZone;

public final class ViewGoldenFixture {

  // 2026-12-16T10:00:00Z: DateTime.now() everywhere below.
  static final DateTime NOW = new DateTime(2026, 12, 16, 10, 0, 0, DateTimeZone.UTC);

  static final UUID RUN_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
  static final UUID UNIT_ID = UUID.fromString("22222222-2222-2222-2222-222222222222");
  static final UUID SCHEDULE_ID = UUID.fromString("33333333-3333-3333-3333-333333333333");
  static final UUID SEGMENT_ID_1 = UUID.fromString("44444444-4444-4444-4444-444444444441");
  static final UUID SEGMENT_ID_2 = UUID.fromString("44444444-4444-4444-4444-444444444442");
  static final UUID HOST_ID = UUID.fromString("55555555-5555-5555-5555-555555555555");

  // Characters Jackson writes raw (HTML, quotes escaped only as \", U+2028, non-ASCII) or escapes
  // (control characters).
  static final String ODD = "<b>&\"q\" é日本  \n\u0001/";

  private ViewGoldenFixture() {}

  @JsonPropertyOrder({
    "cause", "owner", "id", "state", "intensity", "duration", "cluster_name", "column_families",
    "keyspace_name", "incremental_repair", "subrange_incremental_repair", "total_segments",
    "repair_parallelism", "segments_repaired", "last_event", "nodes", "datacenters",
    "blacklisted_tables", "repair_thread_count", "repair_unit_id", "segment_timeout",
    "adaptive_schedule",
    // getter-only
    "creation_time", "start_time", "end_time", "pause_time", "current_time",
    "estimated_time_of_arrival"
  })
  abstract static class RepairRunStatusOrder {}

  @JsonPropertyOrder({
    "id", "owner", "state", "intensity", "cluster_name", "keyspace_name", "column_families",
    "incremental_repair", "subrange_incremental_repair", "repair_parallelism",
    "scheduled_days_between", "nodes", "datacenters", "blacklisted_tables",
    "segment_count_per_node", "repair_thread_count", "repair_unit_id", "segment_timeout",
    "adaptive", "percent_unrepaired_threshold",
    // getter-only
    "creation_time", "pause_time", "next_activation"
  })
  abstract static class RepairScheduleStatusOrder {}

  public static void main(String[] args) throws Exception {
    if (args.length != 1) {
      throw new IllegalArgumentException("usage: ViewGoldenFixture <output dir>");
    }
    // As ReaperApplication.run and initialize do.
    DateTimeZone.setDefault(DateTimeZone.UTC);
    DateTimeUtils.setCurrentMillisFixed(NOW.getMillis());
    ObjectMapper mapper =
        Jackson.newObjectMapper()
            .registerModule(new JavaTimeModule())
            .registerModule(new JodaModule());
    // The properties Jackson finds through getters only (the ISO dates) come out in the order of
    // Class.getDeclaredMethods(), which changes from one JVM run to the next. Pin one of the orders
    // Java produces so the goldens are stable; the fields before them are always in this order.
    mapper.addMixIn(RepairRunStatus.class, RepairRunStatusOrder.class);
    mapper.addMixIn(RepairScheduleStatus.class, RepairScheduleStatusOrder.class);

    File dir = new File(args[0]);
    Map<String, Object> cases = new LinkedHashMap<>();

    cases.put("repair_run_status-running", running());
    cases.put("repair_run_status-not_started", notStarted());
    cases.put("repair_run_status-done_long", doneLong());
    cases.put("repair_run_status-paused", paused());
    cases.put("repair_run_status-error", error());
    cases.put("repair_run_status-incremental", incremental());
    cases.put("repair_run_status-null_collections", nullCollections());

    cases.put("repair_schedule_status-active", scheduleActive());
    cases.put("repair_schedule_status-paused", schedulePaused());
    cases.put("repair_schedule_status-test_data", scheduleTestData());

    cases.put("cluster_status-full", clusterFull());
    cases.put("cluster_status-empty", clusterEmpty());

    cases.put("repair_segments", segments());
    cases.put(
        "datacenter_availability",
        ImmutableMap.of("datacenterAvailability", DatacenterAvailability.ALL));
    cases.put("cluster_names", Arrays.asList("a<b>&c", "cluster2"));
    cases.put("doubles", doubles());
    cases.put("durations", durations());
    cases.put("intensities", intensities());

    for (Map.Entry<String, Object> e : cases.entrySet()) {
      Files.write(
          new File(dir, e.getKey() + ".json").toPath(),
          mapper.writeValueAsString(e.getValue()).getBytes(StandardCharsets.UTF_8));
    }
  }

  static TreeSet<String> set(String... s) {
    return new TreeSet<>(Arrays.asList(s));
  }

  static RepairUnit unit(boolean incremental, boolean subrangeIncremental) {
    return RepairUnit.builder()
        .clusterName("test")
        .keyspaceName("ks")
        .columnFamilies(set("t1", "t2"))
        .incrementalRepair(incremental)
        .subrangeIncrementalRepair(subrangeIncremental)
        .repairThreadCount(2)
        .timeout(30)
        .build(UNIT_ID);
  }

  static RepairRun.Builder run(RepairRun.RunState state, double intensity, int segmentCount) {
    return RepairRun.builder("test", UNIT_ID)
        .runState(state)
        .creationTime(new DateTime(2026, 12, 1, 8, 30, 0, DateTimeZone.UTC))
        .intensity(intensity)
        .segmentCount(segmentCount)
        .repairParallelism(RepairParallelism.DATACENTER_AWARE)
        .tables(set("t2", "t1"));
  }

  // RUNNING, 10 of 100 segments, started 1 h 2 min 3 s ago: duration and ETA set.
  static RepairRunStatus running() {
    RepairRun r =
        run(RepairRun.RunState.RUNNING, 0.5, 100)
            .startTime(NOW.minusHours(1).minusMinutes(2).minusSeconds(3))
            .cause(ODD)
            .owner("o'wner <x@y>")
            .lastEvent("segment 7 started")
            .build(RUN_ID);
    return new RepairRunStatus(r, unit(false, false), 10);
  }

  // NOT_STARTED with the builder defaults (cause "", owner "", last event "no events").
  static RepairRunStatus notStarted() {
    RepairRun r = run(RepairRun.RunState.NOT_STARTED, 0.75, 16).build(RUN_ID);
    return new RepairRunStatus(r, unit(false, false), 0);
  }

  // DONE: duration from start to end, 1 day 0 h 0 min 1 s; intensity 1.0.
  static RepairRunStatus doneLong() {
    DateTime start = NOW.minusDays(2);
    RepairRun r =
        run(RepairRun.RunState.DONE, 1.0, 100)
            .startTime(start)
            .endTime(start.plusDays(1).plusSeconds(1))
            .build(RUN_ID);
    return new RepairRunStatus(r, unit(false, false), 100);
  }

  // PAUSED: duration from start to now; ETA with integer division; intensity 0.9.
  static RepairRunStatus paused() {
    RepairRun r =
        run(RepairRun.RunState.PAUSED, 0.9, 7)
            .startTime(NOW.minusMinutes(21).minusMillis(1))
            .pauseTime(NOW.minusMinutes(1))
            .build(RUN_ID);
    return new RepairRunStatus(r, unit(false, false), 3);
  }

  // ERROR: no ETA; duration from start to end; odd intensity.
  static RepairRunStatus error() {
    RepairRun r =
        run(RepairRun.RunState.ERROR, 0.12345678, 10)
            .startTime(NOW.minusSeconds(11))
            .endTime(NOW)
            .build(RUN_ID);
    return new RepairRunStatus(r, unit(false, false), 4);
  }

  // Incremental unit with nodes, datacenters and blacklist; RUNNING with 0 segments repaired.
  static RepairRunStatus incremental() {
    RepairUnit u =
        unit(true, true)
            .with()
            .nodes(set("node2", "node1"))
            .datacenters(set("dc1"))
            .blacklistedTables(set("bl"))
            .build(UNIT_ID);
    RepairRun r =
        run(RepairRun.RunState.RUNNING, 0.25, 30)
            .startTime(NOW.minusSeconds(59).minusMillis(999))
            .repairParallelism(RepairParallelism.PARALLEL)
            .adaptiveSchedule(true)
            .build(RUN_ID);
    return new RepairRunStatus(r, u, 0);
  }

  // The 25-argument constructor with every nullable reference null.
  static RepairRunStatus nullCollections() {
    return new RepairRunStatus(
        null, null, null, null, 0, 0, null, null, null, null, null, null, null, null, 0.0, false,
        false, null, null, null, null, 0, null, 0, false);
  }

  static RepairSchedule.Builder schedule(RepairSchedule.State state, double intensity) {
    return RepairSchedule.builder(UNIT_ID)
        .state(state)
        .daysBetween(7)
        .nextActivation(NOW.plusDays(1))
        .runHistory(ImmutableList.of(RUN_ID))
        .repairParallelism(RepairParallelism.SEQUENTIAL)
        .intensity(intensity)
        .creationTime(new DateTime(2026, 11, 30, 23, 59, 59, 999, DateTimeZone.UTC))
        .owner("alice")
        .segmentCountPerNode(64);
  }

  static RepairScheduleStatus scheduleActive() {
    return new RepairScheduleStatus(
        schedule(RepairSchedule.State.ACTIVE, 0.75).build(SCHEDULE_ID), unit(false, false));
  }

  static RepairScheduleStatus schedulePaused() {
    RepairUnit u =
        unit(false, true).with().nodes(set("n1")).datacenters(set("dc2", "dc1")).build(UNIT_ID);
    return new RepairScheduleStatus(
        schedule(RepairSchedule.State.PAUSED, 1.0)
            .pauseTime(NOW.minusHours(3))
            .adaptive(true)
            .percentUnrepairedThreshold(10)
            .build(SCHEDULE_ID),
        u);
  }

  // RepairScheduleStatusTest.testJacksonJSONParsing's data object, with a fixed id.
  static RepairScheduleStatus scheduleTestData() {
    RepairScheduleStatus data = new RepairScheduleStatus();
    data.setClusterName("testCluster");
    data.setColumnFamilies(new ArrayList<String>());
    data.setCreationTime(DateTime.now().withMillis(0));
    data.setDaysBetween(2);
    data.setId(SCHEDULE_ID);
    data.setIntensity(0.75);
    data.setIncrementalRepair(false);
    data.setSubrangeIncrementalRepair(false);
    data.setKeyspaceName("testKeyspace");
    data.setOwner("testuser");
    data.setRepairParallelism(RepairParallelism.PARALLEL);
    data.setState(RepairSchedule.State.ACTIVE);
    return data;
  }

  static Map<String, String> endpoint(
      String dc, String rack, String ip, String alive, String status, String load) {
    Map<String, String> m = new TreeMap<>();
    m.put("DC", dc);
    m.put("RACK", rack);
    m.put("ENDPOINT_IP", ip);
    m.put("IS_ALIVE", alive);
    m.put("STATUS_WITH_PORT", status);
    m.put("LOAD", load);
    m.put("HOST_ID", HOST_ID.toString());
    m.put("RELEASE_VERSION", "4.1.3");
    m.put("TOKENS", "<hidden>");
    m.put("SEVERITY", "0.0");
    return m;
  }

  // NodesStatus(String, EndpointStates) as ClusterFacade builds it for the Management API, with
  // the HashMaps and HashSet of GossipInfo copied into sorted ones (Go writes sorted keys).
  static NodesStatus nodesStatus(String source, List<Map<String, String>> entity) {
    NodesStatus raw = new NodesStatus(source, new EndpointStates().entity(entity));
    List<NodesStatus.GossipInfo> sorted = new ArrayList<>();
    for (NodesStatus.GossipInfo g : raw.endpointStates) {
      Map<String, Map<String, List<NodesStatus.EndpointState>>> endpoints = new TreeMap<>();
      g.endpoints.forEach((dc, racks) -> endpoints.put(dc, new TreeMap<>(racks)));
      sorted.add(
          new NodesStatus.GossipInfo(
              g.sourceNode, endpoints, g.totalLoad, new TreeSet<>(g.endpointNames)));
    }
    return new NodesStatus(sorted);
  }

  static Cluster cluster() {
    return Cluster.builder()
        .withName("test<&>cluster")
        .withSeedHosts(set("127.0.0.2", "127.0.0.1"))
        .withPartitioner("org.apache.cassandra.dht.Murmur3Partitioner")
        .build();
  }

  // ClusterResource.getCluster with the HTTP management connection: jmxUsername "" and
  // jmxPasswordIsSet false.
  static ClusterStatus clusterFull() {
    return new ClusterStatus(
        cluster(),
        "",
        false,
        Arrays.asList(running()),
        Arrays.asList(scheduleActive()),
        nodesStatus(
            "127.0.0.1",
            Arrays.asList(
                endpoint("dc1", "rack1", "127.0.0.1", "true", "NORMAL,-9223372036854775808", "1.5"),
                endpoint("dc2", "rack1", "127.0.0.2", "false", "NORMAL,0", "100"))));
  }

  static ClusterStatus clusterEmpty() {
    return new ClusterStatus(
        cluster(),
        "",
        false,
        Collections.emptyList(),
        Collections.emptyList(),
        nodesStatus("127.0.0.1", Collections.emptyList()));
  }

  static RingRange range(String start, String end) {
    return new RingRange(new BigInteger(start), new BigInteger(end));
  }

  static Collection<RepairSegment> segments() {
    Segment notStartedRange =
        Segment.builder().withTokenRanges(Arrays.asList(range("-9223372036854775808", "0"))).build();
    RepairSegment notStarted =
        RepairSegment.builder(notStartedRange, UNIT_ID)
            .withRunId(RUN_ID)
            .withId(SEGMENT_ID_1)
            .build();

    Map<String, String> replicas = new TreeMap<>();
    // Keys whose ConcurrentHashMap order is also their sorted order (see README).
    replicas.put("10.0.0.1", "dc1");
    replicas.put("10.0.0.3", "dc2");
    Segment doneRange =
        Segment.builder()
            .withTokenRanges(
                Arrays.asList(
                    range("9223372036854775807", "9223372036854775808"),
                    range("100000000000000000000", "170141183460469231731687303715884105727")))
            .withReplicas(replicas)
            .build();
    RepairSegment done =
        RepairSegment.builder(doneRange, UNIT_ID)
            .withRunId(RUN_ID)
            .withId(SEGMENT_ID_2)
            .withState(RepairSegment.State.DONE)
            .withFailCount(2)
            .withCoordinatorHost("10.0.0.1")
            .withStartTime(NOW.minusMinutes(5).withMillis(NOW.minusMinutes(5).getMillis() + 123))
            .withEndTime(NOW)
            .withReplicas(new TreeMap<>(ImmutableMap.of("10.0.0.1", "dc1")))
            .withHostID(HOST_ID)
            .build();
    return Arrays.asList(notStarted, done);
  }

  static final double[] DOUBLES = {
    0.0, 0.1, 0.25, 0.5, 0.75, 0.9, 1.0, 0.12345678, 1.0E-5, 1.0E-4, 0.001, 0.0011, 100.0, 1.5,
    123456.789, 9999999.0, 1.0E7, 1.2345678E7, 1.0E21, -0.5, -0.0, Double.MIN_VALUE, Double.MAX_VALUE
  };

  static Map<String, Object> doubles() {
    double[] rounded = new double[DOUBLES.length];
    for (int i = 0; i < DOUBLES.length; i++) {
      rounded[i] = RepairRunStatus.roundDoubleNicely(DOUBLES[i]);
    }
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("values", DOUBLES);
    m.put("rounded", rounded);
    m.put("special", new Double[] {Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY});
    return m;
  }

  static final long[] DURATIONS = {
    0L, 1L, 999L, 1000L, 1999L, 11000L, 59999L, 60000L, 61000L, 90000L, 110000L, 1260000L,
    3600000L, 3723000L, 7205000L, 86400000L, 86401000L, 90061000L, 172800000L, 2L * 86400000L + 1000L,
    400L * 86400000L + 3600000L + 60000L + 1000L
  };

  static List<Object[]> durations() {
    List<Object[]> out = new ArrayList<>();
    for (long ms : DURATIONS) {
      out.add(new Object[] {ms, DurationFormatUtils.formatDurationWords(ms, true, false)});
    }
    return out;
  }

  // Every intensity the API accepts, (0, 1], ends up as roundDoubleNicely(k / 10000) for k in 0..10000.
  // Double.toString in Java 17 is not always the shortest representation; list the values where it
  // is not, so the Go formatter (shortest digits) is known to match on the whole domain.
  static Map<String, Object> intensities() {
    List<Object[]> notShortest = new ArrayList<>();
    for (int k = 0; k <= 10000; k++) {
      double r = RepairRunStatus.roundDoubleNicely(k / 10000.0);
      String java = Double.toString(r);
      BigDecimal shortest = null;
      for (int p = 1; p <= 17; p++) {
        BigDecimal d = new BigDecimal(r).round(new MathContext(p, RoundingMode.HALF_EVEN));
        if (d.doubleValue() == r) {
          shortest = d;
          break;
        }
      }
      if (new BigDecimal(java).compareTo(shortest) != 0) {
        notShortest.add(new Object[] {k, java, shortest.toString()});
      }
    }
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("checked", 10001);
    m.put("not_shortest", notShortest);
    return m;
  }
}
