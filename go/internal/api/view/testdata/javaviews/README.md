# Java view golden files

> **Frozen fixture.** It was generated from the Java Reaper, which this branch no longer contains. The generator and the steps below live in the history of the `master` branch; Go tests read the data as it is.

Each `.json` file here is the exact `ObjectMapper.writeValueAsString` output of Java Reaper for one
fixed input, written by `ViewGoldenFixture.java` with the mapper the server builds
(`Jackson.newObjectMapper()` plus `JavaTimeModule` and `JodaModule`, as in
`ReaperApplication.initialize`), with `DateTimeZone.setDefault(UTC)` (as in `ReaperApplication.run`)
and `DateTime.now()` fixed at `2026-12-16T10:00:00Z`. There is no trailing newline.

The files are the source of truth. If a Go change makes a golden test fail, the Go code is wrong.
Do not edit them by hand: change the fixture and regenerate.

| File | What it pins |
|---|---|
| `repair_run_status-running.json` | `RepairRunStatus(RepairRun, RepairUnit, 10)`, RUNNING, 10/100 segments, started 1 h 2 min 3 s ago: `duration`, ETA. `cause` holds `<>&"`, non-ASCII, U+2028 and control characters |
| `repair_run_status-not_started.json` | NOT_STARTED with the builder defaults (`cause` and `owner` `""`, `last_event` `no events`): `duration`, ETA and dates `null` |
| `repair_run_status-done_long.json` | DONE, 1 day 0 h 0 min 1 s from start to end, intensity 1.0. The ETA is set (`now`): Java only nulls it for ERROR, DELETED, ABORTED |
| `repair_run_status-paused.json` | PAUSED, duration from start to now, ETA with `long` division, intensity 0.9 |
| `repair_run_status-error.json` | ERROR: no ETA, intensity 0.12345678 |
| `repair_run_status-incremental.json` | Incremental unit with nodes, datacenters and blacklist; adaptive; RUNNING with 0 segments repaired (no ETA) |
| `repair_run_status-null_collections.json` | The 25-argument constructor with every reference argument `null` |
| `repair_schedule_status-active.json`, `-paused.json` | `RepairScheduleStatus(RepairSchedule, RepairUnit)`; `percent_unrepaired_threshold` -1 when unset |
| `repair_schedule_status-test_data.json` | `RepairScheduleStatusTest.testJacksonJSONParsing`'s object (no-argument constructor and setters, fixed id) |
| `cluster_status-full.json`, `-empty.json` | `ClusterStatus` as `ClusterResource.getCluster` builds it with the HTTP management connection (`jmx_username` `""`, `jmx_password_is_set` `false`); `nodes_status` from `NodesStatus(String, EndpointStates)` |
| `repair_segments.json` | The `Collection<RepairSegment>` that `GET /repair_run/{id}/segments` returns: dates as epoch milliseconds, tokens beyond `Long.MAX_VALUE` as JSON integers |
| `datacenter_availability.json` | `GET /reaper/datacenterAvailability` |
| `cluster_names.json` | `GET /cluster`: a list of names |
| `doubles.json` | `Double.toString` through Jackson, `roundDoubleNicely`, and NaN/Infinity (written as strings) |
| `durations.json` | `DurationFormatUtils.formatDurationWords(ms, true, false)` (commons-lang3 3.18.0) |
| `intensities.json` | Every intensity the API accepts goes through `roundDoubleNicely`; lists the ones where Java 17's `Double.toString` is not the shortest representation (none) |

## Property order of the ISO dates

`RepairRunStatus` and `RepairScheduleStatus` expose their dates through getters only
(`getCreationTimeIso8601`, ...). Jackson lists such properties in the order of
`Class.getDeclaredMethods()`, which changes from one JVM run to the next: a Java server writes
`estimated_time_of_arrival` either first or last among the run's dates, and `next_activation` first or
last among the schedule's. The fixture pins one order Java produces with a `@JsonPropertyOrder` mix-in
(dates in source order for runs; `creation_time`, `pause_time`, `next_activation` for schedules);
every other property keeps the order Jackson always gives it. Go writes the same order.

## Map and set order

Java holds sets in `HashSet`s and maps in `HashMap`s or `ConcurrentHashMap`s, so it writes them in
hash order; Go keeps sets as sorted slices and writes map keys sorted. JSON object key order means
nothing to a parser, and the contract suite compares sets as unordered, so this is a documented
deviation, not something Go reproduces. The fixture therefore:

- passes `TreeSet`s wherever Java takes a `Set` (run tables, unit column families, nodes, ...);
- copies `NodesStatus`'s `HashMap`s and `HashSet` into `TreeMap`s and a `TreeSet` before
  serialising (Java would write `dc2` before `dc1`);
- uses replica keys `10.0.0.1` and `10.0.0.3`, whose `ConcurrentHashMap` order is also their sorted
  order, because `Segment` and `RepairSegment` copy replicas into a `ConcurrentHashMap` (Java writes
  `127.0.0.2` before `127.0.0.1`).

`Double.MIN_VALUE` in `doubles.json` is written `4.9E-324` by Java 17, where the shortest form Go
uses is `5.0E-324`; the Go test lists it as a known deviation. `intensities.json` shows the values the
API produces are all written in their shortest form.

## Regenerating

`ViewGoldenFixture.java` declares `package io.cassandrareaper.resources.view` (for the
package-private `roundDoubleNicely`). It is compiled together with the current sources of the view
classes, against the shaded jar for everything else. From the repository root:

```bash
# Only if the jar is missing. -Denforcer.skip=true is needed with -pl.
mvn -pl src/server package -DskipTests -Denforcer.skip=true
JAR=$(ls -t src/server/target/cassandra-reaper-*-SNAPSHOT.jar | grep -v -e sources -e javadoc -e original | head -1)
V=src/server/src/main/java/io/cassandrareaper/resources/view
D=go/internal/api/view/testdata/javaviews
OUT=$(mktemp -d)
javac -nowarn -cp "$JAR" -d "$OUT" \
  $V/RepairRunStatus.java $V/RepairScheduleStatus.java $V/ClusterStatus.java $V/NodesStatus.java \
  $D/ViewGoldenFixture.java
java -cp "$OUT:$JAR" io.cassandrareaper.resources.view.ViewGoldenFixture $D
```

The program overwrites every `.json` file in the directory given as its argument. Thanks to the
mix-ins above, the output is stable from run to run.

## Through the API

The view types' `MarshalJSON` output equals these files byte for byte. Sent through
`api.writeJSON` (encoding/json), strings keep that form except U+2028 and U+2029, which encoding/json
always escapes as `\u2028` and `\u2029` and Jackson writes raw: JSON-equal, not byte-equal.
