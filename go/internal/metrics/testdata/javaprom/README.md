# Java Prometheus exposition fixtures

> **Frozen fixture.** It was generated from the Java Reaper, which this branch no longer contains. The generator and the steps below live in the history of the `master` branch; Go tests read the data as it is.

- `java-idle.txt`: `/prometheusMetrics` of an idle Java Reaper (memory storage), captured while
  planning RGO-41. It is the source for `go/docs/metrics.md` (every family Java exports) and for
  the content type (`text/plain; version=0.0.4; charset=utf-8`).
- `golden.txt`: what `DropwizardExports` writes, with `PrometheusMetricsFilter` and
  `PrometheusMetricsConfiguration.getCustomSampleMethodBuilder()` as `ReaperApplication.run`
  wires them, for a registry populated like a running repair by `PromGoldenFixture.java`.
  `TestExporter_golden` registers the same metrics in Go and compares the two texts
  semantically (expfmt).

Cases in `golden.txt`:

- RepairRunner `segmentsDone`, `segmentsTotal`, `millisSinceLastRepair`, `repairProgress` for two
  repair units on one cluster (`test-cluster`, a hyphen) and keyspace: one family each, two label
  sets differing in `repairid` (and legacy `runid` on `millisSinceLastRepair`).
- The per-cluster forms `<metric>.<cluster>.<unit>` of the same four for unit 1: no mapper
  config matches, so only sanitised; `repairProgress` and `millisSinceLastRepair` are ignored
  through `PrometheusMetricsFilter.ignoreMetric` and absent.
- RepairScheduleService `millisSinceLastRepairForSchedule`, `unfulfilledRepairSchedule`.
- SegmentRunner counters `postpone.<h>.<c>.<k>` (mapped), `abort.127-0-0-1` (sanitised),
  `takeLead.failed`; timers `runRepair` and `repairing` (mapped, 3 updates each, seconds),
  `takeLead` (no update: all zero); histogram `openFiles` (3 values, no unit conversion).
- `RepairManager.repairDone.DONE` counter, the connection factory's `connections.127x0x0x1`
  counter and `openHttpManagementConnections` gauge, `Heart.updatingNodeMetrics` timer (1 update).

The fixture is the source of truth. If a Go change makes a case fail, the Go code is wrong.

## Regenerating

`PromGoldenFixture.java` declares `package io.cassandrareaper.metrics`. It is compiled with the
current `PrometheusMetricsFilter` and `PrometheusMetricsConfiguration` sources against the shaded
jar (Dropwizard metrics, simpleclient 0.16.0). It uses no Mockito: the shaded jar lacks it. From
the repository root:

```bash
# Only if the jar is missing. -Denforcer.skip=true is needed with -pl.
mvn -pl src/server package -DskipTests -Denforcer.skip=true
JAR=$(ls -t src/server/target/cassandra-reaper-*-SNAPSHOT.jar | grep -v -e sources -e javadoc -e original | head -1)
M=src/server/src/main/java/io/cassandrareaper/metrics
OUT=$(mktemp -d)
javac -nowarn -cp "$JAR" -d "$OUT" $M/PrometheusMetricsFilter.java $M/PrometheusMetricsConfiguration.java \
  go/internal/metrics/testdata/javaprom/PromGoldenFixture.java
java -cp "$OUT:$JAR" io.cassandrareaper.metrics.PromGoldenFixture go/internal/metrics/testdata/javaprom/golden.txt
```

The timers record all values within one second of their creation, so Dropwizard's
`ExponentiallyDecayingReservoir` weights them equally and the Go reservoir (no decay) gives the
same quantiles.
