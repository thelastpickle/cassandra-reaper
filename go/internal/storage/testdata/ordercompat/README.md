# Repair run and schedule ordering fixture

> **Frozen fixture.** It was generated from the Java Reaper, which this branch no longer contains. The generator and the steps below live in the history of the `master` branch; Go tests read the data as it is.

`fixture.json` records what Java's `MemoryRepairRunDao` and `MemoryRepairScheduleDao` write and
list, so the Go DAOs can be checked against them (`order_fixture_test.go`):

- `runs`: the ids of eight runs added with `addRepairRun` (no segments) on cluster `orders`.
  `r0`, `r2` and `r5` share one creation time, `r1`, `r3` and `r6` share another, and `r4` and
  `r7` have their own. States are mixed (RUNNING, PAUSED, NOT_STARTED, DONE), so ties occur both
  in the plain listing and inside the prioritised groups. Insertion order does not follow
  creation time.
- `schedules`: the ids of four schedules across two units. `unit1` (keyspace `zeta`) is inserted
  before `unit2` (keyspace `alpha`), so the `(cluster_name, keyspace_name)` index order differs
  from rowid order. The even ones set every optional field (threshold, run history, last run,
  pause time).
- `orders`: the id sequences Java returns for `getRepairRunsForCluster` (no limit and limit 4),
  `getRepairRunsForClusterPrioritiseRunning` (no limit and limit 4),
  `getClusterRunStatuses(name, 5)`, `getRepairRunsWithState(RUNNING)`,
  `getRepairRunsForUnit(unit1)`, `getAllRepairSchedules()`, `getRepairSchedulesForCluster(name)`,
  `getRepairSchedulesForCluster(name, false)`, `getRepairSchedulesForKeyspace("alpha")` and
  `getRepairSchedulesForClusterAndKeyspace(name, "zeta")`.
- `repair_unit_rows`, `repair_run_rows`, `repair_schedule_rows`: every row of those tables, in
  rowid order, read through a second JDBC connection. Each column is `{name, type, value}`:
  `type` is SQLite's `typeof(col)`; text is a string, integer and real are numbers, blob is
  lower-case hex, null is `null`.
- `paused_delete`: what `deleteRepairRun` returns for a PAUSED run, in a separate storage. Java's
  `runState(DELETED)` clears the pause time, so the delete succeeds.

The fixture is the source of truth. If a Go change makes a case fail, the Go code is wrong.

## Regenerating

`OrderCompatFixture.java` declares `package io.cassandrareaper.storage` and uses only public
classes, so it compiles against the shaded jar alone. Rebuild the jar first if `src/server/src/main`
is newer than it. From the repository root:

```bash
# Only if the jar is missing or stale. -Denforcer.skip=true is needed with -pl.
mvn -pl src/server package -DskipTests -Denforcer.skip=true
JAR=$(ls -t src/server/target/cassandra-reaper-*-SNAPSHOT.jar | grep -v -e sources -e javadoc -e original | head -1)
OUT=$(mktemp -d)
javac -nowarn -cp "$JAR" -d "$OUT" go/internal/storage/testdata/ordercompat/OrderCompatFixture.java
java -cp "$OUT:$JAR" io.cassandrareaper.storage.OrderCompatFixture go/internal/storage/testdata/ordercompat/fixture.json
```

The program exits explicitly (the storage facade leaves a non-daemon thread running). Logback logs
go to stdout and are not part of the fixture. The UUIDs change on every run; everything else is
stable.
