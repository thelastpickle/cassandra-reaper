# Cluster and repair unit DAO fixture

> **Frozen fixture.** It was generated from the Java Reaper, which this branch no longer contains. The generator and the steps below live in the history of the `master` branch; Go tests read the data as it is.

`fixture.json` records the rows Java's `MemoryClusterDao` and `MemoryRepairUnitDao` write, so the Go
DAOs can be checked against them in both directions (`dao_fixture_test.go`):

- `clusters`: the inputs given to `addCluster`:
  - `plain`: partitioner, two seeds in non-sorted order, ACTIVE, last contact 2026-12-14, default
    JMX port, no credentials;
  - `nopartitioner`: no partitioner, UNREACHABLE, last contact `LocalDate.MIN`;
  - `jmx`: JMX port 7100 and credentials `u`/`p`.
- `repair_units`: the units returned by `addRepairUnit` (with their time UUIDs). Sets are given as
  `LinkedHashSet`s, so Java writes them in the listed, non-sorted order.
- `cluster_rows`, `repair_unit_rows`: every row of `cluster` and `repair_unit`, in rowid order, read
  through a second JDBC connection. Each column is `{name, type, value}`: `type` is SQLite's
  `typeof(col)`; text is a string, integer a number, blob lower-case hex, null `null`.

The fixture is the source of truth. If a Go change makes a case fail, the Go code is wrong.

## Regenerating

`DaoCompatFixture.java` declares `package io.cassandrareaper.storage` and uses only public classes,
so it compiles against the shaded jar alone. Rebuild the jar first if `src/server/src/main` is newer
than it. From the repository root:

```bash
# Only if the jar is missing or stale. -Denforcer.skip=true is needed with -pl.
mvn -pl src/server package -DskipTests -Denforcer.skip=true
JAR=$(ls -t src/server/target/cassandra-reaper-*-SNAPSHOT.jar | grep -v -e sources -e javadoc -e original | head -1)
OUT=$(mktemp -d)
javac -nowarn -cp "$JAR" -d "$OUT" go/internal/storage/testdata/daocompat/DaoCompatFixture.java
java -cp "$OUT:$JAR" io.cassandrareaper.storage.DaoCompatFixture go/internal/storage/testdata/daocompat/fixture.json
```

The program writes the file given as its argument into a fresh temporary storage directory, then
exits explicitly (the storage facade leaves a non-daemon thread running). Logback logs go to stdout
and are not part of the fixture. The repair unit UUIDs change on every run; everything else is
stable.
