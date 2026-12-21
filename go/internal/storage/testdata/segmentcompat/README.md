# Repair segment DAO fixture

> **Frozen fixture.** It was generated from the Java Reaper, which this branch no longer contains. The generator and the steps below live in the history of the `master` branch; Go tests read the data as it is.

`fixture.json` records the rows Java's `MemoryRepairSegmentDao` writes and what it reads back, so
the Go DAO can be checked against them in both directions (`segment_fixture_test.go`):

- `inputs`: the segments given to `addRepairSegments`, in order, each with its token ranges as
  `[start, end]` decimal strings and its replicas (inserted in the listed, non-sorted order):
  - `a`: one Murmur3 range, replicas `127.0.0.2` then `127.0.0.1`;
  - `b`: three ranges, from `Long.MIN_VALUE` to one ending at `Long.MAX_VALUE`;
  - `c`: one RandomPartitioner range above 2^64;
  - `d`: then updated through `updateRepairSegment` (`update`: coordinator host, start and end
    times in millis, fail count 2, DONE);
  - `e`: with `host_id`.
- `expected`: what `getRepairSegmentsForRun` returns, in order. It also holds a legacy row,
  inserted with plain SQL and `token_ranges = '[]'`, which reads back as one range from
  `start_token`/`end_token`.
- `cluster_rows`, `repair_unit_rows`, `repair_run_rows`, `repair_segment_rows`: every row of those
  tables, in rowid order, read through a second JDBC connection. Each column is
  `{name, type, value}`: `type` is SQLite's `typeof(col)`; text is a string, integer a number, blob
  lower-case hex, null `null`.

The fixture is the source of truth. If a Go change makes a case fail, the Go code is wrong. Java
writes `replicas` in the map's iteration order and Go writes the keys sorted, so that column is
compared as a JSON object.

## Regenerating

`SegmentCompatFixture.java` declares `package io.cassandrareaper.storage` and uses only public
classes, so it compiles against the shaded jar alone. Rebuild the jar first if `src/server/src/main`
is newer than it. From the repository root:

```bash
# Only if the jar is missing or stale. -Denforcer.skip=true is needed with -pl.
mvn -pl src/server package -DskipTests -Denforcer.skip=true
JAR=$(ls -t src/server/target/cassandra-reaper-*-SNAPSHOT.jar | grep -v -e sources -e javadoc -e original | head -1)
OUT=$(mktemp -d)
javac -nowarn -cp "$JAR" -d "$OUT" go/internal/storage/testdata/segmentcompat/SegmentCompatFixture.java
java -cp "$OUT:$JAR" io.cassandrareaper.storage.SegmentCompatFixture go/internal/storage/testdata/segmentcompat/fixture.json
```

The program writes the file given as its argument into a fresh temporary storage directory, then
exits explicitly (the storage facade leaves a non-daemon thread running). Logback logs go to stdout
and are not part of the fixture. The UUIDs change on every run; everything else is stable.
