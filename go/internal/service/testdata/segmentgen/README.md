# SegmentGenerator differential fixture

> **Frozen fixture.** It was generated from the Java Reaper, which this branch no longer contains. The generator and the steps below live in the history of the `master` branch; Go tests read the data as it is.

`fixture.json` holds inputs and outputs of Java's `io.cassandrareaper.service.SegmentGenerator`
for 20 random rings (fixed seed) plus 4 hand-picked edge cases. `TestSegmentGenerator_differentialFixture`
runs the Go `SegmentGenerator` on every case and requires the exact same segments, in the same order,
or the exact same error message.

The fixture is the source of truth. If a Go change makes a case fail, the Go code is wrong.

## Format

Tokens are decimal strings. `replicasToRange` lists the entries of Java's map in the order Java iterated
them, which is the order `generateSegments` used. `segments` is each segment's `getTokenRanges()`, in order.
`error` is the exception message when `generateSegments` threw, and `segments` is then empty.

## Regenerating

`SegmentGenFixture.java` declares `package io.cassandrareaper.service` so it can call the package-private
generator. It is compiled together with the current sources of the classes it depends on, against the
shaded jar for everything else, so a stale jar cannot leak into the fixture. From the repository root:

```bash
mvn -pl src/server package -DskipTests   # only if src/server/target/cassandra-reaper-*-SNAPSHOT.jar is missing
JAR=$(ls src/server/target/cassandra-reaper-*-SNAPSHOT.jar | grep -v -e sources -e javadoc -e original | head -1)
S=src/server/src/main/java/io/cassandrareaper
OUT=$(mktemp -d)
javac -nowarn -cp "$JAR" -d "$OUT" \
  $S/service/SegmentGenerator.java $S/service/RingRange.java $S/core/Segment.java $S/service/RepairRunService.java \
  go/internal/service/testdata/segmentgen/SegmentGenFixture.java
java -cp "$OUT:$JAR" io.cassandrareaper.service.SegmentGenFixture go/internal/service/testdata/segmentgen/fixture.json
```

The program writes the file given as its argument. Logback logs go to stdout and are not part of the fixture.

Regenerating after a change to Java's `SegmentGenerator` is intentional: explain the change in the PR.
If `TestSegmentGeneratorFixture_Coverage` fails after a regeneration, change `SEED` and regenerate.
