# Java-written `reaper.db` fixture

> **Frozen fixture.** It was generated from the Java Reaper, which this branch no longer contains. The generator and the steps below live in the history of the `master` branch; Go tests read the data as it is.

`reaper.db` is a SQLite database written by Java Reaper's `MemoryStorageFacade`, and
`golden.json` is Java's view of every entity in it, read back through Java's own DAOs after
reopening the database in a new facade. `java_db_test.go` copies the database, opens the copy
with Go storage and compares every entity with `golden.json`; it then writes to the copy and
checks that the rows Go must not touch stay byte-identical.

The fixture is the source of truth. If Go reads a field differently from `golden.json`, the Go
storage code is wrong (RGO-07 to RGO-11): fix it there, never in the comparison.

## Contents

`JavaDbFixture.java` writes:

- clusters `seeds` (Murmur3 partitioner, seeds `10.0.0.2`, `10.0.0.1`, ACTIVE, JMX port 7199)
  and `jmx` (no partitioner, UNREACHABLE, JMX port 7100, JMX credentials `admin`/`s3cret`);
- repair units on `seeds`, one per option: `full` (two tables, thread count 2, timeout 30),
  `incremental`, `subrange_incremental`, `nodes`, `datacenters`, `blacklist`; and `jmx_unit` on
  `jmx`;
- one repair run per `RunState`, each with four segments, one per segment `State`. The RUNNING
  run's segments carry a replicas map, a host ID, a coordinator, fail counts and one coalesced
  segment with two token ranges. The ERROR run has NULL cause, owner and last event; the DONE run
  has empty ones. Times have non-zero milliseconds;
- schedules `active` (run history and last run), `paused` (pause time, NULL owner) and `adaptive`
  (percent unrepaired threshold 10);
- one `diag_event_subscription` row on `seeds`.

`golden.json` holds `clusters`, `repair_units`, `repair_runs` (keyed by `RunState`, each with its
`segments`) and `repair_schedules` (keyed by name). Field names are the Go field names; times are
epoch millis or `null`; tokens are decimal strings; sets are in the order Java returns them. It
also holds two raw row dumps, in the format of `../daocompat`: `cluster_jmx_rows`
(`SELECT name, properties, jmx_username, jmx_password FROM cluster ORDER BY name`) and
`diag_event_subscription_rows` (every column, rowid order). Go does not model these columns, so
they must be byte-identical after Go has written to the database.

## Regenerating

Needs Java 17 and Maven. From anywhere in the repository:

```bash
go/internal/storage/testdata/java-db/generate.sh
```

The script rebuilds the shaded jar only when it is missing or older than `src/server/src/main`,
compiles the Java programs in this directory against it, and writes `reaper.db` and
`golden.json` here. Every UUID changes on each run (they are time UUIDs); everything else is
stable. Commit both files together.

## Verifying that Java reads what Go wrote

```bash
go/internal/storage/testdata/java-db/generate.sh verify
```

This runs `TestJavaDB_roundTrip` with `REAPER_JAVA_DB_KEEP` set to a temporary directory, so the
test leaves its Go-modified copy of `reaper.db` there, then runs `JavaDbReadBack` on it.
`JavaDbReadBack` opens the database with `MemoryStorageFacade`, reads every cluster, unit, run,
segment, schedule and subscription, checks that the run Go added is there with its three
segments, prints the counts and exits 1 on any error. It needs Java and Maven, so CI does not run
it; CI runs the HTTP-level variant instead: `go/contract/datacompat.sh` (part of `make contract`
and the `Go contract` workflow) keeps the same Go-modified `reaper.db`, starts the Java Reaper
release image on it and checks `GET /cluster` and `GET /repair_schedule` (see
`go/contract/README.md`).
