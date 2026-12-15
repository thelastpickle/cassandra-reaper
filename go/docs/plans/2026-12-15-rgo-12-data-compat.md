# RGO-12 Java-written `reaper.db` Compatibility Test Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Prove that Go storage reads every entity of a `reaper.db` written by Java Reaper exactly
as Java reads it, and that Java can still open the database after Go has written to it, so users
can switch to Go and back without losing their clusters, schedules or run history.

**Architecture:**
- `go/internal/storage/testdata/java-db/`: a Java program (`JavaDbFixture.java`) drives
  `MemoryStorageFacade` directly (no Cassandra) and writes `reaper.db` plus `golden.json`, the
  Java view of every entity read back through Java's own DAOs. A second Java program
  (`JavaDbReadBack.java`) opens a Go-modified copy and reads everything. `generate.sh` builds and
  runs both. `README.md` documents regeneration.
- `go/internal/storage/java_db_test.go`: copies the fixture into `t.TempDir()`, opens it with
  `NewStorage`, compares every entity to `golden.json`, then writes updates and checks that the
  rows Go must not touch stay byte-identical.

**Tech Stack:** Go 1.26 stdlib, `internal/storage` (RGO-07–11), `internal/core`; Java 17 and the
shaded Reaper jar (fixture generation only, never in CI).

**Spec:** `go/docs/tickets/RGO-12-data-compat.md`; README "Porting rules" and "Definition of done";
the existing compat fixtures in `go/internal/storage/testdata/daocompat/` (follow
`README.md` and `DaoCompatFixture.java` there for build commands, Jackson usage, temp dir and the
explicit `System.exit`).

Java sources: `storage/MemoryStorageFacade.java`, `storage/cluster/MemoryClusterDao.java`,
`storage/repairunit/MemoryRepairUnitDao.java`, `storage/repairrun/MemoryRepairRunDao.java`,
`storage/repairsegment/MemoryRepairSegmentDao.java`,
`storage/repairschedule/MemoryRepairScheduleDao.java`, `storage/events/MemoryEventsDao.java`,
`core/{Cluster,JmxCredentials,ClusterProperties,RepairUnit,RepairRun,RepairSegment,Segment,RepairSchedule,DiagEventSubscription}.java`
(all under `src/server/src/main/java/io/cassandrareaper/`).

## Global Constraints

- **Branch.** `rgo-12-data-compat`, already created from `go-rewrite`, with this plan committed.
  Commit per task: `go/storage: ... (RGO-12)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- No new Go dependencies. Java programs declare `package io.cassandrareaper.storage` and compile
  against the shaded jar alone (as `DaoCompatFixture.java` does); they are not part of Maven.
- The Go test needs no Java: CI has none. Java runs only in `generate.sh`.
- `reaper.db` stays under 300 KB. Keep segment counts small (a handful per run).
- **The fixture is the source of truth.** A field Go reads differently from `golden.json` is a bug
  in RGO-07–11 storage code: fix it there in its own commit (`go/storage: fix ... (RGO-12)`), with
  a regression test in that DAO's test file. Never special-case the comparison. If the fix would
  change an HTTP/JSON/SQL/env behavior compared with Java, stop and report `blocked`.

## Decisions (builder's calls)

1. **Fixture generation: JUnit-free Java program on `MemoryStorageFacade`**, as the ticket
   recommends. No real-run data is needed.
2. **Contents** (fixed names so the Go test can address entities by name, not by time UUID):
   - Clusters: `seeds` (Murmur3 partitioner, seeds `10.0.0.2`,`10.0.0.1`, ACTIVE, last contact
     2026-12-14, `ClusterProperties` JMX port 7199) and `jmx` (JMX port 7100, `JmxCredentials`
     `admin`/`s3cret`, UNREACHABLE).
   - Repair units on `seeds`, one per option: `full` (two tables, nodes, datacenters empty,
     thread count 2, timeout 30), `incremental` (incremental true), `subrange_incremental`
     (incremental and subrange incremental true), `nodes` (two nodes), `datacenters` (two DCs),
     `blacklist` (two blacklisted tables, no column families), plus one unit on `jmx`.
   - Runs: one per `RunState` (`NOT_STARTED, RUNNING, ERROR, DONE, PAUSED, ABORTED, DELETED`),
     each with the start/end/pause times its state requires (follow `RepairRun.Builder.build`
     checks), cause, owner, last event, intensity, parallelism, tables and `adaptiveSchedule`
     varied across runs. Each run has 4 segments: one in each `RepairSegment.State`
     (`NOT_STARTED, RUNNING, DONE, STARTED`). The RUNNING run's segments additionally carry: one
     multi-range (2 token ranges, coalesced) segment, replicas map with 3 entries, `hostID`,
     `coordinatorHost`, `failCount` 2, start/end times. Set these via the builder where possible,
     else via `updateRepairSegment` after insertion.
   - Schedules: ACTIVE (2 runs in `runHistory`, `lastRun` set), PAUSED (`pauseTime` set),
     adaptive (`adaptive(true)`, `percentUnrepairedThreshold` 10), each on its own unit.
   - One `DiagEventSubscription` on cluster `seeds` through `MemoryEventsDao.addEventSubscription`
     (reach the DAO with `storage.getEventsDao()`), with nodes, events and all three export fields.
3. **`golden.json` shape.** Built by `JavaDbFixture` after reopening the database in a *new*
   `MemoryStorageFacade` and reading through the DAOs (`getClusters`, `getRepairUnit`,
   `getRepairRun`, `getRepairSegmentsForRun`, `getAllRepairSchedules`). Field names are the Go
   field names; times are epoch millis or `null`; dates `"YYYY-MM-DD"` or `"MIN"`; tokens
   decimal strings; UUIDs canonical strings; sets as JSON arrays in the order Java returns them;
   enums by `name()`. Top level:
   `{"clusters":[…], "repair_units":{"<name>":{…}}, "repair_runs":{"<RunState>":{…, "segments":[…]}}, "repair_schedules":{"active"|"paused"|"adaptive":{…}}, "cluster_jmx_rows":[…], "diag_event_subscription_rows":[…]}`.
   Clusters also carry `jmxPort`, `jmxUsername` (Java's view; Go ignores them, see 5). The two
   `*_rows` arrays are raw rows in the daocompat format (`{name,type,value}` per column, blobs as
   hex) of `SELECT name, properties, jmx_username, jmx_password FROM cluster ORDER BY name` and
   `SELECT * FROM diag_event_subscription ORDER BY rowid`.
4. **Comparison in Go.** Decode `golden.json` into Go structs mirroring the shape; convert each
   Go entity to the same struct (helper `goldenOf…` functions in the test file) and compare with
   `reflect.DeepEqual`, reporting the field name on mismatch. Segments compare as a set keyed by
   ID. Sets compare in the order Go returns them only if Java's order is sorted; otherwise compare
   sorted copies, and note which in a comment (Go sorts sets on write, RGO-08).
5. **JMX and properties are not ported** (`core.Cluster` has no JMX fields). Go's `AddCluster`
   carries `properties`, `jmx_username` and `jmx_password` through. The byte-identical check uses
   the raw rows from Decision 3, before and after Go writes.
6. **Round trip (ticket Scope 3).** The Go test `TestJavaDB_roundTrip` writes to the copy:
   `UpdateCluster` on both clusters (state change), a state change on the RUNNING run and one of
   its segments, `UpdateRepairSchedule` appending to the ACTIVE schedule's `runHistory`, and
   `AddRepairRun` with 3 segments on unit `full`. It then re-reads through a fresh `NewStorage`
   and asserts the writes, plus the byte-identical rows. When env `REAPER_JAVA_DB_KEEP` names a
   directory, the test copies the modified `reaper.db` there (local use only).
   `JavaDbReadBack.java <dir>` opens that directory with `MemoryStorageFacade`, reads every
   cluster, unit, run, segment, schedule and subscription, checks the new run exists with 3
   segments, prints counts, and exits 1 on any exception. `generate.sh verify` runs the Go test
   with `REAPER_JAVA_DB_KEEP` then `JavaDbReadBack`. Wiring this into CI stays with RGO-45 item 4,
   which already names it; add a "Note from RGO-12" to `RGO-45-contract-harness.md` pointing at
   `generate.sh verify`.

## Review Focus

1. **Go opening a Java-initialised database re-runs or rejects migrations.** Expected: `NewStorage`
   on the copy succeeds and leaves `sqlite_master` unchanged. Pin in Task 2
   (`TestJavaDB_schemaUnchangedOnOpen`).
2. **Time zone / millisecond truncation of DateTime columns.** Expected: equal millis. Covered by
   the field comparison; make sure at least one time has non-zero millis in the fixture.
3. **Multi-range segment token ranges and replicas order.** Expected: same ranges in the same
   order, same replicas map. Covered by the RUNNING run's segments.
4. **Null vs empty** (`coordinator_host`, `host_id`, `last_run`, `pause_time`, `owner`,
   partitioner absent). Expected: Go zero values where Java has null. Covered by including both
   set and unset cases across runs/segments/schedules.
5. **Opening the testdata file in place.** Expected: the test never writes to
   `testdata/java-db/reaper.db` (it copies first). Pin in Task 2: compute the fixture's SHA-256
   before and after the package's tests (`t.Cleanup`) and fail on change.

---

### Task 1: Java fixture generator, `reaper.db`, `golden.json`

**Files:**
- Create: `go/internal/storage/testdata/java-db/JavaDbFixture.java`
- Create: `go/internal/storage/testdata/java-db/generate.sh` (executable, `set -euo pipefail`,
  run from anywhere: resolves the repo root with `git rev-parse --show-toplevel`)
- Create: `go/internal/storage/testdata/java-db/README.md`
- Create (generated): `go/internal/storage/testdata/java-db/reaper.db`, `golden.json`

**Interfaces:**
- Produces: `generate.sh` (no args: build jar if stale, compile, run `JavaDbFixture <outdir>`,
  which writes `<outdir>/reaper.db` and `<outdir>/golden.json`; `verify`: see Task 3). The
  `golden.json` shape of Decision 3.

- [ ] **Step 1:** Write `JavaDbFixture.java` per Decisions 2–3. Write into a fresh temp dir, close
  the facade (`stop()`), reopen a new facade on the same dir to build the golden, close it, copy
  `reaper.db` to the output dir, `System.exit(0)`.
- [ ] **Step 2:** Write `generate.sh`: rebuild the jar only when missing or older than
  `src/server/src/main` (`mvn -pl src/server package -DskipTests -Denforcer.skip=true`), pick the
  jar like daocompat's README, `javac -nowarn`, run.
- [ ] **Step 3:** Run `go/internal/storage/testdata/java-db/generate.sh`. Expected: both files
  written; `ls -l` shows `reaper.db` under 300 KB; `golden.json` has 7 runs, 7 units, 3 schedules,
  2 clusters, 1 subscription row.
- [ ] **Step 4:** Write `README.md` (what the fixture contains, regeneration, `verify`, "the
  fixture is the source of truth", UUIDs change per run).
- [ ] **Step 5:** Commit: `go/storage: generate a Java-written reaper.db fixture and its golden dump (RGO-12)`.

### Task 2: Go reads the fixture exactly as Java does

**Files:**
- Create: `go/internal/storage/java_db_test.go`
- Modify (only if a mismatch shows up): the DAO at fault and its `_test.go`

**Interfaces:**
- Consumes: `NewStorage(dir, Options{})`, the five DAO accessors, `GetClusters`,
  `GetRepairUnit`, `GetRepairRun`, `GetRepairSegmentsForRun`, `GetAllRepairSchedules`.
- Produces (test helpers, used by Task 3): `copyJavaDB(t) (dir string)`;
  `loadGolden(t) golden`; `rawRows(t, dir, query string) []rawRow` (opens the file read-only
  with `database/sql` and the `sqlite` driver, daocompat row format);
  `goldenOfCluster(core.Cluster)`, `goldenOfUnit`, `goldenOfRun`, `goldenOfSegment`,
  `goldenOfSchedule`.

- [ ] **Step 1: Write the failing tests.**
  - `TestJavaDB_clusters`: `GetClusters` → 2 clusters equal to golden (Go fields only).
  - `TestJavaDB_repairUnits`: each golden unit by ID → equal.
  - `TestJavaDB_repairRuns`: each golden run by ID → equal; its segments
    (`GetRepairSegmentsForRun`) equal as a set keyed by ID, including token ranges, replicas,
    host ID, coordinator, fail count, times.
  - `TestJavaDB_repairSchedules`: `GetAllRepairSchedules` → 3, each equal to golden by ID,
    including `RunHistory` order and `LastRun`.
  - `TestJavaDB_schemaUnchangedOnOpen`: `sqlite_master` rows before `NewStorage` equal those after.
  - `TestJavaDB_fixtureUntouched` (Review Focus 5).
- [ ] **Step 2:** `go test ./internal/storage -run TestJavaDB -v`. Expected: compile failure
  first, then real comparison results once helpers exist.
- [ ] **Step 3:** Implement the helpers. Any remaining mismatch: fix the storage code per Global
  Constraints, then rerun.
- [ ] **Step 4:** `go test ./internal/storage -run TestJavaDB -v` passes.
- [ ] **Step 5:** Commit: `go/storage: read the Java-written reaper.db and compare with Java's view (RGO-12)`.

### Task 3: Round trip and byte-identical rows

**Files:**
- Modify: `go/internal/storage/java_db_test.go`
- Create: `go/internal/storage/testdata/java-db/JavaDbReadBack.java`
- Modify: `go/internal/storage/testdata/java-db/generate.sh` (`verify` mode),
  `README.md`
- Modify: `go/docs/tickets/RGO-45-contract-harness.md` (add "## Note from RGO-12")

- [ ] **Step 1: Write the failing test** `TestJavaDB_roundTrip` per Decision 6: assert the
  re-read cluster states, run state, segment state, schedule `RunHistory` (old entries then the
  appended one), the new run and its 3 segments; then
  `rawRows(cluster JMX query)` and `rawRows(diag query)` equal `golden.cluster_jmx_rows` and
  `golden.diag_event_subscription_rows`.
- [ ] **Step 2:** Run it; fix until it passes (storage fixes per Global Constraints).
- [ ] **Step 3:** Write `JavaDbReadBack.java` and `generate.sh verify`; run
  `go/internal/storage/testdata/java-db/generate.sh verify`. Expected: counts printed
  (2 clusters, 8 runs, 3 schedules, 1 subscription) and exit 0. Paste the output in the commit
  message body.
- [ ] **Step 4:** Add the RGO-45 note and the `verify` section of the README.
- [ ] **Step 5:** `make lint test build` in `go/` passes (coverage gate included).
- [ ] **Step 6:** Commit: `go/storage: round-trip the Java fixture through Go and back to Java (RGO-12)`.
