# RGO-09 RepairRun and RepairSchedule DAOs Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port `MemoryRepairRunDao` and `MemoryRepairScheduleDao` to `internal/storage` with the
same SQL. The result orderings must be identical to Java's, ties included. The ports must
satisfy the `clusterRunStore` and `clusterScheduleStore` interfaces that RGO-08's
`DeleteCluster` uses.

**Architecture:**
- The DAOs follow the RGO-08 pattern: a Go interface mirroring the Java interface, a concrete
  `*SQL…DAO` that ports the Memory class method for method, and `db.mu` where Java has
  `synchronized (connection)`.
- The run DAO calls the segment DAO (RGO-10) through a narrow interface, `runSegmentStore`,
  defined here. Tests use a small SQL-backed fake.
- The `RepairRunStatus` and `RepairScheduleStatus` views belong to RGO-37. The status methods
  return raw rows that RGO-37 will render.
- A Java fixture pins the list orderings, including equal `creation_time` values.

**Tech Stack:** Go 1.26, `database/sql`, `modernc.org/sqlite` v1.59.0. The fixture uses Java 17
with `src/server/target/cassandra-reaper-5.2.0-SNAPSHOT.jar`. If needed, rebuild it with
`mvn -pl src/server package -DskipTests -Denforcer.skip=true`. Copy the `System.exit(0)` trick
from `testdata/daocompat/DaoCompatFixture.java`.

**Spec:** `go/docs/tickets/RGO-09-dao-run-schedule.md` and `go/docs/tickets/README.md`.

Java sources:
- `src/server/src/main/java/io/cassandrareaper/storage/repairrun/{IRepairRunDao,MemoryRepairRunDao}.java`
- `src/server/src/main/java/io/cassandrareaper/storage/repairschedule/{IRepairScheduleDao,MemoryRepairScheduleDao}.java`
- `MemoryRepairSegmentDao.java`: `addRepairSegments` (line 109), `deleteRepairSegmentsForRun`
  (line 99), and `getSegmentAmountForRepairRun[WithState]` (lines 242 and 258).
- Tests:
  - `src/server/src/test/java/io/cassandrareaper/storage/repairrun/MemoryRepairRunDaoTest.java` (7 tests)
  - `src/server/src/test/java/io/cassandrareaper/storage/repairschedule/MemoryRepairScheduleDaoTest.java` (7 tests)
- Callers that see orderings: `ClusterResource.java:208-210` and `RepairRunResource.java:811,869`.

Existing Go code to reuse:
- `internal/storage` (RGO-07 and RGO-08):
  - `DB` (with `mu`);
  - `uuidToBlob`, `blobToUUID`, `timeToMillis`, `millisToTime`, `boolToInt`, `intToBool`;
  - `jsonStrings`, `parseJSONStrings`, `jsonUUIDs`, `parseJSONUUIDs`, `toLong`;
  - `sqlError`, `NotFoundError`, `forEachStore`;
  - `SQLRepairUnitDAO`, `NewClusterDAO`, and the `clusterScheduleStore`/`clusterRunStore`
    interfaces in `cluster_dao.go`.
- `internal/core`:
  - `RepairRun`, `NewRepairRunBuilder`, `RepairRun.With()`, `RepairSchedule`,
    `NewRepairScheduleBuilder`, `RepairSchedule.With()`;
  - `ParseRunState`, `ParseScheduleState`, `ParseRepairParallelism`;
  - `NewTimeUUID`, `RepairSegmentBuilder`, `SegmentState`.
- Enums are stored with `String()`. That includes `RepairParallelism`; it is not `Name()`.

## Global Constraints

- **Branch:** `rgo-09-dao-run-schedule`, already created from `go-rewrite`, with this plan
  committed. Commit per task with messages in the style `go/storage: ... (RGO-09)`, each ending
  with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **SQL:** copy the Java statement text verbatim, including the column lists, `ORDER BY`
  clauses, `LIMIT ?`, and the `IN`/`NOT IN` literals of `getRepairRunsForClusterPrioritiseRunning`.
- **Markers:** add `// Java: MemoryRepairRunDao.<method>` and `// Java: MemoryRepairScheduleDao.<method>`.
  Each file opens with a parity table.
- **Locking (as in RGO-08):**
  - Methods Java synchronizes hold `db.mu` for their whole body.
  - Unexported helpers never lock.
  - A locked method never calls an exported method that locks.
- **Cluster names:**
  - The run queries lower-case the cluster name with `strings.ToLower`, which matches Java's
    `toLowerCase(Locale.ROOT)`.
  - The schedule queries pass the name unchanged, as Java does.
- **Nulls when reading:**
  - NULL REAL/INTEGER become 0, as JDBC `getDouble`/`getInt` do.
  - NULL or non-positive millis become a zero `time.Time` (`millisToTime`).
  - NULL TEXT becomes `""`.
  - Strings are written as they are; `""` stays `""`.
  - `percent_unrepaired_threshold`: write NULL when the value is `-1`. Read NULL by leaving the
    builder default (-1). A non-NULL value is read with `toLong`, then `int`.

## Decisions (builder's calls)

1. **The segment DAO is behind an interface.** `runSegmentStore` is defined in
   `repair_run_dao.go`, and RGO-10's segment DAO must implement it. The four Java methods are
   not `synchronized`, so the implementations **must not take `db.mu`**. The locked run methods
   call them while holding the lock. Put that sentence in the interface comment.

   ```go
   type runSegmentStore interface {
       AddRepairSegments(ctx context.Context, segments []core.RepairSegmentBuilder, runID core.UUID) error
       GetSegmentAmountForRepairRun(ctx context.Context, runID core.UUID) (int, error)
       GetSegmentAmountForRepairRunWithState(ctx context.Context, runID core.UUID, state core.SegmentState) (int, error)
       DeleteRepairSegmentsForRun(ctx context.Context, runID core.UUID) (int, error)
   }
   ```

2. **`getRepairRunIdsForCluster` order.**
   - Java puts the ids in a `TreeSet` with the comparator
     `(int) (u0.timestamp() - u1.timestamp())`. That cast truncates a `long` to 32 bits, so the
     order is not consistent, and ids whose timestamps differ by a multiple of 2^32 × 100 ns
     collapse into one.
   - Its only caller is `deleteCluster`, which doesn't depend on order.
   - Go returns the ids in the SQL order (`creation_time DESC`, `LIMIT`), without collapsing.
   - This deviation is listed in the parity table, and it isn't visible to users.
3. **`updateRepairRun(run, Optional<Boolean>)`.** The Memory implementation ignores the flag. Go
   has a single `UpdateRepairRun(ctx, run) (bool, error)`, and the parity table maps both Java
   overloads to it.
4. **The status methods return raw rows.**

   ```go
   type RepairRunStatusRow struct {
       Run              core.RepairRun
       Unit             core.RepairUnit
       SegmentsRepaired int // DONE segments
       TotalSegments    int
   }
   type RepairScheduleStatusRow struct {
       Schedule core.RepairSchedule
       Unit     core.RepairUnit
   }
   ```

   `GetClusterRunStatuses` holds `db.mu`, as Java's does. It therefore needs a non-locking unit
   read. Add `func (d *SQLRepairUnitDAO) getRepairUnit(ctx, id) (core.RepairUnit, error)` to
   `repair_unit_dao.go`, and make the exported `GetRepairUnit` lock and call it. A missing unit
   gives `NotFoundError`, where Java would throw an NPE on `unit.getKeyspaceName()`.
   `GetClusterScheduleStatuses` doesn't lock, just like Java.
5. **The clock.** `deleteRepairRun` uses `DateTime.now()`. The run DAO has a
   `now func() time.Time` field, set to `time.Now` by the constructor. Tests overwrite it.
6. **Deleting a PAUSED run.** Java rebuilds the deleted run with state DELETED while it still has
   `pauseTime`. The builder then throws `pausedTime only valid when runState is PAUSED` after
   the rows are already deleted. Go keeps this order: it deletes, then returns the `Build`
   error. Review Focus 3 pins it.

## Review Focus

1. **Runs with identical `creation_time`.** The order from `GetRepairRunsForCluster`,
   `GetRepairRunsForClusterPrioritiseRunning` and `GetClusterRunStatuses` must equal Java's for
   the same rows inserted in the same order. The UI and `reaper-client-go` list them this way.
   (Task 3: `TestDaoFixture_runOrderingMatchesJava`.)
2. **Prioritised listing with `limit`.** The listing goes RUNNING, then PAUSED, then
   NOT_STARTED, then everything else, each group ordered by creation DESC, and the limit is
   applied after the groups are concatenated. A limit that cuts inside a group must keep the
   earlier groups whole. (Task 1:
   `TestMemoryRepairRunDao_testGetRepairRunsForClusterPrioritiseRunning` plus a
   `TestRepairRunDAO_prioritiseRunningLimitCutsGroup` case.)
3. **Deleting a run that has RUNNING segments, and deleting a PAUSED run.**
   - With RUNNING segments: nothing is deleted, and the run is returned unchanged.
   - PAUSED: the rows are deleted, then the builder error is returned (decision 6).
   - Any other state: the segments go, then the run. The returned run is DELETED, its start time
     is kept (or set to now if it had none), and its end time is now.

   (Task 1: `TestRepairRunDAO_deleteRules`.)
4. **Updating something that doesn't exist.** `UpdateRepairRun` and `UpdateRepairSchedule` on a
   missing id return `false` and nil, and write nothing. (Tasks 1 and 2.)
5. **Schedule round-trip of the optional fields:**
   - `percent_unrepaired_threshold` -1 ↔ NULL;
   - an empty `run_history` writes `"[]"` and reads back as empty;
   - a malformed `run_history` reads as empty;
   - a zero `LastRun` ↔ NULL;
   - `pause_time` NULL ↔ zero;
   - the `segment_count` column is never written (stays NULL).

   (Task 2: `TestRepairScheduleDAO_optionalFields`.)

## File Structure

```
go/internal/storage/
  repair_unit_dao.go          modify: extract unlocked getRepairUnit
  repair_run_dao.go           create: RepairRunDAO, SQLRepairRunDAO, NewRepairRunDAO, runSegmentStore, RepairRunStatusRow
  repair_run_dao_test.go      create
  repair_schedule_dao.go      create: RepairScheduleDAO, SQLRepairScheduleDAO, NewRepairScheduleDAO, RepairScheduleStatusRow
  repair_schedule_dao_test.go create
  segment_fake_test.go        create: fakeSegments — runSegmentStore backed by raw SQL on repair_segment
  cluster_dao_test.go         modify: add TestClusterDAO_realRunAndScheduleStores
  order_fixture_test.go       create
  testdata/ordercompat/{OrderCompatFixture.java, README.md, fixture.json}  create
```

---

### Task 1: RepairRun DAO

**Interfaces:**
- Produces:

  ```go
  type RepairRunDAO interface {
      AddRepairRun(ctx context.Context, b core.RepairRunBuilder, segments []core.RepairSegmentBuilder) (core.RepairRun, error)
      UpdateRepairRun(ctx context.Context, run core.RepairRun) (bool, error)
      GetRepairRun(ctx context.Context, id core.UUID) (core.RepairRun, bool, error)
      GetRepairRunsForCluster(ctx context.Context, clusterName string, limit int) ([]core.RepairRun, error)              // limit <= 0 → 1000
      GetRepairRunsForClusterPrioritiseRunning(ctx context.Context, clusterName string, limit int) ([]core.RepairRun, error) // limit <= 0 → 1000
      GetRepairRunsForUnit(ctx context.Context, unitID core.UUID) ([]core.RepairRun, error)
      GetRepairRunsWithState(ctx context.Context, state core.RunState) ([]core.RepairRun, error)
      GetRepairRunIDsForCluster(ctx context.Context, clusterName string, limit int) ([]core.UUID, error)
      DeleteRepairRun(ctx context.Context, id core.UUID) (core.RepairRun, bool, error)
      GetClusterRunStatuses(ctx context.Context, clusterName string, limit int) ([]RepairRunStatusRow, error)
  }
  func NewRepairRunDAO(db *DB, units *SQLRepairUnitDAO, segments runSegmentStore) *SQLRepairRunDAO
  ```

- `AddRepairRun`:
  - `b.Build(core.NewTimeUUID())`, then insert with Java's column order and encodings: tables
    via `jsonStrings`, `adaptive_schedule` via 0/1, and `intensity` as a float64.
  - Then `segments.AddRepairSegments(ctx, segments, id)`, all under `db.mu`.
  - There is no transaction, as in Java.
- `GetClusterRunStatuses` counts `SegmentsRepaired` with `SegmentStateDone`.

- [ ] **Step 1: Write the failing tests** (each via `forEachStore`, using `fakeSegments`)

  - **Ported:** every `@Test` in `MemoryRepairRunDaoTest`, as `TestMemoryRepairRunDao_<javaName>`.
    - `testConcurrentRepairRunAccess` uses 10 goroutines and must pass under `-race`.
  - **`TestRepairRunDAO_roundTrip`:**
    - Every field survives. That includes intensity 0.75, a PAUSED run with start and pause
      times, a DONE run with an end time, empty tables, and `adaptive_schedule` true.
    - The raw `repair_parallelism` is `DATACENTER_AWARE` and the raw `state` is `PAUSED`.
  - **`TestRepairRunDAO_prioritiseRunningLimitCutsGroup`:**
    - Rows: 2 RUNNING, 2 PAUSED, 1 DONE, with distinct creation times.
    - limit 3 gives both RUNNING runs (newest first), then the newest PAUSED one.
  - **`TestRepairRunDAO_deleteRules`:** Review Focus 3. The fake reports a RUNNING count for
    one run. Use a fixed `now`.
  - **`TestRepairRunDAO_updateMissing`:** returns `false` and nil, and no row exists.
  - **`TestRepairRunDAO_clusterRunStatuses`:**
    - The rows carry the unit.
    - `SegmentsRepaired` and `TotalSegments` come from the fake.
    - Run order is the `GetRepairRunsForCluster` order.
  - **`TestRepairRunDAO_caseInsensitiveCluster`:** a run stored under `"test"` is found with
    `"TEST"`.

- [ ] **Step 2: Run them.** Run: `cd go && go test ./internal/storage/ -run 'RepairRun' -v`.
  Expected: build failure.
- [ ] **Step 3: Implement** `repair_run_dao.go`, the unlocked unit read, and `segment_fake_test.go`.
- [ ] **Step 4: Run the tests.** Run: `cd go && go test -race ./internal/storage/ -v`.
  Expected: PASS.
- [ ] **Step 5: Commit.** Message: `go/storage: add repair run DAO (RGO-09)`.

### Task 2: RepairSchedule DAO

**Interfaces:**
- Produces:

  ```go
  type RepairScheduleDAO interface {
      AddRepairSchedule(ctx context.Context, b core.RepairScheduleBuilder) (core.RepairSchedule, error)
      GetRepairSchedule(ctx context.Context, id core.UUID) (core.RepairSchedule, bool, error)
      GetRepairSchedulesForCluster(ctx context.Context, clusterName string) ([]core.RepairSchedule, error)
      GetRepairSchedulesForClusterIncremental(ctx context.Context, clusterName string, incremental bool) ([]core.RepairSchedule, error) // Java overload (String, boolean)
      GetRepairSchedulesForKeyspace(ctx context.Context, keyspaceName string) ([]core.RepairSchedule, error)
      GetRepairSchedulesForClusterAndKeyspace(ctx context.Context, clusterName, keyspaceName string) ([]core.RepairSchedule, error)
      GetAllRepairSchedules(ctx context.Context) ([]core.RepairSchedule, error)
      UpdateRepairSchedule(ctx context.Context, s core.RepairSchedule) (bool, error)
      GetClusterScheduleStatuses(ctx context.Context, clusterName string) ([]RepairScheduleStatusRow, error)
      DeleteRepairSchedule(ctx context.Context, id core.UUID) (core.RepairSchedule, bool, error) // row removed; returns the schedule with State DELETED
  }
  func NewRepairScheduleDAO(db *DB, units *SQLRepairUnitDAO) *SQLRepairScheduleDAO
  ```

  Java's `deleteRepairSchedule` removes the row and returns a copy with state DELETED. It does
  not mark the row. Copy that exactly.

- [ ] **Step 1: Write the failing tests** (`forEachStore`)

  - **Ported:** every `@Test` in `MemoryRepairScheduleDaoTest`, as
    `TestMemoryRepairScheduleDao_<javaName>`.
  - **`TestRepairScheduleDAO_optionalFields`:** Review Focus 5, with raw column asserts.
  - **`TestRepairScheduleDAO_queries`:**
    - Two clusters × two keyspaces × incremental/full units.
    - Each `GetRepairSchedulesFor*` returns exactly the matching ids, in join order.
    - The cluster name is not lower-cased: `"TEST"` finds nothing for cluster `"test"`.
  - **`TestRepairScheduleDAO_updateMissing`:** `false` and nil.
  - **`TestRepairScheduleDAO_deleteReturnsDeleted`:**
    - The row is gone, and the returned schedule's state is DELETED with its other fields kept.
    - Deleting a missing id returns `false` and nil.
- [ ] **Step 2: Run them.** Expected: build failure.
- [ ] **Step 3: Implement** `repair_schedule_dao.go`.
- [ ] **Step 4: Run the tests.** Run: `cd go && go test -race ./internal/storage/ -v`.
  Expected: PASS.
- [ ] **Step 5: Wire the real stores into the cluster DAO**

  Add `TestClusterDAO_realRunAndScheduleStores` to `cluster_dao_test.go`:
  - Build `NewClusterDAO(db, units, scheduleDAO, runDAO)` with `fakeSegments`, which proves
    that the interfaces are satisfied.
  - Seed a cluster with a unit, a schedule and a run.
  - `DeleteCluster` leaves `repair_schedule`, `repair_run`, `repair_unit` and `cluster` empty
    for that cluster.
  - Also add compile-time assertions: `var _ clusterRunStore = (*SQLRepairRunDAO)(nil)` and
    `var _ clusterScheduleStore = (*SQLRepairScheduleDAO)(nil)`.
- [ ] **Step 6: Commit.** Message: `go/storage: add repair schedule DAO; wire run and schedule stores into cluster deletion (RGO-09)`.

### Task 3: Ordering fixture from Java

- [ ] **Step 1: Write the generator, then generate**

  `OrderCompatFixture` (`package io.cassandrareaper.storage`) uses
  `new MemoryStorageFacade(tmpDir)` and adds:
  - **One cluster and two units,** through Java DAOs.
  - **Eight runs on that cluster,** through `addRepairRun` with no segments.
    - Their builders set `creationTime` so that three runs share T1, three share T2, and two
      have distinct times.
    - States are mixed: RUNNING, PAUSED, NOT_STARTED and DONE. Each has valid start, pause and
      end times.
  - **Four schedules** across both units.

  It then records:
  - **`rows`:** every `repair_run`, `repair_schedule` and `repair_unit` row, in rowid order,
    with each column as typed `{type, value}`, as in `daocompat`.
  - **`orders`:** the id sequences of
    - `getRepairRunsForCluster(name, Optional.empty())` and `getRepairRunsForCluster(name, Optional.of(4))`;
    - `getRepairRunsForClusterPrioritiseRunning(name, Optional.empty())` and `getRepairRunsForClusterPrioritiseRunning(name, Optional.of(4))`;
    - `getClusterRunStatuses(name, 5)`;
    - `getRepairRunsWithState(RUNNING)` and `getRepairRunsForUnit(unit1)`;
    - `getAllRepairSchedules()` and `getRepairSchedulesForCluster(name)`.

  The README follows the `daocompat` model.
- [ ] **Step 2: Write the tests.** `TestDaoFixture_runOrderingMatchesJava`:
  - Insert the rows raw, in rowid order and with exact types, into each `forEachStore` DB.
  - Every Go list method's id sequence equals Java's.
  - Also read every run and schedule back, and check them field for field against the row
    values.
- [ ] **Step 3: Run the tests.** Run: `cd go && go test -race ./internal/storage/ -v`.
  Expected: PASS.
- [ ] **Step 4: Commit.** Message: `go/storage: add Java ordering fixture for run and schedule listings (RGO-09)`.

### Task 4: Final check

- [ ] **Step 1: Map the ticket.** Map every ticket Scope bullet, test, and acceptance criterion
  to a test. Add any that is missing.
- [ ] **Step 2: Run the gate.** `cd go && make lint test build` exits 0.
- [ ] **Step 3: Report.** Give the status, head commit, deviations (decisions 2, 3 and 4, plus
  anything new) and judgment calls. Add a note for RGO-10 with the exact `runSegmentStore`
  contract. Do not merge or push.
