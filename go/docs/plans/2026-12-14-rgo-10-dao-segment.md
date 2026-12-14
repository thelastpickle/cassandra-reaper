# RGO-10 RepairSegment DAO Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port `MemoryRepairSegmentDao` to `internal/storage/repair_segment_dao.go`, with the same
SQL. The work includes:
- the compare-and-set `updateRepairSegmentStateConditional`, where only one of several
  concurrent goroutines may win;
- `getNextFreeSegments`, which filters on replica locks;
- the multi-range `token_ranges` encoding, with its legacy fallback.

The DAO implements RGO-09's `runSegmentStore`, which replaces the test fake.

**Architecture:**
- **Shape.** As in RGO-08 and 09: a Go interface `RepairSegmentDAO` mirrors `IRepairSegmentDao`,
  and the concrete `*SQLRepairSegmentDAO` ports the Java methods one by one.
- **Locking.** Only `updateRepairSegmentStateConditional` takes `db.mu`, because only it
  synchronizes on the connection in Java. The run DAO calls the other methods while holding
  `db.mu`, so they must never take it.
- **Replica locks.** These belong to RGO-11. The DAO reads them through the narrow interface
  `lockedNodesSource`, defined here, which returns Java's lock keys (`replica + runId`).
- **Java fixture.** A fixture written through the Java DAO pins the row encoding in both
  directions.

**Tech Stack:** Go 1.26, `database/sql`, `math/big`, `modernc.org/sqlite` v1.59.0.
The fixture generator uses Java 17 with `src/server/target/cassandra-reaper-5.2.0-SNAPSHOT.jar`
(rebuild: `mvn -pl src/server package -DskipTests -Denforcer.skip=true`). It ends with
`System.exit(0)`, as `testdata/daocompat` does.

**Spec:** `go/docs/tickets/RGO-10-dao-segment.md` and `go/docs/tickets/README.md`.

Java sources:
- `src/server/src/main/java/io/cassandrareaper/storage/repairsegment/{IRepairSegmentDao,MemoryRepairSegmentDao}.java`
- `src/server/src/main/java/io/cassandrareaper/storage/memory/ReplicaLockManagerWithTtl.java`:
  `getReplicaLockKey` = `replica + runId` (line 51), and `getLockedNodesForRun` (line 202)

Java tests:
- `src/server/src/test/java/io/cassandrareaper/storage/repairsegment/MemoryRepairSegmentDaoTest.java`
- `src/server/src/test/java/io/cassandrareaper/storage/repairsegment/CassandraRepairSegmentDaoConditionalUpdateTest.java`
- `src/server/src/test/java/io/cassandrareaper/service/RepairRunnerSegmentSplittingTest.java`.
  Its DAO tests, at lines 354-700, are listed in Task 2.

Existing Go code (`internal/storage`, RGO-07 to 09):
- `DB.mu`, `forEachStore`, `sqlError`, `NotFoundError`;
- the encoders `uuidToBlob`, `blobToUUID`, `timeToMillis`, `millisToTime`, `toLong`,
  `jsonStringMap` and `parseJSONStringMap`;
- `runSegmentStore` and `fakeSegments` (`segment_fake_test.go`), and `NewRepairRunDAO`.

From `internal/core`: `RepairSegment`, `NewRepairSegmentBuilder`, `RepairSegmentBuilder.{WithRunID,WithID,WithState,…,Build}`,
`NewSegmentBuilder().WithTokenRanges/WithTokenRange/WithReplicas/Build`, `NewRingRange`
(check the exact name in `ring_range.go`), `WriteTokenRangesTxt`, `ParseRingRangeList`,
`ParseSegmentState` and `NewTimeUUID`.

## Global Constraints

- **Branch.** `rgo-10-dao-segment`, already created from `go-rewrite`, with this plan
  committed. Commit per task with messages in the style `go/storage: ... (RGO-10)`, each ending
  with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **SQL.** Copy Java's statements verbatim, including the three conditional-update variants.
- **Markers.** Add `// Java: MemoryRepairSegmentDao.<method>` above each port, and open the file
  with the parity table.
- **Row mapping, write.**
  - `start_token` and `end_token`: the base range tokens as decimal strings.
  - `token_ranges`: `core.WriteTokenRangesTxt(seg.TokenRange.TokenRanges)`.
  - `state`: the state's name.
  - `coordinator_host`: NULL when `""`.
  - Times: through `timeToMillis`.
  - `fail_count`: an int.
  - `replicas`: `jsonStringMap`, which gives `"{}"` when empty.
  - `host_id`: NULL when the UUID is zero.
- **Row mapping, read.** Follow Java's `mapRowToRepairSegment` order:
  1. Parse `token_ranges` (NULL means absent, which gives an empty list).
  2. If the list is non-empty, call `WithTokenRanges(list)`. Otherwise call
     `WithTokenRange(RingRange(start_token, end_token))`, which is the legacy path.
  3. `WithReplicas(replicas or empty)`.
  4. Build the `RepairSegment` with `NewRepairSegmentBuilder(seg, unitID)`, then
     `.WithRunID`, `.WithState`, `.WithCoordinatorHost`, `.WithStartTime`, `.WithEndTime`,
     `.WithFailCount`, `.WithHostID` and `.WithID`, in that order.
  5. For the times, use `toLong` on the raw value, then `millisToTime`.
  6. A token that isn't a valid decimal returns an error, where Java throws
     `NumberFormatException`.
- **Clock.** The struct has a `now func() time.Time` field, which defaults to `time.Now`. The
  conditional update reads it once per call, as Java's single `DateTime.now()` does.
- **Logging.** Use `slog.Default()`. These Debug messages must have Java's text:
  - `Segment %s state mismatch: expected %s, found %s`
  - `Successfully updated segment %s from %s to %s`

  Also port Java's failure-branch message from source, with its text and level.

## Decisions (builder's calls)

1. **Interfaces with neighbors.**

   ```go
   // lockedNodesSource returns the replica lock keys held for runID, in Java's format
   // replica + runID.String(). RGO-11's Storage implements it. It must not take db.mu.
   type lockedNodesSource interface {
       GetLockedNodesForRun(runID core.UUID) []string
   }
   var _ runSegmentStore = (*SQLRepairSegmentDAO)(nil)
   ```

   `GetNextFreeSegments` turns each key into a node with `key[:strings.Index(key, runID.String())]`,
   as Java's `substring(0, indexOf(runId))` does. A key that doesn't contain the run id causes
   an error, where Java throws `StringIndexOutOfBoundsException`. The order of the result is
   the order of the `getSegmentsWithState` rows, filtered.
2. **Java ignores `runId` in two places.** `getRepairSegment(runId, segmentId)` and
   `updateRepairSegmentStateConditional(runId, …)` don't use it in their SQL. Go keeps the
   parameter and ignores it the same way. A segment found under another run's id is still
   returned or updated, and a test pins this.
3. **The test fake goes away.** `segment_fake_test.go` is removed. The RGO-09 run DAO tests
   and the cluster tests switch to the real `SQLRepairSegmentDAO`. Any RUNNING-count setup
   then inserts a real RUNNING segment.
4. **The splitting DAO tests are ported here, not in RGO-29.** The eight DAO-only tests in
   `RepairRunnerSegmentSplittingTest` are ported to `repair_segment_split_test.go` as
   `TestRepairRunnerSegmentSplitting_<javaName>`. RGO-29 must skip them with
   `t.Skip("ported in RGO-10: internal/storage/repair_segment_split_test.go")`. Add that note
   to `go/docs/tickets/RGO-29-segment-splitting-tests.md` in this ticket's Task 2 commit.
5. **Cassandra-only tests.** Of `CassandraRepairSegmentDaoConditionalUpdateTest`, the
   state-semantics cases are ported against SQLite. `testLwtAppliedTrue_returnsTrue`,
   `testLwtAppliedFalse_returnsFalse` and `testNullLwtRow_returnsFalse` are skipped with
   `t.Skip("dropped: Cassandra storage (LWT result handling)")`.

## Review Focus

1. **Concurrent compare-and-set.** 16 goroutines each try NOT_STARTED→RUNNING on one segment.
   Exactly one must return true, and the row's `start_time` must be set once. Run it under
   `-race`. (Task 1: `TestRepairSegmentDAO_conditionalUpdateConcurrentOneWinner`.)
2. **Timestamps on conditional update.**
   - DONE keeps the existing start and end times, and sets each missing one to `now`.
   - RUNNING keeps the existing start time, or sets it to `now`.
   - Every other state leaves the times alone.
   - `fail_count`, `coordinator_host` and `replicas` are never touched.

   (Task 1, ported tests `testDone…`, `testRunning…`, `testDefault…`, plus raw column asserts.)
3. **Multi-range segments and legacy rows.** A segment with 3 token ranges round-trips all 3,
   and its base range keeps the first range's start and end tokens. A Java legacy row with
   `token_ranges = '[]'` or NULL reads back as a single range from `start_token`/`end_token`.
   (Task 1: `TestMemoryRepairSegmentDao_testMultiRangeSegmentRoundTrip_allRangesPreserved`,
   `…testLegacyEmptyTokenRanges_fallsBackToStartEndToken`, plus a NULL case.)
4. **Tokens at the Murmur3 extremes** (`-9223372036854775808` and `9223372036854775807`), and
   RandomPartitioner tokens above 2^63. They must survive as decimal text and in
   `token_ranges`, and `GetRepairSegmentByTokenRange` must match them exactly by `big.Int`
   value. (Task 1: `TestRepairSegmentDAO_extremeTokens`.)
5. **`GetNextFreeSegments` with lock keys.**
   - Keys whose replica is a prefix of another (`127.0.0.1` and `127.0.0.10`) must not filter
     the wrong segment.
   - Only NOT_STARTED segments are returned.
   - The order is the row order.

   (Task 1: ported `testGetNextFreeSegments_*`, plus `TestRepairSegmentDAO_nextFreePrefixReplicas`.)

## File Structure

```
go/internal/storage/
  repair_segment_dao.go         create: RepairSegmentDAO, SQLRepairSegmentDAO, NewRepairSegmentDAO, lockedNodesSource
  repair_segment_dao_test.go    create: ported MemoryRepairSegmentDaoTest + conditional-update tests + Review Focus tests
  repair_segment_split_test.go  create: ported DAO tests from RepairRunnerSegmentSplittingTest
  segment_fake_test.go          delete (decision 3)
  repair_run_dao_test.go, cluster_dao_test.go, order_fixture_test.go   modify: use the real segment DAO
  segment_fixture_test.go       create
  testdata/segmentcompat/{SegmentCompatFixture.java, README.md, fixture.json}   create
go/docs/tickets/RGO-29-segment-splitting-tests.md   modify: note from decision 4
```

---

### Task 1: Segment DAO

**Interfaces:**
- Produces:

  ```go
  type RepairSegmentDAO interface {
      UpdateRepairSegment(ctx context.Context, s core.RepairSegment) (bool, error)
      UpdateRepairSegmentUnsafe(ctx context.Context, s core.RepairSegment) (bool, error) // same as UpdateRepairSegment, as in Java Memory
      GetRepairSegment(ctx context.Context, runID, segmentID core.UUID) (core.RepairSegment, bool, error)
      GetRepairSegmentsForRun(ctx context.Context, runID core.UUID) ([]core.RepairSegment, error)
      GetNextFreeSegments(ctx context.Context, runID core.UUID) ([]core.RepairSegment, error)
      GetSegmentsWithState(ctx context.Context, runID core.UUID, state core.SegmentState) ([]core.RepairSegment, error)
      GetSegmentAmountForRepairRun(ctx context.Context, runID core.UUID) (int, error)
      GetSegmentAmountForRepairRunWithState(ctx context.Context, runID core.UUID, state core.SegmentState) (int, error)
      AddRepairSegments(ctx context.Context, segments []core.RepairSegmentBuilder, runID core.UUID) error
      GetRepairSegmentByTokenRange(ctx context.Context, runID, unitID core.UUID, start, end *big.Int) (core.RepairSegment, bool, error)
      UpdateRepairSegmentStateConditional(ctx context.Context, runID, segmentID core.UUID, newState, expected core.SegmentState) (bool, error)
  }
  func NewRepairSegmentDAO(db *DB, locks lockedNodesSource) *SQLRepairSegmentDAO
  func (d *SQLRepairSegmentDAO) DeleteRepairSegmentsForRun(ctx context.Context, runID core.UUID) (int, error)
  func (d *SQLRepairSegmentDAO) AddRepairSegmentWithID(ctx context.Context, s core.RepairSegment) error
  ```

  - `AddRepairSegments` inserts each builder in order, as
    `b.WithRunID(runID).WithID(core.NewTimeUUID()).Build()`, using
    `INSERT OR REPLACE` (append only, because the ids are always new).
  - `UpdateRepairSegment` first checks that the segment exists with `getRepairSegment`. A
    missing segment gives `false`. Then it runs Java's `UPDATE … SET state, coordinator_host,
    start_time, end_time, fail_count WHERE id = ?` and returns `affected > 0`.
  - `GetRepairSegmentByTokenRange` works on `GetRepairSegmentsForRun` rows: it takes the first
    row with the same unit and the same start and end tokens (`Cmp == 0`). Errors are wrapped
    with Java's text, `Database error while retrieving segment by token range`.
  - Conditional update, holding `db.mu` for the whole call:
    1. Read the row.
    2. A missing row gives `false`.
    3. A different state logs the Debug mismatch message and gives `false`.
    4. Otherwise run the SQL variant for `newState`, binding Java's values, and return
       `rows > 0`.
    5. Errors are wrapped as `Database error during conditional segment update`.

- [ ] **Step 1: Write the failing tests** (each via `forEachStore`)

  - Every `@Test` in `MemoryRepairSegmentDaoTest`, as `TestMemoryRepairSegmentDao_<javaName>`.
    The lock keys come from a `fakeLocks` returning `replica + runID.String()` strings.
  - The state-semantics tests of `CassandraRepairSegmentDaoConditionalUpdateTest`, as
    `TestCassandraRepairSegmentDaoConditionalUpdate_<javaName>`, with the three LWT skips from
    decision 5. Assert `start_time`/`end_time` as raw columns, with a fixed `now`.
  - `TestRepairSegmentDAO_conditionalUpdateConcurrentOneWinner`: Review Focus 1.
  - `TestRepairSegmentDAO_extremeTokens`: Review Focus 4.
  - `TestRepairSegmentDAO_nextFreePrefixReplicas`: Review Focus 5.
  - `TestRepairSegmentDAO_roundTrip`:
    - Every field survives, including `coordinator_host` `""`↔NULL, replicas, `host_id`,
      `fail_count` 3, and start and end times.
    - The raw `replicas` is `{"127.0.0.1":"dc1","127.0.0.2":"dc1"}` (keys sorted).
  - `TestRepairSegmentDAO_runIDIgnored`: decision 2.
  - `TestRepairSegmentDAO_updateMissingReturnsFalse`.
- [ ] **Step 2: Run them.** `cd go && go test ./internal/storage/ -run 'Segment' -v`. Expected:
  build failure.
- [ ] **Step 3: Implement `repair_segment_dao.go`.**
- [ ] **Step 4: Replace the fake (decision 3).** Delete `segment_fake_test.go` and switch
  every user to `NewRepairSegmentDAO(db, fakeLocks{})`. Keep the
  `TestClusterDAO_realRunAndScheduleStores` assertions.
- [ ] **Step 5: Run the tests.** `cd go && go test -race ./internal/storage/ -v`. Expected: PASS.
- [ ] **Step 6: Commit.** Message: `go/storage: add repair segment DAO; replace the test segment fake (RGO-10)`.

### Task 2: Splitting-test DAO cases

- [ ] **Step 1: Port the DAO tests.** Port the eight DAO tests from
  `RepairRunnerSegmentSplittingTest` into `repair_segment_split_test.go`:
  - `testDaoFindsByTokenRange`
  - `testDaoReturnsEmptyForNonExistentSegment`
  - `testDaoConditionalUpdateSucceedsWhenStateMatches`
  - `testDaoConditionalUpdateFailsWhenStateDoesNotMatch`
  - `testAddRepairSegments_IsAppendOnly`
  - `testBatchSegmentCreation`
  - `testConditionalUpdateToDone_Success`
  - `testConditionalUpdateToDone_FailsWhenStateChanged`

  Reproduce the Java `setUp` with real cluster, unit and run DAOs:
  - a cluster with seed `127.0.0.1`;
  - a unit on `test_keyspace` with nodes `127.0.0.{1,2,3}` and the table `table1`.

  Keep the inputs and assertions the same.
- [ ] **Step 2: Add the RGO-29 note.** Add decision 4's note to the RGO-29 ticket.
- [ ] **Step 3: Run the tests.** `cd go && go test -race ./internal/storage/ -v`. Expected: PASS.
- [ ] **Step 4: Commit.** Message: `go/storage: port the DAO cases of RepairRunnerSegmentSplittingTest (RGO-10)`.

### Task 3: Java segment fixture

- [ ] **Step 1: Write the generator.** `SegmentCompatFixture` (`package io.cassandrareaper.storage`)
  uses `new MemoryStorageFacade(tmpDir)` and creates a cluster, a unit and a run through the
  Java DAOs. It adds these segments with `addRepairSegments`:
  - (a) a single Murmur3 range, replicas `{127.0.0.2:dc1, 127.0.0.1:dc1}`, NOT_STARTED;
  - (b) three ranges, one of which reaches `9223372036854775807`;
  - (c) a RandomPartitioner range above 2^63;
  - (d) a segment that is then updated through `updateRepairSegment` with a coordinator host,
    start and end times, fail count 2 and state DONE;
  - (e) a segment with `hostID` set.

  It also inserts one raw legacy row with `token_ranges='[]'`. It then dumps every
  `repair_segment` row as typed columns (the `daocompat` format), and the result of
  `getRepairSegmentsForRun` as the expected fields: tokens as strings, ranges as string pairs,
  replicas, state, times in millis, `host_id`, `fail_count` and `coordinator_host`. Write the
  README.
- [ ] **Step 2: Write the tests.** In `segment_fixture_test.go`:
  - `TestSegmentFixture_javaRowsReadBack`: insert the raw rows and read each segment back.
    Every expected field must be equal.
  - `TestSegmentFixture_goWritesMatchJava`: Go writes the same inputs. The raw columns must
    equal Java's, except `id`, and `replicas` is compared as a JSON object, because Java's map
    order isn't defined. `token_ranges`, `start_token` and `end_token` must be equal as text.
- [ ] **Step 3: Run the tests.** `cd go && go test -race ./internal/storage/ -v`. Expected: PASS.
- [ ] **Step 4: Commit.** Message: `go/storage: add Java-written segment fixture (RGO-10)`.

### Task 4: Final check

- [ ] **Step 1: Map the ticket.** Map each Scope bullet, test, and acceptance criterion to a
  test, and add any missing ones.
- [ ] **Step 2: Run the gate.** `cd go && make lint test build` exits 0.
- [ ] **Step 3: Report.** Give the status, the head commit, the deviations (decisions 1, 2 and
  3, plus anything new) and the judgment calls. Add a note for RGO-11 with the exact
  `lockedNodesSource` contract, and with every place that constructs `NewRepairSegmentDAO`.
  Do not merge or push.
