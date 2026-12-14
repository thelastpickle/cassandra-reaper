# RGO-08 Cluster and RepairUnit DAOs Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port `MemoryClusterDao` and `MemoryRepairUnitDao` to `internal/storage`, using plain
SQL on the RGO-07 `DB`. Rows written by Java must read back field for field. Rows written by Go
must still read correctly in Java after a rollback.

**Architecture:**
- **Interfaces.** Go interfaces `ClusterDAO` and `RepairUnitDAO` mirror `IClusterDao` and
  `IRepairUnitDao` for the engine and the RGO-20 harness. Concrete `*SQLClusterDAO` and
  `*SQLRepairUnitDAO` port the Memory classes method for method.
- **Locking.** Java's `synchronized (connection)` becomes a `sync.Mutex` on `DB`. The single
  connection already serializes statements, but the mutex keeps Java's multi-statement atomicity
  where Java had it.
- **`deleteCluster`.** It depends on schedule and run DAOs that arrive in RGO-09 and 10, so it
  calls them through two narrow interfaces defined here. RGO-09 implements them. Tests use
  recording fakes.
- **Java fixture.** A generator, as in RGO-07, writes clusters and units through the real Java
  DAOs and dumps the raw rows. Go reads those rows, and Go's own writes are compared against
  them.

**Tech Stack:** Go 1.26, `database/sql`, `modernc.org/sqlite` v1.59.0 (already in `go.mod`).
The fixture generator uses Java 17 against the newest `src/server/target/cassandra-reaper-*-SNAPSHOT.jar`.
That jar is currently 5.2.0-SNAPSHOT. Rebuild it with
`mvn -pl src/server package -DskipTests -Denforcer.skip=true` if `src/server/src/main` is newer.

**Spec:** `go/docs/tickets/RGO-08-dao-cluster-unit.md`, plus the conventions in
`go/docs/tickets/README.md`. Java sources:
- `src/server/src/main/java/io/cassandrareaper/storage/cluster/{IClusterDao,MemoryClusterDao}.java`
- `src/server/src/main/java/io/cassandrareaper/storage/repairunit/{IRepairUnitDao,MemoryRepairUnitDao}.java`
- `src/server/src/main/java/io/cassandrareaper/core/{Cluster,ClusterProperties,JmxCredentials}.java`
- Callees of `deleteCluster`:
  - `MemoryRepairScheduleDao.getRepairSchedulesForCluster(String)` (line 126) and `deleteRepairSchedule` (line 305);
  - `MemoryRepairRunDao.getRepairRunIdsForCluster` (line 375), `deleteRepairRun` (line 340) and `getRepairRunsForUnit`;
  - `MemoryEventsDao.getEventSubscriptions(String)` and `deleteEventSubscription`.
- Test: `src/server/src/test/java/io/cassandrareaper/storage/cluster/MemoryClusterDaoTest.java`

RGO-07 code to use (in `internal/storage`):
- `DB`, `Open`, and the encoders in `encode.go`: `uuidToBlob`, `blobToUUID`, `dateToMillis`,
  `millisToDate`, `boolToInt`, `intToBool`, `jsonStrings`, `parseJSONStrings`.
- Enums are stored with `String()` and read with `Parse*`. The RGO-07 report found that the
  RGO-07 plan text said `Name()` for `RepairParallelism`, which was wrong. That doesn't matter
  for this ticket.

## Global Constraints

- **Branch:** `rgo-08-dao-cluster-unit`, already created from `go-rewrite`, with this plan
  committed. Commit per task with messages in the style `go/storage: ... (RGO-08)`, each ending
  with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Package:** `go/internal/storage`. No new dependency.
- **Translation markers:** put `// Java: MemoryClusterDao.<method>` (or `MemoryRepairUnitDao.<method>`)
  above each ported method. `cluster_dao.go` and `repair_unit_dao.go` open with the
  `// Java member | Go member | Notes` parity table.
- **SQL:** copy Java's statement text, with the same columns and the same `WHERE` clauses.
  Deviations are listed under "Decisions" below.
- **Context:** every DAO method takes a `ctx context.Context` first.
- **Locking rule:**
  - An exported DAO method whose Java body is `synchronized (connection)` holds `db.mu` for its
    whole body.
  - Unexported helpers never lock, because `sync.Mutex` isn't reentrant. A locked method calls
    helpers, never other exported methods.
  - Methods Java does not synchronize (`addRepairUnit`, `updateCluster`, `deleteCluster`) don't
    lock themselves.
- **Not found:**
  - `var ErrNotFound = errors.New("not found")`, plus `type NotFoundError struct{ Msg string }`.
    `Error()` returns `Msg`, and `Is(target)` reports `target == ErrNotFound`.
  - Messages:
    - repair unit: `No repair unit found with id: <uuid>` (Java's text);
    - cluster: `No cluster found with name: <symbolic name>` (Java returns `null`, so there is
      no Java text to copy).
- **Logging:** `slog.Default()`. Java logs only on SQL errors, and Go returns those as errors.
  So no logging is needed beyond the error wrap
  `fmt.Errorf("Failed to <java verb phrase>: %w", err)`, for example `Failed to add cluster`.

## Decisions (builder's calls)

1. **JMX columns are preserved, not modeled.** Go core has no JMX (RGO-04).
   - **New clusters.** `AddCluster` writes:
     - `properties` = the exact Jackson text Java writes for a cluster with no JMX credentials
       and the default port. Take it from the fixture (`defaultClusterPropertiesJSON`, a
       constant pinned by a fixture test);
     - `namespace` = NULL;
     - `jmx_username` = `jmx_password` = NULL.
   - **Existing names.** `AddCluster` keeps the stored `properties`, `jmx_username` and
     `jmx_password`, and writes everything else. It does this in one locked block: read the
     three columns, then run the same `INSERT OR REPLACE` statement as Java with the preserved
     values. Keeping `INSERT OR REPLACE` instead of an upsert keeps Java's rowid behavior: a
     replaced row moves to the end of `SELECT * FROM cluster`.
2. **`addClusterAssertions` is not called by `AddCluster`.** Java calls it through `assert`,
   which is disabled in production: no `-ea` in any start script or image. Go ports it as the
   exported method `AddClusterAssertions(ctx, c) error` with tests, and leaves it uncalled,
   matching Java production.
3. **`getCluster` on a missing name** returns `NotFoundError`, as the ticket says. Java returns
   `null`. `AddClusterAssertions` treats `ErrNotFound` as "no previous cluster".
4. **`getRepairUnit(builder)` matches by set equality.**
   - SQL: `SELECT * FROM repair_unit WHERE cluster_name = ? AND keyspace_name = ? ORDER BY rowid`.
   - The first row whose parsed `column_families`, `nodes` and `datacenters` equal the
     builder's as sets (`sortedUnique`) wins.
   - Java compares JSON text. That is order-sensitive, and Go writes sorted arrays (RGO-07
     decision 5), so Go would miss rows Java wrote.
   - `blacklisted_tables`, the incremental flags, thread count and timeout are not compared,
     as in Java.
5. **`deleteCluster` dependencies.** It calls the RGO-09/10 DAOs through these interfaces,
   defined in `cluster_dao.go`. RGO-09 must implement them with exactly these signatures.

   ```go
   type clusterScheduleStore interface {
       GetRepairSchedulesForCluster(ctx context.Context, clusterName string) ([]core.RepairSchedule, error)
       DeleteRepairSchedule(ctx context.Context, id core.UUID) (core.RepairSchedule, bool, error)
   }
   type clusterRunStore interface {
       GetRepairRunIDsForCluster(ctx context.Context, clusterName string, limit int) ([]core.UUID, error) // limit <= 0 means Java's Optional.empty() → 1000
       DeleteRepairRun(ctx context.Context, id core.UUID) (core.RepairRun, bool, error)
   }
   ```

   Event subscriptions, a dropped feature, have no Go DAO. The cluster DAO deletes Java-written
   rows with `SELECT id FROM diag_event_subscription WHERE cluster = ?`, then
   `DELETE FROM diag_event_subscription WHERE id = ?` per id, which equals Java's loop.
   `deleteCluster` keeps Java's order:
   1. schedules;
   2. runs;
   3. subscriptions;
   4. units (`getRepairUnitsForCluster`, then `deleteRepairUnit` each);
   5. the cluster row.

   Java's `assert getRepairRunsForUnit(...).isEmpty()` is dropped, because assertions are off
   in production. If a run is left behind, Java's `DELETE FROM repair_unit` fails on the
   foreign key. Go returns that error unchanged. The cluster is fetched first, before any
   delete. If it is missing, Go still performs every delete and then returns `NotFoundError`,
   since Java returned `null` after deleting.
6. **Reading NULLs the way JDBC `getInt`/`getLong` do:** NULL becomes 0. So a NULL `last_contact`
   reads as `LocalDate.MIN` (zero `time.Time`), and a NULL `repair_thread_count` or `timeout`
   reads as 0.

## Review Focus

1. **A cluster first added by Java with JMX credentials, then updated by Go** (for example, a
   state change). `properties`, `jmx_username` and `jmx_password` must be unchanged, or a
   rollback loses the credentials. (Task 1:
   `TestClusterDAO_updatePreservesJavaJmxColumns`.)
2. **Repair unit lookup when Java stored the sets in non-sorted order** (`["b","a"]`). Go must
   still find the unit and not create a duplicate. (Task 2:
   `TestRepairUnitDAO_findMatchesUnsortedJavaJSON`.)
3. **`UpdateRepairUnit` on a unit that a `repair_run` and a `repair_schedule` reference.**
   `INSERT OR REPLACE` deletes and re-inserts the parent row under `foreign_keys=ON`. It must
   succeed and leave the children in place. Pin whatever SQLite does, because Java runs the same
   statement. (Task 2: `TestRepairUnitDAO_updateWithReferencingRows`.)
4. **Case and punctuation in cluster names** (`"My Cluster!"`). Get and delete use
   `core.ToSymbolicName`, as Java does. Add uses `c.Name`, which core already stored symbolic.
   (Task 1: `TestMemoryClusterDao_testCaseInsensitiveClusterNameRetrieval`.)
5. **Deleting a cluster that has runs, schedules, units and subscriptions,** and deleting one
   that is missing. The call order and the final state must be as in decision 5. (Task 1:
   `TestClusterDAO_deleteClusterOrder`, `TestClusterDAO_deleteMissingCluster`.)

## File Structure

```
go/internal/storage/
  db.go                    modify: add mu sync.Mutex to DB (unexported field)
  errors.go                create: ErrNotFound, NotFoundError
  cluster_dao.go           create: ClusterDAO, SQLClusterDAO, NewClusterDAO, clusterScheduleStore, clusterRunStore
  cluster_dao_test.go      create: ported MemoryClusterDaoTest + decision tests
  repair_unit_dao.go       create: RepairUnitDAO, SQLRepairUnitDAO, NewRepairUnitDAO
  repair_unit_dao_test.go  create: unit DAO tests
  dao_fixture_test.go      create: Java row compatibility tests
  storetest_test.go        create: forEachStore(t, func(t, *DB)) runs a test on Open("") and Open(t.TempDir())
  testdata/daocompat/{DaoCompatFixture.java, README.md, fixture.json}   create
```

---

### Task 1: Cluster DAO

**Files:** create `errors.go`, `cluster_dao.go`, `cluster_dao_test.go` and `storetest_test.go`;
modify `db.go`.

**Interfaces:**
- Consumes: `DB` and the encoders (RGO-07); `core.Cluster`, `core.NewClusterBuilder`,
  `core.ToSymbolicName` and `core.ParseClusterState` (RGO-04); `RepairUnitDAO` methods from
  Task 2 (only `getRepairUnitsForCluster` and `deleteRepairUnit`, through
  `*SQLRepairUnitDAO`). Implement Task 2's two unexported helpers first if needed, or order the
  work as Task 2 then Task 1. Either way, commit per task.
- Produces:

  ```go
  type ClusterDAO interface {
      GetClusters(ctx context.Context) ([]core.Cluster, error)
      AddCluster(ctx context.Context, c core.Cluster) (bool, error)
      UpdateCluster(ctx context.Context, c core.Cluster) (bool, error)
      GetCluster(ctx context.Context, name string) (core.Cluster, error)    // NotFoundError when absent
      DeleteCluster(ctx context.Context, name string) (core.Cluster, error) // NotFoundError when absent (after deleting dependents)
  }
  func NewClusterDAO(db *DB, units *SQLRepairUnitDAO, schedules clusterScheduleStore, runs clusterRunStore) *SQLClusterDAO
  func (d *SQLClusterDAO) AddClusterAssertions(ctx context.Context, c core.Cluster) error
  const defaultClusterPropertiesJSON = "<from fixture>"
  ```

  The column mapping for writes:

  | Column | Value |
  |---|---|
  | `name` | `c.Name` |
  | `partitioner` | `c.Partitioner`, or NULL if empty |
  | `seed_hosts` | `jsonStrings` |
  | `properties` | decision 1 |
  | `state` | `c.State.String()` |
  | `last_contact` | `dateToMillis(c.LastContact)` |
  | `namespace` | NULL |
  | `jmx_*` | decision 1 |

  Reads reverse this, building through `core.NewClusterBuilder()`, so the builder's errors
  (empty seed hosts, for example) surface as Java's exceptions would.

- [ ] **Step 1: Write the failing tests** (each runs via `forEachStore`)

  - **Ported `MemoryClusterDaoTest`, every `@Test` as `TestMemoryClusterDao_<javaName>`:**
    - Where a test sets JMX credentials through the model, seed them instead with a raw
      `UPDATE cluster SET jmx_username=?, jmx_password=?`. Then assert that the DAO operation
      under test leaves the raw columns unchanged.
    - Tests that only check that credentials are *returned* by `getCluster` keep their
      non-JMX assertions, and assert the raw columns.
    - `t.Skip("dropped: JMX credentials are not modeled (RGO-04); columns are preserved, see TestClusterDAO_updatePreservesJavaJmxColumns")`
      is allowed only for a test with no non-JMX assertion left.
  - **`TestClusterDAO_roundTrip`:**
    - Add a cluster (partitioner set, 2 seeds, state ACTIVE, last contact 2026-12-14). Get
      returns an equal cluster.
    - The raw row has `properties == defaultClusterPropertiesJSON`, `namespace IS NULL`, and
      NULL `jmx_*`.
    - A cluster with an empty partitioner stores NULL and reads back as `""`.
    - A cluster with zero `LastContact` round-trips as zero.
  - **`TestClusterDAO_updatePreservesJavaJmxColumns`:**
    - Insert a raw row with `properties='{"jmxPort":7100,"jmxCredentials":{"username":"u","password":"p"}}'`,
      `jmx_username='u'` and `jmx_password='p'`.
    - `UpdateCluster` with a new state.
    - The three columns are unchanged, and the state is updated.
  - **`TestClusterDAO_getClustersOrder`:** add A, then B, then update A. `GetClusters` returns
    `[B, A]` (Java's rowid order after `INSERT OR REPLACE`).
  - **`TestClusterDAO_addClusterAssertions`:**
    - State UNKNOWN errors with `Cluster should not be persisted with UNKNOWN state`.
    - An existing name with disjoint seeds errors with
      `Trying to add/update cluster using an existing name: <name>. No nodes overlap between <a,b> and <c>`.
      The seed lists are joined with `,` in stored (sorted) order.
    - An overlapping or new name gives `nil`.
  - **`TestClusterDAO_getMissing`:** `errors.Is(err, ErrNotFound)`, with message
    `No cluster found with name: nope`.
  - **`TestClusterDAO_deleteClusterOrder`:**
    - Fakes for `clusterScheduleStore` and `clusterRunStore` append to a shared call log.
    - Seed: one cluster, one unit for it, one raw `diag_event_subscription` row for it, and one
      for another cluster.
    - `DeleteCluster("Name")` calls the fakes in this order:
      1. `GetRepairSchedulesForCluster("name")`;
      2. `DeleteRepairSchedule` per id;
      3. `GetRepairRunIDsForCluster("name", 0)`;
      4. `DeleteRepairRun` per id.
    - Afterwards the subscription row for this cluster is gone and the other cluster's remains,
      and the unit and cluster rows are gone.
    - It returns the cluster as it was before deletion.
  - **`TestClusterDAO_deleteMissingCluster`:** the fakes are still called, and the error is
    `ErrNotFound`.

- [ ] **Step 2: Run them and see them fail**

  Run: `cd go && go test ./internal/storage/ -run 'Cluster' -v`

  Expected: build failure.

- [ ] **Step 3: Implement `errors.go` and `cluster_dao.go`, and add `mu sync.Mutex` to `DB`**

  For now, leave `defaultClusterPropertiesJSON` as the value you expect, which is Jackson's
  output for `ClusterProperties{jmxPort:7199, jmxCredentials:null}`. Task 3 pins it against
  Java.

- [ ] **Step 4: Run the tests**

  Run: `cd go && go test -race ./internal/storage/ -v`

  Expected: PASS.

- [ ] **Step 5: Commit**

  `go/storage: add cluster DAO (RGO-08)`

### Task 2: RepairUnit DAO

**Files:** create `repair_unit_dao.go` and `repair_unit_dao_test.go`.

**Interfaces:**
- Consumes: `core.RepairUnit`, `core.RepairUnitBuilder` (pointer fields: nil `*bool` reads as
  Java's primitive `false`), `RepairUnitBuilder.Build(id)` and `core.NewTimeUUID` (RGO-04); the
  encoders (RGO-07).
- Produces:

  ```go
  type RepairUnitDAO interface {
      AddRepairUnit(ctx context.Context, b core.RepairUnitBuilder) (core.RepairUnit, error)
      GetRepairUnit(ctx context.Context, id core.UUID) (core.RepairUnit, error) // NotFoundError: "No repair unit found with id: <id>"
      FindRepairUnit(ctx context.Context, b core.RepairUnitBuilder) (core.RepairUnit, bool, error) // Java getRepairUnit(Builder) → Optional
      UpdateRepairUnit(ctx context.Context, u core.RepairUnit) error
  }
  func NewRepairUnitDAO(db *DB) *SQLRepairUnitDAO
  func (d *SQLRepairUnitDAO) GetRepairUnitsForCluster(ctx context.Context, clusterName string) ([]core.RepairUnit, error)
  func (d *SQLRepairUnitDAO) DeleteRepairUnit(ctx context.Context, id core.UUID) error
  ```

  - `AddRepairUnit` follows Java:
    - It returns the existing unit when `FindRepairUnit` finds one and
      `deref(b.IncrementalRepair) == existing.IncrementalRepair` and
      `deref(b.SubrangeIncrementalRepair) == existing.SubrangeIncrementalRepair`.
    - Otherwise it does `b.Build(core.NewTimeUUID())` and inserts.
  - Writes use Java's `INSERT OR REPLACE` with Java's column list.
  - Java's `getRepairUnit(Builder)` swallows SQL errors into `Optional.empty()`. Go returns the
    error instead. This is an internal deviation, and the parity table says so.

- [ ] **Step 1: Write the failing tests** (each via `forEachStore`)

  - **`TestRepairUnitDAO_addAndGet`:** every field round-trips, including empty sets
    (`"[]"` raw), `RepairThreadCount` and `Timeout`.
  - **`TestRepairUnitDAO_addReturnsExisting`:** adding the same builder twice returns the same
    ID, and there is one row.
  - **`TestRepairUnitDAO_addCreatesNewWhenFlagsDiffer`:**
    - Same keys with `IncrementalRepair` flipped gives a new ID and two rows.
    - `FindRepairUnit` then returns the first by rowid.
  - **`TestRepairUnitDAO_findMatchingRules`** (table-driven):
    - Sets in a different order or with duplicates match.
    - A different `column_families`, `nodes`, `datacenters`, keyspace or cluster doesn't match.
    - A different `blacklisted_tables`, `repair_thread_count` or `timeout` still matches.
  - **`TestRepairUnitDAO_findMatchesUnsortedJavaJSON`:** insert a raw row with
    `column_families='["b","a"]'`. `FindRepairUnit` with `{"a","b"}` finds it.
  - **`TestRepairUnitDAO_getMissing`:** `ErrNotFound`, and the exact message.
  - **`TestRepairUnitDAO_updateWithReferencingRows`:**
    - Insert a unit, then raw `repair_run`, `repair_schedule` and `repair_segment` rows
      referencing it.
    - `UpdateRepairUnit` with a changed timeout.
    - Assert what happens (expected: success, children intact) and pin it.
    - If SQLite rejects it, the test asserts the error instead and the report mentions it,
      because Java would hit the same error.
  - **`TestRepairUnitDAO_forClusterAndDelete`:** `GetRepairUnitsForCluster` returns only that
    cluster's units, and `DeleteRepairUnit` removes one.

- [ ] **Step 2: Run them and see them fail**

  Run: `cd go && go test ./internal/storage/ -run 'RepairUnit' -v`

  Expected: build failure.

- [ ] **Step 3: Implement `repair_unit_dao.go`**

- [ ] **Step 4: Run the tests**

  Run: `cd go && go test -race ./internal/storage/ -v`

  Expected: PASS.

- [ ] **Step 5: Commit**

  `go/storage: add repair unit DAO (RGO-08)`

### Task 3: Java row compatibility fixture

**Files:** create `testdata/daocompat/DaoCompatFixture.java`, `README.md` and `fixture.json`
(generated); create `dao_fixture_test.go`.

- [ ] **Step 1: Write the generator, generate, and check in**

  `DaoCompatFixture` (`package io.cassandrareaper.storage`) opens
  `new MemoryStorageFacade(tmpDir)` and writes:
  - **Clusters, through `getClusterDao().addCluster`:**
    - `plain`: partitioner Murmur3, seeds `{"10.0.0.2","10.0.0.1"}`, state ACTIVE, last
      contact 2026-12-14, default JMX port, no credentials;
    - `nopartitioner`: no partitioner, state UNREACHABLE, last contact `LocalDate.MIN`;
    - `jmx`: JMX port 7100, credentials `u`/`p`.
  - **Repair units, through `getRepairUnitDao().addRepairUnit`:**
    - one with every set non-empty, using `LinkedHashSet` in non-sorted order;
    - one with empty sets;
    - one incremental with subrange.

  It then opens a second JDBC connection to `reaper.db` and dumps every row of `cluster` and
  `repair_unit`. Each column is `{"type": typeof(col), "value": …}`: text as a string, integer
  as a number, blob as hex, null as null. It also records each case's input fields.

  The README carries the commands, in the RGO-07 `sqlitecompat` style (jar note in the Tech
  Stack above).

- [ ] **Step 2: Write the tests**

  - **`TestDaoFixture_javaRowsReadBack`:**
    - Insert each raw Java row into a fresh `forEachStore` DB with its exact types. Use
      `X'..'` or `[]byte` for blobs.
    - `GetCluster` / `GetRepairUnit` return every input field equal.
    - `FindRepairUnit` with the input builder finds the unsorted-set unit.
  - **`TestDaoFixture_goWritesMatchJava`:**
    - For `plain` and `nopartitioner`, Go `AddCluster` of the same input gives raw columns
      equal to Java's, with the same types.
    - `seed_hosts` is compared as a set. Its text is equal when Java's order happens to be
      sorted.
    - For units, every column except `id` and the set texts is equal, and the sets are equal
      as sets.
  - **`TestDaoFixture_defaultPropertiesConstant`:** `defaultClusterPropertiesJSON` equals the
    `plain` row's `properties` text. Fix the constant if it differs.

- [ ] **Step 3: Run the tests**

  Run: `cd go && go test -race ./internal/storage/ -v`

  Expected: PASS.

- [ ] **Step 4: Commit**

  `go/storage: add Java-written DAO fixture; check cluster and unit rows both ways (RGO-08)`

### Task 4: Final check against the ticket

- [ ] **Step 1: Walk the ticket's Scope, Tests and Acceptance criteria.** Point each at a test,
  then add any that is missing.
- [ ] **Step 2: Run the full gate.** `cd go && make lint test build` exits 0.
- [ ] **Step 3: Report** to the orchestrator:
  - status;
  - head commit;
  - deviations: decisions 2, 3, 4 and 5, plus the error-not-swallowed note, plus anything new;
  - judgment calls.

  Do not merge or push.
