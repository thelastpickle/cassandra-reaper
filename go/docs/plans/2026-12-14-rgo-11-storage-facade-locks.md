# RGO-11 Storage Facade, Replica Locks, Percent-Repaired Store Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** One `storage.Storage` type that opens the database, wires the five DAOs together, and
adds two pieces Java keeps in memory:
- the per-run replica locks with a TTL;
- the percent-repaired metrics store.

The engine and the API use only `Storage`, never `*sql.DB`.

**Architecture:**
- **`Storage`** ports `MemoryStorageFacade` minus the dropped interfaces. `NewStorage(dir, opts)`:
  1. calls `Open(dir)`;
  2. builds the DAOs in dependency order: units, segments (with the lock manager as
     `lockedNodesSource`), runs, schedules, then clusters;
  3. starts the lock cleanup goroutine.
- **`ReplicaLockManager`** ports `ReplicaLockManagerWithTtl` as it is. It has its own mutex,
  never `db.mu`, and takes the time from an injected clock.
- **`PercentRepairedStore`** ports `MemoryMetricsDao`. It is in memory only, as in Java.

**Tech Stack:** Go 1.26 and the standard library (`sync`, `time`, `context`, `log/slog`).
Nothing new.

**Spec:** `go/docs/tickets/RGO-11-storage-facade-locks.md` and `go/docs/tickets/README.md`
(porting rules 3 and 4).

Java sources:
- `src/server/src/main/java/io/cassandrareaper/storage/MemoryStorageFacade.java`. It has the
  `DEFAULT_LEAD_TTL = 90_000` ms constant, the lock delegation, `clearDatabase`,
  `isStorageConnected` and `stop`.
- `src/server/src/main/java/io/cassandrareaper/storage/memory/ReplicaLockManagerWithTtl.java`
- `src/server/src/main/java/io/cassandrareaper/storage/metrics/MemoryMetricsDao.java`
- `src/server/src/main/java/io/cassandrareaper/storage/IStorageDao.java`. Check which of its
  members exist, and which come from `IDistributedStorage`, `IOperationsDao`, `ISnapshotDao` or
  `IEventsDao`. Those are dropped.

Tests:
- `src/server/src/test/java/io/cassandrareaper/storage/memory/ReplicaLockManagerWithTtlTest.java`
  (7 tests);
- `src/server/src/test/java/io/cassandrareaper/storage/MemoryStorageFacadeTest.java` (6 tests).

Existing Go code (`internal/storage`, RGO-07 to 10):
- `Open`, `DB` (`mu`, `SQL`, `Path`), `forEachStore`;
- the constructors `NewRepairUnitDAO(db)`, `NewRepairSegmentDAO(db, locks lockedNodesSource)`,
  `NewRepairRunDAO(db, units, segments)`, `NewRepairScheduleDAO(db, units)` and
  `NewClusterDAO(db, units, schedules, runs)`;
- the interfaces `ClusterDAO`, `RepairUnitDAO`, `RepairRunDAO`, `RepairScheduleDAO`,
  `RepairSegmentDAO` and `lockedNodesSource` (`GetLockedNodesForRun(runID core.UUID) []string`,
  which returns keys of the form `replica + runID.String()` and must not take `db.mu`);
- `fakeLocks` in the tests.

From `internal/core`: `UUID`, `PercentRepairedMetric`. From `internal/testutil`: `FakeClock`
(`NewFakeClock`, `Advance`, `Set`).

## Global Constraints

- **Branch.** `rgo-11-storage-facade-locks`, already created from `go-rewrite`, with this plan
  committed. Commit per task with messages in the style `go/storage: ... (RGO-11)`, each ending
  with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Markers.** Put `// Java: ReplicaLockManagerWithTtl.<method>`, `// Java: MemoryMetricsDao.<method>`
  or `// Java: MemoryStorageFacade.<method>` above each port. Each new file opens with a parity
  table. List every dropped `IStorageDao` member in `storage.go`'s table as
  `(dropped: distributed-only)` or `(dropped: <feature>)`.
- **Clock.**
  - `storage` declares `type Clock interface{ Now() time.Time }`. `testutil.FakeClock`
    satisfies it, and so does a package-private `realClock`. Production code must not import
    `internal/testutil`.
  - Java's `System.currentTimeMillis()` becomes `clock.Now().UnixMilli()`, and expiry
    comparisons use int64 millis exactly as Java does (`expirationTime > currentTime`,
    `<= currentTime` for cleanup).
- **Concurrency.**
  - Java's `ReentrantLock` becomes a `sync.Mutex` on the manager. No method that holds it calls
    another method that takes it.
  - `GetLockedSegmentsForRun` and `GetLockedNodesForRun` take the mutex too and return copies.
    Java reads concurrent maps without the lock. That is a Go safety change, and the results
    are the same.
- **Logging.** Use `slog.Default()`, with Java's text and level:
  - Debug: `One of the replicas is already locked by another segment for runId: %s`
  - Debug: `releasing lock for replica: %s` (once per key)
  - Debug: `Locked replicas after release: %s`
  - Info: `Releasing locks for runId: %s, segmentId: %s, replicas: %s` (from the facade)
  - Info: `SQLite connection closed` (on Close)

  Java sets render as `[a, b]`. Go renders them as `"[" + strings.Join(sorted, ", ") + "]"`.

## Decisions (builder's calls)

1. **The `Storage` API.** It exposes interfaces, not concrete DAOs, as `IStorageDao` does.

   ```go
   type Options struct {
       LeadTTL time.Duration // 0 → 90s (DEFAULT_LEAD_TTL)
       Clock   Clock         // nil → real clock
   }
   func NewStorage(dir string, opts Options) (*Storage, error)
   func (s *Storage) ClusterDao() ClusterDAO
   func (s *Storage) RepairUnitDao() RepairUnitDAO
   func (s *Storage) RepairRunDao() RepairRunDAO
   func (s *Storage) RepairScheduleDao() RepairScheduleDAO
   func (s *Storage) RepairSegmentDao() RepairSegmentDAO
   func (s *Storage) LockRunningRepairsForNodes(runID, segmentID core.UUID, replicas []string) bool
   func (s *Storage) RenewRunningRepairsForNodes(runID, segmentID core.UUID, replicas []string) bool
   func (s *Storage) ReleaseRunningRepairsForNodes(runID, segmentID core.UUID, replicas []string) bool
   func (s *Storage) GetLockedSegmentsForRun(runID core.UUID) []core.UUID   // sorted by Compare, copy
   func (s *Storage) GetLockedNodesForRun(runID core.UUID) []string         // lock keys, sorted, copy
   func (s *Storage) GetPercentRepairedMetrics(clusterName string, scheduleID core.UUID, since int64) []core.PercentRepairedMetric
   func (s *Storage) StorePercentRepairedMetric(m core.PercentRepairedMetric)
   func (s *Storage) IsStorageConnected() bool
   func (s *Storage) IsPersistent() bool
   func (s *Storage) ClearDatabase(ctx context.Context) error
   func (s *Storage) Close() error   // stops cleanup, closes the DB; idempotent
   ```

   - The accessor names keep Java's `getXxxDao` stems, so the engine ports read the same way
     as the Java code.
   - `*DB` is an unexported field. Tests in the package can still reach it.
   - Replica sets are `[]string`. The lock code treats them as sets and de-duplicates them.
2. **Cleanup goroutine.** Java schedules `cleanupExpiredLocks` every second on a thread pool that
   never stops.
   - Go runs a `time.Ticker` of 1s in a goroutine, stopped by `Close`, through a cancel and
     wait. It is a real ticker; expiry itself uses the clock.
   - `CleanupExpiredLocks()` is exported, as Java's `@VisibleForTesting` method is.
   - Port Java's segment-pruning rule as it is. A run's segments are all dropped as soon as no
     replica lock for that run remains, not per segment.
3. **The percent-repaired order.** Java returns the values of a per-node `HashMap`, so the order
   is unspecified. Go returns them sorted by `Node`. `since` is ignored, as in Java. The key is
   `clusterName + "-" + scheduleID.String()`. `Store` replaces the stored map with a copy plus
   the new node entry, under a store-wide mutex, as Java's `synchronized (MemoryMetricsDao.class)`
   does.
4. **`IsStorageConnected`** is true from a successful `NewStorage` until `Close`, which is
   Java's `!isClosed()`. It doesn't ping.
5. **`ClearDatabase`** is ported for the test harness (RGO-20). Under `db.mu` it runs:
   1. `PRAGMA foreign_keys = OFF`;
   2. the six `DELETE`s, in Java's order;
   3. `PRAGMA foreign_keys = ON`;
   4. the verification count.

   It logs Java's Error or Info line. The single connection makes the PRAGMA apply to the
   statements that follow it.

## Review Focus

1. **Two segments of one run share a replica.** The second lock must fail while the first lock
   is unexpired. Once the TTL passes (fake clock), it must succeed without a release. Locks of
   *different* runs on the same replica never block each other, because the key includes the
   run id. (Task 1: `TestReplicaLockManager_sameRunBlocksDifferentRunDoesNot`.)
2. **Renew after expiry fails, and renew of a partly locked set fails.** Renew must not
   resurrect an expired lock. (Task 1: ported `testRenewRunningRepairsForNodesNotLocked`, plus
   an expired case.)
3. **`GetNextFreeSegments` through `Storage`.** After `LockRunningRepairsForNodes(run, seg,
   ["127.0.0.1"])`, segments with that replica are excluded. After release they are back. A
   lock on another run doesn't affect this run. (Task 2:
   `TestStorage_nextFreeSegmentsHonourLocks`.)
4. **Concurrent lock, renew, release and cleanup** from 20 goroutines under `-race`, with no
   deadlock. Run it while a run-DAO method holds `db.mu` and calls `GetNextFreeSegments`.
   (Task 1: `TestReplicaLockManager_concurrent`; Task 2: `TestStorage_noDeadlockUnderLoad`.)
5. **`Close` twice, and use after `Close`.** The second `Close` returns nil.
   `IsStorageConnected` is false. The cleanup goroutine has exited, checked with a goroutine
   count or a done channel. (Task 2: `TestStorage_closeIdempotent`.)

## File Structure

```
go/internal/storage/
  clock.go                  create: Clock, realClock
  replica_locks.go          create: ReplicaLockManager, NewReplicaLockManager
  replica_locks_test.go     create: ported ReplicaLockManagerWithTtlTest + Review Focus 1, 2, 4
  percent_repaired.go       create: PercentRepairedStore
  percent_repaired_test.go  create
  storage.go                create: Options, Storage, NewStorage and the methods in decision 1
  storage_test.go           create: ported MemoryStorageFacadeTest + Review Focus 3, 4, 5
```

---

### Task 1: Replica lock manager and percent-repaired store

**Interfaces:**
- Produces:

  ```go
  func NewReplicaLockManager(ttl time.Duration, clock Clock) *ReplicaLockManager // no goroutine; Storage drives cleanup
  func (m *ReplicaLockManager) LockRunningRepairsForNodes(runID, segmentID core.UUID, replicas []string) bool
  func (m *ReplicaLockManager) RenewRunningRepairsForNodes(runID, segmentID core.UUID, replicas []string) bool
  func (m *ReplicaLockManager) ReleaseRunningRepairsForNodes(runID, segmentID core.UUID, replicas []string) bool
  func (m *ReplicaLockManager) GetLockedSegmentsForRun(runID core.UUID) []core.UUID
  func (m *ReplicaLockManager) GetLockedNodesForRun(runID core.UUID) []string // satisfies lockedNodesSource
  func (m *ReplicaLockManager) CleanupExpiredLocks()
  type PercentRepairedStore struct{ /* mu, map[string]map[string]core.PercentRepairedMetric */ }
  func (p *PercentRepairedStore) GetPercentRepairedMetrics(clusterName string, scheduleID core.UUID, since int64) []core.PercentRepairedMetric
  func (p *PercentRepairedStore) StorePercentRepairedMetric(m core.PercentRepairedMetric)
  ```

  Add the compile-time check `var _ lockedNodesSource = (*ReplicaLockManager)(nil)`.

- [ ] **Step 1: Write the failing tests**
  - **Ported tests.** Every `@Test` in `ReplicaLockManagerWithTtlTest` becomes
    `TestReplicaLockManagerWithTtl_<javaName>`, with a TTL of 1s like Java's `1000` ms.
    `testCleanupExpiredLocks` replaces `Thread.sleep(1000)` with `clock.Advance(time.Second)`,
    and its assertions are unchanged.
  - **Review Focus tests.** `TestReplicaLockManager_sameRunBlocksDifferentRunDoesNot`, a renew
    of an expired lock, and `TestReplicaLockManager_concurrent`.
  - **`TestReplicaLockManager_cleanupPrunesWholeRun`** pins decision 2's rule. A run with two
    segments where only one segment's replicas expire keeps both segments, because a lock for
    the run still exists. Once all of them expire, both are gone.
  - **`TestPercentRepairedStore`:**
    - Storing node A then node B for one cluster and schedule returns both, sorted by node.
    - Storing A again replaces it.
    - Another schedule's key is not returned.
    - `since` has no effect.
- [ ] **Step 2: Run them.** `cd go && go test ./internal/storage/ -run 'ReplicaLock|PercentRepaired' -v`.
  Expected: build failure.
- [ ] **Step 3: Implement** `clock.go`, `replica_locks.go` and `percent_repaired.go`.
- [ ] **Step 4: Run the tests.** `cd go && go test -race ./internal/storage/ -v`. Expected: PASS.
- [ ] **Step 5: Commit.** Message: `go/storage: add replica lock manager and percent-repaired store (RGO-11)`.

### Task 2: Storage facade

**Interfaces:**
- Consumes: Task 1, plus the RGO-07 to 10 constructors listed above.
- Produces: decision 1.

- [ ] **Step 1: Write the failing tests** (`storage_test.go`; use `t.TempDir()` for file mode and
  `""` for in-memory)
  - **Ported tests.** Every `@Test` in `MemoryStorageFacadeTest` becomes
    `TestMemoryStorageFacade_<javaName>`:
    - `testClearDatabase*` seed through the DAOs and assert that every table count is 0.
      `RespectsForeignKeyConstraints` keeps Java's intent: a run with segments and a schedule
      clear without a foreign-key error.
    - `testIsStorageConnected` and `testIsPersistentForInMemoryStorage` are ported directly.
    - `testGetSqliteConnection` is skipped with
      `t.Skip("dropped: Storage does not expose the SQL connection (RGO-11 acceptance: callers never touch *sql.DB)")`.
  - **`TestStorage_wiring`.** A cluster, unit, schedule, run (with two segments) and a
    percent-repaired metric made through the accessors can be read back. `DeleteCluster`
    through `ClusterDao()` removes all of them from SQL.
  - **Review Focus tests.** `TestStorage_nextFreeSegmentsHonourLocks`,
    `TestStorage_noDeadlockUnderLoad` (with a 10s test deadline) and
    `TestStorage_closeIdempotent`.
  - **`TestStorage_defaultLeadTTL`.** With a fake clock, a lock is still held at 89 999 ms and
    released by cleanup at 90 000 ms.
- [ ] **Step 2: Run them.** Expected: build failure.
- [ ] **Step 3: Implement `storage.go`.** Include the parity table with the dropped members, and
  the logging described in Global Constraints.
- [ ] **Step 4: Run the tests.** `cd go && go test -race ./internal/storage/ -v`. Expected: PASS.
- [ ] **Step 5: Commit.** Message: `go/storage: add Storage facade wiring DAOs, replica locks and metrics (RGO-11)`.

### Task 3: Final check

- [ ] **Step 1: Map the ticket.** Map each Scope item, test and acceptance criterion to a test.
  Run `grep -rn '\*sql.DB\|\.SQL\b' go/internal --include=*.go | grep -v internal/storage` and
  confirm there are no hits outside storage.
- [ ] **Step 2: Run the gate.** `cd go && make lint test build` exits 0.
- [ ] **Step 3: Report.** Give the status, the head commit, the deviations (decisions 2–4 and the
  locked reads, plus anything new) and the judgment calls. Add a note for the engine and
  harness tickets (RGO-19/20) with the exact `Storage` API. Do not merge or push.
