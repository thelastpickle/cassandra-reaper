# RGO-21 RepairUnitService Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port `RepairUnitService` (unit creation with version gates and conflict checks, table
selection with blacklists and TWCS/DTCS auto-blacklisting, unit identity) and all of
`RepairUnitServiceTest`, as the first engine translation on the RGO-20 harness.

**Architecture:** `internal/service/repair_unit_service.go` is a method-by-method translation
(porting rule 1). Java's unchecked `IllegalArgumentException`/`IllegalStateException`, which the
HTTP resources turn into status codes, become two typed errors in `internal/service/errors.go`
so RGO-38–40 can map them with `errors.As`. Tests in `repair_unit_service_test.go` run on
`newTestContext(t)` (real in-memory SQLite, `FakeClusterFacade`).

**Tech Stack:** Go 1.26 stdlib; `internal/core`, `internal/storage`, `internal/management`
(`VersionCompare`), `internal/service` (`AppContext`, `ClusterFacade`), `internal/testutil/enginetest`.

**Spec:** `go/docs/tickets/RGO-21-repair-unit-service.md`; README "Porting rules" and "Ported tests".

Java sources: `src/server/src/main/java/io/cassandrareaper/service/RepairUnitService.java`;
`src/server/src/test/java/io/cassandrareaper/service/RepairUnitServiceTest.java` (26 `@Test`
methods).

Existing Go code (read it before starting): `service.AppContext`, `service.ClusterFacade`
(`internal/service/context.go`), `newTestContext`/`testFacade` (`harness_test.go`),
`enginetest.FakeClusterFacade` (`<Method>Fn` fields; with `Real` nil, unstubbed methods return
zero values, Mockito-mock style), `core.RepairUnit`, `core.RepairUnitBuilder` (pointer fields
`IncrementalRepair`, `SubrangeIncrementalRepair`, `RepairThreadCount`, `Timeout`; `Equal`),
`RepairUnit.With()`, `core.Table`/`core.NewTable`, `core.Node{ClusterName, Hostname}`,
`core.ReaperError`, `management.VersionCompare(a, b string) (int, error)`,
`storage.RepairUnitDAO.FindRepairUnit/AddRepairUnit/GetRepairUnit`,
`storage.RepairScheduleDAO.GetRepairSchedulesForClusterAndKeyspace`, `config.Config.BlacklistTwcsTables`.

## Global Constraints

- **Branch.** `rgo-21-repair-unit-service`, already created from `go-rewrite`, with this plan
  committed. Commit per task: `go/service: ... (RGO-21)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Porting rule 1: Java method names in Go casing, same branches in the same order, same log
  messages, `// Java: RepairUnitService.<method>` above every ported method, a Java→Go member
  table at the top of the file like `context.go`'s.
- Exact error/log message texts from Java (the API returns the error messages).
- Tests: every Java `@Test` → `TestRepairUnitService_<javaName>`, same inputs and assertions.
- No new dependencies.

## Decisions (builder's calls)

1. **Construction.** `func NewRepairUnitService(appCtx *AppContext) *RepairUnitService` stores
   `appCtx` and reads `appCtx.ClusterFacade` once (Java's `supplier.get()` in the constructor).
   Java's `create(context, supplier)` test overload is not ported: tests set
   `ctx.ClusterFacade` before calling `NewRepairUnitService`.
2. **Errors** (`internal/service/errors.go`):

   ```go
   // IllegalArgumentError is Java's IllegalArgumentException (Preconditions.checkArgument).
   type IllegalArgumentError struct{ Message string }
   // IllegalStateError is Java's IllegalStateException (Preconditions.checkState).
   type IllegalStateError struct{ Message string }
   ```

   Both with pointer-receiver `Error() string` returning `Message`. A failed
   `checkState` with no message has Message `""` (Java's null message).
3. **Signatures** (all take `ctx context.Context` first; sets become sorted, de-duplicated
   `[]string`; Java's `Optional<RepairUnit>` becomes `(core.RepairUnit, bool, error)`):

   ```go
   func (s *RepairUnitService) GetOrCreateRepairUnit(ctx context.Context, cluster core.Cluster, params core.RepairUnitBuilder, force bool) (core.RepairUnit, bool, error)
   func (s *RepairUnitService) GetTablesToRepair(ctx context.Context, cluster core.Cluster, unit core.RepairUnit) ([]string, error)
   func (s *RepairUnitService) FindBlacklistedCompactionStrategyTables(ctx context.Context, cluster core.Cluster, tables []core.Table) ([]string, error)
   func (s *RepairUnitService) UnitConflicts(ctx context.Context, cluster core.Cluster, builder core.RepairUnitBuilder) (bool, error)
   func (s *RepairUnitService) ConflictingUnits(ctx context.Context, cluster core.Cluster, unit core.RepairUnit, builder core.RepairUnitBuilder) (bool, error)
   func (s *RepairUnitService) IdenticalUnits(ctx context.Context, cluster core.Cluster, unit core.RepairUnit, builder core.RepairUnitBuilder) (bool, error)
   func (s *RepairUnitService) GetTableNamesForKeyspace(ctx context.Context, cluster core.Cluster, keyspace string) []string
   // unexported: createRepairUnit, getRepairUnitNodes, getRepairUnitDatacenters,
   // listRepairTables, isBlackListedCompactionStrategy, versionCompare
   ```

   Java's two-argument `getOrCreateRepairUnit(cluster, params)` is `force=false`; not ported as a
   separate method (callers pass `false`). Java's package-private methods are exported because
   RGO-22, RGO-31 and the API call them.
4. **Error flow, mirroring Java's exceptions:**
   - Version gates: `GetCassandraVersion` error → `slog.Warn` with Java's text, continue. Version
     `""` is Java's null → skip. `VersionCompare` error → returned as
     `&IllegalArgumentError{Message: err.Error()}` (Java's IAE propagates). Version below the
     floor → `&IllegalArgumentError{"Incremental repair does not work with Cassandra versions before 2.1"}`
     (resp. `"Subrange incremental repair does not work with Cassandra versions before 4.0.0"`).
     A nil `IncrementalRepair`/`SubrangeIncrementalRepair` pointer counts as false (Java would
     NPE on unboxing; deviation, recorded in the member table).
   - `FindRepairUnit` hit → return it. Otherwise `createRepairUnit`: conflict check fails →
     `IllegalArgumentError("unit conflicts with existing in <cluster>:<keyspace>")`, which
     `GetOrCreateRepairUnit` turns into `(zero, false, nil)` exactly as Java's `catch
     (IllegalArgumentException)` → `Optional.empty()`. Storage errors (Java RuntimeException)
     propagate as errors.
   - `GetTablesToRepair`: facade error → returned (Java ReaperException). Empty result with a
     non-empty blacklist → `&IllegalStateError{"Invalid blacklist definition. It filtered out all tables in the keyspace."}`.
   - `FindBlacklistedCompactionStrategyTables`: when `Config.BlacklistTwcsTables`, the version is
     fetched (error returned) and compared to `"2.1"` with `versionCompare` (Java's driver
     `Version.parse`; reuse `management.VersionCompare`, unparseable or `""` →
     `IllegalArgumentError`). Strategy match: case-insensitive `strings.Contains` against
     `TimeWindowCompactionStrategy` and `DateTieredCompactionStrategy`.
   - `UnitConflicts`: the two `checkState` on the schedule's unit (cluster and keyspace names
     equal) → `&IllegalStateError{}`; `ConflictingUnits`/`IdenticalUnits` keyspace
     `checkState` likewise.
   - `GetTableNamesForKeyspace`, `getRepairUnitNodes`, `getRepairUnitDatacenters`: facade errors
     are logged with Java's text and swallowed (empty set; for datacenters, the DCs gathered
     before the first failure, since Java's try wraps the whole loop). Datacenters come from
     `GetDatacenterForNode(ctx, core.Node{Hostname: node})` (Java `getDatacenter(Node)`, no cluster).
5. **Set equality** in `IdenticalUnits` (`Objects.equals` on sets): compare the sorted,
   de-duplicated slices with `slices.Equal`.
6. **Test mechanics.** Java tests mock storage DAOs; Go uses the real in-memory store from
   `newTestContext` (README rule): `unitScheduleConflictsTest` inserts the unit with
   `AddRepairUnit` and a schedule with `AddRepairSchedule`. Java tests that go through a mocked
   proxy (`proxy.getTablesForKeyspace`, `proxy.getCassandraVersion` via a real `ClusterFacade`)
   stub the equivalent `FakeClusterFacade` Fn (`GetTablesForKeyspaceFn`, `GetCassandraVersionFn`,
   `GetLiveNodesFn`, `GetDatacenterForNodeFn`) and set `testFacade(t, ctx).Real = nil` (Mockito mock, as Java mocks `ClusterFacade`): the facade's own caching is
   RGO-19's concern. `context.config.setBlacklistTwcsTables(true)` → `ctx.Config.BlacklistTwcsTables = true`.
   `@Test(expected = X.class)` → assert `errors.As` into the matching Go error type.
   `findBlacklistedCompactionStrategyTablesTest` builds a local context with
   `BlacklistTwcsTables=false` but (Java bug) passes the shared `context` to `create`; port it
   literally (the shared context has `true`, version "2.0" < "2.1", so the result is empty either
   way) and say so in a comment.

## Review Focus

1. **Version strings Cassandra really reports** (`"3.11.4"`, `"4.0.0-beta1"`, `"2.0"`): the gate
   must refuse 2.0 and accept 4.0.0-beta1 for incremental. Add
   `TestRepairUnitService_incrementalVersionGateGoExtra` (table test: 2.0.17 refused, 2.1.0 and
   4.0-beta1 accepted for incremental; 3.11.4 refused and 4.0.0 accepted for subrange) to Task 2.
2. **Unknown version (facade error) with incremental**: must still create the unit. Covered by
   `createRepairUnitIncrUnknownVersionTest`; assert the returned unit is present and stored.
3. **Duplicate or unsorted tables in builders**: `IdenticalUnits` must treat `{b,a,a}` as `{a,b}`.
   Covered by Decision 5; add one case to the Go-extra test in Task 3.
4. **Case of compaction strategy class names** (`org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy`,
   lower-case): must blacklist. Covered by the TWCS tests; make one fixture use the fully
   qualified name.
5. **Force flag**: a conflicting unit with `force=true` is created. Add
   `TestRepairUnitService_forceCreatesConflictingUnitGoExtra` to Task 2.

---

### Task 1: Errors and table selection

**Files:**
- Create: `go/internal/service/errors.go`, `go/internal/service/repair_unit_service.go`
- Test: `go/internal/service/repair_unit_service_test.go`

**Interfaces:**
- Produces: Decision 2 types; `NewRepairUnitService`; `GetTablesToRepair`,
  `FindBlacklistedCompactionStrategyTables`, `GetTableNamesForKeyspace`.

- [ ] **Step 1: Write the failing tests:** `getTablesToRepairRemoveOneTableTest`,
  `getTablesToRepairDefaultCompactionStrategyTable`, `getTablesToRepairRemoveOneTableWithTwcsTest`,
  `getTablesToRepairRemoveTwoTablesTest`, `getTablesToRepairRemoveTwoTablesOneWithTwcsTest`,
  `getTablesToRepairRemoveOneTableFromListTest`, `getTablesToRepairRemoveOneTableFromListOneWithTwcsTest`,
  `getTablesToRepairRemoveAllFailingTest`, `getTablesToRepairRemoveAllFromListFailingTest`,
  `unknownTablesTest`, `findBlacklistedCompactionStrategyTablesTest` (Java inputs and expected
  sets, compared as sorted slices).
- [ ] **Step 2:** `go test ./internal/service -run TestRepairUnitService -v` fails (undefined).
- [ ] **Step 3:** Implement per Decisions 1–4.
- [ ] **Step 4:** Same command passes.
- [ ] **Step 5:** Commit: `go/service: port RepairUnitService table selection and TWCS blacklisting (RGO-21)`.

### Task 2: Unit creation, version gates, schedule conflicts

**Interfaces:**
- Produces: `GetOrCreateRepairUnit`, `UnitConflicts`, `ConflictingUnits`.

- [ ] **Step 1: Write the failing tests:** `conflictingRepairUnitsTest`,
  `conflictingRepairUnitsDiffKSTest` (IllegalStateError), `conflictingRepairUnitsNoTablesTest`,
  `notConflictingRepairUnitsTest`, `conflictingRepairUnitsSameDcsTest`,
  `createRepairUnitIncrPrior21Test` (IllegalArgumentError with the exact message),
  `createRepairUnitIncrUnknownVersionTest` (unit returned and readable with `GetRepairUnit`),
  `unitScheduleConflictsTest`, plus Review Focus 1 and 5 Go-extra tests.
- [ ] **Step 2:** Run; fails.
- [ ] **Step 3:** Implement per Decision 4.
- [ ] **Step 4:** Passes.
- [ ] **Step 5:** Commit: `go/service: port RepairUnitService unit creation and conflict checks (RGO-21)`.

### Task 3: Unit identity

**Interfaces:**
- Produces: `IdenticalUnits`.

- [ ] **Step 1: Write the failing tests:** `identicalRepairUnitsIncrFullTest`,
  `identicalRepairUnitsDiffTablesTest`, `identicalRepairUnitsDiffNodesTest`,
  `identicalRepairUnitsDifferentDcsTest`, `identicalRepairUnitsNonExistentNodesTest`,
  `identicalRepairUnitsFailGetDcsTest`, `missingLiveNodesTest`, plus the Review Focus 3 case
  (`TestRepairUnitService_identicalUnitsIgnoresOrderGoExtra`).
- [ ] **Step 2:** Run; fails.
- [ ] **Step 3:** Implement per Decisions 4–5.
- [ ] **Step 4:** Passes; the test file now holds all 26 Java cases (check:
  `grep -c '^func TestRepairUnitService_[a-z]' go/internal/service/repair_unit_service_test.go`
  counts 26 ported plus the Go-extra ones, which end in `GoExtra`).
- [ ] **Step 5:** `make lint test build` in `go/` passes.
- [ ] **Step 6:** Commit: `go/service: port RepairUnitService unit identity (RGO-21)`.
