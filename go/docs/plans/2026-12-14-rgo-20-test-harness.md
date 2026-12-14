# RGO-20 Fake Management Proxy and Engine Test Harness Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make Java's Mockito engine-test setups (mocked proxy, mocked or spied `ClusterFacade`,
`AppContext` injection, spied DAOs) as short in Go, so RGO-21 onward port tests without
re-inventing fakes.

**Architecture:**
- `internal/testutil` stays a leaf (clock, plus `Eventually`): `storage`'s in-package tests import
  it, so it must not import `storage`, `management` or `service`.
- `internal/testutil/enginetest` (new, test-support only): `FakeProxy`, `FakeConnectionFactory`,
  `FakeClusterFacade`, `MetricsRegistry`, rings, storage fixtures.
- `internal/service/context.go`: `AppContext`, the engine's Java `AppContext`, and the
  consumer-side `ClusterFacade` interface. `internal/service/harness_test.go`:
  `newTestContext(t)` (in-package, so engine tests reach unexported code; `enginetest` cannot
  import `service` without a cycle).
- `internal/storage/faults.go`: `WithFaults`.

**Tech Stack:** Go 1.26 stdlib; `internal/storage` (RGO-11), `internal/management` (RGO-15–19),
`internal/metrics` (RGO-18's `Registry`), `internal/config`.

**Spec:** `go/docs/tickets/RGO-20-test-harness.md` (read its notes from RGO-18 and RGO-19 first);
README "Ported tests".

Java sources: `AppContext.java`; `src/server/src/test/java/io/cassandrareaper/service/TestRepairConfiguration.java`;
ring/setup helpers in `RepairRunnerTest.java` (`threeNodeCluster`, `threeNodeClusterWithIps`,
`scyllaThreeNodeClusterWithIps`, `sixNodeCluster`, `addRangeToMap`, and any other static ring
builder in that file or `RepairRunnerTopologyChangeTest`/`SegmentRunnerTest`: grep `static Map<List<String>, List<String>>`);
`RepairRunnerTest.setUp` and `testGetRunningRepairRunIds`/`testGetRunningRepairRunIdsEmpty`
(the worked example). Java engine tests mock or spy `ClusterFacade` in 11 files, stubbing chiefly
`tokenRangeToEndpoint`, `connect`, `nodeIsDirectlyAccessible`, `listActiveCompactions`,
`getRangeToEndpointMap`, `getEndpointToHostId`, `getCassandraVersion`, `getLiveNodes`,
`getTokens`, `getDatacenter`, `getTablesForKeyspace`; one test spies `IRepairSegmentDao`
(`RepairRunnerTopologyChangeFailureTest.setUpLostRetire`).

Existing Go code (read the merged code; names below are from the plans): `storage.Storage`
(`NewStorage("", Options{Clock})` in-memory; DAO accessors return the `ClusterDAO`,
`RepairUnitDAO`, `RepairRunDAO`, `RepairScheduleDAO`, `RepairSegmentDAO` interfaces; fields are
concrete `*SQL…DAO`); `storage.Clock`; `management.CassandraManagementProxy`,
`RepairStatusHandler`, `ProgressEventType`, `ConnectionFactory`, `HostConnectionCounters`,
`MetricsProxyProvider`, `MetricsProxy`, `RangeToEndpoints`, `*ClusterFacade` (RGO-19);
`metrics.Registry`/`Counter`; `testutil.Clock`/`FakeClock`; `config.Config`.

## Global Constraints

- **Branch.** `rgo-20-test-harness`, already created from `go-rewrite`, with this plan committed.
  Commit per task: `go/testutil: ... (RGO-20)` (`go/service:` / `go/storage:` where that is the
  package), each ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- `enginetest` and `harness_test.go` are test support: no production code imports `enginetest`.
  `enginetest` may import `testing`.
- Every fake is safe for concurrent use (`-race`): the engine calls them from goroutines.
- No new dependencies (no mocking library).

## Decisions (builder's calls)

1. **`FakeProxy`** (implements `management.CassandraManagementProxy` and
   `management.MetricsProxyProvider`):

   ```go
   type Call struct{ Method string; Args []any }
   type FakeProxy struct {
       Host string
       // One optional func field per interface method, named <Method>Fn with the method's
       // signature (e.g. GetTokensFn func(ctx context.Context) []*big.Int). nil → zero values
       // (Mockito's default answer), except GetHost → Host.
       ...
       MetricsProxyFn func(node core.Node) management.MetricsProxy
   }
   func NewFakeProxy(host string) *FakeProxy
   func (p *FakeProxy) Calls(method string) []Call          // in call order
   func (p *FakeProxy) CallCount(method string) int
   func (p *FakeProxy) Handler(repairNo int) management.RepairStatusHandler // captured by TriggerRepair
   func (p *FakeProxy) Notify(repairNo int, progress management.ProgressEventType, message string) // calls the handler synchronously with &progress and p
   ```

   `TriggerRepair` with no `TriggerRepairFn` returns `1, 2, 3…` per proxy and captures the
   handler; with one, it captures the handler then returns the func's result.
   `RemoveRepairStatusHandler` forgets it (later `Notify` is a no-op, recorded).
2. **`FakeConnectionFactory`** (implements `management.ConnectionFactory`):
   `NewFakeConnectionFactory()`; `Proxy(host) *FakeProxy` (get or create; tests configure it
   before use); `Fail(hosts ...string)` / `Heal(hosts ...string)`; `AccessibleDatacenters
   []string` field; real `HostConnectionCounters` with a nil registry. `ConnectAny` tries nodes
   **in the given order** (no shuffle: deterministic tests), skips failed hosts, errors `no host
   could be reached through HTTP` when none succeed, records `ConnectAny` calls with the host
   list.
3. **`ClusterFacade` interface** (`internal/service/context.go`): every exported method of the
   merged `*management.ClusterFacade` (read it; RGO-19's plan lists them), with
   `var _ ClusterFacade = (*management.ClusterFacade)(nil)`. Engine code (RGO-21+) depends on the
   interface. `enginetest.FakeClusterFacade` has a `<Method>Fn` field per method and a `Real
   *management.ClusterFacade`: a set `Fn` wins; otherwise it delegates to `Real` (Mockito spy) or,
   when `Real` is nil, returns zero values (Mockito mock). It records calls like `FakeProxy`.
   The assertion `var _ service.ClusterFacade = (*enginetest.FakeClusterFacade)(nil)` lives in a
   `service` test file (`enginetest` can't import `service`).
   The interface includes `ClearCaches()` and `SnitchInfo() *management.EndpointSnitchInfo`
   (RGO-26 calls `SnitchInfo().GetDataCenter(ctx, proxy, host)` /
   `GetDataCenterOfProxy(ctx, proxy)`); the fake's `SnitchInfo` returns `Real.SnitchInfo()` or,
   with no `Real`, one `management.NewEndpointSnitchInfo()` it owns.
   **Synchronous cluster-state updates.** RGO-19's facade runs `markClusterActive`/
   `markClusterUnreachable` writes on a serial worker through an unexported `async` field. Add
   `func (f *ClusterFacade) SetAsync(run func(func()))` (doc: for tests; nil restores the worker)
   in `management/cluster_facade.go` with a test, so `newTestContext` makes those writes
   synchronous and engine tests can assert on cluster state without `Eventually`.
4. **`AppContext`** (`internal/service/context.go`):

   ```go
   type AppContext struct {
       ReaperInstanceID            core.UUID     // Java reaperInstanceId (time-based)
       IsRunning                   atomic.Bool   // starts true via NewAppContext
       Config                      *config.Config
       Storage                     *storage.Storage
       ManagementConnectionFactory management.ConnectionFactory
       ClusterFacade               ClusterFacade // Java: ClusterFacade.create(context) at each use
       Metrics                     metrics.Registry
       Clock                       Clock         // service.Clock{Now() time.Time}
   }
   func NewAppContext() *AppContext
   ```

   `repairManager` and `schedulingManager` are added by RGO-30 and RGO-32 (their types don't
   exist yet); `isDistributed` is dropped (`// dropped: distributed-only`); `localNodeAddress` and
   `getLocalNodeAddress` are dropped (SIDECAR only, refused by RGO-03); `REAPER_INSTANCE_ADDRESS`
   waits for its first user. Say so in the file header.
5. **`newTestContext(t) *AppContext`** (`service/harness_test.go`): in-memory storage closed by
   `t.Cleanup`, a `testutil.FakeClock` at a fixed instant (`2026-01-01T00:00:00Z`), an
   `enginetest.MetricsRegistry`, a `FakeConnectionFactory`, a `FakeClusterFacade` with `Real` =
   a real facade (`management.NewClusterFacade(ClusterFacadeConfig{DatacenterAvailability: ALL}, factory, storage.ClusterDao(), clock)`, `SetAsync` synchronous), and `TestConfig()`.
   `enginetest.TestConfig() *config.Config` ports `TestRepairConfiguration.defaultConfig()`:
   `EnableCrossOrigin=true`, `HangingRepairTimeoutMins=30`, `RepairIntensity=0.9`,
   `RepairParallelism=DATACENTER_AWARE`, `RepairRunThreadCount=15`, `ScheduleDaysBetween=1`,
   auto-scheduling disabled, `DatacenterAvailability=ALL`; start from what `config.Load` yields
   for an empty environment so every other field has its real default. Java's `segmentCount=200`
   and `storageType="memory"` have no Go field (the deprecated `segmentCount` isn't ported;
   storage is always SQLite): list both in a comment.
6. **`enginetest.MetricsRegistry`** implements `metrics.Registry`: records counter values and
   gauge funcs by name (`CounterValue(name) int64`, `GaugeValue(name) (float64, bool)`,
   `Names() []string` sorted).
7. **Rings.** `enginetest.ThreeNodeCluster()`, `ThreeNodeClusterWithIps()`,
   `ScyllaThreeNodeClusterWithIps()`, `SixNodeCluster()`… one func per Java static ring builder,
   same name in Go casing, returning `management.RangeToEndpoints` in the Java source's insertion
   order, plus `AddRangeToMap(m, start, end, hosts...)`. Also `ThreeNodesOneDC()` and
   `SixNodesTwoDCs()` endpoint-to-DC maps if the Java tests define them; copy tokens exactly.
8. **Storage fixtures** (`enginetest`, `t *testing.T` first, `t.Fatal` on error, return the stored
   value): `AddCluster(t, s, name string, seeds ...string) core.Cluster`,
   `AddRepairUnit(t, s, cluster core.Cluster, keyspace string, opts ...UnitOption) core.RepairUnit`,
   `AddRunWithSegments(t, s, unit core.RepairUnit, n int, tokens ...*big.Int) (core.RepairRun, []core.RepairSegment)`
   (`n` segments over consecutive token pairs; with no tokens, `n` equal ranges of `[0, 100n)`;
   check the DAO add-run-with-segments API in RGO-09/10's code). `UnitOption` funcs cover what the
   Java tests vary (tables, incremental, subrange incremental, nodes, datacenters, blacklisted
   tables, repair thread count, timeout).
9. **`storage.WithFaults(s *Storage, f Faults) *Storage`**: installs DAO wrappers on `s` (not a
   copy: `Storage` holds a mutex) and returns `s`.

   ```go
   type Faults struct {
       ClusterDao        func(ClusterDAO) ClusterDAO
       RepairUnitDao     func(RepairUnitDAO) RepairUnitDAO
       RepairRunDao      func(RepairRunDAO) RepairRunDAO
       RepairScheduleDao func(RepairScheduleDAO) RepairScheduleDAO
       RepairSegmentDao  func(RepairSegmentDAO) RepairSegmentDAO
   }
   ```

   Each accessor returns `f.X(real)` when set. A test overrides one method by embedding the
   interface in a small struct (the Java `spy` + `doReturn` idiom); document it in the README.
   Internal DAO-to-DAO calls (e.g. run DAO → segment DAO) keep using the real DAOs, as Java's
   spy on the facade's getter does.
10. **`testutil.Eventually(t, cond func() bool, timeout time.Duration, msgAndArgs ...any)`**: polls
    every 10 ms; `t.Fatalf` on timeout. Awaitility's `await().atMost(…).until(…)`.

## Review Focus

1. **Concurrent notifications:** `Notify` from 10 goroutines while the engine-side handler
   removes itself → no race, no panic; a removed handler isn't called. (Task 2.)
2. **Spy delegation:** a `FakeClusterFacade` with `Real` set and only `TokenRangeToEndpointFn`
   overridden returns the real `GetRangeToEndpointMap` from the fake proxy and the stubbed
   replicas. (Task 3.)
3. **Factory failure toggles:** `Fail("a")` then `ConnectAny([a, b])` returns b's proxy;
   `Heal("a")` returns a again; all failed → error. (Task 2.)
4. **`WithFaults`:** a wrapped `RepairSegmentDao` intercepts one method while others reach SQLite;
   the run DAO's internal segment calls are unaffected. (Task 4.)
5. **Clean teardown:** `newTestContext` in 50 parallel subtests leaks no goroutines past cleanup
   (storage closed; check `runtime.NumGoroutine` settles with `Eventually`). (Task 5.)

## File Structure

```
go/internal/testutil/eventually.go, eventually_test.go                 create
go/internal/testutil/enginetest/doc.go                                 create
go/internal/testutil/enginetest/proxy.go, proxy_test.go                create: FakeProxy
go/internal/testutil/enginetest/factory.go, factory_test.go            create: FakeConnectionFactory
go/internal/testutil/enginetest/facade.go, facade_test.go              create: FakeClusterFacade
go/internal/testutil/enginetest/metrics.go, rings.go, fixtures.go, config.go (+ tests)  create
go/internal/storage/faults.go, faults_test.go                          create; storage.go accessors modified
go/internal/service/context.go, context_test.go                        create
go/internal/service/harness_test.go                                    create: newTestContext
go/internal/service/repair_runner_example_test.go                      create: worked example
go/internal/testutil/README.md                                         create: Mockito cheat-sheet
```

---

### Task 1: `Eventually`, metrics registry, config, rings

- [ ] **Step 1: Write the failing tests:** `Eventually` passes when the condition turns true and
  fails (use a fake `testing.TB` recorder) on timeout; `MetricsRegistry` counters/gauges/names;
  `TestConfig` values from decision 5; each ring equals the Java builder's entries (spot-check
  tokens and replica order).
- [ ] **Step 2–4:** Run (build failure), implement decisions 5 (config only), 6, 7, 10, run (PASS).
- [ ] **Step 5: Commit.** `go/testutil: add Eventually, a recording metrics registry, test config and rings (RGO-20)`.

### Task 2: `FakeProxy` and `FakeConnectionFactory`

- [ ] **Step 1: Write the failing tests:** defaults (zero values, `GetHost` = host), a set `Fn`
  is used and recorded with args, `TriggerRepair` numbering and handler capture, `Notify`
  delivers `&progress`, message and the proxy, `RemoveRepairStatusHandler`; compile-time
  assertions for both interfaces; Review Focus 1 and 3.
- [ ] **Step 2–4:** Run, implement decisions 1–2, run under `-race`.
- [ ] **Step 5: Commit.** `go/testutil: add the fake management proxy and connection factory (RGO-20)`.

### Task 3: `ClusterFacade` interface and `FakeClusterFacade`

- [ ] **Step 1: Write the failing tests:** mock mode (zero values, calls recorded), spy mode
  (delegation), override wins; Review Focus 2; the two compile-time assertions.
- [ ] **Step 2–4:** Run, implement decision 3 (interface in `service/context.go`), run.
- [ ] **Step 5: Commit.** `go/testutil: add the ClusterFacade interface and its fake (RGO-20)`.

### Task 4: `storage.WithFaults` and fixtures

- [ ] **Step 1: Write the failing tests:** Review Focus 4; `AddCluster`/`AddRepairUnit`/
  `AddRunWithSegments` round-trip through the DAOs (tokens, segment count, states NOT_STARTED).
- [ ] **Step 2–4:** Run, implement decisions 8–9, run.
- [ ] **Step 5: Commit.** `go/storage: add WithFaults and engine test fixtures (RGO-20)`.

### Task 5: `AppContext`, `newTestContext`, worked example, README

- [ ] **Step 1: Write the failing tests:** `NewAppContext` (`IsRunning` true, a time-based
  instance id); `newTestContext` wiring (each field non-nil, storage usable, clock fixed);
  Review Focus 5.
- [ ] **Step 2: Worked example.** `repair_runner_example_test.go` ports
  `testGetRunningRepairRunIds` and `testGetRunningRepairRunIdsEmpty` as
  `TestRepairRunner_testGetRunningRepairRunIds{,Empty}` against a stub: declare, in that test
  file, `type runnerInfo interface{ GetClusterName() string; IsRunning() bool }`, a
  `fakeRunner` implementing it, and a test-local `getRunningRepairRunIDs(map[core.UUID]runnerInfo,
  cluster string) []core.UUID` stub so the test compiles and passes now. Top comment: RGO-25 deletes
  the stub and the local interface and points the test at the real
  `RepairRunner.getRunningRepairRunIds`. Add "Note from RGO-20" to `RGO-25` saying exactly that.
- [ ] **Step 3: Implement** decision 4 and `newTestContext`; run `go test -race ./internal/service/ ./internal/testutil/...`.
- [ ] **Step 4: README** (`internal/testutil/README.md`): Mockito → harness table:
  `mock(ICassandraManagementProxy)` → `NewFakeProxy`; `when(p.x()).thenReturn(v)` → `p.XFn = func…`;
  `verify(p, times(n)).x()` → `CallCount("X")`; `ArgumentCaptor` → `Calls("X")[i].Args`;
  `handler.handle(...)` from an `Answer` → `p.Notify`; `mock(ClusterFacade)` → `FakeClusterFacade{}`;
  `spy(clusterFacade)` → `FakeClusterFacade{Real: …}`; `spy(dao)` + `doReturn` →
  `storage.WithFaults`; Awaitility → `testutil.Eventually`; `AppContext` field injection →
  `newTestContext(t)` then set fields; `TestRepairConfiguration.defaultConfig()` →
  `enginetest.TestConfig()`. Explain the package split (why `enginetest`, why
  `newTestContext` is in-package).
- [ ] **Step 5: Commit.** `go/service: add AppContext, the engine test context and a worked example (RGO-20)`.

### Task 6: Final check

- [ ] **Step 1: Map the ticket.** Scope items 1–6, `WithFaults`, both acceptance criteria.
- [ ] **Step 2: Run the gate.** `cd go && make lint test build` exits 0 (the coverage gate counts
  `enginetest` as owned code: its tests must cover it).
- [ ] **Step 3: Report.** Status, head commit, deviations (decisions 3, 4 and the package split),
  judgment calls, notes for RGO-21–25. Do not merge or push.
