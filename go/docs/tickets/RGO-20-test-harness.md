# RGO-20: Fake management proxy and engine test harness

**Estimate:** 1.5d · **Depends on:** RGO-11, RGO-19 · **Spec:** Verification → "against a fake Management API proxy"

## Why
The Java engine tests run on Mockito: mocked `ICassandraManagementProxy`, mocked
`ClusterFacade`, `AppContext` field injection. Porting ~15k lines of tests needs a Go equivalent
that makes those setups just as short. Building it once, before the engine tickets, keeps
them within their estimates.

## Scope
`internal/testutil`:
1. `FakeProxy` implements the Go `ICassandraManagementProxy` (RGO-15). Every method returns a
   configurable value or func. Calls are recorded (`Calls("TriggerRepair")`), and
   `TriggerRepair` captures the `RepairStatusHandler` so tests can push notifications, the way
   Java tests call `handler.handle(...)` from a Mockito `Answer`.
2. `FakeConnectionFactory` returns `FakeProxy` per host, and can be set to fail for chosen hosts.
3. `AppContext` equivalent: the Go struct the engine uses in place of Java's `AppContext`
   (`config`, `storage`, `repairManager`, `schedulingManager`, `managementConnectionFactory`,
   metrics registry, clock). Define the real type in `internal/service/context.go` here, since
   the engine tickets all need it, plus a `NewTestContext(t)` builder that wires in-memory SQLite
   storage, a fake clock, a fresh metrics registry, and test config (port
   `service/TestRepairConfiguration.java` defaults).
4. Fixture helpers that mirror common Java test setups: `AddCluster`, `AddRepairUnit`,
   `AddRunWithSegments(n, tokens...)`, ring definitions (3 nodes × 1 DC, 6 nodes × 2 DCs, with
   tokens copied from the Java tests).
5. `Eventually(t, cond, timeout)` to replace Awaitility.
6. A cheat-sheet in `internal/testutil/README.md` mapping Mockito idioms (`when(...).thenReturn`,
   `verify(..., times(n))`, `ArgumentCaptor`, `Mockito.spy` on DAOs) to harness calls.

Some Java tests spy or mock DAOs to inject failures, e.g. the "LostRetireLwt" cases. Provide
`storage.WithFaults(storage, hooks)`, a wrapper that intercepts chosen DAO methods.

## Acceptance criteria
- One Java test (`RepairRunnerTest.testGetRunningRepairRunIds`, the smallest) is rewritten with
  the harness as a worked example. It compiles now, against a stub, and runs once RGO-25 lands.
- The harness has its own unit tests.

## Note from RGO-18

- The fake factory implements `management.ConnectionFactory` (`ConnectAny`,
  `GetAccessibleDatacenters`, `GetHostConnectionCounters`); build its counters with
  `management.NewHostConnectionCounters(nil)` (nil registry: no metric) or `metrics.NewNoop()`.
- Fake proxies implement `management.MetricsProxyProvider` when a test needs metrics (Heart,
  percent repaired); `ClusterFacade` type-asserts to it as Java checks `instanceof`.
- `httpproxy.Factory` keeps `shuffle` and `connect` as unexported fields for its own tests; the
  harness should not need them.

## Note from RGO-19
- `management.NewClusterFacade(cfg, factory, clusterDAO, clock)` takes a
  `management.Clock` (`Now() time.Time`); `testutil.FakeClock` satisfies it. Its 60 s caches read
  that clock, so engine tests can expire them by advancing it, or call `ClearCaches()`.
- Cluster state updates (`markClusterActive`/`markClusterUnreachable`) run on a background serial
  worker. Inside the package, tests set `f.async = func(fn func()) { fn() }`; the harness, outside
  it, gets asynchronous `UpdateCluster` calls. If engine tests assert on cluster state, add an
  exported option for a synchronous runner (not added yet: no caller).
- Engine code should depend on a consumer-side interface listing the exported `ClusterFacade`
  methods it calls, so tests can stub them as Java spies `ClusterFacade`. The package-internal
  `scriptedProxy` (`internal/management/fake_proxy_test.go`) and `fakeFactory`
  (`cluster_facade_test.go`) show the minimum a fake proxy and factory need; they are test-only
  and not importable.
