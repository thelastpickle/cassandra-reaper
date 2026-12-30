# Engine test harness

Java's engine tests run on Mockito, Awaitility and `AppContext` field injection. This harness
gives the Go ports the same short setups without a mocking library.

## Where things live

| Package | What | Why there |
|---|---|---|
| `internal/testutil` | `FakeClock`, `Eventually` | A leaf package: `storage`'s in-package tests import it, so it must not import `storage`, `management` or `service`. |
| `internal/testutil/enginetest` | `FakeProxy`, `FakeMetricsProxy`, `FakeConnectionFactory`, `FakeClusterFacade`, `MetricsRegistry`, rings, storage fixtures, `TestConfig`, `FixedNow` | Imports `storage` and `management`. Test support only: no production code imports it. |
| `internal/testutil/storagetest` | `TestClusterDAO`, `TestRepairUnitDAO`, `TestRepairRunDAO`, `TestRepairScheduleDAO`, `TestRepairSegmentDAO`: the DAO tests every storage backend runs | Exported, so that SQLite's and Cassandra's tests call them. |
| `internal/storage` (`faults.go`) | `WithFaults`, `Faults` | Wraps the DAO accessors of a real `Storage`. |
| `internal/service` (`harness_test.go`) | `newTestContext(t)`, `testFactory`, `testFacade`, `testClock`, `testMetrics` | In package `service`, so engine tests reach unexported code; `enginetest` can't import `service` without an import cycle. |

## Mockito and friends → harness

| Java | Go |
|---|---|
| `mock(ICassandraManagementProxy.class)` | `p := enginetest.NewFakeProxy("127.0.0.1")`, or `testFactory(t, ctx).Proxy("127.0.0.1")` so `ConnectAny` hands it out |
| `when(proxy.getTokens()).thenReturn(tokens)` | `p.GetTokensFn = func(context.Context) []*big.Int { return tokens }` |
| `when(...)` again while the engine runs | `p.Stub(func(p *enginetest.FakeProxy) { p.GetTokensFn = ... })` (holds the proxy's lock) |
| `thenThrow(e)` | the `Fn` returns the error (methods whose Java signature throws return `error`) |
| `verify(proxy, times(n)).cancelAllRepairs()` | `p.CallCount("CancelAllRepairs") == n` |
| `ArgumentCaptor` | `p.Calls("TriggerRepair")[i].Args` (every argument after `ctx`, in order) |
| `handler.handle(repairNo, Optional.of(status), Optional.of(progress), msg, proxy)` from an `Answer` on `triggerRepair` | `p.Notify(repairNo, management.ProgressEventComplete, msg)`; `p.Handler(repairNo)` returns the captured handler |
| `MetricsProxy` mocking | `p.MetricsProxyFn = func(core.Node) management.MetricsProxy { return &enginetest.FakeMetricsProxy{...} }` |
| connection factory mock, `connectAny` throwing | `f := enginetest.NewFakeConnectionFactory()`; `f.Fail("127.0.0.2")`, `f.Heal(...)`; nodes are tried in the given order |
| `mock(ClusterFacade.class)` | `&enginetest.FakeClusterFacade{}`: unset methods answer zero values |
| `spy(ClusterFacade.create(context))` + `doReturn(x).when(facade).tokenRangeToEndpoint(...)` | `&enginetest.FakeClusterFacade{Real: realFacade}` + `TokenRangeToEndpointFn = ...` (`newTestContext` already wires one) |
| `spy(storage.getRepairSegmentDao())` + `doReturn/doThrow` | `storage.WithFaults(s, storage.Faults{RepairSegmentDao: func(real storage.RepairSegmentDAO) storage.RepairSegmentDAO { return lostLWT{real} }})` where `type lostLWT struct{ storage.RepairSegmentDAO }` defines only the overridden method |
| `await().atMost(…).until(cond)` | `testutil.Eventually(t, cond, timeout, "what we waited for")` |
| `DateTimeUtils.setCurrentMillisFixed(t)` | `testClock(t, ctx).Set(t)`; `Advance(d)` moves it |
| `new AppContext()` + `context.storage = …; context.config = …` | `ctx := newTestContext(t)`, then replace any field |
| `TestRepairConfiguration.defaultConfig()` | `enginetest.TestConfig()` |
| `new MetricRegistry()` read back | `testMetrics(t, ctx).CounterValue(name)`, `GaugeValue(name)`, `Names()` |
| `RepairRunnerTest.threeNodeCluster()` etc. | `enginetest.ThreeNodeCluster()`, `ThreeNodeClusterWithIps()`, `ScyllaThreeNodeClusterWithIps()`, `SixNodeCluster()`, `FourNodeClusterAfterBootstrap()`, `TwoNodeClusterAfterBootstrap()`, `AddRangeToMap`, `ThreeNodeClusterEndpoint()`, `SixNodeClusterEndpoint()` |
| cluster/unit/run setup by hand | `enginetest.AddCluster`, `AddRepairUnit` (+ `Unit…` options), `AddRunWithSegments` |

## Things that differ from Mockito

- **Spies don't intercept self-calls.** `FakeClusterFacade{Real: …}` routes the engine's calls,
  but the real facade's calls to its own methods stay inside it: stubbing
  `GetRangeToEndpointMapFn` doesn't change `Real.TokenRangeToEndpoint`. Stub the method the engine
  calls, or the `FakeProxy` behind the real facade.
- **`WithFaults` wraps accessors only.** DAO-to-DAO calls inside `storage` (the run DAO writing
  segments) use the real DAOs, as a Java spy on the facade getter does.
- **Cluster-state writes are synchronous** in `newTestContext` (`ClusterFacade.SetAsync`), so tests
  can read the cluster right after a connect; Java needs Awaitility there.
- **Set `Fn` fields before use**, or through `Stub` while goroutines are running: `-race` checks it.
