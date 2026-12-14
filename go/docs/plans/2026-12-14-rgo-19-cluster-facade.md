# RGO-19 ClusterFacade Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port the kept `ClusterFacade` (with the `EndpointSnitchInfoProxy`, `StorageServiceProxy`
and `CompactionProxy` helpers it calls) so the engine and API get cluster topology, schema,
replicas, compactions and percent-repaired metrics with Java's caching and branch logic.

**Architecture:**
- `internal/management/ttl_cache.go`: a small generic expire-after-write cache with per-key
  single-flight loading (Guava `Cache.get(key, loader)`).
- `internal/management/snitch.go`: `EndpointSnitchInfo` (Java `EndpointSnitchInfoProxy`, its static
  never-expiring cache made an instance the facade owns and shares).
- `internal/management/cluster_facade.go`: `ClusterFacade` and its methods.
- `internal/core/compaction.go`: `Compaction`, `CompactionStats`.

**Tech Stack:** Go 1.26 stdlib; `internal/core`, `internal/storage` (`ClusterDAO`),
`internal/config`, `internal/management` (RGO-15–18).

**Spec:** `go/docs/tickets/RGO-19-cluster-facade.md` (read its notes from RGO-13, RGO-15, RGO-17 and
RGO-18); README porting rules 1–4.

Java sources (`src/server/src/main/java/io/cassandrareaper/`):
`management/ClusterFacade.java` (all), `management/EndpointSnitchInfoProxy.java`,
`management/StorageServiceProxy.java`, `management/CompactionProxy.java` (`listActiveCompactions`,
`getPendingCompactions`; `forceCompaction` is dropped), `core/Compaction.java`,
`core/CompactionStats.java`, `ReaperApplicationConfiguration.getClusterTimeoutInDays` (default 7,
no env var in the image).

Java tests: `src/server/src/test/java/io/cassandrareaper/management/ClusterFacadeTest.java`
(15 `@Test`s).

Existing Go code (verify against the merged code): `management.CassandraManagementProxy`,
`management.RangeToEndpoints`/`RangeEndpoints{Range, Endpoints []string}` (response order),
`management.ConnectionFactory` (`ConnectAny(ctx, []core.Node)`, `GetAccessibleDatacenters()
[]string`), `management.MetricsProxyProvider`, `management.MetricsProxy`
(`CollectPercentRepairedMetrics`), `management.GenericMetric`; `core.Cluster{Name, Partitioner,
SeedHosts, State, LastContact}` (`LastContact` is 00:00 UTC of the date), `core.Node{ClusterName,
Hostname}`, `core.Segment{TokenRanges}`, `core.RingRange.Encloses`, `core.Table`;
`storage.ClusterDAO.UpdateCluster(ctx, c) (bool, error)`; `config.DatacenterAvailability`
(`ALL`, `LOCAL`, `EACH`, `SIDECAR`; RGO-03 refuses `EACH` and `SIDECAR` at startup);
`testutil.Clock`/`FakeClock`.

## Global Constraints

- **Branch.** `rgo-19-cluster-facade`, already created from `go-rewrite`, with this plan
  committed. Commit per task: `go/management: ... (RGO-19)` (`go/core:` for core types), each
  ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Translation.** `ClusterFacade` is engine-facing: keep Java's method names in Go casing,
  branches in order, log texts and levels. `// Java: ClusterFacade.<method>` above each port.
  `cluster_facade.go`'s header lists every public Java method as **ported** or **dropped
  (reason)** (the ticket's acceptance criterion).
- **Context.** Every method that can reach a node takes `ctx` first.
- No new dependencies.

## Decisions (builder's calls)

1. **Construction and state.**

   ```go
   type ClusterFacadeConfig struct {
       DatacenterAvailability config.DatacenterAvailability
       ClusterTimeoutInDays   int // Java default 7
   }
   // Clock is the injected time source (storage.Clock's precedent); testutil.FakeClock satisfies it.
   type Clock interface{ Now() time.Time }
   func NewClusterFacade(cfg ClusterFacadeConfig, factory ConnectionFactory, clusters storage.ClusterDAO, clock Clock) *ClusterFacade
   func (f *ClusterFacade) ClearCaches()
   func (f *ClusterFacade) SnitchInfo() *EndpointSnitchInfo
   ```

   `clock` nil means the wall clock. Non-test code never imports `internal/testutil`.
   Java's caches are static and `ClusterFacade.create(context)` is called everywhere; Go builds one
   facade at wiring (RGO-43) and shares it, so the caches are instance fields.
   The engine tests (RGO-20 onward) stub facade methods the way Java's tests `Mockito.spy`/`mock`
   `ClusterFacade`; RGO-20 defines the consumer-side interface. Keep every method on the
   pointer receiver and exported, so that interface can list them.
   The three TTL caches use 60 s expire-after-write, keyed by `(cluster.Name, string)` (Java's
   `Cluster.equals` is by name). Java reads TTL overrides from JVM system properties
   (`io.cassandrareaper.management.*_ttl_seconds`); Go has none: constants, recorded as a
   deviation.
2. **`ttlCache[K comparable, V any]`**: `get(key K, load func() (V, error)) (V, error)`; concurrent
   gets of a missing key run `load` once and share its result (Guava); errors are not cached;
   `invalidateAll()`. Time from the injected clock.
3. **Sidecar.** `SIDECAR` (and `EACH`) never reach the facade (RGO-03). Drop
   `enforceLocalNodeForSidecar`'s replacement branch, `getRangesForLocalEndpoint` (sidecar-only:
   `checkArgument(isInSidecarMode)`), and the `SIDECAR` disjunct of `nodeIsDirectlyAccessible`,
   each with `// dropped: SIDECAR is refused at startup (RGO-03)`. Keep the `EACH` disjunct in
   `nodeIsDirectlyAccessible` (pure function; the Java test covers it). `connectToManagementMechanism`
   is ported without the `checkArgument`.
4. **Distributed branch of `listActiveCompactions`.** When the node isn't directly accessible,
   Java casts storage to `IDistributedStorage`, which a SQLite store is not (it throws
   `ClassCastException`). Go: `// dropped: distributed-only`, return an error
   `node %s in DC %s is not accessible through the management API`. `parseCompactionStats` exists
   only for that branch: dropped; its three Java tests skip with that reason.
5. **Errors from Java's unchecked paths.**
   - `EndpointSnitchInfo.GetDataCenter(ctx, proxy, host)`: never-expiring cache by host. The HTTP
     proxy returns `""` for an unknown host; Guava's loader returning `null` throws
     `InvalidCacheLoadException`. Go: return error `CacheLoader returned null for key <host>.` and
     cache nothing. A loader error is returned wrapped (Java `IllegalArgumentException(ex)`).
   - `getRangeToEndpointMap`: a loader error → error (Java `ReaperException(ex)`). Java's
     `AssertionError` branch is a JMX artefact; a Go panic in the loader is **not** recovered.
     `getRangeToEndpointMapArgumentExceptionTest` becomes: the proxy's `GetRangeToEndpointMap`
     returns an error → the facade returns an error.
6. **Ordering** (Note from RGO-15):
   - `maybeCleanupEndpointFromScylla(RangeToEndpoints) RangeToEndpoints`: keeps input order for
     regular entries and appends the merged `[firstToken, lastToken]` entry last.
   - `tokenRangeToEndpoint` iterates entries in response order. Ring entries don't overlap, so the
     enclosing entry is unique and order can't change the result. Replica-set comparison is
     set-based, as Java's `HashSet` equality. Returns the first range's replicas in response order.
   - `getTokensByNode(ctx, cluster) (map[string][]string, error)`: Java groups a `HashMap`'s
     entries, so each node's token list is in hash order (deterministic in Java, not meaningful).
     Go sorts each list numerically ascending (`big.Int`). **This is visible in the node-tokens
     JSON (RGO-38)**: add a "Note from RGO-19" to `RGO-38-api-cluster.md` saying the order differs
     from Java and the contract suite must compare it as a set, and list it in the report as a
     user-visible difference for the user to confirm. A nil map from `GetTokenToEndpointMap`
     (endpoint states unreadable; Java NPEs in the stream) returns an error. Java's only caller is
     `NodeStatsResource` line 185 (`GET /node/tokens/...`).
   - `getTablesForKeyspace` returns RGO-15's sorted slice.
7. **`Async.markClusterActive` / `markClusterUnreachable`**: a facade-owned serial worker (one
   goroutine, unbounded FIFO; Java's single-thread executor) runs `UpdateCluster` with
   `context.Background()`; failures log at Warn. Tests set `f.async = func(fn func()) { fn() }`.
   "Today" is the local date of `clock.Now()` expressed as core's 00:00-UTC date
   (`LocalDate.now()` uses the system zone). Both functions return the bool Java returns; keep
   them testable.
8. **`listActiveCompactions(ctx, node)`**: `nodeDc := getDatacenter(ctx, cluster, node.Hostname)`
   (needs the node's cluster: take `cluster core.Cluster` as a parameter, since `core.Node` has no
   `Cluster`), then `nodeIsDirectlyAccessible` → `listCompactionStatsDirect`:
   `PendingCompactions` = `GetPendingCompactions` or `-1` with Warn `Could not fetch pending
   compactions from` on error (Java `CompactionProxy.getPendingCompactions`);
   `ActiveCompactions` from `GetCompactions` maps (`compactionId`, `keyspace`, `columnfamily`,
   `completed`→int64, `total`→int64, `unit`, `taskType`); a non-numeric `completed`/`total`
   returns an error (Java `NumberFormatException`). The `InstrumentedExecutorService`
   `CompactionProxy` metric only wraps the dropped `forceCompaction`: not ported.
   `core.CompactionStats{PendingCompactions *int; ActiveCompactions []Compaction}` (nil = Java
   `Optional.empty()`), `core.Compaction{ID, Keyspace, Table string; Progress, Total int64;
   Unit, Type string}`; copy Java's JSON property names as struct tags for RGO-37.
9. **`collectPercentRepairedMetrics(ctx, node, keyspace)`**: `connect(node)` then type-assert to
   `MetricsProxyProvider` (Java `MetricsProxy.create`'s `instanceof`; a proxy that isn't one →
   error `Unknown ICassandraManagementProxy implementation`); errors logged Error `Failed
   collecting metrics for host` and returned wrapped. `collectGenericMetrics`, tpstats, dropped,
   latency, snapshots: dropped (header).
10. **Method set** (Go names; `cluster core.Cluster`, `node core.Node`, `endpoints []string`):
    `ConnectToManagementMechanism`, `Connect(ctx, cluster)`, `ConnectEndpoints(ctx, cluster,
    endpoints)`, `ConnectNode(ctx, node)`, `ConnectNodeEndpoints(ctx, node, endpoints)`,
    `GetClusterName(ctx, cluster, endpoints)`, `GetClusterNameForNode(ctx, node)`,
    `GetPartitioner`, `GetLiveNodes(ctx, cluster)`, `GetLiveNodesEndpoints`, `GetNodesStatus`,
    `GetCassandraVersion(ctx, cluster)`, `GetCassandraVersionEndpoints`, `GetTokens`,
    `GetRangeToEndpointMap`, `GetTablesForKeyspace`, `ListTablesByKeyspace`, `GetKeyspaces`,
    `GetEndpointToHostID`, `TokenRangeToEndpoint(ctx, cluster, keyspace, segment) []string`,
    `GetDatacenter(ctx, cluster, endpoint)`, `GetDatacenterForNode(ctx, node)`,
    `GetLocalEndpoint(ctx, node)`, `GetTokensByNode`, `ListActiveCompactions(ctx, cluster, node)`,
    `ListCompactionStatsDirect(ctx, node)`, `NodeIsDirectlyAccessible(nodeDc, node string) bool`,
    `CollectPercentRepairedMetrics(ctx, node, keyspace)`. Java overloads become the suffixed
    names above. `connectImpl(cluster, …)` builds nodes as `core.Node{ClusterName: cluster.Name,
    Hostname: h}` and marks active/unreachable as Java; the node variant replaces the hostname.
    `getCassandraVersion` caches under `(cluster, proxy.GetHost())` and looks up each endpoint
    first, as Java.

## Review Focus

1. **Cache behavior:** a second call within 60 s doesn't reach the proxy; after 60 s on the fake
   clock it does; `ClearCaches` forces a reload; an error is not cached; 20 concurrent cold
   calls run the loader once. (Task 1.)
2. **Coalesced segments:** a segment of three ranges where one straddles two ring entries →
   `[]`; ranges in the same entry → its replicas; replica sets equal as sets but in different
   order → treated as equal. (Task 3.)
3. **Cluster state marking:** `ACTIVE` with last contact 8 days ago and an unreachable seed →
   one `UpdateCluster` to `UNREACHABLE`; `UNKNOWN` never marked active; `ACTIVE` contacted today
   → no write. (Task 3.)
4. **Datacenter lookup:** unknown host → error, not cached; known host → one proxy call total
   across facade calls. (Task 2.)
5. **Compactions:** `GetPendingCompactions` error → `-1` with stats still returned; malformed
   `completed` → error; `LOCAL` availability with an inaccessible DC → the dropped-branch error.
   (Task 3.)

## File Structure

```
go/internal/core/compaction.go, compaction_test.go              create
go/internal/management/ttl_cache.go, ttl_cache_test.go          create
go/internal/management/snitch.go, snitch_test.go                create
go/internal/management/cluster_facade.go, cluster_facade_test.go create
go/docs/tickets/RGO-38-api-cluster.md                           modify: "Note from RGO-19"
go/docs/tickets/RGO-20-test-harness.md                          modify: "Note from RGO-19" if the harness needs facade hooks
```

---

### Task 1: TTL cache and core compaction types

- [ ] **Step 1: Write the failing tests:** Review Focus 1 against `ttlCache` with a fake clock;
  `core.Compaction`/`CompactionStats` JSON names.
- [ ] **Step 2: Run them.** `cd go && go test -race ./internal/management/ ./internal/core/` → build failure.
- [ ] **Step 3: Implement** decision 2 and decision 8's types.
- [ ] **Step 4: Run them.** PASS.
- [ ] **Step 5: Commit.** `go/management: add a TTL cache and compaction types for ClusterFacade (RGO-19)`.

### Task 2: `EndpointSnitchInfo` and `getTokensByNode` helper

- [ ] **Step 1: Write the failing tests:** Review Focus 4; `GetDataCenter(ctx, proxy)` uses
  `GetUntranslatedHost`; tokens-by-node grouping and numeric sort (`-5`, `10`, `2` → `-5, 2, 10`).
- [ ] **Step 2–4:** Run (fail), implement `snitch.go` (decision 5) and the grouping helper, run (pass).
- [ ] **Step 5: Commit.** `go/management: port EndpointSnitchInfoProxy and StorageServiceProxy (RGO-19)`.

### Task 3: `ClusterFacade`

**Interfaces:** Consumes Tasks 1–2. Produces decision 1 and 10's API.

- [ ] **Step 1: Write the failing tests** (`cluster_facade_test.go`, with a fake
  `ConnectionFactory` and a scripted fake `CassandraManagementProxy` in the test file; RGO-20
  builds the shared fake later): every `ClusterFacadeTest` `@Test` as
  `TestClusterFacade_<javaName>` (`nodeIsAccessibleThroughJmxSidecarTest` →
  `t.Skip("dropped: SIDECAR is refused at startup (RGO-03)")`; `parseListCompactionTest`,
  `parseCompactionStatsTest`, `parseCompactionStatsErrorTest`, `parseEmptyCompactionStats` →
  `t.Skip("dropped: distributed-only")`); then Review Focus 2, 3, 5; one test per remaining
  ported method asserting it connects to the right endpoints (seed hosts, given endpoints, the
  node) and returns the proxy's value.
- [ ] **Step 2: Run them.** Build failure.
- [ ] **Step 3: Implement `cluster_facade.go`** per decisions 1, 3–10, header listing every
  public Java method.
- [ ] **Step 4: Run them.** `cd go && go test -race ./internal/management/... -v`. PASS.
- [ ] **Step 5:** RGO-38 note (decision 6).
- [ ] **Step 6: Commit.** `go/management: port ClusterFacade (RGO-19)`.

### Task 4: Final check

- [ ] **Step 1: Map the ticket.** Every "Keep" bullet maps to a test or a recorded drop.
- [ ] **Step 2: Run the gate.** `cd go && make lint test build` exits 0.
- [ ] **Step 3: Report.** Status, head commit, deviations (decisions 1, 3, 4, 5, 6 and anything
  new), judgment calls, the ported/dropped method list, notes for RGO-20 (fake factory/proxy
  needs) and RGO-26 (`SnitchInfo()` for `EndpointSnitchInfoProxy.create(coordinator)`,
  `ListActiveCompactions` takes the cluster). Do not merge or push.
