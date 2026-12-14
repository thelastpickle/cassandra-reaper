# RGO-19: ClusterFacade

**Estimate:** 2d · **Depends on:** RGO-11, RGO-18 · **Spec:** Architecture → Repair engine ("the `ClusterFacade` logic they depend on")

## Scope
`internal/management/cluster_facade.go`, porting `management/ClusterFacade.java` (990 lines)
**minus** the JMX, snapshot, compaction-trigger, tpstats, dropped, latency, and diag parts.

Keep, with the same logic:
- `create(context)`, `clearCaches()` and the caches inside (check the Caffeine/Guava cache
  configs: expiry, max size, keys). Use a small hand-written TTL cache. Do not add a dependency.
- `connectToManagementMechanism`, `connect(cluster[, endpoints])`, `connect(node[, endpoints])`.
  These pick the endpoints from cluster seed hosts or the known live nodes, using
  `enableDynamicSeedList`.
- `getClusterName(cluster|node)`, `getPartitioner`, `getLiveNodes(cluster[, endpoints])`,
  `getNodesStatus`, `getCassandraVersion(cluster[, endpoints])`, `getTokens`,
  `getRangeToEndpointMap(cluster, keyspace)`, `getTablesForKeyspace`, `listTablesByKeyspace`,
  `getKeyspaces`, `getEndpointToHostId`
- `tokenRangeToEndpoint(cluster, keyspace, segment)`: replica lookup for a segment, including the
  multi-range rules.
- `getRangesForLocalEndpoint`, `getDatacenter(cluster, endpoint)`, `getDatacenter(node)`,
  `getLocalEndpoint(node)`, `getTokensByNode(cluster)`
- `listActiveCompactions(node)` / `listCompactionStatsDirect(node)`, **only if** the engine
  needs them. RepairRunner's `getNodeMetrics` reads pending compactions. Trace what it calls, and
  keep only that path.
- `nodeIsDirectlyAccessible(nodeDc, node)`: the `LOCAL` datacenter-availability rule.
- `collectPercentRepairedMetrics(node, keyspace)` → metrics proxy (RGO-17), used by Heart.
- `parseCompactionStats(json)` if a kept path uses it.

Map Java's checked exceptions (`ReaperException`, `InterruptedException`) to Go errors, with
`context.Context` cancellation standing in for interrupts.

## Tests
Port `src/server/src/test/java/io/cassandrareaper/management/ClusterFacadeTest.java`. Skip the
cases that cover dropped features, with `t.Skip("dropped: ...")`.

## Acceptance criteria
- Ported cases pass.
- The PR lists every public Java method with "ported", or "dropped (reason)".

## Note from RGO-13
The generated Management API client (`internal/management/mgmtapi`) keeps `getCompactions`,
although RGO-13's ticket listed it as droppable: `RepairRunner.getNodeMetrics` needs
`listActiveCompactions` (→ `listCompactionStatsDirect` → `CompactionProxy.listActiveCompactions`
→ `proxy.getCompactions()`). Keep that path when porting.

## Note from RGO-15
`CassandraManagementProxy.GetRangeToEndpointMap` returns `management.RangeToEndpoints`, a slice
in the Management API's response order, instead of Java's `Map<List<String>, List<String>>`
(a `HashMap`, whose iteration order is not the response order). `GetTablesForKeyspace` returns a
slice sorted by name instead of a `Set`. Any caller whose output depends on iteration order
(`tokenRangeToEndpoint`, `getRangesForLocalEndpoint`, `getTokensByNode`, ...) must say how it
orders.

## Note from RGO-17
`collectPercentRepairedMetrics(node, keyspace)` connects to the node, then calls
`CollectPercentRepairedMetrics(ctx, keyspace)` on that host's `management.MetricsProxy`
(`httpproxy.NewMetricsProxy(host, node, cfg)`, from the RGO-18 factory). It returns one
`management.GenericMetric` (an alias of `core.GenericMetric`) per table of the keyspace, with the
table name in `MetricScope` (`""` when the label is missing; Java's builder writes `" "`) and the
percent in `Value`. Errors come back unwrapped, as Java's `IOException`.

## Note from RGO-18

- `ClusterFacade` takes a `management.ConnectionFactory` (`internal/management/factory.go`; Java
  `IManagementConnectionFactory`): `ConnectAny(ctx, nodes)`, `GetAccessibleDatacenters()` (a
  sorted copy, not Java's live set) and `GetHostConnectionCounters()`. The production value is
  `httpproxy.NewFactory(ctx, cfg.HTTPManagement, reg)`.
- `collectPercentRepairedMetrics`: Java's `MetricsProxy.create(proxy, node)` is a type assertion
  of the connected proxy to `management.MetricsProxyProvider`, then
  `.MetricsProxy(node).CollectPercentRepairedMetrics(ctx, keyspace)`. `*httpproxy.Proxy`
  implements it with the factory's metrics config (port, TLS, client).
- `ConnectAny` errors: `no hosts provided to connectAny` (empty input), `no host could be
  reached through HTTP`, or `ctx.Err()` when the context ends.
- Counters only go below 0 when a proxy cannot be built (TLS store errors): a host whose proxy
  builds but does not answer counts +1 then -1 per attempt, exactly as in Java.
