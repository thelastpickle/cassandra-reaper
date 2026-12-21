# Java request-body captures

> **Frozen fixture.** It was generated from the Java Reaper, which this branch no longer contains. The generator and the steps below live in the history of the `master` branch; Go tests read the data as it is.

`CaptureRepairRequests.java` calls Java's real `HttpCassandraManagementProxy.triggerRepair` against
a local `com.sun.net.httpserver.HttpServer` that records each `PUT /api/v2/repairs` body, and
writes them to `../put_repair_v2_<case>.json`. `repair_test.go`'s `TestTriggerRepair_javaBodies`
checks that Go sends JSON-equal bodies for the same calls.

Captured on 2026-12-14 with `cassandra-reaper-5.2.0-SNAPSHOT.jar` (built from this repository)
and OpenJDK 17. To re-capture, build the jar (`mvn -pl src/server package -DskipTests`), then
from this directory:

```
java -cp ../../../../../../src/server/target/cassandra-reaper-5.2.0-SNAPSHOT.jar CaptureRepairRequests.java ..
```

| Case | Parallelism | Tables | Repair type | Tokens | Threads |
|---|---|---|---|---|---|
| `subrange_full` | PARALLEL | `[t1, t2]` | SUBRANGE_FULL | `(-10, 10]`, `(100, 200]` | 1 (datacenters `[dc1]`, not sent) |
| `incremental` | SEQUENTIAL | `[t1]` | INCREMENTAL | `(-10, 10]`, `(100, 200]` (not sent) | 2 |
| `subrange_incremental` | DATACENTER_AWARE | `[t1]` | SUBRANGE_INCREMENTAL | `(-10, 10]` | 4 |
| `no_tables` | PARALLEL | `[]` | SUBRANGE_FULL | `(-10, 10]` | 1 |
| `token_overflow` | PARALLEL | `[t1]` | SUBRANGE_FULL | `(2^63 + 5, 2^64 - 1]` | 1 (pins `BigInteger.longValue()` truncation) |

Keyspace is `ks` in every case.

## Metrics parse captures (RGO-17)

`CaptureMetricsParse.java` builds Java's real `HttpMetricsProxy` (node `127.0.0.1`, cluster `test`)
and writes what `parsePrometheusMetrics` returns as
`../metrics_java_parse_<input>_<prefix>.json`: an array of `{metricType, metricScope, metricName,
metricAttribute, value}` in result order. Java's builder writes a missing scope as `" "`.
`metrics_test.go`'s `TestParsePrometheusMetrics_javaGolden` checks that Go parses each input the
same way.

| Input | Prefixes (keyspace) |
|---|---|
| `../metrics_pending_tasks.txt` | `thread_pools_pending_tasks`, `thread_pools` |
| `../metrics_percent_repaired.txt` | `table_percent_repaired` (`reaper_test`) |
| `src/server/src/test/resources/metric-samples/prom-metrics.txt` | `thread_pools`, `thread_pools_pending_tasks`, `dropped_message`, `client_request_latency` |
| `../metrics_edge_cases.txt` | `thread_pools`, `table_percent_repaired` (`ks`) |

Captured on 2026-12-14 with the same jar and JDK. To re-capture, from this directory:

```
java -cp ../../../../../../src/server/target/cassandra-reaper-5.2.0-SNAPSHOT.jar CaptureMetricsParse.java .. ../../../../../../src/server/src/test/resources/metric-samples/prom-metrics.txt
```
