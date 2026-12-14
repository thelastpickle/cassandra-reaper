# Java request-body captures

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
