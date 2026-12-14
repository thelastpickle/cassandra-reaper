# RGO-15 HTTP Management Proxy: Topology and Schema Operations Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The Go management-proxy interface (minus repair triggering, which RGO-16 adds) and the
HTTP implementation of its topology and schema reads, matching Java's results and error handling,
pinned by tests on payloads recorded from a real Management API.

**Architecture:**
- `internal/management/proxy.go`: `CassandraManagementProxy`, the Go `ICassandraManagementProxy`
  with the kept read methods, plus `VersionCompare`.
- `internal/api/view/nodes_status.go`: `NodesStatus` and its HTTP constructor (a leaf package;
  RGO-37 owns the rest of `view` and must reuse this type).
- `internal/management/httpproxy/proxy.go`: `Proxy`, built on RGO-13's `mgmtapi.APIClient`, with a
  `MetricsSource` interface for pending compactions so RGO-17 can land separately.

**Tech Stack:** Go 1.26 stdlib, `internal/management/mgmtapi` (RGO-13), `internal/core`. Docker
for one-off payload recording.

**Spec:** `go/docs/tickets/RGO-15-http-proxy-read-ops.md`; README porting rule 2 (fresh Go,
same edge behavior).

Java sources:
- `src/server/src/main/java/io/cassandrareaper/management/ICassandraManagementProxy.java`
- `src/server/src/main/java/io/cassandrareaper/management/http/HttpCassandraManagementProxy.java`
  (`getHost` … `getUntranslatedHost`, `isCoordinatorNode`)
- `src/server/src/main/java/io/cassandrareaper/resources/view/NodesStatus.java` (HTTP constructor
  `NodesStatus(String, EndpointStates)` and `processEndpointStates`; the gossip-string parsing is
  JMX-only and dropped)

Java tests: `src/server/src/test/java/io/cassandrareaper/management/http/HttpCassandraManagementProxyTest.java`
— the cases for this ticket's methods: `testGetKeyspaces`, `testGetTablesForKeyspace`,
`testCancelAllRepairs`, `testGetCompactions`, `testGetNodesStatus`, `testListTablesByKeyspace`,
`testListTablesByKeyspacePartialFailure`, `testListTablesByKeyspaceFailure`, `testGetPartitioner`,
`testGetPartitionerNoEntity`, `testGetPartitionerException`, `testGetTokens`,
`getEndpointToHostId`, `testGetLocalEndpoint`, `testGetUntranslatedHost`, `testGetDatacenter`,
`testGetTokenToEndpointMap`, `testGetEndpointToHostId`, `testGetPendingCompactions`,
`testGetPendingCompactionsNotFound`, `testGetPendingCompactionsFail`. The snapshot, repair,
notification and SSL cases belong to dropped features, RGO-16 or RGO-14/18.
`src/server/src/test/java/io/cassandrareaper/resources/view/NodesStatusHttpTest.java` (all cases).

Existing Go code: `mgmtapi.NewClient(baseURL string, hc *http.Client) (*mgmtapi.APIClient, error)`
and `client.DefaultAPI.<Op>(ctx)…Execute()` (RGO-13; read `go/internal/management/mgmtapi`);
`core.Table`/`core.NewTable` (empty strategy → `"UNKNOWN"`), `core.Node`, tokens as `*big.Int`.
RGO-13 facts: `mgmtapi/gen/overrides.json` corrects spec types that differ from the wire
(`MediaType.wildcard*` booleans, `StatusChange.change_time` string); the generated models reject
unknown response fields, and so does Java's client 0.1.104 (`validateJsonElement` throws
"… is not defined in the `EndpointStates` properties"), so strictness is parity.

## Global Constraints

- **Branch.** `rgo-15-http-proxy-read-ops`, already created from `go-rewrite`, with this plan
  committed. Commit per task: `go/management: ... (RGO-15)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Markers.** `// Java: HttpCassandraManagementProxy.<method>` above each port;
  `// Java: NodesStatus.<method>` likewise. `proxy.go`'s header lists every dropped interface
  member and why.
- **Context.** Every method takes `ctx context.Context` first and passes it to the generated
  client. The proxy sets no timeout of its own (RGO-18 does).
- **Logging.** `slog.Default()`, Java's level and message text, e.g. Error `Failed to retrieve
  endpoint states`.

## Decisions (builder's calls)

1. **Error shape follows Java's signature.** A Java method that catches `ApiException` and returns
   empty/null has **no** `error` in Go: it logs at Java's level and returns the zero value.
   A Java method that throws returns `error`. This keeps the engine ports (RGO-19+) branch for
   branch. Java `null` → Go `""` for strings and `nil` for maps (`GetTokenToEndpointMap` returns
   `nil` on failure, a non-nil map otherwise). Errors wrap the cause:
   `fmt.Errorf("<Java message>: %w", err)`.
2. **The interface** (Go names; `GetEndpointToHostID` uses Go initialism casing):

   ```go
   type CassandraManagementProxy interface {
       GetHost() string
       GetUntranslatedHost(ctx context.Context) (string, error)
       GetTokens(ctx context.Context) []*big.Int
       GetRangeToEndpointMap(ctx context.Context, keyspace string) (RangeToEndpoints, error)
       GetLocalEndpoint(ctx context.Context) (string, error)
       GetEndpointToHostID(ctx context.Context) map[string]string
       GetPartitioner(ctx context.Context) (string, error)
       GetClusterName(ctx context.Context) string
       GetKeyspaces(ctx context.Context) []string
       GetTablesForKeyspace(ctx context.Context, keyspace string) ([]core.Table, error) // sorted by Name
       ListTablesByKeyspace(ctx context.Context) (map[string][]string, error)
       GetCassandraVersion(ctx context.Context) string
       GetLiveNodes(ctx context.Context) ([]string, error)
       GetNodesStatus(ctx context.Context) (view.NodesStatus, error)
       GetDatacenter(ctx context.Context, host string) (string, error)
       GetTokenToEndpointMap(ctx context.Context) map[string]string
       GetPendingCompactions(ctx context.Context) (int, error)
       GetCompactions(ctx context.Context) []map[string]string
       IsRepairRunning(ctx context.Context) (bool, error) // always true, nil
       CancelAllRepairs(ctx context.Context)
   }
   type RangeEndpoints struct{ Range, Endpoints []string }
   type RangeToEndpoints []RangeEndpoints // response order
   func VersionCompare(a, b string) (int, error) // Java ICassandraManagementProxy.versionCompare
   ```

   - Dropped, listed in the header: `clearSnapshot`, `listSnapshots`, `takeSnapshot`,
     `takeColumnFamilySnapshot` (snapshots), `forceKeyspaceCompaction` (compaction trigger),
     `parseHumanReadableSize` (snapshot sizes only), the `*_FACTOR` constants,
     `DEFAULT_JMX_CONNECTION_TIMEOUT` (JMX).
   - Not yet: `triggerRepair` and `removeRepairStatusHandler` are added by RGO-16. Say so in the
     header.
   - `GetCompactions` (Java `Compactions::asMap` on each `Compaction`) is here, not in RGO-16:
     the engine needs it (`RepairRunner.getNodeMetrics`, see the RGO-13 note in RGO-19).
3. **`Map<List<String>, List<String>>`** has no Go equivalent; `RangeToEndpoints` keeps the
   Management API's response order, which is deterministic. Java's `HashMap` order is not the
   response order: add a sentence to `go/docs/tickets/RGO-19-cluster-facade.md` ("Note from
   RGO-15") that any caller whose output depends on iteration order must say how it orders.
4. **`GetTablesForKeyspace`** returns a slice sorted by name (Java returns a `Set`). Duplicates by
   `(Name, CompactionStrategy)` are removed, as the set would. `CompactionStrategy` is
   `compaction["class"]` through `core.NewTable`.
5. **`ListTablesByKeyspace`**: any failure (keyspaces or any table call) returns an error and no
   partial map, as Java does. Read `testListTablesByKeyspacePartialFailure` and match its
   expectation exactly.
6. **`GetDatacenter`** resolves `host` the way `InetAddress.getByName(host).getHostAddress()`
   does: an IP literal is used as is; otherwise `net.DefaultResolver.LookupIPAddr`, first IPv4
   result, else first IPv6. IPv6 is formatted like Java (`0:0:0:0:0:0:0:1`: eight groups, no `::`,
   lower-case hex, leading zeros dropped) via `func javaHostAddress(net.IP) string`. Resolution
   failure → error (Java `UnknownHostException`); no matching `ENDPOINT_IP` → `"", nil` and the
   Java Error log line.
7. **Tokens** parse with `new(big.Int).SetString(tok, 10)`. Java's `new BigInteger` throws a
   `NumberFormatException` that escapes `getTokens` as a runtime exception. Go has no unchecked
   exception to mirror, so **a malformed token makes `GetTokens` log Error and return an empty
   slice**, and `GetTokenToEndpointMap` return `nil`. Deviation, recorded in the header.
8. **`MetricsSource`** for pending compactions:

   ```go
   type GenericMetric struct{ MetricName, MetricScope string; Value float64 } // in management; RGO-17 fills it
   type MetricsSource interface {
       CollectTpPendingTasks(ctx context.Context) ([]GenericMetric, error)
   }
   ```

   `GetPendingCompactions` returns `int(Value)` (Java's `(int)` truncation) for
   `PendingTasks`/`CompactionExecutor`, else error `Failed to retrieve pending compactions`.
   A collect error is returned wrapped. If RGO-17 later defines `GenericMetric` elsewhere, it
   moves it; note this for RGO-17.
9. **Construction.**

   ```go
   func New(host string, client *mgmtapi.APIClient, metrics MetricsSource) *Proxy
   ```

   `host` is Java's `endpoint.getHostString()`. `var _ management.CassandraManagementProxy = (*Proxy)(nil)`
   — the assertion is added by RGO-16 once `TriggerRepair` exists; here assert against the
   interface as declared in this ticket.
10. **`NodesStatus`** in `internal/api/view`, with Java's JSON field names as struct tags
    (`endpointStates`, `sourceNode`, `endpoints`, `totalLoad`, `endpointNames`, `endpoint`, `hostId`,
    `dc`, `rack`, `status`, `severity`, `releaseVersion`, `tokens`, `load`, `type`) and
    `NodeType` (`CASSANDRA`, `STARGATE`) marshalling as those strings. Port
    `NewNodesStatusFromEndpointStates(sourceNode string, states []map[string]string) NodesStatus`
    line by line from `processEndpointStates`, including `"Not available"` defaults, `0.0` for
    malformed doubles, the Stargate rule, removed-node handling and the `endpointNames` set (sorted
    slice in Go). JSON shape compatibility is RGO-37's acceptance; here the Java tests' field
    assertions are enough.

## Payload recording (Task 1)

- Image (already pulled locally): `k8ssandra/cass-management-api:4.1.12@sha256:30d9e7a47526d8951b50747ea7ad04126bbd5f98852ed4c81d70a1812a95fabf`
  (newest Cassandra 4.1 tag on 2026-12-14). Record the digest, the Management API server version
  the image ships (it may be newer than the 0.1.104 client; note both), and the date in
  `testdata/RECORDING.md`. Run one node (`docker run -d -e USE_MGMT_API=true -e
  MAX_HEAP_SIZE=500M -e HEAP_NEWSIZE=100M -p 8080:8080 …`), wait for
  `GET /api/v0/probes/readiness` = 200.
- Create through `POST /api/v0/ops/keyspace/create` / `/api/v0/ops/tables/create` (or `cqlsh`
  inside the container) a keyspace `reaper_test` (`SimpleStrategy`, RF 1) with tables `t_stcs`
  and `t_twcs` (TWCS).
- Record with `curl -s` into `go/internal/management/httpproxy/testdata/`:
  `endpoints.json` (`/api/v0/metadata/endpoints`), `rangetoendpoint_reaper_test.json`
  (`/api/v2/tokens/rangetoendpoint?keyspaceName=reaper_test`), `keyspaces.json`
  (`/api/v0/ops/keyspace`), `tables_v0_reaper_test.json` (`/api/v0/ops/tables?keyspaceName=reaper_test`),
  `tables_v1_reaper_test.json` (`/api/v1/ops/tables?keyspaceName=reaper_test`),
  `release_version.txt` (`/api/v0/metadata/versions/release`), `compactions.json`
  (`/api/v0/ops/tables/compactions`; check the exact path in `mgmtapi/openapi.json`). Keep the
  script as `testdata/record.sh`. Remove the container afterwards.
- Every recorded JSON file must decode through the generated client (Task 3's recorded-payload
  test goes through `mgmtapi`, not raw `encoding/json`). If the 4.1.12 server sends a field or type
  the spec lacks, fix it with an entry in `mgmtapi/gen/overrides.json` (with its reason) and
  regenerate with `make mgmtapi`; `make mgmtapi-check` must stay clean. Record the case in the
  commit message.
- A single-node payload can't show multi-node, Stargate or removed-node shapes; those come from
  the Java tests' inline maps, ported as Go literals.
- If Docker isn't available or the image can't start within 5 minutes, report `blocked`; do not
  hand-write "recorded" payloads.

## Review Focus

1. **Endpoint states with a Stargate/coordinator entry** (`TOKENS` missing or `"null"`):
   `GetTokens`, `GetLiveNodes`, `GetTokenToEndpointMap` skip it; `NodesStatus` types it
   `STARGATE`. (Task 3.)
2. **Recorded single-node payloads round-trip:** each method returns the values visible in the
   recorded file (tokens sorted ascending as big ints, not strings: `-9…` before `-1…`). (Task 3.)
3. **Server errors:** a 500 and an unreachable server make the swallowing methods return zero
   values with no panic, and the throwing ones return an error naming the operation. (Task 3.)
4. **Empty `entity`:** `GetPartitioner` errors (Java's `get(0)` throws inside the try);
   `GetClusterName` returns `""`; `GetLocalEndpoint` errors `Could not find local endpoint state
   (IS_LOCAL=true)`. (Task 3.)
5. **`VersionCompare`** on `4.0.0` vs `3.11.17`, `4.1.5` vs `4.1.5`, `5.0-beta1` vs `4.0.0`, and
   an unparseable string (error). Port Java's `Version.parse` semantics (read `Version`'s source:
   the DataStax Java driver 4 `com.datastax.oss.driver.api.core.Version`: `major.minor[.patch[.dsepatch]][-prerelease][+build]`, an unparseable string throws `IllegalArgumentException` in Java → error in Go; compare by numbers, then a release sorts after any pre-release). (Task 2.)

## File Structure

```
go/internal/management/
  proxy.go                     create: CassandraManagementProxy, RangeToEndpoints, GenericMetric, MetricsSource, VersionCompare
  proxy_test.go                create: VersionCompare
go/internal/api/view/
  nodes_status.go              create
  nodes_status_test.go         create: ported NodesStatusHttpTest
go/internal/management/httpproxy/
  proxy.go                     create: Proxy, New, the methods
  proxy_test.go                create: ported cases + Review Focus
  testdata/record.sh           create
  testdata/RECORDING.md        create
  testdata/*.json, *.txt       recorded
go/docs/tickets/RGO-19-cluster-facade.md   modify: decision 3 note
```

---

### Task 1: Record payloads

- [ ] **Step 1:** Write `testdata/record.sh` and run it as described above.
- [ ] **Step 2:** Write `RECORDING.md` (image, digest, Management API version, date, commands).
- [ ] **Step 3: Commit.** `go/management: record Management API payloads for proxy tests (RGO-15)`.

### Task 2: Interface, helpers and `NodesStatus`

**Interfaces:**
- Produces: decision 2's interface and types, decision 8's types, `VersionCompare`, decision 10's
  `view.NodesStatus`, `view.NewNodesStatusFromEndpointStates`.

- [ ] **Step 1: Write the failing tests:** every `@Test` in `NodesStatusHttpTest` as
  `TestNodesStatusHttp_<javaName>`; `TestVersionCompare` (Review Focus 5).
- [ ] **Step 2: Run them.** `cd go && go test ./internal/management/ ./internal/api/view/ -v`.
  Expected: build failure.
- [ ] **Step 3: Implement** `proxy.go` (interface, types, `VersionCompare`) and `nodes_status.go`.
- [ ] **Step 4: Run them.** Expected: PASS.
- [ ] **Step 5: Commit.** `go/management: add the management proxy interface and NodesStatus (RGO-15)`.

### Task 3: HTTP proxy read operations

**Interfaces:**
- Consumes: Tasks 1–2, RGO-13's client.
- Produces: decision 9's `New` and `*Proxy` implementing the interface.

- [ ] **Step 1: Write the failing tests** (`proxy_test.go`): an `httptest.Server` that serves
  either a recorded file or a Go-literal payload per path, and can return 500. Every Java case
  listed above becomes `TestHttpCassandraManagementProxy_<javaName>` with the same inputs and
  assertions (where Java mocks `DefaultApi` to return an object, serve that object as JSON; where
  it mocks an `ApiException`, return 500). `testGetPendingCompactions*` use a fake
  `MetricsSource`. Then the Review Focus 1–4 tests, and `TestProxy_recordedPayloads` covering
  every method against the recorded files.
- [ ] **Step 2: Run them.** Expected: build failure.
- [ ] **Step 3: Implement `httpproxy/proxy.go`.**
- [ ] **Step 4: Run them.** `cd go && go test -race ./internal/management/... -v`. Expected: PASS.
- [ ] **Step 5:** Add decision 3's note to `RGO-19-cluster-facade.md`.
- [ ] **Step 6: Commit.** `go/management: port HTTP proxy topology and schema reads (RGO-15)`.

### Task 4: Final check

- [ ] **Step 1: Map the ticket.** Every method in scope item 2 and every listed Java test maps to
  a Go test; each method is exercised against a recorded payload.
- [ ] **Step 2: Run the gate.** `cd go && make lint test build` exits 0.
- [ ] **Step 3: Report.** Status, head commit, deviations (decisions 3, 4, 7 and anything new),
  judgment calls, and notes for RGO-16 (add `TriggerRepair`/`RemoveRepairStatusHandler` to the
  interface), RGO-17 (`GenericMetric`, `MetricsSource`), RGO-37 (`view.NodesStatus` exists).
  Do not merge or push.
