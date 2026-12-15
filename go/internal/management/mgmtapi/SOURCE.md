# Source of the Management API client

## Pinned spec

`openapi.json` is the upstream file, byte for byte.

| | |
|---|---|
| Upstream | `k8ssandra/management-api-for-apache-cassandra` |
| Tag | `v0.1.104` (commit `e0c4422b7c323fa5a1410865dccf370bca903117`) |
| URL | `https://raw.githubusercontent.com/k8ssandra/management-api-for-apache-cassandra/v0.1.104/management-api-server/doc/openapi.json` |
| sha256 | `e13b68ef69d15b56922b3deb0b874501b3a7fdfbc2c8037a2e5bf09185ac1ba1` |
| Format | OpenAPI 3.0.1 |

The version matches `management.api.version` in `src/server/pom.xml` (0.1.104, artifact
`io.k8ssandra:datastax-mgmtapi-client-openapi`), the client the Java server uses.

## Operations

The Java proxy (`HttpCassandraManagementProxy.java`; `HttpManagementConnectionFactory.java`
makes no `apiClient.` call) calls 14 operations. `operations_test.go` greps both files for
`apiClient\.(\w+)\(` and checks that the set equals `gen/operations.txt` plus
`gen/dropped.txt`.

Kept (`gen/operations.txt`):

| operationId | Endpoint |
|---|---|
| `clearSnapshots` | `DELETE /api/v0/ops/node/snapshots` |
| `deleteRepairsV2` | `DELETE /api/v2/repairs` |
| `getCompactions` | `GET /api/v1/ops/tables/compactions` |
| `getEndpointStates` | `GET /api/v0/metadata/endpoints` |
| `getJobStatus` | `GET /api/v0/ops/executor/job` |
| `getRangeToEndpointMapV2` | `GET /api/v2/tokens/rangetoendpoint` |
| `getReleaseVersion` | `GET /api/v0/metadata/versions/release` |
| `listKeyspaces` | `GET /api/v0/ops/keyspace` |
| `listTables` | `GET /api/v0/ops/tables` |
| `listTablesV1` | `GET /api/v1/ops/tables` |
| `putRepairV2` | `PUT /api/v2/repairs` |

`getCompactions` is kept although the ticket listed it as droppable: the repair engine reaches
it through `RepairRunner.getNodeMetrics` → `ClusterFacade.listActiveCompactions` →
`listCompactionStatsDirect` → `CompactionProxy.listActiveCompactions` →
`proxy.getCompactions()`.

`clearSnapshots` is kept (RGO-24) although snapshots are a dropped feature: the repair engine
reaches it after a failed repair session through `SegmentRunner.tryClearSnapshots` →
`SnapshotProxy.clearSnapshot(repairId, keyspace)` → `HttpCassandraManagementProxy.clearSnapshot`
→ `apiClient.clearSnapshots(...)`.

Dropped (`gen/dropped.txt`): `getSnapshotDetails`, `takeSnapshot` (snapshots) and `compact`
(forced compaction). Only dropped features use them.

## Version fallbacks

None. Every `catch (ApiException …)` in `HttpCassandraManagementProxy` logs and returns an
empty value, rethrows (as `ReaperException`, `IOException`, `UnknownHostException`,
`UnsupportedOperationException` or `RuntimeException`), returns `null`, or returns
`"UNKNOWN"` (`getCassandraVersion`). None calls an older endpoint, so the trimmed spec holds no
older operation.

| operationId | On `ApiException` Java |
|---|---|
| `getEndpointStates` | depending on the caller: returns empty list/map or `null`, or throws |
| `getRangeToEndpointMapV2` | logs, throws `ReaperException` |
| `listKeyspaces` | logs, returns empty list (`getKeyspaces`); throws (`listTablesByKeyspace`) |
| `listTablesV1` | throws `ReaperException` |
| `listTables` | logs, throws `ReaperException` |
| `getReleaseVersion` | logs, returns `"UNKNOWN"` |
| `putRepairV2` | throws `ReaperException` |
| `deleteRepairsV2` | logs, continues |
| `getJobStatus` | throws `RuntimeException` |
| `getCompactions` | logs, returns empty list |
| `clearSnapshots` | logs, throws `IOException` |

## Wire-type overrides

The spec disagrees with what the server sends in three places. Java's Gson-based client coerces
both; Go's `encoding/json` rejects them, so `gen/overrides.json` corrects the property types in
the trimmed spec (each with its reason; `trim` fails if a target no longer exists):

| Schema.property | Spec | Server sends | Why |
|---|---|---|---|
| `MediaType.wildcardType`, `.wildcardSubtype` | string | boolean | `getEndpointStates` returns a JAX-RS `Entity` serialized by Jackson (`isWildcardType()`) |
| `StatusChange.change_time` | int64 | string | `Job.StatusChange.changeTime` uses Jackson's `ToStringSerializer` |
| `Job.submit_time`, `.end_time` | int64 | string | Same serializer; found when RGO-16 recorded a real job (`httpproxy/testdata/job_status_repair.json`) |

So `StatusChange.ChangeTime`, `Job.SubmitTime` and `Job.EndTime` are `*string` in Go; callers parse it with `strconv.ParseInt`.
Checked against the server sources at the same tag (`EndpointStates`, `BaseResources`, `Job`,
`Compaction`, `Table`, the v2 repair and token models); the other kept models have no custom
serializers.

## Client construction

`NewClient(baseURL, hc)` sets the single server URL to `scheme://host:port` (Java's
`HttpManagementConnectionFactory` uses the same base path with `rootPath` `""`), sends every
request through the caller's `*http.Client` (TLS from RGO-14, timeouts from the connection
factory) and sets the user agent to `cassandra-reaper-go`. Java sends the generated Java
client's default user agent; the Management API does not look at it.

## Generator

OpenAPI Generator CLI **7.28.0**, `go` generator:

- Jar: `https://repo1.maven.org/maven2/org/openapitools/openapi-generator-cli/7.28.0/openapi-generator-cli-7.28.0.jar`
- sha256 `5790e99b92fb0d3c423aebe524222fbb7b835e7088bafcc4f241f93f73845b00`
  (Maven Central sha1 `a10cb96f3df8ce586151cb1dc8d6b00d566a0a8a`)
- Options: `-g go --package-name mgmtapi`,
  `--global-property apiTests=false,modelTests=false,apiDocs=false,modelDocs=false`,
  `--additional-properties withGoMod=false,generateInterfaces=true,enumClassPrefix=true`.

**Deviation from the ticket:** the ticket says to run the generator with docker. The script
runs the same pinned jar with `java -jar` instead, because Java 17 is already part of this
project's toolchain and the docker daemon is not. The docker image of the same version wraps
the same jar, so the output is the same.

The generated code imports only the standard library.

## Regenerating

From `go/`:

```
make mgmtapi        # regenerate
make mgmtapi-check  # regenerate and fail if anything under internal/management/mgmtapi changed
```

`gen/generate.sh` needs `java` (17+) and `curl`. It:

1. runs `gen/trim` on `openapi.json` with `gen/operations.txt` and `gen/overrides.json`,
   writing `gen/openapi.trimmed.json` (listed operations and the schemas they reference, with
   the overrides applied, keys sorted);
2. downloads the jar once to
   `${XDG_CACHE_HOME:-$HOME/.cache}/reaper-go/openapi-generator-cli-7.28.0.jar` and checks its
   sha256;
3. generates into a temporary directory, deletes the previously generated `.go` files in this
   directory (those holding the generator's `// Code generated by OpenAPI Generator ... DO NOT
   EDIT.` line, which follows a block comment), copies the new top-level `.go` files here and
   runs `gofmt` on them. Nothing else from the generator's output (`go.mod`, `README.md`,
   `git_push.sh`, `api/`, `.openapi-generator*`, `.travis.yml`) is copied.

Hand-written files, never touched by the script: `doc.go`, `newclient.go`, `*_test.go`,
`staticcheck.conf`.

staticcheck reports some checks even in files marked as generated. `staticcheck.conf` turns
off the two the generated code trips (`ST1005` error string style, `SA4006` an unused value in
`client.go`) for this package only. Generated code is never edited by hand.

To change the operation list, edit `gen/operations.txt` / `gen/dropped.txt` (the test keeps
them in step with Java) and run `make mgmtapi`.
