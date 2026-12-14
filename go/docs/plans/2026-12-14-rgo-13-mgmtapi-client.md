# RGO-13 Generated Management API Client Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A committed, reproducible Go client for the Management API operations the Java proxy
calls, generated from the pinned `openapi.json`, which accepts a caller-supplied `*http.Client`.

**Architecture:**
- `mgmtapi/openapi.json` is the upstream file at tag `v0.1.104`, byte for byte.
- `mgmtapi/gen/trim` (a Go program) keeps the listed operations and the closure of the schemas
  they reference, writing `mgmtapi/gen/openapi.trimmed.json` with sorted keys.
- `mgmtapi/gen/generate.sh` runs the pinned OpenAPI Generator jar with Java on the trimmed spec
  and replaces the generated `.go` files in `mgmtapi/`. A hand-written `newclient.go` adds
  `NewClient`.

**Tech Stack:** Go 1.26 stdlib; OpenAPI Generator CLI **7.28.0** (`go` generator) run with
`java -jar`; `jq` not needed.

**Spec:** `go/docs/tickets/RGO-13-mgmtapi-client.md`; design spec sections "Management API
client" and "Management API compatibility follows the current Java proxy".

Java sources: `src/server/src/main/java/io/cassandrareaper/management/http/HttpCassandraManagementProxy.java`,
`HttpManagementConnectionFactory.java` (builds `ApiClient` with base path
`protocol://host:port` + `rootPath` `""`), `src/server/pom.xml` (`management.api.version` 0.1.104).

Facts established while planning (record them in `SOURCE.md`):
- Upstream URL: `https://raw.githubusercontent.com/k8ssandra/management-api-for-apache-cassandra/v0.1.104/management-api-server/doc/openapi.json`;
  tag commit `e0c4422b7c323fa5a1410865dccf370bca903117`; sha256
  `e13b68ef69d15b56922b3deb0b874501b3a7fdfbc2c8037a2e5bf09185ac1ba1`; OpenAPI 3.0.1.
- Generator jar: `https://repo1.maven.org/maven2/org/openapitools/openapi-generator-cli/7.28.0/openapi-generator-cli-7.28.0.jar`,
  sha256 `5790e99b92fb0d3c423aebe524222fbb7b835e7088bafcc4f241f93f73845b00` (Maven Central sha1
  `a10cb96f3df8ce586151cb1dc8d6b00d566a0a8a` matches).
- `apiClient.` calls in Java: `getEndpointStates`, `getRangeToEndpointMapV2`, `listKeyspaces`,
  `listTablesV1`, `listTables`, `getReleaseVersion`, `putRepairV2`, `deleteRepairsV2`,
  `getJobStatus`, `getCompactions`, `clearSnapshots`, `getSnapshotDetails`, `takeSnapshot`,
  `compact`. `HttpManagementConnectionFactory` makes no `apiClient.` call.
- **No version fallbacks.** Every `catch (ApiException …)` logs and returns empty, rethrows, or
  returns `"UNKNOWN"`; none calls an older endpoint.
- **`getCompactions` is kept**, unlike the ticket's tentative list: the engine reaches it through
  `RepairRunner.getNodeMetrics` → `ClusterFacade.listActiveCompactions` →
  `listCompactionStatsDirect` → `CompactionProxy.listActiveCompactions` →
  `proxy.getCompactions()`. Dropped: `clearSnapshots`, `getSnapshotDetails`, `takeSnapshot`
  (snapshots) and `compact` (compaction trigger).
- A trial generation of the trimmed spec with 7.28.0 imports only the standard library and has
  `Configuration.HTTPClient *http.Client`.

## Global Constraints

- **Branch.** `rgo-13-mgmtapi-client`, already created from `go-rewrite`, with this plan
  committed. Commit per task, `go/mgmtapi: ... (RGO-13)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Determinism.** Running `generate.sh` twice yields no diff. The trimmed JSON is written with
  `json.MarshalIndent(v, "", "  ")` and a trailing newline (Go sorts map keys). Generated files
  are `gofmt`-ed by the script.
- **No new Go dependency.** If the generator's output needs one, stop and report `blocked`.
- **Generated files** keep the generator's `Code generated ... DO NOT EDIT.` header so
  staticcheck skips them. Hand-written files in `mgmtapi/`: `doc.go` (exists), `newclient.go`,
  `*_test.go`. The script never touches those.

## Decisions (builder's calls)

1. **Java instead of docker.** The ticket says "run via docker"; the docker daemon is not part of
   this project's toolchain, but Java 17 is (the Java build and the fixture tickets need it). The
   script runs the pinned jar with `java -jar`, which gives the same output as the docker image of
   the same version. Deviation from the ticket, recorded in `SOURCE.md`.
2. **Jar cache.** `generate.sh` downloads the jar once to
   `${XDG_CACHE_HOME:-$HOME/.cache}/reaper-go/openapi-generator-cli-7.28.0.jar`, checks the sha256
   above (fails on mismatch), and reuses it.
3. **Generator options:** `-g go --package-name mgmtapi`,
   `--global-property apiTests=false,modelTests=false,apiDocs=false,modelDocs=false`,
   `--additional-properties withGoMod=false,generateInterfaces=true,enumClassPrefix=true`. Generate
   into a temp dir; copy only `*.go` from its top level into `mgmtapi/`, after deleting the
   previous generated files (those whose first line contains `Code generated by OpenAPI
   Generator`… — or every `*.go` except the hand-written list above; pick one and say which in the
   script). Never copy `go.mod`, `README.md`, `git_push.sh`, `api/`, `.openapi-generator*`,
   `.travis.yml`.
4. **The operation list** lives in `mgmtapi/gen/operations.txt` (one operationId per line, sorted),
   read by `trim` and by the test. The dropped list lives in `mgmtapi/gen/dropped.txt` with a `#`
   reason comment per line.
5. **`trim`** keeps a path item method only if its `operationId` is listed; drops path items left
   empty; then keeps `components.schemas` entries reachable via `$ref` from kept operations
   (recursively, through `properties`, `items`, `allOf`/`oneOf`/`anyOf`, `additionalProperties`),
   and drops the rest. Other top-level keys (`info`, `openapi`, `servers`, …) are copied as they
   are. It errors if any listed operationId is missing from the input.
6. **`NewClient`:**

   ```go
   // NewClient returns a client for baseURL (scheme://host:port, no trailing slash; Java's rootPath is "")
   // that sends every request through hc. A nil hc is an error, not http.DefaultClient.
   func NewClient(baseURL string, hc *http.Client) (*APIClient, error)
   ```

   It sets `Configuration.Servers` to one server with `URL: baseURL`, `HTTPClient = hc`, and
   `UserAgent = "cassandra-reaper-go"`. (Check Java's user agent: the generated Java client's
   default is `OpenAPI-Generator/<version>/java`; if the Management API doesn't care, keep ours and
   note it.)
7. **`make mgmtapi`** runs `generate.sh`; **`make mgmtapi-check`** runs it and then
   `git diff --exit-code -- internal/management/mgmtapi`. Neither runs in CI.

## Review Focus

1. **The Java call list and the kept list stay equal.** (Task 1: `TestOperations_matchJava`.)
2. **A caller's transport is really used**, including TLS settings: requests through `NewClient`
   with an `httptest.NewTLSServer` and its `Client()` succeed; with a plain `http.Client` they
   fail on the certificate. (Task 3.)
3. **Wire shapes of the four calls the engine leans on**, against canned JSON taken from the
   Management API's responses for this version: `GetEndpointStates` (`entity` list of string maps),
   `GetRangeToEndpointMapV2` (`keyspaceName` query param; response `tokens` as int64 and
   `endpoints` as strings), `PutRepairV2` (request body fields `keyspace` (required), `tables`,
   `full_repair`, `associated_tokens` (`start`/`end` int64), `repair_parallelism` (enum
   `sequential|parallel|dc_parallel`), `datacenters`, `repair_thread_count`; response
   `repair_id`), `GetJobStatus` (`job_id` query param). Field
   names come from the trimmed spec; the test asserts on the JSON the client sends and decodes.
   (Task 3.)
4. **`GetReleaseVersion` returns plain text** (`text/plain`), decoded to a Go string, not JSON.
   (Task 3.)
5. **Regeneration is deterministic.** (Task 2: run twice, no diff.)

## File Structure

```
go/internal/management/mgmtapi/
  openapi.json              add: upstream file, unchanged
  SOURCE.md                 create: facts above, options, decision 1, how to regenerate
  gen/operations.txt        create
  gen/dropped.txt           create
  gen/trim/main.go          create: decision 5
  gen/trim/main_test.go     create
  gen/openapi.trimmed.json  generated by trim, committed
  gen/generate.sh           create
  operations_test.go        create: Java ↔ operations.txt guard
  newclient.go              create: NewClient
  newclient_test.go         create
  *.go                      generated, committed
go/Makefile                 modify: mgmtapi, mgmtapi-check targets
```

---

### Task 1: Pinned spec, operation list and the Java guard

**Interfaces:**
- Produces: `openapi.json`, `gen/operations.txt` (the 10 operationIds), `gen/dropped.txt` (4).

- [ ] **Step 1: Fetch** `openapi.json` from the URL above, verify the sha256, commit it unchanged.
- [ ] **Step 2: Write the failing test** `operations_test.go` (package `mgmtapi`):
  `TestOperations_matchJava` reads the two Java files (path from the test dir:
  `../../../../src/server/src/main/java/io/cassandrareaper/management/http/`), collects
  `apiClient\.(\w+)\(`, and asserts: set(Java) == set(operations.txt) ∪ set(dropped.txt), and the
  two lists are disjoint. Missing Java files fail the test. Also `TestOperations_inSpec`: every
  listed id exists in `openapi.json`.
- [ ] **Step 3: Run it.** `cd go && go test ./internal/management/mgmtapi/ -v`. Expected: FAIL
  (files missing).
- [ ] **Step 4: Write `operations.txt`, `dropped.txt` and `SOURCE.md`.**
- [ ] **Step 5: Run it.** Expected: PASS.
- [ ] **Step 6: Commit.** `go/mgmtapi: pin Management API openapi.json v0.1.104 and the operations Java calls (RGO-13)`.

### Task 2: Trim and generate

**Interfaces:**
- Consumes: Task 1 files.
- Produces: `gen/trim` (`go run ./internal/management/mgmtapi/gen/trim -in … -ops … -out …`),
  `gen/generate.sh`, the generated package, Makefile targets.

- [ ] **Step 1: Write the failing test** `gen/trim/main_test.go`: on a small inline spec with
  three operations and schemas `A → B` (via `items`), `C` (unreferenced), `D` (via `allOf`),
  keeping two operations keeps `A`, `B`, `D`, drops `C` and the third operation's path; a missing
  operationId is an error; output is byte-identical across two runs.
- [ ] **Step 2: Run it.** Expected: build failure.
- [ ] **Step 3: Implement `trim`** (decision 5) as `func trim(spec map[string]any, ops []string) (map[string]any, error)`
  plus a `main` that wires flags and file IO.
- [ ] **Step 4: Run it.** Expected: PASS.
- [ ] **Step 5: Write `generate.sh`** (`set -euo pipefail`, runs from any cwd, decisions 1–3),
  and the Makefile targets (decision 7). Run `make mgmtapi`; then `make mgmtapi-check` must exit 0
  (Review Focus 5). List the generated model files in the commit message.
- [ ] **Step 6: Build.** `cd go && go build ./... && go vet ./internal/management/mgmtapi/...`.
  If vet flags generated code, fix it through generator options, not by hand-editing.
- [ ] **Step 7: Commit.** `go/mgmtapi: trim the spec and generate the Go client with OpenAPI Generator 7.28.0 (RGO-13)`.

### Task 3: `NewClient` and wire-shape tests

**Interfaces:**
- Consumes: the generated `APIClient`, `DefaultAPI` (`client.DefaultAPI.GetEndpointStates(ctx).Execute()` style).
- Produces: decision 6's `NewClient`, used by RGO-15/16/18.

- [ ] **Step 1: Write the failing tests** `newclient_test.go`: `TestNewClient_nilHTTPClient`,
  `TestNewClient_usesCallerTransport` (Review Focus 2), `TestClient_wireShapes` (Review Focus 3
  and 4: an `httptest.Server` checks method, path, query and body, and returns canned JSON or
  text; assert the decoded values), and `TestClient_compileSurface`: a test-only interface listing
  the 10 `DefaultAPI` methods, asserted with `var _ iface = client.DefaultAPI`, so a regeneration
  that drops one fails to compile.
- [ ] **Step 2: Run them.** Expected: build failure.
- [ ] **Step 3: Implement `newclient.go`.**
- [ ] **Step 4: Run them.** `cd go && go test -race ./internal/management/mgmtapi/... -v`. Expected: PASS.
- [ ] **Step 5: Add a note** to `go/docs/tickets/RGO-19-cluster-facade.md` ("Note from RGO-13"):
  `getCompactions` is kept because `RepairRunner.getNodeMetrics` needs `listActiveCompactions`.
- [ ] **Step 6: Commit.** `go/mgmtapi: add NewClient with caller-supplied http.Client (RGO-13)`.

### Task 4: Final check

- [ ] **Step 1: Map the ticket.** Scope items 1–4, version fallbacks and both acceptance criteria
  map to a file or test.
- [ ] **Step 2: Run the gate.** `cd go && make lint test build` exits 0, and `make mgmtapi-check`
  exits 0.
- [ ] **Step 3: Report.** Status, head commit, deviations (decision 1, `getCompactions` kept),
  judgment calls, and the `NewClient` signature for RGO-15/16/18. Do not merge or push.
