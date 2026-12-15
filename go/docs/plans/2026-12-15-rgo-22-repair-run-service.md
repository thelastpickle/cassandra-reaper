# RGO-22 RepairRunService Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port `RepairRunService` (run registration, segment generation, incremental per-node
segments, replica DCs, the API's parameter parsers) so that Go generates exactly the segments
Java generates for the same ring, including the coalescing that depends on Java's hash-map
iteration order.

**Architecture:**
- `internal/javahash` (new, stdlib only): Java `String.hashCode`/`List.hashCode` and the
  iteration order of `java.util.HashMap` and `java.util.concurrent.ConcurrentHashMap` built by
  a sequence of puts. Proven against a Java-generated fixture.
- `internal/service/repair_run_service.go`: method-by-method translation. Wherever Java's
  output depends on iterating a `HashMap`/`ConcurrentHashMap`/`HashSet`, Go reproduces that
  order with `javahash` and an ordered slice.
- `internal/service/testdata/runservice/`: a Java program dumping (a) hash orders for random key
  sets and (b) Java's segments for a recorded 6-node, 2-DC, 16-vnode ring.

**Tech Stack:** Go 1.26 stdlib; `internal/core`, `internal/management`, `internal/storage`,
`internal/service` (`AppContext`, `ClusterFacade`, `RepairUnitService` from RGO-21,
`SegmentGenerator`/`ReplicaRanges` from RGO-06, `IllegalArgumentError`/`IllegalStateError`
from RGO-21's `errors.go`), `internal/testutil/enginetest`.

**Spec:** `go/docs/tickets/RGO-22-repair-run-service.md`; design spec anti-goal "Any change in
repair behavior: which segments are generated"; RGO-06 plan's "Handoff note for RGO-22";
`management.RangeToEndpoints` doc comment (response order, not Java's HashMap order).

Java sources: `service/RepairRunService.java`, `service/SegmentGenerator.java`,
`management/http/HttpCassandraManagementProxy.getRangeToEndpointMap` (builds
`new HashMap<>(list.size())` in response order), `service/RepairRunServiceTest.java` (21 tests);
JDK 17 `java.util.HashMap` (`hash`, `putVal`, `resize`, `treeifyBin`, `tableSizeFor`) and
`java.util.concurrent.ConcurrentHashMap` (`spread`, `putVal`, `initTable`, `addCount`,
`transfer`, `treeifyBin`, `tryPresize`): read them from the local JDK's `src.zip`
(`$(dirname $(dirname $(readlink -f $(which java))))/lib/src.zip`) and port the arithmetic
exactly.

## Global Constraints

- **Branch.** `rgo-22-repair-run-service`, already created from `go-rewrite`, with this plan
  committed. Commits: `go/javahash: ... (RGO-22)`, `go/service: ... (RGO-22)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Porting rule 1 (same branches and order, `// Java:` markers, member table at the top of
  `repair_run_service.go`), exact error and log texts (the parsers' messages reach the API).
- Tests: every Java `@Test` → `TestRepairRunService_<javaName>`, same inputs and assertions; Go
  uses the real in-memory store and `FakeClusterFacade` stubs as RGO-21 did.
- Java programs compile like `testdata/segmentgen/README.md` (current sources of the classes
  they touch plus the shaded jar). The Go tests need no Java.
- No new dependencies.
- Package `service` test helpers already exist in `repair_unit_service_test.go` (RGO-21):
  `unitTestCluster`, `newUnitServiceTest`, `stubProxy`, `stubLiveNodes`, `tables`,
  `unitBuilder`, `buildUnit`, `full`, `assertTables`, `assertIllegalState`, `assertBool`. Reuse
  them where they fit; never redeclare those names. `RepairUnitService` (RGO-21):
  `NewRepairUnitService(appCtx)`, `GetTablesToRepair(ctx, cluster, unit) ([]string, error)`.

## Decisions (builder's calls)

1. **Reproduce Java's hash iteration order** (the RGO-06 handoff question). A deterministic
   order of our own would change which ranges are coalesced together, which the design spec
   lists as an anti-goal. So no deviation: Go emulates the JDK 17 collections.
2. **`internal/javahash` API:**

   ```go
   func StringHash(s string) int32        // String.hashCode over UTF-16 code units
   func ListHash(items []string) int32     // AbstractList.hashCode: h = 31*h + e.hashCode(), from 1
   // Iteration order of a HashMap after putting keys with these hashes, in this order. Keys are
   // distinct, in first-insertion order (a re-put of an existing key changes nothing).
   func HashMapOrder(hashes []int32) ([]int, error)                       // new HashMap<>() / new HashSet<>()
   func HashMapOrderWithCapacity(hashes []int32, initialCapacity int) ([]int, error) // new HashMap<>(n)
   func ConcurrentHashMapOrder(hashes []int32) ([]int, error)              // new ConcurrentHashMap<>()
   var ErrTreeified = errors.New("javahash: a bin was treeified; Java's order is not emulated")
   ```

   The result is a permutation of indexes into `hashes`. Simulate insert by insert (bins as
   slices): `HashMap` appends to the bin tail, resizes with order-preserving lo/hi split, and when
   a bin already holds 8 nodes either resizes (table < 64) or returns `ErrTreeified`; the
   `++size > threshold` check follows. `ConcurrentHashMap` uses `spread`, initial table 16 with
   `sizeCtl` 12, appends to the bin tail, `addCount` → `transfer` when `count >= sizeCtl`, and
   `transfer` splits each bin with the `lastRun` rule (nodes before `lastRun` are prepended, so
   they reverse). A bin reaching 8 nodes returns `ErrTreeified`. Iteration = bins 0..n-1, each
   bin front to back.
3. **Where orders apply** (helper names in `repair_run_service.go`):
   - `javaProxyOrder(m management.RangeToEndpoints) management.RangeToEndpoints`: Java's
     `new HashMap<>(list.size())` in the HTTP proxy, keyed by `ListHash(entry.Range)`. Every
     method that iterates `rangeToEndpoint` (`buildEndpointToRangeMap`,
     `buildReplicasToRangeMap`, `getClusterNodes`) iterates `javaProxyOrder(facade result)`.
     Apply it once per facade call, in `generateSegments`/`getClusterNodes`, and have the
     `build…` helpers iterate their argument as given.
   - `buildReplicasToRangeMap(m management.RangeToEndpoints) ([]ReplicaRanges, error)`: groups
     in `ConcurrentHashMapOrder` of `ListHash(sortedReplicas)` (distinct, first-seen order),
     ranges within a group in iteration order.
   - `buildEndpointToRangeMap(m) map[string][]core.RingRange`: order irrelevant (only
     `computeGlobalSegmentCount`'s size and `filterSegmentsByNodes`' any-match read it).
   - `getClusterNodes(ctx, cluster, unit) ([]NodeRange, error)` with
     `type NodeRange struct{ Node string; Range core.RingRange }`: Java's
     `ConcurrentHashMap<String, RingRange>` with `putIfAbsent`, in `ConcurrentHashMapOrder` of
     `StringHash(node)`. `createRepairSegmentsForIncrementalRepair` iterates it in that order.
   - The parsers (`getTableNamesBasedOnParam`, `getNodesToRepairBasedOnParam`) check names in
     `HashMapOrder` (Guava `Sets.newHashSet(Iterable)` = default `HashSet`), so the first
     unknown name reported is Java's.
   - On `ErrTreeified`, log at Warn `"Java hash order not reproduced: <err>; using response order"`
     and fall back to the input order (deviation, practically unreachable: needs 8 colliding
     keys).
4. **Signatures** (ctx first; Java `Set<String>` returns become sorted, de-duplicated `[]string`;
   `Optional<String>` params become `string`, `""` = absent or empty, which Java treats alike):

   ```go
   const DefaultSegmentCountPerNode = 64
   func NewRepairRunService(appCtx *AppContext, repairRunDao storage.RepairRunDAO) *RepairRunService // builds its RepairUnitService; reads appCtx.ClusterFacade once
   func SortByRunState(runs []core.RepairRun)  // slices.SortStableFunc; ties by RepairRun.ID.Compare
   func computeGlobalSegmentCount(segmentCountPerNode int, endpointToRange map[string][]core.RingRange) (int, error) // checkArgument → *IllegalArgumentError{""}
   func filterSegmentsByNodes(segments []core.Segment, unit core.RepairUnit, endpointToRange map[string][]core.RingRange) []core.Segment
   func createRepairSegmentsForIncrementalRepair(ctx context.Context, nodes []NodeRange, unit core.RepairUnit, cluster core.Cluster, facade ClusterFacade) ([]core.RepairSegmentBuilder, error)
   func GetDatacentersToRepairBasedOnParam(datacenters string) []string
   func (s *RepairRunService) RegisterRepairRun(ctx context.Context, cluster core.Cluster, unit core.RepairUnit, cause *string, owner string, segmentsPerNode int, parallelism core.RepairParallelism, intensity float64, adaptiveSchedule bool) (core.RepairRun, error)
   func (s *RepairRunService) generateSegments(ctx context.Context, cluster core.Cluster, segmentCountPerNode int, unit core.RepairUnit) ([]core.Segment, error)
   func (s *RepairRunService) getDCsByNodeForRepairSegment(ctx context.Context, cluster core.Cluster, segment core.Segment, keyspace string, unit core.RepairUnit) (map[string]string, error)
   func (s *RepairRunService) getClusterNodes(ctx context.Context, cluster core.Cluster, unit core.RepairUnit) ([]NodeRange, error)
   func (s *RepairRunService) GetTableNamesBasedOnParam(ctx context.Context, cluster core.Cluster, keyspace, tableNames string) ([]string, error)
   func (s *RepairRunService) GetNodesToRepairBasedOnParam(ctx context.Context, cluster core.Cluster, nodes string) ([]string, error)
   func splitCommaList(s string) []string // COMMA_SEPARATED_LIST_SPLITTER: split on ',', trim any of ` ()[]"'` from both ends, drop empties; order kept
   ```

   `cause == nil` → `"no cause specified"`.
5. **Error flow:**
   - `generateSegments`: no partitioner → `&IllegalStateError{"no partitioner for cluster: <name>"}`.
     Facade errors (`GetTokens`, `GetRangeToEndpointMap`, `GetCassandraVersion`) and generator
     `*core.ReaperError`s take Java's `catch (ReaperException)`: Warn
     `"couldn't connect to any host: <seedHosts>, life sucks..."`, segments stay empty. Token
     parse errors (`core.ParseRingRange`) and `computeGlobalSegmentCount`'s
     `*IllegalArgumentError` take `catch (IllegalArgumentException)`: Error log
     `"Couldn't get endpoints for tokens"`, return
     `core.NewReaperErrorWithCause("Couldn't get endpoints for tokens", err)`. An
     `*IllegalStateError` from the generator propagates unchanged. Then the empty-segments check
     with Java's message `failed to generate repair segments for cluster "<name>"`.
   - **Fix in RGO-06 code:** `SegmentGenerator.allTokensHaveBeenCoalesced`'s check is Java's
     `Preconditions.checkState`; make it return `&IllegalStateError{...}` (same message) instead
     of `*core.ReaperError`, update its member-table line and test. Own commit.
   - `getDCsByNodeForRepairSegment`: `Connect` error returns immediately (Java doesn't catch
     ReaperException there). `SnitchInfo().GetDataCenter(ctx, proxy, node)` errors are Java's
     RuntimeException: Warn `"Failed getting replicas for token range <base>. Attempt <n> of 2"`
     on the first attempt, retry; after 2, `core.NewReaperError(fmt.Sprintf("Failed getting replicas for token range (%s, %s)", start, end))`.
     DC filter: keep entries whose DC is in `unit.Datacenters`.
   - `getClusterNodes`: facade error → Error log `"couldn't connect to any host: {}, will try next one"`
     (Java's placeholder text, unfilled, as Java logs it) and `core.WrapReaperError(err)`.
   - `createRepairSegmentsForIncrementalRepair`: `GetEndpointToHostID` error returned; a node
     missing from that map (Java NPE) or an unparsable host ID → `core.NewReaperError` naming
     the node (deviation: Java throws an unchecked exception).
   - `RegisterRepairRun`: Java's `null == repairRun` branch is unreachable (the Go DAO returns
     an error instead); DAO errors propagate. Keep a comment.
   - Parsers: `"no column families found for keyspace"`, `keyspace doesn't contain a table named "<t>"`,
     `"no nodes found in cluster"`, `cluster "<c>" doesn't contain a node named "<n>"`, as
     `*IllegalArgumentError`; facade errors returned as is.
6. **Ring fixture** (`testdata/runservice/RunServiceFixture.java`, `package io.cassandrareaper.service`,
   writes `fixture.json` given as `args[0]`, fixed seed):
   - `hash_orders`: 60 random key sets (sizes 0–300, keys random ASCII and non-ASCII strings,
     plus `List<String>` keys of two decimal tokens and of 3–6 sorted IPs): for each, the keys,
     `String.hashCode`/`List.hashCode` values, and the iteration orders of `new HashMap<>()`,
     `new HashMap<>(keys.size())` and `new ConcurrentHashMap<>()` after putting the keys in order.
   - `ring`: 6 nodes `10.0.1.{1,2,3}` (dc1) and `10.0.2.{1,2,3}` (dc2), 16 random Murmur3 tokens
     each; `rangeToEndpoint` in ring order (the Management API's order), replicas from an
     NTS walk RF 3 per DC (clockwise from the range end, first 3 distinct nodes of each DC).
   - `cases`: for segment counts per node {0, 1, 4, 64} × Cassandra versions {"4.0.0", "2.2.19"}
     × units {full, nodes `10.0.1.1`+`10.0.2.2`, subrange incremental}: run the body of
     `generateSegments`' try block (Java's `HashMap<>(n)` of the response, then
     `buildEndpointToRangeMap`, `buildReplicasToRangeMap`, `computeGlobalSegmentCount`,
     `SegmentGenerator.generateSegments`, `filterSegmentsByNodes`) and record the
     `replicasToRange` order and each segment's token ranges; plus one incremental case
     recording `getClusterNodes`' loop output (node, range) in iteration order.
   - Go test `TestRepairRunService_javaRingFixture` feeds the same ring through the Go functions
     in the same sequence (stubbing `GetRangeToEndpointMapFn` with the response-order ring for
     `getClusterNodes`) and requires identical orders and segments.

## Review Focus

1. **Hash order of non-ASCII strings** (Java hashes UTF-16 units): covered by the
   `hash_orders` fixture (include supplementary-plane characters).
2. **A HashMap resize triggered by a full bin while the table is < 64**: covered by
   `TestHashMapOrder_smallTableBinResizesGoExtra` (9 keys with equal hash mod 16 into a
   default map → order equals the fixture's or a hand-computed Java order; generate the keys
   in the Java fixture to be sure).
3. **Ranges whose `rangeToEndpoint` entries repeat a replica set in different endpoint
   order**: they must land in one group (replicas sorted before hashing). Pin in Task 4 with a
   Go-extra test.
4. **`segmentCountPerNode` 0**: default 64 per node. Covered by fixture cases.
5. **Parser inputs with brackets, quotes and spaces** (`"[ks1, 'ks2' ,(ks3)]"`): parsed to
   `ks1, ks2, ks3`. Pin in Task 2 (`TestSplitCommaListGoExtra`).

---

### Task 1: `internal/javahash` and its Java fixture

**Files:**
- Create: `go/internal/javahash/javahash.go`, `go/internal/javahash/javahash_test.go`
- Create: `go/internal/service/testdata/runservice/RunServiceFixture.java`, `README.md`,
  `fixture.json` (the `hash_orders` part now; `ring`/`cases` in Task 4; one program, rerun then)

- [ ] **Step 1:** Write `RunServiceFixture.java` with the `hash_orders` section; run it per the
  README (copy segmentgen's commands; add the JDK classes need nothing).
- [ ] **Step 2: Failing tests:** `TestStringHash`, `TestListHash`, `TestHashMapOrder`,
  `TestHashMapOrderWithCapacity`, `TestConcurrentHashMapOrder` over every fixture set (load
  `../service/testdata/runservice/fixture.json`), plus Review Focus 2.
- [ ] **Step 3:** Implement Decision 2. Run `go test ./internal/javahash -v` until green.
- [ ] **Step 4:** Commit: `go/javahash: emulate Java HashMap and ConcurrentHashMap iteration order (RGO-22)`.

### Task 2: Static helpers and parameter parsers

**Files:** Create `go/internal/service/repair_run_service.go`, `repair_run_service_test.go`.

- [ ] **Step 1: Failing tests:** `buildEndpointToRangeMapTest`, `buildReplicasToRangeMapTest`,
  `filterSegmentsByNodesTest`, `computeGlobalSegmentCountSubdivisionOkTest`,
  `computeGlobalSegmentCountSubdivisionNotOkTest`, `computeGlobalSegmentCountSingleTokenPerNodeTest`,
  `computeGlobalSegmentCount256TokenPerNodeTest`, `getTableNamesBasedOnParamFailTest`,
  `getTableNamesBasedOnParamNoMatchTest`, `getNodesToRepairBasedOnParamEmptyFailTest`,
  `getNodesToRepairBasedOnParamNoMatchFailTest`, `getDatacentersToRepairBasedOnParamTest`,
  plus Review Focus 5 and a `SortByRunState` Go-extra test (non-terminated first, then by ID).
- [ ] **Step 2:** Run; fails. **Step 3:** Implement. **Step 4:** Passes.
- [ ] **Step 5:** Commit: `go/service: port RepairRunService helpers and parameter parsers (RGO-22)`.

### Task 3: Segment generation, replicas, registration

- [ ] **Step 1:** Fix `allTokensHaveBeenCoalesced` per Decision 5; commit
  `go/service: return IllegalStateError from allTokensHaveBeenCoalesced, as Java (RGO-22)`.
- [ ] **Step 2: Failing tests:** `generateSegmentsFail1Test`, `generateSegmentsTest`,
  `generateSegmentsTestEmpty`, `failRepairRunCreationTest`, `failIncrRepairRunCreationTest`,
  `getDCsByNodeForRepairSegmentPath1Test`, `getDCsByNodeForRepairSegmentFailPathTest`,
  `createRepairSegmentsForIncrementalRepairTest`, `getClusterNodesFailTest` (21 with Task 2),
  plus Go-extra: `RegisterRepairRun` full and incremental happy paths store a run whose
  `SegmentCount`, `Tables` (from `GetTablesToRepair`), cause default and segments match.
- [ ] **Step 3:** Run; fails. **Step 4:** Implement per Decisions 3–5. **Step 5:** Passes.
- [ ] **Step 6:** Commit: `go/service: port RepairRunService segment generation and run registration (RGO-22)`.

### Task 4: Java ring fixture

- [ ] **Step 1:** Add the `ring` and `cases` sections to `RunServiceFixture.java`; regenerate
  `fixture.json` (the `hash_orders` part stays identical: fixed seed); document in `README.md`.
- [ ] **Step 2: Failing test** `TestRepairRunService_javaRingFixture` (Decision 6) and the Review
  Focus 3 Go-extra test.
- [ ] **Step 3:** Fix any mismatch in Go (never in the fixture). Passes.
- [ ] **Step 4:** `make lint test build` in `go/` passes.
- [ ] **Step 5:** Commit: `go/service: check RepairRunService segments against Java on a 6-node, 2-DC ring (RGO-22)`.
