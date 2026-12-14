# RGO-22: RepairRunService

**Estimate:** 2d · **Depends on:** RGO-06, RGO-21 · **Spec:** Architecture → Repair engine; Anti-goal "which segments are generated"

## Scope
`internal/service/repair_run_service.go`, translating `service/RepairRunService.java` (494 lines):
- `registerRepairRun(cluster, unit, cause, owner, segmentsPerNode, parallelism, intensity, adaptive)`:
  creates a run with its segments in one storage call.
- `generateSegments`, which calls SegmentGenerator (RGO-06), and
  `computeGlobalSegmentCount` with its subdivision rules (single token vs 256 vnodes).
- `buildEndpointToRangeMap`, `buildReplicasToRangeMap`, `filterSegmentsByNodes`.
  **Order matters:** `SegmentGenerator.GenerateSegments` (RGO-06) takes `[]ReplicaRanges` and coalesces
  in slice order. Java's order comes from two hash maps: the `HashMap` in
  `HttpCassandraManagementProxy.getRangeToEndpointMap` sets range order within a replica group, and the
  `ConcurrentHashMap` in `buildReplicasToRangeMap` sets group order. Decide here whether to reproduce
  that iteration order or choose a deterministic one (and list it as a deviation); the acceptance
  criterion below fails otherwise.
- `createRepairSegmentsForIncrementalRepair`: one segment per node; host IDs from
  `getEndpointToHostId`.
- `getDCsByNodeForRepairSegment`, `getClusterNodes`
- the parameter parsers the resources use: `getTableNamesBasedOnParam`,
  `getNodesToRepairBasedOnParam`, `getDatacentersToRepairBasedOnParam`. Keep the error messages
  verbatim; they reach the API.
- `getSegmentsPerNode` default handling, if present.

## Tests
Port all of `RepairRunServiceTest` (21 cases).

## Acceptance criteria
- 21/21 cases pass.
- For a recorded 6-node, 2-DC, 16-vnode ring (fixture shared with RGO-06), Go and Java produce
  the same segments for the same unit and settings. Write a Java helper that dumps the segment
  list to JSON, commit the output, and compare.
