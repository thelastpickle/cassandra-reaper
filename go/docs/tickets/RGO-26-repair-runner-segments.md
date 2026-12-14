# RGO-26: RepairRunner, segment selection and node readiness

**Estimate:** 2d · **Depends on:** RGO-25 · **Spec:** Anti-goals (when segments run, intensity, pending compactions, busy hosts)

## Scope
Part 2 of `service/RepairRunner.java`. Translate:
- `okToRepairSegment(...)` (static)
- `startNextSegment()` (lines 613–720): free-segment selection through `getNextFreeSegments`,
  segment ordering, coalescing, and how many segments start per tick
- `getNodeMetrics(node, ...)`: pending compactions per node, and the LOCAL vs remote DC rule
  (`nodeIsDirectlyAccessible`)
- `nodesReadyForNewRepair(...)`: busy-host checks, the `maxPendingCompactions` threshold,
  already-running repairs
- `getNodesInvolvedInSegment(dcByNode)`
- `repairSegment(...)` (lines 835–930): coordinator choice, the `filterPotentialCoordinatorsByDatacenters`
  call, creating and submitting the SegmentRunner, and the intensity delay
- `filterPotentialCoordinatorsByDatacenters`, `getNodeDatacenterPair`

Keep the calls to `detectAndHandleTopologyChange` at the same points, stubbed until RGO-27.

## Tests
Port:
- `RepairRunnerTest`: `testResumeRepair`, `testTooManyPendingCompactions`, `getNoSegmentCoalescingTest`,
  `getSegmentCoalescingTest`, `testSubrangeIncrementalRepair`, `isItOkToRepairTest`,
  `getNodeMetricsInLocalDcAvailabilityForRemoteDcNodeTest`, `getNodeMetricsInLocalDcAvailabilityForLocalDcNodeTest`
- `RepairRunnerHangingTest.testHangingRepair`
- `RepairRunnerIncrementalReplicasTest.testNonSubrangeIncrementalUsesBaseRangeReplicas`

## Acceptance criteria
- All 16 `RepairRunnerTest` cases, across RGO-25 and this ticket, plus the hanging and
  incremental-replicas tests, pass under `-race`.

## Note from RGO-19
- `EndpointSnitchInfoProxy.create(coordinator).getDataCenter(host)` is
  `facade.SnitchInfo().GetDataCenter(ctx, proxy, host)`; the no-argument `getDataCenter()` is
  `GetDataCenterOfProxy(ctx, proxy)`. An unknown host is an error, not cached.
- `ClusterFacade.ListActiveCompactions(ctx, cluster, node)` takes the cluster, since `core.Node`
  has only `ClusterName`. With `LOCAL` availability and the node's DC not accessible it returns an
  error (Java's distributed-storage branch is dropped); `getNodeMetrics` should treat that as Java
  treats its exceptions there.
- `ListCompactionStatsDirect` returns `PendingCompactions` = -1 when the proxy can't read it.
