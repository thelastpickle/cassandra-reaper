# RGO-24 SegmentRunner Handling Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Finish `SegmentRunner`: port `tryClearSnapshots` (with the Management API's
`clearSnapshots` restored to the trimmed client), and port the nine remaining
`SegmentRunnerTest` cases, fixing whatever they find in the notification state machine and the
intensity delay that RGO-23 already ported.

**Architecture:** RGO-23 ported everything but `tryClearSnapshots` (see its "Note from RGO-23" in
the ticket). This ticket: (1) restores one Management API operation end to end (generated client,
`CassandraManagementProxy.ClearSnapshot`, HTTP proxy, `FakeProxy`); (2) replaces the
`tryClearSnapshots` stub; (3) ports the tests.

**Tech Stack:** Go 1.26 stdlib; `internal/management` (+ `mgmtapi`, `httpproxy`),
`internal/service`, `internal/testutil/enginetest`.

**Spec:** `go/docs/tickets/RGO-24-segment-runner-handling.md` (read its "Note from RGO-23");
README "Porting rules" and "Ported tests"; `go/internal/management/mgmtapi/SOURCE.md`.

Java sources: `service/SegmentRunner.java` (`handle`, `handleJmxNotificationForCassandra22`,
`tryClearSnapshots`, `intensityBasedDelayMillis`), `management/SnapshotProxy.java`
(`clearSnapshot(String repairId, String keyspaceName)`),
`management/http/HttpCassandraManagementProxy.clearSnapshot`, `service/SegmentRunnerTest.java`
(`successTest`, `failureTest`, `outOfOrderSuccessCass22Test`, `outOfOrderFailureTestCass22`,
`testIntensityBasedDelayIsApplied`, `testIntensityBasedDelayExceptionHandling`,
`failComputingIntensityDelayTest`, `clearSnapshotTest`, `clearSnapshotFailTest`).

Merged Go code to read first: `internal/service/segment_runner.go` and `segment_runner_test.go`
(fixture: `newSegmentRunnerFixture`, `fakeSegmentParent` with its `triggered` channel,
`shortSleeps`, `progress`, `checkNoGoroutineLeak`, `resetSegmentRunners`, `assertState`,
`assertLocksReleased`); `internal/management/proxy.go`, `httpproxy/proxy.go`,
`httpproxy/repair.go`; `internal/testutil/enginetest/proxy.go`; `mgmtapi/gen/operations.txt`,
`dropped.txt`, `generate.sh`.

## Global Constraints

- **Branch.** `rgo-24-segment-runner-handling`, already created from `go-rewrite`, with this plan
  committed. Commits: `go/management: ... (RGO-24)`, `go/service: ... (RGO-24)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Porting rule 1 for the service code; exact log texts.
- Tests: `TestSegmentRunner_<javaName>`, Java's inputs and assertions, `-race`, leak-checked, not
  flaky at `-race -count=10`.
- Never redeclare an existing `service` test helper name (`grep -h '^func ' go/internal/service/*_test.go`).
- No new dependencies. The regenerated client must pass `make mgmtapi-check`.

## Decisions (builder's calls)

1. **Keep `tryClearSnapshots`** (the ticket's rule: it calls a Management API operation,
   `clearSnapshots` = `DELETE /api/v0/ops/node/snapshots`, so restore it). It is repair
   behavior: it removes snapshots a failed repair session left behind. Move `clearSnapshots` from
   `mgmtapi/gen/dropped.txt` to `operations.txt`, run `make mgmtapi` (needs java, curl; the
   generator jar is downloaded), update `SOURCE.md` (kept list with the reaching path
   `SegmentRunner.tryClearSnapshots` → `SnapshotProxy.clearSnapshot` →
   `HttpCassandraManagementProxy.clearSnapshot`; dropped list), and check with `make mgmtapi-check`.
2. **Proxy method:**

   ```go
   // CassandraManagementProxy gains:
   ClearSnapshot(ctx context.Context, snapshotName string, keyspaces ...string) error // Java: clearSnapshot(String, String...) throws IOException
   ```

   HTTP proxy: `ClearSnapshots(ctx).SnapshotNames([]string{name}).Keyspaces(keyspaces).Execute()`
   (use the generated builder's actual names); on error log Error `"Failed to clear snapshots"`
   and return the error wrapped (Java `IOException(ae)`). Update the "Dropped members" comment in
   `proxy.go` (only `listSnapshots`, `takeSnapshot`, `takeColumnFamilySnapshot` stay dropped).
   `FakeProxy` gains `ClearSnapshotFn` with the same recording as other methods. Every other
   implementer (test proxies in `internal/management`) gets the method.
3. **`SnapshotProxy.clearSnapshot(repairId, keyspace)`** becomes an unexported service helper
   `clearSnapshot(ctx context.Context, proxy management.CassandraManagementProxy, repairID, keyspace string) error`
   (`// Java: SnapshotProxy.clearSnapshot(String, String)`): empty `repairID` →
   `&IllegalArgumentError{"repairId cannot be null or empty string"}`; proxy error → Error log
   `"failed to clear snapshot <id> in keyspace <ks>"` and nil (Java catches `IOException`).
   The rest of `SnapshotProxy` stays dropped.
4. **`tryClearSnapshots(ctx, message)`**: `parseRepairID(message)`; if non-empty, for each
   potential coordinator: `Storage.ClusterDao().GetCluster(clusterName)` then
   `clusterFacade.ConnectEndpoints(ctx, cluster, []string{node})`, then `clearSnapshot`. A
   `ConnectEndpoints` error (Java ReaperException) logs Warn
   `"Failed to clear snapshot after failed session for host <node>, keyspace <ks>: <msg>"` and
   continues. A storage error (Java RuntimeException, not caught) stops the loop: return it, and
   `Handle` logs it at Error as RGO-23 does for other storage errors. Signature:
   `tryClearSnapshots(ctx context.Context, message string) error`; update the caller.
5. **Empty progress.** The HTTP proxy always passes a non-nil progress (`httpproxy/repair.go`,
   the only `Handle` caller). Add a comment on `handleJmxNotificationForCassandra22`: only the
   progress path is reachable through the Management API; the Cassandra-2.2 naming is kept so the
   `Cass22` tests port 1:1.
6. **Intensity tests use real time.** Java's `testIntensityBasedDelayIsApplied` measures real
   elapsed time against `DateTime.now()` timestamps. Its Go port sets
   `ctx.Clock = testutil.RealClock{}` so stored start/end times are real, keeps Java's simulated
   repair duration and intensity, and shrinks `intensityDelayTick` (not the delay itself). Keep
   Java's tolerance bounds. `testIntensityBasedDelayExceptionHandling`: Java interrupts the
   thread; Go cancels `ctx` during the delay and asserts `Run` returns promptly and the locks are
   released. `failComputingIntensityDelayTest`: `0, nil` (Note from RGO-23).
7. **Test mechanics** as in RGO-23: `FakeProxy.TriggerRepairFn` starts a goroutine that waits on
   `fakeSegmentParent.triggered`, then calls `Handle` in Java's notification order. Java's
   `verify(jmx, times(1)).clearSnapshot(any(), any())` → `proxy.CallCount("ClearSnapshot") == 1`;
   `clearSnapshotFailTest` (connect fails) → the proxy's count is 0. Use the merged method name
   in `CallCount`.
8. **Fixes the tests demand** in `Handle`/`handleJmxNotificationForCassandra22`/
   `intensityBasedDelayMillis` are in scope, each with a line in the commit message. A fix that
   would change repair behavior compared with Java means the port was wrong: match Java.

## Review Focus

1. **SUCCESS after the segment already timed out** (`segmentFailed` set): no DONE write; covered
   by `failureTest`/out-of-order tests; add `TestSegmentRunner_successAfterTimeoutGoExtra` if no
   ported test covers it.
2. **ERROR then COMPLETE**: the segment is postponed exactly once, fail count +1, locks released,
   `ClearSnapshot` attempted when the message carries a repair UUID. Pin in `failureTest`'s port
   (assert the snapshot call too).
3. **Duplicate SUCCESS or duplicate COMPLETE**: logged at Error, state unchanged, no panic.
   Add `TestSegmentRunner_duplicateNotificationsGoExtra`.
4. **Management API error on clear snapshots**: logged, no effect on segment state. Covered by
   `clearSnapshotTest` (the proxy fails).
5. **`intensity` of 1**: delay 0. Covered by `failComputingIntensityDelayTest`.

---

### Task 1: Restore `clearSnapshots` in the Management API layer

**Files:** `go/internal/management/mgmtapi/gen/{operations.txt,dropped.txt}`,
regenerated `go/internal/management/mgmtapi/*`, `SOURCE.md`; `go/internal/management/proxy.go`;
`go/internal/management/httpproxy/proxy.go` (+ test); `go/internal/testutil/enginetest/proxy.go`
(+ test); other test proxies in `internal/management`.

- [ ] **Step 1: Failing test** `TestProxy_ClearSnapshot` in `httpproxy/proxy_test.go` (follow the
  file's existing HTTP test-server style): request is `DELETE /api/v0/ops/node/snapshots` with
  `snapshotNames=<id>` and `keyspaces=<ks>`; a 500 returns an error.
- [ ] **Step 2:** Regenerate per Decision 1; implement Decision 2.
- [ ] **Step 3:** `go test ./internal/management/... ./internal/testutil/...` and
  `make mgmtapi-check` pass.
- [ ] **Step 4:** Commit: `go/management: restore clearSnapshots for SegmentRunner.tryClearSnapshots (RGO-24)`.

### Task 2: `tryClearSnapshots`

- [ ] **Step 1: Failing tests** `TestSegmentRunner_clearSnapshotTest`,
  `TestSegmentRunner_clearSnapshotFailTest`.
- [ ] **Step 2:** Implement Decisions 3–5.
- [ ] **Step 3:** Pass.
- [ ] **Step 4:** Commit: `go/service: port SegmentRunner.tryClearSnapshots (RGO-24)`.

### Task 3: Remaining SegmentRunner tests

- [ ] **Step 1: Failing or passing tests** `successTest`, `failureTest`,
  `outOfOrderSuccessCass22Test`, `outOfOrderFailureTestCass22`, `testIntensityBasedDelayIsApplied`,
  `testIntensityBasedDelayExceptionHandling`, `failComputingIntensityDelayTest`, plus Review Focus
  1 and 3.
- [ ] **Step 2:** Fix what they find (Decision 8).
- [ ] **Step 3:** `go test -race ./internal/service -run 'TestSegmentRunner' -count=10` passes; the
  file holds all 14 Java cases (`grep -c '^func TestSegmentRunner_[a-z]' ...`, Go-extra ones end
  in `GoExtra`).
- [ ] **Step 4:** `make lint test build` in `go/` passes.
- [ ] **Step 5:** Commit: `go/service: port the remaining SegmentRunnerTest cases (RGO-24)`.
