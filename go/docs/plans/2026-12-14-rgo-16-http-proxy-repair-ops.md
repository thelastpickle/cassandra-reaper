# RGO-16 HTTP Management Proxy: Repair Trigger, Job Poller, Notifications Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Start a repair through the Management API and deliver its job's status changes to a
`RepairStatusHandler` with Java's exact semantics: new changes only, in order per repair,
surviving concurrent removal, malformed jobs and unknown statuses.

**Architecture:**
- `internal/management/repair_status.go`: `ProgressEventType` (Cassandra's enum) and the
  `RepairStatusHandler` interface; `CassandraManagementProxy` gains `TriggerRepair` and
  `RemoveRepairStatusHandler`.
- `internal/management/httpproxy/repair.go`: `TriggerRepair`, `RemoveRepairStatusHandler`, the job
  poller (`StartJobPoller`, `notificationsTracker`, `processJobEntry`, `dispatchNotification`).
- `internal/management/httpproxy/executor.go`: `serialExecutor`, Java's
  `Executors.newSingleThreadExecutor()` (one goroutine, unbounded FIFO, `shutdown`).

**Tech Stack:** Go 1.26 stdlib, `internal/management/mgmtapi` (RGO-13), `internal/core`. Java 17 and
the built Reaper jar for capturing Java's request bodies; Docker for recording a real job payload.

**Spec:** `go/docs/tickets/RGO-16-http-proxy-repair-ops.md`; README porting rules 2 and 3.

Java sources:
- `src/server/src/main/java/io/cassandrareaper/management/http/HttpCassandraManagementProxy.java`:
  `DEFAULT_POLL_INTERVAL_IN_MILLISECONDS` (5000), `triggerRepair`, `removeRepairStatusHandler`,
  `scheduleJobPoller`, `notificationsTracker`, `processJobEntry`, `dispatchNotification`,
  `getJobStatus`.
- `src/server/src/main/java/io/cassandrareaper/management/http/models/JobStatusTracker.java`
- `src/server/src/main/java/io/cassandrareaper/management/RepairStatusHandler.java`
- `org.apache.cassandra.utils.progress.ProgressEventType` (START, PROGRESS, ERROR, ABORT, SUCCESS,
  COMPLETE, NOTIFICATION, in that order).
- `ReaperApplication.java` around line 451: the poller pool is `"JobStatusPoller"`, **2 threads**,
  shared by every proxy the factory creates.

Java tests (`HttpCassandraManagementProxyTest`): `testRepairProcessMapHandlers`,
`testTriggerRepairTokenRanges`, `testNotificationsTracker`,
`testNotificationsTrackerSurvivesRaceWithRemoveHandler`,
`testNotificationsTrackerSkipsJobWithNullStatusChanges`,
`testNotificationsTrackerSkipsUnknownProgressEventType`,
`testNotificationsTrackerSkipsMalformedJobId`.

Existing Go code: `httpproxy.Proxy`/`New(host, client, metrics)` and `proxy_test.go`'s `fakeAPI`
(package-internal tests, `newFakeAPI`, `json`, `fail`, `file`, recorded `calls`);
`core.RepairType` (`IsFull`, `IsSubrange`), `core.RepairParallelism.Name()` (wire values
`sequential`/`parallel`/`dc_parallel`), `core.RingRange{Start, End *big.Int}`; generated
`mgmtapi.RepairRequest` (pointer optionals, `omitempty`), `Job{Id *string, StatusChanges
[]StatusChange}`, `StatusChange{Status, Message *string}`, `PutRepairV2`, `GetJobStatus(ctx).JobId(id)`
(`GET /api/v0/ops/executor/job?job_id=`). `testdata/record.sh` and `RECORDING.md` exist (RGO-15).

**Note on the ticket text.** The ticket says `handle(repairNo, Optional.empty(),
Optional.of(progressType), message, this)`. The current Java has four parameters:
`handle(repairNo, Optional.of(progressType), statusChange.getMessage(), this)`. Port the current
Java. Also the poller now catches per entry (Java's `notificationsTracker` try/catch around
`processJobEntry`), and `processJobEntry` parses the repair number from `job.getId()`, not from the
tracker key.

## Global Constraints

- **Branch.** `rgo-16-http-proxy-repair-ops`, already created from `go-rewrite`, with this plan
  committed. Commit per task: `go/management: ... (RGO-16)`, each ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Markers.** `// Java: HttpCassandraManagementProxy.<method>` above each port. Copy Java's
  comments (the ordering comment in `removeRepairStatusHandler`, the "cleaned up concurrently"
  comments in `dispatchNotification`).
- **Logging.** `slog.Default()`, Java's level and message text with its placeholders turned into
  attributes, e.g. Warn `Job returned null statusChanges in notificationsTracker, skipping` with
  `"jobId", jobId`.
- **Race.** Every test in this ticket passes under `go test -race`.
- No new dependencies.

## Decisions (builder's calls)

1. **Handler interface.**

   ```go
   // Java: RepairStatusHandler. progress nil is Java's Optional.empty().
   type RepairStatusHandler interface {
       Handle(repairNumber int, progress *ProgressEventType, message string, proxy CassandraManagementProxy)
   }
   type RepairStatusHandlerFunc func(int, *ProgressEventType, string, CassandraManagementProxy) // implements it
   type ProgressEventType int // ProgressEventStart … ProgressEventNotification, Java ordinal order
   func (t ProgressEventType) String() string                 // Java name()
   func ParseProgressEventType(s string) (ProgressEventType, error) // Java valueOf: exact, case-sensitive
   ```

   `SegmentRunner.handle` tests `progress.isPresent()`, so the optional stays. The HTTP proxy
   always passes a non-nil value; `StatusChange.Message` nil becomes `""`.
2. **Interface additions** (`CassandraManagementProxy`; remove the "Not yet here" header line):

   ```go
   TriggerRepair(ctx context.Context, keyspace string, repairParallelism core.RepairParallelism,
       columnFamilies []string, repairType core.RepairType, datacenters []string,
       handler RepairStatusHandler, associatedTokens []core.RingRange, repairThreadCount int) (int, error)
   RemoveRepairStatusHandler(repairNo int)
   ```

   `columnFamilies` is sent in the given order (Java copies a `Collection` into an `ArrayList`).
   `datacenters` is accepted and **not sent**, as in Java.
3. **Request body.** `FullRepair = repairType.IsFull()`, `Keyspace`, `Tables = columnFamilies`,
   `RepairParallelism = Name()`, `RepairThreadCount = int32(repairThreadCount)`,
   `AssociatedTokens` = one `{Start, End}` per range when `IsSubrange()`, else empty. Tokens go
   through `javaLongValue(*big.Int) int64`: the low 64 bits in two's complement, as
   `BigInteger.longValue()` (do not rely on `big.Int.Int64`, whose result is undefined out of
   range). Gson omits nulls but writes empty lists as `[]`. The generated
   `RepairRequest.MarshalJSON` goes through `ToMap`, which keeps a **non-nil empty slice** (`IsNil`
   is false) and drops a nil one. So set `AssociatedTokens` and `Tables` to non-nil slices
   (`make(..., 0, n)`) and leave `Datacenters` nil. The captured bodies (Task 1) are the arbiter.
   If they disagree with this, match them and say so in the commit message.
4. **Errors in `TriggerRepair`.** A `PutRepairV2` failure returns
   `fmt.Errorf("Failed to trigger repair: %w", err)` (Java `ReaperException(e)`). Where Java lets
   an unchecked exception escape (nil response → NPE; `repairId` not `repair-<int32>` →
   `StringIndexOutOfBounds`/`NumberFormatException`), Go returns an error and registers nothing.
   Deviation, recorded in `repair.go`'s header. `repairNo` parses with
   `strconv.ParseInt(jobId[7:], 10, 32)` (Java `int`).
5. **State.** On `Proxy`, guarded by one `sync.Mutex`:
   `repairStatusHandlers map[int]management.RepairStatusHandler`,
   `jobTracker map[string]*jobStatusTracker` (`latestNotificationCount atomic.Int32`),
   `repairStatusExecutors map[int]*serialExecutor`. Registration uses Java's
   `putIfAbsent`/`putIfAbsent`/`put`. Each lookup in `dispatchNotification` is its own locked read,
   so the Java race windows (executor present, handler gone) stay reachable and are handled by the
   same null checks. Initialise the maps in `New` (its signature is unchanged).
6. **`serialExecutor`** (`executor.go`): `newSerialExecutor() *serialExecutor`,
   `submit(func()) error` (returns `errRejected` after `shutdown`, Java's
   `RejectedExecutionException`), `shutdown()` (stops accepting; already queued tasks still run,
   then the goroutine exits; idempotent). Unbounded FIFO (slice + `sync.Cond`, or mutex + signal
   channel): the ticket suggests a buffered channel, but a full channel would block the poller,
   which Java's unbounded queue never does. A panic inside a task is recovered and logged at Warn
   so the goroutine keeps serving (Java's executor survives a throwing task).
7. **Poller.**

   ```go
   const DefaultPollInterval = 5000 * time.Millisecond // Java DEFAULT_POLL_INTERVAL_IN_MILLISECONDS
   // StartJobPoller runs notificationsTracker with a fixed delay: first after 2*pollInterval, then
   // pollInterval after each pass ends, until ctx is done. sem, if non-nil, is acquired around each
   // pass: Java's JobStatusPoller pool (2 threads) shared by all proxies. RGO-18 creates it with cap 2.
   func (p *Proxy) StartJobPoller(ctx context.Context, pollInterval time.Duration, sem chan struct{})
   func (p *Proxy) notificationsTracker(ctx context.Context) // one pass; Java notificationsTracker().run()
   ```

   Java starts the poller in the constructor and never stops it; Go's `New` stays side-effect free
   and the factory (RGO-18) calls `StartJobPoller(factoryCtx, DefaultPollInterval, sem)` right
   after `New`. Cancelling ctx stops it (Java has no stop; deviation for lifecycle hygiene).
   `notificationsTracker` snapshots the tracker entries under the lock, then processes each with
   no lock held. `processJobEntry` returns `error`; `notificationsTracker` logs any error, and any
   recovered panic, with Java's Warn `Failed to process jobTracker entry in notificationsTracker,
   will retry on next poll` (`"key", jobId, "error", err`). Errors there: `GetJobStatus` failure
   (Java `RuntimeException(e)`), nil `Job` (Java NPE), `job.Id` numeric part outside int32 (Java
   `NumberFormatException`).
8. **Malformed id** is checked exactly as Java: nil, not prefixed `repair-`, or length ≤ 7 → Warn
   `Job has malformed id in notificationsTracker, skipping` and return nil. The count check
   (`current >= available` → return) comes **before** the id check, as in Java.

## Capturing Java's bodies (Task 1)

The acceptance criterion: bodies Go sends equal Java's, as JSON. Capture them from the real Java
code once.

- `go/internal/management/httpproxy/testdata/java/CaptureRepairRequests.java`, run as a
  single-file source program: `java -cp ../../../../../src/server/target/cassandra-reaper-5.2.0-SNAPSHOT.jar CaptureRepairRequests.java <outdir>`
  (paths relative to `testdata/java`; the jar is built, Java 17 is on the path). It starts a
  `com.sun.net.httpserver.HttpServer` on an ephemeral port that records each `PUT /api/v2/repairs`
  body and answers `{"repair_id":"repair-1"}`; builds a `DefaultApi` on an `ApiClient` with that
  base path; builds `HttpCassandraManagementProxy` through its test constructor (the one taking
  an `HttpMetricsProxy`; `null` node and metrics proxy, a `newSingleThreadScheduledExecutor` shut
  down at the end), and calls the real `triggerRepair` for each case below, writing
  `put_repair_v2_<case>.json`.
- Cases: `subrange_full` (PARALLEL, tables `[t1, t2]`, tokens `(-10, 10]` and `(100, 200]`, 1
  thread, datacenters `[dc1]`); `incremental` (SEQUENTIAL, `[t1]`, the same tokens, 2 threads);
  `subrange_incremental` (DATACENTER_AWARE, `[t1]`, tokens `(-10, 10]`, 4 threads); `no_tables`
  (PARALLEL, `[]`, SUBRANGE_FULL, tokens `(-10, 10]`, 1 thread); `token_overflow` (PARALLEL,
  `[t1]`, SUBRANGE_FULL, one range `(2^63 + 5, 2^64 - 1]` as `BigInteger`, 1 thread: pins
  `longValue()` truncation). Keep a `README.md` next to the program with the command and the jar
  version.
- If the jar lacks a class or the test constructor differs, adapt the program, not the cases. If it
  cannot be made to run, report `blocked`; do not hand-write "captured" bodies.

## Recording a real job (Task 1)

Extend `testdata/record.sh` (same image and digest) after the existing recordings: `PUT
/api/v2/repairs` with `{"keyspace":"reaper_test","tables":["t_stcs"],"full_repair":true,"repair_parallelism":"parallel","repair_thread_count":1,"associated_tokens":[]}`
→ `put_repair_v2_response.json`; then poll `GET /api/v0/ops/executor/job?job_id=<id>` until
`status` is no longer `RUNNING` (max 2 minutes) → `job_status_repair.json`. Re-run the script
(it re-records every file; the RGO-15 files must come out identical or differ only in values
that legitimately vary, e.g. host ids and tokens — if they change, update RGO-15's assertions
that read them). Update `RECORDING.md`. The recorded job must decode through `mgmtapi`; if the
server sends a field the spec lacks, add an `mgmtapi/gen/overrides.json` entry with its reason,
regenerate with `make mgmtapi`, keep `make mgmtapi-check` clean, and say so in the commit.

## Review Focus

1. **Out-of-order across repairs, in order within each** (ticket's `-race` test): 50 repairs,
   job statuses grown over several poll passes in shuffled order across jobs; each handler sees
   its repair's statuses in order, each exactly once. (Task 3.)
2. **Removal during dispatch**: `RemoveRepairStatusHandler` called from inside a handler and from
   another goroutine while passes run: no panic, no deadlock, no delivery after removal returns
   except tasks already queued (Java's `shutdown` semantics). (Task 3.)
3. **Poll pass failures are contained**: one job's `GetJobStatus` 500, an empty body, and an id
   `repair-99999999999` each log and leave the other jobs' notifications delivered in the same
   pass; the failing job is retried next pass (its count unchanged). (Task 3.)
4. **A panicking handler** doesn't stop later notifications for that repair or others. (Task 3.)
5. **Poller timing and stop**: with a short interval, the first pass happens no earlier than
   `2*interval`; cancelling ctx stops further `GetJobStatus` calls; a full semaphore delays the
   pass. (Task 3.)

## File Structure

```
go/internal/management/
  repair_status.go              create: ProgressEventType, RepairStatusHandler(Func)
  repair_status_test.go         create
  proxy.go                      modify: TriggerRepair, RemoveRepairStatusHandler, header
go/internal/management/httpproxy/
  executor.go, executor_test.go create: serialExecutor
  repair.go, repair_test.go     create: trigger, removal, poller, dispatch
  proxy.go                      modify: Proxy fields, New initialises maps, header
  testdata/java/                create: CaptureRepairRequests.java, README.md
  testdata/put_repair_v2_*.json captured (Java) / recorded (server)
  testdata/job_status_repair.json, record.sh, RECORDING.md   recorded / modify
go/docs/tickets/RGO-18-connection-factory.md   modify: "Note from RGO-16"
```

---

### Task 1: Capture Java bodies and record a real job

- [ ] **Step 1:** Write and run `CaptureRepairRequests.java` as above; commit its output.
- [ ] **Step 2:** Extend and run `record.sh`; update `RECORDING.md` (new files, which are Java
  captures vs server recordings).
- [ ] **Step 3:** `cd go && go test ./internal/management/...` still passes (re-recorded RGO-15
  files).
- [ ] **Step 4: Commit.** `go/management: capture Java repair requests and record a job payload (RGO-16)`.

### Task 2: Types, interface and `serialExecutor`

**Interfaces:** Produces decision 1's types, decision 2's interface methods, decision 6's executor.

- [ ] **Step 1: Write the failing tests.** `TestParseProgressEventType` (all seven names round-trip
  through `String`; `"start"` and `"TOTALLY_UNKNOWN_STATUS_XYZ"` error). `TestSerialExecutor_order`
  (1000 tasks run in submit order on one goroutine), `_shutdownDrains` (queued tasks run after
  `shutdown`; `submit` after it returns `errRejected`; second `shutdown` is a no-op),
  `_survivesPanic`, `_submitNeverBlocks` (10 000 submits while the first task blocks).
- [ ] **Step 2: Run them.** `cd go && go test -race ./internal/management/...` → build failure.
- [ ] **Step 3: Implement** `repair_status.go`, `executor.go`, and the interface methods. Add stub
  `TriggerRepair`/`RemoveRepairStatusHandler` to `*Proxy` only if needed to compile; Task 3
  replaces them in the same branch before its commit (no stub is ever committed: fold the
  interface change into Task 3's commit if simpler).
- [ ] **Step 4: Run them.** Expected: PASS.
- [ ] **Step 5: Commit.** `go/management: add ProgressEventType, RepairStatusHandler and the serial executor (RGO-16)`.

### Task 3: Trigger, removal and poller

**Interfaces:** Consumes Tasks 1–2. Produces `(*Proxy).TriggerRepair`, `RemoveRepairStatusHandler`,
`StartJobPoller`, `DefaultPollInterval`; `var _ management.CassandraManagementProxy = (*Proxy)(nil)`
holds with the full interface.

- [ ] **Step 1: Write the failing tests** (`repair_test.go`, extending `fakeAPI` with a body
  recorder for `PUT /api/v2/repairs` and per-job `GET /api/v0/ops/executor/job?job_id=…` responses
  that tests can change between passes):
  - The seven Java cases as `TestHttpCassandraManagementProxy_<javaName>`, same inputs and
    assertions. Java's swap to a direct executor becomes waiting for the handler (a channel per
    call, with a timeout) before asserting counts; `SurvivesRaceWithRemoveHandler` blocks the fake
    server's job handler until `RemoveRepairStatusHandler` returns, then checks the pass returns,
    the handler was not called, and a second repair still gets its START.
  - `TestTriggerRepair_javaBodies`: for each Task 1 capture, the same call in Go sends a body
    JSON-equal to the file (unmarshal both into `any`, `reflect.DeepEqual`).
  - `TestTriggerRepair_subrangeTokens`: SUBRANGE_* sends the tokens, INCREMENTAL sends none
    (ticket test), datacenters never sent.
  - `TestTriggerRepair_errors`: 500 → error, nothing registered; empty body, `repair-x`,
    `repair-`, `bad` → error, nothing registered.
  - `TestNotificationsTracker_recordedJob`: the recorded `job_status_repair.json` delivers its
    status changes in order with their messages.
  - Review Focus 1–5, one test each.
- [ ] **Step 2: Run them.** Expected: build failure.
- [ ] **Step 3: Implement `repair.go`** per decisions 3–8, and the `Proxy` fields/`New` change.
- [ ] **Step 4: Run them.** `cd go && go test -race -count=3 ./internal/management/... -v`. Expected: PASS.
- [ ] **Step 5:** Add "Note from RGO-16" to `RGO-18-connection-factory.md`: call
  `StartJobPoller(ctx, httpproxy.DefaultPollInterval, sem)` for each proxy created, `sem` one
  shared `make(chan struct{}, 2)` (Java's `JobStatusPoller` pool), ctx cancelled on factory
  shutdown.
- [ ] **Step 6: Commit.** `go/management: port repair trigger, job poller and notifications (RGO-16)`.

### Task 4: Final check

- [ ] **Step 1: Map the ticket.** Every scope bullet and every listed Java test maps to a Go test.
- [ ] **Step 2: Run the gate.** `cd go && make lint test build` exits 0 (coverage gate included).
- [ ] **Step 3: Report.** Status, head commit, deviations (decisions 4, 6, 7 and anything new),
  judgment calls (including decision 3's empty-list outcome), and notes for RGO-18
  (`StartJobPoller`), RGO-20 (the fake proxy implements `TriggerRepair`/`RemoveRepairStatusHandler`)
  and RGO-23 (`RepairStatusHandler.Handle` signature; the proxy delivers on a per-repair goroutine).
  Do not merge or push.
