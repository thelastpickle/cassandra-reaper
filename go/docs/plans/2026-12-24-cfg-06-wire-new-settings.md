# CFG-06 Use the settings that used to be hard-coded Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** the top-level `repairThreadCount`, `clusterTimeoutInDays`, `segmentCount` and
`autoScheduling.subrangeIncrementalRepair` that CFG-05 reads into `Config` reach the code that
Java reads them in, and no hard-coded copy of their defaults is left outside `internal/config`.

**Architecture:** plain wiring. Each consumer reads `appCtx.Config` (or the facade config built
from it) where Java reads `context.config`. In env mode `Load` gives Java's getter defaults
(`RepairThreadCount` 1, `ClusterTimeoutInDays` 7, `SegmentCount` 0,
`AutoScheduling.SubrangeIncrementalRepair` false), so Docker behavior is unchanged.

**Tech Stack:** Go. Java reference: master `86623305` (`git show 86623305:<path>`).

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` ("What each key does"), ticket
`go/docs/tickets/cfg/CFG-06-wire-new-settings.md` (its "Note from CFG-05" is binding), ledger
`go/docs/tickets/cfg/LEDGER.md`.

## Global Constraints

- Shared names (ledger, CFG-05): `Config.SegmentCount`, `RepairThreadCount`,
  `ClusterTimeoutInDays`, `RepairRunThreadCount`; CFG-05 also added
  `Config.AutoScheduling.SubrangeIncrementalRepair`. Do not rename them.
- Ports stay translations: keep the `// Java: <Class>.<method>` comments, change only the value
  read.
- `internal/service` and `internal/api` tests share one package each: list the existing test
  helpers first (`grep -h '^func ' go/internal/api/*_test.go go/internal/service/*_test.go`) and
  reuse them; never redeclare one.
- No new module. `make lint test build` green in `go/`; `go test -race -count=10` on the touched
  `internal/service` tests. Commit prefix `go/api:`, `go/service:`, `go/cmd:` per package; each
  message ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Work on branch `cfg-06-wire-new-settings`. Do not merge or push.

## Merged facts to use (CFG-10)

- API records are named (`io.cassandrareaper.resources.RepairRunResource` for `getSegments`'s
  debug line); assert on records with `loggingtest.NewRecorder()`. `internal/api`'s `TestMain`
  sets `time.Local = time.UTC`; never write `time.Local` in a test.

## Java sites (master `86623305`)

| Setting | Java | Go today | Go after |
|---|---|---|---|
| `repairThreadCount` | `RepairRunResource` l. 449, `RepairScheduleResource` l. 369: `repairThreadCountParam.orElse(context.config.getRepairThreadCount())` | `defaultRepairThreadCount = 1` in `internal/api/repair_run.go:38`, used in `repair_run.go` and `repair_schedule.go` | `r.appCtx.Config.RepairThreadCount`; the constant goes |
| `repairThreadCount` | `ClusterRepairScheduler.createRepairSchedule`: `.repairThreadCount(context.config.getRepairThreadCount())` | `autoSchedulingRepairThreadCount = 1` in `internal/service/cluster_repair_scheduler.go` | `appCtx.Config.RepairThreadCount` |
| `autoScheduling.subrangeIncrementalRepair` | `ClusterRepairScheduler.createRepairSchedule`: `context.config.getAutoScheduling().subrangeIncrementalRepair()` | `autoSchedulingSubrangeIncrementalRepair = false` | `appCtx.Config.AutoScheduling.SubrangeIncrementalRepair` |
| `clusterTimeoutInDays` | `ClusterFacade` l. 976: `.minusDays(context.config.getClusterTimeoutInDays())` | `ClusterFacadeConfig.ClusterTimeoutInDays` never set by `cmd/reaper/app.go` (0 → fallback 7) | `cmd/reaper/app.go` passes `cfg.ClusterTimeoutInDays`; the facade's fallback of 7 for 0 stays (ticket) |
| `segmentCount` | `RepairRunResource.getSegments`: the debug line prints `context.config.getSegmentCount()` as "configured value" | prints `SegmentCountPerNode` | prints `r.appCtx.Config.SegmentCount`, as Java does (a Java quirk kept on purpose: the message reads "configured value" and Java prints the deprecated `segmentCount`) |
| `numberOfRunsToKeepPerUnit`, `percentRepairedCheckIntervalMinutes` | `PurgeService`, `Heart`, `SchedulingManager` read `context.config` | already read `appCtx.Config` | confirm only; remove any hard-coded copy found |

## Review Focus

1. **`clusterTimeoutInDays: 0` in a file** gives Java a zero-day timeout (a failed contact marks
   an ACTIVE cluster UNREACHABLE at once); Go keeps the facade's fallback to 7 for 0, as the
   ticket says. This is a deviation for file mode (not on until CFG-16): write it in the commit
   message and the report, with a test that pins today's behavior (`0` → 7) so a later change is
   deliberate.
2. **A request with `repairThreadCount` present** must still win over the config, including an
   explicit value equal to the default and the existing validation of out-of-range values
   (whatever `repair_run.go` checks today must keep its errors). Task 1.
3. **An existing repair unit** matched by `RepairUnitService` with a different thread count: the
   configured default changes which unit a request without the parameter matches. Java's
   behavior follows from the same builder; a test creates a unit with 1, sets the config to 4,
   and checks that a request without the parameter creates or reuses exactly as Java's
   `getOrCreateRepairUnit` would (read it; do not guess). Task 1.
4. **Auto-scheduling with `subrangeIncrementalRepair: true` but `incremental: false`**: the unit
   builder makes `IncrementalRepair` true (`*b.IncrementalRepair || *b.SubrangeIncrementalRepair`
   in `core.RepairUnitBuilder.Build`). The test asserts the stored unit's flags. Task 2.
5. **Env mode unchanged**: a `cmd/reaper` or `internal/config` test proves `Load` of an empty
   environment still gives 1, 7, 0 and false, so Docker behaves as before. Task 3.

---

### Task 1: The API reads `RepairThreadCount`

**Files:**
- Modify: `go/internal/api/repair_run.go` (remove `defaultRepairThreadCount`, `getSegments`'s
  debug line), `go/internal/api/repair_schedule.go`; tests in the existing
  `repair_run_test.go` / `repair_schedule_test.go`.

- [ ] **Step 1: Failing tests:**
  - `TestAddRepairRun_repairThreadCountFromConfig`: `Config.RepairThreadCount = 4`; `POST
    /repair_run` without `repairThreadCount` stores a unit with 4; with `repairThreadCount=2`,
    2.
  - `TestAddRepairSchedule_repairThreadCountFromConfig`: the same for `POST /repair_schedule`.
  - `TestAddRepairRun_existingUnitWithOtherThreadCount` (Review Focus 3).
  - `TestGetSegments_debugLinePrintsSegmentCount`: with `SegmentCount = 5`,
    `SegmentCountPerNode = 64` and a given count of 10, the debug record reads
    `using given segment count 10 instead of configured value 5`.
- [ ] **Step 2:** `go test ./internal/api -run 'RepairThreadCountFromConfig|ExistingUnitWithOtherThreadCount|DebugLinePrintsSegmentCount'`: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `go test ./internal/api`: PASS.
- [ ] **Step 5: Commit** (`go/api: repairThreadCount and segmentCount from the config (CFG-06)`).

### Task 2: Auto-scheduling reads the config

**Files:**
- Modify: `go/internal/service/cluster_repair_scheduler.go` (remove both constants); its test
  file.

- [ ] **Step 1: Failing tests:** `TestClusterRepairScheduler_unitFromConfig`: with
  `RepairThreadCount = 3` and `AutoScheduling.SubrangeIncrementalRepair = true`, the schedule's
  unit has 3 threads, subrange true and incremental true (Review Focus 4); with the defaults, 1
  and false.
- [ ] **Step 2:** Run: FAIL. **Step 3:** Implement. **Step 4:** `go test -race -count=10 ./internal/service -run ClusterRepairScheduler`: PASS.
- [ ] **Step 5: Commit** (`go/service: auto-scheduling unit settings from the config (CFG-06)`).

### Task 3: `cmd/reaper` passes `ClusterTimeoutInDays`; the grep

**Files:**
- Modify: `go/cmd/reaper/app.go`; tests in `go/internal/management/cluster_facade_test.go`
  and `cmd/reaper` as fits.

- [ ] **Step 1: Failing tests:**
  - in `internal/management`: a facade with `ClusterTimeoutInDays: 2` marks an ACTIVE cluster
    whose `LastContact` is 3 days old UNREACHABLE on a failed connection, and keeps one 1 day old
    ACTIVE; with 0, the 7-day fallback (Review Focus 1). Reuse the existing
    `cluster_facade_test.go` helpers for the unreachable path.
  - in `cmd/reaper` (or wherever the facade config is built, if extracted into a small function
    to make it testable): `cfg.ClusterTimeoutInDays` reaches `ClusterFacadeConfig`.
  - `TestLoad_newSettingsDefaults` in `internal/config` if no existing test pins `Load`'s 1, 7,
    0, false (Review Focus 5).
- [ ] **Step 2:** Run: FAIL. **Step 3:** Implement. **Step 4:** PASS.
- [ ] **Step 5:** Acceptance grep, from `go/`:
  `grep -rnE 'RepairThreadCount\s*=\s*1|ClusterTimeoutInDays\s*=\s*7|SubrangeIncrementalRepair\s*=\s*false|NumberOfRunsToKeepPerUnit\s*=|PercentRepairedCheckIntervalMinutes\s*=' --include='*.go' internal cmd | grep -v _test.go | grep -v '^internal/config/'`
  finds only the facade's documented fallback (`defaultClusterTimeoutInDays`). Put the command
  and its output in the commit message.
- [ ] **Step 6: Commit** (`go/cmd: pass clusterTimeoutInDays to the cluster facade (CFG-06)`).

### Task 4: Docs and self-review

- [ ] **Step 1:** `go/docs/configuration.md`: the rows for these keys say they take effect (they
  were documented by CFG-05 as read; adjust the wording), and the `clusterTimeoutInDays: 0`
  deviation.
- [ ] **Step 2:** `cd go && make lint test build`: green.
- [ ] **Step 3:** Self-review against the ticket's acceptance criteria and the Review Focus.
- [ ] **Step 4: Commit** (`go/docs: CFG-06 configuration rows`).

## Report

Status `done` or `blocked`, head commit, deviations from Java (expected: `clusterTimeoutInDays:
0`), judgment calls, and notes for later tickets.
