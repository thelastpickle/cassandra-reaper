# Reaper in Go — tickets

Breakdown of [the design spec](../specs/2026-12-07-go-rewrite-design.md) into tickets of at most
2 ideal developer-days each. Every ticket is self-contained: it names the Java code to read, the Go
code to produce, and how to prove it is done. Read this README once before picking up a ticket.
It holds the conventions every ticket assumes.

Later epics have their own folder and ledger: [`cfg/LEDGER.md`](cfg/LEDGER.md) (Go reads
`cassandra-reaper.yml`).

## Conventions shared by every ticket

### Package layout (fixed in RGO-01, used by every other ticket)

```
go/
  go.mod                       module github.com/thelastpickle/cassandra-reaper/go (adjust in RGO-01 if needed)
  cmd/reaper/                  main, subcommands
  internal/config/             REAPER_* env parsing, defaults, startup guards
  internal/core/               domain types (Cluster, RepairUnit, RepairRun, RepairSegment, RepairSchedule, ...)
  internal/storage/            SQLite storage, DAOs, migrations (embedded copy of db/sqlite/*.sql)
  internal/management/         ICassandraManagementProxy equivalent, ClusterFacade, RepairStatusHandler
  internal/management/mgmtapi/ generated Management API client (trimmed)
  internal/management/httpproxy/  HttpCassandraManagementProxy, HttpMetricsProxy, connection factory
  internal/management/tlsstore/   JKS/PKCS12 loading and reload
  internal/service/            repair engine, one Go file per Java class (repair_runner.go, segment_runner.go, ...)
  internal/api/                HTTP handlers, one file per Java resource
  internal/api/view/           JSON view models (RepairRunStatus, ...)
  internal/auth/               users, roles, JWT, basic auth, webui guard
  internal/metrics/            Prometheus registry and Dropwizard-compatible naming
  internal/webui/              embedded UI assets
  internal/testutil/           fake management proxy, fixtures, clock
  contract/                    black-box contract suite (Java vs Go)
  e2e/                         end-to-end tests against real Cassandra
```

### Porting rules (from the spec's goals and anti-goals)

1. **Repair engine (`internal/service`) is a translation, not a redesign.** Keep Java method names
   (in Go casing), the same branches in the same order, the same log messages where they carry
   meaning. Put `// Java: RepairRunner.startNextSegment` above each ported method so reviewers can
   diff side by side. Any deviation must be written in the ticket plan or commit message with the reason.
2. **Everything else is written fresh in idiomatic Go** (HTTP, config, storage, Management API).
   Behavior at the edges (HTTP status codes, JSON, SQL encodings, env vars) must match Java exactly.
3. **Concurrency mapping.** Java `ScheduledExecutorService` / `ListeningExecutorService` / `Timer`
   become goroutines plus `context.Context` cancellation. Keep each pool size as a semaphore of the
   same size (see "Open decisions"). Locks that only existed for multi-instance coordination
   (leader election, `IDistributedStorage`) become in-process mutual exclusion with the same
   single-instance semantics. The `IDistributedStorage` branches are dropped, and each dropped
   branch gets a `// dropped: distributed-only` comment.
4. **Time.** Inject a clock (`internal/testutil` provides a fake) wherever Java calls
   `DateTime.now()` / `System.currentTimeMillis()` in the engine, so ported tests can control it.
5. **Dependencies.** Allowed without discussion: stdlib, `modernc.org/sqlite`,
   `github.com/prometheus/client_golang`, `github.com/golang-jwt/jwt/v5`, a small JKS/PKCS12 library
   (RGO-14), `go.yaml.in/yaml/v3` (the maintained successor of `gopkg.in/yaml.v3`; only
   `internal/config/yamldoc` imports it, to parse the config file), and a test-only assertion
   library if the team wants one. Anything else needs a line in the plan explaining why. No web
   framework, no ORM, no DI container.
6. **Logging.** `log/slog`, JSON or text handler chosen from `REAPER_LOGGING_*` (RGO-02).

### Ported tests

Ticket names like "port `SegmentRunnerTest`" mean: **every `@Test` method becomes a Go test with
the same name** (`TestSegmentRunner_timeoutTest` style is fine) and the same inputs and assertions.
Mockito mocks of storage become a real SQLite in-memory store (RGO-11) unless the test asserts on
interactions. Mocks of `ICassandraManagementProxy` become the fake from RGO-20. If a Java test case
only covers a dropped feature (JMX-only, Cassandra storage, distributed mode), skip it with
`t.Skip("dropped: <reason>")` so the skipped list stays visible.

Run the Java tests for reference: `mvn -pl src/server test -Dtest=SegmentRunnerTest`.

### Definition of done (every ticket)

- `go build ./...`, `go vet ./...`, `go test ./...` (with `-race` for `internal/service`) green in CI.
- Acceptance criteria of the ticket met and demonstrated by tests.
- No new dependency outside the allowed list without justification.
- The plan or commit messages list every intentional deviation from Java (should usually be "none").
- The ticket is merged into `go-rewrite`, not `master` (see below).

### Branching and integration

`go-rewrite` is the integration branch for the whole rewrite. Nothing in this ticket set targets
`master` directly.

- **Branch off `go-rewrite`.** Name the branch after the ticket: `rgo-NN-<short-name>`, for
  example `rgo-04-core-model`. Do not branch from `master`, and do not commit tickets directly on
  `go-rewrite`.
- **One ticket per branch.** When `make lint test build` passes, fast-forward merge the ticket branch
  into `go-rewrite` locally and push `go-rewrite`. There is no per-ticket PR. The `Go` CI job must be
  green on the pushed commit before the next ticket starts. If it's red, fix it on `go-rewrite`
  first. Tickets on independent tracks (see "Parallel tracks") can be in flight at the same time,
  each in its own branch or git worktree. Automated batches follow
  [the ticket automation design](../specs/2026-12-14-ticket-automation-design.md).
- **Depending on an unmerged ticket.** Wait for it to merge into `go-rewrite` and branch from
  there. If you can't wait, branch from the dependency's branch and rebase onto
  `go-rewrite` once the dependency merges.
- **Keeping up with Java.** Merge `master` into `go-rewrite` from time to time, and always after a
  change under `src/server/src/main/resources/db/sqlite/`, because the Go storage embeds those
  migrations. Record each sync in "Java changes synced" below.
- **Landing the rewrite.** `go-rewrite` is merged into `master` only once the contract suite
  (RGO-45 to RGO-47) passes against the Go server.
- **Remotes.** `thelastpickle/cassandra-reaper` is the upstream. Development may happen on a
  personal copy of the repository that holds `go-rewrite` too; keep its `master` in step with
  upstream (`git fetch origin && git push <fork> origin/master:master`).

### Java changes synced

Each merge of `master` into `go-rewrite`, with what the Java changes mean for Go.

| Date | Master commit | Java change | Effect on Go |
|---|---|---|---|
| 2026-12-18 | `5f81725d` (5.2.1) | #1757: Cassandra storage passes the schema agreement timeout (seconds) and interval (milliseconds) to the driver as Durations; before, `agreementTimeoutSeconds: 10` was a 10 ms timeout | None: Go refuses Cassandra storage, and `REAPER_CASS_SCHEMA_AGREEMENT_TIMEOUT` / `_INTERVAL` are only listed. If Cassandra storage ever comes to Go, read them as seconds and milliseconds |
| 2026-12-18 | `5f81725d` (5.2.1) | #1749 added `/prometheusmetrics`; #1771 reverted it | None (no net change) |
| 2026-12-18 | `5f81725d` (5.2.1) | #1746, #1741, #1772: Java dependency CVE bumps; the UBI image runs `microdnf update` and drops `python3-pip-wheel` | No port. Go side checked with `govulncheck` (now in the `Go` workflow) and Trivy |
| 2026-12-18 | `5f81725d` (5.2.1) | Dependabot bumps in `src/ui/theming/bootstrap` | None: `go/internal/webui/build.sh` builds `src/ui` only |
| 2026-12-18 | `5f81725d` (5.2.1) | 5.2.0 and 5.2.1 releases; master is `5.3.0-SNAPSHOT` | `testdata/java/live.sh` now finds the built jar by pattern. #1735 and #1690 were already in `go-rewrite` |

## Open decisions that affect tickets

| Decision | Status | Tickets affected | What tickets assume |
|---|---|---|---|
| Concurrency caps (spec "Open question") | **decided by the user, 2026-12-15** | RGO-03, RGO-25, RGO-26, RGO-30, RGO-34, RGO-41 | Keep `REAPER_MAX_PARALLEL_REPAIRS` and `REAPER_REPAIR_MANAGER_SCHEDULING_INTERVAL_SECONDS` exactly. Remove the `REAPER_REPAIR_RUN_THREADS` pool: one goroutine per RepairRunner and SegmentRunner; the variable is accepted and ignored with a warning. Remove internal pools (node metrics 10, Heart 64, CompactionProxy). Keep single-thread executors that order work. See the spec's "Open question" |
| Startup guards (spec "Builder's call, not yet confirmed") | proposed | RGO-03 | Refuse to start on unsupported configurations, as listed in RGO-03 |
| `GET /jwt` and logout | Java has neither; only `POST /login` exists (`AuthLoginResource`) | RGO-36 | Not implemented. The spec's "if Java exposes it" resolves to no |
| Token order of `GET /node/tokens/{clusterName}/{host}` | **decided by the user, 2026-12-16** | RGO-19, RGO-38, RGO-45 | Go keeps the facade's numeric ascending order; Java writes hash order. The contract suite compares the lists as sets |
| Java bugs in the engine | **decided by the user, 2026-12-16** | RGO-31, RGO-32, RGO-33, RGO-34, RGO-38, RGO-39, RGO-40, RGO-41, RGO-43 | Engine ports stay translations, but a clear Java bug is fixed, not carried over: the fix is a commented deviation (`Deviation (decision 2026-12-16)`) with a test of the correct behaviour. Fixed so far: the int-overflowed one-year window of `unfulfilledRepairSchedule` (RGO-31); `lastRun` overwritten from history although set (RGO-31); `cleanupMetricsRegistry` matching no real gauge name (RGO-32); auto-scheduling stopping for good after one cluster-listing failure (RGO-33); purge counting a run deleted twice (RGO-34); Heart skipping nodes through its shared percent-repaired timestamp (RGO-34); `DELETE /cluster` never refusing while runs are RUNNING (RGO-38); a NaN intensity accepted by `parseIntensity` (RGO-39); `PATCH /repair_schedule/{id}` resetting an omitted `adaptive` to false and `percent_unrepaired_threshold` to -1 (RGO-40); a due schedule starting a second run of its repair unit while a manual or other-schedule run of that unit is RUNNING or PAUSED (`SchedulingManager.repairRunBlocksSchedule`, decided by the user 2026-12-17, which restores Java's pre-#1672 rule); the HTTP proxy tracking repair number 0 (Cassandra's "nothing to repair") forever, so each later `repair-0` re-delivered COMPLETE to a stale handler and logged "illegal multiple 'COMPLETE'" every poll (`HttpCassandraManagementProxy.triggerRepair`, 2026-12-17); a due schedule postponed by an in-flight run of its repair unit losing its trigger, because the following activation was stored before the check, so it skipped a whole `scheduleDaysBetween` cycle (`SchedulingManager.manageSchedule`, decided by the user 2026-12-18: a postponed trigger stays due and fires on the first tick after the blocking run ends). Ports from now on fix such bugs the same way and list them in their report |
| `GET /webui` without trailing slash (web UI rewrite) | **decided, 2026-12-20** | RGO-42, RGO-47 | Go answers 302 with the relative `Location: webui/` (a URL prefix in front is kept); Java serves `index.html` there, whose relative `css/` and `js/` paths then miss. The contract case `webui-page-root` records it as an expected difference |

## Index

| ID | Title | Est. | Depends on |
|---|---|---|---|
| **Foundation** ||||
| [RGO-01](RGO-01-module-scaffold.md) | Go module scaffold, layout, CI job | 1d | — |
| [RGO-02](RGO-02-config-env.md) | Configuration from `REAPER_*` env vars | 2d | 01 |
| [RGO-03](RGO-03-startup-guards.md) | Startup guards and ignored-variable warnings | 0.5d | 02, 07 |
| [RGO-04](RGO-04-core-model.md) | Core domain model | 2d | 01 |
| [RGO-05](RGO-05-ringrange-segment.md) | RingRange, Segment, token math | 1d | 04 |
| [RGO-06](RGO-06-segment-generator.md) | SegmentGenerator | 1.5d | 05 |
| **Storage** ||||
| [RGO-07](RGO-07-sqlite-bootstrap.md) | SQLite bootstrap, migrations, encodings | 1.5d | 01 |
| [RGO-08](RGO-08-dao-cluster-unit.md) | Cluster and RepairUnit DAOs | 1.5d | 04, 07 |
| [RGO-09](RGO-09-dao-run-schedule.md) | RepairRun and RepairSchedule DAOs | 2d | 08 |
| [RGO-10](RGO-10-dao-segment.md) | RepairSegment DAO | 2d | 05, 09 |
| [RGO-11](RGO-11-storage-facade-locks.md) | Storage facade, replica locks, percent-repaired store | 1.5d | 10 |
| [RGO-12](RGO-12-data-compat.md) | Java-written `reaper.db` compatibility test | 1.5d | 11 |
| **Management API** ||||
| [RGO-13](RGO-13-mgmtapi-client.md) | Generated Management API client | 1.5d | 01 |
| [RGO-14](RGO-14-tls-keystores.md) | JKS/PKCS12 keystores, per-cluster truststores, reload | 2d | 01 |
| [RGO-15](RGO-15-http-proxy-read-ops.md) | HTTP management proxy: topology and schema operations | 2d | 04, 13 |
| [RGO-16](RGO-16-http-proxy-repair-ops.md) | HTTP management proxy: repair trigger, job poller, notifications | 2d | 15 |
| [RGO-17](RGO-17-metrics-proxy.md) | HTTP metrics proxy | 1d | 15 |
| [RGO-18](RGO-18-connection-factory.md) | Connection factory and host connection counters | 1.5d | 14, 16, 17 |
| [RGO-19](RGO-19-cluster-facade.md) | ClusterFacade | 2d | 11, 18 |
| [RGO-20](RGO-20-test-harness.md) | Fake management proxy and engine test harness | 1.5d | 11, 19 |
| **Repair engine** ||||
| [RGO-21](RGO-21-repair-unit-service.md) | RepairUnitService | 1.5d | 20 |
| [RGO-22](RGO-22-repair-run-service.md) | RepairRunService | 2d | 06, 21 |
| [RGO-23](RGO-23-segment-runner-core.md) | SegmentRunner: lifecycle, trigger, postpone, abort | 2d | 22 |
| [RGO-24](RGO-24-segment-runner-handling.md) | SegmentRunner: status handling, timeouts, intensity delay | 2d | 23 |
| [RGO-25](RGO-25-repair-runner-lifecycle.md) | RepairRunner: lifecycle, end states, retry, adaptive, metrics | 2d | 24 |
| [RGO-26](RGO-26-repair-runner-segments.md) | RepairRunner: segment selection and node readiness | 2d | 25 |
| [RGO-27](RGO-27-repair-runner-topology.md) | RepairRunner: topology change detection and recovery | 2d | 26 |
| [RGO-28](RGO-28-topology-failure-tests.md) | Port RepairRunnerTopologyChangeFailureTest | 2d | 27 |
| [RGO-29](RGO-29-segment-splitting-tests.md) | Port RepairRunnerSegmentSplittingTest | 1.5d | 27 |
| [RGO-30](RGO-30-repair-manager.md) | RepairManager | 2d | 26 |
| [RGO-31](RGO-31-repair-schedule-service.md) | RepairScheduleService | 2d | 22 |
| [RGO-32](RGO-32-scheduling-manager.md) | SchedulingManager | 2d | 30, 31 |
| [RGO-33](RGO-33-auto-scheduling.md) | ClusterRepairScheduler and AutoSchedulingManager | 1.5d | 32 |
| [RGO-34](RGO-34-heart-purge.md) | Heart (percent repaired) and PurgeService | 2d | 17, 30 |
| **HTTP API, UI, binary** ||||
| [RGO-35](RGO-35-http-skeleton.md) | HTTP servers, routing, errors, CORS, ping, health | 1.5d | 02, 11 |
| [RGO-36](RGO-36-auth.md) | Authentication and authorization | 2d | 35 |
| [RGO-37](RGO-37-json-views.md) | JSON view models | 2d | 04 |
| [RGO-38](RGO-38-api-cluster.md) | Cluster, node tokens, datacenterAvailability endpoints | 2d | 19, 21, 36, 37 |
| [RGO-39](RGO-39-api-repair-run.md) | Repair run endpoints | 2d | 30, 36, 37 |
| [RGO-40](RGO-40-api-repair-schedule.md) | Repair schedule endpoints | 2d | 32, 36, 37 |
| [RGO-41](RGO-41-prometheus-metrics.md) | Prometheus metrics, Java-compatible names | 2d | 35, 30, 31 |
| [RGO-42](RGO-42-webui.md) | Web UI: hide dropped features, embed, serve | 1.5d | 36 |
| [RGO-43](RGO-43-main-wiring.md) | `main`: wiring, startup order, shutdown, subcommands | 1.5d | 03, 33, 34, 38–42 |
| [RGO-44](RGO-44-container-image.md) | Container image and CI publishing | 1d | 43 |
| **Verification** ||||
| [RGO-45](RGO-45-contract-harness.md) | Contract suite harness (Java vs Go) | 2d | 43 |
| [RGO-46](RGO-46-contract-client-go.md) | Contract cases: every `reaper-client-go` call | 1.5d | 45 |
| [RGO-47](RGO-47-contract-webui.md) | Contract cases: every web UI call | 2d | 42, 45 |
| [RGO-48](RGO-48-e2e-repair.md) | End-to-end full and incremental repair | 1.5d | 44 |
| [RGO-49](RGO-49-operator-dropin.md) | k8ssandra-operator drop-in test | 2d | 44 |

Total: about 84.5 ideal days. Critical path: 01 → 04 → 05 → 06 → … → 22 → 23 → 24 → 25 → 26 → 30 → 32 → 33 → 43 → 45.

## Parallel tracks

Once RGO-01 lands, three tracks can run at the same time:
- **A, model and storage:** 04, 05, 06, 07–12
- **B, Management API:** 13, 14, 15–18 (19 needs track A's storage)
- **C, HTTP edges:** 02, 03, 35, 36, 37, then 42 (UI) and 41 (metrics plumbing; final names need the engine)

The engine (21–34) is sequential and is the longest pole. Start it as soon as 20 lands.
