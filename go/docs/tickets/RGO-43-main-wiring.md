# RGO-43: `main`, wiring, startup order, shutdown, subcommands

**Estimate:** 1.5d · **Depends on:** RGO-03, RGO-33, RGO-34, RGO-38, RGO-39, RGO-40, RGO-41, RGO-42 · **Spec:** "Builder's call" subcommands; Architecture

## Scope
`cmd/reaper/main.go`.
1. **Subcommands** (the image's `entrypoint.sh` contract; pod specs pass these as args):
   - no argument, or `cassandra-reaper` (the image's `CMD` today; the operator may pass it
     explicitly, so check): run the server.
   - `schema-migration`: load config, run guards, `storage.Migrate`, exit 0.
   - `register-clusters <seeds> <reaperHost> [reaperPort=8080]`: same behavior as
     `entrypoint.sh`. For each `host:port` in the comma-separated seeds: wait for the Reaper port
     and then the seed port (TCP dial, retry every 20s, logging as the script does), log in with
     `REAPER_AUTH_USER`/`REAPER_AUTH_PASSWORD` (default `admin`/`admin`), then `POST /cluster`
     with `seedHost` and `jmxPort=<port>`, as `spreaper add-cluster` does. Read
     `src/packaging/bin/spreaper` for the exact request. Exit 0.
   - anything else: Java's script does `exec "$@"`. Go can't exec arbitrary commands in a
     distroless image, so print usage and exit 2. Note it in the release notes.
2. **Startup order** (mirror `ReaperApplication.run`):
   config + guards → logging → storage open + migrate → metrics registry → management connection
   factory (job poller) → RepairManager → HTTP handlers + auth → (Java sleeps 1s here; skip it)
   → SchedulingManager.start → AutoSchedulingManager.start if enabled → periodic tasks:
   - repair-manager resume loop: Java runs it only when distributed. **Drop it**, and comment why.
   - heartbeat: fixed rate 10s, initial 0 (RGO-34)
   - `repairManager.resumeRunningRepairRuns()` once
   - purge: fixed delay 1h, initial 0 (RGO-34)
   - `RepairScheduleService` metric registration for existing schedules
   → start the HTTP servers → log `Reaper is ready to get things done!`. Keep this exact
   line: tests and humans grep for it.
   Decide whether the HTTP servers start before or after resume (Java's Jetty starts after
   `run()` returns, so after). Keep Java's order.
3. **Shutdown** on SIGTERM / SIGINT: stop accepting HTTP; stop the schedulers; `repairManager.close()`
   (cancels runners, waits with a timeout); close the job poller; close storage. Finish within
   k8s' default 30s grace period. Don't mark running segments as failed on shutdown unless Java
   does.

## Tests
- Integration test: start the binary in-process with a temp storage dir and a fake connection
  factory. `/ping` returns 204. SIGTERM exits 0 within 5s.
- `schema-migration` on an empty dir creates `reaper.db` at version 1.
- `register-clusters` against an `httptest` Reaper and a listening fake seed port makes the
  expected login and add-cluster calls.

## Acceptance criteria
- Tests pass. The startup log prints the effective config, with secrets redacted.

## Note from RGO-30

- Build the manager with `service.NewRepairManagerFromContext(appCtx, retryDelay,
  cfg.MaxParallelRepairs, store.RepairRunDao())` (it uses `appCtx.ClusterFacade`; or
  `NewRepairManager` with an explicit facade), `retryDelay =
  RepairManagerSchedulingIntervalSeconds` seconds, and set `appCtx.RepairManager`.
- Call `ResumeRunningRepairRuns(ctx)` once at startup, and `Close()` at shutdown. `Close` waits
  for the runner goroutines at most `defaultRepairManagerCloseTimeout` (30 s, Dropwizard's
  `shutdownGracePeriod`), then logs at Warn and returns; it may be called twice.
- `REAPER_REPAIR_RUN_THREADS` is in `config.IgnoredVars` (warns when not 15);
  `Config.RepairRunThreadCount` no longer exists.

## Note from RGO-32

- Build `sm := service.NewSchedulingManager(appCtx, appCtx.Storage.RepairRunDao())`, set
  `appCtx.SchedulingManager = sm` (field type `RepairRunCompletionListener`), and call
  `sm.Start(ctx)` where Java's `ReaperApplication.run` does: after the HTTP resources and a
  `Thread.sleep(1000)`, before `AutoSchedulingManager.start` and before
  `repairManager.resumeRunningRepairRuns()` (the RGO-32 plan said "after resume"; Java's order is
  the reverse). Call `sm.Stop()` at shutdown, before closing storage.

## Note from RGO-33

- Start auto-scheduling only when `cfg.AutoScheduling.Enabled` (Java's
  `config.hasAutoSchedulingEnabled()` check is in `ReaperApplication.run`, not in the manager):
  log at Debug `using specified configuration for auto scheduling: ...`, then
  `asm, err := service.NewAutoSchedulingManagerForContext(ctx, appCtx, appCtx.Storage.RepairRunDao())`
  (the error is RepairScheduleService's gauge registration) and `asm.Start(ctx)`. Java's place:
  right after `SchedulingManager.start`, before `maybeInitializeSidecarMode` and before resuming
  the pending repair runs.
- Create exactly one manager: Java's process-wide singleton is per instance in Go (a second
  `Start` on the same manager warns and does nothing). Call `asm.Stop()` at shutdown, before
  closing storage.
- A `GetClusters` failure is logged and the loop polls again after the period (fixed Java bug,
  decision 2026-12-16: in Java the Timer thread dies and auto-scheduling stops until a restart).

## Note from RGO-34

- Heart: `heart := service.NewHeart(appCtx)`; call `heart.Beat()` at a fixed rate of 10 s
  starting at 0 (`ReaperApplication.scheduleHeartbeat`); call `heart.Close()` at shutdown (it
  waits at most 10 s for a running beat, then cancels it), before closing storage. `Beat` after
  `Close` does nothing.
- Purge: `service.NewPurgeService(appCtx, storage.RepairRunDao()).PurgeDatabase(ctx)` at a fixed
  delay of 1 h starting at 0, logging `Purged <n> repair runs from history` (Java:
  `Purged {} repair runs from history`). It returns `(int, error)`; log the error and keep the
  schedule going.

## Note from RGO-35
Build the HTTP side with `api.New(api.Options{Config, Storage, Clock, Logger})` (it loads the
server TLS stores, so store errors surface here, before any bind), register the resources
(RGO-38–42) with `HandleApp` / `HandleAdmin`, call `Start()` after the repair runs resume
(Java's order), and `Shutdown(ctx)` at shutdown. `Server.HealthCheck()` exposes the health check
if startup wants to log it.

## Note from RGO-36
Call `auth.New(cfg.AccessControl, clock, logger)` before `api.New` and pass the result as
`api.Options.Auth`. A returned error (no users, blank username/password, no roles, secret
shorter than 32 bytes) stops startup with Java's message. With access control off it logs
Java's warning and returns nil, which `api.New` treats as "no `/login`, every route open".

## Note from RGO-41
- Build one `metrics.NewDropwizardRegistry()` (step "metrics registry"), and pass the same
  instance as `AppContext.Metrics` (replacing the `metrics.NewNoop()` default in
  `service.NewAppContext`) and to the Management API connection factory (`httpproxy`, which
  falls back to `NewNoop()` on nil). Pass `metrics.Handler(reg, logger)` as
  `api.Options.Metrics`; `api.New` then serves `GET /prometheusMetrics` on the admin port
  (nil → no route). Nothing else to register: every engine metric already goes through
  `metrics.Registry`.
- The ignore set (`PrometheusMetricsFilter`) lives in the registry, not in a global as in Java:
  one registry per process keeps Java's behaviour.

## Note from RGO-42
- Nothing to wire for the UI: `api.New` registers it (`GET /webui`, `GET /webui/` behind
  `Auth().WebuiFilter`) and the open `GET /reaper/features`. Build with `make ui` before
  `make build` to embed the real UI; without it the binary serves a placeholder page.
- **Browser acceptance check moved here** (RGO-42 had no runnable binary). With `make ui build`,
  run the binary and, in a browser with devtools open, check and screenshot for the PR:
  the UI loads at `/webui` (and `/webui/`), logs in with auth on (unauthenticated `/webui/`
  redirects to `/webui/login.html`), lists clusters, runs and schedules; the sidebar shows no
  Snapshots or Live Diagnostic entries; the node popup shows only tokens (no tabs); the
  add-cluster form has no JMX fields; and the network tab shows no 404s on the main screens
  (`/snapshot/*`, `/diag_event/*`, `/node/{tpstats,dropped,clientRequestLatencies,compactions}/*`
  never requested). Also load the same UI build against Java Reaper once and check it still
  shows everything (`/reaper/features` 404 → all features on).
- The node popup still calls `GET /reaper/datacenterAvailability` and `GET /node/tokens/…`
  per node (kept routes, RGO-38).

## Note from RGO-38
- Pass the engine to the HTTP server: `api.New(api.Options{…, App: appCtx})`. With `App` nil no
  REST resource (`/cluster`, `/reaper/datacenterAvailability`, `/node/tokens/…`, and RGO-39/40's)
  is registered. `appCtx.Config`, `Storage`, `ClusterFacade` and `Clock` must be set before
  `api.New` (it returns an error otherwise), and `api.New` builds a `RepairScheduleService`, which
  registers schedule gauges on `appCtx.Metrics`: set the metrics registry first.

## Note from RGO-39
- `api.New` now also needs `appCtx.RepairManager` (the repair run endpoints start, pause,
  abort and change runs through it): build it before `api.New`, and close it at shutdown.

## Note from RGO-40
- Pass the scheduling manager to `api.New`: `api.Options.SchedulingManager
  *service.SchedulingManager` (the same instance `Start`ed for scheduling; `AppContext.SchedulingManager`
  is only the run-completion listener interface, so the API does not type-assert it). Without it,
  `PUT /repair_schedule/{id}?state=PAUSED|ACTIVE` answers Dropwizard's 500.
- Run the binary with the process zone the Java image used (UTC, `TZ=UTC` in the container):
  `scheduleTriggerTime` without an offset and the default first activation (tomorrow 00:00) use
  `time.Local`, as Java uses the JVM's default zone.
