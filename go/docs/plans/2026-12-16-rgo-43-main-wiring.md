# RGO-43 main, wiring, startup order, shutdown and subcommands Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `cmd/reaper` becomes a server someone can start and use. It loads the config, opens
storage, builds the engine and the HTTP side in `ReaperApplication.run`'s order, logs `Reaper is
ready to get things done!`, and shuts down cleanly on SIGTERM/SIGINT within 30 s. It also runs the
`schema-migration` and `register-clusters` subcommands of the image's `entrypoint.sh`. The web UI
browser check handed on by RGO-42 is done against the running binary.

**Architecture:** `cmd/reaper/main.go` stays thin: `main` calls `run(ctx, args, environ, stdout,
stderr) int`. The wiring lives in `cmd/reaper/app.go`, in an `app` struct with `start(ctx)`
and `shutdown(ctx)` that holds every component, so that tests can start it in-process.
`register-clusters` lives in `cmd/reaper/register.go`. No new internal package unless a piece
is reusable; if one is needed, say why in the report.

**Tech Stack:** Go 1.26, `os/signal`, `net/http`, `net`, every internal package. No new
dependency.

**Spec:** `go/docs/tickets/RGO-43-main-wiring.md`, with every "Note from" section (RGO-30, 32,
33, 34, 35, 36, 38, 39, 40, 41, 42). They name the constructors and the order: read them
first. Design spec `go/docs/specs/2026-12-07-go-rewrite-design.md` ("Builder's call"
subcommands, Architecture).

Java sources: `ReaperApplication.java` (`run`, `scheduleHeartbeat`, `schedulePurge`,
`scheduleRepairManager`, `checkConfiguration`, `tryInitializeStorage`, `initializeManagement`),
`src/server/src/main/docker/entrypoint.sh`, and `src/packaging/bin/spreaper` (`login`,
`add_cluster`, `postFormData`).

Merged Go code to read first: `cmd/reaper/main.go` and its test, `internal/config/startup.go`
(`Startup` returns the config and the logger), `internal/storage/storage.go` (`NewStorage`
migrates on open), `internal/storage/migrate.go`, `internal/management/httpproxy/factory.go`
(`NewFactory(ctx, cfg.HTTPManagement, reg)`; check how its job poller stops: the ticket says
"close the job poller"), `internal/management/cluster_facade.go` (`NewClusterFacade`,
`ClusterFacadeConfig`), `internal/service/context.go`, `repair_manager.go`,
`scheduling_manager.go`, `auto_scheduling_manager.go`, `heart.go`, `purge_service.go`,
`internal/metrics` (`NewDropwizardRegistry`, `Handler`), `internal/auth/auth.go` (`New`), and
`internal/api/server.go` (`New`, `Options` with `App` and the RGO-40 scheduling-manager field,
`Start`, `Shutdown`).

## Decisions (builder's calls)

1. **Subcommands** (`args` = `os.Args[1:]`):
   - none, or `cassandra-reaper` → the server;
   - `schema-migration` → `config.Startup`, then open storage (`NewStorage` migrates), close
     it, and exit 0. Log as Java's migration command does (check `ReaperApplication`'s
     `schema-migration` command for its log lines). With in-memory storage (`dir == ""`) it is
     a no-op that exits 0;
   - `register-clusters <seeds> <reaperHost> [reaperPort]` → decision 6;
   - `--version` / `version` → print `reaper <version>` and exit 0 (Go only; comment it);
   - anything else → print usage to stderr and exit 2. Java's script does `exec "$@"`, which a
     distroless image can't. Add a line to the release-notes section of `go/README.md` (or
     wherever the rewrite's user-visible differences are listed; find it).
   - The existing `run` prints `reaper <version>` first. Keep that as the first log line of the
     server (`slog` Info `reaper <version>`), not as a bare stdout line, unless an existing test
     needs it. Update the test.
2. **Startup order** (Java's `run`, with the notes' constructors):
   0. `time.Local = time.UTC`, first thing in the server and `schema-migration` paths. Java's
      `run` starts with `DateTimeZone.setDefault(DateTimeZone.UTC)`, so Joda dates are UTC
      whatever `TZ` says. The RGO-40 note asks for `TZ=UTC`, but this makes it hold without the
      env. Comment it with the Java line, and test it (a schedule posted without an offset gets a
      UTC `next_activation` while `TZ=Europe/Paris`).
   1. `config.Startup(environ, stderr)` → `cfg`, `logger`; `slog.SetDefault(logger)`. Then log
      the effective config at Info **with secrets redacted** (the ticket's acceptance
      criterion): the JWT secret, user passwords, keystore and truststore passwords, and any
      other `password`/`secret` field. Implement `config.(*Config).Redacted()` (or a
      `LogValue`) with a test that fails when a secret leaks. Java logs the JWT secret as
      `[REDACTED - length: N]`; do the same for it;
   2. `metrics.NewDropwizardRegistry()` (RGO-41 note);
   3. storage: `storage.NewStorage(cfg.PersistenceStoragePath, storage.Options{…})` (check the
      options);
   4. `appCtx := service.NewAppContext()`, then set `Config`, `Storage`, `Metrics`, `Clock`;
   5. management: `httpproxy.NewFactory(ctx, cfg.HTTPManagement, reg)` →
      `appCtx.ManagementConnectionFactory`; `management.NewClusterFacade(…)` →
      `appCtx.ClusterFacade`;
   6. `RepairManager` (RGO-30 note) → `appCtx.RepairManager`;
   7. `auth.New(cfg.AccessControl, clock, logger)` (RGO-36 note; an error stops startup with
      Java's message, exit 1);
   8. `api.New(api.Options{Config, Storage, Clock, Logger, Auth, Metrics: metrics.Handler(reg,
      logger), App: appCtx, <scheduling manager>})`. Resource construction registers schedule
      gauges, which is Java's "RepairScheduleService metric registration for existing
      schedules". Check that nothing registers them twice;
   9. skip Java's `Thread.sleep(1000)` (comment it);
   10. `SchedulingManager` (RGO-32 note): set `appCtx.SchedulingManager`, `Start(ctx)`. It must be
       built **before** `api.New` if RGO-40 passes it in `api.Options`: build it there and
       start it here, keeping Java's start order;
   11. auto-scheduling when enabled (RGO-33 note);
   12. the datacenter-availability `checkState`s are already startup guards (RGO-02/03): check,
       and say so in a comment;
   13. no repair-manager resume loop (distributed only; comment why). Heartbeat at a fixed rate
       of 10 s from 0 (RGO-34 note) in a goroutine with a `time.Ticker` that skips a beat
       while one is still running, as a fixed-rate `ScheduledExecutorService` does (it never
       overlaps runs);
   14. `appCtx.RepairManager.ResumeRunningRepairRuns(ctx)` once (an error is logged; check
       Java: an exception there fails startup);
   15. purge at a fixed **delay** of 1 h from 0 (RGO-34 note);
   16. `srv.Start()` (Java's Jetty starts after `run` returns), then log Info `Initialization
       complete!`, then **Warn** `Reaper is ready to get things done!` (Java logs it at WARN;
       keep the exact text).
   - Any startup error: log it, close whatever was opened (reverse order), exit 1.
3. **Shutdown** on SIGTERM/SIGINT (`signal.NotifyContext`) under a 30 s overall deadline, in
   order: `srv.Shutdown` (stop accepting, drain in-flight requests), stop the heartbeat and
   purge loops (wait for them), `sm.Stop()`, `asm.Stop()` if started, `repairManager.Close()`,
   `heart.Close()`, stop the factory's job poller (if it has no stop method, the ctx passed to
   `NewFactory` is cancelled here: check), `storage.Close()`. Don't mark running segments
   failed (Java doesn't). Log Info `Reaper is shutting down` at the start and `Reaper stopped`
   at the end (Go-only lines). Exit 0. A second signal during shutdown exits 1 immediately.
4. **Testability.** `app` takes its dependencies through an `appDeps` struct with defaults:
   the connection factory (tests pass `enginetest.NewFakeConnectionFactory()`, or the facade
   directly), the clock, the listeners (ports 0). `run` builds the real ones. The integration
   test starts the app in-process with `REAPER_STORAGE_TYPE=memory`, a `t.TempDir()` storage
   path, app/admin ports 0 (check the env var names), and the fake factory. It checks `/ping`
   → 204 and the admin `/healthcheck` → 200, that `POST /cluster` with a fake seed reaches the
   resource (201), and that cancelling the context (standing in for SIGTERM) returns 0 within
   5 s. A second test builds the binary (`go build` into `t.TempDir()`), starts it with
   `exec.Command`, waits for the ready line on stdout/stderr, sends SIGTERM, and asserts exit
   0 within 5 s. Skip it under `-short`, and check that `make test` doesn't pass `-short`.
5. **Ports and env.** Whatever `config` already reads (`REAPER_SERVER_APP_PORT`, …; check
   `vars.go`). Don't add variables.
6. **`register-clusters <seeds> <reaperHost> [reaperPort]`**, as `entrypoint.sh` and spreaper
   do it:
   - missing seeds → print `The register-clusters command needs its 1st argument to be a
     'host:port,...' string pointing to C* nodes to repair` and exit 1. Missing host → `The
     register-clusters command needs additional argument indicating the Reaper host`, exit 1.
     Missing port → print the "Defaulting to 8080" line and use 8080. Missing
     `REAPER_AUTH_USER` / `REAPER_AUTH_PASSWORD` → print the script's lines and use
     `admin`/`admin`. Copy the script's texts;
   - wait for the Reaper port (TCP dial; `Checking if H:P is up ...`, then every 20 s `H is not
     yet up, will retry in 20s`, then `H:P is up!`). The interval is a package variable so
     tests can shorten it;
   - for each `host:port` in the comma-separated seeds (no port → the script's `cut` gives the
     host as the port; reject that with a clear message and exit 1, a deviation), wait for the
     seed port. Then log in with `POST /login`, form `username`, `password`, `rememberMe=false`,
     reading `token` from the JSON. On a failed login (auth off gives 404), log it and continue
     without a token, as the script does (spreaper fails, the script goes on). Then `POST
     /cluster/auth`, form `seedHost=<host>` and `jmxPort=<port>`, with `Authorization: Bearer
     <token>` when there is one. Log the status. A non-2xx status is logged and the script
     continues; exit 0 at the end, as the script does. Use the `http` scheme (spreaper's
     default; check spreaper for `--reaper-use-ssl` and leave it out);
   - tests: an `httptest` Reaper that records `/login` and `/cluster/auth`, a listener that
     stands in for the seed port, and a test with a closed port first that opens it after one
     retry (shortened interval).
7. **Browser check (moved from RGO-42).** Build with `make ui build`, then run the binary with
   auth on (`REAPER_AUTH_ENABLED=true`, a user and password, a 32+-byte JWT secret: check the
   env names), in-memory storage, HTTP management, app port 18180 and admin port 18181 (18080
   is taken by the live Java capture setup, which stays up), and register the live node's
   cluster. The live node's Management API is on host port 18090, but its gossip address is
   127.0.0.1 inside the container, so from the host `POST /cluster?seedHost=127.0.0.1` with
   `managementApiPort` 18090 should work. If it doesn't, run the Go binary inside a container
   that shares the node's network (`--network container:rgo-cap-node`, as `live.sh` runs Java)
   and say which in the report. Then drive a headless browser with the Playwright Docker image
   (`mcr.microsoft.com/playwright:v1.49.1-noble@sha256:70e367e0cbf60340a5b5fd562f6247a34eb3196efab9f88a3dd56482d9fe09d2`, already pulled; it has browsers but not the `playwright` npm package, so `npm i playwright@1.49.1` in a scratch dir mounted into the container, or use `npx -y playwright@1.49.1`), using a script committed as
   `go/e2e/webui/check.spec.js` (or `.mjs`) plus a `README.md` saying how to run it. It is not
   part of `make test`. The script:
   - opens `/webui` and `/webui/`; unauthenticated `/webui/` redirects to `/webui/login.html`;
   - logs in and screenshots the cluster list, the repair runs list and the schedules list
     (create one run and one schedule first through the API);
   - asserts that the sidebar has no Snapshots or Live Diagnostic entries, that the node popup
     shows only tokens, and that the add-cluster form has no JMX fields;
   - records every network response and fails on any 404, and on any request to `/snapshot/`,
     `/diag_event/` or `/node/{tpstats,dropped,clientRequestLatencies,compactions}/`.
   Save screenshots in `go/e2e/webui/screenshots/` (git-ignored) and list their absolute paths in
   the report. **Java side of the check:** rebuild the jar with `mvn -pl src/server package
   -DskipTests` (it builds the UI with the RGO-42 changes), restart the live Java with
   `go/internal/api/testdata/java/live.sh restart`, re-add `testcluster`, and run the same
   script in "java" mode: `/reaper/features` 404, every feature visible, no errors. If the
   Maven build can't run (node or network), report it and skip only that part.
8. **Docs.** `go/README.md`: how to run the server locally (`make ui build`, the env needed, the
   subcommands). In RGO-44, add a "Note from RGO-43" with the binary's subcommands, the
   ready line, and the env the image must set.

## Tasks

### Task 1: subcommand dispatch and schema-migration
- [ ] Tests first: usage → exit 2, `--version`, and `schema-migration` on an empty temp dir
  creates `reaper.db` at version 1 (check the migration table the way `migrate_test.go`
  does). Implement decision 1. Commit.

### Task 2: config redaction
- [ ] `Redacted()` plus a test that sets every secret field to a sentinel and asserts that the
  sentinel never appears in the logged output. Commit.

### Task 3: app start and shutdown
- [ ] The in-process integration test from decision 4, failing first. Implement decisions 2–3.
  Run `-race -count=5` on it and check for goroutine leaks after shutdown (the ticket's
  "within 5 s"). Commit.

### Task 4: binary-level SIGTERM test
- [ ] Decision 4's `exec` test. Commit.

### Task 5: register-clusters
- [ ] Decision 6 with its tests. Commit.

### Task 6: browser check and docs
- [ ] Decisions 7–8. Commit the script and README. Report the screenshot paths, each check's
  result, and the Java-side result.
- [ ] `make lint test build` in `go/`, then self-review against the ticket's acceptance
  criteria and this plan. Report.

## Review Focus
1. Startup order equals Java's, line by line against `ReaperApplication.run`. Leave a comment
   at each step naming the Java line.
2. Shutdown leaves no goroutine and finishes under 30 s, even with a repair running (test with
   the fake factory and a running run if practical).
3. No secret appears in the startup log.
4. `register-clusters` messages and behaviour match `entrypoint.sh`.
