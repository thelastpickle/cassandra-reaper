# RGO-03: Startup guards and ignored-variable warnings

**Estimate:** 0.5d · **Depends on:** RGO-02, RGO-07 (storage dir inspection helper) · **Spec:** Deployment scope and startup guards

> Status: the spec lists these guards as a *proposed* builder's call. Implement them as described,
> and link this ticket in the PR so the reviewer confirms the policy.

## Why
Running silently on an empty database, or without JMX when the user expected it, would look
like data loss. The binary must refuse clearly instead.

## Scope
`config.Validate(cfg, storageDir) error` plus warnings, called at the start of `main` and of the
`schema-migration` subcommand.

Refuse to start, exit code 1, with a one-paragraph error naming the variable and what to do, when:
1. `REAPER_STORAGE_TYPE` is not `memory` or `sqlite` (case-insensitive). Message: Go Reaper
   supports only local SQLite storage.
2. `REAPER_HTTP_MANAGEMENT_ENABLE` is not `true`. Message: JMX is not supported; enable the
   Management API.
3. `REAPER_DATACENTER_AVAILABILITY` is `SIDECAR` or `EACH`. Message: these modes need several
   Reaper instances. `ALL` and `LOCAL` are accepted.
4. The storage directory contains `channel_*` entries (the EclipseStore marker; see
   `EclipseStoreToSqliteMigration.hasEclipseStoreData`) and no `reaper.db`. Message: upgrade
   through a Java Reaper release that converts EclipseStore to SQLite first. Name the minimum
   version: the first release that contains `EclipseStoreToSqliteMigration`; find it with
   `git log --diff-filter=A -- '*EclipseStoreToSqliteMigration.java'` and `git tag --contains`.

Log one warning line per variable when any of these is set to a non-default value. They are
accepted and ignored: `REAPER_CASS_*` (only when storage is memory), `REAPER_JMX_*`,
`REAPER_HEAP_SIZE`, `JAVA_OPTS`, `REAPER_TMP_DIRECTORY`, `REAPER_DB_*`, `REAPER_METRICS_*`
(reporters), `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT`. Compare against the Dockerfile
defaults: the operator and the image set many of these to defaults, and those must not warn.

## Acceptance criteria
- Table tests for each refusal and for each warning.
- The image's default environment combined with `REAPER_HTTP_MANAGEMENT_ENABLE=true` produces no warnings.
- A directory with `channel_0/` and no `reaper.db` is refused. A directory with both is accepted:
  Java already migrated it, and the leftover files are ignored.


## Note from the concurrency-caps decision (2026-12-15)

The user removed the `REAPER_REPAIR_RUN_THREADS` pool (spec "Open question", README "Open
decisions"). `REAPER_REPAIR_RUN_THREADS` joins the ignored variables (done in RGO-30, which owns the
change; RGO-03 is merged).
