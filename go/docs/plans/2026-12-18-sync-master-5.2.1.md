# Sync master (Java 5.2.0 / 5.2.1) into go-rewrite

**Goal:** bring the 24 commits on `origin/master` that `go-rewrite` lacks into `go-rewrite`, and
port to Go whatever in them changes Reaper's behaviour.

**Spec:** `go/docs/tickets/README.md`, "Keeping up with Java".

## Triage of the 24 commits

| Commit(s) | Change | Effect on Go |
|---|---|---|
| `e6f47396` (#1757) | Cassandra storage: pass schema agreement timeout and interval to the Java driver as Durations (dropwizard-cassandra read `agreementTimeoutSeconds: 10` as 10 ms) | None. Go refuses `REAPER_STORAGE_TYPE=cassandra`, and the `REAPER_CASS_SCHEMA_AGREEMENT_*` vars are only listed in `internal/config/vars.go`. Record it so a future Cassandra storage backend reads them as s / ms. |
| `acd1b041` (#1749), `53f3c441` (#1771) | Add `/prometheusmetrics`, then revert it | None: no net change. Go has no such route. |
| `2c5a37e5` (#1746), `cb300c93` (#1741), `f8f07036` / `34d92ba8` (#1772) | Java dependency CVE bumps (amqp-client, lz4, guava, netty, logback, httpclient5); UBI image runs `microdnf update` and removes `python3-pip-wheel` | No code to port. The Go counterpart is keeping the Go module graph and the distroless image clean (task 3). |
| `5af097a6`, `29afbf4a`, `00548b3a`, `9c8c54a3`, `0a281784`, `13cb8c02`, `76aa1884` | Dependabot bumps in `src/ui/theming/bootstrap` | None. `go/internal/webui/build.sh` builds `src/ui` only; `theming/bootstrap` is not part of that build, so the embedded UI is unchanged. |
| Release, changelog and version commits, 3 merges | 5.2.0 and 5.2.1 releases; master is now `5.3.0-SNAPSHOT` | `go/internal/api/testdata/java/live.sh` names `cassandra-reaper-5.2.0-SNAPSHOT.jar` by default (task 2). The contract suite already pins Java 5.2.1. |

The changelog also lists #1735 (token ranges only for subrange repairs) and #1690 (replacement
segments on topology change). Both are already in `go-rewrite`.

`git merge-tree go-rewrite origin/master` merges with no conflicts: master does not touch `go/`.

## Tasks

### Task 1: Merge master

- Branch `sync-master-5.2.1` from `go-rewrite`; `git merge --no-ff origin/master`.
- `make -C go lint test build`, then `make -C go contract` (Java side is 5.2.1 already, so it
  should be unchanged).
- Fast-forward `go-rewrite`, push to `fork`, wait for `Go` and `Go contract` on the push.
  Keep the fork's `master` in step: `git push fork origin/master:master`.

### Task 2: Small follow-ups

- `live.sh`: default the jar to whatever `src/server/target/cassandra-reaper-*.jar` exists, not a
  fixed version, so it survives the next release bump.
- Tickets README: add a "Java changes synced" table (date, master commit, Go effect), and start it
  with the triage above. Note on the `REAPER_CASS_SCHEMA_AGREEMENT_*` row: seconds and
  milliseconds, if Cassandra storage ever comes to Go.

### Task 3: CVE parity for the Go side

- Run `govulncheck ./...` in `go/`, and Trivy on the Go image (the `Go` workflow already fails on
  fixed HIGH/CRITICAL). Bump any affected module, and the `golang` / distroless digests in
  `go/Dockerfile` if newer ones exist.
- Optional: add `govulncheck` to the `Go` workflow, so Go module CVEs fail CI the way Trivy
  findings in the image already do.

## Out of scope

Nothing in these commits changes the REST API, the engine, SQLite migrations
(`src/server/src/main/resources/db/sqlite/`) or the UI that Go embeds, so no contract test or
Go engine change is needed.
