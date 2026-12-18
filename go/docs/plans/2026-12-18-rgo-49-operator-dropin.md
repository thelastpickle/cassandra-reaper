# RGO-49 k8ssandra-operator drop-in test Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** prove the Go image drops in under k8ssandra-operator with only the image changed: in a
`kind` cluster, the operator deploys a 1 DC × 3 node `K8ssandraCluster` with Reaper (local
storage, HTTP management); with the Go image the Reaper pod becomes Ready, the operator
registers the cluster, a repair completes, the UI login works with the operator's credentials;
and a Java → Go → Java image swap keeps the cluster, schedule and run history. Scripts reproduce
it; `go/docs/operator-dropin.md` records the env vars the operator sets and how Go handles each.

**Architecture:** shell scripts under `go/e2e/operator/` (`up.sh`, `check.sh`, `upgrade.sh`,
`down.sh`, plus manifests), driven from the host with `kind`, `helm`, `kubectl`. REST checks go
through `kubectl port-forward` to the Reaper service. Not part of `make test`; a `make
operator-dropin` target runs the whole thing. No CI job (a 3-node Cassandra in kind exceeds a
standard runner's budget; say so in the doc) unless it fits: optional `workflow_dispatch` only.

**Tech Stack:** kind, helm, kubectl (all installed), cert-manager (pinned release),
k8ssandra-operator **v1.35.0** (Helm chart `k8ssandra/k8ssandra-operator` at the chart version
matching v1.35.0), Cassandra 4.1 via the operator's `serverVersion`.

**Spec:** `go/docs/tickets/RGO-49-operator-dropin.md` with its notes (RGO-44, RGO-45, RGO-46,
RGO-47/48 if any); design spec Goal 1 and the anti-goal "Requiring an operator change to
deploy"; `go/internal/config/vars.go` (`IsKnownVar`, ignored vars, refusals).

## Global Constraints

- **No operator change.** The only difference between the Java and Go deployments is
  `spec.reaper.containerImage`. Anything else needed is a finding → `blocked`.
- An env var the operator sets that Go refuses is a blocker: fix it in `internal/config`
  (RGO-02/03 area) with a test, in its own commit, if the fix is clearly "accept and ignore
  with a warning" or "support as Java does"; otherwise `blocked`.
- Resource budget: the laptop runs Docker Desktop; keep heaps small (Cassandra heap 384Mi or
  512Mi, `mgmtAPIHeap: 64Mi`, Reaper `heapSize: 256Mi`), and tear the kind cluster down at the
  end (`down.sh`), also on failure.

## Decisions (builder's calls)

1. **Versions**: operator v1.35.0 (latest release on 2026-12-17; its `go.mod` pins
   reaper-client-go v0.4.0, the one RGO-46 tested). cert-manager: the release the operator's
   docs/Makefile for v1.35.0 use (read `Makefile`/`docs` in the tag; pin it). Cassandra
   `serverVersion: 4.1.8` (the operator's own single-DC Reaper fixture). Java Reaper image:
   the operator's default, `thelastpickle/cassandra-reaper:5.1.0`
   (`config/cass-operator/imageconfig/fragments/reaper.yaml` at v1.35.0). Go image: a local
   `make -C go image VERSION=dropin IMAGE=cassandra-reaper:dropin-go`, `kind load
   docker-image`, `imagePullPolicy` left as the operator sets it (check that `IfNotPresent` or
   a non-`latest` tag makes kind use the loaded image).
   The operator source at v1.35.0 is in `/private/tmp/claude-501/s/088219514698/scratchpad/op`
   (orchestrator's clone, read-only); re-read `pkg/reaper/deployment.go` there rather than
   `main` (the RGO-44 note was read from `main`).
2. **The `K8ssandraCluster`** (`go/e2e/operator/k8ssandra.yaml`), based on the operator's
   `test/testdata/fixtures/single-dc-reaper/k8ssandra.yaml` without telemetry or the extra env:
   `reaper.deploymentMode: SINGLE`, `storageType: local` with a 1Gi PVC (storage class
   `standard`, kind's default), `httpManagement.enabled: true`, `heapSize: 256Mi`,
   `autoScheduling.enabled: true` (to check auto-scheduling; it creates schedules for the
   cluster's keyspaces), `uiUserSecretRef` left default (the operator generates the UI
   credentials secret: find its name), `cassandra.serverVersion: 4.1.8`, one DC `dc1`, `size:
   3`, small storage. Record in the doc that drop-in needs `storageType: local` (the operator's
   default is `cassandra`, which Go does not support).
   Container image for Reaper set through `spec.reaper.containerImage`
   (`registry`/`repository`/`name`/`tag`; check the `images.Image` fields).
3. **kind**: one control-plane + 3 workers (or one node if resources are short: say which
   and why), cluster name `reaper-dropin`. Before creating, check that Docker Desktop has
   enough memory (`docker info`), and report the numbers.
4. **Checks** (`check.sh <expected-image>`), each printing PASS/FAIL:
   - the Reaper pod runs the expected image and becomes Ready (probes on `/healthcheck` 8081);
   - the `Reaper` resource's status conditions go Ready/healthy and the cluster appears in
     `GET /cluster` (through port-forward, logged in with the operator's UI secret via `POST
     /login`) — the operator registered it through reaper-client-go;
   - auto-scheduling created schedules (`GET /repair_schedule` non-empty for the cluster);
   - a repair run created through the REST API (re-login on 401: the JWT lasts 10 min, RGO-48
     note; one segment starts per scheduling interval, so keep segments few) (`POST /repair_run` on a small RF=3 keyspace
     created with `kubectl exec … cqlsh`, `segmentCountPerNode=2`, intensity 1.0) reaches DONE;
   - UI login: `POST /login` with the operator's credentials returns a token, and
     `GET /webui/index.html` with that token's `jwtToken` cookie answers 200 (without the
     cookie: 302 to `/webui/login.html`, as Java); then the browser check
     `go/e2e/webui/check.spec.js` (`MODE=go`, `USERNAME`/`PASSWORD` from the operator's UI
     secret, `LIST_TEXT` the test keyspace, `BASE_URL` the port-forward reached from the
     Playwright container via `host.docker.internal`; see `go/contract/webui_playwright_test.go`
     for the `docker run`). On Java use `MODE=java`;
   - management-API TLS: only if the operator config used enables it by default; if not,
     record that it was not exercised (the RGO-14 code and RGO-44 note cover keystore paths);
   - Reaper logs (`kubectl logs`) contain no `level=ERROR` line, and no warning about a
     refused variable.
5. **Upgrade path** (`upgrade.sh`): start with the Java image (operator default, `storageType:
   local`), create a schedule (on the test keyspace, through the API) and complete a run; save
   `GET /cluster`, `GET /repair_schedule`, `GET /repair_run` (ids, states). Patch only
   `spec.reaper.containerImage` to the Go image; wait for the new pod Ready; the same cluster,
   schedule ids and run ids/states are there (compare the saved JSON by ids and states). Patch
   back to the Java image; same check. Then run `check.sh` on Go once more if time allows.
6. **Env var table** (`go/docs/operator-dropin.md`): dump the Reaper container's env from the
   Deployment (`kubectl get deploy … -o json | jq '.spec.template.spec.containers[0].env'`),
   and for each variable give its Go handling: supported, ignored with warning, ignored silently
   at the image default, or refused — from `internal/config` (`IsKnownVar` and friends), plus
   any variable that comes from a secret (name only, never values). Also the mounts and security
   context as observed, how to reproduce (`make operator-dropin`, each script), versions, timings,
   and results of every check.
7. **`make operator-dropin`** in `go/Makefile`: builds the image, runs `up.sh`, `upgrade.sh`,
   `check.sh`, and `down.sh` on exit. `KEEP=1` leaves the kind cluster up.

## Tasks

### Task 1: cluster up with Java Reaper
- [ ] `up.sh` (kind, cert-manager, operator via Helm, `K8ssandraCluster` with the Java image),
  waiting for the Cassandra datacenter Ready and the Reaper pod Ready. Run it; record timings.
  Commit `go/e2e: kind and k8ssandra-operator setup for the drop-in test (RGO-49)`.

### Task 2: checks and upgrade/rollback
- [ ] `check.sh` (decision 4) run against Java first (it must pass there: a Java failure means
  the check is wrong), then `upgrade.sh` (decision 5) with `check.sh` on Go. Fix Go config
  issues as the Global Constraints say. Commit `go/e2e: operator drop-in checks, upgrade and
  rollback (RGO-49)`.

### Task 3: docs and gate
- [ ] `go/docs/operator-dropin.md` (decision 6), `make operator-dropin` (decision 7), `down.sh`.
  Run the full `make operator-dropin` once end to end. `make lint test build`. Self-review
  against the acceptance criteria (all checks pass with no operator change; no refused env var;
  upgrade and rollback preserve data). Commit `go/docs: operator drop-in results (RGO-49)`.
