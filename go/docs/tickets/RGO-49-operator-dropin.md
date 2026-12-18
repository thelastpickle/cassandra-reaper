# RGO-49: k8ssandra-operator drop-in test

**Estimate:** 2d · **Depends on:** RGO-44 · **Spec:** Goal 1, Anti-goal "Requiring an operator change to deploy"

## Scope
1. A `kind` cluster with cert-manager and the k8ssandra-operator release that's current at the
   time of the port (pin it). Deploy a `K8ssandraCluster` with 1 DC × 3 nodes and Reaper enabled,
   using the operator's defaults (HTTP management on, local storage). If the operator's
   defaults still use Cassandra storage for Reaper, set `storageType: local` (the documented
   option) and record that drop-in requires local storage, as the spec's deployment scope says.
2. **Swap only the image** to the Go image (`spec.reaper.containerImage`) and change nothing else.
3. Check:
   - the Reaper pod becomes Ready (probes pass, which validates RGO-35's health and ping paths)
   - the operator registers the cluster through `reaper-client-go` and its Reaper status
     conditions go healthy
   - auto-scheduling (if the operator enables it) creates schedules
   - a repair triggered through the operator path, or via the REST API, completes
   - the operator's `ReaperSecret`/JWT handling works: UI login with the operator-generated
     credentials
   - the operator's management-API TLS (if enabled in the chosen config) works with the mounted
     keystores (RGO-14)
4. **Upgrade path:** start with the Java image using local storage, create a schedule and complete
   a run, swap to the Go image, and check the schedule, the run history, and the cluster are all
   there. Then **roll back** to the Java image and check the same.
5. Write `go/docs/operator-dropin.md` listing the env vars the operator set (dump them from the
   pod spec), each with its Go handling (supported, ignored with warning, refused), and the
   scripts to reproduce the test.

## Acceptance criteria
- All checks pass with no operator change.
- Any env var the operator sets that Go refuses is a blocker. Fix it in RGO-02/RGO-03 before closing.
- Upgrade and rollback both preserve data.

## Note from RGO-44
- Re-read on 2026-12-16 from `k8ssandra-operator` `main`, `pkg/reaper/deployment.go`: no
  `command:` on any container; main container has no `args`; the `reaper-schema-init` init
  container (Cassandra storage only) passes `args: ["schema-migration"]`; pod security context
  `runAsUser/runAsGroup/fsGroup: 1000`, `runAsNonRoot`, `readOnlyRootFilesystem: true`, all
  capabilities dropped; emptyDirs at `/etc/cassandra-reaper/config`, `/tmp`,
  `/var/tmp/cassandra-reaper`; the storage PVC at `/var/lib/cassandra-reaper/storage`; TLS under
  `/etc/encryption/{mgmt,server}`; probes `GET /healthcheck` on 8081 (45 s delay, 15 s period).
  The image's `ENTRYPOINT ["/usr/local/bin/reaper"]` + `CMD ["cassandra-reaper"]` fits that, no
  `entrypoint.sh` alias. Every `REAPER_*` the operator sets (whole `pkg/reaper`) is
  `config.IsKnownVar`: re-check if the pinned operator release differs from `main`.
- RGO-44 ran an operator-like `docker run` (`--read-only --user 1000:1000`, tmpfs for the
  emptyDirs, a volume group-owned by 1000 with g+rwxs as `fsGroup` leaves it, mounted
  `volume-nocopy` at `/var/lib/cassandra-reaper/storage`): ping, UI, healthcheck all pass and
  `reaper.db` is written as 1000:1000. Caveat for plain Docker only: without `volume-nocopy`,
  Docker copies the image's 1001-owned `storage/` onto an empty named volume and uid 1000 then
  can't write. Kubelet does no copy-up, so this doesn't affect the operator.
- Upgrade path: under the operator the Java pod already runs as 1000:1000 with `fsGroup: 1000`,
  so `reaper.db` on the PVC is the same uid/gid the Go pod uses; nothing to re-own. (Outside the
  operator the Java image writes it as 1001:1001, 0644, in a 0755 directory, which the Go image,
  also 1001, opens: checked in RGO-44.)
- Image for the test: `kind load docker-image` of a local `make -C go image` build, or
  `thelastpickle/cassandra-reaper:master-go` once CI has pushed it, set through
  `spec.reaper.containerImage` (registry/repository/tag).

## Note from RGO-45
- `go/contract/datacompat.sh` already checks the Go-to-Java direction on the same storage
  (Java Reaper 5.2.1 starts on a `reaper.db` Go wrote and serves `/cluster` and
  `/repair_schedule`); RGO-44 checked Java-to-Go. Switching the operator's image back and forth on
  one volume is therefore covered at the storage level.
- Images under test: Java `thelastpickle/cassandra-reaper:5.2.1` pinned by digest in
  `go/contract/compose.yaml`; Go built with `make -C go image`.

## Note from RGO-46
- k8ssandra-operator v1.35.0 (latest on 2026-12-17) pins `reaper-client-go` v0.4.0 and calls only
  `Login`, `AddCluster` (`PUT /cluster/{name}?seedHost=<dc service>`, on every reconcile) and
  `GetClusterNames` (`pkg/reaper/manager.go`). All three, and every other client method, pass
  against Go in the contract suite (`TestClientGoCalls`, and `TestClientGo` with the real client);
  `go/contract/client_go_calls.md` lists them.
- `Login` must not see a `Set-Cookie: JSESSIONID` (the client would then call `GET /jwt`, which
  neither server has): neither server sets it.
- A second `AddCluster` of a registered cluster is 204 in both, but only if Reaper reaches the node
  through its gossip address: with a node gossiping as 127.0.0.1 both servers answer 500 "failed to
  update cluster … from new seed hosts" (seen in compose, see the RGO-48 note), which the operator
  would report as a failed reconcile.

## Note from RGO-47
- UI login (scope item 3, "UI login with the operator-generated credentials"): the browser check
  `go/e2e/webui/check.spec.js` logs in through the real UI and reaches the cluster list; run it
  with `USERNAME`/`PASSWORD` from the operator's Reaper UI secret and `BASE_URL` set to the
  port-forwarded Reaper service. `go/contract/webui_playwright_test.go` shows the `docker run`
  (pinned Playwright image, npm package cached in a volume). `LIST_TEXT` is the text the run and
  schedule lists must show (a keyspace name of the cluster).
- The static pages need the `jwtToken` cookie the login page sets (without it: 302 to
  `/webui/login.html`, same as Java); a probe or check that fetches `/webui` without logging in
  gets the redirect, not 200. Every UI call matches Java in the contract suite
  (`go/contract/webui_calls.md`).

## Note from RGO-48
- `go/e2e/` (build tag `e2e`, `make e2e`) runs three `cass-management-api:4.1.12` nodes plus the
  Go image under compose; its compose file and `env_test.go` show the sequential bootstrap
  (healthcheck on `nodetool netstats` mode `NORMAL`), the host-side waits and reading Reaper's
  log for unexpected `level=ERROR` lines (`UnexpectedErrors` in `go/e2e/logcheck.go`).
- Reaper's JWT lasts 10 minutes: a client of a long test must log in again on a 401
  (`go/e2e/client.go` does).
- `POST /repair_schedule` answers 201 with an empty body and a `Location` (as Java).
  `POST /repair_schedule/start/{id}` only sets the next activation to now: the SchedulingManager
  starts the run within its 60 s period, not at once.
- A due schedule postponed by an in-flight run of its unit keeps its next activation and fires
  on the first SchedulingManager tick after that run ends (Go deviation, decision 2026-12-18;
  Java moves it by `scheduleDaysBetween` and skips the cycle).
- `GET /cluster/{name}` reports each endpoint's status as `NORMAL - UP` with the Management API.
- One segment starts per `REAPER_REPAIR_MANAGER_SCHEDULING_INTERVAL_SECONDS` (default 30 s) per
  run: on a 3-node ring with 16 vnodes, 16 segments per node is 48 segments.
