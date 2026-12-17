# RGO-47: Contract cases for every web UI call

**Estimate:** 2d · **Depends on:** RGO-42, RGO-45 · **Spec:** Verification priority 2; Goal 5

## Scope
1. Inventory every REST call in `src/ui/app` (`observable.js` and the `jsx` files: grep for
   `$.ajax`, `fetch`, and URL building) in `go/contract/webui_calls.md`, with method, path, params,
   and the response fields the UI reads. Mark the calls that belong to hidden features as N/A.
2. One contract case per kept call. Use the UI's exact param style: form vs query, and the
   `rememberMe` checkbox value encoding.
3. Cover the flows the UI drives, in sequence: login → add cluster (`POST /cluster/auth` form) →
   cluster view with `nodes_status` → create schedule → start schedule → run view with segments →
   pause, resume, change intensity → abort segment → abort run → delete run → delete schedule →
   delete cluster.
4. Optional, if time allows: a headless smoke test (Playwright in a container) that loads
   `/webui`, logs in, and reaches the cluster list on Go Reaper.

## Acceptance criteria
- Every non-N/A call in `webui_calls.md` has a passing contract case.
- The flow sequence passes.

## Note from RGO-42
- The UI now makes one extra call at load, from every page including `login.html`:
  `GET /reaper/features` (`observable.js` `featuresSubject`, no auth header). Go answers 200
  `{"snapshots":false,"diagEvents":false,"nodeStats":false,"jmx":false}` without auth; Java has
  no such route and answers 404 (with auth on, possibly 401), which the UI reads as "all on".
  The contract case must expect the Go body on Go and accept 404 on Java (a Go-only route, not a
  Java contract): list it in `webui_calls.md` as Go-only.
- N/A calls (hidden on Go): `/snapshot/*` (node-status, snapshot pages), `/diag_event/*`
  (events page, SSE), `/node/{tpstats,dropped,clientRequestLatencies,compactions}/*`.
  Still made: `/node/tokens/{cluster}/{host}` and `/reaper/datacenterAvailability` (node popup).
- `POST /cluster/auth` from the add-cluster form: on Go (jmx false) the body is only
  `seedHost`; on Java it is `seedHost`, `jmxPort`, `jmxUsername`, `jmxPassword` as before
  (empty strings when left blank).
- Static UI serving (`/webui`, `/webui/`, assets, 404 empty, 304s, the auth redirect) is covered
  by Go tests in `internal/webui` and `internal/api/webui_test.go`; a contract case may compare
  status and `Content-Type` against Java, but not `ETag`/`Last-Modified` (deviations).

## Note from RGO-45
- Harness, compose base and conventions: `go/contract/README.md` and the RGO-45 note in RGO-46
  (services `cassandra`, `reaper-java`, `reaper-go`; register with `seedHost=cassandra`; one node
  only; cases run in order with no reset). The UI's own calls can be listed from
  `go/e2e/webui/check.spec.js`'s network recording (RGO-43 note).
- Every request carries `Origin: http://contract.test`, so the CORS headers the UI depends on are
  compared on every case. `Vary` is never compared.
- Static UI files: compare `Content-Type` and the body byte for byte only if both images embed the
  same UI build; otherwise compare the status only (`CompareOpts.StatusOnly`). `ETag` and
  `Last-Modified` are not compared unless a case lists them in `CompareOpts.Headers`.

## Note from RGO-46
- Reuse `ensureSchema(t)` (`go/contract/schema_test.go`): keyspace `contract_ks` (tables `t1`,
  `t2`) for runs, `contract_sched` (`t1`) for schedules, and the constants `clusterName`
  (`testcluster`), `seedHost` (`cassandra`). Both servers refuse a run whose tables overlap a
  schedule's with other options (409 "An existing repair unit conflicts with your repair run"),
  hence the two keyspaces. Name the case file `suite_webui_*_test.go` and leave no cluster, run or
  schedule behind (`cleanupClientGo` in `suite_client_go_cases_test.go` shows a failure cleanup).
- Harness additions: `Request.Until` (wait for a state, `*.state` for any segment),
  `CompareOpts.UnmaskKeys` (compare segment token ranges), `CompareOpts.TextBody` (most error
  bodies are plain text under `application/json` in both servers), empty bodies compare as empty,
  `Location` is compared with UUIDs masked. See the README.
- The compose node no longer sets `USE_MGMT_API`: it gossips on its container address, so
  `GET /cluster/{name}` (with `nodes_status`) and repairs work. With 64 segments per node and
  intensity 0.1 a run on one node stays RUNNING for a minute or more; a run is PAUSED right after
  `PUT …/state/PAUSED` in both.
- Behaviours already compared and equal: a second registration of the cluster (204), DELETE of a
  cluster with a schedule (409 "as it has repair schedules"), segment abort (200, the segment
  back to NOT_STARTED with `failCount` + 1), DELETE of a run by another owner (409), of an unknown
  run (404 `Repair run %s<id> not found`). `DELETE /cluster?force=true` with a RUNNING run is the
  RGO-38 expected difference (Java 202 and deletes the run too, Go 409).
