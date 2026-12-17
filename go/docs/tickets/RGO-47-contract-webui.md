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
