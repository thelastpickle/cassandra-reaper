# RGO-47 Contract cases for every web UI call Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** every REST call the web UI (`src/ui/app`) makes is listed in
`go/contract/webui_calls.md`; every kept call has a contract case sent exactly as the UI sends
it, and the UI's main flow (login → add cluster → … → delete cluster) runs in sequence against
Java and Go and passes. Optionally, the existing Playwright check logs in on Go Reaper inside the
contract environment.

**Architecture:** cases in `go/contract/suite_webui_test.go` (tag `contract`), on the RGO-45
harness plus what RGO-46 added (see "Note from RGO-46" in the ticket): `Request.Until`
(`*.state` for any segment), `CompareOpts.UnmaskKeys`, `CompareOpts.TextBody`,
`ensureSchema(t)` with keyspaces `contract_ks` (runs; tables `t1`, `t2`) and `contract_sched`
(schedules; `t1`), constants `clusterName` (`testcluster`) and `seedHost` (`cassandra`), and the
helpers `withCapture`, `withUntil`, `goOnly` in `suite_client_go_cases_test.go`. One
`runCases` for per-call cases, one for the flow; a failure cleanup like `cleanupClientGo`.

**Tech Stack:** RGO-45/46 harness; optional Playwright (pinned image already used by
`go/e2e/webui/check.spec.js`).

**Spec:** `go/docs/tickets/RGO-47-contract-webui.md` and its notes (RGO-42, RGO-45, RGO-46),
RGO-45 ticket notes (tolerated deviations), `go/contract/README.md`.

## Global Constraints

- A Go-vs-Java difference is a finding, not a test to bend. A recorded decision is asserted as
  `ExpectDifferent` naming it; a clear Go port bug where Java is obviously the contract (porting
  rule 2) may be fixed in Go with a test in its own commit; anything else → `blocked` with both
  responses.
- No new dependency. `make lint test build` stays green without Docker.
- File name sorts after `smoke_test.go` and RGO-46's `suite_client_go_*` files; the test leaves
  no cluster, run or schedule behind.

## Decisions (builder's calls)

1. **Inventory** (`webui_calls.md`): one row per call site, grouped by endpoint: source
   (`file:line`), method, path, how params travel (jQuery `data` on a POST → form body; `$.param`
   in the URL → query; path segments `encodeURIComponent`-ed), the response fields the UI reads
   (grep the `.then`/`subscribe` handlers and the jsx that renders them), and status: **kept**,
   **N/A (hidden on Go)** — `/snapshot/*`, `/diag_event/*`, `/node/{tpstats,dropped,
   clientRequestLatencies,compactions}/*` per the RGO-42 note — or **Go-only**
   (`GET /reaper/features`). Known kept calls (orchestrator's survey, verify): `GET
   /reaper/features`, `GET /ping`, `POST /login`, `POST /cluster/auth`, `GET /cluster`,
   `GET /cluster/{name}`, `DELETE /cluster/{name}`, `GET /cluster/{name}/tables`,
   `POST /repair_run?…`, `POST /repair_schedule?…`, `GET /repair_run?…`, `GET /repair_run`,
   `DELETE /repair_run/{id}?owner=`, `PUT /repair_run/{id}/state/{state}`,
   `PUT /repair_run/{id}/intensity/{i}`, `GET /repair_run/{id}/segments`,
   `POST /repair_run/{id}/segments/abort/{segId}`, `GET /repair_schedule`,
   `PUT /repair_schedule/{id}?state=`, `DELETE /repair_schedule/{id}?owner=`,
   `POST /repair_schedule/start/{id}`, `GET /reaper/datacenterAvailability`,
   `GET /node/tokens/{cluster}/{host}`. Also list how the UI authenticates: `Authorization:
   Bearer` from `$.ajaxSetup` after login, and the `jwtToken` cookie the static UI pages use.
2. **Exact UI encoding.** Requests carry the headers jQuery sends: `X-Requested-With:
   XMLHttpRequest` and `Accept` (`*/*` for plain calls, `application/json, text/javascript,
   */*; q=0.01` where the call sets `dataType: 'json'`). `rememberMe` is the checkbox's
   `checked` value, so the form sends `rememberMe=true` / `rememberMe=false`: cases for both.
   The add-cluster form sends only `seedHost` on Go (features `jmx: false`) and `seedHost`,
   `jmxPort`, `jmxUsername`, `jmxPassword` (empty strings) on Java: the per-call case sends the
   Java form to both (the UI against Java), and a second case sends `seedHost` only to both (the
   UI against Go); both must agree. Repair and schedule creation: build the query exactly as
   `repair-form.jsx` builds `repair.params` (read it: which keys, empty values left in or out,
   array encoding of `$.param` — `nodes[]=` vs comma-joined).
3. **Go-only route.** `GET /reaper/features` without auth: `ExpectDifferent{Reason: "Go-only:
   UI feature flags (RGO-42)", Go: Expect{Status: 200, Body:
   `{"snapshots":false,"diagEvents":false,"nodeStats":false,"jmx":false}`}}`; Java's answer is
   recorded (404 or 401).
4. **N/A calls** get one `ExpectDifferent` case per endpoint family using `Dropped(...)` (Go
   404), to show the hidden features stay dropped; not a "kept" case.
5. **Flow** (`TestWebUIFlow`, ticket item 3), in order, capturing ids per server: login (form,
   `rememberMe=false`) → `POST /cluster/auth` → `GET /cluster` → `GET /cluster/{name}` and check
   `nodes_status` is compared (mask live `load`/`totalLoad`/`severity` only if they differ
   between two reads on the *same* server; say so) → `POST /repair_schedule?…` (keyspace `contract_sched`) → `PUT
   /repair_schedule/{id}?state=ACTIVE` / `PAUSED` round → `POST /repair_schedule/start/{id}` →
   `GET /repair_run?cluster_name=…` (Until a run exists; capture it) → `GET
   /repair_run/{id}/segments` → `PUT …/state/PAUSED` (Until PAUSED) → `PUT
   …/intensity/0.5` → `PUT …/state/RUNNING` → `POST …/segments/abort/{segId}` (a segment in
   RUNNING if one can be caught with `Until`, else the NOT_STARTED abort answer, whichever both
   servers give the same) → `PUT …/state/ABORTED` → `DELETE /repair_run/{id}?owner=` → `DELETE
   /repair_schedule/{id}?owner=` → `DELETE /cluster/{name}`. Keep runs long, as RGO-46 did
   (many segments per node, low intensity).
6. **Static UI** (RGO-42 note): one case each for `GET /webui` and `GET /webui/index.html`,
   status and `Content-Type` only (the two images embed different UI builds).
7. **Optional Playwright smoke** (ticket item 4): only if it fits in the time left after the
   acceptance criteria pass. Run `go/e2e/webui/check.spec.js` with `MODE=go` against the
   compose Go Reaper (attach the Playwright container to the `reaper-contract_default` network,
   `BASE_URL=http://reaper-go:8080`) behind an env switch (`CONTRACT_PLAYWRIGHT=1`), not in
   `make contract` by default. Skip it rather than make the suite flaky, and say which.

## Tasks

### Task 1: inventory
- [ ] Read `src/ui/app/observable.js` and every jsx with `$.ajax`; write `webui_calls.md`
  (decision 1, 2). Commit `go/contract: web UI call inventory (RGO-47)`.

### Task 2: per-call cases
- [ ] `suite_webui_test.go`: one case per kept call in the UI's encoding (decisions 2–4, 6),
  error case where the UI shows one (login failure, bad seed, delete of a running run). Run
  `make contract` until green or a finding stops you. Commit `go/contract: a case for every
  web UI call (RGO-47)`.

### Task 3: flow
- [ ] `TestWebUIFlow` (decision 5); `make contract` three times green. Commit
  `go/contract: web UI flow (RGO-47)`.

### Task 4: optional Playwright, docs, gate
- [ ] Decision 7 if time allows. Update `webui_calls.md` "covered by" column and the
  contract README. `make lint test build`; self-review against the acceptance criteria
  (every non-N/A call has a passing case; the flow passes). Write notes for RGO-48/49 if any.
  Commit `go/docs: web UI contract notes (RGO-47)`.
