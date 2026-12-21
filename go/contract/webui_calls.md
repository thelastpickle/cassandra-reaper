# REST calls of the web UI

> **Note.** This file describes the old UI (`src/ui`, which Java still builds), not the Preact UI
> the Go server embeds (`go/internal/webui/ui`). The new UI makes the same calls except
> `GET /reaper/features`, which it no longer sends; see
> [the design](../docs/specs/2026-12-20-webui-rewrite-design.md).

Every HTTP call the web UI (`src/ui/app`) makes, one row per call site, grouped by endpoint.
Read from the sources: `observable.js` (the shared Rx streams) and every `jsx` with `$.ajax`,
`fetch` or `EventSource`. The contract cases are in
[suite_webui_test.go](suite_webui_test.go): `TestWebUICalls` (one or more cases per kept call)
and `TestWebUIFlow` (the UI's main flow in sequence, with the token its own login returned).
`TestWebUIPlaywright` ([webui_playwright_test.go](webui_playwright_test.go),
`CONTRACT_PLAYWRIGHT=1`) runs `go/e2e/webui/check.spec.js` in a browser against the compose Go
Reaper.

Every kept call answered the same on Java and Go (status, compared headers, normalised body),
except `GET /webui` with a token (recorded expected difference: Go redirects to `webui/`).

Status: **kept** (the UI on Go makes it; it has a contract case), **N/A** (hidden on Go: a
dropped feature, RGO-42; the Go UI never makes it), **Go-only** (Java has no such route).

## How the UI talks to the server

- **jQuery defaults.** Every `$.ajax` call is same-origin, so jQuery adds
  `X-Requested-With: XMLHttpRequest`. `Accept` is `*/*` unless the call sets `dataType`:
  `dataType: 'json'` sends `application/json, text/javascript, */*; q=0.01`, `dataType: 'text'`
  sends `text/plain, */*; q=0.01`. A call with `data` and method `POST` sends the data as a form
  body (`Content-Type: application/x-www-form-urlencoded; charset=UTF-8`); a call without `data`
  sends no body and no `Content-Type`.
- **Query strings.** `$.param(obj)` (repair and schedule creation, run list) encodes a flat object
  of strings with `encodeURIComponent` and spaces as `+`; the forms join list fields with commas
  first (`tables=t1,t2`, never `tables[]=`). Path segments go through `encodeURIComponent`.
- **Authentication.** `POST /login` answers `{"username","roles","token"}`; the UI keeps the token
  in `sessionStorage` and in a `jwtToken` cookie (1 day, 30 with "Remember me"), and every page
  (`index.js`, `repair.js`, `schedules.js`, `segments.js`, ...) installs
  `$.ajaxSetup({beforeSend: Authorization: Bearer <token>})` at load. The static pages under
  `/webui` are guarded by the `jwtToken` cookie (no token: 302 to `/webui/login.html`).
  `GET /reaper/features` is sent when `observable.js` loads, before `ajaxSetup` runs: it never
  carries the token.
- **Errors.** Most error handlers show `responseText` as is (login form, add-cluster form, repair
  form, segment abort, schedule start): error bodies are user-visible text.

## Calls

| # | Method and path | Call site | Parameters | Accept | What the UI reads | Status | Covered by |
|---|---|---|---|---|---|---|---|
| 1 | `GET /reaper/features` | `observable.js:38` (every page, at load) | none; no `Authorization` | json | `snapshots`, `diagEvents`, `nodeStats`, `jmx`; any error means "all on" | Go-only | `webui-features` (expected different) |
| 2 | `GET /ping` | `observable.js:48` (`statusObservableTimer`, every 2 s, navbar status) | none | `*/*` | status only (2xx: up) | kept | `webui-ping-logged-out`, `webui-ping` |
| 3 | `POST /login` | `observable.js:61` (`login-form.jsx`) | form `username`, `password`, `rememberMe` (`true`/`false`: the checkbox's `checked`); no `Authorization` | `*/*` | `token`, `username`, `roles`; on error `responseText` | kept | `webui-login`, `webui-login-remember-me`, `webui-login-wrong-password`, `flow-login` |
| 4 | `POST /cluster/auth` | `observable.js:151` (`cluster-form.jsx:81`) | form `seedHost`; plus `jmxPort` (default `7199`), `jmxUsername`, `jmxPassword` (empty strings when blank) when `/reaper/features` says `jmx` (Java: yes, Go: no) | `*/*` | success: refreshes `GET /cluster`; error: `responseText` | kept | `webui-cluster-add-java-form`, `webui-cluster-add-go-form`, `webui-cluster-add-again`, `webui-cluster-add-bad-seed-{java,go}-form`, `flow-cluster-add` |
| 5 | `DELETE /cluster/{name}` | `observable.js:160` (`cluster-list.jsx:212`) | none (no `force`) | `*/*` | success: refreshes `GET /cluster`; error: `responseText` | kept | `webui-cluster-delete-empty`, `webui-cluster-delete-with-schedule`, `webui-cluster-delete`, `webui-cluster-delete-unknown`, `flow-cluster-delete` |
| 6 | `GET /cluster` | `observable.js:172` (`clusterNames`, every 2 s and after add/delete) | none | `*/*` | array of cluster names | kept | `webui-cluster-names*`, `flow-cluster-names*` |
| 7a | `GET /cluster/{name}` | `cluster-list.jsx:53` (each cluster row, every 30 s) | none | `*/*` | `nodes_status.endpointStates[].endpoints{dc:{rack:[node]}}` (node: `endpoint`, `hostId`, `dc`, `rack`, `status`, `severity`, `load`, `releaseVersion`, `type`), `repair_runs`, `jmx_username`, `jmx_password_is_set` | kept | `webui-cluster-status`, `webui-cluster-status-unknown`, `flow-cluster-status`, `flow-cluster-status-again` |
| 7b | `GET /cluster/{name}` | `repair-form.jsx:138` (repair and schedule forms) | none | `*/*` | `nodes_status.endpointStates[0].endpoints` (datacenter and node options) | kept | as 7a |
| 7c | `GET /cluster/{name}` | `observable.js:185` (`clusterStatusResult`, events page), `event-subscription-form.jsx:188`, `snapshot-form.jsx:76` | none | `*/*` | as 7b | N/A (pages hidden on Go) | (same request as 7a) |
| 8a | `GET /cluster/{name}/tables` | `repair-form.jsx:148` | none | `*/*` | object keyspace → table names | kept | `webui-cluster-tables`, `flow-cluster-tables` |
| 8b | `GET /cluster/{name}/tables` | `snapshot-form.jsx:84` | none | `*/*` | as 8a | N/A (snapshot page) | (same request as 8a) |
| 9 | `POST /repair_run?…` | `observable.js:218` (`repair-form.jsx:189`, type `repair`) | query from `$.param(repair.params)`: always `clusterName`, `keyspace`, `owner`, `incrementalRepair` (`false` for a full repair), `repairThreadCount` (`1`), `force` (`false`), `adaptive` (`false`), `percentUnrepairedThreshold` (`-1`); when filled `tables`, `blacklistedTables`, `nodes`, `datacenters` (comma-joined), `segmentCountPerNode`, `repairParallelism`, `intensity`, `cause`, `timeout`; incremental types add `subrangeIncrementalRepair=true` and force `repairParallelism=PARALLEL` | `*/*` | success: closes the form, refreshes `GET /repair_run`; error: `status`, `responseText` (409: offers `force=true`) | kept | `webui-run-create`, `webui-run-create-unknown-keyspace` |
| 10 | `POST /repair_schedule?…` | `observable.js:218` (`repair-form.jsx:189`, type `schedule`) | as 9, plus `scheduleTriggerTime` (`YYYY-MM-DDTHH:mm`, UTC) and `scheduleDaysBetween` | `*/*` | as 9 (refreshes `GET /repair_schedule`) | kept | `webui-schedule-create`, `webui-schedule-create-again`, `flow-schedule-create` |
| 11 | `DELETE /repair_run/{id}?owner={owner}` | `observable.js:226` (`mixin.jsx:29`, runs not RUNNING/PAUSED) | `owner` from the row | `*/*` | refreshes `GET /repair_run` | kept | `webui-run-delete`, `webui-run-delete-running`, `webui-schedule-run-delete`, `flow-run-delete` |
| 12 | `PUT /repair_run/{id}/state/{state}` | `observable.js:234` (`mixin.jsx:41`: `ABORTED`; `mixin.jsx:75`: `RUNNING` ↔ `PAUSED`) | none | `*/*` | refreshes `GET /repair_run` | kept | `webui-run-start`, `webui-run-pause`, `webui-run-resume`, `webui-run-abort`, `webui-schedule-run-abort`, `flow-run-pause`, `flow-run-resume`, `flow-run-abort` |
| 13 | `PUT /repair_run/{id}/intensity/{intensity}` | `observable.js:242` (`repair-list.jsx:121`, PAUSED runs) | intensity as typed (`0.5`) | `*/*` | refreshes `GET /repair_run` | kept | `webui-run-intensity`, `webui-run-intensity-running`, `flow-run-intensity` |
| 14 | `GET /repair_run?cluster_name={c}&limit={n}` | `observable.js:250` (`repair-list.jsx:340`, every 2 s) | `cluster_name` (`all` unless the page has `?currentCluster=`), `limit` (10, 25, 50, 100) | `*/*` | the run list (as 15) | kept | `webui-runs-all-empty`, `webui-runs-all`, `webui-runs-cluster`, `webui-runs-running`, `webui-runs-paused`, `webui-runs-resumed`, `webui-runs-aborted`, `webui-schedule-run`, `flow-run*` |
| 15 | `GET /repair_run` | `observable.js:263` (`repairs`, after 9, 11, 12, 13, 14) | none | `*/*` | per run `id`, `cluster_name`, `keyspace_name`, `column_families`, `blacklisted_tables`, `nodes`, `datacenters`, `owner`, `cause`, `state`, `intensity`, `incremental_repair`, `subrange_incremental_repair`, `repair_parallelism`, `repair_thread_count`, `segment_timeout`, `segments_repaired`, `total_segments`, `creation_time`, `start_time`, `end_time`, `pause_time`, `current_time`, `duration`, `estimated_time_of_arrival`, `last_event`, `repair_unit_id`, `adaptive_schedule` | kept | `webui-runs-empty`, `webui-runs` |
| 16 | `DELETE /repair_schedule/{id}?owner={owner}` | `observable.js:282` (`mixin.jsx:29`) | `owner` from the row | `*/*` | refreshes `GET /repair_schedule` | kept | `webui-schedule-delete`, `webui-schedule-delete-active`, `flow-schedule-delete` |
| 17 | `PUT /repair_schedule/{id}?state={state}` | `observable.js:290` (`mixin.jsx:75`: `ACTIVE` ↔ `PAUSED`) | `state` | `*/*` | refreshes `GET /repair_schedule` | kept | `webui-schedule-pause`, `webui-schedule-activate`, `webui-schedule-pause-again`, `flow-schedule-pause`, `flow-schedule-activate` |
| 18 | `GET /repair_schedule` | `observable.js:303` (`schedules`, every 2 s) | none | `*/*` | per schedule `id`, `cluster_name`, `keyspace_name`, `column_families`, `blacklisted_tables`, `nodes`, `datacenters`, `owner`, `state`, `intensity`, `incremental_repair`, `subrange_incremental_repair`, `repair_parallelism`, `repair_thread_count`, `segment_count`, `segment_count_per_node`, `segment_timeout`, `scheduled_days_between`, `next_activation`, `creation_time`, `pause_time`, `adaptive`, `percent_unrepaired_threshold` | kept | `webui-schedules*`, `flow-schedules*` |
| 19 | `PATCH /repair_schedule/{id}` | `schedule-list.jsx:112` (`fetch`, edit dialog) | JSON body `owner`, `repair_parallelism`, `intensity`, `scheduled_days_between`, `segment_count_per_node`, `percent_unrepaired_threshold`, `adaptive`: the schedule's own JSON values, except edited fields, which are strings (`"0.8"`); headers `Content-Type: application/json` and `Authorization: Bearer` set by hand (`fetch`: no `X-Requested-With`) | `*/*` | `response.ok` only | kept | `webui-schedule-edit`, `webui-schedules-edited` |
| 20 | `POST /repair_schedule/start/{id}` | `schedule-list.jsx:187` ("Run now") | none | text | success: toast; error: `responseText` | kept | `webui-schedule-run-now`, `webui-schedule-run-now-unknown`, `flow-schedule-start` |
| 21 | `GET /repair_run/{id}/segments` | `segment-list.jsx:53` (segments page, polled) | none | `*/*` | per segment `id`, `runId`, `state`, `failCount`, `replicas` (map host → dc), `coordinatorHost`, `startTime`, `endTime`, `tokenRange.baseRange.start/end` | kept | `webui-run-segments-not-started`, `webui-run-segments`, `flow-run-segments`, `flow-run-segments-running` |
| 22 | `POST /repair_run/{id}/segments/abort/{segmentId}` | `segment-list.jsx:351` | none | `*/*` | success: toast; error: `responseText` | kept | `webui-segment-abort`, `webui-segment-abort-unknown`, `flow-segment-abort` |
| 23a | `GET /reaper/datacenterAvailability` | `node-status.jsx:76` (node popup) | none | `*/*` | `datacenterAvailability` | kept | `webui-datacenter-availability` |
| 23b | `GET /reaper/datacenterAvailability` | `snapshot-screen.jsx:68` | none | `*/*` | as 23a | N/A (snapshot page) | (same request as 23a) |
| 24 | `GET /node/tokens/{cluster}/{host}` | `node-status.jsx:94` (node popup) | none | `*/*` | array of tokens | kept | `webui-node-tokens` (as a set: decision 2026-12-16) |
| 25 | `/snapshot/*` (GET, POST, DELETE) | `node-status.jsx:124,152,173`, `snapshot-screen.jsx:112`, `snapshot-form.jsx:103`, `snapshot-list.jsx:48`, `snapshot.jsx:44,65` | — | — | — | N/A (snapshots) | `webui-na-snapshots` (Go 404) |
| 26 | `/diag_event/subscription` (GET, POST, DELETE), `EventSource /diag_event/sse_listen/{id}` | `observable.js:324,332,349`, `event-screen.jsx:67` | — | — | — | N/A (diagnostic events) | `webui-na-diag-events` (Go 404) |
| 27 | `GET /node/{tpstats,dropped,clientRequestLatencies,compactions}/{cluster}/{host}` | `tpstats.jsx:43`, `dropped-messages.jsx:43`, `client-request-latency.jsx:45`, `active-compactions.jsx:44` | — | json | — | N/A (node stats) | `webui-na-node-{tpstats,dropped,latencies,compactions}` (Go 404) |

## Static UI

| Path | Notes | Status | Covered by |
|---|---|---|---|
| `GET /webui` | with the `jwtToken` cookie: Java 200 HTML, Go 302 to the relative `webui/` (expected difference, decision 2026-12-20); without: 302 to `/webui/login.html` | kept | `webui-page-root`, `webui-page-root-no-cookie` |
| `GET /webui/`, `/webui/index.html`, `repair.html`, `schedules.html`, `segments.html` | with the `jwtToken` cookie: 200 HTML; without: 302 to `/webui/login.html` | kept (status, `Content-Type`, `Location`; the two images embed different UI builds) | `webui-page-root-slash`, `webui-page-index*`, `webui-page-repair`, `webui-page-schedules`, `webui-page-segments`, `flow-page-index` |
| `GET /webui/login.html` | no token needed | kept (status, `Content-Type`) | `webui-page-login` |
| `snapshot.html` | page of a hidden feature: the Go sidebar has no link to it (the `events.js` bundle has no page of its own in `webpack.config.js`) | N/A | — |
