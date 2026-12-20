# Web UI Rewrite (Go Reaper) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the React/webpack/bower UI that Go Reaper embeds with a no-build Preact + htm UI committed under `go/internal/webui/ui/`, with the same features as today on Go and a dark "ops console" look.

**Architecture:** The UI is plain ES modules plus one vendored, hash-pinned `htm/preact/standalone` file, embedded with `go:embed` and served by the existing `go/internal/webui` handler (now `Cache-Control: no-cache`, version filled into `index.html` at startup). A single page (`index.html`) with hash routing holds Clusters, Repairs, Segments and Schedules; `login.html` is separate. A small `api.js` owns the URL prefix, the token and 401 handling.

**Tech Stack:** Go 1.26 (`embed`, `net/http`), browser ES2020 modules, Preact 10 + htm 3 (vendored), hand-written CSS, Playwright 1.49.1 browser check (existing, Docker).

**Spec:** `go/docs/specs/2026-12-20-webui-rewrite-design.md`

## Global Constraints

- One third-party file only: `go/internal/webui/ui/js/vendor/preact-htm.js` (htm's `preact/standalone.module.js`), pinned version + SHA-256, checked by a Go test. No npm, `package.json`, lockfile, bundler or transpiler anywhere under `go/`.
- No runtime fetch of third-party assets (no CDN, web fonts, icon fonts). System font stack; icons as inline SVG.
- CSP-clean: `index.html` and `login.html` carry `<meta http-equiv="Content-Security-Policy" content="default-src 'self'; img-src 'self' data:; style-src 'self'; script-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'self'">`. Therefore: no inline `<script>`, no `on*=` attributes, no string `style="..."` attributes in HTML files (Preact style *objects* are fine: they go through CSSOM).
- Modern browsers only; no polyfills.
- No API change. Endpoints and parameters exactly as the current UI sends them (references below).
- URL prefix: everything in `location.pathname` before `/webui` (today's `getUrlPrefix`, `src/ui/app/jsx/mixin.jsx:170`). Every API call and every redirect uses it.
- Static file extensions must be ones `auth.WebuiFilter` lets through unauthenticated (`go/internal/auth/webui_filter.go:21`): only `login.html`, `.css`, `.js` (and images/fonts) — no `.mjs`, no `.json` assets.
- Polling: lists and `/ping` every 2000 ms; segments every 30000 ms; polling pauses while `document.hidden`.
- Look (dark default): page `#0b1120`, sidebar `#0f172a`, borders `#1e293b`, text `#e2e8f0`, muted `#64748b`/`#94a3b8`, accent `#14b8a6` (buttons) / `#2dd4bf` (active nav, progress). Pills with a leading dot: running sky (`#0c4a6e`/`#7dd3fc`), paused amber (`#422006`/`#fcd34d`), done green (`#052e16`/`#86efac`), error/aborted red (`#450a0a`/`#fca5a5`), other neutral. Light theme = same layout, neutral light palette (mockup A); toggle stored in `localStorage["reaper-theme"]`.
- `src/ui` is not touched (Java still builds it).
- Selector contract for the browser check (keep these stable): login fields `#in_username`, `#in_password`, `#in_rememberMe`, button text `Login`; sidebar `nav.sidebar` with links `Clusters`, `Repairs`, `Schedules`; add-cluster seed field `#in_seed_node`; node buttons `button.node`; node dialog `dialog.node-dialog` containing text `Host id` and a `.tokens` element; repair and schedule tables `table.runs`, `table.schedules`; segment table `table.segments`; toast container `#toasts`.

## Review Focus

1. **Open redirect via the login return location** — `login.html?next=...` must only ever navigate to `<prefix>/webui/index.html#/...`; anything else (absolute URL, `//host`, `javascript:`) falls back to `#/clusters`. Test in Task 4.
2. **Expired/invalid token** — a 401 from any API call (including the polling ones) clears the token and lands on login once, not in a redirect loop or a storm of parallel redirects. Test in Task 4.
3. **Names needing escaping** — cluster names, keyspaces and IDs go into URL paths with `encodeURIComponent` and into the DOM only as text (htm escapes; never `dangerouslySetInnerHTML`). The version placeholders are HTML-escaped by Go. Tests in Tasks 2 and 5.
4. **Auth off** — with access control disabled there is no `/login` endpoint and no token; the UI must work without ever showing login or sending `Authorization: Bearer null`. Covered by running the check with empty `USERNAME` in Task 9.
5. **Server unreachable mid-session** — `/ping` failing shows the "server not available" banner and lists keep their last data instead of blanking or throwing. Test in Task 4.

## How to run the browser check

Every UI task verifies with the existing Playwright check against Go Reaper in the contract compose environment:

```bash
cd go
make image VERSION=contract IMAGE=cassandra-reaper:contract-go
CONTRACT_PLAYWRIGHT=1 CONTRACT_GO_IMAGE=cassandra-reaper:contract-go \
  go test -tags contract -count=1 -timeout 20m -v -run 'TestWebUIPlaywright' ./contract/...
```

Expected on success: every line `PASS ...`, the test ends `--- PASS: TestWebUIPlaywright`. Screenshots go to the shots dir the test logs. (If the runner's `TestMain` needs more than `-run` selects, use `CONTRACT_PLAYWRIGHT=1 make contract`.) After Task 1, `make image` no longer depends on `make ui`.

---

### Task 1: Serve the committed UI tree; drop the node build

**Files:**
- Create: `go/internal/webui/ui/index.html`, `go/internal/webui/ui/login.html` (minimal shells: CSP meta, `<link rel="stylesheet" href="css/app.css">`, `<div id="app"></div>`, `<script type="module" src="js/app.js">` / `js/login.js`), `go/internal/webui/ui/css/app.css` (empty for now), `go/internal/webui/ui/js/app.js`, `go/internal/webui/ui/js/login.js` (empty modules)
- Modify: `go/internal/webui/webui.go` (embed `all:ui`, drop `dist`, `placeholder`, `pickUI`, `gitkeep`; set `Cache-Control: no-cache` on 200 and 304), `go/internal/webui/doc.go`, `go/internal/webui/webui_test.go`
- Delete: `go/internal/webui/build.sh`, `go/internal/webui/placeholder/`, `go/internal/webui/dist/` (incl. `.gitkeep`)
- Modify: `go/Makefile` (remove `ui` target and `image: ui` prerequisite), `go/Dockerfile` (comments about `make ui`), `.gitignore:45-48` (remove the dist lines), `.github/workflows/go.yml` (remove both "Build the web UI" steps and the `src/ui/**` path filters), `go/e2e/webui/README.md` (`make build` instead of `make ui build`)

**Interfaces:**
- Produces: `webui.Handler(version string) http.Handler` signature arrives in Task 2; this task keeps `Handler()`.
- Produces: the `go/internal/webui/ui/` tree layout every later task adds files to: `css/`, `js/`, `js/lib/`, `js/components/`, `js/screens/`, `js/vendor/`.

- [ ] **Step 1: Write the failing tests** in `webui_test.go`: delete `TestPickUI`; add

```go
func TestHandler_cacheControl(t *testing.T) {
	h := newTestHandler(t)
	got := get(h, "/webui/index.js")
	if cc := got.Header.Get("Cache-Control"); cc != "no-cache" {
		t.Fatalf("200 Cache-Control %q", cc)
	}
	got = get(h, "/webui/index.js", "If-None-Match", got.Header.Get("ETag"))
	if got.StatusCode != 304 || got.Header.Get("Cache-Control") != "no-cache" {
		t.Fatalf("304: %d %q", got.StatusCode, got.Header.Get("Cache-Control"))
	}
}
```

and change `TestHandler_embedded` to assert the embedded `index.html` contains `Content-Security-Policy` and `js/app.js`, and `login.html` contains `js/login.js`.

- [ ] **Step 2: Run** `cd go && go test ./internal/webui/` — Expected: FAIL (no Cache-Control; embedded index is the placeholder).

- [ ] **Step 3: Implement** the changes listed under Files. `Handler()` builds from `fs.Sub(ui, "ui")`; the package comment says the UI is committed source, no build.

- [ ] **Step 4: Run** `cd go && go test ./internal/webui/ ./internal/api/ && go vet ./... && make build` — Expected: PASS, binary builds without docker or node.

- [ ] **Step 5: Commit** `go/webui: serve the committed UI tree, drop the node build`

---

### Task 2: Fill the version into index.html at startup

**Files:**
- Modify: `go/internal/webui/webui.go`, `go/internal/webui/webui_test.go`, `go/internal/api/server.go:111` and `Options`, `go/cmd/reaper/app.go:166` (pass `version`), `go/internal/api/webui_test.go`
- Modify: `go/internal/webui/ui/index.html` (add `<meta name="reaper-version" content="{{VERSION}}">`, `<meta name="reaper-git-sha" content="{{GIT_SHA}}">`, `<meta name="reaper-build-date" content="{{BUILD_DATE}}">`)

**Interfaces:**
- Produces: `type BuildInfo struct { Version, GitSHA, BuildDate string }`; `func Handler(version string) http.Handler` (fills `GitSHA`/`BuildDate` from `runtime/debug.ReadBuildInfo` settings `vcs.revision` / `vcs.time`, empty when absent); internal `newHandler(fsys fs.FS, modTime time.Time, info BuildInfo) (*handler, error)` replaces `{{VERSION}}`, `{{GIT_SHA}}`, `{{BUILD_DATE}}` in `index.html` only, each value through `html.EscapeString`, before computing the ETag.
- Produces: `api.Options.Version string` → `webui.Handler(opts.Version)`.
- Produces for JS (Task 4): the three `<meta>` tags; empty content means unknown.

- [ ] **Step 1: Write the failing test**

```go
func TestNewHandler_fillsBuildInfo(t *testing.T) {
	fsys := fstest.MapFS{"index.html": {Data: []byte(`<meta content="{{VERSION}}|{{GIT_SHA}}|{{BUILD_DATE}}">`)},
		"a.js": {Data: []byte(`"{{VERSION}}"`)}}
	h, err := newHandler(fsys, testModTime, BuildInfo{Version: `4.0.0"<x>`, GitSHA: "abc123", BuildDate: "2026-12-20T10:00:00Z"})
	if err != nil { t.Fatal(err) }
	if got := get(h, "/webui/").body; got != `<meta content="4.0.0&#34;&lt;x&gt;|abc123|2026-12-20T10:00:00Z">` {
		t.Fatalf("index %q", got)
	}
	if got := get(h, "/webui/a.js").body; got != `"{{VERSION}}"` {
		t.Fatalf("only index.html is filled: %q", got)
	}
}
```

Update every other `newHandler(...)` call site in the tests to pass `BuildInfo{}`.

- [ ] **Step 2: Run** `cd go && go test ./internal/webui/` — Expected: FAIL (undefined BuildInfo).
- [ ] **Step 3: Implement** per Interfaces; wire `version` from `cmd/reaper` through `api.Options.Version`.
- [ ] **Step 4: Run** `cd go && go test ./internal/webui/ ./internal/api/ ./cmd/reaper/` — Expected: PASS.
- [ ] **Step 5: Commit** `go/webui: fill the version into index.html at startup`

---

### Task 3: Vendor Preact + htm, pinned by hash

**Files:**
- Create: `go/internal/webui/ui/js/vendor/preact-htm.js` (byte-for-byte `htm@3.1.1` `preact/standalone.module.js` from the npm registry tarball `https://registry.npmjs.org/htm/-/htm-3.1.1.tgz`; verify the tarball's `dist.integrity` from `https://registry.npmjs.org/htm/3.1.1` first)
- Create: `go/internal/webui/VENDOR.md` (package, version, upstream URL, tarball integrity, file SHA-256, what it exports, how to bump) — outside `ui/` so it isn't served
- Create: `go/internal/webui/vendor_test.go`

**Interfaces:**
- Produces: `import { html, render, useState, useEffect, useRef, useCallback } from '../vendor/preact-htm.js'` (check the file exports the hooks; if the standalone build lacks one, list what it has in VENDOR.md and use only those).

- [ ] **Step 1: Write the failing test** `TestVendoredPreactHash`: reads `ui/js/vendor/preact-htm.js` from the embedded FS and compares `sha256` hex with a constant `preactHTMSHA256` declared in the test; also asserts no file under `ui/js/vendor/` other than `preact-htm.js`.
- [ ] **Step 2: Run** `cd go && go test ./internal/webui/ -run Vendored` — Expected: FAIL (file missing).
- [ ] **Step 3: Download, verify integrity, commit the file and put its SHA-256 in the constant and VENDOR.md.**
- [ ] **Step 4: Run** the same test — Expected: PASS.
- [ ] **Step 5: Commit** `go/webui: vendor htm 3.1.1 preact standalone, pinned`

---

### Task 4: Core: api/session, login page, app shell, theme, legacy redirects

**Files:**
- Create: `ui/js/lib/prefix.js`, `ui/js/lib/session.js`, `ui/js/lib/api.js`, `ui/js/lib/poll.js`, `ui/js/lib/format.js`, `ui/js/lib/router.js`, `ui/js/lib/theme.js`
- Create: `ui/js/components/shell.js` (sidebar, header, cluster selector, server-down banner, version dialog, logout, theme toggle), `ui/js/components/dialog.js`, `ui/js/components/pill.js`, `ui/js/components/progress.js`, `ui/js/components/toast.js`, `ui/js/components/icons.js`
- Create: `ui/css/app.css` (tokens, both themes, layout, table, form, pill, dialog, toast)
- Modify: `ui/js/app.js`, `ui/js/login.js`, `ui/login.html`
- Create: `ui/repair.html`, `ui/schedules.html`, `ui/segments.html`, `ui/snapshot.html` (each: CSP meta + `<script type="module" src="js/legacy.js">`), `ui/js/legacy.js`
- Modify: `go/e2e/webui/check.spec.js` (remove `MODE=java` branches and the `/reaper/features` checks; new checks below), `go/e2e/webui/README.md` (drop the Java section)

(All `ui/` paths are under `go/internal/webui/`.)

**Interfaces:**
- `prefix.js`: `export const PREFIX: string` (part of `location.pathname` before `/webui`), `export function url(path: string): string` (`PREFIX + path`).
- `session.js`: `getToken(): string|null` (the `jwtToken` cookie), `setToken(token: string, remember: boolean)` (cookie `jwtToken`, `path=/`, `SameSite=Strict`, `Secure` when `location.protocol === 'https:'`, `Max-Age` 30 days if remember else 1 day — today's lifetimes), `clearToken()`, `toLogin()` (clears token, navigates once to `url('/webui/login.html') + '?next=' + encodeURIComponent(location.hash)`; a module flag prevents repeat calls), `safeNext(next: string): string` (returns `next` only if it matches `^#\/[A-Za-z0-9\/_\-?=&%.]*$`, else `'#/clusters'`).
- `api.js`: `api(method: string, path: string, opts?: {query?: object, form?: object, json?: object}) => Promise<any>` — adds `Authorization: Bearer <token>` only when a token exists; `query` → URLSearchParams (skips `undefined`/`null`); `form` → `application/x-www-form-urlencoded` body; `json` → JSON body; resolves parsed JSON, or text, or `null` on 204; on 401 calls `toLogin()` and rejects; other non-2xx reject `ApiError {status, message: responseText}`.
- `poll.js`: `usePoll(fn: () => Promise<T>, ms: number, deps: any[]) => {data: T|undefined, error: Error|undefined, refresh: () => void}` — keeps the last good `data` when a call fails; skips ticks while `document.hidden`; refreshes on `visibilitychange` to visible.
- `format.js`: `fmtDate(isoOrMillis): string` (`Intl.DateTimeFormat`, local time, `YYYY-MM-DD HH:mm`-like), `fmtDuration(ms: number): string` (`1h 4m`, `3m 12s`), `fmtRelative(isoOrMillis): string` (`Intl.RelativeTimeFormat`).
- `router.js`: `useRoute() => {path: string, params: URLSearchParams}` from `location.hash` (`#/repairs?currentCluster=x`); `navigate(hash: string)`.
- `shell.js`: `Shell({active, children})`; the selected cluster lives in the hash query `currentCluster` (absent = all), as today's `?currentCluster=`.
- `toast.js`: `toast(message: string, kind: 'success'|'error'|'info')`, rendered into `#toasts`.
- `dialog.js`: `Dialog({open, title, onClose, className, children})` on a native `<dialog>` element.
- `app.js` routes: `#/clusters` (default), `#/repairs`, `#/repairs/<runId>/segments`, `#/schedules`; screens arrive in Tasks 5–8 (placeholder component until then).
- `legacy.js` maps `index.html?currentCluster=x` style links: `repair.html` → `#/repairs`, `schedules.html` → `#/schedules`, `segments.html?repairRunId=<id>` → `#/repairs/<id>/segments`, `snapshot.html` → `#/clusters`, carrying `currentCluster`; uses `location.replace`. `app.js` also reads a `currentCluster` search param on `index.html` into the hash once.
- Login: form `POST /login` with `username`, `password`, `rememberMe` (form-encoded, as `observable.js:62-64`); on success `setToken(token, rememberMe)` and go to `index.html` + `safeNext(next)`; on failure show the server message inline. If `/login` answers 404 (access control off), go straight to `index.html`.
- Version dialog: opened from the brand; shows `Version <v>`, commit link `https://github.com/thelastpickle/cassandra-reaper/commit/<sha>` only when sha non-empty, build date when non-empty; sidebar footer has "Report a bug" → `https://github.com/thelastpickle/cassandra-reaper/issues/new?body=**Spotted on <v> (<sha>)**` (URL-encoded) — as `src/ui/app/navbar.template.jsx:54-88`.
- Server banner: `GET /ping` every 2000 ms; non-2xx/network error shows "Reaper server is not available" banner (as `server-status.jsx`).

- [ ] **Step 1: Write the failing checks** in `check.spec.js` (keep login, sidebar, no-404, no-forbidden-request, no-page-error checks; make the sidebar locator `nav.sidebar`):
  - `login with next returns to the route`: open `/webui/login.html?next=%23%2Fschedules`, log in → URL ends with `/webui/index.html#/schedules`.
  - `login ignores an unsafe next`: `?next=https%3A%2F%2Fevil.example` → URL ends with `#/clusters`.
  - `invalid token goes to login once`: set cookie `jwtToken=garbage`, open `/webui/index.html#/repairs` → ends on `login.html?next=%23%2Frepairs`; count of navigations to `login.html` is 1.
  - `legacy page redirects`: `/webui/repair.html?currentCluster=<CLUSTER>` → hash `#/repairs?currentCluster=<CLUSTER>`.
  - `theme toggle persists`: click the toggle, reload → `document.documentElement.dataset.theme === 'light'`.
  - `version dialog`: click the brand → `dialog` contains `Version contract`.
  - `server-down banner`: `page.route('**/ping', r => r.abort())`, wait 3 s → text `Reaper server is not available` visible; unroute → it disappears.
- [ ] **Step 2: Run** the browser check (see "How to run") — Expected: the new checks FAIL.
- [ ] **Step 3: Implement** the files and interfaces above, plus the CSS for both themes per Global Constraints.
- [ ] **Step 4: Run** the browser check — Expected: all core checks PASS (cluster/repair/schedule list checks may still FAIL until Tasks 5–8; note which).
- [ ] **Step 5: Commit** `go/webui: core shell, login and session handling`

---

### Task 5: Clusters screen

**Files:**
- Create: `ui/js/screens/clusters.js`, `ui/js/screens/cluster-form.js`, `ui/js/screens/node-dialog.js`
- Modify: `ui/js/app.js` (route), `go/e2e/webui/check.spec.js`
- Parity reference: `src/ui/app/jsx/cluster-screen.jsx`, `cluster-list.jsx`, `cluster-form.jsx`, `node-status.jsx` (ignore snapshot, metrics tabs and JMX code)

**Interfaces:**
- Consumes: `api`, `usePoll`, `Shell`, `Dialog`, `toast`, `Pill`.
- API: `GET /cluster` (names), `GET /cluster/{name}` (status, `nodes_status.endpointStates[0].endpoints` by DC → rack → nodes, polled 2000 ms), `POST /cluster/auth` form `seedHost` (field `#in_seed_node`), `DELETE /cluster/{name}` behind a confirm dialog ("Forget cluster"), `GET /reaper/datacenterAvailability`, `GET /node/tokens/{cluster}/{endpoint}`.
- Layout: one card per cluster; DCs side by side, racks inside, one `button.node` per node coloured by status and showing what `node-status.jsx` shows on the button; clicking opens `dialog.node-dialog` with host id, address, DC/rack, status fields and the `.tokens` list.

- [ ] **Step 1: Write the failing checks:** keep `cluster list shows the cluster`, `add-cluster form has no JMX fields`, `node popup shows tokens and no tabs` (now `dialog.node-dialog` has text `Host id`, one `.tokens`, zero `[role=tab]`); add `cluster name is rendered as text` — `page.route` `**/cluster` to return `["<img src=x onerror=window.__xss=1>"]` and assert `window.__xss` is undefined and the literal text is visible.
- [ ] **Step 2: Run** the browser check — Expected: those FAIL.
- [ ] **Step 3: Implement** the three screens.
- [ ] **Step 4: Run** the browser check — Expected: cluster checks PASS.
- [ ] **Step 5: Commit** `go/webui: clusters screen`

---

### Task 6: Repairs screen and the shared repair/schedule form

**Files:**
- Create: `ui/js/screens/repairs.js`, `ui/js/screens/repair-form.js`
- Modify: `ui/js/app.js`, `go/e2e/webui/check.spec.js`
- Parity reference: `src/ui/app/jsx/repair-screen.jsx`, `repair-list.jsx`, `repair-form.jsx` (`_onAdd` at :188 is the exact parameter mapping), `src/ui/app/observable.js:200-270`

**Interfaces:**
- Produces: `RepairForm({formType: 'repair'|'schedule', cluster, onDone})` — Task 8 reuses it with `formType: 'schedule'`.
- `buildRepairParams(state, formType) => object` exported from `repair-form.js`, mapping exactly as `repair-form.jsx:188-246`: `clusterName`, `keyspace`, `owner`; schedule only: `scheduleTriggerTime` (UTC `YYYY-MM-DDTHH:mm`), `scheduleDaysBetween`; optional `tables`, `segmentCountPerNode`, `repairParallelism`, `intensity`, `cause`, `nodes`, `datacenters`, `blacklistedTables`, `repairThreadCount` (>0 only), `timeout`; always `incrementalRepair` (`"false"` unless type incremental/incremental_subrange → `"true"` and `repairParallelism=PARALLEL`; subrange adds `subrangeIncrementalRepair=true`), `force` (`"false"` default), `adaptive` (`"false"` default), `percentUnrepairedThreshold` (`"-1"` default). Submit: `POST /repair_run` or `POST /repair_schedule` with these as query parameters. On a conflict answer, show the "Force" confirmation and resubmit with `force=true` (as `repair-form.jsx` `_onForce`).
- Form lookups: keyspaces from `GET /cluster/{name}`, tables from `GET /cluster/{name}/tables`; nodes/datacenters choices from the cluster status. Multi-value fields (tables, blacklist, nodes, datacenters) are tag inputs built in-house (no select library), joined with `,`.
- List: `GET /repair_run?clusterName=&limit=` polled 2000 ms (copy the query `observable.js:251` builds); "Running" and "Done" sections, collapsible; `table.runs` columns State, Cluster, Keyspace, Tables, Repaired (progress bar `segments_repaired/total_segments`), Start, Duration, ETA; row actions as `repair-list.jsx`: start/pause/resume/abort → `PUT /repair_run/{id}/state/{STATE}`, intensity → `PUT /repair_run/{id}/intensity/{x}`, delete → `DELETE /repair_run/{id}?owner=`, details dialog, "View segments" → `#/repairs/{id}/segments`.

- [ ] **Step 1: Write the failing checks:** keep `repair run list shows the <LIST_TEXT> entry` (in `table.runs`); add `new repair form posts today's parameters` — intercept `POST **/repair_run?**` with `page.route` returning 201 `{}`, fill cluster/keyspace/owner, choose type Incremental, submit, and assert the captured query has `incrementalRepair=true`, `repairParallelism=PARALLEL`, `force=false`, `adaptive=false`, `percentUnrepairedThreshold=-1`.
- [ ] **Step 2: Run** the browser check — Expected: those FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the browser check — Expected: repair checks PASS.
- [ ] **Step 5: Commit** `go/webui: repairs screen and repair form`

---

### Task 7: Segments screen

**Files:**
- Create: `ui/js/screens/segments.js`
- Modify: `ui/js/app.js`, `go/e2e/webui/check.spec.js`
- Parity reference: `src/ui/app/jsx/segment-list.jsx`

**Interfaces:**
- `GET /repair_run/{id}/segments` every 30000 ms; `table.segments` columns ID, Start token, End token, Replicas, Host, State, Fail count, Started, Ended, Duration; grouped by state as `segment-list.jsx` does; "Abort" on running and "Replay" on done segments → `POST /repair_run/{runId}/segments/abort/{segmentId}`, toast on result, then refresh.

- [ ] **Step 1: Write the failing check** `segments page lists segments`: from `table.runs` click the first "View segments" → URL hash matches `#/repairs/.+/segments`, `table.segments tbody tr` count > 0.
- [ ] **Step 2: Run** — Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** — Expected: PASS.
- [ ] **Step 5: Commit** `go/webui: segments screen`

---

### Task 8: Schedules screen

**Files:**
- Create: `ui/js/screens/schedules.js`, `ui/js/screens/schedule-edit.js`
- Modify: `ui/js/app.js`, `go/e2e/webui/check.spec.js`
- Parity reference: `src/ui/app/jsx/schedule-screen.jsx`, `schedule-list.jsx`, `repair-schedule-form.jsx`, `observable.js:280-310`

**Interfaces:**
- Consumes: `RepairForm({formType: 'schedule'})` from Task 6 for "New schedule".
- List: `GET /repair_schedule?clusterName=` polled 2000 ms; `table.schedules` columns State, Cluster, Keyspace, Tables, Blacklist, Repair Type, Interval, Next run; actions: activate/pause → `PUT /repair_schedule/{id}?state=ACTIVE|PAUSED`, "Run now" → `POST /repair_schedule/start/{id}`, delete → `DELETE /repair_schedule/{id}?owner=`, details dialog, "Edit".
- Edit: `buildSchedulePatch(form) => object` in `schedule-edit.js` with keys exactly as `schedule-list.jsx:60-95`: `owner`, `repair_parallelism`, `intensity`, `scheduled_days_between`, `segment_count_per_node`, `percent_unrepaired_threshold`, `adaptive` (numeric zero is kept); `PATCH /repair_schedule/{id}` JSON; Save/Cancel; Save disabled while saving; error shown inline.

- [ ] **Step 1: Write the failing checks:** keep `repair schedule list shows the <LIST_TEXT> entry` (in `table.schedules`); add `edit sends a PATCH with zero intensity kept` — intercept `PATCH **/repair_schedule/**` (return 200 `{}`), open Edit on the first row, set intensity `0`, Save, assert JSON body has `"intensity":0`.
- [ ] **Step 2: Run** — Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** — Expected: PASS.
- [ ] **Step 5: Commit** `go/webui: schedules screen`

---

### Task 9: Auth-off run, docs, final sweep

**Files:**
- Modify: `go/contract/webui_playwright_test.go` (run the check a second time with `USERNAME=` and `PASSWORD=` against a Go Reaper with access control off, if the compose env has one; otherwise add a `-e AUTH=off` variant documented in the README and run it by hand), `go/e2e/webui/check.spec.js` (when `USERNAME` is empty assert no request carried an `Authorization` header and `login.html` was never visited)
- Modify: `go/docs/release-notes.md` (new UI, Go only, no node build, login/session fixes), `go/README.md` (no `make ui`), `go/internal/webui/doc.go`

- [ ] **Step 1: Write the failing check** for auth off (above).
- [ ] **Step 2: Run** it — Expected: FAIL until handled (e.g. `Bearer null`).
- [ ] **Step 3: Fix** anything it finds; update the docs.
- [ ] **Step 4: Run** `cd go && make lint test build` and the browser check with and without auth — Expected: all PASS; `grep -rE "node_modules|package\.json|npm " go --include=Makefile --include=Dockerfile --include=*.sh` prints nothing except the Playwright test.
- [ ] **Step 5: Commit** `go/webui: auth-off check and docs`
