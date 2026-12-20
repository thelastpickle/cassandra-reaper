# Web UI rewrite for Go Reaper — design

Date: 2026-12-20 · Branch: `go-rewrite`

## Intent

Replace the web UI that Go Reaper serves at `/webui` with a new one that:

1. pulls in as few third-party dependencies as possible, to shrink the attack surface and the
   patching burden (the reason for the rewrite);
2. uses the simplest framework that does the job;
3. looks like a modern web app (the current one is 2015-era Bootstrap 3 / SB Admin 2).

Today's UI (`src/ui`) is ~8,000 lines of React 16 built with webpack 4 / Babel 6 / Sass, plus a
bower tree (jQuery 2.1, Bootstrap 3, flot, morris, DataTables, RxJS 2, moment, font-awesome, …),
many of them end-of-life with known CVEs. Go builds it in a pinned Node 16 container
(`go/internal/webui/build.sh`, `make ui`) and embeds the result.

## Goals

- **Go only.** The new UI is for Go Reaper. Java Reaper keeps `src/ui` on `master`; nothing here
  has to run against the Java server.
- **Feature parity** with what the current UI shows on Go Reaper — no new features, no reworked
  flows. Parity means every screen, field, column, action and confirmation listed in
  [Screens](#screens) below.
- **One vendored dependency:** Preact + htm, as a single committed ES-module file, pinned by version
  and SHA-256. No npm, no `package.json`, no bundler, no transpiler, no build step.
- **Plain `go build` gives the real UI.** The UI source is the embedded tree.
- **Modern look:** the "dark ops console" direction (see [Look](#look)).

## Non-goals

- Running on Java Reaper; the `/reaper/features` probe and the code paths that hide snapshots,
  diagnostic events, node metrics and JMX fields.
- Snapshots, live diagnostic events, event subscriptions, node tpstats / dropped messages /
  client-request latencies / compactions: dropped from Go Reaper, so not rebuilt.
- Any API change. The UI uses the existing JSON API exactly as the current UI does.
- Server-side rendering.
- Old browsers (IE, pre-ES2020). No polyfills.

## Anti-goals (a failure even if it works)

- A `node_modules`, lockfile, or any toolchain that downloads packages to build the UI shipped in
  the binary, or that runs in the Go build or unit tests. (The opt-in Playwright browser check,
  which installs Playwright in a throwaway Docker volume, is dev tooling outside the binary and
  stays.)
- Any third-party asset fetched at runtime (CDN script, web font, icon font).
- A second dependency slipping in "just for" dates, charts, selects, icons, etc.
- Inline event handlers or `eval`-style code that would block a strict Content-Security-Policy.

## Constraints

- Served by `go/internal/webui` under `/webui`, behind `auth.WebuiFilter`
  (`go/internal/auth/webui_filter.go`). The filter lets through, without a session,
  `/webui/login.html` and files ending in `.css .js .png .jpg .gif .ico .woff .woff2 .ttf`, and
  redirects everything else to `/webui/login.html` when access control is on. So: the login page
  stays a separate `login.html`, and static assets use those extensions.
- Login: `POST /login` (form) answers JSON `{token, username, roles}`; the client keeps the token
  (today: `sessionStorage` plus a `jwtToken` cookie set from JS, which is what `WebuiFilter`
  checks) and sends it on API calls. The server sets no cookie. `/ping` answers 204/500 with no
  body and only drives a "server not available" banner. 401 handling: see [Decided](#decided).
- Must keep working behind a URL prefix the way today's `getUrlPrefix(window.location.pathname)`
  does (everything before `/webui`).
- The browser check `go/e2e/webui/check.spec.js` (run by `go/contract/webui_playwright_test.go`
  with `CONTRACT_PLAYWRIGHT=1`) must pass against the new UI.

## Approaches considered

| | Approach | Trade-off |
|---|---|---|
| A | Plain JS ES modules, no framework | Zero third-party code, but we'd hand-write re-rendering, form state, modals — a small home-grown framework to maintain. |
| **B** | **Preact + htm, vendored single file, no build** | One ~10 KB dependency you can read end to end; keeps the component model, so polling lists and forms stay short. |
| C | Go `html/template` + htmx | Least JS, but adds an HTML-shaped server surface beside the JSON API — more server code and attack surface, against the goal. |

**Picked: B** (by the user). A was rejected as reinventing a worse Preact; C as growing the
server's attack surface.

## Decided

- Framework: Preact + htm, vendored (e.g. the `htm/preact/standalone` ES-module build), one file
  under `vendor/`, with its version, upstream URL and SHA-256 recorded next to it (a `VENDOR.md`
  or header comment) and a test that checks the hash.
- Single-page app with hash routing: `#/clusters`, `#/repairs`, `#/schedules`,
  `#/repairs/<id>/segments` (exact route shapes are the builder's). `login.html` is a separate
  page.
- Old page names (`repair.html`, `schedules.html`, `segments.html`, `snapshot.html`) keep working
  as tiny redirect pages to the matching hash route (query parameters such as `currentCluster`
  carried over), so bookmarks don't break.
- Styling: hand-written CSS with custom properties. Dark is the default theme; a light theme toggle
  is remembered in `localStorage`. System font stack; icons as inline SVG. No CSS framework.
- Removed from the Go side: `go/internal/webui/build.sh`, the `make ui` target, the `placeholder/`
  fallback and `pickUI`, the `ui` prerequisite of `make image`, and the Dockerfile notes about
  running `make ui` first. The webui handler serves the committed UI tree directly.
- **Version display** (brand label, "Version X" modal, "Report a bug" link — today stamped into
  `navbar.jsx` by the build): `index.html` carries placeholders that the Go webui handler fills
  once at startup from `main.version` (and git SHA / build date if available), passed into
  `webui.Handler`. No API change. ETag/Last-Modified are computed on the filled bytes.
  `.github/workflows/go.yml` stops calling `make ui`. *(Builder-check call by Claude.)*
- **Login/session bugs are fixed, not copied** (the one deliberate break from parity, by the
  user): API calls read the token from the `jwtToken` cookie (so a new tab works without
  `sessionStorage`); any 401 sends the user to `login.html` (prefix-aware) with a return
  location, and back there after login; logout and every redirect respect the URL prefix. The
  browser check gains an expired/invalid-session case.
- **Caching:** every UI file is served with `Cache-Control: no-cache` plus the existing ETag
  revalidation, so an upgrade never mixes cached and new unhashed modules. *(Claude's call.)*
- `src/ui` is **not** deleted on this branch (Java still builds it on `master` and the branch is
  merged with master periodically). Only the Go wiring to it goes.

## Look

Direction B from the mockups: dark "ops console".

- Left sidebar (~160px): Reaper mark, nav items Clusters / Repairs / Schedules; active item
  highlighted (slate background, teal text). Cluster selector and user/logout at the sidebar's
  bottom or the page header (builder's call).
- Page header: title, subtitle (cluster · count), primary action button on the right.
- Palette (dark): page `#0b1120`, sidebar `#0f172a`, borders `#1e293b`, text `#e2e8f0`, muted
  `#64748b`/`#94a3b8`, accent teal `#14b8a6` / `#2dd4bf`. Status pills with a dot: running
  sky, paused amber, done green, error/aborted red, others neutral.
- Tables: borderless rows with a hairline separator, muted header, progress shown as a thin bar.
- Modals/drawers for forms and details, styled to match.
- Light theme: same layout, neutral light palette (like mockup A).

Mockup: `.superpowers/brainstorm/*/content/visual-style.html`, option B.

## Screens

Parity reference: the current `src/ui` running on Go Reaper (features hidden). The builder
inventories exact fields and labels from these source files; the list below is the floor.

**Login** (`login-form.jsx`, `login.js`): username, password, submit; error message on failure;
redirect into the app on success. Logout from the main app.

**Shared chrome** (`navbar.jsx`, `sidebar.jsx`, `server-status.jsx`, `cluster-selection.jsx`):
nav, server status / version from `/ping` polling, current-cluster selection carried across
screens (today via `currentCluster` query parameter).

**Clusters** (`cluster-list.jsx`, `cluster-form.jsx`, `node-status.jsx`, `cluster-screen.jsx`):
- Add cluster: seed host form (no JMX fields), `POST /cluster/auth` as today.
- Cluster list with per-cluster node/datacenter/rack view and node status as today; remove
  cluster with confirmation.
- Node popup: node info and tokens (no metrics tabs).

**Repairs** (`repair-list.jsx`, `repair-form.jsx`, `repair-screen.jsx`):
- List of runs, filterable by cluster: columns State, Cluster, Keyspace, Tables, Repaired
  (progress), Start, Duration, ETA, and per-run actions — start/pause/resume/abort (state change),
  change intensity, delete, details view; split into running vs done like today.
- New repair form: every field the current form has on Go (cluster, keyspace, tables, blacklist,
  owner, nodes, datacenters, segments, parallelism, intensity, incremental/subrange options,
  cause, threads, timeout, adaptive, …), keyspace/table lookups as today, and the "Force" path
  when the server reports a conflict.
- Polling every 2 s.

**Segments** (`segment-list.jsx`, `segments.js`): per-run segment table — ID, Start token, End
token, Replicas, Host, State, Fail count, Started, Ended, Duration — with Abort and Replay on a
segment; refresh every 30 s.

**Schedules** (`schedule-list.jsx`, `repair-schedule-form.jsx`, `schedule-screen.jsx`):
- List: State, Cluster, Keyspace, Tables, Blacklist, Repair Type, Interval, Next run; actions
  activate/pause, edit (inline Save/Cancel as today), delete, details.
- New schedule form with every field of the current one.
- Polling every 2 s.

## Testing

- Update `go/e2e/webui/check.spec.js` to the new markup; it keeps its checks (login redirect,
  cluster listed, sidebar, add-cluster form without JMX, node popup with tokens, repair and
  schedule lists, no 404, no request to dropped features, no page error). The `/reaper/features`
  check changes: the new UI doesn't call it.
- Go tests in `go/internal/webui`: the handler serves `index.html` (version filled in),
  `login.html`, assets with the right content types and `Cache-Control: no-cache`; the vendored
  file's hash matches.
- No separate JS unit-test layer (it would need Node in the dev loop). Logic is covered by the
  browser check; keep UI helpers small and pure so they're easy to eyeball. *(Claude's call.)*
- Existing `go/internal/api/webui_test.go` / auth filter tests keep passing.

## Left to the builder

- Module layout of the UI files, component boundaries, a tiny `api.js` fetch wrapper replacing
  `observable.js`, and how polling is scheduled (pausing when the tab is hidden is welcome).
- Exact route shapes and how the cluster selection is kept (hash query or `localStorage`).
- Modal vs side drawer for each form/detail view.
- Date/duration formatting with `Intl` and small helpers instead of moment.
- Whether `index.html` sends a CSP meta tag (recommended: `default-src 'self'`).
- Minor visual details within the palette and layout above.
