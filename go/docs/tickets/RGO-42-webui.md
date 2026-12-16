# RGO-42: Web UI, hide dropped features, embed, serve

**Estimate:** 1.5d · **Depends on:** RGO-36 · **Spec:** Goal 5, Architecture → Web UI

## Scope
1. **Build pipeline.** Java builds the UI through Maven (`src/server/pom.xml`: `npm install`,
   `npm run bower`, `npm run minimize`, with `navbar.template.jsx` → `navbar.jsx` replacement)
   and copies `src/ui/build` to `/assets`. In Go, `make ui` runs the same npm steps (in a pinned
   `node` container, for reproducibility) and copies `src/ui/build/` to
   `go/internal/webui/dist/`. `dist/` is git-ignored and produced in CI before `go build`. A
   placeholder `index.html` is committed so `go build` works without node.
   Reproduce the navbar template replacement step. Check what Maven substitutes (probably the
   version).
2. **Serving.** `embed.FS` served at `/webui/` with `index.html` as the directory index, like
   Dropwizard's `AssetsBundle("/assets/", "/webui", "index.html")`. Match how Dropwizard redirects
   `/webui` → `/webui/`, plus the content types and caching headers (ETag / Last-Modified as
   AssetsBundle sends them). Also handle the root path `/`: check whether Java redirects it to
   `/webui`. Guarded by RGO-36's UI filter when auth is enabled.
3. **Hide dropped features.** Minimal edits under `src/ui/app`. Shared with Java, so make them
   behind a flag the server exposes: the UI fetches a small `GET /reaper/features` JSON, or
   reads a global injected in `index.html`. Java doesn't serve this, so the UI must treat a
   missing endpoint as "all features on", keeping the Java UI unchanged. Hide:
   - snapshots: sidebar entry, `snapshot-screen.jsx`, `snapshot-form.jsx`, `snapshot-list.jsx`,
     `snapshot.jsx`, `app/snapshot.js` route
   - diag events: `event-screen.jsx` and its sidebar entry
   - node stats other than tokens: in `node-status.jsx`, the tabs or popups for `tpstats.jsx`,
     `dropped-messages.jsx`, `client-request-latency.jsx`, `active-compactions.jsx`
   Check `app/observable.js` for the calls behind those screens, so they aren't fired when hidden.
4. JMX fields in the add-cluster form (`jmxPort`, JMX user and password) are hidden the same way.

## Tests
- Go test: `/webui` redirects, `/webui/` serves `index.html`, an asset has the right content
  type, and an unauthenticated request redirects to `login.html` when auth is on.
- Manual check in the PR with screenshots: the sidebar shows no snapshots or events, the node
  popup shows only tokens, and Java Reaper with the same UI build still shows everything.

## Acceptance criteria
- The UI loads, logs in, and lists clusters, runs, and schedules on the Go server.
- The UI's dropped-feature calls never fire against Go. Check in browser devtools that no 404s
  appear on the main screens.

## Note from RGO-35
Register the UI with `api.Server.HandleApp("GET /webui/", …)` (subtree pattern). The app's path
normalisation strips one trailing slash only when the mux has no pattern for the path as is, so
`/webui/` keeps its slash and the mux's own `/webui` → `/webui/` 301 does not loop
(`TestRouter_registeredTrailingSlashKeptGoExtra`). Check that redirect against Dropwizard's
AssetsBundle redirect (status and `Location`).

## Note from RGO-36
- Wrap the UI handler for both `/webui` and `/webui/` with `s.Auth().WebuiFilter(h)` (nil `Auth`:
  returns `h`). It passes `*/login.html`, anything containing `/assets/`, and `.css`, `.js`,
  `.png`, `.jpg`, `.gif`, `.ico`, `.woff`, `.woff2`, `.ttf`; anything else needs a token in
  `Authorization: Bearer ` (exact case) or the `jwtToken` cookie, else 302 to
  `/webui/login.html` with an empty body. It checks the decoded `r.URL.Path`.
- The UI logs out client-side (drops `jwtToken` from sessionStorage and the cookie); there is no
  logout or `/jwt` endpoint.
