# Go Reaper release notes (draft)

## Commands

- The binary takes the image's commands: none or `cassandra-reaper` (the server),
  `schema-migration` and `register-clusters`. `version` and `--version` are new.
- Any other command prints the usage and exits 2. The Java image's `entrypoint.sh` ran it
  (`exec "$@"`); in the Go image, use `--entrypoint` to run anything else.
- `register-clusters` refuses a seed without a numeric port (exit 1) instead of waiting for it
  forever.
- Logs are written once at startup with the effective configuration (secrets redacted), and
  `Reaper is shutting down` / `Reaper stopped` mark a SIGTERM shutdown, which finishes within
  30 s.

## Image

- Based on Red Hat UBI 10 micro (`registry.access.redhat.com/ubi10/ubi-micro:latest`) instead of
  Eclipse Temurin: no JVM and no package manager. The CA bundle sits at
  `/etc/pki/tls/certs/ca-bundle.crt` and time zones are built into the binary, so `TZ` works.
  Same variables, ports, user (1001:1001) and volume as the Java image.

## Metrics

- `/prometheusMetrics` stays on the admin port. Repair metrics (`RepairRunner`,
  `RepairScheduleService`, `SegmentRunner`, `RepairManager.repairDone.*`, the management
  connection metrics and `Heart.updatingNodeMetrics`) keep their names, types, labels and units.
- The `jvm_*` families are gone, as are the Dropwizard/Jetty/Jersey, logback, Apache HttpClient
  and executor families. Go runtime (`go_*`) and process (`process_*`) metrics replace them.
- Summaries now also carry `_sum`.
- A schedule gauge that cannot be read no longer fails the whole scrape; schedule gauges of a
  deleted schedule disappear; `unfulfilledRepairSchedule` uses a real one-year window.

The full list, with the reason for each change: [metrics.md](metrics.md).

## Web UI

- New UI: a Preact + htm app committed as plain source and
  embedded in the binary, with one vendored file and no node build. Same pages and API calls,
  hash routes (`#/clusters`, `#/repairs`, `#/schedules`), dark and light themes. The old page
  names (`repair.html`, `schedules.html`, ...) redirect to the new routes.
- Login and session fixes: the token is read from the `jwtToken` cookie, a 401 from any call
  clears it and sends the user to login once, keeping the route to come back to (only to a route
  of the UI, never to another site), and all redirects honour a URL prefix. With access control
  off the UI never shows login or sends an `Authorization` header.
- The session cookie is `SameSite=Strict`: following a link to Reaper from another site arrives
  without it and lands on the login page.
- The UI is served at `/webui/`; `GET /webui` (no trailing slash) redirects to the relative
  location `webui/`, so a URL prefix in front is kept (Java serves the page there, but its
  relative asset paths then miss).
- The Go server answers `GET /reaper/features` (new, Go only), kept for API compatibility: the
  bundled UI no longer calls it, and has no Snapshots or Live Diagnostic pages, no node stats tabs
  other than tokens and no JMX fields in the add-cluster form.
- `ETag` values differ from Java's (a SHA-256 prefix instead of murmur3), `Last-Modified` is the
  process start time, and a `POST` to a UI path gets the JSON 405 instead of Jetty's HTML page.
