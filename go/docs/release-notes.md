# Go Reaper release notes (draft)

## Commands

- The binary takes the image's commands: none or `cassandra-reaper` (the server),
  `schema-migration` and `register-clusters`. `version` and `--version` are new.
- Any other command prints the usage and exits 2. The Java image's `entrypoint.sh` ran it
  (`exec "$@"`); the Go image has no shell or other program to run.
- `register-clusters` refuses a seed without a numeric port (exit 1) instead of waiting for it
  forever.
- Logs are written once at startup with the effective configuration (secrets redacted), and
  `Reaper is shutting down` / `Reaper stopped` mark a SIGTERM shutdown, which finishes within
  30 s.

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

- The same UI is served at `/webui`, embedded in the binary. The Go server answers
  `GET /reaper/features` (new, Go only) and the UI hides what it reports absent: the Snapshots
  and Live Diagnostic pages, the node stats tabs other than tokens, and the JMX fields of the
  add-cluster form. Against Java, which has no such endpoint, the UI shows everything as before.
- `ETag` values differ from Java's (a SHA-256 prefix instead of murmur3), `Last-Modified` is the
  process start time, and a `POST` to a UI path gets the JSON 405 instead of Jetty's HTML page.
