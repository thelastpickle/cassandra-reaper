# Go Reaper release notes (draft)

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
