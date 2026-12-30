# Prometheus metrics: Java to Go inventory

Go Reaper serves Prometheus metrics on the admin port at `GET /prometheusMetrics`, as Java
does. Repair metrics keep Java's names, types, labels and units so existing dashboards and
alerts (k8ssandra's Grafana dashboards) keep working. This file lists every family Java
exports, taken from an idle Java capture
(`internal/metrics/testdata/javaprom/java-idle.txt`) plus the repair-time families the
engine registers (`internal/metrics/testdata/javaprom/golden.txt`), with what Go does.

How names are built (unchanged from Java): the engine registers metrics by Dropwizard dotted
name; a name matching one of the mapper configs of `PrometheusMetricsConfiguration` becomes the
config's name with labels taken from the name's last parts; any other name only has every
character outside `[a-zA-Z0-9:_]` (and a leading digit) replaced by `_`. Dropwizard counters
and gauges export as `gauge`; timers as `summary` in **seconds**, histograms as `summary`
unscaled, both with quantiles 0.5, 0.75, 0.95, 0.98, 0.99, 0.999 and `_count`. Names the
engine passes to `PrometheusMetricsFilter.ignoreMetric` are left out.

Below, `<c>` is the cluster name, `<k>` the keyspace (both through `MetricNameUtils.cleanName`),
`<u>` a repair unit id, `<s>` a schedule id, `<h>` a host as each name builds it.

## Kept: same name, type, labels and unit

| Prometheus family | Type | Labels | Dropwizard name (Go registers it in) |
|---|---|---|---|
| `io_cassandrareaper_service_RepairRunner_segmentsDone` | gauge | `cluster`, `keyspace`, `repairid` | `...RepairRunner.segmentsDone.<c>.<k>.<u>` (service/repair_runner.go) |
| `io_cassandrareaper_service_RepairRunner_segmentsTotal` | gauge | `cluster`, `keyspace`, `repairid` | `...RepairRunner.segmentsTotal.<c>.<k>.<u>` |
| `io_cassandrareaper_service_RepairRunner_millisSinceLastRepair` | gauge | `cluster`, `keyspace`, `repairid`, `runid` (legacy, = `repairid`) | `...RepairRunner.millisSinceLastRepair.<c>.<k>.<u>` |
| `io_cassandrareaper_service_RepairRunner_repairProgress` | gauge | `cluster`, `keyspace`, `repairid` | `...RepairRunner.repairProgress.<c>.<k>.<u>` |
| `io_cassandrareaper_service_RepairRunner_<metric>_<c>_<u>` (sanitised) | gauge | none | per-cluster forms `...RepairRunner.<metric>.<c>.<u>`; ignored (not exported) exactly when Java ignores them |
| `io_cassandrareaper_service_RepairScheduleService_millisSinceLastRepairForSchedule` | gauge | `cluster`, `keyspace`, `scheduleid` | `...RepairScheduleService.millisSinceLastRepairForSchedule.<c>.<k>.<s>` (service/repair_schedule_service.go) |
| `io_cassandrareaper_service_RepairScheduleService_unfulfilledRepairSchedule` | gauge | `cluster`, `keyspace`, `scheduleid` | `...RepairScheduleService.unfulfilledRepairSchedule.<c>.<k>.<s>` (value: see Changed) |
| `io_cassandrareaper_service_SegmentRunner_postpone` | gauge | `host`, `cluster`, `keyspace` | counter `...SegmentRunner.postpone.<h>.<c>.<k>` (service/segment_runner.go) |
| `io_cassandrareaper_service_SegmentRunner_runRepair` | summary (s) | `host`, `cluster`, `keyspace` | timer `...SegmentRunner.runRepair.<h>.<c>.<k>` |
| `io_cassandrareaper_service_SegmentRunner_repairing` | summary (s) | `host`, `cluster`, `keyspace` | timer `...SegmentRunner.repairing.<h>.<c>.<k>` |
| `io_cassandrareaper_service_SegmentRunner_abort_<h>` | gauge | none | counter `...SegmentRunner.abort.<h>` (`<h>`: dots to dashes, `null` when unset) |
| `io_cassandrareaper_service_SegmentRunner_takeLead_failed`, `..._renewLead_failed` | gauge | none | counters |
| `io_cassandrareaper_service_SegmentRunner_takeLead`, `..._renewLead`, `..._releaseLead` | summary (s) | none | timers |
| `io_cassandrareaper_service_SegmentRunner_openFiles` | summary | none | histogram (`/proc/self/fd` on Linux, `/dev/fd` on darwin, -1 elsewhere) |
| `io_cassandrareaper_service_RepairManager_repairDone_DONE`, `..._ERROR`, `..._ABORTED` | gauge | none | counters (service/repair_runner.go, service/repair_manager.go) |
| `io_cassandrareaper_management_ICassandraManagementProxy_connections_<h>` | gauge | none | counter, `<h>` = host with `.` to `x` then non-alphanumerics removed (management/factory.go) |
| `io_cassandrareaper_management_http_HttpManagementConnectionFactory_openHttpManagementConnections` | gauge | none | gauge (management/httpproxy/factory.go) |
| `io_cassandrareaper_service_Heart_updatingNodeMetrics` | summary (s) | none | timer (service/heart.go) |

The `HELP` text keeps Java's form, `Generated from Dropwizard metric import (metric=<dotted
name>, type=<class>)`, but `type` is the Dropwizard interface (`com.codahale.metrics.Gauge`,
`Counter`, `Timer`, `Histogram`), not Java's runtime class (often a lambda).

## Changed on purpose

| What | Java | Go | Why |
|---|---|---|---|
| Summaries' `_sum` | none | `<name>_sum`: the sum of every recorded value (seconds for timers) | `client_golang` always writes `_sum`; the true sum is more useful than 0 |
| A gauge whose value cannot be read (e.g. a schedule's gauge after the schedule was deleted) | `getValue` throws and the **whole scrape fails** | the sample is skipped (Debug log); the rest of the scrape is served | fixed Java bug (decision 2026-12-16) |
| A gauge whose value is NaN for any other reason (only `repairProgress` of a run with zero segments, 0/0, which run creation does not produce) | exported as `NaN` | skipped like the above | the engine reports "unreadable" as NaN, so the exporter cannot tell the two apart |
| Two Dropwizard names that sanitise to the same family and labels, or a family name shared by a gauge and a summary | written as is: an exposition Prometheus rejects | the first one (Java's order) is kept, the other skipped with a Warn log | the engine never registers such names; a scrape must stay parseable |
| `unfulfilledRepairSchedule` value when the last repair is between ~17 days and one year old | Java's "one year" is `365*24*60*60*1000` as `int`, overflowed to ~17 days | a real year | fixed Java bug (decision 2026-12-16, RGO-31) |
| Schedule gauges of a deleted schedule | stay registered forever (`cleanupMetricsRegistry` matches no real name) | removed within one scheduling period | fixed Java bug (decision 2026-12-16, RGO-32) |
| Number formatting, label order, family order | simpleclient 0.16 (`1.0`, `8.64E7`, trailing comma) | `client_golang` (`1`, `8.64e+07`) | same values once parsed; Prometheus parses both |
| Content type | `text/plain; version=0.0.4; charset=utf-8` | the same, plus content negotiation by `promhttp` (OpenMetrics or protobuf when the scraper asks) | `promhttp` default |

## Removed

| Families (Java) | Reason |
|---|---|
| All `jvm_*` families: `jvm_attribute_uptime`, `jvm_buffers_direct_capacity`, `jvm_buffers_direct_count`, `jvm_buffers_direct_used`, `jvm_buffers_mapped_capacity`, `jvm_buffers_mapped_count`, `jvm_buffers_mapped_used`, `jvm_classloader_loaded`, `jvm_classloader_unloaded`, `jvm_filedescriptor`, `jvm_gc_G1_Old_Generation_count`, `jvm_gc_G1_Old_Generation_time`, `jvm_gc_G1_Young_Generation_count`, `jvm_gc_G1_Young_Generation_time`, `jvm_memory_heap_committed`, `jvm_memory_heap_init`, `jvm_memory_heap_max`, `jvm_memory_heap_usage`, `jvm_memory_heap_used`, `jvm_memory_non_heap_committed`, `jvm_memory_non_heap_init`, `jvm_memory_non_heap_max`, `jvm_memory_non_heap_usage`, `jvm_memory_non_heap_used`, `jvm_memory_pools_CodeHeap__non_nmethods__committed`, `jvm_memory_pools_CodeHeap__non_nmethods__init`, `jvm_memory_pools_CodeHeap__non_nmethods__max`, `jvm_memory_pools_CodeHeap__non_nmethods__usage`, `jvm_memory_pools_CodeHeap__non_nmethods__used`, `jvm_memory_pools_CodeHeap__non_profiled_nmethods__committed`, `jvm_memory_pools_CodeHeap__non_profiled_nmethods__init`, `jvm_memory_pools_CodeHeap__non_profiled_nmethods__max`, `jvm_memory_pools_CodeHeap__non_profiled_nmethods__usage`, `jvm_memory_pools_CodeHeap__non_profiled_nmethods__used`, `jvm_memory_pools_CodeHeap__profiled_nmethods__committed`, `jvm_memory_pools_CodeHeap__profiled_nmethods__init`, `jvm_memory_pools_CodeHeap__profiled_nmethods__max`, `jvm_memory_pools_CodeHeap__profiled_nmethods__usage`, `jvm_memory_pools_CodeHeap__profiled_nmethods__used`, `jvm_memory_pools_Compressed_Class_Space_committed`, `jvm_memory_pools_Compressed_Class_Space_init`, `jvm_memory_pools_Compressed_Class_Space_max`, `jvm_memory_pools_Compressed_Class_Space_usage`, `jvm_memory_pools_Compressed_Class_Space_used`, `jvm_memory_pools_G1_Eden_Space_committed`, `jvm_memory_pools_G1_Eden_Space_init`, `jvm_memory_pools_G1_Eden_Space_max`, `jvm_memory_pools_G1_Eden_Space_usage`, `jvm_memory_pools_G1_Eden_Space_used_after_gc`, `jvm_memory_pools_G1_Eden_Space_used`, `jvm_memory_pools_G1_Old_Gen_committed`, `jvm_memory_pools_G1_Old_Gen_init`, `jvm_memory_pools_G1_Old_Gen_max`, `jvm_memory_pools_G1_Old_Gen_usage`, `jvm_memory_pools_G1_Old_Gen_used_after_gc`, `jvm_memory_pools_G1_Old_Gen_used`, `jvm_memory_pools_G1_Survivor_Space_committed`, `jvm_memory_pools_G1_Survivor_Space_init`, `jvm_memory_pools_G1_Survivor_Space_max`, `jvm_memory_pools_G1_Survivor_Space_usage`, `jvm_memory_pools_G1_Survivor_Space_used_after_gc`, `jvm_memory_pools_G1_Survivor_Space_used`, `jvm_memory_pools_Metaspace_committed`, `jvm_memory_pools_Metaspace_init`, `jvm_memory_pools_Metaspace_max`, `jvm_memory_pools_Metaspace_usage`, `jvm_memory_pools_Metaspace_used`, `jvm_memory_total_committed`, `jvm_memory_total_init`, `jvm_memory_total_max`, `jvm_memory_total_used`, `jvm_threads_blocked_count`, `jvm_threads_count`, `jvm_threads_daemon_count`, `jvm_threads_deadlock_count`, `jvm_threads_new_count`, `jvm_threads_peak_count`, `jvm_threads_runnable_count`, `jvm_threads_terminated_count`, `jvm_threads_timed_waiting_count`, `jvm_threads_total_started_count`, `jvm_threads_waiting_count` | no JVM; replaced by the Go runtime and process families (see New) |
| `io_dropwizard_jetty_MutableServletContextHandler_*` (`requests`, `<method>_requests`, `dispatches`, `active_*`, `1xx`..`5xx_responses_total`, `async_*_total`, `percent_4xx_*`, `percent_5xx_*`), `io_dropwizard_jersey_errors_EofExceptionWriterInterceptor_eof_exceptions`, `org_eclipse_jetty_server_HttpConnectionFactory_*_connections`, `org_eclipse_jetty_util_thread_QueuedThreadPool_dw*_*` | Dropwizard, Jersey and Jetty instrumentation; Go serves HTTP with `net/http` |
| `ch_qos_logback_core_Appender_*_total` (`all`, `trace`, `debug`, `info`, `warn`, `error`) | logback; Go logs with `log/slog` |
| `org_apache_hc_client5_http_io_HttpClientConnectionManager_cassandra_reaper_*_connections` (`available`, `leased`, `max`, `pending`) | Apache HttpClient pool; Go uses `net/http` |
| `RepairRunner_created_total`, `RepairRunner_running`, `RepairRunner_terminated_total` and the repair-run pool's `instrumented-scheduled-executor-service-N` families (`submitted`, `running`, `completed`, `duration`, `scheduled_*`) | concurrency-caps decision (2026-12-15): no `REAPER_REPAIR_RUN_THREADS` pool, one goroutine per runner |
| `io.cassandrareaper.service.Heart.runningThreadCount`, `activeThreadCount`, `queuedTaskCount`, `queuedSubmissionCount` | concurrency-caps decision: Heart's ForkJoinPool is gone (RGO-34). Java only has them with several instances in `LOCAL`, `EACH` or `SIDECAR` |
| `ReaperApplication_scheduler_*` (`created_total`, `running`, `terminated_total`), `JobStatusPoller_*`, `TimeBoundHealthCheck_pool_*`, every `instrumented_scheduled_executor_service_<N>_*` and `instrumented_delegate_<N>_*` family (auto-numbered: the app scheduler, the per-proxy job-status poller of RGO-18, the snapshot executor) | executors; Go runs goroutines and tickers |
| `SnapshotServiceSnapshotService_*` | snapshots are a dropped feature |
| `io.cassandrareaper.service.RepairManager.takeLead`, `renewLead`, `releaseLead` timers and `takeLead.failed`, `renewLead.failed` counters | RepairManager's leader election is distributed-only (RGO-30). SegmentRunner's own names are kept |
| `io.cassandrareaper.management.jmx.JmxManagementConnectionFactory.openJmxConnections`, `jmxConnectionsIntializer`, `...JmxCassandraManagementProxy.<c>.<h>.repairStatusHandlers` | JMX is a dropped feature |
| Diagnostic events' executor families | diagnostic events are a dropped feature |

## New

| Families | Source |
|---|---|
| `go_*` (`go_goroutines`, `go_threads`, `go_gc_duration_seconds`, `go_memstats_*`, `go_info`, ...) | `collectors.NewGoCollector()` |
| `process_*` (`process_cpu_seconds_total`, `process_resident_memory_bytes`, `process_open_fds`, `process_start_time_seconds`, ...; fewer on darwin) | `collectors.NewProcessCollector` |
| `<summary>_sum` on every repair summary | see Changed |
