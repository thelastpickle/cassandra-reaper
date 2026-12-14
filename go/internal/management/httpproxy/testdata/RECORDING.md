# Recorded Management API payloads

`proxy_test.go` serves these files from an `httptest.Server` and reads them through the generated
client (`internal/management/mgmtapi`), so they also check that the client decodes what a real
server sends.

| | |
|---|---|
| Recorded on | 2026-12-14 (re-recorded the same day when `delete_repairs_v2.http` was added, again for RGO-16's repair job, and again for RGO-17's metrics) |
| Image | `k8ssandra/cass-management-api:4.1.12` |
| Digest | `sha256:30d9e7a47526d8951b50747ea7ad04126bbd5f98852ed4c81d70a1812a95fabf` |
| Cassandra | 4.1.12 (`release_version.txt`) |
| Management API server | 0.1.131 (`/opt/management-api/datastax-mgmtapi-server-0.1.131.jar` in the image) |
| Management API client spec | 0.1.104 (`mgmtapi/SOURCE.md`, the version Java's client uses) |

The server is newer than the client spec. Every recorded file decodes through the generated
client; `job_status_repair.json` needs the `Job` override in `mgmtapi/gen/overrides.json`
(`submit_time` and `end_time` arrive as strings).

## Setup

One node, started by `record.sh`:

```
docker run -d -e USE_MGMT_API=true -e MAX_HEAP_SIZE=500M -e HEAP_NEWSIZE=100M -p 8080:8080 -p 9000:9000 <image@digest>
```

The script waits for `GET /api/v0/probes/readiness` to return 200, then creates the schema with
`cqlsh` inside the container:

```
CREATE KEYSPACE reaper_test WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
CREATE TABLE reaper_test.t_stcs (id int PRIMARY KEY, v text);
CREATE TABLE reaper_test.t_twcs (id int PRIMARY KEY, v text) WITH compaction = {'class': 'TimeWindowCompactionStrategy'};
```

For the metrics files it then writes three rows to `t_stcs` and runs `nodetool flush reaper_test`,
so `t_stcs` has an unrepaired SSTable. It removes the container on exit, success or failure.

## Files

| File | Request |
|---|---|
| `endpoints.json` | `GET /api/v0/metadata/endpoints` |
| `rangetoendpoint_reaper_test.json` | `GET /api/v2/tokens/rangetoendpoint?keyspaceName=reaper_test` |
| `keyspaces.json` | `GET /api/v0/ops/keyspace` |
| `tables_v0_reaper_test.json` | `GET /api/v0/ops/tables?keyspaceName=reaper_test` |
| `tables_v1_reaper_test.json` | `GET /api/v1/ops/tables?keyspaceName=reaper_test` |
| `release_version.txt` | `GET /api/v0/metadata/versions/release` (`Accept: text/plain`) |
| `compactions.json` | `GET /api/v1/ops/tables/compactions` |
| `delete_repairs_v2.http` | `DELETE /api/v2/repairs` (status line and headers too, `curl -si`) |
| `put_repair_v2_response.json` | `PUT /api/v2/repairs` with `{"keyspace":"reaper_test","tables":["t_stcs"],"full_repair":true,"repair_parallelism":"parallel","repair_thread_count":1,"associated_tokens":[]}` |
| `job_status_repair.json` | `GET /api/v0/ops/executor/job?job_id=<repair_id>`, polled until `status` is no longer `RUNNING` (at most 2 minutes) |
| `metrics_pending_tasks.txt` | `GET :9000/metrics?name=org_apache_cassandra_metrics_thread_pools_pending_tasks` (metrics port, Prometheus text) |
| `metrics_percent_repaired.txt` | `GET :9000/metrics?name=org_apache_cassandra_metrics_table_percent_repaired` |

Each other file is the response body byte for byte (`curl -s`). `DELETE /api/v2/repairs`
answers 202 with an empty body, which the generated client decodes to a nil
`RepairRequestResponse`. `compactions.json` is `[]`: the idle node had no compaction running.
Non-empty compactions, several nodes, Stargate entries and removed nodes come from the Java
tests' inline payloads, ported as Go literals. On one node with RF 1 the repair has nothing to
stream, so the job completes at once with a single `COMPLETE` status change; richer sequences
(START, PROGRESS, ERROR) come from the Java tests' inline jobs.

The metrics files are what `metrics_test.go` serves for `/metrics`. In `metrics_percent_repaired.txt`
`reaper_test.t_stcs` reads `0.0` (its flushed SSTable is unrepaired) and the empty `t_twcs` reads
`100.0`. A repair can't raise `t_stcs` here: with RF 1, `nodetool repair` answers "No repair is
needed". Every `CompactionExecutor` value is `0.0` on the idle node.

Re-recording changes the host id, schema id and tokens in `endpoints.json` and
`rangetoendpoint_reaper_test.json`; the tests derive their expectations from the files.

To re-record: `./record.sh` (needs docker and curl; `PORT=` overrides the host port 8080).

## Java captures (not server recordings)

`put_repair_v2_{subrange_full,incremental,subrange_incremental,no_tables,token_overflow}.json`
are the request bodies Java's `HttpCassandraManagementProxy.triggerRepair` sends, captured by
`java/CaptureRepairRequests.java` (see `java/README.md`). They are what Go must send, not what a
server answers.

`metrics_java_parse_*.json` are Java's `HttpMetricsProxy.parsePrometheusMetrics` results for the
two metrics files, Java's `prom-metrics.txt` test sample and the hand-written
`metrics_edge_cases.txt`, captured by `java/CaptureMetricsParse.java`. `metrics_edge_cases.txt` is an
input written for these captures (label and value edge cases, CRLF, `\x0B`, U+0085), not a server
response.
