# Recorded Management API payloads

`proxy_test.go` serves these files from an `httptest.Server` and reads them through the generated
client (`internal/management/mgmtapi`), so they also check that the client decodes what a real
server sends.

| | |
|---|---|
| Recorded on | 2026-12-14 (re-recorded the same day when `delete_repairs_v2.http` was added) |
| Image | `k8ssandra/cass-management-api:4.1.12` |
| Digest | `sha256:30d9e7a47526d8951b50747ea7ad04126bbd5f98852ed4c81d70a1812a95fabf` |
| Cassandra | 4.1.12 (`release_version.txt`) |
| Management API server | 0.1.131 (`/opt/management-api/datastax-mgmtapi-server-0.1.131.jar` in the image) |
| Management API client spec | 0.1.104 (`mgmtapi/SOURCE.md`, the version Java's client uses) |

The server is newer than the client spec. Every recorded file still decodes through the
generated client without an override.

## Setup

One node, started by `record.sh`:

```
docker run -d -e USE_MGMT_API=true -e MAX_HEAP_SIZE=500M -e HEAP_NEWSIZE=100M -p 8080:8080 <image@digest>
```

The script waits for `GET /api/v0/probes/readiness` to return 200, then creates the schema with
`cqlsh` inside the container:

```
CREATE KEYSPACE reaper_test WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
CREATE TABLE reaper_test.t_stcs (id int PRIMARY KEY, v text);
CREATE TABLE reaper_test.t_twcs (id int PRIMARY KEY, v text) WITH compaction = {'class': 'TimeWindowCompactionStrategy'};
```

and removes the container on exit, success or failure.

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

Each other file is the response body byte for byte (`curl -s`). `DELETE /api/v2/repairs`
answers 202 with an empty body, which the generated client decodes to a nil
`RepairRequestResponse`. `compactions.json` is `[]`: the idle node had no compaction running.
Non-empty compactions, several nodes, Stargate entries and removed nodes come from the Java
tests' inline payloads, ported as Go literals.

To re-record: `./record.sh` (needs docker and curl; `PORT=` overrides the host port 8080).
