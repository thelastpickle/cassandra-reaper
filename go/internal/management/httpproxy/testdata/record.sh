#!/usr/bin/env bash
# Records the Management API payloads used by proxy_test.go from one real node.
# See RECORDING.md. Needs docker and curl. Run from anywhere; writes next to this script.
set -euo pipefail

IMAGE="k8ssandra/cass-management-api:4.1.12@sha256:30d9e7a47526d8951b50747ea7ad04126bbd5f98852ed4c81d70a1812a95fabf"
NAME="reaper-rgo15-record"
PORT="${PORT:-8080}"
BASE="http://127.0.0.1:${PORT}"
OUT="$(cd "$(dirname "$0")" && pwd)"

cleanup() { docker rm -f "$NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup

docker run -d --name "$NAME" -e USE_MGMT_API=true -e MAX_HEAP_SIZE=500M -e HEAP_NEWSIZE=100M \
  -p "${PORT}:8080" "$IMAGE" >/dev/null

# The Management API starts Cassandra itself; wait up to 5 minutes for readiness.
deadline=$((SECONDS + 300))
until [ "$(curl -s -o /dev/null -w '%{http_code}' "$BASE/api/v0/probes/readiness" || true)" = "200" ]; do
  if [ $SECONDS -ge $deadline ]; then
    echo "node not ready after 5 minutes" >&2
    docker logs --tail 50 "$NAME" >&2 || true
    exit 1
  fi
  sleep 5
done

# Schema: keyspace reaper_test (SimpleStrategy, RF 1), tables t_stcs (default STCS) and t_twcs.
cqlsh_exec() {
  docker exec "$NAME" cqlsh -e "$1"
}
deadline=$((SECONDS + 120))
until cqlsh_exec "SELECT release_version FROM system.local" >/dev/null 2>&1; do
  if [ $SECONDS -ge $deadline ]; then echo "cqlsh not reachable" >&2; exit 1; fi
  sleep 5
done
cqlsh_exec "CREATE KEYSPACE IF NOT EXISTS reaper_test WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};"
cqlsh_exec "CREATE TABLE IF NOT EXISTS reaper_test.t_stcs (id int PRIMARY KEY, v text);"
cqlsh_exec "CREATE TABLE IF NOT EXISTS reaper_test.t_twcs (id int PRIMARY KEY, v text) WITH compaction = {'class': 'TimeWindowCompactionStrategy'};"

record() { # file path [accept]
  local accept="${3:-application/json}"
  curl -sf -H "Accept: ${accept}" "$BASE$2" -o "$OUT/$1"
  echo "recorded $1 ($2)"
}

record endpoints.json "/api/v0/metadata/endpoints"
record rangetoendpoint_reaper_test.json "/api/v2/tokens/rangetoendpoint?keyspaceName=reaper_test"
record keyspaces.json "/api/v0/ops/keyspace"
record tables_v0_reaper_test.json "/api/v0/ops/tables?keyspaceName=reaper_test"
record tables_v1_reaper_test.json "/api/v1/ops/tables?keyspaceName=reaper_test"
record release_version.txt "/api/v0/metadata/versions/release" "text/plain"
record compactions.json "/api/v1/ops/tables/compactions"
# CancelAllRepairs: status line, headers and body of DELETE /api/v2/repairs with no repair running.
curl -si -X DELETE -H "Accept: application/json" "$BASE/api/v2/repairs" | tr -d '\r' > "$OUT/delete_repairs_v2.http"
echo "recorded delete_repairs_v2.http (DELETE /api/v2/repairs)"

# Repair: trigger one full repair of reaper_test.t_stcs, then poll its job until it is no longer
# RUNNING (at most 2 minutes).
curl -sf -X PUT -H "Content-Type: application/json" -H "Accept: application/json" \
  -d '{"keyspace":"reaper_test","tables":["t_stcs"],"full_repair":true,"repair_parallelism":"parallel","repair_thread_count":1,"associated_tokens":[]}' \
  "$BASE/api/v2/repairs" -o "$OUT/put_repair_v2_response.json"
echo "recorded put_repair_v2_response.json (PUT /api/v2/repairs)"
JOB_ID="$(sed -E 's/.*"repair_id" *: *"([^"]+)".*/\1/' "$OUT/put_repair_v2_response.json")"
deadline=$((SECONDS + 120))
while :; do
  curl -sf -H "Accept: application/json" "$BASE/api/v0/ops/executor/job?job_id=${JOB_ID}" -o "$OUT/job_status_repair.json"
  if ! grep -q '"status" *: *"RUNNING"' "$OUT/job_status_repair.json"; then break; fi
  if [ $SECONDS -ge $deadline ]; then echo "job ${JOB_ID} still RUNNING after 2 minutes" >&2; exit 1; fi
  sleep 2
done
echo "recorded job_status_repair.json (GET /api/v0/ops/executor/job?job_id=${JOB_ID})"

# The Management API server version the image ships, for RECORDING.md.
docker exec "$NAME" sh -c 'ls /opt/management-api/ 2>/dev/null; ls /opt/mgmtapi 2>/dev/null' || true
