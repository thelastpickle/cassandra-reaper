#!/bin/bash
# Starts (or stops) the live capture setup used by the resource captures (cluster/, repair_run/,
# repair_schedule/): one Cassandra 4.1 node with the Management API (container rgo-cap-node) and
# Java Reaper, built from this repository (mvn -pl src/server package -DskipTests), in a second
# container sharing the node's network namespace (rgo-cap-reaper), so the node's own address is
# reachable. App port 18080, admin port 18081, the node's Management API on host port 18090.
# Config: live-reaper.yaml (memory storage persisted to SQLite, HTTP management, no auth).
#   live.sh start     # node + schema + Java Reaper
#   live.sh restart   # Java Reaper only (fresh storage)
#   live.sh stop
# Captures are `curl -si ... | grep -v '^Date:'`.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../../../.." && pwd)"
IMAGE="k8ssandra/cass-management-api:4.1.12@sha256:30d9e7a47526d8951b50747ea7ad04126bbd5f98852ed4c81d70a1812a95fabf"
JRE="eclipse-temurin:17-jre"
# The jar mvn built, whatever its version (override with JAR=...).
JAR="${JAR:-$(ls "$REPO"/src/server/target/cassandra-reaper-*.jar 2>/dev/null | grep -v -e -sources -e -javadoc | head -1)}"
[ -n "$JAR" ] && [ -f "$JAR" ] || { echo "live.sh: no jar in src/server/target; build it or set JAR" >&2; exit 1; }

start_reaper() {
  docker rm -f rgo-cap-reaper >/dev/null 2>&1 || true
  docker run -d --name rgo-cap-reaper --network container:rgo-cap-node \
    -v "$JAR:/reaper.jar:ro" -v "$HERE/live-reaper.yaml:/reaper.yaml:ro" "$JRE" \
    sh -c 'rm -rf /tmp/reaper-storage; exec java -jar /reaper.jar server /reaper.yaml' >/dev/null
  local deadline=$((SECONDS + 120))
  until [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18080/ping)" = 204 ]; do
    [ $SECONDS -ge $deadline ] && { docker logs --tail 40 rgo-cap-reaper >&2; exit 1; }
    sleep 2
  done
}

case "${1:-}" in
start)
  docker rm -f rgo-cap-reaper rgo-cap-node >/dev/null 2>&1 || true
  docker run -d --name rgo-cap-node -e USE_MGMT_API=true -e MAX_HEAP_SIZE=500M -e HEAP_NEWSIZE=100M \
    -p 18080:18080 -p 18081:18081 -p 18090:8080 "$IMAGE" >/dev/null
  deadline=$((SECONDS + 300))
  until [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18090/api/v0/probes/readiness)" = 200 ]; do
    [ $SECONDS -ge $deadline ] && { docker logs --tail 40 rgo-cap-node >&2; exit 1; }
    sleep 5
  done
  docker exec rgo-cap-node cqlsh -e "CREATE KEYSPACE IF NOT EXISTS reaper_test WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}; CREATE TABLE IF NOT EXISTS reaper_test.t_stcs (id int PRIMARY KEY, v text); CREATE TABLE IF NOT EXISTS reaper_test.t_twcs (id int PRIMARY KEY, v text) WITH compaction = {'class': 'TimeWindowCompactionStrategy'};"
  start_reaper ;;
restart) start_reaper ;;
stop) docker rm -f rgo-cap-reaper rgo-cap-node >/dev/null 2>&1 || true ;;
*) echo "usage: $0 start|restart|stop" >&2; exit 2 ;;
esac
