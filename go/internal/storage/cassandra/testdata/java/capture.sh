#!/usr/bin/env bash
# Writes the *.jsonl files next to this script. Needs Java 17, docker, and a Cassandra node (make cassandra-up).
# Usage: capture.sh <reaper jar> <node container> <CQL port>
set -euo pipefail
jar=$1 node=$2 port=$3
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
keyspace=reaper_java_$$
reaper=
cleanup() {
  [ -z "$reaper" ] || kill "$reaper" 2>/dev/null || true
  docker exec "$node" cqlsh --request-timeout=60 -e "DROP KEYSPACE IF EXISTS $keyspace"
  rm -rf "$work"
}
trap cleanup EXIT

cp "$here/Fixture.java.txt" "$work/Fixture.java"
"${JAVA_HOME:+$JAVA_HOME/bin/}javac" -nowarn -cp "$jar" -d "$work" "$work/Fixture.java"
docker exec "$node" cqlsh -e "CREATE KEYSPACE $keyspace WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"
sed -e "s/@KEYSPACE@/$keyspace/" -e "s/@CQL_PORT@/$port/" -e "s/@PORT@/18080/" -e "s/@ADMIN_PORT@/18081/" "$here/reaper.yaml" > "$work/reaper.yaml"

# Reaper starts on the empty keyspace and looks for schedules once: it does not touch what comes later.
"${JAVA_HOME:+$JAVA_HOME/bin/}java" -Duser.timezone=UTC -Dio.cassandrareaper.service.SchedulingManager.period_seconds=86400 \
  -jar "$jar" server "$work/reaper.yaml" > "$work/reaper.log" 2>&1 &
reaper=$!
for _ in $(seq 120); do
  grep -q 'Reaper is ready to get things done' "$work/reaper.log" && break
  kill -0 "$reaper" || { cat "$work/reaper.log"; exit 1; }
  sleep 1
done
sleep 3
"${JAVA_HOME:+$JAVA_HOME/bin/}java" -Duser.timezone=UTC -cp "$work:$jar" Fixture "$port" "$keyspace" http://127.0.0.1:18080 "$here"
