#!/usr/bin/env bash
# fresh.sh (Cassandra storage only): a K8ssandraCluster whose first Reaper is Go. Stops Reaper, makes
# the keyspace reaper_db empty, as the operator creates it, and starts the Go image: its init
# container must create the tables, the operator must register the cluster, and a repair must end.
# Deletes everything Reaper stored. Prints PASS/FAIL; exits 1 on any FAIL. Leaves the Go image running.
source "$(dirname "$0")/lib.sh"

[[ "$STORAGE" == cassandra ]] || die "fresh.sh needs STORAGE=cassandra"
KS=dropin_fresh
T0=$SECONDS

log "== fresh.sh"
set_image go
cql "DROP KEYSPACE IF EXISTS $KS" >/dev/null
k scale deployment "$REAPER" --replicas=0 >/dev/null
wait_until 300 "no Reaper pod" no_reaper_pod
cql "DROP KEYSPACE reaper_db" >/dev/null
# The operator may be faster: it ensures the keyspace whenever it reconciles.
cql "CREATE KEYSPACE IF NOT EXISTS reaper_db WITH replication = {'class': 'NetworkTopologyStrategy', '$DC': 3}" >/dev/null
tables() { cql "SELECT JSON table_name FROM system_schema.tables WHERE keyspace_name = 'reaper_db'" | grep -c '"table_name"' || true; }
[[ "$(tables)" == 0 ]] || die "reaper_db is not empty"
k scale deployment "$REAPER" --replicas=1 >/dev/null
if wait_until 600 "Go Reaper Ready" reaper_pod_is "$(image_ref go)"; then pass "Go starts on an empty keyspace"; else fail "Go is not Ready on an empty keyspace"; fi
version=$(cql "SELECT max(version) AS v FROM reaper_db.schema_migration")
if grep -qw 34 <<<"$version"; then pass "its init container created the tables, schema version 34"; else fail "schema version: $version"; fi

pf_start
login || die "POST /login failed"
registered() { [[ -n "$(cluster_name)" ]]; }
if wait_until 300 "cluster registered" registered; then
  pass "the operator registered the cluster again"
  # A keyspace that auto-scheduling finds gets an incremental schedule, and Reaper then refuses a full
  # repair of it: create the keyspace after the first poll (the next one is 10 minutes later).
  auto_scheduled() { api GET /repair_schedule | jq -e 'any(.[]; .owner == "auto-scheduling" and .keyspace_name == "reaper_db")'; }
  if wait_until 120 "first auto-scheduling poll" auto_scheduled; then pass "auto-scheduling created schedules"; else fail "auto-scheduling created no schedule"; fi
  sleep 5
  make_keyspace "$KS" >/dev/null
  if id=$(repair "$(cluster_name)" "$KS"); then pass "repair run $id on $KS DONE"; else fail "repair run ${id:-?} on $KS did not reach DONE"; fi
else
  fail "no cluster registered"
fi
k logs "$(reaper_pod)" -c reaper >"$WORK/reaper-fresh.log"
k logs "$(reaper_pod)" -c reaper-schema-init >"$WORK/reaper-schema-init-fresh.log"
errors=$(grep -hE '^ERROR +\[|^panic: |^fatal error: |^reaper: ' "$WORK/reaper-fresh.log" "$WORK/reaper-schema-init-fresh.log" || true)
if [[ -z "$errors" ]]; then pass "no error in the logs"; else fail "errors in the logs:"; echo "$errors" | head -20; fi

log "== fresh.sh: $FAILS failure(s) in $((SECONDS - T0))s; logs in $WORK"
(( FAILS == 0 ))
