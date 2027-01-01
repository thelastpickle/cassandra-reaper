#!/usr/bin/env bash
# upgrade.sh: the Java → Go → Java image swap on one PVC (local storage) or one keyspace (Cassandra
# storage, where the old Reaper is stopped first and leaves a run half done to the new one), changing only
# spec.reaper.containerImage. On Java it creates a schedule and completes a run on the keyspace
# dropin_upgrade, saves the clusters, schedules and runs, swaps to Go and checks that every saved
# cluster, schedule (id, keyspace, state) and run (id; state too when it had ended) is still
# there, then swaps back to Java and checks the same against what Go served. Prints PASS/FAIL;
# exits 1 on any FAIL. Leaves the Java image running.
source "$(dirname "$0")/lib.sh"

KS=dropin_upgrade
T0=$SECONDS

# snapshot <label>: the state as JSON in $WORK/snap-<label>.json.
snapshot() {
  local cluster=$1 label=$2
  jq -n --argjson clusters "$(api GET /cluster)" \
    --argjson schedules "$(api GET /repair_schedule)" \
    --argjson runs "$(api GET /repair_run --get --data-urlencode "cluster_name=$cluster")" \
    '{clusters: ($clusters | sort),
      schedules: ($schedules | map({id, cluster_name, keyspace_name, state, owner, incremental_repair}) | sort_by(.id)),
      runs: ($runs | map({id, cluster_name, keyspace_name, state, total_segments}) | sort_by(.id))}' \
    >"$WORK/snap-$label.json"
  log "snapshot $label: $(jq -c '{clusters, schedules: (.schedules | length), runs: (.runs | length), done: ([.runs[] | select(.state == "DONE")] | length)}' "$WORK/snap-$label.json")"
}

# compare <saved> <now>: prints what is missing or changed; empty means preserved.
compare() {
  jq -n --slurpfile a "$WORK/snap-$1.json" --slurpfile b "$WORK/snap-$2.json" -r '
    $a[0] as $a | $b[0] as $b |
    ($a.clusters - $b.clusters | map("cluster \(.) missing")[]),
    ($a.schedules[] | . as $s | ($b.schedules | map(select(.id == $s.id))[0]) as $t |
      if $t == null then "schedule \($s.id) (\($s.keyspace_name)) missing"
      elif [$t.keyspace_name, $t.state, $t.cluster_name] != [$s.keyspace_name, $s.state, $s.cluster_name]
      then "schedule \($s.id) changed: \($s | tojson) -> \($t | tojson)" else empty end),
    ($a.runs[] | . as $r | ($b.runs | map(select(.id == $r.id))[0]) as $t |
      if $t == null then "run \($r.id) (\($r.keyspace_name) \($r.state)) missing"
      elif ($r.state | IN("DONE", "ERROR", "ABORTED")) and $t.state != $r.state
      then "run \($r.id) changed: \($r.state) -> \($t.state)" else empty end)'
}

connect() {
  pf_start
  login || die "POST /login failed"
  registered() { [[ -n "$(cluster_name)" ]]; }
  wait_until 300 "cluster registered" registered || die "no cluster registered"
  CLUSTER=$(cluster_name)
}

# half_done: on Cassandra storage, leaves a run on $KS with some of its segments repaired → $HALF.
HALF=""
segments_repaired() { api GET "/repair_run/$1" | jq -r .segments_repaired; }
one_repaired() { (( $(segments_repaired "$HALF") >= 1 )); }
half_done() {
  [[ "$STORAGE" == cassandra ]] || return 0
  HALF=$(start_repair "$CLUSTER" "$KS") || die "no run started"
  wait_until 300 "a segment of run $HALF repaired" one_repaired || die "run $HALF repairs nothing"
  log "run $HALF left $(run_state "$HALF") with $(segments_repaired "$HALF") segments repaired"
}

# finish_half java|go: the image now running finishes the run that the other left.
finish_half() {
  [[ -n "$HALF" ]] || return 0
  if wait_repair "$HALF"; then
    pass "$1 finished run $HALF, left half done: $(api GET "/repair_run/$HALF" | jq -r '"\(.segments_repaired)/\(.total_segments) segments"')"
  else
    fail "$1 did not finish run $HALF: $(api GET "/repair_run/$HALF" | jq -c '{state, segments_repaired, total_segments, last_event}')"
  fi
}

# swap <from-label> <to-image> <to-label>: the snapshot <from-label> must survive the swap.
swap() {
  local from=$1 to=$2 label=$3
  pf_stop
  local start=$SECONDS
  set_image "$to"
  log "swap to $to took $((SECONDS - start))s"
  connect
  snapshot "$CLUSTER" "$label"
  local diff
  diff=$(compare "$from" "$label")
  if [[ -z "$diff" ]]; then
    pass "$from → $label keeps the cluster, $(jq '.schedules | length' "$WORK/snap-$from.json") schedules and $(jq '.runs | length' "$WORK/snap-$from.json") runs (ids and states)"
  else
    fail "$from → $label lost or changed data:"
    echo "$diff"
  fi
}

log "== upgrade.sh ($STORAGE storage)"
set_image java
connect
make_keyspace "$KS" >/dev/null
if ! api GET "/repair_schedule/cluster/$CLUSTER" | jq -e --arg ks "$KS" 'any(.[]; .keyspace_name == $ks)' >/dev/null; then
  tomorrow=$(date -u -v+1d +%Y-%m-%dT%H:%M:%S 2>/dev/null || date -u -d tomorrow +%Y-%m-%dT%H:%M:%S)
  api POST /repair_schedule --get --data-urlencode "clusterName=$CLUSTER" --data-urlencode "keyspace=$KS" \
    --data-urlencode "owner=dropin" --data-urlencode "scheduleDaysBetween=7" \
    --data-urlencode "scheduleTriggerTime=$tomorrow" --data-urlencode "repairParallelism=PARALLEL" \
    --data-urlencode "segmentCountPerNode=2" --data-urlencode "intensity=1.0" >/dev/null
fi
if api GET "/repair_schedule/cluster/$CLUSTER" | jq -e --arg ks "$KS" 'any(.[]; .keyspace_name == $ks and .owner == "dropin")' >/dev/null; then
  pass "Java: schedule on $KS created"
else
  fail "Java: no schedule on $KS"
fi
if id=$(repair "$CLUSTER" "$KS"); then pass "Java: repair run $id on $KS DONE"; else fail "Java: repair run ${id:-?} on $KS did not reach DONE"; fi
half_done
snapshot "$CLUSTER" java

swap java go go
finish_half go
half_done
snapshot "$CLUSTER" go
swap go java java-rollback
finish_half java

log "== upgrade.sh: $FAILS failure(s) in $((SECONDS - T0))s; snapshots in $WORK"
(( FAILS == 0 ))
