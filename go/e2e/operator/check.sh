#!/usr/bin/env bash
# check.sh java|go: switches the Reaper image (only spec.reaper.containerImage) if needed, then
# checks the drop-in on the running cluster, printing PASS/FAIL per check; exits 1 on any FAIL.
#   - the Reaper pod runs the image and is Ready (probes GET /healthcheck on 8081), no restarts
#   - the Reaper resource is Ready and the operator registered the cluster (GET /cluster)
#   - auto-scheduling created a schedule for dropin_auto_<image>, a keyspace made before the
#     image switch (it skips system* keyspaces; after a fresh start the first poll that sees the
#     registered cluster can be one period, 10 minutes, away)
#   - a repair run created through the REST API reaches DONE
#   - UI login with the operator's credentials: POST /login, /webui with and without the cookie,
#     then, for the Go image only, the browser check go/e2e/webui/check.spec.js (Playwright in
#     Docker; it knows only the Go UI's markup)
#   - on Cassandra storage: the run is in the keyspace reaper_db, which has 3 replicas, and no
#     REAPER_CASS_* variable is ignored
#   - management-API TLS when the config enables it (it does not here: reported as SKIP)
#   - the Reaper logs hold no error and no refused variable
# Environment: STORAGE=local|cassandra as for up.sh; SKIP_BROWSER=1 skips the Playwright check.
source "$(dirname "$0")/lib.sh"

MODE=${1:?usage: check.sh java|go}
WANT=$(image_ref "$MODE")
KS="dropin_check_${MODE}"
T0=$SECONDS
SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)

log "== check.sh $MODE ($STORAGE storage)"
KS_AUTO="dropin_auto_${MODE}"
make_keyspace "$KS_AUTO" >/dev/null
set_image "$MODE"

# --- pod and probes
if reaper_pod_is "$WANT"; then pass "Reaper pod runs $WANT and is Ready"; else fail "Reaper pod image $(reaper_image), Ready=$(reaper_ready && echo yes || echo no)"; fi
probes=$(k get pod "$(reaper_pod)" -o json | jq -r '.spec.containers[0] | [.readinessProbe.httpGet.path, .readinessProbe.httpGet.port, .livenessProbe.httpGet.path, .livenessProbe.httpGet.port] | map(tostring) | join(" ")')
if [[ "$probes" == "/healthcheck 8081 /healthcheck 8081" ]]; then pass "readiness and liveness probes GET /healthcheck on 8081 pass"; else fail "probes: $probes"; fi
init=$(k get pod "$(reaper_pod)" -o json | jq -r '.status.initContainerStatuses[]? | "\(.name) \(.state.terminated.reason // "running") \(.state.terminated.exitCode // "")"')
if [[ "$init" == "reaper-schema-init Completed 0" ]]; then pass "init container reaper-schema-init (args schema-migration) completed"; else fail "init container: $init"; fi
restarts=$(k get pod "$(reaper_pod)" -o jsonpath='{.status.containerStatuses[0].restartCount}')
if [[ "$restarts" == 0 ]]; then pass "Reaper container never restarted"; else fail "Reaper container restarted $restarts times"; fi

# --- operator side
if wait_until 300 "Reaper resource Ready" reaper_cr_ready; then
  pass "Reaper resource $REAPER status Ready ($(k get reaper "$REAPER" -o jsonpath='{.status.progress}'))"
else
  fail "Reaper resource conditions: $(k get reaper "$REAPER" -o jsonpath='{.status.conditions}')"
fi

pf_start
if login; then pass "POST /login with the operator's UI credentials (secret $UI_SECRET) returns a token"; else fail "POST /login with the operator's UI credentials"; fi

registered() { [[ -n "$(cluster_name)" ]]; }
if wait_until 300 "cluster registered" registered; then
  CLUSTER=$(cluster_name)
  pass "the operator registered the cluster: GET /cluster = $(api GET /cluster | jq -c .)"
  api GET "/cluster/$CLUSTER" | jq -c '{name, seed_hosts, nodes: [.nodes_status.endpointStates[]?.endpoints[]?[]?[]? | "\(.endpoint) \(.status)"]}' >"$WORK/cluster-$MODE.json" || true
  log "cluster: $(cat "$WORK/cluster-$MODE.json")"
else
  fail "no cluster registered (GET /cluster empty)"
  CLUSTER=""
fi

auto_schedules() { api GET "/repair_schedule/cluster/$CLUSTER" | jq -e --arg ks "$KS_AUTO" 'any(.[]; .owner == "auto-scheduling" and .keyspace_name == $ks)'; }
if [[ -n "$CLUSTER" ]] && wait_until 660 "auto-scheduling schedule on $KS_AUTO" auto_schedules; then
  pass "auto-scheduling created schedules: $(api GET "/repair_schedule/cluster/$CLUSTER" | jq -c '[.[] | select(.owner == "auto-scheduling") | "\(.keyspace_name) \(.state) incremental=\(.incremental_repair)"]')"
else
  fail "auto-scheduling created no schedule on $KS_AUTO"
fi

# --- a repair through the REST API, and a schedule on the same keyspace for the UI lists
if [[ -n "$CLUSTER" ]]; then
  make_keyspace "$KS" >/dev/null
  tomorrow=$(date -u -v+1d +%Y-%m-%dT%H:%M:%S 2>/dev/null || date -u -d tomorrow +%Y-%m-%dT%H:%M:%S)
  api POST /repair_schedule --get --data-urlencode "clusterName=$CLUSTER" --data-urlencode "keyspace=$KS" \
    --data-urlencode "owner=dropin" --data-urlencode "scheduleDaysBetween=7" \
    --data-urlencode "scheduleTriggerTime=$tomorrow" --data-urlencode "repairParallelism=PARALLEL" \
    --data-urlencode "segmentCountPerNode=2" --data-urlencode "intensity=1.0" >/dev/null ||
    log "schedule on $KS not created (it may exist from an earlier run)"
  start=$SECONDS
  if id=$(repair "$CLUSTER" "$KS"); then
    pass "repair run $id on $KS ($(api GET "/repair_run/$id" | jq -r .total_segments) segments) reached DONE in $((SECONDS - start))s"
  else
    fail "repair run ${id:-?} on $KS: $(api GET "/repair_run/${id:-none}" | jq -c '{state, segments_repaired, total_segments, last_event}' 2>/dev/null)"
  fi
fi

# --- storage
if [[ "$STORAGE" == cassandra ]]; then
  rf=$(cql "SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = 'reaper_db'")
  if grep -q "'$DC': '3'" <<<"$rf"; then pass "keyspace reaper_db has 3 replicas in $DC"; else fail "replication of reaper_db: $rf"; fi
  row=""
  [[ -z "${id:-}" ]] || row=$(cql "SELECT DISTINCT id, state FROM reaper_db.repair_run WHERE id = $id")
  if grep -q DONE <<<"$row"; then pass "run ${id:-?} is DONE in reaper_db.repair_run"; else fail "run ${id:-?} in reaper_db.repair_run: $row"; fi
fi

# --- UI
login >/dev/null || true
ui=$(curl -s -o /dev/null -w '%{http_code}' --cookie "jwtToken=$TOKEN" "$BASE/webui/index.html")
if [[ "$ui" == 200 ]]; then pass "GET /webui/index.html with the jwtToken cookie: 200"; else fail "GET /webui/index.html with the cookie: $ui"; fi
noauth=$(curl -s -o /dev/null -w '%{http_code} %{redirect_url}' "$BASE/webui/index.html")
if [[ "$noauth" == 302\ */webui/login.html ]]; then pass "GET /webui/index.html without the cookie: $noauth"; else fail "GET /webui/index.html without the cookie: $noauth"; fi

if [[ "${SKIP_BROWSER:-0}" == 1 ]]; then
  echo "SKIP browser check (SKIP_BROWSER=1)"
elif [[ "$MODE" != go ]]; then
  echo "SKIP browser check (check.spec.js knows only the Go UI; Java bundles the old UI)"
else
  # Same image and npm cache as go/e2e/webui_test.go. The port-forward listens
  # on the host's loopback, which Docker Desktop reaches as host.docker.internal.
  pw=mcr.microsoft.com/playwright:v1.49.1-noble@sha256:70e367e0cbf60340a5b5fd562f6247a34eb3196efab9f88a3dd56482d9fe09d2
  docker run --rm -v reaper-e2e-playwright:/work -w /work "$pw" \
    sh -c "test -d node_modules/playwright || (npm init -y >/dev/null && npm i playwright@1.49.1)" >/dev/null
  ui_user=$(secret_field "$UI_SECRET" username)
  ui_pass=$(secret_field "$UI_SECRET" password)
  mkdir -p "$WORK/shots"
  if USERNAME="$ui_user" PASSWORD="$ui_pass" docker run --rm \
    -v reaper-e2e-playwright:/work -v "$HERE/../webui:/check:ro" -v "$WORK/shots:/shots" \
    -e NODE_PATH=/work/node_modules -e BASE_URL="http://host.docker.internal:$PORT" \
    -e USERNAME -e PASSWORD -e CLUSTER="$CLUSTER" -e LIST_TEXT="$KS" -e SHOTS=/shots \
    "$pw" node /check/check.spec.js >"$WORK/browser-$MODE.log" 2>&1; then
    pass "browser check go/e2e/webui/check.spec.js: $(grep -c '^PASS' "$WORK/browser-$MODE.log") checks"
  else
    fail "browser check: $(grep -E '^FAIL|Error' "$WORK/browser-$MODE.log" | head -5 | tr '\n' ';')"
  fi
  unset ui_user ui_pass
fi

# --- management-API TLS
env_json=$(k get "$WORKLOAD" "$REAPER" -o json | jq '.spec.template.spec.containers[0].env')
if jq -e 'any(.[]; .name == "REAPER_HTTP_MANAGEMENT_KEYSTORE_PATH")' <<<"$env_json" >/dev/null; then
  fail "management-API TLS is enabled but this script does not check it"
else
  echo "SKIP management-API TLS: not enabled by this config (no httpManagement.keystores), not exercised"
fi

# --- logs
k logs "$(reaper_pod)" -c reaper >"$WORK/reaper-$MODE.log"
k logs "$(reaper_pod)" -c reaper-schema-init >"$WORK/reaper-schema-init-$MODE.log"
if [[ "$MODE" == go ]]; then
  errors=$(grep -hE '^(time=[^ ]+ )?level=ERROR |^ERROR +\[|^panic: |^fatal error: |^reaper: ' "$WORK/reaper-$MODE.log" "$WORK/reaper-schema-init-$MODE.log" || true)
  warns=$(grep -h 'is set but ignored by Go Reaper' "$WORK/reaper-$MODE.log" | sed -nE 's/.*var=([A-Z_]+).*/\1/p' | sort -u | tr '\n' ' ' || true)
  log "ignored-variable warnings (accepted, by design): ${warns:-none}"
  if [[ "$STORAGE" == cassandra ]]; then
    if grep -qE 'REAPER_CASS_|REAPER_SKIP_SCHEMA' <<<"$warns"; then fail "Cassandra storage, but ignored: $warns"; else pass "no REAPER_CASS_* variable ignored"; fi
  fi
else
  errors=$(grep -hE '^ERROR ' "$WORK/reaper-$MODE.log" "$WORK/reaper-schema-init-$MODE.log" || true)
  # Java 5.1.0 logs this when a run ends: its RepairRunner's Management API call is interrupted
  # (InterruptedIOException, "no host could be reached through HTTP"); the run is DONE.
  known=$(grep -c 'RepairRunner - RepairRun FAILURE, scheduling retry' <<<"$errors" || true)
  errors=$(grep -v 'RepairRunner - RepairRun FAILURE, scheduling retry' <<<"$errors" || true)
  (( known == 0 )) || log "Java: $known known 'RepairRun FAILURE, scheduling retry' line(s) at the end of DONE runs, not counted"
fi
if [[ -z "$errors" ]]; then pass "no error in the Reaper and init container logs"; else fail "errors in the logs:"; echo "$errors" | head -20; fi
refused=$(grep -hE 'is not supported|refus' "$WORK/reaper-$MODE.log" "$WORK/reaper-schema-init-$MODE.log" |
  grep -v -e 'is set but ignored' -e "Customization of cassandra's retry policy is not supported" || true) # the latter: Java, always
if [[ -z "$refused" ]]; then pass "no refused variable"; else fail "refused: $refused"; fi

jq '.' <<<"$env_json" >"$WORK/env-$MODE.json"
log "== check.sh $MODE: $FAILS failure(s) in $((SECONDS - T0))s (since $SINCE); logs in $WORK"
(( FAILS == 0 ))
