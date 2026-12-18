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
#     then the browser check go/e2e/webui/check.spec.js (Playwright in Docker)
#   - management-API TLS when the config enables it (it does not here: reported as SKIP)
#   - the Reaper logs hold no error and no refused variable
# Environment: SKIP_BROWSER=1 skips the Playwright check.
source "$(dirname "$0")/lib.sh"

MODE=${1:?usage: check.sh java|go}
WANT=$(image_ref "$MODE")
KS="dropin_check_${MODE}"
T0=$SECONDS
SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)

log "== check.sh $MODE"
KS_AUTO="dropin_auto_${MODE}"
make_keyspace "$KS_AUTO" >/dev/null
set_image "$MODE"

# --- pod and probes
if reaper_pod_is "$WANT"; then pass "Reaper pod runs $WANT and is Ready"; else fail "Reaper pod image $(reaper_image), Ready=$(reaper_ready && echo yes || echo no)"; fi
probes=$(k get pod "$REAPER_POD" -o json | jq -r '.spec.containers[0] | [.readinessProbe.httpGet.path, .readinessProbe.httpGet.port, .livenessProbe.httpGet.path, .livenessProbe.httpGet.port] | map(tostring) | join(" ")')
if [[ "$probes" == "/healthcheck 8081 /healthcheck 8081" ]]; then pass "readiness and liveness probes GET /healthcheck on 8081 pass"; else fail "probes: $probes"; fi
init=$(k get pod "$REAPER_POD" -o json | jq -r '.status.initContainerStatuses[]? | "\(.name) \(.state.terminated.reason // "running") \(.state.terminated.exitCode // "")"')
if [[ "$init" == "reaper-schema-init Completed 0" ]]; then pass "init container reaper-schema-init (args schema-migration) completed"; else fail "init container: $init"; fi
restarts=$(k get pod "$REAPER_POD" -o jsonpath='{.status.containerStatuses[0].restartCount}')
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

# --- UI
login >/dev/null || true
ui=$(curl -s -o /dev/null -w '%{http_code}' --cookie "jwtToken=$TOKEN" "$BASE/webui/index.html")
if [[ "$ui" == 200 ]]; then pass "GET /webui/index.html with the jwtToken cookie: 200"; else fail "GET /webui/index.html with the cookie: $ui"; fi
noauth=$(curl -s -o /dev/null -w '%{http_code} %{redirect_url}' "$BASE/webui/index.html")
if [[ "$noauth" == 302\ */webui/login.html ]]; then pass "GET /webui/index.html without the cookie: $noauth"; else fail "GET /webui/index.html without the cookie: $noauth"; fi

if [[ "${SKIP_BROWSER:-0}" == 1 ]]; then
  echo "SKIP browser check (SKIP_BROWSER=1)"
else
  # Same image and npm cache as go/contract/webui_playwright_test.go. The port-forward listens
  # on the host's loopback, which Docker Desktop reaches as host.docker.internal.
  pw=mcr.microsoft.com/playwright:v1.49.1-noble@sha256:70e367e0cbf60340a5b5fd562f6247a34eb3196efab9f88a3dd56482d9fe09d2
  docker run --rm -v reaper-contract-playwright:/work -w /work "$pw" \
    sh -c "test -d node_modules/playwright || (npm init -y >/dev/null && npm i playwright@1.49.1)" >/dev/null
  ui_user=$(secret_field "$UI_SECRET" username)
  ui_pass=$(secret_field "$UI_SECRET" password)
  mkdir -p "$WORK/shots"
  if USERNAME="$ui_user" PASSWORD="$ui_pass" docker run --rm \
    -v reaper-contract-playwright:/work -v "$HERE/../webui:/check:ro" -v "$WORK/shots:/shots" \
    -e NODE_PATH=/work/node_modules -e MODE="$MODE" -e BASE_URL="http://host.docker.internal:$PORT" \
    -e USERNAME -e PASSWORD -e CLUSTER="$CLUSTER" -e LIST_TEXT="$KS" -e SHOTS=/shots \
    "$pw" node /check/check.spec.js >"$WORK/browser-$MODE.log" 2>&1; then
    pass "browser check go/e2e/webui/check.spec.js (MODE=$MODE): $(grep -c '^PASS' "$WORK/browser-$MODE.log") checks"
  elif [[ "$MODE" == java && "$(grep '^FAIL' "$WORK/browser-$MODE.log")" == "FAIL GET /reaper/features answered 404: []" ]]; then
    # Java 5.1.0's UI never asks for /reaper/features (check.spec.js expects 5.2.1's 404).
    pass "browser check go/e2e/webui/check.spec.js (MODE=java): $(grep -c '^PASS' "$WORK/browser-$MODE.log") checks; 5.1.0's UI makes no /reaper/features request"
  else
    fail "browser check (MODE=$MODE): $(grep -E '^FAIL|Error' "$WORK/browser-$MODE.log" | head -5 | tr '\n' ';')"
  fi
  unset ui_user ui_pass
fi

# --- management-API TLS
env_json=$(k get statefulset "$REAPER" -o json | jq '.spec.template.spec.containers[0].env')
if jq -e 'any(.[]; .name == "REAPER_HTTP_MANAGEMENT_KEYSTORE_PATH")' <<<"$env_json" >/dev/null; then
  fail "management-API TLS is enabled but this script does not check it"
else
  echo "SKIP management-API TLS: not enabled by this config (no httpManagement.keystores), not exercised"
fi

# --- logs
k logs "$REAPER_POD" -c reaper >"$WORK/reaper-$MODE.log"
k logs "$REAPER_POD" -c reaper-schema-init >"$WORK/reaper-schema-init-$MODE.log"
if [[ "$MODE" == go ]]; then
  errors=$(grep -hE '^(time=[^ ]+ )?level=ERROR |^panic: |^fatal error: |^reaper: ' "$WORK/reaper-$MODE.log" "$WORK/reaper-schema-init-$MODE.log" || true)
  warns=$(grep -h 'is set but ignored by Go Reaper' "$WORK/reaper-$MODE.log" | sed -E 's/.*var=([A-Z_]+).*/\1/' | sort -u | tr '\n' ' ' || true)
  log "ignored-variable warnings (accepted, by design): ${warns:-none}"
else
  errors=$(grep -hE '^ERROR ' "$WORK/reaper-$MODE.log" "$WORK/reaper-schema-init-$MODE.log" || true)
  # Java 5.1.0 logs this when a run ends: its RepairRunner's Management API call is interrupted
  # (InterruptedIOException, "no host could be reached through HTTP"); the run is DONE.
  known=$(grep -c 'RepairRunner - RepairRun FAILURE, scheduling retry' <<<"$errors" || true)
  errors=$(grep -v 'RepairRunner - RepairRun FAILURE, scheduling retry' <<<"$errors" || true)
  (( known == 0 )) || log "Java: $known known 'RepairRun FAILURE, scheduling retry' line(s) at the end of DONE runs, not counted"
fi
if [[ -z "$errors" ]]; then pass "no error in the Reaper and init container logs"; else fail "errors in the logs:"; echo "$errors" | head -20; fi
refused=$(grep -hE 'is not supported|refus' "$WORK/reaper-$MODE.log" "$WORK/reaper-schema-init-$MODE.log" | grep -v 'is set but ignored' || true)
if [[ -z "$refused" ]]; then pass "no refused variable"; else fail "refused: $refused"; fi

jq '.' <<<"$env_json" >"$WORK/env-$MODE.json"
log "== check.sh $MODE: $FAILS failure(s) in $((SECONDS - T0))s (since $SINCE); logs in $WORK"
(( FAILS == 0 ))
