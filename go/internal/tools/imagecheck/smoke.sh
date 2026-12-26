#!/usr/bin/env bash
# Copyright 2026 The Last Pickle Ltd
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Smoke test of the Go Reaper image (RGO-44), run by CI and by hand:
#   - it starts with HTTP management and auth set, and GET /ping answers 204;
#   - the real UI is embedded (GET /webui/js/app.js, a public asset, answers 200);
#   - GET /healthcheck on the admin port answers 200 (the operator's probe);
#   - the CA bundle is where RHEL's Go and OpenSSL look for it;
#   - the image's user is 1001:1001 (unless EXPECT_USER says otherwise);
#   - Docker-mode logging (CFG-15): Reaper's lines are in the image's pattern
#     (%-6level [%d] [%t] %logger{5} - %msg %n), and REAPER_LOGGING_LOGGERS raises one logger
#     to DEBUG and no other;
#   - JMX_ADDRESS_TRANSLATOR_TYPE set: the container starts and warns that it is ignored;
#   - a file mounted at /etc/cassandra-reaper/cassandra-reaper.yml is the template Docker mode
#     renders, as in Java's image (CFG-18): its own console logFormat shows in docker logs.
#
# Usage: smoke.sh <image> [extra docker run args...]
# Env:   APP_PORT, ADMIN_PORT  host ports (default 8080, 8081)
#        EXPECT_USER           image User to expect (default 1001:1001)
#        KEEP=1                leave the container running
set -euo pipefail

IMAGE="${1:?usage: smoke.sh <image> [docker run args...]}"
shift
APP_PORT="${APP_PORT:-8080}"
ADMIN_PORT="${ADMIN_PORT:-8081}"
EXPECT_USER="${EXPECT_USER:-1001:1001}"
NAME="reaper-smoke-$$"

fail() {
  echo "FAIL: $*" >&2
  echo "--- docker logs $NAME" >&2
  docker logs "$NAME" >&2 || true
  exit 1
}

cleanup() {
  if [ "${KEEP:-}" != 1 ]; then
    docker rm -f "$NAME" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

EXTRA_ARGS=("$@")
# start runs the image as $NAME with the smoke environment, args and the caller's extra args.
start() {
  docker run -d --name "$NAME" \
    -e REAPER_HTTP_MANAGEMENT_ENABLE=true \
    -e REAPER_AUTH_USER=admin \
    -e REAPER_AUTH_PASSWORD=admin \
    -e JWT_SECRET=smoke-test-secret-of-at-least-32-bytes-long \
    -p "$APP_PORT:8080" -p "$ADMIN_PORT:8081" \
    "$@" ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"} "$IMAGE" >/dev/null
}

code() { curl -s -o /dev/null -w '%{http_code}' "$1" || true; }

# wait_ping waits for GET /ping to answer 204, failing if the container exits first.
wait_ping() {
  local ping=""
  for _ in $(seq 1 60); do
    if [ "$(docker inspect -f '{{.State.Running}}' "$NAME" 2>/dev/null)" != true ]; then
      fail "container exited"
    fi
    ping="$(code "http://localhost:$APP_PORT/ping")"
    [ "$ping" = 204 ] && return 0
    sleep 1
  done
  fail "GET /ping answered $ping, want 204"
}

start
wait_ping
echo "ok: GET /ping 204"

ui="$(code "http://localhost:$APP_PORT/webui/js/app.js")"
[ "$ui" = 200 ] || fail "GET /webui/js/app.js answered $ui, want 200"
echo "ok: GET /webui/js/app.js 200"

health="$(code "http://localhost:$ADMIN_PORT/healthcheck")"
[ "$health" = 200 ] || fail "GET :8081/healthcheck answered $health, want 200"
echo "ok: GET :8081/healthcheck 200"

# ubi-micro has coreutils, so the check runs in the image itself.
docker exec "$NAME" test -s /etc/pki/tls/certs/ca-bundle.crt || fail "no CA bundle at /etc/pki/tls/certs/ca-bundle.crt"
echo "ok: CA bundle"

# Only Reaper's own directories belong to 1001; system directories stay root's.
listing="$(docker export "$NAME" | tar --numeric-owner -tvf - 2>/dev/null)"
# GNU tar prints "uid/gid" in one column, BSD tar prints them in columns 3 and 4.
owner() {
  awk -v p="$1" '$NF == p || $NF == p "/" { if ($2 ~ /\//) print $2; else print $3 "/" $4; exit }' <<<"$listing"
}
for d in etc var var/lib var/tmp usr/local/bin/reaper; do
  o="$(owner "$d")"
  [ "$o" = 0/0 ] || fail "/$d is owned by '$o', want root"
done
for d in var/lib/cassandra-reaper var/lib/cassandra-reaper/storage etc/cassandra-reaper/config \
         etc/cassandra-reaper/shiro var/tmp/cassandra-reaper; do
  o="$(owner "$d")"
  [ "$o" = 1001/1001 ] || fail "/$d is owned by '$o', want 1001/1001"
done
echo "ok: ownership (system dirs root, Reaper dirs 1001)"

user="$(docker image inspect -f '{{.Config.User}}' "$IMAGE")"
[ "$user" = "$EXPECT_USER" ] || fail "image User is '$user', want '$EXPECT_USER'"
echo "ok: image User $user"

# Docker-mode log format (CFG-15): %logger{5} abbreviates io.cassandrareaper to i.c.
logs="$(docker logs "$NAME" 2>&1)"
grep -Eq '^INFO   \[[0-9-]+ [0-9:,]+\] \[main\] i\.c\.ReaperApplication - Initialization complete! $' <<<"$logs" ||
  fail "no ReaperApplication line in the image's pattern"
echo "ok: log lines in the image's pattern"

# restart replaces $NAME with a container run with args, and waits for /ping.
restart() {
  docker rm -f "$NAME" >/dev/null
  start "$@"
  wait_ping
}

# REAPER_LOGGING_LOGGERS raises ReaperApplication to DEBUG (the console threshold let through):
# its auto-scheduling DEBUG line shows, and no other logger's DEBUG line.
restart -e REAPER_LOGGING_LOGGERS='{io.cassandrareaper.ReaperApplication: DEBUG}' \
  -e REAPER_LOGGING_APPENDERS_CONSOLE_THRESHOLD=DEBUG -e REAPER_AUTO_SCHEDULING_ENABLED=true
logs="$(docker logs "$NAME" 2>&1)"
grep -Eq '^DEBUG  \[[^]]+\] \[main\] i\.c\.ReaperApplication - using specified configuration for auto scheduling' <<<"$logs" ||
  fail "REAPER_LOGGING_LOGGERS: no ReaperApplication DEBUG line"
other="$(grep -E '^DEBUG ' <<<"$logs" | grep -v '\] i\.c\.ReaperApplication - ' || true)"
[ -z "$other" ] || fail "REAPER_LOGGING_LOGGERS: DEBUG lines of other loggers: $other"
echo "ok: REAPER_LOGGING_LOGGERS raises one logger to DEBUG"

# JMX_ADDRESS_TRANSLATOR_TYPE: Java's image fails to start; Go starts and warns (CFG-15).
restart -e JMX_ADDRESS_TRANSLATOR_TYPE=ec2MultiRegion
logs="$(docker logs "$NAME" 2>&1)"
grep -q '^WARN .*JMX_ADDRESS_TRANSLATOR_TYPE is set but ignored by Go Reaper' <<<"$logs" ||
  fail "JMX_ADDRESS_TRANSLATOR_TYPE: no ignored-variable warning"
echo "ok: JMX_ADDRESS_TRANSLATOR_TYPE starts, warned"

# A mounted template: the image's own, with a console logFormat of its own (CFG-18).
template="$(cd "$(dirname "$0")/../../config/image" && pwd)/cassandra-reaper.yml"
mounted="$(mktemp -d)"
trap 'cleanup; rm -rf "$mounted"' EXIT
grep -q '^      logFormat: ${REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT}$' "$template" ||
  fail "the template's console logFormat line moved"
sed 's/^      logFormat: ${REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT}$/      logFormat: "SMOKE-MOUNTED %-5level %logger - %msg%n"/' \
  "$template" >"$mounted/cassandra-reaper.yml"
chmod 755 "$mounted"
chmod 644 "$mounted/cassandra-reaper.yml" # readable by the image's user, 1001
restart -v "$mounted/cassandra-reaper.yml:/etc/cassandra-reaper/cassandra-reaper.yml:ro"
echo "ok: GET /ping 204 with a mounted template"
logs="$(docker logs "$NAME" 2>&1)"
grep -q '^SMOKE-MOUNTED WARN  io.cassandrareaper.ReaperApplication - Reaper is ready to get things done!$' <<<"$logs" ||
  fail "mounted template: no ready line in its logFormat"
unmounted="$(grep -v -e '^SMOKE-MOUNTED ' -e '^$' <<<"$logs" || true)"
[ -z "$unmounted" ] || fail "mounted template: lines not in its logFormat: $unmounted"
echo "ok: the mounted template's logFormat"

echo "PASS: $IMAGE"
