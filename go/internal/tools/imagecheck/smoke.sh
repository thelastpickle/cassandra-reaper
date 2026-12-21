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
#   - the image's user is 1001:1001 (unless EXPECT_USER says otherwise).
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

docker run -d --name "$NAME" \
  -e REAPER_HTTP_MANAGEMENT_ENABLE=true \
  -e REAPER_AUTH_USER=admin \
  -e REAPER_AUTH_PASSWORD=admin \
  -e JWT_SECRET=smoke-test-secret-of-at-least-32-bytes-long \
  -p "$APP_PORT:8080" -p "$ADMIN_PORT:8081" \
  "$@" "$IMAGE" >/dev/null

code() { curl -s -o /dev/null -w '%{http_code}' "$1" || true; }

ping=""
for _ in $(seq 1 60); do
  if [ "$(docker inspect -f '{{.State.Running}}' "$NAME" 2>/dev/null)" != true ]; then
    fail "container exited"
  fi
  ping="$(code "http://localhost:$APP_PORT/ping")"
  [ "$ping" = 204 ] && break
  sleep 1
done
[ "$ping" = 204 ] || fail "GET /ping answered $ping, want 204"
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

echo "PASS: $IMAGE"
