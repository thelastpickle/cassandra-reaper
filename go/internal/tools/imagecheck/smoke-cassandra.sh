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

# Smoke test of the Go Reaper image on Cassandra storage (CAS-22), run by CI and by hand. It starts
# one Cassandra node that asks for a password, and on port 9142 for a client certificate too. The
# image, set with REAPER_CASS_* only:
#   - `schema-migration` initialises the empty keyspace, as the operator's init container does;
#   - the server opens it: /ping answers 204, /healthcheck 200, and a login works;
#   - the server connects over TLS with the stores that JAVA_OPTS names, as JKS and as PKCS12;
#   - without the client certificate, or with a trust store of another CA, it does not connect;
#   - with a wrong password it does not connect, and says so;
#   - no password is in any log.
#
# Usage: smoke-cassandra.sh <image>
# Env:   APP_PORT, ADMIN_PORT  host ports (default 8080, 8081)
#        CASSANDRA_IMAGE       the node's image (default: the Makefile's CASSANDRA_TEST_IMAGE)
#        KEEP=1                leave the containers running
set -euo pipefail

IMAGE="${1:?usage: smoke-cassandra.sh <image>}"
APP_PORT="${APP_PORT:-8080}"
ADMIN_PORT="${ADMIN_PORT:-8081}"
GO_DIR="$(cd "$(dirname "$0")/../../.." && pwd)"
CASSANDRA_IMAGE="${CASSANDRA_IMAGE:-$(sed -n 's/^CASSANDRA_TEST_IMAGE *[?:]*= *//p' "$GO_DIR/Makefile")}"
STORES="$GO_DIR/internal/management/tlsstore/testdata"
NAME="reaper-smoke-cass-$$"
NODE="$NAME-node"
CASS_PASSWORD=cassandra # of the node's own user, cassandra
STORE_PASSWORD=changeit
WRONG_PASSWORD=smoke-wrong-password

fail() {
  echo "FAIL: $*" >&2
  echo "--- docker logs $NAME" >&2
  docker logs "$NAME" >&2 || true
  echo "--- docker logs --tail 30 $NODE" >&2
  docker logs --tail 30 "$NODE" >&2 || true
  exit 1
}

cleanup() {
  if [ "${KEEP:-}" != 1 ]; then
    docker rm -fv "$NAME" "$NODE" >/dev/null 2>&1 || true
    docker network rm "$NAME" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

cql() { docker exec "$NODE" cqlsh -u cassandra -p "$CASS_PASSWORD" -e "$1"; }

docker network create "$NAME" >/dev/null
# node.sh turns TLS on; before it, the node is told to ask for a password.
docker run -d --name "$NODE" --network "$NAME" --network-alias cassandra \
  -v "$STORES:/tls:ro" -v "$GO_DIR/internal/testutil/cassandratest/node.sh:/node.sh:ro" \
  -e MAX_HEAP_SIZE=512M -e HEAP_NEWSIZE=128M \
  -e JVM_EXTRA_OPTS=-Dcassandra.skip_wait_for_gossip_to_settle=0 \
  -e CASSANDRA_DC=dc1 -e CASSANDRA_ENDPOINT_SNITCH=GossipingPropertyFileSnitch \
  --entrypoint sh "$CASSANDRA_IMAGE" -c '
    sed -i "s/^\( *authenticator\):.*/\1: PasswordAuthenticator/; s/^\( *class_name\): AllowAllAuthenticator/\1: PasswordAuthenticator/" \
      /etc/cassandra/cassandra.yaml
    exec sh /node.sh' >/dev/null
for i in $(seq 1 90); do
  cql "SELECT key FROM system.local" >/dev/null 2>&1 && break
  [ "$i" -lt 90 ] || fail "no CQL on the Cassandra node"
  sleep 2
done
if docker exec "$NODE" cqlsh -e "SELECT key FROM system.local" >/dev/null 2>&1; then
  fail "the Cassandra node takes a client without a password"
fi
cql "CREATE KEYSPACE reaper_db WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"
echo "ok: a Cassandra node with a password"

# run runs the image as $NAME on Cassandra storage: run <CQL port> <password> [docker args] -- [command].
run() {
  local port="$1" password="$2" args=()
  shift 2
  while [ "$1" != -- ]; do
    args+=("$1")
    shift
  done
  shift
  docker rm -fv "$NAME" >/dev/null 2>&1 || true
  docker run -d --name "$NAME" --network "$NAME" -v "$STORES:/tls:ro" \
    -e REAPER_HTTP_MANAGEMENT_ENABLE=true \
    -e REAPER_AUTH_USER=admin -e REAPER_AUTH_PASSWORD=smoke-ui-password \
    -e JWT_SECRET=smoke-test-secret-of-at-least-32-bytes-long \
    -e REAPER_STORAGE_TYPE=cassandra \
    -e REAPER_CASS_CONTACT_POINTS="[{\"host\": \"cassandra\", \"port\": \"$port\"}]" \
    -e REAPER_CASS_LOCAL_DC=dc1 -e REAPER_CASS_KEYSPACE=reaper_db \
    -e REAPER_CASS_AUTH_ENABLED=true -e REAPER_CASS_AUTH_USERNAME=cassandra \
    -e REAPER_CASS_AUTH_PASSWORD="$password" \
    -p "$APP_PORT:8080" -p "$ADMIN_PORT:8081" \
    ${args[@]+"${args[@]}"} "$IMAGE" "$@" >/dev/null
}

code() { curl -s -o /dev/null -w '%{http_code}' "$@" || true; }

# secrets fails if the container's log holds a password. "cassandra" is too common a word to look for.
secrets() {
  local logs
  logs="$(docker logs "$NAME" 2>&1)"
  for s in "$STORE_PASSWORD" "$WRONG_PASSWORD" smoke-ui-password; do
    if grep -qF -- "$s" <<<"$logs"; then fail "$1: the password $s is in the log"; fi
  done
}

# serves checks that the server started: serves <what>.
serves() {
  local ping=""
  for _ in $(seq 1 60); do
    [ "$(docker inspect -f '{{.State.Running}}' "$NAME")" = true ] || fail "$1: the container exited"
    ping="$(code "http://localhost:$APP_PORT/ping")"
    [ "$ping" = 204 ] && break
    sleep 1
  done
  [ "$ping" = 204 ] || fail "$1: GET /ping answered $ping, want 204"
  local health login
  health="$(code "http://localhost:$ADMIN_PORT/healthcheck")"
  [ "$health" = 200 ] || fail "$1: GET :8081/healthcheck answered $health, want 200"
  login="$(code -d username=admin -d password=smoke-ui-password "http://localhost:$APP_PORT/login")"
  [ "$login" = 200 ] || fail "$1: POST /login answered $login, want 200"
  secrets "$1"
  echo "ok: $1"
}

# refused checks that the server does not connect, for the reason given: refused <what> <pattern>.
refused() {
  local logs=""
  for _ in $(seq 1 60); do
    logs="$(docker logs "$NAME" 2>&1)"
    grep -Eq "cannot connect to Cassandra at .*" <<<"$logs" && break
    sleep 1
  done
  line="$(grep -E "cannot connect to Cassandra at" <<<"$logs" | head -1)"
  [ -n "$line" ] || fail "$1: no connection error"
  grep -Eqi "$2" <<<"$logs" || fail "$1: the error does not match '$2'"
  [ "$(code "http://localhost:$APP_PORT/ping")" != 204 ] || fail "$1: the server serves"
  secrets "$1"
  echo "ok: $1: ${line:0:200}"
}

run 9042 "$CASS_PASSWORD" -- schema-migration
rc="$(docker wait "$NAME")"
[ "$rc" = 0 ] || fail "schema-migration exited $rc"
version="$(cql "SELECT max(version) FROM reaper_db.schema_migration" | grep -Eo '^ +[0-9]+' | tr -d ' ')"
[ "$version" = 34 ] || fail "the keyspace is at schema version '$version', want 34"
secrets schema-migration
echo "ok: schema-migration initialises the keyspace"

run 9042 "$CASS_PASSWORD" --
serves "the server on Cassandra storage"

run 9042 "$WRONG_PASSWORD" --
refused "a wrong password does not connect" 'username cassandra and/or password are incorrect'

# tls runs the server on the TLS port with the JVM flags given.
tls() { run 9142 "$CASS_PASSWORD" -e REAPER_CASS_NATIVE_PROTOCOL_SSL_ENCRYPTION_ENABLED=true -e JAVA_OPTS="$*" --; }
trust="-Djavax.net.ssl.trustStorePassword=$STORE_PASSWORD -Djavax.net.ssl.trustStore=/tls"
key="-Djavax.net.ssl.keyStorePassword=$STORE_PASSWORD -Djavax.net.ssl.keyStore=/tls"

tls "$trust/truststore.jks" "$key/keystore.jks"
serves "TLS with JKS stores"

tls "$trust/truststore.p12 -Djavax.net.ssl.trustStoreType=PKCS12" "$key/keystore.p12 -Djavax.net.ssl.keyStoreType=PKCS12"
serves "TLS with PKCS12 stores"

tls "$trust/truststore.jks"
refused "TLS without a client certificate does not connect" 'certificate required|bad certificate'

tls "$trust/other-truststore.jks" "$key/keystore.jks"
refused "TLS to a node of another CA does not connect" 'unknown authority'

echo "PASS: $IMAGE on Cassandra storage"
