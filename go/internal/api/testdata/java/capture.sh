#!/bin/bash
# Re-records the Java captures in this directory. Start Java Reaper first, built from this
# repository (mvn -pl src/server package -DskipTests), with SQLite (memory) storage, HTTP
# management, enableCrossOrigin: true, no accessControl, app port 18080 and admin port 18081:
#   java -jar src/server/target/cassandra-reaper-*-SNAPSHOT.jar server reaper.yaml
# where reaper.yaml is src/packaging/resource/cassandra-reaper-memory.yaml with those changes
# and persistenceStoragePath set. Each file is `curl -si` output without the Date header.
set -euo pipefail
cd "$(dirname "$0")"
APP=${APP:-http://localhost:18080}
ADMIN=${ADMIN:-http://localhost:18081}
cap() { local out=$1; shift; curl -si "$@" | grep -v '^Date:' > "$out"; }
cap preflight-allowed.txt -X OPTIONS "$APP/ping" -H 'Origin: http://example.com' \
  -H 'Access-Control-Request-Method: PUT' -H 'Access-Control-Request-Headers: content-type, Authorization'
cap preflight-bad-header.txt -X OPTIONS "$APP/ping" -H 'Origin: http://example.com' \
  -H 'Access-Control-Request-Method: PUT' -H 'Access-Control-Request-Headers: X-Foo'
cap preflight-bad-method.txt -X OPTIONS "$APP/ping" -H 'Origin: http://example.com' \
  -H 'Access-Control-Request-Method: get'
cap options-no-origin.txt -X OPTIONS "$APP/ping"
cap options-origin-no-request-method.txt -X OPTIONS "$APP/ping" -H 'Origin: http://example.com'
cap get-origin.txt "$APP/ping" -H 'Origin: http://example.com'
cap get-no-origin.txt "$APP/ping"
cap get-trailing-slash.txt "$APP/ping/"
cap not-found.txt "$APP/nonexistent"
cap not-found-origin.txt "$APP/nonexistent" -H 'Origin: http://example.com'
cap method-not-allowed.txt -X POST "$APP/ping"
cap dropped-snapshot.txt "$APP/snapshot/foo"
cap dropped-diag-event.txt "$APP/diag_event/subscription"
cap admin-healthcheck.txt "$ADMIN/healthcheck"
cap admin-ping.txt "$ADMIN/ping"
