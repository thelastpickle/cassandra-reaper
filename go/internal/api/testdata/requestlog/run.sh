#!/usr/bin/env bash
# run.sh JAR [CASE...]: writes <case>.yaml (base.yaml + the case's server block), runs the Java
# oracle on it from this directory, makes requests.sh's requests, and keeps the server's stdout
# as <case>.log and its stderr as <case>.err. The file case's request log file is <case>.file.
# REQ=<script> makes that script's requests instead, and names the outputs <script>-<case>.
set -u
cd "$(dirname "$0")"
JAR=$1; shift
SCRATCH=${SCRATCH:-/private/tmp/claude-501/s/834041572454/scratchpad/requestlog}
mkdir -p "$SCRATCH"

connectors='server:
  type: default
  applicationConnectors:
    - type: http
      port: 18080
    - type: https
      port: 18443
      bindHost: 127.0.0.1
      keyStorePath: ../connectors/server.jks
      keyStorePassword: changeit
  adminConnectors:
    - type: http
      port: 18081
      bindHost: 127.0.0.1'

block() {
  case $1 in
  access-utc) echo '  requestLog:
    appenders:
      - type: console' ;;
  access-paris) echo '  requestLog:
    appenders:
      - type: console
        timeZone: Europe/Paris' ;;
  classic-utc) echo '  requestLog:
    type: classic
    appenders:
      - type: console' ;;
  classic-paris) echo '  requestLog:
    type: classic
    timeZone: Europe/Paris
    appenders:
      - type: console
        timeZone: America/New_York' ;;
  access-pst) echo '  requestLog:
    appenders:
      - type: console
        timeZone: PST' ;;
  absent) ;;
  empty) echo '  requestLog:
    appenders: []' ;;
  debug) echo '  requestLog:
    appenders:
      - type: console' ;;
  file) echo "  requestLog:
    appenders:
      - type: file
        currentLogFilename: $SCRATCH/file.log
        archive: false" ;;
  threshold) echo '  requestLog:
    appenders:
      - type: console
        threshold: ERROR' ;;
  filter) echo '  requestLog:
    appenders:
      - type: console
        filterFactories:
          - type: uri
            uris: ["/ping", "/nope?x", "/webui"]' ;;
  classic-filter) echo '  requestLog:
    type: classic
    appenders:
      - type: console
        filterFactories:
          - type: uri
            uris: ["/ping"]' ;;
  external) echo '  requestLog:
    type: external' ;;
  esac
}

REQ=${REQ:-requests.sh}
for c in "$@"; do
  out=$c
  if [ "$REQ" != requests.sh ]; then out=${REQ%.sh}-$c; fi
  {
    if [ "$c" = debug ]; then
      sed 's/^    io.dropwizard: WARN$/    io.dropwizard: WARN\n    http.request: DEBUG/' base.yaml
    else
      cat base.yaml
    fi
    echo "$connectors"
    block "$c"
  } > "$out.yaml"
  rm -f "$SCRATCH/file.log"
  java -jar "$JAR" server "$out.yaml" > "$out.log" 2> "$out.err" &
  for _ in $(seq 60); do curl -s -o /dev/null http://127.0.0.1:18081/ping && break; sleep 1; done
  sleep 2
  "./$REQ" 2> "${REQ%.sh}.names"
  sleep 2
  pkill -f "cassandra-reaper-5.3.0-SNAPSHOT.jar server"
  wait
  if [ "$c" = file ]; then cp "$SCRATCH/file.log" "$out.file"; fi
done
