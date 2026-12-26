#!/usr/bin/env bash
# capture.sh JAR [CASE...]: writes <case>.yml (base below plus the case's change) into this
# directory, runs the Java oracle on it from a scratch directory ($SCRATCH, relative file names),
# and keeps its stdout+stderr as <case>.out and its exit code as <case>.exit. A server that gets
# ready (admin /ping answers) is stopped with SIGTERM; its exit code is then the signal's.
set -u
cd "$(dirname "$0")"
HERE=$(pwd)
JAR=$1; shift
SCRATCH=${SCRATCH:-/private/tmp/claude-501/s/360326100651/scratchpad/javacli}
rm -rf "$SCRATCH"; mkdir -p "$SCRATCH/dir"

base() {
  cat <<'YML'
segmentCountPerNode: 64
repairParallelism: DATACENTER_AWARE
repairIntensity: 0.9
scheduleDaysBetween: 7
repairRunThreadCount: 15
hangingRepairTimeoutMins: 30
storageType: memory
persistenceStoragePath: db
incrementalRepair: false
repairManagerSchedulingIntervalSeconds: 10
jmxConnectionTimeoutInSeconds: 5
datacenterAvailability: ALL
httpManagement:
  enabled: true
logging:
  level: INFO
  loggers:
    org.eclipse.jetty: WARN
    io.dropwizard: WARN
  appenders:
    - type: console
      logFormat: "%-5level %logger: %msg%n"
autoScheduling:
  enabled: false
accessControl:
  enabled: true
  sessionTimeout: PT10M
  jwt:
    secret: "MySecretKeyForJWTWhichMustBeLongEnoughForHS256Algorithm"
  users:
    - username: admin
      password: secret
      roles: ["operator"]
server:
  type: default
  applicationConnectors:
    - type: http
      port: 18080
  adminConnectors:
    - type: http
      port: 18081
YML
}

ALL="missing-file directory empty-file empty-file-check comment-only unknown-key bad-yaml one-violation two-violations undefined-var default-var bom valid migration-valid extra-arg server-no-file packaged-sample"
[ $# -eq 0 ] && set -- $ALL

for c in "$@"; do
  file=$c.yml
  args=(server "$file")
  envs=()
  case $c in
  missing-file) file=; args=(server nope.yml) ;;
  directory) file=; args=(server dir) ;;
  empty-file) : > "$c.yml" ;;
  empty-file-check) : > "$c.yml"; args=(check "$file") ;;
  comment-only) echo '# nothing here' > "$c.yml"; args=(check "$file") ;;
  unknown-key) { base; echo 'foo: 1'; } > "$c.yml" ;;
  bad-yaml) { base; echo 'a: ['; } > "$c.yml" ;;
  one-violation) base | grep -v '^repairRunThreadCount' > "$c.yml" ;;
  two-violations) base | grep -v '^repairRunThreadCount' | sed 's/^repairIntensity: 0.9/repairIntensity: 2/' > "$c.yml" ;;
  undefined-var) base | sed 's/secret: "MySecret.*/secret: "${NOPE_X}"/' > "$c.yml" ;;
  default-var) base | sed 's/secret: "MySecret.*/secret: "${NOPE_X:-MySecretKeyForJWTWhichMustBeLongEnoughForHS256AlgorithmDefault}"/' > "$c.yml" ;;
  bom) { printf '\xef\xbb\xbf'; base; } > "$c.yml" ;;
  valid) base > "$c.yml" ;;
  migration-valid) base > "$c.yml"; args=(schema-migration "$file") ;;
  extra-arg) file=; base > valid.yml; args=(server valid.yml other.yml) ;;
  server-no-file) file=; args=(server) ;;
  # the packaged sample as shipped, with the two variables its users need: its comments'
  # ${REAPER_READ_USER} is substituted too
  packaged-sample) file=; cp ../cassandra-reaper-memory.yaml "$SCRATCH/"; args=(check cassandra-reaper-memory.yaml)
    envs=(REAPER_AUTH_USER=u REAPER_AUTH_PASSWORD=p) ;;
  esac
  [ -n "$file" ] && cp "$c.yml" "$SCRATCH/"
  [ "$c" = extra-arg ] && cp valid.yml "$SCRATCH/"
  rm -rf "$SCRATCH/db"
  ( cd "$SCRATCH" && exec env -u NOPE_X -u REAPER_READ_USER -u REAPER_READ_USER_PASSWORD ${envs[@]+"${envs[@]}"} java -jar "$JAR" "${args[@]}" ) > "$c.out" 2>&1 &
  pid=$!
  ready=
  for _ in $(seq 60); do
    kill -0 $pid 2>/dev/null || break
    if curl -s -o /dev/null http://127.0.0.1:18081/ping; then ready=1; break; fi
    sleep 1
  done
  if [ -n "$ready" ]; then sleep 1; kill -TERM $pid; fi
  wait $pid; echo $? > "$c.exit"
  [ "$c" = migration-valid ] && { ls "$SCRATCH/db" >> "$c.exit" 2>&1; }
  sed -i '' "s#$SCRATCH#<dir>#g; s#$HERE#<testdata>#g" "$c.out"
done
