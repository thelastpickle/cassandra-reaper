#!/usr/bin/env bash
# Regenerates reaper.db and golden.json in this directory from Java's MemoryStorageFacade, or,
# with "verify", checks that Java can read the database after Go has written to it.
# See README.md in this directory.
set -euo pipefail

ROOT=$(git rev-parse --show-toplevel)
HERE="$ROOT/go/internal/storage/testdata/java-db"
cd "$ROOT"

# Rebuild the shaded jar only when it is missing or older than the server sources.
JAR=$(ls -t src/server/target/cassandra-reaper-*-SNAPSHOT.jar 2>/dev/null | grep -v -e sources -e javadoc -e original | head -1 || true)
if [[ -z "$JAR" ]] || [[ -n "$(find src/server/src/main -newer "$JAR" -type f -print -quit)" ]]; then
  # -Denforcer.skip=true is needed with -pl.
  mvn -q -pl src/server package -DskipTests -Denforcer.skip=true
  JAR=$(ls -t src/server/target/cassandra-reaper-*-SNAPSHOT.jar | grep -v -e sources -e javadoc -e original | head -1)
fi

CLASSES=$(mktemp -d)
trap 'rm -rf "$CLASSES"' EXIT
javac -nowarn -cp "$JAR" -d "$CLASSES" "$HERE"/*.java

case "${1:-}" in
  "")
    java -cp "$CLASSES:$JAR" io.cassandrareaper.storage.JavaDbFixture "$HERE"
    ls -l "$HERE/reaper.db" "$HERE/golden.json"
    ;;
  verify)
    KEEP=$(mktemp -d)
    trap 'rm -rf "$CLASSES" "$KEEP"' EXIT
    (cd "$ROOT/go" && REAPER_JAVA_DB_KEEP="$KEEP" go test ./internal/storage -run '^TestJavaDB_roundTrip$' -count=1)
    java -cp "$CLASSES:$JAR" io.cassandrareaper.storage.JavaDbReadBack "$KEEP"
    ;;
  *)
    echo "usage: $0 [verify]" >&2
    exit 2
    ;;
esac
