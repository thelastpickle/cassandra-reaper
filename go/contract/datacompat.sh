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

# Data-compat round trip (RGO-45 scope item 4, from RGO-12): Go writes, Java reads.
#   1. TestJavaDB_roundTrip opens a copy of the Java-written fixture
#      (internal/storage/testdata/java-db/reaper.db), changes clusters, a run, a segment and a
#      schedule, adds a run, and leaves the result in a temporary directory (REAPER_JAVA_DB_KEEP);
#   2. Java Reaper (the contract suite's release image) starts on that reaper.db, with the
#      contract suite's settings;
#   3. GET /cluster must list the fixture's clusters (seeds, jmx) and GET /repair_schedule its
#      three schedules (active, paused, adaptive: the round trip changes "active", adds none);
#   4. no ERROR log line may name the storage (MemoryStorageFacade, SQLite, SQLException).
#      Errors about the fixture's clusters being unreachable are expected and ignored.
# Needs docker and go. JSON is checked with jq when it is installed (it is on GitHub's
# ubuntu-latest), else with a small Go program written to the temporary directory.
#
# Env: CONTRACT_JAVA_IMAGE  Java image (default: the one in compose.yaml)
#      KEEP=1               leave the container and the directory for inspection
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
GO_DIR="$(cd "$HERE/.." && pwd)"
GOLDEN="$GO_DIR/internal/storage/testdata/java-db/golden.json"
JAVA_IMAGE="${CONTRACT_JAVA_IMAGE:-thelastpickle/cassandra-reaper:5.2.1@sha256:42fca44d3fe2f0dca8ebea913d50a04703170d088d8c7c96ae9ec31a56b5ea93}"
NAME="reaper-datacompat-$$"
WORK="$(mktemp -d)"
DB_DIR="$WORK/storage"
mkdir -p "$DB_DIR"

cleanup() {
  if [ "${KEEP:-}" = 1 ]; then
    echo "kept: container $NAME, directory $WORK"
    return
  fi
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

fail() {
  echo "datacompat: FAIL: $*" >&2
  echo "--- docker logs $NAME" >&2
  docker logs "$NAME" >&2 2>&1 || true
  exit 1
}

# json_check <mode> <file> <values...>
#   strings: the file is a JSON array containing every value (strings)
#   ids:     the file is a JSON array of objects whose "id" values are exactly the values
if command -v jq >/dev/null; then
  echo "datacompat: checking JSON with jq"
  json_check() {
    local mode=$1 file=$2
    shift 2
    local want
    want="$(printf '%s\n' "$@" | jq -R . | jq -s .)"
    case "$mode" in
      strings) jq -e --argjson want "$want" 'type == "array" and (. as $a | $want | all(. as $w | $a | index($w) != null))' "$file" >/dev/null ;;
      ids) jq -e --argjson want "$want" 'type == "array" and ([.[].id] | sort) == ($want | sort)' "$file" >/dev/null ;;
    esac
  }
else
  echo "datacompat: jq not found, checking JSON with a Go helper"
  mkdir -p "$WORK/jsoncheck"
  cat >"$WORK/jsoncheck/main.go" <<'EOF'
package main

import (
	"encoding/json"
	"os"
	"slices"
)

func main() {
	mode, file, want := os.Args[1], os.Args[2], os.Args[3:]
	b, err := os.ReadFile(file)
	if err != nil {
		os.Exit(2)
	}
	var got []string
	switch mode {
	case "strings":
		err = json.Unmarshal(b, &got)
	case "ids":
		var objs []struct{ ID string `json:"id"` }
		err = json.Unmarshal(b, &objs)
		for _, o := range objs {
			got = append(got, o.ID)
		}
		slices.Sort(got)
		slices.Sort(want)
		if err == nil && !slices.Equal(got, want) {
			os.Exit(1)
		}
	}
	if err != nil {
		os.Exit(1)
	}
	for _, w := range want {
		if !slices.Contains(got, w) {
			os.Exit(1)
		}
	}
}
EOF
  (cd "$WORK/jsoncheck" && go mod init jsoncheck >/dev/null 2>&1 && go build -o "$WORK/jsoncheck/jsoncheck" .)
  json_check() { "$WORK/jsoncheck/jsoncheck" "$@"; }
fi

echo "datacompat: Go writes to a copy of the Java fixture"
(cd "$GO_DIR" && REAPER_JAVA_DB_KEEP="$DB_DIR" go test ./internal/storage -run '^TestJavaDB_roundTrip$' -count=1)
[ -s "$DB_DIR/reaper.db" ] || { echo "datacompat: FAIL: no reaper.db in $DB_DIR" >&2; exit 1; }
# The image runs as 1001:1001: let it open (and write next to) the file.
chmod 0777 "$DB_DIR"
chmod 0666 "$DB_DIR/reaper.db"

echo "datacompat: Java Reaper ($JAVA_IMAGE) starts on it"
docker run -d --name "$NAME" \
  -e REAPER_STORAGE_TYPE=memory \
  -e REAPER_HTTP_MANAGEMENT_ENABLE=true \
  -e REAPER_AUTH_ENABLED=true \
  -e REAPER_AUTH_USER=admin \
  -e REAPER_AUTH_PASSWORD=admin \
  -e JWT_SECRET=contract-suite-secret-0123456789-0123456789-abcdef \
  -e TZ=UTC \
  -v "$DB_DIR:/var/lib/cassandra-reaper/storage" \
  -p 127.0.0.1::8080 \
  "$JAVA_IMAGE" >/dev/null
URL="http://$(docker port "$NAME" 8080/tcp | head -1)"

deadline=$((SECONDS + 120))
until [ "$(curl -s -o /dev/null -w '%{http_code}' "$URL/ping" || true)" = 204 ]; do
  [ "$(docker inspect -f '{{.State.Running}}' "$NAME")" = true ] || fail "Java Reaper stopped"
  [ $SECONDS -ge $deadline ] && fail "no 204 from $URL/ping within 120s"
  sleep 2
done

TOKEN="$(curl -sf -d username=admin -d password=admin -d rememberMe=false "$URL/login" | sed -n 's/.*"token":"\([^"]*\)".*/\1/p')"
[ -n "$TOKEN" ] || fail "login failed"

get() { # get <path> <out file>: fails unless 200
  local code
  code="$(curl -s -o "$2" -w '%{http_code}' -H "Authorization: Bearer $TOKEN" "$URL$1")"
  [ "$code" = 200 ] || fail "GET $1: status $code: $(cat "$2")"
}

get /cluster "$WORK/clusters.json"
json_check strings "$WORK/clusters.json" seeds jmx || fail "GET /cluster: want seeds and jmx, got $(cat "$WORK/clusters.json")"

get /repair_schedule "$WORK/schedules.json"
ids=()
while IFS= read -r id; do ids+=("$id"); done < <(sed -n '/"repair_schedules"/,/"cluster_jmx_rows"/p' "$GOLDEN" | sed -n 's/^ *"ID" *: *"\([^"]*\)".*/\1/p')
[ "${#ids[@]}" = 3 ] || fail "expected 3 schedule ids in $GOLDEN, found ${#ids[@]}"
json_check ids "$WORK/schedules.json" "${ids[@]}" || fail "GET /repair_schedule: want ids ${ids[*]}, got $(cat "$WORK/schedules.json")"

if docker logs "$NAME" 2>&1 | grep -E '\bERROR\b' | grep -Eiq 'MemoryStorageFacade|sqlite|SQLException'; then
  docker logs "$NAME" 2>&1 | grep -E '\bERROR\b' | grep -Ei 'MemoryStorageFacade|sqlite|SQLException' >&2
  fail "storage errors in the Java log"
fi

echo "datacompat: OK: Java Reaper served /cluster ($(tr -d '\n' <"$WORK/clusters.json")) and the 3 schedules from the Go-written reaper.db"
