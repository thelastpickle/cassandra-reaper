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

# Mutation testing of one package with gremlins, run by `make mutation` and by CI.
#
# Usage: mutation.sh <package dir under go/> [<git ref to diff against>]
# Env:   GREMLINS_VERSION    gremlins release to install and use (default v0.10.0)
#        MUTATION_EFFICACY   --threshold-efficacy (default 90)
#        MUTATION_COVERAGE   --threshold-mutant-coverage (default 90)
#
# Prints one Markdown row: | dir | efficacy % | mutant coverage % | killed | lived | not covered | timed out |
# Exits with gremlins' code, except 20 (the diff touched no file of this package), which becomes 0,
# printing a "no changed files" row; a diff with no matched file at all (exit 0) prints it too.
# The full report is written to go/mutation-<dir with / as ->.json.
set -euo pipefail

DIR="${1:?usage: mutation.sh <package dir> [<git ref>]}"
REF="${2:-}"
GREMLINS_VERSION="${GREMLINS_VERSION:-v0.10.0}"
MUTATION_EFFICACY="${MUTATION_EFFICACY:-90}"
MUTATION_COVERAGE="${MUTATION_COVERAGE:-90}"

GO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
BIN="$(go env GOPATH)/bin/gremlins"

installed_version() {
  go version -m "$BIN" 2>/dev/null | awk '$1 == "mod" && $2 == "github.com/go-gremlins/gremlins" { print $3 }'
}

if [ ! -x "$BIN" ] || [ "$(installed_version)" != "$GREMLINS_VERSION" ]; then
  go install "github.com/go-gremlins/gremlins/cmd/gremlins@${GREMLINS_VERSION}" >&2
fi

OUT="$GO_ROOT/mutation-${DIR//\//-}.json"
NCPU="$(getconf _NPROCESSORS_ONLN 2>/dev/null || nproc)"
ARGS=(unleash --workers "$NCPU" --timeout-coefficient 3
  --threshold-efficacy "$MUTATION_EFFICACY" --threshold-mutant-coverage "$MUTATION_COVERAGE"
  --output "$OUT")
if [ -n "$REF" ]; then
  ARGS+=(--diff "$REF")
fi

rm -f "$OUT"
rc=0
(cd "$GO_ROOT/$DIR" && "$BIN" "${ARGS[@]}" .) >&2 || rc=$?

# gremlins v0.10.0 exits 20 when the diff changed Go files outside this package, but exits 0
# with no matched file when the diff changed no Go file at all; both mean nothing to test here.
if [ "$rc" -eq 20 ] || { [ -n "$REF" ] && [ "$rc" -eq 0 ] && [ -s "$OUT" ] && [ "$(jq '.verdict.matched_files' "$OUT")" = 0 ]; }; then
  echo "| $DIR | no changed files | | | | | |"
  exit 0
fi

if [ -s "$OUT" ]; then
  jq -r --arg dir "$DIR" '
    def r: . * 100 | round / 100;
    "| \($dir) | \(.test_efficacy | r) | \(.mutations_coverage | r) | \(.mutants_killed) | \(.mutants_lived) | \(.mutants_not_covered) | \(.mutants_timed_out + .mutants_run_timed_out) |"
  ' "$OUT"
fi
exit "$rc"
