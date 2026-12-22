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
#        MUTATION_MEM_KB     address-space limit of every process of the run, Linux only
#                            (default 4194304, 4 GiB)
#
# Prints one Markdown row: | dir | efficacy % | mutant coverage % | killed | lived | not covered | timed out |
# Exits with gremlins' code, except 20 (the diff touched no file that the run walks), which becomes 0,
# printing a "no changed production files" row; a diff that changed no line of a non-test Go file
# here (exit 0) prints it too. Exit 19 (no mutant judged) also becomes 0, with a note on stderr, in
# the one case described below.
# The full report is written to go/mutation-<dir with / as ->.json. Needs jq.
#
# An incomplete run fails too, after the row and with the reason on stderr, because the scores only
# count the mutants the tests judged. It exits 12, unless gremlins failed first:
#   - a mutant in scope got no verdict: NOT VIABLE or ERRORED (its build or test run broke, on a
#     full disk for example), or SKIPPED for another reason than being outside the diff. No real
#     mutant is NOT VIABLE, since gremlins drops those that do not type-check beforehand;
#   - too many mutants timed out: more than TIMED_OUT_PERCENT of those that ran, or than
#     TIMED_OUT_MIN if that is more. Endless-loop mutants always time out (0 to 5 per complete run
#     so far), and --retry-timed-out runs each one again alone, so that a busy machine adds few.
#
# A diff whose only mutants timed out, within that limit, passes although gremlins exits 19: they are
# endless loops, such as a changed `j++`, and no test could give them another result. A lost or an
# uncovered mutant, or a full run, keeps the 19.
#
# A mutated loop can also keep allocating: removing `i += size` in appendJacksonString appends to its
# buffer forever. On a CI runner that grows until the runner runs out of memory and is shut down,
# losing the job. So every process of the run (gremlins, the builds and the test binaries) gets
# `ulimit -v MUTATION_MEM_KB`: such a mutant now dies of "out of memory" on its own, and its failed
# test run counts as KILLED. macOS cannot set this limit, so there the run is unlimited.
set -euo pipefail

TIMED_OUT_PERCENT=5
TIMED_OUT_MIN=3 # what one mutated loop can produce: this is the limit of a small diff

DIR="${1:?usage: mutation.sh <package dir> [<git ref>]}"
REF="${2:-}"
GREMLINS_VERSION="${GREMLINS_VERSION:-v0.10.0}"
MUTATION_EFFICACY="${MUTATION_EFFICACY:-90}"
MUTATION_COVERAGE="${MUTATION_COVERAGE:-90}"
MUTATION_MEM_KB="${MUTATION_MEM_KB:-4194304}"

if ! command -v jq >/dev/null; then
  echo "mutation.sh: jq is required to read the gremlins report" >&2
  exit 1
fi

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
ARGS=(unleash --workers "$NCPU" --timeout-coefficient 3 --retry-timed-out --fail-on errored
  --threshold-efficacy "$MUTATION_EFFICACY" --threshold-mutant-coverage "$MUTATION_COVERAGE"
  --output "$OUT")
if [ -n "$REF" ]; then
  ARGS+=(--diff "$REF")
fi

rm -f "$OUT"
rc=0
limit_memory() {
  if [ "$(uname -s)" = Linux ]; then
    ulimit -v "$MUTATION_MEM_KB"
  fi
}
(cd "$GO_ROOT/$DIR" && limit_memory && "$BIN" "${ARGS[@]}" .) >&2 || rc=$?

# gremlins v0.10.0 only looks at the diff below this package's directory. It exits 0 with no matched
# file when nothing changed there, and 20 when only Go files that the run does not walk did; both
# mean nothing to test here. Under --diff, verdict.matched_files counts the changed Go files that
# the run walked. The mutant counts cannot tell this case: a diff that only changes a comment of
# this package has no mutant to test either.
if [ "$rc" -eq 20 ] || { [ -n "$REF" ] && [ "$rc" -eq 0 ] && [ -s "$OUT" ] && [ "$(jq '.verdict.matched_files' "$OUT")" = 0 ]; }; then
  echo "| $DIR | no changed production files | | | | | |"
  exit 0
fi

# No report, or half of one.
if ! jq -e '.verdict and .files' "$OUT" >/dev/null 2>&1; then
  echo "mutation.sh: $DIR: gremlins (exit $rc) wrote no readable report" >&2
  [ "$rc" -ne 0 ] || rc=1
  exit "$rc"
fi

jq -r --arg dir "$DIR" '
  def r: . * 100 | round / 100;
  "| \($dir) | \(.test_efficacy | r) | \(.mutations_coverage | r) | \(.mutants_killed) | \(.mutants_lived) | \(.mutants_not_covered) | \(.mutants_timed_out + .mutants_run_timed_out) |"
' "$OUT"

incomplete="$(jq -r --arg ref "$REF" --argjson percent "$TIMED_OUT_PERCENT" --argjson min "$TIMED_OUT_MIN" '
  [.files[].mutations[] | select((.status | IN("KILLED", "LIVED", "NOT COVERED", "TIMED OUT", "RUN TIMED OUT"))
      or (.status == "SKIPPED" and .reason == "not_in_diff") | not)] as $lost
  | (.mutants_timed_out + .mutants_run_timed_out) as $timed_out
  | (.mutants_killed + .mutants_lived + $timed_out) as $ran
  | ([$min, ($ran * $percent / 100 | floor)] | max) as $limit
  | if $ref == "" and .mutants_total == 0 then "no mutant found" else empty end,
    if ($lost | length) > 0 then
      "\($lost | length) of \(.mutants_total) mutants got no verdict ("
      + ($lost | group_by([.status, .reason]) | map("\(length) \(.[0].status), \(.[0].reason // "no reason given")") | join("; "))
      + "); the usual cause is a full disk, a lack of memory, or a flaky test"
    else empty end,
    if $timed_out > $limit then
      "\($timed_out) of the \($ran) mutants that ran timed out (limit \($limit)); the machine is probably too slow or too busy"
    else empty end
' "$OUT")"
if [ -n "$incomplete" ]; then
  while read -r reason; do
    echo "mutation.sh: $DIR: incomplete run, the scores do not count: $reason" >&2
  done <<< "$incomplete"
  [ "$rc" -ne 0 ] || rc=12
elif [ "$rc" -eq 19 ] && [ -n "$REF" ] && [ "$(jq '.mutants_not_covered' "$OUT")" = 0 ]; then
  echo "mutation.sh: $DIR: passed: every mutant of this diff timed out, within the limit (exit 19 ignored)" >&2
  rc=0
fi
exit "$rc"
