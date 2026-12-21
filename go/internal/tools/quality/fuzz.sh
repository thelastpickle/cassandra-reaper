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

# Runs every fuzz target of the module, one after the other, run by `make fuzz` and by CI.
#
# Usage: fuzz.sh            (no argument; works from any directory)
# Env:   FUZZTIME   -fuzztime of each target (default 1m)
#
# Prints "fuzz <package dir under go/> <target>" before each run, in the order of the paths and
# then of the names. A target is a `func Fuzz...(` at the start of a line in a *_test.go file,
# wherever it is in the module except the generated mgmtapi/gen. Stops at the first failure with
# its exit code (a failing input is kept under <package dir>/testdata/fuzz/<target>/), and fails
# when it finds no target at all, so that a change of the search cannot make the gate pass empty.
# Only POSIX grep, sed, awk and sort options are used, so that it runs with macOS and GNU tools.
set -euo pipefail

FUZZTIME="${FUZZTIME:-1m}"

cd "$(dirname "${BASH_SOURCE[0]}")/../../.."

# grep exits 1 when nothing matches, which is checked below; any other status is an error.
rc=0
matches="$(grep -rHE --include='*_test.go' --exclude-dir=.git --exclude-dir=testdata --exclude-dir=node_modules \
  '^func Fuzz[[:alnum:]_]*\(' . )" || rc=$?
if [ "$rc" -gt 1 ]; then
  echo "fuzz.sh: grep failed with status $rc" >&2
  exit "$rc"
fi

# "./dir/x_test.go:func FuzzX(f *testing.F) {" becomes "dir FuzzX". The grep may drop every line,
# which is checked below.
targets="$(printf '%s\n' "$matches" | { grep -v '^\./internal/management/mgmtapi/gen/' || true; } | awk -F: '
  NF >= 2 {
    file = $1
    sub(/^\.\//, "", file)
    n = split(file, part, "/")
    dir = "."
    if (n > 1) {
      dir = part[1]
      for (i = 2; i < n; i++) dir = dir "/" part[i]
    }
    name = $2
    sub(/^func /, "", name)
    sub(/\(.*/, "", name)
    print dir, name
  }' | LC_ALL=C sort -u)"

if [ -z "$targets" ]; then
  echo "fuzz.sh: no fuzz target found" >&2
  exit 1
fi

while read -r dir target; do
  echo "fuzz $dir $target"
  go test -run '^$' -fuzz "^${target}\$" -fuzztime "$FUZZTIME" "./${dir}"
done <<< "$targets"
