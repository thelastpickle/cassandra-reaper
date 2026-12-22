#!/bin/sh
# Regenerates every <case>.out from <case>.yml with Reaper's Java build.
# Usage: ./capture.sh <path to cassandra-reaper-*.jar> [directory of cases, default this one]
set -eu
jar=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
here=$(cd "$(dirname "$0")" && pwd)
dir=$(cd "${2:-$here}" && pwd)
cd "$dir"
java -cp "$jar" "$here/Capture.java" *.yml >/dev/null 2>&1 || java -cp "$jar" "$here/Capture.java" *.yml
