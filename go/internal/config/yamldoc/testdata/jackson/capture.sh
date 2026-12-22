#!/bin/sh
# Regenerates every <case>.out from <case>.yml with Reaper's Java build.
# Usage: ./capture.sh <path to cassandra-reaper-*.jar>
set -eu
jar=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
cd "$(dirname "$0")"
java -cp "$jar" Capture.java *.yml >/dev/null 2>&1 || java -cp "$jar" Capture.java *.yml
