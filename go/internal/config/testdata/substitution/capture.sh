#!/bin/sh
# Regenerates every <case>.out from <case>.in with Reaper's Java build.
# Usage: ./capture.sh <path to cassandra-reaper-*.jar>
# Each case runs in a fixed environment: PATH, JAVA_HOME and the lines of <case>.env if it exists,
# otherwise of env (one NAME=value per line, no spaces or quotes).
set -eu
jar=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
cd "$(dirname "$0")"
: "${JAVA_HOME:=$(/usr/libexec/java_home 2>/dev/null || dirname "$(dirname "$(readlink -f "$(command -v java)")")")}"
for in in *.in; do
  case=${in%.in}
  envfile=env
  [ -f "$case.env" ] && envfile=$case.env
  # shellcheck disable=SC2046 # one NAME=value word per line of the env file
  env -i PATH="$PATH" JAVA_HOME="$JAVA_HOME" $(cat "$envfile") \
    "$JAVA_HOME/bin/java" -cp "$jar" Substitute.java "$in" >"$case.out" 2>/dev/null
done
