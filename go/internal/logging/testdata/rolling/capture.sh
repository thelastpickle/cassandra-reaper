#!/bin/sh
# Regenerates every <case>.tree from <case>.script with Reaper's Java build (Rolling.java).
# Usage: ./capture.sh <path to cassandra-reaper-*.jar> [case...]
# Each case runs in a fresh temporary directory, with the system zone of its "# zone:" line.
set -eu
jar=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
shift
here=$(cd "$(dirname "$0")" && pwd)
cd "$here"
[ $# -gt 0 ] || set -- *.script
for script in "$@"; do
  name=${script%.script}
  zone=$(sed -n 's/^# zone: //p' "$name.script")
  dir=$(mktemp -d)
  java -Duser.timezone="${zone:-UTC}" -Duser.language=en -Duser.country=US -cp "$jar" Rolling.java "$name.script" "$dir/t" | grep -v "^LOGBACK: No context given for " > "$name.tree"
  chmod -R u+w "$dir"
  rm -rf "$dir"
done
