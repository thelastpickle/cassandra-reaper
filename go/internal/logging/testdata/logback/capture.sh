#!/bin/bash
# Formats events.txt with every pattern of patterns.txt on the master jar's logback (1.5.34)
# and Dropwizard (5.0.2), once per JVM system zone, into capture.<zone>.out.
# Usage: capture.sh <cassandra-reaper jar>   (JDK 17)
set -euo pipefail
jar=${1:?usage: capture.sh <cassandra-reaper jar>}
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
javac -cp "$jar" -d "$work" "$here/Capture.java"
for zone in UTC Europe/Paris; do
  java -Duser.timezone="$zone" -Duser.language=en -Duser.country=US -Dfile.encoding=UTF-8 \
    -cp "$work:$jar" Capture "$here/patterns.txt" "$here/events.txt" "$here/capture.${zone//\//-}.out"
done
