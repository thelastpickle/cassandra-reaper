#!/usr/bin/env bash
# capture.sh JAR: runs `java -jar JAR check <name>.yaml` on every sample under packaging/ and
# test/, from a scratch directory ($SCRATCH) holding a copy, with relative file names and the
# fixed environment below, and keeps stdout+stderr in <dir>/<name>.check with the exit code as
# its last line ("exit N"). The scratch path is replaced by <dir>.
set -u
cd "$(dirname "$0")"
JAR=$1
SCRATCH=${SCRATCH:-/private/tmp/claude-501/s/360326100651/scratchpad/java-samples}
for dir in packaging test; do
  for f in "$dir"/*.yaml; do
    name=$(basename "$f")
    rm -rf "$SCRATCH"; mkdir -p "$SCRATCH"
    cp "$f" "$SCRATCH/"
    out=${f%.yaml}.check
    ( cd "$SCRATCH" && exec env -u REAPER_AUTH_ENABLED -u JWT_SECRET -u JWT_TOKEN_EXPIRATION \
        REAPER_AUTH_USER=admin REAPER_AUTH_PASSWORD=admin-pw \
        REAPER_READ_USER=reader REAPER_READ_USER_PASSWORD=reader-pw \
        java -jar "$JAR" check "$name" ) > "$out" 2>&1
    echo "exit $?" >> "$out"
    # the scratch path, and what changes from run to run: times, dates, object hashes
    sed -E -i '' "s#$SCRATCH#<dir>#g; s/^[0-9]{2}:[0-9]{2}:[0-9]{2},[0-9]{3} /<time> /; s/\[[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9:,]+\]/[<time>]/; s/@[0-9a-f]+( |$)/@<hash>\1/g; s/lasted [0-9]+ milli/lasted <n> milli/; s/period to [0-9T:.Z-]+/period to <time>/" "$out"
    ls -A "$SCRATCH" | grep -vx "$name" | sed 's/^/left: /' >> "$out"
  done
done
