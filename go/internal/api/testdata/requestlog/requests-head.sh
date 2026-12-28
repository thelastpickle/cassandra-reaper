#!/usr/bin/env bash
# requests-head.sh: HEAD requests to resources with a body, after a GET of each (run.sh REQ=).
set -u
A=http://127.0.0.1:18080
r() { echo "== $1" >&2; shift; curl -s -o /dev/null "$@"; sleep 1; }
echo "== post-login" >&2
TOKEN=$(curl -s -d 'username=admin&password=secret' "$A/login" | sed -E 's/.*"token":"([^"]+)".*/\1/'); sleep 1
r get-cluster        -H "Authorization: Bearer $TOKEN" "$A/cluster"
r head-cluster       -I -H "Authorization: Bearer $TOKEN" "$A/cluster"
r get-healthcheck    http://127.0.0.1:18081/healthcheck
r head-healthcheck   -I http://127.0.0.1:18081/healthcheck
r get-webui-index    "$A/webui/index.html"
r head-webui-index   -I "$A/webui/index.html"
r get-range          -H 'Range: bytes=0-9' "$A/webui/index.html"
