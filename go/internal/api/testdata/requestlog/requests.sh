#!/usr/bin/env bash
# requests.sh: the requests every capture makes, in order, one second apart so that each line's
# time is distinct. Application connector: http on 18080 (all interfaces) and https on 18443;
# admin connector: http on 18081. Each request's name is echoed to stderr.
set -u
A=http://127.0.0.1:18080
r() { echo "== $1" >&2; shift; curl -s -o /dev/null "$@"; sleep 1; }
r get-query          "$A/ping?a=1&b=x%20y"
r get-ua-referer     -H 'Referer: http://example.com/from' -A 'test-agent/1.0' "$A/ping"
r get-no-headers     -H 'User-Agent:' "$A/ping"
r head               -I "$A/ping"
r not-found          "$A/nope"
r unauthorized       "$A/cluster"
r post-login-bad     -d 'username=admin&password=wrong' "$A/login"
echo "== post-login" >&2
TOKEN=$(curl -s -d 'username=admin&password=secret' "$A/login" | sed -E 's/.*"token":"([^"]+)".*/\1/'); sleep 1
r logged-in          -H "Authorization: Bearer $TOKEN" "$A/cluster"
r webui              "$A/webui/"
r ipv6               -g 'http://[::1]:18080/ping'
r admin-healthcheck  http://127.0.0.1:18081/healthcheck
r admin-ping         http://127.0.0.1:18081/ping
r https              -k https://127.0.0.1:18443/ping
r https-h2           -k --http2 https://127.0.0.1:18443/ping
r http10             -0 "$A/ping"
r two-ua             -H 'User-Agent: a' -H 'User-Agent: b' "$A/ping"
r path-as-is         --path-as-is "$A/x/../ping"
r empty-query        "$A/ping?"
r empty-referer      -H 'Referer;' "$A/ping"
r quote-ua           -A 'say "hi", \ ok' "$A/ping"
r encoded-path       "$A/ping%22x"
r absolute-form      --request-target 'http://127.0.0.1:18080/ping?q=1' "$A/ping"
r post-not-allowed   -d 'x=1' "$A/ping"
r cors-preflight     -X OPTIONS -H 'Origin: http://example.com' -H 'Access-Control-Request-Method: GET' "$A/ping"
echo "== post-login-viewer" >&2
VIEWER=$(curl -s -d 'username=viewer&password=secret' "$A/login" | sed -E 's/.*"token":"([^"]+)".*/\1/'); sleep 1
r forbidden          -X POST -H "Authorization: Bearer $VIEWER" "$A/cluster?seedHost=127.0.0.2"
r token-in-query     "$A/cluster?access_token=$TOKEN"
r token-on-open      -H "Authorization: Bearer $TOKEN" "$A/ping"
