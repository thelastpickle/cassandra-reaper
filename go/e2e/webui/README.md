# Web UI browser check

`check.spec.js` drives the web UI in headless Chromium against Go Reaper: login and the return
location (including an invalid token and an unsafe `next`), the Overview and dismissing one of its alerts, the navigation without Snapshots and Live
Diagnostic, the typed confirmation to forget a cluster, the version dialog, the server-down banner, the theme toggle, the old page names
redirecting to hash routes, the cluster, repair and schedule screens, and that no request 404s or
hits a dropped feature. It is a plain Node script on Playwright's library API, not part of
`make test`.

It expects one registered cluster (`CLUSTER`, default `testcluster`) with a repair run and a
schedule on keyspace `reaper_test`. `LIST_TEXT` changes the text the run and schedule lists must
show (default `reaper_test`), and `VERSION` the version the version dialog must show (default:
any). The e2e suite runs this check against its compose Reaper, with access control on and off,
when `E2E_PLAYWRIGHT=1` (`go/e2e/webui_test.go`, see [../README.md](../README.md)).

## Run it against the Go server

```sh
cd go
make build
REAPER_HTTP_MANAGEMENT_ENABLE=true REAPER_HTTP_MANAGEMENT_PORT=18090 \
REAPER_AUTH_ENABLED=true REAPER_AUTH_USER=admin REAPER_AUTH_PASSWORD=adminpw \
JWT_SECRET=ThisIsAVeryLongJwtSecretForTheBrowserCheck0123456789 \
REAPER_MEMORY_STORAGE_DIRECTORY=$(mktemp -d) \
REAPER_SERVER_APP_PORT=18180 REAPER_SERVER_ADMIN_PORT=18181 ./bin/reaper &

# Register the live node (its gossip address is 127.0.0.1, its Management API is on 18090),
# then create a run and a schedule.
B=http://127.0.0.1:18180
TOK=$(curl -s -d username=admin -d password=adminpw -d rememberMe=false $B/login | sed 's/.*"token":"\([^"]*\)".*/\1/')
curl -X POST -H "Authorization: Bearer $TOK" "$B/cluster?seedHost=127.0.0.1"
curl -X POST -H "Authorization: Bearer $TOK" "$B/repair_run?clusterName=testcluster&keyspace=reaper_test&owner=me"
curl -X POST -H "Authorization: Bearer $TOK" "$B/repair_schedule?clusterName=testcluster&keyspace=reaper_test&owner=me&scheduleDaysBetween=7"
```

Then, with Playwright installed once in a scratch directory:

```sh
PW=$(mktemp -d)
IMG=mcr.microsoft.com/playwright:v1.49.1-noble@sha256:70e367e0cbf60340a5b5fd562f6247a34eb3196efab9f88a3dd56482d9fe09d2
docker run --rm -v $PW:/work -w /work $IMG sh -c 'npm init -y && npm i playwright@1.49.1'
docker run --rm --add-host=host.docker.internal:host-gateway \
  -v $PW:/work -v $PWD/e2e/webui:/check -e NODE_PATH=/work/node_modules \
  -e BASE_URL=http://host.docker.internal:18180 \
  -e USERNAME=admin -e PASSWORD=adminpw -e SHOTS=/check/screenshots \
  $IMG node /check/check.spec.js
```

Screenshots land in `screenshots/` (git-ignored), named `<page>.png`. The script exits 0
when every check passes and prints each check as PASS or FAIL.
