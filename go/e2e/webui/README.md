# Web UI browser check

`check.spec.js` drives the web UI in headless Chromium and checks what RGO-42 changed: against the
Go server the Snapshots and Live Diagnostic pages, the node stats tabs and the JMX fields are
hidden and never requested; against Java Reaper (no `GET /reaper/features`) everything shows. It
is a plain Node script on Playwright's library API, not part of `make test`.

It expects one registered cluster (`CLUSTER`, default `testcluster`) with a repair run and a
schedule on keyspace `reaper_test`, as the live capture setup
(`internal/api/testdata/java/live.sh start`) provides. `LIST_TEXT` changes the text the run and schedule lists must show
(default `reaper_test`). The contract suite runs this check against its compose Go Reaper with
`CONTRACT_PLAYWRIGHT=1` (`go/contract/webui_playwright_test.go`).

## Run it against the Go server

```sh
cd go
make ui build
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
  -e MODE=go -e BASE_URL=http://host.docker.internal:18180 \
  -e USERNAME=admin -e PASSWORD=adminpw -e SHOTS=/check/screenshots \
  $IMG node /check/check.spec.js
```

## Run it against Java Reaper

Rebuild the jar (`mvn -pl src/server -am package -DskipTests`, which builds the same UI),
`internal/api/testdata/java/live.sh restart`, register `testcluster` and create a run and a
schedule on port 18080 as above (no auth there), then run the same container with `-e MODE=java
-e BASE_URL=http://host.docker.internal:18080` and no `USERNAME`.

Screenshots land in `screenshots/` (git-ignored), named `<mode>-<page>.png`. The script exits 0
when every check passes and prints each check as PASS or FAIL.
