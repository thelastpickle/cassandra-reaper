# Request log captures (CFG-14)

What Java Reaper's request log writes: the master jar built from `86623305` (Dropwizard 5.0.2,
logback-access 2.0.12, Jetty 12.1.10, JDK 17, macOS, English locale), run by
`./run.sh <jar> <case>...` from this directory.

- `<case>.yaml` is `base.yaml` (memory storage, access control with the users `admin` and
  `viewer`, the logging block on stderr) with the case's `server` block: an http application
  connector on 18080 (all interfaces), an https one on 18443 (`../connectors/server.jks`), an
  http admin connector on 18081.
- `requests.sh` makes the requests, one second apart; `requests.names` names them in order.
  `run.sh`'s readiness probe (`GET /ping` on the admin connector) comes first, so a case's
  first request line is the probe's, then one per name (the logins included).
- `<case>.log` is the server's stdout: the request log's console appender, after logback's own
  status lines (printed because logback-access expects another logback-core version; Go does not
  print them). `<case>.err` is its stderr: the logging block's lines. `file.file` is the file of
  the `file` case's appender.

| Case | Request log | What it shows |
|---|---|---|
| `access-utc` | `appenders: [{type: console}]` | the logback-access line |
| `access-paris` | the console appender with `timeZone: Europe/Paris` | the appender's zone in `%t` |
| `access-pst` | the console appender with `timeZone: PST` | Java fails to start (`ZoneId.of("PST")`) |
| `absent` | no `requestLog` key | the same as `access-utc` |
| `empty` | `appenders: []` | nothing |
| `debug` | as `access-utc`, with `loggers: {http.request: DEBUG}` | the same lines |
| `file` | one `file` appender, `archive: false` | `file.file` holds the lines |
| `threshold` | the console appender with `threshold: ERROR` | ignored: every line |
| `filter` | a `uri` filter of `/ping`, `/nope?x`, `/webui` | `/ping` dropped, with or without a query; `/webui/` kept |
| `classic-utc` | `type: classic`, a console appender | Jetty's `CustomRequestLog` line, unwrapped |
| `classic-paris` | `type: classic, timeZone: Europe/Paris`, the appender in America/New_York | the factory's zone; the appender's is ignored |
| `classic-filter` | `type: classic` with a `uri` filter | nothing: the uri filter is given logging events, not access events, and logback drops each failed append |
| `external` | `type: external` | the classic line at INFO, logger `org.eclipse.jetty.server.RequestLog`, in `external.err` |

`REQ=requests-head.sh ./run.sh <jar> access-utc classic-utc` makes `requests-head.sh`'s requests
instead (`requests-head-<case>.*`): `HEAD` after `GET` of a Jersey resource (`/cluster`: 0 bytes)
and of an admin servlet (`/healthcheck`: the body's 170 bytes, which Jetty counts though it does
not send them).
