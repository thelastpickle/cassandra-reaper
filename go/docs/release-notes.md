# Go Reaper release notes (draft)

## Commands

- The binary takes the image's commands: none or `cassandra-reaper` (the server),
  `schema-migration` and `register-clusters`. `version` and `--version` are new.
- Any other command prints the usage and exits 2. The Java image's `entrypoint.sh` ran it
  (`exec "$@"`); in the Go image, use `--entrypoint` to run anything else.
- `register-clusters` refuses a seed without a numeric port (exit 1) instead of waiting for it
  forever.
- Logs are written once at startup with the effective configuration (secrets redacted), and
  `Reaper is shutting down` / `Reaper stopped` mark a SIGTERM shutdown, which finishes within
  30 s.

## Image

- Based on Red Hat UBI 10 micro (`registry.access.redhat.com/ubi10/ubi-micro:latest`) instead of
  `amazoncorretto:17-alpine`: no JVM and no package manager. The CA bundle sits at
  `/etc/pki/tls/certs/ca-bundle.crt`. Same variables, ports, user (1001:1001) and volume as the
  Java image.
- The zone database is built into the binary (the image has no `/usr/share/zoneinfo`).

## Cassandra storage

- `storageType: cassandra` (`REAPER_STORAGE_TYPE=cassandra`) works, in both modes.
- **Several instances** may share a keyspace with `datacenterAvailability` `ALL`, `LOCAL`, `EACH` and `SIDECAR`,
  as in Java: they share the repair runs, one starts the scheduled repairs, and the others take over
  the runs of one that died. Stop every Java Reaper on the keyspace before starting Go Reaper.
- **`SIDECAR`**: each instance reaches only the Cassandra node next to it, at `enforcedLocalNode` or
  127.0.0.1, and repairs what that node replicates. It registers the node's cluster at startup, and
  does not start when the node does not answer. As in Java, the other nodes' compactions come from
  what their instances store under the address each node gives: leave `enforcedLocalNode` out, or set
  it to that address.
- **Incremental repair in `SIDECAR`** (not subrange): each instance repairs its own node, once. In Java an
  instance may take another node's segment and repair its own node for it: the run ends `DONE` although some
  nodes were repaired twice and others not at all. A node whose Reaper is down keeps the run waiting.
- **Nodes that Reaper cannot reach** count as failed connections until they answer. Java counts a
  success before it sends anything, so in `LOCAL` and `EACH` it logs an error for each such node at
  every heartbeat (10 s). Go tries them every `percentRepairedCheckIntervalMinutes` (30 by default).
- **Incremental repair in `LOCAL`** (not subrange): as in Java, a run waits forever for the nodes that
  Reaper does not reach, whatever `nodes` and `datacenters` say. Use subrange incremental repair.
- An instance updates a segment only while it has the locks of the segment's nodes. Java checks so in
  its packages, not in its Docker image.
- A renewal of those locks that fails is tried again for as long as they hold. An instance that loses
  them, or can't reach the storage, cancels the repairs on the segment's coordinator, and the segment is
  repaired again. Unlike Java, an instance that runs alone finds such a segment without a restart.
- Go Reaper opens the keyspace of Java Reaper 4.2.6 to 5.2.1 (schema version 34) as it is, and Java
  Reaper can take it back. An empty keyspace is initialised. An older one is refused: start the
  latest Java Reaper on it first. The storage cluster needs Cassandra 4.0 or later.
- **To switch**, stop every Java instance, then start Go; the reverse goes back. The steps:
  [README](../README.md#switching-from-java-reaper). With k8ssandra-operator, changing only the image
  runs both for a while: [stop Java first](operator-dropin.md#switching-on-cassandra-storage).
- **TLS** to the storage cluster takes its stores from `JAVA_OPTS`
  ([configuration.md](configuration.md#cassandra-tls-java_opts)). The image of Java 5.3.0-SNAPSHOT fails to start with it.
- **Not supported**: JMX, snapshots, diagnostic events, Java and Go instances on one keyspace at the
  same time, keyspaces below schema version 34, and Cassandra before 4.0.
- As Java, Go Reaper waits for Cassandra: it tries 61 times, 10 s apart, then exits 1. It stops
  waiting on SIGTERM. A schema version it does not know, or TLS stores it cannot read, stop it at once.

## Configuration

Go Reaper reads Java's `cassandra-reaper.yml` (epic CFG): Dropwizard's `server` and `logging`
blocks and Reaper's own keys, bound and validated as Java binds them. A key Go does not support
stops the startup, naming its path, or is ignored with a warning; none is silently dropped. Both
modes go through the same reading of the file.

### File mode

See [configuration.md](configuration.md), "Commands and file mode".

- `reaper server <file>` runs the server from a Java `cassandra-reaper.yml`, and
  `reaper schema-migration <file>` migrates from it and exits 0.
- `REAPER_*` variables count only where the file references them through `${…}`.
- `reaper server` needs a file (exit 1, as Java fails without one); extra arguments after the
  file exit 1. Arguments after `cassandra-reaper` are ignored, as the image's `entrypoint.sh` ignores them.
- `clusterTimeoutInDays: 0` (or `~`) means 7 days, where Java uses a zero-day timeout.
- The directory of a file appender's log file must be creatable: Go refuses to start where Java
  starts and drops the appender's lines (the packaged sample's `/var/log/cassandra-reaper`).
- A file without `server.requestLog` logs every request to the console, as Java does;
  `requestLog: {appenders: []}` turns it off.
- `%d` without a zone, archive names and `timeZone: system` use the host's zone (`TZ`, else
  `/etc/localtime`), as Java's JVM does, in both modes: in the image, setting `TZ` now changes
  the log lines' zone, as in Java.
- Malformed YAML is reported with Go's YAML parser's text, not SnakeYAML's.
- Every connector of `applicationConnectors` and `adminConnectors` is served, each with its own
  `bindHost` and TLS settings. Two differences from Java's Jetty: a PKCS12 key store holding
  several keys is refused at startup (Java serves it; JKS stores with several keys are served,
  choosing the key as Jetty does), and there is no SNI host check, so with
  `disableSniHostCheck: false` Go serves a request whose Host the served certificate does not
  name, where Jetty answers 400.
- Java's 18 sample and test configurations read in Go as Java's `check` reads them; only
  the two that enable the Management API on Cassandra storage start in Go as shipped (the others: JMX,
  no storage directory): the table is in [configuration.md](configuration.md), "Java's sample files".
- Every key, its treatment (supported, warned or refused) and the full list of known
  differences from Java: [configuration.md](configuration.md).

### Docker mode

Docker mode reads the `REAPER_*` variables as the Java image does: it renders the image's
configuration template with them and reads the result as a configuration file. What changes for
a container that ran a previous Go build:

1. **Log lines.** They follow the image's pattern, `%-6level [%d] [%t] %logger{5} - %msg %n`
   (for example `INFO   [2026-12-26 10:37:28,272] [main] i.c.ReaperApplication - reaper 1.0`),
   instead of Go's `time=... level=... msg=...` lines; an error's text follows its line, as
   logback prints a stack trace. `REAPER_LOGGING_LOGGERS` now applies (it was warned and
   ignored), as do `REAPER_LOGGING_ROOT_LEVEL` and `REAPER_LOGGING_APPENDERS_CONSOLE_THRESHOLD`:
   to see a logger's DEBUG lines, lower the console threshold too, as with Java. Log parsers
   written for the previous Go lines need the Java pattern again. The date is printed in the
   container's zone, UTC unless `TZ` is set, as Java prints it.
2. **HTTPS.** With `REAPER_SERVER_TLS_ENABLE`, the application port negotiates what Java's Jetty
   does: the same protocols and the same TLS 1.2 cipher suites (the CBC suites crypto/tls offered
   are gone, Jetty's are served). Key and trust stores default to type JKS as in the image (PKCS12
   files are still read). A key store without a private key now starts and fails each handshake,
   as Java does, instead of failing at startup; a store error names the connector
   (`server.applicationConnectors.[0]: ...`).
3. **`JMX_ADDRESS_TRANSLATOR_*`.** Ignored with a warning (`... is set but ignored by Go Reaper
   (JMX is not supported)`), and never written into the configuration.
4. **Values read as Java reads them.** Where the previous Go build read a value differently from
   Java's image, Go now follows Java. Values that were refused and now start as in Java:
   booleans `yes`/`no`/`on`/`off`/`1`/`0`; enums in any case (`each`, `dc_parallel`,
   `datacenter_aware`); numbers Jackson coerces (`1.5` for an integer is `1`, `0x7` is `7`,
   `9000.0` is `9000`); durations of any size; unknown log levels (`VERBOSE` is INFO). Empty
   values bind as in Java: an empty number is 0, an empty boolean is false, an empty threshold
   is INFO, and an empty required value (`REAPER_REPAIR_PARALLELISM`, `REAPER_STORAGE_TYPE`, ...)
   fails with Java's message. `REAPER_REPAIR_RUN_THREADS` must now be an integer, as in Java (any
   value is still ignored). `REAPER_ENABLE_CROSS_ORIGIN=yes` enables CORS. A value that breaks
   the rendered configuration (`REAPER_ADMIN_BIND_HOST=::`, a password ending in `\`) is refused
   with the variables that cause it. One exception: with `REAPER_STORAGE_TYPE=sqlite` (any case),
   Go keeps `REAPER_MEMORY_STORAGE_DIRECTORY` (trimmed; the image default when unset), where the
   Java image ignores it.
5. **`REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT`.** It now applies. A pattern Go does not
   print as logback does (`%X`, `%highlight`, ...) is warned and replaced by the image's default
   pattern; Reaper still starts.
6. **Warnings.** A template key Go does not use is warned only when its variable is set to a
   value other than the image's default, and the warning names the variable
   (`REAPER_USE_ADDRESS_TRANSLATOR is set but ignored by Go Reaper (JMX is not supported)`). A default container logs no new
   warning.

Variable by variable, with the k8ssandra-operator's: [operator-dropin.md](operator-dropin.md).

## Metrics

- `/prometheusMetrics` stays on the admin port. Repair metrics (`RepairRunner`,
  `RepairScheduleService`, `SegmentRunner`, `RepairManager.repairDone.*`, the management
  connection metrics and `Heart.updatingNodeMetrics`) keep their names, types, labels and units.
- The `jvm_*` families are gone, as are the Dropwizard/Jetty/Jersey, logback, Apache HttpClient
  and executor families. Go runtime (`go_*`) and process (`process_*`) metrics replace them.
- Summaries now also carry `_sum`.
- A schedule gauge that cannot be read no longer fails the whole scrape; schedule gauges of a
  deleted schedule disappear; `unfulfilledRepairSchedule` uses a real one-year window.

The full list, with the reason for each change: [metrics.md](metrics.md).

## Web UI

- New UI: a Preact + htm app committed as plain source and
  embedded in the binary, with one vendored file and no node build. Same pages and API calls,
  hash routes (`#/clusters`, `#/repairs`, `#/schedules`), dark and light themes. The old page
  names (`repair.html`, `schedules.html`, ...) redirect to the new routes.
- Login and session fixes: the token is read from the `jwtToken` cookie, a 401 from any call
  clears it and sends the user to login once, keeping the route to come back to (only to a route
  of the UI, never to another site), and all redirects honour a URL prefix. With access control
  off the UI never shows login or sends an `Authorization` header.
- The session cookie is `SameSite=Strict`: following a link to Reaper from another site arrives
  without it and lands on the login page.
- The UI is served at `/webui/`; `GET /webui` (no trailing slash) redirects to the relative
  location `webui/`, so a URL prefix in front is kept (Java serves the page there, but its
  relative asset paths then miss).
- The Go server answers `GET /reaper/features` (new, Go only), kept for API compatibility: the
  bundled UI no longer calls it, and has no Snapshots or Live Diagnostic pages, no node stats tabs
  other than tokens and no JMX fields in the add-cluster form.
- `ETag` values differ from Java's (a SHA-256 prefix instead of murmur3), `Last-Modified` is the
  process start time, and a `POST` to a UI path gets the JSON 405 instead of Jetty's HTML page.
