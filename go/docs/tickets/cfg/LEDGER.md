# Ledger — epic CFG: Go Reaper reads `cassandra-reaper.yml`

The orchestration record for this epic. The orchestrator reads it at the start of every session
and updates it as tickets move. The tickets hold the scope; this ledger holds order, status,
shared names, decisions and notes that cross tickets.

- **Spec:** [`go/docs/specs/2026-12-22-yaml-config-file-design.md`](../../specs/2026-12-22-yaml-config-file-design.md), approved 2026-12-22.
- **Place in the larger effort:** project 1 of 3 toward Cassandra storage parity:
  1. this epic;
  2. Cassandra storage for a single instance (`apache/cassandra-gocql-driver/v2`);
  3. multiple instances.
- **Size:** 18 tickets, about 29.5 ideal days. The critical path is about 11.5 days (below).

## How tickets run

Inherited from [`../README.md`](../README.md) (conventions, definition of done) and
[the ticket automation design](../../specs/2026-12-14-ticket-automation-design.md), including
its "Lessons" sections. What differs for this epic:

- **Epic branch: `go-config-file`**, branched from `go`. A single pull request ([#1777](https://github.com/thelastpickle/cassandra-reaper/pull/1777), draft) goes from
  `go-config-file` into `go`, and the user merges it once the epic is done. Ticket branches are
  `cfg-NN-<short-name>`, branched from `go-config-file`, one ticket per branch. Each one is
  fast-forward merged into `go-config-file` once `make lint test build` passes locally, then
  pushed.
- **CI gate.** The `Go` and `Go quality` workflows run on the pull request, not on pushes to
  `go-config-file`, so open the PR (draft) before the first ticket merges. Wait for the PR's
  checks to be green on the pushed commit before the next ticket starts.
  - `Go e2e` does not run on pull requests: start it with
    `gh workflow run go-e2e.yml --ref go-config-file` for tickets that need it (CFG-18). CFG-04
    needs none: its image-equivalence job runs in `go.yml`, on pull requests.
  - CFG-04 adds the image-equivalence job to a workflow that also runs on pull requests.
- **Keeping up with `go`.** Merge `go` into `go-config-file` when `go` moves (never rebase the
  published branch), and record it in the batch report.
- **Commit prefix:** `go/config:` (or `go/logging:`, `go/api:` for tickets in those packages).
  Each message ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Java oracle.** Jackson, Dropwizard 5.0.2, logback and the image scripts are never ported
  from memory. Build the master jar (`mvn -pl src/server package -DskipTests`, Java 17). Capture
  each behavior with `check`, a small Java program, or the running server on ports 18080/18081.
  Commit the inputs and outputs as test data, and record the master commit they came from in the
  table below.
- **A test that disagrees with a Java capture is a finding.** Never change the expected value
  to match Go.
- **Per ticket, the orchestrator:**
  1. writes the plan with `superpowers:writing-plans`, saved under
     `go/docs/plans/YYYY-MM-DD-cfg-NN-<short-name>.md`;
  2. checks the plan against what has merged (the shared names below, and notes from earlier
     tickets);
  3. dispatches the implementing agent;
  4. re-runs `make lint test build` itself;
  5. writes any missing forward notes;
  6. merges into `go-config-file`, pushes, and waits for the PR's checks;
  7. updates this ledger in the same push (`go/docs:` commit).

## Status

Status values: `todo` · `planned` · `in progress` · `merged` (CI pending) · `done` (CI green) · `blocked`.

| ID | Title | Est. | Depends on | Batch | Status | Branch | Merge commit | Notes |
|---|---|---|---|---|---|---|---|---|
| [CFG-01](CFG-01-yaml-document.md) | YAML document layer with Jackson semantics | 1.5d | — | 1 | done | `cfg-01-yaml-document` | `cc80fd06` | adds `go.yaml.in/yaml/v3` v3.0.6; 439 captures |
| [CFG-02](CFG-02-substitution.md) | `${VAR}` substitution as Dropwizard does it | 1d | — | 1 | done | `cfg-02-substitution` | `ce97cec1` | 91 captures; adds `DecodeSource` |
| [CFG-03](CFG-03-image-template.md) | Render the image's config from `REAPER_*` | 2d | 01, 02 | 2 | done | `cfg-03-image-template` | `1fda6de2` | 59 captures (bash 5); image ships the template |
| [CFG-04](CFG-04-image-equivalence.md) | Prove the rendered config equals the Java image's | 1.5d | 03 | 3 | done | `cfg-04-image-equivalence` | `d014a4e4` | 69 live cases; job "Image equivalence (Go)"; no CFG-03 bug |
| [CFG-05](CFG-05-reaper-settings.md) | Reaper's own settings from the YAML tree | 2d | 01 | 1 | done | `cfg-05-reaper-settings` | `68a0e8c4` | starts `configuration.md`; 356 captures |
| [CFG-06](CFG-06-wire-new-settings.md) | Use the settings that used to be hard-coded | 1d | 05 | 2 | done | `cfg-06-wire-new-settings` | `f1df7899` | `clusterTimeoutInDays: 0` deviation (file mode) |
| [CFG-07](CFG-07-server-block.md) | The Dropwizard `server` block | 1.5d | 01 | 1 | done | `cfg-07-server-block` | `3e7ad8c4` | 170 captures; every 5.0.2 field classified |
| [CFG-08](CFG-08-connectors.md) | Serve every configured connector | 2d | 07 | 2 | done | `cfg-08-connectors` | `0afdb7f8` | removes `Server.App/Admin/TLS`; `GoTLSDefaults` keeps Docker TLS |
| [CFG-09](CFG-09-logger-names-engine.md) | Java logger names, part 1 | 1.5d | — | 1 | done | `cfg-09-logger-names-engine` | `25656080` | new `internal/logging`, `loggingtest` |
| [CFG-10](CFG-10-logger-names-edges.md) | Java logger names, part 2 | 1.5d | 09 | 2 | done | `cfg-10-logger-names-edges` | `32a0d2e1` | adds `logging.Named`, `loggingtest.Recorder`; guard covers the module |
| [CFG-11](CFG-11-logging-model.md) | Logging configuration and the routing handler | 2d | 01, 09 | 2 | done | `cfg-11-logging-model` | `5e830e5b` | about 180 captures; routing handler; file `@ValidationMethod`s ported early |
| [CFG-12](CFG-12-logformat.md) | logback `logFormat` patterns | 2d | 11 | 3 | done | `cfg-12-logformat` | `c2553848` | 384 captures × 2 zones; patterns checked at decode |
| [CFG-13](CFG-13-file-appender.md) | File appender with rotation | 2d | 11 | 3 | done | `cfg-13-file-appender` | `33d124b5` | 47 rotation captures; `Startup` returns the log closer |
| [CFG-14](CFG-14-request-log.md) | Request log | 1d | 08, 13 | 3 | done | `cfg-14-request-log` | `3eabdc76` | 13 server cases + 14 YAML captures; `external` now supported |
| [CFG-15](CFG-15-env-cutover.md) | Docker mode moves to the YAML pipeline | 2d | 03, 05, 07, 08, 10, 12 | 3 | done | `cfg-15-docker-yaml-pipeline` | `95e808b3` | Docker mode on `FromImage`; option A; **visible change**: Docker log format, TLS suites and option A; ~70 expectations now Java's |
| [CFG-16](CFG-16-file-mode.md) | `reaper server <file>`, `schema-migration <file>` | 1.5d | 06, 08, 13, 14, 15 | 4 | done | `cfg-16-file-mode` | `d8311a29` | file mode on; 15 CLI captures; host zone for `%d` (both modes) |
| [CFG-17](CFG-17-java-samples.md) | Every Java sample and test config loads as expected | 1d | 16 | 4 | done | `cfg-17-java-samples` | `219df4d8` | 18 files; read layer equals Java's `check` on all; refusals all have ledger reasons |
| [CFG-18](CFG-18-e2e-docs.md) | End-to-end behavior and documentation | 1.5d | 16, 17 | 4 | done | `cfg-18-e2e-docs` | `d664a490` | closes the epic; log-clock seam; smoke mounts a template; operator run-list check fixed |

## Batches

Five tickets per orchestrator session, run in the order listed. Each order respects the
dependencies above.

| Batch | Order | What it delivers |
|---|---|---|
| 1 | 01 → 02 → 09 → 05 → 07 | The building blocks: YAML layer, substitution, logger names in the engine, Reaper and server keys |
| 2 | 03 → 10 → 11 → 06 → 08 | Image template, logger names everywhere, logging routing, new settings used, several connectors |
| 3 | 12 → 13 → 04 → 14 → 15 | Log patterns, log files, the equivalence proof, request log, then the Docker-mode switch |
| 4 | 16 → 17 → 18 | File mode on, Java samples proven, end-to-end and docs |

**Critical path (about 11.5 days):** 01 / 09 → 11 → 12 → 15 → 16 → 17 → 18.

**Parallel tracks** (if more than one agent runs at once):

| Track | Tickets |
|---|---|
| Config | 01 → 05 → 06, with 02 → 03 → 04 |
| Server | 07 → 08 → 14 |
| Logging | 09 → 10, 11 → 12 and 13 |

They join at 15 and 16.

**Safe stopping points:**
- After batch 2, nothing user-visible has changed. Everything new is unused except CFG-06's
  settings, which keep Java's defaults, and CFG-08's connectors, which are equivalent in Docker
  mode.
- After CFG-15, Docker mode is fully on the new path.
- File mode exists only after CFG-16.

## Shared names

Fixed here so that tickets planned in different sessions agree. A plan that needs to change one
updates this table in the same commit and adds a forward note to every ticket that uses it.

| Name | Defined in | Used by |
|---|---|---|
| package `internal/config/yamldoc`: `Parse([]byte) (*Node, error)`, `Node` (path, kind, line), `PathError{Path string; Err error}` | 01 | 03, 04, 05, 07, 11, 15, 16 |
| `config.Substitute(src string, lookup func(string) (string, bool)) (string, error)`, `config.SubstitutionError{Name}`, `config.DecodeSource([]byte) string` | 02 | 04, 15, 16 |
| `config.ImageTemplatePath`, `config.RenderImageConfig(template []byte, env func(string) (string, bool)) ([]byte, error)` | 03 | 04, 15 |
| `config.FromYAML(root *yamldoc.Node) (*Config, []Warning, error)`; `decodeServer` and `decodeLogging` hooks `(d *decoder, n *yamldoc.Node, cfg *Config)`; `decoder` helpers `object`, `fail`, `warn`, `refuse`, `violate`, `*shape`; `ValidationError`, `Violation` | 05 | 07, 11, 14, 15, 16 |
| `Config.SegmentCount`, `RepairThreadCount`, `ClusterTimeoutInDays`, `RepairRunThreadCount` | 05 | 06 |
| `config.Connector`, `config.HTTPSConnector` (with `ExcludedProtocols`, `ExcludedCipherSuites`, `TLSVersions()`, `CipherSuites()`), `Server.ApplicationConnectors`, `Server.AdminConnectors`, `Server.ShutdownGracePeriod` | 07 | 08, 14 |
| `config.HTTPSConnector.GoTLSDefaults` (Docker mode's TLS, set by `Load` only; temporary); `api.Server.AppAddrs()`, `AdminAddrs()`; `tlsstore.Store.Aliases`. `Server.App`, `Admin`, `TLS`, `config.ServerTLS` and `ServerTLSPassword` are removed: `Load` fills the lists | 08 | 14, 15, 18 |
| package `internal/logging`: `LoggerAttr = "logger"`, `ThreadAttr = "thread"`, `For(name string) *slog.Logger`; test-only `loggingtest.Install`, `Capture`, `Checker`, `ServerErrorLog`; guard `guardedTrees`, `checkTree` | 09 | 10, 11, 12 |
| `logging.Named(base *slog.Logger, name string) *slog.Logger`; test-only `loggingtest.Recorder`, `Record`; guard `allowedRoots` (`file:func`) | 10 | 11, 14, 15 |
| `logging.Config`, `LoggerConfig`, `Appender`, `FileAppender`, `Formatter`, `Sink`, `NewHandler(cfg, stdout, stderr) (slog.Handler, io.Closer, error)` | 11 | 12, 13, 14, 15 |
| `logging.DefaultConfig()`, `DefaultLogFormat`, `LevelAll`, `LevelOff`, `ParseLevel`; `config.decodeAppender`, `javaTimeZone`, `Config.LoggingEnvLoggers` (env-only until 15) | 11 | 12, 13, 14, 15 |
| `logging.ParsePattern(pattern string, zone *time.Location) (Formatter, error)` | 12 | 14, 15 |
| `config.Startup(environ []string, logOut io.Writer) (*Config, *slog.Logger, *logging.RequestLog, io.Closer, error)` (CFG-14 added the request log, nil when none): the closer closes the log files of both, last (`cmd/reaper` defers it); file sinks are shared per file (`filepath.Clean(currentLogFilename)`, else the pattern) | 13, 14 | 15, 16 |
| `logging.NewHandlers(cfg Config, requestLog RequestLogConfig, stdout, stderr io.Writer) (slog.Handler, *RequestLog, io.Closer, error)` (one builder: shared sinks; `NewHandler` is it without a request log); `logging.RequestLogConfig{Type, TimeZone, Appenders}` (zero value: none), `RequestLogAccess`, `RequestLogClassic`, `RequestLogExternal`, `RequestLogger = "http.request"`; `Appender.DenyURIs` (uri filters); `AccessEvent`; `(*RequestLog).Log(ctx, AccessEvent)` (nil-safe); `config.Server.RequestLog`; `config.decodeAppenderOf(d, n, requestLog)` | 14 | 15, 16, 18 |
| `api.Options.RequestLog *logging.RequestLog` (both chains; times from `Options.Clock`); `auth.NoteUser(ctx) (context.Context, func() string)` (the user `RolesAllowed` authenticates, for the classic `%u`) | 14 | 16, 18 |
| `config.TemplateVarFor(path string) (string, bool)` | 15 | 16 |
| `config.StartupOptions{File, SystemZone, LogClock}` (CFG-18 added `LogClock func() time.Time`, test-only, nil: `time.Now`); `config.Startup(opts StartupOptions, environ []string, logOut io.Writer)` (replaces the CFG-13/14 signature); `config.FromFile(path string, env func(string) (string, bool)) (*Config, []Warning, error)`; `config.FileError{File, Err}`; `logging.NewHandlersIn(..., system *time.Location, clock func() time.Time)` (CFG-18 added `clock`, nil: `time.Now`); `yamldoc.ErrEmpty`, `yamldoc.IsUnrecognized` | 16, 18 | 17, 18 |
| `config.FromImage(lookup func(string) (string, bool)) (*Config, []Warning, error)` (Docker mode's entry: template, render, substitute, `FromYAML`, `Validate`; errors and warnings named after variables); `config.Load`, `LoggingEnvLoggers`, `GoTLSDefaults` removed | 15 | 16, 18 |

## Decisions

From the spec and the brainstorming conversation (2026-12-22). These are settled. Do not
reopen them in a plan.

| Decision | Who | Effect |
|---|---|---|
| Approach A: the YAML file is the single source; Docker mode renders the image template | user | 03, 15 |
| Implement everything a Java config commonly uses (connectors, HTTPS, bind hosts, log files, per-logger appenders, `logFormat`, users, request log) | user | 07, 08, 11–14 |
| Prometheus only. `metrics.reporters` is warned, never refused, in both modes (today's behavior) | user | 05 |
| `repairThreadCount` is a supported setting. `repairRunThreadCount` is required as in Java, and its value is ignored | user | 05, 06 |
| A file mounted at `/etc/cassandra-reaper/cassandra-reaper.yml` is the Docker-mode template, as in Java's image | Claude, in the approved spec | 03, 18 |
| Java's validation rules are ported, so Go and Java accept the same files | Claude, in the approved spec | 05, 07, 11, 13 |
| Docker log lines change to Java's format and per-logger levels (release note) | Claude, in the approved spec | 15 |
| JMX, sidecar, Cassandra storage, `httpClientConfiguration` (the spec said `httpClient`; corrected by CFG-05, see below): read, then refused where used, warned otherwise | Claude, in the approved spec | 05 |
| `server.type: simple`, context paths, appender types other than console and file, and a custom request-log format are refused | Claude, in the approved spec | 07, 11, 14 |
| `%t` prints the `thread` attribute, or `main` | Claude, settling the spec's builder item | 09, 12 |
| Logger names live in a new `internal/logging` package, which `config` imports | Claude, settling the spec's builder item | 09–15 |
| Ticket prefix `CFG`, directory `go/docs/tickets/cfg/` | Claude | all |
| The epic lands through one PR from `go-config-file` into `go` (2026-12-22) | user | all |

| Paths in messages use Jackson's form, `server.applicationConnectors.[0].port`, as Java's errors print them (2026-12-22) | Claude, from the CFG-01 captures | all |
| Deviations from Java accepted in CFG-01: an alias to an anchor that does not exist (`*nope`) is refused (Java reads the string `nope`); a null item in a string list reads as `""`; ISO and Dropwizard durations are capped at about 292 years (2026-12-22) | Claude, recorded for the user in the batch 1 report | 01 |
| Deviation in CFG-02: the cycle error drops Java's " of <text>", which can hold substituted secrets (the spec's anti-goal outranks byte parity of a message for a file Java also refuses) (2026-12-22) | Claude, recorded for the user in the batch 1 report | 02, 16 |
| The spec's `httpClient` row is `httpClientConfiguration`: Jackson names the key after the getter, and Java refuses `httpClient` as unknown. Go warns on `httpClientConfiguration` and refuses `httpClient`, as Java does (2026-12-23) | Claude, a key-name correction from the CFG-05 captures; the decision itself is unchanged | 05 |
| CFG-05 classifications under the spec's rule: a `health` block that is enabled (the default) is refused, since Java would serve `/health-check` and Go does not; `health.enabled: false` is warned; `admin.healthChecks.servletEnabled: false` is refused (Go always serves `/healthcheck`); admin thread-pool keys and `admin.tasks.printStackTraceOnError` are warned; `metrics.reportOnStop` is accepted (2026-12-23) | Claude, recorded for the user in the batch 1 report | 05 |
| Deviations accepted in CFG-05: `cassandra:` in any shape (ticket); a null `users` item becomes a nameless user, refused later (Java throws an NPE); a reporter's own `frequency` minimum is not checked (2026-12-23) | Claude, recorded for the user in the batch 1 report | 05 |
| CFG-07 TLS reading: Jetty treats protocol and cipher-suite entries as regular expressions, so Go resolves them over the names `crypto/tls` knows. It serves TLS 1.2 and 1.3 only, refusing by name any entry that reaches neither. RC4, 3DES, `TLS_DHE_*` and unknown suites are refused by name. Jetty's default exclusions apply when `excludedCipherSuites` is absent. Excluding only some TLS 1.3 suites is warned, since Go enables all three (2026-12-23) | Claude, recorded for the user in the batch 1 report | 07, 08 |
| CFG-07 classifications under the spec's rule. Refused: `uid`, `gid`, `user`, `group`, `umask`, `startsAsRoot`; a non-default `allowedMethods`; `inheritChannel: true`; `useProxyProtocol: true`; a `keyManagerPassword` that differs from the store password; `crlPath`; `enableCRLDP`/`enableOCSP: true`; `ocspResponderUrl`; `maxCertPathLength` other than -1; `validatePeers: true`; `endpointIdentificationAlgorithm`; an enabled external request log. Warned: the `gzip` block, metric and exception-mapper keys, `useForwardedHeaders`, the HTTP compliance modes, the header sizes, `nofile*`, JCE providers, `validateCerts: true`, `allowRenegotiation: true`. Accepted: context path `/`, `rootPath: /*` (2026-12-23) | Claude, recorded for the user in the batch 1 report | 07 |
| Deviations accepted in CFG-07: a null connector item and `shutdownGracePeriod: ~` are refused, where Java loads them and then throws an NPE at startup; `keyStoreType: ~` gets a different message (both refuse); request-log appender content is refused before it is checked (both refuse) (2026-12-23) | Claude, recorded for the user in the batch 1 report | 07, 14 |
| Deviation accepted in CFG-06 (per the ticket): `clusterTimeoutInDays: 0` keeps the facade's 7-day fallback, where Java uses a zero-day timeout. File mode only (2026-12-24) | Claude, recorded for the user in the batch 2 report | 06, 16 |
| Deviations accepted in CFG-08: a PKCS12 key store with several keys is refused (Docker mode already was); no SNI host check (as before); a passwordless PKCS12 trust store trusts nothing; IP SNI names with leading zeros; mixed RSA/EC key choice and HashMap-bucket ties approximate the JDK. Captures overrode the ticket: a `keyStoreType` that does not match the file is not an error, and a bad `certAlias` starts and fails each handshake, as in Java (2026-12-24) | Claude, recorded for the user in the batch 2 report | 08, 18 |
| Docker-mode HTTPS moves to Java's TLS resolution at CFG-15: `GoTLSDefaults` (CFG-08's bridge) is removed, so the image drops the four ECDHE `*_CBC_SHA` suites and adds two `*_CBC_SHA256`, as Java serves. A decided Docker-mode change for the release notes (2026-12-25) | user | 08, 15, 18 |
| Docker mode ignores `JMX_ADDRESS_TRANSLATOR_*` with the ignored-variable warning and never renders its blocks (the Docker-mode entry hides the names from `RenderImageConfig`, which stays a faithful port). Java's image fails to start whenever the type is set (abstract `AddressTranslator`); Go starts today and keeps starting. File mode still refuses a `jmxAddressTranslator` key, as Java does (2026-12-25) | user, on Claude's recommendation | 04, 15 |
| CFG-14 reverses CFG-07's refusal of an enabled `external` request log: the captures show Java writes the classic line in UTC, at INFO, on `org.eclipse.jetty.server.RequestLog`, through the logging block, and Go now does the same. Deviations accepted: a custom logback-access `logFormat`, a short zone ID, a null appender item, a `uri` filter on a `classic` appender and `uris: ~` are refused, where Java fails to start or writes nothing; `threshold` and a `classic` `logFormat` are warned (Java ignores them); lines are written synchronously; logback's status lines are not printed; the external line's thread is `main`. File mode only (2026-12-25) | Claude, recorded for the user in the batch 3 report | 07, 14, 16 |
| Docker mode, a `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT` that `logging.ParsePattern` refuses: warned (naming the variable, ignored-variable style) and the image default pattern is used, so the container keeps starting. File mode still refuses a `logFormat` it cannot print (2026-12-25) | user, option (b) | 12, 15 |
| Docker mode, "set but ignored" warnings from the rendered template (`jmxConnectionTimeoutInSeconds`, `useAddressTranslator`, `jmxPorts`, `repairRunThreadCount`, `metrics.*`): logged only when the environment sets the variable the path comes from, named after that variable, and not at all when `IgnoredVarWarnings` already names it. A default operator start logs no new WARN line (2026-12-26) | Claude (option (a), recommended; the user said to keep going without choosing), recorded for the user in the batch 3 report | 04, 15 |
| Docker mode follows Java's image everywhere at CFG-15 (option A): today's `Load` disagreed with Java in about 70 test cases (all captured with the master jar's `Capture.java`, 2026-12-26). Values Go refused now load as Java reads them (YAML 1.1 booleans, fuzzy enums, `1.5` → 1, `0x7` → 7, unknown log levels); an empty variable gives Java's 0/false/null, not the image default; values that make the rendered YAML invalid, TLS without a key store, an empty `REAPER_AUTH_ENABLED`/`REAPER_AUTO_SCHEDULING_ENABLED`/`REAPER_LOGGING_ROOT_LEVEL`/`REAPER_LOGGING_LOGGERS` and storage `Memory` now refuse startup, as in Java; the read-only user goes through the script's `echo`. Exception: the Go-only `REAPER_STORAGE_TYPE=sqlite` (any case) keeps `REAPER_MEMORY_STORAGE_DIRECTORY`. All in the release notes (2026-12-26) | user | 15, 16, 18 |
| Under option A, CFG-15 also refuses a non-integer `REAPER_REPAIR_RUN_THREADS` (`x`: Java's "Incorrect type of value at: repairRunThreadCount"), reversing the concurrency-caps wording (2026-12-15) that any value is accepted and ignored; an integer is still ignored. Not in the comparison shown to the user (2026-12-26) | Claude (CFG-15 agent), recorded for the user in the batch 3 report | 15 |
| The JVM's default zone for `%d` without a zone, archive names and `timeZone: system` is the host's (`TZ`, else `/etc/localtime`), read before `startup` forces `time.Local` to UTC, in both modes. In the image (`TZ` unset) it stays UTC; a container with `TZ` set now prints that zone, as Java's does (2026-12-26) | Claude (CFG-16 plan, settling the CFG-13/15 open question), recorded for the user in the batch 4 report | 13, 15, 16 |
| CFG-16 command line: `server` without a file and a second file argument exit 1 (Java's captures: Dropwizard's NPE and argparse's `unrecognized arguments`), not the ticket's 2; an empty or comment-only file is refused with Dropwizard's `Configuration at <file> must not be empty`; arguments after `cassandra-reaper` are ignored, as `entrypoint.sh` ignores them (the agent's exit 2 reverted by the orchestrator: Docker-mode anti-goal) (2026-12-26) | Claude, from the captures | 16 |
| CFG-16 deviations accepted: malformed YAML is reported with Go's parser text under Dropwizard's header; no "Did you mean" list, exception class or stack trace; file-mode messages replace each whole-word occurrence of a value that came from `${…}` with `${NAME}` (spec anti-goal: no substituted values), which can also hide an equal word (2026-12-26) | Claude (CFG-16 agent), recorded for the user in the batch 4 report | 16 |

New decisions go here, dated, with who made them.

## Stop conditions

The orchestrator stops the batch and asks the user when:
- a change would alter Docker-mode behavior beyond the decided logging change (spec anti-goal);
- a Java capture contradicts the spec or a decision above;
- a ticket would add a dependency other than `go.yaml.in/yaml/v3`;
- a setting turns up that fits none of the classification rules;
- CI stays red after one fix attempt on the ticket branch.

## Java sources synced

Copies of Java files embedded or used as test data, with the master commit they came from.
Re-check them whenever `master` is merged.

| File in `go/` | Java source | Master commit | Ticket |
|---|---|---|---|
| `internal/config/yamldoc/testdata/jackson/*.out` | `Capture.java` run on the master jar (Jackson, SnakeYAML, Dropwizard 5.0.2 as `ReaperApplication` configures them) | `86623305` | CFG-01 |
| `internal/config/testdata/substitution/*.out` | `Substitute.java` run on the master jar (commons-text 1.15.0, Dropwizard 5.0.2 source providers), JDK 17 on macOS | `86623305` | CFG-02 |
| `internal/config/testdata/yaml/*.out` | CFG-01's `Capture.java` (extended: `x()` method probes, a list index past the end reads null) on the master jar | `86623305` | CFG-05 |
| `internal/config/testdata/yaml/server-*.out` | `Capture.java` (extended: `@class` probe) on the master jar; `bindHost: ''` checked against a real Jetty `ServerConnector` | `86623305` | CFG-07 |
| `internal/logging/testdata/logback/*` | `Capture.java` run on the master jar (logback 1.5.34 under `DropwizardLayout`), JDK 17, system zones UTC and Europe/Paris | `86623305` | CFG-12 |
| `internal/logging/testdata/rolling/*.tree` (and `sample-logging.yml`, the packaged sample's `logging` block) | `Rolling.java` run on the master jar (Dropwizard 5.0.2 `FileAppenderFactory`, logback-core 1.5.34), JDK 17 on macOS; `src/packaging/resource/cassandra-reaper.yaml` | `86623305` | CFG-13 |
| `internal/config/testdata/yaml/logging-logger-appender-file-*.out` | CFG-01's `Capture.java` (`logging@configure`) on the master jar | `86623305` | CFG-13 |
| `internal/api/testdata/requestlog/*` (`run.sh`, `requests.sh`, `requests-head.sh`, per-case `.yaml`, `.log`, `.err`, `file.file`) | the master jar run as a server (Dropwizard 5.0.2, logback-access 2.0.12, Jetty 12.1.10), memory storage, JDK 17 on macOS, English locale | `86623305` | CFG-14 |
| `internal/config/testdata/yaml/server-rl-{filter-*,classic-filter,classic-logformat,classic-timezone-*,threshold,timezone-pst,file-invalid,null-item,external-appenders}.out` | CFG-01's `Capture.java` on the master jar | `86623305` | CFG-14 |
| `internal/config/image/cassandra-reaper.yml` (embedded, one source comment added) | `src/server/src/main/docker/cassandra-reaper.yml` | `86623305` | CFG-03 |
| `internal/config/testdata/java-image/*` (Dockerfile, template, entrypoint and configure scripts, byte-identical) and `testdata/image/*.out` | `src/server/src/main/docker/*`, run by `render.sh` in `bash:5` (bash 5.3, busybox sh and sed) | `86623305` | CFG-03 |
| `internal/config/testdata/image/{matrix_*,operator_*}.out`; `bash:5` pinned as `imagetest.Image` (`bash@sha256:86e6fc84…66fd1`, bash 5.3.20); checked live on every PR by `make image-equivalence` | the same scripts, rechecked byte-identical (`cmp`) | `86623305` | CFG-04 |
| `internal/config/yamldoc/testdata/jackson/dq_col0_*` | CFG-01's `Capture.java` on the master jar (a double-quoted value continued at column 0) | `86623305` | CFG-04 |
| `internal/config/testdata/java-samples/{packaging,test}/*.yaml` (byte copies, 18) and `*.check` | `src/packaging/resource/*.yaml`, `src/server/src/test/resources/*.yaml`; `check` on the master jar by `capture.sh` (Dropwizard 5.0.2, JDK 17 on macOS, fixed environment in its README) | `86623305` | CFG-17 |

## Forward notes

Findings that change a later ticket also go into that ticket as a "Note from CFG-NN" section.
This list is the index.

| From | To | Note |
|---|---|---|
| CFG-01 | 03, 15 | Aliases and `<<` are not resolved (as in Java); first document only; YAML 1.1 words; Jackson's path form |
| CFG-01 | 05, 07, 11 | Paths are `a.[0].b`; null is not always absent (primitive setters); enums are case-insensitive; first error in document order |
| CFG-01 | 07, 11 | Polymorphic `type` errors at the item's path; Dropwizard durations and sizes must be text |
| CFG-02 | 03, 04, 15, 16 | An empty variable never takes its default; the second pass substitutes values again; substitution runs in comments; read files with `DecodeSource`, then `Substitute`; error texts |
| CFG-09 | 10 | Widen `guardedTrees`; `TestMain` with `loggingtest.Install`; net/http and stdlib `log` lines have no name; add `log.Print*` to the guard |
| CFG-09 | 11, 12 | `logger` is a top-level `WithAttrs` attribute; `ThreadAttr` is reserved and unset |
| CFG-10 | 11 | One `logger` per record; Go-only names; `config.NewLogger` is the guard's only production root (`allowedRoots`): update it when replacing `NewLogger` |
| CFG-10 | 14 | `http.request` already names the Go-only "HTTP request" debug line |
| CFG-05 | 06 | Defaults and null rules of the four new fields; wire `RepairThreadCount` and `AutoScheduling.SubrangeIncrementalRepair` |
| CFG-05 | 07, 11 | Hook signatures, decoder helpers, two path forms, error order, fuzzy enums, console threshold ALL |
| CFG-05 | 15, 16 | `Warning` format, refusals as `*StartupError` at a path, `ValidationError` without the header |
| CFG-07 | 08 | `Load` leaves the new fields empty; port 0, empty lists, `''` binds loopback; clashes found at bind time; use `TLSVersions()`/`CipherSuites()` |
| CFG-07 | 14 | Refusals to replace; Java logs requests to the console when `requestLog` is absent; the factory types |
| CFG-01 | 11 | `loggers` values are a level or an object; `Level()` rules (`off`, `on`, unknown is INFO) |
| CFG-06 | 16 | `clusterTimeoutInDays: 0` (or `~`) means 7 days in Go, a zero-day timeout in Java: list it in the file-mode release notes |
| CFG-03 | 04 | The java-image directory, `render.sh` and the capture tool exist; `/bin/bash` link; refined rules; seven unloadable captures; multi-line quoted values unverified against Jackson |
| CFG-03 | 15 | `LoadImageTemplate` + `ImageEnv(os.LookupEnv)`; TLS enable is any non-empty value; `JMX_ADDRESS_TRANSLATOR_*` ignored with a warning, not rendered (user decision 2026-12-25) (Docker-mode change); exact storage `case`; unquoted values |
| CFG-08 | 14 | One `http.Server` per list serves every connector of it; the handler chain is built once in `api.New`: the request log hooks into `loggingMiddleware` there |
| CFG-08 | 15 | `GoTLSDefaults` and the suites in `internal/api/testdata/connectors/docker-tls-suites.txt`: the user decides before CFG-15 whether Docker moves to Java's suites |
| CFG-08 | 18 | e2e cases for several connectors and HTTPS from a file; the captures in `internal/api/testdata/connectors` |
| CFG-12 | 13 | Build file appenders' formatters through `b.format` |
| CFG-12 | 14 | Request-log appenders use logback-access patterns: skip `decodeAppender`'s `ParsePattern` check for them |
| CFG-12 | 15 | New console bytes; `[%d]` prints the container's zone (zone data or `time/tzdata`); drop `textFormatter`; a `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT` with a refused word would stop a container that starts today (user decision needed) |
| CFG-13 | 14 | `builder.fileSink` shares one sink per file (key, equal settings); request-log file appenders reuse it and the rotation captures |
| CFG-13 | 15 | `Startup` returns the closer; `cmd/reaper` defers `closeLogs` |
| CFG-13 | 16 | The closer; the packaged sample's `/var/log/cassandra-reaper` must be creatable (Go refuses to start, Java drops the lines); archives' `%d` is UTC because `startup` sets `time.Local` first; deviations in `configuration.md` |
| CFG-13 | 18 | e2e case for log files; the rolling captures |
| CFG-04 | 15 | The equivalence covers `RenderImageConfig`, not the hiding of `JMX_ADDRESS_TRANSLATOR_*`; reuse the operator and matrix cases; three new JMX "set but ignored" warnings in Docker mode whenever HTTP management is on (the operator's case): settle in the plan or ask |
| CFG-04 | 18 | The job is in `go.yml` and the README; `imagetest` runs the Java scripts |
| CFG-14 | 15 | `Startup` returns the request log; Docker mode keeps none (`appenders: []`, `TestRenderImageConfig_noRequestLog`); `http.request` non-additive only with a request log |
| CFG-14 | 16 | Release note: an absent `requestLog` logs every request to the console, as Java; refusals and deviations in `configuration.md`; a `runServer` test of a request-log file appender |
| CFG-14 | 18 | e2e check of the access line; two API answers that differ outside the request log (`/healthcheck` timestamps' zone, `/x/../ping` 307) |
| CFG-15 | 16 | `FromImage` and rule-2 error naming as the model for file errors; `TemplateVarFor` needs `[` → `.[` for violation paths; `time.Local` is UTC so `[%d]` prints UTC where Java prints the JVM zone (open question for file mode outside a container); `time/tzdata` embedded |
| CFG-16 | 17 | `FromFile`/`FileError`; substitution in comments (the packaged sample needs `REAPER_READ_USER*`); refusal reasons (no `persistenceStoragePath`, JMX); substituted values hidden in messages |
| CFG-16 | 18 | `configFile`, `startServerFile`, `runBinary`, `freePort` helpers; exit codes; system zone decided; docs left to finish |
| CFG-17 | 18 | `configuration.md` "Java's sample files"; Java's `check` writes log files, Go's read none; a packaged-sample e2e needs the four `REAPER_*` variables |
| CFG-15 | 18 | Docker-mode e2e checks: Java log format (both formats read by `e2e/logcheck.go`), TLS suites (`jetty-default`), the option A changes worth a case |

## Batch reports

One entry per finished batch: date, tickets done, judgment calls made by agents, follow-ups.

### Batch 1 (2026-12-22 to 2026-12-23): CFG-01, 02, 09, 05, 07

**Done:** all five tickets, merged into `go-config-file` and green on PR #1777. `go` did not move
during the batch, so no merge from `go` was needed. Java oracle: master `86623305`, built in a
scratch worktree (`mvn -pl src/server package -DskipTests -Denforcer.skip=true`: without
`-Denforcer.skip`, `-pl` fails the reactor-convergence rule).

**For the user to review** (all recorded in "Decisions" above):
- **Deviations from Java:**
  - CFG-01: an alias to a missing anchor is refused; a null string-list item reads as `""`;
    durations are capped at about 292 years.
  - CFG-02: the cycle error drops the substituted text (spec anti-goal).
  - CFG-05: `cassandra:` is accepted in any shape; a null user is refused at startup.
  - CFG-07: a null connector item and `shutdownGracePeriod: ~` are refused where Java crashes
    later.
- **Spec correction:** `httpClient` is `httpClientConfiguration` (CFG-05).
- **Classifications of keys the spec does not name:** `admin`, `health` (CFG-05) and about 40
  `server` fields (CFG-07).
- **TLS:** Jetty's regex reading of protocol and cipher-suite lists (CFG-07).
- **Bind address:** `bindHost: ''` binds loopback, as Jetty does.

**Judgment calls by agents, not decisions:**
- **CFG-01:** paths in Jackson's `a.[0].b` form; aliases and `<<` are not resolved (as in Java);
  only the first document is read; YAML 1.1 booleans and octal; a tab check that ports
  SnakeYAML's refusals heuristically, checked against 26 captures.
- **CFG-02:** `DecodeSource` ports JDK 17's UTF-8 decoding (malformed bytes split as Java splits
  them).
- **CFG-09:**
  - Logger names follow the `LOG` a Java method really uses (`clearSnapshot` uses `SnapshotProxy`).
  - `loggingtest.ServerErrorLog` names the stdlib `log` lines of test TLS servers.
  - No site needed the package-name fallback.
- **CFG-05:** fuzzy enum reading (Dropwizard's); the default console threshold is ALL; added
  `AutoScheduling.SubrangeIncrementalRepair`.

**Fixes outside tickets:**
- `a46683da`: a flaky race in `cmd/reaper`'s register test, older than this batch. A connection
  goroutine of a bare `http.Serve` outlived the test and read `time.Local` while the next test
  switched it to UTC. Found by Race repetition with shuffle seed 1797972718529125662.
- CFG-05's mutation job failed once on a sum.golang.org `GOAWAY` while installing gremlins, and
  passed on re-run.

**Follow-ups:**
- The mutation job for `internal/config` now includes `yamldoc` (gremlins walks subpackages), so a
  full run is slower.
- Agents' final reviews were self-reviews, since they cannot spawn reviewers.
- Captures were made on JDK 17 on macOS. Non-ASCII environment values may decode differently on
  Linux (unverified; CFG-04 runs the image scripts in CI).
- An ignored `.superpowers/sdd/` workspace is left in the working tree, for the user to delete.

### Batch 2 (2026-12-24): CFG-03, 10, 11, 06, 08

**Done:** all five tickets, merged into `go-config-file` and green on PR #1777. `go` did not move
during the batch, so nothing was merged from `go`. Java oracle: master `86623305`, built in a
scratch worktree (`mvn -pl src/server package -DskipTests -Denforcer.skip=true`).

**For the user to decide:**
- **Docker HTTPS cipher suites, before CFG-15.** CFG-08 keeps Docker mode's TLS exactly as it was,
  through `HTTPSConnector.GoTLSDefaults`. Once CFG-15 moves Docker mode onto the YAML path, the
  https connector would follow Jetty's defaults. That drops `TLS_ECDHE_{ECDSA,RSA}_WITH_AES_{128,256}_CBC_SHA`
  and adds `TLS_ECDHE_{ECDSA,RSA}_WITH_AES_128_CBC_SHA256`
  (`go/internal/api/testdata/connectors/docker-tls-suites.txt`). Keep Go's suites, or move to
  Java's?
- **`JMX_ADDRESS_TRANSLATOR_*` in Docker mode, before CFG-15** (found by CFG-03). Go ignores these
  variables today. Once the template is rendered, a non-empty type writes `jmxAddressTranslator:`,
  which both Java and `FromYAML` refuse. A container that starts today would then refuse to start.
  This is a stop condition for CFG-15.

**For the user to review** (all recorded in "Decisions"):
- **Deviations from Java:**
  - CFG-06: `clusterTimeoutInDays: 0` keeps the 7-day fallback (file mode only).
  - CFG-08: a PKCS12 key store with several keys is refused (Docker mode already was). There is
    still no SNI host check. A PKCS12 trust store with no password trusts nothing. Mixed RSA/EC
    key selection only approximates the JDK.
  - CFG-11: Java fails some logger objects late, at startup; Go refuses them at their path instead.
    `messageRate`, a non-empty `filterFactories`, `type: external` and syslog/tcp/udp appenders are
    refused. Short zone IDs (`PST`) are held as their target zone.
- **Captures that overrode ticket text:**
  - CFG-08: a `keyStoreType` that doesn't match the file is not an error in Java. A bad `certAlias`
    or a store with no key starts, and then every handshake fails.
  - CFG-11: Dropwizard's default `logFormat` uses `%dwTimeZone`. The file appender's
    `@ValidationMethod`s were ported now, not in CFG-13.
- **Docker-visible, within decided changes:**
  - Every log line now carries `logger=<Java class>` (CFG-10, continuing CFG-09).
  - The "Effective configuration" line prints the connector lists instead of `App/Admin/TLS`, with
    passwords redacted (CFG-08).

**Judgment calls by agents:**
- **CFG-03:** `render.sh` links `/bin/bash` in `bash:5`. Seven captures don't load as YAML, in Java
  as in Go (values pasted unquoted); they are listed in the test.
- **CFG-10:**
  - New helpers `logging.Named` and `loggingtest.Recorder`.
  - Go-only lines got names: `http.request`, Jetty's `Server` and `AbstractConnector`, and
    `ReaperDbMigrationCommand` for "Schema migration failed".
  - `ReaperResource`'s line is `NodeStatsResource`.
  - The guard's `allowedRoots` lists `internal/logging`'s own functions.
- **CFG-11:**
  - `includeCallerData`, `bufferSize`, `immediateFlush` and the async keys are warned.
  - An empty `logFormat` means the default format.
  - `ROOT` under `loggers` is the root logger.
  - One sink per console writer.
- **CFG-06:** a configured thread count does not create a new repair unit. Java matches units
  without it, so an existing unit is reused. `enginetest.TestConfig.SegmentCount` is 200, as in
  Java's test config.
- **CFG-08:**
  - Without `certAlias`, the key is the first in the JDK's HashMap order.
  - SNI selection follows Jetty 12.1.10's rules.
  - Server, `Load` and field removal went in one commit, so `cmd/reaper` never builds red.

**Fixes outside tickets:**
- **`b51176ac`:** a `time.Local` race in `internal/api` tests (Race repetition, shuffle
  1798115659257168573). `utcLocal` wrote the zone while an earlier test's connection goroutine read
  it. `TestMain` now sets UTC once.
- **`4aa60d2d`:** the root `.gitignore`'s `*.log` kept CFG-10's and CFG-11's captured logs out of
  git, so CI could not find them. `testdata` logs are tracked now. One test table was made
  gofmt-stable: local Go is 1.27, CI is 1.26.12, and their gofmt differs.
- **Flake, re-run once:** `TestRepairRunner_testTooManyPendingCompactions` timed out waiting for
  PAUSED (shuffle 1798117513596484451). It also failed on `go` on 2026-12-22, before this epic, and
  passed locally with the same seed.

**Follow-ups:**
- **Pause flake:** look into whether the pause is really lost (a retry writing RUNNING over
  PAUSED) or just slow under CI load. That would be an engine bug, outside this epic.
- **Operator drop-in browser check:** in CFG-08's local run, "repair run list shows the
  dropin_check_go entry" failed because the finished run sat in the collapsed "Done" section.
  Neither the UI nor `e2e/` changed. Not re-run on the base commit; check before CFG-18.
- **Toolchains:** agents now run `GOTOOLCHAIN=go1.26.12 go fmt ./...` and check
  `git status --ignored` before committing.
- Agents' final reviews were self-reviews.
- **Cleanup:** the scratch worktree `/private/tmp/claude-501/s/742683860893/scratchpad/master` (from
  `git worktree add`) can be removed with `git worktree remove`.

### Batch 3 (2026-12-25 to 2026-12-26): CFG-12, 13, 04, 14, 15

**Done:** all five tickets, merged into `go-config-file` and green on PR #1777 (`Go`, `Go quality`,
and the new "Image equivalence (Go)" job). `go` did not move during the batch. Java oracle: master
`86623305` (unchanged on `origin/master`), the same scratch build as batch 2.

**Decisions taken in the batch** (all in "Decisions"):
- **User:**
  - Option (b): in Docker mode, a refused `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT` is warned
    about and replaced by the image default pattern.
  - **Option A: Docker mode follows Java's image everywhere.** Before CFG-15, the orchestrator ran
    every `TestLoad_*` case and every image test environment through `Load` and through the new
    pipeline. They disagreed in about 70 cases. The master jar agreed with the new pipeline in
    every case checked. The one exception kept is the Go-only `REAPER_STORAGE_TYPE=sqlite`.
- **Claude, for you to confirm or overturn:**
  - Option (a): a "set but ignored" warning from the template is logged only when the
    environment sets its variable to something other than the Dockerfile default. A default
    operator start logs no new WARN line. You said to keep going without choosing between (a)
    and (b).
  - CFG-14 reverses CFG-07: an enabled `external` request log is now supported. The captures show
    it is the classic line in UTC, logged at INFO through the logging block.
  - **CFG-15 refuses a non-integer `REAPER_REPAIR_RUN_THREADS`** (`x`), as Java does. This reverses
    the 2026-12-15 concurrency-caps wording that any value is accepted. It was not in the
    comparison shown to you. A container with a junk value would now exit 1.

**For the user to review:**
- **Docker-visible changes for the release notes** (written in `release-notes.md`,
  "Configuration (Docker mode)"):
  - log lines in the image pattern, and `REAPER_LOGGING_LOGGERS` applies;
  - Java's TLS suites;
  - `JMX_ADDRESS_TRANSLATOR_*` ignored;
  - option A's list: values Go refused that now load, empty variables giving 0/false, containers
    that now refuse to start as Java's do, and the read-only user going through `echo`.
- **Deviations from Java** (file mode unless noted):
  - **CFG-12 (log patterns):**
    - Go refuses at decode time patterns Java warns about or falls back from.
    - `%t` is always `main`.
    - Exceptions print as the error's text, not a stack trace.
    - `%dwTimeZone` prints `Local`, and short zone IDs print their target zone.
  - **CFG-13 (file appender):**
    - the 60 s rollover gate and the 21-archive cap follow logback;
    - `.xz` archives are written as `.gz`, with a warning;
    - Go refuses settings where logback silently drops lines;
    - the size check runs on every write.
  - **CFG-14 (request log):**
    - refused where Java fails to start or writes nothing: a custom logback-access
      `logFormat`, short zone IDs, a null appender item, a `uri` filter on a `classic`
      appender, `uris: ~`;
    - warned where Java ignores them: `threshold`, a `classic` `logFormat`;
    - lines are written synchronously;
    - the external line's thread is `main`.
- **Captures that overrode plan text:**
  - CFG-14: `classic` lines are not wrapped by the appender's layout. `%u`, `%t` and `%b` differ
    between the two formats as captured. `uri` filters sit on each appender.
  - CFG-15: an unknown root level reads as INFO, not DEBUG.
  - CFG-04: CFG-03's renderer had no bugs, so `RenderImageConfig` equals the scripts for all 69
    cases.

**Judgment calls by agents:**
- **CFG-13:** `Startup` returns the log closer, and `cmd/reaper` defers it.
- **CFG-04:** the scripts run in a pinned `bash` image. A new CI job runs `make image-equivalence`
  (about 33 s).
- **CFG-14:**
  - `NewHandlers` builds the logger and the request log together, sharing file sinks.
  - `http.request` stops being additive only when a request log is on.
  - `Appender` gained `DenyURIs`.
  - HEAD counts 0 bytes on the whole application chain. The web UI's assets were not captured.
- **CFG-15:**
  - `TemplateVarFor` maps a template branch variable (`REAPER_SERVER_TLS_ENABLE`) from the
    connector's `type`.
  - A render error names every variable whose removal alone fixes it, never a value.
  - "keyStorePath should not be null" has no path, so it can't name a variable.
  - `flow.go` was deleted.
  - `time/tzdata` is embedded (about 450 KB): the UBI micro image has no zone data.
  - The e2e log checks read both formats.

**Follow-ups:**
- **CFG-16 open question:** startup sets `time.Local = UTC`, so archive names and `[%d]` print in
  UTC, where Java uses the JVM's zone. It matters for file mode outside a container.
- **For CFG-18:**
  - **API differences found by CFG-14** (they don't involve the request log): `GET /x/../ping` is
    a 307 redirect in Go, where Jetty answers 404. `/healthcheck` timestamps print in the JVM's
    zone in Java, `Z` in Go.
- **Operator drop-in browser check:** the run-list check failed again in CFG-15's run, as in
  CFG-08's, while every REST check passed. Look at it before CFG-18.
- **The ledger's "How tickets run" wording:** it says to start `go-e2e.yml` for CFG-04, which is
  not needed (CFG-04 added its own job).
- **Agents' final reviews were self-reviews** (no subagent tool).
- **Cleanup:**
  - the scratch worktree `/private/tmp/claude-501/s/742683860893/scratchpad/master` (`git worktree remove`);
  - the `.superpowers/` workspace, if any is left.

### Batch 4 (2026-12-26 to 2026-12-27): CFG-16, 17, 18 (the epic is complete)

**Done:** all three tickets, merged into `go-config-file` and green on PR #1777 (`Go`, `Go quality`),
plus `Go e2e` started by hand on the CFG-18 merge (green). `go` did not move. Java oracle: master
`86623305`, the same scratch build as batches 2 and 3.

**For the user to confirm or overturn** (all in "Decisions"):
- **System zone, both modes (CFG-16 plan):** `%d` without a zone, archive names and
  `timeZone: system` use the host's zone, as Java's JVM does. Unchanged in the image unless `TZ`
  is set; a container with `TZ` now logs in that zone, as Java's does.
- **Command line (captures):** `reaper server` without a file and a second file argument exit 1,
  as Java does (the ticket said 2); an empty file is refused with Dropwizard's text. The CFG-16
  agent made `cassandra-reaper x` exit 2; the orchestrator reverted it to ignoring `x`, as
  `entrypoint.sh` does (Docker-mode anti-goal).
- **Secrets in file-mode messages (CFG-16 agent):** any whole-word occurrence of a value that
  came from `${…}` is shown as `${NAME}` in errors and warnings, which can also hide an equal word.

**For the user to review:**
- **Java's own samples (CFG-17):** Go's read gives Java's `check` outcome for all 18 files. Two are
  refused by Java itself: the packaged `cassandra-reaper-cassandra.yaml`
  (`accessControl.jwt.tokenExpirationTime` is unknown to Java) and the test file
  `reaper-cassandra-sidecar3-at.yaml` (`ccassandra`). Both look like Java bugs, outside this epic.
  Every other sample is refused at startup by Go for a ledger reason (JMX, no
  `persistenceStoragePath`, Cassandra storage, EACH/SIDECAR). The packaged samples need
  `REAPER_READ_USER*` set because substitution runs in comments, in Java too.
- **Deviations (CFG-16):** Go's YAML parser text for malformed files; no "Did you mean" list,
  exception class or stack trace.
- **Docs to read before the PR leaves draft:** `configuration.md` ("Commands and file mode",
  "Known differences from Java", "`%t` prints `main`", "Java's sample files"), the README's
  "Running with a config file", and the "Configuration" section of `release-notes.md`.

**Judgment calls by agents:**
- **CFG-16:** Dropwizard's texts for an unknown key and an empty file (`yamldoc.IsUnrecognized`,
  `ErrEmpty`); `timeZone: system` follows the host zone; `/ping` is 204 in tests.
- **CFG-17:** the validation column lists every refusal (each refused setting patched to reach
  the next); reasons keyed by refusal path; captures normalized; Java's `check` wrote
  `/tmp/log/reaper.log` during capture, removed.
- **CFG-18:** a separate `appDeps.logClock` (a fake `service.Clock` would move storage and JWT
  time too); the rotation test names archives in UTC; `certAlias` proven with Java's
  wrong-alias case; the doc test requires each key's strongest treatment; "Known differences"
  also lists CFG-12/13 deviations.

**Follow-ups closed:**
- **Operator drop-in browser check:** the run list starts with "Done" collapsed. The check now
  opens it; `make operator-dropin` passed 31/31 checks locally (Java, upgrade, Go).
- **Ledger wording:** CFG-04 needs no `go-e2e.yml` run (fixed in "How tickets run").
- **Docs gaps** found by the new doc test: `gzip`, `httpManagement`, `accessControl.jwt`,
  `accessControl.users`, `jmxAddressTranslator`.

**Follow-ups left:**
- Agents' final reviews were self-reviews (no subagent tool).
- **Cleanup:** the scratch worktree `/private/tmp/claude-501/s/742683860893/scratchpad/master`
  (`git worktree remove`); the ignored `.superpowers/` workspace; local images
  `cassandra-reaper:dev-go` and `cassandra-reaper:dropin-go`.
- The epic PR #1777 is still a draft: the user merges it into `go`.

