# CFG-15: Docker mode moves to the YAML pipeline

**Estimate:** 2d · **Depends on:** CFG-03, CFG-05, CFG-07, CFG-08, CFG-10, CFG-12 · **Spec:** Approach A, Pipeline, Logging ("Visible change in Docker mode")

## Why
This is the switch that makes the file the single source. From here on, Docker mode is the image
template read like any other file.

## Scope
- `config.Startup` in env mode becomes: template (`ImageTemplatePath` or embedded) →
  `RenderImageConfig` → `Substitute` (environment plus image defaults) → `yamldoc.Parse` →
  `FromYAML` → `Validate` → `logging.NewHandler`.
- Delete the old `Load` and its `loader`. Keep `SupportedVars` and `IgnoredVars` as the defaults
  table and the list behind the ignored-variable warnings.
- In env mode, errors and warnings name the `REAPER_*` variable. Map a YAML path back to its
  variable through the template's `${VAR}` placeholders, with
  `config.TemplateVarFor(path string) (string, bool)`. Fall back to the path when no variable
  maps to it.
- `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT` and `REAPER_LOGGING_LOGGERS` now apply. Remove
  them from the ignored-variable warnings and remove the "per-logger level is ignored" warning.
- `IgnoredVarWarnings` runs only in env mode.
- Port the existing `internal/config` tests to the new pipeline:
  - same test names, same cases, same expected values;
  - only tests that pin the two logging warnings change, and each change is listed in the
    report;
  - a test that cannot pass is a finding: stop, never bend it.
- Release notes (`go/docs/release-notes.md`): Docker log lines now follow Java's format and
  per-logger levels.
- Update the rows for those variables in `go/docs/operator-dropin.md`.

## Tests
- Every ported test.
- The operator environment from `operator-dropin.md` gives the same `Config` as before. Pin it
  by capturing the `Config` on the commit before the switch and committing it as test data.
- Docker-mode startup logs Java-format lines with logger names.

## Acceptance criteria
- `make lint test build` is green.
- CFG-04's equivalence job is still green.
- The operator drop-in flow (`make operator-dropin`, run by hand) still starts, with Java-format
  logs.

## Note from CFG-01

- **Aliases and merge keys are not resolved, as in Java.** An alias reads as a string holding the
  anchor's name, and `<<` is an ordinary key. Only the first document of a file is read. YAML 1.1
  words (`yes`, `off`) are booleans, and `010` is octal. Strings read numbers as Jackson prints them
  (`1e3` gives `"1000.0"`).
- **Paths use Jackson's form:** `server.applicationConnectors.[0].port`. Map them back to `REAPER_*`
  variables in that form.

## Note from CFG-02

- **An empty variable stays empty.** A variable set to `""` does not fall back to its default:
  `${REAPER_X:-def}` gives `""`, so in YAML `k: ${REAPER_X:-def}` becomes `k: `, which is null.
- **Values go in verbatim, then the second pass substitutes them again.** `$` in a value stays
  (`p$$q`). A value of `$${A}` reaches the second pass as `${A}` and is filled in.
- **A variable name runs to the first `}`.** `${A:-${B}}` works only because of the second pass.
  `${A:-${UNSET}}` gives `alpha}`.
- **Substitution ignores YAML.** It runs inside comments, quotes and keys, so an undefined `${X}`
  in a comment is an error.
- **Reading a file:** call `config.DecodeSource(bytes)` (JDK 17's UTF-8 decoding: malformed input
  becomes U+FFFD the way Java splits it, and a BOM is kept), then
  `config.Substitute(text, os.LookupEnv)`.
- **Errors:** an undefined variable is a `*config.SubstitutionError{Name}` with Java's message,
  `Cannot resolve variable 'NAME' (enableSubstitutionInVariables=false).`. A cycle gives
  `Infinite loop in property interpolation: A->B`, which is Java's message without the text, a
  deliberate deviation. Check how Dropwizard's `BaseConfigurationFactory` and the `server` command
  wrap these messages before printing them.

## Note from CFG-05

- **Warnings:** `Warning.Var` holds the YAML path; the message is
  `<path> is set but ignored by Go Reaper (<reason>)`.
- **Refusals** are `*StartupError` with `Var` set to the YAML path. `Validate`'s messages still
  name `REAPER_*` variables: map them in env mode, and rename them in file mode.
- **`ValidationError.Error()`** prints `  * <path> <msg>` lines without Dropwizard's header. The
  caller adds `<file> has an error:` (one violation) or `<file> has the following errors:`
  (several).
- **Unstable text:** Jackson's "Did you mean" list changes order between runs, so never compare it.

## Note from CFG-03

- **Wiring:** read the template with `LoadImageTemplate(ImageTemplatePath)` (a missing file
  gives the embedded copy; an unreadable path or a directory is an error naming the path), and
  pass `ImageEnv(os.LookupEnv)` to both `RenderImageConfig` and `Substitute`. `ImageEnv` leaves
  `JWT_SECRET` and `REAPER_SCHEDULE_RETRY_*` unset, so the template's `${X:-d}` defaults apply.
  `RenderImageConfig`'s error is always nil today.
- **`REAPER_SERVER_TLS_ENABLE` is "any non-empty value"** (`[ -z ]`): `false` selects the HTTPS
  connector, as in Java and as today's `Load` already does (it warns on a value other than
  `true`). Keep that warning.
- **`JMX_ADDRESS_TRANSLATOR_TYPE` / `_MAPPING`: decided by the user (2026-12-25), ignored with
  a warning.** Java's image fails to start whenever the type is set: Jackson cannot build the
  abstract `AddressTranslator` (`testdata/yaml/jmxat_*.out`), and `FromYAML` refuses the same.
  Go starts today. Docker mode keeps starting:
  - add `{Name: "JMX_ADDRESS_TRANSLATOR_", Prefix: true}` to `IgnoredVars` (no image default), so
    a set value gets the usual ignored-variable warning;
  - the Docker-mode entry hides every `JMX_ADDRESS_TRANSLATOR_*` name from the lookup it passes to
    `RenderImageConfig` (and `Substitute`), so the JMX translator blocks are never rendered.
    `RenderImageConfig` itself stays a faithful port of the scripts (CFG-03's goldens and
    CFG-04's comparison are unchanged);
  - tests: with `JMX_ADDRESS_TRANSLATOR_TYPE=ec2MultiRegion` (and `multiIpPerNode` with a
    mapping), Docker mode starts, logs the ignored-variable warning naming the variable, and the
    config has no `jmxAddressTranslator`.
  File mode is unchanged: a `jmxAddressTranslator` key in a file is refused, as in Java.
- **`REAPER_STORAGE_TYPE` is matched exactly** by the script's `case`: `Memory`, `memory ` or
  `""` write no `persistenceStoragePath` (and `cassandra` writes the `cassandra:` block). Check
  that today's `Load` and the new path agree on those values.
- **Values are pasted unquoted**, so a value with `: ` or a newline in an unquoted position
  (`REAPER_CASS_CLUSTER_NAME="my: cluster"`, a multi-line bind host) makes the rendered file
  invalid YAML, as in Java; `storageType: *` (`REAPER_STORAGE_TYPE='*'`) too. Errors then point
  at rendered lines: map them to variables where `TemplateVarFor` can.

## Note from CFG-11

- Env mode still fills `logging.Config` by hand in `Load`: the root level, one console appender
  with `REAPER_LOGGING_APPENDERS_CONSOLE_THRESHOLD`, target stdout, UTC, `LogFormat ""` (Go's
  text format through `textFormatter`). `REAPER_LOGGING_LOGGERS` is parsed into
  `Config.LoggingEnvLoggers` (env-only) and warned; `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT`
  is warned in `validate.go`. The cutover renders them through the template and `decodeLogging`,
  then drops `LoggingEnvLoggers` and the two warnings.
- The image's `loggers: {}` default and any `REAPER_LOGGING_LOGGERS` value become real
  `logging.loggers` entries: `decodeLogging` reads a level string or a logger object, and the
  routing handler applies them (that is the visible change the ledger lists).

## Note from CFG-08

- `Load` fills `Server.ApplicationConnectors` (one `http`, or `https` when
  `REAPER_SERVER_TLS_ENABLE` is non-empty), `AdminConnectors` (one `http`) and
  `ShutdownGracePeriod` (30 s). The https connector sets `HTTPSConnector.GoTLSDefaults`:
  crypto/tls's defaults with TLS 1.2 as the minimum, every key of the key store, the trust store
  only when given, Docker mode's errors unprefixed. Rendering the template through `FromYAML`
  leaves it false, which moves Docker mode to Java's resolution: `TLSVersions()`,
  `CipherSuites()`, Jetty's key selection, the key store as trust store.
- **Decided by the user (2026-12-25): Docker mode moves to Java's defaults.** Remove
  `GoTLSDefaults` (field, `Load`'s use and the `connectorTLSConfig` branch), so the rendered https
  connector follows `TLSVersions()`, `CipherSuites()`, Jetty's key selection and the key store as
  trust store. Docker stops accepting `TLS_ECDHE_{ECDSA,RSA}_WITH_AES_{128,256}_CBC_SHA` and starts
  accepting `TLS_ECDHE_{ECDSA,RSA}_WITH_AES_128_CBC_SHA256`
  (`internal/api/testdata/connectors/docker-tls-suites.txt`). This is a decided Docker-mode
  change, not a stop: it goes in the release notes with the logging change.
- The "Effective configuration" line prints the connectors (`HTTPSConnector.String` redacts the
  passwords).

## Note from CFG-12

- **The console's bytes.** Rendering the template moves Docker mode's console from `LogFormat ""`
  (Go's text format through `textFormatter`) to the image default
  `%-6level [%d] [%t] %logger{5} - %msg %n`, which `logging.ParsePattern` prints byte for byte as
  Java does (`TestParsePattern_defaults`, row `image-default`). `%t` prints `main` (nothing sets
  `thread`); `%msg` prints the attributes after the message as `key=value`, except the top-level
  `logger`, `thread` and `error`; the pattern has no throwable word, so the `error` attribute's
  text follows the line on its own line (logback's implicit `%ex`).
- **The zone.** `[%d]` has no zone option, so it prints in the machine's zone (`time.Local`), as
  Java prints in the JVM's: the container's `TZ` or `/etc/localtime`, UTC when neither is set.
  The appender's `timeZone` (absent in the template, so UTC) reaches a pattern only through
  `%dwTimeZone`. A zone ID in a `%d` option or in `timeZone` needs zone data at run time
  (`time.LoadLocation`): check that the image has `/usr/share/zoneinfo`, or import `time/tzdata`.
- **The placeholder goes.** `textFormatter` and `appenderFormatter`'s `LogFormat == ""` branch
  (`internal/logging/text.go`) can go once env mode no longer sets `""`; `TestPlaceholder_*` and
  `TestNewHandler_patternFormat`'s first appender pin it, and `cmd/reaper`'s
  `TestServer_everyRecordNamed` reads the text format.
- **Stop condition to settle with the user.** `decodeAppender` refuses a `logFormat` Go does not
  print as logback does (`%X`, `%highlight(...)`, `%d{HHH}`, `\{`, ...), at
  `logging.appenders.[0].logFormat`. Today Docker mode ignores
  `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT` with a warning, so a container with such a value
  starts; after the cutover it would stop (`TemplateVarFor` names the variable). Java's image
  starts with most of them (and prints `%PARSER_ERROR[X]`, or nothing at all for a pattern
  logback cannot parse). Refusing or warning-and-falling-back to the default is a Docker-mode
  behaviour change for the user to decide.

## Note from CFG-13

- `config.Startup` now returns `(*Config, *slog.Logger, io.Closer, error)`; `cmd/reaper`'s
  `startup` returns the closer and each command defers `closeLogs(closer, stderr)`. Env mode has
  no file appender, so the closer only holds the console (never closed). Keep the defer when
  Docker mode moves to the YAML pipeline.

## Note from CFG-04

- **What the equivalence job proves:** `RenderImageConfig` equals the Java scripts (bytes and
  trees) for every case of `testdata/image/`, JMX translator cases included. It does not cover
  the Docker-mode entry's hiding of `JMX_ADDRESS_TRANSLATOR_*` (the user's 2026-12-25
  decision): test that omission here, as the CFG-03 note says. Keep the job green: the entry may
  filter the lookup it passes, but `RenderImageConfig` stays a faithful port.
- **Reuse the cases.** `testdata/image/operator_local.json` and `operator_cassandra.json` are
  the operator's environment from `docs/operator-dropin.md` (secrets as placeholders that need
  quoting), and `matrix_*.json` set every variable the template and scripts read to a
  non-default value (`TestImageCases_coverEveryVariable`). Running them through the new
  pipeline and through today's `Load` is a cheap way to find where the two disagree.
- **New warnings in Docker mode with HTTP management.** The template always writes
  `jmxConnectionTimeoutInSeconds: 20`, `useAddressTranslator: false` and `jmxPorts: {}`.
  `FromYAML` warns on all three ("is set but ignored by Go Reaper (JMX is not supported)")
  whenever `httpManagement.enabled` is true, which is the operator's environment
  (`operator_local`, `operator_cassandra`, `matrix_http_management`); today's `Load` logs none of
  them for the same environment, because the operator sets none of those variables. Checked
  with `RenderImageConfig` → `Substitute(ImageEnv)` → `yamldoc.Parse` → `FromYAML` at CFG-04's
  head. Every operator start would log three WARN lines it does not log today: a Docker-mode
  change beyond the decided logging one, so settle it in the plan (for example, warn in env mode
  only for a variable the environment sets, which `IgnoredVarWarnings` already does, and drop
  the YAML-path warning for a value equal to the image default) or ask the user.
- **`repairRunThreadCount`** warns only for a value other than 15 (`matrix_repair`), as today.

## Note from CFG-14

- `config.Startup` now returns `(*Config, *slog.Logger, *logging.RequestLog, io.Closer, error)`
  and builds both with `logging.NewHandlers(cfg.Logging, cfg.Server.RequestLog, ...)`.
  `cmd/reaper` hands the request log to `api.Options.RequestLog`.
- **Docker mode stays without a request log.** `Load` leaves `Server.RequestLog` empty, and the
  image template writes `requestLog: appenders: []`, which `FromYAML` decodes to the empty
  `RequestLogConfig` (`TestRenderImageConfig_noRequestLog`). Keep it so when Docker mode moves to
  `FromYAML`: an absent `requestLog` would log every request to the console, as Java does.
- `http.request` (the Go-only "HTTP request" debug line) is made non-additive only when a
  request log is on, so Docker mode's routing of that line does not change.

## Decisions before the plan (orchestrator, 2026-12-26)

- **Docker mode follows Java's image everywhere (user, option A).** Running every `TestLoad_*`
  case and every `testdata/image/*.json` environment through `Load` and through the new pipeline
  found about 70 disagreements; the master jar (`Capture.java`) agreed with the new pipeline in
  every one checked. So the ported tests keep their names and cases, and their expected values
  move to Java's where `Load` differed. Each changed expectation is listed in the report. Groups:
  values Go refused that Java reads (YAML 1.1 booleans such as `yes`/`on`/`1`/`2`, fuzzy enums
  such as `datacenter_aware`, `1.5` → 1, `0x7` → 7, `9000.0`, `PT9999999999H`, unknown log
  levels); empty variables giving 0/false/null instead of the image default (and empty ports and
  durations now loading); containers refused as Java refuses them (values that break the
  rendered YAML, `$NAME` in pasted values, TLS without a key store, an empty
  `REAPER_AUTH_ENABLED`, `REAPER_AUTO_SCHEDULING_ENABLED`, `REAPER_LOGGING_ROOT_LEVEL` or
  `REAPER_LOGGING_LOGGERS`, storage `Memory` or `memory `); the read-only user through the
  script's `echo`. **Exception:** `REAPER_STORAGE_TYPE=sqlite` (any case, Go-only, RGO-03) keeps
  the storage directory.
- **`REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT` that `ParsePattern` refuses (user, option b):**
  warn naming the variable and use the image default pattern; the container keeps starting.
  File mode still refuses.
- **Template warnings (Claude, option a):** a "set but ignored" warning from the rendered
  template is logged only when the environment sets the variable its path comes from, named
  after it, and dropped when `IgnoredVarWarnings` already names that variable.
