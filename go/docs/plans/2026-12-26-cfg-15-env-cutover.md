# CFG-15 Docker mode moves to the YAML pipeline Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Docker mode (no config file) reads the image template like any other file: template →
`RenderImageConfig` → `Substitute` → `yamldoc.Parse` → `FromYAML` → `Validate` →
`logging.NewHandlers`. `Load` and its `loader` are deleted. Docker mode then behaves as Java's
image does, with the decided exceptions below, and its log lines follow the image's pattern.

**Architecture:** a new exported entry, `config.FromImage(env func(string) (string, bool)) (*Config, []Warning, error)`,
is Docker mode's pipeline without `Validate` and without logging: it reads the template
(`LoadImageTemplate(ImageTemplatePath)`), hides `JMX_ADDRESS_TRANSLATOR_*` from the lookup,
renders, substitutes, parses and decodes, applies the Docker-mode adjustments (below), and
returns errors and warnings named after `REAPER_*` variables.
`config.TemplateVarFor(path string) (string, bool)` maps a Jackson path
(`server.applicationConnectors.[0].port`) to the variable whose `${NAME}` placeholder sits at
that path in the embedded template or in the renderer's heredocs. `Startup` keeps its signature
`(*Config, *slog.Logger, *logging.RequestLog, io.Closer, error)` and calls `FromImage`, then
`Validate`, `NewHandlers`, and logs the warnings plus `IgnoredVarWarnings`. Every caller of
`config.Load` (`internal/testutil/enginetest`, `cmd/reaper/app_test.go`) moves to `FromImage`.

**Tech Stack:** Go stdlib only. Java oracle: the master jar
`/private/tmp/claude-501/s/742683860893/scratchpad/master/src/server/target/cassandra-reaper-5.3.0-SNAPSHOT.jar`
(master `86623305`, JDK 17); YAML captures with
`internal/config/yamldoc/testdata/jackson/capture.sh <jar> <dir>` on rendered files (first line
`# probe: a,b`). The orchestrator's comparison is in
`/private/tmp/claude-501/s/834041572454/scratchpad/cmp.txt` (TestLoad cases),
`/private/tmp/claude-501/s/834041572454/scratchpad/cmpimg.txt` (image cases) and
`/private/tmp/claude-501/s/834041572454/scratchpad/cmpjava/` (rendered files with their Java
`.out`, `summary.txt`).

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` (Approach A, Pipeline, Logging
"Visible change in Docker mode"), ticket `go/docs/tickets/cfg/CFG-15-env-cutover.md` (every
note, and "Decisions before the plan", is binding), ledger `go/docs/tickets/cfg/LEDGER.md`
(Decisions table rows for 08, 12, 15).

## Global Constraints

- **Decided Docker-mode changes, and only these** (ledger Decisions, 2026-12-25 and 2026-12-26):
  1. Log lines follow the image pattern `%-6level [%d] [%t] %logger{5} - %msg %n`, and
     `REAPER_LOGGING_LOGGERS` applies (spec).
  2. HTTPS follows Java's TLS resolution: `GoTLSDefaults` is removed.
  3. `JMX_ADDRESS_TRANSLATOR_*` are ignored with the ignored-variable warning and never
     rendered.
  4. **Option A:** Docker mode follows Java's image everywhere `Load` differed (ticket,
     "Decisions before the plan"). **Exception:** `REAPER_STORAGE_TYPE` equal to `sqlite` in
     any case keeps `REAPER_MEMORY_STORAGE_DIRECTORY` (trimmed, image default when unset), as
     `Load` did.
  5. **Option (b):** a `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT` that `FromYAML` refuses at
     `logging.appenders.[0].logFormat` is warned and replaced by the image default pattern.
  6. **Option (a):** template warnings only for variables the environment sets (below).
  Any other Docker-visible difference you find is a stop: report it, do not decide it.
- **`RenderImageConfig`, `Substitute`, `FromYAML` and `ImageEnv` stay faithful ports.**
  CFG-03's goldens and CFG-04's equivalence job must not change. Docker-mode adjustments live in
  `FromImage` only.
- **Ported tests keep their names and cases.** Expected values change only where Java's image
  differs from `Load` (option A) or for the decided changes; list every changed expectation in
  the report with its reason (group 1–5 of the ticket note, or the decided change). A test that
  disagrees with Java any other way is a finding: stop, never bend it.
- Errors name variables: an error in Docker mode starts with the `REAPER_*` (or `JWT_SECRET`)
  variable it comes from, followed by `: `, whenever one can be found (rules below). Values
  never appear in warnings.
- No new module (`time/tzdata` is stdlib). `make lint test build` green in `go/`, formatted
  with `GOTOOLCHAIN=go1.26.12 go fmt ./...`; `make image-equivalence` green;
  `git status --ignored` before each commit. Mutation ≥ 90 % on `internal/config` and
  `internal/logging` (diff against the base).
- Commit prefix `go/config:`, `go/logging:`, `go/api:`, `go/cmd:` or `go/docs:`; each message
  ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Work on branch `cfg-15-docker-yaml-pipeline`. Do not merge or push.
- Reuse test helpers (`grep -h '^func \|^type \|^var ' <pkg>/*_test.go` first): `envOf`,
  `environOf`, `dockerfileEnv`, `mapEnv`, the `testdata/image/*.json` cases.

## Facts settled (orchestrator's comparison, 2026-12-26)

1. With an empty environment and with the Dockerfile's, `FromImage` must equal today's
   `Load` except: `Logging` (the image pattern and template loggers) and `LoggingEnvLoggers`
   (removed). The comparison found no other field difference.
2. `operator_local.json` and `operator_cassandra.json` give the same `Config` through both
   paths (Logging aside); only the three JMX warnings differed, which rule (a) removes.
3. Java agrees with the new pipeline in every disagreement captured (`cmpjava/summary.txt`),
   including `REAPER_LOGGING_ROOT_LEVEL=VERBOSE` (loads; logback reads an unknown level as
   DEBUG — check what `FromYAML` does and that it matches the capture) and empty ports
   (port 0).
4. Duplicates today: `REAPER_REPAIR_RUN_THREADS` (≠ 15) and `REAPER_METRICS_*` are warned by
   `IgnoredVarWarnings` and again at their YAML paths (`repairRunThreadCount`,
   `metrics.reporters`): rule (a) keeps only the variable's warning.

## Rules for `FromImage`

1. **Lookup.** `hidden` is `env` with every `JMX_ADDRESS_TRANSLATOR_*` name reported unset.
   Pass `hidden` to `RenderImageConfig` (which layers `ImageEnv` itself) and `ImageEnv(hidden)`
   to `Substitute`, as CFG-03's note says.
2. **Errors from `Substitute` or `yamldoc.Parse`** (the rendered text is not valid): find the
   culprits by re-running render + substitute + parse once per variable the environment sets
   that the template or the scripts read, with that one variable removed from the environment;
   the variables whose removal makes the step succeed are named:
   `REAPER_X: the value makes the image configuration invalid: <original error>` (several:
   `REAPER_X, REAPER_Y: ...`, sorted). None found: the original error, unchanged.
3. **`*yamldoc.PathError` from `FromYAML`**: map its path with `TemplateVarFor`; found → an
   error whose text is `<VAR>: <original text>` and which still `errors.As` to the PathError.
4. **`*ValidationError`**: each violation whose path maps gets the variable as its path
   (`  * REAPER_LOGGING_ROOT_LEVEL must not be null`).
5. **`*StartupError`** from `FromYAML`: `Var` mapped when it maps. Exception, option (b): when
   `Var` is `logging.appenders.[0].logFormat` and the environment sets
   `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT`, run the pipeline again with that variable at
   its image default and add the warning
   `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT is set but ignored by Go Reaper (<refusal message>; the image default pattern is used)`
   (no value in the text).
6. **Warnings (option a):** for each `FromYAML` warning, `v, ok := TemplateVarFor(w.Var)`:
   not found → keep it as is (a custom template at `ImageTemplatePath` may hold keys with no
   variable); found and not set in `env` → drop; found and matched by `IgnoredVars` → drop
   (`IgnoredVarWarnings` names it); otherwise → `Var` and the message name `v`.
7. **`sqlite` exception:** after decoding, if `strings.EqualFold(cfg.StorageType, "sqlite")`
   and `cfg.PersistenceStoragePath == ""`, set it to the trimmed
   `REAPER_MEMORY_STORAGE_DIRECTORY` from `lookup`.

## Review Focus

1. **`TemplateVarFor` coverage:** every `SupportedVars` name and every variable the template or
   a heredoc reads maps from at least one path, and each placeholder path maps back to its
   name (a table test built by walking the parsed template, plus each heredoc parsed alone).
   Paths in Jackson's form, list items as `.[N]`. A scalar holding two placeholders or text
   around one maps to the first name; say so in the doc comment.
2. **The operator's environment** (`docs/operator-dropin.md`, `testdata/image/operator_*.json`)
   gives the same `Config` as before, pinned by a golden captured with `Load` before it is
   deleted, and logs no WARN line beyond what it logs today.
3. **Log lines:** Docker-mode startup prints Java-format lines with logger names
   (`WARN   [<date>] [main] i.c.ReaperApplication - REAPER_HEAP_SIZE is set but ignored ... var=REAPER_HEAP_SIZE`);
   `REAPER_LOGGING_LOGGERS={io.cassandrareaper.service: DEBUG}` changes that logger's level.
4. **No secret leaks:** errors from rule 2 name variables, never values; check a password with
   `\` in `REAPER_READ_USER_PASSWORD`.
5. **TLS:** the HTTPS connector Docker mode serves equals file mode's for the same keys; the
   suites now equal `internal/api/testdata/connectors/docker-tls-suites.txt`'s Java side.

---

## File Structure

| File | Responsibility |
|---|---|
| `go/internal/config/image_entry.go` (new) | `FromImage`, the rules above |
| `go/internal/config/template_vars.go` (new) | `TemplateVarFor` |
| `go/internal/config/startup.go` | `Startup` over `FromImage` |
| `go/internal/config/config.go` | `Load`, `loader`, `LoggingEnvLoggers`, `GoTLSDefaults` deleted |
| `go/internal/config/vars.go`, `validate.go` | `IgnoredVars` and reasons: drop the log format, add `JMX_ADDRESS_TRANSLATOR_` |
| `go/internal/api/connector_tls.go`, `server.go` | `GoTLSDefaults` branches deleted |
| `go/internal/logging/text.go` | the `LogFormat == ""` placeholder deleted |
| `go/cmd/reaper/` | `time/tzdata`; tests read the image pattern |
| `go/internal/testutil/enginetest/config.go` | `FromImage` |
| `go/internal/config/testdata/operator-config/` (new) | the pinned operator `Config` |
| `go/docs/release-notes.md`, `operator-dropin.md`, `configuration.md` | the visible changes |

---

### Task 1: Pin today's operator configuration

- [ ] **Step 1:** Write a stable text dump of a `Config` (reflect walk, fields by name,
  pointers followed, `*time.Location` as its name, durations as Go strings) in a test helper.
  Dump `Load` of `operator_local.json`, `operator_cassandra.json`, the empty environment and
  the Dockerfile's into `testdata/operator-config/<name>.txt`, with `Logging` and
  `LoggingEnvLoggers` left out (they change by decision).
- [ ] **Step 2:** `TestFromImage_operatorConfig` reads them back (it will run against
  `FromImage` from Task 3). Commit (`go/config: pin Docker mode's configuration before CFG-15`),
  naming the base commit in the message.

### Task 2: `TemplateVarFor`

- [ ] **Step 1: Failing tests** (Review Focus 1): `server.applicationConnectors.[0].port` →
  `REAPER_SERVER_APP_PORT`, `accessControl.users.[1].password` → `REAPER_READ_USER_PASSWORD`,
  `logging.appenders.[0].logFormat` → `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT`,
  `repairRunThreadCount` → `REAPER_REPAIR_RUN_THREADS`, an unknown path → `false`, and the
  coverage table.
- [ ] **Step 2:** FAIL; implement (built once, from the embedded template and the heredoc
  constants, never from the runtime template); PASS. Commit.

### Task 3: `FromImage`

- [ ] **Step 1: Failing tests**, one per rule: rule 1 (`JMX_ADDRESS_TRANSLATOR_TYPE=ec2MultiRegion`,
  and `multiIpPerNode` with a mapping: loads, no `jmxAddressTranslator`); rule 2
  (`REAPER_SERVER_ADMIN_BIND_HOST=::`, `REAPER_READ_USER_PASSWORD` with `\`, `$HOME` in
  `REAPER_READ_USER`, `REAPER_STORAGE_TYPE='*'`: error starts with the variable, holds no
  value); rule 3 (`REAPER_REPAIR_INTENSITY=lots`); rule 4 (`REAPER_LOGGING_ROOT_LEVEL=`);
  rule 5 (`%X{a}` and `%highlight(%msg)` as the log format: loads with the image pattern and
  one warning); rule 6 (the operator environments give no JMX warnings;
  `REAPER_JMX_PORTS={a: 1}` with HTTP management gives one, from `IgnoredVarWarnings` only;
  `REAPER_USE_ADDRESS_TRANSLATOR=true` with HTTP management gives one naming it); rule 7
  (`sqlite`, `SQLite`, `memory` with and without a directory). Task 1's goldens pass.
- [ ] **Step 2:** FAIL; implement; PASS. Commit (`go/config: Docker mode reads the image template (CFG-15)`).

### Task 4: The cutover

- [ ] **Step 1:** `Startup` over `FromImage`; delete `Load`, `loader`, `LoggingEnvLoggers`,
  the logging warnings (the log format reason in `ignoredReasons`, the per-logger warning);
  add `{Name: "JMX_ADDRESS_TRANSLATOR_", Prefix: true}` to `IgnoredVars` with the reason "JMX
  is not supported"; keep `REAPER_SERVER_TLS_ENABLE`'s non-`true` warning (CFG-03 note) in
  `FromImage`; move `enginetest` and `cmd/reaper/app_test.go` to `FromImage`.
- [ ] **Step 2:** Port `config_test.go`'s `TestLoad_*` and `startup_test.go` to `FromImage` /
  `Startup`: same names and cases, expectations per the constraints, each change listed.
  `TestLoad_firstErrorInTableOrder` keeps its meaning only if `FromImage`'s first error is in
  document order: if not, report it.
- [ ] **Step 3:** Remove `GoTLSDefaults` (field, `connectorTLSConfig` branch, `server.go`'s
  error branch, their tests); the Docker TLS test now expects Java's suites.
- [ ] **Step 4:** Delete `textFormatter`; `LogFormat == ""` now means Dropwizard's default
  pattern, as a null `logFormat` does in Java (check `decodeAppender` already fills it; if so,
  `""` cannot happen from a file: make the builder refuse it, and fix the tests that build
  handlers with `""`). Update `cmd/reaper` and other tests that read the old text format
  (`TestServer_everyRecordNamed`, `lognames_test.go`, `startup_test.go`): list each.
- [ ] **Step 5:** `import _ "time/tzdata"` in `cmd/reaper` (the UBI micro image has no zone
  data: check `docker run --rm --entrypoint ls <image> /usr/share/zoneinfo` and note the
  result), with a test that `time.LoadLocation("Europe/Paris")` works with `ZONEINFO` pointing at
  an empty directory.
- [ ] **Step 6:** `make lint test build`, `make image-equivalence`. Commit
  (`go/config: Docker mode moves to the YAML pipeline (CFG-15)`; the TLS and logging parts may
  be separate commits).

### Task 5: Docs, the drop-in check, notes

- [ ] **Step 1:** `docs/release-notes.md`: a "Configuration (Docker mode)" section with the
  decided changes 1–6, written for operators (what changes, which variables, what to do).
  `docs/operator-dropin.md`: the rows for the two logging variables and
  `JMX_ADDRESS_TRANSLATOR_*`. `docs/configuration.md`: remove the "until CFG-15" text.
- [ ] **Step 2:** Acceptance: `make operator-dropin` by hand. If its tools are missing, say so
  in the report and run instead the image with the operator's environment
  (`docker run` with `operator_local.json`'s variables, secrets replaced) and check it starts
  and logs Java-format lines.
- [ ] **Step 3:** Forward notes: CFG-16 (`FromImage` and the rule-2 error naming as a model for
  file errors; `time.Local` is forced to UTC so `[%d]` prints UTC where Java prints the JVM
  zone: still the open question), CFG-18 (Docker-mode e2e checks: Java log format, TLS suites,
  the option A changes worth an e2e). Ledger rows: "Shared names" (`FromImage`,
  `TemplateVarFor`), "Forward notes".
- [ ] **Step 4:** `make lint test build`; mutation ≥ 90 %; self-review against the acceptance
  criteria and the Review Focus. Commit (`go/docs: CFG-15 release notes and notes`).

## Report

Status `done` or `blocked`, head commit, every changed test expectation with its reason,
anything Docker-visible outside decisions 1–6 (a stop), judgment calls, notes for later
tickets, mutation scores, the drop-in result.
