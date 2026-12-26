# CFG-03 Render the image's config from `REAPER_*` Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `config.RenderImageConfig` builds, byte for byte, the `cassandra-reaper.yml` that the
Java image's `entrypoint.sh` builds from `REAPER_*` before starting Java, and the Go image ships
the template at `/etc/cassandra-reaper/cassandra-reaper.yml`.

**Architecture:** on master, `entrypoint.sh` copies `/etc/cassandra-reaper/cassandra-reaper.yml`
to `/etc/cassandra-reaper/config/`, then runs `configure-authentication.sh`,
`configure-persistence.sh`, `configure-metrics.sh`, `configure-jmx-credentials.sh` (left out, per
the spec) and `configure-server.sh`, each of which appends heredoc blocks. The heredocs are
unquoted (`<<EOT`), so the **shell** pastes `${VAR}` values into the appended blocks at render
time, while the `${…}` placeholders of the template itself survive for Dropwizard's
substitution. Go ports that: template bytes, then each block in that order, with values taken
from the environment layered over the Dockerfile `ENV` block. Nothing is wired into startup yet
(CFG-15 does that).

**Tech Stack:** Go stdlib (`embed`, `os`, `strings`). Java oracle: the master scripts at
`86623305`, run by bash 5 in the `bash:5` container (alpine, busybox `sed`, as in the Java image's
`amazoncorretto:17-alpine` + `apk add bash`).

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` (Pipeline: "Rendering the
template", "The image's template file"), ticket `go/docs/tickets/cfg/CFG-03-image-template.md`,
ledger `go/docs/tickets/cfg/LEDGER.md`.

## Global Constraints

- Shared names fixed by the ledger, exactly: `config.ImageTemplatePath =
  "/etc/cassandra-reaper/cassandra-reaper.yml"` and
  `config.RenderImageConfig(template []byte, env func(string) (string, bool)) ([]byte, error)`.
- No new module. No change to what `config.Load` or `cmd/reaper` do today (nothing calls the new
  code outside tests; CFG-15 wires it).
- Never port shell from memory: every rule below is pinned by a capture of the real scripts.
  **A test that disagrees with a capture is a finding: never change the expected value to match
  Go.** If a capture contradicts this plan, the capture wins; note it in the commit message.
- Never log a value. Errors may name a variable or a path, never a value.
- `make lint test build` green in `go/`. Commit prefix `go/config:` (`go/image:` for the
  Dockerfile commit is fine); each message ends with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Work on branch `cfg-03-image-template`. Do not merge or push.

## Rules the scripts imply (verify each with a capture, Task 1)

1. **Defaults.** In the Java image every name in the Dockerfile `ENV` block is *set*, some to `""`
   (`REAPER_AUTH_USER`, `REAPER_CASS_CONTACT_POINTS`, ...). A variable the environment sets,
   even to `""`, wins; otherwise the `ENV` value applies; a name not in the block
   (`REAPER_SERVER_TLS_*`, `REAPER_CASS_ADDRESS_TRANSLATOR_*`, `JMX_ADDRESS_TRANSLATOR_*`,
   `JWT_SECRET`, `REAPER_SCHEDULE_RETRY_*`) is unset and reads as `""` in the scripts.
   `SupportedVars` defaults that come from the template's `${X:-d}` form (`JWT_SECRET`,
   `REAPER_SCHEDULE_RETRY_ON_ERROR`, `REAPER_SCHEDULE_RETRY_DELAY`) are **not** `ENV` values and
   must stay unset, so that `Substitute` later sees them unset exactly as Java does.
2. **Tests.** `[ -n "$A" ] && [ -n "$B" ]` (read user); `[ ! -z "$X" ]` (JMX translator type);
   `[ "true" = "$X" ]` exact, case-sensitive (`True` is false); `[ -z "$REAPER_SERVER_TLS_ENABLE" ]`
   means **any** non-empty value, `false` included, selects the TLS block.
3. **`case ${REAPER_STORAGE_TYPE} in "cassandra") … "memory") …`**: exact match; anything else
   (`Memory`, `sqlite`, `""`) appends nothing.
4. **Quote escaping** only in `configure-authentication.sh` (read user, password) and the
   `authProvider` block (username, password): `"$(echo "${X}" | sed 's/"/\\"/g')"`. Bash's builtin
   `echo` takes an argument made only of `-n`/`-e`/`-E` letters (`-n`, `-e`, `-neE`, ...) as
   options and prints no text for it; `-`, `--`, `-x`, `-n x` are printed. No backslash
   interpretation (no `-e`). `sed` turns each `"` into `\"` on every line. `$(…)` strips every
   trailing newline. Backslashes in the value stay as they are.
5. **Mappings** (`JMX_ADDRESS_TRANSLATOR_MAPPING`, `REAPER_CASS_ADDRESS_TRANSLATOR_MAPPING`, only
   when the matching `…_TYPE` is exactly `multiIpPerNode` and the mapping is non-empty):
   `IFS=',' read -ra` reads only the **first line** of the value and splits on every comma
   (spaces kept; empty fields between commas kept; one trailing empty field dropped); each item is
   split with `IFS=':'` the same way and pasted as `from: "${mapping[0]}"`, `to: "${mapping[1]}"`
   (missing fields are `""`; a third field is dropped; no escaping). An empty item (`a:b,,c:d`)
   gives an empty array, so `from: ""`, `to: ""`. Bash's `read` also strips leading and trailing
   IFS whitespace only for whitespace characters in IFS, so none here: verify.
6. **Values everywhere else are pasted raw**, no quoting: `port: ${REAPER_SERVER_APP_PORT}`. An
   empty value gives `port: ` (YAML null). A value holding `${X}` is pasted as is and is
   substituted later by `Substitute`, as in Java.
7. **Order:** template, then authentication, then persistence (JMX translator type block, JMX
   mappings, then the storage `case`), then metrics, then server. Each heredoc ends with a
   newline; the template's own last byte is kept as is (no newline added, so a mounted template
   without a final newline glues to the first block exactly as `cat >>` does).

## Review Focus

1. **`REAPER_SERVER_TLS_ENABLE=false`** must render the HTTPS connector (rule 2). A "fix" that
   reads it as a boolean silently changes Docker behavior. Golden case in Task 1, test in Task 3.
2. **Variables set to `""` versus unset**: `REAPER_STORAGE_TYPE=""` appends no storage block;
   `REAPER_AUTH_USER` unset reads the `ENV` value `""`; `JWT_SECRET` unset stays unset for the
   later substitution. Task 2 (`ImageEnv`) and Task 3 goldens.
3. **Read-user values `-n`, `-e`, `a"b`, `a\"b`, `a\nb` (literal backslash), two lines, a
   trailing newline**: rule 4. Golden cases in Task 1, unit test of `shellQuoteEscape` in Task 3.
4. **Mapping edge cases**: `a:b,,c:d`, `a`, `a:b:c`, `a:b,`, ` a : b `, two lines, a `"` inside a
   mapping. Rule 5. Golden cases in Task 1, unit test of `splitMappings` in Task 3.
5. **A mounted template that is unreadable, or a directory, or has no final newline**: an
   unreadable path or a directory is an error naming the path (never a silent fall back to the
   embedded copy); a missing file falls back; no final newline is kept. Task 2.

---

### Task 1: The Java scripts, a capture tool, and the golden captures

**Files:**
- Create: `go/internal/config/testdata/java-image/` holding byte-identical copies from master
  `86623305` (`git show 86623305:src/server/src/main/docker/<file>`): `cassandra-reaper.yml`,
  `Dockerfile`, `entrypoint.sh`, `configure-authentication.sh`, `configure-persistence.sh`,
  `configure-metrics.sh`, `configure-server.sh`, plus a `SOURCE` file naming the commit and path.
  (CFG-04 reuses this directory for its CI harness; its ticket already names it.)
- Create: `go/internal/config/testdata/java-image/render.sh`: runs, inside the container, exactly
  the config-writing lines of `entrypoint.sh`'s `cassandra-reaper` branch (the `cp`, then the four
  scripts, skipping `configure-jmx-credentials.sh`), then `cat`s
  `/etc/cassandra-reaper/config/cassandra-reaper.yml` to stdout.
- Create: `go/internal/config/testdata/java-image/capture/main.go` (`package main`; under
  `testdata`, so `go build ./...` ignores it). Run as
  `go run ./internal/config/testdata/java-image/capture` from `go/`. For each
  `testdata/image/<case>.json` (an object of variable name to string value) it runs
  `docker run --rm` on `bash:5` with the scripts mounted read-only at the paths the Java
  Dockerfile `ADD`s them to, the template at `/etc/cassandra-reaper/cassandra-reaper.yml`, one
  `-e NAME=VALUE` exec argument per `ENV` entry of the copied Java `Dockerfile` (parsed as
  `dockerfileEnvAt` does in `guard_test.go`), then one per case entry (case wins), and writes
  stdout to `testdata/image/<case>.out`. Exec arguments, never a shell string, so values with
  newlines, quotes and `$` pass through intact.
- Create: `go/internal/config/testdata/image/*.json` and the captured `*.out`.

- [ ] **Step 1:** Copy the files and write `render.sh` and the capture tool. `docker pull bash:5`.
- [ ] **Step 2: Write the cases.** At least these, one file each (names are free; keep them
  descriptive):
  - `defaults` (`{}`);
  - `tls_true`, `tls_false` (`REAPER_SERVER_TLS_ENABLE=false`), `tls_full` (every
    `REAPER_SERVER_TLS_*` set, client auth and SNI `true`);
  - `read_user` (both set), `read_user_no_password`, `read_user_quotes` (`a"b`, `p"q"`),
    `read_user_backslash` (`a\"b`, `x\ny` with a literal backslash), `read_user_echo_options`
    (user `-n`, password `-e`), `read_user_dash` (`-`, `--`), `read_user_multiline` (two lines,
    and one with a trailing newline), `read_user_colon` (`a:b`, `p: q`);
  - `memory_dir` (`REAPER_MEMORY_STORAGE_DIRECTORY=/data`), `storage_empty` (`""`),
    `storage_case` (`Memory`), `storage_other` (`sqlite`);
  - `cassandra` (`REAPER_STORAGE_TYPE=cassandra`), `cassandra_auth` (auth `true`, user and
    password with `"`), `cassandra_auth_True` (`True`: no block), `cassandra_ssl`,
    `cassandra_translator` (enabled, type `ec2MultiRegion`), `cassandra_translator_mapping`
    (enabled, `multiIpPerNode`, `10.0.0.1:1.2.3.4,10.0.0.2:5.6.7.8`),
    `cassandra_mapping_without_enabled` (type and mapping only: `ipTranslations` without
    `addressTranslator`, as the script does), `cassandra_mapping_edges` (`a:b,,c:d,e,f:g:h,`),
    `cassandra_mapping_spaces` (` a : b , c:d `), `cassandra_mapping_multiline` (first line
    `a:b`, second `c:d`), `cassandra_mapping_quote` (`a"x:b`);
  - `jmx_translator` (type only), `jmx_mapping` (`multiIpPerNode` and a mapping),
    `jmx_mapping_wrong_type` (type `MultiIpPerNode` and a mapping: no `ipTranslations`);
  - `metrics_true`, `metrics_True`, `metrics_values` (frequency `5 minutes`, reporters
    `[{type: console}]`);
  - `values_empty` (`REAPER_SERVER_APP_PORT=""`, `REAPER_AUTH_USER=""`),
    `values_placeholder` (`REAPER_SERVER_APP_BIND_HOST='${HOST:-0.0.0.0}'`), `values_colon`
    (`REAPER_SERVER_APP_BIND_HOST=::1`);
  - `everything` (TLS, read user, cassandra with auth, ssl, translator and mapping, JMX mapping,
    metrics).
- [ ] **Step 3: Capture.** Run the tool; inspect every `.out` by eye against the rules above and
  write down, in the commit message, each rule a capture contradicted or refined (expected: rule 4
  and rule 5 details). If Docker is not running, `open -a Docker` and wait.
- [ ] **Step 4: Commit** (`go/config: Java image scripts and render captures (CFG-03)`).

### Task 2: The embedded template, `ImageTemplatePath`, defaults

**Files:**
- Create: `go/internal/config/image/cassandra-reaper.yml`: the master template, byte-identical
  except for one comment line added after the license header:
  `# Source: src/server/src/main/docker/cassandra-reaper.yml, master 86623305 (synced like the SQLite migrations).`
  It must contain no `${` (substitution runs in comments).
- Create: `go/internal/config/image.go`, test `go/internal/config/image_test.go`.

**Interfaces:**
- Produces:
  - `const ImageTemplatePath = "/etc/cassandra-reaper/cassandra-reaper.yml"`;
  - `func LoadImageTemplate(path string) ([]byte, error)`: the file at `path`; the embedded copy
    when `errors.Is(err, fs.ErrNotExist)`; any other error (permission, a directory) returned
    wrapped with the path. Production callers pass `ImageTemplatePath`; tests pass a temp path.
  - `func ImageEnv(env func(string) (string, bool)) func(string) (string, bool)`: `env`'s answer
    when it says set; otherwise the Dockerfile `ENV` value and `true` when the name is in the
    block; otherwise `"", false`. CFG-15 passes `ImageEnv(os.LookupEnv)` to both
    `RenderImageConfig` and `Substitute`.
  - unexported `imageEnvDefaults map[string]string`: the Java Dockerfile `ENV` block exactly,
    `JAVA_OPTS: ""` included, values unquoted.

- [ ] **Step 1: Failing tests:**
  - `TestImageEnvDefaults_matchJavaDockerfile`: `imageEnvDefaults` equals
    `dockerfileEnvAt(t, "testdata/java-image/Dockerfile")`, both ways (no extra, no missing key).
  - `TestImageEnvDefaults_matchGoDockerfile`: equal to `dockerfileEnvAt(t, goDockerfile)` plus
    `JAVA_OPTS: ""`.
  - `TestImageEnv`: set wins (`REAPER_STORAGE_TYPE=cassandra`); set to `""` wins over the default
    `memory`; unset `REAPER_STORAGE_TYPE` gives `memory, true`; unset `REAPER_AUTH_USER` gives
    `"", true`; unset `JWT_SECRET`, `REAPER_SCHEDULE_RETRY_DELAY`, `REAPER_SERVER_TLS_ENABLE`
    give `"", false`.
  - `TestEmbeddedTemplate_matchesJava`: the embedded bytes equal
    `testdata/java-image/cassandra-reaper.yml` with the single source line removed; the embedded
    file holds no `${` in the added line; `yamldoc.Parse` of
    `Substitute(embedded, ImageEnv(empty))` succeeds.
  - `TestLoadImageTemplate`: an existing file is returned verbatim (one without a final newline
    too); a missing path returns the embedded bytes; a directory and (unless running as root) a
    mode-000 file return an error whose text contains the path.
- [ ] **Step 2:** Run `go test ./internal/config -run 'ImageEnv|EmbeddedTemplate|LoadImageTemplate'`: FAIL.
- [ ] **Step 3:** Implement in `image.go` (`//go:embed image/cassandra-reaper.yml`).
- [ ] **Step 4:** Run the same tests: PASS.
- [ ] **Step 5: Commit** (`go/config: embed the image template; ImageTemplatePath, ImageEnv (CFG-03)`).

### Task 3: `RenderImageConfig`

**Files:**
- Create: `go/internal/config/image_render.go`, test `go/internal/config/image_render_test.go`;
  add `FuzzRenderImageConfig` to `go/internal/config/fuzz_test.go`.

**Interfaces:**
- Consumes: `ImageEnv`, `LoadImageTemplate` (Task 2); `Substitute`, `yamldoc.Parse`.
- Produces: `func RenderImageConfig(template []byte, env func(string) (string, bool)) ([]byte, error)`.
  It applies `ImageEnv` to `env` itself (so callers may pass the raw environment; passing an
  already wrapped one is the same). The returned error is reserved; it is nil for every input
  today, which the doc comment says. One unexported function per script
  (`appendAuthentication`, `appendPersistence`, `appendMetrics`, `appendServer`, each
  `(b *bytes.Buffer, get func(string) string)`), plus the helpers
  `shellQuoteEscape(v string) string` (rule 4) and `splitMappings(v string) [][2]string`
  (rule 5). Each heredoc is a Go raw-string constant copied from the script with its
  indentation, values spliced in; each function carries a `// Java image: configure-<x>.sh`
  comment.

- [ ] **Step 1: Failing tests:**
  - `TestRenderImageConfig_golden`: for every `testdata/image/*.json`,
    `RenderImageConfig(javaTemplate, caseEnv)` equals the `.out` byte for byte, where
    `javaTemplate` is `testdata/java-image/cassandra-reaper.yml` and `caseEnv` reads the JSON
    (absent means unset). A mismatch prints a line diff.
  - `TestRenderImageConfig_goldenParses`: for every case except those whose capture is not valid
    YAML or fails substitution (list them in the test with the reason, for example
    `cassandra_mapping_quote`), `yamldoc.Parse([]byte(Substitute(DecodeSource(out),
    ImageEnv(caseEnv))))` succeeds, and spot checks hold: `defaults` has
    `server.applicationConnectors.[0].type` = `http`; `tls_false` has `https`; `read_user` has a
    second `accessControl.users` item with `roles` `[user]`; `storage_empty` has no
    `persistenceStoragePath` and no `cassandra`; `values_empty` has a null
    `server.applicationConnectors.[0].port`. Use whatever `yamldoc.Node` lookup CFG-01 offers.
  - `TestShellQuoteEscape`: table from the captures: `a"b`→`a\"b`; `-n`→``; `-e`→``;
    `-neE`→``; `-`→`-`; `--`→`--`; `-x`→`-x`; `a\"b`→`a\\"b` (that is, `a\` + `\"` + `b`:
    confirm against the capture); `"x\n\n"`→`x`; `"a\nb"`→`a\nb` (newline kept).
  - `TestSplitMappings`: `a:b,,c:d,e,f:g:h,` → `[a b] [ ] [c d] [e ] [f g]`; first line only;
    spaces kept. Confirm each against the captures.
  - `TestRenderImageConfig_templateVerbatim`: a template without a final newline is followed
    directly by the first appended block (`users: []server:` style), as `cat >>` does; an empty
    template gives just the blocks.
- [ ] **Step 2:** Run `go test ./internal/config -run 'RenderImageConfig|ShellQuoteEscape|SplitMappings'`: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run the same tests: PASS. Then `FuzzRenderImageConfig`: seeds from the golden
  cases; the fuzzer varies the template and the values of `REAPER_READ_USER`,
  `REAPER_SERVER_TLS_ENABLE`, `REAPER_STORAGE_TYPE`, `REAPER_CASS_ADDRESS_TRANSLATOR_MAPPING`,
  `REAPER_CASS_ADDRESS_TRANSLATOR_TYPE`; properties: no panic, nil error, output starts with the
  template, output is deterministic. Run it for 30 s: `go test ./internal/config -run '^$' -fuzz FuzzRenderImageConfig -fuzztime 30s`.
- [ ] **Step 5: Commit** (`go/config: RenderImageConfig ports the image scripts (CFG-03)`).

### Task 4: The Go image ships the template

**Files:**
- Modify: `go/Dockerfile`: in the build stage, copy `internal/config/image/cassandra-reaper.yml`
  to `/out/rootfs/etc/cassandra-reaper/cassandra-reaper.yml` with mode `0644`, so the existing
  `COPY --chown=1001:1001 /out/rootfs/etc/cassandra-reaper /etc/cassandra-reaper` ships it owned by
  1001, as the Java image `chown`s it. Update the comment block above `ENV` if it mentions
  what the image holds.
- Modify: `go/internal/config/dockerfile_test.go`: `TestDockerfile_shipsTemplate` checks the
  Dockerfile text copies exactly `internal/config/image/cassandra-reaper.yml` to
  `/etc/cassandra-reaper/cassandra-reaper.yml` under `/out/rootfs` and that
  `ImageTemplatePath` is that path.

- [ ] **Step 1:** Failing test, then the Dockerfile change, then PASS.
- [ ] **Step 2: Verify the image** (Docker running): `make -C go image`, then
  `docker run --rm --entrypoint /usr/local/bin/reaper <tag> --version` still works, and
  `docker run --rm --user 1001:1001 --entrypoint cat <tag> /etc/cassandra-reaper/cassandra-reaper.yml | diff - go/internal/config/image/cassandra-reaper.yml`
  is empty. The image is ubi-micro: if it has no `cat`, check with `docker create` +
  `docker cp` and `docker run --rm <tag> ...` is skipped; record which check ran in the commit
  message. Also run as `--user 1000:1000` (the operator's uid) to prove the file is world-readable.
- [ ] **Step 3: Commit** (`go/image: ship the config template at /etc/cassandra-reaper (CFG-03)`).

### Task 5: Docs, ledger rows, self-review

- [ ] **Step 1:** In `go/docs/configuration.md` (started by CFG-05), add a short "Docker mode"
  paragraph only if the file already has a section where it belongs; otherwise leave the docs to
  CFG-15/18 and say so in the report. Nothing is user-visible yet.
- [ ] **Step 2:** Add to `go/docs/tickets/cfg/LEDGER.md` "Java sources synced": a row for
  `internal/config/image/cassandra-reaper.yml` and one for `internal/config/testdata/java-image/*`
  and `testdata/image/*.out` (bash 5 in `bash:5`, busybox sed), master `86623305`.
- [ ] **Step 3:** Forward notes, in the tickets themselves ("Note from CFG-03" sections):
  - **CFG-04:** the `java-image` directory, `render.sh` and the capture tool exist; CFG-04 adds
    the CI job, the tree comparison, the operator environments and the "every variable once"
    matrix, and may reuse the tool. Any rule the captures refined.
  - **CFG-15:** pass `ImageEnv(os.LookupEnv)` to `RenderImageConfig` and `Substitute`; read the
    template with `LoadImageTemplate(ImageTemplatePath)`; `JMX_ADDRESS_TRANSLATOR_*` has no
    `REAPER_` prefix and is not in `SupportedVars`/`IgnoredVars` (check `IsKnownVar` users);
    `REAPER_SERVER_TLS_ENABLE` is "any non-empty value".
- [ ] **Step 4:** `cd go && make lint test build`; all green.
- [ ] **Step 5:** Self-review against the ticket's acceptance criteria and the Review Focus;
  fix what it finds.
- [ ] **Step 6: Commit** (`go/docs: CFG-03 notes and synced sources`).

## Report

Status `done` or `blocked`, head commit, deviations from Java (expected: none), every rule a
capture refined, judgment calls, and notes for later tickets.
