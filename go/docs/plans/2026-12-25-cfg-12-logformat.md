# CFG-12 logback `logFormat` patterns Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** every appender formats its lines with its own logback `logFormat`, as logback 1.5.34
under Dropwizard 5.0.2's `DropwizardLayout` does, byte for byte for the image default
(`%-6level [%d] [%t] %logger{5} - %msg %n`) and Dropwizard's default
(`%-5p [%d{ISO8601,%dwTimeZone}] %c: %m%n%dwREx`). Env mode (`LogFormat == ""`) keeps today's
`slog.TextHandler` bytes until CFG-15.

**Architecture:** `logging.ParsePattern(pattern, zone)` compiles a pattern once into a list of
converters (literal, level, date, thread, logger, message, newline, throwable), each with
logback's format modifiers, and returns a `Formatter`. `NewHandler` builds each appender's
formatter from `a.LogFormat` and `a.TimeZone` (shared per (pattern, zone) as today), and keeps
`textFormatter` for `LogFormat == ""`. `config.decodeAppender` calls `ParsePattern` so that a
pattern Go cannot print is refused at its path (`logging.appenders.[0].logFormat`) when the file
is read, not when the server starts.

**Tech Stack:** Go stdlib only (`log/slog`, `time`). Java oracle: the master jar
`/private/tmp/claude-501/s/742683860893/scratchpad/master/src/server/target/cassandra-reaper-5.3.0-SNAPSHOT.jar`
(master `86623305`, logback-classic and logback-core 1.5.34, Dropwizard 5.0.2), JDK 17. Sources:
logback-classic 1.5.34 in `/private/tmp/claude-501/s/834041572454/scratchpad/lbsrc`,
logback-core 1.5.34 in `/private/tmp/claude-501/s/834041572454/scratchpad/lbcoresrc`,
dropwizard-logging 5.0.2 in `/private/tmp/claude-501/s/742683860893/scratchpad/dwlog`.

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` (Logging), ticket
`go/docs/tickets/cfg/CFG-12-logformat.md` (its notes from CFG-09 and CFG-11 are binding), ledger
`go/docs/tickets/cfg/LEDGER.md`.

## Global Constraints

- Shared name fixed by the ledger, exactly:
  `logging.ParsePattern(pattern string, zone *time.Location) (Formatter, error)`. The
  `Formatter` contract is CFG-11's: `Format(r slog.Record, logger string) []byte`, the record
  already merged (With attributes, groups applied, then the record's own), `logger` "" for the
  root.
- **Docker mode's log bytes do not change.** Env mode sets `LogFormat: ""`; that path keeps
  `textFormatter`, and `TestPlaceholder_*` and `cmd/reaper`'s `TestServer_everyRecordNamed` pass
  unchanged.
- **A test that disagrees with a Java capture is a finding: never change an expected value to
  match Go.** Byte equality with Java is required everywhere except `%t` (Go prints the
  `thread` attribute or `main`) and the throwable words (Go has an error value, not a stack).
- No new module. `make lint test build` green in `go/`, formatted with
  `GOTOOLCHAIN=go1.26.12 go fmt ./...` (CI's gofmt). Check `git status --ignored` before each
  commit: `testdata` must not be ignored. Mutation ≥ 90 % (`make mutation PKG=internal/logging`
  and `PKG=internal/config`, as CI runs them).
- Commit prefix `go/logging:` (or `go/config:`, `go/docs:`); each message ends with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Work on branch `cfg-12-logformat`. Do not merge or push.
- Existing `internal/logging` test helpers (reuse, never redeclare): `sliceWriter`, `errWriter`,
  `tagFormatter`, `tagFormatters`, `console`, `testHandler`, `lines`, `closeWriter`,
  `failWriter`, `setDefault`, `decode`, `envConfig`, `step`, `with`, `group`, `checkTree`,
  `importNames`, `calledFunc`, `checkFile`.

## Facts settled from the sources (check them in Task 1's captures)

These come from reading logback 1.5.34 and Dropwizard 5.0.2. The captures win where they
disagree; record any disagreement in the report.

1. **`%d` without a zone option uses the JVM's system zone** (`DateConverter`: a null `zoneId`
   means `ZoneId.systemDefault()`), not the appender's `timeZone`. The appender's zone reaches a
   pattern only through `%dwTimeZone`, which `AbstractAppenderFactory.buildLayout` replaces
   textually with `timeZone.getID()` everywhere in the pattern before logback parses it. So the
   image default `[%d]` prints the container's zone. Go: a zone-less `%d` uses `time.Local`,
   read when the pattern is parsed. For tests, an unexported
   `parsePattern(pattern string, zone, local *time.Location)` takes the system zone explicitly;
   `ParsePattern` passes `time.Local`.
2. **Date patterns are `java.time.DateTimeFormatter` patterns** (logback 1.5's
   `CachingDateFormatter`), not `SimpleDateFormat`. No option, or `ISO8601`, is
   `yyyy-MM-dd HH:mm:ss,SSS`; `STRICT` is `yyyy-MM-dd'T'HH:mm:ss,SSS`. The second option is a
   zone (`ZoneId.of`, strict: an unknown ID is not GMT as with `TimeZone`), the third a locale.
   Support the letters `y u M d H h m s S a E Z X x` (counts as `DateTimeFormatter` reads them,
   capture each), `'literal'`, `''`, and the punctuation that is not a letter. Refuse any other
   letter by name (`%d pattern letter 'Q' is not supported`). Refuse a locale option other than
   an English one (`en`, `en-US`, ...), since `a` and `E` would then differ. Zone options: what
   `ZoneId.of` accepts that Go can hold: region IDs (`time.LoadLocation`, with the same
   capital-letter check as `config.javaTimeZone`), `Z`, `UTC`, `GMT`, `UT`, offsets `+h`,
   `+hh`, `+hh:mm`, `+hhmm`, `+hh:mm:ss`, and the `UTC`/`GMT`/`UT` prefixed forms; anything
   else is refused naming the zone. Capture what Java does with an unknown zone and a bad date
   pattern (expected: `DateConverter` falls back to ISO8601 on `IllegalArgumentException`, and a
   `ZoneRulesException` fails the converter). If Java falls back silently, Go still refuses:
   that is a refusal under the spec's rule (the format would differ), list it in the report.
3. **`%dwTimeZone` with `time.Local`** (`timeZone: system`): `Location.String()` is `Local`, not
   a Java ID. Inside a `%d` zone option, the substituted text resolves back to `time.Local`
   (use an internal marker, not the string `Local`). Elsewhere in a pattern it prints the zone's
   name; for `time.Local` print `Local` and record it as a deviation (Java prints the system ID).
4. **Implicit throwable.** logback's `EnsureExceptionHandling` appends `%ex` to a pattern that
   has no throwable converter (`%ex`, `%exception`, `%throwable`, `%xEx`, `%xException`,
   `%xThrowable`, `%rEx`, `%rootException`, the `%dw*` six, `%nopex`, `%nopexception`). Port it:
   such a pattern prints the error line too. `%nopex` prints nothing and turns the implicit one
   off.
5. **Throwable output in Go.** A record's top-level `error` attribute is its throwable. When it
   has none, every throwable word prints nothing. When it has one: `%ex`, `%exception`,
   `%throwable`, `%xEx`, `%xException`, `%xThrowable`, `%rEx`, `%rootException` print the
   error's text and a newline; the `%dw*` words (Dropwizard's `Prefixed*` converters) print each
   line of the text prefixed with `! `, each followed by a newline. Capture Java's output for an
   exception with and without a cause to show the shape in the docs, but do not compare bytes.
   The `error` attribute is then not repeated by `%msg`.
6. **`%msg`, `%m`, `%message`:** the record's message, then ` key=value` for each attribute in
   the record's order, except the top-level `logger` (`LoggerAttr`), `thread` (`ThreadAttr`) and
   `error` attributes. Group members print as `group.key`, values quoted exactly as
   `slog.TextHandler` quotes them (reuse a `TextHandler` with `ReplaceAttr` dropping time, level
   and msg, or port its rules; a test compares with `TextHandler` for every value kind).
   Empty groups print nothing.
7. **`%logger`, `%lo`, `%c`:** the logger name; the root logger (name "") prints `ROOT`.
   `{n}`: `n == 0` is the part after the last dot (`ClassNameOnlyAbbreviator`); `n > 0` is
   `TargetLengthBasedClassNameAbbreviator` (port it line by line from the 1.5.34 source).
8. **`%level`, `%le`, `%p`:** `TRACE` below `slog.LevelDebug`, `DEBUG` below `slog.LevelInfo`,
   `INFO` below `slog.LevelWarn`, `WARN` below `slog.LevelError`, `ERROR` from there.
9. **`%t`, `%thread`:** the record's top-level `thread` attribute's value (its `String()`), else
   `main` (ledger decision). Nothing sets `thread` in this ticket.
10. **`%n`** is `\n`. **Modifiers** (`FormatInfo`): `-` left-justifies, a minimum width pads with
    spaces, `.max` truncates keeping the right end, `.-max` keeping the left end. **Escapes**:
    `\%`, `\{`, `\}`, `\\`; `%` at the end; options in `{...}` with commas and quotes as
    logback's `OptionTokenizer` reads them. Port the tokenizer and parser rules from
    `ch.qos.logback.core.pattern.parser` (Parser, TokenStream, OptionTokenizer) rather than
    guessing.
11. **Refused words.** Every other conversion word logback 1.5.34 knows (the keys of
    `PatternLayout.DEFAULT_CONVERTER_SUPPLIER_MAP`, logback-core's composite words such as
    `%replace`, `%black` and the other colours, `%highlight`, and `%dwTimeZone` once
    substituted is never left), and composite groups `%(...)`, are errors naming the word:
    `logFormat: %X is not supported by Go Reaper`. A word logback does not know (Java prints
    `%PARSER_ERROR[word]`) is refused too. Capture Java for one known-but-refused word and one
    unknown word.
12. **`%dwTimeZone` is substituted before parsing**, so `%dwTimeZoneX` becomes `<ID>X`, as in
    Java.

## Review Focus

1. **The image default and Dropwizard's default**, byte for byte against Java, at a timestamp
   with milliseconds `005` and `999`, in UTC and in `Europe/Paris` (summer and winter), for every
   level, a logger name longer than the abbreviation target, and the root logger. Task 2.
2. **Abbreviation** against the Java table for names with 1 to 6 segments, segments of length 1,
   targets 0, 1, 5, 10, 20, 36, a name already shorter than the target, and a trailing dot.
3. **Modifiers** on every word: `%-6level`, `%6level`, `%.3level`, `%.-3level`, `%10.20logger`,
   `%-10.-3msg`, with multi-byte runes (logback counts UTF-16 units; Go must count the same way,
   so a test covers a non-BMP rune and a two-byte rune).
4. **Parse errors** name the word or the position, never a value from the record.
5. **Concurrency:** formatters are shared between goroutines; no state is mutated in `Format`
   (`-race -count=10`).

---

## File Structure

| File | Responsibility |
|---|---|
| `go/internal/logging/pattern.go` | `ParsePattern`, the tokenizer and parser, the converter list, modifiers |
| `go/internal/logging/pattern_date.go` | `%d`: the pattern letters, zone and locale options |
| `go/internal/logging/abbreviate.go` | `TargetLengthBasedClassNameAbbreviator` |
| `go/internal/logging/text.go` | `NewHandler` builds pattern formatters; `textFormatter` stays for `""` |
| `go/internal/logging/handler.go` | `newHandler`'s formatter factory returns `(Formatter, error)` |
| `go/internal/logging/testdata/logback/` | the Java capture program, the patterns, the events and the outputs |
| `go/internal/config/logging_keys.go` | `decodeAppender` refuses a pattern `ParsePattern` rejects |
| `go/docs/configuration.md` | the `logFormat` row: supported words, `%t`, `%d`'s zone, refusals |

---

### Task 1: Java captures

**Files:**
- Create: `go/internal/logging/testdata/logback/Capture.java`, `capture.sh`, `patterns.txt`,
  `events.txt`, `*.out`

- [ ] **Step 1: Read** logback 1.5.34's `PatternLayout`, `PatternLayoutBase`,
  `EnsureExceptionHandling`, `DateConverter`, `CachingDateFormatter`, `LoggerConverter`,
  `NamedConverter`, `TargetLengthBasedClassNameAbbreviator`, `ClassNameOnlyAbbreviator`,
  `MessageConverter`, `LevelConverter`, `LineSeparatorConverter`, `FormatInfo`,
  `FormattingConverter`, and logback-core's `pattern.parser` package; Dropwizard's
  `DropwizardLayout` and `Prefixed*Converter`s. Note every disagreement with the facts above.
- [ ] **Step 2: Write `Capture.java`.** It builds a `LoggerContext` and, per pattern, a
  `DropwizardLayout(context, TimeZone.getTimeZone(zoneArg))` with the pattern set exactly as
  `buildLayout` does (`replace("%dwTimeZone", tz.getID())`, then `setPattern`, `start`). It reads
  `events.txt` (one event per line: epoch millis, level, logger name, message, and optionally an
  exception class and message with an optional cause) and prints, per pattern, the formatted
  lines of every event, plus any logback status errors (`StatusManager`) so refused-in-Java
  patterns show. Thread name: set the event's thread name to `main`. Run with
  `-Duser.timezone=<zone>` for the system zone (two runs: `UTC` and `Europe/Paris`), and
  `-cp` the master jar. `capture.sh` compiles and runs it and writes `<name>.<zone>.out`.
- [ ] **Step 3: Patterns** (`patterns.txt`, one per line with a name): the image default,
  Dropwizard's default (with `%dwTimeZone`, appender zones `UTC`, `Europe/Paris`, `GMT+02:00`,
  `PST`), the samples' `%-6level [%t] %logger - %msg %n` and `%-5level %logger %msg%n`,
  `%-5level %logger: %msg%n`, every word and alias of the supported list once, `%d` with no
  option, `{ISO8601}`, `{STRICT}`, `{HH:mm:ss.SSS}`, `{yyyy-MM-dd'T'HH:mm:ss.SSSZ, UTC}`,
  `{yyyy-MM-dd HH:mm:ss,SSS XXX, Europe/Paris}`, `{EEE, d MMM yyyy h:mm a}`, each supported
  letter at counts 1 to 5, a bad zone, a bad letter; the modifier table of Review Focus 3; the
  abbreviation table of Review Focus 2; escapes; `%` at the end; one known refused word (`%X`)
  and one unknown word; a pattern without throwable words; `%nopex`.
- [ ] **Step 4: Events**: every level; times `1735689600005` (2025-01-01, winter) and
  `1751328000999` (2025-07-01, summer); logger names `io.cassandrareaper.service.RepairRunner`,
  `a`, `a.b.c.d.e.f`, `org.eclipse.jetty.server.Server`, the root (`ROOT`), a name with a
  trailing dot; messages with spaces, quotes, a newline, a non-BMP rune and `é`; one event with
  an exception and a cause.
- [ ] **Step 5:** Run `capture.sh`; commit the inputs and outputs
  (`go/logging: Java captures for logFormat patterns (CFG-12)`). Record the master commit
  (`86623305`) in the commit message.

### Task 2: `ParsePattern`

**Files:**
- Create: `go/internal/logging/pattern.go`, `pattern_date.go`, `abbreviate.go`, tests
  `pattern_test.go`, `abbreviate_test.go`.

**Interfaces:**
- Produces: `ParsePattern(pattern string, zone *time.Location) (Formatter, error)`; unexported
  `parsePattern(pattern string, zone, local *time.Location) (Formatter, error)`;
  `abbreviate(name string, target int) string`.
- [ ] **Step 1: Failing tests:**
  - `TestParsePattern_captures`: for every pattern and event of Task 1, build the Go record
    (message; the `error` attribute for exception events; the logger name), format, compare
    bytes with the `.out` of the same system zone, skipping only the throwable lines (and
    replacing Java's thread `main` with Go's, which is also `main`). Name the captures that are
    skipped and why in a table in the test.
  - `TestAbbreviate`: the Review Focus 2 table, from the captures.
  - `TestParsePattern_modifiers`: Review Focus 3, from the captures.
  - `TestParsePattern_refused`: every refused word, alias and letter gives an error naming it;
    nothing in the error comes from a record.
  - `TestParsePattern_message`: the attribute suffix equals `slog.TextHandler`'s for strings
    needing quotes, empty strings, numbers, bools, durations, times, `error` values not named
    `error`, nested groups, `With` attributes, an empty group; `logger`, `thread` and `error`
    are skipped only at the top level.
  - `TestParsePattern_thread`: `thread` attribute printed; absent prints `main`.
  - `TestParsePattern_throwable`: the plain and `! ` forms, a multi-line error, the implicit
    `%ex`, `%nopex`.
  - `TestParsePattern_dwTimeZone`: substitution, `time.Local` in a `%d` option and outside one.
  - `FuzzParsePattern`: arbitrary patterns never panic; a pattern that parses formats a fixed
    record without panicking, and formatting twice gives the same bytes. Seeds: every pattern
    of `patterns.txt`.
- [ ] **Step 2:** `go test ./internal/logging -run 'ParsePattern|Abbreviate'`: FAIL.
- [ ] **Step 3:** Implement. Compile everything at parse time (date layouts, abbreviation
  target, modifiers); `Format` only appends to a fresh buffer. Width and truncation count UTF-16
  code units, as Java's `String.length()` does.
- [ ] **Step 4:** Same command: PASS; `go test -race -count=10 ./internal/logging`;
  `go test -fuzz FuzzParsePattern -fuzztime 2m ./internal/logging`.
- [ ] **Step 5: Commit** (`go/logging: logback patterns (CFG-12)`).

### Task 3: Wire the formatters and refuse bad patterns

**Files:**
- Modify: `go/internal/logging/handler.go`, `text.go`, `handler_test.go`, `text_test.go`;
  `go/internal/config/logging_keys.go`, its tests; `go/internal/config/testdata/yaml/` if a
  capture needs a new case.

**Interfaces:**
- `newHandler(cfg, stdout, stderr, formatter func(Appender) (Formatter, error))`; a formatter
  error is returned as `<appender path>.logFormat: <error>`. `tagFormatters` in the tests is
  adapted (signature only).
- `NewHandler`: `LogFormat == ""` uses `textFormatter`; anything else
  `ParsePattern(a.LogFormat, a.TimeZone)`.
- `decodeAppender`: after `d.object`, when `d.err == nil` and the appender is not lenient,
  `ParsePattern(a.LogFormat, a.TimeZone)`; an error is `d.refuse(<path>.logFormat, ...)` with a
  message that says Go Reaper does not support it and names the word. When `logFormat` is
  absent the path is still `<path>.logFormat` (the default always parses; a test proves it).
- [ ] **Step 1: Failing tests:** `TestNewHandler_patternFormat` (a console appender with
  `%-5level %logger: %msg%n` prints that layout; with `LogFormat: ""` it prints the
  placeholder); `TestNewHandler_badPattern` (error at the path); in `internal/config`, a
  `TestDecodeLogging_classification` row for `logFormat: '%X'` (refused at
  `logging.appenders.[0].logFormat`) and for a supported pattern (accepted).
  `TestNewHandler_placeholderForEveryFormat` changes meaning: replace it with a test that
  `LogFormat: ""` keeps the placeholder, and say so in the commit message.
- [ ] **Step 2:** FAIL; implement; PASS. `go test ./...`: PASS, with `cmd/reaper`'s and
  `internal/config`'s Docker-mode log assertions unchanged.
- [ ] **Step 3: Commit** (`go/logging: appenders format with their logFormat (CFG-12)`).

### Task 4: Docs, notes, self-review

- [ ] **Step 1:** `go/docs/configuration.md`, the `logFormat` row and a short "Log patterns"
  paragraph: supported words and modifiers; `%t` prints `thread` or `main`; `%d` without a zone
  uses the system zone, as in Java (the container's zone in Docker); `%dwTimeZone`; the
  throwable words print the error text (with `! ` for the `%dw` ones); everything else is
  refused naming the word.
- [ ] **Step 2:** Forward notes ("Note from CFG-12") in CFG-14 (the request log reuses
  `ParsePattern`? It has its own format in Java: say only what this ticket learned), CFG-15
  (Docker mode's console moves from `LogFormat: ""` to the image default; `[%d]` prints the
  container's zone, `time/tzdata` or the image's zone data for `Europe/...` zones; the
  `textFormatter` can go once env mode no longer uses it; a `REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT`
  with a refused word would now stop a container that starts today, which CFG-15 must settle
  with the user), and update the ledger's shared-names
  row if a signature changed.
- [ ] **Step 3:** `cd go && make lint test build`: green. Mutation on `internal/logging` and
  `internal/config` ≥ 90 %.
- [ ] **Step 4:** Self-review against the acceptance criterion ("the image default pattern and
  Dropwizard's default pattern both match Java's captures": name the test rows) and the Review
  Focus.
- [ ] **Step 5: Commit** (`go/docs: CFG-12 log patterns and notes`).

## Report

Status `done` or `blocked`, head commit, deviations from Java, the facts above that the captures
corrected, judgment calls, and notes for later tickets.
