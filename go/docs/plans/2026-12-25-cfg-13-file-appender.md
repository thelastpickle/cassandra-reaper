# CFG-13 File appender with rotation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a `file` appender writes its log file and rolls, compresses and prunes archives as
logback 1.5.34 does under Dropwizard 5.0.2's `FileAppenderFactory`, so Java's packaged sample
(`reaper.log` plus 99 daily `reaper-<date>.log.gz`) behaves the same in Go.

**Architecture:** `internal/logging` gets a file `Sink` (`file.go`) built by `builder.appenders`
for `Type == "file"`, one per distinct file (so two appenders on one file share the sink and its
lock), added to `core.sinks`, which the `io.Closer` closes. The sink holds a rolling policy chosen
exactly as `FileAppenderFactory.buildAppender` chooses logback's:
1. `archive: false`: a plain append-mode file, never rolled;
2. `archive: true`, `maxFileSize` set and the pattern has no `%d`: **fixed window**
   (`FixedWindowRollingPolicy`, indexes 1..`archivedFileCount`, capped at 20 as logback caps it,
   triggered by size);
3. `archive: true`, no `maxFileSize`: **time based** (`TimeBasedRollingPolicy`, history
   `archivedFileCount` periods, `totalSizeCap`);
4. `archive: true`, `maxFileSize` and `%d`: **size and time** (`SizeAndTimeBasedRollingPolicy`,
   `%i` restarting at 0 each period).
The file-name pattern (`%d{...}` with its optional zone and `aux`, `%i`, literals, the `.gz` /
`.zip` suffix) is parsed by a small port of logback's `FileNamePattern`, reusing CFG-12's date
formatting for `%d`. A clock is injected for tests. `config.Startup` returns the closer, and
`cmd/reaper` closes it after the server has stopped.

**Tech Stack:** Go stdlib (`os`, `compress/gzip`, `archive/zip`, `time`). Java oracle: the master
jar `/private/tmp/claude-501/s/742683860893/scratchpad/master/src/server/target/cassandra-reaper-5.3.0-SNAPSHOT.jar`
(master `86623305`, logback-core 1.5.34), JDK 17. Sources: logback-core 1.5.34 in
`/private/tmp/claude-501/s/834041572454/scratchpad/lbcoresrc` (`ch/qos/logback/core/rolling` and
`rolling/helper`), logback-classic in `.../scratchpad/lbsrc`, dropwizard-logging 5.0.2 in
`/private/tmp/claude-501/s/742683860893/scratchpad/dwlog` (`FileAppenderFactory`). The packaged
sample is `/private/tmp/claude-501/s/742683860893/scratchpad/master/src/packaging/resource/cassandra-reaper.yaml`.

**Spec:** `go/docs/specs/2026-12-22-yaml-config-file-design.md` (Logging), ticket
`go/docs/tickets/cfg/CFG-13-file-appender.md` (its notes from CFG-11 and CFG-12 are binding),
ledger `go/docs/tickets/cfg/LEDGER.md`, CFG-12's plan and merged `pattern*.go`.

## Global Constraints

- Shared names: CFG-11's `logging.FileAppender` fields, `Sink`, `NewHandler` (signature
  unchanged); CFG-12's date code in `pattern_date.go` (`newDateFormat(opts []string, sys systemZone)`,
  `parseDatePattern`, `(*dateFormat).format`, `javaZoneID`): reuse it for `%d{pattern, zone}` in
  file names, never a second date formatter. Formatters of file appenders come from
  `b.format(a)` (`handler.go`), as console appenders' do (CFG-12 note).
- **Docker mode does not change.** Env mode has no file appender; its bytes stay as they are.
- **A test that disagrees with a Java capture is a finding: never change an expected value to
  match Go.**
- No new module (no `.xz`: the jar has no `org.tukaani`, so Java cannot write it either; Go
  refuses the suffix naming it).
- `make lint test build` green in `go/`, formatted with `GOTOOLCHAIN=go1.26.12 go fmt ./...`;
  `git status --ignored` before each commit. Mutation ≥ 90 % on `internal/logging` and
  `internal/config`.
- Commit prefix `go/logging:` (or `go/config:`, `go/docs:`); each message ends with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Work on branch `cfg-13-file-appender`. Do not merge or push.
- Existing `internal/logging` test helpers (reuse, never redeclare): run
  `grep -h '^func \|^type ' go/internal/logging/*_test.go` first and list them in your notes.

## Facts settled from the sources (Task 1's captures win)

1. **Triggers.** Time based: on each write, if the clock is at or past the next period boundary,
   roll first, then write the record to the new file (`isTriggeringEvent` before `subAppend`).
   The period's start at startup is the existing file's last-modified time when the file exists
   (`TimeBasedFileNamingAndTriggeringPolicyBase.start`), so a server restarted the next day rolls
   yesterday's file on its first write, under yesterday's name. Size: roll when the active file's
   length is `>= maxFileSize` before the write. Logback checks size at most every 60 ms
   (`SimpleInvocationGate`); Go checks on every write (deviation: Go's files never exceed the cap
   by more than one record; record it).
2. **Periodicity** comes from the `%d` date pattern (`RollingCalendar.computePeriodicityType`:
   the smallest unit whose change changes the formatted name), in the `%d`'s zone (system zone
   when none). `%d` alone is `yyyy-MM-dd` (daily). A second `%d{..., aux}` only names; the first
   non-aux `%d` drives rollover. More than one non-aux `%d` is refused by logback: capture it.
3. **Names.** Time based without `currentLogFilename`: the active file is the pattern's name for
   the current period (no rename on rollover). With one: rename the active file to the period's
   archive name (`RenameUtil`, falling back to copy when rename fails across devices), then
   compress if the suffix asks. `%i` in size-and-time restarts at 0 each period and, at startup,
   continues after the highest existing index of the current period (`SizeAndTimeBasedFNATP`).
   Fixed window shifts `N-1 → N` down to `1 → 2` (dropping index `maxIndex`), then renames the
   active file to index 1 and compresses it.
4. **Compression.** `.gz`: gzip of the file, the uncompressed name being the pattern without
   `.gz`; `.zip`: one entry named after the pattern without `.zip` with the date (and index)
   filled in (`ZipCompressionStrategy`, `zipEntryFileNamePattern`). Time-based compression is
   asynchronous in logback; Go compresses in a goroutine too, and `Close` waits for it.
5. **Retention.** `archivedFileCount` is `maxHistory` for the time policies: the number of
   **periods** kept, archives older than that are deleted on each rollover (including several
   `%i` files of one period); 0 means unbounded (`UNBOUNDED_HISTORY`). `totalSizeCap`
   (`> 0`) deletes the oldest archives until the total fits, after the history pass; 0 means
   none. Logback's `cleanHistoryOnStart` is false (Dropwizard never sets it): nothing is pruned
   at startup. For the fixed window, `archivedFileCount` is `maxIndex` (min index 1), capped at
   20 with a warning in logback: capture it, and Go warns the same at decode time (a `Warning` at
   `...archivedFileCount`) and caps.
6. **Opening.** Append mode; missing parent directories are created
   (`FileUtil.createMissingParentDirectories`). A file that cannot be opened: logback marks the
   appender failed and Dropwizard starts anyway; capture it. Go returns an error from
   `NewHandler` naming the appender path and the file (refusing to start beats losing every line
   silently; record the deviation if Java starts).
7. **Appenders under `loggers`** (CFG-11 note): Dropwizard binds them without Bean Validation.
   Go runs the same five `@ValidationMethod` checks when `NewHandler` builds such an appender and
   returns an error at its path; capture what Java does (expected: the appender fails in logback
   and the logger's lines go nowhere) and list the deviation.

## Review Focus

1. **Rollover boundaries** in the `%d`'s zone across a DST change (`Europe/Paris`, last Sunday of
   March and of October) for daily and hourly patterns: one archive per period, names as Java's.
2. **Restart**: an existing `reaper.log` last modified yesterday rolls on the first write; an
   existing `%i` series continues; nothing is pruned at start.
3. **Concurrency**: many goroutines writing through two appenders on the same file and through
   the root and a logger, with rollovers in the middle: no lost or torn lines, every line in
   exactly one file (`-race -count=10`).
4. **Close**: flushes, waits for pending compression, closes every file, is idempotent, and a
   write after `Close` returns an error (never panics).
5. **Failure while rolling** (rename or compression fails): logback keeps writing to the active
   file and reports the error; Go keeps writing and reports once to stderr through the handler's
   error path, never through the logger it serves (no recursion).

---

## File Structure

| File | Responsibility |
|---|---|
| `go/internal/logging/file.go` | the file sink, opening, the three policies, `Close` |
| `go/internal/logging/filename.go` | `FileNamePattern`: `%d`, `%i`, periodicity, archive listing |
| `go/internal/logging/compress.go` | gzip and zip of a finished file |
| `go/internal/logging/handler.go` | `builder.appenders` builds file sinks, one per file |
| `go/internal/logging/testdata/rolling/` | Java captures: file trees after scripted runs |
| `go/internal/config/startup.go` | `Startup` returns the closer |
| `go/cmd/reaper/` | closes it after shutdown |
| `go/docs/configuration.md` | the file appender rows |

---

### Task 1: Java captures

**Files:**
- Create: `go/internal/logging/testdata/rolling/Rolling.java`, `capture.sh`, `*.tree`

- [ ] **Step 1: Read** `FileAppenderFactory.buildAppender` and logback-core's `rolling` package
  (the classes named above). Note every disagreement with the facts above.
- [ ] **Step 2: Write `Rolling.java`**: builds the appender exactly as
  `FileAppenderFactory` does (instantiate `FileAppenderFactory` from the jar, set its fields,
  call `build` with a `LoggerContext`, a layout of `%msg%n`), with the policies' clocks driven by
  `setCurrentTime` on the triggering policy where logback allows it (time-based), else by real
  sleeps kept short (size). It runs a script of (time, message) writes into a temp directory and
  prints the resulting tree: each file's name, size, and content (decompressed for `.gz`/`.zip`,
  with the zip entry names). `capture.sh` runs every scenario and writes `<scenario>.tree`.
- [ ] **Step 3: Scenarios:** the packaged sample's appender over three days; `archive: false`;
  daily without `currentLogFilename`; hourly `%d{yyyy-MM-dd-HH}`; `%d{yyyy-MM-dd,UTC}` with
  `-Duser.timezone=Europe/Paris`; DST days in `Europe/Paris`; size and time with `%i` and
  `maxFileSize: 1KiB`; fixed window with `maxFileSize` and no `%d`, `archivedFileCount` 3 and 25
  (the cap); `.zip`; `archivedFileCount: 2` pruning; `archivedFileCount: 0`; `totalSizeCap`;
  restart with an old active file; restart in the middle of an `%i` series; two `%d` without aux;
  a `%d` plus `%d{yyyy,aux}`; a parent directory that does not exist; an unwritable directory; a
  logger-level file appender with `archive: true` and no pattern (run the jar's server for this
  one, memory storage, ports 18080/18081, then
  `pkill -f "cassandra-reaper-5.3.0-SNAPSHOT.jar server"`).
- [ ] **Step 4:** Run, commit (`go/logging: Java captures for file appenders (CFG-13)`), with the
  master commit in the message.

### Task 2: File name patterns

**Files:**
- Create: `go/internal/logging/filename.go`, test `filename_test.go`.

**Interfaces:**
- Produces (unexported): `fileNamePattern` with `parseFileNamePattern(p string) (*fileNamePattern, error)`,
  `name(t time.Time, i int) string`, `withoutCompression() string`, `compression() string`
  (`""`, `"gz"`, `"zip"`), `periodStart(t time.Time) time.Time`, `nextPeriod(t time.Time) time.Time`,
  `hasDate`, `hasIndex`.
- [ ] **Step 1: Failing tests:** names from the captures; periodicity per date pattern
  (millisecond to month; DST); the refusals (`.xz`, two non-aux `%d`, `%i` twice, an unknown
  word) naming what is wrong.
- [ ] **Step 2:** FAIL; implement (port `FileNamePattern` and `RollingCalendar` from the
  1.5.34 source); PASS; `FuzzFileNamePattern` (never panics; a parsed pattern's `nextPeriod` is
  strictly after its input). Commit (`go/logging: archive file name patterns (CFG-13)`).

### Task 3: The file sink and its policies

**Files:**
- Create: `go/internal/logging/file.go`, `compress.go`, tests `file_test.go`.
- Modify: `go/internal/logging/handler.go`, `handler_test.go` (`TestNewHandler_fileAppender`
  changes meaning: it now writes the file; say so in the commit).

**Interfaces:**
- `newFileSink(f FileAppender, clock func() time.Time) (Sink, error)`; `builder.appenders`
  builds one per `filepath.Clean(CurrentLogFilename)` (or per pattern when it is empty), sharing
  it between appenders; errors at `<appender path>` naming the file.
- [ ] **Step 1: Failing tests** (fake clock, `t.TempDir()`), each checked against its capture's
  tree: daily rollover; size rollover with `%i`; fixed window and its cap; gzip and zip readable
  afterwards; retention by count and by `totalSizeCap`; `archivedFileCount: 0`; `archive: false`
  never rotating; restart cases; parent directories created; DST; Review Focus 3 to 5.
- [ ] **Step 2:** FAIL; implement; PASS; `go test -race -count=10 ./internal/logging`.
- [ ] **Step 3: Commit** (`go/logging: file appenders with rotation (CFG-13)`).

### Task 4: The closer, validation under `loggers`, the packaged sample

**Files:**
- Modify: `go/internal/config/startup.go`, its callers in `go/cmd/reaper`, tests;
  `go/internal/config/logging_keys.go` (the fixed-window cap warning).

**Interfaces:**
- `Startup(environ []string, logOut io.Writer) (*Config, *slog.Logger, io.Closer, error)`;
  `cmd/reaper` closes it last, after the HTTP servers and the engine have stopped, so shutdown
  lines reach the file. Update the ledger's shared-names table if the signature is listed there
  (and add the row if not: CFG-15 and CFG-16 call `Startup`).
- [ ] **Step 1: Failing tests:** `TestStartup_returnsCloser`; the CFG-11 classification rows for
  logger-level file appenders now produce `NewHandler` errors with the captured outcome; an
  end-to-end test that reads the packaged sample's `logging` block (copy it into
  `go/internal/logging/testdata/rolling/sample-logging.yml`, with the path pointed at a temp dir),
  builds the handler with a fake clock over three days, and checks `reaper.log` plus
  `reaper-<date>.log.gz` names and contents against the capture.
- [ ] **Step 2:** FAIL; implement; PASS. `go test ./...`.
- [ ] **Step 3: Commit** (`go/config: close the log files at shutdown (CFG-13)`).

### Task 5: Docs, notes, self-review

- [ ] **Step 1:** `go/docs/configuration.md`: the file appender rows (each field's effect in Go,
  the policy table above, the size-check deviation, `.xz` refused, the fixed-window cap).
  `bufferSize` and `immediateFlush` stay warned: Go writes each line unbuffered, which is
  `immediateFlush: true`; if `immediateFlush: false` now changes nothing visible, keep it warned.
- [ ] **Step 2:** Forward notes ("Note from CFG-13") in CFG-14 (request-log file appenders reuse
  the same sink and sharing rule), CFG-16 (file mode's `Startup` closer, the packaged sample
  writes `/var/log/cassandra-reaper`, which must exist or be creatable), CFG-18 (an e2e case
  for log files).
- [ ] **Step 3:** `cd go && make lint test build`; mutation ≥ 90 %.
- [ ] **Step 4:** Self-review against the acceptance criterion (name the test) and the Review
  Focus.
- [ ] **Step 5: Commit** (`go/docs: CFG-13 file appenders and notes`).

## Report

Status `done` or `blocked`, head commit, deviations from Java, the facts above that the captures
corrected, judgment calls, notes for later tickets, mutation scores.
