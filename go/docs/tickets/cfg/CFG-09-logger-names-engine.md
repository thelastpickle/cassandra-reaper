# CFG-09: Java logger names, part 1 (engine, management, storage)

**Estimate:** 1.5d · **Depends on:** — · **Spec:** Logging ("Logger names")

## Why
Per-logger levels, appenders and `%logger` need every log record to carry the name of the Java
class its code was ported from. That way existing `loggers:` entries such as
`io.cassandrareaper.service: DEBUG` keep working.

## Scope
- New package `internal/logging`:
  - `const LoggerAttr = "logger"`.
  - `func For(name string) *slog.Logger`, which returns
    `slog.Default().With(LoggerAttr, name)`, resolved at call time. Never cache it at package
    init: the default logger is set at startup.
- Every log call in `internal/service`, `internal/management/...` and `internal/storage` goes
  through `logging.For("<Java FQN>")`. The name is the class in the file's `// Java:` header,
  for example `io.cassandrareaper.service.RepairRunner`. Go-only code takes the nearest Java
  class's name. Where there is none, use `io.cassandrareaper.<package>`, and list each such
  choice in the ticket report.
- A guard test, modeled on `internal/config/guard_test.go`. It parses these packages' non-test
  sources and fails on any direct `slog.Default()`, `slog.Info|Debug|Warn|Error(...)` call or
  logger built without `LoggerAttr`.
- Add `internal/logging` to the mutation matrix in `.github/workflows/go-quality.yml`.

## Tests
- `For` attaches the attribute and follows a later `slog.SetDefault`.
- The guard test.
- Engine tests that capture logs keep passing (their handlers now see one more attribute).

## Acceptance criteria
- In a full engine test run, every captured record carries `LoggerAttr`.
