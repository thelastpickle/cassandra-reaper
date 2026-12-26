# CFG-10: Java logger names, part 2 (API, auth, metrics, config, main)

**Estimate:** 1.5d · **Depends on:** CFG-09 · **Spec:** Logging ("Logger names")

## Why
This finishes what CFG-09 started, for the code that takes a `*slog.Logger` through `Options`
instead of calling `slog.Default()`.

## Scope
- `internal/api`, `internal/auth`, `internal/metrics`, `internal/config`, `internal/webui` and
  `cmd/reaper`: each component names its logger after its Java class.
  - Loggers passed in `Options` get `.With(logging.LoggerAttr, "<FQN>")` where the component is
    built.
  - Messages Java emits from Dropwizard or Jetty keep Java's logger, so existing filters still
    match. For example, the "Started connector" lines use Jetty's connector logger at 12.1.10,
    and startup lines use `io.dropwizard.core.server.ServerFactory` (check the names in the 5.0.2
    and Jetty 12.1.10 sources).
- Extend CFG-09's guard test to every package in the module.

## Tests
- A full `cmd/reaper` app test captures every record from startup to shutdown and asserts each
  one carries `LoggerAttr`.

## Acceptance criteria
- The guard test covers the whole module and passes.

## Note from CFG-09

- **Guard:** widen `guardedTrees` in `internal/logging/guard_test.go`. `checkTree` returns
  `file:line: reason`, skips `mgmtapi/gen` and generated files, and follows renamed imports. It
  does not refuse `log.Print*` yet: add that.
- **Tests:** add `func TestMain(m *testing.M) { os.Exit(loggingtest.Install(m)) }` to each newly
  covered package. Replace `slog.SetDefault` in tests with `loggingtest.Capture(t, handler)`.
- **net/http servers and the stdlib `log` package** write through the slog default with no logger
  name ("http: TLS handshake error"). Production servers (api, metrics) need
  `ErrorLog: slog.NewLogLogger(logging.For(<name>).Handler(), slog.LevelInfo)`; Java's name for
  those lines comes from Jetty. Test servers can use `loggingtest.ServerErrorLog()`.
- **Name constants** are `<javaClass>Logger` literals next to the code, even where a metrics
  constant holds the same string. A method that logs through another class's `LOG` takes that
  class's name (for example `clearSnapshot` uses `SnapshotProxy`).
