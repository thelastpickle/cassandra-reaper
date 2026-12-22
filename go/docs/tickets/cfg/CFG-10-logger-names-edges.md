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
