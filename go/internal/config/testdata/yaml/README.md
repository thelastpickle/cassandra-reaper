# Captures of Reaper's own keys (CFG-05)

How Reaper's Java build reads the keys of `ReaperApplicationConfiguration` and Dropwizard's
`metrics`, `admin` and `health` blocks, recorded so that `config.FromYAML` can be tested against
it (`yaml_config_test.go`). The format is CFG-01's (`../../yamldoc/testdata/jackson/README.md`):
`<case>.yml` probes getters named on its first line; `<case>.out` is `OK` and the values, or
`ERROR` and Dropwizard's message.

The cases (`cases.sh`):

- `absent_all`: every top-level getter with only the required keys set; `absent_<key>`: a
  nested key absent from an empty block, or a required key missing;
- `null_<key>`: the key set to `~`; `val_<key>`: the key set to a value that is not its default;
- `invalid_*`: Bean Validation, alone and together (Dropwizard sorts the messages);
- the rest: enums, `accessControl.users`, the JMX family, `cryptograph`, `cassandra`,
  `httpClientConfiguration` (Java has no `httpClient` key), `metrics`, `admin`, `health`;
- `server-*` (CFG-07): Dropwizard's `server` block: connectors (`@class` probes name the bound
  connector type), HTTPS keys and their validation, protocol and cipher-suite lists, context
  paths, Jetty tuning, `gzip`, `requestLog`;
- `logging-*` (CFG-11): Dropwizard's `logging` block: levels, `loggers` (strings and objects),
  console and file appenders and their validation, the refused appender types. Logger objects are
  bound only when Dropwizard configures logging at startup, so these cases probe
  `logging@configure` and then logback's loggers (`logback:<name>@level`, `@effective`,
  `@additive`, `@appenders`). `logging-routing.yaml` is a whole Reaper config run with
  `java -jar <jar> server`; `logging-routing.log` is its console output (each appender prints a
  prefix naming it).

Source: Reaper master commit `86623305` (Dropwizard 5.0.2), Java 17.

## Regenerating

From this directory, with the jar built as CFG-01's README says:

    ./cases.sh .
    ../../yamldoc/testdata/jackson/capture.sh <jar> .

To regenerate only some cases (the `server-*` ones, say), run `Capture.java` on those files:
`java -cp <jar> ../../yamldoc/testdata/jackson/Capture.java server-*.yml`.

The "Did you mean?" lists under an unknown key can change order between runs (ties); the tests
read only the path. A Go test that disagrees with a capture is a finding: never edit a `.out`
file by hand.
