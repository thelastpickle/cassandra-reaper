# Jackson captures

How Reaper's Java build loads `cassandra-reaper.yml`, recorded so that `yamldoc` can be tested
against it (`capture_test.go`). Each `<case>.yml` is a small configuration file; `<case>.out` is
what Java made of it:

- `OK`, then `<path>=<value>` for each path named in the file's first line
  (`# probe: <path>, ...`), as `String.valueOf` prints the getter's value. A path ending in
  `@level` prints the logback level `DefaultLoggingFactory.toLevel` gives for the text; `@class`
  the bound class; `@configure` runs the logging factory's `configure` as Dropwizard does at
  startup; `logback:<name>@<attr>` then reads a logback logger (see `Capture.java`).
- `ERROR`, then the exception message (Dropwizard's `ConfigurationParsingException`, a
  validation error, or another exception).

Source: Reaper master commit `86623305` (Dropwizard 5.0.2, Jackson 2.21, SnakeYAML 2.5,
logback 1.5), Java 17.

## Regenerating

1. Build the jar from a master checkout, with Java 17:
   `mvn -pl src/server package -DskipTests -Denforcer.skip=true`.
2. In this directory: `./cases.sh .` writes the `.yml` files, then
   `./capture.sh <checkout>/src/server/target/cassandra-reaper-<version>.jar [dir]` writes the `.out`
   files. `Capture.java` loads each file exactly as `ReaperApplication check <file>` does
   (same bootstrap, same configuration factory), but prints the probed values.

A Go test that disagrees with a capture is a finding: never edit a `.out` file by hand.
