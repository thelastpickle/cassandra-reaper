# Substitution captures

What Reaper's Java build hands to Jackson after `${VAR}` substitution, recorded so that
`config.Substitute` and `config.DecodeSource` can be tested against it (`substitute_test.go`).

`ReaperApplication.initialize` wraps the file source in a `SubstitutingSourceProvider` with
`EnvironmentVariableSubstitutor(false)` (non-strict), then wraps that in a second one with
`EnvironmentVariableSubstitutor()` (strict). Each provider decodes the bytes as UTF-8
(`new String(bytes, UTF_8)`), substitutes, and encodes back.

- `<case>.in` is a file's bytes (written by `cases.sh`).
- `<case>.out` is either `OK`, a newline and the bytes the chain returned, or `ERROR`, a newline,
  the exception's simple class name, a newline and its `getMessage()` (no final newline).
- `env` is the environment every case runs in (one `NAME=value` per line, plus `PATH` and
  `JAVA_HOME`); `<case>.env` replaces it for that case.

Source: Reaper master commit `86623305` (Dropwizard 5.0.2, commons-text 1.15.0), OpenJDK 17.

## Regenerating

1. Build the jar from a master checkout, with Java 17:
   `mvn -pl src/server package -DskipTests -Denforcer.skip=true`.
2. In this directory: `./cases.sh` writes the `.in` and `.env` files, then
   `./capture.sh <checkout>/src/server/target/cassandra-reaper-<version>.jar` writes the `.out`
   files (one JVM per case, about two minutes). `Substitute.java` opens each file through
   `bootstrap.getConfigurationSourceProvider()` after `ReaperApplication.initialize`.

A Go test that disagrees with a capture is a finding: never edit a `.out` file by hand.
