# Java's sample configurations (CFG-17)

Byte copies (`cmp`) of every YAML in Java Reaper's master at `86623305`:

- `packaging/`: `src/packaging/resource/*.yaml` (5 files, shipped in the packages);
- `test/`: `src/server/src/test/resources/*.yaml` (13 files, Java's acceptance tests).

`capture.sh <jar>` runs `java -jar <jar> check <name>.yaml` on each (the master jar,
`cassandra-reaper-5.3.0-SNAPSHOT.jar`, Dropwizard 5.0.2, JDK 17 on macOS) from a scratch directory
holding a copy, so names are relative as in Go's test, with this environment:

| Variable | Value |
|---|---|
| `REAPER_AUTH_USER` | `admin` |
| `REAPER_AUTH_PASSWORD` | `admin-pw` |
| `REAPER_READ_USER` | `reader` |
| `REAPER_READ_USER_PASSWORD` | `reader-pw` |
| `REAPER_AUTH_ENABLED`, `JWT_SECRET`, `JWT_TOKEN_EXPIRATION` | unset (the files' defaults apply) |

Substitution also runs in comments: the packaged files' commented-out read-only user needs
`REAPER_READ_USER*` set, in Java as in Go.

`<name>.check` is stdout and stderr, then `exit <code>`. The scratch path reads `<dir>`; times,
object hashes and durations are replaced (`<time>`, `<hash>`, `<n>`), so a re-run gives the same
bytes, except that the asynchronous console appender sometimes loses the final
`Configuration is OK` line. A `left: <file>` line would name a file `check` left in the scratch
directory (none does).

## What `check` runs, and what it does not

`check` is Dropwizard's `CheckCommand`: it reads the file (substitution, Jackson, Bean
Validation) and configures logging, then stops. It does not run `ReaperApplication.run`:
neither `checkConfiguration` nor storage initialization (`InitializeStorage`, which refuses
memory storage without `persistenceStoragePath`). So Go's **read layer** (`DecodeSource`,
`Substitute`, `yamldoc.Parse`, `FromYAML`) is what compares with `check`; Go's **validation
layer** (`validateFile`) has no `check` equivalent, and its refusals carry the ledger's reasons.

Because it configures logging, `check` opens the files' log files: it creates
`/tmp/log/reaper.log` for `test/cassandra-reaper-https-at.yaml`, and prints logback's errors
(and still exits 0) when `/var/log/cassandra-reaper` cannot be created for the packaged files.

## Outcomes

Java's `check` accepts 16 files and refuses 2, both for an unknown key:
`packaging/cassandra-reaper-cassandra.yaml` (`accessControl.jwt.tokenExpirationTime`) and
`test/reaper-cassandra-sidecar3-at.yaml` (`ccassandra`). Go's read layer gives the same outcome
for all 18, and `FromFile` prints Java's message for the two refusals. Go's validation refuses
the 16 others, each for reasons of the ledger: see `java_samples_test.go` (`javaSamples`) and
`go/docs/configuration.md` ("Java's sample files").
