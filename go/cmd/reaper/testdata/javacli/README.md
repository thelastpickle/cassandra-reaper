# Java captures of the file-mode commands (CFG-16)

`capture.sh <jar>` writes each case's `<case>.yml` here and runs the master jar on it
(`cassandra-reaper-5.3.0-SNAPSHOT.jar`, master `86623305`, Dropwizard 5.0.2, JDK 17 on macOS) from a
scratch directory, with relative file names. `<case>.out` is stdout and stderr, `<case>.exit` the
exit code (143: a server that got ready and was stopped with SIGTERM). `migration-valid.exit` also
lists the storage directory after the run.

What the captures show (the expected values of `internal/config`'s and `cmd/reaper`'s file tests):

- **Configuration errors** print as Dropwizard's `ConfigurationException`: the exception's class,
  then `<file> has an error:` and `  * <error>` for one error (`unknown-key`, `bad-yaml`,
  `one-violation`, `empty-file`), or `<file> has the following errors:` and one `  * ` line per
  violation (`two-violations`), then a blank line and the stack trace. `<file>` is the path
  as given on the command line. Go prints the message only.
- **Empty file**: `empty-file`, `empty-file-check` and `comment-only` (a comment and nothing else)
  are refused, `  * Configuration at <file> must not be empty`.
- **Missing file**: `java.io.FileNotFoundException: File nope.yml not found` (message:
  `File <path> not found`). **Directory**: `dir (Is a directory)` (the JDK's
  `FileInputStream` message: `<path> (<reason>)`). No `has an error` header.
- **Substitution**: an undefined variable prints `Cannot resolve variable 'NOPE_X'
  (enableSubstitutionInVariables=false).`, no header (`undefined-var`); `${NOPE_X:-default}`
  takes the default (`default-var` starts).
- **BOM**: a file starting with a UTF-8 BOM starts as the same file without it (`bom`).
- **Relative paths**: `persistenceStoragePath: db` is created under the working directory
  (`valid`: `Created storage directory: <dir>/db`).
- **schema-migration `<file>`** migrates (`reaper.db` created) and exits 0.
- **Extra argument** (`server valid.yml other.yml`): `unrecognized arguments: 'other.yml'`, the
  command's usage, exit 1.
- **The packaged sample** (`packaged-sample`: `check` on `../cassandra-reaper-memory.yaml` as
  shipped, `REAPER_AUTH_USER` and `REAPER_AUTH_PASSWORD` set): refused, `Cannot resolve variable
  'REAPER_READ_USER'`, because substitution also runs in its commented-out read-only user. It
  needs `REAPER_READ_USER` and `REAPER_READ_USER_PASSWORD` set (empty is enough) in Java too.
- **`server` without a file**: Dropwizard builds the default configuration, which fails with a
  NullPointerException on `repairIntensity`, exit 1.
