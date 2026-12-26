# CFG-03: Render the image's config from `REAPER_*`

**Estimate:** 2d · **Depends on:** CFG-01, CFG-02 · **Spec:** Pipeline ("Rendering the template", "The image's template file")

## Why
In Docker mode Go must build the same `cassandra-reaper.yml` that Java's `entrypoint.sh` builds,
then read it like any hand-written file. This is what lets one path serve both modes.

## Scope
- Copy master's `src/server/src/main/docker/cassandra-reaper.yml` into the module as an
  embedded file, for example `internal/config/image/cassandra-reaper.yml`. Record its source
  commit in a header comment and in the ledger. It is synced like the SQLite migrations.
- `config.ImageTemplatePath = "/etc/cassandra-reaper/cassandra-reaper.yml"`. When that file
  exists, it is the template; otherwise the embedded copy is. `go/Dockerfile` ships the
  template at that path, as the Java image does. Extend `dockerfile_test.go`.
- `config.RenderImageConfig(template []byte, env func(string) (string, bool)) ([]byte, error)`.
  It returns the template followed by the blocks the scripts append, in `entrypoint.sh`'s order:
  - `configure-authentication.sh`;
  - `configure-persistence.sh`: the `JMX_ADDRESS_TRANSLATOR_*` blocks, the `cassandra` branch
    including auth, ssl and the `REAPER_CASS_ADDRESS_TRANSLATOR_*` blocks, and the `memory`
    branch;
  - `configure-metrics.sh`;
  - `configure-server.sh`, with and without TLS.

  `configure-jmx-credentials.sh` is left out (spec): its settings are warned about anyway.
- Reproduce the shell exactly:
  - `[ -n ]` and `[ -z ]`;
  - exact string comparison (`"true" = "${X}"`), and `case` on `REAPER_STORAGE_TYPE`, which is
    case-sensitive;
  - `sed 's/"/\\"/g'` quote escaping, applied only where the scripts apply it;
  - the `IFS` splits of the mapping variables;
  - values pasted unquoted.
- Unset variables take the Java Dockerfile `ENV` defaults, which are already in `vars.go`
  (`SupportedVars`, `IgnoredVars`, `ImageDefault`). Add any default the scripts read that is
  missing there.
- `${…}` placeholders stay in the output. `Substitute` (CFG-02) resolves them later, against
  the same environment plus those defaults.

## Tests
- Golden renders, one per branch: TLS on and off, read user on and off, memory and cassandra
  storage, metrics on and off, address-translator mappings, and values containing `"`, `:` and
  the empty string.
- The template is read from `ImageTemplatePath` when that file exists. Use an injectable path in
  tests.
- `FuzzRenderImageConfig`.

## Acceptance criteria
- Each golden render, after `Substitute` and `yamldoc.Parse`, gives the expected tree.
- The Go image contains `/etc/cassandra-reaper/cassandra-reaper.yml`, readable by uid 1001.

## Note from CFG-01

- **Aliases and merge keys are not resolved, as in Java.** An alias reads as a string holding the
  anchor's name, and `<<` is an ordinary key. Only the first document of a file is read. YAML 1.1
  words (`yes`, `off`) are booleans, and `010` is octal. Strings read numbers as Jackson prints them
  (`1e3` gives `"1000.0"`).
- **Paths use Jackson's form:** `server.applicationConnectors.[0].port`. Map them back to `REAPER_*`
  variables in that form.

## Note from CFG-02

- **An empty variable stays empty.** A variable set to `""` does not fall back to its default:
  `${REAPER_X:-def}` gives `""`, so in YAML `k: ${REAPER_X:-def}` becomes `k: `, which is null.
- **Values go in verbatim, then the second pass substitutes them again.** `$` in a value stays
  (`p$$q`). A value of `$${A}` reaches the second pass as `${A}` and is filled in.
- **A variable name runs to the first `}`.** `${A:-${B}}` works only because of the second pass.
  `${A:-${UNSET}}` gives `alpha}`.
- **Substitution ignores YAML.** It runs inside comments, quotes and keys, so an undefined `${X}`
  in a comment is an error.
