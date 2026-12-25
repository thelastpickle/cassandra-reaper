# CFG-04: Prove the rendered config equals the Java image's

**Estimate:** 1.5d · **Depends on:** CFG-03 · **Spec:** Verification ("Image equivalence")

## Why
CFG-03 ports shell scripts by hand. The only real proof is running the scripts themselves on the
same variables and comparing the results.

## Scope
- Commit copies of master's `entrypoint.sh` and `configure-*.sh` under
  `internal/config/testdata/java-image/`, with their source commit recorded.
- A harness that runs the scripts' config-writing part with bash for a given environment. The
  scripts write to `/etc/cassandra-reaper/config/`, so either run them in a container, or run a
  path-rewritten copy in a temp dir. Recommendation: the container (`bash:5` image), because it
  keeps the scripts byte-identical. The harness produces the Java file. Go's
  `RenderImageConfig` produces Go's.
- Both files then go through `Substitute` with the same environment and `yamldoc.Parse`. The two
  trees must be equal.
- The matrix covers at least the golden cases of CFG-03, plus the operator's environment from
  `docs/operator-dropin.md` (local storage and cassandra storage) and every `REAPER_*` variable
  set to a non-default value at least once.
- A `make image-equivalence` target, run in CI as a job of `go.yml`, which runs on pull requests.
  GitHub's Ubuntu runners have Docker. `go-e2e.yml` would not do: it does not run on pull requests.

## Acceptance criteria
- Every case is equal. A difference is a CFG-03 bug: fix it there, never in the expected file.
- The job is green in CI.

## Note from CFG-02

- **An empty variable stays empty.** A variable set to `""` does not fall back to its default:
  `${REAPER_X:-def}` gives `""`, so in YAML `k: ${REAPER_X:-def}` becomes `k: `, which is null.
- **Values go in verbatim, then the second pass substitutes them again.** `$` in a value stays
  (`p$$q`). A value of `$${A}` reaches the second pass as `${A}` and is filled in.
- **A variable name runs to the first `}`.** `${A:-${B}}` works only because of the second pass.
  `${A:-${UNSET}}` gives `alpha}`.
- **Substitution ignores YAML.** It runs inside comments, quotes and keys, so an undefined `${X}`
  in a comment is an error.

## Note from CFG-03

- **Already there:** `internal/config/testdata/java-image/` (the master `86623305` scripts,
  Dockerfile and template, byte-identical, scripts mode 0755), `render.sh` (entrypoint.sh's
  config-writing lines, `configure-jmx-credentials.sh` left out) and the capture tool
  (`go run ./internal/config/testdata/java-image/capture [case ...]` from `go/`). The tool passes
  the Java Dockerfile's `ENV` block, then the case, as `docker run -e` exec arguments. CFG-04
  adds the CI job, the tree comparison, the operator environments and the "every variable once"
  matrix; it may reuse the tool and the 59 cases of `testdata/image/`.
- **`bash:5` has no `/bin/bash`**, which the scripts' `#!` needs: `render.sh` links
  `/usr/local/bin/bash` there (the Java image's `apk add bash` provides it).
- **Case names must differ in more than case:** on macOS `metrics_True.json` overwrote
  `metrics_true.json` (now `metrics_capital_True`).
- **Rules the captures refined** (all ported, see `image_render.go`): `echo` prints nothing for
  any `-[neE]+` argument (`-nn`, `-neE`); mappings are read with `read -r` (backslashes literal),
  keep spaces and tabs, drop one trailing empty field, read only the first line (a value that
  starts with a newline gives `ipTranslations:` with no items); `JMX_ADDRESS_TRANSLATOR_TYPE=" "`
  appends `type:  `.
- **Seven captures are not a loadable config** (listed in `unparsedImageCases`, the same in Java
  since the scripts do not quote): leave them out of the tree comparison or compare the error.
  `read_user_dollar` fails only on `${HOME}`: the Java container has `HOME` (and `PATH`,
  `HOSTNAME`) set, which the case environment does not, so substitute with the container's
  environment if you compare it.
- **Unverified against Jackson:** a double-quoted value continued on a line at column 0
  (`read_user_multiline`, `read_user_trailing_newlines`, `cassandra_auth_echo`) parses in
  `yamldoc`; CFG-01 has no capture of that shape. The equivalence job compares Go with Go's
  parser, so check one such case against the master jar.

## Note from the user's decision (2026-12-25)

- **`JMX_ADDRESS_TRANSLATOR_*` is ignored in Docker mode** (CFG-15 hides it from the render and
  warns). This ticket compares `RenderImageConfig`, which stays a faithful port, so JMX
  translator cases must still be equal to Java's scripts. Their rendered files are refused by
  Java and by `FromYAML` alike (abstract `AddressTranslator`): compare them as text or as trees,
  not as loaded configs. CFG-15 tests the Docker-mode entry's omission separately.
