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
