# Quality baseline

Mutation-testing scores per package, measured with gremlins (`make mutation PKG=<dir>`) on a
12-CPU machine with 12 workers. The floor for each package is test efficacy >= 90% and mutant
coverage >= 90%. "Timed out" counts TIMED OUT plus RUN TIMED OUT mutants. Updated as the
packages are raised to the floors.

| Package | Efficacy % | Mutant coverage % | Killed | Lived | Not covered | Timed out | Wall time |
|---|---|---|---|---|---|---|---|
| internal/core | 93.92 | 95.77 | 170 | 11 | 8 | 0 | 1 min 32 s |
| internal/config | 96.27 | 100 | 129 | 5 | 0 | 2 | 1 min 16 s |
| internal/management/httpproxy | 86.36 | 100 | 152 | 24 | 0 | 1 | 4 min 19 s (first run) |
| internal/api | 93.65 | 98.84 | 560 | 38 | 7 | 2 | 9 min 47 s |
| internal/storage | 91.58 | 100 | 250 | 23 | 0 | 2 | 4 min 5 s |
| internal/service | 85.93 | 97.18 | 623 | 102 | 21 | 5 | 15 min 54 s |

Measured 2026-12-21 at the baseline commit, with `MUTATION_EFFICACY=0 MUTATION_COVERAGE=0` so each
run completes (`internal/core` ran at the default floors and passed).

The first httpproxy run lost 16 of its 177 mutant verdicts (161 accounted for), so the row was
re-measured at the baseline commit (0c11c8da); its wall time is still the first run's.

Below the floors: `internal/management/httpproxy` (efficacy 86.36) and `internal/service`
(efficacy 85.93). The other four already meet both floors.

## After raising to the floors

| Package | Efficacy % (before -> after) | Mutant coverage % (before -> after) | Killed | Lived | Not covered | Timed out | Measured at |
|---|---|---|---|---|---|---|---|
| internal/management/httpproxy | 86.36 -> 97.16 | 100 -> 100 | 152 -> 171 | 24 -> 5 | 0 -> 0 | 1 -> 1 | 9a65c400, older flags |
| internal/service | 85.93 -> 99.44 | 97.18 -> 99.17 | 623 -> 714 | 102 -> 4 | 21 -> 6 | 5 -> 3 | 92bccdcd, re-run with the final flags at c3d7add8 |
| internal/api | 93.65 -> 94.13 | 98.84 -> 98.84 | 560 -> 561 | 38 -> 35 | 7 -> 7 | 2 -> 2 | 92bccdcd, older flags |
| internal/storage | 91.58 -> 91.39 | 100 -> 100 | 250 -> 244 | 23 -> 23 | 0 -> 0 | 2 -> 2 | 92bccdcd, older flags |

The rows do not all come from one run. All were measured on 2026-12-21 at the default floors with
12 workers:

- "Older flags" is the first `mutation.sh` (0c11c8da): `--timeout-coefficient 3` and the floors,
  without `--retry-timed-out`, `--fail-on errored` or the check that the run is complete.
- "The final flags" is `mutation.sh` from c3d7add8 on: `--retry-timed-out --fail-on errored` and
  the completeness check (8e08d4cf only changes how a diff run with nothing but timed-out mutants
  ends, which a full run does not reach).
- internal/management/httpproxy was measured at 9a65c400 (`make mutation
  PKG=internal/management/httpproxy` exits 0, 2 min 50 s).
- internal/api and internal/storage were measured after the refactors of 92bccdcd.
- internal/service was measured at 92bccdcd, then re-run with the final flags at c3d7add8, with the
  same counts (see below). internal/core, which was already above the floors and has no row here,
  was also re-run with the final flags at c3d7add8 and gave its Baseline counts again.
- Not re-run with the final flags: internal/config (its only figures are the Baseline row, at
  0c11c8da), internal/api, internal/storage and internal/management/httpproxy.

The Baseline table above keeps the "before" values.

## Wall time with 4 workers

All runs above used 12 workers. The longest, `internal/service`, took 15 min 54 s; mutation
scales sub-linearly with workers (`internal/core` took 1 min 52 s with 4 workers against
1 min 32 s with 12), so 4 workers is bounded by about 3x, roughly 48 minutes at worst. This is
well under 200 minutes, so no package needs the sharding fallback of Task 12. The 4-worker figure
is an estimate, not a measurement.

`mutation.sh` has since gained `--retry-timed-out`, which runs each timed-out mutant again alone.
With it, `internal/service` gives the same counts in 27 min 19 s with 12 workers (43 mutants were
retried, 3 still timed out). The retries do not depend on the number of workers, so the 4-worker
estimate becomes about 60 minutes. That run grew an empty Go build cache to about 11 GB, which is
why the workflow frees disk space first.

## In CI

The first complete run of `go-quality.yml`, on the push of da84c7d7 (2026-12-22), on GitHub's
4-CPU `ubuntu-latest` runners with the final `mutation.sh` (including the 4 GiB `ulimit -v`).
The times are those of the whole job, setup included.

| Package | Efficacy % | Mutant coverage % | Killed | Lived | Not covered | Timed out | Job time |
|---|---|---|---|---|---|---|---|
| internal/core | 92.82 | 95.77 | 168 | 13 | 8 | 0 | 3 min 26 s |
| internal/config | 96.27 | 100 | 129 | 5 | 0 | 2 | 3 min 52 s |
| internal/management/httpproxy | 98.3 | 100 | 173 | 3 | 0 | 1 | 5 min 21 s |
| internal/storage | 91.45 | 100 | 246 | 23 | 0 | 0 | 5 min 43 s |
| internal/api | 94.15 | 98.84 | 563 | 35 | 7 | 0 | 10 min 34 s |
| internal/service | 99.44 | 99.17 | 716 | 4 | 6 | 1 | 29 min 32 s |

- The 4-worker estimate above was pessimistic: `internal/service` takes about 30 minutes, half of
  it, and every job is far under its 240-minute limit.
- `internal/core` scores 92.82 on Linux (here and in a Linux container), against 93.92 on macOS:
  two of its mutants survive on Linux only. The cause was not investigated.
- httpproxy's extra kill is the test added in e7c19930. In api and storage no mutant times out any
  more: the endless loops that kept allocating now die on the memory limit and count as killed.
- The fuzz job took 17 min 13 s and the race job 4 min 36 s.

Locally on macOS (no `ulimit -v`), after the gap-closing tests of 2026-12-22: `internal/api` at the
parent commit 8edf3e49 plus those tests (12 workers) gave efficacy 96.98%, mutant coverage 98.84%, 578
killed, 18 lived, 7 not covered, 0 timed out (2 further mutants at `view/json_types.go:155` hit the run
timeout, a memory runaway the CI run counts as killed). A separate run of `internal/storage` at 3d619d70
plus its gap-closing tests gave efficacy 92.51%, mutant coverage 100%, 247 killed, 20 lived, 0 not
covered, 2 run timed out (both the endless loop at `encode.go:264`, which only CI's memory limit turns
into kills).
