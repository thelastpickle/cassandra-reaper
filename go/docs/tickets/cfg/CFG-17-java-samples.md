# CFG-17: Every Java sample and test config loads as expected

**Estimate:** 1d · **Depends on:** CFG-16 · **Spec:** Verification ("Java samples")

## Why
The real-world proof: files written for Java, as they exist, run through Go's file mode.

## Scope
- Copy every YAML under master's `src/packaging/resource/` and `src/server/src/test/resources/`
  into `internal/config/testdata/java-samples/`, with their source commit recorded.
- A table test: each file, with a fixed environment for its `${…}`, maps to an expected outcome.
  The outcome is either key `Config` fields (storage, connectors, users, logging appenders) or
  a refusal naming its path and reason.
- For each file, record Java's own `check` result. Where Java accepts and Go refuses, write the
  reason in the table, for example Cassandra storage (until project 2) or sidecar. Any other
  difference is a finding.

## Acceptance criteria
- Every file is covered, and every difference from Java has a reason in the table.

## Note from CFG-16

- **Entry point:** `config.FromFile(path, lookup)` (read, `DecodeSource`, `Substitute`,
  `yamldoc.Parse`, `FromYAML`, `validateFile`). Every error is a `*config.FileError` whose
  `Error()` is Dropwizard's text (`<file> has an error:` / `has the following errors:`; read and
  substitution errors without the header); `errors.As` reaches the `*StartupError`,
  `*ValidationError` or `*yamldoc.PathError` underneath. Compare messages without Jackson's
  "Did you mean" list.
- **Substitution runs in comments.** The packaged samples reference variables in commented-out
  lines (`cassandra-reaper-memory.yaml`'s read-only user needs `REAPER_READ_USER` and
  `REAPER_READ_USER_PASSWORD`; Java refuses the same, `cmd/reaper/testdata/javacli/packaged-sample`).
  The fixed environment must define every `${…}` without a default, comments included.
- **Go refuses where Java starts** for every packaged sample lacking `persistenceStoragePath`
  (memory storage) or `httpManagement.enabled: true` (JMX): reasons for the table.
- `cmd/reaper/testdata/cassandra-reaper-memory.yaml` is already a byte copy (master `86623305`);
  `cmd/reaper/testdata/javacli/capture.sh` shows how to capture `check` with relative names.
- A message quoting a value that came from `${…}` shows `${NAME}` instead (`FileError` hides
  substituted values): expect that where a sample's substituted value is invalid.
