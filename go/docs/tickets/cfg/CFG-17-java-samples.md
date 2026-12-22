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
