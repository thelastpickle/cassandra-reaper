# Mutation gaps in api and storage, and a review of the TLS verification: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Kill the 20 surviving mutants in `internal/api` and `internal/storage` that are real gaps in the tests, and pin the custom TLS chain verification with tests that prove each check it makes.

**Architecture:** Tests only. Each task adds one new test file in the package it covers, beside the existing tests. No production code changes: every survivor below was read line by line, and each test asserts behaviour the current code already has. A test that fails on the current code is a finding, not something to fix by changing the assertion (see Global Constraints).

**Tech Stack:** Go 1.26 (`go/go.mod`), GNU make, gremlins v0.10.0 (`make mutation`), `crypto/x509` and `crypto/tls` for generated test certificates.

**Spec:** this plan's Background section, which records the survivor analysis of 22 December 2026. It was made from the CI mutation reports of the run on `da84c7d7` (the `mutation-internal-api` and `mutation-internal-storage` artifacts) and from reading each surviving line.

## Background

At `74380fe5`, `internal/api` keeps 35 surviving (LIVED) mutants (efficacy 94.15%) and `internal/storage` 23 (91.45%). Both packages were above the 90% floor, so the earlier quality plan left them alone. Reading each line sorts the 58 survivors into:

- **Equivalent or not reasonably testable (left alone):** the pairs of an existence check and `return n > 0` in the storage DAOs, where each check covers the other's mutant (`repair_run_dao.go:192/220`, `repair_schedule_dao.go:186/197`, `repair_segment_dao.go:142/161`, `cluster_dao.go:144`); the schema-upgrade branch while `LatestVersion = 1` (`migrate.go:53`, `55`); `!parseJSON(...) || len(out) == 0`, where a failed parse already leaves `out` empty (`encode.go:154`, `218`, `237`); timeout constants (`server.go:25-28`, `health_check.go:23`); `since`, which the storage ignores (`repair_schedule.go:617`); `jodaDateTimeNoMillis`'s `off < 0`, unreachable with `off == 0` (`trigger_time.go:93`); `replica_locks.go:122`, whose run-ID check the lock key already implies; `repair_segment_dao.go:206` and `340`, and `formatDurationWords`'s `duration != ""` (`json_types.go:295`), whose boundaries the callers never reach.
- **Visible only in logs or on rare errors (left alone):** `storage.go:281`, `302`; `migrate.go:130`; `middleware.go:39`; `server.go:244`; `router.go:35`, `88`; `cluster.go:530`; `repair_run.go:233`, `450`, `731`; `repair_schedule.go:266`.
- **Real gaps, killed by this plan (20):**

| Package | Mutant | Why it survives | Task |
|---|---|---|---|
| api | `trigger_time.go:170` `<` → `<=` | No fraction longer than 12 digits is tested | 1 |
| api | `trigger_time.go:193`, `202` `>` → `>=` | No time with minute 59 or second 59 | 1 |
| api | `trigger_time.go:223`, `230` `>` → `>=` | No offset of +23 hours or 59 minutes | 1 |
| api | `trigger_time.go:236:18` `>` → `>=`, `236:11` `\|\|` → `&&` | No offset with 59 or 60 seconds | 1 |
| api | `repair_schedule_patch.go:149` (3 mutants) | `jacksonInteger` never sees a fractional literal at the int32 limits | 1 |
| api | `repair_schedule.go:178`, `270` `>` → `>=` | The threshold defaults to -1, and no test sends 0 | 1 |
| api | `view/json_types.go:40` `>=` → `>` | `javaMathRound(2^63)` untested | 1 |
| api | `view/json_types.go:46` `>=` → `>` | No exact .5 tie | 1 |
| api | `view/json_types.go:152` `>=` → `>` | No lone 0x80 byte | 1 |
| api | `view/nodes_status.go:93` `>=` → `>` | No status that starts with a comma | 1 |
| api | `view/nodes_status.go:205` `==` → `!=` | `parseJavaDouble` never gets a malformed number | 1 |
| storage | `encode.go:261` `>=` → `>` | No lone 0x80 byte | 2 |
| storage | `encode.go:282` `<` → `<=` | No string with a space (0x20) | 2 |
| storage | `replica_locks.go:152` `==` → `!=` | Releasing one of two segments of a run is untested | 2 |

The TLS client config (`internal/management/tlsstore/tlsconfig.go`) sets `InsecureSkipVerify: true` and verifies the chain itself in `VerifyConnection`, to skip only the host-name check as Java does (`hostnameVerifier((h, s) -> true)`). The existing tests cover a trusted chain, an untrusted CA and a host-name mismatch. Expiry, not-yet-valid, extended key usage, intermediates and a missing certificate are untested.

## Global Constraints

- Work in `/Users/alexanderdejanovski/projects/thelastpickle/cassandra-reaper`, branch `go`, on top of `74380fe5`. Do not push: the maintainer pushes.
- One commit per task. Fix rounds add new commits (no amend). Messages start `go/quality:` and end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Tests only: no change to production code, and existing tests are not edited or deleted.
- A new test that fails on the current code is a finding. Do not change the assertion to match the code and do not fix the code: stop, and report the test, its output and the line it points to. For Task 3 this is a security finding.
- Java-parity behaviour is not a defect (for example, the host name is not verified, by design).
- `make lint test build` passes after every task, and owned coverage stays at or above 80%.
- Mutation runs use a private Go build cache: `GOCACHE=<session scratchpad>/gocache-gaps make mutation PKG=...`. Delete that directory afterwards. Never run `go clean -cache`.
- Linter suppressions follow the existing rule: `//nolint:<linter> // <reason>`. gocognit and dupl can't be suppressed.

## Review Focus

1. **A test that passes but kills nothing:** for each table row, the task's mutation run must show that mutant KILLED by its new test. Mutants are named as gremlins reports them (`file:line:column TYPE`).
2. **The TLS tests must fail when the property is broken:** each Task 3 test is checked by temporarily removing the check it pins (Task 3, Step 3) and seeing it fail, then restoring the file.
3. **Generated certificates that expire:** certificates made in tests take validity relative to `time.Now()` (for example −1 h to +1 h), never fixed dates, so the tests don't start failing on a calendar date.
4. **Overflow cases are machine-dependent:** `javaMathRound(2^63)` converts a float64 to int64. Run it on amd64, the CI architecture and the maintainer's Mac (both x86_64); arm64 saturates the conversion instead, so the mutant would survive there.
5. **Order-dependent state:** `NewTimeUUID` and the lock manager are package-level or shared. Each new test builds its own `newLockEnv()` and asserts nothing about global UUID order.

---

### Task 1: Kill the 17 gap mutants in internal/api

**Files:**
- Create: `go/internal/api/mutation_test.go`
- Create: `go/internal/api/view/mutation_test.go`
- Modify: `go/docs/quality-baseline.md` (a note under "In CI" with the new api figures)

**Interfaces:**
- Consumes (existing, unchanged): `parseScheduleTriggerTime(s string, loc *time.Location) (time.Time, error)` and `errTriggerTime` in `trigger_time.go`; `jacksonInteger(raw json.RawMessage) (*int, error)` and `errUnprocessableJSON` in `repair_schedule_patch.go`; `newScheduleEnv(t)`, `(*scheduleEnv).postSchedule(query string)`, `(*scheduleEnv).scheduleFrom(t, resp)` and `scheduleQuery` in `repair_schedule_test.go`; `javaMathRound(float64) int64`, `appendJacksonString([]byte, string) []byte`, `processEndpointStates(sourceNode string, maps []map[string]string) GossipInfo` and `parseJavaDouble(string) (float64, error)` in `internal/api/view`.
- Produces: nothing other tasks use.

- [ ] **Step 1: Write the trigger-time boundary test in `go/internal/api/mutation_test.go`**

`TestParseScheduleTriggerTime_boundaries`: a table of `parseScheduleTriggerTime(input, time.UTC)` cases, each compared with `Equal`:

| Input | Want |
|---|---|
| `2026-01-02T23:59:59` | `time.Date(2026, 1, 2, 23, 59, 59, 0, time.UTC)` |
| `2026-01-02T10:59` | `time.Date(2026, 1, 2, 10, 59, 0, 0, time.UTC)` |
| `2026-01-02T10.5000000000000` (13 fraction digits) | `time.Date(2026, 1, 2, 10, 30, 0, 0, time.UTC)` |
| `2026-01-02T10:00:00+23:00` | `time.Date(2026, 1, 2, 10, 0, 0, 0, time.FixedZone("", 23*3600))` |
| `2026-01-02T10:00:00+05:59` | `time.Date(2026, 1, 2, 10, 0, 0, 0, time.FixedZone("", 5*3600+59*60))` |
| `2026-01-02T10:00:00+05:30:59` | `time.Date(2026, 1, 2, 10, 0, 0, 0, time.FixedZone("", 5*3600+30*60+59))` |
| `2026-01-02T10:00:00+05:30:60` | error `errors.Is(err, errTriggerTime)` |

The 13-digit row kills `:170`: reading the 13th digit makes `num*unit.Milliseconds()` overflow int64.

- [ ] **Step 2: Write the patch-integer limits test, same file**

`TestJacksonInteger_fractionalLimits`: `jacksonInteger(json.RawMessage(lit))` gives

| Literal | Want |
|---|---|
| `2147483647.0` | `*got == 2147483647`, nil error |
| `-2147483648.0` | `*got == -2147483648`, nil error |
| `2147483648.0` | `errors.Is(err, errUnprocessableJSON)` |
| `-2147483649.0` | `errors.Is(err, errUnprocessableJSON)` |

- [ ] **Step 3: Write the zero-threshold test, same file**

`TestRepairScheduleResource_addRepairScheduleZeroThreshold`: `e := newScheduleEnv(t)`, then `e.postSchedule(scheduleQuery + "&scheduleDaysBetween=7&percentUnrepairedThreshold=0")`. Assert status 201 and `e.scheduleFrom(t, got).PercentUnrepairedThreshold == 0`. A non-incremental schedule may carry threshold 0: only a threshold above 0 needs incremental repair (Java: `percentUnrepairedThreshold > 0 && !incremental`).

- [ ] **Step 4: Write the view tests in `go/internal/api/view/mutation_test.go`**

- `TestJavaMathRound_tiesAndLimit`: `javaMathRound(2.5) == 3`, `javaMathRound(-2.5) == -2` (Java's Math.round rounds ties up), `javaMathRound(math.Exp2(63)) == math.MaxInt64`.
- `TestAppendJacksonString_loneContinuationByte`: `string(appendJacksonString(nil, "\x80")) == "\"�\""`.
- `TestProcessEndpointStates_statusStartingWithComma`: `processEndpointStates("127.0.0.1", []map[string]string{{"ENDPOINT_IP": "127.0.0.1", "IS_ALIVE": "true", "STATUS": ",123"}})`. The single endpoint's status is `" - UP"`: everything from the first comma is cut, even at index 0. Reach the endpoint through the returned `GossipInfo` the way `nodes_status_test.go` does.
- `TestParseJavaDouble_malformedAndOutOfRange`: `parseJavaDouble("abc")` returns a non-nil error. `parseJavaDouble("1e400")` returns `math.Inf(1)` and a nil error.

- [ ] **Step 5: Run the new tests on the current code**

Run: `cd go && go test -count=1 -run 'TestParseScheduleTriggerTime_boundaries|TestJacksonInteger_fractionalLimits|ZeroThreshold' ./internal/api/ && go test -count=1 -run 'TestJavaMathRound_tiesAndLimit|TestAppendJacksonString_loneContinuationByte|TestProcessEndpointStates_statusStartingWithComma|TestParseJavaDouble_malformedAndOutOfRange' ./internal/api/view/`
Expected: `ok` for both packages. A failure is a finding (Global Constraints): stop and report it.

- [ ] **Step 6: Run mutation testing on the package**

Run: `cd go && GOCACHE=<scratchpad>/gocache-gaps make mutation PKG=internal/api`
Expected: exit 0, and at most 18 LIVED, with efficacy at least 96.9%. Each of the 17 api mutants in the Background table is KILLED. Check with `jq -r '.files[] | .file_name as $f | .mutations[] | select(.status=="LIVED") | "\($f):\(.line):\(.column) \(.type)"' mutation-internal-api.json`: none of the 17 may appear.

- [ ] **Step 7: Record the result and check the gates**

Add one sentence under "In CI" in `go/docs/quality-baseline.md`: the date, the commit and the new api figures from Step 6. Then run `cd go && make lint test build`. Expected: `0 issues.`, all packages `ok`, owned coverage ≥ 80%.

- [ ] **Step 8: Commit**

```bash
git add go/internal/api/mutation_test.go go/internal/api/view/mutation_test.go go/docs/quality-baseline.md
git commit -m "go/quality: kill the gap mutants in internal/api"
```

### Task 2: Kill the 3 gap mutants in internal/storage

**Files:**
- Create: `go/internal/storage/mutation_test.go`
- Modify: `go/docs/quality-baseline.md` (the storage figures, in the same note as Task 1)

**Interfaces:**
- Consumes (existing, unchanged): `writeJacksonString(b *strings.Builder, s string)` in `encode.go`; `newLockEnv()`, `(*ReplicaLockManager).LockRunningRepairsForNodes(runID, segmentID core.UUID, replicas []string) bool`, `ReleaseRunningRepairsForNodes(runID, segmentID core.UUID, replicas []string) bool` and `GetLockedSegmentsForRun(runID core.UUID) []core.UUID` in `replica_locks.go` and `replica_locks_test.go`; `core.NewTimeUUID()`.
- Produces: nothing other tasks use.

- [ ] **Step 1: Write the tests in `go/internal/storage/mutation_test.go`**

- `TestWriteJacksonString_spaceAndLoneByte`: writing `"a b"` gives `"\"a b\""` (a space is not escaped), and writing `"\x80"` gives `"\"�\""`.
- `TestReplicaLockManager_releaseOneOfTwoSegments`: `e := newLockEnv()`. Lock segment A on replicas `["r1"]` and segment B on `["r2"]`, both in `e.runID`, with two `core.NewTimeUUID()` segment IDs. Release A. Then `GetLockedSegmentsForRun(e.runID)` equals `[]core.UUID{B}`: the run's entry is removed only when its last segment goes.

- [ ] **Step 2: Run them on the current code**

Run: `cd go && go test -count=1 -run 'TestWriteJacksonString_spaceAndLoneByte|TestReplicaLockManager_releaseOneOfTwoSegments' ./internal/storage/`
Expected: `ok`. A failure is a finding: stop and report it.

- [ ] **Step 3: Run mutation testing on the package**

Run: `cd go && GOCACHE=<scratchpad>/gocache-gaps make mutation PKG=internal/storage`
Expected: exit 0, at most 20 LIVED, efficacy at least 92.5%, and none of `encode.go:261`, `encode.go:282` or `replica_locks.go:152` LIVED (same `jq` as Task 1, Step 6, on `mutation-internal-storage.json`).

- [ ] **Step 4: Record the result and check the gates**

Add the storage figures to the note Task 1 wrote in `go/docs/quality-baseline.md`. Run `cd go && make lint test build`. Expected as in Task 1, Step 7.

- [ ] **Step 5: Commit**

```bash
git add go/internal/storage/mutation_test.go go/docs/quality-baseline.md
git commit -m "go/quality: kill the gap mutants in internal/storage"
```

### Task 3: Pin the TLS chain verification with tests

**Files:**
- Create: `go/internal/management/tlsstore/verify_test.go`

**Interfaces:**
- Consumes (existing, unchanged): `ClientTLSConfig(s Settings, clusterName string) (*tls.Config, error)` in `tlsconfig.go`; the helpers in `tlsconfig_test.go` (`mTLSServer`, `get`, `mustConfig`) and `certmanager_test.go` (`writeJKS`) to build stores and a TLS server.
- Produces: an in-test certificate helper, local to `verify_test.go`, that makes a CA, an optional intermediate and a server leaf. It takes the validity window and the leaf's `ExtKeyUsage` as parameters.

- [ ] **Step 1: Write the tests in `go/internal/management/tlsstore/verify_test.go`**

Each test builds a truststore holding only its root CA and a keystore with a client key, as `TestClientTLSConfig_mTLS` does, then connects to an `httptest` TLS server presenting the generated chain.

- `TestClientTLSConfig_expiredRefused` (built as the `expired` subtest of `TestClientTLSConfig_refusedChecks`, as are the next two, to satisfy dupl): leaf valid from now−2h to now−1h. The request fails and the error mentions the certificate expired (`x509.CertificateInvalidError` with `Reason == x509.Expired`, found with `errors.As`).
- `TestClientTLSConfig_notYetValidRefused` (subtest `not yet valid`): leaf valid from now+1h to now+2h. It fails the same way (`Reason == x509.Expired`, which Go uses for both).
- `TestClientTLSConfig_clientAuthOnlyRefused` (subtest `client auth only`): leaf with `ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}`. The request fails with `x509.CertificateInvalidError`, `Reason == x509.IncompatibleUsage`.
- `TestClientTLSConfig_intermediateAccepted`: root → intermediate → leaf, with the server sending leaf and intermediate and the truststore holding only the root. The request succeeds.
- `TestClientTLSConfig_intermediateMissingRefused`: the same chain, but the server sends only the leaf. The request fails with `x509.UnknownAuthorityError`.
- `TestClientTLSConfig_noPeerCertificate`: `cfg.VerifyConnection(tls.ConnectionState{})` returns the error `"tls: server sent no certificate"`.

- [ ] **Step 2: Run them on the current code**

Run: `cd go && go test -count=1 -run 'TestClientTLSConfig_' ./internal/management/tlsstore/`
Expected: `ok`. A failure in a refusal test means the client accepts a certificate it should refuse. Stop and report it as a security finding; do not fix it in this task.

- [ ] **Step 3: Prove each test pins its check**

One at a time, change `tlsconfig.go` temporarily and rerun Step 2's command. Then restore the file with `git checkout go/internal/management/tlsstore/tlsconfig.go`:

| Temporary change in `VerifyConnection` | Test that must fail |
|---|---|
| `return nil` as its first line | the three refusal subtests, `intermediateMissingRefused` and `noPeerCertificate` |
| set `KeyUsages` to `[]x509.ExtKeyUsage{x509.ExtKeyUsageAny}` in the options (an empty `KeyUsages` already defaults to ServerAuth, so dropping it changes nothing) | `client auth only` |
| add `CurrentTime: time.Now().Add(-90 * time.Minute)` to the options | `expired` (its leaf is valid at that time) and `intermediateAccepted` (its leaf is not yet valid then); both failing proves the validity window is checked against the clock |
| skip adding `cs.PeerCertificates[1:]` to `intermediates` | `intermediateAccepted` |

Expected: each listed test fails under its change. `git status` shows `tlsconfig.go` unchanged at the end.

- [ ] **Step 4: Check the gates**

Run: `cd go && make lint test build`. Expected as in Task 1, Step 7.

- [ ] **Step 5: Commit**

```bash
git add go/internal/management/tlsstore/verify_test.go
git commit -m "go/quality: pin the TLS chain verification with tests"
```

## After the plan

Report to the maintainer:
- the new api and storage efficacy and LIVED counts;
- for Task 3, either "all checks pinned, no finding" or each finding with its test output;
- any test that failed on the current code (Global Constraints), with the line it points to.
