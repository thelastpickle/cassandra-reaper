# RGO-45: Contract suite harness (Java vs Go)

**Estimate:** 2d · **Depends on:** RGO-43 · **Spec:** Verification → Contract suite

## Scope
`go/contract/`: a Go test package, behind the build tag `contract`, run by a separate CI job.
1. **Environment.** `docker compose` (or testcontainers-go, test-only dependency) with:
   - one Cassandra node with the Management API (`k8ssandra/cass-management-api`, pinned to a
     version Java Reaper supports), two if replica-dependent cases need it
   - Java Reaper: the current release image, `REAPER_STORAGE_TYPE=memory`,
     `REAPER_HTTP_MANAGEMENT_ENABLE=true`, auth on, fixed `JWT_SECRET`, fresh storage dir
   - Go Reaper: the RGO-44 image, same env, fresh storage dir
   Wait for both `/ping` → 204 and for Cassandra to be up.
2. **Runner.** A case is `{name, setup []Request, request Request, compare CompareOpts}`. Each
   case runs against both servers, in the same order, from the same starting state, and
   compares:
   - status code: exact
   - selected headers: `Content-Type`, `Location` (path only), CORS headers
   - body: JSON-equal after normalisation. Replace UUIDs, timestamps, durations, ETAs, tokens,
     and `last_event` with placeholders, and sort arrays declared unordered in `CompareOpts`.
     Plain-text bodies: exact, unless the case says otherwise.
   Variables captured from one response (e.g. a run `id`) feed later requests, per server.
3. **Report.** On mismatch, print a unified diff of the normalised bodies. Write
   `contract-report.json` as a CI artifact.
4. **Data-compat round trip** (from RGO-12): a CI step where Go writes to a copy of the fixture
   DB and Java Reaper starts on it and serves `GET /cluster` and `GET /repair_schedule` with no error.
5. A few smoke cases to prove the harness works: `HEAD /ping`, `POST /login`, `GET /cluster`
   (empty), and `GET /snapshot/x` (Java 2xx or 4xx vs Go 404 is an *expected* difference: support an
   `ExpectDifferent` flag listing the dropped endpoints).

## Acceptance criteria
- `make contract` runs locally with Docker and in CI (nightly plus on PRs touching `go/internal/api/**`).
- The smoke cases pass.

## Note from RGO-12
A DAO-level version of item 4 exists: `go/internal/storage/testdata/java-db/generate.sh verify` runs
`TestJavaDB_roundTrip` with `REAPER_JAVA_DB_KEEP` set, so Go leaves its modified copy of the
fixture in a temporary directory, then runs `JavaDbReadBack.java` on it against the shaded jar.
It exits non-zero if Java cannot read every entity or the run Go added is missing. It does not start
Java Reaper or call its HTTP API; item 4 can run this command as is and add the HTTP part by
starting Java Reaper on the kept `reaper.db`. It needs Java 17 and the shaded jar (or Maven to
build it). See the README in the same directory.

## Note from RGO-35
Deviations the contract suite must tolerate (captures in `internal/api/testdata/java/`):
- no gzip: Java gzips bodies ≥ 256 bytes when asked and sends `Vary: Accept-Encoding`; Go does
  not;
- `Allow` header and Jersey's OPTIONS body list the same methods in another order (compare as
  sets);
- Jetty's 400 for `//` and `%2F` in a path is an HTML page; Go sends
  `{"code":400,"message":"Ambiguous URI …"}`;
- admin 404 bodies are plain text in Go (Jetty HTML in Java); Dropwizard's admin menu (`/`),
  `/threads`, `/metrics`, `/pprof` are not served;
- the `/healthcheck` error object has the Go error type and an empty `stack`;
- `disableSniHostCheck=false`: Jetty rejects a Host/SNI that does not match the certificate, Go
  accepts it.

## Note from RGO-36
- With access control on, both servers reject Basic credentials (401 with the Bearer
  challenge): Java registers a Basic filter that Jersey never runs. The harness must log in with
  `POST /login` (form) and send `Authorization: Bearer <token>`.
- Tokens are byte-identical for the same user, secret and second: HS384 with the default secret.
  A user with several roles gets them sorted in Go; Java's order is HashSet order.
