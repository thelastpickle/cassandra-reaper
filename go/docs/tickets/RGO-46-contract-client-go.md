# RGO-46: Contract cases for every `reaper-client-go` call

**Estimate:** 1.5d · **Depends on:** RGO-45 · **Spec:** Must-not-break list; Verification priority 1

## Scope
1. Read `github.com/k8ssandra/reaper-client-go` at the version k8ssandra-operator pins (check
   the operator's `go.mod`). List every HTTP call it makes, and every JSON field it parses, in
   `go/contract/client_go_calls.md`. Must-not-break items already known (spec): `HEAD /ping`→204;
   `POST /login` → `{token, username, roles}`; `PUT /cluster/{name}?seedHost=` → 200/201/204;
   `DELETE /cluster/{name}` → 202; `POST /repair_run` → 201 with `id`;
   `DELETE /repair_run/{id}?owner=` → 202; `POST /repair_run/purge` → plain-text integer; and
   RepairRun, RepairSchedule, segment, and cluster fields.
2. One contract case per call, plus its main error case (e.g. adding an unknown cluster,
   deleting a running run).
3. **Client-level test.** Run `reaper-client-go`'s own client (test-only import) against the Go
   server, exercising each method, so a parsing failure shows up directly. This is the closest
   proxy for "the operator still works".

## Acceptance criteria
- Every call in `client_go_calls.md` has a passing contract case and a passing client-level test.

## Note from RGO-36
Basic credentials are rejected by both servers (401). If `reaper-client-go` is run against a
server with access control on, it must log in (`POST /login`) and send the Bearer token.

## Note from RGO-45
- The harness is in `go/contract/` (read its README). Add cases in a new `*_test.go` file with
  `//go:build contract` and call `runCases(t, []Case{...})`; run them with `make -C go contract`
  (`CONTRACT_SKIP_IMAGE=1` reuses the built Go image, `CONTRACT_KEEP=1` keeps the stack up,
  `CONTRACT_JAVA_URL`/`CONTRACT_GO_URL` reuse running servers).
- Compose base: `go/contract/compose.yaml`, project `reaper-contract`, services `cassandra`
  (one Management API node, 4.1.12), `reaper-java` (5.2.1) and `reaper-go`. Register the cluster
  with `POST /cluster?seedHost=cassandra` (the Reapers share the compose network). One node only
  so far; add a second service if a case needs replicas.
- State: cases run in order against Java then Go with no reset between them. The smoke cases
  (`smoke_test.go`) run first and expect no cluster; a later case that needs a clean slate
  deletes what it needs gone in its `Setup`. Go test runs top-level tests in file order and files
  in name order, so keep the order inside one `runCases` call when it matters.
- Capture ids with `Capture: map[string]string{"run": "id"}` and use `{{run}}`; each server gets
  its own value. Times, durations, ETAs, `last_event`, segment times and token ranges are masked
  by default, UUIDs everywhere. A recorded deviation is `ExpectDifferent`; an unrecorded one is a
  finding (see the README).
- Smoke finding fixed in RGO-45: Java's `HEAD /ping` 204 carries `Content-Type: text/plain`
  (Jersey, explicit `@HEAD`), `GET /ping` none; Go now does the same.
