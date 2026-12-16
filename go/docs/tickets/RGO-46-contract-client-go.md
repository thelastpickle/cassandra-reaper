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
