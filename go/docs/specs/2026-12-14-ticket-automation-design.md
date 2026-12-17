# Automated RGO ticket runs — design

## Intent

Run the next RGO tickets one after another without the user in the loop. The user comes back
only when a batch is done or something is stuck. Each ticket is handled with fresh context, so
the quality of the tenth ticket doesn't suffer from the first nine.

## Goals, non-goals, anti-goals

- **Goal:** for each ticket, write a plan, implement it, fast-forward merge into `go-rewrite`,
  push to `fork`, and wait for the `Go` workflow to pass on that commit. Move on only when it's
  green.
- **Non-goal:** a reusable tool or script. This is a way of working, driven from one Claude Code
  session per batch.
- **Anti-goals:**
  - skipping a red or stuck ticket to keep the batch moving, since later tickets depend on it;
  - merging a ticket whose local `make lint test build` fails;
  - silently resolving a question that changes behavior visible to users (HTTP, JSON, SQL, env
    vars) compared with Java.

## Approaches

| | Approach | Trade-off | Outcome |
|---|---|---|---|
| A | Shell script runs a headless `claude -p` per ticket, gating on git and `gh run watch` | Truly fresh process per ticket and gating in plain code, but needs pre-granted permissions and is watched through a log file | Not picked |
| B | One orchestrator session writes each plan, then dispatches one agent per ticket to implement it | No setup, reports in chat, and the plans are written with the batch's context. Subagents can't spawn subagents, so tickets use **inline plan execution** (`superpowers:executing-plans`) rather than subagent-driven development | **Picked by the user**, with the orchestrator writing the plans |
| C | Cloud-scheduled agents | No local Java/Maven, which fixture tickets and RGO-12 need. Fork credentials are needed in the cloud | Rejected |

## Batches (the user's call: 5 at a time)

Each batch is one orchestrator session. Order is strict, because each ticket depends on the one
before it.

- **Batch 1 (storage, critical path):** RGO-07 → 08 → 09 → 10 → 11
- **Batch 2:** RGO-02 → 03 → 13 → 14 → 15
- **Batch 3 (Management API to engine harness, critical path):** RGO-16 → 17 → 18 → 19 → 20
- **Batch 4 (engine start):** RGO-12 → 21 → 22 → 23 → 24
- **Batch 5 (RepairRunner):** RGO-25 → 26 → 27 → 28 → 29
- **Batch 6 (engine end):** RGO-30 → 31 → 32 → 33 → 34
- **Batch 7 (HTTP track):** RGO-35 → 36 → 37 → 41 → 42
- **Batch 8 (REST API to a runnable server):** RGO-38 → 39 → 40 → 43 → 44
- **Batch 9 (verification):** RGO-45 → 46 → 47 → 48 → 49

*Order is my call:* storage first because it leads to RGO-19/20 and the engine, the longest pole.
Batch 2's tickets depend only on work that is already done or in batch 1.

Batches 3 and 4 follow the critical path: 16 → 17 → 18 → 19 → 20 unlocks the engine, and
the engine carries the anti-goals about repair behavior, so its risk should show up first. The
user picked this over widening batch 4 to the HTTP track (RGO-35, 36, 37), which follows later.
In batch 4, RGO-12 (Java-written `reaper.db` compatibility) runs first because every engine test
runs on the real SQLite store. The batch ends with SegmentRunner complete (RGO-23, 24).

At the end of each batch the orchestrator reports and stops. The user starts the next batch in a
fresh session (`/clear`) with the same instructions.

Batches 5 and 6 finish the engine (RGO-25 to 34, exactly ten tickets) before the HTTP track.
*The user picked this* over mixing in RGO-35 to 37, which would have left the RepairRunner test
ports (RGO-28, 29) a batch behind the code they test. RGO-28 and 29 follow RGO-27 directly
because they are its proof. Batch 6's order follows the dependencies: 30 needs 26; 31 needs
only 22; 32 needs 30 and 31; 33 needs 32; 34 needs 30. The HTTP track (RGO-35, 36, 37, 41, 42)
is batch 7. *The user approved* (2026-12-16) running it like batches 1 to 6, in the order
35 → 36 → 37 → 41 → 42: 36 needs 35; 37 needs only RGO-04; 41 needs 35, 30 and 31; 42 needs 36.

*The user added* batch 8 (2026-12-16), to be run in its own session like batches 1 to 7. It
ends with a server someone can start and try by hand: the REST endpoints for clusters (38), repair
runs (39) and repair schedules (40), the wiring in `cmd/reaper` (43), then the container image
(44). 38, 39 and 40 each need 36 and 37 (plus 19 and 21, 30, and 32 respectively), so their order
is free; they go in ticket order. 43 needs 38 to 42; 44 needs 43. RGO-43 carries the browser
check of the UI handed on by RGO-42 (its "Note from RGO-42").

*The user decided* the concurrency-caps question (rewrite spec "Open question", README "Open
decisions"): keep `REAPER_MAX_PARALLEL_REPAIRS` and the scheduling interval; remove the
`REAPER_REPAIR_RUN_THREADS` pool (one goroutine per repair and segment runner; the variable is
ignored with a warning) and the internal pools. RGO-25, 26, 30, 34 and 41 carry a note saying
how. This is a decided change in how many segments run at once, so it is not an anti-goal stop;
everything else in the engine stays a translation of Java.

*The user added* batch 9 (2026-12-17), the last five tickets, to be run in its own session like
batches 1 to 8. It proves the server rather than porting more of it: the Java-vs-Go contract
harness (45), its cases for every `reaper-client-go` call (46) and every web UI call and flow
(47), end-to-end repairs on a real cluster (48), and the k8ssandra-operator drop-in in `kind`
(49). 46 and 47 need 45 (47 also 42); 48 and 49 need only 44, so they could run first, but they
go in ticket order. Pre-flight adds `kind`, `helm` and `kubectl` (RGO-49) and `docker compose`
(RGO-45, 48). A contract case that shows Go differing from Java is a finding, not a test to bend:
an undecided user-visible difference is an anti-goal stop; a difference the README already
records as decided or as a fixed Java bug is asserted as that decision.

### Lessons from batch 2 (apply from batch 3)

- **Plan ahead while an agent runs.** The orchestrator researches the next ticket and drafts its
  plan in the scratchpad while the current agent works, and commits the plan on the new branch
  once the previous ticket is green. It touches nothing in the working tree meanwhile.
- **Check the plan against what merged.** Before committing a drafted plan, read the merged
  API the plan relies on (names, signatures, follow-ups in the previous report) and correct the
  draft.
- **Docker and Java.** Docker Desktop may need starting (`open -a Docker`) for tickets that
  record Management API payloads (RGO-16 probably will). Pull the pinned image during
  pre-flight or while planning. Java 17 runs the generator and the Java-written fixtures
  (RGO-12).
- **Forward notes.** Findings that change a later ticket go into that ticket as a
  "Note from RGO-NN" section, in the same commit as the work.

### Lessons from batch 4 (apply from batch 5)

- **Forward notes are the orchestrator's job too.** Agents list notes for later tickets in
  their report but don't always write them into those tickets. Before merging, the orchestrator
  writes any missing "Note from RGO-NN" sections in a `go/docs:` commit on the ticket branch.
- **Name the helpers already taken.** `internal/service` tests share one package. Each plan
  lists the existing test helper names (`grep -h '^func ' go/internal/service/*_test.go`) and
  says to reuse them, never redeclare them.
- **Check the Java a ticket names against the current Java.** Ticket text can describe older
  code (RGO-23's `canRepair` checks live in RepairRunner now). The plan follows current Java and
  says where the ticket is out of date.
- **Move tests or code across the split when a test needs it** (as RGO-23 took `handle()`), and
  record the move as a "Note from" in the later ticket.
- **Rerun concurrency tests many times.** Engine plans ask for `-race -count=10` or more on the
  ticket's tests and a goroutine-leak check (`checkNoGoroutineLeak`).
- **Java fixtures need no Mockito.** The shaded jar lacks it: Java fixture programs copy small
  loops or call package-private statics instead.

### Lessons from batch 7 (apply from batch 8)

- **Capture Java's HTTP behaviour from a running server.** Ticket text was wrong in places (the
  UI is served without a redirect; basic auth never runs; JSON date order varies between JVM
  runs). Start the built jar with SQLite storage on ports 18080/18081 and a config in the
  scratchpad, record responses with `curl -si`, commit them as test data, then stop it
  (`pkill -f "cassandra-reaper-5.2.0-SNAPSHOT.jar server"`). The plan follows the captures.
- **Compare JSON semantically.** Key order and number formatting (`3` vs `3.0`) differ from
  Jackson; tests parse both sides rather than comparing bytes, except where a ticket pins bytes.
- **Wait for CI with a loop that works in zsh.** `$ids` does not split on newlines in zsh: loop
  with `for id in ${(f)ids}` (or `gh run list ... --json status,conclusion` until none is
  pending), and give the wait a time limit.
- **Agents review their own work.** With no subagents, an agent's final review is a
  self-review. The orchestrator re-runs `make lint test build` before merging and lists the
  agents' judgment calls in the batch report.

### Lessons from batch 8 (apply from batch 9)

- **A real cluster finds what ported tests cannot.** Manual testing on a local node after the
  batch found three bugs (a schedule starting a second run of a unit while a manual run was
  RUNNING; the HTTP proxy tracking Cassandra's `repair-0` forever; a FAILURE and retry logged
  for every completed run). The first two were Java bugs that ported Java tests asserted. The
  verification tickets judge behaviour on a running cluster, not agreement with the port, and
  fail on unexpected `level=ERROR` log lines.
- **Check that recorded fixtures exercise the real path.** The recorded repair job
  (`httpproxy/testdata/job_status_repair.json`) came from a one-node, RF=1 cluster, so it was a
  "nothing to repair" `repair-0` job with a single COMPLETE. Repair recordings and scenarios
  need a replica to repair against (RF ≥ 2), plus one RF=1 case on purpose.
- **Resume an agent that hit the usage limit.** Send it a message (`SendMessage`) once the
  limit resets; it continues from its transcript. Don't start a new agent for the ticket.
- **Take the commit to wait on from git.** Pass `$(git rev-parse HEAD)` to the CI wait, never
  a typed or remembered SHA: a wrong one waits until the time limit.
- **`make ui` keeps the tree clean.** Since `fbc06bc7` the placeholder UI lives in
  `internal/webui/placeholder/` and `dist/` is ignored, so building the UI for a browser check
  leaves no modified tracked files.

## Roles

**Orchestrator** (this session):
1. **Pre-flight, once per batch.** Clean tree on `go-rewrite`, in step with `fork/go-rewrite`.
   `java`, `mvn` and `gh` are available, and the Java jar is built.
2. **Plan each ticket.**
   1. `git switch -c rgo-NN-<short-name> go-rewrite`.
   2. Read the ticket, the tickets README conventions, the design spec, and the Java sources the
      ticket names.
   3. Write the plan with `superpowers:writing-plans` to
      `go/docs/plans/<date>-rgo-NN-<short-name>.md`, in the style of the RGO-06 plan.
   4. Commit it on the branch.
   5. Settle builder's calls in the plan itself. Stop for the user only in the anti-goal case.
3. **Hand over.** Dispatch the implementation agent with the plan path and branch, and wait.
4. **Gate.** If the agent reports `done`:
   1. Re-run `make lint test build` on the branch.
   2. Fast-forward merge into `go-rewrite` and push to `fork`.
   3. Find the `Go` workflow run for that commit and `gh run watch` it.
   4. Ignore the Java `CI` and `check_pr_linked_issue` workflows: they already fail on this
      branch and aren't part of the gate.
5. **Fix.** On a red CI or local failure, dispatch a fix agent with the failing log. It commits
   on the ticket branch, or on `go-rewrite` for a post-merge fix, and the gate re-runs. Allow at
   most **2 fix attempts** per ticket, then the ticket counts as stuck.

**Implementation agent** (one `general-purpose` agent per ticket, fresh context):
1. Check out the ticket branch and execute the plan inline with `superpowers:executing-plans` and
   TDD. Commit per task, with messages in the existing `go/<area>: ... (RGO-NN)` style.
2. Run `make lint test build` in `go/`, then do a final self-review against the ticket's
   acceptance criteria and the porting rules. Fix what it finds.
3. Return a short report:
   - status `done` or `blocked`;
   - head commit;
   - deviations from Java;
   - judgment calls made during implementation;
   - if blocked, the exact question.

It does not merge or push. If the plan turns out to be wrong, it reports `blocked` with the
problem rather than redesigning. The orchestrator then corrects the plan and re-dispatches,
which counts as one fix attempt.

**Context note.** Planning in the orchestrator means its context grows with each ticket: ticket,
Java sources and plan. That is the main reason for batches of 5, with a fresh session per batch.

## When it stops (stuck)

The batch stops at the first of these. It leaves the work on its branch, sends a push
notification, and reports what happened and what's needed.

- Planning hits a decision only the user can make, or the implementation agent reports `blocked`
  for that reason or because a tool is missing.
- Local checks or the CI gate still fail after 2 fix attempts.
- A fast-forward merge isn't possible.

## Judgment calls left to agents

- The orchestrator settles builder's calls in the plan, the way RGO-04 to 06 did.
- Implementation agents record any further calls in their commit messages.
- The batch report lists all of them for the user.
- Work stops for the user only in the anti-goal case above.

## Housekeeping (my calls)

- The first commit of batch 1 updates the "Branching and integration" section of the tickets
  README to describe the practice actually used. Each ticket branch is fast-forward merged
  locally and pushed, and there's no per-ticket PR.
- Approving this design covers pushing `go-rewrite` to `fork` after each green ticket during
  batches 1 to 8 (batches 7 and 8 approved by the user on 2026-12-16). Batch 9 needs the
  user's approval before its first push (asked 2026-12-17). Nothing is pushed to `origin` or `master`.
