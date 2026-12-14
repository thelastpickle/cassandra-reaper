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

*Order is my call:* storage first because it leads to RGO-19/20 and the engine, the longest pole.
Batch 2's tickets depend only on work that is already done or in batch 1.

Batches 3 and 4 follow the critical path: 16 → 17 → 18 → 19 → 20 unlocks the engine, and
the engine carries the anti-goals about repair behavior, so its risk should show up first. The
user picked this over widening batch 4 to the HTTP track (RGO-35, 36, 37), which follows later.
In batch 4, RGO-12 (Java-written `reaper.db` compatibility) runs first because every engine test
runs on the real SQLite store. The batch ends with SegmentRunner complete (RGO-23, 24).

At the end of each batch the orchestrator reports and stops. The user starts the next batch in a
fresh session (`/clear`) with the same instructions.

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
  batches 1 to 4. Nothing is pushed to `origin` or `master`.
