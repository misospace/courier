# PR-fix runs stuck between Verifying and the Dispatch queue

A PR-fix attempt can look stuck: a Courier run sits in `Verifying`, while the
matching Dispatch PR-fix record sits `QUEUED` and does not reach a worker. This
runbook explains what is really happening, how to confirm it with read-only
steps, and how to recover without breaking ownership or losing an attempt.

It is about the lifecycle boundary between Courier and Dispatch. The
execution-observation payload problem is a separate issue (#1016) and is **not**
the cause here. See "The observation report is not the cause" below.

## The symptom

An operator sees:

- A Courier run that published its work and has been in `Verifying` for a long
  time.
- The Dispatch PR-fix record for the same pull request is `QUEUED`, at some
  generation, with an acknowledged hand-out for that generation.
- The live pull-request head is different from the head the run recorded.
- GitHub reports `CHANGES_REQUESTED`, or a merge conflict.

Dispatch may also show an idle reason like `stale-acknowledged-handout`. That
flag only says the acknowledgement has aged past a liveness window. It is a
diagnosis label, not a decision, and it does not by itself re-offer the item.

## What is actually happening

Two systems hold two pieces of the same attempt.

Courier's side:

- When a run publishes, the coordinator exits. The operator keeps the run in
  `Verifying` and watches the pull request and its checks
  (`observeVerifying` in `internal/controller/coderun_controller.go`).
- A `Verifying` run reserves no lane slot, and it holds no live workspace. It is
  a record that says "this attempt published and is reconciling with the
  world." It is **not** proof that any worker still owns a checkout.
- The run's source attempt is fenced by generation. The runner keeps that
  generation out of discovery (an "exclusion") so a second worker cannot be
  started for the same generation
  (`internal/source/runner.go`).

Dispatch's side:

- Acknowledging a hand-out pins that generation. Dispatch will not hand the same
  agent the same generation again, and it protects that generation from its
  stale-handout reclaimer while the agent still looks alive.
- New evidence (a new head, `CHANGES_REQUESTED`, a comment) does **not** open a
  fresh generation while an acknowledged hand-out is still live. Dispatch waits
  for the run to settle and report, or for a reclaim, or for an operator.

So a `Verifying` run that has not reported yet keeps its generation fenced.
That is correct: it is what stops two writers racing on one pull request. The
item is not lost. It is waiting for its owner to settle, or for a controlled
requeue.

## The run settles and releases the fence

`Verifying` is not permanent by accident. Most observations move the run
forward, and each forward move sends a source report that lets Dispatch open a
fresh generation:

| What the run sees | Run phase | Effect on the queue |
| --- | --- | --- |
| Pull request merged | `Done` | work shipped; source resolves |
| Checks green (settled) | `AwaitingReview` | reports; retained evidence can reopen a fresh generation |
| Fix-pr checks red | `Failed` | reports; the PR-fix queue retries on its own policy |
| Pull request closed, no open PR | `NeedsHuman` | reports as a human block |

## The shape that stays put

One shape has no timer and stays in `Verifying` on purpose: the pull request is
open and not a draft, but its checks have not registered or never settle. A
common case is a conflicting pull request where CI does not run, so the run
observes zero checks. Courier bounds a run that is **stuck**, not a run that is
merely **waiting**, and a not-yet-registered check set is treated as "not enough
information yet" (`observeState` in `internal/controller/observer.go`). So the
run keeps observing instead of guessing an outcome.

This is expected behavior. It does not mean the worker is still running. It
means Courier will not fabricate a verdict from a missing check set. The
operator decides what to do next.

## Diagnose safely (read-only first)

Do all of this before you change anything. Confirm each item; do not infer.

1. **Current pull-request state.** Read the pull request through the forge
   `read-pull-request` capability. Note its state (open/merged/closed), its
   merge/conflict state, its current head, and its review decision. Do not use a
   forge-specific CLI or the run's memory of the pull request.
2. **Exact attempt identity.** Read the run's source work identity. For a
   Dispatch queue-backed fix this carries `repo#pull-request@generation`. Also
   read `status.headSHA` and `status.lastCommit`. Together they say which
   generation this run owns and which head it published.
3. **Publication.** Compare `status.lastCommit` (the commit the run published)
   with the pull request's current head. If they differ, the head moved after
   this run published — a human pushed, another tool moved it, or the branch was
   retargeted. The run no longer owns the current head.
4. **Ownership.** For Dispatch work, confirm the original claimant and that its
   queue lane is the one this connector is configured for
   (`internal/source/dispatch/ownership.go`). Do not infer ownership from the
   hand-out recipient, the pull-request author, or a branch prefix.

Operator-visible signals that already exist:

- The discovery dedupe log line "work item was offered again while a retained
  run still owns it" names the retained run, its phase, and — for a `Verifying`
  owner — an operator action that says the run published and is reconciling, and
  warns against requeueing the acknowledged generation.
- A run on a lane with a CI-repair policy that cannot attribute the observed
  head carries the `CIRepairInapplicable` condition (reason `HeadUnattributable`).

## Recover safely

Try the least invasive option that fits what you confirmed.

1. **Let it settle.** If the pull request's checks are still running or will
   register, wait. When the run sees a settled green or a red result, it reports,
   and Dispatch can open a fresh generation. This needs no operator action.
2. **A new generation reaches a worker automatically.** Exclusions are scoped to
   one generation. If Dispatch issues the same pull request at a newer
   generation, Courier offers it and starts a new run, while the retained run and
   its attempt stay intact. Confirm the offered generation differs from the run's
   recorded generation before you expect a new worker.
3. **Retry a terminal run explicitly.** The retry targets are the terminal
   failure phases `Failed` and `NeedsHuman`, and only those. Request an
   explicit retry per [docs/explicit-retry.md](./explicit-retry.md); it
   requeues with a fresh attempt identity. Every other phase is refused with
   `not-retryable-phase`: `AwaitingReview` and `HandedOff` await review, not a
   rerun, and a retry does **not** apply to a `Verifying` run — the run is
   still settling and still fences its generation.
4. **Fenced operator requeue on Dispatch.** If the pull request has new,
   actionable feedback but the acknowledged generation will not reopen on its
   own, a Dispatch operator requeue is the source-owned recovery, and for the
   stuck shape it is fenced. Dispatch accepts a requeue of an item that is
   `QUEUED` with a hand-out stamped at its current generation only with an
   explicit `confirmWriterDead` confirmation, refuses it while the run ledger
   shows a live or settling writer, and mints a fresh generation under a
   compare-and-set pinned to the hand-out records it read. The acknowledged
   generation stays fenced exactly as described above. Two facts from
   Dispatch's source bound that confirmation. First, a worker that has not
   reported yet leaves no ledger row and reads as `unknown`: the ledger is an
   advisory floor, so confirm the writer is gone yourself before confirming.
   Second, marking the item back to `QUEUED` is **not** a recovery here — a
   mark opens a fresh generation only when the item is not already queued.
   Dispatch's bounded stale-handout reclaimer can also reclaim, but two facts
   matter: it is **disabled by default**, and it only reclaims a generation
   once **every agent that acknowledged it is provably inactive** for the
   window — and that guard looks at the whole agent, not one item. So a live
   connector that is busy with other work keeps one stale acknowledged
   generation protected. Do not count on the reclaimer. Confirm your
   deployment's settings (the knobs are listed under "What is still
   unverified or owned elsewhere"), or requeue.

## What not to do

- **Do not blanket-requeue.** Requeueing every queued PR-fix item resets work you
  did not inspect and can start a duplicate writer against a live attempt.
- **Do not reset or force-push the branch.** The published head is the world's
  record of what shipped. Recovery starts a fresh attempt; it never rewrites the
  old one.
- **Do not delete the retained run to "clear the exclusion."** Dispatch will not
  hand the same agent the same generation again whether or not Courier excludes
  it, so deleting does not unblock the item. It only destroys the audit trail and
  can race a live settle.

## The observation report is not the cause

Courier sends best-effort execution observations to a Dispatch route for
visibility only. That report never claims ownership, never touches a generation,
and is not the ledger Dispatch uses to decide liveness. A rejected observation
(including an HTTP 400 from the payload problem tracked in #1016) cannot stall a
queue, a hand-out, or a settlement. Keep the two issues separate.

## What is still unverified or owned elsewhere

- **Automatic reopen on a changed head is a Dispatch lifecycle decision.** While
  an acknowledged hand-out is live, Dispatch records new evidence but does not
  open a fresh generation until the run reports, a reclaim fires, or an operator
  requeues. Making Dispatch reopen a generation on new evidence for a live,
  acknowledged generation is a Dispatch-side change, and it is **not** required
  for Courier to work correctly today. Dispatch ships the fenced operator
  release for this shape and tracks automatic recovery there as an open plan
  (its `docs/pr-fix-recovery-policy.md`, "Settled generations held by stale
  acknowledged hand-out"). Courier recovery does not wait on that plan.
- **The stale-handout reclaimer is environment-specific.** It is disabled by
  default and agent-liveness-guarded. Whether it ever fires for a given stuck
  ack depends on that Dispatch deployment. Three Dispatch-side facts back this
  runbook, and all three were read from Dispatch's source, not assumed. An ack
  pins its generation. The scheduled reclaimer is off by default. The
  reclaimer's liveness guard looks at the whole agent, not one item. These
  behaviors are deployment-tunable. The scheduled sweep is opt-in:
  `DISPATCH_PR_FIX_SWEEP_INTERVAL_MS` must be a positive interval. The
  scheduler itself is gated by `DISPATCH_SCHEDULER_ENABLED`. The manual sweep
  endpoint stays callable even when the schedule is off. The reclaimer skips a
  generation while any agent that acknowledged it shows activity inside
  `PR_FIX_ACK_LIVENESS_MS` (24 hours by default). Confirm your deployment's
  settings before relying on either recovery path.
- **Courier never treats `Verifying` as workspace ownership.** A `Verifying` run
  fences its generation and reconciles with the world; it does not hold a
  checkout. Any future "release the fence on a superseded head" behavior must
  still preserve generation fencing, publication, and the no-duplicate-writer
  rule, and has deliberately not been added here.
