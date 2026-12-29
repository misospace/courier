# Capacity-exhausted runs parked on unsafe workspace evidence

A capacity-exhaustion run can look stuck: the run sits in `BlockedExternal`,
its `CapacityRecovery` condition says `UnsafeWork`, the source's work item for
that attempt is still queued, and the run's coordinator pod is gone. This
runbook explains what the durable state actually proves, how to confirm it with
read-only steps, and how to recover without breaking ownership or losing an
attempt.

## The symptom

An operator sees:

- A Courier run in `BlockedExternal` with a capacity-exhaustion terminal
  diagnostic.
- Its `CapacityRecovery` condition is `False` with reason `UnsafeWork`: the
  operator holds ownership of the attempt's partial work.
- The source's work item for that attempt is still queued or still owned by
  the old attempt — nothing settled or released it.
- The run's coordinator pod is gone. Whether the run's workspace still exists
  depends on what survived.

The run is not wedged, and it will not self-settle while the evidence is
unsafe. Courier stops here on purpose: automatic settlement requires proof
that partial work is safely held remotely, and `UnsafeWork` is that proof
missing.

## What the durable state proves

**Workspace-safety evidence** (`status.workspaceSafety`) is the executor's
trusted snapshot at terminal handoff. `empty` proves nothing was left behind;
`pushed` proves partial work is on the remote only when its recorded remote
head and branch match the run's own; anything else — `dirty`, an unknown
state, or no evidence at all — holds ownership. It is a snapshot of the
workspace as the executor saw it at handoff, not a live observation.

**The workspace-loss record** (`status.workspaceLoss`, #1175) is written only
when the controller observes that every pod the run owns — the only handle to
the run's pod-scoped workspace — is gone, while the evidence does not prove
the work safe. What it claims: the workspace is no longer accessible. What it
never claims: that the tree was clean, that a writer was dead, or anything
about settlement; it carries no workspace content or secrets. Its presence
sharpens the reap hold from "unproven" to "unreachable".

**The last verified remote head** (`lastVerifiedRemoteHead` on the record) is
the last remote head the run verified: the evidence's freshly fetched remote
tip when it carried one, otherwise the run's resolved PR head. Empty when the
run verified no remote head at all. It is guidance for a restart, never a
claim that the remote still holds that head.

## How to confirm (read-only first)

Do all of this before you change anything. Confirm each item; do not infer.

1. **The hold.** Read the run detail's `reap.holds`. A capacity-exhaustion run
   held on unsafe evidence says so there; with a workspace-loss record it
   names the unreachable workspace instead.
2. **The evidence.** Read `workspaceSafety` on the run detail: the state,
   branch, head, and remote head the executor recorded. A `pushed` record
   proves safe only when its recorded remote head equals its recorded head,
   both non-empty, and its branch equals the run's branch.
3. **The loss.** Read `workspaceLoss` on the run detail. Present: every pod
   the run owned is gone and the workspace can no longer be reached. Absent
   with unsafe evidence: the workspace may still be retained — its pods may
   exist and its edits may still be retrievable.
4. **The remote.** Read the branch/PR on the forge and compare its head with
   the record's `lastVerifiedRemoteHead`. A mismatch means the remote moved
   after the run's last verification; do not assume the recorded head is
   current.

## Recovery options

Try the least invasive option that fits what you confirmed.

1. **Let it settle.** If the evidence proves the work safe — `empty`, or
   `pushed` with a matching remote head and branch — the fenced settlement
   runs on its own once every run pod has terminated. No operator action is
   needed; `UnsafeWork` means that proof is missing, not that settlement is
   broken.
2. **Retained dirty workspace.** If no loss record exists, the workspace may
   still be reachable. Preserve the dirty/unpushed work using the existing
   evidence retrieval procedure **before** the workspace is removed; evidence
   capture is bounded and best-effort, not a claim that every edit survived.
   Only then let the operator settle or release the attempt.
3. **Workspace lost.** If the loss record proves the workspace unreachable,
   Courier does not automate the restart. Settlement stops before any source
   call while the evidence is unsafe, and an explicit retry request on this
   run records a refusal (`automatic-recovery-channel`) instead of restarting
   the work. The settlement idempotency key and the settlement generation
   fences therefore never run on this path and do not fence a manual
   restart. Restart only through the source's fenced operator recovery, in
   this order:

   1. **Revalidate the head.** Re-read the branch or PR on the forge and
      compare its head with the record's `lastVerifiedRemoteHead`. A mismatch
      means the remote moved after the run's last verification. Restart from
      the head you just read, never from the recorded one.
   2. **Record the acceptance.** State in the recovery call's operator note
      that you accept the loss of the unpushed edits, and name the run, its
      attempt, and the loss record's `observedAt`. For the Dispatch requeue
      below this is the `note` field, which Dispatch records in the item
      history. The retained run, its diagnostic, and its loss record stay as
      the audit trail.
   3. **Confirm the writer is gone.** A missing pod object does not prove the
      process stopped: a force-deleted pod on a partitioned node can keep
      running. Confirm writer death with evidence beyond the pod objects:
      check the branch or PR on the forge and the source for any activity
      from the old attempt since the loss record's `observedAt`, and confirm
      the source shows no live or settling writer for the attempt. The
      source's run ledger is advisory: a worker that never reported reads as
      `unknown`. If you cannot establish that the writer is gone, leave the
      hold and escalate instead of restarting.
   4. **Release through the fenced recovery.** First verify on the source
      that the item's current attempt is the lost run's recorded attempt: for
      a Dispatch PR-fix item, compare the generation carried in the run's
      `spec.workItemID` with the item's current generation on Dispatch. If
      they differ, or the item is not QUEUED with a hand-out at that
      generation, leave the hold and escalate. The requeue below releases
      whatever owns the item now, and it accepts BLOCKED, PARKED, and FIXED
      items without any writer-death confirmation. When the item is QUEUED
      with a hand-out at the lost run's generation, call
      `POST /api/pr-fix-queue/requeue`. The first call returns a confirmation
      prompt that names the recorded hand-out holders when any are present
      and carries a token in its `confirmSnapshot` field; confirm the named
      holders are the lost run's attempt, then call again with
      `confirmWriterDead: true` and that token as `snapshotToken`. Dispatch
      refuses while the run ledger shows a live or settling writer or cannot
      be read, refuses a token that no longer matches the hand-out records it
      read, and mints a
      fresh generation under a compare-and-set pinned to those records, so a
      stale confirmation releases nothing and the old generation stays
      fenced. For any other item or source, use its equivalent attempt-fenced
      operator recovery. If the source cannot fence the release to the
      recorded attempt — the Dispatch issue `unclaim` endpoint is not
      attempt-fenced — do not restart; leave the hold and escalate.
   5. **Let discovery run.** The source offers the fresh attempt and
      Courier materializes it as a new run. The lost run stays retained.

## Resumable capacity parking and fallback

A lane with `spec.capacityParking` can park a confirmed native
`capacity_exhausted` ending without settling the source attempt. Read
`status.capacityPark` or `capacityPark` on the run detail to see the state, wait
reason, checkpoint validity, parked age, wake reason, and recovery result.

The operator parks only when the run has a bounded checkpoint and trusted
`empty` or `pushed` workspace-safety evidence. It waits until every other run
pod and writer is drained. It then keeps the run in `BlockedExternal` outside
lane capacity and renews source ownership through the optional
`CapacityOwnershipRetainer` capability. A probe runs at `nextProbeAt` with
jitter. A wake requires valid ownership, available lane concurrency, no active
capacity cooldown or external-capacity block, unchanged lane model and context,
and no operator suspension or cancellation.

When a condition prevents parking or wakes fail, the run uses the existing
capacity-recovery handoff:

- If the checkpoint is missing, corrupt, over bounds, or backed by `dirty` or
  `unknown` workspace evidence, `capacityPark.checkpointValid` is false and
  the run uses the existing fenced handoff. It does not resume the checkpoint.
- If the adapter lacks `CapacityOwnershipRetainer`, the operator settles the
  attempt through `CapacityRecovery`. A valid checkpoint is marked
  `resumeEligible`. A successor may use it only after a fresh valid claim
  matches the immutable goal, repository, branch, lane model and context, and
  source work identity.
- If ownership renewal is stale, unsupported, or unavailable, the park
  abandons to the existing handoff. A stale or superseded authority never
  resumes.
- If the park reaches `maxParkSeconds` or `maxWakeAttempts`, or the operator
  cancels it, the park abandons to the existing handoff and does not resume
  the checkpoint.
- If the lane is suspended, the park waits without spending a wake attempt. If
  the capacity cooldown is active, the next probe is after the cooldown with
  jitter. Both conditions remain authoritative until they clear.

An operator can inspect `status.conditions` for `CapacityRecovery` and
`LaneProfile.status.capacityCooldown` for the lane cooldown. Do not delete a
parked run while ownership is retained. Settle or cancel it through the
existing controls.

## What not to do

- **Do not clear the hold by hand.** The `UnsafeWork` condition is the
  operator's own stopping reason; deleting or rewriting it does not move the
  source's ownership.
- **Do not delete the retained run.** Its diagnostic, evidence, and loss
  record are the audit trail for what was lost and why; deletion destroys the
  only record and can race a live settle.
- **Do not bulk-requeue the source.** Restarting items without confirming
  ownership and a revalidated head starts duplicate writers against attempts
  the operator has not inspected.
