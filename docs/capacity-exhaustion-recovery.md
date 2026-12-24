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
   restart only from a revalidated remote head — re-read the branch/PR on the
   forge, do not trust the recorded head — and only with explicit operator
   acceptance that unpushed edits are lost. Perform the restart through the
   source's item-specific operator recovery procedure; Courier does not
   automate it. Three invariants fence it: never restart while a writer for
   the attempt is still live, never restart against a stale source generation,
   and never settle the same attempt twice — the settlement idempotency key
   is per-attempt and the source's generation fences reject stale settlements.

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