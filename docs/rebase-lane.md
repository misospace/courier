# The rebase lane (#715)

A dedicated execution path for mechanical rebase work. When Dispatch classifies
a queued PR followup as `REBASE` (misospace/dispatch#1327), Courier must never
run it as ordinary PR repair: the fix-pr path merges the base into the branch
during workspace preparation and instructs the coordinator to never rebase or
force-push — the exact opposite of the task's contract. This document records
the version-safe contract Courier implements, the supported version
combinations, and the operator configuration that enables the lane. It pairs
with misospace/dispatch#1327 (queue support) and misospace/dispatch#1532
(strict rebase-only intake and negotiated handout eligibility).

The engine also serves fix-pr runs (#887): a fix-pr run whose pull request the
forge reports conflicting with its live base replays the branch before any
workspace preparation, under the same lease and the same mechanical rules
described below. This is why a conflicting pull request that carries review
feedback is not handed to the rebase queue. The replay happens inside the fix
run. A conflict the replay cannot resolve because a file is over the model
prompt bound is not a decision at all (#1095). The file is never sent
truncated. The pre-flight falls through to the ordinary path, and the merge
preparation leaves the conflict for the full-context coordinator to resolve.

Both the legacy OpenCode executor and the native secure control path run this
engine. In native secure control the pre-flight runs in the trusted control pod
before any coordinator model session and before capability probes. It takes the
work tip and base tip from a broker snapshot, uses a dedicated control
workspace, and publishes only through the broker's leased bundle import and
leased force-with-lease publication routes. A clean or blocked pull request
causes no publication and no comment. A semantic conflict posts a bounded
human-readable refusal note to the pull request in addition to the structured
`rebaseRefusal` source evidence. OpenCode remains the supported fallback path
until a live secure canary records both the published ending and a
semantic-conflict ending.

## What a rebase run is

A `REBASE` PR-fix item materializes as a CoderRun with `spec.mode: rebase` and
the PR number as `spec.ref`. The mode is preserved end to end — discovery, run
creation, recovery (claim receipt, capacity settlement, retry requeue all keep
the `followup-pr` transport type and the exact `prFixItem` receipt), execution,
and outcome reporting — so a rebase attempt can never silently become fix-pr
work.

Execution is trusted deterministic code, not a model session. The legacy
executor binary and the native secure control pod both take an explicit
pre-flight branch before workspace preparation:

1. **Workspace preparation adopts the PR branch verbatim** (`SkipBaseSync`):
   no base merge is ever started. Fix-pr preparation is unreachable from this
   path.
2. **Identity checks** run first: the fork/head-ownership guard, the live
   pull-request base guard (the actual PR base is read through the forge
   capability, exactly as fix-pr reads it), and the admission head.
3. **The rebase engine** (`internal/rebase`) re-reads the remote head, leases
   the attempt to it, and replays the branch onto the pull request's live
   base. Conflicted hunks are classified by closed rules: a one-sided edit
   (the diff3 base section proves which side moved) and a comment-only overlap
   where one side is a subset of the other. Anything else — two-sided code
   edits, deletions against modifications — stops the attempt for a human with
   the file list. The rules never pick a side for
   code and never merge code text. When the operator explicitly enables
   model-assisted conflict resolution (below), the engine may hand the
   episode's first rejected set to the configured coordinator model for one
   validated resolution attempt; the closed rules, the validation, the
   lease, and the bounded checks all still govern what may land. A disabled
   (nil) resolver is the same closed-rules engine with one deliberate
   refinement: a conflicted path that is not a regular file — or not a name
   the filesystem accepts at all — stops the attempt for a human (named,
   with reason) instead of being read or written through; every such
   episode still ends parked for a human, and no model-assisted code can
   run on that path.
 4. **Bounded repository checks** run before publication: rebase fully
    completed, tree clean, branch identity unchanged, base contained, no change
    lost, plus a bounded `go build ./...` when the repository is a Go module.
    The replay drops commits whose change git reads as previously applied, so
     a commit-count fall is accepted only on a content verdict, never a commit
     one: `merge-tree` of the pre-rebase head into the rebased branch, with the
     single best merge base the pre-rebase head shares with the base tip, must
     merge clean and return the rebased branch's own tree. Then every change
     the PR makes — text, mode, or binary content alike — provably survives,
     whichever commits the replay chose to keep, keep whole, or shrink. The
     verdict is only sound for one fork point and a merge that cannot settle a
     divergence on its own, so two shapes refuse instead of guessing: a history
     with several best merge bases (the same merge answers differently under
     each), and any merge driver that can settle a divergence on its own — a
     configured driver, or git's built-in union, which merge=union activates
     without a config entry. A driver is git's standing permission to keep one
     side of a divergent path and report success, which would hand back the
     rebased tree as proof of a change the driver discarded. The driver check
     overrides every configured driver and the built-in union with a failing
     command, so a divergent driver path conflicts; git never consults a driver
     for identical or one-sided changes, so those still merge. A flattened base-sync
    merge publishes; a flattened merge that lost a merge-only resolution does
    not, because the merge-back brings the lost file and moves the tree. A
    change upstream added and later reverted is dropped as previously applied
    while the tip no longer carries it, and the merge-back re-applies it. No
    commit-granular accounting can decide these cases: the count never says
    which commits went missing; an intentionally empty commit reads as
    equivalent to an empty twin; two originals sharing one context-free patch
    identity leave a single replay ambiguous as to which it stands for; and
    upstream taking part of a retained commit's patch shrinks its replay past
    any patch match. A conflicted merge-back is never read as carried, and a
    count fall that is not so explained fails the attempt before publication.
    A build failure in a PR-touched path is a semantic verdict; a failure only
    outside them predates the replay and does not block publication. A failed
    build whose output overflowed the capture bounds (4 MiB stdout / 1 MiB
    stderr), that did not complete within its check deadline, or that failed
    without naming any attributable source path (an environmental refusal such
    as a newer required toolchain) stops publication instead: the discarded
    tail may carry the PR-touched-path error, and incomplete evidence never
    yields an unrelated verdict.
5. **Publication** is `git push --force-with-lease=refs/heads/<branch>:<head>`
   to the existing PR branch and nothing else. The legacy executor performs it
   directly. Native secure control performs it through the broker's leased
   publication route after a leased bundle import. In both paths the broker or
   engine re-checks that the branch still carries the leased head, the pull
   request still names this head and base, and the proposed commit includes the
   live base tip before pushing. A concurrent writer's push is refused, never
   overwritten. A vanished branch is never silently recreated.
6. **Pre-publication authorization** (fix-pr pre-flight only): a non-fast-forward
   rewrite rides a live pull request, and a retarget or close leaves the leased
   head OID unchanged, so the engine's publication seam re-reads the pinned
   request through the forge capability and publishes nothing unless it is still
   open and still names this head and base. This narrows the window between
   reading the forge and pushing git but cannot close it — there is no atomic
   API-plus-git transaction — so the residual race stays open by design and the
   head lease is the backstop. A declined publication ends the fix-pr run for a
   human; it does not fall through to the ordinary path.

### Outcomes

| Engine outcome | Executor ending | Run phase | Source report |
| --- | --- | --- | --- |
| published | exit 0 | Verifying | (world verification settles it) |
| up-to-date | exit 3, declared no-change | Verifying | (world verification settles it) |
| semantic conflict | exit 2, needs-decision | NeedsHuman | `blocked` report settling the item alone (human decision or episode transfer), carrying bounded `rebaseRefusal` evidence |
| remote head moved | exit 1 | Failed | `failed` (the source's attempt cap governs) |
| failed | exit 1 | Failed | `failed` |

One attempt per conflicting episode: the engine never retries itself, and a
declined or failed attempt returns the episode to the source's own bounded
attempt policy.

The semantic-conflict blocked report carries the engine's typed conflict
evidence as a bounded `rebaseRefusal` object — `kind`
(`nonmechanical_conflict`), conflicting files, the redacted worker reason, the
base ref, and the verified remote head — with `blockReason: human_decision`,
so a Dispatch receiver can transfer the conflict episode onto an authorized
repair attempt. The report settles the queue item exclusively: no independent
BLOCKED mark rides alongside it, because a mark landing after a failed or
ambiguous report would clear the live receipt the transfer requires. The
fields are evidence only: the source derives episode identity from its own row
state, and the values are bounded and redacted at every hop (executor,
operator durable status, source adapter) — wire bounds count UTF-16 code
units, the receiver's JavaScript string length, and the handoff line drops
optional refusal detail before the reason gives ground so it fits the pod
termination-message budget — so a malformed value fails closed to the ordinary
blocked body. Both runtimes also post a human-readable note with the base,
conflicting files, explanation, and expected head to the pull request through
the configured forge or broker comment surface. Every other ending keeps its
current report unchanged.

## The rebase-only intake contract

Capability means the connector can execute the task safely — not that it can
parse the label. The contract is negotiated per Dispatch binding, never at
startup, so an optional rebase lane can never become a general dependency.
Courier implements the wire contract Dispatch shipped in misospace/dispatch#1533
(the versioned intake handshake of misospace/dispatch#1532).

A binding configured as a rebase executor declares the intake contract on
every `next-task` call:

```
GET /api/agents/<agent>/next-task?...&work_scope=rebase-only&work_scope_version=1&capabilities=rebase-executor:1,rebase-model-executor:1
```

- `work_scope=rebase-only` — the poll serves only mechanical rebase work.
- `work_scope_version=1` — the version of the `work_scope` shape.
- `capabilities=rebase-executor:1` — Courier implements the mechanical rebase
  execution contract (the capability is proof, not a request).
- `capabilities=rebase-model-executor:1` — Courier implements the
  model-assisted rebase contract (misospace/dispatch#1674). It rides
  alongside the mechanical proof, never instead of it, and a denial of this
  capability never fails rebase negotiation — it only withholds model
  authorization (see "Model-assisted conflict resolution").

A deployment that has adopted the contract answers with a versioned intake
acknowledgment on the task:

```json
{
  "intake": {
    "version": 1,
    "scope": "rebase-only",
    "scopeEnforced": true,
    "capabilities": [
      { "name": "rebase-executor", "requested": 1, "granted": true },
      { "name": "rebase-model-executor", "requested": 1, "granted": true }
    ]
  }
}
```

Fail-closed rules — none of these is ever read as successful negotiation:

- **Absent intake acknowledgment**: the declaration was ignored (an older
  Dispatch). Offered work is declined unclaimed; idle stays idle (there is
  nothing to decline), with the missing acknowledgment surfaced in connector
  diagnostics.
- **Unknown contract version**: any `intake.version` other than `1` fails
  negotiation.
- **Wrong scope**: any `intake.scope` other than `rebase-only` fails
  negotiation.
- **Unenforced scope**: `intake.scopeEnforced` other than `true` fails
  negotiation — "declared but not enforceable" is never read as honored.
- **Capability not granted**: a `rebase-executor` verdict with
  `granted: false` unlocks nothing.
- **Capability requested at another version**: a `rebase-executor` verdict
  with `requested` other than `1` is a different claim and fails negotiation.
- **Model-assist verdict**: a `rebase-model-executor` verdict that is absent
  or `granted: false` — a pre-#1674 Dispatch answers `unknown-capability` —
  removes model authorization from this poll's offers. Unlike the
  `rebase-executor` verdict it never fails rebase negotiation: the
  mechanical-only path stays correct.
- **Ignored scope**: ordinary work returned to a negotiated rebase-only
  connector is a protocol error, never accepted and never released on the
  item's behalf.
- **Missing receipt**: a rebase offer without a valid `prFixItem` receipt is a
  protocol error; it can never be settled truthfully, so it is never accepted.
- **Missing task type**: an unsupported task type fails discovery as before.

### Declining incompatible work

A rebase offer Courier cannot safely execute (capability not negotiated,
negotiation failed) is declined **before** any claim, run, branch change, or
publication. The decline uses the defined release path: the generation-fenced
`waiting-external` mark on the exact receipt (`repo`, PR, generation), which
keeps the item discoverable for a compatible rebase executor without consuming
attempt budget, fabricating completion, or parking a human.

If the deployment refuses that release — an older Dispatch without the
recoverable-wait mark, or any refusal Courier cannot prove moot — the decline
surfaces with the full ownership evidence (receipt id, generation, handout
token) and latches for that generation: one release attempt per generation per
process, never an indefinite retry. The source's stale-handout reclaimer
remains the documented bounded recovery path for the unacknowledged handout.
Courier never fabricates success, resets generations, steals ownership, or
leaves the release retrying forever.

## Runtime support and advertised capabilities

The legacy OpenCode executor and the native secure control path both implement
the mechanical rebase lane and the fix-pr pre-flight. The Dispatch connector
advertises `rebase-executor:1` and `rebase-model-executor:1` only on a binding
that the operator configures as a rebase executor with
`--dispatch-rebase-executor` or as a rebase-capable connector with
`--dispatch-rebase-capable`. It does not advertise either capability for any
other binding or mode.

Native secure control uses the control pod's deployment model gateway for
model-assisted conflict resolution. It adds no new credential mount and keeps
the same per-hand-out grant gate: both the deployment flag and the source grant
must be present, or the resolver stays unset and the run makes no model call.
Worker egress and credential isolation do not change. The legacy path stays
available as the fallback. OpenCode retirement remains a follow-up after the
live secure canary passes.

## Supported version combinations

| Courier | Dispatch | Behavior |
| --- | --- | --- |
| old (≤ 0.1.16) | any | Unchanged legacy behavior — including the unsafe REBASE→fix-pr mapping this change fixes. Upgrade Courier first. |
| new | old (no contract) | Ordinary lanes unaffected. A rebase-lane binding declares the rebase-only intake, gets no intake acknowledgment, and declines every offer unclaimed; ordinary work on that binding is also declined while the declaration goes unanswered. |
| new | new (contract adopted) | REBASE work flows as rebase runs under the negotiated v1 intake acknowledgment. |
| new | new, contract version > 1 | Fails closed: unknown contract version is declined, never guessed at. |

Both release orders fail safe, and neither release requires a simultaneous
upgrade: rebase intake stays disabled until both peers support the contract,
while every non-rebase lane keeps operating with older Dispatch deployments
(they send no intake declaration at all — their discovery bytes are
unchanged).

## Owning-lane rebase (#886)

A dedicated rebase connector is not the only safe place for a mechanical
rebase. The lane that owns a conflicted pull request already has its branch,
goal, and claim, so a normal binding can run the rebase itself. An operator
marks such a binding **rebase-capable**:

```
--dispatch-rebase-capable <agent identity>
```

or, in the chart, `rebaseCapable: true` on the lane entry (which needs an
explicit `agentName`). A rebase-capable binding differs from a rebase
executor in one thing: it declares
`capabilities=rebase-executor:1,rebase-model-executor:1` on every
`next-task` call **without** `work_scope=rebase-only`. Dispatch (misospace/
dispatch#1532) reads the capability as the proof this client can execute a
mechanical rebase and may hand it REBASE followups, while the unscoped poll
keeps serving the lane's ordinary work.

Server-side eligibility still runs through the `DISPATCH_REBASE_AGENTS`
pool, and the pool form matters. The pool also marks every name it lists
a dedicated rebase executor (misospace/dispatch#1615): Dispatch keeps
pool names out of claimant resolution for non-REBASE work, and the handout
gate refuses any non-REBASE item whose recorded claimant is a pool name.
Naming an identity in the pool therefore puts that identity's ordinary
fix work at risk, in either form:

- **The lane's own agent in the pool.** One identity that is both the
  lane's ordinary agent and a named pool member loses its ordinary
  PR-fix routing: its claims are excluded at resolution and refused at
  handout, so the lane rebases while its repair work stalls. This
  direct form waits on a Dispatch change that separates lane eligibility
  from the dedicated-executor claimant exclusion
  (misospace/dispatch#1701).
- **A separate same-lane identity in the pool.** A second binding with
  its own agent identity (for example `courier-rebase`) on the owning
  lane's queue lane keeps the ordinary agent outside the pool, but it
  does not make the new identity safe. The binding declares no work
  scope, so Dispatch serves it the lane's ordinary work too,
  implementation tasks included. When that identity authors work and
  becomes its claimant, its own non-REBASE PR-fix claims hit the same
  exclusion and refusal, and the new work strands. The lane's existing
  PRs stay routable; work the pool-named identity authors after
  enablement does not. Do not deploy this form as a workaround.

The bare `*` pool avoids the exclusion: it names no executor identities,
so claimant resolution excludes nobody and the owning connector keeps its
ordinary claims. But `DISPATCH_REBASE_AGENTS=*` is Dispatch's explicit
unrestricted opt-in: every polling agent becomes lane-eligible and the
fail-closed local-only allowlist (#1327) is gone. A REBASE handout still
requires the client's `rebase-executor:1` declaration, but treat `*` as
the debugging/backcompat option, never the normal rollout.

No pool form is a safe normal enablement for owning-lane rebase today.
The safe dual-role form needs misospace/dispatch#1701. What this change
ships is the preparation slice: the `--dispatch-rebase-capable`
declaration, the chart wiring, the startup validation, and the
fail-closed acceptance rules below, all dark by default. No production
configuration changes, and #886 stays open until the Dispatch change
lands and this section can document a safe enablement. Before any
enablement, re-check this section against Dispatch main: REBASE
eligibility must still follow the `rebase-executor:1` declaration and
not the poll's work scope — the next-task route gates a REBASE handout
on the item's dispatched lane and the declared capability, so an
unscoped poll that declares the capability can still receive REBASE
work.

The rules that stay closed:

- A REBASE offer on a rebase-capable connector is accepted only on an intake
  acknowledgment with contract version 1 that grants `rebase-executor` at the
  requested version. A missing, malformed, wrong-version, ungranted, or
  scope-asserting acknowledgment fails closed: the offer is declined through
  the same receipt-fenced release path, never mapped onto fix-pr, and never
  retried per generation.
- Ownership keeps full lane equality for that work: the handout is admitted
  only when its original claimant is bound to this connector's own queue
  lane. The lane that owns the claimant does the rebase; a foreign-lane
  capable connector declines it, and every lifecycle boundary revalidates
  the same verdict.
- One rebase per branch never comes from here. Dispatch enforces
  concurrency one on the rebase lane with a serialized admission gate, and
  the claim stays generation-pinned, so two connectors cannot hold the same
  rebase, including after a reclaim sweep. Publication stays the
  head-lease force-push to the observed admission head in the legacy executor,
  and the broker's leased publication route in native secure control.
- A binding cannot be both designations at once. The manager stops at
  startup when one agent names itself both `--dispatch-rebase-executor` and
  `--dispatch-rebase-capable`, and each designation must resolve to exactly
  one configured binding.

Both modes coexist: a dedicated rebase executor still accepts pool-routed
REBASE work across lanes (#787), and every undeclared binding still declines
it.

## Operator enablement

No production configuration changes with this feature. To enable the lane when
the paired Dispatch release ships (see #1327/#1532 for the server side — the
agent allowlist, the serialized concurrency-one gate, and rebase-only intake):

1. Add a Dispatch binding for a dedicated agent (e.g. `courier-rebase`) with
   its own queue lane:
   `--dispatch-lane-binding rebase-lane:courier-rebase:courier-rebase`
2. Declare it a rebase executor. The flag names the agent identity of the
   binding, not its queue lane:
   `--dispatch-rebase-executor courier-rebase`
3. Create the LaneProfile the binding names — the planned shape is a local
   lane with concurrency 1 and a single coordinator role, no delegation:

   ```yaml
   apiVersion: courier.misospace.dev/v1alpha1
   kind: LaneProfile
   metadata:
     name: courier-rebase
   spec:
     concurrency: 1
     roles:
       coordinator: litellm/qwen3.8-27b
   ```

   The coordinator role satisfies the lane schema and the pod contract;
   rebase execution itself is the trusted deterministic path.
4. Keep the DISPATCH_REBASE_AGENTS allowlist on the Dispatch side in step with
   #1327/#1532 so the server grants rebase tasks only to this agent.

The Helm chart renders the same declaration from the lane binding. Set
`rebaseExecutor: true` on the lane entry and give that entry an explicit
`agentName`:

```yaml
dispatch:
  lanes:
    - queueLane: rebase-lane
      laneProfile: courier-rebase
      agentName: courier-rebase
      rebaseExecutor: true
```

The chart refuses a lane entry that sets `rebaseExecutor: true` without an
explicit `agentName`. The rebase executor is named by its agent identity, so
that identity must not change when the queue lane changes. The chart also
refuses a lane entry that sets `rebaseExecutor: true` when `dispatch.enabled`
is false, and it refuses one that combines `rebaseExecutor: true` with
operator-supplied `--dispatch-lane-binding` args in
`controllers.main.containers.main.args`. Declare the rebase executor with an
operator-supplied `--dispatch-rebase-executor` arg in that case.

## Startup validation

The manager settles the rebase executor when it starts. The manager never
guesses which binding the operator meant, and it never starts with a
designation it cannot resolve to exactly one configured binding.

The manager stops with an error in these cases:

- `--dispatch-rebase-executor` names an agent identity that no configured
  binding uses. The rebase-only intake contract would stay undeclared, and
  REBASE work would run as ordinary work.
- `--dispatch-rebase-lane` names a queue lane that no configured binding uses.
  This is the same drift under the deprecated name.
- `--dispatch-rebase-lane` names a queue lane that carries more than one
  binding. Every one of those bindings would declare the rebase-only intake
  contract. Dispatch refuses ordinary work for an agent outside its rebase
  worker pool, so the whole queue lane would idle.
- The operator sets `--dispatch-rebase-executor` and `--dispatch-rebase-lane`
  together. One designation must have one reading.
- The operator names a rebase executor while Dispatch discovery is disabled.
  No binding exists, so the designation names nothing.

The manager logs a warning when a configured binding reads like a rebase
executor but is not declared as one. A binding whose queue lane, agent
identity, or lane profile name carries the word `rebase` reads like one.
REBASE work offered to that binding is declined, so the lane looks idle.

`--dispatch-rebase-lane` is deprecated. It names a queue lane, and one queue
lane can carry several bindings. Use `--dispatch-rebase-executor` with the agent
identity of the binding.

### Model-assisted conflict resolution (#732, #924)

Off by default. The operator enables it with `--rebase-model-assist` plus
`--rebase-model-gateway-url` (the OpenAI-compatible gateway API root),
optionally `--rebase-model-gateway-key-secret` (the bare name of a Secret in
each run namespace holding the API key; empty means an unauthenticated gateway)
and `--rebase-model-gateway-key-name`. The legacy pod builder renders the
capability into rebase-run coordinator pods, and only rebase-run pods, as up to
three environment variables: `COURIER_REBASE_MODEL_ASSIST=enabled`,
`COURIER_MODEL_GATEWAY_URL`, and, when a key Secret is configured, the
`COURIER_MODEL_GATEWAY_API_KEY` SecretKeyRef. Native secure control uses the
deployment model gateway that its control pod already mounts for coordinator
sessions, and the operator must also set `--model-gateway-url`. Both runtimes
enable model assist only when the capability is enabled **and** Dispatch
granted model assist for this run's hand-out (the grant gate below). A denied
or absent grant makes no model call.

**The grant gate (#924).** The deployment flag arms the capability;
Dispatch authorizes each run. Rebase polls declare
`rebase-model-executor:1` (misospace/dispatch#1674), and Dispatch attaches
a top-level `rebaseModel` block — `{ "capability":
"rebase-model-executor", "version": 1, "semanticConflict": null | {...} }`
— only to REBASE hand-outs it authorized: the negotiated capability plus
the operator model-worker pool plus the linked parent's classification.
Courier records the grant on the hand-out's durable receipt only when the
intake acknowledgment granted `rebase-model-executor:1` at the requested
version **and** this exact offer carried a valid block; the grant is scoped
to its hand-out generation, and a re-claim at another receipt never
inherits it. The launch path enables model assist only when the deployment
and the grant both arm it. A missing block, a malformed block, another
capability name or version, or an ungranted or absent verdict leaves the run
mechanical-only: the resolver is never built and the model is never called. An
older Dispatch never sends the block, so every offer against it stays
deterministic.

The engine consults the
configured coordinator model exactly once per rebase episode for the first
rejected set the mechanical rules produce; a later conflict round in the
same episode has already spent that one attempt, and the attempt stops for
a human with the new conflicts named. The request carries repository
content only: the bounded PR diff, the base-side diff restricted to the
conflicted paths, the marked conflict files, and the run goal. The
conflicted paths travel to git as literal anchored pathspecs, and conflicted
paths that are not clean repository-relative paths inside the workspace stop
the attempt for a human before any read or write. No
credentials ever cross the engine boundary. The answer must be one JSON
object resolving exactly the rejected files with marker-free full file
content. No executor-side token ceiling or model-turn timer governs the
turn — the gateway request carries no output bound and the turn runs on
the run's own context (SIGTERM), exactly as every harness session model
turn does; the engine's content bound and validation still govern what may
be written. A gateway that stalls rather than answers holds the episode
until the run's context ends; the lane accepts that exposure because it is
the platform's model-turn discipline, not a rebase-specific decision.
Anything else — a refusal, a
foreign path, leftover markers, oversized content — is treated as a
refusal, and the attempt stops for a human with the
attempted-and-did-not-resolve summary. When the conflict set includes
`go.mod`/`go.sum` and the `go` tool exists, the allowlisted `go mod tidy`
runs once inside the workspace after the resolution is written, and its
outputs are staged again. A tidy failure leaves the conflict unresolved. An
environmental failure — an expired deadline, or a module-resolution, proxy,
or network refusal, including any failure that cannot be attributed to the
content — ends the attempt as a `failed` outcome with no human-decision
report. A failure that is a verdict on the resolved content — the resolved
`go.mod` does not parse, carries no module declaration, or names a malformed
module path — remains a semantic conflict that stops for a human. A resolver
transport failure is a `failed` attempt, never a semantic conflict, so the
source's failure policy, not a human queue, governs it.
The episode's model-assisted attempt is reported on the
`rebase.model.assist` run event (model, turns, files, token usage), for
published and unresolved endings alike.

Because Dispatch grants `rebaseModel` only for REBASE hand-outs, a fix-pr
run's pre-flight replay runs with the closed mechanical rules alone.

### Prompt bounds (#1095)

The prompt carries a bounded amount of repository content. It carries at most
64 KiB of one conflicted file and at most 32 KiB of one side's diff. The
operator configures both bounds with the manager flags
`--rebase-model-assist-max-file-bytes` and
`--rebase-model-assist-max-diff-bytes`. The pods that resolve conflicts
(rebase and fix-pr) receive the values as
`COURIER_REBASE_ASSIST_MAX_FILE_BYTES` and `COURIER_REBASE_ASSIST_MAX_DIFF_BYTES`.
Zero is the default and keeps the built-in bound. The manager refuses a
negative value at startup, and the executor fails the run closed when an
environment value is malformed. A fix-pr pod carries the bounds whenever a
bound is configured, because its pre-flight classifies oversized conflicts
with no model resolver. A rebase pod carries them only when the capability
is enabled.

A bound is a prompt bound, never a resolution bound. The diff evidence is
truncated at its bound and marked as truncated. The engine never sends a
conflicted file over the file bound as a truncated prefix. A truncated file
cannot be resolved whole, so the engine does not ask the model to resolve it.
The engine stops the round and reports the conflict as an oversized input with
the file, its size, and the bound.

An input-size limitation is not a decision for a human. In the fix-pr
pre-flight, an oversized conflict falls through to the ordinary path instead
of ending the run for a human. The merge preparation leaves the conflict
markers, and the full-context coordinator resolves the conflict with the whole
file in its context. The pre-flight reports the routing on the
`rebase.preflight` run event with detail status "full-context" and the reason.
If a deployment wants the model to carry bigger files, it raises the bound.
Raising the bound past the engine's fixed 4 MiB conflict-content bound cannot
widen the assist path. A resolution over that bound is never written, and a
conflicted file over it is never mechanically classified, so a file past it is
oversized input at any prompt bound and routes to the full-context worker.

The cross-repository capability negotiation that would let Dispatch route
model-backed rebase work is not settled yet (misospace/dispatch#1540). The
wire contract stays `rebase-executor:1`, and a deterministic-only run must
never be reported or described as model execution. This mode stays an
explicit operator choice until that contract lands.

That contract carries #732's remaining acceptance criteria — the versioned
capability that distinguishes deterministic-only from model-assisted support,
safe behavior in both mixed-version release orders, and the exact outgoing
fallback report with its accepted or refused resolution. This lane delivers
the Courier-side capability only; #732 stays open until Dispatch settles the
rest.

## Limitations of this release

- The live secure canary is still outstanding. OpenCode remains the supported
  fallback path until a live run records both the published ending and a
  semantic-conflict ending through the native secure topology.
- The bounded check set recognizes Go modules only and runs the Go build when
  the toolchain is available; repositories without a recognized toolchain are
  published after the structural checks alone. The native control runtime must
  carry the toolchain for the check to run: the chart renders the control pod
  from the Go-capable harness image, and a Go module in a control image without
  the toolchain fails the attempt closed rather than publishing unchecked. The
  control pod resolves the repository's modules through the deployment's
  dedicated read-only dependency cache — the same operator-pinned ClusterIP
  address the worker uses, rendered as `GOPROXY` at the IP literal with
  `GOSUMDB=off` — and the control egress policy and the cache's ingress policy
  admit only that address, so the check runs inside the run's isolation
  contract with no other module source reachable. A bounded build whose verdict
  cannot be trusted stops the attempt rather than publish: one that fails
  before source attribution (a missing or older toolchain, or another
  environment refusal that names no source path) is incomplete, and one cut
  short by its deadline or past its capture bound is incomplete. A dependency
  that the check environment cannot resolve — an unapproved module, a
  disabled or unreachable proxy, a missing `go.sum` entry — is also incomplete
  evidence even though the go command reports it at the importing file: it
  stops the attempt with the resolution diagnostic and is never attributed to
  a PR-touched path, because the build never compiled the source. Only a
  completed build that fails on paths the PR never touched is treated as
  predating the rebase. An incomplete stop ends the attempt as the `failed`
  outcome — exit 1, Failed, the `failed` report — and the source's attempt
  policy governs any reissue; it never carries the semantic-conflict
  `rebaseRefusal` evidence, human-decision report, or pull-request note,
  because those belong to a verdict about the replay's code. Only a build
  failure in a PR-touched path is such a verdict.
- Mechanical conflict resolution is deliberately narrower than #1327's full
  wish list (lockfiles and version strings need their tools and are classified
   semantic here, stopping for a human). The rules can widen only with new
   proofs, never by picking a likely side for code. Model-assisted resolution,
   when explicitly enabled, is a bounded escape hatch beside the rules: one
   validated attempt per episode, never a widening of the rules themselves.
