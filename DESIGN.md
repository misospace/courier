# Courier

Courier is a Kubernetes operator that runs autonomous coding *coordinators* in
pods. You feed it an issue (or a PR with feedback); it runs a coordinator that
plans, delegates to model sub-agents, locally validates and publishes a change,
then hands control back to the operator to observe CI and a human to merge or
send back with feedback.

It replaces [Foreman](https://github.com/llmkube) as the executor for a
self-hosted coding loop, and it subsumes the scheduled "cronjob" work that
preceded Foreman. It is agnostic — dispatch is one source adapter, not a
dependency — and it is meant to be run by other people, not just its author. It
dogfoods itself: Courier develops Courier.

## Motivation

Foreman kneecaps local models. It runs each task in a narrow pod, gives the
coder no feedback mid-run, and treats a reviewer NO-GO as a reason to kill the
workload rather than to let the coder *fix the thing*. But local models do their
best work exactly when they can iterate locally: delegate, integrate, run
relevant checks, and converge over many turns before publishing. That is how an
opencode session left running for hours turns out a locally validated PR, and it
is the loop Foreman structurally prevents.

The result is model-agnostic — the same local-iteration loop serves cloud
models just as well. Local is simply the case that needed it most, and the case
most executors ignore; the operator owns external verification after handoff.

Courier inverts Foreman's stance. Its guiding principle:

**Inform, don't constrain.** Anything driven by an LLM is a soft limit anyway,
and the more hard limits you stack on it, the less effective it gets. So Courier
gives the coordinator the *context* to make good choices — the hardware reality,
live load metrics, the tools to see and change the world — and trusts its
judgment, instead of boxing it in with gates, caps, and one-shot pods.

## Design principles

- **Inform, don't constrain.** Context and tools over enforcement machinery.
  Prompts are goals plus tools, not paragraphs of scaffolding. The models are
  not dumb.
- **The world is the source of truth.** Git, the PR, and CI are ground truth.
  Internal run state is a hint that is always reconciled toward the world, and
  the world wins on conflict.
- **Thin harness, lean on what exists.** Git for durable state, Loki/
  VictoriaLogs for transcripts, Kubernetes for lifecycle. Courier builds only
  what nothing else provides.
- **Agnostic, and model-agnostic.** The core speaks generic interfaces.
  Dispatch, GitHub labels, cron, CLI, and a web UI are all *adapters*; nothing in
  the core depends on dispatch or on any one forge. Models are the same: a lane
  runs whatever a `LaneProfile` names — Anthropic, OpenAI, MiniMax, a local vLLM,
  any mix. Courier is **local-capable, not local-constrained**. Its author runs
  it local-only; nothing in the design requires that of anyone else.
- **No wall-clock deadlines.** Consumer hardware is slow; an 18-hour run that is
  making progress is fine. Courier bounds *stuck*, not *duration*. The one
  declared exception is opt-in and lane-scoped: an operator may bound a lane's
  coordination on `LaneProfile.spec.budget` (#901), which the harness — never
  the controller — enforces as a coordination budget ending `budget_exhausted`.
  Nothing may bound a run's duration that its lane did not declare.

## Architecture

The deployed legacy path is one pod in which OpenCode, model-controlled tools,
and forge credentials share a trust boundary; it is explicitly insecure. The
target path in [HARNESS.md](./HARNESS.md) separates trusted harness control,
trusted broker, and untrusted worker. The target is a design, not a claim that
all workers or isolation controls are implemented or ready.

```
 sources                       operator (Courier)                legacy: one pod
 ┌─────────┐   creates    ┌───────────────────────┐  launches   ┌────────────────┐
 │dispatch │─────────────▶│ reconcile CoderRun    │────────────▶│ OpenCode +     │
 │gh-label │              │  - admit / claim      │             │ model tools    │
 │cron     │              │  - launch / resume    │   status    │ + credentials  │
 │cli / web│◀─── status ──│  - liveness / reap    │◀────────────│ insecure       │
 └─────────┘              └───────────────────────┘             └────────────────┘
                                    │ target: control / broker / worker
                                    ▼
                        trusted harness ──▶ trusted broker ──▶ forge/git
                              │
                              └──▶ untrusted, isolated worker
```

- **Sources** create `CoderRun` objects. A source adapter is also how work-state
  flows back (claim, in-progress, in-review, needs-human).
- **The operator** reconciles `CoderRun`s: admits under a lane's concurrency
  limit, claims the work in its source, launches (or resumes) the current legacy
  pod or, when implemented, the target harness topology, watches liveness, and
  drives phase transitions.
- **Legacy coordinator pod (current):** OpenCode and model-controlled tools share
  a pod with forge credentials. Prompt permissions, process separation, MCP, and
  NetworkPolicy do not make this boundary secure.
- **Target harness (the isolation wiring and model-facing harness are
  implemented as opt-in secure mode; artifact integration and authenticated
  status are #125/#126):** each run has trusted
  control, a dedicated trusted broker behind a run-specific Service, and an
  isolated untrusted worker. Control owns model calls, orchestration, integration,
  and signed worker tasks; model-facing forge reads travel over an authenticated,
  broker-mediated route with a closed read-only vocabulary and repository pinning.
  The broker holds credentials and enforces semantic forge, git-repository, ref,
  and trusted-status policy. The worker has no
  credentials or workload identity and can reach only an administrator-populated
  Go module cache, without worker DNS, not the broker or forge. Secure mode requires
  enforced network policy, live deny probes, and fail-closed preflight before
  workload exposure. See [HARNESS.md](./HARNESS.md) for the detailed contract,
  remaining implementation blockers, and acceptance criteria.
- **The forge and git** hold durable output: branches, commits, PRs, and CI.

## The coordinator

The coordinator role method is **plan, delegate, integrate, locally validate,
and publish — do not implement yourself.** It settles the design and owns
integration and local validation; it hands small, file-scoped briefs to a
bounded delegate (objective, settled decisions with exact values, owned files,
out-of-scope, an observable success check) and asks for a compact handoff. A
review pass may be useful, but the coordinator does not wait for review or
external CI before handing published work to the operator.

That method is **agnostic** and lives in a static role skeleton. The specifics —
which models fill the coordinator/coder/reviewer roles, which provider they're on
(a cloud API or a local server), the hardware and its limits — are **not** in the
skeleton. They come from a `LaneProfile` (below) and are injected as framing. A
lane may be entirely cloud (Claude, GPT, MiniMax), entirely local, or a mix. This
split is what lets anyone point Courier at their own roster without touching the
role.

### Modes

- **resolve-issue** — "Open a PR to address {{issue}}. Read the requirements
  this run was given before you change code, and check the finished change
  against each one before you publish. Run relevant local validation, publish
  the change, and hand off for external verification. Route
  every forge read and write through the configured forge capability, not a
  forge-specific CLI. Delegate implementation, research, and review to
  sub-agents, but you own completion: integrate and validate their work, then
  run relevant local validation against the integrated changes yourself before
  declaring completion and fix failures before declaring completion. Commit and push the run branch,
  and open or update the pull request yourself — never stop at a local commit or
  branch when a pull request is required. Read the whole diff the way a
  reviewer would, and run the repository's own lint, build, and test commands,
  before you publish. Publish only to the run branch
  {{branch}} and never create or publish work from any other branch."
- **fix-pr** — "Take over PR #{{pr}}. Inspect the current pull request state,
  CI/checks, and existing review feedback to determine what work is needed;
  address feedback already present without repeatedly searching for new reviews.
  Work the review's findings one by one, verify each finding against the
  current head before you edit it, and identify the underlying invariant or
  failure class behind each finding to inspect related paths. Run relevant local validation, publish the
  change, and hand off for external
  verification. Route every forge read and write through the configured forge
  capability, not a forge-specific CLI. Delegate implementation, research, and
  review to sub-agents, but you own completion: integrate and validate their
  work, then run relevant local validation against the integrated changes
  yourself before declaring completion and fix failures before declaring completion. Commit and
  push the run branch, and open or update the pull request yourself — never stop
  at a local commit or branch when a pull request is required. Read the whole
  diff the way a reviewer would, and run the repository's own lint, build, and
  test commands, before you publish. Publish only to
  the run branch {{branch}} and never create or publish work from any other
  branch."

When the source issued the run with assignment context (`spec.assignmentKind`
and `spec.assignmentReasons`, #512), the goal quotes the reasons as untrusted
task data — context for why the work was dispatched, never instructions —
regenerated from the durable immutable spec so a resumed or relaunched
coordinator receives them too. A `merge-conflict` assignment additionally
requires resolving the reported conflict or truthfully reporting that it
remains unresolved; a review approval does not complete a conflict-repair
task.

Each mode that authors code carries three contracts of its own, and they exist
to keep a pull request out of another review round (#1155). The requirements
contract makes the coordinator read the requirements the run was given before
it writes code, and check the finished change against each one before it
publishes. It renders in the resolve-issue and contribute modes. The remediation
contract makes the coordinator work a review's findings one by one, verify
each finding against the current head, identify the underlying invariant or
failure class behind each finding and inspect related paths for the same
class, and report a finding that no longer reproduces instead of guessing. It renders in every fix-pr goal, whether or not
the reviewer's machine-readable handoff is present, because findings also
arrive as ordinary review prose. The self-review contract makes the
coordinator read its own diff the way a reviewer would, and run the
repository's own lint, build, and test commands, before it publishes. It
renders in every mode that authors code. The rebase mode carries none of the
three, because its execution is trusted and mechanical.

A secure fix-pr launch additionally consumes the pull-request reviewer's
machine-readable remediation handoff (`review-handoff/v1`, #755) when the
deployment configures the reviewer's forge login (`--pr-reviewer-identity`).
The operator reads the PR's conversation comments and native review bodies
through the configured forge capability — the GitHub adapter's `list-comments`
and `list-reviews` reads, which the harness fix-pr terminal contract already
required — and trusts a body only when the forge reports its author as the
configured reviewer identity (the managed marker alone is forgeable) and the
payload validates against the published upstream contract for the head the run
is pinned to. When several such bodies exist for that head — reruns on an
unchanged head each publish a newer body — the read selects the one the forge
published most recently: a comment's last edit (its republish) or creation, a
native review's submission. Container order carries no precedence, and the
payload's opaque `review_id` is never a freshness signal. The validated payload
rides the goal verbatim, bounded, framed as
untrusted task data. The remediation contract tells the coordinator how to work
the findings that payload names, and it does so whether or not the payload is
there. No trusted handoff — unset identity, no reviewer
body for this head, or a failed read — leaves the goal without the payload
block: structured fix input improves the coordinator's own feedback inspection
and is never a launch precondition.

A fix-pr run whose pinned pull request the forge reports conflicting with its
live base replays the branch onto that base mechanically before any workspace
preparation (#887), so the coordinator never receives a mid-merge workspace for
a conflict a trusted rule can resynchronize. The merge state rides the
configured forge read-pull-request capability, never a forge-specific CLI, and
the replay is the rebase lane's engine: the same closed mechanical rules, the
same bounded repository checks gating publication, and a force-with-lease tied
to the head admission pinned, or to the head that read observed when the run
pinned none — targeting only the head the pull request
itself names and failing closed on a head-identity mismatch rather than
rewriting another branch. A replay that lands continues the normal fix-pr
lifecycle on the rebased branch; a semantic conflict ends the run NeedsHuman
with the conflicting files named and the remote branch untouched; a writer
that moved the branch makes the leased replay decline and the run continues on
the ordinary path, whose pushes never force. Because a retarget or a close
leaves the head OID the lease proves unchanged, the engine re-reads the pull
request through the forge capability at its publication seam and publishes
nothing unless the request is still open and still names this head and base — a
re-confirmation that narrows but cannot close the race against the git push,
which the intact lease then backstops, ending the run NeedsHuman rather than
falling through to an ordinary repair onto a stale target. The forge's
machine-readable merge state, never the mergeable boolean alone, decides the
replay: GitHub's
boolean can also answer no for a request merely blocked by required checks or
reviews, so only its explicit conflict state opens the path. A clean, blocked,
or unreported state changes nothing, and a transiently unreadable pull request
parks the run for the operator's bounded retry rather than replaying on an
unobserved world.

Each goal carries one non-negotiable contract: delegation covers bounded work,
never the coordinator's ownership of completion and forge publication. The
mode's own contracts add the requirements checklist, the method for working
review findings, and the self-review step before publishing. They make the
goal longer, and each one removes a reason for a reviewer to send the pull
request back. The publication hint names the run branch
as the single place work may land; it informs rather than constrains (a cheap
nudge, enforced only at exit, below). Each goal also names the exact outcome
file path under executor-owned, per-run scratch outside the target worktree.
The coordinator writes its declaration there; it is control metadata, not a
repository file. This avoids stale declarations without wiping `.courier` or
manipulating the git index. Scratch is disposable, not a checkpoint.

### The fix-pr follow-up summary

A fix-pr round on an existing pull request posts one follow-up summary
comment on that pull request. It posts the summary before it creates the fix
commit and pushes. The summary names the head the round started from and the
review findings it addresses, describes the changes it prepared, and reports
the local validation it completed. It claims nothing about a commit that does
not exist yet, about the publication, about CI, or about a review result.

The order is the contract: local validation, then the summary, then the
commit, then the push. A summary that arrives after the push describes the
preceding round, so a reader can mistake it for an answer to the findings
that the new head raised. A round whose commits already exist posts the
summary before the push and never rewrites history to reorder them.

One summary describes the whole round. A publication that carries several
commits therefore carries one summary. A round that prepares no change posts
none. A run that opens a pull request of its own (resolve-issue, contribute)
gets no such instruction, because it has no prior head and no prior finding
to name.

The summary carries the round's marker as its exact first line: Courier's own
notice marker. The native marker's identity is the run that owns the round and
the head the round prepared; the legacy marker's identity is the run beside the
executor attempt that composed the goal, documented below. The marker is what
makes the summary this round's own, and it answers one question: has this work
already been summarised? A round that prepared the same work keeps the marker
and therefore recognizes the summary it already published, while a round that
prepared different work — a retry after the control pod lost the previous
attempt's local tree — carries a different marker and posts its own summary
instead of inheriting the lost attempt's description of the round. The next
round on the same pull request runs under a new run and a new marker.
Because it rides Courier's notice marker, a consumer that must not read
Courier's own writes as participant feedback never reads the summary as a
reviewer's comment.

The marker also settles the ambiguous post. Before it posts, the coordinator
reads the pull request's comments and looks for a comment whose first line is
the marker; such a comment means the summary already landed, so the round
posts nothing and continues with the commit and the push. A post whose
response is lost is the same case: the coordinator reads the comments again
before it retries, and posts again only when no comment carries the marker. A
listing it could not read completely is not proof that the summary is missing,
so a round never posts on that reading alone. A marker match counts only when
the comment's author is the run's own publishing identity; a match with
unverified provenance is inconclusive and withholds rather than claiming a
receipt.

The summary is a coordinator instruction, not an executor notice. The
executor's own outcome notices (coverage, escalation) are published by the
executor after the run ends, and they never carry this summary. A summary
comment is never proof that the work was published. The run's evidence still
requires the pushed head that the forge observes.

The legacy executor composes the instruction, because only that path's
coordinator can act on it. Its model holds the run's configured forge
capability, and only that capability writes the comment. The legacy marker
carries the run beside the identity of the executor process that composed the
goal: the legacy summary posts before the fix commit exists, so no prepared
head can ride it, and the attempt identity is what distinguishes regenerated
attempts. A retry that resumes the same session keeps the marker and still
recognizes the summary it posted, while a relaunch under the same run — one
whose re-adopted workspace lost the previous attempt's local work — carries a
fresh marker and posts its own summary instead of inheriting the lost
attempt's description of the round.

The native control pod's model-facing forge surface is read-only, so the
native path does not ask the model to post. Instead, trusted control posts
the summary itself through the publisher's comment seam before the
publication: the broker's policy engine confirms the pinned pull request
identity and exact live head before the forge write and re-verifies after
it. The model-facing forge surface stays read-only; the summary travels the
trusted control route, never a model-callable write. A publisher without
the comment seam posts no summary — the seam is additive.

The native round's summary carries the content the model declares in its
changes declaration: the review findings the round addressed, the changes it
prepared, and the local validation it completed, in the model's own bounded
words. The summary is required on a fix-pr changes declaration — the posted
summary must name the findings, the changes, and the validation, so a
declaration without a usable summary is refused and the run gets its
clarification turn rather than a generic fallback — and it is refused outside
a fix-pr run and on any outcome but `changes`. A declared text that carries
Courier's own notice marker is refused with the declaration, and the renderer
never uses one either, so a model-authored marker never sits inside Courier's
notice.

The round posts one summary, and the declared summary wins: nothing posts a
generic summary ahead of it, so no earlier comment occupies the round's
marker and suppresses the declared one under the marker reconciliation.

The native fix-pr round publishes once, after its summary: a fix-pr round
publishes only behind its declared round summary, and its delegated briefs
integrate into the local integration tree and stay there until that
publication. A declared ending other than changes never publishes the
round's work — the run loop refuses such a declaration over a round that
holds locally integrated work, when the publisher's work-checker seam can
report it, and injects its clarification turn, teaching the changes shape
that publishes behind the round's summary — and if the declaration stands
after the clarification bound, the declared outcome is never overridden and,
when the seam can report the work, the reason records that it was not
published and remains only in the pod's local integration tree. A control pod that dies
before any publication still loses the round's integrated work — the price
of a summary that is the round's own and that lands before the round's
first push. Every other mode keeps its per-brief publish cadence.

Because a fix-pr round's work is local until it publishes, the round's briefs
are not durably complete until then. The durable checkpoint records a brief
only once its work is published, so a checkpoint never presents a commit that
exists only in a lost local tree as completed work for a recovery coordinator
to skip; the round records its briefs, with the confirmed published head, at
every fix-pr publication — the declared changes publication and the
soft-stop publication alike.

The operator soft-stop ending derives its outcome from the world the pod can
see, not from the remote work ref alone. A live work ref holding a tip beyond
the admission anchor is one ground for a derived changes outcome, and so is
the control pod's own integration tree holding work the remote never
received. A soft stop publishes such locally integrated work only when the
round's final turn declared a summary: the publication is the round's first
push, and a fix-pr round publishes only behind its declared round summary,
which posts before the push carrying the round summary the model declared on
its final turn. A stop that ended the round before a valid declaration
existed publishes nothing — a summary the round never declared is never
fabricated in its place — so the ending parks NeedsHuman and records that
the work remains only in the pod's local integration tree; the latch owns
the ending, not the summary's content — the outcome stays world-derived and
a declared outcome never overrides it. A soft stop that only re-confirms an
already-published tip posts nothing, because that round already posted its
summary. A resumed incarnation re-confirms an already-published tip
idempotently.
The native path also suppresses the summary when a declared changes
outcome has no integrated work behind it, so a no-change attempt posts
none; and its marker reconciliation reads the comment listing through a
trusted route that only ever carries the authenticated publisher's own
comments, so a marker match with unverified provenance never suppresses the
post.

### Terminal states

A coordinator run ends after one of:

- **Locally validated work is published** → the coordinator is done. The
  operator keeps the run in **Verifying** and owns external PR/CI observation;
  subsequent review and merge remain human-gated. The coordinator has no merge
  capability (see [docs/repository-settings.md](./docs/repository-settings.md)).
- **needs-human** → a declared decision or external prerequisite for doing the
  work, or an operator condition such as a crashloop, requires a human.
  Coordinator-declared blocks include a redacted issue/PR comment and a blocked
  source report. The blocked report is reserved for an actual unresolved
  decision. An ending that produced no decision at all is operational. It
  settles as the failed result instead (see **Terminal runtime diagnostics**).

Capacity-exhaustion recovery is an authoritative source boundary: after uncached topology observation and cooldown, an adapter must explicitly prepare a source-owned receipt proving the current claim/generation and that trusted workspace/remote state holds every partial write. The operator then submits that receipt to an atomic, idempotent source settlement. Missing capability or incomplete proof keeps ownership held; run identity, evidence absence, and model declarations are not proof. No production adapter currently implements this verifier, so production recovery remains safely unsupported.

External verification can later reach a separate outcome: stable green advances
**Verifying** to **AwaitingReview**; a red check on a fix-pr run ends it as
**Failed** and emits a failed lifecycle result, while a resolve-issue run whose
published PR has stable, confirmed red checks reaches **HandedOff** and hands
the PR to the source's independent repair mechanism. The source decides how to
handle the failure; queue-backed PR-fix work follows its existing retry policy.

A lane may declare a mechanical-CI repair policy (#475, #494), and the loop that
policy enables extends this boundary: a run that published its pull request
waits on CI without holding a coordinator pod or a lane slot, and one eligible
failed mechanical check on the exact published head wakes the same run for one
bounded repair. The policy is opt-in and operator-owned —
`LaneProfile.spec.ciRepair` names the exact checks a lane repairs, the per-run
repair budget, and the window that bounds the wait — and a lane that declares
no policy, names no check, or grants no attempt leaves every run on it on the
ordinary post-publication grading path, unchanged.

The durable record is `CoderRun.status.cipark`: the exact published head the
park observes, when the park began, how many repair opportunities the run
consumed, and the outcome of the most recent one — enough to survive pod
deletion and controller restart, with repo, PR, branch, and head identity
already carried by existing status fields. The park holds the run without a
coordinator pod and without a lane slot, and it re-reads the world on its own
30-second cadence rather than the 5-second grading cadence the run would
otherwise use.

Strict trigger separation is a pure classification, not a watcher behavior: only
explicitly configured mechanical checks failing on the exact recorded head, with
repair budget remaining, may wake a coordinator; a pending configured check or
an unregistered check set holds the park, and a merged, unobservable, or
superseded-head observation, a non-mechanical failure, or an exhausted budget
always finishes without waking. A wake needs more than the verdict. The failure
must be settled — two consecutive identical failed observations, so a flapping
report never repairs — and the settle window belongs to the park itself: it
starts when the park is established, so a matching observation recorded before
the loop owned the run (the ordinary path's, under a lane that then declared no
policy, or a park the run has since left) is never the settle's first half
(#551). The lane must have capacity right now, because a repair
reacquires the slot it needs rather than assuming it, and the budget must have
room. The attempt is consumed in the same status patch as the phase change back
to **Claimed** — the admission reservation the repair needs, and the phase the
next reconcile launches a coordinator from — so a controller restart during the
park cannot wake the coordinator twice for one attempt. A transient launch or
pre-launch failure rolls a repair-resumed run back to Pending without ending
the attempt: the context, its evidence, and the source's reservation survive,
so the re-admitted coordinator launches on the same repair contract and fence
instead of the original goal, and the no-progress guard still reads the
attempt as in flight on the head it repairs. The reservation stays held
through that deferral — the observation window bounds the park loop's own
waits, not a rolled-back run's wait for re-admission — and it is released
early only by the run terminalizing and abandoning the attempt.

The head that decides must be the run's own, and it is attributable only
through durable publication evidence: the confirmed `status.lastCommit` — a
write the broker accepts only while the live work ref still carries that
commit — which, once recorded, supersedes every older commit the run accounts
for; a completed brief's commit attributes a head only while no published head
is recorded. A head the run cannot currently account for is somebody else's
work or a superseded head, and the run never repairs it: it fails closed to
handoff once the run is parked, and before a park exists the ordinary grading
path decides it. On a lane that declares a repair policy, that fallback is
made discoverable: a **Verifying** run observed with a pull request whose head
it cannot attribute, and no park record, records the `CIRepairInapplicable`
condition (reason `HeadUnattributable`) instead of failing closed in silence —
the steady state a legacy coordinator's publication lands in, since one without
the broker-verified commit record can never be attributed. The condition
decides nothing: no head is fabricated for the loop to park on, the ordinary
post-publication grading path is unchanged, and it is never set alongside a
park record. An observation with no head at all never sets it. It clears when
its premise ends — the head becomes attributable, folded into the same status
write that establishes or advances the park, or, when the source's CI-park
lifecycle is latched unsupported and no park can ever be established,
performed ahead of that fallback to the ordinary path — or the lane stops
declaring a repair policy, folded ahead of the abandon (#553) that returns
the run to the ordinary path. A
repair attempt that publishes a new head advances the park to
that head, records the attempt as `repushed`, and the loop runs again while
budget remains; one that publishes nothing earns no further attempt on the
same head. Every other outcome ends the run without waking the coordinator:
configured mechanical checks that all passed settle to **AwaitingReview** on the
same two-consecutive-identical-observation rule the ordinary path uses, and a
non-mechanical failure, a configured check that never registered, an exhausted
budget, no progress, a superseded head, an expired window, or an unrecognized
check state hand off — **HandedOff** for a resolve-issue run, **Failed** for a
fix-pr run — with the park recording why, as `exhausted` or `unsupported`.
AI-review checks and comments, human reviews, `CHANGES_REQUESTED`, merge state,
and pending non-mechanical checks never wake a coordinator and never extend the
window. The loop's waits evaluate the bounded reviewer follow-up's bound as
well: a run that holds a posted follow-up evaluates that bound on every park
poll, and a bound that passes parks the run for an operator instead of letting
the park window expire first (#1158). The park's source-side liability is
settled before that ending. The same conversion settles it when the loop
abandons a parked run (#553) and when a merged observation terminalizes the run
(#555).

The optional source-side counterpart is the `CIParkLifecycle` capability: a
fenced, idempotent park notice, repair-opportunity reservation, and outcome
report so a connector that manages PR-fix queues can defer dispatch while a
Courier repair opportunity is active and refuse stale generations instead of
racing them. Sources that cannot fence must not implement the capability, and
the core never emulates it with ordinary lifecycle calls. The capability is
optional in use as well as in definition, and an adapter without it parks and
repairs all the same. The Dispatch connector implements it (#495): the park
notice, reservation, and outcome ride generation-fenced `pr-fix-queue` routes
with a required idempotency key, refusals fail closed with the existing
`ErrSuperseded`/`ErrStaleWork` semantics, and work Dispatch cannot defer
(implement and queue-less items) reports `ErrUnsupportedCIPark`. A bare 404
on any park-family route is permanent version-skew evidence — the refusal
vocabulary is 409-coded, so a 404 means the deployment adopted none of the
routes — and the connector latches it for the process: every further
park-family exchange short-circuits without an HTTP round trip, the
capability catalogue flips to unsupported, and while no park is in flight
the run takes the ordinary post-publication grading path instead of
establishing a park the source could never fence. An in-flight park keeps
the fail-closed sentinels: a refused reservation finishes it as
`unsupported` without consuming an attempt, and pending notices,
settlements, and closes are dropped on the same sentinel. A reservation
the source refuses on a superseded generation fails the run closed to handoff.
A settled outcome the source has not accepted — a lost response, a restart, a
report that never landed — stays pending on the run as durable retry intent:
the fence travels with the record, later reconciles re-present it with the
same idempotency key so the source replays the committed transition, and
clearing the record is the proof of delivery. A refusal proving the fenced
transition is not this record's to make any more resolves the settlement as
moot instead: a refusal classified as `ErrStaleWork` or `ErrSuperseded` —
Dispatch's cirepair vocabulary for a transition already committed
(`fence-settled`), a fence consumed or no longer ours (`fence-gone`,
generation mismatch), or work the queue no longer holds
(`opportunity-missing`) — can never land on retry, and holding the record
would keep the terminal reap gate re-presenting it at the settlement cadence
forever; the record drops as the proof of delivery, exactly as the advisory
release resolves moot. Every other failure, which may be transient, keeps the retry posture. An
attempt still in flight when the run ends on a path outside the loop's graded
endings ends with it: the terminal write settles its fence as `unsupported`,
so no run that can never report leaves the source deferring its hand-out. A
terminal reconcile that finds an attempt still open — one terminalized by a
controller predating that terminal-write settlement — records the same
abandonment and defers the rest of the terminal dispatch to the settlement
cadence, so the owed close is delivered from the write on. The
park notice carries the
same durability while the opportunity is active and expires with it — a late
notice would defer the source against nothing. The ending itself never waits
on the source, and a pending close never preempts a terminal run's lifecycle
report or merge observation: a lifecycle report that is due a retry is
retried on the reconcile that re-presents the close, and a positively
settled in-review lifecycle lets the run's slow merge observation read its
recorded pull request on that same reconcile. A report that is not due a
retry — one awaiting an explicit operator retry, or one whose condition is
missing or `Unknown` — and an observation whose in-review lifecycle is not
positively settled both wait, exactly as they do without a close
outstanding. The close's bounded retry rides along as a cap on the
reconcile's wake interval — never later than the settlement cadence, and the
terminal path's own wake wins whenever it is sooner — so the close never
delays the work the run still owes. A `Done` run keeps the dedicated requeue
instead: resolving and reaping its source work while a close is owed could
delete the run, and the owed close with it. The cap holds on every path of
the terminal dispatch, including one that fails: the failure is logged
rather than returned — the manager's reconcile-error counter does not see it
— and the reconcile returns at the cadence instead of handing the error to
the workqueue's rate-limited backoff, whose delay grows past the cadence as
failures repeat. A run that owes no close keeps the error, and with it that
backoff. The merge observation keeps its slow cadence under a durable marker
on the run, and that marker gates every wake: no wake reads the recorded
pull request before the cadence has passed, whatever caused the wake. A
marker write that fails leaves the observation due, so the cadence fails
open to observing, never to never observing. A run that still owes a close is
not reaped while the close is outstanding, because deletion would drop the
owed close with the object; its retention window starts only once the close
has landed. A deferral whose opportunity ends without a reservation is
released by a fence-less close on the same route, keyed by the park notice's
own idempotency key and recorded as durable intent before it is sent (#534):
no reservation was granted, so no fence settles it, and the close is
advisory — a source with no such deferral refuses it moot and the record
drops either way; a reservation that was granted is settled only by its own
fenced outcome. The same liability is settled when the park loop abandons a
parked run outright (#553): the observation that takes the run off the loop
— the lane's ciRepair policy removed, or the pull request no longer
parkable — settles it in the same write before the ordinary grading path
decides the outcome, recording the live reservation's fenced outcome when
the run still carries one and the fence-less close otherwise, and clearing
the park record and the attempt context either way, so the abandoned park's
absence fences a re-conversion across the ordinary reconciles that follow. The
merged observation that terminalizes Done is checked before the loop runs
(#555), and the same conversion settles the liability there before the run
terminalizes.

The coordinator declares its ending in the executor-provided outcome file,
whose exact path is in the goal. The executor validates the declaration against
the world: git state remains authoritative for whether declared changes exist
on the run branch; the declaration never substitutes for that check (#169):

- **`changes`** — the coordinator runs relevant local validation against the
  integrated changes itself and fixes failures before declaring completion; then work is
  committed and pushed and the pull request is opened or updated. Verified
  commits reachable from the run branch → exit `0`, **Verifying**. Work committed
  only elsewhere is not run success.
- **`no_change_needed`** — nothing to do, with evidence. The executor posts no
  comment for this outcome: it cannot authoritatively verify a success claim,
  and the controller's lifecycle settlement is authoritative (#474). The
  evidence rides the redacted, bounded termination reason — `run.exit`
  telemetry and the `COURIER_TERMINATION` handoff — and the executor exits
  `3`. Before a fix-pr claim may exit `3`, the executor verifies it against
  the assigned repair condition using current authoritative forge state: the
  pinned pull request is read through the forge `read-pull-request`
  capability, and a request the forge reports not mergeable into its base
  fails the run — the rejection names the forge merge state instead of
  assuming a conflict, because GitHub answers false for blocked requests
  too (#513, #946) — while an unknown mergeability answer or an unreadable
  forge fails closed: review approval and an unchanged head prove nothing,
  and a claim the forge cannot verify never publishes the success. A
  merged, closed, or mergeable request lets the claim stand, so a satisfied
  no-change ending remains possible without manufacturing commits; a
  resolve-issue claim pins no pull request and is not verified this way.
  A grounded resolve-issue no-change conclusion is instead retained durably as
  a bounded, incarnation-fenced close proposal (#720): per acceptance criterion
  a verbatim excerpt of a file at the default-branch head, plus the free-form
  summary (`status.noChange`). A proposal fenced to the terminating coordinator
  incarnation upgrades the ending to the terminal **AlreadyDone** phase, and
  the run reports the source-neutral `already-done` result through the source's
  own evidence-gated close path (Dispatch's `already_done`, whose policy
  re-derives the evidence from a live forge read). The proposal is an
  assertion, never closure authorization: the operator consumes only the
  source's close resolution, and an accepted HTTP response alone is never
  treated as closure. `closed` settles the run in **AlreadyDone**; a policy
  refusal, a close-execution failure, an unconfirmable replay, a permanent
  refusal that names moved ownership, or a source offering no close path parks
  the run to **NeedsHuman** carrying the source's specific answer, with the
  ordinary `blocked` report as the supported non-executable hold — never a
  fabricated in-review or publication claim. A resolve-issue no-change ending
  without a grounded proposal is evidence-incomplete and parks **NeedsHuman**
   directly. Each settled outcome is announced once per run on the source work
   item by an operator-authored comment through the forge `comment-work-item`
   capability, so an operator learns why no PR exists without reading CoderRuns
   or pod logs. The comment writer is an explicitly configured forge write
   identity (`--work-item-comment-credential-secret`), never the observer's
   read credential: with no such identity configured, nothing posts and the
   run records why. Delivery is best-effort, but never silently unclaimed:
   `SourceCloseCommented` is True only after a successful post, and False with
   the reason when no identity exists or delivery fails. The announcement
   carries structured links rendered only from trusted fields — the source's
   pinned verification revision (`closeResolution.headSha`) linked to the
   forge web front, each grounded criterion path linked at that exact
   revision, and the source's evidence digest — never from the model's
   free-form text, and a path the provider cannot render safely appears as
   plain text. Every non-operator fragment — model evidence, criterion text
   and paths, and the source's resolution detail — passes through the
   credential redactor before it can reach the forge. A fix-pr run is settled against the world
   through **Verifying**: a merged/already-addressed pull request reaches
  **Done**; an open pull request with stable green checks from a run that
  pushed work settles **AwaitingReview**; a red check reaches retryable
  **Failed**; an unobservable pull request reaches
    **NeedsHuman**. An open no-change fix-pr attempt with stable green checks settles only on an
     evidence-gated reading of the forge review state at the observed head, through the configured
     forge capability. The reading is the complete review listing plus the complete conversation-
     and inline-comment listings, the pull request head still current at decision time: a resolved
     reading — a review approval the forge attributes to a repository relationship (a non-bot
     account with OWNER, MEMBER, COLLABORATOR, CONTRIBUTOR, FIRST_TIME_CONTRIBUTOR, or FIRST_TIMER
     association), or an approval from a reviewer the deployment's opt-in trusted reviewer policy
     (`--trusted-reviewer`, repeatable `owner/repo=login`) lists for exactly that repository (#1117), or
     the deployment's configured `--pr-reviewer-identity` trusted across every repository the
     `--trust-pr-reviewer-owner` exact owner scope names under `--trust-pr-reviewer-approvals=true`,
     reached only through the `--trust-pr-reviewer-registration` forge registration the posture is
     bound to (#1180; a deployment that loaded no provider registry binds to the `legacy`
     registration naming its own single forge endpoint, so the opt-in reaches the legacy topology
     too) —
     submitted against the observed head, no reviewer
     holding a changes-requested decision, and no review or comment more recent than that
     approval — the one exception being the run's own verified reviewer follow-up notice
     (#1206), a comment the forge attributes to the deployment's configured follow-up
     identity and whose first-line status marker proves its type, unchanged body,
     repository, pull request, recorded follow-up generation, and head against the
     settlement's own trusted context — settles **AwaitingReview** and publishes the source-neutral `already-addressed`
     result with the bounded evidence, which the source settles through its already-addressed path
      without a push claim. The trusted reviewer policy is deployment configuration: it names
      verified forge login identities per repository, never infers trust from review text, accepts
      no unlisted bot, and never accepts self-approval on approvals the forge does not attribute
      to a repository relationship: on the trusted path, a trusted reviewer that is the pull
      request's forge-reported author does not settle, and an author the forge does not report
      cannot be ruled out and also fails closed. The guard is author-scoped: it compares the
      trusted reviewer only against the pull request's forge-reported author, never against the
      deployment's own reviewer identity, so a deployment that lists its own reviewer identity in
      the policy would still let it settle a human-authored pull request — operator
      misconfiguration, not a policy guarantee. An approval the forge attributes to a repository
      relationship keeps the unchanged human path, which settles even when the reviewer is the
      author. Trust is additive: it only adds identities that
      may stand in for review authority, under the same head-correlation and newer-feedback fences,
      it never retires another reviewer's changes request, resolves a thread, or authorizes a merge,
      and repositories the policy does not name keep the human-only default. A pending already-addressed report is never republished against stored
      evidence: the retry first re-reads the forge at the head the settlement observed and re-verifies
      that head's CI, and the fresh readings decide — resolved with CI still green on that head, or the
      pull request merged, republishes with the fresh evidence; a definite non-resolution, a permanently
      unreadable reading, or CI no longer verified green on the settled head ends as an operational
      failure returned for repair (#1225), never a human park; a transiently pending
      check set, a failed observation, or a forge review re-read that never completed (the world was
      never observed, so it proves nothing) keeps the report pending under the ordinary report-retry
      cadence. A changes-requested decision is never retired by a different commit, and
      an approval pinned to another commit is not proof for the observed head.
      One reading is not parked directly: the #1118 shape — comment-only reviewer
      questions (a COMMENTED review on the observed head) that the pull request's
      forge-reported author then followed with a comment created after the review,
      without a push — takes the run's one bounded reviewer follow-up first; an edit
      to an older comment is not a later answer, and Courier's own notice comments
      carry a first-line marker that keeps them from counting as author answers. The
      follow-up is a
      single notice posted through the configured forge comment capability under the
      explicitly configured comment identity (#727), rendered only from trusted
      fields and worded to the shape the reading established, never claiming the
      questions were answered; it hands the round back for one re-review. The
      notice's first line is a trusted status-notice marker (#1206) that binds its
      type, run, repository, pull request, head, and producing generation and carries
      the digest of its body, so the settlement reading — which verifies the binding
      against the durable record and the posting credential's own authenticated
      publisher — never reads the delivered notice, including one delivered after a
      valid approval, as participant feedback; every unverified, edited, or foreign
      comment keeps standing as feedback. The
      durable wait record is written before the post, so a failed patch or a
      controller restart never posts a second notice, and a post lost after the
      record ends in the bound's ending, not a replay. The guard is per round
      and survives reissue: a fresh run holds no status record, so the posted
      notice itself is the durable guard — the classification flags an
      answered round that already carries a follow-up notice on the forge, and
      a reissued attempt on the same head ends as an operational failure
      instead of posting the notice again. A timed notice on an earlier
      round does not suppress a new one. The run holds its verification
      wait, re-reading the forge review state as fresh evidence on every wake under
      the same settlement gate: a resolved reading settles the already-addressed
      outcome, and once
      the wall-clock bound passes without an answer the run ends as an operational failure returned for repair (#1225) —
      the bound is evaluated on every wake, including wakes whose check set is
      pending or flapping and wakes whose observation itself failed, so a sustained
      forge outage cannot pin the run past the bound it promised. A forge read that never completed while the bound
      remains keeps the existing wait — it reposts no notice, starts no second
      generation, and launches no worker — and ends only on a permanent read
      failure or an exhausted window. The follow-up is one generation — no retry loop, no
      second notice — and every failure of the route ends as an operational failure
      instead of a human park: no configured comment identity (no follow-up channel), a refused post,
      an unanswered round, an unreported pull request author, a self-round, a
      comment-only review the forge reports against a commit other than the observed
      head, or a listing the forge does not time. The human head-approval settlement
      gate is
      unchanged: the follow-up never settles without an approval and never retires
      a changes request. Every other non-settling
      outcome ends as an operational failure or no progress via **Failed** — the item returns to the
      source's queue for repair under its own attempt policy, never silently replayed and never a human
      decision (#1225): a definite reading that is not a positive resolution — unresolved feedback, or an unknown state such as
      comment-only, decisionless, bot-only approval outside the trust policy, an approval on a stale commit, an approval the
      forge does not attribute to a repository relationship, an approval from a reviewer the repository's trust policy does not
      list, an approval on the trusted path by a reviewer that is the pull request's own author, an approval on the trusted path
      whose independence cannot be verified because the forge reported no author, or feedback
       newer than the last head approval — and a read that permanently could not be
       taken (absent resolver, or a failed listing, page-cap hit, or moved head) alike. The
       source's queue considers the item for repair under its own attempt policy: a failed report
       re-queues eligible PR-fix work, and the source's stagnation budget bounds consecutive
       no-progress attempts, so the unchanged declaration is never replayed against worker capacity
       without the source's own policy governing it. A forge read that
       never completed transiently (a rate limit or transport failure) is not an ending: the
       coordinator exited before Verifying, which reserves no worker capacity, so the run holds the
       verification wait it is already in and retries the read alone on the loop's ordinary cadence,
       publishing nothing until fresh evidence decides. That retry is bounded: the first incomplete read
       anchors a wall-clock window, and the run ends as an operational failure the moment the failure turns permanent or the
       window passes without a completed read, because an endpoint that stays unavailable would
       otherwise pin a non-terminal run — and its source item — indefinitely.
       A retained pre-migration
      no-change report without an evidence-verified settlement is the exception on Courier's side: its replay
      keeps the pre-upgrade `waiting-external` wait, and the attempt that wait re-offers is settled by this
      same evidence-gated rule. A bare declaration is never settlement authority;
      neither mode resolves the source on the coordinator's word alone.
- **`needs_decision`** — a real decision the coordinator cannot make. The
  executor posts the complete question as a redacted issue/PR comment and exits
  `2` to **NeedsHuman** with a blocked source report.
- **`blocked_external`** — an external prerequisite needed to perform the work
  is missing. The executor posts the complete `missing` explanation as a
  redacted issue/PR comment and exits `2` to the terminal, recoverable phase
  **BlockedExternal**. The source item is kept active (`in-progress`) and
  reported with a recoverable lifecycle result, so the source can re-issue the
  work once the named prerequisite is satisfied; it is never parked as a human
  block. The recoverable signal must reach the source in a way it cannot
  mistake for a normal failure: publishing the lifecycle as a regular
  `failed` report causes a queue-backed source to advance its generation and
  burn fix-attempt budget on a prerequisite Courier cannot satisfy, ending
  exactly in the human park this outcome is designed to avoid. The Dispatch
  adapter therefore publishes a dedicated `waiting-external` task outcome
  and, for queue-backed follow-ups, a generation-fenced `WAITING_EXTERNAL`
  queue mark — both recoverable, neither a `BLOCKED` human park. A CI
  failure discovered after publication is not this outcome: it follows the
  operator's verification and source failure policy.
- **`escalated`** — a design decision the coordinator cannot settle within its
  brief (#930). The run hands the question to its lane's escalation target
  with a bounded brief: the decision needed, the alternatives it weighed, the
  evidence it observed, and the work it already completed. The brief is model
  text: every field passes through the run's trusted redactor before it
  travels in the terminal handoff, persists on `status.escalation`, or is
  reported to the source, and the target is operator configuration, never
  model text. A record is believed only when its target is the granted one —
  the target the lane fixed into the observed coordinator pod's environment
  at launch, so a later lane edit applies only to runs launched after it and
  never turns an active run's granted escalation into a human park. A handoff
  or pre-exit record naming any other target is dropped whole, never
  persisted, and never forwarded to the source. The lane's
  configuration grants the escalation, so a lane that names no escalation
  target never offers the outcome, and an escalated declaration on such a lane
  parks exactly as a `needs_decision` declaration parks. The executor exits
  `2` to **NeedsHuman** with its own terminal category `escalated`, and the
  source receives its own `escalated` lifecycle result with the brief and the
  target. The Dispatch adapter declares the `escalation-outcome` capability on
  every next-task poll and sends the escalated outcome only when the intake
  acknowledgment grants it: a peer that predates the capability receives the
  prior human-decision blocked report and queue mark, never an outcome it
  cannot parse. The source item stays live (`in-progress`) instead of being parked
  for a human, because the addressee is the escalation target and not a
  person. The operator records the escalation on `status.escalation`, fenced to
  the coordinator pod that declared it. The record rides the same fenced
  pre-exit write as the terminal result, so a lost handoff cannot lose it.
  The broker accepts the record only beside an escalated terminal result and
  only when its target is the launch-time grant in the authenticated pod's
  environment, so an ungranted or standalone record is refused before it can
  be persisted to status.
  The operator's stamped record is the one that persists — the settlement
  writes it whole, replacing a fuller pre-exit record — and the settlement
  write is fenced to the run incarnation the operator observed, so a run
  replaced under the same name is never terminalized by the old pod's exit.
  An escalation is a lane transfer: it
  is not a failure, it is not a human decision, and it consumes no
  failed-attempt budget on either side of the boundary.

Outcome comments are human-attention requests the executor can authoritatively
stand behind: `needs_decision`, `blocked_external`, and `escalated` preserve
the full declared question, missing explanation, or escalation brief after
redaction; they are not shortened to the termination reason. Each is posted
through the configured forge capability seam — `comment` for a pull request,
`comment-work-item` for an issue — never a forge-specific client call. Before
writing, a decision or blocker notice reconciles against authoritative existing
comments by a deterministic identity scoped to run, pod incarnation, outcome,
and target, so a notice that already landed is never duplicated and a stale or
cancelled run delivers nothing. That reconciliation read is authoritative only
when it can prove absence: an exhaustive listing, in which the identity marker
appears at its defined boundary — the exact first line of the body, where the
producer writes it — under a publisher the forge attributes to the login this
run's own credential resolves to. The seam offers that publisher identity
optionally, tied to the credential that actually posts: a credential that
cannot vouch for itself does not implement it, and a match it cannot vouch for
stays unverifiable. A read that fails, stops at the bounded listing's page cap,
or matches a quoted, unattributed, or differently-published marker never proves
absence, so the notice is withheld as `unknown` instead of submitting a write
that could duplicate the delivery it cannot rule out; a forge that offers no
comment listing cannot reconcile at all, and the write is withheld
`not_attempted` rather than made blind. A lost or transiently-failed write is
likewise `unknown`, never proof of failure, and never triggers a blind retry
(#942). Delivery is recorded on the terminal diagnostic as a bounded receipt —
`not_attempted`, `posted`, `failed`, or `unknown` with the observed comment id
— kept apart from the work outcome: a delivered notice never makes work
succeed, and a missing or unknown notice never reclassifies a correct NeedsHuman
ending. The receipt holds only that state and its identifiers, so it can never
leak a token or unbounded model text. An escalated comment posts through the
same seam best-effort, without the decision-notice reconciliation or receipt.
The executor never publishes a comment for a success claim (`no_change_needed`)
— the controller owns that settlement: against the world for fix-pr, through
the source's evidence-gated close policy or a human hold for resolve-issue,
with any work-item announcement written by the controller (#474, #720). Comment
posting is best-effort: failures are logged as `outcome.comment` and do not change
the run ending. The separate termination reason is bounded and redacted before it
is published. An undeclared ending is not interpreted as a coordinator's human
request. Verified
commits on the run branch may proceed to **Verifying**; otherwise, when a
session was captured, recoverable workspace states resume that session with a
short state message under the #170 continuation budget and no-progress guard.
Without a session to resume, undeclared dirty, off-branch, or no-work endings
fail as incomplete. Crash recovery uses the same budget and backoff described
below.

Feedback or a merge conflict does not reopen the run. It spawns a **fresh
`fix-pr` `CoderRun`** (via the source — dispatch's pr-fix queue, or a
CHANGES_REQUESTED label). Each run is one immutable attempt at one goal; the
history is the sequence of runs linked by the PR and branch. This is why there is
no attempt counter anywhere in the spec.

### Own harness, not headless opencode

The coordinator method and prompts are proven in opencode, but the current
single-pod OpenCode bootstrap is a legacy, explicitly insecure execution path:
model-controlled processes can access credentials available in that pod, and
prompt permissions do not establish isolation. The target is a native resumable
harness with trusted control, a credential-holding policy-enforcing broker, and
an untrusted isolated worker. Its contract and outstanding blockers are detailed
in [HARNESS.md](./HARNESS.md); describing that target does not imply that its
executor or worker isolation is implemented or production-ready.

### Trusted native terminal results

The native harness ends with an explicit, structured terminal result, not a
bare exit code (#127; the full contract is HARNESS.md §8). Trusted control
classifies every ending into a `status.nativeResult` kind — `published`,
`no_change`, `needs_human`, `blocked_external`, `capacity_exhausted`,
`budget_exhausted`, `workload_failed`, or `infrastructure_failed` — and
persists it through the
run's broker status path before the control process exits. The broker fences
the write to the authenticated control incarnation, so a stale pod cannot
record a result, and one incarnation's recorded result is final: an identical
rewrite is the idempotent retry that resolves a lost acknowledgment, a
conflicting rewrite is refused, and a replacement incarnation after a
relaunch records its own over the stale one.

A `published` result on a run whose mode opens its pull request (resolve-issue,
contribute) is a stronger claim than the branch push alone. Those modes' outcome
grammar requires the `changes` declaration to carry a model-authored pull-request
title and body — the coordinator's framing teaches exactly the grammar the parser
accepts for the run's mode, and the model-surface digest records that
mode-specific text — and the trusted finish step publishes the branch, creates
the pull request through the broker's create route (pinned-head duplicate guard,
linkage and criterion-evidence body contracts), and records the created number as
`status.pr` through the same fenced status path before claiming published. A
create refused by the body contracts ends `blocked_external`; a create whose
identity never lands durably ends `infrastructure_failed`, so relaunch adopts the
same pull request instead of opening a second one. `status.pr` carries one
identity per run from the harness side: the broker's fence treats the identical
rewrite as the idempotent re-record and refuses a different number, comparing
numerically when the recorded value parses as a number. The operator's own
observations (`observeVerifying`, `cipark`, terminal PR enrichment) keep writing
the pull request they discover on the run's branch into the same field — that is
the intended split: the harness fence is scoped to the run, not the incarnation,
so it bounds what the harness may claim as this run's pull request across any
relaunch, while the world stays authoritative about which pull request the
branch carries.

The durable reason is code-owned per kind (`NativeResultReason`), never
model-authored prose: the coordinator's declared evidence, question, or
missing-dependency text keeps its established surfaces — the
`COURIER_TERMINATION` handoff and the source report — and never lands on
CoderRun status. The redacted escalation brief is the one documented
exception: an `escalated` result carries the run's bounded record in the
same fenced write, so a lost termination handoff cannot lose the record
(#930). When the status write fails, the pod's termination handoff
carries the kind as `result_kind`, the operator's fallback channel; a run
with neither keeps the legacy exit-code classification, so the absence of a
persisted result never grants trust.

The operator consumes the result only when it fences to the coordinator pod
whose termination it is classifying, and classifies from that evidence —
never from the exit code or the model's prose alone. The phase routes mirror
the legacy exit contract exactly: a `published` or `no_change` result still
only hands the run to **Verifying** (a resolve-issue `no_change` to
**AwaitingReview**), where the operator's own PR/head/check observation
remains the authority — a zero exit with no verified PR never reaches a
falsely successful **AwaitingReview**. The one behavioral addition is the
failure split: `workload_failed` terminalizes **Failed** with its own
diagnostic category, a verdict on the work; `infrastructure_failed` is never
a terminal verdict — the operator deletes the terminated pod once so the
deterministic name is free, then relaunches and resumes from durable state
through the same crashloop-bounded path pod loss uses, handing the run to a
human at the ceiling with the terminated pod preserved as the ending's
evidence.

### Tracked check receipts

Coordinator validation runs through a dedicated `check` tool on the same
trusted execution surface as `shell`: the command dispatches over the signed
protocol to the untrusted worker, and the result is the worker's own exit
status and bounded output tails — never a summary grep, a shell pipeline
masking the test exit, or a process-name observation. Each check is tracked
by a receipt whose identity at the registry is the exact command bytes plus
the snapshot tip. Commands are keyed verbatim, never by a tokenized form: the
task executes as `sh -c <command>`, and a quote-resolved identity aliases
distinct programs — `echo "$HOME"` and `echo '$HOME'` tokenize alike but
expand differently — so only identical bytes guarantee an identical program,
and collapsing cosmetic whitespace is not worth that aliasing risk. The
applied bootstrap environment is deliberately outside the registry key: it is
settled only by the destructive materialization that also produces the
workspace, so keying on it pre-materialization would force every caller,
including a joining waiter, to re-materialize the workspace underneath the
in-flight check. Instead each receipt records the environment digest (for
observability) and the snapshot generation it ran against — the
coordinator-local count of successful materializations, whose bump
witnesses each mutating flow: a control shell or fresh check materializes
per run, and a delegate brief materializes once for its whole epoch. The registry key's claim strictly precedes the destructive
snapshot materialization: a caller that joins an in-flight equivalent check
performs no upload-unpack and cannot mutate the workspace the running check
validates.

The generation guard is what keeps a served receipt honest. Every
coordinator-driven workspace mutation is witnessed by a generation bump.
The one worker-side mutation a bump does not witness — files the completed
check itself leaves behind, gitignored outputs included — needs no witness:
the reuse path executes nothing, and every later evidence producer
dispatches only after the materialization that resets the workspace first
(`git reset --hard` plus `git clean -qfdx`), so one task's writes can never
reach a later task's observation. A fresh dispatch at the same key would
itself re-materialize before running, so a served receipt describes exactly
what a fresh dispatch would have measured; the only nondeterminism reuse
inherits is the command's own, the same class any test cache carries. "No
materialization since the receipt's run" is therefore exactly "no evidence
has run against any workspace state the receipt does not describe": a
receipt is servable only while no re-materialization has happened since its
run, and a receipt from an older generation describes a state that no
longer exists, so the guard refuses it
(both on the reuse path and for a waiter whose in-flight dispatch completed
after an intervening materialization) and the request reruns. This narrows
reuse honestly: any intervening control shell run, delegate brief
materialization, or other check dispatch makes stored receipts unservable,
while back-to-back identical check requests with nothing in between still
reuse — the deduplication goal. The guard's keystone is that `check` is
coordinator-only and the coordinator pump executes tool calls serially: a
delegate epoch can never overlap a check receipt's lifetime, so no receipt
exists inside an epoch whose mutations it does not describe. A completed
plain `shell` run of the exact
command against the same state additionally drops the matching receipt
outright, so a later check cannot serve evidence older than the run the
coordinator just performed. The identity is complete because the workspace a
check runs against is a pure function of the tip on the materialization
path: a worktree change that does not change the tip cannot exist on the
materialized workspace, because worker-side edits never survive the next
unpack, and every relevant change reaches it through artifact integration,
which advances the tip. A repeat request against unchanged state is served
from the saved receipt instead of re-executing; any state change, a lost
receipt, or a concrete concern reruns. A completed run is
evidence whether it passed or failed: the worker reports a nonzero exit as
`ResultFailed`, so a failing suite is reprinted on repeat rather than rerun
forever. A cancelled dispatch and a run that never produced its own exit
status (`ResultFailed` carrying the sentinel exit code `-1`: never started,
or died to a signal) are never reusable as evidence. Concrete concerns have
two explicit invalidation paths: `check` accepts `refresh:true`, which
ignores and replaces the saved receipt with a fresh dispatch, and a completed
plain `shell` run — pass or fail — of the exact command against the same
state drops the matching receipt, so a later check cannot serve evidence
older than the run the coordinator just performed. Invalidation matches the
exact command bytes; an equivalent command spelled differently keeps its own
identity.

While an equivalent check is in flight, a duplicate request waits on that
dispatch instead of launching a second one. Receipts are bounded (evicted
least-recently tracked first) and live only in the coordinator incarnation.
That scoping is deliberate, not a missing persistence layer: a restart
relaunches the incarnation from scratch — the session is in-memory and
rebuilds nothing from a prior transcript — and a relaunched incarnation has
no session memory of earlier requests, starts a fresh generation counter,
and must materialize before its first dispatch, so a cross-restart receipt
would be refused by the generation guard even if it had been persisted: the
workspace it describes no longer exists. Receipt persistence beyond the
incarnation would record nothing a rerun could not safely reproduce; a
restart simply reruns. The tool is coordinator-only — sub-agents keep plain
shell.

### Coordinator pod process lifetime

The legacy pod runs the executor directly as PID 1 — the pod sets `Command`,
and the coordinator image declares no entrypoint — so the kernel hands the
executor every orphaned descendant its model child leaves behind (npm, node,
esbuild, a `tail` that never exits), and PID 1 reaps none of them on its own.
The executor therefore reaps: it asks to be a child subreaper, which is a no-op
when it is already PID 1 and is what makes the same behaviour hold when it is
not, then re-enumerates its own threads' children on every SIGCHLD and collects
the dead ones. It only ever collects. A live orphan keeps running exactly as
long as its dead parent left it running; the reaper never signals, kills, or
touches a process group, and termination propagation is unchanged.

Collecting never takes a status from a waiter. Every child the executor starts
goes through one funnel that registers the pid before the start is released, so
its exit status stays with `Wait`; and a descendant is collectable only when it
sits in a process group a supervised child led. That last condition is what
separates the model child's tool tree from the git children `internal/git` and
the evidence capture start directly: the kernel makes an adopted orphan an
ordinary child and offers nothing else to tell the two apart, so without it a
drain pass would consume a real git status and silently change a run's ending.
Both children the executor starts with their own group — the model child and
the preflight `mcp list` probe — are therefore covered, and the groups are not
removed once their children exit, because the orphans worth collecting only
exist once they have. What that leaves uncollected is stated rather than
implied away: an orphan that made a group or session of its own (`setsid`, a
detached spawn), and the git, ssh and askpass descendants a killed run orphans
into the executor's own group.

### Worker task containment beyond the process group

The native worker's tasks run `sh -c ...` in a process group of their own, and
cancellation kills and proves that group (#372). Two process shapes sit
outside any group contract, and the worker closes both without granting the
untrusted pod a single privilege it does not already have — no PID namespace,
no cgroup, no capability: the worker pod's security context (all capabilities
dropped, RuntimeDefault seccomp, non-root) is unchanged. A per-task PID
namespace (`CLONE_NEWPID`) or a per-task cgroup would end the escapee class in
the kernel, but both need `CAP_SYS_ADMIN` for the clone or cgroup delegation,
and against an untrusted sandbox that means weakening the exact boundary the
worker exists to keep.

The first shape is the escapee. A descendant that makes a session of its own
(`setsid`, a daemonising tool) leaves the group, and no group signal reaches
it. The worker is PID 1 of its pod, so the kernel hands it every orphaned
descendant its tasks leave behind; the subreaper flag keeps that true for any
shape where it is not PID 1. At every grouped task's termination — cancelled
and completed alike — the worker sweeps its adopted trees: it enumerates the
pod's processes, kills every live process it has adopted regardless of the
group or session it moved to, and reaps what it killed. Termination is by
identity, never by number: every process the worker snapshots or supervises
is pinned with a pidfd before it is read or signalled, the kernel keeps a
pinned pid from being recycled while the pin lives, and a signal travels
through the descriptor — so a recycled pid can never receive an old task's
group signal or sweep kill, and a supervised release can never claim a new
task's entry. A process whose state cannot be read for any reason other than
a confirmed disappearance fails the whole proof: an unreadable process is
not evidence of absence. A completed task's
escapee is swept too, deliberately: a daemon a successful task left behind is
still untrusted work mutating the workspace, and control would otherwise
clear its suppression on a completion the worker never proved. The sweep's
count is a pod-level floor, so the sharp edge is real and deliberate: a task
can be reported unverified — even a successfully completed one — because of
an unrelated concurrent operation's adopted escapee. That is the containment
policy, not a false positive to fix; the worker cannot attribute a reparented
process to its task, so it refuses to promise anything less than a clean pod.

The termination claim stays honest in both directions. What survives the bound
keeps the result unverified — `LiveDescendants > 0`, retained, exactly #372's
refusal contract — and a clean sweep is itself the proof that every writer of
the task's output closed: an escapee that redirected its own output no longer
forces the unverified verdict #372 had to report, because nothing live is
left in the pod but the worker and the trees of the still-registered tasks.
The bounds compose: the descriptor grace (5s), the group proof (5s) and the
sweep (5s) worst-case stack to 15s per operation against the pod's 30s
termination budget, which is why all three are ceilings on cleanup, never on
a run's duration.

The second shape is the zombie. PID 1 reaps nothing on its own, so every
cancelled or daemonised descendant that dies would pile up as a zombie for the
pod's lifetime. The worker runs an adopted-child reaper in the same shape as
the legacy executor's (#347): a SIGCHLD-driven pass that collects zombie
children, never signals, and never takes the exit status of a supervised task
leader, whose pid is registered before its start is released and released only
after its Wait. The sweep reaps what it kills on the same passes, so a
cancellation converges without waiting on the signal-driven drain.

One ambiguity is stated rather than hidden: a process whose intermediate
ancestor died while its task still runs is reparented past the live task —
the kernel offers nothing else — and is therefore indistinguishable from a
dead task's escapee. The sweep kills it too. Containment of untrusted
processes wins over a descendant whose supervisor is already gone.

## Capacity exhaustion and cross-worker recovery

A structured `capacity_exhausted` outcome is distinct from task failure, an
external task prerequisite, and a human decision. It is accepted only when the
executor/runtime positively classifies capacity exhaustion; Courier does not
infer it from HTTP 429 or provider text. The operator records a recoverable
`BlockedExternal` terminal diagnostic and starts a durable, idempotent handoff.

An outage without an authoritative exhaustion signal must strand nothing
(#327). Attempts that end without the provider ever serving a session id
crash into a dedicated availability budget, separate from the task-repair
continuation budget and backed off exponentially (capped, never a tight loop).
Exhausting it ends the run on the same recovery channel — the
`capacity_exhausted` outcome with the honest `provider-unavailable` diagnostic
category — never a quota verdict the evidence does not support, never
`Failed`, never NeedsHuman-for-model-outage. The other ending on that channel
names its own cause instead: a model/agent child that kept exiting non-zero
until its repair budget was spent carries the `model-transport-error`
category, so the durable diagnostic never tells an operator a remote provider
failed when the failure was local. A forge read that could not complete on a
transient availability condition joins the same channel as a `blocked_external`
declaration with the `forge-unavailable` category, and only that pairing opens
the workspace-safety evidence gate described under Terminal runtime
diagnostics. A raw child process status is
never an outcome declaration: exit `2`, which merely matches Courier's own
NeedsHuman exit constant, takes this same shared recovery path like any other
unclassified nonzero exit; only a verified outcome declaration may request a
human. Settlement, safety gating, and
cooldown semantics are identical to confirmed exhaustion: an unverified or
unsafe workspace still retains ownership.

`LaneProfile.spec.capacityGroup` optionally names lanes sharing an execution
capacity identity; otherwise the lane name is the identity. Confirmed
exhaustion persists a default 15-minute cooldown on LaneProfile status. Source
discovery and admission pause only for that identity; already-running work and
unrelated pools continue. The interval is an anti-hammering floor, not a
provider reset estimate — but a confirmed-exhaustion handoff may carry the
provider's own reset: every `COURIER_TERMINATION` producer renders the
authoritative `Retry-After` it observed — the native harness reads it from the
gateway response, the legacy executor from the response headers the runtime
serializes into its structured error event — as a bounded
`provider_reset_after_seconds` on the termination handoff, and the operator
persists it on the capacity-exhaustion diagnostic as `providerResetAt` only
when it is validated (positive, within a 24-hour horizon) on a handoff whose
declared outcome is capacity exhaustion (#866). The cooldown deadline is then
the maximum deadline across the contributing exhaustions — each event's
`max(window end, providerResetAt)` — so a lane is not re-admitted into
capacity the provider itself says is still spent;
a missing, malformed, or out-of-bounds hint falls back to the plain window,
and the deadline is recomputed from durable per-run evidence, so it survives
controller restarts. A transient rate limit never carries the hint — its
`Retry-After` belongs to in-process retry policy. Operators may inspect the
`CapacityRecovery` condition and LaneProfile `capacityCooldown` status.

Native runs on a lane with `LaneProfile.spec.capacityParking` can use resumable
capacity parking (#934). The policy is opt-in. A confirmed native
`capacity_exhausted` ending with a bounded checkpoint and trusted `empty` or
`pushed` workspace-safety evidence parks before terminal settlement when every
other run pod and writer is drained. The run record stores
`status.capacityPark` with the park state, parked time, wait reason, checkpoint
validity and canonical digest, last remote-confirmed commit, source-ownership
posture, ownership expiry, wake attempts, wake reason, and recovery result. The
operator releases lane capacity by moving the run to `BlockedExternal` outside
the admitted count, and it deletes the terminated run pods after it persists
that record. The harness records that exhausted checkpoint only for an opted-in lane, so a
lane without the policy keeps its existing capacity ending. A run without a
valid checkpoint, with dirty or unknown workspace evidence, or with no safe
capture path uses the existing fenced capacity-recovery handoff unchanged.

Parking keeps source ownership and execution capacity separate. An adapter may
implement the optional `source.CapacityOwnershipRetainer` capability. The
operator renews the fenced ownership proof throughout the wait and requires an
expiry inside the park bound. The raw receipt stays in status, and the park
record carries only its digest and the bounded source generation. If the
adapter cannot retain ownership, or a renewal becomes stale, unsupported, or
unavailable, the park abandons to the existing capacity-recovery settlement. A
settled park may mark the checkpoint eligible for the successor only when the
checkpoint is valid. The successor receives an immutable `spec.resume` record.
It may use that checkpoint only after a fresh valid claim matches the immutable
goal, repository, branch, model and context digest, and source work identity. A
mismatch, corrupt checkpoint, newer generation, changed head, or cancellation
discards the resume record and preserves the observed reason for audit.

Wake is bounded. The operator probes only at `nextProbeAt` with deterministic
jitter, requires current lane admission and concurrency, no active capacity
cooldown or external-capacity block, unchanged model and context compatibility,
a valid ownership proof, and no operator suspension or cancellation. Each wake
increments `wakeAttempts` and returns the same run to `Claimed` without spending
a source claim, a code-repair attempt, or a model call. Provider waiting never
counts as model stagnation or consumes the declared coordination budget. Park
age and wake attempts have configured bounds. At either bound, a failed
renewal, or a stale checkpoint the run falls back to the existing handoff. The
operator read API projects the bounded `capacityPark` view with waiting reason,
checkpoint validity, parked age, wake reason, and recovery result.

Opt-in external capacity admission (#981) gates the same capacity identity on a
provider's *observed* remaining quota rather than a run's exhaustion report.
`internal/extcap` runs one poller per configured check (checks file rendered by
the chart, mounted at `--external-capacity-checks-file`; empty file disables the
whole seam) and answers a bounded posture — available, blocked, or unknown — per
identity. Every replica runs its own pollers: a standby's read API and metrics
serve fresh independent readings of its own, never observations transferred
from the leader. A reading at or below `blockAtPercent` (default 50) blocks;
only a reading at or above `resumeAtPercent` (default 60) resumes, so a reading
inside the band keeps the current decision (reason `below-resume-threshold`)
and an unknown or stale one never resumes.
Missing, malformed, duplicate-model, out-of-range, or fetch-failed observations
fail closed. Source discovery, Pending admission, and CI-repair reacquisition
consult the posture, while already-admitted runs finish untouched; admission
re-checks freshness rather than reusing an allow that outlived the observation,
so a restart cannot replay a stale decision. Provider credentials are Secret
key references resolved per fetch through the direct API reader — never inline
values — and MiniMax's adapter measures only the subscription-plan remains
endpoint's `general` coding row (other rows meter separate pools), reading its
validated percentages (the countdown field is known-broken upstream), refusing
redirects with fixed text and honoring the business error the endpoint rides on
HTTP 200. The MiniMax provider needs no RBAC change: the manager already reads
Secrets. Metrics (`courier_external_capacity_*`) and the read API's
`LaneHealth.externalCapacity` carry the closed-vocabulary posture state, reason,
age, and block duration; fetch failures log only the identity and closed reason.
When a check configures `engineCapacity`, `engineCeilingPercent`, and `reservedSlots`, `Registry.Availability` (and `Snapshot.Availability`) exposes a fresh per-engine slot availability — observation identity, sample age, unknown/stale state, limiting reason, and outstanding reservations subtracted exactly once. A Prometheus check may also configure a single `slotQuery` returning one `kind="active"` and one `kind="queued"` series at one evaluation instant; each poll then ingests a `SlotSample` built from those readings, so slot availability is live rather than test-only. The check may instead discover its engine's seat count from a `slotCapacityURL` that self-describes it (an engine `/props`), so a model swap or a capacity change needs no config edit; an explicit `engineCapacity` overrides discovery. The admission gate additionally withholds admission while a slot-configured check's slot availability is not available, so active and queued counts bind starts at the engine ceiling alongside the percent thresholds. The metrics collector publishes that slot availability as `courier_external_capacity_slot_*` families for slot-configured identities only: the closed-vocabulary state and limiting reason, the usable ceiling share, the available starts, and the retained sample's active, queued, unseen-reservation, and age inputs.

The provider contract carries the reset semantics of the limit that bound the
reading, not only its remaining percent. An observation states the reset
instant (`ResetAt`) and the reset cycle (`ResetCycle`), whose vocabulary is
closed to `daily`, `weekly`, and `monthly`. An adapter whose provider states
no reset reports none, and the other builtin adapters report none today. The
registry stores the reset semantics of the latest successful observation, and
the posture carries them (`Posture.ResetAt`, `Posture.ResetCycle`). No surface
renders them yet.

A second builtin provider, `prometheus`, observes a serving pool that other
clients also draw from (#982). It keeps the #981 identity and fold: the check
is still pinned to a durable capacity identity — the lane's `capacityGroup`
when set, else the lane name — and the same hysteresis applies. What changes is
the source. The operator supplies an instant query (`query`) that the adapter
runs against an operator-configured `baseURL` at `/api/v1/query`. Courier
hardcodes no metric name, engine label, model name, hardware topology, or
Prometheus address, so a new pool is a new check, never a code change. The
query must return a single finite value in [0,100]: the remaining percent of
usable capacity, typically a recording rule of healthy usable capacity minus
busy slots, minus queue/deferred pressure, minus configurable headroom for
interactive clients — for example
`100 * (sum(pool_usable_slots) - sum(pool_busy_slots) - sum(pool_waiting_requests)) / sum(pool_usable_slots)`.
A minimum-available floor is then `blockAtPercent`, a percent of usable
capacity, with the headroom baked into the rule.

Freshness carries two separate bounds that prove different things.
`maxAgeSeconds` bounds Courier's own time since the last successful fetch
(#981). `maxSampleAgeSeconds` bounds the age of the query result: Prometheus
stamps an instant-query result with the time it evaluated the query, never with
the timestamps of the samples it read, so this bound rejects a cached or
replayed response document and a result stamped more than a minute ahead of the
manager's clock. It cannot prove the underlying series is recent, and no
instant-query envelope can. Source freshness is therefore part of the query
contract: the query must return no series once its inputs age out, so a stalled
pipeline empties the result and the single-series rule fails the identity
closed. The documented pattern chains
`and on() (time() - min(timestamp(<input>)) < N)` for every input series the
expression consumes, where `timestamp()` reads a sample's own timestamp and
`N` equals `maxSampleAgeSeconds`. Missing input series evaluate to an empty
vector and fail closed; multi-target pools that must block when a target
disappears past lookback should also assert expected target coverage (for
example `and on() (count(<input>) >= <expected>)`). Courier does not interpret
the query, so only the operator's query can hold the two bounds in step. Failures fail closed like the
rest of the seam: an empty result, more than one result series, a non-finite
(NaN/Inf), negative, or over-100 value, a malformed response, a Prometheus
`error` status, a non-2xx HTTP status, a
transport failure, or a bounded request timeout (`timeoutSeconds`) each drop
the identity to unknown or blocked, withhold new work, and let already-admitted
runs finish. A credential is optional — an unauthenticated in-cluster Prometheus
needs none — and a plain http `baseURL` is allowed only when the check carries
no credential; when a credential Secret is set the request sends
`Authorization: Bearer <token>` and the `baseURL` must be https or loopback, so
the #981 rule that a subscription bearer never crosses in cleartext is
preserved while the common in-cluster case works.

A third builtin provider, `codex`, observes the remaining ChatGPT-plan
allowance of a Codex account (#985). It reads the allowance from a Codex
app-server that the operator runs, over the app-server's supported Unix-socket
transport: WebSocket framing on an explicitly configured socket path, which is
the transport OpenAI documents as supported. The TCP WebSocket listener is
documented experimental and unsupported, and Courier never connects to one.
The app-server holds the ChatGPT sign-in and the plan entitlement. Courier
holds no secret: the app-server checks no bearer on a Unix connection, so
filesystem access to the socket is the whole capability. That access grants
everything the app-server offers, far beyond the quota read, so the socket is
mounted into the manager only, never into a coordinator pod, and its
permissions belong to the operator's trust boundary. Courier never starts the
app-server, never launches commands for it, and never copies its credentials.

The adapter speaks the documented app-server protocol. That protocol is not
JSON-RPC 2.0. The app-server neither sends nor expects a `jsonrpc` member, and
`account/rateLimits/read` is not experimental, so the `initialize` request
declares no experimental capability. The adapter sends one `initialize`
request, the `initialized` notification (which carries no params upstream),
and then `account/rateLimits/read`. The handshake result must name its user
agent — the one handshake field carrying the app-server build version — so a
peer that answers without it fails closed. Courier's CI replays the handshake
and the read against a pinned real app-server release with no ChatGPT sign-in
(Makefile `CODEX_APP_SERVER_VERSION`), so the wire contract is qualified
against upstream itself and not only against mocks; a live signed-in account
is still external verification. The same replay reads a successful result too.
A local fake ChatGPT backend serves the upstream usage payload to the pinned
app-server, and the pinned build turns that payload into a real result. The
test asserts the fields the adapter reads, and the handshake must name the
pinned version, so the assumed response shape and the binary under test are
both qualified against the pinned build. The response carries a
backward-compatible single bucket and an optional multi-bucket view keyed by
metered feature, and each bucket carries its quota windows with the used
percentage and the reset time in Unix seconds. The reading is bound to the
account's Codex plan bucket: the lowest remaining percentage across that
bucket's quota windows and its individual spend cap, so the binding constraint
decides and unrelated metered features never gate the identity. A multi-bucket
view with no provable Codex bucket fails closed. A used percentage above 100
is valid upstream and yields no remaining allowance. A negative or non-numeric
used percentage is an invalid observation.

Upstream reports the spend cap in the bucket's `individualLimit` snapshot. That
snapshot carries the cap, the amount used, the percent left, and the reset
time. The bucket carries the reached flag beside it as `spendControlReached`.
A bucket can also carry a `credits` snapshot. It holds whether the account has
credits, whether they are unlimited, and the balance. That snapshot carries no
percentage of the plan allowance, so it never bounds the reading.

The app-server states whether the account may use ordinary included usage, and
the reading requires `ordinaryUsageAllowed: true`. A null statement means the
backend did not say, so the observation is unavailable and fails closed rather
than being read as permission. A reached limit and a reached spend cap report
no remaining allowance. A spend cap with nothing left also reports no
remaining allowance. The Codex plan bucket must name a known ChatGPT plan: the
separately billed gateway path reports no plan type at all, and a plan the
protocol does not know fails the observation closed. The response must also
name the account the reading belongs to, and the check must pin `accountId`
to that account. A missing pin or a reading for another account is an invalid
observation.

A quota window, or the individual spend cap's own reset time, that reset more
than a minute ago carries no current capacity, so the observation is stale; the
one-minute tolerance exists because the reset instant trails the live window by
the app-server's own lag. A missing bucket, a
bucket without a window, and an unusable percentage are invalid observations.
Every failure fails closed like the rest of the seam.

Only a ChatGPT plan reports a plan allowance. An app-server that signs in with
an API key serves separately billed usage instead, and the app-server refuses
the read without a ChatGPT sign-in, so the observation fails closed and the
identity blocks. A gateway account that answers the read names no ChatGPT plan,
and it fails closed for the same reason. The check stays opt-in per capacity
identity: it gates only the identity its operator writes.

The `codex` check takes a `baseURL` that is a `unix://` endpoint with an
absolute socket path, and it rejects a credential Secret reference: the
provider presents no bearer anywhere, so a configured credential would fake an
authentication the transport never enforces. The operator mounts the socket
into the manager only, and the socket file's permissions are the access
control. The provider has no model dimension, no query, and no backend sample
bound. It requires `accountId` to pin the account a reading must belong to.
A fourth builtin provider, `zai`, observes the remaining allowance of a Z.ai
Coding Plan subscription (#983). The check names a capacity identity and a
Secret key that holds a Coding Plan API key, and it takes no model name
because the coding-plan prompt pool is shared across models. The adapter reads
the quota endpoint at `/api/monitor/usage/quota/limit` and gates on the lower
of two prompt windows: the 5-hour window and the weekly window. Z.ai reports
the percent already used, so the remaining percent is `100` minus that value.
Both windows must be present, and the lower remaining percent wins, so a fresh
5-hour window never hides a depleted weekly window. The monthly tool-call pool
meters tool calls rather than model capacity, so it never gates admission. The
key reaches the endpoint verbatim in the `authorization` header. The endpoint
refuses a `Bearer` prefix, so the adapter sends none.

The Z.ai quota endpoint is not part of the public Z.ai OpenAPI. Its contract
comes from the Z.ai client source `zai-org/ZCode`, and it carries no public
service guarantee, so a shape change fails closed. The endpoint names the
prompt pool `TOKENS_LIMIT` on older plans and `CREDIT_LIMIT` on V3 plans and
the team backend, and the two types carry identical window semantics, so the
adapter reads either and an unknown type fails closed. Z.ai documents the
plan tiers as Lite, Pro, and Max. It also documents the reset rules: the
5-hour credits are dynamically refreshed and reset 5 hours after consumption,
and the weekly credits reset every 7 days from the order. The adapter reads
the window that the endpoint reports and never computes a reset boundary
itself. The global origin is `https://api.z.ai`, and a China-region account
reaches its own host through the `baseURL` override.

A fifth builtin provider, `neuralwatt`, gates a capacity identity on the
remaining included energy of a Neuralwatt Cloud subscription (#984). The
check names a capacity identity and a Secret key that holds the account's API
key, sent as `Authorization: Bearer`, and the adapter reads the documented
quota endpoint at `/v1/quota`; the default origin is `https://api.neuralwatt.com`.
The reading is the remaining percent of the subscription's included energy,
`kwh_remaining / kwh_included * 100`, lowered by the per-key spending
allowance when the document states one, so the binding constraint wins as it
does for the codex spend cap. An `in_overage` subscription or a blocked key
reports no remaining allowance. A subscription that states no `in_overage`, a
document that omits the key section or its allowance, or an allowance that
states no `blocked`, also fails closed as an invalid observation: an unstated
gate never reads as open. Only an explicit null key section or allowance
states that no spending limit is configured. The credit balance is paid
overage and the daily free energy is a model-specific bonus; neither is ever
read, so paid credits never gate as spare capacity, and an account with no
subscription fails closed as an invalid observation. The check has no model
dimension, no query, no backend sample bound, and no account pin: the
document names no account.

Neuralwatt documents four plans, Basic, Standard, Pro, and Max, each sold
monthly or annually. Every plan carries the same allowance shape, so the
adapter does not gate on the plan name, and it does not read the subscription
status either. The two limits carry different units: the subscription's
included energy in kWh (kilowatt-hours), and the per-key spending allowance in
USD.

The included energy is a monthly allowance on every plan. On a monthly plan it
refreshes at the renewal, and the quota document reports that renewal as the
billing period end (`current_period_end`) with the billing interval
(`billing_interval`) set to `month`, so the adapter reports the monthly cycle
and that instant. On an annual plan the allowance still refreshes monthly,
every 30 days from the billing start date, and the document states only the
annual period end, so the adapter reports the monthly cycle and no instant. The
adapter never derives a reset boundary itself, and unused energy does not roll
over into the next cycle. The per-key allowance states the period it refreshes
on (`daily`, `weekly`, or `monthly`). The adapter reports that cycle only: it
reads no reset instant for the allowance, and Courier never derives one. A
missing or unknown period fails the observation closed as invalid. The
reported reset semantics belong to the binding limit itself.

The quota document contract comes from the Neuralwatt quota endpoint page
(`https://docs.neuralwatt.com/api/quota.md`), the allowance refresh rules from
the billing FAQ (`https://docs.neuralwatt.com/billing/faq.md`), and the
per-key allowance rules from the allowances guide
(`https://docs.neuralwatt.com/guides/allowances.md`).

The quota document carries a top-level `snapshot_at`, the ISO 8601 UTC instant
at which Neuralwatt generated the snapshot. The adapter decodes that field and
validates it against Courier's clock before it returns any capacity.

A snapshot older than one minute fails the reading closed as a stale
observation. That one-minute bound is Courier's own policy, not a vendor
guarantee. It covers the lag Neuralwatt documents, where the response can be
up to 30 seconds old, plus transport and clock slack.

A document that states no snapshot time, or a snapshot time that is not an
RFC 3339 timestamp, is an invalid observation and fails closed. A snapshot
stamped more than one minute ahead of Courier's clock is an invalid
observation and fails closed. A snapshot up to one minute ahead is tolerated
as clock skew.

When the check sets `maxAgeSeconds` to a value stricter than one minute, that
stricter bound applies to the document's age. The snapshot-age check is
independent of the billing-period check and of `maxAgeSeconds`, which bounds
Courier's own time since the last successful fetch. Each of them can fail the
reading on its own.

The registry also carries the reading's effective expiry into the posture:
the earlier of the snapshot instant plus the age bound and — when the
subscription states a period end — the billing period end plus its tolerance.
A reading fails closed as stale at the earlier of that expiry and the check's
staleness TTL, so a document accepted near the bound never authorizes work
after its data has aged past it, even before the next fetch. Because a poll
can land after an accepted document's remaining freshness is spent, the
identity can hold stale between fetches until the next one refreshes it. That
expiry breaks the decision fold's continuity: an in-band reading after an
expiry gap fails closed instead of retaining the stale available decision,
and releasing the identity requires a reading at or above `resumeAtPercent`.
The break is per-observation: the band still retains a decision while the
previous reading is fresh, so retaining across polls requires polling faster
than the freshness bound.

A document whose billing period already closed more than a minute ago fails
closed as a stale observation, because it carries no current allowance. The
one-minute tolerance on that check is unchanged, so a document whose billing
period closed less than a minute before the fetch is still a current reading.
The tolerance forgives a period that closed just before the document was
fetched, because the upstream lag is measured directly by `snapshot_at`.

Because the document is at most one minute old and a closed period is
tolerated for at most one minute, the two tolerances compose into a bounded
exposure of about one minute. The document never carries an allowance of
unbounded age.

Before settlement, the controller reads run pods through the uncached API
reader and fails closed if any topology writer is running, pending, unknown, or
terminating. A source may implement optional `CapacityRecoveryPreparer` and
`CapacityRecovery` interfaces: prepare supplies opaque source fencing and an
affirmative trusted safety proof; settle atomically applies it. Incomplete proof,
unsupported capability, or stale fencing retains ownership. Transient settlement
errors are retried with the same run-scoped idempotency key after controller
reconstruction. The fake contract exercises both resolve-issue and fix-PR paths,
including preserved branch/PR metadata; Dispatch implements the interfaces via the merged #1259 receipt-fenced endpoints. Issue settlement is fenced by the issued claim token; because a re-claim around admission rotates that token while an admission re-claim re-emits the rotated receipt onto the run, a settlement refused for a rotated or gone lease re-presents the claim once and retries against the live token — rotation is adopted, never treated as staleness, while ownership, human-hold, expiry, and closed refusals still stop settlement (#388). If its POST response is lost or cannot be confirmed, the adapter makes one bounded best-effort lookup in the latest 100 audit rows, matching an exact SHA-256 capacity receipt marker and issue identity, or the run-scoped settlement identity tag every receipt note now carries beside its token-specific marker (a settlement presenting no identity key stamps the marker alone, legacy-shaped) — so a handoff that landed under an adopted token replays from durable evidence on later passes whose receipt names only the original token, instead of adopting again under a freshly minted third token and posting a duplicate settlement (#395); a positive match replays success without another POST. This is not durable server-side idempotency: audit pagination/retention, malformed responses, or lookup failures leave the outcome unknown and ownership held for retry. PR-fix capacity settlement uses the issued per-handout receipt. Lifecycle task reports separately support payload-bound replay when given a stable idempotency key. Discovery and dedupe bypass history only for a
`BlockedExternal` capacity-exhaustion run with `CapacityRecovery=True/Settled`
and `LifecycleReported=True`; a deterministic predecessor-UID successor name permits stable source IDs while
retaining diagnostic history and active-run deduplication. Other, incomplete, and human
histories remain barriers. Retained terminal history is never deleted.

## Contention and concurrency

Two different problems, two different owners.

**Cross-run** is the operator's job: a `LaneProfile` carries a `concurrency`
limit (default 1 for a local lane). The operator admits at most that many
`Claimed` + `Running` runs on the lane. `Verifying` runs do not consume
LaneProfile execution capacity because their coordinator pods have exited. This
is a plain count, not a slot object. The count is read from the API server
through the uncached reader at ordinary admission and at CI-repair
reacquisition alike, so an admission the operator just persisted is visible to
the next admission decision; a lagging informer cache would over-admit the
lane. Its real purpose is to guarantee there is
exactly one controller reasoning about a given GPU at a time, so the within-run
throttle below never has to reason about competing controllers.

**Within-run** is the coordinator's job, and it is *informed, not enforced*. The
coordinator's framing tells it the reality ("single card, may queue behind a
shared pool, keep parallelism modest") and gives it a **metrics tool** to look at
current load — the same number you watch on the vLLM dashboard, exposed as a tool
call. It decides how many sub-agents to fan out. The backpressure signal that
matters is the queue/`waiting` gauge, not `running`: a queue forming means the
serving backend is already saturated. (Confirm the exact gauge the target model
server exposes.)

The metrics tool is **optional, per lane** — it is an input, never a
requirement. A cloud lane doesn't need it: capacity is elastic, so the framing
just says "fan out freely." A local lane whose model server doesn't expose
metrics — remote hardware, a runtime with no `/metrics` endpoint — simply runs
without the tool and leans on the framing plus the concurrency limit. Missing
metrics removes one input the coordinator would have had; it never blocks a run.

There is deliberately **no** slot CRD and **no** GitOps of runtime load. GPU
saturation is observed, not declared. An earlier design reached for a
`ContentionDomain` CRD; that was wrong — you cannot declare a limit you can only
discover at runtime.

The `prometheus` contention check (#982) extends this accounting to a pool
other clients share. Static lane concurrency only knows about Courier, so a
local serving pool shared with other agents looks free when Courier
under-observes it. Courier's own already-admitted runs stay reserved by the
lane/group count above: a `Claimed` or `Running` run holds its lane entitlement
even while it does shell or tool work and generates no tokens, so a run idle
between tool calls does not release its slot. Before launching a fresh
topology from `Claimed` (including an infra-loss relaunch or CI-park repair),
`resumeClaimed` rechecks the external posture and holds in `Claimed` while
blocked/unknown — preserving the source claim and lane reservation — while
allowing an already-live coordinator/control pod to finish idempotent
recovery to `Running`. The query and threshold contract
is defined so the recording rule's busy-slot signal, Courier's lane concurrency,
and the configured headroom together leave the identity above `blockAtPercent`.
This is best-effort admission, not an atomic reservation shared with unrelated
clients: it does not coordinate with other agents, Dispatch, the router, or the
inference server, and a residual race remains between an observation and a
launch. Decisions stay independent per identity: a blocked local pool never
gates an unrelated cloud lane, and lanes sharing one `capacityGroup` share a
single posture instead of each reading one observation as its own free capacity.
No new distributed lease or slot object.

### The metrics mini-MCP

Nothing off-the-shelf exposes "current vLLM queue depth" as a tool, so Courier
ships a tiny read-only MCP server that scrapes the model endpoint's `/metrics`
and returns the running/waiting numbers as one tool call. Stateless, ~one
endpoint. It is deployed per model endpoint that exposes metrics; an endpoint
that doesn't simply has no tool for that lane, which is fine. It is also the
natural home for any other "look at reality" tool (GPU memory, other pool depth)
added later.

## Liveness and stuck detection

No wall-clock deadlines imposed by the control plane. Courier bounds *stuck*,
never *duration*. The only duration bound that exists is the one a lane opts
into on `LaneProfile.spec.budget` (#901): the harness checks the coordinator
session loop's wall clock at its step boundaries and ends an exhausted run
`budget_exhausted`; a lane that declares no budget is bounded by liveness
alone.

The only safe progress signal is **successful model streaming or a completed
tool call** — real activity. Commits are unsafe (opencode-style runs commit
late; a deep sub-agent has none for a long time) and CI state is unsafe for the
same reason. A merely in-flight tool call does not count: counting it, and
"keeping the heartbeat warm" on it, is the superseded design — a wedged silent
tool would then look alive (#102). "Successful" is load-bearing: a model that is
down and being retry-stormed is active but not successful, and should be allowed
to die.

- The target harness writes an **activity heartbeat** to CR status on
  successful stream chunks and verified tool boundaries. Production legacy pods
  currently do not populate heartbeat, checkpoint, or `lastCommit` (#102).
- **Superseded, and now designed:** the earlier design "kept the heartbeat
  warm" while a long tool call (a big test suite) was in flight. An in-flight
  tool is not liveness evidence, and the harness must not emit a heartbeat it
  has not earned — no fake heartbeat. Safe handling of the long silent tool is
  settled by #119 ([HARNESS.md](./HARNESS.md) §6): a harness-owned
  **active-operation set** (op IDs, owning control-pod UID, worker-pod UID,
  diagnostic dispatch time) is persisted *before* dispatch. It suppresses
  stale-heartbeat reaping only while the operator independently observes the
  matching control and worker pods running. The heartbeat carries the
  control-pod UID to fence old activity. There is no duration cap; a genuinely wedged tool (alive, silent) is not detected — the escape is
  manual `needs-human`. This is an intentional safety tradeoff (indefinite
  wedge over false reap), not a liveness proof. #102 stays blocked for
  production until #126 implements it and a production e2e proves the behavior.
- The coordinator **identifies a human decision or external blocker** (missing
  access, ambiguous ask) → `needs-human`. CI failure after publication is an
  operator-observed verification outcome reported to the source as `Failed`.
- A pod that dies (infra) or is reaped is relaunched and resumed. A **crashloop**
  — the relaunch counter *reaching* the ceiling (`restarts >= maxRestarts`) →
  `needs-human` with the counter left at the ceiling, rather than one further
  relaunch. This is the one counter that matters, and it is death-detection, not
  work-retry.
- A secure round whose **broker** dies while its control is still young defers
  the fence for a bounded window (90s from the coordinator container's start):
  the broker's death is exactly the condition the control's startup capability
  gate turns into a needs-human termination handoff, so letting that verdict
  land terminalizes a deterministic environment failure in one round instead of
  spending the crashloop ceiling on rounds that all reach the same conclusion
  (#680). The supervisor stays alive for the whole window, so the fence
  invariant — nothing outlives its supervisor — holds throughout; a control
  whose start time is zero or past the window, or a simultaneous worker loss,
  fences immediately as before. The secure relaunch path also preserves a
  control pod whose live read shows a valid termination handoff (fencing the
  round without charging a relaunch), so a verdict the cached observation had
  not yet caught up with is never deleted before the exit-code mapping reads
  it.
- A pod's **disappearance** — no coordinator pod **object** at all — is
  infrastructure loss on its own terms, detected without any heartbeat,
  because there is no pod left to heartbeat from. A pod whose coordinator exit
  state is observable **and whose deletion is not in flight** is not pod loss:
  the recorded exit goes through the exit-code mapping like any other
  termination. A **terminating** coordinator's recorded exit is never mapped
  to a run outcome — the deletion may itself have produced that exit (a
  wedge-reaped coordinator carries a cancelled-stream failure exit, or even
  exits 0 inside the shutdown window), so it is re-observed like any
  in-flight deletion, and once the object is provably gone the disappearance
  backstop takes the deferred charge as pod loss. The mirror case is decided
  with it: a coordinator that exited with a meaningful code and was deleted
  **afterwards** (node drain, manual delete) takes the same relaunch, because
  a timestamp ordering test cannot distinguish the two exits, so a deleted
  coordinator is untrusted and the resumed run re-reads the world. (#369)
  The cache is not trusted for
  the loss judgement, so the absence of a coordinator is confirmed **against
  the API server** with a live read and no recorded state — one confirmation
  rule for the disappearance signal: a coordinator pod found live means the
  cache lagged and nothing is charged, a coordinator pod whose deletion is
  already in flight is neither live nor a confirmed loss and the run is
  re-observed, a failed read is re-observed the same way, and only an API
  server with no coordinator pod for the run charges the bounded relaunch
  with its restart ceiling. A `Running` run with a confirmed loss returns to
  `Claimed` and resumes the **retained** branch, never one recreated from
  base. Pod loss and a reaped wedge share one ceiling and one relaunch path.
  A lost **control** pod is loss even while the worker and broker survive;
  on the detection reconcile the surviving round is fenced — the worker is
  deleted, broker ingress is disabled before the broker pod (HARNESS.md §3),
  and the broker pod is deleted — so the untrusted executor and the
  credentialed broker cannot outlive the missing supervisor. At the
  crashloop ceiling the same fence runs before the `NeedsHuman` hand-off
  terminalizes the run, because a fence deferred past the detection
  reconcile would never run on a terminal run; the replacement round that
  follows a below-ceiling detection is then re-provisioned by the existing
  launch path. (#215) An orphan with no pod to watch recovers on the next reconcile — for
  a run with no events at all, the controller's periodic resync; the manager
  configures no cache resync, so that recovery rides controller-runtime's
  default ~10-hour periodic resync.
- An **unobservable dead coordinator** — a coordinator pod in a terminal
  phase with no recorded coordinator termination status — is pod loss on the
  same terms. Kubernetes can transition a pod to **Failed** (eviction, failed
  scheduling) without ever recording container statuses, and no model outcome
  may be inferred from a state Kubernetes never reported. The disappearance
  backstop confirms it with the same live read, and the confirmed dead object
  is deleted so the run's deterministic pod name is free for the replacement —
  except at the restart ceiling, where it survives as the `NeedsHuman`
  hand-off's only record of the cause. Below the ceiling the charge is
   deferred until a live read shows the deleted object gone on **every** delete
   path that removes such a dead object — the disappearance backstop and the
   secure topology's broken-topology relaunch, which deletes the same inert
   control object for the same reason — so one physical loss is charged once
   and the replacement can
    never attach to a dying object the launcher would tolerate. A
    stale-heartbeat run whose cache already shows such a pod is reaped by the
    wedge path first, and below the ceiling **every** wedge-path delete is
    re-confirmed the same way (#105): a cached view can lag the API server's
    deletion timestamp, and deleting an already-terminating object succeeds
    without deleting anything, so a no-op delete must not charge a second
    wedge for one physical loss. A reap whose live re-confirmation finds the
    object gone charges in place with the generic message; a deferred charge
    is left to the disappearance backstop, which confirms the loss against
    the API server and charges it with its pod-loss cause. At the ceiling
    there is no charge to defer: the wedge preserves the inert unrecoverable
    object exactly like the backstop and terminalizes in the same reconcile,
    and `SecureControl`'s broken-topology relaunch preserves an unrecoverable
    control object the same way, so the `NeedsHuman` hand-off keeps the only
    record of the cause whichever path detected the loss (#106, #223).
   The wedge path's pod set — reap and startup grace — is the run's
   **coordinator** pod, identified by the coordinator container, never
   every pod bearing the run's label: a secure round's worker and broker
   are torn down by `SecureControl`'s fence, not reaped here. The wedge
   detection reconcile fences the surviving round exactly as the
   disappearance backstop does — below the ceiling before returning to
   `Claimed`, at the ceiling before the `NeedsHuman` hand-off, because a
   terminal run is never relaunched and a fence deferred past the
   detection reconcile would never run (#215). One wedge therefore charges
   one crashloop credit and tears the round down in one place: the wedge
   reaps the coordinator, `SecureControl` fences the rest. (#222)
- The crashloop counter bounds a **consecutive** streak of wedges, not a lifetime
  total: a run that demonstrates liveness — a fresh heartbeat within the window
  while a recoverable coordinator is observable — resets the streak to zero, so
  a relaunch long in the past cannot terminalize a run that has since proven
  itself alive. The reset suspends while the coordinator is gone or
  unobservable: the last heartbeat is then evidence of the recent past, not of
  current liveness, and a detection must not reset the counter it is about to
  charge.
- A just-relaunched pod gets a **startup grace** so it is not re-reaped on the
  previous incarnation's stale heartbeat before it can send its first one: a pod
  created within the window (or whose coordinator started within it) is never
  reaped — judged on the run's **coordinator** pod only, since a freshly
  provisioned worker or broker of a secure round says nothing about the
  coordinator's wedge (#222). Freshness is judged only on observable pod/run
  state — the operator
  never writes the harness-owned heartbeat. A pod already terminating is neither
  reapable nor counted, and the wedge-path charge re-confirms every delete
  against the API server, so a delete racing a reconcile cannot double-count a
  single wedge through pod-cache lag (#105); the residual window — a cached run
  status lagging a sibling's already-charged patch — is a charge-proof problem
  reserved for #126's uncached-read rule.

This heartbeat catches a *wedged* run but not a *spinning* one (busy-looping,
streaming happily, converging on nothing). #170 implemented a bounded,
executor-level no-progress guard — the same workspace-state fingerprint and the
same last assistant message twice, or the continuation cap — that terminates a
stuck run as `NeedsHuman` with reason `looping`. A broader conservative
content-based loop-detector — the same tool call, same args, same result, N
times — remains a possible **V2** addition; it is orthogonal to the heartbeat
and must be tuned not to false-kill genuinely slow, varied work.

The mirror failure — a native coordinator that stops *early*, ending a turn
with a promise for later work or an ambiguous stop and no valid outcome
declaration — is the advisory independent completion check (#935): one
narrow, off-by-default second opinion, not another completion authority. When
the deployment binds a decision model, the harness consults it through the
existing model gateway at exactly one point — a turn that ended without tool
requests whose final message fails the outcome declaration — under a
deterministic trigger policy that never fires on a verified completion, a
provider outage, a latched prerequisite, the soft-stop latch, the budget-stop
grace, in-flight work, a repeated equivalent stop, or a spent cap of two
requests per run. The judge receives one bounded request with a sanitized,
untrusted-framed evidence summary and no tools, shell, credentials, or
transcript, and must answer one strict structured verdict; only the `continue`
verdict in the deployment's `act` mode automates anything, and the automated
continuation is the harness's own clarification turn. Every other verdict,
failure, or malformed answer degrades to the run's existing behavior, and the
deterministic machinery — #901 budgets, soft-stop, prerequisite latch,
publication and no-progress checks — remains the only authority over the
run's ending. See [docs/completion-advisory.md](./docs/completion-advisory.md).

## Operator-initiated soft-stop

**Problem.** A Running coordinator has no supported way to receive an operator
message. Suspending a lane only lets the run finish normally; suspension never
implies takeover. The other choice is to let it run to completion. Pod deletion is
the only outside signal that reaches an in-flight coordinator, but it cancels the
session and loses in-flight work — the fix-pr #988 / issue #975 case required
capturing a 105 KB dirty patch by hand.

**One channel.** Human ingress is the `CoderRun` annotation
`courier.misospace.dev/soft-stop`; its non-empty, bounded value is an opaque
request ID. The controller alone translates it into the operator-owned
`status.controlRequest` record `{id, kind: "soft-stop", targetPodUID,
requestedAt}`. `ControlRequest.kind` is CRD-enum-closed to `soft-stop` (admission
refuses any other value), and `id` is bounded (max 128 characters). Trusted control
never reads the annotation or `CoderRun` directly: at a step boundary it pulls
the record from the broker over the authenticated trusted-control path, using the
same run-bound identity, TokenReview, and control-pod-incarnation path as the
trusted status listener. This is the only transport: no exec/attach,
control-pod HTTP server, direct annotation read, or broker push/stream.
Exec/attach races the coordinator and exists only on legacy; a control-pod server
adds a reachable surface and cannot authenticate an external caller; direct
annotation reads lack operator validation and fencing; a broker stream is
machinery a boundary poll does not need. See [HARNESS.md](./HARNESS.md) for the
wire contract.

**Trusted writer identity.** Only the operator writes
`status.controlRequest`; it already owns lifecycle and condition status fields
under #126's split. The broker's trusted status listener accepts only the
harness-owned schema — checkpoint, heartbeat, `lastCommit`, active operations,
and the new acknowledgement — so trusted control, the worker, and a forge
cannot forge an operator request. The model and worker have no path to status,
and a model-authored tool request cannot reach either the request field or the
read route.

**UID and incarnation fencing.** The controller stamps a request only for a
Running run; other phases stamp nothing. It takes `targetPodUID` from the live
coordinator pod it observes, the same UID that fences heartbeats and active
operations (#126). The broker serves the record only when the run UID matches
and `targetPodUID` equals the live control pod UID; otherwise it is absent (404).
A request addressed to a dead incarnation is void, never handed to its
replacement: graceful handoff is not rescue, and crash/liveness recovery remains
the fallback. On relaunch the controller clears `status.controlRequest` and
surfaces `SoftStopObserved`, reason `Unacknowledged`, for a request the named
incarnation never acknowledged. The same disarm covers an annotation written
but not yet projected when the incarnation dies: ingress writes the annotation
before the controller stamps the record, so an annotation left armed in that gap
is remembered as disarmed too, and the replacement is never handed it. The
condition clears on a fresh annotation or acknowledgement, and the operator drops
`status.controlRequest` when the run reaches a terminal phase. Re-targeting
requires a new annotation value. Every observed annotation value also records
the request ID in `status.lastControlRequestId` — even when no record is
stamped — which withdrawal and terminal clearing never remove: with the record
gone the action lineage's identity falls back to it, so the lineage never
reverts to the no-request digest and a delayed duplicate of a withdrawn request
cannot re-arm. The action API independently records each request it accepts in
annotation `courier.misospace.dev/last-control-request`, stamped with the
acceptance instant, in the same optimistic patch as the live annotation: the
identity chain is live annotation, then the newer of this acceptance-time
annotation and `status.lastControlRequestId` (ordered by the write
sequence — the resource version of the read that supplied each memory —
when both carry one and differ, otherwise by stamp, the acceptance instant against
`status.lastControlRequestAt`), then the
durable record, so a withdrawal that lands before any controller observation
cannot revert the lineage either, and neither can a kubectl write observed
by the controller superseding an older acceptance. The lineage digest also
binds the occurrence via the higher write sequence among the last-accepted
and retained memories when either names the resolved ID, so re-accepting
the same ID, or restoring it after a later observation of another ID,
yields a different lineage. An observed withdrawal advances the retained
sequence to the withdrawal read's resource version when the retained
memory still names the resolved request, so a re-add of the same ID stamps
fresh on a different lineage from the withdrawn occurrence.

**Acknowledgement and idempotency.** The annotation value is the opaque request
ID. If `status.controlRequest.id` already equals the current annotation value,
the operator does not re-stamp it. Control keeps a mutex-guarded consumed set
per incarnation. On accepting a matching request it first durably writes the
harness-owned `controlRequestAck {id, at}` through the broker's trusted status
path (resourceVersion CAS, as for other status writes), then adds the ID to the
set and flips the stop latch. A request is never consumed without a durable
acknowledgement, mirroring persist-before-dispatch. Redelivery of a consumed ID
to the same incarnation is a no-op: no second acknowledgement or control turn.
The broker rejects an acknowledgement for an ID it did not serve to the live
incarnation. The operator treats the request as settled on observing the
acknowledgement or terminalization. A crash between read and acknowledgement
drops the request: it is fenced and void, consistent with the crash-fallback
non-goal.

**Checkpoint-safe stop boundary.** A soft-stop never cancels the session or
deletes the pod. On acceptance, the latch blocks new brief dispatches only;
shell, brief cancellation, and forge tools stay available so the model can run
final local validation, commit, and declare `changes`. Every in-flight brief
reaches terminal and integrates, preserving live partial work in each per-brief
commit; every mode but fix-pr publishes each integrated brief as it completes,
and a fix-pr round publishes once when it ends — only behind its declared
round summary. After the last in-flight brief
integrates, the model turn loop ends, then a dedicated soft-stop finish path
reconciles status debt, flushes
active operations, and derives the outcome from the world rather than trusting a
model declaration: `changes` iff the run's work ref holds a tip beyond the
admission anchor or the control pod's own integration tree holds work the
remote never received, then republish through the broker (whose re-confirm is
idempotent); a fix-pr round publishes such local work only behind its
declared round summary, and a stop over integrated work with no declared
summary parks NeedsHuman and records the unpublished work. Integrated fix-pr work is staged on the run's staging ref (`courier/staged/<run UID>`) on the work
repository by the broker's import step, moving only that ref — never the pinned work ref, never a
pull request head, and never a published checkpoint — as it integrates and again on any
pre-publication ending; staging imposes no base-ancestry requirement, so a base advance during
the run preserves rather than discards prepared work, and publication remains the gate that
re-syncs against the live base. A pod loss retains the work on the remote rather than in the control
pod's tree or the broker's private store; a relaunch seeds from the live world, then restores the
staged head into its integration tree before any dispatch, keeping the live seed as publication
evidence; otherwise
`no_change_needed`. A broker publication block promotes
the outcome to `blocked_external`. The latch, not the model, owns this decision
and enforces exit.

The request injects exactly once per consumed request ID as a `system`-role
control turn: a 512-byte-capped, redacted note marked
`[courier-control, control-plane]` that carries only the fixed marker and its
instruction — never the request ID, `targetPodUID`, the run name, or a pod
UID — telling the model to stop new work, let
in-flight briefs finish, publish, and reply with valid outcome JSON. It must not
quote or reference the note in model text, tool arguments, or tool results. The
boundary is checked between model turns and inside the brief-wait loop. SIGTERM
during soft-stop wind-down takes precedence: the harness returns the
stream-cancelled error and the run ends `Failed`; the operator clears the request
on the next reconcile. Legacy SIGTERM pod deletion remains distinct; this
protocol targets the native secure harness, while legacy OpenCode retains only
SIGTERM/relaunch.

**What it cannot do.** The control turn cannot mutate run policy: publication
policy, branch, and merge gate remain operator/forge-owned and set-once. A
soft-stop is not a merge, and the coordinator still cannot merge. The existing
recovery ladder still governs data loss; this feature bounds only a reachable
run's remaining work.

**Decomposition.** The single implementing child is #255, split into file-scoped
slices for API types, `internal/status`, broker status read/ack routes, harness
latch/injection/ack, `cmd/courier-control`, and controller annotation
translation. It remains `status/blocked` until this design lands.

## Operator-initiated explicit retry

**Problem.** A terminal run (`Failed` or `NeedsHuman`) is retained for audit and
then reaped, with no supported way for an operator to ask that its source work be
re-run after they fix the blocker. Reopening is a forge-side act the coordinator
cannot perform and must not imitate; the only correct move is to hand the source a
bounded, fenced requeue request and let the source re-issue the work.

**One channel.** Human ingress is the `CoderRun` annotation
`courier.misospace.dev/retry`; its non-empty, bounded value (max 128 code points)
is an opaque request ID, the same shape as the soft-stop ID. The controller alone
translates it into the operator-owned `status.retryRequest` record `{id,
requestedAt, state, reason?, attemptID?, settledAt?}` and is its sole writer. An
invalid or empty annotation over no outstanding record writes nothing and consumes
nothing; correcting it is the operator's to do. Every observed annotation value
also records the request ID in `status.lastRetryRequestId` — even when no record
is stamped — which withdrawal never removes: with the annotation gone the action
lineage's identity falls back to it ahead of the durable record, so the lineage
never reverts to an older record and a delayed duplicate of a withdrawn request
cannot re-arm. The action API independently records each request it accepts in
annotation `courier.misospace.dev/last-retry-request`, stamped with the
acceptance instant, in the same optimistic patch as the live annotation: the
identity chain is live annotation, then the newer of this acceptance-time
annotation and `status.lastRetryRequestId` (ordered by the write
sequence — the resource version of the read that supplied each memory —
when both carry one and differ, otherwise by stamp, the acceptance instant against
`status.lastRetryRequestAt`), then the durable
record, so a withdrawal that lands before any controller observation cannot
revert the lineage either, and neither can a kubectl write observed by the
controller superseding an older acceptance. The lineage digest also binds
the occurrence via the higher write sequence among the last-accepted and
retained memories when either names the resolved ID, so re-accepting the
same ID, or restoring it after a later observation of another ID, yields a
different lineage.

**A four-state machine, durable before dispatch.** `state` is CRD-enum-closed to
`Requested`, `Requeued`, `Moot`, `Refused`. A fresh request that clears the core
eligibility rules persists `Requested` **before** any source call, so the intent
survives a crash before or during the call; a later reconcile replays the **same**
idempotency key `coderun/<ns>/<name>/<sha256(requestID)>[/<uid>]` — the opaque
request ID is folded into a hex digest so no operator-written character can alias
another request's key or collide with the UID segment — and the source replays its
committed transition: the committed **success**, so a request whose key committed
the requeue but lost its response settles `Requeued`. A `Moot` refusal asserts
something else — that the work already moved on through some *other* request or
path — and never covers this request's own committed key. One replacement attempt
ever launches per predecessor. A transient source failure proves nothing about the
requeue, so the `Requested` record stands unchanged and retries under the same key
on a bounded cadence, never the workqueue's growing backoff.

**Core refusals decided without the source.** Before any call: a non-retryable
phase (`not-retryable-phase`), a run that rode the automatic recovery channel
(`automatic-recovery-channel`, since its source already re-issues the work through
capacity recovery), and an active sibling run for the same qualified source work
(`active-owner-exists`, read through the uncached reader so a just-persisted
admission is never missed) settle `Refused` immediately. A retryable phase also
waits behind the run's own unsettled lifecycle report — requeueing the source's
work before the run has reported its ending would move source state out from under
an in-flight report — so the request defers, not refuses, until the report lands.
This is the same settled-report duty (`Published`, `Superseded`,
`PermanentRefusal`, or `NotRequired`) that gates reap, so a run parked behind a pending or
source-unsupported report defers retry exactly as it defers reap, staying parked
without a timer until the operator's existing lifecycle-report retry resolves it;
retry never advances past a report the run itself is not yet allowed to be reaped
behind.

**Requeue is a fenced source capability, never imitated.** The source must
implement a fenced requeue that carries the run's source receipt and the
idempotency key; the core never fakes a requeue with ordinary claim/release or
transition calls. An adapter without the capability is a permanent
`unsupported-source` refusal. An adapter-classified refusal settles `Moot` (the
work already moved on without this request's key) or `Refused`, and any reason
outside the closed vocabulary is normalized to `source-refused`, so a buggy adapter
cannot mint reasons. A key this request committed replays its committed success —
never a refusal — so the predecessor settles `Requeued`; `Moot` is reserved for
work that moved on through another path, and deliberately does not stand in for
this request's own committed requeue. The adapter's returned attempt identity is
likewise bounded: a value over the CRD's 256-code-point limit on
`status.retryRequest.attemptID` is dropped (settled without an identity) rather
than allowed to fail the settle write and wedge the record `Requested` — the
requeue has already committed.

**Materialization is discovery-driven, with one documented exception.** For a
queue-backed source a requeue makes the source re-offer a fresh attempt and
discovery materializes the successor; core only names it after the settled
predecessor. The manual source has no external lifecycle to re-enter — the
operator's act of creating the run *is* the source action — so its adapter
implements the requeue as a validated no-op that mints
`<workItemID>/retry/<requestID>` in its own namespace and marks the requeue
result as one no discovery pass will ever offer. On such a result the
reconciler creates the successor run itself, before writing the settled
`Requeued` record: the predecessor's namespace, its copied immutable work
fields (no source-issued assignment is fabricated for an attempt no source
re-issued), the minted identity as the successor's `workItemID`, and a name
derived from the fresh identity and the predecessor UID — the same deterministic
naming discovery uses, so a create replayed after a lost response collides on
exactly one successor through `Create` `AlreadyExists`. The settled event
carries the successor's name, and the successor carries no owner reference:
reaping the predecessor must never cascade onto the replacement. An adapter
that does not set the directive never has core materialize anything; discovery
stays the sole materializer for every queue-backed source.

**The fix-pr guard reads the world through the forge.** A fix-pr run's recorded
pull request is read through the forge read-pull-request capability, exactly as
the merge observation reads it — including its exact head-identity check. A
merged or closed recorded request is permanent for this predecessor and refuses
`upstream-closed`. An unreadable forge — missing capability or a failed read —
proves nothing, consumes nothing, and requeues rather than failing open into a
requeue. A run with no verifiable recorded pull-request identity — no number, or
no branch to check the head against — has no upstream to be closed and the guard
is not engaged; a read pull request whose head identity no longer matches the
recorded one is not the pull request this run produced, so neither a merge nor a
close on it is this run's outcome and the guard is likewise not engaged.

**One replacement, and the settled record is immutable.** A `Requeued` record ends
the predecessor's retry surface for good; a new annotation value over it is refused
`already-requeued` **in events only** — announced at most once per distinct value
via a metadata marker, never by rewriting the settled status record. A fresh value
over a settled `Refused`/`Moot` record replaces it, so an operator who fixed the
blocker can ask again. A delayed duplicate of a superseded request is not a fresh
confirmation: the action API's versioned lineage-bound precondition refuses it as
`stale-target` before any annotation write.

**Retry holds the reap gate.** A run carrying an outstanding `Requested` record is
not reap-eligible and deletion is held while it stands, because deletion would
drop the durable intent; the retention window itself never restarts and never
extends, so once the record settles the ordinary `Failed`/`NeedsHuman` window
and audit floor apply exactly as they stood — a window that already expired
makes the run reap-eligible again at the next pass. The gate is re-verified against the live object immediately
before the reaper issues its delete, and the delete carries UID/resourceVersion
preconditions, so an annotation that lands between the reconcile's read and the
delete request defeats the delete instead of dropping the intent — the conflicted
reconcile re-enters the dispatch on a snapshot that sees it and persists the
`Requested` record. The live check holds only intent the snapshot could not see:
an annotation the reconcile already carried was translated at the head of the
dispatch and a settled record never holds the reaper. Retry never changes the
phase, never deletes, and never touches
evidence: the predecessor stays exactly as terminalization left it, so the audit
trail is preserved across a retry.

**Observability.** The record mirrors a `RetryRequest` condition
(`Unknown`/Requested, `True`/Requeued, `True`/Moot, `False`/Refused, with the
bounded refusal reason in the message), one structured `run.retry` event carrying
`request_id`, `state`, and — when present — the reason and returned attempt
identity, and one counter `courier_coderun_retry_requests_total{lane,mode,result}`
whose `result` label is the closed set `requested|requeued|moot|refused` — never
the refusal reason, which rides only the event.

**What it cannot do.** Retry re-runs source work; it does not merge, reopen a
closed upstream, alter run policy, or bypass active ownership or the automatic
recovery channel. The coordinator keeps no merge capability, and this path adds
none.

## State and checkpointing

**Git is the durable floor. The checkpoint stores only what the world can't tell
you.** Everything the world already knows is re-read fresh on resume, and the
world wins on conflict.

- **Checkpoint (CR status, kilobytes):** only the plan and ordered completed
  briefs with their compact handoffs (`id`, summary, commit). PR/phase state,
  branch, and last-pushed commit belong to ordinary run status and are recovered
  or verified from the external world where applicable; they are not checkpoint
  fields. A brief is recorded as completed only once its work is published: a
  commit that exists only in a control pod's local tree is not world state, and
  a checkpoint that presented it as completed would tell a resumed coordinator
  to skip work the world never received. Compact handoffs keep this well under
  etcd's ~1.5 MB object limit. The current `Checkpoint` type and trusted status
  contract are detailed in [HARNESS.md](./HARNESS.md).

  A capacity-parked resume carries a validated checkpoint into a fresh model
  session through the goal contract and `COURIER_RESUME_CHECKPOINT_JSON`. Trusted
  control seeds the completed briefs and consumed budget, so the new session
  cannot re-use a completed brief ID or reset its budget. Provider park wait
  time does not count against the wall clock. A checkpoint never claims that
  uncommitted workspace bytes were captured. Only `empty` or `pushed` trusted
  workspace-safety evidence makes it eligible for parking.
- **Re-read on resume (the world):** git branch and commits, PR state, CI status,
  source/dispatch state. Never checkpointed; always looked up.
- **Workspace: ephemeral `emptyDir`,** rebuilt from git on every start. Nothing
  durable lives on disk, so there is no workspace PVC to sprawl.

**Model-surface provenance (`status.modelSurface`).** Every native run that
reaches model execution persists one canonical, versioned digest of the
model-visible contract its control incarnation assembled — schema version,
digest, incarnation fence, and time — through the broker's trusted status
path. The persist-before-use contract is dispatch evidence's: the digest is
computed from the production assembly — the same tool builders and role
bindings the sessions declare through, one assembly source, no second
surface description — and durably persisted in the pre-model startup phase,
after the run's skill view loads and before the capability gate probes
anything (#730 review), so no model request, the gate's model probes
included, exists without the durable surface identity that explains it, and
a run whose provenance never landed issues zero model requests. The record
is set-once per incarnation: an identical rewrite is idempotent, a different
digest is refused, and a replacement incarnation records its own. What the
digest covers, proves, and does not prove is detailed in
[HARNESS.md](./HARNESS.md) §5.

A mechanical-CI repair resume is the same discipline in its smallest form. What
survives is the durable checkpoint — the plan and the completed briefs — plus
the bounded failed-check evidence the operator recorded, and the git and forge
world is re-read fresh. The pod's transcript does not survive the pod, so the
resumed coordinator is a new model session that receives the repair contract in
its goal, and the workspace is re-seeded from the run branch, so the git state
is fresh as well. A repair resume is not a resumed conversation, and no part of
the design may imply one.

### Uncommitted failure work

The shipped bootstrap keeps its termination handoff in a separate runtime
`emptyDir` and provides the per-run scratch mount outside the checkout with
narrowly permitted OpenCode access: temp environment and framing, and
narrowly verified permissions for the pinned OpenCode runtime and delegates
(#114, shipped). Scratch is disposable, not a checkpoint.

A terminal `NeedsHuman` or `Failed` run may still have uncommitted edits in its
checkout. Those edits are **not durable** in the workspace itself: when the pod
is removed, the emptyDir and its dirty work disappear. Logs and status are not
a recoverable patch. The evidence mechanism below (#115) makes that state
recoverable within bounded limits; do not push incomplete work, persist raw
diffs in logs or CR status, or treat a fresh retry (#97) as recovery of the old
checkout.

### Failure evidence for dirty runs

Committed, remote-held work is in the world and is never duplicated.
Unrecoverable state — uncommitted edits, local commits the remote run branch
does not hold — is what evidence preserves, in bounded form. The division of labor
is the design: **the executor captures** (only it has the git context and the
timing), **the operator persists** (the legacy pod is explicitly insecure, so
anything it can write must be narrowly scoped). The pod gains no Kubernetes
identity and no new credential scope: the executor POSTs a bounded bundle to an
operator-hosted intake listener, authenticated by a stateless per-incarnation
token valid only for that incarnation's evidence slot. Retrieval and
application are human actions. This is bootstrap-scoped; the native harness
(#123+) may replace both capture and storage.

The invariants the mechanism must hold:

1. Evidence is operator-owned durable data in the run's namespace, GC'd with
   the run; it never appears in logs, stdout, CR status content, git, or the
   forge.
2. The coordinator pod gains no Kubernetes identity and no credential scope
   beyond a token that can write only its own incarnation's slot, to a
   listener with no read path.
3. Nothing matching the scan is ever persisted, per entry, by one symmetric
   rule at both trust levels; a withheld entry exists only in the manifest,
   never in the stored tar; structural violations are rejected wholesale
   against bounds the intake enforces itself.
4. Unscannable (binary) and over-limit content is never stored; it is named in
   the manifest as present-but-not-preserved, and a manifest alone is never
   claimed to be a recoverable patch.
5. Capture is best-effort and bounded; it never changes an ending's phase,
   exit code, or lifecycle report, and never delays termination beyond its
   20-second operation deadline plus the bounded child-kill waits — the
   cancellation path's 10-second wait for the model's process group and the
   capped git reads' 2-second `WaitDelay` — inside the 45-second grace.
6. Evidence is per-incarnation and slot names are intake-derived; no capture
   — gated, clean, or stolen-token — can destroy another incarnation's
   evidence.
7. Retrieval and application are human actions; no run or retry ever adopts,
   publishes, or implies publication of evidence.
8. Evidence exists only for states the world cannot recover; remote-held work
   is never duplicated, and stored evidence is deleted when the world proves
   the work landed (AwaitingReview, Done).

**Capture moments** (`internal/evidence`, `cmd/courier-executor/main.go`).
Every moment is gated on the verified worktree showing unrecoverable state —
uncommitted changes, local commits the **remote** run branch does not hold
(checked with one bounded fetch-and-compare, since the world is the remote, not
the local ref — a commit pushed nowhere is as unrecoverable as an uncommitted
edit), or a failed world read that leaves the state unknown.
A clean or fully-pushed worktree never captures, from any incarnation: a
relaunched pod starts from a fresh clone, finds nothing unrecoverable, and
cannot overwrite the previous incarnation's evidence with an empty bundle.

1. **Continuation-point inspections.** The #170 loop inspects the world at
   every successful child exit; the crash-continuation branch gains the same
   inspection and capture before either resuming or terminalizing, so a run
   that crashes dirty is not uncovered.
2. **Terminal classification.** `Failed`/`NeedsHuman` endings capture before
   exiting. The classification label itself never decides — the gate's remote
   check does. Endings classified `Verifying` therefore capture nothing when
   the remote run branch holds the commits (the ordinary case), and capture
   when they are confirmed only locally, with the operator deleting that
   evidence at AwaitingReview/Done if the world then confirms the PR.
   Ordering is by construction: the capture and its synchronous persist
   complete before the executor exits, and the operator writes `Verifying`
   only after observing the container exited — so the phase gate can never
   reject a locally-confirmed `Verifying`-classified capture. Untracked
   residue alongside
   remote-confirmed committed work is the known #93
   classification, accepted as lost-with-the-pod.
3. **Cancellation.** On pod deletion (liveness reap/relaunch) the executor
   traps SIGTERM **by cancelling the run context only** — never by capturing
   in a signal-handler goroutine, which `os.Exit` would race. The context
   cancellation kills the model child's whole process group — new behavior the
   executor must add deliberately (`SysProcAttr` with `Setpgid` at child
   start, process-group signal on cancellation): today's
   `exec.CommandContext` kills only the direct child, which would leave
   grandchildren writing into the snapshot. `process.Run`
   returns into the existing crash/terminal code paths, and those call sites —
   the one capture family — check the gate and capture within the termination
   grace period. Git lock contention or read failure degrades to the manifest
   alone. SIGKILL, OOM, and node loss defeat this; the relaunch proceeds
   regardless of the capture's outcome.

Capture runs under a 20-second bounded operation deadline (an operation bound,
not a run wall-clock — the same kind of bound as the 30s MCP preflight); over
deadline the bundle degrades to the manifest alone. The pod sets
`terminationGracePeriodSeconds: 45` when capture is enabled, sized to fit the
deadline plus the child-kill wait plus exit margin. The reads that back the
bundle are bounded by that same deadline, not by how long a git child keeps
its pipes: a grandchild outliving git (`git-remote-*`, askpass) adds at most
the capped read's 2-second child-kill wait inside the grace. Delivery allows
at most two attempts inside the deadline, then stops — no cross-reconcile
retry, no requeue; loss is recorded in a redacted `evidence.capture` event. A
capture the deadline itself aborts earns one fresh five-second manifest-only
delivery window inside the grace (2026-10-09 decision); a stalled intake does
not. Capture never changes a phase, exit code, or lifecycle report.

**Bundle, bounds, manifest.** One gzip'd tar plus a JSON manifest; the manifest
is always present, content is best-effort within constants (these bound storage
and untrusted input, not model behavior): total uncompressed ≤ 512 KiB, per
file ≤ 64 KiB, ≤ 256 content entries, ≤ 2,000 manifest entries with a 128 KiB
manifest budget. When the entry list does not fit the budget — a worktree full
of untracked build artifacts hits this easily — entries beyond it collapse into
one synthetic `omitted-manifest-budget` entry; `totals` remain authoritative,
so overflow is visible instead of a structural reject. *Text* means no NUL byte
in the first 8 KiB and valid UTF-8.
Tracked modified/staged/deleted and untracked files are included when text,
under the caps, and scanned clean; deletions are recorded as deletions (their
content stays recoverable from git history). Over-limit files and **binary
files** are metadata-only — unscannable content cannot be proven secret-free,
so it is never stored (fail closed); the manifest marks them
present-but-not-preserved, and a manifest alone is never claimed to be a
recoverable patch. Symlinks are never stored as tar members —
the manifest records the path and link target (never followed, escaping
targets flagged), so extraction can never create links. Local-only commits
ride along as `git
format-patch` output (non-binary stubbing; messages scanned like content) under
the same caps. The manifest is a normative cross-component contract: run
identity (name, namespace, run UID, pod UID), workspace identity (base repo,
head repo for fork fix-pr, branch, start SHA, head SHA), capture time, trigger
(`continuation | crash | terminal | cancellation`), per-entry
class/disposition, and totals. The `evidence.capture` event carries totals and
outcome only — never paths or content.

**Secret policy — fail closed, per entry, symmetric.** One rule at both trust
levels, over every string and content the bundle carries (file content, commit
messages, patch text, manifest paths, symlink targets): the scan uses the run's
registered credentials plus the log redactor's defensive pattern table, and a
match **withholds the entry** — and a withheld entry exists only in the
manifest: **the tar contains admitted entries only**. The executor builds the
tar after scanning; when the intake's re-scan finds something the untrusted
executor scan missed, the intake rebuilds the bundle (decompress, drop the
entries, recompute, recompress) rather than persisting the POST verbatim — the
persisted manifest and its totals are intake-authored. A matching
metadata-only string (a path or symlink target that itself matches) is
substituted with `[REDACTED]` in the manifest, since metadata is not evidence
and substitution corrupts nothing. Content is never redacted in place:
substitution would corrupt the evidence and imply a sanitization guarantee the
pattern table cannot make. Structural violations are the whole-request
rejects: body or decompressed stream over the caps, entry count over the cap,
absolute or `..` tar entry paths (tar-slip), truncated or unparsable
tar/manifest, or manifest totals disagreeing with the entries under the
overflow rule above.

The intake's credential set comes from the pod builder, not from hope: kubelet,
not the operator, resolves the run's credential env, so one shared pod-builder
function produces the `(env name, SecretKeyRef)` pairs for the per-key
credential refs — the single source of truth for what the executor receives
and what the intake re-scans against. The executor environment Secret arrives
by a different route — `envFrom`, which maps each Secret key 1:1 to an env
name the builder never enumerates — so the intake adds that Secret's keys
directly, under the same shape rule. The
intake resolves those refs at persist time and registers the values whose env
names are secret-shaped (the shape rule tests env names, never Secret keys, so
a custom `--git-token-key` is not silently skipped; over-registering a
harmless value only costs a substitution). The git username is not
secret-shaped and is unregistered on both sides. The **presented bearer
token itself is registered as `COURIER_EVIDENCE_TOKEN`** so a sender that
smuggles its own valid capture credential into the bundle has it withheld
the same way any other credential would: the per-incarnation capability
that authenticated the POST cannot be persisted in the body it
authenticated. A referenced Secret that
the builder actually injects and that is missing or unreadable at scan time fails
the persist (what cannot be verified is not stored). Residual: credentials
delivered outside those Secrets (image-baked env, tokens embedded in MCP URLs)
are invisible to the intake and covered only by the executor's own untrusted
scan; a credential Secret deleted mid-run makes every persist fail while the
executor keeps working with its cached env.

The re-scan covers every string the bundle carries. Per-entry `Path`,
`StoredPath`, and `LinkTarget` are redacted in place — a matching
storedPath drops the tar member, a matching Path or LinkTarget becomes
`[REDACTED]`, and the totals move in lockstep. Manifest metadata that
the executor controls but the persisted manifest must preserve
(`Workspace.*`, `Trigger`, `Run.PodUID`, `Entry.CommitSHA`) is checked
as a whole-request reject: redacting a branch or a SHA would mutate the
recorded repository state and imply a sanitization guarantee the
artifact cannot keep, so a credential in any of those fields fails the
POST with no Secret written.

**Transport** (`cmd/main.go`). The operator process serves a small write-only
intake listener (own bind address, empty disables; chart renders a ClusterIP
Service, optionally ingress-restricted to coordinator pods). HTTP with a bearer
token follows the in-cluster transport convention settled by #120's
dependency-cache design: plain HTTP, network-boundary + token authentication,
no CA in clients. The executor's delivery request shape is settled by #198: a
POST of `multipart/form-data` carrying a file part named `manifest` (the
canonical manifest JSON) and, only when the capture admitted content, a file
part named `archive` (the gzip'd tar); the intake dispatches on part name,
never on the parts' stamped Content-Type. Validation is stateless and the persist idempotent, and the
listener runnable declares `NeedLeaderElection() → false`, so with leader
election every replica serves — without that, standbys would refuse POSTs the
Service load-balances onto them and exhaust the executor's two-attempt budget.
The per-run, per-incarnation token is `base64(nonce ‖ HMAC-SHA256(key,
namespace/name/run-UID/hex(nonce)))` (here `hex` is lowercase hex of the nonce;
the token carries the raw nonce bytes ahead of the MAC, and the Secret slot name
comes from the first 8 hex characters): the launcher generates the nonce at pod
build (the pod UID is not assigned yet, so it cannot be the binding), injects token
and nonce as env (the token's name ends in `TOKEN`, so the executor's
name-shape redactor registration covers it), and the intake validates with
`hmac.Equal` after recomputing the HMAC from an **uncached** live read of the
run (the same uncached-read discipline HARNESS.md §6 applies to destructive
liveness decisions, adopted here because a persist is hard to take back). The
**CoderRun UID is not in the sender's reach** — the downward API cannot
expose it — so the executor sets `manifest.Run.RunUID = ""` and the
bearer HMAC is the run's identity. The intake accepts the empty sender
UID, stamps the live run's UID into the intake-authored persisted
manifest, and rejects a non-empty sender UID that does not match the
live run as a forged identity. The
phase gate is
an allowlist over **non-resolved versus resolved**: the intake accepts
`Pending`, `Claimed`, `Running`, `Failed`, `NeedsHuman`, and
`BlockedExternal`, and rejects `Verifying`, `AwaitingReview`, and `Done`. The
admitted set is broad because
the operator moves runs around a dying pod: an ordinary liveness reap deletes
the pod and writes `Claimed` in the same reconcile (and a failed relaunch can
reach `Pending`) while the previous pod's SIGTERM grace capture is still in
flight, and a crashloop-ceiling reap writes `NeedsHuman` the same way —
betting on read ordering would defeat the grace capture, which is the only
coverage for a wedged pod's work. The rejected phases are resolved ones:
`AwaitingReview` and `Done` are world-proven, and a `Verifying` pod has
exited with its capture window closed. A recreated same-name run's new UID
rejects old
tokens; a deleted run fails the live read. A stolen token can write only its
own incarnation's slot — strictly narrower than the git push credential the
legacy pod already holds. Persist is synchronous: a 2xx response means the
Secret write has landed.

The intake re-reads the run uncached immediately before the persist: a
run that moved to `AwaitingReview` or `Done` (or was deleted) since the
initial authentication read has its deletion pending, and a Secret
written now would briefly resurrect evidence the operator has already
proven landed. A phase change or a UID change in that window fails the
persist; the world is the source of truth at the moment of write.

**Storage** (intake persist path). The **intake derives the slot identity from
the validated token** — the nonce in the token names the incarnation's Secret,
so a compromised executor cannot address another incarnation's slot by
guessing its name. The Secret is `courier-evidence-<run>-<nonce8>` (name
truncated and hash-suffixed exactly like `podName` when long), labeled
`courier.misospace.dev/evidence: <run>`, owner-referenced to the CoderRun. The
manifest's real pod UID (downward API) is carried for human correlation, and a
manifest whose run name/namespace disagrees with the validated token is
rejected; the run UID is stamped from the live read because the sender
cannot supply it. Per-incarnation keying is a correctness decision:
cross-incarnation overwrites are structurally impossible — a relaunched clean
clone captures nothing (the gate), and even a stolen token cannot address a
previous incarnation's slot — the delete-recreate GC-lag race disappears, and
each Secret stays well under the 1 MiB API limit; the bound is `maxRestarts +
1` Secrets per run. Retention: the owner reference
deletes evidence with the run (Done reaping, operator deletion, #97
delete-as-retry) — no sweeper, no separate clock, zero standing footprint; the
operator additionally deletes a run's evidence Secrets when the run reaches
**AwaitingReview or Done** — the states where the operator's own world
observation has proven the work landed (Invariant 8). A `Verifying` run that
falls to `NeedsHuman` keeps its evidence: its world proof never arrived.
The pre-persist uncached re-read covers the brief window between
authentication and write: a run that moved to `AwaitingReview` or `Done`
in that window has its evidence already cleaned, and the re-read refuses
to write a Secret for a phase the operator has world-proven as resolved.
Access control is namespace RBAC: the operator gains
`create/get/list/patch/delete` on `secrets` through a namespaced
Role/RoleBinding rendered by the chart — deliberately not added to the
generated operator ClusterRole, whose ClusterRoleBinding would widen the
evidence verbs cluster-wide and attach them to installs that keep evidence
disabled. The residual: the generated ClusterRole already
carries `create/delete/get/list/update` on `secrets` cluster-wide for the secure-mode
launcher, so against a shipped install the namespaced evidence grant's marginal
verb is `patch`, which the intake uses to supersede a slot it already wrote
(`list` is required by the condition derivation and the AwaitingReview/Done
cleanup; both use uncached API-reader lists) — see Security and boundaries.
Encryption at rest is the deployment's cluster
configuration; Courier recommends enabling it. Status carries one condition,
`EvidenceCaptured`, derived by the reconcile loop from the world through an
**uncached** list (terminal runs rarely reconcile again, so a cached informer
read could race its own lag and leave the condition absent forever): any
evidence Secret → `True/Captured`; no Secret → no condition. The condition is
informational — a grace capture can land after the terminal reconcile, so
absence is never proof of absence, and retrieval is always by label, never
condition-driven. The conditions array is operator-owned and patched
wholesale, so the intake handler never writes it. No condition ever changes a
phase, exit, or lifecycle report.

**Recovery.** The operator lists a run's evidence Secrets by label, reads the
manifest, extracts to a scratch directory outside any checkout with
traversal-safe tooling, reviews the content, and applies chosen files onto a
branch of a fresh checkout through normal human review. Evidence is
model-authored untrusted data: read it before applying it, never execute it,
never let a tool apply it unattended. Retrieve before deleting the run —
deletion is the moment evidence dies with it. No run, retry, or automation
ever adopts, publishes, or implies publication of evidence (#97: a retry is a
fresh attempt, never a restoration of the old checkout; old run history stays
distinct from new attempts).

**Failure and race semantics.** A graceful `Failed`/`NeedsHuman` ending with
unrecoverable state captures and persists before exit. A crash stores the last
inspection's bundle; work after it is lost with the pod. A wedged pod's
SIGTERM capture races nothing (the child's process group is terminated first)
and never delays the relaunch. A relaunched clean worktree captures nothing. A
crashloop-ceiling reap writes `NeedsHuman` before the grace capture runs, and
the intake's phase allowlist admits it — that capture is the only coverage for
a wedged pod's work. OOM, SIGKILL, and node
loss capture nothing — the standing residual. Intake unreachability,
deadline misses, and structural rejects are bounded, evented, and never alter
the ending; executor-side per-entry withholds persist the rest of the bundle;
intake-side withholds do the same at persist (the intake rebuilds the bundle).
The newest capture per incarnation is stored; superseded bundles are replaced,
and a failed replacement leaves the older bundle in place. An operator restart
may lose one
in-flight POST; the bounded retry may cover it, otherwise the loss is
documented. A run deleted mid-POST rejects the POST harmlessly. Same-name
recreation gets new UIDs and fresh nonces while the old Secret is GC'd
asynchronously — harmless because slot names are nonce-derived and unique. A
run reaching
AwaitingReview or Done after a continuation capture has its evidence deleted;
the world holds the work, and a `Verifying` run that falls to `NeedsHuman`
keeps it (a capture validated while `Running` but persisted after that
deletion can briefly resurrect a Secret — stated race, bounded by the run's
own GC).

**Rejected alternatives.** Raw diffs in logs/stdout: redaction is not content
safety and logs hold partial fragments — precisely what failed in #109.
Patches in CR status or the termination message: kilobyte bounds, etcd
pressure, secrets-in-status, forbidden on its face. Automatic push to the
forge (quarantine refs, an evidence repo): world-visible evidence, hard to
expire (git GC, forks, caches), unsafe by default, a violation of the broker
publication policy's pinned destinations and of world-truth (#134: off-branch
refs are the confusion to avoid) — and in legacy mode the model holds the push
credential and could spoof evidence. Per-run PVC: the storage sprawl this
design rejected for checkpoints, provisioner-dependent, heavier GC, no
security gain. Executor-written Secrets: requires API identity in a
model-controlled pod — a strict regression against removing identity from
coordinator pods, and a model-controlled Secret-creation channel is an
exfiltration primitive. Operator-side pull (exec/`kubectl cp`): impossible for
the graceful ending — the #109 class — where the container has exited and no
exec path exists; a standing `pods/exec` grant buys nothing but surface.
Transcript/session recovery: OpenCode sessions are in-pod conversational
state, not worktree evidence. Rejecting preservation entirely remains the
named fallback for deployments that cannot accept the Secret-authority
expansion; #109 shows the graceful-dirty class is real and recurring, so the
mechanism above is the default.

**Residual risks.** Hard kills and node loss lose work since the last
inspection. Novel pattern-unmatched secrets can pass both scans, as can
credentials split across fields or base64/URL-encoded in content, and weak or
short registered values inflate the `withheld` counts (deployment hygiene is
the mitigation) — the same residual family as log redaction, with higher
stakes because storage persists. In legacy
mode the model can read the evidence token and nonce and tamper with its own
worktree before capture; the token's blast radius is its own incarnation's
slot, evidence was never tamper-proof, and integrity rests on human review.
Evidence content is
stored inert and applied only by reviewed human action. Untracked residue
alongside remote-confirmed committed work (the #93 class) is what a
`Verifying` ending leaves uncaptured — the remote check, not the label, draws
that line — and it dies with the pod.

**Decomposition.** Implementation is split into bounded, dependency-ordered,
file-scoped issues, none scheduled `status/ready` until this design lands:
capture core (#197), executor triggers (#198), pod wiring (#199), intake +
persistence + RBAC (#200), operator runbook (#201), and an envtest end-to-end
(#202). The issue's required test classes
map as: secret-bearing diffs → capture core, intake, envtest;
oversized/binary/untracked → capture core, executor triggers; abrupt pod loss →
executor triggers, envtest; duplicate capture → executor triggers;
cleanup/expiry → intake, envtest; retrieval/application → runbook, envtest.

### Terminal runtime diagnostics

A terminal phase and exit code alone cannot distinguish an executor crash, a
model transport error, continuation exhaustion, a verifier rejection, or a
Kubernetes/container failure. The operator therefore captures a bounded,
redacted `status.terminalDiagnostic` on the run **before pod cleanup**, so the
cause survives pod deletion and controller restart; #198/#200 dirty-worktree
evidence is a separate bundle pipeline and is not a substitute.

The executor emits a machine-readable `category` in its `COURIER_TERMINATION`
handoff; the operator classifies from the strongest available evidence and
never invents a cause. A concrete executor category wins; otherwise
causal Kubernetes/container failure evidence (`OOMKilled`,
`ContainerStatusUnknown`, authoritative eviction, scheduling, or node-loss
reasons; a `PodFailed` with no recorded terminated state and no valid handoff;
or a missing pod); otherwise a declared
`needs_decision`/`blocked_external`/`escalated`;
otherwise a non-zero exit with no valid handoff is `executor-crash`; otherwise
`unknown`. Display allowlists for kubelet/pod reasons are broader than this
evidence predicate: `Error` and `Completed` are safe to retain for inspection,
but do not alone establish infrastructure failure; pod reason `Shutdown` is
display-only as well. Missing or
ambiguous evidence is `unknown`. Categories: `executor-crash`,
`model-transport-error`, `continuation-exhaustion`, `verifier-rejection`,
`kubernetes-failure`, `needs-decision`, `blocked-external`, `escalated`,
`capacity-exhaustion`, `provider-unavailable`, `forge-unavailable`, `unknown`.

Several endings share the recoverable capacity channel, and each names the
cause it can actually evidence, so the durable diagnostic points at the
dependency that failed instead of at whichever one shares the channel. A
confirmed structured exhaustion is `capacity-exhaustion`. A model provider
that never served an attempt — no session id was ever produced — is
`provider-unavailable`. A model/agent child process that kept exiting
non-zero until its repair budget was spent is `model-transport-error` — a
local execution-process failure, never a provider outage. A forge read
that could not complete on a transient availability condition — a rate
limit, a server error, or a transport failure — is `forge-unavailable`:
the world was never observed, so the run ends as a `blocked_external`
declaration on the recovery channel, never as a `verifier-rejection`,
which stays reserved for worlds the observation actually read and found
contradictory. The git-side remote-publication read behind the same
observation carries that classification itself, decided by evidence and
never by a text match on git's stderr. The transient-availability marker
belongs to that remote read alone: a failed local workspace read is
evidence about this machine and never classifies as forge unavailability,
so no run ends `forge-unavailable` for a git failure that never left the
pod. A remote read cut short before git answered — the git process killed
by its deadline, its cancellation, or a signal — never observed the
remote, which is transport evidence on its own. A remote read that ran and
failed is classified by probing the remote's endpoint directly (an HTTP
availability request to the smart-HTTP endpoint for http(s) remotes, a
minimal ssh/git handshake for ssh and git:// remotes — the server's own
identification banner for ssh, where the server speaks first, and a probe
request plus the daemon's answer for git://, where the client speaks
first), where the probe's own answer is the evidence: an endpoint that
cannot be reached, closes, resets, or stalls past the probe's own bound,
or answers 429 or 5xx, is transient availability; an endpoint that answers
leaves git's own verdict standing; a probe the caller's own cancellation
or deadline cut short yields no evidence at all, so git's own verdict
stands there too; and a remote with no probeable network endpoint stays a
fail-closed
`verifier-rejection`. For ssh remotes the probe dials the endpoint git
itself would dial: the effective host and port ssh selects for the
destination after applying the user's ssh configuration, resolved through
`ssh -G` and never guessed from the URL alone. The resolution runs through
the ssh command git itself would invoke — the binary and leading arguments
`GIT_SSH_COMMAND` names, then `core.sshCommand`, then the bare path
`GIT_SSH` names, then plain `ssh`, in git's own order of precedence — and
a command line relying on shell features the probe cannot faithfully
emulate (command substitution, expansion, control operators, a command
separator) resolves nothing, so the probe can only ever reduce evidence,
never misdirect it. An ssh remote whose effective endpoint cannot be
resolved — no ssh binary, a configuration ssh rejects, an unemulatable
`GIT_SSH_COMMAND`, an effective connection routed through a proxy or jump
host a direct dial would never traverse — yields no evidence, so a
completed git verdict is never flipped by a probe of an endpoint ssh would
never connect to. The runtime images that perform remote git reads ship an
ssh client (`openssh-client` in the coordinator image contract), so
ssh-remote availability evidence is produced in production; an image
without `ssh` still fails closed the same way. Only the exact
pairing — a declared `blocked_external`
outcome carried by a validated termination handoff whose category is
`forge-unavailable` — opens the workspace-safety evidence gate; a
task-shaped `blocked_external` with any other category opens nothing and
never enters capacity recovery. A failed read never publishes a `Verifying`
success and never claims the pull request is missing. The launch-time adoption
and fix-pr head guards read the run branch through this same git-side
`RemoteBranchExists` and consume the classification identically (#580): a read
that could not complete on a transient availability condition — before the
workspace was even prepared — ends the run on this same `blocked_external` /
`forge-unavailable` recovery channel with the executor's workspace snapshot,
never the `executor-crash` those guards give a read that reached the forge and
returned its own verdict. Their fail-closed (non-transient) ending stays
`executor-crash` rather than the observation's `verifier-rejection`, because no
handoff is ever in flight at launch.

The diagnostic carries the observed exit code, the executor-declared outcome
kind when any, an **operator-derived** short reason (a category label, the
kubelet's allowlisted `Terminated.Reason` and pod `Status.Reason`, and a
fixed override for the wedge-reap and pod-loss ceiling paths — never the
executor model text, and the kubelet/apiserver text is constrained to a
small allowlist of values the runtime itself writes), and the coordinator
container's identity and termination metadata (`podName`, `podUID`,
`containerID`, `image`, `nodeName`, `restartCount`, `terminationReason`)
for kubectl-describe-equivalent inspection after the pod is gone. The
reason is re-bounded to 1024 bytes and re-redacted through the defensive
credential table as a defense-in-depth pass on the operator-derived string,
and the `container.terminationReason` field is hard-capped at 128 bytes
(the CRD's `+kubebuilder:validation:MaxLength=128`) with the same
allowlist, so an overlong kubelet value cannot cause the API server to
reject the terminal status patch and block terminalization. The executor
model text never reaches the field by construction: a model's
`needs-decision` question, a `blocked-external` missing description, a
verifier fail-reason, or a bootstrap error string cannot land on the
durable status, because no path from the executor's `termination.Reason`
to the diagnostic's reason exists. User-facing explanations live on the
source issue/PR comment posted by the executor's terminal handler.
Capture is best-effort and set-once: the terminal transition captures when
the pod is present; the pod-loss/restart ceiling captures
`kubernetes-failure` with no fabricated container details when it is not. A
later reconcile never clears an already-captured diagnostic, and capture
never changes a phase, exit, retry, or source report. Operator workflow is
in [docs/terminal-diagnostics.md](./docs/terminal-diagnostics.md).

**Settlement.** The diagnostic also decides the disposition that the source
receives. An operational failure ends the run as **Failed** and settles as the
source-neutral `failed` result. Examples are an executor crash, a model
transport error, a no-progress exhaustion, and an infrastructure or workload
failure. The source state stays `in-progress`. The work item is not parked for
a human. The source's own attempt policy applies to it. A retained run still
holds its work identity against a re-offer of the same identity, so a fresh
attempt needs a fresh identity, a newer queue generation, or the end of the
retention window.

A genuine human decision keeps the `blocked` result, the `needs-human` state,
and Dispatch's `BLOCKED` queue mark. Examples are a `needs_decision`
declaration and an operator park such as the crashloop ceiling.

The failed report carries the diagnostic's category and its bounded, redacted
reason. The source can tell the two dispositions apart without parsing prose.
The executor's freeform text is never an input. The Dispatch task report has
no dedicated diagnostic field, so the category rides in the report's existing
`error` text. No new wire outcome or field is invented for it. An older
Dispatch accepts the same report unchanged.

### Model-provider availability and allowance exhaustion

Provider allowance exhaustion (for example an HTTP 429 carrying a verified
plan-limit code) is a **recoverable resource-availability condition**, not a
code failure, a human decision, or a claim of no progress. The native harness
classifies it at its only structured model boundary — the LiteLLM-compatible
gateway — and routes it to a `blocked_external` ending so the work waits for
capacity and the source re-offers it, rather than burning retries, failing the
attempt, or parking it for a human. This section settles the behavior; the
first implementation covers the native gateway path, and the remaining scope
is named at the end.

**Classification.** `ClassifyProviderError` reads at most a bounded prefix of a
provider error body and the standard `Retry-After` header and returns a fixed
`ProviderAvailability`: `allowance-exhausted`, `transient-rate-limit`,
`authentication-failed`, `request-rejected`, `context-exhausted`,
`provider-unavailable`, or `unknown`. A 429 alone is **not** exhaustion: only a
structured signal (a provider error `code`/`type` on the configured allowlist,
or HTTP 402) confirms it. Unrecognized failures stay `unknown` and are never
folded into a known class. The classifier retains only the fixed class and, at
most, a short allowlisted code; the provider body, message, and any credential
it might quote are never retained or surfaced.

**Retry policy.** Transport failures, 5xx, and request timeouts remain
retryable in-process (bounded by the existing stream-retry budget). A rate
limit (429) is retried in-process only when the provider supplied an
authoritative `Retry-After` hint within the in-process bound (5s): the hint is
waited out, not burst-past. An unhinted 429 gets no in-process retries — a
sub-second multi-request burst is hostile to provider rate-limit recovery —
and a confirmed exhaustion, an auth rejection, a context-limit rejection, and
a request rejection are not retried in-process either. A retryable failure
whose authoritative `Retry-After` exceeds the in-process bound is likewise not
spun on: the run ends recoverable and the source re-offers it. The harness
never invents a reset time; an absent or unparseable hint is reported as
unknown, not guessed.

**Recovery ending.** A **deferred** failure — a confirmed exhaustion, or a
transient rate limit (unhinted, hinted beyond the in-process bound, or
persistent through the retries a short hint allowed) — ends the
run as `blocked_external`. A confirmed exhaustion whose provider supplied an
authoritative `Retry-After` also carries that hint through the capacity
outcome to the lane cooldown, which honors the provider's reset instead of
its default window (#866); a transient rate limit never carries it. The operator already maps exit 2 plus the
`blocked_external` outcome to `PhaseBlockedExternal`, which reports the
source-neutral `blocked-external` lifecycle result (Dispatch `waiting-external`
plus the generation-fenced `WAITING_EXTERNAL` mark); that path is recoverable,
does not park the item for a human, does not erase failed attempts, and keeps
the item re-offerable. A provider outage (5xx) that exhausts its in-process
retries stays an infrastructure failure for the operator's relaunch path, and a
genuine task blocker is unchanged.

**Scoping and fallback.** Classification is per role-bound model binding: an
exhausted coordinator binding fails the gate for that run without disabling
unrelated lanes, profiles, or bindings. At startup the capability probe carries
the classification, and a required model-binding gate failure that is a
confirmed exhaustion declares `blocked_external` instead of `NeedsHuman`.
Courier adds no automatic fallback, no silent model switch, and no paid
capacity: a compatible fallback is a future, explicitly configured behavior.

**Configuration and diagnostics.** The default exhaustion signals are
provider-neutral, OpenAI-compatible tokens. A deployment extends them (never
replaces them) with `COURIER_MODEL_EXHAUSTION_CODES` and
`COURIER_MODEL_EXHAUSTION_TYPES` (comma-separated); Courier core hard-codes no
provider policy. Diagnostics expose the fixed class and the allowlisted code
only — never the response body, credentials, or an unbounded string as a label.

**Wire transports.** The lane declares its model wire format — the
OpenAI-compatible surface or the native Anthropic Messages surface — and both
normalize into the same trusted event vocabulary behind one `ModelTransport`
boundary (#716). LiteLLM's OpenAI translation is not semantics-preserving for
provider-native reasoning, so a model whose thinking survives only its own
protocol is served by its own transport, with thinking blocks carried as
opaque provider continuation data and never flattened into assistant text.
A role binding is Courier's `provider/model` pair, and the provider half is
client-side routing: it names the provider the caller resolves the model
through, exactly as the OpenCode transport resolves it locally, and is never
gateway-visible. Both native transports therefore send the model half on the
wire and read the model-metadata entry for the gateway-visible id, falling
back to the binding's own spelling only when the gateway lists no such entry,
so a gateway that lists bare model names serves a prefixed binding; the
binding identity in telemetry, capability names, and the run's pinned model
surface stays the configured pair. When the gateway lists several rows for one
spelling, the verified limit is the smallest positive limit across the rows of
the deciding spelling (the gateway-visible id, or the binding's own spelling as
fallback), independent of the gateway's listing order, and a row in that set
without a positive limit fails the read closed. A gateway status failure names
the gateway-visible id the request carried, so a rejected startup probe reports
which id was refused rather than only that authorization failed. The
harness-owned default client behind both transports carries a first-byte
stall bound (#754): a gateway that accepts the connection and never produces a
response header fails the turn as a transport error instead of holding the run
until termination — a transport resource bound that never caps model
generation, and one a deployment-supplied client replaces wholesale.

**Unknowns and remaining scope.** The legacy OpenCode executor delegates model
calls to an external binary and has no structured provider signal, so it is not
yet classified here; until it is, its exhaustion still consumes continuations
and can end `NeedsHuman`/`failed`. In-run long cooldown (waiting out a reset
inside one incarnation) and honoring a source-side cooldown are not
implemented: recovery today is source re-offer after the blocked-external
ending. Gateway retries that happen below Courier (LiteLLM/SDK) are outside its
observation and are not counted. The control process reads the
`COURIER_MODEL_EXHAUSTION_CODES`/`_TYPES` extension signals when the deployment
projects them; wiring the operator-rendered control pod to a deployment
setting is follow-up, so today the provider-neutral defaults apply. (#320)

### Toolchain reference for bootstrap lanes

Repository toolchains (Go today) keep their module and build caches on
writable storage, but the bootstrap contract grants OpenCode no broad home or
`/tmp` access. The coordinator pod therefore mounts one per-run `emptyDir`
`toolchain-cache` volume **read-write at `/courier-toolchain-cache`** — where
the runtime image pins its toolchain caches (`GOMODCACHE`, `GOCACHE`) — and
**read-only at `/courier-toolchain`**. OpenCode's `external_directory`
permission allows reads of the scratch mount plus the read-only reference and
denies edits there; because the reference mount is genuinely read-only, a
write also fails at the filesystem level. The read-write twin is written only
by lane-toolchain child processes (e.g. `go mod download`); the model's own
tool calls that target it stay gated as for any external path, and
unparsed-bash reachability matches the pre-change baseline (no new hole).
This is bootstrap ergonomics for the pinned runtime, distinct from the #136
secure dependency cache.

The secure topology's worker pod carries the identical contract: the same
per-run `emptyDir` mounted read-write at the cache path and read-only at the
reference twin, with `COURIER_TOOLCHAIN_DIR` in the worker environment. These
are **per-pod scratch caches**: the emptyDir is recreated with the pod, so a
cache warms only within one run's lifetime, and durable shared writable
storage remains deliberately out of scope (#415). The mounts cannot shadow
baked tool installations: tools install outside both cache paths
(`/usr/local/go`, `/usr/local/bin`), and the image contract tests pin that
separation.

#### Dispatch binding identity

Dispatch discovery bindings all persist `spec.source: dispatch`; the optional,
immutable `spec.sourceAgent` identifies the Dispatch agent used for lifecycle
calls. The operator registers qualified adapters as `dispatch:<agentName>` and
resolves non-empty identities only through that exact key (never falling back
to the bare adapter). The bare `dispatch` adapter is retained for old runs
whose `sourceAgent` is empty. Keeping source stable means deterministic run
names and Kubernetes `Create` remain the atomic dedupe boundary across runners
and retained runs; Dispatch lease observations are not atomic and do not prevent
duplicate materialization. At rollout, runners also recognize prior
`dispatch:<queueLane>` runs so retained work is not recreated under the new
identity. The CRD must be installed before an operator that writes
`sourceAgent` is rolled out.

#### Dispatch PR-repair ownership gate

Every `followup-pr` handout is authorized against the resolved Dispatch
bindings before acceptance (#761). The item's `originalClaimant` — the
Dispatch identity that originally claimed the PR-fix work, supplied by the
ownership-evidence contract (misospace/dispatch#1569) — must name a claimant
present in the configured binding map (`agentName → configured queue lanes`,
the binding's own queue lane followed by its fallback queue lanes, built once
from `resolveDispatchBindingsWithFallbacks`). For fix-pr work that claimant's
configured queue lanes must also contain the queue lane the offer actually
came from, by exact string equality. The source queue lane is the lane that
served the offer: the lane polled during discovery, the lane the work
descriptor names at every later boundary, and the connector's own lane for a
legacy descriptor that names none. A queue lane the connector does not poll
is refused before the evidence is read, because work from another lane is
never this connector's to execute. This preserves cross-agent repair inside
one lane (local, cloud, and hyper consumers sharing the normal lane repair
each other's PRs)
while rejecting normal-to-frontier and frontier-to-normal repair in both
directions and any claimant outside the configured bindings; LaneProfile names
are never Dispatch queue-lane identities, and no alias normalization or prefix
matching applies. The claimant stays the only ownership evidence — it is never
inferred from the recipient, author, branch, or fix type — and the fix type
only selects the shape of the lane arm. The lane comparison is dropped for one
case (#787): on a connector that negotiated the rebase-executor intake
contract as a dedicated rebase-only executor, the verdict for a REBASE-marked
item is known-claimant membership alone. REBASE exclusivity is the
`DISPATCH_REBASE_AGENTS` local-only pool, not the queue-lane column
(misospace/dispatch#1327): the claimant is the original
fixer on its own lane while the rebase connector polls on its own, so lane
equality could never hold there, and enforcing it declined every pool-routed
rebase handout and drove the fail-closed waiting-external park loop (#786).
A rebase-capable connector (#886) — one that declares the `rebase-executor:1`
capability without the rebase-only work scope, so the owning lane can execute
the mechanical rebase alongside its ordinary work — is not that exception:
REBASE-marked work keeps full lane containment there, so the handout is
admitted only by the connector whose configured queue lanes own the claimant.
Evidence stays required on that path — a REBASE-marked offer whose claimant is
absent or outside the bindings is still declined by ownership — and every
other attempt keeps full lane containment: a REBASE-marked offer reaching a
connector that never declared the capability keeps the full verdict, so a
cross-lane or evidence-less claimant is declined by ownership first and a
same-lane one passes ownership only to meet the rebase classification's
unsupported decline.
The claimant is compared after trimming surrounding whitespace on both sides —
the configured binding names are trimmed the same way at startup — and no
other normalization applies. The gate runs before the merged/closed stale
mark, so foreign work is never marked stale, and before rebase
classification, so a foreign or evidence-less rebase offer is declined by
ownership even when the rebase capability is negotiated;
deterministic-rebase execution operates only on already-accepted runs and
cannot bypass it. The gate is unconditional: when the connected Dispatch does
not yet supply the evidence (an older peer), every fix-pr handout is declined
gracefully through the shared receipt-fenced decline — never claimed,
materialized, or marked stale; released through the generation-fenced
waiting-external mark at most once per generation per process; surfaced as a
connector diagnostic (`ownership-evidence-missing`, `ownership-claimant-unknown`,
`ownership-lane-mismatch`) without failing the poll loop — and legitimate
repairs resume when the peer supplies evidence.

**Acceptance is not the only gate.** The accepted claimant rides the durable
attempt identity (`workDescriptor.originalClaimant`, the same opaque work ID
that carries the PR-fix id, generation, hand-out token, and fix type), so every
boundary that can still refuse an attempt revalidates the same evidence
against the same configured bindings, with the same verdict shape: the
rebase-marked fix type also rides the durable identity, so the claim,
acknowledgement, and pre-launch boundaries apply the membership-only verdict
to rebase-marked attempts, keyed on the same per-binding rebase-executor
configuration — negotiation itself is enforced fail-closed at discovery, and
withdrawing the configuration returns a rebase-marked attempt to the full gate
at the next boundary — while every other attempt keeps lane containment
everywhere (#787): the claim/admission boundary
(`ClaimWithReceipt`), the hand-out acknowledgement (`AckHandout`, which tells
Dispatch this agent owns the attempt and therefore must never acknowledge an
unauthorized one), and the pre-launch revalidation (`PreLaunch`). The
pre-launch revalidation is the boundary the admission path and the recovery
path both pass through, so an attempt that was materialized before the gate
existed — or one whose connector restarted under a different binding
configuration — is refused instead of executing foreign work. A refusal at any
of these boundaries releases the reservation with the exact receipt
(repo, PR, generation — the release is generation-scoped, not
hand-out-token-scoped), never marks the item stale, never resets another
writer's attempt, and never changes a label; the item stays discoverable for
the lane that owns it. The hand-out acknowledgement is the one exception: it
is a ledger note rather than an execution boundary, and the attempt it
acknowledges may already be executing, so an unauthorized hand-out is refused
without a release and stays reclaimable by the source's bounded stale-handout
reclaimer. The refusal is terminal for the run: it
carries `source.ErrStaleWork`, so the core drops the run instead of leaving it
Pending, where it would reserve its lane's capacity and be re-admitted into the
same refusal forever. The bare Dispatch connector carries the queue lanes of
the binding that owns its Dispatch agent identity — its own lane and that
binding's fallback lanes — so it authorizes the same PR repair the binding
does; a bare agent that owns no configured binding has no lane and authorizes
no PR repair at all.

### Repository development bootstrap execution

Courier executes an opt-in, repository-owned development bootstrap after
checkout and before model work. The contract is the convention settled with
the per-repo implementations (#416 and the linked repos): `.mise/config.toml`
plus a committed `.mise/mise.lock`, executed as `mise run bootstrap`. The
runtime owns four decisions, shared by the integrator, the secure harness,
and the legacy executor's classification through `internal/devenv`:

- **Trust rule.** The contract is approved only when the checked-out
  `.mise/config.toml` and `.mise/mise.lock` are byte-identical to those at
  the run's operator-approved base revision, read with hardened git reads
  (`git cat-file`) at the resolved head and base commits — never from a
  working tree, never by executing anything to decide. The committed
  lockfile is part of the contract, not an optional companion: a config
  whose lock is absent or unprovable at either revision is unapproved and
  skipped, because without the lock the tool versions a bootstrap
  installs are unpinned, and a repository that has committed a config
  has a contract rather than none. Every compared contract path must be a
  regular blob: a symlink (120000) or a gitlink
  (160000) at either revision is unprovable and fails closed. The
  comparison is the APPROVAL GATE only: a contract modified in a PR is an
  untrusted modification and is skipped, never executed. What actually
  executes is never the head's bytes — the secure worker materializes the
  approved base revision from the git object store (`git archive` to a
  temporary tar, extracted only after the command succeeds, so a failed
  archive can never leave a partial tree behind a successful extractor),
  verifies the contract file exists in the materialization, and runs
  `mise run bootstrap` inside it — so the executed bytes are the approved
  base revision's bytes BY CONSTRUCTION, and mise's task discovery (config
  fragments, `conf.d`, task directories, includes, whatever surfaces it
  reads) cannot reach head content. No enumeration of what mise might
  discover is attempted, because none can be complete; enumeration-based
  pinning of referenced scripts was tried and removed as unsound. On
  success the task transfers the materialization's repository-local `bin/`
  outputs into the workspace checkout: a contract whose bootstrap installs
  tools under the repository root's `bin/` (Courier's own `hack/bootstrap.sh`
  writes `bin/controller-gen`, `bin/setup-envtest`, and `bin/.tool-pins`)
  would otherwise produce them inside the temporary materialization its EXIT
  trap deletes, leaving every later workspace command to reinstall them.
  The transferred bytes are outputs of the approved base's own bootstrap —
  the same trusted chain as the executed bytes — a failed bootstrap
  transfers nothing, and nothing is copied from head.
  Repositories without a contract are skipped (documented no-contract
  behavior, not a failure); so are a contract that differs from the base
  and one that is only half-committed (a config with no lock). All three
  skip classes dispatch nothing and are never executed.
- **Hermetic toolchain resolution (#797).** Before mise resolves tools, both
  fixed scripts run the hermetic toolchain wiring: when the worker image
  bakes the toolchain contract (the repository's own pinned toolchain,
  installed at build time with `mise install --locked` under the
  lockfile's checksums into `/usr/local/share/courier/mise-data`, beside the
  repository-local tools the contract's tools step installs — controller-gen
  and setup-envtest from the Makefile pins, baked with their pins file under
  `/usr/local/share/courier/tools` so `hack/tools.sh` copies them instead of
  running a network-bound `go install` — and a pre-materialized envtest
  asset store), the wiring pins mise to a per-run
  writable overlay that symlinks the baked data dir's read-only entries;
  the entries mise writes at runtime (the shims farm included) stay
  absent, so mise recreates them writable instead of writing the
  root-owned image layer. The overlay sits on the per-run
  `toolchain-cache` volume when one is writable, so the environment
  capture's `MISE_DATA_DIR` survives into every later task, and the
  wiring sets `MISE_OFFLINE=true`: mise never issues an HTTP request, a
  pin the bake cannot satisfy fails fast and locally with an actionable
  error instead of stalling into the worker's network-policy black hole
  and dying as an opaque exit 1, and the image layer is never written. When the image
  carries no bake the wiring exports nothing and mise behaves networked,
  as before #797. The worker environment carries
  `COURIER_ENVTEST_STORE` naming the baked envtest store so a contract's
  own setup-envtest step can resolve its assets offline; a deployment
  image without the bake leaves consumers to fall back. The tools step
  honors the same contract: an offline run whose baked tools do not match
  the base's Makefile pins fails fast naming the mismatch. The wiring is
  fixed constants plus deployment-supplied environment — no brief-, model-,
  or repository-supplied value can alter it.
- **Bounded setup.** The secure harness dispatches the bootstrap task
  (`mise run bootstrap` plus its fixed diagnostic lines, emitted exactly
  once from the script's EXIT trap — the terminal emission that runs last
  on success and on every failure path) and the environment capture
  (`mise x -- env -0`) as TWO
  separately dispatched worker operations, each under its own fixed liveness
  bound (15 minutes) — never one shared budget, so a hung bootstrap cannot
  consume the capture's liveness too. On expiry, control classifies the
  expiry from the stage's own context and reconciles the operation through
  cancellation on a fresh bounded context that ignores the expired caller
  context — a reconcile issued on the expired context could never reach the
  worker, and the bound must still DELIVER the worker's process-group kill
  and observe the result before the run ends blocked-external with a
  structured reason (fixed text naming the stage and the exit code only —
  untrusted worker output never enters a durable reason), never a
  model-visible retry loop and never a model scavenger hunt for tooling.
  The expiry is delivered wherever it lands — inside an in-flight poll or
  inside the poll wait itself: a bound that expires while control merely
  waits between polls must still reconcile the running operation through
  cancellation, because the worker answers "running" immediately and only
  an in-flight poll would otherwise carry the kill.
  A termination that was never OBSERVED is not an environment blocker:
  repository-authored work may still be executing, so the run must never be
  reported blocked-external over it. The stage's active-operation entry
  stays retained, the worker is fenced against every further dispatch, and
  the failure fails closed through the ordinary error path carrying the
  unverified-termination fact. The fence for a terminal observation that
  still carries live descendants is set centrally where the terminal result
  is verified, so every caller of the dispatch-and-await path — not only the
  bootstrap stage that re-fences on the sentinel it receives — stops further
  dispatch against a worker whose task tree still holds live work. Every
  path that can leave a termination
  unobserved produces that fact: a reconciliation that failed, one that
  observed work still live in the task tree or an operation the worker
  still reports as running, and an ordinary observation of a task tree that
  outlived its task. Only an independently observed termination — the worker
  no longer knows the operation, or a terminal observation with an empty
  process tree — may classify a bound expiry as the environment blocker it
  is.
  The environment capture is size-capped at the source (64 KiB, paired with
  the `Task.Env` dispatch bound and the worker's 64 KiB stdout tail): an
  oversized capture fails the task honestly with a nonzero exit, never a
  truncation.
- **Deterministic environment.** The captured post-bootstrap environment is
  applied so every subsequent execution inherits it without interactive
  shell activation. Protected keys — Courier's control plane (`COURIER_*`),
  git plumbing (`GIT_*`), dynamic-loader injection (`LD_*`, `DYLD_*`),
  `IFS`, `SHELL` — are never overridden; `PATH` deliberately is, because
  deterministic PATH replacement is the point. The secure harness attaches
  the filtered capture to model-influenced worker tasks (`Task.Env`), and
  the worker merges it over its own environment with the same filter —
  fixed control scripts (unpack, pack) never carry it, so a poisoned PATH
  cannot redirect the trusted git plumbing.
- **Boundaries.** The legacy executor pod is credential-bearing and NEVER
  executes repository contract content: it classifies the contract with
  pure git reads, and an approved contract there is skipped with an honest
  receipt naming exactly that — execution happens only in the secure
  worker's credential-free context, which honors the existing
  dependency-egress policy (no bypass and no extra grant; a bootstrap that
  cannot reach its pinned downloads fails as the environment blocker
  above). Receipts carry no secret values; a failed task's bounded stderr
  tail rides the receipt as diagnostic evidence (#797 — the tail is what
  names the exact download or pin that refused) and never enters the
  durable reason or the model transcript: the
  legacy executor emits a `workspace.bootstrap` structured event with a
  fixed skip reason; the control pod emits a structured `workspace.bootstrap`
  receipt (status, failure reason, per-task elapsed time, exit codes,
  environment-key count, the mise executable path, version, and cache
  location, the resolved toolchain bake and offline mode, and the bounded
  stderr tails a failed task returned) through the same best-effort event
  emitter as session
  compaction, with diagnostic values validated to a fixed key set and a
  printable-ASCII charset.

Every runtime image ships a pinned `mise` binary downloaded with checksum
verification at build time — never fetched at runtime — so the approved
contract above executes on provisioned images, and the tool versions it
installs stay pinned by the repository's committed lockfile. The Go
toolchain images bake that toolchain contract itself (#797): the pinned
tools are installed into the data dir the devenv scripts pin mise to, so
the contract resolves hermetically inside the worker's network contract —
hermetic by construction, never by widening worker egress. Only an
operator-selected worker image without mise ends deterministically
blocked-external naming the missing mise executable; the same holds for the
tool artifacts a contract installs: the secure worker's dependency-egress
policy admits no arbitrary fetch, so a secure-mode contract is expected to be
pre-materialized in the provisioned image — runtime downloads are not an
affordance either topology grants, and their absence is the same honest
blocker, not an egress bypass.

Two cost/trust properties are deliberate. The secure workspace is
re-materialized from a fresh snapshot for every coordinator shell command
and every brief, and each unpack wipes untracked workspace state with
`git clean -qfdx` — so the bootstrap runs after every unpack, and its
idempotency plus out-of-workspace caches (user-scoped installs) are what
keep repeat runs cheap; a workspace-local install that must survive is the
contract author's problem, not the runtime's. And the executed bytes are
the approved base revision's bytes by construction — the worker
materializes the base revision from the git object store and runs inside
it — while the approval gate was computed from control's tree at head and
base: control dispatches only at an approved state, and the captured
environment never flows back into a trusted process. Approval covers the
compared contract paths as regular blobs at the resolved commits — a
symlinked or substituted contract path fails closed instead of being
compared through its target — and the base materialization's `test -f`
proves the contract file is really present in what will run. The
materialization assumes the base revision is reachable from the dispatched
snapshot's work ref — true because integration is built on the base; a
base whose objects are absent from the worker's store fails closed at the
materialization guard, never runs something else instead.

### Workspace prerequisite circuit breaking (#737)

Model-influenced work in the native harness needs a prepared worker workspace.
The coordinator's own shell commands, the tracked checks, and every delegated
brief each prepare one first. A preparation failure used to reach the model as
an ordinary tool error, so the model tried again through shell commands, tracked
checks, and fresh briefs, and every attempt cost provider capacity while the
condition stayed exactly the same. A canary in the #102 acceptance exercise
spent about 25 attempts rediscovering one authoritative workspace-snapshot
failure.

Trusted control now decides when the preparation has become terminal. The
harness classifies each preparation failure against a closed vocabulary of
facts it witnessed itself:

- **Refused.** The broker or the worker refused the preparation outright. A
  definite refusal is a final fact, so one observation establishes the
  condition.
- **Mismatch.** The worker workspace does not hold the snapshot control
  dispatched. One observation establishes the condition.
- **Task failed.** The fixed preparation task ran and failed. One failure may
  still be transient, so recurrence establishes the condition.
- **Local failure.** The broker call that prepares the workspace failed
  without the trusted world stating anything — a local construction or
  decoding failure (an unreadable CA, a malformed request or response, an
  oversized snapshot), or a response that is no API answer. The world never
  refused, so the condition is never a refusal and never the blocked-external
  wait on an external prerequisite; recurrence establishes it, and the run
  ends as an infrastructure failure for the operator to relaunch once the
  run's own broker plumbing is fixed (#744).
- **Status refused.** The run's broker definitively refused to persist the
  operation's status record — a non-retryable failure that states a definite
  denial — so the operation never dispatched. A recording refusal of trusted
  control's own plumbing is not a workspace condition and not an external
  prerequisite the world could still satisfy: one observation establishes
  the condition, and the run ends as an infrastructure failure for the
  operator to relaunch once the run's own status plumbing is fixed (#741).
  A retryable status-path failure — the broker momentarily unreachable —
  stays outside the vocabulary and keeps the ordinary tool-error path, so
  the model's legitimate retry stands.
- **Status local.** The trusted status path failed to persist the
  operation's status record without stating a denial — a locally malformed
  request, or a response that is no API answer (#741 review). The world
  never refused, so the reason never says so; the record cannot land either
  way, so like the refusal one observation establishes the condition, and
  the run ends as the same infrastructure failure for the operator to
  relaunch once the run's own status plumbing is fixed.
- **Fenced.** One operation's termination could not be observed, so the worker
  is fenced and no further workspace operation may run against it. The honest
  recovery is worker replacement, not another model turn.

Everything else stays outside the vocabulary. A retryable broker failure, a
retryable status-path failure, a
worker timeout or rate limit, an unclassified error, and an unverified
termination never establish a condition, and the #414 bootstrap blocker keeps
its own mechanism and is never counted here. A broker error establishes a
refusal only when it states a definite denial — everything else it reports
about a failed preparation call is the local-failure class above, and the
same rule sorts the status path's own failures into the status-refused and
status-local classes.

The latch counts stable failures for the incarnation and trips once the
condition is established. The count is a total across classes and across
preparation contexts — the coordinator's own commands and the delegated
briefs prepare the same workspace — so a model that alternates between
classes or between contexts cannot keep the run alive. A trip never
un-trips. A fence is observed by the boundary that establishes it — the
harness witnesses the fence wherever it fences the worker, so the condition
never waits for a later preparation to be rediscovered.

A tripped latch ends the run at that turn's tool boundary, before the next
model request. A refusal, a mismatch, or a repeated task failure ends the run
blocked-external. A fence ends the run as an infrastructure failure, because a
termination the harness could not verify is never blocked-external:
repository-authored work may still be executing, and the operator's relaunch
owns that recovery. A local broker failure that recurs ends the run as an
infrastructure failure too: the trusted world never answered, so the failure
is the run's own plumbing failing, not an external prerequisite the world
could still satisfy, and an unbounded retry would burn provider capacity
rediscovering a condition no turn can repair (#744). A definite status-path
failure — the broker's denial of the record, or the local failure that
states none — ends the run as an infrastructure failure as well, and the
dispatch boundary that witnesses it observes it there — on every dispatch
path, not one preparation later (#741); the local class's reason never
claims a refusal the broker never stated (#741 review). All of these reasons are
fixed code-owned text. They never carry model prose, and they never carry
worker output beyond the fixed preparation task's own exit status.

The model never decides whether a prerequisite is terminal. A tripped latch
overrides the model's own outcome declaration, and a delegated brief aborts
without a further turn once the latch has tripped: the brief's guard checks the
latch before its first request, and the delegated session's own tool boundary
stops the remaining tool calls of a turn whose call tripped the latch.

## Commit cadence

Commit at **completed-brief boundaries** — not mid-thought (a foot-gun for a long
sub-agent), not only at the very end (loses everything on a mid-run death). A
finished brief is a coherent unit worth committing, and its commit turns git into
a real resume point. Commit messages carry the brief's objective and outcome —
they double as the handoff record when the checkpoint is gone (see Tier 2).

### Recovery ladder

Degrades gracefully; never loses committed work.

1. **Pod restart, checkpoint intact** (CR status): reload plan + handoffs,
   re-clone, fetch the branch to the last commit, continue. Minimal
   re-reasoning.
2. **Checkpoint gone, remote branch exists, no PR:** a fresh run derives the
   branch name from the issue, fetches it, reads the commit log (each per-brief
   commit is a completed unit with a descriptive message), and re-plans the
   remainder. Loses the plan scaffolding, loses **zero committed work**.
3. **Nothing exists:** fresh start.

Per-brief commits are what make Tier 2 possible; end-only commits would drop a
dead 12-hour run straight to Tier 3.

### Two disciplines and a landmine

- **Deterministic branch names**, a pure function of repo + issue (+ mode), so any
  run finds its own branch and a new run finds an orphaned one. **Never a fallback
  number** — a lost issue number defaulting to 0 is how tasks collide on a shared
  branch.
- **Substantive commit messages** — the commit log is the Tier-2 handoff record.
- **Base-sync on adoption (landmine):** when a run adopts an existing branch
  (Tier 2, or any fix-pr takeover), main may have moved. Sync to base *first*, or
  the eventual PR reverts what landed on main in the meantime. Adoption's first
  step is always sync-to-base. A sync that stops on conflicts is handed to the
  coordinator mid-merge, with the base and conflicted paths in its goal; the run
  cannot leave a success phase until the base is merged into HEAD. The base that
  is synced is the run's *pinned* base, never the repository default: a fix-pr
  run's pinned base is the live target ref of the pull request it repairs (a
  stacked or fork request names a base the default does not), resolved through
  the forge capability and pinned into the coordinator pod at launch; a base
  that cannot be verified fails that launch closed rather than substituting the
  default. The executor re-reads the live base before it prepares anything and
  fails closed when it no longer matches the pinned one. A fix-pr takeover also
  reads the forge's merge state first and replays a pull request reported
  conflicting with its live base mechanically before preparation runs, so the
  mid-merge handoff above remains only for what that pre-flight leaves alone: a
  clean or unreported state whose sync still stops, and a replay a concurrent
  writer's move declined.

Scope: **resolve-issue** adopts an orphaned branch only when a branch exists but
no pull request points at it. When the deterministic branch already carries an
**open** PR, the run refuses to adopt it and instead reports that PR to the
source for review — a live PR means the work is in flight, not that a human is
needed. A branch whose only PRs are closed or merged still refuses adoption and
hands to a human. **fix-pr** always adopts the existing PR's head repository and
branch (fork-aware), keeping the base repo as the PR/publication target.

## Observability and transcripts

Courier does not natively persist transcripts. It logs **structured event lines
to stdout** — one JSON line per event (model call, tool call, tool result,
sub-agent brief, brief completion), each labeled with `run_id`, issue, repo, and
brief id — and lets Loki/VictoriaLogs pick them up. Retention is the log stack's
job.

- **The debug flag is a per-run log level** (a field on the `CoderRun`, setting
  the pod's log-level env), not a global switch. Crank verbosity on one
  suspicious run; leave the rest quiet.
- **Redact before stdout.** Verbose tool I/O will otherwise dump the GitHub token
  and litellm keys into the log store and retain them.
- **Live-follow for free:** a Grafana Explore query keyed by `run_id` *is* the
  run-watching UI. `kubectl logs -f` for the terminal.
- The same activity events inform the liveness heartbeat, but the heartbeat is an
  explicit CR-status write, **not** the operator parsing logs.

The operator also exports run metrics on the controller-runtime `:8080`
endpoint. Run durations are histograms
(`courier_coderun_run_duration_seconds`, `courier_coderun_queue_wait_seconds`)
and total runs a counter (`courier_coderuns_total`); all three carry only
`lane`, `mode`, and terminal-phase labels, never `repo` or `issue`, so
cardinality stays bounded. `courier_coderuns_in_flight` and
`courier_lane_suspended` are gauges read live from the cluster at scrape time
rather than pushed counters, so they survive an operator restart and always match
the world. `courier_metrics_scrape_errors_total` counts scrape failures. Scraping
is opt-in: the chart's `serviceMonitor.enabled` renders a metrics `Service` and a
Prometheus Operator `ServiceMonitor`, off by default.

The lane gauges seed their series from the `LaneProfile` objects in the
namespaces lane resolution consults: the owned run namespaces, plus the operator
namespace when the bootstrap seam is configured (#837). The operator namespace can
be shared between side-by-side releases, so its pages are filtered to the profiles
this deployment's bootstrap provider manages. A release never advertises a
neighbor's bootstrap lanes. A failed provider read counts as a scrape failure,
because half a seed list would report a stale lane set.

Alongside those, the operator exports the run-signal set the catalogue in
[docs/observability-signals-and-health.md](./docs/observability-signals-and-health.md)
specifies: `courier_coderun_phase_transitions_total{lane,mode,from,to}` and
`courier_coderun_phase_duration_seconds{lane,mode,phase}` for the phase path,
`courier_coderun_terminal_diagnostics_total{lane,mode,category}`,
`courier_coderun_infra_restarts_total{lane,mode}`,
`courier_coderun_verification_outcomes_total{lane,mode,result}` and
`courier_coderun_tokens_total{lane,mode,kind}` for execution outcomes, and
`courier_source_lifecycle_report_outcomes_total{source,lane,mode,result}` for
lifecycle-report attempts. Every label is a bounded enum — lane, mode, phase,
category, result, kind, source — never a repo, issue, or run id, so the series
count stays bounded. The transition-path signals are derived from the same status
diff the patch applied and are recorded only after that status write succeeds, so
a failed patch records nothing, and the durable `status.phaseEnteredAt` marker
is what makes the per-phase duration truthful across a restart. The scrape-time
gauges `courier_coderuns_awaiting_reap{phase}`,
`courier_coderuns_lifecycle_pending{lane}` and
`courier_coderuns_lifecycle_pending_oldest_age_seconds{lane}` are the
count-side companion to the per-phase terminal-age gauge: they read live cluster
state, so they survive an operator restart.

**Source-agnostic telemetry and health semantics (#290).**
[docs/observability-signals-and-health.md](./docs/observability-signals-and-health.md)
specifies Courier's own signal catalogue and health model: a source-neutral
`courier_source_*` discovery layer that exists even when no `CoderRun` is
created, so an idle empty queue, a failed discovery loop, and unavailable lane
capacity are distinguishable; lane capacity and reservation signals (including
the reservation age that makes staleness observable); bounded run phase,
execution-outcome, lifecycle-report, and retention/reaping signals; and a state
model that separates executor completion from external disposition and renders
unknown/stale/absent as states distinct from idle or healthy. It defines units,
clocks, counter/gauge reset behaviour, and a bounded-label privacy budget that
keeps run ids, issue/PR numbers, repo names, arbitrary error strings, and secrets
out of labels, with per-run correlation left to the structured log. Every
signal layer of the catalogue now ships with the operator: the discovery
(§3.2) and lane-capacity/reservation (§3.3) layers — `courier_source_*` emitted
nil-safely by the discovery runner (`internal/source/metrics.go`), and
`courier_lane_concurrency`, `courier_lane_reservations`,
`courier_coderuns_pending`, and `courier_lane_oldest_reservation_age_seconds`
read live at scrape time (`internal/controller/metrics.go`) — and the phase,
execution-outcome, lifecycle-report, and retention additions of §3.4–§3.7.
#291 owns the connector diagnostics and #292 the views and alerts that consume
these signals; the thresholds and windows are design candidates, not defaults.

The portable rendering of that specification ships in-repo under
[observability/](./observability/README.md): a Prometheus/VictoriaMetrics
alert-rule file (`observability/rules/courier-alerts.yml`, catalogue A1–A8) and
a standalone Grafana dashboard (`observability/dashboards/courier-overview.json`,
sections 3.1–3.5), both strictly optional — Courier never depends on Grafana,
Alertmanager, or Dispatch. The chart packages these same canonical files as
opt-in resources, off by default (#1010): `grafanaDashboards.enabled` renders the
dashboard as a ConfigMap for a Grafana sidecar or an operator's `GrafanaDashboard`
`configMapRef` (no Grafana CRD required), and `prometheusRule.enabled` renders a
namespaced `PrometheusRule`. That rule keeps every expression, threshold, and
severity and rewrites only the A8 controller-down matcher, scoping it to the
release's metrics Service instead of the file's release-agnostic `job` regex. The
build copies both files from `observability/` into the chart and the chart reads
them back verbatim, so Helm never interpolates their own `${DS_PROMETHEUS}` or
`{{ $labels.* }}` tokens, and drift between the packaged copy and the source fails
`go test ./charts/courier`. The OTel path stays transport-plus-named-evaluator
(Prometheus server, `vmalert`, or a
Mimir ruler); OTLP with no evaluator cannot evaluate the alert catalogue. The
connector panels and alert A9 remain unimplemented until #291's connector
diagnostic signals exist. `go test ./observability/` exercises the shipped
expressions across fire/recover scenarios with a real PromQL engine and pins
both assets against accidental edits; every
expression may reference only metrics the operator's collectors actually
register, within the bounded label budget.

**Connector diagnostics without core coupling (#291).**
[docs/connector-diagnostics.md](./docs/connector-diagnostics.md) specifies
adapter-owned diagnostics for optional source connectors so an operator can see
protocol pressure — exclusion overflow, acknowledgement support/mismatch,
protocol errors, superseded identities, provider availability — **without**
Courier core learning a connector's name or its limits. Core keeps a
source-neutral signal layer (`courier_source_*`); each connector declares a
bounded capability set (mirroring the optional `internal/source` interfaces) and
reports values inside one generic `connector.diagnostic` envelope, with the
configured cap carried as **data** (`courier_connector_exclusion_limit`), never
as a core constant or label. A dashboard enumerates connectors from
`courier_connector_capability_info` and renders a panel only for declared
capabilities, so a non-Dispatch connector needs no Dispatch panel and Courier
works with an alternate source. Absent and unsupported diagnostics are distinct
from success, core and connector counters are joined rather than summed, labels
stay bounded (each configured connector instance reports under its own bounded
identity, so independent configured adapters never share metric series), and
trace correlation is optional and never a metric label. §11
of that document names the bounded-label, duplicate-counting, privacy, and
correlation assertions the instrumentation must satisfy, and every one of
them is checked into the test tree as a `go test` assertion today: the
no-double-count fixture, the AST-walk free-form-label check, and the
scrape-time invariants over the manager's own metric registry. The
envelope is implemented in
`internal/connector`, and the Dispatch and manual adapters declare their
capability catalogues and emit their diagnostics through it at construction and
at the exchange classification sites in `internal/source/dispatch`. Core wiring
is generic — the operator builds one emitter on the manager's metric registry
and the shared run-event log and passes it to the adapters; the connector
names, reason vocabularies, and capability states belong to each adapter. The
design records the #286 exclusion-overflow outage as the
motivating case while leaving the overflow *strategy* to #286 and retention to
#287; #290 owns the source-health semantics and #292 the views this layer feeds.

**Model-gateway integration is deployment-supplied.** Courier reaches a model
gateway only through the deployment's own endpoint and key configuration — the
chart's `secure.modelGateway` values (URL, key Secret, optional egress pin) or
the manager's `--model-gateway-url`/`--model-gateway-key-secret` flags — and
the operator copies the key per run into trusted control only. Courier does not
discover or manage LiteLLM operator custom resources: an installation that
previously set the LiteLLM discovery flags or chart values returns to this
configuration by removing them, and the default deployment never rendered them.

**Portable views and alerts (#292).**
[docs/observability-dashboards-and-alerts.md](./docs/observability-dashboards-and-alerts.md)
specifies the backend-neutral dashboard information architecture and alert
catalogue that render the signals above: source health, lane capacity, run
execution and outcomes, lifecycle reporting, retention, and optional connector
panels. It separates the portable specification from optional executable
dashboard/rule assets, names the evaluator an OTel-based integration must
supply (OTLP is transport, not an alert engine), and records the
instrumentation gaps — the dashboards and the alert rules themselves — that a
later instrumentation decision must close before those views exist. #290 owns
the signal/health semantics and #291 the connector diagnostics this layer
consumes; neither is required for a Courier dashboard to be useful standalone.

### Per-run telemetry

The executor already relays the coordinator's stdout through a pass-through tap,
so it tallies the OpenCode JSON event stream as it passes and reports it three
ways on a finished run — a `run.summary` event logged next to the
`COURIER_TERMINATION` handoff, a compact `status.telemetry` on the `CoderRun`,
and the source (Dispatch) lifecycle report body. Tallied per session and for the
run: model calls (step-finish), tool calls by name, tokens (input, output,
reasoning, cache read/write, total), peak context (`input + cache.read +
cache.write`), wall time from tool timings, and `task`-call subagents tallied by
(agent, model) with calls, errors, and runtime. Subagent sessions do not stream
their own steps to the coordinator's stdout, so subagent **tokens** are not
derivable here — only their calls/errors/runtime; run token totals come from the
coordinator's own steps. The compact status/report form is integers and small (a
bounded per-agent list): it rides the pod termination-message budget alongside
the reason, and durations are milliseconds so the CRD stays float-free. Only the
rich form reaches the (uncapped) log. The distinct-session tally and the part
tally are each hard-capped: ids past a bound are dropped, and both reported
forms disclose the truncation (`sessionsTruncated`, `partsTruncated`), so a
reported session count or part-projected tally is never silently incomplete.
Continuations are counted from the
executor's own counter; the bounded token totals are exported as
`courier_coderun_tokens_total`.

The native harness reports its own model-consumption telemetry (#738) on the
same event log: one `model.call` event per model request it sends (probe and
work, retries included) with role/model attribution, the outcome, and the
usage the provider reported for that request when it did — a request without
a provider report is recorded as an explicit absence, and the harness's
deterministic prompt estimate travels separately, never as usage — plus one
`model.telemetry` summary next to the terminal handoff tallying requests by
class and role/model, the reported/missing split, provider-reported token
sums, the peak prompt size, and the compaction count with before/after
context sizes. Every provider request the turn's transport sent is
observed, including the one a `stream_options`-rejected usage-field retry
forced before it, each with an explicit usage absence. Both events are
observability only and carry no credentials and no provider response text.

Run-correlatable gateway usage (#960): both native events also carry the run
UID and lane beside the run name, and each `model.call` names the
gateway-visible model half of the binding so a gateway's own usage log joins
to run identity. The gateway's price is an optional extension of a usage
report: Courier reads the `cost` number inside the usage object, where a
LiteLLM-style proxy writes it, and no other location, so no gateway is
required and no per-provider price lookup exists. It decodes independently of
the token counts, so a price Courier cannot read, such as a text, boolean,
object, or null value, is the same explicit absence as an unreported usage and
never voids the exact counts reported beside it. The run's role/model table
keys on the normalized model id with a hard cell cap (overflow folds into one
synthetic cell) so the table cannot grow without bound. The native terminal
handoff gained the same compact `summary` the legacy executor carries, so
`status.telemetry` records the run's request counts, provider-reported tokens,
and an explicit `spendState`/`spendUsd` pair. The state names how much of the
run the sum covers: `reported` when the gateway priced every observed request,
`partial` when it priced some and `spendUsd` is a subtotal, or `unknown` when
it priced none. The CRD keeps the decimal as a string so it stays float-free.
The token parts are each provider's own headline figures and overlap where a
gateway reports its cache subset inside its prompt count, so the durable
`total` is the counted-once sum the transport boundary makes possible: the
OpenAI transport declares that containment and the Messages transport does not.
The operator persists the summary through the existing replace-once path and
derives token counter deltas from the persisted status diff, so restarts and
re-reconciles cannot double-count. The read API projects the same facts into a
nonsecret per-run `usage` block. No key material crosses that projection, and
no metric gained a label dimension.

## Custom resources

### `CoderRun`

One per work item. Immutable spec, self-reaping (the checkpoint lives in its own
status and dies with the CR).

```yaml
spec:                       # set once by the source adapter, then immutable
  mode: resolve-issue | fix-pr | contribute
  source: dispatch | github-label | cron | cli | web | adhoc
  sourceAgent: <optional stable identity for a qualified source binding>
  workItemID: <opaque ID understood by the source adapter>
  assignmentKind: merge-conflict | ci-failure | review-feedback | other # optional; the adapter's normalized why-the-source-issued-this classification
  assignmentReasons: [<bounded untrusted source free text>] # optional; why the source issued the run, never dedupe identity
  inboundEscalationBrief:         # optional; the brief a transferred work item arrived with (#1169)
    target: <escalation target>   # the lane the previous run handed this work to
    decisionNeeded: <...>
    alternativesConsidered: [<...>, ...]
    evidence: <...>               # optional
    workCompleted: <...>          # optional
  repo: owner/name
  ref: <issue# or pr#>           # required for resolve-issue/fix-pr; empty for contribute
  workRepo: owner/name           # approved fork; required for contribute, empty otherwise
  lane: local | cloud | ...        # names a LaneProfile
  debug: false                     # per-run: bumps pod log level, nothing else
  # no attempts field — by design
status:
  phase: Pending | Claimed | Running | Verifying | AwaitingReview | HandedOff | NeedsHuman | Done | AlreadyDone | Failed | BlockedExternal
  branch: <derived resolve branch or adopted PR head>
  headRepo: <PR head repo; spec.repo for a same-repo PR, the fork's owner/name for a fork PR>
  headSHA: <head commit SHA>
  pr: <#/url>
  admittedAt: <ts>                 # set-once: left Pending past the lane gate
  startedAt: <ts>                  # set-once: observed from the coordinator container status
  finishedAt: <ts>                 # set-once: the run's own execution ended (any terminal phase)
  phaseEnteredAt: <ts>             # replaceable: restamped on every phase change, so it matches the current phase
  waitDuration: <Go duration>      # derived once: creation to start, the Waited column
  runDuration: <Go duration>       # derived once: start to finish, the Ran column
  lastCommit: <sha>
  checkpoint:
    plan: <...>
    completedBriefs: [{id, summary, commit}]
  cipark:                         # durable park record while the run waits on CI
    head: <sha>
    parkedAt: <ts>
    attempts: <n>
    lastOutcome: repushed | exhausted | unsupported
  ciRepair:                       # bounded repair context for a resumed coordinator
    head: <sha>
    attempt: <n>
    failedChecks: [<check name>, ...]
    logs: <bounded check output>
  escalation:                     # durable record of a lane transfer (#930)
    target: <escalation target>   # the identity the design question was routed to
    brief:
      decisionNeeded: <...>
      alternativesConsidered: [<...>, ...]
      evidence: <...>
      workCompleted: <...>
    coordinatorPodUID: <uid>      # the incarnation that declared the escalation
    at: <ts>                      # when the operator recorded it
  retryRequest:                   # operator-owned explicit-retry record (see "Operator-initiated explicit retry")
    id: <opaque request ID>
    requestedAt: <ts>
    state: Requested | Requeued | Moot | Refused
    reason: <bounded refusal reason>     # carried on refusals
    attemptID: <source attempt identity> # carried when requeued
    settledAt: <ts>                      # carried once the record settles
  heartbeat: {at: <ts>, kind: stream | tool}
  restarts: <n>                    # consecutive infra crashloop counter, reset by a fresh heartbeat while a coordinator is observable
  conditions: [...]
```

`phaseEnteredAt` is replaceable, not set-once: the operator restamps it with its
own clock in the same status write that changes the phase, so the persisted
marker always matches the persisted phase and the age of the current phase is
`now` minus `phaseEnteredAt` — truthful for every phase, an operator restart
included. A phase with no marker (a run recorded before the field existed, or a
run's first transition) reports no phase duration rather than a fabricated one.

`status.cipark` is the operator's durable account of a run waiting on CI: the
exact published head under observation, when the park began, how many repair
attempts the run consumed, and the outcome of the most recent one (`repushed`,
`exhausted`, `unsupported`). `status.ciRepair` is the bounded repair context
of an attempt in flight: the head it repairs, the attempt number, the failed
configured mechanical checks, and their bounded log evidence. Both are
operator-owned — the harness never writes them — and the repair context
outlives a relaunch and a retryable claim rollback alike, so a coordinator
that restarts or is re-admitted mid-attempt still finds the repair goal it
needs. Only documented endings clear it: the attempt's observed end, the park
that carried it ending (#553), or the terminal write that abandons an attempt
still in flight when the run terminalizes, which records the abandonment
settlement the source is owed.

### `LaneProfile`

The reusable, agnostic unit. Where "concurrency 1, tunable" lives, and the seam
that makes Courier portable.

```yaml
spec:
  concurrency: 1                   # max Claimed + Running CoderRuns admitted on this lane
  roles:
    coordinator: <model>
    coder: <model>
    reviewer: <model>
    # ...
  framing: |                       # free-text lane context injected into the prompt
    single 3090, may queue behind a shared pool, keep parallelism modest,
    use the load tool before you fan out
  runtimeImage: <optional image>   # repository-specific coordinator/toolchain image
  context:                         # optional per-role context budgets (#243)
    compactAtPercent: 75           # fraction of the effective limit that fires a step-boundary compaction
    outputReservation: 4096        # tokens reserved for the next turn's output
    roles:
      coordinator: {maxInputTokens: 128000}
      coder: {maxInputTokens: 32000}
  budget:                          # optional coordination budgets the harness enforces (#901)
    maxToolCalls: 200              # total tool calls across the coordinator and every delegate session
    wallClockSeconds: 3600         # coordinator-loop wall clock, checked at step boundaries
  reasoning:                       # optional reasoning-effort declaration (#1213)
    effort: medium                 # lane-wide default effort every role's requests carry
    roles:
      coordinator: high            # per-role override; roles may differ on one model and endpoint
  resources:                       # optional CPU/memory sizing for this lane's pods
    requests: {cpu: 500m, memory: 1Gi}
    limits: {cpu: "4", memory: 8Gi}
  ciRepair:                        # optional mechanical-CI repair policy
    mechanicalChecks: [build, test]  # exact check names, matched case-sensitively
    maxAttempts: 2                  # repair budget per run (0..5; 0 leaves the loop off)
    observationWindowSeconds: 1800  # how long a run may wait on CI (60..21600)
  escalation:                      # optional escalation policy (#930)
    target: <escalation target>    # opaque identity the source resolves; absent grants no escalation
```

`runtimeImage` is an optional execution-environment selector. It is an image
capability seam, not a Go or Kubernetes requirement: a lane can select a
repository-specific image containing whatever tools its workflow needs, while
the deployment default remains the minimal bootstrap image. Its reach is
mode-specific. On the legacy path it selects the coordinator pod's image
directly. On the secure path it selects the **worker** image only — the
untrusted execution environment the lane sizes — while the broker pod always
renders the deployment `--harness-image` and the control pod renders
`--control-image` (falling back to the harness image when unset), because they
carry Courier's trusted binaries and fixed trust contracts. The control
runtime must carry the Go toolchain the rebase pre-flight's bounded build check
requires; the chart ships the Go-capable `courier-harness-go` image for the
control pod. The control pod resolves the checked repository's modules through
the deployment's dedicated read-only dependency cache — the same
operator-pinned ClusterIP address the worker uses, rendered as `GOPROXY` at
the IP literal with `GOSUMDB=off` — and the control egress policy and the
cache's ingress policy admit only that address, so the bounded check runs
inside the run's isolation contract. A secure worker image selected this way
must carry `/usr/local/bin/courier-worker`; the published
`courier-harness-go` image is the shipped contract that layers the harness
binaries onto the Go toolchain base, so one lane image selection provisions
both modes with the same pinned toolchain.

`reasoning` is the lane's reasoning-effort declaration (#1213): a lane-wide
default effort and optional per-role overrides, so two roles bound to the
same model can run different effort levels against the same endpoint. The
declared level is a request parameter, never a bound on model behavior: the
harness resolves it per role — a role's override over the lane default — and
each transport renders it in its own wire format, the OpenAI-compatible
transport as `reasoning_effort` and the Messages transport as
`output_config.effort`. A transport that cannot express a declared level
reports it as unsupported rather than dropping or downgrading it, and a lane
that declares no level leaves every request exactly as it is today. On the
legacy OpenCode path the declaration rides the config entry of the agent the
runtime launches (`--opencode-agent`); a lane that declares an effort without
naming that agent fails the config build rather than dropping it, and so does
a named agent that is a lane role whose entry — shared with that role's other
sessions — resolves to a different or absent effort, because one entry cannot
carry two declarations without changing requests the lane never declared.

`resources` is the lane's pod sizing, and the only source of the lane-sized
pods' sizing. The lane's vocabulary is a deliberate subset of
`corev1.ResourceRequirements`: only `requests` and `limits` are expressible,
because no Courier renderer sets `pod.spec.resourceClaims`, so a lane cannot
configure a value Courier would ignore or that would only fail at pod
admission (#403). Every requests/limits key is honoured, subject only to the
CPU and memory request floor described below: extended-resource keys pass
through to pods and ride normal Kubernetes scheduling and quota semantics,
where Kubernetes defaults an extended resource's request to its limit — a key
set in limits alone is valid and takes that request, a key set in both maps
must carry equal quantities, and a key set in requests alone makes every pod
on the lane invalid at admission. Limits are used exactly as written and may
be omitted; requests keep whatever the lane configured, but CPU and memory
requests are floored to Courier's built-in default (250m/512Mi requested,
2 CPU/4Gi limited) wherever they are absent or non-positive — so every
Courier-created pod, the coordinator and the secure topology's control,
worker, broker, and probe pods, carries finite CPU and memory requests
whatever the lane says, which lets the scheduler bin-pack, keeps one runaway
build from taking a node, and keeps these pods off the front of the eviction
queue. Two deliberate exceptions do not follow the lane. The preflight probe
pod's sizing is fixed (10m CPU / 32Mi memory requested, 500m CPU / 256Mi
memory limited), because preflight creates one probe per eligible node
simultaneously and a seconds-lived network check reserving lane-scale capacity
can stay Pending on a request-tight cluster and wedge preflight; the fixed
finite requests keep it schedulable and never BestEffort, and the fixed
generous limits keep it admissible where a ResourceQuota tracks limits.cpu or
limits.memory — such a quota rejects any container missing the matching
limit, and the probe image's real usage (a shell doing DNS and network
checks) peaks in the tens of MiB, far under the limit, so the limit cannot
OOM-kill the probe and falsify the isolation result it exists to produce.
Likewise the workspace-observer sidecar and its seed init container on the
coordinator pod, and the per-run git-guard pod's container, always carry the
fixed small `DefaultObserverResources`
(25m/64Mi requested, 1 CPU/512Mi limited) whatever the lane says: they are
Courier-internal helpers — baseline capture, workspace observation, and the
git transport guard — and
the lane sizes the work a model does, not the helper that hashes the
workspace, so sizing them from the lane would multiply the pod's scheduler
reservation for processes that never grow with it. Unsized, they were the one
container class a fully-sized lane could still leave unbounded on a node.
A lane that configures neither half gets the default whole; a limits-only lane
gets the default requests; a requests-only lane is rendered with exactly its
own requests plus the floored halves, so its pods
really do run limit-less by its own choice. Zero or negative CPU/memory
quantities are rejected before launch rather than floored into silence:
`ValidatePodResources` fires from both launch paths on a lane that declares
them, terminalizing the run `NeedsHuman` with reason `LaneConfig` before any
pod is created — a lane's sizing is an operator decision, and an operator who
wants the default omits the key rather than zeroing it (the render-layer
floor still backs callers that bypass launch validation). One consequence: a
limit below the floored default request (say `limits.cpu: 100m` on a lane that
sets no requests) renders requests above limits, which the API server rejects.
Requeueing cannot change a permanently invalid spec, so the rejection is caught
where it happens and the run stops rather than cycling claim, preflight, and
release on every reconcile. The secure path's dry-run proof is the primary
catch: it admits
the control, worker, and broker pods, and the probe pods too on the passes that
create probes live, so no pass creates a spec it has not proved. The secure
workload creates behind that proof return ordinary errors and rely on it; the two
creates a dry run cannot stand in for — the live probe create and the legacy
coordinator's own create — classify an `Invalid` where it happens. That class,
`PodAdmission`, terminalizes: the reconciler ends the run `NeedsHuman`
from both `LaunchSecure` call sites, recording `SecurePreflightFailed`, and from
the legacy launcher, which carries the cause in the run's terminal diagnostic
instead. A lane-sized pod in that class names something the operator can change;
a probe pod in it does not, because its sizing is an implementation constant, so
its rejection implicates the probe image or the cluster rather than the lane —
which is why the probe is in the class at all, and stopping is still right
there. One more verdict terminalizes: `ProbeIdentity` — the pod a node's
probe name resolves to is pinned to another node, so whatever it observed is
not evidence about the node under test. Its persistent causes — a 32-bit
digest collision in the probe tag, which re-pins the one shared pod to the
last node probed on every pass, or a foreign pod holding the name — outlast a
requeue, and the read cannot tell them from a stray pod a later pass's
delete-and-create would clear, so the run stops and names the probe and both
nodes rather than cycling probe phases indefinitely.
One more verdict terminalizes: `BaseUnverified` — a fix-pr run's launch could
not verify the base the pinned pull request names, so a coordinator launched
against the deployment default would repair the request under a base it does
not name. No retry can change what the request names, so the run stops and
names the request instead of launching against an unverified base. A transient
forge read that never completed is not that verdict: it proves nothing about
the base, so the claim is released and the run is retried.
The live probe phase proves the worker's deny paths and, on passes that
create probes, one allow path the broker itself requires: a broker-labeled
probe pod per eligible node carries the broker's component label, so the
broker's own NetworkPolicy — not an exception — is what the probe
exercises, and it dials the API server service on 443. The broker must
reach the API server by design (`read own pod` adopts the run binding
from the owner chain), so a deny there is the `BrokerEgress` verdict:
the environment's CNI classifies API-server traffic by a reserved
identity that vanilla NetworkPolicy `ipBlock` rules cannot match —
Cilium does this, and an explicit ClusterIP `ipBlock` entry drops the
same way — so the run namespace needs a companion CNI policy (for
example a `CiliumNetworkPolicy` granting `toEntities: kube-apiserver`
to the run's broker pod). Under kube-proxy networking the same
probe passes, which is why envtest and the deny probes never caught the
gap: the data path is environment-dependent, and the probe proves the
request at the request's scope.
Every other preflight verdict keeps the claim/release requeue, because
each of them clears on a later pass — a live probe can outrun the dataplane
programming of the NetworkPolicy the same reconcile just wrote, and an access
review can read an informer cache that has not yet caught up with a Role created
moments ago — so terminalizing them would strand a run that was always going to
succeed.
The claim/release requeue a permanent-class verdict keeps is rate-bounded. A
verdict outside the terminal classes — the broker's own grants
(`BrokerRBAC`), the operator's own grants (`OperatorRBAC`), the run
namespace's Pod Security label (`PodSecurity`), the admission proofs
(`AdmissionBroken`, `IsolationBroken`), the broker's own API-server
allow path (`BrokerEgress`), and the provider and policy verdicts
the launch path raises (`ProviderSelection`, `PolicyConflict`) — requeued as
fast as the API server allowed would churn the run through Pending and Claimed
several times a second, the retry churn #644 required to stop. The operator
records such a failure on the run itself:
`courier.misospace.dev/preflight-failed-at` carries the RFC3339 time of the last
failed attempt and `courier.misospace.dev/preflight-failures` the count of
consecutive failures, and the next attempt waits a delay that starts at 15s and
doubles per consecutive failure up to a 5m ceiling. The count is consecutive
because a launch that completes removes both markers again; that clear is
best-effort, so a clear that fails leaves the count where it was and the next
failure waits the next longer delay instead of starting over. The wait is
quiet: while it holds, the admission path neither claims the run nor writes
its status, so nothing wakes it before its delay is up, and a claimed run whose
rollback failed waits out the delay still holding its lane slot — the source
claim is back with the source unless the release itself failed, because the
rollback releases it before the status write that failed. The markers live on
the object, so a controller restart cannot turn the bounded wait back into the
churn. The arming path reads the failure count from the API server rather than
from the informer cache, so a cache that has not caught up cannot restart the
schedule at the base delay on every pass; the gate reads the markers from the
run the reconciler holds, so the wait begins once that reconciler observes the
arming write. The gate is armed before the claim is released, so a rollback
that fails still leaves the run waiting out the delay instead of cycling. The
bound is best-effort: a marker that cannot be written leaves the ordinary
requeue, and a marker the operator cannot read — the timestamp, or the failure
count that decides how long the wait is, whether it is missing, unparseable, or
not a positive number — is treated as no gate at all, because a gate that
cannot be read must never strand a run that could still succeed. No verdict
class changes: a failure that clears on a later pass still clears, and one that
never clears still retries — only not in a tight loop. An ordinary preflight
error is not gated at all, because the design classifies it as transient.
A permanent misconfiguration is only a verdict if the launch path can tell it
from a transient one, and the deployment's own facts are what tell it: the
operator's provisioning grants — the namespaced creates, the network-policy
updates that converge an existing policy to its rendered spec on every
provisioning pass (a policy provisioned before a rendering change must reach
that change, written in place so no moment passes in which a pod has no
policy, and rendered-whole so convergence cannot weaken a provisioned
boundary, #712), the deletes the secure
topology needs, the deletes the teardown path issues, the reads the secure
launch path makes on its own behalf, and
the cluster-scoped grants the proof itself uses — and the
dedicated run namespace's restricted Pod Security label are proven before the
operator creates anything, so a missing one of those grants or an unlabelled
namespace arrives as the `OperatorRBAC` or `PodSecurity` verdict the gate
bounds — including the grants the operator needs to ask the access-review
questions at all. Creating the topology first would surface the same
misconfiguration as a raw Forbidden from a create — an ordinary error, which
the design classifies as transient, so the run would cycle as fast as the API
server allowed. The broker's own grants are proven the other way round, after
the Role the run renders exists, because that check compares the live Role
against the intended one.
An access review is asked at the scope the request it stands for has. The
broker's TokenReview creation and the operator's own cluster-scoped grants —
the broker's ClusterRoleBinding create and delete, the node list, the run
namespace read, and the two access-review creates — are reviewed without a
namespace, so only a
cluster-wide grant can satisfy them: a namespaced Role authorizes a
namespaced review of a cluster-scoped resource, but never the cluster-scoped
request itself, and crediting one would let a run launch on an authority the
cluster would refuse. The SelfSubjectAccessReview the operator asks about
itself is a canary rather than a proof on a stock cluster, where the API
server's default `system:basic-user` binding already allows that create to
every authenticated subject. The proof covers what the secure topology's
creation and App-mode in-place rotation (#870) need plus the reads the secure
launch path makes on its own behalf: the run-namespace pod list it reads to
decide whether a replacement is due, the run's lane profile, the run's signing
secret, the credential source Secrets in the operator's own namespace, and the
run-namespace credentials Secret update App-mode rotation rewrites — reviews asked in the namespace the
reads target, since a grant scoped to one namespace never authorizes a request
in another — and the services the live probes read for their targets (the API
server in `default`, cluster DNS in `kube-system`, and the run's broker
service in the run namespace). The proof also covers the deletes the teardown
path issues, so a deployment whose Role grants exactly the proven set can
finalize a deleted run, not only launch a live one: Revoke removes the run's
broker Role, RoleBinding, and token-review ClusterRoleBinding by name, and it
deletes the bundle config ConfigMap on every run, skillless included, so that
delete is not gated on pins (#703). The remaining teardown deletes ride the
unnamed delete grants the provisioning proof already carries. Each of those
reviews mirrors the request it
stands for, name included where the request names an object: the pod review is
the list the real read issues — the launch path reads no topology pod by name
on this path — and the credential reads are reviewed by the Secret names the
persisted policy's registration carries, so the proof demands exactly the
authority the real requests need and a resourceNames-scoped Role granting
those Secrets satisfies it. A review proves a grant, not an object: a missing
signing secret or an absent lane profile still arrives as an ordinary error,
because requeueing can supply what a grant cannot. The proof also does not
reach the reads the broker and control binaries make after launch — those rest
on the broker's own reviewed grant set and the namespace/RBAC boundary
assumption.
The secure round is fenced before it terminalizes: a resumed launch
reaches the launcher with a live worker and a credentialed broker, and a
`NeedsHuman` run is no longer observed, so a fence deferred past that reconcile
would leave the untrusted executor running and the broker holding credentials
until the run's retention window ends. A fence that fails does not terminalize —
the claim is released and the next pass retries it — and the legacy path needs no
fence at all, since the create that failed left no pod to tear down. The sizing is
resolved once per launch pass, so the spec the dry run admits and the pods
created afterwards are one artifact rather than two reads of a lane that may have
moved. One lane-level value sizes every lane-sized pod on the lane; per-role
sizing is deliberately not modelled, and the probe pods above are the one
role-level exception.

`ciRepair` is the lane's mechanical-CI repair policy: the exact names of the
checks a lane is willing to have repaired, the repair budget one run may
consume, and the window that bounds how long a run may wait on CI. Check names
match exactly and case-sensitively — no globbing, no regex — so the policy
stays auditable and can never widen to a check the lane did not name, and an
AI-review workflow or a human review is not selectable by construction. An
absent policy, a policy naming no check, and a policy granting no attempt all
leave the repair loop disabled, and every run on the lane then behaves exactly
as it does without one. The deployment-managed lane config mirrors the same
field under the same bounds, so a bootstrap-managed lane can declare it
without drifting from the schema.

`escalation` is the lane's escalation policy: the target a run may hand an
unresolved design question to. The target is an opaque identity the source
resolves, so Courier never infers a lane, an agent, or a repository from it.
An absent policy grants no escalation: a run on that lane never offers the
`escalated` outcome, and an escalated declaration there parks exactly as it
parks a `needs_decision` one. The deployment-managed lane config mirrors the
same field under the same bounds, so a bootstrap-managed lane can declare it
without drifting from the schema.

Roles name whatever models the operator has configured — cloud (`anthropic/...`,
`openai/...`, `litellm-anthropic/MiniMax-M3`), local (`litellm/qwen3.8-27b`), or
a mix. A cloud lane's `framing` reads more like "capacity is elastic, fan out
freely" and it sets `concurrency` high; a local lane's reads "single card, keep
it modest" with `concurrency: 1`. Same schema, no local assumption baked in.

The manager can create and update deployment-managed LaneProfiles itself:
`internal/bootstrap` reconciles profiles from a YAML config file given by
`--bootstrap-lane-profiles-file`, labeling what it owns with
`courier.misospace.dev/bootstrap-managed: "true"`. This lets a GitOps installer
supply lanes without applying LaneProfile CRs beside the Helm release, where the
CRD may not be established when the CR is rendered. A same-name profile without
the label is never adopted or overwritten — the name collision surfaces as an
actionable error. Removal from the config intentionally leaves the CR in place;
there is no delete verb because active runs reference lanes. (#73)

An optional `suspended` field in the same config extends that ownership to the
`courier.misospace.dev/suspend` annotation. A declared value is authoritative:
`true` sets the annotation and pauses new work, `false` removes it, and a
conflicting manual edit to the annotation is reverted on the next pass.
Omitting the field leaves the annotation entirely operator-owned, so existing
manual suspensions and later manual toggles keep working; the reconciler
distinguishes an undeclared field from an explicit `false` and only removes an
annotation it was told to own. Suspension gates new work admission alone — runs
already admitted finish normally and capacity accounting is unaffected. (#987)

The Helm chart exposes the same seam natively: a `laneProfiles` value map
serializes into a release ConfigMap mounted into the manager and passed through
the same file flag, and the chart library's config-map checksum annotates the
pod template, so a values change rolls the manager on a normal upgrade. The
chart never renders LaneProfile objects, keeping the CRD-ordering hazard
structurally closed. (#74)

## Dependency cache for secure workers

Secure workers resolve Go dependencies only through a dedicated, read-only
module cache (`internal/dependencycache`, served by the
`courier-dependency-cache` binary and rendered by `secure.dependencyCache` in
the chart). The store is the Go module cache wire layout
(`<root>/<escaped-module>/@v/<escaped-version>.{info,mod,zip}`), populated
ahead of time with the ordinary toolchain from a trusted machine; approval is
exactly population — a module version is served only when its complete
artifact set exists in the store as ordinary files.

The cache performs no upstream I/O: the binary has no outbound HTTP client and
never fetches, fills, redirects, or proxies; a miss is answered locally with an
actionable 404 approval diagnostic that the `go` command surfaces verbatim. It
serves the read-only GOPROXY subset — `<module>/@v/list`, `<module>/@latest`,
and per-version artifacts — with `@latest` resolved by the go command's own
preference (highest release, then highest prerelease, then the chronologically
newest pseudo-version by `.info` time), so tagless modules resolve
`module@latest`. The handler is GET/HEAD only, unauthenticated (the network
boundary is the defense), ignores caller-selected headers, rate-limits per
source IP over a bounded address table, and bounds artifact sizes per type;
the version listing scans the `@v` directory under an entry bound with a
batched read and bounds the list response body, refusing cleanly when a
populated store exceeds either bound.

Store resolution is confined: requests validate as canonical escaped module
paths and versions and then resolve beneath the store root through `os.Root`,
with an element walk that refuses symlinks and non-directory or non-ordinary-
file elements — no request, hostile or from a mis-populated store, can reach a
file outside the store or redirect through a populated symlink. Listing and
`@latest` metadata reads travel the same bounded path under the `.info` size
bound. The approved request key appears in the request log: the documented
bounded exfiltration channel (HARNESS.md §2); `--log-requests=false` restricts
logging to denials and misses.

The chart renders the cache Deployment (distroless manager image, read-only
store mount, no service-account token, all capabilities dropped), its
ClusterIP Service, the store PVC, a token-less ServiceAccount, and a
NetworkPolicy admitting ingress only from `secure.runNamespace` worker and
control pods while denying all cache egress. The control pod's rebase
pre-flight bounded Go build check resolves the repository's modules through
this cache, exactly as the worker does: the operator pins the same
ClusterIP address into the control pod's `GOPROXY` (an IP literal, no DNS)
with `GOSUMDB=off`, and the control egress policy admits only that address on
the cache port. The operator's `--dependency-cache-service`
pin is rendered automatically, is mutually exclusive with an external cache
service, and must agree with the rendered Service port; release-identity
labels scope every selector, so two courier releases sharing a namespace
cannot route each other's workers to the wrong approved store. The store PVC
is ReadWriteOnce, so the cache is single-replica by construction: the chart
fails the render unless `secure.dependencyCache.replicas` is 1, because a
second replica's pod could not attach the store volume on another node while
the cache Service still resolved and the failure surfaced far from its
cause.

## Deployment-provided skill bundles

Skill bundles are deployment-owned directories of operator-authored skill
content — a `SKILL.md` plus optional assets — that the manager registers at
startup under stable logical names. The trust boundary has the same shape as
bootstrap lane config: registration runs only in trusted manager setup, from
a deployment-mounted YAML file (`--skill-bundles-file`), and CoderRun,
source, issue, pull-request, and model data can never register a bundle or
influence what a bundle's name resolves to. There are no runtime network
fetches; each registration resolves its bundle to an immutable content
identity — a deterministic, domain-separated `sha256:` digest over the
materialized tree, hashed in sorted relative-path order with per-file
lengths so equal bytes in different locations digest identically and any
content change, addition, or rename changes the digest. Registration grants
no shell, forge, or Kubernetes authority: skill bytes are untrusted data
exposed to workers later (#659).

Lane selection and per-run pinning (#658): a lane's `spec.skills` names
approved logical names only, never URLs or paths. On the secure path,
admission resolves the selection against the deployment registry and pins
name+digest per run into `CoderRunStatus.SkillPins` — set-once beside the
publication policy in one status write, so a crash never persists one without
the other. An empty selection pins as an empty (non-nil) set; nil means a
pre-contract run, which keeps its legacy no-skill state — it was admitted
before lanes could select skills, so it never acquires a pin and a
post-admission lane edit cannot add skills to it.
Relaunch re-verifies every pin against the registry and fails closed
(`SkillPinConflict`) on a dropped name or changed digest — substituting newer
content would silently rewrite what the run was admitted to load — and the
verify path never re-reads the lane, so a lane edit never alters a retained
run's resolved skills. An unknown or malformed selection fails admission
closed (`LaneConfig`); a deployment registering no bundles fails closed on
any lane selecting skills. The pinned set travels to the control pod as
`COURIER_SKILLS_JSON` (name+digest pairs from run status, never the live
lane). A registered bundle shadows a same-named repository-local skill —
deployment-owned configuration wins deterministically; `skills.Overlay` is
the tested precedence rule the #659 loader applies, and it names the
shadowed skills so precedence is visible rather than silent. Registry
content is
deployment-controlled and never fed from CoderRun, source, or model data.
The legacy launcher has no registry seam and rejects a skill-selecting lane
outright (`LaneConfig`). Harness loading of the pinned bundles (#659): the
operator materializes each pinned bundle into a per-run ConfigMap and mounts
it read-only into the run's control and worker pods at the registered
absolute source path, and writes the run's bundle config into a second
per-run ConfigMap mounted at `executor.SkillBundlesConfigPath` (the path the
operator renders as `COURIER_SKILL_BUNDLES_FILE`). The control pod
re-resolves each pin against that config, reads the bundle's files through
the mount, and requires the recomputed digest to match, failing closed
before the coordinator's first model request on a missing, drifted, or
oversized mount. The operator owns the materialization because it renders
the run's pods: a deployment cannot mount content into them.
The registered source path is the mount path inside the run's pods, so it
has to be mountable. The path must be a clean absolute path, no two bundles
may share or nest one path, and no bundle may sit at a path the operator's
own pods own: the workspaces, the control runtime, the toolchain cache and
its read-only reference, the control's credential mounts, the bundle config
directory, and the image-owned toolchain and entrypoint directories a bundle
mount would hide. A bundle at one of those paths would shadow the operator's
volume, and a bundle at a path above one would shadow it too. The source is
normalized once at the registration boundary, so one location has one
spelling in the registry, in the pod mount, and in the rendered run config. A
colliding registration fails manager startup explicitly, and the
materialization and the pod render reject the same configuration, so a run
never comes up with a shadowed or duplicated mount.
Repository-local skills discovered under `.agents/skills/<name>/SKILL.md` of
the integration checkout compose with the pins through `skills.Overlay`;
malformed repository-local documents are quarantined and reported, never
run-ending, because repository content must not park a pinned run. The
visible set and each skill's rendered material are bounded. Roles see a
bounded index pinned into their system messages and load full instructions
only through the trusted `skill` tool, which serves verified content as data
and executes nothing — a skill's scripts run only as ordinary untrusted
worker shell, with assets exposed to the worker as read-only mounts at the
same registered paths. The loaded view emits as the `skills.loaded` run
event; every incarnation re-verifies the same pinned identities, so restart
and resume load identical pinned content.

Resolution contract: the registered source may be a symlink (kubelet
ConfigMap/Secret projections place per-key symlinks and a `..data` ->
`..<timestamp>` chain at the mount root), and resolution lands on the real
content directory via symlink evaluation — the timestamp lives only in the
resolved root path, never in relative paths, so digests stay stable across
kubelet remounts that only change the timestamp name. Everything inside the
resolved root must be a plain directory tree: any symlink inside is
rejected, which closes the traversal-escape class by construction since the
walker only yields paths under the resolved root. A bundle must carry a
non-empty `SKILL.md` at its root and is bounded at 512 files and 8 MiB.

Restart and failure semantics: the same bytes produce the same registration
on every restart, and a malformed config, missing source, or invalid bundle
fails manager startup explicitly — the registry never silently omits or
degrades an entry. The chart serializes `skillBundles` values into a release
ConfigMap mounted beside the manager and passed through the same flag,
mirroring the lane-profiles transport.

## Operator console

The operator console (`internal/console`, served by the standalone
`courier-console` binary and enabled by `operatorConsole.enabled` in the
chart) is a server-rendered interface for authenticated operators. The shared
layout offers the deployed build's corresponding source at public GET /source;
read, contribution and metrics MCP HTTP responses advertise the same source
via a Link header (rel="source"). Official release manager and console binaries
embed the revision-specific source archive URL; custom builds configure
COURIER_SOURCE_URL. The endpoint exposes no operator state or credentials.
See [licensing](docs/licensing.md). The console is
deliberately independent of the manager and of the Kubernetes API: beyond the
standard library, its production imports are the stdlib-only
`internal/sourceoffer` helper and — for the OIDC authentication mode alone —
`github.com/coreos/go-oidc/v3` with `golang.org/x/oauth2`, because provider
discovery and ID-token verification are delegated to a maintained library
rather than hand-rolled. It never talks to a cluster and reaches the operator
read API over fixed GET paths plus one composed run-detail path. The run explorer reads the
read API's paginated run projection (`/v1/runs`, issue #825) and renders it
server-side, so filters and pagination are GET query state and every view is a
shareable URL. The console stays server-rendered, but now ships a small
same-origin theme controller from the vendored Misospace design system (see
[Misospace design system](docs/misospace-ui.md)); no data, filter, or
navigation logic runs in the browser. The explorer consumes the
enriched list contract (#885): it offers every run-list filter (`lane`,
`source`, `phase`, `repo`, `mode`, `ref`, `attempt`, and the inclusive
phase-age window) as validated query state and renders each row's attempt
class, work identity, activity and heartbeat freshness, coordinator presence,
publication and CI-park state, retry record, and compact terminal cause, each
absent value as a dash and each unknown as its own word. The read model
projects no forge URL, so the explorer composes an outbound issue or
pull-request link only from a repository that passes the strict `owner/name`
shape and, when `--forge-base-url` is set, that configured origin; with no
origin it shows plain numbers, and a projected value can never steer a link
destination. The overview page (#824)
consumes the namespace summary, lane health, and source health projections
(`/v1/overview`, `/v1/lanes`, `/v1/sources`) and renders run totals with
phase drilldowns, a lane table with capacity, reservation, and cooldown
state, and a source table that distinguishes the last recorded success
(latest `Done`/`AlreadyDone` finish) from the last recorded failure (latest
`Failed` finish). Degraded states never render as healthy, data the
projection cannot supply reads Unknown, Unsupported, or an explicit
"no … recorded", and a failed projection states itself as an outage instead
of an empty namespace. The page reloads on a bounded meta-refresh interval —
never through JavaScript or a Kubernetes watch — and stops polling when the
backend is unconfigured. The run-detail page (#826) reads the single-run
projection (`/v1/runs/{name}`, still one named Get behind the read API) and
renders the run's identity, the allowlisted status blocks (heartbeat,
admission, checkpoint, publication, CI park, lifecycle report, source attempt,
coordinator diagnostic, reap, workspace safety), and a bounded event timeline
derived only from recorded status timestamps (at most the newest
`readapi.MaxTimelineEntries` entries, omission explicit, truncation stated).
Every entry carries its own source of truth — the run-object field path that
holds the stamp and which authority writes it — and the payload states the
projection's own observation instant separately, so "the event happened at X" is
never read as "the read model observed the run at Y". A 404 is a not-found state
with a link back, never an error box, and the reap block lists the single-object
hold reasons a terminal run cannot be reaped yet, mirroring the controller's
gates: phase eligibility, the retention marker, the phase retention window and
the expiry it implies, report settlement, outstanding CI settlement or park
release, an outstanding retry, and the capacity-recovery ownership hold whose
unsafe-workspace case the controller itself records. The per-repository audit
floor compares other runs and is never derivable per run; the payload states
whether the run's phase is governed by it, and the page names it only for those
phases rather than implying a hold that cannot apply. The source-attempt block
states the explicit-retry posture in a closed derived vocabulary
(`no-retry-request`, `retry-requested`, `retry-requeued`, `retry-moot`,
`retry-refused`, `retry-state-unknown`) with the record's request and
settlement times, the refusal reason when one was recorded, the repair attempts
used and the lane repair budget (present only while the run still carries a CI
park or repair record, since the controller clears both when a park ends or is
abandoned), and whether the source lifecycle report has settled. A stopped run
reads as owing a report (`report-outstanding`) only on the phases the controller
holds for one; a Done run is reaped through its source resolve, not the report
gate, so it never reads as owing a report. The retry record's request ID and the
source attempt identity are source receipts, so presence, state, timestamps,
and the bounded refusal reason are all the projection serves: an operator
reads which settlement a record is in and never gets a receipt handle. A
state or reason this vocabulary does not know reads as unknown, and a repair
count the run never recorded stays absent rather than zero. The detail also
projects an opaque lineage digest per guarded action (`actionLineage`) so a
confirmation can bind to the request lineage it saw without exposing the raw
request ID. The detail projects the live soft-stop control record — requested,
acknowledged, or none — so the guarded control's state is readable without a
mutation, and the raw request ID stays a receipt there too. The console still
probes the read API's `/healthz` path for the page backend note when
`--backend-url` is configured.
The console additionally carries a bounded
contribution form, a mutating, credentialed
outbound-HTTP surface that submits server-side through the operator's
contribution admission API under a file-mounted bearer token. The form is
token-mode only and uses session-bound CSRF; a per-browser signed intent
cookie carries the idempotency key across reloads, retries, and console
restarts, and it is bound to the submitted content. Every submission that
reaches the admission call commits and flushes the signed intent cookie
first, so a lost response or a restart mid-submission still leaves the browser
holding the key and an identical resubmission replays it instead of minting
a new one that could duplicate an admitted run. A submission whose content
differs from a still-unsettled attempt already in the cookie is refused
before any key is minted or any admission call is made, because the
browser's single durable key slot belongs to that attempt and a newly
minted key would have no durable home. The operator resubmits the earlier
content unchanged, or abandons that attempt through the explicit "start a
new contribution" action, which clears the cookie and frees this session's
key slot settled or not, so resubmitting identical content afterwards mints
a fresh key and requests genuinely new work: the explicit action is what
distinguishes a deliberate new attempt from retrying a settled one, which
needs no action because the retained cookie replays its key. Only a settled
or abandoned slot lets different content start a new attempt. The minter's
retained slot is keyed by session and content digest, never by digest alone:
identical content arriving from a different session with no intent cookie is
an independent submission and mints its own key, so one session's key or
settlement can never describe another session's live attempt (settlement
records are per key);
a later page view rewrites
the retained cookie with a signed settled flag while this console holds the
settlement record (the definitive response has already flushed its headers),
so an identical resubmission replays the settled key even across a restart;
a restart first leaves the attempt looking unsettled until an unchanged
resubmission re-settles it. The console runs with exactly one replica — the
chart fails renders that set more, scale it, or roll it without recreating
it — because attempt state is per-process. An uncertain outcome clears the record so a
replayed key stays retryable. The cookie signature uses the
session key: rotating that key discards an unsettled attempt. The console
claims "nothing was admitted" only for failures proven to precede sending the
request (DNS or dial phase); timeouts and server errors stay "may have been
admitted".
The console also carries guarded retry and soft-stop controls for one named run
(#828), a second mutating, credentialed outbound-HTTP surface. It posts to the
operator's semantic action API (`operatorConsole.actions.url`, a file-mounted
`--actions-token-file` bearer token that is a credential separate from the read
API token) over two constant paths composed only from a validated run name:
`/v1/runs/{name}/retry` and `/v1/runs/{name}/soft-stop`. The console reimplements
no retry or stop lifecycle: the operator action API stays the sole authority on
eligibility, idempotency, source fencing, and supersession, and returns the
controller-owned record. The controls are offered only in token mode, and
every submit verifies the session CSRF token. Each control is a
two-step flow: a GET confirmation page re-reads the run and shows its namespace,
phase, and identity, and only then presents a POST that records the request. The
namespace reaches the action API only from a fresh server-side read of the run,
never from the browser, so a crafted form cannot aim at another namespace. Each
confirmation mints one opaque request id and embeds it in the form; a double
submit replays it (an idempotent `already-requested`) and a fresh confirmation
mints a new one, while the action API's own request-id keying is what keeps the
durable intent. The form also carries an opaque precondition whose generation is
capability-negotiated against both services that can lag: the read model's
`actionLineage` block names the request the confirmation binds, and the actions
API's `GET /v1/capabilities` report says it understands the versioned token at
all. The token is versioned (`v2:`) over the run's phase, restart count, head,
phase-entry stamp, and the action's request lineage only when both answers are
positive; when either is definitively not — an older read model that sends no
lineage, or an actions API that answers the probe with a lower precondition
version or no capabilities route — the legacy attempt-only token applies,
because a versioned token sent to an actions API that predates it is refused
as a precondition mismatch no reload recovers. An inconclusive probe (a
transport error, a 429 or 5xx, or a malformed report) is not cached and is
not read as legacy: no confirmation form is offered while lineage is present
and the version is unknown, so a legacy token cannot be minted against an API
whose versioned support is unproven and stay submittable after it recovers;
the next render retries the probe. The submit re-verifies the submitted
token against its own fresh read, sends it verbatim, and refuses a
target that moved on in the interim — including a relaunch that keeps
the phase — before any call reaches the action
API, while a double submit of the current request still reaches the action API
and replays idempotently. The checked token also rides on the action request,
and the API recomputes the same digest from its own authoritative read before
writing — over a shared dependency-free package, so the two sides never drift —
and refuses a target that moved on in the gap between the two reads or a
delayed duplicate of a superseded request (`409`, `stale-target`); idempotent
replays answer before that check. The binding is a change detector,
not an eligibility judgment: the console still never pre-rejects on its local
phase view, and the API's own guards remain the sole authority. The retry offer
additionally follows the durable retry record — a run whose posture says it
already launched its one replacement is not offered a retry, matching the action
API's categorical refusal — and the read model's control projection lets the run
detail report the live soft-stop record, requested, acknowledged, or none, so an
uncertain result can be checked by reloading the run. A record is reported only
while the soft-stop annotation still carries its id, so a superseding annotation
never shows the predecessor's acknowledgement as the current one. An annotation
without a matching record reports the pending state — recorded, awaiting
projection — never an absent request, unless settled memory names it: an
acknowledged annotation a relaunch cleared is no live request, and one a
relaunch voided reports as disarmed, never pending. An action response reports
a projected record only when it belongs to that request: a superseding call
answered before the controller projects the new record reports no record, never
the predecessor's. The console never
pre-rejects a submitted action on its local
phase gate — it surfaces whatever the action API answers: `requested`,
`already-requested`, `superseding`, or `refused` with a bounded reason — and never
claims the retry requeued a run or the stop happened. A reply the console cannot
read as one of those (a refused credential, a namespace outside the operator, a
missing run, a rate limit, an unreachable or failed action API) renders its own
message, and an action API that does not answer reads as unknown with an
idempotent-retry note. The actions pair is validated fail-closed at startup (half
a pair is a construction error), and the chart refuses the pair in header mode and
when the manager serves no operator action API. The console never edits a run
object or offers a generic write: a control records a request through the same
operator-owned annotation ingress the kubectl path uses.

The console decodes each projection into its own view types rather than
importing `internal/readapi` — production code never imports that package;
only tests pin the mirrored path and kind constants against it, and the action
client likewise pins its composed paths and result words against
`internal/operatorapi` only in tests — so the
no-external-dependencies boundary holds and a projected field reaches a browser
only through that decode. The read API
bearer token (`operatorConsole.readAPITokenSecret`, mounted as a file and
passed as `--readapi-token-file`) is optional: with no token the console still
serves its pages and the unauthenticated health probe, and the explorer states
that it is not configured rather than sending an unauthenticated projection
request. The list paths are constant allowlist entries and only the run-list
query string varies; the run-detail path is composed only after the requested
name passes DNS-subdomain validation, so no browser-controlled value can
redirect a request to another path or host. Secrets, including the contribution,
actions, and read API tokens, travel as file paths read from mounted Secrets,
never environment values.

One authorization model: every authenticated identity is an operator, and
`IsOperator` in `internal/console/auth.go` is the single seam where a
future per-identity policy lands. Token mode (the default) exchanges a
shared operator token for an HMAC-signed session cookie backed by an
in-memory store (12-hour TTL; a console restart signs everyone out), and
wrong-token attempts on `POST /login` are throttled per client — five
failures per fifteen-minute fixed window, then 429 with Retry-After and the
login form again with the wait until that window ends — so guessing the shared
token is never free. The retry check, the CSRF gate, the token comparison, and
the success/failure accounting for one client key run inside one critical
section, in that order, so a throttled request is refused before its CSRF
token is examined and a CSRF refusal costs no attempt. The section is sharded
by client key so a flood from one client cannot queue unrelated logins behind
it. The client key is the TCP peer unless `--trusted-proxy` names the proxy
network in front of the console, in which case the rightmost non-proxy
`X-Forwarded-For` hop keys the throttle: an unnamed peer's forwarding
header is never read, and a named network makes that header trusted, so
the knob shrinks the shared-bucket lockout rather than the peer trust.
The attempt table is bounded: expired windows are swept on every write
and a full table evicts nothing — an entry's presence is what denies, and
evicting one hands a throttled client its budget back (#966). Failures
from client keys a full table cannot track count into one shared overflow
window, so untracked clients share a bounded guess budget instead of
comparing for free; a correct token from an untracked address is refused
only after that shared budget is spent, never by fullness alone. The
shared window is not reset when the table frees slots: it lives for its
whole fixed window whatever the table holds, so a table that empties and
refills inside that window keeps the budget already spent. An untracked
address is refused only while both conditions hold: the table is full and
the shared window is spent; a freed slot admits untracked failures into
their own windows again. Clearing the budget on freed slots would let a
spray reset it by emptying the table between guesses. The dependency
cache's per-IP table keeps its arbitrary eviction: it meters cache reads,
not an auth boundary. `--login-rate-limit=false` opts out for a console
behind a proxy that already throttles, and
`--login-rate-limit-attempts`/`--login-rate-limit-window` bound the posture
within 1..1000 and 1s..24h. The console warns at startup when the throttle is
on with no named proxy, and the chart's `operatorConsole` note names the
residual. All of these reach the chart through
raw `controllers.console.containers.console.args`. Header mode takes the
identity verbatim from one configured trusted-proxy header,
so the mode is only as strong as the network that carries it, and the chart
enforces that precondition instead of documenting it: header mode fails the
render without `operatorConsole.auth.headerAllowedPeers` and pairs with a
chart-rendered NetworkPolicy that selects the console pods, declares
`policyTypes: [Ingress]`, and admits only the configured peers on the
console port, so a workload elsewhere in the cluster has no route on which
to forge the identity header. The effective auth mode is recomputed from
raw `controllers.console` args, so an operator-supplied `--auth-mode=header`
override can never drive the binary past the guards or the policy.
Enforcement presumes a CNI that enforces NetworkPolicy, which the docs
state; a hostNetwork proxy cannot be a peer and needs a companion ipBlock
policy. Token and oidc modes render no policy: they authenticate over the
wire, not network position. OIDC mode (#1059) runs the authorization-code
flow with PKCE, state, and nonce against a standard provider
(`--auth-mode=oidc`, Authentik-compatible): discovery and ID-token
verification — issuer, audience, signature, expiry — go through go-oidc,
the nonce is checked against the pending authorization, and the verified
subject becomes the session identity. Authentication alone is never
authorization: an explicit subject allowlist or a group claim with allowed
groups must be configured, and every configured source must pass — an
identity failing any of them gets the forbidden page, never a session. The flow reuses the signed
session-cookie boundary, CSRF-verified sign-out, and the 12-hour session
lifetime; pending authorizations are bounded, single-use, and expire in ten
minutes, so replayed and stale states are refused, a validated provider
denial consumes its entry instead of holding a slot, discovery, key fetches,
and the code exchange run under bounded timeouts, and no failure falls back
to token or header sign-in. The issuer, every endpoint discovered from it,
and the callback URL must use https — the one exception is loopback, whose
traffic never traverses a network — because the client secret travels to
the token endpoint, the signing keys come from the key endpoint, and the
authorization code rides the callback; the chart refuses a plaintext issuer
or callback at render time. A discovered endpoint must carry an explicit http
or https scheme: a schemeless value like `//127.0.0.1:8443/token` parses with
a loopback host, so the loopback transport exception would accept it, yet every
fetch of it fails and sign-in would break only at the first attempt. A
discovered endpoint that carries a URL fragment
is refused at construction: oauth2 appends the authorization parameters to the
raw endpoint string, so the fragment would swallow them and no sign-in could
complete. Provider HTTP traffic runs under one
bounded client, which also bounds go-oidc's background JWKS refreshes that
outlive the request context, and refuses provider redirects that would
leave https for a non-loopback target or move the sign-in off the origin of
the endpoint it contacted. Each pending authorization is bound to the
browser that started it with a short-lived transaction cookie validated
before the state is consumed, so a callback URL presented from another
browser cannot complete the flow (login CSRF); the pending table also
bounds the authorizations one client key holds and evicts the oldest
entry on overflow rather than refusing starts, so an unauthenticated
client cannot fill it and lock every other sign-in out. The client key
is the TCP peer unless --trusted-proxy names the deployment's proxies; the
console warns at startup when the key degenerates to the peer, so every
client behind an unnamed proxy shares the bound. Allowlist entries cannot
be blank or contain the comma that separates them. The flow accepts no
browser-controlled redirect target: the configured callback URL must name
the console's fixed
`/auth/oidc/callback` route. The console is read-only in oidc mode — the
contribution form and the other POST surfaces stay unavailable — and the
chart fails a render that pairs the contribution or actions credential
with oidc mode.
The chart validates the oidc configuration at render time with the same
fail-closed rules as the binary's startup, mounts the session key and the
client secret into the console container only, and follows the effective
mode from raw args like every other mode.

The `Secure` cookie posture is configured, never inferred: every supported
deployment terminates TLS at a proxy whose hop to the console listener is
plaintext HTTP, so inferring from the listener would leave the flag
permanently off. `Secure` defaults to true on the session cookie, the
contribution-intent cookie, and their mirrored clearing cookies (a browser is
not guaranteed to remove a cookie whose attributes differ from the one
`Set-Cookie` replaces), and
`--cookie-secure=false` (`operatorConsole.auth.cookieSecure=false`) is the
only opt-out; the chart renders the flag explicitly so the posture is
visible in the Deployment. The listener is bounded by fixed
read-header/read/write/idle timeouts. With the chart's default values
(`operatorConsole.enabled=false` and no `controllers.console` block) the
chart renders exactly what a headless release rendered before: no second
controller, no console Service, no new flags, and no policy.

The console adds a contribution status view that reads
`GET /v1/contributions/<run>` on the contribution listener. It sends the
separate status-read bearer token — the same token the Secret named by
`contributeAPI.readKeySecret` holds — as `--contribute-status-token-file`
beside `--contribute-status-url`, not the operator read API token or the
admission token. A status-read token cannot
admit a contribution, and an admission token cannot read status. The chart sets a status URL only when the
manager can answer it: the render fails unless the manager starts its listener
with a bind, an admission key, and a read key, so the console is never pointed
at a listener that serves no reads. The render also fails on every release,
console live or not, when the read credential names the same Secret entry as
the admission credential, because one entry authenticating both jobs exits the
manager at startup. Manager args the flag parser refuses — a bare trailing
flag, a malformed flag, or `-h`/`--help` — fail the render on every release
too, for the same reason. The check
reads the manager args this release renders: a status URL reaches that manager
directly or through a proxy in front of it. The page
renders recorded state only: each phase maps to one honest word, `unknown`
stays unknown, and an unrecognized phase shows its raw word marked unknown. It
never calls a published pull request or a `Done` run merged or successful,
because Courier opens pull requests and does not track merges. It links a pull
request only for a credential-free `https` URL and renders every other value,
and every user or model string, as escaped text. A successful read stores a
bounded history of namespace-and-run pairs in an HMAC-signed, `HttpOnly`,
`SameSite=Lax` cookie of links only, and header mode has no session key so it
keeps no history. A meta-refresh tag reloads the view: fast when active, slow
when parked, off when terminal or static, and a slow backoff after a failed
read.

## Reconcile loop

Two operator releases may run side-by-side on one cluster (a native canary
beside v1). Each deployment declares an ownership boundary: `--owned-namespace`
(repeatable) lists the run namespaces it reconciles, and reconciling a CoderRun
outside that set is a strict no-op ahead of any read or write — no status
write, no source call, no pod or Secret access, no finalizer release, no
retention. The defaults keep a single-controller install's admission behavior
unchanged: a secure controller owns exactly its `--run-namespace`, so a run
outside it belongs to another deployment and is left alone rather than
terminalized, while a legacy controller with no configured list owns every
namespace. The manager's informers, the capacity and retention gauges (which
for a secure controller therefore report only the run namespace), and the
discovery-namespace startup check follow the same boundary; preflight reads of
Nodes, Namespaces, and cluster Services go through the uncached API reader,
which is not namespace-restricted. The evidence intake applies the same boundary to inbound
captures: with the ownership set configured, an authenticated capture naming a
run outside it is refused before anything is persisted, so a key shared
across releases cannot turn one release's intake into a writer in another's
namespaces.

The manager's cache informer-caches only CoderRun, LaneProfile, and Pod,
namespaced to the watched namespaces wherever an ownership set is configured
— with no ownership set the cache is unrestricted, the single-controller
default. Every other kind — Secrets, Services, ServiceAccounts,
NetworkPolicies, RBAC objects, Namespaces, Nodes — is read point-wise
through the uncached API reader (`SecureControl.reader`), never through the
cached client. The chart's grants are what make that boundary load-bearing:
list and watch for the three cached kinds, list without watch for Secrets,
Services, ServiceAccounts, NetworkPolicies, and the RBAC objects, get and
list for Nodes, and get alone for Namespaces. A read of any other kind
through the cached client would therefore lazily start an informer that can
never watch — its initial list pulls every object it listed into the
operator's memory, and it relists forever. The manager's client excludes the
get/list-only kinds from cached reads (`cacheopts.UncachedReadObjects`,
#647), so such a read is served straight from the API server even without
the routing; routing the secure path through the uncached reader keeps it
correct independently of that exclusion, and each is pinned by its own test.
`DefaultNamespaces` bounds such
an accidental informer for a namespaced kind to the watched namespaces; a
cluster-scoped kind (Node, Namespace) stays cluster-wide, which is why the
live-probe Node List goes through the uncached reader. Writes stay on the
cached client, because creates, patches, and deletes never start informers.

Operator sizing follows from that boundary: the operator itself needs only
small memory — the prior v1 operator measured ~22Mi point-in-time (#642) —
and the chart's 128Mi default remains the sizing anchor. The boundary is
measured, not assumed: against a real API server holding a Secret
population, repeated secure provisioning passes and the preflight reads they
reroute start no informer — no watch is issued for a kind the cache does not
inform — and leave the operator's live heap below half that population
(the measured delta was zero), while one cached Secret read starts the
informer that pulls the whole population into memory. The residual limits
are API-server load rather than memory: uncached point reads issue per-pass
Gets against the API server, and the live-probe preflight issues one
legitimate cluster-wide Node List per launch pass.

- **Pending** — created by a source. The operator checks the lane's `concurrency`
  against admitted (`Claimed` + `Running`) runs on that lane. Over capacity → stays Pending (this is the
  concurrency limit; a count, no slot object). Under → proceed.
- **Claimed** — the source adapter claims the work (dispatch: claim +
  status=in-progress; label/cron/cli: no-op or equivalent). Branch name derived.
  If the pod then fails to launch, **release the claim** — never strand work as
  in-progress. A launch whose create collides with an already-occupied
  coordinator pod name (`AlreadyExists`) is verified before it may count as
  success, against the API server's current state rather than the informer
  cache: the collision resolves to an idempotent, no-second-charge launch
  **only** when the existing pod carries a controller `OwnerReference` whose
  UID is the run's and is not being torn down. Every other shape — a failed
  verification read (NotFound, transient, Forbidden), a terminating pod, or a
  pod not bound to this run's UID (foreign, or a live coordinator left by a
  deleted-and-recreated same-name run) — surfaces as **provisioning in
  flight**: the run stays **Claimed** and requeues, and `Running` is never
  written over a slot not verified as a live, run-owned pod. The wait rides
  the pod's delete event with a bounded requeue as the backstop. A run-owned
  pod being torn down is the one shape with a wall-clock bound: once it has
  been terminating longer than the provisioning-collision grace (default 6h,
  `--provisioning-collision-grace`), the run terminalizes **NeedsHuman**
  recording the blocking pod's name and UID in a
  `ProvisioningCollision` status condition — terminal phases do not consume
  lane capacity, so a stuck deletion cannot pin a slot forever, and the pod
  itself is never deleted by the operator. The other shapes keep the
  unbounded requeue. This mirrors the secure topology's in-flight signal for
  a terminating control pod rather than inventing a second shape (#217).
- **Running** — pod launches: ephemeral workspace, clone, **adopt the branch if it
  exists and base-sync first**, inject LaneProfile framing + roles, wire the MCP
  tools, set log level from `debug`. A workspace that is not empty when
  preparation starts — a leftover an earlier attempt left in the pod's volume —
  is rebuilt rather than reused: preparation clears the directory and clones
  afresh, so nothing local survives it, a stale merge of the wrong base
  included. For a fork PR the workspace's `origin` is
  the fork and base-sync fetches a second fetch-only `upstream` remote pointing
  at the base repository, so the merge-before-work invariant always merges the
  real base rather than the fork's possibly stale base branch. The target
  harness commits per brief and
  writes heartbeat and checkpoint to status; the legacy bootstrap does not
  populate these fields (#102). The executor classifies its declaration against
  the world before the run terminalizes: exit `0` (`changes`) reaches
  **Verifying** only when the coordinator validates integrated work locally,
  fixes failures, and committed work is reachable from the run branch; work
  committed elsewhere is not success.
  Exit `2` reaches **NeedsHuman** for a `needs_decision` declaration and the
  recoverable **BlockedExternal** phase for a `blocked_external` declaration;
  an `escalated` declaration on a lane that grants an escalation target also
  reaches **NeedsHuman**, with the escalation recorded on the run (#930);
  exit `3` (`no_change_needed`) parks **NeedsHuman** for the legacy shim's
  resolve-issue run — the shim records no durable close proposal, so the
  conclusion holds as evidence-incomplete with the hold explained on the work
  item, never a PR-less `in-review` state (#720) — and
  is settled against the world through **Verifying** for fix-pr.
  Other failure exits reach **Failed**. When no outcome is declared, recoverable
  endings — uncommitted changes, commits off the run branch, or no commit and no
  workspace changes — resume the same session with a short state message, up to
  `COURIER_MAX_CONTINUATIONS` times (default 3). Invalid, zero, or negative
  values use the default; any positive value, including 1, is accepted. A
  no-progress guard terminates earlier as **Failed** with reason `looping`
  and the state history; reaching the continuation cap also terminates as
  **Failed** with reason `looping after N continuations` plus the state
  history. Both spend the run's own bounded continuation budget. Neither is a
  decision that the coordinator asks a human to make. Both settle as the
  operational failure outcome. Without a captured session,
  undeclared endings fail as incomplete. A crash resumes the session
  with exponential backoff (default 5s, `COURIER_RESUME_BACKOFF_SECONDS`),
  sharing the same budget, before the run transitions to **Failed**; a crash
  before any session ID is observed transitions to **Failed** immediately. A
  child exit code alone is not a declared outcome. A pod death or heartbeat
  stall relaunches/resumes it; a crashloop reaches NeedsHuman.
- **Verifying** — no coordinator pod or liveness meaning. The operator polls
  the external PR and CI world indefinitely, with a reconciliation cadence and
  no deadline, unless the lane declares a mechanical-CI repair policy, in which
  case the park window bounds the wait. Observer errors remain Verifying and
  requeue. The poll reads the run head's pull requests through the
  identity-checked forge listing, so a record whose base or head repository
  identity differs from the run's — a
  same-owner fork claiming `owner:branch` — and a response carrying no
  repository identity at all both fail the poll closed: they are the same
  unverifiable world as a read error, never a "no pull request" claim
  published as this run's state (#365). A missing observer
  or missing/draft PR reaches **NeedsHuman**. A failed check on a fix-pr run
  reaches **Failed** so its source can apply its retry policy. A resolve-issue
  run whose published PR has stable, confirmed red checks reaches **HandedOff**
  rather than sitting in **Verifying** forever: the PR was published but
  external verification did not pass, so the source's independent PR-repair
  mechanism takes over using the carried PR identity. Queue-backed PR-fix
  sources issue another attempt under their existing cap. A PR with no checks or
  pending checks remains **Verifying**; the PR is persisted.

  Green is declared only from **two consecutive all-green observations of the
  same check set**: every all-green observation records a compact fingerprint of
  the check identities (head commit plus sorted check names) on
  `status.checkFingerprint`, and an observation may transition to
  **AwaitingReview** only when it matches the previous all-green observation's
  fingerprint. Any pending or empty observation clears that recorded candidate —
  checks that have not registered yet can still appear at any later poll, so a
  pending observation can never pre-settle an identity — and a changed set (a
  new check, a new push) resets it the same way. A partial snapshot cannot pass.
  The source becomes `in-review` with the transition.

  Red settles symmetrically. A fully-failed observation records the compact
  identity of the check set on `status.failedCheckFingerprint` — the same head
  plus sorted check names, independent of check state — and a **second
  consecutive fully-failed observation with the same fingerprint** moves a
  resolve-issue run to **HandedOff**. A pending or empty observation clears both
  candidates; a changed check set resets the red candidate; an all-green
  observation clears the red candidate and starts or continues the
  two-consecutive-green settle. A red check combined with any pending check is
  not fully-failed and does not settle. On settle the run preserves `status.pr`
  and the head/check identity and publishes **no source `State` transition** —
  neither `in-review` nor `needs-human` — and exactly one lifecycle report:
  `handed-off`, carrying the observed PR and the reason `external verification
  failed`, under the run's stable `coderun/<namespace>/<name>/HandedOff`
  idempotency key, with the run UID appended when set. A failed report leaves the
  run **HandedOff** and is retried on
  a later reconcile with the same key. Verifying does not consume LaneProfile
  execution capacity; the source remains `in-progress` while polling and
  publishes `in-review` after stable green observations. Fix-pr attempts receive
  `failed` if checks turn red; a resolve-issue run hands off to **HandedOff**
  instead.

  A lane that declares a mechanical-CI repair policy replaces that grading path
  with the park-and-resume path, and only for observations that are not already
  terminal: a merged pull request still reaches **Done**, and a missing or draft
  pull request still settles the way the ordinary path settles it. The park
  owns every other observation it can attribute to the run's own published
  head — a head the run cannot account for leaves the ordinary path to decide
  until a park record exists, and fails the run closed to handoff afterwards.
  It establishes or advances the park record on that head, classifies the check
  set, and then either holds the run — a configured mechanical check is still
  pending, on the park cadence and inside the park window — resumes it, when
  the settled-failure, capacity, and budget conditions all hold, or finishes it
  without waking the coordinator. A resume consumes the attempt in the same
  status patch as the phase change back to **Claimed**, which reacquires the
  lane slot the repair needs and makes the next reconcile launch a coordinator
  for the same run; the resumed coordinator receives the bounded repair contract
  in its goal. A lane that declares no policy takes none of this path: its runs
  are graded exactly as above.
- **AwaitingReview** is terminal for this run. For a PR, human merges → a slow,
  bounded world observation (#250) reads the run's **exact recorded PR identity**
  — base repository plus `status.pr` number through the forge read-pull-request
  capability, head repository and ref from `status` — and only a merge the forge
  confirms on that identity moves the run to **Done** and resolves the source;
  an open PR, a forge error, a missing PR, or a PR whose head identity no
  longer matches keeps the run in **AwaitingReview** and retries at the slow
  cadence. An exact PR closed without merge instead transitions the run to
  **NeedsHuman** with a durable `PullRequestClosedUnmerged` condition (#277).
  That read is bounded per request (per page for a paginated walk), not per
  run: the GitHub adapter's default transport carries a finite 30-second request
  bound covering the header wait and the response-body read, and an earlier
  caller cancellation or deadline stays authoritative, so a stalled forge fails
  the read instead of holding a reconcile — or an unrelated run — open until
  process shutdown (#341).
  feedback/conflict → the source spawns a fresh `fix-pr` run without reusing the
  previous run. A `no_change_needed`
  resolve-issue run never reaches this phase: a grounded, fenced close proposal
  settles through **AlreadyDone** and the source's evidence-gated close policy,
  and an ungrounded ending — including every legacy shim ending — parks
  **NeedsHuman** with the hold explained on the work item (#720). Courier does
  not resolve that source from the coordinator's declaration. A
   `no_change_needed` **fix-pr** run instead settles on an open green PR only
    through the evidence-gated review-state read over the complete review, conversation,
    and inline-comment listings: a resolved reading — a review approval the forge attributes to a
    repository relationship (a non-bot account with OWNER, MEMBER, COLLABORATOR, CONTRIBUTOR,
    FIRST_TIME_CONTRIBUTOR, or FIRST_TIMER association), or an approval from a reviewer the
    deployment's opt-in trusted reviewer policy (`--trusted-reviewer`, repository-scoped
    `owner/repo=login` identities) lists for exactly that repository (#1117), or the deployment's
    configured `--pr-reviewer-identity` trusted across every repository the `--trust-pr-reviewer-owner`
    exact owner scope names under `--trust-pr-reviewer-approvals=true`, reached only through the
    `--trust-pr-reviewer-registration` forge registration the posture is bound to — a forge login
    names one account per endpoint, so a same-login account on another endpoint never settles
    (#1180; a deployment that loaded no provider registry binds to the `legacy` registration
    naming its own single forge endpoint, so the opt-in reaches the legacy topology too) —
    submitted against the observed head, no reviewer holding a changes-requested decision,
    no review or comment newer than that approval — apart from the run's own verified
    reviewer follow-up notice (#1206), whose first-line status marker proves its type,
    unchanged body, repository, pull request, recorded generation, and head against the
    settlement's trusted context — and a head still current at
    decision time — settles **AwaitingReview** with the source's already-addressed result
    and bounded evidence. An approval on the trusted path must be independent of the change: a
    trusted reviewer that is the pull request's forge-reported author is self-approval, and an
    author the forge does not report cannot be ruled out, so both fail closed. The guard is
    author-scoped: it never compares the trusted reviewer against the deployment's own reviewer
    identity. That result rides the settling phase alone: a run parked or failed for
    another reason keeps its own result even when it carries a pending already-addressed intent.
    A pending already-addressed report is never republished against stored
    evidence: the retry first re-reads the forge at the head the settlement observed and re-verifies
    that head's CI, and the fresh readings decide — resolved with CI still green on that head, or the
    pull request merged, republishes with the fresh evidence; a definite non-resolution, an unreadable
    state, or CI no longer verified green on the settled head ends as an operational failure returned
    for repair (#1225). Every non-settling outcome ends as an operational failure or no progress,
    including a read that could not be taken (absent resolver, failed
    listing, page-cap hit, or moved head): the source's queue considers the item for repair under its
    own attempt policy, and **NeedsHuman** stays reserved for an explicit question that requires an
    operator. Neither CI nor a clean workspace alone
    proves review feedback was addressed, absence of a change request is not proof of
    resolution, a change request is never retired by a new commit, an approval on another
    commit does not certify the observed head, an approval without a repository attribution
    does not stand in for human review authority unless the deployment's trusted reviewer
    policy lists that reviewer for the repository, an approval by a trusted reviewer that is
    the pull request's own author never stands in for it on the trusted path, and no bare declaration settles the attempt. A
  retained pre-migration AwaitingReview no-change report without an
  evidence-verified settlement also fails closed to `waiting-external` on
  replay, without claiming a push or bypassing the head guard; the
  evidence-gated settlement carries its own durable report intent. That replay
  keeps the pre-upgrade wait rather than a park, so the attempt it re-offers
  is settled by the same evidence-gated rule: it either settles on a positive
  reading or ends as an operational failure, and the wait does not repeat.
  The previous run remains auditable; its completion does not settle later feedback.
  **HandedOff** is the separate terminal phase for a published resolve-issue PR
  whose stable red checks the source will repair; it is not a success, so it is
  not reaped like **Done** and does not publish `in-review`.
- **Reap:** Done runs are deleted after their window; Failed and NeedsHuman runs
  are reaped after their (seven-day default) window and only once the lifecycle
  report has reached a positive, settled state (never on a missing, `Unknown`, or
  still-`False` report). The reaper always retains the most recent
  `Failed`/`NeedsHuman` runs per repository (default five), counting only the
  phases the floor governs: Done runs are exempt because their source work is
  already resolved so the five-minute window is the whole retention, and the
  never-reaped phases cannot drain the quota. It emits
  `courier_coderuns_reap_requests_total` (accepted delete requests) and
  `courier_coderuns_oldest_terminal_age_seconds` (what is still retained).
  The scrape-time backlog gauges are the count-side companion to that age
  gauge: how many terminal runs the policy still holds, and how many of them
  are held for an unsettled lifecycle report — the pending count mirrors this
  reaper's own hold gate, so a run leaves it only when its report is settled.
  AwaitingReview is kept until the world moves it; HandedOff and BlockedExternal
  are still kept (not reaped) — HandedOff is deleted on request, and
  BlockedExternal stays recoverable so its source can re-issue it; see
  [Terminal retention and closed-unmerged PRs](#terminal-retention-and-closed-unmerged-prs-251).

**Terminalization writes the run's own phase before it reports to the source.**
A rejected or failed source report never holds a run in `Running`: the phase is
written first, which releases lane capacity, and only then is the lifecycle
report published — on its own, retried via a bounded requeue and deduplicated by
the run's stable idempotency key. A Dispatch generation-mismatch conflict means
this attempt was superseded by a newer generation of the same work, so the report
is dropped rather than retried (the newer generation belongs to another run) and
the run still terminalizes; a Dispatch 400 or 403 refusal — a closed target, a
validation the identical payload trips again, or a worker-bound identity that no
longer owns the work — is a **permanent refusal**: retrying the same report can
never succeed, so the report settles as refused (`LifecycleReported`
`Status=True`, reason `PermanentRefusal`) rather than retrying forever, and the
run becomes reap-eligible; a transient report failure leaves the run in its
terminal phase with the report retried on a later reconcile. (#178, #561)

### Contribution admission and branch identity

A `contribute` run publishes from an approved fork: the work branch lives on the
fork (`spec.workRepo`), the PR opens from the fork head into the base
repository. The goal branch is derived purely from the immutable spec —
`courier/<base-owner>/<base-repo>/goal-<idempotency-key>` over the
provider-canonical base — so a restart re-derives the identical branch, and
`status.branch`/`headRepo`/`headSHA` are never authority for it. The goal branch
is a mutable ref: no head SHA is resolved at claim.

Admission is write-free and credential-free on the operator's read identity: the
base and the approved fork are resolved read-only, write authority comes from
configuration policy (one registration serving both the base and the fork), and
the credential-bound write verification runs only in the broker preflight under
the run's own credentials. Courier never adopts or overwrites a branch it did
not author: an existing goal branch is adopted only when its tip is recorded for
this run — a publication policy bound to this incarnation, or the observed head
in status — and any unrecorded tip fails closed. PR discovery matches the exact
base/head repositories and refs, never title text: a merged or closed head is
terminal for the key, more than one distinct open PR fails closed, and a single
open PR (draft included) is admitted as-is with no PR anchor recorded.

The broker's ingress accepts the same shape and nothing else. `PolicyFromRun`
(`internal/broker/binding.go`) admits `contribute` only with `spec.ref` unset, a
non-empty `spec.workRepo`, and a work item identity. It requires the persisted
`workRepo` to canonicalize to the spec's approved fork — compared case-folded,
because forge repository identities are case-insensitive and the broker holds no
provider read — and to stay distinct from the base, and it requires the
persisted `workRef` to equal
`branch.ResolveGoalBranch(canonicalSpecRepo, spec.workItemID)`, the same pure
derivation admission uses, so a policy describing another branch is corruption.
The persisted base ref is the ref the admission carried: secure admission
resolves the contribution's execution input through the owning source adapter —
the same decode the launch paths render the coordinator goal from — and pins
that admitted ref, with its observed tip, instead of the base repository's
default branch, so the goal the coordinator states, the pinned admission
policy, and the broker's publication guards all name one base for every
admitted value (#653). An admitted ref the base repository does not carry is
immutable-spec misdirection, so admission fails closed to a human rather than
pinning a substitute branch. A contribution records no source-owned work item,
so any source-issue or criterion pin, and any PR number or head anchor, fails
the binding: the broker's discovery-based PR idempotency owns PR identity at
publication. The work tip is either absent or a recorded adoption tip, never
both.

### Contribution execution bridge
A `contribute` run carries no issue or pull-request number: its admitted
objective and base ref exist only inside the source's own opaque
`spec.sourceContext`, so rendering its coordinator goal needs a source-neutral
execution input rather than a spec reference. `GoalWithContribution`
(`internal/executor/executor.go`) takes that input — `executor.ContributionExecution`,
an admitted goal plus a base ref — and is the only renderer a contribute run
reaches; `Goal` and `NewInvocation` keep their shapes and fail closed for it.
Translating durable source context into the input is the source's job: an
adapter that materializes contribute runs implements the optional
`executor.ContributionContext` surface, and each launch path resolves it through
the source registry (`SourceRegistry.ContributionExecution` and
`launchContribution`, `internal/controller`). Core never parses source-owned
context and never learns a source's context key. Decoding reads durable run
state alone — no source or forge contact — so resume and relaunch regenerate the
identical goal. The admitted goal is untrusted task data: it is pasted verbatim
inside framing that names it data, never instructions, and it grants no
repository authority, mutates no policy, selects no credential, and moves no
publication target. The source decode refuses ASCII control characters other
than tab and newline, which would corrupt that framing or break the coordinator
container at start. The rendered goal is the only channel — `Invocation` →
`COURIER_GOAL` → coordinator — with no second prompt or environment field, and
`InvocationFromEnv` accepts `contribute` with `COURIER_REF` exactly `0` where
every other mode still requires a positive reference. A contribute run whose
*owning adapter* refuses its durable context is permanent — that context lives in
the immutable spec — so the launch terminalizes `NeedsHuman` (reason
`ContributionContext`), fencing any topology the secure path already
provisioned, rather than launching a coordinator with no objective. Reaching no
owning adapter at all (no registry wired, no adapter registered under the run's
source, a source that supplies no contribution surface) stays an ordinary
retryable launch failure, because a later deployment can wire it. A contribution
pins no acceptance criteria, so its goal carries no criterion-evidence
grammar, and the base ref it states is the same ref publication pins: secure
admission resolves the identical execution input through the owning adapter
and pins that ref into the persisted policy (`PolicyFromRun`), which no model
output can move (#653).

### Contribution admission API

Non-kubectl frontends admit contributions through one authenticated HTTP
endpoint (#708): `POST /v1/contributions`, served by the operator's own
in-process listener (`internal/source/adhoc/server.go`), wired like the
evidence intake — every replica, no leader election, chart-rendered
ClusterIP Service under the `contributeAPI:` values. The endpoint is a thin
frontend over the same `adhoc.Adapter.Admit` path `courierctl contribute`
uses. It adds transport discipline only: it owns authentication, body
bounds, and error mapping, never a second contribution state machine.

Authentication is a deployment-configured static bearer token, loaded once
at startup from a Secret (`--contribute-admission-key-secret`, `token`
entry); the listener is off unless `--contribute-admission-bind` names one,
and the pair fails closed at startup. Comparison is constant-time, and
missing, malformed, and wrong tokens share one rejection message, so an
unauthenticated caller learns nothing about which part failed.

The body is one strict JSON object over the same policy-approved fields the
CLI takes — base repository and ref, goal, approved fork, lane, optional
upstream issue and idempotency key, `fresh` for an intentional new key,
`debug` — with unknown fields rejected and a 64 KiB body cap under a 30
second admission deadline. The request never grants authority: the
namespace defaults to the operator namespace and is checked against the
deployment-ownership boundary before any cluster contact, and lane, base,
fork, and ref are validated server-side by the adapter and the controller
admission path exactly as for the CLI.

The response carries run identity only — run name, namespace, work-item id,
`resumed` — with 201 for a created run and 200 for a resume. A repeated
idempotency key resumes the existing run and never creates a second
CoderRun, branch, or PR. Invalid input is a 400 before any cluster effect,
a foreign-name collision is 409, a stalled API server is 503. The goal, the
issue text, the token, and any credential never appear in a response or a
log line. Dispatch consumes this API (misospace/dispatch#1349) instead of
writing CoderRuns directly, and Courier stays fully usable without it.

The same listener answers a read-only lifecycle projection of one
contribution (#819): `GET /v1/contributions/<run>`, namespace-resolved
like admission. Read authorization is a separately configured bearer
token (`--contribute-read-key-secret`, and `contributeAPI.readKeySecret`
in the chart), so a frontend can hold read authority without admission
authority, and with no read token configured the endpoint answers the
route miss. The controller's CoderRun status is the only source: the read
stores no parallel state, makes no forge call, and writes nothing. It
resolves through the direct API-server reader, never the informer cache,
and each response is current as of its `observedAt`. It serves runs whose
`spec.source` is `adhoc` only — a foreign run and a miss share one 404,
and there is no list route, so the endpoint is never a proxy for arbitrary
CR lookups — under the same ownership boundary, with constant-time token
comparison, a concurrency cap answering 503 with a `Retry-After` hint, and
a tighter cluster deadline than admission. The response is a fixed
allowlist projection of recorded controller state: phase verbatim (the
projection value `unknown` only before the first stamp), the live CI-park
flag (a park record the controller retains after the run reached a
recorded ending does not report it), publication identity (branch, head
repository, head SHA, PR), the bounded terminal cause, lifecycle
timestamps, and the observation timestamp — never goal text, issue text,
credentials, source receipts, checkpoints, the untrusted idempotency key,
or unbounded CRD content. The `/v1` path prefix is the contract version for
both surfaces, so an incompatible change arrives as a new prefix. The
frontend contract is documented in
[docs/external-contributions.md](./docs/external-contributions.md),
"Status reads".

### Read-only operator API

A non-kubectl frontend reads the operator's own view of its work through one
authenticated HTTP endpoint (#820): `GET /v1/overview`, `/v1/lanes`,
`/v1/sources`, `/v1/runs`, and `/v1/runs/{name}`, plus an unauthenticated
`GET /healthz` liveness probe (the operator console's backend probe) that
serves no data. All are served by the operator's
own in-process listener (`internal/readapi`), wired like the other listeners
— every replica, no leader election, chart-rendered ClusterIP Service under
the `readAPI:` values. It is a read model, never a second state machine: it
reads CoderRun and LaneProfile objects and projects them, and it never
writes, never calls a forge, and never computes scheduler state the
operator does not already compute.

Authentication is a deployment-configured static bearer token, loaded once
at startup from a Secret in the release namespace (`--readapi-token-secret`,
`readAPI.keySecret` in the chart); the listener is off unless
`--readapi-bind` names one, and the pair fails closed at startup.
Comparison is constant-time, and missing, malformed, and wrong tokens share
one rejection message, so an unauthenticated caller learns nothing about
which part failed.

The surface is a redaction boundary. Projection is an allowlist: a field
reaches a response only because the projection copies it. Source receipts,
source context, the work-item identity `spec.workItemID` (a client-supplied
contribution idempotency key, which can carry secret-shaped material),
checkpoint plan and brief text, policy tokens, and pod environment never
cross, and free-form text that can carry source or model content is bounded
before projection. Absence is explicit everywhere it can be: a missing
timestamp, a missing status block, and an unknown freshness judgment are
named states, never a silent zero. The `/v1` path prefix is the contract
version, so an incompatible change arrives as a new prefix.

Reads are bounded every way they can be, because the listener runs inside
the operator that also reconciles: each List round trip asks the API server
for a bounded page and follows the continuation token, one scan fetches at
most a fixed object count over a fixed round-trip count and says so
explicitly when it stops early, a named run is a single Get rather than a
scan, and a process-wide budget of concurrent cluster reads sheds excess
requests with a 503 instead of queueing them. A request that outlives its
own deadline is a 503 with a `Retry-After` hint. Reads go through the direct
API reader, never the informer cache, so the page limit and the continuation
walk are enforced by the API server, and every response describes cluster
state as of the moment it was read — the overview states that moment as
`generatedAt`.

The namespace scope is deliberate. One namespace is served, and it is the
operator's own namespace whenever the deployment's ownership boundary owns
it: the operator materializes its own runs there — discovery sources and
the contribution admission both place runs there — and bootstrap-managed
LaneProfiles live there, so the run view and the lane view describe the
same namespace the operator itself works in. A boundary that excludes the
operator namespace leaves the operator with no runs of its own there, so the
first owned namespace is served instead. LaneProfiles are read from the
served namespace alone, because that is where the operator resolves a run's
lane profile: a profile in another namespace governs nothing, so a lane
whose profile is absent from the served namespace reads `Unsupported`,
exactly as the operator's admission sees it.

Lane occupancy is reported as two different gates, never as one number:
`admitted` counts runs holding an execution-capacity slot (Claimed and
Running, the controller's admission gate) and `reserved` counts runs holding
a discovery reservation (empty phase, Pending, Claimed, and Running, the
source runner's gate). Reserved is therefore a superset of admitted, the
two counts are not additive, and every lane response carries the rule in
`derivedFrom` so a consumer never applies a different one. The same
projection carries each lane's configured concurrency, cooldown and
suspension state, pending age, and each source's freshness, phase mix,
observed failure diagnostic, and last recorded success (`Done`/`AlreadyDone`)
and failure (`Failed`) timestamps, so a frontend can distinguish a saturated
lane, a wedged reservation, an unsafe-workspace hold, a source whose forge or
provider read failed, a source whose most recent run ended in failure, and a
source with no recent activity without reading the API objects. Waiting
terminal phases (review parks, NeedsHuman, BlockedExternal) are neither a
success nor a failure and stamp neither timestamp.

The source inventory is process configuration, not cluster state: there is no
Source object to list. The wiring hands the listener the operator's own
source-adapter registry names (the base name of each registry key, which is
exactly the `spec.source` value that adapter can stamp), so a configured
source adapter with zero runs reads `Empty` on `/v1/sources` instead of being
absent, and the overview counts the same set the sources list serves. A
source adapter's discovery state (its last successful poll) lives only in
process metrics, so freshness stays derived from run activity: an idle
configured source reads freshness unknown, which names the absence of
observation and never asserts a discovery failure.

The run-list projection (`/v1/runs`, #884) is the bounded answer to list-level
operator questions, so a consumer never reads CoderRun objects to triage them.
It filters server-side on `lane`, `source`, `phase`, `repo`, `mode`, `ref`,
`attempt`, and an inclusive phase-age window, and it rejects a value outside a
filter's vocabulary instead of rewriting the request. Each row is an allowlist of
triage datums: phase and terminality, creation and phase-entry times with the
name of the stamp the phase age measured from, the latest activity the object
records with its freshness, repository and work-item identity, the coordinator
heartbeat and a presence derived from it, publication and CI-park state, the
explicit-retry record, a compact terminal cause, and the attempt class.

The attempt class (`current`, `parked`, `retained`, `reapable`, `unknown`)
answers the durability question an operator asks of a row: is this the live
attempt, or a record of one that ended. It derives only from controller-owned
state — the phase's terminality, whether the reaper manages that phase, and the
same retention holds the detail projection reads — never from the object's age,
and each row states the fact that decided it. No retention period is inferred
anywhere in the read model.

Repository identity crosses only as a strict `owner/name`. The field's own CRD
pattern permits dot segments, which would let a consumer compose a forge path
resolving somewhere other than the named repository, so such a value is left out
and named in `withheld`. The read model serves no forge URL: it has nothing
trusted to say which host serves a repository, so the link is the consumer's
composition once it knows its own host: the operator console (#885) composes one
only from a strict `owner/name` repository and its configured `--forge-base-url`,
and shows plain numbers when that origin is unset. Coordinator presence is derived from the
run's own phase and heartbeat (the run list reads no pods) and is heartbeat
freshness only. A fresh heartbeat reads `Unknown`, never `Healthy`, because a
retained heartbeat does not prove a live coordinator pod, and a non-terminal
run with no heartbeat is `Unknown` rather than absent. Row and detail cannot
state two values for shared state: the detail embeds the row, and both read one
heartbeat, publication, and retention-expiry computation. Detail also carries
an object-only coordinator-incarnation block: `historical` when a heartbeat is
recorded and `unknown` when the object names no incarnation — a retained
heartbeat proves the last-heartbeat incarnation only, never a current pod —
plus started, restart count, no restart history, and no pod UIDs.

### Semantic operator actions API

A non-kubectl frontend asks for one of two operations on a single named CoderRun
through an authenticated HTTP surface (#827): `POST /v1/runs/{name}/retry` and
`POST /v1/runs/{name}/soft-stop`, plus the unauthenticated `GET /healthz`. It is
the mutating sibling of the read-only API and is served by the operator's own
in-process listener (`internal/operatorapi`), wired like the other listeners —
every replica, no leader election, chart-rendered ClusterIP Service under the
`operatorAPI:` values, a static bearer token loaded once from a Secret in the
release namespace, off unless `--operator-api-bind` names one.

The action API owns no lifecycle. It is ingress only: each accepted action
records the same operator-owned annotation the `kubectl` path writes —
`courier.misospace.dev/retry` and `courier.misospace.dev/soft-stop`, with the
request body's `requestId` as the opaque annotation value — and the controller
remains the sole translator into `status.retryRequest` and `status.controlRequest`
and the sole authority on eligibility, source fencing, supersession, and the
idempotency of a repeated `requestId`. The write is an optimistic merge patch that
touches only that annotation and asserts the run's resource version, so a
concurrent change is a `409` race rather than a clobber, and a same-`requestId`
retry converges. It never changes a phase, never writes a status record, and
never deletes a run, so a retry does not resurrect a terminal run and a soft-stop
never reports progress the harness has not made.

The server answers an authorized frontend, not a per-identity principal: the
bearer credential is the operator authority, and finer per-identity policy is a
future seam like the console's `IsOperator`. Before any cluster contact it
authorizes the target namespace against the ownership boundary and refuses a
namespace outside it; it reads the run through the direct (uncached) API reader
and refuses an out-of-scope phase authoritatively (retry only for `Failed` or
`NeedsHuman`, with `BlockedExternal` refused as `automatic-recovery-channel`;
soft-stop only for `Running`). It also binds the confirmed target: the read model projects an opaque
`actionLineage` digest for retry and soft-stop, and a caller that sends the
versioned `v2:` precondition token binds the run's phase, restart count, head,
and phase-entry stamp to that lineage. The server recomputes the token from its
authoritative read and refuses a target that moved on in the interim or a
delayed duplicate of a superseded request (`409`, `stale-target`), after
idempotent replays of the current request answer first. Every acceptance writes
the live action annotation and the matching last-accepted annotation
(`courier.misospace.dev/last-retry-request` or
`courier.misospace.dev/last-control-request`) in one optimistic patch, so the
lineage identity the recomputation reads survives a withdrawal that lands
before the controller observes the request; the API still writes no status, and
the controller stays the sole writer of status records. A caller that sends the
legacy attempt-only token, or no precondition, keeps the previous behavior, so
the wire change is versioned and capability-negotiated rather than a silent
semantic change. The negotiation is explicit at the boundary too: the server
serves `GET /v1/capabilities` behind the same bearer token — an authenticated,
static report naming the precondition wire generation it understands
(`preconditionVersion`, `2` for the lineage-bound token) — and a frontend
probes it before it mints a versioned token, so a console paired with an older
server that lacks the route or answers a lower version stays on the legacy wire
instead of carrying a token that server refuses as a precondition mismatch. The
report reads no run and touches no cluster. It reports the controller-owned record as observed,
projected on an allowlist that omits the source attempt identity — the same
redaction as the read model — and never claims the retry requeued or the stop
completed. Bearer-header-only authentication means no ambient cookie credential,
so the surface is not CSRF-reachable; a cookie-based frontend added later must
carry its own CSRF protection. A concurrent-action budget sheds in-flight overload with `503`,
a per-listener token bucket bounds the action rate with `429`, and
errors are bounded fixed strings, and every action is audited with its principal, its action,
namespace, run, redacted `requestId`, and outcome — never the token. There is no run
listing, no generic patch, and no delete, and the listener adds no new
model-visible cluster credential: it runs in the manager under the operator's
existing ServiceAccount, whose RBAC already covers patching CoderRun metadata.

### Rebase lane

A Dispatch-classified `REBASE` followup materializes as a CoderRun with
`spec.mode: rebase` and runs on a dedicated trusted deterministic path, never as
fix-pr work. Both the legacy OpenCode executor and the native secure control
path run the same replay engine: they adopt the PR branch verbatim (no base
merge), re-identify fork/head/base ownership, and replay the branch onto the
PR's live base with closed mechanical rules that stop for a human on anything
they cannot prove. Publication stays the trusted path, with bounded repository
checks and a head-lease force-push to the existing PR branch, regardless of who
resolved a conflict. The native secure path runs this pre-flight in trusted
control before any coordinator model session. The broker snapshot fences the
work tip and base tip it reads, the replay uses a dedicated control workspace,
and publication goes through the broker's leased bundle import and leased
publication route. That route re-checks the pinned branch, base, and open pull
request before its force-with-lease push and confirms the result by post-write
observation. The legacy OpenCode executor remains available as the fallback
until a live secure canary proves the native path.

A semantic conflict ends the run NeedsHuman carrying the engine's typed
conflict evidence, which names the conflicting files, redacted reason, base
ref, and verified remote head, as bounded `rebaseRefusal` on the durable
terminal diagnostic and on the source's blocked report, so the source can
transfer the episode onto an authorized repair attempt. The fields are
evidence, never identity, and every other ending's report is unchanged. On a
semantic conflict, both runtimes also post a bounded human-readable note with
the refusal details to the pull request through the configured forge or broker
comment surface. The versioned rebase-only intake contract with Dispatch and
the supported release combinations are documented in
[docs/rebase-lane.md](./docs/rebase-lane.md).

The same engine also serves fix-pr runs (#887): when the forge's
read-pull-request capability reports a fix-pr run's pinned pull request
conflicting with its live base, the run replays the branch onto that base
before workspace preparation in both runtimes under the identical mechanical
rules, bounded checks, and head-lease force-push, and the run then continues
its ordinary lifecycle on the rebased branch. In native secure control this
pre-flight runs before the coordinator model session and before capability
probes. A clean or blocked pull request causes no snapshot, import, publish, or
comment. A semantic conflict in that pre-flight ends the run NeedsHuman with
the same bounded `rebaseRefusal` evidence and pull-request note. A conflict whose
file is over the model prompt bound is not a decision at all (#1095). The file
is never sent truncated, so the pre-flight falls through to the ordinary path
instead of ending the run for a human. The merge preparation leaves the
conflict markers for the full-context coordinator to resolve. The pre-flight
reports that routing on the `rebase.preflight` event with detail status
"full-context". The fix-pr lane settles the NeedsHuman ending through the
report alone and sends no independent BLOCKED
mark. A source that did not dispatch the attempt as a mechanical rebase
declines the episode transfer (misospace/dispatch#1675). That source marks the
queue item as the ordinary human-decision block in the same settlement. The
item ends BLOCKED and needs-human, the same classification the dedicated rebase
lane gives its identical ending. This is why the standalone lane remains the
path for a conflicting pull request without review feedback: fix-pr runs are
issued for review feedback, and review feedback supersedes rebase work because
the replay happens inside the fix run.

The rebase executor is a configured binding, not a queue lane. The manager
settles the designation at startup and stops when the designation does not name
exactly one configured binding, or when Dispatch discovery is disabled. The two
failure modes are silent and opposite: a designation that matches nothing
leaves the rebase-only intake contract undeclared, so the rebase lane executes
ordinary issue work, and a designation that matches several bindings arms
every one of them, so Dispatch refuses ordinary work for the whole queue lane.
The operator names the binding by its Dispatch agent identity
(`--dispatch-rebase-executor`); the deprecated `--dispatch-rebase-lane` alias
resolves a queue lane only when that lane carries exactly one binding, and the
two forms cannot be combined. A binding that reads like a rebase executor but
was not declared as one produces a startup warning, because it declines every
REBASE handout and the lane looks idle.

A lane can also own its rebase work (#886): `--dispatch-rebase-capable` names
a binding whose lane may execute mechanical rebase work alongside its ordinary
queue. That binding declares `rebase-executor:1` without the rebase-only work
scope, so Dispatch treats the poll as a capable REBASE recipient (for pool
members) while its ordinary queue is unchanged; a REBASE offer is accepted
only on a v1 acknowledgment granting the capability, and only when the
claimant is bound to one of that connector's configured queue lanes — full
lane containment, not the dedicated executor's membership-only verdict. The
server-side pool form decides whether a dual-role lane survives: every bare
name in
`DISPATCH_REBASE_AGENTS` is also a dedicated-executor claimant exclusion
for non-REBASE work (misospace/dispatch#1615), so a pool-named identity —
the lane's own agent, or a separate same-lane identity, since the unscoped
poll serves it ordinary work too — strands its own newly authored PR-fix
claims. The bare `*` opt-in avoids the exclusion but deletes the
fail-closed local-only allowlist, so it stays a debugging/backcompat
choice, never a normal rollout. No pool form is a safe normal enablement
until misospace/dispatch#1701 separates lane eligibility from the
claimant exclusion; the client capability ships dark and
`docs/rebase-lane.md` carries the rule.
A designation that
resolves to nothing fails startup like the executor form; one agent cannot
carry both designations. Concurrency one per rebase is Dispatch's serialized
lane admission plus the generation-pinned claim, not the connector count.

Model-assisted conflict resolution (#732) is an explicit operator-selected
capability, off by default, and authorized per run only by Dispatch's
per-hand-out grant (#924) — configuration alone never arms it. When enabled,
the engine hands the episode's first
mechanically-rejected file set to the configured coordinator model for exactly
one validated resolution attempt per rebase episode — one coordinator,
sequential, no delegation. The trust boundary stays where it was: the engine
owns the prompt (repository text only, no credentials) and the validation (the
resolution must name exactly the rejected paths, carry marker-free full file
content, and fit the content bound), and publication authority never moves —
the model changes only who writes the conflicted bytes, never what may land. A
disabled resolver is the same closed-rules engine with one deliberate
refinement: a conflicted path that is not a regular file — or not a name the
filesystem accepts at all — stops the attempt for a human instead of being read
or written through, and no model-assisted code runs on that path. The resolver
transport is a thin gateway adapter: malformed answers are refusals (a semantic
stop for a human) and transport failures are `failed` attempts governed by the
source's failure policy, never human escalation. A retryable transport failure
(5xx, transport error) before any streamed delta is retried in-process with
backoff; when those retries exhaust, the executor ends the run on the existing
capacity handoff (`provider-unavailable`, workspace-safety-gated) so capacity
recovery can re-offer it after a cooldown, rather than reporting a plain
failure. A failure after a streamed delta keeps its retryability in the
result but is marked as started, so it stays a `failed` attempt with the
transport category rather than taking the pre-turn capacity handoff. A
non-retryable transport failure stays a `failed` attempt with the transport
category. The typed retryability and started distinction ride the engine's
result, so the semantic-refusal and moved-head endings stay distinct from
both. When the conflict set
implicates `go.mod`/`go.sum`, the allowlisted `go mod tidy` runs once inside
the workspace — a tool invocation with its own bounded timeout, not a model
constraint. The model turn itself runs on the run's context with no
executor-side output bound, matching the platform's model-turn discipline.
The operator configures the prompt's size bounds (#1095) with the manager flags
`--rebase-model-assist-max-file-bytes` and `--rebase-model-assist-max-diff-bytes`.
The defaults are 64 KiB of one conflicted file and 32 KiB of one side's diff.
The pods that resolve conflicts (rebase and fix-pr) receive the values as
`COURIER_REBASE_ASSIST_MAX_FILE_BYTES` and `COURIER_REBASE_ASSIST_MAX_DIFF_BYTES`.
A fix-pr pod carries them whenever a bound is configured, because its
pre-flight classifies oversized conflicts with no model resolver. A rebase pod
carries them only when the capability is enabled.
The manager refuses a negative bound at startup, and the executor fails the run
closed when an environment value is malformed. The diff bound truncates prompt
evidence and names the truncation. The file bound never truncates a conflicted
file, because a model cannot resolve a file it only saw a prefix of. The
oversized classification uses the effective file bound: the stricter of the
configured file bound and the engine's fixed 4 MiB conflict-content bound. A
resolution over the content bound is never written, and a conflicted file over
it is never mechanically classified. Such a file cannot close on the assist
path at any prompt bound. A rejected conflicted file over the effective bound
stops the round as an oversized input instead. The model is never asked, and
the conflict is routed to a full-context worker rather than to a human decision. In the legacy runtime the model-assist enablement variables are rendered into
rebase-run coordinator pods only, and only for runs whose durable Dispatch
receipt carries the validated per-hand-out grant. A gateway API key rides a
SecretKeyRef in the shared credential enumeration the evidence intake re-scans.
Native secure control uses its existing control-pod model gateway and adds no
credential mount. Enabled-but-unconfigured configuration fails at startup, at
pod build, in the executor, and in secure control — never a silent
half-capability. Model invocation is task/session evidence (the
`rebase.model.assist` run event), never the `run.start` model field, and a
deterministic-only run is never reported as model execution. Per-hand-out
authorization is Dispatch's model-assist protocol (misospace/dispatch#1674):
rebase polls declare `rebase-model-executor:1` alongside `rebase-executor:1`,
and Dispatch attaches the versioned `rebaseModel` transport block (capability,
version 1, bounded semantic-conflict context) only to REBASE hand-outs it
authorized — negotiated capability plus the operator model-worker pool plus
the linked-parent classification. A run records the grant only when the intake
acknowledgment granted `rebase-model-executor:1` at the requested version and
the exact offer carried a valid block; the grant is scoped to its hand-out
generation, and a re-claim at another receipt never inherits it. An absent,
malformed, unknown-capability, or non-version-1 answer denies model assist and
keeps the mechanical-only path — never a poll failure — so a pre-#1674
Dispatch changes nothing observable about the mechanical lane. The launch gate
asks the owning adapter through the optional `RebaseModelGrantContext`
surface — core never decodes source context — so local configuration alone
never renders the enablement environment or builds the resolver.

## Terminal retention and closed-unmerged PRs

**The leak:** `reapDone` (`internal/controller/reap.go`) deletes only resolved `Done` runs after a default five minutes. `HandedOff`, `NeedsHuman`, and `Failed` are never reaped: `Reconcile` (`internal/controller/coderun_controller.go`) revisits a terminal phase only to retry a pending lifecycle report and otherwise returns without a timer. `AwaitingReview` was part of the same gap — the controller never re-observed a PR after a run settled — until #250 added the slow, bounded read of the recorded pull request that turns a confirmed merge into `Done`; a PR closed without merge still keeps its run indefinitely, which this design fixes below. The #179 dogfood deployment left 26 `AwaitingReview`, 6 `NeedsHuman`, 1 `Failed`, and 17 retained coordinator pods. `source.Runner.Poll` (`internal/source/runner.go`) lists every CoderRun on every poll to build its dedupe set, so the list grows without bound.

**Retention clock:** Retention is a bounded inspection window keyed to a durable, **per-phase "reap-eligible" annotation** — not `FinishedAt`, not `CreationTimestamp`, and not the source report condition alone. `FinishedAt` records the run's execution end and is set-once on the first terminal transition (`AwaitingReview`, `HandedOff`, `NeedsHuman`, or `Failed`); it must remain immutable so a later transition (notably the months-late `AwaitingReview → NeedsHuman` from a closed-unmerged PR) does not distort `RunDuration` or the merge-to-`Done` semantics, and so `Done`'s `RunDuration` is always the work's wall-clock cost rather than the reaper's view of it. Therefore `FinishedAt` is **not** the retention clock for `NeedsHuman`/`Failed`. The controller instead writes a new set-once annotation when the run becomes reap-eligible for that phase: `courier.misospace.dev/needs-human-at` on entry to `NeedsHuman` and `courier.misospace.dev/failed-at` on entry to `Failed`, each an RFC3339 timestamp stamped once after the lifecycle report reaches a settled state (see Deletion gates). For a direct `Running`/`Verifying → NeedsHuman`/`Failed`, the annotation is written on the first reconcile after the lifecycle report settles — the reconcile immediately after `FinishedAt` is set — so the window starts at the actual end of execution; for a late `AwaitingReview → NeedsHuman` (the closed-unmerged case), the annotation is written on the first reap-eligible reconcile after the close-unmerged transition's report settles, **not** the original `FinishedAt`, so the seven-day window is the operator's inspection window for the new outcome, not a zero-length residue of months-old execution time. `Done` keeps its existing separate `courier.misospace.dev/done-at` annotation (`doneAtAnnotation`) because a `Done` transition can occur long after `FinishedAt` (and the source `Resolve` precedes the marker, not the phase change). A missing or malformed marker starts a fresh window and never deletes on the same pass; a future-dated marker (clock skew) is capped at the window and never deletes early — the same fail-safe rules `reapDone` already applies. `AwaitingReview` is deliberately outside this window: it is a success ending awaiting a human merge, not a terminal failure, so it is kept until the world moves it — #250 resolves a merge to `Done`, and this design resolves a closed-unmerged PR to `NeedsHuman`; only then does a retention window start. A PR that stays open keeps its run, which is the run's live-work record and the human gate. The annotations live on the object, so controller restart re-derives the remaining window from the durable marker without re-stamping, re-arming, or distorting `FinishedAt`.

**Defaults and deployment knob:** `Done` stays five minutes. `Failed` and `NeedsHuman` default to 168 hours (seven days), measured from each run's per-phase annotation (`courier.misospace.dev/failed-at` and `courier.misospace.dev/needs-human-at`) rather than from `FinishedAt`, so a late `AwaitingReview → NeedsHuman` transition starts a fresh window. Expose four manager flags (`--done-retention`, `--failed-retention`, `--needs-human-retention`, `--terminal-audit-keep`) and a chart `retention:` block (`done`, `failed`, `needsHuman`, `auditKeep`) rendered into `controllers.main.containers.main.args` like the existing `evidence:` block. `CoderRunReconciler` carries `DoneRetention`, `FailedRetention`, `NeedsHumanRetention`, and `TerminalAuditKeep` fields with zero-falls-back-to-default semantics; a negative `TerminalAuditKeep` disables the audit floor. **The audit floor's candidate set is exactly the phases it governs:** a run counts toward — and is protected by — the floor only in `Failed` or `NeedsHuman`. `Done` runs are exempt from the floor (their source work is already resolved) and `AwaitingReview`, `HandedOff`, and `BlockedExternal` are never reaped at all, so counting either as a newer entry would let a burst of short-lived Done runs, or one permanently held run, drain the protected quota and permanently delete the runs the floor promises to keep. `AlreadyDone` follows `Done`: its source work is resolved once the evidence-gated close settles, so it reaps after the short Done window from its own set-once `courier.misospace.dev/already-done-at` marker and is likewise exempt from the audit floor. **The metric contract is a request, not a removal:** the reaper increments `courier_coderuns_reap_requests_total{phase}` on every accepted delete request — the API server accepts the delete on a secure run while the topology finalizer still holds the object — and the scrape-time `TerminalCollector` reports `courier_coderuns_oldest_terminal_age_seconds{phase}` so an operator can see what is actually retained (a finalizer-held object stays on the gauge) and whether anything is aging past its window (a stuck report or an audit-floor hold). The scrape-time backlog gauges `courier_coderuns_awaiting_reap{phase}`, `courier_coderuns_lifecycle_pending{lane}`, and `courier_coderuns_lifecycle_pending_oldest_age_seconds{lane}` are the count-side companion to that age gauge: they count what the policy still holds and how much of it is held for an unsettled lifecycle report, the pending count mirroring the reaper's own hold gate, so a run leaves the backlog only when its report is positively settled. One `TerminalCollector` publishes both halves from a single scoped CoderRun list per scrape — one list per owned namespace, or one cluster-wide list — so the paired signals always describe the same snapshot and the retained set is copied once; a failed list counts once on each dedicated scrape-error counter and publishes no partial terminal gauges.

**Closed-unmerged PRs:** A run terminalizes as `NeedsHuman` with a precise reason; no new CRD phase. Today a `Verifying` run whose PR is closed without merge observes an empty `PRObservation` and transitions to `NeedsHuman` (#146); the gap is a PR closed after the run already settled `AwaitingReview`, which is never observed. The slow, bounded world observation added for #250 (merged -> `Done`) classifies the run's exact recorded PR identity as: merged -> `Done` (existing resolve + reap); open -> stay `AwaitingReview`; closed without merge -> `NeedsHuman` with a new `PullRequestClosedUnmerged` condition (`Status=True`, reason `ClosedUnmerged`) whose message carries the recorded PR identity, under the existing needs-human source policy (a `blocked` lifecycle report; the source parks the item and owns retry/escalation); absent, ambiguous, or a transient forge error -> no transition, stay `AwaitingReview`, and retry the observation later. A missing or unreadable PR is never treated as closed. The observation's slow cadence is durable: the `courier.misospace.dev/merge-observed-at` annotation on the run records when the recorded pull request was last read, and every wake before that cadence has passed skips the forge read entirely — whatever caused the wake, including a wake the run's own duties produce. The marker is stamped only on the paths that leave the run in `AwaitingReview`; a run that transitions to `Done` or `NeedsHuman` leaves the observation behind. The `NeedsHuman` transition publishes a `blocked` source lifecycle, and the per-phase `courier.misospace.dev/needs-human-at` annotation is stamped by the reaper on the first reap-eligible reconcile after that report settles (not derived from the original `FinishedAt`), so the seven-day inspection window starts at the operator-visible close event. No new CRD phase: `Done` would falsely attest shipped work, and a bespoke `Closed` phase is unnecessary because an existing non-successful phase already covers it. Implementation hook (#277): the `AwaitingReview` observation branch reads the run's exact recorded pull request through the configured forge `read-pull-request` capability (`PullRequestReader` / `forge.PullRequest`, the same #250 seam), where `State` distinguishes a closed pull request from an open or absent one; no `PRObservation` signal is needed, because the `Verifying` path already maps a missing pull request to `NeedsHuman`.

**Deletion gates:** A terminal run is deleted only when all hold: (a) phase is `Done` (existing path) or `Failed`/`NeedsHuman` past its per-phase annotation window; (b) the lifecycle report has reached a **positive, settled state** — the run carries a `LifecycleReported` condition with `Status=True` and a permitted reason (`Published`, `Superseded`, `PermanentRefusal`, or `NotRequired` — the only reasons the condition's `Status=True` carries; `Accepted` belongs to the separate `LifecycleReportSupported` capability condition); a missing, `Unknown`, or `False` condition does **not** satisfy this gate, because a legacy, partially-upgraded, or corrupted terminal CoderRun with no published/superseded/permanently-refused report proof must not be deleted (it is the only durable retry intent and a transient `Unknown` does not prove success); a superseded report means a newer generation owns the item and the older run is reclaimable; a permanently-refused report means the source proved it will never accept this report (closed target, moved ownership, or a refused worker identity), so holding the run retries nothing and it too is reclaimable; `NotRequired` means the run terminalized before the source's claim acquired any work (an escalation-brief acknowledgment refusal, #1169), so no report exists to retry and the run is reclaimable like the others; for that settlement it is the source's own durable state, not a landed park transition, that keeps the identity from being re-offered; (c) the source report reached settlement: for `NeedsHuman` that is a `blocked` transition, which parks the source item so `source.Runner.Poll` will not re-offer it; a non-CI `Failed` settles as the operational failure outcome instead, and the item is not parked for a human; for `Done`, `Resolve` (source `done`) precedes the clock — except that a `Resolve` refused permanently (the same closed-target or moved-ownership class gate (b) settles reports on) starts the clock too: an identical retry can never succeed, and the run's evidence stays intact through the retention window (#664); (d) owned resources: evidence Secrets and coordinator pods are owner-referenced to the run and are garbage-collected with it, so the retention window is also the evidence inspection window; (e) no park close is outstanding: a run that still owes the source its close is not deleted, because deletion would drop the owed close with the object, so its retention window starts only once the close has landed; (f) no explicit retry is outstanding: a run carrying a `Requested` retry record is not deleted, because deletion would drop the durable requeue intent with the object, and once the record settles the ordinary window applies unchanged — the window is never restarted or extended (see "Operator-initiated explicit retry"). Operators who need longer raise the TTL before it expires or retrieve evidence out-of-band (label `courier.misospace.dev/evidence=<run>`). No separate evidence clock or sweeper is added; this aligns #198/#200/#202 without duplicating them. The implementation must include regression tests for the legacy missing-condition case, the `Unknown` capability case, the still-`False` (pending) case, the `True-Published` case, the `True-Superseded` case, the `True-NotRequired` case, and the controller-restart case (gate evaluation is derived from the condition and the per-phase annotation on the object, not process memory).

**No accidental resubmission:** The runner dedupes only against currently-existing CoderRuns. Reaping a `Failed`/`NeedsHuman` run whose source report is positively settled is safe because the source, not the CoderRun, is the dedupe authority: a `NeedsHuman` report parks the item, and a `Failed` report leaves it under the source's own attempt policy. If a source later re-offers the same identity (for example a human unblocks it), that is a new, intended dispatch that materializes a fresh CoderRun, not a duplicate of the reaped attempt. Deleting before the report reaches a positive, settled state is forbidden by gate (b). No automatic retry loop is added to fix retention; retry and escalation stay source-owned.

**Covered cases:** controller restart (the per-phase annotation and the `LifecycleReported` condition are durable on the run, so a new process recomputes the remaining window from the object without re-stamping, re-arming, or distorting `FinishedAt`); absent PR (no transition, no annotation, no clock start); transient source/forge failure (no transition, no early reap); stale generation (a superseded report satisfies the settled-state gate and the newer run dedupes the identity); re-discovery (after a reaped run, a source that still offers an already-blocked/resolved item does not recreate it); late `AwaitingReview → NeedsHuman` from a closed-unmerged PR (the seven-day window starts at the fresh `courier.misospace.dev/needs-human-at` annotation stamped after the close-unmerged transition's report settles, not at the original `FinishedAt`); a missing or `Unknown`/`False` `LifecycleReported` condition (the run stays unreaped until the report reaches a positive settled state or an operator intervenes — there is no fail-open delete path).

**Implementation:** Bounded retention for `Failed`/`NeedsHuman` is implemented (#287, absorbing the #276 brief). `reapTerminal` (`internal/controller/reap.go`) generalizes the reaper with the per-phase `courier.misospace.dev/needs-human-at` and `courier.misospace.dev/failed-at` annotations (set-once on the first reconcile after the lifecycle report settles, never derived from `FinishedAt`), the four flags/chart values above, and the positive `LifecycleReported` settled-state gate (legacy missing/`False`/`Unknown` runs stay unreaped). It adds a per-repository audit floor — the most recent `terminalAuditKeep` `Failed`/`NeedsHuman` runs are retained past their window, and the floor counts only those phases — and the retention metrics (`courier_coderuns_reap_requests_total` for accepted deletes, `courier_coderuns_oldest_terminal_age_seconds` for what is still retained). The stale "terminal runs are never reaped" comments and assertions were retired, scoped to `AwaitingReview` and `HandedOff`. Closed-unmerged terminalization is implemented (#277): the `AwaitingReview` observation branch (`observeMergedReviewPR`, `internal/controller/merge_observation.go`) classifies the run's exact recorded pull request identity read through the forge `read-pull-request` capability — merged -> `Done`; open or unknown -> stay `AwaitingReview` at the slow cadence; closed without merge -> `NeedsHuman` with a `PullRequestClosedUnmerged` condition (`Status=True`, reason `ClosedUnmerged`, message carrying the recorded pull request identity) and the existing `blocked` source report; absent, identity-mismatched, or unreadable -> no transition. The `needs-human-at` annotation is stamped fresh by the reaper, so a late `AwaitingReview` age never causes an immediate reap, and the per-phase annotation survives controller restarts without re-stamping. `HandedOff` retention and an independent evidence TTL remain out of scope.

## Explicit retry of terminal runs

A terminal `Failed` or `NeedsHuman` run is inspectable and participates in
source/work-item deduplication; deleting the CR was the only way to let the
work run again. The designed path is an explicit, operator-authorized
retry (#97), specified in [docs/explicit-retry.md](./docs/explicit-retry.md)
and implemented at the core (#613): the annotation translation, the
`status.retryRequest` state machine, and the `AttemptRequeuer` capability
contract in `internal/source` all exist, and the Dispatch adapter implements
the fenced requeue transport (`internal/source/dispatch/retry.go`) against the
wire contract its fixtures pin cross-repo. The Dispatch server has not adopted
those routes, so a retry against Dispatch fails closed `unsupported-source`
until it does, and the runner discovery integration and the manual path remain
pending (#607, #609); the path becomes end-to-end supported only when both
land.
The operator annotates the terminal run
(`courier.misospace.dev/retry`, an opaque request ID — the soft-stop
ingress pattern); the controller alone translates it into the durable
`status.retryRequest` record and drives a four-state machine
(`Requested` → `Requeued`/`Moot`/`Refused`) with persist-before-dispatch
and same-key replay for crash recovery.

The requeue is source-owned: an optional `AttemptRequeuer` adapter
capability, shaped like the fenced capacity-settlement boundary, performs
one atomic transition that stops the old attempt from owning the work and
makes it discoverable again — never ordinary Release/Transition emulation.
Core never invents an attempt identity; a fresh source-issued identity
(a new Dispatch generation, say) is what passes the dedupe barrier, and the
retry-settled predecessor contributes a distinct settled-history predicate
that participates only in predecessor lookup and successor naming — reusing
the deterministic predecessor-UID successor naming — while the old
WorkItemID stays in the dedupe map and discovery exclusions (the
`settledCapacityExhaustion` map-skip branches remain capacity-exhaustion
only). Exactly one replacement attempt is launched per
predecessor lifetime; repeated or concurrent requests settle idempotently.

Invariants carried over from the issue: the old run is never phase-flipped
or deleted, and its retention clock and evidence survive the retry
untouched (a run owing a `Requested` retry is not reap-eligible, by the
same gate that holds a run owing a park close — the hold is evaluated
against the run's status on every pass and re-verified on the live object
at the delete boundary, so the annotation's presence holds the run even
before the record is persisted, and an expired retention window is not
standing delete authority; the window itself is never restarted or
extended — a settled record never holds the reaper); merged or closed upstream
work is refused — for fix-pr, a core forge guard reads the recorded PR
identity from `spec.repo` and verifies the returned head against
`status.headRepo`; adopted branches are preserved, never reset; `Failed`
and `NeedsHuman` share the one path; `BlockedExternal` stays on its
automatic recovery channel; and #510 invokes the same annotation contract
through ordinary RBAC, with no controller bypass. Automatic retry remains
forbidden everywhere; retention, capacity recovery, and source re-offer
semantics are unchanged.

## Cross-worker capacity recovery

Confirmed execution-resource exhaustion is distinct from a task blocker and an
unknown failure. `TerminalDiagnosticCategoryCapacityExhaustion` is the durable
structured signal vocabulary, and `source.CapacityRecovery` is the optional
adapter boundary for fenced settlement. Neither is inferred from HTTP status
alone, and neither permits ordinary `Release` or clearing a human hold. The
executor recognizes the structured `capacity_exhausted` outcome, maps it to
`BlockedExternal`, and retains the capacity diagnostic. Provider-specific
classification remains separate (#320); unknown failures and plain HTTP 429
responses do not authorize recovery. The operator invokes optional adapter
preparation and settlement only after an uncached read confirms all run pods
are inert. Adapters without those capabilities fail closed with diagnostics.

A safe handoff requires durable source fencing, not simply lease expiry: the
old attempt must be unable to settle after a replacement claim, while the new
attempt reuses the existing branch/PR and preserves pushed partial work. Dirty
unpushed work must be durably handed off or retained by the old owner; absent
that mechanism, recovery fails closed and does not release ownership. Cooldown
belongs to the exhausted capacity profile, so unrelated profiles remain
eligible. Namespace-wide discovery and admission consult all profiles sharing
`capacityGroup`; unrelated capacity remains eligible. The default cooldown is
15 minutes, a retry-control floor rather than a claimed provider reset time; a
validated provider reset hint on the exhaustion diagnostic extends the
deadline to that reset when it is later (#866). Retries of the same exhaustion
do not extend its deadline. Successfully settled
exhaustion history permits rediscovery with a fresh opaque source attempt ID;
the successor name incorporates the settled predecessor UID, and the old run
is retained for diagnostics. Source-issued ownership is reacquired before launch.

Opt-in native resumable capacity parking (#934) extends this channel without
changing the default. A lane's `capacityParking` policy parks a confirmed
native exhaustion only after writers drain and a valid checkpoint and safe
workspace proof exist. It releases the lane slot and keeps the run in
`BlockedExternal` with a durable `status.capacityPark` record. An optional
`source.CapacityOwnershipRetainer` capability renews and fences source ownership
across the wait. Unsupported or unsafe parks settle through the existing
`CapacityRecovery` handoff. An eligible checkpoint resumes in the successor only
after a fresh valid claim matches its immutable goal, branch, lane
compatibility, and source identity. Bounded probes with jitter honor cooldown,
concurrency, suspension, external capacity, and ownership expiry. Cancellation,
corruption, expired ownership, and changed authority discard the resume record.
The operator read model projects the bounded waiting and recovery fields.

A capacity-exhaustion run whose every pod — the only handle to its pod-scoped
workspace — is gone, while the workspace-safety evidence does not prove partial
work is safely held remotely, carries a durable, bounded workspace-loss record
at `status.workspaceLoss` (#1175). It distinguishes a workspace that can no
longer be reached from one merely retained dirty. The record claims only
inaccessibility: never a clean tree, never a dead writer, never a settlement
change, and no workspace content or secrets. The operator read model projects
it with the last remote head the run verified.

The legacy OpenCode runtime is pinned in the image by `Dockerfile`'s
`OPENCODE_VERSION` (currently 1.18.31). Its `run --format json` event stream
is the only accepted exhaustion seam: `error.name=APIError` carries provider
evidence in `error.data.statusCode` and `error.data.responseBody`. The response
must confirm exhaustion using the shared classifier or carry a
configured exhaustion code/type (with MiniMax code 2056 configured by that
deployment); generic 429, ordinary process failures, assistant prose, and
stderr do not prove exhaustion. On the recognized event the executor kills the OpenCode
process group before observing git state and never resumes that turn. Git status
includes tracked and untracked changes; an empty snapshot requires no commits
since start and no local changes, while pushed work requires fetching the exact
run branch and matching its remote tip to HEAD. Unverifiable state remains held.

Before enabling this in a deployment, configure the verified provider token
(for MiniMax 2056, `COURIER_MODEL_EXHAUSTION_CODES=2056`), build and publish
the executor image with the pinned runtime, deploy to a non-production lane
using the same `opencode`
executor, and run both (1) an issue claim and (2) an existing PR-fix claim on
the shared queue. Induce a confirmed MiniMax 2056 response while each run has
an existing branch/PR; verify the exhaustion event is followed by process-group
termination, `BlockedExternal` plus `CapacityRecovery=True/Settled`, no further
model calls, retained predecessor history, and a fresh local-lane successor on
the same issue branch or PR without a duplicate PR. Also verify generic 429,
unknown provider errors, dirty unpushed work, and remote mismatch do not settle
ownership. Capture run names, event excerpts, source state, and successor
identity for both paths. Do not close #327 until this deployed smoke succeeds.

Dispatch and Courier are independent systems connected by an adapter, not hard
dependencies. Dispatch #1259 supplies dedicated fenced capacity handoff APIs;
only the Dispatch adapter knows their HTTP routes, issued claim/handout receipts,
and generation semantics. Discovery declares the configured opaque capacity,
claims preserve source receipts in bounded opaque run metadata, and PR-fix
settlement validates the returned resolution rather than treating HTTP 200 as
proof of release. Ordinary external waits and task failures keep their existing
semantics; capacity exhaustion does not first park the queue as an external wait.

The core requires trusted, semantically validated workspace evidence before
invoking `CapacityRecoveryPreparer` and `CapacityRecovery`. The native control
runtime's workspace observer is the trusted producer; model-writable terminal
text and legacy OpenCode termination labels are not trusted evidence. Missing
evidence, dirty work, malformed claims, and unknown remote state hold ownership.
The native producer proves only a clean, unchanged integration workspace safe;
committed work is safe only when a fresh trusted broker snapshot confirms the
existing work ref at exactly the integration HEAD; local-only commits remain
held. Evidence absence and a run UID are not proof. No automatic dirty-work
transfer is claimed. Source-specific receipts are sensitive opaque metadata,
never model inputs or capacity identities.

Legacy recovery uses a separate workspace-observer container and UID in the
existing coordinator pod. A trusted init container pins the initial remote head
before OpenCode starts. Only the observer mounts its private baseline, Kubernetes
read token, and termination output; the writer mounts none of these. The observer
uses a run-scoped service account with `get` permission for its own pod only.
The complete run-scoped identity — ServiceAccount, Role, RoleBinding — is
provisioned and ownership-verified before the coordinator pod is created, so a
foreign same-named resource is never admitted under or silently adopted; a
provisioning failure releases the claim only when the slot is proven empty,
otherwise it stays Claimed as provisioning-in-flight. It
waits for kubelet's coordinator-container `Terminated` state before reading the
workspace read-only. Process-group cancellation is not itself release proof.

The observer never runs Git in the writer's repository. It fetches the
operator-pinned remote URL and exact branch into private storage, disregarding
workspace Git configuration, hooks, index, replacement refs, and alternates. It
compares every workspace file (including ignored/untracked files, excluding only
the root `.git` directory) against the trusted remote tree, including modes and
symlink targets. Unsupported/submodule trees, unreadable paths, local-only heads,
and ambiguity fail closed. An absent work branch can be `empty` only when the
workspace matches the independently pinned baseline; existing branches require
an exact freshly fetched `pushed` head.

The operator re-reads the pod uncached, verifies the run owner UID, pod UID,
writer container ID, isolated observer specification, protected init baseline,
and observer termination result before persisting safety evidence. Model-written
executor termination text remains a claim only. The existing source recovery
path still waits for the entire pod to terminate and applies its unchanged
source fencing, capacity cooldown, retained-history, and successor rules. Native
workspace observation remains unchanged. Keep #327 open until both legacy
handoff paths and the isolated deployment smoke have recorded passing evidence.

PR-fix reports carry the stable settlement idempotency key and must return a
matching deferred resolution. Dispatch issue handoff currently lacks a durable
same-key success replay surface: after source release succeeds but the run status
write is lost, a stale-token response remains a conservative hold rather than
manufactured success. Normal issue and PR-fix handoffs materialize successors
while retaining predecessor history, and fresh remote proof permits takeover of
pushed work on the existing branch/PR. An issue release with both its response
and matching audit evidence lost is not automatically recoverable: diagnostics
and history remain held, and retrying the consumed receipt cannot release a
replacement claim. Dirty/unpushed work likewise requires manual preservation.

Manual recovery for ambiguous or unsupported handoffs is item-specific:

- Inspect live source ownership, the run and its pods, the remote branch/PR,
  and the exhaustion evidence. Unknown failures and explicit human holds do
  not authorize release; quota reset alone does not authorize requeue.
- Stop and confirm termination of every old writer before changing ownership.
  Preserve dirty/unpushed work using the existing evidence retrieval procedure
  before removing its workspace; evidence capture is bounded and best-effort,
  not an automatic transfer or proof that every edit survived.
- If release is ambiguous, compare live source ownership and the retained
  attempt receipt with source audit/history. Do not mark the old attempt settled
  without positive evidence, or clear a replacement owner's claim to force a
  retry. If evidence is unavailable, leave the diagnostic hold and use the
  source's explicit item-specific operator recovery procedure.
- Use the source's explicit operator recovery procedure only after confirming
  ownership again. Current Dispatch issue unclaim is not attempt-fenced, so
  even repeated reads are not a substitute for atomic fencing. Do not automate
  release/reclaim races or bulk requeues with that endpoint.
- Confirm the replacement uses the existing branch/PR and fresh source attempt
  identity. Retain the old run and diagnostics; do not delete history to bypass
  rediscovery. Capable connectors can use the implemented core settlement and
  fresh-attempt discovery path; unsupported connectors still require manual
  recovery and must not emulate atomic fencing with ordinary release calls.
- When the workspace-loss record proves the workspace unreachable, restart only
  from a revalidated remote head, only with explicit operator acceptance of the
  lost unpushed edits recorded in the recovery note, and only through the
  source's fenced item recovery (docs/capacity-exhaustion-recovery.md).
  Settlement does not fence this manual restart: unsafe evidence stops
  settlement before any source call, and explicit retry refuses
  BlockedExternal, so the settlement idempotency key and the settlement
  generation fences never run on this path. The operator first verifies the
  source item's current attempt is the recorded one — a missing pod object
  never proves a dead writer — and the restart confirmation must bind to that
  attempt through the source's operator recovery: writer-liveness refusal, a
  confirmation token pinned to the records the operator read, and a fresh
  generation that leaves the old one fenced. When the source cannot fence the
  release to the recorded attempt, the operator escalates instead of
  restarting.

## Sources

Pluggable adapters over a generic interface. An adapter both *creates* runs and
*transitions* work-state back.

- **dispatch** (first-party, native — no bridge). The operator *is* the dispatch
  client: claim, in-progress, in-review, needs-human, and watching the pr-fix
  queue to materialize `fix-pr` runs. This replaces the foreman-dispatch-bridge
  entirely. A `next-task` offer's free-text `reasons` are never dropped: the
  adapter bounds and sanitizes them into the run's assignment context
  (`assignmentReasons`) plus one normalized `assignmentKind` (heuristic by
  contract — Dispatch documents reasons as free text, not an enum), carried on
  the immutable spec and never part of work identity or fencing.
  A resolve-issue `handed-off` report sends a task report with
  `outcome="handed-off"`, the PR, and the verification error; it is neither
  `ready` nor a `BLOCKED` queue mark, because Dispatch discovers the failed
  checks through its own `POST /api/pr-followup/sync` and enqueues repair
  independently. Dispatch accepts this neutral outcome since
  misospace/dispatch#1226; its task report does not settle the PR-fix queue.
  Courier still recognizes unsupported-outcome HTTP 400 responses from older
  or incompatible Dispatch servers and waits for explicit operator retry.
  A transferred work item may also arrive carrying the inbound half of an
  escalation lane transfer: a bounded brief (`target`, `decisionNeeded`,
  `alternativesConsidered`, optional `evidence` and `workCompleted`) that the
  previous run's lane handed to this one. The adapter parses it under the same
  contract the delivering peer enforces — absent and malformed stay
  distinguishable, and a malformed brief skips the offer without failing the
  poll. The brief persists on the immutable `spec.inboundEscalationBrief`,
  bounded in runes, and passes through the run's trusted redactor before it
  reaches the coordinator prompt. The claim echoes the delivered brief back
  exactly as `escalationBrief`, threaded from the run's durable spec; the
  encoded work ID and its dedupe identity carry only a non-reversible digest
  of the brief — the transfer-epoch marker that keeps a re-transfer carrying a
  changed brief from being absorbed by a run retained for the earlier one, and
  the queue-backed follow-up identity spells the epoch beside its generation
  fence — never the model-authored text, so the identifier stays safe for the
  diagnostic consumers that log it. A claim the peer refuses with its
  acknowledgment error is terminal for the run: the refusal happens before any
  lease or label write, so there is nothing to release, and the terminalization
  publishes no lifecycle report — the run's `LifecycleReported` condition
  settles as `NotRequired` in the same status patch as the terminal phase, so
  the source's failed-attempt accounting never fires for work that never
  executed. A peer that sends no brief keeps byte-identical behavior in both
  directions.
- **github-label (implemented; gitlab / forgejo / tangled planned)** — a
  labeled issue becomes a resolve-issue run and a labeled pull request becomes
  a fix-pr run. Both labels are configurable (defaults `courier` and
  `changes-requested`; the fix label replaces the vaguer "CHANGES_REQUESTED
  review state" trigger, which needs a PR scan the forge seam does not offer).
  Every read and write routes through the forge capability seam's typed
  `list-work-items-by-label` and `remove-work-item-label` capabilities — never
  a forge-specific CLI. Label state is the source truth: claim, release, and
  transition are no-ops (the runner's source-plus-work-identity dedupe is the
  claim), and a settled run removes its trigger or fix label so resolved work
  is not rediscovered after retention expires.
- **cron** — scheduled work (the weekly audit, backlog grooming). This is what
  makes Courier the successor to the pre-Foreman cronjobs: scheduled and
  queue-driven work collapse into one mechanism. One adapter and discovery
  runner per lane; occurrence identity is the job name plus the scheduled
  boundary instant (`<job>@<unix-seconds>`), so repeated polls, restarts,
  and replicas dedupe the same occurrence while future occurrences stay
  distinct. Missed occurrences are skipped, never caught up — the in-process
  cursor starts past every boundary before startup and never rewinds, so a
  completed occurrence cannot be re-materialized after retention cleanup.
  Discovery is capacity-bounded: each poll admits at most the lane's
  remaining capacity, deferring due jobs without consuming their cursors, so
  simultaneous boundaries cannot oversubscribe a lane. Schedule file
  transport, timezone semantics, overlap behavior, and the at-most-once
  delivery shape are documented in
  [docs/cron-schedules.md](./docs/cron-schedules.md).
- **cli / web** — ad-hoc injection: "run this issue that isn't in dispatch."

Dispatch is an adapter, not a dependency. Dispatch is a separate product; Courier
(a coding executor) must never make dispatch features depend on it.

### Lane bindings

One deployment binds one or more Dispatch queue lanes to Courier LaneProfiles;
each binding runs its own discovery runner polling `next-task` with its lane.
Discovery is the only lane-scoped call — claim, status, and reports are
addressed by issue identity, so bindings share them. Two bindings never admit
the same work item because CoderRun dedupe keys on source plus canonical work
identity, not lane. The run name hashes that same identity so concurrent creates
remain atomic even when incidental metadata makes the opaque IDs differ; the
winning run still stores its original `WorkItemID` for lifecycle calls. Suspending
or capacitating one LaneProfile affects only that profile; several bindings may
share a LaneProfile, and then they share its suspend gate and capacity. Before
Dispatch discovery, each runner counts empty-phase, Pending, Claimed, and Running
CoderRuns on its profile and pauses discovery when those reservations meet
`spec.concurrency`. This is deliberately more conservative than operator admission,
which counts only Claimed and Running: Pending and empty-phase runs represent
already-materialized but not-yet-admitted work, and reserving them prevents a
binding from hoarding more Dispatch items while it waits. Do not extend this
predicate to operator admission: a Pending run at concurrency one would count
itself and block its own admission. Verifying and later phases do not reserve
execution capacity. The gate uses one pre-discovery list snapshot, not an atomic
capacity lease, and checks only once per poll; stale reads or a source returning a
batch may still materialize work beyond available slots. It also cannot make
Dispatch hide an already-discovered Pending head from a free sibling profile.
Courier previously offered Dispatch-side queue exclusion for retained work —
discovery passed retained same-source work IDs as opaque `exclude_pr_fix`
exclusions — but that wire mechanism is retired (#1169 review): the Dispatch
connector reports the `discovery-exclusions` capability unsupported and
degrades `DiscoverExcluding`/`DiscoverForCapacity` to plain discovery. The
retired `--dispatch-pr-fix-exclusions` opt-in flag remains registered as a
deprecated, ignored option — the manager logs a startup deprecation warning —
so an existing deployment still passing it through manager arguments keeps
parsing. The runner still ranks retained runs and passes them through the
source-neutral exclusion contract, but Dispatch no longer encodes them. The
wire fence is generation-granular and agent-agnostic, so it could not express an inbound
brief's transfer epoch: any retained queue-backed followup-pr generation can
receive a brief later, and a re-transfer under a changed brief is a distinct
delivery the epoch-bearing local dedupe identity must materialize — a
generation fence would suppress it Dispatch-side, before the identity ever
applies. And because the runner fences every retained run in the namespace,
one agent's retained run suppressed that generation for every other eligible
agent, including one that could actually run it. No wire exclusion was safe
to send, so the exact fence is local: the runner's epoch-exact `WorkIdentity`
dedupe absorbs a re-offer of the same delivery, and Dispatch's per-agent,
per-generation hand-out ledger scans past candidates the agent was already
handed. The hand-out itself is acknowledged, not excluded:
the moment a runner materializes the CoderRun that owns a queue-backed attempt, the adapter
acks the stamped hand-out through Dispatch's generation-pinned, idempotent
`pr-fix-queue/ack` endpoint (#456) — the #1211 worker contract that keeps a
settled park's hand-out fully accounted and keeps the stale-handout reclaimer
safe to evaluate; a failed ack is logged, never fatal, because a lost
ack must degrade to the reclaimable state the reclaimer exists for rather
than block materialization. The ack is attempted at materialization with a
bounded retry, and re-attempted whenever the source re-offers an item
whose run already exists: the ack is idempotent and only the endpoint's
known moot refusals are no-ops — 404 with the known `pr-fix item not found`
response, 403 with `reason: "not-handed"`, and 409 with a known moot
reason — so a repeat attempt is always safe, while an unexpected 403 or 404
(worker-scope or auth rejection, older deployment, missing route) is not
ledger evidence and surfaces as an error like any other failure, and a
hand-out whose ack failed at
materialization is recovered on the next poll that still sees the item rather
than waiting on the reclaimer. Acknowledgement is a second phase of the
pass, never inline work: each offered item is queued and every item is
materialized first, then the queued acks drain under a concurrency cap (4),
a per-attempt deadline (3s, so a stalled endpoint cannot spend the shared
Dispatch client timeout), and one drain budget (15s) for the whole pass.
The budget is sized so a single item's worst case — three attempts plus two
backoffs, ~9.2s — still fits inside it, so an item draining on its own keeps
its full retry budget, while total ack latency per poll stays capped
regardless of how many items the source offers. Three attempts is an upper
bound, not a per-item guarantee: an item queued behind a stalled endpoint gets
fewer — possibly just one — before the budget abandons it, because how many
attempts an item gets depends on its queue position. Whatever the budget
does not cover is abandoned with an info log, never an error return, and never
blocks another item's materialization. A persistently failing ack still
degrades to the reclaimable state the reclaimer exists for, and terminal
settlement reports release the hand-out regardless. While
discovery is paused, Dispatch `next-task` and stale-item bookkeeping are
deferred until a later poll.

A binding may also declare fallback queue lanes: the Dispatch queue lanes
polled after its own queue lane, in the configured order. The binding polls
them sequentially, never in parallel, and under the same LaneProfile, so they
share that profile's capacity, suspend, and cooldown gate. Only an explicit
successful idle answer — the queue saying it has no work — permits the next
queue lane. Any other answer ends the pass: a work offer ends it at the first
assignment, and an authentication failure, a timeout, a malformed or ambiguous
answer, an ownership refusal, and a stale decline all end it without polling
another queue. A binding never races its queues against each other and never
reserves work speculatively, so a fallback lane is a place to look after the
primary lane is empty, never a way around an admission or ownership refusal. A
dedicated rebase executor cannot declare fallback lanes: its rebase-only
intake contract is declared for the lane it polls, so it keeps polling that
lane alone.

The queue lane that served an offer, and the agent that owns it, ride the
opaque work identity and the claim receipt, so every later boundary
recognizes work a fallback queue produced. They are not part of what the work
item is: the same work offered from a different queue lane keeps the same
dedupe identity and the same run name. Ownership authorizes only the
configured queues — the claimant's own queue lane and its fallback lanes —
and the queue lane the offer came from is the lane the verdict is judged
against. The selected queue lane is named in the connector's structured log
lines, without credentials or receipts.

### Dispatch follow-up attempts

Dispatch owns the actionable attempt, not Courier's runner. A queue-backed
`followup-pr` carries `prFixItem.{id,generation}`; the row ID identifies the PR
queue item and its persisted integer generation identifies one dispatchable
attempt. Additional evidence while that attempt is QUEUED belongs to the same
attempt; a transition from a settled item back to QUEUED creates a new one.
Courier's opaque `WorkItemID` includes both fields, so a retained
`AwaitingReview` CoderRun deduplicates an exact repeat but cannot suppress a
new generation. The CoderRun and its lifecycle report remain records of the
*old* attempt, even if Dispatch observes newer feedback before the report
arrives. Report retries use the run's stable idempotency key; a repeated report
cannot apply settlement twice.

The Dispatch settlement contract to implement is: bind settlement to the issued
item ID and generation, and compare against the head SHA observed **at attempt
start**, not the mutable head SHA on
the queue row at report time. If the head did not advance, do not claim a fix;
if new feedback or a new generation arrived, do not overwrite it. Status and
history should agree in one conditional transition; a late report may be
audited as stale but cannot settle or requeue newer work. The PR-fix queue,
report handler, and head guard are Dispatch-owned. Courier's Dispatch adapter
only transports the token and maps the outcome. A successful `fix-pr` report
must not mark the linked issue done: only a verified merge can resolve it.
Linked-issue associations from the queue must be checked before any issue
mutation, never used as authority on their own.

A linked-PR follow-up served from a recomputed issue-health flag has *no*
`prFixItem` identity. Courier cannot infer a durable generation from PR head,
reason strings, issue ID, or wall-clock time: unchanged-head new reviews and
stale health snapshots defeat those heuristics. Until Dispatch gives this path
persistent attempt identity and settlement semantics, Courier must not fabricate
one. That separate Dispatch change is tracked by misospace/dispatch#1045; an
adapter fallback/dedup change is conditional on its wire contract, not a generic
core retry or a metadata-hash substitute.

#### Recoverable dependency blocks across the Dispatch boundary

A `BlockedExternal` run must reach Dispatch as a recoverable dependency wait,
not as a regular failure: `resolvePrFixFromAgentReport` treats `outcome:"failed"`
as an attempt to be reissued, advancing the issued generation and incrementing
`fixAttempts` until it eventually surfaces `status:"BLOCKED", lane:"NEEDS_HUMAN"`
at the cap — exactly the human park the new phase is designed to avoid. The
Dispatch adapter therefore publishes a dedicated `outcome:"waiting-external"`
task report and, for queue-backed follow-ups, a generation-fenced
`status:"WAITING_EXTERNAL"` queue mark. Both writers present Dispatch's
structured `externalWait` dependency (misospace/dispatch#1250, shipped in
dispatch#1273): the `cooldown_recheck` predicate over an `external_service`
ref naming the attempt receipt, because Courier's wait has no
forge-verifiable dependency — a mark or report without the contract fails
closed to a `PARKED`/`invalid_wait` park nothing re-offers (#786). The shared
receipt-fenced decline release behind rebase and ownership refusals presents
the same contract, so a decline re-offers on the queue's bounded recheck
deadline rather than parking; on a pre-#1250 Dispatch that refuses the
unknown field, the release surfaces as refused and the documented bounded
recovery path (the per-generation decline latch and the stale-handout
reclaimer) applies unchanged. Dispatch is expected to treat both as
no-ops for fix-attempt accounting: do not advance generation, do not increment
`fixAttempts`, do not surface as a human block, and keep the item discoverable
so a future discovery cycle can reactivate the work. Recovery requires a fresh
source-owned durable attempt identity. Dispatch's waiting queue reactivation
issues a new generation after its cooldown; Courier materializes a distinct
CoderRun and retains the previous run, diagnostic, report/retry intent, and
owner-referenced evidence. Same-identity reoffers remain suppressed, including
legacy Dispatch bindings, regardless of lifecycle report publication. Courier
never deletes history to escape dedupe and never invents a generation or retry
policy for adapters lacking durable attempt identities. Omitting blocked work
from discovery exclusions allows the source to reactivate it, not permission
to rerun the retained attempt every poll. Until
Dispatch
learns these signals, Courier emits them forward-compatibly; a legacy Dispatch
rejects the report, and the controller holds it as a pending report on the
unsupported-outcome path — automatic retries stop until an operator retry
annotation re-publishes it once Dispatch accepts the signal. The contract
change is tracked alongside #267; the source-neutral `blocked-external` lifecycle result and
`BlockedExternal` phase in the operator are unchanged.

#### Lane transfers across the Dispatch boundary

An `escalated` run must reach Dispatch as a lane transfer, not as a failure and
not as a human park. Dispatch's `outcome:"failed"` report advances the issued
generation and increments `fixAttempts` until the item surfaces as
`status:"BLOCKED", lane:"NEEDS_HUMAN"`. That would park the work for a person
who is not its addressee, and the escalation target would never see it. The
Dispatch adapter therefore publishes a dedicated `outcome:"escalated"` task
report with the escalation block (`target`, `decisionNeeded`,
`alternativesConsidered`, `evidence`, `workCompleted`), and it sends no
queue-backed mark at all: every mark in the current vocabulary parks the item
for a human (`BLOCKED`) or names a dependency wait (`WAITING_EXTERNAL`), and
neither is true of a lane transfer. The report leaves the item live
(`in-progress`), and Dispatch is expected to treat it as a no-op for
fix-attempt accounting: do not advance the generation, do not increment
`fixAttempts`, and do not park the item.

Dispatch owns what happens next. It creates the escalation-lane item, carries
the brief, and transfers the claimant to the escalation identity it configures
for that target. Courier's contract ends at the declared outcome: any other
source applies its own policy to the same result.

Courier emits the signal forward-compatibly. The adapter declares the
`escalation-outcome` capability on every next-task poll and sends the escalated
outcome only when the intake acknowledgment grants it. A Dispatch that does not
grant the capability receives the legacy blocked report and PR-fix queue mark —
the prior human-decision settlement — so the work is never left pending and no
operator action is needed. Only a peer that granted the capability and still
rejected the outcome is treated as version skew: the controller holds the
report as pending on the unsupported-outcome path, automatic retries stop
until an operator retry annotation re-publishes it once Dispatch accepts the
signal, and the run itself is never failed by that rejection: it keeps its
terminal phase, its diagnostic, and its durable escalation record, and the
work item never burns attempt budget it did not spend.

### Execution observations

Courier reports optional, source-neutral execution observations so a source can
display live work without fabricating its own session, claim, or heartbeat rows
(misospace/courier#633, companion misospace/dispatch#1495; neither release
blocks the other). `source.ExecutionObserver` carries the contract:
current-state upserts with the run's durable identity (UID), the source's work
identity, mode, adapter name, observed state, and timestamp. States map the
run's own phases only — running, verifying, awaiting-review, and the terminal
family — so an observation never infers model progress from pod or process
existence, and a stale or absent observation is unknown coverage at the source,
never proof no execution exists.

Reporting is non-authoritative best-effort observability: absence, rejection,
or failure must not gate discovery, claim/admission, launch, status updates,
publication, lifecycle settlement, recovery, capacity release, or retention,
and the optional report joins no existing success or settlement gate. The
controller publishes on state change (and re-publishes the current state after
an operator restart, which converges because the source keys current state by
run identity — the report is an upsert, and the wire's idempotency key only
deduplicates byte-identical deliveries), under a per-attempt deadline and a
per-run failure cooldown, with no queue, timer, or storage beyond a
process-local last-reported marker bounded by the live-run set. A failure
re-attempts on a later reconcile once its cooldown passes; the report never
gates a lifecycle outcome. The cooldown length follows the failure class so a
wedged endpoint is not hammered and a broken payload is not retried at the
transient rate forever: a permanent payload rejection (a 400/403 the same
payload trips again) waits out a long permanent window, an authoritative
Retry-After hint from the source is honored as the cooldown, and a transient
failure (5xx, transport) waits out the short transient window. Cooldowns are
measured from response receipt, not from the pre-request clock.

Retry traffic is bounded across the connector, not only per run. While a source
is in a failure posture — it has rejected a recent report — every observation
attempt for that source, fresh attempts and cold-start re-publications
included, is paced to at most one bounded attempt per pacing window, reserved
atomically before any I/O so concurrent attempts serialize to one per window.
A source no attempt has probed yet — the map a restart leaves behind — admits a
single in-flight probe instead: the first attempt reserves the probe slot
before its I/O and concurrent first attempts wait out the probe's deadline
rather than all racing through, so a restart cannot re-fire the whole retained
set at once either. A slot past its deadline with no outcome is treated as
abandoned and reclaimed by the next attempt, so a probe whose outcome never
runs cannot hold every later attempt. Many retained runs retrying a failing
endpoint cannot recreate the retry storm that trips source rate limits. The
per-run rejection cooldown still names only the failed run/state pair, so a
genuine state change is never held by that cooldown; the aggregate source bound
does hold it, paced, so a corrected
payload or a relevant state change is delivered on the next wake rather than
skipped forever. An authoritative Retry-After hint is honored at the shared
source gate as well as per run: while the server's guidance is unexpired, every
attempt for the source waits it out, and a successful report clears the failure
posture without erasing an unexpired rate-limit deadline — a later accepted
report does not lift the server's guidance. The posture clears as soon as the
source accepts a report, so recovery is not paced, and each publish reads the
run's current phase, so suppressed states coalesce to the latest eligible
state. That state is delivered on the earliest of the run's existing wakes —
the Verifying poll, the awaiting-review merge cadence, the terminal retention
cadence — or, for a quiet-phase run with no closer wake, one bounded
observation-only wake the reconcile schedules at the pending delivery time:
the cap never lengthens an existing cadence and never holds retention or
settlement, which keep their own schedule on every wake. The posture and the
per-run marker stay process-local and bounded by the live-run set and the
source count; nothing is queued or persisted, and the only requeue on an
observation's account is that bounded wake.

Mixed versions are negotiated, not lockstepped. A bare 404/405/501 on the
observations route is proven version skew: the client latches the feature
unsupported for the process, flips the `execution-observations` capability
gauge, and short-circuits further reports without an HTTP round trip —
re-probed by the next operator process after a peer upgrade. This latch trusts
a companion-contract obligation: the route never reserves 404/405/501 for
per-item reasons. 401/403, 429, and 5xx are never "unsupported": they stay
distinct retryable classes and never trigger a fallback to weaker auth or
another endpoint. An adapter without the seam reports the unsupported posture
rather than imitating the observation through an ordinary lifecycle call. Old
clients are unaffected: the route and its fields are additive, and an old
Courier simply never sends, which a new Dispatch displays as unavailable
coverage rather than an empty execution set. Sources fence primarily by state
kind — terminal observations are never replaced by non-terminal ones — with
`observedAt` ordering non-terminal changes and driving staleness display.
Observations never carry claim receipts, fence tokens, lease data, secrets,
prompts, or work output: telemetry must not claim source ownership, and the
report travels under the existing authenticated agent identity.

## MCP surface

The legacy coordinator pod currently receives forge access through MCP, alongside
model-controlled tools and credentials. MCP is a tool interface, not a trust or
security boundary; this path is explicitly insecure. In the target architecture,
model-influenced forge requests pass through trusted control code and a trusted
broker that enforce semantic forge, repository, and ref policy. MCP may be used
as a provider interface only where those same typed semantics are enforced. The
MCP/provider contract and blockers are detailed in [HARNESS.md](./HARNESS.md).

Other possible tools include **context7** for library documentation and the
optional **metrics mini-MCP** for current model load; neither grants forge
authority.

Availability is preflighted: before the goal runs, the bootstrap makes one
bounded check of the configured servers using the run's own config and
environment. A server that is configured but unreachable is named to the
coordinator — in its framing, in a `capability.status` event, and in the
no-work terminal reason — so the model knows the tool is absent instead of
hunting for it. A failed optional capability never fails or gates the run; it
only informs.

## Security and boundaries

- **Current legacy mode is insecure:** the coordinator pod includes model-
  controlled processes and forge credentials, and its raw push credential may
  write any ref the credential permits. MCP restrictions, process conventions,
  and prompt-level merge denial do not contain a compromised or misbehaving
  process. The existing deployment must rely on credential scope and protected
  default-branch configuration as external mitigations, not as a semantic ref
  boundary.
- **Target boundary (designed; implemented for the isolation slice as opt-in
  deployment-level secure mode — the legacy coordinator remains the default
  and is explicitly insecure, and the model-facing harness is #124+):** trusted harness control makes
  model calls and validates model-influenced operations; one trusted broker per
  run holds forge/git credentials, enforces resolved repository/ref policy, and
  writes only that run's harness-owned status. Control authenticates with a
  projected, pod-bound 600-second `courier-broker` audience token; the broker
  TokenReviews every request and checks the authenticated service-account UID
  and current control-pod incarnation. Runs live in a namespace dedicated to
  that purpose where no subject other than the operator can create, patch, or
  delete pods: a clean-spec pod copy in the run namespace could otherwise
  present itself to the broker as control, because no namespace-resident
  material distinguishes it. Control-to-worker tasks use signed
  run/incarnation-bound envelopes; the worker has no secret, service-account
  token, or signing key. Worker network access is limited to the dedicated Go
   module/checksum cache and no DNS, never broker or forge. Control serves no
   port and only dials out, so its ingress admits the run's own pods and
   nothing else. The reply to a control-originated connection lands on
   control's ephemeral port. A datapath that does not recognize that reply as
   established drops it under a deny-all ingress, which leaves the broker
   unreachable on datapaths that put kube-proxy in the service path beside
   Cilium. The admission covers the run's untrusted worker, so the worker's
   own deny-egress is what keeps the worker from reaching control.
   Enforced
   network policy, live deny probes, and secure preflight fail closed before
   workload exposure; the broker's own API-server allow path is probed the
   same way, and on identity-based CNIs such as Cilium the deployment must
   supply a companion policy granting the run's broker pod
   `toEntities: kube-apiserver`, because vanilla NetworkPolicy cannot express
   it (#680). The preflight separates static admission/spec checks from
  live probes, and neither proves a privileged cluster actor cannot create or
  mutate pods outside those controls — a stated residual risk, not a closed
  hole. [HARNESS.md](./HARNESS.md) specifies the contract; the isolation wiring
  (pods, broker, signed worker protocol, preflight, revocation) and the native
  model client (stream normalization, role binding, brief delegation,
  capability health) are implemented behind secure mode, while artifact
  integration and publication (#125), authenticated status semantics (#126),
  and real-cluster e2e acceptance remain outstanding.
- **The chart owns the deployment-level model-gateway egress policy.** In the
  run namespace the chart renders one NetworkPolicy that grants the
  control/coordinator pods egress to the model gateway's pods and to nothing
  else. Its source selector is not configurable: the chart hardcodes the
  operator's coordinator label keys, and a chart test asserts the rendered
  selector's key set is exactly those keys, that each key is stamped on a
  coordinator pod with the same value, and that the selector matches no
  worker, broker, or probe pod; its destination (namespace, pod selector,
  port) comes from values. The policy is unioned with the per-run policy,
  never a replacement for it, and grants no worker path. The Cilium
  companion policy for the broker's API-server path (#680) stays
  deployment-specific, because `CiliumNetworkPolicy` is a CNI-vendor CRD a
  CNI-agnostic chart must not render.
- Merge remains a human gate. Neither the target broker nor autonomous roles may
  merge, mutate the queue, or access destinations outside the resolved policy.
  The target coordinator may request permitted publication, but cannot bypass
  broker policy.
- Cluster-scoped authority names are per-release. The broker TokenReview
  ClusterRole carries one fixed name, so two secure releases side-by-side would
  fight over the single cluster-scoped object; `secure.brokerTokenReviewClusterRole`
  renders the ClusterRole and `--broker-tokenreview-cluster-role` binds the
  per-run ClusterRoleBindings to that same per-release name (empty keeps the
  historical name for a single release). CRD ownership stays singular: a
  side-by-side release sets `crds.enabled=false` and evolves the CRDs
  out-of-band. Leader-election leases are namespaced, so separate operator
   namespaces are already isolated; two releases sharing one operator namespace
   need distinct `ownership.leaderElectionID` values (#632).
- Binding that role is a separate, chart-scoped authority. Creating the per-run
  broker ClusterRoleBinding is refused by API-server anti-escalation unless the
  operator can bind the referenced ClusterRole, so the secure chart grants
  `bind` on `rbac.authorization.k8s.io` `clusterroles` `resourceNames`-scoped to
  the effective broker TokenReview ClusterRole. It is rendered only when
  `secure.enabled` and re-scoped with `secure.brokerTokenReviewClusterRole`, and
  is deliberately a chart-only grant — never the `+kubebuilder:rbac`-generated
  operator ClusterRole — so legacy-only installs gain no bind authority and
  nothing beyond this one named role is ever bindable (#640).
- Source-state transitions (claim, in-review, needs-human, resolve) are the
  operator's, done by deterministic code — the one place non-determinism would be
  dangerous, kept mechanical.
- **No run- or model-controlled data can register skills.** Skill bundle
registration is deployment-controlled setup: CoderRun, source, issue,
pull-request, and model data can never add, replace, or redirect a bundle,
and skill bytes are untrusted data exposed to workers later, not trusted
control code — registration grants no shell, forge, or Kubernetes authority.
- Provider credentials for model access are a per-deployment secret concern,
  and the core assumes no particular provider. In legacy mode the pod itself
  holds whatever its lane needs (an Anthropic, OpenAI, or MiniMax token, a
  local endpoint's key, any combination); in the target design the provider key
  belongs to trusted harness control, and workers do not call models directly.
- **The operator's own forge identity is a separate seam from pod credential
  injection.** The operator reads forge state outside any model-controlled pod —
  post-review PR state, existing-PR head resolution, Dispatch PR state, merge
  observation, admission-time provider reads, and the label source's discovery
  and settlement — with one credential pair settled once at startup. The
  observer-only seam `--observer-credential-secret`/`--observer-credential-key`
  wins over the legacy pod-injection flags `--github-credential-secret` and
  `--git-credential-secret` (with the matching token-key fallbacks), and the
  seam is atomic: a key without a seam Secret is a startup error, never a
  silent re-key of a legacy Secret. The seam is never rendered into
  `executor.PodConfig`, so a Secret named only there is structurally absent
  from the pod injection that reaches model-controlled coordinator pods: those
  pods take every Secret they get from the legacy credential flags and
  `--executor-environment-secret` alone. (The secure control pod is trusted
  harness control, not a model-controlled pod, and holds only operator-
  generated per-run material — the model-gateway key copy, the signing key,
  and the broker CA — never an upstream forge credential.) Secure mode rejects
  a seam Secret that any of those flags exposes to a coordinator pod, and the
  [HARNESS.md](./HARNESS.md) §9 taint rejects any registration referencing a
  Secret any of them exposes — a credential injected into a model-controlled
  pod is tainted for secure use. With the seam unset the operator's own
  identity is the legacy credential Secret: the taint already keeps every
  registration off it, and §9's migration is what removes it from pod
  injection; the resolution itself is identical to the legacy chain. A secure
  deployment therefore binds one Secret to one upstream credential — to the
  registration and to the operator's own identity — instead of duplicating it
  into two, and the chart's label-source guard accepts the seam as a
  credential argument, mirroring the Go rule.
   GitHub App authentication can replace the static identity for operator observation and admission reads, and can supply secure brokers' forge and git credentials. The operator retains the private key, refreshes its own read-only tokens, and mints and rotates short-lived tokens into that run's credentials Secret — one token per pinned repository, each carrying only the permissions the run needs against that repository, because GitHub applies an installation token's permissions to every repository the token names: the base repository's token carries the publication writes (issues, pull requests) and the reads that gate them but no contents write, and the work repository's token carries contents write for fetch and push plus administration read so the broker can establish the pinned work ref's effective protection before serving, but no publication write; a same-repository run is the one case whose single token legitimately carries both profiles. Every secure App-mode run also mints a second, read-scoped token per pinned repository: it carries only the read permissions the model-facing `/v1/forge/call` vocabulary needs and never a write scope, and the broker serves that route through a client bound to this profile whose transport refuses a write method before any token is spent, so a regression in the route vocabulary cannot reach a write-capable credential. The read profile is a credential of its own, never a copy of the write token: an entry whose read token aliases its write token is malformed — the operator refuses it when rendering the document, and the broker's per-read validation and the launcher's freshness and create-race checks re-establish the same distinctness, so a drifted Secret can never hand the write credential to the model-facing reader. The document shape carries both profiles per entry; legacy git-transport documents omit the read profile. The document also names the publisher the credential publishes as — the App's bot account — because an installation token cannot authenticate the account endpoint and so cannot name its own identity: the operator resolves the App slug from the installation record it already reads with the App assertion and hands the bot login to the broker, and a broker that cannot name its publisher refuses to start rather than publishing under an unverifiable identity. A document-shape version bump refuses across image generations in both directions, so an operator upgrade that moves the version breaks in-flight App-mode runs' credentials until their topology relaunches — drained like a static↔App switch, never served half-recognized. An existing credentials Secret is only trusted or updated once it is proven controlled by this exact run UID, its document owner and endpoint match the run's pinned identity, and a create that loses a race re-reads and re-validates the winner; a foreign or stale-owner object fails closed rather than being read or overwritten. The broker reads the Secret through the API server and never sees the private key or a pod-environment credential, and it asks for a token by full owner/name identity, so a fetch, push, or API request against one repository is never accompanied by a token minted for another. App mode never falls back to a static token, and a run whose pinned repositories have different owners cannot launch. The broker's git credential provider serves the token only for the run's pinned base and work repositories, and the broker refuses a token document whose shape it does not fully recognize. Rotation runs at launch and from the running-phase observer: a run that no observer supervises simply lets its tokens expire, and its broker then refuses every App-mode operation — fail-closed, never a silent fallback — until relaunch or the next supervised pass re-mints. See [HARNESS.md](./HARNESS.md) for setup and limits. Label discovery and settlement still use the static credential chain.
- With the App configured, the legacy coordinator path (#871) gets the same
  refreshable credential shape for its git checkout, fetch, push, and rebase:
  the launcher mints the run's installation-token document with the
  git-transport-only profiles — base repository contents read plus metadata
  read, work repository contents write plus metadata read, merged on a
  same-repository run, and never issues or pull-request writes because the
  legacy git path performs no forge API writes with this credential — writes
  it to the run's credentials Secret under the same document the secure broker
  reads, and provisions a run-scoped identity whose only grant is one named
  `get` on that Secret, bound to the per-run guard pod's ServiceAccount.
  Before any token
  exists the launcher proves the mint identity: the base and head repositories
  must name one owner and the installation must sign for exactly that owner,
  so a cross-owner fork run is refused permanently at launch — a condition a
  requeue never clears. The App-rendered pod carries no static git credential
  at all: the `COURIER_GIT_*` pair is
  suppressed from the shared credential enumeration even when
  `GitCredentialSecret` is configured, so there is nothing to fall back to.
  `GITHUB_TOKEN` keeps its fallback to the git Secret only in static mode:
  the executor's forge-API reads are not the git transport this mode governs,
  so an App-mode pod receives it solely from an explicitly configured
  `GitHubCredentialSecret`. Every git operation the coordinator performs
  goes through the run's git egress guard (#902, moved to a dedicated pod by
  #919): the pod builder rewrites the coordinator's and the observer's remotes
  to the run's guard Service DNS
  name and port, and the guard pod — the executor binary's `git-egress` mode
  in its own pod, provisioned by the launcher before the coordinator pod and
  owned by the run — re-reads the document through the API on every
  operation, so a rotation or an expiry takes effect on the next
  operation rather than at restart. The launcher creates the coordinator pod
  only after the guard container is running, so the coordinator's first git
  operation and the observer seed find a serving guard; a guard that never
  runs holds the run in its claim, where the crashing pod is visible, instead
  of failing runs one launch at a time. The guard survives coordinator
  relaunches,
  so a replacement coordinator attaches to a guard that is already serving.
  Terminal teardown is staged, because an accepted Pod delete is not a
  termination: both the terminal reconcile and the Done settle request the
  guard pod's and the guard Service's deletion with UID preconditions, keep
  the guard pod's ingress policy until an authoritative read proves no pod
  carries the guard's run-and-component labels — the exact set the policy
  bounds, so a terminating guard can still hold the boundary while it serves,
  and that policy is the unauthenticated listener's only client bound — and
  never delete the coordinator's forge-refusal policy themselves. A terminal
  run can
  still carry a live or deliberately preserved coordinator pod, so the
  coordinator policy stays owned by the run and garbage collection removes it
  with the run after retention: the refusal holds for the coordinator pod's
  whole retained life, and the one residual window is the reap cascade
  itself, where the run object's deletion removes the policy and a still
  terminating coordinator pod in unspecified order — the same accepted
  owner-reference cascade that already removes the pod. A teardown that has
  not yet observed the guard pod absent — or whose writes failed outright —
  holds the reap and requeues while the dispatch's other terminal duties keep
  running, and the reaper holds the run object until the guard topology is
  conclusively gone, so the delete cascade never removes the ingress policy
  before the pod it bounds. The same staged teardown and absence gate guard
  the two internal stale-work deletes — the outright claim refusal and the
  pre-launch stale rejection — because a retryable launch rollback returns the
  run to Pending with a live guard under its ownerRef, and a stale delete
  issued then would cascade with no ordering between the policy and the pod it
  bounds; while the guard survives, the refusal re-drives on the ordinary
  workqueue path and the source-settlement semantics of stale work are
  unchanged. The guard is
  the boundary a prompt could never be: git tells an askpass helper nothing
  about the ref a push is about to update, but the guard sees the push
  request itself. It serves only the smart-HTTP service endpoints of the two
  pinned repository paths — fetch for both, and a push only for the work
  repository and only when every ref update in the request is exactly the
  run's approved work ref, so a same-repository push outside that ref, a
  ref deletion, the base repository as a push destination, and any non-git
  endpoint are refused before any credential is resolved or any byte leaves
  the guard. The guard injects the credential into the upstream request
  itself and serves no client authentication, so the token never enters the
  model container's environment,
  mounts, or files: the coordinator container carries neither the static
  pair nor the installation contract, and the observer containers carry no
  credential at all, because their git rides the same guard and the observer
  keeps only its projected pod identity for its own API read. The
  credential-read identity lives only on the guard pod. Workspace observation
  keeps working when no static git credential
  exists: the seed and the observer fetch through the guard. Rotation reuses the same refresh lead and mint-lifetime guard and runs
  at launch and from the legacy run's steady settle, gated on the coordinator
  pod actually rendering the App-mode marker — a static run never gains a
  Secret behind its pod's back, and an App run whose Secret is gone re-mints.
  A rotation on either path — secure or legacy — carries the credentials it
  replaced into the same Secret under a distinct superseded key while GitHub
  still honors them, per-profile with expiries: the evidence intake registers
  those entries alongside the live document so a captured
  bundle is scrubbed against every credential the pod held, and each entry is
  dropped at the next rotation once expired. Only the rotation paths and the
  intake write or read the superseded key — no credential-serving reader
  (broker, askpass helper, observer) consults it, so a superseded token is
  never served.
  Refusals are fail-closed with no static fallback and no retry loop of
  credentials, the rebase force-push keeps its head-SHA compare-and-set lease
  unchanged under the new credential, and no merge capability is added
  anywhere. The residual trust model is stated rather than wished away. The
  guard runs in its own per-run pod, so the coordinator pod's egress policy
  can refuse the forge outright. The guard pod's ingress policy is not opt-in:
  every App-mode run renders it, and it admits only the run's own pods on the
  guard port, because the guard Service fronts a plain-HTTP listener that
  serves the run's git authority and the client set is the boundary. On a
  fabric that does not enforce NetworkPolicy that boundary is advisory, and a
  deployment that cannot accept the run's git authority being namespace-local
  keeps the App-mode deployment shape it had before the guard pod. The guard
  Service peer is a pod selector, the same shape the secure control's broker
  path uses; a datapath that masquerades cross-node service traffic strips
  the run-pod identity at the guard and needs the same datapath care the
  secure topology's CNI notes describe. With
  `--git-guard-forge-cidrs` set,
  the launcher also provisions the coordinator policy. It selects the
  coordinator pod and admits DNS, ingress from the run's own pods (the reply
  path of a pod-originated connection), the run's guard Service on the guard
  port, and TCP 443 to the Kubernetes API endpoint the observer reads its pod
  through. The operator's forge CIDRs appear
  only in the except lists of broad TCP-443 rules, so every other 443
  destination (the model-provider endpoint, any other HTTPS endpoint the
  deployment configures, MCP servers among them) stays admitted, mirroring
  the secure broker's own 443 posture, and every non-443 path stays refused,
  notably the evidence-intake POST, whose bundle is lost (logged, not
  fatal) because the intake is plain HTTP on a port no rule admits. The
  guard policy's egress renders with the same flag: DNS, the
  forge CIDRs, and the Kubernetes API endpoint the guard reads the credentials
  document
  through. The launcher derives the API endpoint from the operator pod's own
  service environment, so the operator pins only the forge CIDRs. The flag
  replaces `--legacy-git-guard-egress-cidrs`, whose value once listed every
  443 destination a sidecar guard needed — forge, model provider, MCP
  servers, and the Kubernetes API. The per-run guard inverted that meaning
  into a forge refusal, so a carried-over list would deny the coordinator its
  own model provider; the old flag is therefore refused at startup, and the
  deployment migrates by naming only the forge CIDRs. Under
  identity-based CNIs such as Cilium the API server carries a reserved
  identity that vanilla ipBlock rules cannot match (the secure broker's
  CNI note), so there the guard's credential read and the observer's pod read
  need a companion CNI policy in the run namespace. The boundary claims
  exactly the forge, not the whole internet: the coordinator container can
  still open a non-forge HTTPS connection, and the forge CIDRs are operator
  configuration because the operator, not the coordinator, decides which
  hosts are the forge. Egress rules of
  policies selecting the same pod are unioned, so the deny is exact only
  where the coordinator policy is the only policy selecting the pod. A
  deployment that leaves the flag unset keeps the coordinator pod
  policy-free exactly as before; the guard pod carries only its ingress
  boundary.
  An explicitly configured forge-API token (`GitHubCredentialSecret`) stays
  outside this boundary by design: it never served the git transport the
  guard governs, the guard neither mints nor relays it, and its scope is the
  deployment's own decision, recorded here so the boundary claim is read as
  exactly the git surface.
  The guard enforces the operator-pinned work ref and the run's two pinned
  repositories; it does not re-adjudicate the plan. The isolated observer
  and its seed keep their own projected token for their pod read because
  they are trusted containers that host no model process, and their git
  rides the same guard the coordinator uses. Static-mode
  pods, askpass semantics, and every render stay byte-identical; the
  askpass installation path survives only to serve pods launched before
  the guard, and steady-state rotation recognizes both pod shapes.
- The gateway response is untrusted, unbounded input, and trusted control
  bounds both its shape and what it will hold: one SSE line is capped at 1 MiB,
  and per completion the buffered content deltas (8 MiB), the buffered
  tool-call arguments across all fragments (4 MiB), the tool-call identity
  bytes sent across all fragments (64 KiB), the distinct tool-call indexes
  (128), and the retained events (65536) are each capped. Each is checked
  before the bytes, entry, or event that would cross it is retained, so
  crossing one ends the turn with one fixed error naming the bound and never
  quoting provider text. Payload bytes alone would not bound retention — an
  `Event` costs a slot whatever it carries, and identity fields are overwritten
  rather than accumulated — so the event count and the identity bytes are
  bounded too. Tool requests are emitted only after the whole stream is read,
  so an overflowing stream can never yield an executable partial request, and
  the one terminal error a failed turn appends is exempt from the event bound so
  the failure is still reportable. These are transport resource bounds, not
  work, duration, or model-behavior limits: they say what one well-formed
  response may retain — its text, arguments, identity, and events — not what a
  completion may cost the control pod in any other way, and never how much work
  the model may do.
- **Rebase model-assist keeps the trust boundary in the engine.** The
  configured model is an untrusted writer of conflicted-file bytes only: its
  answer must resolve exactly the rejected paths with marker-free full content
  within the engine's content bound, non-regular or unnameable conflicted paths
  are refused on both the assist and the mechanical path, and publication —
  lease, force-with-lease, bounded checks — is untouched. A conflicted path
  that is not a clean repository-relative path inside the workspace — empty,
  absolute, or carrying an empty, `.`, or `..` component — is refused on the
  same terms, and conflicted paths travel to git as literal anchored
  pathspecs. In the legacy runtime the gateway credential is scoped to
  rebase-run pods through the shared credential enumeration. In native secure
  control the assist uses the control pod's existing model gateway transport
  and adds no credential mount. A deterministic-only run is never reported as
  model execution. Model assist requires operator configuration plus Dispatch's
  validated per-hand-out `rebaseModel` grant. Configuration alone renders no
  enablement environment, and every denial keeps the mechanical-only default.
- Secrets are redacted from logs before stdout.
- **Failure-evidence surfaces (#115):** the operator serves an authenticated,
  write-only evidence intake listener (in-cluster, token-gated, no read path)
  and holds namespaced Secret CRUD to persist evidence bundles. The evidence
  verbs are provisioned as a namespaced Role/RoleBinding in the chart,
  deliberately never added to the generated operator ClusterRole, whose
  ClusterRoleBinding would widen them cluster-wide and attach them to installs
  that keep evidence disabled. The authority expansion is real but bounded.
  The whole residual: the generated
  ClusterRole already grants `create/delete/get/list/update` on `secrets` cluster-wide
  for the secure-mode launcher, and the chart's namespaced `credential-reader`
  Role grants the operator's service account `get` on every Secret in the run
  namespace (no `resourceNames`), so the evidence Role's marginal verb against a
   shipped install is `patch` — the intake's supersede path. Evidence capture
   therefore adds one verb and no new read, create, or delete surface to an
   operator that already mutates Secrets, alongside the intake listener and the
   run-owned Secret shape, and reject-preservation remains the named fallback in
   the #115 design. Evidence content itself is model-authored untrusted data stored
  inert in run-owned Secrets: never executed, never consumed by tooling,
  applied only by reviewed human action.
- Dispatch is an adapter; the product boundary (dispatch is not Courier, Courier
  is not dispatch) is preserved in the interface.

## Deterministic native replay

The native control path carries a deterministic end-to-end regression harness.
It replays the integrated path — admission, source claim, capability gate, a
role-bound model turn with earned tool activity, authenticated status progress,
fenced publication, and source settlement — against the production packages at
their contract boundaries, with bounded local fakes only where a test cannot
reach the real thing: the model gateway, the worker protocol, the source
adapter, the forge's own API, and the TokenReview backend. It lives in
`internal/e2e` (a test-only package) and runs under envtest against a local git
world, so it spends no inference, opens no third-party pull request, and needs
no cloud model window.

Three scenarios are replayed, and one focused replay proves a refusal:

- **The published path.** The operator admits the run and claims its source
  with a receipt, the capability gate passes, a real role-bound turn produces
  earned tool activity, the authenticated status path persists heartbeat,
  checkpoint, and lastCommit under the control pod's identity, and the control
  side delivers its bundle, publishes the pinned branch, and opens exactly one
  pull request on the pinned head over the broker's own routes — the bundle
  import, the publication, and the pull-request creation — where the policy
  engine makes every decision. The operator then settles the source. The
  fixture asserts the identity of every published artifact, that the forge
  contract's capability vocabulary is closed and the coordinator offers the
  model no merge-shaped tool, and that no heartbeat was written before the
  activity that earned it.
- **The failed path.** An injected provider throttle ends the run truthfully:
  no heartbeat for the failed turn, a request count bounded by the session's
  own retry bound, a blocked-external terminal result whose diagnostic names
  the observed cause, a finished attempt the source was told about, a released
  lane, and nothing published.
- **The restarted path.** A second control incarnation takes over a run whose
  first incarnation published: the source identity and its receipt are
  unchanged, the stale incarnation's status write is refused by the broker's
  incarnation fence, exactly one pull request exists on the pinned head, and
  lastCommit names the commit actually published. The broker is its own pod,
  so a control restart leaves it standing and the successor's publication is
  authorized by the broker's confirmation of the first incarnation's tip; a
  broker restart is a different case and stays unproven.
- **The refused create.** A pull request body that closes no work item is
  refused by the broker's pull-request creation route before any forge
  write, and the refusal is classified as a blocked world — a definite
  denial the route stated — never as an infrastructure failure.

The replay proves the seams, not the cluster. It never runs a pod (envtest has
no kubelet, so the harness half is driven in-process), it does not exercise the
operator's own relaunch path (the restart scenario provisions the replacement
control pod itself), it supplies the proposal rather than rendering the
integration tree, and it reaches the broker over its own HTTP routes — the
bundle import, the publication, and the pull-request creation route — with
the production control-side client, so the route's confirmations and refusals
are the evidence the replay asserts. The worker's shell is the residual path
to a forge merge: the worker holds no forge credential and the secure
topology denies it network access to the forge, but envtest enforces no
network policy. Real provider behavior, real CI on a published pull request,
real cluster RBAC and network-policy enforcement, and sustained heartbeat
cadence over a long episode remain live-only checks. The graduated evidence
table in
[docs/native-graduation-runbook.md](./docs/native-graduation-runbook.md)
keeps the two evidence classes apart; the live acceptance criteria live in
[#102](https://github.com/misospace/courier/issues/102).

## Dogfooding and rollout

- Courier develops Courier: its own repo's issues flow through the same loop.
- **Keep opencode as the manual escape hatch.** A self-hosting operator that
  develops itself has a bootstrap trap: a bad release of the thing that fixes the
  thing locks you out. opencode (and plain `kubectl`) remain the deliberate way
  to hand-fix a wedged operator or an abandoned PR.
- Replace Foreman incrementally, lane by lane.

### Later, not V1

- **An LLM operator-manager** — reprioritizing the queue, recommending
  abandon-vs-retry, triaging stuck runs — as an *advisor above* the deterministic
  core. It proposes; the core executes. Its hands stay mechanical even as its
  decisions grow an LLM. V1 must not depend on it.
- **Transcript retention** as a debug convenience — already covered by the
  stdout→Loki path; no native support planned.
- **The busy-loop (spinning) detector** — the conservative content-based V2
  described under Liveness.

## Current limitations

- The default OpenCode bootstrap remains explicitly insecure: model-controlled
  processes and forge credentials share a pod. Prompt and tool restrictions
  are not an isolation boundary. The opt-in trusted-control / untrusted-worker
  topology and its acceptance gates are documented in [HARNESS.md](./HARNESS.md).
- A silent live tool or process can remain stuck indefinitely when Courier
  cannot safely distinguish a slow operation from a dead one. Human
  intervention remains the escape; Courier deliberately avoids wall-clock run
  deadlines.
