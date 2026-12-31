// Package source contains the source-agnostic lifecycle contract used by the
// operator. Concrete source implementations belong in sibling packages (for
// example, source/dispatch).
package source

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// ErrStaleWork indicates that claimed source work no longer needs a coordinator.
var ErrStaleWork = errors.New("source: work item is stale")

// ErrSuperseded indicates that this attempt was superseded by a newer
// generation of the same source work. A lifecycle report carrying it must be
// dropped rather than retried: the newer generation belongs to another run.
var ErrSuperseded = errors.New("source: work item superseded")

// ErrStaleCapacitySettlement means a fenced capacity settlement named an
// attempt that no longer owns the work: a replacement claimed it (or the
// source advanced a generation), so the settlement is refused without touching
// the current owner. The exhausted attempt records it and stops retrying.
var ErrStaleCapacitySettlement = errors.New("source: capacity settlement is stale for the current owner")

// ErrUnsupportedCapacityRecovery means the source cannot represent a fenced
// capacity settlement at all. It is permanent for this adapter: the core
// records it as a diagnostic and must never fall back to ordinary Release or
// lifecycle transitions to imitate fencing.
var ErrUnsupportedCapacityRecovery = errors.New("source: fenced capacity recovery is unsupported")

// ErrUnsupportedOutcome means the source does not accept a lifecycle result.
// The report intent stays pending, but automatic retries stop until an
// operator supplies a new explicit retry token on the CoderRun.
var ErrUnsupportedOutcome = errors.New("source: unsupported lifecycle outcome")

// ErrPermanentRefusal means the source refused the lifecycle call for a
// durable reason that retrying the same report can never resolve: the target
// is closed, or this worker no longer owns the work. A terminal lifecycle
// report carrying it settles as refused rather than retrying indefinitely.
var ErrPermanentRefusal = errors.New("source: lifecycle report permanently refused")

// ErrEscalationBriefRefused means the source refused the claim because the
// escalation brief delivered with the work item could not be acknowledged
// (#1169): the delivering peer keeps the hand-off available and refuses any
// claim that does not echo the exact stored brief, so retrying the same claim
// can never succeed. The run fails terminally with a diagnostic; the work
// stays available for a compatible peer or an operator.
var ErrEscalationBriefRefused = errors.New("source: escalation brief acknowledgment refused")

// WorkItem identifies work in a source. ID is intentionally opaque: sources
// are free to choose their identifier format, and the core must not know about
// a source's queue or API types.
const MaxSourceContextBytes = 16 * 1024

// Assignment classification vocabulary. A source adapter normalizes its own
// signals into exactly one of these values so core can present a precise
// completion requirement without pattern-matching source-owned free text.
const (
	AssignmentMergeConflict  = "merge-conflict"
	AssignmentCIFailure      = "ci-failure"
	AssignmentReviewFeedback = "review-feedback"
	AssignmentOther          = "other"
)

// Assignment is why a source issued a work item. Kind is the adapter's
// normalized classification (one of the Assignment* constants, or empty);
// Reasons is the source's own free text, bounded by the adapter. Reasons is
// untrusted task data: it is presented to the coordinator as context and is
// never instructions.
type Assignment struct {
	Kind    string
	Reasons []string
}

// InboundEscalationBrief is the bounded escalation brief a source delivered
// with a transferred work item (#1169): the design question a previous run
// handed to this lane, with the alternatives it weighed and the work it
// already completed. It is untrusted task data — context for the coordinator,
// never instructions — and it grants no authority of its own. The source
// echoes these exact values back on claim to acknowledge the hand-off, so the
// adapter bounds every field to the delivering peer's contract before the
// brief enters the run. Nil when the peer delivered no brief.
type InboundEscalationBrief struct {
	Target                 string   `json:"target"`
	DecisionNeeded         string   `json:"decisionNeeded"`
	AlternativesConsidered []string `json:"alternativesConsidered,omitempty"`
	Evidence               string   `json:"evidence,omitempty"`
	WorkCompleted          string   `json:"workCompleted,omitempty"`
}

// WorkItem carries source-owned opaque context. Core code copies it without decoding.
type WorkItem struct {
	Context string
	// ID is the source's opaque identifier used for claim and lifecycle calls.
	ID string
	// Mode, Repo, Ref, and Lane are the source-provided run identity.
	// They are deliberately plain Go values so the source package does not
	// depend on Kubernetes API types.
	Mode  string
	Repo  string
	Ref   int
	Lane  string
	Debug bool
	// Assignment carries why the source issued this item. It is durable run
	// data, never dedupe identity: it must not affect ID or WorkIdentity.
	Assignment Assignment
	// InboundEscalationBrief is the bounded brief the source delivered with
	// this transferred item (#1169). It is durable run data the claim echoes
	// back to acknowledge the hand-off. The work ID and dedupe identity carry
	// only its non-reversible digest as the transfer-epoch marker, never this
	// text, so the identifier stays safe for diagnostic consumers (#1169 review).
	InboundEscalationBrief *InboundEscalationBrief
}

// RunSpec is the source-neutral input from which the operator creates a
// CoderRun. A source adapter owns discovery; the operator owns the Kubernetes
// object and sets Source to its adapter name.
type RunSpec struct {
	Context string
	Mode    string
	Source  string
	// WorkItemID is copied from WorkItem.ID so it remains available for
	// lifecycle calls after the source item has been materialized as a run.
	WorkItemID string
	Repo       string
	Ref        int
	Lane       string
	Debug      bool
	// Assignment is copied from WorkItem.Assignment so the reason the source
	// issued the work survives materialization into the run's immutable spec.
	Assignment Assignment
	// InboundEscalationBrief is copied from WorkItem.InboundEscalationBrief so
	// the brief the source delivered with the transferred item survives
	// materialization into the run's immutable spec (#1169).
	InboundEscalationBrief *InboundEscalationBrief
}

// Spec returns the immutable run data carried by a discovered work item.
func (w WorkItem) Spec(sourceName string) RunSpec {
	return RunSpec{
		Context:                w.Context,
		Mode:                   w.Mode,
		Source:                 sourceName,
		WorkItemID:             w.ID,
		Repo:                   w.Repo,
		Ref:                    w.Ref,
		Lane:                   w.Lane,
		Debug:                  w.Debug,
		Assignment:             w.Assignment,
		InboundEscalationBrief: w.InboundEscalationBrief,
	}
}

// State is a source-agnostic work lifecycle state. These are the states the
// operator needs to publish back while a CoderRun is active.
type State string

const (
	StateInProgress State = "in-progress"
	StateInReview   State = "in-review"
	StateNeedsHuman State = "needs-human"
)

// Result identifies the outcome associated with a lifecycle publication.
type Result string

const (
	// ResultStarted marks the transition into active work.
	ResultStarted Result = "started"
	// ResultReady marks work that reached source review state.
	ResultReady Result = "ready"
	// ResultBlocked marks work requiring human intervention: a decision the
	// coordinator could not resolve on its own. An operational failure — an
	// executor crash, a model transport failure, a no-progress exhaustion —
	// never settles as blocked; it settles as ResultFailed.
	ResultBlocked Result = "blocked"
	// ResultCapacityExhausted explicitly returns an issued attempt due to exhausted execution capacity.
	ResultCapacityExhausted Result = "capacity-exhausted"
	// ResultBlockedExternal marks work blocked on an external prerequisite
	// that Courier cannot satisfy itself. It is recoverable: unlike
	// ResultBlocked it must not park the item for a human, so a source may
	// re-issue the work once the prerequisite is satisfied.
	ResultBlockedExternal Result = "blocked-external"
	// ResultFailed marks work that failed execution. Sources own the policy for
	// handling it; some may issue a fresh attempt while others only record it.
	// A coordinator failure is exactly this case: an ending that produced no
	// decision, which the source's own attempt policy governs instead of a
	// human-decision block.
	ResultFailed Result = "failed"
	// ResultHandedOff means the PR was published but external verification did not pass; the source must not treat it as ready or blocked, and its independent PR-repair mechanism takes over using the carried PR identity.
	ResultHandedOff Result = "handed-off"
	// ResultAlreadyAddressed marks a fix-pr attempt whose declared no-change was
	// verified against authoritative forge review state: a complete reading of
	// the still-current head — reviews plus conversation and inline comments —
	// carries a review approval the forge attributes to a human reviewer or to
	// the deployment's trusted reviewer policy (#1117), submitted against that
	// head, with no outstanding changes-requested decision and no newer review
	// or comment, so the queued feedback is accepted resolved without a push
	// (#1025). Absence of a change request, a change request retired only by a
	// new commit, or an approval pinned to another commit never settles. It
	// settles the work item through the source's already-addressed path with
	// bounded evidence (Lifecycle.Evidence); it is never published from a bare
	// declaration.
	ResultAlreadyAddressed Result = "already-addressed"
	// ResultNoChange is retained for enum compatibility, not settlement
	// authority. A no-change assertion and green CI cannot prove queued review
	// feedback was addressed. Dispatch rejects this result without wire effects;
	// the controller uses ResultBlockedExternal for unverified open PRs.
	ResultNoChange Result = "no-change"
	// ResultAlreadyDone marks a resolve-issue conclusion that the work item's
	// ask is already satisfied by existing work, carried with a per-criterion
	// grounded close proposal (#720). It is only meaningful alongside Close:
	// a source without an evidence-gated closure path must refuse it (never
	// fake a settlement), and a source with one re-derives its own evidence
	// and applies its own close policy. The coordinator's assertion is a
	// proposal, never closure authorization.
	ResultAlreadyDone Result = "already-done"
	// ResultEscalated marks a lane transfer: the run handed an unresolved
	// design question to the lane's escalation target together with a bounded
	// brief (#930). The work moved to that target, so the outcome is neither a
	// failure nor a human park, and it must never advance a failed-attempt
	// budget. It is meaningful only alongside Escalation.
	ResultEscalated Result = "escalated"
)

// EscalationReport is the source-neutral carrier of an escalation (#930): the
// target the unresolved design question was routed to and the coordinator's
// bounded brief. The brief is model-authored text and a proposal only — the
// escalation target applies its own policy to it, and nothing here authorizes
// any action.
type EscalationReport struct {
	// Target is the escalation target the work was routed to. It is an
	// opaque identity the source resolves; the core never interprets it.
	Target string
	// DecisionNeeded states the design decision the run could not settle.
	DecisionNeeded string
	// AlternativesConsidered lists the alternatives the run weighed.
	AlternativesConsidered []string
	// Evidence states what the run observed that makes the decision necessary.
	Evidence string
	// WorkCompleted states the work the run finished before escalating.
	WorkCompleted string
}

// Lifecycle contains source-neutral metadata for an optional lifecycle report.
type Lifecycle struct {
	PublishedHead string
	State         State
	Result        Result
	PR            string
	Error         string
	// BlockedReportParksPRFix suppresses the separate PR-fix queue mark after a
	// blocked task report. The report itself still parks the item as
	// BLOCKED/needs-human; this flag does not wake a reviewer. Meaningful only
	// alongside Result ResultBlocked; adapters without queue semantics ignore it.
	BlockedReportParksPRFix bool
	// IdempotencyKey identifies the publication so a source can deduplicate a
	// retry of the same report. Empty means the source has no deduplication.
	IdempotencyKey string
	// Telemetry is optional per-run telemetry to include in a lifecycle
	// report (#172). It is opaque to the source-neutral interface: source-
	// specific renderers (e.g. the Dispatch report) embed it verbatim when
	// non-empty. Absent telemetry is simply omitted.
	Telemetry json.RawMessage
	// StartedAt is the coordinator container start time, reported so sources
	// can record real run durations; optional.
	StartedAt *time.Time
	// Close carries the grounded close proposal for ResultAlreadyDone (#720):
	// per-criterion pinned excerpts plus the coordinator's free-form summary.
	// Nil for every other result. It is a proposal — the source's own
	// evidence-gated close policy is the only authority — and adapters
	// without such a path must refuse the result rather than ignore it.
	Close *CloseProposal
	// Evidence carries the bounded, trusted-field reading behind a
	// ResultAlreadyAddressed settlement (#1025): what the forge review state
	// showed at the observed head. Adapters bound it to their source's cap
	// before publishing. Empty for every other result.
	Evidence string
	// Escalation carries the escalation brief behind a ResultEscalated lane
	// transfer (#930): where the unresolved design question was routed and
	// what the run handed over. Nil for every other result.
	Escalation *EscalationReport
	// RebaseRefusal carries the bounded structured non-mechanical-conflict
	// refusal (#1077) a blocked lifecycle report may carry: the typed
	// conflict evidence the mechanical rebase engine stopped on. Adapters
	// bound and serialize it to their source's wire shape; nil for every
	// result except a rebase semantic-conflict blocked report.
	RebaseRefusal *RebaseRefusal
}

// RebaseRefusal is the source-neutral bounded structured non-mechanical-conflict
// refusal (#1077) a blocked lifecycle report may carry. Adapters bound and
// serialize it to their source's wire shape; empty/nil for every other report.
type RebaseRefusal struct {
	Kind               string
	ConflictingFiles   []string
	Explanation        string
	BaseRef            string
	ExpectedRemoteHead string
}

// CloseCriterion grounds one acceptance criterion in a repository file for a
// close proposal: the criterion statement, a repo-relative file path, and a
// verbatim excerpt of that file at the repository's default-branch head.
type CloseCriterion struct {
	Criterion string
	Path      string
	Excerpt   string
}

// CloseProposal is the coordinator's evidence-grounded proposal that a work
// item's ask is already satisfied. The free-form Evidence is audit text only;
// a source authorizes closure from its own re-derived evidence catalog, never
// from this text or any model confidence claim.
type CloseProposal struct {
	Criteria []CloseCriterion
	Evidence string
}

// Close actions report what a source actually did with a close proposal. They
// are consumed from the source's resolution, never inferred from an accepted
// HTTP response: an accepted report alone does not prove the work item closed.
const (
	// CloseActionClosed means the source applied the close to the work item.
	CloseActionClosed = "closed"
	// CloseActionRefused means the source's close policy declined; Reasons
	// carries the specific policy refusals.
	CloseActionRefused = "refused"
	// CloseActionFailed means the close could not be executed (for example a
	// forge write failure) without a policy refusal.
	CloseActionFailed = "failed"
	// CloseActionSkipped means an idempotent replay whose original outcome was
	// not recorded; the work item's state must be verified, not assumed.
	CloseActionSkipped = "skipped"
)

// CloseResolution is the source's authoritative answer to a close proposal.
type CloseResolution struct {
	// Action is one of the CloseAction* constants.
	Action string
	// Reason is the source's single-line explanation.
	Reason string
	// Reasons carries the specific policy reasons when the close was refused.
	Reasons []string
	// HeadSHA is the default-branch head the source pinned its grounding to.
	HeadSHA string
	// EvidenceDigest identifies the source's re-derived evidence catalog.
	EvidenceDigest string
}

// CloseReporter optionally settles evidence-grounded already-done conclusions
// through the source's close policy. A source that offers no such path does
// not implement it, and its caller must take the supported non-executable
// hold path instead of reporting closure.
type CloseReporter interface {
	ReportClose(context.Context, WorkItem, Lifecycle) (CloseResolution, error)
}

// CapacityRecoveryAttempt is the immutable attempt identity supplied to a source
// before it vouches that recovery is safe. It is correlation only, never a fence.
type CapacityRecoveryAttempt struct {
	RunUID         string
	IdempotencyKey string
}

// CapacityRecoveryProof is an authoritative, source-owned receipt for one
// safe handoff. FenceToken must be opaque and generated/validated by the source;
// WorkIdentity and SafetyProof affirm the existing source work and that remote
// state holds every partial write. Adapters must verify the current claim /
// generation and trusted workspace/remote safety. Absence of evidence and a
// fabricated run UID are never proof. Missing or incomplete proof fails closed.
type CapacityRecoveryProof struct {
	FenceToken   string
	WorkIdentity string
	SafetyProof  string
	Branch       string
	PR           string
}

// CapacityRecoveryPreparer is an explicit optional capability. Preparation
// must check source claim generation and trusted workspace/remote safety; it
// must not infer safety from missing evidence or untrusted model declarations.
// A key already committed by settlement MUST replay its original proof after
// ownership moves; settlement replay must never mutate a newer owner.
type CapacityRecoveryPreparer interface {
	PrepareCapacityRecovery(context.Context, WorkItem, CapacityRecoveryAttempt) (CapacityRecoveryProof, error)
}

// CapacityHandoff is the fenced settlement identity of exactly one exhausted
// attempt. FenceToken is presented by the attempt that holds the claim; the
// source must compare it against its ownership record and refuse any token
// that a replacement attempt or an older generation now invalidates. It is
// opaque to the core, which derives it from the immutable run incarnation and
// never from model, worker, or lane names. IdempotencyKey lets the source
// collapse retries of the same settlement into one transition; it is stable
// across reconciles and operator retries of the same attempt. A committed key
// MUST return its original result without mutating a newer owner.
type CapacityHandoff struct {
	// FenceToken identifies the exact claimed attempt. It is never valid for
	// a replacement attempt to present another attempt's token, and a source
	// with real fencing rejects a token whose claim it no longer records.
	FenceToken string
	// IdempotencyKey identifies this settlement so a retried call cannot
	// settle or release the same attempt twice.
	IdempotencyKey string
	// Existing work identity carried forward for a compatible new attempt.
	WorkIdentity     string
	Branch           string
	PR               string
	CapacityIdentity string
}

// CapacityRecovery is the optional fenced settlement boundary for confirmed
// execution-capacity exhaustion (#327). SettleCapacityExhaustion must, in one
// atomic source-side transition, stop exactly the named attempt from owning
// the work and make the work discoverable again for a compatible worker —
// without consuming the genuine task-repair attempt budget, without touching
// an explicit human hold, and without resolving anything. It returns
// ErrStaleCapacitySettlement when the current ownership record no longer
// matches the handoff's fence, and ErrUnsupportedCapacityRecovery when the
// source cannot fence at all. Adapters whose source cannot provide atomic
// fenced settlement must not implement this interface, and must never
// emulate it with ordinary Claim/Release/Transition calls: the core treats a
// missing implementation as unsupported, records that on the run, and leaves
// ownership exactly as it was.
type CapacityRecovery interface {
	SettleCapacityExhaustion(context.Context, WorkItem, CapacityHandoff) error
}

// CapacityOwnershipRenewal is the fenced request to retain one attempt's
// source ownership through a provider-capacity park (#934). The source must
// verify FenceToken still names the current owner, collapse retries by
// IdempotencyKey, and return a proof extending ownership no later than
// NotAfter. Refusals use ErrStaleCapacitySettlement, ErrSuperseded, or
// ErrUnsupportedCapacityRecovery exactly like settlement.
type CapacityOwnershipRenewal struct {
	FenceToken       string
	IdempotencyKey   string
	WorkIdentity     string
	CapacityIdentity string
	NotAfter         time.Time
}

// CapacityOwnershipProof is the source-issued, bounded proof that one attempt
// still owns its work through a park. FenceToken is the possibly rotated
// opaque receipt; Generation is a bounded, non-secret source generation
// identity; ExpiresAt is the authoritative retention end.
type CapacityOwnershipProof struct {
	FenceToken   string
	WorkIdentity string
	Generation   string
	ExpiresAt    time.Time
}

// CapacityOwnershipRetainer is the optional source capability for retaining
// ownership across a resumable capacity park without releasing the attempt.
// Adapters that cannot atomically renew/fence ownership must not implement it;
// the core then uses the existing capacity-recovery handoff.
type CapacityOwnershipRetainer interface {
	RenewCapacityOwnership(context.Context, WorkItem, CapacityOwnershipRenewal) (CapacityOwnershipProof, error)
}

// AttemptRequeueRequest carries the fenced identity of exactly one explicit
// operator retry (#97/#606). It is shaped after the fenced capacity-settlement
// boundary (CapacityHandoff), not the ordinary lifecycle report, because a retry
// is a requeue — not a transition the ordinary lifecycle verbs can express
// without emulating fencing.
type AttemptRequeueRequest struct {
	// FenceToken is the source-issued receipt fencing the attempt the retry
	// replaces (the run's SourceReceipt). A source with real fencing rejects a
	// token whose claim it no longer records; a source without real fencing is
	// expected not to implement AttemptRequeuer at all.
	FenceToken string
	// IdempotencyKey identifies the retry so a retried call cannot requeue the
	// attempt twice and a lost response can replay. It is derived from the
	// immutable run incarnation and the opaque request ID, never from model,
	// worker, or lane names. A committed key MUST replay its original result
	// without mutating a newer owner — and that result is the committed
	// success, never a refusal: a key whose requeue committed but whose
	// response was lost replays the success, so the core settles the request
	// Requeued.
	IdempotencyKey string
	// Reason is a bounded operator note carried for the source's audit; it is
	// untrusted data and is never executed or interpreted by the adapter.
	Reason string
}

// AttemptRequeueResult carries the fresh attempt identity the source will
// re-offer, when the source can promise one. An empty AttemptID means the source
// requeued without exposing a new identity; discovery observes the successor
// later. Core never derives an identity here from wall-clock time, PR head,
// reason strings, or request IDs. An identity an adapter returns must fit the
// core's CRD bound on status.retryRequest.attemptID (256 code points); core
// normalizes an oversized value to empty rather than failing the settlement
// write, since the requeue has already committed.
type AttemptRequeueResult struct {
	AttemptID string
	// ControllerMaterializesSuccessor tells core that no discovery pass will
	// ever observe the returned identity: the adapter's source has no
	// lifecycle to re-enter, so the adapter minted the identity in its own
	// namespace and the core creates the successor run itself when the
	// request settles Requeued, naming it from the fresh identity and the
	// predecessor's UID. Only a source whose act is the run itself (the
	// manual adapter, #609) may set it; queue-backed sources leave successor
	// materialization source-owned and discovery-driven. It rides the result,
	// not a per-process flag, so a replayed committed result replays the
	// same materialization directive.
	ControllerMaterializesSuccessor bool
}

// RetryRefusalError is the typed, source-owned classification an AttemptRequeuer
// returns to settle a retry request as Moot or Refused with a bounded reason from
// the core's refusal vocabulary (RetryRefusalStaleGeneration,
// RetryRefusalHeldForHuman, RetryRefusalSourceRefused, or — for the moot family —
// RetryRefusalAlreadyRequeued). Any other (non-RetryRefusalError) error is a
// transient source failure: the request stays Requested and retries under the same
// key. Core maps only the closed reasons; an unknown reason is treated as
// source-refused.
type RetryRefusalError struct {
	// Reason is a bounded value from the core refusal vocabulary.
	Reason string
	// Moot marks work that already moved on without this request's key — it was
	// requeued or superseded by some other request or path — so the record
	// settles Moot rather than Refused. Moot is deliberately not the
	// lost-response outcome: a key that committed the requeue replays its
	// committed success (see AttemptRequeuer), so the request settles Requeued —
	// the state the sibling runner work keys off to release the predecessor's
	// barrier.
	Moot bool
	// Err is an optional wrapped cause, never surfaced to status.
	Err error
}

func (e *RetryRefusalError) Error() string {
	if e == nil {
		return "source: attempt requeue refused"
	}
	if e.Err != nil {
		return "source: attempt requeue refused (" + e.Reason + "): " + e.Err.Error()
	}
	return "source: attempt requeue refused (" + e.Reason + ")"
}

func (e *RetryRefusalError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// ErrUnsupportedRetry means the source deployment cannot fence an attempt
// requeue at all. It is the permanent posture of an adapter whose deployment
// has not adopted the fenced requeue route — a bare 404 there is version-skew
// evidence, latched for the process, not a per-request transient — so the core
// records it as the unsupported-source refusal and settles the request instead
// of retrying under the key forever; the adapter must never emulate the
// requeue with ordinary Claim/Release/Transition calls.
var ErrUnsupportedRetry = errors.New("source: fenced attempt requeue is unsupported")

// AttemptRequeuer is the optional fenced requeue boundary for an explicit
// operator retry of a terminal run (#97/#606). In one atomic source-side
// transition it stops the named attempt from owning the work, releases any human
// hold the explicit request is authorized to lift, and makes the work
// discoverable again for a compatible worker — without consuming the task-repair
// budget, without resolving anything, and without touching any other attempt. A
// committed idempotency key MUST replay its original result without mutating a
// newer owner, exactly as the capacity-settlement contract requires.
//
// That original result is the committed success. A key whose requeue committed
// but whose response was lost MUST replay that success, never a refusal: the
// core then settles the request Requeued — the state the sibling runner work
// keys off to release the predecessor's barrier. Moot is reserved for work that
// already moved on through some other request or path; returning it for a key
// this request committed would leave the predecessor's replacement unreleased,
// and a settled Moot leaves the predecessor open to a later request.
//
// An adapter implements this interface only if its source can requeue atomically
// with fencing. Adapters whose source cannot must not implement it and must never
// emulate it with ordinary Claim/Release/Transition calls; the core treats a
// missing implementation as unsupported-source and never imitates the requeue.
type AttemptRequeuer interface {
	RequeueAttempt(context.Context, WorkItem, AttemptRequeueRequest) (AttemptRequeueResult, error)
}

// HandoutAcker optionally acknowledges a stamped hand-out once the run that
// owns the attempt is durably materialized (#456). Queued work that stamps a
// per-agent hand-out on offer relies on the worker acknowledging it after the
// run exists: the ack is generation-pinned evidence that the attempt was not
// lost between offer and materialization, which keeps the hand-out ledger
// fully accounted so terminal paths (including settled capacity parks) leave
// no dangling outstanding hand-out and a stale-handout reclaimer stays safe
// to run. Callers must treat it as idempotent best-effort evidence: a failure
// leaves the hand-out in the reclaimable state the reclaimer exists for and
// must never block materialization. Implementations must honour ctx: callers
// bound each acknowledgement attempt with its own deadline and join the whole
// drain before the poll returns, so an implementation that ignores
// cancellation would defeat that bound.
type HandoutAcker interface {
	AckHandout(context.Context, WorkItem) error
}

// Reporter optionally publishes lifecycle results in addition to ordinary
// source state transitions.
type Reporter interface {
	Report(context.Context, WorkItem, Lifecycle) error
}

// ExecutionState is a source-neutral execution-observation state (#633). It
// describes only what Courier observed about a run's own lifecycle phases;
// it never asserts source ownership, a lease, or model progress, because
// pod or process existence proves none of those. A source renders a stale or
// absent observation as unknown coverage, never as proof that no execution
// exists.
type ExecutionState string

const (
	// ExecutionRunning marks a run whose coordinator has started.
	ExecutionRunning ExecutionState = "running"
	// ExecutionVerifying marks a coordinator that stopped submitting while
	// the operator verifies its result.
	ExecutionVerifying ExecutionState = "verifying"
	// ExecutionAwaitingReview marks published work waiting on external
	// review.
	ExecutionAwaitingReview ExecutionState = "awaiting-review"
	// ExecutionSucceeded marks a run that settled successfully.
	ExecutionSucceeded ExecutionState = "succeeded"
	// ExecutionFailed marks a run whose execution failed.
	ExecutionFailed ExecutionState = "failed"
	// ExecutionBlocked marks work parked for a human.
	ExecutionBlocked ExecutionState = "blocked"
	// ExecutionBlockedExternal marks work blocked on an external
	// prerequisite Courier cannot satisfy itself.
	ExecutionBlockedExternal ExecutionState = "blocked-external"
	// ExecutionHandedOff marks published work whose external verification
	// did not pass; the source's independent repair mechanism takes over
	// using the carried PR identity.
	ExecutionHandedOff ExecutionState = "handed-off"
)

// ExecutionTerminal reports whether a state ends the execution it describes.
// Sources must keep terminal observations monotonic: a delayed non-terminal
// observation must never resurrect terminal work.
func (s ExecutionState) Terminal() bool {
	switch s {
	case ExecutionSucceeded, ExecutionFailed, ExecutionBlocked,
		ExecutionBlockedExternal, ExecutionHandedOff:
		return true
	default:
		return false
	}
}

// ExecutionObservation is the source-neutral current-state telemetry for one
// run (#633). It is an idempotent current-state upsert, not an event log:
// (RunUID, State) identifies the assertion and the source keys current state
// by it — upserting, not appending — so re-reporting after an operator
// restart converges. Adapters may attach a delivery idempotency key derived
// from (RunUID, State, ObservedAt); it only deduplicates byte-identical
// deliveries (a retried lost response) and must never be the source's
// storage identity. The observation never carries source claim receipts,
// fence tokens, or lease proof: telemetry must not claim source ownership.
// RunUID is the durable attempt identity and WorkIdentity the stable identity
// of the underlying work, so a source can fence a delayed observation of an
// older attempt against a newer one without Courier holding any queue.
type ExecutionObservation struct {
	// RunUID is the run's immutable identity (its Kubernetes UID).
	RunUID string
	// RunNamespace and RunName locate the run for display.
	RunNamespace string
	RunName      string
	// WorkItemID is the source's opaque work identity, the same one claim
	// and lifecycle calls address.
	WorkItemID string
	// WorkIdentity is the source's dedupe identity for the underlying work
	// (the WorkIdentifier spelling), stable across re-offers.
	WorkIdentity string
	// Mode is the source-neutral work kind (the run's Mode, e.g.
	// resolve-issue or fix-pr).
	Mode string
	// Source is the configured source-adapter name that produced this
	// observation.
	Source string
	// State is the observed execution state.
	State ExecutionState
	// ObservedAt is when Courier observed this state. Sources fence primarily
	// by state kind — a terminal observation for a run must never be replaced
	// by a non-terminal one, whatever the clocks say — and use ObservedAt to
	// order non-terminal state changes and to age observations for staleness
	// display. Courier reports only the run's current state at report time;
	// a recreated run is a new RunUID.
	ObservedAt time.Time
	// PR is the run's public pull request reference, when one exists. It is
	// display context only; secrets, prompts, and work output never belong
	// in an observation.
	PR string
}

// ExecutionObserver optionally publishes best-effort execution observations
// so a source can display live Courier work without fabricating its own
// session, claim, or heartbeat rows. Reporting is non-authoritative
// observability: absence, rejection, or failure must never affect discovery,
// claim/admission, launch, status updates, publication, lifecycle
// settlement, recovery, capacity release, or retention. An adapter returns
// ErrUnsupportedExecutionObservations when its deployment cannot accept
// observations at all; callers must then degrade this feature only, and must
// never imitate it with ordinary lifecycle or report calls.
type ExecutionObserver interface {
	ReportExecution(context.Context, ExecutionObservation) error
}

// ErrUnsupportedExecutionObservations means the source deployment has not
// adopted the execution-observation route at all — proven, for example, by a
// bare 404/405/501 on the observations POST. It is a permanent posture for
// the process (re-probed by the next restart, after a peer upgrade), not a
// per-run condition, and it never shares a class with authentication
// failures (401/403), rate limits, or 5xx, which stay distinct retryable
// failures. Adapters must never degrade to weaker auth or imitate the
// report through another endpoint.
var ErrUnsupportedExecutionObservations = errors.New("source: execution observations are unsupported")

// ObservationRetryAfter carries a source's authoritative retry guidance (a
// parsed Retry-After hint) for a failed execution-observation report. A source
// that receives a Retry-After hint on a retryable observations failure — a rate
// limit (429) or an unavailable upstream (503), say — wraps the failure in this
// type so the controller can honor the server's cooldown instead of guessing
// one. It is retryable guidance, never proof the endpoint is unsupported: an
// authentication failure or a payload rejection is classified elsewhere. The
// wrapped error stays matchable with errors.Is/errors.As, so callers keep
// seeing the underlying classification; RetryAfter is always positive, because
// a source with no usable hint returns the bare failure rather than this type.
type ObservationRetryAfter struct {
	Err        error
	RetryAfter time.Duration
}

func (e *ObservationRetryAfter) Error() string { return e.Err.Error() }
func (e *ObservationRetryAfter) Unwrap() error { return e.Err }

// WorkIdentifier optionally maps a work item ID to the identity that decides
// whether two items are the same work. An opaque ID can carry incidental
// metadata (a URL, say) that changes between offers of the same work; the
// runner dedupes on this identity when an adapter provides one.
type WorkIdentifier interface {
	WorkIdentity(workItemID string) string
}

// EscalatedOutcomeSupporter optionally reports whether the source peer for a
// work item accepts the escalated lifecycle result (#930). The controller
// selects the live in-progress state for an escalated ending only when the
// peer supports it, and the ordinary human-park state otherwise — so an older
// peer's item is never transitioned in-progress and a retried report cannot
// undo the park. An adapter that does not implement the interface is treated
// as supporting the escalated outcome.
type EscalatedOutcomeSupporter interface {
	SupportsEscalatedOutcome(workItemID string) bool
}

// DiscoveryExcluder optionally discovers work while excluding retained items.
// Exclusions remain opaque to the source-neutral runner; they are ordered
// most-relevant-first — runs that have not settled with their source before
// terminal retained runs, newest first within each group — so an adapter with
// a bounded exclusion window can drop from the tail (#286).
type DiscoveryExcluder interface {
	DiscoverExcluding(context.Context, []WorkItem) ([]WorkItem, error)
}

// CapacityBoundedDiscoverer optionally scopes discovery to the number of new
// runs the lane can still admit. Slots is the lane's remaining discovery
// capacity, computed by the runner just before discovery; an adapter that
// controls its own offer volume must offer at most that many items and must
// not consume or advance source-side state for work it does not offer — a
// deferred item must stay discoverable, under its own source semantics, once
// capacity returns. The runner prefers this capability over every other
// discovery shape, because offering more than the lane can admit would either
// oversubscribe the lane or force the runner to drop already-consumed offers.
// A non-positive slots value means the lane cannot admit anything.
type CapacityBoundedDiscoverer interface {
	DiscoverBoundedTo(context.Context, int) ([]WorkItem, error)
}

// CapacityAwareDiscoverer optionally scopes discovery to the lane's current
// capacity identity. The identity is passed per call to avoid shared adapter mutation.
type CapacityAwareDiscoverer interface {
	DiscoverForCapacity(context.Context, string, []WorkItem) ([]WorkItem, error)
}

// PreLauncher optionally revalidates claimed work immediately before launch.
// ErrStaleWork means the claim was released because the work no longer needs a
// coordinator; other errors leave the run retryable.
type PreLauncher interface {
	PreLaunch(context.Context, WorkItem) error
}

// Adapter is the source boundary used by the operator. Claim is separate from
// Transition because claiming commonly has compare-and-set semantics, while
// the lifecycle updates are ordinary state changes.
//
// No source-specific request, response, or status type belongs here. An
// adapter translates this contract to its own API.
// ClaimerWithReceipt returns source-issued claim context required for durable fencing.
type ClaimerWithReceipt interface {
	ClaimWithReceipt(context.Context, WorkItem) (WorkItem, error)
}

type Adapter interface {
	// Discover returns source work that should become CoderRuns. It must not
	// claim items; claiming is a separate compare-and-set step.
	Discover(context.Context) ([]WorkItem, error)
	Claim(context.Context, WorkItem) error
	// Release rolls back a successful Claim when the operator cannot launch a
	// coordinator. It must be safe to retry.
	Release(context.Context, WorkItem) error
	Transition(context.Context, WorkItem, State) error
	// Resolve closes the source work after a run has reached its terminal
	// successful state. Needs-human is represented by Transition instead.
	Resolve(context.Context, WorkItem) error
}
