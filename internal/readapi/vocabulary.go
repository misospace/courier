// Package readapi is the read-model projection layer between the CoderRun /
// LaneProfile API objects and the operator-facing HTTP surface served in a
// later phase. It holds plain Go structs with JSON tags (never api/v1alpha1
// types, so no deepcopy machinery) and pure projection functions that shape
// cluster state into those structs.
//
// The package is a redaction boundary. Projection is an allowlist: a field
// reaches a response DTO only because this package explicitly copies it.
// Source receipts, source context, checkpoint plan and brief text, policy
// tokens, and pod environment never cross. Free-form text that may carry
// source or model content is bounded by boundTruncate before projection.
package readapi

import (
	"regexp"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// APIVersion is the envelope apiVersion every projected response carries.
const APIVersion = "courier.misospace.dev/v1"

// Response kinds for the envelope. Internal constants only; no new API
// machinery is introduced.
const (
	KindOverview   = "Overview"
	KindLaneList   = "LaneHealthList"
	KindSourceList = "SourceHealthList"
	KindRunList    = "RunSummaryList"
	KindRunDetail  = "RunDetail"
)

// Availability is the shared state vocabulary for entities whose data can be
// absent, late, or inapplicable. Projections never encode "missing" as a zero
// value: an explicit state always accompanies data that may be missing.
type Availability string

const (
	// AvailabilityHealthy: present, and no negative evidence observed.
	AvailabilityHealthy Availability = "Healthy"
	// AvailabilityEmpty: the entity is known but carries no data (e.g. a
	// configured source or lane with zero runs).
	AvailabilityEmpty Availability = "Empty"
	// AvailabilityStale: data is present but older than the staleness window.
	AvailabilityStale Availability = "Stale"
	// AvailabilityUnavailable: negative availability evidence observed (e.g. a
	// provider or forge read could not complete).
	AvailabilityUnavailable Availability = "Unavailable"
	// AvailabilityUnsupported: the data cannot be projected for this entity
	// (e.g. a referenced LaneProfile that does not exist).
	AvailabilityUnsupported Availability = "Unsupported"
	// AvailabilityBlocked: an operator- or safety-owned hold is in force
	// (suspension, capacity cooldown, unsafe workspace).
	AvailabilityBlocked Availability = "Blocked"
	// AvailabilityUnknown: data may exist but its state cannot be determined
	// from the projected objects alone.
	AvailabilityUnknown Availability = "Unknown"
)

// Freshness is the companion state for observed-at timestamps: it must always
// be present where the timestamp itself may be absent, so a nil timestamp is
// never silently read as "now" or as zero.
type Freshness string

const (
	// FreshnessFresh: the observation is inside the staleness window.
	FreshnessFresh Freshness = "Fresh"
	// FreshnessStale: the observation is older than the staleness window.
	FreshnessStale Freshness = "Stale"
	// FreshnessUnknown: no observation exists.
	FreshnessUnknown Freshness = "Unknown"
)

// Incarnation states never attest a current coordinator pod: the durable run
// object retains its last heartbeat across pod loss, so a heartbeat names only
// the last-heartbeat incarnation. Historical means a heartbeat is recorded and
// is history; unknown means the object cannot name any incarnation.
const (
	IncarnationHistorical = "historical"
	IncarnationUnknown    = "unknown"

	IncarnationNoteNoHeartbeat         = "no heartbeat recorded: the run object cannot name the coordinator incarnation"
	IncarnationNoteHeartbeatHistorical = "heartbeat recorded: it names the last-heartbeat incarnation; the run object cannot attest a current coordinator pod"
	IncarnationNoteExecutionEnded      = "execution ended: a retained heartbeat is history, not the live incarnation"
	IncarnationNoteAwaitingReadmission = "awaiting re-admission: a retained heartbeat is history, not a live incarnation"
)

// Attempt classes answer the list-level question "is this the live attempt at
// the work, or a record of one that ended?". Every class derives from durable
// controller state — the phase's terminality, whether the reaper manages that
// phase, and the retention holds the controller itself gates on — never from
// the object's age, and never from an inferred TTL.
const (
	// AttemptCurrent: the phase is not terminal, so this attempt can still act.
	AttemptCurrent = "current"
	// AttemptParked: the attempt ended in a terminal phase the reaper never
	// collects (review parks, handoffs, blocked-external).
	AttemptParked = "parked"
	// AttemptRetained: the attempt ended in a reap-eligible phase and a
	// durable controller hold still keeps the object present.
	AttemptRetained = "retained"
	// AttemptReapable: the attempt ended in a reap-eligible phase with no hold
	// recorded, so the reaper may collect it on a later pass.
	AttemptReapable = "reapable"
	// AttemptUnknown: the phase is outside the projected enum, so neither its
	// terminality nor its retention can be stated.
	AttemptUnknown = "unknown"
)

var attemptClassSet = map[string]bool{
	AttemptCurrent:  true,
	AttemptParked:   true,
	AttemptRetained: true,
	AttemptReapable: true,
	AttemptUnknown:  true,
}

// ValidAttemptClass reports whether class is a member of the attempt-class
// vocabulary. Exported so a consumer-facing filter can reject an unknown value
// rather than silently serve an empty window.
func ValidAttemptClass(class string) bool { return attemptClassSet[class] }

// Phase-age bases name the durable stamp a projected phase age measures from,
// so a fallback to the object's creation timestamp is never read as a phase
// transition the operator never recorded.
const (
	// PhaseAgeBasisPhaseEnteredAt: status.phaseEnteredAt is stamped.
	PhaseAgeBasisPhaseEnteredAt = "phaseEnteredAt"
	// PhaseAgeBasisCreationTimestamp: status.phaseEnteredAt is absent, so the
	// age measures from metadata.creationTimestamp.
	PhaseAgeBasisCreationTimestamp = "creationTimestamp"
)

// Repository identity shape accepted by the read model. spec.repo's own CRD
// pattern only forbids a slash inside a segment, so it admits dot segments;
// this stricter shape is what makes a projected repository safe to compose
// into a forge link by a consumer that knows its own forge host.
var repoIdentityPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,100}/[A-Za-z0-9._-]{1,100}$`)

// SafeRepoIdentity returns repo when it is an unambiguous "owner/name"
// identity, and "" otherwise. Empty or dot segments are refused: they are the
// shapes that make a composed path resolve somewhere other than the named
// repository.
func SafeRepoIdentity(repo string) string {
	if !repoIdentityPattern.MatchString(repo) {
		return ""
	}
	owner, name, _ := strings.Cut(repo, "/")
	if owner == "." || owner == ".." || name == "." || name == ".." {
		return ""
	}
	return repo
}

// ValidMode reports whether mode is one of the work modes the API defines. The
// CRD carries no enum on the field, so the read model validates before it
// projects or filters on one.
func ValidMode(mode courierv1alpha1.Mode) bool {
	switch mode {
	case courierv1alpha1.ModeResolveIssue, courierv1alpha1.ModeFixPR,
		courierv1alpha1.ModeContribute, courierv1alpha1.ModeRebase:
		return true
	}
	return false
}

// validRetryState reports whether state is a member of the controller's retry
// state machine. An out-of-enum value is projected as Unknown rather than
// interpreted.
func validRetryState(state courierv1alpha1.RetryRequestState) bool {
	switch state {
	case courierv1alpha1.RetryRequestStateRequested, courierv1alpha1.RetryRequestStateRequeued,
		courierv1alpha1.RetryRequestStateMoot, courierv1alpha1.RetryRequestStateRefused:
		return true
	}
	return false
}

// diagnosticCategorySet is the closed TerminalDiagnostic vocabulary this read
// model projects. A category outside it is projected as the API's own unknown
// category rather than echoed verbatim, because an unrecognized cause string
// may carry text no projection was written to bound.
var diagnosticCategorySet = map[courierv1alpha1.TerminalDiagnosticCategory]bool{
	courierv1alpha1.TerminalDiagnosticCategoryExecutorCrash:          true,
	courierv1alpha1.TerminalDiagnosticCategoryModelTransportError:    true,
	courierv1alpha1.TerminalDiagnosticCategoryContinuationExhaustion: true,
	courierv1alpha1.TerminalDiagnosticCategoryVerifierRejection:      true,
	courierv1alpha1.TerminalDiagnosticCategoryKubernetesFailure:      true,
	courierv1alpha1.TerminalDiagnosticCategoryNeedsDecision:          true,
	courierv1alpha1.TerminalDiagnosticCategoryBlockedExternal:        true,
	courierv1alpha1.TerminalDiagnosticCategoryCapacityExhaustion:     true,
	courierv1alpha1.TerminalDiagnosticCategoryProviderUnavailable:    true,
	courierv1alpha1.TerminalDiagnosticCategoryForgeUnavailable:       true,
	courierv1alpha1.TerminalDiagnosticCategoryWorkloadFailure:        true,
	courierv1alpha1.TerminalDiagnosticCategoryInfrastructureFailure:  true,
	courierv1alpha1.TerminalDiagnosticCategoryUnknown:                true,
}

// projectedDiagnosticCategory maps a recorded category onto the projected
// vocabulary, folding anything unrecognized onto the API's unknown category.
func projectedDiagnosticCategory(category courierv1alpha1.TerminalDiagnosticCategory) string {
	if !diagnosticCategorySet[category] {
		return string(courierv1alpha1.TerminalDiagnosticCategoryUnknown)
	}
	return string(category)
}

// Reap-marker retention annotations, mirrored locally from the controller's
// reaper so this package does not depend on internal/controller. The values
// must match internal/controller/reap.go exactly; the read model only reads
// them, the controller remains their sole writer.
const (
	AnnotationDoneAt        = "courier.misospace.dev/done-at"
	AnnotationFailedAt      = "courier.misospace.dev/failed-at"
	AnnotationNeedsHumanAt  = "courier.misospace.dev/needs-human-at"
	AnnotationAlreadyDoneAt = "courier.misospace.dev/already-done-at"
)

// DefaultTextBound is the default rune bound applied by boundTruncate to any
// projected string that can carry source or model-adjacent text.
const DefaultTextBound = 200

// phase membership predicates, re-implemented locally (the readapi package
// must not import internal/controller or internal/source). The semantics
// mirror the controller: internal/controller/admission.go's
// phaseConsumesCapacity and internal/source/runner.go's PhaseReservesDiscovery.

// phaseSet is the closed CoderRun phase enum as projected.
var phaseSet = map[courierv1alpha1.Phase]bool{
	courierv1alpha1.PhasePending:         true,
	courierv1alpha1.PhaseClaimed:         true,
	courierv1alpha1.PhaseRunning:         true,
	courierv1alpha1.PhaseVerifying:       true,
	courierv1alpha1.PhaseAwaitingReview:  true,
	courierv1alpha1.PhaseHandedOff:       true,
	courierv1alpha1.PhaseNeedsHuman:      true,
	courierv1alpha1.PhaseDone:            true,
	courierv1alpha1.PhaseAlreadyDone:     true,
	courierv1alpha1.PhaseFailed:          true,
	courierv1alpha1.PhaseBlockedExternal: true,
}

// ValidPhase reports whether phase is a member of the CoderRun phase enum. An
// out-of-enum value is projected as unknown rather than interpreted.
func ValidPhase(phase courierv1alpha1.Phase) bool {
	return phaseSet[phase]
}

// phaseConsumesCapacity mirrors the operator's admission gate: Claimed and
// Running runs hold one execution-capacity slot on their lane.
func phaseConsumesCapacity(phase courierv1alpha1.Phase) bool {
	return IsCoordinatorPodBearingPhase(phase)
}

// IsCoordinatorPodBearingPhase mirrors the operator's admission capacity gate:
// Claimed and Running hold a coordinator pod; exported so internal/controller
// can pin this projection boundary against its own predicate.
func IsCoordinatorPodBearingPhase(phase courierv1alpha1.Phase) bool {
	return phase == courierv1alpha1.PhaseClaimed || phase == courierv1alpha1.PhaseRunning
}

// phaseReservesDiscovery mirrors the source runner's capacity gate: empty-phase
// and Pending runs reserve discovery capacity alongside Claimed and Running.
func phaseReservesDiscovery(phase courierv1alpha1.Phase) bool {
	switch phase {
	case "", courierv1alpha1.PhasePending, courierv1alpha1.PhaseClaimed, courierv1alpha1.PhaseRunning:
		return true
	}
	return false
}

// phaseIsReapEligible mirrors the controller reaper's phase eligibility
// (internal/controller/reap.go): only Done, AlreadyDone, Failed, and
// NeedsHuman runs are ever reaped, subject to retention holds. AwaitingReview,
// HandedOff, and BlockedExternal are terminal but explicitly exempt, so
// eligibility must not be inferred from phaseIsTerminal.
func phaseIsReapEligible(phase courierv1alpha1.Phase) bool {
	switch phase {
	case courierv1alpha1.PhaseDone, courierv1alpha1.PhaseAlreadyDone,
		courierv1alpha1.PhaseFailed, courierv1alpha1.PhaseNeedsHuman:
		return true
	}
	return false
}

// phaseIsTerminal mirrors the controller's terminal phases: the set on which
// Status.FinishedAt is (or would be) stamped, including AlreadyDone.
func phaseIsTerminal(phase courierv1alpha1.Phase) bool {
	switch phase {
	case courierv1alpha1.PhaseAwaitingReview, courierv1alpha1.PhaseHandedOff,
		courierv1alpha1.PhaseNeedsHuman, courierv1alpha1.PhaseDone,
		courierv1alpha1.PhaseAlreadyDone, courierv1alpha1.PhaseFailed,
		courierv1alpha1.PhaseBlockedExternal:
		return true
	}
	return false
}

// phaseOwesLifecycleReport reports whether a stopped run is one the controller
// holds for an unsettled source lifecycle report. It is phaseIsTerminal minus
// Done: a Done run is reaped through resolveCompleted, which gates on the
// done-at marker and the source resolve rather than the LifecycleReported
// condition, so the controller never expects a report from it. This mirrors the
// controller's terminal dispatch (internal/controller/coderun_controller.go) and
// the reap-settlement hold, so the reap view and the source-attempt posture
// share one rule for which phases owe a report.
func phaseOwesLifecycleReport(phase courierv1alpha1.Phase) bool {
	return phaseIsTerminal(phase) && phase != courierv1alpha1.PhaseDone
}

// capacityExhaustionCategories mirrors IsCapacityExhaustionRun in
// internal/controller/capacity_recovery.go: the terminal diagnostic categories
// that put a BlockedExternal run in the operator's capacity-recovery path.
var capacityExhaustionCategories = map[courierv1alpha1.TerminalDiagnosticCategory]bool{
	courierv1alpha1.TerminalDiagnosticCategoryCapacityExhaustion:  true,
	courierv1alpha1.TerminalDiagnosticCategoryProviderUnavailable: true,
	courierv1alpha1.TerminalDiagnosticCategoryForgeUnavailable:    true,
	courierv1alpha1.TerminalDiagnosticCategoryModelTransportError: true,
}

// IsCapacityExhaustionRun mirrors the controller's capacity-exhaustion gate: a
// BlockedExternal run whose terminal diagnostic names a failure the operator
// must settle before it releases ownership of the attempt's partial work.
// Exported so internal/controller can pin this mirror against its own gate.
func IsCapacityExhaustionRun(run *courierv1alpha1.CoderRun) bool {
	return run != nil && run.Status.Phase == courierv1alpha1.PhaseBlockedExternal &&
		run.Status.TerminalDiagnostic != nil &&
		capacityExhaustionCategories[run.Status.TerminalDiagnostic.Category]
}

// AuditFloorGovernsPhase mirrors auditFloorPhase in internal/controller/reap.go:
// exactly Failed and NeedsHuman consume a slot of the per-repository audit floor.
// Done and AlreadyDone are exempt (their source work already resolved) and
// review-parked or unreaped phases never reach it. Exported so the controller can
// pin the mirror and so a page can say whether an unexplained retention is
// plausibly the floor rather than implying a floor applies where none can.
func AuditFloorGovernsPhase(phase courierv1alpha1.Phase) bool {
	switch phase {
	case courierv1alpha1.PhaseFailed, courierv1alpha1.PhaseNeedsHuman:
		return true
	}
	return false
}

// CapacityRecovery condition reasons, mirrored from
// internal/controller/capacity_recovery.go so the read model can name the
// operator's own settlement states. The controller remains the sole writer, and
// internal/controller pins these values against its own constants.
const (
	CapacityRecoverySettled     = "Settled"
	CapacityRecoveryUnsupported = "Unsupported"
	CapacityRecoveryStale       = "Stale"
	CapacityRecoveryUnsafeWork  = "UnsafeWork"
)

// Timeline source-of-truth vocabularies. Source names the run-object field
// path that carries an entry's timestamp; Authority names who writes that
// field. Together they attribute every observation time the page shows, so an
// operator sees which recorded authority a stamp came from rather than being
// asked to trust the read model. Entries derive only from structured status on
// this one object: no log, transcript, or cluster-wide query is ever replayed.
const (
	TimelineSourceCreationTimestamp = "metadata.creationTimestamp"
	TimelineSourceAdmittedAt        = "status.admittedAt"
	TimelineSourceStartedAt         = "status.startedAt"
	TimelineSourcePhaseEnteredAt    = "status.phaseEnteredAt"
	TimelineSourceHeartbeatAt       = "status.heartbeat.at"
	TimelineSourceCIParkParkedAt    = "status.ciPark.parkedAt"
	TimelineSourceFinishedAt        = "status.finishedAt"
	TimelineSourceDiagnosticAt      = "status.terminalDiagnostic.observedAt"
	TimelineSourceNativeResultAt    = "status.nativeResult.at"
	// TimelineSourceRetention prefixes the reap-marker annotation that stamped
	// the entry, e.g. metadata.annotations/courier.misospace.dev/failed-at.
	TimelineSourceRetention = "metadata.annotations"
	// TimelineSourceCondition prefixes the allowlisted condition type that
	// stamped the entry, e.g. status.conditions[LifecycleReported].
	TimelineSourceCondition = "status.conditions"
)

// Timeline authorities: who writes the field a timeline entry reads.
const (
	// TimelineAuthorityOperator is the Courier controller: admission stamps,
	// phase transitions, CI park, terminal dispatch, retention markers, and
	// status conditions all land through its reconciles.
	TimelineAuthorityOperator = "operator"
	// TimelineAuthorityCoordinator is the run's own coordinator process, whose
	// heartbeat and terminal result reach the object only through the
	// operator's validated status path.
	TimelineAuthorityCoordinator = "coordinator"
	// TimelineAuthorityAPIServer is the API server's bookkeeping for the object
	// itself, namely its creation timestamp.
	TimelineAuthorityAPIServer = "apiserver"
)

// Source-attempt postures name, in derived terms, where the run's explicit
// source retry stands: whether one is outstanding, and how it settled. They are
// the only shape the durable retry record ever takes on this surface — its
// request ID and source attempt identity are receipts and never cross.
const (
	SourceAttemptPostureNone      = "no-retry-request"
	SourceAttemptPostureRequested = "retry-requested"
	SourceAttemptPostureRequeued  = "retry-requeued"
	SourceAttemptPostureMoot      = "retry-moot"
	SourceAttemptPostureRefused   = "retry-refused"
	SourceAttemptPostureUnknown   = "retry-state-unknown"
)

// SourceAttemptPostureFor maps a durable retry-request state onto its posture.
// An empty or out-of-enum state is unknown rather than interpreted, so a record
// this vocabulary does not know can never read as a settled posture. Absence of
// a record is a fact about the record rather than its state, so the caller
// projects it as SourceAttemptPostureNone. Exported so internal/controller can
// pin the mapping against the condition its own retry translation writes.
func SourceAttemptPostureFor(state courierv1alpha1.RetryRequestState) string {
	switch state {
	case courierv1alpha1.RetryRequestStateRequested:
		return SourceAttemptPostureRequested
	case courierv1alpha1.RetryRequestStateRequeued:
		return SourceAttemptPostureRequeued
	case courierv1alpha1.RetryRequestStateMoot:
		return SourceAttemptPostureMoot
	case courierv1alpha1.RetryRequestStateRefused:
		return SourceAttemptPostureRefused
	}
	return SourceAttemptPostureUnknown
}

// The retry refusal/moot reason vocabulary, mirrored from the API's closed
// RetryRefusal* set (api/v1alpha1/coderun_types.go), which the CRD pattern
// enforces at the write path. This package only reads the values; the controller
// remains their sole writer.
const (
	RetryRefusalNotRetryablePhase        = "not-retryable-phase"
	RetryRefusalAutomaticRecoveryChannel = "automatic-recovery-channel"
	RetryRefusalActiveOwnerExists        = "active-owner-exists"
	RetryRefusalAlreadyRequeued          = "already-requeued"
	RetryRefusalUpstreamClosed           = "upstream-closed"
	RetryRefusalUnsupportedSource        = "unsupported-source"
	RetryRefusalStaleGeneration          = "stale-generation"
	RetryRefusalSourceRefused            = "source-refused"
	RetryRefusalHeldForHuman             = "held-for-human"
	// RetryRefusalUnknown names a reason outside the closed vocabulary: a value
	// this package does not recognize is reported as unknown, never passed
	// through, so unrecognized text cannot reach a response through this field.
	RetryRefusalUnknown = "refusal-unknown"
)

// RetryRefusalFor admits only the closed refusal vocabulary: the empty reason
// (no refusal stated) stays empty, a mirrored value crosses unchanged, and
// anything else collapses to RetryRefusalUnknown. Free text never crosses.
func RetryRefusalFor(reason string) string {
	if reason == "" {
		return ""
	}
	switch reason {
	case RetryRefusalNotRetryablePhase, RetryRefusalAutomaticRecoveryChannel,
		RetryRefusalActiveOwnerExists, RetryRefusalAlreadyRequeued,
		RetryRefusalUpstreamClosed, RetryRefusalUnsupportedSource,
		RetryRefusalStaleGeneration, RetryRefusalSourceRefused,
		RetryRefusalHeldForHuman:
		return reason
	}
	return RetryRefusalUnknown
}

// These lifecycle-report settlement reasons mirror
// internal/controller/coderun_controller.go's lifecycle report gate.
const (
	lifecycleReportPublishedReason        = "Published"
	lifecycleReportSupersededReason       = "Superseded"
	lifecycleReportPermanentRefusalReason = "PermanentRefusal"
	lifecycleReportNotRequiredReason      = "NotRequired"
)

// LifecycleReportSettled mirrors lifecycleReportSettled in
// internal/controller/coderun_controller.go: the source lifecycle report is
// settled only when the LifecycleReported condition carries Status=True with
// reason Published, Superseded, PermanentRefusal, or NotRequired. A missing,
// Unknown, or False condition settles nothing, and Status=True with any other
// reason is defended against by name. The first condition of the type wins, as
// the controller's apimeta.FindStatusCondition lookup does. Exported so the
// controller can pin the mirror and the reap and source-attempt views share one
// settlement rule.
func LifecycleReportSettled(run *courierv1alpha1.CoderRun) bool {
	if run == nil {
		return false
	}
	for i := range run.Status.Conditions {
		cond := run.Status.Conditions[i]
		if cond.Type != courierv1alpha1.ConditionLifecycleReported {
			continue
		}
		if cond.Status != metav1.ConditionTrue {
			return false
		}
		switch cond.Reason {
		case lifecycleReportPublishedReason, lifecycleReportSupersededReason, lifecycleReportPermanentRefusalReason, lifecycleReportNotRequiredReason:
			return true
		}
		return false
	}
	return false
}

// Source-attempt report settlements: whether the run's source lifecycle report
// has settled, is owed on a run that has stopped, or is not yet due.
const (
	SourceAttemptReportSettled     = "report-settled"
	SourceAttemptReportOutstanding = "report-outstanding"
	SourceAttemptReportNotDue      = "report-not-due"
)
