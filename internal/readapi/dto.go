package readapi

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Envelope wraps every projected response so consumers can always see the
// apiVersion and kind of what they are reading. Payload carries the DTO for
// the endpoint.
type Envelope[T any] struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Payload    T      `json:"payload"`
}

// NewEnvelope wraps payload for serving.
func NewEnvelope[T any](kind string, payload T) Envelope[T] {
	return Envelope[T]{APIVersion: APIVersion, Kind: kind, Payload: payload}
}

// Pagination is the pagination block of a list response. Total is the count
// the projector could compute cheaply from the objects it was handed (the
// server filters a namespace-wide List in-process on every request — no
// index or field-selector machinery for v1 — so with filtering applied it is
// a floor, not a global count); More states whether another page exists.
// Truncated states whether the listing pass stopped at the request-cost cap
// before the namespace was exhausted, in which case Total and More describe
// only the served window.
type Pagination struct {
	Page      int  `json:"page"`
	PageSize  int  `json:"pageSize"`
	Total     int  `json:"total"`
	More      bool `json:"more"`
	Truncated bool `json:"truncated,omitempty"`
}

// Overview is the single-namespace snapshot served by GET overview.
// Truncated states that the namespace scan hit the server's fetch cap: the
// counts below then describe a bounded window, not the whole namespace.
type Overview struct {
	Namespace     string         `json:"namespace"`
	GeneratedAt   *metav1.Time   `json:"generatedAt,omitempty"`
	Freshness     Freshness      `json:"freshness"`
	Truncated     bool           `json:"truncated,omitempty"`
	Runs          RunsOverview   `json:"runs"`
	Lanes         LaneOverview   `json:"lanes"`
	Sources       SourceOverview `json:"sources"`
	ConditionRuns map[string]int `json:"conditionRuns,omitempty"`
}

// RunsOverview totals runs by phase across the namespace.
type RunsOverview struct {
	Total   int            `json:"total"`
	ByPhase map[string]int `json:"byPhase,omitempty"`
}

// LaneOverview summarizes the lane projections.
type LaneOverview struct {
	Count     int  `json:"count"`
	Saturated bool `json:"saturated"`
	Suspended bool `json:"suspended"`
	Cooldown  bool `json:"cooldown"`
	Unhealthy int  `json:"unhealthy"`
}

// SourceOverview summarizes the source projections.
type SourceOverview struct {
	Count       int `json:"count"`
	Healthy     int `json:"healthy"`
	Empty       int `json:"empty"`
	Stale       int `json:"stale"`
	Unavailable int `json:"unavailable"`
	Blocked     int `json:"blocked"`
}

// LaneHealth is one lane's projected state for GET lanes.
//
// Admitted counts runs holding an execution-capacity slot (Claimed + Running,
// the operator's admission gate); Reserved counts runs holding a discovery
// reservation (the source runner's gate): empty phase, Pending, Claimed, or
// Running. Reserved is therefore a superset of Admitted — an admitted run
// holds both gates — and a consumer must not add the two. Verifying and
// terminal phases hold neither. Occupied slots are never inferred from the
// count of retained CRs.
type LaneHealth struct {
	Name                  string          `json:"name"`
	Availability          Availability    `json:"availability"`
	Freshness             Freshness       `json:"freshness"`
	Notes                 []string        `json:"notes,omitempty"`
	ConfiguredConcurrency int             `json:"configuredConcurrency"`
	Admitted              int             `json:"admitted"`
	Reserved              int             `json:"reserved"`
	Saturated             bool            `json:"saturated"`
	Suspended             bool            `json:"suspended"`
	Cooldown              *CooldownHealth `json:"cooldown,omitempty"`
	// ExternalCapacity is the manager's live external-provider posture for
	// this lane's capacity identity (#981). It is process state injected by
	// the wiring, never cluster state: it is absent when the deployment
	// configures no check for the identity, and every field inside carries
	// the extcap closed vocabulary.
	ExternalCapacity     *ExternalCapacityHealth `json:"externalCapacity,omitempty"`
	PendingOldestSeconds *int64                  `json:"pendingOldestSeconds,omitempty"`
	// DerivedFrom documents how the counts above were derived, so a consumer
	// never mistakes them for a live scheduler view.
	DerivedFrom string `json:"derivedFrom"`
}

// ExternalCapacityHealth is the bounded projection of one capacity identity's
// external observation. State and Reason mirror internal/extcap exactly:
// State in {available, blocked, unknown}; Reason in {within-threshold,
// below-block-threshold, below-resume-threshold, never-observed,
// provider-error, invalid-observation, stale}. RemainingPercent rides only on
// a fresh verdict; ObservedAt is the last successful fetch; BlockedSince dates
// the current non-available spell.
type ExternalCapacityHealth struct {
	State            string       `json:"state"`
	Reason           string       `json:"reason"`
	RemainingPercent *float64     `json:"remainingPercent,omitempty"`
	ObservedAt       *metav1.Time `json:"observedAt,omitempty"`
	BlockedSince     *metav1.Time `json:"blockedSince,omitempty"`
}

// External capacity posture states, mirroring internal/extcap's State
// vocabulary; a lane is held only by ExternalCapacityAvailable.
const (
	ExternalCapacityAvailable = "available"
	ExternalCapacityBlocked   = "blocked"
	ExternalCapacityUnknown   = "unknown"
)

// CooldownHealth projects a lane's active capacity cooldown.
type CooldownHealth struct {
	CapacityID      string       `json:"capacityID"`
	Reason          string       `json:"reason"`
	ExhaustionCount int          `json:"exhaustionCount"`
	NextEligibleAt  *metav1.Time `json:"nextEligibleAt,omitempty"`
}

// SourceHealth is one source adapter's projected state for GET sources and
// overview aggregation. A configured source with zero runs appears with
// availability Empty. Freshness is derived from the source's run activity
// only: a source adapter's discovery state (its last successful poll) lives
// in process metrics, not cluster state, so the read model cannot surface it.
// An Empty source therefore reads freshness unknown — never a discovery
// failure, and never proof that discovery is healthy.
//
// LastSuccessAt and LastErrorAt carry the source's last recorded outcome from
// run terminal state: LastSuccessAt is the latest FinishedAt among the
// source's Done and AlreadyDone runs, and LastErrorAt is the latest
// FinishedAt among its Failed runs. A run parked in a waiting terminal phase
// (AwaitingReview, HandedOff, NeedsHuman, BlockedExternal) is neither a
// success nor an error and stamps neither field. Nil means no such run was
// projected (or none carried a recorded finish): a consumer must render the
// absence explicitly and never read it as "never failed" or "never
// succeeded".
type SourceHealth struct {
	Name                 string         `json:"name"`
	Availability         Availability   `json:"availability"`
	Freshness            Freshness      `json:"freshness"`
	Notes                []string       `json:"notes,omitempty"`
	ObservedAt           *metav1.Time   `json:"observedAt,omitempty"`
	LastSuccessAt        *metav1.Time   `json:"lastSuccessAt,omitempty"`
	LastErrorAt          *metav1.Time   `json:"lastErrorAt,omitempty"`
	TotalRuns            int            `json:"totalRuns"`
	RunsByPhase          map[string]int `json:"runsByPhase,omitempty"`
	OldestPendingSeconds *int64         `json:"oldestPendingSeconds,omitempty"`
}

// RunSummary is one run's projected row for GET runs (paginated list).
// Spec-side source-owned opaque identifiers — workItemID, sourceContext,
// sourceReceipt — are never projected: spec.workItemID doubles as a
// client-supplied contribution idempotency key (#510), so it can carry
// secret-shaped material and must never cross this surface. The run's name
// is the server-side correlation identity.
//
// Every block below is an allowlisted triage datum, not a partial CR: the
// row states presence and freshness so an absent block is never read as a
// healthy zero. The row reads no pods and no forge — coordinator presence and
// work identity are derived from this object's own durable status and spec.
type RunSummary struct {
	Name           string       `json:"name"`
	Namespace      string       `json:"namespace"`
	Phase          string       `json:"phase"`
	Terminal       bool         `json:"terminal"`
	CreatedAt      *metav1.Time `json:"createdAt,omitempty"`
	AgeSeconds     *int64       `json:"ageSeconds,omitempty"`
	PhaseEnteredAt *metav1.Time `json:"phaseEnteredAt,omitempty"`
	Source         string       `json:"source"`
	Lane           string       `json:"lane"`
	// PRNumber is the parsed pull-request number; nil when Status.PR carries
	// no parseable number (e.g. a URL the projector cannot resolve). Absence
	// is explicit, never a silent zero.
	PRNumber *int   `json:"prNumber,omitempty"`
	Branch   string `json:"branch,omitempty"`
	HeadSHA  string `json:"headSHA,omitempty"`
	Restarts int    `json:"restarts"`

	// Work is the run's repository and work-item identity, projected only in
	// shapes the read model can call safe.
	Work WorkIdentity `json:"work"`
	// ObservedAt is the most recent activity instant this object records —
	// heartbeat, terminal diagnostic, finish, phase entry, or creation,
	// whichever is latest. Nil when the run records none.
	ObservedAt *metav1.Time `json:"observedAt,omitempty"`
	// ActivityFreshness qualifies ObservedAt, so a nil timestamp is never read
	// as "now".
	ActivityFreshness Freshness `json:"activityFreshness"`
	// PhaseAgeSeconds measures time in the current phase; PhaseAgeBasis names
	// the stamp it measured from. Nil with no basis means no clock exists.
	PhaseAgeSeconds *int64 `json:"phaseAgeSeconds,omitempty"`
	PhaseAgeBasis   string `json:"phaseAgeBasis,omitempty"`
	// Attempt classifies this row as the live attempt or a retained record,
	// with the durable controller state that decided it.
	Attempt AttemptState `json:"attempt"`
	// Heartbeat is the coordinator's liveness evidence for this run.
	Heartbeat HeartbeatHealth `json:"heartbeat"`
	// CoordinatorState states heartbeat freshness and whether a coordinator pod
	// start was recorded. The run list reads no pods, so this is never a live
	// pod view.
	CoordinatorState CoordinatorPresence `json:"coordinatorState"`
	// Publication is the run's compact publication and verification state.
	Publication PublicationHealth `json:"publication"`
	// CIParked states the run holds a park-and-resume record while it waits on
	// CI (#475). Verification state otherwise reads from Phase and Publication.
	CIParked bool `json:"ciParked"`
	// Retry is the explicit-retry state machine's durable record, nil when no
	// retry has ever been requested for this run.
	Retry *RetryState `json:"retry,omitempty"`
	// Diagnostic is the compact terminal cause summary, nil when no terminal
	// diagnostic was recorded.
	Diagnostic *TerminalDiagnosticSummary `json:"diagnostic,omitempty"`
}

// WorkIdentity is the run's repository and work-item reference, bounded to what
// a consumer needs to render a trusted issue or pull-request link once it knows
// its own forge host. The read model projects no forge URL: it has nothing to
// trust about which host serves a repository.
//
// Repository identities cross only when they match a strict "owner/name" shape.
// The CRD's own pattern permits dot segments, which would let a composed forge
// path resolve somewhere other than the named repository, so a value that fails
// the stricter shape is withheld: its field is absent and its name appears in
// Withheld. That is a redaction decision about one field, not a claim that the
// run has no repository.
type WorkIdentity struct {
	// Repo is the validated target repository.
	Repo string `json:"repo,omitempty"`
	// WorkRepo is the validated repository the run publishes its branch to,
	// present only for a run that publishes somewhere other than Repo.
	WorkRepo string `json:"workRepo,omitempty"`
	// HeadRepo is the validated repository that owns the pull-request head
	// branch, projected only when the run recorded one.
	HeadRepo string `json:"headRepo,omitempty"`
	// Mode is the run's work mode. An out-of-enum value is withheld rather
	// than echoed.
	Mode string `json:"mode,omitempty"`
	// Ref is the source work-item number: the issue for a resolve-issue run,
	// the pull request for a fix-pr or rebase run. Nil for a contribute run,
	// which carries no source work item.
	Ref *int `json:"ref,omitempty"`
	// Withheld names the identity fields this projection refused, from the
	// closed vocabulary repo, workRepo, headRepo, mode. Absence of a field in
	// Withheld with no value set means the field does not apply to this run.
	Withheld []string `json:"withheld,omitempty"`
}

// AttemptState is the current-versus-retained classification of one row, with
// the durable controller state that produced it. The class never consults the
// object's age and never infers a TTL: it reads the phase's terminality,
// whether the reaper manages that phase, and the same holds the detail
// projection's reap block reads.
type AttemptState struct {
	// Class is one of the Attempt* values.
	Class string `json:"class"`
	// Basis states why, naming the controller-owned state behind the class. It
	// is bounded fixed vocabulary, never source or model text.
	Basis []string `json:"basis,omitempty"`
	// ExpiresAt is the instant the phase's retention window stops holding the
	// run, measured from the marker the reaper reads. Nil when the phase
	// carries no window or no valid marker; a past instant means the window is
	// not what retains the row.
	ExpiresAt *metav1.Time `json:"expiresAt,omitempty"`
}

// CoordinatorPresence is the compact coordinator-liveness state for a list row.
// It is derived from durable run status only: the run list reads no pods, so an
// operator must read this as "what this object proves about its coordinator",
// never as a live pod lookup. Availability is never Unavailable or Blocked,
// because no pod-level negative evidence is read here.
type CoordinatorPresence struct {
	// Started states the coordinator container reached Running at least once.
	Started bool `json:"started"`
	// Availability is heartbeat freshness only. It is Stale for a pod-bearing
	// phase (Claimed or Running) whose heartbeat is past the staleness window.
	// A fresh heartbeat stays Unknown because a retained heartbeat does not
	// attest a live coordinator pod, and a missing or zero stamp is Unknown. It
	// is Empty once execution ended, for a terminal run or Verifying (including
	// CI park), where a retained heartbeat is history. Everything else is Unknown.
	Availability Availability `json:"availability"`
}

// RetryState is the compact projection of the controller's explicit-retry
// record. The request's free-text reason and its source-owned attempt id never
// cross this surface.
type RetryState struct {
	// State is Requested, Requeued, Moot, or Refused; an out-of-enum value is
	// projected as Unknown rather than interpreted.
	State string `json:"state"`
	// RequestedAt and SettledAt are the record's own stamps.
	RequestedAt *metav1.Time `json:"requestedAt,omitempty"`
	SettledAt   *metav1.Time `json:"settledAt,omitempty"`
}

// TerminalDiagnosticSummary is the row-level cause summary of how a run's
// coordinator ended. The free-form reason, pod identity, image, node, container
// id, and pod environment are never projected; the detail projection carries
// the bounded container identity.
type TerminalDiagnosticSummary struct {
	// Category is the closed cause vocabulary. An unrecognized category is
	// projected as the API's own unknown category rather than echoed.
	Category string `json:"category"`
	// Outcome is the coordinator's bounded terminal declaration, when recorded.
	Outcome    string       `json:"outcome,omitempty"`
	ExitCode   *int32       `json:"exitCode,omitempty"`
	ObservedAt *metav1.Time `json:"observedAt,omitempty"`
	Freshness  Freshness    `json:"freshness"`
	// Notice is the bounded human-attention notice-delivery receipt (#942), so a
	// run row distinguishes a needs-human whose notice landed from one whose
	// delivery is missing or unknown. Absent when no notice was asked for.
	Notice *NoticeDeliveryView `json:"notice,omitempty"`
}

// RunDetail is the single-run response for GET runs/{name}: a RunSummary plus
// the allowlisted per-run state and bounded status-timestamp timeline. Every
// sub-block states its own presence and freshness so missing data is never read as a zero.
// Heartbeat and publication state are the row's own: the detail states them
// because the row does, so the two surfaces can never disagree.
type RunDetail struct {
	RunSummary  `json:",inline"`
	Coordinator *CoordinatorDiagnostic `json:"coordinator,omitempty"`
	// Incarnation states the durable evidence for the run's coordinator
	// incarnations; neither state attests a current coordinator pod.
	Incarnation CoordinatorIncarnationHealth `json:"incarnation"`

	Checkpoint      CheckpointHealth      `json:"checkpoint"`
	CapacityPark    *CapacityParkHealth   `json:"capacityPark,omitempty"`
	CIPark          *CIParkHealth         `json:"ciPark,omitempty"`
	LifecycleReport LifecycleReportHealth `json:"lifecycleReport"`
	SourceAttempt   SourceAttemptHealth   `json:"sourceAttempt"`
	Control         *ControlView          `json:"control,omitempty"`
	// ActionLineage binds a guarded confirmation to the request it confirmed.
	// It is always present: a run with no request carries the lineage of "no
	// request yet", never an absent block a caller has to interpret.
	ActionLineage     ActionLineage        `json:"actionLineage"`
	Admission         AdmissionHealth      `json:"admission"`
	Reap              ReapHealth           `json:"reap"`
	WorkspaceSafety   *WorkspaceSafetyView `json:"workspaceSafety,omitempty"`
	WorkspaceLoss     *WorkspaceLossView   `json:"workspaceLoss,omitempty"`
	NativeResultKind  string               `json:"nativeResultKind,omitempty"`
	NativeResultAt    *metav1.Time         `json:"nativeResultAt,omitempty"`
	Conditions        []ConditionView      `json:"conditions,omitempty"`
	Timeline          []TimelineView       `json:"timeline,omitempty"`
	TimelineTruncated bool                 `json:"timelineTruncated,omitempty"`
	// TimelineObservedAt is when this projection read the run object. It is
	// not an event and it does not bound the entries: each Timeline At is a
	// stamp some authority recorded, and a coordinator-supplied or clock-skewed
	// stamp can postdate this read. What the two fields give an operator is the
	// distinction between "the authority recorded X at T" and "the read model
	// observed the object at now", never a claim that T is at or before now.
	TimelineObservedAt *metav1.Time `json:"timelineObservedAt,omitempty"`
	TerminalReason     string       `json:"terminalReason,omitempty"`
	// Usage is the run's model-usage status, projected from status.telemetry.
	// Nil means the run recorded no usage telemetry — absence, never a zero.
	Usage *RunUsageView `json:"usage,omitempty"`
}

// RunUsageView is the nonsecret per-run model-usage status projected
// from status.telemetry. It never carries credential material (#960).
type RunUsageView struct {
	// ModelCalls mirrors status.telemetry.modelCalls: the coordinator's own
	// completed model steps.
	ModelCalls int `json:"modelCalls,omitempty"`
	// Tokens is the run's token tally, nil when none was recorded.
	Tokens *TokenUsageView `json:"tokens,omitempty"`
	// SpendState is "reported" when the model gateway priced every request the
	// run observed, "partial" when it priced some and SpendUSD is only that
	// subtotal, and "unknown" when it priced none. Telemetry written before
	// gateway spend accounting carried no state; it projects "unknown" too,
	// because silence is never zero.
	SpendState string `json:"spendState"`
	// SpendUSD is the gateway's summed spend over the requests it priced, a
	// plain decimal string. Present only when SpendState is "reported" or
	// "partial".
	SpendUSD string `json:"spendUsd,omitempty"`
}

// TokenUsageView is the run's per-kind token tally, copied from
// status.telemetry.tokens without recomputation. Total counts each token once
// and is not always the sum of the kinds, which overlap where a gateway
// reports its prompt-cache subset inside its prompt count.
type TokenUsageView struct {
	Input      int64 `json:"input,omitempty"`
	Output     int64 `json:"output,omitempty"`
	Reasoning  int64 `json:"reasoning,omitempty"`
	CacheRead  int64 `json:"cacheRead,omitempty"`
	CacheWrite int64 `json:"cacheWrite,omitempty"`
	Total      int64 `json:"total,omitempty"`
}

// CoordinatorIncarnationHealth is the bounded, object-only view of the run's
// coordinator pod incarnations. The read model reads no pods, so every field
// derives from durable run status: the state is historical when a retained
// heartbeat is all the object holds and unknown when it names no incarnation;
// neither attests a current pod. Pod UIDs never cross this surface.
type CoordinatorIncarnationHealth struct {
	State           string `json:"state"`
	Started         bool   `json:"started"`
	Restarts        int    `json:"restarts"`
	HistoryRecorded bool   `json:"historyRecorded"`
	Note            string `json:"note,omitempty"`
}

// CoordinatorDiagnostic is the redacted projection of Status.TerminalDiagnostic.
// Image, node, container ID, pod UID, and pod environment are never projected.
type CoordinatorDiagnostic struct {
	Category   string             `json:"category"`
	ExitCode   *int32             `json:"exitCode,omitempty"`
	Outcome    string             `json:"outcome,omitempty"`
	Reason     string             `json:"reason,omitempty"`
	ObservedAt *metav1.Time       `json:"observedAt,omitempty"`
	Freshness  Freshness          `json:"freshness"`
	Container  *ContainerIdentity `json:"container,omitempty"`
	// ProviderResetAt mirrors status.terminalDiagnostic.providerResetAt: when
	// the provider said an exhausted allowance may return. The operator stamps
	// it only on a confirmed capacity-exhaustion diagnostic whose validated
	// handoff carried an authoritative hint, so absence means no hint was
	// recorded, never that no reset is expected. This projection copies it
	// unchanged and never validates it; the lane cooldown deadline
	// (LaneHealth.Cooldown.NextEligibleAt) is the operator's separate admission
	// decision over every contributing exhaustion.
	ProviderResetAt *metav1.Time `json:"providerResetAt,omitempty"`
	// Notice mirrors status.terminalDiagnostic.notice: the bounded receipt of
	// delivering the human-attention notice on a needs-decision or
	// external-blocker ending (#942). It distinguishes a terminal needs-human
	// whose notice is confirmed delivered (posted) from one whose delivery is
	// missing (failed, not_attempted) or unknown. Absent when the ending asked
	// for no notice; absence is never read as a delivered notice.
	Notice *NoticeDeliveryView `json:"notice,omitempty"`
}

// NoticeDeliveryView is the redacted projection of a NoticeDelivery receipt:
// only the closed delivery state and the bounded identifiers (#942). No
// question, blocker text, or forge error is ever projected.
type NoticeDeliveryView struct {
	State     string `json:"state"`
	NoticeID  string `json:"noticeID,omitempty"`
	CommentID string `json:"commentID,omitempty"`
}

// ContainerIdentity carries only the coordinator container's name, restart
// count, and bounded termination reason.
type ContainerIdentity struct {
	Name              string `json:"name,omitempty"`
	RestartCount      int32  `json:"restartCount"`
	TerminationReason string `json:"terminationReason,omitempty"`
}

// HeartbeatHealth states coordinator heartbeat presence and recency. UID and
// kind are dropped; only liveness evidence is projected.
type HeartbeatHealth struct {
	HasHeartbeat    bool         `json:"hasHeartbeat"`
	LastHeartbeatAt *metav1.Time `json:"lastHeartbeatAt,omitempty"`
	Freshness       Freshness    `json:"freshness"`
}

// CheckpointHealth states checkpoint presence only. Plan text and brief
// summaries are model output and are never projected. The API carries no
// checkpoint timestamp, so none is projected.
type CheckpointHealth struct {
	Present    bool `json:"present"`
	BriefCount int  `json:"briefCount"`
}

// PublicationHealth projects publication/verification state. Fingerprints are
// projected as presence booleans, never their values (they are compact
// identity strings a consumer does not need, and their preimage includes
// check names).
type PublicationHealth struct {
	LastCommit                string `json:"lastCommit,omitempty"`
	HasCheckFingerprint       bool   `json:"hasCheckFingerprint"`
	HasFailedCheckFingerprint bool   `json:"hasFailedCheckFingerprint"`
	DeclaredNoChange          bool   `json:"declaredNoChange"`
}

// CapacityParkHealth projects the bounded resumable-capacity-park record
// (#934): wait reason, checkpoint validity, parked age, wake reason, and
// recovery result. Raw source receipts and checkpoint contents are never
// projected.
type CapacityParkHealth struct {
	State              string       `json:"state"`
	ParkedAt           *metav1.Time `json:"parkedAt,omitempty"`
	ParkedAgeSeconds   int64        `json:"parkedAgeSeconds,omitempty"`
	WaitReason         string       `json:"waitReason,omitempty"`
	NextProbeAt        *metav1.Time `json:"nextProbeAt,omitempty"`
	CheckpointValid    bool         `json:"checkpointValid"`
	CheckpointDigest   string       `json:"checkpointDigest,omitempty"`
	WorkState          string       `json:"workState,omitempty"`
	Branch             string       `json:"branch,omitempty"`
	HeadSHA            string       `json:"headSHA,omitempty"`
	LastCommit         string       `json:"lastCommit,omitempty"`
	SourceOwnership    string       `json:"sourceOwnership,omitempty"`
	SourceGeneration   string       `json:"sourceGeneration,omitempty"`
	OwnershipExpiresAt *metav1.Time `json:"ownershipExpiresAt,omitempty"`
	WritersDrained     bool         `json:"writersDrained"`
	WakeAttempts       int          `json:"wakeAttempts"`
	MaxWakeAttempts    int          `json:"maxWakeAttempts,omitempty"`
	LastWakeReason     string       `json:"lastWakeReason,omitempty"`
	LastWakeAt         *metav1.Time `json:"lastWakeAt,omitempty"`
	RecoveryResult     string       `json:"recoveryResult,omitempty"`
	LastRecoveryAt     *metav1.Time `json:"lastRecoveryAt,omitempty"`
	ResumeEligible     bool         `json:"resumeEligible,omitempty"`
}

// CIParkHealth projects Status.CIPark.
type CIParkHealth struct {
	Head        string       `json:"head"`
	ParkedAt    *metav1.Time `json:"parkedAt,omitempty"`
	Attempts    int          `json:"attempts"`
	LastOutcome string       `json:"lastOutcome,omitempty"`
}

// LifecycleReportHealth projects the LifecycleReported condition and the retry
// tokens as booleans only: token values are policy state, never response data.
// The condition's reason is free text written along reconcile paths and is
// never projected.
type LifecycleReportHealth struct {
	ConditionPresent    bool         `json:"conditionPresent"`
	ConditionStatus     string       `json:"conditionStatus,omitempty"`
	ObservedAt          *metav1.Time `json:"observedAt,omitempty"`
	HasActiveRetryToken bool         `json:"hasActiveRetryToken"`
	HasLastRetryToken   bool         `json:"hasLastRetryToken"`
}

// SourceAttemptHealth is the derived source-attempt posture of a run: what the
// operator's durable retry record, repair park, and lifecycle report say about
// whether a source retry is outstanding and how it settled. It is always
// present so a page never has to infer absence from a missing block. The
// record's raw request ID and source attempt identity are receipts and are
// never projected; only the opaque lineage digest crosses, in ActionLineage.
// The reason is admitted only through the closed refusal vocabulary. Nil repair
// fields mean no record of that kind exists — never a zero budget or zero
// attempts.
type SourceAttemptHealth struct {
	// Posture is one of the SourceAttemptPosture* values.
	Posture         string       `json:"posture"`
	HasRetryRequest bool         `json:"hasRetryRequest"`
	RequestedAt     *metav1.Time `json:"requestedAt,omitempty"`
	SettledAt       *metav1.Time `json:"settledAt,omitempty"`
	RefusalReason   string       `json:"refusalReason,omitempty"`
	// RepairAttemptsConsumed mirrors Status.CIPark.Attempts: repair
	// opportunities the run has used. Nil means the run carries no park record.
	RepairAttemptsConsumed *int64 `json:"repairAttemptsConsumed,omitempty"`
	// RepairBudgetMaxAttempts mirrors Status.CIRepair.MaxAttempts, the lane
	// budget the operator handed this run. Nil means the run was never handed a
	// repair context, so no budget is recorded on it.
	RepairBudgetMaxAttempts *int64 `json:"repairBudgetMaxAttempts,omitempty"`
	// ReportSettlement is one of the SourceAttemptReport* values.
	ReportSettlement string `json:"reportSettlement"`
}

// ControlView projects the live soft-stop control request and its
// acknowledgement — the read-only follow-up surface for the operator console's
// guarded soft-stop: after an uncertain action result the operator reloads the
// run and the request's state is visible here. A nil block means no live
// request is recorded — no annotation carrying one, and no settled annotation —
// never "not reported": the read answered. A present block names a recorded
// request in one of three states: the controller projected it (RequestedAt
// carries its stamp, Acknowledged its acknowledgement), the annotation carries
// it and the controller has not stamped it yet (AwaitingProjection), or a
// torn-down incarnation voided it (Disarmed). The request's raw ID is a
// receipt and is never projected; the opaque lineage digest of the request
// the run carries is projected in ActionLineage.
type ControlView struct {
	// Acknowledged is true when the harness acknowledged this exact request.
	Acknowledged bool `json:"acknowledged"`
	// RequestedAt is when the controller stamped the request. Nil is absence,
	// never a zero.
	RequestedAt *metav1.Time `json:"requestedAt,omitempty"`
	// AwaitingProjection is true when the soft-stop annotation carries a
	// request the controller has not stamped yet: the request is recorded,
	// not absent. The flag carries no request identity.
	AwaitingProjection bool `json:"awaitingProjection"`
	// Disarmed is true when a torn-down incarnation voided the request the
	// annotation carries: the controller cleared its record and will not
	// stamp it while the disarm observation stands. It is neither pending
	// nor absent. The flag carries no request identity.
	Disarmed bool `json:"disarmed"`
}

// ActionLineage is the opaque lineage of the request each guarded action is
// currently bound to. Each value is a digest, never a request ID: the raw
// request identity and its receipt are never projected, but this digest is,
// so a confirmation can bind itself to the request it confirmed and a delayed
// duplicate of a superseded request cannot satisfy a newer one.
type ActionLineage struct {
	// Retry is the lineage of the run's current retry request.
	Retry string `json:"retry"`
	// SoftStop is the lineage of the run's current soft-stop request.
	SoftStop string `json:"softStop"`
	// RetryByID is the ID-only lineage of the run's current retry request.
	RetryByID string `json:"retryById"`
	// SoftStopByID is the ID-only lineage of the run's current soft-stop request.
	SoftStopByID string `json:"softStopById"`
}

// AdmissionHealth projects admission evidence and the phase/reservation
// disagreement wedge: a run with an AdmittedAt stamp whose phase has fallen
// back to Pending. The state is flagged, never silently zeroed.
type AdmissionHealth struct {
	AdmittedAt   *metav1.Time `json:"admittedAt,omitempty"`
	Disagreement bool         `json:"disagreement"`
	Note         string       `json:"note,omitempty"`
}

// ReapHealth projects retention state for the run's current phase: the reap
// marker that phase's reaper reads (by annotation name) and the stamp it parses
// — nil when that annotation is absent or unreadable, in which case the
// controller starts a fresh window rather than measuring from any marker — the
// retention outcome the marker names, whether the phase is one the reaper
// manages (Done, AlreadyDone, Failed, NeedsHuman; review-parked terminal phases
// are exempt), the retention window that phase carries and when it expires, and
// the per-run reasons the run cannot be reaped yet. Markers left from an earlier
// terminal outcome never drive this clock; they appear in the timeline.
type ReapHealth struct {
	MarkerAnnotation string       `json:"markerAnnotation,omitempty"`
	MarkerAt         *metav1.Time `json:"markerAt,omitempty"`
	Reason           string       `json:"reason,omitempty"`
	EligibleByPhase  bool         `json:"eligibleByPhase"`
	// RetentionWindowSeconds is the retention window (the phase TTL) the reaper
	// measures from the marker for this run's phase, taken from the windows the
	// wiring configures. Nil when the phase carries no window, because then
	// nothing about retention expires.
	RetentionWindowSeconds *int64 `json:"retentionWindowSeconds,omitempty"`
	// RetentionExpiresAt is MarkerAt plus the window: the instant the window
	// stops holding the run. Nil while no marker has been stamped, because the
	// window only starts at the first eligible observation.
	RetentionExpiresAt *metav1.Time `json:"retentionExpiresAt,omitempty"`
	// AuditFloorGovernsPhase states whether this run's phase consumes a slot of
	// the per-repository audit floor (Failed and NeedsHuman only). The floor
	// itself compares other runs and is never derivable per run, so a run with no
	// listed hold in one of those phases may still be retained by it, while a
	// Done or AlreadyDone run never is and must not read as if it could be.
	AuditFloorGovernsPhase bool     `json:"auditFloorGovernsPhase,omitempty"`
	Holds                  []string `json:"holds,omitempty"`
}

// WorkspaceSafetyView projects the executor's workspace snapshot state and git
// identities. Only bounded, non-secret fields cross.
type WorkspaceSafetyView struct {
	State  string `json:"state,omitempty"`
	Branch string `json:"branch,omitempty"`
	Head   string `json:"head,omitempty"`
	// RemoteHead is the recorded remote head, projected because the operator's
	// safety gate reads it: a "pushed" state proves partial work is safely held
	// remotely only when it matches the run's own head and branch.
	RemoteHead string `json:"remoteHead,omitempty"`
}

// WorkspaceLossView projects the durable workspace-loss record: the run's
// workspace is no longer accessible, when that was observed, and the last
// remote head the run verified. Only bounded, non-secret fields cross.
type WorkspaceLossView struct {
	ObservedAt             *metav1.Time `json:"observedAt,omitempty"`
	LastVerifiedRemoteHead string       `json:"lastVerifiedRemoteHead,omitempty"`
}

// ConditionView is one allowlisted status condition. Only the condition types
// in conditionAllowlist are projected, and only their type, status, and
// timestamp: a condition's reason is free text written along reconcile paths
// and is never projected.
type ConditionView struct {
	Type       string       `json:"type"`
	Status     string       `json:"status"`
	ObservedAt *metav1.Time `json:"observedAt,omitempty"`
}

// TimelineView is one bounded entry in the run's status-derived event timeline.
// Every entry carries its own source of truth: At is the instant the recording
// authority stamped, Source is the run-object field path that holds it, and
// Authority names who wrote that field. Entries derive only from structured
// status the operator or the run's coordinator recorded on this object — never
// from logs, transcripts, or the read model's own guesses — and
// RunDetail.TimelineObservedAt states when this projection read them.
type TimelineView struct {
	At     *metav1.Time `json:"at,omitempty"`
	Label  string       `json:"label"`
	Detail string       `json:"detail,omitempty"`
	Source string       `json:"source"`
	// Authority is one of the TimelineAuthority* values.
	Authority string `json:"authority"`
}

// RunSummaryList is the paginated GET runs response payload.
type RunSummaryList struct {
	Items      []RunSummary `json:"items"`
	Pagination Pagination   `json:"pagination"`
}

// LaneHealthList is the GET lanes response payload.
type LaneHealthList struct {
	Items      []LaneHealth `json:"items"`
	Pagination Pagination   `json:"pagination"`
}

// SourceHealthList is the source-health response payload.
type SourceHealthList struct {
	Items      []SourceHealth `json:"items"`
	Pagination Pagination     `json:"pagination"`
}
