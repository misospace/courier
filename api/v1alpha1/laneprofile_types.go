package v1alpha1

import (
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// SuspendAnnotation suspends a lane when set to "true" on its LaneProfile: the
// lane's source runner takes no new work and its Pending runs wait, while runs
// already admitted finish normally. It is an annotation so an operator can
// toggle it with kubectl without contending with the manifest's owner.
const SuspendAnnotation = "courier.misospace.dev/suspend"

// PodResources is Courier's pod-sizing vocabulary, a deliberate subset of
// corev1.ResourceRequirements. The CRD cannot express resource.claims because
// no Courier renderer sets pod.spec.resourceClaims, so a claim a lane could
// write would either be silently ignored (a claims-only lane reads as
// unconfigured and gets the default) or fail at pod admission; making it
// inexpressible means the CRD itself documents what Courier honours. Every
// key under requests and limits is honoured, subject only to the CPU and
// memory request floor described on the fields: extended-resource keys such
// as nvidia.com/gpu pass through to the pod and use normal Kubernetes
// scheduling and quota semantics, where Kubernetes defaults an extended
// resource's request to its limit: a key set in limits alone is valid and
// takes that request, a key set in both maps must carry equal quantities,
// and a key set in requests alone makes every pod on the lane invalid at
// admission.
type PodResources struct {
	// Requests are the resources each pod on this lane requests. CPU and
	// memory requests are floored to the built-in default wherever absent or
	// non-positive (see EffectivePodResources); other keys are used as
	// written.
	// +optional
	Requests corev1.ResourceList `json:"requests,omitempty"`
	// Limits are the resources each pod on this lane is limited to, exactly
	// as written. Omitting limits is a documented operator choice.
	// +optional
	Limits corev1.ResourceList `json:"limits,omitempty"`
}

// LaneProfileSpec defines a reusable model ensemble and its runtime framing.
// It is the seam that keeps Courier model-agnostic: roles may name cloud or
// local models in any mix, and nothing about a lane is baked into the core.
// When a field is added or removed here, mirror it in bootstrap.Profile
// (internal/bootstrap/config.go), which carries the portable spec for
// manager-bootstrapped profiles.
type LaneProfileSpec struct {
	// RuntimeImage selects the coordinator runtime and repository toolchain for
	// runs on this lane. Empty uses the deployment's default coordinator image;
	// a lane may select any compatible image without changing Courier core.
	// +optional
	RuntimeImage string `json:"runtimeImage,omitempty"`

	// Concurrency is the maximum number of Running CoderRuns admitted on this
	// lane. A local lane is typically 1; a cloud lane can be much higher.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	Concurrency int `json:"concurrency"`

	// Roles maps a coordinator role (coordinator, coder, reviewer, ...) to a
	// model identifier understood by the configured model gateway.
	Roles map[string]string `json:"roles"`

	// Transport declares the model wire format the lane's sessions speak
	// (#716): `openai` (the LiteLLM/OpenAI-compatible surface, the default
	// when empty) or `anthropic` (the native Anthropic Messages surface).
	// The choice is explicit and lane-level — never inferred from a model
	// name — and the control binary fails closed on an unknown value.
	// +optional
	// +kubebuilder:validation:Enum=openai;anthropic
	Transport string `json:"transport,omitempty"`

	// Reasoning declares the reasoning-effort levels the lane's model
	// requests carry (#1213): a lane-wide default effort with optional
	// per-role overrides, so two roles can run different effort levels
	// against the same model and endpoint. It is a request parameter the
	// lane's transport renders in its own wire format — never a bound on
	// model behavior — and a transport that cannot express a declared level
	// reports it as unsupported rather than dropping or downgrading it. An
	// absent policy leaves every request exactly as it is today. Like the
	// other policies here, this carries declarations only; internal/harness
	// resolves them per role and each transport translates them.
	// +optional
	Reasoning *ReasoningPolicy `json:"reasoning,omitempty"`

	// Framing is free-text lane context injected into the coordinator prompt:
	// hardware reality, parallelism guidance, whether a load tool is available.
	// +optional
	Framing string `json:"framing,omitempty"`

	// CapacityGroup names the opaque execution-capacity pool this lane draws
	// from — a shared provider deployment, credential pool, or piece of local
	// hardware. It is intentionally a bare name: Courier core never learns
	// what the pool is. Lanes that share a group share its capacity cooldown;
	// a lane with no group is its own capacity identity. Empty uses the lane
	// name.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	CapacityGroup string `json:"capacityGroup,omitempty"`

	// CapacityParking opts native runs on this lane into resumable capacity
	// parking (#934): on confirmed provider-capacity exhaustion, an eligible
	// checkpoint and drained writers are parked outside lane capacity and
	// resumed after the capacity cooldown, with bounded probes and wake
	// attempts. Nil leaves every run on its existing terminal capacity-recovery
	// path, unchanged.
	// +optional
	CapacityParking *CapacityParkingPolicy `json:"capacityParking,omitempty"`

	// Context declares the per-role context budgets the harness enforces on
	// runs in this lane (#243, #295). An absent Context leaves the harness
	// owning no budget and the executor's default compaction standing. The
	// declared values are resolved at run time against the gateway-verified
	// model input limits by internal/harness; the API carries declarations
	// only and resolves nothing.
	// +optional
	Context *ContextPolicy `json:"context,omitempty"`

	// Budget declares the coordination budgets the harness enforces on runs
	// in this lane (#901): a total tool-call bound across the coordinator
	// and every delegate session, and a wall-clock bound on the coordinator
	// loop. An absent Budget enforces nothing: a spinning coordinator can
	// consume tool calls and wall-clock time unbounded, stalling its lane.
	// Like Context, this carries declarations only; internal/harness counts,
	// checks, and enforces them. Enforcement is per incarnation at step
	// boundaries: a relaunch starts a fresh clock, exactly like a fresh
	// context budget.
	// +optional
	Budget *BudgetPolicy `json:"budget,omitempty"`

	// Resources sizes the lane-sized pods Courier creates for runs on this
	// lane — the coordinator and the secure topology's control, worker, and
	// broker pods — using Courier's narrowed pod-sizing vocabulary: claims
	// are not expressible. Limits are used exactly as written and may be
	// omitted; requests keep what the lane sets, but CPU and memory requests
	// are floored to the built-in default wherever they are absent or
	// non-positive, so no lane is BestEffort. A lane that configures nothing
	// gets the default whole (see DefaultPodResources). Extended-resource
	// keys such as nvidia.com/gpu pass through to the pod under normal
	// Kubernetes scheduling and quota semantics: a key set in limits alone
	// is valid and takes its request from that limit, a key set in both
	// maps must carry equal quantities, and a key set in requests alone
	// makes every pod on the lane invalid at admission. Preflight probe
	// pods are the deliberate exception: they carry a small fixed sizing
	// (ProbePodResources) that does not follow the lane.
	// +optional
	Resources PodResources `json:"resources,omitempty"`

	// CIRepair declares the lane's mechanical-CI repair policy (#475, #494).
	// An absent policy — or a policy that names no mechanical check — leaves
	// the CI park-and-resume loop disabled, and a run on the lane behaves
	// exactly as it does without one.
	// +optional
	CIRepair *CIRepairPolicy `json:"ciRepair,omitempty"`

	// Escalation declares where a run on this lane may escalate an
	// unresolved design question (#930). An absent policy means the lane
	// grants no escalation: a run that declares the escalated outcome parks
	// as a human decision exactly as it does today, and no escalation is
	// ever routed anywhere.
	// +optional
	Escalation *EscalationPolicy `json:"escalation,omitempty"`

	// Skills names the deployment-approved skill bundles native runs on this
	// lane load (#658). Names resolve against the deployment's skill registry
	// at admission and the resolved identities are pinned per run, so a later
	// lane or registry edit never silently alters a live run. Names are
	// approved logical names only — never URLs or paths supplied by work
	// input — and must be valid DNS-1123 labels matching the registry's
	// naming. When a registered bundle and a repository-local skill share a
	// name, the registered bundle wins: deployment-owned configuration
	// shadows repository-local content deterministically (#656).
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:items:MaxLength=63
	Skills []string `json:"skills,omitempty"`
}

// CapacityParkingPolicy is a lane's opt-in resumable capacity-parking policy
// (#934). It carries declarations only: the operator owns the park record,
// provider-scoped cooldown/probe with jitter, admission checks, and bounded
// fallback to the existing capacity-recovery handoff. Zero fields take the
// documented defaults.
type CapacityParkingPolicy struct {
	// MaxParkSeconds bounds how long one park may wait before falling back to
	// the existing capacity-recovery handoff. Omitted uses the default (3600).
	// +kubebuilder:default=3600
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=604800
	// +optional
	MaxParkSeconds int `json:"maxParkSeconds,omitempty"`

	// MaxWakeAttempts bounds how many times one park may relaunch the run
	// before falling back to the existing capacity-recovery handoff. Omitted
	// uses the default (3).
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10
	// +optional
	MaxWakeAttempts int `json:"maxWakeAttempts,omitempty"`

	// ProbeIntervalSeconds is the base cadence for bounded provider-scoped
	// waiting probes while the capacity cooldown is active. Omitted uses the
	// default (60). A deterministic per-run jitter is added to each probe.
	// +kubebuilder:default=60
	// +kubebuilder:validation:Minimum=5
	// +kubebuilder:validation:Maximum=3600
	// +optional
	ProbeIntervalSeconds int `json:"probeIntervalSeconds,omitempty"`
}

// ReasoningEffort is one declared reasoning-effort level: Courier's
// provider-neutral effort vocabulary (#1213). The named type carries the
// vocabulary's enum on every schema it appears in — the lane default and
// every per-role override — so an admission-time-rejected value can never
// reach a transport. Each transport renders a declared level in its own wire
// format; a transport that cannot express a level reports it as unsupported
// rather than dropping or downgrading it.
// +kubebuilder:validation:Enum=minimal;low;medium;high
type ReasoningEffort string

// The reasoning-effort vocabulary the enum above names. The values are
// request parameters, never bounds on model behavior; keep them in sync with
// the marker.
const (
	ReasoningEffortMinimal ReasoningEffort = "minimal"
	ReasoningEffortLow     ReasoningEffort = "low"
	ReasoningEffortMedium  ReasoningEffort = "medium"
	ReasoningEffortHigh    ReasoningEffort = "high"
)

// ReasoningPolicy is a lane's declared reasoning-effort policy (#1213). It
// carries declarations only: internal/harness resolves them per role and
// each transport translates them onto its wire format. The zero value
// declares nothing, and a policy that declares no effort for a role leaves
// that role's requests exactly as they are today.
type ReasoningPolicy struct {
	// Effort is the lane-wide default reasoning effort every role's model
	// requests carry unless the role overrides it.
	// +optional
	Effort ReasoningEffort `json:"effort,omitempty"`

	// Roles maps a coordinator role name to its reasoning-effort override.
	// An override replaces the lane default for that role; a role the lane
	// does not name keeps the lane default.
	// +optional
	Roles map[string]ReasoningEffort `json:"roles,omitempty"`
}

// ContextPolicy is a lane's declared context budget for the harness (#243).
// It carries declared values only: internal/harness/budget.go resolves them
// against gateway-verified model input limits, and no resolution or trigger
// logic belongs here.
type ContextPolicy struct {
	// CompactAtPercent is the fraction of the effective input limit, as an
	// integer percent, at which step-boundary compaction fires for roles
	// that do not override it. The default mirrors the harness default and
	// is applied only when a Context policy is declared.
	// +kubebuilder:default=75
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=99
	// +optional
	CompactAtPercent int `json:"compactAtPercent,omitempty"`

	// OutputReservation reserves, for every role that does not override it,
	// the tokens the next turn's maximum output may take, so a prompt under
	// the effective limit cannot overrun at completion.
	// +kubebuilder:validation:Minimum=0
	// +optional
	OutputReservation int `json:"outputReservation,omitempty"`

	// Roles maps a coordinator role name to its declared ceiling and
	// overrides of the lane defaults. A zero-valued entry inherits
	// everything and declares nothing.
	// +optional
	Roles map[string]ContextBudget `json:"roles,omitempty"`
}

// ContextBudget is one role's declared context policy. A zero value declares
// nothing: unset fields inherit the lane policy, which is why
// CompactAtPercent carries no default here — a defaulted per-role percent
// could not inherit a different lane-wide fraction.
type ContextBudget struct {
	// MaxInputTokens declares the input ceiling for the role's bound model.
	// The effective limit is the minimum of this and the gateway-verified
	// limit: a lane can lower the limit, never raise it past what the
	// gateway advertises.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxInputTokens int `json:"maxInputTokens,omitempty"`

	// CompactAtPercent overrides the lane's compaction fraction for this
	// role. Unset inherits the lane policy.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=99
	// +optional
	CompactAtPercent int `json:"compactAtPercent,omitempty"`

	// OutputReservation overrides the lane's output reservation for this
	// role. Unset inherits the lane policy.
	// +kubebuilder:validation:Minimum=0
	// +optional
	OutputReservation int `json:"outputReservation,omitempty"`
}

// Coordination-budget maxima are the CRD bounds on the BudgetPolicy axes.
// The wall-clock cap keeps WallClockSeconds inside the harness's
// time.Duration conversion: seconds are multiplied by 1e9, so a declaration
// above math.MaxInt64/time.Second (about 9.2e9) would overflow to a zero or
// negative duration, fail the positive-declaration test, and silently
// enforce nothing. The tool-call cap keeps the per-axis warning arithmetic
// (count*100 against limit*80) exact. Both caps sit orders of magnitude
// below their overflow points at operationally meaningful bounds: no lane
// legitimately runs a day of wall clock or a million calls. The kubebuilder
// markers on BudgetPolicy carry the same values literally; keep them in sync.
const (
	BudgetPolicyMaxToolCalls        = 1000000
	BudgetPolicyMaxWallClockSeconds = 86400
)

// BudgetPolicy is a lane's declared coordination budget for the harness
// (#901). It carries declared bounds only: internal/harness counts every
// tool call the coordinator or a delegate session executes, checks the
// wall clock at each step boundary, and enforces a stop instruction with a
// bounded grace before ending the run with the budget_exhausted terminal
// result. A zero-valued field declares no bound for that axis; a
// zero-valued policy enforces nothing.
type BudgetPolicy struct {
	// MaxToolCalls bounds the total number of model tool calls a run
	// executes across the coordinator session and every delegate session.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1000000
	// +optional
	MaxToolCalls int `json:"maxToolCalls,omitempty"`

	// WallClockSeconds bounds the run's wall clock, measured from the start
	// of the coordinator session loop to the next step boundary.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=86400
	// +optional
	WallClockSeconds int `json:"wallClockSeconds,omitempty"`
}

// CIRepairPolicy is a lane's declared mechanical-CI repair policy (#475,
// #494). It carries declarations only: the operator resolves them against
// what it observes on a run's published head, and nothing here is derived
// from a model or a coordinator.
type CIRepairPolicy struct {
	// MechanicalChecks are the exact check names this lane repairs. Names
	// are matched exactly and case-sensitively, so the policy stays
	// auditable and can never widen to a check the lane did not name. An
	// empty list disables the repair loop entirely.
	// +optional
	MechanicalChecks []string `json:"mechanicalChecks,omitempty"`

	// MaxAttempts is the repair budget of a single run: how many repair
	// attempts one run may consume before it hands off. Zero leaves repair
	// disabled.
	// +kubebuilder:default=0
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=5
	// +optional
	MaxAttempts int `json:"maxAttempts,omitempty"`

	// ObservationWindowSeconds bounds how long a run may stay parked waiting
	// for CI. A run whose park window expires hands off instead of waiting
	// for a check that may never report.
	// +kubebuilder:default=1800
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=21600
	// +optional
	ObservationWindowSeconds int `json:"observationWindowSeconds,omitempty"`
}

// EscalationPolicy declares the escalation target a lane may hand an
// unresolved design question to (#930). It carries declarations only: the
// target is an opaque identity the source resolves (a queue lane, a claimant
// identity, or whatever the source's own escalation vocabulary names), and
// Courier core never interprets it.
//
// A lane without this policy grants no escalation: a run that declares the
// escalated outcome parks as a human decision exactly as it does today, and
// nothing is routed anywhere.
type EscalationPolicy struct {
	// Target names the escalation target the run's escalation is routed to.
	// It is an opaque identity the source resolves; Courier never infers a
	// lane, an agent, or a repository from it. A target that begins or ends
	// with whitespace — any character the runtime's trim would remove — is
	// rejected at admission, so an admitted identity is always preserved
	// verbatim and can never be trimmed into a different destination.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[^\t-\r \x{85}\p{Z}](?:[\s\S]*[^\t-\r \x{85}\p{Z}])?$`
	Target string `json:"target"`
}

// CapacityCooldown is a durable pause on new work for one execution-capacity
// identity, recorded when a run on this lane ends with a confirmed
// capacity-exhaustion diagnostic (#327). It bounds how fast exhausted
// capacity re-claims work; it is not a run-duration limit, and it never gates
// runs already admitted or unrelated capacity identities.
type CapacityCooldown struct {
	// CapacityID is the capacity identity this cooldown belongs to: the
	// lane's CapacityGroup, or the lane name when the group is empty.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	CapacityID string `json:"capacityID"`
	// Reason is the operator-written explanation of why the cooldown exists.
	// It never carries executor freeform text; the cooldown itself runs to
	// NextEligibleAt, the latest deadline across the contributing exhaustions,
	// each one its window end or its validated provider reset, whichever is
	// later (#866).
	// +kubebuilder:validation:MaxLength=256
	Reason string `json:"reason"`
	// ExhaustionCount is the number of distinct confirmed exhaustion events
	// whose per-run markers contribute a deadline that is still in the
	// future: each event's cooldown-window end, or its validated provider
	// reset when that is later (#866). The count is recomputed from retained
	// CoderRuns, avoiding an unbounded lane history.
	// +kubebuilder:validation:Minimum=1
	ExhaustionCount int `json:"exhaustionCount"`
	// LastExhaustedRun is the most recent run observed while folding the
	// active window. Per-run CoderRun status markers provide deduplication.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	LastExhaustedRun string `json:"lastExhaustedRun,omitempty"`
	// NextEligibleAt is when discovery and admission for this capacity
	// identity may resume: the maximum deadline across the contributing
	// exhaustions, each one a cooldown-window end or that event's validated
	// provider reset, whichever is later (#866). The window is the operator's
	// bounded retry floor; Courier never invents a provider reset, and only a
	// hint validated on the exhaustion handoff can extend past the floor.
	NextEligibleAt metav1.Time `json:"nextEligibleAt"`
}

// LaneProfileStatus is operator-written state about the lane itself.
type LaneProfileStatus struct {
	// CapacityCooldown, when set, pauses new work for its capacity identity
	// until NextEligibleAt (#327). Cooldowns for other capacity identities
	// never gate this lane.
	// +optional
	CapacityCooldown *CapacityCooldown `json:"capacityCooldown,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Concurrency",type=integer,JSONPath=`.spec.concurrency`
// +kubebuilder:printcolumn:name="Suspended",type=string,JSONPath=`.metadata.annotations.courier\.misospace\.dev/suspend`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// LaneProfile is a reusable model ensemble + framing referenced by CoderRuns.
type LaneProfile struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec LaneProfileSpec `json:"spec,omitempty"`
	// Status is operator-written lane state (capacity cooldown). It lives on
	// the status subresource so spec writers (Helm, bootstrap) never clobber
	// it.
	// +optional
	Status LaneProfileStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// LaneProfileList contains a list of LaneProfile.
type LaneProfileList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []LaneProfile `json:"items"`
}

func init() {
	SchemeBuilder.Register(&LaneProfile{}, &LaneProfileList{})
}

// Suspended reports whether the lane is suspended by SuspendAnnotation.
func (l *LaneProfile) Suspended() bool {
	return l != nil && strings.EqualFold(strings.TrimSpace(l.Annotations[SuspendAnnotation]), "true")
}

// CapacityIdentity is the opaque execution-capacity identity this lane draws
// from: its CapacityGroup when set, otherwise the lane's own name. Two lanes
// naming the same group are the same capacity for cooldown purposes.
func (l *LaneProfile) CapacityIdentity() string {
	if l == nil {
		return ""
	}
	if group := strings.TrimSpace(l.Spec.CapacityGroup); group != "" {
		return group
	}
	return l.Name
}

// CooldownActive reports whether the lane's capacity identity is inside its
// cooldown window at now. A cooldown for a different capacity identity never
// gates this lane, so an outage in one pool cannot strand unrelated capacity.
func (l *LaneProfile) CooldownActive(now time.Time) bool {
	if l == nil {
		return false
	}
	cooldown := l.Status.CapacityCooldown
	return cooldown.ActiveFor(l.CapacityIdentity(), now)
}

// CapacityCooldownActive reports whether any lane with the target lane's
// capacity identity has a live cooldown. Only identity and deadline are read;
// cooldown status need not be fanned out to every profile in a shared group.
func CapacityCooldownActive(target *LaneProfile, lanes []LaneProfile, now time.Time) (*CapacityCooldown, bool) {
	if target == nil {
		return nil, false
	}
	identity := target.CapacityIdentity()
	for i := range lanes {
		cooldown := lanes[i].Status.CapacityCooldown
		if cooldown.ActiveFor(identity, now) {
			return cooldown, true
		}
	}
	return nil, false
}

// ActiveFor reports whether this cooldown is live for the given capacity
// identity at now. An empty CapacityID matches nothing: a cooldown is always
// written with the identity it belongs to.
func (c *CapacityCooldown) ActiveFor(capacityID string, now time.Time) bool {
	return c != nil && c.CapacityID != "" && c.CapacityID == capacityID && c.NextEligibleAt.Time.After(now)
}
