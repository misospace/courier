// Package bootstrap creates and updates explicitly deployment-managed
// LaneProfile objects after the manager is running, so installers never apply
// LaneProfile CRs beside the Helm release (the CRD may not be established
// yet). Parsing and transport are kept separate from reconciliation. Removal
// from config intentionally leaves the previously managed CR in place
// (conservative MVP, because active runs reference lanes). The package has no
// Dispatch or source dependency.
package bootstrap

import (
	"context"
	"fmt"
	"os"
	"strings"
	"unicode/utf8"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/harness"
	utilvalidation "k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/yaml"
)

// The bounds of the declared repair policy, mirroring the CRD's own bounds
// (api/v1alpha1.CIRepairPolicy). The bootstrap config is validated against
// the same numbers so a managed LaneProfile never drifts from the schema.
const (
	// maxCIRepairAttempts is the largest repair budget one lane may grant.
	maxCIRepairAttempts = 5
	// minCIRepairObservationWindowSeconds is the shortest park window.
	minCIRepairObservationWindowSeconds = 60
	// maxCIRepairObservationWindowSeconds is the longest park window.
	maxCIRepairObservationWindowSeconds = 21600
	// defaultCIRepairObservationWindowSeconds mirrors the CRD default.
	defaultCIRepairObservationWindowSeconds = 1800
	// maxLaneSkills is the largest skill selection one lane may name,
	// mirroring the CRD's own MaxItems on spec.skills.
	maxLaneSkills = 16
	// maxEscalationTarget is the longest escalation target one lane may
	// name, mirroring the CRD's own MaxLength on spec.escalation.target,
	// which counts Unicode code points.
	maxEscalationTarget = 253
	// Capacity-parking bounds mirror the CRD's own capacityParking fields.
	minCapacityParkSeconds      = 60
	maxCapacityParkSeconds      = 604800
	defaultCapacityParkSeconds  = 3600
	minCapacityWakeAttempts     = 1
	maxCapacityWakeAttempts     = 10
	defaultCapacityWakeAttempts = 3
	minCapacityProbeSeconds     = 5
	maxCapacityProbeSeconds     = 3600
	defaultCapacityProbeSeconds = 60
)

// Profile is the bootstrap-config form of a deployment-managed LaneProfile.
type Profile struct {
	Name         string            `json:"name"`
	RuntimeImage string            `json:"runtimeImage,omitempty"`
	Concurrency  int               `json:"concurrency,omitempty"`
	Roles        map[string]string `json:"roles"`
	// Transport declares the model wire format this lane speaks (#716):
	// openai (the default when empty) or anthropic. Parsed and fail-closed
	// in Parse; the reconciled spec carries the validated value.
	Transport string `json:"transport,omitempty"`
	Framing   string `json:"framing,omitempty"`
	// CapacityGroup names the shared execution-capacity pool this lane
	// draws from (#327); empty means the lane is its own capacity identity.
	CapacityGroup string `json:"capacityGroup,omitempty"`
	// CapacityParking opts this lane into resumable capacity parking (#934);
	// nil leaves the existing capacity-recovery path unchanged.
	CapacityParking *courierv1alpha1.CapacityParkingPolicy `json:"capacityParking,omitempty"`
	// Context declares the per-role context budgets for this lane (#243,
	// #295); nil means no declared budget. Same bounds as the CRD field it
	// mirrors; resolution stays in internal/harness.
	Context *courierv1alpha1.ContextPolicy `json:"context,omitempty"`
	// Reasoning declares the reasoning-effort policy for this lane (#1213):
	// the lane-wide default effort and the per-role overrides. Nil means the
	// lane declares no effort and every request is exactly as it is today.
	// Same bounds as the CRD field it mirrors; resolution stays in
	// internal/harness and translation stays in the transports.
	Reasoning *courierv1alpha1.ReasoningPolicy `json:"reasoning,omitempty"`
	// Budget declares the coordination budgets for this lane (#901): the
	// total tool-call bound and wall-clock bound the harness enforces; nil
	// means no declared budget. Same bounds as the CRD field it mirrors;
	// enforcement stays in internal/harness.
	Budget *courierv1alpha1.BudgetPolicy `json:"budget,omitempty"`
	// Resources sizes the pods Courier creates using Courier's narrowed
	// requests/limits vocabulary; empty means the lane gets the built-in default.
	Resources courierv1alpha1.PodResources `json:"resources,omitempty"`
	// CIRepair declares the lane's mechanical-CI repair policy (#494); nil
	// means the lane repairs nothing and every run on it behaves exactly as
	// it does without a policy. Same bounds as the CRD field it mirrors.
	CIRepair *courierv1alpha1.CIRepairPolicy `json:"ciRepair,omitempty"`
	// Escalation declares the lane's escalation target (#930); nil means the
	// lane grants no escalation and a run that declares the escalated outcome
	// parks as a human decision exactly as it does today. Same bounds as the
	// CRD field it mirrors.
	Escalation *courierv1alpha1.EscalationPolicy `json:"escalation,omitempty"`
	// Skills names the deployment-approved skill bundles native runs on this
	// lane load (#658). Same bounds and shadowing rule as the CRD field it
	// mirrors: approved logical names only, resolved against the
	// deployment's skill registry at admission and pinned per run; a
	// registered bundle shadows a repository-local skill sharing its name.
	Skills []string `json:"skills,omitempty"`
	// Suspended declares whether the bootstrap reconciler manages the lane's
	// suspend annotation (#987). nil means "not declared": the reconciler
	// leaves the annotation to operators. true/false explicitly manage the
	// annotation: true sets it to "true", false removes it.
	Suspended *bool `json:"suspended,omitempty"`
}

// Parse reads a bootstrap config document: a top-level profiles list of
// Profile entries. Unknown fields are rejected. Names are trimmed and must be
// valid DNS-1123 labels. RuntimeImage and role names/values are stored
// trimmed. Framing is free-text prompt content and is not trimmed. A missing
// or zero concurrency is coerced to 1; negative concurrency is rejected. A
// declared context policy is validated against the CRD bounds, with the
// CRD's compactAtPercent default mirrored at the policy level. Skill names
// are trimmed, must be valid DNS-1123 labels, must be unique after trimming,
// and are capped at the CRD's own MaxItems; an empty selection is stored as
// nil so the desired spec stays equal to a lane that declares no skills.
func Parse(data []byte) ([]Profile, error) {
	var document struct {
		Profiles []Profile `json:"profiles"`
	}
	if err := yaml.UnmarshalStrict(data, &document); err != nil {
		return nil, fmt.Errorf("parse bootstrap config: %w", err)
	}
	profiles := make([]Profile, 0, len(document.Profiles))
	seen := make(map[string]int, len(document.Profiles))
	for i, profile := range document.Profiles {
		name := strings.TrimSpace(profile.Name)
		if name == "" {
			return nil, fmt.Errorf("bootstrap profile %d: name is required", i)
		}
		if labelErrs := utilvalidation.IsDNS1123Label(name); len(labelErrs) > 0 {
			return nil, fmt.Errorf("bootstrap profile %d: name %q must be a valid DNS-1123 label (lowercase alphanumeric or '-', starting and ending with an alphanumeric); got: %s", i, name, strings.Join(labelErrs, ", "))
		}
		if first, ok := seen[name]; ok {
			return nil, fmt.Errorf("bootstrap profile %d: duplicate name %q, first defined at profile %d", i, name, first)
		}
		seen[name] = i
		profile.Name = name
		if profile.Concurrency == 0 {
			profile.Concurrency = 1
		} else if profile.Concurrency < 0 {
			return nil, fmt.Errorf("bootstrap profile %q: concurrency must be at least 1, got %d", name, profile.Concurrency)
		}
		profile.RuntimeImage = strings.TrimSpace(profile.RuntimeImage)
		profile.CapacityGroup = strings.TrimSpace(profile.CapacityGroup)
		if len(profile.CapacityGroup) > 253 {
			return nil, fmt.Errorf("bootstrap profile %q: capacityGroup must be at most 253 characters", name)
		}
		if len(profile.Roles) == 0 {
			return nil, fmt.Errorf("bootstrap profile %q: roles must contain at least one entry", name)
		}
		roles := make(map[string]string, len(profile.Roles))
		for role, model := range profile.Roles {
			trimmedRole := strings.TrimSpace(role)
			trimmedModel := strings.TrimSpace(model)
			if trimmedRole == "" {
				return nil, fmt.Errorf("bootstrap profile %q: role name must not be empty", name)
			}
			if trimmedModel == "" {
				return nil, fmt.Errorf("bootstrap profile %q: model for role %q must not be empty", name, trimmedRole)
			}
			if _, ok := roles[trimmedRole]; ok {
				return nil, fmt.Errorf("bootstrap profile %q: duplicate role %q after trimming whitespace", name, trimmedRole)
			}
			roles[trimmedRole] = trimmedModel
		}
		profile.Roles = roles
		// The declared transport is validated here, at the same fail-closed
		// boundary as every other profile field: an unknown wire format is
		// bootstrap configuration error, never a run-time fallback (#716).
		// The empty value is stored as declared — it means the default
		// OpenAI-compatible transport downstream, and mirroring a
		// normalized value here would churn every lane that omitted the
		// field against its server-stored spec.
		if strings.TrimSpace(profile.Transport) != "" {
			wire, err := harness.ParseWire(profile.Transport)
			if err != nil {
				return nil, fmt.Errorf("bootstrap profile %q: %w", name, err)
			}
			profile.Transport = wire
		}
		if profile.Context != nil {
			if err := normalizeContext(name, profile.Context); err != nil {
				return nil, err
			}
		}
		if profile.Reasoning != nil {
			if err := normalizeReasoning(name, profile.Reasoning); err != nil {
				return nil, err
			}
		}
		if profile.Budget != nil {
			if err := normalizeBudget(name, profile.Budget); err != nil {
				return nil, err
			}
		}
		if profile.CapacityParking != nil {
			if err := normalizeCapacityParking(name, profile.CapacityParking); err != nil {
				return nil, err
			}
		}
		if profile.CIRepair != nil {
			if err := normalizeCIRepair(name, profile.CIRepair); err != nil {
				return nil, err
			}
		}
		if profile.Escalation != nil {
			if err := normalizeEscalation(name, profile.Escalation); err != nil {
				return nil, err
			}
		}
		if len(profile.Skills) > maxLaneSkills {
			return nil, fmt.Errorf("bootstrap profile %q: skills must contain at most %d entries", name, maxLaneSkills)
		}
		var skills []string
		seenSkills := make(map[string]bool, len(profile.Skills))
		for _, skill := range profile.Skills {
			trimmed := strings.TrimSpace(skill)
			if trimmed == "" {
				return nil, fmt.Errorf("bootstrap profile %q: skill name must not be empty", name)
			}
			if labelErrs := utilvalidation.IsDNS1123Label(trimmed); len(labelErrs) > 0 {
				return nil, fmt.Errorf("bootstrap profile %q: skill name %q must be a valid DNS-1123 label (lowercase alphanumeric or '-', starting and ending with an alphanumeric); got: %s", name, trimmed, strings.Join(labelErrs, ", "))
			}
			if seenSkills[trimmed] {
				return nil, fmt.Errorf("bootstrap profile %q: duplicate skill %q after trimming whitespace", name, trimmed)
			}
			seenSkills[trimmed] = true
			skills = append(skills, trimmed)
		}
		// Nil when nothing was selected: a lane that omits skills and a lane
		// that declares an empty list are the same lane, and the desired spec
		// must stay equal to the server-decoded nil so the reconciler does
		// not rewrite an unchanged LaneProfile every pass.
		profile.Skills = skills
		profiles = append(profiles, profile)
	}
	return profiles, nil
}

// normalizeEscalation validates the declared escalation target against the
// same bounds the CRD enforces (#930). The target must name something, and
// it must be canonical: the target is an opaque identity the source resolves,
// so a target padded with whitespace is rejected rather than trimmed — the
// CRD's own pattern rejects the same shape at admission, and trimming a typo
// here would silently route work to a different destination. The bound
// counts Unicode code points, like the CRD's own MaxLength, so a multibyte
// target is never rejected for its byte length.
func normalizeEscalation(name string, policy *courierv1alpha1.EscalationPolicy) error {
	if policy.Target != strings.TrimSpace(policy.Target) {
		return fmt.Errorf("bootstrap profile %q: escalation.target must not begin or end with whitespace", name)
	}
	if policy.Target == "" {
		return fmt.Errorf("bootstrap profile %q: escalation.target must not be empty", name)
	}
	if utf8.RuneCountInString(policy.Target) > maxEscalationTarget {
		return fmt.Errorf("bootstrap profile %q: escalation.target must be at most %d characters", name, maxEscalationTarget)
	}
	return nil
}

// normalizeCapacityParking validates the lane's opt-in capacity-parking
// policy against the same bounds the CRD enforces and mirrors its defaults.
func normalizeCapacityParking(name string, policy *courierv1alpha1.CapacityParkingPolicy) error {
	if policy.MaxParkSeconds == 0 {
		policy.MaxParkSeconds = defaultCapacityParkSeconds
	} else if policy.MaxParkSeconds < minCapacityParkSeconds || policy.MaxParkSeconds > maxCapacityParkSeconds {
		return fmt.Errorf("bootstrap profile %q: capacityParking.maxParkSeconds %d outside [%d,%d]", name, policy.MaxParkSeconds, minCapacityParkSeconds, maxCapacityParkSeconds)
	}
	if policy.MaxWakeAttempts == 0 {
		policy.MaxWakeAttempts = defaultCapacityWakeAttempts
	} else if policy.MaxWakeAttempts < minCapacityWakeAttempts || policy.MaxWakeAttempts > maxCapacityWakeAttempts {
		return fmt.Errorf("bootstrap profile %q: capacityParking.maxWakeAttempts %d outside [%d,%d]", name, policy.MaxWakeAttempts, minCapacityWakeAttempts, maxCapacityWakeAttempts)
	}
	if policy.ProbeIntervalSeconds == 0 {
		policy.ProbeIntervalSeconds = defaultCapacityProbeSeconds
	} else if policy.ProbeIntervalSeconds < minCapacityProbeSeconds || policy.ProbeIntervalSeconds > maxCapacityProbeSeconds {
		return fmt.Errorf("bootstrap profile %q: capacityParking.probeIntervalSeconds %d outside [%d,%d]", name, policy.ProbeIntervalSeconds, minCapacityProbeSeconds, maxCapacityProbeSeconds)
	}
	return nil
}

// normalizeCIRepair validates the declared repair policy against the same
// bounds the CRD enforces, and mirrors the CRD defaults so the desired spec
// matches the server-defaulted spec and the bootstrap reconciler does not
// rewrite an unchanged LaneProfile on every pass.
//
// A policy that names no mechanical check, or grants no attempt, disables the
// repair loop; it is accepted rather than rejected, because a disabled policy
// is a legitimate declaration.
func normalizeCIRepair(name string, policy *courierv1alpha1.CIRepairPolicy) error {
	if policy.MaxAttempts < 0 || policy.MaxAttempts > maxCIRepairAttempts {
		return fmt.Errorf("bootstrap profile %q: ciRepair.maxAttempts %d outside [0,%d]", name, policy.MaxAttempts, maxCIRepairAttempts)
	}
	if policy.ObservationWindowSeconds == 0 {
		policy.ObservationWindowSeconds = defaultCIRepairObservationWindowSeconds
	} else if policy.ObservationWindowSeconds < minCIRepairObservationWindowSeconds || policy.ObservationWindowSeconds > maxCIRepairObservationWindowSeconds {
		return fmt.Errorf("bootstrap profile %q: ciRepair.observationWindowSeconds %d outside [%d,%d]", name, policy.ObservationWindowSeconds, minCIRepairObservationWindowSeconds, maxCIRepairObservationWindowSeconds)
	}
	// Names are kept exactly as declared, never trimmed: the controller
	// matches configured names exactly and case-sensitively, so a padded
	// declaration must stay its own exact name on a managed lane too,
	// failing closed instead of silently widening to another check.
	checks := make([]string, 0, len(policy.MechanicalChecks))
	for _, check := range policy.MechanicalChecks {
		if check == "" {
			return fmt.Errorf("bootstrap profile %q: ciRepair.mechanicalChecks must not contain an empty name", name)
		}
		checks = append(checks, check)
	}
	policy.MechanicalChecks = checks
	return nil
}

// normalizeContext validates a declared context policy against the same
// bounds the CRD enforces and mirrors the CRD default for the policy-level
// compactAtPercent, so the desired spec matches the server-defaulted spec and
// the bootstrap reconciler does not rewrite an unchanged LaneProfile every
// pass. Per-role compactAtPercent keeps zero as "inherit the lane policy";
// defaulting it there would prevent inheriting a different lane fraction.
func normalizeContext(name string, policy *courierv1alpha1.ContextPolicy) error {
	if policy.CompactAtPercent == 0 {
		policy.CompactAtPercent = harness.DefaultCompactAtPercent
	} else if policy.CompactAtPercent < harness.MinCompactAtPercent || policy.CompactAtPercent > harness.MaxCompactAtPercent {
		return fmt.Errorf("bootstrap profile %q: context.compactAtPercent %d is outside [%d,%d]", name, policy.CompactAtPercent, harness.MinCompactAtPercent, harness.MaxCompactAtPercent)
	}
	if policy.OutputReservation < 0 {
		return fmt.Errorf("bootstrap profile %q: context.outputReservation must not be negative, got %d", name, policy.OutputReservation)
	}
	if len(policy.Roles) == 0 {
		return nil
	}
	roles := make(map[string]courierv1alpha1.ContextBudget, len(policy.Roles))
	for role, budget := range policy.Roles {
		trimmedRole := strings.TrimSpace(role)
		if trimmedRole == "" {
			return fmt.Errorf("bootstrap profile %q: context role name must not be empty", name)
		}
		if _, ok := roles[trimmedRole]; ok {
			return fmt.Errorf("bootstrap profile %q: duplicate context role %q after trimming whitespace", name, trimmedRole)
		}
		if budget.MaxInputTokens < 0 {
			return fmt.Errorf("bootstrap profile %q: context role %q maxInputTokens must not be negative, got %d", name, trimmedRole, budget.MaxInputTokens)
		}
		if budget.CompactAtPercent != 0 && (budget.CompactAtPercent < harness.MinCompactAtPercent || budget.CompactAtPercent > harness.MaxCompactAtPercent) {
			return fmt.Errorf("bootstrap profile %q: context role %q compactAtPercent %d is outside [%d,%d]", name, trimmedRole, budget.CompactAtPercent, harness.MinCompactAtPercent, harness.MaxCompactAtPercent)
		}
		if budget.OutputReservation < 0 {
			return fmt.Errorf("bootstrap profile %q: context role %q outputReservation must not be negative, got %d", name, trimmedRole, budget.OutputReservation)
		}
		roles[trimmedRole] = budget
	}
	policy.Roles = roles
	return nil
}

// normalizeReasoning validates a declared reasoning-effort policy against
// the same bounds the CRD enforces (#1213): the effort vocabulary is the
// CRD's own enum, and role names are trimmed and must be non-empty and
// unique after trimming, exactly like the context policy's roles. A present
// role value must name a vocabulary level — the CRD's enum rejects an empty
// or padded value at admission, so bootstrap rejects it here rather than
// letting the managed lane fail late at apply time. The lane default may be
// absent: it is indistinguishable from an omitted field, and omission is a
// declaration of no default.
func normalizeReasoning(name string, policy *courierv1alpha1.ReasoningPolicy) error {
	if policy.Effort != "" {
		if _, err := harness.ParseReasoningEffort(string(policy.Effort)); err != nil {
			return fmt.Errorf("bootstrap profile %q: reasoning.effort: %w", name, err)
		}
	}
	if len(policy.Roles) == 0 {
		return nil
	}
	roles := make(map[string]courierv1alpha1.ReasoningEffort, len(policy.Roles))
	for role, effort := range policy.Roles {
		trimmedRole := strings.TrimSpace(role)
		if trimmedRole == "" {
			return fmt.Errorf("bootstrap profile %q: reasoning role name must not be empty", name)
		}
		if _, ok := roles[trimmedRole]; ok {
			return fmt.Errorf("bootstrap profile %q: duplicate reasoning role %q after trimming whitespace", name, trimmedRole)
		}
		if _, err := harness.ParseReasoningEffort(string(effort)); err != nil {
			return fmt.Errorf("bootstrap profile %q: reasoning role %q: %w", name, trimmedRole, err)
		}
		roles[trimmedRole] = effort
	}
	policy.Roles = roles
	return nil
}

// normalizeBudget validates a declared coordination budget (#901) against
// the same bounds the CRD enforces: each axis is either absent (zero: that
// axis enforces nothing) or within the CRD's minimum and cap; a negative or
// oversized bound is configuration error. Oversized means a lane whose
// declared wall clock the harness duration conversion could not represent,
// which the API server would refuse at admission — rejecting it at parse
// keeps the managed spec from churning against a spec the server will not
// accept. A policy with no bound on either axis is accepted — it enforces
// nothing, exactly like an absent policy, and an all-zero declaration must
// not churn against the server-decoded nil differently than it reads.
func normalizeBudget(name string, policy *courierv1alpha1.BudgetPolicy) error {
	if policy.MaxToolCalls < 0 {
		return fmt.Errorf("bootstrap profile %q: budget.maxToolCalls must not be negative, got %d", name, policy.MaxToolCalls)
	}
	if policy.MaxToolCalls > courierv1alpha1.BudgetPolicyMaxToolCalls {
		return fmt.Errorf("bootstrap profile %q: budget.maxToolCalls must not exceed %d, got %d", name, courierv1alpha1.BudgetPolicyMaxToolCalls, policy.MaxToolCalls)
	}
	if policy.WallClockSeconds < 0 {
		return fmt.Errorf("bootstrap profile %q: budget.wallClockSeconds must not be negative, got %d", name, policy.WallClockSeconds)
	}
	if policy.WallClockSeconds > courierv1alpha1.BudgetPolicyMaxWallClockSeconds {
		return fmt.Errorf("bootstrap profile %q: budget.wallClockSeconds must not exceed %d, got %d", name, courierv1alpha1.BudgetPolicyMaxWallClockSeconds, policy.WallClockSeconds)
	}
	return nil
}

// Provider is the source-neutral seam for reading the desired set of
// deployment-managed profiles.
type Provider interface {
	Profiles(ctx context.Context) ([]Profile, error)
}

// FileProvider reads and re-parses a YAML file on every call, so a rotated
// ConfigMap file is picked up on the next pass.
type FileProvider struct {
	Path string
}

// Profiles re-reads the file and parses it.
func (p *FileProvider) Profiles(ctx context.Context) ([]Profile, error) {
	data, err := os.ReadFile(p.Path)
	if err != nil {
		return nil, fmt.Errorf("read bootstrap config %s: %w", p.Path, err)
	}
	profiles, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("bootstrap config %s: %w", p.Path, err)
	}
	return profiles, nil
}

// LoadFile reads and parses the config file once; used for startup fail-fast
// validation.
func LoadFile(path string) ([]Profile, error) {
	return (&FileProvider{Path: path}).Profiles(context.Background())
}
