package harness

import (
	"fmt"
	"strings"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// The reasoning-effort vocabulary a lane may declare (#1213), named by the
// CRD's own enum on api/v1alpha1.ReasoningEffort: Courier's provider-neutral
// set. The values are request parameters, never bounds on model behavior,
// and each transport renders a declared level in its own wire format; a
// transport that cannot express a level reports it as unsupported rather
// than dropping or downgrading it.
const (
	ReasoningEffortMinimal = string(courierv1alpha1.ReasoningEffortMinimal)
	ReasoningEffortLow     = string(courierv1alpha1.ReasoningEffortLow)
	ReasoningEffortMedium  = string(courierv1alpha1.ReasoningEffortMedium)
	ReasoningEffortHigh    = string(courierv1alpha1.ReasoningEffortHigh)
)

// ParseReasoningEffort validates one declared effort level against the
// vocabulary. An empty value is the absence of a declaration, not a level:
// the caller decides what absence means. An unknown value is an explicit
// error, never a silent drop or a downgrade to the nearest level.
func ParseReasoningEffort(declared string) (string, error) {
	switch declared {
	case ReasoningEffortMinimal, ReasoningEffortLow, ReasoningEffortMedium, ReasoningEffortHigh:
		return declared, nil
	default:
		return "", fmt.Errorf("harness: unknown reasoning effort %q (want %s)", declared,
			strings.Join([]string{ReasoningEffortMinimal, ReasoningEffortLow, ReasoningEffortMedium, ReasoningEffortHigh}, ", "))
	}
}

// ReasoningPolicy is the harness-side form of a lane's declared
// reasoning-effort policy (#1213): the lane-wide default effort with
// per-role overrides. Declared values only — resolution honors a role's
// override over the lane default — and an empty effort declares nothing.
type ReasoningPolicy struct {
	Effort string
	Roles  map[string]string
}

// ReasoningPolicyFromLane converts the LaneProfile CRD's declared reasoning
// policy into the harness policy (#1213). A nil CRD policy converts to the
// zero policy: the lane declares no effort and every request is unchanged.
// Conversion only, no validation: the CRD schema and the bootstrap normalizer
// bound the declared values, and EffortForRole fails closed on anything the
// vocabulary does not name.
func ReasoningPolicyFromLane(policy *courierv1alpha1.ReasoningPolicy) ReasoningPolicy {
	if policy == nil {
		return ReasoningPolicy{}
	}
	out := ReasoningPolicy{Effort: string(policy.Effort)}
	if len(policy.Roles) > 0 {
		out.Roles = make(map[string]string, len(policy.Roles))
		for role, effort := range policy.Roles {
			out.Roles[role] = string(effort)
		}
	}
	return out
}

// EffortForRole resolves one role's declared reasoning effort: the role's
// override wins over the lane default, and an empty result declares nothing
// for the role — the session sends no effort and its requests are exactly as
// they are today. An effort outside the vocabulary is an explicit error,
// never a silent drop or downgrade.
func (p ReasoningPolicy) EffortForRole(role string) (string, error) {
	effort := p.Effort
	if override, ok := p.Roles[role]; ok && override != "" {
		effort = override
	}
	if effort == "" {
		return "", nil
	}
	if _, err := ParseReasoningEffort(effort); err != nil {
		return "", fmt.Errorf("harness: reasoning effort for role %q: %w", role, err)
	}
	return effort, nil
}
