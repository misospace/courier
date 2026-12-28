package executor

import (
	"encoding/json"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// agentEffort reads one agent's emitted reasoningEffort option from the
// marshaled OpenCode config, "" when the agent carries none.
func agentEffort(t *testing.T, raw []byte, role string) string {
	t.Helper()
	var config struct {
		Agents map[string]struct {
			Model           string `json:"model"`
			ReasoningEffort string `json:"reasoningEffort"`
		} `json:"agent"`
	}
	if err := json.Unmarshal(raw, &config); err != nil {
		t.Fatalf("opencode config = %q, not valid JSON: %v", raw, err)
	}
	agent, ok := config.Agents[role]
	if !ok {
		t.Fatalf("agent %q missing from %q", role, raw)
	}
	return agent.ReasoningEffort
}

// TestOpenCodeConfigCarriesPerRoleReasoningEffort pins #1213 on the executor
// path: two roles bound to the same model carry their own resolved effort
// levels in the agent config — the role's override over the lane default —
// so the runtime can run different effort levels against one model and
// endpoint.
func TestOpenCodeConfigCarriesPerRoleReasoningEffort(t *testing.T) {
	roles := map[string]string{
		"coordinator": "litellm/shared-model",
		"coder":       "litellm/shared-model",
	}
	reasoning := &courierv1alpha1.ReasoningPolicy{
		Effort: courierv1alpha1.ReasoningEffortMedium,
		Roles: map[string]courierv1alpha1.ReasoningEffort{
			"coordinator": courierv1alpha1.ReasoningEffortHigh,
		},
	}
	raw, err := marshalOpenCodeConfig(roles, reasoning, "", "", "")
	if err != nil {
		t.Fatalf("marshalOpenCodeConfig() error = %v", err)
	}
	if got := agentEffort(t, raw, "coordinator"); got != "high" {
		t.Fatalf("coordinator effort = %q, want the role's override %q", got, "high")
	}
	if got := agentEffort(t, raw, "coder"); got != "medium" {
		t.Fatalf("coder effort = %q, want the lane default %q", got, "medium")
	}
}

// TestOpenCodeConfigOmitsUndeclaredReasoningEffort pins the unchanged-request
// contract: a lane that declares no policy — or a role the declaration does
// not reach — emits no reasoningEffort option, and its requests are exactly
// as they are today.
func TestOpenCodeConfigOmitsUndeclaredReasoningEffort(t *testing.T) {
	roles := map[string]string{"coordinator": "litellm/shared-model", "coder": "litellm/shared-model"}
	for name, reasoning := range map[string]*courierv1alpha1.ReasoningPolicy{
		"no policy": nil,
		"empty policy": {
			Roles: map[string]courierv1alpha1.ReasoningEffort{"reviewer": courierv1alpha1.ReasoningEffortLow},
		},
	} {
		t.Run(name, func(t *testing.T) {
			raw, err := marshalOpenCodeConfig(roles, reasoning, "", "", "")
			if err != nil {
				t.Fatalf("marshalOpenCodeConfig() error = %v", err)
			}
			for _, role := range []string{"coordinator", "coder"} {
				if got := agentEffort(t, raw, role); got != "" {
					t.Fatalf("%s effort = %q, want no declared effort", role, got)
				}
			}
		})
	}
}
