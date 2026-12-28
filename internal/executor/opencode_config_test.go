package executor

import (
	"encoding/json"
	"strings"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// agentEffortOptions reads one agent's effort options by their literal wire
// keys ("reasoningEffort" OpenAI-compatible, "effort" Anthropic Messages —
// the keys the pinned provider SDKs read). Reading the raw map pins the
// emitted key, so a dropped-key regression fails instead of round-tripping
// through a matching wrong tag. Each is "" when the agent carries none.
func agentEffortOptions(t *testing.T, raw []byte, role string) (reasoningEffort, effort string) {
	t.Helper()
	var config struct {
		Agents map[string]map[string]any `json:"agent"`
	}
	if err := json.Unmarshal(raw, &config); err != nil {
		t.Fatalf("opencode config = %q, not valid JSON: %v", raw, err)
	}
	agent, ok := config.Agents[role]
	if !ok {
		t.Fatalf("agent %q missing from %q", role, raw)
	}
	if v, ok := agent["reasoningEffort"].(string); ok {
		reasoningEffort = v
	}
	if v, ok := agent["effort"].(string); ok {
		effort = v
	}
	return reasoningEffort, effort
}

// TestOpenCodeConfigCarriesPerRoleReasoningEffort pins #1213 on the executor
// path: on the OpenAI-compatible surface, two roles bound to the same model
// carry their own resolved effort levels in the agent config — the role's
// override over the lane default — so the runtime can run different effort
// levels against one model and endpoint.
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
	for _, transport := range []string{"", "openai"} {
		t.Run("transport="+transport, func(t *testing.T) {
			raw, err := marshalOpenCodeConfig(roles, reasoning, transport, "", "", "")
			if err != nil {
				t.Fatalf("marshalOpenCodeConfig() error = %v", err)
			}
			for _, tc := range []struct{ role, want string }{
				{"coordinator", "high"},
				{"coder", "medium"},
			} {
				reasoningEffort, effort := agentEffortOptions(t, raw, tc.role)
				if reasoningEffort != tc.want {
					t.Fatalf("%s reasoningEffort = %q, want %q", tc.role, reasoningEffort, tc.want)
				}
				if effort != "" {
					t.Fatalf("%s effort = %q, want none on the OpenAI-compatible surface", tc.role, effort)
				}
			}
		})
	}
}

// TestOpenCodeConfigAnthropicWireCarriesEffortOption pins the review fix on
// #1213: on the Anthropic Messages surface the executor emits the option key
// the pinned Anthropic SDK reads (effort, rendered output_config.effort),
// never the OpenAI-compatible key it would silently drop.
func TestOpenCodeConfigAnthropicWireCarriesEffortOption(t *testing.T) {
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
	for _, transport := range []string{"anthropic", "ANTHROPIC"} {
		t.Run("transport="+transport, func(t *testing.T) {
			raw, err := marshalOpenCodeConfig(roles, reasoning, transport, "", "", "")
			if err != nil {
				t.Fatalf("marshalOpenCodeConfig() error = %v", err)
			}
			for _, tc := range []struct{ role, want string }{
				{"coordinator", "high"},
				{"coder", "medium"},
			} {
				reasoningEffort, effort := agentEffortOptions(t, raw, tc.role)
				if effort != tc.want {
					t.Fatalf("%s effort = %q, want %q", tc.role, effort, tc.want)
				}
				if reasoningEffort != "" {
					t.Fatalf("%s reasoningEffort = %q, want none on the Anthropic surface", tc.role, reasoningEffort)
				}
			}
		})
	}
}

// TestOpenCodeConfigOmitsUndeclaredReasoningEffort pins the unchanged-request
// contract: a lane that declares no policy — or a role the declaration does
// not reach — emits no effort option on either surface, and its requests are
// exactly as they are today.
func TestOpenCodeConfigOmitsUndeclaredReasoningEffort(t *testing.T) {
	roles := map[string]string{"coordinator": "litellm/shared-model", "coder": "litellm/shared-model"}
	for name, reasoning := range map[string]*courierv1alpha1.ReasoningPolicy{
		"no policy": nil,
		"empty policy": {
			Roles: map[string]courierv1alpha1.ReasoningEffort{"reviewer": courierv1alpha1.ReasoningEffortLow},
		},
	} {
		t.Run(name, func(t *testing.T) {
			for _, transport := range []string{"", "anthropic"} {
				raw, err := marshalOpenCodeConfig(roles, reasoning, transport, "", "", "")
				if err != nil {
					t.Fatalf("marshalOpenCodeConfig() error = %v", err)
				}
				for _, role := range []string{"coordinator", "coder"} {
					reasoningEffort, effort := agentEffortOptions(t, raw, role)
					if reasoningEffort != "" || effort != "" {
						t.Fatalf("%s effort options = (%q, %q), want no declared effort", role, reasoningEffort, effort)
					}
				}
			}
		})
	}
}

// TestOpenCodeConfigOpenAIWirePassesEveryLevel pins the openai-surface
// contract: every vocabulary level passes through verbatim, minimal included
// (the harness's OpenAI-compatible transport sends reasoning_effort verbatim;
// a gateway that treats the field as optional ignores it).
func TestOpenCodeConfigOpenAIWirePassesEveryLevel(t *testing.T) {
	roles := map[string]string{"coordinator": "litellm/shared-model"}
	for _, level := range []courierv1alpha1.ReasoningEffort{
		courierv1alpha1.ReasoningEffortMinimal,
		courierv1alpha1.ReasoningEffortLow,
		courierv1alpha1.ReasoningEffortMedium,
		courierv1alpha1.ReasoningEffortHigh,
	} {
		t.Run(string(level), func(t *testing.T) {
			raw, err := marshalOpenCodeConfig(roles, &courierv1alpha1.ReasoningPolicy{Effort: level}, "", "", "", "")
			if err != nil {
				t.Fatalf("marshalOpenCodeConfig() error = %v", err)
			}
			if reasoningEffort, _ := agentEffortOptions(t, raw, "coordinator"); reasoningEffort != string(level) {
				t.Fatalf("reasoningEffort = %q, want the declared level %q verbatim", reasoningEffort, level)
			}
		})
	}
}

// TestOpenCodeConfigAnthropicWireRejectsMinimal pins the fail-closed rule on
// the Anthropic Messages surface: the API names only low, medium, and high,
// so a declared minimal fails the config build with an explicit error instead
// of reaching a request that would drop or reject it late.
func TestOpenCodeConfigAnthropicWireRejectsMinimal(t *testing.T) {
	roles := map[string]string{"coordinator": "litellm/shared-model", "coder": "litellm/shared-model"}
	for name, reasoning := range map[string]*courierv1alpha1.ReasoningPolicy{
		"lane default": {Effort: courierv1alpha1.ReasoningEffortMinimal},
		"role override": {
			Effort: courierv1alpha1.ReasoningEffortHigh,
			Roles:  map[string]courierv1alpha1.ReasoningEffort{"coder": courierv1alpha1.ReasoningEffortMinimal},
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := marshalOpenCodeConfig(roles, reasoning, "anthropic", "", "", "")
			if err == nil {
				t.Fatal("marshalOpenCodeConfig() error = nil, want an explicit unsupported-level error")
			}
			if !strings.Contains(err.Error(), "cannot express") || !strings.Contains(err.Error(), "minimal") {
				t.Fatalf("marshalOpenCodeConfig() error = %v, want it to name the unsupported level", err)
			}
		})
	}
}

// TestOpenCodeConfigRejectsUndeclaredVocabulary pins the vocabulary bound on
// both surfaces: a declared level outside minimal/low/medium/high fails
// closed at config build. The CRD enum gates the API path; this closes the
// run-context environment path, whose JSON is not enum-validated.
func TestOpenCodeConfigRejectsUndeclaredVocabulary(t *testing.T) {
	roles := map[string]string{"coordinator": "litellm/shared-model"}
	policy := &courierv1alpha1.ReasoningPolicy{Effort: "xhigh"}
	for _, transport := range []string{"", "anthropic"} {
		t.Run("transport="+transport, func(t *testing.T) {
			_, err := marshalOpenCodeConfig(roles, policy, transport, "", "", "")
			if err == nil {
				t.Fatal("marshalOpenCodeConfig() error = nil, want an explicit unknown-level error")
			}
			if !strings.Contains(err.Error(), "unknown reasoning effort") {
				t.Fatalf("marshalOpenCodeConfig() error = %v, want it to name the unknown level", err)
			}
		})
	}
}

// TestOpenCodeConfigRejectsUnknownTransport pins the fail-closed rule on the
// lane's transport declaration: an unknown wire names no option key the
// selected surface reads, so the build fails instead of emitting an option
// the provider SDK would drop.
func TestOpenCodeConfigRejectsUnknownTransport(t *testing.T) {
	roles := map[string]string{"coordinator": "litellm/shared-model"}
	_, err := marshalOpenCodeConfig(roles, &courierv1alpha1.ReasoningPolicy{Effort: courierv1alpha1.ReasoningEffortHigh}, "gemini", "", "", "")
	if err == nil {
		t.Fatal("marshalOpenCodeConfig() error = nil, want an explicit unknown-transport error")
	}
	if !strings.Contains(err.Error(), "unknown model transport") {
		t.Fatalf("marshalOpenCodeConfig() error = %v, want it to name the unknown transport", err)
	}
}
