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
			raw, err := marshalOpenCodeConfig(roles, reasoning, transport, "coordinator", "", "", "")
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
			raw, err := marshalOpenCodeConfig(roles, reasoning, transport, "coordinator", "", "", "")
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
				raw, err := marshalOpenCodeConfig(roles, reasoning, transport, "", "", "", "")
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
			raw, err := marshalOpenCodeConfig(roles, &courierv1alpha1.ReasoningPolicy{Effort: level}, "", "coordinator", "", "", "")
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
			_, err := marshalOpenCodeConfig(roles, reasoning, "anthropic", "coordinator", "", "", "")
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
			_, err := marshalOpenCodeConfig(roles, policy, transport, "coordinator", "", "", "")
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
	_, err := marshalOpenCodeConfig(roles, &courierv1alpha1.ReasoningPolicy{Effort: courierv1alpha1.ReasoningEffortHigh}, "gemini", "coordinator", "", "", "")
	if err == nil {
		t.Fatal("marshalOpenCodeConfig() error = nil, want an explicit unknown-transport error")
	}
	if !strings.Contains(err.Error(), "unknown model transport") {
		t.Fatalf("marshalOpenCodeConfig() error = %v, want it to name the unknown transport", err)
	}
}

// agentOptionKeys reports whether the emitted config carries an agent entry
// for name at all, so a test can pin absence rather than round-tripping
// through a matching empty struct.
func agentOptionKeys(t *testing.T, raw []byte) map[string]map[string]any {
	t.Helper()
	var config struct {
		Agents map[string]map[string]any `json:"agent"`
	}
	if err := json.Unmarshal(raw, &config); err != nil {
		t.Fatalf("opencode config = %q, not valid JSON: %v", raw, err)
	}
	return config.Agents
}

// TestOpenCodeConfigWiresEffortToLaunchedAgent pins the #1214 review fix: the
// runtime launches the agent --opencode-agent names, which need not be a lane
// role. A declared coordinator effort must therefore ride the launched agent's
// own entry, on the option key the selected surface's SDK reads, or the
// primary session's request would silently omit it.
func TestOpenCodeConfigWiresEffortToLaunchedAgent(t *testing.T) {
	roles := map[string]string{
		"coordinator": "litellm/coordinator-model",
		"coder":       "litellm/coder-model",
	}
	reasoning := &courierv1alpha1.ReasoningPolicy{Effort: courierv1alpha1.ReasoningEffortMedium}
	for _, tc := range []struct {
		transport string
		key       string
	}{
		{"", "reasoningEffort"},
		{"openai", "reasoningEffort"},
		{"anthropic", "effort"},
	} {
		t.Run("transport="+tc.transport, func(t *testing.T) {
			raw, err := marshalOpenCodeConfig(roles, reasoning, tc.transport, "architect", "", "", "")
			if err != nil {
				t.Fatalf("marshalOpenCodeConfig() error = %v", err)
			}
			agents := agentOptionKeys(t, raw)
			launched, ok := agents["architect"]
			if !ok {
				t.Fatalf("launched agent %q missing from %q; the primary session would omit the declared effort", "architect", raw)
			}
			if got, _ := launched[tc.key].(string); got != "medium" {
				t.Fatalf("launched agent %s = %q, want %q under key %q", "architect", got, "medium", tc.key)
			}
			if other := map[string]string{"reasoningEffort": "effort"}[tc.key]; other != "" {
				if got, ok := launched[other].(string); ok && got != "" {
					t.Fatalf("launched agent carries %s = %q, want only the %s key", other, got, tc.key)
				}
			}
			if model, _ := launched["model"].(string); model != "litellm/coordinator-model" {
				t.Fatalf("launched agent model = %q, want the coordinator model", model)
			}
			if mode, _ := launched["mode"].(string); mode != "all" {
				t.Fatalf("launched agent mode = %q, want %q so the runtime accepts it as a primary agent", mode, "all")
			}
		})
	}
}

// TestOpenCodeConfigLaunchAgentConflictingEffortRejects pins the fail-closed
// boundary of the wiring: when the launched agent is a lane role whose own
// resolution declares an effort that differs from the coordinator's, one
// entry cannot honor both declarations, so the config build fails closed
// instead of silently dropping or misbinding either one.
func TestOpenCodeConfigLaunchAgentConflictingEffortRejects(t *testing.T) {
	roles := map[string]string{
		"coordinator": "litellm/coordinator-model",
		"coder":       "litellm/coder-model",
	}
	for name, reasoning := range map[string]*courierv1alpha1.ReasoningPolicy{
		"role override vs coordinator override": {
			Roles: map[string]courierv1alpha1.ReasoningEffort{
				"coordinator": courierv1alpha1.ReasoningEffortHigh,
				"coder":       courierv1alpha1.ReasoningEffortLow,
			},
		},
		"lane default vs coordinator override": {
			Effort: courierv1alpha1.ReasoningEffortMedium,
			Roles: map[string]courierv1alpha1.ReasoningEffort{
				"coordinator": courierv1alpha1.ReasoningEffortHigh,
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := marshalOpenCodeConfig(roles, reasoning, "", "coder", "", "", "")
			if err == nil {
				t.Fatal("marshalOpenCodeConfig() error = nil, want an explicit conflicting-effort error")
			}
			if !strings.Contains(err.Error(), "conflicts") || !strings.Contains(err.Error(), "--opencode-agent") {
				t.Fatalf("marshalOpenCodeConfig() error = %v, want it to name the conflict and --opencode-agent", err)
			}
		})
	}
}

// TestOpenCodeConfigLaunchAgentEqualEffortNotRejected pins the other side of
// the boundary: when the launched role's resolution equals the coordinator's
// (the lane default reaches both), the entry already carries the right level
// and no conflict fires.
func TestOpenCodeConfigLaunchAgentEqualEffortNotRejected(t *testing.T) {
	roles := map[string]string{
		"coordinator": "litellm/coordinator-model",
		"coder":       "litellm/coder-model",
	}
	reasoning := &courierv1alpha1.ReasoningPolicy{Effort: courierv1alpha1.ReasoningEffortMedium}
	raw, err := marshalOpenCodeConfig(roles, reasoning, "", "coder", "", "", "")
	if err != nil {
		t.Fatalf("marshalOpenCodeConfig() error = %v", err)
	}
	reasoningEffort, effort := agentEffortOptions(t, raw, "coder")
	if reasoningEffort != "medium" {
		t.Fatalf("coder reasoningEffort = %q, want the lane default %q", reasoningEffort, "medium")
	}
	if effort != "" {
		t.Fatalf("coder effort = %q, want none on the OpenAI-compatible surface", effort)
	}
}

// TestOpenCodeConfigLaunchAgentUndeclaredRoleEffortRejects pins the
// fail-closed boundary for a named role agent: when --opencode-agent names a
// lane role that resolves to no effort while the coordinator declares one,
// the role's agent entry is shared with that role's other sessions, so the
// coordinator's declaration cannot ride it without changing requests the lane
// never declared. The config build fails closed instead of leaking the
// declaration into those sessions or dropping it from the primary one.
func TestOpenCodeConfigLaunchAgentUndeclaredRoleEffortRejects(t *testing.T) {
	roles := map[string]string{
		"coordinator": "litellm/coordinator-model",
		"coder":       "litellm/coder-model",
	}
	reasoning := &courierv1alpha1.ReasoningPolicy{
		Roles: map[string]courierv1alpha1.ReasoningEffort{
			"coordinator": courierv1alpha1.ReasoningEffortHigh,
		},
	}
	for _, transport := range []string{"", "anthropic"} {
		t.Run("transport="+transport, func(t *testing.T) {
			_, err := marshalOpenCodeConfig(roles, reasoning, transport, "coder", "", "", "")
			if err == nil {
				t.Fatal("marshalOpenCodeConfig() error = nil, want an explicit conflicting-effort error")
			}
			if !strings.Contains(err.Error(), "conflicts") || !strings.Contains(err.Error(), "--opencode-agent") {
				t.Fatalf("marshalOpenCodeConfig() error = %v, want it to name the conflict and --opencode-agent", err)
			}
			if !strings.Contains(err.Error(), "declares no reasoning effort") {
				t.Fatalf("marshalOpenCodeConfig() error = %v, want it to name the undeclared-effort side of the conflict", err)
			}
		})
	}
}

// TestOpenCodeConfigLaunchAgentRoleEffortWithoutCoordinatorEffortRejects pins
// the inverse fail-closed boundary: when --opencode-agent names a lane role
// whose own resolution declares an effort while the coordinator role declares
// none, the role's agent entry is shared with that role's other sessions, so
// the primary coordinator session would carry an effort the lane never
// declared for it. The config build fails closed instead of leaking the
// role's declaration into the coordinator's requests.
func TestOpenCodeConfigLaunchAgentRoleEffortWithoutCoordinatorEffortRejects(t *testing.T) {
	for name, tc := range map[string]struct {
		reasoning *courierv1alpha1.ReasoningPolicy
		agent     string
		roles     map[string]string
	}{
		"role override only": {
			reasoning: &courierv1alpha1.ReasoningPolicy{
				Roles: map[string]courierv1alpha1.ReasoningEffort{"coder": courierv1alpha1.ReasoningEffortLow},
			},
			agent: "coder",
			roles: map[string]string{
				"coordinator": "litellm/coordinator-model",
				"coder":       "litellm/coder-model",
			},
		},
		"other role override only": {
			reasoning: &courierv1alpha1.ReasoningPolicy{
				Roles: map[string]courierv1alpha1.ReasoningEffort{"reviewer": courierv1alpha1.ReasoningEffortHigh},
			},
			agent: "reviewer",
			roles: map[string]string{
				"coordinator": "litellm/coordinator-model",
				"reviewer":    "litellm/reviewer-model",
			},
		},
	} {
		for _, transport := range []string{"", "anthropic"} {
			t.Run(name+"/transport="+transport, func(t *testing.T) {
				_, err := marshalOpenCodeConfig(tc.roles, tc.reasoning, transport, tc.agent, "", "", "")
				if err == nil {
					t.Fatal("marshalOpenCodeConfig() error = nil, want an explicit conflicting-effort error")
				}
				if !strings.Contains(err.Error(), "conflicts") || !strings.Contains(err.Error(), "--opencode-agent") {
					t.Fatalf("marshalOpenCodeConfig() error = %v, want it to name the conflict and --opencode-agent", err)
				}
			})
		}
	}
}

// TestOpenCodeConfigLaunchAgentRoleWithoutEffortNotRejected pins the other
// side of the inverse boundary: when neither the coordinator nor the launched
// role declares an effort, the named role's entry carries none and the config
// build leaves the primary session's requests exactly as they are today.
func TestOpenCodeConfigLaunchAgentRoleWithoutEffortNotRejected(t *testing.T) {
	roles := map[string]string{
		"coordinator": "litellm/coordinator-model",
		"coder":       "litellm/coder-model",
	}
	for name, reasoning := range map[string]*courierv1alpha1.ReasoningPolicy{
		"no policy": nil,
		"other role only": {
			Roles: map[string]courierv1alpha1.ReasoningEffort{"reviewer": courierv1alpha1.ReasoningEffortLow},
		},
	} {
		for _, transport := range []string{"", "anthropic"} {
			t.Run(name+"/transport="+transport, func(t *testing.T) {
				raw, err := marshalOpenCodeConfig(roles, reasoning, transport, "coder", "", "", "")
				if err != nil {
					t.Fatalf("marshalOpenCodeConfig() error = %v", err)
				}
				reasoningEffort, effort := agentEffortOptions(t, raw, "coder")
				if reasoningEffort != "" || effort != "" {
					t.Fatalf("coder effort options = (%q, %q), want no declared effort", reasoningEffort, effort)
				}
			})
		}
	}
}

// TestOpenCodeConfigRejectsEffortWithoutLaunchAgent pins the fail-closed rule
// for the unnamed launch agent: with no --opencode-agent the runtime launches
// its built-in default agent, which no role entry reaches, so a declared
// coordinator effort fails the config build instead of being silently dropped.
func TestOpenCodeConfigRejectsEffortWithoutLaunchAgent(t *testing.T) {
	roles := map[string]string{"coordinator": "litellm/coordinator-model"}
	for _, transport := range []string{"", "anthropic"} {
		t.Run("transport="+transport, func(t *testing.T) {
			_, err := marshalOpenCodeConfig(roles, &courierv1alpha1.ReasoningPolicy{Effort: courierv1alpha1.ReasoningEffortMedium}, transport, "  ", "", "", "")
			if err == nil {
				t.Fatal("marshalOpenCodeConfig() error = nil, want an explicit no-launch-agent error")
			}
			if !strings.Contains(err.Error(), "--opencode-agent") {
				t.Fatalf("marshalOpenCodeConfig() error = %v, want it to name --opencode-agent", err)
			}
		})
	}
}

// TestOpenCodeConfigUndeclaredEffortLeavesLaunchAgentAbsent pins the unchanged
// contract: a lane that declares no coordinator effort emits no entry for the
// launched agent, so its requests are exactly as they are today.
func TestOpenCodeConfigUndeclaredEffortLeavesLaunchAgentAbsent(t *testing.T) {
	roles := map[string]string{"coordinator": "litellm/coordinator-model"}
	for name, reasoning := range map[string]*courierv1alpha1.ReasoningPolicy{
		"no policy": nil,
		"other role only": {
			Roles: map[string]courierv1alpha1.ReasoningEffort{"coder": courierv1alpha1.ReasoningEffortLow},
		},
	} {
		t.Run(name, func(t *testing.T) {
			raw, err := marshalOpenCodeConfig(roles, reasoning, "", "architect", "", "", "")
			if err != nil {
				t.Fatalf("marshalOpenCodeConfig() error = %v", err)
			}
			if _, ok := agentOptionKeys(t, raw)["architect"]; ok {
				t.Fatalf("launched agent entry emitted for an undeclared effort: %q", raw)
			}
		})
	}
}
