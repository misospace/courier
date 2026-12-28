package executor

import (
	"encoding/json"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

const (
	opencodeConfigAnnotation = "courier.misospace.dev/opencode-config"
	opencodeConfigMountPath  = "/etc/courier/opencode"
	opencodeConfigFilename   = "opencode.json"
)

type openCodeConfig struct {
	Agents       map[string]openCodeAgent `json:"agent"`
	Permission   map[string]any           `json:"permission,omitempty"`
	MCP          map[string]openCodeMCP   `json:"mcp,omitempty"`
	Experimental *openCodeExperimental    `json:"experimental,omitempty"`
}

// openCodeExperimental carries OpenCode's experimental switches. An unattended
// run auto-rejects any permission prompt, and by default a rejection ends the
// agent loop; continuing returns the denial to the model as a tool error
// instead, so one denied probe does not cost the whole run.
type openCodeExperimental struct {
	ContinueLoopOnDeny bool `json:"continue_loop_on_deny"`
}

type openCodeAgent struct {
	Mode  string `json:"mode"`
	Model string `json:"model"`
	// ReasoningEffort is the lane's declared reasoning effort for this role
	// (#1213), resolved from the role's override over the lane default.
	// OpenCode passes it through to the provider as a model option, so the
	// provider-specific translation stays below the executor; absent, the
	// agent's requests are exactly as they are today.
	ReasoningEffort string `json:"reasoningEffort,omitempty"`
}

type openCodeMCP struct {
	Type    string            `json:"type"`
	URL     string            `json:"url"`
	Enabled bool              `json:"enabled"`
	OAuth   *bool             `json:"oauth,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
}

func marshalOpenCodeConfig(roles map[string]string, reasoning *courierv1alpha1.ReasoningPolicy, githubURL, context7URL, metricsURL string) ([]byte, error) {
	// permission keeps the merge denies; external reads are allowed only for
	// the scratch directory and the read-only toolchain reference, and edits
	// to the reference are denied on top of the read-only mount.
	permission := map[string]any{
		"github_merge_pull_request": "deny",
		"github_merge*":             "deny",
		"external_directory": map[string]string{
			scratchPath + "/**":            "allow",
			ToolchainReferencePath + "/**": "allow",
		},
		"edit": map[string]string{
			ToolchainReferencePath + "/**": "deny",
		},
	}
	agents := make(map[string]openCodeAgent, len(roles))
	for role, model := range roles {
		agent := openCodeAgent{Mode: "all", Model: model}
		if effort := declaredReasoningEffort(reasoning, role); effort != "" {
			agent.ReasoningEffort = effort
		}
		agents[role] = agent
	}
	config := openCodeConfig{
		Agents:       agents,
		Permission:   permission,
		Experimental: &openCodeExperimental{ContinueLoopOnDeny: true},
	}
	config.MCP = make(map[string]openCodeMCP)
	if githubURL != "" {
		config.MCP["github"] = openCodeMCP{
			Type:    "remote",
			URL:     githubURL,
			Enabled: true,
			OAuth:   boolPtr(false),
			Headers: map[string]string{"Authorization": "Bearer {env:GITHUB_TOKEN}"},
		}
	}
	if context7URL != "" {
		config.MCP["context7"] = openCodeMCP{
			Type:    "remote",
			URL:     context7URL,
			Enabled: true,
			OAuth:   boolPtr(false),
			Headers: map[string]string{"CONTEXT7_API_KEY": "{env:CONTEXT7_API_KEY}"},
		}
	}
	if metricsURL != "" {
		config.MCP["metrics"] = openCodeMCP{
			Type:    "remote",
			URL:     metricsURL,
			Enabled: true,
		}
	}
	if len(config.MCP) == 0 {
		config.MCP = nil
	}
	return json.Marshal(config)
}

// declaredReasoningEffort resolves one role's declared reasoning effort
// (#1213): the role's override wins over the lane default, and an empty
// result declares nothing for the role — the agent config carries no effort
// and its requests are exactly as they are today. The value passes through
// verbatim: OpenCode renders it on the provider's wire format, so no
// translation happens here.
func declaredReasoningEffort(reasoning *courierv1alpha1.ReasoningPolicy, role string) string {
	if reasoning == nil {
		return ""
	}
	if override, ok := reasoning.Roles[role]; ok && override != "" {
		return string(override)
	}
	return string(reasoning.Effort)
}
