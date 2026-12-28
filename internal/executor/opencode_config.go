package executor

import (
	"encoding/json"
	"fmt"
	"strings"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

const (
	opencodeConfigAnnotation = "courier.misospace.dev/opencode-config"
	opencodeConfigMountPath  = "/etc/courier/opencode"
	opencodeConfigFilename   = "opencode.json"
)

// The lane's declared model wire formats, named by LaneProfile's transport
// (#716). The pinned OpenCode runtime hands agent options to the provider
// SDK unconverted, so the executor renders a declared reasoning effort in
// the option key the selected surface's SDK reads: the Anthropic SDK reads
// `effort` and renders `output_config.effort`, the OpenAI SDKs read
// `reasoningEffort` and render `reasoning_effort`.
const (
	openCodeWireOpenAI    = "openai"
	openCodeWireAnthropic = "anthropic"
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
	// ReasoningEffort carries the role's declared effort (#1213) on the
	// OpenAI-compatible surface: the option key the OpenAI SDKs read and
	// render as reasoning_effort on the request. Absent, the agent's
	// requests are exactly as they are today.
	ReasoningEffort string `json:"reasoningEffort,omitempty"`
	// Effort carries the same declaration on the Anthropic Messages
	// surface: the option key the Anthropic SDK reads and renders as
	// output_config.effort. The lane's transport selects exactly one of the
	// two keys — OpenCode hands agent options to the SDK unconverted, so the
	// other key would be dropped silently.
	Effort string `json:"effort,omitempty"`
}

type openCodeMCP struct {
	Type    string            `json:"type"`
	URL     string            `json:"url"`
	Enabled bool              `json:"enabled"`
	OAuth   *bool             `json:"oauth,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
}

func marshalOpenCodeConfig(roles map[string]string, reasoning *courierv1alpha1.ReasoningPolicy, transport, githubURL, context7URL, metricsURL string) ([]byte, error) {
	wire, err := openCodeWire(transport)
	if err != nil {
		return nil, err
	}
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
		if declared := declaredReasoningEffort(reasoning, role); declared != "" {
			effort, err := openCodeEffortOption(wire, role, declared)
			if err != nil {
				return nil, err
			}
			if wire == openCodeWireAnthropic {
				agent.Effort = effort
			} else {
				agent.ReasoningEffort = effort
			}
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
// and its requests are exactly as they are today.
func declaredReasoningEffort(reasoning *courierv1alpha1.ReasoningPolicy, role string) string {
	if reasoning == nil {
		return ""
	}
	if override, ok := reasoning.Roles[role]; ok && override != "" {
		return string(override)
	}
	return string(reasoning.Effort)
}

// openCodeWire resolves the lane's declared transport (#716) to the wire the
// executor renders effort options for. An absent declaration is the default
// OpenAI-compatible surface; an unknown value fails closed rather than
// rendering an option key the selected surface's provider SDK would drop.
func openCodeWire(declared string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(declared)) {
	case "", openCodeWireOpenAI:
		return openCodeWireOpenAI, nil
	case openCodeWireAnthropic:
		return openCodeWireAnthropic, nil
	default:
		return "", fmt.Errorf("executor: unknown model transport %q (want %q or %q)", declared, openCodeWireOpenAI, openCodeWireAnthropic)
	}
}

// openCodeEffortOption validates one role's declared effort (#1213) and
// returns the level for the lane's wire. The OpenAI-compatible surface
// passes every vocabulary level through verbatim; the Anthropic Messages
// surface names only low, medium, and high, so a level it cannot express —
// minimal among them — fails closed with an explicit error instead of an
// option the provider SDK would silently drop or the API would reject late.
func openCodeEffortOption(wire, role, effort string) (string, error) {
	switch effort {
	case string(courierv1alpha1.ReasoningEffortMinimal),
		string(courierv1alpha1.ReasoningEffortLow),
		string(courierv1alpha1.ReasoningEffortMedium),
		string(courierv1alpha1.ReasoningEffortHigh):
	default:
		return "", fmt.Errorf("executor: unknown reasoning effort %q for role %q (want %s)", effort, role,
			strings.Join([]string{
				string(courierv1alpha1.ReasoningEffortMinimal),
				string(courierv1alpha1.ReasoningEffortLow),
				string(courierv1alpha1.ReasoningEffortMedium),
				string(courierv1alpha1.ReasoningEffortHigh),
			}, ", "))
	}
	if wire == openCodeWireAnthropic && effort == string(courierv1alpha1.ReasoningEffortMinimal) {
		return "", fmt.Errorf("executor: the anthropic transport cannot express reasoning effort %q for role %q (supported: %s, %s, %s)",
			effort, role,
			string(courierv1alpha1.ReasoningEffortLow),
			string(courierv1alpha1.ReasoningEffortMedium),
			string(courierv1alpha1.ReasoningEffortHigh))
	}
	return effort, nil
}
