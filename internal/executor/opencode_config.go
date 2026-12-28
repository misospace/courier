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

// coordinatorRole is the lane role the primary session is bound to: its model
// is the invocation model and its resolved effort is the declaration the
// launched agent must carry.
const coordinatorRole = "coordinator"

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

func marshalOpenCodeConfig(roles map[string]string, reasoning *courierv1alpha1.ReasoningPolicy, transport, agent, githubURL, context7URL, metricsURL string) ([]byte, error) {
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
		entry := openCodeAgent{Mode: "all", Model: model}
		if declared := declaredReasoningEffort(reasoning, role); declared != "" {
			effort, err := openCodeEffortOption(wire, role, declared)
			if err != nil {
				return nil, err
			}
			setOpenCodeEffort(&entry, wire, effort)
		}
		agents[role] = entry
	}
	// The runtime launches the agent --opencode-agent names, falling back to
	// its built-in default when that names nothing configured, so a declared
	// effort only reaches a request when the launched agent's own entry
	// carries it (#1214 review).
	coordinatorDeclared := declaredReasoningEffort(reasoning, coordinatorRole)
	coordinatorEffort := ""
	if coordinatorDeclared != "" {
		coordinatorEffort, err = openCodeEffortOption(wire, coordinatorRole, coordinatorDeclared)
		if err != nil {
			return nil, err
		}
	}
	launchAgent := strings.TrimSpace(agent)
	switch {
	case launchAgent == "":
		if coordinatorEffort != "" {
			return nil, fmt.Errorf("executor: the lane declares reasoning effort %q for role %q but no OpenCode agent is selected, so the runtime would launch its built-in default agent without the declared effort; set --opencode-agent to name the agent the run launches", coordinatorEffort, coordinatorRole)
		}
	case coordinatorEffort != "":
		entry, ok := agents[launchAgent]
		launchDeclared := declaredReasoningEffort(reasoning, launchAgent)
		switch {
		case !ok:
			entry = openCodeAgent{Mode: "all", Model: roles[coordinatorRole]}
			setOpenCodeEffort(&entry, wire, coordinatorEffort)
			agents[launchAgent] = entry
		case launchDeclared == "":
			// The role's entry is shared with its other sessions, so a second declaration cannot ride it.
			return nil, fmt.Errorf("executor: the launched agent %q declares no reasoning effort, which conflicts with the coordinator role's declared effort %q; its agent entry is shared with that role's other sessions, so one entry cannot carry both declarations; resolve the conflict between the --opencode-agent choice and the lane's declaration", launchAgent, coordinatorEffort)
		case launchDeclared != coordinatorEffort:
			// The primary session carries the coordinator's declaration;
			// one entry cannot honor both, so the conflict fails closed
			// instead of silently dropping either declaration.
			return nil, fmt.Errorf("executor: the launched agent %q carries the declared effort %q, which conflicts with the coordinator role's declared effort %q; the primary session carries the coordinator's declaration, so resolve the conflict between the --opencode-agent choice and the lane's declaration", launchAgent, launchDeclared, coordinatorEffort)
		}
	default:
		// The coordinator declares no effort, but the launched role's own
		// entry may carry one declared for that role. The entry is shared
		// with the role's other sessions, so the primary coordinator session
		// would carry an effort the lane never declared for it; fail closed
		// instead of leaking the role's declaration into its requests.
		if entry, ok := agents[launchAgent]; ok {
			declared := entry.Effort
			if declared == "" {
				declared = entry.ReasoningEffort
			}
			if declared != "" {
				return nil, fmt.Errorf("executor: the launched agent %q carries the declared effort %q for its own role, which conflicts with the coordinator role declaring no reasoning effort; its agent entry is shared with that role's other sessions, so the primary coordinator session would carry an effort the lane did not declare for it; resolve the conflict between the --opencode-agent choice and the lane's declaration", launchAgent, declared)
			}
		}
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

// setOpenCodeEffort renders one resolved effort under the option key the
// lane's wire reads: the Anthropic SDK reads `effort`, the OpenAI SDKs read
// `reasoningEffort`.
func setOpenCodeEffort(entry *openCodeAgent, wire, effort string) {
	if wire == openCodeWireAnthropic {
		entry.Effort = effort
		return
	}
	entry.ReasoningEffort = effort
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
