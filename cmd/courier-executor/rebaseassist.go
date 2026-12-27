package main

import (
	"errors"
	"strings"

	"github.com/misospace/courier/internal/harness"
	"github.com/misospace/courier/internal/rebase"
)

// The model-assisted rebase adapter (#732): the executor's binding of the
// harness's shared model-assisted conflict resolver. The resolver itself —
// the transport call, the answer parsing, and the refusal contract — lives in
// the harness, so the executor's rebase lane and the control-side pre-flight
// read one parser. The gateway API key lives in the transport's HTTP header
// alone — it never enters a prompt, a log line, or a resolution.

// rebaseAssistEnabled parses COURIER_REBASE_MODEL_ASSIST: enabled only by an
// explicit affirmative, so an unset or unrecognized value is off.
func rebaseAssistEnabled(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "1", "true", "enabled":
		return true
	}
	return false
}

// newRebaseAssistResolver builds the resolver when model-assisted conflict
// resolution is enabled, nil when it is not. Enabled without a gateway URL
// is a configuration error, never a silent fallback: a deployment that asked
// for model assistance and did not configure its transport must fail closed
// instead of quietly running mechanical-only and publishing differently than
// it was configured to.
func newRebaseAssistResolver(cfg config) (rebase.ModelResolver, error) {
	if !rebaseAssistEnabled(cfg.RebaseAssist) {
		return nil, nil
	}
	if strings.TrimSpace(cfg.ModelGatewayURL) == "" {
		return nil, errors.New("COURIER_REBASE_MODEL_ASSIST is enabled but COURIER_MODEL_GATEWAY_URL is not set")
	}
	return harness.NewRebaseAssistResolver(&harness.Gateway{BaseURL: cfg.ModelGatewayURL, APIKey: cfg.ModelGatewayAPIKey}, cfg.Model), nil
}
