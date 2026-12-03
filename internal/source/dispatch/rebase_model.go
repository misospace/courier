// Model-assisted rebase authorization (#924, misospace/dispatch#1674).
//
// A rebase poll declares the rebase-model-executor:1 capability alongside
// rebase-executor:1; Dispatch answers with a per-capability verdict in the
// intake acknowledgment and attaches a per-hand-out rebaseModel block to a
// REBASE task only when it authorized model assist. Authorization requires
// both: a granted version-1 intake verdict AND a valid transport block on
// the exact offer.
//
// Fail-closed rule: an absent, malformed, wrong-capability, or non-version-1
// grant is denial — never a poll failure. The mechanical-only rebase path
// remains the default for every offer this parsing rejects.
package dispatch

import (
	"bytes"
	"encoding/json"
)

const (
	rebaseModelCapabilityName    = "rebase-model-executor"
	rebaseModelCapabilityVersion = 1

	// rebaseModelCapabilityRequest is the exact capabilities token this
	// client declares; a constant so request and verdict version cannot
	// drift apart silently.
	rebaseModelCapabilityRequest = "rebase-model-executor:1"
)

// rebaseModelGrantWire mirrors Dispatch's per-hand-out rebaseModel transport
// block (dispatch#1674).
type rebaseModelGrantWire struct {
	Capability       string          `json:"capability"`
	Version          int             `json:"version"`
	SemanticConflict json.RawMessage `json:"semanticConflict,omitempty"`
}

// validateRebaseModelGrant reports whether a task's raw rebaseModel block is
// a well-formed version-1 grant. The semanticConflict value must be absent,
// JSON null, or a JSON object; anything else is malformed denial.
func validateRebaseModelGrant(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var grant rebaseModelGrantWire
	if err := json.Unmarshal(raw, &grant); err != nil {
		return false
	}
	if grant.Capability != rebaseModelCapabilityName || grant.Version != rebaseModelCapabilityVersion {
		return false
	}
	conflict := bytes.TrimSpace(grant.SemanticConflict)
	if len(conflict) == 0 || bytes.Equal(conflict, []byte("null")) {
		return true
	}
	var object map[string]json.RawMessage
	return json.Unmarshal(conflict, &object) == nil
}

// rebaseModelIntakeGranted reports whether an intake acknowledgment carries a
// granted rebase-model-executor verdict at the requested version. A missing
// entry — the answer from a Dispatch that predates the capability — grants
// nothing.
func rebaseModelIntakeGranted(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var ack rebaseIntakeAck
	if err := json.Unmarshal(raw, &ack); err != nil {
		return false
	}
	for _, capability := range ack.Capabilities {
		if capability.Name == rebaseModelCapabilityName && capability.Granted && capability.Requested == rebaseModelCapabilityVersion {
			return true
		}
	}
	return false
}

// rebaseModelAuthorized is the conjunction the durable receipt records: the
// intake negotiation granted the capability and this exact hand-out carries
// the valid transport block.
func rebaseModelAuthorized(intake, grant json.RawMessage) bool {
	return rebaseModelIntakeGranted(intake) && validateRebaseModelGrant(grant)
}
