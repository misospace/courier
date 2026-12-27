package dispatch

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/connector"
	"github.com/misospace/courier/internal/source"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// The bounds of the escalation brief Dispatch delivers with a transferred
// work item (#1169, misospace/dispatch#1918) are the API package's
// MaxInboundEscalation* constants: they mirror both the CRD markers on the
// run's durable copy and the delivering peer's own parser, which bounds its
// fields in characters (UTF-16 code units) — every rune occupies one or two
// of them, so a rune bound at the same number accepts every brief the peer
// can deliver.

// parseInboundEscalationBrief parses the escalation block a peer delivers
// with a transferred work item, mirroring the delivering peer's parser so a
// brief Courier accepts is a brief it can route and an echo of it matches the
// stored values exactly: the target is never trimmed (a padded target is
// malformed, never trimmed), the decision and each alternative are trimmed
// with the peer's JavaScript trim semantics (trimEscalationSpace, not Go's
// strings.TrimSpace — see that helper for why the two diverge), and an empty
// optional text reads as absent. Unknown keys are ignored for forward
// compatibility. The caller distinguishes an absent block (no raw bytes, or a
// JSON null, which reads as no brief) from a malformed one (a parse error),
// and fails closed on the malformed case rather than running the work without
// its brief.
func parseInboundEscalationBrief(raw json.RawMessage) (*source.InboundEscalationBrief, error) {
	if string(raw) == "null" {
		return nil, nil
	}
	var entry map[string]json.RawMessage
	if err := json.Unmarshal(raw, &entry); err != nil || entry == nil {
		return nil, errors.New("escalation must be an object")
	}
	target, err := inboundRequiredString(entry, "target")
	if err != nil {
		return nil, err
	}
	if trimEscalationSpace(target) == "" {
		return nil, errors.New("escalation.target must be a non-empty string")
	}
	if target != trimEscalationSpace(target) {
		return nil, errors.New("escalation.target must not have surrounding whitespace")
	}
	if utf8.RuneCountInString(target) > courierv1alpha1.MaxInboundEscalationTargetRunes {
		return nil, fmt.Errorf("escalation.target exceeds the maximum length (%d characters)", courierv1alpha1.MaxInboundEscalationTargetRunes)
	}
	decision, err := inboundRequiredString(entry, "decisionNeeded")
	if err != nil {
		return nil, err
	}
	if utf8.RuneCountInString(decision) > courierv1alpha1.MaxInboundEscalationDecisionRunes {
		return nil, fmt.Errorf("escalation.decisionNeeded exceeds the maximum length (%d characters)", courierv1alpha1.MaxInboundEscalationDecisionRunes)
	}
	decision = trimEscalationSpace(decision)
	if decision == "" {
		return nil, errors.New("escalation.decisionNeeded must be a non-empty string")
	}
	var alternatives []string
	if rawAlternatives, ok := entry["alternativesConsidered"]; ok {
		var items []json.RawMessage
		if err := json.Unmarshal(rawAlternatives, &items); err != nil {
			return nil, errors.New("escalation.alternativesConsidered must be an array")
		}
		if len(items) > courierv1alpha1.MaxInboundEscalationAlternatives {
			return nil, fmt.Errorf("escalation.alternativesConsidered exceeds the maximum count (%d)", courierv1alpha1.MaxInboundEscalationAlternatives)
		}
		for index, item := range items {
			var alternative string
			if err := json.Unmarshal(item, &alternative); err != nil {
				return nil, fmt.Errorf("escalation.alternativesConsidered[%d] must be a string", index)
			}
			if utf8.RuneCountInString(alternative) > courierv1alpha1.MaxInboundEscalationAlternativeRunes {
				return nil, fmt.Errorf("escalation.alternativesConsidered[%d] exceeds the maximum length (%d characters)", index, courierv1alpha1.MaxInboundEscalationAlternativeRunes)
			}
			alternative = trimEscalationSpace(alternative)
			if alternative == "" {
				return nil, fmt.Errorf("escalation.alternativesConsidered[%d] must be a non-empty string", index)
			}
			alternatives = append(alternatives, alternative)
		}
	}
	evidence, err := inboundOptionalText(entry, "evidence", courierv1alpha1.MaxInboundEscalationEvidenceRunes)
	if err != nil {
		return nil, err
	}
	workCompleted, err := inboundOptionalText(entry, "workCompleted", courierv1alpha1.MaxInboundEscalationWorkCompletedRunes)
	if err != nil {
		return nil, err
	}
	return &source.InboundEscalationBrief{
		Target:                 target,
		DecisionNeeded:         decision,
		AlternativesConsidered: alternatives,
		Evidence:               evidence,
		WorkCompleted:          workCompleted,
	}, nil
}

// trimEscalationSpace trims the leading and trailing whitespace the delivering
// peer's JavaScript parser removes — ECMAScript String.prototype.trim, i.e.
// WhiteSpace and LineTerminator — so a Courier-trimmed brief matches the value
// the peer stored byte for byte. It is deliberately not strings.TrimSpace: Go
// also removes U+0085 (NEL), which the peer's trim leaves in place, so a brief
// validly stored and delivered with an edge NEL would be altered by Go and the
// claim echo would then mismatch the stored brief and be refused (#1169). The
// explicit runes are the Cc/LineTerminator/ZWNBSP members JS trims that are not
// in the Zs category; the Zs check covers NBSP, the Ogham mark, the Unicode
// space separators, and the ideographic space.
func trimEscalationSpace(s string) string {
	return strings.TrimFunc(s, isEscalationTrimSpace)
}

func isEscalationTrimSpace(r rune) bool {
	switch r {
	case '\t', '\n', '\v', '\f', '\r', ' ', 0x2028, 0x2029, 0xFEFF:
		return true
	}
	return unicode.Is(unicode.Zs, r)
}

// inboundRequiredString reads a string field the brief always carries.
func inboundRequiredString(entry map[string]json.RawMessage, name string) (string, error) {
	raw, ok := entry[name]
	if !ok {
		return "", fmt.Errorf("escalation.%s must be a string", name)
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", fmt.Errorf("escalation.%s must be a string", name)
	}
	return value, nil
}

// inboundOptionalText reads one optional free-text field: a non-string is
// malformed, an empty string is absent, and an over-long one is refused. The
// text is never trimmed — the delivering peer stores it verbatim, so the
// echo must match it byte for byte.
func inboundOptionalText(entry map[string]json.RawMessage, name string, maxRunes int) (string, error) {
	raw, ok := entry[name]
	if !ok || string(raw) == "null" {
		return "", nil
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", fmt.Errorf("escalation.%s must be a string", name)
	}
	if utf8.RuneCountInString(value) > maxRunes {
		return "", fmt.Errorf("escalation.%s exceeds the maximum length (%d characters)", name, maxRunes)
	}
	if value == "" {
		return "", nil
	}
	return value, nil
}

// inboundBriefDigest returns the non-reversible digest a delivered brief
// contributes to the work identity (#1169 review). The brief itself is model
// text and may carry credentials, so it never rides the encoded work ID that
// diagnostic consumers log; the digest distinguishes transfer epochs — a
// re-transfer with a changed brief is a different delivery that must not be
// absorbed by a run retained for the earlier one — without exposing the text.
// An identical-brief re-transfer is wire-identical to a same-delivery reoffer
// (the transport carries no per-transfer token), so the same identity absorbs
// it: the runner's retention barrier holds the reoffer until the retained run
// reaps, after which a fresh offer materializes the run that consumes the
// hand-off. It is a truncation of the SHA-256 over the brief's canonical JSON,
// never inverted back to the brief. An absent brief digests to the empty string.
func inboundBriefDigest(brief *source.InboundEscalationBrief) string {
	if brief == nil {
		return ""
	}
	// The struct marshals deterministically (fixed field order, omitempty on
	// the optional fields), and nil and empty alternatives collapse to the same
	// value — the equivalence the delivering peer's own brief comparison uses.
	payload, err := json.Marshal(brief)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:16])
}

// validInboundBriefDigest reports whether digest is the shape a brief digest
// takes: the 32 hex characters inboundBriefDigest produces. A work ID whose
// digest is present but malformed is corrupted or foreign and fails closed.
func validInboundBriefDigest(digest string) bool {
	if len(digest) != 32 {
		return false
	}
	for _, c := range digest {
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') {
			continue
		}
		return false
	}
	return true
}

// escalationBriefBody renders the exact delivered values the claim must echo
// back (#1169): target, decision, and alternatives, plus the optional
// evidence and completed-work text when present. Empty optional text is
// omitted, which the delivering peer reads as absent — the same value it
// stored — and the alternatives always travel as an array.
func escalationBriefBody(brief *source.InboundEscalationBrief) map[string]any {
	alternatives := brief.AlternativesConsidered
	if alternatives == nil {
		alternatives = []string{}
	}
	body := map[string]any{
		"target":                 brief.Target,
		"decisionNeeded":         brief.DecisionNeeded,
		"alternativesConsidered": alternatives,
	}
	if brief.Evidence != "" {
		body["evidence"] = brief.Evidence
	}
	if brief.WorkCompleted != "" {
		body["workCompleted"] = brief.WorkCompleted
	}
	return body
}

// observeIdleEscalations parses the briefs an idle response carries (#1169)
// so an absent block and a malformed one stay distinguishable: a malformed
// block surfaces as a protocol error, and well-formed briefs are logged at
// V(1) so an operator can see transferred work awaiting this identity. An
// idle poll produces no work item from them, so nothing here changes what
// the poll dispatches.
func (c *HTTPClient) observeIdleEscalations(ctx context.Context, response *nextTaskResponse) {
	task := &response.Task
	if len(task.Escalation) > 0 {
		if _, err := parseInboundEscalationBrief(task.Escalation); err != nil {
			c.diagnostics.Diagnostic(c.connectorName, connector.SignalProtocolError, reasonMalformedResponse)
			log.FromContext(ctx).Info("dispatch client: idle response carries a malformed escalation brief", "error", err.Error())
		}
	}
	if len(task.PendingEscalations) == 0 {
		return
	}
	var pending []json.RawMessage
	if err := json.Unmarshal(task.PendingEscalations, &pending); err != nil {
		c.diagnostics.Diagnostic(c.connectorName, connector.SignalProtocolError, reasonMalformedResponse)
		log.FromContext(ctx).Info("dispatch client: idle response carries malformed pending escalations", "error", err.Error())
		return
	}
	deliverable := 0
	for _, raw := range pending {
		brief, err := parseInboundEscalationBrief(raw)
		if err != nil {
			c.diagnostics.Diagnostic(c.connectorName, connector.SignalProtocolError, reasonMalformedResponse)
			log.FromContext(ctx).Info("dispatch client: idle response carries a malformed pending escalation brief", "error", err.Error())
			continue
		}
		if brief != nil {
			deliverable++
		}
	}
	if deliverable > 0 {
		log.FromContext(ctx).V(1).Info("dispatch client: idle response carries escalation briefs awaiting this identity", "deliverable", deliverable, "listed", len(pending))
	}
}

// escalationClaimRefusal classifies the claim refusal a delivering peer
// returns when the hand-off's brief could not be acknowledged (#1169): the
// claim is refused with HTTP 409 before any lease or label write, and
// retrying the same claim can never succeed, so the run fails terminally
// while the work stays available. The peer returns plain {error: message}
// bodies without a machine-readable code, so the known acknowledgment
// message is the signal; every other 409 keeps its ordinary classification.
func escalationClaimRefusal(err error) error {
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusConflict &&
		strings.Contains(strings.ToLower(apiErr.Message), "escalation brief acknowledgment required") {
		return fmt.Errorf("%w: %v", source.ErrEscalationBriefRefused, err)
	}
	return err
}
