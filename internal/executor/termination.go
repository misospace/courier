package executor

import (
	"encoding/json"
	"reflect"
	"strings"
	"time"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// The COURIER_TERMINATION handoff travels through the kubelet's pod
// termination-message budget (#188, #210). Two producers emit it today —
// the legacy courier-executor and the native courier-control — and the
// operator parses the prefix byte-for-byte, so neither the prefix nor the
// 4 KiB budget is allowed to drift between them. This file is the single
// place those shared constants and helpers live; both producers call into
// it instead of carrying their own copy.
const (
	// TerminationLinePrefix is the fixed leading string of every
	// COURIER_TERMINATION line. The operator's
	// parseCoordinatorTermination strips this prefix before unmarshaling,
	// so any change must land at both ends together.
	TerminationLinePrefix = "COURIER_TERMINATION "
	// MaxTerminationLineBytes is the Kubernetes pod termination-message
	// budget. The whole handoff line — prefix, JSON payload, trailing
	// newline — must stay at or under it, or the controller loses the
	// entire trusted handoff to truncation (#210).
	MaxTerminationLineBytes = 4096
	// TerminationTruncationSuffix is appended to a reason the line-fit
	// loop cut to fit the budget. It is short, ASCII, and ends the
	// reason on a non-rune-boundary so a downstream parser that reads
	// the reason sees an obvious "this was truncated" marker.
	TerminationTruncationSuffix = "... [truncated]"
)

// ProviderResetHorizon bounds how far an authoritative provider quota-reset
// hint (#866) may extend a lane capacity cooldown. Every producer renders a
// hint within it and the operator re-checks it against durable evidence, so
// no crafted, drifted, or clock-skewed value can hold a capacity identity
// past the horizon.
const ProviderResetHorizon = 24 * time.Hour

// ProviderResetSeconds renders a confirmed capacity-exhaustion ending's
// provider reset hint for the shared `provider_reset_after_seconds` payload
// field: whole seconds, rounded up so a sub-second remainder never collapses
// to no-hint, and clamped to ProviderResetHorizon. A non-positive hint
// renders zero, which the payload omits, so an unhinted ending stays
// hint-free and the operator keeps its plain cooldown window. Both producers
// call this so the field cannot drift between them.
func ProviderResetSeconds(resetAfter time.Duration) int64 {
	if resetAfter <= 0 {
		return 0
	}
	horizon := int64(ProviderResetHorizon / time.Second)
	seconds := int64((resetAfter + time.Second - 1) / time.Second)
	if seconds > horizon {
		return horizon
	}
	return seconds
}

// MarshalTerminationLine renders payload as the COURIER_TERMINATION
// handoff line: the fixed prefix, the marshaled JSON body, and a trailing
// newline. It is the single marshaling path used by every
// COURIER_TERMINATION producer so the operator's line-prefix parser and
// the controller's terminationMessage schema cannot drift between
// callers (#210). A marshal failure leaves no handoff line: writing an
// empty line would truncate the termination file and lose the trusted
// reason regardless.
func MarshalTerminationLine(payload any) string {
	body, err := json.Marshal(payload)
	if err != nil {
		return ""
	}
	return TerminationLinePrefix + string(body) + "\n"
}

// FitTerminationLine renders the handoff line for payload, shrinking the
// payload's Reason field — UTF-8-safe, with the truncation marker —
// until the marshaled line fits MaxTerminationLineBytes. Phase / result /
// exit_code / outcome are never touched; reason always stays non-empty
// (it falls back to the marker floor when it cannot give more ground,
// and the loop stops at that floor). When a payload carries an
// escalation record, the brief gives ground next and the record itself
// last (see fitEscalationBrief). payload must be a non-nil pointer to a
// struct with a settable Reason string field. A non-pointer payload, a
// missing or non-string Reason field, or a marshal failure returns the
// unmangled MarshalTerminationLine so the worst case is "no fit," not
// "no handoff."
func FitTerminationLine(payload any) string {
	pv := reflect.ValueOf(payload)
	if pv.Kind() != reflect.Ptr || pv.IsNil() {
		return MarshalTerminationLine(payload)
	}
	pv = pv.Elem()
	rf := pv.FieldByName("Reason")
	if !rf.IsValid() || rf.Kind() != reflect.String || !rf.CanSet() {
		return MarshalTerminationLine(payload)
	}
	line := MarshalTerminationLine(payload)
	for len(line) > MaxTerminationLineBytes {
		reason := rf.String()
		shrunk := ShrinkTerminationReason(reason, len(line)-MaxTerminationLineBytes)
		if shrunk == reason {
			// The reason is at its floor and cannot give more ground; the
			// remaining overrun (if any) belongs to the escalation brief
			// and the fixed fields. Stop rather than spin.
			break
		}
		rf.SetString(shrunk)
		line = MarshalTerminationLine(payload)
	}
	return fitEscalationBrief(pv, payload, line)
}

// fitEscalationBrief gives an escalation record (#930) ground after the
// reason has reached its floor: a brief inside the API's own bounds can
// still push the marshaled line past the budget through JSON escaping.
// The brief's model text yields in priority order — listed alternatives
// from the tail, then workCompleted, evidence, and decisionNeeded last,
// each UTF-8-safe and marker-suffixed — so the record keeps passing
// ValidateEscalationBrief and the escalation target still sees the
// decision. Dropping decisionNeeded is never an option: a blank decision
// fails the whole-record validation the operator applies, so it shrinks
// to the marker floor instead. Only when the brief has nothing left to
// give and the line still overruns does the record itself yield to the
// handoff; the ending's outcome and category survive without it. A
// payload without a settable *courierv1alpha1.Escalation field is
// returned untouched.
func fitEscalationBrief(pv reflect.Value, payload any, line string) string {
	ef := pv.FieldByName("Escalation")
	if !ef.IsValid() || !ef.CanSet() || ef.Kind() != reflect.Ptr {
		return line
	}
	escalation, ok := ef.Interface().(*courierv1alpha1.Escalation)
	if !ok || escalation == nil {
		return line
	}
	brief := &escalation.Brief
	for len(line) > MaxTerminationLineBytes {
		overflow := len(line) - MaxTerminationLineBytes
		switch {
		case len(brief.AlternativesConsidered) > 0:
			brief.AlternativesConsidered = brief.AlternativesConsidered[:len(brief.AlternativesConsidered)-1]
		case shrinkBriefField(&brief.WorkCompleted, overflow),
			shrinkBriefField(&brief.Evidence, overflow),
			shrinkBriefField(&brief.DecisionNeeded, overflow):
		default:
			ef.Set(reflect.Zero(ef.Type()))
			return MarshalTerminationLine(payload)
		}
		line = MarshalTerminationLine(payload)
	}
	return line
}

// shrinkBriefField cuts one escalation brief field with the same
// UTF-8-safe, marker-suffixed rule as the handoff reason and reports
// whether it gave ground; a field already at the marker floor gives
// none. The cut never lengthens a field, so the API's own bounds keep
// holding on the truncated brief.
func shrinkBriefField(field *string, overflow int) bool {
	shrunk := ShrinkTerminationReason(*field, overflow)
	if shrunk == *field {
		return false
	}
	*field = shrunk
	return true
}

// ShrinkTerminationReason cuts raw reason bytes so a re-marshaled
// handoff line drops back within MaxTerminationLineBytes. overflow is
// how many bytes the current line exceeds the budget by. Each removed
// raw byte shrinks the escaped form by at least one byte (the JSON
// marshaler only ever grows non-ASCII or quoting characters), so
// removing overflow bytes plus the marker closes the gap; a UTF-8-safe
// cut and the marker keep the reason non-empty and the cut visible. It
// returns the reason unchanged when the reason is already at the marker
// floor, so the caller can stop without spinning. The trailing marker
// from a previous cut is stripped before measuring so the cut applies
// to the real content and the marker is appended exactly once, never
// double-appended.
func ShrinkTerminationReason(reason string, overflow int) string {
	const floor = len(TerminationTruncationSuffix)
	if len(reason) <= floor {
		return reason
	}
	base := reason
	if strings.HasSuffix(base, TerminationTruncationSuffix) {
		base = base[:len(base)-floor]
	}
	cut := overflow + floor
	limit := len(base) - cut
	if limit < 0 {
		limit = 0
	}
	// Never split a multi-byte rune: back off only over the UTF-8
	// continuation bytes at the cut point.
	for limit > 0 && base[limit]&0xC0 == 0x80 {
		limit--
	}
	return base[:limit] + TerminationTruncationSuffix
}
