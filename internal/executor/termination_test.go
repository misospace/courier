package executor

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// testPayload mirrors the shape of every COURIER_TERMINATION producer's
// termination struct: a small set of fixed fields and a Reason string
// the line-fit loop is allowed to shrink. The executor and the control
// each define their own struct, but they share the same field shape —
// phase / result / exit_code / reason / outcome — so a single shared
// helper can drive both.
type testPayload struct {
	Phase    string `json:"phase"`
	Result   string `json:"result"`
	ExitCode int    `json:"exit_code"`
	Reason   string `json:"reason"`
	Outcome  string `json:"outcome,omitempty"`
}

func TestMarshalTerminationLine(t *testing.T) {
	line := MarshalTerminationLine(testPayload{Phase: "Verifying", Result: "success", ExitCode: 0, Reason: "ok"})
	if !strings.HasPrefix(line, TerminationLinePrefix) {
		t.Fatalf("line %q is missing the prefix %q", line, TerminationLinePrefix)
	}
	if !strings.HasSuffix(line, "\n") {
		t.Fatalf("line %q is missing the trailing newline", line)
	}
	body := strings.TrimSuffix(strings.TrimPrefix(line, TerminationLinePrefix), "\n")
	var parsed testPayload
	if err := json.Unmarshal([]byte(body), &parsed); err != nil {
		t.Fatalf("body is not valid JSON: %v: %q", err, body)
	}
	if parsed.Phase != "Verifying" || parsed.Result != "success" || parsed.ExitCode != 0 || parsed.Reason != "ok" {
		t.Fatalf("parsed payload = %+v", parsed)
	}
}

func TestMarshalTerminationLineFailsClosedOnBadPayload(t *testing.T) {
	// channels are not JSON-marshalable; MarshalTerminationLine must
	// return "" rather than panic or write a partial line that would
	// truncate the termination file.
	if got := MarshalTerminationLine(make(chan int)); got != "" {
		t.Fatalf("MarshalTerminationLine(bad payload) = %q, want empty", got)
	}
}

func TestFitTerminationLineFitsEscapeHeavyReason(t *testing.T) {
	// Eight-byte unit covering all six escaping characters: the two
	// quotes, two backslashes and newline double in length, while <, >
	// and & expand to six-byte \uXXXX escapes. 1024 units make exactly
	// 8192 raw bytes (8 KiB), which marshals well past the 4 KiB
	// budget; the line-fit loop must cut the reason until the line
	// fits, with phase / result / exit_code / outcome intact and a
	// non-empty reason.
	unit := `"` + `"` + `\` + `\` + "\n" + "<>&"
	if len(unit) != 8 {
		t.Fatalf("test unit is %d bytes, want 8", len(unit))
	}
	reason := strings.Repeat(unit, MaxTerminationLineBytes/len(unit))
	if len(reason) != MaxTerminationLineBytes {
		t.Fatalf("reason is %d bytes, want %d", len(reason), MaxTerminationLineBytes)
	}

	line := FitTerminationLine(&testPayload{
		Phase:    "NeedsHuman",
		Result:   "needs-human",
		ExitCode: 2,
		Outcome:  "needs_decision",
		Reason:   reason,
	})
	if len(line) > MaxTerminationLineBytes {
		t.Fatalf("termination line is %d bytes, want <= %d", len(line), MaxTerminationLineBytes)
	}

	body := strings.TrimSuffix(strings.TrimPrefix(line, TerminationLinePrefix), "\n")
	var parsed testPayload
	if err := json.Unmarshal([]byte(body), &parsed); err != nil {
		t.Fatalf("termination line is not valid JSON: %v: %q", err, body)
	}
	if parsed.Phase != "NeedsHuman" {
		t.Fatalf("phase = %q, want %q", parsed.Phase, "NeedsHuman")
	}
	if parsed.Result != "needs-human" {
		t.Fatalf("result = %q, want %q", parsed.Result, "needs-human")
	}
	if parsed.ExitCode != 2 {
		t.Fatalf("exit_code = %d, want 2", parsed.ExitCode)
	}
	if parsed.Outcome != "needs_decision" {
		t.Fatalf("outcome = %q, want %q", parsed.Outcome, "needs_decision")
	}
	if parsed.Reason == "" {
		t.Fatal("reason was emptied by the line-fit loop")
	}
	if !utf8.ValidString(parsed.Reason) {
		t.Fatalf("trimmed reason is not valid UTF-8: %q", parsed.Reason)
	}
	if !strings.HasSuffix(parsed.Reason, TerminationTruncationSuffix) {
		t.Fatalf("trimmed reason %q does not end with %q", parsed.Reason, TerminationTruncationSuffix)
	}
}

func TestFitTerminationLineLeavesShortReasonUntouched(t *testing.T) {
	payload := &testPayload{
		Phase:    "Verifying",
		Result:   "success",
		ExitCode: 0,
		Reason:   "short reason",
	}
	line := FitTerminationLine(payload)
	if !strings.Contains(line, `"reason":"short reason"`) {
		t.Fatalf("short reason was trimmed: %q", line)
	}
	if payload.Reason != "short reason" {
		t.Fatalf("payload reason was mutated to %q", payload.Reason)
	}
}

func TestFitTerminationLineKeepsUTF8ReasonOnShrink(t *testing.T) {
	// CJK is three UTF-8 bytes per rune and is not escaped by the JSON
	// marshaler, so a long run of it overruns the budget in raw bytes
	// and forces the line-fit loop to fire. The cut must land on a
	// rune boundary, leaving a valid-UTF-8, non-empty reason ending
	// with the truncation marker, and the line stays within the budget.
	reason := strings.Repeat("你", 1500)
	if len(reason) != 4500 {
		t.Fatalf("reason is %d bytes, want 4500", len(reason))
	}

	line := FitTerminationLine(&testPayload{
		Phase:    "Failed",
		Result:   "failure",
		ExitCode: 1,
		Reason:   reason,
	})
	if len(line) > MaxTerminationLineBytes {
		t.Fatalf("termination line is %d bytes, want <= %d", len(line), MaxTerminationLineBytes)
	}

	body := strings.TrimSuffix(strings.TrimPrefix(line, TerminationLinePrefix), "\n")
	var parsed testPayload
	if err := json.Unmarshal([]byte(body), &parsed); err != nil {
		t.Fatalf("termination line is not valid JSON: %v: %q", err, body)
	}
	if parsed.Reason == "" {
		t.Fatal("reason was emptied by the line-fit loop")
	}
	if !utf8.ValidString(parsed.Reason) {
		t.Fatalf("trimmed reason is not valid UTF-8: %q", parsed.Reason)
	}
	if !strings.HasSuffix(parsed.Reason, TerminationTruncationSuffix) {
		t.Fatalf("trimmed reason %q does not end with %q", parsed.Reason, TerminationTruncationSuffix)
	}
}

func TestFitTerminationLineFailsClosedOnNonPointer(t *testing.T) {
	// A non-pointer payload cannot have its Reason shrunk in place; the
	// helper must still produce a valid line rather than spin or
	// panic. The reason is left as-given; if the marshaled line already
	// fits, this is a no-op; if not, it falls back to the unmangled
	// marshal so the caller can still see the over-budget reason rather
	// than a half-built line.
	short := testPayload{Phase: "Verifying", Result: "success", ExitCode: 0, Reason: "ok"}
	line := FitTerminationLine(short)
	if !strings.Contains(line, `"reason":"ok"`) {
		t.Fatalf("non-pointer short reason was mangled: %q", line)
	}
}

func TestFitTerminationLineFailsClosedOnMissingReason(t *testing.T) {
	// A payload without a Reason field cannot be shrunk by the helper;
	// the unmangled MarshalTerminationLine is the safe fallback so the
	// producer still emits a handoff. The kubernetes budget may be
	// exceeded in this pathological case, but a non-empty line is
	// strictly more recoverable than nothing.
	type noReason struct {
		Phase string `json:"phase"`
	}
	line := FitTerminationLine(&noReason{Phase: "Verifying"})
	if !strings.Contains(line, `"phase":"Verifying"`) {
		t.Fatalf("missing-reason payload was mangled: %q", line)
	}
}

// escalationTestPayload mirrors a COURIER_TERMINATION producer that carries
// the escalation record of an escalated ending (#930).
type escalationTestPayload struct {
	Phase      string                      `json:"phase"`
	Result     string                      `json:"result"`
	ExitCode   int                         `json:"exit_code"`
	Reason     string                      `json:"reason"`
	Outcome    string                      `json:"outcome,omitempty"`
	Escalation *courierv1alpha1.Escalation `json:"escalation,omitempty"`
}

// TestFitTerminationLineTruncatesEscapeHeavyEscalationBrief pins the budget
// defense for #930: a brief inside the API's own raw-byte bounds can still
// push the marshaled line past the budget through JSON escaping ("<"
// becomes a six-byte \u003c escape). The fit must deliver the record with a
// truncated brief — the operator only records an escalation that passes
// ValidateEscalationBrief whole — instead of dropping it.
func TestFitTerminationLineTruncatesEscapeHeavyEscalationBrief(t *testing.T) {
	brief := courierv1alpha1.EscalationBrief{
		DecisionNeeded: strings.Repeat("<", courierv1alpha1.MaxEscalationDecisionBytes),
		AlternativesConsidered: []string{
			strings.Repeat("<", courierv1alpha1.MaxEscalationAlternativeBytes),
			strings.Repeat("<", courierv1alpha1.MaxEscalationAlternativeBytes),
			strings.Repeat("<", courierv1alpha1.MaxEscalationAlternativeBytes),
			strings.Repeat("<", courierv1alpha1.MaxEscalationAlternativeBytes),
		},
		Evidence:      strings.Repeat("<", courierv1alpha1.MaxEscalationEvidenceBytes),
		WorkCompleted: strings.Repeat("<", courierv1alpha1.MaxEscalationWorkCompletedBytes),
	}
	payload := &escalationTestPayload{
		Phase: "NeedsHuman", Result: "needs-human", ExitCode: 2,
		Reason:  "coordinator escalated an unresolved design question",
		Outcome: "escalated",
		Escalation: &courierv1alpha1.Escalation{
			Target: "design-queue",
			Brief:  brief,
		},
	}
	if len(MarshalTerminationLine(payload)) <= MaxTerminationLineBytes {
		t.Fatal("fixture brief must overrun the termination budget before the fit")
	}
	line := FitTerminationLine(payload)
	if len(line) > MaxTerminationLineBytes {
		t.Fatalf("termination line is %d bytes, want <= %d", len(line), MaxTerminationLineBytes)
	}
	if payload.Escalation == nil {
		t.Fatal("the fit dropped the escalation record instead of truncating the brief")
	}
	if payload.Escalation.Target != "design-queue" {
		t.Fatalf("escalation target = %q, want the declared target", payload.Escalation.Target)
	}
	if err := ValidateEscalationBrief(&payload.Escalation.Brief); err != nil {
		t.Fatalf("truncated brief fails the whole-record validation the operator applies: %v", err)
	}
	if payload.Escalation.Brief.DecisionNeeded != brief.DecisionNeeded {
		t.Fatalf("decisionNeeded was cut even though the cheaper fields could carry the overrun")
	}
	if len(payload.Escalation.Brief.AlternativesConsidered) == len(brief.AlternativesConsidered) &&
		payload.Escalation.Brief.WorkCompleted == brief.WorkCompleted &&
		payload.Escalation.Brief.Evidence == brief.Evidence {
		t.Fatal("the line was budgeted without any brief concession")
	}
	body := strings.TrimSuffix(strings.TrimPrefix(line, TerminationLinePrefix), "\n")
	var parsed escalationTestPayload
	if err := json.Unmarshal([]byte(body), &parsed); err != nil {
		t.Fatalf("termination line is not valid JSON: %v", err)
	}
	if parsed.Escalation == nil || strings.TrimSpace(parsed.Escalation.Brief.DecisionNeeded) == "" {
		t.Fatalf("parsed line lost the escalation record or its decision: %q", body)
	}
}

// TestFitTerminationLineKeepsADecisionPrefix pins the fitter's escalation
// regression for #930: in the worst case the overrun exceeds the decision
// field's entire raw length, and the old cut erased the decision to the
// truncation marker alone — a record that passes ValidateEscalationBrief
// but tells the escalation target nothing. The fit now keeps the longest
// prefix whose escaped form fits the budget, so the delivered decision is
// substantial and still passes the whole-record validation.
func TestFitTerminationLineKeepsADecisionPrefix(t *testing.T) {
	payload := &escalationTestPayload{
		Phase: "NeedsHuman", Result: "needs-human", ExitCode: 2,
		Reason:  strings.Repeat("<", 1200),
		Outcome: "escalated",
		Escalation: &courierv1alpha1.Escalation{
			Target: strings.Repeat("<", 253),
			Brief: courierv1alpha1.EscalationBrief{
				DecisionNeeded: strings.Repeat("<", courierv1alpha1.MaxEscalationDecisionBytes),
				AlternativesConsidered: []string{
					strings.Repeat("<", courierv1alpha1.MaxEscalationAlternativeBytes),
					strings.Repeat("<", courierv1alpha1.MaxEscalationAlternativeBytes),
					strings.Repeat("<", courierv1alpha1.MaxEscalationAlternativeBytes),
					strings.Repeat("<", courierv1alpha1.MaxEscalationAlternativeBytes),
				},
				Evidence:      strings.Repeat("<", courierv1alpha1.MaxEscalationEvidenceBytes),
				WorkCompleted: strings.Repeat("<", courierv1alpha1.MaxEscalationWorkCompletedBytes),
			},
		},
	}
	if len(MarshalTerminationLine(payload)) <= MaxTerminationLineBytes {
		t.Fatal("fixture must overrun the termination budget before the fit")
	}
	line := FitTerminationLine(payload)
	if len(line) > MaxTerminationLineBytes {
		t.Fatalf("termination line is %d bytes, want <= %d", len(line), MaxTerminationLineBytes)
	}
	if payload.Escalation == nil {
		t.Fatal("the fit dropped the escalation record")
	}
	if err := ValidateEscalationBrief(&payload.Escalation.Brief); err != nil {
		t.Fatalf("fitted brief fails the whole-record validation the operator applies: %v", err)
	}
	decision := payload.Escalation.Brief.DecisionNeeded
	if !strings.HasSuffix(decision, TerminationTruncationSuffix) {
		t.Fatalf("decision %q does not end with the truncation marker", decision)
	}
	content := strings.TrimSuffix(decision, TerminationTruncationSuffix)
	if len([]rune(content)) < 64 {
		t.Fatalf("decision kept only %d runes of content, want a substantial prefix", len([]rune(content)))
	}
}

// TestFitTerminationLineDropsEscalationRecordOnlyAsLastResort pins the
// fallback: when the overrun belongs to the record's fixed fields (an
// out-of-contract oversized target) and no brief concession can close it,
// the record gives ground to the handoff, as before.
func TestFitTerminationLineDropsEscalationRecordOnlyAsLastResort(t *testing.T) {
	payload := &escalationTestPayload{
		Phase: "NeedsHuman", Result: "needs-human", ExitCode: 2,
		Reason:  "coordinator escalated an unresolved design question",
		Outcome: "escalated",
		Escalation: &courierv1alpha1.Escalation{
			Target: strings.Repeat("t", 5000),
			Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "which queue should the worker consume?"},
		},
	}
	line := FitTerminationLine(payload)
	if payload.Escalation != nil {
		t.Fatal("an unfittable record survived the fit")
	}
	if len(line) > MaxTerminationLineBytes {
		t.Fatalf("termination line is %d bytes after dropping the record, want <= %d", len(line), MaxTerminationLineBytes)
	}
	if !strings.Contains(line, `"outcome":"escalated"`) {
		t.Fatalf("dropping the record cost the ending its outcome: %q", line)
	}
}

// TestFitTerminationLineLeavesFittingEscalationRecordUntouched pins that the
// escalation fit is a no-op for a handoff already inside the budget.
func TestFitTerminationLineLeavesFittingEscalationRecordUntouched(t *testing.T) {
	brief := courierv1alpha1.EscalationBrief{
		DecisionNeeded:         "which payment provider should the run use?",
		AlternativesConsidered: []string{"stripe", "adyen"},
		Evidence:               "the repository names both providers",
		WorkCompleted:          "the retry helper is implemented",
	}
	payload := &escalationTestPayload{
		Phase: "NeedsHuman", Result: "needs-human", ExitCode: 2,
		Reason:     "coordinator escalated an unresolved design question",
		Outcome:    "escalated",
		Escalation: &courierv1alpha1.Escalation{Target: "design-queue", Brief: brief},
	}
	line := FitTerminationLine(payload)
	if !strings.Contains(line, `"decisionNeeded":"which payment provider should the run use?"`) {
		t.Fatalf("a fitting brief was mangled: %q", line)
	}
	if !reflect.DeepEqual(payload.Escalation.Brief, brief) {
		t.Fatalf("payload brief was mutated: %+v", payload.Escalation.Brief)
	}
}

func TestShrinkTerminationReason(t *testing.T) {
	t.Run("closes a one-byte overflow", func(t *testing.T) {
		reason := strings.Repeat("a", 100)
		got := ShrinkTerminationReason(reason, 1)
		want := strings.Repeat("a", 100-len(TerminationTruncationSuffix)-1) + TerminationTruncationSuffix
		if got != want {
			t.Fatalf("ShrinkTerminationReason() = %q (%d bytes), want %q (%d bytes)", got, len(got), want, len(want))
		}
	})

	t.Run("reason at the marker floor is unchanged", func(t *testing.T) {
		reason := strings.Repeat("a", len(TerminationTruncationSuffix))
		got := ShrinkTerminationReason(reason, 1)
		if got != reason {
			t.Fatalf("ShrinkTerminationReason() = %q, want unchanged %q", got, reason)
		}
	})

	t.Run("content ending in the marker is not double-counted", func(t *testing.T) {
		reason := strings.Repeat("a", 50) + TerminationTruncationSuffix
		got := ShrinkTerminationReason(reason, 1)
		// The trailing marker is stripped before measuring, so the cut
		// applies to the 50-byte content and the marker is appended
		// exactly once.
		want := strings.Repeat("a", 50-len(TerminationTruncationSuffix)-1) + TerminationTruncationSuffix
		if got != want {
			t.Fatalf("ShrinkTerminationReason() = %q (%d bytes), want %q (%d bytes)", got, len(got), want, len(want))
		}
		if strings.HasSuffix(got, TerminationTruncationSuffix+TerminationTruncationSuffix) {
			t.Fatalf("ShrinkTerminationReason() double-appended the marker: %q", got)
		}
	})

	// The fitter's escalation regression for #930: an escape-heavy field
	// whose escaped overrun exceeds its entire raw length must still keep
	// the longest prefix that fits, never collapse to the marker alone
	// when a substantial prefix would fit. The cut is measured in escaped
	// bytes: 200 "<" are 200 raw but 1200 escaped bytes.
	t.Run("escape-heavy field keeps the longest fitting prefix", func(t *testing.T) {
		reason := strings.Repeat("<", 200)
		got := ShrinkTerminationReason(reason, 1000)
		if !strings.HasSuffix(got, TerminationTruncationSuffix) {
			t.Fatalf("ShrinkTerminationReason() = %q, want the truncation marker", got)
		}
		content := strings.TrimSuffix(got, TerminationTruncationSuffix)
		if runes := len([]rune(content)); runes < 20 {
			t.Fatalf("kept content = %d runes, want a substantial prefix", runes)
		}
		// The kept prefix is maximal: a smaller overflow keeps more.
		if longer := ShrinkTerminationReason(reason, 999); len(longer) <= len(got) {
			t.Fatalf("a smaller overflow (999) kept no more content than a larger one (1000)")
		}
	})
}

func TestProviderResetSeconds(t *testing.T) {
	horizon := int64(ProviderResetHorizon / time.Second)
	for _, tc := range []struct {
		name       string
		resetAfter time.Duration
		want       int64
	}{
		{name: "no hint", resetAfter: 0},
		{name: "negative hint", resetAfter: -time.Minute},
		{name: "sub-second rounds up", resetAfter: time.Millisecond, want: 1},
		{name: "whole seconds", resetAfter: 40 * time.Minute, want: 2400},
		{name: "remainder rounds up", resetAfter: 90*time.Second + time.Millisecond, want: 91},
		{name: "horizon boundary", resetAfter: ProviderResetHorizon, want: horizon},
		{name: "beyond the horizon clamps", resetAfter: 48 * time.Hour, want: horizon},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ProviderResetSeconds(tc.resetAfter); got != tc.want {
				t.Fatalf("ProviderResetSeconds(%v) = %d, want %d", tc.resetAfter, got, tc.want)
			}
		})
	}
}
