package main

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	courierlog "github.com/misospace/courier/internal/log"
)

// The escalated handoff (#930): an escalated run parks for a human like any
// other decision and carries the escalation record the operator routes to the
// lane's declared target — the target and the coordinator's bounded brief.
// The operator stamps the incarnation fence and the instant; the control
// never claims them.

func TestTerminationForEscalatedEndingCarriesTheEscalationRecord(t *testing.T) {
	brief := &courierv1alpha1.EscalationBrief{
		DecisionNeeded:         "Which payment provider should the run use?",
		AlternativesConsidered: []string{"stripe", "adyen"},
		Evidence:               "the repository names both providers",
		WorkCompleted:          "the retry helper is implemented",
	}
	payload := terminationFor(executor.HarnessResult{
		Outcome:    executor.OutcomeEscalated,
		Kind:       courierv1alpha1.NativeResultEscalated,
		Reason:     "the coordinator escalated an unresolved design question",
		Escalation: brief,
	}, "design-queue")
	if payload.Phase != "NeedsHuman" || payload.Result != "needs-human" || payload.ExitCode != 2 {
		t.Fatalf("payload = %+v, want the human-decision ending", payload)
	}
	if payload.Outcome != string(executor.OutcomeEscalated) {
		t.Fatalf("payload outcome = %q, want %q", payload.Outcome, executor.OutcomeEscalated)
	}
	if payload.ResultKind != string(courierv1alpha1.NativeResultEscalated) {
		t.Fatalf("payload result kind = %q, want %q", payload.ResultKind, courierv1alpha1.NativeResultEscalated)
	}
	if payload.Category != string(courierv1alpha1.TerminalDiagnosticCategoryEscalated) {
		t.Fatalf("payload category = %q, want %q", payload.Category, courierv1alpha1.TerminalDiagnosticCategoryEscalated)
	}
	if payload.Escalation == nil {
		t.Fatal("payload carries no escalation record")
	}
	if payload.Escalation.Target != "design-queue" {
		t.Fatalf("escalation target = %q, want the lane's declared target", payload.Escalation.Target)
	}
	if payload.Escalation.Brief.DecisionNeeded != brief.DecisionNeeded {
		t.Fatalf("escalation brief = %+v, want the declared brief", payload.Escalation.Brief)
	}
	if payload.Escalation.CoordinatorPodUID != "" || !payload.Escalation.At.IsZero() {
		t.Fatalf("escalation record claims the operator's fence or instant: %+v", payload.Escalation)
	}
	line, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"escalation"`, `"target":"design-queue"`, `"decisionNeeded":"Which payment provider should the run use?"`, `"alternativesConsidered":["stripe","adyen"]`} {
		if !strings.Contains(string(line), want) {
			t.Fatalf("handoff line %s omits %s", line, want)
		}
	}
}

// TestTerminationForEscalatedFallbackMatchesNeedsDecision pins that a run
// whose lane grants no escalation target hands off exactly today's
// needs-decision handoff: the same phase, result, exit code, outcome, result
// kind, and no escalation record.
func TestTerminationForEscalatedFallbackMatchesNeedsDecision(t *testing.T) {
	fallback := terminationFor(executor.HarnessResult{
		Outcome: executor.OutcomeNeedsDecision,
		Kind:    courierv1alpha1.NativeResultNeedsHuman,
		Reason:  "Which payment provider should the run use?",
	}, "")
	ordinary := terminationFor(executor.HarnessResult{
		Outcome: executor.OutcomeNeedsDecision,
		Kind:    courierv1alpha1.NativeResultNeedsHuman,
		Reason:  "Which payment provider should the run use?",
	}, "")
	if fallback.Phase != ordinary.Phase || fallback.Result != ordinary.Result ||
		fallback.ExitCode != ordinary.ExitCode || fallback.Outcome != ordinary.Outcome ||
		fallback.ResultKind != ordinary.ResultKind || fallback.Category != ordinary.Category {
		t.Fatalf("fallback handoff = %+v, want the needs-decision handoff %+v", fallback, ordinary)
	}
	if fallback.Escalation != nil {
		t.Fatalf("a lane with no escalation target carried an escalation record: %+v", fallback.Escalation)
	}
}

// TestEscalatedHandoffTruncatesEscapeHeavyBriefInsteadOfDropping pins the
// budget defense for #930: a brief inside the API's own bounds whose JSON
// escaping overruns the kubelet budget must reach the operator as a
// truncated record, never as a NeedsHuman park with no status.escalation
// and no brief for the source. The handoff line is rendered through exactly
// the shared fit path handoff() uses.
func TestEscalatedHandoffTruncatesEscapeHeavyBriefInsteadOfDropping(t *testing.T) {
	esc := "<"
	brief := &courierv1alpha1.EscalationBrief{
		DecisionNeeded: strings.Repeat(esc, courierv1alpha1.MaxEscalationDecisionBytes),
		AlternativesConsidered: []string{
			strings.Repeat(esc, courierv1alpha1.MaxEscalationAlternativeBytes),
			strings.Repeat(esc, courierv1alpha1.MaxEscalationAlternativeBytes),
			strings.Repeat(esc, courierv1alpha1.MaxEscalationAlternativeBytes),
			strings.Repeat(esc, courierv1alpha1.MaxEscalationAlternativeBytes),
		},
		Evidence:      strings.Repeat(esc, courierv1alpha1.MaxEscalationEvidenceBytes),
		WorkCompleted: strings.Repeat(esc, courierv1alpha1.MaxEscalationWorkCompletedBytes),
	}
	payload := terminationFor(executor.HarnessResult{
		Outcome:    executor.OutcomeEscalated,
		Kind:       courierv1alpha1.NativeResultEscalated,
		Reason:     "coordinator escalated an unresolved design question",
		Escalation: brief,
	}, "design-queue")
	if len(executor.MarshalTerminationLine(payload)) <= executor.MaxTerminationLineBytes {
		t.Fatal("fixture brief must overrun the termination budget before the fit")
	}
	line := executor.FitTerminationLine(&payload)
	if len(line) > executor.MaxTerminationLineBytes {
		t.Fatalf("termination line is %d bytes, want <= %d", len(line), executor.MaxTerminationLineBytes)
	}
	if payload.Escalation == nil {
		t.Fatal("the fit dropped the escalation record instead of truncating the brief")
	}
	if payload.Escalation.Target != "design-queue" {
		t.Fatalf("escalation target = %q, want the lane's declared target", payload.Escalation.Target)
	}
	if err := executor.ValidateEscalationBrief(&payload.Escalation.Brief); err != nil {
		t.Fatalf("truncated brief fails the whole-record validation the operator applies: %v", err)
	}
	body := strings.TrimSuffix(strings.TrimPrefix(line, executor.TerminationLinePrefix), "\n")
	var parsed struct {
		Escalation *courierv1alpha1.Escalation `json:"escalation"`
	}
	if err := json.Unmarshal([]byte(body), &parsed); err != nil {
		t.Fatalf("termination line is not valid JSON: %v", err)
	}
	if parsed.Escalation == nil || strings.TrimSpace(parsed.Escalation.Brief.DecisionNeeded) == "" {
		t.Fatalf("parsed line lost the escalation record or its decision: %q", body)
	}
}

// TestEscalatedHandoffKeepsBriefWholeWhenReasonAbsorbsOverflow pins the
// other half of the budget defense: when the reason alone can bring an
// over-budget line back inside it, the brief survives untouched and the
// record is never dropped for an overrun the reason could carry.
func TestEscalatedHandoffKeepsBriefWholeWhenReasonAbsorbsOverflow(t *testing.T) {
	brief := &courierv1alpha1.EscalationBrief{
		DecisionNeeded: "which payment provider should the run use?",
		Evidence:       "the repository names both providers",
	}
	escalating := terminationFor(executor.HarnessResult{
		Outcome:    executor.OutcomeEscalated,
		Kind:       courierv1alpha1.NativeResultEscalated,
		Reason:     strings.Repeat("&", executor.MaxTerminationLineBytes),
		Escalation: brief,
	}, "design-queue")
	line := executor.FitTerminationLine(&escalating)
	if len(line) > executor.MaxTerminationLineBytes {
		t.Fatalf("termination line is %d bytes, want <= %d", len(line), executor.MaxTerminationLineBytes)
	}
	if escalating.Escalation == nil {
		t.Fatal("the line fit dropped the escalation record although the reason could absorb the overrun")
	}
	if !reflect.DeepEqual(escalating.Escalation.Brief, *brief) {
		t.Fatalf("brief was mangled although the reason could absorb the overrun: %+v", escalating.Escalation.Brief)
	}
}

// TestEscalatedHandoffFitsTheTerminationBudget pins that a brief at the API's
// own bounds still fits the kubelet termination-message budget, so the handoff
// is never lost to truncation.
func TestEscalatedHandoffFitsTheTerminationBudget(t *testing.T) {
	brief := &courierv1alpha1.EscalationBrief{
		DecisionNeeded:         strings.Repeat("d", courierv1alpha1.MaxEscalationDecisionBytes),
		AlternativesConsidered: []string{strings.Repeat("a", courierv1alpha1.MaxEscalationAlternativeBytes), strings.Repeat("b", courierv1alpha1.MaxEscalationAlternativeBytes), strings.Repeat("c", courierv1alpha1.MaxEscalationAlternativeBytes), strings.Repeat("e", courierv1alpha1.MaxEscalationAlternativeBytes)},
		Evidence:               strings.Repeat("v", courierv1alpha1.MaxEscalationEvidenceBytes),
		WorkCompleted:          strings.Repeat("w", courierv1alpha1.MaxEscalationWorkCompletedBytes),
	}
	payload := terminationFor(executor.HarnessResult{
		Outcome:    executor.OutcomeEscalated,
		Kind:       courierv1alpha1.NativeResultEscalated,
		Reason:     "the coordinator escalated an unresolved design question",
		Escalation: brief,
	}, strings.Repeat("t", 253))
	line := executor.MarshalTerminationLine(payload)
	if len(line) > executor.MaxTerminationLineBytes {
		t.Fatalf("handoff line is %d bytes, want <= %d", len(line), executor.MaxTerminationLineBytes)
	}
}

// TestTerminationForEscalatedBriefRedactsRegisteredCredentials pins the
// security boundary for #930: the brief is model text, so a registered
// credential quoted into any of its fields — including each alternative —
// must be redacted before the record reaches the handoff line, the persisted
// terminal result, or the source report. The lane's target is operator
// configuration and survives untouched.
func TestTerminationForEscalatedBriefRedactsRegisteredCredentials(t *testing.T) {
	const synthetic = "synthetic-forge-token-0123456789abcdef"
	t.Setenv("SYNTHETIC_FORGE_TOKEN", synthetic)
	brief := &courierv1alpha1.EscalationBrief{
		DecisionNeeded:         "which credential should the run use? " + synthetic,
		AlternativesConsidered: []string{"rotate " + synthetic, "revoke " + synthetic},
		Evidence:               "the trace shows " + synthetic,
		WorkCompleted:          "verified against " + synthetic,
	}
	payload := terminationFor(executor.HarnessResult{
		Outcome:    executor.OutcomeEscalated,
		Kind:       courierv1alpha1.NativeResultEscalated,
		Reason:     "the coordinator escalated an unresolved design question",
		Escalation: brief,
	}, "design-queue")
	if payload.Escalation == nil {
		t.Fatal("payload carries no escalation record")
	}
	if payload.Escalation.Target != "design-queue" {
		t.Fatalf("escalation target = %q, want the lane's declared target", payload.Escalation.Target)
	}
	line := executor.MarshalTerminationLine(payload)
	if strings.Contains(line, synthetic) {
		t.Fatalf("handoff line retains the credential: %s", line)
	}
	if !strings.Contains(line, courierlog.RedactedPlaceholder) {
		t.Fatalf("handoff line lost the redaction placeholder: %s", line)
	}
	if err := executor.ValidateEscalationBrief(&payload.Escalation.Brief); err != nil {
		t.Fatalf("redacted brief fails the whole-record validation the operator applies: %v", err)
	}
}
