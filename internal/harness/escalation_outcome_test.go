package harness

import (
	"context"
	"strings"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	courierlog "github.com/misospace/courier/internal/log"
)

// The escalated outcome (#930): the coordinator hands an unresolved design
// question to the lane's escalation target with a bounded brief. The lane
// decides whether escalation exists at all — a lane that grants no target
// parks the run as an ordinary human decision.

const escalationDecision = "Which payment provider should the run use?"

// escalationInvocation is the run's invocation with the lane's declared
// escalation target, or without one when the target is empty.
func escalationInvocation(target string) executor.Invocation {
	invocation := testInvocation()
	if target != "" {
		invocation.Escalation = &courierv1alpha1.EscalationPolicy{Target: target}
	}
	return invocation
}

// escalationCoordinator is a coordinator with the seams finish needs.
func escalationCoordinator(t *testing.T) *Coordinator {
	t.Helper()
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: &Gateway{BaseURL: "http://gateway.invalid"},
		Bindings:  testBindings(),
		Publisher: &mockPublisher{},
		Status:    NewStatusReporter(&recordingStatusTransport{}, testControlUID, testWorkerUID, 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	return coordinator
}

// TestParseOutcomeAcceptsEscalatedDeclaration pins that a valid escalated
// declaration parses and hands back its bounded brief.
func TestParseOutcomeAcceptsEscalatedDeclaration(t *testing.T) {
	declaration := `{"outcome":"escalated","escalation":{"decisionNeeded":"Which payment provider should the run use?","alternativesConsidered":["stripe","adyen"],"evidence":"the repository names both providers","workCompleted":"the retry helper is implemented"}}`
	outcome, _, _, brief, _, err := parseOutcome(declaration, courierv1alpha1.ModeResolveIssue)
	if err != nil {
		t.Fatalf("parseOutcome: %v", err)
	}
	if outcome != executor.OutcomeEscalated {
		t.Fatalf("outcome = %q, want %q", outcome, executor.OutcomeEscalated)
	}
	if brief == nil {
		t.Fatal("parseOutcome returned no escalation brief")
	}
	if brief.DecisionNeeded != escalationDecision {
		t.Fatalf("brief decision = %q, want %q", brief.DecisionNeeded, escalationDecision)
	}
	if len(brief.AlternativesConsidered) != 2 || brief.AlternativesConsidered[0] != "stripe" {
		t.Fatalf("brief alternatives = %v", brief.AlternativesConsidered)
	}
	if brief.Evidence != "the repository names both providers" || brief.WorkCompleted != "the retry helper is implemented" {
		t.Fatalf("brief = %#v", brief)
	}
}

// TestParseOutcomeRejectsMalformedEscalationBrief pins that a brief without
// the decision it must settle, and a brief past the API's bounds, make the
// whole declaration invalid — never a truncated escalation.
func TestParseOutcomeRejectsMalformedEscalationBrief(t *testing.T) {
	tests := []struct {
		name        string
		declaration string
	}{
		{"no decision", `{"outcome":"escalated","escalation":{"evidence":"the repository names both providers"}}`},
		{"blank decision", `{"outcome":"escalated","escalation":{"decisionNeeded":"   "}}`},
		{"no brief", `{"outcome":"escalated"}`},
		{"over-bound decision", `{"outcome":"escalated","escalation":{"decisionNeeded":"` + strings.Repeat("d", 513) + `"}}`},
		{"too many alternatives", `{"outcome":"escalated","escalation":{"decisionNeeded":"d","alternativesConsidered":["a","b","c","d","e"]}}`},
		{"over-bound alternative", `{"outcome":"escalated","escalation":{"decisionNeeded":"d","alternativesConsidered":["` + strings.Repeat("a", 129) + `"]}}`},
		{"over-bound evidence", `{"outcome":"escalated","escalation":{"decisionNeeded":"d","evidence":"` + strings.Repeat("e", 513) + `"}}`},
		{"over-bound work completed", `{"outcome":"escalated","escalation":{"decisionNeeded":"d","workCompleted":"` + strings.Repeat("w", 513) + `"}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, _, _, brief, _, err := parseOutcome(tt.declaration, courierv1alpha1.ModeResolveIssue); err == nil {
				t.Fatalf("parseOutcome accepted %s, want the declaration refused", tt.declaration)
			} else if brief != nil {
				t.Fatalf("parseOutcome returned a brief for a refused declaration: %#v", brief)
			}
		})
	}
}

// TestFinishEscalatedWithLaneTargetProducesTheEscalatedEnding pins the
// escalate ending: the run produces the escalated kind and outcome and
// carries the brief for the lane's target.
func TestFinishEscalatedWithLaneTargetProducesTheEscalatedEnding(t *testing.T) {
	coordinator := escalationCoordinator(t)
	brief := &courierv1alpha1.EscalationBrief{
		DecisionNeeded:         escalationDecision,
		AlternativesConsidered: []string{"stripe"},
		Evidence:               "the repository names both providers",
	}
	result := coordinator.finish(context.Background(), escalationInvocation("design-queue"), executor.OutcomeEscalated, "", "summary", nil, nil, brief)
	if result.Kind != courierv1alpha1.NativeResultEscalated {
		t.Fatalf("result kind = %q, want %q", result.Kind, courierv1alpha1.NativeResultEscalated)
	}
	if result.Outcome != executor.OutcomeEscalated {
		t.Fatalf("result outcome = %q, want %q", result.Outcome, executor.OutcomeEscalated)
	}
	if result.Escalation == nil || result.Escalation.DecisionNeeded != escalationDecision {
		t.Fatalf("result escalation = %#v, want the declared brief", result.Escalation)
	}
	if strings.Contains(result.Reason, escalationDecision) {
		t.Fatalf("reason carries the model's decision text: %q", result.Reason)
	}
}

// TestFinishEscalatedWithoutLaneTargetRedactsTheFallbackReason pins #930 on
// the native no-target fallback: the brief's decision travels as the reason
// into the handoff line and the termination file, so a registered credential
// quoted into it must not survive there.
func TestFinishEscalatedWithoutLaneTargetRedactsTheFallbackReason(t *testing.T) {
	const synthetic = "synthetic-fallback-credential-930"
	escalationReasonRedactor.Register(synthetic)
	coordinator := escalationCoordinator(t)
	brief := &courierv1alpha1.EscalationBrief{DecisionNeeded: "which credential should the run use? " + synthetic}
	result := coordinator.finish(context.Background(), escalationInvocation(""), executor.OutcomeEscalated, "", "summary", nil, nil, brief)
	if strings.Contains(result.Reason, synthetic) {
		t.Fatalf("fallback reason retains the credential: %q", result.Reason)
	}
	if !strings.Contains(result.Reason, courierlog.RedactedPlaceholder) {
		t.Fatalf("fallback reason lost the redaction placeholder: %q", result.Reason)
	}
}

// TestFinishEscalatedWithoutLaneTargetParksAsNeedsHuman pins the lane gate: a
// lane that grants no escalation target produces today's human-decision
// ending — the same kind and outcome a needs_decision declaration produces,
// with the brief's decision as the reason.
func TestFinishEscalatedWithoutLaneTargetParksAsNeedsHuman(t *testing.T) {
	coordinator := escalationCoordinator(t)
	brief := &courierv1alpha1.EscalationBrief{DecisionNeeded: escalationDecision}
	result := coordinator.finish(context.Background(), escalationInvocation(""), executor.OutcomeEscalated, "", "summary", nil, nil, brief)
	if result.Kind != courierv1alpha1.NativeResultNeedsHuman {
		t.Fatalf("result kind = %q, want %q", result.Kind, courierv1alpha1.NativeResultNeedsHuman)
	}
	if result.Outcome != executor.OutcomeNeedsDecision {
		t.Fatalf("result outcome = %q, want %q", result.Outcome, executor.OutcomeNeedsDecision)
	}
	if result.Reason != escalationDecision {
		t.Fatalf("result reason = %q, want the declared decision", result.Reason)
	}
	if result.Escalation != nil {
		t.Fatalf("a lane with no escalation target carried an escalation brief: %#v", result.Escalation)
	}

	decision := coordinator.finish(context.Background(), testInvocation(), executor.OutcomeNeedsDecision, "", "summary", nil, nil, nil)
	if decision.Kind != result.Kind || decision.Outcome != result.Outcome {
		t.Fatalf("fallback ending = %+v, want the needs-decision ending %+v", result, decision)
	}
}
