package executor

import (
	"strings"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	courierlog "github.com/misospace/courier/internal/log"
)

// The escalation brief is model text (#930): every field passes through the
// run's trusted redaction policy before it reaches the handoff line, the
// durable status.escalation, or the source report. These tests pin that the
// policy removes registered credentials from every field — including each
// alternative — and that the redacted brief still passes the whole-record
// validation the operator applies.

func TestRedactEscalationBriefRemovesRegisteredCredentials(t *testing.T) {
	red := courierlog.NewRedactor()
	const secret = "synthetic-provider-key-0123456789"
	red.Register(secret)
	brief := &courierv1alpha1.EscalationBrief{
		DecisionNeeded:         "which credential should the run use? " + secret,
		AlternativesConsidered: []string{"rotate " + secret, "revoke " + secret},
		Evidence:               "the trace shows " + secret,
		WorkCompleted:          "verified against " + secret,
	}
	got := RedactEscalationBrief(red, brief)
	if strings.Contains(got.DecisionNeeded, secret) || strings.Contains(got.Evidence, secret) || strings.Contains(got.WorkCompleted, secret) {
		t.Fatalf("redacted brief retains the credential: %+v", got)
	}
	for _, alternative := range got.AlternativesConsidered {
		if strings.Contains(alternative, secret) {
			t.Fatalf("redacted brief retains the credential in an alternative: %+v", got)
		}
	}
	if !strings.Contains(got.DecisionNeeded, courierlog.RedactedPlaceholder) {
		t.Fatalf("redacted decision lost the placeholder: %q", got.DecisionNeeded)
	}
	if len(got.AlternativesConsidered) != 2 {
		t.Fatalf("alternatives = %d, want both redacted alternatives", len(got.AlternativesConsidered))
	}
	if err := ValidateEscalationBrief(got); err != nil {
		t.Fatalf("redacted brief fails the whole-record validation: %v", err)
	}
	// The input is never mutated: the producer keeps the declaration it read.
	if !strings.Contains(brief.DecisionNeeded, secret) {
		t.Fatal("RedactEscalationBrief mutated its input brief")
	}
}

// TestRedactEscalationBriefCatchesUnregisteredCredentialShapes pins the
// defense-in-depth half of the policy: a well-known credential shape is
// redacted even when nothing registered it.
func TestRedactEscalationBriefCatchesUnregisteredCredentialShapes(t *testing.T) {
	red := courierlog.NewRedactor()
	const token = "ghp_synthetic0123456789abcdef0123456789abcdef"
	brief := &courierv1alpha1.EscalationBrief{
		DecisionNeeded: "the run found " + token + " in the trace",
	}
	got := RedactEscalationBrief(red, brief)
	if strings.Contains(got.DecisionNeeded, token) {
		t.Fatalf("redacted brief retains an unregistered credential shape: %q", got.DecisionNeeded)
	}
}

// TestRedactEscalationBriefBoundsFieldsAfterRedaction pins the bound defense:
// the redaction placeholder is longer than a short registered secret, so a
// field at the API's own bound can overflow after redaction. The helper cuts
// the field back at a UTF-8 boundary, and the result passes the whole-record
// validation the operator applies.
func TestRedactEscalationBriefBoundsFieldsAfterRedaction(t *testing.T) {
	red := courierlog.NewRedactor()
	const shortSecret = "abcd1234" // 8 bytes: the shortest registerable secret.
	red.Register(shortSecret)
	// Each field sits exactly at its bound before redaction and grows when
	// the secret becomes the ten-byte placeholder. The secret leads the field
	// so the cut takes the filler, never the placeholder.
	multibyte := "é" // two bytes per rune: a cut must never split one.
	brief := &courierv1alpha1.EscalationBrief{
		DecisionNeeded:         shortSecret + strings.Repeat(multibyte, (courierv1alpha1.MaxEscalationDecisionBytes-len(shortSecret))/2),
		AlternativesConsidered: []string{shortSecret + strings.Repeat("a", courierv1alpha1.MaxEscalationAlternativeBytes-len(shortSecret))},
		Evidence:               shortSecret + strings.Repeat("e", courierv1alpha1.MaxEscalationEvidenceBytes-len(shortSecret)),
		WorkCompleted:          shortSecret + strings.Repeat("w", courierv1alpha1.MaxEscalationWorkCompletedBytes-len(shortSecret)),
	}
	if err := ValidateEscalationBrief(brief); err != nil {
		t.Fatalf("fixture brief must be valid before redaction: %v", err)
	}
	got := RedactEscalationBrief(red, brief)
	if err := ValidateEscalationBrief(got); err != nil {
		t.Fatalf("redacted brief fails the bound validation: %v", err)
	}
	if len(got.DecisionNeeded) > courierv1alpha1.MaxEscalationDecisionBytes {
		t.Fatalf("decisionNeeded = %d bytes, want <= %d", len(got.DecisionNeeded), courierv1alpha1.MaxEscalationDecisionBytes)
	}
	if !strings.Contains(got.DecisionNeeded, courierlog.RedactedPlaceholder) {
		t.Fatalf("bounded decision lost the placeholder: %q", got.DecisionNeeded)
	}
	for _, field := range []string{got.Evidence, got.WorkCompleted, got.AlternativesConsidered[0]} {
		if strings.Contains(field, shortSecret) {
			t.Fatalf("bounded field retains the credential: %q", field)
		}
	}
}

// TestRedactEscalationBriefLeavesCleanBriefIntact pins that a brief without
// credentials passes through unchanged, and a nil brief stays nil.
func TestRedactEscalationBriefLeavesCleanBriefIntact(t *testing.T) {
	red := courierlog.NewRedactor()
	brief := &courierv1alpha1.EscalationBrief{
		DecisionNeeded:         "Which payment provider should the run use?",
		AlternativesConsidered: []string{"stripe", "adyen"},
		Evidence:               "the repository names both providers",
		WorkCompleted:          "the retry helper is implemented",
	}
	got := RedactEscalationBrief(red, brief)
	if got.DecisionNeeded != brief.DecisionNeeded || got.Evidence != brief.Evidence || got.WorkCompleted != brief.WorkCompleted {
		t.Fatalf("clean brief was mangled: %+v", got)
	}
	if len(got.AlternativesConsidered) != len(brief.AlternativesConsidered) {
		t.Fatalf("alternatives = %v, want %v", got.AlternativesConsidered, brief.AlternativesConsidered)
	}
	for i := range brief.AlternativesConsidered {
		if got.AlternativesConsidered[i] != brief.AlternativesConsidered[i] {
			t.Fatalf("alternative %d = %q, want %q", i, got.AlternativesConsidered[i], brief.AlternativesConsidered[i])
		}
	}
	if RedactEscalationBrief(red, nil) != nil {
		t.Fatal("nil brief must stay nil")
	}
}
