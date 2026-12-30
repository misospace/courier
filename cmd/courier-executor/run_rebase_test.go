package main

import (
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/rebase"
)

func TestRebaseFailureEnding(t *testing.T) {
	for _, tt := range []struct {
		name     string
		outcome  rebase.Result
		category courierv1alpha1.TerminalDiagnosticCategory
		handoff  bool
	}{
		{name: "retryable unavailable", outcome: rebase.Result{Outcome: rebase.OutcomeFailed, ResolverUnavailable: true, ResolverRetryable: true}, category: terminalCategoryProviderUnavailable, handoff: true},
		{name: "retryable after delta", outcome: rebase.Result{Outcome: rebase.OutcomeFailed, ResolverUnavailable: true, ResolverRetryable: true, ResolverStarted: true}, category: terminalCategoryModelTransportError},
		{name: "non-retryable unavailable", outcome: rebase.Result{Outcome: rebase.OutcomeFailed, ResolverUnavailable: true}, category: terminalCategoryModelTransportError},
		{name: "plain failure", outcome: rebase.Result{Outcome: rebase.OutcomeFailed}, category: terminalCategoryUnknown},
	} {
		t.Run(tt.name, func(t *testing.T) {
			category, handoff := rebaseFailureEnding(tt.outcome)
			if category != tt.category || handoff != tt.handoff {
				t.Fatalf("rebaseFailureEnding(%+v) = (%q, %v), want (%q, %v)", tt.outcome, category, handoff, tt.category, tt.handoff)
			}
		})
	}
}
