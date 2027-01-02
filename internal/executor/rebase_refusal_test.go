package executor

import (
	"strings"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

func TestRebaseRefusalNoteDecision(t *testing.T) {
	refusal := &courierv1alpha1.RebaseRefusalEvidence{
		Kind:               "nonmechanical_conflict",
		ConflictingFiles:   []string{"code.go"},
		Explanation:        "the conflicts need a decision a mechanical rule cannot make; no side was picked",
		BaseRef:            "main",
		ExpectedRemoteHead: "abc123",
	}
	want := "**Courier could not rebase this pull request mechanically** (run run-1)\n\n" +
		"- Base: `main`\n" +
		"- Conflicting files: `code.go`\n" +
		"- Expected head: `abc123`\n" +
		"- Reason: the conflicts need a decision a mechanical rule cannot make; no side was picked\n" +
		"\nThe pull request branch was left untouched; a human decision is required."
	if got := RebaseRefusalNote("run-1", refusal, false); got != want {
		t.Fatalf("note = %q, want %q", got, want)
	}
}

func TestRebaseRefusalNoteOversizedInput(t *testing.T) {
	refusal := &courierv1alpha1.RebaseRefusalEvidence{
		Kind:               "nonmechanical_conflict",
		ConflictingFiles:   []string{"big.go"},
		Explanation:        `conflicted file "big.go" is 70000 bytes, over the 65536-byte model prompt bound; the conflict needs a full-context worker`,
		BaseRef:            "main",
		ExpectedRemoteHead: "abc123",
	}
	note := RebaseRefusalNote("run-1", refusal, true)
	for _, required := range []string{"run-1", "main", "big.go", "abc123", "full-context worker", "left untouched", "needs full-context repair"} {
		if !strings.Contains(note, required) {
			t.Fatalf("note missing %q:\n%s", required, note)
		}
	}
	for _, forbidden := range []string{"a human decision is required", "has started", "a worker started", "will handle", "is handling", "routed to"} {
		if strings.Contains(note, forbidden) {
			t.Fatalf("note contains forbidden %q:\n%s", forbidden, note)
		}
	}
}

func TestRebaseRefusalNoteMissingDetail(t *testing.T) {
	for _, note := range []string{
		RebaseRefusalNote("run-1", nil, false),
		RebaseRefusalNote("run-1", &courierv1alpha1.RebaseRefusalEvidence{Kind: "nonmechanical_conflict"}, false),
	} {
		if !strings.Contains(note, "left untouched") || !strings.Contains(note, "does not identify a concrete decision") {
			t.Fatalf("note = %q, want the neutral closing", note)
		}
		if strings.Contains(note, "a human decision is required") {
			t.Fatalf("note = %q, must not request a human decision", note)
		}
	}
	if note := RebaseRefusalNote("run-1", nil, true); !strings.Contains(note, "needs full-context repair") || strings.Contains(note, "a human decision is required") {
		t.Fatalf("nil refusal with the oversized verdict note = %q, want the full-context closing", note)
	}
	note := RebaseRefusalNote("run-1", &courierv1alpha1.RebaseRefusalEvidence{Kind: "nonmechanical_conflict"}, false)
	for _, absent := range []string{"- Base:", "- Conflicting files:", "- Expected head:", "- Reason:"} {
		if strings.Contains(note, absent) {
			t.Fatalf("note contains field line %q:\n%s", absent, note)
		}
	}
}

func TestRebaseRefusalNoteCheckFailureDoesNotRequestDecision(t *testing.T) {
	refusal := &courierv1alpha1.RebaseRefusalEvidence{
		Kind:        "nonmechanical_conflict",
		Explanation: "bounded Go build failed on a PR-touched path: code.go:3:1: syntax error",
		BaseRef:     "main",
	}
	note := RebaseRefusalNote("run-1", refusal, false)
	if !strings.Contains(note, "does not identify a concrete decision") {
		t.Fatalf("note = %q, want the neutral closing", note)
	}
	if strings.Contains(note, "a human decision is required") {
		t.Fatalf("note = %q, must not request a human decision for a check failure", note)
	}
}
