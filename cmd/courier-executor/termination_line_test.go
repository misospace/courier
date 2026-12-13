package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// maxBoundEscapeHeavyRefusal builds the largest refusal the executor's
// per-field bounds allow — 20 file entries at 200 characters, a 1000-character
// explanation, and the ref/head caps — every value escape-heavy, because each
// <, > and & marshals to a six-byte \uXXXX escape. Serialized whole, it is
// several times the Kubernetes termination-message budget.
func maxBoundEscapeHeavyRefusal() *courierv1alpha1.RebaseRefusalEvidence {
	files := make([]string, 20)
	for i := range files {
		files[i] = strings.Repeat("x<>", 66) + "xy"
	}
	return &courierv1alpha1.RebaseRefusalEvidence{
		Kind:               "nonmechanical_conflict",
		ConflictingFiles:   files,
		Explanation:        strings.Repeat("<>&", 333) + "&",
		BaseRef:            strings.Repeat("v<1>", 40),
		ExpectedRemoteHead: strings.Repeat("<ab>", 20),
	}
}

// The per-field refusal bounds alone overflow the serialized handoff: 20
// 200-character escape-heavy paths plus the explanation marshal to far more
// than the Kubernetes termination-message budget, so kubelet would truncate
// the JSON and the controller would lose the entire trusted refusal. The
// writer must fit the actual serialized line — dropping optional refusal
// detail as needed — while preserving the typed kind and the core termination
// fields, and the written line must satisfy the controller's parse acceptance
// (prefix, valid JSON, matching exit code, valid phase/result pairing).
func TestEmitTerminationFitsMaxBoundEscapeHeavyRefusal(t *testing.T) {
	file := filepath.Join(t.TempDir(), "termination")
	var out bytes.Buffer
	emitTermination(&out, config{TerminationFile: file}, termination{
		Phase:         "NeedsHuman",
		Result:        "needs-human",
		ExitCode:      exitNeedsHuman,
		Reason:        "semantic conflict in code.go",
		Outcome:       outcomeNeedsDecision,
		Category:      terminalCategoryNeedsDecision,
		RebaseRefusal: maxBoundEscapeHeavyRefusal(),
	})

	written, err := os.ReadFile(file)
	if err != nil {
		t.Fatalf("reading the termination file: %v", err)
	}
	if len(written) > maxTerminationLineBytes {
		t.Fatalf("termination file is %d bytes, want <= %d", len(written), maxTerminationLineBytes)
	}
	if out.String() != string(written) {
		t.Fatal("the stdout handoff and the termination file disagree")
	}
	line := strings.TrimSuffix(string(written), "\n")
	if !strings.HasPrefix(line, terminationLinePrefix) {
		t.Fatalf("termination line lacks the handoff prefix: %q", line)
	}

	var parsed termination
	if err := json.Unmarshal([]byte(strings.TrimPrefix(line, terminationLinePrefix)), &parsed); err != nil {
		t.Fatalf("termination line is not valid JSON: %v: %q", err, line)
	}
	// The controller's parse acceptance for this ending: matching exit code
	// and the valid NeedsHuman/needs-human pairing.
	if parsed.ExitCode != exitNeedsHuman || parsed.Phase != "NeedsHuman" || parsed.Result != "needs-human" {
		t.Fatalf("handoff core fields = %+v, want the NeedsHuman semantic-conflict ending", parsed)
	}
	if parsed.Outcome != outcomeNeedsDecision || parsed.Category != terminalCategoryNeedsDecision {
		t.Fatalf("handoff outcome/category = %q/%q, want the declared needs-decision ending", parsed.Outcome, parsed.Category)
	}
	if strings.TrimSpace(parsed.Reason) == "" {
		t.Fatal("reason was dropped from the termination line")
	}
	if parsed.RebaseRefusal == nil {
		t.Fatal("rebase_refusal was dropped; the typed refusal must survive the budget fit")
	}
	if parsed.RebaseRefusal.Kind != "nonmechanical_conflict" {
		t.Fatalf("refusal kind = %q, want the typed kind preserved", parsed.RebaseRefusal.Kind)
	}
}

// The full cascade under one oversized handoff: telemetry summary, the
// max-bound refusal, and a 6KB escape-heavy reason all compete for the same
// 4096-byte budget. The summary gives ground first, then every optional
// refusal detail, and the reason is cut last — the typed kind and the core
// termination fields still survive, and the line still fits.
func TestEmitTerminationFitsRefusalWithSummaryAndEscapeHeavyReason(t *testing.T) {
	const numSubagents = 24
	subagents := make([]courierv1alpha1.SubagentTally, 0, numSubagents)
	for i := 0; i < numSubagents; i++ {
		subagents = append(subagents, courierv1alpha1.SubagentTally{
			Agent:         "agent-" + strings.Repeat("x", 64),
			Model:         "model-" + strings.Repeat("y", 32),
			Calls:         1,
			RuntimeMillis: int64((numSubagents - i) * 10),
		})
	}

	var out bytes.Buffer
	emitTermination(&out, config{}, termination{
		Phase:    "NeedsHuman",
		Result:   "needs-human",
		ExitCode: exitNeedsHuman,
		Reason:   strings.Repeat("&", 6144),
		Outcome:  outcomeNeedsDecision,
		Category: terminalCategoryNeedsDecision,
		Summary: &courierv1alpha1.RunTelemetry{
			ModelCalls: 1,
			ToolCalls:  numSubagents,
			Sessions:   1,
			Subagents:  subagents,
		},
		RebaseRefusal: maxBoundEscapeHeavyRefusal(),
	})

	line := out.String()
	if len(line) > maxTerminationLineBytes {
		t.Fatalf("termination line is %d bytes, want <= %d", len(line), maxTerminationLineBytes)
	}
	var parsed termination
	if err := json.Unmarshal([]byte(strings.TrimPrefix(line, terminationLinePrefix)), &parsed); err != nil {
		t.Fatalf("termination line is not valid JSON: %v: %q", err, line)
	}
	if parsed.ExitCode != exitNeedsHuman || parsed.Phase != "NeedsHuman" || parsed.Result != "needs-human" {
		t.Fatalf("handoff core fields = %+v, want the NeedsHuman semantic-conflict ending", parsed)
	}
	if parsed.Outcome != outcomeNeedsDecision {
		t.Fatalf("outcome = %q, want the declared needs-decision ending", parsed.Outcome)
	}
	if strings.TrimSpace(parsed.Reason) == "" {
		t.Fatal("reason was dropped from the termination line")
	}
	if parsed.Summary != nil {
		t.Fatal("summary survived although the line needed the budget")
	}
	if parsed.RebaseRefusal == nil || parsed.RebaseRefusal.Kind != "nonmechanical_conflict" {
		t.Fatalf("refusal = %+v, want the typed kind preserved after every optional detail was dropped", parsed.RebaseRefusal)
	}
	if len(parsed.RebaseRefusal.ConflictingFiles) != 0 || parsed.RebaseRefusal.Explanation != "" ||
		parsed.RebaseRefusal.BaseRef != "" || parsed.RebaseRefusal.ExpectedRemoteHead != "" {
		t.Fatalf("optional refusal detail survived: %+v, want only the typed kind", parsed.RebaseRefusal)
	}
}
