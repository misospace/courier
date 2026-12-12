package controller

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/source"
)

// The operator re-bounds the executor's refusal evidence before persisting it
// (#1077): an empty kind fails closed, oversized text is cut on a rune
// boundary, and non-conforming file entries are dropped, never rewritten.
func TestBoundedRebaseRefusal(t *testing.T) {
	t.Run("nil and kindless refusals fail closed", func(t *testing.T) {
		if got := boundedRebaseRefusal(nil); got != nil {
			t.Fatalf("boundedRebaseRefusal(nil) = %#v, want nil", got)
		}
		for _, kind := range []string{"", "   "} {
			if got := boundedRebaseRefusal(&courierv1alpha1.RebaseRefusalEvidence{Kind: kind}); got != nil {
				t.Fatalf("boundedRebaseRefusal(kind=%q) = %#v, want nil", kind, got)
			}
		}
	})

	t.Run("conforming evidence survives trimmed", func(t *testing.T) {
		got := boundedRebaseRefusal(&courierv1alpha1.RebaseRefusalEvidence{
			Kind:               " nonmechanical_conflict ",
			ConflictingFiles:   []string{" code.go ", "", "docs/readme.md"},
			Explanation:        " the hunks rewrite the same function ",
			BaseRef:            " main ",
			ExpectedRemoteHead: " abc123 ",
		})
		if got == nil {
			t.Fatal("boundedRebaseRefusal() = nil, want the bounded evidence")
		}
		if got.Kind != "nonmechanical_conflict" || got.BaseRef != "main" || got.ExpectedRemoteHead != "abc123" || got.Explanation != "the hunks rewrite the same function" {
			t.Fatalf("bounded evidence = %#v, want the trimmed values", got)
		}
		if len(got.ConflictingFiles) != 2 || got.ConflictingFiles[0] != "code.go" || got.ConflictingFiles[1] != "docs/readme.md" {
			t.Fatalf("conflictingFiles = %#v, want the trimmed non-empty paths", got.ConflictingFiles)
		}
	})

	t.Run("invalid file entries are dropped", func(t *testing.T) {
		files := []string{"keep.go", "control\x00char.go", "unit\x1fsep.go", "del\x7fchar.go", strings.Repeat("a", 201), strings.Repeat("b", 200), "  "}
		for i := 0; i < 25; i++ {
			files = append(files, "extra.go")
		}
		got := boundedRebaseRefusal(&courierv1alpha1.RebaseRefusalEvidence{Kind: "nonmechanical_conflict", ConflictingFiles: files})
		if len(got.ConflictingFiles) != 20 {
			t.Fatalf("conflictingFiles = %d entries, want the 20-entry cap", len(got.ConflictingFiles))
		}
		if got.ConflictingFiles[0] != "keep.go" || got.ConflictingFiles[1] != strings.Repeat("b", 200) {
			t.Fatalf("conflictingFiles = %#v, want the conforming entries in order", got.ConflictingFiles)
		}
	})

	t.Run("oversized text is cut on a rune boundary", func(t *testing.T) {
		got := boundedRebaseRefusal(&courierv1alpha1.RebaseRefusalEvidence{
			Kind:               strings.Repeat("k", 100),
			Explanation:        strings.Repeat("é", 1200),
			BaseRef:            strings.Repeat("x", 300),
			ExpectedRemoteHead: strings.Repeat("h", 150),
		})
		if utf8.RuneCountInString(got.Kind) != 64 {
			t.Fatalf("kind runes = %d, want a 64-rune cap", utf8.RuneCountInString(got.Kind))
		}
		if utf8.RuneCountInString(got.Explanation) != 1000 || !utf8.ValidString(got.Explanation) {
			t.Fatalf("explanation runes = %d valid = %t, want a 1000-rune cut", utf8.RuneCountInString(got.Explanation), utf8.ValidString(got.Explanation))
		}
		if utf8.RuneCountInString(got.BaseRef) != 200 {
			t.Fatalf("baseRef runes = %d, want a 200-rune cap", utf8.RuneCountInString(got.BaseRef))
		}
		if utf8.RuneCountInString(got.ExpectedRemoteHead) != 100 {
			t.Fatalf("expectedRemoteHead runes = %d, want a 100-rune cap", utf8.RuneCountInString(got.ExpectedRemoteHead))
		}
	})

	t.Run("the explanation is redacted", func(t *testing.T) {
		got := boundedRebaseRefusal(&courierv1alpha1.RebaseRefusalEvidence{
			Kind:        "nonmechanical_conflict",
			Explanation: "the conflict text quotes ghp_abcdefghijklmnopqrstuvwxyz0123456789 verbatim",
		})
		if strings.Contains(got.Explanation, "ghp_") {
			t.Fatalf("explanation retained a secret-shaped value: %q", got.Explanation)
		}
	})
}

// The durable diagnostic carries the refusal parsed from a validated rebase
// semantic-conflict handoff, so a retried lifecycle report reproduces the
// same evidence; every other handoff carries none.
func TestBuildTerminalDiagnosticPersistsRebaseRefusal(t *testing.T) {
	run := admissionRun("refusal-run", "local", courierv1alpha1.PhaseRunning)
	exit := int32(exitNeedsHuman)
	now := time.Date(2026, 10, 12, 1, 2, 3, 0, time.UTC)

	pod := coordinatorPod(run, exit)
	message := terminationMessage{
		Phase: "NeedsHuman", Result: "needs-human", ExitCode: exit,
		Outcome: "needs_decision", Reason: "semantic conflict in code.go",
		Category: string(courierv1alpha1.TerminalDiagnosticCategoryNeedsDecision),
		RebaseRefusal: &courierv1alpha1.RebaseRefusalEvidence{
			Kind:               "nonmechanical_conflict",
			ConflictingFiles:   []string{"code.go"},
			Explanation:        "the hunks rewrite the same function",
			BaseRef:            "main",
			ExpectedRemoteHead: "abc123",
		},
	}
	payload, err := json.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	pod.Status.ContainerStatuses[0].State.Terminated.Message = handoffPrefix + string(payload)

	got := buildTerminalDiagnostic(now, &exit, "", "needs_decision", "", false, pod, "")
	refusal := got.RebaseRefusal
	if refusal == nil {
		t.Fatal("diagnostic RebaseRefusal = nil, want the persisted evidence")
	}
	if refusal.Kind != "nonmechanical_conflict" || len(refusal.ConflictingFiles) != 1 || refusal.ConflictingFiles[0] != "code.go" ||
		refusal.Explanation != "the hunks rewrite the same function" || refusal.BaseRef != "main" || refusal.ExpectedRemoteHead != "abc123" {
		t.Fatalf("persisted refusal = %#v, want the bounded handoff evidence", refusal)
	}

	plain := coordinatorPod(run, exit)
	plainPayload, err := json.Marshal(terminationMessage{Phase: "NeedsHuman", Result: "needs-human", ExitCode: exit, Outcome: "needs_decision", Reason: "a question"})
	if err != nil {
		t.Fatal(err)
	}
	plain.Status.ContainerStatuses[0].State.Terminated.Message = handoffPrefix + string(plainPayload)
	if got := buildTerminalDiagnostic(now, &exit, "", "needs_decision", "", false, plain, ""); got.RebaseRefusal != nil {
		t.Fatalf("plain handoff persisted a refusal: %#v", got.RebaseRefusal)
	}

	// A handoff whose exit code does not match the message is not trusted, so
	// its refusal never persists.
	stale := coordinatorPod(run, 1)
	stale.Status.ContainerStatuses[0].State.Terminated.Message = handoffPrefix + string(payload)
	if got := buildTerminalDiagnostic(now, &exit, "", "needs_decision", "", false, stale, ""); got.RebaseRefusal != nil {
		t.Fatalf("mismatched handoff persisted a refusal: %#v", got.RebaseRefusal)
	}
}

// The NeedsHuman lifecycle report carries the durable refusal as source-neutral
// evidence with a copied slice; every other phase and every refusal-less
// diagnostic carry none.
func TestLifecycleForPhaseCarriesRebaseRefusal(t *testing.T) {
	refusal := &courierv1alpha1.RebaseRefusalEvidence{
		Kind:               "nonmechanical_conflict",
		ConflictingFiles:   []string{"code.go"},
		Explanation:        "the hunks rewrite the same function",
		BaseRef:            "main",
		ExpectedRemoteHead: "abc123",
	}
	intent := terminalLifecycleIntent{error: "semantic conflict", diagnostic: &courierv1alpha1.TerminalDiagnostic{Category: courierv1alpha1.TerminalDiagnosticCategoryNeedsDecision, RebaseRefusal: refusal}}

	lifecycle := lifecycleForPhase(courierv1alpha1.PhaseNeedsHuman, courierv1alpha1.ModeRebase, source.StateNeedsHuman, "", nil, intent)
	if lifecycle.Result != source.ResultBlocked {
		t.Fatalf("result = %q, want blocked", lifecycle.Result)
	}
	got := lifecycle.RebaseRefusal
	if got == nil {
		t.Fatal("lifecycle RebaseRefusal = nil, want the mapped evidence")
	}
	if got.Kind != refusal.Kind || got.Explanation != refusal.Explanation || got.BaseRef != refusal.BaseRef || got.ExpectedRemoteHead != refusal.ExpectedRemoteHead {
		t.Fatalf("mapped refusal = %#v, want the durable evidence", got)
	}
	if len(got.ConflictingFiles) != 1 || got.ConflictingFiles[0] != "code.go" {
		t.Fatalf("mapped conflictingFiles = %#v", got.ConflictingFiles)
	}
	// The mapped slice is a copy: mutating it never reaches the durable status.
	got.ConflictingFiles[0] = "mutated.go"
	if refusal.ConflictingFiles[0] != "code.go" {
		t.Fatalf("durable refusal was aliased by the lifecycle mapping: %#v", refusal.ConflictingFiles)
	}

	withoutRefusal := terminalLifecycleIntent{error: "a question", diagnostic: &courierv1alpha1.TerminalDiagnostic{Category: courierv1alpha1.TerminalDiagnosticCategoryNeedsDecision}}
	if got := lifecycleForPhase(courierv1alpha1.PhaseNeedsHuman, courierv1alpha1.ModeRebase, source.StateNeedsHuman, "", nil, withoutRefusal); got.RebaseRefusal != nil {
		t.Fatalf("refusal-less blocked report carries %#v, want nil", got.RebaseRefusal)
	}
	if got := lifecycleForPhase(courierv1alpha1.PhaseNeedsHuman, courierv1alpha1.ModeRebase, source.StateNeedsHuman, "", nil, terminalLifecycleIntent{error: "a question"}); got.RebaseRefusal != nil {
		t.Fatalf("diagnostic-less blocked report carries %#v, want nil", got.RebaseRefusal)
	}
	failed := lifecycleForPhase(courierv1alpha1.PhaseFailed, courierv1alpha1.ModeRebase, source.StateInProgress, "", nil, intent)
	if failed.RebaseRefusal != nil {
		t.Fatalf("failed report carries a refusal: %#v", failed.RebaseRefusal)
	}
}

// The writer's worst-case handoff shape — the max-bound escape-heavy refusal
// marshaled on the shared MarshalTerminationLine path — parses and persists:
// the operator's parse accepts the line, and the durable diagnostic keeps the
// typed kind with the bounded evidence.
func TestParseCoordinatorTerminationMaxBoundRefusal(t *testing.T) {
	run := admissionRun("maxbound-run", "local", courierv1alpha1.PhaseRunning)
	exit := int32(exitNeedsHuman)
	pod := coordinatorPod(run, exit)
	files := make([]string, 20)
	for i := range files {
		files[i] = strings.Repeat("x<>", 66) + "xy"
	}
	message := terminationMessage{
		Phase: "NeedsHuman", Result: "needs-human", ExitCode: exit,
		Outcome: "needs_decision", Reason: "semantic conflict in code.go",
		Category: string(courierv1alpha1.TerminalDiagnosticCategoryNeedsDecision),
		RebaseRefusal: &courierv1alpha1.RebaseRefusalEvidence{
			Kind:               "nonmechanical_conflict",
			ConflictingFiles:   files,
			Explanation:        strings.Repeat("<>&", 333) + "&",
			BaseRef:            strings.Repeat("v<1>", 40),
			ExpectedRemoteHead: strings.Repeat("<ab>", 20),
		},
	}
	pod.Status.ContainerStatuses[0].State.Terminated.Message = executor.MarshalTerminationLine(message)

	parsed, valid := parseCoordinatorTermination(pod)
	if !valid {
		t.Fatal("the max-bound escape-heavy handoff did not parse")
	}
	if parsed.RebaseRefusal == nil || parsed.RebaseRefusal.Kind != "nonmechanical_conflict" {
		t.Fatalf("parsed refusal = %#v, want the typed evidence", parsed.RebaseRefusal)
	}

	now := time.Date(2026, 12, 12, 1, 2, 3, 0, time.UTC)
	diagnostic := buildTerminalDiagnostic(now, &exit, "", "needs_decision", "", false, pod, "")
	refusal := diagnostic.RebaseRefusal
	if refusal == nil || refusal.Kind != "nonmechanical_conflict" {
		t.Fatalf("diagnostic RebaseRefusal = %#v, want the persisted typed evidence", diagnostic.RebaseRefusal)
	}
	if len(refusal.ConflictingFiles) != 20 || refusal.ConflictingFiles[0] != files[0] {
		t.Fatalf("persisted conflictingFiles = %#v, want the bounded 20 entries", refusal.ConflictingFiles)
	}
	if utf8.RuneCountInString(refusal.Explanation) > 1000 {
		t.Fatalf("persisted explanation runes = %d, want the 1000-rune bound", utf8.RuneCountInString(refusal.Explanation))
	}
}
