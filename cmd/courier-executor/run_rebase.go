package main

import (
	"context"
	"fmt"
	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/git"
	courierlog "github.com/misospace/courier/internal/log"
	"github.com/misospace/courier/internal/rebase"
	"strings"
)

// runRebaseMode is the rebase execution path (#715). It runs in trusted
// deterministic code: the workspace is adopted without the fix-pr base-sync
// merge, the trusted mechanical rebase engine replays the PR branch onto the
// pull request's live base, and the outcome maps onto the operator's
// termination contract exactly like every other ending. No model session
// starts, so only the engine's closed mechanical rules — plus, when
// explicitly configured, the one-attempt-per-episode model-assisted
// resolution the engine validates itself (#732) — can ever change a byte,
// and the publication is leased to the head observed at admission. The
// rebase outcome decides the phase: published and up-to-date hand off to
// the operator's world verification, a semantic conflict parks for a human,
// and writer contention or an unattributable failure ends the attempt
// Failed for the source's attempt cap to govern.
func runRebaseMode(ctx context.Context, report reporter, cfg config) int {
	workspace, err := git.Prepare(ctx, git.PrepareOptions{
		RemoteURL:     cfg.RemoteURL,
		BaseRemoteURL: cfg.BaseRemoteURL,
		Directory:     cfg.Directory,
		Base:          cfg.Base,
		Branch:        cfg.Branch,
		SkipBaseSync:  true,
	})
	if err != nil {
		report.terminate(termination{Phase: "Failed", Result: "failure", ExitCode: exitFailed, Reason: "prepare the rebase workspace: " + err.Error(), Category: terminalCategoryExecutorCrash})
		return exitFailed
	}
	report.event(courierlog.EventWorkspaceReady, courierlog.StatusOK, map[string]any{
		"adopted":       workspace.Adopted,
		"base":          cfg.Base,
		"branch":        cfg.Branch,
		"baseSyncSkips": true,
	})
	resolver, err := newRebaseAssistResolver(cfg)
	if err != nil {
		// Enabled but unconfigured fails closed, never silently mechanical:
		// a deployment that turned the capability on and misconfigured its
		// transport must see the run fail, not get outcomes produced under
		// different rules than it asked for.
		report.terminate(termination{Phase: "Failed", Result: "failure", ExitCode: exitFailed, Reason: "configure model-assisted conflict resolution: " + err.Error(), Category: terminalCategoryExecutorCrash})
		return exitFailed
	}
	outcome, err := rebase.Execute(ctx, rebase.Options{
		Repo:               cfg.Repo,
		Base:               cfg.Base,
		Branch:             cfg.Branch,
		ExpectedHead:       cfg.HeadSHA,
		Workspace:          cfg.Directory,
		RemoteURL:          cfg.RemoteURL,
		BaseRemoteURL:      cfg.BaseRemoteURL,
		Goal:               cfg.Goal,
		ModelResolver:      resolver,
		AssistMaxFileBytes: cfg.RebaseAssistMaxFileBytes,
		AssistMaxDiffBytes: cfg.RebaseAssistMaxDiffBytes,
		LockfileTimeout:    rebase.DefaultLockfileTimeout,
	})
	if err != nil {
		report.terminate(termination{Phase: "Failed", Result: "failure", ExitCode: exitFailed, Reason: err.Error(), Category: terminalCategoryExecutorCrash})
		return exitFailed
	}
	reportRebaseAssist(report, outcome)
	switch outcome.Outcome {
	case rebase.OutcomePublished:
		report.event(courierlog.EventRunSummary, courierlog.StatusOK, map[string]any{
			"summary": outcome.Reason,
			"head":    outcome.Head,
		})
		// Still only a handoff: the operator's own PR/head/check observation
		// remains the authority for Verifying.
		report.terminate(termination{Phase: "Verifying", Result: "success", ExitCode: exitSuccess, Reason: outcome.Reason})
		return exitSuccess
	case rebase.OutcomeUpToDate:
		report.terminate(termination{Phase: "NoChangeNeeded", Result: "success", ExitCode: exitNoChangeNeeded, Reason: outcome.Reason, Outcome: outcomeNoChangeNeeded})
		return exitNoChangeNeeded
	case rebase.OutcomeSemanticConflict:
		reason := outcome.Reason
		if outcome.Conflict != nil && len(outcome.Conflict.Files) > 0 {
			reason = fmt.Sprintf("%s (files: %s)", reason, strings.Join(outcome.Conflict.Files, ", "))
		}
		report.terminate(termination{Phase: "NeedsHuman", Result: "needs-human", ExitCode: exitNeedsHuman, Reason: reason, Outcome: outcomeNeedsDecision, Category: terminalCategoryNeedsDecision, RebaseRefusal: rebaseRefusalEvidence(outcome, report.red)})
		return exitNeedsHuman
	case rebase.OutcomeRemoteHeadMoved:
		// Writer contention, not a human decision: the source's attempt cap
		// governs any reissue, and the remote branch was never mutated.
		report.terminate(termination{Phase: "Failed", Result: "failure", ExitCode: exitFailed, Reason: outcome.Reason, Category: terminalCategoryVerifierRejection})
		return exitFailed
	case rebase.OutcomeFailed:
		category, capacityHandoff := rebaseFailureEnding(outcome)
		if capacityHandoff {
			report.terminate(report.availabilityRecoveryTermination(ctx, workspace, cfg, cfg.HeadSHA, category, outcome.Reason))
			return exitNeedsHuman
		}
		report.terminate(termination{Phase: "Failed", Result: "failure", ExitCode: exitFailed, Reason: outcome.Reason, Category: category})
		return exitFailed
	default:
		report.terminate(termination{Phase: "Failed", Result: "failure", ExitCode: exitFailed, Reason: outcome.Reason, Category: terminalCategoryUnknown})
		return exitFailed
	}
}

func rebaseFailureEnding(outcome rebase.Result) (courierv1alpha1.TerminalDiagnosticCategory, bool) {
	if outcome.ResolverUnavailable {
		// Only a pre-delta failure takes the capacity handoff: a failure
		// after a delta already started a turn, so re-offering it would
		// repeat that turn.
		if outcome.ResolverRetryable && !outcome.ResolverStarted {
			return terminalCategoryProviderUnavailable, true
		}
		return terminalCategoryModelTransportError, false
	}
	return terminalCategoryUnknown, false
}

// rebaseRefusalEvidence builds the bounded, redacted refusal evidence the
// semantic-conflict ending carries to the source (#1077). Non-conforming file
// entries are dropped, never rewritten; oversized text is cut on a rune
// boundary within the receiver's UTF-16 length bound. It returns nil when the
// engine recorded no conflict.
func rebaseRefusalEvidence(outcome rebase.Result, red *courierlog.Redactor) *courierv1alpha1.RebaseRefusalEvidence {
	if outcome.Conflict == nil {
		return nil
	}
	return &courierv1alpha1.RebaseRefusalEvidence{
		Kind:               "nonmechanical_conflict",
		ConflictingFiles:   boundRefusalFiles(outcome.Conflict.Files),
		Explanation:        boundRefusalText(strings.TrimSpace(red.Redact(outcome.Conflict.Reason)), 1000),
		BaseRef:            boundRefusalText(strings.TrimSpace(outcome.Conflict.Base), 200),
		ExpectedRemoteHead: boundRefusalText(strings.TrimSpace(outcome.LeaseHead), 100),
	}
}

// boundRefusalFiles keeps the Dispatch-conforming file entries: trimmed,
// non-empty, no control characters, at most 200 UTF-16 code units — the
// receiver measures string length in UTF-16 units — capped at 20.
func boundRefusalFiles(files []string) []string {
	bounded := make([]string, 0, len(files))
	for _, file := range files {
		file = strings.TrimSpace(file)
		if file == "" || utf16Len(file) > 200 || hasRefusalControlChar(file) {
			continue
		}
		bounded = append(bounded, file)
		if len(bounded) == 20 {
			break
		}
	}
	return bounded
}

// boundRefusalText cuts text to at most max UTF-16 code units on a rune
// boundary: Dispatch's parser measures with JavaScript string length, which
// counts UTF-16 code units, so a Go rune count can exceed the receiver's
// bound and 400 the report.
func boundRefusalText(text string, max int) string {
	if utf16Len(text) <= max {
		return text
	}
	units := 0
	for i, r := range text {
		width := 1
		if r >= 0x10000 {
			width = 2
		}
		if units+width > max {
			return text[:i]
		}
		units += width
	}
	return text
}

// utf16Len counts text's UTF-16 code units — the length JavaScript's .length
// reports for the string.
func utf16Len(text string) int {
	units := 0
	for _, r := range text {
		if r >= 0x10000 {
			units += 2
		} else {
			units++
		}
	}
	return units
}

// hasRefusalControlChar reports whether text carries a C0 control character
// or DEL, which Dispatch rejects in a conflicting-file entry.
func hasRefusalControlChar(text string) bool {
	for _, r := range text {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

// reportRebaseAssist emits the per-turn evidence that a configured model
// resolver ran on one rebase attempt (#732): distinct from run.start's
// configured model field, and emitted for published and unresolved endings
// alike, because the attempt's spend is real whatever the outcome was.
// Verbose so the evidence reaches the log store on every run that assisted.
func reportRebaseAssist(report reporter, outcome rebase.Result) {
	if outcome.Assist == nil || !outcome.Assist.Attempted {
		return
	}
	report.eventVerbose(courierlog.EventRebaseModelAssist, courierlog.StatusOK, map[string]any{
		"model":          outcome.Assist.Model,
		"turns":          outcome.Assist.Turns,
		"files_resolved": outcome.Assist.FilesResolved,
		"input_tokens":   outcome.Assist.InputTokens,
		"output_tokens":  outcome.Assist.OutputTokens,
	})
}
