package main

import (
	"context"
	"fmt"
	"os"
	"strings"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/forge"
	couriergit "github.com/misospace/courier/internal/git"
	"github.com/misospace/courier/internal/harness"
	courierlog "github.com/misospace/courier/internal/log"
	"github.com/misospace/courier/internal/rebase"
)

// controlPreflightDeps carries the seams the trusted pre-flight needs. It is a
// struct so tests can drive every mapping term without a broker or forge.
type controlPreflightDeps struct {
	Invocation   executor.Invocation
	Broker       harness.PreflightBroker
	Forge        harness.PreflightForgeReader
	WorkspaceDir string
	Gateway      harness.ModelTransport
	Emitter      *courierlog.Emitter
	Redactor     *courierlog.Redactor
}

func (d controlPreflightDeps) resolver() rebase.ModelResolver {
	if !d.Invocation.RebaseModelAssist || d.Gateway == nil {
		return nil
	}
	return harness.NewRebaseAssistResolver(d.Gateway, d.Invocation.Model)
}

func (d controlPreflightDeps) emit(eventType, status string, verbose bool, detail map[string]any) {
	if d.Emitter == nil {
		return
	}
	_ = d.Emitter.Emit(courierlog.Event{
		Type:    eventType,
		RunID:   d.Invocation.RunName,
		Lane:    d.Invocation.Lane,
		Repo:    d.Invocation.Repo,
		Ref:     d.Invocation.Ref,
		Mode:    string(d.Invocation.Mode),
		Model:   d.Invocation.Model,
		Status:  status,
		Verbose: verbose,
		Detail:  detail,
	})
}

func (d controlPreflightDeps) emitAssist(preflight harness.RebasePreflightResult) {
	if preflight.EngineResult == nil || preflight.EngineResult.Assist == nil || !preflight.EngineResult.Assist.Attempted {
		return
	}
	assist := preflight.EngineResult.Assist
	d.emit(courierlog.EventRebaseModelAssist, courierlog.StatusOK, true, map[string]any{
		"model":          assist.Model,
		"turns":          assist.Turns,
		"files_resolved": assist.FilesResolved,
		"input_tokens":   assist.InputTokens,
		"output_tokens":  assist.OutputTokens,
	})
}

func preflightEventPayload(preflight harness.RebasePreflightResult) map[string]any {
	payload := map[string]any{"status": string(preflight.Outcome)}
	if preflight.EngineResult != nil {
		if preflight.EngineResult.Head != "" {
			payload["head"] = preflight.EngineResult.Head
		}
		if preflight.EngineResult.Conflict != nil && len(preflight.EngineResult.Conflict.Files) > 0 {
			payload["files"] = preflight.EngineResult.Conflict.Files
		}
	}
	if preflight.Reason != "" {
		payload["reason"] = preflight.Reason
	}
	return payload
}

func (d controlPreflightDeps) postRebaseRefusalNote(ctx context.Context, refusal *courierv1alpha1.RebaseRefusalEvidence, oversizedInput bool) {
	if refusal == nil || d.Broker == nil {
		return
	}
	head := refusal.ExpectedRemoteHead
	if head == "" {
		head = "none"
	}
	marker := forge.CourierNoticeMarkerPrefix + "rebase-refusal:" + d.Invocation.RunName + ":" + head + " -->"
	body := marker + "\n\n" + executor.RebaseRefusalNote(d.Invocation.RunName, refusal, oversizedInput)
	if err := d.Broker.CommentPullRequest(ctx, body); err != nil {
		fmt.Fprintf(os.Stderr, "courier-control: rebase refusal notice was not delivered: %v\n", err)
	}
}

// processControlPreflight runs the deterministic pre-flight before any model
// session or capability probe. It returns a terminal HarnessResult when the
// run must end here; for a fix-pr run that may continue it returns
// (zero, false, nil).
func processControlPreflight(ctx context.Context, deps controlPreflightDeps) (executor.HarnessResult, bool, error) {
	inv := deps.Invocation
	if inv.Mode != courierv1alpha1.ModeRebase && inv.Mode != courierv1alpha1.ModeFixPR {
		return executor.HarnessResult{}, false, nil
	}
	preflight, err := harness.RunRebasePreflight(ctx, harness.RebasePreflightConfig{
		Mode:               inv.Mode,
		Repo:               inv.Repo,
		Ref:                inv.Ref,
		Branch:             inv.Branch,
		HeadRepo:           inv.HeadRepo,
		ExpectedHead:       inv.HeadSHA,
		Goal:               inv.Goal,
		ModelResolver:      deps.resolver(),
		AssistMaxFileBytes: inv.RebaseAssistMaxFileBytes,
		AssistMaxDiffBytes: inv.RebaseAssistMaxDiffBytes,
		RequireCheckTool:   true,
		Broker:             deps.Broker,
		Forge:              deps.Forge,
		WorkspaceDir:       deps.WorkspaceDir,
	})
	if err != nil {
		return executor.HarnessResult{}, false, err
	}
	deps.emitAssist(preflight)
	return deps.applyPreflightOutcome(ctx, preflight)
}

func (d controlPreflightDeps) applyPreflightOutcome(ctx context.Context, preflight harness.RebasePreflightResult) (executor.HarnessResult, bool, error) {
	inv := d.Invocation
	if inv.Mode == courierv1alpha1.ModeFixPR {
		switch preflight.Outcome {
		case harness.PreflightNotNeeded:
			if strings.Contains(strings.ToLower(preflight.Reason), "lease the replay") {
				d.emit(courierlog.EventRebasePreflight, courierlog.StatusOK, true, map[string]any{
					"status": "skipped",
					"reason": preflight.Reason,
				})
			}
			return executor.HarnessResult{}, false, nil
		case harness.PreflightFullContext:
			payload := preflightEventPayload(preflight)
			payload["status"] = "full-context"
			d.emit(courierlog.EventRebasePreflight, courierlog.StatusOK, true, payload)
			return executor.HarnessResult{}, false, nil
		case harness.PreflightPublished, harness.PreflightUpToDate, harness.PreflightRemoteHeadMoved:
			d.emit(courierlog.EventRebasePreflight, courierlog.StatusOK, true, preflightEventPayload(preflight))
			return executor.HarnessResult{}, false, nil
		case harness.PreflightNoChangeNeeded:
			return executor.HarnessResult{
				Kind:    courierv1alpha1.NativeResultNoChange,
				Outcome: executor.OutcomeNoChangeNeeded,
				Reason:  preflight.Reason,
			}, true, nil
		case harness.PreflightSemanticConflict:
			d.emit(courierlog.EventRebasePreflight, courierlog.StatusNeedsHuman, true, preflightEventPayload(preflight))
			return d.semanticConflictResult(ctx, preflight), true, nil
		case harness.PreflightNotAuthorized:
			d.emit(courierlog.EventRebasePreflight, courierlog.StatusNeedsHuman, true, preflightEventPayload(preflight))
			return needsHumanResult(preflight.Reason), true, nil
		case harness.PreflightBlockedExternal:
			return blockedExternalResult(preflight.Reason), true, nil
		case harness.PreflightNeedsHuman:
			return needsHumanResult(preflight.Reason), true, nil
		default:
			return failedResult(preflight.Reason), true, nil
		}
	}

	// Rebase runs are the trusted deterministic path and never continue into a
	// coordinator session.
	switch preflight.Outcome {
	case harness.PreflightPublished:
		head := ""
		if preflight.EngineResult != nil && couriergit.ValidOID(preflight.EngineResult.Head) {
			head = preflight.EngineResult.Head
		}
		return executor.HarnessResult{
			Kind:          courierv1alpha1.NativeResultPublished,
			Outcome:       executor.OutcomeChanges,
			Reason:        preflight.Reason,
			PublishedHead: head,
		}, true, nil
	case harness.PreflightUpToDate:
		return executor.HarnessResult{
			Kind:    courierv1alpha1.NativeResultNoChange,
			Outcome: executor.OutcomeNoChangeNeeded,
			Reason:  preflight.Reason,
		}, true, nil
	case harness.PreflightSemanticConflict:
		return d.semanticConflictResult(ctx, preflight), true, nil
	case harness.PreflightRemoteHeadMoved:
		return failedResult(preflight.Reason), true, nil
	case harness.PreflightNotAuthorized, harness.PreflightNeedsHuman:
		return needsHumanResult(preflight.Reason), true, nil
	case harness.PreflightBlockedExternal:
		return blockedExternalResult(preflight.Reason), true, nil
	default:
		return failedResult(preflight.Reason), true, nil
	}
}

func (d controlPreflightDeps) semanticConflictResult(ctx context.Context, preflight harness.RebasePreflightResult) executor.HarnessResult {
	var refusal *courierv1alpha1.RebaseRefusalEvidence
	if preflight.EngineResult != nil {
		red := d.Redactor
		if red == nil {
			red = terminationRedactor()
		}
		refusal = executor.BuildRebaseRefusal(*preflight.EngineResult, red)
	}
	oversizedInput := preflight.EngineResult != nil && preflight.EngineResult.Conflict != nil && preflight.EngineResult.Conflict.OversizedInput
	d.postRebaseRefusalNote(ctx, refusal, oversizedInput)
	return executor.HarnessResult{
		Kind:          courierv1alpha1.NativeResultNeedsHuman,
		Outcome:       executor.OutcomeNeedsDecision,
		Reason:        preflight.Reason,
		RebaseRefusal: refusal,
	}
}

func needsHumanResult(reason string) executor.HarnessResult {
	return executor.HarnessResult{
		Kind:    courierv1alpha1.NativeResultNeedsHuman,
		Outcome: executor.OutcomeNeedsDecision,
		Reason:  reason,
	}
}

func blockedExternalResult(reason string) executor.HarnessResult {
	return executor.HarnessResult{
		Kind:    courierv1alpha1.NativeResultBlockedExternal,
		Outcome: executor.OutcomeBlockedExternal,
		Reason:  reason,
	}
}

func failedResult(reason string) executor.HarnessResult {
	return executor.HarnessResult{
		Kind:   courierv1alpha1.NativeResultWorkloadFailed,
		Reason: reason,
	}
}
