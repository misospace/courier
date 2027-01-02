package main

import (
	"context"
	"strings"
	"testing"

	courier "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/forge"
	"github.com/misospace/courier/internal/harness"
	"github.com/misospace/courier/internal/rebase"
)

type preflightCommentBroker struct {
	comments []string
}

func (b *preflightCommentBroker) Snapshot(context.Context) (harness.BrokerSnapshot, error) {
	return harness.BrokerSnapshot{}, nil
}
func (b *preflightCommentBroker) ImportLeaseBundle(context.Context, []byte, string, string) error {
	return nil
}
func (b *preflightCommentBroker) PublishLease(context.Context, string, string) (harness.Publication, error) {
	return harness.Publication{}, nil
}
func (b *preflightCommentBroker) CommentPullRequest(_ context.Context, body string) error {
	b.comments = append(b.comments, body)
	return nil
}

type noModelTransport struct{ calls int }

func (n *noModelTransport) StreamChat(context.Context, harness.ChatRequest) ([]harness.Event, error) {
	n.calls++
	return nil, nil
}
func (n *noModelTransport) ModelInputLimit(context.Context, string) (int, error) {
	n.calls++
	return 0, nil
}

func preflightDeps(mode courier.Mode, broker *preflightCommentBroker) controlPreflightDeps {
	return controlPreflightDeps{
		Invocation: executor.Invocation{
			RunName:  "run-1",
			Mode:     mode,
			Repo:     "acme/widgets",
			Ref:      7,
			Branch:   "pr-branch",
			HeadRepo: "acme/widgets",
			HeadSHA:  "deadbeef",
			Model:    "test/model",
		},
		Broker: broker,
	}
}

func semanticPreflightResult(mode courier.Mode) harness.RebasePreflightResult {
	return harness.RebasePreflightResult{
		Outcome: harness.PreflightSemanticConflict,
		Reason:  "semantic conflict in 1 file(s): two-sided (files: code.go)",
		EngineResult: &rebase.Result{
			Outcome:   rebase.OutcomeSemanticConflict,
			LeaseHead: "deadbeef",
			Reason:    "semantic conflict in 1 file(s): two-sided",
			Conflict: &rebase.ConflictReport{
				Base:   "main",
				Files:  []string{"code.go"},
				Reason: "two-sided code edits",
			},
		},
	}
}

func TestApplyPreflightSemanticConflictPostsRefusalNoteAndEvidence(t *testing.T) {
	for _, mode := range []courier.Mode{courier.ModeRebase, courier.ModeFixPR} {
		t.Run(string(mode), func(t *testing.T) {
			broker := &preflightCommentBroker{}
			deps := preflightDeps(mode, broker)
			result, terminal, err := deps.applyPreflightOutcome(context.Background(), semanticPreflightResult(mode))
			if err != nil {
				t.Fatal(err)
			}
			if !terminal || result.Kind != courier.NativeResultNeedsHuman || result.Outcome != executor.OutcomeNeedsDecision {
				t.Fatalf("result = %+v terminal=%v, want terminal NeedsHuman", result, terminal)
			}
			if result.RebaseRefusal == nil {
				t.Fatal("RebaseRefusal = nil, want the structured refusal")
			}
			if result.RebaseRefusal.BaseRef != "main" || len(result.RebaseRefusal.ConflictingFiles) != 1 || result.RebaseRefusal.ConflictingFiles[0] != "code.go" || result.RebaseRefusal.ExpectedRemoteHead != "deadbeef" || result.RebaseRefusal.Explanation == "" {
				t.Fatalf("refusal = %+v", result.RebaseRefusal)
			}
			if len(broker.comments) != 1 {
				t.Fatalf("comments = %d, want exactly one", len(broker.comments))
			}
			body := broker.comments[0]
			for _, required := range []string{forge.CourierNoticeMarkerPrefix, "rebase-refusal:run-1:deadbeef", "main", "code.go", "two-sided code edits", "left untouched"} {
				if !strings.Contains(body, required) {
					t.Fatalf("comment body missing %q:\n%s", required, body)
				}
			}
			payload := terminationFor(result, "")
			if payload.RebaseRefusal == nil || payload.RebaseRefusal.Kind != "nonmechanical_conflict" {
				t.Fatalf("termination refusal = %+v, want the typed refusal", payload.RebaseRefusal)
			}
		})
	}
}

func TestApplyPreflightSemanticConflictOversizedInputNote(t *testing.T) {
	broker := &preflightCommentBroker{}
	deps := preflightDeps(courier.ModeRebase, broker)
	_, terminal, err := deps.applyPreflightOutcome(context.Background(), harness.RebasePreflightResult{
		Outcome: harness.PreflightSemanticConflict,
		Reason:  `conflicted file "big.go" is 70000 bytes, over the 65536-byte model prompt bound; the conflict needs a full-context worker`,
		EngineResult: &rebase.Result{
			Outcome:   rebase.OutcomeSemanticConflict,
			LeaseHead: "deadbeef",
			Conflict: &rebase.ConflictReport{
				Base:           "main",
				Files:          []string{"big.go"},
				Reason:         `conflicted file "big.go" is 70000 bytes, over the 65536-byte model prompt bound; the conflict needs a full-context worker`,
				OversizedInput: true,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !terminal {
		t.Fatal("oversized semantic conflict did not terminate")
	}
	if len(broker.comments) != 1 {
		t.Fatalf("comments = %d, want exactly one", len(broker.comments))
	}
	body := broker.comments[0]
	for _, required := range []string{"needs full-context repair", "left untouched", "big.go"} {
		if !strings.Contains(body, required) {
			t.Fatalf("comment body missing %q:\n%s", required, body)
		}
	}
	if strings.Contains(body, "a human decision is required") {
		t.Fatalf("comment body asks for a human decision:\n%s", body)
	}
}

func TestApplyPreflightFixPRContinuesWithoutTerminalResult(t *testing.T) {
	for _, outcome := range []harness.RebasePreflightOutcome{
		harness.PreflightNotNeeded,
		harness.PreflightFullContext,
		harness.PreflightPublished,
		harness.PreflightUpToDate,
		harness.PreflightRemoteHeadMoved,
	} {
		t.Run(string(outcome), func(t *testing.T) {
			broker := &preflightCommentBroker{}
			deps := preflightDeps(courier.ModeFixPR, broker)
			_, terminal, err := deps.applyPreflightOutcome(context.Background(), harness.RebasePreflightResult{Outcome: outcome, Reason: "reason"})
			if err != nil {
				t.Fatal(err)
			}
			if terminal {
				t.Fatalf("fix-pr outcome %s terminated the run; want continue", outcome)
			}
			if len(broker.comments) != 0 {
				t.Fatalf("comments = %v, want none", broker.comments)
			}
		})
	}
}

func TestApplyPreflightRebaseTerminalMappings(t *testing.T) {
	t.Run("published", func(t *testing.T) {
		broker := &preflightCommentBroker{}
		deps := preflightDeps(courier.ModeRebase, broker)
		result, terminal, err := deps.applyPreflightOutcome(context.Background(), harness.RebasePreflightResult{
			Outcome:      harness.PreflightPublished,
			Reason:       "published",
			EngineResult: &rebase.Result{Outcome: rebase.OutcomePublished, Head: strings.Repeat("a", 40)},
		})
		if err != nil || !terminal || result.Kind != courier.NativeResultPublished || result.PublishedHead != strings.Repeat("a", 40) {
			t.Fatalf("result=%+v terminal=%v err=%v", result, terminal, err)
		}
	})
	t.Run("up-to-date", func(t *testing.T) {
		broker := &preflightCommentBroker{}
		deps := preflightDeps(courier.ModeRebase, broker)
		result, terminal, err := deps.applyPreflightOutcome(context.Background(), harness.RebasePreflightResult{Outcome: harness.PreflightUpToDate, Reason: "current"})
		if err != nil || !terminal || result.Kind != courier.NativeResultNoChange || result.Outcome != executor.OutcomeNoChangeNeeded {
			t.Fatalf("result=%+v terminal=%v err=%v", result, terminal, err)
		}
	})
	t.Run("remote-head-moved-is-failed", func(t *testing.T) {
		broker := &preflightCommentBroker{}
		deps := preflightDeps(courier.ModeRebase, broker)
		result, terminal, err := deps.applyPreflightOutcome(context.Background(), harness.RebasePreflightResult{Outcome: harness.PreflightRemoteHeadMoved, Reason: "moved"})
		if err != nil || !terminal || result.Kind != courier.NativeResultWorkloadFailed {
			t.Fatalf("result=%+v terminal=%v err=%v", result, terminal, err)
		}
	})
	t.Run("not-authorized-needs-human", func(t *testing.T) {
		broker := &preflightCommentBroker{}
		deps := preflightDeps(courier.ModeRebase, broker)
		result, terminal, err := deps.applyPreflightOutcome(context.Background(), harness.RebasePreflightResult{Outcome: harness.PreflightNotAuthorized, Reason: "drift"})
		if err != nil || !terminal || result.Kind != courier.NativeResultNeedsHuman {
			t.Fatalf("result=%+v terminal=%v err=%v", result, terminal, err)
		}
	})
}

func TestControlPreflightResolverRequiresDeploymentArmAndGrant(t *testing.T) {
	transport := &noModelTransport{}
	deps := controlPreflightDeps{Invocation: executor.Invocation{Mode: courier.ModeRebase, Model: "test/model"}, Gateway: transport}
	if deps.resolver() != nil {
		t.Fatal("a deterministic invocation produced a model resolver")
	}
	if transport.calls != 0 {
		t.Fatalf("deterministic invocation made %d model calls", transport.calls)
	}
	deps.Invocation.RebaseModelAssist = true
	if deps.resolver() == nil {
		t.Fatal("an armed invocation with a gateway produced no model resolver")
	}
}
