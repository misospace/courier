package harness

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/misospace/courier/internal/rebase"
)

// fakeModelTransport answers one streaming turn with a scripted event
// sequence and records the request it was handed.
type fakeModelTransport struct {
	events   []Event
	err      error
	requests []ChatRequest
}

func (t *fakeModelTransport) StreamChat(ctx context.Context, req ChatRequest) ([]Event, error) {
	t.requests = append(t.requests, req)
	if t.err != nil {
		return nil, t.err
	}
	return t.events, nil
}

func (t *fakeModelTransport) ModelInputLimit(ctx context.Context, model string) (int, error) {
	return 0, errors.New("no model metadata")
}

func assistRequest() rebase.AssistRequest {
	return rebase.AssistRequest{
		Goal:     "replay the pull request onto its live base",
		Base:     "main",
		Branch:   "pr-branch",
		PRDiff:   "diff --git a/code.go b/code.go",
		BaseDiff: "diff --git a/code.go b/code.go",
		Conflicts: []rebase.ConflictFile{
			{Path: "code.go", Content: "<<<<<<< HEAD\nx := 3\n=======\nx := 2\n>>>>>>> pr-branch\n"},
		},
	}
}

// A resolution answer parses into files, the turn's usage rides back, and the
// configured model is preserved.
func TestRebaseAssistResolverResolvesFiles(t *testing.T) {
	transport := &fakeModelTransport{events: []Event{
		{Kind: KindDelta, Text: "Sure — here is the resolution.\n"},
		{Kind: KindDelta, Text: `{"files":[{"path":"code.go","content":"package main\n"}]}`},
		{Kind: KindFinal, FinishReason: "stop", Usage: &Usage{InputTokens: 110, OutputTokens: 37}},
	}}
	resolver := NewRebaseAssistResolver(transport, "litellm/qwen3.8-27b")
	if resolver == nil {
		t.Fatal("the resolver is nil")
	}
	resolution, err := resolver.Resolve(context.Background(), assistRequest())
	if err != nil {
		t.Fatal(err)
	}
	if got := resolution.Files["code.go"]; got != "package main\n" {
		t.Fatalf("resolved content = %q, want the model's file", got)
	}
	if len(resolution.Files) != 1 {
		t.Fatalf("resolved files = %v, want exactly the conflicted file", resolution.Files)
	}
	if resolution.InputTokens != 110 || resolution.OutputTokens != 37 {
		t.Fatalf("usage = %d/%d, want the provider's report", resolution.InputTokens, resolution.OutputTokens)
	}
	if resolution.Model != "litellm/qwen3.8-27b" {
		t.Fatalf("model = %q, want the configured coordinator model", resolution.Model)
	}
	// The request carries the engine's prompt and the configured model.
	if len(transport.requests) != 1 {
		t.Fatalf("requests = %d, want one", len(transport.requests))
	}
	request := transport.requests[0]
	if request.Model != "litellm/qwen3.8-27b" {
		t.Fatalf("request model = %q, want the configured model", request.Model)
	}
	if len(request.Messages) != 1 || !strings.Contains(request.Messages[0].Content, "x := 3") {
		t.Fatalf("request prompt = %#v, want the engine's evidence", request.Messages)
	}
}

// A refusal answer is the whole answer: the engine treats the decline as the
// model's decision, not as a partial resolution.
func TestRebaseAssistResolverRefusal(t *testing.T) {
	transport := &fakeModelTransport{events: []Event{
		{Kind: KindDelta, Text: `{"refusal":"the conflict needs a product decision"}`},
		{Kind: KindFinal, FinishReason: "stop"},
	}}
	resolver := NewRebaseAssistResolver(transport, "litellm/qwen3.8-27b")
	resolution, err := resolver.Resolve(context.Background(), assistRequest())
	if err != nil {
		t.Fatal(err)
	}
	if resolution.Refusal == "" || len(resolution.Files) != 0 {
		t.Fatalf("resolution = %#v, want the refusal and no files", resolution)
	}
}

// An answer that is not JSON at all, and one that will not decode, are both
// the model failing to answer in the agreed shape: a refusal, not an error.
func TestRebaseAssistResolverMalformedAnswersAreRefusals(t *testing.T) {
	cases := []struct {
		name    string
		answer  string
		wantRef string
	}{
		{"no json", "I cannot help with that request.", "no JSON object"},
		{"undecodable", `{"files":"not a list"}`, "undecodable"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			transport := &fakeModelTransport{events: []Event{
				{Kind: KindDelta, Text: tc.answer},
				{Kind: KindFinal, FinishReason: "stop"},
			}}
			resolver := NewRebaseAssistResolver(transport, "litellm/qwen3.8-27b")
			resolution, err := resolver.Resolve(context.Background(), assistRequest())
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(resolution.Refusal, tc.wantRef) || len(resolution.Files) != 0 {
				t.Fatalf("resolution = %#v, want the %q refusal and no files", resolution, tc.wantRef)
			}
		})
	}
}

// A response that overruns the assembled-response bound is the same decision
// failure: it maps to the over-bound refusal the engine treats as a decline.
func TestRebaseAssistResolverOverCapIsRefusal(t *testing.T) {
	huge := strings.Repeat("x", rebaseAssistMaxResponseBytes+1)
	transport := &fakeModelTransport{events: []Event{
		{Kind: KindDelta, Text: huge},
		{Kind: KindFinal, FinishReason: "stop", Usage: &Usage{InputTokens: 5, OutputTokens: 6}},
	}}
	resolver := NewRebaseAssistResolver(transport, "litellm/qwen3.8-27b")
	resolution, err := resolver.Resolve(context.Background(), assistRequest())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(resolution.Refusal, "exceeded") || len(resolution.Files) != 0 {
		t.Fatalf("resolution = %#v, want the over-bound refusal and no files", resolution)
	}
	if resolution.InputTokens != 5 || resolution.OutputTokens != 6 {
		t.Fatalf("usage = %d/%d, want the spend the cut-short turn still cost", resolution.InputTokens, resolution.OutputTokens)
	}
}

// A transport failure is the resolver-unavailable verdict: it returns as an
// error, never as a resolution.
func TestRebaseAssistResolverPropagatesTransportError(t *testing.T) {
	transport := &fakeModelTransport{err: errors.New("harness: gateway transport failed")}
	resolver := NewRebaseAssistResolver(transport, "litellm/qwen3.8-27b")
	resolution, err := resolver.Resolve(context.Background(), assistRequest())
	if err == nil {
		t.Fatal("the transport failure was swallowed")
	}
	if resolution != nil {
		t.Fatalf("resolution = %#v, want none", resolution)
	}
}

// A stream error event is the transport's own redacted failure: it returns as
// an error too.
func TestRebaseAssistResolverStreamErrorIsAnError(t *testing.T) {
	transport := &fakeModelTransport{events: []Event{
		{Kind: KindError, Err: errors.New("harness: gateway returned status 503")},
	}}
	resolver := NewRebaseAssistResolver(transport, "litellm/qwen3.8-27b")
	if _, err := resolver.Resolve(context.Background(), assistRequest()); err == nil {
		t.Fatal("the stream error was swallowed")
	}
}
