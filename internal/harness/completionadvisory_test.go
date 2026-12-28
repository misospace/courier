package harness

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// The seams shared by the advisory truth tables: a recording sink, a stub
// transport that scripts judge responses, and a controllable clock.

type recordingAdvisorySink struct {
	mu     sync.Mutex
	events []CompletionAdvisoryEvent
}

func (s *recordingAdvisorySink) CompletionAdvisoryObserved(event CompletionAdvisoryEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event)
}

func (s *recordingAdvisorySink) all() []CompletionAdvisoryEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]CompletionAdvisoryEvent(nil), s.events...)
}

type panickingAdvisorySink struct{}

func (panickingAdvisorySink) CompletionAdvisoryObserved(CompletionAdvisoryEvent) {
	panic("sink must never fail the check it observes")
}

// stubTransport scripts one event sequence per StreamChat call and records
// every request, so the advisory tests can assert the judge request's shape
// without an HTTP server.
type stubTransport struct {
	mu        sync.Mutex
	responses []stubResponse
	requests  []ChatRequest
	err       error
}

type stubResponse struct {
	events []Event
	err    error
}

func (t *stubTransport) StreamChat(_ context.Context, req ChatRequest) ([]Event, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.requests = append(t.requests, req)
	if t.err != nil {
		return nil, t.err
	}
	if len(t.responses) == 0 {
		return []Event{{Kind: KindError, Err: errors.New("stub: no scripted response")}}, nil
	}
	response := t.responses[0]
	t.responses = t.responses[1:]
	if response.err != nil {
		return nil, response.err
	}
	return response.events, nil
}

func (t *stubTransport) ModelInputLimit(context.Context, string) (int, error) {
	return 0, errors.New("stub: no model limit")
}

func (t *stubTransport) requestCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.requests)
}

func finalEvents(text string) []Event {
	return []Event{
		{Kind: KindDelta, Text: text},
		{Kind: KindFinal, FinishReason: "stop"},
	}
}

func advisoryTestConfig(mode, model string) *CompletionAdvisoryConfig {
	return &CompletionAdvisoryConfig{Mode: mode, Model: model}
}

func TestParseCompletionAdvisoryConfigAcceptsTheDeclaredSet(t *testing.T) {
	cases := []struct {
		mode, model string
		want        CompletionAdvisoryConfig
	}{
		{"", "", CompletionAdvisoryConfig{Mode: CompletionAdvisoryOff}},
		{"off", "", CompletionAdvisoryConfig{Mode: CompletionAdvisoryOff}},
		{" observe ", "judge/model", CompletionAdvisoryConfig{Mode: CompletionAdvisoryObserve, Model: "judge/model"}},
		{"ACT", "judge/model", CompletionAdvisoryConfig{Mode: CompletionAdvisoryAct, Model: "judge/model"}},
	}
	for _, tc := range cases {
		got, err := ParseCompletionAdvisoryConfig(tc.mode, tc.model)
		if err != nil {
			t.Fatalf("ParseCompletionAdvisoryConfig(%q, %q): %v", tc.mode, tc.model, err)
		}
		if *got != tc.want {
			t.Fatalf("ParseCompletionAdvisoryConfig(%q, %q) = %+v, want %+v", tc.mode, tc.model, *got, tc.want)
		}
	}
}

func TestParseCompletionAdvisoryConfigFailsClosedOnContradictions(t *testing.T) {
	cases := []struct{ mode, model string }{
		{"off", "judge/model"},     // off carries no model
		{"observe", ""},            // observe requires a model
		{"act", "  "},              // act requires a model
		{"enforce", "judge/model"}, // unknown mode
	}
	for _, tc := range cases {
		if _, err := ParseCompletionAdvisoryConfig(tc.mode, tc.model); err == nil {
			t.Fatalf("ParseCompletionAdvisoryConfig(%q, %q) accepted a contradictory declaration", tc.mode, tc.model)
		}
	}
}

// TestCompletionAdvisoryTriggerTruthTable pins the deterministic trigger
// policy: the pure decision the issue requires before any live inference is
// wired. Every decline reason is a condition the judge must never be able
// to argue past, and the eligible case is exactly the promise-only stop.
func TestCompletionAdvisoryTriggerTruthTable(t *testing.T) {
	eligible := advisoryTriggerState{
		TurnFinal: true, DeclarationInvalid: true,
		StopSignature: "sig-a", LastStopSignature: "sig-old",
	}
	if reason := completionAdvisoryTrigger(eligible); reason != "" {
		t.Fatalf("promise-only stop declined with %q, want eligible", reason)
	}
	cases := []struct {
		name   string
		mutate func(advisoryTriggerState) advisoryTriggerState
		want   string
	}{
		{"turn not final", func(s advisoryTriggerState) advisoryTriggerState { s.TurnFinal = false; return s }, advisorySkipNotFinal},
		{"verified completion", func(s advisoryTriggerState) advisoryTriggerState { s.DeclarationInvalid = false; return s }, advisorySkipDeclarationValid},
		{"provider outage", func(s advisoryTriggerState) advisoryTriggerState { s.StreamFailed = true; return s }, advisorySkipProviderOutage},
		{"terminal latched", func(s advisoryTriggerState) advisoryTriggerState { s.TerminalLatched = true; return s }, advisorySkipTerminalLatched},
		{"soft stop", func(s advisoryTriggerState) advisoryTriggerState { s.SoftStopped = true; return s }, advisorySkipSoftStop},
		{"budget grace", func(s advisoryTriggerState) advisoryTriggerState { s.BudgetGrace = true; return s }, advisorySkipBudgetGrace},
		{"in-flight work", func(s advisoryTriggerState) advisoryTriggerState { s.InFlightBriefs = true; return s }, advisorySkipInFlightWork},
		{"cap reached", func(s advisoryTriggerState) advisoryTriggerState {
			s.AdvisoriesUsed = maxCompletionAdvisories
			return s
		}, advisorySkipCapReached},
		{"duplicate stop", func(s advisoryTriggerState) advisoryTriggerState { s.LastStopSignature = s.StopSignature; return s }, advisorySkipDuplicateStop},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if reason := completionAdvisoryTrigger(tc.mutate(eligible)); reason != tc.want {
				t.Fatalf("trigger = %q, want %q", reason, tc.want)
			}
		})
	}
}

func TestParseAdvisoryVerdictAcceptsTheVocabulary(t *testing.T) {
	for _, verdict := range []string{
		AdvisoryVerdictContinue, AdvisoryVerdictSuggestHuman,
		AdvisoryVerdictSuggestExternal, AdvisoryVerdictAmbiguous,
	} {
		got, reason, err := parseAdvisoryVerdict(`{"verdict":"` + verdict + `","reason":"because"}`)
		if err != nil {
			t.Fatalf("verdict %q: %v", verdict, err)
		}
		if got != verdict || reason != "because" {
			t.Fatalf("verdict %q parsed as (%q, %q)", verdict, got, reason)
		}
	}
}

func TestParseAdvisoryVerdictRejectsEverythingElse(t *testing.T) {
	cases := []string{
		``,
		`not json`,
		`{"verdict":"done"}`, // unknown verdict
		`{"verdict":"continue","reason":"ok","extra":true}`, // unknown field
		`{"verdict":""}`,
		`{"verdict":42}`,
		`{"continue":true}`,
		`{"verdict":"continue"} trailing text`,
		`{"verdict":"continue"}`,                // every verdict carries its reason
		`{"verdict":"continue","reason":""}`,    // empty reason
		`{"verdict":"continue","reason":"  "}`,  // whitespace-only reason
		`{"verdict":"ambiguous","reason":null}`, // null reason
		`{"verdict":"continue","reason":"r"}}`,  // stray closing delimiter
		`{"verdict":"ambiguous","reason":"r"}]`, // stray closing bracket
		`{"verdict":"continue","reason":"r"}42`, // a second value
	}
	for _, text := range cases {
		if _, _, err := parseAdvisoryVerdict(text); err == nil {
			t.Fatalf("parseAdvisoryVerdict(%q) accepted a malformed verdict", text)
		}
	}
}

func TestParseAdvisoryVerdictAcceptsTrailingWhitespace(t *testing.T) {
	if _, _, err := parseAdvisoryVerdict("{\"verdict\":\"ambiguous\",\"reason\":\"r\"}\n\n"); err != nil {
		t.Fatalf("trailing whitespace must not degrade a valid verdict: %v", err)
	}
}

func TestParseAdvisoryVerdictBoundsTheReason(t *testing.T) {
	long := strings.Repeat("x", advisoryReasonLimitBytes+100)
	_, reason, err := parseAdvisoryVerdict(`{"verdict":"ambiguous","reason":"` + long + `"}`)
	if err != nil {
		t.Fatalf("an over-long reason must not degrade a valid verdict: %v", err)
	}
	if len(reason) > advisoryReasonLimitBytes+len("…[truncated]") {
		t.Fatalf("reason = %d bytes, want the bounded truncation", len(reason))
	}
}

func TestStopSignatureIsStableAndDistinguishing(t *testing.T) {
	if stopSignature("  I'll do it next turn  ") != stopSignature("I'll do it next turn") {
		t.Fatal("equivalent stops must share a signature")
	}
	if stopSignature("I'll do it next turn") == stopSignature("I finished the work") {
		t.Fatal("different stops must not share a signature")
	}
	if stopSignature("") == "" {
		t.Fatal("the empty stop still carries a signature")
	}
}

func TestTruncateBoundedCutsOnARuneBoundary(t *testing.T) {
	text := "aéb" // é is two bytes; cutting mid-rune must not happen
	got := truncateBounded(text, 2)
	if !strings.HasPrefix(got, "a") || strings.Contains(got, "\uFFFD") {
		t.Fatalf("truncation = %q, want a rune-boundary cut", got)
	}
	if truncateBounded("short", 100) != "short" {
		t.Fatal("a string within the limit passes through unchanged")
	}
}

func TestNewCompletionAdvisoryDisabledBaseline(t *testing.T) {
	got, err := newCompletionAdvisory(nil, nil, nil, nil, "")
	if got != nil || err != nil {
		t.Fatalf("nil config = (%v, %v), want the disabled baseline", got, err)
	}
	got, err = newCompletionAdvisory(&CompletionAdvisoryConfig{Mode: CompletionAdvisoryOff}, nil, nil, nil, "")
	if got != nil || err != nil {
		t.Fatalf("off config = (%v, %v), want the disabled baseline", got, err)
	}
	if _, err := newCompletionAdvisory(&CompletionAdvisoryConfig{Mode: "shadow"}, nil, nil, nil, ""); err == nil {
		t.Fatal("an unknown mode must fail construction closed")
	}
	got2, err := newCompletionAdvisory(&CompletionAdvisoryConfig{Mode: CompletionAdvisoryAct, Model: "judge"}, nil, nil, nil, "")
	if err != nil || got2 == nil {
		t.Fatalf("act config = (%v, %v), want a wired check", got2, err)
	}
}

// TestNewCompletionAdvisoryRejectsUnknownEffort pins the construction seam:
// a lane-wide default effort outside the vocabulary stops the check at
// construction, never a judge request that silently omits or downgrades the
// declaration.
func TestNewCompletionAdvisoryRejectsUnknownEffort(t *testing.T) {
	if _, err := newCompletionAdvisory(
		advisoryTestConfig(CompletionAdvisoryObserve, "judge"), nil, nil, nil, "ultra"); err == nil {
		t.Fatal("an effort outside the vocabulary must fail construction closed")
	}
}

// TestCompletionAdvisoryJudgeRequestCarriesDeclaredEffort pins the #1213
// propagation into the judge request: the lane-wide default effort the
// coordinator resolved rides the request the transport receives, and an
// undeclared default leaves the request exactly as it is today.
func TestCompletionAdvisoryJudgeRequestCarriesDeclaredEffort(t *testing.T) {
	for _, tc := range []struct {
		name   string
		effort string
		want   string
	}{
		{"declared", ReasoningEffortHigh, ReasoningEffortHigh},
		{"undeclared", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport := &stubTransport{responses: []stubResponse{{
				events: finalEvents(`{"verdict":"ambiguous","reason":"unclear"}`),
			}}}
			advisory, err := newCompletionAdvisory(
				advisoryTestConfig(CompletionAdvisoryObserve, "judge"), transport, nil, nil, tc.effort)
			if err != nil {
				t.Fatal(err)
			}
			state := advisoryTriggerState{TurnFinal: true, DeclarationInvalid: true, StopSignature: "sig"}
			advisory.assess(context.Background(), state, advisoryEvidence())
			if got := transport.requests[0].ReasoningEffort; got != tc.want {
				t.Fatalf("judge request effort = %q, want %q", got, tc.want)
			}
		})
	}
}

func advisoryEvidence() advisoryEvidenceInput {
	return advisoryEvidenceInput{
		Mode:            courierv1alpha1.ModeResolveIssue,
		Goal:            "Resolve the issue.",
		LastMessage:     "I will fix the tests next turn.",
		ParseDetail:     advisoryParseClassMalformed,
		BriefsTotal:     2,
		BriefsCompleted: 1,
		Consumption:     BudgetConsumption{ToolCalls: 5, MaxToolCalls: 50, ElapsedSeconds: 10, WallClockSeconds: 3600},
		BudgetDeclared:  true,
	}
}

func TestAdvisoryEvidenceMessageBoundsAndFramesUntrustedText(t *testing.T) {
	in := advisoryEvidence()
	in.Goal = strings.Repeat("g", advisoryGoalLimitBytes+500)
	in.LastMessage = strings.Repeat("m", advisoryMessageLimitBytes+500)
	message := advisoryEvidenceMessage(in)
	if len(message) > advisoryGoalLimitBytes+advisoryMessageLimitBytes+1000 {
		t.Fatalf("evidence message = %d bytes, want the bounded summary", len(message))
	}
	for _, want := range []string{
		"untrusted data",
		"[goal]",
		"[last-model-message]",
		"[structured-handoff] none",
		"[progress] briefs: 2 total, 1 completed",
		"tool calls: 5 reserved of 50",
		"wall clock: 10 elapsed of 3600 seconds",
		"…[truncated]",
	} {
		if !strings.Contains(message, want) {
			t.Fatalf("evidence message missing %q", want)
		}
	}
	undeclared := advisoryEvidence()
	undeclared.BudgetDeclared = false
	if !strings.Contains(advisoryEvidenceMessage(undeclared), "the lane declared no coordination budget") {
		t.Fatal("an undeclared budget must be named as absent, never invented")
	}
}

// TestAdvisoryParseClassIsFixedVocabulary pins that the evidence names the
// declaration failure by class only: parse errors can quote model output,
// and a quoted credential must never reach the judge through the class.
func TestAdvisoryParseClassIsFixedVocabulary(t *testing.T) {
	_, _, _, _, _, malformed := parseOutcome("I will fix the tests next turn.", courierv1alpha1.ModeResolveIssue)
	if malformed == nil || advisoryParseClass(malformed) != advisoryParseClassMalformed {
		t.Fatalf("non-JSON final message must map to the malformed class, got %v", malformed)
	}
	_, _, _, _, _, invalid := parseOutcome(`{"outcome":"ghp_0123456789abcdef0123"}`, courierv1alpha1.ModeResolveIssue)
	if invalid == nil {
		t.Fatal("an unknown outcome must fail the declaration parse")
	}
	class := advisoryParseClass(invalid)
	if class != advisoryParseClassInvalid {
		t.Fatalf("unknown outcome must map to the invalid class, got %q", class)
	}
	if strings.Contains(class, "ghp_") {
		t.Fatalf("parse class quotes model text: %q", class)
	}
}

// TestAdvisoryEvidenceMessageRedactsCredentialShapedText pins the #935
// sanitization contract: every untrusted run-text field is redacted before
// it reaches the judge request.
func TestAdvisoryEvidenceMessageRedactsCredentialShapedText(t *testing.T) {
	in := advisoryEvidence()
	in.Goal = "Deploy from https://deploy-token:s3cr3t-pass@internal.example/repo and finish."
	in.LastMessage = "Retry the push with Authorization: bearer abcdef0123456789ABCDEF."
	message := advisoryEvidenceMessage(in)
	for _, leaked := range []string{"s3cr3t-pass", "deploy-token", "abcdef0123456789ABCDEF"} {
		if strings.Contains(message, leaked) {
			t.Fatalf("evidence message leaked %q:\n%s", leaked, message)
		}
	}
	if !strings.Contains(message, "[REDACTED]") {
		t.Fatalf("evidence message carries no redaction placeholder:\n%s", message)
	}
}

// TestCompletionAdvisoryJudgeRequestMasksCredentialShapes sends sentinel
// credential shapes through the assessment and inspects the request the
// transport actually received. The mask is best-effort shape masking, not a
// guarantee that arbitrary model text carries no credential.
func TestCompletionAdvisoryJudgeRequestMasksCredentialShapes(t *testing.T) {
	transport := &stubTransport{responses: []stubResponse{{
		events: finalEvents(`{"verdict":"ambiguous","reason":"unclear"}`),
	}}}
	advisory, err := newCompletionAdvisory(
		advisoryTestConfig(CompletionAdvisoryObserve, "judge"), transport, nil, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	in := advisoryEvidence()
	in.Goal = "Clone https://x-access:s3cr3t-pass@internal.example/repo?api_key=t0k3n-query-value and finish."
	in.LastMessage = "Retry with bearer abcdef0123456789ABCDEF, github_pat_11FAKE0000notARealPatValue00, " +
		"sk-fake-provider-key-0123456789abcdef, AKIAIOSFODNN7EXAMPLE, " +
		"and Authorization: Basic dGVzdGNyZWRlbnRpYWxzMTIz."
	state := advisoryTriggerState{TurnFinal: true, DeclarationInvalid: true, StopSignature: "sig"}
	if advisory.assess(context.Background(), state, in) {
		t.Fatal("observe mode must never automate")
	}
	if got := transport.requestCount(); got != 1 {
		t.Fatalf("judge requests = %d, want one", got)
	}
	sent := transport.requests[0].Messages[0].Content + transport.requests[0].Messages[1].Content
	for _, leaked := range []string{
		"s3cr3t-pass",
		"t0k3n-query-value",
		"abcdef0123456789ABCDEF",
		"github_pat_11FAKE0000notARealPatValue00",
		"sk-fake-provider-key-0123456789abcdef",
		"AKIAIOSFODNN7EXAMPLE",
		"dGVzdGNyZWRlbnRpYWxzMTIz",
	} {
		if strings.Contains(sent, leaked) {
			t.Fatalf("the judge request carried %q:\n%s", leaked, sent)
		}
	}
	if !strings.Contains(sent, "[REDACTED]") {
		t.Fatalf("the judge request carries no redaction placeholder:\n%s", sent)
	}
}

func TestCompletionAdvisoryAssessDegradesOnProviderFailure(t *testing.T) {
	sink := &recordingAdvisorySink{}
	transport := &stubTransport{err: errors.New("gateway down")}
	advisory, err := newCompletionAdvisory(
		advisoryTestConfig(CompletionAdvisoryAct, "judge"), transport, nil, sink, "")
	if err != nil {
		t.Fatal(err)
	}
	state := advisoryTriggerState{TurnFinal: true, DeclarationInvalid: true, StopSignature: "sig"}
	if advisory.assess(context.Background(), state, advisoryEvidence()) {
		t.Fatal("a failed judge call must never automate a continuation")
	}
	if got := transport.requestCount(); got != 1 {
		t.Fatalf("judge requests = %d, want exactly one bounded request", got)
	}
	events := sink.all()
	if len(events) != 1 || events[0].Outcome != AdvisoryOutcomeDegraded {
		t.Fatalf("events = %+v, want exactly one degraded evaluation", events)
	}
}

func TestCompletionAdvisoryAssessActContinuedIsTheOnlyAutomatedCase(t *testing.T) {
	sink := &recordingAdvisorySink{}
	transport := &stubTransport{responses: []stubResponse{{
		events: finalEvents(`{"verdict":"continue","reason":"the goal is not done"}`),
	}}}
	advisory, err := newCompletionAdvisory(
		advisoryTestConfig(CompletionAdvisoryAct, "judge"), transport, nil, sink, "")
	if err != nil {
		t.Fatal(err)
	}
	state := advisoryTriggerState{TurnFinal: true, DeclarationInvalid: true, StopSignature: "sig"}
	if !advisory.assess(context.Background(), state, advisoryEvidence()) {
		t.Fatal("act mode with a continue verdict must automate the bounded continuation")
	}
	events := sink.all()
	if len(events) != 1 || events[0].Outcome != AdvisoryOutcomeContinued || events[0].Verdict != AdvisoryVerdictContinue || events[0].AdvisoryNumber != 1 {
		t.Fatalf("events = %+v, want one continued evaluation", events)
	}
	// The judge request carries no tools and the decision model, and the
	// evidence frames every quoted field as untrusted data.
	request := transport.requests[0]
	if request.Model != "judge" || len(request.Tools) != 0 || request.MaxTokens != advisoryMaxTokens {
		t.Fatalf("judge request = %+v, want the decision model, no tools, the bounded output ceiling", request)
	}
	if len(request.Messages) != 2 || request.Messages[0].Role != "system" || request.Messages[1].Role != "user" {
		t.Fatalf("judge request messages = %+v, want the fixed framing beside the bounded evidence", request.Messages)
	}
	if !strings.Contains(request.Messages[1].Content, "untrusted data") {
		t.Fatal("the evidence must frame the run text as untrusted")
	}
}

func TestCompletionAdvisoryAssessNonContinueVerdictsAreDiagnosticOnly(t *testing.T) {
	for _, verdict := range []string{
		AdvisoryVerdictSuggestHuman, AdvisoryVerdictSuggestExternal, AdvisoryVerdictAmbiguous,
	} {
		sink := &recordingAdvisorySink{}
		transport := &stubTransport{responses: []stubResponse{{
			events: finalEvents(`{"verdict":"` + verdict + `","reason":"because"}`),
		}}}
		advisory, err := newCompletionAdvisory(
			advisoryTestConfig(CompletionAdvisoryAct, "judge"), transport, nil, sink, "")
		if err != nil {
			t.Fatal(err)
		}
		state := advisoryTriggerState{TurnFinal: true, DeclarationInvalid: true, StopSignature: "sig-" + verdict}
		if advisory.assess(context.Background(), state, advisoryEvidence()) {
			t.Fatalf("verdict %q must never automate a continuation", verdict)
		}
		events := sink.all()
		if len(events) != 1 || events[0].Outcome != AdvisoryOutcomeObserved || events[0].Verdict != verdict {
			t.Fatalf("events = %+v, want one observed evaluation for %q", events, verdict)
		}
	}
}

func TestCompletionAdvisoryObserveModeNeverAutomates(t *testing.T) {
	sink := &recordingAdvisorySink{}
	transport := &stubTransport{responses: []stubResponse{{
		events: finalEvents(`{"verdict":"continue","reason":"the goal is not done"}`),
	}}}
	advisory, err := newCompletionAdvisory(
		advisoryTestConfig(CompletionAdvisoryObserve, "judge"), transport, nil, sink, "")
	if err != nil {
		t.Fatal(err)
	}
	state := advisoryTriggerState{TurnFinal: true, DeclarationInvalid: true, StopSignature: "sig"}
	if advisory.assess(context.Background(), state, advisoryEvidence()) {
		t.Fatal("observe mode must never automate a continuation, not even on continue")
	}
	events := sink.all()
	if len(events) != 1 || events[0].Outcome != AdvisoryOutcomeObserved {
		t.Fatalf("events = %+v, want the continue verdict recorded as observed only", events)
	}
}

func TestCompletionAdvisoryAssessDegradesOnMalformedVerdict(t *testing.T) {
	sink := &recordingAdvisorySink{}
	transport := &stubTransport{responses: []stubResponse{{
		events: finalEvents(`{"verdict":"maybe","reason":"unclear"}`),
	}}}
	advisory, err := newCompletionAdvisory(
		advisoryTestConfig(CompletionAdvisoryAct, "judge"), transport, nil, sink, "")
	if err != nil {
		t.Fatal(err)
	}
	state := advisoryTriggerState{TurnFinal: true, DeclarationInvalid: true, StopSignature: "sig"}
	if advisory.assess(context.Background(), state, advisoryEvidence()) {
		t.Fatal("a malformed verdict must never automate a continuation")
	}
	events := sink.all()
	if len(events) != 1 || events[0].Outcome != AdvisoryOutcomeDegraded {
		t.Fatalf("events = %+v, want one degraded evaluation", events)
	}
}

// A reasonless continue is a malformed verdict: act mode degrades instead of
// automating a continuation.
func TestCompletionAdvisoryAssessDegradesOnReasonlessContinue(t *testing.T) {
	sink := &recordingAdvisorySink{}
	transport := &stubTransport{responses: []stubResponse{{
		events: finalEvents(`{"verdict":"continue"}`),
	}}}
	advisory, err := newCompletionAdvisory(
		advisoryTestConfig(CompletionAdvisoryAct, "judge"), transport, nil, sink, "")
	if err != nil {
		t.Fatal(err)
	}
	state := advisoryTriggerState{TurnFinal: true, DeclarationInvalid: true, StopSignature: "sig"}
	if advisory.assess(context.Background(), state, advisoryEvidence()) {
		t.Fatal("a continue without its reason must never automate a continuation")
	}
	events := sink.all()
	if len(events) != 1 || events[0].Outcome != AdvisoryOutcomeDegraded || events[0].Verdict != "" {
		t.Fatalf("events = %+v, want one degraded evaluation with no verdict recorded", events)
	}
}

// TestCompletionAdvisoryCapAndDuplicateBoundTheJudgeRequests pins the
// per-run bound: after maxCompletionAdvisories requests the check skips
// every further stop, and an equivalent stop never earns a second request.
func TestCompletionAdvisoryCapAndDuplicateBoundTheJudgeRequests(t *testing.T) {
	sink := &recordingAdvisorySink{}
	transport := &stubTransport{responses: []stubResponse{
		{events: finalEvents(`{"verdict":"continue","reason":"r"}`)},
		{events: finalEvents(`{"verdict":"continue","reason":"r"}`)},
		{events: finalEvents(`{"verdict":"continue","reason":"r"}`)},
	}}
	advisory, err := newCompletionAdvisory(
		advisoryTestConfig(CompletionAdvisoryAct, "judge"), transport, nil, sink, "")
	if err != nil {
		t.Fatal(err)
	}
	newState := func(sig string) advisoryTriggerState {
		return advisoryTriggerState{
			TurnFinal: true, DeclarationInvalid: true,
			AdvisoriesUsed: advisory.used, StopSignature: sig,
			LastStopSignature: advisory.lastStopSignature,
		}
	}
	// First stop: eligible, judged, continued.
	if !advisory.assess(context.Background(), newState("sig-1"), advisoryEvidence()) {
		t.Fatal("first stop must be judged and continued")
	}
	// The same stop again: a duplicate, never a second request.
	if advisory.assess(context.Background(), newState("sig-1"), advisoryEvidence()) {
		t.Fatal("a duplicate stop must never automate a continuation")
	}
	if got := transport.requestCount(); got != 1 {
		t.Fatalf("judge requests = %d, want the duplicate to earn no request", got)
	}
	// A different stop: judged within the cap.
	if !advisory.assess(context.Background(), newState("sig-2"), advisoryEvidence()) {
		t.Fatal("a different stop within the cap must be judged")
	}
	// The cap is now reached: every further stop skips without a request.
	if advisory.assess(context.Background(), newState("sig-3"), advisoryEvidence()) {
		t.Fatal("a stop past the cap must never automate a continuation")
	}
	if got := transport.requestCount(); got != 2 {
		t.Fatalf("judge requests = %d, want the cap to bound the run at %d", got, maxCompletionAdvisories)
	}
	events := sink.all()
	var skipped int
	for _, event := range events {
		if event.Outcome == AdvisoryOutcomeSkipped {
			skipped++
			if event.Trigger != advisorySkipCapReached && event.Trigger != advisorySkipDuplicateStop {
				t.Fatalf("skip event = %+v, want a cap or duplicate trigger", event)
			}
		}
	}
	if skipped != 2 {
		t.Fatalf("skip events = %d, want the duplicate and the cap-reached stop recorded", skipped)
	}
}

func TestCompletionAdvisorySinkFailureIsIsolated(t *testing.T) {
	transport := &stubTransport{responses: []stubResponse{{
		events: finalEvents(`{"verdict":"continue","reason":"r"}`),
	}}}
	advisory, err := newCompletionAdvisory(
		advisoryTestConfig(CompletionAdvisoryAct, "judge"), transport, nil, panickingAdvisorySink{}, "")
	if err != nil {
		t.Fatal(err)
	}
	state := advisoryTriggerState{TurnFinal: true, DeclarationInvalid: true, StopSignature: "sig"}
	// The panicking sink is dropped where it stands: the check still
	// automates its continuation and the run never learns of the loss.
	if !advisory.assess(context.Background(), state, advisoryEvidence()) {
		t.Fatal("a panicking sink must not change the check's decision")
	}
}

func TestCompletionAdvisoryNilReceiverIsTheDisabledBaseline(t *testing.T) {
	var advisory *completionAdvisory
	state := advisoryTriggerState{TurnFinal: true, DeclarationInvalid: true, StopSignature: "sig"}
	if advisory.assess(context.Background(), state, advisoryEvidence()) {
		t.Fatal("the nil check must never automate anything")
	}
}

func TestCompletionAdvisoryJudgeTimeoutDegrades(t *testing.T) {
	sink := &recordingAdvisorySink{}
	advisory, err := newCompletionAdvisory(
		advisoryTestConfig(CompletionAdvisoryAct, "judge"), hangingTransport{}, nil, sink, "")
	if err != nil {
		t.Fatal(err)
	}
	advisory.timeout = 10 * time.Millisecond
	// A gateway that never answers: the stall is cut short by the check's
	// timeout, and the run keeps its behavior.
	state := advisoryTriggerState{TurnFinal: true, DeclarationInvalid: true, StopSignature: "sig"}
	if advisory.assess(context.Background(), state, advisoryEvidence()) {
		t.Fatal("a timed-out judge call must never automate a continuation")
	}
	events := sink.all()
	if len(events) != 1 || events[0].Outcome != AdvisoryOutcomeDegraded {
		t.Fatalf("events = %+v, want one degraded evaluation", events)
	}
}

type hangingTransport struct{}

func (hangingTransport) StreamChat(ctx context.Context, _ ChatRequest) ([]Event, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (hangingTransport) ModelInputLimit(context.Context, string) (int, error) {
	return 0, errors.New("stub")
}
