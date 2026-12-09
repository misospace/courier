package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
)

// --- OpenAI-compatible stream usage report (#738) --------------------------
//
// The gateway asks every streamed turn for the provider's usage report and
// rides it on the turn's terminal event. These tests pin the request shape
// (stream_options.include_usage), that a reported usage lands on the final or
// tool terminal, that a stream the provider did not count records an explicit
// absence, that a usage the provider reported before an in-stream failure is
// not discarded as free, and that the one request a usage-field rejection
// forces is named on the terminal — the run's request accounting counts it —
// while a rejection that does not name the field names none.

// TestGatewayStreamRequestsUsageAndCarriesItOnTheFinal pins the happy path:
// the request asks for usage, and the provider's trailing usage report lands
// on the turn's final terminal.
func TestGatewayStreamRequestsUsageAndCarriesItOnTheFinal(t *testing.T) {
	gateway, mocker, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk("answer"),
		finishChunk("stop"),
		usageChunk(120, 30, 80), // prompt, completion, cached
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	// The request must ask for the usage report.
	if len(mocker.calls) != 1 {
		t.Fatalf("gateway calls = %d, want 1", len(mocker.calls))
	}
	request := decodeRequest(t, mocker.calls[0].rawBody)
	if request.StreamOptions == nil || !request.StreamOptions.IncludeUsage {
		t.Fatalf("request stream_options = %+v, want include_usage true", request.StreamOptions)
	}
	// The provider's report lands on the final terminal.
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final", last)
	}
	if last.Usage == nil {
		t.Fatal("the final terminal carries no usage, but the provider reported some")
	}
	if last.Usage.InputTokens != 120 || last.Usage.OutputTokens != 30 || last.Usage.CacheReadTokens != 80 {
		t.Fatalf("terminal usage = %+v, want the provider's report", last.Usage)
	}
	if last.RejectedRequests != 0 {
		t.Fatalf("terminal RejectedRequests = %d, want 0 (no request was rejected on this path)", last.RejectedRequests)
	}
}

// TestGatewayStreamWithoutUsageRecordsNil pins the explicit-absence rule: a
// stream the provider did not count carries a nil usage on its terminal, never
// an invented zero.
func TestGatewayStreamWithoutUsageRecordsNil(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk("answer"),
		finishChunk("stop"),
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final", last)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil (the provider reported none)", last.Usage)
	}
}

// TestGatewayStreamCarriesUsageOnAnInStreamError pins that a usage the
// provider reported before an in-stream failure is not discarded: the error
// terminal rides it, because a stream the provider already counted is not
// free.
func TestGatewayStreamCarriesUsageOnAnInStreamError(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk("partial"),
		usageChunk(90, 4, 0),
		errorChunk("boom", "provider_error"),
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindError {
		t.Fatalf("terminal event = %+v, want error", last)
	}
	if last.Usage == nil {
		t.Fatal("the error terminal carries no usage, but the provider reported some before the failure")
	}
	if last.Usage.InputTokens != 90 || last.Usage.OutputTokens != 4 {
		t.Fatalf("error-terminal usage = %+v, want the provider's pre-failure report", last.Usage)
	}
}

// TestGatewayStreamRetriesWithoutUsageWhenRejected pins the compatibility
// seam (#738): a gateway that rejects the request shape because of the
// usage request's own field gets one retry without the field, the turn
// succeeds, the transport remembers, and every later request on it omits
// stream_options. The rejected request is named on the terminal, so the
// run's request accounting counts it. Telemetry must not turn a healthy
// deployment away.
func TestGatewayStreamRetriesWithoutUsageWhenRejected(t *testing.T) {
	gateway, mocker, cleanup := gatewayFor(
		gatewayResponse{status: http.StatusBadRequest, errBody: `{"error":{"message":"unrecognized request argument supplied: stream_options","type":"invalid_request_error"}}`},
		gatewayResponse{body: sse(contentChunk("answer"), finishChunk("stop"))},
		gatewayResponse{body: sse(contentChunk("again"), finishChunk("stop"))},
	)
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final after the retry without the field", last)
	}
	if got := mocker.requestCount(); got != 2 {
		t.Fatalf("gateway requests = %d, want 2 (rejected attempt + retry without the field)", got)
	}
	if first := decodeRequest(t, mocker.calls[0].rawBody); first.StreamOptions == nil {
		t.Fatal("the first request carried no usage request; it must ask before it can be rejected")
	}
	if retry := decodeRequest(t, mocker.calls[1].rawBody); retry.StreamOptions != nil {
		t.Fatalf("retry stream_options = %+v, want the field dropped", retry.StreamOptions)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil: the accepted request asked for no usage", last.Usage)
	}
	if last.RejectedRequests != 1 {
		t.Fatalf("terminal RejectedRequests = %d, want 1 (the rejected request the provider received must be accounted)", last.RejectedRequests)
	}
	// The transport remembers: the next turn does not ask again.
	if _, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}}); err != nil {
		t.Fatal(err)
	}
	if got := mocker.requestCount(); got != 3 {
		t.Fatalf("gateway requests = %d, want 3", got)
	}
	if later := decodeRequest(t, mocker.calls[2].rawBody); later.StreamOptions != nil {
		t.Fatalf("later request stream_options = %+v, want the field remembered as unsupported", later.StreamOptions)
	}
}

// TestGatewayStreamOtherRejectionsAreNotRetried pins that a request-shape
// rejection that does not name the usage field behaves exactly as before:
// one attempt, one error, no retry theater for telemetry's sake, and the
// terminal names no extra request — the one the turn sent is the only one
// the run's accounting counts.
func TestGatewayStreamOtherRejectionsAreNotRetried(t *testing.T) {
	gateway, mocker, cleanup := gatewayFor(
		gatewayResponse{status: http.StatusBadRequest, errBody: `{"error":{"message":"unrecognized request argument supplied: messages","type":"invalid_request_error"}}`},
	)
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	if last := events[len(events)-1]; last.Kind != KindError {
		t.Fatalf("terminal event = %+v, want error", last)
	}
	if got := mocker.requestCount(); got != 1 {
		t.Fatalf("gateway requests = %d, want 1 (a rejection that does not name the field is not retried)", got)
	}
	if last := events[len(events)-1]; last.RejectedRequests != 0 {
		t.Fatalf("terminal RejectedRequests = %d, want 0 (a non-seam rejection is the turn's own request, not a fallback)", last.RejectedRequests)
	}
}

// TestGatewayStreamRetriesWithoutUsageWhenRetryAlsoFails pins that the
// rejected request is accounted even when the retry itself fails: the
// provider received two requests — the rejected usage-field attempt and the
// retried one — so the error terminal the retry produces names the rejected
// one, whatever its own outcome.
func TestGatewayStreamRetriesWithoutUsageWhenRetryAlsoFails(t *testing.T) {
	gateway, mocker, cleanup := gatewayFor(
		gatewayResponse{status: http.StatusBadRequest, errBody: `{"error":{"message":"unrecognized request argument supplied: stream_options","type":"invalid_request_error"}}`},
		gatewayResponse{status: http.StatusServiceUnavailable},
	)
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindError {
		t.Fatalf("terminal event = %+v, want error (the retry failed)", last)
	}
	if got := mocker.requestCount(); got != 2 {
		t.Fatalf("gateway requests = %d, want 2 (rejected attempt + retry)", got)
	}
	if last.RejectedRequests != 1 {
		t.Fatalf("terminal RejectedRequests = %d, want 1 (the rejected request the provider received is part of the turn's spend)", last.RejectedRequests)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil: neither request's stream reported usage", last.Usage)
	}
}

// TestGatewayStreamCarriesUsageOnTheToolTerminal pins the tool-request
// terminal: the usage the provider reported rides the last assembled tool
// request, the event the session records.
func TestGatewayStreamCarriesUsageOnTheToolTerminal(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		toolCallChunk(0, "call-1", "shell", "{}"),
		finishChunk("tool_calls"),
		usageChunk(70, 9, 0),
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindToolRequest {
		t.Fatalf("terminal event = %+v, want tool request", last)
	}
	if last.Usage == nil || last.Usage.InputTokens != 70 || last.Usage.OutputTokens != 9 {
		t.Fatalf("terminal usage = %+v, want the provider's report on the tool terminal", last.Usage)
	}
}

// TestGatewayStreamLaterUsageChunkWins pins the documented contract: the
// gateway reports the turn's usage once, on a trailing chunk, and a later
// chunk replaces an earlier one.
func TestGatewayStreamLaterUsageChunkWins(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk("answer"),
		finishChunk("stop"),
		usageChunk(10, 1, 0),
		usageChunk(120, 30, 0),
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal || last.Usage == nil || last.Usage.InputTokens != 120 || last.Usage.OutputTokens != 30 {
		t.Fatalf("terminal = %+v usage = %+v, want final with the later report", last, last.Usage)
	}
}

// errorChunk renders one OpenAI in-stream error object. The message is
// provider-controlled body data the normalizer redacts.
func errorChunk(message, typ string) string {
	return `{"error":{"message":` + jsonString(message) + `,"type":` + jsonString(typ) + `}}`
}

func jsonString(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `\"`) + `"`
}

// TestGatewayStreamRetriesWithoutUsageWhenAnyStatusNamesTheField pins that
// the fallback is not a status-class gate: a gateway that rejects unknown
// fields with 5xx gets the same one retry without the field as one that
// answers 400.
func TestGatewayStreamRetriesWithoutUsageWhenAnyStatusNamesTheField(t *testing.T) {
	gateway, mocker, cleanup := gatewayFor(
		gatewayResponse{status: http.StatusBadGateway, errBody: `{"error":{"message":"unsupported request argument stream_options","type":"api_error"}}`},
		gatewayResponse{body: sse(contentChunk("answer"), finishChunk("stop"))},
	)
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	if last := events[len(events)-1]; last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final after the retry without the field", last)
	}
	if got := mocker.requestCount(); got != 2 {
		t.Fatalf("gateway requests = %d, want 2", got)
	}
	if retry := decodeRequest(t, mocker.calls[1].rawBody); retry.StreamOptions != nil {
		t.Fatalf("retry stream_options = %+v, want the field dropped", retry.StreamOptions)
	}
	if last := events[len(events)-1]; last.RejectedRequests != 1 {
		t.Fatalf("terminal RejectedRequests = %d, want 1 (the rejected request the provider received must be accounted)", last.RejectedRequests)
	}
}

// TestGatewayStreamUnreadableUsageIsAnAbsenceNotAFailure pins the tolerance
// rule (#738): a provider or proxy that reports a fractional token count has
// not reported an exact count, so the report is an absence and the turn
// succeeds — telemetry must never fail a stream the provider counted.
func TestGatewayStreamUnreadableUsageIsAnAbsenceNotAFailure(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk("answer"),
		finishChunk("stop"),
		`{"usage":{"prompt_tokens":120.5,"completion_tokens":30,"prompt_tokens_details":{"cached_tokens":80}}}`,
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final (a fractional usage report must not fail the turn)", last)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil (a fractional count is not an exact report)", last.Usage)
	}
}

// TestGatewayStreamUnreadableUsageChunkVoidsAnEarlierExactReport pins the
// whole-report rule on the OpenAI-compatible path (#738): an exact usage
// chunk followed by one telemetry cannot honor leaves no report at all —
// the same convention the Anthropic normalizer applies — never a partial
// report whose unavailable exact counts read as zero.
func TestGatewayStreamUnreadableUsageChunkVoidsAnEarlierExactReport(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk("answer"),
		finishChunk("stop"),
		usageChunk(120, 30, 0),
		`{"usage":{"prompt_tokens":120.5,"completion_tokens":30}}`,
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final (an unusable usage chunk must not fail the turn)", last)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil: the unusable report voids the exact one beside it", last.Usage)
	}
}

// TestGatewayStreamEmptyUsageObjectIsNotAnExactReport pins the absence rule
// for a present-but-empty report (#738): a usage object that names no counts
// at all is not an exact report of zero tokens — an exact chunk it follows
// is voided with it, exactly as a fractional one voids — and the turn still
// succeeds: telemetry must never fail a stream the provider counted.
func TestGatewayStreamEmptyUsageObjectIsNotAnExactReport(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk("answer"),
		finishChunk("stop"),
		usageChunk(120, 30, 0),
		`{"usage":{}}`,
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final (an empty usage object must not fail the turn)", last)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil: a usage object naming no counts is not an exact zero report", last.Usage)
	}
}

// TestGatewayStreamUsageMissingCompletionIsNotAnExactReport pins the
// required-count rule (#738): a present usage object that names the input
// total but omits the output total is not an exact report — an absent field
// is no report at all, never a zero the provider did not state — so the
// turn's whole usage report is an absence.
func TestGatewayStreamUsageMissingCompletionIsNotAnExactReport(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk("answer"),
		finishChunk("stop"),
		`{"usage":{"prompt_tokens":120}}`,
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final (a usage object missing a required count must not fail the turn)", last)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil: a report missing the output total is not exact zero output", last.Usage)
	}
}

// TestGatewayStreamUsageMissingPromptIsNotAnExactReport pins the mirror of
// the required-count rule (#738): a present usage object that names the
// output total but omits the input total is not an exact report either.
func TestGatewayStreamUsageMissingPromptIsNotAnExactReport(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk("answer"),
		finishChunk("stop"),
		`{"usage":{"completion_tokens":30}}`,
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final (a usage object missing a required count must not fail the turn)", last)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil: a report missing the input total is not exact zero input", last.Usage)
	}
}

// TestGatewayStreamOptionalCacheSubsetDefaultsToZero pins the optional-field
// rule (#738): a provider that omits the prompt-cache subset entirely — no
// prompt_tokens_details at all — still reports exact usage, the omitted
// subset reading as its documented default of zero, never voiding the
// report and never standing in for a total the provider did not name.
func TestGatewayStreamOptionalCacheSubsetDefaultsToZero(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk("answer"),
		finishChunk("stop"),
		`{"usage":{"prompt_tokens":120,"completion_tokens":30}}`,
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final", last)
	}
	if last.Usage == nil {
		t.Fatal("the final terminal carries no usage, but the provider reported its mandatory totals")
	}
	if last.Usage.InputTokens != 120 || last.Usage.OutputTokens != 30 || last.Usage.CacheReadTokens != 0 {
		t.Fatalf("terminal usage = %+v, want the report with the omitted cache subset at zero", last.Usage)
	}
}

// TestGatewayStreamExactUsageChunkAfterUnusableOneWins pins the OpenAI
// ordering rule beside the void: a usage chunk is a self-contained report of
// both mandatory totals, so an exact chunk after an unusable one replaces it
// instead of resurrecting a voided partial — the provider stated both totals
// exactly, and nothing the later report omits is invented.
func TestGatewayStreamExactUsageChunkAfterUnusableOneWins(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk("answer"),
		finishChunk("stop"),
		`{"usage":{"prompt_tokens":120.5,"completion_tokens":30}}`,
		usageChunk(120, 30, 80),
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final", last)
	}
	if last.Usage == nil {
		t.Fatal("the final terminal carries no usage, but the provider's last chunk reported both mandatory totals exactly")
	}
	if last.Usage.InputTokens != 120 || last.Usage.OutputTokens != 30 || last.Usage.CacheReadTokens != 80 {
		t.Fatalf("terminal usage = %+v, want the later exact report", last.Usage)
	}
}

// TestGatewayStreamUnreadableCacheSubsetVoidsTheReport pins the optional
// subset's exactness rule (#738): a present-but-fractional cached_tokens
// voids the whole report exactly as a fractional mandatory total does —
// optional in presence, not in exactness — and the turn still succeeds.
func TestGatewayStreamUnreadableCacheSubsetVoidsTheReport(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk("answer"),
		finishChunk("stop"),
		`{"usage":{"prompt_tokens":120,"completion_tokens":30,"prompt_tokens_details":{"cached_tokens":80.5}}}`,
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final (an unreadable cache subset must not fail the turn)", last)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil: a present non-exact cache subset is not an exact report", last.Usage)
	}
}

// --- gateway-reported spend (#960) -----------------------------------------
//
// The LiteLLM proxy prices a request inside its own usage object, as `cost`.
// The harness records the price the gateway named and no other: an absent or
// unreadable price stays an unknown, and a token report telemetry cannot honor
// voids the price reported beside it.

// TestDecodeUsageCarriesGatewaySpend pins the spend's presence rules on the
// OpenAI-compatible report (#960): a named price rides the exact report, an
// explicit zero is a report rather than an unknown, an unreadable one is the
// absence the counts already define, and a void token report leaves no Usage at
// all: spend rides exact reports only. An unreadable price is unreadable in
// every JSON shape, and none of them void the exact counts beside it.
func TestDecodeUsageCarriesGatewaySpend(t *testing.T) {
	tests := []struct {
		name      string
		usage     string
		wantOK    bool
		wantSpend *float64
	}{
		{name: "a reported cost rides the report", usage: `{"prompt_tokens":120,"completion_tokens":30,"cost":0.0042}`, wantOK: true, wantSpend: spendPtr(0.0042)},
		{name: "an absent cost is an unknown", usage: `{"prompt_tokens":120,"completion_tokens":30}`, wantOK: true},
		{name: "an explicit zero cost is a report, not an unknown", usage: `{"prompt_tokens":120,"completion_tokens":30,"cost":0}`, wantOK: true, wantSpend: spendPtr(0)},
		{name: "a negative cost is not a report", usage: `{"prompt_tokens":120,"completion_tokens":30,"cost":-0.5}`, wantOK: true},
		{name: "an overflowing cost is not a report", usage: `{"prompt_tokens":120,"completion_tokens":30,"cost":1e999}`, wantOK: true},
		{name: "a text cost is not a report", usage: `{"prompt_tokens":120,"completion_tokens":30,"cost":"unknown"}`, wantOK: true},
		{name: "a boolean cost is not a report", usage: `{"prompt_tokens":120,"completion_tokens":30,"cost":true}`, wantOK: true},
		{name: "an object cost is not a report", usage: `{"prompt_tokens":120,"completion_tokens":30,"cost":{"amount":0.5}}`, wantOK: true},
		{name: "an array cost is not a report", usage: `{"prompt_tokens":120,"completion_tokens":30,"cost":[0.5]}`, wantOK: true},
		{name: "a null cost is not a report", usage: `{"prompt_tokens":120,"completion_tokens":30,"cost":null}`, wantOK: true},
		{name: "a void token report voids the cost with it", usage: `{"prompt_tokens":120.5,"completion_tokens":30,"cost":0.5}`, wantOK: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			usage, ok := decodeUsage(json.RawMessage(tt.usage))
			if ok != tt.wantOK {
				t.Fatalf("exact report = %t, want %t", ok, tt.wantOK)
			}
			if !tt.wantOK {
				if usage != nil {
					t.Fatalf("usage = %+v, want none with the void token report", usage)
				}
				return
			}
			switch {
			case tt.wantSpend == nil && usage.SpendUSD != nil:
				t.Fatalf("spend = %v, want nil (an unreadable price is an absence)", *usage.SpendUSD)
			case tt.wantSpend != nil && usage.SpendUSD == nil:
				t.Fatal("spend = nil, want the price the gateway named")
			case tt.wantSpend != nil && *usage.SpendUSD != *tt.wantSpend:
				t.Fatalf("spend = %v, want %v", *usage.SpendUSD, *tt.wantSpend)
			}
			if usage.InputTokens != 120 || usage.OutputTokens != 30 {
				t.Fatalf("usage = %+v, want the provider's exact token report to stand", usage)
			}
		})
	}
}

// TestOptionalSpendReadsOnlyReadableReports pins the lenient price rule itself
// (#960) on the wire shapes a gateway can send: absence, an explicit null, text,
// a boolean, an object, an array, a non-finite value, and a negative price all
// read as the same unknown, while a stated zero reads as a report.
func TestOptionalSpendReadsOnlyReadableReports(t *testing.T) {
	tests := []struct {
		name string
		raw  json.RawMessage
		want *float64
	}{
		{name: "absent"},
		{name: "empty", raw: json.RawMessage("")},
		{name: "explicit null", raw: json.RawMessage("null")},
		{name: "text", raw: json.RawMessage(`"priceless"`)},
		{name: "boolean", raw: json.RawMessage("true")},
		{name: "object", raw: json.RawMessage(`{"usd":0.5}`)},
		{name: "array", raw: json.RawMessage("[0.5]")},
		{name: "NaN", raw: json.RawMessage("NaN")},
		{name: "positive infinity", raw: json.RawMessage("Inf")},
		{name: "negative infinity", raw: json.RawMessage("-Inf")},
		{name: "overflowed exponent", raw: json.RawMessage("1e999")},
		{name: "negative", raw: json.RawMessage("-0.01")},
		{name: "free is a stated price", raw: json.RawMessage("0"), want: spendPtr(0)},
		{name: "a stated price", raw: json.RawMessage("0.0042"), want: spendPtr(0.0042)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := optionalSpend(tt.raw)
			switch {
			case tt.want == nil && got != nil:
				t.Fatalf("optionalSpend(%s) = %v, want nil", tt.raw, *got)
			case tt.want != nil && got == nil:
				t.Fatalf("optionalSpend(%s) = nil, want %v", tt.raw, *tt.want)
			case tt.want != nil && *got != *tt.want:
				t.Fatalf("optionalSpend(%s) = %v, want %v", tt.raw, *got, *tt.want)
			}
		})
	}
}

// TestDecodeUsageNamesItsCacheSubsetPlacement pins which side of the cache
// convention the OpenAI-compatible report is on (#960 review): its prompt count
// already contains the cached subset, so a total built from the parts adds it
// once.
func TestDecodeUsageNamesItsCacheSubsetPlacement(t *testing.T) {
	usage, ok := decodeUsage(json.RawMessage(`{"prompt_tokens":120,"completion_tokens":30,"prompt_tokens_details":{"cached_tokens":80}}`))
	if !ok {
		t.Fatal("want the provider's exact report")
	}
	if !usage.CacheIncludedInInput {
		t.Fatal("CacheIncludedInInput = false, want the containment this transport's report documents")
	}
	if got := usage.TokenTotal(); got != 150 {
		t.Fatalf("TokenTotal = %d, want 150 (the cached 80 is already inside prompt_tokens)", got)
	}
}

// TestGatewayStreamCarriesReportedSpendOnTheFinal pins the price on the wire
// path: the usage chunk's cost rides the turn's terminal beside the counts.
func TestGatewayStreamCarriesReportedSpendOnTheFinal(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk("answer"),
		finishChunk("stop"),
		`{"usage":{"prompt_tokens":120,"completion_tokens":30,"cost":0.0042}}`,
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Usage == nil {
		t.Fatal("the final terminal carries no usage, but the gateway reported one")
	}
	if last.Usage.SpendUSD == nil || *last.Usage.SpendUSD != 0.0042 {
		t.Fatalf("terminal spend = %v, want the gateway's report", last.Usage.SpendUSD)
	}
}

// TestGatewayStreamUnreadableSpendLeavesTheTokenReportExact pins that the
// price never reaches the turn (#960): a cost the harness cannot read is an
// absence the exact token report survives in every shape, never a failed
// stream and never a discarded report.
func TestGatewayStreamUnreadableSpendLeavesTheTokenReportExact(t *testing.T) {
	for _, cost := range []string{`"unknown"`, `true`, `{"usd":0.5}`, `[0.5]`, `null`, `-0.5`} {
		t.Run(cost, func(t *testing.T) {
			gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
				contentChunk("answer"),
				finishChunk("stop"),
				`{"usage":{"prompt_tokens":120,"completion_tokens":30,"prompt_tokens_details":{"cached_tokens":80},"cost":`+cost+`}}`,
			)})
			defer cleanup()
			events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
			if err != nil {
				t.Fatal(err)
			}
			last := events[len(events)-1]
			if last.Kind != KindFinal {
				t.Fatalf("terminal event = %+v, want final (an unreadable price must not fail the turn)", last)
			}
			if last.Usage == nil {
				t.Fatal("the final terminal carries no usage, but the gateway reported exact counts")
			}
			if last.Usage.InputTokens != 120 || last.Usage.OutputTokens != 30 || last.Usage.CacheReadTokens != 80 {
				t.Fatalf("terminal usage = %+v, want the exact counts beside the unreadable price", last.Usage)
			}
			if last.Usage.SpendUSD != nil {
				t.Fatalf("terminal spend = %v, want nil: an unreadable price is an absence", *last.Usage.SpendUSD)
			}
		})
	}
}

// TestGatewayStreamUnreadableTokenReportVoidsTheSpend pins the whole-report
// rule beside the price (#960): a usage chunk telemetry cannot read leaves no
// report at all, not a partial one that kept the price it named.
func TestGatewayStreamUnreadableTokenReportVoidsTheSpend(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk("answer"),
		finishChunk("stop"),
		`{"usage":{"prompt_tokens":120.5,"completion_tokens":30,"cost":0.5}}`,
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	if last := events[len(events)-1]; last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil: the unusable counts void the price with them", last.Usage)
	}
}

// TestMixedTransportRunCountsEachTokenOnce runs both transports' real wire
// shapes through one run's tally (#960 review): the OpenAI turn's cached subset
// sits inside its prompt count while the Messages turn names its cache counts
// beside its input, so the run's durable total adds each token once and its
// spend coverage counts the unpriced turn as unknown.
func TestMixedTransportRunCountsEachTokenOnce(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk("answer"),
		finishChunk("stop"),
		`{"usage":{"prompt_tokens":120,"completion_tokens":30,"prompt_tokens_details":{"cached_tokens":80},"cost":0.0042}}`,
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	openAIUsage := events[len(events)-1].Usage
	messagesUsage := anthropicSpendStream(t,
		map[string]any{"input_tokens": 200, "cache_read_input_tokens": 60, "cache_creation_input_tokens": 20},
		map[string]any{"output_tokens": 40})

	tally := NewModelTelemetry(nil)
	tally.ModelRequestObserved(workObservation("coordinator", "openai/m", 0, openAIUsage, 120))
	tally.ModelRequestObserved(workObservation("coder", "anthropic/m", 0, messagesUsage, 200))

	summary := tally.Summary()
	if summary.TokenTotal != 470 {
		t.Fatalf("TokenTotal = %d, want 470 (the OpenAI turn's 150 plus the Messages turn's 320)", summary.TokenTotal)
	}
	if summary.InputTokens != 320 || summary.CacheReadTokens != 140 {
		t.Fatalf("parts = %d/%d, want the providers' own figures 320/140", summary.InputTokens, summary.CacheReadTokens)
	}
	if summary.SpendReported != 1 || summary.SpendUnknown != 1 {
		t.Fatalf("spend coverage = %d/%d, want 1 priced and 1 unknown", summary.SpendReported, summary.SpendUnknown)
	}
}

func spendPtr(value float64) *float64 { return &value }

// TestGatewayStreamRetriesWithoutUsageWhenRetryTransportFails pins that the
// rejected request is accounted even when the retry dies at the transport
// layer: the provider received both requests — the rejected usage-field
// attempt and the retried one — so the transport-error terminal names the
// rejected one exactly as the success and status-failure terminals do.
func TestGatewayStreamRetriesWithoutUsageWhenRetryTransportFails(t *testing.T) {
	var requests atomic.Int32
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"error":{"message":"unrecognized request argument supplied: stream_options","type":"invalid_request_error"}}`)
			return
		}
		// Close mid-response: a transport-class failure, not a status.
		panic(http.ErrAbortHandler)
	})}
	go func() { _ = server.Serve(listener) }()
	defer func() { _ = server.Close() }()

	gateway := &Gateway{BaseURL: "http://" + listener.Addr().String()}
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindError {
		t.Fatalf("terminal event = %+v, want error (the retry died at the transport layer)", last)
	}
	var transportErr *GatewayTransportError
	if !errors.As(last.Err, &transportErr) {
		t.Fatalf("terminal error = %v, want GatewayTransportError", last.Err)
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("provider requests = %d, want 2 (rejected attempt + retried one)", got)
	}
	if last.RejectedRequests != 1 {
		t.Fatalf("terminal RejectedRequests = %d, want 1 (the rejected request is part of the turn's spend)", last.RejectedRequests)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil: neither request's stream reported usage", last.Usage)
	}
}
