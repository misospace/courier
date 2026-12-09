package harness

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// anthropicSSE renders one SSE body from data payloads, one line each, the
// shape the Messages stream uses.
func anthropicSSE(payloads ...string) string {
	var b strings.Builder
	for _, payload := range payloads {
		b.WriteString("event: placeholder\n")
		b.WriteString("data: " + payload + "\n\n")
	}
	return b.String()
}

func anthropicPayload(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

// anthropicFor builds a transport against a stub gateway streaming body, and
// returns the transport with the captured request bodies.
func anthropicFor(t *testing.T, body string) (*AnthropicTransport, *[][]byte, func()) {
	t.Helper()
	var requests [][]byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payload, _ := readAllLimited(r.Body, maxStreamContentBytes)
		requests = append(requests, payload)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(body))
	}))
	transport := &AnthropicTransport{BaseURL: server.URL, APIKey: "test-key"}
	return transport, &requests, server.Close
}

func readAllLimited(body interface{ Read([]byte) (int, error) }, limit int64) ([]byte, error) {
	return readAllBounded(body, limit)
}

func readAllBounded(body interface{ Read([]byte) (int, error) }, limit int64) ([]byte, error) {
	out := make([]byte, 0, 4096)
	buf := make([]byte, 4096)
	var total int64
	for {
		n, err := body.Read(buf)
		total += int64(n)
		if total > limit {
			return nil, errors.New("body over bound")
		}
		out = append(out, buf[:n]...)
		if err != nil {
			return out, nil
		}
	}
}

// A full tool-use turn: thinking with its signature, streaming text, a tool
// request assembled from input-JSON fragments, and a tool_use stop. Thinking
// never appears as a delta; the turn's blocks carry it verbatim, signature
// included.
func TestAnthropicStreamNormalizesThinkingTextAndToolUse(t *testing.T) {
	transport, _, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{"type": "message_start", "message": map[string]any{"id": "msg_1"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "thinking", "thinking": ""}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "thinking_delta", "thinking": "ponder"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "signature_delta", "signature": "sig-1"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 1, "content_block": map[string]any{"type": "text", "text": ""}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 1, "delta": map[string]any{"type": "text_delta", "text": "run"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 1, "delta": map[string]any{"type": "text_delta", "text": "ning"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 1}),
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 2, "content_block": map[string]any{"type": "tool_use", "id": "toolu-1", "name": "shell"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 2, "delta": map[string]any{"type": "input_json_delta", "partial_json": `{"command":"ls`}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 2, "delta": map[string]any{"type": "input_json_delta", "partial_json": ` -la"}`}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 2}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "tool_use"}}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()
	events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	var text strings.Builder
	var calls []ToolCall
	var terminal Event
	for _, event := range events {
		switch event.Kind {
		case KindDelta:
			text.WriteString(event.Text)
		case KindToolRequest:
			calls = append(calls, event.Tool)
			terminal = event
		default:
			t.Fatalf("unexpected event kind %q", event.Kind)
		}
	}
	if text.String() != "running" {
		t.Fatalf("delta text = %q; thinking must never surface as assistant text", text.String())
	}
	if len(calls) != 1 || calls[0].ID != "toolu-1" || calls[0].Name != "shell" || calls[0].Arguments != `{"command":"ls -la"}` {
		t.Fatalf("assembled tool call = %+v", calls)
	}
	if len(terminal.Blocks) != 3 {
		t.Fatalf("terminal blocks = %d; want thinking, text, tool_use", len(terminal.Blocks))
	}
	var thinking struct {
		Type      string `json:"type"`
		Thinking  string `json:"thinking"`
		Signature string `json:"signature"`
	}
	if err := json.Unmarshal(terminal.Blocks[0], &thinking); err != nil {
		t.Fatal(err)
	}
	if thinking.Type != "thinking" || thinking.Thinking != "ponder" || thinking.Signature != "sig-1" {
		t.Fatalf("thinking block = %+v; signature must ride beside the reasoning", thinking)
	}
	var toolUse struct {
		Type  string          `json:"type"`
		ID    string          `json:"id"`
		Name  string          `json:"name"`
		Input json.RawMessage `json:"input"`
	}
	if err := json.Unmarshal(terminal.Blocks[2], &toolUse); err != nil {
		t.Fatal(err)
	}
	if toolUse.Type != "tool_use" || toolUse.ID != "toolu-1" || string(toolUse.Input) != `{"command":"ls -la"}` {
		t.Fatalf("tool_use block = %+v", toolUse)
	}
}

// The continuation round-trip: the next request re-renders the assistant
// turn's provider-native blocks verbatim — thinking signature included —
// groups the tool results into one user message of tool_result blocks, keeps
// the leading system material top-level, and carries the output reservation
// as max_tokens.
func TestAnthropicContinuationRerendersBlocksVerbatim(t *testing.T) {
	first := anthropicSSE(
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "thinking"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "thinking_delta", "thinking": "ponder"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "signature_delta", "signature": "sig-1"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 1, "content_block": map[string]any{"type": "tool_use", "id": "toolu-1", "name": "shell"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 1, "delta": map[string]any{"type": "input_json_delta", "partial_json": `{"command":"ls"}`}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 1}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "tool_use"}}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	)
	second := anthropicSSE(
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "done"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	)
	responses := []string{first, second}
	var requests [][]byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payload, _ := readAllLimited(r.Body, maxStreamContentBytes)
		requests = append(requests, payload)
		_, _ = w.Write([]byte(responses[len(requests)-1]))
	}))
	defer server.Close()
	transport := &AnthropicTransport{BaseURL: server.URL}

	turnOne, err := transport.StreamChat(context.Background(), ChatRequest{
		Model:     "MiniMax-M3.1-Flash",
		MaxTokens: 1234,
		Messages:  []Message{{Role: "system", Content: "objective"}, {Role: "user", Content: "go"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	terminal := turnOne[len(turnOne)-1]
	transcript := []Message{
		{Role: "system", Content: "objective"},
		{Role: "user", Content: "go"},
		AssistantMessageWithBlocks("", []ToolCall{terminal.Tool}, terminal.Blocks),
		ToolResultMessage(ToolResult{ToolCallID: terminal.Tool.ID, Name: "shell", Content: "file listing"}),
	}
	turnTwo, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", MaxTokens: 1234, Messages: transcript})
	if err != nil {
		t.Fatal(err)
	}
	if last := turnTwo[len(turnTwo)-1]; last.Kind != KindFinal || last.FinishReason != "stop" {
		t.Fatalf("second turn terminal = %+v", last)
	}
	if len(requests) != 2 {
		t.Fatalf("captured %d requests", len(requests))
	}
	var wire struct {
		Model     string `json:"model"`
		MaxTokens int    `json:"max_tokens"`
		System    string `json:"system"`
		Messages  []struct {
			Role    string           `json:"role"`
			Content []map[string]any `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(requests[1], &wire); err != nil {
		t.Fatal(err)
	}
	if wire.Model != "MiniMax-M3.1-Flash" || wire.MaxTokens != 1234 {
		t.Fatalf("request header = model %q max_tokens %d", wire.Model, wire.MaxTokens)
	}
	if wire.System != "objective" {
		t.Fatalf("system = %q; leading system material must stay top-level", wire.System)
	}
	// The leading system message is top-level system, so the wire carries
	// three messages: user, assistant, grouped tool results.
	if len(wire.Messages) != 3 {
		t.Fatalf("messages = %d; want user, assistant, grouped tool results", len(wire.Messages))
	}
	if wire.Messages[0].Role != "user" || wire.Messages[2].Role != "user" {
		t.Fatalf("roles = %q/%q", wire.Messages[0].Role, wire.Messages[2].Role)
	}
	// The assistant message's blocks re-render verbatim: the thinking block
	// keeps its signature, the tool_use keeps its input object.
	assistant := wire.Messages[1]
	if assistant.Role != "assistant" || len(assistant.Content) != 2 {
		t.Fatalf("assistant message = %+v", assistant)
	}
	thinkingJSON, _ := json.Marshal(assistant.Content[0])
	var thinking map[string]any
	if err := json.Unmarshal(thinkingJSON, &thinking); err != nil {
		t.Fatal(err)
	}
	if thinking["type"] != "thinking" || thinking["thinking"] != "ponder" || thinking["signature"] != "sig-1" {
		t.Fatalf("re-rendered thinking = %s", thinkingJSON)
	}
	toolUseJSON, _ := json.Marshal(assistant.Content[1])
	var toolUse map[string]any
	if err := json.Unmarshal(toolUseJSON, &toolUse); err != nil {
		t.Fatal(err)
	}
	if toolUse["type"] != "tool_use" || toolUse["id"] != "toolu-1" {
		t.Fatalf("re-rendered tool_use = %s", toolUseJSON)
	}
	// The tool results group into one user message of tool_result blocks.
	if len(wire.Messages[2].Content) != 1 {
		t.Fatalf("tool-result message blocks = %d", len(wire.Messages[2].Content))
	}
	resultJSON, _ := json.Marshal(wire.Messages[2].Content[0])
	var result map[string]any
	if err := json.Unmarshal(resultJSON, &result); err != nil {
		t.Fatal(err)
	}
	if result["type"] != "tool_result" || result["tool_use_id"] != "toolu-1" {
		t.Fatalf("tool_result block = %s", resultJSON)
	}
}

// A final turn without tools: text deltas plus a terminal final whose blocks
// still carry the thinking verbatim.
func TestAnthropicStreamFinalCarriesBlocks(t *testing.T) {
	transport, _, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "thinking"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "thinking_delta", "thinking": "hidden"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 1, "content_block": map[string]any{"type": "text"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 1, "delta": map[string]any{"type": "text_delta", "text": "answer"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 1}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()
	events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal || last.FinishReason != "stop" {
		t.Fatalf("terminal = %+v", last)
	}
	if len(last.Blocks) != 2 {
		t.Fatalf("final blocks = %d", len(last.Blocks))
	}
	if !strings.Contains(string(last.Blocks[0]), `"hidden"`) {
		t.Fatalf("thinking block = %s", last.Blocks[0])
	}
}

// In-stream and HTTP failures normalize into the same safe classes, never
// echoing provider bodies.
func TestAnthropicErrorClassification(t *testing.T) {
	t.Run("http 429 is transient and retryable", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}`))
		}))
		defer server.Close()
		transport := &AnthropicTransport{BaseURL: server.URL}
		events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "m"})
		if err != nil {
			t.Fatal(err)
		}
		last := events[len(events)-1]
		if last.Kind != KindError {
			t.Fatalf("terminal = %+v", last)
		}
		var gatewayErr *GatewayError
		if !errors.As(last.Err, &gatewayErr) || !gatewayErr.Retryable {
			t.Fatalf("error = %v; want retryable gateway error", last.Err)
		}
	})
	t.Run("in-stream overloaded error is retryable and redacted", func(t *testing.T) {
		transport, _, cleanup := anthropicFor(t, anthropicSSE(
			anthropicPayload(t, map[string]any{"type": "error", "error": map[string]any{"type": "overloaded_error", "message": "secret endpoint detail"}}),
		))
		defer cleanup()
		events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "m"})
		if err != nil {
			t.Fatal(err)
		}
		last := events[len(events)-1]
		var gatewayErr *GatewayError
		if !errors.As(last.Err, &gatewayErr) || !gatewayErr.Retryable || gatewayErr.Availability != ProviderUnavailable {
			t.Fatalf("error = %v; want retryable unavailable", last.Err)
		}
		if strings.Contains(last.Err.Error(), "secret endpoint detail") {
			t.Fatalf("provider body leaked: %v", last.Err)
		}
	})
}

// Fail-closed wire handling: a stream without message_stop, an unhandled
// stop reason, and unknown event types are errors, never partial successes.
func TestAnthropicStreamFailsClosed(t *testing.T) {
	t.Run("no message_stop is truncated", func(t *testing.T) {
		transport, _, cleanup := anthropicFor(t, anthropicSSE(
			anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text"}}),
			anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "partial"}}),
			anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
		))
		defer cleanup()
		events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "m"})
		if err != nil {
			t.Fatal(err)
		}
		if last := events[len(events)-1]; last.Kind != KindError || !errors.Is(last.Err, ErrStreamTruncated) {
			t.Fatalf("terminal = %+v", last)
		}
	})
	t.Run("pause_turn has no normalized meaning", func(t *testing.T) {
		transport, _, cleanup := anthropicFor(t, anthropicSSE(
			anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "pause_turn"}}),
			anthropicPayload(t, map[string]any{"type": "message_stop"}),
		))
		defer cleanup()
		events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "m"})
		if err != nil {
			t.Fatal(err)
		}
		if last := events[len(events)-1]; last.Kind != KindError {
			t.Fatalf("terminal = %+v; a pause must never read as a completed turn", last)
		}
	})
	t.Run("unknown event type fails closed", func(t *testing.T) {
		transport, _, cleanup := anthropicFor(t, anthropicSSE(
			anthropicPayload(t, map[string]any{"type": "carrier_pigeon"}),
		))
		defer cleanup()
		events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "m"})
		if err != nil {
			t.Fatal(err)
		}
		if last := events[len(events)-1]; last.Kind != KindError {
			t.Fatalf("terminal = %+v", last)
		}
	})
	t.Run("tool_use without a valid input object is rejected", func(t *testing.T) {
		transport, _, cleanup := anthropicFor(t, anthropicSSE(
			anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "tool_use", "id": "t1", "name": "shell"}}),
			anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
			anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "tool_use"}}),
			anthropicPayload(t, map[string]any{"type": "message_stop"}),
		))
		defer cleanup()
		events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "m"})
		if err != nil {
			t.Fatal(err)
		}
		if last := events[len(events)-1]; last.Kind != KindError {
			t.Fatalf("terminal = %+v", last)
		}
	})
}

// The declared transport selects the implementation explicitly and fails
// closed on anything else; one build runs both lanes (acceptance 1 and 8).
func TestTransportSelection(t *testing.T) {
	if _, err := ParseWire("grpc"); err == nil {
		t.Fatal("unknown transport must fail closed")
	}
	if wire, err := ParseWire(""); err != nil || wire != WireOpenAI {
		t.Fatalf("empty transport = %q, %v; want the openai default", wire, err)
	}
	if _, err := NewModelTransport("anthropic", "", "", nil, ExhaustionSignals{}); err == nil {
		t.Fatal("a transport without an endpoint must fail closed")
	}
	anthropic, err := NewModelTransport("anthropic", "http://gw/v1", "", nil, ExhaustionSignals{})
	if err != nil {
		t.Fatal(err)
	}
	openai, err := NewModelTransport("openai", "http://gw/v1", "", nil, ExhaustionSignals{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := anthropic.(*AnthropicTransport); !ok {
		t.Fatalf("anthropic lane built %T", anthropic)
	}
	if _, ok := openai.(*Gateway); !ok {
		t.Fatalf("openai lane built %T", openai)
	}
}

// The Messages API requires max_tokens on every request: the caller's
// declared output reservation overrides, and an undeclared lane sends the
// documented request-shape floor.
func TestAnthropicMaxTokens(t *testing.T) {
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payload, _ := readAllLimited(r.Body, maxStreamContentBytes)
		var body map[string]any
		_ = json.Unmarshal(payload, &body)
		bodies = append(bodies, body)
		_, _ = w.Write([]byte(anthropicSSE(
			anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}}),
			anthropicPayload(t, map[string]any{"type": "message_stop"}),
		)))
	}))
	defer server.Close()
	transport := &AnthropicTransport{BaseURL: server.URL}
	if _, err := transport.StreamChat(context.Background(), ChatRequest{Model: "m", MaxTokens: 512, Messages: []Message{{Role: "user", Content: "hi"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := transport.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}}); err != nil {
		t.Fatal(err)
	}
	if got := bodies[0]["max_tokens"].(float64); got != 512 {
		t.Fatalf("declared max_tokens = %v", got)
	}
	if got := bodies[1]["max_tokens"].(float64); got != anthropicMaxTokensFallback {
		t.Fatalf("fallback max_tokens = %v; want the documented request-shape floor", got)
	}
}

// Regression for the #716 review's merge blocker: a production session pins
// several leading system messages — goal plus harness framing, lane framing,
// skills index — and every one of them must reach the top-level system field
// in order, joined by the stable separator, none dropped, none duplicated
// into messages. The first non-system message ends the collection, and a
// mid-transcript system message (the compaction digest) still renders as a
// user block instead of system material.
func TestAnthropicLeadingSystemMessagesAllPreserved(t *testing.T) {
	var bodies [][]byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payload, _ := readAllLimited(r.Body, maxStreamContentBytes)
		bodies = append(bodies, payload)
		_, _ = w.Write([]byte(anthropicSSE(
			anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text"}}),
			anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "ok"}}),
			anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
			anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}}),
			anthropicPayload(t, map[string]any{"type": "message_stop"}),
		)))
	}))
	defer server.Close()
	transport := &AnthropicTransport{BaseURL: server.URL}
	transcript := []Message{
		{Role: "system", Content: "goal: land the fix"},
		{Role: "system", Content: "harness framing: bounded steps"},
		{Role: "system", Content: "skills index: shell, git"},
		{Role: "user", Content: "go"},
		{Role: "system", Content: "[compacted: digest]"},
		{Role: "user", Content: "continue"},
	}
	if _, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: transcript}); err != nil {
		t.Fatal(err)
	}
	if len(bodies) != 1 {
		t.Fatalf("captured %d requests", len(bodies))
	}
	var wire struct {
		System   string `json:"system"`
		Messages []struct {
			Role    string           `json:"role"`
			Content []map[string]any `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(bodies[0], &wire); err != nil {
		t.Fatal(err)
	}
	want := "goal: land the fix\n\nharness framing: bounded steps\n\nskills index: shell, git"
	if wire.System != want {
		t.Fatalf("system = %q; want all three pinned messages in order joined by the separator", wire.System)
	}
	for i, message := range wire.Messages {
		if message.Role == "system" {
			t.Fatalf("message %d rendered as system role; the wire has no such role", i)
		}
		for _, block := range message.Content {
			blockJSON, _ := json.Marshal(block)
			for _, pinned := range []string{"goal: land the fix", "harness framing: bounded steps", "skills index: shell, git"} {
				if strings.Contains(string(blockJSON), pinned) {
					t.Fatalf("pinned system content %q duplicated into messages at %d: %s", pinned, i, blockJSON)
				}
			}
		}
	}
	if len(wire.Messages) != 3 {
		t.Fatalf("messages = %d; want user, digest user block, user", len(wire.Messages))
	}
	digestJSON, _ := json.Marshal(wire.Messages[1].Content[0])
	var digest map[string]any
	if err := json.Unmarshal(digestJSON, &digest); err != nil {
		t.Fatal(err)
	}
	if digest["type"] != "text" || digest["text"] != "[compacted: digest]" {
		t.Fatalf("mid-transcript system message = %s; want the compaction-digest user block", digestJSON)
	}
}

// The production pinned shape renders into the Messages API request
// (#762 regression): the leading system framing — harness framing, lane
// framing, skills index — joins in the top-level system field, and the goal
// pins last as the user task turn the model answers. The renderer re-roles
// nothing; the transcript's own role split is what satisfies the API.
func TestAnthropicRendersTheProductionPinnedShape(t *testing.T) {
	var bodies [][]byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payload, _ := readAllLimited(r.Body, maxStreamContentBytes)
		bodies = append(bodies, payload)
		_, _ = w.Write([]byte(anthropicSSE(
			anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text"}}),
			anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "ok"}}),
			anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
			anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}}),
			anthropicPayload(t, map[string]any{"type": "message_stop"}),
		)))
	}))
	defer server.Close()
	transport := &AnthropicTransport{BaseURL: server.URL}
	transcript := []Message{
		{Role: "system", Content: harnessFraming(courierv1alpha1.ModeResolveIssue)},
		{Role: "system", Content: "lane framing: production native canary"},
		{Role: "system", Content: "skills index: shell, git"},
		{Role: "user", Content: "goal: land the fix"},
	}
	if _, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: transcript}); err != nil {
		t.Fatal(err)
	}
	if len(bodies) != 1 {
		t.Fatalf("captured %d requests", len(bodies))
	}
	if strings.Contains(string(bodies[0]), `"messages":null`) {
		t.Fatalf("wire marshaled a null messages array: %s", bodies[0])
	}
	var wire struct {
		System   string `json:"system"`
		Messages []struct {
			Role    string           `json:"role"`
			Content []map[string]any `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(bodies[0], &wire); err != nil {
		t.Fatal(err)
	}
	if len(wire.Messages) != 1 {
		t.Fatalf("messages = %d entries; want exactly the user task turn", len(wire.Messages))
	}
	if wire.Messages[0].Role != "user" {
		t.Fatalf("task turn role = %q; want user", wire.Messages[0].Role)
	}
	if len(wire.Messages[0].Content) != 1 {
		t.Fatalf("task turn carries %d blocks; want one text block", len(wire.Messages[0].Content))
	}
	blockJSON, _ := json.Marshal(wire.Messages[0].Content[0])
	var block map[string]any
	if err := json.Unmarshal(blockJSON, &block); err != nil {
		t.Fatal(err)
	}
	if block["type"] != "text" || block["text"] != "goal: land the fix" {
		t.Fatalf("task turn block = %s; want the goal verbatim", blockJSON)
	}
	if !strings.Contains(wire.System, "lane framing: production native canary") || !strings.Contains(wire.System, "skills index: shell, git") || !strings.Contains(wire.System, harnessFraming(courierv1alpha1.ModeResolveIssue)) {
		t.Fatalf("system = %q; want the harness framing, the lane framing, and the skills index joined in the system field", wire.System)
	}
	if strings.Contains(wire.System, "goal: land the fix") {
		t.Fatalf("system = %q; the task text must never ride the system field", wire.System)
	}
}

// Regression for #724/#725: a transcript that renders zero wire messages
// must marshal the array as [] — a nil slice marshals "messages": null,
// which litellm's /v1/messages normalizer 500s on. Production assembly
// never builds an all-system transcript — the task pins as the user turn —
// but the non-null guarantee holds for any transcript the renderer receives.
func TestAnthropicAllSystemTranscriptRendersNonNullMessages(t *testing.T) {
	var bodies [][]byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payload, _ := readAllLimited(r.Body, maxStreamContentBytes)
		bodies = append(bodies, payload)
		_, _ = w.Write([]byte(anthropicSSE(
			anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text"}}),
			anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "ok"}}),
			anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
			anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}}),
			anthropicPayload(t, map[string]any{"type": "message_stop"}),
		)))
	}))
	defer server.Close()
	transport := &AnthropicTransport{BaseURL: server.URL}
	if _, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: []Message{
		{Role: "system", Content: "goal: land the fix"},
	}}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(bodies[0]), `"messages":null`) {
		t.Fatalf("wire marshaled a null messages array: %s", bodies[0])
	}
	var wire struct {
		System   string `json:"system"`
		Messages []struct {
			Role string `json:"role"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(bodies[0], &wire); err != nil {
		t.Fatal(err)
	}
	if wire.System != "goal: land the fix" {
		t.Fatalf("system = %q; want the pinned message in the system field", wire.System)
	}
	if len(wire.Messages) != 0 {
		t.Fatalf("messages = %+v; want an empty array, nothing promoted", wire.Messages)
	}
}

// TestAnthropicStreamCarriesUsageFromStartAndDelta pins the Messages usage
// assembly (#738): the input and prompt-cache counts come from the message's
// opening envelope, and the output count is the cumulative value the last
// message_delta carries. The assembled report rides the turn's final terminal.
func TestAnthropicStreamCarriesUsageFromStartAndDelta(t *testing.T) {
	transport, _, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{
			"type":    "message_start",
			"message": map[string]any{"id": "msg_1", "usage": map[string]any{"input_tokens": 250, "cache_read_input_tokens": 100, "cache_creation_input_tokens": 20}},
		}),
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text", "text": ""}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "done"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
		// Cumulative within the message: each value replaces the previous.
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}, "usage": map[string]any{"output_tokens": 30}}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{}, "usage": map[string]any{"output_tokens": 45}}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()
	events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final", last)
	}
	if last.Usage == nil {
		t.Fatal("the final terminal carries no usage, but the provider reported some")
	}
	if last.Usage.InputTokens != 250 {
		t.Fatalf("input tokens = %d, want 250 (from message_start)", last.Usage.InputTokens)
	}
	if last.Usage.CacheReadTokens != 100 {
		t.Fatalf("cache-read tokens = %d, want 100 (from message_start)", last.Usage.CacheReadTokens)
	}
	if last.Usage.CacheWriteTokens != 20 {
		t.Fatalf("cache-write tokens = %d, want 20 (from message_start)", last.Usage.CacheWriteTokens)
	}
	if last.Usage.OutputTokens != 45 {
		t.Fatalf("output tokens = %d, want 45 (the last cumulative message_delta)", last.Usage.OutputTokens)
	}
}

// --- gateway-reported spend on the Messages stream (#960) -------------------

// anthropicSpendStream runs one Messages turn with the usage objects the caller
// names: a nil object means the event named no usage at all. It returns the
// usage the turn's terminal carries.
func anthropicSpendStream(t *testing.T, startUsage map[string]any, deltaUsages ...map[string]any) *Usage {
	t.Helper()
	payloads := []string{anthropicPayload(t, map[string]any{"type": "message_start", "message": map[string]any{"id": "msg_1", "usage": startUsage}})}
	for _, usage := range deltaUsages {
		payloads = append(payloads, anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}, "usage": usage}))
	}
	payloads = append(payloads, anthropicPayload(t, map[string]any{"type": "message_stop"}))
	transport, _, cleanup := anthropicFor(t, anthropicSSE(payloads...))
	defer cleanup()
	events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final", last)
	}
	return last.Usage
}

// TestAnthropicStreamCarriesGatewaySpend pins the price the Messages stream
// reports (#960): either usage object may name it, the later value stands as
// the cumulative count beside it does, and an object that names no price leaves
// the unknown standing rather than pricing the turn at zero.
func TestAnthropicStreamCarriesGatewaySpend(t *testing.T) {
	tests := []struct {
		name       string
		start      map[string]any
		deltas     []map[string]any
		wantUsage  bool
		wantSpend  *float64
		wantInput  int64
		wantOutput int64
	}{
		{
			name:      "the opening envelope prices the turn",
			start:     map[string]any{"input_tokens": 250, "cost": 0.0011},
			deltas:    []map[string]any{{"output_tokens": 45}},
			wantUsage: true, wantSpend: spendPtr(0.0011), wantInput: 250, wantOutput: 45,
		},
		{
			name:      "the last priced delta stands",
			start:     map[string]any{"input_tokens": 250, "cost": 0.0011},
			deltas:    []map[string]any{{"output_tokens": 30, "cost": 0.0029}, {"output_tokens": 45, "cost": 0.0042}},
			wantUsage: true, wantSpend: spendPtr(0.0042), wantInput: 250, wantOutput: 45,
		},
		{
			name:      "an unpriced delta keeps the price the stream already named",
			start:     map[string]any{"input_tokens": 250},
			deltas:    []map[string]any{{"output_tokens": 30, "cost": 0.0029}, {"output_tokens": 45}},
			wantUsage: true, wantSpend: spendPtr(0.0029), wantInput: 250, wantOutput: 45,
		},
		{
			name:      "a report naming no price is an unknown",
			start:     map[string]any{"input_tokens": 250},
			deltas:    []map[string]any{{"output_tokens": 45}},
			wantUsage: true, wantInput: 250, wantOutput: 45,
		},
		{
			name:      "an unreadable price leaves the counts exact",
			start:     map[string]any{"input_tokens": 250},
			deltas:    []map[string]any{{"output_tokens": 45, "cost": -0.5}},
			wantUsage: true, wantInput: 250, wantOutput: 45,
		},
		{
			name:      "a text price in the opening envelope is an unknown beside exact counts",
			start:     map[string]any{"input_tokens": 250, "cache_read_input_tokens": 60, "cost": "unknown"},
			deltas:    []map[string]any{{"output_tokens": 45}},
			wantUsage: true, wantInput: 250, wantOutput: 45,
		},
		{
			name:      "an object price in the opening envelope is an unknown",
			start:     map[string]any{"input_tokens": 250, "cost": map[string]any{"usd": 0.5}},
			deltas:    []map[string]any{{"output_tokens": 45}},
			wantUsage: true, wantInput: 250, wantOutput: 45,
		},
		{
			name:      "a text price in a delta is an unknown beside the exact count",
			start:     map[string]any{"input_tokens": 250},
			deltas:    []map[string]any{{"output_tokens": 45, "cost": "unknown"}},
			wantUsage: true, wantInput: 250, wantOutput: 45,
		},
		{
			name:      "a boolean price in a delta is an unknown",
			start:     map[string]any{"input_tokens": 250},
			deltas:    []map[string]any{{"output_tokens": 45, "cost": true}},
			wantUsage: true, wantInput: 250, wantOutput: 45,
		},
		{
			name:      "a null price in a delta keeps the price the envelope named",
			start:     map[string]any{"input_tokens": 250, "cost": 0.0011},
			deltas:    []map[string]any{{"output_tokens": 45, "cost": nil}},
			wantUsage: true, wantSpend: spendPtr(0.0011), wantInput: 250, wantOutput: 45,
		},
		{
			name:   "unusable counts void the price named beside them",
			start:  map[string]any{"input_tokens": 250.5, "cost": 0.5},
			deltas: []map[string]any{{"output_tokens": 45}},
		},
		{
			name:   "a stream naming no usage prices nothing",
			start:  nil,
			deltas: []map[string]any{nil},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			usage := anthropicSpendStream(t, tt.start, tt.deltas...)
			if !tt.wantUsage {
				if usage != nil {
					t.Fatalf("terminal usage = %+v, want none", usage)
				}
				return
			}
			if usage == nil {
				t.Fatal("the terminal carries no usage, but the provider reported exact counts")
			}
			if usage.InputTokens != tt.wantInput || usage.OutputTokens != tt.wantOutput {
				t.Fatalf("counts = %d/%d, want %d/%d", usage.InputTokens, usage.OutputTokens, tt.wantInput, tt.wantOutput)
			}
			switch {
			case tt.wantSpend == nil && usage.SpendUSD != nil:
				t.Fatalf("terminal spend = %v, want nil", *usage.SpendUSD)
			case tt.wantSpend != nil && usage.SpendUSD == nil:
				t.Fatal("terminal spend = nil, want the price the gateway named")
			case tt.wantSpend != nil && *usage.SpendUSD != *tt.wantSpend:
				t.Fatalf("terminal spend = %v, want %v", *usage.SpendUSD, *tt.wantSpend)
			}
		})
	}
}

// TestAnthropicUsageCountsCacheBesideInput pins the Messages side of the cache
// convention (#960 review): the envelope names its cache counts beside the input
// count, so a total built from the parts adds them.
func TestAnthropicUsageCountsCacheBesideInput(t *testing.T) {
	usage := anthropicSpendStream(t,
		map[string]any{"input_tokens": 200, "cache_read_input_tokens": 60, "cache_creation_input_tokens": 20},
		map[string]any{"output_tokens": 40})
	if usage == nil {
		t.Fatal("the terminal carries no usage, but the provider reported exact counts")
	}
	if usage.CacheIncludedInInput {
		t.Fatal("CacheIncludedInInput = true, want the Messages report's documented containment-free counts")
	}
	if got := usage.TokenTotal(); got != 320 {
		t.Fatalf("TokenTotal = %d, want 320 (200 input + 60 read + 20 write + 40 output)", got)
	}
}

// TestAnthropicStreamWithoutUsageRecordsNil pins the explicit-absence rule for
// the Messages stream: a stream that never reports usage carries a nil usage on
// its terminal, never an invented zero.
func TestAnthropicStreamWithoutUsageRecordsNil(t *testing.T) {
	transport, _, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{"type": "message_start", "message": map[string]any{"id": "msg_1"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text", "text": ""}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "done"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()
	events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: []Message{{Role: "user", Content: "hi"}}})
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

// TestAnthropicStreamCarriesUsageOnAnError pins that a usage the provider
// reported before an in-stream failure is not discarded: the error terminal
// rides the input and cache counts the opening envelope already named.
func TestAnthropicStreamCarriesUsageOnAnError(t *testing.T) {
	transport, _, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{
			"type":    "message_start",
			"message": map[string]any{"id": "msg_1", "usage": map[string]any{"input_tokens": 250, "cache_read_input_tokens": 100}},
		}),
		anthropicPayload(t, map[string]any{"type": "error", "error": map[string]any{"type": "overloaded_error", "message": "overloaded"}}),
	))
	defer cleanup()
	events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindError {
		t.Fatalf("terminal event = %+v, want error", last)
	}
	if last.Usage == nil || last.Usage.InputTokens != 250 || last.Usage.CacheReadTokens != 100 {
		t.Fatalf("error-terminal usage = %+v, want the provider's pre-failure report", last.Usage)
	}
}

// TestAnthropicStreamStartOnlyUsage pins the partial-report convention: a
// stream whose provider names the input count in message_start and never
// sends a message_delta usage reports what was given — the request counts as
// reported, and the unreported output reads as zero inside a reported usage,
// never as an unreported request.
func TestAnthropicStreamStartOnlyUsage(t *testing.T) {
	transport, _, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{
			"type":    "message_start",
			"message": map[string]any{"id": "msg_1", "usage": map[string]any{"input_tokens": 250}},
		}),
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text", "text": ""}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "done"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()
	events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final", last)
	}
	if last.Usage == nil || last.Usage.InputTokens != 250 || last.Usage.OutputTokens != 0 {
		t.Fatalf("terminal usage = %+v, want the start envelope's report with output unreported", last.Usage)
	}
}

// TestAnthropicStreamUnreadableUsageIsAnAbsenceNotAFailure pins the
// tolerance rule (#738): a proxy that reports a fractional output count has
// not reported an exact count, so the turn's whole report is an absence — a
// report telemetry cannot honor is no report, never a partial one whose
// unavailable counts read as zeros — and the turn succeeds: on the Messages
// path as on the OpenAI-compatible one, telemetry must never fail a stream
// the provider produced.
func TestAnthropicStreamUnreadableUsageIsAnAbsenceNotAFailure(t *testing.T) {
	transport, _, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{
			"type":    "message_start",
			"message": map[string]any{"id": "msg_1", "usage": map[string]any{"input_tokens": 250}},
		}),
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text", "text": ""}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "done"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
		anthropicPayload(t, json.RawMessage(`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":12.5}}`)),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()
	events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final (a non-exact usage report must not fail the turn)", last)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil: a non-exact count voids the whole report, never a partial one with a zero output", last.Usage)
	}
}

// TestAnthropicStreamUnreadableStartUsageIsAnAbsenceToo pins the mirror of
// the delta rule (#738): an opening envelope whose usage object is not an
// exact whole-token count is not a report either, and a later exact
// message_delta count cannot resurrect the report the envelope voided — the
// turn's whole report stays an absence.
func TestAnthropicStreamUnreadableStartUsageIsAnAbsenceToo(t *testing.T) {
	transport, _, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{
			"type":    "message_start",
			"message": map[string]any{"id": "msg_1", "usage": map[string]any{"input_tokens": 250.5}},
		}),
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text", "text": ""}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "done"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}, "usage": map[string]any{"output_tokens": 30}}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()
	events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final (a non-exact envelope report must not fail the turn)", last)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil: a non-exact envelope voids the report a later exact delta cannot resurrect", last.Usage)
	}
}

// TestAnthropicStreamLaterUnreadableUsageVoidsTheReport pins that the
// non-exact rule is not first-wins filtering (#738): a stream whose exact
// reports already assembled a partial account still loses the whole report
// when a later message_delta count is not exact — the partial counts
// already decoded are discarded with it.
func TestAnthropicStreamLaterUnreadableUsageVoidsTheReport(t *testing.T) {
	transport, _, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{
			"type":    "message_start",
			"message": map[string]any{"id": "msg_1", "usage": map[string]any{"input_tokens": 250}},
		}),
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text", "text": ""}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "done"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{}, "usage": map[string]any{"output_tokens": 30}}),
		anthropicPayload(t, json.RawMessage(`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":30.5}}`)),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()
	events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final", last)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil: a later non-exact count voids the partial report already assembled", last.Usage)
	}
}

// TestAnthropicStreamOutOfOrderStartKeepsAnExactOutput pins the assembly
// robustness (#738): a stream whose exact output delta precedes its exact
// opening envelope keeps both counts — the envelope fills in the input-side
// counts without discarding the output count already recorded exactly, so
// no count the provider reported is ever lost to a zero.
func TestAnthropicStreamOutOfOrderStartKeepsAnExactOutput(t *testing.T) {
	transport, _, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}, "usage": map[string]any{"output_tokens": 30}}),
		anthropicPayload(t, map[string]any{
			"type":    "message_start",
			"message": map[string]any{"id": "msg_1", "usage": map[string]any{"input_tokens": 250}},
		}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()
	events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final", last)
	}
	if last.Usage == nil || last.Usage.InputTokens != 250 || last.Usage.OutputTokens != 30 {
		t.Fatalf("terminal usage = %+v, want the assembled report: the envelope's input beside the delta's exact output", last.Usage)
	}
}

// TestAnthropicStreamEmptyStartUsageIsNotAnExactReport pins the absence rule
// for a present-but-empty envelope (#738): a message_start usage object that
// names no counts at all is not an exact report of zero input tokens, and it
// voids the turn's whole account exactly as a fractional envelope does — a
// later exact output count cannot resurrect the report the envelope voided.
func TestAnthropicStreamEmptyStartUsageIsNotAnExactReport(t *testing.T) {
	transport, _, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{
			"type":    "message_start",
			"message": map[string]any{"id": "msg_1", "usage": map[string]any{}},
		}),
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text", "text": ""}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "done"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}, "usage": map[string]any{"output_tokens": 30}}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()
	events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final (an empty envelope usage must not fail the turn)", last)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil: an envelope naming no counts is not an exact zero report a later delta can resurrect", last.Usage)
	}
}

// TestAnthropicStreamStartUsageMissingInputIsNotAnExactReport pins the
// required-count rule on the opening envelope (#738): a present usage
// object that names only the optional prompt-cache counts and omits the
// mandatory input total is not an exact report — an absent input_tokens is
// no report at all, never a zero the provider did not state.
func TestAnthropicStreamStartUsageMissingInputIsNotAnExactReport(t *testing.T) {
	transport, _, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{
			"type":    "message_start",
			"message": map[string]any{"id": "msg_1", "usage": map[string]any{"cache_read_input_tokens": 100}},
		}),
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text", "text": ""}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "done"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}, "usage": map[string]any{"output_tokens": 30}}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()
	events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final (an envelope missing its required count must not fail the turn)", last)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil: a report missing the input total is not exact zero input", last.Usage)
	}
}

// TestAnthropicStreamEmptyDeltaUsageIsNotAnExactReport pins the required-count
// rule on the cumulative output count (#738): a message_delta usage object
// that omits output_tokens is not an exact report of zero output — and it
// voids the input-side counts the exact envelope already assembled, discarding
// the partial report with it, exactly as a fractional delta count does.
func TestAnthropicStreamEmptyDeltaUsageIsNotAnExactReport(t *testing.T) {
	transport, _, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{
			"type":    "message_start",
			"message": map[string]any{"id": "msg_1", "usage": map[string]any{"input_tokens": 250}},
		}),
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text", "text": ""}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "done"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}, "usage": map[string]any{}}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()
	events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final (a delta usage missing its required count must not fail the turn)", last)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil: a delta naming no counts voids the partial report already assembled", last.Usage)
	}
}

// TestAnthropicStreamOptionalCacheCountsDefaultToZero pins the optional-field
// rule (#738): an envelope that omits the prompt-cache counts entirely still
// reports exact usage, the omitted subsets reading as their documented
// default of zero, never voiding the report and never standing in for a
// total the provider did not name.
func TestAnthropicStreamOptionalCacheCountsDefaultToZero(t *testing.T) {
	transport, _, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{
			"type":    "message_start",
			"message": map[string]any{"id": "msg_1", "usage": map[string]any{"input_tokens": 250}},
		}),
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text", "text": ""}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "done"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}, "usage": map[string]any{"output_tokens": 30}}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()
	events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final", last)
	}
	if last.Usage == nil {
		t.Fatal("the final terminal carries no usage, but the provider reported both mandatory totals")
	}
	if last.Usage.InputTokens != 250 || last.Usage.OutputTokens != 30 || last.Usage.CacheReadTokens != 0 || last.Usage.CacheWriteTokens != 0 {
		t.Fatalf("terminal usage = %+v, want the report with the omitted cache subsets at zero", last.Usage)
	}
}

// TestAnthropicStreamUnreadableCacheCountVoidsTheReport pins the optional
// count's exactness rule (#738): a present-but-fractional prompt-cache count
// voids the opening envelope's report exactly as a fractional input_tokens
// does — optional in presence, not in exactness — and the turn still
// succeeds: telemetry must never fail a stream the provider counted.
func TestAnthropicStreamUnreadableCacheCountVoidsTheReport(t *testing.T) {
	transport, _, cleanup := anthropicFor(t, anthropicSSE(
		anthropicPayload(t, map[string]any{
			"type":    "message_start",
			"message": map[string]any{"id": "msg_1", "usage": map[string]any{"input_tokens": 250, "cache_read_input_tokens": 12.5}},
		}),
		anthropicPayload(t, map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text", "text": ""}}),
		anthropicPayload(t, map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "done"}}),
		anthropicPayload(t, map[string]any{"type": "content_block_stop", "index": 0}),
		anthropicPayload(t, map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": "end_turn"}, "usage": map[string]any{"output_tokens": 30}}),
		anthropicPayload(t, map[string]any{"type": "message_stop"}),
	))
	defer cleanup()
	events, err := transport.StreamChat(context.Background(), ChatRequest{Model: "MiniMax-M3.1-Flash", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final (an unreadable cache count must not fail the turn)", last)
	}
	if last.Usage != nil {
		t.Fatalf("terminal usage = %+v, want nil: a present non-exact cache count is not an exact report", last.Usage)
	}
}
