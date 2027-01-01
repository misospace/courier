package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/misospace/courier/internal/rebase"
)

// The model-assisted conflict resolver is the harness's implementation of
// rebase.ModelResolver: it carries the engine's request to the configured
// coordinator model over the harness model transport and parses the answer
// into the resolution shape the engine validates. The engine owns the prompt
// and the validation; this file is transport and parsing only. The gateway API
// key lives in the transport's header alone — it never enters a prompt, a log
// line, or a resolution.
//
// It lives here, not in the executor, so every caller of the rebase engine —
// the executor's rebase lane and the control-side pre-flight alike — reads
// one parser and one refusal contract.

// rebaseAssistMaxResponseBytes bounds the assembled model response. It is a
// transport resource bound — memory while draining the stream — not a work
// cap: the engine's own content bound governs what may be written.
const rebaseAssistMaxResponseBytes = 4 << 20

// rebaseAssistResolver implements rebase.ModelResolver over the harness model
// transport. Model is the configured coordinator model: the rebase assist
// borrows the run's model binding rather than introducing a second one.
type rebaseAssistResolver struct {
	transport ModelTransport
	model     string
}

// NewRebaseAssistResolver builds the shared model-assisted conflict resolver
// over a model transport. The caller decides whether the assist is enabled
// and granted; this constructor only binds the transport and the model.
func NewRebaseAssistResolver(transport ModelTransport, model string) rebase.ModelResolver {
	return &rebaseAssistResolver{transport: transport, model: model}
}

// Resolve sends one chat request for the engine's resolution turn and maps
// the streamed answer into an AssistResolution. One call, one turn, no retry
// and no re-ask: the engine issues at most one model-assisted attempt per
// episode, so a transport that retried or re-asked here would spend model
// turns outside the engine's accounting. The request carries no executor-side
// output bound and no turn timer: the turn runs on the caller's context
// alone, and the transport's own first-byte stall guard fails a gateway that
// never produces a response header as a transport error. What the caller
// binds is what may be written, not what the model may say: the engine's
// content bound and validation still govern that.
func (r *rebaseAssistResolver) Resolve(ctx context.Context, req rebase.AssistRequest) (*rebase.AssistResolution, error) {
	if r.transport == nil {
		return nil, errors.New("harness: the rebase assist resolver has no model transport")
	}
	events, err := r.transport.StreamChat(ctx, ChatRequest{
		Model:    r.model,
		Messages: []Message{{Role: "user", Content: req.Prompt()}},
	})
	if err != nil {
		return nil, err
	}
	var response strings.Builder
	var usage *Usage
	overCap := false
	for _, event := range events {
		switch event.Kind {
		case KindDelta:
			if response.Len()+len(event.Text) > rebaseAssistMaxResponseBytes {
				// The cap stops the assembly, not the drain: the stream's
				// terminal usage still rides back, so a turn the bound cut
				// short is reported with the spend it actually cost.
				overCap = true
				continue
			}
			response.WriteString(event.Text)
		case KindFinal:
			usage = event.Usage
		case KindError:
			// The transport's error is already redacted and classified; it is
			// the resolver-unavailable verdict the engine classifies as a
			// failed attempt, never a semantic one.
			return nil, event.Err
		}
	}
	if overCap {
		resolution := &rebase.AssistResolution{
			Refusal: fmt.Sprintf("the model response exceeded the %d-byte response bound", rebaseAssistMaxResponseBytes),
			Model:   r.model,
		}
		if usage != nil {
			resolution.InputTokens = usage.InputTokens
			resolution.OutputTokens = usage.OutputTokens
		}
		return resolution, nil
	}
	resolution := parseAssistResolution(response.String())
	resolution.Model = r.model
	if usage != nil {
		resolution.InputTokens = usage.InputTokens
		resolution.OutputTokens = usage.OutputTokens
	}
	return resolution, nil
}

// assistWire is the JSON shape the prompt instructs the model to answer with.
// Both fields are optional by decode; the engine's validation decides what an
// answer that names neither is worth.
type assistWire struct {
	Files []struct {
		Path    string `json:"path"`
		Content string `json:"content"`
	} `json:"files"`
	Refusal string `json:"refusal"`
}

// parseAssistResolution extracts the last JSON object from the model's
// response and maps it to a resolution. Models routinely frame JSON in prose,
// so the scan tolerates surrounding text: it walks the response once tracking
// string literals and brace depth, keeps the last complete top-level object,
// and treats a response that holds none — or one that will not decode, or one
// past the response bound — as the model failing to answer in the agreed
// shape. That is a decision failure, not a down gateway, so it maps to a
// refusal the engine classifies as the model declining: a genuine transport
// error returns from Resolve as an error.
func parseAssistResolution(response string) *rebase.AssistResolution {
	if len(response) > rebaseAssistMaxResponseBytes {
		return &rebase.AssistResolution{Refusal: fmt.Sprintf("the model response exceeded the %d-byte response bound", rebaseAssistMaxResponseBytes)}
	}
	span, ok := lastJSONObject(response)
	if !ok {
		return &rebase.AssistResolution{Refusal: "the model response contained no JSON object"}
	}
	var wire assistWire
	if err := json.Unmarshal([]byte(response[span.start:span.end]), &wire); err != nil {
		return &rebase.AssistResolution{Refusal: "the model's JSON answer was undecodable"}
	}
	if strings.TrimSpace(wire.Refusal) != "" {
		// An honest decline stands even beside file content: the engine
		// treats a refusal as the whole answer.
		return &rebase.AssistResolution{Refusal: wire.Refusal}
	}
	files := make(map[string]string, len(wire.Files))
	for _, file := range wire.Files {
		files[file.Path] = file.Content
	}
	return &rebase.AssistResolution{Files: files}
}

type jsonSpan struct {
	start, end int
}

// lastJSONObject returns the byte span of the last complete top-level JSON
// object in s. The scan is bounded by the caller's response bound and
// string-aware, so braces inside JSON string literals never confuse depth.
func lastJSONObject(s string) (jsonSpan, bool) {
	var last jsonSpan
	found := false
	depth, start := 0, -1
	inString, escaped := false, false
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case inString:
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				inString = false
			}
		case c == '"':
			inString = true
		case c == '{':
			if depth == 0 {
				start = i
			}
			depth++
		case c == '}':
			if depth > 0 {
				depth--
				if depth == 0 && start >= 0 {
					last, found = jsonSpan{start: start, end: i + 1}, true
					start = -1
				}
			}
		}
	}
	return last, found
}
