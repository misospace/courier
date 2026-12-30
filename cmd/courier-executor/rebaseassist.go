package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/misospace/courier/internal/harness"
	"github.com/misospace/courier/internal/rebase"
)

// The model-assisted rebase adapter (#732): the executor-side implementation
// of rebase.ModelResolver over the harness gateway. It is deliberately thin
// transport: the trusted engine owns the prompt and the validation, and this
// file only carries the request to the configured coordinator model, collects
// the streamed answer, and parses it into the resolution shape the engine
// validates. The gateway API key lives here and in the HTTP header alone —
// it never enters a prompt, a log line, or a resolution.

const (
	// rebaseAssistMaxResponseBytes bounds the assembled model response. It
	// is a transport resource bound — memory while draining the stream —
	// not a work cap: the engine's own content bound
	// (rebase.maxConflictFileBytes) governs what may be written.
	rebaseAssistMaxResponseBytes = 4 << 20
	rebaseAssistMaxAttempts      = 3
	rebaseAssistMaxRetryAfter    = 30 * time.Second
)

var rebaseAssistBackoffBase = 500 * time.Millisecond

// gatewayResolver implements rebase.ModelResolver over the harness Gateway.
// Model is the configured coordinator model: the rebase assist borrows the
// run's model binding rather than introducing a second one to configure and
// route.
type gatewayResolver struct {
	gateway *harness.Gateway
	model   string
}

// rebaseAssistEnabled parses COURIER_REBASE_MODEL_ASSIST: enabled only by an
// explicit affirmative, so an unset or unrecognized value is off.
func rebaseAssistEnabled(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "1", "true", "enabled":
		return true
	}
	return false
}

// newRebaseAssistResolver builds the resolver when model-assisted conflict
// resolution is enabled, nil when it is not. Enabled without a gateway URL
// is a configuration error, never a silent fallback: a deployment that asked
// for model assistance and did not configure its transport must fail closed
// instead of quietly running mechanical-only and publishing differently than
// it was configured to.
func newRebaseAssistResolver(cfg config) (rebase.ModelResolver, error) {
	if !rebaseAssistEnabled(cfg.RebaseAssist) {
		return nil, nil
	}
	if strings.TrimSpace(cfg.ModelGatewayURL) == "" {
		return nil, errors.New("COURIER_REBASE_MODEL_ASSIST is enabled but COURIER_MODEL_GATEWAY_URL is not set")
	}
	return &gatewayResolver{
		gateway: &harness.Gateway{BaseURL: cfg.ModelGatewayURL, APIKey: cfg.ModelGatewayAPIKey},
		model:   cfg.Model,
	}, nil
}

// Resolve sends a chat request for the engine's resolution turn and maps
// the streamed answer into an AssistResolution. Retryable failures before
// any delta are retried up to rebaseAssistMaxAttempts total; a delta, a
// refusal, or a non-retryable error never retries. A failure after a delta
// keeps its retryability but is marked Started, so the engine does not
// treat it as a pre-turn availability failure. The request carries no
// executor-side output bound and no turn timer: the turn runs on the
// caller's context alone, and the gateway transport's first-byte stall
// guard (#754) bounds a gateway that never produces a response header.
func (g *gatewayResolver) Resolve(ctx context.Context, req rebase.AssistRequest) (*rebase.AssistResolution, error) {
	var lastErr error
	for attempt := 0; attempt < rebaseAssistMaxAttempts; attempt++ {
		resolution, err, sawDelta := g.resolveOnce(ctx, req)
		if err == nil {
			return resolution, nil
		}
		lastErr = err
		var failure *rebase.ResolverFailure
		if !errors.As(err, &failure) || sawDelta || !failure.Retryable || attempt == rebaseAssistMaxAttempts-1 || ctx.Err() != nil {
			return nil, err
		}
		delay := rebaseAssistRetryDelay(attempt, err)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, err
		case <-timer.C:
		}
	}
	return nil, lastErr
}

func rebaseAssistRetryDelay(attempt int, err error) time.Duration {
	delay := rebaseAssistBackoffBase << attempt
	var gatewayErr *harness.GatewayError
	if errors.As(err, &gatewayErr) && gatewayErr.RetryAfter > 0 {
		if hint := min(gatewayErr.RetryAfter, rebaseAssistMaxRetryAfter); hint > delay {
			delay = hint
		}
	}
	return delay
}

func classifyResolverError(err error, started bool) error {
	if err == nil {
		return nil
	}
	var gatewayErr *harness.GatewayError
	if errors.As(err, &gatewayErr) {
		return &rebase.ResolverFailure{Err: err, Retryable: gatewayErr.Retryable, Availability: string(gatewayErr.Availability), Started: started}
	}
	var transportErr *harness.GatewayTransportError
	if errors.As(err, &transportErr) {
		return &rebase.ResolverFailure{Err: err, Retryable: true, Started: started}
	}
	return err
}

func (g *gatewayResolver) resolveOnce(ctx context.Context, req rebase.AssistRequest) (*rebase.AssistResolution, error, bool) {
	events, err := g.gateway.StreamChat(ctx, harness.ChatRequest{
		Model:    g.model,
		Messages: []harness.Message{{Role: "user", Content: req.Prompt()}},
	})
	if err != nil {
		return nil, classifyResolverError(err, false), false
	}
	var response strings.Builder
	var usage *harness.Usage
	overCap := false
	sawDelta := false
	for _, event := range events {
		switch event.Kind {
		case harness.KindDelta:
			sawDelta = true
			if response.Len()+len(event.Text) > rebaseAssistMaxResponseBytes {
				// The cap stops the assembly, not the drain: the stream's
				// terminal usage still rides back, so a turn the bound cut
				// short is reported with the spend it actually cost.
				overCap = true
				continue
			}
			response.WriteString(event.Text)
		case harness.KindFinal:
			usage = event.Usage
		case harness.KindError:
			return nil, classifyResolverError(event.Err, sawDelta), sawDelta
		}
	}
	if overCap {
		resolution := &rebase.AssistResolution{
			Refusal: fmt.Sprintf("the model response exceeded the %d-byte response bound", rebaseAssistMaxResponseBytes),
			Model:   g.model,
		}
		if usage != nil {
			resolution.InputTokens = usage.InputTokens
			resolution.OutputTokens = usage.OutputTokens
		}
		return resolution, nil, sawDelta
	}
	resolution := parseAssistResolution(response.String())
	resolution.Model = g.model
	if usage != nil {
		resolution.InputTokens = usage.InputTokens
		resolution.OutputTokens = usage.OutputTokens
	}
	return resolution, nil, sawDelta
}

// assistWire is the JSON shape the prompt instructs the model to answer
// with. Both fields are optional by decode; the engine's validation decides
// what an answer that names neither is worth.
type assistWire struct {
	Files []struct {
		Path    string `json:"path"`
		Content string `json:"content"`
	} `json:"files"`
	Refusal string `json:"refusal"`
}

// parseAssistResolution extracts the last JSON object from the model's
// response and maps it to a resolution. Models routinely frame JSON in
// prose, so the scan tolerates surrounding text: it walks the response once
// tracking string literals and brace depth, keeps the last complete
// top-level object, and treats a response that holds none — or one that
// will not decode, or one past the response bound — as the model failing to
// answer in the agreed shape. That is a decision failure, not a down
// gateway, so it maps to a refusal the engine classifies as the model
// declining: a genuine transport error returns from Resolve as an error.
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
