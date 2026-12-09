// Package harness implements the native coordinator harness (HARNESS.md §5):
// the trusted control pod's model client. Every provider stream is normalized
// here, in trusted control code, into a fixed event vocabulary before
// anything else sees it; provider wire formats never reach the supervisor,
// the worker, or status. Model text is data: no event lets a model assert
// liveness, completion, or status.
//
// Delegation is typed: briefs carry a stable ID, settled decisions, owned
// files, non-goals, and an observable success check; results are untrusted
// and can never publish. The coordinator owns the run's terminal contract —
// plan, integrate, locally validate, publish — through trusted code paths only;
// external verification remains with the operator.
package harness

import (
	"encoding/json"
	"errors"
)

// EventKind is the fixed normalized event vocabulary. It is deliberately
// closed: provider wire shapes are parsed in the gateway client and nothing
// else, and no other event kind exists.
type EventKind string

const (
	// KindDelta is a model text chunk.
	KindDelta EventKind = "delta"
	// KindToolRequest is the model asking to run one trusted tool. The
	// request is data; only trusted control decides what executes.
	KindToolRequest EventKind = "tool-request"
	// KindToolResult reports a completed tool execution to the session. It is
	// produced by trusted control after verified termination, never by the
	// model or the worker.
	KindToolResult EventKind = "tool-result"
	// KindFinal closes a turn: the model stopped without requesting tools.
	KindFinal EventKind = "final"
	// KindError reports a failed model stream or transport. A failed stream
	// is never successful activity.
	KindError EventKind = "error"
)

// ToolCall is one normalized tool request: the model named a tool and
// supplied arguments. Arguments are raw JSON text — data to be validated by
// the trusted tool implementation, never executed or trusted as policy.
type ToolCall struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// ToolResult is one normalized tool result fed back into the session.
// Content is untrusted worker or broker output.
type ToolResult struct {
	ToolCallID string `json:"toolCallID"`
	Name       string `json:"name"`
	Content    string `json:"content"`
	IsError    bool   `json:"isError,omitempty"`
}

// Usage is the provider's own token accounting for one model request
// (#738): the input tokens accepted, the output tokens produced, and the
// prompt-cache tokens read from and written to the provider's cache. The
// transports normalize the provider's wire shape into this struct and ride
// it on the turn's terminal event when the provider reports one; a nil
// Usage on a terminal event is an explicit absence — the provider said
// nothing — never a zero an average might mistake for a free request.
//
// Two conventions the reader must keep in mind. First, InputTokens is the
// provider's own headline input figure, and providers define it
// differently: the OpenAI-compatible prompt_tokens includes the cached
// subset it reports beside it, while the Anthropic input_tokens excludes
// the cache reads and writes it reports beside it. Totals therefore sum
// each provider's own definition, and comparisons across transports must
// consult the provider's definition — the harness deliberately never
// derives a number the provider did not report. Second, a sub-count the
// provider did not send within a reported usage reads as zero in this
// struct: the request-level report is exact, the field-level report is the
// provider's, and the run's `usage_reported` split stays the boundary
// between "the provider said something" and "the provider said nothing".
// It is observability data and never feeds any policy decision.
type Usage struct {
	InputTokens      int64
	OutputTokens     int64
	CacheReadTokens  int64
	CacheWriteTokens int64
	// CacheIncludedInInput records which side of the first convention above
	// the producing transport is on: true when CacheReadTokens is already a
	// subset of InputTokens (the OpenAI-compatible report), false when the
	// cache counts are named beside it (the Anthropic report). A caller that
	// needs a total with every token counted once reads it. A caller that
	// reports the provider's own figures does not.
	CacheIncludedInInput bool
	// SpendUSD is the gateway-reported spend for the request when the gateway
	// named one. The price is an optional gateway extension: a LiteLLM-style
	// proxy names it as a number in the usage object it reports, and a gateway
	// that prices nothing names nothing. Nil is an explicit unknown, never an
	// invented zero (#960).
	SpendUSD *float64
}

// TokenTotal is the request's token count with every token counted once: the
// cache subset a transport already contains in its input total is not added
// again. Callers reporting the provider's own figures use the parts, which may
// overlap. Callers needing one durable total across transports use this. It
// adds reported counts only and never invents one the provider omitted.
func (u *Usage) TokenTotal() int64 {
	if u == nil {
		return 0
	}
	total := u.InputTokens + u.OutputTokens + u.CacheWriteTokens
	if !u.CacheIncludedInInput {
		total += u.CacheReadTokens
	}
	return total
}

// Event is one normalized stream event. Exactly the fields named by Kind are
// meaningful; consumers must switch on Kind rather than guessing from fields.
type Event struct {
	Kind         EventKind
	Text         string     // KindDelta
	Tool         ToolCall   // KindToolRequest
	Result       ToolResult // KindToolResult
	FinishReason string     // KindFinal
	// Blocks carries the assistant turn's provider-native content blocks on
	// the turn's terminal events (KindFinal, KindToolRequest) for transports
	// whose continuation semantics need them verbatim — Anthropic thinking
	// blocks with their signatures foremost (#716). The bytes are opaque
	// above the transport: only the transport that produced them reads them,
	// and nothing above the boundary may parse, log, render, or flatten
	// them. Transports with no continuation payload leave it nil.
	Blocks []json.RawMessage
	// Err is the redacted failure for KindError. It is safe to log or
	// surface: the gateway normalizer never echoes provider response bodies.
	Err error
	// Usage carries the provider's token report for the request on the
	// turn's terminal event when the provider reported one (#738). Nil is
	// an explicit absence: the provider said nothing, and the run's
	// telemetry records that absence rather than inventing a zero.
	Usage *Usage
	// RejectedRequests names the provider requests this call's transport
	// sent that the returned events do not describe (#738): the
	// OpenAI-compatible transport's usage-field seam sends one request the
	// provider rejects before any stream, then retries without the field,
	// and this count rides the retry's terminal event for the rejected
	// one. It was sent, so the run's request accounting counts it:
	// observers record each as its own non-OK request with an explicit
	// usage absence. Zero names none.
	RejectedRequests int
}

// ErrStreamTruncated reports a stream that ended without a terminal event.
var ErrStreamTruncated = errors.New("harness: provider stream ended without a terminal event")

// The stream-overflow errors report a completion that crossed a transport
// resource bound. Their strings are fixed and redacted: they name the bound,
// never provider text or the size observed. A stream that crossed one is a
// hostile or broken gateway response, and the deltas already accepted remain
// valid data under a terminal error — never a tool request, because requests
// are emitted only after the whole stream is read.
var (
	// ErrStreamContentOverflow reports content deltas over the buffered
	// content bound.
	ErrStreamContentOverflow = errors.New("harness: provider stream exceeded the buffered content bound")

	// ErrStreamToolArgumentOverflow reports tool-call arguments over the
	// buffered tool-argument bound.
	ErrStreamToolArgumentOverflow = errors.New("harness: provider stream exceeded the buffered tool-argument bound")

	// ErrStreamToolCallOverflow reports more distinct tool-call indexes than
	// the buffered tool-call bound allows.
	ErrStreamToolCallOverflow = errors.New("harness: provider stream exceeded the buffered tool-call count bound")

	// ErrStreamEventOverflow reports more retained events than the buffered
	// event bound allows.
	ErrStreamEventOverflow = errors.New("harness: provider stream exceeded the buffered event bound")

	// ErrStreamToolIdentityOverflow reports more tool-call identity bytes than
	// the buffered tool-identity bound allows.
	ErrStreamToolIdentityOverflow = errors.New("harness: provider stream exceeded the buffered tool-identity bound")
)
