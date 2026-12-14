package extcap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/coder/websocket"
)

// ProviderCodex names the builtin Codex adapter (#985). It observes the
// remaining ChatGPT-plan allowance of a Codex account through an operator-run
// Codex app-server: the app-server holds the ChatGPT login, Courier holds only
// the app-server's own capability token.
const ProviderCodex = "codex"

const (
	// codexClientVersion is the fixed version Courier presents; the
	// app-server does not gate on it.
	codexClientVersion = "1"
	// maxCodexResponseBytes caps one JSON-RPC frame.
	maxCodexResponseBytes = 1 << 20
	// codexStaleTolerance forgives a window that reset moments ago: the
	// reset instant trails the live window by the app-server's own lag.
	codexStaleTolerance = time.Minute
	// maxCodexFrames bounds how many frames one response read may skip
	// while waiting for the matching JSON-RPC id.
	maxCodexFrames = 16
	// codexInitializeID and codexRateLimitsID are the request ids Courier
	// uses; the responses echo them.
	codexInitializeID = 1
	codexRateLimitsID = 2
)

// The app-server's wire contract: one message per WebSocket text frame. The
// protocol is not JSON-RPC 2.0 — the app-server neither sends nor expects a
// "jsonrpc" member (codex-rs/app-server-protocol/src/rpc.rs) — so no message
// carries one.
var (
	// The initialize request declares no experimental capability:
	// account/rateLimits/read is not experimental
	// (codex-rs/app-server-protocol/src/protocol/v1.rs).
	codexInitializeRequest = fmt.Sprintf(
		`{"method":"initialize","id":%d,"params":{"clientInfo":{"name":"courier","title":"Courier","version":"%s"}}}`,
		codexInitializeID, codexClientVersion)
	// The initialized notification carries no params upstream
	// (codex-rs/app-server-protocol/src/protocol/common.rs).
	codexInitializedNotification = `{"method":"initialized"}`
	codexRateLimitsRequest       = fmt.Sprintf(`{"method":"account/rateLimits/read","id":%d}`, codexRateLimitsID)
)

// codexProvider observes a Codex account's remaining ChatGPT-plan allowance
// through the Codex app-server's JSON-RPC-shaped protocol over a WebSocket.
// The app-server's capability token is resolved per call so a rotated Secret
// is picked up without a restart, and it never enters an error string or a log
// line.
type codexProvider struct {
	cfg    CheckConfig
	lookup TokenFunc
}

// newCodexProvider builds the adapter. The injected HTTP client is unused:
// the endpoint is a WebSocket, not an HTTP origin.
func newCodexProvider(cfg CheckConfig, _ *http.Client, lookup TokenFunc) (*codexProvider, error) {
	if strings.TrimSpace(cfg.BaseURL) == "" {
		return nil, fmt.Errorf("check %q: provider %q requires a baseURL", cfg.CapacityID, cfg.ProviderName)
	}
	if lookup == nil {
		return nil, fmt.Errorf("check %q: provider %q requires a token lookup function", cfg.CapacityID, cfg.ProviderName)
	}
	return &codexProvider{cfg: cfg, lookup: lookup}, nil
}

// codexResponse is one JSON-RPC frame from the app-server: a result or an
// error, never both.
type codexResponse struct {
	ID     *int64          `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *codexRPCError  `json:"error"`
}

// codexRPCError is the app-server's refusal. Its message is parsed but never
// surfaced: a provider message can echo a credential.
type codexRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// codexRateLimits is the account/rateLimits/read result. Every optional
// member is a pointer so "absent" stays distinguishable from a zero value.
type codexRateLimits struct {
	RateLimits           *codexBucket            `json:"rateLimits"`
	RateLimitsByLimitID  map[string]*codexBucket `json:"rateLimitsByLimitId"`
	OrdinaryUsageAllowed *bool                   `json:"ordinaryUsageAllowed"`
	AccountID            *string                 `json:"accountId"`
}

// codexBucket is one metered limit: the short and long quota windows of a
// single limit id.
type codexBucket struct {
	LimitID              string                `json:"limitId"`
	LimitName            *string               `json:"limitName"`
	PlanType             *string               `json:"planType"`
	Primary              *codexWindow          `json:"primary"`
	Secondary            *codexWindow          `json:"secondary"`
	RateLimitReachedType *string               `json:"rateLimitReachedType"`
	SpendControlReached  *bool                 `json:"spendControlReached"`
	IndividualLimit      *codexIndividualLimit `json:"individualLimit"`
}

// codexIndividualLimit is the spend-cap snapshot: the cap and how much of it
// is left. An uncapped account reports the limit "unlimited" with 100 left.
type codexIndividualLimit struct {
	Limit            string   `json:"limit"`
	RemainingPercent *float64 `json:"remainingPercent"`
	ResetsAt         *float64 `json:"resetsAt"`
}

// codexWindow is one quota window: how much of it is used and when it resets.
// resetsAt is Unix seconds (codex-rs/protocol/src/protocol.rs).
type codexWindow struct {
	UsedPercent        *float64 `json:"usedPercent"`
	WindowDurationMins *float64 `json:"windowDurationMins"`
	ResetsAt           *float64 `json:"resetsAt"`
}

// codexChatGPTPlans are the upstream ChatGPT plan values (PlanType in
// codex-rs/app-server-protocol), without upstream's catch-all "unknown": a
// bucket that names "unknown" names a plan the protocol does not know.
var codexChatGPTPlans = map[string]struct{}{
	"free": {}, "go": {}, "plus": {}, "pro": {}, "prolite": {}, "promax": {},
	"team": {}, "business": {}, "ent26": {}, "hc_consumption": {}, "law": {},
	"finserv": {}, "enterprise": {}, "edu": {}, "edu_plus": {}, "edu_pro": {},
	"sci": {}, "sci_plus": {},
	"self_serve_business_prolite": {}, "self_serve_business_usage_based": {},
	"enterprise_cbp_automation": {}, "enterprise_cbp_usage_based": {},
}

// codexChatGPTPlan reports whether a bucket names a ChatGPT plan. The
// separately billed gateway path reports no plan type at all, so a plan-less
// reading is never a ChatGPT-plan allowance.
func codexChatGPTPlan(planType string) bool {
	_, ok := codexChatGPTPlans[planType]
	return ok
}

// Remaining reads the account's rate limits and returns the remaining
// allowance percentage.
func (p *codexProvider) Remaining(ctx context.Context) (float64, error) {
	token, err := p.lookup(ctx, p.cfg.CredentialSecretName, p.cfg.CredentialSecretKey)
	if err != nil {
		return 0, fmt.Errorf("codex: resolve credential secret %q key %q: %w", p.cfg.CredentialSecretName, p.cfg.CredentialSecretKey, err)
	}
	conn, err := p.dial(ctx, token)
	if err != nil {
		return 0, err
	}
	// CloseNow: the close handshake can wait seconds, and the observation is
	// already complete.
	defer conn.CloseNow()
	conn.SetReadLimit(maxCodexResponseBytes)

	if err := codexWrite(ctx, conn, codexInitializeRequest); err != nil {
		return 0, err
	}
	initialized, err := codexReadResponse(ctx, conn, codexInitializeID)
	if err != nil {
		return 0, err
	}
	if initialized.Error != nil {
		return 0, fmt.Errorf("codex: app-server refused the initialize request (jsonrpc error code %d)", initialized.Error.Code)
	}
	if len(initialized.Result) == 0 {
		return 0, fmt.Errorf("%w: the initialize response carries no result", ErrInvalid)
	}
	if err := codexWrite(ctx, conn, codexInitializedNotification); err != nil {
		return 0, err
	}
	if err := codexWrite(ctx, conn, codexRateLimitsRequest); err != nil {
		return 0, err
	}
	limits, err := codexReadResponse(ctx, conn, codexRateLimitsID)
	if err != nil {
		return 0, err
	}
	if limits.Error != nil {
		return 0, fmt.Errorf("codex: app-server refused the rate-limits read (jsonrpc error code %d)", limits.Error.Code)
	}
	if len(limits.Result) == 0 {
		return 0, fmt.Errorf("%w: the rate-limits response carries no result", ErrInvalid)
	}
	return codexRemaining(limits.Result, p.cfg.AccountID)
}

// dial opens the app-server connection. The bearer is the app-server's own
// capability token, presented once on the handshake; no Origin header is sent,
// because the app-server rejects a request that carries one.
func (p *codexProvider) dial(ctx context.Context, token string) (*websocket.Conn, error) {
	header := http.Header{}
	header.Set("Authorization", "Bearer "+token)
	conn, resp, err := websocket.Dial(ctx, p.cfg.BaseURL, &websocket.DialOptions{
		HTTPClient: NewHTTPClient(),
		HTTPHeader: header,
	})
	if err != nil {
		if resp != nil {
			return nil, fmt.Errorf("codex: handshake refused with status %d", resp.StatusCode)
		}
		// The bare dial cause names host:port; the url.Error wrapper quotes
		// the whole URL, which an admin-set path could carry.
		var targetErr *url.Error
		if errors.As(err, &targetErr) {
			return nil, fmt.Errorf("codex: dial failed: %w", targetErr.Err)
		}
		return nil, fmt.Errorf("codex: dial failed: %w", err)
	}
	return conn, nil
}

// codexWrite sends one JSON-RPC message as one text frame.
func codexWrite(ctx context.Context, conn *websocket.Conn, payload string) error {
	if err := conn.Write(ctx, websocket.MessageText, []byte(payload)); err != nil {
		return fmt.Errorf("codex: write request: %w", err)
	}
	return nil
}

// codexReadResponse reads frames until the response carrying the wanted id
// arrives, skipping the app-server's own notifications.
func codexReadResponse(ctx context.Context, conn *websocket.Conn, id int64) (codexResponse, error) {
	for range maxCodexFrames {
		msgType, frame, err := conn.Read(ctx)
		if err != nil {
			return codexResponse{}, fmt.Errorf("codex: read response: %w", err)
		}
		if msgType != websocket.MessageText {
			return codexResponse{}, fmt.Errorf("%w: response frame is not a text frame", ErrInvalid)
		}
		var response codexResponse
		if err := json.Unmarshal(frame, &response); err != nil {
			return codexResponse{}, fmt.Errorf("%w: decode response: %w", ErrInvalid, err)
		}
		if response.ID == nil || *response.ID != id {
			continue
		}
		return response, nil
	}
	return codexResponse{}, fmt.Errorf("%w: no JSON-RPC response with id %d", ErrInvalid, id)
}

// codexRemaining derives the remaining allowance and the verdict behind it:
// the minimum remaining percentage across every quota window of every metered
// bucket and every individual spend cap, so the binding constraint decides.
// An unusable response fails closed; a confirmed exhaustion reports no
// remaining allowance.
func codexRemaining(raw json.RawMessage, expectedAccountID string) (float64, error) {
	var limits codexRateLimits
	if err := json.Unmarshal(raw, &limits); err != nil {
		return 0, fmt.Errorf("%w: decode rate limits: %w", ErrInvalid, err)
	}
	buckets, err := codexBuckets(limits)
	if err != nil {
		return 0, err
	}
	if len(buckets) == 0 {
		return 0, fmt.Errorf("%w: the response carries no rate-limit bucket", ErrInvalid)
	}
	if err := codexAccountMatches(limits, expectedAccountID); err != nil {
		return 0, err
	}
	// ordinaryUsageAllowed is the backend's permission for ordinary included
	// usage: a null means unavailable, never "allowed".
	if limits.OrdinaryUsageAllowed == nil {
		return 0, fmt.Errorf("%w: the response does not state whether ordinary usage is allowed", ErrInvalid)
	}
	if !*limits.OrdinaryUsageAllowed {
		return 0, nil
	}
	remaining := 100.0
	var windows []*codexWindow
	for _, bucket := range buckets {
		if err := codexPlanType(bucket); err != nil {
			return 0, err
		}
		if codexExhausted(bucket) {
			return 0, nil
		}
		bucketWindows := 0
		for _, window := range []*codexWindow{bucket.Primary, bucket.Secondary} {
			if window == nil {
				continue
			}
			bucketWindows++
			if window.UsedPercent == nil {
				return 0, fmt.Errorf("%w: bucket %q has a window without usedPercent", ErrInvalid, bucket.LimitID)
			}
			used := *window.UsedPercent
			// Upstream allows a used percent above 100; only an unusable one
			// (NaN, Inf, or negative) invalidates the reading.
			if math.IsNaN(used) || math.IsInf(used, 0) || used < 0 {
				return 0, fmt.Errorf("%w: bucket %q used percent %v is not a usable percentage", ErrInvalid, bucket.LimitID, used)
			}
			windows = append(windows, window)
		}
		if bucketWindows == 0 {
			return 0, fmt.Errorf("%w: bucket %q carries no rate-limit window", ErrInvalid, bucket.LimitID)
		}
		if bucket.IndividualLimit != nil && bucket.IndividualLimit.RemainingPercent != nil {
			capPercent := *bucket.IndividualLimit.RemainingPercent
			if math.IsNaN(capPercent) || math.IsInf(capPercent, 0) || capPercent < 0 {
				return 0, fmt.Errorf("%w: bucket %q spend cap remaining percent %v is not a usable percentage", ErrInvalid, bucket.LimitID, capPercent)
			}
			remaining = math.Min(remaining, capPercent)
		}
	}
	cutoff := float64(time.Now().Add(-codexStaleTolerance).Unix())
	for _, window := range windows {
		if window.ResetsAt != nil && *window.ResetsAt < cutoff {
			return 0, fmt.Errorf("%w: a quota window already reset and carries no current capacity", ErrStaleObservation)
		}
	}
	for _, window := range windows {
		remaining = math.Min(remaining, 100-*window.UsedPercent)
	}
	return math.Max(0, math.Min(100, remaining)), nil
}

// codexAccountMatches pins the reading to the account it belongs to: the
// response must name an account, and a check that pins one demands the same
// account. The ids themselves never enter the error text.
func codexAccountMatches(limits codexRateLimits, expectedAccountID string) error {
	if limits.AccountID == nil || strings.TrimSpace(*limits.AccountID) == "" {
		return fmt.Errorf("%w: the response names no account", ErrInvalid)
	}
	if expected := strings.TrimSpace(expectedAccountID); expected != "" && *limits.AccountID != expected {
		return fmt.Errorf("%w: the response names a different account than the check expects", ErrInvalid)
	}
	return nil
}

// codexPlanType rejects a bucket that does not name a ChatGPT plan: a null
// plan type is the separately billed gateway path, and "unknown" is upstream's
// catch-all for a plan the protocol does not know.
func codexPlanType(bucket codexBucket) error {
	if bucket.PlanType == nil {
		return fmt.Errorf("%w: bucket %q carries no plan type", ErrInvalid, bucket.LimitID)
	}
	if !codexChatGPTPlan(*bucket.PlanType) {
		return fmt.Errorf("%w: bucket %q reports plan type %q, which is not a ChatGPT plan", ErrInvalid, bucket.LimitID, *bucket.PlanType)
	}
	return nil
}

// codexBuckets normalizes the two documented bucket views into one list:
// rateLimitsByLimitId when it carries entries, else the single rateLimits
// bucket of the backward-compatible view.
func codexBuckets(limits codexRateLimits) ([]codexBucket, error) {
	if len(limits.RateLimitsByLimitID) == 0 {
		if limits.RateLimits == nil {
			return nil, nil
		}
		return []codexBucket{*limits.RateLimits}, nil
	}
	buckets := make([]codexBucket, 0, len(limits.RateLimitsByLimitID))
	for id, bucket := range limits.RateLimitsByLimitID {
		if bucket == nil {
			return nil, fmt.Errorf("%w: bucket %q is null", ErrInvalid, id)
		}
		buckets = append(buckets, *bucket)
	}
	return buckets, nil
}

// codexExhausted reports the upstream verdict for one metered bucket: a
// reached limit type or a reached spend cap leaves no ordinary allowance. A
// spend cap that is not reached grants no permission on its own.
func codexExhausted(bucket codexBucket) bool {
	if bucket.RateLimitReachedType != nil {
		return true
	}
	return bucket.SpendControlReached != nil && *bucket.SpendControlReached
}
