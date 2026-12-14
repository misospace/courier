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

// The app-server's wire contract: one JSON-RPC message per WebSocket text
// frame, with the "jsonrpc" member omitted as OpenAI documents it.
var (
	codexInitializeRequest = fmt.Sprintf(
		`{"method":"initialize","id":%d,"params":{"clientInfo":{"name":"courier","title":"Courier","version":"%s"}}}`,
		codexInitializeID, codexClientVersion)
	codexInitializedNotification = `{"method":"initialized","params":{}}`
	codexRateLimitsRequest       = fmt.Sprintf(`{"method":"account/rateLimits/read","id":%d}`, codexRateLimitsID)
)

// codexProvider observes a Codex account's remaining ChatGPT-plan allowance
// through the Codex app-server's JSON-RPC protocol over a WebSocket. The
// app-server's capability token is resolved per call so a rotated Secret is
// picked up without a restart, and it never enters an error string or a log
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
	RateLimitReachedType *string                 `json:"rateLimitReachedType"`
}

// codexBucket is one metered limit: the short and long quota windows of a
// single limit id.
type codexBucket struct {
	LimitID              string       `json:"limitId"`
	LimitName            *string      `json:"limitName"`
	PlanType             *string      `json:"planType"`
	Primary              *codexWindow `json:"primary"`
	Secondary            *codexWindow `json:"secondary"`
	RateLimitReachedType *string      `json:"rateLimitReachedType"`
}

// codexWindow is one quota window: how much of it is used and when it resets.
type codexWindow struct {
	UsedPercent        *float64 `json:"usedPercent"`
	WindowDurationMins *float64 `json:"windowDurationMins"`
	ResetsAt           *float64 `json:"resetsAt"`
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
	return codexRemaining(limits.Result)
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

// codexRemaining derives the remaining allowance: the minimum remaining
// percentage across every window of every metered bucket, so the binding
// quota window decides the reading.
func codexRemaining(raw json.RawMessage) (float64, error) {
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
	var windows []*codexWindow
	for _, bucket := range buckets {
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
			if math.IsNaN(used) || math.IsInf(used, 0) || used < 0 || used > 100 {
				return 0, fmt.Errorf("%w: bucket %q used percent %v is outside [0,100]", ErrInvalid, bucket.LimitID, used)
			}
			windows = append(windows, window)
		}
		if bucketWindows == 0 {
			return 0, fmt.Errorf("%w: bucket %q carries no rate-limit window", ErrInvalid, bucket.LimitID)
		}
	}
	if codexExhausted(limits, buckets) {
		return 0, nil
	}
	cutoff := float64(time.Now().Add(-codexStaleTolerance).Unix())
	for _, window := range windows {
		if window.ResetsAt != nil && *window.ResetsAt < cutoff {
			return 0, fmt.Errorf("%w: a quota window already reset and carries no current capacity", ErrStaleObservation)
		}
	}
	remaining := 100.0
	for _, window := range windows {
		remaining = math.Min(remaining, 100-*window.UsedPercent)
	}
	return remaining, nil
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

// codexExhausted reports the app-server's own verdict that the account has no
// ordinary usage left: a reached limit, or ordinaryUsageAllowed false.
func codexExhausted(limits codexRateLimits, buckets []codexBucket) bool {
	if limits.RateLimitReachedType != nil {
		return true
	}
	if limits.OrdinaryUsageAllowed != nil && !*limits.OrdinaryUsageAllowed {
		return true
	}
	for _, bucket := range buckets {
		if bucket.RateLimitReachedType != nil {
			return true
		}
	}
	return false
}
