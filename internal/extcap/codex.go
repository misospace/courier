package extcap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"
)

// ProviderCodex names the builtin Codex adapter (#985). It observes the
// remaining ChatGPT-plan allowance of a Codex account through an operator-run
// Codex app-server: the app-server holds the ChatGPT login, and the socket
// file the operator mounts into the manager is the only access Courier holds.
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
	// codexLimitID names the metered ChatGPT Codex plan allowance. The
	// multi-bucket view may carry other metered features, and their windows
	// measure other surfaces, so they never gate this identity (#985).
	codexLimitID = "codex"
)

// The app-server's wire contract: one message per WebSocket text frame. The
// protocol is not JSON-RPC 2.0 — the app-server neither sends nor expects a
// "jsonrpc" member (codex-rs/app-server-protocol/src/rpc.rs) — so no message
// carries one.
var (
	// The initialize request declares no experimental capability:
	// account/rateLimits/read is not experimental
	// (codex-rs/app-server-protocol/src/protocol/common.rs).
	codexInitializeRequest = fmt.Sprintf(
		`{"method":"initialize","id":%d,"params":{"clientInfo":{"name":"courier","title":"Courier","version":"%s"}}}`,
		codexInitializeID, codexClientVersion)
	// The initialized notification carries no params upstream
	// (codex-rs/app-server-protocol/src/protocol/common.rs).
	codexInitializedNotification = `{"method":"initialized"}`
	codexRateLimitsRequest       = fmt.Sprintf(`{"method":"account/rateLimits/read","id":%d}`, codexRateLimitsID)
)

// codexProvider observes a Codex account's remaining ChatGPT-plan allowance
// through the Codex app-server's JSON-RPC-shaped protocol over a WebSocket on
// the operator-configured Unix socket. The app-server checks no bearer on a
// Unix connection — filesystem access to the socket is the whole credential —
// so the provider holds no secret and nothing it sends can carry one.
type codexProvider struct {
	cfg        CheckConfig
	socketPath string
	// now is the time source for the reset cutoff; tests inject a fixed clock.
	now func() time.Time
}

// newCodexProvider builds the adapter through the check's full socket
// endpoint policy, so a caller that skipped ValidateCheck still cannot reach
// a dial with a malformed endpoint. The injected HTTP client and token lookup
// are unused: the endpoint is a Unix-socket WebSocket, not an HTTP origin,
// and the provider presents no credential.
func newCodexProvider(cfg CheckConfig, _ *http.Client, _ TokenFunc) (*codexProvider, error) {
	name := fmt.Sprintf("check %q: provider %q", cfg.CapacityID, cfg.ProviderName)
	cfg.AccountID = strings.TrimSpace(cfg.AccountID)
	if cfg.AccountID == "" {
		return nil, fmt.Errorf("%s: accountId is required", name)
	}
	socketPath, err := unixSocketPath(name, cfg.BaseURL)
	if err != nil {
		return nil, err
	}
	return &codexProvider{cfg: cfg, socketPath: socketPath, now: time.Now}, nil
}

// codexResponse is one JSON-RPC frame from the app-server: a result or an
// error, never both.
type codexResponse struct {
	ID     *int64          `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *codexRPCError  `json:"error"`
}

// codexInitializeResult is the initialize handshake result. Its user agent
// embeds the app-server build version, the handshake's only version surface;
// the real-binary compatibility test pins the app-server version this adapter
// is exercised against.
type codexInitializeResult struct {
	UserAgent string `json:"userAgent"`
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
// single limit id. Upstream reports the spend cap in this bucket, in its
// individualLimit snapshot and its spendControlReached flag
// (codex-rs/app-server-protocol/src/protocol/v2/account.rs, RateLimitSnapshot).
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
// is left. An uncapped account reports the limit "unlimited" with 100 left
// (upstream's compatibility value).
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

// Observe reads the account's rate limits and returns the remaining
// allowance percentage.
func (p *codexProvider) Observe(ctx context.Context) (Observation, error) {
	conn, err := p.dial(ctx)
	if err != nil {
		return Observation{}, err
	}
	// CloseNow: the close handshake can wait seconds, and the observation is
	// already complete.
	defer conn.CloseNow()
	conn.SetReadLimit(maxCodexResponseBytes)

	_, limits, err := codexExchange(ctx, conn)
	if err != nil {
		return Observation{}, err
	}
	if limits.Error != nil {
		return Observation{}, fmt.Errorf("codex: app-server refused the rate-limits read (jsonrpc error code %d)", limits.Error.Code)
	}
	if len(limits.Result) == 0 {
		return Observation{}, fmt.Errorf("%w: the rate-limits response carries no result", ErrInvalid)
	}
	remaining, err := codexRemaining(limits.Result, p.cfg.AccountID, p.now())
	if err != nil {
		return Observation{}, err
	}
	return Observation{RemainingPercent: remaining}, nil
}

// codexExchange runs the handshake and the rate-limits read over one open
// connection and returns both raw responses. An initialize refusal or an
// unusable initialize result fails closed before the read is sent. The
// pinned-binary compatibility test runs this same exchange, so the wire
// sequence it qualifies stays the sequence the provider runs.
func codexExchange(ctx context.Context, conn *websocket.Conn) (codexResponse, codexResponse, error) {
	if err := codexWrite(ctx, conn, codexInitializeRequest); err != nil {
		return codexResponse{}, codexResponse{}, err
	}
	initialized, err := codexReadResponse(ctx, conn, codexInitializeID)
	if err != nil {
		return codexResponse{}, codexResponse{}, err
	}
	if initialized.Error != nil {
		return initialized, codexResponse{}, fmt.Errorf("codex: app-server refused the initialize request (jsonrpc error code %d)", initialized.Error.Code)
	}
	if err := codexCheckInitializeResult(initialized.Result); err != nil {
		return initialized, codexResponse{}, err
	}
	if err := codexWrite(ctx, conn, codexInitializedNotification); err != nil {
		return initialized, codexResponse{}, err
	}
	if err := codexWrite(ctx, conn, codexRateLimitsRequest); err != nil {
		return initialized, codexResponse{}, err
	}
	limits, err := codexReadResponse(ctx, conn, codexRateLimitsID)
	return initialized, limits, err
}

// codexCheckInitializeResult requires the handshake result to name its user
// agent: the one handshake field that carries the app-server build version,
// so a peer that answers without it is not the app-server this adapter was
// qualified against.
func codexCheckInitializeResult(raw json.RawMessage) error {
	if len(raw) == 0 {
		return fmt.Errorf("%w: the initialize response carries no result", ErrInvalid)
	}
	var result codexInitializeResult
	if err := json.Unmarshal(raw, &result); err != nil {
		return fmt.Errorf("%w: decode the initialize result: %w", ErrInvalid, err)
	}
	if strings.TrimSpace(result.UserAgent) == "" {
		return fmt.Errorf("%w: the initialize response carries no user agent", ErrInvalid)
	}
	return nil
}

// dial opens the WebSocket on the configured Unix socket. The app-server
// checks no Authorization header on a Unix connection, so Courier presents
// none, and Courier sends no Origin header either; upstream documents Origin
// rejection for the experimental TCP listener, not for this Unix path.
func (p *codexProvider) dial(ctx context.Context) (*websocket.Conn, error) {
	transport := &http.Transport{DialContext: func(dialCtx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(dialCtx, "unix", p.socketPath)
	}}
	client := NewHTTPClient()
	client.Transport = transport
	// The URL addresses the handshake for the library only; every byte
	// crosses the Unix socket the transport dials.
	conn, resp, err := websocket.Dial(ctx, "ws://unix/", &websocket.DialOptions{HTTPClient: client})
	if err != nil {
		if resp != nil {
			return nil, fmt.Errorf("codex: handshake refused with status %d", resp.StatusCode)
		}
		// The cause quotes the socket path, so it stays out of the error.
		return nil, errors.New("codex: dial failed")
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

// codexRemaining derives the remaining allowance and the verdict behind it.
// The identity reflects the account's Codex plan: the binding constraint is
// the minimum remaining percentage across the plan bucket's quota windows and
// its individual spend cap. An unusable response fails closed; a confirmed
// exhaustion reports no remaining allowance.
func codexRemaining(raw json.RawMessage, expectedAccountID string, now time.Time) (float64, error) {
	var limits codexRateLimits
	if err := json.Unmarshal(raw, &limits); err != nil {
		return 0, fmt.Errorf("%w: decode rate limits: %w", ErrInvalid, err)
	}
	bucket, err := codexPlanBucket(limits)
	if err != nil {
		return 0, err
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
	if err := codexPlanType(bucket); err != nil {
		return 0, err
	}
	if codexExhausted(bucket) {
		return 0, nil
	}
	remaining := 100.0
	var windows []*codexWindow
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
	cutoff := float64(now.Add(-codexStaleTolerance).Unix())
	if individual := bucket.IndividualLimit; individual != nil && individual.ResetsAt != nil && *individual.ResetsAt < cutoff {
		return 0, fmt.Errorf("%w: the spend cap already reset and carries no current capacity", ErrStaleObservation)
	}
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

// codexPlanBucket picks the bucket bound to the account's ChatGPT Codex plan.
// The multi-bucket view wins when present and must carry the codex entry; the
// single view is upstream's documented mirror of that same bucket. A
// multi-bucket view without a provable codex entry names nothing this
// identity may consume, so it fails closed instead of guessing across other
// metered features (#985).
func codexPlanBucket(limits codexRateLimits) (codexBucket, error) {
	if len(limits.RateLimitsByLimitID) > 0 {
		bucket, ok := limits.RateLimitsByLimitID[codexLimitID]
		if !ok || bucket == nil {
			return codexBucket{}, fmt.Errorf("%w: the response carries no %q rate-limit bucket", ErrInvalid, codexLimitID)
		}
		return *bucket, nil
	}
	if limits.RateLimits == nil {
		return codexBucket{}, fmt.Errorf("%w: the response carries no rate-limit bucket", ErrInvalid)
	}
	return *limits.RateLimits, nil
}

// codexAccountMatches requires the check and response to name the same
// account. The ids themselves never enter the error text.
func codexAccountMatches(limits codexRateLimits, expectedAccountID string) error {
	expected := strings.TrimSpace(expectedAccountID)
	if expected == "" {
		return fmt.Errorf("%w: the check does not pin an account", ErrInvalid)
	}
	if limits.AccountID == nil || strings.TrimSpace(*limits.AccountID) == "" {
		return fmt.Errorf("%w: the response names no account", ErrInvalid)
	}
	if *limits.AccountID != expected {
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

// codexExhausted reports the upstream verdict for one metered bucket: a
// reached limit type or a reached spend cap leaves no ordinary allowance. A
// spend cap that is not reached grants no permission on its own.
func codexExhausted(bucket codexBucket) bool {
	if bucket.RateLimitReachedType != nil {
		return true
	}
	return bucket.SpendControlReached != nil && *bucket.SpendControlReached
}
