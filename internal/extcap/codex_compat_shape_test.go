package extcap

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestCodexAppServerCompatibilityRateLimitsShape runs the adapter's assumed
// SUCCESS response shape against the pinned upstream app-server build: a
// local fake ChatGPT backend serves the upstream usage payload, the
// app-server turns it into a real account/rateLimits/read result, and the
// test asserts the decoded fields the adapter depends on. It needs no live
// ChatGPT credentials: the app-server reads a file-store auth.json whose id
// token carries the account and plan claims the backend answers with.
//
// The backend serves the upstream payload twice: as the pinned upstream test
// writes it, with the reached limit type, and as the same account below that
// limit, which is the shape the adapter reads a live allowance from. The
// pinned build answers both, so the adapter's reading is qualified against
// upstream itself and not only against mocks.
//
// Point COURIER_CODEX_APP_SERVER_BIN at the binary from an openai/codex
// release (the codex-app-server artifact of a rust-v* tag, the version this
// adapter is qualified against).
func TestCodexAppServerCompatibilityRateLimitsShape(t *testing.T) {
	bin := os.Getenv("COURIER_CODEX_APP_SERVER_BIN")
	if bin == "" {
		t.Skip("set COURIER_CODEX_APP_SERVER_BIN to a real codex app-server binary to exercise the pinned upstream protocol")
	}
	if _, err := os.Stat(bin); err != nil {
		// go test runs the test binary from the package directory, so a
		// repo-root-relative path does not resolve here.
		t.Fatalf("COURIER_CODEX_APP_SERVER_BIN: %v (give an absolute path)", err)
	}

	// Distinct reset instants, all in the future, so no window reads as
	// stale and every decoded resetsAt can be tied to what was served.
	now := time.Now()
	times := codexResetTimes{
		primary:   now.Add(2 * time.Minute).Unix(),
		secondary: now.Add(30 * time.Minute).Unix(),
		spend:     now.Add(45 * time.Minute).Unix(),
		other:     now.Add(10 * time.Minute).Unix(),
	}

	backend := newCodexChatGPTBackend(t, codexUsagePayload(times, false))

	home := t.TempDir()
	codexWriteChatGPTAuth(t, home, now)
	codexWriteChatGPTConfig(t, home, backend.server.URL)

	dir := t.TempDir()
	socketPath := filepath.Join(dir, "as.sock")
	if len(socketPath) > maxUnixSocketPathLength {
		t.Skipf("socket path %q exceeds the %d-byte connect limit", socketPath, maxUnixSocketPathLength)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	var serverOut codexServerOutput
	cmd := exec.CommandContext(ctx, bin, "--listen", "unix://"+socketPath)
	cmd.Env = codexAppServerEnv(home)
	cmd.Stdout = &serverOut
	cmd.Stderr = &serverOut
	if err := cmd.Start(); err != nil {
		t.Fatalf("start app-server: %v", err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	}()
	if err := waitForSocket(ctx, socketPath); err != nil {
		t.Fatalf("app-server never listened on its socket: %v\n%s", err, serverOut.String())
	}

	cfg := codexCheck("unix://" + socketPath)
	cfg.AccountID = "account-123"
	p, err := newCodexProvider(cfg, nil, nil)
	if err != nil {
		t.Fatalf("newCodexProvider: %v", err)
	}

	// The allowance of an account below its limit: the shape the adapter
	// reads a live allowance from.
	t.Run("account below its limit", func(t *testing.T) {
		backend.setUsage(codexUsagePayload(times, false))
		decoded := codexReadRateLimits(t, ctx, p, backend, &serverOut)
		codexAssertRateLimitsShape(t, decoded, times, &serverOut)
		bucket := decoded.RateLimitsByLimitID[codexLimitID]
		if bucket.RateLimitReachedType != nil {
			t.Fatalf("rateLimitReachedType = %v, want none for an account below its limit\n%s",
				*bucket.RateLimitReachedType, serverOut.String())
		}

		// The reading the adapter derives: the minimum across the codex
		// bucket's own quota windows and its spend cap, so
		// min(100-42, 100-5, 68) = 58. The 42%-used primary window binds,
		// the spend cap's 68% left is no tighter, and the codex_other
		// bucket's 88%-used window measures another surface and never
		// lowers the reading (it would report 12).
		obs, err := p.Observe(ctx)
		if err != nil {
			t.Fatalf("Observe: %v\n%s", err, serverOut.String())
		}
		if obs.RemainingPercent != 58 {
			t.Fatalf("RemainingPercent = %v, want 58\n%s", obs.RemainingPercent, serverOut.String())
		}
	})

	// The spend cap bounds the reading when it is the tighter constraint:
	// the same account with 30% of its monthly cap left reports 30, not the
	// 58 its quota windows alone leave.
	t.Run("spend cap bounds the reading", func(t *testing.T) {
		backend.setUsage(codexUsagePayloadCapped(times, false, 30))
		decoded := codexReadRateLimits(t, ctx, p, backend, &serverOut)
		bucket := decoded.RateLimitsByLimitID[codexLimitID]
		if bucket == nil {
			t.Fatalf("rateLimitsByLimitId carries no %q bucket\n%s", codexLimitID, serverOut.String())
		}
		codexAssertPercent(t, "individualLimit.remainingPercent", bucket.IndividualLimit.RemainingPercent, 30, serverOut.String())
		obs, err := p.Observe(ctx)
		if err != nil {
			t.Fatalf("Observe: %v\n%s", err, serverOut.String())
		}
		if obs.RemainingPercent != 30 {
			t.Fatalf("RemainingPercent = %v, want 30: the spend cap is the tighter constraint\n%s", obs.RemainingPercent, serverOut.String())
		}
	})

	// The upstream payload as the pinned upstream test writes it: the
	// backend reports the reached limit type, so the app-server answers
	// with that verdict and the adapter reports no ordinary allowance.
	t.Run("reached limit reports no allowance", func(t *testing.T) {
		backend.setUsage(codexUsagePayload(times, true))
		decoded := codexReadRateLimits(t, ctx, p, backend, &serverOut)
		codexAssertRateLimitsShape(t, decoded, times, &serverOut)
		reached := decoded.RateLimitsByLimitID[codexLimitID].RateLimitReachedType
		if reached == nil || *reached != "workspace_member_usage_limit_reached" {
			t.Fatalf("rateLimitReachedType = %v, want workspace_member_usage_limit_reached\n%s", reached, serverOut.String())
		}
		obs, err := p.Observe(ctx)
		if err != nil {
			t.Fatalf("Observe: %v\n%s", err, serverOut.String())
		}
		if obs.RemainingPercent != 0 {
			t.Fatalf("RemainingPercent = %v, want 0: a reached limit leaves no ordinary allowance\n%s", obs.RemainingPercent, serverOut.String())
		}
	})

	t.Logf("pinned app-server backend calls: %v", backend.calledPaths())
	if unexpected := backend.unexpectedPaths(); len(unexpected) > 0 {
		t.Logf("backend paths called outside the upstream fixture: %v", unexpected)
	}
}

// codexServerOutput collects the app-server's stdout and stderr: the
// process copier writes while a failure message reads.
type codexServerOutput struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (o *codexServerOutput) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.Write(p)
}

func (o *codexServerOutput) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.String()
}

// codexResetTimes holds the reset instants the fake backend serves.
type codexResetTimes struct {
	primary   int64
	secondary int64
	spend     int64
	other     int64
}

// codexReadRateLimits runs the exchange the provider runs and decodes the
// result into the adapter's own structures, so the test asserts the shape
// the adapter depends on.
func codexReadRateLimits(t *testing.T, ctx context.Context, p *codexProvider, backend *codexChatGPTBackend, serverOut *codexServerOutput) codexRateLimits {
	t.Helper()
	conn, err := p.dial(ctx)
	if err != nil {
		t.Fatalf("dial app-server: %v\n%s%s", err, serverOut.String(), codexBackendNote(backend))
	}
	defer conn.CloseNow()
	conn.SetReadLimit(maxCodexResponseBytes)
	initialize, limits, err := codexExchange(ctx, conn)
	if err != nil {
		t.Fatalf("protocol exchange: %v\n%s%s", err, serverOut.String(), codexBackendNote(backend))
	}
	if initialize.Error != nil {
		t.Fatalf("initialize refused: jsonrpc error code %d\n%s%s", initialize.Error.Code, serverOut.String(), codexBackendNote(backend))
	}
	var handshake codexInitializeResult
	if err := json.Unmarshal(initialize.Result, &handshake); err != nil {
		t.Fatalf("decode initialize result: %v\n%s%s", err, serverOut.String(), codexBackendNote(backend))
	}
	codexAssertPinnedVersion(t, handshake.UserAgent, serverOut.String())
	if limits.Error != nil {
		t.Fatalf("rate-limits read refused: jsonrpc error code %d\n%s%s", limits.Error.Code, serverOut.String(), codexBackendNote(backend))
	}
	t.Logf("pinned app-server rate-limits result: %s", string(limits.Result))
	var decoded codexRateLimits
	if err := json.Unmarshal(limits.Result, &decoded); err != nil {
		t.Fatalf("decode rate-limits result: %v\n%s%s", err, serverOut.String(), codexBackendNote(backend))
	}
	return decoded
}

// codexAssertRateLimitsShape asserts the decoded members the adapter depends
// on: the account, the plan, the quota windows, the spend cap, and the
// multi-bucket view with its unrelated metered feature.
func codexAssertRateLimitsShape(t *testing.T, decoded codexRateLimits, times codexResetTimes, serverOut *codexServerOutput) {
	t.Helper()
	out := serverOut.String()
	if decoded.OrdinaryUsageAllowed == nil || !*decoded.OrdinaryUsageAllowed {
		t.Fatalf("ordinaryUsageAllowed = %v, want true\n%s", decoded.OrdinaryUsageAllowed, out)
	}
	if decoded.AccountID == nil || *decoded.AccountID != "account-123" {
		t.Fatalf("accountId = %v, want account-123\n%s", decoded.AccountID, out)
	}

	bucket, ok := decoded.RateLimitsByLimitID[codexLimitID]
	if !ok || bucket == nil {
		t.Fatalf("rateLimitsByLimitId carries no %q bucket: %v\n%s", codexLimitID, decoded.RateLimitsByLimitID, out)
	}
	if bucket.LimitID != codexLimitID {
		t.Fatalf("bucket limitId = %q, want %q\n%s", bucket.LimitID, codexLimitID, out)
	}
	if bucket.PlanType == nil || *bucket.PlanType != "pro" {
		t.Fatalf("bucket planType = %v, want the ChatGPT plan pro\n%s", bucket.PlanType, out)
	}
	codexAssertWindow(t, "primary", bucket.Primary, 42, 60, times.primary, out)
	codexAssertWindow(t, "secondary", bucket.Secondary, 5, 1440, times.secondary, out)
	if bucket.SpendControlReached == nil || *bucket.SpendControlReached {
		t.Fatalf("spendControlReached = %v, want false\n%s", bucket.SpendControlReached, out)
	}
	if bucket.IndividualLimit == nil {
		t.Fatalf("bucket carries no individualLimit\n%s", out)
	}
	if bucket.IndividualLimit.Limit != "25000" {
		t.Fatalf("individualLimit.limit = %q, want 25000\n%s", bucket.IndividualLimit.Limit, out)
	}
	codexAssertPercent(t, "individualLimit.remainingPercent", bucket.IndividualLimit.RemainingPercent, 68, out)
	codexAssertUnix(t, "individualLimit.resetsAt", bucket.IndividualLimit.ResetsAt, times.spend, out)

	// The single-bucket view is upstream's mirror of the same codex bucket.
	if decoded.RateLimits == nil {
		t.Fatalf("the result carries no rateLimits bucket\n%s", out)
	}
	if decoded.RateLimits.LimitID != codexLimitID {
		t.Fatalf("rateLimits.limitId = %q, want %q\n%s", decoded.RateLimits.LimitID, codexLimitID, out)
	}

	// The multi-bucket view also carries an unrelated metered feature whose
	// windows measure another surface: it never gates this identity.
	other, ok := decoded.RateLimitsByLimitID["codex_other"]
	if !ok || other == nil {
		t.Fatalf("rateLimitsByLimitId carries no codex_other bucket: %v\n%s", decoded.RateLimitsByLimitID, out)
	}
	if other.LimitID != "codex_other" {
		t.Fatalf("other bucket limitId = %q, want codex_other\n%s", other.LimitID, out)
	}
	codexAssertWindow(t, "codex_other primary", other.Primary, 88, 30, times.other, out)
}

// codexAssertWindow checks one decoded quota window against the values the
// fake backend served.
func codexAssertWindow(t *testing.T, name string, window *codexWindow, used, duration float64, resetsAt int64, out string) {
	t.Helper()
	if window == nil {
		t.Fatalf("%s window is absent\n%s", name, out)
	}
	codexAssertPercent(t, name+".usedPercent", window.UsedPercent, used, out)
	codexAssertPercent(t, name+".windowDurationMins", window.WindowDurationMins, duration, out)
	codexAssertUnix(t, name+".resetsAt", window.ResetsAt, resetsAt, out)
}

// codexAssertPercent checks one decoded percentage.
func codexAssertPercent(t *testing.T, name string, got *float64, want float64, out string) {
	t.Helper()
	if got == nil {
		t.Fatalf("%s is absent\n%s", name, out)
	}
	if *got != want {
		t.Fatalf("%s = %v, want %v\n%s", name, *got, want, out)
	}
}

// codexAssertUnix checks one decoded reset instant: upstream reports it in
// Unix seconds.
func codexAssertUnix(t *testing.T, name string, got *float64, want int64, out string) {
	t.Helper()
	if got == nil {
		t.Fatalf("%s is absent\n%s", name, out)
	}
	if int64(*got) != want {
		t.Fatalf("%s = %v, want the served Unix second %d\n%s", name, *got, want, out)
	}
}

// codexChatGPTBackend is a local stand-in for the ChatGPT backend the pinned
// app-server reads its Codex allowance from. It serves the upstream usage
// payload, the reset-credit summary and the workspace account routing, and
// records every path it is asked for so an unexpected call is visible.
type codexChatGPTBackend struct {
	server *httptest.Server

	mu       sync.Mutex
	usage    string
	unknown  []string
	requests []string
}

func newCodexChatGPTBackend(t *testing.T, usage string) *codexChatGPTBackend {
	t.Helper()
	b := &codexChatGPTBackend{usage: usage}
	b.server = httptest.NewServer(http.HandlerFunc(b.handle))
	t.Cleanup(b.server.Close)
	return b
}

func (b *codexChatGPTBackend) handle(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	b.requests = append(b.requests, r.Method+" "+r.URL.Path)
	usage := b.usage
	b.mu.Unlock()
	switch r.URL.Path {
	case "/api/codex/usage":
		codexBackendJSON(w, usage)
	case "/api/codex/rate-limit-reset-credits":
		codexBackendJSON(w, `{"credits": [], "available_count": 0, "total_earned_count": 0}`)
	case "/api/codex/accounts/check", "/backend-api/wham/api/codex/accounts/check":
		codexBackendJSON(w, `{"accounts": [{"id": "account-123", "workspace_backend_origin": "https://chatgpt.com", "account_routing_override": "NO_CONSTRAINT"}]}`)
	default:
		b.mu.Lock()
		b.unknown = append(b.unknown, r.Method+" "+r.URL.Path)
		b.mu.Unlock()
		w.WriteHeader(http.StatusNotFound)
	}
}

// setUsage swaps the served usage payload, so one app-server answers both
// the reached verdict and the account below its limit.
func (b *codexChatGPTBackend) setUsage(usage string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.usage = usage
}

// unexpectedPaths returns the paths the app-server called outside the
// upstream fixture.
func (b *codexChatGPTBackend) unexpectedPaths() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.unknown...)
}

// calledPaths returns every path the app-server called.
func (b *codexChatGPTBackend) calledPaths() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.requests...)
}

// codexBackendNote renders the backend calls outside the upstream fixture, so
// an unexpected call is visible in a failure message.
func codexBackendNote(backend *codexChatGPTBackend) string {
	unexpected := backend.unexpectedPaths()
	if len(unexpected) == 0 {
		return ""
	}
	return fmt.Sprintf("backend paths called outside the upstream fixture: %v\n", unexpected)
}

func codexBackendJSON(w http.ResponseWriter, body string) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(body))
}

// codexUsagePayload renders the upstream ChatGPT usage payload: one metered
// Codex allowance, one unrelated metered feature, and a spend cap. The
// reached member is the upstream verdict that the limit was reached, which
// the upstream test's payload carries.
func codexUsagePayload(times codexResetTimes, reached bool) string {
	return codexUsagePayloadCapped(times, reached, 68)
}

// codexUsagePayloadCapped renders the same payload with a tighter spend cap:
// the cap's limit, used amount and remaining percent stay consistent, so the
// pinned build reports the cap the adapter reads.
func codexUsagePayloadCapped(times codexResetTimes, reached bool, capPercent int) string {
	reachedType := ""
	if reached {
		reachedType = `"rate_limit_reached_type": {"type": "workspace_member_usage_limit_reached"},`
	}
	used := 25000 * (100 - capPercent) / 100
	return fmt.Sprintf(`{
		"account_id": "account-123",
		"user_id": "user-123",
		"plan_type": "pro",
		"rate_limit": {
			"allowed": true,
			"limit_reached": false,
			"primary_window": {"used_percent": 42, "limit_window_seconds": 3600, "reset_after_seconds": 120, "reset_at": %d},
			"secondary_window": {"used_percent": 5, "limit_window_seconds": 86400, "reset_after_seconds": 43200, "reset_at": %d}
		},
		%s
		"spend_control": {
			"reached": false,
			"individual_limit": {"source": "workspace_spend_controls", "limit": "25000", "used": "%d", "remaining": "%d", "used_percent": %d, "remaining_percent": %d, "reset_after_seconds": 43200, "reset_at": %d}
		},
		"additional_rate_limits": [
			{"limit_name": "codex_other", "metered_feature": "codex_other",
			 "rate_limit": {"allowed": true, "limit_reached": false,
				"primary_window": {"used_percent": 88, "limit_window_seconds": 1800, "reset_after_seconds": 600, "reset_at": %d}}}
		],
		"rate_limit_reset_credits": {"available_count": 3}
	}`, times.primary, times.secondary, reachedType, used, 25000-used, 100-capPercent, capPercent, times.spend, times.other)
}

// codexWriteChatGPTAuth writes the file-store auth.json the app-server reads:
// a ChatGPT login whose id token carries the plan, user and account claims.
func codexWriteChatGPTAuth(t *testing.T, home string, now time.Time) {
	t.Helper()
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`))
	claims := base64.RawURLEncoding.EncodeToString([]byte(`{"email":"operator@example.test","https://api.openai.com/auth":{"chatgpt_plan_type":"pro","chatgpt_user_id":"user-123","chatgpt_account_id":"account-123"}}`))
	signature := base64.RawURLEncoding.EncodeToString([]byte("signature"))
	body := fmt.Sprintf(`{"auth_mode":"chatgpt","tokens":{"id_token":"%s.%s.%s","access_token":"chatgpt-token","refresh_token":"refresh-token","account_id":"account-123"},"last_refresh":%q}`,
		header, claims, signature, now.UTC().Format(time.RFC3339))
	if err := os.WriteFile(filepath.Join(home, "auth.json"), []byte(body), 0o600); err != nil {
		t.Fatalf("write auth.json: %v", err)
	}
}

// codexWriteChatGPTConfig points the app-server's ChatGPT backend at the
// local fixture.
func codexWriteChatGPTConfig(t *testing.T, home, baseURL string) {
	t.Helper()
	body := fmt.Sprintf("chatgpt_base_url = %q\n", baseURL)
	if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(body), 0o600); err != nil {
		t.Fatalf("write config.toml: %v", err)
	}
}

// codexAuthEnvVarNames are the environment variables that could sign an
// app-server in from the runner environment: the credentials and the
// workload-identity context upstream's own app-server test harness clears
// before it starts a build (codex-rs/app-server/tests/common/lib.rs,
// CLEARED_OPENAI_AUTH_ENV, at the pinned tag).
var codexAuthEnvVarNames = []string{
	"OPENAI_API_KEY",
	"CODEX_API_KEY",
	"CODEX_ACCESS_TOKEN",
	"OPENAI_FEDERATION_RULE_ID",
	"OPENAI_IDENTITY_TOKEN_FILE",
	"OPENAI_IDENTITY_TOKEN_SOURCE",
	"OPENAI_SPIFFE_AUDIENCE",
	"OPENAI_SPIFFE_ID",
	"OPENAI_WORKLOAD_IDENTITY_CONTEXT",
}

// codexAppServerEnv builds the app-server environment: the CODEX_HOME under
// test and none of the upstream auth variables, so the app-server
// authenticates only from the test's own auth store and never from the runner
// environment.
func codexAppServerEnv(home string) []string {
	env := []string{"CODEX_HOME=" + home}
	for _, kv := range os.Environ() {
		if codexIsStrippedEnv(kv) {
			continue
		}
		env = append(env, kv)
	}
	return env
}

func codexIsStrippedEnv(kv string) bool {
	for _, name := range codexAuthEnvVarNames {
		if strings.HasPrefix(kv, name+"=") {
			return true
		}
	}
	return strings.HasPrefix(kv, "CODEX_HOME=")
}
