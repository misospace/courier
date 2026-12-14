package extcap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// codexFake is a local stand-in for the Codex app-server: it upgrades to a
// WebSocket, enforces the documented handshake order, and answers the
// rate-limits read with a canned frame.
type codexFake struct {
	server *httptest.Server
	url    string

	mu           sync.Mutex
	frame        string
	rejectStatus int
	connects     int
	gotAuth      string
	gotOrigin    string
	methods      []string
}

func newCodexFake(t *testing.T, frame string) *codexFake {
	t.Helper()
	f := &codexFake{frame: frame}
	f.server = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.server.Close)
	f.url = "ws" + strings.TrimPrefix(f.server.URL, "http")
	return f
}

func (f *codexFake) setFrame(frame string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.frame = frame
}

// rejectWith makes the fake refuse the handshake with an HTTP status.
func (f *codexFake) rejectWith(status int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rejectStatus = status
}

func (f *codexFake) currentFrame() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.frame
}

func (f *codexFake) seen() (connects int, auth, origin string, methods []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.connects, f.gotAuth, f.gotOrigin, append([]string(nil), f.methods...)
}

func (f *codexFake) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.connects++
	f.gotAuth = r.Header.Get("Authorization")
	f.gotOrigin = r.Header.Get("Origin")
	reject := f.rejectStatus
	f.mu.Unlock()
	if reject != 0 {
		w.WriteHeader(reject)
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{})
	if err != nil {
		return
	}
	defer conn.CloseNow()
	ctx := r.Context()
	initialized := false
	for {
		msgType, frame, err := conn.Read(ctx)
		if err != nil {
			return
		}
		if msgType != websocket.MessageText {
			return
		}
		var request struct {
			Method string `json:"method"`
		}
		if err := json.Unmarshal(frame, &request); err != nil {
			return
		}
		f.mu.Lock()
		f.methods = append(f.methods, request.Method)
		f.mu.Unlock()
		switch request.Method {
		case "initialize":
			f.write(ctx, conn, `{"id":1,"result":{"userAgent":"codex-fake"}}`)
		case "initialized":
			initialized = true
		case "account/rateLimits/read":
			if !initialized {
				f.write(ctx, conn, `{"id":2,"error":{"code":-32000,"message":"initialize first"}}`)
				continue
			}
			f.write(ctx, conn, f.currentFrame())
		default:
			f.write(ctx, conn, `{"id":0,"error":{"code":-32601,"message":"unknown method"}}`)
		}
	}
}

func (f *codexFake) write(ctx context.Context, conn *websocket.Conn, frame string) {
	_ = conn.Write(ctx, websocket.MessageText, []byte(frame))
}

func codexCheck(baseURL string) CheckConfig {
	return CheckConfig{
		CapacityID:           "codex-pool",
		ProviderName:         ProviderCodex,
		CredentialSecretName: "courier-codex",
		CredentialSecretKey:  "token",
		BaseURL:              baseURL,
	}
}

func newCodexTestProvider(t *testing.T, fake *codexFake, lookup TokenFunc) *codexProvider {
	t.Helper()
	p, err := newCodexProvider(codexCheck(fake.url), NewHTTPClient(), lookup)
	if err != nil {
		t.Fatalf("newCodexProvider: %v", err)
	}
	return p
}

// codexHealthyFrame renders a two-bucket reading whose binding window is the
// 88.25% used primary window of the second bucket: the reading is 11.75.
func codexHealthyFrame(t *testing.T) string {
	t.Helper()
	resets := time.Now().Add(time.Hour).Unix()
	return fmt.Sprintf(`{"id":2,"result":{
		"rateLimitsByLimitId": {
			"codex": {"limitId":"codex","limitName":"Codex","planType":"chatgpt_plus",
				"primary":{"usedPercent":42.5,"windowDurationMins":300,"resetsAt":%d},
				"secondary":{"usedPercent":10,"windowDurationMins":10080,"resetsAt":%d},
				"rateLimitReachedType":null},
			"codex_other": {"limitId":"codex_other","limitName":"Codex other","planType":"chatgpt_plus",
				"primary":{"usedPercent":88.25,"windowDurationMins":300,"resetsAt":%d},
				"secondary":null}
		},
		"ordinaryUsageAllowed": true,
		"rateLimitReachedType": null
	}}`, resets, resets, resets)
}

func TestCodexHealthyReadTakesMinimumRemaining(t *testing.T) {
	fake := newCodexFake(t, codexHealthyFrame(t))
	p := newCodexTestProvider(t, fake, staticToken("tok"))
	got, err := p.Remaining(context.Background())
	if err != nil {
		t.Fatalf("Remaining: %v", err)
	}
	if got != 11.75 {
		t.Fatalf("Remaining = %v, want 11.75", got)
	}
}

func TestCodexSingleBucketView(t *testing.T) {
	fake := newCodexFake(t, `{"id":2,"result":{"rateLimits":{"limitId":"codex","primary":{"usedPercent":25},"secondary":null},"ordinaryUsageAllowed":true}}`)
	p := newCodexTestProvider(t, fake, staticToken("tok"))
	got, err := p.Remaining(context.Background())
	if err != nil {
		t.Fatalf("Remaining: %v", err)
	}
	if got != 75 {
		t.Fatalf("Remaining = %v, want 75", got)
	}
}

func TestCodexExhaustedAccount(t *testing.T) {
	cases := []struct {
		name  string
		frame string
	}{
		{
			name:  "top level rate limit reached",
			frame: `{"id":2,"result":{"rateLimits":{"limitId":"codex","primary":{"usedPercent":10},"secondary":null},"rateLimitReachedType":"primary"}}`,
		},
		{
			name:  "bucket level rate limit reached",
			frame: `{"id":2,"result":{"rateLimits":{"limitId":"codex","primary":{"usedPercent":10},"secondary":null,"rateLimitReachedType":"primary"},"ordinaryUsageAllowed":true}}`,
		},
		{
			name:  "ordinary usage not allowed",
			frame: `{"id":2,"result":{"rateLimits":{"limitId":"codex","primary":{"usedPercent":10},"secondary":null},"ordinaryUsageAllowed":false}}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := newCodexFake(t, tc.frame)
			p := newCodexTestProvider(t, fake, staticToken("tok"))
			got, err := p.Remaining(context.Background())
			if err != nil {
				t.Fatalf("Remaining: %v", err)
			}
			if got != 0 {
				t.Fatalf("Remaining = %v, want 0", got)
			}
		})
	}
}

func TestCodexInvalidObservations(t *testing.T) {
	cases := []struct {
		name  string
		frame string
	}{
		{
			name:  "no bucket at all",
			frame: `{"id":2,"result":{"ordinaryUsageAllowed":true,"rateLimitReachedType":null}}`,
		},
		{
			name:  "null bucket map and no single bucket",
			frame: `{"id":2,"result":{"rateLimits":null,"rateLimitsByLimitId":null}}`,
		},
		{
			name:  "bucket without a window",
			frame: `{"id":2,"result":{"rateLimits":{"limitId":"codex","primary":null,"secondary":null}}}`,
		},
		{
			name:  "used percent above 100",
			frame: `{"id":2,"result":{"rateLimits":{"limitId":"codex","primary":{"usedPercent":101},"secondary":null}}}`,
		},
		{
			name:  "used percent below zero",
			frame: `{"id":2,"result":{"rateLimits":{"limitId":"codex","primary":{"usedPercent":-1},"secondary":null}}}`,
		},
		{
			name:  "used percent absent",
			frame: `{"id":2,"result":{"rateLimits":{"limitId":"codex","primary":{"windowDurationMins":300},"secondary":null}}}`,
		},
		{
			name:  "used percent null",
			frame: `{"id":2,"result":{"rateLimits":{"limitId":"codex","primary":{"usedPercent":null},"secondary":null}}}`,
		},
		{
			name:  "undecodable body",
			frame: `{"id":2,"result":`,
		},
		{
			name:  "response without a result",
			frame: `{"id":2}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := newCodexFake(t, tc.frame)
			p := newCodexTestProvider(t, fake, staticToken("tok"))
			_, err := p.Remaining(context.Background())
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("Remaining error = %v, want ErrInvalid", err)
			}
		})
	}
}

func TestCodexStaleWindow(t *testing.T) {
	resets := time.Now().Add(-10 * time.Minute).Unix()
	fake := newCodexFake(t, fmt.Sprintf(`{"id":2,"result":{"rateLimits":{"limitId":"codex","primary":{"usedPercent":10,"resetsAt":%d},"secondary":null},"ordinaryUsageAllowed":true}}`, resets))
	p := newCodexTestProvider(t, fake, staticToken("tok"))
	_, err := p.Remaining(context.Background())
	if !errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Remaining error = %v, want ErrStaleObservation", err)
	}
}

// TestCodexFreshWindowResetsInFuture pins that a window which resets later is
// current capacity, not a stale observation.
func TestCodexFreshWindowResetsInFuture(t *testing.T) {
	resets := time.Now().Add(time.Hour).Unix()
	fake := newCodexFake(t, fmt.Sprintf(`{"id":2,"result":{"rateLimits":{"limitId":"codex","primary":{"usedPercent":10,"resetsAt":%d},"secondary":null},"ordinaryUsageAllowed":true}}`, resets))
	p := newCodexTestProvider(t, fake, staticToken("tok"))
	got, err := p.Remaining(context.Background())
	if err != nil {
		t.Fatalf("Remaining: %v", err)
	}
	if got != 90 {
		t.Fatalf("Remaining = %v, want 90", got)
	}
}

func TestCodexRPCErrorIsProviderError(t *testing.T) {
	fake := newCodexFake(t, `{"id":2,"error":{"code":-32000,"message":"chatgpt authentication required"}}`)
	p := newCodexTestProvider(t, fake, staticToken("tok"))
	_, err := p.Remaining(context.Background())
	if err == nil {
		t.Fatal("Remaining error = nil, want provider error")
	}
	if errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Remaining error = %v, want plain provider error", err)
	}
	if strings.Contains(err.Error(), "chatgpt authentication required") {
		t.Fatalf("error quoted the provider message body: %v", err)
	}
}

func TestCodexRejectedHandshakeIsProviderError(t *testing.T) {
	fake := newCodexFake(t, "")
	fake.rejectWith(http.StatusUnauthorized)
	p := newCodexTestProvider(t, fake, staticToken("sekrit-app-server-token"))
	_, err := p.Remaining(context.Background())
	if err == nil {
		t.Fatal("Remaining error = nil, want provider error")
	}
	if errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Remaining error = %v, want plain provider error", err)
	}
	if strings.Contains(err.Error(), "sekrit-app-server-token") {
		t.Fatalf("error leaked the capability token: %v", err)
	}
}

// TestCodexHandshakeOrder pins the documented sequence: initialize, then the
// initialized notification, then the rate-limits read. The fake refuses a
// read that arrives before the notification.
func TestCodexHandshakeOrder(t *testing.T) {
	fake := newCodexFake(t, codexHealthyFrame(t))
	p := newCodexTestProvider(t, fake, staticToken("tok"))
	if _, err := p.Remaining(context.Background()); err != nil {
		t.Fatalf("Remaining: %v", err)
	}
	_, _, _, methods := fake.seen()
	want := []string{"initialize", "initialized", "account/rateLimits/read"}
	if len(methods) != len(want) {
		t.Fatalf("methods = %v, want %v", methods, want)
	}
	for i := range want {
		if methods[i] != want[i] {
			t.Fatalf("methods = %v, want %v", methods, want)
		}
	}
}

func TestCodexBearerAndNoOrigin(t *testing.T) {
	fake := newCodexFake(t, codexHealthyFrame(t))
	p := newCodexTestProvider(t, fake, staticToken("app-server-capability-token"))
	if _, err := p.Remaining(context.Background()); err != nil {
		t.Fatalf("Remaining: %v", err)
	}
	_, auth, origin, _ := fake.seen()
	if want := "Bearer app-server-capability-token"; auth != want {
		t.Fatalf("Authorization = %q, want %q", auth, want)
	}
	if origin != "" {
		t.Fatalf("Origin = %q, want none: the app-server rejects a request that carries one", origin)
	}
}

// TestCodexCredentialResolutionFailureNeverLeaksSecret pins that a failed
// Secret lookup fails closed before the app-server is contacted.
func TestCodexCredentialResolutionFailureNeverLeaksSecret(t *testing.T) {
	secret := "sekrit-capability-token"
	fake := newCodexFake(t, codexHealthyFrame(t))
	lookup := func(ctx context.Context, secretName, secretKey string) (string, error) {
		return secret, errors.New("lookup failed")
	}
	p := newCodexTestProvider(t, fake, lookup)
	_, err := p.Remaining(context.Background())
	if err == nil {
		t.Fatal("Remaining error = nil, want lookup error")
	}
	if errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Remaining error = %v, want plain provider error", err)
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaked the secret value: %v", err)
	}
	if connects, _, _, _ := fake.seen(); connects != 0 {
		t.Fatalf("app-server was contacted %d times after a failed lookup", connects)
	}
}

// TestCodexRegistryMovesBlockedThenAvailable pins the seam end to end: an
// exhausted allowance blocks the identity, a healthy allowance releases it at
// the configured thresholds.
func TestCodexRegistryMovesBlockedThenAvailable(t *testing.T) {
	exhausted := `{"id":2,"result":{"rateLimits":{"limitId":"codex","primary":{"usedPercent":100},"secondary":null},"ordinaryUsageAllowed":false}}`
	healthy := `{"id":2,"result":{"rateLimits":{"limitId":"codex","primary":{"usedPercent":20},"secondary":null},"ordinaryUsageAllowed":true}}`
	fake := newCodexFake(t, exhausted)

	r, err := New([]CheckConfig{codexCheck(fake.url)}, Options{LookupToken: staticToken("tok")})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	posture, ok := r.Posture("codex-pool")
	if !ok || posture.State != StateBlocked || posture.Reason != ReasonBelowBlock {
		t.Fatalf("posture = %+v ok=%v, want blocked/%s", posture, ok, ReasonBelowBlock)
	}
	fake.setFrame(healthy)
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	posture, ok = r.Posture("codex-pool")
	if !ok || posture.State != StateAvailable || posture.RemainingPercent != 80 {
		t.Fatalf("posture = %+v ok=%v, want available/80", posture, ok)
	}
}

func TestNewCodexProviderRequiresBaseURLAndLookup(t *testing.T) {
	cfg := codexCheck("")
	if _, err := newCodexProvider(cfg, NewHTTPClient(), staticToken("tok")); err == nil {
		t.Fatal("newCodexProvider without baseURL = nil error, want rejection")
	}
	if _, err := newCodexProvider(codexCheck("ws://127.0.0.1:1"), NewHTTPClient(), nil); err == nil {
		t.Fatal("newCodexProvider without lookup = nil error, want rejection")
	}
}

// TestCodexDialErrorQuotesNoURL pins that a transport failure names the bare
// cause without repeating the request URL: an admin-set baseURL path may
// itself carry routing secrets. 127.0.0.1:9 (discard) refuses connections
// without hanging.
func TestCodexDialErrorQuotesNoURL(t *testing.T) {
	p, err := newCodexProvider(codexCheck("ws://127.0.0.1:9/secret-proxy-path"), NewHTTPClient(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newCodexProvider: %v", err)
	}
	_, err = p.Remaining(context.Background())
	if err == nil {
		t.Fatal("Remaining error = nil, want transport error")
	}
	if strings.Contains(err.Error(), "secret-proxy-path") || strings.Contains(err.Error(), "ws://") {
		t.Fatalf("transport error quoted the request URL: %v", err)
	}
}
