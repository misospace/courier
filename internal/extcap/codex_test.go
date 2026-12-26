package extcap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// codexFake is a local stand-in for the Codex app-server: it upgrades to a
// WebSocket on a Unix socket, enforces the documented handshake order, and
// answers the rate-limits read with a canned frame.
type codexFake struct {
	server     *http.Server
	socketPath string

	mu               sync.Mutex
	frame            string
	initializeResult string
	rejectStatus     int
	connects         int
	gotAuth          string
	gotOrigin        string
	methods          []string
	frames           []string
}

func newCodexFake(t *testing.T, frame string) *codexFake {
	t.Helper()
	socketPath := filepath.Join(t.TempDir(), "s.sock")
	if len(socketPath) > maxUnixSocketPathLength {
		t.Skipf("socket path %q is %d bytes, over the %d-byte connect() limit", socketPath, len(socketPath), maxUnixSocketPathLength)
	}
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatalf("listen unix %q: %v", socketPath, err)
	}
	f := &codexFake{
		frame:            frame,
		initializeResult: `{"id":1,"result":{"userAgent":"codex-fake"}}`,
		socketPath:       socketPath,
	}
	f.server = &http.Server{Handler: http.HandlerFunc(f.handle)}
	go func() { _ = f.server.Serve(listener) }()
	t.Cleanup(func() { _ = f.server.Close() })
	return f
}

func (f *codexFake) setFrame(frame string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.frame = frame
}

// setInitializeResult replaces the frame the fake answers the initialize
// request with, so a test can vary the handshake result.
func (f *codexFake) setInitializeResult(frame string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.initializeResult = frame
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

// sentFrames returns the raw frames the fake received, in order.
func (f *codexFake) sentFrames() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.frames...)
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
		f.frames = append(f.frames, string(frame))
		f.mu.Unlock()
		switch request.Method {
		case "initialize":
			f.mu.Lock()
			initializeResult := f.initializeResult
			f.mu.Unlock()
			f.write(ctx, conn, initializeResult)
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
		CapacityID:   "codex-pool",
		ProviderName: ProviderCodex,
		BaseURL:      baseURL,
		AccountID:    "acc_123",
	}
}

func newCodexTestProvider(t *testing.T, fake *codexFake, lookup TokenFunc) *codexProvider {
	t.Helper()
	p, err := newCodexProvider(codexCheck("unix://"+fake.socketPath), NewHTTPClient(), lookup)
	if err != nil {
		t.Fatalf("newCodexProvider: %v", err)
	}
	return p
}

// codexFrame renders one account/rateLimits/read result of a healthy
// account with a single metered bucket, so a test can vary one member of the
// upstream contract and leave the rest in place.
func codexFrame(bucket string) string {
	return codexFrameFor(`"accountId":"acc_123","ordinaryUsageAllowed":true`, bucket)
}

// codexFrameFor renders one result with the given top-level members, so a
// test can drop or contradict the account and the usage permission.
func codexFrameFor(top, bucket string) string {
	return fmt.Sprintf(`{"id":2,"result":{%s,"rateLimits":{"limitId":"codex",%s}}}`, top, bucket)
}

// codexHealthyFrame renders a two-bucket reading whose binding window is the
// 42.5% used primary window of the codex bucket: the reading is 57.5, and the
// codex_other bucket's windows measure another surface and never gate it.
func codexHealthyFrame(t *testing.T) string {
	t.Helper()
	resets := time.Now().Add(time.Hour).Unix()
	return fmt.Sprintf(`{"id":2,"result":{
		"accountId": "acc_123",
		"rateLimitsByLimitId": {
			"codex": {"limitId":"codex","limitName":"Codex","planType":"plus",
				"primary":{"usedPercent":42.5,"windowDurationMins":300,"resetsAt":%d},
				"secondary":{"usedPercent":10,"windowDurationMins":10080,"resetsAt":%d},
				"rateLimitReachedType":null},
			"codex_other": {"limitId":"codex_other","limitName":"Codex other","planType":"plus",
				"primary":{"usedPercent":88.25,"windowDurationMins":300,"resetsAt":%d},
				"secondary":null}
		},
		"ordinaryUsageAllowed": true
	}}`, resets, resets, resets)
}

// TestCodexHealthyReadTakesMinimumRemaining pins that the reading is the
// minimum across the codex bucket's own quota windows: the 88.25%-used
// codex_other bucket measures another metered feature and is ignored.
func TestCodexHealthyReadTakesMinimumRemaining(t *testing.T) {
	fake := newCodexFake(t, codexHealthyFrame(t))
	p := newCodexTestProvider(t, fake, staticToken("tok"))
	obs, err := p.Observe(context.Background())
	if err != nil {
		t.Fatalf("Observe: %v", err)
	}
	if obs.RemainingPercent != 57.5 {
		t.Fatalf("RemainingPercent = %v, want 57.5", obs.RemainingPercent)
	}
}

func TestCodexSingleBucketView(t *testing.T) {
	fake := newCodexFake(t, codexFrame(`"planType":"plus","primary":{"usedPercent":25},"secondary":null`))
	p := newCodexTestProvider(t, fake, staticToken("tok"))
	obs, err := p.Observe(context.Background())
	if err != nil {
		t.Fatalf("Observe: %v", err)
	}
	if obs.RemainingPercent != 75 {
		t.Fatalf("RemainingPercent = %v, want 75", obs.RemainingPercent)
	}
}

// TestCodexPlanBucketBinding pins the bucket binding: the multi-bucket view
// is read from the codex entry alone, another metered feature never gates it,
// a view without a provable codex entry fails closed, and the map wins over
// the single view.
func TestCodexPlanBucketBinding(t *testing.T) {
	resets := time.Now().Add(time.Hour).Unix()
	cases := []struct {
		name    string
		frame   string
		want    float64
		wantErr bool
	}{
		{
			name: "unrelated reached feature does not gate",
			frame: fmt.Sprintf(`{"id":2,"result":{
				"accountId": "acc_123",
				"ordinaryUsageAllowed": true,
				"rateLimitsByLimitId": {
					"codex": {"limitId":"codex","planType":"plus",
						"primary":{"usedPercent":42.5,"windowDurationMins":300,"resetsAt":%d},
						"secondary":null},
					"codex_other": {"limitId":"codex_other","planType":"plus",
						"primary":{"usedPercent":1,"windowDurationMins":300,"resetsAt":%d},
						"secondary":null,"rateLimitReachedType":"rate_limit_reached"}
				}
			}}`, resets, resets),
			want: 57.5,
		},
		{
			name: "map without a codex bucket",
			frame: fmt.Sprintf(`{"id":2,"result":{
				"accountId": "acc_123",
				"ordinaryUsageAllowed": true,
				"rateLimitsByLimitId": {
					"codex_other": {"limitId":"codex_other","planType":"plus",
						"primary":{"usedPercent":42.5,"windowDurationMins":300,"resetsAt":%d},
						"secondary":null}
				}
			}}`, resets),
			wantErr: true,
		},
		{
			name:    "null codex bucket",
			frame:   `{"id":2,"result":{"accountId":"acc_123","ordinaryUsageAllowed":true,"rateLimitsByLimitId":{"codex":null}}}`,
			wantErr: true,
		},
		{
			name:  "map wins over the single view",
			frame: `{"id":2,"result":{"accountId":"acc_123","ordinaryUsageAllowed":true,"rateLimits":{"limitId":"codex","planType":"plus","primary":{"usedPercent":100},"secondary":null},"rateLimitsByLimitId":{"codex":{"limitId":"codex","planType":"plus","primary":{"usedPercent":25},"secondary":null}}}}`,
			want:  75,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := newCodexFake(t, tc.frame)
			p := newCodexTestProvider(t, fake, nil)
			obs, err := p.Observe(context.Background())
			if tc.wantErr {
				if !errors.Is(err, ErrInvalid) {
					t.Fatalf("Observe error = %v, want ErrInvalid", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Observe: %v", err)
			}
			if obs.RemainingPercent != tc.want {
				t.Fatalf("RemainingPercent = %v, want %v", obs.RemainingPercent, tc.want)
			}
		})
	}
}

func TestCodexExhaustedAccount(t *testing.T) {
	cases := []struct {
		name  string
		frame string
	}{
		{
			name:  "bucket level rate limit reached",
			frame: codexFrame(`"planType":"plus","primary":{"usedPercent":10},"secondary":null,"rateLimitReachedType":"primary"`),
		},
		{
			name:  "ordinary usage not allowed",
			frame: codexFrameFor(`"accountId":"acc_123","ordinaryUsageAllowed":false`, `"planType":"plus","primary":{"usedPercent":10},"secondary":null`),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := newCodexFake(t, tc.frame)
			p := newCodexTestProvider(t, fake, staticToken("tok"))
			obs, err := p.Observe(context.Background())
			if err != nil {
				t.Fatalf("Observe: %v", err)
			}
			if obs.RemainingPercent != 0 {
				t.Fatalf("RemainingPercent = %v, want 0", obs.RemainingPercent)
			}
		})
	}
}

// TestCodexOrdinaryUsagePermission pins the upstream permission rule: the
// app-server states whether ordinary usage is allowed, a null statement is an
// unusable reading, and a denied permission leaves no allowance.
func TestCodexOrdinaryUsagePermission(t *testing.T) {
	cases := []struct {
		name    string
		frame   string
		want    float64
		wantErr bool
	}{
		{
			name:    "permission not stated",
			frame:   codexFrameFor(`"accountId":"acc_123"`, `"planType":"plus","primary":{"usedPercent":10},"secondary":null`),
			wantErr: true,
		},
		{
			name:  "permission denied",
			frame: codexFrameFor(`"accountId":"acc_123","ordinaryUsageAllowed":false`, `"planType":"plus","primary":{"usedPercent":10},"secondary":null`),
			want:  0,
		},
		{
			name:  "permission granted",
			frame: codexFrame(`"planType":"plus","primary":{"usedPercent":10},"secondary":null`),
			want:  90,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := newCodexFake(t, tc.frame)
			p := newCodexTestProvider(t, fake, staticToken("tok"))
			obs, err := p.Observe(context.Background())
			if tc.wantErr {
				if !errors.Is(err, ErrInvalid) {
					t.Fatalf("Observe error = %v, want ErrInvalid", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Observe: %v", err)
			}
			if obs.RemainingPercent != tc.want {
				t.Fatalf("RemainingPercent = %v, want %v", obs.RemainingPercent, tc.want)
			}
		})
	}
}

// TestCodexSpendControlReached pins the spend-cap flag: a reached cap leaves
// no allowance, and an unreached cap grants no permission on its own.
func TestCodexSpendControlReached(t *testing.T) {
	cases := []struct {
		name  string
		frame string
		want  float64
	}{
		{
			name:  "spend cap reached",
			frame: codexFrame(`"planType":"plus","primary":{"usedPercent":10},"secondary":null,"spendControlReached":true`),
			want:  0,
		},
		{
			name:  "spend cap not reached",
			frame: codexFrame(`"planType":"plus","primary":{"usedPercent":10},"secondary":null,"spendControlReached":false`),
			want:  90,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := newCodexFake(t, tc.frame)
			p := newCodexTestProvider(t, fake, staticToken("tok"))
			obs, err := p.Observe(context.Background())
			if err != nil {
				t.Fatalf("Observe: %v", err)
			}
			if obs.RemainingPercent != tc.want {
				t.Fatalf("RemainingPercent = %v, want %v", obs.RemainingPercent, tc.want)
			}
		})
	}
}

// TestCodexSpendCapRemainingPercent pins that the spend-cap snapshot bounds
// the allowance, and that an uncapped account leaves the window minimum in
// place.
func TestCodexSpendCapRemainingPercent(t *testing.T) {
	cases := []struct {
		name  string
		frame string
		want  float64
	}{
		{
			name:  "spend cap lowers the allowance",
			frame: codexFrame(`"planType":"plus","primary":{"usedPercent":40},"secondary":null,"individualLimit":{"limit":"1000","remainingPercent":5,"resetsAt":null}`),
			want:  5,
		},
		{
			name:  "unlimited spend cap leaves the window minimum",
			frame: codexFrame(`"planType":"plus","primary":{"usedPercent":40},"secondary":null,"individualLimit":{"limit":"unlimited","remainingPercent":100,"resetsAt":null}`),
			want:  60,
		},
		{
			name:  "spend cap without a remaining percent is ignored",
			frame: codexFrame(`"planType":"plus","primary":{"usedPercent":40},"secondary":null,"individualLimit":{"limit":"unlimited"}`),
			want:  60,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := newCodexFake(t, tc.frame)
			p := newCodexTestProvider(t, fake, staticToken("tok"))
			obs, err := p.Observe(context.Background())
			if err != nil {
				t.Fatalf("Observe: %v", err)
			}
			if obs.RemainingPercent != tc.want {
				t.Fatalf("RemainingPercent = %v, want %v", obs.RemainingPercent, tc.want)
			}
		})
	}
}

// TestCodexStaleSpendCap pins that the freshness policy covers the spend cap
// too: a cap snapshot whose reset instant already passed carries no current
// capacity, so the reading is stale like a stale quota window.
func TestCodexStaleSpendCap(t *testing.T) {
	stale := time.Now().Add(-10 * time.Minute).Unix()
	fake := newCodexFake(t, codexFrame(fmt.Sprintf(`"planType":"plus","primary":{"usedPercent":10},"secondary":null,"individualLimit":{"limit":"1000","remainingPercent":50,"resetsAt":%d}`, stale)))
	p := newCodexTestProvider(t, fake, staticToken("tok"))
	_, err := p.Observe(context.Background())
	if !errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Observe error = %v, want ErrStaleObservation", err)
	}

	fresh := time.Now().Add(time.Hour).Unix()
	fake = newCodexFake(t, codexFrame(fmt.Sprintf(`"planType":"plus","primary":{"usedPercent":10},"secondary":null,"individualLimit":{"limit":"1000","remainingPercent":50,"resetsAt":%d}`, fresh)))
	p = newCodexTestProvider(t, fake, staticToken("tok"))
	obs, err := p.Observe(context.Background())
	if err != nil {
		t.Fatalf("Observe with a fresh cap reset: %v", err)
	}
	if obs.RemainingPercent != 50 {
		t.Fatalf("RemainingPercent = %v, want 50: the fresh cap still bounds the reading", obs.RemainingPercent)
	}
}

// TestCodexPlanType pins that only a ChatGPT plan reports a plan allowance: a
// bucket without a plan type is the separately billed gateway path, and
// "unknown" names a plan the protocol does not know.
func TestCodexPlanType(t *testing.T) {
	cases := []struct {
		name    string
		frame   string
		want    float64
		wantErr bool
	}{
		{
			name:    "no plan type",
			frame:   codexFrame(`"planType":null,"primary":{"usedPercent":10},"secondary":null`),
			wantErr: true,
		},
		{
			name:    "unknown plan type",
			frame:   codexFrame(`"planType":"unknown","primary":{"usedPercent":10},"secondary":null`),
			wantErr: true,
		},
		{
			name:    "plan type outside the ChatGPT vocabulary",
			frame:   codexFrame(`"planType":"gateway","primary":{"usedPercent":10},"secondary":null`),
			wantErr: true,
		},
		{
			name:  "known ChatGPT plan",
			frame: codexFrame(`"planType":"pro","primary":{"usedPercent":10},"secondary":null`),
			want:  90,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := newCodexFake(t, tc.frame)
			p := newCodexTestProvider(t, fake, staticToken("tok"))
			obs, err := p.Observe(context.Background())
			if tc.wantErr {
				if !errors.Is(err, ErrInvalid) {
					t.Fatalf("Observe error = %v, want ErrInvalid", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Observe: %v", err)
			}
			if obs.RemainingPercent != tc.want {
				t.Fatalf("RemainingPercent = %v, want %v", obs.RemainingPercent, tc.want)
			}
		})
	}
}

// TestCodexAccountBinding pins that the check and reading name the same account.
func TestCodexAccountBinding(t *testing.T) {
	cases := []struct {
		name      string
		frame     string
		accountID string
		wantErr   bool
	}{
		{
			name:      "response names no account",
			frame:     codexFrameFor(`"ordinaryUsageAllowed":true`, `"planType":"plus","primary":{"usedPercent":10},"secondary":null`),
			accountID: "acc_123",
			wantErr:   true,
		},
		{
			name:      "response names another account",
			frame:     codexFrame(`"planType":"plus","primary":{"usedPercent":10},"secondary":null`),
			accountID: "acc_other",
			wantErr:   true,
		},
		{
			name:      "response names the expected account",
			frame:     codexFrame(`"planType":"plus","primary":{"usedPercent":10},"secondary":null`),
			accountID: "acc_123",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := newCodexFake(t, tc.frame)
			cfg := codexCheck("unix://" + fake.socketPath)
			cfg.AccountID = tc.accountID
			p, err := newCodexProvider(cfg, NewHTTPClient(), staticToken("tok"))
			if err != nil {
				t.Fatalf("newCodexProvider: %v", err)
			}
			obs, err := p.Observe(context.Background())
			if tc.wantErr {
				if !errors.Is(err, ErrInvalid) {
					t.Fatalf("Observe error = %v, want ErrInvalid", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Observe: %v", err)
			}
			if obs.RemainingPercent != 90 {
				t.Fatalf("RemainingPercent = %v, want 90", obs.RemainingPercent)
			}
		})
	}
}

// TestCodexUsedPercent pins that upstream allows a used percent above 100 —
// it yields no remaining allowance — while a negative or non-numeric one
// makes the reading unusable.
func TestCodexUsedPercent(t *testing.T) {
	cases := []struct {
		name    string
		frame   string
		want    float64
		wantErr bool
	}{
		{
			name:  "used percent above 100",
			frame: codexFrame(`"planType":"plus","primary":{"usedPercent":140},"secondary":null`),
			want:  0,
		},
		{
			name:    "used percent below zero",
			frame:   codexFrame(`"planType":"plus","primary":{"usedPercent":-1},"secondary":null`),
			wantErr: true,
		},
		{
			name:    "used percent not a number",
			frame:   codexFrame(`"planType":"plus","primary":{"usedPercent":"lots"},"secondary":null`),
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := newCodexFake(t, tc.frame)
			p := newCodexTestProvider(t, fake, staticToken("tok"))
			obs, err := p.Observe(context.Background())
			if tc.wantErr {
				if !errors.Is(err, ErrInvalid) {
					t.Fatalf("Observe error = %v, want ErrInvalid", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Observe: %v", err)
			}
			if obs.RemainingPercent != tc.want {
				t.Fatalf("RemainingPercent = %v, want %v", obs.RemainingPercent, tc.want)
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
			frame: `{"id":2,"result":{"accountId":"acc_123","ordinaryUsageAllowed":true}}`,
		},
		{
			name:  "null bucket map and no single bucket",
			frame: `{"id":2,"result":{"accountId":"acc_123","ordinaryUsageAllowed":true,"rateLimits":null,"rateLimitsByLimitId":null}}`,
		},
		{
			name:  "bucket without a window",
			frame: codexFrame(`"planType":"plus","primary":null,"secondary":null`),
		},
		{
			name:  "used percent below zero",
			frame: codexFrame(`"planType":"plus","primary":{"usedPercent":-1},"secondary":null`),
		},
		{
			name:  "used percent absent",
			frame: codexFrame(`"planType":"plus","primary":{"windowDurationMins":300},"secondary":null`),
		},
		{
			name:  "used percent null",
			frame: codexFrame(`"planType":"plus","primary":{"usedPercent":null},"secondary":null`),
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
			_, err := p.Observe(context.Background())
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("Observe error = %v, want ErrInvalid", err)
			}
		})
	}
}

func TestCodexStaleWindow(t *testing.T) {
	resets := time.Now().Add(-10 * time.Minute).Unix()
	fake := newCodexFake(t, codexFrame(fmt.Sprintf(`"planType":"plus","primary":{"usedPercent":10,"resetsAt":%d},"secondary":null`, resets)))
	p := newCodexTestProvider(t, fake, staticToken("tok"))
	_, err := p.Observe(context.Background())
	if !errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Observe error = %v, want ErrStaleObservation", err)
	}
}

// TestCodexFreshWindowResetsInFuture pins that a window which resets later is
// current capacity, not a stale observation.
func TestCodexFreshWindowResetsInFuture(t *testing.T) {
	resets := time.Now().Add(time.Hour).Unix()
	fake := newCodexFake(t, codexFrame(fmt.Sprintf(`"planType":"plus","primary":{"usedPercent":10,"resetsAt":%d},"secondary":null`, resets)))
	p := newCodexTestProvider(t, fake, staticToken("tok"))
	obs, err := p.Observe(context.Background())
	if err != nil {
		t.Fatalf("Observe: %v", err)
	}
	if obs.RemainingPercent != 90 {
		t.Fatalf("RemainingPercent = %v, want 90", obs.RemainingPercent)
	}
}

// TestCodexWindowResetInsideTolerance pins that a window which reset moments
// ago is still current capacity: the reset instant trails the live window by
// the app-server's own lag.
func TestCodexWindowResetInsideTolerance(t *testing.T) {
	resets := time.Now().Add(-30 * time.Second).Unix()
	fake := newCodexFake(t, codexFrame(fmt.Sprintf(`"planType":"plus","primary":{"usedPercent":10,"resetsAt":%d},"secondary":null`, resets)))
	p := newCodexTestProvider(t, fake, staticToken("tok"))
	obs, err := p.Observe(context.Background())
	if err != nil {
		t.Fatalf("Observe: %v", err)
	}
	if obs.RemainingPercent != 90 {
		t.Fatalf("RemainingPercent = %v, want 90", obs.RemainingPercent)
	}
}

// TestCodexStaleToleranceBoundary pins the one-minute tolerance exactly, on an
// injected clock: a reset up to a minute ago is current capacity, and a reset
// beyond it is stale, for both the quota window and the spend cap.
func TestCodexStaleToleranceBoundary(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		ago     time.Duration
		stale   bool
		capital bool
	}{
		{name: "window 59s ago", ago: 59 * time.Second},
		{name: "window exactly a minute ago", ago: time.Minute},
		{name: "window a minute and a second ago", ago: time.Minute + time.Second, stale: true},
		{name: "cap 59s ago", ago: 59 * time.Second, capital: true},
		{name: "cap exactly a minute ago", ago: time.Minute, capital: true},
		{name: "cap a minute and a second ago", ago: time.Minute + time.Second, stale: true, capital: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resets := fixed.Add(-tc.ago).Unix()
			bucket := `"planType":"plus","primary":{"usedPercent":10,"resetsAt":%d},"secondary":null`
			if tc.capital {
				bucket = `"planType":"plus","primary":{"usedPercent":10},"secondary":null,"individualLimit":{"limit":"1000","remainingPercent":50,"resetsAt":%d}`
			}
			fake := newCodexFake(t, codexFrame(fmt.Sprintf(bucket, resets)))
			p := newCodexTestProvider(t, fake, staticToken("tok"))
			p.now = func() time.Time { return fixed }
			obs, err := p.Observe(context.Background())
			if tc.stale {
				if !errors.Is(err, ErrStaleObservation) {
					t.Fatalf("Observe error = %v, want ErrStaleObservation", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Observe: %v", err)
			}
			want := 90.0
			if tc.capital {
				want = 50
			}
			if obs.RemainingPercent != want {
				t.Fatalf("RemainingPercent = %v, want %v", obs.RemainingPercent, want)
			}
		})
	}
}

func TestCodexRPCErrorIsProviderError(t *testing.T) {
	fake := newCodexFake(t, `{"id":2,"error":{"code":-32000,"message":"chatgpt authentication required"}}`)
	p := newCodexTestProvider(t, fake, staticToken("tok"))
	_, err := p.Observe(context.Background())
	if err == nil {
		t.Fatal("Observe error = nil, want provider error")
	}
	if errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Observe error = %v, want plain provider error", err)
	}
	if strings.Contains(err.Error(), "chatgpt authentication required") {
		t.Fatalf("error quoted the provider message body: %v", err)
	}
}

func TestCodexRejectedHandshakeIsProviderError(t *testing.T) {
	fake := newCodexFake(t, "")
	fake.rejectWith(http.StatusUnauthorized)
	p := newCodexTestProvider(t, fake, staticToken("sekrit-app-server-token"))
	_, err := p.Observe(context.Background())
	if err == nil {
		t.Fatal("Observe error = nil, want provider error")
	}
	if errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Observe error = %v, want plain provider error", err)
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
	if _, err := p.Observe(context.Background()); err != nil {
		t.Fatalf("Observe: %v", err)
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

// TestCodexInitializedNotificationCarriesNoParams pins the upstream wire
// shape: the initialized notification carries no params member, and no
// message carries a "jsonrpc" member because the app-server implements
// neither.
func TestCodexInitializedNotificationCarriesNoParams(t *testing.T) {
	fake := newCodexFake(t, codexHealthyFrame(t))
	p := newCodexTestProvider(t, fake, staticToken("tok"))
	if _, err := p.Observe(context.Background()); err != nil {
		t.Fatalf("Observe: %v", err)
	}
	frames := fake.sentFrames()
	if len(frames) != 3 {
		t.Fatalf("frames = %v, want initialize, initialized, and the rate-limits read", frames)
	}
	if want := `{"method":"initialized"}`; frames[1] != want {
		t.Fatalf("initialized frame = %q, want %q", frames[1], want)
	}
	for _, frame := range frames {
		if strings.Contains(frame, "jsonrpc") {
			t.Fatalf("frame %q carries a jsonrpc member: the app-server implements neither JSON-RPC 2.0 nor its member", frame)
		}
	}
}

// TestCodexInitializeResult pins the handshake check: the initialize result
// must be present and name the app-server's user agent, the one handshake
// field carrying its build version.
func TestCodexInitializeResult(t *testing.T) {
	cases := []struct {
		name        string
		frame       string
		wantErrText string
	}{
		{
			name:        "result without a user agent",
			frame:       `{"id":1,"result":{}}`,
			wantErrText: "no user agent",
		},
		{
			name:        "response without a result",
			frame:       `{"id":1}`,
			wantErrText: "no result",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := newCodexFake(t, codexHealthyFrame(t))
			fake.setInitializeResult(tc.frame)
			p := newCodexTestProvider(t, fake, nil)
			_, err := p.Observe(context.Background())
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("Observe error = %v, want ErrInvalid", err)
			}
			if !strings.Contains(err.Error(), tc.wantErrText) {
				t.Fatalf("Observe error = %v, want containing %q", err, tc.wantErrText)
			}
		})
	}
}

// TestCodexNoBearerAndNoOrigin pins that the provider presents no credential:
// the Unix socket file is the whole credential, so no Authorization header is
// sent even when a token lookup exists, and no Origin header either. Upstream
// documents Origin rejection for the experimental TCP listener; the Unix path
// needs no Origin, and the provider sends none.
func TestCodexNoBearerAndNoOrigin(t *testing.T) {
	fake := newCodexFake(t, codexHealthyFrame(t))
	p := newCodexTestProvider(t, fake, staticToken("app-server-capability-token"))
	if _, err := p.Observe(context.Background()); err != nil {
		t.Fatalf("Observe: %v", err)
	}
	_, auth, origin, _ := fake.seen()
	if auth != "" {
		t.Fatalf("Authorization = %q, want none: the provider presents no bearer", auth)
	}
	if origin != "" {
		t.Fatalf("Origin = %q, want none: the provider sends no Origin header", origin)
	}
}

// TestCodexRegistryMovesBlockedThenAvailable pins the seam end to end: an
// exhausted allowance blocks the identity, a healthy allowance releases it at
// the configured thresholds.
func TestCodexRegistryMovesBlockedThenAvailable(t *testing.T) {
	exhausted := codexFrameFor(`"accountId":"acc_123","ordinaryUsageAllowed":false`, `"planType":"plus","primary":{"usedPercent":100},"secondary":null`)
	healthy := codexFrame(`"planType":"plus","primary":{"usedPercent":20},"secondary":null`)
	fake := newCodexFake(t, exhausted)

	r, err := New([]CheckConfig{codexCheck("unix://" + fake.socketPath)}, Options{})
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

func TestNewCodexProviderRequiresAccountID(t *testing.T) {
	cfg := codexCheck("unix:///run/app-server/app-server.sock")
	cfg.AccountID = " \t"
	if _, err := newCodexProvider(cfg, NewHTTPClient(), nil); err == nil {
		t.Fatal("newCodexProvider without an account pin = nil error, want rejection")
	}
}

func TestNewCodexProviderRequiresSocketPath(t *testing.T) {
	if _, err := newCodexProvider(codexCheck(""), NewHTTPClient(), nil); err == nil {
		t.Fatal("newCodexProvider without baseURL = nil error, want rejection")
	}
	if _, err := newCodexProvider(codexCheck("ws://127.0.0.1:1"), NewHTTPClient(), nil); err == nil {
		t.Fatal("newCodexProvider with a non-unix baseURL = nil error, want rejection")
	}
	// The constructor reuses the check's full endpoint policy, so the shapes
	// ValidateCheck refuses are refused here too.
	long := "/run/" + strings.Repeat("a", maxUnixSocketPathLength)
	for _, baseURL := range []string{
		"unix://user@host/run/app-server.sock",
		"unix:///run/app-server.sock?token=1",
		"unix:///run/app-server.sock#frag",
		"unix://relative/path.sock",
		"unix://" + long,
	} {
		if _, err := newCodexProvider(codexCheck(baseURL), NewHTTPClient(), nil); err == nil {
			t.Fatalf("newCodexProvider with %q = nil error, want rejection", baseURL)
		}
	}
	// The socket file is the whole credential: construction needs no lookup.
	if _, err := newCodexProvider(codexCheck("unix:///run/app-server/app-server.sock"), NewHTTPClient(), nil); err != nil {
		t.Fatalf("newCodexProvider with nil lookup: %v", err)
	}
}

// TestCodexDialErrorQuotesNoURL pins that a transport failure quotes neither
// the scheme nor the socket path: the endpoint is operator routing state and
// must never reach provider error text.
func TestCodexDialErrorQuotesNoURL(t *testing.T) {
	p, err := newCodexProvider(codexCheck("unix:///nonexistent/secret-socket-path.sock"), NewHTTPClient(), nil)
	if err != nil {
		t.Fatalf("newCodexProvider: %v", err)
	}
	_, err = p.Observe(context.Background())
	if err == nil {
		t.Fatal("Observe error = nil, want transport error")
	}
	if strings.Contains(err.Error(), "secret-socket-path") || strings.Contains(err.Error(), "unix://") {
		t.Fatalf("transport error quoted the socket endpoint: %v", err)
	}
}
