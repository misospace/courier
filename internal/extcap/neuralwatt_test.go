package extcap

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// neuralwattSuccessFixture is the documented account-wide quota document: a
// subscription with 10 of 20 included kWh left, an unblocked key allowance
// with 80 of 100 USD left, a high paid-credit balance, and a daily free
// energy bonus — the last two never gate admission.
const neuralwattSuccessFixture = `{
  "subscription": {"kwh_included": 20, "kwh_remaining": 10, "in_overage": false},
  "key": {"allowance": {"limit_usd": 100, "remaining_usd": 80, "blocked": false}},
  "balance": {"credits_remaining_usd": 42.5},
  "daily_free_energy": {"kwh_remaining": 5, "resets_in_seconds": 3600}
}`

func neuralwattConfig(baseURL string) CheckConfig {
	cfg := testCheck("pool")
	cfg.ProviderName = ProviderNeuralwatt
	cfg.ModelName = ""
	cfg.CredentialSecretName = "courier-neuralwatt"
	cfg.CredentialSecretKey = "token"
	cfg.BaseURL = baseURL
	return cfg
}

func TestNeuralwattRemaining(t *testing.T) {
	cases := []struct {
		name        string
		status      int
		body        string
		want        float64
		wantErr     bool
		wantInvalid bool
	}{
		{
			name: "success reads the subscription percent",
			body: neuralwattSuccessFixture,
			want: 50,
		},
		{
			name: "the lower key allowance percent wins",
			body: `{"subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":false},"key":{"allowance":{"limit_usd":100,"remaining_usd":25,"blocked":false}}}`,
			want: 25,
		},
		{
			name: "a higher key allowance percent does not raise the reading",
			body: `{"subscription":{"kwh_included":20,"kwh_remaining":2,"in_overage":false},"key":{"allowance":{"limit_usd":100,"remaining_usd":90,"blocked":false}}}`,
			want: 10,
		},
		{
			name: "in_overage reports no remaining allowance even with credits and energy left",
			body: `{"subscription":{"kwh_included":20,"kwh_remaining":10,"in_overage":true},"balance":{"credits_remaining_usd":99}}`,
			want: 0,
		},
		{
			name: "in_overage reports zero even when the energy fields are missing",
			body: `{"subscription":{"in_overage":true}}`,
			want: 0,
		},
		{
			name:        "a subscription-less account fails closed on high credits",
			body:        `{"subscription":null,"balance":{"credits_remaining_usd":99}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "missing kwh fields",
			body:        `{"subscription":{"kwh_included":20,"in_overage":false}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "null kwh_remaining",
			body:        `{"subscription":{"kwh_included":20,"kwh_remaining":null}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "kwh_included zero",
			body:        `{"subscription":{"kwh_included":0,"kwh_remaining":0}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "kwh_remaining above kwh_included",
			body:        `{"subscription":{"kwh_included":20,"kwh_remaining":21}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "negative kwh_remaining",
			body:        `{"subscription":{"kwh_included":20,"kwh_remaining":-1}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name: "a blocked key reports no remaining allowance",
			body: `{"subscription":{"kwh_included":20,"kwh_remaining":10},"key":{"allowance":{"limit_usd":100,"remaining_usd":80,"blocked":true}}}`,
			want: 0,
		},
		{
			name: "an exhausted key allowance reports no remaining allowance",
			body: `{"subscription":{"kwh_included":20,"kwh_remaining":10},"key":{"allowance":{"limit_usd":100,"remaining_usd":0,"blocked":false}}}`,
			want: 0,
		},
		{
			name: "a key without an allowance reads the subscription percent",
			body: `{"subscription":{"kwh_included":20,"kwh_remaining":10},"key":{"allowance":null}}`,
			want: 50,
		},
		{
			name: "a document without a key reads the subscription percent",
			body: `{"subscription":{"kwh_included":20,"kwh_remaining":10},"key":null}`,
			want: 50,
		},
		{
			name:        "key allowance missing remaining_usd",
			body:        `{"subscription":{"kwh_included":20,"kwh_remaining":10},"key":{"allowance":{"limit_usd":100}}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "key allowance missing limit_usd",
			body:        `{"subscription":{"kwh_included":20,"kwh_remaining":10},"key":{"allowance":{"remaining_usd":80}}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "key allowance limit zero",
			body:        `{"subscription":{"kwh_included":20,"kwh_remaining":10},"key":{"allowance":{"limit_usd":0,"remaining_usd":0}}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "key allowance remaining above limit",
			body:        `{"subscription":{"kwh_included":20,"kwh_remaining":10},"key":{"allowance":{"limit_usd":100,"remaining_usd":101}}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name: "daily free energy is never read",
			body: `{"subscription":{"kwh_included":20,"kwh_remaining":10},"daily_free_energy":{"kwh_remaining":999,"kwh_included":999}}`,
			want: 50,
		},
		{
			name:    "401 unauthorized",
			status:  http.StatusUnauthorized,
			body:    `{"error":"invalid api key"}`,
			wantErr: true,
		},
		{
			name:    "429 rate limited",
			status:  http.StatusTooManyRequests,
			body:    `slow down`,
			wantErr: true,
		},
		{
			name:    "500 server error",
			status:  http.StatusInternalServerError,
			body:    `oops`,
			wantErr: true,
		},
		{
			name:    "malformed json",
			body:    `{"subscription":`,
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.status != 0 {
					w.WriteHeader(tc.status)
				}
				fmt.Fprint(w, tc.body)
			}))
			defer srv.Close()
			p, err := newNeuralwattProvider(neuralwattConfig(srv.URL), srv.Client(), staticToken("tok"))
			if err != nil {
				t.Fatalf("newNeuralwattProvider: %v", err)
			}
			got, err := p.Remaining(context.Background())
			switch {
			case tc.wantErr && err == nil:
				t.Fatalf("Remaining = %v, want error", got)
			case !tc.wantErr && err != nil:
				t.Fatalf("Remaining: %v", err)
			case tc.wantErr:
				if errors.Is(err, ErrInvalid) != tc.wantInvalid {
					t.Fatalf("errors.Is(err, ErrInvalid) = %v, want %v (err %v)", errors.Is(err, ErrInvalid), tc.wantInvalid, err)
				}
			case got != tc.want:
				t.Fatalf("Remaining = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNeuralwattOversizedBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"filler":"%s","subscription":{"kwh_included":20,"kwh_remaining":10}}`, strings.Repeat("a", maxNeuralwattResponseBytes))
	}))
	defer srv.Close()
	p, err := newNeuralwattProvider(neuralwattConfig(srv.URL), srv.Client(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newNeuralwattProvider: %v", err)
	}
	if _, err := p.Remaining(context.Background()); err == nil || errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized body error = %v, want plain error", err)
	}
}

func TestNeuralwattAuthorizationHeaderAndRotation(t *testing.T) {
	var mu sync.Mutex
	tokens := []string{"tok-1", "tok-2"}
	var gotAuth, gotAccept []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAuth = append(gotAuth, r.Header.Get("Authorization"))
		gotAccept = append(gotAccept, r.Header.Get("Accept"))
		mu.Unlock()
		fmt.Fprint(w, neuralwattSuccessFixture)
	}))
	defer srv.Close()

	var tokenIndex int
	lookup := func(ctx context.Context, secretName, secretKey string) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		return tokens[tokenIndex], nil
	}
	p, err := newNeuralwattProvider(neuralwattConfig(srv.URL), srv.Client(), lookup)
	if err != nil {
		t.Fatalf("newNeuralwattProvider: %v", err)
	}
	for range 2 {
		if _, err := p.Remaining(context.Background()); err != nil {
			t.Fatalf("Remaining: %v", err)
		}
		mu.Lock()
		tokenIndex++
		mu.Unlock()
	}
	mu.Lock()
	defer mu.Unlock()
	if want := []string{"Bearer tok-1", "Bearer tok-2"}; gotAuth[0] != want[0] || gotAuth[1] != want[1] {
		t.Fatalf("Authorization headers = %v, want %v", gotAuth, want)
	}
	for _, accept := range gotAccept {
		if accept != "application/json" {
			t.Fatalf("Accept = %q, want application/json", accept)
		}
	}
}

func TestNeuralwattTokenFuncErrorNeverLeaksToken(t *testing.T) {
	secret := "sekrit-neuralwatt-key"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("provider called the endpoint after a failed token lookup")
	}))
	defer srv.Close()
	lookup := func(ctx context.Context, secretName, secretKey string) (string, error) {
		return secret, errors.New("lookup failed")
	}
	p, err := newNeuralwattProvider(neuralwattConfig(srv.URL), srv.Client(), lookup)
	if err != nil {
		t.Fatalf("newNeuralwattProvider: %v", err)
	}
	_, err = p.Remaining(context.Background())
	if err == nil {
		t.Fatal("Remaining error = nil, want lookup error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaked token value: %v", err)
	}
}

func TestNeuralwattRedirectRefused(t *testing.T) {
	var hit int
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit++
		fmt.Fprint(w, neuralwattSuccessFixture)
	}))
	defer target.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/leak?api-key=SENTINEL-key-value", http.StatusFound)
	}))
	defer srv.Close()
	p, err := newNeuralwattProvider(neuralwattConfig(srv.URL), NewHTTPClient(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newNeuralwattProvider: %v", err)
	}
	_, err = p.Remaining(context.Background())
	if err == nil {
		t.Fatal("Remaining error = nil, want redirect refusal")
	}
	if !errors.Is(err, errRedirectRefused) {
		t.Fatalf("Remaining error = %v, want errRedirectRefused", err)
	}
	if err.Error() != errRedirectRefused.Error() {
		t.Fatalf("Remaining error = %q, want the fixed refusal text %q", err, errRedirectRefused)
	}
	if strings.Contains(err.Error(), "SENTINEL") {
		t.Fatalf("redirect refusal echoed the Location target: %v", err)
	}
	if hit != 0 {
		t.Fatalf("redirect target was fetched %d times; the API key must never follow a redirect", hit)
	}
}

// TestNeuralwattTransportErrorQuotesNoURL pins that a transport failure names
// the cause without repeating the request URL: an admin-set baseURL path can
// itself carry routing secrets. 127.0.0.1:9 (discard) refuses connections
// without hanging.
func TestNeuralwattTransportErrorQuotesNoURL(t *testing.T) {
	cfg := neuralwattConfig("http://127.0.0.1:9/secret-proxy-path")
	p, err := newNeuralwattProvider(cfg, NewHTTPClient(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newNeuralwattProvider: %v", err)
	}
	_, err = p.Remaining(context.Background())
	if err == nil {
		t.Fatal("Remaining error = nil, want transport error")
	}
	// The bare dial cause naming host:port is fine; the url.Error quote of
	// the full request URL is what must go.
	if strings.Contains(err.Error(), "secret-proxy-path") || strings.Contains(err.Error(), "http") {
		t.Fatalf("transport error quoted the request URL: %v", err)
	}
}

func TestNewNeuralwattProviderRejectsModelName(t *testing.T) {
	cfg := neuralwattConfig("https://api.neuralwatt.com")
	cfg.ModelName = "nw-1"
	if _, err := newNeuralwattProvider(cfg, NewHTTPClient(), staticToken("tok")); err == nil {
		t.Fatal("newNeuralwattProvider(modelName) = nil error, want rejection")
	}
	cfg = neuralwattConfig("https://api.neuralwatt.com")
	if _, err := newNeuralwattProvider(cfg, NewHTTPClient(), nil); err == nil {
		t.Fatal("newNeuralwattProvider(no lookup) = nil error, want rejection")
	}
}

func TestNeuralwattEndpointPathAndRegistryIntegration(t *testing.T) {
	var mu sync.Mutex
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath = r.URL.Path
		mu.Unlock()
		// A reading above the default resume threshold, so the posture
		// lands available rather than in the hysteresis band.
		fmt.Fprint(w, `{"subscription":{"kwh_included":20,"kwh_remaining":12},"key":{"allowance":{"limit_usd":100,"remaining_usd":80}}}`)
	}))
	defer srv.Close()

	cfg := neuralwattConfig(srv.URL)
	r, err := New([]CheckConfig{cfg}, Options{
		HTTPClient:  srv.Client(),
		LookupToken: staticToken("tok"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if gotPath != neuralwattQuotaPath {
		t.Fatalf("request path = %q, want %q", gotPath, neuralwattQuotaPath)
	}
	p, ok := r.Posture("pool")
	if !ok || p.State != StateAvailable || p.RemainingPercent != 60 {
		t.Fatalf("posture = %+v ok=%v, want available/60", p, ok)
	}
}

// TestNeuralwattDepletedSubscriptionBlocksEndToEnd runs a depleted included
// energy over a high paid-credit balance through the full builtin pipeline and
// asserts the identity lands blocked: credits never stand in for the
// subscription.
func TestNeuralwattDepletedSubscriptionBlocksEndToEnd(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"subscription":{"kwh_included":20,"kwh_remaining":0,"in_overage":true},"balance":{"credits_remaining_usd":99}}`)
	}))
	defer srv.Close()
	r, err := New([]CheckConfig{neuralwattConfig(srv.URL)}, Options{
		HTTPClient:  srv.Client(),
		LookupToken: staticToken("tok"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	posture, ok := r.Posture("pool")
	if !ok || posture.State != StateBlocked || posture.Reason != ReasonBelowBlock || posture.RemainingPercent != 0 {
		t.Fatalf("posture = %+v ok=%v, want blocked/%s/0", posture, ok, ReasonBelowBlock)
	}
}

// TestNeuralwattRegistryThresholdsStaleAndRecovery drives the real adapter
// through the registry with an injected clock: an exhausted allowance blocks
// at or below blockAtPercent, a reading inside the hysteresis band keeps the
// blocked decision, only a reading at or above resumeAtPercent recovers the
// identity, and a reading older than maxAgeSeconds fails closed as stale
// until a fresh recovery reading arrives (#984).
func TestNeuralwattRegistryThresholdsStaleAndRecovery(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	remaining := 0.0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintf(w, `{"subscription":{"kwh_included":20,"kwh_remaining":%v,"in_overage":false}}`, remaining)
	}))
	defer srv.Close()
	setRemaining := func(v float64) {
		mu.Lock()
		defer mu.Unlock()
		remaining = v
	}

	clock := newFakeClock()
	cfg := neuralwattConfig(srv.URL)
	cfg.MaxAgeSeconds = 90
	r, err := New([]CheckConfig{cfg}, Options{
		Now:         clock.Now,
		HTTPClient:  srv.Client(),
		LookupToken: staticToken("tok"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	fetch := func() {
		t.Helper()
		if err := r.Fetch(ctx); err != nil {
			t.Fatalf("Fetch: %v", err)
		}
	}
	posture := func() Posture {
		t.Helper()
		p, ok := r.Posture("pool")
		if !ok {
			t.Fatal("Posture(pool) ok = false, want true")
		}
		return p
	}

	// Exhausted included energy blocks below the block threshold.
	setRemaining(0)
	fetch()
	if p := posture(); p.State != StateBlocked || p.Reason != ReasonBelowBlock || p.RemainingPercent != 0 {
		t.Fatalf("exhausted: posture = %+v, want blocked/%s/0", p, ReasonBelowBlock)
	}
	// A reading inside the hysteresis band keeps the blocked decision.
	setRemaining(11) // 55%: above blockAt 50, below resumeAt 60
	fetch()
	if p := posture(); p.State != StateBlocked || p.Reason != ReasonBelowResume {
		t.Fatalf("in-band: posture = %+v, want blocked/%s", p, ReasonBelowResume)
	}
	// Only a reading at or above the resume threshold recovers the identity.
	setRemaining(13) // 65%
	fetch()
	if p := posture(); p.State != StateAvailable {
		t.Fatalf("recovered: posture = %+v, want available", p)
	}
	// A reading exactly at the block threshold blocks.
	setRemaining(10) // 50% == default blockAtPercent
	fetch()
	if p := posture(); p.State != StateBlocked || p.Reason != ReasonBelowBlock {
		t.Fatalf("at block threshold: posture = %+v, want blocked/%s", p, ReasonBelowBlock)
	}
	// Past maxAgeSeconds without a fetch the identity fails closed as stale.
	clock.Advance(91 * time.Second)
	if p := posture(); p.State != StateUnknown || p.Reason != ReasonStale {
		t.Fatalf("stale: posture = %+v, want unknown/%s", p, ReasonStale)
	}
	// A fresh reading at or above the resume threshold recovers it.
	setRemaining(14) // 70%
	fetch()
	if p := posture(); p.State != StateAvailable {
		t.Fatalf("after stale: posture = %+v, want available", p)
	}
}
