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
)

const successFixture = `{
  "model_remains": [
    {"start_time":1781834400000,"end_time":1781852400000,"remains_time":16640796,
     "current_interval_total_count":0,"current_interval_usage_count":0,
     "model_name":"general","current_weekly_total_count":0,"current_weekly_usage_count":0,
     "weekly_start_time":1781452800000,"weekly_end_time":1782057600000,
     "weekly_remains_time":221840796,"current_interval_status":1,
     "current_interval_remaining_percent":98,"current_weekly_status":1,
     "current_weekly_remaining_percent":67,"weekly_boost_permille":1500},
    {"model_name":"video","current_interval_remaining_percent":100,
     "current_weekly_remaining_percent":100,"current_interval_status":1,"current_weekly_status":1}
  ],
  "base_resp":{"status_code":0,"status_msg":"success"}
}`

func minimaxConfig(baseURL string) CheckConfig {
	cfg := testCheck("pool")
	cfg.BaseURL = baseURL
	return cfg
}

func TestMiniMaxRemaining(t *testing.T) {
	cases := []struct {
		name        string
		status      int
		body        string
		want        float64
		wantErr     bool
		wantInvalid bool
	}{
		{
			name: "success picks configured model and min of percents",
			body: successFixture,
			want: 67,
		},
		{
			name: "interval below weekly wins",
			body: `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":30,"current_weekly_remaining_percent":67}],"base_resp":{"status_code":0}}`,
			want: 30,
		},
		{
			name: "issue fixture: general 20 interval over 100 weekly with video unrelated",
			body: `{"model_remains":[
				{"model_name":"general","current_interval_total_count":0,"current_interval_usage_count":0,"current_interval_remaining_percent":20,"current_weekly_total_count":0,"current_weekly_usage_count":0,"current_weekly_remaining_percent":100},
				{"model_name":"video","current_interval_remaining_percent":100,"current_weekly_remaining_percent":100}
			],"base_resp":{"status_code":0}}`,
			want: 20,
		},
		{
			name:        "missing configured model",
			body:        `{"model_remains":[{"model_name":"video","current_interval_remaining_percent":100,"current_weekly_remaining_percent":100}],"base_resp":{"status_code":0}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "duplicate configured model",
			body:        `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":10,"current_weekly_remaining_percent":10},{"model_name":"general","current_interval_remaining_percent":20,"current_weekly_remaining_percent":20}],"base_resp":{"status_code":0}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "missing interval percent",
			body:        `{"model_remains":[{"model_name":"general","current_weekly_remaining_percent":10}],"base_resp":{"status_code":0}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "missing weekly percent",
			body:        `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":10}],"base_resp":{"status_code":0}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "interval percent above 100",
			body:        `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":101,"current_weekly_remaining_percent":10}],"base_resp":{"status_code":0}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "weekly percent negative",
			body:        `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":10,"current_weekly_remaining_percent":-1}],"base_resp":{"status_code":0}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:    "missing base_resp",
			body:    `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":10,"current_weekly_remaining_percent":10}]}`,
			wantErr: true,
		},
		{
			name:    "business error rides http 200",
			body:    `{"model_remains":[],"base_resp":{"status_code":1004,"status_msg":"invalid api key"}}`,
			wantErr: true,
		},
		{
			name:    "malformed json",
			body:    `{"model_remains":`,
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
			p, err := newMiniMaxProvider(minimaxConfig(srv.URL), srv.Client(), staticToken("tok"))
			if err != nil {
				t.Fatalf("newMiniMaxProvider: %v", err)
			}
			obs, err := p.Observe(context.Background())
			switch {
			case tc.wantErr && err == nil:
				t.Fatalf("RemainingPercent = %v, want error", obs.RemainingPercent)
			case !tc.wantErr && err != nil:
				t.Fatalf("Observe: %v", err)
			case tc.wantErr:
				if errors.Is(err, ErrInvalid) != tc.wantInvalid {
					t.Fatalf("errors.Is(err, ErrInvalid) = %v, want %v (err %v)", errors.Is(err, ErrInvalid), tc.wantInvalid, err)
				}
			case obs.RemainingPercent != tc.want:
				t.Fatalf("RemainingPercent = %v, want %v", obs.RemainingPercent, tc.want)
			}
		})
	}
}

func staticToken(token string) TokenFunc {
	return func(ctx context.Context, secretName, secretKey string) (string, error) {
		return token, nil
	}
}

func TestMiniMaxOversizedBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"filler":"%s","model_remains":[{"model_name":"general","current_interval_remaining_percent":50,"current_weekly_remaining_percent":50}],"base_resp":{"status_code":0}}`, strings.Repeat("a", maxMiniMaxResponseBytes))
	}))
	defer srv.Close()
	p, err := newMiniMaxProvider(minimaxConfig(srv.URL), srv.Client(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newMiniMaxProvider: %v", err)
	}
	if _, err := p.Observe(context.Background()); err == nil || errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized body error = %v, want plain error", err)
	}
}

func TestMiniMaxAuthorizationHeaderAndRotation(t *testing.T) {
	var mu sync.Mutex
	tokens := []string{"tok-1", "tok-2"}
	var gotAuth, gotAccept []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAuth = append(gotAuth, r.Header.Get("Authorization"))
		gotAccept = append(gotAccept, r.Header.Get("Accept"))
		mu.Unlock()
		fmt.Fprint(w, successFixture)
	}))
	defer srv.Close()

	var tokenIndex int
	lookup := func(ctx context.Context, secretName, secretKey string) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		return tokens[tokenIndex], nil
	}
	p, err := newMiniMaxProvider(minimaxConfig(srv.URL), srv.Client(), lookup)
	if err != nil {
		t.Fatalf("newMiniMaxProvider: %v", err)
	}
	for range 2 {
		if _, err := p.Observe(context.Background()); err != nil {
			t.Fatalf("Observe: %v", err)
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

func TestMiniMaxTokenFuncErrorNeverLeaksToken(t *testing.T) {
	secret := "sekrit-subscription-token"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("provider called the endpoint after a failed token lookup")
	}))
	defer srv.Close()
	lookup := func(ctx context.Context, secretName, secretKey string) (string, error) {
		return secret, errors.New("lookup failed")
	}
	p, err := newMiniMaxProvider(minimaxConfig(srv.URL), srv.Client(), lookup)
	if err != nil {
		t.Fatalf("newMiniMaxProvider: %v", err)
	}
	_, err = p.Observe(context.Background())
	if err == nil {
		t.Fatal("Observe error = nil, want lookup error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaked token value: %v", err)
	}
}

func TestMiniMaxRedirectRefused(t *testing.T) {
	var hit int
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit++
		fmt.Fprint(w, successFixture)
	}))
	defer target.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/leak?subscription-token=SENTINEL-bearer-value", http.StatusFound)
	}))
	defer srv.Close()
	p, err := newMiniMaxProvider(minimaxConfig(srv.URL), NewHTTPClient(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newMiniMaxProvider: %v", err)
	}
	_, err = p.Observe(context.Background())
	if err == nil {
		t.Fatal("Observe error = nil, want redirect refusal")
	}
	if !errors.Is(err, errRedirectRefused) {
		t.Fatalf("Observe error = %v, want errRedirectRefused", err)
	}
	if strings.Contains(err.Error(), "SENTINEL") {
		t.Fatalf("redirect refusal echoed the Location target: %v", err)
	}
	if hit != 0 {
		t.Fatalf("redirect target was fetched %d times; the bearer must never follow a redirect", hit)
	}
}

// TestVideoModelRejectedAgainstRealFixture runs the issue's fixture (general
// at 20%, video at 100%) through ParseChecks and New with a video-model check
// and pins that the check is refused before any fetch: a video row must never
// release the coding gate (#981).
func TestVideoModelRejectedAgainstRealFixture(t *testing.T) {
	var hit int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit++
		fmt.Fprint(w, `{"model_remains":[
			{"model_name":"general","current_interval_total_count":0,"current_interval_usage_count":0,"current_interval_remaining_percent":20,"current_weekly_total_count":0,"current_weekly_usage_count":0,"current_weekly_remaining_percent":100},
			{"model_name":"video","current_interval_total_count":0,"current_interval_usage_count":0,"current_interval_remaining_percent":100,"current_weekly_total_count":0,"current_weekly_usage_count":0,"current_weekly_remaining_percent":100}
		],"base_resp":{"status_code":0,"status_msg":"success"}}`)
	}))
	defer srv.Close()
	doc := fmt.Sprintf(`checks:
  - capacityID: minimax-pool
    provider: minimax
    modelName: video
    baseURL: %s
    credentialSecretName: courier-minimax
    credentialSecretKey: token
`, srv.URL)
	if _, err := ParseChecks([]byte(doc)); err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Fatalf("ParseChecks error = %v, want video not supported", err)
	}
	cfg := testCheck("pool")
	cfg.ModelName = "video"
	cfg.BaseURL = srv.URL
	if _, err := New([]CheckConfig{cfg}, Options{
		HTTPClient:  srv.Client(),
		LookupToken: staticToken("tok"),
	}); err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Fatalf("New error = %v, want video not supported", err)
	}
	if hit != 0 {
		t.Fatalf("video check fetched the endpoint %d times; validation must reject before fetch", hit)
	}
}

// TestMiniMaxTransportErrorQuotesNoURL pins that a transport failure names
// the cause without repeating the request URL: an admin-set baseURL path may
// itself carry routing secrets. 127.0.0.1:9 (discard) refuses connections
// without hanging.
func TestMiniMaxTransportErrorQuotesNoURL(t *testing.T) {
	cfg := testCheck("pool")
	cfg.BaseURL = "http://127.0.0.1:9/secret-proxy-path"
	p, err := newMiniMaxProvider(cfg, NewHTTPClient(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newMiniMaxProvider: %v", err)
	}
	_, err = p.Observe(context.Background())
	if err == nil {
		t.Fatal("Observe error = nil, want transport error")
	}
	// The bare dial cause naming host:port is fine; the url.Error quote of
	// the full request URL — scheme and path included — is what must go.
	if strings.Contains(err.Error(), "secret-proxy-path") || strings.Contains(err.Error(), "http") {
		t.Fatalf("transport error quoted the request URL: %v", err)
	}
}

func TestNewMiniMaxProviderPinsGeneralModel(t *testing.T) {
	cfg := testCheck("pool")
	cfg.ModelName = ""
	p, err := newMiniMaxProvider(cfg, NewHTTPClient(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newMiniMaxProvider: %v", err)
	}
	if p.cfg.ModelName != "general" {
		t.Fatalf("ModelName = %q, want general", p.cfg.ModelName)
	}
	cfg.ModelName = "video"
	if _, err := newMiniMaxProvider(cfg, NewHTTPClient(), staticToken("tok")); err == nil {
		t.Fatal("newMiniMaxProvider(video) = nil error, want rejection")
	}
}

func TestMiniMaxEndpointPathAndRegistryIntegration(t *testing.T) {
	var mu sync.Mutex
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath = r.URL.Path
		mu.Unlock()
		fmt.Fprint(w, successFixture)
	}))
	defer srv.Close()

	cfg := minimaxConfig(srv.URL)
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
	if gotPath != miniMaxRemainsPath {
		t.Fatalf("request path = %q, want %q", gotPath, miniMaxRemainsPath)
	}
	p, ok := r.Posture("pool")
	if !ok || p.State != StateAvailable || p.RemainingPercent != 67 {
		t.Fatalf("posture = %+v ok=%v, want available/67", p, ok)
	}
}

// TestIssueFixtureBlocksEndToEnd runs the issue's exact fixture — general at
// 20% interval over 100% weekly, video at 100%, all total/usage counts zero —
// through the full builtin pipeline and asserts the identity lands blocked.
func TestIssueFixtureBlocksEndToEnd(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"model_remains":[
			{"model_name":"general","current_interval_total_count":0,"current_interval_usage_count":0,"current_interval_remaining_percent":20,"current_weekly_total_count":0,"current_weekly_usage_count":0,"current_weekly_remaining_percent":100},
			{"model_name":"video","current_interval_total_count":0,"current_interval_usage_count":0,"current_interval_remaining_percent":100,"current_weekly_total_count":0,"current_weekly_usage_count":0,"current_weekly_remaining_percent":100}
		],"base_resp":{"status_code":0,"status_msg":"success"}}`)
	}))
	defer srv.Close()
	r, err := New([]CheckConfig{minimaxConfig(srv.URL)}, Options{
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
	if !ok || posture.State != StateBlocked || posture.Reason != ReasonBelowBlock || posture.RemainingPercent != 20 {
		t.Fatalf("posture = %+v ok=%v, want blocked/%s/20", posture, ok, ReasonBelowBlock)
	}
}
