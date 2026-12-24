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

// zaiSuccessFixture is the documented individual-plan quota envelope: a 5-hour
// prompt window at 10 percent used, a weekly prompt window at 40 percent used,
// and a monthly tool-call row that never gates admission.
const zaiSuccessFixture = `{
  "code":200,
  "success":true,
  "msg":"success",
  "data":{
    "level":"lite",
    "limits":[
      {"type":"TOKENS_LIMIT","unit":3,"number":5,"percentage":10,"nextResetTime":1778753640304},
      {"type":"TOKENS_LIMIT","unit":6,"number":1,"percentage":40,"nextResetTime":1781345721976},
      {"type":"TIME_LIMIT","unit":5,"number":1,"usage":100,"currentValue":0,"remaining":100,
       "percentage":0,"nextResetTime":1781345721976,"usageDetails":[{"modelCode":"search-prime","usage":0}]}
    ]
  }
}`

func zaiConfig(baseURL string) CheckConfig {
	cfg := testCheck("pool")
	cfg.ProviderName = ProviderZai
	cfg.ModelName = ""
	cfg.CredentialSecretName = "courier-zai"
	cfg.CredentialSecretKey = "token"
	cfg.BaseURL = baseURL
	return cfg
}

func TestZaiRemaining(t *testing.T) {
	cases := []struct {
		name        string
		status      int
		body        string
		want        float64
		wantErr     bool
		wantInvalid bool
	}{
		{
			name: "success reads the lower remaining percent",
			body: zaiSuccessFixture,
			want: 60,
		},
		{
			name: "V3 credit rows read the lower remaining percent",
			body: `{"code":200,"success":true,"data":{"level":"lite","limits":[
				{"type":"CREDIT_LIMIT","unit":3,"number":5,"usage":2000,"currentValue":400,"remaining":1600,"percentage":20,"nextResetTime":1786624439633},
				{"type":"CREDIT_LIMIT","unit":6,"number":1,"usage":10000,"currentValue":3000,"remaining":7000,"percentage":30,"nextResetTime":1787210351998}]}}`,
			want: 70,
		},
		{
			name: "the weekly window matches on its unit alone",
			body: `{"code":200,"success":true,"data":{"limits":[
				{"type":"TOKENS_LIMIT","unit":3,"number":5,"percentage":10},
				{"type":"TOKENS_LIMIT","unit":6,"number":2,"percentage":30}]}}`,
			want: 70,
		},
		{
			name: "the weekly window matches without a week count",
			body: `{"code":200,"success":true,"data":{"limits":[
				{"type":"TOKENS_LIMIT","unit":3,"number":5,"percentage":10},
				{"type":"TOKENS_LIMIT","unit":6,"percentage":30}]}}`,
			want: 70,
		},
		{
			name: "the five hour window below the weekly window wins",
			body: `{"code":200,"success":true,"data":{"limits":[
				{"type":"TOKENS_LIMIT","unit":3,"number":5,"percentage":70},
				{"type":"TOKENS_LIMIT","unit":6,"number":1,"percentage":10}]}}`,
			want: 30,
		},
		{
			name: "a depleted weekly window is not hidden by a fresh five hour window",
			body: `{"code":200,"success":true,"data":{"limits":[
				{"type":"TOKENS_LIMIT","unit":3,"number":5,"percentage":5},
				{"type":"TOKENS_LIMIT","unit":6,"number":1,"percentage":100}]}}`,
			want: 0,
		},
		{
			name: "the monthly tool call pool does not gate admission",
			body: `{"code":200,"success":true,"data":{"limits":[
				{"type":"TOKENS_LIMIT","unit":3,"number":5,"percentage":10},
				{"type":"TOKENS_LIMIT","unit":6,"number":1,"percentage":40},
				{"type":"TIME_LIMIT","unit":5,"number":1,"percentage":100}]}}`,
			want: 60,
		},
		{
			name:        "a tool limit entry of another shape fails closed",
			body:        `{"code":200,"success":true,"data":{"limits":[{"type":"TOKENS_LIMIT","unit":3,"number":5,"percentage":10},{"type":"TOKENS_LIMIT","unit":6,"number":1,"percentage":40},{"type":"TIME_LIMIT","unit":3,"number":5,"percentage":0}]}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "the weekly window is missing",
			body:        `{"code":200,"success":true,"data":{"limits":[{"type":"TOKENS_LIMIT","unit":3,"number":5,"percentage":10}]}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "the five hour window is missing",
			body:        `{"code":200,"success":true,"data":{"limits":[{"type":"TOKENS_LIMIT","unit":6,"number":1,"percentage":10}]}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "duplicate window",
			body:        `{"code":200,"success":true,"data":{"limits":[{"type":"TOKENS_LIMIT","unit":3,"number":5,"percentage":10},{"type":"TOKENS_LIMIT","unit":3,"number":5,"percentage":20}]}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "a duplicate window across limit types fails closed",
			body:        `{"code":200,"success":true,"data":{"limits":[{"type":"TOKENS_LIMIT","unit":6,"number":1,"percentage":10},{"type":"CREDIT_LIMIT","unit":6,"number":1,"percentage":20}]}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "used percentage above 100",
			body:        `{"code":200,"success":true,"data":{"limits":[{"type":"TOKENS_LIMIT","unit":3,"number":5,"percentage":101},{"type":"TOKENS_LIMIT","unit":6,"number":1,"percentage":10}]}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "used percentage below zero",
			body:        `{"code":200,"success":true,"data":{"limits":[{"type":"TOKENS_LIMIT","unit":3,"number":5,"percentage":-1},{"type":"TOKENS_LIMIT","unit":6,"number":1,"percentage":10}]}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "used percentage is missing",
			body:        `{"code":200,"success":true,"data":{"limits":[{"type":"TOKENS_LIMIT","unit":3,"number":5},{"type":"TOKENS_LIMIT","unit":6,"number":1,"percentage":10}]}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "unknown limit type",
			body:        `{"code":200,"success":true,"data":{"limits":[{"type":"REQUEST_LIMIT","unit":3,"number":5,"percentage":10},{"type":"TOKENS_LIMIT","unit":6,"number":1,"percentage":10}]}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "unrecognized prompt window",
			body:        `{"code":200,"success":true,"data":{"limits":[{"type":"TOKENS_LIMIT","unit":3,"number":4,"percentage":10},{"type":"TOKENS_LIMIT","unit":6,"number":1,"percentage":10}]}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:        "prompt window without a unit",
			body:        `{"code":200,"success":true,"data":{"limits":[{"type":"TOKENS_LIMIT","number":5,"percentage":10},{"type":"TOKENS_LIMIT","unit":6,"number":1,"percentage":10}]}}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:    "the business code is missing",
			body:    `{"success":true,"data":{"limits":[]}}`,
			wantErr: true,
		},
		{
			name:    "a business error rides http 200",
			body:    `{"code":500,"success":false,"msg":"no coding plan","data":null}`,
			wantErr: true,
		},
		{
			name:    "a failed success flag",
			body:    `{"code":200,"success":false,"data":{"limits":[]}}`,
			wantErr: true,
		},
		{
			name:        "the window list is missing",
			body:        `{"code":200,"success":true,"data":null}`,
			wantErr:     true,
			wantInvalid: true,
		},
		{
			name:    "malformed json",
			body:    `{"code":200,"data":`,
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
			p, err := newZaiProvider(zaiConfig(srv.URL), srv.Client(), staticToken("tok"))
			if err != nil {
				t.Fatalf("newZaiProvider: %v", err)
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

// TestZaiRemainingNeverReportsAPercentageOnFailure pins that every failing
// reading returns no percentage at all, so a caller can never mistake a
// failed observation for an exhausted or a full pool.
func TestZaiRemainingNeverReportsAPercentageOnFailure(t *testing.T) {
	for _, body := range []string{
		`{"code":500,"success":false,"data":null}`,
		`{"code":200,"success":true,"data":null}`,
		`{"code":200,"success":true,"data":{"limits":[{"type":"TOKENS_LIMIT","unit":3,"number":5,"percentage":10}]}}`,
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, body)
		}))
		p, err := newZaiProvider(zaiConfig(srv.URL), srv.Client(), staticToken("tok"))
		if err != nil {
			t.Fatalf("newZaiProvider: %v", err)
		}
		obs, err := p.Observe(context.Background())
		srv.Close()
		if err == nil {
			t.Fatalf("RemainingPercent = %v, want error", obs.RemainingPercent)
		}
		if obs.RemainingPercent != 0 {
			t.Fatalf("RemainingPercent = %v on a failed reading, want 0", obs.RemainingPercent)
		}
	}
}

func TestZaiOversizedBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"code":200,"data":{"level":"lite","limits":[{"type":"TOKENS_LIMIT","unit":3,"number":5,"percentage":10},{"type":"TOKENS_LIMIT","unit":6,"number":1,"percentage":10}],"filler":"%s"}}`, strings.Repeat("a", maxZaiResponseBytes))
	}))
	defer srv.Close()
	p, err := newZaiProvider(zaiConfig(srv.URL), srv.Client(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newZaiProvider: %v", err)
	}
	if _, err := p.Observe(context.Background()); err == nil || errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized body error = %v, want plain error", err)
	}
}

// TestZaiAuthorizationHeaderIsVerbatim pins that the Coding Plan key reaches
// the endpoint unchanged. The endpoint refuses a Bearer prefix, so the header
// carries the key alone.
func TestZaiAuthorizationHeaderIsVerbatim(t *testing.T) {
	var mu sync.Mutex
	tokens := []string{"zai-key-1", "zai-key-2"}
	var gotAuth []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAuth = append(gotAuth, r.Header.Get("authorization"))
		mu.Unlock()
		fmt.Fprint(w, zaiSuccessFixture)
	}))
	defer srv.Close()

	var tokenIndex int
	lookup := func(ctx context.Context, secretName, secretKey string) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		return tokens[tokenIndex], nil
	}
	p, err := newZaiProvider(zaiConfig(srv.URL), srv.Client(), lookup)
	if err != nil {
		t.Fatalf("newZaiProvider: %v", err)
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
	want := []string{"zai-key-1", "zai-key-2"}
	if gotAuth[0] != want[0] || gotAuth[1] != want[1] {
		t.Fatalf("authorization headers = %v, want %v", gotAuth, want)
	}
	for _, header := range gotAuth {
		if strings.HasPrefix(header, "Bearer ") {
			t.Fatalf("authorization header %q carries a Bearer prefix", header)
		}
	}
}

func TestZaiTokenFuncErrorNeverLeaksToken(t *testing.T) {
	secret := "sekrit-coding-plan-key"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("provider called the endpoint after a failed token lookup")
	}))
	defer srv.Close()
	lookup := func(ctx context.Context, secretName, secretKey string) (string, error) {
		return secret, errors.New("lookup failed")
	}
	p, err := newZaiProvider(zaiConfig(srv.URL), srv.Client(), lookup)
	if err != nil {
		t.Fatalf("newZaiProvider: %v", err)
	}
	_, err = p.Observe(context.Background())
	if err == nil {
		t.Fatal("Observe error = nil, want lookup error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaked token value: %v", err)
	}
}

func TestZaiRedirectRefused(t *testing.T) {
	var hit int
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit++
		fmt.Fprint(w, zaiSuccessFixture)
	}))
	defer target.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/leak?api-key=SENTINEL-key-value", http.StatusFound)
	}))
	defer srv.Close()
	p, err := newZaiProvider(zaiConfig(srv.URL), NewHTTPClient(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newZaiProvider: %v", err)
	}
	_, err = p.Observe(context.Background())
	if err == nil {
		t.Fatal("Observe error = nil, want redirect refusal")
	}
	if !errors.Is(err, errRedirectRefused) {
		t.Fatalf("Observe error = %v, want errRedirectRefused", err)
	}
	if err.Error() != errRedirectRefused.Error() {
		t.Fatalf("Observe error = %q, want the fixed refusal text %q", err, errRedirectRefused)
	}
	if strings.Contains(err.Error(), "SENTINEL") {
		t.Fatalf("redirect refusal echoed the Location target: %v", err)
	}
	if hit != 0 {
		t.Fatalf("redirect target was fetched %d times; the API key must never follow a redirect", hit)
	}
}

// TestZaiTransportErrorQuotesNoURL pins that a transport failure names the
// cause without repeating the request URL: an admin-set baseURL path can
// itself carry routing secrets. 127.0.0.1:9 (discard) refuses connections
// without hanging.
func TestZaiTransportErrorQuotesNoURL(t *testing.T) {
	cfg := zaiConfig("http://127.0.0.1:9/secret-proxy-path")
	p, err := newZaiProvider(cfg, NewHTTPClient(), staticToken("tok"))
	if err != nil {
		t.Fatalf("newZaiProvider: %v", err)
	}
	_, err = p.Observe(context.Background())
	if err == nil {
		t.Fatal("Observe error = nil, want transport error")
	}
	// The bare dial cause naming host:port is fine; the url.Error quote of
	// the full request URL is what must go.
	if strings.Contains(err.Error(), "secret-proxy-path") || strings.Contains(err.Error(), "http") {
		t.Fatalf("transport error quoted the request URL: %v", err)
	}
}

func TestNewZaiProviderRejectsModelName(t *testing.T) {
	cfg := zaiConfig("https://api.z.ai")
	cfg.ModelName = "glm-4.6"
	if _, err := newZaiProvider(cfg, NewHTTPClient(), staticToken("tok")); err == nil {
		t.Fatal("newZaiProvider(modelName) = nil error, want rejection")
	}
	cfg = zaiConfig("https://api.z.ai")
	if _, err := newZaiProvider(cfg, NewHTTPClient(), nil); err == nil {
		t.Fatal("newZaiProvider(no lookup) = nil error, want rejection")
	}
}

func TestZaiEndpointPathAndRegistryIntegration(t *testing.T) {
	var mu sync.Mutex
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath = r.URL.Path
		mu.Unlock()
		fmt.Fprint(w, zaiSuccessFixture)
	}))
	defer srv.Close()

	cfg := zaiConfig(srv.URL)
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
	if gotPath != zaiQuotaPath {
		t.Fatalf("request path = %q, want %q", gotPath, zaiQuotaPath)
	}
	p, ok := r.Posture("pool")
	if !ok || p.State != StateAvailable || p.RemainingPercent != 60 {
		t.Fatalf("posture = %+v ok=%v, want available/60", p, ok)
	}
}

// TestZaiDepletedWeeklyBlocksEndToEnd runs a depleted V3 weekly window
// through the full builtin pipeline and asserts the identity lands blocked.
func TestZaiDepletedWeeklyBlocksEndToEnd(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"code":200,"success":true,"data":{"limits":[
			{"type":"CREDIT_LIMIT","unit":3,"number":5,"percentage":5},
			{"type":"CREDIT_LIMIT","unit":6,"number":1,"percentage":100}]}}`)
	}))
	defer srv.Close()
	r, err := New([]CheckConfig{zaiConfig(srv.URL)}, Options{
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
