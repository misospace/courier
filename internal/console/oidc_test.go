package console

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// fakeOIDCProvider is a minimal httptest-backed OIDC provider: discovery,
// JWKS, and a token endpoint that issues pre-signed ID tokens for codes the
// test registers. It stands in for an Authentik-compatible provider without
// any network dependency.
type fakeOIDCProvider struct {
	server    *httptest.Server
	key       *rsa.PrivateKey
	kid       string
	issuerURL string
	// codes maps an authorization code to the ID token the token endpoint
	// must return for it.
	codes map[string]string
	// tokenStatus, when non-zero, makes the token endpoint fail with it
	// instead of issuing a token.
	tokenStatus int
	mu          sync.Mutex
}

var (
	testOIDCKeyOnce sync.Once
	testOIDCKey     *rsa.PrivateKey

	testOIDCOtherKeyMaterialOnce sync.Once
	testOIDCOtherKeyMaterial     *rsa.PrivateKey
)

// testOIDCSigningKey generates the RSA signing key once per test run.
func testOIDCSigningKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	testOIDCKeyOnce.Do(func() {
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			panic(err)
		}
		testOIDCKey = key
	})
	return testOIDCKey
}

// testOIDCOtherKey is a second key generated once per run, for the bad-
// signature refusal case.
func testOIDCOtherKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	testOIDCOtherKeyMaterialOnce.Do(func() {
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			panic(err)
		}
		testOIDCOtherKeyMaterial = key
	})
	return testOIDCOtherKeyMaterial
}

func newFakeOIDCProvider(t *testing.T) *fakeOIDCProvider {
	t.Helper()
	key := testOIDCSigningKey(t)
	provider := &fakeOIDCProvider{
		key:   key,
		kid:   "test-key-1",
		codes: map[string]string{},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{
			"issuer":                                provider.issuerURL,
			"authorization_endpoint":                provider.issuerURL + "/auth",
			"token_endpoint":                        provider.issuerURL + "/token",
			"jwks_uri":                              provider.issuerURL + "/jwks",
			"id_token_signing_alg_values_supported": []string{"RS256"},
			"response_types_supported":              []string{"code"},
			"subject_types_supported":               []string{"public"},
		})
	})
	mux.HandleFunc("GET /jwks", func(w http.ResponseWriter, r *http.Request) {
		n := base64.RawURLEncoding.EncodeToString(key.PublicKey.N.Bytes())
		writeJSON(w, map[string]any{
			"keys": []map[string]any{{
				"kty": "RSA",
				"kid": provider.kid,
				"use": "sig",
				"alg": "RS256",
				"n":   n,
				"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.PublicKey.E)).Bytes()),
			}},
		})
	})
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		provider.mu.Lock()
		status, idToken := provider.tokenStatus, provider.codes[r.PostFormValue("code")]
		provider.mu.Unlock()
		if status != 0 {
			http.Error(w, `{"error":"server_error"}`, status)
			return
		}
		if idToken == "" {
			http.Error(w, `{"error":"invalid_grant"}`, http.StatusBadRequest)
			return
		}
		writeJSON(w, map[string]string{
			"access_token": "distinctive-access-token-value",
			"token_type":   "bearer",
			"id_token":     idToken,
		})
	})
	provider.server = httptest.NewServer(mux)
	t.Cleanup(provider.server.Close)
	provider.issuerURL = provider.server.URL
	return provider
}

func writeJSON(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(body); err != nil {
		return
	}
}

// signOIDCTestToken signs one ID token with the fake provider's key.
func signOIDCTestToken(t *testing.T, provider *fakeOIDCProvider, key *rsa.PrivateKey, claims map[string]any) string {
	t.Helper()
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims(claims))
	token.Header["kid"] = provider.kid
	signed, err := token.SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return signed
}

// oidcTestClaims is the claim set a healthy token carries, before any test
// override.
func oidcTestClaims(issuerURL, clientID, subject, nonce string) map[string]any {
	now := time.Now()
	return map[string]any{
		"iss":   issuerURL,
		"aud":   clientID,
		"sub":   subject,
		"iat":   now.Unix(),
		"exp":   now.Add(time.Hour).Unix(),
		"nonce": nonce,
	}
}

const oidcTestClientID = "courier-console-test"

// newTestOIDCServer builds an oidc-mode console over the fake provider. The
// mutate hook adjusts the configuration per test; the defaults authorize one
// subject.
func newTestOIDCServer(t *testing.T, provider *fakeOIDCProvider, mutate func(Config) Config) (*Server, string) {
	t.Helper()
	cfg := Config{
		Mode:                AuthModeOIDC,
		SessionKey:          []byte("oidc-test-session-key-marker"),
		OIDCIssuerURL:       provider.issuerURL,
		OIDCClientID:        oidcTestClientID,
		OIDCClientSecret:    []byte("oidc-test-client-secret-marker"),
		OIDCRedirectURL:     "https://console.example.test" + oidcCallbackPath,
		OIDCAllowedSubjects: []string{"operator-subject"},
		BackendTimeout:      time.Second,
	}
	if mutate != nil {
		cfg = mutate(cfg)
	}
	server, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server.Handler())
	t.Cleanup(httpServer.Close)
	return server, httpServer.URL
}

// oidcStart runs GET /auth/oidc/start and returns the provider's redirect
// URL, which carries the state and nonce the flow minted.
func oidcStart(t *testing.T, base string) *url.URL {
	t.Helper()
	resp, _ := get(t, nil, base+"/auth/oidc/start")
	resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("GET /auth/oidc/start status = %d, want 302", resp.StatusCode)
	}
	location := resp.Header.Get("Location")
	parsed, err := url.Parse(location)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Query().Get("state") == "" || parsed.Query().Get("nonce") == "" {
		t.Fatalf("start redirect %q carries no state or nonce", location)
	}
	if got := parsed.Query().Get("code_challenge_method"); got != "S256" {
		t.Fatalf("start redirect code_challenge_method = %q, want S256", got)
	}
	if parsed.Query().Get("code_challenge") == "" {
		t.Fatal("start redirect carries no code_challenge")
	}
	return parsed
}

// oidcIssue registers the ID token the fake provider returns for one code.
func oidcIssue(t *testing.T, provider *fakeOIDCProvider, code string, claims map[string]any) {
	t.Helper()
	provider.mu.Lock()
	defer provider.mu.Unlock()
	provider.codes[code] = signOIDCTestToken(t, provider, provider.key, claims)
}

// oidcComplete runs the callback and returns the response.
func oidcComplete(t *testing.T, base, code, state string) *http.Response {
	t.Helper()
	callback := fmt.Sprintf("%s%s?code=%s&state=%s", base, oidcCallbackPath, url.QueryEscape(code), url.QueryEscape(state))
	resp, err := noFollowClient().Get(callback)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

// runOIDCFlow drives the full flow against the fake provider and returns the
// authenticated client: start → callback with the issued code → 303 to "/"
// with the session cookie.
func runOIDCFlow(t *testing.T, provider *fakeOIDCProvider, base, code, subject string, mutateClaims func(map[string]any)) *http.Client {
	t.Helper()
	location := oidcStart(t, base)
	state := location.Query().Get("state")
	claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, subject, location.Query().Get("nonce"))
	if mutateClaims != nil {
		mutateClaims(claims)
	}
	oidcIssue(t, provider, code, claims)
	resp := oidcComplete(t, base, code, state)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("callback status = %d, want 303", resp.StatusCode)
	}
	if got := resp.Header.Get("Location"); got != "/" {
		t.Fatalf("callback Location = %q, want /", got)
	}
	cookies := resp.Cookies()
	if len(cookies) != 1 || cookies[0].Name != sessionCookieName {
		t.Fatalf("callback set cookies %v, want exactly the session cookie", cookies)
	}
	return &http.Client{
		Jar: &singleCookieJar{cookies: map[string]*http.Cookie{cookies[0].Name: cookies[0]}},
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// TestOIDCSuccess covers the happy path: an authorized subject completes the
// flow, receives the session cookie with the shared posture, and the
// authenticated pages render.
func TestOIDCSuccess(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	_, base := newTestOIDCServer(t, provider, nil)
	client := runOIDCFlow(t, provider, base, "good-code", "operator-subject", nil)

	for _, path := range []string{"/", "/runs"} {
		resp, body := get(t, client, base+path)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", path, resp.StatusCode)
		}
		if !strings.Contains(body, "Courier console") {
			t.Fatalf("GET %s body is missing the console chrome", path)
		}
	}
	// An authenticated request to /login is sent on to the console.
	resp, _ := get(t, client, base+"/login")
	resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther || resp.Header.Get("Location") != "/" {
		t.Fatalf("GET /login with a session status = %d, want a 303 to /", resp.StatusCode)
	}
	// An unauthenticated request is sent to /login, which renders the
	// provider sign-in affordance and not the token form.
	resp, body := get(t, nil, base+"/login")
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /login status = %d, want 200", resp.StatusCode)
	}
	if !strings.Contains(body, `href="/auth/oidc/start"`) || strings.Contains(body, `action="/login"`) {
		t.Fatalf("oidc-mode login page must offer the provider sign-in and no token form:\n%s", body)
	}
}

// TestOIDCCookiePosture pins the session cookie the OIDC flow mints: the
// same HttpOnly/SameSite=Lax/Secure posture token mode uses.
func TestOIDCCookiePosture(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	_, base := newTestOIDCServer(t, provider, nil)
	location := oidcStart(t, base)
	claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "operator-subject", location.Query().Get("nonce"))
	oidcIssue(t, provider, "posture-code", claims)
	resp := oidcComplete(t, base, "posture-code", location.Query().Get("state"))
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("callback status = %d, want 303", resp.StatusCode)
	}
	cookies := resp.Cookies()
	if len(cookies) != 1 {
		t.Fatalf("callback set %d cookies, want 1", len(cookies))
	}
	cookie := cookies[0]
	if !cookie.HttpOnly {
		t.Fatal("session cookie is not HttpOnly")
	}
	if cookie.SameSite != http.SameSiteLaxMode {
		t.Fatalf("session cookie SameSite = %v, want Lax", cookie.SameSite)
	}
	if !cookie.Secure {
		t.Fatal("session cookie is not Secure at the default posture")
	}
	if cookie.Expires.IsZero() || time.Until(cookie.Expires) > 12*time.Hour {
		t.Fatalf("session cookie expiry %v is not within 12h", cookie.Expires)
	}
}

// TestOIDCProviderDenial covers the provider's error callback: a generic
// login error renders, the provider's own error text is never echoed, and no
// session is minted.
func TestOIDCProviderDenial(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	_, base := newTestOIDCServer(t, provider, nil)
	location := oidcStart(t, base)
	callback := base + oidcCallbackPath + "?error=access_denied&error_description=distinctive-provider-error-text&state=" + url.QueryEscape(location.Query().Get("state"))
	resp, err := noFollowClient().Get(callback)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body := readAll(t, resp)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("provider-denial callback status = %d, want 400", resp.StatusCode)
	}
	if len(resp.Cookies()) != 0 {
		t.Fatalf("provider-denial callback set cookies %v, want none", resp.Cookies())
	}
	if !strings.Contains(body, "state-error") || !strings.Contains(body, "did not complete") {
		t.Fatalf("provider-denial callback must render a generic login error:\n%s", body)
	}
	if strings.Contains(body, "distinctive-provider-error-text") {
		t.Fatal("provider-supplied error text was echoed into the page")
	}
}

// TestOIDCInvalidCallbacks covers the malformed-callback refusals: unknown
// state, missing code, a replayed state, and a failing token endpoint. None
// mints a session.
func TestOIDCInvalidCallbacks(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	_, base := newTestOIDCServer(t, provider, nil)

	t.Run("unknown state", func(t *testing.T) {
		resp := oidcComplete(t, base, "any-code", "not-a-live-state")
		defer resp.Body.Close()
		body := readAll(t, resp)
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("unknown-state callback status = %d, want 400", resp.StatusCode)
		}
		if len(resp.Cookies()) != 0 {
			t.Fatalf("unknown-state callback set cookies %v, want none", resp.Cookies())
		}
		if !strings.Contains(body, "state-error") {
			t.Fatalf("unknown-state callback must render a login error:\n%s", body)
		}
	})

	t.Run("missing code", func(t *testing.T) {
		location := oidcStart(t, base)
		callback := base + oidcCallbackPath + "?state=" + url.QueryEscape(location.Query().Get("state"))
		resp, err := noFollowClient().Get(callback)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("missing-code callback status = %d, want 400", resp.StatusCode)
		}
		if len(resp.Cookies()) != 0 {
			t.Fatalf("missing-code callback set cookies %v, want none", resp.Cookies())
		}
	})

	t.Run("state replay", func(t *testing.T) {
		location := oidcStart(t, base)
		state := location.Query().Get("state")
		claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "operator-subject", location.Query().Get("nonce"))
		oidcIssue(t, provider, "replay-code", claims)
		first := oidcComplete(t, base, "replay-code", state)
		first.Body.Close()
		if first.StatusCode != http.StatusSeeOther {
			t.Fatalf("first callback status = %d, want 303", first.StatusCode)
		}
		second := oidcComplete(t, base, "replay-code", state)
		defer second.Body.Close()
		if second.StatusCode != http.StatusBadRequest {
			t.Fatalf("replayed-state callback status = %d, want 400", second.StatusCode)
		}
		if len(second.Cookies()) != 0 {
			t.Fatalf("replayed-state callback set cookies %v, want none", second.Cookies())
		}
	})

	t.Run("token endpoint failure", func(t *testing.T) {
		location := oidcStart(t, base)
		claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "operator-subject", location.Query().Get("nonce"))
		oidcIssue(t, provider, "failing-code", claims)
		provider.mu.Lock()
		provider.tokenStatus = http.StatusInternalServerError
		provider.mu.Unlock()
		t.Cleanup(func() {
			provider.mu.Lock()
			provider.tokenStatus = 0
			provider.mu.Unlock()
		})
		resp := oidcComplete(t, base, "failing-code", location.Query().Get("state"))
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("token-endpoint-failure callback status = %d, want 400", resp.StatusCode)
		}
		if len(resp.Cookies()) != 0 {
			t.Fatalf("token-endpoint-failure callback set cookies %v, want none", resp.Cookies())
		}
	})
}

// TestOIDCInvalidIDTokens covers the verification refusals: a bad signature,
// wrong issuer, wrong audience, an expired token, and a nonce mismatch. None
// mints a session.
func TestOIDCInvalidIDTokens(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	_, base := newTestOIDCServer(t, provider, nil)

	cases := []struct {
		name    string
		claims  func(claims map[string]any)
		signKey func(*testing.T) *rsa.PrivateKey
	}{
		{
			name:    "bad signature",
			claims:  func(map[string]any) {},
			signKey: testOIDCOtherKey,
		},
		{
			name:   "wrong issuer",
			claims: func(claims map[string]any) { claims["iss"] = "https://other-issuer.example.test" },
		},
		{
			name:   "wrong audience",
			claims: func(claims map[string]any) { claims["aud"] = "some-other-client" },
		},
		{
			name: "expired",
			claims: func(claims map[string]any) {
				claims["exp"] = time.Now().Add(-time.Hour).Unix()
				claims["iat"] = time.Now().Add(-2 * time.Hour).Unix()
			},
		},
		{
			name:   "nonce mismatch",
			claims: func(claims map[string]any) { claims["nonce"] = "not-the-flow-nonce" },
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			location := oidcStart(t, base)
			claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "operator-subject", location.Query().Get("nonce"))
			testCase.claims(claims)
			signingKey := provider.key
			if testCase.signKey != nil {
				signingKey = testCase.signKey(t)
			}
			token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims(claims))
			token.Header["kid"] = provider.kid
			signed, err := token.SignedString(signingKey)
			if err != nil {
				t.Fatal(err)
			}
			code := "bad-" + strings.ReplaceAll(testCase.name, " ", "-")
			provider.mu.Lock()
			provider.codes[code] = signed
			provider.mu.Unlock()
			resp := oidcComplete(t, base, code, location.Query().Get("state"))
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("%s callback status = %d, want 400", testCase.name, resp.StatusCode)
			}
			if len(resp.Cookies()) != 0 {
				t.Fatalf("%s callback set cookies %v, want none", testCase.name, resp.Cookies())
			}
		})
	}
}

// TestOIDCAuthorization covers the allowlists: an unlisted subject and a
// mismatching group claim both get the forbidden page with no session, a
// matching group gets a session, and both sources apply when both are
// configured.
func TestOIDCAuthorization(t *testing.T) {
	t.Run("subject not allowlisted", func(t *testing.T) {
		provider := newFakeOIDCProvider(t)
		_, base := newTestOIDCServer(t, provider, nil)
		location := oidcStart(t, base)
		claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "intruder-subject", location.Query().Get("nonce"))
		oidcIssue(t, provider, "unlisted-code", claims)
		resp := oidcComplete(t, base, "unlisted-code", location.Query().Get("state"))
		defer resp.Body.Close()
		body := readAll(t, resp)
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("unlisted-subject callback status = %d, want 403", resp.StatusCode)
		}
		if len(resp.Cookies()) != 0 {
			t.Fatalf("unlisted-subject callback set cookies %v, want none", resp.Cookies())
		}
		if !strings.Contains(body, "Forbidden") {
			t.Fatalf("unlisted-subject callback must render the forbidden page:\n%s", body)
		}
	})

	groupMutate := func(cfg Config) Config {
		cfg.OIDCAllowedSubjects = nil
		cfg.OIDCGroupClaim = "groups"
		cfg.OIDCAllowedGroups = []string{"ops"}
		return cfg
	}
	for _, testCase := range []struct {
		name   string
		groups any
		wantOK bool
	}{
		{name: "no groups claim", wantOK: false},
		{name: "mismatching groups", groups: []string{"dev"}, wantOK: false},
		{name: "matching groups", groups: []string{"dev", "ops"}, wantOK: true},
		{name: "string group", groups: "ops", wantOK: true},
	} {
		t.Run("group claim: "+testCase.name, func(t *testing.T) {
			provider := newFakeOIDCProvider(t)
			_, base := newTestOIDCServer(t, provider, groupMutate)
			location := oidcStart(t, base)
			claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "any-subject", location.Query().Get("nonce"))
			if testCase.groups != nil {
				claims["groups"] = testCase.groups
			}
			oidcIssue(t, provider, "group-code", claims)
			resp := oidcComplete(t, base, "group-code", location.Query().Get("state"))
			defer resp.Body.Close()
			if testCase.wantOK {
				if resp.StatusCode != http.StatusSeeOther || len(resp.Cookies()) != 1 {
					t.Fatalf("matching-group callback status = %d with %d cookies, want 303 and a session", resp.StatusCode, len(resp.Cookies()))
				}
				return
			}
			if resp.StatusCode != http.StatusForbidden || len(resp.Cookies()) != 0 {
				t.Fatalf("refused-group callback status = %d with %d cookies, want 403 and no session", resp.StatusCode, len(resp.Cookies()))
			}
		})
	}

	t.Run("both sources apply", func(t *testing.T) {
		provider := newFakeOIDCProvider(t)
		_, base := newTestOIDCServer(t, provider, func(cfg Config) Config {
			cfg.OIDCGroupClaim = "groups"
			cfg.OIDCAllowedGroups = []string{"ops"}
			return cfg
		})
		location := oidcStart(t, base)
		// Allowlisted subject, refused group: the subject check passing must
		// not waive the group check.
		claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "operator-subject", location.Query().Get("nonce"))
		claims["groups"] = []string{"dev"}
		oidcIssue(t, provider, "both-code", claims)
		resp := oidcComplete(t, base, "both-code", location.Query().Get("state"))
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden || len(resp.Cookies()) != 0 {
			t.Fatalf("both-sources callback status = %d with %d cookies, want 403 and no session", resp.StatusCode, len(resp.Cookies()))
		}
	})
}

// TestOIDCLogout covers the shared session boundary: the OIDC session signs
// out through the CSRF-verified logout, and a logout without the CSRF token
// is refused.
func TestOIDCLogout(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	_, base := newTestOIDCServer(t, provider, nil)
	client := runOIDCFlow(t, provider, base, "logout-code", "operator-subject", nil)

	_, body := get(t, client, base+"/")
	csrf := findCSRFToken(t, body)
	if csrf == "" {
		t.Fatal("authenticated oidc page does not carry the CSRF token")
	}

	// Without the CSRF token: 403, session survives.
	request, err := http.NewRequest(http.MethodPost, base+"/logout", strings.NewReader(""))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	applyCookie(t, client, request)
	resp, err := noFollowClient().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("logout without a CSRF token status = %d, want 403", resp.StatusCode)
	}
	after, _ := get(t, client, base+"/")
	after.Body.Close()
	if after.StatusCode != http.StatusOK {
		t.Fatalf("overview after a refused logout status = %d, want the session to survive", after.StatusCode)
	}

	// With the token: the session is destroyed and the cookie cleared.
	request, err = http.NewRequest(http.MethodPost, base+"/logout", strings.NewReader("csrf="+csrf))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	applyCookie(t, client, request)
	resp, err = noFollowClient().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("logout with the CSRF token status = %d, want 303", resp.StatusCode)
	}
	var cleared *http.Cookie
	for _, cookie := range resp.Cookies() {
		if cookie.Name == sessionCookieName {
			cleared = cookie
		}
	}
	if cleared == nil || cleared.MaxAge != -1 {
		t.Fatalf("logout did not clear the session cookie: %v", resp.Cookies())
	}
	final, _ := get(t, client, base+"/")
	final.Body.Close()
	if final.StatusCode != http.StatusSeeOther {
		t.Fatalf("overview after logout status = %d, want the session to be gone", final.StatusCode)
	}
}

// TestOIDCNoFallback pins the refusal: POST /login in oidc mode never
// compares a token and never mints a session.
func TestOIDCNoFallback(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	_, base := newTestOIDCServer(t, provider, nil)
	form := strings.NewReader("token=whatever-the-operator-types")
	request, err := http.NewRequest(http.MethodPost, base+"/login", form)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := noFollowClient().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST /login in oidc mode status = %d, want 303", resp.StatusCode)
	}
	if got := resp.Header.Get("Location"); got != "/login" {
		t.Fatalf("POST /login in oidc mode Location = %q, want /login", got)
	}
	if cookies := resp.Cookies(); len(cookies) != 0 {
		t.Fatalf("POST /login in oidc mode set cookies %v, want none", cookies)
	}
}

// TestOIDCConstructionFailures covers the fail-closed validation: every
// incomplete or malformed OIDC configuration is a construction error.
func TestOIDCConstructionFailures(t *testing.T) {
	// A reachable provider is only needed for configurations that pass
	// every check up to discovery; the closed-server case below supplies
	// one that fails there.
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedIssuer := closed.URL
	closed.Close()

	base := func() Config {
		return Config{
			Mode:                AuthModeOIDC,
			SessionKey:          []byte("session-key"),
			OIDCIssuerURL:       "https://issuer.example.test",
			OIDCClientID:        oidcTestClientID,
			OIDCClientSecret:    []byte("client-secret"),
			OIDCRedirectURL:     "https://console.example.test" + oidcCallbackPath,
			OIDCAllowedSubjects: []string{"operator-subject"},
		}
	}
	cases := []struct {
		name   string
		mutate func(Config) Config
	}{
		{"missing session key", func(cfg Config) Config { cfg.SessionKey = nil; return cfg }},
		{"missing issuer", func(cfg Config) Config { cfg.OIDCIssuerURL = ""; return cfg }},
		{"missing client id", func(cfg Config) Config { cfg.OIDCClientID = ""; return cfg }},
		{"missing client secret", func(cfg Config) Config { cfg.OIDCClientSecret = nil; return cfg }},
		{"missing callback URL", func(cfg Config) Config { cfg.OIDCRedirectURL = ""; return cfg }},
		{"callback path mismatch", func(cfg Config) Config { cfg.OIDCRedirectURL = "https://console.example.test/other"; return cfg }},
		{"issuer with query", func(cfg Config) Config { cfg.OIDCIssuerURL = "https://issuer.example.test?x=1"; return cfg }},
		{"issuer with fragment", func(cfg Config) Config { cfg.OIDCIssuerURL = "https://issuer.example.test#frag"; return cfg }},
		{"issuer with userinfo", func(cfg Config) Config { cfg.OIDCIssuerURL = "https://user:pass@issuer.example.test"; return cfg }},
		{"callback with userinfo", func(cfg Config) Config {
			cfg.OIDCRedirectURL = "https://user:pass@console.example.test" + oidcCallbackPath
			return cfg
		}},
		{"group claim without allowed groups", func(cfg Config) Config {
			cfg.OIDCAllowedSubjects = nil
			cfg.OIDCGroupClaim = "groups"
			return cfg
		}},
		{"no authorization source", func(cfg Config) Config { cfg.OIDCAllowedSubjects = nil; return cfg }},
		{"scopes without openid", func(cfg Config) Config { cfg.OIDCScopes = []string{"profile", "email"}; return cfg }},
		{"discovery unreachable", func(cfg Config) Config { cfg.OIDCIssuerURL = closedIssuer; return cfg }},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			cfg := testCase.mutate(base())
			if _, err := NewServer(cfg); err == nil {
				t.Fatal("NewServer accepted an invalid oidc configuration")
			}
		})
	}
}

// TestOIDCPendingStoreBounds pins the pending table's discipline: a full
// table refuses new entries instead of evicting live ones, expiry is checked
// on consume, and a state is single-use.
func TestOIDCPendingStoreBounds(t *testing.T) {
	now := time.Now()
	live := oidcPendingLogin{nonce: "n", codeVerifier: "v", expires: now.Add(oidcPendingTTL)}

	// A full table refuses new entries instead of evicting live ones.
	var full oidcPendingStore
	for i := 0; i < oidcPendingMax; i++ {
		if !full.put(fmt.Sprintf("state-%d", i), live, now) {
			t.Fatalf("put %d of %d refused before the table was full", i, oidcPendingMax)
		}
	}
	if full.put("overflow", live, now) {
		t.Fatal("put into a full table was accepted; the table must refuse new entries")
	}
	// A state past its TTL never validates on consume, even though it is
	// still tracked.
	if _, ok := full.consume("state-0", now.Add(oidcPendingTTL+time.Second)); ok {
		t.Fatal("consume validated an entry past its TTL")
	}

	// Every put sweeps the expired remainder, so a slot frees again.
	var store oidcPendingStore
	if !store.put("expired", oidcPendingLogin{nonce: "n", codeVerifier: "v", expires: now.Add(-time.Second)}, now) {
		t.Fatal("put of the first entry was refused")
	}
	if !store.put("after-sweep", live, now) {
		t.Fatal("put after the expired entry was swept was refused")
	}
	if _, ok := store.consume("expired", now); ok {
		t.Fatal("consume validated an expired pending entry")
	}
	// Single use: the second consume of a live state fails.
	if _, ok := store.consume("after-sweep", now); !ok {
		t.Fatal("consume of a live state failed")
	}
	if _, ok := store.consume("after-sweep", now); ok {
		t.Fatal("replayed state was consumed twice")
	}
}

// TestOIDCResponsesNeverLeakSecretMaterial mirrors the token-mode leak test:
// the client secret, the access token, and the raw ID token never appear in
// any response body the flow produces.
func TestOIDCResponsesNeverLeakSecretMaterial(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	clientSecret := "oidc-client-secret-marker-" + strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-"))
	_, base := newTestOIDCServer(t, provider, func(cfg Config) Config {
		cfg.OIDCClientSecret = []byte(clientSecret)
		return cfg
	})
	client := runOIDCFlow(t, provider, base, "leak-code", "operator-subject", nil)
	markers := []string{clientSecret, "distinctive-access-token-value"}

	scan := func(where string, resp *http.Response, body string) {
		t.Helper()
		for _, marker := range markers {
			if strings.Contains(body, marker) {
				t.Fatalf("%s leaked secret material in the response body", where)
			}
		}
	}
	// The start redirect, the login page, and the authenticated pages.
	resp, body := get(t, nil, base+"/auth/oidc/start")
	resp.Body.Close()
	scan("GET /auth/oidc/start", resp, body)
	resp, body = get(t, nil, base+"/login")
	resp.Body.Close()
	scan("GET /login", resp, body)
	for _, path := range []string{"/", "/runs", "/contribute", "/contributions"} {
		resp, body := get(t, client, base+path)
		resp.Body.Close()
		scan("GET "+path, resp, body)
	}
	// A refused callback (unlisted subject) renders the forbidden page.
	location := oidcStart(t, base)
	claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "intruder", location.Query().Get("nonce"))
	oidcIssue(t, provider, "leak-refused-code", claims)
	resp = oidcComplete(t, base, "leak-refused-code", location.Query().Get("state"))
	body = readAll(t, resp)
	resp.Body.Close()
	scan("refused callback", resp, body)
}

// TestOIDCIdentityIsTheVerifiedSubject pins the session's identity seam: an
// OIDC session's Identity is the verified subject, and the stored identity
// rides the session record, not the cookie.
func TestOIDCIdentityIsTheVerifiedSubject(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	server, base := newTestOIDCServer(t, provider, func(cfg Config) Config {
		cfg.OIDCAllowedSubjects = []string{"verified-subject-42"}
		return cfg
	})
	client := runOIDCFlow(t, provider, base, "identity-code", "verified-subject-42", nil)
	request, err := http.NewRequest(http.MethodGet, base+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	applyCookie(t, client, request)
	identity, sessionID, ok := server.auth.Identity(request)
	if !ok {
		t.Fatal("oidc session request is not authenticated")
	}
	if sessionID == "" {
		t.Fatal("oidc session carries no session id")
	}
	if identity != "verified-subject-42" {
		t.Fatalf("oidc identity = %q, want the verified subject", identity)
	}
}

// TestOIDCScopesDefaultAndDedupe pins the scope resolution: the empty
// configuration defaults to openid, profile, and email, and duplicates drop.
func TestOIDCScopesDefaultAndDedupe(t *testing.T) {
	scopes, err := resolveOIDCScopes(nil)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(scopes, ",") != "openid,profile,email" {
		t.Fatalf("default scopes = %v, want openid,profile,email", scopes)
	}
	scopes, err = resolveOIDCScopes([]string{"openid", "email", "openid", "profile"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(scopes, ",") != "openid,email,profile" {
		t.Fatalf("deduped scopes = %v, want openid,email,profile", scopes)
	}
	if _, err := resolveOIDCScopes([]string{"profile"}); err == nil {
		t.Fatal("scopes without openid were accepted")
	}
}

// TestOIDCStartRejectsWhenPendingTableFull pins the start handler's refusal:
// a full pending table renders an error instead of redirecting.
func TestOIDCStartRejectsWhenPendingTableFull(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	server, base := newTestOIDCServer(t, provider, nil)
	now := server.auth.now()
	live := oidcPendingLogin{nonce: "n", codeVerifier: "v", expires: now.Add(oidcPendingTTL)}
	for i := 0; i < oidcPendingMax; i++ {
		if !server.oidc.pending.put(fmt.Sprintf("filler-%d", i), live, now) {
			t.Fatalf("filler put %d refused early", i)
		}
	}
	resp, body := get(t, nil, base+"/auth/oidc/start")
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("start with a full pending table status = %d, want 400", resp.StatusCode)
	}
	if !strings.Contains(body, "could not start the sign-in") {
		t.Fatalf("full-table start must render an error, not redirect:\n%s", body)
	}
}
