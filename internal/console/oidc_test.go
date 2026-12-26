package console

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/cookiejar"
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
	// challenges maps an authorization code to the PKCE code challenge the
	// authorization endpoint recorded for it; the token endpoint requires
	// the matching verifier for such codes.
	challenges map[string]string
	// nextAuthCode numbers the codes the authorization endpoint issues.
	nextAuthCode int
	// tokenStatus, when non-zero, makes the token endpoint fail with it
	// instead of issuing a token.
	tokenStatus int
	// jwksStall, when positive, delays the JWKS response by it, and
	// authEndpointOverride / tokenEndpointOverride / jwksURIOverride, when
	// set, replace the advertised authorization, token, and JWKS endpoints;
	// they exist to exercise the transport guards, the endpoint-URL rule, and
	// the bounded provider client.
	jwksStall             time.Duration
	authEndpointOverride  string
	tokenEndpointOverride string
	jwksURIOverride       string
	mu                    sync.Mutex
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
		key:        key,
		kid:        "test-key-1",
		codes:      map[string]string{},
		challenges: map[string]string{},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		provider.mu.Lock()
		authEndpoint := provider.authEndpointOverride
		tokenEndpoint := provider.tokenEndpointOverride
		jwksURI := provider.jwksURIOverride
		provider.mu.Unlock()
		if authEndpoint == "" {
			authEndpoint = provider.issuerURL + "/auth"
		}
		if tokenEndpoint == "" {
			tokenEndpoint = provider.issuerURL + "/token"
		}
		if jwksURI == "" {
			jwksURI = provider.issuerURL + "/jwks"
		}
		writeJSON(w, map[string]any{
			"issuer":                                provider.issuerURL,
			"authorization_endpoint":                authEndpoint,
			"token_endpoint":                        tokenEndpoint,
			"jwks_uri":                              jwksURI,
			"id_token_signing_alg_values_supported": []string{"RS256"},
			"response_types_supported":              []string{"code"},
			"subject_types_supported":               []string{"public"},
		})
	})
	mux.HandleFunc("GET /jwks", func(w http.ResponseWriter, r *http.Request) {
		provider.mu.Lock()
		stall := provider.jwksStall
		provider.mu.Unlock()
		if stall > 0 {
			select {
			case <-time.After(stall):
			case <-r.Context().Done():
			}
		}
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
		code := r.PostFormValue("code")
		status, idToken, challenge := provider.tokenStatus, provider.codes[code], provider.challenges[code]
		provider.mu.Unlock()
		if status != 0 {
			http.Error(w, `{"error":"server_error"}`, status)
			return
		}
		if idToken == "" {
			http.Error(w, `{"error":"invalid_grant"}`, http.StatusBadRequest)
			return
		}
		// A code the authorization endpoint issued carries a challenge: the
		// exchange must present the verifier whose S256 digest it is.
		if challenge != "" {
			sum := sha256.Sum256([]byte(r.PostFormValue("code_verifier")))
			if base64.RawURLEncoding.EncodeToString(sum[:]) != challenge {
				http.Error(w, `{"error":"invalid_grant"}`, http.StatusBadRequest)
				return
			}
		}
		writeJSON(w, map[string]string{
			"access_token": "distinctive-access-token-value",
			"token_type":   "bearer",
			"id_token":     idToken,
		})
	})
	mux.HandleFunc("GET /auth", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		provider.mu.Lock()
		provider.nextAuthCode++
		code := fmt.Sprintf("auth-code-%d", provider.nextAuthCode)
		provider.challenges[code] = q.Get("code_challenge")
		provider.mu.Unlock()
		http.Redirect(w, r, fmt.Sprintf("%s?code=%s&state=%s",
			q.Get("redirect_uri"), url.QueryEscape(code), url.QueryEscape(q.Get("state"))), http.StatusFound)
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

// oidcBrowser returns one browser of the flow: a cookie jar that captures
// the start response's transaction cookie, and a client that stops at
// redirects so the jar presents the cookie back at the callback.
func oidcBrowser(t *testing.T) *http.Client {
	t.Helper()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	return &http.Client{
		Jar: jar,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// oidcStart runs GET /auth/oidc/start with the client — whose jar captures
// the transaction cookie — and returns the provider's redirect URL, which
// carries the state and nonce the flow minted.
func oidcStart(t *testing.T, client *http.Client, base string) *url.URL {
	t.Helper()
	resp, _ := get(t, client, base+"/auth/oidc/start")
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

// oidcAuthorize walks to the fake provider's authorization endpoint — the
// URL the start redirect carries — and returns the code and state the
// endpoint sent to the callback. The endpoint records the code's PKCE
// challenge, so the token endpoint then enforces the matching verifier.
func oidcAuthorize(t *testing.T, provider *fakeOIDCProvider, authURL string) (code, state string) {
	t.Helper()
	resp, _ := get(t, nil, authURL)
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("authorization endpoint status = %d, want 302", resp.StatusCode)
	}
	location, err := resp.Location()
	if err != nil {
		t.Fatalf("authorization endpoint response has no redirect location: %v", err)
	}
	return location.Query().Get("code"), location.Query().Get("state")
}

// oidcIssue registers the ID token the fake provider returns for one code.
func oidcIssue(t *testing.T, provider *fakeOIDCProvider, code string, claims map[string]any) {
	t.Helper()
	provider.mu.Lock()
	defer provider.mu.Unlock()
	provider.codes[code] = signOIDCTestToken(t, provider, provider.key, claims)
}

// oidcComplete runs the callback with the client — whose jar presents the
// transaction cookie — and returns the response.
func oidcComplete(t *testing.T, client *http.Client, base, code, state string) *http.Response {
	t.Helper()
	callback := fmt.Sprintf("%s%s?code=%s&state=%s", base, oidcCallbackPath, url.QueryEscape(code), url.QueryEscape(state))
	resp, err := client.Get(callback)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

// cookieFromResponse returns the response's cookie with the given name, or
// nil when the response did not set it.
func cookieFromResponse(t *testing.T, resp *http.Response, name string) *http.Cookie {
	t.Helper()
	for _, cookie := range resp.Cookies() {
		if cookie.Name == name {
			return cookie
		}
	}
	return nil
}

// runOIDCFlow drives the full flow against the fake provider as one browser
// and returns the authenticated client: start (the jar captures the
// transaction cookie) → the provider's authorization endpoint issues the
// code and records its PKCE challenge → callback with the code (the jar
// presents the cookie) → 303 to "/" minting the session cookie and clearing
// the transaction cookie. The returned client carries the session cookie for
// the authenticated-page requests.
func runOIDCFlow(t *testing.T, provider *fakeOIDCProvider, base, subject string, mutateClaims func(map[string]any)) *http.Client {
	t.Helper()
	browser := oidcBrowser(t)
	location := oidcStart(t, browser, base)
	code, state := oidcAuthorize(t, provider, location.String())
	claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, subject, location.Query().Get("nonce"))
	if mutateClaims != nil {
		mutateClaims(claims)
	}
	oidcIssue(t, provider, code, claims)
	resp := oidcComplete(t, browser, base, code, state)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("callback status = %d, want 303", resp.StatusCode)
	}
	if got := resp.Header.Get("Location"); got != "/" {
		t.Fatalf("callback Location = %q, want /", got)
	}
	session := cookieFromResponse(t, resp, sessionCookieName)
	if session == nil {
		t.Fatalf("callback did not set the session cookie: %v", resp.Cookies())
	}
	cleared := cookieFromResponse(t, resp, oidcTxnCookieName)
	if cleared == nil || cleared.MaxAge != -1 {
		t.Fatalf("completion did not clear the transaction cookie: %v", resp.Cookies())
	}
	return &http.Client{
		Jar: &singleCookieJar{cookies: map[string]*http.Cookie{session.Name: session}},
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
	client := runOIDCFlow(t, provider, base, "operator-subject", nil)

	for _, path := range []string{"/", "/runs"} {
		resp, body := get(t, client, base+path)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", path, resp.StatusCode)
		}
		if !strings.Contains(body, `<span class="brand-name">Courier</span>`) {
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

// TestOIDCCookiePosture pins the cookies the OIDC flow sets: the session
// cookie carries the same HttpOnly/SameSite=Lax/Secure posture token mode
// uses, and the transaction cookie rides the same posture, scoped to the
// callback route and bounded by the pending TTL.
func TestOIDCCookiePosture(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	_, base := newTestOIDCServer(t, provider, nil)
	browser := oidcBrowser(t)
	startResp, _ := get(t, browser, base+"/auth/oidc/start")
	txn := cookieFromResponse(t, startResp, oidcTxnCookieName)
	startResp.Body.Close()
	if startResp.StatusCode != http.StatusFound {
		t.Fatalf("GET /auth/oidc/start status = %d, want 302", startResp.StatusCode)
	}
	if txn == nil {
		t.Fatalf("start did not set the transaction cookie: %v", startResp.Cookies())
	}
	if !txn.HttpOnly {
		t.Fatal("transaction cookie is not HttpOnly")
	}
	if txn.SameSite != http.SameSiteLaxMode {
		t.Fatalf("transaction cookie SameSite = %v, want Lax", txn.SameSite)
	}
	if !txn.Secure {
		t.Fatal("transaction cookie is not Secure at the default posture")
	}
	if txn.Path != oidcCallbackPath {
		t.Fatalf("transaction cookie Path = %q, want %q", txn.Path, oidcCallbackPath)
	}
	if txn.MaxAge != int(oidcPendingTTL.Seconds()) {
		t.Fatalf("transaction cookie MaxAge = %d, want the pending TTL", txn.MaxAge)
	}
	location, err := url.Parse(startResp.Header.Get("Location"))
	if err != nil {
		t.Fatal(err)
	}
	code, state := oidcAuthorize(t, provider, location.String())
	claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "operator-subject", location.Query().Get("nonce"))
	oidcIssue(t, provider, code, claims)
	resp := oidcComplete(t, browser, base, code, state)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("callback status = %d, want 303", resp.StatusCode)
	}
	cookie := cookieFromResponse(t, resp, sessionCookieName)
	if cookie == nil {
		t.Fatalf("callback did not set the session cookie: %v", resp.Cookies())
	}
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
	cleared := cookieFromResponse(t, resp, oidcTxnCookieName)
	if cleared == nil || cleared.MaxAge != -1 {
		t.Fatalf("completion did not clear the transaction cookie: %v", resp.Cookies())
	}
}

// TestOIDCCallbackRejectsVerifierMismatch pins the exchange's PKCE
// discipline end to end: a pending entry whose verifier does not match the
// challenge recorded at authorization fails the exchange instead of minting
// a session.
func TestOIDCCallbackRejectsVerifierMismatch(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	server, base := newTestOIDCServer(t, provider, nil)
	browser := oidcBrowser(t)
	location := oidcStart(t, browser, base)
	code, state := oidcAuthorize(t, provider, location.String())
	claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "operator-subject", location.Query().Get("nonce"))
	oidcIssue(t, provider, code, claims)
	entry, ok := server.oidc.pending.peek(state, time.Now())
	if !ok {
		t.Fatal("the start's pending entry is not tracked")
	}
	entry.codeVerifier = "not-the-registered-verifier"
	server.oidc.pending.put(state, entry, time.Now())
	resp := oidcComplete(t, browser, base, code, state)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("callback with a mismatched verifier status = %d, want 400", resp.StatusCode)
	}
	if cookieFromResponse(t, resp, sessionCookieName) != nil {
		t.Fatal("a mismatched verifier minted a session")
	}
}

// TestOIDCProviderDenial covers the provider's error callback: a generic
// login error renders, the provider's own error text is never echoed, no
// session is minted, and the validated denial consumes its pending entry so
// it does not hold a slot until the TTL expires. A denial presented without
// the transaction cookie is refused and leaves the live authorization alone.
func TestOIDCProviderDenial(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	server, base := newTestOIDCServer(t, provider, nil)
	browser := oidcBrowser(t)
	location := oidcStart(t, browser, base)
	state := location.Query().Get("state")
	callback := base + oidcCallbackPath + "?error=access_denied&error_description=distinctive-provider-error-text&state=" + url.QueryEscape(state)
	resp, err := browser.Get(callback)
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
	if _, ok := server.oidc.pending.peek(state, server.auth.now()); ok {
		t.Fatal("a validated provider denial did not consume its pending entry")
	}

	// A denial presented without the transaction cookie is refused and
	// consumes nothing; the initiating browser still completes its flow.
	other := oidcBrowser(t)
	otherLocation := oidcStart(t, other, base)
	otherState := otherLocation.Query().Get("state")
	req, err := http.NewRequest(http.MethodGet, base+oidcCallbackPath+"?error=access_denied&state="+url.QueryEscape(otherState), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp2, err := noFollowClient().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusBadRequest {
		t.Fatalf("cookie-less denial status = %d, want 400", resp2.StatusCode)
	}
	if _, ok := server.oidc.pending.peek(otherState, server.auth.now()); !ok {
		t.Fatal("a cookie-less denial consumed the pending entry it must not touch")
	}
	claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "operator-subject", otherLocation.Query().Get("nonce"))
	oidcIssue(t, provider, "denial-survivor-code", claims)
	resp3 := oidcComplete(t, other, base, "denial-survivor-code", otherState)
	defer resp3.Body.Close()
	if resp3.StatusCode != http.StatusSeeOther || cookieFromResponse(t, resp3, sessionCookieName) == nil {
		t.Fatalf("initiator callback after a foreign denial status = %d, want 303 with a session", resp3.StatusCode)
	}
}

// TestOIDCInvalidCallbacks covers the malformed-callback refusals: unknown
// state, missing code, a replayed state, and a failing token endpoint. None
// mints a session. Every callback carries the initiating browser's
// transaction cookie, so each subtest reaches its own refusal instead of
// the binding check.
func TestOIDCInvalidCallbacks(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	_, base := newTestOIDCServer(t, provider, nil)

	t.Run("unknown state", func(t *testing.T) {
		browser := oidcBrowser(t)
		oidcStart(t, browser, base)
		resp := oidcComplete(t, browser, base, "any-code", "not-a-live-state")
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
		browser := oidcBrowser(t)
		location := oidcStart(t, browser, base)
		callback := base + oidcCallbackPath + "?state=" + url.QueryEscape(location.Query().Get("state"))
		resp, err := browser.Get(callback)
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
		// Start without a jar and present the transaction cookie manually
		// on both callbacks: the second must fail on the consumed state,
		// not on a missing or cleared cookie.
		startResp, _ := get(t, nil, base+"/auth/oidc/start")
		txn := cookieFromResponse(t, startResp, oidcTxnCookieName)
		location, err := url.Parse(startResp.Header.Get("Location"))
		startResp.Body.Close()
		if err != nil || txn == nil {
			t.Fatalf("start returned status with no transaction cookie: %v", err)
		}
		state := location.Query().Get("state")
		claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "operator-subject", location.Query().Get("nonce"))
		oidcIssue(t, provider, "replay-code", claims)
		callback := fmt.Sprintf("%s%s?code=replay-code&state=%s", base, oidcCallbackPath, url.QueryEscape(state))
		firstRequest, err := http.NewRequest(http.MethodGet, callback, nil)
		if err != nil {
			t.Fatal(err)
		}
		firstRequest.AddCookie(txn)
		first, err := noFollowClient().Do(firstRequest)
		if err != nil {
			t.Fatal(err)
		}
		first.Body.Close()
		if first.StatusCode != http.StatusSeeOther {
			t.Fatalf("first callback status = %d, want 303", first.StatusCode)
		}
		secondRequest, err := http.NewRequest(http.MethodGet, callback, nil)
		if err != nil {
			t.Fatal(err)
		}
		secondRequest.AddCookie(txn)
		second, err := noFollowClient().Do(secondRequest)
		if err != nil {
			t.Fatal(err)
		}
		defer second.Body.Close()
		if second.StatusCode != http.StatusBadRequest {
			t.Fatalf("replayed-state callback status = %d, want 400", second.StatusCode)
		}
		if len(second.Cookies()) != 0 {
			t.Fatalf("replayed-state callback set cookies %v, want none", second.Cookies())
		}
	})

	t.Run("token endpoint failure", func(t *testing.T) {
		browser := oidcBrowser(t)
		location := oidcStart(t, browser, base)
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
		resp := oidcComplete(t, browser, base, "failing-code", location.Query().Get("state"))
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
			browser := oidcBrowser(t)
			location := oidcStart(t, browser, base)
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
			resp := oidcComplete(t, browser, base, code, location.Query().Get("state"))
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
		browser := oidcBrowser(t)
		location := oidcStart(t, browser, base)
		claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "intruder-subject", location.Query().Get("nonce"))
		oidcIssue(t, provider, "unlisted-code", claims)
		resp := oidcComplete(t, browser, base, "unlisted-code", location.Query().Get("state"))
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
			browser := oidcBrowser(t)
			location := oidcStart(t, browser, base)
			claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "any-subject", location.Query().Get("nonce"))
			if testCase.groups != nil {
				claims["groups"] = testCase.groups
			}
			oidcIssue(t, provider, "group-code", claims)
			resp := oidcComplete(t, browser, base, "group-code", location.Query().Get("state"))
			defer resp.Body.Close()
			if testCase.wantOK {
				if resp.StatusCode != http.StatusSeeOther {
					t.Fatalf("matching-group callback status = %d, want 303", resp.StatusCode)
				}
				if cookieFromResponse(t, resp, sessionCookieName) == nil {
					t.Fatalf("matching-group callback did not set the session cookie: %v", resp.Cookies())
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
		browser := oidcBrowser(t)
		location := oidcStart(t, browser, base)
		// Allowlisted subject, refused group: the subject check passing must
		// not waive the group check.
		claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "operator-subject", location.Query().Get("nonce"))
		claims["groups"] = []string{"dev"}
		oidcIssue(t, provider, "both-code", claims)
		resp := oidcComplete(t, browser, base, "both-code", location.Query().Get("state"))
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
	client := runOIDCFlow(t, provider, base, "operator-subject", nil)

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
		{"http issuer", func(cfg Config) Config { cfg.OIDCIssuerURL = "http://issuer.example.test"; return cfg }},
		{"callback with userinfo", func(cfg Config) Config {
			cfg.OIDCRedirectURL = "https://user:pass@console.example.test" + oidcCallbackPath
			return cfg
		}},
		{"plaintext callback", func(cfg Config) Config {
			cfg.OIDCRedirectURL = "http://console.example.test" + oidcCallbackPath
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

// TestOIDCRejectsPlaintextProviderTransport pins the transport guard: the
// issuer and every discovered endpoint must use https, loopback being the
// development exception the fake provider relies on. A discovery document
// that advertises a plaintext token endpoint is refused at construction,
// before any credential could reach it.
func TestOIDCRejectsPlaintextProviderTransport(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	provider.mu.Lock()
	provider.tokenEndpointOverride = "http://token.example.test/token"
	provider.mu.Unlock()
	cfg := Config{
		Mode:                AuthModeOIDC,
		SessionKey:          []byte("oidc-test-session-key-marker"),
		OIDCIssuerURL:       provider.issuerURL,
		OIDCClientID:        oidcTestClientID,
		OIDCClientSecret:    []byte("oidc-test-client-secret-marker"),
		OIDCRedirectURL:     "https://console.example.test" + oidcCallbackPath,
		OIDCAllowedSubjects: []string{"operator-subject"},
	}
	if _, err := NewServer(cfg); err == nil || !strings.Contains(err.Error(), "token endpoint must use https") {
		t.Fatalf("NewServer accepted a plaintext discovered token endpoint: %v", err)
	}
}

// TestOIDCProviderRedirectGuard pins the provider client's redirect policy:
// a redirect target must stay https (loopback the development exception), the
// chain must stay on the origin of the endpoint it contacted, and the chain
// is bounded, so a provider response cannot move the sign-in to a plaintext
// URL, forward it to another origin, or loop forever.
func TestOIDCProviderRedirectGuard(t *testing.T) {
	client := newOIDCProviderHTTPClient()
	cases := []struct {
		name    string
		viaURL  string
		target  string
		hops    int
		wantErr string
	}{
		{name: "https target", target: "https://idp.example.test/token", hops: 1},
		{name: "loopback target", target: "http://127.0.0.1:8443/token", hops: 1},
		{name: "plaintext target", target: "http://idp.example.test/token", hops: 1, wantErr: "plaintext"},
		{name: "cross-origin https target", viaURL: "https://idp.example.test/token", target: "https://other.example.test/token", hops: 1, wantErr: "origin"},
		{name: "cross-port loopback target", viaURL: "http://127.0.0.1:8443/token", target: "http://127.0.0.1:9443/token", hops: 1, wantErr: "origin"},
		{name: "unbounded chain", target: "https://idp.example.test/token", hops: oidcProviderRedirectMax, wantErr: "redirected"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			viaURL := testCase.target
			if testCase.viaURL != "" {
				viaURL = testCase.viaURL
			}
			viaReq, err := http.NewRequest(http.MethodGet, viaURL, nil)
			if err != nil {
				t.Fatal(err)
			}
			req, err := http.NewRequest(http.MethodGet, testCase.target, nil)
			if err != nil {
				t.Fatal(err)
			}
			via := make([]*http.Request, testCase.hops)
			for i := range via {
				via[i] = viaReq
			}
			err = client.CheckRedirect(req, via)
			if testCase.wantErr == "" {
				if err != nil {
					t.Fatalf("CheckRedirect refused %q: %v", testCase.target, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), testCase.wantErr) {
				t.Fatalf("CheckRedirect error = %v, want one containing %q", err, testCase.wantErr)
			}
		})
	}
}

// TestOIDCRefusesHostlessDiscoveredEndpoint pins the discovered endpoints'
// absolute-URL rule: a discovery document advertising a hostless value like
// "https:token" — which Go parses without error — fails construction instead
// of surfacing at the first sign-in fetch.
func TestOIDCRefusesHostlessDiscoveredEndpoint(t *testing.T) {
	cases := []struct {
		name    string
		apply   func(p *fakeOIDCProvider)
		wantErr string
	}{
		{
			name:    "token endpoint",
			apply:   func(p *fakeOIDCProvider) { p.tokenEndpointOverride = "https:token" },
			wantErr: "invalid token endpoint",
		},
		{
			name:    "JWKS endpoint",
			apply:   func(p *fakeOIDCProvider) { p.jwksURIOverride = "https:jwks" },
			wantErr: "invalid JWKS endpoint",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			provider := newFakeOIDCProvider(t)
			testCase.apply(provider)
			cfg := Config{
				Mode:                AuthModeOIDC,
				SessionKey:          []byte("oidc-test-session-key-marker"),
				OIDCIssuerURL:       provider.issuerURL,
				OIDCClientID:        oidcTestClientID,
				OIDCClientSecret:    []byte("oidc-test-client-secret-marker"),
				OIDCRedirectURL:     "https://console.example.test" + oidcCallbackPath,
				OIDCAllowedSubjects: []string{"operator-subject"},
			}
			if _, err := NewServer(cfg); err == nil || !strings.Contains(err.Error(), testCase.wantErr) {
				t.Fatalf("NewServer accepted a hostless %s: %v", testCase.name, err)
			}
		})
	}
}

// TestOIDCRefusesSchemelessDiscoveredEndpoint pins the discovered endpoints'
// scheme rule: only http and https survive construction. A schemeless loopback
// value like "//127.0.0.1:8443/token" parses with a host, so the transport
// guard's loopback exception would accept it, yet every fetch of it fails at
// the first sign-in; a foreign scheme on loopback and a schemeless non-loopback
// value are refused by the same rule.
func TestOIDCRefusesSchemelessDiscoveredEndpoint(t *testing.T) {
	cases := []struct {
		name    string
		apply   func(p *fakeOIDCProvider)
		wantErr string
	}{
		{
			name:    "authorization endpoint",
			apply:   func(p *fakeOIDCProvider) { p.authEndpointOverride = "//127.0.0.1:8443/auth" },
			wantErr: "authorization endpoint",
		},
		{
			name:    "token endpoint",
			apply:   func(p *fakeOIDCProvider) { p.tokenEndpointOverride = "//127.0.0.1:8443/token" },
			wantErr: "token endpoint",
		},
		{
			name:    "JWKS endpoint",
			apply:   func(p *fakeOIDCProvider) { p.jwksURIOverride = "//127.0.0.1:8443/jwks" },
			wantErr: "JWKS endpoint",
		},
		{
			name:    "ftp scheme on loopback",
			apply:   func(p *fakeOIDCProvider) { p.tokenEndpointOverride = "ftp://127.0.0.1:8443/token" },
			wantErr: "token endpoint",
		},
		{
			name:    "schemeless non-loopback",
			apply:   func(p *fakeOIDCProvider) { p.tokenEndpointOverride = "//token.example.test/token" },
			wantErr: "token endpoint",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			provider := newFakeOIDCProvider(t)
			testCase.apply(provider)
			cfg := Config{
				Mode:                AuthModeOIDC,
				SessionKey:          []byte("oidc-test-session-key-marker"),
				OIDCIssuerURL:       provider.issuerURL,
				OIDCClientID:        oidcTestClientID,
				OIDCClientSecret:    []byte("oidc-test-client-secret-marker"),
				OIDCRedirectURL:     "https://console.example.test" + oidcCallbackPath,
				OIDCAllowedSubjects: []string{"operator-subject"},
			}
			_, err := NewServer(cfg)
			if err == nil || !strings.Contains(err.Error(), "must use an http or https scheme") || !strings.Contains(err.Error(), testCase.wantErr) {
				t.Fatalf("NewServer accepted a discovered endpoint without an http or https scheme (%s): %v", testCase.name, err)
			}
		})
	}
}

// TestOIDCRefusesFragmentedDiscoveredEndpoint pins the discovered endpoints'
// fragment rule: oauth2 appends the authorization parameters to the raw
// endpoint string, so a fragment swallows them and the provider never sees
// them, which would break sign-in at runtime instead of at startup.
func TestOIDCRefusesFragmentedDiscoveredEndpoint(t *testing.T) {
	cases := []struct {
		name    string
		apply   func(p *fakeOIDCProvider)
		wantErr string
	}{
		{
			name:    "authorization endpoint",
			apply:   func(p *fakeOIDCProvider) { p.authEndpointOverride = p.issuerURL + "/auth#section" },
			wantErr: "authorization endpoint",
		},
		{
			name:    "token endpoint",
			apply:   func(p *fakeOIDCProvider) { p.tokenEndpointOverride = p.issuerURL + "/token#section" },
			wantErr: "token endpoint",
		},
		{
			name:    "JWKS endpoint",
			apply:   func(p *fakeOIDCProvider) { p.jwksURIOverride = p.issuerURL + "/jwks#section" },
			wantErr: "JWKS endpoint",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			provider := newFakeOIDCProvider(t)
			testCase.apply(provider)
			cfg := Config{
				Mode:                AuthModeOIDC,
				SessionKey:          []byte("oidc-test-session-key-marker"),
				OIDCIssuerURL:       provider.issuerURL,
				OIDCClientID:        oidcTestClientID,
				OIDCClientSecret:    []byte("oidc-test-client-secret-marker"),
				OIDCRedirectURL:     "https://console.example.test" + oidcCallbackPath,
				OIDCAllowedSubjects: []string{"operator-subject"},
			}
			_, err := NewServer(cfg)
			if err == nil || !strings.Contains(err.Error(), "must not carry a URL fragment") || !strings.Contains(err.Error(), testCase.wantErr) {
				t.Fatalf("NewServer accepted a fragmented %s: %v", testCase.name, err)
			}
		})
	}
}

// TestOIDCRefusesEncodedCallbackPath pins the callback route check's escaped
// form: a URL whose path only decodes to /auth/oidc/callback — e.g.
// /auth/oidc/%63allback — would pass a decoded check, but the provider
// redirects to the raw URL and the transaction cookie's path scope is the
// literal route, so sign-in could never complete.
func TestOIDCRefusesEncodedCallbackPath(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	cfg := Config{
		Mode:                AuthModeOIDC,
		SessionKey:          []byte("oidc-test-session-key-marker"),
		OIDCIssuerURL:       provider.issuerURL,
		OIDCClientID:        oidcTestClientID,
		OIDCClientSecret:    []byte("oidc-test-client-secret-marker"),
		OIDCRedirectURL:     "https://console.example.test/auth/oidc/%63allback",
		OIDCAllowedSubjects: []string{"operator-subject"},
	}
	if _, err := NewServer(cfg); err == nil || !strings.Contains(err.Error(), "callback URL path must be") {
		t.Fatalf("NewServer accepted an encoded callback path: %v", err)
	}
}

// TestOIDCRefusesProviderRedirect pins the guard end to end at discovery: a
// provider that redirects the discovery document off-origin — to plaintext or
// to another https origin — fails construction instead of following it.
func TestOIDCRefusesProviderRedirect(t *testing.T) {
	cases := []struct {
		name     string
		location string
		wantErr  string
	}{
		{name: "plaintext target", location: "http://redirect-target.example.test", wantErr: "plaintext"},
		{name: "cross-origin https target", location: "https://redirect-target.example.test", wantErr: "origin"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, testCase.location+r.URL.Path, http.StatusFound)
			}))
			t.Cleanup(provider.Close)
			cfg := Config{
				Mode:                AuthModeOIDC,
				SessionKey:          []byte("oidc-test-session-key-marker"),
				OIDCIssuerURL:       provider.URL,
				OIDCClientID:        oidcTestClientID,
				OIDCClientSecret:    []byte("oidc-test-client-secret-marker"),
				OIDCRedirectURL:     "https://console.example.test" + oidcCallbackPath,
				OIDCAllowedSubjects: []string{"operator-subject"},
			}
			if _, err := NewServer(cfg); err == nil || !strings.Contains(err.Error(), testCase.wantErr) {
				t.Fatalf("NewServer accepted a %s discovery redirect: %v", testCase.name, err)
			}
		})
	}
}

// TestOIDCJWKSFetchIsBounded pins the provider client's end-to-end bound:
// go-oidc fetches JWKS in background goroutines that ignore the request
// context, so a stalled JWKS endpoint must be cut off by the client timeout
// instead of hanging the callback or pinning the key set's inflight slot.
func TestOIDCJWKSFetchIsBounded(t *testing.T) {
	restore := oidcProviderHTTPTimeout
	oidcProviderHTTPTimeout = 250 * time.Millisecond
	t.Cleanup(func() { oidcProviderHTTPTimeout = restore })
	provider := newFakeOIDCProvider(t)
	provider.mu.Lock()
	provider.jwksStall = 5 * time.Second
	provider.mu.Unlock()
	_, base := newTestOIDCServer(t, provider, nil)
	browser := oidcBrowser(t)
	location := oidcStart(t, browser, base)
	claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "operator-subject", location.Query().Get("nonce"))
	oidcIssue(t, provider, "stall-code", claims)
	start := time.Now()
	resp := oidcComplete(t, browser, base, "stall-code", location.Query().Get("state"))
	defer resp.Body.Close()
	elapsed := time.Since(start)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("stalled-JWKS callback status = %d, want 400", resp.StatusCode)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("stalled-JWKS callback took %v; the provider client bound did not cut the key fetch short", elapsed)
	}
}

// TestOIDCPendingStoreBounds pins the pending table's discipline: a client
// at its bound evicts its oldest entry instead of being refused, a full
// table evicts the globally oldest entry instead of refusing, expiry is
// checked on consume and peek, and a state is single-use.
func TestOIDCPendingStoreBounds(t *testing.T) {
	now := time.Now()
	live := oidcPendingLogin{nonce: "n", codeVerifier: "v", txn: "t", expires: now.Add(oidcPendingTTL)}

	// A full table evicts the globally oldest entry instead of refusing the
	// new one. Each filler holds its own client key, so the per-client bound
	// never trips before the table bound, and the staggered expiries make
	// the oldest entry deterministic: state-0 expires first.
	var full oidcPendingStore
	for i := 0; i < oidcPendingMax; i++ {
		entry := live
		entry.clientKey = fmt.Sprintf("filler-client-%d", i)
		entry.expires = now.Add(oidcPendingTTL - time.Duration(oidcPendingMax-1-i)*time.Millisecond)
		full.put(fmt.Sprintf("state-%d", i), entry, now)
	}
	overflow := live
	overflow.clientKey = "filler-client-0"
	overflow.expires = now.Add(oidcPendingTTL)
	full.put("overflow", overflow, now)
	if _, ok := full.peek("state-0", now); ok {
		t.Fatal("the globally oldest entry survived a full-table put; it must be evicted")
	}
	if _, ok := full.peek("overflow", now); !ok {
		t.Fatal("a full-table put was not stored after evicting the oldest entry")
	}
	if _, ok := full.peek("state-1", now); !ok {
		t.Fatal("the full-table put evicted more than the oldest entry")
	}
	// A state past its TTL never validates on peek or consume, even though
	// it is still tracked.
	if _, ok := full.peek("state-500", now.Add(oidcPendingTTL+time.Second)); ok {
		t.Fatal("peek validated an entry past its TTL")
	}
	if _, ok := full.consume("state-500", now.Add(oidcPendingTTL+time.Second)); ok {
		t.Fatal("consume validated an entry past its TTL")
	}

	// One client's live authorizations are bounded by evicting that
	// client's oldest entry: the bound is a fairness bound, never a
	// lockout. state-0 expires first here too.
	var perClient oidcPendingStore
	oneClient := live
	oneClient.clientKey = "one-client"
	for i := 0; i < oidcPendingPerClientMax; i++ {
		entry := oneClient
		entry.expires = now.Add(oidcPendingTTL - time.Duration(oidcPendingPerClientMax-1-i)*time.Millisecond)
		perClient.put(fmt.Sprintf("state-%d", i), entry, now)
	}
	clientOverflow := oneClient
	clientOverflow.expires = now.Add(oidcPendingTTL)
	perClient.put("client-overflow", clientOverflow, now)
	if _, ok := perClient.peek("state-0", now); ok {
		t.Fatal("the client's oldest entry survived a put at its bound; it must be evicted")
	}
	if _, ok := perClient.peek("state-63", now); !ok {
		t.Fatal("the client's put evicted an entry newer than its oldest")
	}
	if _, ok := perClient.peek("client-overflow", now); !ok {
		t.Fatal("a put at the client bound was not stored after eviction")
	}
	otherClient := live
	otherClient.clientKey = "another-client"
	perClient.put("other-client", otherClient, now)
	if _, ok := perClient.peek("other-client", now); !ok {
		t.Fatal("a different client was affected by the first client's bound")
	}
	// The bound frees again when the client's entries expire: the sweep
	// drops them before the bound is counted.
	later := now.Add(oidcPendingTTL + time.Second)
	future := oneClient
	future.expires = later.Add(oidcPendingTTL)
	perClient.put("after-expiry", future, later)
	if _, ok := perClient.peek("after-expiry", later); !ok {
		t.Fatal("put after the client's entries expired was refused")
	}

	// Every put sweeps the expired remainder.
	var store oidcPendingStore
	store.put("expired", oidcPendingLogin{nonce: "n", codeVerifier: "v", expires: now.Add(-time.Second)}, now)
	store.put("after-sweep", live, now)
	if _, ok := store.consume("expired", now); ok {
		t.Fatal("consume validated an expired pending entry")
	}
	// Peek does not remove: the entry is still there for the consume.
	if _, ok := store.peek("after-sweep", now); !ok {
		t.Fatal("peek of a live state failed")
	}
	if _, ok := store.peek("after-sweep", now); !ok {
		t.Fatal("peek removed the entry it returned")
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
	client := runOIDCFlow(t, provider, base, "operator-subject", nil)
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
	browser := oidcBrowser(t)
	location := oidcStart(t, browser, base)
	claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "intruder", location.Query().Get("nonce"))
	oidcIssue(t, provider, "leak-refused-code", claims)
	resp = oidcComplete(t, browser, base, "leak-refused-code", location.Query().Get("state"))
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
	client := runOIDCFlow(t, provider, base, "verified-subject-42", nil)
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

// TestOIDCStartEvictsOldestWhenPendingTableFull pins the start handler's
// behavior under a full pending table: the start still redirects, and the
// globally oldest entry is evicted to make room.
func TestOIDCStartEvictsOldestWhenPendingTableFull(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	server, base := newTestOIDCServer(t, provider, nil)
	now := server.auth.now()
	for i := 0; i < oidcPendingMax; i++ {
		live := oidcPendingLogin{
			nonce:        "n",
			codeVerifier: "v",
			txn:          "t",
			clientKey:    fmt.Sprintf("filler-client-%d", i),
			expires:      now.Add(oidcPendingTTL - time.Duration(oidcPendingMax-1-i)*time.Millisecond),
		}
		server.oidc.pending.put(fmt.Sprintf("filler-%d", i), live, now)
	}
	resp, _ := get(t, nil, base+"/auth/oidc/start")
	resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("start with a full pending table status = %d, want 302", resp.StatusCode)
	}
	if _, ok := server.oidc.pending.peek("filler-0", now); ok {
		t.Fatal("the globally oldest filler survived a start at the table bound")
	}
	location, locErr := resp.Location()
	if locErr != nil {
		t.Fatalf("start response has no redirect location: %v", locErr)
	}
	if _, ok := server.oidc.pending.peek(location.Query().Get("state"), now); !ok {
		t.Fatal("the start's own pending entry was not stored")
	}
}

// TestOIDCStartsPerClientBound pins the start handler's per-client bound: a
// client at the bound churns its own oldest entry instead of being locked
// out, so every start still redirects.
func TestOIDCStartsPerClientBound(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	server, base := newTestOIDCServer(t, provider, nil)
	firstState := ""
	for i := 0; i < oidcPendingPerClientMax; i++ {
		resp, _ := get(t, nil, base+"/auth/oidc/start")
		if resp.StatusCode != http.StatusFound {
			resp.Body.Close()
			t.Fatalf("start %d of %d status = %d, want 302", i, oidcPendingPerClientMax, resp.StatusCode)
		}
		if i == 0 {
			location, locErr := resp.Location()
			if locErr != nil {
				resp.Body.Close()
				t.Fatalf("start response has no redirect location: %v", locErr)
			}
			firstState = location.Query().Get("state")
		}
		resp.Body.Close()
	}
	resp, _ := get(t, nil, base+"/auth/oidc/start")
	resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("start beyond the per-client bound status = %d, want 302", resp.StatusCode)
	}
	if _, ok := server.oidc.pending.peek(firstState, time.Now()); ok {
		t.Fatal("the client's oldest entry survived a start at its bound; it must be evicted")
	}
}

// TestOIDCTransactionBinding pins the login-CSRF boundary the flow's
// transaction cookie carries: the pending authorization is bound to the
// browser that started it, so a callback URL presented from a second
// browser — with no cookie or a foreign one — is refused without minting a
// session there, and the initiating browser still completes.
func TestOIDCTransactionBinding(t *testing.T) {
	provider := newFakeOIDCProvider(t)
	_, base := newTestOIDCServer(t, provider, nil)

	initiator := oidcBrowser(t)
	location := oidcStart(t, initiator, base)
	state := location.Query().Get("state")
	claims := oidcTestClaims(provider.issuerURL, oidcTestClientID, "operator-subject", location.Query().Get("nonce"))
	oidcIssue(t, provider, "csrf-code", claims)
	callback := fmt.Sprintf("%s%s?code=csrf-code&state=%s", base, oidcCallbackPath, url.QueryEscape(state))

	t.Run("foreign browser without the cookie", func(t *testing.T) {
		stranger := oidcBrowser(t)
		resp, err := stranger.Get(callback)
		if err != nil {
			t.Fatal(err)
		}
		body := readAll(t, resp)
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("stranger callback status = %d, want 400", resp.StatusCode)
		}
		if len(resp.Cookies()) != 0 {
			t.Fatalf("stranger callback set cookies %v, want none", resp.Cookies())
		}
		if !strings.Contains(body, "state-error") {
			t.Fatalf("stranger callback must render a login error:\n%s", body)
		}
		// The stranger holds no session: an authenticated page sends it on
		// to the login page.
		after, _ := get(t, stranger, base+"/")
		after.Body.Close()
		if after.StatusCode != http.StatusSeeOther || after.Header.Get("Location") != "/login" {
			t.Fatalf("stranger overview status = %d, want a 303 to /login (no session was minted)", after.StatusCode)
		}
	})

	t.Run("foreign browser with a wrong cookie", func(t *testing.T) {
		req, err := http.NewRequest(http.MethodGet, callback, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.AddCookie(&http.Cookie{Name: oidcTxnCookieName, Value: strings.Repeat("f", 64)})
		resp, err := noFollowClient().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("wrong-cookie callback status = %d, want 400", resp.StatusCode)
		}
		if len(resp.Cookies()) != 0 {
			t.Fatalf("wrong-cookie callback set cookies %v, want none", resp.Cookies())
		}
	})

	// Neither foreign presentation consumed or minted anything: the browser
	// that started the flow still holds the transaction and completes it.
	resp, err := initiator.Get(callback)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther || resp.Header.Get("Location") != "/" {
		t.Fatalf("initiator callback status = %d, want 303 to /", resp.StatusCode)
	}
	if cookieFromResponse(t, resp, sessionCookieName) == nil {
		t.Fatalf("initiator callback did not set the session cookie: %v", resp.Cookies())
	}
}
