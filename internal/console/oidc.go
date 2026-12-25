package console

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

const (
	// oidcCallbackPath is the console's fixed OIDC callback route. The
	// configured redirect URL must name exactly this path, so the flow never
	// accepts a browser-controlled redirect target.
	oidcCallbackPath = "/auth/oidc/callback"
	// oidcDiscoveryTimeout bounds the provider discovery fetch at
	// construction.
	oidcDiscoveryTimeout = 10 * time.Second
	// oidcExchangeTimeout bounds the authorization-code exchange at the
	// callback.
	oidcExchangeTimeout = 10 * time.Second
	// oidcPendingTTL bounds an in-flight authorization: a state that is not
	// completed within it never validates.
	oidcPendingTTL = 10 * time.Minute
	// oidcPendingMax bounds the pending-login table: when full, the store
	// evicts the oldest live entry instead of refusing new starts.
	oidcPendingMax = 1024
	// oidcPendingPerClientMax bounds the pending authorizations one client
	// key holds at once, so one client cannot monopolize the table. A start
	// beyond the bound evicts that client's oldest entry instead of being
	// refused, so abandoned or adversarial starts churn in-flight state
	// instead of locking sign-in out until the TTL expires. The key is the
	// TCP peer unless --trusted-proxy names the deployment's proxies;
	// naming them (the chart's operatorConsole.auth.trustedProxy value)
	// makes the bound per-client.
	oidcPendingPerClientMax = 64
	// oidcProviderRedirectMax bounds the redirect chain the provider's HTTP
	// client follows; provider endpoints answer directly, so a chain means
	// misconfiguration or an attack.
	oidcProviderRedirectMax = 10
	// oidcTxnCookieName is the browser-held transaction cookie: it binds a
	// pending authorization to the browser that started it, so a callback
	// URL presented from another browser cannot complete the flow
	// (login CSRF / session swapping).
	oidcTxnCookieName = "courier_oidc_txn"
	// oidcRandomBytes is the entropy of the state, nonce, transaction, and
	// PKCE verifier.
	oidcRandomBytes = 32
)

// oidcProviderHTTPTimeout bounds every provider HTTP exchange end to end:
// discovery, JWKS key fetches, and the code exchange. go-oidc fetches keys
// in background goroutines that ignore context cancellation, so the bound
// has to live on the HTTP client handed to the provider, not on the request
// context. It is a var so tests can shorten it.
var oidcProviderHTTPTimeout = 10 * time.Second

// newOIDCProviderHTTPClient returns the bounded client every provider fetch
// uses: discovery, JWKS key sets, and the code exchange, whose context
// carries it under oauth2's HTTPClient key. The transport guard pins the
// configured and discovered endpoints, but a provider response can redirect
// elsewhere, so the client refuses any redirect target that would carry the
// sign-in over plaintext or move it off the origin of the endpoint it
// contacted.
func newOIDCProviderHTTPClient() *http.Client {
	return &http.Client{
		Timeout: oidcProviderHTTPTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= oidcProviderRedirectMax {
				return fmt.Errorf("console: the OIDC provider redirected %d times; refusing to follow further", len(via))
			}
			if u := req.URL; u.Scheme != "https" && !oidcURLIsLoopback(u) {
				return fmt.Errorf("console: the OIDC provider redirected to %q, which would carry the sign-in over plaintext", u.String())
			}
			// 307/308 redirects preserve the method and body — for the
			// exchange, the code, the verifier, and the client credentials
			// — so the chain never leaves the origin it started on.
			if len(via) > 0 && oidcURLOrigin(via[0].URL) != oidcURLOrigin(req.URL) {
				return fmt.Errorf("console: the OIDC provider redirected to %q, off the origin of the endpoint it contacted; refusing to forward the sign-in request", req.URL.String())
			}
			return nil
		},
	}
}

// oidcURLOrigin returns the scheme-and-host origin of a URL, the boundary a
// provider redirect chain must not cross.
func oidcURLOrigin(u *url.URL) string { return u.Scheme + "://" + u.Host }

// oidcFlow runs the authorization-code flow with PKCE against one provider.
// It owns the pending-login table and delegates session minting to the
// Authenticator, so the OIDC mode reuses the same signed session-cookie
// boundary as token mode.
type oidcFlow struct {
	verifier *oidc.IDTokenVerifier
	oauthCfg oauth2.Config
	// allowedSubjects, groupClaim, and allowedGroups are the authorization
	// sources: a subject must be allowed, and when a group claim is
	// configured its value must intersect the allowed groups.
	allowedSubjects []string
	groupClaim      string
	allowedGroups   []string
	pending         oidcPendingStore
	auth            *Authenticator
	now             func() time.Time
	// providerClient is the bounded client discovery used; the exchange's
	// context carries it, so the code exchange inherits the same timeout
	// and redirect guard.
	providerClient *http.Client
	// server renders the login and forbidden pages; NewServer wires it
	// after construction.
	server *Server
}

// newOIDCFlow validates the OIDC configuration and discovers the provider.
// Discovery and token verification are delegated to go-oidc; nothing here
// hand-rolls signature or claim checks.
func newOIDCFlow(cfg Config, a *Authenticator) (*oidcFlow, error) {
	issuer, err := parseOIDCAbsoluteURL(cfg.OIDCIssuerURL)
	if err != nil {
		return nil, fmt.Errorf("console: invalid OIDC issuer URL: %w", err)
	}
	if err := requireOIDCTransportSecure("issuer", issuer); err != nil {
		return nil, err
	}
	callback, err := parseOIDCAbsoluteURL(cfg.OIDCRedirectURL)
	if err != nil {
		return nil, fmt.Errorf("console: invalid OIDC callback URL: %w", err)
	}
	// Compare the escaped path: the provider redirects to the raw URL and
	// the transaction cookie's path scope is the literal route, so an encoded
	// variant like /auth/oidc/%63allback must not pass on its decoded form.
	if callback.EscapedPath() != oidcCallbackPath {
		return nil, fmt.Errorf("console: the OIDC callback URL path must be %s", oidcCallbackPath)
	}
	// The provider redirects the browser here with the authorization code,
	// and the transaction cookie rides along: a plaintext non-loopback
	// callback would expose the code and, under Secure cookies, the browser
	// would never present the cookie back, so sign-in could not complete.
	if err := requireOIDCTransportSecure("callback URL", callback); err != nil {
		return nil, err
	}
	scopes, err := resolveOIDCScopes(cfg.OIDCScopes)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), oidcDiscoveryTimeout)
	defer cancel()
	// The client is the end-to-end bound for every provider fetch, including
	// go-oidc's background JWKS refreshes, which outlive the request context.
	providerClient := newOIDCProviderHTTPClient()
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, providerClient), issuer.String())
	if err != nil {
		return nil, fmt.Errorf("console: OIDC provider discovery: %w", err)
	}
	// The discovered endpoints carry the client secret (token), the signing
	// keys (JWKS), and the authorization code (auth): none may run plaintext,
	// and each must name a host — Go parses a hostless value like
	// "https:token" without error, and it would only fail at fetch time.
	endpoint := provider.Endpoint()
	for _, discovered := range []struct {
		name string
		raw  string
	}{
		{"authorization endpoint", endpoint.AuthURL},
		{"token endpoint", endpoint.TokenURL},
	} {
		if err := requireOIDCDiscoveredEndpoint(discovered.name, discovered.raw); err != nil {
			return nil, err
		}
	}
	var jwksClaims struct {
		JWKSURI string `json:"jwks_uri"`
	}
	if err := provider.Claims(&jwksClaims); err != nil {
		return nil, fmt.Errorf("console: OIDC provider claims: %w", err)
	}
	if err := requireOIDCDiscoveredEndpoint("JWKS endpoint", jwksClaims.JWKSURI); err != nil {
		return nil, err
	}
	flow := &oidcFlow{
		// go-oidc verifies signature (via JWKS), issuer, audience, and expiry.
		verifier: provider.Verifier(&oidc.Config{ClientID: cfg.OIDCClientID, Now: a.now}),
		// The token endpoint's auth style is whatever discovery returned,
		// unchanged.
		oauthCfg: oauth2.Config{
			ClientID:     cfg.OIDCClientID,
			ClientSecret: string(cfg.OIDCClientSecret),
			RedirectURL:  cfg.OIDCRedirectURL,
			Endpoint:     provider.Endpoint(),
			Scopes:       scopes,
		},
		allowedSubjects: append([]string(nil), cfg.OIDCAllowedSubjects...),
		groupClaim:      cfg.OIDCGroupClaim,
		allowedGroups:   append([]string(nil), cfg.OIDCAllowedGroups...),
		auth:            a,
		now:             a.now,
		providerClient:  providerClient,
	}
	return flow, nil
}

// parseOIDCAbsoluteURL parses an http(s) URL with no userinfo, query, or
// fragment, mirroring the read-API URL discipline.
func parseOIDCAbsoluteURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(raw, "#") {
		return nil, errors.New("expected an absolute http(s) URL without userinfo, query, or fragment")
	}
	return u, nil
}

// requireOIDCDiscoveredEndpoint validates one discovered endpoint: it must
// use an http or https scheme, name a host, carry no URL fragment (oauth2
// appends the authorization parameters to the raw endpoint string, so a
// fragment swallows them and the provider never sees them), and use a secure
// transport.
func requireOIDCDiscoveredEndpoint(name, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.Hostname() == "" {
		return fmt.Errorf("console: OIDC discovery returned an invalid %s: %q", name, raw)
	}
	// Any other scheme parses with a host but fails every fetch.
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("console: the OIDC %s must use an http or https scheme: %q", name, raw)
	}
	if u.Fragment != "" || strings.Contains(raw, "#") {
		return fmt.Errorf("console: the OIDC %s must not carry a URL fragment: %q", name, raw)
	}
	return requireOIDCTransportSecure(name, u)
}

// requireOIDCTransportSecure refuses a flow URL that would carry sign-in
// material over plaintext. The issuer and discovered endpoints carry the
// client secret and the signing keys, and the callback carries the
// authorization code, so they must be https; the one exception is loopback,
// whose traffic never traverses a network and which local development
// against a local provider needs.
func requireOIDCTransportSecure(name string, u *url.URL) error {
	if u.Scheme == "https" || oidcURLIsLoopback(u) {
		return nil
	}
	return fmt.Errorf("console: the OIDC %s must use https: %q would carry the sign-in over plaintext", name, u.String())
}

// oidcURLIsLoopback reports whether a URL's host is the loopback range
// (localhost, 127.0.0.0/8, or ::1).
func oidcURLIsLoopback(u *url.URL) bool {
	host := u.Hostname()
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// resolveOIDCScopes defaults the scope set and drops duplicates; the result
// must contain openid, or the flow could not verify an ID token at all.
func resolveOIDCScopes(configured []string) ([]string, error) {
	scopes := configured
	if len(scopes) == 0 {
		scopes = []string{oidc.ScopeOpenID, oidc.ScopeProfile, oidc.ScopeEmail}
	}
	seen := make(map[string]bool, len(scopes))
	var resolved []string
	for _, scope := range scopes {
		scope = strings.TrimSpace(scope)
		if scope == "" || seen[scope] {
			continue
		}
		seen[scope] = true
		resolved = append(resolved, scope)
	}
	if !seen[oidc.ScopeOpenID] {
		return nil, fmt.Errorf("console: OIDC scopes must include %q", oidc.ScopeOpenID)
	}
	return resolved, nil
}

// oidcPendingLogin is one in-flight authorization: the state key names it,
// the nonce, PKCE verifier, and transaction token complete it, the client
// key bounds per-client occupancy, and the expiry bounds it.
type oidcPendingLogin struct {
	nonce        string
	codeVerifier string
	// txn is the transaction token the browser holds in the flow's cookie;
	// the callback must present it back, constant-time, to bind the
	// authorization to the browser that started it.
	txn string
	// clientKey is the start request's login client key, counted against
	// oidcPendingPerClientMax.
	clientKey string
	expires   time.Time
}

// oidcPendingStore tracks in-flight OIDC authorizations, keyed by state.
// It mirrors sessionStore's discipline: expiry is checked on read, every put
// sweeps the expired remainder. The store never refuses a start: a client at
// its bound or a full table evicts the oldest live entry to make room (the
// TTL is constant, so the earliest expiry is the oldest), so abandoned or
// adversarial starts churn in-flight state instead of locking sign-in out
// until the TTL expires.
type oidcPendingStore struct {
	mu      sync.Mutex
	pending map[string]oidcPendingLogin
}

// put stores one pending login, sweeping expired entries first, then
// evicting the client's oldest live entry when it already holds
// oidcPendingPerClientMax, and the globally oldest live entry when the table
// would exceed oidcPendingMax.
func (s *oidcPendingStore) put(state string, entry oidcPendingLogin, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending == nil {
		s.pending = make(map[string]oidcPendingLogin)
	}
	clientLive := 0
	clientOldest, clientOldestExpiry := "", time.Time{}
	globalOldest, globalOldestExpiry := "", time.Time{}
	for held, pending := range s.pending {
		if !now.Before(pending.expires) {
			delete(s.pending, held)
			continue
		}
		if globalOldest == "" || pending.expires.Before(globalOldestExpiry) {
			globalOldest, globalOldestExpiry = held, pending.expires
		}
		if pending.clientKey == entry.clientKey {
			clientLive++
			if clientOldest == "" || pending.expires.Before(clientOldestExpiry) {
				clientOldest, clientOldestExpiry = held, pending.expires
			}
		}
	}
	// At most one eviction is ever needed: the sweep leaves the table no
	// larger than oidcPendingMax, and the per-client eviction only lowers
	// the count further, so the global check runs on the post-eviction
	// length.
	if clientLive >= oidcPendingPerClientMax && clientOldest != "" {
		delete(s.pending, clientOldest)
	} else if len(s.pending) >= oidcPendingMax && globalOldest != "" {
		delete(s.pending, globalOldest)
	}
	s.pending[state] = entry
}

// peek returns the state's live entry without removing it, so the callback
// can validate the browser binding before the single-use consume removes it.
func (s *oidcPendingStore) peek(state string, now time.Time) (oidcPendingLogin, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.pending[state]
	if !ok || !now.Before(entry.expires) {
		return oidcPendingLogin{}, false
	}
	return entry, true
}

// consume deletes-and-returns the state's entry: a state is single-use, so a
// replay is refused, and an expired entry never validates.
func (s *oidcPendingStore) consume(state string, now time.Time) (oidcPendingLogin, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.pending[state]
	delete(s.pending, state)
	if !ok || !now.Before(entry.expires) {
		return oidcPendingLogin{}, false
	}
	return entry, true
}

// startHandler begins the flow: it mints the state, nonce, transaction, and
// PKCE pair, records the pending login, binds it to the browser with the
// transaction cookie, and redirects the browser to the provider's
// authorization endpoint.
func (f *oidcFlow) startHandler(w http.ResponseWriter, r *http.Request) {
	state, err := randomOIDCToken()
	if err != nil {
		f.server.renderOIDCLoginError(w, r, "the console could not start the sign-in; try again")
		return
	}
	nonce, err := randomOIDCToken()
	if err != nil {
		f.server.renderOIDCLoginError(w, r, "the console could not start the sign-in; try again")
		return
	}
	txn, err := randomOIDCToken()
	if err != nil {
		f.server.renderOIDCLoginError(w, r, "the console could not start the sign-in; try again")
		return
	}
	verifierBytes := make([]byte, oidcRandomBytes)
	if _, err := rand.Read(verifierBytes); err != nil {
		f.server.renderOIDCLoginError(w, r, "the console could not start the sign-in; try again")
		return
	}
	codeVerifier := base64.RawURLEncoding.EncodeToString(verifierBytes)
	challengeBytes := sha256.Sum256([]byte(codeVerifier))
	challenge := base64.RawURLEncoding.EncodeToString(challengeBytes[:])
	entry := oidcPendingLogin{
		nonce:        nonce,
		codeVerifier: codeVerifier,
		txn:          txn,
		clientKey:    f.server.loginClientKey(r),
		expires:      f.now().Add(oidcPendingTTL),
	}
	f.pending.put(state, entry, f.now())
	http.SetCookie(w, f.txnCookie(txn))
	http.Redirect(w, r, f.oauthCfg.AuthCodeURL(state,
		oauth2.SetAuthURLParam("nonce", nonce),
		oauth2.SetAuthURLParam("code_challenge", challenge),
		oauth2.SetAuthURLParam("code_challenge_method", "S256"),
	), http.StatusFound)
}

// callbackHandler completes the flow: transaction-cookie binding, state
// check, then either the provider's denial or the code exchange under PKCE,
// ID-token verification, nonce check, and authorization before any session
// is minted. Every failure renders without a session, and a validated
// denial consumes its pending entry so it does not hold a slot until the
// TTL expires.
func (f *oidcFlow) callbackHandler(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	denied := query.Get("error") != ""
	// The pending authorization is bound to the browser that started it:
	// without the transaction cookie this callback is not the initiator's,
	// and the state is left untouched so a cookie-less presentation cannot
	// destroy a live authorization.
	txnCookie, err := r.Cookie(oidcTxnCookieName)
	if err != nil || txnCookie.Value == "" {
		f.server.renderOIDCLoginError(w, r, "that sign-in attempt was not recognized, expired, or was already used; try again")
		return
	}
	state := query.Get("state")
	// The binding validates before the consume removes the entry: a foreign
	// transaction never reaches the exchange, and a mismatched presentation
	// leaves the initiating browser's authorization intact.
	pending, ok := f.pending.peek(state, f.now())
	if !ok {
		f.server.renderOIDCLoginError(w, r, "that sign-in attempt was not recognized, expired, or was already used; try again")
		return
	}
	if subtle.ConstantTimeCompare([]byte(txnCookie.Value), []byte(pending.txn)) != 1 {
		f.server.renderOIDCLoginError(w, r, "that sign-in attempt was not recognized, expired, or was already used; try again")
		return
	}
	pending, ok = f.pending.consume(state, f.now())
	if !ok {
		f.server.renderOIDCLoginError(w, r, "that sign-in attempt was not recognized, expired, or was already used; try again")
		return
	}
	if denied {
		// The provider's error text is never echoed. The consume above
		// freed the slot the denied attempt held, so denials do not
		// occupy pending capacity until the TTL expires.
		f.server.renderOIDCLoginError(w, r, "the identity provider did not complete the sign-in; try again")
		return
	}
	code := query.Get("code")
	if code == "" {
		f.server.renderOIDCLoginError(w, r, "the identity provider returned no authorization code; try again")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), oidcExchangeTimeout)
	defer cancel()
	// The exchange inherits the provider client's timeout and redirect
	// guard: oauth2 picks the client up from the context.
	ctx = oidc.ClientContext(ctx, f.providerClient)
	token, err := f.oauthCfg.Exchange(ctx, code, oauth2.SetAuthURLParam("code_verifier", pending.codeVerifier))
	if err != nil {
		f.server.renderOIDCLoginError(w, r, "the identity provider's token response was not accepted; try again")
		return
	}
	rawIDToken, ok := token.Extra("id_token").(string)
	if !ok {
		f.server.renderOIDCLoginError(w, r, "the identity provider returned no ID token; try again")
		return
	}
	idToken, err := f.verifier.Verify(ctx, rawIDToken)
	if err != nil {
		f.server.renderOIDCLoginError(w, r, "the identity provider's ID token was not accepted; try again")
		return
	}
	var claims struct {
		Nonce string `json:"nonce"`
	}
	if err := idToken.Claims(&claims); err != nil {
		f.server.renderOIDCLoginError(w, r, "the identity provider's ID token was not accepted; try again")
		return
	}
	if claims.Nonce == "" || pending.nonce == "" || subtle.ConstantTimeCompare([]byte(claims.Nonce), []byte(pending.nonce)) != 1 {
		f.server.renderOIDCLoginError(w, r, "the sign-in attempt failed its nonce check; try again")
		return
	}
	subject := idToken.Subject
	if subject == "" {
		f.server.renderOIDCLoginError(w, r, "the identity provider's ID token carried no subject; try again")
		return
	}
	if !f.authorized(idToken, subject) {
		// Authenticated is not automatically authorized: an identity outside
		// every allowlist gets the forbidden page, never a session.
		f.server.render(w, http.StatusForbidden, "forbidden", pageData{Title: "Forbidden"})
		return
	}
	cookie, ok := f.auth.oidcLogin(subject)
	if !ok {
		f.server.renderOIDCLoginError(w, r, "the console could not complete the sign-in; try again")
		return
	}
	// Completion clears the transaction cookie alongside the session mint.
	http.SetCookie(w, f.expiredTxnCookie())
	http.SetCookie(w, cookie)
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

// txnCookie returns the browser-held transaction cookie: HttpOnly,
// SameSite=Lax (the provider's callback is a top-level GET navigation), and
// the same Secure posture as the session cookie, scoped to the callback
// route and bounded by the pending TTL.
func (f *oidcFlow) txnCookie(value string) *http.Cookie {
	return &http.Cookie{
		Name:     oidcTxnCookieName,
		Value:    value,
		Path:     oidcCallbackPath,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   !f.auth.insecureCookies,
		MaxAge:   int(oidcPendingTTL.Seconds()),
	}
}

// expiredTxnCookie returns the clearing counterpart of txnCookie, sent when
// the flow completes.
func (f *oidcFlow) expiredTxnCookie() *http.Cookie {
	cookie := f.txnCookie("")
	cookie.Expires = f.now().Add(-time.Hour)
	cookie.MaxAge = -1
	return cookie
}

// authorized applies the configured authorization sources: the subject must
// be allowlisted when that list is non-empty, and the group claim's value
// (a string or a list of strings) must intersect the allowed groups when a
// group claim is configured.
func (f *oidcFlow) authorized(idToken *oidc.IDToken, subject string) bool {
	if len(f.allowedSubjects) > 0 && !containsString(f.allowedSubjects, subject) {
		return false
	}
	if f.groupClaim == "" {
		return true
	}
	var claims map[string]any
	if err := idToken.Claims(&claims); err != nil {
		return false
	}
	var groups []string
	switch value := claims[f.groupClaim].(type) {
	case string:
		groups = []string{value}
	case []any:
		for _, entry := range value {
			text, ok := entry.(string)
			if !ok {
				return false
			}
			groups = append(groups, text)
		}
	default:
		return false
	}
	for _, group := range groups {
		if containsString(f.allowedGroups, group) {
			return true
		}
	}
	return false
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if subtle.ConstantTimeCompare([]byte(value), []byte(want)) == 1 {
			return true
		}
	}
	return false
}

// randomOIDCToken mints 32 random bytes as hex, the shape the state, nonce,
// and session id already use.
func randomOIDCToken() (string, error) {
	buf := make([]byte, oidcRandomBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate OIDC flow token: %w", err)
	}
	return hex.EncodeToString(buf), nil
}
