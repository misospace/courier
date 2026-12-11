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
	// oidcPendingMax bounds the pending-login table: a full table refuses
	// new starts instead of evicting live authorizations.
	oidcPendingMax = 1024
	// oidcRandomBytes is the entropy of the state, nonce, and PKCE verifier.
	oidcRandomBytes = 32
)

// oidcFlow runs the authorization-code flow with PKCE against one provider.
// It owns the pending-login table and delegates session minting to the
// Authenticator, so the OIDC mode reuses the same signed session-cookie
// boundary as token mode.
type oidcFlow struct {
	provider *oidc.Provider
	verifier *oidc.IDTokenVerifier
	oauthCfg oauth2.Config
	// callbackURL is the configured external redirect URL; it equals the
	// flow's own callback route by construction.
	callbackURL string
	// allowedSubjects, groupClaim, and allowedGroups are the authorization
	// sources: a subject must be allowed, and when a group claim is
	// configured its value must intersect the allowed groups.
	allowedSubjects []string
	groupClaim      string
	allowedGroups   []string
	pending         oidcPendingStore
	auth            *Authenticator
	now             func() time.Time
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
	callback, err := parseOIDCAbsoluteURL(cfg.OIDCRedirectURL)
	if err != nil {
		return nil, fmt.Errorf("console: invalid OIDC callback URL: %w", err)
	}
	if callback.Path != oidcCallbackPath {
		return nil, fmt.Errorf("console: the OIDC callback URL path must be %s", oidcCallbackPath)
	}
	scopes, err := resolveOIDCScopes(cfg.OIDCScopes)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), oidcDiscoveryTimeout)
	defer cancel()
	provider, err := oidc.NewProvider(ctx, issuer.String())
	if err != nil {
		return nil, fmt.Errorf("console: OIDC provider discovery: %w", err)
	}
	flow := &oidcFlow{
		provider: provider,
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
		callbackURL:     cfg.OIDCRedirectURL,
		allowedSubjects: append([]string(nil), cfg.OIDCAllowedSubjects...),
		groupClaim:      cfg.OIDCGroupClaim,
		allowedGroups:   append([]string(nil), cfg.OIDCAllowedGroups...),
		auth:            a,
		now:             a.now,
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
// the nonce and PKCE verifier complete it, and the expiry bounds it.
type oidcPendingLogin struct {
	nonce        string
	codeVerifier string
	expires      time.Time
}

// oidcPendingStore tracks in-flight OIDC authorizations, keyed by state.
// It mirrors sessionStore's discipline: expiry is checked on read, every put
// sweeps the expired remainder, and a full table refuses new entries rather
// than evicting live ones — a refused start renders an error and the
// operator retries.
type oidcPendingStore struct {
	mu      sync.Mutex
	pending map[string]oidcPendingLogin
}

// put stores one pending login, sweeping expired entries first. It reports
// false when the table is still full after the sweep, so no live authorization
// is ever evicted to make room.
func (s *oidcPendingStore) put(state string, entry oidcPendingLogin, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending == nil {
		s.pending = make(map[string]oidcPendingLogin)
	}
	for held, pending := range s.pending {
		if !now.Before(pending.expires) {
			delete(s.pending, held)
		}
	}
	if len(s.pending) >= oidcPendingMax {
		return false
	}
	s.pending[state] = entry
	return true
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

// startHandler begins the flow: it mints the state, nonce, and PKCE pair,
// records the pending login, and redirects the browser to the provider's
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
		expires:      f.now().Add(oidcPendingTTL),
	}
	if !f.pending.put(state, entry, f.now()) {
		f.server.renderOIDCLoginError(w, r, "the console could not start the sign-in; try again")
		return
	}
	http.Redirect(w, r, f.oauthCfg.AuthCodeURL(state,
		oauth2.SetAuthURLParam("nonce", nonce),
		oauth2.SetAuthURLParam("code_challenge", challenge),
		oauth2.SetAuthURLParam("code_challenge_method", "S256"),
	), http.StatusFound)
}

// callbackHandler completes the flow: state check, code exchange under PKCE,
// ID-token verification, nonce check, then authorization before any session
// is minted. Every failure renders without a session.
func (f *oidcFlow) callbackHandler(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	if query.Get("error") != "" {
		// The provider's error text is never echoed: render one generic
		// message and keep the operator's browser out of the flow.
		f.server.renderOIDCLoginError(w, r, "the identity provider did not complete the sign-in; try again")
		return
	}
	state := query.Get("state")
	pending, ok := f.pending.consume(state, f.now())
	if !ok {
		f.server.renderOIDCLoginError(w, r, "that sign-in attempt was not recognized, expired, or was already used; try again")
		return
	}
	code := query.Get("code")
	if code == "" {
		f.server.renderOIDCLoginError(w, r, "the identity provider returned no authorization code; try again")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), oidcExchangeTimeout)
	defer cancel()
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
	http.SetCookie(w, cookie)
	http.Redirect(w, r, "/", http.StatusSeeOther)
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
