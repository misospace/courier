package console

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

// sessionCookieName is the console's session cookie. The value is
// "<session id>.<hex hmac>" — the id is meaningless without its signature.
const sessionCookieName = "courier_console_session"

// sessionTTL bounds a login session; a signed cookie older than this is
// refused even if the signature verifies.
const sessionTTL = 12 * time.Hour

// sessionIDBytes is the entropy of a session id.
const sessionIDBytes = 32

// sessionRecord is one live session: its expiry and the operator identity
// the session carries. Token sessions hold the empty identity; Identity
// keeps answering "operator" for them.
type sessionRecord struct {
	expires  time.Time
	identity string
}

// sessionStore tracks live sessions, keyed by the id the cookie carries and
// valued by expiry and identity. Sessions are deliberately not durable — a
// console restart signs everyone out, which is the honest behavior for a
// scaffold with no persistence layer. Expiry is checked on read, so a
// session that outlives its TTL is refused and reaped on the next request
// rather than kept alive by a timer; every put also sweeps the expired
// remainder.
type sessionStore struct {
	mu       sync.Mutex
	sessions map[string]sessionRecord
}

func (s *sessionStore) put(id, identity string, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sessions == nil {
		s.sessions = make(map[string]sessionRecord)
	}
	// Reap every expired session here, not only the one a stale cookie
	// re-presents: logins mint entries no other code path removes, so the
	// sweep is what keeps the map bounded by live sessions.
	for held, record := range s.sessions {
		if now.After(record.expires) {
			delete(s.sessions, held)
		}
	}
	s.sessions[id] = sessionRecord{expires: now.Add(sessionTTL), identity: identity}
}

func (s *sessionStore) get(id string, now time.Time) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.sessions[id]
	if !ok {
		return "", false
	}
	if now.After(record.expires) {
		delete(s.sessions, id)
		return "", false
	}
	return record.identity, true
}

func (s *sessionStore) delete(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.sessions, id)
}

// The failed-login throttle bounds brute-force guesses against the shared
// operator token: wrong guesses stay cheap for the console but must not be
// free for the client.
const (
	// DefaultLoginFailureLimit is how many wrong token attempts one client
	// may make per window before POST /login is refused outright.
	DefaultLoginFailureLimit = 5
	// DefaultLoginFailureWindow is the fixed window a client's failure
	// count lives in. Fixed-window recovery is deterministic: a throttled
	// client is admitted again no later than one window after the
	// failure that opened its window, and denied attempts change nothing.
	DefaultLoginFailureWindow = 15 * time.Minute
	// maxLoginTrackedClients bounds the table's live windows: a full
	// table admits no new client key and counts its failures into one
	// shared overflow window instead of evicting tracked ones (#966).
	maxLoginTrackedClients = 1024

	maxLoginFailureLimit  = 1000
	minLoginFailureWindow = time.Second
	maxLoginFailureWindow = 24 * time.Hour
)

// loginAttemptTracker counts wrong token attempts per client key. Like
// sessionStore it sweeps expired entries on every write instead of running
// a timer, and the map stays bounded because a full table admits no new
// client key rather than evicting live windows; the failures of keys it
// cannot track share one overflow window instead (#966).
type loginAttemptTracker struct {
	mu       sync.Mutex
	attempts map[string]loginWindow
	// nextExpiry is the earliest instant a live window can expire as of
	// the last sweep or admission, so a full table answers tableFull
	// without rescanning until then. reset deletes windows, which can only
	// move the true earliest later, so it leaves the bound valid.
	nextExpiry time.Time
	// overflow counts the wrong attempts of client keys a full table
	// cannot track, so overflow guesses stay bounded instead of free.
	// The window lives for its full period even when the table frees
	// slots: a re-fill inside it inherits the budget already spent.
	overflow loginWindow
	// limit and window carry the configured posture; zero resolves to the
	// defaults.
	limit  int
	window time.Duration
}

func (t *loginAttemptTracker) posture() (int, time.Duration) {
	limit, window := t.limit, t.window
	if limit == 0 {
		limit = DefaultLoginFailureLimit
	}
	if window == 0 {
		window = DefaultLoginFailureWindow
	}
	return limit, window
}

// loginWindow is one client's counted failures and the window they started
// in.
type loginWindow struct {
	count int
	start time.Time
}

// denies reports whether the window holds the limit of failures and has
// not yet expired — exactly when its client must wait. The zero window
// denies nobody.
func (w loginWindow) denies(now time.Time, limit int, window time.Duration) bool {
	return w.count >= limit && now.Before(w.start.Add(window))
}

// retryAfter returns how long the client key must wait before its next
// token attempt, or zero when the attempt may proceed. A key the full
// table does not track answers to the shared overflow window: uncounted
// clients must not reach unlimited token comparisons (#966).
func (t *loginAttemptTracker) retryAfter(key string, now time.Time) time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	limit, window := t.posture()
	entry, ok := t.attempts[key]
	if !ok {
		if !t.tableFull(now, window) || !t.overflow.denies(now, limit, window) {
			return 0
		}
		return t.overflow.start.Add(window).Sub(now)
	}
	if entry.denies(now, limit, window) {
		return entry.start.Add(window).Sub(now)
	}
	return 0
}

// tableFull reports whether the table holds maxLoginTrackedClients live
// windows. Expired entries no longer deny, so a full map must sweep before
// it may deny an untracked client: a freed slot admits new keys again.
// While no live window can yet have expired, nextExpiry answers this
// without rescanning the whole map on the login path.
func (t *loginAttemptTracker) tableFull(now time.Time, window time.Duration) bool {
	if len(t.attempts) < maxLoginTrackedClients {
		return false
	}
	if now.Before(t.nextExpiry) {
		return true
	}
	t.sweep(now, window)
	return len(t.attempts) >= maxLoginTrackedClients
}

// sweep drops windows that no longer deny — the same instant retryAfter
// stops denying, so a swept key and its bucket reset together — and records
// the survivors' earliest expiry in nextExpiry. Callers hold t.mu.
func (t *loginAttemptTracker) sweep(now time.Time, window time.Duration) {
	var earliest time.Time
	for held, entry := range t.attempts {
		expiry := entry.start.Add(window)
		if !now.Before(expiry) {
			delete(t.attempts, held)
			continue
		}
		if earliest.IsZero() || expiry.Before(earliest) {
			earliest = expiry
		}
	}
	t.nextExpiry = earliest
}

// recordFailure counts one wrong token attempt for the client key, opening
// a fresh window when the client's previous one has expired. A full table
// admits nothing new: no live window is evicted to make room, because an
// entry's presence is what denies and evicting one hands a throttled client
// its budget back. The failure instead counts into one shared overflow
// window, so the untracked clients of a full table share a bounded guess
// budget instead of comparing for free (#966).
func (t *loginAttemptTracker) recordFailure(key string, now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	_, window := t.posture()
	if t.attempts == nil {
		t.attempts = make(map[string]loginWindow)
	}
	// Expired means "no longer denies", the same instant retryAfter
	// stops denying, so a swept key and its bucket reset together.
	t.sweep(now, window)
	if entry, ok := t.attempts[key]; ok {
		entry.count++
		t.attempts[key] = entry
		return
	}
	if len(t.attempts) >= maxLoginTrackedClients {
		if now.Before(t.overflow.start.Add(window)) {
			t.overflow.count++
		} else {
			t.overflow = loginWindow{count: 1, start: now}
		}
		return
	}
	t.attempts[key] = loginWindow{count: 1, start: now}
	if expiry := now.Add(window); t.nextExpiry.IsZero() || expiry.Before(t.nextExpiry) {
		t.nextExpiry = expiry
	}
}

// reset drops the client key's counted failures. A successful login is the
// proof the client is not brute-forcing, whatever it did before.
func (t *loginAttemptTracker) reset(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.attempts, key)
}

// Authenticator implements the console's one authorization model: every
// authenticated identity is an operator. It owns the mode selection, the
// accepted operator tokens, the session store, and the failed-login
// throttle.
type Authenticator struct {
	mode          AuthMode
	trustedHeader string
	tokens        [][]byte
	key           []byte
	sessions      sessionStore
	attempts      loginAttemptTracker
	// loginLocks guard the login critical section (see loginAttempt):
	// without them two requests sharing a client key could both observe a
	// sub-limit count and both reach the comparison. They are sharded by
	// client key so a flood from one client delays only the clients sharing
	// its shard.
	loginLocks [loginLockShards]sync.Mutex
	// insecureCookies is the explicit opt-out of the Secure cookie
	// posture (see Config.InsecureCookies). The zero value is the secure
	// posture.
	insecureCookies bool
	// throttleDisabled is the explicit opt-out of the failed-login
	// throttle (see Config.DisableLoginRateLimit). The zero value is the
	// throttled posture.
	throttleDisabled bool
	// now is the clock; tests pin it.
	now func() time.Time
	// loginHold is a test-only rendezvous inside the login critical
	// section, used to observe its concurrency; nil in production.
	loginHold func(key string)
}

// newAuthenticator builds the authenticator from the server configuration,
// failing closed on an incomplete or unknown mode.
func newAuthenticator(cfg Config) (*Authenticator, error) {
	if cfg.LoginFailureLimit != 0 && (cfg.LoginFailureLimit < 1 || cfg.LoginFailureLimit > maxLoginFailureLimit) {
		return nil, fmt.Errorf("console: LoginFailureLimit %d is outside 1..%d", cfg.LoginFailureLimit, maxLoginFailureLimit)
	}
	if cfg.LoginFailureWindow != 0 && (cfg.LoginFailureWindow < minLoginFailureWindow || cfg.LoginFailureWindow > maxLoginFailureWindow) {
		return nil, fmt.Errorf("console: LoginFailureWindow %s is outside %s..%s", cfg.LoginFailureWindow, minLoginFailureWindow, maxLoginFailureWindow)
	}
	a := &Authenticator{
		mode:             cfg.Mode,
		trustedHeader:    cfg.TrustedHeader,
		tokens:           cfg.OperatorTokens,
		key:              cfg.SessionKey,
		insecureCookies:  cfg.InsecureCookies,
		throttleDisabled: cfg.DisableLoginRateLimit,
		attempts: loginAttemptTracker{
			limit:  cfg.LoginFailureLimit,
			window: cfg.LoginFailureWindow,
		},
		now: time.Now,
	}
	switch cfg.Mode {
	case AuthModeToken:
		if len(a.key) == 0 {
			return nil, fmt.Errorf("token mode requires a session key")
		}
		if len(a.tokens) == 0 {
			return nil, fmt.Errorf("token mode requires at least one operator token")
		}
	case AuthModeHeader:
		if a.trustedHeader == "" {
			return nil, fmt.Errorf("header mode requires a trusted header name")
		}
		a.key = nil
	case AuthModeOIDC:
		if len(a.key) == 0 {
			return nil, fmt.Errorf("oidc mode requires a session key")
		}
		if cfg.OIDCIssuerURL == "" || cfg.OIDCClientID == "" || len(cfg.OIDCClientSecret) == 0 || cfg.OIDCRedirectURL == "" {
			return nil, fmt.Errorf("oidc mode requires an issuer URL, client id, client secret, and callback URL")
		}
		if cfg.OIDCGroupClaim != "" && len(cfg.OIDCAllowedGroups) == 0 {
			return nil, fmt.Errorf("oidc mode: a group claim requires allowed groups")
		}
		if len(cfg.OIDCAllowedSubjects) == 0 && cfg.OIDCGroupClaim == "" {
			return nil, fmt.Errorf("oidc mode requires an authorization source: allowed subjects, or a group claim with allowed groups")
		}
	default:
		return nil, fmt.Errorf("unknown auth mode %q", cfg.Mode)
	}
	return a, nil
}

// IsOperator is the console's single authorization seam: the console serves
// authenticated operators only and has no per-user roles table. Today it
// returns true for any authenticated identity; a future per-identity policy
// lands here and nowhere else.
func IsOperator(identity string) bool {
	return identity != ""
}

// Identity returns the authenticated operator identity for the request, and
// the session id when one exists (token and oidc modes). An absent or forged
// identity is unauthenticated.
func (a *Authenticator) Identity(r *http.Request) (identity, sessionID string, ok bool) {
	switch a.mode {
	case AuthModeToken:
		sessionID, ok = a.SessionFromRequest(r)
		if !ok {
			return "", "", false
		}
		return "operator", sessionID, true
	case AuthModeHeader:
		identity = r.Header.Get(a.trustedHeader)
		if !IsOperator(identity) {
			return "", "", false
		}
		return identity, "", true
	case AuthModeOIDC:
		sessionID, ok := a.SessionFromRequest(r)
		if !ok {
			return "", "", false
		}
		identity, _ = a.sessions.get(sessionID, a.now())
		return identity, sessionID, true
	default:
		return "", "", false
	}
}

// sessionAndIdentity is Identity's two-value form for handlers that care
// only about whether the request is authenticated.
func (a *Authenticator) sessionAndIdentity(r *http.Request) (sessionID string, ok bool) {
	_, sessionID, ok = a.Identity(r)
	return sessionID, ok
}

// loginResult distinguishes the outcomes of a throttled login exchange.
type loginResult int

const (
	loginAccepted loginResult = iota
	// loginThrottled means the token was never compared: the client's own
	// window holds the limit, or the table is full and the shared overflow
	// window for untracked clients holds it.
	loginThrottled
	// loginCSRFRejected means the request carried a session whose CSRF
	// token did not verify; the token was never compared and no failure
	// was counted.
	loginCSRFRejected
	// loginBadToken means the token did not match; one failure was
	// counted for the client.
	loginBadToken
)

// loginLockShards bounds the number of login critical sections. One client
// key always maps to the same shard, so a key's attempts stay serialized
// while unrelated logins contend only within a shard.
const loginLockShards = 64

// loginLock returns the shard guarding the client key's login exchange.
func (a *Authenticator) loginLock(key string) *sync.Mutex {
	var hash uint32 = 2166136261
	for i := 0; i < len(key); i++ {
		hash = (hash ^ uint32(key[i])) * 16777619
	}
	return &a.loginLocks[hash%loginLockShards]
}

// loginAttempt exchanges a token for a session cookie under the failed-login
// throttle. The retry check, the CSRF gate, the token comparison, and the
// success/failure accounting run as one critical section of the client key's
// shard: a request that finds a sub-limit count records its own outcome
// before any other request sharing the client key can compare again, so no
// more than the limit of wrong tokens per window can reach the comparison.
// While the table is full, untracked keys answer to the shared overflow
// window instead; shard locks do not serialize it globally, so its bound is
// the limit plus at most one in-flight comparison per shard at the boundary.
// The retry check is first, so a throttled caller is refused before the CSRF
// gate. Rendering and unrelated requests stay outside it.
func (a *Authenticator) loginAttempt(key, token string, verifyCSRF func() bool) (loginResult, *http.Cookie, time.Duration) {
	mu := a.loginLock(key)
	mu.Lock()
	defer mu.Unlock()
	if a.loginHold != nil {
		a.loginHold(key)
	}
	if !a.throttleDisabled {
		if retry := a.attempts.retryAfter(key, a.now()); retry > 0 {
			return loginThrottled, nil, retry
		}
	}
	if verifyCSRF != nil && !verifyCSRF() {
		return loginCSRFRejected, nil, 0
	}
	cookie, ok := a.Login(token)
	if !ok {
		if !a.throttleDisabled {
			a.attempts.recordFailure(key, a.now())
		}
		return loginBadToken, nil, 0
	}
	a.attempts.reset(key)
	return loginAccepted, cookie, 0
}

// Login checks the presented operator token against the accepted set and, on
// a match, mints a session cookie. The comparison is constant-time per
// candidate; a wrong token never yields a cookie.
func (a *Authenticator) Login(token string) (*http.Cookie, bool) {
	if token == "" {
		return nil, false
	}
	presented := []byte(token)
	matched := 0
	for _, accepted := range a.tokens {
		if subtle.ConstantTimeCompare(accepted, presented) == 1 {
			matched = 1
		}
	}
	if matched == 0 {
		return nil, false
	}
	id, err := newSessionID()
	if err != nil {
		return nil, false
	}
	a.sessions.put(id, "", a.now())
	cookie := a.sessionCookie()
	cookie.Value = id + "." + a.sign(id)
	cookie.Expires = a.now().Add(sessionTTL)
	return cookie, true
}

// oidcLogin mints a session for an identity the OIDC flow already verified
// (the token's subject), carrying the same cookie posture and signing as a
// token-mode login.
func (a *Authenticator) oidcLogin(identity string) (*http.Cookie, bool) {
	if identity == "" {
		return nil, false
	}
	id, err := newSessionID()
	if err != nil {
		return nil, false
	}
	a.sessions.put(id, identity, a.now())
	cookie := a.sessionCookie()
	cookie.Value = id + "." + a.sign(id)
	cookie.Expires = a.now().Add(sessionTTL)
	return cookie, true
}

// sessionCookie returns a fresh session cookie carrying the shared posture:
// HttpOnly, SameSite=Lax, and Secure. Secure is a configured posture, never
// inferred from r.TLS: every supported deployment terminates TLS at a proxy
// whose hop to this listener is plaintext HTTP, so inference from the
// listener would leave the advertised posture permanently off
// (docs/operator-console.md). Login and its clearing counterpart must agree
// on these attributes: a browser is not guaranteed to remove a cookie whose
// attributes differ from the cookie a Set-Cookie replaces.
func (a *Authenticator) sessionCookie() *http.Cookie {
	return &http.Cookie{
		Name:     sessionCookieName,
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   !a.insecureCookies,
	}
}

// SessionFromRequest validates the request's session cookie: the signature
// must verify, the id must be live in the store, and neither may be stale.
func (a *Authenticator) SessionFromRequest(r *http.Request) (string, bool) {
	if len(a.key) == 0 {
		return "", false
	}
	cookie, err := r.Cookie(sessionCookieName)
	if err != nil {
		return "", false
	}
	id, sig, found := strings.Cut(cookie.Value, ".")
	if !found || id == "" || sig == "" {
		return "", false
	}
	if subtle.ConstantTimeCompare([]byte(a.sign(id)), []byte(sig)) != 1 {
		return "", false
	}
	if _, ok := a.sessions.get(id, a.now()); !ok {
		return "", false
	}
	return id, true
}

// Logout destroys the session the cookie names. The signature still has to
// verify: a logout is only ever a session owner's action.
func (a *Authenticator) Logout(sessionID string) {
	a.sessions.delete(sessionID)
}

// expiredCookie returns the clearing cookie sent on logout. It mirrors the
// session cookie's attributes so the browser removes the cookie it replaces.
func (a *Authenticator) expiredCookie() *http.Cookie {
	cookie := a.sessionCookie()
	cookie.Expires = a.now().Add(-time.Hour)
	cookie.MaxAge = -1
	return cookie
}

// sign returns the hex HMAC-SHA256 of the session id under the session key.
func (a *Authenticator) sign(id string) string {
	mac := hmac.New(sha256.New, a.key)
	mac.Write([]byte(id))
	return hex.EncodeToString(mac.Sum(nil))
}

// newSessionID mints a fresh random session id.
func newSessionID() (string, error) {
	buf := make([]byte, sessionIDBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate session id: %w", err)
	}
	return hex.EncodeToString(buf), nil
}
