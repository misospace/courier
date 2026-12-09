package console

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// newThrottleTestServer builds a token-mode server without a listener and
// pins its clock so the test controls window expiry.
func newThrottleTestServer(t *testing.T, secrets *testSecrets, disable bool) (*Server, *time.Time) {
	t.Helper()
	server, err := NewServer(Config{
		Mode:                  AuthModeToken,
		SessionKey:            []byte(secrets.sessionKey),
		OperatorTokens:        [][]byte{[]byte(secrets.token)},
		DisableLoginRateLimit: disable,
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	server.auth.now = func() time.Time { return now }
	return server, &now
}

// postLoginFrom submits a login form to the handler as one client address
// and returns the recorded response.
func postLoginFrom(t *testing.T, h http.Handler, remoteAddr, token string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(url.Values{"token": {token}}.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.RemoteAddr = remoteAddr
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// newProxyThrottleTestServer is newThrottleTestServer with trusted proxy
// CIDRs configured for X-Forwarded-For trust.
func newProxyThrottleTestServer(t *testing.T, secrets *testSecrets, trustedProxies ...string) *Server {
	t.Helper()
	var nets []*net.IPNet
	for _, entry := range trustedProxies {
		_, n, err := net.ParseCIDR(entry)
		if err != nil {
			t.Fatal(err)
		}
		nets = append(nets, n)
	}
	server, err := NewServer(Config{
		Mode:           AuthModeToken,
		SessionKey:     []byte(secrets.sessionKey),
		OperatorTokens: [][]byte{[]byte(secrets.token)},
		TrustedProxies: nets,
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	server.auth.now = func() time.Time { return now }
	return server
}

// postLoginFromProxy submits a login form with an X-Forwarded-For header;
// an empty xff sends no header.
func postLoginFromProxy(t *testing.T, h http.Handler, remoteAddr, xff, token string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(url.Values{"token": {token}}.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if xff != "" {
		req.Header.Set("X-Forwarded-For", xff)
	}
	req.RemoteAddr = remoteAddr
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestLoginAttemptTrackerCountsWindows(t *testing.T) {
	start := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	var tracker loginAttemptTracker
	if got := tracker.retryAfter("10.0.0.1", start); got != 0 {
		t.Fatalf("fresh client retryAfter = %v, want 0", got)
	}
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		tracker.recordFailure("10.0.0.1", start.Add(time.Duration(i)*time.Second))
	}
	if got := tracker.retryAfter("10.0.0.1", start.Add(time.Minute)); got <= 0 || got > DefaultLoginFailureWindow {
		t.Fatalf("throttled retryAfter = %v, want inside (0, %v]", got, DefaultLoginFailureWindow)
	}
	if got := tracker.retryAfter("10.0.0.2", start); got != 0 {
		t.Fatalf("other client retryAfter = %v, want 0", got)
	}
	// Denials change nothing: waiting mid-window still recovers on the
	// original window's expiry.
	mid := start.Add(DefaultLoginFailureWindow - time.Minute)
	if got := tracker.retryAfter("10.0.0.1", mid); got != time.Minute {
		t.Fatalf("mid-window retryAfter = %v, want 1m", got)
	}
	if got := tracker.retryAfter("10.0.0.1", start.Add(DefaultLoginFailureWindow+time.Second)); got != 0 {
		t.Fatalf("expired-window retryAfter = %v, want 0", got)
	}
}

func TestLoginAttemptTrackerSuccessResets(t *testing.T) {
	start := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	var tracker loginAttemptTracker
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		tracker.recordFailure("10.0.0.1", start)
	}
	if tracker.retryAfter("10.0.0.1", start) == 0 {
		t.Fatal("limit not reached after counted failures")
	}
	tracker.reset("10.0.0.1")
	if got := tracker.retryAfter("10.0.0.1", start); got != 0 {
		t.Fatalf("post-reset retryAfter = %v, want 0", got)
	}
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		tracker.recordFailure("10.0.0.1", start)
	}
	if tracker.retryAfter("10.0.0.1", start) == 0 {
		t.Fatal("fresh failures after reset did not re-throttle")
	}
}

// TestLoginAttemptTrackerExpiredWindowResetsOnNextFailure pins that a
// window past its expiry is swept and reset, never incremented in place.
// A window incremented past expiry would keep its old start, so denies
// would never hold again: retryAfter would stay zero for every later
// failure and the client could compare tokens without bound.
func TestLoginAttemptTrackerExpiredWindowResetsOnNextFailure(t *testing.T) {
	start := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	var tracker loginAttemptTracker
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		tracker.recordFailure("10.0.0.1", start)
	}
	if tracker.retryAfter("10.0.0.1", start) == 0 {
		t.Fatal("limit not reached")
	}
	at := start.Add(DefaultLoginFailureWindow)
	if got := tracker.retryAfter("10.0.0.1", at); got != 0 {
		t.Fatalf("at-expiry retryAfter = %v, want 0", got)
	}
	tracker.recordFailure("10.0.0.1", at)
	if got := tracker.retryAfter("10.0.0.1", at); got != 0 {
		t.Fatalf("post-expiry retryAfter = %v, want 0 (fresh window holds 1)", got)
	}
	for i := 0; i < DefaultLoginFailureLimit-1; i++ {
		tracker.recordFailure("10.0.0.1", at)
	}
	if got := tracker.retryAfter("10.0.0.1", at); got != DefaultLoginFailureWindow {
		t.Fatalf("fresh-limit retryAfter = %v, want %v (expired window reset, not inherited)",
			got, DefaultLoginFailureWindow)
	}
}

func TestFailedLoginBurstReturns429(t *testing.T) {
	secrets := newTestSecrets(t)
	server, _ := newThrottleTestServer(t, secrets, false)
	h := server.Handler()
	const client = "203.0.113.5:41234"
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		rec := postLoginFrom(t, h, client, "wrong-token")
		if rec.Code != http.StatusUnauthorized || len(rec.Result().Cookies()) != 0 {
			t.Fatalf("attempt %d = %d with cookies %v, want 401 and no cookie", i+1, rec.Code, rec.Result().Cookies())
		}
	}
	rec := postLoginFrom(t, h, client, secrets.token)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("throttled login status = %d, want 429", rec.Code)
	}
	if len(rec.Result().Cookies()) != 0 {
		t.Fatal("throttled login set a cookie")
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("429 carries no Retry-After")
	}
	// The right token is refused while throttled: the attempt never
	// reaches the comparison, and the window keeps its original expiry.
	if _, err := time.ParseDuration(rec.Header().Get("Retry-After") + "s"); err != nil {
		t.Fatalf("Retry-After = %q, want a seconds value", rec.Header().Get("Retry-After"))
	}
}

func TestThrottleIsPerClient(t *testing.T) {
	secrets := newTestSecrets(t)
	server, _ := newThrottleTestServer(t, secrets, false)
	h := server.Handler()
	for i := 0; i <= DefaultLoginFailureLimit; i++ {
		postLoginFrom(t, h, "203.0.113.5:1", "wrong-token")
	}
	// Same host, different port: still one client, still throttled.
	if rec := postLoginFrom(t, h, "203.0.113.5:2", secrets.token); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("same-host login status = %d, want 429", rec.Code)
	}
	if rec := postLoginFrom(t, h, "203.0.113.6:1", secrets.token); rec.Code != http.StatusSeeOther {
		t.Fatalf("other-client login status = %d, want 303", rec.Code)
	}
}

func TestSuccessfulLoginResetsThrottle(t *testing.T) {
	secrets := newTestSecrets(t)
	server, _ := newThrottleTestServer(t, secrets, false)
	h := server.Handler()
	const client = "203.0.113.9:1"
	// Stay one failure short of the limit so the correct token can still
	// land: the throttle denies at the limit, so a success that resets
	// must arrive below it.
	for i := 0; i < DefaultLoginFailureLimit-1; i++ {
		if rec := postLoginFrom(t, h, client, "wrong-token"); rec.Code != http.StatusUnauthorized {
			t.Fatalf("pre-success attempt %d = %d, want 401", i+1, rec.Code)
		}
	}
	if rec := postLoginFrom(t, h, client, secrets.token); rec.Code != http.StatusSeeOther {
		t.Fatalf("correct login below the limit = %d, want 303", rec.Code)
	}
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		if rec := postLoginFrom(t, h, client, "wrong-token"); rec.Code != http.StatusUnauthorized {
			t.Fatalf("post-success attempt %d = %d, want 401 (counter reset)", i+1, rec.Code)
		}
	}
	if rec := postLoginFrom(t, h, client, "wrong-token"); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("re-crossed limit = %d, want 429", rec.Code)
	}
}

func TestThrottleRecoversAfterWindow(t *testing.T) {
	secrets := newTestSecrets(t)
	server, now := newThrottleTestServer(t, secrets, false)
	h := server.Handler()
	const client = "203.0.113.7:1"
	for i := 0; i <= DefaultLoginFailureLimit; i++ {
		postLoginFrom(t, h, client, "wrong-token")
	}
	*now = now.Add(DefaultLoginFailureWindow + time.Second)
	if rec := postLoginFrom(t, h, client, secrets.token); rec.Code != http.StatusSeeOther {
		t.Fatalf("post-window login status = %d, want 303", rec.Code)
	}
}

func TestLoginRateLimitDisabledFlag(t *testing.T) {
	secrets := newTestSecrets(t)
	server, _ := newThrottleTestServer(t, secrets, true)
	h := server.Handler()
	for i := 0; i < 3*DefaultLoginFailureLimit; i++ {
		rec := postLoginFrom(t, h, "203.0.113.8:1", "wrong-token")
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("disabled-throttle attempt %d = %d, want 401", i+1, rec.Code)
		}
	}
	if rec := postLoginFrom(t, h, "203.0.113.8:1", secrets.token); rec.Code != http.StatusSeeOther {
		t.Fatalf("disabled-throttle correct login = %d, want 303", rec.Code)
	}
}

func TestThrottledClientsIsolatedBehindTrustedProxy(t *testing.T) {
	secrets := newTestSecrets(t)
	server := newProxyThrottleTestServer(t, secrets, "203.0.113.2/32")
	h := server.Handler()
	for i := 0; i <= DefaultLoginFailureLimit; i++ {
		if rec := postLoginFromProxy(t, h, "203.0.113.2:5555", "203.0.200.1", "wrong-token"); rec.Code != http.StatusUnauthorized && rec.Code != http.StatusTooManyRequests {
			t.Fatalf("attempt %d = %d, want 401 or 429", i+1, rec.Code)
		}
	}
	if rec := postLoginFromProxy(t, h, "203.0.113.2:5555", "203.0.200.1", secrets.token); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("throttled client via proxy = %d, want 429", rec.Code)
	}
	if rec := postLoginFromProxy(t, h, "203.0.113.2:5555", "203.0.200.2", secrets.token); rec.Code != http.StatusSeeOther {
		t.Fatalf("other client behind same proxy = %d, want 303", rec.Code)
	}
}

func TestUnconfiguredPeerForwardedHeaderIgnored(t *testing.T) {
	secrets := newTestSecrets(t)
	server, _ := newThrottleTestServer(t, secrets, false)
	h := server.Handler()
	for i := 0; i <= DefaultLoginFailureLimit; i++ {
		postLoginFromProxy(t, h, "203.0.113.5:1", "198.51.100.7", "wrong-token")
	}
	// A different spoofed header from the same TCP peer is still its
	// bucket: the header is never read when no proxy is configured.
	if rec := postLoginFromProxy(t, h, "203.0.113.5:2", "198.51.100.99", secrets.token); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("same-peer spoofed-forward login = %d, want 429", rec.Code)
	}
	if rec := postLoginFromProxy(t, h, "203.0.113.6:1", "198.51.100.7", secrets.token); rec.Code != http.StatusSeeOther {
		t.Fatalf("other-peer login = %d, want 303", rec.Code)
	}
}

func TestMultiHopTrustedChainKeysRightmostUntrustedHop(t *testing.T) {
	secrets := newTestSecrets(t)
	server := newProxyThrottleTestServer(t, secrets, "203.0.113.2/32", "198.51.100.0/24")
	h := server.Handler()
	const chain = "198.51.100.9, 203.0.200.5, 203.0.113.2"
	for i := 0; i <= DefaultLoginFailureLimit; i++ {
		postLoginFromProxy(t, h, "203.0.113.2:7", chain, "wrong-token")
	}
	if rec := postLoginFromProxy(t, h, "203.0.113.2:7", "203.0.200.6", secrets.token); rec.Code != http.StatusSeeOther {
		t.Fatalf("client keyed off the chain = %d, want 303", rec.Code)
	}
	if rec := postLoginFromProxy(t, h, "203.0.113.2:7", chain, secrets.token); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("original-chain login = %d, want 429", rec.Code)
	}
}

func TestMalformedForwardedHeaderFallsBackToPeer(t *testing.T) {
	secrets := newTestSecrets(t)
	server := newProxyThrottleTestServer(t, secrets, "203.0.113.2/32")
	h := server.Handler()
	for i := 0; i <= DefaultLoginFailureLimit; i++ {
		postLoginFromProxy(t, h, "203.0.113.2:9", "bogus", "wrong-token")
	}
	if rec := postLoginFromProxy(t, h, "203.0.113.2:9", "", secrets.token); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("no-header login after malformed-header failures = %d, want 429", rec.Code)
	}
}

// postLoginFromProxyFields submits a login form carrying one
// X-Forwarded-For field per entry, as a chain of proxies each appending
// its own field would.
func postLoginFromProxyFields(t *testing.T, h http.Handler, remoteAddr string, fields []string, token string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(url.Values{"token": {token}}.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	for _, field := range fields {
		req.Header.Add("X-Forwarded-For", field)
	}
	req.RemoteAddr = remoteAddr
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// TestConcurrentFailedLoginsStayAtTheLimit is the check/use regression
// (#889 review): with the limit not yet reached, arbitrarily many
// concurrent requests must not all pass the retry check and reach the
// token comparison before any records its failure. The loginHold hook
// observes the critical section from the inside: at most one request may
// be in it at a time, and across a burst exactly the limit may answer 401
// (every wrong-token answer is a comparison) while the rest are refused
// before comparing.
func TestConcurrentFailedLoginsStayAtTheLimit(t *testing.T) {
	secrets := newTestSecrets(t)
	server, _ := newThrottleTestServer(t, secrets, false)
	var inside, peak atomic.Int64
	server.auth.loginHold = func(string) {
		n := inside.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		runtime.Gosched()
		inside.Add(-1)
	}
	h := server.Handler()
	const goroutines = 4 * DefaultLoginFailureLimit
	const rounds = 8
	for round := 0; round < rounds; round++ {
		client := fmt.Sprintf("203.0.%d.5:1", round)
		start := make(chan struct{})
		var wg sync.WaitGroup
		codes := make(chan int, goroutines)
		for i := 0; i < goroutines; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				rec := postLoginFrom(t, h, client, "wrong-token")
				codes <- rec.Code
			}()
		}
		close(start)
		wg.Wait()
		close(codes)
		var denied, refused int
		for code := range codes {
			switch code {
			case http.StatusUnauthorized:
				denied++
			case http.StatusTooManyRequests:
				refused++
			default:
				t.Fatalf("concurrent wrong-token status = %d, want 401 or 429", code)
			}
		}
		if denied != DefaultLoginFailureLimit {
			t.Fatalf("round %d: comparisons reached = %d, want exactly %d", round, denied, DefaultLoginFailureLimit)
		}
		if refused != goroutines-DefaultLoginFailureLimit {
			t.Fatalf("round %d: refused = %d, want %d", round, refused, goroutines-DefaultLoginFailureLimit)
		}
	}
	if p := peak.Load(); p != 1 {
		t.Fatalf("peak concurrent requests inside the login critical section = %d, want 1", p)
	}
}

func TestRepeatedForwardedFieldsKeyAppendedHop(t *testing.T) {
	secrets := newTestSecrets(t)
	server := newProxyThrottleTestServer(t, secrets, "203.0.113.2/32")
	h := server.Handler()
	// The attacker sends one spoofed field; the trusted proxy appends the
	// real client address in a separate field. The key must be the real
	// appended hop, so a fresh spoof cannot move the count.
	flood := func(spoof string) {
		postLoginFromProxyFields(t, h, "203.0.113.2:5", []string{spoof, "198.51.100.23"}, "wrong-token")
	}
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		flood(fmt.Sprintf("203.0.113.%d", 100+i))
	}
	rec := postLoginFromProxyFields(t, h, "203.0.113.2:5", []string{"203.0.113.250", "198.51.100.23"}, secrets.token)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("spoofed-field login behind real hop = %d, want 429", rec.Code)
	}
	if rec := postLoginFromProxyFields(t, h, "203.0.113.2:5", []string{"203.0.113.251", "198.51.100.24"}, secrets.token); rec.Code != http.StatusSeeOther {
		t.Fatalf("other real hop behind same proxy = %d, want 303", rec.Code)
	}
}

func TestForwardedHopSpellingsShareOneBucket(t *testing.T) {
	secrets := newTestSecrets(t)
	server := newProxyThrottleTestServer(t, secrets, "203.0.113.2/32")
	h := server.Handler()
	const long = "2001:0DB8:0000:0000:0000:0000:0000:0007"
	const short = "2001:db8::7"
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		postLoginFromProxy(t, h, "203.0.113.2:5", long, "wrong-token")
	}
	if rec := postLoginFromProxy(t, h, "203.0.113.2:5", short, secrets.token); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("re-spelled hop login = %d, want 429 (one bucket)", rec.Code)
	}
}

func TestCustomThrottleSettings(t *testing.T) {
	secrets := newTestSecrets(t)
	server, err := NewServer(Config{
		Mode:               AuthModeToken,
		SessionKey:         []byte(secrets.sessionKey),
		OperatorTokens:     [][]byte{[]byte(secrets.token)},
		LoginFailureLimit:  2,
		LoginFailureWindow: 2 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	server.auth.now = func() time.Time { return now }
	h := server.Handler()
	const client = "203.0.113.40:1"
	for i := 0; i < 2; i++ {
		if rec := postLoginFrom(t, h, client, "wrong-token"); rec.Code != http.StatusUnauthorized {
			t.Fatalf("custom-limit attempt %d = %d, want 401", i+1, rec.Code)
		}
	}
	rec := postLoginFrom(t, h, client, secrets.token)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("third attempt with custom limit 2 = %d, want 429", rec.Code)
	}
	if ra := rec.Header().Get("Retry-After"); ra != "120" {
		t.Fatalf("Retry-After = %q, want 120 (custom 2m window)", ra)
	}
	now = now.Add(2*time.Minute + time.Second)
	if rec := postLoginFrom(t, h, client, secrets.token); rec.Code != http.StatusSeeOther {
		t.Fatalf("post-custom-window login = %d, want 303", rec.Code)
	}
}

func TestThrottleSettingsValidation(t *testing.T) {
	secrets := newTestSecrets(t)
	base := Config{
		Mode:           AuthModeToken,
		SessionKey:     []byte(secrets.sessionKey),
		OperatorTokens: [][]byte{[]byte(secrets.token)},
	}
	for _, cfg := range []Config{
		withThrottle(base, -1, 0),
		withThrottle(base, 0, -time.Second),
		withThrottle(base, maxLoginFailureLimit+1, 0),
		withThrottle(base, 0, maxLoginFailureWindow+time.Hour),
		withThrottle(base, 0, time.Millisecond),
	} {
		if _, err := NewServer(cfg); err == nil {
			t.Fatalf("out-of-range throttle settings (limit %d, window %v) were accepted", cfg.LoginFailureLimit, cfg.LoginFailureWindow)
		}
	}
	for _, cfg := range []Config{
		withThrottle(base, 1, time.Second),
		withThrottle(base, maxLoginFailureLimit, maxLoginFailureWindow),
	} {
		if _, err := NewServer(cfg); err != nil {
			t.Fatalf("bounded throttle settings (limit %d, window %v) rejected: %v", cfg.LoginFailureLimit, cfg.LoginFailureWindow, err)
		}
	}
}

func withThrottle(base Config, limit int, window time.Duration) Config {
	cfg := base
	cfg.LoginFailureLimit = limit
	cfg.LoginFailureWindow = window
	return cfg
}

// TestThrottledLoginRendersTheFormAgain pins the throttled answer: 429 and
// Retry-After stay, and the form re-renders with the wait instead of a bare
// plain-text error a browser has to navigate back from.
func TestThrottledLoginRendersTheFormAgain(t *testing.T) {
	secrets := newTestSecrets(t)
	server, _ := newThrottleTestServer(t, secrets, false)
	h := server.Handler()
	const client = "203.0.113.70:1"
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		if rec := postLoginFrom(t, h, client, "wrong-token"); rec.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d = %d, want 401", i+1, rec.Code)
		}
	}
	rec := postLoginFrom(t, h, client, secrets.token)
	cookies := rec.Result().Cookies()
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("throttled login status = %d, want 429", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("429 carries no Retry-After")
	}
	if len(cookies) != 0 {
		t.Fatal("throttled login set a cookie")
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("throttled Content-Type = %q, want an HTML page", ct)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `action="/login"`) || !strings.Contains(body, `name="token"`) {
		t.Fatalf("throttled page lost the login form")
	}
	if !strings.Contains(body, "Try again in") {
		t.Fatal("throttled page states no wait")
	}
}

// TestLoginLocksSerializeOneClientOnly is the sharding counterpart of
// TestConcurrentFailedLoginsStayAtTheLimit: a login held inside the critical
// section for one client key must not delay another key's exchange.
func TestLoginLocksSerializeOneClientOnly(t *testing.T) {
	secrets := newTestSecrets(t)
	server, _ := newThrottleTestServer(t, secrets, false)
	heldKey, otherKey := distinctShardClientKeys(t, server.auth)
	heldHost := clientKeyOf(t, heldKey)
	entered, release := make(chan struct{}), make(chan struct{})
	server.auth.loginHold = func(key string) {
		if key != heldHost {
			return
		}
		close(entered)
		<-release
	}
	h := server.Handler()
	held := make(chan struct{})
	go func() {
		defer close(held)
		postLoginFrom(t, h, heldKey, "wrong-token")
	}()
	<-entered
	other := make(chan int, 1)
	go func() {
		other <- postLoginFrom(t, h, otherKey, secrets.token).Code
	}()
	var once sync.Once
	wait := func() { once.Do(func() { close(release) }); <-held }
	defer wait()
	select {
	case code := <-other:
		if code != http.StatusSeeOther {
			t.Fatalf("other-client login = %d, want 303", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a login for another client key waited on the held critical section")
	}
	wait()
}

// distinctShardClientKeys returns two remote addresses whose client keys land
// in different login shards. The keys drop the port the way loginClientKey
// does, so the helper compares what the handler actually keys on.
func distinctShardClientKeys(t *testing.T, a *Authenticator) (string, string) {
	t.Helper()
	const first = "203.0.113.10:1"
	for i := 0; i < 4*loginLockShards; i++ {
		candidate := fmt.Sprintf("203.0.114.%d:1", i)
		if a.loginLock(clientKeyOf(t, first)) != a.loginLock(clientKeyOf(t, candidate)) {
			return first, candidate
		}
	}
	t.Fatal("no client key landed in a different login shard")
	return "", ""
}

// clientKeyOf is the host part loginClientKey keys on for a remote address.
func clientKeyOf(t *testing.T, remoteAddr string) string {
	t.Helper()
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		t.Fatal(err)
	}
	return host
}

func TestLoginAttemptTrackerBoundsTrackedClients(t *testing.T) {
	start := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	var tracker loginAttemptTracker
	for i := 0; i < maxLoginTrackedClients+50; i++ {
		tracker.recordFailure(fmt.Sprintf("10.0.%d.%d", i/256, i%256), start)
	}
	tracker.mu.Lock()
	size := len(tracker.attempts)
	tracker.mu.Unlock()
	if size > maxLoginTrackedClients {
		t.Fatalf("tracked clients = %d, want <= %d", size, maxLoginTrackedClients)
	}
}

// TestLoginAttemptTrackerRefusesNewClientsWhenFull is the #966 unit
// regression: a full table refuses new client keys instead of evicting
// arbitrary live windows. The throttled key keeps its original window and
// recovers on its expiry. The untracked clients of a full table share one
// overflow budget: it pays the limit of failures once, then refuses every
// untracked key until the window ends.
func TestLoginAttemptTrackerRefusesNewClientsWhenFull(t *testing.T) {
	start := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	var tracker loginAttemptTracker
	const victim = "203.0.113.5"
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		tracker.recordFailure(victim, start)
	}
	if tracker.retryAfter(victim, start) == 0 {
		t.Fatal("victim not throttled below capacity")
	}
	for i := 0; i < maxLoginTrackedClients-1; i++ {
		tracker.recordFailure(sprayKey(i), start)
	}
	tracker.mu.Lock()
	size := len(tracker.attempts)
	tracker.mu.Unlock()
	if size != maxLoginTrackedClients {
		t.Fatalf("tracked clients after spray = %d, want exactly %d", size, maxLoginTrackedClients)
	}
	if got := tracker.retryAfter(victim, start.Add(DefaultLoginFailureWindow-time.Minute)); got != time.Minute {
		t.Fatalf("post-spray retryAfter = %v, want 1m (the original window still denies)", got)
	}
	const fresh, other = "198.51.100.7", "198.51.100.8"
	if got := tracker.retryAfter(fresh, start); got != 0 {
		t.Fatalf("untracked retryAfter on an unspent budget = %v, want 0", got)
	}
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		tracker.recordFailure(fresh, start)
	}
	if got := tracker.retryAfter(fresh, start); got != DefaultLoginFailureWindow {
		t.Fatalf("untracked retryAfter once spent = %v, want %v", got, DefaultLoginFailureWindow)
	}
	if got := tracker.retryAfter(other, start.Add(DefaultLoginFailureWindow-time.Minute)); got != time.Minute {
		t.Fatalf("other untracked retryAfter = %v, want 1m (the refusal is shared)", got)
	}
	if got := tracker.retryAfter(sprayKey(0), start); got != 0 {
		t.Fatalf("tracked sub-limit retryAfter = %v, want 0 (overflow denies no tracked key)", got)
	}
	if got := tracker.retryAfter(other, start.Add(DefaultLoginFailureWindow+time.Second)); got != 0 {
		t.Fatalf("post-window untracked retryAfter = %v, want 0", got)
	}
	if got := tracker.retryAfter(victim, start.Add(DefaultLoginFailureWindow+time.Second)); got != 0 {
		t.Fatalf("post-window retryAfter = %v, want 0", got)
	}
	// The swept table admits tracked keys again: one failure opens the
	// key's own window, not the shared one.
	tracker.recordFailure(other, start.Add(DefaultLoginFailureWindow+time.Second))
	if got := tracker.retryAfter(fresh, start.Add(DefaultLoginFailureWindow+time.Second)); got != 0 {
		t.Fatalf("recovered untracked retryAfter = %v, want 0", got)
	}
	tracker.mu.Lock()
	size = len(tracker.attempts)
	tracker.mu.Unlock()
	if size != 1 {
		t.Fatalf("tracked clients after expiry = %d, want 1", size)
	}
}

// sprayKey is one distinct address of an address spray.
func sprayKey(i int) string {
	return fmt.Sprintf("10.%d.%d.%d", (i/65536)%256, (i/256)%256, i%256)
}

// TestLoginAttemptTrackerOverflowBudgetSurvivesRefill pins the documented
// overflow posture: the shared window is not reset when the table frees
// slots. A table that expires and re-fills inside the window keeps the
// budget already spent, so untracked keys are refused to the window's end.
func TestLoginAttemptTrackerOverflowBudgetSurvivesRefill(t *testing.T) {
	start := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	var tracker loginAttemptTracker
	for i := 0; i < maxLoginTrackedClients; i++ {
		tracker.recordFailure(sprayKey(i), start.Add(-10*time.Minute))
	}
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		tracker.recordFailure("198.51.100.7", start)
	}
	// The first table expires five minutes later; a fresh spray refills it
	// inside the overflow window opened above.
	refill := start.Add(6 * time.Minute)
	for i := 0; i < maxLoginTrackedClients; i++ {
		tracker.recordFailure(sprayKey(5000+i), refill)
	}
	if got := tracker.retryAfter("198.51.100.8", refill); got != DefaultLoginFailureWindow-6*time.Minute {
		t.Fatalf("post-refill untracked retryAfter = %v, want %v (the spent budget carries)",
			got, DefaultLoginFailureWindow-6*time.Minute)
	}
	if got := tracker.retryAfter("198.51.100.8", start.Add(DefaultLoginFailureWindow+time.Second)); got != 0 {
		t.Fatalf("post-window untracked retryAfter = %v, want 0", got)
	}
}

// TestLoginAttemptTrackerFullTableAdmitsAtEarliestExpiry pins the full
// table's answer around staggered expiries: an untracked client is refused
// while every window is live, admitted the instant the earliest window
// expires, and refused again once a refill fills the table inside the
// spent overflow window.
func TestLoginAttemptTrackerFullTableAdmitsAtEarliestExpiry(t *testing.T) {
	start := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	var tracker loginAttemptTracker
	for i := 0; i < maxLoginTrackedClients; i++ {
		tracker.recordFailure(sprayKey(i), start.Add(time.Duration(i)*time.Millisecond))
	}
	const fresh = "198.51.100.7"
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		tracker.recordFailure(fresh, start.Add(time.Minute))
	}
	near := start.Add(DefaultLoginFailureWindow - time.Second)
	if got := tracker.retryAfter("198.51.100.8", near); got == 0 {
		t.Fatal("untracked client admitted while every window is live")
	}
	// The earliest windows' expiry instant frees slots: untracked
	// failures land in their own windows again.
	first := start.Add(DefaultLoginFailureWindow + time.Second)
	tracker.recordFailure("198.51.100.8", first)
	if got := tracker.retryAfter("198.51.100.9", first); got != 0 {
		t.Fatalf("untracked retryAfter after the earliest expiry = %v, want 0", got)
	}
	tracker.mu.Lock()
	size := len(tracker.attempts)
	tracker.mu.Unlock()
	for i := 0; size+i < maxLoginTrackedClients; i++ {
		tracker.recordFailure(sprayKey(5000+i), first)
	}
	if got := tracker.retryAfter("198.51.100.11", first); got == 0 {
		t.Fatal("refilled table admits untracked failures inside the spent window")
	}
}

func BenchmarkRetryAfterUntrackedFullTable(b *testing.B) {
	start := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	var tracker loginAttemptTracker
	for i := 0; i < maxLoginTrackedClients; i++ {
		tracker.recordFailure(sprayKey(i), start)
	}
	keys := make([]string, 251)
	for i := range keys {
		keys[i] = fmt.Sprintf("192.0.2.%d", i)
	}
	now := start.Add(time.Minute)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tracker.retryAfter(keys[i%len(keys)], now)
	}
}

// TestSprayCannotResetThrottledClientWindow is the #966 handler regression:
// a spray that fills the bounded table keeps its guesses bounded and cannot
// reset a throttled client's window. Synthetic addresses fill the table
// exactly (each admitted with 401); one further fresh address may spend only
// the shared overflow budget of wrong-token comparisons — 401s up to the
// limit, then 429 — while fullness alone still admits a correct token. The
// victim keeps its window: no sixth comparison, and Retry-After stays the
// original 900. No assertion here depends on map iteration order, so the
// regression fails deterministically against any code that leaves overflow
// guesses unbounded.
func TestSprayCannotResetThrottledClientWindow(t *testing.T) {
	secrets := newTestSecrets(t)
	server, _ := newThrottleTestServer(t, secrets, false)
	h := server.Handler()
	const victim = "203.0.113.5:1"
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		if rec := postLoginFrom(t, h, victim, "wrong-token"); rec.Code != http.StatusUnauthorized {
			t.Fatalf("victim attempt %d = %d, want 401", i+1, rec.Code)
		}
	}
	// The victim's window plus maxLoginTrackedClients-1 fresh windows fill
	// the table, and every admission still answers on its own count.
	for i := 0; i < maxLoginTrackedClients-1; i++ {
		rec := postLoginFrom(t, h, sprayKey(i)+":1", "wrong-token")
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("spray %d = %d, want 401 while capacity remains", i, rec.Code)
		}
	}
	// Full table, unspent budget: a correct token from an address nobody
	// tracks still exchanges a session. Fullness alone denies nobody.
	rec := postLoginFrom(t, h, "198.51.100.10:1", secrets.token)
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("correct token from an untracked address = %d, want 303", rec.Code)
	}
	// The table is full: one fresh address gets only the shared overflow
	// budget of wrong-token comparisons, then 429 for the window's rest.
	const fresh = "198.51.100.9:1"
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		rec := postLoginFrom(t, h, fresh, "wrong-token")
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("overflow attempt %d = %d, want 401 while the shared budget lasts", i+1, rec.Code)
		}
	}
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		rec := postLoginFrom(t, h, fresh, "wrong-token")
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("overflow attempt %d = %d, want 429 once the budget is spent", DefaultLoginFailureLimit+i+1, rec.Code)
		}
	}
	// The spent budget refuses every untracked address, correct token
	// included, while it lasts.
	rec = postLoginFrom(t, h, "198.51.100.11:1", secrets.token)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("correct token after the budget is spent = %d, want 429", rec.Code)
	}
	// The victim's own window survives the spray: refused before the
	// comparison, no sixth 401, and Retry-After unchanged.
	if rec := postLoginFrom(t, h, victim, "wrong-token"); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("victim wrong-token after the spray = %d, want 429 (no sixth comparison)", rec.Code)
	}
	rec = postLoginFrom(t, h, victim, secrets.token)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("victim correct-token after the spray = %d, want 429", rec.Code)
	}
	if ra := rec.Header().Get("Retry-After"); ra != "900" {
		t.Fatalf("victim Retry-After = %q, want 900 (window not reset)", ra)
	}
}

// postLoginAsSession submits a login form carrying a session cookie and a CSRF
// value, the way a signed-in browser does.
func postLoginAsSession(t *testing.T, h http.Handler, remoteAddr, session, csrf, token string) *httptest.ResponseRecorder {
	t.Helper()
	body := url.Values{"token": {token}, "csrf": {csrf}}
	req := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(body.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Cookie", session)
	req.RemoteAddr = remoteAddr
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// sessionForClient signs one client in and returns its session cookie header
// with the CSRF token that session accepts.
func sessionForClient(t *testing.T, h http.Handler, server *Server, remoteAddr string, secrets *testSecrets) (string, string) {
	t.Helper()
	rec := postLoginFrom(t, h, remoteAddr, secrets.token)
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("bootstrap login = %d, want 303", rec.Code)
	}
	cookies := rec.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatalf("bootstrap login set %d cookies, want 1", len(cookies))
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.AddCookie(cookies[0])
	sessionID, ok := server.auth.SessionFromRequest(req)
	if !ok {
		t.Fatal("bootstrap session cookie not accepted")
	}
	return cookies[0].String(), csrfToken(server.auth.key, sessionID)
}

// TestThrottleAnswersBeforeTheCSRFCheck pins which of the two gates answers a
// signed-in request that is both throttled and carries a bad CSRF token: the
// throttle, so 429 rather than 403. A bad CSRF token below the limit is still
// 403, still costs no attempt, and a verified one still mints a session.
func TestThrottleAnswersBeforeTheCSRFCheck(t *testing.T) {
	secrets := newTestSecrets(t)
	server, _ := newThrottleTestServer(t, secrets, false)
	h := server.Handler()
	const client = "203.0.113.90:1"
	// The session's own CSRF token is deliberately not sent here.
	session, _ := sessionForClient(t, h, server, client, secrets)

	if rec := postLoginAsSession(t, h, client, session, "not-the-csrf-token", "wrong-token"); rec.Code != http.StatusForbidden {
		t.Fatalf("bad-CSRF login = %d, want 403", rec.Code)
	} else if len(rec.Result().Cookies()) != 0 {
		t.Fatal("bad-CSRF login set a cookie")
	}
	// The refusal counted nothing: the whole limit of wrong tokens is still
	// available and answers 401.
	for i := 0; i < DefaultLoginFailureLimit; i++ {
		if rec := postLoginFrom(t, h, client, "wrong-token"); rec.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d after a CSRF refusal = %d, want 401", i+1, rec.Code)
		}
	}
	// Throttled now, so the retry check answers first and the bad CSRF
	// token never reaches the gate.
	rec := postLoginAsSession(t, h, client, session, "not-the-csrf-token", secrets.token)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("throttled bad-CSRF login = %d, want 429", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("throttled bad-CSRF login carries no Retry-After")
	}
	if len(rec.Result().Cookies()) != 0 {
		t.Fatal("throttled bad-CSRF login set a cookie")
	}
}

// TestSessionWithVerifiedCSRFMayReLogin is the other half of the gate: below
// the limit, a signed-in request carrying its session's CSRF token still
// exchanges a correct token for a new session.
func TestSessionWithVerifiedCSRFMayReLogin(t *testing.T) {
	secrets := newTestSecrets(t)
	server, _ := newThrottleTestServer(t, secrets, false)
	h := server.Handler()
	const client = "203.0.113.91:1"
	session, csrf := sessionForClient(t, h, server, client, secrets)
	rec := postLoginAsSession(t, h, client, session, csrf, secrets.token)
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("verified-CSRF login = %d, want 303", rec.Code)
	}
	if len(rec.Result().Cookies()) == 0 {
		t.Fatal("verified-CSRF login set no new session cookie")
	}
}
