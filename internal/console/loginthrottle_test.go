package console

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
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
	for i := 0; i < failedLoginLimit; i++ {
		tracker.recordFailure("10.0.0.1", start.Add(time.Duration(i)*time.Second))
	}
	if got := tracker.retryAfter("10.0.0.1", start.Add(time.Minute)); got <= 0 || got > loginAttemptWindow {
		t.Fatalf("throttled retryAfter = %v, want inside (0, %v]", got, loginAttemptWindow)
	}
	if got := tracker.retryAfter("10.0.0.2", start); got != 0 {
		t.Fatalf("other client retryAfter = %v, want 0", got)
	}
	// Denials change nothing: waiting mid-window still recovers on the
	// original window's expiry.
	mid := start.Add(loginAttemptWindow - time.Minute)
	if got := tracker.retryAfter("10.0.0.1", mid); got != time.Minute {
		t.Fatalf("mid-window retryAfter = %v, want 1m", got)
	}
	if got := tracker.retryAfter("10.0.0.1", start.Add(loginAttemptWindow+time.Second)); got != 0 {
		t.Fatalf("expired-window retryAfter = %v, want 0", got)
	}
}

func TestLoginAttemptTrackerSuccessResets(t *testing.T) {
	start := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	var tracker loginAttemptTracker
	for i := 0; i < failedLoginLimit; i++ {
		tracker.recordFailure("10.0.0.1", start)
	}
	if tracker.retryAfter("10.0.0.1", start) == 0 {
		t.Fatal("limit not reached after counted failures")
	}
	tracker.reset("10.0.0.1")
	if got := tracker.retryAfter("10.0.0.1", start); got != 0 {
		t.Fatalf("post-reset retryAfter = %v, want 0", got)
	}
	for i := 0; i < failedLoginLimit; i++ {
		tracker.recordFailure("10.0.0.1", start)
	}
	if tracker.retryAfter("10.0.0.1", start) == 0 {
		t.Fatal("fresh failures after reset did not re-throttle")
	}
}

func TestFailedLoginBurstReturns429(t *testing.T) {
	secrets := newTestSecrets(t)
	server, _ := newThrottleTestServer(t, secrets, false)
	h := server.Handler()
	const client = "203.0.113.5:41234"
	for i := 0; i < failedLoginLimit; i++ {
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
	for i := 0; i <= failedLoginLimit; i++ {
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
	for i := 0; i < failedLoginLimit-1; i++ {
		if rec := postLoginFrom(t, h, client, "wrong-token"); rec.Code != http.StatusUnauthorized {
			t.Fatalf("pre-success attempt %d = %d, want 401", i+1, rec.Code)
		}
	}
	if rec := postLoginFrom(t, h, client, secrets.token); rec.Code != http.StatusSeeOther {
		t.Fatalf("correct login below the limit = %d, want 303", rec.Code)
	}
	for i := 0; i < failedLoginLimit; i++ {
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
	for i := 0; i <= failedLoginLimit; i++ {
		postLoginFrom(t, h, client, "wrong-token")
	}
	*now = now.Add(loginAttemptWindow + time.Second)
	if rec := postLoginFrom(t, h, client, secrets.token); rec.Code != http.StatusSeeOther {
		t.Fatalf("post-window login status = %d, want 303", rec.Code)
	}
}

func TestLoginRateLimitDisabledFlag(t *testing.T) {
	secrets := newTestSecrets(t)
	server, _ := newThrottleTestServer(t, secrets, true)
	h := server.Handler()
	for i := 0; i < 3*failedLoginLimit; i++ {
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
	for i := 0; i <= failedLoginLimit; i++ {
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
	for i := 0; i <= failedLoginLimit; i++ {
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

func TestMultiHopTrustedChainKeysLeftmostUntrusted(t *testing.T) {
	secrets := newTestSecrets(t)
	server := newProxyThrottleTestServer(t, secrets, "203.0.113.2/32", "198.51.100.0/24")
	h := server.Handler()
	const chain = "198.51.100.9, 203.0.200.5, 203.0.113.2"
	for i := 0; i <= failedLoginLimit; i++ {
		postLoginFromProxy(t, h, "203.0.113.2:7", chain, "wrong-token")
	}
	if rec := postLoginFromProxy(t, h, "203.0.113.2:7", "203.0.200.6", secrets.token); rec.Code != http.StatusSeeOther {
		t.Fatalf("leftmost-untrusted-is-203.0.200.6 login = %d, want 303", rec.Code)
	}
	if rec := postLoginFromProxy(t, h, "203.0.113.2:7", chain, secrets.token); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("original-chain login = %d, want 429", rec.Code)
	}
}

func TestMalformedForwardedHeaderFallsBackToPeer(t *testing.T) {
	secrets := newTestSecrets(t)
	server := newProxyThrottleTestServer(t, secrets, "203.0.113.2/32")
	h := server.Handler()
	for i := 0; i <= failedLoginLimit; i++ {
		postLoginFromProxy(t, h, "203.0.113.2:9", "bogus", "wrong-token")
	}
	if rec := postLoginFromProxy(t, h, "203.0.113.2:9", "", secrets.token); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("no-header login after malformed-header failures = %d, want 429", rec.Code)
	}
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
