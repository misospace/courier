package console

import (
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
