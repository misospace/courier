package console

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/misospace/courier/internal/precondition"
)

// capturedAction records the last request the fake operator actions API saw.
type capturedAction struct {
	path string
	auth string
	ct   string
	body actionRequestBody
}

type actionsStub struct {
	mu       sync.Mutex
	status   int
	respBody string
	captured *capturedAction
	count    int

	// capStatus and capBody answer the console's capabilities probe. Zero
	// values serve the default: a 200 report declaring the versioned
	// precondition generation.
	capStatus int
	capBody   string
	capProbes int
}

func (s *actionsStub) handler(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == actionCapabilitiesPath {
		// The capabilities probe is not an action: it is counted, never
		// captured, so a test's "was the actions API contacted" assertion
		// only sees action POSTs.
		s.mu.Lock()
		s.capProbes++
		status, body := s.capStatus, s.capBody
		s.mu.Unlock()
		if status == 0 {
			status = http.StatusOK
		}
		if body == "" {
			body = `{"preconditionVersion":` + strconv.Itoa(precondition.PreconditionVersion) + `}`
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
		return
	}
	raw, _ := io.ReadAll(r.Body)
	c := &capturedAction{path: r.URL.Path, auth: r.Header.Get("Authorization"), ct: r.Header.Get("Content-Type")}
	_ = json.Unmarshal(raw, &c.body)
	s.mu.Lock()
	s.count++
	s.captured = c
	status, body := s.status, s.respBody
	s.mu.Unlock()
	if status == 0 {
		status = http.StatusAccepted
		body = `{"result":"requested","phase":"Failed","retry":{"state":"Requested"}}`
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

func (s *actionsStub) set(status int, body string) {
	s.mu.Lock()
	s.status, s.respBody = status, body
	s.mu.Unlock()
}

// setCapabilities rewrites the answer to the console's capabilities probe: a
// zero status serves 200 and an empty body serves the default versioned
// report, so a test can pin a legacy, failing, or malformed answer.
func (s *actionsStub) setCapabilities(status int, body string) {
	s.mu.Lock()
	s.capStatus, s.capBody = status, body
	s.mu.Unlock()
}

func (s *actionsStub) probeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.capProbes
}

func (s *actionsStub) last() *capturedAction {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.captured
}

// startReadAPI serves a single run detail over the read API envelope, reporting
// the given phase and namespace, so the console's controls and confirm/perform
// reads see a known target.
func startReadAPI(t *testing.T, phase, namespace string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.URL.Path, "/v1/runs/")
		terminal := phase == "Failed" || phase == "Done" || phase == "AlreadyDone" || phase == "NeedsHuman"
		payload := map[string]any{
			"name": name, "namespace": namespace, "phase": phase, "terminal": terminal,
			"source": "src", "lane": "lane-1", "restarts": 2, "prNumber": 7,
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "RunDetail", "payload": payload})
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// readAPIDetailPayload builds the run-detail payload the fake read API serves,
// with the test's extra fields merged over the fixture defaults.
func readAPIDetailPayload(name, phase, namespace string, extra map[string]any) map[string]any {
	terminal := phase == "Failed" || phase == "Done" || phase == "AlreadyDone" || phase == "NeedsHuman"
	payload := map[string]any{
		"name": name, "namespace": namespace, "phase": phase, "terminal": terminal,
		"source": "src", "lane": "lane-1", "restarts": 2, "prNumber": 7,
	}
	for k, v := range extra {
		payload[k] = v
	}
	return payload
}

// newActionFixtureWithPayload wires the console to a fake read API serving the
// given extra payload fields, plus a fake actions API, and logs one operator
// in. The returned mutator rewrites the served payload between reads, so a
// test can move the target between a confirmation and a submit.
func newActionFixtureWithPayload(t *testing.T, phase, namespace string, extra map[string]any) (*actionFixture, func(map[string]any)) {
	t.Helper()
	stub := &actionsStub{}
	secrets := newTestSecrets(t)
	var mu sync.Mutex
	payload := readAPIDetailPayload("r1", phase, namespace, extra)
	readSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		p := payload
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "RunDetail", "payload": p})
	}))
	t.Cleanup(readSrv.Close)
	actionsSrv := httptest.NewServer(http.HandlerFunc(stub.handler))
	t.Cleanup(actionsSrv.Close)
	server, err := NewServer(Config{
		Mode:           AuthModeToken,
		SessionKey:     []byte(secrets.sessionKey),
		OperatorTokens: [][]byte{[]byte(secrets.token)},
		BackendURL:     readSrv.URL,
		BackendToken:   []byte("read-token"),
		BackendTimeout: 2 * 1e9,
		ActionsURL:     actionsSrv.URL,
		ActionsToken:   []byte("actions-bearer"),
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server.Handler())
	t.Cleanup(httpServer.Close)
	f := &actionFixture{client: login(t, httpServer.URL, secrets.token), baseURL: httpServer.URL, stub: stub}
	return f, func(next map[string]any) {
		mu.Lock()
		payload = next
		mu.Unlock()
	}
}

// actionFixture wires a token-mode console to a fake read API and a fake
// operator actions API and logs one operator in.
type actionFixture struct {
	client  *http.Client
	baseURL string
	stub    *actionsStub
}

func newActionFixture(t *testing.T, phase, namespace string) *actionFixture {
	t.Helper()
	stub := &actionsStub{}
	f := newActionFixtureWithActionsHandler(t, phase, namespace, http.HandlerFunc(stub.handler))
	f.stub = stub
	return f
}

// newActionFixtureWithActionsHandler wires the console to an arbitrary actions
// handler, so a test can fail the round trip itself.
func newActionFixtureWithActionsHandler(t *testing.T, phase, namespace string, actions http.Handler) *actionFixture {
	t.Helper()
	secrets := newTestSecrets(t)
	readURL := startReadAPI(t, phase, namespace)
	actionsSrv := httptest.NewServer(actions)
	t.Cleanup(actionsSrv.Close)
	server, err := NewServer(Config{
		Mode:           AuthModeToken,
		SessionKey:     []byte(secrets.sessionKey),
		OperatorTokens: [][]byte{[]byte(secrets.token)},
		BackendURL:     readURL,
		BackendToken:   []byte("read-token"),
		BackendTimeout: 2 * 1e9,
		ActionsURL:     actionsSrv.URL,
		ActionsToken:   []byte("actions-bearer"),
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server.Handler())
	t.Cleanup(httpServer.Close)
	return &actionFixture{client: login(t, httpServer.URL, secrets.token), baseURL: httpServer.URL}
}

// newActionFixtureWithoutActions builds a console with the read API but no
// operator actions API, to assert the controls render as not configured.
func newActionFixtureWithoutActions(t *testing.T, phase, namespace string) *actionFixture {
	t.Helper()
	secrets := newTestSecrets(t)
	readURL := startReadAPI(t, phase, namespace)
	server, err := NewServer(Config{
		Mode:           AuthModeToken,
		SessionKey:     []byte(secrets.sessionKey),
		OperatorTokens: [][]byte{[]byte(secrets.token)},
		BackendURL:     readURL,
		BackendToken:   []byte("read-token"),
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server.Handler())
	t.Cleanup(httpServer.Close)
	return &actionFixture{client: login(t, httpServer.URL, secrets.token), baseURL: httpServer.URL}
}

var (
	csrfRe         = regexp.MustCompile(`name="csrf" value="([^"]*)"`)
	requestIDRe    = regexp.MustCompile(`name="requestId" value="([^"]*)"`)
	preconditionRe = regexp.MustCompile(`name="precondition" value="([^"]*)"`)
)

func hiddenValue(t *testing.T, body, pattern string, re *regexp.Regexp) string {
	t.Helper()
	m := re.FindStringSubmatch(body)
	if m == nil {
		t.Fatalf("%s not found in body:\n%s", pattern, body)
	}
	return m[1]
}

func (f *actionFixture) get(t *testing.T, path string) (int, string) {
	t.Helper()
	resp, body := get(t, f.client, f.baseURL+path)
	return resp.StatusCode, body
}

func (f *actionFixture) postForm(t *testing.T, path string, values url.Values) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, f.baseURL+path, strings.NewReader(values.Encode()))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := f.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestRunDetailRendersRetryControlForFailedRun(t *testing.T) {
	f := newActionFixture(t, "Failed", "team-a")
	code, body := f.get(t, "/runs/r1")
	if code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	if !strings.Contains(body, "Run actions") || !strings.Contains(body, `href="/runs/r1/retry"`) || !strings.Contains(body, "Request retry") {
		t.Fatalf("Failed run detail missing retry control:\n%s", body)
	}
	if strings.Contains(body, `/runs/r1/soft-stop`) {
		t.Fatalf("Failed run detail unexpectedly offers soft-stop")
	}
}

func TestRunDetailRendersSoftStopControlForRunningRun(t *testing.T) {
	f := newActionFixture(t, "Running", "team-a")
	_, body := f.get(t, "/runs/r1")
	if !strings.Contains(body, `href="/runs/r1/soft-stop"`) || !strings.Contains(body, "Request soft-stop") {
		t.Fatalf("Running run detail missing soft-stop control:\n%s", body)
	}
	if strings.Contains(body, `/runs/r1/retry`) {
		t.Fatalf("Running run detail unexpectedly offers retry")
	}
}

func TestRunDetailNoActionWhenNotEligible(t *testing.T) {
	f := newActionFixture(t, "Pending", "team-a")
	_, body := f.get(t, "/runs/r1")
	if !strings.Contains(body, "No guarded action applies") {
		t.Fatalf("Pending run detail should say no action applies:\n%s", body)
	}
	if strings.Contains(body, `/runs/r1/retry`) || strings.Contains(body, `/runs/r1/soft-stop`) {
		t.Fatalf("Pending run detail offered an action control")
	}
}

func TestRunDetailNoActionsSectionWhenUnconfigured(t *testing.T) {
	f := newActionFixtureWithoutActions(t, "Failed", "team-a")
	_, body := f.get(t, "/runs/r1")
	if strings.Contains(body, "Run actions") {
		t.Fatalf("console without an actions API rendered an actions section")
	}
}

func TestActionConfirmRequiresAuth(t *testing.T) {
	secrets := newTestSecrets(t)
	readURL := startReadAPI(t, "Failed", "team-a")
	server, err := NewServer(Config{Mode: AuthModeToken, SessionKey: []byte(secrets.sessionKey), OperatorTokens: [][]byte{[]byte(secrets.token)}, BackendURL: readURL, BackendToken: []byte("read-token")})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server.Handler())
	t.Cleanup(httpServer.Close)
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Get(httpServer.URL + "/runs/r1/retry")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther || resp.Header.Get("Location") != "/login" {
		t.Fatalf("unauthenticated confirm = %d %q, want 303 to /login", resp.StatusCode, resp.Header.Get("Location"))
	}
}

func TestRetryConfirmRendersForm(t *testing.T) {
	f := newActionFixture(t, "Failed", "team-a")
	code, body := f.get(t, "/runs/r1/retry")
	if code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	if !strings.Contains(body, `action="/runs/r1/retry"`) {
		t.Fatalf("confirm form missing action target:\n%s", body)
	}
	if hiddenValue(t, body, "requestId", requestIDRe)[:8] != "console-" {
		t.Fatalf("confirm form requestId is not a console-minted id")
	}
	if pre := hiddenValue(t, body, "precondition", preconditionRe); len(pre) != 64 {
		t.Fatalf("confirm form precondition = %q, want a 64-char hex digest", pre)
	}
	if !strings.Contains(body, `name="note"`) || !strings.Contains(body, "Confirm retry") {
		t.Fatalf("confirm form missing note/confirm:\n%s", body)
	}
}

func TestRetryConfirmNotEligibleHasNoForm(t *testing.T) {
	f := newActionFixture(t, "Pending", "team-a")
	code, body := f.get(t, "/runs/r1/retry")
	if code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	if !strings.Contains(body, "does not apply") {
		t.Fatalf("non-eligible confirm should explain:\n%s", body)
	}
	if strings.Contains(body, `name="requestId"`) {
		t.Fatalf("non-eligible confirm must not present a state-changing form")
	}
}

func TestRetrySubmitRejectsBadCSRF(t *testing.T) {
	f := newActionFixture(t, "Failed", "team-a")
	code, _ := f.postForm(t, "/runs/r1/retry", url.Values{"requestId": {"console-0123456789abcdef"}, "csrf": {"wrong"}})
	if code != http.StatusForbidden {
		t.Fatalf("bad CSRF status = %d, want 403", code)
	}
	if f.stub.last() != nil {
		t.Fatalf("actions API was contacted despite a failed CSRF check")
	}
}

func TestRetrySubmitRequestedOutcome(t *testing.T) {
	f := newActionFixture(t, "Failed", "team-a")
	_, confirm := f.get(t, "/runs/r1/retry")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	f.stub.set(http.StatusAccepted, `{"action":"retry","result":"requested","phase":"Failed","retry":{"state":"Requested"}}`)
	code, body := f.postForm(t, "/runs/r1/retry", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}, "note": {"deps unblocked"}})
	if code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	if !strings.Contains(body, "Recorded") || !strings.Contains(body, ">requested<") || !strings.Contains(body, "Retry record") {
		t.Fatalf("result page missing requested outcome:\n%s", body)
	}
	c := f.stub.last()
	if c == nil {
		t.Fatal("actions API never called")
	}
	if c.path != "/v1/runs/r1/retry" || c.auth != "Bearer actions-bearer" || !strings.HasPrefix(c.ct, "application/json") {
		t.Fatalf("actions request = %+v", c)
	}
	if c.body.RequestID != reqID || c.body.Namespace != "team-a" || c.body.Actor != "courier-console" || c.body.Reason != "deps unblocked" || c.body.Precondition != pre {
		t.Fatalf("actions body = %+v, want precondition %q carried to the API", c.body, pre)
	}
}

func TestRetrySubmitTakesNamespaceFromReadModel(t *testing.T) {
	f := newActionFixture(t, "Failed", "team-a")
	_, confirm := f.get(t, "/runs/r1/retry")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	// A hostile namespace in the form must never reach the actions API; the
	// console takes it from the server-side read.
	_, _ = f.postForm(t, "/runs/r1/retry", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}, "namespace": {"evil-ns"}})
	if c := f.stub.last(); c == nil || c.body.Namespace != "team-a" {
		t.Fatalf("namespace reached the actions API from the browser: %+v", c)
	}
}

func TestRetrySubmitIdempotentReplayUsesSameRequestID(t *testing.T) {
	f := newActionFixture(t, "Failed", "team-a")
	_, confirm := f.get(t, "/runs/r1/retry")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	f.stub.set(http.StatusOK, `{"result":"already-requested","phase":"Failed"}`)
	_, body := f.postForm(t, "/runs/r1/retry", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
	if !strings.Contains(body, "already recorded") {
		t.Fatalf("already-requested not surfaced:\n%s", body)
	}
	if c := f.stub.last(); c == nil || c.body.RequestID != reqID {
		t.Fatalf("replayed request id not preserved: %+v", c)
	}
}

func TestRetrySubmitRefusedSurfacesReason(t *testing.T) {
	f := newActionFixture(t, "Failed", "team-a")
	_, confirm := f.get(t, "/runs/r1/retry")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	f.stub.set(http.StatusConflict, `{"result":"refused","phase":"Failed","reason":"already-requeued"}`)
	_, body := f.postForm(t, "/runs/r1/retry", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
	if !strings.Contains(body, "already launched its one replacement") {
		t.Fatalf("refusal reason not surfaced:\n%s", body)
	}
}

// TestRetrySubmitStaleTargetSurfacesNote pins the console's display for the
// action API's precondition refusal: the run moved on between the console's
// read and the API's read, so the API refused. The page must say the run
// changed and point at a fresh confirmation, not imply the request recorded.
func TestRetrySubmitStaleTargetSurfacesNote(t *testing.T) {
	f := newActionFixture(t, "Failed", "team-a")
	_, confirm := f.get(t, "/runs/r1/retry")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	f.stub.set(http.StatusConflict, `{"result":"refused","phase":"Failed","reason":"stale-target"}`)
	_, body := f.postForm(t, "/runs/r1/retry", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
	if !strings.Contains(body, "the run changed since this confirmation was prepared") || !strings.Contains(body, "the request was not recorded") {
		t.Fatalf("stale-target note not surfaced:\n%s", body)
	}
}

func TestRetrySubmitUnauthorized(t *testing.T) {
	f := newActionFixture(t, "Failed", "team-a")
	_, confirm := f.get(t, "/runs/r1/retry")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	f.stub.set(http.StatusUnauthorized, `{"error":"unauthorized"}`)
	_, body := f.postForm(t, "/runs/r1/retry", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
	if !strings.Contains(body, "refused this console") || !strings.Contains(body, "actions token against") {
		t.Fatalf("credential-denied not surfaced:\n%s", body)
	}
}

func TestRetrySubmitRateLimited(t *testing.T) {
	f := newActionFixture(t, "Failed", "team-a")
	_, confirm := f.get(t, "/runs/r1/retry")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	f.stub.set(http.StatusTooManyRequests, `{"error":"rate limited"}`)
	_, body := f.postForm(t, "/runs/r1/retry", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
	if !strings.Contains(body, "Nothing was recorded") || !strings.Contains(body, "rate limited") {
		t.Fatalf("rate-limit not surfaced:\n%s", body)
	}
}

func TestRetrySubmitUncertainOn5xx(t *testing.T) {
	f := newActionFixture(t, "Failed", "team-a")
	_, confirm := f.get(t, "/runs/r1/retry")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	f.stub.set(http.StatusInternalServerError, `{"error":"internal"}`)
	_, body := f.postForm(t, "/runs/r1/retry", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
	if !strings.Contains(body, "may or may not have been recorded") {
		t.Fatalf("uncertain outcome not surfaced:\n%s", body)
	}
}

func TestSoftStopSubmitControlOutcome(t *testing.T) {
	f := newActionFixture(t, "Running", "team-a")
	_, confirm := f.get(t, "/runs/r1/soft-stop")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	f.stub.set(http.StatusAccepted, `{"action":"soft-stop","result":"requested","phase":"Running","control":{"requested":true,"acknowledged":false}}`)
	_, body := f.postForm(t, "/runs/r1/soft-stop", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
	if !strings.Contains(body, "Control") || !strings.Contains(body, "requested") {
		t.Fatalf("soft-stop control state not surfaced:\n%s", body)
	}
	if strings.Contains(body, "not reported") || strings.Contains(body, "none recorded") {
		t.Fatalf("reported control record rendered as unknown or absent:\n%s", body)
	}
	if c := f.stub.last(); c == nil || c.path != "/v1/runs/r1/soft-stop" {
		t.Fatalf("soft-stop request path = %+v", c)
	}
}

func assertSoftStopControlUnknown(t *testing.T, body string) {
	t.Helper()
	if !strings.Contains(body, "may or may not have been recorded") {
		t.Fatalf("uncertain outcome not surfaced:\n%s", body)
	}
	if strings.Contains(body, "none recorded") {
		t.Fatalf("soft-stop claimed no control record despite an unknown outcome:\n%s", body)
	}
	if !strings.Contains(body, "not reported") {
		t.Fatalf("soft-stop control row missing the not-reported state:\n%s", body)
	}
}

func TestSoftStopSubmit503DoesNotClaimNoControlRecord(t *testing.T) {
	f := newActionFixture(t, "Running", "team-a")
	_, confirm := f.get(t, "/runs/r1/soft-stop")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	f.stub.set(http.StatusServiceUnavailable, `{"error":"busy"}`)
	_, body := f.postForm(t, "/runs/r1/soft-stop", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
	assertSoftStopControlUnknown(t, body)
}

func TestSoftStopSubmitTransportLossDoesNotClaimNoControlRecord(t *testing.T) {
	lost := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		conn.Close()
	})
	f := newActionFixtureWithActionsHandler(t, "Running", "team-a", lost)
	_, confirm := f.get(t, "/runs/r1/soft-stop")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	_, body := f.postForm(t, "/runs/r1/soft-stop", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
	assertSoftStopControlUnknown(t, body)
}

// TestSoftStopSubmitBodyLossAfterAcceptIsUncertainNotMismatch pins the
// lost-body case the status-based classification cannot see: the API records
// the request and sends its 202 head, but the body carrying the result is
// lost mid-read. The page must say the request may or may not have been
// recorded and point at the run state — not claim the configured URL is not
// the actions API, which would send the operator chasing a misconfiguration
// while the stop may already be on its way.
func TestSoftStopSubmitBodyLossAfterAcceptIsUncertainNotMismatch(t *testing.T) {
	lostBody := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		// A complete 202 head advertising far more body than ever arrives.
		conn.Write([]byte("HTTP/1.1 202 Accepted\r\nContent-Type: application/json\r\nContent-Length: 200\r\nConnection: close\r\n\r\n{\"result\":\"requ"))
		conn.Close()
	})
	f := newActionFixtureWithActionsHandler(t, "Running", "team-a", lostBody)
	_, confirm := f.get(t, "/runs/r1/soft-stop")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	_, body := f.postForm(t, "/runs/r1/soft-stop", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
	if !strings.Contains(body, "may or may not have been recorded") {
		t.Fatalf("body loss after accept not classified uncertain:\n%s", body)
	}
	if strings.Contains(body, "did not answer as the operator actions API") {
		t.Fatalf("body loss after accept classified as URL mismatch:\n%s", body)
	}
	assertSoftStopControlUnknown(t, body)
}

func TestSoftStopSubmitRequestedWithoutControlObjectIsNotClaimed(t *testing.T) {
	// The action API answers requested before the controller projects the
	// status record, so a 2xx may omit control: that is unknown, not none.
	f := newActionFixture(t, "Running", "team-a")
	_, confirm := f.get(t, "/runs/r1/soft-stop")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	f.stub.set(http.StatusAccepted, `{"action":"soft-stop","result":"requested","phase":"Running"}`)
	_, body := f.postForm(t, "/runs/r1/soft-stop", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
	if !strings.Contains(body, "Recorded") {
		t.Fatalf("requested outcome not surfaced:\n%s", body)
	}
	if strings.Contains(body, "none recorded") {
		t.Fatalf("omitted control record rendered as none recorded:\n%s", body)
	}
	if !strings.Contains(body, "not reported") {
		t.Fatalf("omitted control record missing the not-reported state:\n%s", body)
	}
}

func TestActionDisabledWhenNoActionsConfigured(t *testing.T) {
	f := newActionFixtureWithoutActions(t, "Failed", "team-a")
	code, body := f.get(t, "/runs/r1/retry")
	if code != http.StatusOK || !strings.Contains(body, "not configured") || strings.Contains(body, `name="requestId"`) {
		t.Fatalf("confirm without actions API should say not configured, no form:\n%s", body)
	}
	_, body = f.postForm(t, "/runs/r1/retry", url.Values{"csrf": {"x"}, "requestId": {"console-0123456789abcdef"}})
	if !strings.Contains(body, "not configured") {
		t.Fatalf("submit without actions API should say not configured:\n%s", body)
	}
}

func TestActionInvalidRunNameHasNoForm(t *testing.T) {
	f := newActionFixture(t, "Failed", "team-a")
	// An invalid run name is rejected by the read client without a backend
	// call, so the confirm page shows a read error and no state-changing form.
	code, body := f.get(t, "/runs/BAD_NAME/retry")
	if code != http.StatusOK || strings.Contains(body, `name="requestId"`) {
		t.Fatalf("invalid name confirm must not present a form (status %d)", code)
	}
}

func TestRetrySubmitRefusesOverlongNoteLocally(t *testing.T) {
	f := newActionFixture(t, "Failed", "team-a")
	_, confirm := f.get(t, "/runs/r1/retry")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	long := strings.Repeat("x", actionReasonRunes+1)
	code, body := f.postForm(t, "/runs/r1/retry", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}, "note": {long}})
	if code != http.StatusOK || !strings.Contains(body, "invalid or too long") {
		t.Fatalf("over-long note not refused locally (status %d):\n%s", code, body)
	}
	for _, want := range []string{`class="action-form"`, `id="note" class="ms-input"`, `type="submit" class="ms-btn"`, `class="state state-warn"`} {
		if !strings.Contains(body, want) {
			t.Errorf("validation form missing %s", want)
		}
	}
	if f.stub.last() != nil {
		t.Fatal("actions API was contacted for a note the console should refuse locally")
	}
}

func TestRetrySubmitRefusesInvalidUTF8NoteLocally(t *testing.T) {
	f := newActionFixture(t, "Failed", "team-a")
	_, confirm := f.get(t, "/runs/r1/retry")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	_, body := f.postForm(t, "/runs/r1/retry", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}, "note": {"\xff\xfe"}})
	if !strings.Contains(body, "invalid or too long") {
		t.Fatalf("invalid UTF-8 note not refused locally:\n%s", body)
	}
	if f.stub.last() != nil {
		t.Fatal("actions API was contacted for an invalid note the console should refuse locally")
	}
}

func TestRetrySubmitNotFoundOutcome(t *testing.T) {
	f := newActionFixture(t, "Failed", "team-a")
	_, confirm := f.get(t, "/runs/r1/retry")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	f.stub.set(http.StatusNotFound, `{"error":"not found"}`)
	_, body := f.postForm(t, "/runs/r1/retry", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
	if !strings.Contains(body, "No such run") {
		t.Fatalf("404 not surfaced as not-found:\n%s", body)
	}
}

func TestRetrySubmitUnreachableOutcome(t *testing.T) {
	secrets := newTestSecrets(t)
	readURL := startReadAPI(t, "Failed", "team-a")
	actionsSrv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadURL := actionsSrv.URL
	actionsSrv.Close()
	server, err := NewServer(Config{
		Mode:           AuthModeToken,
		SessionKey:     []byte(secrets.sessionKey),
		OperatorTokens: [][]byte{[]byte(secrets.token)},
		BackendURL:     readURL,
		BackendToken:   []byte("read-token"),
		ActionsURL:     deadURL,
		ActionsToken:   []byte("actions-bearer"),
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server.Handler())
	t.Cleanup(httpServer.Close)
	f := &actionFixture{client: login(t, httpServer.URL, secrets.token), baseURL: httpServer.URL}
	_, confirm := f.get(t, "/runs/r1/retry")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	_, body := f.postForm(t, "/runs/r1/retry", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
	if !strings.Contains(body, "could not be reached") {
		t.Fatalf("unreachable actions API not surfaced:\n%s", body)
	}
}

func TestRunActionHeaderModeRendersDisabled(t *testing.T) {
	readURL := startReadAPI(t, "Failed", "team-a")
	actionsSrv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(actionsSrv.Close)
	server, err := NewServer(Config{
		Mode:          AuthModeHeader,
		TrustedHeader: "X-Operator",
		BackendURL:    readURL,
		BackendToken:  []byte("read-token"),
		ActionsURL:    actionsSrv.URL,
		ActionsToken:  []byte("actions-bearer"),
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server.Handler())
	t.Cleanup(httpServer.Close)
	req, err := http.NewRequest(http.MethodGet, httpServer.URL+"/runs/r1/retry", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Operator", "operator")
	resp, err := httpServer.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "token-mode sign-in") {
		t.Fatalf("header-mode confirm = %d, want disabled token-mode message:\n%s", resp.StatusCode, body)
	}
	if strings.Contains(string(body), `name="requestId"`) {
		t.Fatal("header-mode confirm must not present a state-changing form")
	}
}

// TestActionSubmitRefusesChangedTarget pins the confirmation binding: the run
// moves on between the confirmation render and the submit, and the submit
// refuses before any call reaches the actions API.
func TestActionSubmitRefusesChangedTarget(t *testing.T) {
	f, mutate := newActionFixtureWithPayload(t, "Failed", "team-a", nil)
	_, confirm := f.get(t, "/runs/r1/retry")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	mutate(readAPIDetailPayload("r1", "Failed", "team-a", map[string]any{"restarts": 3}))
	code, body := f.postForm(t, "/runs/r1/retry", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
	if code != http.StatusOK || !strings.Contains(body, "changed since this confirmation") {
		t.Fatalf("changed-target submit not refused (status %d):\n%s", code, body)
	}
	if f.stub.last() != nil {
		t.Fatal("actions API was contacted for a confirmation whose target moved on")
	}
}

// TestSoftStopSubmitRefusesRelaunchedTarget pins the relaunch race: a
// soft-stop confirmed on a Running run whose coordinator relaunches while the
// confirmation is open. The relaunch keeps the run Running and bumps the
// restart count, so the action API's phase gate alone would not catch it —
// the precondition binding must.
func TestSoftStopSubmitRefusesRelaunchedTarget(t *testing.T) {
	f, mutate := newActionFixtureWithPayload(t, "Running", "team-a", nil)
	_, confirm := f.get(t, "/runs/r1/soft-stop")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	mutate(readAPIDetailPayload("r1", "Running", "team-a", map[string]any{"restarts": 3}))
	code, body := f.postForm(t, "/runs/r1/soft-stop", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
	if code != http.StatusOK || !strings.Contains(body, "changed since this confirmation") {
		t.Fatalf("relaunched-target soft-stop not refused (status %d):\n%s", code, body)
	}
	if f.stub.last() != nil {
		t.Fatal("actions API was contacted for a confirmation whose target relaunched")
	}
}

// TestActionSubmitRefusesUnboundForms pins the fail-closed side of the
// binding: a form without the console-minted precondition, or with a value
// this console never minted, never matches.
func TestActionSubmitRefusesUnboundForms(t *testing.T) {
	for _, tc := range []struct {
		name   string
		values func(csrf, reqID string) url.Values
	}{
		{"missing", func(csrf, reqID string) url.Values {
			return url.Values{"csrf": {csrf}, "requestId": {reqID}}
		}},
		{"unminted", func(csrf, reqID string) url.Values {
			return url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {"not-a-token"}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newActionFixture(t, "Failed", "team-a")
			_, confirm := f.get(t, "/runs/r1/retry")
			csrf := hiddenValue(t, confirm, "csrf", csrfRe)
			reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
			code, body := f.postForm(t, "/runs/r1/retry", tc.values(csrf, reqID))
			if code != http.StatusOK || !strings.Contains(body, "changed since this confirmation") {
				t.Fatalf("unbound form not refused (status %d):\n%s", code, body)
			}
			if f.stub.last() != nil {
				t.Fatal("actions API was contacted for an unbound form")
			}
		})
	}
}

func TestRunDetailNoRetryWhenReplacementLaunched(t *testing.T) {
	f, _ := newActionFixtureWithPayload(t, "Failed", "team-a", map[string]any{
		"sourceAttempt": map[string]any{"posture": "retry-requeued", "hasRetryRequest": true},
	})
	code, body := f.get(t, "/runs/r1")
	if code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	if strings.Contains(body, `href="/runs/r1/retry"`) {
		t.Fatalf("run that launched its one replacement still offers retry:\n%s", body)
	}
	if !strings.Contains(body, "already launched its one replacement") {
		t.Fatalf("detail missing the exhausted-retry explanation:\n%s", body)
	}
}

func TestRunDetailOffersRetryWhileRequestOutstanding(t *testing.T) {
	f, _ := newActionFixtureWithPayload(t, "Failed", "team-a", map[string]any{
		"sourceAttempt": map[string]any{"posture": "retry-requested", "hasRetryRequest": true},
	})
	_, body := f.get(t, "/runs/r1")
	if !strings.Contains(body, `href="/runs/r1/retry"`) {
		t.Fatalf("outstanding retry request should still offer retry (superseding is allowed):\n%s", body)
	}
}

func TestRetryConfirmRequeuedHasNoForm(t *testing.T) {
	f, _ := newActionFixtureWithPayload(t, "Failed", "team-a", map[string]any{
		"sourceAttempt": map[string]any{"posture": "retry-requeued", "hasRetryRequest": true},
	})
	code, body := f.get(t, "/runs/r1/retry")
	if code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	if !strings.Contains(body, "already launched its one replacement") {
		t.Fatalf("requeued confirm should explain the refusal:\n%s", body)
	}
	if strings.Contains(body, `name="requestId"`) {
		t.Fatal("requeued confirm must not present a state-changing form")
	}
}

func TestRunDetailShowsControlRequest(t *testing.T) {
	f, _ := newActionFixtureWithPayload(t, "Running", "team-a", map[string]any{
		"control": map[string]any{"acknowledged": false, "requestedAt": "2026-12-21T20:00:00Z"},
	})
	_, body := f.get(t, "/runs/r1")
	if !strings.Contains(body, "Soft-stop control: requested at 2026-12-21T20:00:00Z, not yet acknowledged") {
		t.Fatalf("detail missing the live control record:\n%s", body)
	}
}

func TestRunDetailShowsAcknowledgedControl(t *testing.T) {
	f, _ := newActionFixtureWithPayload(t, "Running", "team-a", map[string]any{
		"control": map[string]any{"acknowledged": true, "requestedAt": "2026-12-21T20:00:00Z"},
	})
	_, body := f.get(t, "/runs/r1")
	if !strings.Contains(body, "requested at 2026-12-21T20:00:00Z, acknowledged") {
		t.Fatalf("detail missing the acknowledged control record:\n%s", body)
	}
}

func TestRunDetailNoControlRecord(t *testing.T) {
	f := newActionFixture(t, "Running", "team-a")
	_, body := f.get(t, "/runs/r1")
	if !strings.Contains(body, "Soft-stop control: none recorded") {
		t.Fatalf("detail should state the absence of a control record:\n%s", body)
	}
}

// TestRunDetailShowsAwaitingProjection pins the pending state the reload after
// an uncertain action result must not misread: the annotation is recorded but
// the controller has not projected it, so the detail says "recorded, awaiting
// projection" — never "none recorded", which would prompt an unnecessary
// second request.
func TestRunDetailShowsAwaitingProjection(t *testing.T) {
	f, _ := newActionFixtureWithPayload(t, "Running", "team-a", map[string]any{
		"control": map[string]any{"acknowledged": false, "awaitingProjection": true},
	})
	_, body := f.get(t, "/runs/r1")
	if !strings.Contains(body, "Soft-stop control: recorded, awaiting projection") {
		t.Fatalf("detail missing the pending control state:\n%s", body)
	}
	if strings.Contains(body, "none recorded") {
		t.Fatalf("pending control rendered as absent:\n%s", body)
	}
}

// TestRunDetailShowsDisarmedControl pins the disarmed rendering: a request a
// relaunch voided reads as void — never "recorded, awaiting projection",
// which would have the operator wait on a request that can never land.
func TestRunDetailShowsDisarmedControl(t *testing.T) {
	f, _ := newActionFixtureWithPayload(t, "Running", "team-a", map[string]any{
		"control": map[string]any{"acknowledged": false, "disarmed": true},
	})
	_, body := f.get(t, "/runs/r1")
	if !strings.Contains(body, "void: never acknowledged before the coordinator was torn down") {
		t.Fatalf("detail missing the disarmed control state:\n%s", body)
	}
	if strings.Contains(body, "awaiting projection") {
		t.Fatalf("disarmed control rendered as pending:\n%s", body)
	}
}

// lineageActionCase names one guarded action with the phase it addresses and
// the route it is served on.
type lineageActionCase struct {
	action string
	phase  string
	path   string
}

// lineageActionCases are the two guarded actions, each with the phase it
// addresses.
var lineageActionCases = []lineageActionCase{
	{actionRetry, "Failed", "/runs/r1/retry"},
	{actionSoftStop, "Running", "/runs/r1/soft-stop"},
}

// extra returns the run-detail fields the fake read API serves when this
// action's current request carries the given lineage. The other action carries
// an unrelated lineage, so a test cannot pass by reading the wrong one.
func (tc lineageActionCase) extra(lineage string) map[string]any {
	retry, softStop := lineage, lineage
	if tc.action == actionRetry {
		softStop = precondition.Lineage(actionSoftStop, "other-request")
	} else {
		retry = precondition.Lineage(actionRetry, "other-request")
	}
	return map[string]any{"actionLineage": map[string]any{"retry": retry, "softStop": softStop}}
}

// payload returns the whole run-detail payload the fake read API serves when
// this action's current request carries the given lineage.
func (tc lineageActionCase) payload(lineage string) map[string]any {
	return readAPIDetailPayload("r1", tc.phase, "team-a", tc.extra(lineage))
}

// TestActionConfirmMintsLineageToken pins the capability negotiation: a read
// model that sends the lineage block, paired with an actions API whose
// capabilities report declares the versioned generation (the stub's default),
// yields the versioned lineage token, so the confirmation binds the request it
// confirmed and not only the attempt state.
func TestActionConfirmMintsLineageToken(t *testing.T) {
	for _, tc := range lineageActionCases {
		t.Run(tc.action, func(t *testing.T) {
			lineage := precondition.Lineage(tc.action, "prior-request")
			f, _ := newActionFixtureWithPayload(t, tc.phase, "team-a", tc.extra(lineage))
			_, body := f.get(t, tc.path)
			pre := hiddenValue(t, body, "precondition", preconditionRe)
			if !precondition.IsLineageToken(pre) {
				t.Fatalf("confirm precondition = %q, want a versioned lineage token", pre)
			}
			if want := precondition.LineageToken(tc.phase, 2, "", "", lineage); pre != want {
				t.Fatalf("confirm precondition = %q, want %q", pre, want)
			}
		})
	}
}

// TestActionConfirmKeepsLegacyTokenWithoutLineage pins the fallback: a read
// model that sends no lineage block yields the legacy attempt-state token, so
// the console behaves against an older read model exactly as it did.
func TestActionConfirmKeepsLegacyTokenWithoutLineage(t *testing.T) {
	f := newActionFixture(t, "Failed", "team-a")
	_, body := f.get(t, "/runs/r1/retry")
	pre := hiddenValue(t, body, "precondition", preconditionRe)
	if precondition.IsLineageToken(pre) {
		t.Fatalf("legacy read model produced a versioned token %q", pre)
	}
	if want := precondition.Token("Failed", 2, "", ""); pre != want {
		t.Fatalf("legacy precondition = %q, want %q", pre, want)
	}
}

// TestActionConfirmKeepsLegacyTokenWhenActionsAPIIsLegacy pins the other half
// of the capability negotiation: the read model offers lineage, but the
// actions API reports a precondition generation below the versioned one, so
// the confirmation keeps the legacy attempt-state token. A versioned token
// sent to that API would be refused as a precondition mismatch no reload
// recovers, so the console never mints one.
func TestActionConfirmKeepsLegacyTokenWhenActionsAPIIsLegacy(t *testing.T) {
	for _, tc := range lineageActionCases {
		t.Run(tc.action, func(t *testing.T) {
			f, _ := newActionFixtureWithPayload(t, tc.phase, "team-a", tc.extra(precondition.Lineage(tc.action, "prior-request")))
			f.stub.setCapabilities(http.StatusOK, `{"preconditionVersion":1}`)
			_, body := f.get(t, tc.path)
			pre := hiddenValue(t, body, "precondition", preconditionRe)
			if precondition.IsLineageToken(pre) {
				t.Fatalf("legacy actions API produced a versioned token %q", pre)
			}
			if want := precondition.Token(tc.phase, 2, "", ""); pre != want {
				t.Fatalf("precondition = %q, want %q", pre, want)
			}
		})
	}
}

// TestActionConfirmKeepsLegacyTokenWhenCapabilitiesProbeFails pins the
// fail-safe for a definitive legacy answer: an actions API that has no
// capabilities route (pre-negotiation 404) keeps the confirmation on the
// legacy token, exactly as a lower reported version does.
func TestActionConfirmKeepsLegacyTokenWhenCapabilitiesProbeFails(t *testing.T) {
	f, _ := newActionFixtureWithPayload(t, "Failed", "team-a", map[string]any{
		"actionLineage": map[string]any{"retry": precondition.Lineage(actionRetry, "prior-request"), "softStop": precondition.Lineage(actionSoftStop, "other-request")},
	})
	f.stub.setCapabilities(http.StatusNotFound, `{"error":"404 page not found"}`)
	_, body := f.get(t, "/runs/r1/retry")
	pre := hiddenValue(t, body, "precondition", preconditionRe)
	if precondition.IsLineageToken(pre) {
		t.Fatalf("failed capabilities probe produced a versioned token %q", pre)
	}
	if want := precondition.Token("Failed", 2, "", ""); pre != want {
		t.Fatalf("precondition = %q, want %q", pre, want)
	}
}

// TestActionConfirmWithholdsFormWhenCapabilitiesUnknown pins that an
// inconclusive capabilities probe — a server error, a rate limit, or a
// malformed report — offers no confirmation form at all when the read model
// offers lineage: minting a legacy token then would issue an unprotected
// confirmation that stays submittable after the API recovers.
func TestActionConfirmWithholdsFormWhenCapabilitiesUnknown(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"server-error", http.StatusInternalServerError, `{"error":"boom"}`},
		{"rate-limited", http.StatusTooManyRequests, `{"error":"rate limited"}`},
		{"malformed-report", http.StatusOK, `not json`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := newActionFixtureWithPayload(t, "Failed", "team-a", map[string]any{
				"actionLineage": map[string]any{"retry": precondition.Lineage(actionRetry, "prior-request"), "softStop": precondition.Lineage(actionSoftStop, "other-request")},
			})
			f.stub.setCapabilities(tc.status, tc.body)
			code, body := f.get(t, "/runs/r1/retry")
			if code != http.StatusOK || !strings.Contains(body, "capabilities could not be confirmed") {
				t.Fatalf("unknown-capabilities confirm = %d, want the withheld message:\n%s", code, body)
			}
			if strings.Contains(body, `name="requestId"`) || strings.Contains(body, `name="precondition"`) {
				t.Fatalf("unknown capabilities offered a confirmation form:\n%s", body)
			}
		})
	}
}

// TestActionSubmitCarriesLegacyTokenWhenActionsAPIIsLegacy pins the round
// trip: against a legacy actions API the console confirms and submits on the
// legacy wire, so the API never sees a versioned token to refuse as stale.
func TestActionSubmitCarriesLegacyTokenWhenActionsAPIIsLegacy(t *testing.T) {
	f, _ := newActionFixtureWithPayload(t, "Failed", "team-a", map[string]any{
		"actionLineage": map[string]any{"retry": precondition.Lineage(actionRetry, "prior-request"), "softStop": precondition.Lineage(actionSoftStop, "other-request")},
	})
	f.stub.setCapabilities(http.StatusOK, `{"preconditionVersion":1}`)
	_, confirm := f.get(t, "/runs/r1/retry")
	csrf := hiddenValue(t, confirm, "csrf", csrfRe)
	reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
	pre := hiddenValue(t, confirm, "precondition", preconditionRe)
	code, _ := f.postForm(t, "/runs/r1/retry", url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
	if code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	c := f.stub.last()
	if c == nil {
		t.Fatal("actions API never called")
	}
	if precondition.IsLineageToken(c.body.Precondition) {
		t.Fatalf("actions body precondition = %q, want the legacy token", c.body.Precondition)
	}
	if c.body.Precondition != pre {
		t.Fatalf("actions body precondition = %q, want the confirmed token %q", c.body.Precondition, pre)
	}
}

// TestActionCapabilitiesProbeIsCached pins that the console learns the action
// API's precondition generation once: repeated confirmations reuse the cached
// answer instead of probing on every action.
func TestActionCapabilitiesProbeIsCached(t *testing.T) {
	f, _ := newActionFixtureWithPayload(t, "Failed", "team-a", map[string]any{
		"actionLineage": map[string]any{"retry": precondition.Lineage(actionRetry, "prior-request"), "softStop": precondition.Lineage(actionSoftStop, "other-request")},
	})
	for i := 0; i < 3; i++ {
		_, body := f.get(t, "/runs/r1/retry")
		if pre := hiddenValue(t, body, "precondition", preconditionRe); !precondition.IsLineageToken(pre) {
			t.Fatalf("render %d did not mint a versioned token", i)
		}
	}
	if n := f.stub.probeCount(); n != 1 {
		t.Fatalf("capabilities probes = %d, want 1", n)
	}
}

// TestActionSubmitCarriesLineageToken pins that the versioned token rides to
// the action API, so the API checks the same binding the console verified.
func TestActionSubmitCarriesLineageToken(t *testing.T) {
	for _, tc := range lineageActionCases {
		t.Run(tc.action, func(t *testing.T) {
			lineage := precondition.Lineage(tc.action, "prior-request")
			f, _ := newActionFixtureWithPayload(t, tc.phase, "team-a", tc.extra(lineage))
			_, confirm := f.get(t, tc.path)
			csrf := hiddenValue(t, confirm, "csrf", csrfRe)
			reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
			pre := hiddenValue(t, confirm, "precondition", preconditionRe)
			code, _ := f.postForm(t, tc.path, url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
			if code != http.StatusOK {
				t.Fatalf("status = %d", code)
			}
			c := f.stub.last()
			if c == nil {
				t.Fatal("actions API never called")
			}
			if !precondition.IsLineageToken(c.body.Precondition) {
				t.Fatalf("actions body precondition = %q, want a versioned lineage token", c.body.Precondition)
			}
			if c.body.Precondition != pre {
				t.Fatalf("actions body precondition = %q, want the confirmed token %q", c.body.Precondition, pre)
			}
		})
	}
}

// TestActionSubmitRefusesChangedLineage pins the binding the attempt state
// alone cannot express: the request the confirmation was prepared against is
// superseded while the attempt state stays the same, so the old confirmation
// is refused before any call reaches the actions API.
func TestActionSubmitRefusesChangedLineage(t *testing.T) {
	for _, tc := range lineageActionCases {
		t.Run(tc.action, func(t *testing.T) {
			f, mutate := newActionFixtureWithPayload(t, tc.phase, "team-a", tc.extra(precondition.Lineage(tc.action, "prior-request")))
			_, confirm := f.get(t, tc.path)
			csrf := hiddenValue(t, confirm, "csrf", csrfRe)
			reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
			pre := hiddenValue(t, confirm, "precondition", preconditionRe)
			mutate(tc.payload(precondition.Lineage(tc.action, "next-request")))
			code, body := f.postForm(t, tc.path, url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
			if code != http.StatusOK || !strings.Contains(body, "changed since this confirmation") {
				t.Fatalf("changed-lineage submit not refused (status %d):\n%s", code, body)
			}
			if f.stub.last() != nil {
				t.Fatal("actions API was contacted for a confirmation whose lineage moved on")
			}
		})
	}
}

// TestActionSubmitReplaysCurrentRequest pins that a double-submit of the
// current request still reaches the action API: the run now carries the
// submitted request itself, so the confirmation is the one that request was
// prepared for, and the API answers idempotently instead of the console
// refusing locally as stale.
func TestActionSubmitReplaysCurrentRequest(t *testing.T) {
	for _, tc := range lineageActionCases {
		t.Run(tc.action, func(t *testing.T) {
			f, mutate := newActionFixtureWithPayload(t, tc.phase, "team-a", tc.extra(precondition.Lineage(tc.action, "prior-request")))
			_, confirm := f.get(t, tc.path)
			csrf := hiddenValue(t, confirm, "csrf", csrfRe)
			reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
			pre := hiddenValue(t, confirm, "precondition", preconditionRe)
			mutate(tc.payload(precondition.Lineage(tc.action, reqID)))
			f.stub.set(http.StatusOK, `{"result":"already-requested","phase":"`+tc.phase+`"}`)
			code, body := f.postForm(t, tc.path, url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
			if code != http.StatusOK || !strings.Contains(body, "already recorded") {
				t.Fatalf("replayed current request not answered (status %d):\n%s", code, body)
			}
			c := f.stub.last()
			if c == nil {
				t.Fatal("actions API never called for the replayed current request")
			}
			if c.body.RequestID != reqID {
				t.Fatalf("replayed request id = %q, want %q", c.body.RequestID, reqID)
			}
		})
	}
}

// TestActionSubmitReplaysCurrentRequestWithByIDDigest pins the double-submit
// exception in the generation-bound shape: the main lineage carries the
// acceptance sequence, so only the by-ID digest identifies the submitted
// request as the one the run now carries.
func TestActionSubmitReplaysCurrentRequestWithByIDDigest(t *testing.T) {
	for _, tc := range lineageActionCases {
		t.Run(tc.action, func(t *testing.T) {
			f, mutate := newActionFixtureWithPayload(t, tc.phase, "team-a", tc.extra(precondition.Lineage(tc.action, "prior-request")))
			_, confirm := f.get(t, tc.path)
			csrf := hiddenValue(t, confirm, "csrf", csrfRe)
			reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
			pre := hiddenValue(t, confirm, "precondition", preconditionRe)
			retry, softStop := precondition.LineageWithGeneration(precondition.ActionRetry, "other-request", "10"), precondition.LineageWithGeneration(precondition.ActionSoftStop, "other-request", "10")
			retryByID, softStopByID := precondition.Lineage(precondition.ActionRetry, "other-request"), precondition.Lineage(precondition.ActionSoftStop, "other-request")
			if tc.action == actionRetry {
				retry, retryByID = precondition.LineageWithGeneration(precondition.ActionRetry, reqID, "10"), precondition.Lineage(precondition.ActionRetry, reqID)
			} else {
				softStop, softStopByID = precondition.LineageWithGeneration(precondition.ActionSoftStop, reqID, "10"), precondition.Lineage(precondition.ActionSoftStop, reqID)
			}
			mutate(readAPIDetailPayload("r1", tc.phase, "team-a", map[string]any{"actionLineage": map[string]any{"retry": retry, "softStop": softStop, "retryById": retryByID, "softStopById": softStopByID}}))
			f.stub.set(http.StatusOK, `{"result":"already-requested","phase":"`+tc.phase+`"}`)
			code, body := f.postForm(t, tc.path, url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
			if code != http.StatusOK || !strings.Contains(body, "already recorded") {
				t.Fatalf("generation-bound replay not answered (status %d):\n%s", code, body)
			}
			if f.stub.last() == nil {
				t.Fatal("actions API never called for the generation-bound replay")
			}
		})
	}
}

// TestActionSubmitRefusesMismatchedByIDDigest pins that the by-ID exception
// is earned only when the by-ID digest names the submitted request: a
// generation-bound main lineage for the request with a by-ID digest for a
// different one is still refused locally.
func TestActionSubmitRefusesMismatchedByIDDigest(t *testing.T) {
	for _, tc := range lineageActionCases {
		t.Run(tc.action, func(t *testing.T) {
			f, mutate := newActionFixtureWithPayload(t, tc.phase, "team-a", tc.extra(precondition.Lineage(tc.action, "prior-request")))
			_, confirm := f.get(t, tc.path)
			csrf := hiddenValue(t, confirm, "csrf", csrfRe)
			reqID := hiddenValue(t, confirm, "requestId", requestIDRe)
			pre := hiddenValue(t, confirm, "precondition", preconditionRe)
			retry, softStop := precondition.Lineage(precondition.ActionRetry, "other-request"), precondition.Lineage(precondition.ActionSoftStop, "other-request")
			retryByID, softStopByID := precondition.Lineage(precondition.ActionRetry, "other-request"), precondition.Lineage(precondition.ActionSoftStop, "other-request")
			if tc.action == actionRetry {
				retry, retryByID = precondition.LineageWithGeneration(precondition.ActionRetry, reqID, "10"), precondition.Lineage(precondition.ActionRetry, "someone-else")
			} else {
				softStop, softStopByID = precondition.LineageWithGeneration(precondition.ActionSoftStop, reqID, "10"), precondition.Lineage(precondition.ActionSoftStop, "someone-else")
			}
			mutate(readAPIDetailPayload("r1", tc.phase, "team-a", map[string]any{"actionLineage": map[string]any{"retry": retry, "softStop": softStop, "retryById": retryByID, "softStopById": softStopByID}}))
			code, body := f.postForm(t, tc.path, url.Values{"csrf": {csrf}, "requestId": {reqID}, "precondition": {pre}})
			if code != http.StatusOK || !strings.Contains(body, "changed since this confirmation") {
				t.Fatalf("mismatched by-ID replay not refused (status %d):\n%s", code, body)
			}
			if f.stub.last() != nil {
				t.Fatal("actions API was contacted for a mismatched by-ID replay")
			}
		})
	}
}

// TestActionSubmitRefusesForgedReplayRequestID pins that the replay exception
// is earned only by a request id of the shape this console mints: a forged
// value the run's lineage happens to name is still refused before any call
// reaches the actions API.
func TestActionSubmitRefusesForgedReplayRequestID(t *testing.T) {
	for _, tc := range lineageActionCases {
		t.Run(tc.action, func(t *testing.T) {
			f, mutate := newActionFixtureWithPayload(t, tc.phase, "team-a", tc.extra(precondition.Lineage(tc.action, "prior-request")))
			_, confirm := f.get(t, tc.path)
			csrf := hiddenValue(t, confirm, "csrf", csrfRe)
			pre := hiddenValue(t, confirm, "precondition", preconditionRe)
			forged := "console-zzzzzzzzzzzzzzzz"
			mutate(tc.payload(precondition.Lineage(tc.action, forged)))
			code, body := f.postForm(t, tc.path, url.Values{"csrf": {csrf}, "requestId": {forged}, "precondition": {pre}})
			if code != http.StatusOK || !strings.Contains(body, "changed since this confirmation") {
				t.Fatalf("forged request id not refused (status %d):\n%s", code, body)
			}
			if f.stub.last() != nil {
				t.Fatal("actions API was contacted for a forged request id")
			}
		})
	}
}
