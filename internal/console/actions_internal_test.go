package console

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/operatorapi"
	"github.com/misospace/courier/internal/precondition"
	"github.com/misospace/courier/internal/readapi"
)

func TestClassifyActionResponse(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   actionKind
		result string
		phase  string
		reason string
	}{
		{"requested", http.StatusAccepted, `{"action":"retry","result":"requested","phase":"Failed","retry":{"state":"Requested"}}`, actionRequested, "requested", "Failed", ""},
		{"already-requested", http.StatusOK, `{"action":"retry","result":"already-requested","phase":"Failed"}`, actionAlreadyRequested, "already-requested", "Failed", ""},
		{"superseding", http.StatusAccepted, `{"action":"retry","result":"superseding","phase":"Failed"}`, actionSuperseding, "superseding", "Failed", ""},
		{"refused-phase", http.StatusConflict, `{"action":"retry","result":"refused","phase":"Running","reason":"not-retryable-phase"}`, actionRefused, "refused", "Running", "not-retryable-phase"},
		{"refused-conflict", http.StatusConflict, `{"action":"retry","result":"refused","reason":"conflict"}`, actionRefused, "refused", "", "conflict"},
		{"unauthorized", http.StatusUnauthorized, `{"error":"the operator action API requires a valid bearer token"}`, actionUnauthorized, "", "", ""},
		{"namespace-denied", http.StatusForbidden, `{"error":"namespace outside owned"}`, actionNamespaceDenied, "", "", ""},
		{"not-found", http.StatusNotFound, `{"error":"no such run in namespace x"}`, actionNotFound, "", "", ""},
		{"rate-limited", http.StatusTooManyRequests, `{"error":"rate limited"}`, actionRateLimited, "", "", ""},
		{"unavailable-503", http.StatusServiceUnavailable, `{"error":"busy"}`, actionUncertain, "", "", ""},
		{"shape-mismatch", http.StatusBadRequest, `{"error":"requires exactly one JSON object"}`, actionAPIMismatch, "", "", ""},
		{"media-type-mismatch", http.StatusUnsupportedMediaType, `{"error":"json only"}`, actionAPIMismatch, "", "", ""},
		{"internal-500", http.StatusInternalServerError, `{"error":"the operator action failed"}`, actionUncertain, "", "", ""},
		{"2xx-unknown-result", http.StatusOK, `{"action":"retry","result":"brand-new"}`, actionAPIMismatch, "", "", ""},
		{"2xx-empty-body", http.StatusOK, ``, actionAPIMismatch, "", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyActionResponse(tc.status, []byte(tc.body))
			if got.kind != tc.want {
				t.Fatalf("kind = %v, want %v", got.kind, tc.want)
			}
			if got.result != tc.result || got.phase != tc.phase || got.reason != tc.reason {
				t.Fatalf("fields result=%q phase=%q reason=%q, want result=%q phase=%q reason=%q", got.result, got.phase, got.reason, tc.result, tc.phase, tc.reason)
			}
		})
	}
}

func TestClassifyActionProjectsControl(t *testing.T) {
	got := classifyActionResponse(http.StatusAccepted, []byte(`{"action":"soft-stop","result":"requested","phase":"Running","control":{"requested":true,"acknowledged":false}}`))
	if got.kind != actionRequested || got.Control == nil || !got.Control.Requested || got.Control.Acknowledged {
		t.Fatalf("soft-stop control not projected: %+v", got)
	}
}

func TestMintAndValidateActionRequestID(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 32; i++ {
		id, err := mintActionRequestID()
		if err != nil {
			t.Fatal(err)
		}
		if !validActionRequestID(id) {
			t.Fatalf("minted id %q rejected by validator", id)
		}
		if seen[id] {
			t.Fatalf("duplicate minted id %q", id)
		}
		seen[id] = true
	}
	for _, bad := range []string{"", "console-", "console-XYZ0123456789ab", "console-0123456789abcdef0", "console-0123456789abcde", "console-0123456789abcdeg", "req-1", "console-0123456789abcdef/../x"} {
		if validActionRequestID(bad) {
			t.Errorf("validator accepted malformed id %q", bad)
		}
	}
}

func TestActionsClientPostPathAuthAndBody(t *testing.T) {
	var gotPath, gotMethod, gotAuth, gotCT, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotMethod, gotAuth, gotCT = r.URL.Path, r.Method, r.Header.Get("Authorization"), r.Header.Get("Content-Type")
		buf := make([]byte, r.ContentLength)
		_, _ = r.Body.Read(buf)
		gotBody = string(buf)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"action":"retry","namespace":"team-a","run":"r1","requestId":"console-0123456789abcdef","result":"requested","phase":"Failed","retry":{"state":"Requested"}}`))
	}))
	defer srv.Close()
	client, err := newHTTPActionsClient(srv.URL, []byte("actions-bearer"), 0)
	if err != nil {
		t.Fatal(err)
	}
	out := client.post(t.Context(), actionRetryPathSuffix, "r1", actionRequestBody{Namespace: "team-a", RequestID: "console-0123456789abcdef", Reason: "unblocked", Actor: "courier-console"})
	if out.kind != actionRequested || out.Retry == nil || out.Retry.State != "Requested" {
		t.Fatalf("outcome = %+v", out)
	}
	if gotPath != "/v1/runs/r1/retry" {
		t.Fatalf("path = %q, want /v1/runs/r1/retry", gotPath)
	}
	if gotMethod != http.MethodPost {
		t.Fatalf("method = %q, want POST", gotMethod)
	}
	if gotAuth != "Bearer actions-bearer" {
		t.Fatalf("authorization = %q", gotAuth)
	}
	if !strings.HasPrefix(gotCT, "application/json") {
		t.Fatalf("content-type = %q", gotCT)
	}
	var body actionRequestBody
	if err := json.Unmarshal([]byte(gotBody), &body); err != nil {
		t.Fatalf("request body %q: %v", gotBody, err)
	}
	if body.RequestID != "console-0123456789abcdef" || body.Namespace != "team-a" || body.Reason != "unblocked" || body.Actor != "courier-console" {
		t.Fatalf("body = %+v", body)
	}
}

func TestActionsClientSoftStopPath(t *testing.T) {
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"action":"soft-stop","result":"requested","phase":"Running","control":{"requested":true}}`))
	}))
	defer srv.Close()
	client, _ := newHTTPActionsClient(srv.URL, []byte("t"), 0)
	out := client.post(t.Context(), actionSoftStopPathSuffix, "run-2", actionRequestBody{RequestID: "console-0123456789abcdef"})
	if gotPath != "/v1/runs/run-2/soft-stop" {
		t.Fatalf("path = %q", gotPath)
	}
	if out.kind != actionRequested || out.Control == nil || !out.Control.Requested {
		t.Fatalf("outcome = %+v", out)
	}
}

func TestActionsClientUnreachableIsUnavailable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	srv.Close() // refused connection: provably unreached, nothing recorded
	client, err := newHTTPActionsClient(srv.URL, []byte("t"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if out := client.post(t.Context(), actionRetryPathSuffix, "r", actionRequestBody{RequestID: "console-0123456789abcdef"}); out.kind != actionUnavailable {
		t.Fatalf("unreachable outcome = %v, want actionUnavailable", out.kind)
	}
}

func TestNewHTTPActionsClientRejectsBadURL(t *testing.T) {
	for _, bad := range []string{"", "not a url", "ftp://host", "http://host/?q=1", "http://user:pw@host", "http://host#frag", "https://"} {
		if _, err := newHTTPActionsClient(bad, []byte("t"), 0); err == nil {
			t.Errorf("newHTTPActionsClient(%q) = nil error, want rejection", bad)
		}
	}
	// A base path is allowed (a proxied prefix), like the read and contribute
	// clients; it composes ahead of the action path.
	if _, err := newHTTPActionsClient("https://gateway/courier-operator-api", []byte("t"), 0); err != nil {
		t.Errorf("newHTTPActionsClient with a base path = %v, want acceptance", err)
	}
}

// TestActionsClientCapabilitiesProbe pins the lazy capabilities probe: the
// client GETs the report with the actions bearer, decodes the declared
// precondition version, and caches the definitive answer, so repeated calls
// probe once.
func TestActionsClientCapabilitiesProbe(t *testing.T) {
	var mu sync.Mutex
	var probes int
	var sawPath, sawAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		sawPath, sawAuth = r.URL.Path, r.Header.Get("Authorization")
		probes++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"preconditionVersion":`+strconv.Itoa(precondition.PreconditionVersion)+`}`)
	}))
	defer srv.Close()
	client, err := newHTTPActionsClient(srv.URL, []byte("actions-bearer"), 0)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if got, known := client.preconditionVersion(context.Background()); got != precondition.PreconditionVersion || !known {
			t.Fatalf("call %d: preconditionVersion = %d, known=%v, want %d, true", i, got, known, precondition.PreconditionVersion)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if probes != 1 {
		t.Fatalf("probe count = %d, want 1: the definitive answer must be cached", probes)
	}
	if sawPath != actionCapabilitiesPath {
		t.Errorf("probe path = %q, want %q", sawPath, actionCapabilitiesPath)
	}
	if sawAuth != "Bearer actions-bearer" {
		t.Errorf("probe auth = %q, want the actions bearer", sawAuth)
	}
}

// TestActionsClientCapabilitiesProbeDefinitiveFailures pins that a definitive
// server answer — the route is absent, the credential is refused, or the
// report parses (even at a lower generation) — reports its version as known
// and is cached, so repeated calls do not re-probe.
func TestActionsClientCapabilitiesProbeDefinitiveFailures(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"pre-negotiation-404", http.StatusNotFound, `{"error":"404 page not found"}`},
		{"unauthorized", http.StatusUnauthorized, `{"error":"unauthorized"}`},
		{"forbidden", http.StatusForbidden, `{"error":"forbidden"}`},
		{"absent-field", http.StatusOK, `{}`},
		{"legacy-version", http.StatusOK, `{"preconditionVersion":1}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var probes int
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				probes++
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()
			client, err := newHTTPActionsClient(srv.URL, []byte("actions-bearer"), 0)
			if err != nil {
				t.Fatal(err)
			}
			want := 0
			if tc.name == "legacy-version" {
				want = 1
			}
			for i := 0; i < 3; i++ {
				if got, known := client.preconditionVersion(context.Background()); got != want || !known {
					t.Fatalf("call %d: preconditionVersion = %d, known=%v, want %d, true", i, got, known, want)
				}
			}
			if probes != 1 {
				t.Fatalf("probe count = %d, want 1: a definitive answer must be cached", probes)
			}
		})
	}
}

// TestActionsClientCapabilitiesLegacyAnswerExpires pins that a definitive
// below-version answer is cached only briefly: an API upgraded under a
// running console must be re-probed so it earns its versioned token,
// instead of staying pinned to the legacy wire by the first probe.
func TestActionsClientCapabilitiesLegacyAnswerExpires(t *testing.T) {
	var mu sync.Mutex
	var probes int
	upgraded := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		probes++
		up := upgraded
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if up {
			_, _ = io.WriteString(w, `{"preconditionVersion":`+strconv.Itoa(precondition.PreconditionVersion)+`}`)
			return
		}
		_, _ = io.WriteString(w, `{"preconditionVersion":1}`)
	}))
	defer srv.Close()
	client, err := newHTTPActionsClient(srv.URL, []byte("actions-bearer"), 0)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	client.now = func() time.Time { return now }
	if got, known := client.preconditionVersion(context.Background()); got != 1 || !known {
		t.Fatalf("legacy probe: preconditionVersion = %d, known=%v, want 1, true", got, known)
	}
	if got, known := client.preconditionVersion(context.Background()); got != 1 || !known {
		t.Fatalf("cached legacy probe: preconditionVersion = %d, known=%v, want 1, true", got, known)
	}
	mu.Lock()
	if probes != 1 {
		t.Fatalf("probe count = %d, want 1 before expiry", probes)
	}
	upgraded = true
	mu.Unlock()
	now = now.Add(legacyCapabilitiesTTL + time.Second)
	if got, known := client.preconditionVersion(context.Background()); got != precondition.PreconditionVersion || !known {
		t.Fatalf("after expiry and upgrade: preconditionVersion = %d, known=%v, want %d, true", got, known, precondition.PreconditionVersion)
	}
	mu.Lock()
	defer mu.Unlock()
	if probes != 2 {
		t.Fatalf("probe count = %d, want 2: the expired legacy answer must be re-probed", probes)
	}
}

// TestActionsClientCapabilitiesProbeUnreachableIsRetried pins that a
// connection refusal is unknown, not definitive legacy: the probe is not
// cached, and a server that comes up on the same address is earned its
// versioned token on the next call.
func TestActionsClientCapabilitiesProbeUnreachableIsRetried(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close() // nothing listens: connection refused
	client, err := newHTTPActionsClient("http://"+addr, []byte("actions-bearer"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, known := client.preconditionVersion(context.Background()); got != 0 || known {
		t.Fatalf("unreachable: preconditionVersion = %d, known=%v, want 0, false", got, known)
	}
	ln2, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer ln2.Close()
	go func() {
		_ = http.Serve(ln2, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"preconditionVersion":`+strconv.Itoa(precondition.PreconditionVersion)+`}`)
		}))
	}()
	if got, known := client.preconditionVersion(context.Background()); got != precondition.PreconditionVersion || !known {
		t.Fatalf("recovered: preconditionVersion = %d, known=%v, want %d, true", got, known, precondition.PreconditionVersion)
	}
}

// TestActionsClientCapabilitiesProbeRetriesTransient pins that an
// inconclusive failure — 429, 5xx, or a malformed or empty report — is not
// cached as evidence of a legacy server: the next call retries the probe,
// and a recovered API earns its versioned token.
func TestActionsClientCapabilitiesProbeRetriesTransient(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"rate-limited", http.StatusTooManyRequests, `{"error":"rate limited"}`},
		{"server-error", http.StatusInternalServerError, `{"error":"boom"}`},
		{"service-unavailable", http.StatusServiceUnavailable, `{"error":"busy"}`},
		{"bad-gateway", http.StatusBadGateway, `{"error":"bad gateway"}`},
		{"malformed-report", http.StatusOK, `not json`},
		{"empty-body", http.StatusOK, ``},
		{"null-body", http.StatusOK, `null`},
		{"null-version", http.StatusOK, `{"preconditionVersion":null}`},
		{"string-version", http.StatusOK, `{"preconditionVersion":"2"}`},
		{"redirect", http.StatusFound, `{"error":"moved"}`},
		{"other-2xx", http.StatusCreated, `{"preconditionVersion":` + strconv.Itoa(precondition.PreconditionVersion) + `}`},
		{"bad-request", http.StatusBadRequest, `{"error":"bad request"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var probes int
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				probes++
				if probes == 1 {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tc.status)
					_, _ = io.WriteString(w, tc.body)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"preconditionVersion":`+strconv.Itoa(precondition.PreconditionVersion)+`}`)
			}))
			defer srv.Close()
			client, err := newHTTPActionsClient(srv.URL, []byte("actions-bearer"), 0)
			if err != nil {
				t.Fatal(err)
			}
			if got, known := client.preconditionVersion(context.Background()); got != 0 || known {
				t.Fatalf("first call: preconditionVersion = %d, known=%v, want 0, false (inconclusive failure)", got, known)
			}
			if got, known := client.preconditionVersion(context.Background()); got != precondition.PreconditionVersion || !known {
				t.Fatalf("second call: preconditionVersion = %d, known=%v, want %d, true (recovered)", got, known, precondition.PreconditionVersion)
			}
			if probes != 2 {
				t.Fatalf("probe count = %d, want 2: a transient failure must be retried", probes)
			}
		})
	}
}

// TestActionsWireContractPinsOperatorAPI pins the console's action wire shapes
// to the operator action API's exported types. The console never links that
// package in production, so these constants and JSON tags are the contract; a
// rename on either side fails here rather than silently mis-routing an action.
func TestActionsWireContractPinsOperatorAPI(t *testing.T) {
	// Paths: the console composes /v1/runs/{name}/<verb> from a prefix and a
	// suffix; the operator action API declares the same route with a {name}
	// segment.
	if got, want := actionRetryPathPrefix+"r1"+actionRetryPathSuffix, strings.ReplaceAll(operatorapi.PathRetry, "{name}", "r1"); got != want {
		t.Errorf("retry path = %q, want %q", got, want)
	}
	if got, want := actionRetryPathPrefix+"r1"+actionSoftStopPathSuffix, strings.ReplaceAll(operatorapi.PathSoftStop, "{name}", "r1"); got != want {
		t.Errorf("soft-stop path = %q, want %q", got, want)
	}
	// The capabilities report route the console probes before it mints a
	// versioned token must equal the operator action API's declared route.
	if actionCapabilitiesPath != operatorapi.PathCapabilities {
		t.Errorf("capabilities path = %q, want %q", actionCapabilitiesPath, operatorapi.PathCapabilities)
	}

	// Result vocabulary: the operator action API's exported ActionResult must
	// decode into the console's actionResponse with identical field names.
	wire, err := json.Marshal(operatorapi.ActionResult{
		Action: "retry", Namespace: "team-a", Run: "r1", RequestID: "abc", Phase: "Failed",
		Result: "requested",
		Retry:  &operatorapi.RetryState{State: "Requested", Reason: "upstream-closed"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var decoded actionResponse
	if err := json.Unmarshal(wire, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Result != "requested" || decoded.Phase != "Failed" || decoded.Run != "r1" || decoded.RequestID != "abc" {
		t.Fatalf("wire decode = %+v", decoded)
	}
	if decoded.Retry == nil || decoded.Retry.State != "Requested" || decoded.Retry.Reason != "upstream-closed" {
		t.Fatalf("retry projection = %+v", decoded.Retry)
	}

	// Request body: the console must send exactly the fields the action API
	// accepts, and reject an unknown field the way the API does.
	body, err := json.Marshal(actionRequestBody{Namespace: "n", RequestID: "r", Reason: "why", Actor: "me"})
	if err != nil {
		t.Fatal(err)
	}
	fields := map[string]json.RawMessage{}
	if err := json.Unmarshal(body, &fields); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"namespace", "requestId", "reason", "actor"} {
		if _, present := fields[key]; !present {
			t.Errorf("request body missing %q", key)
		}
	}
	if _, ok := fields["delete"]; ok {
		t.Error("request body carries a delete field")
	}

	// The result words the console branches on must equal the operator action
	// API's, or a consumed result would fall through to "did not answer as
	// expected". The reason bound must match so the console never sends a note
	// the API refuses with a shape 400.
	for _, tc := range []struct {
		name    string
		console string
		api     string
	}{
		{"requested", resultRequested, operatorapi.ResultRequested},
		{"already-requested", resultAlreadyRequested, operatorapi.ResultAlreadyRequested},
		{"superseding", resultSuperseding, operatorapi.ResultSuperseding},
		{"refused", resultRefused, operatorapi.ResultRefused},
	} {
		if tc.console != tc.api {
			t.Errorf("result word %q: console %q, operatorapi %q", tc.name, tc.console, tc.api)
		}
	}
	if actionReasonRunes != operatorapi.MaxReasonRunes {
		t.Errorf("reason bound: console %d, operatorapi %d", actionReasonRunes, operatorapi.MaxReasonRunes)
	}
}

// TestActionEligiblePinsCRDPhases pins the console's phase gate to the CRD's
// phase constants so the affordance preview cannot drift from the authority the
// action API applies. The action API is still authoritative at submit time.
func TestActionEligiblePinsCRDPhases(t *testing.T) {
	retryEligible := map[courierv1alpha1.Phase]bool{
		courierv1alpha1.PhaseFailed:     true,
		courierv1alpha1.PhaseNeedsHuman: true,
	}
	for phase, want := range map[courierv1alpha1.Phase]bool{
		courierv1alpha1.PhaseFailed:          true,
		courierv1alpha1.PhaseNeedsHuman:      true,
		courierv1alpha1.PhaseRunning:         false,
		courierv1alpha1.PhaseDone:            false,
		courierv1alpha1.PhaseAlreadyDone:     false,
		courierv1alpha1.PhaseBlockedExternal: false,
		courierv1alpha1.PhasePending:         false,
		courierv1alpha1.PhaseVerifying:       false,
		"":                                   false,
	} {
		if got := actionEligible(actionRetry, string(phase)); got != want {
			t.Errorf("retry eligible for phase %q = %v, want %v", phase, got, want)
		}
		if _, listed := retryEligible[phase]; listed != want {
			t.Errorf("phase %q test-table inconsistency", phase)
		}
		if got := actionEligible(actionSoftStop, string(phase)); got != (phase == courierv1alpha1.PhaseRunning) {
			t.Errorf("soft-stop eligible for phase %q = %v, want only Running", phase, got)
		}
	}
}

// TestSourceAttemptPosturePinsReadAPI pins the mirrored posture word: the
// console's retry gate hides the affordance exactly when the read API says the
// run already launched its one replacement, so a vocabulary drift could never
// silently re-offer a retry the action API refuses.
func TestSourceAttemptPosturePinsReadAPI(t *testing.T) {
	if sourceAttemptPostureRequeued != readapi.SourceAttemptPostureRequeued {
		t.Fatalf("posture = %q, want %q", sourceAttemptPostureRequeued, readapi.SourceAttemptPostureRequeued)
	}
}
