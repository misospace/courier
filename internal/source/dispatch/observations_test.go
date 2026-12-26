package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/misospace/courier/internal/connector"
	"github.com/misospace/courier/internal/source"
)

// observationHandoutToken is a stand-in hand-out token embedded in the opaque
// work ID the shared fixture carries, so every contract test proves the wire
// body never leaks it (misospace/courier#1016).
const observationHandoutToken = "handout-secret-never-send"

// observationWorkRef is the credential-free projection the route must receive
// as work.itemId for testObservation's queue-backed follow-up.
const observationWorkRef = "followup-pr/acme/widgets#7/item-7@1"

// testObservation is one fully-populated execution observation: a run in a
// non-UTC location, a mapped work mode, and a pull request URL, so the
// contract tests exercise every shape the body can carry. Its opaque work ID
// is a real queue-backed follow-up descriptor that embeds a hand-out token, so
// the guard also fixes that the token never reaches the wire.
func testObservation() source.ExecutionObservation {
	return source.ExecutionObservation{
		RunUID:       "run-uid-1",
		RunNamespace: "team-a",
		RunName:      "coder-run-1",
		WorkItemID: EncodeWorkID(Task{
			Type:        "followup-pr",
			PullRequest: &PullRequest{Repo: "acme/widgets", Number: 7},
			PRFixItem:   &PRFixItem{ID: "item-7", Generation: 1, HandoutToken: observationHandoutToken},
		}),
		WorkIdentity: observationWorkRef,
		Mode:         "resolve-issue",
		Source:       "dispatch",
		State:        source.ExecutionSucceeded,
		ObservedAt:   time.Date(2026, 10, 29, 14, 30, 45, 0, time.FixedZone("UTC+2", 7200)),
		PR:           "https://github.com/acme/widgets/pull/7",
	}
}

// assertObservationCapability checks the capability catalogue gauge for the
// execution-observations capability: exactly the given state is present, and
// no other state's series survives it.
func assertObservationCapability(t *testing.T, reg *prometheus.Registry, state string) {
	t.Helper()
	labels := map[string]string{
		"connector":  defaultConnectorName,
		"capability": connector.CapabilityExecutionObservations,
		"state":      state,
	}
	got, ok := gaugeValue(t, reg, connector.MetricCapabilityInfo, labels)
	if !ok || got != 1 {
		t.Fatalf("capability gauge state %q = %v present=%v, want 1", state, got, ok)
	}
	for _, other := range connector.CapabilityStates {
		if other == state {
			continue
		}
		if _, ok := findSeries(t, reg, connector.MetricCapabilityInfo, map[string]string{
			"connector":  defaultConnectorName,
			"capability": connector.CapabilityExecutionObservations,
			"state":      other,
		}); ok {
			t.Fatalf("capability gauge state %q must not survive alongside %q", other, state)
		}
	}
}

// observationCapture records the wire state of one observations POST.
type observationCapture struct {
	method string
	path   string
	auth   string
	body   map[string]any
}

// TestObservationContractGuard fixes the wire contract of the
// execution-observation route (misospace/courier#633): the request shape and
// the body spelling are a contract with the Dispatch server, so the tests
// assert exact values.
func TestObservationContractGuard(t *testing.T) {
	var got observationCapture
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = observationCapture{method: r.Method, path: r.URL.Path, auth: r.Header.Get("Authorization")}
		if err := json.NewDecoder(r.Body).Decode(&got.body); err != nil {
			t.Errorf("decode observations body: %v", err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	obs := testObservation()
	observedAt := obs.ObservedAt
	want := map[string]any{
		"version":           float64(1),
		"idempotencyKey":    fmt.Sprintf("execution/run-uid-1/succeeded/%d", observedAt.UTC().UnixMilli()),
		"agent":             "worker",
		"source":            "dispatch",
		"run":               map[string]any{"uid": "run-uid-1", "namespace": "team-a", "name": "coder-run-1"},
		"work":              map[string]any{"itemId": observationWorkRef, "identity": observationWorkRef, "mode": "resolve-issue", "type": "implement"},
		"state":             "succeeded",
		"observedAt":        "2026-10-29T12:30:45Z",
		"pullRequestNumber": float64(7),
		"pullRequestUrl":    "https://github.com/acme/widgets/pull/7",
	}
	if err := client.ReportExecution(ctx, obs); err != nil {
		t.Fatalf("ReportExecution() error = %v", err)
	}
	if got.method != http.MethodPost || got.path != "/api/agent-work/observations" {
		t.Errorf("request = %s %s, want POST /api/agent-work/observations", got.method, got.path)
	}
	if got.auth != "Bearer secret-token" {
		t.Errorf("Authorization = %q, want %q", got.auth, "Bearer secret-token")
	}
	if !reflect.DeepEqual(got.body, want) {
		t.Errorf("body = %#v, want %#v", got.body, want)
	}
	// The opaque work ID embeds a hand-out token. Neither the token nor the
	// raw encoded ID may reach the wire (#1016).
	if raw, err := json.Marshal(got.body); err != nil {
		t.Fatalf("marshal captured body: %v", err)
	} else if leaked := string(raw); strings.Contains(leaked, observationHandoutToken) || strings.Contains(leaked, obs.WorkItemID) {
		t.Errorf("observation body leaked the opaque work ID or its hand-out token: %s", leaked)
	}

	workShapes := []struct {
		name     string
		mode     string
		wantWork map[string]any
	}{
		{
			name:     "resolve-issue maps to implement",
			mode:     "resolve-issue",
			wantWork: map[string]any{"itemId": observationWorkRef, "identity": observationWorkRef, "mode": "resolve-issue", "type": "implement"},
		},
		{
			name:     "fix-pr maps to followup-pr",
			mode:     "fix-pr",
			wantWork: map[string]any{"itemId": observationWorkRef, "identity": observationWorkRef, "mode": "fix-pr", "type": "followup-pr"},
		},
		{
			name:     "unknown mode carries no type",
			mode:     "rebase",
			wantWork: map[string]any{"itemId": observationWorkRef, "identity": observationWorkRef, "mode": "rebase"},
		},
	}
	for _, tc := range workShapes {
		t.Run(tc.name, func(t *testing.T) {
			obs := testObservation()
			obs.Mode = tc.mode
			obs.PR = ""
			if err := client.ReportExecution(ctx, obs); err != nil {
				t.Fatalf("ReportExecution() error = %v", err)
			}
			if !reflect.DeepEqual(got.body["work"], tc.wantWork) {
				t.Errorf("work = %#v, want %#v", got.body["work"], tc.wantWork)
			}
			if _, present := got.body["pullRequestNumber"]; present {
				t.Error("pullRequestNumber must be absent without a pull request")
			}
			if _, present := got.body["pullRequestUrl"]; present {
				t.Error("pullRequestUrl must be absent without a pull request")
			}
		})
	}

	prShapes := []struct {
		name       string
		pr         string
		wantNumber bool
		wantURL    bool
	}{
		{name: "absent omits both keys", pr: ""},
		{name: "number only carries no url", pr: "77", wantNumber: true},
		{name: "url carries number and url", pr: "https://github.com/acme/widgets/pull/7", wantNumber: true, wantURL: true},
		{name: "unparseable omits both keys without error", pr: "not-a-pr"},
	}
	for _, tc := range prShapes {
		t.Run(tc.name, func(t *testing.T) {
			obs := testObservation()
			obs.PR = tc.pr
			if err := client.ReportExecution(ctx, obs); err != nil {
				t.Fatalf("ReportExecution() error = %v", err)
			}
			if _, present := got.body["pullRequestNumber"]; present != tc.wantNumber {
				t.Errorf("pullRequestNumber present = %v, want %v", present, tc.wantNumber)
			}
			if _, present := got.body["pullRequestUrl"]; present != tc.wantURL {
				t.Errorf("pullRequestUrl present = %v, want %v", present, tc.wantURL)
			}
		})
	}
}

// TestObservationLocalValidation fixes the client's pre-flight check: an
// unaddressable observation fails before any HTTP round trip.
func TestObservationLocalValidation(t *testing.T) {
	var hits int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	obs := testObservation()
	obs.RunUID = ""
	if err := client.ReportExecution(ctx, obs); err == nil {
		t.Fatal("ReportExecution() without a run UID = nil, want a validation failure")
	}
	obs = testObservation()
	obs.WorkItemID = ""
	if err := client.ReportExecution(ctx, obs); err == nil {
		t.Fatal("ReportExecution() without a work item ID = nil, want a validation failure")
	}
	if hits != 0 {
		t.Fatalf("observations round trips = %d, want 0 for unaddressable input", hits)
	}
}

// TestObservationIdempotencyKeyStability fixes the delivery idempotency key:
// byte-identical re-sends of the same observation share the key, and a
// changed observation time yields a different one. Restart convergence is
// not this key's job: it comes from the source keying current state by
// (RunUID, State) as an upsert.
func TestObservationIdempotencyKeyStability(t *testing.T) {
	var keys []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode observations body: %v", err)
		}
		keys = append(keys, fmt.Sprint(body["idempotencyKey"]))
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	obs := testObservation()
	if err := client.ReportExecution(ctx, obs); err != nil {
		t.Fatal(err)
	}
	if err := client.ReportExecution(ctx, obs); err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || keys[0] != keys[1] {
		t.Fatalf("idempotency keys for the same observation = %v, want two equal keys", keys)
	}
	obs.ObservedAt = obs.ObservedAt.Add(time.Millisecond)
	if err := client.ReportExecution(ctx, obs); err != nil {
		t.Fatal(err)
	}
	if keys[2] == keys[0] {
		t.Fatalf("idempotency key %q must change when the observation time changes", keys[2])
	}
}

// TestObservationLatchesUnsupportedRoute fixes the version-skew latch: a bare
// 404/405/501 on the route proves the deployment has not adopted it, so the
// client latches unsupported for the process, the capability gauge flips, and
// every further report short-circuits without an HTTP round trip.
func TestObservationLatchesUnsupportedRoute(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented} {
		t.Run(fmt.Sprintf("HTTP_%d", status), func(t *testing.T) {
			var hits int
			f := newDiagnosticsFixture(t, nil, func(f *diagnosticsFixture, w http.ResponseWriter, r *http.Request) {
				hits++
				w.WriteHeader(status)
			})
			obs := testObservation()
			err := f.client.ReportExecution(context.Background(), obs)
			if !errors.Is(err, source.ErrUnsupportedExecutionObservations) {
				t.Fatalf("ReportExecution() error = %v, want %v", err, source.ErrUnsupportedExecutionObservations)
			}
			assertObservationCapability(t, f.reg, connector.CapabilityUnsupported)
			if err := f.client.ReportExecution(context.Background(), obs); !errors.Is(err, source.ErrUnsupportedExecutionObservations) {
				t.Fatalf("second ReportExecution() error = %v, want %v", err, source.ErrUnsupportedExecutionObservations)
			}
			if hits != 1 {
				t.Fatalf("observations round trips = %d, want 1 (the latch must short-circuit)", hits)
			}
		})
	}
}

// failingDoer is an HTTP transport that fails every request, standing in for
// a network failure short of a server response.
type failingDoer struct{}

func (failingDoer) Do(*http.Request) (*http.Response, error) {
	return nil, errors.New("connection refused")
}

// TestObservationNonLatchingFailures fixes the other side of the latch:
// authentication failures, rate limits, 5xx, and transport failures stay
// distinct retryable classes — they never read as "unsupported", never latch,
// and a later 2xx against a fixed endpoint still succeeds.
func TestObservationNonLatchingFailures(t *testing.T) {
	for _, status := range []int{
		http.StatusBadRequest,
		http.StatusUnauthorized,
		http.StatusForbidden,
		http.StatusConflict,
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusServiceUnavailable,
	} {
		t.Run(fmt.Sprintf("HTTP_%d", status), func(t *testing.T) {
			code := status
			f := newDiagnosticsFixture(t, nil, func(f *diagnosticsFixture, w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(code)
			})
			obs := testObservation()
			err := f.client.ReportExecution(context.Background(), obs)
			if err == nil {
				t.Fatal("ReportExecution() error = nil, want a failure")
			}
			if errors.Is(err, source.ErrUnsupportedExecutionObservations) {
				t.Fatalf("failure %v must not read as unsupported", err)
			}
			assertObservationCapability(t, f.reg, connector.CapabilitySupported)
			code = http.StatusNoContent
			if err := f.client.ReportExecution(context.Background(), obs); err != nil {
				t.Fatalf("ReportExecution() after the endpoint recovered = %v, want nil", err)
			}
			assertObservationCapability(t, f.reg, connector.CapabilitySupported)
		})
	}

	t.Run("transport-failure", func(t *testing.T) {
		f := newDiagnosticsFixture(t, nil, func(f *diagnosticsFixture, w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		})
		original := f.client.httpClient
		f.client.httpClient = failingDoer{}
		obs := testObservation()
		err := f.client.ReportExecution(context.Background(), obs)
		if err == nil {
			t.Fatal("ReportExecution() error = nil, want a transport failure")
		}
		if errors.Is(err, source.ErrUnsupportedExecutionObservations) {
			t.Fatalf("failure %v must not read as unsupported", err)
		}
		assertObservationCapability(t, f.reg, connector.CapabilitySupported)
		f.client.httpClient = original
		if err := f.client.ReportExecution(context.Background(), obs); err != nil {
			t.Fatalf("ReportExecution() after the transport recovered = %v, want nil", err)
		}
		assertObservationCapability(t, f.reg, connector.CapabilitySupported)
	})
}

// observingFakeClient adds the optional execution-observation seam to the
// minimal client contract, recording exactly what the adapter forwards.
type observingFakeClient struct {
	basicClient
	observations []source.ExecutionObservation
}

func (c *observingFakeClient) ReportExecution(_ context.Context, obs source.ExecutionObservation) error {
	c.observations = append(c.observations, obs)
	return nil
}

// TestAdapterReportExecutionDegradation fixes the adapter boundary: a client
// without the observation seam reports the permanent unsupported posture
// instead of emulating the report, a client with it forwards untouched, and
// the capability gauge follows the seam.
func TestAdapterReportExecutionDegradation(t *testing.T) {
	t.Run("client without seam", func(t *testing.T) {
		reg := prometheus.NewRegistry()
		adapter := New(&basicClient{}, WithConnectorDiagnostics(connector.NewEmitter(reg, nil)))
		err := adapter.ReportExecution(context.Background(), testObservation())
		if !errors.Is(err, source.ErrUnsupportedExecutionObservations) {
			t.Fatalf("ReportExecution() error = %v, want %v", err, source.ErrUnsupportedExecutionObservations)
		}
		assertObservationCapability(t, reg, connector.CapabilityUnsupported)
	})

	t.Run("client with seam", func(t *testing.T) {
		observing := &observingFakeClient{}
		reg := prometheus.NewRegistry()
		adapter := New(observing, WithConnectorDiagnostics(connector.NewEmitter(reg, nil)))
		obs := testObservation()
		if err := adapter.ReportExecution(context.Background(), obs); err != nil {
			t.Fatalf("ReportExecution() error = %v", err)
		}
		if len(observing.observations) != 1 || !reflect.DeepEqual(observing.observations[0], obs) {
			t.Fatalf("forwarded observations = %+v, want one unaltered copy of %+v", observing.observations, obs)
		}
		assertObservationCapability(t, reg, connector.CapabilitySupported)
	})

	t.Run("empty work item", func(t *testing.T) {
		observing := &observingFakeClient{}
		adapter := New(observing)
		obs := testObservation()
		obs.WorkItemID = ""
		err := adapter.ReportExecution(context.Background(), obs)
		if !errors.Is(err, ErrEmptyWorkItemID) {
			t.Fatalf("ReportExecution() error = %v, want %v", err, ErrEmptyWorkItemID)
		}
		if len(observing.observations) != 0 {
			t.Fatalf("forwarded observations = %+v, want none for an unaddressable observation", observing.observations)
		}
	})
}

// TestObservationRetryAfterSurfaced pins that a rate-limited observation report
// carries the server's authoritative Retry-After hint to the caller as
// source.ObservationRetryAfter, while staying a distinct retryable class: it is
// never "unsupported" and never a permanent refusal, and the capability stays
// supported (a rate limit is not version skew).
func TestObservationRetryAfterSurfaced(t *testing.T) {
	f := newDiagnosticsFixture(t, nil, func(f *diagnosticsFixture, w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "120")
		w.WriteHeader(http.StatusTooManyRequests)
	})
	err := f.client.ReportExecution(context.Background(), testObservation())
	if err == nil {
		t.Fatal("ReportExecution() error = nil, want a rate-limit failure")
	}
	var retryAfter *source.ObservationRetryAfter
	if !errors.As(err, &retryAfter) {
		t.Fatalf("ReportExecution() error = %v, want *source.ObservationRetryAfter", err)
	}
	if retryAfter.RetryAfter != 2*time.Minute {
		t.Fatalf("RetryAfter = %v, want 2m", retryAfter.RetryAfter)
	}
	if errors.Is(err, source.ErrUnsupportedExecutionObservations) {
		t.Fatal("a rate limit must not read as unsupported")
	}
	if errors.Is(err, source.ErrPermanentRefusal) {
		t.Fatal("a rate limit must not read as a permanent refusal")
	}
	assertObservationCapability(t, f.reg, connector.CapabilitySupported)
}

// TestObservationRetryAfterAbsent pins that a retryable failure with no usable
// hint is returned bare, so the controller falls back to its own transient
// window rather than reading a fabricated retry time.
func TestObservationRetryAfterAbsent(t *testing.T) {
	f := newDiagnosticsFixture(t, nil, func(f *diagnosticsFixture, w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	})
	err := f.client.ReportExecution(context.Background(), testObservation())
	if err == nil {
		t.Fatal("ReportExecution() error = nil, want a rate-limit failure")
	}
	var retryAfter *source.ObservationRetryAfter
	if errors.As(err, &retryAfter) {
		t.Fatalf("ReportExecution() error = %v, want no retry guidance without a hint", err)
	}
	if errors.Is(err, source.ErrUnsupportedExecutionObservations) {
		t.Fatal("a rate limit must not read as unsupported")
	}
}

// TestObservationPermanentRefusalNotRetryAfter pins that a permanent payload
// rejection is returned bare even if the server unexpectedly attaches a
// Retry-After hint: a validation refusal is not a retry-time hint, and the
// controller classifies it through source.ErrPermanentRefusal.
func TestObservationPermanentRefusalNotRetryAfter(t *testing.T) {
	f := newDiagnosticsFixture(t, nil, func(f *diagnosticsFixture, w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "120")
		w.WriteHeader(http.StatusBadRequest)
	})
	err := f.client.ReportExecution(context.Background(), testObservation())
	if err == nil {
		t.Fatal("ReportExecution() error = nil, want a refusal")
	}
	if !errors.Is(err, source.ErrPermanentRefusal) {
		t.Fatalf("ReportExecution() error = %v, want source.ErrPermanentRefusal", err)
	}
	var retryAfter *source.ObservationRetryAfter
	if errors.As(err, &retryAfter) {
		t.Fatal("a permanent refusal must not be wrapped as retry guidance")
	}
}

// TestExecutionObservationDispatchRecovery exercises recovery through the real
// HTTP client against a recording endpoint: guidance (429 + Retry-After) and
// refusal (400) on the first attempt surface exactly the classifications the
// controller's cooldowns are keyed on, neither degrades the source posture, and
// the repaired report succeeds.
func TestExecutionObservationDispatchRecovery(t *testing.T) {
	t.Run("retry-after-then-success", func(t *testing.T) {
		var rateLimited atomic.Bool
		rateLimited.Store(true)
		f := newDiagnosticsFixture(t, nil, func(f *diagnosticsFixture, w http.ResponseWriter, r *http.Request) {
			if rateLimited.Load() {
				w.Header().Set("Retry-After", "120")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})
		obs := testObservation()
		err := f.client.ReportExecution(context.Background(), obs)
		var retryAfter *source.ObservationRetryAfter
		if !errors.As(err, &retryAfter) || retryAfter.RetryAfter != 2*time.Minute {
			t.Fatalf("rate-limited ReportExecution() error = %v, want retry guidance of 2m", err)
		}
		if errors.Is(err, source.ErrPermanentRefusal) {
			t.Fatal("a rate limit must not read as a permanent refusal")
		}
		if errors.Is(err, source.ErrUnsupportedExecutionObservations) {
			t.Fatal("a rate limit must not read as unsupported")
		}
		assertObservationCapability(t, f.reg, connector.CapabilitySupported)
		rateLimited.Store(false)
		if err := f.client.ReportExecution(context.Background(), obs); err != nil {
			t.Fatalf("ReportExecution() after the guidance window = %v, want nil", err)
		}
		assertObservationCapability(t, f.reg, connector.CapabilitySupported)
	})
	t.Run("permanent-refusal-then-success", func(t *testing.T) {
		var refuse atomic.Bool
		refuse.Store(true)
		f := newDiagnosticsFixture(t, nil, func(f *diagnosticsFixture, w http.ResponseWriter, r *http.Request) {
			if refuse.Load() {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})
		obs := testObservation()
		if err := f.client.ReportExecution(context.Background(), obs); !errors.Is(err, source.ErrPermanentRefusal) {
			t.Fatalf("refused ReportExecution() error = %v, want source.ErrPermanentRefusal", err)
		}
		assertObservationCapability(t, f.reg, connector.CapabilitySupported)
		refuse.Store(false)
		if err := f.client.ReportExecution(context.Background(), obs); err != nil {
			t.Fatalf("ReportExecution() after the payload fix = %v, want nil", err)
		}
		assertObservationCapability(t, f.reg, connector.CapabilitySupported)
	})
}

// TestParseRetryAfter pins the Retry-After header parser: seconds or HTTP date,
// clamped to the horizon; absent, malformed, non-positive, or elapsed values
// yield zero so Courier never invents a retry time.
func TestParseRetryAfter(t *testing.T) {
	tests := []struct {
		name   string
		header http.Header
		want   time.Duration
	}{
		{name: "nil header", header: nil, want: 0},
		{name: "absent", header: http.Header{}, want: 0},
		{name: "seconds", header: http.Header{"Retry-After": []string{"120"}}, want: 2 * time.Minute},
		{name: "zero seconds", header: http.Header{"Retry-After": []string{"0"}}, want: 0},
		{name: "negative seconds", header: http.Header{"Retry-After": []string{"-30"}}, want: 0},
		{name: "malformed", header: http.Header{"Retry-After": []string{"soon"}}, want: 0},
		{name: "empty", header: http.Header{"Retry-After": []string{""}}, want: 0},
		{name: "clamped to horizon", header: http.Header{"Retry-After": []string{"99999999"}}, want: maxAPIRetryAfter},
		// A large but parseable integer whose seconds value alone overflows
		// time.Duration when scaled by time.Second must clamp, never wrap into
		// a short or negative hint.
		{name: "large seconds clamped", header: http.Header{"Retry-After": []string{"9223372037"}}, want: maxAPIRetryAfter},

		// Beyond int64: clamp the positive side, drop the negative, never read as malformed.
		{name: "int64 overflow seconds clamped", header: http.Header{"Retry-After": []string{"99999999999999999999"}}, want: maxAPIRetryAfter},
		{name: "int64 underflow seconds zero", header: http.Header{"Retry-After": []string{"-99999999999999999999"}}, want: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := parseRetryAfter(tc.header); got != tc.want {
				t.Fatalf("parseRetryAfter(%v) = %v, want %v", tc.header, got, tc.want)
			}
		})
	}
	t.Run("http-date future", func(t *testing.T) {
		future := time.Now().UTC().Add(10 * time.Minute).Format(http.TimeFormat)
		got := parseRetryAfter(http.Header{"Retry-After": []string{future}})
		if got < 9*time.Minute || got > 10*time.Minute {
			t.Fatalf("parseRetryAfter(http-date) = %v, want about 10m", got)
		}
	})
	t.Run("http-date past", func(t *testing.T) {
		past := time.Now().UTC().Add(-time.Minute).Format(http.TimeFormat)
		if got := parseRetryAfter(http.Header{"Retry-After": []string{past}}); got != 0 {
			t.Fatalf("parseRetryAfter(past http-date) = %v, want 0", got)
		}
	})
}

// TestObservationWorkItemIDProjection fixes the bounded, credential-free
// spelling the route receives as work.itemId (misospace/courier#1016): a
// queue-backed follow-up and rebase drop the embedded hand-out token and any
// over-length, issue work references the issue coordinates, an unaddressable
// or pathologically long id falls back to a bounded digest, the value is
// stable across re-encodes of one attempt, it is distinct across PR-fix
// generations, and a delivered brief never rides the display reference — the
// dedupe identity carries the transfer epoch, this projection stays epoch-free.
func TestObservationWorkItemIDProjection(t *testing.T) {
	longToken := strings.Repeat("t", 400)
	longRepo := strings.Repeat("o", 300) + "/r"

	issueID := EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42}})
	fix := func(gen int, token string) string {
		return EncodeWorkID(Task{
			Type:        "followup-pr",
			PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42},
			PRFixItem:   &PRFixItem{ID: "fix-a", Generation: gen, HandoutToken: token},
		})
	}

	t.Run("queue-backed follow-up strips the token and bounds the id", func(t *testing.T) {
		id := fix(3, longToken)
		got := observationWorkItemID(id)
		if want := "followup-pr/acme/widgets#42/fix-a@3"; got != want {
			t.Fatalf("itemId = %q, want %q", got, want)
		}
		if got == "" || len(got) > maxObservationWorkItemID {
			t.Fatalf("itemId length = %d, want 1..%d", len(got), maxObservationWorkItemID)
		}
		if strings.Contains(got, longToken) || strings.Contains(got, id) {
			t.Fatalf("itemId %q leaked the token or the raw encoded id", got)
		}
	})

	t.Run("queue-backed follow-up with a brief stays epoch-free", func(t *testing.T) {
		id := EncodeWorkID(Task{
			Type:              "followup-pr",
			PullRequest:       &PullRequest{Repo: "acme/widgets", Number: 42},
			PRFixItem:         &PRFixItem{ID: "fix-a", Generation: 3, HandoutToken: "handout-1"},
			inboundEscalation: inboundTestBrief(),
		})
		got := observationWorkItemID(id)
		if want := "followup-pr/acme/widgets#42/fix-a@3"; got != want {
			t.Fatalf("itemId = %q, want the epoch-free display spelling %q", got, want)
		}
		if strings.Contains(got, inboundBriefDigest(inboundTestBrief())) {
			t.Fatalf("itemId %q carried the brief digest into the display reference", got)
		}
	})

	t.Run("rebase strips the token", func(t *testing.T) {
		id := EncodeWorkID(Task{
			Type:        "followup-pr",
			PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42},
			PRFixItem:   &PRFixItem{ID: "fix-1", Generation: 3, HandoutToken: longToken, FixType: "REBASE"},
		})
		got := observationWorkItemID(id)
		if want := "followup-pr/acme/widgets#42/fix-1@3"; got != want {
			t.Fatalf("itemId = %q, want %q", got, want)
		}
		if strings.Contains(got, longToken) || strings.Contains(got, id) {
			t.Fatalf("itemId %q leaked the rebase token or the raw encoded id", got)
		}
	})

	t.Run("issue work references the issue", func(t *testing.T) {
		got := observationWorkItemID(issueID)
		if want := "implement/acme/widgets#42"; got != want {
			t.Fatalf("itemId = %q, want %q", got, want)
		}
		if len(got) > maxObservationWorkItemID {
			t.Fatalf("itemId length = %d, want within %d", len(got), maxObservationWorkItemID)
		}
	})

	t.Run("unaddressable id falls back to a bounded digest", func(t *testing.T) {
		got := observationWorkItemID("opaque-work-1")
		if !strings.HasPrefix(got, "dispatch:") {
			t.Fatalf("itemId = %q, want a bounded digest reference", got)
		}
		if got == "" || len(got) > maxObservationWorkItemID {
			t.Fatalf("itemId length = %d, want 1..%d", len(got), maxObservationWorkItemID)
		}
		if second := observationWorkItemID("opaque-work-1"); second != got {
			t.Fatalf("digest not stable across restarts: %q vs %q", got, second)
		}
	})

	t.Run("pathological repo length forces the digest", func(t *testing.T) {
		id := EncodeWorkID(Task{
			Type:        "followup-pr",
			PullRequest: &PullRequest{Repo: longRepo, Number: 42},
			PRFixItem:   &PRFixItem{ID: "fix-a", Generation: 1, HandoutToken: "tok"},
		})
		got := observationWorkItemID(id)
		if !strings.HasPrefix(got, "dispatch:") {
			t.Fatalf("itemId = %q, want a bounded digest for an over-long coordinate", got)
		}
		if len(got) > maxObservationWorkItemID {
			t.Fatalf("itemId length = %d, want within %d", len(got), maxObservationWorkItemID)
		}
		if strings.Contains(got, "tok") {
			t.Fatalf("itemId %q leaked the token", got)
		}
	})

	t.Run("stable per attempt and distinct across generations", func(t *testing.T) {
		id := fix(1, longToken)
		if observationWorkItemID(id) != observationWorkItemID(fix(1, longToken)) {
			t.Fatal("the same attempt must project to a stable itemId across re-encodes")
		}
		if observationWorkItemID(fix(1, longToken)) == observationWorkItemID(fix(2, longToken)) {
			t.Fatal("distinct PR-fix generations must project to distinct itemIds")
		}
	})
}

// TestObservationBodyIsPrivateAndAttemptKeyed drives ReportExecution against a
// capturing endpoint with a token-bearing queue-backed work ID. It fixes that
// the wire body carries only the bounded projection (no token, no raw encoded
// id) while the delivery identity stays keyed by the durable run UID, the
// attempt identity settlement relies on, and not by the work id (#1016).
func TestObservationBodyIsPrivateAndAttemptKeyed(t *testing.T) {
	var body map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}

	obs := testObservation()
	obs.State = source.ExecutionRunning
	rawWorkItemID := obs.WorkItemID
	if err := client.ReportExecution(context.Background(), obs); err != nil {
		t.Fatalf("ReportExecution() error = %v", err)
	}

	work, _ := body["work"].(map[string]any)
	itemID, _ := work["itemId"].(string)
	if itemID != observationWorkRef {
		t.Fatalf("work.itemId = %q, want the bounded projection %q", itemID, observationWorkRef)
	}
	if len(itemID) > maxObservationWorkItemID {
		t.Fatalf("work.itemId length = %d, want within %d", len(itemID), maxObservationWorkItemID)
	}
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal body: %v", err)
	}
	if leaked := string(raw); strings.Contains(leaked, observationHandoutToken) || strings.Contains(leaked, rawWorkItemID) {
		t.Errorf("observation body leaked the hand-out token or raw work id: %s", leaked)
	}
	// The delivery idempotency key stays keyed by the durable run UID and the
	// state, the attempt identity. It is never keyed by the work id.
	key, _ := body["idempotencyKey"].(string)
	if want := "execution/run-uid-1/running/"; !strings.HasPrefix(key, want) {
		t.Fatalf("idempotencyKey = %q, want prefix %q", key, want)
	}
	if obs.WorkItemID != rawWorkItemID {
		t.Fatal("ReportExecution must not mutate the observation's work item ID")
	}
}

// TestObservationIdentityNeverCarriesTheRawOpaqueID fixes the wire identity
// for the shapes whose source dedupe identity falls back to the raw opaque
// work ID (misospace/courier#1016): a token-bearing descriptor without a
// PR-fix ID — the WorkIdentity fallback — and issue work. Neither shape may
// put the hand-out token or the raw encoded ID on the wire, in itemId or in
// identity.
func TestObservationIdentityNeverCarriesTheRawOpaqueID(t *testing.T) {
	var body map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}

	shapes := []struct {
		name   string
		workID string
		want   string
	}{
		{
			name: "token-bearing descriptor without a PR-fix ID",
			workID: EncodeWorkID(Task{
				Type:        "followup-pr",
				PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42},
				PRFixItem:   &PRFixItem{Generation: 0, HandoutToken: observationHandoutToken},
			}),
			want: "followup-pr/acme/widgets#42",
		},
		{
			name:   "issue work",
			workID: EncodeWorkID(Task{Type: "implement", Issue: &Issue{ID: "issue-1", Repo: "acme/widgets", Number: 42}}),
			want:   "implement/acme/widgets#42",
		},
	}
	for _, tc := range shapes {
		t.Run(tc.name, func(t *testing.T) {
			obs := testObservation()
			obs.WorkItemID = tc.workID
			obs.WorkIdentity = WorkIdentity(tc.workID)
			if err := client.ReportExecution(context.Background(), obs); err != nil {
				t.Fatalf("ReportExecution() error = %v", err)
			}
			work, _ := body["work"].(map[string]any)
			itemID, _ := work["itemId"].(string)
			identity, _ := work["identity"].(string)
			if itemID != tc.want || identity != tc.want {
				t.Fatalf("work.itemId/identity = %q/%q, want %q for both", itemID, identity, tc.want)
			}
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatalf("marshal body: %v", err)
			}
			if leaked := string(raw); strings.Contains(leaked, observationHandoutToken) || strings.Contains(leaked, tc.workID) {
				t.Errorf("observation body leaked the hand-out token or raw work id: %s", leaked)
			}
		})
	}
}

// TestObservationLongNormalizedIdentityStaysWithinWireBounds fixes the
// identity bound for the shape the source identity normalizes but never bounds:
// a queue-backed follow-up whose PR-fix ID is long enough that its normalized
// identity outgrows the route's work.identity limit (Dispatch
// MAX_WORK_IDENTITY, src/lib/agent-executions.ts). decodeWorkID validates
// presence, not length, so such a descriptor is accepted; the wire body must
// still project the identity inside both limits, carry neither the token nor
// the raw ID, and stay stable and generation-distinct. The internal
// WorkIdentity normalization is untouched.
func TestObservationLongNormalizedIdentityStaysWithinWireBounds(t *testing.T) {
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode observations body: %v", err)
		}
		bodies = append(bodies, body)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(server.URL, "worker", "secret-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}

	longPRFixID := strings.Repeat("x", 400)
	workID := EncodeWorkID(Task{
		Type:        "followup-pr",
		PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42},
		PRFixItem:   &PRFixItem{ID: longPRFixID, Generation: 1, HandoutToken: observationHandoutToken},
	})
	normalized := WorkIdentity(workID)
	if len(normalized) <= maxObservationWorkIdentity {
		t.Fatalf("fixture normalized identity length = %d, want over %d", len(normalized), maxObservationWorkIdentity)
	}

	obs := testObservation()
	obs.WorkItemID = workID
	obs.WorkIdentity = normalized
	if err := client.ReportExecution(context.Background(), obs); err != nil {
		t.Fatalf("ReportExecution() error = %v", err)
	}
	if err := client.ReportExecution(context.Background(), obs); err != nil {
		t.Fatalf("second ReportExecution() error = %v", err)
	}

	for i, body := range bodies {
		work, _ := body["work"].(map[string]any)
		itemID, _ := work["itemId"].(string)
		identity, _ := work["identity"].(string)
		if len(itemID) > maxObservationWorkItemID {
			t.Errorf("body %d work.itemId length = %d, want within %d", i, len(itemID), maxObservationWorkItemID)
		}
		if len(identity) > maxObservationWorkIdentity {
			t.Errorf("body %d work.identity length = %d, want within %d", i, len(identity), maxObservationWorkIdentity)
		}
		if identity == normalized || itemID == normalized {
			t.Errorf("body %d sent the over-long normalized identity: %q", i, identity)
		}
		if !strings.HasPrefix(identity, "dispatch:") {
			t.Errorf("body %d work.identity = %q, want the bounded digest projection", i, identity)
		}
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body %d: %v", i, err)
		}
		if leaked := string(raw); strings.Contains(leaked, observationHandoutToken) || strings.Contains(leaked, workID) {
			t.Errorf("body %d leaked the hand-out token or raw work id: %s", i, leaked)
		}
	}
	work0, _ := bodies[0]["work"].(map[string]any)
	work1, _ := bodies[1]["work"].(map[string]any)
	if work0["identity"] != work1["identity"] {
		t.Errorf("identity across re-reports = %v vs %v, want equal", work0["identity"], work1["identity"])
	}

	nextGen := EncodeWorkID(Task{
		Type:        "followup-pr",
		PullRequest: &PullRequest{Repo: "acme/widgets", Number: 42},
		PRFixItem:   &PRFixItem{ID: longPRFixID, Generation: 2, HandoutToken: observationHandoutToken},
	})
	obs.WorkItemID = nextGen
	obs.WorkIdentity = WorkIdentity(nextGen)
	if err := client.ReportExecution(context.Background(), obs); err != nil {
		t.Fatalf("ReportExecution() for the next generation error = %v", err)
	}
	work2, _ := bodies[2]["work"].(map[string]any)
	if work2["identity"] == work0["identity"] {
		t.Error("distinct PR-fix generations must project to distinct identities")
	}
}
