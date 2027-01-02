package operatorapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	courierlog "github.com/misospace/courier/internal/log"
	"github.com/misospace/courier/internal/precondition"
	"github.com/misospace/courier/internal/readapi"
)

func conflict() error {
	return k8serrors.NewConflict(schema.GroupResource{Group: "courier.misospace.dev", Resource: "coderruns"}, "r1", errors.New("stale"))
}

func retryRun(ns, name string, phase courierv1alpha1.Phase, annotations map[string]string, rec *courierv1alpha1.RetryRequest) *courierv1alpha1.CoderRun {
	r := run(name, ns, phase, annotations)
	r.Status.RetryRequest = rec
	return r
}

func controlRun(ns, name string, annotations map[string]string, rec *courierv1alpha1.ControlRequest) *courierv1alpha1.CoderRun {
	r := run(name, ns, courierv1alpha1.PhaseRunning, annotations)
	r.Status.ControlRequest = rec
	return r
}

// --- authentication ---------------------------------------------------------

func TestUnauthorized(t *testing.T) {
	for _, tc := range []struct{ name, token string }{{"missing", ""}, {"wrong", "nope"}} {
		t.Run(tc.name, func(t *testing.T) {
			r := run("r1", "team-a", courierv1alpha1.PhaseFailed, nil)
			srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
			rec := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-1"}`, tc.token, "")
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", rec.Code)
			}
			if _, ok := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); ok {
				t.Fatal("unauthenticated request wrote an annotation")
			}
		})
	}
}

// TestCookieDoesNotAuthenticate pins the CSRF posture: the API answers to a
// bearer header only, so an ambient cookie carries no authority and a cross-site
// request cannot act as the operator.
func TestCookieDoesNotAuthenticate(t *testing.T) {
	r := run("r1", "team-a", courierv1alpha1.PhaseFailed, nil)
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	req := httptest.NewRequest(http.MethodPost, "/v1/runs/r1/retry", strings.NewReader(`{"requestId":"req-1"}`))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(&http.Cookie{Name: "session", Value: "forged"})
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
	if _, ok := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); ok {
		t.Fatal("cookie-only request wrote an annotation")
	}
}

func TestHealthzUnauthenticated(t *testing.T) {
	srv, _, _ := newTestServer(t, nil, serverOpts{})
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz status = %d, want 200", rec.Code)
	}
}

// --- capabilities -----------------------------------------------------------

// TestCapabilitiesReportsPreconditionVersion pins the capability report a
// frontend probes before it mints a versioned precondition token: an
// authenticated GET answers with the precondition wire generation this server
// understands.
func TestCapabilitiesReportsPreconditionVersion(t *testing.T) {
	srv, _, _ := newTestServer(t, nil, serverOpts{})
	req := httptest.NewRequest(http.MethodGet, "/v1/capabilities", nil)
	req.Header.Set("Authorization", "Bearer "+testToken)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", rec.Code, rec.Body.String())
	}
	var got Capabilities
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode capabilities %q: %v", rec.Body.String(), err)
	}
	if got.PreconditionVersion != precondition.PreconditionVersion {
		t.Fatalf("preconditionVersion = %d, want %d", got.PreconditionVersion, precondition.PreconditionVersion)
	}
}

// TestCapabilitiesRequiresAuth pins that the report answers to the same bearer
// token as the action routes: an unauthenticated caller learns nothing about
// the API's precondition generation.
func TestCapabilitiesRequiresAuth(t *testing.T) {
	srv, _, _ := newTestServer(t, nil, serverOpts{})
	for _, tc := range []struct{ name, token string }{{"missing", ""}, {"wrong", "nope"}} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/v1/capabilities", nil)
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", rec.Code)
			}
		})
	}
}

// TestCapabilitiesRejectsWrongMethod pins the report to GET: a POST is a
// method refusal, never an action.
func TestCapabilitiesRejectsWrongMethod(t *testing.T) {
	srv, _, _ := newTestServer(t, nil, serverOpts{})
	req := httptest.NewRequest(http.MethodPost, "/v1/capabilities", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer "+testToken)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", rec.Code)
	}
}

func TestWrongMethod(t *testing.T) {
	srv, _, _ := newTestServer(t, nil, serverOpts{})
	req := httptest.NewRequest(http.MethodGet, "/v1/runs/r1/retry", nil)
	req.Header.Set("Authorization", "Bearer "+testToken)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", rec.Code)
	}
}

// --- namespace authorization -----------------------------------------------

func TestCrossNamespaceForbidden(t *testing.T) {
	victim := run("r1", "team-b", courierv1alpha1.PhaseFailed, nil)
	srv, _, c := newTestServer(t, []ctrlclient.Object{victim}, serverOpts{owned: []string{"team-a"}, defNS: "team-a"})
	rec := post(t, srv, "/v1/runs/r1/retry", `{"namespace":"team-b","requestId":"req-1"}`, testToken, "")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", rec.Code)
	}
	if _, ok := annotationOf(t, c, "team-b", "r1", courierv1alpha1.RetryAnnotation); ok {
		t.Fatal("cross-namespace request touched another namespace's run")
	}
}

func TestDefaultNamespaceUsed(t *testing.T) {
	r := run("r1", "team-a", courierv1alpha1.PhaseFailed, nil)
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	rec := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-1"}`, testToken, "")
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", rec.Code)
	}
	if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); v != "req-1" {
		t.Fatalf("default-namespace action did not target team-a: %q", v)
	}
}

func TestNoNamespace400(t *testing.T) {
	srv, _, _ := newTestServer(t, nil, serverOpts{})
	rec := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-1"}`, testToken, "")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}

// TestInvalidNamespace400NoClusterContact proves a malformed namespace is a
// request-shape refusal answered before any Get, never a cluster error.
func TestInvalidNamespace400NoClusterContact(t *testing.T) {
	srv, _, _ := newTestServer(t, nil, serverOpts{
		defNS: "team-a",
		intercept: &interceptor.Funcs{Get: func(context.Context, ctrlclient.WithWatch, ctrlclient.ObjectKey, ctrlclient.Object, ...ctrlclient.GetOption) error {
			return errors.New("cluster unreachable")
		}},
	})
	rec := post(t, srv, "/v1/runs/r1/retry", `{"namespace":"BAD_NS","requestId":"req-1"}`, testToken, "")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 without cluster contact", rec.Code)
	}
}

// --- lookup -----------------------------------------------------------------

func TestRunNotFound404(t *testing.T) {
	srv, _, _ := newTestServer(t, nil, serverOpts{defNS: "team-a"})
	rec := post(t, srv, "/v1/runs/ghost/retry", `{"requestId":"req-1"}`, testToken, "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
}

// TestInvalidName404NoClusterContact proves a hostile path segment is rejected
// before any Get: the injected reader would fail, yet the response is 404.
func TestInvalidName404NoClusterContact(t *testing.T) {
	srv, _, _ := newTestServer(t, nil, serverOpts{
		defNS: "team-a",
		intercept: &interceptor.Funcs{Get: func(context.Context, ctrlclient.WithWatch, ctrlclient.ObjectKey, ctrlclient.Object, ...ctrlclient.GetOption) error {
			return errors.New("cluster unreachable")
		}},
	})
	rec := post(t, srv, "/v1/runs/BAD%20NAME/retry", `{"requestId":"req-1"}`, testToken, "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 without cluster contact", rec.Code)
	}
}

// --- phase eligibility ------------------------------------------------------

func TestRetryStalePhaseRefused(t *testing.T) {
	for _, phase := range []courierv1alpha1.Phase{
		courierv1alpha1.PhasePending, courierv1alpha1.PhaseClaimed, courierv1alpha1.PhaseRunning,
		courierv1alpha1.PhaseVerifying, courierv1alpha1.PhaseAwaitingReview, courierv1alpha1.PhaseHandedOff,
		courierv1alpha1.PhaseDone, courierv1alpha1.PhaseAlreadyDone,
	} {
		t.Run(string(phase), func(t *testing.T) {
			r := run("r1", "team-a", phase, nil)
			srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
			rec := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-1"}`, testToken, "")
			if rec.Code != http.StatusConflict {
				t.Fatalf("status = %d, want 409", rec.Code)
			}
			if got := bodyResult(t, rec); got.Result != resultRefused || got.Reason != reasonNotRetryablePhase {
				t.Fatalf("result = %+v, want refused/not-retryable-phase", got)
			}
			if _, ok := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); ok {
				t.Fatal("refused retry wrote an annotation")
			}
		})
	}
}

func TestRetryBlockedExternalRefused(t *testing.T) {
	r := run("r1", "team-a", courierv1alpha1.PhaseBlockedExternal, nil)
	srv, _, _ := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	rec := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-1"}`, testToken, "")
	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", rec.Code)
	}
	if got := bodyResult(t, rec); got.Reason != reasonAutomaticRecoveryChannel {
		t.Fatalf("reason = %q, want automatic-recovery-channel", got.Reason)
	}
}

func TestSoftStopNotRunningRefused(t *testing.T) {
	for _, phase := range []courierv1alpha1.Phase{
		courierv1alpha1.PhasePending, courierv1alpha1.PhaseVerifying, courierv1alpha1.PhaseFailed,
		courierv1alpha1.PhaseNeedsHuman, courierv1alpha1.PhaseDone,
	} {
		t.Run(string(phase), func(t *testing.T) {
			r := run("r1", "team-a", phase, nil)
			srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
			rec := post(t, srv, "/v1/runs/r1/soft-stop", `{"requestId":"ss-1"}`, testToken, "")
			if rec.Code != http.StatusConflict {
				t.Fatalf("status = %d, want 409", rec.Code)
			}
			if got := bodyResult(t, rec); got.Reason != reasonNotRunningPhase {
				t.Fatalf("reason = %q, want not-running-phase", got.Reason)
			}
			if _, ok := annotationOf(t, c, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); ok {
				t.Fatal("refused soft-stop wrote an annotation")
			}
		})
	}
}

// --- idempotency ------------------------------------------------------------

func TestRetryRequeuedSameIDIdempotent(t *testing.T) {
	rec := &courierv1alpha1.RetryRequest{ID: "req-1", State: courierv1alpha1.RetryRequestStateRequeued}
	r := retryRun("team-a", "r1", courierv1alpha1.PhaseFailed, nil, rec)
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-1"}`, testToken, "")
	if resp.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.Code)
	}
	if got := bodyResult(t, resp); got.Result != resultAlreadyRequested || got.Retry == nil || got.Retry.State != "Requeued" {
		t.Fatalf("result = %+v, want already-requested/Requeued", got)
	}
	if _, ok := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); ok {
		t.Fatal("idempotent replay must not write an annotation")
	}
}

// TestRetrySettledSameIDClearedAnnotation covers the review-found idempotency
// failure: over a settled Refused/Moot record the durable record must be
// honored even when the annotation was removed externally — the controller
// no-ops on the settled same ID, so reporting a fresh requested write (and
// patching the annotation back) would be untruthful.
func TestRetrySettledSameIDClearedAnnotation(t *testing.T) {
	for _, state := range []courierv1alpha1.RetryRequestState{
		courierv1alpha1.RetryRequestStateRefused, courierv1alpha1.RetryRequestStateMoot,
	} {
		t.Run(string(state), func(t *testing.T) {
			rec := &courierv1alpha1.RetryRequest{ID: "req-1", State: state}
			r := retryRun("team-a", "r1", courierv1alpha1.PhaseFailed, nil, rec)
			srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
			resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-1"}`, testToken, "")
			if resp.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200 (body %s)", resp.Code, resp.Body.String())
			}
			got := bodyResult(t, resp)
			if got.Result != resultAlreadyRequested || got.Retry == nil || got.Retry.State != string(state) {
				t.Fatalf("result = %+v, want already-requested/%s", got, state)
			}
			if _, ok := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); ok {
				t.Fatal("idempotent replay over a settled record must not write an annotation")
			}
		})
	}
}

func TestRetryRequestedSameIDIdempotent(t *testing.T) {
	rec := &courierv1alpha1.RetryRequest{ID: "req-1", State: courierv1alpha1.RetryRequestStateRequested}
	r := retryRun("team-a", "r1", courierv1alpha1.PhaseFailed, map[string]string{courierv1alpha1.RetryAnnotation: "req-1"}, rec)
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-1"}`, testToken, "")
	if resp.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.Code)
	}
	if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); v != "req-1" {
		t.Fatalf("idempotent replay changed the annotation to %q", v)
	}
}

func TestSoftStopSameIDIdempotent(t *testing.T) {
	rec := &courierv1alpha1.ControlRequest{ID: "ss-1", Kind: courierv1alpha1.ControlRequestSoftStop}
	r := controlRun("team-a", "r1", map[string]string{courierv1alpha1.SoftStopAnnotation: "ss-1"}, rec)
	srv, _, _ := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	resp := post(t, srv, "/v1/runs/r1/soft-stop", `{"requestId":"ss-1"}`, testToken, "")
	if resp.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.Code)
	}
	if got := bodyResult(t, resp); got.Control == nil || !got.Control.Requested {
		t.Fatalf("control state = %+v, want requested", got)
	}
}

// --- supersession -----------------------------------------------------------

func TestRetryRequeuedDifferentIDRefused(t *testing.T) {
	rec := &courierv1alpha1.RetryRequest{ID: "req-1", State: courierv1alpha1.RetryRequestStateRequeued}
	r := retryRun("team-a", "r1", courierv1alpha1.PhaseFailed, nil, rec)
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-2"}`, testToken, "")
	if resp.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", resp.Code)
	}
	if got := bodyResult(t, resp); got.Reason != reasonAlreadyRequeued {
		t.Fatalf("reason = %q, want already-requeued", got.Reason)
	}
	if _, ok := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); ok {
		t.Fatal("a refused second replacement must not overwrite the annotation")
	}
}

func TestRetryRefusedDifferentIDSucceeds(t *testing.T) {
	rec := &courierv1alpha1.RetryRequest{ID: "req-1", State: courierv1alpha1.RetryRequestStateRefused, Reason: courierv1alpha1.RetryRefusalActiveOwnerExists}
	r := retryRun("team-a", "r1", courierv1alpha1.PhaseFailed, nil, rec)
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-2"}`, testToken, "")
	if resp.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.Code)
	}
	if got := bodyResult(t, resp); got.Result != resultSuperseding {
		t.Fatalf("result = %q, want superseding", got.Result)
	}
	if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); v != "req-2" {
		t.Fatalf("new request annotation = %q, want req-2", v)
	}
}

func TestSoftStopSupersedes(t *testing.T) {
	rec := &courierv1alpha1.ControlRequest{ID: "ss-1", Kind: courierv1alpha1.ControlRequestSoftStop}
	r := controlRun("team-a", "r1", map[string]string{courierv1alpha1.SoftStopAnnotation: "ss-1"}, rec)
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	resp := post(t, srv, "/v1/runs/r1/soft-stop", `{"requestId":"ss-2"}`, testToken, "")
	if resp.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.Code)
	}
	if got := bodyResult(t, resp); got.Result != resultSuperseding {
		t.Fatalf("result = %q, want superseding", got.Result)
	}
	if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); v != "ss-2" {
		t.Fatalf("superseded soft-stop annotation = %q, want ss-2", v)
	}
}

// TestSoftStopSupersedesUnprojectedAnnotation pins that supersession is
// reported from the carried annotation, not only the projected record: a
// second soft-stop replacing a first annotation the controller has not
// stamped yet answers superseding, never requested.
func TestSoftStopSupersedesUnprojectedAnnotation(t *testing.T) {
	r := controlRun("team-a", "r1", map[string]string{courierv1alpha1.SoftStopAnnotation: "ss-1"}, nil)
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	resp := post(t, srv, "/v1/runs/r1/soft-stop", `{"requestId":"ss-2"}`, testToken, "")
	if resp.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.Code)
	}
	if got := bodyResult(t, resp); got.Result != resultSuperseding {
		t.Fatalf("result = %q, want superseding", got.Result)
	}
	if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); v != "ss-2" {
		t.Fatalf("superseded soft-stop annotation = %q, want ss-2", v)
	}
}

// --- precondition binding ---------------------------------------------------

// preconditionOf stamps one action body with the digest computed for the run
// state it targets, so a test can submit exactly the precondition a caller who
// confirmed that state would carry.
func preconditionOf(t *testing.T, run *courierv1alpha1.CoderRun) string {
	t.Helper()
	return attemptPrecondition(run)
}

// lineagePreconditionOf mints the versioned precondition for a run's attempt
// state bound to a lineage, so a test can submit exactly the token a caller who
// confirmed that lineage would carry.
func lineagePreconditionOf(run *courierv1alpha1.CoderRun, action, lineage string) string {
	return precondition.LineageToken(string(run.Status.Phase), run.Status.Restarts, run.Status.HeadSHA, phaseEntryStamp(run), lineage)
}

// staleLineagePrecondition mints the versioned precondition a confirmation
// prepared before any request existed carries: the run's attempt state bound
// to the lineage of "no request".
func staleLineagePrecondition(run *courierv1alpha1.CoderRun, action string) string {
	return lineagePreconditionOf(run, action, precondition.Lineage(action, ""))
}

// generationBoundLineage returns the lineage for id as the action API now
// computes it: generation-bound by the stored last-accepted sequence when
// that annotation names the same id with a sequence, ID-only otherwise.
func generationBoundLineage(t *testing.T, c ctrlclient.Client, lastKey, action, id string) string {
	t.Helper()
	if v, ok := annotationOf(t, c, "team-a", "r1", lastKey); ok {
		if acceptedID, _, _, seq, present := precondition.DecodeAcceptedRequestSequence(v); present && acceptedID == id {
			return precondition.LineageWithGeneration(action, id, seq)
		}
	}
	return precondition.Lineage(action, id)
}

// TestSoftStopPreconditionMismatchRefused pins the relaunch race the console
// cannot see on its own: the coordinator relaunched between the console's read
// and this read, so the run is Running again — the phase gate passes — but its
// attempt state no longer matches what the operator confirmed. The precondition
// refuses before any write, so the replacement is not stamped with a stop the
// operator never confirmed.
func TestSoftStopPreconditionMismatchRefused(t *testing.T) {
	r := controlRun("team-a", "r1", nil, nil)
	r.Status.Restarts = 2 // relaunched after the confirmation
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	confirmed := r.DeepCopy()
	confirmed.Status.Restarts = 1 // the attempt state the operator confirmed against
	resp := post(t, srv, "/v1/runs/r1/soft-stop",
		`{"requestId":"ss-1","precondition":"`+preconditionOf(t, confirmed)+`"}`, testToken, "")
	if resp.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", resp.Code)
	}
	if got := bodyResult(t, resp); got.Result != resultRefused || got.Reason != reasonStaleTarget {
		t.Fatalf("result = %q/%q, want refused/stale-target", got.Result, got.Reason)
	}
	if _, ok := annotationOf(t, c, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); ok {
		t.Fatal("a stale precondition must not write the annotation against the replacement")
	}
}

// TestSoftStopPreconditionMatchProceeds pins the other side: a confirmation
// that still names the run's current attempt state is recorded as usual.
func TestSoftStopPreconditionMatchProceeds(t *testing.T) {
	at := metav1.NewTime(time.Date(2026, 12, 21, 20, 0, 0, 0, time.UTC))
	r := controlRun("team-a", "r1", nil, nil)
	r.Status.Restarts = 2
	r.Status.HeadSHA = "0123456789abcdef0123456789abcdef01234567"
	r.Status.PhaseEnteredAt = &at
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	resp := post(t, srv, "/v1/runs/r1/soft-stop",
		`{"requestId":"ss-1","precondition":"`+preconditionOf(t, r)+`"}`, testToken, "")
	if resp.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.Code)
	}
	if got := bodyResult(t, resp); got.Result != resultRequested {
		t.Fatalf("result = %q, want requested", got.Result)
	}
	if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); v != "ss-1" {
		t.Fatalf("annotation = %q, want ss-1", v)
	}
}

// TestRetryPreconditionMismatchRefused pins that the binding guards retry too:
// a head that moved since the confirmation is a target that moved on, refused
// before any write.
func TestRetryPreconditionMismatchRefused(t *testing.T) {
	r := retryRun("team-a", "r1", courierv1alpha1.PhaseFailed, nil, nil)
	r.Status.HeadSHA = "new-head" // moved since the confirmation
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	confirmed := r.DeepCopy()
	confirmed.Status.HeadSHA = "old-head"
	resp := post(t, srv, "/v1/runs/r1/retry",
		`{"requestId":"req-1","precondition":"`+preconditionOf(t, confirmed)+`"}`, testToken, "")
	if resp.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", resp.Code)
	}
	if got := bodyResult(t, resp); got.Reason != reasonStaleTarget {
		t.Fatalf("reason = %q, want stale-target", got.Reason)
	}
	if _, ok := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); ok {
		t.Fatal("a stale precondition must not write the annotation")
	}
}

// TestPreconditionTooLongRefused pins the shape bound: an over-long
// precondition is a 400 shape refusal, never a write.
func TestPreconditionTooLongRefused(t *testing.T) {
	r := controlRun("team-a", "r1", nil, nil)
	srv, _, _ := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	long := strings.Repeat("a", maxPreconditionRunes+1)
	resp := post(t, srv, "/v1/runs/r1/soft-stop",
		`{"requestId":"ss-1","precondition":"`+long+`"}`, testToken, "")
	if resp.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.Code)
	}
}

// TestAttemptPreconditionMatchesReadProjection pins that the console and the
// action API compute the same digest for the same run. The console digests the
// read model's wire projection; the API digests the run object. If those
// diverged, every confirmed action would be either wrongly refused or wrongly
// accepted. This reproduces the console's decode path exactly: project through
// the read API, marshal to the wire, decode the fields as the console's view
// type holds them, and digest.
func TestAttemptPreconditionMatchesReadProjection(t *testing.T) {
	at := metav1.NewTime(time.Date(2026, 12, 21, 20, 0, 0, 0, time.UTC))
	r := run("r1", "team-a", courierv1alpha1.PhaseRunning, nil)
	r.Status.Restarts = 2
	r.Status.HeadSHA = "0123456789abcdef0123456789abcdef01234567"
	r.Status.PhaseEnteredAt = &at

	apiSide := attemptPrecondition(r)

	detail := readapi.ProjectRunDetail(r, readapi.Options{Now: at.Time, StaleWindow: 15 * time.Minute})
	wire, err := json.Marshal(detail)
	if err != nil {
		t.Fatalf("marshal projection: %v", err)
	}
	var decoded struct {
		Phase          string `json:"phase"`
		Restarts       int    `json:"restarts"`
		HeadSHA        string `json:"headSHA"`
		PhaseEnteredAt string `json:"phaseEnteredAt"`
	}
	if err := json.Unmarshal(wire, &decoded); err != nil {
		t.Fatalf("decode projection: %v", err)
	}
	consoleSide := precondition.Token(decoded.Phase, decoded.Restarts, decoded.HeadSHA, decoded.PhaseEnteredAt)

	if apiSide != consoleSide {
		t.Fatalf("API digest %q != console digest %q (phase=%q restarts=%d head=%q entered=%q)",
			apiSide, consoleSide, decoded.Phase, decoded.Restarts, decoded.HeadSHA, decoded.PhaseEnteredAt)
	}
}

// --- lineage-bound precondition ----------------------------------------------

// TestCurrentLineagePreconditionAccepted pins the ordinary flow: a
// confirmation minted against the run's current request lineage is recorded as
// usual. The lineage-bound token must accept the request it was minted for —
// the current request's lineage is what a confirmation prepared against the
// live run carries.
func TestCurrentLineagePreconditionAccepted(t *testing.T) {
	t.Run("soft-stop", func(t *testing.T) {
		r := controlRun("team-a", "r1",
			map[string]string{courierv1alpha1.SoftStopAnnotation: "ss-a"},
			&courierv1alpha1.ControlRequest{ID: "ss-a", Kind: courierv1alpha1.ControlRequestSoftStop})
		srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
		current := lineagePreconditionOf(r, actionSoftStop, precondition.Lineage(actionSoftStop, "ss-a"))
		resp := post(t, srv, "/v1/runs/r1/soft-stop",
			`{"requestId":"ss-b","precondition":"`+current+`"}`, testToken, "")
		if resp.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
		}
		if got := bodyResult(t, resp); got.Result != resultSuperseding {
			t.Fatalf("result = %q, want superseding", got.Result)
		}
		if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); v != "ss-b" {
			t.Fatalf("annotation = %q, want ss-b", v)
		}
	})

	t.Run("retry", func(t *testing.T) {
		r := retryRun("team-a", "r1", courierv1alpha1.PhaseFailed,
			map[string]string{courierv1alpha1.RetryAnnotation: "req-a"},
			&courierv1alpha1.RetryRequest{ID: "req-a", State: courierv1alpha1.RetryRequestStateRequested})
		srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
		current := lineagePreconditionOf(r, actionRetry, precondition.Lineage(actionRetry, "req-a"))
		resp := post(t, srv, "/v1/runs/r1/retry",
			`{"requestId":"req-b","precondition":"`+current+`"}`, testToken, "")
		if resp.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
		}
		if got := bodyResult(t, resp); got.Result != resultSuperseding {
			t.Fatalf("result = %q, want superseding", got.Result)
		}
		if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); v != "req-b" {
			t.Fatalf("annotation = %q, want req-b", v)
		}
	})
}

// TestLineagePreconditionStillBindsAttemptState pins that the versioned token
// binds the attempt state too: a confirmation whose attempt state moved on is
// refused even when its lineage is current.
func TestLineagePreconditionStillBindsAttemptState(t *testing.T) {
	r := controlRun("team-a", "r1", map[string]string{courierv1alpha1.SoftStopAnnotation: "ss-a"}, nil)
	r.Status.Restarts = 2
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	confirmed := r.DeepCopy()
	confirmed.Status.Restarts = 1
	stale := lineagePreconditionOf(confirmed, actionSoftStop, precondition.Lineage(actionSoftStop, "ss-a"))
	resp := post(t, srv, "/v1/runs/r1/soft-stop",
		`{"requestId":"ss-b","precondition":"`+stale+`"}`, testToken, "")
	if resp.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409 (body %s)", resp.Code, resp.Body.String())
	}
	if got := bodyResult(t, resp); got.Reason != reasonStaleTarget {
		t.Fatalf("reason = %q, want stale-target", got.Reason)
	}
	if _, ok := annotationOf(t, c, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); !ok {
		t.Fatal("a refused request wrote an annotation")
	}
}

// TestSoftStopDelayedDuplicateOfSupersededRequestRefused pins the case the
// attempt-state-only precondition cannot catch: the newer request B is
// current, and a delayed duplicate of the superseded request A arrives
// carrying the confirmation A was minted with. The attempt state never moved,
// so the legacy check would accept it and re-arm the annotation with the older
// id; the lineage-bound token refuses it before any write and leaves B intact.
func TestSoftStopDelayedDuplicateOfSupersededRequestRefused(t *testing.T) {
	for _, tc := range []struct {
		name           string
		run            *courierv1alpha1.CoderRun
		wantAnnotation string
	}{
		{
			name: "projected record",
			run: controlRun("team-a", "r1",
				map[string]string{courierv1alpha1.SoftStopAnnotation: "ss-b"},
				&courierv1alpha1.ControlRequest{ID: "ss-b", Kind: courierv1alpha1.ControlRequestSoftStop}),
			wantAnnotation: "ss-b",
		},
		{
			name:           "unprojected request",
			run:            controlRun("team-a", "r1", map[string]string{courierv1alpha1.SoftStopAnnotation: "ss-b"}, nil),
			wantAnnotation: "ss-b",
		},
		{
			name: "annotation cleared, record left",
			run: controlRun("team-a", "r1", nil,
				&courierv1alpha1.ControlRequest{ID: "ss-b", Kind: courierv1alpha1.ControlRequestSoftStop}),
			wantAnnotation: "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, _, c := newTestServer(t, []ctrlclient.Object{tc.run}, serverOpts{defNS: "team-a"})
			stale := staleLineagePrecondition(tc.run, actionSoftStop)
			resp := post(t, srv, "/v1/runs/r1/soft-stop",
				`{"requestId":"ss-a","precondition":"`+stale+`"}`, testToken, "")
			if resp.Code != http.StatusConflict {
				t.Fatalf("status = %d, want 409 (body %s)", resp.Code, resp.Body.String())
			}
			if got := bodyResult(t, resp); got.Result != resultRefused || got.Reason != reasonStaleTarget {
				t.Fatalf("result = %q/%q, want refused/stale-target", got.Result, got.Reason)
			}
			if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); v != tc.wantAnnotation {
				t.Fatalf("annotation = %q, want %q left intact", v, tc.wantAnnotation)
			}
		})
	}
}

// stampSoftStopRequest simulates the controller stamping request id: the
// fenced record and the retained last-stamped ID land on the run together.
func stampSoftStopRequest(t *testing.T, c ctrlclient.Client, id string) {
	t.Helper()
	var got courierv1alpha1.CoderRun
	if err := c.Get(context.Background(), ctrlclient.ObjectKey{Namespace: "team-a", Name: "r1"}, &got); err != nil {
		t.Fatalf("get run: %v", err)
	}
	got.Status.ControlRequest = &courierv1alpha1.ControlRequest{ID: id, Kind: courierv1alpha1.ControlRequestSoftStop}
	got.Status.LastControlRequestID = id
	if err := c.Update(context.Background(), &got); err != nil {
		t.Fatalf("stamp soft-stop request: %v", err)
	}
}

// withdrawSoftStop simulates the operator clearing the soft-stop annotation:
// the controller's withdrawal clears the record, its acknowledgement, and the
// observation, but retains the last stamped request ID.
func withdrawSoftStop(t *testing.T, c ctrlclient.Client) {
	t.Helper()
	var got courierv1alpha1.CoderRun
	if err := c.Get(context.Background(), ctrlclient.ObjectKey{Namespace: "team-a", Name: "r1"}, &got); err != nil {
		t.Fatalf("get run: %v", err)
	}
	delete(got.Annotations, courierv1alpha1.SoftStopAnnotation)
	got.Status.ControlRequest = nil
	got.Status.ControlRequestAck = nil
	if err := c.Update(context.Background(), &got); err != nil {
		t.Fatalf("withdraw soft-stop: %v", err)
	}
}

// TestSoftStopDelayedDuplicateAfterWithdrawalRefused pins the case the
// retained last-stamped request ID exists for: request A was confirmed against
// the no-request lineage, superseded by B, and B withdrawn. The controller's
// withdrawal clears the record, its acknowledgement, and the observation, but
// LastControlRequestID remembers B, so the lineage never reverts to the
// no-request digest and A's delayed duplicate — still carrying the token it
// was confirmed with — is refused instead of re-arming.
func TestSoftStopDelayedDuplicateAfterWithdrawalRefused(t *testing.T) {
	r := controlRun("team-a", "r1", nil, nil)
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})

	// The operator confirms against the no-request lineage and submits A.
	duplicate := staleLineagePrecondition(r, actionSoftStop)
	resp := post(t, srv, "/v1/runs/r1/soft-stop",
		`{"requestId":"ss-a","precondition":"`+duplicate+`"}`, testToken, "")
	if resp.Code != http.StatusAccepted {
		t.Fatalf("submit A: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
	}
	if got := bodyResult(t, resp); got.Result != resultRequested {
		t.Fatalf("submit A: result = %q, want requested", got.Result)
	}

	// The controller stamps A; the operator supersedes it with B.
	stampSoftStopRequest(t, c, "ss-a")
	current := lineagePreconditionOf(r, actionSoftStop, generationBoundLineage(t, c, courierv1alpha1.LastControlRequestAnnotation, actionSoftStop, "ss-a"))
	resp = post(t, srv, "/v1/runs/r1/soft-stop",
		`{"requestId":"ss-b","precondition":"`+current+`"}`, testToken, "")
	if resp.Code != http.StatusAccepted {
		t.Fatalf("supersede with B: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
	}
	if got := bodyResult(t, resp); got.Result != resultSuperseding {
		t.Fatalf("supersede with B: result = %q, want superseding", got.Result)
	}

	// The controller stamps B; the operator withdraws it: the annotation,
	// record, and acknowledgement clear, but the last stamped ID remains.
	stampSoftStopRequest(t, c, "ss-b")
	withdrawSoftStop(t, c)

	// A's delayed duplicate carries the confirmation prepared before any
	// request existed. The lineage now names the retained B, so the duplicate
	// is refused and nothing is re-armed.
	resp = post(t, srv, "/v1/runs/r1/soft-stop",
		`{"requestId":"ss-a","precondition":"`+duplicate+`"}`, testToken, "")
	if resp.Code != http.StatusConflict {
		t.Fatalf("delayed duplicate: status = %d, want 409 (body %s)", resp.Code, resp.Body.String())
	}
	if got := bodyResult(t, resp); got.Result != resultRefused || got.Reason != reasonStaleTarget {
		t.Fatalf("delayed duplicate: result = %q/%q, want refused/stale-target", got.Result, got.Reason)
	}
	if v, ok := annotationOf(t, c, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); ok {
		t.Fatalf("delayed duplicate re-armed the annotation with %q", v)
	}

	// The retained ID still serves a fresh confirmation: a caller who reads
	// the run after the withdrawal binds the retained lineage and is accepted.
	refreshed := lineagePreconditionOf(r, actionSoftStop, generationBoundLineage(t, c, courierv1alpha1.LastControlRequestAnnotation, actionSoftStop, "ss-b"))
	resp = post(t, srv, "/v1/runs/r1/soft-stop",
		`{"requestId":"ss-c","precondition":"`+refreshed+`"}`, testToken, "")
	if resp.Code != http.StatusAccepted {
		t.Fatalf("fresh confirmation: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
	}
	if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); v != "ss-c" {
		t.Fatalf("annotation = %q, want ss-c", v)
	}
}

// TestRetryDelayedDuplicateOfSupersededRequestRefused pins the same refusal for
// retry, over a settled record of the newer request: a superseded request's
// delayed duplicate must not replace the newer one either.
func TestRetryDelayedDuplicateOfSupersededRequestRefused(t *testing.T) {
	for _, state := range []courierv1alpha1.RetryRequestState{
		courierv1alpha1.RetryRequestStateRefused,
		courierv1alpha1.RetryRequestStateMoot,
	} {
		t.Run(string(state), func(t *testing.T) {
			rec := &courierv1alpha1.RetryRequest{ID: "req-b", State: state}
			r := retryRun("team-a", "r1", courierv1alpha1.PhaseFailed,
				map[string]string{courierv1alpha1.RetryAnnotation: "req-b"}, rec)
			srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
			stale := staleLineagePrecondition(r, actionRetry)
			resp := post(t, srv, "/v1/runs/r1/retry",
				`{"requestId":"req-a","precondition":"`+stale+`"}`, testToken, "")
			if resp.Code != http.StatusConflict {
				t.Fatalf("status = %d, want 409 (body %s)", resp.Code, resp.Body.String())
			}
			if got := bodyResult(t, resp); got.Result != resultRefused || got.Reason != reasonStaleTarget {
				t.Fatalf("result = %q/%q, want refused/stale-target", got.Result, got.Reason)
			}
			if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); v != "req-b" {
				t.Fatalf("annotation = %q, want the newer request req-b left intact", v)
			}
		})
	}
}

// TestRetryDelayedDuplicateUnprojectedSupersededRequestRefused pins the retry
// refusal while the newer request is not yet stamped by the controller: the
// annotation alone names it, and the delayed duplicate still cannot replace
// it.
func TestRetryDelayedDuplicateUnprojectedSupersededRequestRefused(t *testing.T) {
	r := retryRun("team-a", "r1", courierv1alpha1.PhaseFailed,
		map[string]string{courierv1alpha1.RetryAnnotation: "req-b"}, nil)
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	stale := staleLineagePrecondition(r, actionRetry)
	resp := post(t, srv, "/v1/runs/r1/retry",
		`{"requestId":"req-a","precondition":"`+stale+`"}`, testToken, "")
	if resp.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409 (body %s)", resp.Code, resp.Body.String())
	}
	if got := bodyResult(t, resp); got.Reason != reasonStaleTarget {
		t.Fatalf("reason = %q, want stale-target", got.Reason)
	}
	if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); v != "req-b" {
		t.Fatalf("annotation = %q, want the newer request req-b left intact", v)
	}
}

// TestSoftStopDelayedDuplicateWithStaleRecordRefused pins that the retained
// last-observed request ID outranks a live record naming an older request:
// B was observed (last-seen B) but the record still names A, and the
// annotation is gone, so a duplicate of B answers already-requested from
// the fallback memory instead of re-arming.
func TestSoftStopDelayedDuplicateWithStaleRecordRefused(t *testing.T) {
	r := controlRun("team-a", "r1", nil,
		&courierv1alpha1.ControlRequest{ID: "ss-a", Kind: courierv1alpha1.ControlRequestSoftStop})
	r.Status.LastControlRequestID = "ss-b"
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})

	aToken := lineagePreconditionOf(r, actionSoftStop, precondition.Lineage(actionSoftStop, "ss-a"))
	resp := post(t, srv, "/v1/runs/r1/soft-stop",
		`{"requestId":"ss-b","precondition":"`+aToken+`"}`, testToken, "")
	if resp.Code != http.StatusOK {
		t.Fatalf("delayed duplicate: status = %d, want 200 (body %s)", resp.Code, resp.Body.String())
	}
	if got := bodyResult(t, resp); got.Result != resultAlreadyRequested {
		t.Fatalf("delayed duplicate: result = %q, want already-requested", got.Result)
	}
	if v, ok := annotationOf(t, c, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); ok {
		t.Fatalf("delayed duplicate re-armed the annotation with %q", v)
	}

	refreshed := lineagePreconditionOf(r, actionSoftStop, precondition.Lineage(actionSoftStop, "ss-b"))
	resp = post(t, srv, "/v1/runs/r1/soft-stop",
		`{"requestId":"ss-c","precondition":"`+refreshed+`"}`, testToken, "")
	if resp.Code != http.StatusAccepted {
		t.Fatalf("fresh confirmation: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
	}
	if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); v != "ss-c" {
		t.Fatalf("annotation = %q, want ss-c", v)
	}
}

// TestRetryDelayedDuplicateAfterWithdrawalRefused pins the retry analogue of
// the soft-stop withdrawal case: A is recorded, B is accepted against A's
// lineage, and B is withdrawn before the controller records it. The controller
// still records B as the last observed request ID, so the lineage stays on B
// and a delayed duplicate of B — still carrying the token it was confirmed
// with, bound to A — answers already-requested instead of re-arming B.
func TestRetryDelayedDuplicateAfterWithdrawalRefused(t *testing.T) {
	r := retryRun("team-a", "r1", courierv1alpha1.PhaseFailed, nil, nil)
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})

	duplicate := staleLineagePrecondition(r, actionRetry)
	resp := post(t, srv, "/v1/runs/r1/retry",
		`{"requestId":"req-a","precondition":"`+duplicate+`"}`, testToken, "")
	if resp.Code != http.StatusAccepted {
		t.Fatalf("submit A: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
	}

	// The controller records A as settled and retains it as the last
	// observed request ID; the annotation still carries A.
	var got courierv1alpha1.CoderRun
	if err := c.Get(context.Background(), ctrlclient.ObjectKey{Namespace: "team-a", Name: "r1"}, &got); err != nil {
		t.Fatalf("get run: %v", err)
	}
	got.Status.RetryRequest = &courierv1alpha1.RetryRequest{ID: "req-a", State: courierv1alpha1.RetryRequestStateRefused}
	got.Status.LastRetryRequestID = "req-a"
	if err := c.Update(context.Background(), &got); err != nil {
		t.Fatalf("record A: %v", err)
	}

	// B supersedes A, confirmed against A's lineage.
	bToken := lineagePreconditionOf(r, actionRetry, generationBoundLineage(t, c, courierv1alpha1.LastRetryRequestAnnotation, actionRetry, "req-a"))
	resp = post(t, srv, "/v1/runs/r1/retry",
		`{"requestId":"req-b","precondition":"`+bToken+`"}`, testToken, "")
	if resp.Code != http.StatusAccepted {
		t.Fatalf("supersede with B: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
	}

	// The controller observes B as the last-seen request ID but does not
	// record it; B is then withdrawn. The durable record still names A.
	if err := c.Get(context.Background(), ctrlclient.ObjectKey{Namespace: "team-a", Name: "r1"}, &got); err != nil {
		t.Fatalf("get run: %v", err)
	}
	got.Status.LastRetryRequestID = "req-b"
	delete(got.Annotations, courierv1alpha1.RetryAnnotation)
	if err := c.Update(context.Background(), &got); err != nil {
		t.Fatalf("withdraw B: %v", err)
	}

	resp = post(t, srv, "/v1/runs/r1/retry",
		`{"requestId":"req-b","precondition":"`+bToken+`"}`, testToken, "")
	if resp.Code != http.StatusOK {
		t.Fatalf("delayed duplicate: status = %d, want 200 (body %s)", resp.Code, resp.Body.String())
	}
	if gotResult := bodyResult(t, resp); gotResult.Result != resultAlreadyRequested {
		t.Fatalf("delayed duplicate: result = %q, want already-requested", gotResult.Result)
	}
	if v, ok := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); ok {
		t.Fatalf("delayed duplicate re-armed the annotation with %q", v)
	}

	// The retained B still serves a fresh confirmation.
	refreshed := lineagePreconditionOf(r, actionRetry, generationBoundLineage(t, c, courierv1alpha1.LastRetryRequestAnnotation, actionRetry, "req-b"))
	resp = post(t, srv, "/v1/runs/r1/retry",
		`{"requestId":"req-c","precondition":"`+refreshed+`"}`, testToken, "")
	if resp.Code != http.StatusAccepted {
		t.Fatalf("fresh confirmation: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
	}
	if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); v != "req-c" {
		t.Fatalf("annotation = %q, want req-c", v)
	}
}

// TestReplayAfterWithdrawalWithFallbackMemoryAnswersAlreadyRequested pins
// that a resubmit of the same ID after the live annotation was withdrawn
// answers already-requested when fallback memory still names that ID,
// without re-arming the annotation. A fresh ID bound to the same fallback
// lineage still writes.
func TestReplayAfterWithdrawalWithFallbackMemoryAnswersAlreadyRequested(t *testing.T) {
	for _, tc := range []struct {
		name    string
		action  string
		path    string
		phase   courierv1alpha1.Phase
		liveKey string
		lastKey string
		oldID   string
		freshID string
		memory  string // last-accepted, retained, or record
	}{
		{name: "retry last-accepted", action: actionRetry, path: "/v1/runs/r1/retry", phase: courierv1alpha1.PhaseFailed, liveKey: courierv1alpha1.RetryAnnotation, lastKey: courierv1alpha1.LastRetryRequestAnnotation, oldID: "req-a", freshID: "req-b", memory: "last-accepted"},
		{name: "retry retained", action: actionRetry, path: "/v1/runs/r1/retry", phase: courierv1alpha1.PhaseFailed, liveKey: courierv1alpha1.RetryAnnotation, lastKey: courierv1alpha1.LastRetryRequestAnnotation, oldID: "req-a", freshID: "req-b", memory: "retained"},
		{name: "retry durable requested record", action: actionRetry, path: "/v1/runs/r1/retry", phase: courierv1alpha1.PhaseFailed, liveKey: courierv1alpha1.RetryAnnotation, lastKey: courierv1alpha1.LastRetryRequestAnnotation, oldID: "req-a", freshID: "req-b", memory: "record"},
		{name: "soft-stop last-accepted", action: actionSoftStop, path: "/v1/runs/r1/soft-stop", phase: courierv1alpha1.PhaseRunning, liveKey: courierv1alpha1.SoftStopAnnotation, lastKey: courierv1alpha1.LastControlRequestAnnotation, oldID: "ss-a", freshID: "ss-b", memory: "last-accepted"},
		{name: "soft-stop retained", action: actionSoftStop, path: "/v1/runs/r1/soft-stop", phase: courierv1alpha1.PhaseRunning, liveKey: courierv1alpha1.SoftStopAnnotation, lastKey: courierv1alpha1.LastControlRequestAnnotation, oldID: "ss-a", freshID: "ss-b", memory: "retained"},
		{name: "soft-stop durable record", action: actionSoftStop, path: "/v1/runs/r1/soft-stop", phase: courierv1alpha1.PhaseRunning, liveKey: courierv1alpha1.SoftStopAnnotation, lastKey: courierv1alpha1.LastControlRequestAnnotation, oldID: "ss-a", freshID: "ss-b", memory: "record"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := run("r1", "team-a", tc.phase, nil)
			switch tc.memory {
			case "last-accepted":
				r.Annotations = map[string]string{tc.lastKey: precondition.EncodeAcceptedRequest(tc.oldID, time.Now())}
			case "retained":
				switch tc.action {
				case actionRetry:
					r.Status.LastRetryRequestID = tc.oldID
					r.Status.LastRetryRequestAt = precondition.EncodeStamp(time.Now())
				case actionSoftStop:
					r.Status.LastControlRequestID = tc.oldID
					r.Status.LastControlRequestAt = precondition.EncodeStamp(time.Now())
				}
			case "record":
				switch tc.action {
				case actionRetry:
					r.Status.RetryRequest = &courierv1alpha1.RetryRequest{ID: tc.oldID, State: courierv1alpha1.RetryRequestStateRequested}
				case actionSoftStop:
					r.Status.ControlRequest = &courierv1alpha1.ControlRequest{ID: tc.oldID, Kind: courierv1alpha1.ControlRequestSoftStop}
				}
			}
			srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
			token := lineagePreconditionOf(r, tc.action, precondition.Lineage(tc.action, tc.oldID))
			resp := post(t, srv, tc.path, `{"requestId":"`+tc.oldID+`","precondition":"`+token+`"}`, testToken, "")
			if resp.Code != http.StatusOK {
				t.Fatalf("replay: status = %d, want 200 (body %s)", resp.Code, resp.Body.String())
			}
			if got := bodyResult(t, resp); got.Result != resultAlreadyRequested {
				t.Fatalf("replay: result = %q, want already-requested", got.Result)
			}
			if _, ok := annotationOf(t, c, "team-a", "r1", tc.liveKey); ok {
				t.Fatal("replay re-armed the withdrawn annotation")
			}
			resp = post(t, srv, tc.path, `{"requestId":"`+tc.freshID+`","precondition":"`+token+`"}`, testToken, "")
			if resp.Code != http.StatusAccepted {
				t.Fatalf("fresh: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
			}
			if v, _ := annotationOf(t, c, "team-a", "r1", tc.liveKey); v != tc.freshID {
				t.Fatalf("fresh annotation = %q, want %s", v, tc.freshID)
			}
		})
	}
}

// TestLegacyReplayAfterWithdrawalRearms pins that the withdrawn-fallback
// already-requested answer is versioned only: a legacy wire (no precondition
// or an attempt-only token) resubmitting the same ID after a withdrawal
// re-arms the annotation, as before the fallback block existed, regardless
// of which fallback memory names the ID.
func TestLegacyReplayAfterWithdrawalRearms(t *testing.T) {
	for _, tc := range []struct {
		name    string
		action  string
		path    string
		phase   courierv1alpha1.Phase
		liveKey string
		lastKey string
		id      string
		memory  string // last-accepted, retained, or record
	}{
		{name: "retry last-accepted", action: actionRetry, path: "/v1/runs/r1/retry", phase: courierv1alpha1.PhaseFailed, liveKey: courierv1alpha1.RetryAnnotation, lastKey: courierv1alpha1.LastRetryRequestAnnotation, id: "req-a", memory: "last-accepted"},
		{name: "retry retained", action: actionRetry, path: "/v1/runs/r1/retry", phase: courierv1alpha1.PhaseFailed, liveKey: courierv1alpha1.RetryAnnotation, lastKey: courierv1alpha1.LastRetryRequestAnnotation, id: "req-a", memory: "retained"},
		{name: "retry durable requested record", action: actionRetry, path: "/v1/runs/r1/retry", phase: courierv1alpha1.PhaseFailed, liveKey: courierv1alpha1.RetryAnnotation, lastKey: courierv1alpha1.LastRetryRequestAnnotation, id: "req-a", memory: "record"},
		{name: "soft-stop last-accepted", action: actionSoftStop, path: "/v1/runs/r1/soft-stop", phase: courierv1alpha1.PhaseRunning, liveKey: courierv1alpha1.SoftStopAnnotation, lastKey: courierv1alpha1.LastControlRequestAnnotation, id: "ss-a", memory: "last-accepted"},
		{name: "soft-stop retained", action: actionSoftStop, path: "/v1/runs/r1/soft-stop", phase: courierv1alpha1.PhaseRunning, liveKey: courierv1alpha1.SoftStopAnnotation, lastKey: courierv1alpha1.LastControlRequestAnnotation, id: "ss-a", memory: "retained"},
		{name: "soft-stop durable record", action: actionSoftStop, path: "/v1/runs/r1/soft-stop", phase: courierv1alpha1.PhaseRunning, liveKey: courierv1alpha1.SoftStopAnnotation, lastKey: courierv1alpha1.LastControlRequestAnnotation, id: "ss-a", memory: "record"},
	} {
		for _, wire := range []string{"absent", "attempt-only"} {
			t.Run(tc.name+"/"+wire, func(t *testing.T) {
				r := run("r1", "team-a", tc.phase, nil)
				switch tc.memory {
				case "last-accepted":
					r.Annotations = map[string]string{tc.lastKey: precondition.EncodeAcceptedRequest(tc.id, time.Now())}
				case "retained":
					switch tc.action {
					case actionRetry:
						r.Status.LastRetryRequestID = tc.id
						r.Status.LastRetryRequestAt = precondition.EncodeStamp(time.Now())
					case actionSoftStop:
						r.Status.LastControlRequestID = tc.id
						r.Status.LastControlRequestAt = precondition.EncodeStamp(time.Now())
					}
				case "record":
					switch tc.action {
					case actionRetry:
						r.Status.RetryRequest = &courierv1alpha1.RetryRequest{ID: tc.id, State: courierv1alpha1.RetryRequestStateRequested}
					case actionSoftStop:
						r.Status.ControlRequest = &courierv1alpha1.ControlRequest{ID: tc.id, Kind: courierv1alpha1.ControlRequestSoftStop}
					}
				}
				srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
				body := `{"requestId":"` + tc.id + `"`
				if wire == "attempt-only" {
					body += `,"precondition":"` + preconditionOf(t, r) + `"`
				}
				body += `}`
				resp := post(t, srv, tc.path, body, testToken, "")
				if resp.Code != http.StatusAccepted {
					t.Fatalf("legacy replay: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
				}
				if v, ok := annotationOf(t, c, "team-a", "r1", tc.liveKey); !ok || v != tc.id {
					t.Fatalf("legacy replay: annotation = %q (present %v), want %s re-armed", v, ok, tc.id)
				}
			})
		}
	}
}

// TestSequencedAcceptedMemoryOutranksRetainedDespiteEarlierStamp pins that
// the action API orders fallback memories by sequence first: an accepted
// memory with a higher sequence and an earlier stamp names the current
// request, so a token bound to it matches and a fresh ID writes.
func TestSequencedAcceptedMemoryOutranksRetainedDespiteEarlierStamp(t *testing.T) {
	for _, tc := range []struct {
		name    string
		action  string
		path    string
		phase   courierv1alpha1.Phase
		liveKey string
		lastKey string
	}{
		{name: "retry", action: actionRetry, path: "/v1/runs/r1/retry", phase: courierv1alpha1.PhaseFailed, liveKey: courierv1alpha1.RetryAnnotation, lastKey: courierv1alpha1.LastRetryRequestAnnotation},
		{name: "soft-stop", action: actionSoftStop, path: "/v1/runs/r1/soft-stop", phase: courierv1alpha1.PhaseRunning, liveKey: courierv1alpha1.SoftStopAnnotation, lastKey: courierv1alpha1.LastControlRequestAnnotation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := run("r1", "team-a", tc.phase, map[string]string{
				tc.lastKey: precondition.EncodeAcceptedRequestWithSequence("old-accepted", time.Now().Add(-time.Hour), "20"),
			})
			switch tc.action {
			case actionRetry:
				r.Status.LastRetryRequestID = "old-retained"
				r.Status.LastRetryRequestAt = precondition.EncodeStamp(time.Now())
				r.Status.LastRetryRequestSequence = "10"
			case actionSoftStop:
				r.Status.LastControlRequestID = "old-retained"
				r.Status.LastControlRequestAt = precondition.EncodeStamp(time.Now())
				r.Status.LastControlRequestSequence = "10"
			}
			srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
			token := lineagePreconditionOf(r, tc.action, precondition.LineageWithGeneration(tc.action, "old-accepted", "20"))
			resp := post(t, srv, tc.path, `{"requestId":"fresh-1","precondition":"`+token+`"}`, testToken, "")
			if resp.Code != http.StatusAccepted {
				t.Fatalf("status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
			}
			if v, _ := annotationOf(t, c, "team-a", "r1", tc.liveKey); v != "fresh-1" {
				t.Fatalf("annotation = %q, want fresh-1", v)
			}
		})
	}
}

// TestReacceptedSameIDRefusesOldOccurrenceToken pins generation binding: a
// token minted against request X's first acceptance (last-accepted sequence
// 10) is stale once X is re-accepted under sequence 20, even though the ID,
// phase, and attempt state are unchanged. A duplicate of a new request A
// carrying the old token must not write over X.
func TestReacceptedSameIDRefusesOldOccurrenceToken(t *testing.T) {
	for _, tc := range []struct {
		name    string
		action  string
		path    string
		phase   courierv1alpha1.Phase
		liveKey string
		lastKey string
		idX     string
		idA     string
	}{
		{name: "retry", action: actionRetry, path: "/v1/runs/r1/retry", phase: courierv1alpha1.PhaseFailed, liveKey: courierv1alpha1.RetryAnnotation, lastKey: courierv1alpha1.LastRetryRequestAnnotation, idX: "req-x", idA: "req-a"},
		{name: "soft-stop", action: actionSoftStop, path: "/v1/runs/r1/soft-stop", phase: courierv1alpha1.PhaseRunning, liveKey: courierv1alpha1.SoftStopAnnotation, lastKey: courierv1alpha1.LastControlRequestAnnotation, idX: "ss-x", idA: "ss-a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := run("r1", "team-a", tc.phase, map[string]string{
				tc.liveKey: tc.idX,
				tc.lastKey: precondition.EncodeAcceptedRequestWithSequence(tc.idX, time.Now().Add(-time.Hour), "10"),
			})
			srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})

			oldToken := lineagePreconditionOf(r, tc.action, precondition.LineageWithGeneration(tc.action, tc.idX, "10"))

			// X is re-accepted: same live ID, new last-accepted sequence.
			var got courierv1alpha1.CoderRun
			if err := c.Get(context.Background(), ctrlclient.ObjectKey{Namespace: "team-a", Name: "r1"}, &got); err != nil {
				t.Fatalf("get run: %v", err)
			}
			if got.Annotations == nil {
				got.Annotations = map[string]string{}
			}
			got.Annotations[tc.lastKey] = precondition.EncodeAcceptedRequestWithSequence(tc.idX, time.Now(), "20")
			if err := c.Update(context.Background(), &got); err != nil {
				t.Fatalf("re-accept X: %v", err)
			}

			resp := post(t, srv, tc.path, `{"requestId":"`+tc.idA+`","precondition":"`+oldToken+`"}`, testToken, "")
			if resp.Code != http.StatusConflict {
				t.Fatalf("duplicate: status = %d, want 409 (body %s)", resp.Code, resp.Body.String())
			}
			if got := bodyResult(t, resp); got.Result != resultRefused || got.Reason != reasonStaleTarget {
				t.Fatalf("duplicate: result = %q/%q, want refused/stale-target", got.Result, got.Reason)
			}
			if v, _ := annotationOf(t, c, "team-a", "r1", tc.liveKey); v != tc.idX {
				t.Fatalf("live annotation = %q, want %s left intact", v, tc.idX)
			}
			if v, _ := annotationOf(t, c, "team-a", "r1", tc.lastKey); func() string { _, _, _, seq, _ := precondition.DecodeAcceptedRequestSequence(v); return seq }() != "20" {
				t.Fatalf("last-accepted annotation = %q, want sequence 20 untouched", v)
			}

			freshToken := lineagePreconditionOf(r, tc.action, precondition.LineageWithGeneration(tc.action, tc.idX, "20"))
			resp = post(t, srv, tc.path, `{"requestId":"`+tc.idA+`","precondition":"`+freshToken+`"}`, testToken, "")
			if resp.Code != http.StatusAccepted {
				t.Fatalf("fresh: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
			}
			if v, _ := annotationOf(t, c, "team-a", "r1", tc.liveKey); v != tc.idA {
				t.Fatalf("fresh annotation = %q, want %s", v, tc.idA)
			}
		})
	}
}

// withdrawActionAnnotation simulates the operator removing the live action
// annotation before the controller observes the request: only the annotation
// goes, and no status field or durable record changes.
func withdrawActionAnnotation(t *testing.T, c ctrlclient.Client, key string) {
	t.Helper()
	var got courierv1alpha1.CoderRun
	if err := c.Get(context.Background(), ctrlclient.ObjectKey{Namespace: "team-a", Name: "r1"}, &got); err != nil {
		t.Fatalf("get run: %v", err)
	}
	delete(got.Annotations, key)
	if err := c.Update(context.Background(), &got); err != nil {
		t.Fatalf("withdraw annotation: %v", err)
	}
}

// TestRestoredIDAfterInterveningObservationRefusesOldOccurrenceToken pins
// generation binding across a kubectl round trip: A is accepted through the
// API, kubectl writes B and the controller observes it, then kubectl restores
// A. The restored A is a new occurrence — its lineage generation advances to
// the intervening observation's sequence — so a token minted against the
// original acceptance is stale, while a fresh token is accepted.
func TestRestoredIDAfterInterveningObservationRefusesOldOccurrenceToken(t *testing.T) {
	for _, tc := range []struct {
		name    string
		action  string
		path    string
		phase   courierv1alpha1.Phase
		liveKey string
		lastKey string
		idA     string
		idB     string
		idC     string
	}{
		{name: "retry", action: actionRetry, path: "/v1/runs/r1/retry", phase: courierv1alpha1.PhaseFailed, liveKey: courierv1alpha1.RetryAnnotation, lastKey: courierv1alpha1.LastRetryRequestAnnotation, idA: "req-a", idB: "req-b", idC: "req-c"},
		{name: "soft-stop", action: actionSoftStop, path: "/v1/runs/r1/soft-stop", phase: courierv1alpha1.PhaseRunning, liveKey: courierv1alpha1.SoftStopAnnotation, lastKey: courierv1alpha1.LastControlRequestAnnotation, idA: "ss-a", idB: "ss-b", idC: "ss-c"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
			r := run("r1", "team-a", tc.phase, map[string]string{
				tc.liveKey: tc.idA,
				tc.lastKey: precondition.EncodeAcceptedRequestWithSequence(tc.idA, at, "10"),
			})
			switch tc.action {
			case actionRetry:
				r.Status.LastRetryRequestID = tc.idB
				r.Status.LastRetryRequestAt = precondition.EncodeStamp(at.Add(time.Minute))
				r.Status.LastRetryRequestSequence = "20"
			case actionSoftStop:
				r.Status.LastControlRequestID = tc.idB
				r.Status.LastControlRequestAt = precondition.EncodeStamp(at.Add(time.Minute))
				r.Status.LastControlRequestSequence = "20"
			}
			srv, _, _ := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})

			oldToken := lineagePreconditionOf(r, tc.action, precondition.LineageWithGeneration(tc.action, tc.idA, "10"))
			resp := post(t, srv, tc.path, `{"requestId":"`+tc.idC+`","precondition":"`+oldToken+`"}`, testToken, "")
			if resp.Code != http.StatusConflict {
				t.Fatalf("old occurrence: status = %d, want 409 (body %s)", resp.Code, resp.Body.String())
			}
			if got := bodyResult(t, resp); got.Result != resultRefused || got.Reason != reasonStaleTarget {
				t.Fatalf("old occurrence: result = %q/%q, want refused/stale-target", got.Result, got.Reason)
			}

			freshToken := lineagePreconditionOf(r, tc.action, precondition.LineageWithGeneration(tc.action, tc.idA, "20"))
			resp = post(t, srv, tc.path, `{"requestId":"`+tc.idC+`","precondition":"`+freshToken+`"}`, testToken, "")
			if resp.Code != http.StatusAccepted {
				t.Fatalf("fresh occurrence: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
			}
		})
	}
}

// TestDelayedDuplicateAfterUnobservedWithdrawalRefused pins the window the
// acceptance-time annotation exists for: A is confirmed against the no-request
// lineage and accepted, B supersedes it, and B is then withdrawn before the
// controller observes either request — no status field or record changes. The
// lineage identity must not fall back to the no-request digest: A's delayed
// duplicate, still carrying the confirmation it was minted with, is refused
// instead of re-arming, and a fresh confirmation bound to B's retained
// lineage is still accepted.
func TestDelayedDuplicateAfterUnobservedWithdrawalRefused(t *testing.T) {
	for _, tc := range []struct {
		name    string
		action  string
		path    string
		phase   courierv1alpha1.Phase
		liveKey string
		lastKey string
		idA     string
		idB     string
		idC     string
	}{
		{
			name: "retry", action: actionRetry, path: "/v1/runs/r1/retry", phase: courierv1alpha1.PhaseFailed,
			liveKey: courierv1alpha1.RetryAnnotation, lastKey: courierv1alpha1.LastRetryRequestAnnotation,
			idA: "req-a", idB: "req-b", idC: "req-c",
		},
		{
			name: "soft-stop", action: actionSoftStop, path: "/v1/runs/r1/soft-stop", phase: courierv1alpha1.PhaseRunning,
			liveKey: courierv1alpha1.SoftStopAnnotation, lastKey: courierv1alpha1.LastControlRequestAnnotation,
			idA: "ss-a", idB: "ss-b", idC: "ss-c",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := run("r1", "team-a", tc.phase, nil)
			srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})

			// A is confirmed against the no-request lineage and accepted; the
			// acceptance-time annotation records it.
			duplicate := staleLineagePrecondition(r, tc.action)
			resp := post(t, srv, tc.path, `{"requestId":"`+tc.idA+`","precondition":"`+duplicate+`"}`, testToken, "")
			if resp.Code != http.StatusAccepted {
				t.Fatalf("submit A: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
			}
			if v, _ := annotationOf(t, c, "team-a", "r1", tc.lastKey); func() string { id, _, _ := precondition.DecodeAcceptedRequest(v); return id }() != tc.idA {
				t.Fatalf("last-accepted annotation = %q, want %s", v, tc.idA)
			}

			// B supersedes A, confirmed against A's lineage.
			current := lineagePreconditionOf(r, tc.action, generationBoundLineage(t, c, tc.lastKey, tc.action, tc.idA))
			resp = post(t, srv, tc.path, `{"requestId":"`+tc.idB+`","precondition":"`+current+`"}`, testToken, "")
			if resp.Code != http.StatusAccepted {
				t.Fatalf("submit B: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
			}

			// B is withdrawn before the controller observes either request:
			// only the live annotation goes; no status field or record changes.
			withdrawActionAnnotation(t, c, tc.liveKey)

			// A's delayed duplicate carries the confirmation prepared before
			// any request existed. The acceptance-time annotation names B, so
			// the duplicate is refused instead of re-arming A.
			resp = post(t, srv, tc.path, `{"requestId":"`+tc.idA+`","precondition":"`+duplicate+`"}`, testToken, "")
			if resp.Code != http.StatusConflict {
				t.Fatalf("delayed duplicate: status = %d, want 409 (body %s)", resp.Code, resp.Body.String())
			}
			if got := bodyResult(t, resp); got.Result != resultRefused || got.Reason != reasonStaleTarget {
				t.Fatalf("delayed duplicate: result = %q/%q, want refused/stale-target", got.Result, got.Reason)
			}
			if v, ok := annotationOf(t, c, "team-a", "r1", tc.liveKey); ok {
				t.Fatalf("delayed duplicate re-armed the annotation with %q", v)
			}
			if v, _ := annotationOf(t, c, "team-a", "r1", tc.lastKey); func() string { id, _, _ := precondition.DecodeAcceptedRequest(v); return id }() != tc.idB {
				t.Fatalf("last-accepted annotation = %q, want %s untouched", v, tc.idB)
			}

			// A fresh confirmation bound to B's retained lineage is accepted.
			refreshed := lineagePreconditionOf(r, tc.action, generationBoundLineage(t, c, tc.lastKey, tc.action, tc.idB))
			resp = post(t, srv, tc.path, `{"requestId":"`+tc.idC+`","precondition":"`+refreshed+`"}`, testToken, "")
			if resp.Code != http.StatusAccepted {
				t.Fatalf("fresh confirmation: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
			}
			if v, _ := annotationOf(t, c, "team-a", "r1", tc.liveKey); v != tc.idC {
				t.Fatalf("annotation = %q, want %s", v, tc.idC)
			}
		})
	}
}

// TestDelayedDuplicateAfterKubectlSupersessionRefused pins ordering across
// API and kubectl writes: A is accepted through the API, then kubectl sets B
// and the controller observes B (newer than the acceptance), then B is
// withdrawn. The retained B, not the older last-accepted A, names the
// current request, so A's delayed duplicate is refused.
func TestDelayedDuplicateAfterKubectlSupersessionRefused(t *testing.T) {
	for _, tc := range []struct {
		name    string
		action  string
		path    string
		phase   courierv1alpha1.Phase
		liveKey string
		lastKey string
		idA     string
		idB     string
		idC     string
	}{
		{name: "retry", action: actionRetry, path: "/v1/runs/r1/retry", phase: courierv1alpha1.PhaseFailed, liveKey: courierv1alpha1.RetryAnnotation, lastKey: courierv1alpha1.LastRetryRequestAnnotation, idA: "req-a", idB: "req-b", idC: "req-c"},
		{name: "soft-stop", action: actionSoftStop, path: "/v1/runs/r1/soft-stop", phase: courierv1alpha1.PhaseRunning, liveKey: courierv1alpha1.SoftStopAnnotation, lastKey: courierv1alpha1.LastControlRequestAnnotation, idA: "ss-a", idB: "ss-b", idC: "ss-c"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := run("r1", "team-a", tc.phase, nil)
			srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})

			duplicate := staleLineagePrecondition(r, tc.action)
			resp := post(t, srv, tc.path, `{"requestId":"`+tc.idA+`","precondition":"`+duplicate+`"}`, testToken, "")
			if resp.Code != http.StatusAccepted {
				t.Fatalf("submit A: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
			}

			// kubectl supersedes with B; the controller observes B, stamped
			// after the API acceptance, and B is then withdrawn.
			var got courierv1alpha1.CoderRun
			if err := c.Get(context.Background(), ctrlclient.ObjectKey{Namespace: "team-a", Name: "r1"}, &got); err != nil {
				t.Fatalf("get run: %v", err)
			}
			if got.Annotations == nil {
				got.Annotations = map[string]string{}
			}
			got.Annotations[tc.liveKey] = tc.idB
			observedAt := precondition.EncodeStamp(time.Now().Add(time.Minute))
			switch tc.action {
			case actionRetry:
				got.Status.LastRetryRequestID = tc.idB
				got.Status.LastRetryRequestAt = observedAt
			case actionSoftStop:
				got.Status.LastControlRequestID = tc.idB
				got.Status.LastControlRequestAt = observedAt
			}
			if err := c.Update(context.Background(), &got); err != nil {
				t.Fatalf("observe kubectl B: %v", err)
			}
			delete(got.Annotations, tc.liveKey)
			if err := c.Update(context.Background(), &got); err != nil {
				t.Fatalf("withdraw B: %v", err)
			}

			resp = post(t, srv, tc.path, `{"requestId":"`+tc.idA+`","precondition":"`+duplicate+`"}`, testToken, "")
			if resp.Code != http.StatusConflict {
				t.Fatalf("delayed duplicate: status = %d, want 409 (body %s)", resp.Code, resp.Body.String())
			}
			if gotResult := bodyResult(t, resp); gotResult.Result != resultRefused || gotResult.Reason != reasonStaleTarget {
				t.Fatalf("delayed duplicate: result = %q/%q, want refused/stale-target", gotResult.Result, gotResult.Reason)
			}
			if v, ok := annotationOf(t, c, "team-a", "r1", tc.liveKey); ok {
				t.Fatalf("delayed duplicate re-armed the annotation with %q", v)
			}

			refreshed := lineagePreconditionOf(r, tc.action, precondition.Lineage(tc.action, tc.idB))
			resp = post(t, srv, tc.path, `{"requestId":"`+tc.idC+`","precondition":"`+refreshed+`"}`, testToken, "")
			if resp.Code != http.StatusAccepted {
				t.Fatalf("fresh confirmation: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
			}
		})
	}
}

// TestDelayedDuplicateAfterAPIAcceptanceOverRetainedRefused pins the reverse
// ordering: the controller retained B from an older kubectl write, then the
// API accepts A (newer) and A is withdrawn before any observation. The
// last-accepted A, not the older retained B, names the current request, so
// B's delayed duplicate is refused.
func TestDelayedDuplicateAfterAPIAcceptanceOverRetainedRefused(t *testing.T) {
	for _, tc := range []struct {
		name    string
		action  string
		path    string
		phase   courierv1alpha1.Phase
		liveKey string
		lastKey string
		idA     string
		idB     string
		idC     string
	}{
		{name: "retry", action: actionRetry, path: "/v1/runs/r1/retry", phase: courierv1alpha1.PhaseFailed, liveKey: courierv1alpha1.RetryAnnotation, lastKey: courierv1alpha1.LastRetryRequestAnnotation, idA: "req-a", idB: "req-b", idC: "req-c"},
		{name: "soft-stop", action: actionSoftStop, path: "/v1/runs/r1/soft-stop", phase: courierv1alpha1.PhaseRunning, liveKey: courierv1alpha1.SoftStopAnnotation, lastKey: courierv1alpha1.LastControlRequestAnnotation, idA: "ss-a", idB: "ss-b", idC: "ss-c"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := run("r1", "team-a", tc.phase, map[string]string{tc.liveKey: tc.idB})
			switch tc.action {
			case actionRetry:
				r.Status.LastRetryRequestID = tc.idB
				r.Status.LastRetryRequestAt = precondition.EncodeStamp(time.Now().Add(-time.Hour))
			case actionSoftStop:
				r.Status.LastControlRequestID = tc.idB
				r.Status.LastControlRequestAt = precondition.EncodeStamp(time.Now().Add(-time.Hour))
			}
			srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})

			bToken := lineagePreconditionOf(r, tc.action, precondition.Lineage(tc.action, tc.idB))
			resp := post(t, srv, tc.path, `{"requestId":"`+tc.idA+`","precondition":"`+bToken+`"}`, testToken, "")
			if resp.Code != http.StatusAccepted {
				t.Fatalf("submit A: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
			}

			// A is withdrawn before the controller observes it; the retained
			// B stamp predates the acceptance.
			var got courierv1alpha1.CoderRun
			if err := c.Get(context.Background(), ctrlclient.ObjectKey{Namespace: "team-a", Name: "r1"}, &got); err != nil {
				t.Fatalf("get run: %v", err)
			}
			delete(got.Annotations, tc.liveKey)
			if err := c.Update(context.Background(), &got); err != nil {
				t.Fatalf("withdraw A: %v", err)
			}

			resp = post(t, srv, tc.path, `{"requestId":"`+tc.idB+`","precondition":"`+bToken+`"}`, testToken, "")
			if resp.Code != http.StatusConflict {
				t.Fatalf("delayed duplicate: status = %d, want 409 (body %s)", resp.Code, resp.Body.String())
			}
			if gotResult := bodyResult(t, resp); gotResult.Result != resultRefused || gotResult.Reason != reasonStaleTarget {
				t.Fatalf("delayed duplicate: result = %q/%q, want refused/stale-target", gotResult.Result, gotResult.Reason)
			}
			if v, ok := annotationOf(t, c, "team-a", "r1", tc.liveKey); ok {
				t.Fatalf("delayed duplicate re-armed the annotation with %q", v)
			}

			refreshed := lineagePreconditionOf(r, tc.action, generationBoundLineage(t, c, tc.lastKey, tc.action, tc.idA))
			resp = post(t, srv, tc.path, `{"requestId":"`+tc.idC+`","precondition":"`+refreshed+`"}`, testToken, "")
			if resp.Code != http.StatusAccepted {
				t.Fatalf("fresh confirmation: status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
			}
		})
	}
}

// TestReplayOfCurrentRequestWithStaleLineageAnswersAlreadyRequested pins that
// the idempotent replay still answers before the precondition is read: the
// current request's own confirmation is stale the moment the request is
// recorded, so a replay of that request must answer already-requested rather
// than refuse it as a stale target.
func TestReplayOfCurrentRequestWithStaleLineageAnswersAlreadyRequested(t *testing.T) {
	t.Run("soft-stop", func(t *testing.T) {
		r := controlRun("team-a", "r1",
			map[string]string{courierv1alpha1.SoftStopAnnotation: "ss-a"},
			&courierv1alpha1.ControlRequest{ID: "ss-a", Kind: courierv1alpha1.ControlRequestSoftStop})
		srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
		stale := staleLineagePrecondition(r, actionSoftStop)
		resp := post(t, srv, "/v1/runs/r1/soft-stop",
			`{"requestId":"ss-a","precondition":"`+stale+`"}`, testToken, "")
		if resp.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body %s)", resp.Code, resp.Body.String())
		}
		if got := bodyResult(t, resp); got.Result != resultAlreadyRequested {
			t.Fatalf("result = %q, want already-requested", got.Result)
		}
		if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); v != "ss-a" {
			t.Fatalf("annotation = %q, want ss-a unchanged", v)
		}
	})

	for _, tc := range []struct {
		name  string
		run   *courierv1alpha1.CoderRun
		state courierv1alpha1.RetryRequestState
	}{
		{
			name:  "retry pending request",
			run:   retryRun("team-a", "r1", courierv1alpha1.PhaseFailed, map[string]string{courierv1alpha1.RetryAnnotation: "req-a"}, nil),
			state: courierv1alpha1.RetryRequestStateRequested,
		},
		{
			name: "retry settled request",
			run: retryRun("team-a", "r1", courierv1alpha1.PhaseFailed,
				map[string]string{courierv1alpha1.RetryAnnotation: "req-a"},
				&courierv1alpha1.RetryRequest{ID: "req-a", State: courierv1alpha1.RetryRequestStateRefused}),
			state: courierv1alpha1.RetryRequestStateRefused,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, _, c := newTestServer(t, []ctrlclient.Object{tc.run}, serverOpts{defNS: "team-a"})
			stale := staleLineagePrecondition(tc.run, actionRetry)
			resp := post(t, srv, "/v1/runs/r1/retry",
				`{"requestId":"req-a","precondition":"`+stale+`"}`, testToken, "")
			if resp.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200 (body %s)", resp.Code, resp.Body.String())
			}
			if got := bodyResult(t, resp); got.Result != resultAlreadyRequested {
				t.Fatalf("result = %q, want already-requested", got.Result)
			}
			if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); v != "req-a" {
				t.Fatalf("annotation = %q, want req-a unchanged", v)
			}
		})
	}
}

// TestLegacyAttemptPreconditionKeepsAttemptStateOnlyBehavior pins the
// capability negotiation: a caller that sends the legacy 64-hex attempt token
// is on the old wire, so it keeps the attempt-state-only check and is accepted
// when the attempt state matches — even though the request lineage moved on.
func TestLegacyAttemptPreconditionKeepsAttemptStateOnlyBehavior(t *testing.T) {
	t.Run("soft-stop", func(t *testing.T) {
		r := controlRun("team-a", "r1",
			map[string]string{courierv1alpha1.SoftStopAnnotation: "ss-b"},
			&courierv1alpha1.ControlRequest{ID: "ss-b", Kind: courierv1alpha1.ControlRequestSoftStop})
		srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
		legacy := preconditionOf(t, r)
		resp := post(t, srv, "/v1/runs/r1/soft-stop",
			`{"requestId":"ss-c","precondition":"`+legacy+`"}`, testToken, "")
		if resp.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
		}
		if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); v != "ss-c" {
			t.Fatalf("annotation = %q, want ss-c", v)
		}
	})

	t.Run("retry", func(t *testing.T) {
		r := retryRun("team-a", "r1", courierv1alpha1.PhaseFailed,
			map[string]string{courierv1alpha1.RetryAnnotation: "req-b"}, nil)
		srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
		legacy := preconditionOf(t, r)
		resp := post(t, srv, "/v1/runs/r1/retry",
			`{"requestId":"req-c","precondition":"`+legacy+`"}`, testToken, "")
		if resp.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202 (body %s)", resp.Code, resp.Body.String())
		}
		if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); v != "req-c" {
			t.Fatalf("annotation = %q, want req-c", v)
		}
	})
}

// TestLineagePreconditionMatchesReadProjection pins that the read model and the
// action API compute the same lineage-bound precondition for the same run. The
// read model projects the lineage digest; the API recomputes the token from the
// authoritative run. If those diverged, every lineage-bound confirmation would
// be either wrongly refused or wrongly accepted. The shapes cover each way a
// run can name its current request: the annotation, the durable record, or
// both.
func TestLineagePreconditionMatchesReadProjection(t *testing.T) {
	at := metav1.NewTime(time.Date(2026, 12, 21, 20, 0, 0, 0, time.UTC))
	shapes := []struct {
		name          string
		annotations   map[string]string
		control       *courierv1alpha1.ControlRequest
		retry         *courierv1alpha1.RetryRequest
		lastRetryID   string
		lastControlID string
	}{
		{
			name:        "annotation and record",
			annotations: map[string]string{courierv1alpha1.SoftStopAnnotation: "ss-1", courierv1alpha1.RetryAnnotation: "req-1"},
			control:     &courierv1alpha1.ControlRequest{ID: "ss-1", Kind: courierv1alpha1.ControlRequestSoftStop},
			retry:       &courierv1alpha1.RetryRequest{ID: "req-1", State: courierv1alpha1.RetryRequestStateRequested},
		},
		{
			name:        "record only",
			annotations: nil,
			control:     &courierv1alpha1.ControlRequest{ID: "ss-1", Kind: courierv1alpha1.ControlRequestSoftStop},
			retry:       &courierv1alpha1.RetryRequest{ID: "req-1", State: courierv1alpha1.RetryRequestStateRequested},
		},
		{
			name:        "annotation only",
			annotations: map[string]string{courierv1alpha1.SoftStopAnnotation: "ss-1", courierv1alpha1.RetryAnnotation: "req-1"},
		},
		{
			name: "last-accepted annotation only",
			annotations: map[string]string{
				courierv1alpha1.LastRetryRequestAnnotation:   "req-1",
				courierv1alpha1.LastControlRequestAnnotation: "ss-1",
			},
		},
		{
			name: "sequenced last-accepted annotation only",
			annotations: map[string]string{
				courierv1alpha1.LastRetryRequestAnnotation:   precondition.EncodeAcceptedRequestWithSequence("req-1", time.Date(2026, 12, 21, 20, 0, 0, 0, time.UTC), "42"),
				courierv1alpha1.LastControlRequestAnnotation: precondition.EncodeAcceptedRequestWithSequence("ss-1", time.Date(2026, 12, 21, 20, 0, 0, 0, time.UTC), "42"),
			},
		},
		{
			name: "live annotation with sequenced last-accepted naming it",
			annotations: map[string]string{
				courierv1alpha1.SoftStopAnnotation:           "ss-1",
				courierv1alpha1.RetryAnnotation:              "req-1",
				courierv1alpha1.LastRetryRequestAnnotation:   precondition.EncodeAcceptedRequestWithSequence("req-1", time.Date(2026, 12, 21, 20, 0, 0, 0, time.UTC), "42"),
				courierv1alpha1.LastControlRequestAnnotation: precondition.EncodeAcceptedRequestWithSequence("ss-1", time.Date(2026, 12, 21, 20, 0, 0, 0, time.UTC), "42"),
			},
		},
		{
			name: "last-accepted annotation outranks retained status ID",
			annotations: map[string]string{
				courierv1alpha1.LastRetryRequestAnnotation:   "req-1",
				courierv1alpha1.LastControlRequestAnnotation: "ss-1",
			},
			lastRetryID:   "req-0",
			lastControlID: "ss-0",
			control:       &courierv1alpha1.ControlRequest{ID: "ss-0", Kind: courierv1alpha1.ControlRequestSoftStop},
			retry:         &courierv1alpha1.RetryRequest{ID: "req-0", State: courierv1alpha1.RetryRequestStateRefused},
		},
		{
			name:        "no request at all",
			annotations: nil,
		},
	}
	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			r := run("r1", "team-a", courierv1alpha1.PhaseRunning, shape.annotations)
			r.Status.Restarts = 2
			r.Status.HeadSHA = "0123456789abcdef0123456789abcdef01234567"
			r.Status.PhaseEnteredAt = &at
			r.Status.ControlRequest = shape.control
			r.Status.RetryRequest = shape.retry
			r.Status.LastRetryRequestID = shape.lastRetryID
			r.Status.LastControlRequestID = shape.lastControlID

			detail := readapi.ProjectRunDetail(r, readapi.Options{Now: at.Time, StaleWindow: 15 * time.Minute})
			wire, err := json.Marshal(detail)
			if err != nil {
				t.Fatalf("marshal projection: %v", err)
			}
			var decoded struct {
				Phase          string `json:"phase"`
				Restarts       int    `json:"restarts"`
				HeadSHA        string `json:"headSHA"`
				PhaseEnteredAt string `json:"phaseEnteredAt"`
				ActionLineage  struct {
					Retry    string `json:"retry"`
					SoftStop string `json:"softStop"`
				} `json:"actionLineage"`
			}
			if err := json.Unmarshal(wire, &decoded); err != nil {
				t.Fatalf("decode projection: %v", err)
			}
			if decoded.ActionLineage.Retry == "" || decoded.ActionLineage.SoftStop == "" {
				t.Fatalf("projected lineage = %+v, want both actions projected", decoded.ActionLineage)
			}
			for _, tc := range []struct {
				action  string
				lineage string
			}{
				{actionRetry, decoded.ActionLineage.Retry},
				{actionSoftStop, decoded.ActionLineage.SoftStop},
			} {
				readSide := precondition.LineageToken(decoded.Phase, decoded.Restarts, decoded.HeadSHA, decoded.PhaseEnteredAt, tc.lineage)
				apiSide := lineagePrecondition(r, tc.action)
				if readSide != apiSide {
					t.Fatalf("%s: read digest %q != API digest %q", tc.action, readSide, apiSide)
				}
			}
		})
	}
}

// TestDelayedDuplicateLineageVsLegacyWire pins which wire refuses the delayed
// duplicate of a superseded request: the legacy attempt token keeps the
// previous behavior, while the versioned lineage token refuses. The difference
// is the lineage alone — the attempt state never moved in either case.
func TestDelayedDuplicateLineageVsLegacyWire(t *testing.T) {
	legacyRun := controlRun("team-a", "r1", map[string]string{courierv1alpha1.SoftStopAnnotation: "ss-b"}, nil)
	legacySrv, _, legacyClient := newTestServer(t, []ctrlclient.Object{legacyRun}, serverOpts{defNS: "team-a"})
	legacyResp := post(t, legacySrv, "/v1/runs/r1/soft-stop",
		`{"requestId":"ss-a","precondition":"`+preconditionOf(t, legacyRun)+`"}`, testToken, "")
	if legacyResp.Code != http.StatusAccepted {
		t.Fatalf("legacy wire status = %d, want 202 (body %s)", legacyResp.Code, legacyResp.Body.String())
	}
	if v, _ := annotationOf(t, legacyClient, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); v != "ss-a" {
		t.Fatalf("legacy wire annotation = %q, want the previous behavior to re-arm ss-a", v)
	}

	versionedRun := controlRun("team-a", "r1", map[string]string{courierv1alpha1.SoftStopAnnotation: "ss-b"}, nil)
	versionedSrv, _, versionedClient := newTestServer(t, []ctrlclient.Object{versionedRun}, serverOpts{defNS: "team-a"})
	versionedResp := post(t, versionedSrv, "/v1/runs/r1/soft-stop",
		`{"requestId":"ss-a","precondition":"`+staleLineagePrecondition(versionedRun, actionSoftStop)+`"}`, testToken, "")
	if versionedResp.Code != http.StatusConflict {
		t.Fatalf("versioned wire status = %d, want 409 (body %s)", versionedResp.Code, versionedResp.Body.String())
	}
	if got := bodyResult(t, versionedResp); got.Reason != reasonStaleTarget {
		t.Fatalf("reason = %q, want stale-target", got.Reason)
	}
	if v, _ := annotationOf(t, versionedClient, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); v != "ss-b" {
		t.Fatalf("versioned wire annotation = %q, want the newer request ss-b left intact", v)
	}
}

// --- record correlation -----------------------------------------------------

// TestSupersedingOmitsPredecessorControlRecord pins that a superseding
// soft-stop's response does not carry the predecessor's control record. The API
// answers before the controller projects the new annotation, so the run still
// holds the prior request's record — here acknowledged — and reporting it as
// this request's state would tell the operator a stop was acknowledged that the
// coordinator has not acknowledged. The record is correlated to the request; a
// predecessor's is not reported.
func TestSupersedingOmitsPredecessorControlRecord(t *testing.T) {
	at := metav1.NewTime(time.Date(2026, 12, 21, 19, 0, 0, 0, time.UTC))
	rec := &courierv1alpha1.ControlRequest{ID: "ss-1", Kind: courierv1alpha1.ControlRequestSoftStop, RequestedAt: at}
	r := controlRun("team-a", "r1", map[string]string{courierv1alpha1.SoftStopAnnotation: "ss-1"}, rec)
	r.Status.ControlRequestAck = &courierv1alpha1.ControlRequestAck{ID: "ss-1", At: at}
	srv, _, _ := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	resp := post(t, srv, "/v1/runs/r1/soft-stop", `{"requestId":"ss-2"}`, testToken, "")
	if resp.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.Code)
	}
	got := bodyResult(t, resp)
	if got.Result != resultSuperseding {
		t.Fatalf("result = %q, want superseding", got.Result)
	}
	if got.Control != nil {
		t.Fatalf("superseding response carried the predecessor's control record: %+v", got.Control)
	}
}

// TestSupersedingOmitsPredecessorRetryRecord pins the same correlation for
// retry: a superseding request does not report the predecessor's durable
// record as its own.
func TestSupersedingOmitsPredecessorRetryRecord(t *testing.T) {
	at := metav1.NewTime(time.Date(2026, 12, 21, 19, 0, 0, 0, time.UTC))
	rec := &courierv1alpha1.RetryRequest{ID: "req-1", State: courierv1alpha1.RetryRequestStateRequested, RequestedAt: at}
	r := retryRun("team-a", "r1", courierv1alpha1.PhaseFailed, map[string]string{courierv1alpha1.RetryAnnotation: "req-1"}, rec)
	srv, _, _ := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-2"}`, testToken, "")
	got := bodyResult(t, resp)
	if got.Result != resultSuperseding {
		t.Fatalf("result = %q, want superseding", got.Result)
	}
	if got.Retry != nil {
		t.Fatalf("superseding response carried the predecessor's retry record: %+v", got.Retry)
	}
}

// --- server failure ---------------------------------------------------------

func TestReadFailure500(t *testing.T) {
	srv, _, _ := newTestServer(t, nil, serverOpts{
		defNS: "team-a",
		intercept: &interceptor.Funcs{Get: func(context.Context, ctrlclient.WithWatch, ctrlclient.ObjectKey, ctrlclient.Object, ...ctrlclient.GetOption) error {
			return errors.New("secret cluster text")
		}},
	})
	resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-1"}`, testToken, "")
	if resp.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", resp.Code)
	}
	if strings.Contains(resp.Body.String(), "secret cluster text") {
		t.Fatal("cluster error text leaked into the response")
	}
}

func TestReadTimeout503(t *testing.T) {
	srv, _, _ := newTestServer(t, nil, serverOpts{
		defNS: "team-a",
		intercept: &interceptor.Funcs{Get: func(context.Context, ctrlclient.WithWatch, ctrlclient.ObjectKey, ctrlclient.Object, ...ctrlclient.GetOption) error {
			return context.DeadlineExceeded
		}},
	})
	resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-1"}`, testToken, "")
	if resp.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", resp.Code)
	}
}

func TestWriteConflict409(t *testing.T) {
	r := run("r1", "team-a", courierv1alpha1.PhaseFailed, nil)
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{
		defNS: "team-a",
		intercept: &interceptor.Funcs{Patch: func(context.Context, ctrlclient.WithWatch, ctrlclient.Object, ctrlclient.Patch, ...ctrlclient.PatchOption) error {
			return conflict()
		}},
	})
	resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-1"}`, testToken, "")
	if resp.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", resp.Code)
	}
	if got := bodyResult(t, resp); got.Result != resultRefused || got.Reason != "conflict" {
		t.Fatalf("result = %+v, want refused/conflict", got)
	}
	if _, ok := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); ok {
		t.Fatal("conflicted write must not persist the annotation")
	}
}

func TestWriteFailure500(t *testing.T) {
	r := run("r1", "team-a", courierv1alpha1.PhaseRunning, nil)
	srv, _, _ := newTestServer(t, []ctrlclient.Object{r}, serverOpts{
		defNS: "team-a",
		intercept: &interceptor.Funcs{Patch: func(context.Context, ctrlclient.WithWatch, ctrlclient.Object, ctrlclient.Patch, ...ctrlclient.PatchOption) error {
			return errors.New("internal boom")
		}},
	})
	resp := post(t, srv, "/v1/runs/r1/soft-stop", `{"requestId":"ss-1"}`, testToken, "")
	if resp.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", resp.Code)
	}
	if strings.Contains(resp.Body.String(), "internal boom") {
		t.Fatal("write error text leaked into the response")
	}
}

// TestWriteFailureAuditBounded proves the audit line carries a bounded
// classification of a write failure and never the raw API-server error text.
func TestWriteFailureAuditBounded(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"generic", errors.New("zz-raw-cluster-detail"), "write-failed"},
		{
			"forbidden",
			k8serrors.NewForbidden(schema.GroupResource{Group: "courier.misospace.dev", Resource: "coderruns"}, "r1", errors.New("zz-raw-forbidden-detail")),
			"write-failed:forbidden",
		},
		{
			"not found",
			k8serrors.NewNotFound(schema.GroupResource{Group: "courier.misospace.dev", Resource: "coderruns"}, "r1"),
			"write-failed:not-found",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := run("r1", "team-a", courierv1alpha1.PhaseRunning, nil)
			srv, lg, _ := newTestServer(t, []ctrlclient.Object{r}, serverOpts{
				defNS: "team-a",
				intercept: &interceptor.Funcs{Patch: func(context.Context, ctrlclient.WithWatch, ctrlclient.Object, ctrlclient.Patch, ...ctrlclient.PatchOption) error {
					return tc.err
				}},
			})
			resp := post(t, srv, "/v1/runs/r1/soft-stop", `{"requestId":"ss-1"}`, testToken, "")
			if resp.Code != http.StatusInternalServerError {
				t.Fatalf("status = %d, want 500", resp.Code)
			}
			entries := lg.all()
			if len(entries) != 1 {
				t.Fatalf("audit entries = %d, want 1", len(entries))
			}
			if detail, _ := entries[0]["detail"].(string); detail != tc.want {
				t.Fatalf("audit detail = %q, want %q", detail, tc.want)
			}
			for key, v := range entries[0] {
				s, ok := v.(string)
				if !ok || !strings.Contains(s, "zz-raw") {
					continue
				}
				t.Fatalf("raw error text leaked into audit field %q: %q", key, s)
			}
		})
	}
}

// --- untrusted payloads -----------------------------------------------------

func TestUntrustedPayloads(t *testing.T) {
	cases := []struct {
		name        string
		body        string
		contentType string
		want        int
	}{
		{"invalid json", `not-json`, "", http.StatusBadRequest},
		{"array", `[]`, "", http.StatusBadRequest},
		{"trailing content", `{"requestId":"req-1"}{"requestId":"req-2"}`, "", http.StatusBadRequest},
		{"trailing closing brace", `{"requestId":"req-1"} }`, "", http.StatusBadRequest},
		{"trailing closing bracket", `{"requestId":"req-1"}]`, "", http.StatusBadRequest},
		{"trailing scalar", `{"requestId":"req-1"} 5`, "", http.StatusBadRequest},
		{"trailing null", `{"requestId":"req-1"} null`, "", http.StatusBadRequest},
		{"unknown field", `{"requestId":"req-1","delete":true}`, "", http.StatusBadRequest},
		{"missing requestId", `{"namespace":"team-a"}`, "", http.StatusBadRequest},
		{"requestId too long", `{"requestId":"` + strings.Repeat("x", 129) + `"}`, "", http.StatusBadRequest},
		{"reason too long", `{"requestId":"req-1","reason":"` + strings.Repeat("y", 281) + `"}`, "", http.StatusBadRequest},
		{"wrong media type", `{"requestId":"req-1"}`, "text/plain", http.StatusUnsupportedMediaType},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := run("r1", "team-a", courierv1alpha1.PhaseFailed, nil)
			srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
			resp := post(t, srv, "/v1/runs/r1/retry", tc.body, testToken, tc.contentType)
			if resp.Code != tc.want {
				t.Fatalf("status = %d, want %d (body %s)", resp.Code, tc.want, resp.Body.String())
			}
			if _, ok := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); ok {
				t.Fatal("rejected payload wrote an annotation")
			}
		})
	}
}

func TestBodyTooLarge413(t *testing.T) {
	r := run("r1", "team-a", courierv1alpha1.PhaseFailed, nil)
	srv, _, _ := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	body := `{"requestId":"req-1","reason":"` + strings.Repeat("a", 9000) + `"}`
	resp := post(t, srv, "/v1/runs/r1/retry", body, testToken, "")
	if resp.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", resp.Code)
	}
}

// --- audit ------------------------------------------------------------------

func TestAuditRecordsIdentityNotToken(t *testing.T) {
	r := run("r1", "team-a", courierv1alpha1.PhaseFailed, nil)
	srv, lg, _ := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-1","actor":"alice","reason":"unblocked deps"}`, testToken, "")
	if resp.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.Code)
	}
	entries := lg.all()
	if len(entries) != 1 {
		t.Fatalf("audit entries = %d, want 1", len(entries))
	}
	e := entries[0]
	if e["_msg"] != "operator action" || e["action"] != "retry" || e["namespace"] != "team-a" || e["run"] != "r1" || e["requestId"] != "req-1" {
		t.Fatalf("audit identity = %+v", e)
	}
	if e["actor"] != "alice" {
		t.Fatalf("audit actor = %v, want alice", e["actor"])
	}
	if e["principal"] != auditPrincipal {
		t.Fatalf("audit principal = %v, want %s", e["principal"], auditPrincipal)
	}
	if httpStatus, _ := e["httpStatus"].(int); httpStatus != http.StatusAccepted {
		t.Fatalf("audit httpStatus = %v, want 202", e["httpStatus"])
	}
	// The bearer token must never appear in any recorded value.
	for _, v := range e {
		if s, ok := v.(string); ok && strings.Contains(s, testToken) {
			t.Fatal("audit log leaked the bearer token")
		}
	}
}

// TestAuditRedactsUntrustedSecrets proves the audit log strips credential
// shapes and the server's own bearer token out of the caller-supplied fields,
// so a confused caller echoing a secret into reason or actor cannot persist it.
func TestAuditRedactsUntrustedSecrets(t *testing.T) {
	r := run("r1", "team-a", courierv1alpha1.PhaseFailed, nil)
	srv, lg, _ := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	patternSecret := "sk-" + strings.Repeat("a", 24)
	body := `{"requestId":"req-1","actor":"` + testToken + `","reason":"use ` + patternSecret + ` and ` + testToken + ` here"}`
	resp := post(t, srv, "/v1/runs/r1/retry", body, testToken, "")
	if resp.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.Code)
	}
	entries := lg.all()
	if len(entries) != 1 {
		t.Fatalf("audit entries = %d, want 1", len(entries))
	}
	e := entries[0]
	for _, field := range []string{"actor", "reason"} {
		v, _ := e[field].(string)
		if !strings.Contains(v, courierlog.RedactedPlaceholder) {
			t.Fatalf("audit %s not redacted: %q", field, v)
		}
		if strings.Contains(v, testToken) || strings.Contains(v, patternSecret) {
			t.Fatalf("audit %s leaked a secret: %q", field, v)
		}
	}
}

// TestAcceptedPreservesPhaseAndRecord checks the API never resurrects a terminal
// run: it writes only the annotation, leaving phase and any status record as
// terminalization left them.
func TestAcceptedPreservesPhaseAndRecord(t *testing.T) {
	r := run("r1", "team-a", courierv1alpha1.PhaseFailed, nil)
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-1"}`, testToken, "")
	if resp.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.Code)
	}
	var got courierv1alpha1.CoderRun
	if err := c.Get(context.Background(), ctrlclient.ObjectKey{Namespace: "team-a", Name: "r1"}, &got); err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status.Phase != courierv1alpha1.PhaseFailed {
		t.Fatalf("phase = %s, must stay Failed", got.Status.Phase)
	}
	if got.Status.RetryRequest != nil {
		t.Fatal("API must not write the controller-owned status record")
	}
}

// TestAuditRedactsTokenSentAsRequestID proves the audit sink never receives
// the bearer token even when the caller sends it as the requestId: every audit
// field rides through the redactor, while a legitimate ID is unchanged.
func TestAuditRedactsTokenSentAsRequestID(t *testing.T) {
	r := run("r1", "team-a", courierv1alpha1.PhaseFailed, nil)
	srv, lg, _ := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"`+testToken+`"}`, testToken, "")
	if resp.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.Code)
	}
	entries := lg.all()
	if len(entries) != 1 {
		t.Fatalf("audit entries = %d, want 1", len(entries))
	}
	e := entries[0]
	if v, _ := e["requestId"].(string); !strings.Contains(v, courierlog.RedactedPlaceholder) {
		t.Fatalf("audit requestId not redacted: %q", v)
	}
	for key, v := range e {
		if s, ok := v.(string); ok && strings.Contains(s, testToken) {
			t.Fatalf("audit field %q leaked the bearer token sent as requestId: %q", key, s)
		}
	}
}

// --- request-ID bounds -------------------------------------------------------

// TestRequestIDBoundsMatchControllerStamps exercises the real multi-byte
// boundary of each action: retry follows the code-point bound its controller
// enforces (validRetryRequestID), soft-stop follows the byte bound
// syncSoftStop applies before stamping. An over-bound value is a 400 shape
// refusal with no annotation — never a write the controller silently skips.
func TestRequestIDBoundsMatchControllerStamps(t *testing.T) {
	for _, tc := range []struct {
		name   string
		action string
		id     string
		want   int
	}{
		{"retry 128 ASCII", actionRetry, strings.Repeat("x", 128), http.StatusAccepted},
		{"retry 129 ASCII", actionRetry, strings.Repeat("x", 129), http.StatusBadRequest},
		{"retry 128 code points multibyte", actionRetry, strings.Repeat("é", 128), http.StatusAccepted},
		{"retry 129 code points multibyte", actionRetry, strings.Repeat("é", 129), http.StatusBadRequest},
		{"soft-stop 128 ASCII", actionSoftStop, strings.Repeat("x", 128), http.StatusAccepted},
		{"soft-stop 129 ASCII", actionSoftStop, strings.Repeat("x", 129), http.StatusBadRequest},
		{"soft-stop 128 bytes multibyte", actionSoftStop, strings.Repeat("é", 64), http.StatusAccepted},
		{"soft-stop 130 bytes multibyte", actionSoftStop, strings.Repeat("é", 65), http.StatusBadRequest},
		{"soft-stop 128 code points multibyte", actionSoftStop, strings.Repeat("é", 128), http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			phase := courierv1alpha1.PhaseFailed
			if tc.action == actionSoftStop {
				phase = courierv1alpha1.PhaseRunning
			}
			r := run("r1", "team-a", phase, nil)
			srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
			resp := post(t, srv, "/v1/runs/r1/"+tc.action, `{"requestId":"`+tc.id+`"}`, testToken, "")
			if resp.Code != tc.want {
				t.Fatalf("status = %d, want %d (body %s)", resp.Code, tc.want, resp.Body.String())
			}
			key := courierv1alpha1.RetryAnnotation
			if tc.action == actionSoftStop {
				key = courierv1alpha1.SoftStopAnnotation
			}
			v, ok := annotationOf(t, c, "team-a", "r1", key)
			if tc.want == http.StatusAccepted {
				if !ok || v != tc.id {
					t.Fatalf("accepted request did not write annotation %q (got %q, ok=%v)", key, v, ok)
				}
			} else if ok {
				t.Fatal("refused request wrote an annotation")
			}
		})
	}
}

// --- rate limit --------------------------------------------------------------

// TestRateLimitShedsExcessActionRequests proves the per-listener temporal
// bound: the burst capacity admits a burst, the next request is a bounded 429
// that touches no cluster, and refilled tokens admit again. Unauthenticated
// requests spend no quota, and /healthz is not limited.
func TestRateLimitShedsExcessActionRequests(t *testing.T) {
	r := run("r1", "team-a", courierv1alpha1.PhaseFailed, nil)
	srv, _, _ := newTestServer(t, []ctrlclient.Object{r}, serverOpts{defNS: "team-a"})
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	srv.limiter = newRateLimiter(actionRatePerSecond, actionRateBurst, func() time.Time { return now })

	if resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-1"}`, "", ""); resp.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401", resp.Code)
	}

	for i := 0; i < actionRateBurst; i++ {
		resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-`+strconv.Itoa(i)+`"}`, testToken, "")
		if resp.Code != http.StatusAccepted {
			t.Fatalf("burst request %d: status = %d, want 202 (body %s)", i, resp.Code, resp.Body.String())
		}
	}
	resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-overflow"}`, testToken, "")
	if resp.Code != http.StatusTooManyRequests {
		t.Fatalf("overflow status = %d, want 429 (body %s)", resp.Code, resp.Body.String())
	}
	if !strings.Contains(resp.Body.String(), rateLimitedMessage) {
		t.Fatalf("429 body = %q, want the fixed rate-limit message", resp.Body.String())
	}

	health := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	hrec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(hrec, health)
	if hrec.Code != http.StatusOK {
		t.Fatalf("healthz status = %d, want 200", hrec.Code)
	}

	// One second of refill accrues actionRatePerSecond tokens, admitting that
	// many more requests before the next shed.
	now = now.Add(time.Second)
	for i := 0; i < actionRatePerSecond; i++ {
		resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-refill-`+strconv.Itoa(i)+`"}`, testToken, "")
		if resp.Code != http.StatusAccepted {
			t.Fatalf("refill request %d: status = %d, want 202 (body %s)", i, resp.Code, resp.Body.String())
		}
	}
	if resp := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-drained"}`, testToken, ""); resp.Code != http.StatusTooManyRequests {
		t.Fatalf("drained status = %d, want 429", resp.Code)
	}
}
