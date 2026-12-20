package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/source"
	"github.com/misospace/courier/internal/source/dispatch"
)

// observationBase is a plain source adapter with no optional capabilities.
type observationBase struct{}

func (s *observationBase) Discover(context.Context) ([]source.WorkItem, error) {
	return nil, nil
}

func (s *observationBase) Claim(context.Context, source.WorkItem) error {
	return nil
}

func (s *observationBase) Release(context.Context, source.WorkItem) error {
	return nil
}

func (s *observationBase) Transition(context.Context, source.WorkItem, source.State) error {
	return nil
}

func (s *observationBase) Resolve(context.Context, source.WorkItem) error {
	return nil
}

// observationRecorder is an observationBase that records the execution
// observations it is given, along with the deadline of each call's context.
type observationRecorder struct {
	observationBase
	observations []source.ExecutionObservation
	err          error
	deadline     time.Time
}

func (s *observationRecorder) ReportExecution(ctx context.Context, obs source.ExecutionObservation) error {
	if d, ok := ctx.Deadline(); ok {
		s.deadline = d
	}
	s.observations = append(s.observations, obs)
	return s.err
}

// observationIdentifierAdapter is an observationRecorder with the optional
// WorkIdentifier capability.
type observationIdentifierAdapter struct {
	observationRecorder
}

func (s *observationIdentifierAdapter) WorkIdentity(workItemID string) string {
	return "identity:" + workItemID
}

func (s *observationRecorder) count() int {
	return len(s.observations)
}

// syncObservationRecorder is an observationRecorder whose append is guarded by
// a mutex, so concurrent publish attempts can be exercised without a data race
// on the recorded slice.
type syncObservationRecorder struct {
	observationBase
	mu           sync.Mutex
	observations []source.ExecutionObservation
	err          error
}

func (s *syncObservationRecorder) ReportExecution(ctx context.Context, obs source.ExecutionObservation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.observations = append(s.observations, obs)
	return s.err
}

func (s *syncObservationRecorder) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.observations)
}

// gatedObservationAdapter blocks one named run's report until released, so a
// test can interleave an in-flight success with a rate-limit deadline set by a
// concurrent failure. The blocked run's report always succeeds when released.
type gatedObservationAdapter struct {
	syncObservationRecorder
	blockOn string
	entered chan struct{}
	release chan struct{}
}

func (s *gatedObservationAdapter) ReportExecution(ctx context.Context, obs source.ExecutionObservation) error {
	if obs.RunName != s.blockOn {
		return s.syncObservationRecorder.ReportExecution(ctx, obs)
	}
	s.entered <- struct{}{}
	<-s.release
	s.mu.Lock()
	s.observations = append(s.observations, obs)
	s.mu.Unlock()
	return nil
}

func observationRun(name, namespace string, phase courierv1alpha1.Phase) *courierv1alpha1.CoderRun {
	return &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, UID: types.UID("uid-" + name)},
		Spec: courierv1alpha1.CoderRunSpec{
			Mode:       courierv1alpha1.ModeResolveIssue,
			Repo:       "acme/widgets",
			Ref:        1,
			Lane:       "lane",
			Source:     "obs",
			WorkItemID: "work-1",
		},
		Status: courierv1alpha1.CoderRunStatus{Phase: phase, PR: "acme/widgets#42"},
	}
}

func observationReconciler(adapters map[string]source.Adapter) *CoderRunReconciler {
	return &CoderRunReconciler{
		Sources: NewSourceRegistry(adapters),
		Now:     func() time.Time { return time.Now().UTC() },
	}
}

// expireObservationGates pushes a run's per-run cooldown and its source's
// aggregate gate into the past, simulating the real-time passage of both
// windows (the 60s per-run cooldown outlasts the 15s pacing gate, so in
// production both have elapsed by the time a retry is due). Entries that do
// not exist are left absent; a source's failure posture is kept, only its
// pacing deadline and rate-limit deadline are moved.
func (r *CoderRunReconciler) expireObservationGates(key, sourceName string) {
	r.obsMu.Lock()
	defer r.obsMu.Unlock()
	if entry, ok := r.obsRetry[key]; ok {
		entry.notBefore = time.Now().Add(-time.Second)
		r.obsRetry[key] = entry
	}
	if throttle, ok := r.obsThrottle[sourceName]; ok {
		throttle.notBefore = time.Now().Add(-time.Second)
		throttle.rateLimitUntil = time.Time{}
		r.obsThrottle[sourceName] = throttle
	}
}

func TestExecutionObservationStateMapping(t *testing.T) {
	tests := []struct {
		phase courierv1alpha1.Phase
		state source.ExecutionState
		ok    bool
	}{
		{"", "", false},
		{courierv1alpha1.PhasePending, "", false},
		{courierv1alpha1.PhaseClaimed, "", false},
		{courierv1alpha1.PhaseRunning, source.ExecutionRunning, true},
		{courierv1alpha1.PhaseVerifying, source.ExecutionVerifying, true},
		{courierv1alpha1.PhaseAwaitingReview, source.ExecutionAwaitingReview, true},
		{courierv1alpha1.PhaseDone, source.ExecutionSucceeded, true},
		{courierv1alpha1.PhaseFailed, source.ExecutionFailed, true},
		{courierv1alpha1.PhaseNeedsHuman, source.ExecutionBlocked, true},
		{courierv1alpha1.PhaseBlockedExternal, source.ExecutionBlockedExternal, true},
		{courierv1alpha1.PhaseHandedOff, source.ExecutionHandedOff, true},
		// An already-done conclusion performs no execution to observe: the close
		// report through the source's own close policy is the settlement, so the
		// run carries no execution observation.
		{courierv1alpha1.PhaseAlreadyDone, "", false},
	}
	for _, tc := range tests {
		state, ok := executionObservationState(tc.phase)
		if state != tc.state || ok != tc.ok {
			t.Errorf("executionObservationState(%q) = (%q, %v), want (%q, %v)",
				tc.phase, state, ok, tc.state, tc.ok)
		}
	}
}

func TestPublishExecutionObservationReportsStateChangesOnly(t *testing.T) {
	adapter := &observationRecorder{}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})
	ctx := context.Background()
	run := observationRun("run1", "default", courierv1alpha1.PhaseRunning)

	r.publishExecutionObservation(ctx, run)
	r.publishExecutionObservation(ctx, run)
	if got := adapter.count(); got != 1 {
		t.Fatalf("reports after running plus same-state re-reconcile = %d, want 1", got)
	}
	if adapter.observations[0].State != source.ExecutionRunning {
		t.Fatalf("first state = %q, want running", adapter.observations[0].State)
	}

	run.Status.Phase = courierv1alpha1.PhaseVerifying
	r.publishExecutionObservation(ctx, run)
	r.publishExecutionObservation(ctx, run)
	if got := adapter.count(); got != 2 {
		t.Fatalf("reports after verifying = %d, want 2", got)
	}
	if adapter.observations[1].State != source.ExecutionVerifying {
		t.Fatalf("second state = %q, want verifying", adapter.observations[1].State)
	}

	run.Status.Phase = courierv1alpha1.PhaseDone
	r.publishExecutionObservation(ctx, run)
	r.publishExecutionObservation(ctx, run)
	if got := adapter.count(); got != 3 {
		t.Fatalf("reports after done = %d, want 3", got)
	}
	if adapter.observations[2].State != source.ExecutionSucceeded {
		t.Fatalf("third state = %q, want succeeded", adapter.observations[2].State)
	}
}

func TestPublishExecutionObservationUnsupportedDegradesSourceOnly(t *testing.T) {
	obs := &observationRecorder{err: source.ErrUnsupportedExecutionObservations}
	other := &observationRecorder{}
	r := observationReconciler(map[string]source.Adapter{"obs": obs, "other": other})
	ctx := context.Background()

	run := observationRun("run1", "default", courierv1alpha1.PhaseRunning)
	r.publishExecutionObservation(ctx, run)
	run.Status.Phase = courierv1alpha1.PhaseVerifying
	r.publishExecutionObservation(ctx, run)
	if got := obs.count(); got != 1 {
		t.Fatalf("reports to a degraded source = %d, want 1 (latched)", got)
	}

	otherRun := observationRun("run2", "default", courierv1alpha1.PhaseRunning)
	otherRun.Spec.Source = "other"
	r.publishExecutionObservation(ctx, otherRun)
	if got := other.count(); got != 1 {
		t.Fatalf("reports to the second source = %d, want 1 (unaffected)", got)
	}
}

// TestPublishExecutionObservationTransientFailureCooldown pins the bounded
// retry policy: a failed report costs at most one attempt per run per cooldown
// window, the window holds back only a repeat of the exact attempt (UID and
// state) whose report failed, a UID or state change always bypasses it, and a
// successful report clears it.
func TestPublishExecutionObservationTransientFailureCooldown(t *testing.T) {
	adapter := &observationRecorder{}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})
	ctx := context.Background()

	first := observationRun("run1", "default", courierv1alpha1.PhaseRunning)
	snap := first.DeepCopy()
	r.publishExecutionObservation(ctx, first)
	if !reflect.DeepEqual(first, snap) {
		t.Fatal("run mutated by a publish")
	}
	if adapter.count() != 1 || adapter.observations[0].State != source.ExecutionRunning {
		t.Fatalf("initial report = %d (state %q), want 1 (running)",
			adapter.count(), adapter.observations[0].State)
	}

	// A recreated run is a new attempt: its same-state report fails.
	recreated := observationRun("run1", "default", courierv1alpha1.PhaseRunning)
	recreated.UID = types.UID("uid-run1-recreated")
	adapter.err = errors.New("source unavailable")
	snap = recreated.DeepCopy()
	r.publishExecutionObservation(ctx, recreated)
	if !reflect.DeepEqual(recreated, snap) {
		t.Fatal("run mutated by a failed publish")
	}
	if adapter.count() != 2 {
		t.Fatalf("reports after recreation = %d, want 2", adapter.count())
	}

	// The failed report's cooldown suppresses the next repeat in the window.
	r.publishExecutionObservation(ctx, recreated)
	if adapter.count() != 2 {
		t.Fatalf("reports within the cooldown window = %d, want 2 (suppressed)", adapter.count())
	}

	// After the window passes, the repeat is attempted again — and fails.
	key := observationKey("default", "run1")
	r.expireObservationGates(key, "obs")
	r.publishExecutionObservation(ctx, recreated)
	if adapter.count() != 3 {
		t.Fatalf("reports after the window = %d, want 3", adapter.count())
	}

	// A real state change is not held by the run's per-run cooldown — the
	// cooldown names the failed (UID, state) pair — but the source's aggregate
	// gate holds it while the source is failing, so the attempt is paced, not
	// skipped forever.
	recreated.Status.Phase = courierv1alpha1.PhaseVerifying
	r.publishExecutionObservation(ctx, recreated)
	if adapter.count() != 3 {
		t.Fatalf("reports after a state change while the source is failing = %d, want 3 (the aggregate gate paces it)", adapter.count())
	}

	// Once the source gate elapses, the state change is delivered: the old
	// pair's cooldown never held it, so only the aggregate gate explained the
	// wait.
	r.expireObservationGates(key, "obs")
	r.publishExecutionObservation(ctx, recreated)
	if adapter.count() != 4 {
		t.Fatalf("reports after the gate elapses = %d, want 4 (the state change bypassed the per-run cooldown)", adapter.count())
	}

	// The bypassed state's own failure now holds its window: a repeat of the
	// same failed (UID, state) pair is throttled, so a wedged endpoint cannot
	// spend one bounded attempt per reconcile on the run's new state.
	r.publishExecutionObservation(ctx, recreated)
	if adapter.count() != 4 {
		t.Fatalf("repeats of the failed verifying report = %d, want 4 (the failed pair is throttled)", adapter.count())
	}

	// Once the window passes and the endpoint recovers, the verifying state is
	// reported and the window clears.
	r.expireObservationGates(key, "obs")
	adapter.err = nil
	snap = recreated.DeepCopy()
	r.publishExecutionObservation(ctx, recreated)
	if !reflect.DeepEqual(recreated, snap) {
		t.Fatal("run mutated by a publish")
	}
	if adapter.count() != 5 {
		t.Fatalf("reports after recovery = %d, want 5", adapter.count())
	}
	if adapter.observations[4].State != source.ExecutionVerifying {
		t.Fatalf("recovered state = %q, want verifying", adapter.observations[4].State)
	}
	r.obsMu.Lock()
	_, hasRetry := r.obsRetry[key]
	r.obsMu.Unlock()
	if hasRetry {
		t.Fatal("a successful report must clear the run's failure window")
	}
}

// TestPublishExecutionObservationRecreatedAttemptReportsSameState pins the
// stale-marker fix: a recreated run (same namespace/name, new UID) is a new
// attempt and must report even when it coalesces into the same state its
// predecessor already reported in this process.
func TestPublishExecutionObservationRecreatedAttemptReportsSameState(t *testing.T) {
	adapter := &observationRecorder{}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})
	ctx := context.Background()

	r.publishExecutionObservation(ctx, observationRun("run1", "default", courierv1alpha1.PhaseRunning))
	recreated := observationRun("run1", "default", courierv1alpha1.PhaseRunning)
	recreated.UID = types.UID("uid-run1-recreated")
	r.publishExecutionObservation(ctx, recreated)

	if got := adapter.count(); got != 2 {
		t.Fatalf("reports for a recreated attempt in the same state = %d, want 2 (a UID change never dedupes)", got)
	}
	if adapter.observations[1].RunUID != "uid-run1-recreated" {
		t.Fatalf("recreated RunUID = %q, want uid-run1-recreated", adapter.observations[1].RunUID)
	}
}

func TestPublishExecutionObservationAdapterWithoutObserver(t *testing.T) {
	r := observationReconciler(map[string]source.Adapter{"test": &admissionSource{}})
	run := observationRun("run1", "default", courierv1alpha1.PhaseRunning)
	run.Spec.Source = "test"
	r.publishExecutionObservation(context.Background(), run)

	r.obsMu.Lock()
	_, hasLast := r.obsLast[observationKey("default", "run1")]
	_, hasRetry := r.obsRetry[observationKey("default", "run1")]
	degraded := r.obsDegraded["test"]
	r.obsMu.Unlock()
	if hasLast || hasRetry || degraded {
		t.Fatalf("no-observer adapter left state (last=%v, retry=%v, degraded=%v), want none",
			hasLast, hasRetry, degraded)
	}
}

func TestPublishExecutionObservationWorkIdentity(t *testing.T) {
	ctx := context.Background()

	plain := &observationRecorder{}
	r := observationReconciler(map[string]source.Adapter{"obs": plain})
	run := observationRun("run1", "default", courierv1alpha1.PhaseRunning)
	r.publishExecutionObservation(ctx, run)
	if got := plain.observations[0].WorkIdentity; got != "work-1" {
		t.Fatalf("WorkIdentity without identifier = %q, want the work item ID", got)
	}
	if got := plain.observations[0].WorkItemID; got != "work-1" {
		t.Fatalf("WorkItemID = %q, want work-1", got)
	}

	identified := &observationIdentifierAdapter{}
	r = observationReconciler(map[string]source.Adapter{"obs": identified})
	run = observationRun("run2", "default", courierv1alpha1.PhaseRunning)
	r.publishExecutionObservation(ctx, run)
	if got := identified.observations[0].WorkIdentity; got != "identity:work-1" {
		t.Fatalf("WorkIdentity with identifier = %q, want identity:work-1", got)
	}
}

// TestRestartExecutionObservationRepublishes pins that a fresh reconciler —
// the shape of a process restart, with no process-local memory — re-publishes
// the run's current observation, which converges server-side because reports
// are idempotent current-state upserts.
func TestRestartExecutionObservationRepublishes(t *testing.T) {
	adapter := &observationRecorder{}
	ctx := context.Background()
	run := observationRun("run1", "default", courierv1alpha1.PhaseRunning)

	first := observationReconciler(map[string]source.Adapter{"obs": adapter})
	first.publishExecutionObservation(ctx, run)
	if adapter.count() != 1 {
		t.Fatalf("reports from the first process = %d, want 1", adapter.count())
	}

	restarted := observationReconciler(map[string]source.Adapter{"obs": adapter})
	restarted.publishExecutionObservation(ctx, run)
	if adapter.count() != 2 {
		t.Fatalf("reports after a restart = %d, want 2 (re-published)", adapter.count())
	}
	if adapter.observations[1].State != source.ExecutionRunning {
		t.Fatalf("re-published state = %q, want running", adapter.observations[1].State)
	}
}

// TestRetainedRunReObservationRepublishesBoundedCredentialFreeWorkRef pins that
// a retained run whose spec holds the raw token-bearing work ID is re-observed
// after a process restart and every wire body carries the same bounded,
// credential-free work reference — never the hand-out token or the raw ID.
func TestRetainedRunReObservationRepublishesBoundedCredentialFreeWorkRef(t *testing.T) {
	var captured []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/agent-work/observations" {
			t.Errorf("unexpected Dispatch request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
			return
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode observation body: %v", err)
		}
		captured = append(captured, body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client, err := dispatch.NewClient(server.URL, "courier-test", "dispatch-token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	adapter := dispatch.NewAdapter(client)

	rawWorkID := dispatch.EncodeWorkID(dispatch.Task{
		Type:        "followup-pr",
		PullRequest: &dispatch.PullRequest{Repo: "acme/widgets", Number: 42},
		PRFixItem:   &dispatch.PRFixItem{ID: "item-7", Generation: 1, HandoutToken: "handout-secret-never-send"},
	})
	run := observationRun("run1", "default", courierv1alpha1.PhaseRunning)
	run.Spec.Source = "dispatch"
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Spec.WorkItemID = rawWorkID

	ctx := context.Background()
	first := observationReconciler(map[string]source.Adapter{"dispatch": adapter})
	first.publishExecutionObservation(ctx, run)

	restarted := observationReconciler(map[string]source.Adapter{"dispatch": adapter})
	restarted.publishExecutionObservation(ctx, run)

	if len(captured) != 2 {
		t.Fatalf("captured observation bodies = %d, want 2", len(captured))
	}

	const wantRef = "followup-pr/acme/widgets#42/item-7@1"
	for i, body := range captured {
		work, _ := body["work"].(map[string]any)
		if work == nil {
			t.Fatalf("body %d has no work object: %#v", i, body)
		}
		if got := work["itemId"]; got != wantRef {
			t.Errorf("body %d work.itemId = %v, want %q", i, got, wantRef)
		}
		if got := work["identity"]; got != wantRef {
			t.Errorf("body %d work.identity = %v, want %q", i, got, wantRef)
		}
		if got := work["type"]; got != "followup-pr" {
			t.Errorf("body %d work.type = %v, want followup-pr", i, got)
		}
		key, _ := body["idempotencyKey"].(string)
		if !strings.HasPrefix(key, "execution/uid-run1/running/") {
			t.Errorf("body %d idempotencyKey = %q, want prefix execution/uid-run1/running/", i, key)
		}
		wire, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body %d: %v", i, err)
		}
		if strings.Contains(string(wire), "handout-secret-never-send") {
			t.Errorf("body %d leaked the hand-out token", i)
		}
		if strings.Contains(string(wire), rawWorkID) {
			t.Errorf("body %d leaked the raw encoded work ID", i)
		}
	}

	firstWork, _ := captured[0]["work"].(map[string]any)
	secondWork, _ := captured[1]["work"].(map[string]any)
	if firstWork == nil || secondWork == nil {
		t.Fatal("captured bodies missing their work objects")
	}
	if firstWork["itemId"] != secondWork["itemId"] {
		t.Errorf("itemId across the restart = %v vs %v, want equal",
			firstWork["itemId"], secondWork["itemId"])
	}
}

func TestForgetExecutionObservationClearsState(t *testing.T) {
	adapter := &observationRecorder{}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})
	ctx := context.Background()
	run := observationRun("run1", "default", courierv1alpha1.PhaseRunning)

	r.publishExecutionObservation(ctx, run)
	r.publishExecutionObservation(ctx, run)
	if got := adapter.count(); got != 1 {
		t.Fatalf("reports before forget = %d, want 1", got)
	}

	// A recreated run with the same name must re-report once its predecessor
	// is deleted.
	r.forgetExecutionObservation(types.NamespacedName{Namespace: "default", Name: "run1"})
	recreated := observationRun("run1", "default", courierv1alpha1.PhaseRunning)
	r.publishExecutionObservation(ctx, recreated)
	if got := adapter.count(); got != 2 {
		t.Fatalf("reports after delete plus recreate = %d, want 2", got)
	}
}

func TestPublishExecutionObservationFields(t *testing.T) {
	adapter := &observationRecorder{}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})
	run := observationRun("run1", "default", courierv1alpha1.PhaseAwaitingReview)

	r.publishExecutionObservation(context.Background(), run)
	if got := adapter.count(); got != 1 {
		t.Fatalf("reports = %d, want 1", got)
	}
	if adapter.deadline.IsZero() {
		t.Fatal("ReportExecution did not receive a bounded context")
	}
	// The attempt's deadline must be within one timeout from now: it bounds
	// this single attempt, not the retry policy.
	if elapsed := time.Since(adapter.deadline); elapsed > executionObservationTimeout {
		t.Errorf("deadline is %v from now, want within %v", elapsed, executionObservationTimeout)
	}
	obs := adapter.observations[0]
	if obs.RunUID != "uid-run1" {
		t.Errorf("RunUID = %q, want uid-run1", obs.RunUID)
	}
	if obs.RunNamespace != "default" || obs.RunName != "run1" {
		t.Errorf("RunNamespace/RunName = %q/%q, want default/run1", obs.RunNamespace, obs.RunName)
	}
	if obs.WorkItemID != "work-1" {
		t.Errorf("WorkItemID = %q, want work-1", obs.WorkItemID)
	}
	if obs.Mode != "resolve-issue" {
		t.Errorf("Mode = %q, want resolve-issue", obs.Mode)
	}
	if obs.Source != "obs" {
		t.Errorf("Source = %q, want obs", obs.Source)
	}
	if obs.State != source.ExecutionAwaitingReview {
		t.Errorf("State = %q, want awaiting-review", obs.State)
	}
	if obs.PR != "acme/widgets#42" {
		t.Errorf("PR = %q, want acme/widgets#42", obs.PR)
	}
	if obs.ObservedAt.IsZero() {
		t.Error("ObservedAt is zero")
	}
}

// TestReconcileOutcomeInvarianceUnderExecutionObservationFailure drives the
// real Reconcile through the fake-client harness: a parked AwaitingReview run
// with no settled LifecycleReported condition deterministically returns no
// result and no error. The only difference between the two setups is the
// adapter's ExecutionObserver capability — the failing setup pays the bounded
// telemetry attempt. The lifecycle outcome must equal the no-observer setup's:
// the run stays parked, no error appears, and the failing setup's only
// permitted difference is the bounded observation-only wake its pending
// report schedules (#1018).
func TestReconcileOutcomeInvarianceUnderExecutionObservationFailure(t *testing.T) {
	ctx := context.Background()
	name := "obs-invariant-run"

	mkRun := func() *courierv1alpha1.CoderRun {
		run := admissionRun(name, "lane", courierv1alpha1.PhaseAwaitingReview)
		run.UID = types.UID("uid-obs-invariant")
		return run
	}

	plain := phaseClient(t, mkRun())
	plainReconciler := observationReconciler(map[string]source.Adapter{"test": &observationBase{}})
	plainReconciler.Client = plain
	plainResult, plainErr := plainReconciler.Reconcile(ctx, admissionRequest(name))

	failing := &observationRecorder{err: errors.New("observation endpoint wedged")}
	failingClient := phaseClient(t, mkRun())
	failingReconciler := observationReconciler(map[string]source.Adapter{"test": failing})
	failingReconciler.Client = failingClient
	failingResult, failingErr := failingReconciler.Reconcile(ctx, admissionRequest(name))

	if failing.count() != 1 {
		t.Fatalf("failing observer attempted %d times, want 1 (the failure path must be exercised)",
			failing.count())
	}
	if plainErr != nil || failingErr != nil {
		t.Fatalf("Reconcile returned errors: plain=%v, failing=%v", plainErr, failingErr)
	}
	if plainResult != (ctrl.Result{}) {
		t.Fatalf("parked awaiting-review run reconciled to %+v, want no result", plainResult)
	}
	// The failing setup may add exactly one bounded observation-only wake;
	// nothing else may change, and the wake never exceeds the observation
	// retry bound. The zeroed-wake comparison pins the remaining fields,
	// including the deprecated immediate-requeue flag, without naming it.
	plainShape, failingShape := plainResult, failingResult
	plainShape.RequeueAfter, failingShape.RequeueAfter = 0, 0
	if plainShape != failingShape {
		t.Fatalf("Reconcile result changed with a failing observer: %+v vs %+v",
			plainResult, failingResult)
	}
	if failingResult.RequeueAfter > executionObservationRetryDelay {
		t.Fatalf("failing observer woke at %+v, later than the observation retry bound %v",
			failingResult, executionObservationRetryDelay)
	}
	// The lifecycle outcome is identical: both runs stay parked.
	var plainStored, failingStored courierv1alpha1.CoderRun
	if err := plainReconciler.Get(ctx, admissionKey(name), &plainStored); err != nil {
		t.Fatalf("Get() plain run: %v", err)
	}
	if err := failingReconciler.Get(ctx, admissionKey(name), &failingStored); err != nil {
		t.Fatalf("Get() failing run: %v", err)
	}
	if plainStored.Status.Phase != failingStored.Status.Phase {
		t.Fatalf("phase changed with a failing observer: %q vs %q",
			plainStored.Status.Phase, failingStored.Status.Phase)
	}
}

// TestPublishExecutionObservationAggregateRetryBound pins the connector-wide
// bound (#1018): with many retained runs whose reports the source permanently
// rejects, the aggregate gate paces the cold-start burst and the retries to one
// bounded attempt per window across the whole connector — not one per run — so
// a permanent rejection cannot recreate the retry storm that trips source rate
// limits. The first attempt of each run still goes out; the rest wait the
// pacing window.
func TestPublishExecutionObservationAggregateRetryBound(t *testing.T) {
	adapter := &observationRecorder{err: fmt.Errorf("dispatch: %w", source.ErrPermanentRefusal)}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})
	ctx := context.Background()

	const runs = 10
	runList := make([]*courierv1alpha1.CoderRun, 0, runs)
	for i := 0; i < runs; i++ {
		run := observationRun(fmt.Sprintf("run%d", i), "default", courierv1alpha1.PhaseRunning)
		runList = append(runList, run)
		r.publishExecutionObservation(ctx, run)
	}
	// The cold-start burst is bounded: the first attempt fires, and the
	// aggregate gate holds the remaining nine for the pacing window, so a
	// permanent rejection across many retained runs cannot recreate the retry
	// storm — including right after a restart, when every run re-publishes.
	if adapter.count() != 1 {
		t.Fatalf("cold-start attempts = %d, want 1 (the aggregate gate bounds the burst)", adapter.count())
	}

	// Every per-run window and the source gate are now due. Re-publish all ten:
	// the aggregate gate paces the retries to one per window, so exactly one
	// retry is attempted and the rest are held — the bounded aggregate rate.
	for _, run := range runList {
		r.expireObservationGates(observationKey(run.Namespace, run.Name), "obs")
	}
	before := adapter.count()
	for _, run := range runList {
		r.publishExecutionObservation(ctx, run)
	}
	if got := adapter.count() - before; got != 1 {
		t.Fatalf("paced retries across %d runs = %d, want 1 (the aggregate gate allows one per window)", runs, got)
	}
}

// TestPublishExecutionObservationStateChangeBypassesPerRunCooldownNotSourceGate
// pins the split the aggregate gate must keep: a genuine state change is not
// held by the run's per-run rejection cooldown (it names the failed pair), but
// it IS held by the source's aggregate gate while the source is failing —
// bounded by the pacing window, never skipped forever.
func TestPublishExecutionObservationStateChangeBypassesPerRunCooldownNotSourceGate(t *testing.T) {
	adapter := &observationRecorder{err: errors.New("source unavailable")}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})
	ctx := context.Background()
	run := observationRun("run1", "default", courierv1alpha1.PhaseRunning)

	r.publishExecutionObservation(ctx, run)
	if adapter.count() != 1 {
		t.Fatalf("attempts after the first failure = %d, want 1", adapter.count())
	}

	// The state change is not held by the run's per-run cooldown — the failed
	// pair was (run1, running) — but the source gate holds it while the source
	// is failing.
	run.Status.Phase = courierv1alpha1.PhaseVerifying
	r.publishExecutionObservation(ctx, run)
	if adapter.count() != 1 {
		t.Fatalf("attempts after a state change while failing = %d, want 1 (the aggregate gate paces it)", adapter.count())
	}

	// Once the pacing window elapses, the state change is delivered: the
	// per-run cooldown never held it.
	r.expireObservationGates(observationKey("default", "run1"), "obs")
	r.publishExecutionObservation(ctx, run)
	if adapter.count() != 2 {
		t.Fatalf("attempts after the gate elapses = %d, want 2 (the state change bypassed the per-run cooldown)", adapter.count())
	}
	if adapter.observations[1].State != source.ExecutionVerifying {
		t.Fatalf("state-change state = %q, want verifying", adapter.observations[1].State)
	}
}

// TestPublishExecutionObservationPermanentRejectionBacksOff pins the permanent
// payload-rejection class: a 400-class refusal sets the long permanent cooldown
// instead of the transient window, so a broken payload is not retried at the
// transient rate forever. A corrected payload or a state change still recovers
// (the state-change bypass is pinned elsewhere).
func TestPublishExecutionObservationPermanentRejectionBacksOff(t *testing.T) {
	adapter := &observationRecorder{err: fmt.Errorf("dispatch: %w", source.ErrPermanentRefusal)}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})
	ctx := context.Background()
	run := observationRun("run1", "default", courierv1alpha1.PhaseRunning)

	r.publishExecutionObservation(ctx, run)
	if adapter.count() != 1 {
		t.Fatalf("attempts = %d, want 1", adapter.count())
	}
	r.obsMu.Lock()
	entry, ok := r.obsRetry[observationKey("default", "run1")]
	r.obsMu.Unlock()
	if !ok {
		t.Fatal("a permanent rejection must record a per-run cooldown")
	}
	cooldown := entry.notBefore.Sub(time.Now())
	if cooldown <= executionObservationRetryDelay {
		t.Fatalf("permanent-rejection cooldown = %v, want longer than the transient %v",
			cooldown, executionObservationRetryDelay)
	}
	if cooldown > executionObservationPermanentRejectionDelay+time.Second {
		t.Fatalf("permanent-rejection cooldown = %v, want about %v",
			cooldown, executionObservationPermanentRejectionDelay)
	}
}

// TestPublishExecutionObservationHonorsRetryAfter pins that an authoritative
// Retry-After hint from the source sets the per-run cooldown: the server's
// guidance is honored instead of a guessed window.
func TestPublishExecutionObservationHonorsRetryAfter(t *testing.T) {
	hint := 5 * time.Minute
	adapter := &observationRecorder{err: &source.ObservationRetryAfter{
		Err:        errors.New("dispatch: rate limited"),
		RetryAfter: hint,
	}}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})
	ctx := context.Background()
	run := observationRun("run1", "default", courierv1alpha1.PhaseRunning)

	r.publishExecutionObservation(ctx, run)
	r.obsMu.Lock()
	entry, ok := r.obsRetry[observationKey("default", "run1")]
	r.obsMu.Unlock()
	if !ok {
		t.Fatal("a rate-limited report must record a per-run cooldown")
	}
	cooldown := entry.notBefore.Sub(time.Now())
	if cooldown > hint || cooldown < hint-30*time.Second {
		t.Fatalf("retry-after cooldown = %v, want about %v", cooldown, hint)
	}
}

// TestPublishExecutionObservationRecoveryDeliversLatestState pins that the
// retry bounding never silently drops a run's state: while the source is down a
// run advances through states — each held by the aggregate gate, coalesced to
// the run's current phase — and once the source recovers and the window
// elapses, the run's latest eligible state — not a stale one — is delivered.
func TestPublishExecutionObservationRecoveryDeliversLatestState(t *testing.T) {
	adapter := &observationRecorder{err: errors.New("source unavailable")}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})
	ctx := context.Background()
	run := observationRun("run1", "default", courierv1alpha1.PhaseRunning)

	r.publishExecutionObservation(ctx, run)
	run.Status.Phase = courierv1alpha1.PhaseVerifying
	r.publishExecutionObservation(ctx, run)
	run.Status.Phase = courierv1alpha1.PhaseAwaitingReview
	r.publishExecutionObservation(ctx, run)
	if adapter.count() != 1 {
		t.Fatalf("attempts during the outage = %d, want 1 (the aggregate gate coalesces the run's state changes)", adapter.count())
	}

	adapter.err = nil
	r.expireObservationGates(observationKey("default", "run1"), "obs")
	r.publishExecutionObservation(ctx, run)
	if adapter.count() != 2 {
		t.Fatalf("attempts after recovery = %d, want 2", adapter.count())
	}
	if got := adapter.observations[1].State; got != source.ExecutionAwaitingReview {
		t.Fatalf("recovered state = %q, want awaiting-review (the latest eligible state)", got)
	}
}

// TestPublishExecutionObservationRestartBoundsRepublishBurst pins the restart
// bound (#1018): a fresh reconciler — the shape of a process restart, with no
// process-local memory — re-publishes every retained run, and a source that is
// failing must not receive the whole retained set at once. The first
// re-publication fires; the aggregate gate holds the rest for the pacing
// window, so the re-publish cannot become the retry storm the bound exists to
// prevent.
func TestPublishExecutionObservationRestartBoundsRepublishBurst(t *testing.T) {
	adapter := &observationRecorder{err: fmt.Errorf("dispatch: %w", source.ErrPermanentRefusal)}
	ctx := context.Background()

	const runs = 10
	restarted := observationReconciler(map[string]source.Adapter{"obs": adapter})
	for i := 0; i < runs; i++ {
		restarted.publishExecutionObservation(ctx, observationRun(fmt.Sprintf("run%d", i), "default", courierv1alpha1.PhaseRunning))
	}
	if adapter.count() != 1 {
		t.Fatalf("re-publications after a restart = %d, want 1 (the aggregate gate bounds the burst)", adapter.count())
	}

	// After the pacing window elapses, the next re-publication is allowed —
	// one per window across the whole connector.
	restarted.expireObservationGates(observationKey("default", "run0"), "obs")
	restarted.publishExecutionObservation(ctx, observationRun("run0", "default", courierv1alpha1.PhaseRunning))
	if adapter.count() != 2 {
		t.Fatalf("re-publications after the window = %d, want 2 (one per pacing window)", adapter.count())
	}
}

// coldStartProbeAdapter blocks the first report it receives until released
// and records every report that reaches it, so a test can hold a cold-start
// probe in flight against an empty throttle map and count how many concurrent
// first attempts pass the gate before any response returns.
type coldStartProbeAdapter struct {
	observationBase
	mu           sync.Mutex
	started      int
	observations []source.ExecutionObservation
	entered      chan struct{}
	release      chan struct{}
}

func (s *coldStartProbeAdapter) ReportExecution(ctx context.Context, obs source.ExecutionObservation) error {
	s.mu.Lock()
	s.started++
	first := s.started == 1
	s.mu.Unlock()
	if first {
		s.entered <- struct{}{}
		<-s.release
	}
	s.mu.Lock()
	s.observations = append(s.observations, obs)
	s.mu.Unlock()
	return nil
}

func (s *coldStartProbeAdapter) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.observations)
}

func (s *coldStartProbeAdapter) startedCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.started
}

// TestPublishExecutionObservationConcurrentColdStartSerializes pins the
// cold-start bound against a real cold start (#1018): the process has
// restarted, the throttle map is empty, and every retained run's first
// attempt races for a source nothing has probed yet. The single probe slot
// reserves before any I/O, so exactly one attempt is in flight while the
// probe is blocked; the rest are held without I/O, each with a bounded wake,
// and a held run's next publish proceeds once the source is known-healthy.
func TestPublishExecutionObservationConcurrentColdStartSerializes(t *testing.T) {
	ctx := context.Background()
	const attempts = 8
	adapter := &coldStartProbeAdapter{
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})

	// All attempts start against the empty map; which goroutine wins the
	// probe slot is not deterministic, so every attempt is a first attempt.
	wakes := make([]time.Time, attempts)
	ends := make([]time.Time, attempts)
	finished := make(chan struct{}, attempts)
	for i := 0; i < attempts; i++ {
		go func(i int) {
			wakes[i] = r.publishExecutionObservation(ctx, observationRun(fmt.Sprintf("run%d", i), "default", courierv1alpha1.PhaseRunning))
			ends[i] = time.Now()
			finished <- struct{}{}
		}(i)
	}

	// The probe is in flight. Every other attempt must have returned without
	// reaching the endpoint: under the old gate they would all race through
	// before the probe's response, which is the burst this bound prevents.
	<-adapter.entered
	for i := 1; i < attempts; i++ {
		select {
		case <-finished:
		case <-time.After(10 * time.Second):
			t.Fatal("an attempt did not return while the cold-start probe was in flight")
		}
	}
	if got := adapter.startedCount(); got != 1 {
		t.Fatalf("attempts reaching the endpoint while the probe is in flight = %d, want 1", got)
	}

	// Release the probe: it delivered, so exactly one attempt reached the
	// endpoint and the other seven were held with bounded wakes.
	close(adapter.release)
	<-finished
	if got := adapter.count(); got != 1 {
		t.Fatalf("attempts after the probe resolved = %d, want 1", got)
	}
	for i := 0; i < attempts; i++ {
		if wakes[i].IsZero() {
			continue // the probe delivered: nothing pending
		}
		if wakes[i].After(ends[i].Add(executionObservationTimeout)) {
			t.Fatalf("held attempt %d woke at %v, later than the probe's bound %v", i, wakes[i], ends[i].Add(executionObservationTimeout))
		}
	}

	// A held run's next publish proceeds: the source is known-healthy, so
	// the probe slot is not re-taken and delivery converges.
	r.publishExecutionObservation(ctx, observationRun("run8", "default", courierv1alpha1.PhaseRunning))
	if got := adapter.count(); got != 2 {
		t.Fatalf("attempts after a held run re-publishes = %d, want 2", got)
	}
}

// TestPublishExecutionObservationStaleProbeSlotReclaims pins the
// abandoned-slot bound: a probe whose attempt never returns — for example a
// panic recovered above Reconcile — leaves the slot set with no outcome. Past
// its own deadline the slot is abandoned, and the next attempt reclaims it
// instead of being held forever by a stale reservation whose computed wake is
// already in the past (a 1s requeue loop that never reaches the endpoint).
func TestPublishExecutionObservationStaleProbeSlotReclaims(t *testing.T) {
	ctx := context.Background()
	adapter := &coldStartProbeAdapter{
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})

	// The first attempt reserves the probe slot and blocks in flight; its
	// outcome stays unrun while the reclaim is exercised.
	probeWake := make(chan time.Time, 1)
	go func() {
		probeWake <- r.publishExecutionObservation(ctx, observationRun("runA", "default", courierv1alpha1.PhaseRunning))
	}()
	<-adapter.entered

	// Age the slot past its own deadline without resolving it.
	r.obsMu.Lock()
	throttle := r.obsThrottle["obs"]
	throttle.probeStartedAt = time.Now().Add(-executionObservationTimeout - time.Second)
	r.obsThrottle["obs"] = throttle
	r.obsMu.Unlock()

	// The next attempt reclaims the abandoned slot and delivers.
	wake := r.publishExecutionObservation(ctx, observationRun("runB", "default", courierv1alpha1.PhaseRunning))
	if !wake.IsZero() {
		t.Fatalf("reclaiming attempt returned pending wake %v, want zero (delivered)", wake)
	}
	if got := adapter.startedCount(); got != 2 {
		t.Fatalf("attempts reaching the endpoint = %d, want 2 (the reclaimed probe delivered)", got)
	}

	// Let the stuck attempt finish: both outcomes resolve and the slot stays
	// free for the known-healthy source.
	close(adapter.release)
	if got := <-probeWake; !got.IsZero() {
		t.Fatalf("stuck probe returned wake %v, want zero (delivered)", got)
	}
	r.obsMu.Lock()
	probing := r.obsThrottle["obs"].probing
	r.obsMu.Unlock()
	if probing {
		t.Fatal("probe slot still held after both attempts resolved")
	}
}

// TestPublishExecutionObservationSharedRateLimitGate pins that an
// authoritative Retry-After hint is honored at the shared source gate, not
// merely on the run the hint arrived for: while the server's guidance is
// unexpired, every other run's attempt — fresh pairs included — waits it out.
func TestPublishExecutionObservationSharedRateLimitGate(t *testing.T) {
	hint := 2 * time.Minute
	adapter := &observationRecorder{err: &source.ObservationRetryAfter{
		Err:        errors.New("dispatch: rate limited"),
		RetryAfter: hint,
	}}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})
	ctx := context.Background()

	r.publishExecutionObservation(ctx, observationRun("run1", "default", courierv1alpha1.PhaseRunning))
	if adapter.count() != 1 {
		t.Fatalf("attempts = %d, want 1", adapter.count())
	}

	// A fresh run's first report waits out the server's guidance at the shared
	// gate: the hint is source-wide, not per run.
	r.publishExecutionObservation(ctx, observationRun("run2", "default", courierv1alpha1.PhaseRunning))
	if adapter.count() != 1 {
		t.Fatalf("attempts for a fresh run under the rate limit = %d, want 1 (the shared gate honors the hint)", adapter.count())
	}

	// Once the guidance elapses, the fresh run proceeds.
	r.expireObservationGates(observationKey("default", "run2"), "obs")
	r.publishExecutionObservation(ctx, observationRun("run2", "default", courierv1alpha1.PhaseRunning))
	if adapter.count() != 2 {
		t.Fatalf("attempts after the guidance elapses = %d, want 2", adapter.count())
	}
}

// TestPublishExecutionObservationSuccessPreservesRateLimitDeadline pins that a
// successful report clears the source's failure posture but does not erase an
// unexpired server rate-limit deadline: an in-flight success that lands while
// the guidance is pending must not release the connector's next attempts.
func TestPublishExecutionObservationSuccessPreservesRateLimitDeadline(t *testing.T) {
	hint := 2 * time.Minute
	adapter := &gatedObservationAdapter{
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
		blockOn: "runB",
	}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})
	ctx := context.Background()

	// Establish the source as known-healthy first: the cold-start probe slot
	// serializes first attempts for an unprobed source, so the in-flight
	// success below starts from a proven-reachable source, exactly as it
	// would mid-session.
	r.publishExecutionObservation(ctx, observationRun("run0", "default", courierv1alpha1.PhaseRunning))
	if adapter.count() != 1 {
		t.Fatalf("attempts = %d, want 1 (the establishing report)", adapter.count())
	}

	// runB's report is in flight (past its gate check) when runA's rate limit
	// lands: the success must not erase the unexpired deadline.
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.publishExecutionObservation(ctx, observationRun("runB", "default", courierv1alpha1.PhaseRunning))
	}()
	<-adapter.entered

	adapter.err = &source.ObservationRetryAfter{
		Err:        errors.New("dispatch: rate limited"),
		RetryAfter: hint,
	}
	r.publishExecutionObservation(ctx, observationRun("runA", "default", courierv1alpha1.PhaseRunning))
	if adapter.count() != 2 {
		t.Fatalf("attempts = %d, want 2 (runA's rate-limited failure)", adapter.count())
	}

	close(adapter.release)
	<-done
	if adapter.count() != 3 {
		t.Fatalf("attempts = %d, want 3 (runB's in-flight success)", adapter.count())
	}

	// The success cleared the failure posture but preserved the unexpired
	// rate-limit deadline: the next fresh run still waits it out.
	r.publishExecutionObservation(ctx, observationRun("runC", "default", courierv1alpha1.PhaseRunning))
	if adapter.count() != 3 {
		t.Fatalf("attempts after the preserved deadline = %d, want 3 (the success did not erase the rate limit)", adapter.count())
	}
}

// TestPublishExecutionObservationSharedTransientGate pins that a transient
// failure (5xx, transport) enters the source's failure posture and paces every
// other run's attempt — fresh pairs included — to the pacing window, so a
// wedged endpoint cannot be hammered across the connector.
func TestPublishExecutionObservationSharedTransientGate(t *testing.T) {
	adapter := &observationRecorder{err: errors.New("dispatch: 503 service unavailable")}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})
	ctx := context.Background()

	r.publishExecutionObservation(ctx, observationRun("run1", "default", courierv1alpha1.PhaseRunning))
	if adapter.count() != 1 {
		t.Fatalf("attempts = %d, want 1", adapter.count())
	}

	r.publishExecutionObservation(ctx, observationRun("run2", "default", courierv1alpha1.PhaseRunning))
	if adapter.count() != 1 {
		t.Fatalf("attempts for a fresh run under the transient gate = %d, want 1 (the shared gate paces it)", adapter.count())
	}

	r.expireObservationGates(observationKey("default", "run2"), "obs")
	r.publishExecutionObservation(ctx, observationRun("run2", "default", courierv1alpha1.PhaseRunning))
	if adapter.count() != 2 {
		t.Fatalf("attempts after the pacing window = %d, want 2", adapter.count())
	}
}

// TestPublishExecutionObservationMixedRecoveryDeliversLatestState pins that a
// source recovering from a shared failure delivers each run's latest state
// without pacing the recovery: one run's success clears the source's failure
// posture, so the other run's next attempt proceeds immediately instead of
// waiting the pacing window again.
func TestPublishExecutionObservationMixedRecoveryDeliversLatestState(t *testing.T) {
	adapter := &observationRecorder{err: errors.New("source unavailable")}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})
	ctx := context.Background()

	r.publishExecutionObservation(ctx, observationRun("run1", "default", courierv1alpha1.PhaseRunning))
	r.publishExecutionObservation(ctx, observationRun("run2", "default", courierv1alpha1.PhaseRunning))
	if adapter.count() != 1 {
		t.Fatalf("attempts during the outage = %d, want 1 (the aggregate gate holds run2)", adapter.count())
	}

	// run1 recovers and its report succeeds: the failure posture clears.
	adapter.err = nil
	r.expireObservationGates(observationKey("default", "run1"), "obs")
	r.publishExecutionObservation(ctx, observationRun("run1", "default", courierv1alpha1.PhaseRunning))
	if adapter.count() != 2 {
		t.Fatalf("attempts after run1 recovers = %d, want 2", adapter.count())
	}

	// run2's next attempt proceeds without waiting another pacing window: the
	// posture cleared, so recovery is not paced.
	r.publishExecutionObservation(ctx, observationRun("run2", "default", courierv1alpha1.PhaseRunning))
	if adapter.count() != 3 {
		t.Fatalf("attempts for run2 after recovery = %d, want 3 (recovery is not paced)", adapter.count())
	}
}

// TestReconcileDeliversLatestObservationAfterSuppression proves the
// production wake for a suppressed observation on a quiet AwaitingReview run:
// the rate-limited report sets the source's shared guidance deadline, and the
// reconcile's own result schedules one bounded observation-only wake at it —
// the run has no other wake until a human merges the PR or its lifecycle
// cadence acts. When the guidance elapses and the source recovers, that wake
// delivers the run's latest state through the real Reconcile, not a
// hand-called publish, and the delivered state ends the wake.
func TestReconcileDeliversLatestObservationAfterSuppression(t *testing.T) {
	ctx := context.Background()
	name := "obs-suppressed-run"
	mkRun := func() *courierv1alpha1.CoderRun {
		run := admissionRun(name, "lane", courierv1alpha1.PhaseAwaitingReview)
		run.UID = types.UID("uid-obs-suppressed")
		return run
	}

	hint := 2 * time.Minute
	adapter := &observationRecorder{err: &source.ObservationRetryAfter{
		Err:        errors.New("dispatch: rate limited"),
		RetryAfter: hint,
	}}
	client := phaseClient(t, mkRun())
	reconciler := observationReconciler(map[string]source.Adapter{"test": adapter})
	reconciler.Client = client

	// First wake: the report is rate-limited, so the run's observation is
	// suppressed by the server's guidance. Reconcile still succeeds —
	// observations never gate the lifecycle — but its result is the
	// production wake: one bounded requeue no later than the guidance.
	result, err := reconciler.Reconcile(ctx, admissionRequest(name))
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if adapter.count() != 1 {
		t.Fatalf("observation attempts = %d, want 1", adapter.count())
	}
	if result.RequeueAfter <= 0 || result.RequeueAfter > hint {
		t.Fatalf("quiet run with a rate-limited observation reconciled to %+v, want a bounded observation wake no later than the %v guidance", result, hint)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Get(ctx, admissionKey(name), &stored); err != nil {
		t.Fatalf("Get() after the suppressed wake: %v", err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseAwaitingReview {
		t.Fatalf("phase = %q, want awaiting-review (the wake is observation-only)", stored.Status.Phase)
	}

	// The guidance elapses and the source recovers; the scheduled wake fires
	// and delivers the run's current state through the real reconcile path.
	adapter.err = nil
	reconciler.expireObservationGates(observationKey(admissionNamespace, name), "test")
	result, err = reconciler.Reconcile(ctx, admissionRequest(name))
	if err != nil {
		t.Fatalf("Reconcile() after recovery: %v", err)
	}
	if adapter.count() != 2 {
		t.Fatalf("observation attempts after recovery = %d, want 2", adapter.count())
	}
	if got := adapter.observations[1].State; got != source.ExecutionAwaitingReview {
		t.Fatalf("re-published state = %q, want awaiting-review", got)
	}
	// The delivered state is deduped, so nothing is pending and the
	// observation adds no further wake.
	if result.RequeueAfter != 0 {
		t.Fatalf("reconciled to %+v after delivery, want no observation wake", result)
	}
}

// TestReconcileSchedulesBoundedObservationWakePerQuietPhase proves the
// production wake exists for every retained quiet phase (#1018): a quiet run
// has no lifecycle work left, so its only wake would be retention's remainder
// — days out for NeedsHuman — or no timer at all for HandedOff and
// BlockedExternal. With a pending observation the reconcile schedules one
// bounded observation-only wake instead, and the run's phase is unchanged:
// the wake delivers observations, it never holds the lifecycle.
func TestReconcileSchedulesBoundedObservationWakePerQuietPhase(t *testing.T) {
	ctx := context.Background()
	phases := []courierv1alpha1.Phase{
		courierv1alpha1.PhaseAwaitingReview,
		courierv1alpha1.PhaseHandedOff,
		courierv1alpha1.PhaseNeedsHuman,
		courierv1alpha1.PhaseFailed,
		courierv1alpha1.PhaseBlockedExternal,
		courierv1alpha1.PhaseDone,
	}
	for i, phase := range phases {
		t.Run(fmt.Sprintf("phase_%d", i), func(t *testing.T) {
			name := fmt.Sprintf("obs-wake-phase-%d", i)
			mkRun := func() *courierv1alpha1.CoderRun {
				run := admissionRun(name, "lane", phase)
				run.UID = types.UID(fmt.Sprintf("uid-obs-wake-%d", i))
				return run
			}

			adapter := &observationRecorder{err: errors.New("observation endpoint wedged")}
			client := phaseClient(t, mkRun())
			reconciler := observationReconciler(map[string]source.Adapter{"test": adapter})
			reconciler.Client = client

			result, err := reconciler.Reconcile(ctx, admissionRequest(name))
			if err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			if adapter.count() != 1 {
				t.Fatalf("observation attempts = %d, want 1 (the failure path must be exercised)", adapter.count())
			}
			if result.RequeueAfter <= 0 || result.RequeueAfter > executionObservationRetryDelay {
				t.Fatalf("quiet %s run with a pending observation reconciled to %+v, want a bounded observation wake", phase, result)
			}
			var stored courierv1alpha1.CoderRun
			if err := reconciler.Get(ctx, admissionKey(name), &stored); err != nil {
				t.Fatalf("Get() after the wake: %v", err)
			}
			if stored.Status.Phase != phase {
				t.Fatalf("phase = %q, want %q (the wake is observation-only)", stored.Status.Phase, phase)
			}
		})
	}
}

// TestReconcileOutcomeInvarianceAcrossPhases extends the invariance property
// across the phases that carry an execution observation. A failing observation
// endpoint never changes the lifecycle outcome, so it never blocks claim,
// source settlement, active work, or safe retention (misospace/courier#1018):
// the run stays in its phase, the requeue flag and error presence are
// unchanged, and the only permitted difference is the bounded
// observation-only wake a quiet phase's pending report schedules — which never
// lengthens an existing wake.
func TestReconcileOutcomeInvarianceAcrossPhases(t *testing.T) {
	ctx := context.Background()
	phases := []courierv1alpha1.Phase{
		courierv1alpha1.PhaseRunning,
		courierv1alpha1.PhaseVerifying,
		courierv1alpha1.PhaseAwaitingReview,
		courierv1alpha1.PhaseDone,
		courierv1alpha1.PhaseFailed,
	}
	for i, phase := range phases {
		t.Run(fmt.Sprintf("phase_%d", i), func(t *testing.T) {
			name := fmt.Sprintf("obs-invariant-phase-%d", i)
			mkRun := func() *courierv1alpha1.CoderRun {
				run := admissionRun(name, "lane", phase)
				run.UID = types.UID(fmt.Sprintf("uid-obs-invariant-%d", i))
				return run
			}

			plainClient := phaseClient(t, mkRun())
			plainReconciler := observationReconciler(map[string]source.Adapter{"test": &observationBase{}})
			plainReconciler.Client = plainClient
			plainResult, plainErr := plainReconciler.Reconcile(ctx, admissionRequest(name))

			failing := &observationRecorder{err: errors.New("observation endpoint wedged")}
			failingClient := phaseClient(t, mkRun())
			failingReconciler := observationReconciler(map[string]source.Adapter{"test": failing})
			failingReconciler.Client = failingClient
			failingResult, failingErr := failingReconciler.Reconcile(ctx, admissionRequest(name))

			if failing.count() != 1 {
				t.Fatalf("failing observer attempted %d times, want 1 (the failure path must be exercised)", failing.count())
			}
			// Only the wake may differ; the zeroed comparison pins the rest,
			// including the deprecated immediate-requeue flag.
			plainShape, failingShape := plainResult, failingResult
			plainShape.RequeueAfter, failingShape.RequeueAfter = 0, 0
			if plainShape != failingShape {
				t.Fatalf("Reconcile result changed with a failing observer: %+v vs %+v", plainResult, failingResult)
			}
			// The observation wake never lengthens a wake: where the plain
			// setup asked for a timer, the failing setup's is no later;
			// where it asked for none, the only permitted addition is a
			// bounded observation-only wake.
			if plainResult.RequeueAfter == 0 {
				if failingResult.RequeueAfter > executionObservationRetryDelay {
					t.Fatalf("failing observer woke at %+v beyond the observation bound, plain result %+v", failingResult, plainResult)
				}
			} else if failingResult.RequeueAfter > plainResult.RequeueAfter {
				t.Fatalf("Reconcile requeue lengthened with a failing observer: %+v vs %+v", plainResult, failingResult)
			}
			if (plainErr == nil) != (failingErr == nil) {
				t.Fatalf("Reconcile error presence changed with a failing observer: %v vs %v", plainErr, failingErr)
			}
			// The lifecycle outcome is identical: both runs keep their phase.
			var plainStored, failingStored courierv1alpha1.CoderRun
			if err := plainReconciler.Get(ctx, admissionKey(name), &plainStored); err != nil {
				t.Fatalf("Get() plain run: %v", err)
			}
			if err := failingReconciler.Get(ctx, admissionKey(name), &failingStored); err != nil {
				t.Fatalf("Get() failing run: %v", err)
			}
			if plainStored.Status.Phase != failingStored.Status.Phase {
				t.Fatalf("phase changed with a failing observer: %q vs %q", plainStored.Status.Phase, failingStored.Status.Phase)
			}
		})
	}
}
