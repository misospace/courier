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
// telemetry attempt — and its Reconcile outcome must equal the no-observer
// setup's.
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
	if !reflect.DeepEqual(plainResult, failingResult) {
		t.Fatalf("Reconcile result changed with a failing observer: %v vs %v",
			plainResult, failingResult)
	}
	if plainErr != nil || failingErr != nil {
		t.Fatalf("Reconcile returned errors: plain=%v, failing=%v", plainErr, failingErr)
	}
	if plainResult != (ctrl.Result{}) {
		t.Fatalf("parked awaiting-review run reconciled to %+v, want no result", plainResult)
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

// TestPublishExecutionObservationConcurrentColdStartSerializes pins the
// atomic reservation: when the pacing window elapses and several attempts for
// the same source are due at once, the gate reserves the slot before any I/O,
// so exactly one attempt proceeds per window instead of all racing through.
func TestPublishExecutionObservationConcurrentColdStartSerializes(t *testing.T) {
	adapter := &syncObservationRecorder{err: errors.New("source unavailable")}
	r := observationReconciler(map[string]source.Adapter{"obs": adapter})
	ctx := context.Background()

	// Establish the failure posture, then let the pacing window elapse.
	r.publishExecutionObservation(ctx, observationRun("run0", "default", courierv1alpha1.PhaseRunning))
	r.expireObservationGates(observationKey("default", "run0"), "obs")

	const attempts = 8
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 1; i <= attempts; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			r.publishExecutionObservation(ctx, observationRun(fmt.Sprintf("run%d", i), "default", courierv1alpha1.PhaseRunning))
		}(i)
	}
	close(start)
	wg.Wait()

	if adapter.count() != 2 {
		t.Fatalf("concurrent attempts = %d, want 2 (one established + one reserved per window)", adapter.count())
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
	if adapter.count() != 1 {
		t.Fatalf("attempts = %d, want 1 (runA's rate-limited failure)", adapter.count())
	}

	close(adapter.release)
	<-done
	if adapter.count() != 2 {
		t.Fatalf("attempts = %d, want 2 (runB's in-flight success)", adapter.count())
	}

	// The success cleared the failure posture but preserved the unexpired
	// rate-limit deadline: the next fresh run still waits it out.
	r.publishExecutionObservation(ctx, observationRun("runC", "default", courierv1alpha1.PhaseRunning))
	if adapter.count() != 2 {
		t.Fatalf("attempts after the preserved deadline = %d, want 2 (the success did not erase the rate limit)", adapter.count())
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

// TestReconcileDeliversLatestObservationAfterSuppression verifies eventual
// latest-eligible-state delivery through the existing reconcile path: a run
// whose observation was suppressed during an outage keeps its phase (no
// lifecycle gate, no retention hold), and a later reconcile wake — the shape
// the run's existing bounded cadence produces — delivers the run's current
// state through the real Reconcile, not a hand-called publish.
func TestReconcileDeliversLatestObservationAfterSuppression(t *testing.T) {
	ctx := context.Background()
	name := "obs-suppressed-run"
	mkRun := func() *courierv1alpha1.CoderRun {
		run := admissionRun(name, "lane", courierv1alpha1.PhaseAwaitingReview)
		run.UID = types.UID("uid-obs-suppressed")
		return run
	}

	adapter := &observationRecorder{err: errors.New("observation endpoint wedged")}
	client := phaseClient(t, mkRun())
	reconciler := observationReconciler(map[string]source.Adapter{"test": adapter})
	reconciler.Client = client

	// First wake: the observation fails; the run stays AwaitingReview with no
	// error and no result — observations never gate the lifecycle.
	if _, err := reconciler.Reconcile(ctx, admissionRequest(name)); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if adapter.count() != 1 {
		t.Fatalf("observation attempts = %d, want 1", adapter.count())
	}

	// The source recovers and the cooldown elapses (the run's existing wake
	// cadence outlasts it): the next reconcile delivers the run's current
	// state.
	adapter.err = nil
	reconciler.expireObservationGates(observationKey("default", name), "test")
	if _, err := reconciler.Reconcile(ctx, admissionRequest(name)); err != nil {
		t.Fatalf("Reconcile() after recovery: %v", err)
	}
	if adapter.count() != 2 {
		t.Fatalf("observation attempts after recovery = %d, want 2", adapter.count())
	}
	if got := adapter.observations[1].State; got != source.ExecutionAwaitingReview {
		t.Fatalf("re-published state = %q, want awaiting-review", got)
	}
}

// TestReconcileOutcomeInvarianceAcrossPhases extends the invariance property
// across the phases that carry an execution observation. A failing observation
// endpoint never changes what Reconcile does next, so it never blocks claim,
// source settlement, active work, or safe retention (misospace/courier#1018):
// observation is published ahead of every other Reconcile step and is
// fire-and-forget — it returns nothing, mutates no run, and requeues nothing.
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
			// The two Reconciles run sequentially against independent clients, so
			// a time-based requeue can differ by wall-clock noise. A real
			// observation-induced change would alter the requeue decision itself,
			// not just its sub-second timing, so compare the decision with a
			// generous tolerance.
			if plainResult.Requeue != failingResult.Requeue {
				t.Fatalf("Reconcile requeue flag changed with a failing observer: %+v vs %+v", plainResult, failingResult)
			}
			drift := plainResult.RequeueAfter - failingResult.RequeueAfter
			if drift < 0 {
				drift = -drift
			}
			if drift > 5*time.Second {
				t.Fatalf("Reconcile result changed with a failing observer: %+v vs %+v", plainResult, failingResult)
			}
			if (plainErr == nil) != (failingErr == nil) {
				t.Fatalf("Reconcile error presence changed with a failing observer: %v vs %v", plainErr, failingErr)
			}
		})
	}
}
