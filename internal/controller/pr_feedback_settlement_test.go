package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/forge"
	"github.com/misospace/courier/internal/source"
	"github.com/misospace/courier/internal/status"
)

// The evidence-gated no-change settlement (#1025, #1225): a declared no-change
// on an open, green fix-pr pull request settles AwaitingReview with the
// source's already-addressed result only on a positive resolved forge reading.
// A reading that is not a verified resolution is never a human decision:
// standing actionable feedback is reported as unresolved work returned for
// repair, and a forge state that could not be read — or no resolver at all —
// is an operational failure. Every non-settling reading ends Failed with the
// failed result and the in-progress state, so the item returns to the source's
// queue under its own attempt policy; NeedsHuman stays reserved for an
// explicit question. A read that never completed transiently is not in this
// table: it keeps the verification wait, pinned by
// TestDeclaredNoChangeSettleTransientReadKeepsVerificationWait.
func TestDeclaredNoChangeSettlesOnlyOnResolvedForgeEvidence(t *testing.T) {
	const evidence = "forge list-reviews: 1 approval(s) and no outstanding changes-requested decision on head abc; 2 review(s) observed"
	const unresolvedEvidence = "forge list-reviews: 1 reviewer(s) hold a changes-requested decision on head abc; 1 review(s) observed"
	tests := []struct {
		name              string
		resolver          PRFeedbackResolver
		wantPhase         courierv1alpha1.Phase
		wantResult        source.Result
		wantState         source.State
		wantEvidence      string
		wantErrorContains string
	}{
		{
			name: "resolved reading settles already-addressed",
			resolver: PRFeedbackResolverFunc(func(_ context.Context, repo string, number int, headSHA string, _ PRFeedbackNotices) (PRFeedbackEvidence, error) {
				if repo != "acme/widgets" || number != 42 || headSHA != "abc" {
					t.Errorf("resolver read %q #%d head %q, want acme/widgets #42 head abc", repo, number, headSHA)
				}
				return PRFeedbackEvidence{Verdict: PRFeedbackResolved, Evidence: evidence}, nil
			}),
			wantPhase:    courierv1alpha1.PhaseAwaitingReview,
			wantResult:   source.ResultAlreadyAddressed,
			wantState:    source.StateInReview,
			wantEvidence: evidence,
		},
		{
			name: "unresolved reading returns the item for repair",
			resolver: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
				return PRFeedbackEvidence{Verdict: PRFeedbackUnresolved, Evidence: unresolvedEvidence}, nil
			}),
			wantPhase:         courierv1alpha1.PhaseFailed,
			wantResult:        source.ResultFailed,
			wantState:         source.StateInProgress,
			wantErrorContains: unresolvedEvidence,
		},
		{
			name: "newer Courier decision notice ends as no progress",
			resolver: PRFeedbackResolverFunc(func(_ context.Context, repo string, _ int, headSHA string, _ PRFeedbackNotices) (PRFeedbackEvidence, error) {
				return feedbackWithDecisionNotice(repo, headSHA), nil
			}),
			wantPhase:  courierv1alpha1.PhaseFailed,
			wantResult: source.ResultFailed,
			wantState:  source.StateInProgress,
		},
		{
			name: "unknown reading ends as no progress",
			resolver: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
				return PRFeedbackEvidence{Verdict: PRFeedbackUnknown, Evidence: "forge list-reviews: no review decision on head abc; 1 review(s) observed; only an approved review decision settles resolution"}, nil
			}),
			wantPhase:  courierv1alpha1.PhaseFailed,
			wantResult: source.ResultFailed,
			wantState:  source.StateInProgress,
		},
		{
			name: "failed read ends as an operational failure",
			resolver: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
				return PRFeedbackEvidence{}, errors.New("forge list-reviews unavailable")
			}),
			wantPhase:         courierv1alpha1.PhaseFailed,
			wantResult:        source.ResultFailed,
			wantState:         source.StateInProgress,
			wantErrorContains: "could not be read",
		},
		{
			name:              "no resolver ends as an operational failure",
			resolver:          nil,
			wantPhase:         courierv1alpha1.PhaseFailed,
			wantResult:        source.ResultFailed,
			wantState:         source.StateInProgress,
			wantErrorContains: "could not be read",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			item := &admissionSource{}
			run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
			run.Spec.Mode = courierv1alpha1.ModeFixPR
			run.Status.DeclaredNoChange = true
			client := phaseClient(t, run)
			reconciler := &CoderRunReconciler{
				Client:       client,
				Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
				StatusWriter: status.KubePatchWriter{Client: client},
				Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
				PRFeedback:   tt.resolver,
			}
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("first Reconcile() error = %v", err)
			}
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("second Reconcile() error = %v", err)
			}
			var updated courierv1alpha1.CoderRun
			if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
				t.Fatalf("get run: %v", err)
			}
			if updated.Status.Phase != tt.wantPhase {
				t.Fatalf("phase = %q, want %s", updated.Status.Phase, tt.wantPhase)
			}
			if len(item.reports) != 1 {
				t.Fatalf("reports = %#v, want exactly one", item.reports)
			}
			report := item.reports[0]
			if report.Result != tt.wantResult {
				t.Fatalf("report result = %q, want %q", report.Result, tt.wantResult)
			}
			if report.State != tt.wantState {
				t.Fatalf("report state = %q, want %q", report.State, tt.wantState)
			}
			if report.PR != "42" {
				t.Fatalf("report PR = %q, want the carried PR 42", report.PR)
			}
			if report.Evidence != tt.wantEvidence {
				t.Fatalf("report evidence = %q, want %q", report.Evidence, tt.wantEvidence)
			}
			if tt.wantErrorContains != "" && !strings.Contains(report.Error, tt.wantErrorContains) {
				t.Fatalf("report error = %q, want it to contain %q", report.Error, tt.wantErrorContains)
			}
			cond := apimeta.FindStatusCondition(updated.Status.Conditions, lifecycleReportedCondition)
			if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != lifecycleReportPublishedReason {
				t.Fatalf("LifecycleReported = %#v, want True/Published after the successful report", cond)
			}
		})
	}
}

// A forge read that never completed at the first settlement observed nothing:
// the coordinator exited before Verifying, which reserves no worker capacity,
// so the wake retries the read alone — the run keeps its verification wait,
// publishes no report, and settles on a later wake once a fresh read confirms
// resolution, all within the same run and inside the bounded retry window
// (#1089). The first incomplete read anchors the window; later incomplete
// reads keep it. A permanent read failure ends as an operational failure
// instead: the "failed read" and "no resolver" table cases above pin it.
func TestDeclaredNoChangeSettleTransientReadKeepsVerificationWait(t *testing.T) {
	item := &admissionSource{}
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	client := phaseClient(t, run)
	const resolvedEvidence = "forge list-reviews: 1 approval(s) and no outstanding changes-requested decision on head abc; 2 review(s) observed"
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	reads := 0
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: status.KubePatchWriter{Client: client},
		Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
		PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
			reads++
			if reads <= 2 {
				return PRFeedbackEvidence{}, transientResolutionError{}
			}
			return PRFeedbackEvidence{Verdict: PRFeedbackResolved, Evidence: resolvedEvidence}, nil
		}),
		Now: func() time.Time { return now },
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("first Reconcile() error = %v", err)
	}
	result, err := reconciler.Reconcile(context.Background(), admissionRequest("run"))
	if err != nil {
		t.Fatalf("transient settle Reconcile() error = %v", err)
	}
	if result.RequeueAfter != observationRequeueDelay {
		t.Fatalf("RequeueAfter = %v, want %v to keep the verification wait", result.RequeueAfter, observationRequeueDelay)
	}
	var waiting courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &waiting); err != nil {
		t.Fatalf("get run after a transient settle read: %v", err)
	}
	if waiting.Status.Phase != courierv1alpha1.PhaseVerifying {
		t.Fatalf("phase = %q, want the run to keep its verification wait across a transient read", waiting.Status.Phase)
	}
	if waiting.Status.NoChangeSettleRetrySince == nil || !waiting.Status.NoChangeSettleRetrySince.Time.Equal(now) {
		t.Fatalf("NoChangeSettleRetrySince = %#v, want the first incomplete read to anchor the retry window at %v", waiting.Status.NoChangeSettleRetrySince, now)
	}
	if len(item.reports) != 0 {
		t.Fatalf("reports = %#v, want none while the verification wait holds", item.reports)
	}
	result, err = reconciler.Reconcile(context.Background(), admissionRequest("run"))
	if err != nil {
		t.Fatalf("second transient settle Reconcile() error = %v", err)
	}
	if result.RequeueAfter != observationRequeueDelay {
		t.Fatalf("RequeueAfter = %v, want %v to keep the verification wait", result.RequeueAfter, observationRequeueDelay)
	}
	if err := client.Get(context.Background(), admissionKey("run"), &waiting); err != nil {
		t.Fatalf("get run after the second transient settle read: %v", err)
	}
	if waiting.Status.NoChangeSettleRetrySince == nil || !waiting.Status.NoChangeSettleRetrySince.Time.Equal(now) {
		t.Fatalf("NoChangeSettleRetrySince = %#v, want the window anchored at the first incomplete read, not reset", waiting.Status.NoChangeSettleRetrySince)
	}
	if len(item.reports) != 0 {
		t.Fatalf("reports = %#v, want none while the verification wait holds", item.reports)
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("recovery wake Reconcile() error = %v", err)
	}
	var settled courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &settled); err != nil {
		t.Fatalf("get run after the recovery wake: %v", err)
	}
	if settled.Status.Phase != courierv1alpha1.PhaseAwaitingReview {
		t.Fatalf("phase = %q, want the same run to settle AwaitingReview once the read recovers", settled.Status.Phase)
	}
	if len(item.reports) != 1 || item.reports[0].Result != source.ResultAlreadyAddressed || item.reports[0].Evidence != resolvedEvidence {
		t.Fatalf("reports = %#v, want one already-addressed report carrying the fresh evidence", item.reports)
	}
}

// A review endpoint that keeps failing transiently exhausts the bounded retry
// window: the run keeps its verification wait inside the window, then ends as
// an operational failure once the window passes without a completed read — a
// terminal outcome an explicit retry can reach, instead of a non-terminal run
// pinning its source item indefinitely — and never publishes an unverified
// claim (#1136 review, #1225).
func TestDeclaredNoChangeSettleTransientReadBoundedFailsOperational(t *testing.T) {
	item := &admissionSource{}
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	client := phaseClient(t, run)
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	reads := 0
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: status.KubePatchWriter{Client: client},
		Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
		PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
			reads++
			return PRFeedbackEvidence{}, transientResolutionError{}
		}),
		Now: func() time.Time { return now },
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("first Reconcile() error = %v", err)
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("transient settle Reconcile() error = %v", err)
	}
	// Inside the window: the wait keeps holding and nothing publishes.
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("in-window transient settle Reconcile() error = %v", err)
	}
	var waiting courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &waiting); err != nil {
		t.Fatalf("get run inside the retry window: %v", err)
	}
	if waiting.Status.Phase != courierv1alpha1.PhaseVerifying {
		t.Fatalf("phase = %q, want the run to keep its verification wait inside the window", waiting.Status.Phase)
	}
	if waiting.Status.NoChangeSettleRetrySince == nil || !waiting.Status.NoChangeSettleRetrySince.Time.Equal(now) {
		t.Fatalf("NoChangeSettleRetrySince = %#v, want the window anchored at the first incomplete read", waiting.Status.NoChangeSettleRetrySince)
	}
	if len(item.reports) != 0 {
		t.Fatalf("reports = %#v, want none while the verification wait holds", item.reports)
	}
	// The window passes without a completed read: the next wake ends the run
	// as an operational failure.
	now = now.Add(noChangeSettleRetryBound)
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("post-bound transient settle Reconcile() error = %v", err)
	}
	var parked courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &parked); err != nil {
		t.Fatalf("get run after the exhausted window: %v", err)
	}
	if parked.Status.Phase != courierv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want an exhausted window to end as an operational failure", parked.Status.Phase)
	}
	if len(item.reports) != 1 {
		t.Fatalf("reports = %#v, want exactly one failure report", item.reports)
	}
	if item.reports[0].Result != source.ResultFailed || item.reports[0].State != source.StateInProgress {
		t.Fatalf("report = %#v, want a failed in-progress report, never an unverified already-addressed claim", item.reports[0])
	}
	if !strings.Contains(item.reports[0].Error, "retry window") {
		t.Fatalf("report error = %q, want it to name the exhausted retry window", item.reports[0].Error)
	}
	// The ending is terminal: later wakes never read again and never re-report.
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("post-ending Reconcile() error = %v", err)
	}
	if reads != 3 {
		t.Fatalf("reads = %d, want exactly the three wakes before the ending", reads)
	}
	if len(item.reports) != 1 {
		t.Fatalf("reports = %#v, want the failure reported exactly once", item.reports)
	}
}

// The anchored retry window bounds every verification wait, not only the
// retry-read path: once a transient settle read anchored the window, checks
// that rerun and stay pending cannot requeue the run past the bound — the
// exhausted window ends as an operational failure instead of pinning the
// source item (#1136 review, #1225).
func TestDeclaredNoChangeRetryWindowBoundsPendingCIWake(t *testing.T) {
	item := &admissionSource{}
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	client := phaseClient(t, run)
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	pendingChecks := PRObservation{PR: "42", Head: "abc", Checks: []CheckObservation{{Name: "check-a", State: CheckStatePending}}}
	observer := &stepWorldObserver{steps: []PRObservation{
		greenObservation("abc", "check-a"),
		greenObservation("abc", "check-a"),
		pendingChecks,
	}}
	reads := 0
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: status.KubePatchWriter{Client: client},
		Observer:     observer,
		PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
			reads++
			return PRFeedbackEvidence{}, transientResolutionError{}
		}),
		Now: func() time.Time { return now },
	}
	// The first wake records the green candidate; the second settles onto the
	// transient read and anchors the retry window.
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("first Reconcile() error = %v", err)
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("anchoring settle Reconcile() error = %v", err)
	}
	// Inside the window: the pending wake keeps the verification wait.
	result, err := reconciler.Reconcile(context.Background(), admissionRequest("run"))
	if err != nil {
		t.Fatalf("in-window pending Reconcile() error = %v", err)
	}
	if result.RequeueAfter != observationRequeueDelay {
		t.Fatalf("RequeueAfter = %v, want %v to keep the verification wait", result.RequeueAfter, observationRequeueDelay)
	}
	var waiting courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &waiting); err != nil {
		t.Fatalf("get run inside the retry window: %v", err)
	}
	if waiting.Status.Phase != courierv1alpha1.PhaseVerifying {
		t.Fatalf("phase = %q, want the run to keep its verification wait inside the window", waiting.Status.Phase)
	}
	if len(item.reports) != 0 {
		t.Fatalf("reports = %#v, want none while the verification wait holds", item.reports)
	}
	// The window passes without a completed settlement: the pending wake ends
	// the run as an operational failure.
	now = now.Add(noChangeSettleRetryBound)
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("post-bound pending Reconcile() error = %v", err)
	}
	var parked courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &parked); err != nil {
		t.Fatalf("get run after the exhausted window: %v", err)
	}
	if parked.Status.Phase != courierv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want an exhausted window to end as an operational failure", parked.Status.Phase)
	}
	if len(item.reports) != 1 {
		t.Fatalf("reports = %#v, want exactly one failure report", item.reports)
	}
	if item.reports[0].Result != source.ResultFailed || item.reports[0].State != source.StateInProgress {
		t.Fatalf("report = %#v, want a failed in-progress report, never an unverified claim", item.reports[0])
	}
	if !strings.Contains(item.reports[0].Error, "retry window") {
		t.Fatalf("report error = %q, want it to name the exhausted retry window", item.reports[0].Error)
	}
	// The ending is terminal: later wakes publish nothing more and read nothing.
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("post-ending Reconcile() error = %v", err)
	}
	if len(item.reports) != 1 || reads != 1 {
		t.Fatalf("reports = %d, reads = %d, want the failure reported exactly once and no read after it", len(item.reports), reads)
	}
}

// A failed observation is bounded the same way: repeated Observer errors
// return before any settlement, so once the window is anchored an exhausted
// window ends as an operational failure instead of requeueing the run
// indefinitely (#1136 review, #1225).
func TestDeclaredNoChangeRetryWindowBoundsFailedObservationWake(t *testing.T) {
	item := &admissionSource{}
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	client := phaseClient(t, run)
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	observer := &stepWorldObserver{
		steps: []PRObservation{greenObservation("abc", "check-a"), greenObservation("abc", "check-a"), {}},
		errs:  []error{nil, nil, errors.New("forge unreachable")},
	}
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: status.KubePatchWriter{Client: client},
		Observer:     observer,
		PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
			return PRFeedbackEvidence{}, transientResolutionError{}
		}),
		Now: func() time.Time { return now },
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("first Reconcile() error = %v", err)
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("anchoring settle Reconcile() error = %v", err)
	}
	// Inside the window: the failed observation keeps the verification wait.
	result, err := reconciler.Reconcile(context.Background(), admissionRequest("run"))
	if err != nil {
		t.Fatalf("in-window failed-observation Reconcile() error = %v", err)
	}
	if result.RequeueAfter != observationRequeueDelay {
		t.Fatalf("RequeueAfter = %v, want %v to keep the verification wait", result.RequeueAfter, observationRequeueDelay)
	}
	var waiting courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &waiting); err != nil {
		t.Fatalf("get run inside the retry window: %v", err)
	}
	if waiting.Status.Phase != courierv1alpha1.PhaseVerifying {
		t.Fatalf("phase = %q, want the run to keep its verification wait inside the window", waiting.Status.Phase)
	}
	if len(item.reports) != 0 {
		t.Fatalf("reports = %#v, want none while the verification wait holds", item.reports)
	}
	// The window passes: the failed observation ends the run as an
	// operational failure, carrying the PR.
	now = now.Add(noChangeSettleRetryBound)
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("post-bound failed-observation Reconcile() error = %v", err)
	}
	var parked courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &parked); err != nil {
		t.Fatalf("get run after the exhausted window: %v", err)
	}
	if parked.Status.Phase != courierv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want an exhausted window to end as an operational failure", parked.Status.Phase)
	}
	if len(item.reports) != 1 {
		t.Fatalf("reports = %#v, want exactly one failure report", item.reports)
	}
	if item.reports[0].Result != source.ResultFailed || item.reports[0].State != source.StateInProgress {
		t.Fatalf("report = %#v, want a failed in-progress report, never an unverified claim", item.reports[0])
	}
	if item.reports[0].PR != "42" {
		t.Fatalf("report PR = %q, want the carried PR 42", item.reports[0].PR)
	}
	if !strings.Contains(item.reports[0].Error, "retry window") {
		t.Fatalf("report error = %q, want it to name the exhausted retry window", item.reports[0].Error)
	}
}

// A completed read ends the retry wait: once the bounded reviewer follow-up
// started, the follow-up's own bound governs the wake — an expired no-change
// retry window does not end the follow-up wait early (#1136 review).
func TestDeclaredNoChangeRetryWindowYieldsToStartedFollowUp(t *testing.T) {
	item := &admissionSource{}
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	client := phaseClient(t, run)
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	const answeredEvidence = "forge list-reviews: comment-only reviewer feedback followed by a comment from the pull request's author without a push on head abc; 1 review(s) and 1 comment(s) observed; a reviewer decision on the questions is pending"
	pendingChecks := PRObservation{PR: "42", Head: "abc", Checks: []CheckObservation{{Name: "check-a", State: CheckStatePending}}}
	observer := &stepWorldObserver{steps: []PRObservation{
		greenObservation("abc", "check-a"),
		greenObservation("abc", "check-a"),
		greenObservation("abc", "check-a"),
		pendingChecks,
	}}
	followUp := &fakeReviewerFollowUp{}
	reads := 0
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: status.KubePatchWriter{Client: client},
		Observer:     observer,
		PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
			reads++
			if reads == 1 {
				return PRFeedbackEvidence{}, transientResolutionError{}
			}
			return PRFeedbackEvidence{Verdict: PRFeedbackAnsweredQuestions, Evidence: answeredEvidence}, nil
		}),
		ReviewerFollowUp: followUp,
		Now:              func() time.Time { return now },
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("first Reconcile() error = %v", err)
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("anchoring settle Reconcile() error = %v", err)
	}
	// The follow-up wake reads answered questions and starts the bounded wait.
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("follow-up start Reconcile() error = %v", err)
	}
	if followUp.posts != 1 {
		t.Fatalf("follow-up posts = %d, want exactly one", followUp.posts)
	}
	// Inside the no-change window: the pending wake keeps the wait.
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("in-window pending Reconcile() error = %v", err)
	}
	// The no-change window passes while the follow-up bound still holds: the
	// follow-up wait keeps holding, and the retry window ends nothing.
	now = now.Add(noChangeSettleRetryBound)
	result, err := reconciler.Reconcile(context.Background(), admissionRequest("run"))
	if err != nil {
		t.Fatalf("post-bound pending Reconcile() error = %v", err)
	}
	if result.RequeueAfter != observationRequeueDelay {
		t.Fatalf("RequeueAfter = %v, want %v for the follow-up wait to keep the verification wait", result.RequeueAfter, observationRequeueDelay)
	}
	var updated courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updated.Status.Phase != courierv1alpha1.PhaseVerifying {
		t.Fatalf("phase = %q, want the follow-up wait to hold past the expired no-change window", updated.Status.Phase)
	}
	if len(item.reports) != 0 {
		t.Fatalf("reports = %#v, want no report while the follow-up wait holds", item.reports)
	}
}

// A sustained forge outage must not pin a run holding a posted reviewer
// follow-up past the follow-up's own bound: the failed-observation wake checks
// the bound too, so once it passes the run ends as an operational failure
// instead of requeueing forever while it holds its source item (#1136 review,
// #1225).
func TestReviewerFollowUpBoundBoundsFailedObservationWake(t *testing.T) {
	item := &admissionSource{}
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	client := phaseClient(t, run)
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	const answeredEvidence = "forge list-reviews: comment-only reviewer feedback followed by a comment from the pull request's author without a push on head abc; 1 review(s) and 1 comment(s) observed; a reviewer decision on the questions is pending"
	observer := &stepWorldObserver{
		steps: []PRObservation{
			greenObservation("abc", "check-a"),
			greenObservation("abc", "check-a"),
			{},
		},
		errs: []error{nil, nil, errors.New("forge unreachable")},
	}
	followUp := &fakeReviewerFollowUp{}
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: status.KubePatchWriter{Client: client},
		Observer:     observer,
		PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
			return PRFeedbackEvidence{Verdict: PRFeedbackAnsweredQuestions, Evidence: answeredEvidence}, nil
		}),
		ReviewerFollowUp: followUp,
		Now:              func() time.Time { return now },
	}
	// Two green wakes settle the no-change attempt; the answered reading posts
	// the one bounded follow-up and starts its wait.
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("first Reconcile() error = %v", err)
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("follow-up start Reconcile() error = %v", err)
	}
	if followUp.posts != 1 {
		t.Fatalf("follow-up posts = %d, want exactly one", followUp.posts)
	}
	// Inside the follow-up bound: the forge outage keeps the verification wait.
	result, err := reconciler.Reconcile(context.Background(), admissionRequest("run"))
	if err != nil {
		t.Fatalf("in-bound failed-observation Reconcile() error = %v", err)
	}
	if result.RequeueAfter != observationRequeueDelay {
		t.Fatalf("RequeueAfter = %v, want %v to keep the verification wait", result.RequeueAfter, observationRequeueDelay)
	}
	var waiting courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &waiting); err != nil {
		t.Fatalf("get run inside the follow-up bound: %v", err)
	}
	if waiting.Status.Phase != courierv1alpha1.PhaseVerifying {
		t.Fatalf("phase = %q, want the run to keep its verification wait inside the bound", waiting.Status.Phase)
	}
	if waiting.Status.ReviewerFollowUp == nil {
		t.Fatalf("ReviewerFollowUp = nil, want the follow-up record kept across the failed wake")
	}
	if len(item.reports) != 0 {
		t.Fatalf("reports = %#v, want none while the follow-up wait holds", item.reports)
	}
	// The follow-up bound passes while the outage continues: the failed
	// observation ends the run as an operational failure, carrying the PR, and
	// posts no second notice.
	now = now.Add(defaultReviewerFollowUpBound)
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("post-bound failed-observation Reconcile() error = %v", err)
	}
	var parked courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &parked); err != nil {
		t.Fatalf("get run after the exhausted follow-up bound: %v", err)
	}
	if parked.Status.Phase != courierv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want an exhausted follow-up bound to end as an operational failure", parked.Status.Phase)
	}
	if len(item.reports) != 1 {
		t.Fatalf("reports = %#v, want exactly one failure report", item.reports)
	}
	if item.reports[0].Result != source.ResultFailed || item.reports[0].State != source.StateInProgress {
		t.Fatalf("report = %#v, want a failed in-progress report, never an unverified claim", item.reports[0])
	}
	if !strings.Contains(item.reports[0].Error, "could not be verified") {
		t.Fatalf("report error = %q, want it to report the answer as unverified, not claim the reviewer did not answer during the outage", item.reports[0].Error)
	}
	if item.reports[0].PR != "42" {
		t.Fatalf("report PR = %q, want the carried PR 42", item.reports[0].PR)
	}
	if followUp.posts != 1 {
		t.Fatalf("follow-up posts = %d, want the single notice kept through the outage", followUp.posts)
	}
}

// A reissued run whose forge reading carries a follow-up notice for the
// round must not post a second notice: the notice on the forge is the
// durable per-round guard, and the run ends as no progress instead.
func TestDeclaredNoChangeFollowUpAlreadyPostedPostsNothing(t *testing.T) {
	item := &admissionSource{}
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	client := phaseClient(t, run)
	followUp := &fakeReviewerFollowUp{}
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: status.KubePatchWriter{Client: client},
		Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
		PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
			return PRFeedbackEvidence{Verdict: PRFeedbackAnsweredQuestions, Evidence: "forge list-reviews: comment-only reviewer feedback followed by a comment from the pull request's author without a push on head abc; 1 review(s) and 1 comment(s) observed; a reviewer decision on the questions is pending", ReviewerFollowUpPosted: true}, nil
		}),
		ReviewerFollowUp: followUp,
	}
	for i := 0; i < 2; i++ {
		if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
			t.Fatalf("Reconcile() %d error = %v", i, err)
		}
	}
	if followUp.posts != 0 {
		t.Fatalf("follow-up posts = %d, want none for a round already posted", followUp.posts)
	}
	var updated courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updated.Status.Phase != courierv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want Failed", updated.Status.Phase)
	}
	if updated.Status.ReviewerFollowUp != nil {
		t.Fatalf("ReviewerFollowUp = %#v, want no new wait record", updated.Status.ReviewerFollowUp)
	}
	if len(item.reports) != 1 || item.reports[0].Result != source.ResultFailed || item.reports[0].State != source.StateInProgress {
		t.Fatalf("reports = %#v, want one failed in-progress report", item.reports)
	}
	if !strings.Contains(item.reports[0].Error, "already posted") {
		t.Fatalf("report error = %q, want it to name the already-posted notice", item.reports[0].Error)
	}
}

// A re-presented attempt against unchanged feedback evidence must never drift
// into settlement: comment-only evidence — a fresh review comment or human
// request without a push — ends every attempt as an operational failure
// returned for repair exactly as the first did, never a recoverable re-offer
// and never an already-addressed claim (#1025, #1225).
func TestDeclaredNoChangeReofferOnUnchangedEvidenceReturnsForRepair(t *testing.T) {
	item := &admissionSource{}
	reads := 0
	reconciler := func(runName string) *CoderRunReconciler {
		run := admissionRun(runName, "local", courierv1alpha1.PhaseVerifying)
		run.Spec.Mode = courierv1alpha1.ModeFixPR
		run.Status.DeclaredNoChange = true
		client := phaseClient(t, run)
		return &CoderRunReconciler{
			Client:       client,
			Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
			StatusWriter: status.KubePatchWriter{Client: client},
			Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
			PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
				reads++
				return PRFeedbackEvidence{Verdict: PRFeedbackUnknown, Evidence: "forge list-reviews: no review decision on head abc; 1 review(s) observed; only an approved review decision settles resolution"}, nil
			}),
		}
	}
	for _, runName := range []string{"run", "run-reoffered"} {
		rec := reconciler(runName)
		for pass := 0; pass < 2; pass++ {
			if _, err := rec.Reconcile(context.Background(), admissionRequest(runName)); err != nil {
				t.Fatalf("%s Reconcile() pass %d error = %v", runName, pass, err)
			}
		}
	}
	if reads != 2 {
		t.Fatalf("resolver reads = %d, want one fresh reading per attempt", reads)
	}
	if len(item.reports) != 2 {
		t.Fatalf("reports = %#v, want one failure report per attempt", item.reports)
	}
	for _, report := range item.reports {
		if report.Result != source.ResultFailed || report.State != source.StateInProgress {
			t.Fatalf("report = %#v, want the failed in-progress repair route, never %q or %q", report, source.ResultAlreadyAddressed, source.ResultBlocked)
		}
	}
}

// A transient report failure must reproduce the already-addressed settlement
// exactly on retry: the pending condition carries the bounded evidence, and
// the retry re-reads the forge — against the head the settlement observed,
// recorded even when it differs from the claim-time head — and re-verifies
// that head's CI, then republishes the same already-addressed report, never a
// push claim and never an unverified claim.
func TestDeclaredNoChangeAlreadyAddressedReportRetriesWithSameEvidence(t *testing.T) {
	const evidence = "forge list-reviews: 1 approval(s) and no outstanding changes-requested decision on head abc; 1 review(s) observed"
	item := &admissionSource{reportErrors: []error{errors.New("transient report failure")}}
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	// The claim-time head differs from the head the observation settles on:
	// the retry must re-read at the recorded settle head, not this one.
	run.Status.HeadSHA = "claim-head"
	client := phaseClient(t, run)
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: status.KubePatchWriter{Client: client},
		Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
		PRFeedback: PRFeedbackResolverFunc(func(_ context.Context, repo string, number int, headSHA string, _ PRFeedbackNotices) (PRFeedbackEvidence, error) {
			if repo != "acme/widgets" || number != 42 || headSHA != "abc" {
				t.Errorf("resolver read %q #%d head %q, want acme/widgets #42 head abc", repo, number, headSHA)
			}
			return PRFeedbackEvidence{Verdict: PRFeedbackResolved, Evidence: evidence}, nil
		}),
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("first Reconcile() error = %v", err)
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("second Reconcile() error = %v", err)
	}
	var pending courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &pending); err != nil {
		t.Fatalf("get run after failed report: %v", err)
	}
	if pending.Status.Phase != courierv1alpha1.PhaseAwaitingReview {
		t.Fatalf("phase = %q, want AwaitingReview", pending.Status.Phase)
	}
	if pending.Status.NoChangeSettleHeadSHA != "abc" {
		t.Fatalf("NoChangeSettleHeadSHA = %q, want the settle-observed head abc (not the claim-time head)", pending.Status.NoChangeSettleHeadSHA)
	}
	cond := apimeta.FindStatusCondition(pending.Status.Conditions, lifecycleReportedCondition)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != lifecycleReportPendingAlreadyAddressedReason || cond.Message != evidence {
		t.Fatalf("LifecycleReported = %#v, want False/%s with the bounded evidence", cond, lifecycleReportPendingAlreadyAddressedReason)
	}
	if len(item.reports) != 1 || item.reports[0].Result != source.ResultAlreadyAddressed || item.reports[0].Evidence != evidence {
		t.Fatalf("reports = %#v, want one already-addressed report carrying the evidence", item.reports)
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("retry Reconcile() error = %v", err)
	}
	var updated courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
		t.Fatalf("get run after retry: %v", err)
	}
	if len(item.reports) != 2 {
		t.Fatalf("reports = %#v, want the retry to republish exactly once more", item.reports)
	}
	retry := item.reports[1]
	if retry.Result != source.ResultAlreadyAddressed || retry.Evidence != evidence || retry.State != source.StateInReview {
		t.Fatalf("retry report = %#v, want the same already-addressed report with the same evidence", retry)
	}
	cond = apimeta.FindStatusCondition(updated.Status.Conditions, lifecycleReportedCondition)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != lifecycleReportPublishedReason {
		t.Fatalf("LifecycleReported = %#v, want True/Published after the retry", cond)
	}
}

// Feedback that arrived after the settle must never be suppressed by a delayed
// already-addressed retry: the retry re-reads the forge instead of republishing
// the stored evidence, and the fresh reading decides — a non-resolved reading
// (a changes-requested or a reading that establishes no decision) ends the
// claim as an operational failure returned for repair, and a permanent read
// failure (one that did not merely fail to complete) ends it the same way
// (#1025, #1225). A transient read that never completed is handled separately:
// see TestDeclaredNoChangeAlreadyAddressedRetryTransientRereadRequeues.
func TestDeclaredNoChangeAlreadyAddressedRetryReReadsForge(t *testing.T) {
	const resolvedEvidence = "forge list-reviews: 1 approval(s) and no outstanding changes-requested decision on head abc; 1 review(s) observed"
	tests := []struct {
		name       string
		reread     PRFeedbackEvidence
		rereadErr  error
		wantPhase  courierv1alpha1.Phase
		wantResult source.Result
		wantState  source.State
	}{
		{
			name:       "fresh changes-requested ends the claim instead of republishing",
			reread:     PRFeedbackEvidence{Verdict: PRFeedbackUnresolved, Evidence: "forge list-reviews: 1 reviewer(s) hold a changes-requested decision on head abc; 2 review(s) observed"},
			wantPhase:  courierv1alpha1.PhaseFailed,
			wantResult: source.ResultFailed,
			wantState:  source.StateInProgress,
		},
		{
			name:       "fresh unknown reading ends the claim instead of republishing",
			reread:     PRFeedbackEvidence{Verdict: PRFeedbackUnknown, Evidence: "forge list-reviews: no review decision on head abc; 1 review(s) observed; only an approved review decision settles resolution"},
			wantPhase:  courierv1alpha1.PhaseFailed,
			wantResult: source.ResultFailed,
			wantState:  source.StateInProgress,
		},
		{
			name:       "newer Courier decision notice ends the claim instead of republishing",
			reread:     feedbackWithDecisionNotice("acme/widgets", "abc"),
			wantPhase:  courierv1alpha1.PhaseFailed,
			wantResult: source.ResultFailed,
			wantState:  source.StateInProgress,
		},
		{
			// A plain error is not a forge read that failed to complete
			// (it carries no TransientAvailability), so it is a permanent
			// inability to certify and ends as an operational failure; a
			// transient read requeues.
			name:       "permanent read failure ends as an operational failure",
			rereadErr:  errors.New("forge list-reviews refused: review evidence unreadable"),
			wantPhase:  courierv1alpha1.PhaseFailed,
			wantResult: source.ResultFailed,
			wantState:  source.StateInProgress,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			item := &admissionSource{reportErrors: []error{errors.New("transient report failure")}}
			run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
			run.Spec.Mode = courierv1alpha1.ModeFixPR
			run.Status.DeclaredNoChange = true
			run.Status.HeadSHA = "abc"
			client := phaseClient(t, run)
			reads := 0
			reconciler := &CoderRunReconciler{
				Client:       client,
				Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
				StatusWriter: status.KubePatchWriter{Client: client},
				Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
				PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
					reads++
					if reads == 1 {
						return PRFeedbackEvidence{Verdict: PRFeedbackResolved, Evidence: resolvedEvidence}, nil
					}
					if tt.rereadErr != nil {
						return PRFeedbackEvidence{}, tt.rereadErr
					}
					return tt.reread, nil
				}),
			}
			// The first pass records the green candidate; the second settles
			// and fails to report, leaving the pending already-addressed
			// condition that carries the stored evidence.
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("first Reconcile() error = %v", err)
			}
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("second Reconcile() error = %v", err)
			}
			var pending courierv1alpha1.CoderRun
			if err := client.Get(context.Background(), admissionKey("run"), &pending); err != nil {
				t.Fatalf("get run after failed report: %v", err)
			}
			if pending.Status.Phase != courierv1alpha1.PhaseAwaitingReview {
				t.Fatalf("phase = %q, want AwaitingReview", pending.Status.Phase)
			}
			cond := apimeta.FindStatusCondition(pending.Status.Conditions, lifecycleReportedCondition)
			if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != lifecycleReportPendingAlreadyAddressedReason || cond.Message != resolvedEvidence {
				t.Fatalf("LifecycleReported = %#v, want False/%s carrying the stored evidence", cond, lifecycleReportPendingAlreadyAddressedReason)
			}
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("retry Reconcile() error = %v", err)
			}
			if reads != 2 {
				t.Fatalf("resolver reads = %d, want one fresh re-read on the retry", reads)
			}
			var updated courierv1alpha1.CoderRun
			if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
				t.Fatalf("get run after retry: %v", err)
			}
			if updated.Status.Phase != tt.wantPhase {
				t.Fatalf("phase = %q, want %s", updated.Status.Phase, tt.wantPhase)
			}
			if len(item.reports) != 2 {
				t.Fatalf("reports = %#v, want the failed settle report and exactly one retry report", item.reports)
			}
			retry := item.reports[1]
			if retry.Result == source.ResultAlreadyAddressed {
				t.Fatalf("retry report = %#v, want the stale already-addressed claim never republished", retry)
			}
			if retry.Result != tt.wantResult || retry.State != tt.wantState {
				t.Fatalf("retry report = %#v, want %q/%q", retry, tt.wantResult, tt.wantState)
			}
			cond = apimeta.FindStatusCondition(updated.Status.Conditions, lifecycleReportedCondition)
			if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != lifecycleReportPublishedReason {
				t.Fatalf("LifecycleReported = %#v, want True/Published after the retry", cond)
			}
		})
	}
}

func feedbackWithDecisionNotice(repo, headSHA string) PRFeedbackEvidence {
	reviews := []forge.Review{{
		Author: "reviewer", AuthorAssociation: "MEMBER", State: "APPROVED",
		Commit: headSHA, SubmittedAt: "2026-02-05T04:05:06Z",
	}}
	comments := []forge.Comment{{
		Author: "courier[bot]", CreatedAt: "2026-02-05T04:06:00Z", UpdatedAt: "2026-02-05T04:06:00Z",
		Body: forge.CourierNoticeMarkerPrefix + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef -->\n\n**Courier needs a decision** (run earlier-attempt)",
	}}
	return ClassifyPRFeedback(repo, reviews, comments, nil, headSHA, PRFeedbackTrust{}, PRFeedbackNotices{})
}

// A forge read that never completed on the durable already-addressed report
// retry is recoverable infrastructure, not a decision: it observed nothing, so
// the report stays pending under the same report-retry cadence the CI
// re-verification already uses, rather than ending the run on a transient blip
// (#1089). A permanent read failure ends as an operational failure; only the
// transient class requeues.
func TestDeclaredNoChangeAlreadyAddressedRetryTransientRereadRequeues(t *testing.T) {
	const resolvedEvidence = "forge list-reviews: 1 approval(s) and no outstanding changes-requested decision on head abc; 1 review(s) observed"
	item := &admissionSource{reportErrors: []error{errors.New("transient report failure")}}
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	run.Status.HeadSHA = "abc"
	client := phaseClient(t, run)
	reads := 0
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: status.KubePatchWriter{Client: client},
		Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
		PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
			reads++
			if reads == 1 {
				return PRFeedbackEvidence{Verdict: PRFeedbackResolved, Evidence: resolvedEvidence}, nil
			}
			return PRFeedbackEvidence{}, transientResolutionError{}
		}),
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("first Reconcile() error = %v", err)
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("second Reconcile() error = %v", err)
	}
	var pending courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &pending); err != nil {
		t.Fatalf("get run after failed report: %v", err)
	}
	if pending.Status.Phase != courierv1alpha1.PhaseAwaitingReview {
		t.Fatalf("phase = %q, want AwaitingReview before the retry", pending.Status.Phase)
	}
	result, err := reconciler.Reconcile(context.Background(), admissionRequest("run"))
	if err != nil {
		t.Fatalf("retry Reconcile() error = %v", err)
	}
	if reads != 2 {
		t.Fatalf("resolver reads = %d, want one fresh re-read on the retry", reads)
	}
	if result.RequeueAfter != lifecycleReportRequeueDelay {
		t.Fatalf("RequeueAfter = %v, want %v for the recoverable transient re-read", result.RequeueAfter, lifecycleReportRequeueDelay)
	}
	var updated courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
		t.Fatalf("get run after retry: %v", err)
	}
	if updated.Status.Phase != courierv1alpha1.PhaseAwaitingReview {
		t.Fatalf("phase = %q, want AwaitingReview: a transient re-read never ends the run", updated.Status.Phase)
	}
	if len(item.reports) != 1 {
		t.Fatalf("reports = %#v, want the failed settle report only, with the claim not republished", item.reports)
	}
	cond := apimeta.FindStatusCondition(updated.Status.Conditions, lifecycleReportedCondition)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != lifecycleReportPendingAlreadyAddressedReason {
		t.Fatalf("LifecycleReported = %#v, want the pending already-addressed condition kept", cond)
	}
}

// A run settled before the settle-head field existed carries no recorded head;
// its delayed retry falls back to the claim-time head rather than failing the
// read outright, so the upgrade never strands an in-flight pending report.
func TestDeclaredNoChangeAlreadyAddressedRetryFallsBackToClaimHead(t *testing.T) {
	const evidence = "forge list-reviews: 1 approval(s) and no outstanding changes-requested decision on head legacy-head; 1 review(s) observed"
	item := &admissionSource{}
	run := admissionRun("run", "local", courierv1alpha1.PhaseAwaitingReview)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	run.Status.PR = "42"
	run.Status.HeadSHA = "legacy-head"
	apimeta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
		Type:               lifecycleReportedCondition,
		Status:             metav1.ConditionFalse,
		Reason:             lifecycleReportPendingAlreadyAddressedReason,
		Message:            evidence,
		LastTransitionTime: metav1.NewTime(time.Now()),
	})
	client := phaseClient(t, run)
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: status.KubePatchWriter{Client: client},
		Observer:     fakeWorldObserver{observation: greenObservation("legacy-head", "check-a")},
		PRFeedback: PRFeedbackResolverFunc(func(_ context.Context, repo string, number int, headSHA string, _ PRFeedbackNotices) (PRFeedbackEvidence, error) {
			if repo != "acme/widgets" || number != 42 || headSHA != "legacy-head" {
				t.Errorf("resolver read %q #%d head %q, want acme/widgets #42 head legacy-head", repo, number, headSHA)
			}
			return PRFeedbackEvidence{Verdict: PRFeedbackResolved, Evidence: evidence}, nil
		}),
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("retry Reconcile() error = %v", err)
	}
	if len(item.reports) != 1 {
		t.Fatalf("reports = %#v, want exactly one republished report", item.reports)
	}
	report := item.reports[0]
	if report.Result != source.ResultAlreadyAddressed || report.Evidence != evidence || report.State != source.StateInReview {
		t.Fatalf("report = %#v, want the already-addressed report with the stored evidence", report)
	}
	var updated courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
		t.Fatalf("get run after retry: %v", err)
	}
	cond := apimeta.FindStatusCondition(updated.Status.Conditions, lifecycleReportedCondition)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != lifecycleReportPublishedReason {
		t.Fatalf("LifecycleReported = %#v, want True/Published after the retry", cond)
	}
}

// The delayed already-addressed retry must re-verify the CI premise, not just
// the review reading: the settlement was certified on a green head, so a check
// that turned red on that head, a head that moved past it, or an unobservable
// pull request ends the claim as an operational failure instead of
// republishing it; a transiently pending check set or a failed observation
// keeps the report pending under the ordinary report-retry cadence; a merged
// pull request republishes, because the work shipped (#1025, #1225).
func TestDeclaredNoChangeAlreadyAddressedRetryRevalidatesCI(t *testing.T) {
	const resolvedEvidence = "forge list-reviews: 1 approval(s) and no outstanding changes-requested decision on head abc; 1 review(s) observed"
	pendingChecks := PRObservation{PR: "42", Head: "abc", Checks: []CheckObservation{{Name: "test", State: CheckStatePending}}}
	tests := []struct {
		name        string
		retryWorld  PRObservation
		retryErr    error
		wantRequeue bool
		wantPhase   courierv1alpha1.Phase
	}{
		{
			name:       "red check on the settled head ends the claim instead of republishing",
			retryWorld: redObservation("abc", "test"),
			wantPhase:  courierv1alpha1.PhaseFailed,
		},
		{
			name:       "head moved past the settled head ends the claim",
			retryWorld: greenObservation("newer-head", "test"),
			wantPhase:  courierv1alpha1.PhaseFailed,
		},
		{
			name:       "unobservable pull request ends the claim",
			retryWorld: PRObservation{},
			wantPhase:  courierv1alpha1.PhaseFailed,
		},
		{
			name:        "pending checks keep the report pending",
			retryWorld:  pendingChecks,
			wantRequeue: true,
			wantPhase:   courierv1alpha1.PhaseAwaitingReview,
		},
		{
			name:        "failed observation keeps the report pending",
			retryErr:    errors.New("forge unreachable"),
			wantRequeue: true,
			wantPhase:   courierv1alpha1.PhaseAwaitingReview,
		},
		{
			name:       "merged pull request republishes the claim",
			retryWorld: PRObservation{PR: "42", Merged: true},
			wantPhase:  courierv1alpha1.PhaseAwaitingReview,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			item := &admissionSource{reportErrors: []error{errors.New("transient report failure")}}
			run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
			run.Spec.Mode = courierv1alpha1.ModeFixPR
			run.Status.DeclaredNoChange = true
			run.Status.HeadSHA = "abc"
			client := phaseClient(t, run)
			reconciler := &CoderRunReconciler{
				Client:       client,
				Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
				StatusWriter: status.KubePatchWriter{Client: client},
				Observer:     &switchingWorldObserver{settle: greenObservation("abc", "test"), retry: tt.retryWorld, retryErr: tt.retryErr},
				PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
					return PRFeedbackEvidence{Verdict: PRFeedbackResolved, Evidence: resolvedEvidence}, nil
				}),
			}
			// The first pass records the green candidate; the second settles
			// and fails to report, leaving the pending already-addressed
			// condition; the third exercises the retry's CI re-verification.
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("first Reconcile() error = %v", err)
			}
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("second Reconcile() error = %v", err)
			}
			var pending courierv1alpha1.CoderRun
			if err := client.Get(context.Background(), admissionKey("run"), &pending); err != nil {
				t.Fatalf("get run after failed report: %v", err)
			}
			if pending.Status.Phase != courierv1alpha1.PhaseAwaitingReview {
				t.Fatalf("phase = %q, want AwaitingReview", pending.Status.Phase)
			}
			result, err := reconciler.Reconcile(context.Background(), admissionRequest("run"))
			if err != nil {
				t.Fatalf("retry Reconcile() error = %v", err)
			}
			var updated courierv1alpha1.CoderRun
			if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
				t.Fatalf("get run after retry: %v", err)
			}
			if updated.Status.Phase != tt.wantPhase {
				t.Fatalf("phase = %q, want %q", updated.Status.Phase, tt.wantPhase)
			}
			cond := apimeta.FindStatusCondition(updated.Status.Conditions, lifecycleReportedCondition)
			if tt.wantRequeue {
				if result.RequeueAfter != lifecycleReportRequeueDelay {
					t.Fatalf("RequeueAfter = %v, want %v", result.RequeueAfter, lifecycleReportRequeueDelay)
				}
				if len(item.reports) != 1 {
					t.Fatalf("reports = %#v, want the failed settle report only", item.reports)
				}
				if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != lifecycleReportPendingAlreadyAddressedReason {
					t.Fatalf("LifecycleReported = %#v, want the pending already-addressed condition kept", cond)
				}
				return
			}
			if len(item.reports) != 2 {
				t.Fatalf("reports = %#v, want the failed settle report and exactly one retry report", item.reports)
			}
			retry := item.reports[1]
			if tt.wantPhase == courierv1alpha1.PhaseFailed {
				if retry.Result == source.ResultAlreadyAddressed {
					t.Fatalf("retry report = %#v, want the stale already-addressed claim never republished", retry)
				}
				if retry.Result != source.ResultFailed || retry.State != source.StateInProgress {
					t.Fatalf("retry report = %#v, want the operational failure", retry)
				}
			} else if retry.Result != source.ResultAlreadyAddressed || retry.Evidence != resolvedEvidence || retry.State != source.StateInReview {
				t.Fatalf("retry report = %#v, want the republished already-addressed claim", retry)
			}
			if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != lifecycleReportPublishedReason {
				t.Fatalf("LifecycleReported = %#v, want True/Published after the retry", cond)
			}
		})
	}
}

// A pending already-addressed claim whose controller carries no observer
// cannot re-verify the settled head's CI: the claim ends as an operational
// failure instead of republishing unverified (#1225).
func TestDeclaredNoChangeAlreadyAddressedRetryWithoutObserverFails(t *testing.T) {
	const evidence = "forge list-reviews: 1 approval(s) and no outstanding changes-requested decision on head legacy-head; 1 review(s) observed"
	item := &admissionSource{}
	run := admissionRun("run", "local", courierv1alpha1.PhaseAwaitingReview)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	run.Status.PR = "42"
	run.Status.HeadSHA = "legacy-head"
	apimeta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
		Type:               lifecycleReportedCondition,
		Status:             metav1.ConditionFalse,
		Reason:             lifecycleReportPendingAlreadyAddressedReason,
		Message:            evidence,
		LastTransitionTime: metav1.NewTime(time.Now()),
	})
	client := phaseClient(t, run)
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: status.KubePatchWriter{Client: client},
		PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
			return PRFeedbackEvidence{Verdict: PRFeedbackResolved, Evidence: evidence}, nil
		}),
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("retry Reconcile() error = %v", err)
	}
	var updated courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
		t.Fatalf("get run after retry: %v", err)
	}
	if updated.Status.Phase != courierv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want Failed", updated.Status.Phase)
	}
	if len(item.reports) != 1 || item.reports[0].Result != source.ResultFailed || item.reports[0].State != source.StateInProgress {
		t.Fatalf("reports = %#v, want the operational failure, never a republished claim", item.reports)
	}
}

// The already-addressed result is a settlement claim, so it rides only the
// awaiting-review phase that settled it: a run parked for an operator that
// still carries a pending already-addressed report intent publishes its own
// blocked result, never a resolution claim.
func TestAlreadyAddressedResultRidesOnlyTheSettlingPhase(t *testing.T) {
	const evidence = "forge list-reviews: 1 approval(s) and no outstanding changes-requested decision on head abc; 1 review(s) observed"
	item := &admissionSource{}
	run := admissionRun("run", "local", courierv1alpha1.PhaseNeedsHuman)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	run.Status.PR = "42"
	apimeta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
		Type:               lifecycleReportedCondition,
		Status:             metav1.ConditionFalse,
		Reason:             lifecycleReportPendingAlreadyAddressedReason,
		Message:            evidence,
		LastTransitionTime: metav1.NewTime(time.Now()),
	})
	client := phaseClient(t, run)
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: status.KubePatchWriter{Client: client},
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if len(item.reports) != 1 {
		t.Fatalf("reports = %#v, want exactly one", item.reports)
	}
	if item.reports[0].Result != source.ResultBlocked {
		t.Fatalf("report result = %q, want %q — a parked run never publishes a resolution claim", item.reports[0].Result, source.ResultBlocked)
	}
}

// switchingWorldObserver serves the two settle observations and then flips to
// the retry-time world each case under test exercises.
type switchingWorldObserver struct {
	settle   PRObservation
	retry    PRObservation
	retryErr error
	calls    int
}

func (o *switchingWorldObserver) Observe(context.Context, string, HeadRef) (PRObservation, error) {
	o.calls++
	if o.calls <= 2 {
		return o.settle, nil
	}
	return o.retry, o.retryErr
}

// stepWorldObserver serves one observation per Observe call, repeating the
// last entry once the list is exhausted; errs[i] is the error served with
// steps[i] when present.
type stepWorldObserver struct {
	steps []PRObservation
	errs  []error
	calls int
}

func (o *stepWorldObserver) Observe(context.Context, string, HeadRef) (PRObservation, error) {
	i := o.calls
	o.calls++
	if i >= len(o.steps) {
		i = len(o.steps) - 1
	}
	var err error
	if i < len(o.errs) {
		err = o.errs[i]
	}
	return o.steps[i], err
}

// The #1117 regression timeline, replayed at settlement: the trusted
// reviewer's two earlier change requests were dismissed, the reviewer then
// approved the observed head — its only new finding informational — GitHub's
// aggregate review decision stayed empty, and nothing is newer than the
// approval. With the deployment's opt-in trust policy for the repository and
// stable green CI, the declared no-change attempt settles AwaitingReview with
// the source's already-addressed result for the verified head; without the
// policy the human-only default ends the run as no progress returned for
// repair, exactly as production did before the policy existed (#1225).
func TestDeclaredNoChangeTrustedReviewerTimeline(t *testing.T) {
	const (
		timelineRepo = "misospace/musebridge"
		timelineHead = "fc3552d514f9470305b7edb0e7eb8fc60a8ea4f4"
		timelineBot  = "its-saffron[bot]"
		// timelineAuthor is the pull request's forge-reported author: the
		// run's own identity, which the trusted reviewer must not be.
		timelineAuthor = "courier-local-fast[bot]"
	)
	reviews := []forge.Review{
		// The older attempt baseline and the quoted change request, both
		// later dismissed: GitHub rewrites a dismissed review's state in
		// place, so the listing reports DISMISSED and the request holds no
		// decision.
		{ID: "1", Author: timelineBot, State: "DISMISSED", SubmittedAt: "2026-12-19T01:52:00Z", Commit: "9988776655443322110099887766554433221100", AuthorAssociation: "NONE"},
		{ID: "2", Author: timelineBot, State: "DISMISSED", SubmittedAt: "2026-12-19T02:38:17Z", Commit: "16f56db691ad7fda08bcf89592040f65f9e38aae", AuthorAssociation: "NONE"},
		// The same reviewer's APPROVED decision on the observed head,
		// explaining why the original objection does not apply. The
		// classifier reads no aggregate decision: the individual review is
		// the evidence.
		{ID: "3", Author: timelineBot, State: "APPROVED", SubmittedAt: "2026-12-19T03:44:20Z", Commit: timelineHead, AuthorAssociation: "NONE"},
	}
	issueComments := []forge.Comment{
		// The worker reply disputing the premise before the approval: a
		// reply alone never establishes resolution, and none is claimed.
		{ID: "10", Author: timelineAuthor, CreatedAt: "2026-12-19T03:38:57Z"},
	}
	reviewComments := []forge.Comment{
		// The old thread's inline comment and the approval's informational
		// finding: both stay unresolved threads on GitHub, but the reading
		// resolves no thread and neither is newer than the approval.
		{ID: "20", Author: timelineBot, CreatedAt: "2026-12-19T02:40:00Z"},
		{ID: "21", Author: timelineBot, CreatedAt: "2026-12-19T03:44:20Z"},
	}
	trustPolicy, err := NewTrustedReviewerPolicy([]string{timelineRepo + "=" + timelineBot})
	if err != nil {
		t.Fatalf("NewTrustedReviewerPolicy: %v", err)
	}
	tests := []struct {
		name       string
		policy     *TrustedReviewerPolicy
		wantPhase  courierv1alpha1.Phase
		wantResult source.Result
		wantState  source.State
		wantSettle bool
	}{
		{
			name:       "trust enabled settles the timeline as already-addressed",
			policy:     trustPolicy,
			wantPhase:  courierv1alpha1.PhaseAwaitingReview,
			wantResult: source.ResultAlreadyAddressed,
			wantState:  source.StateInReview,
			wantSettle: true,
		},
		{
			name:       "trust disabled ends the timeline as no progress",
			policy:     nil,
			wantPhase:  courierv1alpha1.PhaseFailed,
			wantResult: source.ResultFailed,
			wantState:  source.StateInProgress,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var settledEvidence string
			resolver := PRFeedbackResolverFunc(func(_ context.Context, repo string, number int, headSHA string, _ PRFeedbackNotices) (PRFeedbackEvidence, error) {
				if repo != timelineRepo || number != 359 || headSHA != timelineHead {
					t.Errorf("resolver read %q #%d head %q, want %q #359 head %s", repo, number, headSHA, timelineRepo, timelineHead)
				}
				classified := ClassifyPRFeedback(repo, reviews, issueComments, reviewComments, headSHA, PRFeedbackTrust{Policy: tt.policy, Author: timelineAuthor}, PRFeedbackNotices{})
				settledEvidence = classified.Evidence
				return classified, nil
			})
			item := &admissionSource{}
			run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
			run.Spec.Mode = courierv1alpha1.ModeFixPR
			run.Spec.Repo = timelineRepo
			run.Status.DeclaredNoChange = true
			client := phaseClient(t, run)
			reconciler := &CoderRunReconciler{
				Client:       client,
				Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
				StatusWriter: status.KubePatchWriter{Client: client},
				Observer: fakeWorldObserver{observation: PRObservation{
					PR:   "359",
					Head: timelineHead,
					Checks: []CheckObservation{
						{Name: "build", State: CheckStatePassed},
						{Name: "test", State: CheckStatePassed},
						{Name: "lint", State: CheckStatePassed},
					},
				}},
				PRFeedback: resolver,
			}
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("first Reconcile() error = %v", err)
			}
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("second Reconcile() error = %v", err)
			}
			var updated courierv1alpha1.CoderRun
			if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
				t.Fatalf("get run: %v", err)
			}
			if updated.Status.Phase != tt.wantPhase {
				t.Fatalf("phase = %q, want %s", updated.Status.Phase, tt.wantPhase)
			}
			if len(item.reports) != 1 {
				t.Fatalf("reports = %#v, want exactly one", item.reports)
			}
			report := item.reports[0]
			if report.Result != tt.wantResult {
				t.Fatalf("report result = %q, want %q", report.Result, tt.wantResult)
			}
			if report.State != tt.wantState {
				t.Fatalf("report state = %q, want %q", report.State, tt.wantState)
			}
			if report.PR != "359" {
				t.Fatalf("report PR = %q, want the timeline PR 359", report.PR)
			}
			if tt.wantSettle && report.Evidence != settledEvidence {
				t.Fatalf("report evidence = %q, want the resolver's reading %q", report.Evidence, settledEvidence)
			}
			if tt.wantSettle {
				if !strings.Contains(settledEvidence, "1 approval(s)") || !strings.Contains(settledEvidence, timelineHead) {
					t.Fatalf("settled evidence = %q, want it to name the approval count and the verified head", settledEvidence)
				}
				if updated.Status.NoChangeSettleHeadSHA != timelineHead {
					t.Fatalf("NoChangeSettleHeadSHA = %q, want the verified head %s", updated.Status.NoChangeSettleHeadSHA, timelineHead)
				}
			}
			cond := apimeta.FindStatusCondition(updated.Status.Conditions, lifecycleReportedCondition)
			if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != lifecycleReportPublishedReason {
				t.Fatalf("LifecycleReported = %#v, want True/Published after the successful report", cond)
			}
		})
	}
}

// fakeReviewerFollowUp records the bounded reviewer follow-up posts a
// declared no-change run makes through the forge write seam (#1118). postHook,
// when set, runs inside the post so a test can read durable state at the
// moment the notice is written.
type fakeReviewerFollowUp struct {
	posts    int
	bodies   []string
	err      error
	postHook func()
}

func (f *fakeReviewerFollowUp) PostReviewerFollowUp(_ context.Context, _ string, _ int, body string) error {
	f.posts++
	f.bodies = append(f.bodies, body)
	if f.postHook != nil {
		f.postHook()
	}
	return f.err
}

// The #1118 route: a declared no-change reading of comment-only reviewer
// questions answered by the run's author takes the run's one bounded reviewer
// follow-up instead of ending the run. The notice posts exactly once through
// the configured forge write seam, the run holds its verification wait, and
// every unsettled outcome — no channel, a failed post, a non-settling wake —
// ends as an operational failure or no progress, never a human decision
// (#1118, #1225).
func TestDeclaredNoChangeAnsweredQuestionsTakeBoundedReviewerFollowUp(t *testing.T) {
	const answeredEvidence = "forge list-reviews: comment-only reviewer feedback followed by a comment from the pull request's author without a push on head abc; 1 review(s) and 1 comment(s) observed; a reviewer decision on the questions is pending"
	newRun := func() *courierv1alpha1.CoderRun {
		run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
		run.Spec.Mode = courierv1alpha1.ModeFixPR
		run.Status.DeclaredNoChange = true
		return run
	}

	t.Run("without a follow-up channel the answered round fails operationally", func(t *testing.T) {
		item := &admissionSource{}
		run := newRun()
		client := phaseClient(t, run)
		reconciler := &CoderRunReconciler{
			Client:       client,
			Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
			StatusWriter: status.KubePatchWriter{Client: client},
			Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
			PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
				return PRFeedbackEvidence{Verdict: PRFeedbackAnsweredQuestions, Evidence: answeredEvidence}, nil
			}),
		}
		for pass := 0; pass < 2; pass++ {
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("Reconcile() pass %d error = %v", pass, err)
			}
		}
		var updated courierv1alpha1.CoderRun
		if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase != courierv1alpha1.PhaseFailed {
			t.Fatalf("phase = %q, want the operational failure without a follow-up channel", updated.Status.Phase)
		}
		if len(item.reports) != 1 || item.reports[0].Result != source.ResultFailed || item.reports[0].State != source.StateInProgress {
			t.Fatalf("reports = %#v, want one failed in-progress report", item.reports)
		}
		if !strings.Contains(item.reports[0].Error, "reviewer follow-up channel") {
			t.Fatalf("report error = %q, want it to name the missing follow-up channel", item.reports[0].Error)
		}
	})

	t.Run("a failed post ends without retrying", func(t *testing.T) {
		item := &admissionSource{}
		run := newRun()
		client := phaseClient(t, run)
		followUp := &fakeReviewerFollowUp{err: errors.New("forge comment refused")}
		reconciler := &CoderRunReconciler{
			Client:       client,
			Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
			StatusWriter: status.KubePatchWriter{Client: client},
			Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
			PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
				return PRFeedbackEvidence{Verdict: PRFeedbackAnsweredQuestions, Evidence: answeredEvidence}, nil
			}),
			ReviewerFollowUp: followUp,
		}
		for pass := 0; pass < 3; pass++ {
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("Reconcile() pass %d error = %v", pass, err)
			}
		}
		var updated courierv1alpha1.CoderRun
		if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase != courierv1alpha1.PhaseFailed {
			t.Fatalf("phase = %q, want the operational failure after a failed post", updated.Status.Phase)
		}
		if updated.Status.ReviewerFollowUp == nil || updated.Status.ReviewerFollowUp.HeadSHA != "abc" {
			t.Fatalf("ReviewerFollowUp = %#v, want the record written before the post to stand with the ending", updated.Status.ReviewerFollowUp)
		}
		if followUp.posts != 1 {
			t.Fatalf("follow-up posts = %d, want one attempt and no replay after the ending", followUp.posts)
		}
		if len(item.reports) != 1 || item.reports[0].Result != source.ResultFailed || item.reports[0].State != source.StateInProgress {
			t.Fatalf("reports = %#v, want one failed in-progress report", item.reports)
		}
		if !strings.Contains(item.reports[0].Error, "could not be posted") {
			t.Fatalf("report error = %q, want it to name the failed post", item.reports[0].Error)
		}
	})

	t.Run("the durable record lands before the notice posts", func(t *testing.T) {
		item := &admissionSource{}
		run := newRun()
		client := phaseClient(t, run)
		var recordBeforePost []bool
		followUp := &fakeReviewerFollowUp{postHook: func() {
			var current courierv1alpha1.CoderRun
			if err := client.Get(context.Background(), admissionKey("run"), &current); err != nil {
				t.Errorf("get run during post: %v", err)
				return
			}
			recordBeforePost = append(recordBeforePost, current.Status.ReviewerFollowUp != nil)
		}}
		reconciler := &CoderRunReconciler{
			Client:       client,
			Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
			StatusWriter: status.KubePatchWriter{Client: client},
			Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
			PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
				return PRFeedbackEvidence{Verdict: PRFeedbackAnsweredQuestions, Evidence: answeredEvidence}, nil
			}),
			ReviewerFollowUp: followUp,
		}
		for pass := 0; pass < 2; pass++ {
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("Reconcile() pass %d error = %v", pass, err)
			}
		}
		if len(recordBeforePost) != 1 {
			t.Fatalf("posts = %d, want exactly one", len(recordBeforePost))
		}
		if !recordBeforePost[0] {
			t.Fatal("the notice posted before the durable record was visible: a restart could post a second notice")
		}
	})

	t.Run("the notice posts once and the wait re-reads fresh evidence", func(t *testing.T) {
		item := &admissionSource{}
		run := newRun()
		client := phaseClient(t, run)
		followUp := &fakeReviewerFollowUp{}
		reads := 0
		reconciler := &CoderRunReconciler{
			Client:       client,
			Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
			StatusWriter: status.KubePatchWriter{Client: client},
			Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
			PRFeedback: PRFeedbackResolverFunc(func(_ context.Context, repo string, number int, headSHA string, _ PRFeedbackNotices) (PRFeedbackEvidence, error) {
				reads++
				if repo != "acme/widgets" || number != 42 || headSHA != "abc" {
					t.Errorf("resolver read %q #%d head %q, want acme/widgets #42 head abc", repo, number, headSHA)
				}
				return PRFeedbackEvidence{Verdict: PRFeedbackAnsweredQuestions, Evidence: answeredEvidence}, nil
			}),
			ReviewerFollowUp: followUp,
		}
		for pass := 0; pass < 4; pass++ {
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("Reconcile() pass %d error = %v", pass, err)
			}
		}
		var updated courierv1alpha1.CoderRun
		if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase != courierv1alpha1.PhaseVerifying {
			t.Fatalf("phase = %q, want the run to hold its verification wait", updated.Status.Phase)
		}
		if updated.Status.ReviewerFollowUp == nil || updated.Status.ReviewerFollowUp.HeadSHA != "abc" {
			t.Fatalf("ReviewerFollowUp = %#v, want a record pinned to the observed head", updated.Status.ReviewerFollowUp)
		}
		if followUp.posts != 1 {
			t.Fatalf("follow-up posts = %d, want exactly one (one generation, no retry loop)", followUp.posts)
		}
		body := followUp.bodies[0]
		if !strings.Contains(body, "abc") || !strings.Contains(body, answeredEvidence) {
			t.Fatalf("notice body = %q, want it rendered from the trusted fields (head and evidence)", body)
		}
		binding, ok := forge.ParseStatusNoticeBinding(body)
		if !ok || binding.Type != forge.StatusNoticeTypeReviewerFollowUp || binding.RunID != "run" || binding.Repo != "acme/widgets" || binding.Ref != 42 || binding.Head != "abc" {
			t.Fatalf("notice binding = %#v (valid=%t), want a reviewer-follow-up marker bound to this run and PR", binding, ok)
		}
		if strings.Contains(body, "the worker answered") {
			t.Fatalf("notice body = %q, want the claim kept to the evidence shape, never that the questions were answered", body)
		}
		if len(body) > reviewerFollowUpNoticeMax {
			t.Fatalf("notice body is %d bytes, want at most %d", len(body), reviewerFollowUpNoticeMax)
		}
		if len(item.reports) != 0 {
			t.Fatalf("reports = %#v, want no lifecycle report while the wait holds", item.reports)
		}
		if reads != 3 {
			// The first reconcile only establishes the green fingerprint; the
			// settlement wake and each later wake read once.
			t.Fatalf("resolver reads = %d, want one fresh reading per settling and wait wake", reads)
		}
	})

	t.Run("a resolved wake settles the already-addressed outcome", func(t *testing.T) {
		item := &admissionSource{}
		run := newRun()
		client := phaseClient(t, run)
		followUp := &fakeReviewerFollowUp{}
		const resolvedEvidence = "forge list-reviews: 1 approval(s) and no outstanding changes-requested decision on head abc; 2 review(s) observed"
		reads := 0
		reconciler := &CoderRunReconciler{
			Client:       client,
			Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
			StatusWriter: status.KubePatchWriter{Client: client},
			Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
			PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
				reads++
				if reads == 1 {
					return PRFeedbackEvidence{Verdict: PRFeedbackAnsweredQuestions, Evidence: answeredEvidence}, nil
				}
				return PRFeedbackEvidence{Verdict: PRFeedbackResolved, Evidence: resolvedEvidence}, nil
			}),
			ReviewerFollowUp: followUp,
		}
		for pass := 0; pass < 3; pass++ {
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("Reconcile() pass %d error = %v", pass, err)
			}
		}
		var updated courierv1alpha1.CoderRun
		if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase != courierv1alpha1.PhaseAwaitingReview {
			t.Fatalf("phase = %q, want the resolved wake to settle AwaitingReview", updated.Status.Phase)
		}
		if len(item.reports) != 1 || item.reports[0].Result != source.ResultAlreadyAddressed || item.reports[0].Evidence != resolvedEvidence {
			t.Fatalf("reports = %#v, want one already-addressed report carrying the fresh evidence", item.reports)
		}
	})

	t.Run("an unresolved wake ends the standing request as no progress", func(t *testing.T) {
		item := &admissionSource{}
		run := newRun()
		client := phaseClient(t, run)
		followUp := &fakeReviewerFollowUp{}
		reads := 0
		reconciler := &CoderRunReconciler{
			Client:       client,
			Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
			StatusWriter: status.KubePatchWriter{Client: client},
			Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
			PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
				reads++
				if reads == 1 {
					return PRFeedbackEvidence{Verdict: PRFeedbackAnsweredQuestions, Evidence: answeredEvidence}, nil
				}
				return PRFeedbackEvidence{Verdict: PRFeedbackUnresolved, Evidence: "forge list-reviews: 1 reviewer(s) hold a changes-requested decision on head abc; 2 review(s) observed"}, nil
			}),
			ReviewerFollowUp: followUp,
		}
		for pass := 0; pass < 3; pass++ {
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("Reconcile() pass %d error = %v", pass, err)
			}
		}
		var updated courierv1alpha1.CoderRun
		if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase != courierv1alpha1.PhaseFailed {
			t.Fatalf("phase = %q, want a standing changes request to end as no progress", updated.Status.Phase)
		}
		if len(item.reports) != 1 || item.reports[0].Result != source.ResultFailed || item.reports[0].State != source.StateInProgress {
			t.Fatalf("reports = %#v, want one failed in-progress report", item.reports)
		}
	})

	t.Run("an unreadable wake fails closed to an operational failure", func(t *testing.T) {
		item := &admissionSource{}
		run := newRun()
		client := phaseClient(t, run)
		followUp := &fakeReviewerFollowUp{}
		reads := 0
		reconciler := &CoderRunReconciler{
			Client:       client,
			Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
			StatusWriter: status.KubePatchWriter{Client: client},
			Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
			PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
				reads++
				if reads == 1 {
					return PRFeedbackEvidence{Verdict: PRFeedbackAnsweredQuestions, Evidence: answeredEvidence}, nil
				}
				return PRFeedbackEvidence{}, errors.New("forge list-reviews unavailable")
			}),
			ReviewerFollowUp: followUp,
		}
		for pass := 0; pass < 3; pass++ {
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("Reconcile() pass %d error = %v", pass, err)
			}
		}
		var updated courierv1alpha1.CoderRun
		if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase != courierv1alpha1.PhaseFailed {
			t.Fatalf("phase = %q, want an unreadable wake to fail closed to an operational failure", updated.Status.Phase)
		}
		if len(item.reports) != 1 || item.reports[0].Result != source.ResultFailed || item.reports[0].State != source.StateInProgress {
			t.Fatalf("reports = %#v, want one failed in-progress report", item.reports)
		}
	})
	t.Run("a transient wake keeps the wait and recovers in the same generation", func(t *testing.T) {
		// A forge read that never completed observed nothing, and the wake
		// reposts nothing, starts no second generation, and launches no
		// worker: while the bound remains the run keeps the wait it is
		// already in, and a later wake in the same generation settles it
		// (#1089).
		item := &admissionSource{}
		run := newRun()
		client := phaseClient(t, run)
		followUp := &fakeReviewerFollowUp{}
		const resolvedEvidence = "forge list-reviews: 1 approval(s) and no outstanding changes-requested decision on head abc; 2 review(s) observed"
		reads := 0
		reconciler := &CoderRunReconciler{
			Client:       client,
			Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
			StatusWriter: status.KubePatchWriter{Client: client},
			Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
			PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
				reads++
				switch reads {
				case 1:
					return PRFeedbackEvidence{Verdict: PRFeedbackAnsweredQuestions, Evidence: answeredEvidence}, nil
				case 2:
					return PRFeedbackEvidence{}, transientResolutionError{}
				default:
					return PRFeedbackEvidence{Verdict: PRFeedbackResolved, Evidence: resolvedEvidence}, nil
				}
			}),
			ReviewerFollowUp: followUp,
		}
		for pass := 0; pass < 2; pass++ {
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("Reconcile() pass %d error = %v", pass, err)
			}
		}
		result, err := reconciler.Reconcile(context.Background(), admissionRequest("run"))
		if err != nil {
			t.Fatalf("transient wake Reconcile() error = %v", err)
		}
		if result.RequeueAfter != reviewerFollowUpRequeueDelay {
			t.Fatalf("RequeueAfter = %v, want %v to keep the bounded wait", result.RequeueAfter, reviewerFollowUpRequeueDelay)
		}
		var waiting courierv1alpha1.CoderRun
		if err := client.Get(context.Background(), admissionKey("run"), &waiting); err != nil {
			t.Fatalf("get run after transient wake: %v", err)
		}
		if waiting.Status.Phase != courierv1alpha1.PhaseVerifying || waiting.Status.ReviewerFollowUp == nil {
			t.Fatalf("phase = %q, follow-up = %#v, want the wait and its record kept across a transient wake", waiting.Status.Phase, waiting.Status.ReviewerFollowUp)
		}
		if len(item.reports) != 0 {
			t.Fatalf("reports = %#v, want none while the wait holds", item.reports)
		}
		if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
			t.Fatalf("recovery wake Reconcile() error = %v", err)
		}
		var settled courierv1alpha1.CoderRun
		if err := client.Get(context.Background(), admissionKey("run"), &settled); err != nil {
			t.Fatalf("get run after recovery wake: %v", err)
		}
		if settled.Status.Phase != courierv1alpha1.PhaseAwaitingReview {
			t.Fatalf("phase = %q, want the wake after a transient read to settle AwaitingReview in the same generation", settled.Status.Phase)
		}
		if followUp.posts != 1 {
			t.Fatalf("follow-up posts = %d, want the single notice kept through the transient wake", followUp.posts)
		}
		if len(item.reports) != 1 || item.reports[0].Result != source.ResultAlreadyAddressed || item.reports[0].Evidence != resolvedEvidence {
			t.Fatalf("reports = %#v, want one already-addressed report carrying the fresh evidence", item.reports)
		}
	})
	t.Run("a transient wake ends once the bound is exhausted", func(t *testing.T) {
		// Transient recovery stays inside the bounded window: once the bound
		// passes, an unreadable wake ends as an operational failure, and no
		// second notice posts.
		item := &admissionSource{}
		run := newRun()
		client := phaseClient(t, run)
		followUp := &fakeReviewerFollowUp{}
		now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
		reads := 0
		reconciler := &CoderRunReconciler{
			Client:       client,
			Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
			StatusWriter: status.KubePatchWriter{Client: client},
			Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
			PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
				reads++
				if reads == 1 {
					return PRFeedbackEvidence{Verdict: PRFeedbackAnsweredQuestions, Evidence: answeredEvidence}, nil
				}
				return PRFeedbackEvidence{}, transientResolutionError{}
			}),
			ReviewerFollowUp: followUp,
			Now:              func() time.Time { return now },
		}
		for pass := 0; pass < 2; pass++ {
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
				t.Fatalf("Reconcile() pass %d error = %v", pass, err)
			}
		}
		now = now.Add(defaultReviewerFollowUpBound)
		if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
			t.Fatalf("post-bound wake Reconcile() error = %v", err)
		}
		var parked courierv1alpha1.CoderRun
		if err := client.Get(context.Background(), admissionKey("run"), &parked); err != nil {
			t.Fatalf("get run after post-bound wake: %v", err)
		}
		if parked.Status.Phase != courierv1alpha1.PhaseFailed {
			t.Fatalf("phase = %q, want an exhausted window with an unreadable reading to end as an operational failure", parked.Status.Phase)
		}
		if followUp.posts != 1 {
			t.Fatalf("follow-up posts = %d, want exactly one across the whole wait", followUp.posts)
		}
		if len(item.reports) != 1 || item.reports[0].Result != source.ResultFailed || item.reports[0].State != source.StateInProgress {
			t.Fatalf("reports = %#v, want one failed in-progress report", item.reports)
		}
	})
}

// A reviewer that never answers ends the run as no progress once the bound
// passes: the follow-up is one generation, the ending happens once, and no
// loop follows (#1118, #1225).
func TestDeclaredNoChangeReviewerFollowUpBoundEndsAsNoProgress(t *testing.T) {
	const answeredEvidence = "forge list-reviews: comment-only reviewer feedback followed by a comment from the pull request's author without a push on head abc; 1 review(s) and 1 comment(s) observed; a reviewer decision on the questions is pending"
	item := &admissionSource{}
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	client := phaseClient(t, run)
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	followUp := &fakeReviewerFollowUp{}
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: status.KubePatchWriter{Client: client},
		Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
		PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
			return PRFeedbackEvidence{Verdict: PRFeedbackAnsweredQuestions, Evidence: answeredEvidence}, nil
		}),
		ReviewerFollowUp: followUp,
		Now:              func() time.Time { return now },
	}
	for pass := 0; pass < 2; pass++ {
		if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
			t.Fatalf("Reconcile() pass %d error = %v", pass, err)
		}
	}
	var waiting courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &waiting); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if waiting.Status.Phase != courierv1alpha1.PhaseVerifying || waiting.Status.ReviewerFollowUp == nil {
		t.Fatalf("phase = %q, follow-up = %#v, want the run holding its wait", waiting.Status.Phase, waiting.Status.ReviewerFollowUp)
	}
	// The bound passes without a reviewer answer: the next wake ends the run
	// as no progress.
	now = now.Add(defaultReviewerFollowUpBound)
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("bound Reconcile() error = %v", err)
	}
	var parked courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &parked); err != nil {
		t.Fatalf("get run after bound: %v", err)
	}
	if parked.Status.Phase != courierv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want the no-progress ending after the bound", parked.Status.Phase)
	}
	if len(item.reports) != 1 || item.reports[0].Result != source.ResultFailed || item.reports[0].State != source.StateInProgress {
		t.Fatalf("reports = %#v, want one failed in-progress report", item.reports)
	}
	if !strings.Contains(item.reports[0].Error, "bounded follow-up") {
		t.Fatalf("report error = %q, want it to name the expired bound", item.reports[0].Error)
	}
	// The ending is terminal: further wakes never post a second follow-up and
	// never re-report.
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("post-bound Reconcile() error = %v", err)
	}
	if followUp.posts != 1 {
		t.Fatalf("follow-up posts = %d, want exactly one across the whole wait", followUp.posts)
	}
	if len(item.reports) != 1 {
		t.Fatalf("reports = %#v, want the ending reported exactly once", item.reports)
	}
}

// A resolved reading that lands after the bound still settles: the bound
// exists so a silent reviewer parks the run, never to discard a positive,
// fully-gated resolution (#1118).
func TestDeclaredNoChangeReviewerFollowUpSettlesResolvedWakeAfterBound(t *testing.T) {
	const (
		answeredEvidence = "forge list-reviews: comment-only reviewer feedback followed by a comment from the pull request's author without a push on head abc; 1 review(s) and 1 comment(s) observed; a reviewer decision on the questions is pending"
		resolvedEvidence = "forge list-reviews: 1 approval(s) and no outstanding changes-requested decision on head abc; 2 review(s) observed"
	)
	item := &admissionSource{}
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	client := phaseClient(t, run)
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	followUp := &fakeReviewerFollowUp{}
	reads := 0
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: status.KubePatchWriter{Client: client},
		Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
		PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
			reads++
			if reads == 1 {
				return PRFeedbackEvidence{Verdict: PRFeedbackAnsweredQuestions, Evidence: answeredEvidence}, nil
			}
			return PRFeedbackEvidence{Verdict: PRFeedbackResolved, Evidence: resolvedEvidence}, nil
		}),
		ReviewerFollowUp: followUp,
		Now:              func() time.Time { return now },
	}
	for pass := 0; pass < 2; pass++ {
		if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
			t.Fatalf("Reconcile() pass %d error = %v", pass, err)
		}
	}
	// The bound passes, but the wake's fresh reading is a resolution.
	now = now.Add(defaultReviewerFollowUpBound)
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("bound Reconcile() error = %v", err)
	}
	var updated courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
		t.Fatalf("get run after bound: %v", err)
	}
	if updated.Status.Phase != courierv1alpha1.PhaseAwaitingReview {
		t.Fatalf("phase = %q, want the post-bound resolution to settle AwaitingReview", updated.Status.Phase)
	}
	if len(item.reports) != 1 || item.reports[0].Result != source.ResultAlreadyAddressed || item.reports[0].Evidence != resolvedEvidence {
		t.Fatalf("reports = %#v, want one already-addressed report carrying the fresh evidence", item.reports)
	}
}

// A posted follow-up ends on its wall-clock bound even when the check set
// never settles green: a pending observation delays the decision to the next
// wake and never defers the ending the bound promised (#1118, #1225).
func TestDeclaredNoChangeReviewerFollowUpBoundEndsWithUnsettledChecks(t *testing.T) {
	tests := []struct {
		name      string
		held      time.Duration
		wantPhase courierv1alpha1.Phase
	}{
		{
			name:      "bound passed ends without a settled-green observation",
			held:      defaultReviewerFollowUpBound,
			wantPhase: courierv1alpha1.PhaseFailed,
		},
		{
			name:      "open bound keeps waiting on pending checks",
			held:      defaultReviewerFollowUpBound / 2,
			wantPhase: courierv1alpha1.PhaseVerifying,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			item := &admissionSource{}
			started := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
			run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
			run.Spec.Mode = courierv1alpha1.ModeFixPR
			run.Status.DeclaredNoChange = true
			run.Status.ReviewerFollowUp = &courierv1alpha1.ReviewerFollowUpRecord{
				At:      metav1.NewTime(started),
				HeadSHA: "abc",
			}
			client := phaseClient(t, run)
			reads := 0
			followUp := &fakeReviewerFollowUp{}
			reconciler := &CoderRunReconciler{
				Client:       client,
				Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
				StatusWriter: status.KubePatchWriter{Client: client},
				Observer: fakeWorldObserver{observation: PRObservation{
					PR:     "42",
					Head:   "abc",
					Checks: []CheckObservation{{Name: "check-a", State: CheckStatePending}},
				}},
				PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
					reads++
					return PRFeedbackEvidence{}, nil
				}),
				ReviewerFollowUp: followUp,
				Now:              func() time.Time { return started.Add(tt.held) },
			}
			result, err := reconciler.Reconcile(context.Background(), admissionRequest("run"))
			if err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			var updated courierv1alpha1.CoderRun
			if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
				t.Fatalf("get run: %v", err)
			}
			if updated.Status.Phase != tt.wantPhase {
				t.Fatalf("phase = %q, want %s", updated.Status.Phase, tt.wantPhase)
			}
			if reads != 0 {
				t.Fatalf("resolver reads = %d, want the bound decision to need no forge read", reads)
			}
			if followUp.posts != 0 {
				t.Fatalf("follow-up posts = %d, want no second notice", followUp.posts)
			}
			if tt.wantPhase == courierv1alpha1.PhaseFailed {
				if len(item.reports) != 1 || item.reports[0].Result != source.ResultFailed || item.reports[0].State != source.StateInProgress {
					t.Fatalf("reports = %#v, want one failed in-progress report", item.reports)
				}
				if !strings.Contains(item.reports[0].Error, "bounded follow-up") {
					t.Fatalf("report error = %q, want it to name the expired bound", item.reports[0].Error)
				}
				return
			}
			if result.RequeueAfter != observationRequeueDelay {
				t.Fatalf("RequeueAfter = %v, want %v", result.RequeueAfter, observationRequeueDelay)
			}
			if len(item.reports) != 0 {
				t.Fatalf("reports = %#v, want none while the wait holds", item.reports)
			}
		})
	}
}

// TestDeclaredNoChangeConcreteHumanDecisionStillParks pins the one NeedsHuman
// route that remains in the no-change family (#1225): a fix-pr run whose
// coordinator explicitly declared a decision needing an operator still settles
// as the human block — the blocked result and the needs-human state stay with
// the explicit question, never with an operational failure.
func TestDeclaredNoChangeConcreteHumanDecisionStillParks(t *testing.T) {
	item := &admissionSource{}
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Spec.Source = "test"
	run.Spec.WorkItemID = "opaque-work-item"
	pod := coordinatorPodWithCategory(run, 2, "needs_decision", "coordinator needs a decision: which base?", string(courierv1alpha1.TerminalDiagnosticCategoryNeedsDecision))
	client := phaseClient(t, run, pod)
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: fakeStatusWriter{client: client},
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	var updated courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updated.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phase = %q, want NeedsHuman: an explicit question is the human decision that remains", updated.Status.Phase)
	}
	if len(item.transitions) != 1 || item.transitions[0] != source.StateNeedsHuman {
		t.Fatalf("source transitions = %#v, want [needs-human]; an explicit question parks the item", item.transitions)
	}
	if len(item.reports) != 1 {
		t.Fatalf("lifecycle reports = %#v, want exactly one", item.reports)
	}
	if item.reports[0].Result != source.ResultBlocked || item.reports[0].State != source.StateNeedsHuman {
		t.Fatalf("report = %#v, want the blocked result and the needs-human state", item.reports[0])
	}
}

// TestDeclaredNoChangeFailureReportRetriesWithSameReason proves a declared
// no-change settlement that ended Failed keeps its disposition across a
// transient report failure: the pending condition carries the bounded
// no-change failure reason, and the retry republishes exactly one more failed
// report with the same result, state, and reason — never an altered or
// already-addressed claim (#1225).
func TestDeclaredNoChangeFailureReportRetriesWithSameReason(t *testing.T) {
	const unresolvedEvidence = "forge list-reviews: 1 reviewer(s) hold a changes-requested decision on head abc; 1 review(s) observed"
	const reason = "no changes pushed; " + unresolvedEvidence + "; the queued feedback is unresolved work and the item is returned for repair, not resolved"
	item := &admissionSource{reportErrors: []error{errors.New("transient report failure")}}
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	client := phaseClient(t, run)
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: status.KubePatchWriter{Client: client},
		Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
		PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
			return PRFeedbackEvidence{Verdict: PRFeedbackUnresolved, Evidence: unresolvedEvidence}, nil
		}),
	}
	// The first pass records the green candidate; the second settles as the
	// operational failure and fails to report, leaving the pending condition
	// that carries the bounded reason.
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("first Reconcile() error = %v", err)
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("second Reconcile() error = %v", err)
	}
	var pending courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &pending); err != nil {
		t.Fatalf("get run after failed report: %v", err)
	}
	if pending.Status.Phase != courierv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want Failed", pending.Status.Phase)
	}
	if len(item.reports) != 1 || item.reports[0].Result != source.ResultFailed || item.reports[0].State != source.StateInProgress || item.reports[0].Error != reason {
		t.Fatalf("reports = %#v, want one failed report carrying the bounded reason", item.reports)
	}
	cond := apimeta.FindStatusCondition(pending.Status.Conditions, lifecycleReportedCondition)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != lifecycleReportPendingNoChangeFailureReason || cond.Message != reason {
		t.Fatalf("LifecycleReported = %#v, want False/%s carrying the bounded reason", cond, lifecycleReportPendingNoChangeFailureReason)
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("retry Reconcile() error = %v", err)
	}
	if len(item.reports) != 2 {
		t.Fatalf("reports = %#v, want the retry to republish exactly one more", item.reports)
	}
	retry := item.reports[1]
	if retry.Result != source.ResultFailed || retry.State != source.StateInProgress || retry.Error != reason {
		t.Fatalf("retry report = %#v, want the same failed report with the same reason", retry)
	}
	var updated courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
		t.Fatalf("get run after retry: %v", err)
	}
	cond = apimeta.FindStatusCondition(updated.Status.Conditions, lifecycleReportedCondition)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != lifecycleReportPublishedReason {
		t.Fatalf("LifecycleReported = %#v, want True/Published after the retry", cond)
	}
}

// verifiedFollowUpPoster is the reviewer follow-up write seam of a run whose
// posting identity also answers the trusted-origin identity seam (#1206): the
// forge login the notice is attributed to, resolved the way the posting
// credential itself answers. An empty publisher models a posting identity that
// cannot vouch for itself, which leaves the notice unestablished and exempts no
// comment.
type verifiedFollowUpPoster struct {
	fakeReviewerFollowUp
	publisher string
}

func (f *verifiedFollowUpPoster) FollowUpPublisher(context.Context, string) (string, error) {
	if strings.TrimSpace(f.publisher) == "" {
		return "", errors.New("follow-up identity cannot vouch for itself")
	}
	return f.publisher, nil
}

// followUpNoticeCase is one fence-boundary case for the run's own trusted
// reviewer follow-up notice (#1206). The zero case is the verified notice
// exactly as the producer posted it.
type followUpNoticeCase struct {
	// rebind re-renders the captured notice with altered binding fields and
	// the payload intact — a well-formed notice from another context.
	rebind func(forge.StatusNoticeBinding) forge.StatusNoticeBinding
	// editBody alters the notice payload, so the body no longer digests to
	// the marker's digest.
	editBody bool
	// mutateFromRead applies rebind/editBody only from that resolver read
	// onward (zero applies them to every read), modeling an edit that lands
	// between the settlement and the report retry.
	mutateFromRead int
	// noticeAuthor overrides the login the notice comment is attributed to.
	noticeAuthor string
	// noticeUpdated overrides the forge-reported update time of the notice.
	noticeUpdated string
	// noticeUntimed models a forge response reporting neither the notice's
	// publication nor its update time.
	noticeUntimed bool
	// humanAfter adds a human comment newer than the approval beside the
	// notice.
	humanAfter bool
}

// followUpNoticeResolver classifies the real forge shape through the real
// classifier (#1206): the answered comment-only question round holds until
// the producer's notice is captured, and the listing then also carries the
// reviewer's approval — timed after the answered read and before the notice's
// delayed delivery — and the notice exactly as the producer posted it, with
// the case's mutation applied. The notices parameter is the controller's own
// trusted context, built from the durable record and the posting identity.
func followUpNoticeResolver(poster *verifiedFollowUpPoster, tc followUpNoticeCase, noticesSeen *[]PRFeedbackNotices) PRFeedbackResolverFunc {
	reads := 0
	return PRFeedbackResolverFunc(func(_ context.Context, repo string, number int, headSHA string, notices PRFeedbackNotices) (PRFeedbackEvidence, error) {
		reads++
		if noticesSeen != nil {
			*noticesSeen = append(*noticesSeen, notices)
		}
		reviews := []forge.Review{{
			Author: "reviewer", AuthorAssociation: "MEMBER", State: "COMMENTED",
			Commit: headSHA, SubmittedAt: "2026-02-05T04:00:00Z",
		}}
		comments := []forge.Comment{{
			Author: "fix-author", Body: "answered the reviewer's questions",
			CreatedAt: "2026-02-05T04:01:00Z", UpdatedAt: "2026-02-05T04:01:00Z",
		}}
		if poster.posts > 0 {
			body := poster.bodies[0]
			if (tc.rebind != nil || tc.editBody) && (tc.mutateFromRead == 0 || reads >= tc.mutateFromRead) {
				if tc.rebind != nil {
					if binding, ok := forge.ParseStatusNoticeBinding(body); ok {
						_, payload, _ := strings.Cut(body, "\n")
						body = forge.StatusNoticeMarkerLine(tc.rebind(binding)) + "\n" + payload
					}
				}
				if tc.editBody {
					firstLine, payload, _ := strings.Cut(body, "\n")
					body = firstLine + "\n" + payload + " (edited)"
				}
			}
			author := tc.noticeAuthor
			if author == "" {
				author = "courier-bot"
			}
			created, updated := "2026-02-05T04:04:00Z", "2026-02-05T04:04:00Z"
			if tc.noticeUpdated != "" {
				updated = tc.noticeUpdated
			}
			if tc.noticeUntimed {
				created, updated = "", ""
			}
			comments = append(comments, forge.Comment{Author: author, Body: body, CreatedAt: created, UpdatedAt: updated})
			if tc.humanAfter {
				comments = append(comments, forge.Comment{
					Author: "human-reviewer", Body: "also check the migration script",
					CreatedAt: "2026-02-05T04:05:00Z", UpdatedAt: "2026-02-05T04:05:00Z",
				})
			}
			reviews = append(reviews, forge.Review{
				Author: "approver", AuthorAssociation: "MEMBER", State: "APPROVED",
				Commit: headSHA, SubmittedAt: "2026-02-05T04:03:00Z",
			})
		}
		return ClassifyPRFeedback(repo, reviews, comments, nil, headSHA, PRFeedbackTrust{Author: "fix-author"}, notices), nil
	})
}

// The trusted status notice (#1206): the run's own reviewer follow-up notice —
// the one Courier write inside the settlement lifecycle — is traced through
// its real producer. The answered round posts the notice through the configured
// seam; the reviewer's approval lands between that answered read and the
// notice's delayed delivery; and the settlement reading classifies the listing
// through the real classifier with the controller's trusted context, so the
// verified notice never fences the approval and the already-addressed outcome
// settles and republishes on the report retry.
func TestDeclaredNoChangeSettlesPastVerifiedReviewerFollowUpNotice(t *testing.T) {
	item := &admissionSource{reportErrors: []error{errors.New("transient report failure")}}
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	client := phaseClient(t, run)
	poster := &verifiedFollowUpPoster{publisher: "courier-bot"}
	var noticesSeen []PRFeedbackNotices
	reconciler := &CoderRunReconciler{
		Client:           client,
		Sources:          NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter:     status.KubePatchWriter{Client: client},
		Observer:         fakeWorldObserver{observation: greenObservation("abc", "check-a")},
		PRFeedback:       followUpNoticeResolver(poster, followUpNoticeCase{}, &noticesSeen),
		ReviewerFollowUp: poster,
	}
	// The first reconcile establishes the green fingerprint; the settlement
	// wake reads the answered round and posts the notice; the follow-up wake
	// reads the approval and the delivered notice, settles, and fails to
	// report.
	for pass := 0; pass < 3; pass++ {
		if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
			t.Fatalf("Reconcile() pass %d error = %v", pass, err)
		}
	}
	if poster.posts != 1 {
		t.Fatalf("follow-up posts = %d, want exactly one", poster.posts)
	}
	var settled courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &settled); err != nil {
		t.Fatalf("get run after settlement: %v", err)
	}
	if settled.Status.Phase != courierv1alpha1.PhaseAwaitingReview {
		t.Fatalf("phase = %q, want the verified notice past fencing the approval into AwaitingReview", settled.Status.Phase)
	}
	if settled.Status.ReviewerFollowUp == nil {
		t.Fatal("ReviewerFollowUp = nil, want the durable record to stand")
	}
	recordedAt := settled.Status.ReviewerFollowUp.At.Time.UTC().Format(time.RFC3339)

	// The producer's notice carries the trusted binding: its type, run,
	// repository, reference, head, and generating generation, and its body
	// digests to the marker's digest.
	binding, ok := forge.ParseStatusNoticeBinding(poster.bodies[0])
	if !ok {
		t.Fatalf("posted notice first line = %q, want a trusted status notice marker", firstLineOf(poster.bodies[0]))
	}
	if binding.Type != forge.StatusNoticeTypeReviewerFollowUp || binding.RunID != "run" ||
		binding.Repo != "acme/widgets" || binding.Ref != 42 || binding.Head != "abc" || binding.At != recordedAt {
		t.Fatalf("notice binding = %#v, want the reviewer-followup binding for this run, PR, head, and generation", binding)
	}
	if forge.StatusNoticeBodyDigest(poster.bodies[0]) != binding.Digest {
		t.Fatal("posted notice body does not digest to its marker's digest")
	}

	// The controller's trusted context carried the recording identity, run,
	// reference, generation, head, and the posting credential's publisher.
	if len(noticesSeen) < 2 {
		t.Fatalf("notices seen = %d, want the settlement reads recorded", len(noticesSeen))
	}
	notices := noticesSeen[1]
	if notices.Publisher != "courier-bot" || notices.RunID != "run" || notices.Ref != 42 ||
		notices.FollowUpAt != recordedAt || notices.FollowUpHead != "abc" {
		t.Fatalf("notices context = %#v, want the recorded follow-up identity under the posting publisher", notices)
	}
	if len(item.reports) != 1 || item.reports[0].Result != source.ResultAlreadyAddressed {
		t.Fatalf("reports = %#v, want the failed already-addressed report", item.reports)
	}
	cond := apimeta.FindStatusCondition(settled.Status.Conditions, lifecycleReportedCondition)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != lifecycleReportPendingAlreadyAddressedReason {
		t.Fatalf("LifecycleReported = %#v, want the pending already-addressed condition after the failed report", cond)
	}

	// The report retry re-reads the forge with the verified notice still in
	// the listing and republishes the fresh evidence — never the stored claim.
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("retry Reconcile() error = %v", err)
	}
	var updated courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &updated); err != nil {
		t.Fatalf("get run after retry: %v", err)
	}
	if updated.Status.Phase != courierv1alpha1.PhaseAwaitingReview {
		t.Fatalf("phase = %q, want the retry to hold AwaitingReview", updated.Status.Phase)
	}
	if len(item.reports) != 2 {
		t.Fatalf("reports = %#v, want the failed settle report and exactly one retry report", item.reports)
	}
	retry := item.reports[1]
	if retry.Result != source.ResultAlreadyAddressed || retry.State != source.StateInReview {
		t.Fatalf("retry report = %#v, want the fresh already-addressed report", retry)
	}
	if !strings.Contains(retry.Evidence, "1 approval(s)") {
		t.Fatalf("retry evidence = %q, want the fresh resolved reading", retry.Evidence)
	}
	cond = apimeta.FindStatusCondition(updated.Status.Conditions, lifecycleReportedCondition)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != lifecycleReportPublishedReason {
		t.Fatalf("LifecycleReported = %#v, want True/Published after the retry", cond)
	}
}

// A notice edited in place between the settlement and the report retry fails
// the retry's fresh re-read: the verified notice is no longer the published
// body's proof, the stale already-addressed claim is never republished, and
// the run parks (#1206).
func TestDeclaredNoChangeFollowUpNoticeRetryReReadsTrust(t *testing.T) {
	item := &admissionSource{reportErrors: []error{errors.New("transient report failure")}}
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	client := phaseClient(t, run)
	poster := &verifiedFollowUpPoster{publisher: "courier-bot"}
	reconciler := &CoderRunReconciler{
		Client:           client,
		Sources:          NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter:     status.KubePatchWriter{Client: client},
		Observer:         fakeWorldObserver{observation: greenObservation("abc", "check-a")},
		PRFeedback:       followUpNoticeResolver(poster, followUpNoticeCase{editBody: true, mutateFromRead: 3}, nil),
		ReviewerFollowUp: poster,
	}
	for pass := 0; pass < 3; pass++ {
		if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
			t.Fatalf("Reconcile() pass %d error = %v", pass, err)
		}
	}
	var settled courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &settled); err != nil {
		t.Fatalf("get run after settlement: %v", err)
	}
	if settled.Status.Phase != courierv1alpha1.PhaseAwaitingReview {
		t.Fatalf("phase = %q, want the verified notice to settle the initial reading", settled.Status.Phase)
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("retry Reconcile() error = %v", err)
	}
	var parked courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &parked); err != nil {
		t.Fatalf("get run after retry: %v", err)
	}
	if parked.Status.Phase != courierv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want the unverified reading to end as no progress instead of republishing", parked.Status.Phase)
	}
	if len(item.reports) != 2 {
		t.Fatalf("reports = %#v, want the failed settle report and the retry report", item.reports)
	}
	if item.reports[1].Result == source.ResultAlreadyAddressed {
		t.Fatalf("retry report = %#v, want the stale already-addressed claim never republished", item.reports[1])
	}
	if item.reports[1].Result != source.ResultFailed || item.reports[1].State != source.StateInProgress {
		t.Fatalf("retry report = %#v, want a failed in-progress report from the unverified re-read", item.reports[1])
	}
}

// Every fence boundary of the trusted status notice (#1206): a comment is
// exempted only when the trusted publication evidence proves its type,
// unchanged content, repository, pull request, exact attempt, and head commit.
// A marker or bot login alone proves nothing, and every other newer comment —
// human or Courier's — keeps standing as feedback and parks the settlement.
func TestDeclaredNoChangeReviewerFollowUpNoticeFenceBoundaries(t *testing.T) {
	tests := []struct {
		name      string
		notice    followUpNoticeCase
		publisher string
	}{
		{
			name: "a notice bound to another head stays feedback",
			notice: followUpNoticeCase{rebind: func(b forge.StatusNoticeBinding) forge.StatusNoticeBinding {
				b.Head = "def5678901234567890123456789012345678901"
				return b
			}},
			publisher: "courier-bot",
		},
		{
			name:      "a notice from an earlier run stays feedback",
			notice:    followUpNoticeCase{rebind: func(b forge.StatusNoticeBinding) forge.StatusNoticeBinding { b.RunID = "earlier-run"; return b }},
			publisher: "courier-bot",
		},
		{
			name:      "a notice from another generation stays feedback",
			notice:    followUpNoticeCase{rebind: func(b forge.StatusNoticeBinding) forge.StatusNoticeBinding { b.At = "2026-02-05T03:00:00Z"; return b }},
			publisher: "courier-bot",
		},
		{
			name:      "a decision notice stays feedback however it is marked",
			notice:    followUpNoticeCase{rebind: func(b forge.StatusNoticeBinding) forge.StatusNoticeBinding { b.Type = "needs-decision"; return b }},
			publisher: "courier-bot",
		},
		{
			name:      "a copied marker from another account stays feedback",
			notice:    followUpNoticeCase{noticeAuthor: "someone-else"},
			publisher: "courier-bot",
		},
		{
			name:      "an edited notice body stays feedback",
			notice:    followUpNoticeCase{editBody: true},
			publisher: "courier-bot",
		},
		{
			name:      "a notice edited after publication stays feedback",
			notice:    followUpNoticeCase{noticeUpdated: "2026-02-05T04:06:00Z"},
			publisher: "courier-bot",
		},
		{
			name:      "a notice the forge does not fully time stays feedback",
			notice:    followUpNoticeCase{noticeUntimed: true},
			publisher: "courier-bot",
		},
		{
			name:      "a verified notice beside newer human feedback stays a fence",
			notice:    followUpNoticeCase{humanAfter: true},
			publisher: "courier-bot",
		},
		{
			name:      "an unresolved publisher identity exempts no notice",
			notice:    followUpNoticeCase{},
			publisher: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			item := &admissionSource{}
			run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
			run.Spec.Mode = courierv1alpha1.ModeFixPR
			run.Status.DeclaredNoChange = true
			client := phaseClient(t, run)
			poster := &verifiedFollowUpPoster{publisher: tt.publisher}
			reconciler := &CoderRunReconciler{
				Client:           client,
				Sources:          NewSourceRegistry(map[string]source.Adapter{"test": item}),
				StatusWriter:     status.KubePatchWriter{Client: client},
				Observer:         fakeWorldObserver{observation: greenObservation("abc", "check-a")},
				PRFeedback:       followUpNoticeResolver(poster, tt.notice, nil),
				ReviewerFollowUp: poster,
			}
			for pass := 0; pass < 3; pass++ {
				if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
					t.Fatalf("Reconcile() pass %d error = %v", pass, err)
				}
			}
			var parked courierv1alpha1.CoderRun
			if err := client.Get(context.Background(), admissionKey("run"), &parked); err != nil {
				t.Fatalf("get run: %v", err)
			}
			if parked.Status.Phase != courierv1alpha1.PhaseFailed {
				t.Fatalf("phase = %q, want unverified notice feedback to end as no progress", parked.Status.Phase)
			}
			if len(item.reports) != 1 || item.reports[0].Result != source.ResultFailed || item.reports[0].State != source.StateInProgress {
				t.Fatalf("reports = %#v, want one failed in-progress report", item.reports)
			}
			if poster.posts != 1 {
				t.Fatalf("follow-up posts = %d, want exactly one", poster.posts)
			}
		})
	}
}

func firstLineOf(body string) string {
	line, _, _ := strings.Cut(body, "\n")
	return line
}

// A reviewer that never answers ends in the operator park once the bound
// passes: the follow-up is one generation, the park happens once, and no loop
// follows (#1118).
func TestDeclaredNoChangeReviewerFollowUpBoundParksForOperator(t *testing.T) {
	const answeredEvidence = "forge list-reviews: comment-only reviewer feedback followed by a comment from the pull request's author without a push on head abc; 1 review(s) and 1 comment(s) observed; a reviewer decision on the questions is pending"
	item := &admissionSource{}
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	client := phaseClient(t, run)
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	followUp := &fakeReviewerFollowUp{}
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter: status.KubePatchWriter{Client: client},
		Observer:     fakeWorldObserver{observation: greenObservation("abc", "check-a")},
		PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error) {
			return PRFeedbackEvidence{Verdict: PRFeedbackAnsweredQuestions, Evidence: answeredEvidence}, nil
		}),
		ReviewerFollowUp: followUp,
		Now:              func() time.Time { return now },
	}
	for pass := 0; pass < 2; pass++ {
		if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
			t.Fatalf("Reconcile() pass %d error = %v", pass, err)
		}
	}
	var waiting courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &waiting); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if waiting.Status.Phase != courierv1alpha1.PhaseVerifying || waiting.Status.ReviewerFollowUp == nil {
		t.Fatalf("phase = %q, follow-up = %#v, want the run holding its wait", waiting.Status.Phase, waiting.Status.ReviewerFollowUp)
	}
	// The bound passes without a reviewer answer: the next wake parks.
	now = now.Add(defaultReviewerFollowUpBound)
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("bound Reconcile() error = %v", err)
	}
	var parked courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("run"), &parked); err != nil {
		t.Fatalf("get run after bound: %v", err)
	}
	if parked.Status.Phase != courierv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want the no-progress ending after the bound", parked.Status.Phase)
	}
	if len(item.reports) != 1 || item.reports[0].Result != source.ResultFailed || item.reports[0].State != source.StateInProgress {
		t.Fatalf("reports = %#v, want one failed in-progress report", item.reports)
	}
	if !strings.Contains(item.reports[0].Error, "bounded follow-up") {
		t.Fatalf("report error = %q, want it to name the expired bound", item.reports[0].Error)
	}
	// The park is terminal: further wakes never post a second follow-up and
	// never re-report.
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("post-bound Reconcile() error = %v", err)
	}
	if followUp.posts != 1 {
		t.Fatalf("follow-up posts = %d, want exactly one across the whole wait", followUp.posts)
	}
	if len(item.reports) != 1 {
		t.Fatalf("reports = %#v, want the park reported exactly once", item.reports)
	}
}

// A resolved reading that lands after the bound still settles: the bound
// exists so a silent reviewer parks the run, never to discard a positive,
// fully-gated resolution (#1118).
