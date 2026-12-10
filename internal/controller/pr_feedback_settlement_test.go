package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/source"
	"github.com/misospace/courier/internal/status"
)

// The evidence-gated no-change settlement (#1025): a declared no-change on an
// open, green fix-pr pull request settles AwaitingReview with the source's
// already-addressed result only on a positive resolved forge reading. A reading
// that could not be taken (no resolver or a failed read) fails closed to the
// recoverable BlockedExternal wait; a definite reading that is not a positive
// resolution (unresolved feedback, or a reading that establishes no decision)
// parks for an operator via NeedsHuman so unchanged evidence is never replayed.
func TestDeclaredNoChangeSettlesOnlyOnResolvedForgeEvidence(t *testing.T) {
	const evidence = "forge list-reviews: 1 human approval(s) and no outstanding changes-requested decision on head abc; 2 review(s) observed"
	tests := []struct {
		name         string
		resolver     PRFeedbackResolver
		wantPhase    courierv1alpha1.Phase
		wantResult   source.Result
		wantState    source.State
		wantEvidence string
	}{
		{
			name: "resolved reading settles already-addressed",
			resolver: PRFeedbackResolverFunc(func(_ context.Context, repo string, number int, headSHA string) (PRFeedbackEvidence, error) {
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
			name: "unresolved reading parks for an operator",
			resolver: PRFeedbackResolverFunc(func(context.Context, string, int, string) (PRFeedbackEvidence, error) {
				return PRFeedbackEvidence{Verdict: PRFeedbackUnresolved, Evidence: "forge list-reviews: 1 reviewer(s) hold a changes-requested decision on head abc; 1 review(s) observed"}, nil
			}),
			wantPhase:  courierv1alpha1.PhaseNeedsHuman,
			wantResult: source.ResultBlocked,
			wantState:  source.StateNeedsHuman,
		},
		{
			name: "unknown reading parks for an operator",
			resolver: PRFeedbackResolverFunc(func(context.Context, string, int, string) (PRFeedbackEvidence, error) {
				return PRFeedbackEvidence{Verdict: PRFeedbackUnknown, Evidence: "forge list-reviews: no review decision on head abc; 1 review(s) observed; only an approved review decision settles resolution"}, nil
			}),
			wantPhase:  courierv1alpha1.PhaseNeedsHuman,
			wantResult: source.ResultBlocked,
			wantState:  source.StateNeedsHuman,
		},
		{
			name: "failed read fails closed",
			resolver: PRFeedbackResolverFunc(func(context.Context, string, int, string) (PRFeedbackEvidence, error) {
				return PRFeedbackEvidence{}, errors.New("forge list-reviews unavailable")
			}),
			wantPhase:  courierv1alpha1.PhaseBlockedExternal,
			wantResult: source.ResultBlockedExternal,
			wantState:  source.StateInProgress,
		},
		{
			name:       "no resolver fails closed",
			resolver:   nil,
			wantPhase:  courierv1alpha1.PhaseBlockedExternal,
			wantResult: source.ResultBlockedExternal,
			wantState:  source.StateInProgress,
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
			cond := apimeta.FindStatusCondition(updated.Status.Conditions, lifecycleReportedCondition)
			if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != lifecycleReportPublishedReason {
				t.Fatalf("LifecycleReported = %#v, want True/Published after the successful report", cond)
			}
		})
	}
}

// A re-presented attempt against unchanged feedback evidence must never drift
// into settlement: comment-only evidence — a fresh review comment or human
// request without a push — parks for an operator on every attempt exactly as
// the first did, never a recoverable re-offer and never an already-addressed
// claim (#1025).
func TestDeclaredNoChangeReofferOnUnchangedEvidenceParksForOperator(t *testing.T) {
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
			PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string) (PRFeedbackEvidence, error) {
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
		t.Fatalf("reports = %#v, want one wait report per attempt", item.reports)
	}
	for _, report := range item.reports {
		if report.Result != source.ResultBlocked {
			t.Fatalf("report result = %q, want the operator park, never %q", report.Result, source.ResultAlreadyAddressed)
		}
	}
}

// A transient report failure must reproduce the already-addressed settlement
// exactly on retry: the pending condition carries the bounded evidence, and
// the retry re-reads the forge — against the head the settlement observed,
// recorded even when it differs from the claim-time head — then republishes
// the same already-addressed report, never a push claim and never the
// recoverable wait.
func TestDeclaredNoChangeAlreadyAddressedReportRetriesWithSameEvidence(t *testing.T) {
	const evidence = "forge list-reviews: 1 human approval(s) and no outstanding changes-requested decision on head abc; 1 review(s) observed"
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
		PRFeedback: PRFeedbackResolverFunc(func(_ context.Context, repo string, number int, headSHA string) (PRFeedbackEvidence, error) {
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
// the stored evidence, and the fresh reading decides — a changes-requested
// reading parks the run for an operator, and a reading that could not be taken
// fails closed to the recoverable wait (#1025).
func TestDeclaredNoChangeAlreadyAddressedRetryReReadsForge(t *testing.T) {
	const resolvedEvidence = "forge list-reviews: 1 human approval(s) and no outstanding changes-requested decision on head abc; 1 review(s) observed"
	tests := []struct {
		name       string
		reread     PRFeedbackEvidence
		rereadErr  error
		wantPhase  courierv1alpha1.Phase
		wantResult source.Result
		wantState  source.State
	}{
		{
			name:       "fresh changes-requested parks instead of republishing",
			reread:     PRFeedbackEvidence{Verdict: PRFeedbackUnresolved, Evidence: "forge list-reviews: 1 reviewer(s) hold a changes-requested decision on head abc; 2 review(s) observed"},
			wantPhase:  courierv1alpha1.PhaseNeedsHuman,
			wantResult: source.ResultBlocked,
			wantState:  source.StateNeedsHuman,
		},
		{
			name:       "fresh unknown reading parks instead of republishing",
			reread:     PRFeedbackEvidence{Verdict: PRFeedbackUnknown, Evidence: "forge list-reviews: no review decision on head abc; 1 review(s) observed; only an approved review decision settles resolution"},
			wantPhase:  courierv1alpha1.PhaseNeedsHuman,
			wantResult: source.ResultBlocked,
			wantState:  source.StateNeedsHuman,
		},
		{
			name:       "fresh read failure waits recoverably",
			rereadErr:  errors.New("forge list-reviews unavailable"),
			wantPhase:  courierv1alpha1.PhaseBlockedExternal,
			wantResult: source.ResultBlockedExternal,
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
				PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string) (PRFeedbackEvidence, error) {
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

// A run settled before the settle-head field existed carries no recorded head;
// its delayed retry falls back to the claim-time head rather than failing the
// read outright, so the upgrade never strands an in-flight pending report.
func TestDeclaredNoChangeAlreadyAddressedRetryFallsBackToClaimHead(t *testing.T) {
	const evidence = "forge list-reviews: 1 human approval(s) and no outstanding changes-requested decision on head legacy-head; 1 review(s) observed"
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
		PRFeedback: PRFeedbackResolverFunc(func(_ context.Context, repo string, number int, headSHA string) (PRFeedbackEvidence, error) {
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
