package controller

import (
	"context"
	"errors"
	"testing"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/source"
	"github.com/misospace/courier/internal/status"
)

// The evidence-gated no-change settlement (#1025): a declared no-change on an
// open, green fix-pr pull request settles AwaitingReview with the source's
// already-addressed result only on a positive resolved forge reading; every
// other reading — no resolver, a failed read, or unresolved feedback — fails
// closed to the recoverable BlockedExternal wait.
func TestDeclaredNoChangeSettlesOnlyOnResolvedForgeEvidence(t *testing.T) {
	const evidence = "forge list-reviews: no changes-requested review on head abc; 1 review(s) observed; 0 changes-requested on older commits are stale"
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
			name: "unresolved reading fails closed",
			resolver: PRFeedbackResolverFunc(func(context.Context, string, int, string) (PRFeedbackEvidence, error) {
				return PRFeedbackEvidence{Verdict: PRFeedbackUnresolved, Evidence: "forge list-reviews: 1 changes-requested review(s) on head abc; 1 review(s) observed"}, nil
			}),
			wantPhase:  courierv1alpha1.PhaseBlockedExternal,
			wantResult: source.ResultBlockedExternal,
			wantState:  source.StateInProgress,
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

// A transient report failure must reproduce the already-addressed settlement
// exactly on retry: the pending condition carries the bounded evidence, and
// the retry republishes the same already-addressed report — never a push
// claim and never the recoverable wait.
func TestDeclaredNoChangeAlreadyAddressedReportRetriesWithSameEvidence(t *testing.T) {
	const evidence = "forge list-reviews: no changes-requested review on head abc; 0 review(s) observed; 0 changes-requested on older commits are stale"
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
		PRFeedback: PRFeedbackResolverFunc(func(context.Context, string, int, string) (PRFeedbackEvidence, error) {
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
