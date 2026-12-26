package controller

import (
	"context"
	"fmt"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/source"
)

// The inbound half of the escalation lane transfer (#1169): a transferred
// run's claim can be refused because the escalation brief the source delivered
// with the work could not be acknowledged. That refusal can never clear by
// retrying the same claim, so the run fails terminally with an
// infrastructure-failure diagnostic — and because the claim was refused before
// any lease was acquired, nothing is held (no release is attempted) and no
// lifecycle report is published: an unacquired task reports no execution
// failure. These tests pin that ending, and that the new branch leaves the
// ordinary claim failure (retryable at Pending) and the stale-work refusal
// (the run is dropped) unchanged.

// refusedBriefAdmissionSource refuses the claim the way a delivering peer does
// when the escalation brief acknowledgment does not match (#1169): the peer
// keeps the hand-off available and refuses any claim that does not echo the
// exact stored brief.
type refusedBriefAdmissionSource struct{ admissionSource }

func (*refusedBriefAdmissionSource) ClaimWithReceipt(_ context.Context, _ source.WorkItem) (source.WorkItem, error) {
	return source.WorkItem{}, fmt.Errorf("%w: escalation brief acknowledgment required", source.ErrEscalationBriefRefused)
}

func TestInboundEscalationBriefRefusedSettlesRunFailed(t *testing.T) {
	pending := admissionRun("refused-brief", "local", courierv1alpha1.PhasePending)
	pending.UID = types.UID("run-uid")
	client := admissionClient(t, admissionLane("local", 1), pending)
	src := &refusedBriefAdmissionSource{}
	// No StatusWriter: the fallback writer applies the operator status patch
	// verbatim, so the terminal diagnostic persists exactly as the production
	// status subresource would carry it.
	reconciler := &CoderRunReconciler{
		Client:    client,
		APIReader: client,
		Sources:   NewSourceRegistry(map[string]source.Adapter{"test": src}),
	}

	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("refused-brief")); err != nil {
		t.Fatalf("Reconcile() error = %v, want the refusal handled terminally", err)
	}
	var run courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("refused-brief"), &run); err != nil {
		t.Fatalf("get refused-brief run: %v", err)
	}
	if run.Status.Phase != courierv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want Failed", run.Status.Phase)
	}
	diagnostic := run.Status.TerminalDiagnostic
	if diagnostic == nil {
		t.Fatal("terminal diagnostic = nil, want the refusal diagnostic")
	}
	if diagnostic.Category != courierv1alpha1.TerminalDiagnosticCategoryInfrastructureFailure {
		t.Fatalf("diagnostic category = %q, want %q", diagnostic.Category, courierv1alpha1.TerminalDiagnosticCategoryInfrastructureFailure)
	}
	if diagnostic.Reason == "" {
		t.Fatal("diagnostic reason = empty, want the bounded cause")
	}
	if len(diagnostic.Reason) > 1024 {
		t.Fatalf("diagnostic reason = %d bytes, want <= 1024", len(diagnostic.Reason))
	}
	// The claim was refused, so nothing is held: the terminalization must not
	// attempt a release.
	if len(src.released) != 0 {
		t.Fatalf("source releases = %#v, want none: the claim was refused, so nothing is held", src.released)
	}
	// The run never acquired the work: the terminalization publishes no
	// lifecycle report, because a failed report would fire the source's
	// failed-attempt accounting for an execution that never ran (#1169 review).
	if len(src.reports) != 0 {
		t.Fatalf("reports = %#v, want none: an unacquired task reports no execution failure", src.reports)
	}
	// The report condition settles as NotRequired in the terminalization patch:
	// the run stays reclaimable and the report-retry path never re-arms.
	cond := apimeta.FindStatusCondition(run.Status.Conditions, courierv1alpha1.ConditionLifecycleReported)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != lifecycleReportNotRequiredReason {
		t.Fatalf("LifecycleReported = %+v, want True/%s", cond, lifecycleReportNotRequiredReason)
	}
}

// TestInboundEscalationBriefRefusedLeavesGenericClaimFailurePending pins the
// unchanged behavior beside the new branch: a claim that fails for a generic
// reason is still returned as a reconcile error and leaves the run Pending,
// never terminalized as a brief refusal.
func TestInboundEscalationBriefRefusedLeavesGenericClaimFailurePending(t *testing.T) {
	client := admissionClient(t, admissionLane("local", 1), admissionRun("transient-brief", "local", courierv1alpha1.PhasePending))
	reconciler := admissionReconciler(client)
	reconciler.Sources = NewSourceRegistry(map[string]source.Adapter{"test": &transientReceiptAdmissionSource{}})

	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("transient-brief")); err == nil {
		t.Fatal("Reconcile() error = nil, want the claim failure")
	}
	var run courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("transient-brief"), &run); err != nil {
		t.Fatalf("get transient-brief run: %v, want the run kept for a retry", err)
	}
	if run.Status.Phase != courierv1alpha1.PhasePending {
		t.Fatalf("phase = %q, want Pending", run.Status.Phase)
	}
}

// TestInboundEscalationBriefRefusedKeepsStaleWorkDeletion pins the unchanged
// behavior beside the new branch: a stale-work refusal still drops the run
// instead of leaving it Pending, exactly as before the brief-refusal branch.
func TestInboundEscalationBriefRefusedKeepsStaleWorkDeletion(t *testing.T) {
	client := admissionClient(t, admissionLane("local", 1), admissionRun("stale-brief", "local", courierv1alpha1.PhasePending))
	reconciler := admissionReconciler(client)
	reconciler.Sources = NewSourceRegistry(map[string]source.Adapter{"test": &refusingReceiptAdmissionSource{}})

	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("stale-brief")); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	var run courierv1alpha1.CoderRun
	err := client.Get(context.Background(), admissionKey("stale-brief"), &run)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("get stale-brief run error = %v, want NotFound; a stale-work refusal must still drop the run", err)
	}
}
