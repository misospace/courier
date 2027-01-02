package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/source"
)

const admissionNamespace = "default"

func TestAdmittedCountOnlyCountsClaimedAndRunningOnLane(t *testing.T) {
	runs := []courierv1alpha1.CoderRun{
		{Spec: courierv1alpha1.CoderRunSpec{Lane: "local"}, Status: courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhaseClaimed}},
		{Spec: courierv1alpha1.CoderRunSpec{Lane: "local"}, Status: courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhaseRunning}},
		{Spec: courierv1alpha1.CoderRunSpec{Lane: "local"}, Status: courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhaseVerifying}},
		{Spec: courierv1alpha1.CoderRunSpec{Lane: "local"}, Status: courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhasePending}},
		{Spec: courierv1alpha1.CoderRunSpec{Lane: "local"}, Status: courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhaseAwaitingReview}},
		{Spec: courierv1alpha1.CoderRunSpec{Lane: "local"}, Status: courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhaseHandedOff}},
		{Spec: courierv1alpha1.CoderRunSpec{Lane: "local"}, Status: courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhaseNeedsHuman}},
		{Spec: courierv1alpha1.CoderRunSpec{Lane: "local"}, Status: courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhaseDone}},
		{Spec: courierv1alpha1.CoderRunSpec{Lane: "local"}, Status: courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhaseFailed}},
		{Spec: courierv1alpha1.CoderRunSpec{Lane: "cloud"}, Status: courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhaseRunning}},
	}

	if got := admittedCount(runs, "local"); got != 2 {
		t.Fatalf("admittedCount(local) = %d, want 2; Verifying must not consume capacity", got)
	}
	if !laneHasCapacity(runs, "local", 3) {
		t.Fatal("laneHasCapacity(local, 3) = false, want true")
	}
	if laneHasCapacity(runs, "local", 2) {
		t.Fatal("laneHasCapacity(local, 2) = true, want false")
	}
}

func TestReconcileLeavesNPlusOnePending(t *testing.T) {
	client := admissionClient(t,
		admissionLane("local", 2),
		admissionRun("claimed", "local", courierv1alpha1.PhaseClaimed),
		admissionRun("running", "local", courierv1alpha1.PhaseRunning),
		admissionRun("next", "local", courierv1alpha1.PhasePending),
	)
	reconciler := admissionReconciler(client)

	result, err := reconciler.Reconcile(context.Background(), admissionRequest("next"))
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if result.RequeueAfter != capacityRequeueDelay {
		t.Fatalf("RequeueAfter = %v, want %v; a blocked Pending run must wake itself", result.RequeueAfter, capacityRequeueDelay)
	}

	var next courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("next"), &next); err != nil {
		t.Fatalf("get next run: %v", err)
	}
	if next.Status.Phase != courierv1alpha1.PhasePending {
		t.Fatalf("next phase = %q, want Pending", next.Status.Phase)
	}
}

type receiptAdmissionSource struct{ admissionSource }

func (*receiptAdmissionSource) ClaimWithReceipt(_ context.Context, item source.WorkItem) (source.WorkItem, error) {
	item.Context = "issued-a"
	return item, nil
}

// rotatingReceiptAdmissionSource issues a fresh claim token per claim, the way
// Dispatch rotates the lease fence whenever a claim is re-issued (#388).
type rotatingReceiptAdmissionSource struct {
	admissionSource
	tokens []string
	claims int
}

func (s *rotatingReceiptAdmissionSource) ClaimWithReceipt(_ context.Context, item source.WorkItem) (source.WorkItem, error) {
	if s.claims >= len(s.tokens) {
		panic("rotatingReceiptAdmissionSource exhausted")
	}
	item.Context = s.tokens[s.claims]
	s.claims++
	return item, nil
}

// TestAdmissionAdoptsRotatedSourceReceipt is the #388 regression: the receipt a
// run persisted on an earlier claim is replaced when a re-admission claims
// again and the source hands back a rotated token, so capacity settlement
// fences against the live claim instead of an inert one.
func TestAdmissionAdoptsRotatedSourceReceipt(t *testing.T) {
	run := admissionRun("rotated", "local", courierv1alpha1.PhasePending)
	run.Status.SourceReceipt = "issued-a"
	client := admissionClient(t, admissionLane("local", 1), run)
	src := &rotatingReceiptAdmissionSource{tokens: []string{"issued-b"}}
	reconciler := admissionReconciler(client)
	reconciler.Sources = NewSourceRegistry(map[string]source.Adapter{"test": src})
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("rotated")); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	var got courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("rotated"), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.SourceReceipt != "issued-b" {
		t.Fatalf("SourceReceipt = %q, want issued-b; a rotated claim token must replace the persisted receipt", got.Status.SourceReceipt)
	}
}

func TestAdmissionPersistsAndReconstructsSourceReceipt(t *testing.T) {
	client := admissionClient(t, admissionLane("local", 1), admissionRun("receipt", "local", courierv1alpha1.PhasePending))
	src := &receiptAdmissionSource{}
	reconciler := admissionReconciler(client)
	reconciler.Sources = NewSourceRegistry(map[string]source.Adapter{"test": src})
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("receipt")); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	var run courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("receipt"), &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.SourceReceipt != "issued-a" {
		t.Fatalf("SourceReceipt = %q, want issued-a", run.Status.SourceReceipt)
	}
	item, err := sourceWorkItem(&run)
	if err != nil {
		t.Fatal(err)
	}
	if item.Context != "issued-a" {
		t.Fatalf("reconstructed Context = %q, want issued-a", item.Context)
	}
}

func TestReconcileAdmitsPendingRunWhenFirstRunVerifies(t *testing.T) {
	client := admissionClient(t,
		admissionLane("local", 1),
		admissionRun("busy", "local", courierv1alpha1.PhaseVerifying),
		admissionRun("next", "local", courierv1alpha1.PhasePending),
	)
	reconciler := admissionReconciler(client)

	result, err := reconciler.Reconcile(context.Background(), admissionRequest("next"))
	if err != nil {
		t.Fatalf("Reconcile() after first run became Verifying: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Fatalf("RequeueAfter after admission = %v, want 0", result.RequeueAfter)
	}
	var next courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("next"), &next); err != nil {
		t.Fatalf("get next run: %v", err)
	}
	if next.Status.Phase != courierv1alpha1.PhaseClaimed {
		t.Fatalf("next phase = %q, want Claimed after capacity freed", next.Status.Phase)
	}
}

func TestReconcileAdmitsPendingRunAndClaimConsumesCapacity(t *testing.T) {
	client := admissionClient(t,
		admissionLane("local", 1),
		admissionRun("next", "local", courierv1alpha1.PhasePending),
	)
	reconciler := admissionReconciler(client)

	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("next")); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}

	var next courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("next"), &next); err != nil {
		t.Fatalf("get next run: %v", err)
	}
	if next.Status.Phase != courierv1alpha1.PhaseClaimed {
		t.Fatalf("next phase = %q, want Claimed", next.Status.Phase)
	}

	var runs courierv1alpha1.CoderRunList
	if err := client.List(context.Background(), &runs); err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if got := admittedCount(runs.Items, "local"); got != 1 {
		t.Fatalf("admittedCount(local) after admission = %d, want 1", got)
	}
}

func TestReconcileSuspendedLaneAdmitsNothingNew(t *testing.T) {
	lane := admissionLane("local", 2)
	lane.Annotations = map[string]string{courierv1alpha1.SuspendAnnotation: "true"}
	client := admissionClient(t, lane, admissionRun("waiting", "local", courierv1alpha1.PhasePending))
	reconciler := admissionReconciler(client)

	result, err := reconciler.Reconcile(context.Background(), admissionRequest("waiting"))
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if result.RequeueAfter != capacityRequeueDelay {
		t.Fatalf("RequeueAfter = %v, want %v so the run is re-checked after the lane resumes", result.RequeueAfter, capacityRequeueDelay)
	}
	var run courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("waiting"), &run); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status.Phase != courierv1alpha1.PhasePending {
		t.Fatalf("phase = %q, want Pending on a suspended lane", run.Status.Phase)
	}

	// Lifting the annotation lets the same run through.
	if err := client.Get(context.Background(), admissionKey("local"), lane); err != nil {
		t.Fatalf("get lane: %v", err)
	}
	lane.Annotations = nil
	if err := client.Update(context.Background(), lane); err != nil {
		t.Fatalf("resume lane: %v", err)
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("waiting")); err != nil {
		t.Fatalf("Reconcile() after resume error = %v", err)
	}
	if err := client.Get(context.Background(), admissionKey("waiting"), &run); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status.Phase != courierv1alpha1.PhaseClaimed {
		t.Fatalf("phase after resume = %q, want Claimed", run.Status.Phase)
	}
}

func TestLaneSuspendedOnlyForTrue(t *testing.T) {
	for value, want := range map[string]bool{"true": true, " TRUE ": true, "false": false, "": false, "yes": false} {
		lane := &courierv1alpha1.LaneProfile{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{courierv1alpha1.SuspendAnnotation: value}}}
		if got := lane.Suspended(); got != want {
			t.Errorf("Suspended() with %q = %v, want %v", value, got, want)
		}
	}
	if (&courierv1alpha1.LaneProfile{}).Suspended() {
		t.Error("a lane without the annotation must not be suspended")
	}
}

func TestReconcileTreatsEmptyPhaseAsPending(t *testing.T) {
	client := admissionClient(t,
		admissionLane("local", 1),
		&courierv1alpha1.CoderRun{
			ObjectMeta: metav1.ObjectMeta{Name: "new", Namespace: admissionNamespace},
			Spec:       courierv1alpha1.CoderRunSpec{Mode: courierv1alpha1.ModeResolveIssue, Repo: "acme/widgets", Ref: 1, Lane: "local", Source: "test", WorkItemID: "new"},
		},
	)
	reconciler := admissionReconciler(client)

	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("new")); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}

	var run courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("new"), &run); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status.Phase != courierv1alpha1.PhaseClaimed {
		t.Fatalf("new run phase = %q, want Claimed", run.Status.Phase)
	}
}

func TestReconcileFailedLaunchReleasesCapacity(t *testing.T) {
	launchErr := errors.New("pod create failed")
	client := admissionClient(t,
		admissionLane("local", 1),
		admissionRun("next", "local", courierv1alpha1.PhasePending),
	)
	reconciler := admissionReconciler(client)
	reconciler.Launch = func(context.Context, *courierv1alpha1.CoderRun) error {
		return launchErr
	}

	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("next")); !errors.Is(err, launchErr) {
		t.Fatalf("Reconcile() error = %v, want %v", err, launchErr)
	}

	var next courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("next"), &next); err != nil {
		t.Fatalf("get next run: %v", err)
	}
	if next.Status.Phase != courierv1alpha1.PhasePending {
		t.Fatalf("next phase after failed launch = %q, want Pending", next.Status.Phase)
	}

	var runs courierv1alpha1.CoderRunList
	if err := client.List(context.Background(), &runs); err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if got := admittedCount(runs.Items, "local"); got != 0 {
		t.Fatalf("admittedCount(local) after failed launch = %d, want 0", got)
	}
}

func admissionScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := courierv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("add Courier scheme: %v", err)
	}
	return scheme
}

func admissionClient(t *testing.T, objects ...runtime.Object) client.Client {
	t.Helper()
	return fake.NewClientBuilder().
		WithScheme(admissionScheme(t)).
		WithStatusSubresource(&courierv1alpha1.CoderRun{}).
		WithRuntimeObjects(objects...).
		Build()
}

// fakeStatusWriter applies operator status patches through the fake client,
// which serves JSON merge patches exactly like the status subresource does.
// It interprets only the fields the operator owns; omitted fields are left
// untouched, so harness checkpoint/heartbeat state survives operator writes.
type fakeStatusWriter struct {
	client client.Client
}

func (w fakeStatusWriter) PatchStatus(ctx context.Context, name types.NamespacedName, patch []byte) error {
	return w.applyPatch(ctx, name, patch)
}

func (w fakeStatusWriter) PatchStatusFenced(ctx context.Context, name types.NamespacedName, patch []byte, uid string) error {
	var current courierv1alpha1.CoderRun
	if err := w.client.Get(ctx, name, &current); err != nil {
		return err
	}
	if string(current.UID) != uid {
		return fmt.Errorf("status: fenced patch rejected: run %q is no longer the observed incarnation", name.Name)
	}
	return w.applyPatch(ctx, name, patch)
}

// PatchStatusObserved mirrors the production writer's precondition: the run
// must still be the observed incarnation and its resource version must not
// have moved on since the caller's read.
func (w fakeStatusWriter) PatchStatusObserved(ctx context.Context, name types.NamespacedName, patch []byte, uid, resourceVersion string) error {
	var current courierv1alpha1.CoderRun
	if err := w.client.Get(ctx, name, &current); err != nil {
		return err
	}
	if string(current.UID) != uid {
		return fmt.Errorf("status: observed patch rejected: run %q is no longer the observed incarnation", name.Name)
	}
	if resourceVersion != "" && current.ResourceVersion != resourceVersion {
		return fmt.Errorf("status: observed patch rejected: run %q moved on since the observation", name.Name)
	}
	return w.applyPatch(ctx, name, patch)
}

func (w fakeStatusWriter) applyPatch(ctx context.Context, name types.NamespacedName, patch []byte) error {
	var document struct {
		Status struct {
			Phase                           courierv1alpha1.Phase                    `json:"phase,omitempty"`
			Branch                          *string                                  `json:"branch,omitempty"`
			HeadRepo                        *string                                  `json:"headRepo,omitempty"`
			HeadSHA                         *string                                  `json:"headSHA,omitempty"`
			PR                              string                                   `json:"pr,omitempty"`
			SourceReceipt                   *string                                  `json:"sourceReceipt,omitempty"`
			AdmittedAt                      *metav1.Time                             `json:"admittedAt,omitempty"`
			StartedAt                       *metav1.Time                             `json:"startedAt,omitempty"`
			FinishedAt                      *metav1.Time                             `json:"finishedAt,omitempty"`
			PhaseEnteredAt                  *metav1.Time                             `json:"phaseEnteredAt,omitempty"`
			WaitDuration                    string                                   `json:"waitDuration,omitempty"`
			RunDuration                     string                                   `json:"runDuration,omitempty"`
			CheckFingerprint                *string                                  `json:"checkFingerprint,omitempty"`
			FailedCheckFingerprint          *string                                  `json:"failedCheckFingerprint,omitempty"`
			DeclaredNoChange                *bool                                    `json:"declaredNoChange,omitempty"`
			LifecycleReportRetryToken       *string                                  `json:"lifecycleReportRetryToken,omitempty"`
			LifecycleReportActiveRetryToken *string                                  `json:"lifecycleReportActiveRetryToken,omitempty"`
			Restarts                        *int                                     `json:"restarts,omitempty"`
			Conditions                      []metav1.Condition                       `json:"conditions,omitempty"`
			PublicationPolicy               *courierv1alpha1.PublicationPolicy       `json:"publicationPolicy,omitempty"`
			RetryRequest                    *courierv1alpha1.RetryRequest            `json:"retryRequest"`
			LastRetryRequestID              string                                   `json:"lastRetryRequestId,omitempty"`
			LastRetryRequestAt              string                                   `json:"lastRetryRequestAt,omitempty"`
			LastRetryRequestSequence        string                                   `json:"lastRetryRequestSequence,omitempty"`
			LastRetryRequestWithdrawn       *bool                                    `json:"lastRetryRequestWithdrawn,omitempty"`
			LastControlRequestID            string                                   `json:"lastControlRequestId,omitempty"`
			LastControlRequestAt            string                                   `json:"lastControlRequestAt,omitempty"`
			LastControlRequestSequence      string                                   `json:"lastControlRequestSequence,omitempty"`
			LastControlRequestWithdrawn     *bool                                    `json:"lastControlRequestWithdrawn,omitempty"`
			WorkspaceSafety                 *courierv1alpha1.WorkspaceSafetyEvidence `json:"workspaceSafety,omitempty"`
			NativeResult                    *courierv1alpha1.NativeResult            `json:"nativeResult,omitempty"`
			// Raw messages: a merge patch clears these records with an
			// explicit null, so presence must be distinguished from absence.
			CIRepair           json.RawMessage `json:"ciRepair"`
			CISettlement       json.RawMessage `json:"ciSettlement"`
			Escalation         json.RawMessage `json:"escalation"`
			CapacityPark       json.RawMessage `json:"capacityPark"`
			TerminalDiagnostic json.RawMessage `json:"terminalDiagnostic"`
		} `json:"status"`
	}
	if err := json.Unmarshal(patch, &document); err != nil {
		return err
	}
	var run courierv1alpha1.CoderRun
	if err := w.client.Get(ctx, name, &run); err != nil {
		return err
	}
	if document.Status.Phase != "" {
		run.Status.Phase = document.Status.Phase
	}
	if document.Status.SourceReceipt != nil {
		run.Status.SourceReceipt = *document.Status.SourceReceipt
	}
	if document.Status.Branch != nil {
		run.Status.Branch = *document.Status.Branch
	}
	if document.Status.HeadRepo != nil {
		run.Status.HeadRepo = *document.Status.HeadRepo
	}
	if document.Status.HeadSHA != nil {
		run.Status.HeadSHA = *document.Status.HeadSHA
	}
	if document.Status.PR != "" {
		run.Status.PR = document.Status.PR
	}
	if document.Status.SourceReceipt != nil {
		run.Status.SourceReceipt = *document.Status.SourceReceipt
	}
	if document.Status.AdmittedAt != nil {
		run.Status.AdmittedAt = document.Status.AdmittedAt
	}
	if document.Status.StartedAt != nil {
		run.Status.StartedAt = document.Status.StartedAt
	}
	if document.Status.FinishedAt != nil {
		run.Status.FinishedAt = document.Status.FinishedAt
	}
	if document.Status.PhaseEnteredAt != nil {
		run.Status.PhaseEnteredAt = document.Status.PhaseEnteredAt
	}
	if document.Status.WaitDuration != "" {
		run.Status.WaitDuration = document.Status.WaitDuration
	}
	if document.Status.RunDuration != "" {
		run.Status.RunDuration = document.Status.RunDuration
	}
	if document.Status.CheckFingerprint != nil {
		run.Status.CheckFingerprint = *document.Status.CheckFingerprint
	}
	if document.Status.FailedCheckFingerprint != nil {
		run.Status.FailedCheckFingerprint = *document.Status.FailedCheckFingerprint
	}
	if document.Status.DeclaredNoChange != nil {
		run.Status.DeclaredNoChange = *document.Status.DeclaredNoChange
	}
	if document.Status.LifecycleReportRetryToken != nil {
		run.Status.LifecycleReportRetryToken = *document.Status.LifecycleReportRetryToken
	}
	if document.Status.LifecycleReportActiveRetryToken != nil {
		run.Status.LifecycleReportActiveRetryToken = *document.Status.LifecycleReportActiveRetryToken
	}
	if document.Status.Restarts != nil {
		run.Status.Restarts = *document.Status.Restarts
	}
	if document.Status.Conditions != nil {
		run.Status.Conditions = document.Status.Conditions
	}
	if document.Status.PublicationPolicy != nil {
		run.Status.PublicationPolicy = document.Status.PublicationPolicy
	}
	if document.Status.WorkspaceSafety != nil {
		run.Status.WorkspaceSafety = document.Status.WorkspaceSafety
	}
	if document.Status.NativeResult != nil {
		run.Status.NativeResult = document.Status.NativeResult
	}
	if document.Status.CapacityPark != nil {
		if string(document.Status.CapacityPark) == "null" {
			run.Status.CapacityPark = nil
		} else {
			park := &courierv1alpha1.CapacityParkState{}
			if err := json.Unmarshal(document.Status.CapacityPark, park); err != nil {
				return err
			}
			run.Status.CapacityPark = park
		}
	}
	if document.Status.TerminalDiagnostic != nil {
		if string(document.Status.TerminalDiagnostic) == "null" {
			run.Status.TerminalDiagnostic = nil
		} else {
			diagnostic := &courierv1alpha1.TerminalDiagnostic{}
			if err := json.Unmarshal(document.Status.TerminalDiagnostic, diagnostic); err != nil {
				return err
			}
			run.Status.TerminalDiagnostic = diagnostic
		}
	}
	// retryRequest is always serialized with reason and settledAt present, so a
	// whole-object assignment matches the real merge-patch behavior for every
	// reachable transition: a replacement Requested clears a predecessor's
	// reason/settledAt (both present as empty/null), and attemptID is only ever
	// set on a Requeued record, which is never replaced.
	if document.Status.RetryRequest != nil {
		run.Status.RetryRequest = document.Status.RetryRequest
	}
	if document.Status.LastRetryRequestID != "" {
		run.Status.LastRetryRequestID = document.Status.LastRetryRequestID
	}
	if document.Status.LastRetryRequestAt != "" {
		run.Status.LastRetryRequestAt = document.Status.LastRetryRequestAt
	}
	if document.Status.LastRetryRequestSequence != "" {
		run.Status.LastRetryRequestSequence = document.Status.LastRetryRequestSequence
	}
	if document.Status.LastRetryRequestWithdrawn != nil {
		run.Status.LastRetryRequestWithdrawn = *document.Status.LastRetryRequestWithdrawn
	}
	if document.Status.LastControlRequestID != "" {
		run.Status.LastControlRequestID = document.Status.LastControlRequestID
	}
	if document.Status.LastControlRequestAt != "" {
		run.Status.LastControlRequestAt = document.Status.LastControlRequestAt
	}
	if document.Status.LastControlRequestSequence != "" {
		run.Status.LastControlRequestSequence = document.Status.LastControlRequestSequence
	}
	if document.Status.LastControlRequestWithdrawn != nil {
		run.Status.LastControlRequestWithdrawn = *document.Status.LastControlRequestWithdrawn
	}
	if document.Status.CIRepair != nil {
		if string(document.Status.CIRepair) == "null" {
			run.Status.CIRepair = nil
		} else {
			repair := &courierv1alpha1.CIRepairContext{}
			if err := json.Unmarshal(document.Status.CIRepair, repair); err != nil {
				return err
			}
			run.Status.CIRepair = repair
		}
	}
	if document.Status.CISettlement != nil {
		if string(document.Status.CISettlement) == "null" {
			run.Status.CISettlement = nil
		} else {
			settlement := &courierv1alpha1.CISettlement{}
			if err := json.Unmarshal(document.Status.CISettlement, settlement); err != nil {
				return err
			}
			run.Status.CISettlement = settlement
		}
	}
	if document.Status.Escalation != nil {
		if string(document.Status.Escalation) == "null" {
			run.Status.Escalation = nil
		} else {
			record := &courierv1alpha1.Escalation{}
			if err := json.Unmarshal(document.Status.Escalation, record); err != nil {
				return err
			}
			run.Status.Escalation = record
		}
	}
	return w.client.Status().Update(ctx, &run)
}

func admissionReconciler(c client.Client) *CoderRunReconciler {
	return &CoderRunReconciler{
		Client:       c,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": &admissionSource{}}),
		StatusWriter: fakeStatusWriter{client: c},
	}
}

func admissionLane(name string, concurrency int) *courierv1alpha1.LaneProfile {
	return &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: admissionNamespace},
		Spec:       courierv1alpha1.LaneProfileSpec{Concurrency: concurrency},
	}
}

// admissionLaneWithCoordinator mirrors admissionLane but names a coordinator
// role, so a test that drives the real CoordinatorLauncher (which builds the
// pod from the lane) does not fail on the missing-model validation.
func admissionLaneWithCoordinator(name string, concurrency int) *courierv1alpha1.LaneProfile {
	return &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: admissionNamespace},
		Spec: courierv1alpha1.LaneProfileSpec{
			Concurrency: concurrency,
			Roles:       map[string]string{"coordinator": "test-model"},
		},
	}
}

func admissionRun(name, lane string, phase courierv1alpha1.Phase) *courierv1alpha1.CoderRun {
	return &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: admissionNamespace},
		Spec:       courierv1alpha1.CoderRunSpec{Mode: courierv1alpha1.ModeResolveIssue, Repo: "acme/widgets", Ref: 1, Lane: lane, Source: "test", WorkItemID: name},
		Status:     courierv1alpha1.CoderRunStatus{Phase: phase},
	}
}

func admissionKey(name string) types.NamespacedName {
	return types.NamespacedName{Name: name, Namespace: admissionNamespace}
}

// laggingRunCache simulates an informer cache that has not caught up with the
// API server: every read passes through except CoderRun lists, which serve
// the snapshot pinned when the cache was built, for every list option. It is
// the capacity-admission stand-in for relist lag (#548); the CI-repair
// reacquisition test shares it. All tests using it are single-namespace, so
// ignoring the namespace option cannot hide a capacity-consuming run.
type laggingRunCache struct {
	client.Client
	snapshot []courierv1alpha1.CoderRun
}

func newLaggingRunCache(ctx context.Context, t *testing.T, live client.Client) *laggingRunCache {
	t.Helper()
	var runs courierv1alpha1.CoderRunList
	if err := live.List(ctx, &runs); err != nil {
		t.Fatalf("pin lagging cache snapshot: %v", err)
	}
	return &laggingRunCache{Client: live, snapshot: runs.Items}
}

func (l *laggingRunCache) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if runs, ok := list.(*courierv1alpha1.CoderRunList); ok {
		runs.Items = make([]courierv1alpha1.CoderRun, 0, len(l.snapshot))
		for i := range l.snapshot {
			runs.Items = append(runs.Items, *l.snapshot[i].DeepCopy())
		}
		return nil
	}
	return l.Client.List(ctx, list, opts...)
}

// TestReconcileAdmissionCountsLiveReaderNotLaggingCache is the #548
// admission-side regression: run "first" claims the final slot of a
// concurrency-1 lane and the informer has not caught up when run "second"
// reconciles. The admitted count must come from the uncached reader, so
// "second" waits on a bounded requeue instead of oversubscribing the lane —
// and is admitted normally once the slot is genuinely free.
func TestReconcileAdmissionCountsLiveReaderNotLaggingCache(t *testing.T) {
	ctx := context.Background()
	live := admissionClient(t,
		admissionLane("local", 1),
		admissionRun("first", "local", courierv1alpha1.PhasePending),
		admissionRun("second", "local", courierv1alpha1.PhasePending),
	)
	cached := newLaggingRunCache(ctx, t, live)
	reconciler := admissionReconciler(cached)
	reconciler.APIReader = live

	if _, err := reconciler.Reconcile(ctx, admissionRequest("first")); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	var first courierv1alpha1.CoderRun
	if err := live.Get(ctx, admissionKey("first"), &first); err != nil {
		t.Fatalf("get first run: %v", err)
	}
	if first.Status.Phase != courierv1alpha1.PhaseClaimed {
		t.Fatalf("first phase = %q, want Claimed", first.Status.Phase)
	}

	// The lag is real: the cached view still shows the slot free, so a
	// capacity count through the cached client would admit the second run.
	var stale courierv1alpha1.CoderRunList
	if err := cached.List(ctx, &stale); err != nil {
		t.Fatalf("lagging cached list: %v", err)
	}
	if got := admittedCount(stale.Items, "local"); got != 0 {
		t.Fatalf("lagging cache admittedCount = %d, want 0; the test must model a cache that has not caught up", got)
	}

	result, err := reconciler.Reconcile(ctx, admissionRequest("second"))
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if result.RequeueAfter != capacityRequeueDelay {
		t.Fatalf("RequeueAfter = %v, want %v; the lane-full wait must stay bounded", result.RequeueAfter, capacityRequeueDelay)
	}
	var second courierv1alpha1.CoderRun
	if err := live.Get(ctx, admissionKey("second"), &second); err != nil {
		t.Fatalf("get second run: %v", err)
	}
	if second.Status.Phase != courierv1alpha1.PhasePending {
		t.Fatalf("second phase = %q, want Pending; a lagging cache must not admit onto a full concurrency-1 lane", second.Status.Phase)
	}

	// Once the slot is genuinely free the withheld admission proceeds: the
	// live count bounds the lane without leaking the slot.
	first.Status.Phase = courierv1alpha1.PhaseVerifying
	if err := live.Status().Update(ctx, &first); err != nil {
		t.Fatalf("release first run's slot: %v", err)
	}
	if _, err := reconciler.Reconcile(ctx, admissionRequest("second")); err != nil {
		t.Fatalf("Reconcile() after the slot freed: %v", err)
	}
	if err := live.Get(ctx, admissionKey("second"), &second); err != nil {
		t.Fatalf("get second run: %v", err)
	}
	if second.Status.Phase != courierv1alpha1.PhaseClaimed {
		t.Fatalf("second phase after the slot freed = %q, want Claimed", second.Status.Phase)
	}
}

func admissionRequest(name string) ctrl.Request {
	return ctrl.Request{NamespacedName: admissionKey(name)}
}

func TestReconcileStaysClaimedWhenCoordinatorSlotIsTerminating(t *testing.T) {
	// The deterministic pod name is held by a pod that is being torn down.
	// CoordinatorLauncher.Launch must report the collision as
	// ErrProvisioningInFlight, the reconciler must stay Claimed with a
	// bounded requeue, and capacity must not be released back to Pending.
	controller := true
	now := metav1.Now()
	existing := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "next-coordinator",
			Namespace:         admissionNamespace,
			DeletionTimestamp: &now,
			Finalizers:        []string{"keep.test/deletion"},
			Labels:            map[string]string{executor.LabelRun: "next"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: courierv1alpha1.GroupVersion.String(),
				Kind:       "CoderRun",
				Name:       "next",
				Controller: &controller,
			}},
		},
	}
	client := launcherClientForAdmission(t,
		admissionLaneWithCoordinator("local", 1),
		admissionRun("next", "local", courierv1alpha1.PhasePending),
		existing,
	)
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": &admissionSource{}}),
		StatusWriter: fakeStatusWriter{client: client},
		Launch:       launchFuncForAdmission(client, "example/opencode:test"),
	}

	result, err := reconciler.Reconcile(context.Background(), admissionRequest("next"))
	if err != nil {
		t.Fatalf("Reconcile() error = %v, want nil; a provisioning-in-flight slot must not surface as a launch failure", err)
	}
	if result.RequeueAfter != provisioningInFlightRequeueDelay {
		t.Fatalf("RequeueAfter = %v, want %v; the wait rides the pod delete event with a bounded requeue as the backstop",
			result.RequeueAfter, provisioningInFlightRequeueDelay)
	}

	var next courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("next"), &next); err != nil {
		t.Fatalf("get next run: %v", err)
	}
	if next.Status.Phase != courierv1alpha1.PhaseClaimed {
		t.Fatalf("next phase = %q, want Claimed; the run must not record Running while the slot is being torn down", next.Status.Phase)
	}

	var runs courierv1alpha1.CoderRunList
	if err := client.List(context.Background(), &runs); err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if got := admittedCount(runs.Items, "local"); got != 1 {
		t.Fatalf("admittedCount(local) after a provisioning-in-flight wait = %d, want 1; the Claimed slot is still reserved", got)
	}
}

func TestResumeClaimedStaysClaimedWhenCoordinatorSlotIsTerminating(t *testing.T) {
	// resumeClaimed is the relaunch path: the run was already Claimed, the
	// launcher's create collided with a terminating pod, and the run must
	// not advance to Running until a live pod occupies the name. Without
	// the fix, the next reconcile would either terminalize the run as
	// Failed off the dying pod's own termination, or charge a second
	// infrastructure loss if the pod vanished first.
	controller := true
	now := metav1.Now()
	existing := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "next-coordinator",
			Namespace:         admissionNamespace,
			DeletionTimestamp: &now,
			Finalizers:        []string{"keep.test/deletion"},
			Labels:            map[string]string{executor.LabelRun: "next"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: courierv1alpha1.GroupVersion.String(),
				Kind:       "CoderRun",
				Name:       "next",
				Controller: &controller,
			}},
		},
	}
	client := launcherClientForAdmission(t,
		admissionLaneWithCoordinator("local", 1),
		admissionRun("next", "local", courierv1alpha1.PhaseClaimed),
		existing,
	)
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": &admissionSource{}}),
		StatusWriter: fakeStatusWriter{client: client},
		Launch:       launchFuncForAdmission(client, "example/opencode:test"),
	}

	result, err := reconciler.Reconcile(context.Background(), admissionRequest("next"))
	if err != nil {
		t.Fatalf("Reconcile() error = %v, want nil; a provisioning-in-flight slot must not surface as a launch failure", err)
	}
	if result.RequeueAfter != provisioningInFlightRequeueDelay {
		t.Fatalf("RequeueAfter = %v, want %v; the wait rides the pod delete event with a bounded requeue as the backstop",
			result.RequeueAfter, provisioningInFlightRequeueDelay)
	}

	var next courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("next"), &next); err != nil {
		t.Fatalf("get next run: %v", err)
	}
	if next.Status.Phase != courierv1alpha1.PhaseClaimed {
		t.Fatalf("next phase = %q, want Claimed; the run must not record Running while the slot is being torn down", next.Status.Phase)
	}
}

// TestReconcileEscalatesStuckTerminatingCollisionToNeedsHuman is the #560
// bound: a run-owned coordinator pod whose deletion is in flight holds the
// deterministic slot, so the Claimed run requeues as provisioning-in-flight
// forever while the pod lingers. Once the pod has been terminating longer
// than the configured grace the run terminalizes NeedsHuman naming the
// blocking pod, which frees the lane slot and releases the source claim.
func TestReconcileEscalatesStuckTerminatingCollisionToNeedsHuman(t *testing.T) {
	controller := true
	run := admissionRun("next", "local", courierv1alpha1.PhasePending)
	run.UID = types.UID("run-uid")
	since := metav1.NewTime(time.Now().Add(-10 * time.Minute))
	existing := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "next-coordinator",
			Namespace:         admissionNamespace,
			UID:               types.UID("blocking-pod-uid"),
			DeletionTimestamp: &since,
			Finalizers:        []string{"keep.test/deletion"},
			Labels:            map[string]string{executor.LabelRun: "next"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: courierv1alpha1.GroupVersion.String(),
				Kind:       "CoderRun",
				Name:       "next",
				UID:        run.UID,
				Controller: &controller,
			}},
		},
	}
	client := launcherClientForAdmission(t,
		admissionLaneWithCoordinator("local", 1),
		run,
		existing,
	)
	src := &admissionSource{}
	reconciler := &CoderRunReconciler{
		Client:                     client,
		Sources:                    NewSourceRegistry(map[string]source.Adapter{"test": src}),
		StatusWriter:               fakeStatusWriter{client: client},
		Launch:                     launchFuncForAdmission(client, "example/opencode:test"),
		ProvisioningCollisionGrace: 5 * time.Minute,
	}

	result, err := reconciler.Reconcile(context.Background(), admissionRequest("next"))
	if err != nil {
		t.Fatalf("Reconcile() error = %v, want nil; the escalation is a terminal transition, not a reconcile failure", err)
	}
	if result.RequeueAfter != 0 {
		t.Fatalf("RequeueAfter = %v, want 0; a NeedsHuman run must not keep cycling the 5s provisioning-in-flight requeue", result.RequeueAfter)
	}

	var next courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("next"), &next); err != nil {
		t.Fatalf("get next run: %v", err)
	}
	if next.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("next phase = %q, want NeedsHuman; a slot blocked past the grace must surface for a human", next.Status.Phase)
	}
	cond := apimeta.FindStatusCondition(next.Status.Conditions, provisioningCollisionCondition)
	if cond == nil {
		t.Fatalf("ProvisioningCollision condition missing; the operator needs the blocking pod's identity in status")
	}
	if cond.Reason != provisioningCollisionStuckTerminatingReason {
		t.Fatalf("condition reason = %q, want StuckTerminatingPod", cond.Reason)
	}
	if !strings.Contains(cond.Message, "next-coordinator") || !strings.Contains(cond.Message, "blocking-pod-uid") {
		t.Fatalf("condition message = %q, want it to name the blocking pod and its UID", cond.Message)
	}

	var runs courierv1alpha1.CoderRunList
	if err := client.List(context.Background(), &runs); err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if got := admittedCount(runs.Items, "local"); got != 0 {
		t.Fatalf("admittedCount(local) after escalation = %d, want 0; a terminal run must not consume capacity", got)
	}
	if len(src.released) != 1 {
		t.Fatalf("source releases = %v, want exactly one; the terminal transition must release the source claim", src.released)
	}
}

// TestResumeClaimedEscalatesStuckTerminatingCollisionToNeedsHuman covers the
// relaunch path of the #560 bound: resumeClaimed hits the same stuck
// terminating slot and must terminalize the same way once the grace expires.
func TestResumeClaimedEscalatesStuckTerminatingCollisionToNeedsHuman(t *testing.T) {
	controller := true
	run := admissionRun("next", "local", courierv1alpha1.PhaseClaimed)
	run.UID = types.UID("run-uid")
	since := metav1.NewTime(time.Now().Add(-10 * time.Minute))
	existing := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "next-coordinator",
			Namespace:         admissionNamespace,
			UID:               types.UID("blocking-pod-uid"),
			DeletionTimestamp: &since,
			Finalizers:        []string{"keep.test/deletion"},
			Labels:            map[string]string{executor.LabelRun: "next"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: courierv1alpha1.GroupVersion.String(),
				Kind:       "CoderRun",
				Name:       "next",
				UID:        run.UID,
				Controller: &controller,
			}},
		},
	}
	client := launcherClientForAdmission(t,
		admissionLaneWithCoordinator("local", 1),
		run,
		existing,
	)
	src := &admissionSource{}
	reconciler := &CoderRunReconciler{
		Client:                     client,
		Sources:                    NewSourceRegistry(map[string]source.Adapter{"test": src}),
		StatusWriter:               fakeStatusWriter{client: client},
		Launch:                     launchFuncForAdmission(client, "example/opencode:test"),
		ProvisioningCollisionGrace: 5 * time.Minute,
	}

	result, err := reconciler.Reconcile(context.Background(), admissionRequest("next"))
	if err != nil {
		t.Fatalf("Reconcile() error = %v, want nil; the escalation is a terminal transition, not a reconcile failure", err)
	}
	if result.RequeueAfter != 0 {
		t.Fatalf("RequeueAfter = %v, want 0; a NeedsHuman run must not keep cycling the 5s provisioning-in-flight requeue", result.RequeueAfter)
	}

	var next courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("next"), &next); err != nil {
		t.Fatalf("get next run: %v", err)
	}
	if next.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("next phase = %q, want NeedsHuman; a slot blocked past the grace must surface for a human", next.Status.Phase)
	}
	cond := apimeta.FindStatusCondition(next.Status.Conditions, provisioningCollisionCondition)
	if cond == nil {
		t.Fatalf("ProvisioningCollision condition missing; the operator needs the blocking pod's identity in status")
	}
	if cond.Reason != provisioningCollisionStuckTerminatingReason {
		t.Fatalf("condition reason = %q, want StuckTerminatingPod", cond.Reason)
	}
	if !strings.Contains(cond.Message, "next-coordinator") || !strings.Contains(cond.Message, "blocking-pod-uid") {
		t.Fatalf("condition message = %q, want it to name the blocking pod and its UID", cond.Message)
	}

	var runs courierv1alpha1.CoderRunList
	if err := client.List(context.Background(), &runs); err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if got := admittedCount(runs.Items, "local"); got != 0 {
		t.Fatalf("admittedCount(local) after escalation = %d, want 0; a terminal run must not consume capacity", got)
	}
	if len(src.released) != 1 {
		t.Fatalf("source releases = %v, want exactly one; the terminal transition must release the source claim", src.released)
	}
}

func TestResumeClaimedReachesRunningWhenLaunchSucceeds(t *testing.T) {
	// Once the slot is free — no terminating pod, the create succeeds — the
	// resumeClaimed path finishes the admission and the run records
	// Running, the existing idempotency the issue requires us to preserve.
	client := launcherClientForAdmission(t,
		admissionLaneWithCoordinator("local", 1),
		admissionRun("next", "local", courierv1alpha1.PhaseClaimed),
	)
	reconciler := &CoderRunReconciler{
		Client:       client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": &admissionSource{}}),
		StatusWriter: fakeStatusWriter{client: client},
		Launch:       launchFuncForAdmission(client, "example/opencode:test"),
	}

	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("next")); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}

	var next courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("next"), &next); err != nil {
		t.Fatalf("get next run: %v", err)
	}
	if next.Status.Phase != courierv1alpha1.PhaseRunning {
		t.Fatalf("next phase = %q, want Running; a free slot advances the resumed admission", next.Status.Phase)
	}
	var pod corev1.Pod
	if err := client.Get(context.Background(), types.NamespacedName{Namespace: admissionNamespace, Name: "next-coordinator"}, &pod); err != nil {
		t.Fatalf("get coordinator pod: %v", err)
	}
	if pod.DeletionTimestamp != nil {
		t.Fatalf("coordinator pod has DeletionTimestamp set; a fresh Launch must not produce a terminating pod")
	}
}

// launcherClientForAdmission is the admission_test mirror of launcherScheme's
// fake client: it registers corev1 alongside the Courier types so a test that
// exercises the live launcher can seed a terminating pod alongside the run.
func launcherClientForAdmission(t *testing.T, objects ...runtime.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := courierv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("add Courier scheme: %v", err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	if err := networkingv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add networking scheme: %v", err)
	}
	if err := rbacv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add rbac scheme: %v", err)
	}
	base := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&courierv1alpha1.CoderRun{}).
		WithStatusSubresource(&corev1.Pod{}).
		WithRuntimeObjects(objects...).
		Build()
	return interceptor.NewClient(base, interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if err := c.Create(ctx, obj, opts...); err != nil {
			return err
		}
		pod, ok := obj.(*corev1.Pod)
		if ok && pod.Labels[executor.LabelComponent] == executor.GitGuardComponentName {
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: executor.GitEgressContainerName, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
			return c.Status().Update(ctx, pod)
		}
		return nil
	}})
}

// launchFuncForAdmission adapts the production CoordinatorLauncher to a
// LaunchFunc so a controller test can drive the real launch path through
// the reconciler. The fake client carries the run, lane, and any seed
// pod (live or terminating) the test wants to exercise.
func launchFuncForAdmission(c client.Client, image string) LaunchFunc {
	launcher := &CoordinatorLauncher{
		Client: c,
		Pod:    executor.PodConfig{Image: image},
	}
	return launcher.Launch
}

// refusingReceiptAdmissionSource refuses the claim the way the configured
// ownership gate does when a PR-repair attempt is not authorized for this
// connector (#761): the attempt must never execute.
type refusingReceiptAdmissionSource struct{ admissionSource }

func (*refusingReceiptAdmissionSource) ClaimWithReceipt(_ context.Context, _ source.WorkItem) (source.WorkItem, error) {
	return source.WorkItem{}, fmt.Errorf("%w: configured ownership gate refused the attempt", source.ErrStaleWork)
}

// A run whose claim the source refuses outright is dropped instead of left
// Pending: a Pending run reserves its lane's capacity, so a retryable refusal
// would hold the lane's only slot forever.
func TestAdmissionDropsRunWhoseClaimIsRefused(t *testing.T) {
	client := admissionClient(t, admissionLane("local", 1), admissionRun("refused", "local", courierv1alpha1.PhasePending))
	reconciler := admissionReconciler(client)
	reconciler.Sources = NewSourceRegistry(map[string]source.Adapter{"test": &refusingReceiptAdmissionSource{}})
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("refused")); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	var run courierv1alpha1.CoderRun
	err := client.Get(context.Background(), admissionKey("refused"), &run)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("get refused run error = %v, want NotFound; a refused claim must not leave the run Pending", err)
	}
}

// transientReceiptAdmissionSource fails the claim the way a transport failure
// does: the attempt is neither accepted nor refused for good.
type transientReceiptAdmissionSource struct{ admissionSource }

func (*transientReceiptAdmissionSource) ClaimWithReceipt(_ context.Context, _ source.WorkItem) (source.WorkItem, error) {
	return source.WorkItem{}, errors.New("dispatch connection refused the claim")
}

// A claim that failed for a transient reason keeps the run Pending: only an
// outright refusal from the source (the configured ownership gate, #761)
// ends the run.
func TestAdmissionKeepsRunPendingWhenClaimFailsTransiently(t *testing.T) {
	client := admissionClient(t, admissionLane("local", 1), admissionRun("transient", "local", courierv1alpha1.PhasePending))
	reconciler := admissionReconciler(client)
	reconciler.Sources = NewSourceRegistry(map[string]source.Adapter{"test": &transientReceiptAdmissionSource{}})
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("transient")); err == nil {
		t.Fatal("Reconcile() error = nil, want the claim failure")
	}
	var run courierv1alpha1.CoderRun
	if err := client.Get(context.Background(), admissionKey("transient"), &run); err != nil {
		t.Fatalf("get transient run: %v, want the run kept for a retry", err)
	}
	if run.Status.Phase != courierv1alpha1.PhasePending {
		t.Fatalf("phase = %q, want Pending", run.Status.Phase)
	}
}
