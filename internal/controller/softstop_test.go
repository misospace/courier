package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/precondition"
	"github.com/misospace/courier/internal/source"
)

// frozenClock returns a time source fixed at now so soft-stop tests never
// sleep and the requestedAt timestamp is deterministic.
func frozenClock(now time.Time) func() time.Time {
	return func() time.Time { return now }
}

// softStopReconciler builds a legacy reconciler that writes operator status
// through the real JSON merge-patch path (StatusWriter left nil), so the
// control request is persisted exactly as a deployment would.
func softStopReconciler(t *testing.T, c client.Client, now time.Time) *CoderRunReconciler {
	t.Helper()
	return &CoderRunReconciler{
		Client:  c,
		Now:     frozenClock(now),
		Sources: NewSourceRegistry(map[string]source.Adapter{"test": &admissionSource{}}),
	}
}

// getRun reads a run back from the client.
func getRun(t *testing.T, c client.Client, name string) *courierv1alpha1.CoderRun {
	t.Helper()
	var run courierv1alpha1.CoderRun
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: admissionNamespace, Name: name}, &run); err != nil {
		t.Fatalf("get run %q: %v", name, err)
	}
	return &run
}

// liveCoordinator is a running, non-deleting coordinator pod for run with a
// stable UID, so a stamp has a live incarnation to fence to.
func liveCoordinator(run *courierv1alpha1.CoderRun, uid string) *corev1.Pod {
	pod := runningCoordinatorPod(run)
	pod.UID = types.UID(uid)
	return pod
}

// softStopRequest builds a control request as the operator would stamp it.
func softStopRequest(id, podUID string, at time.Time) *courierv1alpha1.ControlRequest {
	return &courierv1alpha1.ControlRequest{
		ID:           id,
		Kind:         courierv1alpha1.ControlRequestSoftStop,
		TargetPodUID: podUID,
		RequestedAt:  metav1.NewTime(at),
	}
}

func TestSoftStopStampsRecordWithLiveCoordinatorUID(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Annotations = map[string]string{courierv1alpha1.SoftStopAnnotation: "req-123"}
	pod := liveCoordinator(run, "11111111-2222-3333-4444-555555555555")
	c := phaseClient(t, run, pod)
	r := softStopReconciler(t, c, now)

	if _, err := r.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	got := getRun(t, c, "run").Status.ControlRequest
	if got == nil {
		t.Fatalf("controlRequest = nil, want a stamped record")
	}
	if got.ID != "req-123" {
		t.Fatalf("record ID = %q, want req-123", got.ID)
	}
	if got.Kind != courierv1alpha1.ControlRequestSoftStop {
		t.Fatalf("record Kind = %q, want %q", got.Kind, courierv1alpha1.ControlRequestSoftStop)
	}
	if got.TargetPodUID != "11111111-2222-3333-4444-555555555555" {
		t.Fatalf("record TargetPodUID = %q, want the live coordinator UID", got.TargetPodUID)
	}
	if !got.RequestedAt.Time.Equal(now) {
		t.Fatalf("record RequestedAt = %v, want %v", got.RequestedAt, now)
	}
}

func TestSoftStopSameValueDoesNotRestamp(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	stamp := now.Add(-5 * time.Minute)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Annotations = map[string]string{courierv1alpha1.SoftStopAnnotation: "req-123"}
	run.Status.ControlRequest = &courierv1alpha1.ControlRequest{
		ID:           "req-123",
		Kind:         courierv1alpha1.ControlRequestSoftStop,
		TargetPodUID: "00000000-0000-0000-0000-000000000old",
		RequestedAt:  metav1.NewTime(stamp),
	}
	pod := liveCoordinator(run, "11111111-2222-3333-4444-555555555555")
	c := phaseClient(t, run, pod)
	r := softStopReconciler(t, c, now)

	if _, err := r.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	got := getRun(t, c, "run").Status.ControlRequest
	if got == nil {
		t.Fatalf("controlRequest = nil, want the existing record preserved")
	}
	if !got.RequestedAt.Time.Equal(stamp) {
		t.Fatalf("record RequestedAt = %v, want the original %v (no re-stamp)", got.RequestedAt, stamp)
	}
	if got.TargetPodUID != "00000000-0000-0000-0000-000000000old" {
		t.Fatalf("record TargetPodUID = %q, want the original (no re-targeting)", got.TargetPodUID)
	}
}

func TestSoftStopChangedValueReplacesAndClearsCondition(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Annotations = map[string]string{courierv1alpha1.SoftStopAnnotation: "req-new"}
	run.Status.ControlRequest = softStopRequest("req-old", "old-pod", now.Add(-5*time.Minute))
	// A running run carries other conditions; keeping one here means removing
	// SoftStopObserved leaves a non-empty array that the conditions merge patch
	// can actually clear (an empty slice is dropped by omitempty).
	run.Status.Conditions = []metav1.Condition{
		{
			Type:               courierv1alpha1.ConditionSoftStopObserved,
			Status:             metav1.ConditionTrue,
			Reason:             courierv1alpha1.ConditionReasonUnacknowledged,
			Message:            courierv1alpha1.SoftStopDisarmMessage("req-old"),
			LastTransitionTime: metav1.NewTime(now.Add(-4 * time.Minute)),
		},
		{
			Type:               courierv1alpha1.ConditionLifecycleReported,
			Status:             metav1.ConditionFalse,
			Reason:             "Pending",
			Message:            "terminal report not yet published",
			LastTransitionTime: metav1.NewTime(now.Add(-4 * time.Minute)),
		},
	}
	pod := liveCoordinator(run, "11111111-2222-3333-4444-555555555555")
	c := phaseClient(t, run, pod)
	r := softStopReconciler(t, c, now)

	if _, err := r.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	got := getRun(t, c, "run")
	if got.Status.ControlRequest == nil {
		t.Fatalf("controlRequest = nil, want the replacement record")
	}
	if got.Status.ControlRequest.ID != "req-new" {
		t.Fatalf("record ID = %q, want req-new", got.Status.ControlRequest.ID)
	}
	if got.Status.ControlRequest.TargetPodUID != "11111111-2222-3333-4444-555555555555" {
		t.Fatalf("record TargetPodUID = %q, want the live coordinator UID", got.Status.ControlRequest.TargetPodUID)
	}
	if cond := apimeta.FindStatusCondition(got.Status.Conditions, courierv1alpha1.ConditionSoftStopObserved); cond != nil {
		t.Fatalf("SoftStopObserved condition survived a fresh annotation: %+v", cond)
	}
}

func TestSoftStopClearedAnnotationClearsRecord(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	// The annotation is absent (cleared) while a record is still recorded.
	run.Status.ControlRequest = softStopRequest("req-123", "11111111-2222-3333-4444-555555555555", now.Add(-5*time.Minute))
	pod := liveCoordinator(run, "11111111-2222-3333-4444-555555555555")
	c := phaseClient(t, run, pod)
	r := softStopReconciler(t, c, now)

	if _, err := r.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if got := getRun(t, c, "run").Status.ControlRequest; got != nil {
		t.Fatalf("controlRequest = %+v, want nil after the annotation is cleared", got)
	}
}

func TestSoftStopStampRetainsLastControlRequestID(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Annotations = map[string]string{courierv1alpha1.SoftStopAnnotation: "req-123"}
	pod := liveCoordinator(run, "11111111-2222-3333-4444-555555555555")
	c := phaseClient(t, run, pod)
	r := softStopReconciler(t, c, now)

	if _, err := r.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	got := getRun(t, c, "run")
	if got.Status.ControlRequest == nil || got.Status.ControlRequest.ID != "req-123" {
		t.Fatalf("controlRequest = %+v, want the stamped req-123", got.Status.ControlRequest)
	}
	if got.Status.LastControlRequestID != "req-123" {
		t.Fatalf("lastControlRequestId = %q, want req-123 retained by the stamp", got.Status.LastControlRequestID)
	}
}

func TestSoftStopWithdrawalRetainsLastControlRequestID(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	// The annotation is absent (withdrawn) while the stamped pair and the
	// retained last-stamped ID stand.
	run.Status.ControlRequest = softStopRequest("req-123", "11111111-2222-3333-4444-555555555555", now.Add(-5*time.Minute))
	run.Status.ControlRequestAck = &courierv1alpha1.ControlRequestAck{
		ID: "req-123",
		At: metav1.NewTime(now.Add(-4 * time.Minute)),
	}
	run.Status.LastControlRequestID = "req-123"
	pod := liveCoordinator(run, "11111111-2222-3333-4444-555555555555")
	c := phaseClient(t, run, pod)
	r := softStopReconciler(t, c, now)

	if _, err := r.Reconcile(context.Background(), admissionRequest("run")); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	got := getRun(t, c, "run")
	if got.Status.ControlRequest != nil {
		t.Fatalf("controlRequest = %+v, want nil after the withdrawal", got.Status.ControlRequest)
	}
	if got.Status.ControlRequestAck != nil {
		t.Fatalf("controlRequestAck = %+v, want nil after the withdrawal", got.Status.ControlRequestAck)
	}
	// The retained ID is what keeps the action lineage from reverting to the
	// no-request digest: it survives the withdrawal that clears the pair.
	if got.Status.LastControlRequestID != "req-123" {
		t.Fatalf("lastControlRequestId = %q, want req-123 retained across the withdrawal", got.Status.LastControlRequestID)
	}
}

// TestSoftStopWithdrawalAdvancesRetainedSequence pins the generation advance
// across an observed withdrawal: the retained memory still names the withdrawn
// ID, so without an advance a confirmation prepared against the pre-withdrawal
// occurrence would match the re-added ID and overwrite it. The withdrawal
// read's resource version advances the retained sequence past the previous
// observation, and a re-add then stamps fresh on that advanced generation.
func TestSoftStopWithdrawalAdvancesRetainedSequence(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Annotations = map[string]string{
		courierv1alpha1.LastControlRequestAnnotation: precondition.EncodeAcceptedRequestWithSequence("req-a", now.Add(-time.Hour), "5"),
	}
	run.Status.ControlRequest = softStopRequest("req-a", "11111111-2222-3333-4444-555555555555", now.Add(-5*time.Minute))
	run.Status.LastControlRequestID = "req-a"
	run.Status.LastControlRequestAt = precondition.EncodeStamp(now.Add(-2 * time.Hour))
	run.Status.LastControlRequestSequence = "10"
	run.ResourceVersion = "42"
	c := phaseClient(t, run)
	r := softStopReconciler(t, c, now)

	if err := r.syncSoftStop(context.Background(), run, nil); err != nil {
		t.Fatalf("syncSoftStop withdraw: %v", err)
	}
	got := getRun(t, c, "run")
	if got.Status.ControlRequest != nil {
		t.Fatalf("controlRequest = %+v, want nil after the withdrawal", got.Status.ControlRequest)
	}
	if got.Status.LastControlRequestID != "req-a" {
		t.Fatalf("lastControlRequestId = %q, want req-a retained across the withdrawal", got.Status.LastControlRequestID)
	}
	if got.Status.LastControlRequestSequence != "42" {
		t.Fatalf("lastControlRequestSequence = %q, want 42 (the withdrawal read's resource version)", got.Status.LastControlRequestSequence)
	}
	if !got.Status.LastControlRequestWithdrawn {
		t.Fatalf("lastControlRequestWithdrawn = false, want true after the withdrawal")
	}
	if got.Status.LastControlRequestAt != precondition.EncodeStamp(now) {
		t.Fatalf("lastControlRequestAt = %q, want %q (refreshed at the withdrawal)", got.Status.LastControlRequestAt, precondition.EncodeStamp(now))
	}

	// Re-adding the same ID stamps a fresh request on the advanced
	// generation; the sequence must not fall back to the pre-withdrawal one.
	readded := getRun(t, c, "run")
	readded.Annotations = map[string]string{courierv1alpha1.SoftStopAnnotation: "req-a"}
	if err := r.syncSoftStop(context.Background(), readded, []corev1.Pod{*liveCoordinator(readded, "11111111-2222-3333-4444-555555555555")}); err != nil {
		t.Fatalf("syncSoftStop re-add: %v", err)
	}
	got = getRun(t, c, "run")
	if got.Status.ControlRequest == nil || got.Status.ControlRequest.ID != "req-a" {
		t.Fatalf("controlRequest after re-add = %+v, want a fresh req-a request", got.Status.ControlRequest)
	}
	if got.Status.LastControlRequestSequence != "42" {
		t.Fatalf("lastControlRequestSequence after re-add = %q, want 42 (the withdrawal advance)", got.Status.LastControlRequestSequence)
	}
	if got.Status.LastControlRequestWithdrawn {
		t.Fatalf("lastControlRequestWithdrawn after re-add = true, want false")
	}

	// A second withdrawal advances again to its own supplying read.
	withdrawn := getRun(t, c, "run")
	withdrawn.Annotations = nil
	wantSecond := withdrawn.ResourceVersion
	if err := r.syncSoftStop(context.Background(), withdrawn, nil); err != nil {
		t.Fatalf("syncSoftStop second withdrawal: %v", err)
	}
	got = getRun(t, c, "run")
	if got.Status.LastControlRequestSequence != wantSecond {
		t.Fatalf("lastControlRequestSequence after second withdrawal = %q, want %q (the second withdrawal read)", got.Status.LastControlRequestSequence, wantSecond)
	}
	if !got.Status.LastControlRequestWithdrawn {
		t.Fatalf("lastControlRequestWithdrawn after second withdrawal = false, want true")
	}
}

// TestSoftStopLineageOnlyWithdrawalAdvancesRetainedSequence pins the
// withdrawal advance for an observation with no stamped request: the
// retained memory stands alone, so without an advance a re-add of the same
// ID would keep the pre-withdrawal generation. The withdrawn flag makes a
// second withdrawn reconcile a no-op.
func TestSoftStopLineageOnlyWithdrawalAdvancesRetainedSequence(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Annotations = map[string]string{
		courierv1alpha1.LastControlRequestAnnotation: precondition.EncodeAcceptedRequestWithSequence("req-a", now.Add(-time.Hour), "5"),
	}
	run.Status.LastControlRequestID = "req-a"
	run.Status.LastControlRequestAt = precondition.EncodeStamp(now.Add(-2 * time.Hour))
	run.Status.LastControlRequestSequence = "10"
	run.ResourceVersion = "42"
	c := phaseClient(t, run)
	r := softStopReconciler(t, c, now)

	if err := r.syncSoftStop(context.Background(), run, nil); err != nil {
		t.Fatalf("syncSoftStop withdraw: %v", err)
	}
	got := getRun(t, c, "run")
	if got.Status.LastControlRequestID != "req-a" {
		t.Fatalf("lastControlRequestId = %q, want req-a retained across the withdrawal", got.Status.LastControlRequestID)
	}
	if got.Status.LastControlRequestSequence != "42" {
		t.Fatalf("lastControlRequestSequence = %q, want 42 (the withdrawal read's resource version)", got.Status.LastControlRequestSequence)
	}
	if !got.Status.LastControlRequestWithdrawn {
		t.Fatalf("lastControlRequestWithdrawn = false, want true after the withdrawal")
	}
	if got.Status.LastControlRequestAt != precondition.EncodeStamp(now) {
		t.Fatalf("lastControlRequestAt = %q, want %q (refreshed at the withdrawal)", got.Status.LastControlRequestAt, precondition.EncodeStamp(now))
	}

	// A second withdrawn reconcile must not advance again, even though the
	// supplying read's resource version has moved past the stored sequence.
	got.ResourceVersion = "999"
	if err := r.syncSoftStop(context.Background(), got, nil); err != nil {
		t.Fatalf("syncSoftStop second withdraw: %v", err)
	}
	again := getRun(t, c, "run")
	if again.Status.LastControlRequestSequence != "42" {
		t.Fatalf("lastControlRequestSequence after second withdraw = %q, want 42 (no re-advance)", again.Status.LastControlRequestSequence)
	}
	if !again.Status.LastControlRequestWithdrawn {
		t.Fatalf("lastControlRequestWithdrawn after second withdraw = false, want true")
	}
}

// TestSoftStopLineageOnlyWithdrawalFencedAgainstMovedResourceVersion pins
// that a withdrawal advance is fenced to the read that supplied it: an
// intervening write between that read and the patch rejects the advance
// instead of committing it beside the newer write, and the withdrawn flag
// stays unset so a fresh reconcile can advance again.
func TestSoftStopLineageOnlyWithdrawalFencedAgainstMovedResourceVersion(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Status.LastControlRequestID = "req-a"
	run.Status.LastControlRequestAt = precondition.EncodeStamp(now.Add(-2 * time.Hour))
	run.Status.LastControlRequestSequence = "10"
	c := phaseClient(t, run)
	r := &CoderRunReconciler{
		Client:       c,
		Now:          frozenClock(now),
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": &admissionSource{}}),
		StatusWriter: fakeStatusWriter{client: c},
	}
	run.ResourceVersion = getRun(t, c, "run").ResourceVersion

	var live courierv1alpha1.CoderRun
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: admissionNamespace, Name: "run"}, &live); err != nil {
		t.Fatalf("get run: %v", err)
	}
	before := live.DeepCopy()
	live.Annotations = map[string]string{courierv1alpha1.LastControlRequestAnnotation: precondition.EncodeAcceptedRequestWithSequence("req-b", now.Add(-time.Hour), "5")}
	if err := c.Patch(context.Background(), &live, client.MergeFrom(before)); err != nil {
		t.Fatalf("concurrent acceptance patch: %v", err)
	}

	if err := r.syncSoftStop(context.Background(), run, nil); err == nil {
		t.Fatal("syncSoftStop: want the fenced withdrawal advance rejected after the resource version moved")
	}
	got := getRun(t, c, "run")
	if got.Status.LastControlRequestID != "req-a" || got.Status.LastControlRequestSequence != "10" || got.Status.LastControlRequestWithdrawn {
		t.Fatalf("retained memory = %q/%q/withdrawn=%v, want req-a/10/false: the stale advance must not be persisted", got.Status.LastControlRequestID, got.Status.LastControlRequestSequence, got.Status.LastControlRequestWithdrawn)
	}
}

// TestSoftStopWithdrawalDoesNotOvertakeAcceptedMemory pins the guard on the
// withdrawal advance: when the API's last-accepted memory names a newer ID
// with a higher sequence, the withdrawal must not advance the retained
// memory past it — the accepted ID stays the resolved identity.
func TestSoftStopWithdrawalDoesNotOvertakeAcceptedMemory(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Annotations = map[string]string{
		courierv1alpha1.LastControlRequestAnnotation: precondition.EncodeAcceptedRequestWithSequence("req-b", now.Add(-2*time.Hour), "50"),
	}
	run.Status.ControlRequest = softStopRequest("req-a", "11111111-2222-3333-4444-555555555555", now.Add(-5*time.Minute))
	run.Status.LastControlRequestID = "req-a"
	run.Status.LastControlRequestAt = precondition.EncodeStamp(now.Add(-time.Hour))
	run.Status.LastControlRequestSequence = "10"
	run.ResourceVersion = "60"
	c := phaseClient(t, run)
	r := softStopReconciler(t, c, now)

	if err := r.syncSoftStop(context.Background(), run, nil); err != nil {
		t.Fatalf("syncSoftStop withdraw: %v", err)
	}
	got := getRun(t, c, "run")
	if got.Status.LastControlRequestID != "req-a" || got.Status.LastControlRequestSequence != "10" ||
		got.Status.LastControlRequestAt != precondition.EncodeStamp(now.Add(-time.Hour)) {
		t.Fatalf("retained memory = %q/%q/%q, want req-a/10/%q unchanged", got.Status.LastControlRequestID, got.Status.LastControlRequestSequence, got.Status.LastControlRequestAt, precondition.EncodeStamp(now.Add(-time.Hour)))
	}
}

func TestSoftStopNoLivePodDoesNotStamp(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Annotations = map[string]string{courierv1alpha1.SoftStopAnnotation: "req-123"}
	// No coordinator pod: there is no live incarnation to fence the request to.
	c := phaseClient(t, run)
	r := softStopReconciler(t, c, now)

	if err := r.syncSoftStop(context.Background(), run, nil); err != nil {
		t.Fatalf("syncSoftStop: %v", err)
	}
	got := getRun(t, c, "run")
	if got.Status.ControlRequest != nil {
		t.Fatalf("controlRequest = %+v, want nil (no live coordinator to address it to)", got.Status.ControlRequest)
	}
	// The lineage is still persisted: the annotation value is recorded as the
	// last-seen request ID even without a stamp, so a withdrawal cannot revert
	// the action lineage to an older value or the no-request digest.
	if got.Status.LastControlRequestID != "req-123" {
		t.Fatalf("lastControlRequestId = %q, want req-123 persisted without a stamp", got.Status.LastControlRequestID)
	}
}

// TestSoftStopAnnotationChangeWithoutStampPersistsLineage pins that the
// retained last-control-request ID advances when the controller observes a new
// annotation value, even if it cannot stamp a ControlRequest (no live pod).
// A delayed duplicate confirmed against the older lineage must not match after
// the newer value is withdrawn.
func TestSoftStopAnnotationChangeWithoutStampPersistsLineage(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	// A was previously stamped: the record and the retained ID stand.
	run.Status.ControlRequest = softStopRequest("req-a", "11111111-2222-3333-4444-555555555555", now.Add(-10*time.Minute))
	run.Status.LastControlRequestID = "req-a"
	// B supersedes A on the annotation but the controller has no live pod to
	// stamp B with.
	run.Annotations = map[string]string{courierv1alpha1.SoftStopAnnotation: "req-b"}
	c := phaseClient(t, run)
	r := softStopReconciler(t, c, now)

	// Call syncSoftStop directly: a full Reconcile does more than soft-stop
	// ingress and would clear the record for unrelated reasons.
	if err := r.syncSoftStop(context.Background(), run, nil); err != nil {
		t.Fatalf("syncSoftStop: %v", err)
	}
	got := getRun(t, c, "run")
	// The stamp is untouched (no pod), but the lineage has advanced to B.
	if got.Status.ControlRequest == nil || got.Status.ControlRequest.ID != "req-a" {
		t.Fatalf("controlRequest = %+v, want req-a untouched (no live pod)", got.Status.ControlRequest)
	}
	if got.Status.LastControlRequestID != "req-b" {
		t.Fatalf("lastControlRequestId = %q, want req-b persisted on annotation observation", got.Status.LastControlRequestID)
	}

	// Now B is withdrawn. The withdrawal clears the record but retains B as
	// the lineage — it does not revert to A.
	withdrawn := got.DeepCopy()
	withdrawn.Annotations = map[string]string{}
	if err := r.syncSoftStop(context.Background(), withdrawn, nil); err != nil {
		t.Fatalf("syncSoftStop withdraw: %v", err)
	}
	got = getRun(t, c, "run")
	if got.Status.ControlRequest != nil {
		t.Fatalf("controlRequest = %+v, want nil after the withdrawal", got.Status.ControlRequest)
	}
	if got.Status.LastControlRequestID != "req-b" {
		t.Fatalf("lastControlRequestId = %q, want req-b retained across the withdrawal", got.Status.LastControlRequestID)
	}
}

// TestSoftStopDisarmedAnnotationPersistsLineage pins that a disarmed value
// still advances the retained lineage on observation: the disarm must not
// short-circuit the persistence, or a withdrawal would revert the action
// lineage to the older request.
func TestSoftStopDisarmedAnnotationPersistsLineage(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Annotations = map[string]string{courierv1alpha1.SoftStopAnnotation: "req-b"}
	run.Status.LastControlRequestID = "req-a"
	observeSoftStopDisarm(run, "req-b", now)
	pod := liveCoordinator(run, "22222222-2222-3333-4444-555555555555")
	c := phaseClient(t, run, pod)
	r := softStopReconciler(t, c, now)

	if err := r.syncSoftStop(context.Background(), run, []corev1.Pod{*pod}); err != nil {
		t.Fatalf("syncSoftStop: %v", err)
	}
	got := getRun(t, c, "run")
	if got.Status.ControlRequest != nil {
		t.Fatalf("controlRequest = %+v, want nil (disarmed values never stamp)", got.Status.ControlRequest)
	}
	if got.Status.LastControlRequestID != "req-b" {
		t.Fatalf("lastControlRequestId = %q, want req-b persisted for the disarmed value", got.Status.LastControlRequestID)
	}
}

// TestSoftStopReobservingSameIDRefreshesStampOverAcceptedMemory pins that
// re-observing the retained ID refreshes its stamp when the live value
// supersedes an API-accepted different ID, with no live pod to stamp a
// record: A was retained, the API accepted B (stamped newer), then kubectl
// restored A. Without the refresh, the retained A stamp stays older than
// B's acceptance, so a withdrawal of A would let B's acceptance win and a
// delayed B confirmation match again.
func TestSoftStopReobservingSameIDRefreshesStampOverAcceptedMemory(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Annotations = map[string]string{
		courierv1alpha1.SoftStopAnnotation:           "req-a",
		courierv1alpha1.LastControlRequestAnnotation: precondition.EncodeAcceptedRequest("req-b", now.Add(-time.Minute)),
	}
	run.Status.LastControlRequestID = "req-a"
	run.Status.LastControlRequestAt = precondition.EncodeStamp(now.Add(-2 * time.Hour))
	c := phaseClient(t, run)
	r := softStopReconciler(t, c, now)

	if err := r.syncSoftStop(context.Background(), run, nil); err != nil {
		t.Fatalf("syncSoftStop: %v", err)
	}
	got := getRun(t, c, "run")
	if got.Status.LastControlRequestID != "req-a" {
		t.Fatalf("lastControlRequestId = %q, want req-a", got.Status.LastControlRequestID)
	}
	if got.Status.LastControlRequestAt != precondition.EncodeStamp(now) {
		t.Fatalf("lastControlRequestAt = %q, want %q (refreshed past the req-b acceptance)", got.Status.LastControlRequestAt, precondition.EncodeStamp(now))
	}
}

// TestSoftStopReobservingSameIDRefreshesSequenceOverAcceptedMemory pins
// sequence-first ordering for soft-stop: the accepted memory has a higher
// sequence but an earlier stamp, so the retained stamp and sequence must
// still refresh from the supplying read.
func TestSoftStopReobservingSameIDRefreshesSequenceOverAcceptedMemory(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Annotations = map[string]string{
		courierv1alpha1.SoftStopAnnotation:           "req-a",
		courierv1alpha1.LastControlRequestAnnotation: precondition.EncodeAcceptedRequestWithSequence("req-b", now.Add(-2*time.Hour), "50"),
	}
	run.Status.LastControlRequestID = "req-a"
	run.Status.LastControlRequestAt = precondition.EncodeStamp(now.Add(-time.Hour))
	run.Status.LastControlRequestSequence = "10"
	c := phaseClient(t, run)
	wantSeq := getRun(t, c, "run").ResourceVersion
	run.ResourceVersion = wantSeq
	r := softStopReconciler(t, c, now)

	if err := r.syncSoftStop(context.Background(), run, nil); err != nil {
		t.Fatalf("syncSoftStop: %v", err)
	}
	got := getRun(t, c, "run")
	if got.Status.LastControlRequestID != "req-a" {
		t.Fatalf("lastControlRequestId = %q, want req-a", got.Status.LastControlRequestID)
	}
	if got.Status.LastControlRequestAt != precondition.EncodeStamp(now) {
		t.Fatalf("lastControlRequestAt = %q, want %q (refreshed by sequence)", got.Status.LastControlRequestAt, precondition.EncodeStamp(now))
	}
	if got.Status.LastControlRequestSequence != wantSeq {
		t.Fatalf("lastControlRequestSequence = %q, want %q (supplying read)", got.Status.LastControlRequestSequence, wantSeq)
	}
}

// TestSoftStopObservationFencedAgainstMovedResourceVersion pins that the
// soft-stop lineage observation write is fenced to the resource version that
// supplied the annotation: a concurrent acceptance moving the version between
// the read and the patch rejects the write instead of committing a stale
// observation stamped newer than the acceptance.
func TestSoftStopObservationFencedAgainstMovedResourceVersion(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Annotations = map[string]string{courierv1alpha1.SoftStopAnnotation: "req-b"}
	run.Status.LastControlRequestID = "req-a"
	c := phaseClient(t, run)
	r := &CoderRunReconciler{
		Client:       c,
		Now:          frozenClock(now),
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": &admissionSource{}}),
		StatusWriter: fakeStatusWriter{client: c},
	}

	var live courierv1alpha1.CoderRun
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: admissionNamespace, Name: "run"}, &live); err != nil {
		t.Fatalf("get run: %v", err)
	}
	before := live.DeepCopy()
	live.Annotations[courierv1alpha1.LastControlRequestAnnotation] = precondition.EncodeAcceptedRequest("req-c", now)
	if err := c.Patch(context.Background(), &live, client.MergeFrom(before)); err != nil {
		t.Fatalf("concurrent acceptance patch: %v", err)
	}

	if err := r.syncSoftStop(context.Background(), run, nil); err == nil {
		t.Fatal("syncSoftStop: want the fenced observation rejected after the resource version moved")
	}
	got := getRun(t, c, "run")
	if got.Status.LastControlRequestID != "req-a" {
		t.Fatalf("lastControlRequestId = %q, want req-a: the stale observation must not be persisted", got.Status.LastControlRequestID)
	}
}

func TestSoftStopRelaunchUnacknowledgedClearsAndObserves(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Status.Restarts = 1
	run.Status.ControlRequest = softStopRequest("req-1", "11111111-2222-3333-4444-555555555555", now.Add(-5*time.Minute))
	// No acknowledgement from the named incarnation.
	c := phaseClient(t, run)
	r := softStopReconciler(t, c, now)

	if _, err := r.relaunchAfterInfraLoss(context.Background(), run, podLostReason, podLostEventReason, nil); err != nil {
		t.Fatalf("relaunchAfterInfraLoss: %v", err)
	}
	if run.Status.ControlRequest != nil {
		t.Fatalf("controlRequest = %+v, want cleared after relaunch", run.Status.ControlRequest)
	}
	cond := apimeta.FindStatusCondition(run.Status.Conditions, courierv1alpha1.ConditionSoftStopObserved)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != courierv1alpha1.ConditionReasonUnacknowledged {
		t.Fatalf("SoftStopObserved = %+v, want True/Unacknowledged", cond)
	}
	if cond.Message != courierv1alpha1.SoftStopDisarmMessage("req-1") {
		t.Fatalf("SoftStopObserved message = %q, want the disarmed value %q recorded", cond.Message, "req-1")
	}
	if run.Status.Phase != courierv1alpha1.PhaseClaimed {
		t.Fatalf("phase = %s, want Claimed after an infra relaunch", run.Status.Phase)
	}
	// The disarm must survive the actual merge-patch write, not just live
	// in memory: read the run back from the API.
	got := getRun(t, c, "run")
	if got.Status.ControlRequest != nil {
		t.Fatalf("persisted controlRequest = %+v, want cleared", got.Status.ControlRequest)
	}
	if cond := apimeta.FindStatusCondition(got.Status.Conditions, courierv1alpha1.ConditionSoftStopObserved); cond == nil || cond.Reason != courierv1alpha1.ConditionReasonUnacknowledged {
		t.Fatalf("persisted SoftStopObserved = %+v, want True/Unacknowledged", cond)
	}
}

func TestSoftStopRelaunchAcknowledgedClearsSilently(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Status.Restarts = 1
	run.Status.ControlRequest = softStopRequest("req-1", "11111111-2222-3333-4444-555555555555", now.Add(-5*time.Minute))
	// The named incarnation acknowledged the request before it was torn down.
	run.Status.ControlRequestAck = &courierv1alpha1.ControlRequestAck{
		ID: "req-1",
		At: metav1.NewTime(now.Add(-2 * time.Minute)),
	}
	c := phaseClient(t, run)
	r := softStopReconciler(t, c, now)

	if _, err := r.relaunchAfterInfraLoss(context.Background(), run, podLostReason, podLostEventReason, nil); err != nil {
		t.Fatalf("relaunchAfterInfraLoss: %v", err)
	}
	if run.Status.ControlRequest != nil {
		t.Fatalf("controlRequest = %+v, want cleared after relaunch", run.Status.ControlRequest)
	}
	// The acknowledgement survives as the settled-value memory: the same
	// annotation must not stamp the replacement.
	if run.Status.ControlRequestAck == nil || run.Status.ControlRequestAck.ID != "req-1" {
		t.Fatalf("controlRequestAck = %+v, want the settled ack retained", run.Status.ControlRequestAck)
	}
	if cond := apimeta.FindStatusCondition(run.Status.Conditions, courierv1alpha1.ConditionSoftStopObserved); cond != nil {
		t.Fatalf("SoftStopObserved = %+v, want none for an acknowledged request", cond)
	}
	if run.Status.Phase != courierv1alpha1.PhaseClaimed {
		t.Fatalf("phase = %s, want Claimed after an infra relaunch", run.Status.Phase)
	}
	if got := getRun(t, c, "run"); got.Status.ControlRequest != nil {
		t.Fatalf("persisted controlRequest = %+v, want cleared", got.Status.ControlRequest)
	}
}

// TestSoftStopDisarmedValueNeverRetargets pins the fence across a relaunch:
// a replacement incarnation is never handed its predecessor's request. The
// same annotation value stays disarmed while its observation stands, and a
// fresh request requires a new value — or a withdrawal and re-add.
func TestSoftStopDisarmedValueNeverRetargets(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Annotations = map[string]string{courierv1alpha1.SoftStopAnnotation: "req-1"}
	run.Status.Restarts = 1
	run.Status.ControlRequest = softStopRequest("req-1", "00000000-0000-0000-0000-000000000old", now.Add(-5*time.Minute))
	c := phaseClient(t, run)
	r := softStopReconciler(t, c, now)
	if _, err := r.relaunchAfterInfraLoss(context.Background(), run, podLostReason, podLostEventReason, nil); err != nil {
		t.Fatalf("relaunchAfterInfraLoss: %v", err)
	}
	if got := getRun(t, c, "run"); got.Status.ControlRequest != nil {
		t.Fatalf("persisted controlRequest = %+v, want disarmed", got.Status.ControlRequest)
	}

	// The replacement reaches Running with the same annotation value: it
	// must not be handed the predecessor's request.
	replacement := getRun(t, c, "run")
	replacement.Status.Phase = courierv1alpha1.PhaseRunning
	replacement.ResourceVersion = ""
	c2 := phaseClient(t, replacement, liveCoordinator(replacement, "22222222-2222-3333-4444-555555555555"))
	r2 := softStopReconciler(t, c2, now)
	if err := r2.syncSoftStop(context.Background(), replacement, []corev1.Pod{*liveCoordinator(replacement, "22222222-2222-3333-4444-555555555555")}); err != nil {
		t.Fatalf("syncSoftStop: %v", err)
	}
	if got := getRun(t, c2, "run"); got.Status.ControlRequest != nil {
		t.Fatalf("replacement was handed the predecessor's request: %+v", got.Status.ControlRequest)
	}

	// Withdrawing the annotation disarms the memory; re-adding the same
	// value is then a fresh request.
	withdrawn := getRun(t, c2, "run")
	withdrawn.Annotations = nil
	if err := r2.syncSoftStop(context.Background(), withdrawn, []corev1.Pod{*liveCoordinator(withdrawn, "22222222-2222-3333-4444-555555555555")}); err != nil {
		t.Fatalf("syncSoftStop withdraw: %v", err)
	}
	readded := getRun(t, c2, "run")
	readded.Annotations = map[string]string{courierv1alpha1.SoftStopAnnotation: "req-1"}
	if err := r2.syncSoftStop(context.Background(), readded, []corev1.Pod{*liveCoordinator(readded, "22222222-2222-3333-4444-555555555555")}); err != nil {
		t.Fatalf("syncSoftStop re-add: %v", err)
	}
	got := getRun(t, c2, "run")
	if got.Status.ControlRequest == nil || got.Status.ControlRequest.ID != "req-1" || got.Status.ControlRequest.TargetPodUID != "22222222-2222-3333-4444-555555555555" {
		t.Fatalf("controlRequest after withdrawal = %+v, want a fresh request fenced to the replacement", got.Status.ControlRequest)
	}
}

// TestSoftStopUnprojectedAnnotationDisarmedAtRelaunch pins the async gap the
// write-side precondition cannot fence: ingress records the annotation before
// the controller projects the record, and the incarnation dies in between, so
// the relaunch finds no record to disarm. The annotation still names a request
// addressed to the torn-down incarnation: it is remembered as disarmed
// unacknowledged, and the replacement is never handed it.
func TestSoftStopUnprojectedAnnotationDisarmedAtRelaunch(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Annotations = map[string]string{courierv1alpha1.SoftStopAnnotation: "req-1"}
	run.Status.Restarts = 1
	// No projected record: the incarnation was torn down before syncSoftStop
	// could stamp one.
	c := phaseClient(t, run)
	r := softStopReconciler(t, c, now)

	if _, err := r.relaunchAfterInfraLoss(context.Background(), run, podLostReason, podLostEventReason, nil); err != nil {
		t.Fatalf("relaunchAfterInfraLoss: %v", err)
	}
	cond := apimeta.FindStatusCondition(run.Status.Conditions, courierv1alpha1.ConditionSoftStopObserved)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != courierv1alpha1.ConditionReasonUnacknowledged {
		t.Fatalf("SoftStopObserved = %+v, want True/Unacknowledged", cond)
	}
	if cond.Message != courierv1alpha1.SoftStopDisarmMessage("req-1") {
		t.Fatalf("SoftStopObserved message = %q, want the unprojected value %q recorded", cond.Message, "req-1")
	}
	got := getRun(t, c, "run")
	if cond := apimeta.FindStatusCondition(got.Status.Conditions, courierv1alpha1.ConditionSoftStopObserved); cond == nil || cond.Message != courierv1alpha1.SoftStopDisarmMessage("req-1") {
		t.Fatalf("persisted SoftStopObserved = %+v, want the disarm memory", cond)
	}

	// The replacement reaches Running with the annotation still armed: it must
	// not be handed the predecessor's request.
	replacement := getRun(t, c, "run")
	replacement.Status.Phase = courierv1alpha1.PhaseRunning
	replacement.ResourceVersion = ""
	c2 := phaseClient(t, replacement, liveCoordinator(replacement, "22222222-2222-3333-4444-555555555555"))
	r2 := softStopReconciler(t, c2, now)
	if err := r2.syncSoftStop(context.Background(), replacement, []corev1.Pod{*liveCoordinator(replacement, "22222222-2222-3333-4444-555555555555")}); err != nil {
		t.Fatalf("syncSoftStop: %v", err)
	}
	if got := getRun(t, c2, "run"); got.Status.ControlRequest != nil {
		t.Fatalf("replacement was handed the unprojected predecessor's request: %+v", got.Status.ControlRequest)
	}
}

// TestSoftStopSupersededUnprojectedAnnotationDisarmedAtRelaunch pins the
// supersession gap: a newer annotation can replace a projected record before
// the controller projects it. The relaunch sees the record, but the annotation
// carries the newest request addressed to the dying incarnation — the value
// syncSoftStop would hand the replacement — so it must be disarmed too.
func TestSoftStopSupersededUnprojectedAnnotationDisarmedAtRelaunch(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Status.Restarts = 1
	run.Status.ControlRequest = softStopRequest("req-A", "11111111-2222-3333-4444-555555555555", now.Add(-5*time.Minute))
	// req-B superseded the projected record at the annotation ingress; the
	// projection has not caught up.
	run.Annotations = map[string]string{courierv1alpha1.SoftStopAnnotation: "req-B"}
	c := phaseClient(t, run)
	r := softStopReconciler(t, c, now)

	if _, err := r.relaunchAfterInfraLoss(context.Background(), run, podLostReason, podLostEventReason, nil); err != nil {
		t.Fatalf("relaunchAfterInfraLoss: %v", err)
	}
	if run.Status.ControlRequest != nil {
		t.Fatalf("controlRequest = %+v, want cleared after relaunch", run.Status.ControlRequest)
	}
	cond := apimeta.FindStatusCondition(run.Status.Conditions, courierv1alpha1.ConditionSoftStopObserved)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != courierv1alpha1.ConditionReasonUnacknowledged {
		t.Fatalf("SoftStopObserved = %+v, want True/Unacknowledged", cond)
	}
	if cond.Message != courierv1alpha1.SoftStopDisarmMessage("req-B") {
		t.Fatalf("SoftStopObserved message = %q, want the superseding annotation %q remembered", cond.Message, "req-B")
	}
	got := getRun(t, c, "run")
	if cond := apimeta.FindStatusCondition(got.Status.Conditions, courierv1alpha1.ConditionSoftStopObserved); cond == nil || cond.Message != courierv1alpha1.SoftStopDisarmMessage("req-B") {
		t.Fatalf("persisted SoftStopObserved = %+v, want the disarm memory", cond)
	}

	// The replacement reaches Running with the superseded annotation still
	// armed: it must not be handed the predecessor's request.
	replacement := getRun(t, c, "run")
	replacement.Status.Phase = courierv1alpha1.PhaseRunning
	replacement.ResourceVersion = ""
	c2 := phaseClient(t, replacement, liveCoordinator(replacement, "22222222-2222-3333-4444-555555555555"))
	r2 := softStopReconciler(t, c2, now)
	if err := r2.syncSoftStop(context.Background(), replacement, []corev1.Pod{*liveCoordinator(replacement, "22222222-2222-3333-4444-555555555555")}); err != nil {
		t.Fatalf("syncSoftStop: %v", err)
	}
	if got := getRun(t, c2, "run"); got.Status.ControlRequest != nil {
		t.Fatalf("replacement was handed the superseded predecessor's request: %+v", got.Status.ControlRequest)
	}
}

// observedChargeRecorder records the relaunch charge's observed write so a
// test can pin the identity and version the charge is fenced to.
type observedChargeRecorder struct {
	fakeStatusWriter
	calls int
	uid   string
	rv    string
}

func (w *observedChargeRecorder) PatchStatusObserved(ctx context.Context, name types.NamespacedName, patch []byte, uid, resourceVersion string) error {
	w.calls++
	w.uid, w.rv = uid, resourceVersion
	return w.fakeStatusWriter.PatchStatusObserved(ctx, name, patch, uid, resourceVersion)
}

// TestSoftStopRelaunchChargeIsObservedFenced pins the race fence: the
// relaunch charge commits only while the run stands at the observed resource
// version, so an annotation ingress that commits between the reconcile's read
// and the charge rejects the charge instead of committing beside it.
func TestSoftStopRelaunchChargeIsObservedFenced(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Status.Restarts = 1
	run.UID = "run-uid"
	run.ResourceVersion = "41"
	c := phaseClient(t, run)
	w := &observedChargeRecorder{fakeStatusWriter: fakeStatusWriter{client: c}}
	r := softStopReconciler(t, c, now)
	r.StatusWriter = w

	snapshot := getRun(t, c, "run")
	if _, err := r.relaunchAfterInfraLoss(context.Background(), snapshot, podLostReason, podLostEventReason, nil); err != nil {
		t.Fatalf("relaunchAfterInfraLoss: %v", err)
	}
	if w.calls != 1 {
		t.Fatalf("observed charge writes = %d, want 1", w.calls)
	}
	if w.uid != "run-uid" {
		t.Fatalf("charge fenced to uid %q, want run-uid", w.uid)
	}
	if w.rv != snapshot.ResourceVersion {
		t.Fatalf("charge fenced to resource version %q, want the observed %q", w.rv, snapshot.ResourceVersion)
	}
}

// TestSoftStopRelaunchChargeConflictLeavesRunUnchanged pins the convergence
// half of the race fence: when the charge is rejected, the error propagates
// for a requeue and the run stays where the observation left it — still
// Running, still uncharged — so the next reconcile retries the relaunch from
// a fresh read that sees any annotation the race wrote.
func TestSoftStopRelaunchChargeConflictLeavesRunUnchanged(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Status.Restarts = 1
	c := phaseClient(t, run)
	r := softStopReconciler(t, c, now)
	r.StatusWriter = failingStatusWriter{}

	if _, err := r.relaunchAfterInfraLoss(context.Background(), run, podLostReason, podLostEventReason, nil); err == nil {
		t.Fatal("relaunchAfterInfraLoss accepted a rejected charge")
	}
	got := getRun(t, c, "run")
	if got.Status.Phase != courierv1alpha1.PhaseRunning {
		t.Fatalf("phase = %q, want Running: a rejected charge must not move the run on", got.Status.Phase)
	}
	if got.Status.Restarts != 1 {
		t.Fatalf("restarts = %d, want 1: a rejected charge must not charge a credit", got.Status.Restarts)
	}
}

func TestSoftStopTerminalClearsRequestAndAck(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Status.ControlRequest = softStopRequest("req-1", "11111111-2222-3333-4444-555555555555", now.Add(-5*time.Minute))
	run.Status.ControlRequestAck = &courierv1alpha1.ControlRequestAck{
		ID: "req-1",
		At: metav1.NewTime(now.Add(-2 * time.Minute)),
	}
	c := phaseClient(t, run)
	r := softStopReconciler(t, c, now)

	if _, err := r.transitionTerminal(context.Background(), run, courierv1alpha1.PhaseNeedsHuman, "", terminalLifecycleIntent{}, nil); err != nil {
		t.Fatalf("transitionTerminal: %v", err)
	}
	if run.Status.ControlRequest != nil {
		t.Fatalf("controlRequest = %+v, want cleared on terminalization", run.Status.ControlRequest)
	}
	if run.Status.ControlRequestAck != nil {
		t.Fatalf("controlRequestAck = %+v, want cleared on terminalization", run.Status.ControlRequestAck)
	}
	if run.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phase = %s, want NeedsHuman", run.Status.Phase)
	}
	got := getRun(t, c, "run")
	if got.Status.ControlRequest != nil || got.Status.ControlRequestAck != nil {
		t.Fatalf("persisted control pair = %+v / %+v, want both cleared on terminalization", got.Status.ControlRequest, got.Status.ControlRequestAck)
	}
}

func TestSoftStopOversizedAnnotationSkipsStampWithoutFailing(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Annotations = map[string]string{courierv1alpha1.SoftStopAnnotation: strings.Repeat("x", maxSoftStopRequestIDLength+1)}
	pod := liveCoordinator(run, "11111111-2222-3333-4444-555555555555")
	c := phaseClient(t, run, pod)
	r := softStopReconciler(t, c, now)

	if err := r.syncSoftStop(context.Background(), run, []corev1.Pod{*pod}); err != nil {
		t.Fatalf("syncSoftStop must not fail the reconcile for an over-bounds value: %v", err)
	}
	if got := getRun(t, c, "run"); got.Status.ControlRequest != nil {
		t.Fatalf("controlRequest = %+v, want no stamp for a value over the CRD bound", got.Status.ControlRequest)
	}
}
