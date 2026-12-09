package controller

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/extcap"
	"github.com/misospace/courier/internal/source"
)

// TestExternalContentionSharesOnePosturePerCapacityGroup pins the #982
// shared-pool rule: lanes that share a capacityGroup share ONE external
// posture, so a blocked observation withholds admission from every lane in the
// group at once rather than each lane treating one observation as its own free
// capacity. Once the shared identity recovers, each lane still admits only up
// to its own concurrency.
func TestExternalContentionSharesOnePosturePerCapacityGroup(t *testing.T) {
	ctx := context.Background()
	laneA := admissionLane("lane-a", 1)
	laneA.Spec.CapacityGroup = "pool-a"
	laneB := admissionLane("lane-b", 1)
	laneB.Spec.CapacityGroup = "pool-a"
	client := admissionClient(t,
		laneA, laneB,
		admissionRun("a", "lane-a", courierv1alpha1.PhasePending),
		admissionRun("b", "lane-b", courierv1alpha1.PhasePending),
	)
	postures := map[string]extcap.Posture{"pool-a": {State: extcap.StateBlocked, Reason: extcap.ReasonBelowBlock}}
	reconciler := admissionReconciler(client)
	reconciler.ExternalCapacity = admissionPosturer{postures: postures}

	for _, name := range []string{"a", "b"} {
		result, err := reconciler.Reconcile(ctx, admissionRequest(name))
		if err != nil {
			t.Fatalf("Reconcile(%s) error = %v", name, err)
		}
		if result.RequeueAfter != capacityRequeueDelay {
			t.Fatalf("Reconcile(%s) RequeueAfter = %v, want %v while the shared identity is blocked", name, result.RequeueAfter, capacityRequeueDelay)
		}
		var run courierv1alpha1.CoderRun
		if err := client.Get(ctx, admissionKey(name), &run); err != nil {
			t.Fatalf("get %s: %v", name, err)
		}
		if run.Status.Phase != courierv1alpha1.PhasePending {
			t.Fatalf("%s phase = %q, want Pending while the shared identity is blocked", name, run.Status.Phase)
		}
	}

	postures["pool-a"] = extcap.Posture{State: extcap.StateAvailable, Reason: extcap.ReasonWithinThreshold}
	for _, name := range []string{"a", "b"} {
		if _, err := reconciler.Reconcile(ctx, admissionRequest(name)); err != nil {
			t.Fatalf("Reconcile(%s) on recovery error = %v", name, err)
		}
		var run courierv1alpha1.CoderRun
		if err := client.Get(ctx, admissionKey(name), &run); err != nil {
			t.Fatalf("get %s: %v", name, err)
		}
		if run.Status.Phase != courierv1alpha1.PhaseClaimed {
			t.Fatalf("%s phase = %q, want Claimed once the shared identity is available", name, run.Status.Phase)
		}
	}
}

// TestIdleAdmittedRunHoldsReservationUnderAvailableCapacity pins the #982
// idle-between-tool-calls case: a Running run holds its lane entitlement
// through the existing lane concurrency accounting even while the external
// pool reads available — its coordinator is doing shell or tool work and not
// generating tokens, so the serving pool may look free. The next run waits on
// the full lane instead of over-admitting against a healthy-looking observation.
func TestIdleAdmittedRunHoldsReservationUnderAvailableCapacity(t *testing.T) {
	ctx := context.Background()
	lane := admissionLane("local", 1)
	lane.Spec.CapacityGroup = "pool-a"
	client := admissionClient(t,
		lane,
		admissionRun("idle", "local", courierv1alpha1.PhaseRunning),
		admissionRun("waiting", "local", courierv1alpha1.PhasePending),
	)
	reconciler := admissionReconciler(client)
	reconciler.ExternalCapacity = admissionPosturer{postures: map[string]extcap.Posture{
		"pool-a": {State: extcap.StateAvailable, Reason: extcap.ReasonWithinThreshold},
	}}

	result, err := reconciler.Reconcile(ctx, admissionRequest("waiting"))
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if result.RequeueAfter != capacityRequeueDelay {
		t.Fatalf("RequeueAfter = %v, want %v while the idle run holds the only slot", result.RequeueAfter, capacityRequeueDelay)
	}
	var waiting courierv1alpha1.CoderRun
	if err := client.Get(ctx, admissionKey("waiting"), &waiting); err != nil {
		t.Fatalf("get waiting: %v", err)
	}
	if waiting.Status.Phase != courierv1alpha1.PhasePending {
		t.Fatalf("waiting phase = %q, want Pending: an idle Running run must keep its entitlement under an available observation", waiting.Status.Phase)
	}
}

// TestExternalContentionLeavesOtherCapacityGroupsEligible pins the #982
// independence rule: a blocked local capacity identity never gates an unrelated
// group. A local lane under contention waits while a cloud lane under a
// different, available identity admits.
func TestExternalContentionLeavesOtherCapacityGroupsEligible(t *testing.T) {
	ctx := context.Background()
	local := admissionLane("local", 1)
	local.Spec.CapacityGroup = "pool-a"
	cloud := admissionLane("cloud", 1)
	cloud.Spec.CapacityGroup = "cloud-x"
	client := admissionClient(t,
		local, cloud,
		admissionRun("local-run", "local", courierv1alpha1.PhasePending),
		admissionRun("cloud-run", "cloud", courierv1alpha1.PhasePending),
	)
	reconciler := admissionReconciler(client)
	reconciler.ExternalCapacity = admissionPosturer{postures: map[string]extcap.Posture{
		"pool-a":  {State: extcap.StateBlocked, Reason: extcap.ReasonBelowBlock},
		"cloud-x": {State: extcap.StateAvailable, Reason: extcap.ReasonWithinThreshold},
	}}

	if _, err := reconciler.Reconcile(ctx, admissionRequest("local-run")); err != nil {
		t.Fatalf("Reconcile(local-run) error = %v", err)
	}
	var localRun courierv1alpha1.CoderRun
	if err := client.Get(ctx, admissionKey("local-run"), &localRun); err != nil {
		t.Fatalf("get local-run: %v", err)
	}
	if localRun.Status.Phase != courierv1alpha1.PhasePending {
		t.Fatalf("local-run phase = %q, want Pending under local contention", localRun.Status.Phase)
	}

	if _, err := reconciler.Reconcile(ctx, admissionRequest("cloud-run")); err != nil {
		t.Fatalf("Reconcile(cloud-run) error = %v", err)
	}
	var cloudRun courierv1alpha1.CoderRun
	if err := client.Get(ctx, admissionKey("cloud-run"), &cloudRun); err != nil {
		t.Fatalf("get cloud-run: %v", err)
	}
	if cloudRun.Status.Phase != courierv1alpha1.PhaseClaimed {
		t.Fatalf("cloud-run phase = %q, want Claimed: an unrelated group must stay eligible", cloudRun.Status.Phase)
	}
}

// TestResumeClaimedWithholdsFreshTopologyLaunchUnderBlockedCapacity pins the
// #982 resume/relaunch recheck: a Claimed run with no live coordinator pod
// stays Claimed (preserving source claim and lane reservation) while external
// capacity is blocked or unknown, and launches once capacity recovers.
func TestResumeClaimedWithholdsFreshTopologyLaunchUnderBlockedCapacity(t *testing.T) {
	ctx := context.Background()
	lane := admissionLane("local", 1)
	lane.Spec.CapacityGroup = "pool-a"
	run := admissionRun("claimed", "local", courierv1alpha1.PhaseClaimed)
	run.Status.Branch = "courier/test"
	run.Status.SourceReceipt = "receipt-1"
	client := launcherClientForAdmission(t, lane, run, admissionRun("waiting", "local", courierv1alpha1.PhasePending))

	postures := map[string]extcap.Posture{"pool-a": {State: extcap.StateBlocked, Reason: extcap.ReasonBelowBlock}}
	src := &admissionSource{}
	reconciler := admissionReconciler(client)
	reconciler.Sources = NewSourceRegistry(map[string]source.Adapter{"test": src})
	reconciler.ExternalCapacity = admissionPosturer{postures: postures}
	launches := 0
	reconciler.Launch = func(context.Context, *courierv1alpha1.CoderRun) error {
		launches++
		return nil
	}

	result, err := reconciler.Reconcile(ctx, admissionRequest("claimed"))
	if err != nil {
		t.Fatalf("Reconcile(claimed) error = %v", err)
	}
	if result.RequeueAfter != capacityRequeueDelay {
		t.Fatalf("RequeueAfter = %v, want %v while external capacity is blocked", result.RequeueAfter, capacityRequeueDelay)
	}
	if launches != 0 || len(src.released) != 0 {
		t.Fatalf("launches=%d released=%v, want 0 launches and 0 releases", launches, src.released)
	}

	var stored courierv1alpha1.CoderRun
	if err := client.Get(ctx, admissionKey("claimed"), &stored); err != nil {
		t.Fatalf("get claimed: %v", err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseClaimed || stored.Status.SourceReceipt != "receipt-1" {
		t.Fatalf("stored phase/receipt = %q/%q, want Claimed/receipt-1", stored.Status.Phase, stored.Status.SourceReceipt)
	}

	postures["pool-a"] = extcap.Posture{State: extcap.StateAvailable, Reason: extcap.ReasonWithinThreshold}
	if _, err := reconciler.Reconcile(ctx, admissionRequest("claimed")); err != nil {
		t.Fatalf("Reconcile(claimed) after recovery error = %v", err)
	}
	if launches != 1 {
		t.Fatalf("launches = %d, want 1 after capacity recovers", launches)
	}
	if err := client.Get(ctx, admissionKey("claimed"), &stored); err != nil {
		t.Fatalf("get claimed after recovery: %v", err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseRunning {
		t.Fatalf("stored phase = %q, want Running after recovery", stored.Status.Phase)
	}
}

// TestResumeClaimedAfterInfraLossWithholdsRelaunchUnderBlockedCapacity pins
// the #982 infra-loss relaunch path: when a Running run loses its pod and
// transitions to Claimed, resumeClaimed does not launch a replacement pod while
// external capacity is blocked, preserving Claimed ownership and Restarts.
func TestResumeClaimedAfterInfraLossWithholdsRelaunchUnderBlockedCapacity(t *testing.T) {
	ctx := context.Background()
	lane := admissionLane("local", 1)
	lane.Spec.CapacityGroup = "pool-a"
	run := admissionRun("lost", "local", courierv1alpha1.PhaseRunning)
	run.UID = types.UID("run-uid")
	run.Status.Branch = "courier/test"
	run.Status.SourceReceipt = "receipt-lost"
	client := launcherClientForAdmission(t, lane, run)

	postures := map[string]extcap.Posture{"pool-a": {State: extcap.StateBlocked, Reason: extcap.ReasonBelowBlock}}
	reconciler := admissionReconciler(client)
	reconciler.ExternalCapacity = admissionPosturer{postures: postures}
	launches := 0
	reconciler.Launch = func(context.Context, *courierv1alpha1.CoderRun) error {
		launches++
		return nil
	}

	// First reconcile detects missing pod in Running and returns the run to Claimed.
	if _, err := reconciler.Reconcile(ctx, admissionRequest("lost")); err != nil {
		t.Fatalf("Reconcile(running, missing pod) error = %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := client.Get(ctx, admissionKey("lost"), &stored); err != nil {
		t.Fatalf("get lost: %v", err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseClaimed || stored.Status.Restarts != 1 {
		t.Fatalf("after pod loss phase/restarts = %q/%d, want Claimed/1", stored.Status.Phase, stored.Status.Restarts)
	}

	// Second reconcile enters resumeClaimed and must withhold relaunch while blocked.
	result, err := reconciler.Reconcile(ctx, admissionRequest("lost"))
	if err != nil {
		t.Fatalf("Reconcile(claimed) error = %v", err)
	}
	if result.RequeueAfter != capacityRequeueDelay || launches != 0 {
		t.Fatalf("requeue=%v launches=%d, want %v/0 while blocked", result.RequeueAfter, launches, capacityRequeueDelay)
	}

	postures["pool-a"] = extcap.Posture{State: extcap.StateAvailable, Reason: extcap.ReasonWithinThreshold}
	if _, err := reconciler.Reconcile(ctx, admissionRequest("lost")); err != nil {
		t.Fatalf("Reconcile(claimed) after recovery error = %v", err)
	}
	if launches != 1 {
		t.Fatalf("launches = %d, want 1 after capacity recovers", launches)
	}
}

// TestResumeClaimedAllowsAlreadyLiveRecoveryUnderBlockedCapacity pins the #982
// idempotent-recovery path: when a live run-owned coordinator pod already
// exists, resumeClaimed advances Claimed to Running even if external capacity
// became blocked.
func TestResumeClaimedAllowsAlreadyLiveRecoveryUnderBlockedCapacity(t *testing.T) {
	ctx := context.Background()
	lane := admissionLane("local", 1)
	lane.Spec.CapacityGroup = "pool-a"
	run := admissionRun("live", "local", courierv1alpha1.PhaseClaimed)
	run.UID = types.UID("live-run-uid")
	run.Status.Branch = "courier/test"
	controller := true
	livePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "live-coordinator",
			Namespace: admissionNamespace,
			Labels:    map[string]string{executor.LabelRun: executor.RunLabelValue("live")},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: courierv1alpha1.GroupVersion.String(),
				Kind:       "CoderRun",
				Name:       "live",
				UID:        run.UID,
				Controller: &controller,
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: coordinatorContainerName}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	client := launcherClientForAdmission(t, lane, run, livePod)

	reconciler := admissionReconciler(client)
	reconciler.ExternalCapacity = admissionPosturer{postures: map[string]extcap.Posture{
		"pool-a": {State: extcap.StateBlocked, Reason: extcap.ReasonBelowBlock},
	}}
	launches := 0
	reconciler.Launch = func(context.Context, *courierv1alpha1.CoderRun) error {
		launches++
		return nil
	}

	if _, err := reconciler.Reconcile(ctx, admissionRequest("live")); err != nil {
		t.Fatalf("Reconcile(live) error = %v", err)
	}
	if launches != 1 {
		t.Fatalf("launches = %d, want 1 for already-live recovery", launches)
	}
	var stored courierv1alpha1.CoderRun
	if err := client.Get(ctx, admissionKey("live"), &stored); err != nil {
		t.Fatalf("get live: %v", err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseRunning {
		t.Fatalf("stored phase = %q, want Running", stored.Status.Phase)
	}
}
