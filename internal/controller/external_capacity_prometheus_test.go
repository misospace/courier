package controller

import (
	"context"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/extcap"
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
