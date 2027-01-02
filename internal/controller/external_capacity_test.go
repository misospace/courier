package controller

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/extcap"
)

type admissionPosturer struct {
	postures map[string]extcap.Posture
}

func (p admissionPosturer) Posture(capacityID string) (extcap.Posture, bool) {
	posture, ok := p.postures[capacityID]
	return posture, ok
}

// slotAdmissionPosturer also reports slot availability, so the slot half of
// the admission gate is exercised without a live registry.
type slotAdmissionPosturer struct {
	admissionPosturer
	availabilities map[string]extcap.SlotAvailability
}

func (p slotAdmissionPosturer) SlotAvailability(capacityID string) (extcap.SlotAvailability, bool) {
	availability, ok := p.availabilities[capacityID]
	return availability, ok
}

// reserverPosturer is an admissionPosturer that also records slot
// reservations, so reservation lifecycle is testable without a registry.
type reserverPosturer struct {
	admissionPosturer
	reserved map[string]bool
}

func (p *reserverPosturer) ReserveSlot(capacityID, reservationID string) error {
	if p.reserved == nil {
		p.reserved = map[string]bool{}
	}
	if p.reserved[capacityID+"/"+reservationID] {
		return extcap.ErrDuplicateReservation
	}
	p.reserved[capacityID+"/"+reservationID] = true
	return nil
}

func (p *reserverPosturer) ReleaseSlot(capacityID, reservationID string) error {
	if !p.reserved[capacityID+"/"+reservationID] {
		return extcap.ErrUnknownReservation
	}
	delete(p.reserved, capacityID+"/"+reservationID)
	return nil
}

func TestReconcileSlotReservationFollowsPhase(t *testing.T) {
	lane := admissionLane("local", 2)
	lane.Spec.CapacityGroup = "pool-a"
	client := admissionClient(t, lane, admissionRun("waiting", "local", courierv1alpha1.PhaseClaimed))
	reconciler := admissionReconciler(client)
	gate := &reserverPosturer{admissionPosturer: admissionPosturer{postures: map[string]extcap.Posture{"pool-a": {State: extcap.StateAvailable}}}}
	reconciler.ExternalCapacity = gate

	reconciler.reconcileSlotReservation(context.Background(), admissionRun("waiting", "local", courierv1alpha1.PhaseClaimed))
	if !gate.reserved["pool-a/waiting"] {
		t.Fatal("Claimed run holds no reservation, want reserved")
	}
	// Repeat reconcile is a no-op, not an error.
	reconciler.reconcileSlotReservation(context.Background(), admissionRun("waiting", "local", courierv1alpha1.PhaseRunning))
	if !gate.reserved["pool-a/waiting"] {
		t.Fatal("Running run lost its reservation")
	}
	reconciler.reconcileSlotReservation(context.Background(), admissionRun("waiting", "local", courierv1alpha1.PhaseVerifying))
	if gate.reserved["pool-a/waiting"] {
		t.Fatal("Verifying run still holds its reservation, want released")
	}
}

func TestReconcileDeletingRunReleasesReservation(t *testing.T) {
	lane := admissionLane("local", 2)
	lane.Spec.CapacityGroup = "pool-a"
	run := admissionRun("waiting", "local", courierv1alpha1.PhaseRunning)
	now := time.Now()
	run.Finalizers = []string{"test-finalizer"}
	run.DeletionTimestamp = &metav1.Time{Time: now}
	client := admissionClient(t, lane, run)
	reconciler := admissionReconciler(client)
	gate := &reserverPosturer{admissionPosturer: admissionPosturer{postures: map[string]extcap.Posture{"pool-a": {State: extcap.StateAvailable}}}, reserved: map[string]bool{"pool-a/waiting": true}}
	reconciler.ExternalCapacity = gate

	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("waiting")); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if gate.reserved["pool-a/waiting"] {
		t.Fatal("deleting run still holds its reservation, want released")
	}
}

func TestExternalCapacityBlocksSlotCeiling(t *testing.T) {
	available := extcap.Posture{State: extcap.StateAvailable, Reason: extcap.ReasonWithinThreshold}
	gate := slotAdmissionPosturer{
		admissionPosturer: admissionPosturer{postures: map[string]extcap.Posture{"pool-a": available}},
		availabilities:    map[string]extcap.SlotAvailability{"pool-a": {State: extcap.StateBlocked, Reason: extcap.ReasonCeilingExhausted}},
	}
	posture, blocked := externalCapacityBlocks(gate, "pool-a", "")
	if !blocked || posture.State != extcap.StateBlocked || posture.Reason != extcap.ReasonSlotUnavailable {
		t.Fatalf("slot-blocked gate = (%+v, %v), want blocked with slot-unavailable", posture, blocked)
	}
	gate.availabilities["pool-a"] = extcap.SlotAvailability{State: extcap.StateAvailable, Reason: extcap.ReasonWithinCeiling}
	if _, blocked := externalCapacityBlocks(gate, "pool-a", ""); blocked {
		t.Fatal("available slot availability blocked admission, want admitted")
	}
	// No slot policy: the percent posture alone decides.
	percentOnly := slotAdmissionPosturer{admissionPosturer: gate.admissionPosturer}
	if _, blocked := externalCapacityBlocks(percentOnly, "pool-a", ""); blocked {
		t.Fatal("percent-only gate blocked admission, want admitted")
	}
}

// excludingPosturer reports blocked unless the check excludes its own
// reservation, so the Claimed recheck's self-exclusion is testable.
type excludingPosturer struct {
	admissionPosturer
}

func (p excludingPosturer) SlotAvailability(capacityID string) (extcap.SlotAvailability, bool) {
	return extcap.SlotAvailability{State: extcap.StateBlocked, Reason: extcap.ReasonCeilingExhausted}, true
}

func (p excludingPosturer) SlotAvailabilityExcluding(capacityID, excludeReservationID string) (extcap.SlotAvailability, bool) {
	if excludeReservationID == "waiting" {
		return extcap.SlotAvailability{State: extcap.StateAvailable, Reason: extcap.ReasonWithinCeiling}, true
	}
	return p.SlotAvailability(capacityID)
}

func TestExternalCapacityBlocksExcludesOwnReservation(t *testing.T) {
	gate := excludingPosturer{admissionPosturer: admissionPosturer{postures: map[string]extcap.Posture{"pool-a": {State: extcap.StateAvailable}}}}
	if _, blocked := externalCapacityBlocks(gate, "pool-a", ""); !blocked {
		t.Fatal("gate without exclusion admitted, want blocked")
	}
	if _, blocked := externalCapacityBlocks(gate, "pool-a", "waiting"); blocked {
		t.Fatal("gate excluding own reservation blocked, want admitted")
	}
	if _, blocked := externalCapacityBlocks(gate, "pool-a", "other"); !blocked {
		t.Fatal("gate excluding another reservation admitted, want blocked")
	}
}

// TestReconcileExternalCapacityWithholdsAdmission pins the #981 admission
// gate: a lane whose capacity identity has a non-available posture waits on
// the bounded requeue with the run still Pending, an unconfigured identity
// admits normally, and the same identity's recovery admits the run.
func TestReconcileExternalCapacityWithholdsAdmission(t *testing.T) {
	ctx := context.Background()
	lane := admissionLane("local", 2)
	lane.Spec.CapacityGroup = "pool-a"
	client := admissionClient(t, lane, admissionRun("waiting", "local", courierv1alpha1.PhasePending))
	postures := map[string]extcap.Posture{"pool-a": {State: extcap.StateBlocked, Reason: extcap.ReasonBelowBlock}}
	reconciler := admissionReconciler(client)
	reconciler.ExternalCapacity = admissionPosturer{postures: postures}

	result, err := reconciler.Reconcile(ctx, admissionRequest("waiting"))
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if result.RequeueAfter != capacityRequeueDelay {
		t.Fatalf("RequeueAfter = %v, want %v while external capacity is blocked", result.RequeueAfter, capacityRequeueDelay)
	}
	var run courierv1alpha1.CoderRun
	if err := client.Get(ctx, admissionKey("waiting"), &run); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status.Phase != courierv1alpha1.PhasePending {
		t.Fatalf("phase = %q, want Pending while external capacity is blocked", run.Status.Phase)
	}

	postures["pool-a"] = extcap.Posture{State: extcap.StateUnknown, Reason: extcap.ReasonStale}
	if _, err := reconciler.Reconcile(ctx, admissionRequest("waiting")); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if err := client.Get(ctx, admissionKey("waiting"), &run); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status.Phase != courierv1alpha1.PhasePending {
		t.Fatalf("phase = %q, want Pending on a stale posture (fail closed)", run.Status.Phase)
	}

	delete(postures, "pool-a")
	if _, err := reconciler.Reconcile(ctx, admissionRequest("waiting")); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if err := client.Get(ctx, admissionKey("waiting"), &run); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status.Phase != courierv1alpha1.PhaseClaimed {
		t.Fatalf("phase = %q, want Claimed once the identity is unrestricted", run.Status.Phase)
	}
}

// TestCiparkCapacityAvailableHonorsExternalCapacity pins the repair
// reacquisition gate: a blocked posture withholds the repair slot and the
// recovery grants it.
func TestCiparkCapacityAvailableHonorsExternalCapacity(t *testing.T) {
	ctx := context.Background()
	lane := admissionLane("local", 1)
	lane.Spec.CapacityGroup = "pool-a"
	client := admissionClient(t, lane, admissionRun("parked", "local", courierv1alpha1.PhaseVerifying))
	var parked courierv1alpha1.CoderRun
	if err := client.Get(ctx, admissionKey("parked"), &parked); err != nil {
		t.Fatalf("get parked run: %v", err)
	}

	postures := map[string]extcap.Posture{"pool-a": {State: extcap.StateBlocked}}
	reconciler := &CoderRunReconciler{Client: client, ExternalCapacity: admissionPosturer{postures: postures}}
	available, err := reconciler.ciparkCapacityAvailable(ctx, &parked)
	if err != nil {
		t.Fatalf("ciparkCapacityAvailable() error = %v", err)
	}
	if available {
		t.Fatal("ciparkCapacityAvailable() = true, want false while external capacity is blocked")
	}

	postures["pool-a"] = extcap.Posture{State: extcap.StateAvailable}
	available, err = reconciler.ciparkCapacityAvailable(ctx, &parked)
	if err != nil {
		t.Fatalf("ciparkCapacityAvailable() error = %v", err)
	}
	if !available {
		t.Fatal("ciparkCapacityAvailable() = false, want true once external capacity recovers")
	}
}
