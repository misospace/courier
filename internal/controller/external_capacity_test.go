package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/extcap"
	"github.com/misospace/courier/internal/source"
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

// admittingPosturer is a reserverPosturer that also reports slot
// availability and admits atomically, so the admission-decision reserve
// is testable without a registry.
type admittingPosturer struct {
	reserverPosturer
	availabilities map[string]extcap.SlotAvailability
	admitBlocked   bool
}

func (p *admittingPosturer) SlotAvailability(capacityID string) (extcap.SlotAvailability, bool) {
	availability, ok := p.availabilities[capacityID]
	return availability, ok
}

func (p *admittingPosturer) AdmitSlot(capacityID, reservationID string) error {
	if p.admitBlocked {
		return extcap.ErrCapacityExhausted
	}
	return p.ReserveSlot(capacityID, reservationID)
}

func TestReserveSlotReservationAdmitsAtomically(t *testing.T) {
	lane := admissionLane("local", 2)
	lane.Spec.CapacityGroup = "pool-a"
	client := admissionClient(t, lane)
	reconciler := admissionReconciler(client)
	gate := &admittingPosturer{
		reserverPosturer: reserverPosturer{admissionPosturer: admissionPosturer{postures: map[string]extcap.Posture{"pool-a": {State: extcap.StateAvailable}}}},
		availabilities:   map[string]extcap.SlotAvailability{"pool-a": {State: extcap.StateAvailable, Reason: extcap.ReasonWithinCeiling}},
	}
	reconciler.ExternalCapacity = gate

	if err := reconciler.reserveSlotReservation(context.Background(), admissionRun("waiting", "local", courierv1alpha1.PhasePending), "pool-a"); err != nil {
		t.Fatalf("reserveSlotReservation() error = %v", err)
	}
	if !gate.reserved["pool-a/waiting"] {
		t.Fatal("admission did not record a reservation")
	}

	gate.admitBlocked = true
	if err := reconciler.reserveSlotReservation(context.Background(), admissionRun("other", "local", courierv1alpha1.PhasePending), "pool-a"); !errors.Is(err, errSlotAdmissionExhausted) {
		t.Fatalf("exhausted reserve error = %v, want errSlotAdmissionExhausted", err)
	}
	if gate.reserved["pool-a/other"] {
		t.Fatal("exhausted admission recorded a reservation, want none")
	}
}

func TestReconcileClaimedAdmissionCheckedRunningRestored(t *testing.T) {
	lane := admissionLane("local", 2)
	lane.Spec.CapacityGroup = "pool-a"
	client := admissionClient(t, lane)
	reconciler := admissionReconciler(client)
	gate := &admittingPosturer{
		reserverPosturer: reserverPosturer{admissionPosturer: admissionPosturer{postures: map[string]extcap.Posture{"pool-a": {State: extcap.StateAvailable}}}},
		availabilities:   map[string]extcap.SlotAvailability{"pool-a": {State: extcap.StateAvailable, Reason: extcap.ReasonWithinCeiling}},
		admitBlocked:     true,
	}
	reconciler.ExternalCapacity = gate

	// Claimed is pre-launch: a lost reservation re-admits only when a
	// start is available, so an exhausted ceiling records nothing.
	reconciler.reconcileSlotReservation(context.Background(), admissionRun("claimed", "local", courierv1alpha1.PhaseClaimed))
	if gate.reserved["pool-a/claimed"] {
		t.Fatal("exhausted Claimed reconcile recorded a reservation, want none")
	}
	// Running already launched: accounting is restored unconditionally.
	reconciler.reconcileSlotReservation(context.Background(), admissionRun("running", "local", courierv1alpha1.PhaseRunning))
	if !gate.reserved["pool-a/running"] {
		t.Fatal("Running reconcile did not restore the reservation, want reserved")
	}
}

func TestRejectClaimReleasesSlotReservation(t *testing.T) {
	lane := admissionLane("local", 2)
	lane.Spec.CapacityGroup = "pool-a"
	run := admissionRun("waiting", "local", courierv1alpha1.PhaseClaimed)
	client := admissionClient(t, lane, run)
	reconciler := admissionReconciler(client)
	gate := &reserverPosturer{admissionPosturer: admissionPosturer{postures: map[string]extcap.Posture{"pool-a": {State: extcap.StateAvailable}}}, reserved: map[string]bool{"pool-a/waiting": true}}
	reconciler.ExternalCapacity = gate

	// Retryable rollback: the cause is joined back to the caller, the
	// phase returns to Pending, and the slot is freed.
	adapter := &admissionSource{}
	if err := reconciler.rejectClaim(context.Background(), run, adapter, source.WorkItem{ID: "waiting"}, errors.New("launch failed")); err == nil {
		t.Fatal("retryable rejectClaim error = nil, want the cause joined")
	}
	if run.Status.Phase != courierv1alpha1.PhasePending {
		t.Fatalf("phase = %q, want Pending after retryable rejectClaim", run.Status.Phase)
	}
	if gate.reserved["pool-a/waiting"] {
		t.Fatal("retryable rejectClaim kept the slot reservation, want released")
	}

	// Stale-work delete: the reservation is freed before the run goes.
	gate.reserved["pool-a/waiting"] = true
	if err := reconciler.rejectClaim(context.Background(), admissionRun("waiting", "local", courierv1alpha1.PhaseClaimed), adapter, source.WorkItem{ID: "waiting"}, source.ErrStaleWork); err == nil {
		t.Fatal("stale rejectClaim error = nil, want the stale cause joined")
	}
	if gate.reserved["pool-a/waiting"] {
		t.Fatal("stale rejectClaim kept the slot reservation, want released")
	}
}
