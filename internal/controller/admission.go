package controller

import (
	"context"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/extcap"
)

// slotGate is the optional slot half of the admission seam: a gate that
// implements it also withholds admission while a slot-configured check's
// slot availability is not available, so the engine ceiling binds starts
// even when the percent posture passes. ok=false means the identity has no
// slot policy and the percent posture alone decides.
type slotGate interface {
	SlotAvailability(capacityID string) (extcap.SlotAvailability, bool)
}

// slotExcludingGate is the optional exclusion half of the slot seam: a
// gate that implements it can report availability as if one reservation
// did not exist, so a Claimed run's recheck does not treat its own
// reservation as competing demand.
type slotExcludingGate interface {
	SlotAvailabilityExcluding(capacityID, excludeReservationID string) (extcap.SlotAvailability, bool)
}

// externalCapacityBlocks reports whether observed external capacity withholds
// admission for a capacity identity. An identity with no configured check is
// unrestricted; a configured one passes only while available — blocked and
// unknown (never observed, failed, stale, invalid) both fail closed. A
// slot-configured check additionally passes only while its slot availability
// is available, so active and queued counts bind admission at the engine
// ceiling, not just the percent thresholds. excludeReservation names a
// reservation the check should ignore, for a Claimed run rechecking the
// gate while holding its own reservation.
func externalCapacityBlocks(gate extcap.CapacityPosturer, capacityID, excludeReservation string) (extcap.Posture, bool) {
	if gate == nil {
		return extcap.Posture{}, false
	}
	posture, configured := gate.Posture(capacityID)
	if !configured || posture.State != extcap.StateAvailable {
		if !configured {
			return posture, false
		}
		return posture, true
	}
	if sg, ok := gate.(slotGate); ok {
		var availability extcap.SlotAvailability
		var slotConfigured bool
		if eg, ok := gate.(slotExcludingGate); ok && excludeReservation != "" {
			availability, slotConfigured = eg.SlotAvailabilityExcluding(capacityID, excludeReservation)
		} else {
			availability, slotConfigured = sg.SlotAvailability(capacityID)
		}
		if slotConfigured && availability.State != extcap.StateAvailable {
			return extcap.Posture{State: extcap.StateBlocked, Reason: extcap.ReasonSlotUnavailable, RemainingPercent: posture.RemainingPercent, ObservedAt: posture.ObservedAt}, true
		}
	}
	return posture, false
}

// LaunchFunc starts the coordinator for an admitted CoderRun.
//
// Keeping launch behind a small function makes admission independently
// testable. The production launcher can be added without changing the
// capacity accounting: the run is Claimed before launch and returned to
// Pending when launch fails.
type LaunchFunc func(context.Context, *courierv1alpha1.CoderRun) error

// PhaseConsumesCapacity reports whether a run has been admitted to a lane.
// Claimed reserves capacity while the operator is launching the coordinator;
// Running continues to reserve it until the coordinator exits. Verifying has
// no coordinator execution capacity to reserve.
//
// It is exported so the end-to-end replay harness asserts the operator's own
// lane-reservation rule instead of mirroring it.
func PhaseConsumesCapacity(phase courierv1alpha1.Phase) bool {
	return phase == courierv1alpha1.PhaseClaimed || phase == courierv1alpha1.PhaseRunning
}

// admittedCount returns the number of capacity-consuming runs on lane.
// Terminal and otherwise non-admitted phases intentionally do not count.
func admittedCount(runs []courierv1alpha1.CoderRun, lane string) int {
	count := 0
	for i := range runs {
		if runs[i].Spec.Lane == lane && PhaseConsumesCapacity(runs[i].Status.Phase) {
			count++
		}
	}
	return count
}

// laneHasCapacity reports whether one more run can be admitted. A zero
// concurrency is treated as the API's default of one; malformed profiles
// should not strand all work indefinitely.
func laneHasCapacity(runs []courierv1alpha1.CoderRun, lane string, concurrency int) bool {
	if concurrency <= 0 {
		concurrency = 1
	}
	return admittedCount(runs, lane) < concurrency
}
