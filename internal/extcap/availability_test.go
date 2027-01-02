package extcap

import (
	"errors"
	"fmt"
	"math"
	"testing"
	"time"
)

var availabilityTestBase = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func TestUsableSlotsExactCeilingFloor(t *testing.T) {
	for _, tc := range []struct {
		capacity int
		ceiling  *float64
		want     int
	}{
		{10, percent(70), 7},
		{9, percent(70), 6},
		{10, percent(9.999999999), 0},
		{1, percent(99.9), 0},
		{100, percent(29), 29},
		{1000, percent(28.7), 287},
		{1000, percent(2.3), 23},
		{10, percent(100), 10},
		{0, nil, 0},
		{10, nil, 7},
		{10, percent(101), 0},
		{10, percent(0), 0},
		{-1, percent(70), 0},
		{10, percent(math.NaN()), 0},
		{10, percent(math.Inf(1)), 0},
		{10, percent(math.Inf(-1)), 0},
	} {
		if got := (SlotPolicy{EngineCapacity: tc.capacity, CeilingPercent: tc.ceiling}).UsableSlots(); got != tc.want {
			t.Fatalf("UsableSlots(%d, %v) = %d, want %d", tc.capacity, tc.ceiling, got, tc.want)
		}
	}
}

func TestSlotPolicyCalculate(t *testing.T) {
	policy := SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70), ReservedSlots: 1}
	t.Run("never-observed", func(t *testing.T) {
		got := policy.Calculate(SlotSample{}, 2, availabilityTestBase, time.Minute)
		if got.State != StateUnknown || got.Reason != ReasonNeverObserved || got.Available != 0 ||
			got.UsableSlots != 7 || got.ReservedSlots != 1 || got.SampleID != "" || !got.ObservedAt.IsZero() ||
			got.SampleAge != 0 || got.Active != 0 || got.Queued != 0 || got.OutstandingReservations != 2 {
			t.Fatalf("Calculate = %+v, want unknown/%s, no sample fields", got, ReasonNeverObserved)
		}
	})
	t.Run("invalid empty ID", func(t *testing.T) {
		got := policy.Calculate(SlotSample{ObservedAt: availabilityTestBase, Active: 1}, 1, availabilityTestBase, time.Minute)
		if got.State != StateUnknown || got.Reason != ReasonInvalid || got.Available != 0 || got.Active != 1 || got.OutstandingReservations != 1 {
			t.Fatalf("Calculate = %+v, want unknown/%s", got, ReasonInvalid)
		}
	})
	t.Run("invalid negative queued clamps and ages", func(t *testing.T) {
		got := policy.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Queued: -1}, 0, availabilityTestBase.Add(5*time.Second), time.Minute)
		if got.Reason != ReasonInvalid || got.Queued != 0 || got.SampleAge != 5*time.Second || got.SampleID != "s1" {
			t.Fatalf("Calculate = %+v, want invalid with clamped queued and age 5s", got)
		}
	})
	t.Run("invalid negative unseen clamps", func(t *testing.T) {
		got := policy.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase}, -1, availabilityTestBase, time.Minute)
		if got.Reason != ReasonInvalid || got.OutstandingReservations != 0 {
			t.Fatalf("Calculate = %+v, want invalid with clamped unseen", got)
		}
	})
	t.Run("no capacity", func(t *testing.T) {
		sample := SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 1}
		for _, p := range []SlotPolicy{{}, {EngineCapacity: 10, CeilingPercent: percent(101), ReservedSlots: 1}} {
			if got := p.Calculate(sample, 0, availabilityTestBase, time.Minute); got.State != StateUnknown || got.Reason != ReasonNoEngineCapacity || got.Available != 0 || got.UsableSlots != 0 {
				t.Fatalf("Calculate(%+v) = %+v, want unknown/%s", p, got, ReasonNoEngineCapacity)
			}
		}
	})
	t.Run("ceiling floors to zero is blocked, not unknown", func(t *testing.T) {
		p := SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(9.999999999)}
		if p.UsableSlots() != 0 {
			t.Fatalf("UsableSlots = %d, want 0", p.UsableSlots())
		}
		got := p.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase}, 0, availabilityTestBase, time.Minute)
		if got.State != StateBlocked || got.Reason != ReasonCeilingExhausted || got.Available != 0 || got.UsableSlots != 0 {
			t.Fatalf("Calculate = %+v, want blocked/%s 0", got, ReasonCeilingExhausted)
		}
		// A stale sample stays unknown even when the ceiling floors to
		// zero: freshness decides before the ceiling-exhausted block.
		got = p.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase}, 0, availabilityTestBase.Add(61*time.Second), time.Minute)
		if got.State != StateUnknown || got.Reason != ReasonStale {
			t.Fatalf("Calculate(stale) = %+v, want unknown/%s", got, ReasonStale)
		}
	})
	t.Run("stale", func(t *testing.T) {
		got := policy.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase}, 0, availabilityTestBase.Add(61*time.Second), 60*time.Second)
		if got.State != StateUnknown || got.Reason != ReasonStale || got.Available != 0 || got.SampleAge != 61*time.Second {
			t.Fatalf("Calculate = %+v, want unknown/%s at 61s", got, ReasonStale)
		}
	})
	t.Run("fresh at exactly maxAge", func(t *testing.T) {
		got := policy.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase}, 0, availabilityTestBase.Add(60*time.Second), 60*time.Second)
		if got.State != StateAvailable || got.Available != 6 || got.SampleAge != 60*time.Second {
			t.Fatalf("Calculate = %+v, want available 6 at exactly 60s", got)
		}
	})
	t.Run("fresh available", func(t *testing.T) {
		got := policy.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 3, Queued: 1}, 0, availabilityTestBase.Add(10*time.Second), time.Minute)
		if got.Available != 2 || got.State != StateAvailable || got.Reason != ReasonWithinCeiling || got.SampleAge != 10*time.Second || got.SampleID != "s1" {
			t.Fatalf("Calculate = %+v, want available 2 %s/%s", got, StateAvailable, ReasonWithinCeiling)
		}
	})
	t.Run("fresh exhausted clamps", func(t *testing.T) {
		got := policy.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 10}, 0, availabilityTestBase, time.Minute)
		if got.Available != 0 || got.State != StateBlocked || got.Reason != ReasonCeilingExhausted {
			t.Fatalf("Calculate = %+v, want blocked/%s 0", got, ReasonCeilingExhausted)
		}
	})
	t.Run("unseen deducted", func(t *testing.T) {
		p := SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70)}
		got := p.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase}, 2, availabilityTestBase, time.Minute)
		if got.Available != 5 || got.OutstandingReservations != 2 {
			t.Fatalf("Calculate = %+v, want available 5 with unseen 2", got)
		}
	})
	t.Run("aggregate deducts the larger of demand and unseen", func(t *testing.T) {
		p := SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70)}
		// One reserved run already visible in the totals: sum would
		// double-count it (7 - 1 - 1 = 5); the larger-of rule gives 6.
		got := p.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 1, Aggregate: true}, 1, availabilityTestBase, time.Minute)
		if got.Available != 6 {
			t.Fatalf("Calculate(aggregate visible) = %+v, want available 6", got)
		}
		// Three reservations, one visible: demand 1, unseen 3, larger
		// wins, so two starts remain.
		got = p.Calculate(SlotSample{ID: "s2", ObservedAt: availabilityTestBase, Active: 1, Aggregate: true}, 3, availabilityTestBase, time.Minute)
		if got.Available != 4 {
			t.Fatalf("Calculate(aggregate unseen) = %+v, want available 4", got)
		}
	})
	t.Run("aggregate rejects visible reservation IDs", func(t *testing.T) {
		p := SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70)}
		got := p.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 1, Aggregate: true, VisibleReservationIDs: []string{"r1"}}, 0, availabilityTestBase, time.Minute)
		if got.State != StateUnknown || got.Reason != ReasonInvalid {
			t.Fatalf("Calculate(aggregate with visible IDs) = %+v, want unknown/%s", got, ReasonInvalid)
		}
	})
	t.Run("future observation is invalid", func(t *testing.T) {
		got := policy.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase.Add(time.Minute)}, 0, availabilityTestBase, time.Minute)
		if got.State != StateUnknown || got.Reason != ReasonInvalid || got.Available != 0 || got.SampleAge != 0 {
			t.Fatalf("Calculate(future) = %+v, want unknown/%s age 0", got, ReasonInvalid)
		}
	})
	t.Run("extreme counts saturate instead of wrapping", func(t *testing.T) {
		p := SlotPolicy{EngineCapacity: math.MaxInt, CeilingPercent: percent(100)}
		got := p.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: math.MaxInt, Queued: math.MaxInt}, math.MaxInt, availabilityTestBase, time.Minute)
		if got.Available != 0 || got.State != StateBlocked || got.Reason != ReasonCeilingExhausted {
			t.Fatalf("Calculate(max counts) = %+v, want blocked/%s 0", got, ReasonCeilingExhausted)
		}
		p.ReservedSlots = math.MaxInt
		got = p.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase}, 0, availabilityTestBase, time.Minute)
		if got.Available != 0 || got.State != StateBlocked {
			t.Fatalf("Calculate(max reserved) = %+v, want blocked 0", got)
		}
	})
	t.Run("negative ReservedSlots clamps", func(t *testing.T) {
		p := SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70), ReservedSlots: -3}
		got := p.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase}, 0, availabilityTestBase, time.Minute)
		if got.Available != 7 || got.ReservedSlots != 0 {
			t.Fatalf("Calculate = %+v, want available 7 with reserved clamped to 0", got)
		}
	})
	t.Run("invalid duplicate visible IDs", func(t *testing.T) {
		got := policy.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 2, VisibleReservationIDs: []string{"r1", "r1"}}, 0, availabilityTestBase, time.Minute)
		if got.State != StateUnknown || got.Reason != ReasonInvalid || got.Available != 0 {
			t.Fatalf("Calculate = %+v, want unknown/%s", got, ReasonInvalid)
		}
	})
	t.Run("invalid visible exceeds occupied slots", func(t *testing.T) {
		got := policy.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, VisibleReservationIDs: []string{"r1"}}, 0, availabilityTestBase, time.Minute)
		if got.State != StateUnknown || got.Reason != ReasonInvalid || got.Available != 0 {
			t.Fatalf("Calculate = %+v, want unknown/%s", got, ReasonInvalid)
		}
	})
	t.Run("invalid visible exceeds active plus queued", func(t *testing.T) {
		got := policy.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 1, VisibleReservationIDs: []string{"r1", "r2"}}, 0, availabilityTestBase, time.Minute)
		if got.State != StateUnknown || got.Reason != ReasonInvalid || got.Available != 0 {
			t.Fatalf("Calculate = %+v, want unknown/%s", got, ReasonInvalid)
		}
	})
	t.Run("valid visible IDs fit occupied slots", func(t *testing.T) {
		got := policy.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 1, VisibleReservationIDs: []string{"r1"}}, 0, availabilityTestBase, time.Minute)
		if got.State != StateAvailable || got.Available != 5 {
			t.Fatalf("Calculate = %+v, want available 5", got)
		}
	})
}

func TestSlotTrackerReservationExactlyOnce(t *testing.T) {
	tracker := NewSlotTracker("pool", SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70), ReservedSlots: 1}, time.Minute)
	if err := tracker.Reserve("r1"); err != nil {
		t.Fatalf("Reserve(r1): %v", err)
	}
	if err := tracker.Reserve("r1"); !errors.Is(err, ErrDuplicateReservation) {
		t.Fatalf("duplicate Reserve error = %v, want ErrDuplicateReservation", err)
	}
	if err := tracker.Reserve(""); !errors.Is(err, ErrInvalidReservation) {
		t.Fatalf("empty Reserve error = %v, want ErrInvalidReservation", err)
	}
	if err := tracker.Release("unknown"); !errors.Is(err, ErrUnknownReservation) {
		t.Fatalf("Release unknown error = %v, want ErrUnknownReservation", err)
	}
	if got := tracker.Availability(availabilityTestBase); got.State != StateUnknown || got.Reason != ReasonNeverObserved || got.Available != 0 {
		t.Fatalf("no-sample Availability = %+v, want unknown/%s", got, ReasonNeverObserved)
	}
	if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase}); err != nil {
		t.Fatalf("Ingest(s1): %v", err)
	}
	if got := tracker.Availability(availabilityTestBase); got.Available != 5 || got.OutstandingReservations != 1 {
		t.Fatalf("unseen Availability = %+v, want available 5 unseen 1", got)
	}
	if err := tracker.Ingest(SlotSample{ID: "s2", ObservedAt: availabilityTestBase.Add(time.Second), Active: 1, VisibleReservationIDs: []string{"r1"}}); err != nil {
		t.Fatalf("Ingest(s2): %v", err)
	}
	if got := tracker.Availability(availabilityTestBase.Add(time.Second)); got.Available != 5 || got.OutstandingReservations != 0 {
		t.Fatalf("visible Availability = %+v, want available 5 unseen 0", got)
	}
	if err := tracker.Ingest(SlotSample{ID: "s3", ObservedAt: availabilityTestBase.Add(2 * time.Second)}); err != nil {
		t.Fatalf("Ingest(s3): %v", err)
	}
	if got := tracker.Availability(availabilityTestBase.Add(2 * time.Second)); got.Available != 5 || got.OutstandingReservations != 1 {
		t.Fatalf("unseen again Availability = %+v, want available 5 unseen 1", got)
	}
	if err := tracker.Release("r1"); err != nil {
		t.Fatalf("Release(r1): %v", err)
	}
	if got := tracker.Availability(availabilityTestBase.Add(2 * time.Second)); got.Available != 6 || got.OutstandingReservations != 0 {
		t.Fatalf("after release Availability = %+v, want available 6 unseen 0", got)
	}
}

func TestSlotTrackerAdmitIsAtomic(t *testing.T) {
	tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 1, CeilingPercent: percent(100)}, time.Minute,
		func() time.Time { return availabilityTestBase })
	if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase}); err != nil {
		t.Fatalf("Ingest(s1): %v", err)
	}
	if err := tracker.Admit("run-a"); err != nil {
		t.Fatalf("first Admit: %v", err)
	}
	if err := tracker.Admit("run-b"); !errors.Is(err, ErrCapacityExhausted) {
		t.Fatalf("second Admit error = %v, want ErrCapacityExhausted", err)
	}
	if err := tracker.Admit("run-a"); !errors.Is(err, ErrDuplicateReservation) {
		t.Fatalf("duplicate Admit error = %v, want ErrDuplicateReservation", err)
	}
	if err := tracker.Release("run-a"); err != nil {
		t.Fatalf("Release(run-a): %v", err)
	}
	if err := tracker.Admit("run-b"); err != nil {
		t.Fatalf("Admit after release: %v", err)
	}
}

func TestSlotTrackerAvailabilityExcludingVisibleReservation(t *testing.T) {
	tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 1, CeilingPercent: percent(100)}, time.Minute,
		func() time.Time { return availabilityTestBase })
	if err := tracker.Reserve("run-a"); err != nil {
		t.Fatalf("Reserve(run-a): %v", err)
	}
	if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 1, VisibleReservationIDs: []string{"run-a"}}); err != nil {
		t.Fatalf("Ingest(s1): %v", err)
	}
	if got := tracker.Availability(availabilityTestBase); got.Available != 0 {
		t.Fatalf("Availability = %+v, want exhausted by the visible reservation", got)
	}
	if got := tracker.AvailabilityExcluding(availabilityTestBase, "run-a"); got.Available != 1 {
		t.Fatalf("AvailabilityExcluding(run-a) = %+v, want 1: the run's own visible demand must not block its recheck", got)
	}
}

func TestSlotTrackerAvailabilityExcludingQueuedVisibleReservation(t *testing.T) {
	tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 1, CeilingPercent: percent(100)}, time.Minute,
		func() time.Time { return availabilityTestBase })
	if err := tracker.Reserve("run-a"); err != nil {
		t.Fatalf("Reserve(run-a): %v", err)
	}
	if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Queued: 1, VisibleReservationIDs: []string{"run-a"}}); err != nil {
		t.Fatalf("Ingest(s1): %v", err)
	}
	if got := tracker.Availability(availabilityTestBase); got.Available != 0 {
		t.Fatalf("Availability = %+v, want exhausted by the queued visible reservation", got)
	}
	if got := tracker.AvailabilityExcluding(availabilityTestBase, "run-a"); got.Available != 1 {
		t.Fatalf("AvailabilityExcluding(run-a) = %+v, want 1: a queued visible reservation must also be excluded", got)
	}
}

func TestSlotTrackerIngestRejection(t *testing.T) {
	seeded := func(t *testing.T) *SlotTracker {
		t.Helper()
		tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70), ReservedSlots: 1}, time.Minute, func() time.Time { return availabilityTestBase.Add(time.Hour) })
		if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 1}); err != nil {
			t.Fatalf("Ingest(s1): %v", err)
		}
		return tracker
	}
	preserving := []struct {
		name   string
		sample SlotSample
		want   error
	}{
		{"exact duplicate sample", SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 1}, ErrDuplicateSample},
		{"equal ObservedAt same content", SlotSample{ID: "s2", ObservedAt: availabilityTestBase, Active: 1}, ErrStaleSample},
		{"earlier ObservedAt", SlotSample{ID: "s3", ObservedAt: availabilityTestBase.Add(-time.Second)}, ErrStaleSample},
		{"earlier ObservedAt conflicting", SlotSample{ID: "s3", ObservedAt: availabilityTestBase.Add(-time.Second), Active: 9}, ErrStaleSample},
		{"invalid older sample", SlotSample{ID: "s5", ObservedAt: availabilityTestBase.Add(-time.Second), Active: -1}, ErrInvalidSample},
		{"zero ObservedAt", SlotSample{ID: "s5"}, ErrInvalidSample},
	}
	for _, tc := range preserving {
		t.Run("preserving/"+tc.name, func(t *testing.T) {
			tracker := seeded(t)
			if err := tracker.Ingest(tc.sample); !errors.Is(err, tc.want) {
				t.Fatalf("Ingest error = %v, want %v", err, tc.want)
			}
			if got := tracker.Availability(availabilityTestBase); got.Available != 5 || got.SampleID != "s1" {
				t.Fatalf("after rejection Availability = %+v, want s1 available 5", got)
			}
		})
	}
	invalidating := []struct {
		name   string
		sample SlotSample
	}{
		{"negative active", SlotSample{ID: "s4", ObservedAt: availabilityTestBase.Add(time.Second), Active: -1}},
		{"empty ID", SlotSample{ObservedAt: availabilityTestBase.Add(time.Second)}},
		{"duplicate visible IDs", SlotSample{ID: "s6", ObservedAt: availabilityTestBase.Add(time.Second), VisibleReservationIDs: []string{"r1", "r1"}}},
		{"negative queued", SlotSample{ID: "s8", ObservedAt: availabilityTestBase.Add(time.Second), Queued: -1}},
		{"visible exceeds occupied slots", SlotSample{ID: "s9", ObservedAt: availabilityTestBase.Add(time.Second), Active: 0, Queued: 0, VisibleReservationIDs: []string{"r1"}}},
		{"visible exceeds active+queued", SlotSample{ID: "s10", ObservedAt: availabilityTestBase.Add(time.Second), Active: 1, Queued: 0, VisibleReservationIDs: []string{"r1", "r2"}}},
		{"future sample", SlotSample{ID: "s11", ObservedAt: availabilityTestBase.Add(2 * time.Hour)}},
		{"future-dated reuse of retained ID", SlotSample{ID: "s1", ObservedAt: availabilityTestBase.Add(2 * time.Hour), Active: 1}},
	}
	for _, tc := range invalidating {
		t.Run("invalidating/"+tc.name, func(t *testing.T) {
			tracker := seeded(t)
			if err := tracker.Ingest(tc.sample); !errors.Is(err, ErrInvalidSample) {
				t.Fatalf("Ingest error = %v, want ErrInvalidSample", err)
			}
			if got := tracker.Availability(availabilityTestBase); got.State != StateUnknown || got.Available != 0 || got.SampleID != "" {
				t.Fatalf("after invalid sample Availability = %+v, want unknown with no sample", got)
			}
			if err := tracker.Ingest(SlotSample{ID: "recovery", ObservedAt: availabilityTestBase.Add(2 * time.Second), Active: 1, VisibleReservationIDs: []string{"ghost"}}); err != nil {
				t.Fatalf("recovery Ingest: %v", err)
			}
			if got := tracker.Availability(availabilityTestBase.Add(2 * time.Second)); got.Available != 5 || got.SampleID != "recovery" {
				t.Fatalf("after recovery Availability = %+v, want recovery available 5", got)
			}
		})
	}
}

func TestSlotTrackerConflictingDuplicateInvalidates(t *testing.T) {
	seeded := func(t *testing.T, visible []string) *SlotTracker {
		t.Helper()
		tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70), ReservedSlots: 1}, time.Minute, func() time.Time { return availabilityTestBase.Add(time.Hour) })
		if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 1, VisibleReservationIDs: visible}); err != nil {
			t.Fatalf("Ingest(s1): %v", err)
		}
		return tracker
	}
	for _, tc := range []struct {
		name     string
		visible  []string
		conflict SlotSample
	}{
		{"different occupancy", nil, SlotSample{ID: "s1", ObservedAt: availabilityTestBase.Add(time.Second), Active: 9}},
		{"queued-only difference", nil, SlotSample{ID: "s1", ObservedAt: availabilityTestBase.Add(time.Second), Active: 1, Queued: 1}},
		{"different visibility", []string{"r1"}, SlotSample{ID: "s1", ObservedAt: availabilityTestBase.Add(time.Second), Active: 1, VisibleReservationIDs: []string{"r2"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracker := seeded(t, tc.visible)
			if err := tracker.Ingest(tc.conflict); !errors.Is(err, ErrDuplicateSample) {
				t.Fatalf("conflicting duplicate Ingest error = %v, want ErrDuplicateSample", err)
			}
			if got := tracker.Availability(availabilityTestBase); got.State != StateUnknown || got.Available != 0 || got.SampleID != "" {
				t.Fatalf("after conflicting duplicate Availability = %+v, want unknown with no sample", got)
			}
			if err := tracker.Ingest(SlotSample{ID: "between", ObservedAt: availabilityTestBase.Add(500 * time.Millisecond)}); !errors.Is(err, ErrStaleSample) {
				t.Fatalf("superseded Ingest error = %v, want ErrStaleSample", err)
			}
			if err := tracker.Ingest(SlotSample{ID: "recovery", ObservedAt: availabilityTestBase.Add(2 * time.Second), Active: 1}); err != nil {
				t.Fatalf("recovery Ingest: %v", err)
			}
			if got := tracker.Availability(availabilityTestBase.Add(2 * time.Second)); got.Available != 5 || got.SampleID != "recovery" {
				t.Fatalf("after recovery Availability = %+v, want recovery available 5", got)
			}
		})
	}
}

func TestSlotTrackerSameContentDuplicateInvalidates(t *testing.T) {
	tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70), ReservedSlots: 1}, time.Minute, func() time.Time { return availabilityTestBase.Add(time.Hour) })
	if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 1}); err != nil {
		t.Fatalf("Ingest(s1): %v", err)
	}
	// A newer observation reusing the retained sample's ID violates ID
	// uniqueness even when its content agrees: the replay is ambiguous,
	// so the retained view is dropped and the watermark advances.
	if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase.Add(time.Second), Active: 1}); !errors.Is(err, ErrDuplicateSample) {
		t.Fatalf("same-content duplicate Ingest error = %v, want ErrDuplicateSample", err)
	}
	if got := tracker.Availability(availabilityTestBase); got.State != StateUnknown || got.Available != 0 || got.SampleID != "" {
		t.Fatalf("after duplicate Availability = %+v, want unknown with no sample", got)
	}
	// The watermark advanced to the duplicate, so a sample timestamped
	// between the retained sample and the duplicate stays rejected.
	if err := tracker.Ingest(SlotSample{ID: "between", ObservedAt: availabilityTestBase.Add(500 * time.Millisecond), Active: 1}); !errors.Is(err, ErrStaleSample) {
		t.Fatalf("between Ingest error = %v, want ErrStaleSample", err)
	}
	if err := tracker.Ingest(SlotSample{ID: "recovery", ObservedAt: availabilityTestBase.Add(2 * time.Second), Active: 1}); err != nil {
		t.Fatalf("recovery Ingest: %v", err)
	}
	if got := tracker.Availability(availabilityTestBase.Add(2 * time.Second)); got.SampleID != "recovery" || got.State != StateAvailable {
		t.Fatalf("after recovery Availability = %+v, want recovery available", got)
	}
}

func TestSlotTrackerEqualTimeConflictInvalidates(t *testing.T) {
	seeded := func(t *testing.T, visible []string) *SlotTracker {
		t.Helper()
		tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70), ReservedSlots: 1}, time.Minute, func() time.Time { return availabilityTestBase.Add(time.Hour) })
		if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 1, VisibleReservationIDs: visible}); err != nil {
			t.Fatalf("Ingest(s1): %v", err)
		}
		return tracker
	}
	for _, tc := range []struct {
		name     string
		visible  []string
		conflict SlotSample
		want     error
	}{
		{"different occupancy", nil, SlotSample{ID: "s2", ObservedAt: availabilityTestBase, Active: 9}, ErrStaleSample},
		{"queued-only difference", nil, SlotSample{ID: "s2", ObservedAt: availabilityTestBase, Active: 1, Queued: 1}, ErrStaleSample},
		{"different visibility", []string{"r1"}, SlotSample{ID: "s2", ObservedAt: availabilityTestBase, Active: 1, VisibleReservationIDs: []string{"r2"}}, ErrStaleSample},
		{"same ID different occupancy", nil, SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 9}, ErrDuplicateSample},
		{"same ID different visibility", []string{"r1"}, SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 1, VisibleReservationIDs: []string{"r2"}}, ErrDuplicateSample},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracker := seeded(t, tc.visible)
			if err := tracker.Ingest(tc.conflict); !errors.Is(err, tc.want) {
				t.Fatalf("conflicting equal-time Ingest error = %v, want %v", err, tc.want)
			}
			if got := tracker.Availability(availabilityTestBase); got.State != StateUnknown || got.Available != 0 || got.SampleID != "" {
				t.Fatalf("after equal-time conflict Availability = %+v, want unknown with no sample", got)
			}
			// The watermark stayed at the shared timestamp, so a replay of
			// the conflicting observation keeps its error and a sample
			// strictly newer recovers.
			if err := tracker.Ingest(tc.conflict); !errors.Is(err, tc.want) {
				t.Fatalf("replay error = %v, want %v", err, tc.want)
			}
			if err := tracker.Ingest(SlotSample{ID: "recovery", ObservedAt: availabilityTestBase.Add(time.Second), Active: 1}); err != nil {
				t.Fatalf("recovery Ingest: %v", err)
			}
			if got := tracker.Availability(availabilityTestBase.Add(time.Second)); got.SampleID != "recovery" || got.State != StateAvailable {
				t.Fatalf("after recovery Availability = %+v, want recovery available", got)
			}
		})
	}
}

func TestRegistrySlotAvailability(t *testing.T) {
	clock := newFakeClock()
	cfg := testCheck("pool")
	cfg.EngineCapacity = 10
	cfg.EngineCeilingPercent = percent(70)
	cfg.ReservedSlots = 1
	r, err := New([]CheckConfig{cfg}, testOptions(clock, map[string]*fakeProvider{"pool": {}}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := r.ReserveSlot("pool", "r1"); err != nil {
		t.Fatalf("ReserveSlot: %v", err)
	}
	if err := r.IngestSlotSample("pool", SlotSample{ID: "s1", ObservedAt: clock.Now()}); err != nil {
		t.Fatalf("IngestSlotSample: %v", err)
	}
	got, ok := r.Availability("pool")
	if !ok || got.Available != 5 || got.CapacityID != "pool" {
		t.Fatalf("Availability = %+v ok=%v, want available 5 for pool", got, ok)
	}
	if snaps := r.Snapshots(); len(snaps) != 1 || snaps[0].Availability.CapacityID != "pool" || snaps[0].Availability.Available != 5 {
		t.Fatalf("Snapshots availability = %+v, want pool available 5", snaps)
	}
	clock.Advance(121 * time.Second)
	if got, _ := r.Availability("pool"); got.State != StateUnknown || got.Reason != ReasonStale || got.Available != 0 {
		t.Fatalf("stale Availability = %+v, want unknown/%s", got, ReasonStale)
	}
	if _, ok := r.Availability("other"); ok {
		t.Fatal("Availability(other) ok = true, want false")
	}
	if err := r.IngestSlotSample("other", SlotSample{ID: "s1", ObservedAt: clock.Now()}); err == nil {
		t.Fatal("IngestSlotSample(other) error = nil, want unknown capacityID")
	}
	if err := r.ReserveSlot("other", "r1"); err == nil {
		t.Fatal("ReserveSlot(other) error = nil, want unknown capacityID")
	}
	r2, _, _ := newTestRegistry(t, "pool")
	if err := r2.IngestSlotSample("pool", SlotSample{ID: "s1", ObservedAt: clock.Now()}); !errors.Is(err, ErrNoEngineCapacity) {
		t.Fatalf("no-capacity IngestSlotSample error = %v, want ErrNoEngineCapacity", err)
	}
	if err := r2.ReserveSlot("pool", "r1"); !errors.Is(err, ErrNoEngineCapacity) {
		t.Fatalf("no-capacity ReserveSlot error = %v, want ErrNoEngineCapacity", err)
	}
	if err := r.ReleaseSlot("pool", "r1"); err != nil {
		t.Fatalf("ReleaseSlot: %v", err)
	}
	if err := r.ReleaseSlot("pool", "r1"); !errors.Is(err, ErrUnknownReservation) {
		t.Fatalf("double ReleaseSlot error = %v, want ErrUnknownReservation", err)
	}
	if got, ok := r2.Availability("pool"); !ok || got.State != StateUnknown || got.Available != 0 {
		t.Fatalf("no-capacity Availability = %+v ok=%v, want ok unknown available 0", got, ok)
	}
}

func TestSlotTrackerInvalidSampleAdvancesHighWater(t *testing.T) {
	tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70), ReservedSlots: 1}, time.Minute, func() time.Time { return availabilityTestBase.Add(time.Hour) })
	if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase.Add(10 * time.Second), Active: 1}); err != nil {
		t.Fatalf("Ingest(s1): %v", err)
	}
	if err := tracker.Ingest(SlotSample{ID: "bad", ObservedAt: availabilityTestBase.Add(20 * time.Second), Active: -1}); !errors.Is(err, ErrInvalidSample) {
		t.Fatalf("invalid Ingest error = %v, want ErrInvalidSample", err)
	}
	if got := tracker.Availability(availabilityTestBase.Add(time.Hour)); got.State != StateUnknown || got.Available != 0 {
		t.Fatalf("after invalid sample Availability = %+v, want unknown 0", got)
	}
	if err := tracker.Ingest(SlotSample{ID: "older", ObservedAt: availabilityTestBase.Add(5 * time.Second)}); !errors.Is(err, ErrStaleSample) {
		t.Fatalf("older Ingest error = %v, want ErrStaleSample", err)
	}
	if err := tracker.Ingest(SlotSample{ID: "superseded", ObservedAt: availabilityTestBase.Add(11 * time.Second)}); !errors.Is(err, ErrStaleSample) {
		t.Fatalf("superseded Ingest error = %v, want ErrStaleSample", err)
	}
	if err := tracker.Ingest(SlotSample{ID: "recovery", ObservedAt: availabilityTestBase.Add(21 * time.Second)}); err != nil {
		t.Fatalf("recovery Ingest: %v", err)
	}
	if got := tracker.Availability(availabilityTestBase.Add(21 * time.Second)); got.SampleID != "recovery" || got.State != StateAvailable {
		t.Fatalf("after recovery Availability = %+v, want recovery available", got)
	}
}

func TestSlotTrackerFirstInvalidSampleAdvancesHighWater(t *testing.T) {
	tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70), ReservedSlots: 1}, time.Minute, func() time.Time { return availabilityTestBase.Add(time.Hour) })
	// The first observation is invalid but not future-dated, so it still
	// orders later samples: the view stays unknown until an observation
	// newer than the invalid one arrives.
	if err := tracker.Ingest(SlotSample{ID: "bad", ObservedAt: availabilityTestBase.Add(20 * time.Second), Active: -1}); !errors.Is(err, ErrInvalidSample) {
		t.Fatalf("invalid Ingest error = %v, want ErrInvalidSample", err)
	}
	if got := tracker.Availability(availabilityTestBase.Add(time.Hour)); got.State != StateUnknown || got.Available != 0 {
		t.Fatalf("after invalid sample Availability = %+v, want unknown 0", got)
	}
	if err := tracker.Ingest(SlotSample{ID: "superseded", ObservedAt: availabilityTestBase.Add(11 * time.Second)}); !errors.Is(err, ErrStaleSample) {
		t.Fatalf("superseded Ingest error = %v, want ErrStaleSample", err)
	}
	if err := tracker.Ingest(SlotSample{ID: "recovery", ObservedAt: availabilityTestBase.Add(21 * time.Second)}); err != nil {
		t.Fatalf("recovery Ingest: %v", err)
	}
	if got := tracker.Availability(availabilityTestBase.Add(21 * time.Second)); got.SampleID != "recovery" || got.State != StateAvailable {
		t.Fatalf("after recovery Availability = %+v, want recovery available", got)
	}
}

func TestSlotTrackerFirstFutureInvalidSamplePreservesRecovery(t *testing.T) {
	tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70), ReservedSlots: 1}, time.Minute, func() time.Time { return availabilityTestBase.Add(time.Hour) })
	// A future-dated invalid first observation cannot order present
	// samples, so the watermark stays zero and normal samples recover.
	if err := tracker.Ingest(SlotSample{ID: "bad", ObservedAt: availabilityTestBase.Add(2 * time.Hour), Active: -1}); !errors.Is(err, ErrInvalidSample) {
		t.Fatalf("future invalid Ingest error = %v, want ErrInvalidSample", err)
	}
	if got := tracker.Availability(availabilityTestBase.Add(time.Hour)); got.State != StateUnknown || got.Available != 0 {
		t.Fatalf("after future invalid sample Availability = %+v, want unknown 0", got)
	}
	if err := tracker.Ingest(SlotSample{ID: "recovery", ObservedAt: availabilityTestBase.Add(11 * time.Second)}); err != nil {
		t.Fatalf("recovery Ingest: %v", err)
	}
	if got := tracker.Availability(availabilityTestBase.Add(11 * time.Second)); got.SampleID != "recovery" || got.State != StateAvailable {
		t.Fatalf("after recovery Availability = %+v, want recovery available", got)
	}
}

func TestSlotTrackerFutureInvalidSamplePreservesOrdering(t *testing.T) {
	tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70), ReservedSlots: 1}, time.Minute, func() time.Time { return availabilityTestBase.Add(time.Hour) })
	if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase.Add(10 * time.Second), Active: 1}); err != nil {
		t.Fatalf("Ingest(s1): %v", err)
	}
	if err := tracker.Ingest(SlotSample{ID: "s2", ObservedAt: availabilityTestBase.Add(20 * time.Second)}); err != nil {
		t.Fatalf("Ingest(s2): %v", err)
	}
	// A future-dated invalid observation drops the view but must not
	// advance the watermark into the future.
	if err := tracker.Ingest(SlotSample{ID: "bad", ObservedAt: availabilityTestBase.Add(2 * time.Hour), Active: -1}); !errors.Is(err, ErrInvalidSample) {
		t.Fatalf("future invalid Ingest error = %v, want ErrInvalidSample", err)
	}
	if got := tracker.Availability(availabilityTestBase.Add(time.Hour)); got.State != StateUnknown || got.Available != 0 {
		t.Fatalf("after future invalid sample Availability = %+v, want unknown 0", got)
	}
	// The watermark stayed at s2, so a replay of the superseded s1 is
	// still rejected as a duplicate rather than re-accepted after a reset.
	if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase.Add(10 * time.Second)}); !errors.Is(err, ErrDuplicateSample) {
		t.Fatalf("replay of superseded s1 error = %v, want ErrDuplicateSample", err)
	}
	if err := tracker.Ingest(SlotSample{ID: "recovery", ObservedAt: availabilityTestBase.Add(30 * time.Second)}); err != nil {
		t.Fatalf("recovery Ingest: %v", err)
	}
}

func TestSlotTrackerClockSkewResetStaysClosed(t *testing.T) {
	now := availabilityTestBase.Add(time.Hour)
	tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70), ReservedSlots: 1}, time.Minute, func() time.Time { return now })
	if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase.Add(50 * time.Minute), Active: 1}); err != nil {
		t.Fatalf("Ingest(s1): %v", err)
	}
	if err := tracker.Ingest(SlotSample{ID: "s2", ObservedAt: availabilityTestBase.Add(55 * time.Minute)}); err != nil {
		t.Fatalf("Ingest(s2): %v", err)
	}
	// The clock regresses behind the watermark; the next ingest floors it
	// at now instead of zeroing it.
	now = availabilityTestBase.Add(50 * time.Minute)
	if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase.Add(50 * time.Minute)}); !errors.Is(err, ErrDuplicateSample) {
		t.Fatalf("replay after skew error = %v, want ErrDuplicateSample", err)
	}
	if got := tracker.Availability(now); got.State != StateUnknown || got.Available != 0 {
		t.Fatalf("after skew Availability = %+v, want unknown 0", got)
	}
	now = availabilityTestBase.Add(56 * time.Minute)
	if err := tracker.Ingest(SlotSample{ID: "recovery", ObservedAt: now}); err != nil {
		t.Fatalf("recovery Ingest: %v", err)
	}
	if got := tracker.Availability(now); got.SampleID != "recovery" || got.State != StateAvailable {
		t.Fatalf("after recovery Availability = %+v, want recovery available", got)
	}
}

func TestSlotTrackerSeenSampleIDsRetained(t *testing.T) {
	seed := func(t *testing.T) *SlotTracker {
		t.Helper()
		tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70)}, time.Minute, func() time.Time { return availabilityTestBase.Add(time.Hour) })
		for i := 0; i < 100; i++ {
			sample := SlotSample{ID: fmt.Sprintf("s%d", i), ObservedAt: availabilityTestBase.Add(time.Duration(i) * time.Second), Active: 1}
			if err := tracker.Ingest(sample); err != nil {
				t.Fatalf("Ingest(%s): %v", sample.ID, err)
			}
		}
		if len(tracker.seenSampleIDs) != 100 {
			t.Fatalf("seenSampleIDs holds %d IDs, want 100", len(tracker.seenSampleIDs))
		}
		return tracker
	}
	for _, tc := range []struct {
		name  string
		id    string
		at    time.Duration
		activ int
	}{
		{"superseded s0 conflicting", "s0", 100 * time.Second, 9},
		{"superseded s0 same content", "s0", 100 * time.Second, 1},
		{"superseded s50 conflicting", "s50", 100 * time.Second, 9},
		{"superseded s50 same content", "s50", 100 * time.Second, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracker := seed(t)
			if err := tracker.Ingest(SlotSample{ID: tc.id, ObservedAt: availabilityTestBase.Add(tc.at), Active: tc.activ}); !errors.Is(err, ErrDuplicateSample) {
				t.Fatalf("reuse of %s error = %v, want ErrDuplicateSample", tc.id, err)
			}
			if got := tracker.Availability(availabilityTestBase.Add(tc.at)); got.State != StateUnknown || got.Available != 0 || got.SampleID != "" {
				t.Fatalf("after reuse Availability = %+v, want unknown with no sample", got)
			}
			if err := tracker.Ingest(SlotSample{ID: "between", ObservedAt: availabilityTestBase.Add(99*time.Second + 500*time.Millisecond)}); !errors.Is(err, ErrStaleSample) {
				t.Fatalf("between Ingest error = %v, want ErrStaleSample", err)
			}
			if err := tracker.Ingest(SlotSample{ID: "recovery", ObservedAt: availabilityTestBase.Add(101 * time.Second), Active: 1}); err != nil {
				t.Fatalf("recovery Ingest: %v", err)
			}
			if got := tracker.Availability(availabilityTestBase.Add(101 * time.Second)); got.SampleID != "recovery" || got.State != StateAvailable || got.Available != 6 {
				t.Fatalf("after recovery Availability = %+v, want recovery available 6", got)
			}
		})
	}
	t.Run("current sample duplicate", func(t *testing.T) {
		tracker := seed(t)
		if err := tracker.Ingest(SlotSample{ID: "s99", ObservedAt: availabilityTestBase.Add(99 * time.Second), Active: 1}); !errors.Is(err, ErrDuplicateSample) {
			t.Fatalf("replay of current sample error = %v, want ErrDuplicateSample", err)
		}
		if got := tracker.Availability(availabilityTestBase.Add(99 * time.Second)); got.SampleID != "s99" || got.Available != 6 {
			t.Fatalf("after replay Availability = %+v, want s99 available 6", got)
		}
	})
	t.Run("superseded at original timestamp preserves retained", func(t *testing.T) {
		tracker := seed(t)
		if err := tracker.Ingest(SlotSample{ID: "s0", ObservedAt: availabilityTestBase, Active: 1}); !errors.Is(err, ErrDuplicateSample) {
			t.Fatalf("replay of superseded sample error = %v, want ErrDuplicateSample", err)
		}
		if got := tracker.Availability(availabilityTestBase.Add(99 * time.Second)); got.SampleID != "s99" || got.Available != 6 {
			t.Fatalf("after replay Availability = %+v, want s99 available 6", got)
		}
		if err := tracker.Ingest(SlotSample{ID: "recovery", ObservedAt: availabilityTestBase.Add(100 * time.Second), Active: 1}); err != nil {
			t.Fatalf("recovery Ingest: %v", err)
		}
	})
	t.Run("superseded equal-time conflict drops retained", func(t *testing.T) {
		tracker := seed(t)
		if err := tracker.Ingest(SlotSample{ID: "s0", ObservedAt: availabilityTestBase.Add(99 * time.Second), Active: 9}); !errors.Is(err, ErrDuplicateSample) {
			t.Fatalf("equal-time reuse error = %v, want ErrDuplicateSample", err)
		}
		if got := tracker.Availability(availabilityTestBase.Add(99 * time.Second)); got.State != StateUnknown || got.Available != 0 || got.SampleID != "" {
			t.Fatalf("after equal-time reuse Availability = %+v, want unknown with no sample", got)
		}
		if err := tracker.Ingest(SlotSample{ID: "recovery", ObservedAt: availabilityTestBase.Add(100 * time.Second), Active: 1}); err != nil {
			t.Fatalf("recovery Ingest: %v", err)
		}
	})
	t.Run("newer reuse with no retained sample", func(t *testing.T) {
		tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70)}, time.Minute, func() time.Time { return availabilityTestBase.Add(time.Hour) })
		if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 1}); err != nil {
			t.Fatalf("Ingest(s1): %v", err)
		}
		if err := tracker.Ingest(SlotSample{ID: "bad", ObservedAt: availabilityTestBase.Add(time.Second), Active: -1}); !errors.Is(err, ErrInvalidSample) {
			t.Fatalf("invalid Ingest error = %v, want ErrInvalidSample", err)
		}
		if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase.Add(2 * time.Second), Active: 1}); !errors.Is(err, ErrDuplicateSample) {
			t.Fatalf("reuse after invalidation error = %v, want ErrDuplicateSample", err)
		}
		if got := tracker.Availability(availabilityTestBase.Add(2 * time.Second)); got.State != StateUnknown || got.Available != 0 {
			t.Fatalf("after reuse Availability = %+v, want unknown 0", got)
		}
		if err := tracker.Ingest(SlotSample{ID: "recovery", ObservedAt: availabilityTestBase.Add(3 * time.Second), Active: 1}); err != nil {
			t.Fatalf("recovery Ingest: %v", err)
		}
	})
}

func TestSlotTrackerVisibleReservationMustFitOccupiedSlots(t *testing.T) {
	tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70)}, time.Minute, func() time.Time { return availabilityTestBase.Add(time.Hour) })
	if err := tracker.Reserve("r1"); err != nil {
		t.Fatalf("Reserve(r1): %v", err)
	}
	if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, VisibleReservationIDs: []string{"r1"}}); !errors.Is(err, ErrInvalidSample) {
		t.Fatalf("Ingest visible with no occupancy error = %v, want ErrInvalidSample", err)
	}
	// The invalid first observation advanced the watermark to its own
	// timestamp, so the valid sample must be newer than that observation.
	if err := tracker.Ingest(SlotSample{ID: "s2", ObservedAt: availabilityTestBase.Add(time.Second), Queued: 1, VisibleReservationIDs: []string{"r1"}}); err != nil {
		t.Fatalf("Ingest visible in queued: %v", err)
	}
	if got := tracker.Availability(availabilityTestBase.Add(time.Second)); got.Available != 6 || got.OutstandingReservations != 0 {
		t.Fatalf("Availability = %+v, want available 6 unseen 0", got)
	}
}

func TestRegistryFutureSlotSampleRejected(t *testing.T) {
	clock := newFakeClock()
	cfg := testCheck("pool")
	cfg.EngineCapacity = 10
	cfg.EngineCeilingPercent = percent(70)
	r, err := New([]CheckConfig{cfg}, testOptions(clock, map[string]*fakeProvider{"pool": {}}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := r.IngestSlotSample("pool", SlotSample{ID: "future", ObservedAt: clock.Now().Add(time.Minute)}); !errors.Is(err, ErrInvalidSample) {
		t.Fatalf("future IngestSlotSample error = %v, want ErrInvalidSample", err)
	}
	if got, ok := r.Availability("pool"); !ok || got.State != StateUnknown || got.Available != 0 {
		t.Fatalf("after future sample Availability = %+v ok=%v, want unknown 0", got, ok)
	}
	if err := r.IngestSlotSample("pool", SlotSample{ID: "now", ObservedAt: clock.Now()}); err != nil {
		t.Fatalf("recovery IngestSlotSample: %v", err)
	}
	if got, _ := r.Availability("pool"); got.State != StateAvailable || got.Available != 7 {
		t.Fatalf("after recovery Availability = %+v, want available 7", got)
	}
}

func TestSlotTrackerInvalidEqualTimeInvalidates(t *testing.T) {
	seeded := func(t *testing.T) *SlotTracker {
		t.Helper()
		tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70), ReservedSlots: 1}, time.Minute, func() time.Time { return availabilityTestBase.Add(time.Hour) })
		if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 1}); err != nil {
			t.Fatalf("Ingest(s1): %v", err)
		}
		return tracker
	}
	for _, tc := range []struct {
		name   string
		sample SlotSample
	}{
		{"negative active", SlotSample{ID: "s2", ObservedAt: availabilityTestBase, Active: -1}},
		{"duplicate visible IDs", SlotSample{ID: "s2", ObservedAt: availabilityTestBase, Active: 1, VisibleReservationIDs: []string{"r1", "r1"}}},
		{"same ID invalid", SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: -1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracker := seeded(t)
			if err := tracker.Ingest(tc.sample); !errors.Is(err, ErrInvalidSample) {
				t.Fatalf("invalid equal-time Ingest error = %v, want ErrInvalidSample", err)
			}
			// The equally timed invalid observation makes the retained
			// view ambiguous, so the view must go unknown.
			if got := tracker.Availability(availabilityTestBase); got.State != StateUnknown || got.Available != 0 || got.SampleID != "" {
				t.Fatalf("after invalid equal-time Availability = %+v, want unknown with no sample", got)
			}
			// The watermark stayed at the shared timestamp, so a replay
			// keeps its error and a strictly newer sample recovers.
			if err := tracker.Ingest(tc.sample); !errors.Is(err, ErrInvalidSample) {
				t.Fatalf("replay error = %v, want ErrInvalidSample", err)
			}
			if err := tracker.Ingest(SlotSample{ID: "recovery", ObservedAt: availabilityTestBase.Add(time.Second), Active: 1}); err != nil {
				t.Fatalf("recovery Ingest: %v", err)
			}
			if got := tracker.Availability(availabilityTestBase.Add(time.Second)); got.SampleID != "recovery" || got.State != StateAvailable {
				t.Fatalf("after recovery Availability = %+v, want recovery available", got)
			}
		})
	}
	// A strictly older invalid observation stays stale and leaves the
	// retained view in place.
	tracker := seeded(t)
	if err := tracker.Ingest(SlotSample{ID: "s3", ObservedAt: availabilityTestBase.Add(-time.Second), Active: -1}); !errors.Is(err, ErrInvalidSample) {
		t.Fatalf("invalid older Ingest error = %v, want ErrInvalidSample", err)
	}
	if got := tracker.Availability(availabilityTestBase); got.Available != 5 || got.SampleID != "s1" {
		t.Fatalf("after invalid older Availability = %+v, want s1 available 5", got)
	}
}

func TestSlotTrackerZeroUsableCeilingIngests(t *testing.T) {
	// Capacity 1 at the default 70% ceiling floors to zero usable slots.
	// The policy is valid, so the lifecycle calls must accept it and
	// availability reports the ceiling-exhausted block with the sample's
	// inputs instead of a never-observed view.
	tracker := NewSlotTrackerWithClock("pool", SlotPolicy{EngineCapacity: 1}, time.Minute, func() time.Time { return availabilityTestBase.Add(time.Hour) })
	if tracker.policy.UsableSlots() != 0 {
		t.Fatalf("UsableSlots = %d, want 0", tracker.policy.UsableSlots())
	}
	if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 1}); err != nil {
		t.Fatalf("Ingest(s1): %v, want nil for a valid zero-usable policy", err)
	}
	if got := tracker.Availability(availabilityTestBase); got.State != StateBlocked || got.Reason != ReasonCeilingExhausted || got.Available != 0 || got.UsableSlots != 0 || got.SampleID != "s1" || got.Active != 1 {
		t.Fatalf("Availability = %+v, want blocked/%s with s1 inputs", got, ReasonCeilingExhausted)
	}
	if err := tracker.Reserve("r1"); err != nil {
		t.Fatalf("Reserve(r1): %v, want nil for a valid zero-usable policy", err)
	}
	if got := tracker.Availability(availabilityTestBase); got.OutstandingReservations != 1 {
		t.Fatalf("Availability = %+v, want outstanding 1", got)
	}
	if err := tracker.Release("r1"); err != nil {
		t.Fatalf("Release(r1): %v", err)
	}
	// A stale sample is unknown even when the ceiling floors to zero:
	// freshness decides before the ceiling-exhausted block.
	if got := tracker.Availability(availabilityTestBase.Add(2 * time.Hour)); got.State != StateUnknown || got.Reason != ReasonStale {
		t.Fatalf("stale Availability = %+v, want unknown/%s", got, ReasonStale)
	}
	// An absent or invalid policy still refuses the lifecycle calls.
	for _, p := range []SlotPolicy{{}, {EngineCapacity: 10, CeilingPercent: percent(101)}} {
		tracker := NewSlotTrackerWithClock("pool", p, time.Minute, func() time.Time { return availabilityTestBase.Add(time.Hour) })
		if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase}); !errors.Is(err, ErrNoEngineCapacity) {
			t.Fatalf("Ingest(%+v) error = %v, want ErrNoEngineCapacity", p, err)
		}
		if err := tracker.Reserve("r1"); !errors.Is(err, ErrNoEngineCapacity) {
			t.Fatalf("Reserve(%+v) error = %v, want ErrNoEngineCapacity", p, err)
		}
		if err := tracker.Release("r1"); !errors.Is(err, ErrNoEngineCapacity) {
			t.Fatalf("Release(%+v) error = %v, want ErrNoEngineCapacity", p, err)
		}
	}
}

func TestRegistryZeroUsableCeilingAvailability(t *testing.T) {
	clock := newFakeClock()
	cfg := testCheck("pool")
	cfg.EngineCapacity = 1
	r, err := New([]CheckConfig{cfg}, testOptions(clock, map[string]*fakeProvider{"pool": {}}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := r.IngestSlotSample("pool", SlotSample{ID: "s1", ObservedAt: clock.Now(), Active: 1}); err != nil {
		t.Fatalf("IngestSlotSample: %v, want nil for a valid zero-usable policy", err)
	}
	got, ok := r.Availability("pool")
	if !ok || got.State != StateBlocked || got.Reason != ReasonCeilingExhausted || got.Available != 0 || got.UsableSlots != 0 || got.SampleID != "s1" || got.Active != 1 {
		t.Fatalf("Availability = %+v ok=%v, want blocked/%s with s1 inputs", got, ok, ReasonCeilingExhausted)
	}
	if snaps := r.Snapshots(); len(snaps) != 1 || snaps[0].Availability.Reason != ReasonCeilingExhausted {
		t.Fatalf("Snapshots availability = %+v, want ceiling-exhausted", snaps)
	}
}

func TestSlotTrackerSetCapacity(t *testing.T) {
	tracker := NewSlotTracker("pool", SlotPolicy{}, time.Minute)
	if tracker.Configured() {
		t.Fatal("Configured() = true before discovery, want false")
	}
	tracker.SetCapacity(0)
	if tracker.Configured() {
		t.Fatal("SetCapacity(0) configured the tracker, want no-op")
	}
	tracker.SetCapacity(6)
	if !tracker.Configured() {
		t.Fatal("Configured() = false after discovery, want true")
	}
}

func TestDiscoveredCapacityExpires(t *testing.T) {
	now := availabilityTestBase
	tracker := NewSlotTrackerWithClock("pool", SlotPolicy{CeilingPercent: percent(80)}, time.Minute, func() time.Time { return now })
	tracker.SetCapacity(6)
	if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: now, Active: 2, Queued: 0}); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if got := tracker.Availability(now); got.State != StateAvailable || got.Available != 2 {
		t.Fatalf("fresh availability = %+v, want available with 2 starts", got)
	}
	now = now.Add(2 * time.Minute)
	if got := tracker.Availability(now); got.State != StateUnknown || got.Reason != ReasonStale {
		t.Fatalf("expired availability = %+v, want unknown/stale", got)
	}
	tracker.SetCapacity(6)
	if got := tracker.Availability(now); got.State != StateUnknown {
		t.Fatalf("re-discovered availability = %+v, want unknown from the aged sample", got)
	}
	if err := tracker.Ingest(SlotSample{ID: "s2", ObservedAt: now, Active: 2, Queued: 0}); err != nil {
		t.Fatalf("Ingest after rediscovery: %v", err)
	}
	if got := tracker.Availability(now); got.State != StateAvailable || got.Available != 2 {
		t.Fatalf("recovered availability = %+v, want available with 2 starts", got)
	}
}
