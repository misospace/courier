package extcap

import (
	"errors"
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
	t.Run("negative ReservedSlots clamps", func(t *testing.T) {
		p := SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70), ReservedSlots: -3}
		got := p.Calculate(SlotSample{ID: "s1", ObservedAt: availabilityTestBase}, 0, availabilityTestBase, time.Minute)
		if got.Available != 7 || got.ReservedSlots != 0 {
			t.Fatalf("Calculate = %+v, want available 7 with reserved clamped to 0", got)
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

func TestSlotTrackerIngestRejection(t *testing.T) {
	tracker := NewSlotTracker("pool", SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70), ReservedSlots: 1}, time.Minute)
	if err := tracker.Ingest(SlotSample{ID: "s1", ObservedAt: availabilityTestBase, Active: 1}); err != nil {
		t.Fatalf("Ingest(s1): %v", err)
	}
	cases := []struct {
		name   string
		sample SlotSample
		want   error
	}{
		{"duplicate sample ID", SlotSample{ID: "s1", ObservedAt: availabilityTestBase.Add(time.Second)}, ErrDuplicateSample},
		{"equal ObservedAt", SlotSample{ID: "s2", ObservedAt: availabilityTestBase}, ErrStaleSample},
		{"earlier ObservedAt", SlotSample{ID: "s3", ObservedAt: availabilityTestBase.Add(-time.Second)}, ErrStaleSample},
		{"negative active", SlotSample{ID: "s4", ObservedAt: availabilityTestBase.Add(time.Second), Active: -1}, ErrInvalidSample},
		{"empty ID", SlotSample{ObservedAt: availabilityTestBase.Add(time.Second)}, ErrInvalidSample},
		{"duplicate visible IDs", SlotSample{ID: "s6", ObservedAt: availabilityTestBase.Add(time.Second), VisibleReservationIDs: []string{"r1", "r1"}}, ErrInvalidSample},
		{"zero ObservedAt", SlotSample{ID: "s5"}, ErrInvalidSample},
		{"negative queued", SlotSample{ID: "s8", ObservedAt: availabilityTestBase.Add(time.Second), Queued: -1}, ErrInvalidSample},
	}
	for _, tc := range cases {
		if err := tracker.Ingest(tc.sample); !errors.Is(err, tc.want) {
			t.Fatalf("%s: Ingest error = %v, want %v", tc.name, err, tc.want)
		}
	}
	if got := tracker.Availability(availabilityTestBase); got.Available != 5 || got.SampleID != "s1" {
		t.Fatalf("after rejections Availability = %+v, want s1 available 5", got)
	}
	if err := tracker.Ingest(SlotSample{ID: "s7", ObservedAt: availabilityTestBase.Add(3 * time.Second), Active: 1, VisibleReservationIDs: []string{"ghost"}}); err != nil {
		t.Fatalf("Ingest with unknown visible ID: %v", err)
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
