package extcap

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

const postureHeader = "# HELP courier_external_capacity_posture 1 for the current posture state of each configured external capacity identity and 0 for the other two states of the closed vocabulary; exactly one state is 1 per identity.\n# TYPE courier_external_capacity_posture gauge\n"

func TestCollectorAvailable(t *testing.T) {
	r, _, providers := newTestRegistry(t, "pool")
	providers["pool"].set(80, nil)
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	col := NewCollector(r)
	if err := testutil.CollectAndCompare(col, strings.NewReader(postureHeader+
		`courier_external_capacity_posture{capacity_id="pool",state="available"} 1
courier_external_capacity_posture{capacity_id="pool",state="blocked"} 0
courier_external_capacity_posture{capacity_id="pool",state="unknown"} 0
	`), "courier_external_capacity_posture"); err != nil {
		t.Error(err)
	}
	if err := testutil.CollectAndCompare(col, strings.NewReader(
		"# HELP courier_external_capacity_remaining_percent Folded remaining percentage of the latest successful observation; emitted only while the posture is available or blocked.\n# TYPE courier_external_capacity_remaining_percent gauge\ncourier_external_capacity_remaining_percent{capacity_id=\"pool\"} 80\n"), "courier_external_capacity_remaining_percent"); err != nil {
		t.Error(err)
	}
	if err := testutil.CollectAndCompare(col, strings.NewReader(
		"# HELP courier_external_capacity_observed_age_seconds Seconds since the latest successful observation; absent until one exists.\n# TYPE courier_external_capacity_observed_age_seconds gauge\ncourier_external_capacity_observed_age_seconds{capacity_id=\"pool\"} 0\n"), "courier_external_capacity_observed_age_seconds"); err != nil {
		t.Error(err)
	}
	if n := testutil.CollectAndCount(col, "courier_external_capacity_blocked_seconds"); n != 0 {
		t.Fatalf("blocked_seconds series while available = %d, want 0", n)
	}
}

func TestCollectorBlockedAges(t *testing.T) {
	r, clock, providers := newTestRegistry(t, "pool")
	providers["pool"].set(80, nil)
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	clock.Advance(30 * time.Second)
	providers["pool"].set(40, nil)
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	clock.Advance(45 * time.Second)
	col := NewCollector(r)
	if err := testutil.CollectAndCompare(col, strings.NewReader(postureHeader+
		`courier_external_capacity_posture{capacity_id="pool",state="available"} 0
courier_external_capacity_posture{capacity_id="pool",state="blocked"} 1
courier_external_capacity_posture{capacity_id="pool",state="unknown"} 0
	`), "courier_external_capacity_posture"); err != nil {
		t.Error(err)
	}
	if err := testutil.CollectAndCompare(col, strings.NewReader(
		"# HELP courier_external_capacity_remaining_percent Folded remaining percentage of the latest successful observation; emitted only while the posture is available or blocked.\n# TYPE courier_external_capacity_remaining_percent gauge\ncourier_external_capacity_remaining_percent{capacity_id=\"pool\"} 40\n"), "courier_external_capacity_remaining_percent"); err != nil {
		t.Error(err)
	}
	if err := testutil.CollectAndCompare(col, strings.NewReader(
		"# HELP courier_external_capacity_observed_age_seconds Seconds since the latest successful observation; absent until one exists.\n# TYPE courier_external_capacity_observed_age_seconds gauge\ncourier_external_capacity_observed_age_seconds{capacity_id=\"pool\"} 45\n"), "courier_external_capacity_observed_age_seconds"); err != nil {
		t.Error(err)
	}
	if err := testutil.CollectAndCompare(col, strings.NewReader(
		"# HELP courier_external_capacity_blocked_seconds Seconds the identity has been in a non-available posture; emitted only while non-available since a real observation.\n# TYPE courier_external_capacity_blocked_seconds gauge\ncourier_external_capacity_blocked_seconds{capacity_id=\"pool\"} 45\n"), "courier_external_capacity_blocked_seconds"); err != nil {
		t.Error(err)
	}
}

func TestCollectorNeverObserved(t *testing.T) {
	r, _, _ := newTestRegistry(t, "pool")
	col := NewCollector(r)
	if err := testutil.CollectAndCompare(col, strings.NewReader(postureHeader+
		`courier_external_capacity_posture{capacity_id="pool",state="available"} 0
courier_external_capacity_posture{capacity_id="pool",state="blocked"} 0
courier_external_capacity_posture{capacity_id="pool",state="unknown"} 1
	`), "courier_external_capacity_posture"); err != nil {
		t.Error(err)
	}
	for _, family := range []string{
		"courier_external_capacity_remaining_percent",
		"courier_external_capacity_observed_age_seconds",
		"courier_external_capacity_blocked_seconds",
	} {
		if n := testutil.CollectAndCount(col, family); n != 0 {
			t.Fatalf("%s series before first observation = %d, want 0", family, n)
		}
	}
}

func TestCollectorFailureFromAvailableKeepsBlockedAge(t *testing.T) {
	r, clock, providers := newTestRegistry(t, "pool")
	providers["pool"].set(80, nil)
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	clock.Advance(10 * time.Second)
	providers["pool"].set(0, errors.New("provider down"))
	if err := r.Fetch(context.Background()); err == nil {
		t.Fatal("Fetch error = nil, want provider error")
	}
	clock.Advance(20 * time.Second)
	col := NewCollector(r)
	if err := testutil.CollectAndCompare(col, strings.NewReader(
		"# HELP courier_external_capacity_blocked_seconds Seconds the identity has been in a non-available posture; emitted only while non-available since a real observation.\n# TYPE courier_external_capacity_blocked_seconds gauge\ncourier_external_capacity_blocked_seconds{capacity_id=\"pool\"} 20\n"), "courier_external_capacity_blocked_seconds"); err != nil {
		t.Error(err)
	}
	if n := testutil.CollectAndCount(col, "courier_external_capacity_remaining_percent"); n != 0 {
		t.Fatalf("remaining_percent series while unknown = %d, want 0", n)
	}
	if n := testutil.CollectAndCount(col, "courier_external_capacity_observed_age_seconds"); n != 1 {
		t.Fatalf("observed_age_seconds series after failure = %d, want 1", n)
	}
}

func TestCollectorRegistersAndOneActiveSeriesPerIdentity(t *testing.T) {
	r, _, providers := newTestRegistry(t, "b", "a")
	providers["a"].set(90, nil)
	providers["b"].set(0, errors.New("provider down"))
	if err := r.Fetch(context.Background()); err == nil {
		t.Fatal("Fetch error = nil, want b provider error")
	}
	col := NewCollector(r)
	registry := prometheus.NewRegistry()
	if err := registry.Register(col); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := testutil.GatherAndCompare(registry, strings.NewReader(postureHeader+
		`courier_external_capacity_posture{capacity_id="a",state="available"} 1
courier_external_capacity_posture{capacity_id="a",state="blocked"} 0
courier_external_capacity_posture{capacity_id="a",state="unknown"} 0
courier_external_capacity_posture{capacity_id="b",state="available"} 0
courier_external_capacity_posture{capacity_id="b",state="blocked"} 0
courier_external_capacity_posture{capacity_id="b",state="unknown"} 1
	`), "courier_external_capacity_posture"); err != nil {
		t.Error(err)
	}
}

func newSlotTestRegistry(t *testing.T) (*Registry, *fakeClock) {
	t.Helper()
	clock := newFakeClock()
	cfg := testCheck("pool")
	cfg.EngineCapacity = 10
	cfg.EngineCeilingPercent = percent(70)
	cfg.ReservedSlots = 1
	r, err := New([]CheckConfig{cfg}, testOptions(clock, map[string]*fakeProvider{"pool": {}}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r, clock
}

const slotStateHeader = "# HELP courier_external_capacity_slot_state 1 for the current slot availability state of each slot-configured identity and 0 for the other two states of the closed vocabulary; exactly one state is 1 per identity.\n# TYPE courier_external_capacity_slot_state gauge\n"

func TestCollectorSlotNeverObserved(t *testing.T) {
	r, _ := newSlotTestRegistry(t)
	col := NewCollector(r)
	if err := testutil.CollectAndCompare(col, strings.NewReader(slotStateHeader+
		`courier_external_capacity_slot_state{capacity_id="pool",state="available"} 0
courier_external_capacity_slot_state{capacity_id="pool",state="blocked"} 0
courier_external_capacity_slot_state{capacity_id="pool",state="unknown"} 1
	`), "courier_external_capacity_slot_state"); err != nil {
		t.Error(err)
	}
	if err := testutil.CollectAndCompare(col, strings.NewReader(
		"# HELP courier_external_capacity_slot_reason 1 on the current limiting reason of the slot availability, from the closed slot-reason vocabulary.\n# TYPE courier_external_capacity_slot_reason gauge\ncourier_external_capacity_slot_reason{capacity_id=\"pool\",reason=\"never-observed\"} 1\n"), "courier_external_capacity_slot_reason"); err != nil {
		t.Error(err)
	}
	if err := testutil.CollectAndCompare(col, strings.NewReader(
		"# HELP courier_external_capacity_slot_usable_slots Floored usable ceiling share of the engine capacity configured for the identity.\n# TYPE courier_external_capacity_slot_usable_slots gauge\ncourier_external_capacity_slot_usable_slots{capacity_id=\"pool\"} 7\n"), "courier_external_capacity_slot_usable_slots"); err != nil {
		t.Error(err)
	}
	for _, family := range []string{
		"courier_external_capacity_slot_available_starts",
		"courier_external_capacity_slot_active",
		"courier_external_capacity_slot_queued",
		"courier_external_capacity_slot_unseen_reservations",
		"courier_external_capacity_slot_sample_age_seconds",
	} {
		if n := testutil.CollectAndCount(col, family); n != 0 {
			t.Fatalf("%s series before first sample = %d, want 0", family, n)
		}
	}
}

func TestCollectorSlotAvailable(t *testing.T) {
	r, clock := newSlotTestRegistry(t)
	if err := r.ReserveSlot("pool", "r1"); err != nil {
		t.Fatalf("ReserveSlot: %v", err)
	}
	if err := r.IngestSlotSample("pool", SlotSample{ID: "s1", ObservedAt: clock.Now(), Active: 3, Queued: 1}); err != nil {
		t.Fatalf("IngestSlotSample: %v", err)
	}
	clock.Advance(10 * time.Second)
	col := NewCollector(r)
	if err := testutil.CollectAndCompare(col, strings.NewReader(slotStateHeader+
		`courier_external_capacity_slot_state{capacity_id="pool",state="available"} 1
courier_external_capacity_slot_state{capacity_id="pool",state="blocked"} 0
courier_external_capacity_slot_state{capacity_id="pool",state="unknown"} 0
	`), "courier_external_capacity_slot_state"); err != nil {
		t.Error(err)
	}
	for family, want := range map[string]string{
		"courier_external_capacity_slot_reason":              "# HELP courier_external_capacity_slot_reason 1 on the current limiting reason of the slot availability, from the closed slot-reason vocabulary.\n# TYPE courier_external_capacity_slot_reason gauge\ncourier_external_capacity_slot_reason{capacity_id=\"pool\",reason=\"within-ceiling\"} 1\n",
		"courier_external_capacity_slot_available_starts":    "# HELP courier_external_capacity_slot_available_starts Available inference starts from the latest slot observation; emitted only while the slot state is available or blocked.\n# TYPE courier_external_capacity_slot_available_starts gauge\ncourier_external_capacity_slot_available_starts{capacity_id=\"pool\"} 1\n",
		"courier_external_capacity_slot_active":              "# HELP courier_external_capacity_slot_active Active requests in the retained slot sample; absent until a sample is retained.\n# TYPE courier_external_capacity_slot_active gauge\ncourier_external_capacity_slot_active{capacity_id=\"pool\"} 3\n",
		"courier_external_capacity_slot_queued":              "# HELP courier_external_capacity_slot_queued Queued requests in the retained slot sample; absent until a sample is retained.\n# TYPE courier_external_capacity_slot_queued gauge\ncourier_external_capacity_slot_queued{capacity_id=\"pool\"} 1\n",
		"courier_external_capacity_slot_unseen_reservations": "# HELP courier_external_capacity_slot_unseen_reservations Outstanding reservations not visible in the retained slot sample; absent until a sample is retained.\n# TYPE courier_external_capacity_slot_unseen_reservations gauge\ncourier_external_capacity_slot_unseen_reservations{capacity_id=\"pool\"} 1\n",
		"courier_external_capacity_slot_sample_age_seconds":  "# HELP courier_external_capacity_slot_sample_age_seconds Seconds since the retained slot sample was observed; absent until a sample is retained.\n# TYPE courier_external_capacity_slot_sample_age_seconds gauge\ncourier_external_capacity_slot_sample_age_seconds{capacity_id=\"pool\"} 10\n",
	} {
		if err := testutil.CollectAndCompare(col, strings.NewReader(want), family); err != nil {
			t.Error(err)
		}
	}
}

func TestCollectorSlotStaleKeepsInputs(t *testing.T) {
	r, clock := newSlotTestRegistry(t)
	if err := r.IngestSlotSample("pool", SlotSample{ID: "s1", ObservedAt: clock.Now(), Active: 3, Queued: 1}); err != nil {
		t.Fatalf("IngestSlotSample: %v", err)
	}
	// The default staleness TTL is twice the default 60s poll interval.
	clock.Advance(130 * time.Second)
	col := NewCollector(r)
	if err := testutil.CollectAndCompare(col, strings.NewReader(slotStateHeader+
		`courier_external_capacity_slot_state{capacity_id="pool",state="available"} 0
courier_external_capacity_slot_state{capacity_id="pool",state="blocked"} 0
courier_external_capacity_slot_state{capacity_id="pool",state="unknown"} 1
	`), "courier_external_capacity_slot_state"); err != nil {
		t.Error(err)
	}
	if err := testutil.CollectAndCompare(col, strings.NewReader(
		"# HELP courier_external_capacity_slot_reason 1 on the current limiting reason of the slot availability, from the closed slot-reason vocabulary.\n# TYPE courier_external_capacity_slot_reason gauge\ncourier_external_capacity_slot_reason{capacity_id=\"pool\",reason=\"stale\"} 1\n"), "courier_external_capacity_slot_reason"); err != nil {
		t.Error(err)
	}
	// A stale sample stays unknown, but its inputs and age remain observable.
	for family, want := range map[string]string{
		"courier_external_capacity_slot_active":              "# HELP courier_external_capacity_slot_active Active requests in the retained slot sample; absent until a sample is retained.\n# TYPE courier_external_capacity_slot_active gauge\ncourier_external_capacity_slot_active{capacity_id=\"pool\"} 3\n",
		"courier_external_capacity_slot_queued":              "# HELP courier_external_capacity_slot_queued Queued requests in the retained slot sample; absent until a sample is retained.\n# TYPE courier_external_capacity_slot_queued gauge\ncourier_external_capacity_slot_queued{capacity_id=\"pool\"} 1\n",
		"courier_external_capacity_slot_unseen_reservations": "# HELP courier_external_capacity_slot_unseen_reservations Outstanding reservations not visible in the retained slot sample; absent until a sample is retained.\n# TYPE courier_external_capacity_slot_unseen_reservations gauge\ncourier_external_capacity_slot_unseen_reservations{capacity_id=\"pool\"} 0\n",
		"courier_external_capacity_slot_sample_age_seconds":  "# HELP courier_external_capacity_slot_sample_age_seconds Seconds since the retained slot sample was observed; absent until a sample is retained.\n# TYPE courier_external_capacity_slot_sample_age_seconds gauge\ncourier_external_capacity_slot_sample_age_seconds{capacity_id=\"pool\"} 130\n",
	} {
		if err := testutil.CollectAndCompare(col, strings.NewReader(want), family); err != nil {
			t.Error(err)
		}
	}
	if n := testutil.CollectAndCount(col, "courier_external_capacity_slot_available_starts"); n != 0 {
		t.Fatalf("slot_available_starts series while unknown = %d, want 0", n)
	}
}

func TestCollectorSlotBlockedExhausted(t *testing.T) {
	r, clock := newSlotTestRegistry(t)
	if err := r.IngestSlotSample("pool", SlotSample{ID: "s1", ObservedAt: clock.Now(), Active: 10}); err != nil {
		t.Fatalf("IngestSlotSample: %v", err)
	}
	col := NewCollector(r)
	if err := testutil.CollectAndCompare(col, strings.NewReader(slotStateHeader+
		`courier_external_capacity_slot_state{capacity_id="pool",state="available"} 0
courier_external_capacity_slot_state{capacity_id="pool",state="blocked"} 1
courier_external_capacity_slot_state{capacity_id="pool",state="unknown"} 0
	`), "courier_external_capacity_slot_state"); err != nil {
		t.Error(err)
	}
	if err := testutil.CollectAndCompare(col, strings.NewReader(
		"# HELP courier_external_capacity_slot_reason 1 on the current limiting reason of the slot availability, from the closed slot-reason vocabulary.\n# TYPE courier_external_capacity_slot_reason gauge\ncourier_external_capacity_slot_reason{capacity_id=\"pool\",reason=\"ceiling-exhausted\"} 1\n"), "courier_external_capacity_slot_reason"); err != nil {
		t.Error(err)
	}
	if err := testutil.CollectAndCompare(col, strings.NewReader(
		"# HELP courier_external_capacity_slot_available_starts Available inference starts from the latest slot observation; emitted only while the slot state is available or blocked.\n# TYPE courier_external_capacity_slot_available_starts gauge\ncourier_external_capacity_slot_available_starts{capacity_id=\"pool\"} 0\n"), "courier_external_capacity_slot_available_starts"); err != nil {
		t.Error(err)
	}
}

func TestCollectorNoSlotMetricsWithoutSlotPolicy(t *testing.T) {
	r, _, _ := newTestRegistry(t, "pool")
	col := NewCollector(r)
	for _, family := range []string{
		"courier_external_capacity_slot_state",
		"courier_external_capacity_slot_reason",
		"courier_external_capacity_slot_usable_slots",
		"courier_external_capacity_slot_available_starts",
		"courier_external_capacity_slot_active",
		"courier_external_capacity_slot_queued",
		"courier_external_capacity_slot_unseen_reservations",
		"courier_external_capacity_slot_sample_age_seconds",
	} {
		if n := testutil.CollectAndCount(col, family); n != 0 {
			t.Fatalf("%s series without a slot policy = %d, want 0", family, n)
		}
	}
}
