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
