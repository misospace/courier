package extcap

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

type fakeProvider struct {
	mu          sync.Mutex
	remaining   float64
	resetAt     time.Time
	resetCycle  string
	freshUntil  time.Time
	err         error
	calls       int
	onCall      func()
	slotSample  SlotSample
	slotErr     error
	slotCalls   int
	capacity    int
	capacityErr error
}

func (p *fakeProvider) ObserveSlots(ctx context.Context) (SlotSample, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.slotCalls++
	return p.slotSample, p.slotErr
}

func (p *fakeProvider) setSlot(sample SlotSample, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.slotSample, p.slotErr = sample, err
}

func (p *fakeProvider) ObserveCapacity(ctx context.Context) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.capacity, p.capacityErr
}

func (p *fakeProvider) setCapacity(capacity int, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.capacity, p.capacityErr = capacity, err
}

func (p *fakeProvider) Observe(ctx context.Context) (Observation, error) {
	p.mu.Lock()
	p.calls++
	observation, err, onCall := Observation{
		RemainingPercent: p.remaining,
		ResetAt:          p.resetAt,
		ResetCycle:       p.resetCycle,
		FreshUntil:       p.freshUntil,
	}, p.err, p.onCall
	p.mu.Unlock()
	if onCall != nil {
		onCall()
	}
	return observation, err
}

func (p *fakeProvider) set(remaining float64, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.remaining, p.err = remaining, err
}

// setReset arms the reset semantics the next observation carries.
func (p *fakeProvider) setReset(resetAt time.Time, resetCycle string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.resetAt, p.resetCycle = resetAt, resetCycle
}

// setFreshUntil arms the provider-stated data-time expiry the next
// observation carries.
func (p *fakeProvider) setFreshUntil(freshUntil time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.freshUntil = freshUntil
}

func (p *fakeProvider) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

func testCheck(capacityID string) CheckConfig {
	return CheckConfig{
		CapacityID:           capacityID,
		ProviderName:         ProviderMiniMax,
		ModelName:            "general",
		CredentialSecretName: "courier-minimax",
		CredentialSecretKey:  "token",
	}
}

func testOptions(clock *fakeClock, providers map[string]*fakeProvider) Options {
	return Options{
		Now: clock.Now,
		NewProvider: func(cfg CheckConfig, _ *http.Client, _ TokenFunc) (Provider, error) {
			provider, ok := providers[cfg.CapacityID]
			if !ok {
				return nil, fmt.Errorf("no fake provider for %q", cfg.CapacityID)
			}
			return provider, nil
		},
	}
}

func newTestRegistry(t *testing.T, ids ...string) (*Registry, *fakeClock, map[string]*fakeProvider) {
	t.Helper()
	clock := newFakeClock()
	providers := make(map[string]*fakeProvider, len(ids))
	checks := make([]CheckConfig, 0, len(ids))
	for _, id := range ids {
		providers[id] = &fakeProvider{}
		checks = append(checks, testCheck(id))
	}
	r, err := New(checks, testOptions(clock, providers))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r, clock, providers
}

func TestPostureInitialAndUnknownIdentity(t *testing.T) {
	r, _, _ := newTestRegistry(t, "pool")
	if _, ok := r.Posture("other"); ok {
		t.Fatal("Posture(unknown identity) ok = true, want false")
	}
	p, ok := r.Posture("pool")
	if !ok {
		t.Fatal("Posture(pool) ok = false, want true")
	}
	if p.State != StateUnknown || p.Reason != ReasonNeverObserved {
		t.Fatalf("initial posture = %s/%s, want unknown/%s", p.State, p.Reason, ReasonNeverObserved)
	}
	if !p.ObservedAt.IsZero() || !p.BlockedSince.IsZero() {
		t.Fatalf("initial posture has times: %+v", p)
	}
}

// TestSharedGroupIdentityIsAnsweredVerbatim pins that a capacityID taken from
// a shared LaneProfile capacityGroup — opaque, possibly dotted — resolves in
// the registry without normalization (#981).
func TestSharedGroupIdentityIsAnsweredVerbatim(t *testing.T) {
	ctx := context.Background()
	const shared = "team-a.pool.b/shared-gpu"
	r, _, providers := newTestRegistry(t, shared)
	providers[shared].set(80, nil)
	if err := r.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	p, ok := r.Posture(shared)
	if !ok || p.State != StateAvailable {
		t.Fatalf("posture = %+v ok=%v, want available", p, ok)
	}
	if s := r.Snapshots(); len(s) != 1 || s[0].CapacityID != shared {
		t.Fatalf("snapshots = %+v, want one for %q", s, shared)
	}
}

func TestHysteresis(t *testing.T) {
	ctx := context.Background()
	r, _, providers := newTestRegistry(t, "pool")
	steps := []struct {
		reading float64
		state   State
		reason  string
	}{
		{80, StateAvailable, ReasonWithinThreshold},
		{40, StateBlocked, ReasonBelowBlock},
		{55, StateBlocked, ReasonBelowResume},
		{60, StateAvailable, ReasonWithinThreshold},
		{55, StateAvailable, ReasonWithinThreshold},
	}
	for i, step := range steps {
		providers["pool"].set(step.reading, nil)
		if err := r.Fetch(ctx); err != nil {
			t.Fatalf("step %d Fetch: %v", i, err)
		}
		p, _ := r.Posture("pool")
		if p.State != step.state || p.Reason != step.reason {
			t.Fatalf("step %d after %v: posture = %s/%s, want %s/%s", i, step.reading, p.State, p.Reason, step.state, step.reason)
		}
		if p.RemainingPercent != step.reading {
			t.Fatalf("step %d: RemainingPercent = %v, want %v", i, p.RemainingPercent, step.reading)
		}
	}
}

func TestFirstReadingInBandFailsClosed(t *testing.T) {
	ctx := context.Background()
	r, _, providers := newTestRegistry(t, "pool")
	providers["pool"].set(55, nil)
	if err := r.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	p, _ := r.Posture("pool")
	if p.State != StateBlocked || p.Reason != ReasonBelowResume {
		t.Fatalf("first-ever reading 55: posture = %s/%s, want blocked/%s", p.State, p.Reason, ReasonBelowResume)
	}
}

func TestFetchFailuresClassify(t *testing.T) {
	ctx := context.Background()
	t.Run("transport failure from available fails closed", func(t *testing.T) {
		r, _, providers := newTestRegistry(t, "pool")
		providers["pool"].set(80, nil)
		if err := r.Fetch(ctx); err != nil {
			t.Fatalf("Fetch: %v", err)
		}
		providers["pool"].set(0, errors.New("connection reset — token sekrit must not leak"))
		if err := r.Fetch(ctx); err == nil {
			t.Fatal("Fetch error = nil, want provider error")
		}
		p, _ := r.Posture("pool")
		if p.State != StateUnknown || p.Reason != ReasonProviderError {
			t.Fatalf("posture = %s/%s, want unknown/%s", p.State, p.Reason, ReasonProviderError)
		}
		if p.ObservedAt.IsZero() {
			t.Fatal("ObservedAt lost after fetch failure")
		}
	})
	t.Run("ErrInvalid maps to invalid-observation", func(t *testing.T) {
		r, _, providers := newTestRegistry(t, "pool")
		providers["pool"].set(0, fmt.Errorf("%w: model_name missing", ErrInvalid))
		if err := r.Fetch(ctx); err == nil {
			t.Fatal("Fetch error = nil, want ErrInvalid")
		}
		p, _ := r.Posture("pool")
		if p.State != StateUnknown || p.Reason != ReasonInvalid {
			t.Fatalf("posture = %s/%s, want unknown/%s", p.State, p.Reason, ReasonInvalid)
		}
	})
}

// TestFailureOrStalenessForgetsAvailable pins that a fetch failure or a
// stale gap clears the retained available decision: the first successful
// in-band reading after fail-closed stays blocked, and only a reading at or
// above resumeAtPercent releases the identity.
func TestFailureOrStalenessForgetsAvailable(t *testing.T) {
	ctx := context.Background()
	t.Run("fetch failure between polls", func(t *testing.T) {
		r, _, providers := newTestRegistry(t, "pool")
		providers["pool"].set(80, nil)
		if err := r.Fetch(ctx); err != nil {
			t.Fatalf("Fetch: %v", err)
		}
		providers["pool"].set(0, errors.New("transport down"))
		if err := r.Fetch(ctx); err == nil {
			t.Fatal("Fetch error = nil, want provider error")
		}
		providers["pool"].set(55, nil)
		if err := r.Fetch(ctx); err != nil {
			t.Fatalf("Fetch: %v", err)
		}
		p, _ := r.Posture("pool")
		if p.State != StateBlocked || p.Reason != ReasonBelowResume {
			t.Fatalf("in-band reading after fetch failure: posture = %s/%s, want blocked/%s", p.State, p.Reason, ReasonBelowResume)
		}
		providers["pool"].set(60, nil)
		if err := r.Fetch(ctx); err != nil {
			t.Fatalf("Fetch: %v", err)
		}
		if p, _ := r.Posture("pool"); p.State != StateAvailable {
			t.Fatalf("reading at resumeAt after failure: state = %s, want available", p.State)
		}
	})
	t.Run("stale gap between polls", func(t *testing.T) {
		r, clock, providers := newTestRegistry(t, "pool")
		providers["pool"].set(80, nil)
		if err := r.Fetch(ctx); err != nil {
			t.Fatalf("Fetch: %v", err)
		}
		clock.Advance(StalenessTTLMultiplier*DefaultPollInterval + time.Second)
		providers["pool"].set(55, nil)
		if err := r.Fetch(ctx); err != nil {
			t.Fatalf("Fetch: %v", err)
		}
		p, _ := r.Posture("pool")
		if p.State != StateBlocked || p.Reason != ReasonBelowResume {
			t.Fatalf("in-band reading after stale gap: posture = %s/%s, want blocked/%s", p.State, p.Reason, ReasonBelowResume)
		}
	})
}

func TestStalenessViaInjectedClock(t *testing.T) {
	ctx := context.Background()
	r, clock, providers := newTestRegistry(t, "pool")
	providers["pool"].set(80, nil)
	if err := r.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	ttl := StalenessTTLMultiplier * DefaultPollInterval
	clock.Advance(ttl)
	if p, _ := r.Posture("pool"); p.State != StateAvailable {
		t.Fatalf("at exactly 2x interval: state = %s, want still available", p.State)
	}
	clock.Advance(time.Second)
	p, _ := r.Posture("pool")
	if p.State != StateUnknown || p.Reason != ReasonStale {
		t.Fatalf("past 2x interval: posture = %s/%s, want unknown/%s", p.State, p.Reason, ReasonStale)
	}
	if err := r.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if p, _ := r.Posture("pool"); p.State != StateAvailable {
		t.Fatalf("after fresh fetch: state = %s, want available", p.State)
	}
}

// TestConfiguredMaxAgeOverridesDefault pins that a configured maxAgeSeconds
// drives staleness instead of the 2x-interval default, in both directions.
func TestConfiguredMaxAgeOverridesDefault(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock()
	provider := &fakeProvider{}
	cfg := testCheck("pool")
	cfg.MaxAgeSeconds = 90 // default would be 2x poll (120s)
	r, err := New([]CheckConfig{cfg}, testOptions(clock, map[string]*fakeProvider{"pool": provider}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	provider.set(80, nil)
	if err := r.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	clock.Advance(90 * time.Second)
	if p, _ := r.Posture("pool"); p.State != StateAvailable {
		t.Fatalf("at exactly maxAge: state = %s, want still available", p.State)
	}
	clock.Advance(time.Second)
	if p, _ := r.Posture("pool"); p.State != StateUnknown || p.Reason != ReasonStale {
		t.Fatalf("past maxAge: posture = %s/%s, want unknown/%s", p.State, p.Reason, ReasonStale)
	}
}

// TestFreshUntilAgesPostureOutBeforeTTL pins that an observation carrying the
// provider-stated data-time expiry ages the posture out at that expiry even
// while the registry's own staleness TTL has not elapsed, that the expiry
// breaks the decision fold's continuity so an in-band reading after the gap
// fails closed instead of retaining the stale available decision, and that a
// fetch without one returns the identity to TTL-only aging (#984).
func TestFreshUntilAgesPostureOutBeforeTTL(t *testing.T) {
	ctx := context.Background()
	r, clock, providers := newTestRegistry(t, "pool")
	provider := providers["pool"]
	posture := func() Posture {
		t.Helper()
		p, ok := r.Posture("pool")
		if !ok {
			t.Fatal("Posture(pool) ok = false, want true")
		}
		return p
	}

	provider.set(80, nil)
	provider.setFreshUntil(clock.Now().Add(30 * time.Second))
	if err := r.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if p := posture(); p.State != StateAvailable {
		t.Fatalf("with expiry ahead: posture = %+v, want available", p)
	}

	// Past the provider-stated expiry while the 2x-interval TTL still holds.
	clock.Advance(31 * time.Second)
	if p := posture(); p.State != StateUnknown || p.Reason != ReasonStale {
		t.Fatalf("past provider expiry: posture = %s/%s, want unknown/%s", p.State, p.Reason, ReasonStale)
	}

	// The expiry broke continuity, so an in-band reading after the gap fails
	// closed instead of retaining the stale available decision, and the new
	// observation re-arms its own expiry.
	provider.set(55, nil)
	provider.setFreshUntil(clock.Now().Add(30 * time.Second))
	if err := r.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if p := posture(); p.State != StateBlocked || p.Reason != ReasonBelowResume {
		t.Fatalf("in-band after expiry gap: posture = %+v, want blocked/%s", p, ReasonBelowResume)
	}
	clock.Advance(31 * time.Second)
	if p := posture(); p.State != StateUnknown || p.Reason != ReasonStale {
		t.Fatalf("second expiry: posture = %s/%s, want unknown/%s", p.State, p.Reason, ReasonStale)
	}

	// Recovery from the fail-closed gap requires a reading at or above the
	// resume threshold; the expiry break is not repaired by an in-band one.
	provider.set(60, nil)
	provider.setFreshUntil(clock.Now().Add(30 * time.Second))
	if err := r.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if p := posture(); p.State != StateAvailable {
		t.Fatalf("resume reading after expiry gap: posture = %+v, want available", p)
	}

	// A fetch without a provider-stated expiry ages out on the TTL alone.
	provider.set(80, nil)
	provider.setFreshUntil(time.Time{})
	if err := r.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if p := posture(); p.State != StateAvailable {
		t.Fatalf("after unbounded fetch: posture = %+v, want available", p)
	}
	clock.Advance(StalenessTTLMultiplier*DefaultPollInterval + time.Second)
	if p := posture(); p.State != StateUnknown || p.Reason != ReasonStale {
		t.Fatalf("past TTL: posture = %s/%s, want unknown/%s", p.State, p.Reason, ReasonStale)
	}
}

// TestFreshUntilRetentionWithinWindow pins that the expiry break is surgical:
// an in-band reading keeps the available decision while the previous
// observation is still fresh (now at or before FreshUntil), so the hysteresis
// band still functions for a check that polls faster than its freshness bound
// (#984).
func TestFreshUntilRetentionWithinWindow(t *testing.T) {
	ctx := context.Background()
	r, clock, providers := newTestRegistry(t, "pool")
	provider := providers["pool"]

	provider.set(80, nil)
	provider.setFreshUntil(clock.Now().Add(time.Hour))
	if err := r.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if p, _ := r.Posture("pool"); p.State != StateAvailable {
		t.Fatalf("with expiry ahead: posture = %+v, want available", p)
	}
	// An in-band reading inside the fresh window keeps the available decision.
	provider.set(55, nil)
	provider.setFreshUntil(clock.Now().Add(time.Hour))
	if err := r.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if p, _ := r.Posture("pool"); p.State != StateAvailable || p.Reason != ReasonWithinThreshold {
		t.Fatalf("in-band within fresh window: posture = %+v, want available/%s", p, ReasonWithinThreshold)
	}
}

func TestBlockedSinceTransitions(t *testing.T) {
	ctx := context.Background()
	r, clock, providers := newTestRegistry(t, "pool")
	providers["pool"].set(80, nil)
	if err := r.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if p, _ := r.Posture("pool"); !p.BlockedSince.IsZero() {
		t.Fatalf("available: BlockedSince = %v, want zero", p.BlockedSince)
	}
	clock.Advance(10 * time.Second)
	providers["pool"].set(40, nil)
	if err := r.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	p, _ := r.Posture("pool")
	if want := clock.Now(); !p.BlockedSince.Equal(want) {
		t.Fatalf("blocked: BlockedSince = %v, want %v", p.BlockedSince, want)
	}
	clock.Advance(10 * time.Second)
	providers["pool"].set(70, nil)
	if err := r.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if p, _ := r.Posture("pool"); !p.BlockedSince.IsZero() {
		t.Fatalf("resumed: BlockedSince = %v, want zero", p.BlockedSince)
	}
}

// TestBlockedSinceStampedAtStartup pins that an identity blocked from its
// first check carries a hold timestamp, so blocked_seconds and the console's
// "held since" are not empty for the primary case.
func TestBlockedSinceStampedAtStartup(t *testing.T) {
	ctx := context.Background()
	r, _, providers := newTestRegistry(t, "pool")
	providers["pool"].set(30, nil)
	if err := r.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	p, _ := r.Posture("pool")
	if p.State != StateBlocked {
		t.Fatalf("state = %s, want blocked", p.State)
	}
	if p.BlockedSince.IsZero() {
		t.Fatal("blocked-from-startup: BlockedSince is zero, want the first-check time")
	}
}

func TestRegistryRejectsDuplicateCapacityID(t *testing.T) {
	providers := map[string]*fakeProvider{"pool": {}}
	if _, err := New([]CheckConfig{testCheck("pool"), testCheck("pool")}, testOptions(newFakeClock(), providers)); err == nil {
		t.Fatal("New with duplicate capacityID: error = nil, want rejection")
	}
}

func TestRegistryRunsOnEveryReplica(t *testing.T) {
	r, _, _ := newTestRegistry(t, "pool")
	if r.NeedLeaderElection() {
		t.Fatal("registry must run on standby replicas too, so read API and metrics serve a live posture")
	}
}

func TestFetchJoinsPerCheckErrors(t *testing.T) {
	ctx := context.Background()
	sentinelA, sentinelB := errors.New("boom-a"), errors.New("boom-b")
	r, _, providers := newTestRegistry(t, "a", "b")
	providers["a"].set(0, sentinelA)
	providers["b"].set(0, sentinelB)
	err := r.Fetch(ctx)
	if err == nil {
		t.Fatal("Fetch error = nil, want joined errors")
	}
	if !errors.Is(err, sentinelA) || !errors.Is(err, sentinelB) {
		t.Fatalf("Fetch error = %v, want both sentinels", err)
	}
	if pa, _ := r.Posture("a"); pa.Reason != ReasonProviderError {
		t.Fatalf("a: reason = %s, want %s", pa.Reason, ReasonProviderError)
	}
}

func TestNewValidation(t *testing.T) {
	clock := newFakeClock()
	providers := map[string]*fakeProvider{"pool": {}}
	t.Run("empty checks", func(t *testing.T) {
		if _, err := New(nil, testOptions(clock, providers)); err == nil {
			t.Fatal("New(nil) error = nil")
		}
	})
	t.Run("invalid check is rejected", func(t *testing.T) {
		cfg := testCheck("pool")
		cfg.BlockAtPercent, cfg.ResumeAtPercent = percent(70), percent(60)
		if _, err := New([]CheckConfig{cfg}, testOptions(clock, providers)); err == nil || !strings.Contains(err.Error(), "blockAtPercent") {
			t.Fatalf("New block>resume error = %v", err)
		}
	})
	t.Run("builtin minimax needs LookupToken", func(t *testing.T) {
		if _, err := New([]CheckConfig{testCheck("pool")}, Options{Now: clock.Now}); err == nil {
			t.Fatal("New without LookupToken error = nil")
		}
	})
	t.Run("defaults applied on New", func(t *testing.T) {
		r, err := New([]CheckConfig{testCheck("pool")}, testOptions(clock, providers))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		snap := r.Snapshots()[0]
		if snap.BlockAt != DefaultBlockAtPercent || snap.ResumeAt != DefaultResumeAtPercent {
			t.Fatalf("thresholds = %v/%v, want %v/%v", snap.BlockAt, snap.ResumeAt, DefaultBlockAtPercent, DefaultResumeAtPercent)
		}
	})
}

func TestSnapshotsSortedAndPopulated(t *testing.T) {
	r, _, providers := newTestRegistry(t, "c", "a", "b")
	providers["a"].set(90, nil)
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	snapshots := r.Snapshots()
	if len(snapshots) != 3 {
		t.Fatalf("len(Snapshots) = %d, want 3", len(snapshots))
	}
	for i, want := range []string{"a", "b", "c"} {
		if snapshots[i].CapacityID != want {
			t.Fatalf("snapshot %d id = %q, want %q", i, snapshots[i].CapacityID, want)
		}
		if snapshots[i].Provider != ProviderMiniMax || snapshots[i].ModelName != "general" {
			t.Fatalf("snapshot %d = %+v, want provider/model populated", i, snapshots[i])
		}
	}
	if p := snapshots[0].Posture; p.State != StateAvailable || p.RemainingPercent != 90 {
		t.Fatalf("snapshot a posture = %+v, want available/90", p)
	}
}

func TestStartPollsAndStopsOnCancel(t *testing.T) {
	r, _, providers := newTestRegistry(t, "pool")
	calls := make(chan struct{}, 16)
	providers["pool"].mu.Lock()
	providers["pool"].onCall = func() { calls <- struct{}{} }
	providers["pool"].remaining = 80
	providers["pool"].mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Start(ctx) }()

	select {
	case <-calls:
	case <-time.After(2 * time.Second):
		t.Fatal("Start never fetched")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after cancel")
	}
	if n := providers["pool"].count(); n < 1 {
		t.Fatalf("provider calls = %d, want >= 1", n)
	}
}

func TestConcurrentPostureFetchSnapshots(t *testing.T) {
	ctx := context.Background()
	r, _, providers := newTestRegistry(t, "a", "b")
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			switch i % 3 {
			case 0:
				r.Posture("a")
				r.Posture("b")
			case 1:
				providers["a"].set(float64(i%101), nil)
				_ = r.Fetch(ctx)
			case 2:
				_ = r.Snapshots()
			}
		}(i)
	}
	wg.Wait()
	for _, id := range []string{"a", "b"} {
		if p, ok := r.Posture(id); !ok {
			t.Fatalf("Posture(%q) ok = false", id)
		} else if p.State != StateAvailable && p.State != StateBlocked {
			t.Fatalf("Posture(%q) state = %s, want available or blocked", id, p.State)
		}
	}
}

// TestFetchFailureReasonVocabulary pins the fetchOne error-to-reason mapping
// for the classification sentinels an adapter may return (#982): a stale
// observation, a malformed observation, and any plain failure each land on
// their closed-vocabulary reason with a fail-closed unknown state.
func TestFetchFailureReasonVocabulary(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name       string
		err        error
		wantReason string
	}{
		{"stale observation", ErrStaleObservation, ReasonStale},
		{"invalid observation", fmt.Errorf("%w: sample value outside [0,100]", ErrInvalid), ReasonInvalid},
		{"plain provider error", errors.New("connection reset"), ReasonProviderError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, _, providers := newTestRegistry(t, "pool")
			providers["pool"].set(0, tc.err)
			if err := r.Fetch(ctx); err == nil {
				t.Fatal("Fetch error = nil, want provider failure")
			}
			p, ok := r.Posture("pool")
			if !ok {
				t.Fatal("Posture(pool) ok = false, want true")
			}
			if p.State != StateUnknown {
				t.Fatalf("state = %s, want %s", p.State, StateUnknown)
			}
			if p.Reason != tc.wantReason {
				t.Fatalf("reason = %s, want %s", p.Reason, tc.wantReason)
			}
		})
	}
}

// TestObservationResetReachesPosture pins that the reset semantics a provider
// states ride the observation contract into the posture, and that a later
// fetch failure keeps them: the last known reset outlives the latest failed
// read, like the remaining percentage it accompanies.
func TestObservationResetReachesPosture(t *testing.T) {
	ctx := context.Background()
	r, _, providers := newTestRegistry(t, "pool")
	resetAt := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	providers["pool"].set(80, nil)
	providers["pool"].setReset(resetAt, ResetCycleMonthly)
	if err := r.Fetch(ctx); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	p, _ := r.Posture("pool")
	if !p.ResetAt.Equal(resetAt) {
		t.Fatalf("ResetAt = %v, want %v", p.ResetAt, resetAt)
	}
	if p.ResetCycle != ResetCycleMonthly {
		t.Fatalf("ResetCycle = %q, want %q", p.ResetCycle, ResetCycleMonthly)
	}
	providers["pool"].set(0, errors.New("transport down"))
	if err := r.Fetch(ctx); err == nil {
		t.Fatal("Fetch error = nil, want provider error")
	}
	p, _ = r.Posture("pool")
	if !p.ResetAt.Equal(resetAt) || p.ResetCycle != ResetCycleMonthly {
		t.Fatalf("posture after a failed fetch = %v/%q, want the retained %v/%q", p.ResetAt, p.ResetCycle, resetAt, ResetCycleMonthly)
	}
}

func TestIssueExampleSlotAvailability(t *testing.T) {
	// Capacity 10 at a 70% ceiling is 7 usable slots; 3 active, 1 queued,
	// and 1 reserved leaves 2 starts.
	policy := SlotPolicy{EngineCapacity: 10, CeilingPercent: percent(70), ReservedSlots: 1}
	if got := policy.UsableSlots(); got != 7 {
		t.Fatalf("UsableSlots = %d, want 7", got)
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got := policy.Calculate(SlotSample{ID: "s1", ObservedAt: now, Active: 3, Queued: 1}, 0, now, time.Minute)
	if got.Available != 2 || got.State != StateAvailable || got.Reason != ReasonWithinCeiling {
		t.Fatalf("Calculate = %+v, want Available 2 %s/%s", got, StateAvailable, ReasonWithinCeiling)
	}
}

func TestCheckConfigSlotPolicyValidation(t *testing.T) {
	base := func() CheckConfig {
		cfg := testCheck("pool")
		cfg.EngineCapacity = 10
		cfg.EngineCeilingPercent = percent(70)
		cfg.ReservedSlots = 1
		return cfg
	}
	for _, tc := range []struct {
		name   string
		mutate func(*CheckConfig)
		want   string
	}{
		{"negative capacity", func(c *CheckConfig) { c.EngineCapacity = -1 }, "engineCapacity"},
		{"ceiling of zero", func(c *CheckConfig) { c.EngineCeilingPercent = percent(0) }, "engineCeilingPercent"},
		{"ceiling above 100", func(c *CheckConfig) { c.EngineCeilingPercent = percent(101) }, "engineCeilingPercent"},
		{"ceiling without capacity", func(c *CheckConfig) { c.EngineCapacity = 0; c.ReservedSlots = 0 }, "engineCapacity"},
		{"reservation without capacity", func(c *CheckConfig) { c.EngineCapacity = 0; c.EngineCeilingPercent = nil }, "engineCapacity"},
		{"negative reservation", func(c *CheckConfig) { c.ReservedSlots = -1 }, "reservedSlots"},
		{"reservation above capacity", func(c *CheckConfig) { c.ReservedSlots = 11 }, "reservedSlots"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base()
			tc.mutate(&cfg)
			if err := ValidateCheck(&cfg); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ValidateCheck error = %v, want containing %q", err, tc.want)
			}
		})
	}
}

func TestFetchIngestsSlotSamples(t *testing.T) {
	clock := newFakeClock()
	provider := &fakeProvider{remaining: 90}
	provider.setSlot(SlotSample{ID: "pool@1", ObservedAt: clock.Now(), Active: 2, Queued: 0}, nil)
	ceiling := 80.0
	cfg := testCheck("pool")
	cfg.EngineCapacity = 6
	cfg.EngineCeilingPercent = &ceiling
	r, err := New([]CheckConfig{cfg}, testOptions(clock, map[string]*fakeProvider{"pool": provider}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, ok := r.SlotAvailability("pool"); !ok {
		t.Fatal("SlotAvailability before fetch ok = false, want slot-configured")
	}
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	avail, ok := r.SlotAvailability("pool")
	if !ok {
		t.Fatal("SlotAvailability ok = false, want slot-configured")
	}
	if avail.State != StateAvailable || avail.Available != 2 {
		t.Fatalf("availability = %+v, want available with 2 starts (usable 4 minus active 2)", avail)
	}
}

func TestFetchDiscoversCapacity(t *testing.T) {
	clock := newFakeClock()
	provider := &fakeProvider{remaining: 90}
	provider.setCapacity(6, nil)
	provider.setSlot(SlotSample{ID: "pool@1", ObservedAt: clock.Now(), Active: 2, Queued: 0}, nil)
	ceiling := 80.0
	cfg := CheckConfig{
		CapacityID:           "pool",
		ProviderName:         ProviderPrometheus,
		Query:                "up",
		BaseURL:              "http://prom.example:9090",
		MaxSampleAgeSeconds:  3600,
		EngineCeilingPercent: &ceiling,
		SlotQuery:            "slot-q",
		SlotCapacityURL:      "http://engine:8080/props",
	}
	r, err := New([]CheckConfig{cfg}, testOptions(clock, map[string]*fakeProvider{"pool": provider}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// A configured discovery source counts as slot-configured before
	// its first success, so admission fails closed on unknown.
	avail, ok := r.SlotAvailability("pool")
	if !ok || avail.State != StateUnknown {
		t.Fatalf("pre-discovery availability = %+v, ok %v, want unknown", avail, ok)
	}
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	avail, ok = r.SlotAvailability("pool")
	if !ok {
		t.Fatal("SlotAvailability ok = false, want discovered")
	}
	if avail.State != StateAvailable || avail.Available != 2 || avail.UsableSlots != 4 {
		t.Fatalf("availability = %+v, want available, usable 4, available 2 from discovered capacity 6 at an 80 ceiling", avail)
	}
}

func TestFetchSlotErrorInvalidatesRetainedSample(t *testing.T) {
	clock := newFakeClock()
	provider := &fakeProvider{remaining: 90}
	ceiling := 80.0
	cfg := testCheck("pool")
	cfg.EngineCapacity = 6
	cfg.EngineCeilingPercent = &ceiling
	r, err := New([]CheckConfig{cfg}, testOptions(clock, map[string]*fakeProvider{"pool": provider}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	provider.setSlot(SlotSample{ID: "pool@1", ObservedAt: clock.Now(), Active: 0, Queued: 0}, nil)
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if avail, _ := r.SlotAvailability("pool"); avail.State != StateAvailable {
		t.Fatalf("availability = %+v, want available after a good sample", avail)
	}
	provider.setSlot(SlotSample{}, errors.New("boom"))
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if avail, _ := r.SlotAvailability("pool"); avail.State != StateUnknown {
		t.Fatalf("availability = %+v, want unknown after a slot fetch error", avail)
	}
}

func TestFetchSlotFailureLeavesAvailabilityUnknown(t *testing.T) {
	clock := newFakeClock()
	provider := &fakeProvider{remaining: 90}
	provider.setSlot(SlotSample{}, errors.New("boom"))
	cfg := testCheck("pool")
	cfg.EngineCapacity = 6
	r, err := New([]CheckConfig{cfg}, testOptions(clock, map[string]*fakeProvider{"pool": provider}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := r.Fetch(context.Background()); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	avail, _ := r.SlotAvailability("pool")
	if avail.State != StateUnknown {
		t.Fatalf("availability = %+v, want unknown after a slot fetch failure", avail)
	}
}
