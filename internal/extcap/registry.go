package extcap

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/log"
)

// ErrInvalid classifies a provider failure as a malformed observation (the
// response parsed but carried an unexpected model set) rather than a
// transport/provider failure; Registry maps it to ReasonInvalid.
var ErrInvalid = errors.New("extcap: invalid provider observation")

// ErrStaleObservation classifies a provider failure as a well-formed but too
// old reading — the response parsed and carried a usable single result whose
// own timestamp is older than the check's freshness bound, the shape of a
// cached or replayed document. Registry maps it to ReasonStale, the same
// reason an in-band observation ages out on Courier's own clock, so an aged
// document fails closed as stale rather than as a transport error (#982). A
// stalled backend pipeline is not this path: a provider reports it with no
// usable result, which Registry maps to ReasonInvalid. Any provider may
// return it; nothing about it is engine-specific.
var ErrStaleObservation = errors.New("extcap: stale provider observation")

// runtimeCheck is one check plus its mutable observation state, guarded by
// Registry.mu.
type runtimeCheck struct {
	cfg          CheckConfig
	provider     Provider
	now          func() time.Time
	availability *SlotTracker

	available    bool
	blockedSince time.Time
	remaining    float64
	observedAt   time.Time
	freshUntil   time.Time
	resetAt      time.Time
	resetCycle   string
	// lastFailure is the closed-vocabulary reason of the latest fetch
	// failure; "" means the latest fetch succeeded.
	lastFailure string
}

// New builds a Registry: each check is validated/defaulted, then its provider
// is constructed via opts.NewProvider or the builtin adapter.
func New(checks []CheckConfig, opts Options) (*Registry, error) {
	if len(checks) == 0 {
		return nil, errors.New("extcap: at least one check is required")
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	client := opts.HTTPClient
	if client == nil {
		client = NewHTTPClient()
	}
	r := &Registry{checks: make([]runtimeCheck, 0, len(checks))}
	seen := make(map[string]bool, len(checks))
	for i := range checks {
		cfg := checks[i]
		if err := ValidateCheck(&cfg); err != nil {
			return nil, err
		}
		if seen[cfg.CapacityID] {
			return nil, fmt.Errorf("extcap: duplicate capacityID %q", cfg.CapacityID)
		}
		seen[cfg.CapacityID] = true
		provider, err := buildProvider(cfg, client, opts)
		if err != nil {
			return nil, err
		}
		r.checks = append(r.checks, runtimeCheck{cfg: cfg, provider: provider, now: now, availability: cfg.SlotTrackerWithClock(stalenessTTL(cfg), now)})
	}
	return r, nil
}

func buildProvider(cfg CheckConfig, client *http.Client, opts Options) (Provider, error) {
	if opts.NewProvider != nil {
		return opts.NewProvider(cfg, client, opts.LookupToken)
	}
	spec, ok := builtinProviders[cfg.ProviderName]
	if !ok {
		return nil, fmt.Errorf("check %q: unknown provider %q", cfg.CapacityID, cfg.ProviderName)
	}
	return spec.newProvider(cfg, client, opts.LookupToken)
}

// Posture answers the admission posture for one capacity identity; ok=false
// means no check is configured and gates treat the identity as unrestricted.
func (r *Registry) Posture(capacityID string) (Posture, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rc := r.lookupLocked(capacityID)
	if rc == nil {
		return Posture{}, false
	}
	return r.postureLocked(rc, rc.now()), true
}

// Availability answers the slot availability for one capacity identity; ok=false means no check is configured.
func (r *Registry) Availability(capacityID string) (SlotAvailability, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rc := r.lookupLocked(capacityID)
	if rc == nil {
		return SlotAvailability{}, false
	}
	if rc.availability == nil {
		return SlotAvailability{}, true
	}
	return rc.availability.Availability(rc.now()), true
}

// IngestSlotSample records a slot sample for one capacity identity.
func (r *Registry) IngestSlotSample(capacityID string, sample SlotSample) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	rc := r.lookupLocked(capacityID)
	if rc == nil || rc.availability == nil {
		return fmt.Errorf("extcap: unknown capacityID %q", capacityID)
	}
	return rc.availability.Ingest(sample)
}

// SlotAvailability answers the slot availability for one capacity identity;
// ok=false means the check configures no slot policy, so the identity is
// gated on its percent posture alone. A check that configures a capacity
// discovery source counts as slot-configured before its first successful
// discovery, so a failed discovery yields unknown rather than falling back
// to the percent posture. It is the admission gate's slot seam: the same
// availability the snapshots and metrics expose.
func (r *Registry) SlotAvailability(capacityID string) (SlotAvailability, bool) {
	return r.SlotAvailabilityExcluding(capacityID, "")
}

// SlotAvailabilityExcluding reports the availability as if one reservation
// did not exist, so a Claimed run's gate recheck does not treat its own
// reservation as competing demand.
func (r *Registry) SlotAvailabilityExcluding(capacityID, excludeReservationID string) (SlotAvailability, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rc := r.lookupLocked(capacityID)
	if rc == nil || rc.availability == nil || (!rc.availability.Configured() && rc.cfg.SlotCapacityURL == "") {
		return SlotAvailability{}, false
	}
	return rc.availability.AvailabilityExcluding(rc.now(), excludeReservationID), true
}

// AdmitSlot records a reservation only when a start is currently available,
// atomically under the tracker lock, so two concurrent admissions cannot
// both take the last start. Use it at the admission decision; ReserveSlot
// only records an already-admitted start.
func (r *Registry) AdmitSlot(capacityID, reservationID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	rc := r.lookupLocked(capacityID)
	if rc == nil || rc.availability == nil {
		return fmt.Errorf("extcap: unknown capacityID %q", capacityID)
	}
	return rc.availability.Admit(reservationID)
}

// ReserveSlot records an outstanding reservation for one capacity identity.
func (r *Registry) ReserveSlot(capacityID, reservationID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	rc := r.lookupLocked(capacityID)
	if rc == nil || rc.availability == nil {
		return fmt.Errorf("extcap: unknown capacityID %q", capacityID)
	}
	return rc.availability.Reserve(reservationID)
}

// ReleaseSlot clears an outstanding reservation for one capacity identity.
func (r *Registry) ReleaseSlot(capacityID, reservationID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	rc := r.lookupLocked(capacityID)
	if rc == nil || rc.availability == nil {
		return fmt.Errorf("extcap: unknown capacityID %q", capacityID)
	}
	return rc.availability.Release(reservationID)
}

// Snapshots returns one entry per check sorted by capacityID.
func (r *Registry) Snapshots() []Snapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.snapshotsLocked(r.nowLocked()())
}

// Fetch runs one pass over every check with a per-check timeout context,
// folds each result, and returns the joined fetch errors; a failure updates
// state fail-closed and never aborts the pass.
func (r *Registry) Fetch(ctx context.Context) error {
	var errs []error
	for i := range r.checks {
		if err := r.fetchOne(ctx, &r.checks[i]); err != nil {
			errs = append(errs, fmt.Errorf("capacity %q: %w", r.checks[i].cfg.CapacityID, err))
		}
	}
	return errors.Join(errs...)
}

// Start runs one poller goroutine per check — immediate fetch, then on the
// poll interval until ctx ends — and blocks until all pollers exit. Fetch
// failures are logged and never abort the loop.
func (r *Registry) Start(ctx context.Context) error {
	var wg sync.WaitGroup
	for i := range r.checks {
		wg.Add(1)
		go func(rc *runtimeCheck) {
			defer wg.Done()
			interval := time.Duration(*rc.cfg.PollIntervalSeconds) * time.Second
			for {
				_ = r.fetchOne(ctx, rc)
				timer := time.NewTimer(interval)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
			}
		}(&r.checks[i])
	}
	wg.Wait()
	return nil
}

// NeedLeaderElection reports that the pollers run on every replica, not just
// the leader: the read API and metrics serve on every replica and must see a
// live posture, and a provider fetch is a side-effect-free read.
func (r *Registry) NeedLeaderElection() bool { return false }

func (r *Registry) fetchOne(ctx context.Context, rc *runtimeCheck) error {
	callCtx, cancel := context.WithTimeout(ctx, time.Duration(*rc.cfg.TimeoutSeconds)*time.Second)
	defer cancel()
	observation, err := rc.provider.Observe(callCtx)

	logger := log.FromContext(ctx)
	// Capacity discovery runs before the slot fetch so a first poll
	// ingests against the discovered policy; a failed discovery keeps
	// the last discovered capacity, and an explicit engineCapacity
	// overrides discovery entirely.
	if rc.cfg.EngineCapacity == 0 {
		if co, ok := rc.provider.(CapacityObserver); ok {
			if capacity, discErr := co.ObserveCapacity(callCtx); discErr != nil {
				logger.V(1).Info("external capacity discovery failed", "capacityID", rc.cfg.CapacityID, "provider", rc.cfg.ProviderName, "reason", "provider-error")
			} else {
				rc.availability.SetCapacity(capacity)
			}
		}
	}
	// A slot producer feeds the tracker independently of the percent
	// fold: a slot fetch failure ingests nothing and ages availability
	// fail-closed, and a percent failure never suppresses a good sample.
	var slotSample SlotSample
	var slotSampleOK bool
	if so, ok := rc.provider.(SlotObserver); ok {
		if sample, slotErr := so.ObserveSlots(callCtx); slotErr != nil {
			logger.V(1).Info("external capacity slot fetch failed", "capacityID", rc.cfg.CapacityID, "provider", rc.cfg.ProviderName, "reason", "provider-error")
			// A failed fetch is an invalid observation: drop the retained
			// sample rather than expose its counts as fresh.
			rc.availability.Invalidate()
		} else {
			slotSample, slotSampleOK = sample, true
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if slotSampleOK {
		if ingestErr := rc.availability.Ingest(slotSample); ingestErr != nil {
			logger.V(1).Info("external capacity slot sample rejected", "capacityID", rc.cfg.CapacityID, "reason", ingestErr.Error())
		}
	}
	now := rc.now()
	before := r.postureLocked(rc, now)
	if err != nil {
		switch {
		case errors.Is(err, ErrInvalid):
			rc.lastFailure = ReasonInvalid
		case errors.Is(err, ErrStaleObservation):
			rc.lastFailure = ReasonStale
		default:
			rc.lastFailure = ReasonProviderError
		}
		// Only the closed-vocabulary reason is logged: transport and
		// provider error strings can quote URLs that carry credentials.
		logger.V(1).Info("external capacity fetch failed", "capacityID", rc.cfg.CapacityID, "provider", rc.cfg.ProviderName, "reason", rc.lastFailure)
	} else {
		// The fold forgets available across a fetch failure, a TTL gap, or a
		// provider-stated expiry: release from fail-closed requires a reading
		// at or above resumeAtPercent, never a retained bit plus an in-band one.
		continuous := rc.lastFailure == "" &&
			now.Sub(rc.observedAt) <= stalenessTTL(rc.cfg) &&
			(rc.freshUntil.IsZero() || !now.After(rc.freshUntil))
		decision := rc.available && continuous
		switch {
		case observation.RemainingPercent <= *rc.cfg.BlockAtPercent:
			decision = false
		case observation.RemainingPercent >= *rc.cfg.ResumeAtPercent:
			decision = true
		}
		rc.available = decision
		rc.remaining = observation.RemainingPercent
		rc.observedAt = now
		rc.freshUntil = observation.FreshUntil
		rc.resetAt = observation.ResetAt
		rc.resetCycle = observation.ResetCycle
		rc.lastFailure = ""
	}
	after := r.postureLocked(rc, now)
	if after.State != before.State {
		logger.Info("external capacity posture changed", "capacityID", rc.cfg.CapacityID, "from", before.State, "to", after.State, "reason", after.Reason)
	}
	return err
}

// postureLocked folds time-dependent staleness into the posture and dates the
// current non-available hold the first time a real observation finds it held.
func (r *Registry) postureLocked(rc *runtimeCheck, now time.Time) Posture {
	p := Posture{
		State:            StateUnknown,
		RemainingPercent: rc.remaining,
		ObservedAt:       rc.observedAt,
		BlockedSince:     rc.blockedSince,
		ResetAt:          rc.resetAt,
		ResetCycle:       rc.resetCycle,
	}
	switch {
	case rc.lastFailure != "":
		p.Reason = rc.lastFailure
	case rc.observedAt.IsZero():
		p.Reason = ReasonNeverObserved
	case now.Sub(rc.observedAt) > stalenessTTL(rc.cfg) || (!rc.freshUntil.IsZero() && now.After(rc.freshUntil)):
		p.Reason = ReasonStale
	case rc.available:
		p.State = StateAvailable
		p.Reason = ReasonWithinThreshold
	default:
		p.State = StateBlocked
		p.Reason = ReasonBelowBlock
		if rc.remaining > *rc.cfg.BlockAtPercent {
			p.Reason = ReasonBelowResume
		}
	}
	if p.State == StateAvailable {
		rc.blockedSince = time.Time{}
		p.BlockedSince = time.Time{}
	} else if rc.blockedSince.IsZero() && (!rc.observedAt.IsZero() || rc.lastFailure != "") {
		// Begin the hold the first time a real observation (a reading or a
		// fetch failure) finds the identity non-available: an identity that
		// was blocked at startup is dated at its first check. The pristine
		// never-observed state is never dated — there is no evidence to age.
		rc.blockedSince = now
		p.BlockedSince = now
	}
	return p
}

func (r *Registry) snapshotsLocked(now time.Time) []Snapshot {
	snapshots := make([]Snapshot, 0, len(r.checks))
	for i := range r.checks {
		rc := &r.checks[i]
		var availability SlotAvailability
		if rc.availability != nil {
			availability = rc.availability.Availability(now)
		}
		snapshots = append(snapshots, Snapshot{
			CapacityID:     rc.cfg.CapacityID,
			Provider:       rc.cfg.ProviderName,
			ModelName:      rc.cfg.ModelName,
			BlockAt:        *rc.cfg.BlockAtPercent,
			ResumeAt:       *rc.cfg.ResumeAtPercent,
			Posture:        r.postureLocked(rc, now),
			Availability:   availability,
			SlotConfigured: rc.availability != nil && (rc.availability.Configured() || rc.cfg.SlotCapacityURL != ""),
		})
	}
	sort.Slice(snapshots, func(i, j int) bool {
		return snapshots[i].CapacityID < snapshots[j].CapacityID
	})
	return snapshots
}

// collectSnapshot takes one consistent snapshot with the registry clock, for
// the metrics collector's age computations.
func (r *Registry) collectSnapshot() ([]Snapshot, time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.nowLocked()()
	return r.snapshotsLocked(now), now
}

func (r *Registry) lookupLocked(capacityID string) *runtimeCheck {
	for i := range r.checks {
		if r.checks[i].cfg.CapacityID == capacityID {
			return &r.checks[i]
		}
	}
	return nil
}

func (r *Registry) nowLocked() func() time.Time {
	if len(r.checks) == 0 {
		return time.Now
	}
	return r.checks[0].now
}

func stalenessTTL(cfg CheckConfig) time.Duration {
	if cfg.MaxAgeSeconds != 0 {
		return time.Duration(cfg.MaxAgeSeconds) * time.Second
	}
	return StalenessTTLMultiplier * time.Duration(*cfg.PollIntervalSeconds) * time.Second
}
