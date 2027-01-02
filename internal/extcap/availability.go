package extcap

import (
	"errors"
	"sync"
	"time"
)

const (
	ReasonNoEngineCapacity = "no-engine-capacity"
	ReasonWithinCeiling    = "within-ceiling"
	ReasonCeilingExhausted = "ceiling-exhausted"
)

// SlotSample is one observation of a shared engine's active and queued counts.
type SlotSample struct {
	// ID is the observation identity; it must be unique per ingested sample.
	ID string
	// ObservedAt is when the counts were observed.
	ObservedAt time.Time
	// Active and Queued are the observed counts for the shared capacity.
	Active int
	Queued int
	// VisibleReservationIDs names reservations already included in Active or
	// Queued, so they are not deducted twice.
	VisibleReservationIDs []string
	// Aggregate marks counts that are engine-wide totals whose per-run
	// visibility cannot be attributed: the producer cannot say which of
	// its Active/Queued demand belongs to which reservation. An aggregate
	// sample must carry no VisibleReservationIDs, and Calculate deducts
	// max(Active+Queued, unseenReservations) instead of summing, so a
	// reservation already visible in the totals is not counted twice.
	Aggregate bool
}

// SlotAvailability is the computed slot view for one capacity identity.
type SlotAvailability struct {
	CapacityID    string
	State         State
	Reason        string
	Available     int
	UsableSlots   int
	ReservedSlots int
	Active        int
	Queued        int
	// OutstandingReservations counts outstanding reservations not visible in
	// the current sample: the unseen deduction.
	OutstandingReservations int
	SampleID                string
	ObservedAt              time.Time
	SampleAge               time.Duration
}

// Calculate computes availability from a sample; the caller sets CapacityID
// on the result.
func (p SlotPolicy) Calculate(sample SlotSample, unseenReservations int, now time.Time, maxAge time.Duration) SlotAvailability {
	reserved := p.ReservedSlots
	if reserved < 0 {
		reserved = 0
	}
	usable := p.UsableSlots()
	if sample.ObservedAt.IsZero() {
		return SlotAvailability{State: StateUnknown, Reason: ReasonNeverObserved, UsableSlots: usable, ReservedSlots: reserved, OutstandingReservations: nonNegative(unseenReservations)}
	}
	age := sampleAge(now, sample.ObservedAt)
	if _, ok := visibleReservations(sample); !ok || unseenReservations < 0 || now.Before(sample.ObservedAt) {
		return SlotAvailability{
			State: StateUnknown, Reason: ReasonInvalid,
			UsableSlots: usable, ReservedSlots: reserved,
			SampleID: sample.ID, ObservedAt: sample.ObservedAt, SampleAge: age,
			Active: nonNegative(sample.Active), Queued: nonNegative(sample.Queued),
			OutstandingReservations: nonNegative(unseenReservations),
		}
	}
	out := SlotAvailability{
		State: StateUnknown, UsableSlots: usable, ReservedSlots: reserved,
		SampleID: sample.ID, ObservedAt: sample.ObservedAt, SampleAge: age,
		Active: sample.Active, Queued: sample.Queued, OutstandingReservations: unseenReservations,
	}
	if !p.hasEngineCapacity() {
		out.Reason = ReasonNoEngineCapacity
		return out
	}
	if maxAge > 0 && age > maxAge {
		out.Reason = ReasonStale
		return out
	}
	if usable == 0 {
		// A valid ceiling that floors to zero admits no starts: the
		// engine has capacity, but the ceiling exhausts it. Freshness
		// above decides first, so only a fresh sample reports the block.
		out.State, out.Reason = StateBlocked, ReasonCeilingExhausted
		return out
	}
	available := deduct(usable, reserved)
	if sample.Aggregate {
		// Aggregate totals cannot attribute demand to reservations, so
		// deduct the larger of observed demand and unseen reservations:
		// summing would double-count a reservation already visible in
		// the totals, and observed demand alone would miss starts not
		// yet visible in the engine counts.
		demand := sample.Active + sample.Queued
		if unseenReservations > demand {
			demand = unseenReservations
		}
		available = deduct(available, demand)
	} else {
		available = deduct(available, sample.Active)
		available = deduct(available, sample.Queued)
		available = deduct(available, unseenReservations)
	}
	out.Available = available
	if available > 0 {
		out.State, out.Reason = StateAvailable, ReasonWithinCeiling
	} else {
		out.State, out.Reason = StateBlocked, ReasonCeilingExhausted
	}
	return out
}

// visibleReservations checks the sample's intrinsic validity and returns the
// set of distinct visible reservation IDs. The boolean is false when the
// sample is invalid: an empty ID or zero timestamp, negative counts,
// duplicate visible IDs, or more visible IDs than Active and Queued can hold.
func visibleReservations(sample SlotSample) (map[string]bool, bool) {
	if sample.ID == "" || sample.ObservedAt.IsZero() || sample.Active < 0 || sample.Queued < 0 {
		return nil, false
	}
	if sample.Aggregate && len(sample.VisibleReservationIDs) > 0 {
		return nil, false
	}
	seen := make(map[string]bool, len(sample.VisibleReservationIDs))
	for _, id := range sample.VisibleReservationIDs {
		if seen[id] {
			return nil, false
		}
		seen[id] = true
	}
	// Every visible reservation claims a place in Active or Queued; more
	// distinct visible IDs than occupied slots cannot be a real observation.
	// Compared without summing, so extreme counts cannot overflow the bound.
	if len(seen) > sample.Active && len(seen)-sample.Active > sample.Queued {
		return nil, false
	}
	return seen, true
}

// sameSampleContent reports whether a duplicate carries the retained
// sample's occupancy and visible-reservation set, ignoring its timestamp.
func sameSampleContent(retained *SlotSample, retainedVisible map[string]bool, sample SlotSample, visible map[string]bool) bool {
	if retained == nil || retained.Active != sample.Active || retained.Queued != sample.Queued || len(retainedVisible) != len(visible) {
		return false
	}
	for id := range visible {
		if !retainedVisible[id] {
			return false
		}
	}
	return true
}

// dropConflictingEqualTime drops the retained sample when the incoming
// observation carries the same timestamp but disagrees with it: equally
// ordered observations that conflict make the view ambiguous, so neither
// side's counts may be reported. Agreeing observations and strictly older
// ones leave the retained sample in place.
func (t *SlotTracker) dropConflictingEqualTime(sample SlotSample, visible map[string]bool) {
	if t.last != nil && sample.ObservedAt.Equal(t.last.ObservedAt) &&
		!sameSampleContent(t.last, t.lastVisible, sample, visible) {
		t.last, t.lastVisible = nil, nil
	}
}

func sampleAge(now, observedAt time.Time) time.Duration {
	if !now.After(observedAt) {
		return 0
	}
	return now.Sub(observedAt)
}

// deduct subtracts v from available, clamping at zero without overflow:
// callers pass only non-negative deductions, so available never wraps.
func deduct(available, v int) int {
	if v >= available {
		return 0
	}
	return available - v
}

func nonNegative(v int) int {
	if v < 0 {
		return 0
	}
	return v
}

var (
	ErrNoEngineCapacity     = errors.New("extcap: no engine capacity")
	ErrInvalidReservation   = errors.New("extcap: invalid reservation")
	ErrDuplicateReservation = errors.New("extcap: duplicate reservation")
	ErrUnknownReservation   = errors.New("extcap: unknown reservation")
	ErrInvalidSample        = errors.New("extcap: invalid sample")
	ErrDuplicateSample      = errors.New("extcap: duplicate sample")
	ErrStaleSample          = errors.New("extcap: stale sample")
	// ErrCapacityExhausted reports an admission attempt against a
	// ceiling with no start available. Admit refuses it; Reserve,
	// which only records an already-admitted start, never does.
	ErrCapacityExhausted = errors.New("extcap: capacity exhausted")
)

// SlotTracker owns outstanding reservations and the latest accepted sample
// for one capacity identity.
//
// Exactly-once invariant: each outstanding reservation contributes exactly
// one deduction — via the sample's Active/Queued counts when visible in the
// sample, else via the unseen count — never both, never dropped while
// outstanding.
type SlotTracker struct {
	mu            sync.Mutex
	capacityID    string
	policy        SlotPolicy
	maxAge        time.Duration
	now           func() time.Time
	outstanding   map[string]bool
	seenSampleIDs map[string]bool
	last          *SlotSample
	lastVisible   map[string]bool
	// highWater is the ordering watermark: accepted samples must be newer
	// than it. It also advances past newer invalid observations that are
	// not future-dated, so samples an invalid observation superseded stay
	// rejected. A future-dated invalid observation cannot order present
	// samples and leaves it untouched, preserving recovery.
	highWater time.Time
	// discovered marks a capacity applied by SetCapacity rather than the
	// static policy; discoveredAt is when it was last confirmed. Only a
	// discovered capacity expires.
	discovered   bool
	discoveredAt time.Time
}

func NewSlotTracker(capacityID string, policy SlotPolicy, maxAge time.Duration) *SlotTracker {
	return NewSlotTrackerWithClock(capacityID, policy, maxAge, time.Now)
}

func NewSlotTrackerWithClock(capacityID string, policy SlotPolicy, maxAge time.Duration, now func() time.Time) *SlotTracker {
	if now == nil {
		now = time.Now
	}
	return &SlotTracker{
		capacityID:    capacityID,
		policy:        policy,
		maxAge:        maxAge,
		now:           now,
		outstanding:   make(map[string]bool),
		seenSampleIDs: make(map[string]bool),
	}
}

// Invalidate drops the retained sample so availability goes unknown
// instead of reusing old counts. The poller calls it when a slot fetch
// fails: an invalid or ambiguous reading must not leave the previous
// sample exposed as if it were fresh.
func (t *SlotTracker) Invalidate() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.last, t.lastVisible = nil, nil
}

// SetCapacity applies a discovered engine seat count to the policy. A
// non-positive value is ignored: a bad discovery must never clear a good
// capacity. The change takes effect on the next Availability calculation
// without dropping retained samples or reservations. A discovered capacity
// is fresh only for the tracker's maxAge: if discovery keeps failing, the
// capacity expires and availability goes unknown instead of trusting a
// stale engine size indefinitely.
func (t *SlotTracker) SetCapacity(capacity int) {
	if capacity <= 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.policy.EngineCapacity = capacity
	t.discovered = true
	t.discoveredAt = t.now()
}

// Configured reports whether the tracker has a usable engine capacity,
// static or discovered.
func (t *SlotTracker) Configured() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.policy.hasEngineCapacity()
}

// SlotTracker builds a tracker for the check's slot policy.
func (cfg CheckConfig) SlotTracker(maxAge time.Duration) *SlotTracker {
	return NewSlotTracker(cfg.CapacityID, cfg.SlotPolicy(), maxAge)
}

// SlotTrackerWithClock builds a tracker for the check's slot policy on the
// supplied clock, so future-dated samples are judged against the same
// clock as Availability.
func (cfg CheckConfig) SlotTrackerWithClock(maxAge time.Duration, now func() time.Time) *SlotTracker {
	return NewSlotTrackerWithClock(cfg.CapacityID, cfg.SlotPolicy(), maxAge, now)
}

func (t *SlotTracker) Reserve(id string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.policy.hasEngineCapacity() {
		return ErrNoEngineCapacity
	}
	if id == "" {
		return ErrInvalidReservation
	}
	if t.outstanding[id] {
		return ErrDuplicateReservation
	}
	t.outstanding[id] = true
	return nil
}

func (t *SlotTracker) Release(id string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.policy.hasEngineCapacity() {
		return ErrNoEngineCapacity
	}
	if id == "" {
		return ErrInvalidReservation
	}
	if !t.outstanding[id] {
		return ErrUnknownReservation
	}
	delete(t.outstanding, id)
	return nil
}

func (t *SlotTracker) Ingest(sample SlotSample) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.policy.hasEngineCapacity() {
		return ErrNoEngineCapacity
	}
	// A last sample dated ahead of the tracker clock cannot be trusted to
	// order later samples; drop it and floor the watermark at now so
	// samples stamped before the skew stay rejected while normally
	// timestamped samples recover from the next ingest.
	if t.highWater.After(t.now()) {
		t.last, t.lastVisible = nil, nil
		t.highWater = t.now()
	}
	newer := t.highWater.IsZero() || sample.ObservedAt.After(t.highWater)
	invalidate := func(err error) error {
		if newer {
			// A newer superseding observation invalidates the last good
			// one: drop it and advance the watermark so samples from
			// between stay rejected until something newer arrives. A
			// future-dated observation cannot order present samples, so
			// it leaves the watermark untouched to preserve recovery.
			t.last, t.lastVisible = nil, nil
			if !sample.ObservedAt.After(t.now()) {
				t.highWater = sample.ObservedAt
			}
		}
		return err
	}
	seenVisible, ok := visibleReservations(sample)
	if !ok || sample.ObservedAt.After(t.now()) {
		// An invalid observation stamped at the retained sample's time is
		// equally ordered with it: one of the two observations is wrong,
		// so the retained view is ambiguous and must not be reported.
		// Strictly older invalid observations stay stale and leave it in
		// place.
		if t.last != nil && sample.ObservedAt.Equal(t.last.ObservedAt) {
			t.last, t.lastVisible = nil, nil
		}
		return invalidate(ErrInvalidSample)
	}
	if t.seenSampleIDs[sample.ID] {
		if newer {
			// A newer observation reusing a retained ID violates ID
			// uniqueness even when its content agrees: the replay is
			// ambiguous, so drop the retained view and advance the
			// watermark past it.
			return invalidate(ErrDuplicateSample)
		}
		t.dropConflictingEqualTime(sample, seenVisible)
		return ErrDuplicateSample
	}
	if !newer {
		t.dropConflictingEqualTime(sample, seenVisible)
		return ErrStaleSample
	}
	stored := sample
	stored.VisibleReservationIDs = append([]string(nil), sample.VisibleReservationIDs...)
	t.seenSampleIDs[sample.ID] = true
	t.last = &stored
	t.lastVisible = seenVisible
	t.highWater = sample.ObservedAt
	return nil
}

// Availability returns the slot view at now. AvailabilityExcluding
// reports the same view as if one reservation did not exist, so a
// Claimed run's gate recheck does not treat its own reservation as
// competing demand.
func (t *SlotTracker) Availability(now time.Time) SlotAvailability {
	return t.AvailabilityExcluding(now, "")
}

func (t *SlotTracker) AvailabilityExcluding(now time.Time, excludeID string) SlotAvailability {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.availabilityExcludingLocked(now, excludeID)
}

// availabilityExcludingLocked computes the view as if excludeID did not
// exist: it drops that reservation from the unseen count and, when the
// retained sample already shows it in Active, from the observed demand
// too. The caller must hold t.mu.
func (t *SlotTracker) availabilityExcludingLocked(now time.Time, excludeID string) SlotAvailability {
	if t.discovered && now.Sub(t.discoveredAt) > t.maxAge {
		return SlotAvailability{
			CapacityID:              t.capacityID,
			State:                   StateUnknown,
			Reason:                  ReasonStale,
			UsableSlots:             t.policy.UsableSlots(),
			ReservedSlots:           nonNegative(t.policy.ReservedSlots),
			OutstandingReservations: len(t.outstanding),
		}
	}
	var result SlotAvailability
	if t.last == nil {
		unseen := len(t.outstanding)
		if excludeID != "" && t.outstanding[excludeID] {
			unseen--
		}
		result = t.policy.Calculate(SlotSample{}, unseen, now, t.maxAge)
	} else {
		unseen := 0
		for id := range t.outstanding {
			if id != excludeID && !t.lastVisible[id] {
				unseen++
			}
		}
		sample := *t.last
		if excludeID != "" && t.lastVisible[excludeID] {
			// Free exactly one occupied slot for the excluded reservation,
			// whichever bucket holds it, and drop its ID from the visible
			// set: keeping the ID while demand drops would make the copy
			// intrinsically invalid (more visible IDs than occupied slots).
			switch {
			case sample.Active > 0:
				sample.Active--
			case sample.Queued > 0:
				sample.Queued--
			}
			visible := make([]string, 0, len(sample.VisibleReservationIDs))
			for _, id := range sample.VisibleReservationIDs {
				if id != excludeID {
					visible = append(visible, id)
				}
			}
			sample.VisibleReservationIDs = visible
		}
		result = t.policy.Calculate(sample, unseen, now, t.maxAge)
	}
	result.CapacityID = t.capacityID
	return result
}

// Admit records a reservation only when a start is currently available,
// atomically under the tracker lock: the availability check and the
// recording cannot be interleaved with another admission, so two runs
// cannot both take the last start. A duplicate id reports
// ErrDuplicateReservation (already held); a ceiling with no start
// available fails with ErrCapacityExhausted.
func (t *SlotTracker) Admit(id string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.policy.hasEngineCapacity() {
		return ErrNoEngineCapacity
	}
	if id == "" {
		return ErrInvalidReservation
	}
	if t.outstanding[id] {
		return ErrDuplicateReservation
	}
	if t.availabilityExcludingLocked(t.now(), "").Available <= 0 {
		return ErrCapacityExhausted
	}
	t.outstanding[id] = true
	return nil
}
