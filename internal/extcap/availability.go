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
	if sample.ID == "" || sample.Active < 0 || sample.Queued < 0 || unseenReservations < 0 {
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
	if usable == 0 {
		out.Reason = ReasonNoEngineCapacity
		return out
	}
	if maxAge > 0 && age > maxAge {
		out.Reason = ReasonStale
		return out
	}
	available := usable - reserved - sample.Active - sample.Queued - unseenReservations
	if available < 0 {
		available = 0
	}
	out.Available = available
	if available > 0 {
		out.State, out.Reason = StateAvailable, ReasonWithinCeiling
	} else {
		out.State, out.Reason = StateBlocked, ReasonCeilingExhausted
	}
	return out
}

func sampleAge(now, observedAt time.Time) time.Duration {
	if !now.After(observedAt) {
		return 0
	}
	return now.Sub(observedAt)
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
	outstanding   map[string]bool
	seenSampleIDs map[string]bool
	last          *SlotSample
	lastVisible   map[string]bool
}

func NewSlotTracker(capacityID string, policy SlotPolicy, maxAge time.Duration) *SlotTracker {
	return &SlotTracker{
		capacityID:    capacityID,
		policy:        policy,
		maxAge:        maxAge,
		outstanding:   make(map[string]bool),
		seenSampleIDs: make(map[string]bool),
	}
}

// SlotTracker builds a tracker for the check's slot policy.
func (cfg CheckConfig) SlotTracker(maxAge time.Duration) *SlotTracker {
	return NewSlotTracker(cfg.CapacityID, cfg.SlotPolicy(), maxAge)
}

func (t *SlotTracker) Reserve(id string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.policy.UsableSlots() == 0 {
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
	if t.policy.UsableSlots() == 0 {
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
	if t.policy.UsableSlots() == 0 {
		return ErrNoEngineCapacity
	}
	seenVisible := make(map[string]bool, len(sample.VisibleReservationIDs))
	for _, id := range sample.VisibleReservationIDs {
		if seenVisible[id] {
			return ErrInvalidSample
		}
		seenVisible[id] = true
	}
	if sample.ID == "" || sample.ObservedAt.IsZero() || sample.Active < 0 || sample.Queued < 0 {
		return ErrInvalidSample
	}
	if t.seenSampleIDs[sample.ID] {
		return ErrDuplicateSample
	}
	if t.last != nil && !sample.ObservedAt.After(t.last.ObservedAt) {
		return ErrStaleSample
	}
	stored := sample
	stored.VisibleReservationIDs = append([]string(nil), sample.VisibleReservationIDs...)
	t.seenSampleIDs[sample.ID] = true
	t.last = &stored
	t.lastVisible = seenVisible
	return nil
}

func (t *SlotTracker) Availability(now time.Time) SlotAvailability {
	t.mu.Lock()
	defer t.mu.Unlock()
	var result SlotAvailability
	if t.last == nil {
		result = t.policy.Calculate(SlotSample{}, len(t.outstanding), now, t.maxAge)
	} else {
		unseen := 0
		for id := range t.outstanding {
			if !t.lastVisible[id] {
				unseen++
			}
		}
		result = t.policy.Calculate(*t.last, unseen, now, t.maxAge)
	}
	result.CapacityID = t.capacityID
	return result
}
