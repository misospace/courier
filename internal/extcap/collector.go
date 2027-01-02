package extcap

import (
	"github.com/prometheus/client_golang/prometheus"
)

var (
	postureDesc = prometheus.NewDesc(
		"courier_external_capacity_posture",
		"1 for the current posture state of each configured external capacity identity and 0 for the other two states of the closed vocabulary; exactly one state is 1 per identity.",
		[]string{"capacity_id", "state"},
		nil,
	)
	remainingDesc = prometheus.NewDesc(
		"courier_external_capacity_remaining_percent",
		"Folded remaining percentage of the latest successful observation; emitted only while the posture is available or blocked.",
		[]string{"capacity_id"},
		nil,
	)
	observedAgeDesc = prometheus.NewDesc(
		"courier_external_capacity_observed_age_seconds",
		"Seconds since the latest successful observation; absent until one exists.",
		[]string{"capacity_id"},
		nil,
	)
	blockedDesc = prometheus.NewDesc(
		"courier_external_capacity_blocked_seconds",
		"Seconds the identity has been in a non-available posture; emitted only while non-available since a real observation.",
		[]string{"capacity_id"},
		nil,
	)
	slotStateDesc = prometheus.NewDesc(
		"courier_external_capacity_slot_state",
		"1 for the current slot availability state of each slot-configured identity and 0 for the other two states of the closed vocabulary; exactly one state is 1 per identity.",
		[]string{"capacity_id", "state"},
		nil,
	)
	slotReasonDesc = prometheus.NewDesc(
		"courier_external_capacity_slot_reason",
		"1 on the current limiting reason of the slot availability, from the closed slot-reason vocabulary.",
		[]string{"capacity_id", "reason"},
		nil,
	)
	slotUsableDesc = prometheus.NewDesc(
		"courier_external_capacity_slot_usable_slots",
		"Floored usable ceiling share of the engine capacity configured for the identity.",
		[]string{"capacity_id"},
		nil,
	)
	slotAvailableDesc = prometheus.NewDesc(
		"courier_external_capacity_slot_available_starts",
		"Available inference starts from the latest slot observation; emitted only while the slot state is available or blocked.",
		[]string{"capacity_id"},
		nil,
	)
	slotActiveDesc = prometheus.NewDesc(
		"courier_external_capacity_slot_active",
		"Active requests in the retained slot sample; absent until a sample is retained.",
		[]string{"capacity_id"},
		nil,
	)
	slotQueuedDesc = prometheus.NewDesc(
		"courier_external_capacity_slot_queued",
		"Queued requests in the retained slot sample; absent until a sample is retained.",
		[]string{"capacity_id"},
		nil,
	)
	slotUnseenDesc = prometheus.NewDesc(
		"courier_external_capacity_slot_unseen_reservations",
		"Outstanding reservations not visible in the retained slot sample; absent until a sample is retained.",
		[]string{"capacity_id"},
		nil,
	)
	slotSampleAgeDesc = prometheus.NewDesc(
		"courier_external_capacity_slot_sample_age_seconds",
		"Seconds since the retained slot sample was observed; absent until a sample is retained.",
		[]string{"capacity_id"},
		nil,
	)
)

// postureStates is the closed state vocabulary emitted by the posture and
// slot families; every scrape publishes all three per identity, mirroring
// internal/source pausedCollector.
var postureStates = []State{StateAvailable, StateBlocked, StateUnknown}

// collector publishes the external capacity gauge families from one Registry.
// Each scrape takes a single consistent snapshot under the registry lock, so
// a scrape never sees a half-applied posture transition.
type collector struct {
	r *Registry
}

// NewCollector builds the external capacity collector for r.
func NewCollector(r *Registry) prometheus.Collector {
	return &collector{r: r}
}

// Describe implements prometheus.Collector.
func (c *collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- postureDesc
	ch <- remainingDesc
	ch <- observedAgeDesc
	ch <- blockedDesc
	ch <- slotStateDesc
	ch <- slotReasonDesc
	ch <- slotUsableDesc
	ch <- slotAvailableDesc
	ch <- slotActiveDesc
	ch <- slotQueuedDesc
	ch <- slotUnseenDesc
	ch <- slotSampleAgeDesc
}

// Collect implements prometheus.Collector.
func (c *collector) Collect(ch chan<- prometheus.Metric) {
	snapshots, now := c.r.collectSnapshot()
	for _, snap := range snapshots {
		id := snap.CapacityID
		for _, state := range postureStates {
			value := 0.0
			if snap.Posture.State == state {
				value = 1
			}
			ch <- prometheus.MustNewConstMetric(postureDesc, prometheus.GaugeValue, value, id, string(state))
		}
		if snap.Posture.State != StateUnknown {
			ch <- prometheus.MustNewConstMetric(remainingDesc, prometheus.GaugeValue, snap.Posture.RemainingPercent, id)
		}
		if !snap.Posture.ObservedAt.IsZero() {
			ch <- prometheus.MustNewConstMetric(observedAgeDesc, prometheus.GaugeValue, now.Sub(snap.Posture.ObservedAt).Seconds(), id)
		}
		if snap.Posture.State != StateAvailable && !snap.Posture.BlockedSince.IsZero() {
			ch <- prometheus.MustNewConstMetric(blockedDesc, prometheus.GaugeValue, now.Sub(snap.Posture.BlockedSince).Seconds(), id)
		}
		if !snap.SlotConfigured {
			continue
		}
		av := snap.Availability
		for _, state := range postureStates {
			value := 0.0
			if av.State == state {
				value = 1
			}
			ch <- prometheus.MustNewConstMetric(slotStateDesc, prometheus.GaugeValue, value, id, string(state))
		}
		ch <- prometheus.MustNewConstMetric(slotReasonDesc, prometheus.GaugeValue, 1, id, av.Reason)
		ch <- prometheus.MustNewConstMetric(slotUsableDesc, prometheus.GaugeValue, float64(av.UsableSlots), id)
		if av.State != StateUnknown {
			ch <- prometheus.MustNewConstMetric(slotAvailableDesc, prometheus.GaugeValue, float64(av.Available), id)
		}
		if av.SampleID != "" {
			ch <- prometheus.MustNewConstMetric(slotActiveDesc, prometheus.GaugeValue, float64(av.Active), id)
			ch <- prometheus.MustNewConstMetric(slotQueuedDesc, prometheus.GaugeValue, float64(av.Queued), id)
			ch <- prometheus.MustNewConstMetric(slotUnseenDesc, prometheus.GaugeValue, float64(av.OutstandingReservations), id)
			ch <- prometheus.MustNewConstMetric(slotSampleAgeDesc, prometheus.GaugeValue, av.SampleAge.Seconds(), id)
		}
	}
}
