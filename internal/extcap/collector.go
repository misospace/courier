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
)

// postureStates is the closed posture vocabulary emitted by the posture
// family; every scrape publishes all three per identity, mirroring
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
	}
}
