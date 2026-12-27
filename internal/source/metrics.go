package source

import (
	"sort"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// DiscoverySkipReasons is the closed vocabulary of reasons the runner drops an
// offered item. The validation reasons name malformed items; duplicate names
// items absorbed by same-identity dedupe against a retained run. Tests
// reference this slice as the single source of truth.
var DiscoverySkipReasons = []string{"missing-id", "unsupported-mode", "invalid-ref", "duplicate"}

// DiscoveryPauseReasons is the closed vocabulary of reasons a poll is skipped
// before the source is called. capacity-cooldown was added by #327 after the
// design text was written, and external-capacity by #981; the vocabulary
// stays closed — new reasons require updating this slice, not free-form
// strings at emission sites.
var DiscoveryPauseReasons = []string{"lane-waiting", "lane-suspended", "lane-at-capacity", "capacity-cooldown", "external-capacity"}

// pausedDesc describes the paused-state gauge. The metric name, help text,
// and label set are the ones the gauge family has always published.
var pausedDesc = prometheus.NewDesc(
	"courier_source_discovery_paused",
	"1 while the binding is currently paused before calling the source, 0 otherwise; exactly one reason is 1 per paused binding.",
	[]string{"source", "lane", "queue", "agent", "reason"},
	nil,
)

// lastTransitionDesc describes the binding's last availability-state
// transition. It shares the paused collector's locked snapshot, so one scrape
// sees a binding's reason and transition time consistently.
var lastTransitionDesc = prometheus.NewDesc(
	"courier_source_last_transition_timestamp_seconds",
	"Unix time of the binding's last availability-state transition: pause reason change, pause-to-resume, or first observation.",
	[]string{"source", "lane", "queue", "agent"},
	nil,
)

// DiscoveryMetrics is the discovery and lane-capacity signal layer for one
// process (§3.2 of docs/observability-signals-and-health.md). Every emission
// method is nil-safe: a nil *DiscoveryMetrics is a no-op, so a Runner built
// without Metrics emits nothing and keeps its old behaviour. Only
// NewDiscoveryMetrics builds a usable value — the zero-value struct is not
// usable and panics on emission.
//
// A binding is identified by the (source, lane, queue, agent) quadruple every
// method takes: the configured source, the Courier LaneProfile, the source's
// queue lane, and the binding's source agent identity (empty for a legacy
// bare identity). The quadruple is what keeps sibling bindings — several
// Dispatch workers sharing one queue lane and LaneProfile under distinct
// agent names — on separate series instead of overwriting one another.
type DiscoveryMetrics struct {
	attempts     *prometheus.CounterVec
	successes    *prometheus.CounterVec
	failures     *prometheus.CounterVec
	offered      *prometheus.CounterVec
	skipped      *prometheus.CounterVec
	materialized *prometheus.CounterVec
	lastAttempt  *prometheus.GaugeVec
	lastSuccess  *prometheus.GaugeVec
	pausedTotal  *prometheus.CounterVec
	paused       *pausedCollector
	// Now is the metrics' time source for transition timestamps; nil means
	// time.Now. The paused collector consults it at call time, so a test can
	// pin the clock by setting Now after construction.
	Now func() time.Time
}

// NewDiscoveryMetrics builds and registers the discovery metrics on reg.
func NewDiscoveryMetrics(reg prometheus.Registerer) *DiscoveryMetrics {
	m := &DiscoveryMetrics{
		attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "courier_source_discovery_attempts_total",
			Help: "Polls that actually called the source; polls skipped for lane-waiting, suspension, cooldown, or capacity are not attempts.",
		}, []string{"source", "lane", "queue", "agent"}),
		successes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "courier_source_discovery_successes_total",
			Help: "Source calls that returned without error, including zero items, so an idle queue is observable as healthy.",
		}, []string{"source", "lane", "queue", "agent"}),
		failures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "courier_source_discovery_failures_total",
			Help: "Source calls that returned an error.",
		}, []string{"source", "lane", "queue", "agent"}),
		offered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "courier_source_items_offered_total",
			Help: "Items returned by discovery before core validation and dedupe.",
		}, []string{"source", "lane", "queue", "agent"}),
		skipped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "courier_source_discovery_skipped_total",
			Help: "Items dropped by runner validation or by same-identity dedupe, by reason.",
		}, []string{"source", "lane", "queue", "agent", "reason"}),
		materialized: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "courier_source_items_materialized_total",
			Help: "Items that became CoderRuns; dedupe and exclusions may make this smaller than items offered.",
		}, []string{"source", "lane", "queue", "agent"}),
		lastAttempt: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "courier_source_last_attempt_timestamp_seconds",
			Help: "Unix time of the last poll that called the source.",
		}, []string{"source", "lane", "queue", "agent"}),
		lastSuccess: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "courier_source_last_success_timestamp_seconds",
			Help: "Unix time of the last successful discovery; absent until the first success — absence is starting, never idle.",
		}, []string{"source", "lane", "queue", "agent"}),
		pausedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "courier_source_discovery_paused_total",
			Help: "Polls skipped before the source was called, by reason.",
		}, []string{"source", "lane", "queue", "agent", "reason"}),
		paused: newPausedCollector(),
	}
	m.paused.now = func() time.Time {
		if m.Now != nil {
			return m.Now()
		}
		return time.Now()
	}
	reg.MustRegister(
		m.attempts, m.successes, m.failures, m.offered, m.skipped,
		m.materialized, m.lastAttempt, m.lastSuccess, m.pausedTotal, m.paused,
	)
	return m
}

// IncAttempts records a poll that called the source.
func (m *DiscoveryMetrics) IncAttempts(source, lane, queue, agent string) {
	if m == nil {
		return
	}
	m.attempts.WithLabelValues(source, lane, queue, agent).Inc()
}

// IncSuccesses records a source call that returned without error.
func (m *DiscoveryMetrics) IncSuccesses(source, lane, queue, agent string) {
	if m == nil {
		return
	}
	m.successes.WithLabelValues(source, lane, queue, agent).Inc()
}

// IncFailures records a source call that returned an error.
func (m *DiscoveryMetrics) IncFailures(source, lane, queue, agent string) {
	if m == nil {
		return
	}
	m.failures.WithLabelValues(source, lane, queue, agent).Inc()
}

// AddOffered records items returned by discovery before validation.
func (m *DiscoveryMetrics) AddOffered(source, lane, queue, agent string, items int) {
	if m == nil {
		return
	}
	m.offered.WithLabelValues(source, lane, queue, agent).Add(float64(items))
}

// IncSkipped records one offered item dropped by validation.
func (m *DiscoveryMetrics) IncSkipped(source, lane, queue, agent, reason string) {
	if m == nil {
		return
	}
	m.skipped.WithLabelValues(source, lane, queue, agent, reason).Inc()
}

// IncMaterialized records one item that became a CoderRun.
func (m *DiscoveryMetrics) IncMaterialized(source, lane, queue, agent string) {
	if m == nil {
		return
	}
	m.materialized.WithLabelValues(source, lane, queue, agent).Inc()
}

// SetLastAttempt records the unix time of the last poll that called the source.
func (m *DiscoveryMetrics) SetLastAttempt(source, lane, queue, agent string, unixSeconds int64) {
	if m == nil {
		return
	}
	m.lastAttempt.WithLabelValues(source, lane, queue, agent).Set(float64(unixSeconds))
}

// SetLastSuccess records the unix time of the last successful discovery. The
// series is created by this call, so it stays absent until the first success.
func (m *DiscoveryMetrics) SetLastSuccess(source, lane, queue, agent string, unixSeconds int64) {
	if m == nil {
		return
	}
	m.lastSuccess.WithLabelValues(source, lane, queue, agent).Set(float64(unixSeconds))
}

// SetPaused marks the binding paused for exactly one reason: that reason's
// gauge series is 1 and every other reason's is 0. Several runners may share
// one binding identity, so the gauge reflects the most recent poll's
// evaluation of that identity's lane-wide pause state; every runner sharing
// the identity re-evaluates the same lane-scoped gates each poll, so the value
// self-corrects within one poll interval. The reason is stored in one map
// write, so a reason change is never observable half applied: a scrape sees
// either the previous reason or the new one, never both at 1. The binding's
// transition timestamp advances only on a reason change or first observation,
// never on a repeat of the same reason.
func (m *DiscoveryMetrics) SetPaused(source, lane, queue, agent, reason string) {
	if m == nil {
		return
	}
	m.pausedTotal.WithLabelValues(source, lane, queue, agent, reason).Inc()
	m.paused.set(source, lane, queue, agent, reason)
}

// ClearPaused marks the binding not paused: every reason's gauge series is 0.
// It is a transition to the unpaused state, so the transition timestamp
// advances unless the binding was already unpaused.
func (m *DiscoveryMetrics) ClearPaused(source, lane, queue, agent string) {
	if m == nil {
		return
	}
	m.paused.set(source, lane, queue, agent, "")
}

// RetireBinding drops a binding's current-state series — its paused gauge,
// transition timestamp, and last attempt/success timestamps — when the binding
// disappears. Counters are retained as history. Sibling bindings that share a
// queue lane and LaneProfile but carry a different agent identity are separate
// series under a different key, so retiring one never removes another's
// state. It is nil-safe.
func (m *DiscoveryMetrics) RetireBinding(source, lane, queue, agent string) {
	if m == nil {
		return
	}
	m.paused.retire(source, lane, queue, agent)
	m.lastAttempt.DeleteLabelValues(source, lane, queue, agent)
	m.lastSuccess.DeleteLabelValues(source, lane, queue, agent)
}

// bindingKey identifies one binding — the (source, lane, queue, agent)
// quadruple a pause state belongs to.
type bindingKey struct {
	source string
	queue  string
	lane   string
	agent  string
}

// pausedBinding is one snapshot entry of the collector's pause states.
type pausedBinding struct {
	source string
	queue  string
	lane   string
	agent  string
	// reason is the binding's active pause reason; "" means not paused.
	reason string
	// since is the unix seconds of the binding's last availability-state
	// transition, published by the transition gauge.
	since int64
}

// pausedCollector publishes courier_source_discovery_paused and
// courier_source_last_transition_timestamp_seconds. The current pause reason
// and transition time per binding live in one mutex-protected map, and a scrape
// takes a single consistent snapshot of that map before emitting: the gauge
// therefore never shows two reasons at 1 for one binding, never shows a
// half-applied reason transition, and always pairs a reason with its transition
// time.
type pausedCollector struct {
	mu     sync.Mutex
	states map[bindingKey]pausedBinding
	// now is the clock used to stamp transitions; it defaults to time.Now and
	// is wired to the owning DiscoveryMetrics.Now in NewDiscoveryMetrics.
	now func() time.Time
}

// newPausedCollector builds the paused-state collector with a time.Now clock.
func newPausedCollector() *pausedCollector {
	return &pausedCollector{states: map[bindingKey]pausedBinding{}, now: time.Now}
}

// Describe implements prometheus.Collector.
func (c *pausedCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- pausedDesc
	ch <- lastTransitionDesc
}

// Collect implements prometheus.Collector. For each binding it emits one series
// per (binding, reason) of the closed reason vocabulary — 1 for the binding's
// active reason and 0 for every other reason, all 0 when the binding is not
// paused — plus one transition-timestamp series taken from the same snapshot.
func (c *pausedCollector) Collect(ch chan<- prometheus.Metric) {
	for _, binding := range c.snapshot() {
		for _, reason := range DiscoveryPauseReasons {
			value := 0.0
			if binding.reason == reason {
				value = 1
			}
			ch <- prometheus.MustNewConstMetric(pausedDesc, prometheus.GaugeValue, value, binding.source, binding.lane, binding.queue, binding.agent, reason)
		}
		ch <- prometheus.MustNewConstMetric(lastTransitionDesc, prometheus.GaugeValue, float64(binding.since), binding.source, binding.lane, binding.queue, binding.agent)
	}
}

// set records the binding's current pause reason; "" means not paused. One
// write under the lock is the whole transition: there is no window in which
// the binding's old and new reason are both live. A repeat of the binding's
// current reason keeps the existing transition time, so only a real reason
// change or first observation advances it.
func (c *pausedCollector) set(source, lane, queue, agent, reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := bindingKey{source: source, lane: lane, queue: queue, agent: agent}
	if prev, ok := c.states[key]; ok && prev.reason == reason {
		return
	}
	c.states[key] = pausedBinding{source: source, lane: lane, queue: queue, agent: agent, reason: reason, since: c.now().Unix()}
}

// retire drops the binding's entry, removing its paused and transition series
// from future Collect calls.
func (c *pausedCollector) retire(source, lane, queue, agent string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.states, bindingKey{source: source, lane: lane, queue: queue, agent: agent})
}

// snapshot copies the pause states under the lock, so the emission phase runs
// without holding it and every scrape sees one consistent state.
func (c *pausedCollector) snapshot() []pausedBinding {
	c.mu.Lock()
	defer c.mu.Unlock()
	states := make([]pausedBinding, 0, len(c.states))
	for _, binding := range c.states {
		states = append(states, binding)
	}
	sort.Slice(states, func(i, j int) bool {
		if states[i].source != states[j].source {
			return states[i].source < states[j].source
		}
		if states[i].lane != states[j].lane {
			return states[i].lane < states[j].lane
		}
		if states[i].queue != states[j].queue {
			return states[i].queue < states[j].queue
		}
		return states[i].agent < states[j].agent
	})
	return states
}
