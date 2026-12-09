package harness

import (
	"sort"
	"sync"
)

// RequestClass names which of the run's two model consumers sent one observed
// model request (#738): the capability gate's cheap completion probe, or a
// session turn attempt, retries included.
type RequestClass string

const (
	// RequestProbe is the capability gate's completion probe for one bound
	// model: one per unique model, not per role (#735).
	RequestProbe RequestClass = "probe"
	// RequestWork is a session model turn attempt: the first attempt or one
	// of its in-process retries.
	RequestWork RequestClass = "work"
)

// RequestObservation is one observed model request: the run's record of a
// request the native harness actually sent. Role and Model name the binding
// that sent it — the role the request was attributed to and the model
// identifier it bound to — and they are fixed vocabulary, never credentials
// or provider response text. Attempt is the in-process retry index of a work
// request (0 on the first attempt and on probes). OK reports whether the
// request's stream terminalized without error.
//
// Usage is the provider's own report for the request when the provider sent
// one — nil is an explicit absence, never an invented zero.
// EstimatedPromptTokens is the harness's deterministic estimate of the
// request's prompt size — transcript plus tool declarations, the same
// account the compaction boundary uses — reported separately, never as
// provider-reported usage, and zero for probes.
type RequestObservation struct {
	Class                 RequestClass
	Role                  string
	Model                 string
	Attempt               int
	OK                    bool
	Usage                 *Usage
	EstimatedPromptTokens int
	// Rejected marks a request the provider refused before any stream — the
	// OpenAI-compatible usage-field seam's rejected first request (#738). It
	// shares its attempt's index and attribution because that is the turn it
	// belongs to, but it is the transport's fallback, not an in-process
	// retry: the tallies count it as a request and never as a retry.
	Rejected bool
}

// ModelRequestSink receives one observation per model request the native
// harness sent, whether a capability probe or a session turn attempt
// (#738). It is observability only: delivery is fire-and-forget, exactly
// like the compaction sink, and a delivery is isolated so a failing sink
// cannot fail, delay, or change the request, the session, or the run.
type ModelRequestSink interface {
	ModelRequestObserved(observation RequestObservation)
}

// deliverRequest hands one observation to a request sink, isolating the run
// from a sink failure (#738): telemetry is observability only, so a sink
// that panics is dropped where it stands — the request it describes was
// already made, and the run it belongs to must not learn of the loss.
func deliverRequest(sink ModelRequestSink, observation RequestObservation) {
	if sink == nil {
		return
	}
	defer func() { _ = recover() }()
	sink.ModelRequestObserved(observation)
}

// cellKey is one role/model cell of the run's request table. The model half is
// the gateway-visible identity (see gatewayModelID), so a bound "provider/x"
// and a bare "x" share one cell: the identity the gateway's own usage and
// spend logs correlate against (#960).
type cellKey struct {
	role  string
	model string
}

// maxTelemetryRoleModelCells bounds the run's cell map. Role/model is bounded
// identity in principle and not in practice — a gateway that answers for
// whatever id a request carries would grow it without end — so one slot of the
// cap is reserved for the synthetic overflow cell every observation past it
// shares.
const maxTelemetryRoleModelCells = 24

// overflowCellName marks the synthetic cell every observation past the cap
// shares. "*" is never a real role or model, so it cannot collide with a run's
// real attribution.
const overflowCellName = "*"

// cellTally is one cell's tallies.
type cellTally struct {
	requests int
	retries  int
	reported int
	missing  int
}

// ModelTelemetry tallies one run's model requests and applied compactions
// for the per-run model-telemetry summary (#738). It is the run's request
// sink: the capability probe and every session the coordinator opens
// deliver their observations to it, and its Summary reports the request
// counts by class and by role/model cell, the split between requests whose
// provider reported usage and those whose did not, the token sums the
// provider reported, the gateway-reported spend, the peaks, and the
// compaction account.
//
// It is observability only. Delivery never fails, delays, or changes the
// request, the session, or the run; every method is safe on a nil receiver
// so wiring a tally is optional and a nil tally is a no-op. A telemetry
// built with a next sink forwards every request observation it tallies to
// that sink — the run's structured-event adapter rides this seam; the
// forwarding order is the senders' order, which concurrent senders make
// deliberate rather than total.
type ModelTelemetry struct {
	mu    sync.Mutex
	next  ModelRequestSink
	total int

	probes, work, retries int
	// completed counts accepted work requests: the native counterpart of
	// the legacy executor's completed model steps (#960 review).
	completed                  int
	reported, missing          int
	input, output              int64
	cacheRead, cacheWrite      int64
	tokenTotal                 int64
	spendReported              int
	spendUSD                   float64
	maxInput                   int64
	maxEstimated               int
	compactions, compactionNet int
	lastBefore, lastAfter      int
	cells                      map[cellKey]*cellTally
}

// NewModelTelemetry builds the run's model telemetry. next, when set,
// receives every request observation the telemetry tallies, in order — the
// run's structured-event adapter; a nil next tallies only.
func NewModelTelemetry(next ModelRequestSink) *ModelTelemetry {
	return &ModelTelemetry{
		next:  next,
		cells: make(map[cellKey]*cellTally),
	}
}

// ModelRequestObserved implements ModelRequestSink: it tallies the
// observation and, when the telemetry was built with one, forwards it to the
// chained sink. A nil receiver records nothing. The forward is isolated
// like every sink delivery: the tally must not inherit a downstream sink's
// failure.
func (t *ModelTelemetry) ModelRequestObserved(observation RequestObservation) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.tallyRequest(observation)
	next := t.next
	t.mu.Unlock()
	deliverRequest(next, observation)
}

// SessionCompacted tallies one applied step-boundary compaction for the
// run's summary: the count, the total reclaimed, and the before/after counts
// of the last compaction applied. It is the CompactionSink the coordinator
// chains beside the run's primary sink, and a nil receiver records nothing.
func (t *ModelTelemetry) SessionCompacted(event CompactEvent) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.compactions++
	t.compactionNet += event.NetSaved
	t.lastBefore, t.lastAfter = event.Before, event.After
}

// RoleModelRequests is one role/model cell of the run's model-telemetry
// summary: the cell's observed requests, split by usage outcome.
type RoleModelRequests struct {
	Role  string
	Model string
	// Requests is the cell's observed model requests, probe and work.
	Requests int
	// Retries is the cell's in-process work retries.
	Retries int
	// UsageReported and UsageMissing split the cell's usage outcomes: the
	// requests whose provider did and did not report usage.
	UsageReported int
	UsageMissing  int
}

// ModelTelemetrySummary is one run's model-telemetry snapshot (#738). It is
// a value: the caller keeps what it reads.
type ModelTelemetrySummary struct {
	// TotalRequests is every model request the run observed, probe and
	// work, retries included.
	TotalRequests int
	// ProbeRequests is the capability gate's completion probes, one per
	// unique bound model.
	ProbeRequests int
	// WorkRequests is the session work requests, turn attempts and their
	// in-process retries included — plus the transport-rejected request a
	// usage-field seam turn sent (#738), which is a provider request the
	// run sent even though it was not an attempt of its own.
	WorkRequests int
	// Retries is the work requests that were in-process retries of a
	// failed attempt. The transport-rejected request a seam turn sent
	// shares its attempt's index but is not counted here (#738).
	Retries int
	// CompletedWorkRequests is the accepted work requests — the work
	// observations whose stream terminalized without error. Probes, failed
	// attempts, and transport-rejected requests never count. It is the
	// native counterpart of the legacy executor's "completed model steps"
	// and the compact status's modelCalls (#960 review).
	CompletedWorkRequests int
	// ByRoleModel splits the tallies per role and gateway-visible model, so a
	// bound "provider/x" and a bare "x" share one cell (#960), sorted by role
	// then model. Observations past the cell cap share the synthetic "*" cell.
	ByRoleModel []RoleModelRequests
	// UsageReported is the requests whose provider reported usage.
	UsageReported int
	// UsageMissing is the requests whose provider reported none: an
	// explicit absence the summary keeps separate, never a zero.
	UsageMissing int
	// SpendReported is the requests whose gateway named a spend for them
	// (#960). A gateway that prices nothing names none.
	SpendReported int
	// SpendUnknown is every other observed request: the requests whose
	// provider reported no usage, and those whose reported usage the gateway
	// did not price. It is an explicit absence the summary keeps separate,
	// never a zero.
	SpendUnknown int
	// SpendUSD is the spend the gateway reported, summed over the requests
	// whose gateway reported one only. It is the gateway's own figure, never
	// a price derived from the token counts.
	SpendUSD float64
	// The token sums run over the requests whose provider reported usage
	// only. They are provider-reported counts, never estimates, and each is
	// the provider's own headline figure: on an OpenAI-compatible report the
	// cached subset is already inside InputTokens, so these parts overlap and
	// do not add to the run's total.
	InputTokens      int64
	OutputTokens     int64
	CacheReadTokens  int64
	CacheWriteTokens int64
	// TokenTotal is the run's token count with every token counted once: each
	// request's cache subset is added only where its transport reports it
	// beside the input count (#960 review). It is the only summed figure the
	// summary derives, and it sums reported counts only.
	TokenTotal int64
	// MaxInputTokens is the largest input usage a single request's provider
	// reported.
	MaxInputTokens int64
	// MaxEstimatedPromptTokens is the largest harness-estimated prompt size
	// any observed request carried. It is the harness's deterministic
	// account, deliberately separate from the provider-reported maxima.
	MaxEstimatedPromptTokens int
	// Compactions is the applied step-boundary compactions the run's
	// sessions ran.
	Compactions int
	// CompactionsNetSaved is the total tokens those compactions reclaimed.
	CompactionsNetSaved int
	// LastCompactionBefore and LastCompactionAfter are the request prompt
	// sizes around the run's last applied compaction, zero when none ran.
	LastCompactionBefore int
	LastCompactionAfter  int
}

// Summary returns the run's model-telemetry snapshot as a value: the request
// counts, the usage and spend outcomes, the token sums the provider reported
// and their counted-once total, the spend the gateway reported, the peaks, the
// per-role/model table sorted by role then model, and the compaction account.
// A nil receiver returns the zero summary: a run with no telemetry tallied
// nothing and reports nothing.
func (t *ModelTelemetry) Summary() ModelTelemetrySummary {
	if t == nil {
		return ModelTelemetrySummary{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	summary := ModelTelemetrySummary{
		ProbeRequests:            t.probes,
		WorkRequests:             t.work,
		Retries:                  t.retries,
		CompletedWorkRequests:    t.completed,
		TotalRequests:            t.total,
		UsageReported:            t.reported,
		UsageMissing:             t.missing,
		SpendReported:            t.spendReported,
		SpendUnknown:             t.total - t.spendReported,
		SpendUSD:                 t.spendUSD,
		InputTokens:              t.input,
		OutputTokens:             t.output,
		CacheReadTokens:          t.cacheRead,
		CacheWriteTokens:         t.cacheWrite,
		TokenTotal:               t.tokenTotal,
		MaxInputTokens:           t.maxInput,
		MaxEstimatedPromptTokens: t.maxEstimated,
		Compactions:              t.compactions,
		CompactionsNetSaved:      t.compactionNet,
		LastCompactionBefore:     t.lastBefore,
		LastCompactionAfter:      t.lastAfter,
		ByRoleModel:              make([]RoleModelRequests, 0, len(t.cells)),
	}
	for key, cell := range t.cells {
		summary.ByRoleModel = append(summary.ByRoleModel, RoleModelRequests{
			Role:          key.role,
			Model:         key.model,
			Requests:      cell.requests,
			Retries:       cell.retries,
			UsageReported: cell.reported,
			UsageMissing:  cell.missing,
		})
	}
	sort.Slice(summary.ByRoleModel, func(i, j int) bool {
		a, b := summary.ByRoleModel[i], summary.ByRoleModel[j]
		if a.Role != b.Role {
			return a.Role < b.Role
		}
		return a.Model < b.Model
	})
	return summary
}

// tallyRequest folds one observation into the run's tallies. The caller
// holds t.mu.
func (t *ModelTelemetry) tallyRequest(observation RequestObservation) {
	key := cellKey{role: observation.Role, model: gatewayModelID(observation.Model)}
	cell := t.cells[key]
	if cell == nil {
		// The cap bounds the map itself, so a new cell that would cross it
		// folds into the reserved synthetic cell instead of growing the table.
		if len(t.cells) >= maxTelemetryRoleModelCells-1 {
			key = cellKey{role: overflowCellName, model: overflowCellName}
			cell = t.cells[key]
		}
		if cell == nil {
			cell = &cellTally{}
			t.cells[key] = cell
		}
	}
	t.total++
	cell.requests++
	switch observation.Class {
	case RequestProbe:
		t.probes++
	case RequestWork:
		t.work++
		// The transport-rejected request a seam turn sent shares its
		// attempt's index but is the transport's fallback, not an in-process
		// retry of a failed attempt (#738): it counts as a request, never as
		// a retry, and its OK is false by construction, so only accepted
		// requests complete a model step (#960 review).
		if observation.Attempt > 0 && !observation.Rejected {
			t.retries++
			cell.retries++
		}
		if observation.OK {
			t.completed++
		}
	}
	if observation.Usage != nil {
		t.reported++
		cell.reported++
		t.input += observation.Usage.InputTokens
		t.output += observation.Usage.OutputTokens
		t.cacheRead += observation.Usage.CacheReadTokens
		t.cacheWrite += observation.Usage.CacheWriteTokens
		// The durable total counts each request's cache subset once, whatever
		// side the transport puts it on, so a mixed-transport run cannot
		// double-count an OpenAI prompt's cached part (#960 review).
		t.tokenTotal += observation.Usage.TokenTotal()
		if observation.Usage.InputTokens > t.maxInput {
			t.maxInput = observation.Usage.InputTokens
		}
		// An unpriced report is an unknown, not a request that cost nothing.
		if observation.Usage.SpendUSD != nil {
			t.spendReported++
			t.spendUSD += *observation.Usage.SpendUSD
		}
	} else {
		t.missing++
		cell.missing++
	}
	if observation.EstimatedPromptTokens > t.maxEstimated {
		t.maxEstimated = observation.EstimatedPromptTokens
	}
}

// SessionCompacted delivers each applied-compaction event to both the run's
// primary compaction sink and the run's model-telemetry tally (#738).
// Either half may be absent: the chain is how the coordinator gives the
// telemetry a compaction account without changing what the primary sink
// receives, and its absence leaves the primary sink exactly as it stood.
// Both deliveries are isolated: telemetry is observability, and a failing
// half is dropped, never propagated into the compaction that fed it.
type chainedCompactions struct {
	primary CompactionSink
	tally   *ModelTelemetry
}

// SessionCompacted implements CompactionSink.
func (c chainedCompactions) SessionCompacted(event CompactEvent) {
	if c.primary != nil {
		deliverCompaction(c.primary, event)
	}
	c.tally.SessionCompacted(event)
}

// deliverCompaction hands one applied-compaction event to a sink, isolating
// the run from a sink failure (#738) the same way request delivery is. A nil
// sink delivers nothing.
func deliverCompaction(sink CompactionSink, event CompactEvent) {
	if sink == nil {
		return
	}
	defer func() { _ = recover() }()
	sink.SessionCompacted(event)
}
