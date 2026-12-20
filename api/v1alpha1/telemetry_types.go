package v1alpha1

// TokenUsage is a per-run token tally summed over the coordinator's own
// model steps. Subagent steps are not observable from the coordinator's
// stdout, so they are not included.
type TokenUsage struct {
	Input      int64 `json:"input,omitempty"`
	Output     int64 `json:"output,omitempty"`
	Reasoning  int64 `json:"reasoning,omitempty"`
	CacheRead  int64 `json:"cacheRead,omitempty"`
	CacheWrite int64 `json:"cacheWrite,omitempty"`
	// Total is the run's tokens with each one counted once. It is not always
	// the sum of the fields above: a gateway that reports its prompt-cache
	// subset inside its prompt count names overlapping parts.
	Total int64 `json:"total,omitempty"`
}

// SubagentTally is the per (agent, model) accounting of `task` tool calls.
// It records calls, errors, and aggregate wall time; subagent tokens are
// not observable from the coordinator's stdout and are deliberately absent.
type SubagentTally struct {
	Agent         string `json:"agent"`
	Model         string `json:"model,omitempty"`
	Calls         int    `json:"calls,omitempty"`
	Errors        int    `json:"errors,omitempty"`
	RuntimeMillis int64  `json:"runtimeMillis,omitempty"`
}

// SpendState values for RunTelemetry.SpendState (#960). The vocabulary is
// closed: a run states how much of its request count the gateway priced, so a
// sum is never read as a whole-run total it does not cover. Gateway silence is
// never recorded as zero.
const (
	// SpendStateReported means the gateway priced every model request the run
	// observed. SpendUSD is that complete sum.
	SpendStateReported = "reported"
	// SpendStatePartial means the gateway priced some but not all of the run's
	// model requests. SpendUSD is the subtotal over the priced ones and is not
	// the run's whole spend.
	SpendStatePartial = "partial"
	// SpendStateUnknown means the run made model requests and the gateway
	// reported spend for none of them. It is an explicit unknown, not zero.
	SpendStateUnknown = "unknown"
)

// RunTelemetry is the compact per-run summary written to CoderRun.status
// and included in the source lifecycle report (#172). It is deliberately
// small: it rides the pod termination-message budget (4 KiB) alongside the
// termination reason, so it keeps only run-level totals and a bounded
// per-agent subagent list.
type RunTelemetry struct {
	ModelCalls int `json:"modelCalls,omitempty"`
	ToolCalls  int `json:"toolCalls,omitempty"`
	Sessions   int `json:"sessions,omitempty"`
	// SessionsTruncated reports that the run's distinct-session tally hit
	// its bound and later session ids were dropped, so Sessions is a lower
	// bound, not the run's session count.
	// +optional
	SessionsTruncated bool `json:"sessionsTruncated,omitempty"`
	// PartsTruncated reports that the run's part tally hit its bound and
	// later new part keys were dropped, so every tally projected over the
	// parts (ModelCalls, ToolCalls, Tokens, Subagents) is a lower bound,
	// not the run's totals.
	// +optional
	PartsTruncated bool            `json:"partsTruncated,omitempty"`
	MaxContext     int64           `json:"maxContext,omitempty"`
	Tokens         *TokenUsage     `json:"tokens,omitempty"`
	Subagents      []SubagentTally `json:"subagents,omitempty"`
	DurationMillis int64           `json:"durationMillis,omitempty"`
	Continuations  int             `json:"continuations,omitempty"`
	// SpendState names the model gateway's spend report for the run:
	// "reported", "partial", or "unknown" (#960). Empty means the run recorded
	// no gateway telemetry at all, which is not a claim that spend is unknown.
	SpendState string `json:"spendState,omitempty"`
	// SpendUSD is the summed gateway-reported spend over the requests whose
	// gateway named one, present only when SpendState is "reported" or
	// "partial". Under "partial" it is a subtotal, not the run's whole spend.
	// It is the gateway's own accounting, never an estimate, carried as a plain
	// decimal string (no exponent) so no consumer has to parse a float.
	// +optional
	// +kubebuilder:validation:Pattern=`^[0-9]+(\.[0-9]+)?$`
	SpendUSD string `json:"spendUsd,omitempty"`
}
