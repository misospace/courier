package extcap

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ProviderPrometheus names the builtin Prometheus adapter (#982). It observes a
// local inference serving pool through an operator-configured instant query so
// static lane concurrency, which only knows about Courier, does not over-admit
// against other agents sharing the pool.
const ProviderPrometheus = "prometheus"

const (
	promQueryPath              = "/api/v1/query"
	maxPrometheusResponseBytes = 1 << 20
	// promFutureSkew tolerates clock difference between this process and the
	// query endpoint before a result timestamp counts as implausible.
	promFutureSkew = time.Minute
	// Result timestamps must fall in this Unix-seconds window. The bounds
	// reject non-finite readings, since NaN fails every comparison, and
	// magnitudes too large for int64.
	promMinPlausibleUnixSeconds = 946_684_800   // 2000-01-01T00:00:00Z
	promMaxPlausibleUnixSeconds = 4_102_444_800 // 2100-01-01T00:00:00Z
)

// prometheusProvider reads a single remaining-capacity reading from a
// Prometheus-compatible /api/v1/query endpoint. No engine labels, metric names,
// model names, hardware topology, or endpoint address are known to Courier: the
// check's query and baseURL carry them, so a new pool needs a check, never a
// code change. The query must evaluate to a single finite value in [0,100]: the
// remaining percent of usable capacity after the recording rule subtracts busy
// slots, queue pressure, and interactive headroom.
//
// Sample freshness is the query's job, not Courier's. Prometheus stamps an
// instant-query result with the query's evaluation time, never with the
// timestamps of the samples it read, so an old source sample inside the
// lookback window is reported as a reading stamped now. MaxSampleAgeSeconds
// therefore bounds the response document, which catches a cached or replayed
// document and a far-off endpoint clock. To age out a stalled pipeline the
// query must drop its own output once its inputs go stale, so the result goes
// empty and the single-series rule below fails closed:
//
//	100 * (sum(pool_usable_slots) - sum(pool_busy_slots)) / sum(pool_usable_slots)
//	and on() (time() - min(timestamp(pool_usable_slots)) < 90)
//	and on() (time() - min(timestamp(pool_busy_slots)) < 90)
//
// The guard bound is the check's maxSampleAgeSeconds: Courier cannot read or
// reconcile the query's own bound.
type prometheusProvider struct {
	cfg    CheckConfig
	client *http.Client
	lookup TokenFunc
}

func newPrometheusProvider(cfg CheckConfig, client *http.Client, lookup TokenFunc) (*prometheusProvider, error) {
	if strings.TrimSpace(cfg.Query) == "" {
		return nil, fmt.Errorf("check %q: prometheus requires a query", cfg.CapacityID)
	}
	if strings.TrimSpace(cfg.BaseURL) == "" {
		return nil, fmt.Errorf("check %q: prometheus requires a baseURL", cfg.CapacityID)
	}
	if cfg.MaxSampleAgeSeconds <= 0 {
		return nil, fmt.Errorf("check %q: prometheus requires maxSampleAgeSeconds", cfg.CapacityID)
	}
	// A credential is optional: an unauthenticated in-cluster endpoint needs
	// none, but when one is referenced the lookup must resolve it per fetch.
	if cfg.CredentialSecretName != "" && lookup == nil {
		return nil, fmt.Errorf("check %q: prometheus credential requires a token lookup function", cfg.CapacityID)
	}
	if client == nil {
		client = NewHTTPClient()
	}
	return &prometheusProvider{cfg: cfg, client: client, lookup: lookup}, nil
}

// promResponse is the top-level Prometheus query document. Only status and the
// data envelope are contract; an evaluation error's message can quote the query,
// so it is never parsed further or surfaced.
type promResponse struct {
	Status string   `json:"status"`
	Data   promData `json:"data"`
}

type promData struct {
	ResultType string          `json:"resultType"`
	Result     json.RawMessage `json:"result"`
}

// promVectorSample is one series of an instant-vector result; only its current
// sample value is read.
type promVectorSample struct {
	Value json.RawMessage `json:"value"`
}

// Observe runs the configured instant query and returns its value as a
// remaining percent. Anything other than exactly one finite nonnegative value
// with a plausible evaluation timestamp fails closed.
func (p *prometheusProvider) Observe(ctx context.Context) (Observation, error) {
	_, value, err := p.promQueryValue(ctx, p.cfg.Query)
	if err != nil {
		return Observation{}, err
	}
	if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || value > 100 {
		return Observation{}, fmt.Errorf("%w: sample value %v is outside [0,100]; the query must return remaining percent of usable capacity", ErrInvalid, value)
	}
	return Observation{RemainingPercent: value}, nil
}

// promQueryValue runs one instant query and returns its single value with
// its evaluation timestamp. The freshness bounds apply to every reading,
// percent or slot: a result stamped ahead of the clock or older than
// MaxSampleAgeSeconds fails closed, exactly as for the percent path.
func (p *prometheusProvider) promQueryValue(ctx context.Context, query string) (time.Time, float64, error) {
	document, err := p.promFetch(ctx, query)
	if err != nil {
		return time.Time{}, 0, err
	}
	ts, value, err := parsePromResult(document.Data)
	if err != nil {
		return time.Time{}, 0, err
	}
	evaluatedAt, err := p.freshnessCheckedTime(ts)
	if err != nil {
		return time.Time{}, 0, err
	}
	return evaluatedAt, value, nil
}

// promFetch runs one instant query and returns its response document.
func (p *prometheusProvider) promFetch(ctx context.Context, query string) (promResponse, error) {
	endpoint := strings.TrimSuffix(p.cfg.BaseURL, "/") + promQueryPath
	endpoint += "?" + url.Values{"query": []string{query}}.Encode()
	bearer := ""
	if p.cfg.CredentialSecretName != "" {
		token, err := p.lookup(ctx, p.cfg.CredentialSecretName, p.cfg.CredentialSecretKey)
		if err != nil {
			return promResponse{}, fmt.Errorf("prometheus: resolve credential secret %q key %q: %w", p.cfg.CredentialSecretName, p.cfg.CredentialSecretKey, err)
		}
		bearer = "Bearer " + token
	}
	var document promResponse
	if err := fetchQuotaDocument(ctx, p.client, endpoint, "prometheus", bearer, maxPrometheusResponseBytes, &document); err != nil {
		return promResponse{}, err
	}
	if document.Status != "success" {
		return promResponse{}, fmt.Errorf("prometheus: query returned status %q", document.Status)
	}
	return document, nil
}

// freshnessCheckedTime validates one evaluation timestamp against the
// clock and the MaxSampleAgeSeconds bound, returning it as a time.
func (p *prometheusProvider) freshnessCheckedTime(ts float64) (time.Time, error) {
	evaluatedAt, ok := promSampleTime(ts)
	if !ok {
		return time.Time{}, fmt.Errorf("%w: result timestamp %v is not a plausible Unix time", ErrInvalid, ts)
	}
	if ahead := time.Until(evaluatedAt); ahead > promFutureSkew {
		return time.Time{}, fmt.Errorf("%w: result is stamped %s ahead of this clock", ErrInvalid, ahead.Round(time.Second))
	}
	maxAge := time.Duration(p.cfg.MaxSampleAgeSeconds) * time.Second
	if age := time.Since(evaluatedAt); age > maxAge {
		return time.Time{}, fmt.Errorf("%w: result was evaluated %s ago, over the %s bound", ErrStaleObservation, age.Round(time.Second), maxAge)
	}
	return evaluatedAt, nil
}

// promVectorSeries is one instant-vector result series with its labels.
type promVectorSeries struct {
	Metric map[string]string `json:"metric"`
	Value  json.RawMessage   `json:"value"`
}

// ObserveSlots reads the active and queued slot counts from the check's
// single slot query and returns one sample. One query means both readings
// share one evaluation instant, so a request moving between queues cannot
// be missed. The result must carry exactly one kind="active" and one
// kind="queued" series, both finite nonnegative integers inside the
// freshness bounds; any failure returns no sample, so the Registry
// ingests nothing and invalidates the retained view fail-closed.
func (p *prometheusProvider) ObserveSlots(ctx context.Context) (SlotSample, error) {
	document, err := p.promFetch(ctx, p.cfg.SlotQuery)
	if err != nil {
		return SlotSample{}, err
	}
	if document.Data.ResultType != "vector" {
		return SlotSample{}, fmt.Errorf("%w: slot query returned resultType %q, want vector", ErrInvalid, document.Data.ResultType)
	}
	var series []promVectorSeries
	if err := json.Unmarshal(document.Data.Result, &series); err != nil {
		return SlotSample{}, fmt.Errorf("%w: slot query result is malformed", ErrInvalid)
	}
	var active, queued *promVectorSeries
	for i := range series {
		switch series[i].Metric["kind"] {
		case "active":
			if active != nil {
				return SlotSample{}, fmt.Errorf("%w: slot query returned duplicate kind=active series", ErrInvalid)
			}
			active = &series[i]
		case "queued":
			if queued != nil {
				return SlotSample{}, fmt.Errorf("%w: slot query returned duplicate kind=queued series", ErrInvalid)
			}
			queued = &series[i]
		default:
			return SlotSample{}, fmt.Errorf("%w: slot query series has no kind label", ErrInvalid)
		}
	}
	if active == nil || queued == nil {
		return SlotSample{}, fmt.Errorf("%w: slot query must return exactly one kind=active and one kind=queued series", ErrInvalid)
	}
	activeCount, err := p.slotCount(active)
	if err != nil {
		return SlotSample{}, err
	}
	queuedCount, err := p.slotCount(queued)
	if err != nil {
		return SlotSample{}, err
	}
	if activeCount.observedAt != queuedCount.observedAt {
		return SlotSample{}, fmt.Errorf("%w: slot readings carry different evaluation times", ErrInvalid)
	}
	return SlotSample{
		ID:         fmt.Sprintf("%s@%d", p.cfg.CapacityID, activeCount.observedAt.UnixNano()),
		ObservedAt: activeCount.observedAt,
		Active:     activeCount.value,
		Queued:     queuedCount.value,
		// Engine totals are aggregate: which demand belongs to which
		// reservation is unattributable, so the tracker deducts the
		// larger of observed demand and unseen reservations.
		Aggregate: true,
	}, nil
}

type slotReading struct {
	value      int
	observedAt time.Time
}

func (p *prometheusProvider) slotCount(series *promVectorSeries) (slotReading, error) {
	ts, value, err := parseSamplePair(series.Value)
	if err != nil {
		return slotReading{}, err
	}
	observedAt, err := p.freshnessCheckedTime(ts)
	if err != nil {
		return slotReading{}, err
	}
	count, ok := promCount(value)
	if !ok {
		return slotReading{}, fmt.Errorf("%w: slot count %v is not a nonnegative integer", ErrInvalid, value)
	}
	return slotReading{value: count, observedAt: observedAt}, nil
}

// promCount converts a Prometheus count reading to an int, rejecting
// non-finite, negative, or fractional values.
func promCount(value float64) (int, bool) {
	if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || value != math.Trunc(value) {
		return 0, false
	}
	return int(value), true
}

// capacityFieldNames are the JSON fields engines self-report their total
// seat count under, in preference order: QEngine reports max_num_seqs (and
// total_slots), llama.cpp-style servers report parallel (or n_slots).
var capacityFieldNames = []string{"max_num_seqs", "total_slots", "parallel", "n_slots"}

// ObserveCapacity reads the engine's total seat count from the check's
// slotCapacityURL. The endpoint is a plain JSON document; the first
// capacity field present must hold a positive integer, else the discovery
// fails closed and the caller keeps its last discovered capacity. No
// credential is sent: engine endpoints are in-cluster and unauthenticated.
func (p *prometheusProvider) ObserveCapacity(ctx context.Context) (int, error) {
	var document map[string]json.RawMessage
	if err := fetchQuotaDocument(ctx, p.client, p.cfg.SlotCapacityURL, "prometheus", "", maxPrometheusResponseBytes, &document); err != nil {
		return 0, err
	}
	for _, field := range capacityFieldNames {
		raw, ok := document[field]
		if !ok {
			continue
		}
		var value float64
		if err := json.Unmarshal(raw, &value); err != nil {
			return 0, fmt.Errorf("%w: capacity field %q is not a number", ErrInvalid, field)
		}
		count, ok := promCount(value)
		if !ok || count == 0 || count > 10000 {
			return 0, fmt.Errorf("%w: capacity field %q is %v, not a positive seat count", ErrInvalid, field, value)
		}
		return count, nil
	}
	return 0, fmt.Errorf("%w: capacity document names no seat-count field", ErrInvalid)
}

// promSampleTime converts a Prometheus Unix-seconds timestamp, which carries
// sub-second precision.
func promSampleTime(ts float64) (time.Time, bool) {
	if ts < promMinPlausibleUnixSeconds || ts >= promMaxPlausibleUnixSeconds {
		return time.Time{}, false
	}
	secs := int64(ts)
	return time.Unix(secs, int64((ts-float64(secs))*float64(time.Second))), true
}

// parsePromResult extracts the single value and its timestamp from a scalar or
// one-series instant-vector result. That timestamp is the backend's evaluation
// time, never the time of a sample it read. An empty vector, a multi-series
// vector, or any other result type is a malformed observation: capacity cannot
// be inferred from a signal that is absent or ambiguous.
func parsePromResult(data promData) (float64, float64, error) {
	switch data.ResultType {
	case "scalar":
		return parseSamplePair(data.Result)
	case "vector":
		var series []promVectorSample
		if err := json.Unmarshal(data.Result, &series); err != nil {
			return 0, 0, fmt.Errorf("%w: instant-vector result is malformed", ErrInvalid)
		}
		if len(series) != 1 {
			return 0, 0, fmt.Errorf("%w: expected exactly one result series, got %d", ErrInvalid, len(series))
		}
		return parseSamplePair(series[0].Value)
	default:
		return 0, 0, fmt.Errorf("%w: unsupported resultType %q", ErrInvalid, data.ResultType)
	}
}

// parseSamplePair decodes a Prometheus [unixSeconds, "value"] sample. The value
// is a string that may spell out non-finite readings, which the caller rejects.
func parseSamplePair(raw json.RawMessage) (float64, float64, error) {
	var pair []json.RawMessage
	if err := json.Unmarshal(raw, &pair); err != nil || len(pair) != 2 {
		return 0, 0, fmt.Errorf("%w: value is not a [timestamp, value] pair", ErrInvalid)
	}
	var ts float64
	if err := json.Unmarshal(pair[0], &ts); err != nil {
		return 0, 0, fmt.Errorf("%w: sample timestamp is not a number", ErrInvalid)
	}
	var vs string
	if err := json.Unmarshal(pair[1], &vs); err != nil {
		return 0, 0, fmt.Errorf("%w: sample value is not a string", ErrInvalid)
	}
	value, err := strconv.ParseFloat(vs, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("%w: sample value %q is not a number", ErrInvalid, vs)
	}
	return ts, value, nil
}
