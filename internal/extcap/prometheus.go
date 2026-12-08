package extcap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
)

// prometheusProvider reads a single remaining-capacity reading from a
// Prometheus-compatible /api/v1/query endpoint. No engine labels, metric names,
// model names, hardware topology, or endpoint address are known to Courier: the
// check's query and baseURL carry them, so a new pool needs a check, never a
// code change. The query must evaluate to a single finite value in [0,100] —
// the remaining percent of usable capacity after the recording rule subtracts
// busy slots, queue pressure, and interactive headroom.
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

// Remaining runs the configured instant query and returns the fresh sample as a
// remaining percent. Anything other than exactly one finite nonnegative value
// whose timestamp is within MaxSampleAgeSeconds fails closed.
func (p *prometheusProvider) Remaining(ctx context.Context) (float64, error) {
	endpoint := strings.TrimSuffix(p.cfg.BaseURL, "/") + promQueryPath
	endpoint += "?" + url.Values{"query": []string{p.cfg.Query}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, fmt.Errorf("prometheus: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if p.cfg.CredentialSecretName != "" {
		token, err := p.lookup(ctx, p.cfg.CredentialSecretName, p.cfg.CredentialSecretKey)
		if err != nil {
			return 0, fmt.Errorf("prometheus: resolve credential secret %q key %q: %w", p.cfg.CredentialSecretName, p.cfg.CredentialSecretKey, err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := p.client.Do(req)
	if err != nil {
		// Fixed-text refusal or the bare transport cause: url.Error and the
		// redirect wrapper quote a URL, and an admin-set baseURL or a poisoned
		// Location could carry the bearer.
		if errors.Is(err, errRedirectRefused) {
			return 0, errRedirectRefused
		}
		var targetErr *url.Error
		if errors.As(err, &targetErr) {
			return 0, fmt.Errorf("prometheus: request failed: %w", targetErr.Err)
		}
		return 0, fmt.Errorf("prometheus: request failed: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxPrometheusResponseBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("prometheus: unexpected HTTP status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxPrometheusResponseBytes+1))
	if err != nil {
		return 0, fmt.Errorf("prometheus: read response: %w", err)
	}
	if len(body) > maxPrometheusResponseBytes {
		return 0, fmt.Errorf("prometheus: response exceeds %d bytes", maxPrometheusResponseBytes)
	}
	var document promResponse
	if err := json.Unmarshal(body, &document); err != nil {
		return 0, fmt.Errorf("prometheus: decode response: %w", err)
	}
	if document.Status != "success" {
		return 0, fmt.Errorf("prometheus: query returned status %q", document.Status)
	}
	ts, value, err := parsePromResult(document.Data)
	if err != nil {
		return 0, err
	}
	if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || value > 100 {
		return 0, fmt.Errorf("%w: sample value %v is outside [0,100]; the query must return remaining percent of usable capacity", ErrInvalid, value)
	}
	maxAge := time.Duration(p.cfg.MaxSampleAgeSeconds) * time.Second
	if age := time.Since(time.Unix(int64(ts), int64((ts-math.Floor(ts))*float64(time.Second)))); age > maxAge {
		return 0, fmt.Errorf("%w: sample timestamp is %s old, over the %s bound", ErrStaleObservation, age.Round(time.Second), maxAge)
	}
	return value, nil
}

// parsePromResult extracts the single sample value and its Unix-seconds
// timestamp from a scalar or one-series instant-vector result. An empty vector,
// a multi-series vector, or any other result type is a malformed observation:
// capacity cannot be inferred from a signal that is absent or ambiguous.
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
