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
	"strings"
)

// ProviderMiniMax names the builtin MiniMax adapter; builtin providers
// resolve through builtinProviders, where a new adapter registers.
const ProviderMiniMax = "minimax"

const (
	// minimaxCodingModel is the one subscription-plan quota row that measures
	// the coding allowance. Other rows (e.g. "video") meter separate pools
	// and must never gate coding admission (#981).
	minimaxCodingModel = "general"

	miniMaxDefaultBaseURL     = "https://www.minimax.io"
	miniMaxRemainsPath        = "/v1/token_plan/remains"
	maxMiniMaxResponseBytes   = 1 << 20
	miniMaxRequestContentType = "application/json"
)

// minimaxProvider reads MiniMax's subscription-plan remains endpoint. The
// subscription token is resolved per call so a rotated Secret is picked up
// without a restart, and it never enters an error string or log line.
type minimaxProvider struct {
	cfg    CheckConfig
	client *http.Client
	lookup TokenFunc
}

func newMiniMaxProvider(cfg CheckConfig, client *http.Client, lookup TokenFunc) (*minimaxProvider, error) {
	if cfg.ModelName == "" {
		cfg.ModelName = minimaxCodingModel
	} else if cfg.ModelName != minimaxCodingModel {
		return nil, fmt.Errorf("check %q: provider %q measures only the %q allowance, not %q", cfg.CapacityID, cfg.ProviderName, minimaxCodingModel, cfg.ModelName)
	}
	if lookup == nil {
		return nil, fmt.Errorf("check %q: provider %q requires a token lookup function", cfg.CapacityID, cfg.ProviderName)
	}
	if client == nil {
		client = NewHTTPClient()
	}
	return &minimaxProvider{cfg: cfg, client: client, lookup: lookup}, nil
}

// minimaxResponse is the top-level remains document. Percent fields are
// pointers so "absent" is distinguishable from 0; the countdown timer and
// count fields are ignored because they are known-broken upstream — only the
// percents are contract.
type minimaxResponse struct {
	BaseResp *struct {
		StatusCode *int `json:"status_code"`
	} `json:"base_resp"`
	ModelRemains []struct {
		ModelName string   `json:"model_name"`
		Interval  *float64 `json:"current_interval_remaining_percent"`
		Weekly    *float64 `json:"current_weekly_remaining_percent"`
	} `json:"model_remains"`
}

// Remaining fetches the endpoint and returns the configured model's remaining
// percentage, min(current_interval_remaining_percent,
// current_weekly_remaining_percent).
func (p *minimaxProvider) Remaining(ctx context.Context) (float64, error) {
	token, err := p.lookup(ctx, p.cfg.CredentialSecretName, p.cfg.CredentialSecretKey)
	if err != nil {
		return 0, fmt.Errorf("minimax: resolve credential secret %q key %q: %w", p.cfg.CredentialSecretName, p.cfg.CredentialSecretKey, err)
	}
	endpoint := strings.TrimSuffix(p.cfg.BaseURL, "/") + miniMaxRemainsPath
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, fmt.Errorf("minimax: build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", miniMaxRequestContentType)

	resp, err := p.client.Do(req)
	if err != nil {
		// Fixed-text refusal or the bare transport cause: both the
		// redirect wrapper and url.Error quote a URL, and an admin-set
		// baseURL path or a poisoned Location can carry credentials.
		if errors.Is(err, errRedirectRefused) {
			return 0, errRedirectRefused
		}
		var targetErr *url.Error
		if errors.As(err, &targetErr) {
			return 0, fmt.Errorf("minimax: request failed: %w", targetErr.Err)
		}
		return 0, fmt.Errorf("minimax: request failed: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxMiniMaxResponseBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("minimax: unexpected HTTP status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxMiniMaxResponseBytes+1))
	if err != nil {
		return 0, fmt.Errorf("minimax: read response: %w", err)
	}
	if len(body) > maxMiniMaxResponseBytes {
		return 0, fmt.Errorf("minimax: response exceeds %d bytes", maxMiniMaxResponseBytes)
	}
	var document minimaxResponse
	if err := json.Unmarshal(body, &document); err != nil {
		return 0, fmt.Errorf("minimax: decode response: %w", err)
	}
	// MiniMax rides business errors on HTTP 200; base_resp is required to be
	// present and zero for the payload to be trusted.
	if document.BaseResp == nil || document.BaseResp.StatusCode == nil || *document.BaseResp.StatusCode != 0 {
		status := -1
		if document.BaseResp != nil && document.BaseResp.StatusCode != nil {
			status = *document.BaseResp.StatusCode
		}
		return 0, fmt.Errorf("minimax: provider returned base_resp status %d", status)
	}
	matched := -1
	for i := range document.ModelRemains {
		if document.ModelRemains[i].ModelName != p.cfg.ModelName {
			continue
		}
		if matched >= 0 {
			return 0, fmt.Errorf("%w: duplicate model_name %q", ErrInvalid, p.cfg.ModelName)
		}
		matched = i
	}
	if matched < 0 {
		return 0, fmt.Errorf("%w: model_name %q not found", ErrInvalid, p.cfg.ModelName)
	}
	entry := document.ModelRemains[matched]
	if entry.Interval == nil || entry.Weekly == nil {
		return 0, fmt.Errorf("%w: model_name %q is missing a remaining percentage", ErrInvalid, p.cfg.ModelName)
	}
	for _, percent := range []float64{*entry.Interval, *entry.Weekly} {
		if math.IsNaN(percent) || math.IsInf(percent, 0) || percent < 0 || percent > 100 {
			return 0, fmt.Errorf("%w: model_name %q remaining percentage %v is outside [0,100]", ErrInvalid, p.cfg.ModelName, percent)
		}
	}
	return math.Min(*entry.Interval, *entry.Weekly), nil
}
