package extcap

import (
	"context"
	"fmt"
	"math"
	"net/http"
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

	miniMaxDefaultBaseURL   = "https://www.minimax.io"
	miniMaxRemainsPath      = "/v1/token_plan/remains"
	maxMiniMaxResponseBytes = 1 << 20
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

// Observe fetches the endpoint and returns the configured model's remaining
// percentage, min(current_interval_remaining_percent,
// current_weekly_remaining_percent).
func (p *minimaxProvider) Observe(ctx context.Context) (Observation, error) {
	token, err := p.lookup(ctx, p.cfg.CredentialSecretName, p.cfg.CredentialSecretKey)
	if err != nil {
		return Observation{}, fmt.Errorf("minimax: resolve credential secret %q key %q: %w", p.cfg.CredentialSecretName, p.cfg.CredentialSecretKey, err)
	}
	endpoint := strings.TrimSuffix(p.cfg.BaseURL, "/") + miniMaxRemainsPath
	var document minimaxResponse
	if err := fetchQuotaDocument(ctx, p.client, endpoint, "minimax", "Bearer "+token, maxMiniMaxResponseBytes, &document); err != nil {
		return Observation{}, err
	}
	// MiniMax rides business errors on HTTP 200; base_resp is required to be
	// present and zero for the payload to be trusted.
	if document.BaseResp == nil || document.BaseResp.StatusCode == nil || *document.BaseResp.StatusCode != 0 {
		status := -1
		if document.BaseResp != nil && document.BaseResp.StatusCode != nil {
			status = *document.BaseResp.StatusCode
		}
		return Observation{}, fmt.Errorf("minimax: provider returned base_resp status %d", status)
	}
	matched := -1
	for i := range document.ModelRemains {
		if document.ModelRemains[i].ModelName != p.cfg.ModelName {
			continue
		}
		if matched >= 0 {
			return Observation{}, fmt.Errorf("%w: duplicate model_name %q", ErrInvalid, p.cfg.ModelName)
		}
		matched = i
	}
	if matched < 0 {
		return Observation{}, fmt.Errorf("%w: model_name %q not found", ErrInvalid, p.cfg.ModelName)
	}
	entry := document.ModelRemains[matched]
	if entry.Interval == nil || entry.Weekly == nil {
		return Observation{}, fmt.Errorf("%w: model_name %q is missing a remaining percentage", ErrInvalid, p.cfg.ModelName)
	}
	for _, percent := range []float64{*entry.Interval, *entry.Weekly} {
		if math.IsNaN(percent) || math.IsInf(percent, 0) || percent < 0 || percent > 100 {
			return Observation{}, fmt.Errorf("%w: model_name %q remaining percentage %v is outside [0,100]", ErrInvalid, p.cfg.ModelName, percent)
		}
	}
	return Observation{RemainingPercent: math.Min(*entry.Interval, *entry.Weekly)}, nil
}
