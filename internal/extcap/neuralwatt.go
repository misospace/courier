package extcap

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"strings"
)

// ProviderNeuralwatt names the builtin Neuralwatt adapter (#984). It observes
// the remaining included energy of a Neuralwatt Cloud subscription.
const ProviderNeuralwatt = "neuralwatt"

const (
	neuralwattDefaultBaseURL   = "https://api.neuralwatt.com"
	neuralwattQuotaPath        = "/v1/quota"
	maxNeuralwattResponseBytes = 1 << 20
)

// neuralwattProvider reads the account-wide quota endpoint. The API key is
// resolved per call so a rotated Secret is picked up without a restart, and
// it never enters an error string or log line.
type neuralwattProvider struct {
	cfg    CheckConfig
	client *http.Client
	lookup TokenFunc
}

func newNeuralwattProvider(cfg CheckConfig, client *http.Client, lookup TokenFunc) (*neuralwattProvider, error) {
	// The quota document is account-wide, so a model name names nothing
	// the endpoint meters.
	if cfg.ModelName != "" {
		return nil, fmt.Errorf("check %q: provider %q has no model dimension; modelName %q is not supported", cfg.CapacityID, cfg.ProviderName, cfg.ModelName)
	}
	if lookup == nil {
		return nil, fmt.Errorf("check %q: provider %q requires a token lookup function", cfg.CapacityID, cfg.ProviderName)
	}
	if client == nil {
		client = NewHTTPClient()
	}
	return &neuralwattProvider{cfg: cfg, client: client, lookup: lookup}, nil
}

// neuralwattQuotaResponse decodes only the two sections that gate admission.
// balance.credits_remaining_usd is paid overage and daily_free_energy is a
// model-specific daily bonus; neither ever gates, so neither is decoded.
type neuralwattQuotaResponse struct {
	Subscription *neuralwattSubscription `json:"subscription"`
	Key          *neuralwattKey          `json:"key"`
}

// neuralwattSubscription is the included-energy window of the account's
// subscription. The fields are pointers so "absent" is distinguishable from
// null or zero.
type neuralwattSubscription struct {
	KwhIncluded  *float64 `json:"kwh_included"`
	KwhRemaining *float64 `json:"kwh_remaining"`
	InOverage    *bool    `json:"in_overage"`
}

// neuralwattKey is the per-key view; only its spending allowance is read.
type neuralwattKey struct {
	Allowance *neuralwattAllowance `json:"allowance"`
}

// neuralwattAllowance is the per-key USD spending allowance: the cap and how
// much of it is left.
type neuralwattAllowance struct {
	LimitUSD     *float64 `json:"limit_usd"`
	RemainingUSD *float64 `json:"remaining_usd"`
	Blocked      *bool    `json:"blocked"`
}

// Remaining fetches the quota endpoint and returns the remaining percent of
// the subscription's included energy, lowered by the per-key spending
// allowance when the document carries one: the binding constraint wins. A
// subscription in overage or a blocked key reports no remaining allowance.
// An account with no subscription has no included capacity, so its credits —
// paid overage that never gates — cannot stand in for one.
func (p *neuralwattProvider) Remaining(ctx context.Context) (float64, error) {
	token, err := p.lookup(ctx, p.cfg.CredentialSecretName, p.cfg.CredentialSecretKey)
	if err != nil {
		return 0, fmt.Errorf("neuralwatt: resolve credential secret %q key %q: %w", p.cfg.CredentialSecretName, p.cfg.CredentialSecretKey, err)
	}
	endpoint := strings.TrimSuffix(p.cfg.BaseURL, "/") + neuralwattQuotaPath
	var document neuralwattQuotaResponse
	if err := fetchQuotaDocument(ctx, p.client, endpoint, "neuralwatt", "Bearer "+token, maxNeuralwattResponseBytes, &document); err != nil {
		return 0, err
	}
	if document.Subscription == nil {
		return 0, fmt.Errorf("%w: the account carries no subscription and no included capacity", ErrInvalid)
	}
	sub := document.Subscription
	// An in-overage subscription has no remaining included allowance even
	// when the energy fields are missing: paid overage never gates as spare
	// capacity, so the reading is zero, symmetric with a blocked key.
	if sub.InOverage != nil && *sub.InOverage {
		return 0, nil
	}
	if sub.KwhIncluded == nil || sub.KwhRemaining == nil {
		return 0, fmt.Errorf("%w: the subscription is missing its included-energy fields", ErrInvalid)
	}
	included, remaining := *sub.KwhIncluded, *sub.KwhRemaining
	if math.IsNaN(included) || math.IsInf(included, 0) || math.IsNaN(remaining) || math.IsInf(remaining, 0) {
		return 0, fmt.Errorf("%w: the subscription carries a non-finite energy value", ErrInvalid)
	}
	if included <= 0 {
		return 0, fmt.Errorf("%w: the subscription includes no energy", ErrInvalid)
	}
	if remaining < 0 || remaining > included {
		return 0, fmt.Errorf("%w: remaining energy %v is outside [0,%v]", ErrInvalid, remaining, included)
	}
	percent := remaining / included * 100
	var allowance *neuralwattAllowance
	if document.Key != nil {
		allowance = document.Key.Allowance
	}
	if allowance == nil {
		return percent, nil
	}
	if allowance.Blocked != nil && *allowance.Blocked {
		return 0, nil
	}
	if allowance.LimitUSD == nil || allowance.RemainingUSD == nil {
		return 0, fmt.Errorf("%w: the key allowance is missing its USD fields", ErrInvalid)
	}
	limit, keyRemaining := *allowance.LimitUSD, *allowance.RemainingUSD
	if math.IsNaN(limit) || math.IsInf(limit, 0) || math.IsNaN(keyRemaining) || math.IsInf(keyRemaining, 0) {
		return 0, fmt.Errorf("%w: the key allowance carries a non-finite USD value", ErrInvalid)
	}
	if limit <= 0 {
		return 0, fmt.Errorf("%w: the key allowance carries no spending limit", ErrInvalid)
	}
	if keyRemaining < 0 || keyRemaining > limit {
		return 0, fmt.Errorf("%w: allowance remaining %v is outside [0,%v]", ErrInvalid, keyRemaining, limit)
	}
	return math.Min(percent, keyRemaining/limit*100), nil
}
