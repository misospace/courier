package extcap

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
	"time"
)

// ProviderNeuralwatt names the builtin Neuralwatt adapter (#984). It observes
// the remaining included energy of a Neuralwatt Cloud subscription.
const ProviderNeuralwatt = "neuralwatt"

const (
	neuralwattDefaultBaseURL   = "https://api.neuralwatt.com"
	neuralwattQuotaPath        = "/v1/quota"
	maxNeuralwattResponseBytes = 1 << 20
	// neuralwattStaleTolerance forgives a billing period that closed just
	// before the document was fetched: the reading was taken while the period
	// was still open.
	neuralwattStaleTolerance = time.Minute
	// neuralwattMaxSnapshotAge bounds how old the quota document's own
	// snapshot may be. Neuralwatt documents the response can be up to 30
	// seconds old, so the bound allows that lag plus transport and clock
	// slack. It is Courier's policy, not a vendor guarantee.
	neuralwattMaxSnapshotAge = time.Minute
	// neuralwattFutureSkew tolerates the clock difference between this
	// process and the provider, so a snapshot stamped slightly ahead of the
	// local clock is not malformed. A snapshot beyond it is implausible.
	neuralwattFutureSkew = time.Minute
	// neuralwattBillingMonthly is the billing interval whose renewal
	// refreshes the included energy. An annual interval refreshes the energy
	// monthly too, but states only the annual period end.
	neuralwattBillingMonthly = "month"
)

// neuralwattProvider reads the account-wide quota endpoint. The API key is
// resolved per call so a rotated Secret is picked up without a restart, and
// it never enters an error string or log line.
type neuralwattProvider struct {
	cfg    CheckConfig
	client *http.Client
	lookup TokenFunc
	// now is the time source for the billing-period cutoff; tests inject a
	// fixed clock.
	now func() time.Time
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
	return &neuralwattProvider{cfg: cfg, client: client, lookup: lookup, now: time.Now}, nil
}

// neuralwattQuotaResponse decodes the document's own generation time and the
// two sections that gate admission. The plan name and the subscription status
// never change the reading. balance.credits_remaining_usd is paid overage,
// and daily_free_energy is a model-specific daily bonus. Neither ever gates,
// so neither is decoded.
type neuralwattQuotaResponse struct {
	SnapshotAt   *string                 `json:"snapshot_at"`
	Subscription *neuralwattSubscription `json:"subscription"`
	// Key stays raw so an omitted section is distinguishable from an
	// explicit null one; neuralwattKeyAllowance is its only reader.
	Key json.RawMessage `json:"key"`
}

// neuralwattSubscription is the included-energy window of the account's
// subscription, measured in kWh. The fields are pointers so "absent" is
// distinguishable from null or zero.
type neuralwattSubscription struct {
	KwhIncluded      *float64 `json:"kwh_included"`
	KwhRemaining     *float64 `json:"kwh_remaining"`
	InOverage        *bool    `json:"in_overage"`
	BillingInterval  *string  `json:"billing_interval"`
	CurrentPeriodEnd *string  `json:"current_period_end"`
}

// neuralwattKey is the per-key view; only its spending allowance is read.
// The allowance stays raw so an omitted field is distinguishable from an
// explicit null one.
type neuralwattKey struct {
	Allowance json.RawMessage `json:"allowance"`
}

// neuralwattAllowance is the per-key spending allowance, measured in USD: the
// cap, how much of it is left, and the period it refreshes on.
type neuralwattAllowance struct {
	LimitUSD     *float64 `json:"limit_usd"`
	RemainingUSD *float64 `json:"remaining_usd"`
	Blocked      *bool    `json:"blocked"`
	Period       *string  `json:"period"`
}

// Observe fetches the quota endpoint and returns the remaining percent of
// the subscription's included energy, lowered by the per-key spending
// allowance when the document states one: the binding constraint wins, and
// the reset semantics reported are the binding limit's own. A subscription in
// overage or a blocked key reports no remaining allowance; a subscription
// that states no overage status, a document that omits the key section or its
// allowance, or an allowance that states no blocked status is an invalid
// observation, because an unstated gate never reads as open. Only an explicit
// null key section or allowance states that no spending limit is configured.
// An account with no subscription has no included capacity, so its credits —
// paid overage that never gates — cannot stand in for one.
//
// The document's own snapshot time bounds the reading's age: a successful
// response can carry an allowance that has since been spent, so a snapshot
// older than the bound fails closed as stale before any reading is returned.
// The returned observation carries the snapshot's effective expiry, so the
// registry ages the posture out at the provider freshness bound instead of
// only at its own staleness TTL.
func (p *neuralwattProvider) Observe(ctx context.Context) (Observation, error) {
	token, err := p.lookup(ctx, p.cfg.CredentialSecretName, p.cfg.CredentialSecretKey)
	if err != nil {
		return Observation{}, fmt.Errorf("neuralwatt: resolve credential secret %q key %q: %w", p.cfg.CredentialSecretName, p.cfg.CredentialSecretKey, err)
	}
	endpoint := strings.TrimSuffix(p.cfg.BaseURL, "/") + neuralwattQuotaPath
	var document neuralwattQuotaResponse
	if err := fetchQuotaDocument(ctx, p.client, endpoint, "neuralwatt", "Bearer "+token, maxNeuralwattResponseBytes, &document); err != nil {
		return Observation{}, err
	}
	now := p.now()
	maxAge := p.snapshotMaxAge()
	snapshotAt, err := neuralwattSnapshotFresh(document.SnapshotAt, now, maxAge)
	if err != nil {
		return Observation{}, err
	}
	freshUntil := snapshotAt.Add(maxAge)
	if document.Subscription == nil {
		return Observation{}, fmt.Errorf("%w: the account carries no subscription and no included capacity", ErrInvalid)
	}
	sub := document.Subscription
	// The included energy is a monthly allowance on every plan, so its cycle
	// is always monthly.
	subscription := Observation{ResetCycle: ResetCycleMonthly}
	resetAt, expiryBound, err := neuralwattSubscriptionReset(sub, now)
	if err != nil {
		return Observation{}, err
	}
	// The billing period bounds the expiry too: past the period end plus its
	// tolerance the document describes a closed period, not a current allowance.
	if !expiryBound.IsZero() && expiryBound.Before(freshUntil) {
		freshUntil = expiryBound
	}
	subscription.ResetAt = resetAt
	subscription.FreshUntil = freshUntil
	// An unstated overage status does not establish that the subscription is
	// outside paid overage, so it fails closed instead of reading as open.
	if sub.InOverage == nil {
		return Observation{}, fmt.Errorf("%w: the subscription states no overage status", ErrInvalid)
	}
	// An in-overage subscription has no remaining included allowance even
	// when the energy fields are missing: paid overage never gates as spare
	// capacity, so the reading is zero, symmetric with a blocked key.
	if *sub.InOverage {
		subscription.RemainingPercent = 0
		return subscription, nil
	}
	if sub.KwhIncluded == nil || sub.KwhRemaining == nil {
		return Observation{}, fmt.Errorf("%w: the subscription is missing its included-energy fields", ErrInvalid)
	}
	included, remaining := *sub.KwhIncluded, *sub.KwhRemaining
	if math.IsNaN(included) || math.IsInf(included, 0) || math.IsNaN(remaining) || math.IsInf(remaining, 0) {
		return Observation{}, fmt.Errorf("%w: the subscription carries a non-finite energy value", ErrInvalid)
	}
	if included <= 0 {
		return Observation{}, fmt.Errorf("%w: the subscription includes no energy", ErrInvalid)
	}
	if remaining < 0 || remaining > included {
		return Observation{}, fmt.Errorf("%w: remaining energy %v is outside [0,%v]", ErrInvalid, remaining, included)
	}
	percent := remaining / included * 100
	allowance, err := neuralwattKeyAllowance(document.Key)
	if err != nil {
		return Observation{}, err
	}
	if allowance == nil {
		subscription.RemainingPercent = percent
		return subscription, nil
	}
	// The allowance states the cycle it refreshes on, never the instant.
	allowanceCycle, err := neuralwattAllowanceCycle(allowance)
	if err != nil {
		return Observation{}, err
	}
	// An unstated blocked status does not establish that the key is
	// unblocked, so it fails closed instead of reading as open.
	if allowance.Blocked == nil {
		return Observation{}, fmt.Errorf("%w: the key allowance states no blocked status", ErrInvalid)
	}
	if *allowance.Blocked {
		return Observation{RemainingPercent: 0, ResetCycle: allowanceCycle, FreshUntil: freshUntil}, nil
	}
	if allowance.LimitUSD == nil || allowance.RemainingUSD == nil {
		return Observation{}, fmt.Errorf("%w: the key allowance is missing its USD fields", ErrInvalid)
	}
	limit, keyRemaining := *allowance.LimitUSD, *allowance.RemainingUSD
	if math.IsNaN(limit) || math.IsInf(limit, 0) || math.IsNaN(keyRemaining) || math.IsInf(keyRemaining, 0) {
		return Observation{}, fmt.Errorf("%w: the key allowance carries a non-finite USD value", ErrInvalid)
	}
	if limit <= 0 {
		return Observation{}, fmt.Errorf("%w: the key allowance carries no spending limit", ErrInvalid)
	}
	if keyRemaining < 0 || keyRemaining > limit {
		return Observation{}, fmt.Errorf("%w: allowance remaining %v is outside [0,%v]", ErrInvalid, keyRemaining, limit)
	}
	keyPercent := keyRemaining / limit * 100
	// The allowance binds only when its percent is strictly lower, so a tie
	// keeps the subscription's semantics. An exhausted allowance binds even on
	// a tie, because its zero is the binding limit.
	if keyPercent == 0 || keyPercent < percent {
		return Observation{RemainingPercent: keyPercent, ResetCycle: allowanceCycle, FreshUntil: freshUntil}, nil
	}
	subscription.RemainingPercent = percent
	return subscription, nil
}

// snapshotMaxAge returns the bound on the quota document's own age:
// Courier's policy bound, lowered to the check's maxAgeSeconds when the check
// sets a stricter freshness policy.
func (p *neuralwattProvider) snapshotMaxAge() time.Duration {
	if p.cfg.MaxAgeSeconds > 0 {
		if d := time.Duration(p.cfg.MaxAgeSeconds) * time.Second; d < neuralwattMaxSnapshotAge {
			return d
		}
	}
	return neuralwattMaxSnapshotAge
}

// neuralwattSnapshotFresh validates the quota document's own generation time
// against the local clock and returns the validated instant. A document that
// states no timestamp, or one that is not an RFC 3339 instant, is malformed:
// an observation whose age cannot be known cannot be trusted. A timestamp
// beyond the clock-skew tolerance is equally implausible. A snapshot older
// than the bound is a stale observation: it describes an allowance that may
// since have been spent.
func neuralwattSnapshotFresh(snapshotAt *string, now time.Time, maxAge time.Duration) (time.Time, error) {
	if snapshotAt == nil {
		return time.Time{}, fmt.Errorf("%w: the quota document states no snapshot time", ErrInvalid)
	}
	at, err := time.Parse(time.RFC3339, *snapshotAt)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: the snapshot time is not an RFC 3339 timestamp", ErrInvalid)
	}
	if ahead := at.Sub(now); ahead > neuralwattFutureSkew {
		return time.Time{}, fmt.Errorf("%w: the snapshot is stamped %s ahead of this clock", ErrInvalid, ahead.Round(time.Second))
	}
	if age := now.Sub(at); age > maxAge {
		return time.Time{}, fmt.Errorf("%w: the snapshot was taken %s ago, over the %s bound", ErrStaleObservation, age.Round(time.Second), maxAge)
	}
	return at, nil
}

// neuralwattSubscriptionReset returns the included-energy allowance's reset
// instant — the billing period end, but only when the plan renews monthly —
// and the billing-period expiry bound: the period end plus its tolerance, past
// which the document describes a closed period, not a current allowance.
func neuralwattSubscriptionReset(sub *neuralwattSubscription, now time.Time) (time.Time, time.Time, error) {
	if sub.CurrentPeriodEnd == nil {
		return time.Time{}, time.Time{}, nil
	}
	end, err := time.Parse(time.RFC3339, *sub.CurrentPeriodEnd)
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("%w: the subscription period end is not an RFC 3339 timestamp", ErrInvalid)
	}
	expiryBound := end.Add(neuralwattStaleTolerance)
	if expiryBound.Before(now) {
		return time.Time{}, time.Time{}, fmt.Errorf("%w: the subscription billing period already closed", ErrStaleObservation)
	}
	// An annual plan still refreshes its included energy monthly, every 30
	// days from the billing start date, so its period end is no refresh
	// instant: Courier never derives a reset boundary itself.
	if sub.BillingInterval != nil && *sub.BillingInterval == neuralwattBillingMonthly {
		return end, expiryBound, nil
	}
	return time.Time{}, expiryBound, nil
}

// neuralwattKeyAllowance reads the document's raw key section into its
// spending allowance. The vendor contract states the allowance is always
// present, and an explicit null states that no spending limit is configured;
// an omitted key section or allowance field states nothing, so it fails
// closed instead of reading as no limit.
func neuralwattKeyAllowance(keyRaw json.RawMessage) (*neuralwattAllowance, error) {
	if len(keyRaw) == 0 {
		return nil, fmt.Errorf("%w: the document states no key section", ErrInvalid)
	}
	if string(keyRaw) == "null" {
		return nil, nil
	}
	var key neuralwattKey
	if err := json.Unmarshal(keyRaw, &key); err != nil {
		return nil, fmt.Errorf("%w: the key section is not an object", ErrInvalid)
	}
	if len(key.Allowance) == 0 {
		return nil, fmt.Errorf("%w: the key states no allowance", ErrInvalid)
	}
	if string(key.Allowance) == "null" {
		return nil, nil
	}
	var allowance neuralwattAllowance
	if err := json.Unmarshal(key.Allowance, &allowance); err != nil {
		return nil, fmt.Errorf("%w: the key allowance is not an object", ErrInvalid)
	}
	return &allowance, nil
}

// neuralwattAllowanceCycle maps the allowance's stated period onto the closed
// reset-cycle vocabulary. A missing or unknown period is an invalid
// observation: the document states no window for the limit that may bind.
func neuralwattAllowanceCycle(allowance *neuralwattAllowance) (string, error) {
	if allowance.Period == nil {
		return "", fmt.Errorf("%w: the key allowance states no period", ErrInvalid)
	}
	switch *allowance.Period {
	case "daily":
		return ResetCycleDaily, nil
	case "weekly":
		return ResetCycleWeekly, nil
	case "monthly":
		return ResetCycleMonthly, nil
	default:
		return "", fmt.Errorf("%w: the key allowance states an unknown period %q", ErrInvalid, *allowance.Period)
	}
}
