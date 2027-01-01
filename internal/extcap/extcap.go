// Package extcap observes external provider capacity for Courier's durable
// capacity identities and answers a bounded admission posture per identity
// (#981). It is an opt-in seam: a capacity identity with no configured check
// is unrestricted, and a configured identity whose observation is missing,
// stale, malformed, duplicate, or unavailable fails closed — unknown blocks
// new work while runs already admitted finish.
//
// The package owns the observer contract, the builtin adapter table and its
// adapters, threshold hysteresis, and the TTL'd observation cache. It never
// touches LaneProfile spec: the key is the effective capacity identity the
// controller already derives (LaneProfile.CapacityIdentity).
package extcap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"
)

// State is the bounded admission posture of one external capacity identity.
// Only StateAvailable admits new work; StateBlocked is a confirmed threshold
// breach and StateUnknown is fail-closed absence (never observed, failed,
// stale, or invalid).
type State string

const (
	StateAvailable State = "available"
	StateBlocked   State = "blocked"
	StateUnknown   State = "unknown"
)

// Posture reasons form a closed vocabulary: nothing provider-authored reaches
// a posture, so status surfaces can render Reason verbatim.
const (
	// ReasonWithinThreshold: a fresh observation sits on the admitted side
	// of the hysteresis fold.
	ReasonWithinThreshold = "within-threshold"
	// ReasonBelowBlock: a fresh observation fell to or below the block
	// threshold.
	ReasonBelowBlock = "below-block-threshold"
	// ReasonBelowResume: the latest observation sits inside the hysteresis
	// band — above the block threshold but below the resume threshold — so
	// it neither confirms the breach nor earns the identity back.
	ReasonBelowResume = "below-resume-threshold"
	// ReasonNeverObserved: no successful observation exists yet, so the
	// identity fails closed.
	ReasonNeverObserved = "never-observed"
	// ReasonProviderError: the latest fetch failed (transport, non-2xx, or
	// a provider-reported business error).
	ReasonProviderError = "provider-error"
	// ReasonInvalid: the latest response parsed but carried an unexpected
	// model set: a missing or duplicate configured model, or a missing or
	// out-of-range remaining percentage.
	ReasonInvalid = "invalid-observation"
	// ReasonStale: the latest reading is too old to trust — either the
	// latest successful observation aged past the check's staleness TTL or
	// past the freshness bound its provider states on the reading's own data
	// time, or the latest fetch reported a well-formed but too-old backend
	// reading.
	ReasonStale = "stale"
	// ReasonSlotUnavailable: the percent posture is available but the
	// check's slot availability is not, so the slot ceiling withholds
	// admission. The admission gate synthesizes this posture; providers
	// never emit it.
	ReasonSlotUnavailable = "slot-unavailable"
)

// Reset cycles form a closed vocabulary, like the posture reasons: an
// adapter maps its provider's own wording onto one of these, so nothing
// provider-authored reaches a posture. The empty string means the provider
// states no cycle.
const (
	ResetCycleDaily   = "daily"
	ResetCycleWeekly  = "weekly"
	ResetCycleMonthly = "monthly"
)

// Posture is what admission gates and status surfaces read for one capacity
// identity. It carries no provider-authored text.
type Posture struct {
	State  State
	Reason string
	// RemainingPercent is the folded remaining percentage of the latest
	// successful observation; it is meaningful only when State is not
	// StateUnknown.
	RemainingPercent float64
	// ObservedAt is the latest successful observation time; zero when none
	// exists. A non-zero ObservedAt with StateUnknown means the observation
	// went stale or a later fetch failed.
	ObservedAt time.Time
	// BlockedSince is when the posture last transitioned from
	// StateAvailable to non-available; zero while available.
	BlockedSince time.Time
	// ResetAt is the instant the limit that bound the latest successful
	// observation refreshes; the zero time means the provider states no
	// reset instant.
	ResetAt time.Time
	// ResetCycle names the recurring cycle that limit refreshes on, from the
	// closed reset-cycle vocabulary; empty means the provider states none.
	ResetCycle string
}

// CapacityPosturer is the admission seam between a Registry and its
// consumers (#981): ok=false means no check is configured for the identity
// and gates treat it as unrestricted. *Registry implements it, and the
// controller's admission gate, the source runner's discovery pause, and the
// wiring binding the registry to both share this one declaration.
type CapacityPosturer interface {
	Posture(capacityID string) (Posture, bool)
}

// CheckConfig is one opt-in external capacity check pinned to a durable
// capacity identity.
type CheckConfig struct {
	// CapacityID matches LaneProfile.CapacityIdentity: the lane's
	// capacityGroup when set, otherwise the lane name.
	CapacityID   string `json:"capacityID" yaml:"capacityID"`
	ProviderName string `json:"provider" yaml:"provider"`
	// ModelName selects the provider's per-model entry; it is matched
	// exactly and must resolve to exactly one entry. A builtin provider
	// pinned to one measured model defaults an empty name to it and
	// rejects any other value.
	ModelName string `json:"modelName" yaml:"modelName"`
	// AccountID pins the upstream account a reading must belong to. Providers
	// that require account binding reject an empty value; providers that report
	// no account reject a configured value (#985).
	AccountID string `json:"accountId,omitempty" yaml:"accountId,omitempty"`
	// BlockAtPercent and ResumeAtPercent are pointers so an explicit 0 is
	// distinguishable from an unset key: unset takes the default, while an
	// explicit value (0 included) is validated and rejected when outside
	// [1,100].
	BlockAtPercent  *float64 `json:"blockAtPercent,omitempty" yaml:"blockAtPercent,omitempty"`
	ResumeAtPercent *float64 `json:"resumeAtPercent,omitempty" yaml:"resumeAtPercent,omitempty"`
	// PollIntervalSeconds and TimeoutSeconds are pointers so an explicit 0 or
	// negative is distinguishable from an unset key: unset takes the default,
	// while an explicit value is range-checked and rejected when out of bounds.
	PollIntervalSeconds *int `json:"pollIntervalSeconds,omitempty" yaml:"pollIntervalSeconds,omitempty"`
	TimeoutSeconds      *int `json:"timeoutSeconds,omitempty" yaml:"timeoutSeconds,omitempty"`
	// MaxAgeSeconds bounds how old a successful observation may be before
	// the identity fails closed as stale. Zero defaults to twice the poll
	// interval (one missed poll tolerated); a set value must be at least the
	// poll interval, so an identity never staleness-flaps between polls.
	MaxAgeSeconds int `json:"maxAgeSeconds,omitempty" yaml:"maxAgeSeconds,omitempty"`
	// EngineCapacity is the shared inference engine's total concurrent slot
	// count. Zero means no slot policy is configured; the ceiling and
	// reservation fields below require it.
	EngineCapacity int `json:"engineCapacity,omitempty" yaml:"engineCapacity,omitempty"`
	// EngineCeilingPercent caps the share of EngineCapacity usable for new
	// starts, in (0,100]; unset takes DefaultEngineCeilingPercent.
	EngineCeilingPercent *float64 `json:"engineCeilingPercent,omitempty" yaml:"engineCeilingPercent,omitempty"`
	// ReservedSlots holds back slots from the usable ceiling for other work.
	ReservedSlots int `json:"reservedSlots,omitempty" yaml:"reservedSlots,omitempty"`
	// Query is a provider-specific observation expression. The prometheus
	// adapter runs it as an instant query against its baseURL; providers with
	// no query dimension reject a set value (#982).
	Query string `json:"query,omitempty" yaml:"query,omitempty"`
	// SlotActiveQuery and SlotQueuedQuery are prometheus-only instant
	// queries returning the engine's active and queued slot counts. When
	// both are set, each poll ingests a SlotSample built from them; they
	// must be set together and require engineCapacity, so the slot tracker
	// has a policy to calculate against. A percent query alone cannot
	// distinguish one free slot from several (#1243).
	SlotActiveQuery string `json:"slotActiveQuery,omitempty" yaml:"slotActiveQuery,omitempty"`
	SlotQueuedQuery string `json:"slotQueuedQuery,omitempty" yaml:"slotQueuedQuery,omitempty"`
	// SlotCapacityURL is a JSON endpoint that self-describes the engine's
	// total seat count (for example the engine's /props, which reports
	// max_num_seqs or parallel). When set, the registry discovers the
	// capacity from it on each poll, so a model swap or a capacity change
	// needs no config edit; an explicit engineCapacity overrides it.
	// Requires slot queries, and is Prometheus-only like them.
	SlotCapacityURL string `json:"slotCapacityURL,omitempty" yaml:"slotCapacityURL,omitempty"`
	// MaxSampleAgeSeconds bounds how old a prometheus query result may be:
	// the adapter fails a reading closed as stale once the result's own
	// timestamp is older than this (#982). Prometheus stamps that timestamp
	// with the query's evaluation time, so the bound catches a cached or
	// replayed response document, not an aged source sample: the query must
	// drop its own output when its inputs go stale. Distinct from
	// MaxAgeSeconds, which bounds Courier's own time since the last
	// successful fetch. Providers without a backend sample reject a set value.
	MaxSampleAgeSeconds int `json:"maxSampleAgeSeconds,omitempty" yaml:"maxSampleAgeSeconds,omitempty"`
	// BaseURL overrides the provider endpoint origin. It must be https
	// unless the host is loopback, so a subscription token never leaves the
	// cluster in plaintext. A provider that allows an insecure origin may
	// use plain http only when the check carries no credential.
	BaseURL string `json:"baseURL,omitempty" yaml:"baseURL,omitempty"`
	// CredentialSecretRef names the Kubernetes Secret key carrying the
	// provider subscription token. Inline token values do not exist in
	// this configuration surface. A provider that needs no credential (an
	// unauthenticated in-cluster endpoint) may omit both.
	CredentialSecretName string `json:"credentialSecretName,omitempty" yaml:"credentialSecretName,omitempty"`
	CredentialSecretKey  string `json:"credentialSecretKey,omitempty" yaml:"credentialSecretKey,omitempty"`
}

// Defaults for a CheckConfig. Block at 50% or below, resume only at 60% or
// above: an unknown reading inside the band never resumes (#981).
const (
	DefaultBlockAtPercent  = 50.0
	DefaultResumeAtPercent = 60.0
	// DefaultEngineCeilingPercent is the usable share of a shared engine's
	// capacity when a check sets engineCapacity but no ceiling.
	DefaultEngineCeilingPercent = 70.0
	DefaultPollInterval         = 60 * time.Second
	DefaultTimeout              = 10 * time.Second
	MinPollInterval             = 5 * time.Second
	MaxPollInterval             = time.Hour
	MinTimeout                  = time.Second
	MaxTimeout                  = 2 * time.Minute
	StalenessTTLMultiplier      = 2
	MinFreshness                = 5 * time.Second
	MaxFreshness                = 24 * time.Hour
)

// TokenFunc resolves one Secret key reference to its current value. The
// Registry calls it per fetch so a rotated key is picked up without a
// restart; an error fails the fetch closed.
type TokenFunc func(ctx context.Context, secretName, secretKey string) (string, error)

// errRedirectRefused is the fixed refusal text. net/http wraps a
// CheckRedirect error in a url.Error quoting the redirect target verbatim,
// and a Location query can carry the echoed bearer, so the wrapped error is
// only ever matched with errors.Is and never quoted.
var errRedirectRefused = errors.New("extcap: redirect refused")

// NewHTTPClient returns the client for provider fetches when Options gives
// none: any redirect is refused, because the remains endpoint is one
// documented GET and following a redirect could carry the subscription
// bearer to a destination the check did not pin (#981).
func NewHTTPClient() *http.Client {
	return &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return errRedirectRefused
	}}
}

// fetchQuotaDocument GETs the endpoint and decodes its JSON document under
// the fetch policy every builtin adapter shares: one GET carrying Accept
// application/json and an optional bearer credential verbatim, any redirect
// refused, the response drained and bounded at maxBytes, and error text
// that quotes neither the endpoint nor any credential — prefix names the
// provider in errors. bearerValue is "" when the endpoint takes no
// credential.
func fetchQuotaDocument(ctx context.Context, client *http.Client, endpoint, prefix, bearerValue string, maxBytes int, document any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return fmt.Errorf("%s: build request: %w", prefix, err)
	}
	if bearerValue != "" {
		req.Header.Set("Authorization", bearerValue)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		// Fixed-text refusal or the bare transport cause: both the
		// redirect wrapper and url.Error quote a URL, and an admin-set
		// baseURL path or a poisoned Location can carry the credential.
		if errors.Is(err, errRedirectRefused) {
			return errRedirectRefused
		}
		var targetErr *url.Error
		if errors.As(err, &targetErr) {
			return fmt.Errorf("%s: request failed: %w", prefix, targetErr.Err)
		}
		return fmt.Errorf("%s: request failed: %w", prefix, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, int64(maxBytes)))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: unexpected HTTP status %d", prefix, resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, int64(maxBytes)+1))
	if err != nil {
		return fmt.Errorf("%s: read response: %w", prefix, err)
	}
	if len(body) > maxBytes {
		return fmt.Errorf("%s: response exceeds %d bytes", prefix, maxBytes)
	}
	if err := json.Unmarshal(body, document); err != nil {
		return fmt.Errorf("%s: decode response: %w", prefix, err)
	}
	return nil
}

// Observation is one provider reading: the remaining percentage of the
// binding limit and the reset semantics of that limit.
type Observation struct {
	// RemainingPercent is the remaining percentage of the binding limit, in
	// [0,100].
	RemainingPercent float64
	// ResetAt is the instant the binding limit refreshes, when the provider
	// states one. The zero time means the provider states no reset instant.
	ResetAt time.Time
	// ResetCycle names the recurring cycle the binding limit refreshes on.
	// It is one of the ResetCycle* values: a closed vocabulary, so nothing
	// provider-authored reaches a posture.
	ResetCycle string
	// FreshUntil is the instant past which the reading must not authorize
	// work, when the provider stamps its data with a generation time and
	// bounds that data's age. The zero time means the provider states no
	// data-time bound and the registry ages the reading on its staleness
	// TTL alone. The registry fails the posture closed as stale at the
	// earlier of this instant and its own TTL.
	FreshUntil time.Time
}

// Provider fetches one validated remaining-percentage reading for a check
// (0..100). Any error is fail-closed: the Registry records only its
// closed-vocabulary class, and error text never reaches logs, Postures, or
// status surfaces — adapters must keep URLs and credentials out of it. The
// observation also carries the reset semantics of the limit that bound the
// reading, and the reading's effective expiry when the provider bounds the
// age of its own data.
type Provider interface {
	Observe(ctx context.Context) (Observation, error)
}

// SlotObserver is the optional producer half of a Provider: it reads the
// engine's active and queued slot counts and returns one SlotSample. The
// Registry ingests the sample into the check's slot tracker on every poll
// when the provider implements it; a provider that cannot read slot counts
// leaves the tracker untouched and availability stays unknown. The sample's
// ID must be unique per poll: a replayed ID fails closed in the tracker.
type SlotObserver interface {
	ObserveSlots(ctx context.Context) (SlotSample, error)
}

// CapacityObserver is the optional capacity-discovery half of a Provider:
// it reads the engine's total seat count from the engine itself. The
// Registry applies a discovered capacity to the check's slot tracker on
// every poll, so a model swap or a capacity change needs no config edit;
// a failed discovery keeps the last discovered capacity. A provider that
// cannot self-describe its capacity leaves the tracker to its static
// engineCapacity.
type CapacityObserver interface {
	ObserveCapacity(ctx context.Context) (int, error)
}

// Options wires a Registry. The zero value uses production defaults except
// LookupToken, which builtin adapters holding credential references require.
type Options struct {
	// Now is the time source, injectable so tests never sleep.
	Now func() time.Time
	// HTTPClient issues provider requests; nil uses a default client and
	// bounds each fetch by context timeout.
	HTTPClient *http.Client
	// LookupToken resolves check credential Secret references.
	LookupToken TokenFunc
	// NewProvider overrides provider construction; tests inject fakes.
	NewProvider func(cfg CheckConfig, client *http.Client, lookup TokenFunc) (Provider, error)
}

// Snapshot is one check's configuration plus current posture, for metrics
// and status surfaces.
type Snapshot struct {
	CapacityID   string
	Provider     string
	ModelName    string
	BlockAt      float64
	ResumeAt     float64
	Posture      Posture
	Availability SlotAvailability
	// SlotConfigured reports whether the check configures a slot policy: a
	// positive engineCapacity with a ceiling in (0,100]. Only slot-configured
	// checks carry slot availability metrics; a percentage-only check has no
	// slot observation to expose.
	SlotConfigured bool
}

// SlotPolicy is arithmetic only: it derives the usable ceiling share from
// total capacity. Lifecycle callers use SlotTracker, which owns observations
// and reservations. A zero EngineCapacity means no slot policy, so no starts.
type SlotPolicy struct {
	EngineCapacity int
	CeilingPercent *float64 // nil takes DefaultEngineCeilingPercent
	ReservedSlots  int
}

// ceiling returns the configured ceiling percent and whether it lies in
// (0,100]. A NaN, infinite, non-positive, or above-100 ceiling is invalid.
func (p SlotPolicy) ceiling() (float64, bool) {
	ceiling := DefaultEngineCeilingPercent
	if p.CeilingPercent != nil {
		ceiling = *p.CeilingPercent
	}
	if math.IsNaN(ceiling) || math.IsInf(ceiling, 0) || ceiling <= 0 || ceiling > 100 {
		return 0, false
	}
	return ceiling, true
}

// hasEngineCapacity reports whether the policy configures an engine at
// all: a positive capacity with a ceiling in (0,100]. A valid ceiling that
// floors to zero usable slots still configures one, so lifecycle callers
// must not confuse it with an absent or invalid policy.
func (p SlotPolicy) hasEngineCapacity() bool {
	if p.EngineCapacity <= 0 {
		return false
	}
	_, ok := p.ceiling()
	return ok
}

// UsableSlots is the floored ceiling share of EngineCapacity. It is zero for
// a non-positive capacity, a ceiling outside (0,100], or a valid ceiling
// whose share of the capacity floors to zero.
func (p SlotPolicy) UsableSlots() int {
	if p.EngineCapacity <= 0 {
		return 0
	}
	ceiling, ok := p.ceiling()
	if !ok {
		return 0
	}
	// The shortest round-trip form keeps the configured decimal percentage:
	// SetFloat64 would floor one slot short (28.7% of 1000 is 287, not 286).
	rat, ok := new(big.Rat).SetString(strconv.FormatFloat(ceiling, 'f', -1, 64))
	if !ok {
		return 0
	}
	share := new(big.Rat).Mul(rat, big.NewRat(int64(p.EngineCapacity), 100))
	return int(new(big.Int).Quo(share.Num(), share.Denom()).Int64())
}

// SlotPolicy derives the slot policy a check configures; zero capacity
// means no slot policy.
func (cfg CheckConfig) SlotPolicy() SlotPolicy {
	return SlotPolicy{
		EngineCapacity: cfg.EngineCapacity,
		CeilingPercent: cfg.EngineCeilingPercent,
		ReservedSlots:  cfg.ReservedSlots,
	}
}

// Registry runs every configured check on its poll interval and answers
// admission postures. It implements manager.Runnable and reports
// NeedLeaderElection() == false: the read API and the metrics collector serve
// on every replica, so the (side-effect-free) observation must be live on
// every replica too, or a standby would serve a false never-observed posture.
// Admission and discovery consult it only on the leader, where those
// reconcilers and runners run.
//
// The surface gates and wiring rely on exactly these methods (implemented in
// registry.go):
//
//	func New(checks []CheckConfig, opts Options) (*Registry, error)
//	func (r *Registry) Posture(capacityID string) (Posture, bool)
//	func (r *Registry) Snapshots() []Snapshot
//	func (r *Registry) Start(ctx context.Context) error
//
// Posture reports ok=false for an identity with no check, which gates treat
// as unrestricted. Start fetches each check immediately, then on its poll
// interval, until ctx ends; fetch failures never abort the loop. The folded
// decision persists across fetches: once non-available, only a fresh
// observation at or above ResumeAtPercent returns the identity to available,
// and a fetch failure or a stale gap likewise drops a retained available
// decision, so release from fail-closed always requires a reading at or
// above ResumeAtPercent.
type Registry struct {
	checks []runtimeCheck
	// mu guards every runtimeCheck's observation state.
	mu sync.Mutex
}
