package harness

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/misospace/courier/internal/devenv"
)

// Capability states (HARNESS.md §5): healthy (probed and working) and
// unavailable (probed and not usable) are what the forge, model-binding, and
// workspace probes emit. Configured (declared and in use but not verified) is
// the third state of the settled vocabulary: a context budget the lane
// declared that the gateway could not confirm is configured, never healthy,
// and never a gate failure on its own.
const (
	StateConfigured  = "configured"
	StateHealthy     = "healthy"
	StateUnavailable = "unavailable"
)

// Capability is one probed semantic capability with a redacted reason.
// Detail never carries a secret value: probes report fixed categories and
// status codes, and broker-provided diagnostics are redacted server-side.
type Capability struct {
	Name   string `json:"name"`
	State  string `json:"state"`
	Detail string `json:"detail,omitempty"`
	// Required marks a capability the run cannot proceed without. Required
	// and unavailable fails the gate; optional capabilities are named and
	// the run proceeds degraded — capability health never silently drops a
	// degraded state, and never hard-gates an optional tool.
	Required bool `json:"required"`
	// Retryable marks an unavailable state caused by a transient transport
	// or availability failure (a broker still starting, one gateway hiccup):
	// re-probing can fix it. Non-retryable unavailability is configuration.
	Retryable bool `json:"retryable,omitempty"`
	// Availability names a classified provider-availability failure when a
	// model binding's unavailability is a provider condition (allowance
	// exhaustion, auth rejection) rather than a configuration error. It is
	// empty for non-model capabilities and for unclassified failures, and it
	// never carries provider response text.
	Availability ProviderAvailability `json:"availability,omitempty"`
}

// healthy/unavailable helpers keep state spellings in one place.
func healthy(name string, required bool) Capability {
	return Capability{Name: name, State: StateHealthy, Required: required}
}

// configured marks a declared capability in use but not verified, such as a
// context budget whose ceiling the gateway could not confirm.
func configured(name, detail string) Capability {
	return Capability{Name: name, State: StateConfigured, Detail: detail}
}

func unavailable(name string, required bool, detail string) Capability {
	return Capability{Name: name, State: StateUnavailable, Detail: detail, Required: required}
}

// unavailableClassified emits an unavailable required capability carrying the
// probe's retryability class.
func unavailableClassified(name, detail string, retryable bool) Capability {
	capability := unavailable(name, true, detail)
	capability.Retryable = retryable
	return capability
}

// BrokerProbeError carries a capability-read failure class. Transport-class
// failures are retryable; identity and request-shape failures are not.
type BrokerProbeError struct {
	Msg       string
	Retryable bool
}

func (e *BrokerProbeError) Error() string { return e.Msg }

// ProbeRetryable marks a probe error as transient: re-probing can succeed.
type ProbeRetryable struct{ Err error }

func (e *ProbeRetryable) Error() string { return e.Err.Error() }
func (e *ProbeRetryable) Unwrap() error { return e.Err }

// isProbeRetryable classifies a probe error. A transient GatewayError or an
// explicit ProbeRetryable wrapper is retryable; everything else is
// configuration the operator must fix.
func isProbeRetryable(err error) bool {
	if err == nil {
		return false
	}
	var retryable *ProbeRetryable
	if errors.As(err, &retryable) {
		return true
	}
	var transportErr *GatewayTransportError
	if errors.As(err, &transportErr) {
		return true
	}
	var gatewayErr *GatewayError
	if errors.As(err, &gatewayErr) {
		return gatewayErr.classification().Retryable
	}
	var brokerErr *BrokerProbeError
	if errors.As(err, &brokerErr) {
		return brokerErr.Retryable
	}
	return false
}

// BrokerProbeClient reaches the run's broker's typed API over TLS with the
// control pod's projected broker-audience token. The token is read per
// request from TokenSource: kubelet rotates the projected file, and a probe
// client holding the bytes it read at startup would report a stale identity.
type BrokerProbeClient struct {
	BaseURL     string
	TokenSource BrokerTokenSource
	CA          []byte
	HTTP        *http.Client

	// mu guards owned, the client built once and shared by every probe this
	// BrokerProbeClient makes for itself, so repeated probes reuse one idle
	// connection pool instead of accumulating abandoned ones.
	mu    sync.Mutex
	owned *http.Client
}

func (b *BrokerProbeClient) transport() (*http.Client, error) {
	if b.HTTP != nil {
		return b.HTTP, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.owned != nil {
		return b.owned, nil
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(b.CA) {
		return nil, &BrokerProbeError{Msg: "broker CA is unreadable"}
	}
	b.owned = &http.Client{
		Timeout: 30 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig:     &tls.Config{RootCAs: pool, ServerName: hostOnly(b.BaseURL), MinVersion: tls.VersionTLS13},
			MaxIdleConns:        brokerMaxIdleConns,
			MaxIdleConnsPerHost: brokerMaxIdleConnsPerHost,
			IdleConnTimeout:     brokerIdleConnTimeout,
		},
	}
	return b.owned, nil
}

// CloseIdleConnections releases the idle pool of the transport this client
// built for itself. A supplied HTTP client belongs to whoever supplied it:
// this never touches it.
func (b *BrokerProbeClient) CloseIdleConnections() {
	b.mu.Lock()
	owned := b.owned
	b.mu.Unlock()
	if owned != nil {
		owned.CloseIdleConnections()
	}
}

// BrokerCapabilities is the redacted capability report served by the
// broker's GET /v1/capabilities.
type BrokerCapabilities struct {
	Provider struct {
		Name string `json:"name"`
		Type string `json:"type"`
	} `json:"provider"`
	Operations []struct {
		Name      string `json:"name"`
		Available bool   `json:"available"`
		Detail    string `json:"detail,omitempty"`
	} `json:"operations"`
	Git struct {
		Endpoint string `json:"endpoint"`
		Ready    bool   `json:"ready"`
	} `json:"git"`
}

// Capabilities fetches the broker's capability report. Every response class
// maps to a fixed, safe diagnostic; transport-class failures are marked
// retryable.
func (b *BrokerProbeClient) Capabilities(ctx context.Context) (*BrokerCapabilities, error) {
	token, err := resolveBrokerToken(b.TokenSource)
	if err != nil {
		// A probe never fails the run: an unreadable projection reports
		// unavailable capabilities, retryably, and the underlying read error
		// text is dropped rather than surfaced.
		return nil, &BrokerProbeError{Msg: "broker token is unavailable", Retryable: true}
	}
	transport, err := b.transport()
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, trimSuffix(b.BaseURL, "/")+"/v1/capabilities", nil)
	if err != nil {
		return nil, &BrokerProbeError{Msg: "broker capabilities request is malformed"}
	}
	req.Header.Set("Authorization", "Bearer "+string(token))
	resp, err := transport.Do(req)
	if err != nil {
		return nil, &BrokerProbeError{Msg: "broker is unreachable", Retryable: true}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		// A 401 follows the same per-request rule as the work-path clients:
		// refused bytes the projection has since replaced are the kubelet
		// swap window, retryable; unchanged bytes, or a projection the
		// re-read cannot read, are a credential the broker's verdict on
		// stands, which must stay loud at the launch gate.
		retryable := resp.StatusCode >= 500 ||
			(resp.StatusCode == http.StatusUnauthorized && rotatedUnder(b.TokenSource, token))
		return nil, &BrokerProbeError{
			Msg:       fmt.Sprintf("broker rejected the authenticated capabilities read with status %d", resp.StatusCode),
			Retryable: retryable,
		}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, &BrokerProbeError{Msg: "broker capabilities response is unreadable", Retryable: true}
	}
	var report BrokerCapabilities
	if err := json.Unmarshal(body, &report); err != nil {
		return nil, &BrokerProbeError{Msg: "broker capabilities response is malformed"}
	}
	return &report, nil
}

func trimSuffix(s, suffix string) string {
	if len(s) >= len(suffix) && s[len(s)-len(suffix):] == suffix {
		return s[:len(s)-len(suffix)]
	}
	return s
}

func hostOnly(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil || parsed.Host == "" {
		return rawURL
	}
	return parsed.Hostname()
}

// ProbeDeps carries the probed endpoints. Every probe is best-effort: an
// error becomes an unavailable capability, never a crash.
type ProbeDeps struct {
	// Gateway probes the model bindings per role. Optional roles probe as
	// optional capabilities.
	// Transport is the model boundary under capability probing (#716): both
	// the per-role model probe and the verified input-limit read go through
	// it, so every transport meets the same redaction and classification
	// contract.
	Transport ModelTransport
	// Bindings names the roles and their model identifiers.
	Bindings Bindings
	// Broker reaches the run's broker capabilities report.
	Broker *BrokerProbeClient
	// Mode selects which forge operations the run's terminal contract needs.
	Mode string
	// PublicationPresent reports whether this build ships a publisher. The
	// native harness reports the seam honestly rather than pretending.
	PublicationPresent bool
	// SnapshotPresent reports whether the workspace snapshot seam is wired.
	// Without it, worker execution has no workspace to run against.
	SnapshotPresent bool
	// ProbeWorker optionally probes the signed worker protocol end to end.
	// The probe task is inert; a nil probe skips the capability.
	ProbeWorker func(context.Context) Capability
	// ModelProbe performs one cheap model call for a role binding and
	// returns the normalized events the probe's stream produced, alongside
	// the failure when the stream terminalized as one. The events carry the
	// usage the provider reported on the probe's terminal event (#738); a
	// probe that reported none carries a nil Usage.
	ModelProbe func(context.Context, string) ([]Event, error)
	// Requests, when set, receives one probe observation per bound model
	// the capability gate completion-probes (#738): the gate's model spend
	// rides the same run telemetry as the sessions'. A nil sink records
	// nothing.
	Requests ModelRequestSink
	// Context is the context budget the lane declared per role. The zero
	// value declares nothing, in which case the probe still reports the
	// per-role budget capability but never requires it.
	Context ContextPolicy
	// OnContextBudget, when set, receives the context-budget resolution
	// input of every bound role the lane declares a usable policy for
	// (#636): the declared ceiling and overrides with the gateway-verified
	// input limit filled in (BudgetInput). The coordinator must execute
	// under exactly the limits the gate verified — wiring this callback is
	// how courier-control feeds the probe's inputs into
	// CoordinatorConfig.ContextBudgets instead of re-reading the gateway (a
	// second read could disagree with the one the gate decided on) or
	// running sessions the gate never budgeted. A role the lane declares
	// nothing for is never recorded: it keeps the zero budget and the
	// documented unbudgeted legacy behavior. A nil callback records
	// nothing.
	OnContextBudget func(role string, input ContextBudgetInput)
}

// requiredForgeOperations maps a run mode to the forge operations its
// terminal contract needs. The vocabulary is the forge package's closed
// capability set; merge does not exist anywhere in it.
func requiredForgeOperations(mode string) []string {
	switch mode {
	case "resolve-issue":
		return []string{"read-work-item", "create-pull-request", "update-pull-request", "comment"}
	case "fix-pr":
		return []string{"read-pull-request", "list-reviews", "list-comments", "read-checks", "update-pull-request", "comment"}
	default:
		return nil
	}
}

// ProbeCapabilities probes each semantic capability the harness depends on
// and returns the health table. It never fails: an unusable probe is an
// unavailable capability with a safe reason.
func ProbeCapabilities(ctx context.Context, deps ProbeDeps) []Capability {
	caps := make([]Capability, 0, 8)
	if deps.ProbeWorker != nil {
		caps = append(caps, deps.ProbeWorker(ctx))
	}
	caps = append(caps, probeForge(ctx, deps)...)
	// The metadata read is cheap and answerable without a model turn, so it
	// goes ahead of the chat-completion binding probes rather than behind
	// them.
	caps = append(caps, probeContextBudgets(ctx, deps)...)
	caps = append(caps, probeModelBindings(ctx, deps)...)
	caps = append(caps, probeSnapshot(deps), probePublication(deps))
	return caps
}

// probeSnapshot reports the workspace-snapshot seam honestly: without a
// snapshot provider, worker execution has no workspace, and the table must
// not say the worker path is usable when it is not.
func probeSnapshot(deps ProbeDeps) Capability {
	if deps.SnapshotPresent {
		return healthy("workspace-snapshot", true)
	}
	return unavailable("workspace-snapshot", true, "the snapshot provider is provisioned with #125 and is not part of this build")
}

// probeForge probes broker forge operations and the git remote through one
// authenticated broker read. A healthy report names the provider; an
// unavailable report names the provider when the broker could say so, plus a
// safe reason when it could not.
func probeForge(ctx context.Context, deps ProbeDeps) []Capability {
	if deps.Broker == nil {
		return []Capability{
			unavailable("forge-operations", true, "no broker is configured in this build"),
			unavailable("git-remote", true, "no broker is configured in this build"),
		}
	}
	report, err := deps.Broker.Capabilities(ctx)
	if err != nil {
		retryable := isProbeRetryable(err)
		return []Capability{
			unavailableClassified("forge-operations", err.Error(), retryable),
			unavailableClassified("git-remote", err.Error(), retryable),
		}
	}
	required := requiredForgeOperations(deps.Mode)
	byName := make(map[string]struct {
		Available bool
		Detail    string
	}, len(report.Operations))
	for _, op := range report.Operations {
		byName[op.Name] = struct {
			Available bool
			Detail    string
		}{op.Available, op.Detail}
	}
	forgeState := StateHealthy
	forgeDetail := ""
	for _, op := range required {
		entry, ok := byName[op]
		if !ok {
			forgeState = StateUnavailable
			forgeDetail = fmt.Sprintf("provider %q does not register operation %q", report.Provider.Name, op)
			break
		}
		if !entry.Available {
			forgeState = StateUnavailable
			forgeDetail = fmt.Sprintf("provider %q operation %q is unavailable: %s", report.Provider.Name, op, entry.Detail)
			break
		}
	}
	gitState := StateHealthy
	gitDetail := ""
	if !report.Git.Ready {
		gitState = StateUnavailable
		gitDetail = fmt.Sprintf("provider %q did not verify its git endpoint at broker startup", report.Provider.Name)
	}
	return []Capability{
		{Name: "forge-operations", State: forgeState, Detail: forgeDetail, Required: true},
		{Name: "git-remote", State: gitState, Detail: gitDetail, Required: true},
	}
}

// probeModelBindings probes every bound role. The coordinator binding is
// required; other roles are optional and their unavailability is named so a
// degraded run is a visible decision, not a silent drop.
//
// One completion probe per effective binding: within one probe round every
// role shares the transport, endpoint, and credentials the deployment
// configured, so the bound model identifier is the whole binding identity,
// and roles sharing one model spend one provider request, not one per role
// (#735). The shared verdict — retryability, availability classification,
// and redacted reason — is reported on every role's entry.
func probeModelBindings(ctx context.Context, deps ProbeDeps) []Capability {
	caps := make([]Capability, 0, len(deps.Bindings.Roles()))
	if deps.Transport == nil || deps.ModelProbe == nil {
		for _, role := range deps.Bindings.Roles() {
			caps = append(caps, unavailable("model-binding:"+role, role == RoleCoordinator,
				"no model gateway is configured in this build"))
		}
		return caps
	}
	probed := make(map[string]error, len(deps.Bindings.Roles()))
	for _, role := range deps.Bindings.Roles() {
		model := deps.Bindings.Model(role)
		err, done := probed[model]
		if !done {
			var events []Event
			events, err = deps.ModelProbe(ctx, model)
			probed[model] = err
			// One probe observation per provider request the probe's
			// transport sent (#738), in the order the provider saw them,
			// attributed to the first sorted role bound to the model: the
			// probe is the model's, not any one role's, and the roles
			// sharing a model share the probe. Each rejected pre-retry
			// request the probe's terminal names on RejectedRequests is
			// recorded first, as a non-OK request with an explicit usage
			// absence; the probe's own request carries the usage the
			// provider reported on the terminal event when it did. The
			// /model/info reads are gateway metadata, not model requests,
			// and are never recorded. The delivery is isolated: telemetry
			// is observability only.
			if deps.Requests != nil {
				usage := (*Usage)(nil)
				rejected := 0
				if len(events) > 0 {
					usage = events[len(events)-1].Usage
					rejected = events[len(events)-1].RejectedRequests
				}
				for r := 0; r < rejected; r++ {
					deliverRequest(deps.Requests, RequestObservation{
						Class:    RequestProbe,
						Role:     role,
						Model:    model,
						OK:       false,
						Rejected: true,
					})
				}
				deliverRequest(deps.Requests, RequestObservation{
					Class: RequestProbe,
					Role:  role,
					Model: model,
					OK:    err == nil,
					Usage: usage,
				})
			}
		}
		if err != nil {
			capability := unavailable("model-binding:"+role, role == RoleCoordinator, err.Error())
			capability.Retryable = isProbeRetryable(err)
			if classification, ok := providerClassificationOf(err); ok {
				capability.Availability = classification.Availability
			}
			caps = append(caps, capability)
			continue
		}
		caps = append(caps, healthy("model-binding:"+role, role == RoleCoordinator))
	}
	return caps
}

// probeContextBudgets reports every bound role's context budget (#296). The
// effective limit is min(declared, gateway-verified): a gateway-confirmed
// read on a declared role is healthy, a ceiling the gateway could not confirm
// is configured and never healthy, and a role with neither is unavailable
// rather than quietly given an implicit window. A bound role the lane
// declares nothing for is unavailable too — even when the gateway verified a
// window — because no budget is enforced for it (#636): the table reports
// capacity and enforcement, not just an advertised window. The capability is
// required only when the lane declared a usable budget for that role, so a
// lane with no context policy proceeds degraded instead of being gated by a
// policy it never opted into. A declared role this run does not bind is
// named without gating: one LaneProfile serves several lanes, so a role
// another lane binds is not this run's failure, but a typo must not silently
// disable that role's capacity management either.
func probeContextBudgets(ctx context.Context, deps ProbeDeps) []Capability {
	roles := deps.Bindings.Roles()
	bound := make(map[string]struct{}, len(roles))
	for _, role := range roles {
		bound[role] = struct{}{}
	}
	caps := make([]Capability, 0, len(roles))
	// One read per model: two roles bound to one model must not issue two
	// authenticated reads of the same gateway metadata.
	probed := make(map[string]int, len(roles))
	failed := make(map[string]error, len(roles))
	for _, role := range roles {
		name := "context-budget:" + role
		required := deps.Context.DeclaresRole(role)
		model := deps.Bindings.Model(role)
		inputLimit, probeErr := 0, error(nil)
		if deps.Transport != nil {
			inputLimit, probeErr = probed[model], failed[model]
			if inputLimit == 0 && probeErr == nil {
				inputLimit, probeErr = deps.Transport.ModelInputLimit(ctx, model)
				probed[model], failed[model] = inputLimit, probeErr
			}
		}
		budget, err := deps.Context.RoleBudget(role, inputLimit)
		// The resolution input — the declared policy plus the verified read —
		// is recorded before it resolves, so even a gate that fails closed on
		// this role hands the caller the exact input that failed; the
		// coordinator can never resolve a different one (#636). Only declared
		// roles are recorded: an undeclared role keeps the zero budget, and
		// the coordinator must never gain a policy the lane never opted into.
		if required && deps.OnContextBudget != nil {
			deps.OnContextBudget(role, deps.Context.BudgetInput(role, inputLimit))
		}
		// A role with no usable budget: either the resolution failed closed,
		// or the lane owns no policy for it and the budget is the zero one. The
		// probe reason still reaches the table when there is one — it is why no
		// capacity was established — but a role the lane never declared for is
		// never gated by it.
		if err != nil || budget.EffectiveLimit <= 0 {
			caps = append(caps, budgetUnavailable(name, required, err, probeErr, deps.Transport == nil))
			continue
		}
		if budget.State == StateConfigured {
			capability := configured(name, budget.Detail)
			if probeErr != nil {
				// The declared ceiling is in use; the operator still needs to
				// know the gateway could not confirm it.
				capability.Detail += "; the gateway read failed: " + gatewayReadReason(probeErr)
			}
			capability.Required = required
			caps = append(caps, capability)
			continue
		}
		if !required {
			// The gateway verified a window, but the lane owns no policy for
			// this role, so no budget is enforced (#636): the table must not
			// report a healthy budget the sessions will not carry — a healthy
			// capability paired with an unbounded session is exactly the
			// gate-to-execution disagreement #636 forbids. The verified
			// window is named so the operator can see what declaring a
			// ceiling would clamp; the capability stays non-required, so an
			// undeclared lane proceeds degraded as before.
			detail := fmt.Sprintf("the gateway verified the model input limit (%d tokens), but the lane declares no context policy, so no budget is enforced", budget.EffectiveLimit)
			caps = append(caps, unavailable(name, false, detail))
			continue
		}
		capability := healthy(name, required)
		capability.Detail = budget.Detail
		caps = append(caps, capability)
	}
	caps = append(caps, unboundDeclaredRoles(deps.Context, bound)...)
	return caps
}

// budgetUnavailable builds the capability for a role with no usable budget. A
// declaration error is primary: it is the operator's misconfiguration, it
// never becomes retryable, and the read failure is appended as secondary so an
// unrelated gateway outage cannot hide it or flip its diagnosis. Only a
// resolution that failed for want of capacity is attributed to the read, and
// then the read's classified reason and retryability carry it.
func budgetUnavailable(name string, required bool, resolveErr, probeErr error, noGateway bool) Capability {
	// Only a resolution that failed for want of capacity belongs to the
	// gateway; every other resolution error is the declaration's own.
	declarationErr := resolveErr != nil && !errors.Is(resolveErr, ErrNoContextCapacity)
	var detail string
	readPrimary := false
	switch {
	case declarationErr:
		detail = resolveErr.Error()
		if probeErr != nil {
			detail += "; the gateway read failed: " + gatewayReadReason(probeErr)
		}
	case noGateway:
		detail = "no model gateway is configured in this build"
	case probeErr != nil:
		detail = gatewayReadReason(probeErr)
		readPrimary = true
	case resolveErr != nil:
		detail = resolveErr.Error()
	default:
		detail = "the lane declares no context budget for this role"
	}
	capability := unavailable(name, required, detail)
	if readPrimary {
		capability.Retryable = isProbeRetryable(probeErr)
		if classification, ok := providerClassificationOf(probeErr); ok {
			capability.Availability = classification.Availability
		}
	}
	return capability
}

// gatewayReadReason renders why the model-info read failed for a capability
// detail. A status failure keeps its redacted status-and-category form; a
// transport failure embeds an endpoint and a dial error, so it is reduced to
// its fixed class — capability details flow into the byte-bounded termination
// reason. Every other probe failure is already a code-owned fixed message
// naming the bound model, and is returned as is.
func gatewayReadReason(err error) string {
	var transportErr *GatewayTransportError
	if errors.As(err, &transportErr) {
		return "harness: gateway transport failed"
	}
	return err.Error()
}

// unboundDeclaredRoles names every role the lane declared a context budget for
// that this run does not bind, sorted for a deterministic table. It answers
// which *named* entries went unused — deliberately stricter than
// ContextPolicy.declaresRole, which answers whether a role is covered by any
// declaration: a global fraction covers every bound role but names no unbound
// one. All-zero entries declare nothing and are skipped.
func unboundDeclaredRoles(policy ContextPolicy, bound map[string]struct{}) []Capability {
	var unbound []string
	for role, declared := range policy.Roles {
		if _, ok := bound[role]; ok {
			continue
		}
		if declared.MaxInputTokens <= 0 && declared.CompactAtPercent <= 0 && declared.OutputReservation <= 0 {
			continue
		}
		unbound = append(unbound, role)
	}
	if len(unbound) == 0 {
		return nil
	}
	sort.Strings(unbound)
	caps := make([]Capability, 0, len(unbound))
	for _, role := range unbound {
		caps = append(caps, unavailable("context-budget:"+role, false,
			fmt.Sprintf("the lane declares a context budget for role %q, which this run does not bind", role)))
	}
	return caps
}

// probePublication reports the publication seam honestly. Publication is
// required: the coordinator owns the terminal contract, and a build without
// the publisher fails closed instead of burning model work it cannot land.
func probePublication(deps ProbeDeps) Capability {
	if deps.PublicationPresent {
		return healthy("publication", true)
	}
	return unavailable("publication", true, "publication is implemented with #125 and is not part of this build")
}

// GateError reports the required capabilities that are unavailable. The
// message is the actionable, redacted capability table.
type GateError struct {
	Failed []Capability
}

func (e *GateError) Error() string {
	detail := ""
	for _, capability := range e.Failed {
		if detail != "" {
			detail += "; "
		}
		detail += fmt.Sprintf("%s is %s", capability.Name, capability.State)
		if capability.Detail != "" {
			detail += ": " + capability.Detail
		}
	}
	return "required capabilities are unavailable: " + detail
}

// AllRetryable reports whether every failed capability's unavailability is
// transient (transport, availability): re-probing after a short wait can
// clear the gate. A single permanent failure makes the whole gate permanent.
func (e *GateError) AllRetryable() bool {
	for _, capability := range e.Failed {
		if !capability.Retryable {
			return false
		}
	}
	return true
}

// Exhausted reports whether a gate failure is a recoverable provider
// allowance exhaustion: at least one required failure is exhaustion and every
// other required failure is transient. A permanent, non-exhaustion failure
// (an auth rejection, a missing capability) must not be masked by an
// exhaustion alongside it — that gate is a configuration problem for a human,
// and declaring it recoverable would re-offer work that can never succeed.
func (e *GateError) Exhausted() bool {
	exhausted := false
	for _, capability := range e.Failed {
		if capability.Availability == ProviderAllowanceExhausted {
			exhausted = true
			continue
		}
		if !capability.Retryable {
			return false
		}
	}
	return exhausted
}

// Gate fails closed when a required capability is unavailable and reports
// which optional capabilities the run will proceed without. A run proceeds
// degraded whenever only optional capabilities are down (HARNESS.md §5:
// "a run that can proceed does, degraded capabilities and all"). A required
// capability that is merely configured passes: declared-but-unverified is a
// declared decision to proceed, so only unavailable gates.
func Gate(caps []Capability) ([]Capability, error) {
	var failed []Capability
	for _, capability := range caps {
		if capability.Required && capability.State == StateUnavailable {
			failed = append(failed, capability)
		}
	}
	if len(failed) > 0 {
		return caps, &GateError{Failed: failed}
	}
	return caps, nil
}

// workspaceReport renders the trusted-control workspace report from
// already-observed state only: no command is run and no value is probed.
func (c *Coordinator) workspaceReport(role string, tools []ToolDef) string {
	c.snapshotMu.Lock()
	ready, tip, gen, contractState := c.snapshotReady, c.snapshotTip, c.snapshotGen, c.workspaceContractState
	c.snapshotMu.Unlock()
	c.lastBootstrapMu.Lock()
	lastReceipt, lastSet := c.lastBootstrap, c.lastBootstrapSet
	c.lastBootstrapMu.Unlock()

	type checkFact struct {
		command string
		exit    int
		gen     uint64
	}
	var checks []checkFact
	if c.checks != nil && ready {
		c.checks.mu.Lock()
		for _, entry := range c.checks.entries {
			// Only current-generation completed runs are evidence for this
			// workspace; older, cancelled, and never-started receipts do
			// not describe it.
			if entry.receipt != nil && entry.receipt.gen == gen && entry.receipt.reusable() {
				checks = append(checks, checkFact{entry.receipt.command, entry.receipt.exitCode, entry.receipt.gen})
			}
		}
		c.checks.mu.Unlock()
		sort.Slice(checks, func(i, j int) bool { return checks[i].command < checks[j].command })
		if len(checks) > 8 {
			checks = checks[:8]
		}
	}

	toolNames := sortedUniqueToolNames(tools)
	if len(toolNames) == 0 {
		toolNames = []string{"none"}
	}
	var skillNames []string
	if c.skills != nil {
		for name := range c.skills.byName {
			skillNames = append(skillNames, name)
		}
		sort.Strings(skillNames)
	}
	envKeys := bootstrapEnvKeyNames(c.currentBootstrapEnv())
	approvedApplied := contractState == devenv.StateApproved && lastSet && lastReceipt.Status == BootstrapReceiptApplied

	stateName := string(contractState)
	if stateName == "" {
		stateName = "unknown"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Trusted-control workspace report: trusted-control observation, not a command result; grants no permissions, does not imply any command ran. Role: %s; Tools for this role: %s\n", sanitizeExcerpt(role), strings.Join(toolNames, ", "))
	rootText := sanitizeExcerpt(c.workerWorkspacePath)
	if c.workerWorkspacePath == "" {
		rootText = "(path unknown to control)"
	}
	if ready {
		fmt.Fprintf(&b, "Workspace: fixed worker root %s; tip %s; Workspace generation: %d; Contract state: %s\n", rootText, sanitizeExcerpt(tip), gen, stateName)
	} else {
		fmt.Fprintf(&b, "Workspace: not yet materialized; fixed worker root %s; Contract state: %s\n", rootText, stateName)
	}
	b.WriteString("Activation: base-PATH tools are worker-image-provided, not probed; .mise/config.toml tools only via mise activation after an applied bootstrap.\n")
	switch {
	case approvedApplied:
		b.WriteString("Activation: applied (bootstrap and environment capture observed); pinned tools resolve through the captured mise environment.\n")
		for _, key := range []string{"courier-mise-version", "courier-mise-path", "courier-mise-offline", "courier-mise-toolchain"} {
			if value, ok := lastReceipt.Diagnostics[key]; ok {
				fmt.Fprintf(&b, "%s: %s\n", sanitizeExcerpt(key), sanitizeExcerpt(value))
			}
		}
		if tools, ok := lastReceipt.Diagnostics["courier-mise-tools"]; ok && tools != "" {
			entries := strings.Split(tools, ", ")
			if len(entries) > 8 {
				fmt.Fprintf(&b, "Activation-provided tools (installed, from approved .mise/config.toml): %s, +%d more\n", strings.Join(entries[:8], ", "), len(entries)-8)
			} else {
				fmt.Fprintf(&b, "Activation-provided tools (installed, from approved .mise/config.toml): %s\n", strings.Join(entries, ", "))
			}
		} else {
			b.WriteString("Activation-provided tools: none observed in the applied bootstrap diagnostics\n")
		}
		if len(envKeys) > 32 {
			fmt.Fprintf(&b, "Activated environment key names (%d): %s, +%d more\n", len(envKeys), strings.Join(envKeys[:32], ", "), len(envKeys)-32)
		} else {
			fmt.Fprintf(&b, "Activated environment key names (%d): %s\n", len(envKeys), strings.Join(envKeys, ", "))
		}
	case contractState == devenv.StateApproved:
		b.WriteString("Activation: approved, no applied receipt; pinned tools NOT yet proven available.\n")
	default:
		b.WriteString("Activation: none applied; pinned tools are not available via activation.\n")
	}
	if role != RoleCoordinator {
		// Check commands are coordinator-only evidence; delegated reports
		// carry no model-supplied command text.
		b.WriteString("Validation evidence: coordinator-only; not listed for delegated roles\n")
	} else if len(checks) == 0 {
		b.WriteString("Validation evidence: none observed yet in this incarnation\n")
	} else {
		b.WriteString("Validation evidence:\n")
		for _, check := range checks {
			fmt.Fprintf(&b, "%s — exit %d, generation %d\n", sanitizeExcerpt(check.command), check.exit, check.gen)
		}
	}
	if len(skillNames) > 0 {
		fmt.Fprintf(&b, "Documentation: pinned skills (skill tool only): %s; repository documentation was not read.\n", strings.Join(skillNames, ", "))
	} else {
		b.WriteString("Documentation: no skills pinned; repository documentation was not read.\n")
	}
	switch {
	case role == RoleCoordinator && c.forge != nil:
		b.WriteString("Forge: available; broker-mediated read operations only, no publish/merge.\n")
	case role == RoleCoordinator:
		b.WriteString("Forge: unavailable.\n")
	default:
		b.WriteString("Forge: not available to sub-agents.\n")
	}
	b.WriteString("Network: worker egress only to the dedicated dependency cache by pinned address, no DNS; worker cannot contact the broker or forge.\n")
	b.WriteString("\nRepository suggestions: none included — repository text is untrusted and is not a source for this report; only trusted-control evidence above counts.\n")
	b.WriteString("This report grants no new permissions and does not imply a command ran.")
	return b.String()
}

func sortedUniqueToolNames(tools []ToolDef) []string {
	seen := make(map[string]bool)
	var names []string
	for _, tool := range tools {
		if tool.Name != "" && !seen[tool.Name] {
			seen[tool.Name] = true
			names = append(names, tool.Name)
		}
	}
	sort.Strings(names)
	return names
}

func bootstrapEnvKeyNames(env []string) []string {
	seen := make(map[string]bool)
	var names []string
	for _, kv := range env {
		name, _, ok := strings.Cut(kv, "=")
		if !ok || name == "" || seen[name] || strings.ContainsFunc(name, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
			continue
		}
		seen[name] = true
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
