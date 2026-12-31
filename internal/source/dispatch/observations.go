package dispatch

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"

	"github.com/misospace/courier/internal/connector"
	"github.com/misospace/courier/internal/source"
)

const (
	// observationsRoute is the Dispatch execution-observation upsert route
	// (misospace/courier#633).
	observationsRoute = "/api/agent-work/observations"

	// observationsContractVersion is the wire contract version every
	// observation body carries so a server can reject a shape it does not
	// understand.
	observationsContractVersion = 1
)

// observationWorkType maps the source-neutral work mode to the Dispatch work
// type the observations route understands; a mode with no Dispatch type
// carries "mode" only.
func observationWorkType(mode string) (string, bool) {
	switch mode {
	case "resolve-issue":
		return "implement", true
	case "fix-pr":
		return "followup-pr", true
	default:
		return "", false
	}
}

// ReportExecution publishes one execution observation to the Dispatch
// execution-observation route (misospace/courier#633). Convergence across
// restarts is the source's: it keys current state by (run UID, state) and
// upserts rather than appends, so re-reporting a run's current state
// converges. The body's idempotency key is a delivery key derived from
// (run UID, state, observation time): it only deduplicates byte-identical
// deliveries — a retried lost response — and must never be the server's
// storage identity.
//
// Invariants: the observation never carries claim receipts, fence tokens, or
// lease data — telemetry must not claim source ownership — and it must never
// affect claim, report, or settlement paths; a failure only degrades this
// feature. Authentication failures (401/403), rate limits (429), and 5xx are
// distinct retryable classes and never read as "unsupported".
//
// A bare 404/405/501 on the route is permanent version-skew evidence that the
// deployment has not adopted it at all (reclassifyObservationsRoute): the
// client latches the observation unsupported for the life of the process and
// every further report short-circuits without an HTTP round trip.
func (c *HTTPClient) ReportExecution(ctx context.Context, obs source.ExecutionObservation) error {
	if c.observationsUnsupported.Load() {
		return source.ErrUnsupportedExecutionObservations
	}
	if obs.RunUID == "" || obs.WorkItemID == "" {
		return fmt.Errorf("dispatch client: execution observation requires a run UID and a work item ID")
	}
	if d, err := decodeWorkID(obs.WorkItemID); err == nil {
		// The observation is best-effort telemetry, but it still addresses
		// one work item: a descriptor that names a queue lane this connector
		// does not poll, or an agent that is not its own, is another lane's
		// work and is never observed here.
		if _, err := c.resolveWorkSource(d); err != nil {
			return err
		}
	}
	body := map[string]any{
		"version":        observationsContractVersion,
		"idempotencyKey": fmt.Sprintf("execution/%s/%s/%d", obs.RunUID, obs.State, obs.ObservedAt.UTC().UnixMilli()),
		"agent":          c.agentName,
		"source":         obs.Source,
		"run":            map[string]any{"uid": obs.RunUID, "namespace": obs.RunNamespace, "name": obs.RunName},
		"work":           observationsWorkBody(obs),
		"state":          string(obs.State),
		"observedAt":     obs.ObservedAt.UTC(),
	}
	if number, rawURL := parsePullRequest(obs.PR); number > 0 {
		body["pullRequestNumber"] = number
		if rawURL != "" {
			body["pullRequestUrl"] = rawURL
		}
	}
	err := c.do(ctx, http.MethodPost, observationsRoute, body, nil)
	if reclassified, ok := c.reclassifyObservationsRoute(err); ok {
		return reclassified
	}
	return attachObservationRetryAfter(err)
}

// attachObservationRetryAfter wraps a retryable observation failure in
// source.ObservationRetryAfter when Dispatch sent an authoritative Retry-After
// hint, so the controller honors the server's cooldown instead of guessing one.
// A permanent refusal is returned bare: a payload rejection is not a retry-time
// hint, and the controller classifies it through source.ErrPermanentRefusal. A
// failure with no usable hint is returned unchanged. The wrap never changes the
// failure's own classification — the result still matches the underlying error
// through errors.Is/errors.As — and never carries the response body, token, or
// any payload beyond the parsed duration.
func attachObservationRetryAfter(err error) error {
	if err == nil || errors.Is(err, source.ErrPermanentRefusal) {
		return err
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.RetryAfter <= 0 {
		return err
	}
	return &source.ObservationRetryAfter{Err: err, RetryAfter: apiErr.RetryAfter}
}

// observationsWorkBody spells the body's work object: a bounded,
// credential-free observation identifier (never the raw opaque work ID), the
// stable dedupe identity — projected when the source identity fell back to the
// raw opaque ID, and again when it outgrows the route's identity limit — and
// the source-neutral mode. The Dispatch work type is added only for a mode the
// route understands; a mode with no mapping keeps "mode" and carries no
// "type".
func observationsWorkBody(obs source.ExecutionObservation) map[string]any {
	identity := obs.WorkIdentity
	switch {
	case identity == obs.WorkItemID:
		// The raw fallback could embed a hand-out token; the projection never does.
		identity = observationWorkItemID(obs.WorkItemID)
	case len(identity) > maxObservationWorkIdentity:
		// A long PR-fix ID can outgrow the route's identity limit; the digest stays bounded and credential-free.
		identity = observationWorkItemDigest(obs.WorkItemID)
	}
	body := map[string]any{
		"itemId":   observationWorkItemID(obs.WorkItemID),
		"identity": identity,
		"mode":     obs.Mode,
	}
	if workType, ok := observationWorkType(obs.Mode); ok {
		body["type"] = workType
	}
	return body
}

// maxObservationWorkItemID mirrors the deployed Dispatch route's work.itemId
// limit (src/lib/agent-executions.ts MAX_WORK_ITEM_ID); a longer value is
// refused with HTTP 400, so the observation must never send one.
const maxObservationWorkItemID = 200

// maxObservationWorkIdentity mirrors the deployed Dispatch route's
// work.identity limit (src/lib/agent-executions.ts MAX_WORK_IDENTITY); a
// longer value is refused with HTTP 400, so the observation must never send
// one.
const maxObservationWorkIdentity = 300

// observationWorkItemID is the bounded, credential-free identifier the
// execution-observation route accepts as work.itemId, and the fallback for
// work.identity when the source identity is the raw opaque ID. The opaque
// Dispatch work ID is the base64 of the whole work descriptor: a queue-backed follow-up (and
// rebase) carries its hand-out token there and can exceed the route's length
// limit, so telemetry sends a stable projection of the work's non-sensitive
// coordinates instead — the credential-free queue-backed identity for a
// follow-up, a "type/repo#number" reference otherwise, and a one-way digest
// when no safe coordinate is present. It never carries a handout, claim,
// receipt, or fence token in raw or encoded form, is stable for a given
// attempt across retries and restarts, and is distinct across PR-fix
// generations. It is display/reference only: Dispatch keys the execution row
// by the durable run UID, and claim, settlement, and deduplication still
// address the raw work item ID, which this projection never mutates.
func observationWorkItemID(id string) string {
	d, err := decodeWorkID(id)
	if err != nil {
		return observationWorkItemDigest(id)
	}
	ref := fmt.Sprintf("%s/%s#%d", d.Type, d.Repo, d.Number)
	if d.Type == "followup-pr" && d.PRFixID != "" {
		// Display-only and distinct across generations by contract; no brief epoch.
		ref = prFixWorkIdentity(d.Repo, d.Number, d.PRFixID, d.Generation, "")
	}
	if len(ref) > maxObservationWorkItemID {
		return observationWorkItemDigest(id)
	}
	return ref
}

// observationWorkItemDigest is the fixed-length, one-way fallback reference:
// it keeps an unaddressable or over-long work item inside the route's limit
// and reveals nothing of the credential it may embed.
func observationWorkItemDigest(id string) string {
	sum := sha256.Sum256([]byte(id))
	return fmt.Sprintf("dispatch:%x", sum[:])
}

// reclassifyObservationsRoute reclassifies a bare 404/405/501 on the
// observations POST into the permanent unsupported posture and latches the
// observation (observationsUnsupported), exactly as the CI park family latches
// its routes (reclassifyCIParkRoute404): the route has no per-item 404
// vocabulary — its body is never read for item evidence — so a 404 (route not
// registered), 405 (POST not adopted), or 501 (route not implemented) is
// evidence the deployment has not adopted the route at all: version skew,
// never a per-run condition, and every further report would retry the same
// refusal. The companion Dispatch contract must never reserve bare
// 404/405/501 for per-item reasons — the same obligation cipark's precedent
// carries — and that reservation-free status vocabulary is what makes this
// status-only latch classification sound. The exchange's protocol-error class
// was already counted exactly once at the do() choke point (the route is not
// an exchangeReclassified status), so wrapping the sentinel adds no
// diagnostic; on the winning latch
// the capability catalogue gauge flips to the unsupported posture the
// exchange just proved. Anything else — a 400/403 refusal, a 409, a 429, a
// 5xx, a transport failure, a malformed response — is not route evidence and
// is returned unchanged. The boolean reports whether the error was
// reclassified, so the caller never has to compare error identities.
func (c *HTTPClient) reclassifyObservationsRoute(err error) (error, bool) {
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		return err, false
	}
	switch apiErr.StatusCode {
	case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
	default:
		return err, false
	}
	if c.observationsUnsupported.CompareAndSwap(false, true) {
		c.diagnostics.Capability(c.connectorName, connector.CapabilityExecutionObservations, connector.CapabilityUnsupported)
	}
	return fmt.Errorf("%w: %w", source.ErrUnsupportedExecutionObservations, err), true
}
