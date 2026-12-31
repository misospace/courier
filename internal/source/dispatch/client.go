package dispatch

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/misospace/courier/internal/connector"
	"github.com/misospace/courier/internal/source"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	defaultTimeout = 30 * time.Second

	// outcomeWaitingExternal is the Dispatch task-report outcome Courier
	// sends for a recoverable dependency block (source.ResultBlockedExternal).
	// Dispatch is expected to treat it as a no-op for fix-attempt accounting:
	// do not advance generation, do not increment fixAttempts, do not park
	// the item for a human, and keep it discoverable; the queue re-offers
	// the work when its bounded recheck deadline (retryAt) elapses, and a
	// queue-backed follow-up settles the wait through the structured
	// externalWait contract (externalwait.go). A legacy
	// Dispatch that does not yet recognise this outcome will reject the
	// report; that is a known cross-repo gap tracked alongside #267.
	outcomeWaitingExternal = "waiting-external"

	// outcomeAlreadyAddressed is the Dispatch task-report outcome Courier
	// sends for an evidence-verified no-change settlement
	// (source.ResultAlreadyAddressed, #1025). Dispatch re-verifies the PR
	// merge state and fails closed itself; the report settles the issued
	// attempt without a push claim.
	outcomeAlreadyAddressed = "already_addressed"
	// outcomeAlreadyAddressedEvidenceMax is the Courier-side bound on the
	// already-addressed evidence, well under Dispatch's 2000-char cap.
	outcomeAlreadyAddressedEvidenceMax = 500

	// outcomeAlreadyDone is the Dispatch task-report outcome Courier sends
	// for a grounded already-done close proposal
	// (source.ResultAlreadyDone, #720). Dispatch requires the outcome on an
	// implement task together with a non-empty close criteria set and an
	// idempotency key, and answers with its own close resolution.
	outcomeAlreadyDone = "already_done"

	// outcomeEscalated is the Dispatch task-report outcome Courier sends for
	// a lane transfer (source.ResultEscalated, #930): the run handed an
	// unresolved design question to the lane's escalation target with a
	// bounded brief. Dispatch treats it as a no-op for fix-attempt accounting
	// exactly like waiting-external — do not advance the generation, do not
	// increment fixAttempts, do not park the item for a human — and routes
	// the brief to the escalation target. The outcome is sent only when the
	// poll's intake acknowledgment grants escalation-outcome:1; a Dispatch
	// that predates the capability keeps the prior human-decision settlement
	// instead (blocked report and queue mark).
	outcomeEscalated = "escalated"

	// escalationOutcomeCapabilityName is the Dispatch capability that
	// authorizes the escalated outcome (#930), declared on every next-task
	// poll and granted per-capability in the intake acknowledgment.
	escalationOutcomeCapabilityName    = "escalation-outcome"
	escalationOutcomeCapabilityVersion = 1

	// escalationOutcomeCapabilityRequest is the exact capabilities token this
	// client version declares; a constant so request and verdict version
	// cannot drift apart silently.
	escalationOutcomeCapabilityRequest = "escalation-outcome:1"
)

// escalationOutcomeIntakeGranted reports whether an intake acknowledgment
// carries a granted escalation-outcome verdict at the requested version. A
// missing entry — the answer from a Dispatch that predates the capability —
// grants nothing.
func escalationOutcomeIntakeGranted(raw json.RawMessage) bool {
	return reportCapabilityGranted(raw, escalationOutcomeCapabilityName, escalationOutcomeCapabilityVersion)
}

func reportCapabilityGranted(raw json.RawMessage, name string, version int) bool {
	if len(raw) == 0 {
		return false
	}
	var ack rebaseIntakeAck
	if err := json.Unmarshal(raw, &ack); err != nil {
		return false
	}
	for _, capability := range ack.Capabilities {
		if capability.Name == name && capability.Granted && capability.Requested == version {
			return true
		}
	}
	return false
}

var (
	ErrInvalidBaseURL       = errors.New("dispatch client: invalid base URL")
	ErrMissingToken         = errors.New("dispatch client: bearer token is required")
	ErrUnknownWorkID        = errors.New("dispatch client: invalid work item ID")
	ErrPRStateCheckerNeeded = errors.New("dispatch client: upstream pull request state checker is required")
)

// HTTPDoer is the HTTP transport used by HTTPClient.
type HTTPDoer interface {
	Do(*http.Request) (*http.Response, error)
}

// Task is a Dispatch queue response.
type Task struct {
	Type        string       `json:"type"`
	ShouldRun   bool         `json:"shouldRun"`
	Issue       *Issue       `json:"issue,omitempty"`
	PullRequest *PullRequest `json:"pullRequest,omitempty"`
	PRFixItem   *PRFixItem   `json:"prFixItem,omitempty"`
	// Ownership is the #1569 evidence block Dispatch emits only to polls
	// that declared the pr-ownership-evidence intake capability
	// (dispatch#1582). Absent on un-negotiated polls and on non-followup-pr
	// tasks, which is how an older or unversioned peer fails the ownership
	// gate closed.
	Ownership *OwnershipEvidence `json:"ownership,omitempty"`
	// RebaseModel is Dispatch's #1674 model-assist transport block, kept raw
	// so absent and malformed stay distinguishable and both read as denial.
	RebaseModel json.RawMessage `json:"rebaseModel,omitempty"`
	// Escalation is the bounded brief Dispatch delivers with a transferred
	// work item (#1169), kept raw so an absent block and a malformed one stay
	// distinguishable: absent means an ordinary offer, malformed fails the
	// offer closed instead of running it without its brief.
	Escalation json.RawMessage `json:"escalation,omitempty"`
	// PendingEscalations is the idle response's list of every deliverable
	// brief addressed to this identity (#1169), kept raw for the same
	// absent-versus-malformed distinction. It is delivery metadata only: an
	// idle poll produces no work item from it.
	PendingEscalations json.RawMessage `json:"pendingEscalations,omitempty"`
	// escalationOutcomeGranted records that the poll's intake acknowledgment
	// granted the escalated outcome capability (#930); it is never on the
	// wire and rides the encoded work descriptor to the report boundary.
	escalationOutcomeGranted bool
	// inboundEscalation is the parsed brief of Escalation, validated against
	// the delivering peer's contract. It rides the work item into the run's
	// durable spec, and the claim boundary threads it back as the
	// acknowledgment; the encoded work descriptor carries only its digest,
	// never the text (#1169 review).
	inboundEscalation  *source.InboundEscalationBrief
	publicationGranted bool
	Reasons            []string `json:"reasons,omitempty"`
}

// PRFixItem identifies one generation of a queued PR followup. FixType is
// the queue item's classified followup kind (misospace/dispatch#1327); it is
// carried, never interpreted as an execution capability. A "rebase" FixType
// names work Courier executes only through its own rebase path (#715) and
// only after the rebase capability contract is negotiated — it must never be
// mapped onto ordinary fix-pr work.
type PRFixItem struct {
	ID           string `json:"id"`
	Generation   int    `json:"generation"`
	HandoutToken string `json:"handoutToken,omitempty"`
	FixType      string `json:"fixType,omitempty"`
	// OriginalClaimant is the Dispatch identity that originally claimed or
	// holds this PR-fix item: the ownership-evidence contract Dispatch
	// #1569 supplies. Courier never infers ownership from the handout
	// recipient, the PR author, a branch prefix, or the fix type; the
	// claimant on the item is the only ownership evidence it consults.
	OriginalClaimant string `json:"originalClaimant,omitempty"`
}

// Issue identifies the issue associated with a Dispatch task.
type Issue struct {
	ID     string `json:"id"`
	Repo   string `json:"repoFullName"`
	Number int    `json:"number"`
}

// PullRequest identifies the pull request associated with a Dispatch task.
type PullRequest struct {
	Repo   string `json:"repoFullName"`
	Number int    `json:"number"`
	URL    string `json:"url,omitempty"`
	State  string `json:"state,omitempty"`
	Merged bool   `json:"merged,omitempty"`
	Closed bool   `json:"closed,omitempty"`
}

// PullRequestState is the upstream state used to reject stale follow-up work.
type PullRequestState struct {
	State  string
	Merged bool
}

// PullRequestStateChecker reads the current upstream pull request state.
type PullRequestStateChecker interface {
	CheckPullRequestState(context.Context, string, int) (PullRequestState, error)
}

// PullRequestStateCheckerFunc adapts a function to PullRequestStateChecker.
type PullRequestStateCheckerFunc func(context.Context, string, int) (PullRequestState, error)

func (f PullRequestStateCheckerFunc) CheckPullRequestState(ctx context.Context, repo string, number int) (PullRequestState, error) {
	return f(ctx, repo, number)
}

type workDescriptor struct {
	Type         string `json:"type"`
	IssueID      string `json:"issueId,omitempty"`
	IssueRepo    string `json:"issueRepo,omitempty"`
	IssueNumber  int    `json:"issueNumber,omitempty"`
	Repo         string `json:"repo,omitempty"`
	Number       int    `json:"number,omitempty"`
	PRURL        string `json:"prURL,omitempty"`
	PRFixID      string `json:"prFixId,omitempty"`
	Generation   int    `json:"generation,omitempty"`
	HandoutToken string `json:"handoutToken,omitempty"`
	// FixType preserves the queue item's followup kind through the opaque ID
	// so a rebase-marked attempt stays rebase-marked across recovery, launch,
	// and settlement (#715). It never changes the wire task type: every
	// Dispatch exchange still speaks followup-pr.
	FixType string `json:"fixType,omitempty"`
	// OriginalClaimant preserves the ownership evidence Dispatch supplies for
	// the PR-fix item through the opaque ID, so every boundary that can still
	// refuse the attempt — the claim, the hand-out acknowledgement, the
	// pre-launch revalidation, and the recovery path — revalidates the same
	// evidence the acceptance gate consulted (#761). It is never inferred from
	// the handout recipient, the pull-request author, a branch prefix, or the
	// fix type.
	OriginalClaimant string `json:"originalClaimant,omitempty"`
	// EscalationOutcome records that the poll's intake acknowledgment granted
	// the escalated outcome capability (#930), so the report sends the
	// lane-transfer outcome only to a peer that declared it.
	EscalationOutcome bool `json:"escalationOutcome,omitempty"`
	// InboundEscalationDigest is the non-reversible digest of the bounded brief
	// the peer delivered with this work item (#1169). It distinguishes transfer
	// epochs in the dedupe identity without carrying the model-authored brief
	// text — and any credential it holds — in the encoded work ID that
	// diagnostic consumers log. The claim acknowledgment threads the delivered
	// brief from the run's durable spec, not from this descriptor.
	InboundEscalationDigest string `json:"inboundEscalationDigest,omitempty"`
	Publication             bool   `json:"publication,omitempty"`
	// QueueLane and AgentName record where the offer came from: the queue
	// lane that served it and the connector that owns it. They are carried
	// only by a connector that polls fallback queue lanes, so a
	// single-queue connector's work IDs stay byte-identical. A legacy ID
	// carries neither and belongs to the primary queue lane and the
	// connector's own agent.
	QueueLane string `json:"queueLane,omitempty"`
	AgentName string `json:"agentName,omitempty"`
}

// workSource identifies where one offered work item came from: the queue lane
// that served the offer and the Dispatch agent that owns it.
type workSource struct {
	queueLane string
	agentName string
}

// resolveWorkSource resolves the source queue lane and agent a work
// descriptor names. A descriptor that carries neither is a legacy ID: it
// belongs to this connector's primary queue lane and to this connector's own
// agent. A descriptor that names a queue lane this connector does not poll, or
// an agent that is not this connector's own, is refused: the work was offered
// elsewhere, and this connector must never claim, acknowledge, report, or
// settle it.
func (c *HTTPClient) resolveWorkSource(d workDescriptor) (workSource, error) {
	source := workSource{
		queueLane: strings.TrimSpace(d.QueueLane),
		agentName: strings.TrimSpace(d.AgentName),
	}
	if source.queueLane == "" {
		source.queueLane = c.queueLane
	}
	if source.agentName == "" {
		source.agentName = c.agentName
	}
	if !c.pollsQueue(source.queueLane) {
		return workSource{}, fmt.Errorf("dispatch client: work item names queue lane %q, which this connector does not poll", source.queueLane)
	}
	if source.agentName != c.agentName {
		return workSource{}, fmt.Errorf("dispatch client: work item names agent %q, which is not this connector's agent", source.agentName)
	}
	return source, nil
}

// APIError reports a non-2xx Dispatch response.
type APIError struct {
	StatusCode int
	Message    string
	// RetryAfter is the parsed Retry-After hint the response carried, zero
	// when the header was absent, malformed, non-positive, or already
	// elapsed. It is authoritative server retry guidance (a rate limit or
	// unavailable upstream telling Courier when to come back), captured here
	// so an observations report can honor it. It is never inferred from the
	// status code.
	RetryAfter time.Duration
}

func (e *APIError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("Dispatch API returned HTTP %d", e.StatusCode)
	}
	return fmt.Sprintf("Dispatch API returned HTTP %d: %s", e.StatusCode, e.Message)
}

// isPermanentRefusal reports the status codes that classify a failed
// exchange as a durable source refusal. 400 covers closed targets and
// request validation an identical report payload trips again; 403 covers a
// worker-bound identity acting on work it no longer owns. Contention, rate
// limits, and upstream outages arrive as 409, 429, or 5xx and stay
// retryable.
func isPermanentRefusal(statusCode int) bool {
	return statusCode == http.StatusBadRequest || statusCode == http.StatusForbidden
}

// maxAPIRetryAfter bounds an honored Retry-After hint at the same 24h planning
// horizon the rest of Courier uses, so a hostile or malformed hint can never
// park a retry indefinitely. A hint beyond the horizon is clamped, not ignored.
const maxAPIRetryAfter = 24 * time.Hour

// maxRetryAfterSeconds is the horizon in seconds: clamping before the multiply
// keeps a large but parseable integer (one whose seconds value alone overflows
// time.Duration when scaled) from wrapping into a short or negative hint.
const maxRetryAfterSeconds = int(maxAPIRetryAfter / time.Second)

// parseRetryAfter reads the standard Retry-After header as either a number of
// seconds or an HTTP date, clamped to maxAPIRetryAfter. An absent, malformed,
// negative, or already-elapsed value yields zero: Courier never invents a
// retry time the server did not state.
func parseRetryAfter(header http.Header) time.Duration {
	if header == nil {
		return 0
	}
	raw := strings.TrimSpace(header.Get("Retry-After"))
	if raw == "" {
		return 0
	}
	seconds, err := strconv.Atoi(raw)
	if errors.Is(err, strconv.ErrRange) {
		// A magnitude beyond int64 is a hint beyond any horizon: clamp the
		// positive side, drop the negative one, never fall through as
		// malformed.
		if seconds > 0 {
			return maxAPIRetryAfter
		}
		return 0
	}
	if err == nil {
		if seconds <= 0 {
			return 0
		}
		if seconds > maxRetryAfterSeconds {
			seconds = maxRetryAfterSeconds
		}
		return time.Duration(seconds) * time.Second
	}
	if when, err := http.ParseTime(raw); err == nil {
		until := time.Until(when)
		if until <= 0 {
			return 0
		}
		return min(until, maxAPIRetryAfter)
	}
	return 0
}

var _ source.HandoutAcker = (*HTTPClient)(nil)

// HTTPClient implements the Dispatch HTTP API behind the source adapter.
type HTTPClient struct {
	baseURL                  *url.URL
	token                    string
	agentName                string
	queueLane                string
	httpClient               HTTPDoer
	prStateChecker           PullRequestStateChecker
	reportIdempotencyEnabled bool
	diagnostics              *connector.Emitter
	connectorName            string
	// ciParkUnsupported latches the permanent observation that this
	// Dispatch deployment has not adopted the CI park lifecycle routes at
	// all (internal/source/dispatch/cipark.go): a bare 404 on a park-family
	// POST is version-skew evidence, never a per-item condition, and once
	// latched every park-family exchange short-circuits without an HTTP
	// round trip for the rest of the process.
	ciParkUnsupported atomic.Bool
	// retryUnsupported latches the permanent observation that this Dispatch
	// deployment has not adopted the fenced attempt-requeue routes at all
	// (internal/source/dispatch/retry.go): a bare 404 on a requeue POST is
	// version-skew evidence, never a per-item condition, and once latched every
	// further requeue short-circuits without an HTTP round trip for the rest of
	// the process, so a durable retry request settles unsupported instead of
	// retrying a route the server will never take.
	retryUnsupported atomic.Bool
	// observationsUnsupported latches the permanent observation that this
	// Dispatch deployment has not adopted the execution-observation route at
	// all (internal/source/dispatch/observations.go): a bare 404/405/501 on the
	// observations POST is version-skew evidence, and once latched further
	// reports short-circuit without an HTTP round trip for the life of the
	// process.
	observationsUnsupported atomic.Bool
	// rebaseCapabilityEnabled declares that THIS connector is configured as a
	// rebase executor (#715): discovery sends the versioned rebase-only
	// intake declaration (dispatch#1533) and accepts rebase work only on the
	// exact matching intake acknowledgment. It is a per-binding operator
	// choice, never a startup default, so ordinary lanes keep negotiating
	// nothing and stay operational with Dispatch deployments that predate the
	// contract entirely. Since #787 it also shapes the configured-ownership
	// verdict at every boundary: rebase-marked attempts on a connector that
	// enables it skip the lane-equality arm, and withdrawing the
	// configuration returns them to the full gate at the next refusal
	// boundary.
	rebaseCapabilityEnabled bool
	// rebaseCapableEnabled declares that THIS connector can execute
	// mechanical rebase work on its own queue lane (#886): discovery sends
	// capabilities=rebase-executor:1 on every next-task call but declares
	// no work scope, so the connector keeps its ordinary work and Dispatch
	// may hand it REBASE-marked followups (for agents the deployment added
	// to the rebase worker pool). A REBASE offer on such a connector is
	// accepted only on a version-matched intake acknowledgment that grants
	// the capability, and the configured-ownership verdict keeps full lane
	// equality for it: the lane that owns the claimant performs the rebase.
	// It is mutually exclusive with rebaseCapabilityEnabled, which names a
	// dedicated rebase-only executor; the manager rejects a binding that
	// carries both designations.
	rebaseCapableEnabled bool
	// fallbackQueueLanes are the additional queue lanes this connector polls
	// after its primary lane, in configured order. The list is empty for a
	// single-queue connector, which keeps its discovery bytes, work IDs, and
	// receipts unchanged.
	fallbackQueueLanes []string
	// ownershipQueues is the configured-ownership authority for PR repair:
	// claimant Dispatch agent name → the configured Dispatch queue lanes that
	// agent owns. A followup-pr handout is accepted only when its original
	// claimant is bound here to the queue lane the offer actually came from.
	// A nil map keeps the gate active — every claimant is then unknown — so
	// the gate is unconditional and an older Dispatch peer that supplies no
	// evidence has every fix-pr handout declined gracefully.
	ownershipQueues map[string][]string
	// handoutDeclines records, per declined generation, that the decline was
	// already settled with the deployment: the recoverable release landed, or
	// the deployment refused it and the refusal stands as the evidence. The
	// latch covers both decline kinds — a rebase offer Courier cannot safely
	// execute, and a followup-pr handout its configured ownership bindings do
	// not authorize. A declined generation must not be re-released on every
	// later poll — one release per generation per process — so the decline
	// keeps surfacing with its ownership evidence intact while the source's
	// own stale-handout reclaimer remains the documented bounded recovery
	// path.
	handoutDeclines sync.Map
}

// NewClient creates a Dispatch HTTP client without a queue lane override.
func NewClient(baseURL, agentName, token string, timeout time.Duration, clients ...HTTPDoer) (*HTTPClient, error) {
	return newClient(baseURL, agentName, "", token, timeout, clients...)
}

// NewClientWithLane creates a Dispatch HTTP client with a queue lane override.
func NewClientWithLane(baseURL, agentName, queueLane, token string, timeout time.Duration, clients ...HTTPDoer) (*HTTPClient, error) {
	return newClient(baseURL, agentName, queueLane, token, timeout, clients...)
}

// NewClientWithLanes creates a Dispatch HTTP client that polls its primary
// queue lane first and then the configured fallback lanes, in the configured
// order. An invalid fallback configuration is rejected here rather than at
// the first poll, so a misconfigured connector never starts.
func NewClientWithLanes(baseURL, agentName, queueLane string, fallbackQueueLanes []string, token string, timeout time.Duration, clients ...HTTPDoer) (*HTTPClient, error) {
	client, err := newClient(baseURL, agentName, queueLane, token, timeout, clients...)
	if err != nil {
		return nil, err
	}
	lanes, err := ValidateFallbackQueueLanes(queueLane, fallbackQueueLanes)
	if err != nil {
		return nil, err
	}
	client.fallbackQueueLanes = lanes
	return client, nil
}

// ValidateFallbackQueueLanes normalizes the fallback queue lanes one connector
// polls: every entry is trimmed, and a blank entry, a repeated entry, or an
// entry that repeats the primary queue lane is rejected. An empty fallback
// list is valid and yields no fallback lanes at all, which is what keeps a
// single-queue connector's discovery, work IDs, and receipts unchanged.
func ValidateFallbackQueueLanes(primary string, fallbacks []string) ([]string, error) {
	if len(fallbacks) == 0 {
		return nil, nil
	}
	primary = strings.TrimSpace(primary)
	lanes := make([]string, 0, len(fallbacks))
	seen := make(map[string]struct{}, len(fallbacks))
	for _, lane := range fallbacks {
		lane = strings.TrimSpace(lane)
		if lane == "" {
			return nil, errors.New("dispatch client: fallback queue lane must not be blank")
		}
		if lane == primary {
			return nil, fmt.Errorf("dispatch client: fallback queue lane %q repeats the primary queue lane", lane)
		}
		if _, exists := seen[lane]; exists {
			return nil, fmt.Errorf("dispatch client: fallback queue lane %q is configured more than once", lane)
		}
		seen[lane] = struct{}{}
		lanes = append(lanes, lane)
	}
	return lanes, nil
}

// WithFallbackQueueLanes configures the fallback queue lanes this connector
// polls after its primary lane. An invalid configuration is a startup fault
// the operator must fix, so it panics like the other configuration setters
// rather than failing a poll later.
func (c *HTTPClient) WithFallbackQueueLanes(lanes ...string) *HTTPClient {
	normalized, err := ValidateFallbackQueueLanes(c.queueLane, lanes)
	if err != nil {
		panic(err)
	}
	c.fallbackQueueLanes = normalized
	return c
}

// configuredQueueLanes is the ordered list of queue lanes this connector
// polls: the primary lane first, then the configured fallback lanes.
func (c *HTTPClient) configuredQueueLanes() []string {
	lanes := make([]string, 0, 1+len(c.fallbackQueueLanes))
	lanes = append(lanes, c.queueLane)
	lanes = append(lanes, c.fallbackQueueLanes...)
	return lanes
}

// pollsQueue reports whether this connector polls the given queue lane. The
// comparison is exact string equality: no alias normalization, prefix match,
// or case folding applies, and LaneProfile names are never Dispatch queue-lane
// identities.
func (c *HTTPClient) pollsQueue(queue string) bool {
	for _, lane := range c.configuredQueueLanes() {
		if lane == queue {
			return true
		}
	}
	return false
}

// hasFallbackQueues reports whether this connector polls more than one queue
// lane. A single-queue connector keeps its discovery bytes, work IDs, and
// receipts byte-identical to the pre-fallback behavior.
func (c *HTTPClient) hasFallbackQueues() bool {
	return len(c.fallbackQueueLanes) > 0
}

// WithPullRequestStateChecker configures stale follow-up detection.
func (c *HTTPClient) WithPullRequestStateChecker(checker PullRequestStateChecker) *HTTPClient {
	c.prStateChecker = checker
	return c
}

// WithReportIdempotency configures whether the Dispatch report handler accepts idempotencyKey.
func (c *HTTPClient) WithReportIdempotency(enabled bool) *HTTPClient {
	c.reportIdempotencyEnabled = enabled
	return c
}

// WithRebaseCapability declares this connector a rebase executor under the
// versioned rebase-only intake contract (#715, misospace/dispatch#1532 as
// shipped in dispatch#1533). Enabled per Dispatch binding — never by default
// — discovery then declares work_scope=rebase-only, work_scope_version=1 and
// capabilities=rebase-executor:1 on every next-task call, and enforces,
// fail-closed:
//
//   - REBASE-marked work is accepted only on the exact v1 intake
//     acknowledgment (contract version 1, the rebase-only scope, the scope
//     enforced, rebase-executor granted at the requested version), and only
//     as rebase mode — never mapped onto fix-pr;
//   - ordinary work returned to a rebase-only connector is an ignored scope,
//     a protocol error, and never accepted;
//   - an absent intake acknowledgment (an older Dispatch), a different
//     contract version, an unenforced scope, and a capability verdict that
//     is not granted or requested at another version are all failed
//     negotiation, never success.
//
// Connectors that do not enable this option keep negotiating nothing: their
// discovery bytes are unchanged, which is what keeps existing lanes
// operational with Dispatch deployments that predate the contract.
func (c *HTTPClient) WithRebaseCapability(enabled bool) *HTTPClient {
	c.rebaseCapabilityEnabled = enabled
	return c
}

// WithRebaseCapable declares this connector able to execute mechanical
// rebase work on its own queue lane alongside its ordinary work (#886).
// Enabled per Dispatch binding — never by default — discovery then declares
// capabilities=rebase-executor:1 on every next-task call WITHOUT any work
// scope, which is Dispatch's proof (misospace/dispatch#1532) that a
// REBASE-marked followup may be handed to this poll. Enforced fail-closed:
//
//   - a REBASE-marked offer is accepted only on an intake acknowledgment
//     with contract version 1 and rebase-executor granted at the requested
//     version, and only as rebase mode — never mapped onto fix-pr; an
//     absent or malformed acknowledgment declines the offer through the
//     defined release path;
//   - ordinary work is unaffected: the connector declares no scope, so it
//     keeps the full ordinary queue under the unchanged configured-
//     ownership gate;
//   - the ownership verdict keeps full lane equality for REBASE-marked
//     work, so only the connector whose queue lane owns the claimant
//     accepts the rebase.
//
// A binding must not combine this option with WithRebaseCapability: a
// rebase-only executor serves no ordinary work. The manager rejects the
// combined designation at startup.
func (c *HTTPClient) WithRebaseCapable(enabled bool) *HTTPClient {
	c.rebaseCapableEnabled = enabled
	return c
}

// WithOwnershipBindings installs the configured-ownership authority for PR
// repair (#761): a map of claimant Dispatch agent name → configured Dispatch
// queue lane. The map is copied on set, so later mutation of the caller's
// map cannot change a live client's verdicts. The gate itself is always on:
// with no bindings configured, every claimant is unknown and every fix-pr
// handout is declined through the receipt-fenced ownership path.
func (c *HTTPClient) WithOwnershipBindings(bindings map[string]string) *HTTPClient {
	installed := make(map[string][]string, len(bindings))
	for claimant, lane := range bindings {
		installed[claimant] = []string{lane}
	}
	c.ownershipQueues = installed
	return c
}

// WithOwnershipQueues installs the configured-ownership authority for PR
// repair with the queue lanes each claimant owns: a map of claimant Dispatch
// agent name → configured Dispatch queue lanes. A claimant that owns more than
// one lane authorizes a handout from any of them, which is what lets a
// connector that polls fallback queues accept work the claimant's own lane
// served. The map and every slice are copied on set, so later mutation of the
// caller's data cannot change a live client's verdicts.
func (c *HTTPClient) WithOwnershipQueues(bindings map[string][]string) *HTTPClient {
	installed := make(map[string][]string, len(bindings))
	for claimant, lanes := range bindings {
		installed[claimant] = append([]string(nil), lanes...)
	}
	c.ownershipQueues = installed
	return c
}

// WithConnectorDiagnostics attaches the connector diagnostic envelope the
// client emits its own diagnostics through, together with the bounded
// connector identity every emission carries. A nil emitter leaves every
// emission a no-op, so existing call sites are unchanged. Registration of the
// connector name, vocabulary, exclusion limit, and capability catalogue
// happens once at adapter construction.
func (c *HTTPClient) WithConnectorDiagnostics(em *connector.Emitter, connectorName string) *HTTPClient {
	validateConnectorName(connectorName)
	c.diagnostics = em
	c.connectorName = connectorName
	return c
}

func newClient(baseURL, agentName, queueLane, token string, timeout time.Duration, clients ...HTTPDoer) (*HTTPClient, error) {
	if strings.TrimSpace(baseURL) == "" {
		return nil, ErrInvalidBaseURL
	}
	u, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || u.Scheme == "" || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, ErrInvalidBaseURL
	}
	if strings.TrimSpace(agentName) == "" {
		return nil, errors.New("dispatch client: agent name is required")
	}
	if strings.TrimSpace(token) == "" {
		return nil, ErrMissingToken
	}
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	if len(clients) > 1 {
		return nil, errors.New("dispatch client: at most one HTTP client may be supplied")
	}
	httpClient := HTTPDoer(&http.Client{Timeout: timeout})
	if len(clients) == 1 && clients[0] != nil {
		httpClient = clients[0]
	}
	return &HTTPClient{
		reportIdempotencyEnabled: true,
		baseURL:                  u,
		token:                    strings.TrimSpace(token),
		agentName:                strings.TrimSpace(agentName),
		queueLane:                strings.TrimSpace(queueLane),
		httpClient:               httpClient,
		connectorName:            defaultConnectorName,
	}, nil
}

func (c *HTTPClient) Discover(ctx context.Context) ([]source.WorkItem, error) {
	return c.discover(ctx, nil)
}

// DiscoverForCapacity discovers work for a capacity identity. The exclusions
// argument is accepted for interface compatibility but is not wire-encoded:
// the generation-granular exclude_pr_fix fence cannot express the inbound
// brief's transfer epoch, and any retained queue-backed followup-pr generation
// can receive a brief later, so a generation exclusion could suppress a
// newly briefed delivery that the epoch-exact local dedupe must materialize
// (#1169 review). Re-offered retained work is absorbed by the runner's
// same-identity dedupe; Dispatch's per-agent handout ledger scans past
// candidates the agent was already handed.
func (c *HTTPClient) DiscoverForCapacity(ctx context.Context, capacityID string, exclusions []source.WorkItem) ([]source.WorkItem, error) {
	query := url.Values{"capacity": {capacityID}}
	return c.discover(ctx, query)
}

// DiscoverExcluding discovers work; the exclusions argument is accepted for
// interface compatibility but is not wire-encoded, for the same reason
// DiscoverForCapacity ignores it (#1169 review): the generation-granular wire
// fence cannot express the brief epoch, so the epoch-exact local dedupe is
// the only safe fence.
func (c *HTTPClient) DiscoverExcluding(ctx context.Context, exclusions []source.WorkItem) ([]source.WorkItem, error) {
	return c.Discover(ctx)
}

const maxSafeInteger = 9007199254740991

var dispatchRepoPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}/[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$`)

type nextTaskResponse struct {
	Task
	// Intake is Dispatch's versioned intake acknowledgment (rebase.go),
	// returned only to a poll that declared an intake contract. Absent
	// otherwise — which is exactly how an older Dispatch (no intake field)
	// fails closed.
	Intake json.RawMessage `json:"intake"`
	// shouldRunSet records that the answer stated shouldRun explicitly: a
	// missing or null value decodes to the same false as an explicit no.
	shouldRunSet bool
}

// UnmarshalJSON decodes the answer and records whether shouldRun was stated
// explicitly, so a missing or null value is never read as an explicit false.
func (r *nextTaskResponse) UnmarshalJSON(data []byte) error {
	type alias nextTaskResponse
	var decoded alias
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	var stated struct {
		ShouldRun *bool `json:"shouldRun"`
	}
	if err := json.Unmarshal(data, &stated); err != nil {
		return err
	}
	*r = nextTaskResponse(decoded)
	r.shouldRunSet = stated.ShouldRun != nil
	return nil
}

// discoveryOutcome classifies what one queue lane's poll produced.
type discoveryOutcome string

const (
	// discoveryAssigned means the queue lane offered work and the offer was
	// accepted: the discovery cycle stops here.
	discoveryAssigned discoveryOutcome = "assigned"
	// discoveryIdle means the queue lane answered with an explicit successful
	// idle response. It is the only answer that permits the next queue lane.
	discoveryIdle discoveryOutcome = "idle"
	// discoveryDeclined means the queue lane offered work this connector
	// refuses. The cycle stops without an error: the item stays discoverable
	// for the lane that owns it.
	discoveryDeclined discoveryOutcome = "declined"
)

// discoveryResult is one queue lane's poll outcome.
type discoveryResult struct {
	items   []source.WorkItem
	outcome discoveryOutcome
}

// discover polls the connector's queue lanes in order: the primary lane
// first, then the configured fallback lanes. Only an explicit successful idle
// response advances to the next lane; the first assignment stops the cycle,
// and a failure or a refusal stops it as well, so a fallback lane is never
// used to work around an admission or ownership refusal.
func (c *HTTPClient) discover(ctx context.Context, query url.Values) (items []source.WorkItem, err error) {
	// Availability is connector-declared (§3.5), observed per discovery
	// attempt: a successful read of any shape is available, a transport
	// failure is unreachable, and every other failure is degraded.
	defer func() {
		if err != nil {
			if ex := exchangeOf(err); ex != nil && ex.reason == reasonTransportError {
				c.diagnostics.Availability(c.connectorName, connector.AvailabilityUnreachable)
				return
			}
			c.diagnostics.Availability(c.connectorName, connector.AvailabilityDegraded)
			return
		}
		c.diagnostics.Availability(c.connectorName, connector.AvailabilityAvailable)
	}()
	for _, queue := range c.configuredQueueLanes() {
		result, pollErr := c.discoverQueue(ctx, query, queue)
		if pollErr != nil {
			log.FromContext(ctx).V(1).Info("dispatch client: queue lane poll failed", "agent", c.agentName, "queueLane", queue, "outcome", "error")
			return nil, pollErr
		}
		log.FromContext(ctx).V(1).Info("dispatch client: polled queue lane", "agent", c.agentName, "queueLane", queue, "outcome", string(result.outcome))
		switch result.outcome {
		case discoveryAssigned:
			log.FromContext(ctx).Info("dispatch client: work selected from queue lane", "agent", c.agentName, "queueLane", queue)
			return result.items, nil
		case discoveryIdle:
			continue
		case discoveryDeclined:
			return nil, nil
		}
	}
	return nil, nil
}

// discoverQueue polls one queue lane exactly once and classifies the answer.
// Every check the poll has always made — the capability declarations, the
// capacity query, the exclusions acknowledgment, the rebase intake, the
// pull-request state, and the configured-ownership gate — runs per queue lane,
// and the lane that served the offer is the lane the ownership gate judges
// against.
func (c *HTTPClient) discoverQueue(ctx context.Context, query url.Values, queue string) (discoveryResult, error) {
	var response nextTaskResponse
	endpoint := "/api/agents/" + url.PathEscape(c.agentName) + "/next-task"
	queryParts := make([]string, 0, 3)
	// The #1569 ownership-evidence capability rides every next-task call
	// whose connector enforces the configured-ownership gate — that is
	// every connector, followup-pr and rebase alike, because the gate
	// revalidates before the rebase classification too (dispatch#1582).
	// A peer that does not know the capability grants nothing and emits no
	// ownership block; the gate then declines every followup-pr as
	// evidence-missing, which is the same fail-closed posture as before
	// the capability existed. On rebase polls the rebase-executor declaration
	// is prepended and the rebase-model-executor declaration appended because
	// the rebase intake contracts require them.
	capabilities := prOwnershipEvidenceCapabilityRequest + "," + escalationOutcomeCapabilityRequest + ",pr-fix-publication:1"
	if c.rebaseCapabilityEnabled {
		// The versioned rebase-only intake declaration rides every next-task
		// call of a rebase executor connector (#715): the rebase-only work
		// scope, the scope version, and the rebase-executor capability, all
		// at the exact values Dispatch negotiated in dispatch#1533. A
		// deployment that has not adopted the contract refuses the unknown
		// parameters (400) or ignores them; either way the response
		// validation below is what keeps that skew from becoming silent
		// acceptance.
		capabilities = rebaseCapabilityRequest + "," + capabilities + "," + rebaseModelCapabilityRequest
		queryParts = append(queryParts,
			workScopeQueryParam+"="+rebaseOnlyScope,
			workScopeVersionQueryParam+"="+rebaseOnlyScopeVersion)
	} else if c.rebaseCapableEnabled {
		// A rebase-capable connector (#886) declares the execution proof
		// without the rebase-only scope: the capability alone is what makes
		// this poll eligible for a REBASE hand-out, while the unscoped poll
		// keeps serving the lane's ordinary work.
		capabilities = rebaseCapabilityRequest + "," + capabilities + "," + rebaseModelCapabilityRequest
	}
	queryParts = append(queryParts, capabilityQueryParam+"="+capabilities)
	if query != nil {
		if encoded := query.Encode(); encoded != "" {
			queryParts = append(queryParts, encoded)
		}
	}
	if len(queryParts) > 0 {
		endpoint += "?" + strings.Join(queryParts, "&")
	}
	if err := c.doWithLane(ctx, http.MethodGet, endpoint, nil, &response, queue); err != nil {
		return discoveryResult{}, err
	}
	task := response.Task
	if !response.shouldRunSet {
		// A queue answer that does not state shouldRun explicitly is
		// ambiguous: the task contract requires the field, so neither an
		// idle answer that permits the next queue lane nor a work offer may
		// be read from it, and the cycle stops here.
		c.diagnostics.Diagnostic(c.connectorName, connector.SignalProtocolError, reasonAmbiguousTaskResponse)
		return discoveryResult{}, fmt.Errorf("dispatch client: ambiguous task response: shouldRun is missing or null")
	}
	if task.Type == "idle" {
		// An idle response can still carry the briefs addressed to this
		// identity (#1169): the oldest in escalation and every deliverable
		// one in pendingEscalations. They produce no work item, but they are
		// parsed so an absent block and a malformed one stay distinguishable
		// and a malformed block surfaces as a protocol error instead of
		// passing silently.
		c.observeIdleEscalations(ctx, &response)
		if task.ShouldRun {
			// An idle answer that claims work is ambiguous: the queue did not
			// say whether it has work, so it may not be read as an idle
			// answer that permits the next queue lane.
			c.diagnostics.Diagnostic(c.connectorName, connector.SignalProtocolError, reasonAmbiguousTaskResponse)
			return discoveryResult{}, fmt.Errorf("dispatch client: ambiguous task response: idle task marked runnable")
		}
		if c.rebaseCapabilityEnabled {
			// Idle answers nothing about the intake contract, so idleness is
			// never read as negotiation success. When the server did not
			// answer the request at all, surface it once per process so an
			// operator sees a rebase lane polling a peer that cannot speak
			// the contract — without turning every idle poll into a failure.
			// A rebase-capable poll is deliberately not surfaced here: its
			// ordinary lane stays healthy with a pre-intake peer (which
			// offers no REBASE work at all), and an unscoped poll that does
			// meet a REBASE offer fails closed at the offer itself (#886),
			// where the signal is actionable.
			if negotiated, reason := validateRebaseIntake(response.Intake); !negotiated && reason == reasonRebaseCapabilityMissing {
				c.diagnostics.Diagnostic(c.connectorName, connector.SignalProtocolError, reasonRebaseCapabilityMissing)
			}
		}
		return discoveryResult{outcome: discoveryIdle}, nil
	}
	if !task.ShouldRun {
		// A non-idle answer that claims no work is ambiguous too: the queue
		// named a work type and withheld the offer, so it may not be read as
		// an idle answer that permits the next queue lane.
		c.diagnostics.Diagnostic(c.connectorName, connector.SignalProtocolError, reasonAmbiguousTaskResponse)
		return discoveryResult{}, fmt.Errorf("dispatch client: ambiguous task response: task type %q is not runnable", task.Type)
	}
	if task.Type != "implement" && task.Type != "followup-pr" {
		c.diagnostics.Diagnostic(c.connectorName, connector.SignalProtocolError, reasonUnsupportedTaskType)
		return discoveryResult{}, fmt.Errorf("dispatch client: unsupported task type %q", task.Type)
	}
	if c.rebaseCapabilityEnabled {
		negotiated, reason := validateRebaseIntake(response.Intake)
		if !negotiated {
			c.diagnostics.Diagnostic(c.connectorName, connector.SignalProtocolError, reason)
			// Old Dispatch stamped the handout BEFORE returning this task:
			// the queue write (agentHandouts push, handout receipt, attemptType
			// lane stamp) is committed before next-task responds. Refusing
			// with the negotiation error alone would leave that live handout
			// reserved until the source's stale-handout recovery. When the
			// offer carries a valid receipt, release that exact handout
			// through the bounded decline path — generation-fenced, at most
			// once per generation, never fabricated, never accepted — before
			// surfacing the failure (#715, dispatch#1533 review). An offer
			// without a valid receipt (issue implementation work carries no
			// prFixItem) has nothing to release.
			if task.PRFixItem != nil && strings.TrimSpace(task.PRFixItem.ID) != "" && task.PRFixItem.Generation >= 1 {
				return discoveryResult{}, c.declineRebase(ctx, task, fmt.Sprintf("intake negotiation failed (%s)", reason))
			}
			return discoveryResult{}, fmt.Errorf("dispatch client: rebase intake negotiation failed (%s); offered %s work is declined, never accepted", reason, task.Type)
		}
	}
	task.escalationOutcomeGranted = escalationOutcomeIntakeGranted(response.Intake)
	task.publicationGranted = reportCapabilityGranted(response.Intake, "pr-fix-publication", 1)
	if len(task.Escalation) > 0 {
		// A transferred work item arrives with its brief (#1169). A malformed
		// block is a contract violation: the offer is skipped and the poll
		// keeps going rather than running the work without the brief its
		// claim acknowledgment would require — the item stays available at
		// the source and is offered again once the block is well-formed.
		brief, err := parseInboundEscalationBrief(task.Escalation)
		if err != nil {
			c.diagnostics.Diagnostic(c.connectorName, connector.SignalProtocolError, reasonMalformedResponse)
			log.FromContext(ctx).Info("dispatch client: task carries a malformed escalation brief; offer skipped", "error", err.Error())
			return discoveryResult{outcome: discoveryDeclined}, nil
		}
		task.inboundEscalation = brief
	}
	origin := c.offerSource(queue)
	itemID, err := taskWorkItemFrom(task, origin)
	if err != nil {
		return discoveryResult{}, err
	}
	repo, ref, err := taskRef(task)
	if err != nil {
		return discoveryResult{}, err
	}
	mode := "resolve-issue"
	if task.Type == "followup-pr" {
		// Configured-ownership gate (#761): a followup-pr handout is accepted
		// only when the Dispatch evidence on the item names an original
		// claimant that Courier's configured dispatch bindings know, and — for
		// fix-pr work — bind to the queue lane the offer actually came from.
		// The gate runs before the merged/closed stale check so foreign work
		// is never marked stale, and before the rebase classification so a
		// foreign or evidence-less rebase offer is declined by ownership even
		// when the capability is negotiated. A REBASE-marked offer on a
		// connector that negotiated the rebase-executor contract is the one
		// exception (#787): REBASE exclusivity is the DISPATCH_REBASE_AGENTS
		// pool, not the lane column (misospace/dispatch#1327), so the verdict
		// there is known-claimant membership without the lane comparison. The
		// configured queue-lane values are compared with exact string
		// equality; no alias normalization, prefix match, or case folding is
		// applied, and LaneProfile names are never Dispatch lane identities.
		claimant := originalClaimantEvidence(task)
		fixType := ""
		if task.PRFixItem != nil {
			fixType = task.PRFixItem.FixType
		}
		if reason, why := c.ownershipVerdict(claimant, fixType, queue); reason != "" {
			// The decline path releases the reservation (or latches for this
			// generation when the release is refused) and emits the
			// ownership diagnostic; the refusal itself is settled either
			// way. Discovery surfaces no work and no error, so an ownership
			// refusal never fails the poll loop: the lane stays available
			// and the item stays discoverable for its owning lane (#761).
			// The decline outcome is logged, not returned, so a refused
			// release stays visible without turning the refusal into a
			// failed poll. The log names only bounded metadata, never the
			// receipt or hand-out token.
			if decline := c.declineOwnership(ctx, task, reason, why); decline != nil {
				log.FromContext(ctx).Info("dispatch client: followup-pr handout declined by configured ownership", "reason", reason, "why", why, "queueLane", queue, "agent", c.agentName)
			}
			return discoveryResult{outcome: discoveryDeclined}, nil
		}
		state, err := c.checkPullRequestState(ctx, task.PullRequest)
		if err != nil {
			return discoveryResult{}, err
		}
		if state.Merged || strings.EqualFold(state.State, "closed") {
			if task.PRFixItem != nil {
				if err := c.markPRFixStale(ctx, task.PullRequest, state, task.PRFixItem.Generation); err != nil {
					return discoveryResult{}, err
				}
			}
			return discoveryResult{outcome: discoveryDeclined}, nil
		}
		mode = "fix-pr"
		if task.PRFixItem != nil && isRebaseFixType(task.PRFixItem.FixType) {
			// REBASE-marked work rides this transport but never rides the
			// fix-pr execution path (#715). Accept it only as rebase work,
			// only when this connector negotiated the capability, and only
			// with a valid queue receipt; otherwise decline it through the
			// defined release path and surface why — a silent fallback to
			// fix-pr is the exact failure this contract exists to prevent.
			if !c.rebaseCapabilityEnabled && !c.rebaseCapableEnabled {
				return discoveryResult{}, c.declineRebase(ctx, task, "rebase capability is not negotiated for this connector")
			}
			if c.rebaseCapableEnabled && !c.rebaseCapabilityEnabled {
				// An unscoped rebase-capable poll validates the intake
				// acknowledgment at the offer itself (#886): Dispatch only
				// hands REBASE work to a poll it granted the capability, so
				// a missing, foreign-version, or ungranted acknowledgment on
				// a REBASE offer is failed negotiation, declined through the
				// same release path — never accepted, and ordinary work on
				// this connector is untouched by it.
				if negotiated, reason := validateRebaseCapableIntake(response.Intake); !negotiated {
					c.diagnostics.Diagnostic(c.connectorName, connector.SignalProtocolError, reason)
					return discoveryResult{}, c.declineRebase(ctx, task, fmt.Sprintf("intake negotiation failed (%s)", reason))
				}
			}
			if strings.TrimSpace(task.PRFixItem.ID) == "" || task.PRFixItem.Generation < 1 {
				c.diagnostics.Diagnostic(c.connectorName, connector.SignalProtocolError, reasonRebaseTaskInvalid)
				return discoveryResult{}, fmt.Errorf("dispatch client: rebase task carries no valid PR-fix receipt")
			}
			mode = "rebase"
		} else if c.rebaseCapabilityEnabled {
			// A negotiated rebase-only connector was offered ordinary work:
			// the rebase-only scope was ignored. That is a protocol error,
			// not ordinary work, and it is never accepted — accepting it
			// would silently broaden the rebase lane back into the fix loop.
			c.diagnostics.Diagnostic(c.connectorName, connector.SignalProtocolError, reasonRebaseFilterIgnored)
			return discoveryResult{}, fmt.Errorf("dispatch client: rebase-only connector was offered non-rebase work; the rebase-only scope was ignored and the work is declined unclaimed")
		}
	}
	context := ""
	if task.PRFixItem != nil {
		var receipt dispatchContext
		receipt.PRFixID, receipt.Generation = task.PRFixItem.ID, task.PRFixItem.Generation
		receipt.HandoutToken = task.PRFixItem.HandoutToken
		receipt.FixType = task.PRFixItem.FixType
		receipt.RebaseModel = mode == "rebase" && rebaseModelAuthorized(response.Intake, task.RebaseModel)
		receipt.QueueLane = origin.queueLane
		receipt.AgentName = origin.agentName
		encoded, _ := json.Marshal(receipt)
		context = string(encoded)
	}
	return discoveryResult{
		items: []source.WorkItem{{
			ID:                     itemID,
			Context:                context,
			Mode:                   mode,
			Repo:                   repo,
			Ref:                    ref,
			Assignment:             newAssignment(task.Reasons),
			InboundEscalationBrief: task.inboundEscalation,
		}},
		outcome: discoveryAssigned,
	}, nil
}

// offerSource is the source a discovery offer carries in its work ID and its
// claim receipt. A connector that polls fallback queue lanes records the lane
// that served the offer and its own agent; a single-queue connector records
// neither, which keeps its work IDs and receipts byte-identical.
func (c *HTTPClient) offerSource(queue string) workSource {
	if !c.hasFallbackQueues() {
		return workSource{}
	}
	return workSource{queueLane: queue, agentName: c.agentName}
}

type dispatchContext struct {
	ClaimToken   string `json:"claimToken,omitempty"`
	PRFixID      string `json:"prFixId,omitempty"`
	Generation   int    `json:"generation,omitempty"`
	HandoutToken string `json:"handoutToken,omitempty"`
	// FixType survives in the durable receipt so a rebase-marked attempt
	// stays rebase-marked through recovery and settlement (#715).
	FixType string `json:"fixType,omitempty"`
	// RebaseModel records that Dispatch granted model-assist resolution for
	// this exact hand-out (#924); the launch path combines it with local
	// config, and local config alone never arms the resolver.
	RebaseModel bool `json:"rebaseModel,omitempty"`
	// QueueLane and AgentName carry the source of the offer through the
	// claim receipt, so a later boundary recognizes work that a fallback
	// queue served. They are carried only by a connector that polls fallback
	// queue lanes; a receipt without them belongs to the primary queue lane.
	QueueLane string `json:"queueLane,omitempty"`
	AgentName string `json:"agentName,omitempty"`
}

func encodeDispatchContext(existing, token, fixID string, generation int) string {
	return encodeDispatchContextWithSource(existing, token, fixID, generation, "", "")
}

// encodeDispatchContextWithSource re-encodes a claim receipt and records the
// queue lane and agent the offer came from. An empty source leaves the
// receipt's own annotations untouched, which is what keeps a single-queue
// connector's receipts byte-identical.
func encodeDispatchContextWithSource(existing, token, fixID string, generation int, queueLane, agentName string) string {
	var value dispatchContext
	_ = json.Unmarshal([]byte(existing), &value)
	if token != "" {
		value.ClaimToken = token
	}
	if fixID != "" {
		// The grant authorizes one hand-out generation: a re-claim at
		// another receipt never inherits it (#924).
		value.RebaseModel = value.RebaseModel && value.PRFixID == fixID && value.Generation == generation
		value.PRFixID, value.Generation = fixID, generation
	}
	if queueLane != "" {
		value.QueueLane = queueLane
	}
	if agentName != "" {
		value.AgentName = agentName
	}
	encoded, _ := json.Marshal(value)
	return string(encoded)
}

// encodeReceipt re-encodes a claim receipt for this connector. The source
// annotations ride the receipt only when the connector polls fallback queue
// lanes; a single-queue connector's receipts stay byte-identical.
func (c *HTTPClient) encodeReceipt(existing, token, fixID string, generation int, origin workSource) string {
	if !c.hasFallbackQueues() {
		return encodeDispatchContext(existing, token, fixID, generation)
	}
	return encodeDispatchContextWithSource(existing, token, fixID, generation, origin.queueLane, origin.agentName)
}

func (c *HTTPClient) PrepareCapacityRecovery(ctx context.Context, id, opaqueContext string) (source.CapacityRecoveryProof, error) {
	// Resolve the issue ID the same way Claim does: Dispatch's task offer may
	// carry only repo+number, and the fence still rides the claim receipt, so
	// the state lookup adds no trust the claim did not already establish.
	d, err := c.resolveIssue(ctx, id)
	if err != nil {
		return source.CapacityRecoveryProof{}, err
	}
	if _, err := c.resolveWorkSource(d); err != nil {
		return source.CapacityRecoveryProof{}, err
	}
	var receipt dispatchContext
	if json.Unmarshal([]byte(opaqueContext), &receipt) != nil {
		return source.CapacityRecoveryProof{}, source.ErrUnsupportedCapacityRecovery
	}
	if d.Type == "implement" && d.IssueID != "" && receipt.ClaimToken != "" {
		return source.CapacityRecoveryProof{FenceToken: receipt.ClaimToken, WorkIdentity: WorkIdentity(id), SafetyProof: "trusted workspace safety established by core"}, nil
	}
	if d.Type == "followup-pr" && d.PRFixID != "" && d.Generation > 0 && receipt.PRFixID == d.PRFixID && receipt.Generation == d.Generation && receipt.HandoutToken != "" {
		return source.CapacityRecoveryProof{FenceToken: receipt.HandoutToken, WorkIdentity: WorkIdentity(id), SafetyProof: "trusted workspace safety established by core"}, nil
	}
	return source.CapacityRecoveryProof{}, source.ErrUnsupportedCapacityRecovery
}

func (c *HTTPClient) SettleCapacityExhaustion(ctx context.Context, id, opaqueContext string, handoff source.CapacityHandoff) error {
	// Same resolution as PrepareCapacityRecovery: the server-side lease check
	// on claimToken remains the authority for both paths.
	d, err := c.resolveIssue(ctx, id)
	if err != nil {
		return err
	}
	origin, err := c.resolveWorkSource(d)
	if err != nil {
		return err
	}
	var receipt dispatchContext
	if json.Unmarshal([]byte(opaqueContext), &receipt) != nil || handoff.FenceToken == "" || handoff.WorkIdentity != WorkIdentity(id) {
		return source.ErrUnsupportedCapacityRecovery
	}
	if d.Type == "implement" && d.IssueID != "" && receipt.ClaimToken == handoff.FenceToken {
		if d.IssueRepo == "" || d.IssueNumber <= 0 || d.IssueID == "" {
			return source.ErrUnsupportedCapacityRecovery
		}
		marker := capacityReceiptMarker(handoff.FenceToken, handoff.IdempotencyKey, handoff.WorkIdentity)
		settlement := capacitySettlementTag(handoff.IdempotencyKey, handoff.WorkIdentity)
		if c.issueCapacityHandoffAudited(ctx, d, marker, settlement) {
			return nil
		}
		postHandoff := func(claimToken, receiptMarker string) error {
			note := receiptMarker
			if settlement != "" {
				note += "; settlement:" + settlement
			}
			body := map[string]any{"issueId": d.IssueID, "repoFullName": d.IssueRepo, "issueNumber": d.IssueNumber, "agentName": origin.agentName, "claimToken": claimToken, "capacity": handoff.CapacityIdentity, "note": note}
			var response struct {
				Success bool `json:"success"`
			}
			if err := c.do(ctx, http.MethodPost, "/api/issues/capacity-handoff", body, &response); err != nil {
				return err
			}
			if response.Success {
				return nil
			}
			return errors.New("dispatch client: capacity handoff response did not confirm success")
		}
		err := postHandoff(handoff.FenceToken, marker)
		if err == nil {
			return nil
		}
		if c.issueCapacityHandoffAudited(ctx, d, marker, settlement) {
			return nil
		}
		// Claim churn around admission rotates the lease token after the run's
		// receipt was persisted, and a released claim leaves no fence at all.
		// Re-presenting the claim recovers the live token — Dispatch keeps the
		// token across same-agent renewals — so one bounded retry fences
		// against the live lease instead of an inert one, and settlement of a
		// BlockedExternal capacity run never wedges (#388). Refusals that are
		// not rotation (new owner, human hold, expiry, closed issue) never
		// re-claim.
		if claimLeaseRotated(err) {
			if adopted, adoptErr := c.reacquireClaimToken(ctx, d); adoptErr == nil && adopted != "" && adopted != handoff.FenceToken {
				adoptedMarker := capacityReceiptMarker(adopted, handoff.IdempotencyKey, handoff.WorkIdentity)
				if c.issueCapacityHandoffAudited(ctx, d, adoptedMarker, settlement) {
					return nil
				}
				if retryErr := postHandoff(adopted, adoptedMarker); retryErr == nil {
					return nil
				} else if c.issueCapacityHandoffAudited(ctx, d, adoptedMarker, settlement) {
					return nil
				} else {
					return classifyCapacityHandoff(retryErr)
				}
			}
		}
		return classifyCapacityHandoff(err)
	}
	if d.Type == "followup-pr" && receipt.HandoutToken == handoff.FenceToken && receipt.PRFixID == d.PRFixID && receipt.Generation == d.Generation && d.PRFixID != "" && d.Generation > 0 {
		body := map[string]any{"taskType": d.Type, "outcome": "capacity-exhausted", "repoFullName": d.Repo, "pullRequestNumber": d.Number, "capacity": handoff.CapacityIdentity, "idempotencyKey": handoff.IdempotencyKey, "prFixItem": map[string]any{"id": d.PRFixID, "generation": d.Generation, "handoutToken": handoff.FenceToken}}
		var response struct {
			Resolution struct {
				Matched bool   `json:"matched"`
				Action  string `json:"action"`
				ItemID  string `json:"itemId"`
			} `json:"prFixResolution"`
		}
		if err := c.do(ctx, http.MethodPost, "/api/agents/"+url.PathEscape(origin.agentName)+"/tasks/report", body, &response); err != nil {
			return classifyCapacityHandoff(err)
		}
		if !response.Resolution.Matched || response.Resolution.ItemID != d.PRFixID || response.Resolution.Action != "deferred" {
			return source.ErrStaleCapacitySettlement
		}
		return nil
	}
	return source.ErrUnsupportedCapacityRecovery
}

func capacityReceiptMarker(claimToken, idempotencyKey, workIdentity string) string {
	sum := sha256.Sum256([]byte(claimToken + "\x00" + idempotencyKey + "\x00" + workIdentity))
	return fmt.Sprintf("capacity-receipt:%x", sum[:])
}

// capacitySettlementTag is the token-independent identity of one settlement
// attempt, stamped onto every receipt note beside the token-specific marker.
// A handoff that lands under an adopted token while its success is never
// persisted (lost response, controller crash) would otherwise be invisible to
// later passes, whose receipt still names the original token and whose re-claim
// mints a third one — each pass deriving a fresh marker and posting a duplicate
// settlement (#395). The tag lets any pass replay the landed row from durable
// audit evidence without conflating a previous settlement: the key is the run's
// settlement identity, unique per attempt, and only this adapter writes it.
func capacitySettlementTag(idempotencyKey, workIdentity string) string {
	if idempotencyKey == "" {
		return ""
	}
	sum := sha256.Sum256([]byte("settlement\x00" + idempotencyKey + "\x00" + workIdentity))
	return fmt.Sprintf("%x", sum[:])
}

type capacityAuditEntry struct {
	Action      string `json:"action"`
	Success     bool   `json:"success"`
	Repo        string `json:"repoFullName"`
	IssueNumber int    `json:"issueNumber"`
	IssueID     string `json:"issueId"`
	Notes       string `json:"notes"`
}

func (c *HTTPClient) issueCapacityHandoffAudited(ctx context.Context, d workDescriptor, marker, settlement string) bool {
	endpoint := "/api/audit?repo=" + url.QueryEscape(d.IssueRepo) + "&limit=100"
	var entries []capacityAuditEntry
	if err := c.do(ctx, http.MethodGet, endpoint, nil, &entries); err != nil {
		return false
	}
	for _, entry := range entries {
		if entry.Action == "issue_capacity_handoff" && entry.Success && entry.Repo == d.IssueRepo && entry.IssueNumber == d.IssueNumber && entry.IssueID == d.IssueID {
			// A note carries this settlement if it holds the receipt marker for
			// a token this pass knows (legacy notes held only the marker), or
			// the settlement tag written under any token (#395).
			if entry.Notes == marker || strings.HasSuffix(entry.Notes, "; "+marker) ||
				(settlement != "" && strings.HasSuffix(entry.Notes, "; settlement:"+settlement)) {
				return true
			}
		}
	}
	return false
}

func (c *HTTPClient) Claim(ctx context.Context, id string) error {
	// The receipt-less fallback carries no brief, so it cannot acknowledge an
	// escalation hand-off. Escalated work never reaches it: the dispatch
	// adapter implements ClaimWithReceipt, which the controller prefers and
	// which threads the run's durable brief for the acknowledgment.
	_, err := c.ClaimWithReceipt(ctx, id, "", nil)
	return err
}

func (c *HTTPClient) ClaimWithReceipt(ctx context.Context, id, existingContext string, brief *source.InboundEscalationBrief) (string, error) {
	d, err := c.resolveIssue(ctx, id)
	if err != nil {
		return "", err
	}
	if d.Type == "followup-pr" {
		// The configured-ownership gate is rechecked at the claim/admission
		// boundary (#761), not only where the handout was discovered: the
		// bindings this connector enforces are the authority, and an attempt
		// whose evidence does not name an authorized claimant must not be
		// admitted for execution. The refusal releases the reservation with
		// the exact receipt and keeps the item discoverable for the lane that
		// owns it. A handout offered by a queue lane this connector does not
		// poll, or by another agent, is refused the same way.
		if err := c.refuseOwnership(ctx, d); err != nil {
			return "", err
		}
		origin, err := c.resolveWorkSource(d)
		if err != nil {
			return "", err
		}
		// The escalation hand-off is consumed only by the destination's issue
		// claim — the one endpoint Dispatch fences on the brief echo — and the
		// linked issue is a separate work item, so this path posts no issue
		// claim and no echo even when the hand-out carried a brief (#1169).
		return c.encodeReceipt(existingContext, "", d.PRFixID, d.Generation, origin), nil
	}
	origin, err := c.resolveWorkSource(d)
	if err != nil {
		return "", err
	}
	if d.IssueID == "" {
		return existingContext, nil
	}
	body := map[string]any{"issueId": d.IssueID, "repoFullName": d.IssueRepo, "issueNumber": d.IssueNumber, "agentName": origin.agentName}
	if brief != nil {
		// A transferred work item's claim must echo the exact brief the peer
		// delivered (#1169): the hand-off stays available and the claim is
		// refused with HTTP 409 until the acknowledgment matches. The brief is
		// threaded in from the run's durable spec rather than read from the work
		// ID, so the ID never carries the model-authored text (#1169 review).
		body["escalationBrief"] = escalationBriefBody(brief)
	}
	var response struct {
		ClaimToken string `json:"claimToken"`
	}
	if err := c.do(ctx, http.MethodPost, "/api/issues/claim", body, &response); err != nil {
		return "", escalationClaimRefusal(err)
	}
	if strings.TrimSpace(response.ClaimToken) == "" {
		// Older servers can execute ordinary work but cannot fence recovery.
		return existingContext, nil
	}
	return c.encodeReceipt(existingContext, response.ClaimToken, "", 0, origin), nil
}

func (c *HTTPClient) Release(ctx context.Context, id string) error {
	d, err := c.resolveIssue(ctx, id)
	if err != nil {
		return err
	}
	origin, err := c.resolveWorkSource(d)
	if err != nil {
		return err
	}
	if d.Type == "followup-pr" {
		return nil
	}
	if d.IssueID == "" {
		return nil
	}
	body := map[string]any{
		"issueId":      d.IssueID,
		"repoFullName": d.IssueRepo,
		"issueNumber":  d.IssueNumber,
		"agentName":    origin.agentName,
	}
	return c.do(ctx, http.MethodPost, "/api/issues/unclaim", body, nil)
}

func (c *HTTPClient) SetStatus(ctx context.Context, id, status string) error {
	d, err := c.resolveIssue(ctx, id)
	if err != nil {
		return err
	}
	origin, err := c.resolveWorkSource(d)
	if err != nil {
		return err
	}
	if d.Type == "followup-pr" {
		return nil
	}
	if strings.TrimPrefix(status, "status/") == "needs-human" {
		status = "blocked"
	}
	if d.IssueID == "" {
		return nil
	}
	body := map[string]any{
		"issueId":      d.IssueID,
		"repoFullName": d.IssueRepo,
		"issueNumber":  d.IssueNumber,
		"status":       strings.TrimPrefix(status, "status/"),
		"agentName":    origin.agentName,
	}
	if strings.TrimPrefix(status, "status/") == "blocked" {
		body["blockedReason"] = "Courier run requires human intervention"
	}
	return c.do(ctx, http.MethodPost, "/api/issues/status", body, nil)
}

func (c *HTTPClient) checkPullRequestState(ctx context.Context, pullRequest *PullRequest) (PullRequestState, error) {
	if pullRequest == nil || pullRequest.Repo == "" || pullRequest.Number <= 0 {
		return PullRequestState{}, errors.New("dispatch client: followup task has no valid pull request")
	}
	if c.prStateChecker == nil {
		return PullRequestState{}, ErrPRStateCheckerNeeded
	}
	return c.prStateChecker.CheckPullRequestState(ctx, pullRequest.Repo, pullRequest.Number)
}

// asSuperseded maps only an explicitly stale generation to a terminal source
// result. A superseded generation is a normal, expected identity outcome
// (§3.4): it counts under identity/generation-advanced, and the underlying
// 409 exchange — deferred past the do() choke point — is absorbed rather
// than also counted as a protocol error. A 409 that is not a stale
// generation is an ordinary failure and counts under its HTTP class here,
// where the classification is final.
func (c *HTTPClient) asSuperseded(err error) error {
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusConflict &&
		(strings.Contains(strings.ToLower(apiErr.Message), "generation mismatch") || strings.Contains(strings.ToLower(apiErr.Message), "expected generation")) {
		c.diagnostics.Diagnostic(c.connectorName, connector.SignalIdentity, reasonIdentityGenerationAdvanced)
		absorbExchange(err)
		return fmt.Errorf("%w: %w", source.ErrSuperseded, err)
	}
	c.countPendingExchange(err)
	return err
}

// claimLeaseRotated reports a Dispatch 409 proving the receipt's claim token is
// no longer the live fence: a re-claim rotated the lease (stale_claim_token) or
// the fenced claim is gone entirely (no_active_claim), leaving the same agent
// free to re-present its own claim. Ownership changes, human holds, expiry, and
// closed/done refusals are not rotation — re-claiming through one would
// overwrite a new owner or reverse a human — so they stay on the ordinary
// classification path. Dispatch currently returns these refusals as plain
// {error: message} bodies without machine-readable codes, so the code is
// honored when present and the message otherwise.
func claimLeaseRotated(err error) bool {
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusConflict {
		return false
	}
	var response struct {
		Code string `json:"code"`
	}
	if json.Unmarshal([]byte(apiErr.Message), &response) == nil {
		switch response.Code {
		case "stale_claim_token", "no_active_claim":
			return true
		case "claim_expired", "ownership_changed", "human_hold", "issue_done", "issue_closed", "handoff_race_lost":
			return false
		}
	}
	message := strings.ToLower(apiErr.Message)
	return strings.Contains(message, "claimtoken does not match") ||
		strings.Contains(message, "re-issued claim invalidates") ||
		strings.Contains(message, "no active tokened claim")
}

// reacquireClaimToken re-presents this agent's claim to recover the token the
// live lease holds. Dispatch renews a same-agent lease without rotating its
// token, so this adopts the winning fence rather than stealing a newer claim's.
// Any refusal fails here and settlement stays on its original error.
func (c *HTTPClient) reacquireClaimToken(ctx context.Context, d workDescriptor) (string, error) {
	// No escalation echo: a capacity settlement only re-presents a claim the
	// run already holds, and the admission claim that issued it acknowledged
	// and consumed the hand-off. Dispatch no longer requires the acknowledgment
	// on a consumed hand-off (#1169), and the work ID carries only the brief's
	// digest, never the text to echo (#1169 review).
	body := map[string]any{"issueId": d.IssueID, "repoFullName": d.IssueRepo, "issueNumber": d.IssueNumber, "agentName": c.agentName}
	var response struct {
		ClaimToken string `json:"claimToken"`
	}
	if err := c.do(ctx, http.MethodPost, "/api/issues/claim", body, &response); err != nil {
		return "", escalationClaimRefusal(err)
	}
	return strings.TrimSpace(response.ClaimToken), nil
}

// classifyCapacityHandoff maps explicit ownership/human conflicts to stale work;
// contention and infrastructure failures remain retryable, unknown codes unchanged.
func classifyCapacityHandoff(err error) error {
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusConflict {
		return err
	}
	var response struct {
		Code string `json:"code"`
	}
	if json.Unmarshal([]byte(apiErr.Message), &response) != nil {
		return err
	}
	switch response.Code {
	case "stale_claim_token", "claim_expired", "ownership_changed", "human_hold", "no_active_claim", "issue_done", "issue_closed":
		return fmt.Errorf("%w: %w", source.ErrStaleCapacitySettlement, err)
	case "handoff_race_lost":
		return err
	default:
		return err
	}
}

// AckHandout acknowledges the PR-fix hand-out stamped on a queue-backed
// follow-up attempt (dispatch#1211). Dispatch records the ack per
// `(agent, generation)` the moment the worker's run durably materializes, so
// the stale-handout reclaimer can tell a live attempt from a lost one and a
// settled park leaves the hand-out fully accounted (#456). The call is
// generation-pinned and idempotent server-side: a repeat ack is a success,
// not an error. Only the endpoint's known moot refusals prove the hand-out
// state has already moved on and degrade to a no-op: 404 with the known
// `pr-fix item not found` response (the item is gone), 403 with
// `reason: "not-handed"` (the hand-out was never ours), or 409 with a known
// moot reason (the generation was re-issued, the item left QUEUED, or the
// hand-out released). Any other 403 or 404 — worker-scope or auth
// rejections, a non-bearer auth mode, an older deployment, or a missing
// route — is not proof the ledger moved on and returns an error, as does an
// unknown 409 reason, a transport failure, or a server failure: the hand-out
// stays in the reclaimable state the reclaimer exists for, and the caller
// logs without blocking materialization.
func (c *HTTPClient) AckHandout(ctx context.Context, item source.WorkItem) error {
	d, err := decodeWorkID(item.ID)
	if err != nil {
		return fmt.Errorf("dispatch client: decode work item for hand-out ack: %w", err)
	}
	if d.Type != "followup-pr" || d.PRFixID == "" || d.Generation < 1 {
		// Not a queue-backed PR-fix attempt: nothing to acknowledge, and
		// nothing this connector may act on from another lane.
		if _, err := c.resolveWorkSource(d); err != nil {
			return err
		}
		return nil
	}
	// The configured-ownership gate is rechecked before the hand-out is
	// acknowledged (#761): an acknowledgement tells Dispatch this agent owns
	// the attempt, so a hand-out the configured bindings do not authorize must
	// never be acknowledged. The refusal leaves the hand-out stamped to this
	// agent — the attempt may already be executing — and the claim and
	// pre-launch boundaries release the exact receipt for every attempt this
	// connector refuses to execute.
	if err := c.refuseOwnershipAck(d); err != nil {
		return err
	}
	origin, err := c.resolveWorkSource(d)
	if err != nil {
		return err
	}
	repo := strings.ToLower(d.Repo)
	if d.Repo == "" || !dispatchRepoPattern.MatchString(repo) || d.Number <= 0 || d.Number > maxSafeInteger || d.Generation > maxSafeInteger {
		return fmt.Errorf("dispatch client: invalid PR-fix hand-out descriptor")
	}
	err = c.do(ctx, http.MethodPost, "/api/pr-fix-queue/ack", map[string]any{
		"repo": repo, "pr": d.Number, "generation": d.Generation, "agentName": origin.agentName,
	}, nil)
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		switch apiErr.StatusCode {
		case http.StatusNotFound:
			// Only the endpoint's known not-found response proves the item
			// is gone; a route-level 404 (older deployment, missing route)
			// is not ledger evidence and must surface.
			if strings.Contains(strings.ToLower(apiErr.Message), "pr-fix item not found") {
				return nil
			}
		case http.StatusForbidden:
			// Only the known not-handed refusal proves the hand-out was
			// never ours; a worker-scope, auth-mode, or other 403 is a
			// configuration failure, not ledger evidence, and must surface.
			var response struct {
				Reason string `json:"reason"`
			}
			if json.Unmarshal([]byte(apiErr.Message), &response) == nil && response.Reason == "not-handed" {
				return nil
			}
		case http.StatusConflict:
			// Only the known moot refusals are no-ops; an unknown refusal
			// reason must surface, never silently drop ledger evidence.
			var response struct {
				Reason string `json:"reason"`
			}
			if json.Unmarshal([]byte(apiErr.Message), &response) == nil {
				switch response.Reason {
				case "generation-mismatch", "not-queued", "not-stamped":
					return nil
				}
			}
		}
	}
	// A 4xx refusal that reached here is a real failure, not ledger evidence;
	// its protocol-error class was deferred past the choke point and is
	// counted now, once.
	c.countPendingExchange(err)
	return err
}

func (c *HTTPClient) markPRFixBlocked(ctx context.Context, d workDescriptor, note string) error {
	if d.Type != "followup-pr" || d.PRFixID == "" {
		return nil
	}
	if strings.TrimSpace(note) == "" {
		note = "Courier run requires human intervention"
	}
	return c.asSuperseded(c.do(ctx, http.MethodPost, "/api/pr-fix-queue/mark", map[string]any{
		"repo": d.Repo, "pr": d.Number, "status": "BLOCKED", "note": note,
		"generation": d.Generation,
	}, nil))
}

// markPRFixWaitingExternal records a Courier-classified dependency wait on
// the issued PR-fix generation. Unlike a BLOCKED mark it must not surface to
// a human; unlike a STALE mark it must not retire the work. Dispatch treats
// it as a recoverable, generation-fenced wait: the attempt is not reissued,
// fixAttempts is not advanced, and the item is left discoverable; the queue
// re-offers the item when its bounded recheck deadline (retryAt) elapses.
// See DESIGN.md §267 for the cross-repo contract this depends on.
//
// Dispatch's #1250 contract (misospace/dispatch#1273) requires the bounded
// structured externalWait dependency on every new WAITING_EXTERNAL mark: a
// mark without one fails closed to a PARKED/invalid_wait park that nothing
// re-offers. Courier's wait has no forge-verifiable dependency, so it
// presents the cooldown-recheck contract the queue re-offers on its bounded
// deadline (externalwait.go).
func (c *HTTPClient) markPRFixWaitingExternal(ctx context.Context, d workDescriptor, note string) error {
	if d.Type != "followup-pr" || d.PRFixID == "" {
		return nil
	}
	if strings.TrimSpace(note) == "" {
		note = "Courier run is waiting on an external prerequisite"
	}
	return c.asSuperseded(c.do(ctx, http.MethodPost, "/api/pr-fix-queue/mark", map[string]any{
		"repo": d.Repo, "pr": d.Number, "status": "WAITING_EXTERNAL", "note": note,
		"generation":   d.Generation,
		"externalWait": cooldownExternalWait(d, note),
	}, nil))
}

func (c *HTTPClient) markPRFixStale(ctx context.Context, pullRequest *PullRequest, state PullRequestState, generation int) error {
	if pullRequest == nil {
		return errors.New("dispatch client: cannot mark missing pull request stale")
	}
	note := "upstream pull request is closed without merge"
	if state.Merged {
		note = "upstream pull request is merged"
	}
	return c.asSuperseded(c.do(ctx, http.MethodPost, "/api/pr-fix-queue/mark", map[string]any{
		"repo": pullRequest.Repo, "pr": pullRequest.Number, "status": "STALE", "note": note,
		"generation": generation,
	}, nil))
}

func (c *HTTPClient) reportTaskWithPR(ctx context.Context, d workDescriptor, outcome, failure string, lifecycle source.Lifecycle) error {
	body := map[string]any{
		"taskType":     d.Type,
		"outcome":      outcome,
		"repoFullName": d.Repo,
	}
	// The merged Dispatch tasks/report route does not consume idempotencyKey;
	// only send it when an explicitly configured deployment supports it.
	if lifecycle.IdempotencyKey != "" && c.reportIdempotencyEnabled {
		body["idempotencyKey"] = lifecycle.IdempotencyKey
	}
	if lifecycle.StartedAt != nil {
		body["startedAt"] = *lifecycle.StartedAt
	}
	if d.Type == "followup-pr" {
		body["pullRequestNumber"] = d.Number
		if d.PRURL != "" {
			body["pullRequestUrl"] = d.PRURL
		}
	} else {
		body["issueNumber"] = d.Number
	}
	if d.Type == "followup-pr" && d.IssueNumber > 0 {
		body["issueNumber"] = d.IssueNumber
	}
	// Dispatch settles a queue-backed follow-up only against the attempt it
	// issued, so echo that token back; linked-PR follow-ups have none. The
	// token fences Dispatch's hand-out release to the exact issuance on every
	// outcome, so a stale same-generation report can never release a newer
	// re-issued hand-out. Legacy work ids carry no token and omit it.
	if d.Type == "followup-pr" && d.PRFixID != "" {
		body["prFixItem"] = map[string]any{"id": d.PRFixID, "generation": d.Generation}
		if d.HandoutToken != "" {
			body["prFixItem"].(map[string]any)["handoutToken"] = d.HandoutToken
			if outcome == "pr_updated" && d.Publication && lifecycle.PublishedHead != "" {
				body["prFixPublication"] = map[string]any{"version": 1, "headSha": lifecycle.PublishedHead}
			}
		}
		// A queue-backed waiting-external report settles the issued attempt
		// through Dispatch's resolver, so it must carry the same structured
		// cooldown-recheck contract the queue mark presents (#1250): a
		// report without a valid dependency parks the item fail-closed.
		if outcome == outcomeWaitingExternal {
			body["externalWait"] = cooldownExternalWait(d, failure)
		}
	}
	if number, rawURL := parsePullRequest(lifecycle.PR); number > 0 {
		body["pullRequestNumber"] = number
		if rawURL != "" {
			body["pullRequestUrl"] = rawURL
		}
	}
	if failure != "" {
		body["error"] = failure
	}
	// An escalated report carries the brief the escalation target judges
	// (#930). It rides only the escalated outcome: every other outcome's
	// report shape is unchanged.
	if outcome == outcomeEscalated {
		if escalation := escalationBody(lifecycle.Escalation); escalation != nil {
			body["escalation"] = escalation
		}
	}
	if len(lifecycle.Telemetry) > 0 {
		body["telemetry"] = lifecycle.Telemetry
	}
	// The rebase semantic-conflict refusal rides the blocked report as
	// bounded evidence for Dispatch's episode transfer (#1077); every other
	// outcome — and a refusal this client cannot render — keeps the ordinary
	// blocked body byte-identical.
	if lifecycle.RebaseRefusal != nil && outcome == "blocked" {
		if refusal := rebaseRefusalBody(lifecycle.RebaseRefusal); refusal != nil {
			// A rendered refusal classifies the block as a human decision, so
			// the queue item ends BLOCKED and needs-human, not a bare give-up.
			body["blockReason"] = "human_decision"
			body["rebaseRefusal"] = refusal
		}
	}
	err := c.do(ctx, http.MethodPost, "/api/agents/"+url.PathEscape(c.agentName)+"/tasks/report", body, nil)
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusBadRequest && isInvalidOutcomeResponse(apiErr.Message) {
		// The source rejected the outcome; this classification path owns the
		// exchange's diagnostic under the unsupported-task-type class, and
		// the report outcome itself is counted at the Report boundary.
		c.diagnostics.Diagnostic(c.connectorName, connector.SignalProtocolError, reasonUnsupportedTaskType)
		absorbExchange(err)
		return fmt.Errorf("%w: %w", source.ErrUnsupportedOutcome, apiErr)
	}
	return err
}

// rebaseRefusalBody renders the bounded structured refusal for Dispatch's
// transfer contract (misospace/dispatch, blob 5d786341). It fails closed to
// nil — the ordinary blocked body — when the kind is missing, and bounds
// every value defensively so an oversized or control-character-bearing field
// can never 400 the report: the receiver measures string length in UTF-16
// code units (JavaScript string length), so the bounds count UTF-16 units,
// not Go runes.
func rebaseRefusalBody(refusal *source.RebaseRefusal) map[string]any {
	if refusal == nil {
		return nil
	}
	kind := strings.TrimSpace(refusal.Kind)
	if kind == "" {
		return nil
	}
	files := make([]string, 0, len(refusal.ConflictingFiles))
	for _, file := range refusal.ConflictingFiles {
		file = strings.TrimSpace(file)
		if file == "" || utf16Len(file) > 200 || hasControlChars(file) {
			continue
		}
		files = append(files, file)
		if len(files) == 20 {
			break
		}
	}
	body := map[string]any{
		"kind":             boundRefusalText(kind, 64),
		"conflictingFiles": files,
	}
	if explanation := boundRefusalText(strings.TrimSpace(refusal.Explanation), 1000); explanation != "" {
		body["explanation"] = explanation
	}
	if baseRef := boundRefusalText(strings.TrimSpace(refusal.BaseRef), 200); baseRef != "" {
		body["baseRef"] = baseRef
	}
	if head := boundRefusalText(strings.TrimSpace(refusal.ExpectedRemoteHead), 100); head != "" {
		body["expectedRemoteHead"] = head
	}
	return body
}

// boundRefusalText cuts text to at most max UTF-16 code units on a rune
// boundary: Dispatch's parser measures with JavaScript string length, which
// counts UTF-16 code units, so a Go rune count can exceed the receiver's
// bound and 400 the report.
func boundRefusalText(text string, max int) string {
	if utf16Len(text) <= max {
		return text
	}
	units := 0
	for i, r := range text {
		width := 1
		if r >= 0x10000 {
			width = 2
		}
		if units+width > max {
			return text[:i]
		}
		units += width
	}
	return text
}

// utf16Len counts text's UTF-16 code units — the length JavaScript's .length
// reports for the string.
func utf16Len(text string) int {
	units := 0
	for _, r := range text {
		if r >= 0x10000 {
			units += 2
		} else {
			units++
		}
	}
	return units
}

// hasControlChars reports whether text carries a C0 control character or DEL,
// which Dispatch rejects in a conflicting-file entry.
func hasControlChars(text string) bool {
	for _, r := range text {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func isInvalidOutcomeResponse(message string) bool {
	var response struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal([]byte(message), &response); err != nil {
		return false
	}
	return strings.HasPrefix(strings.TrimSpace(response.Error), "Invalid outcome. Must be one of:")
}

// escalationBody renders the escalation block an escalated task report
// carries (#930): the target the work was routed to and the coordinator's
// bounded brief. The brief is model-authored text and a proposal only; the
// escalation target applies its own policy to it.
func escalationBody(report *source.EscalationReport) map[string]any {
	if report == nil {
		return nil
	}
	body := map[string]any{
		"target":         report.Target,
		"decisionNeeded": report.DecisionNeeded,
	}
	if len(report.AlternativesConsidered) > 0 {
		body["alternativesConsidered"] = report.AlternativesConsidered
	}
	if report.Evidence != "" {
		body["evidence"] = report.Evidence
	}
	if report.WorkCompleted != "" {
		body["workCompleted"] = report.WorkCompleted
	}
	return body
}

// reportAlreadyAddressed settles the issued attempt through Dispatch's
// already-addressed path with the bounded evidence; version-skew refusals
// classify as unsupported outcomes like every other task report.
func (c *HTTPClient) reportAlreadyAddressed(ctx context.Context, d workDescriptor, lifecycle source.Lifecycle) error {
	body := map[string]any{
		"taskType":     d.Type,
		"outcome":      outcomeAlreadyAddressed,
		"repoFullName": d.Repo,
	}
	if lifecycle.IdempotencyKey != "" && c.reportIdempotencyEnabled {
		body["idempotencyKey"] = lifecycle.IdempotencyKey
	}
	if lifecycle.StartedAt != nil {
		body["startedAt"] = *lifecycle.StartedAt
	}
	if d.Type == "followup-pr" {
		body["pullRequestNumber"] = d.Number
		if d.PRURL != "" {
			body["pullRequestUrl"] = d.PRURL
		}
	} else if d.Number > 0 {
		body["issueNumber"] = d.Number
	}
	if d.Type == "followup-pr" && d.IssueNumber > 0 {
		body["issueNumber"] = d.IssueNumber
	}
	if d.Type == "followup-pr" && d.PRFixID != "" {
		body["prFixItem"] = map[string]any{"id": d.PRFixID, "generation": d.Generation}
		if d.HandoutToken != "" {
			body["prFixItem"].(map[string]any)["handoutToken"] = d.HandoutToken
		}
	}
	// The observed pull request carries the settlement's identity: when the
	// run observed a canonical number or URL, it overrides the descriptor's,
	// exactly as every other task report does.
	if number, rawURL := parsePullRequest(lifecycle.PR); number > 0 {
		body["pullRequestNumber"] = number
		if rawURL != "" {
			body["pullRequestUrl"] = rawURL
		}
	}
	if evidence := boundString(strings.TrimSpace(lifecycle.Evidence), outcomeAlreadyAddressedEvidenceMax); evidence != "" {
		body["evidence"] = evidence
	}
	if len(lifecycle.Telemetry) > 0 {
		body["telemetry"] = lifecycle.Telemetry
	}
	err := c.do(ctx, http.MethodPost, "/api/agents/"+url.PathEscape(c.agentName)+"/tasks/report", body, nil)
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusBadRequest && isInvalidOutcomeResponse(apiErr.Message) {
		c.diagnostics.Diagnostic(c.connectorName, connector.SignalProtocolError, reasonUnsupportedTaskType)
		absorbExchange(err)
		return fmt.Errorf("%w: %w", source.ErrUnsupportedOutcome, apiErr)
	}
	return err
}

// reportClose is the already_done sibling of reportTaskWithPR: valid only
// for implement tasks, always idempotency-keyed (Dispatch requires the key
// for this outcome regardless of reportIdempotencyEnabled), and never
// carrying PR, PR-fix, or telemetry fields. The coordinator's proposal is
// never closure authorization: an accepted response without a close
// resolution means the outcome was not recorded, so it fails closed, and an
// empty resolution object with a missing action fails the same way.
func (c *HTTPClient) reportClose(ctx context.Context, d workDescriptor, lifecycle source.Lifecycle) (source.CloseResolution, error) {
	if d.Type != "implement" {
		return source.CloseResolution{}, fmt.Errorf("%w: close reports are valid only for implement tasks, got %q", source.ErrUnsupportedOutcome, d.Type)
	}
	if d.Repo == "" || d.Number <= 0 {
		return source.CloseResolution{}, errors.New("dispatch client: close report requires a valid issue reference")
	}
	if strings.TrimSpace(lifecycle.IdempotencyKey) == "" {
		return source.CloseResolution{}, errors.New("dispatch client: close report requires an idempotency key")
	}
	if lifecycle.Close == nil || len(lifecycle.Close.Criteria) == 0 {
		return source.CloseResolution{}, errors.New("dispatch client: close report requires at least one grounded criterion")
	}
	criteria := make([]map[string]any, 0, len(lifecycle.Close.Criteria))
	for _, criterion := range lifecycle.Close.Criteria {
		criteria = append(criteria, map[string]any{"criterion": criterion.Criterion, "path": criterion.Path, "excerpt": criterion.Excerpt})
	}
	body := map[string]any{
		"taskType":       d.Type,
		"outcome":        outcomeAlreadyDone,
		"repoFullName":   d.Repo,
		"issueNumber":    d.Number,
		"idempotencyKey": lifecycle.IdempotencyKey,
		"close":          map[string]any{"criteria": criteria},
	}
	if lifecycle.Close.Evidence != "" {
		body["evidence"] = lifecycle.Close.Evidence
	}
	if lifecycle.StartedAt != nil {
		body["startedAt"] = *lifecycle.StartedAt
	}
	var response struct {
		CloseResolution *struct {
			Action         string   `json:"action"`
			Reason         string   `json:"reason"`
			Reasons        []string `json:"reasons"`
			HeadSHA        string   `json:"headSha"`
			EvidenceDigest string   `json:"evidenceDigest"`
		} `json:"closeResolution"`
	}
	err := c.do(ctx, http.MethodPost, "/api/agents/"+url.PathEscape(c.agentName)+"/tasks/report", body, &response)
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusBadRequest && isInvalidOutcomeResponse(apiErr.Message) {
		// The source rejected the outcome; this classification path owns the
		// exchange's diagnostic under the unsupported-task-type class, and
		// the report outcome itself is counted at the ReportClose boundary.
		c.diagnostics.Diagnostic(c.connectorName, connector.SignalProtocolError, reasonUnsupportedTaskType)
		absorbExchange(err)
		return source.CloseResolution{}, fmt.Errorf("%w: %w", source.ErrUnsupportedOutcome, apiErr)
	}
	if err != nil {
		return source.CloseResolution{}, err
	}
	if response.CloseResolution == nil {
		return source.CloseResolution{}, errors.New("dispatch client: close report accepted without a close resolution")
	}
	if strings.TrimSpace(response.CloseResolution.Action) == "" {
		return source.CloseResolution{}, errors.New("dispatch client: close resolution carries no action")
	}
	// The action passes through verbatim, including strings this client does
	// not know: Dispatch's resolution is authoritative and the controller
	// decides what each action settles to.
	return source.CloseResolution{
		Action:         response.CloseResolution.Action,
		Reason:         response.CloseResolution.Reason,
		Reasons:        response.CloseResolution.Reasons,
		HeadSHA:        response.CloseResolution.HeadSHA,
		EvidenceDigest: response.CloseResolution.EvidenceDigest,
	}, nil
}

func parsePullRequest(value string) (int, string) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, ""
	}
	if number, err := strconv.Atoi(value); err == nil && number > 0 {
		return number, ""
	}
	u, err := url.Parse(value)
	if err != nil || u.Path == "" {
		return 0, ""
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	for i := 0; i+1 < len(parts); i++ {
		if strings.EqualFold(parts[i], "pull") {
			number, err := strconv.Atoi(parts[i+1])
			if err == nil && number > 0 {
				return number, value
			}
		}
	}
	return 0, ""
}

func (c *HTTPClient) PreLaunch(ctx context.Context, id string) error {
	d, err := decodeWorkID(id)
	if err != nil {
		return err
	}
	if d.Type != "followup-pr" {
		if _, err := c.resolveWorkSource(d); err != nil {
			return err
		}
		c.diagnostics.Diagnostic(c.connectorName, connector.SignalRevalidation, reasonRevalidationCurrent)
		return nil
	}
	// The configured-ownership gate is rechecked here, the last boundary
	// before a coordinator starts (#761). This is the boundary the admission
	// path and the recovery path both pass through — a run that was claimed
	// before this gate existed, or one whose connector restarted under a
	// different binding configuration, is refused here instead of executing
	// foreign work. The refusal runs before the merged/closed check so work
	// this connector does not own is never marked stale.
	if err := c.refuseOwnership(ctx, d); err != nil {
		return err
	}
	pullRequest := &PullRequest{Repo: d.Repo, Number: d.Number}
	state, err := c.checkPullRequestState(ctx, pullRequest)
	if err != nil {
		return err
	}
	if state.Merged || strings.EqualFold(state.State, "closed") {
		if d.PRFixID != "" {
			if err := c.markPRFixStale(ctx, pullRequest, state, d.Generation); err != nil {
				return err
			}
			// The STALE mark released the queue-backed attempt's hand-out,
			// so the compare-and-set claim of this attempt is gone before
			// launch (§3.4): a normal outcome, counted under identity.
			c.diagnostics.Diagnostic(c.connectorName, connector.SignalIdentity, reasonIdentityClaimReleased)
		}
		reason := reasonRevalidationClosedUnmerged
		if state.Merged {
			reason = reasonRevalidationMerged
		}
		c.diagnostics.Diagnostic(c.connectorName, connector.SignalRevalidation, reason)
		return fmt.Errorf("%w: upstream pull request %s#%d is no longer open", source.ErrStaleWork, d.Repo, d.Number)
	}
	c.diagnostics.Diagnostic(c.connectorName, connector.SignalRevalidation, reasonRevalidationCurrent)
	return nil
}

func (c *HTTPClient) Report(ctx context.Context, id string, lifecycle source.Lifecycle) error {
	d, err := decodeWorkID(id)
	if err != nil {
		return err
	}
	if _, err := c.resolveWorkSource(d); err != nil {
		return err
	}
	var final error
	switch lifecycle.Result {
	case source.ResultReady:
		outcome := "pr_updated"
		if d.Type == "implement" {
			outcome = "pr_opened"
		}
		final = c.reportTaskWithPR(ctx, d, outcome, "", lifecycle)
	case source.ResultBlocked:
		final = c.reportBlocked(ctx, d, lifecycle)
	case source.ResultCapacityExhausted:
		// Do not publish a waiting-external report: settlement is exclusively
		// performed by the fenced CapacityRecovery capability. No report was
		// attempted, so no report outcome is fabricated here.
		return nil
	case source.ResultBlockedExternal:
		// Recoverable dependency block. The task report uses a dedicated
		// outcome so Dispatch's existing failed-attempt accounting does not
		// fire; for a queue-backed follow-up the queue mark keeps the issued
		// generation current with a distinct recoverable status (no
		// advancement, no human park). See DESIGN.md §267 for the cross-repo
		// contract this depends on and the failure modes each signal rules
		// out.
		reportErr := c.reportTaskWithPR(ctx, d, outcomeWaitingExternal, lifecycle.Error, lifecycle)
		final = errors.Join(reportErr, c.markPRFixWaitingExternal(ctx, d, lifecycle.Error))
	case source.ResultEscalated:
		// A lane transfer, not a failed attempt: the report carries the
		// escalated outcome and the brief, never the failed outcome, so
		// Dispatch's failed-attempt accounting does not fire. No queue mark
		// rides it either — every mark in the vocabulary either parks the
		// item for a human or advances the attempt — so the work stays live
		// for the escalation target. The outcome is sent only when the poll's
		// intake acknowledgment granted the capability (#930): a Dispatch
		// that predates it keeps the prior human-decision settlement instead
		// of rejecting an outcome it cannot parse and parking the report
		// pending manual retry.
		if d.EscalationOutcome {
			final = c.reportTaskWithPR(ctx, d, outcomeEscalated, lifecycle.Error, lifecycle)
			break
		}
		// A peer that did not grant the escalated outcome keeps the ordinary
		// human-decision settlement: the controller selected the NeedsHuman
		// park state for this item, so the report is the blocked report and
		// the PR-fix queue mark (#930).
		final = c.reportBlocked(ctx, d, lifecycle)
	case source.ResultFailed:
		// Dispatch's failed report requeues eligible PR-fix work under its
		// existing attempt cap. A separate BLOCKED mark can target a stale
		// generation after the report advances the queue item.
		final = c.reportTaskWithPR(ctx, d, "failed", lifecycle.Error, lifecycle)
	case source.ResultHandedOff:
		// This is truthful, non-parking evidence; Dispatch discovers red checks
		// through its own PR-followup sync. It must not be Ready (green) or
		// BLOCKED (which parks the issue).
		final = c.reportTaskWithPR(ctx, d, "handed-off", lifecycle.Error, lifecycle)
	case source.ResultNoChange:
		// Retain enum compatibility, but a bare no-change assertion carries
		// no source-verified feedback evidence and cannot authorize FIXED.
		final = source.ErrUnsupportedOutcome
	case source.ResultAlreadyAddressed:
		// Evidence-verified no-change settlement (#1025): the dedicated
		// already-addressed outcome settles the queue item without the
		// head-moved guard; Dispatch re-verifies the PR merge state and
		// fails closed itself. The attempt fence rides with the report.
		final = c.reportAlreadyAddressed(ctx, d, lifecycle)
	default:
		return nil
	}
	c.emitReportOutcome(final)
	return final
}

// reportBlocked settles a blocked outcome through the blocked report, with
// the PR-fix BLOCKED mark only when the report alone does not settle the
// queue item. A valid structured refusal settles the queue item
// exclusively through the report: Dispatch transfers the episode — which
// requires the row QUEUED with the exact live receipt — or marks the row
// itself in the same settlement. An independent BLOCKED mark landing after a
// failed or ambiguous report would park the same live generation and clear
// that receipt, making the transfer impossible; the report's
// idempotency-keyed retry is the safe settlement path. Nil-refusal reports
// keep the report+mark pair.
func (c *HTTPClient) reportBlocked(ctx context.Context, d workDescriptor, lifecycle source.Lifecycle) error {
	reportErr := c.reportTaskWithPR(ctx, d, "blocked", lifecycle.Error, lifecycle)
	if lifecycle.BlockedReportParksPRFix || rebaseRefusalBody(lifecycle.RebaseRefusal) != nil {
		return reportErr
	}
	return errors.Join(reportErr, c.markPRFixBlocked(ctx, d, lifecycle.Error))
}

// emitReportOutcome counts one lifecycle-report outcome (§3) at the Report
// boundary. A superseded report must be dropped rather than retried, so it
// counts under its identity signal instead of a report reason.
func (c *HTTPClient) emitReportOutcome(final error) {
	switch {
	case final == nil:
		c.diagnostics.Diagnostic(c.connectorName, connector.SignalReport, reasonReportPublished)
	case errors.Is(final, source.ErrSuperseded):
		c.diagnostics.Diagnostic(c.connectorName, connector.SignalIdentity, reasonIdentitySuperseded)
	case errors.Is(final, source.ErrUnsupportedOutcome):
		c.diagnostics.Diagnostic(c.connectorName, connector.SignalReport, reasonReportUnsupported)
	case errors.Is(final, source.ErrPermanentRefusal):
		// The source refused the report for a durable reason: settled, not
		// an ambiguous transient the next retry might clear.
		c.diagnostics.Diagnostic(c.connectorName, connector.SignalReport, reasonReportPermanentRefusal)
	default:
		c.diagnostics.Diagnostic(c.connectorName, connector.SignalReport, reasonReportRetryable)
	}
}

// ReportClose settles an evidence-grounded already-done conclusion
// (source.ResultAlreadyDone, #720) through Dispatch's close-gated task
// report. It never treats an accepted HTTP response as proof of closure:
// the returned CloseResolution is Dispatch's authoritative answer, and a
// report that records no resolution is an error.
func (c *HTTPClient) ReportClose(ctx context.Context, id string, lifecycle source.Lifecycle) (source.CloseResolution, error) {
	d, err := decodeWorkID(id)
	if err != nil {
		return source.CloseResolution{}, err
	}
	if _, err := c.resolveWorkSource(d); err != nil {
		return source.CloseResolution{}, err
	}
	resolution, final := c.reportClose(ctx, d, lifecycle)
	c.emitReportOutcome(final)
	return resolution, final
}

func (c *HTTPClient) Resolve(ctx context.Context, id string) error {
	d, err := decodeWorkID(id)
	if err != nil {
		return err
	}
	if _, err := c.resolveWorkSource(d); err != nil {
		return err
	}
	if d.Type == "followup-pr" {
		return nil
	}
	return c.SetStatus(ctx, id, "done")
}

// EncodeWorkID creates the opaque source ID carried by a CoderRun.
func EncodeWorkID(task Task) string {
	return encodeWorkID(task, workSource{})
}

// encodeWorkID encodes the opaque source ID of one offered task. The source
// queue lane and agent ride the ID only when the offering connector polls
// fallback queue lanes, so a single-queue connector's IDs stay byte-identical.
func encodeWorkID(task Task, origin workSource) string {
	d := workDescriptor{Type: task.Type, EscalationOutcome: task.escalationOutcomeGranted, InboundEscalationDigest: inboundBriefDigest(task.inboundEscalation)}
	d.QueueLane = origin.queueLane
	d.AgentName = origin.agentName
	if task.Type == "followup-pr" && task.PRFixItem != nil {
		d.Publication = task.publicationGranted
		d.PRFixID = strings.TrimSpace(task.PRFixItem.ID)
		d.Generation = task.PRFixItem.Generation
		d.HandoutToken = task.PRFixItem.HandoutToken
		d.FixType = task.PRFixItem.FixType
		d.OriginalClaimant = originalClaimantEvidence(task)
	}
	if task.Issue != nil {
		if task.Type == "implement" {
			d.IssueID = strings.TrimSpace(task.Issue.ID)
		}
		d.IssueRepo = task.Issue.Repo
		d.IssueNumber = task.Issue.Number
		d.Repo = task.Issue.Repo
		d.Number = task.Issue.Number
	}
	if task.PullRequest != nil {
		d.Repo = task.PullRequest.Repo
		d.Number = task.PullRequest.Number
		// Dispatch can hand out a CI job URL here; only a pull request URL
		// belongs in the report's pullRequestUrl.
		if strings.Contains(task.PullRequest.URL, "/pull") {
			d.PRURL = task.PullRequest.URL
		}
	}
	payload, _ := json.Marshal(d)
	return base64.RawURLEncoding.EncodeToString(payload)
}

type issueState struct {
	IssueID string `json:"issueId"`
}

// resolveIssue resolves the issue identity of one implement work item. The
// descriptor's source queue lane and agent are validated first, so a work item
// another lane or another agent offered is never looked up here.
func (c *HTTPClient) resolveIssue(ctx context.Context, id string) (workDescriptor, error) {
	d, err := decodeWorkID(id)
	if err != nil {
		return workDescriptor{}, err
	}
	if d.Type == "followup-pr" || d.IssueRepo == "" || d.IssueNumber <= 0 {
		return d, nil
	}
	if _, err := c.resolveWorkSource(d); err != nil {
		return workDescriptor{}, err
	}
	path := "/api/issues/state?repo=" + url.QueryEscape(d.IssueRepo) + "&number=" + strconv.Itoa(d.IssueNumber)
	var state issueState
	if err := c.do(ctx, http.MethodGet, path, nil, &state); err != nil {
		return workDescriptor{}, err
	}
	if strings.TrimSpace(state.IssueID) == "" {
		return workDescriptor{}, errors.New("dispatch client: issue state response has no issue ID")
	}
	d.IssueID = state.IssueID
	return d, nil
}

// WorkIdentity is the dedupe identity of a Dispatch work ID. A queue-backed
// follow-up is one attempt per PR-fix item generation and delivered-brief
// epoch, whatever URL Dispatch attached to the offer; everything else keeps
// its opaque ID. The queue lane and agent annotations never change the
// identity: the same work offered from a different queue lane is the same work.
func WorkIdentity(id string) string {
	d, err := decodeWorkID(id)
	if err != nil {
		return id
	}
	if d.Type == "followup-pr" && d.PRFixID != "" {
		return prFixWorkIdentity(d.Repo, d.Number, d.PRFixID, d.Generation, d.InboundEscalationDigest)
	}
	if d.EscalationOutcome || d.QueueLane != "" || d.AgentName != "" || d.InboundEscalationDigest != "" {
		// The intake grant is per-poll delivery metadata (#930 review): it can
		// change on a Dispatch rollout or rollback while the work item is the
		// same task, so it is normalized out and a reoffer keeps the same dedupe
		// identity and run name. The source queue lane and agent are per-poll
		// annotations as well and are normalized out for the same reason. The
		// brief's digest is kept: it distinguishes transfer epochs, so a
		// re-transfer carrying a changed brief is a different delivery that
		// materializes a fresh run instead of being absorbed by a run retained
		// for the earlier brief (#1169 review).
		d.EscalationOutcome = false
		d.QueueLane = ""
		d.AgentName = ""
		payload, _ := json.Marshal(d)
		return base64.RawURLEncoding.EncodeToString(payload)
	}
	return id
}

// prFixWorkIdentity spells the dedupe identity of one queue-backed attempt
// generation. The retry requeue returns the reissued generation through the
// exact same spelling, so the identity a predecessor records correlates with
// what the runner's dedupe normalizes a fresh offer to. The epoch is the
// delivered brief's digest (#1169 review): the generation fence absorbs a
// reoffer of the same delivery, but a reoffer carrying a changed brief is a
// different delivery that must materialize instead of being absorbed by the
// run retained for the earlier one.
func prFixWorkIdentity(repo string, number int, prFixID string, generation int, epoch string) string {
	identity := fmt.Sprintf("followup-pr/%s#%d/%s@%d", repo, number, prFixID, generation)
	if epoch != "" {
		identity += "#" + epoch
	}
	return identity
}

func decodeWorkID(id string) (workDescriptor, error) {
	payload, err := base64.RawURLEncoding.DecodeString(id)
	if err != nil {
		return workDescriptor{}, fmt.Errorf("%w: %v", ErrUnknownWorkID, err)
	}
	var d workDescriptor
	if err := json.Unmarshal(payload, &d); err != nil || d.Type == "" || d.Repo == "" || d.Number <= 0 {
		return workDescriptor{}, ErrUnknownWorkID
	}
	if d.IssueID != "" && (d.IssueRepo == "" || d.IssueNumber <= 0) {
		return workDescriptor{}, ErrUnknownWorkID
	}
	if (d.PRFixID == "") != (d.Generation == 0) {
		return workDescriptor{}, ErrUnknownWorkID
	}
	if d.InboundEscalationDigest != "" && !validInboundBriefDigest(d.InboundEscalationDigest) {
		return workDescriptor{}, ErrUnknownWorkID
	}
	return d, nil
}

func (c *HTTPClient) do(ctx context.Context, method, requestPath string, body any, response any) error {
	return c.doWithLane(ctx, method, requestPath, body, response, "")
}

// doWithLane performs one exchange, addressing a next-task poll to the given
// queue lane. An empty lane addresses the connector's primary lane, which is
// what every exchange other than discovery uses.
func (c *HTTPClient) doWithLane(ctx context.Context, method, requestPath string, body any, response any, lane string) error {
	relative, err := url.Parse(requestPath)
	if err != nil || relative.IsAbs() {
		return fmt.Errorf("dispatch client: invalid request path")
	}
	requestURL := *c.baseURL
	basePath := requestURL.EscapedPath()
	if basePath == "" {
		basePath = "/"
	}
	rawPath := path.Join(basePath, relative.EscapedPath())
	decodedPath, err := url.PathUnescape(rawPath)
	if err != nil {
		return fmt.Errorf("dispatch client: invalid request path")
	}
	requestURL.Path = decodedPath
	requestURL.RawPath = rawPath
	if requestURL.EscapedPath() == requestURL.Path {
		requestURL.RawPath = ""
	}
	requestURL.RawQuery = relative.RawQuery
	if relative.Path == "/api/agents/"+url.PathEscape(c.agentName)+"/next-task" {
		query := requestURL.Query()
		if lane == "" {
			lane = c.queueLane
		}
		query.Set("lane", lane)
		requestURL.RawQuery = query.Encode()
	}
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, requestURL.String(), reader)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return c.failExchange(err, reasonTransportError)
	}
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		message := strings.TrimSpace(string(data))
		message = strings.ReplaceAll(message, c.token, "[redacted]")
		apiErr := &APIError{StatusCode: resp.StatusCode, Message: message, RetryAfter: parseRetryAfter(resp.Header)}
		reason := httpReason(resp.StatusCode)
		var failure error
		if exchangeReclassified(method, requestPath, apiErr) {
			// The caller reclassifies this exchange into an identity or
			// report outcome and owns its diagnostic; the protocol-error
			// class is deferred to that site so one exchange counts once.
			failure = newExchange(apiErr, reason)
		} else {
			failure = c.failExchange(apiErr, reason)
		}
		if isPermanentRefusal(resp.StatusCode) {
			// 400 and 403 name a refusal whose cause lives in source
			// state, not the transport: a closed target, a validation the
			// same payload trips again, or a worker-bound identity that no
			// longer owns the work. Dispatch codes every transient
			// condition — lease contention, rate limits, upstream
			// unavailability — as 409, 429, or 5xx, so an identical retry
			// can never clear these. The sentinel lets a terminal
			// lifecycle report settle instead of retrying forever. Sites
			// that reclassify a specific 4xx into their own terminal
			// outcome re-wrap the bare APIError, keeping that
			// classification disjoint from this one.
			return fmt.Errorf("%w: %w", source.ErrPermanentRefusal, failure)
		}
		return failure
	}
	if response == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(response); err != nil {
		return c.failExchange(err, reasonMalformedResponse)
	}
	return nil
}

// exchangeReclassified reports whether a failed exchange's diagnostic is
// owned by its caller rather than the choke point in do(), so one exchange
// counts exactly once (§6.2): a superseded PR-fix mark reclassifies into an
// identity outcome (§3.4), a report whose outcome the source rejects
// reclassifies into ErrUnsupportedOutcome, and the hand-out ack endpoint's
// known refusals are moot no-ops that AckHandout settles — counting their
// 4xx classes here would fabricate failures for successful no-ops. The CI
// park family's coded refusals reclassify like the mark family: the caller
// maps them into identity or stale-work outcomes (classifyCIRefusal) and
// owns the diagnostic, and the attempt-requeue family (retry.go) does the
// same through classifyRetryRefusal, whose refusals are 409-coded into the
// retry vocabulary.
func exchangeReclassified(method, requestPath string, apiErr *APIError) bool {
	if method != http.MethodPost {
		return false
	}
	if requestPath == "/api/pr-fix-queue/mark" && apiErr.StatusCode == http.StatusConflict {
		return true
	}
	if requestPath == "/api/pr-fix-queue/ack" && apiErr.StatusCode >= http.StatusBadRequest && apiErr.StatusCode < http.StatusMultipleChoices {
		return true
	}
	switch requestPath {
	case "/api/pr-fix-queue/cipark", "/api/pr-fix-queue/cireserve", "/api/pr-fix-queue/cirepair",
		"/api/pr-fix-queue/attempt-requeue", "/api/issues/requeue":
		return apiErr.StatusCode == http.StatusConflict
	}
	return strings.HasSuffix(requestPath, "/tasks/report") &&
		apiErr.StatusCode == http.StatusBadRequest &&
		isInvalidOutcomeResponse(apiErr.Message)
}

// taskWorkItemFrom encodes the work ID of one offered task together with the
// queue lane and agent the offer came from.
func taskWorkItemFrom(task Task, source workSource) (string, error) {
	if task.Type == "implement" && (task.Issue == nil || task.Issue.Repo == "" || task.Issue.Number <= 0) {
		return "", errors.New("dispatch client: implement task has no valid issue")
	}
	if task.Type == "followup-pr" && (task.PullRequest == nil || task.PullRequest.Repo == "" || task.PullRequest.Number <= 0) {
		return "", errors.New("dispatch client: followup task has no valid pull request")
	}
	if task.Type == "followup-pr" && task.Issue != nil && (task.Issue.Repo == "" || task.Issue.Number <= 0) {
		return "", errors.New("dispatch client: followup task has invalid issue")
	}
	if task.Type == "followup-pr" && task.PRFixItem != nil && (strings.TrimSpace(task.PRFixItem.ID) == "" || task.PRFixItem.Generation < 1) {
		return "", errors.New("dispatch client: followup task has invalid PR-fix item")
	}
	return encodeWorkID(task, source), nil
}

func taskRef(task Task) (string, int, error) {
	if task.Type == "implement" && task.Issue != nil {
		return task.Issue.Repo, task.Issue.Number, nil
	}
	if task.Type == "followup-pr" && task.PullRequest != nil {
		return task.PullRequest.Repo, task.PullRequest.Number, nil
	}
	return "", 0, errors.New("dispatch client: task has no valid reference")
}
