package console

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/misospace/courier/internal/precondition"
)

// The operator actions client talks to the operator's semantic-action API
// (#827): POST /v1/runs/{name}/retry and POST /v1/runs/{name}/soft-stop. The
// console is a thin, authenticated frontend for those two operations — it
// records the request through the same operator-owned annotation ingress the
// kubectl path uses and reports the controller-owned state the API returns. It
// reimplements no retry or stop lifecycle and exposes no generic write.
//
// These path and result constants are the wire contract the console and the
// operator action API agree on. The console imports only the standard library,
// so it never links the operatorapi package; a test pins these against that
// package's constants so a rename cannot silently mis-route a console action.
const (
	actionRetryPathPrefix    = "/v1/runs/"
	actionRetryPathSuffix    = "/retry"
	actionSoftStopPathSuffix = "/soft-stop"

	// actionCapabilitiesPath is the action API's capability report route. It
	// mirrors operatorapi.PathCapabilities; the console never links that package
	// in production, so this constant is the wire contract the two agree on, and
	// a test pins it.
	actionCapabilitiesPath = "/v1/capabilities"

	resultRequested        = "requested"
	resultAlreadyRequested = "already-requested"
	resultSuperseding      = "superseding"
	resultRefused          = "refused"

	// maxActionResponse bounds how much of an action response the console
	// decodes. The action API answers with one small object; the cap is a
	// defensive ceiling so a confused or hostile upstream never makes the
	// console buffer an unbounded body.
	maxActionResponse = 64 * 1024

	// actionReasonRunes mirrors the action API's reason bound (maxReasonRunes):
	// the console refuses an over-long note locally rather than send a request
	// the API answers with a 400.
	actionReasonRunes = 280

	defaultActionsTimeout = 10 * time.Second

	// legacyCapabilitiesTTL bounds how long a definitive below-version
	// capabilities answer may be cached. An API that predates lineage
	// support can be upgraded under a running console, so a legacy answer
	// must expire and be re-probed; caching it for the client's lifetime
	// would keep minting attempt-only confirmations after the upgrade.
	legacyCapabilitiesTTL = 30 * time.Second
)

// actionKind is the console's classification of one action round trip. The
// handler maps each kind to one operator-facing state; callers branch on the
// kind, never on prose.
type actionKind int

const (
	actionRequested        actionKind = iota // 202 requested
	actionAlreadyRequested                   // 200 already-requested (idempotent replay)
	actionSuperseding                        // 202 superseding an outstanding request
	actionRefused                            // 409 authoritative refusal (eligibility or race)
	actionUnauthorized                       // 401 the console's actions credential was refused
	actionNamespaceDenied                    // 403 the run's namespace is outside this operator
	actionNotFound                           // 404 no such run
	actionRateLimited                        // 429 shed before any cluster contact; nothing recorded
	actionAPIMismatch                        // unexpected 4xx: URL is not the expected actions API
	actionUnavailable                        // provably not reached, or shed/busy: nothing recorded
	actionUncertain                          // mid-flight failure: may or may not have been recorded
)

// actionOutcome is one decoded action round trip, shaped for the handler. It
// carries the controller-owned state the action API reported — never a claim
// the retry requeued or the stop happened.
type actionOutcome struct {
	kind    actionKind
	result  string // raw result word when the API named one
	phase   string // phase the action API observed
	reason  string // authoritative refusal reason word
	Retry   *retryStateView
	Control *controlStateView
}

type retryStateView struct {
	State  string
	Reason string
}

type controlStateView struct {
	Requested    bool
	Acknowledged bool
}

// actionRequestBody is the JSON body the console sends. It mirrors the action
// API's actionRequest; requestId, namespace, reason, actor, and precondition
// exist there.
type actionRequestBody struct {
	Namespace string `json:"namespace,omitempty"`
	RequestID string `json:"requestId"`
	Reason    string `json:"reason,omitempty"`
	Actor     string `json:"actor,omitempty"`
	// Precondition is the digest the confirmation bound: the attempt state
	// the console verified, and — when the read model offers a request
	// lineage — that lineage too, under the versioned token shape. The action
	// API recomputes it from its own authoritative read and refuses a target
	// that moved on in the interim, closing the race between the console's
	// read and the API's read. The token's own shape names its version, so no
	// separate field carries it.
	Precondition string `json:"precondition,omitempty"`
}

// actionResponse mirrors the action API's ActionResult. Unknown fields are
// ignored so the API can grow a field without breaking the console; a decoded
// field must match the wire name exactly.
type actionResponse struct {
	Action    string `json:"action"`
	Namespace string `json:"namespace"`
	Run       string `json:"run"`
	RequestID string `json:"requestId"`
	Phase     string `json:"phase"`
	Result    string `json:"result"`
	Reason    string `json:"reason,omitempty"`
	Retry     *struct {
		State  string `json:"state"`
		Reason string `json:"reason,omitempty"`
	} `json:"retry,omitempty"`
	Control *struct {
		Requested    bool `json:"requested"`
		Acknowledged bool `json:"acknowledged"`
	} `json:"control,omitempty"`
}

// capabilitiesResponse mirrors the action API's capability report on
// actionCapabilitiesPath. Unknown fields are ignored so the report can grow.
// PreconditionVersion is kept raw so an absent field can be told from an
// explicitly null one: absent decodes as zero — the legacy wire an older peer
// sends — while an explicit null is not a version at all.
type capabilitiesResponse struct {
	PreconditionVersion json.RawMessage `json:"preconditionVersion"`
}

// httpActionsClient posts semantic actions to the operator actions API.
type httpActionsClient struct {
	baseURL string
	token   []byte
	client  *http.Client

	// capMu guards the lazy capabilities probe. capVersion caches the last
	// probed generation; capSettled marks whether that answer is definitive.
	// Only a server answer is definitive: a parseable report, or a 404, 401,
	// or 403 proving the route or credential state. Any transport error —
	// connection refused, DNS failure, timeout, cancellation — and any
	// ambiguous reply (any other status, a lost, malformed, or null body,
	// or an explicitly null version) is not cached:
	// the next call retries, so a recovered or newly deployed API earns its
	// versioned token instead of being permanently pinned to the legacy wire
	// by one bad probe. A definitive answer at or above the versioned
	// generation is cached for the client's lifetime; a definitive
	// below-version answer expires after legacyCapabilitiesTTL, so an API
	// upgraded under this client is re-probed instead of staying pinned to
	// the legacy wire.
	capMu        sync.Mutex
	capVersion   int
	capSettled   bool
	capExpiresAt time.Time
	now          func() time.Time
}

func newHTTPActionsClient(base string, token []byte, timeout time.Duration) (*httpActionsClient, error) {
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(base, "#") {
		return nil, errors.New("console: invalid operator actions API URL")
	}
	if timeout <= 0 {
		timeout = defaultActionsTimeout
	}
	return &httpActionsClient{
		baseURL: strings.TrimRight(base, "/"),
		token:   append([]byte(nil), token...),
		now:     time.Now,
		client: &http.Client{
			Timeout: timeout,
			// The actions API never redirects: a 3xx is a misconfiguration,
			// so none is followed and the actions bearer never rides to a
			// rewriting proxy or hijacked subdomain.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

// post records one action and returns the authoritative outcome. The path is
// composed only from a validated run name and a constant suffix, so a hostile
// name can never steer the request to another path or host.
func (c *httpActionsClient) post(ctx context.Context, suffix, name string, body actionRequestBody) actionOutcome {
	// Defense in depth: compose the path only from a validated run name, so no
	// caller can steer the request to another path or host even if an upstream
	// gate is ever relaxed.
	if !validRunName(name) {
		return actionOutcome{kind: actionNotFound}
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return actionOutcome{kind: actionUncertain}
	}
	requestCtx, cancel := context.WithTimeout(ctx, c.client.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, c.baseURL+actionRetryPathPrefix+name+suffix, bytes.NewReader(payload))
	if err != nil {
		return actionOutcome{kind: actionUncertain}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+string(c.token))
	resp, err := c.client.Do(req)
	if err != nil {
		if provablyUnreached(err) {
			return actionOutcome{kind: actionUnavailable}
		}
		return actionOutcome{kind: actionUncertain}
	}
	defer resp.Body.Close()
	data, readErr := io.ReadAll(io.LimitReader(resp.Body, maxActionResponse))
	// A 2xx means the API recorded the request. When the body carrying the
	// result is lost mid-read, the honest answer is uncertain, not a named
	// outcome: the request may or may not have been recorded, and the run
	// detail is the authority on what stands. Non-2xx replies classify by
	// status alone — their body carries only a bounded reason, and the
	// request was not recorded.
	if readErr != nil && (resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusOK) {
		return actionOutcome{kind: actionUncertain}
	}
	return classifyActionResponse(resp.StatusCode, data)
}

// preconditionVersion reports the precondition wire generation the action API
// declares, and whether that answer is known. It probes the capabilities
// endpoint lazily: a definitive answer — the API responded with a parseable
// report, or with a 404, 401, or 403 — is cached. A definitive answer at or
// above the versioned generation is cached for the client's lifetime; a
// definitive below-version answer expires after legacyCapabilitiesTTL, so an
// API upgraded under this client earns its versioned token instead of
// staying pinned to the legacy wire by the first probe. Any other failure
// is unknown, not legacy: a transport error (connection refused, DNS
// failure, timeout, cancellation) proves only that this probe did not reach
// an answer, and an ambiguous reply (any other status, a lost, malformed,
// or null body, or an explicitly null version) leaves the version unproven.
// Unknown answers are not cached, so the next
// call retries and a recovered API earns its versioned token. The caller
// must not treat unknown as legacy evidence: minting a legacy token while
// the version is unproven would issue an unprotected confirmation that
// stays submittable after the API recovers.
func (c *httpActionsClient) preconditionVersion(ctx context.Context) (int, bool) {
	c.capMu.Lock()
	defer c.capMu.Unlock()
	now := c.now()
	if c.capSettled && (c.capExpiresAt.IsZero() || now.Before(c.capExpiresAt)) {
		return c.capVersion, true
	}
	version, settled := c.probeCapabilities(ctx)
	if settled {
		c.capVersion = version
		c.capSettled = true
		if version >= precondition.PreconditionVersion {
			c.capExpiresAt = time.Time{}
		} else {
			c.capExpiresAt = now.Add(legacyCapabilitiesTTL)
		}
	} else {
		c.capSettled = false
		c.capExpiresAt = time.Time{}
	}
	return version, settled
}

// probeCapabilities GETs the action API's capability report with the same
// bearer token the action routes use and decodes its precondition version. It
// returns the version and whether the answer is definitive. Only a server
// answer is definitive: a 200 with a parseable report naming a version (or
// omitting the field), a 404 (no capabilities route), or a 401/403
// (credential refused). A transport error, any other status, or a lost,
// malformed, or null report — including an explicitly null version — is
// unknown: the caller should retry rather than cache it as evidence of a
// legacy server.
func (c *httpActionsClient) probeCapabilities(ctx context.Context) (int, bool) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+actionCapabilitiesPath, nil)
	if err != nil {
		return 0, false
	}
	req.Header.Set("Authorization", "Bearer "+string(c.token))
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, false
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, maxActionResponse))
		if readErr != nil {
			return 0, false
		}
		var report *capabilitiesResponse
		if err := json.Unmarshal(data, &report); err != nil || report == nil {
			// A null or non-object body is not a report: it is an unknown
			// answer, never evidence of a legacy server.
			return 0, false
		}
		if len(report.PreconditionVersion) == 0 {
			// An absent field is the legacy wire an older peer sends.
			return 0, true
		}
		if string(report.PreconditionVersion) == "null" {
			// An explicitly null version states no generation: unknown.
			return 0, false
		}
		var version int
		if err := json.Unmarshal(report.PreconditionVersion, &version); err != nil {
			return 0, false
		}
		return version, true
	case http.StatusNotFound, http.StatusUnauthorized, http.StatusForbidden:
		return 0, true
	default:
		// Any other status — a redirect, another 2xx, or another 4xx —
		// does not establish the server's capability.
		return 0, false
	}
}

// classifyActionResponse maps an action API reply to an outcome. A 2xx or 409
// decodes the ActionResult to report the controller-owned state; a 409 always
// carries result=refused with a bounded reason. A raw cluster error body never
// reaches the browser: non-ActionResult replies are classified by status alone.
func classifyActionResponse(status int, body []byte) actionOutcome {
	var resp actionResponse
	// The body is decoded best-effort: a 2xx or 409 carries an ActionResult the
	// console reports; a body that does not decode leaves the fields zero,
	// which the switches below still classify honestly by status.
	_ = json.Unmarshal(body, &resp)
	switch {
	case status == http.StatusAccepted, status == http.StatusOK:
		switch resp.Result {
		case resultAlreadyRequested:
			return projectActionOutcome(actionAlreadyRequested, &resp)
		case resultSuperseding:
			return projectActionOutcome(actionSuperseding, &resp)
		case resultRequested:
			return projectActionOutcome(actionRequested, &resp)
		default:
			// A 2xx whose result the console does not recognize is an
			// unexpected answer, not a success it can name.
			return actionOutcome{kind: actionAPIMismatch}
		}
	case status == http.StatusConflict:
		// Every 409 from the action API is an authoritative refusal: an
		// eligibility refusal or a lost optimistic-concurrency race, both
		// result=refused with a bounded reason.
		return projectActionOutcome(actionRefused, &resp)
	case status == http.StatusUnauthorized:
		return actionOutcome{kind: actionUnauthorized}
	case status == http.StatusForbidden:
		return actionOutcome{kind: actionNamespaceDenied}
	case status == http.StatusNotFound:
		return actionOutcome{kind: actionNotFound}
	case status == http.StatusTooManyRequests:
		return actionOutcome{kind: actionRateLimited}
	case status == http.StatusServiceUnavailable:
		// A 503 sheds at the concurrency budget (before any cluster contact)
		// or reports a cluster round-trip deadline. The console cannot tell
		// which, and an idempotent retry of the same request id is safe either
		// way, so it stays honest about the uncertainty.
		return actionOutcome{kind: actionUncertain}
	case status >= 400 && status < 500:
		// A 400/415/413 to the console's own well-formed request means the
		// configured URL is not the operator actions API it expects.
		return actionOutcome{kind: actionAPIMismatch}
	default:
		// 5xx and anything else: the request may or may not have been recorded.
		return actionOutcome{kind: actionUncertain}
	}
}

func projectActionOutcome(kind actionKind, resp *actionResponse) actionOutcome {
	out := actionOutcome{kind: kind, result: resp.Result, phase: resp.Phase, reason: resp.Reason}
	if resp.Retry != nil {
		out.Retry = &retryStateView{State: resp.Retry.State, Reason: resp.Retry.Reason}
	}
	if resp.Control != nil {
		out.Control = &controlStateView{Requested: resp.Control.Requested, Acknowledged: resp.Control.Acknowledged}
	}
	return out
}

// mintActionRequestID mints a fresh, opaque request id. The action API keys
// idempotency on this value, so one rendered confirm form carries one id that
// a double-submit replays (idempotent) while a fresh page render mints a new
// one (a genuine re-request).
func mintActionRequestID() (string, error) {
	nonce := make([]byte, 8)
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	return "console-" + hex.EncodeToString(nonce), nil
}

// validActionRequestID reports whether a request id is one the console minted.
// The console mints the id and embeds it in the form; a tampered value is
// replaced with a fresh one rather than forwarded, so the action API never
// sees an oversized or hostile id from a browser.
func validActionRequestID(id string) bool {
	const prefix = "console-"
	if len(id) != len(prefix)+16 || !strings.HasPrefix(id, prefix) {
		return false
	}
	_, err := hex.DecodeString(id[len(prefix):])
	return err == nil
}
