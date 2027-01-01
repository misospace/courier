package harness

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	courier "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/forge"
	couriergit "github.com/misospace/courier/internal/git"
)

// Control-side broker API paths. They mirror internal/broker's routes; the
// client is transport only — every semantic check happens broker-side against
// the persisted policy, and control supplies OIDs it derived itself. The
// status path is served by the broker's separate trusted listener.
const (
	brokerPathSnapshot            = "/v1/git/snapshot"
	brokerPathStagedSnapshot      = "/v1/git/staged-snapshot"
	brokerPathImport              = "/v1/bundles/import"
	brokerPathImportLease         = "/v1/bundles/lease-import"
	brokerPathStage               = "/v1/bundles/stage"
	brokerPathDeleteStaged        = "/v1/bundles/staged"
	brokerPathPublish             = "/v1/publication"
	brokerPathPublishLease        = "/v1/publication/lease"
	brokerPathPullRequest         = "/v1/pull-requests"
	brokerPathPullRequestCmt      = "/v1/pull-requests/comment"
	brokerPathPullRequestComments = "/v1/pull-requests/comments"
	brokerPathStatus              = "/trusted/v1/status"
	brokerPathControlRequest      = "/trusted/v1/control-request"
)

// Broker API header names.
const (
	headerSnapshotTip      = "X-Courier-Snapshot-Tip"
	headerSnapshotBaseTip  = "X-Courier-Snapshot-Base-Tip"
	headerSnapshotWorkRef  = "X-Courier-Snapshot-Work-Ref-Exists"
	headerSnapshotAtAnchor = "X-Courier-Snapshot-At-Anchor"
	headerProposedOID      = "X-Courier-Proposed-OID"
	headerExpectedTip      = "X-Courier-Expected-Tip"
	headerCriteriaCoverage = "X-Courier-Criteria-Coverage"
)

// BrokerCallError classifies one broker call failure. Transport-class and
// 5xx/429/408 failures are retryable; other 4xx responses are definite
// denials. A 501 is the one 5xx exception: it states that the operation is not
// supported rather than that it failed, and no retry gives a different answer.
// A local credential-read failure is retryable too — the projected
// token file comes back when kubelet finishes rotating it, and the run never
// needs rebuilding to pick the new bytes up. A 401 is a denial except when
// the projected credential has already been replaced since the refused
// request read it: that is the kubelet swap window, and the retry is safe
// because the next attempt carries the fresh bytes. Response bodies are never
// echoed, and neither is a credential read failure: only a fixed category and
// the status code travel.
type BrokerCallError struct {
	StatusCode int
	Category   string
	Retryable  bool
}

func (e *BrokerCallError) Error() string {
	return "harness: broker " + e.Category
}

func brokerTransportError() *BrokerCallError {
	return &BrokerCallError{Category: "is unreachable", Retryable: true}
}

func brokerStatusError(status int) *BrokerCallError {
	// A 501 describes what the broker can never do, not a failure doing it:
	// classifying it retryable would let an unsupported read loop forever.
	if status == http.StatusNotImplemented {
		return &BrokerCallError{StatusCode: status, Category: "does not support the operation"}
	}
	retryable := status == http.StatusRequestTimeout || status == http.StatusTooManyRequests || status >= 500
	category := "denied the operation"
	if retryable {
		category = "is temporarily unavailable"
	}
	return &BrokerCallError{StatusCode: status, Category: category, Retryable: retryable}
}

func isBrokerRetryable(err error) bool {
	var callErr *BrokerCallError
	return errors.As(err, &callErr) && callErr.Retryable
}

// ErrLeaseMoved reports that the broker refused a leased publication because
// the leased work tip moved: writer contention, not an infrastructure fault,
// and it is never retryable on the same request.
var ErrLeaseMoved = errors.New("harness: broker reports the leased head moved")

// ErrLeaseNotAuthorized reports that the broker refused a leased publication
// because the live pull request the rewrite rides no longer authorizes it. It
// is a NeedsHuman classification, not an infrastructure fault.
var ErrLeaseNotAuthorized = errors.New("harness: broker reports the lease is not authorized")

// BrokerSnapshot is one live world observation plus the bundle that seeds a
// fresh integration tree from it.
type BrokerSnapshot struct {
	Data    []byte
	Tip     string
	BaseTip string
	// WorkRefExists reports whether the pinned work ref currently exists.
	// A false value with an initially-absent policy is what licenses the
	// expected-tip-absent publication of the run's first commit.
	WorkRefExists bool
	// AtAnchor reports whether the observed work tip is the admission
	// anchor. A seeded tip at the anchor is ordinary pre-existing state —
	// never a publication of this run; a tip beyond the anchor may be this
	// run's own unconfirmed publication and is confirmable by the broker.
	AtAnchor bool
}

// BrokerClient reaches the run's broker's typed publication API over TLS
// with the control pod's projected broker-audience token. The token is read
// per request from TokenSource: kubelet rotates the projected file, and a
// client holding the bytes it read at startup would go stale mid-run.
type BrokerClient struct {
	BaseURL     string
	TokenSource BrokerTokenSource
	CA          []byte
	HTTP        *http.Client

	// mu guards owned, the client built once and shared by every request
	// this BrokerClient makes for itself, so repeated calls reuse one idle
	// connection pool.
	mu    sync.Mutex
	owned *http.Client
}

// Idle bounds on the transport a broker client builds for itself. The pool
// lives as long as the client; the bounds keep idle sockets and their
// read-loop goroutines from accumulating between requests.
const (
	brokerMaxIdleConns        = 4
	brokerMaxIdleConnsPerHost = 4
	brokerIdleConnTimeout     = 90 * time.Second
)

func (b *BrokerClient) transport() (*http.Client, error) {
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
		return nil, &BrokerCallError{Category: "CA is unreadable"}
	}
	b.owned = &http.Client{
		Timeout: 5 * time.Minute,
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
func (b *BrokerClient) CloseIdleConnections() {
	b.mu.Lock()
	owned := b.owned
	b.mu.Unlock()
	if owned != nil {
		owned.CloseIdleConnections()
	}
}

func (b *BrokerClient) do(ctx context.Context, method, path string, headers map[string]string, body []byte) (*http.Response, error) {
	token, err := resolveBrokerToken(b.TokenSource)
	if err != nil {
		// No request is issued without a fresh token: the projected file may
		// be mid-rotation, and rotation is a retryable local condition.
		return nil, &BrokerCallError{Category: "token is unavailable", Retryable: true}
	}
	transport, err := b.transport()
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimSuffix(b.BaseURL, "/")+path, strings.NewReader(string(body)))
	if err != nil {
		return nil, &BrokerCallError{Category: "request is malformed"}
	}
	req.Header.Set("Authorization", "Bearer "+string(token))
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	resp, err := transport.Do(req)
	if err != nil {
		return nil, brokerTransportError()
	}
	if !okStatus(resp.StatusCode) {
		resp.Body.Close()
		return nil, b.statusError(resp.StatusCode, token)
	}
	return resp, nil
}

// statusError classifies one refused response. A 401 is a definite denial —
// the same status a misconfigured or cross-run caller earns — except when the
// projected credential has already been replaced since this request read it:
// then kubelet rotated under the request and the apiserver's refusal of the
// old bytes is the swap window, not a denial. The evidence is the request's
// own freshness, re-read per request, never a blanket retry of the status
// code: only bytes the projection has since replaced mark the window, so a
// caller whose credential is genuinely not permitted converges to the loud
// denial on its next attempt, inside the same bounded retry rounds.
func (b *BrokerClient) statusError(status int, sent []byte) error {
	if status == http.StatusUnauthorized && rotatedUnder(b.TokenSource, sent) {
		return &BrokerCallError{StatusCode: status, Category: "refused the rotated-out credential", Retryable: true}
	}
	return brokerStatusError(status)
}

// rotatedUnder reports whether the projected token now holds bytes other than
// the ones a refused request carried. The comparison never travels: only the
// caller's fixed category does.
func rotatedUnder(source BrokerTokenSource, sent []byte) bool {
	fresh, err := resolveBrokerToken(source)
	return err == nil && !bytes.Equal(fresh, sent)
}

// okStatus reports a successful typed-API response. Every typed endpoint
// answers 200 with a body; the trusted status route answers 204 on write.
func okStatus(status int) bool {
	return status == http.StatusOK || status == http.StatusNoContent
}

// Snapshot fetches the broker's live world observation and the seed bundle
// rendered from it: the pinned work tip (or the base tip when the work ref
// is absent), the pinned base tip, and a self-contained bundle of both.
func (b *BrokerClient) Snapshot(ctx context.Context) (BrokerSnapshot, error) {
	resp, err := b.do(ctx, http.MethodGet, brokerPathSnapshot, nil, nil)
	if err != nil {
		return BrokerSnapshot{}, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, MaxArtifactBundleBytes+1<<20))
	if err != nil {
		return BrokerSnapshot{}, &BrokerCallError{Category: "snapshot response is unreadable", Retryable: true}
	}
	if len(data) == 0 || len(data) > MaxArtifactBundleBytes {
		return BrokerSnapshot{}, &BrokerCallError{Category: "snapshot exceeds the bundle bound"}
	}
	tip := resp.Header.Get(headerSnapshotTip)
	baseTip := resp.Header.Get(headerSnapshotBaseTip)
	if !couriergit.ValidOID(tip) || !couriergit.ValidOID(baseTip) {
		return BrokerSnapshot{}, &BrokerCallError{Category: "snapshot observation is malformed"}
	}
	return BrokerSnapshot{
		Data:          data,
		Tip:           tip,
		BaseTip:       baseTip,
		WorkRefExists: resp.Header.Get(headerSnapshotWorkRef) == "true",
		AtAnchor:      resp.Header.Get(headerSnapshotAtAnchor) == "true",
	}, nil
}

// ImportBundle imports a proposed publication into the broker's private
// object store. The broker independently re-observes the world and checks
// the expected tip against its policy anchors before importing.
func (b *BrokerClient) ImportBundle(ctx context.Context, bundle []byte, proposedOID, expectedTip string) error {
	resp, err := b.do(ctx, http.MethodPost, brokerPathImport, map[string]string{
		headerProposedOID: proposedOID,
		headerExpectedTip: expectedTip,
	}, bundle)
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

// ErrNoStagedWork reports that the broker holds no staged-but-unpublished
// work for this run. It is an ordinary absence, not a failure.
var ErrNoStagedWork = errors.New("harness: no staged work")

// StageBundle imports a proposal and stages it durably on the run's staging
// ref on the work repository. The broker re-observes the world and checks
// the expected tip before staging; the work ref never moves.
func (b *BrokerClient) StageBundle(ctx context.Context, bundle []byte, proposedOID, expectedTip string) error {
	resp, err := b.do(ctx, http.MethodPost, brokerPathStage, map[string]string{
		headerProposedOID: proposedOID,
		headerExpectedTip: expectedTip,
	}, bundle)
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

// StagedSnapshot fetches the broker's staged-head observation: the staged
// tip with the live base tip, rendered as a seed-shaped bundle. It returns
// ErrNoStagedWork when the run holds no staged work.
func (b *BrokerClient) StagedSnapshot(ctx context.Context) (BrokerSnapshot, error) {
	resp, err := b.do(ctx, http.MethodGet, brokerPathStagedSnapshot, nil, nil)
	if err != nil {
		var callErr *BrokerCallError
		if errors.As(err, &callErr) && callErr.StatusCode == http.StatusNotFound {
			return BrokerSnapshot{}, ErrNoStagedWork
		}
		return BrokerSnapshot{}, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, MaxArtifactBundleBytes+1<<20))
	if err != nil {
		return BrokerSnapshot{}, &BrokerCallError{Category: "staged snapshot response is unreadable", Retryable: true}
	}
	if len(data) == 0 || len(data) > MaxArtifactBundleBytes {
		return BrokerSnapshot{}, &BrokerCallError{Category: "staged snapshot exceeds the bundle bound"}
	}
	tip := resp.Header.Get(headerSnapshotTip)
	baseTip := resp.Header.Get(headerSnapshotBaseTip)
	if !couriergit.ValidOID(tip) || !couriergit.ValidOID(baseTip) {
		return BrokerSnapshot{}, &BrokerCallError{Category: "staged snapshot observation is malformed"}
	}
	return BrokerSnapshot{
		Data:          data,
		Tip:           tip,
		BaseTip:       baseTip,
		WorkRefExists: resp.Header.Get(headerSnapshotWorkRef) == "true",
		AtAnchor:      resp.Header.Get(headerSnapshotAtAnchor) == "true",
	}, nil
}

// DeleteStagedWork asks the broker to delete the run's staging ref when it
// holds exactly the proposed (published) OID.
func (b *BrokerClient) DeleteStagedWork(ctx context.Context, proposedOID string) error {
	resp, err := b.do(ctx, http.MethodDelete, brokerPathDeleteStaged, map[string]string{
		headerProposedOID: proposedOID,
	}, nil)
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

// ImportLeaseBundle imports a proposed publication that rewrites history. It
// is the leased import route: the bundle may carry no fast-forward from the
// leased tip, because a rebase replays the branch onto its live base. The
// expected tip is the lease the publication will be made under, and the broker
// re-observes the world and checks it against its policy anchors before
// importing.
func (b *BrokerClient) ImportLeaseBundle(ctx context.Context, bundle []byte, proposedOID, expectedTip string) error {
	resp, err := b.do(ctx, http.MethodPost, brokerPathImportLease, map[string]string{
		headerProposedOID: proposedOID,
		headerExpectedTip: expectedTip,
	}, bundle)
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

// PostStatus sends one trusted status patch to the broker's separate status
// listener. The broker validates the patch against the authenticated control
// incarnation and applies it under resourceVersion CAS; its response, never
// the transport outcome, decides whether the write happened.
func (b *BrokerClient) PostStatus(ctx context.Context, patch StatusPatch) error {
	body, err := json.Marshal(patch)
	if err != nil {
		return &BrokerCallError{Category: "status request is malformed"}
	}
	resp, err := b.do(ctx, http.MethodPost, brokerPathStatus, map[string]string{"Content-Type": "application/json"}, body)
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

// ControlRequest reads the operator's control request as the broker serves
// it to this exact control incarnation. A missing record for this incarnation
// — including one addressed to a dead incarnation (broker 404) — is an
// ordinary absence, not a failure.
func (b *BrokerClient) ControlRequest(ctx context.Context) (*courier.ControlRequest, error) {
	resp, err := b.do(ctx, http.MethodGet, brokerPathControlRequest, nil, nil)
	if err != nil {
		var callErr *BrokerCallError
		if errors.As(err, &callErr) && callErr.StatusCode == http.StatusNotFound {
			return nil, nil
		}
		return nil, err
	}
	defer resp.Body.Close()
	var request courier.ControlRequest
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&request); err != nil {
		return nil, &BrokerCallError{Category: "control request response is malformed", Retryable: true}
	}
	if request.ID == "" {
		return nil, &BrokerCallError{Category: "control request response is malformed"}
	}
	return &request, nil
}

// Publication is the broker's confirmed publication result.
type Publication struct {
	OID              string
	AlreadyPublished bool
}

// Publish asks the broker to publish the proposed commit to the pinned work
// ref. The broker preflights, pushes non-force, and confirms by post-push
// observation; its response, never the transport outcome, decides.
func (b *BrokerClient) Publish(ctx context.Context, expectedWorkOID, proposedOID string) (Publication, error) {
	body, err := json.Marshal(struct {
		ExpectedWorkOID string `json:"expectedWorkOID"`
		ProposedOID     string `json:"proposedOID"`
	}{ExpectedWorkOID: expectedWorkOID, ProposedOID: proposedOID})
	if err != nil {
		return Publication{}, &BrokerCallError{Category: "request is malformed"}
	}
	resp, err := b.do(ctx, http.MethodPost, brokerPathPublish, map[string]string{"Content-Type": "application/json"}, body)
	if err != nil {
		return Publication{}, err
	}
	defer resp.Body.Close()
	var result Publication
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&result); err != nil {
		return Publication{}, &BrokerCallError{Category: "publication response is malformed", Retryable: true}
	}
	if result.OID != proposedOID {
		return Publication{}, &BrokerCallError{Category: "publication response does not match the proposal"}
	}
	return result, nil
}

// PullRequest is the broker's confirmed pull-request record. The create
// route re-reads the created pull request from the forge before answering,
// so these fields are the broker's observed identity, not an echo of the
// request. Coverage carries the criterion coverage claimed in the body's
// evidence block, which the broker answered only after verifying it agrees
// with the coverage it derived from the pinned set; it is empty when the
// policy pins none.
type PullRequest struct {
	Number   int
	State    string
	HeadRepo string
	HeadRef  string
	HeadOID  string
	Coverage string
}

// CreatePullRequest asks the broker to open the run's pull request at the
// proposed OID. The route is the only way the control side opens a pull
// request: it enforces the linkage and criterion body contracts and the
// pinned-head duplicate guard before any forge write, refuses a head other
// than the exact live work tip, and confirms the result by re-read; its
// response, never the transport outcome, decides. A create that succeeded
// but whose response never arrived is recovered by the duplicate guard: the
// retry adopts the discovered pull request when its body satisfies the same
// contracts instead of creating a second one.
func (b *BrokerClient) CreatePullRequest(ctx context.Context, oid, title, body string, draft bool) (PullRequest, error) {
	payload, err := json.Marshal(struct {
		OID   string `json:"oid"`
		Title string `json:"title"`
		Body  string `json:"body"`
		Draft bool   `json:"draft"`
	}{OID: oid, Title: title, Body: body, Draft: draft})
	if err != nil {
		return PullRequest{}, &BrokerCallError{Category: "request is malformed"}
	}
	resp, err := b.do(ctx, http.MethodPost, brokerPathPullRequest, map[string]string{"Content-Type": "application/json"}, payload)
	if err != nil {
		return PullRequest{}, err
	}
	defer resp.Body.Close()
	var result PullRequest
	// The re-read record carries the pull request's title and body back in
	// the response — on the adoption path those are the discovered pull
	// request's, not this call's — so the decode bound is a defensive
	// bound on the response, not a restatement of the request bound. A
	// record beyond it decodes as malformed and fails closed.
	if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&result); err != nil {
		return PullRequest{}, &BrokerCallError{Category: "pull request response is malformed", Retryable: true}
	}
	if result.Number <= 0 || result.HeadOID != oid {
		return PullRequest{}, &BrokerCallError{Category: "pull request response does not match the proposal"}
	}
	result.Coverage = resp.Header.Get(headerCriteriaCoverage)
	return result, nil
}

// PublishLease performs one leased publication of a rewritten head. Two
// refusals carry their own verdict instead of a bare denial: a lease that no
// longer holds answers ErrLeaseMoved, and a pull request that no longer
// authorizes the rewrite answers ErrLeaseNotAuthorized. Neither is retryable
// on the same request, and every other refusal stays a definite denial.
func (b *BrokerClient) PublishLease(ctx context.Context, expectedWorkOID, proposedOID string) (Publication, error) {
	body, err := json.Marshal(struct {
		ExpectedWorkOID string `json:"expectedWorkOID"`
		ProposedOID     string `json:"proposedOID"`
	}{ExpectedWorkOID: expectedWorkOID, ProposedOID: proposedOID})
	if err != nil {
		return Publication{}, &BrokerCallError{Category: "request is malformed"}
	}
	resp, err := b.do(ctx, http.MethodPost, brokerPathPublishLease, map[string]string{"Content-Type": "application/json"}, body)
	if err != nil {
		return Publication{}, classifyLeaseRefusal(err)
	}
	defer resp.Body.Close()
	var result Publication
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&result); err != nil {
		return Publication{}, &BrokerCallError{Category: "publication response is malformed", Retryable: true}
	}
	if result.OID != proposedOID {
		return Publication{}, &BrokerCallError{Category: "publication response does not match the proposal"}
	}
	return result, nil
}

// classifyLeaseRefusal maps the broker's two lease-specific refusals onto the
// harness's sentinels. Every other failure passes through unchanged, so the
// ordinary denial and retryability classification is untouched.
func classifyLeaseRefusal(err error) error {
	var callErr *BrokerCallError
	if !errors.As(err, &callErr) {
		return err
	}
	switch callErr.StatusCode {
	case http.StatusConflict:
		return fmt.Errorf("%w: %w", ErrLeaseMoved, err)
	case http.StatusPreconditionFailed:
		return fmt.Errorf("%w: %w", ErrLeaseNotAuthorized, err)
	}
	return err
}

// CommentPullRequest asks the broker to post one comment on the run's pinned
// fix-pr pull request. This is the trusted control path's forge write for the
// follow-up summary: the route authenticates the run's control identity, and
// the broker's policy engine confirms the pinned PR identity and exact live
// head before the forge write and re-verifies after it. The model-facing forge
// surface stays read-only, so the summary travels this route instead. The
// broker's response, never the transport outcome, decides whether the comment
// landed.
func (b *BrokerClient) CommentPullRequest(ctx context.Context, body string) error {
	payload, err := json.Marshal(struct {
		Body string `json:"body"`
	}{Body: body})
	if err != nil {
		return &BrokerCallError{Category: "request is malformed"}
	}
	resp, err := b.do(ctx, http.MethodPost, brokerPathPullRequestCmt, map[string]string{"Content-Type": "application/json"}, payload)
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

// ListPullRequestComments reads the broker's complete comment listing on the
// run's pinned fix-pr pull request. This is the trusted control path's
// marker-dedup read for the follow-up summary: the broker's policy engine
// confirms the pinned PR identity and exact live head under a fresh
// observation before the forge read, so the listing describes the pull request
// the run owns. Control reconciles this round's notice markers against it
// before posting and again after an ambiguous post, never by guessing from the
// transport outcome. The decode bound is the server's response bound.
func (b *BrokerClient) ListPullRequestComments(ctx context.Context) ([]forge.Comment, error) {
	resp, err := b.do(ctx, http.MethodGet, brokerPathPullRequestComments, nil, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var comments []forge.Comment
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&comments); err != nil {
		// A malformed answer is deterministic: retrying cannot repair it.
		return nil, &BrokerCallError{Category: "comment listing response is malformed"}
	}
	return comments, nil
}

// PublicationBlockedError reports a publication the world will not allow: a
// foreign work tip, a changed pinned identity, an unwritable or protected
// destination. It is a NeedsHuman classification, not an infrastructure
// failure, and its reason names identities and categories — never credential
// or provider response data.
//
// Err carries the trusted failure behind the block when there is one — the
// broker's own refusal of the call. It rides the error chain so the
// prerequisite classifier (#737) still sees that the trusted world refused,
// instead of reading a refused snapshot read as an ordinary failure.
type PublicationBlockedError struct {
	Reason string
	Err    error
}

func (e *PublicationBlockedError) Error() string {
	return "harness: publication blocked: " + e.Reason
}

func (e *PublicationBlockedError) Unwrap() error { return e.Err }

// TransientPublicationError reports publication transport-class failure that
// persisted past bounded retries: relaunching the coordinator reconciles
// against the world.
type TransientPublicationError struct {
	Err error
}

func (e *TransientPublicationError) Error() string {
	return "harness: publication unavailable: " + e.Err.Error()
}

func (e *TransientPublicationError) Unwrap() error { return e.Err }

// publishRetryRounds bounds transport-class retries inside one broker call,
// and publishRetryDelay spaces them. They are availability retries, never
// a duration limit on the work.
const publishRetryRounds = 3

// publishRetryDelay is a variable, not a constant, so an in-process test can
// shrink it. Production never reassigns it: the delay is the production
// spacing between transport-class retries.
var publishRetryDelay = 2 * time.Second

// worldReconcileRounds bounds how many times one publication re-observes the
// world and reclassifies before it refuses to guess: a tip that keeps moving
// is foreign, and the run stops rather than racing it.
const worldReconcileRounds = 3
