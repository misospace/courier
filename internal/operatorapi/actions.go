package operatorapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/precondition"
)

// The closed outcome vocabulary every action response reports in `result`. A
// caller branches on these, never on prose. refused carries a bounded reason in
// `reason` and maps to a 4xx status.
const (
	resultRequested        = "requested"
	resultAlreadyRequested = "already-requested"
	resultSuperseding      = "superseding"
	resultRefused          = "refused"
)

// Exported aliases for the closed `result` vocabulary. A frontend that
// branches on the result in another package (the operator console) imports
// none of this package's logic but pins these exact wire words against its own,
// so a rename here cannot silently turn a consumed result into an unknown.
const (
	ResultRequested        = resultRequested
	ResultAlreadyRequested = resultAlreadyRequested
	ResultSuperseding      = resultSuperseding
	ResultRefused          = resultRefused
)

// The action verbs, reported in the response's `action` field and the audit log.
const (
	actionRetry    = "retry"
	actionSoftStop = "soft-stop"
)

// Endpoint-level refusal reasons. The retry reasons reuse the controller's
// closed vocabulary (courierv1alpha1.RetryRefusal*) so an authoritative
// frontend refusal and the durable record a controller later writes can never
// disagree. Soft-stop has no CRD refusal set, so its reason is local, as is
// stale-target, which both actions share: a precondition refusal writes no
// durable record, so no controller record can disagree with it.
const (
	reasonNotRetryablePhase        = courierv1alpha1.RetryRefusalNotRetryablePhase
	reasonAutomaticRecoveryChannel = courierv1alpha1.RetryRefusalAutomaticRecoveryChannel
	reasonAlreadyRequeued          = courierv1alpha1.RetryRefusalAlreadyRequeued
	reasonNotRunningPhase          = "not-running-phase"
	reasonStaleTarget              = "stale-target"
)

// actionRequest is the JSON body of one action POST. RequestID is the opaque,
// bounded value the server writes onto the CoderRun annotation: the same value
// the kubectl path would set, so a repeated RequestID is an idempotent replay
// (the controller keys its durable intent on it). Namespace is optional and
// defaults to the server's default; a namespace outside the owned set is
// refused before any cluster contact. Reason and Actor are untrusted audit
// context: they ride only into the server's audit log, never into the
// annotation, the run, or a response echo.
type actionRequest struct {
	Namespace string `json:"namespace,omitempty"`
	RequestID string `json:"requestId"`
	Reason    string `json:"reason,omitempty"`
	Actor     string `json:"actor,omitempty"`
	// Precondition is the optional attempt-state digest the caller confirmed
	// against (see internal/precondition). When present, the server recomputes
	// it from its authoritative read before writing and refuses a target that
	// moved on in the interim.
	Precondition string `json:"precondition,omitempty"`
}

// ActionResult is one action's response. It reports what the server did with
// the request and the controller-owned record as currently observed — never a
// claim that the retry requeued or the stop completed. The projected records
// omit source receipts (the redaction invariant), carrying only bounded,
// already-public status.
type ActionResult struct {
	Action    string        `json:"action"`
	Namespace string        `json:"namespace"`
	Run       string        `json:"run"`
	RequestID string        `json:"requestId"`
	Phase     string        `json:"phase"`
	Result    string        `json:"result"`
	Reason    string        `json:"reason,omitempty"`
	Retry     *RetryState   `json:"retry,omitempty"`
	Control   *ControlState `json:"control,omitempty"`
}

// RetryState projects status.retryRequest for a response: the durable state and
// its bounded timing/reason. The source attempt identity is deliberately
// omitted — the read model and console never expose it either.
type RetryState struct {
	State       string `json:"state"`
	Reason      string `json:"reason,omitempty"`
	RequestedAt string `json:"requestedAt,omitempty"`
	SettledAt   string `json:"settledAt,omitempty"`
}

// ControlState projects status.controlRequest and its acknowledgement for a
// soft-stop response.
type ControlState struct {
	Requested    bool   `json:"requested"`
	Acknowledged bool   `json:"acknowledged"`
	RequestedAt  string `json:"requestedAt,omitempty"`
}

// handleRetry records an explicit retry request on a terminal Failed/NeedsHuman
// run. It runs the same pipeline for every action: bounding, decode,
// namespace authorization, an authoritative read, cheap eligibility checks, an
// optimistic single-annotation write, and audit. Everything past the annotation —
// validation against the source, the fenced requeue, and the four-state record —
// is the controller's.
func (s *Server) handleRetry(w http.ResponseWriter, r *http.Request) {
	if !s.checkName(w, r) {
		return
	}
	req, ok := s.decode(w, r, actionRetry)
	if !ok {
		return
	}
	namespace, ok := s.authorizeNamespace(w, req.Namespace)
	if !ok {
		return
	}
	release, ok := s.acquire()
	if !ok {
		writeError(w, http.StatusServiceUnavailable, busyMessage)
		return
	}
	defer release()

	ctx, cancel := context.WithTimeout(r.Context(), actionTimeout)
	defer cancel()

	name := r.PathValue("name")
	run, code, msg := s.readRun(ctx, namespace, name)
	if run == nil {
		writeError(w, code, msg)
		return
	}

	// Phase eligibility, decided before any write. A retry of a non-terminal or
	// non-retryable run is refused authoritatively here; the annotation would
	// otherwise ride unconsumed and mislead the operator.
	if refusal, refuse := retryPhaseRefusal(run); refuse {
		s.respond(w, r, actionRetry, namespace, name, req, run, resultRefused, refusal)
		return
	}

	// The durable record decides replay before the annotation: a settled record
	// carrying this exact request ID is the request that already produced it,
	// and the controller no-ops on it, so honor the record and answer
	// idempotently without a rewrite — even when the annotation was removed
	// externally. A settled Requeued record is terminal for the predecessor's
	// whole lifetime: any other value cannot launch a second replacement.
	if rec := run.Status.RetryRequest; rec != nil {
		if rec.ID == req.RequestID && rec.State != courierv1alpha1.RetryRequestStateRequested {
			s.respond(w, r, actionRetry, namespace, name, req, run, resultAlreadyRequested, "")
			return
		}
		if rec.State == courierv1alpha1.RetryRequestStateRequeued {
			s.respond(w, r, actionRetry, namespace, name, req, run, resultRefused, reasonAlreadyRequeued)
			return
		}
	}

	// A pending request that already carries this exact request ID is an
	// idempotent replay: the annotation is set, so nothing is rewritten.
	if run.Annotations[courierv1alpha1.RetryAnnotation] == req.RequestID {
		s.respond(w, r, actionRetry, namespace, name, req, run, resultAlreadyRequested, "")
		return
	}

	// A withdrawn live annotation does not cancel fallback memory naming
	// this ID for a versioned replay: it answers already-requested without
	// re-arming the annotation the withdrawal removed. Legacy wires carry
	// no lineage, so they fall through and re-arm as before.
	if run.Annotations[courierv1alpha1.RetryAnnotation] == "" && precondition.IsLineageToken(req.Precondition) && memoryRequestIdentity(run, actionRetry) == req.RequestID {
		s.respond(w, r, actionRetry, namespace, name, req, run, resultAlreadyRequested, "")
		return
	}

	// A confirmation binds the target its operator reviewed. When the caller
	// carries the precondition it confirmed against, the run's attempt state
	// and — for a versioned lineage token — the request it confirmed must
	// still match at this authoritative read: a target that moved on in the
	// interim — a relaunch that keeps or restores the phase included — is
	// refused before any write, not recorded against a replacement the
	// operator never confirmed. An absent precondition is the legacy wire and
	// is not gated.
	if !preconditionMatches(run, actionRetry, req.Precondition) {
		s.respond(w, r, actionRetry, namespace, name, req, run, resultRefused, reasonStaleTarget)
		return
	}

	// Otherwise record (or replace) the request annotation under optimistic
	// concurrency. A settled Refused/Moot record is superseded by a fresh value
	// (the operator fixed the blocker and asks again); a Requested record of a
	// different value is superseded too — the controller resolves the outstanding
	// request before honoring the new one.
	result := resultRequested
	if rec := run.Status.RetryRequest; rec != nil && rec.ID != req.RequestID {
		result = resultSuperseding
	}
	if err := s.writeActionRequest(ctx, run, actionRetry, req.RequestID); err != nil {
		s.writeWriteError(w, r, actionRetry, namespace, name, req, err)
		return
	}
	s.respond(w, r, actionRetry, namespace, name, req, run, result, "")
}

// handleSoftStop records a cooperative soft-stop request on a Running run. Like
// retry it writes only the annotation; the controller fences it to the live
// coordinator and the harness serves it. It never fabricates progress: the
// response reports the control record the controller writes, not a stop that
// has happened.
func (s *Server) handleSoftStop(w http.ResponseWriter, r *http.Request) {
	if !s.checkName(w, r) {
		return
	}
	req, ok := s.decode(w, r, actionSoftStop)
	if !ok {
		return
	}
	namespace, ok := s.authorizeNamespace(w, req.Namespace)
	if !ok {
		return
	}
	release, ok := s.acquire()
	if !ok {
		writeError(w, http.StatusServiceUnavailable, busyMessage)
		return
	}
	defer release()

	ctx, cancel := context.WithTimeout(r.Context(), actionTimeout)
	defer cancel()

	name := r.PathValue("name")
	run, code, msg := s.readRun(ctx, namespace, name)
	if run == nil {
		writeError(w, code, msg)
		return
	}

	// A soft-stop addresses the running coordinator; there is nothing to stop on
	// any other phase, and an annotation there would never be translated.
	if run.Status.Phase != courierv1alpha1.PhaseRunning {
		s.respond(w, r, actionSoftStop, namespace, name, req, run, resultRefused, reasonNotRunningPhase)
		return
	}

	// The pending request already carries this exact ID: idempotent replay.
	if run.Annotations[courierv1alpha1.SoftStopAnnotation] == req.RequestID {
		s.respond(w, r, actionSoftStop, namespace, name, req, run, resultAlreadyRequested, "")
		return
	}

	// A withdrawn live annotation does not cancel fallback memory naming
	// this ID for a versioned replay: it answers already-requested without
	// re-arming the annotation the withdrawal removed. Legacy wires carry
	// no lineage, so they fall through and re-arm as before.
	if run.Annotations[courierv1alpha1.SoftStopAnnotation] == "" && precondition.IsLineageToken(req.Precondition) && memoryRequestIdentity(run, actionSoftStop) == req.RequestID {
		s.respond(w, r, actionSoftStop, namespace, name, req, run, resultAlreadyRequested, "")
		return
	}

	// The relaunch this guards: a coordinator that relaunched after the
	// confirmation is Running again, so the phase gate above still passes and
	// the write would otherwise stamp the replacement's stop. The precondition
	// the caller confirmed against binds the attempt state it reviewed; a run
	// whose attempt state moved on in the interim is refused before any write.
	// A versioned lineage token also binds the request it confirmed, so a
	// delayed duplicate of a superseded request cannot re-arm the annotation
	// with the older id. An absent precondition is the legacy wire and is not
	// gated.
	if !preconditionMatches(run, actionSoftStop, req.Precondition) {
		s.respond(w, r, actionSoftStop, namespace, name, req, run, resultRefused, reasonStaleTarget)
		return
	}

	// Record (or replace) the request annotation under optimistic concurrency. A
	// changed value replaces the control request; the controller clears the prior
	// request's unacknowledged-observation as it does for a kubectl edit.
	// A carried annotation names a prior request this write supersedes — the
	// replay above answered an equal id, projected or not; a record left
	// behind by a withdrawn annotation counts too.
	result := resultRequested
	if run.Annotations[courierv1alpha1.SoftStopAnnotation] != "" {
		result = resultSuperseding
	} else if rec := run.Status.ControlRequest; rec != nil && rec.ID != req.RequestID {
		result = resultSuperseding
	}
	if err := s.writeActionRequest(ctx, run, actionSoftStop, req.RequestID); err != nil {
		s.writeWriteError(w, r, actionSoftStop, namespace, name, req, err)
		return
	}
	s.respond(w, r, actionSoftStop, namespace, name, req, run, result, "")
}

// checkName validates the {name} path segment as a DNS subdomain before it is
// composed into a lookup. An invalid name is answered 404 without a Get, so a
// hostile segment cannot probe the cluster.
func (s *Server) checkName(w http.ResponseWriter, r *http.Request) bool {
	if len(validation.IsDNS1123Subdomain(r.PathValue("name"))) > 0 {
		writeError(w, http.StatusNotFound, "no such run")
		return false
	}
	return true
}

// decode enforces the media type, body bound, and strict single-object JSON,
// then validates the request fields. The requestId bound is per action, so
// decode takes the action: each action must refuse a value its own controller
// stamp would never record. On any failure it writes the mapped error and
// reports false. Reason and Actor are validated for shape but never echoed.
func (s *Server) decode(w http.ResponseWriter, r *http.Request, action string) (actionRequest, bool) {
	if mediaType(r) != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, contentTypeMessage)
		return actionRequest{}, false
	}
	if r.ContentLength > maxActionBodyBytes {
		writeError(w, http.StatusRequestEntityTooLarge, bodyTooLargeMessage)
		return actionRequest{}, false
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxActionBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	var req actionRequest
	if err := dec.Decode(&req); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, bodyTooLargeMessage)
		} else {
			writeError(w, http.StatusBadRequest, "operator action requires exactly one JSON object with the expected fields")
		}
		return actionRequest{}, false
	}
	// Exactly one JSON object: decoding stops after the first value, and a
	// trailing unmatched closing delimiter would make More() report false, so
	// decode a second value and require io.EOF — any other tail is malformed
	// and must be rejected before any mutation.
	var extra json.RawMessage
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, bodyTooLargeMessage)
		} else {
			writeError(w, http.StatusBadRequest, "operator action requires exactly one JSON object with the expected fields")
		}
		return actionRequest{}, false
	}
	if ok, msg := validActionRequestID(action, req.RequestID); !ok {
		writeError(w, http.StatusBadRequest, msg)
		return actionRequest{}, false
	}
	if !withinBound(req.Reason, maxReasonRunes) || !withinBound(req.Actor, maxActorRunes) || !withinBound(req.Precondition, maxPreconditionRunes) {
		writeError(w, http.StatusBadRequest, "operator action reason, actor, and precondition are optional bounded fields")
		return actionRequest{}, false
	}
	return req, true
}

// authorizeNamespace resolves the request namespace against the default and the
// owned-namespaces boundary. A namespace outside the owned set is refused with
// 403 before any cluster contact, so a cross-namespace action never reads or
// writes another namespace's run. A malformed namespace is a shape refusal
// (400) rather than a cluster error.
func (s *Server) authorizeNamespace(w http.ResponseWriter, requested string) (string, bool) {
	namespace := strings.TrimSpace(requested)
	if namespace == "" {
		namespace = s.defaultNamespace
	}
	if namespace == "" {
		writeError(w, http.StatusBadRequest, "operator action requires a namespace")
		return "", false
	}
	if len(validation.IsDNS1123Label(namespace)) > 0 {
		writeError(w, http.StatusBadRequest, "operator action requires a valid namespace")
		return "", false
	}
	if len(s.ownedNamespaces) > 0 && !containsNamespace(s.ownedNamespaces, namespace) {
		writeError(w, http.StatusForbidden, namespaceMessage)
		return "", false
	}
	return namespace, true
}

// readRun fetches the target authoritatively (through the uncached reader). A
// missing run is 404 with a message naming only the namespace; any other read
// failure is a timeout (503) or an internal failure (500) with a fixed message,
// so arbitrary cluster error text never reaches the caller.
func (s *Server) readRun(ctx context.Context, namespace, name string) (*courierv1alpha1.CoderRun, int, string) {
	var run courierv1alpha1.CoderRun
	if err := s.reader.Get(ctx, ctrlclient.ObjectKey{Namespace: namespace, Name: name}, &run); err != nil {
		switch {
		case k8serrors.IsNotFound(err):
			return nil, http.StatusNotFound, "no such run in namespace " + namespace
		case errors.Is(err, context.DeadlineExceeded):
			return nil, http.StatusServiceUnavailable, timeoutMessage
		default:
			return nil, http.StatusInternalServerError, internalMessage
		}
	}
	return &run, 0, ""
}

// writeActionRequest records an accepted action under optimistic concurrency:
// the merge patch touches only the live action annotation and the matching
// last-accepted annotation, and asserts the resource version this read
// observed, so a concurrent change to the object — status, spec, or another
// annotation — makes the write conflict instead of clobbering it. The caller
// maps the resulting conflict to a 409. The last-accepted annotation is
// written at acceptance time, independently of controller observation, so the
// lineage identity survives a withdrawal of the live annotation that lands
// before any reconcile sees the request. The API still writes no status: the
// controller stays the sole writer of status records.
func (s *Server) writeActionRequest(ctx context.Context, run *courierv1alpha1.CoderRun, action, requestID string) error {
	liveKey, lastKey := courierv1alpha1.RetryAnnotation, courierv1alpha1.LastRetryRequestAnnotation
	if action == actionSoftStop {
		liveKey, lastKey = courierv1alpha1.SoftStopAnnotation, courierv1alpha1.LastControlRequestAnnotation
	}
	sequence := run.ResourceVersion
	base := run.DeepCopy()
	if run.Annotations == nil {
		run.Annotations = map[string]string{}
	}
	run.Annotations[liveKey] = requestID
	run.Annotations[lastKey] = precondition.EncodeAcceptedRequestWithSequence(requestID, time.Now().UTC(), sequence)
	patch := ctrlclient.MergeFromWithOptions(base, ctrlclient.MergeFromWithOptimisticLock{})
	return s.writer.Patch(ctx, run, patch)
}

// writeWriteError maps an annotation-write failure: a conflict is an honest race
// the caller can retry, a deadline is a 503, and anything else is an internal
// failure whose bounded classification stays in the audit log rather than the
// response. The raw API-server error is never echoed: it can carry request
// bodies, URLs, and internal detail.
func (s *Server) writeWriteError(w http.ResponseWriter, r *http.Request, action, namespace, name string, req actionRequest, err error) {
	switch {
	case k8serrors.IsConflict(err):
		// The run changed since the authoritative read. Report the race and let
		// the caller retry; a same-request-ID retry converges because the write
		// is idempotent, and nothing was clobbered.
		s.respond(w, r, action, namespace, name, req, nil, resultRefused, "conflict")
	case errors.Is(err, context.DeadlineExceeded):
		s.audit(action, namespace, name, req, http.StatusServiceUnavailable, timeoutMessage)
		writeError(w, http.StatusServiceUnavailable, timeoutMessage)
	default:
		s.audit(action, namespace, name, req, http.StatusInternalServerError, writeFailureDetail(err))
		writeError(w, http.StatusInternalServerError, internalMessage)
	}
}

// writeFailureDetail classifies an annotation-write failure into a bounded audit
// token. Only the known Kubernetes error kinds are named; anything unrecognized
// collapses to a generic token so no raw error text reaches the log.
func writeFailureDetail(err error) string {
	switch {
	case k8serrors.IsNotFound(err):
		return "write-failed:not-found"
	case k8serrors.IsInvalid(err):
		return "write-failed:invalid"
	case k8serrors.IsBadRequest(err):
		return "write-failed:bad-request"
	case k8serrors.IsUnauthorized(err):
		return "write-failed:unauthorized"
	case k8serrors.IsForbidden(err):
		return "write-failed:forbidden"
	default:
		return "write-failed"
	}
}

// respond writes a successful (or authoritative-refusal) action response and
// records the audit line. run may be nil (a write conflict, where the object is
// no longer the one observed); the response then carries no phase or record.
func (s *Server) respond(w http.ResponseWriter, r *http.Request, action, namespace, name string, req actionRequest, run *courierv1alpha1.CoderRun, result, reason string) {
	code := actionStatusCode(result)
	resp := ActionResult{
		Action:    action,
		Namespace: namespace,
		Run:       name,
		RequestID: req.RequestID,
		Result:    result,
		Reason:    reason,
	}
	if run != nil {
		resp.Phase = string(run.Status.Phase)
		// A projected record belongs to this request or is not reported. The
		// controller stamps records asynchronously, so a superseding call's
		// response can precede the projection of its own record; reporting the
		// predecessor's record (perhaps acknowledged) as this request's state
		// would misattribute it. The record's ID decides: it projects only when
		// it is this request's, and is omitted otherwise.
		switch action {
		case actionRetry:
			if rec := run.Status.RetryRequest; rec == nil || rec.ID == req.RequestID {
				resp.Retry = projectRetry(rec)
			}
		case actionSoftStop:
			if rec := run.Status.ControlRequest; rec == nil || rec.ID == req.RequestID {
				resp.Control = projectControl(run)
			}
		}
	}
	s.audit(action, namespace, name, req, code, auditDetail(result, reason))
	writeJSON(w, code, resp)
}

// actionStatusCode maps a result/reason pair to the HTTP status the response
// carries: a refused request is a client-side refusal (409 for an eligibility or
// race refusal, since the target state, not the request shape, caused it), and
// every accepted or idempotent outcome is a 200/202.
func actionStatusCode(result string) int {
	switch result {
	case resultRefused:
		// Every refusal here is an eligibility or concurrency refusal: the
		// target's state, not the request's shape, caused it, so 409 Conflict
		// is the honest answer (a shape error would be a 400 from decode).
		return http.StatusConflict
	case resultAlreadyRequested:
		return http.StatusOK
	default: // requested, superseding
		return http.StatusAccepted
	}
}

// auditPrincipal identifies the authenticated principal on every audit line.
// The API's only principal is its shared bearer token, so the caller-supplied
// actor is unverified attribution context, not an identity the server proved;
// per-person attribution is a deployment concern (token issuance and rotation).
const auditPrincipal = "operator-api-bearer"

// audit writes one structured line describing the action's outcome. The
// caller-supplied requestId, Actor, and reason are untrusted free text, so
// they ride only through the redactor (which registers the server's own bearer
// token and strips credential shapes): a credential sent as the requestId is
// stripped like any other, while a legitimate ID passes through unchanged and
// keeps correlating. The principal is the authenticated shared bearer, kept
// distinct from the caller-asserted actor. This is the actor/action/request-
// identity audit the contract requires.
func (s *Server) audit(action, namespace, name string, req actionRequest, status int, detail string) {
	s.logger.Info("operator action",
		"action", action,
		"namespace", namespace,
		"run", name,
		"principal", auditPrincipal,
		"requestId", s.redactor.Redact(req.RequestID),
		"actor", s.redactor.Redact(req.Actor),
		"reason", s.redactor.Redact(req.Reason),
		"httpStatus", status,
		"detail", s.redactor.Redact(detail),
	)
}

// projectRetry projects the durable retry record, omitting the source attempt
// identity per the redaction invariant.
func projectRetry(rec *courierv1alpha1.RetryRequest) *RetryState {
	if rec == nil {
		return nil
	}
	out := &RetryState{State: string(rec.State), Reason: rec.Reason}
	if !rec.RequestedAt.IsZero() {
		out.RequestedAt = rec.RequestedAt.UTC().Format(time.RFC3339)
	}
	if rec.SettledAt != nil && !rec.SettledAt.IsZero() {
		out.SettledAt = rec.SettledAt.UTC().Format(time.RFC3339)
	}
	return out
}

// attemptPrecondition is the digest of the run's attempt state as this
// authoritative read sees it. The inputs are the canonical values the read
// model projects for the console: phase and head as strings (the head passes
// the read model's 200-rune bound unchanged for forge-resolved SHAs), the
// restart count as recorded, and the phase-entry stamp as its JSON rendering
// — empty when the run records none or the stamp is zero, matching the
// omitted or null wire field the console digests.
func attemptPrecondition(run *courierv1alpha1.CoderRun) string {
	return precondition.Token(string(run.Status.Phase), run.Status.Restarts, run.Status.HeadSHA, phaseEntryStamp(run))
}

// phaseEntryStamp renders the run's phase-entry stamp in the canonical JSON
// form both digests are computed over — empty when the run records none or
// the stamp is zero, matching the omitted or null wire field the console
// digests.
func phaseEntryStamp(run *courierv1alpha1.CoderRun) string {
	entered := ""
	if t := run.Status.PhaseEnteredAt; t != nil && !t.IsZero() {
		if b, err := t.MarshalJSON(); err == nil {
			entered = strings.Trim(string(b), `"`)
		}
	}
	return entered
}

// actionRequestIdentity names the request the run's action is currently bound
// to: the live annotation value when it carries one, else the memory-only
// identity in memoryRequestIdentity. It is the identity the read model's
// lineage digest is computed over, so both surfaces name "the current
// request" the same way.
func actionRequestIdentity(run *courierv1alpha1.CoderRun, action string) string {
	if run == nil {
		return ""
	}
	switch action {
	case actionRetry:
		if id := run.Annotations[courierv1alpha1.RetryAnnotation]; id != "" {
			return id
		}
	case actionSoftStop:
		if id := run.Annotations[courierv1alpha1.SoftStopAnnotation]; id != "" {
			return id
		}
	}
	return memoryRequestIdentity(run, action)
}

// memoryRequestIdentity names the request from fallback memory alone: whichever
// of the last request ID this API accepted (recorded at acceptance time, so it
// survives a withdrawal that lands before the controller observes the request)
// and the controller-retained last-observed ID is newer, by write sequence
// when both carry one and by stamp otherwise, else the durable record's ID.
// A fixed precedence between the two memories would misorder interleaved API
// and kubectl writes: an acceptance after the controller observed a kubectl
// value must win, and so must an observation after an acceptance. The
// retained IDs outrank the record: a record is never cleared and may name an
// older request when a newer one was accepted but not yet recorded.
func memoryRequestIdentity(run *courierv1alpha1.CoderRun, action string) string {
	switch action {
	case actionRetry:
		accepted, acceptedAt, acceptedStamped, acceptedSeq, _ := precondition.DecodeAcceptedRequestSequence(run.Annotations[courierv1alpha1.LastRetryRequestAnnotation])
		retainedAt, retainedStamped := precondition.DecodeStamp(run.Status.LastRetryRequestAt)
		if id := precondition.NewerRequestIDSequenced(accepted, run.Status.LastRetryRequestID, acceptedSeq, run.Status.LastRetryRequestSequence, acceptedAt, retainedAt, acceptedStamped, retainedStamped); id != "" {
			return id
		}
		if rec := run.Status.RetryRequest; rec != nil {
			return rec.ID
		}
	case actionSoftStop:
		accepted, acceptedAt, acceptedStamped, acceptedSeq, _ := precondition.DecodeAcceptedRequestSequence(run.Annotations[courierv1alpha1.LastControlRequestAnnotation])
		retainedAt, retainedStamped := precondition.DecodeStamp(run.Status.LastControlRequestAt)
		if id := precondition.NewerRequestIDSequenced(accepted, run.Status.LastControlRequestID, acceptedSeq, run.Status.LastControlRequestSequence, acceptedAt, retainedAt, acceptedStamped, retainedStamped); id != "" {
			return id
		}
		if rec := run.Status.ControlRequest; rec != nil {
			return rec.ID
		}
	}
	return ""
}

// actionRequestIdentityWithGeneration resolves the current request ID and
// the generation binding the lineage to its occurrence: the higher write
// sequence among the last-accepted and retained memories, when either names
// the resolved ID. A later observation of a different ID advances the
// generation, so restoring an earlier ID does not resurrect its original
// lineage. The read model computes the same pair.
func actionRequestIdentityWithGeneration(run *courierv1alpha1.CoderRun, action string) (string, string) {
	id := actionRequestIdentity(run, action)
	if run == nil {
		return "", ""
	}
	switch action {
	case actionRetry:
		acceptedID, _, _, acceptedSeq, _ := precondition.DecodeAcceptedRequestSequence(run.Annotations[courierv1alpha1.LastRetryRequestAnnotation])
		return id, precondition.OccurrenceGeneration(acceptedID, acceptedSeq, run.Status.LastRetryRequestID, run.Status.LastRetryRequestSequence, id)
	case actionSoftStop:
		acceptedID, _, _, acceptedSeq, _ := precondition.DecodeAcceptedRequestSequence(run.Annotations[courierv1alpha1.LastControlRequestAnnotation])
		return id, precondition.OccurrenceGeneration(acceptedID, acceptedSeq, run.Status.LastControlRequestID, run.Status.LastControlRequestSequence, id)
	}
	return id, ""
}

// actionLineage is the opaque lineage digest of the action's current request.
// Only the digest leaves this function: the raw request ID never does.
func actionLineage(run *courierv1alpha1.CoderRun, action string) string {
	id, generation := actionRequestIdentityWithGeneration(run, action)
	return precondition.LineageWithGeneration(action, id, generation)
}

// lineagePrecondition is the versioned precondition digest of the run's
// attempt state bound to the action's current request lineage.
func lineagePrecondition(run *courierv1alpha1.CoderRun, action string) string {
	return precondition.LineageToken(
		string(run.Status.Phase),
		run.Status.Restarts,
		run.Status.HeadSHA,
		phaseEntryStamp(run),
		actionLineage(run, action),
	)
}

// preconditionMatches reports whether the caller's precondition still names
// the target it confirmed.
//
// An absent precondition is the legacy wire and is not gated. A versioned
// lineage token must equal the digest of this authoritative read's attempt
// state bound to the action's current request lineage, so a delayed duplicate
// of a superseded request — which the attempt state alone cannot distinguish —
// is refused before it re-arms or clobbers the newer request. A legacy attempt
// token keeps the previous behavior: it must equal the attempt-state digest
// alone.
func preconditionMatches(run *courierv1alpha1.CoderRun, action, token string) bool {
	switch {
	case token == "":
		return true
	case precondition.IsLineageToken(token):
		return token == lineagePrecondition(run, action)
	default:
		return token == attemptPrecondition(run)
	}
}

// projectControl projects the control request and whether it has been
// acknowledged. An acknowledgement without a live request (a settled value
// kept as memory) projects as not requested.
func projectControl(run *courierv1alpha1.CoderRun) *ControlState {
	rec := run.Status.ControlRequest
	if rec == nil {
		return nil
	}
	out := &ControlState{Requested: true, Acknowledged: run.Status.ControlRequestAck != nil && run.Status.ControlRequestAck.ID == rec.ID}
	if !rec.RequestedAt.IsZero() {
		out.RequestedAt = rec.RequestedAt.UTC().Format(time.RFC3339)
	}
	return out
}

// retryPhaseRefusal mirrors the controller's core, source-agnostic phase gate:
// Failed and NeedsHuman are retryable; BlockedExternal belongs to the automatic
// recovery channel; every other phase (including the other terminal and the
// execution phases) is not a retryable terminal failure.
func retryPhaseRefusal(run *courierv1alpha1.CoderRun) (string, bool) {
	switch run.Status.Phase {
	case courierv1alpha1.PhaseFailed, courierv1alpha1.PhaseNeedsHuman:
		return "", false
	case courierv1alpha1.PhaseBlockedExternal:
		return reasonAutomaticRecoveryChannel, true
	default:
		return reasonNotRetryablePhase, true
	}
}

// validActionRequestID reports whether an action's requestId fits the bound its
// controller stamp enforces, so ingress never writes a value the controller
// would silently skip: retry mirrors validRetryRequestID's 128 Unicode code
// points, and soft-stop mirrors the 128-byte length gate syncSoftStop applies
// before stamping. Both require non-empty, valid UTF-8.
func validActionRequestID(action, id string) (bool, string) {
	switch action {
	case actionRetry:
		if id != "" && utf8.ValidString(id) && utf8.RuneCountInString(id) <= maxRetryRequestIDRunes {
			return true, ""
		}
		return false, "operator action requires a non-empty requestId of at most 128 characters"
	default:
		if id != "" && utf8.ValidString(id) && len(id) <= maxSoftStopRequestIDBytes {
			return true, ""
		}
		return false, "operator action requires a non-empty requestId of at most 128 bytes"
	}
}

// withinBound reports whether an optional untrusted field is empty or, when set,
// valid UTF-8 within the rune bound.
func withinBound(s string, max int) bool {
	return s == "" || (utf8.ValidString(s) && utf8.RuneCountInString(s) <= max)
}

func containsNamespace(namespaces []string, want string) bool {
	for _, ns := range namespaces {
		if strings.TrimSpace(ns) == want {
			return true
		}
	}
	return false
}

// mediaType returns the request's lowercased media type without parameters; an
// unparseable header maps to an empty string, which never matches.
func mediaType(r *http.Request) string {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil {
		return ""
	}
	return strings.ToLower(media)
}

func auditDetail(result, reason string) string {
	if reason == "" {
		return result
	}
	return result + ":" + reason
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}
