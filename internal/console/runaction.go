package console

import (
	"context"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/misospace/courier/internal/precondition"
)

// The two guarded actions the console exposes. These name the operator action
// API's verbs and the console's own routes for one named run.
const (
	actionRetry    = "retry"
	actionSoftStop = "soft-stop"
)

// Phases the console gates the affordances on, mirroring the action API's
// authoritative eligibility: a retry addresses a terminal Failed or NeedsHuman
// run; a soft-stop addresses a Running one. A test pins these against the
// CRD's phase constants so the display gate cannot drift from the authority it
// previews. The action API is still the sole authority — the console never
// blocks a submitted action on this local view, it only decides what to offer.
const (
	phaseFailed     = "Failed"
	phaseNeedsHuman = "NeedsHuman"
	phaseRunning    = "Running"
)

// sourceAttemptPostureRequeued mirrors readapi.SourceAttemptPostureRequeued:
// the durable retry record says the run already launched its one replacement,
// so the action API categorically refuses another retry and the console stops
// offering one. A test pins the mirrored word against the read API.
const sourceAttemptPostureRequeued = "retry-requeued"

func actionEligible(action, phase string) bool {
	switch action {
	case actionRetry:
		return phase == phaseFailed || phase == phaseNeedsHuman
	case actionSoftStop:
		return phase == phaseRunning
	}
	return false
}

// retryOffered reports whether the detail page may offer retry: an eligible
// phase and a durable record that has not already launched the run's one
// replacement. The action API stays the sole authority on POST; this gate only
// decides what to offer.
func retryOffered(detail *RunDetailResult) bool {
	return actionEligible(actionRetry, detail.Phase) && detail.SourceAttempt.Posture != sourceAttemptPostureRequeued
}

func actionSuffix(action string) string {
	if action == actionSoftStop {
		return actionSoftStopPathSuffix
	}
	return actionRetryPathSuffix
}

// runActionData is the view for the run-action confirm and result pages. It
// carries the shared layout fields (title, active nav, auth, csrf) plus the
// authoritative run identity and, on a result, the controller-owned state the
// action API reported.
type runActionData struct {
	Title          string
	Active         string
	Version        string
	Authenticated  bool
	CSRF           string
	RefreshSeconds int

	Action  string // "retry" | "soft-stop"
	RunName string

	// Run identity shown to the operator to confirm the target before an
	// action. Populated from a fresh read of the run detail; never from the
	// browser.
	Namespace string
	Phase     string
	Terminal  bool
	Source    string
	Lane      string
	Restarts  int
	PRNumber  *int

	State      string // "disabled" | "confirm" | "result" | "read-error" | "stale"
	StateClass string
	Message    string

	// HasTarget marks that the run was read and its identity fields are
	// populated, so the page shows the target before a confirm or result. It
	// stays false for the not-configured and read-error states, where there
	// is no run to confirm.
	HasTarget bool

	Eligible bool
	// Precondition binds the confirmation form to the target state the
	// operator reviewed; a submit re-verifies it against a fresh read,
	// sends it verbatim, and refuses a form whose target moved on.
	Precondition string
	RequestID    string
	Note         string

	// Authoritative result fields, shown on a result.
	Result              string
	ReasonNote          string
	RetryState          string
	ControlReported     bool
	ControlRequested    bool
	ControlAcknowledged bool
}

// actionsConfigured reports that guarded controls can be offered: the actions
// API is configured and the request is in token mode, the only mode with the
// session-bound CSRF material a state-changing control needs.
func (s *Server) actionsConfigured() bool {
	return s.actions != nil && s.auth.mode == AuthModeToken
}

func (s *Server) newRunActionData(r *http.Request, action, name string) runActionData {
	common := s.pageData(r, actionTitle(action)+" "+name, "runs")
	return runActionData{
		Title:         common.Title,
		Active:        common.Active,
		Version:       common.Version,
		Authenticated: common.Authenticated,
		CSRF:          common.CSRF,
		Action:        action,
		RunName:       name,
	}
}

func actionTitle(action string) string {
	if action == actionSoftStop {
		return "Soft-stop run"
	}
	return "Retry run"
}

// handleRetryConfirm and handleSoftStopConfirm render a guarded confirmation
// step. They show the target's current state and the action's blast radius and
// only present the state-changing form for a phase-local affordance; the action
// API remains the authority that decides eligibility when the form is
// submitted.
func (s *Server) handleRetryConfirm(w http.ResponseWriter, r *http.Request) {
	s.renderActionConfirm(w, r, actionRetry)
}

func (s *Server) handleSoftStopConfirm(w http.ResponseWriter, r *http.Request) {
	s.renderActionConfirm(w, r, actionSoftStop)
}

func (s *Server) renderActionConfirm(w http.ResponseWriter, r *http.Request, action string) {
	name := r.PathValue("name")
	data := s.newRunActionData(r, action, name)
	if !s.actionsConfigured() {
		data.State, data.StateClass, data.Message = "disabled", "state-warn", actionsDisabledMessage(s.actions)
		s.render(w, http.StatusOK, "run-action", data)
		return
	}
	detail, err := s.backend.Run(r.Context(), name)
	if err != nil {
		data.State, data.StateClass, data.Message = "read-error", "state-error", runErrorMessage(err)
		s.render(w, http.StatusOK, "run-action", data)
		return
	}
	fillRunIdentity(&data, detail)
	data.Eligible = actionEligible(action, detail.Phase)
	if !data.Eligible {
		data.State, data.StateClass, data.Message = "disabled", "state-warn", notEligibleMessage(action, detail.Phase)
		s.render(w, http.StatusOK, "run-action", data)
		return
	}
	// A run that already launched its one replacement is categorically
	// refused by the action API, so a confirmation would only promise an
	// answer the API will not give. The POST stays authoritative either way.
	if action == actionRetry && detail.SourceAttempt.Posture == sourceAttemptPostureRequeued {
		data.State, data.StateClass, data.Message = "disabled", "state-warn", retryExhaustedMessage()
		s.render(w, http.StatusOK, "run-action", data)
		return
	}
	requestID, err := mintActionRequestID()
	if err != nil {
		http.Error(w, "could not prepare action", http.StatusInternalServerError)
		return
	}
	data.RequestID = requestID
	precondition, known := s.actionPreconditionToken(r.Context(), action, detail)
	if !known {
		data.State, data.StateClass, data.Message = "stale", "state-warn", capabilitiesUnknownMessage()
		s.render(w, http.StatusOK, "run-action", data)
		return
	}
	data.Precondition = precondition
	data.State = "confirm"
	s.render(w, http.StatusOK, "run-action", data)
	return
}

// handleRetrySubmit and handleSoftStopSubmit record one action through the
// operator actions API and render the authoritative outcome. They authenticate
// the operator and verify the session's CSRF token before any call, take the
// namespace only from a fresh server-side read (never the browser), and never
// block on the local phase gate — the action API answers authoritatively.
func (s *Server) handleRetrySubmit(w http.ResponseWriter, r *http.Request) {
	s.performAction(w, r, actionRetry)
}

func (s *Server) handleSoftStopSubmit(w http.ResponseWriter, r *http.Request) {
	s.performAction(w, r, actionSoftStop)
}

func (s *Server) performAction(w http.ResponseWriter, r *http.Request, action string) {
	name := r.PathValue("name")
	sessionID, _ := s.auth.sessionAndIdentity(r)
	data := s.newRunActionData(r, action, name)
	if !s.actionsConfigured() {
		data.State, data.StateClass, data.Message = "disabled", "state-warn", actionsDisabledMessage(s.actions)
		s.render(w, http.StatusOK, "run-action", data)
		return
	}
	if !csrfVerify(s.auth.key, sessionID, r.PostFormValue("csrf")) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	if err := r.ParseForm(); err != nil {
		http.Error(w, "bad form", http.StatusBadRequest)
		return
	}
	detail, err := s.backend.Run(r.Context(), name)
	if err != nil {
		data.State, data.StateClass, data.Message = "read-error", "state-error", runErrorMessage(err)
		s.render(w, http.StatusOK, "run-action", data)
		return
	}
	fillRunIdentity(&data, detail)
	// The confirmation binds the target the operator reviewed: a form whose
	// run moved on in the interim — a relaunch can keep or restore the phase,
	// which the action API's phase gate alone cannot see — is refused before
	// any call, and a form this console did not render never matches.
	if !actionPreconditionMatches(action, r.PostFormValue("precondition"), r.PostFormValue("requestId"), detail) {
		data.State, data.StateClass, data.Message = "stale", "state-warn", staleConfirmationMessage()
		s.render(w, http.StatusOK, "run-action", data)
		return
	}
	note := strings.TrimSpace(r.PostForm.Get("note"))
	// Refuse an invalid or over-long note locally rather than send a body the
	// action API answers with a 400 it would report as a URL mismatch. The
	// action API requires valid UTF-8 within the rune bound, so match that here.
	if !utf8.ValidString(note) || utf8.RuneCountInString(note) > actionReasonRunes {
		requestID, err := mintActionRequestID()
		if err != nil {
			http.Error(w, "could not prepare action", http.StatusInternalServerError)
			return
		}
		precondition, known := s.actionPreconditionToken(r.Context(), action, detail)
		if !known {
			data.State, data.StateClass, data.Message = "stale", "state-warn", capabilitiesUnknownMessage()
			s.render(w, http.StatusOK, "run-action", data)
			return
		}
		data.RequestID = requestID
		data.Precondition = precondition
		data.Eligible = actionEligible(action, detail.Phase)
		data.State, data.StateClass, data.Message = "confirm", "state-warn", "The note is invalid or too long; keep it within 280 characters."
		data.Note = note
		s.render(w, http.StatusOK, "run-action", data)
		return
	}
	requestID := actionRequestIDOrMint(r)
	if requestID == "" {
		http.Error(w, "could not prepare action", http.StatusInternalServerError)
		return
	}
	body := actionRequestBody{
		Namespace: detail.Namespace,
		RequestID: requestID,
		Reason:    note,
		Actor:     "courier-console",
		// Carry the precondition the operator confirmed — the token the form
		// submitted and this console just verified against a fresh read. It is
		// sent verbatim, never recomputed: a replay whose request id matches the
		// current lineage passes the local check with a stale token, and
		// recomputing here would hand the action API a fresh token that matches
		// its own read, turning the replay into a new write that undoes a
		// withdrawal. The action API answers an idempotent replay from the
		// annotation before it ever reads the precondition, so a matching
		// annotation still converges; a versioned withdrawn one answers
		// already-requested from fallback memory without re-arming.
		Precondition: r.PostFormValue("precondition"),
	}
	outcome := s.actions.post(r.Context(), actionSuffix(action), name, body)
	data.State = "result"
	applyActionOutcome(&data, action, outcome)
	s.render(w, http.StatusOK, "run-action", data)
}

// actionRequestIDOrMint returns the submitted request id when it is one the
// console minted, so a double-submit replays it idempotently, and a fresh one
// otherwise, so a hostile or missing value never reaches the action API.
func actionRequestIDOrMint(r *http.Request) string {
	if id := r.PostFormValue("requestId"); validActionRequestID(id) {
		return id
	}
	id, err := mintActionRequestID()
	if err != nil {
		return ""
	}
	return id
}

// actionPreconditionToken binds one confirmation to the target state the
// operator reviewed: a digest of the run's stable identity — phase, restart
// count, head, and phase-entry stamp — as the confirmation's read reported
// them.
//
// The versioned lineage token needs two capability answers, and it is minted
// only with both. The read model's lineage block names the request the
// confirmation was prepared against. The actions API's capabilities report says
// it understands the versioned token at all: the read API and the actions API
// are separate services, so either can lag the other, and an actions API that
// predates the versioned token refuses it as a precondition mismatch no reload
// recovers. With both answers the token is the versioned lineage token, which
// also names that request, so a delayed duplicate of a superseded request
// cannot satisfy a newer one; with a definitive answer that the actions API
// reports a lower generation (or no lineage block at all), the token is the
// legacy attempt-state digest and the behavior is exactly what it was.
//
// When the read model offers lineage but the capabilities answer is unknown —
// the probe did not reach a definitive server answer — no token is minted:
// issuing a legacy token then would create a confirmation that stays
// submittable after the API recovers, bound only to the attempt state and not
// to the lineage. The caller withholds the form and the operator reloads, so
// the next render retries the probe.
//
// The submit re-verifies the token against its own fresh read, so a target that
// moved in the interim — including a relaunch that keeps or restores the phase,
// which the action API's phase gate alone cannot see — is refused before any
// call, and the verified token rides to the action API, which recomputes the
// same digest over the shared precondition package and refuses a target that
// moved on between this read and its own.
//
// The digest is a change detector, not a credential: those fields are visible
// to the operator anyway, and the action API's own guards (phase, fencing,
// idempotency) still apply to every submit.
func (s *Server) actionPreconditionToken(ctx context.Context, action string, detail *RunDetailResult) (string, bool) {
	lineage, ok := actionLineageFor(action, detail)
	if !ok {
		return precondition.Token(detail.Phase, detail.Restarts, detail.HeadSHA, detail.PhaseEnteredAt), true
	}
	version, known := s.actionsPreconditionVersion(ctx)
	if !known {
		return "", false
	}
	if version >= precondition.PreconditionVersion {
		return precondition.LineageToken(detail.Phase, detail.Restarts, detail.HeadSHA, detail.PhaseEnteredAt, lineage), true
	}
	return precondition.Token(detail.Phase, detail.Restarts, detail.HeadSHA, detail.PhaseEnteredAt), true
}

// actionsPreconditionVersion reports the configured actions API's reported
// precondition generation and whether that answer is known. A nil client
// answers as a known legacy generation; the callers that reach this path
// already require a configured actions client.
func (s *Server) actionsPreconditionVersion(ctx context.Context) (int, bool) {
	if s.actions == nil {
		return 0, true
	}
	return s.actions.preconditionVersion(ctx)
}

// capabilitiesUnknownMessage is the confirm-side refusal for a lineage-bearing
// read whose actions API capabilities could not be confirmed: no form is
// offered, so an unprotected legacy confirmation cannot be minted against an
// API whose versioned support is unproven.
func capabilitiesUnknownMessage() string {
	return "The actions API's capabilities could not be confirmed, so no confirmation is offered yet. Reload the run and try again; a confirmation is minted only once the API's precondition version is known."
}

// actionLineageFor returns the read model's lineage digest for one action and
// whether the read model offered one at all. An absent block, or an empty
// digest for the action, means the read model offers no lineage and the
// legacy attempt-state binding applies.
func actionLineageFor(action string, detail *RunDetailResult) (string, bool) {
	if detail == nil || detail.ActionLineage == nil {
		return "", false
	}
	var lineage string
	switch action {
	case actionRetry:
		lineage = detail.ActionLineage.Retry
	case actionSoftStop:
		lineage = detail.ActionLineage.SoftStop
	default:
		return "", false
	}
	if lineage == "" {
		return "", false
	}
	return lineage, true
}

func actionLineageByIDFor(action string, detail *RunDetailResult) (string, bool) {
	if detail == nil || detail.ActionLineage == nil {
		return "", false
	}
	var byID string
	switch action {
	case actionRetry:
		byID = detail.ActionLineage.RetryByID
	case actionSoftStop:
		byID = detail.ActionLineage.SoftStopByID
	default:
		return "", false
	}
	if byID == "" {
		return "", false
	}
	return byID, true
}

// actionPreconditionMatches reports whether a submitted confirmation still
// names the target it was prepared against. A missing or malformed value never
// matches: re-minting here would defeat the binding, so the submit refuses and
// the operator reloads.
//
// The check mirrors the action API's own: a versioned token is checked against
// the attempt state bound to the action's current lineage, and a legacy token
// against the attempt state alone. One exception keeps a double-submit of the
// current request working: when the submitted form's console-minted request id
// is the request the run currently carries, the confirmation is still the one
// that request was prepared for, so it reaches the action API and is answered
// idempotently instead of being refused locally as stale. A tampered request
// id never earns that exception.
func actionPreconditionMatches(action, submitted, requestID string, detail *RunDetailResult) bool {
	if submitted == "" {
		return false
	}
	lineage, hasLineage := actionLineageFor(action, detail)
	if hasLineage && precondition.IsLineageToken(submitted) {
		if submitted == precondition.LineageToken(detail.Phase, detail.Restarts, detail.HeadSHA, detail.PhaseEnteredAt, lineage) {
			return true
		}
		if byID, ok := actionLineageByIDFor(action, detail); ok {
			return validActionRequestID(requestID) && byID == precondition.Lineage(action, requestID)
		}
		return validActionRequestID(requestID) && lineage == precondition.Lineage(action, requestID)
	}
	return submitted == precondition.Token(detail.Phase, detail.Restarts, detail.HeadSHA, detail.PhaseEnteredAt)
}

func fillRunIdentity(data *runActionData, detail *RunDetailResult) {
	data.HasTarget = true
	data.Namespace = detail.Namespace
	data.Phase = detail.Phase
	data.Terminal = detail.Terminal
	data.Source = detail.Source
	data.Lane = detail.Lane
	data.Restarts = detail.Restarts
	data.PRNumber = detail.PRNumber
}

// applyActionOutcome maps one round trip to an operator-facing state. The
// wording never claims the retry requeued or the stop happened; only the
// controller decides that. It surfaces the controller-owned record the action
// API reported.
func applyActionOutcome(data *runActionData, action string, outcome actionOutcome) {
	data.Result = outcome.result
	data.Phase = outcome.phase
	if outcome.Retry != nil {
		data.RetryState = outcome.Retry.State
	}
	// ControlReported tracks whether the API answered with an authoritative
	// control record. A nil Control means the record is unknown (an omitted
	// answer on the post-write path, a 503, or transport loss), not proof
	// that no stop was recorded.
	if outcome.Control != nil {
		data.ControlReported = true
		data.ControlRequested = outcome.Control.Requested
		data.ControlAcknowledged = outcome.Control.Acknowledged
	}
	switch outcome.kind {
	case actionRequested:
		data.StateClass, data.Message = "state-ok", requestedMessage(action)
	case actionAlreadyRequested:
		data.StateClass, data.Message = "state-ok", "This request was already recorded. Re-sending the same request does nothing new."
	case actionSuperseding:
		data.StateClass, data.Message = "state-warn", "This replaces an earlier request that had not yet settled."
	case actionRefused:
		data.StateClass, data.ReasonNote = "state-error", refusalReasonNote(outcome.reason)
	case actionUnauthorized:
		data.StateClass, data.Message = "state-error", "The actions API refused this console's credential. Check the console's actions token against the operator action API's token."
	case actionNamespaceDenied:
		data.StateClass, data.Message = "state-error", "This run's namespace is outside the namespaces this operator acts on."
	case actionNotFound:
		data.StateClass, data.Message = "state-error", "No such run in this namespace."
	case actionRateLimited:
		data.StateClass, data.Message = "state-warn", "Nothing was recorded: the actions API is rate limited. Try again shortly."
	case actionUnavailable:
		data.StateClass, data.Message = "state-error", "Nothing was recorded: the actions API could not be reached. Try again."
	case actionAPIMismatch:
		data.StateClass, data.Message = "state-error", "The configured URL did not answer as the operator actions API. Check the console's actions URL."
	default: // actionUncertain
		data.StateClass, data.Message = "state-warn", "The actions API did not return a result. The request may or may not have been recorded. Reload the run to check its state before you try again."
	}
}

func actionsDisabledMessage(actions *httpActionsClient) string {
	if actions == nil {
		return "Guarded run controls are not configured for this console. The operator actions API is not set."
	}
	return "Guarded run controls need token-mode sign-in. This console runs in header mode, which has no session CSRF token."
}

func notEligibleMessage(action, phase string) string {
	if action == actionSoftStop {
		return "A soft-stop addresses a Running run. This run is in phase " + phaseWord(phase) + ", so there is nothing to stop."
	}
	return "A retry addresses a terminal Failed or NeedsHuman run. This run is in phase " + phaseWord(phase) + ", so a retry does not apply."
}

// retryExhaustedMessage explains why a run that already launched its one
// replacement gets no confirmation: the action API would categorically refuse
// the retry, so offering a form would promise an answer it will not give.
func retryExhaustedMessage() string {
	return "This run already launched its one replacement, so the action API refuses another retry. No confirmation is offered."
}

// staleConfirmationMessage is the submit-side refusal for a confirmation whose
// target moved on or that this console did not render.
func staleConfirmationMessage() string {
	return "The run changed since this confirmation was prepared, or the form is not the one this console rendered. Reload the run and prepare a fresh confirmation before acting."
}

func requestedMessage(action string) string {
	if action == actionSoftStop {
		return "Recorded. The operator has been asked to stop this run's coordinator at a safe point. It reports the control record, not a completed stop."
	}
	return "Recorded. The operator has been asked to retry this run. It launches a replacement only if the source's fences allow."
}

// refusalReasonNote maps the action API's bounded refusal reason to a plain
// sentence. The reason vocabulary is closed on the API side; an unrecognized
// value shows the word rather than a guess.
func refusalReasonNote(reason string) string {
	switch reason {
	case "not-retryable-phase":
		return "The actions API refused: this run is not in a retryable terminal phase."
	case "automatic-recovery-channel":
		return "The actions API refused: this run is blocked externally and recovers on its own; an explicit retry does not apply."
	case "already-requeued":
		return "The actions API refused: this run already launched its one replacement. A predecessor cannot launch a second."
	case "not-running-phase":
		return "The actions API refused: this run is not Running, so there is no live coordinator to stop."
	case "stale-target":
		return "The actions API refused: the run changed since this confirmation was prepared, so the request was not recorded. Reload the run and prepare a fresh confirmation."
	case "conflict":
		return "The run changed while the request was being recorded. Try again."
	}
	if reason != "" {
		return "The actions API refused this request (" + reason + ")."
	}
	return "The actions API refused this request."
}

func phaseWord(phase string) string {
	if strings.TrimSpace(phase) == "" {
		return "unknown"
	}
	return phase
}
