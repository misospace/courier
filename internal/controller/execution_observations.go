package controller

import (
	"context"
	"errors"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/log"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/source"
)

// executionObservationTimeout bounds a single execution-observation report
// attempt. Each attempt carries its own deadline, so a wedged endpoint costs
// at most this much per attempt; the failure cooldown below bounds how often
// the same run pays it.
const executionObservationTimeout = 10 * time.Second

// executionObservationRetryDelay is the cooldown after a transient report
// failure: a failed report costs at most one bounded attempt per run per
// window, so a wedged-but-reachable endpoint cannot occupy a reconcile worker
// more than once per window. A real state change always bypasses it.
const executionObservationRetryDelay = 60 * time.Second

// executionObservationPermanentRejectionDelay is the per-run cooldown after a
// permanent payload rejection (source.ErrPermanentRefusal — a 400/403 the same
// payload trips again). A permanent rejection is not a transient blip: the
// source refuses it identically until the payload or the run's state changes,
// so retrying at the transient rate only spends the source's rate-limit budget.
// This longer cooldown bounds the per-run retry rate; the aggregate source gate
// below bounds the connector-wide rate, and a state change still bypasses both
// so a corrected payload or relevant state change recovers.
const executionObservationPermanentRejectionDelay = 15 * time.Minute

// observationRetryPacing is the minimum interval between observation attempts
// for a source while that source is in a failure posture. It bounds the
// aggregate observation traffic a connector generates: however many retained
// runs retry a failing endpoint, the source sees at most one bounded attempt
// per pacing window, so a permanent rejection across many runs cannot recreate
// the retry storm that trips source rate limits — including right after a
// restart, when every retained run re-publishes. A source that accepts a report
// leaves the failure posture and is no longer paced.
const observationRetryPacing = 15 * time.Second

// observationKey is the process-local identity of a run in the
// execution-observation maps: "<namespace>/<name>".
func observationKey(namespace, name string) string {
	return namespace + "/" + name
}

// observationMarker is a run's last successfully reported observation: the
// attempt's UID plus the state the source accepted. The UID makes a recreated
// run (same namespace/name, new UID) never dedupe against its predecessor, so
// a delete-and-recreate that coalesces before the worker sees the deletion
// still re-reports instead of being suppressed by a stale marker.
type observationMarker struct {
	uid   string
	state source.ExecutionState
}

// observationRetry is a transient-failure cooldown: it names the exact
// attempt (UID plus state) whose report failed and the time the next attempt
// for that pair may start. Suppression applies only to that pair, so a UID or
// state change is new information and is never held back, while a wedged
// endpoint is retried at most once per window for the attempt it is failing.
type observationRetry struct {
	attempt   observationMarker
	notBefore time.Time
}

// observationThrottle is a source's aggregate observation-traffic posture.
// failing reports that the source has rejected a recent report; notBefore is the
// earliest time the next observation attempt for that source may start while it
// is failing. Together they pace a source's aggregate observation traffic so
// many retained runs retrying a failing endpoint cannot exceed one bounded
// attempt per observationRetryPacing window (misospace/courier#1018). The
// posture is cleared as soon as the source accepts a report, so recovery is not
// held back by the pacing it only exists to bound.
//
// rateLimitUntil is the source's authoritative Retry-After deadline: the latest
// retry guidance the source has sent, from the response that carried it. It
// holds every attempt for the source — fresh attempts and cold-start
// re-publications included — until it passes, and a successful report does not
// erase it: a later accepted report does not lift the server's guidance.
//
// probing and probeStartedAt reserve the single in-flight probe for an
// unknown source: after a restart the map is empty, so every retained run's
// first attempt is fresh, and without a reservation they would all reach the
// endpoint before any response returns — the unbounded cold-start burst the
// aggregate gate exists to prevent. The first attempt reserves the slot under
// the mutex before its I/O; concurrent attempts for the source wait out the
// probe instead. The slot resolves within executionObservationTimeout (the
// attempt's own deadline), so a held attempt's wake is bounded. A source that
// accepts a report keeps a known-healthy entry — the slot is not re-probed on
// every later attempt — while an unexpired rate-limit deadline still holds.
// A slot past its own deadline with no outcome is treated as abandoned — the
// probe attempt never returned — and the next attempt reclaims it, so a probe
// that never resolves cannot hold every later attempt forever.
type observationThrottle struct {
	failing        bool
	notBefore      time.Time
	rateLimitUntil time.Time
	probing        bool
	probeStartedAt time.Time
}

// executionObservationState maps a run phase to the execution-observation
// state it represents. Pending, Claimed, and unset phases carry no
// observation: the work has not started executing, and absence is rendered by
// the source as unknown coverage, never as proof of anything.
func executionObservationState(phase courierv1alpha1.Phase) (source.ExecutionState, bool) {
	switch phase {
	case courierv1alpha1.PhaseRunning:
		return source.ExecutionRunning, true
	case courierv1alpha1.PhaseVerifying:
		return source.ExecutionVerifying, true
	case courierv1alpha1.PhaseAwaitingReview:
		return source.ExecutionAwaitingReview, true
	case courierv1alpha1.PhaseDone:
		return source.ExecutionSucceeded, true
	case courierv1alpha1.PhaseFailed:
		return source.ExecutionFailed, true
	case courierv1alpha1.PhaseNeedsHuman:
		return source.ExecutionBlocked, true
	case courierv1alpha1.PhaseBlockedExternal:
		return source.ExecutionBlockedExternal, true
	case courierv1alpha1.PhaseHandedOff:
		return source.ExecutionHandedOff, true
	default:
		return "", false
	}
}

// publishExecutionObservation reports the run's current execution state to
// its source adapter when the adapter supports execution observations.
//
// Invariants:
//
//   - Execution observations are non-authoritative, best-effort
//     observability. A report failure, rejection, or absence must never gate
//     discovery, claim/admission, launch, status updates, publication,
//     settlement, recovery, capacity release, or retention: this function
//     never returns an error and never blocks a lifecycle outcome. Its only
//     effect on Reconcile is the bounded observation-only wake it reports
//     for quiet-phase runs (capObsWake), which never lengthens an existing
//     wake and never holds retention or settlement.
//   - Telemetry is bounded, not free: a failed report costs at most one
//     bounded attempt per run per cooldown window, each attempt carrying its
//     own executionObservationTimeout deadline, and the per-run window never
//     holds back a state change. Across the connector, a source in a failure
//     posture — or under an unexpired server rate-limit deadline — is paced to
//     at most one bounded attempt per observationRetryPacing window for every
//     attempt, fresh attempts and cold-start re-publications included, so many
//     retained runs retrying a failing endpoint cannot recreate a retry storm
//     and a restart cannot re-fire the whole retained set at once. The per-run
//     cooldown length follows the failure class: a permanent payload rejection
//     waits out executionObservationPermanentRejectionDelay, an authoritative
//     Retry-After hint is honored per run and at the shared source gate, and a
//     transient failure waits out executionObservationRetryDelay. The source
//     ages the last accepted state, so a delayed or skipped report is unknown
//     coverage, never absence of execution.
//   - It infers no model progress beyond the run's own phases.
//   - Observations carry no secrets, prompts, or work output.
//   - Telemetry never claims source ownership: it carries no claim receipts,
//     fence tokens, or lease proof.
//
// Reporting is state-change only, per process: a run reports a state once per
// process lifetime (a recreated run is a new UID and always re-reports), and a
// process restart re-reconciles every run and re-publishes the current
// observation, which converges server-side because reports are idempotent
// current-state upserts. A restart's re-publication is paced by the shared
// source gate once the source has failed, and a source no attempt has probed
// yet admits a single in-flight probe, so the re-publish cannot become a retry
// storm. The run's latest state is delivered on its next wake: a quiet-phase
// reconcile whose observation is still pending schedules one bounded
// observation-only requeue at the earliest delivery time (capObsWake), so a
// suppressed or probe-held report is not stranded behind a lifecycle cadence
// that may be days out — or absent — while retention and settlement keep their
// own schedule.
//
// The return value is the earliest time this run's next observation attempt
// may start, or the zero time when nothing is pending (delivered, deduped,
// degraded, no feed, or no observation state). Callers use it to bound a
// quiet-phase wake; it never gates the reconcile's lifecycle outcome.
func (r *CoderRunReconciler) publishExecutionObservation(ctx context.Context, run *courierv1alpha1.CoderRun) time.Time {
	state, ok := executionObservationState(run.Status.Phase)
	if !ok {
		return time.Time{}
	}
	adapter, item, err := r.adapterAndWorkItem(run)
	if err != nil {
		// Runs without a registered source adapter have no execution feed;
		// absence means unknown coverage, not an error.
		return time.Time{}
	}
	observer, ok := adapter.(source.ExecutionObserver)
	if !ok {
		return time.Time{}
	}

	key := observationKey(run.Namespace, run.Name)
	runUID := string(run.UID)

	now := time.Now()
	r.obsMu.Lock()
	degraded := r.obsDegraded[run.Spec.Source]
	marker, hasMarker := r.obsLast[key]
	// A UID change is a new attempt and never dedupes, even into the same
	// state its predecessor already reported.
	deduped := hasMarker && marker.uid == runUID && marker.state == state
	// The cooldown holds back only a repeat of the exact attempt whose
	// report failed. A UID or state change bypasses the window; a repeat of
	// the same failed pair waits for it.
	retry, hasRetry := r.obsRetry[key]
	// isRetry marks a repeat of the exact (UID, state) pair whose last report
	// failed. A UID or state change is a fresh attempt, never a retry.
	isRetry := hasRetry && retry.attempt.uid == runUID && retry.attempt.state == state
	cooldown := !deduped && isRetry && now.Before(retry.notBefore)
	// Aggregate source gate (#1018): while the source is in a failure posture,
	// or under an unexpired server rate-limit deadline, EVERY attempt for that
	// source is paced to at most one per pacing window — fresh attempts and
	// cold-start re-publications included — so a restart cannot recreate the
	// retry storm and a rate limit is honored across the whole connector, not
	// merely on the run the hint arrived for. A successful report clears the
	// failure posture (but not an unexpired rate-limit deadline), so recovery
	// is never paced. Keyed by the base source, not the compound source:agent
	// adapter lookup key: every adapter under one source reports to the same
	// endpoint, so the posture bounds what the endpoint sees.
	throttle, sourceKnown := r.obsThrottle[run.Spec.Source]
	holdUntil := throttle.rateLimitUntil
	if throttle.failing && throttle.notBefore.After(holdUntil) {
		holdUntil = throttle.notBefore
	}
	suppressed := now.Before(holdUntil)
	proceed := !degraded && !deduped && !cooldown && !suppressed
	// A probe slot past its own deadline with no outcome was abandoned by an
	// attempt that never returned (for example a panic recovered above
	// Reconcile); the next attempt reclaims it instead of being held forever.
	probeStale := throttle.probing && !throttle.probeStartedAt.Add(executionObservationTimeout).After(now)
	// pending is the earliest time this run's next attempt may start; zero
	// means nothing is owed (delivered, deduped, degraded, or no feed).
	pending := time.Time{}
	probe := false
	switch {
	case !proceed:
		if degraded || deduped {
			// A latched-unsupported source is never re-probed in this
			// process, and a deduped state is already delivered: neither
			// owes a wake.
		} else {
			if throttle.probing && !probeStale && throttle.probeStartedAt.Add(executionObservationTimeout).After(pending) {
				pending = throttle.probeStartedAt.Add(executionObservationTimeout)
			}
			if cooldown && retry.notBefore.After(pending) {
				pending = retry.notBefore
			}
			if holdUntil.After(pending) {
				pending = holdUntil
			}
		}
	case throttle.probing && !probeStale:
		// Another attempt is probing this source right now: hold this
		// attempt so concurrent cold-start attempts serialize to one
		// in-flight probe instead of all racing before any response. The
		// probe carries its own deadline, so the hold is bounded.
		proceed = false
		pending = throttle.probeStartedAt.Add(executionObservationTimeout)
	case !sourceKnown || probeStale:
		// Unknown source (a restart emptied the map), or a slot abandoned
		// past its deadline: reserve — or reclaim — the single probe slot
		// under the mutex before any I/O, so the first burst admits one
		// attempt and holds the rest.
		throttle.probing = true
		throttle.probeStartedAt = now
		if r.obsThrottle == nil {
			r.obsThrottle = make(map[string]observationThrottle)
		}
		r.obsThrottle[run.Spec.Source] = throttle
		probe = true
	}
	// Reserve this attempt's pacing slot atomically before any I/O, so
	// concurrent attempts for the same source serialize to one per window
	// instead of all racing through when the window elapses. A run held by its
	// per-run cooldown or a dedupe does not burn a window another run's retry
	// could have used.
	if proceed && throttle.failing {
		throttle.notBefore = now.Add(observationRetryPacing)
		if r.obsThrottle == nil {
			r.obsThrottle = make(map[string]observationThrottle)
		}
		r.obsThrottle[run.Spec.Source] = throttle
	}
	r.obsMu.Unlock()
	if !proceed {
		return pending
	}

	workIdentity := item.ID
	if ident, ok := adapter.(source.WorkIdentifier); ok {
		workIdentity = ident.WorkIdentity(item.ID)
	}
	observation := source.ExecutionObservation{
		RunUID:       runUID,
		RunNamespace: run.Namespace,
		RunName:      run.Name,
		WorkItemID:   item.ID,
		WorkIdentity: workIdentity,
		Mode:         string(run.Spec.Mode),
		Source:       run.Spec.Source,
		State:        state,
		ObservedAt:   time.Now().UTC(),
		PR:           run.Status.PR,
	}

	callCtx, cancel := context.WithTimeout(ctx, executionObservationTimeout)
	defer cancel()
	err = observer.ReportExecution(callCtx, observation)
	if err == nil {
		r.obsMu.Lock()
		if r.obsLast == nil {
			r.obsLast = make(map[string]observationMarker)
		}
		r.obsLast[key] = observationMarker{uid: runUID, state: state}
		delete(r.obsRetry, key)
		// The source accepted a report: clear its failure posture so later
		// attempts are no longer paced by the aggregate gate, and release
		// the probe slot this attempt may have reserved. The entry is kept
		// as a known-healthy marker, so later attempts do not re-probe an
		// endpoint that just accepted one. An unexpired server rate-limit
		// deadline survives the clear — a later accepted report does not
		// lift the source's retry guidance.
		if throttle, ok := r.obsThrottle[run.Spec.Source]; ok {
			throttle.failing = false
			throttle.notBefore = time.Time{}
			throttle.probing = false
			throttle.probeStartedAt = time.Time{}
			r.obsThrottle[run.Spec.Source] = throttle
		}
		r.obsMu.Unlock()
		return time.Time{}
	}
	if errors.Is(err, source.ErrUnsupportedExecutionObservations) {
		r.obsMu.Lock()
		alreadyDegraded := r.obsDegraded[run.Spec.Source]
		if !alreadyDegraded {
			if r.obsDegraded == nil {
				r.obsDegraded = make(map[string]bool)
			}
			r.obsDegraded[run.Spec.Source] = true
		}
		if probe {
			// Release the probe slot this attempt reserved: the source
			// is degraded for the process, so it will never be probed
			// again, and a held slot would strand later attempts.
			if throttle, ok := r.obsThrottle[run.Spec.Source]; ok {
				throttle.probing = false
				throttle.probeStartedAt = time.Time{}
				r.obsThrottle[run.Spec.Source] = throttle
			}
		}
		r.obsMu.Unlock()
		if !alreadyDegraded {
			// Latched for the process; re-probed by the next operator
			// process after a peer upgrade.
			log.FromContext(ctx).V(1).Info("execution observations degraded for source",
				"source", run.Spec.Source,
				"run", key)
		}
		return time.Time{}
	}
	// Classify the failure so the per-run cooldown matches its class: a
	// permanent payload rejection backs off far longer than a transient
	// failure, and an authoritative Retry-After hint is honored as-is. The
	// permanent check comes first — a payload rejection is not a retry-time
	// hint. Which statuses are permanent refusals is the client's
	// classification (400 and 403 are durable; 401 and the 409/429/5xx
	// family stay transient); no failure class is proof the endpoint is
	// unsupported.
	//
	// Deadlines are calculated from response receipt (failedAt), not the
	// pre-request now: the hint describes when the server will accept the next
	// report, measured from the response that carried it.
	failedAt := time.Now()
	backoff := executionObservationRetryDelay
	var rateLimit time.Duration
	if errors.Is(err, source.ErrPermanentRefusal) {
		backoff = executionObservationPermanentRejectionDelay
	} else {
		var retryAfter *source.ObservationRetryAfter
		if errors.As(err, &retryAfter) && retryAfter.RetryAfter > 0 {
			backoff = retryAfter.RetryAfter
			rateLimit = retryAfter.RetryAfter
		}
	}
	r.obsMu.Lock()
	if r.obsRetry == nil {
		r.obsRetry = make(map[string]observationRetry)
	}
	r.obsRetry[key] = observationRetry{
		attempt:   observationMarker{uid: runUID, state: state},
		notBefore: failedAt.Add(backoff),
	}
	// Enter (or keep) the source's failure posture so the aggregate gate paces
	// the next attempts across every retained run, not just this one. A
	// rate-limit hint also sets the shared gate's deadline, so every run's
	// next attempt — fresh or retry — waits out the server's guidance. The
	// probe slot this attempt reserved resolves with its failure.
	if r.obsThrottle == nil {
		r.obsThrottle = make(map[string]observationThrottle)
	}
	posture := r.obsThrottle[run.Spec.Source]
	posture.failing = true
	posture.probing = false
	posture.probeStartedAt = time.Time{}
	if !posture.notBefore.After(failedAt) {
		posture.notBefore = failedAt.Add(observationRetryPacing)
	}
	if rateLimit > 0 {
		if deadline := failedAt.Add(rateLimit); deadline.After(posture.rateLimitUntil) {
			posture.rateLimitUntil = deadline
		}
	}
	r.obsThrottle[run.Spec.Source] = posture
	// The earliest this run may try again is the latest of its own cooldown,
	// the source's pacing window, and any server rate-limit guidance.
	pending = failedAt.Add(backoff)
	if posture.notBefore.After(pending) {
		pending = posture.notBefore
	}
	if posture.rateLimitUntil.After(pending) {
		pending = posture.rateLimitUntil
	}
	r.obsMu.Unlock()
	log.FromContext(ctx).V(1).Info("execution observation report failed; retrying after cooldown",
		"run", key, "state", string(state),
		"cooldown", backoff.String(), "failure", observationFailureClass(err))
	return pending
}

// observationFailureClass renders a bounded, payload-free failure class for
// diagnostics: the class a failure falls into (permanent refusal, retry-after
// guidance, or transient). It never carries the response body or server text.
func observationFailureClass(err error) string {
	switch {
	case errors.Is(err, source.ErrPermanentRefusal):
		return "permanent-refusal"
	default:
		var retryAfter *source.ObservationRetryAfter
		if errors.As(err, &retryAfter) && retryAfter.RetryAfter > 0 {
			return "retry-after"
		}
		return "transient"
	}
}

// forgetExecutionObservation drops a run's execution-observation memory —
// last reported state and failure cooldown — so a recreated run with the same
// namespace/name re-reports its current state without inheriting a stale
// marker or a half-elapsed cooldown. A deleted run must leave no residue in
// process memory.
func (r *CoderRunReconciler) forgetExecutionObservation(name types.NamespacedName) {
	key := observationKey(name.Namespace, name.Name)
	r.obsMu.Lock()
	delete(r.obsLast, key)
	delete(r.obsRetry, key)
	r.obsMu.Unlock()
}
