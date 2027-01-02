package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/broker"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/extcap"
	"github.com/misospace/courier/internal/forge"
	couriergit "github.com/misospace/courier/internal/git"
	courierlog "github.com/misospace/courier/internal/log"
	"github.com/misospace/courier/internal/precondition"
	"github.com/misospace/courier/internal/skills"
	"github.com/misospace/courier/internal/source"
	"github.com/misospace/courier/internal/status"
	"github.com/misospace/courier/internal/topology"
)

// capacityRequeueDelay bounds how long a Pending run can wait behind a full
// lane before checking again.
const (
	capacityRequeueDelay             = 15 * time.Second
	observationRequeueDelay          = 5 * time.Second
	lifecycleReportRequeueDelay      = 30 * time.Second
	provisioningInFlightRequeueDelay = 5 * time.Second

	// defaultProvisioningCollisionGrace is how long a run-owned coordinator
	// pod may stay Terminating while blocking its run's slot before the run
	// escalates to NeedsHuman (#560).
	defaultProvisioningCollisionGrace = 6 * time.Hour

	// noChangeSettleRetryBound bounds the verification-only retry of a declared
	// no-change settlement's forge read: the first incomplete read anchors a
	// wall-clock window, and a window that passes without a completed read parks
	// the run for an operator, because an endpoint that stays unavailable would
	// otherwise pin a non-terminal run — and its source item — indefinitely.
	noChangeSettleRetryBound = 30 * time.Minute
)

// coordinatorContainerName is the coordinator's container name, shared by the
// legacy single-pod topology and the secure topology's control pod.
const coordinatorContainerName = "coordinator"

// lifecycleReportedCondition tracks whether a terminal run's source lifecycle
// report has been published; a False status means a later reconcile retries it.
const (
	lifecycleReportedCondition                              = courierv1alpha1.ConditionLifecycleReported
	provisioningCollisionCondition                          = "ProvisioningCollision"
	provisioningCollisionStuckTerminatingReason             = "StuckTerminatingPod"
	lifecycleReportSupportedCondition                       = "LifecycleReportSupported"
	lifecycleReportPendingReason                            = "Pending"
	lifecycleReportPendingAlreadyAddressedReason            = "PendingAlreadyAddressed"
	lifecycleReportPendingBlockedReportParksPRFixReason     = "PendingBlockedReportParksPRFix"
	lifecycleReportPendingWithErrorReason                   = "PendingWithError"
	lifecycleReportPendingExternalVerificationFailureReason = "PendingExternalVerificationFailure"
	lifecycleReportPendingNoChangeFailureReason             = "PendingNoChangeFailure"
	lifecycleReportUnsupportedOutcomeReason                 = "UnsupportedOutcome"
	lifecycleReportPublishedReason                          = "Published"
	lifecycleReportSupersededReason                         = "Superseded"
	lifecycleReportPermanentRefusalReason                   = "PermanentRefusal"
	lifecycleReportNotRequiredReason                        = "NotRequired"
	lifecycleReportRetryableReason                          = "Retryable"
	lifecycleReportAcceptedSupportReason                    = "Accepted"
	// lifecycleReportNotRequiredMessage is the settled message of a NotRequired
	// report condition: work the run never acquired owes no report (#1169 review).
	lifecycleReportNotRequiredMessage = "the source refused the claim before the run acquired the work; no lifecycle report is owed for an unacquired task"
	retryLifecycleReportAnnotation    = "courier.misospace.dev/retry-lifecycle-report"
	externalVerificationFailureReason = "external verification failed"
	// rebaseAttemptFailedReason is the bounded report reason for a Failed
	// rebase ending (#715): writer contention or a mechanical verdict the
	// source's attempt cap governs. It never names a human decision — a
	// semantic rebase conflict reports through NeedsHuman instead.
	rebaseAttemptFailedReason = "rebase attempt failed; the episode returns to the source under its attempt cap"
)

type terminalLifecycleIntent struct {
	skipPRFixQueueMark bool
	ciFailure          bool
	error              string
	diagnostic         *courierv1alpha1.TerminalDiagnostic
	// conditions are extra status conditions applied in the same status patch
	// as the phase change, so a caller can record the reason for a terminal
	// transition atomically with it (for example a closed-unmerged pull
	// request settling AwaitingReview as NeedsHuman, #277).
	conditions []metav1.Condition
	// alreadyAddressed marks the evidence-verified no-change settlement
	// (#1025): the run settles AwaitingReview and the source receives the
	// already-addressed result with bounded evidence, never a push claim.
	alreadyAddressed bool
	// evidence is the bounded reading that supports an already-addressed
	// settlement. Meaningful only with alreadyAddressed.
	evidence string
	// noChangeSettleHead is the PR head the resolved evidence reading
	// observed at an already-addressed settlement. The transition records it
	// on the run so a delayed report retry re-reads the forge against the
	// certified head, not the claim-time head. Meaningful only with
	// alreadyAddressed.
	noChangeSettleHead string
	// noChangeFailure is the bounded report reason for a declared no-change
	// settlement that ends as an operational failure or no progress (#1225):
	// the standing feedback, the unreadable forge state, or the expired wait —
	// never a human decision. Meaningful only for a Failed ending.
	noChangeFailure string
	// escalation is the escalation record of an escalated ending (#930): the
	// lane's target, the coordinator's bounded brief, the incarnation fence,
	// and the instant the operator recorded it. Meaningful only for an
	// escalated ending; the transition writes it once, beside the terminal
	// phase.
	escalation *courierv1alpha1.Escalation
	// unacquired marks a terminalization of work the source refused before the
	// claim acquired a lease (#1169 review): no execution outcome is reported
	// for the unacquired task, and the lifecycle-report condition settles as
	// NotRequired in the same status patch as the phase change, so the settled
	// state is durable and the report path never re-arms.
	unacquired bool
}

// CoderRunReconciler reconciles a CoderRun object.
type CoderRunReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// APIReader reads the API server directly, bypassing the informer cache.
	// The pod-loss backstop uses it to confirm a missing coordinator really is
	// gone before charging a relaunch: a cache that has not caught up must not
	// be mistaken for infrastructure loss, and infrastructure loss must not be
	// hidden by a cache that never delivers the pod. The lane capacity count —
	// ordinary admission and CI-repair reacquisition alike — reads through it
	// too, so a just-persisted Claimed admission is never missed by a lagging
	// cache (#548). It is required in production — SetupWithManager rejects a
	// nil reader so neither confirmation can fall back to cached state; the
	// reader() fallback serves only direct-construction tests.
	APIReader client.Reader

	// Launch is injected by the coordinator launcher. It is optional while
	// launch support is being assembled; admission still reserves capacity by
	// moving Pending runs to Claimed.
	Launch           LaunchFunc
	GitGuardTeardown func(context.Context, *courierv1alpha1.CoderRun) error

	// Sources resolves the adapter named by CoderRun.Spec.Source. WorkItemID is
	// passed through unchanged for every claim/release/transition call.
	Sources *SourceRegistry

	// PRHeadResolver is required for fix-pr runs. It resolves the PR head —
	// the repository, branch, and commit attached to the existing PR; no
	// branch is synthesized from the PR number.
	PRHeadResolver ExistingPRHeadResolver

	// BranchHeadResolver reads the live commit a work branch points at, for
	// capacity-resume authority checks on resolve-issue and contribute runs,
	// whose branches are derived from the spec rather than a pull request.
	// Optional: without it, those runs keep the branch-only authority check.
	BranchHeadResolver BranchHeadResolver

	// StatusWriter is the status transport used for operator-owned fields.
	// Nil falls back to a JSON merge patch through the reconciler's client.
	StatusWriter status.PatchWriter

	// Observer reads the external pull request and CI state after a successful run.
	Observer WorldObserver

	// PullRequests, when set, gives a settled AwaitingReview run its slow,
	// bounded world observation: an exact read of the recorded pull request
	// through the configured forge capability. A confirmed merge resolves
	// the run to Done and enters the existing resolve-then-reap lifecycle.
	// Nil means post-review merges are never observed, so the run keeps the
	// watch-only behavior of a deployment without a forge read path.
	PullRequests PullRequestReader

	// PRFeedback, when set, reads the authoritative review state of a pull
	// request through the configured forge capability at a declared no-change
	// settlement (#1025): only a positive resolved reading may settle the run
	// as AwaitingReview with the source's already-addressed result. Nil — or
	// any failed or unresolved reading — ends the run as an operational
	// failure returned for repair, never a human park (#1225).
	PRFeedback PRFeedbackResolver

	// ReviewerFollowUp, when set, is the optional forge write seam the
	// declared no-change settlement uses to hand answered reviewer questions
	// back to the reviewer (#1118): one bounded follow-up notice per run,
	// posted through the configured forge comment capability. Nil — or a failed
	// post — ends the answered round as an operational failure like every
	// other unsettled reading (#1225).
	ReviewerFollowUp ReviewerFollowUpPoster

	// ReviewerFollowUpBound is how long a posted reviewer follow-up waits for
	// a reviewer answer before the run ends as an operational failure (#1118,
	// #1225). Zero uses the package default.
	ReviewerFollowUpBound time.Duration

	// WorkItemComments, when set, posts the bounded operator-authored
	// notification to an already-done run's source work item once its
	// evidence-gated close settles. It is a best-effort delivery seam through
	// the operator's explicitly configured forge comment identity (#727): a nil
	// implementation or a failure never alters the run's outcome, but it is
	// recorded as not announced rather than claimed. Nil disables the
	// notification; the close settlement itself is unaffected.
	WorkItemComments WorkItemCommenter

	// WorkItemLinks, when set, renders the forge-web links the announcement
	// carries for the source-pinned verification revision and its grounded
	// criterion paths. It is consulted only while rendering an announcement;
	// nil renders the same facts as plain text, never a half-built link.
	WorkItemLinks WorkItemLinker

	// Evidence reconciles the run's failure-evidence Secrets at the terminal
	// boundary the operator can prove: a world-verified success (AwaitingReview,
	// Done) has its evidence deleted, and a dirty terminal (Failed, NeedsHuman)
	// run gains the informational EvidenceCaptured condition when evidence is
	// present in the world. It never touches the phase and is a no-op when nil;
	// production wires it to the controller-runtime-managed EvidenceIntake.
	Evidence *EvidenceIntake

	// Events optionally emits structured run events as JSON lines for the
	// deployment's log collection stack. Nil disables emission; a failed
	// emission never fails reconciliation.
	Events *courierlog.Emitter

	// DoneRetention is how long a resolved Done run is kept before deletion.
	// Zero uses the package default.
	DoneRetention time.Duration

	// FailedRetention is how long a Failed run is kept before deletion, once
	// its lifecycle report has reached a positive, settled state. Zero uses the
	// package default.
	FailedRetention time.Duration

	// ProvisioningCollisionGrace is how long a run-owned coordinator pod may
	// stay Terminating while blocking this run's slot before the run escalates
	// to NeedsHuman (#560). Zero uses the package default.
	ProvisioningCollisionGrace time.Duration

	// NeedsHumanRetention is how long a NeedsHuman run is kept before deletion,
	// once its lifecycle report has reached a positive, settled state. Zero
	// uses the package default.
	NeedsHumanRetention time.Duration

	// TerminalAuditKeep is the number of most recent terminal runs per
	// repository the reaper always retains, even past their retention window.
	// Zero uses the package default; a negative value disables the floor.
	TerminalAuditKeep int

	// LivenessWindow is how long a Running run may go without a heartbeat before
	// it is considered wedged and reaped. Zero uses the package default.
	LivenessWindow time.Duration

	// MaxRestarts is the crashloop threshold: after this many infra relaunches a
	// run transitions to NeedsHuman. Zero uses the package default.
	MaxRestarts int

	// CapacityCooldownWindow is how long a capacity identity stays paused for
	// new work after a confirmed execution-capacity exhaustion (#327). It is
	// the operator's bounded re-claim control — never a provider-observed
	// reset time, which Courier does not invent — and it never bounds a run
	// already executing. Zero uses the package default.
	CapacityCooldownWindow time.Duration

	// ExternalCapacity gates new admission on observed external provider
	// capacity for the lane's capacity identity (#981). A configured
	// identity admits only while its posture is available; blocked and
	// unknown fail closed, and already-admitted runs are never touched.
	// Nil (the default) admits every identity.
	ExternalCapacity extcap.CapacityPosturer

	// Now is the reconciler's time source, injectable so tests never sleep.
	// Nil falls back to time.Now.
	Now func() time.Time

	// Metrics records terminal-phase observations (run duration, queue wait,
	// totals). Nil falls back to the process-default recorder on the
	// controller-runtime metrics registry.
	Metrics *RunRecorder

	// Secure, when set, routes runs through the isolated control/broker/
	// worker topology instead of the legacy single-pod coordinator. It owns
	// admission policy resolution, preflight, provisioning, and revocation.
	// Nil means the deployment runs legacy mode only, which stays explicitly
	// insecure.
	Secure *SecureControl

	// LegacyGitCredentials, when set, drives steady-state rotation of the
	// GitHub App installation-token credentials Secret for App-mode legacy
	// runs (#871): the settle keeps the Secret of a live App-mode
	// coordinator fresh and requeues at the refresh window. Nil outside
	// App-mode legacy deployments leaves the settle's zero-result return
	// byte-identical.
	LegacyGitCredentials LegacyGitCredentials

	// OwnedNamespaces is the deployment-ownership boundary (#632): the run
	// namespaces this controller instance reconciles. A run outside them
	// belongs to another deployment's controller, and every reconcile is a
	// strict no-op ahead of any read or write. Empty means the
	// backward-compatible single-controller default resolved by owns.
	OwnedNamespaces []string

	// obsMu guards obsLast, obsRetry, obsDegraded, and obsThrottle, the
	// process-local execution-observation memory of publishExecutionObservation
	// (#633, #1018). All maps are lazily initialized: the reconciler is built as
	// a struct literal, so they start nil and are created on first write.
	obsMu       sync.Mutex
	obsLast     map[string]observationMarker
	obsRetry    map[string]observationRetry
	obsDegraded map[string]bool
	obsThrottle map[string]observationThrottle
}

// metrics returns the run recorder to use, defaulting to the process-wide
// recorder on the controller-runtime metrics registry.
func (r *CoderRunReconciler) metrics() *RunRecorder {
	if r.Metrics != nil {
		return r.Metrics
	}
	return processRunRecorder()
}

// owns reports whether this deployment owns the namespace of a run. An
// explicit OwnedNamespaces list is authoritative. Otherwise a secure-mode
// controller owns exactly its configured run namespace: an out-of-scope run
// belongs to another deployment's controller, and finalizing it here would
// finalize work owned by another controller. A legacy controller with no
// configured list owns every namespace, the single-controller default.
func (r *CoderRunReconciler) owns(namespace string) bool {
	if len(r.OwnedNamespaces) > 0 {
		return slices.Contains(r.OwnedNamespaces, namespace)
	}
	if r.Secure != nil && r.Secure.Config.RunNamespace != "" {
		return namespace == r.Secure.Config.RunNamespace
	}
	return true
}

// +kubebuilder:rbac:groups=courier.misospace.dev,resources=coderruns,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=courier.misospace.dev,resources=coderruns/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=courier.misospace.dev,resources=coderruns/finalizers,verbs=update
// +kubebuilder:rbac:groups=courier.misospace.dev,resources=laneprofiles,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=courier.misospace.dev,resources=laneprofiles/status,verbs=get;patch;update
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create;delete

// Reconcile is the CoderRun control loop.
//
// Pending runs are admitted against the lane's current Claimed + Running
// count. Claiming happens before launch so the claim itself reserves capacity;
// a successful coordinator exits to Verifying, which does not reserve capacity;
// a failed launch releases its reservation and leaves the run retryable.
// secureTopologyFinalizer is the CoderRun finalizer for ordered revocation of
// the per-run secure topology.
const secureTopologyFinalizer = topology.FinalizerName

func (r *CoderRunReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	// Deployment ownership boundary (#632): runs outside this controller's
	// owned namespaces belong to another deployment's controller. Finalizing
	// here would race that controller's writes, report to its source, and
	// tear down its topology, so out-of-scope runs are a strict no-op before
	// any read or write.
	if !r.owns(req.Namespace) {
		return ctrl.Result{}, nil
	}

	l := log.FromContext(ctx)

	var run courierv1alpha1.CoderRun
	if err := r.Get(ctx, req.NamespacedName, &run); err != nil {
		if apierrors.IsNotFound(err) {
			r.forgetExecutionObservation(req.NamespacedName)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// A deleting secure run finishes ordered revocation before its finalizer
	// is released; legacy runs have no topology to revoke.
	if !run.DeletionTimestamp.IsZero() && r.Secure != nil &&
		controllerutil.ContainsFinalizer(&run, secureTopologyFinalizer) {
		done, err := r.Secure.Revoke(ctx, &run)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !done {
			return ctrl.Result{RequeueAfter: secureRequeueDelay}, nil
		}
		if err := r.Secure.RemoveFinalizer(ctx, &run); err != nil {
			return ctrl.Result{}, err
		}
	}
	if !run.DeletionTimestamp.IsZero() {
		// A deleting run never reaches reservation reconciliation below,
		// so release its slot here; otherwise a Claimed or Running run
		// deleted after reserving leaks the reservation in the tracker
		// until the process restarts.
		r.releaseSlotReservation(ctx, &run)
		return ctrl.Result{}, nil
	}

	obsWake := r.publishExecutionObservation(ctx, &run)

	// Slot reservations mirror the capacity-consuming phases, reconciled
	// ahead of the phase dispatch so a crash between claim and reserve
	// self-heals on the next pass. The admission gate already deducted
	// unseen reservations, so a run that slips past the gate check still
	// counts against the ceiling once it is Claimed.
	r.reconcileSlotReservation(ctx, &run)

	// Evidence lifecycle runs for every non-deleting run ahead of the phase
	// dispatch, so a terminal run the dispatch leaves untouched still has its
	// evidence reconciled. It is a no-op when the intake is disabled or the
	// phase carries no evidence action; a transient failure requeues.
	if err := r.reconcileEvidence(ctx, &run); err != nil {
		return ctrl.Result{}, err
	}

	// Source-facing park reports the run still owes — the park notice, the
	// fenced outcome, and the fence-less deferral release — are durable retry
	// intent. Neither close may preempt the run's own progression or terminal
	// obligations. Pending closes are both attempted on each reconcile, then
	// share the bounded retry from #557.
	if run.Status.CIParkDeferral != nil {
		switch run.Status.Phase {
		case courierv1alpha1.PhaseVerifying, courierv1alpha1.PhaseClaimed, courierv1alpha1.PhaseRunning:
			if delivered, err := r.deliverCIParkNotice(ctx, &run); !delivered {
				log.FromContext(ctx).V(1).Info("source park notice not delivered", "run", run.Name, "error", err.Error())
			}
		default:
			before := run.DeepCopy()
			run.Status.CIParkDeferral = nil
			if err := r.patchStatus(ctx, before, &run); err != nil {
				return ctrl.Result{}, err
			}
		}
	}
	closeRetry := time.Duration(0)
	closePending := false
	if run.Status.CISettlement != nil {
		if delivered, err := r.deliverCISettlement(ctx, &run); !delivered {
			log.FromContext(ctx).V(1).Info("source repair settlement not delivered", "run", run.Name, "error", err.Error())
			closePending = true
		}
	}
	if run.Status.CIParkRelease != nil {
		if delivered, err := r.deliverCIParkRelease(ctx, &run); !delivered {
			log.FromContext(ctx).V(1).Info("source deferral release not delivered", "run", run.Name, "error", err.Error())
			closePending = true
		}
	}
	if closePending {
		switch run.Status.Phase {
		case courierv1alpha1.PhaseVerifying, courierv1alpha1.PhaseClaimed, courierv1alpha1.PhaseRunning:
		case courierv1alpha1.PhaseAwaitingReview, courierv1alpha1.PhaseHandedOff,
			courierv1alpha1.PhaseNeedsHuman, courierv1alpha1.PhaseFailed, courierv1alpha1.PhaseBlockedExternal:
			closeRetry = ciparkSettlementRetryDelay
		default:
			return capObsWake(ctrl.Result{RequeueAfter: ciparkSettlementRetryDelay}, obsWake), nil
		}
	}

	if capacityParkPending(&run) {
		return r.reconcileCapacityPark(ctx, &run)
	}
	if run.Status.Phase == courierv1alpha1.PhaseRunning {
		return r.observeRunning(ctx, &run)
	}
	if run.Status.Phase == courierv1alpha1.PhaseVerifying {
		return r.observeVerifying(ctx, &run)
	}
	if run.Status.Phase == courierv1alpha1.PhaseClaimed {
		return r.resumeClaimed(ctx, &run)
	}
	if run.Status.Phase == courierv1alpha1.PhaseDone {
		result, err := r.resolveCompleted(ctx, &run)
		return capObsWake(result, obsWake), err
	}
	// Status is initially empty on a newly-created CoderRun. Treat that zero
	// value as Pending so a source does not need a second status write before
	// admission can begin. A terminal run normally does nothing, except when its
	// lifecycle report is still pending: then the report alone is retried, since
	// the run already reached its phase and freed capacity. An AwaitingReview
	// run whose LifecycleReported condition has reached a positive, settled
	// state (Status=True with reason Published, Superseded, or
	// PermanentRefusal) additionally takes
	// one slow, bounded read of its recorded pull request, so a human merge can
	// finish and reap it. A quiet-phase run whose execution observation is
	// still pending also gets one bounded observation-only wake at the earliest
	// delivery time (capObsWake): the cap never lengthens the terminal path's
	// own cadence, and retention and settlement keep their schedule on every
	// wake.
	if run.Status.Phase != "" && run.Status.Phase != courierv1alpha1.PhasePending {
		result, err := r.reconcileTerminal(ctx, &run)
		if err != nil {
			if closeRetry == 0 {
				return ctrl.Result{}, err
			}
			// The close the source keeps refusing still owes a bounded
			// retry, and the workqueue's rate-limited backoff on this error
			// can outlast that bound: the error's own delay would push the
			// close's re-presentation past the settlement cadence. The close
			// owns the wake instead — the failure is logged and the
			// reconcile returns at the cadence, so the close is never
			// re-presented later than the bound allows. A run that owes no
			// close keeps the error, and with it the workqueue's backoff.
			log.FromContext(ctx).Error(err, "terminal dispatch failed; retrying at the settlement cadence",
				"run", run.Name, "phase", run.Status.Phase)
			return capCloseRetry(result, closeRetry), nil
		}
		return capObsWake(capCloseRetry(result, closeRetry), obsWake), nil
	}

	adapter, item, err := r.adapterAndWorkItem(&run)
	if err != nil {
		return ctrl.Result{}, err
	}

	var lane courierv1alpha1.LaneProfile
	if err := r.Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: run.Spec.Lane}, &lane); err != nil {
		return ctrl.Result{}, err
	}
	// A suspended lane admits nothing new. Only Pending runs reach this point,
	// so runs already claimed or running finish normally. Requeue like a full
	// lane, since lifting the annotation does not reconcile Pending runs.
	if lane.Suspended() {
		l.V(1).Info("lane suspended, run waits", "lane", run.Spec.Lane)
		return ctrl.Result{RequeueAfter: capacityRequeueDelay}, nil
	}
	// An active capacity cooldown on this lane's capacity identity withholds
	// admission too (#327): discovery is paused on the runner, but runs the
	// runner materialized before the exhaustion must not be launched straight
	// back into exhausted capacity. Runs already admitted (Claimed, Running)
	// are never touched — the cooldown bounds re-claim, not execution.
	var lanes courierv1alpha1.LaneProfileList
	if err := r.List(ctx, &lanes, client.InNamespace(run.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	if cooldown, active := courierv1alpha1.CapacityCooldownActive(&lane, lanes.Items, r.clock()); active {
		l.V(1).Info("capacity cooldown active, run waits",
			"lane", run.Spec.Lane,
			"capacityID", lane.CapacityIdentity(),
			"nextEligibleAt", cooldown.NextEligibleAt.Time)
		return ctrl.Result{RequeueAfter: capacityRequeueDelay}, nil
	}
	// External provider capacity (#981): a configured capacity identity whose
	// latest observation is not available withholds admission — the posture
	// is re-checked here even when discovery paused earlier, so a park that
	// outlived the observation cannot ride a stale allow.
	if posture, blocked := externalCapacityBlocks(r.ExternalCapacity, lane.CapacityIdentity(), ""); blocked {
		l.V(1).Info("external capacity unavailable, run waits",
			"lane", run.Spec.Lane,
			"capacityID", lane.CapacityIdentity(),
			"state", posture.State, "reason", posture.Reason)
		return ctrl.Result{RequeueAfter: capacityRequeueDelay}, nil
	}

	// The admitted count goes through the uncached reader: a cached List can
	// lag a sibling run's just-persisted Claimed admission by the informer's
	// relist window, and a lagging count lets a competing run claim the final
	// slot of a concurrency-1 lane (#548).
	var runs courierv1alpha1.CoderRunList
	if err := r.reader().List(ctx, &runs, client.InNamespace(run.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	if !laneHasCapacity(runs.Items, run.Spec.Lane, lane.Spec.Concurrency) {
		l.V(1).Info("lane at capacity",
			"lane", run.Spec.Lane,
			"capacity", lane.Spec.Concurrency,
			"admitted", admittedCount(runs.Items, run.Spec.Lane),
		)
		// No object transition wakes a Pending run when capacity frees: the
		// run that releases a slot only triggers its own reconcile. Requeue
		// so the wait is bounded rather than permanent; the delay also covers
		// a concurrency bump on the LaneProfile itself.
		return ctrl.Result{RequeueAfter: capacityRequeueDelay}, nil
	}

	// A failed secure preflight that is not a terminal verdict leaves the run
	// retryable, so without a gate it would cycle Pending → Claimed → Pending
	// as fast as the API server allows. The durable gate holds the next
	// attempt back on a bounded schedule, and the wait is quiet: no claim is
	// taken and no status is written, so nothing wakes the run before its
	// delay is up.
	if remaining, ok := r.preflightBackoffRemaining(&run); ok {
		l.V(1).Info("secure preflight backoff active, run waits",
			"run", run.Name,
			"remaining", remaining.String())
		return ctrl.Result{RequeueAfter: remaining}, nil
	}

	if claimer, ok := adapter.(source.ClaimerWithReceipt); ok {
		claimed, err := claimer.ClaimWithReceipt(ctx, item)
		if err != nil {
			if errors.Is(err, source.ErrStaleWork) {
				// The source refused this attempt outright — the configured
				// ownership gate does not authorize it for this connector
				// (#761). The attempt must never execute, and a retryable
				// refusal would leave the run Pending, holding its lane's
				// capacity forever. The run is dropped the way the stale-work
				// path drops it: the source keeps the attempt, released for
				// the lane that owns it. The drop is gated on the guard being
				// conclusively gone: a partially provisioned attempt leaves a
				// live guard, and deleting the run hands garbage collection a
				// cascade with no ordering between the ingress policy and the
				// pod it bounds.
				cleared, gateErr := r.guardClearedForDeletion(ctx, &run)
				if gateErr != nil {
					return ctrl.Result{}, gateErr
				}
				if !cleared {
					return ctrl.Result{RequeueAfter: provisioningInFlightRequeueDelay}, nil
				}
				return ctrl.Result{}, r.Delete(ctx, &run)
			}
			if errors.Is(err, source.ErrEscalationBriefRefused) {
				return r.terminateEscalationBriefRefused(ctx, &run, err)
			}
			return ctrl.Result{}, err
		}
		if claimed.Context != "" && len(claimed.Context) > source.MaxSourceContextBytes {
			return ctrl.Result{}, fmt.Errorf("source claim returned oversized receipt")
		}
		item.Context = claimed.Context
	} else if err := adapter.Claim(ctx, item); err != nil {
		return ctrl.Result{}, err
	}
	// Claimed is the admission reservation. Persist it before launching so a
	// concurrent reconciliation cannot observe an unaccounted-for launch.
	// The slot reservation is recorded in this same reconcile, immediately
	// before the status write, so a start admitted here counts against the
	// engine ceiling before it launches rather than on a later reconcile.
	if err := r.reserveSlotReservation(ctx, &run, lane.CapacityIdentity()); err != nil {
		if errors.Is(err, errSlotAdmissionExhausted) {
			// The atomic admission lost the race for the last start: the
			// source claim is not kept, and the run waits for the next
			// pass instead of holding a claim it cannot launch.
			if releaseErr := adapter.Release(ctx, item); releaseErr != nil {
				return ctrl.Result{}, errors.Join(err, releaseErr)
			}
			return ctrl.Result{RequeueAfter: capacityRequeueDelay}, nil
		}
		return ctrl.Result{}, err
	}
	before := run.DeepCopy()
	run.Status.Phase = courierv1alpha1.PhaseClaimed
	if _, ok := adapter.(source.ClaimerWithReceipt); ok {
		run.Status.SourceReceipt = item.Context
	}
	if run.Status.AdmittedAt == nil {
		run.Status.AdmittedAt = &metav1.Time{Time: r.clock().UTC()}
	}
	if err := r.patchStatus(ctx, before, &run); err != nil {
		r.releaseSlotReservation(ctx, &run)
		return ctrl.Result{}, errors.Join(err, adapter.Release(ctx, item))
	}

	head, err := resolveRunBranch(ctx, &run, r.PRHeadResolver)
	if err != nil {
		if errors.Is(err, ErrHeadRepositoryGone) {
			return r.terminateMissingHead(ctx, &run, err)
		}
		return ctrl.Result{}, r.releaseClaim(ctx, &run, adapter, item, err)
	}
	before = run.DeepCopy()
	if run.Spec.Resume != nil {
		// A resumed run's authority is judged against the live head, not a
		// branch-only derivation; a resolver failure retries the claim.
		validateHead, _, err := r.resolveLiveHead(ctx, &run)
		if errors.Is(err, errLiveHeadBranchMissing) && (run.Spec.Resume.HeadSHA != "" || run.Spec.Resume.LastCommit != "") {
			// The published work branch is gone: the checkpoint's authority
			// is stale, so discard the resume instead of retrying the claim.
			r.recordCapacityResume(&run, run.Spec.Resume, &lane, validateHead, "stale-authority", false)
		} else if err != nil && !errors.Is(err, errLiveHeadBranchMissing) {
			return ctrl.Result{}, r.releaseClaim(ctx, &run, adapter, item, err)
		} else {
			if errors.Is(err, errLiveHeadBranchMissing) {
				// An unpublished empty resume has no live SHA to judge;
				// fall back to the derived branch for validation.
				validateHead, err = resolveRunBranch(ctx, &run, r.PRHeadResolver)
				if err != nil {
					return ctrl.Result{}, r.releaseClaim(ctx, &run, adapter, item, err)
				}
			}
			reason, _, ok := r.validateCapacityResume(&run, adapter, item, &lane, validateHead)
			r.recordCapacityResume(&run, run.Spec.Resume, &lane, validateHead, reason, ok)
		}
	}
	run.Status.Branch = head.Branch
	run.Status.HeadRepo = head.Repo
	run.Status.HeadSHA = head.SHA
	if err := r.patchStatus(ctx, before, &run); err != nil {
		return ctrl.Result{}, r.releaseClaim(ctx, &run, adapter, item, err)
	}
	if r.Launch != nil {
		if err := preLaunch(ctx, adapter, item); err != nil {
			return ctrl.Result{}, r.rejectClaim(ctx, &run, adapter, item, err)
		}
	}

	// Secure admission resolves and persists the immutable publication policy
	// before any topology is provisioned: selection is fail-closed, and a
	// permanent admission failure terminalizes the run instead of cycling
	// claim and release.
	if r.Secure != nil {
		if err := r.resolvePersistSecurePolicy(ctx, &run); err != nil {
			if permanent := (*SecureNeedsHumanError)(nil); errors.As(err, &permanent) {
				return r.Secure.transitionNeedsHuman(ctx, &run, permanent.Detail)
			}
			return ctrl.Result{}, r.releaseClaim(ctx, &run, adapter, item, err)
		}
	}

	launched := r.Launch != nil
	if launched {
		if err := adapter.Transition(ctx, item, source.StateInProgress); err != nil {
			return ctrl.Result{}, r.releaseClaim(ctx, &run, adapter, item, err)
		}
		beforeLaunch := run.DeepCopy()
		if r.Secure != nil {
			result, err := r.Secure.LaunchSecure(ctx, &run)
			if err != nil {
				return r.secureLaunchFailure(ctx, &run, adapter, item, err)
			}
			// The launch succeeded, so the deployment is no longer the
			// misconfigured one the gate recorded: a later failure must
			// start from the base delay again rather than inherit this
			// failure's place in the schedule.
			r.clearPreflightBackoffAfterLaunch(ctx, &run)
			if result.RequeueAfter > 0 {
				// Provisioning is in flight; the run stays Claimed and the
				// next reconcile resumes it.
				return result, nil
			}
		} else if err := r.Launch(ctx, &run); err != nil {
			if permanent := launchRejection(err); permanent != nil {
				return r.terminateNeedsHuman(ctx, &run, adapter, item, permanent)
			}
			if errors.Is(err, ErrProvisioningInFlight) {
				var collision *ProvisioningCollisionError
				if errors.As(err, &collision) {
					return r.terminateStuckTerminatingCollision(ctx, &run, adapter, item, collision)
				}
				// The deterministic pod name could not be verified as a
				// live coordinator pod owned by this run: it is being
				// torn down, unreadable, or owned by something else
				// (including a dead incarnation of the same name).
				// Writing Running over that slot would bind the run to a
				// dying or foreign coordinator — the next reconcile
				// could terminalize it as Failed off the pod's own
				// termination, and the disappearance path would charge a
				// second infrastructure loss if the pod vanishes before
				// the wedge path observes it. Stay Claimed and let the
				// pod delete event wake the next reconcile; the bounded
				// requeue is the backstop.
				l.V(1).Info("coordinator slot not verifiably a live run-owned pod; staying Claimed",
					"run", run.Name, "pod", run.Name)
				return ctrl.Result{RequeueAfter: provisioningInFlightRequeueDelay}, nil
			}
			return ctrl.Result{}, r.releaseClaim(ctx, &run, adapter, item, err)
		}
		run.Status.Phase = courierv1alpha1.PhaseRunning
		r.markCapacityParkResumed(&run)
		if err := r.patchStatus(ctx, beforeLaunch, &run); err != nil {
			return ctrl.Result{}, err
		}
		r.emitPhaseTransition(&run, courierv1alpha1.PhaseRunning, map[string]any{"branch": run.Status.Branch, "lane": run.Spec.Lane})
	}

	l.V(1).Info("run admitted", "phase", run.Status.Phase,
		"mode", run.Spec.Mode,
		"repo", run.Spec.Repo,
		"ref", run.Spec.Ref,
		"lane", run.Spec.Lane,
	)
	return ctrl.Result{}, nil
}

// reconcileTerminal owns the terminal-phase dispatch of a run that already
// reached its phase and freed capacity.
//
// The terminal run is not finished: it still owes the source its lifecycle
// report, its slow merge observation, its retention reap, or its capacity
// recovery. None of those is preempted by the run's other durable duties — a
// park close the source keeps refusing rides along as a cap on the reconcile's
// wake interval, never as an early return in front of this dispatch — so the
// report retry and the merge observation always get their turn. The one early
// return is the #564 fence backfill below, which holds the dispatch for one
// settlement cadence and no more. A Done run never reaches this dispatch (the
// resolveCompleted path owns it) and cannot carry a live attempt: every path
// to Done grades the in-flight attempt through publication observation or the
// terminal write, each of which settles or clears it.
func (r *CoderRunReconciler) reconcileTerminal(ctx context.Context, run *courierv1alpha1.CoderRun) (ctrl.Result, error) {
	// An unfinished teardown — a guard pod still present, or a teardown write
	// that failed outright — holds the reap but never starves the dispatch's
	// other duties: deleting the run would garbage-collect the guard's
	// ingress boundary before the pod it bounds is conclusively gone, and the
	// hold's requeue is what retries the teardown on the next wake.
	teardownHeld := false
	if r.GitGuardTeardown != nil {
		if err := r.GitGuardTeardown(ctx, run); err != nil {
			teardownHeld = true
			if errors.Is(err, ErrGuardTeardownPending) {
				log.FromContext(ctx).V(1).Info("guard pod still present; holding the terminal reap", "run", run.Name)
			} else {
				log.FromContext(ctx).Error(err, "terminal legacy git guard teardown failed; holding the reap", "run", run.Name)
			}
		}
	}
	// A run that terminalized before the terminal write began settling an
	// in-flight repair attempt can still carry a live fence, and the source
	// holds no expiry on an active deferral: it would defer its hand-out
	// against a run that can never report. Settle the fence the way
	// transitionTerminal now does, and wake at the settlement cadence so the
	// recorded close is delivered — from the patch on, the ordinary close
	// delivery ahead of this dispatch owns every later retry. The
	// abandonment is idempotent: once patched the attempt is nil and this
	// path never fires again (#564).
	if run.Status.CIRepair != nil {
		before := run.DeepCopy()
		abandonCIRepairAttempt(run)
		if err := r.patchStatus(ctx, before, run); err != nil {
			return ctrl.Result{}, err
		}
		log.FromContext(ctx).Info("terminal run still held a repair fence; settled it as owed",
			"run", run.Name, "phase", run.Status.Phase)
		if run.Status.CISettlement != nil {
			return ctrl.Result{RequeueAfter: ciparkSettlementRetryDelay}, nil
		}
	}
	// The explicit retry request surface (#97/#606) is translated at the head of
	// the terminal duties, so an operator's authorized retry converges before the
	// run's ordinary retention, report, or recovery work. It never changes the
	// phase, never deletes, and never touches evidence: it only reads/writes
	// status.retryRequest and, for an eligible run, calls the source's fenced
	// requeue capability. It is a no-op (handled=false) unless an annotation names
	// a request or a record is outstanding, so ordinary terminal runs are
	// unaffected.
	retryResult, retryHandled, retryErr := r.syncRetry(ctx, run)
	if retryErr != nil {
		// A retry write or read that failed surfaces the error so the workqueue
		// re-arms and re-drives the durable intent; the announce-over-Requeued patch
		// returns handled=false with an error specifically so a lost metadata write
		// re-announces rather than dropping the audit signal.
		return ctrl.Result{}, retryErr
	}
	if retryHandled {
		return retryResult, nil
	}
	// Capacity availability is independent of source reporting. Persist it
	// before a pending or unsupported lifecycle report can return early, and
	// observe workspace accessibility while the run is retained.
	if isCapacityExhaustionRun(run) {
		if err := r.recordCapacityCooldown(ctx, run); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.observeCapacityWorkspaceLoss(ctx, run); err != nil {
			return ctrl.Result{}, err
		}
	}
	if lifecycleReportPending(run) {
		if lifecycleReportUnsupported(run) {
			if lifecycleReportRetryTokenInvalid(run) {
				log.FromContext(ctx).Info("ignoring invalid lifecycle retry token; token must be non-empty and at most 128 Unicode code points")
			}
			if !lifecycleReportRetryRequested(run) {
				return ctrl.Result{}, nil
			}
		}
		return r.retryTerminalLifecycle(ctx, run)
	}
	if run.Status.Phase == courierv1alpha1.PhaseAwaitingReview {
		// The pending-report retry above handles a False LifecycleReported.
		// A missing, Unknown, or True-with-another-reason condition does not
		// prove the source saw the in-review lifecycle either, so the
		// post-review merge observation must wait too: a legacy or partially
		// upgraded AwaitingReview run without a positively settled
		// LifecycleReported (Published, Superseded, or PermanentRefusal)
		// cannot transition to Done without first proving its in-review
		// lifecycle. The run stays
		// parked without a timer; the report-retry path above re-arms any
		// pending report, and a run whose condition is missing/Unknown/other
		// remains unobserved until the source publishes the report or an
		// operator intervenes.
		if !lifecycleReportSettled(run) {
			log.FromContext(ctx).V(1).Info("awaiting-review run observed without a positively settled LifecycleReported; leaving in awaiting-review",
				"lifecycleReported", lifecycleReportConditionState(run))
			return ctrl.Result{}, nil
		}
		return r.observeMergedReviewPR(ctx, run)
	}
	if run.Status.Phase == courierv1alpha1.PhaseAlreadyDone {
		// An already-done run is reaped only once its evidence-gated close
		// reached a positive, settled state: the source closed the work item
		// (Published) or a superseded rejection settled it. While the close is
		// unsettled — a missing, Unknown, or non-positive condition — the run is
		// the only durable settlement intent, so it is parked without a timer;
		// the pending-report retry above re-arms an unsettled close, and a run
		// whose condition is missing/Unknown/other remains unretained until the
		// source answers or an operator intervenes. The per-repository audit
		// floor does not apply: the source work is already resolved, so the
		// short window is the full retention.
		if !lifecycleReportSettled(run) {
			log.FromContext(ctx).V(1).Info("already-done run observed without a positively settled LifecycleReported; leaving for retention",
				"lifecycleReported", lifecycleReportConditionState(run))
			return ctrl.Result{}, nil
		}
		if teardownHeld {
			// Keep the run until the guard is absent; run GC would otherwise remove its ingress boundary too early.
			log.FromContext(ctx).V(1).Info("reap held until guard teardown observes the guard pod gone", "run", run.Name)
			return ctrl.Result{RequeueAfter: provisioningInFlightRequeueDelay}, nil
		}
		return r.reapAlreadyDone(ctx, run)
	}
	if (run.Status.Phase == courierv1alpha1.PhaseFailed || run.Status.Phase == courierv1alpha1.PhaseNeedsHuman) && !isCapacityExhaustionRun(run) {
		// A Failed or NeedsHuman run is reaped only once its source
		// lifecycle report reached a positive, settled state: while the
		// report is pending the run is the only durable retry intent, and a
		// missing, Unknown, or False condition proves nothing. Such a run
		// is parked without a timer; the report-retry path above re-arms a
		// pending report, and an operator settles a missing condition.
		if !lifecycleReportSettled(run) {
			log.FromContext(ctx).V(1).Info("terminal run observed without a positively settled LifecycleReported; leaving for retention",
				"phase", run.Status.Phase, "lifecycleReported", lifecycleReportConditionState(run))
			return ctrl.Result{}, nil
		}
		if teardownHeld {
			// Keep the run until the guard is absent; run GC would otherwise remove its ingress boundary too early.
			log.FromContext(ctx).V(1).Info("reap held until guard teardown observes the guard pod gone", "run", run.Name)
			return ctrl.Result{RequeueAfter: provisioningInFlightRequeueDelay}, nil
		}
		if run.Status.CISettlement != nil || run.Status.CIParkRelease != nil || retryHoldsReap(run) {
			// The run still owes the source a park close, or an explicit retry
			// request is still Requested. Deleting it would drop that durable
			// intent with the object, so deletion is held while the intent is
			// outstanding — the same posture a Done run keeps while its close is
			// outstanding; the retention window itself is never restarted or
			// extended by either duty. A pending close is
			// cleared only by a delivery the source accepted or a refusal proving
			// it moot; a retry record settles through syncRetry, which drives it
			// and holds the run while Requested, so this gate is the reap-decision
			// backstop for that invariant.
			log.FromContext(ctx).V(1).Info("terminal run still owes durable source intent; leaving it for retention",
				"run", run.Name, "phase", run.Status.Phase)
			return ctrl.Result{}, nil
		}
		if run.Status.Phase == courierv1alpha1.PhaseFailed {
			return r.reapTerminal(ctx, run, failedAtAnnotation, r.failedRetention(), true)
		}
		return r.reapTerminal(ctx, run, needsHumanAtAnnotation, r.needsHumanRetention(), true)
	}
	if isCapacityExhaustionRun(run) && capacityRecoveryPending(run) {
		// A capacity settlement left retryable (transient source error or
		// writers still draining) is durable intent on the run: an
		// operator restart re-derives it from the condition and retries
		// here, after the lifecycle report itself has settled.
		adapter, item, err := r.adapterAndWorkItem(run)
		if err != nil {
			return ctrl.Result{}, err
		}
		return r.recoverCapacityExhaustion(ctx, run, adapter, item)
	}
	log.FromContext(ctx).V(1).Info("reconcile", "phase", run.Status.Phase)
	return ctrl.Result{}, nil
}

// capCloseRetry bounds a terminal reconcile's wake interval by the park
// close's bounded retry. The terminal path's own wake wins whenever it is
// sooner, and the close is never re-presented later than the settlement
// cadence allows. A wake of zero means the terminal path asked for no timer
// of its own, so the close's cadence supplies the wake.
func capCloseRetry(result ctrl.Result, closeRetry time.Duration) ctrl.Result {
	if closeRetry > 0 && (result.RequeueAfter == 0 || result.RequeueAfter > closeRetry) {
		result.RequeueAfter = closeRetry
	}
	return result
}

// observationWakeFloor is the shortest bounded requeue a pending observation
// may schedule. The hold a pending observation waits out (a per-run cooldown,
// the source's pacing window, a server rate-limit deadline, or an in-flight
// cold-start probe) is always in the future when it is computed, so this
// floor only guards a race where the hold elapsed within the reconcile: the
// attempt is due now, the next wake delivers it or re-holds with a fresh
// bound, and a delivered report ends the requeue via dedupe.
const observationWakeFloor = time.Second

// capObsWake bounds a quiet-phase reconcile's wake by the earliest pending
// execution-observation delivery. A pending observation schedules at most one
// bounded observation-only requeue: it never lengthens an existing wake — the
// terminal path's own cadence or the park close's retry wins whenever it is
// sooner — and it never gates retention or settlement, which still run on
// every wake and still reach their deadlines. Zero pending (delivered,
// deduped, degraded, no feed, or no observation state) leaves the result
// untouched.
func capObsWake(result ctrl.Result, pending time.Time) ctrl.Result {
	if pending.IsZero() {
		return result
	}
	remaining := time.Until(pending)
	if remaining <= 0 {
		remaining = observationWakeFloor
	}
	if result.RequeueAfter == 0 || result.RequeueAfter > remaining {
		result.RequeueAfter = remaining
	}
	return result
}

// resumeClaimed closes the small crash/conflict window between reserving a run
// and recording that its pod is Running. Launch is idempotent at the Kubernetes
// resource boundary (AlreadyExists is accepted by CoordinatorLauncher), so a
// retry can safely finish a partially-completed admission. The
// ErrProvisioningInFlight sentinel that Launch may return when the slot
// cannot be verified as a live pod owned by this run's UID is the carve-out:
// the resource boundary is no longer authoritative, the slot is being torn
// down or holds a foreign pod, and writing Running over it would bind the
// run to a dying or foreign coordinator (#217).
func (r *CoderRunReconciler) resumeClaimed(ctx context.Context, run *courierv1alpha1.CoderRun) (ctrl.Result, error) {
	// The same durable gate the Pending path honors: a run whose secure
	// preflight failed on the previous pass waits out its delay before the
	// launch is retried, and the wait is quiet — no status write, so nothing
	// wakes the run before its delay is up.
	if remaining, ok := r.preflightBackoffRemaining(run); ok {
		log.FromContext(ctx).V(1).Info("secure preflight backoff active, run waits",
			"run", run.Name,
			"remaining", remaining.String())
		return ctrl.Result{RequeueAfter: remaining}, nil
	}
	// Every relaunch path funnels through this Claimed-phase resume: infra
	// loss and broken-topology relaunches both charge the run back to
	// Claimed, so the persisted skill pin re-verifies here exactly where the
	// Pending path resolves it — a registry that dropped or drifted a pinned
	// identity fails closed before any topology is re-provisioned, and a run
	// retained from before the pin contract keeps its legacy no-skill state:
	// it was admitted before lanes could select skills, so a post-admission
	// lane edit cannot add skills to it. A run whose
	// crash interrupted admission before the policy persisted finishes the
	// admission here, the same partially-completed work this function exists
	// to resume.
	if r.Secure != nil {
		if err := r.resolvePersistSecurePolicy(ctx, run); err != nil {
			if permanent := (*SecureNeedsHumanError)(nil); errors.As(err, &permanent) {
				return r.Secure.transitionNeedsHuman(ctx, run, permanent.Detail)
			}
			return ctrl.Result{}, err
		}
	}
	l := log.FromContext(ctx)
	adapter, item, err := r.adapterAndWorkItem(run)
	if err != nil {
		return ctrl.Result{}, err
	}
	if r.Launch == nil {
		return ctrl.Result{}, nil
	}
	if strings.TrimSpace(run.Status.Branch) == "" {
		head, err := resolveRunBranch(ctx, run, r.PRHeadResolver)
		if err != nil {
			if errors.Is(err, ErrHeadRepositoryGone) {
				return r.terminateMissingHead(ctx, run, err)
			}
			return ctrl.Result{}, r.releaseClaim(ctx, run, adapter, item, err)
		}
		before := run.DeepCopy()
		run.Status.Branch = head.Branch
		run.Status.HeadRepo = head.Repo
		run.Status.HeadSHA = head.SHA
		if err := r.patchStatus(ctx, before, run); err != nil {
			return ctrl.Result{}, r.releaseClaim(ctx, run, adapter, item, err)
		}
	}
	if handled, result, err := r.reconcileClaimedResume(ctx, run, adapter, item); handled || err != nil {
		return result, err
	}
	if r.ExternalCapacity != nil {
		var lane courierv1alpha1.LaneProfile
		if err := r.Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: run.Spec.Lane}, &lane); err != nil {
			return ctrl.Result{}, err
		}
		if posture, blocked := externalCapacityBlocks(r.ExternalCapacity, lane.CapacityIdentity(), run.Name); blocked {
			live, err := r.hasLiveCoordinatorPod(ctx, run)
			if err != nil {
				return ctrl.Result{}, err
			}
			// Only an already-live run-owned coordinator bypasses the recheck so
			// idempotent recovery still advances to Running; launching a fresh
			// topology holds in Claimed to preserve ownership and reservations.
			if !live {
				l.V(1).Info("external capacity unavailable, claimed run waits before launching topology",
					"lane", run.Spec.Lane,
					"capacityID", lane.CapacityIdentity(),
					"state", posture.State, "reason", posture.Reason)
				return ctrl.Result{RequeueAfter: capacityRequeueDelay}, nil
			}
		}
	}
	if err := preLaunch(ctx, adapter, item); err != nil {
		return ctrl.Result{}, r.rejectClaim(ctx, run, adapter, item, err)
	}
	if err := adapter.Transition(ctx, item, source.StateInProgress); err != nil {
		return ctrl.Result{}, err
	}
	beforeLaunch := run.DeepCopy()
	if r.Secure != nil {
		result, err := r.Secure.LaunchSecure(ctx, run)
		if err != nil {
			return r.secureLaunchFailure(ctx, run, adapter, item, err)
		}
		// The launch succeeded, so the gate the previous failure recorded is
		// spent: a later failure must start from the base delay again.
		r.clearPreflightBackoffAfterLaunch(ctx, run)
		if result.RequeueAfter > 0 {
			return result, nil
		}
	} else if err := r.Launch(ctx, run); err != nil {
		if permanent := launchRejection(err); permanent != nil {
			return r.terminateNeedsHuman(ctx, run, adapter, item, permanent)
		}
		if errors.Is(err, ErrProvisioningInFlight) {
			var collision *ProvisioningCollisionError
			if errors.As(err, &collision) {
				return r.terminateStuckTerminatingCollision(ctx, run, adapter, item, collision)
			}
			// A relaunch's create collided with a slot that could not be
			// verified as a live pod owned by this run's UID: torn down,
			// unreadable, or foreign. The next reconcile either rides the
			// pod's delete event (the pod owns the watch) or the bounded
			// requeue. Recording Running would bind the run to a dying or
			// foreign coordinator — the wedge path could terminalize the
			// run as Failed off the pod's own termination, and a
			// vanishing pod would charge a second infrastructure loss
			// (#217).
			l.V(1).Info("coordinator slot not verifiably a live run-owned pod; staying Claimed",
				"run", run.Name)
			return ctrl.Result{RequeueAfter: provisioningInFlightRequeueDelay}, nil
		}
		return ctrl.Result{}, r.releaseClaim(ctx, run, adapter, item, err)
	}
	run.Status.Phase = courierv1alpha1.PhaseRunning
	r.markCapacityParkResumed(run)
	if err := r.patchStatus(ctx, beforeLaunch, run); err != nil {
		return ctrl.Result{}, err
	}
	r.emitPhaseTransition(run, courierv1alpha1.PhaseRunning, map[string]any{"branch": run.Status.Branch, "lane": run.Spec.Lane})
	return ctrl.Result{}, nil
}

// hasLiveCoordinatorPod reports whether a non-terminating, recoverable
// run-owned coordinator (or secure control) pod already exists on the API
// server.
func (r *CoderRunReconciler) hasLiveCoordinatorPod(ctx context.Context, run *courierv1alpha1.CoderRun) (bool, error) {
	if r.Secure != nil {
		controlPod, err := r.Secure.podLive(ctx, run, topology.ComponentCoordinator)
		if err != nil {
			return false, err
		}
		return controlPod != nil && podOwnedByRunUID(controlPod, run.UID) &&
			controlPod.DeletionTimestamp == nil && !coordinatorPodUnrecoverable(controlPod), nil
	}
	var pods corev1.PodList
	if err := r.reader().List(ctx, &pods,
		client.InNamespace(run.Namespace),
		client.MatchingLabels{executor.LabelRun: executor.RunLabelValue(run.Name)},
	); err != nil {
		return false, err
	}
	if err := appendOtherRunLabelSchemePods(ctx, r.reader(), run, &pods); err != nil {
		return false, err
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !podBelongsToRun(pod, run) || !podOwnedByRunUID(pod, run.UID) || !hasCoordinatorContainer(pod) {
			continue
		}
		if pod.DeletionTimestamp == nil && !coordinatorPodUnrecoverable(pod) {
			return true, nil
		}
	}
	return false, nil
}

// resolvePersistSecurePolicy resolves the run's immutable publication policy
// once and persists it set-once. A persisted policy is never rewritten: a
// later reconcile re-verifies it against the live run incarnation instead.
// The lane's skill selection shares the policy's set-once lifecycle (#658):
// the pin resolved at admission persists beside the policy in the same status
// write, and a run whose pin already exists re-verifies it against the
// deployment registry instead of re-reading the lane.
func (r *CoderRunReconciler) resolvePersistSecurePolicy(ctx context.Context, run *courierv1alpha1.CoderRun) error {
	// A pinned skill set re-verifies like every other policy field: a
	// registry that dropped a pinned name or changed a pinned bundle's
	// digest means the run's pinned identity is no longer materializable,
	// and substituting newer content silently would rewrite what the run was
	// admitted to load. The pin is authoritative, so the lane is never
	// re-read here: a lane edit after admission never alters a retained
	// run's resolved skills.
	if run.Status.SkillPins != nil {
		pins := make([]skills.Pin, 0, len(run.Status.SkillPins))
		for _, pin := range run.Status.SkillPins {
			pins = append(pins, skills.Pin{Name: pin.Name, Digest: pin.Digest})
		}
		if err := skills.Verify(r.Secure.Config.Skills, pins); err != nil {
			return secureNeedsHuman("SkillPinConflict", "%v", err)
		}
	}
	if run.Status.PublicationPolicy != nil {
		policy, err := VerifyPersistedPolicy(run)
		if err != nil {
			return secureNeedsHuman("PolicyCorrupt", "%v", err)
		}
		// Re-verify the registry still selects the same registration with
		// the same projection: a changed registry applies to future
		// admissions only, and this run's policy must stay coherent with it.
		registration, err := r.Secure.Config.Registry.Select(run.Spec.Repo)
		if err != nil || registration.Name != policy.ProviderConfigRef || registration.Endpoint != policy.ProviderEndpoint || registration.Projection().Digest != policy.CredentialRefDigest {
			return secureNeedsHuman("PolicyConflict",
				"the provider registry no longer matches this run's persisted policy")
		}
		// A pinned criterion set is re-verified like every other policy
		// field: a digest that no longer covers the pinned criteria is a
		// fail-closed corruption signal, not an input to launch-loop on.
		if _, _, err := broker.CriterionSetFromPolicy(policy); err != nil {
			return secureNeedsHuman("PolicyCorrupt", "%v", err)
		}
		// A run retained from before the pin contract carries a policy but
		// no pin: it was admitted before lanes could select skills, so it
		// keeps that legacy no-skill state. Re-resolving from the live lane
		// here would let a post-admission lane edit add skills to a run
		// that never carried any, so nil is preserved, never backfilled.
		return nil
	}
	pins, err := r.resolveLaneSkillPins(ctx, run)
	if err != nil {
		return err
	}
	_, policy, err := r.Secure.ResolveAdmission(ctx, run)
	if err != nil {
		return err
	}
	// Policy and pin persist in one status write: a crash mid-admission must
	// never leave one set-once field persisted without the other, because
	// their lifecycles are one contract — a run with a policy but no pin
	// would re-resolve skills from a lane that may since have been edited.
	before := run.DeepCopy()
	run.Status.PublicationPolicy = policy
	run.Status.SkillPins = statusSkillPins(pins)
	if err := r.patchStatus(ctx, before, run); err != nil {
		return err
	}
	return nil
}

// resolveLaneSkillPins resolves the run's lane-selected skill names into
// per-run pins against the deployment registry. An unknown, malformed, or
// duplicate selection is a permanent lane misconfiguration, so it fails
// closed NeedsHuman (LaneConfig) rather than resolving to fewer skills than
// the lane asked for; a lane read failure stays a transient error, retried
// like every other launch-pass read.
func (r *CoderRunReconciler) resolveLaneSkillPins(ctx context.Context, run *courierv1alpha1.CoderRun) ([]skills.Pin, error) {
	var lane courierv1alpha1.LaneProfile
	if err := r.Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: run.Spec.Lane}, &lane); err != nil {
		return nil, err
	}
	pins, err := skills.Select(r.Secure.Config.Skills, lane.Spec.Skills)
	if err != nil {
		return nil, secureNeedsHuman(laneConfigReason, "lane %q skill selection: %v", lane.Name, err)
	}
	return pins, nil
}

// statusSkillPins converts resolved pins into their persisted status shape.
// The conversion keeps an empty selection non-nil, so an empty set persists
// as the explicit empty pin the status field's contract documents rather
// than collapsing into "no pin resolved".
func statusSkillPins(pins []skills.Pin) []courierv1alpha1.SkillPin {
	out := make([]courierv1alpha1.SkillPin, 0, len(pins))
	for _, pin := range pins {
		out = append(out, courierv1alpha1.SkillPin{Name: pin.Name, Digest: pin.Digest})
	}
	return out
}

// SetupWithManager registers the controller with the manager.
func (r *CoderRunReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.APIReader == nil {
		return errors.New("coderun controller: APIReader is required so the pod-loss confirmation and the lane capacity count read the API server directly and never fall back to cached state")
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&courierv1alpha1.CoderRun{}).
		Owns(&corev1.Pod{}).
		Complete(r)
}

// emitPhaseTransition writes one phase.transition run event. Verbose detail
// follows the run's own spec.debug flag — carried per event, not by a
// process-global switch — so one run's debug setting never changes another
// run's event verbosity. Emission is best-effort: a nil emitter or a write
// failure never affects reconciliation, and the emitter drops events that
// lack run identity.
func (r *CoderRunReconciler) emitPhaseTransition(run *courierv1alpha1.CoderRun, phase courierv1alpha1.Phase, detail map[string]any) {
	if r == nil || r.Events == nil || run == nil {
		return
	}
	_ = r.Events.Emit(courierlog.Event{
		Type:    courierlog.EventPhaseTransition,
		RunID:   run.Name,
		Repo:    run.Spec.Repo,
		Ref:     run.Spec.Ref,
		Mode:    string(run.Spec.Mode),
		Status:  string(phase),
		Verbose: run.Spec.Debug,
		Detail:  detail,
	})
}

func (r *CoderRunReconciler) adapterAndWorkItem(run *courierv1alpha1.CoderRun) (source.Adapter, source.WorkItem, error) {
	adapter, err := r.Sources.lookupRun(run)
	if err != nil {
		return nil, source.WorkItem{}, err
	}
	item, err := sourceWorkItem(run)
	if err != nil {
		return nil, source.WorkItem{}, err
	}
	return adapter, item, nil
}

func preLaunch(ctx context.Context, adapter source.Adapter, item source.WorkItem) error {
	guard, ok := adapter.(source.PreLauncher)
	if !ok {
		return nil
	}
	return guard.PreLaunch(ctx, item)
}

// rejectClaim rolls back a failed admission. ErrStaleWork is terminal: the
// source has marked the work stale, so the run is deleted instead of being
// left Pending where it would be re-admitted into the same rejection. Any
// other cause leaves the run retryable at Pending.
// A repair attempt in flight survives a retryable rollback intact (#547).
// The context carries the repair goal the relaunch renders, its bounded
// evidence, and the fence token of the reservation the source still holds —
// the attempt is deferred, not over. Clearing it here would drop the repair
// goal (the re-admitted run would run the original task), bypass the
// no-progress guard (which reads the attempt in flight), and let an
// unchanged attempt settle a red-CI pull request onto review. Only the
// park loop's documented endings — finishCIPark, an observed republish or
// no-progress, and abandonCIRepairAttempt on terminalization — end the
// attempt and settle its fence.
func (r *CoderRunReconciler) rejectClaim(ctx context.Context, run *courierv1alpha1.CoderRun, adapter source.Adapter, item source.WorkItem, cause error) error {
	releaseErr := adapter.Release(ctx, item)
	if errors.Is(cause, source.ErrStaleWork) {
		// No settlement is recorded here: the source itself has invalidated
		// the work — its settlement contract refuses outcome reports on
		// stale work (classifyCIRefusal maps those refusals to
		// ErrStaleWork) — and a deleted run has no status to carry durable
		// retry intent. The delete is gated on the guard being conclusively
		// gone for the same reason the ClaimWithReceipt drop gates: an
		// ungated cascade can remove the guard's ingress policy while the
		// pod it bounds can still serve. While the guard survives, the run
		// keeps its admission state and the joined error re-drives the pass:
		// the next reconcile repeats the stale refusal and retries the
		// staged teardown until the absence gate clears.
		cleared, gateErr := r.guardClearedForDeletion(ctx, run)
		if !cleared {
			return errors.Join(cause, releaseErr, gateErr)
		}
		deleteErr := r.Delete(ctx, run)
		if deleteErr == nil {
			// The run is gone and no reconcile will release for it, so
			// free its slot here. Releasing before the delete would be
			// undone by reconcileSlotReservation on guard-gated retries,
			// and a failed delete keeps the reservation with the run.
			r.releaseSlotReservation(ctx, run)
		}
		return errors.Join(cause, releaseErr, deleteErr)
	}
	// Retryable rollback: the phase reverts to Pending below, but drop
	// the reservation now since the phase is still Claimed at this point.
	r.releaseSlotReservation(ctx, run)
	before := run.DeepCopy()
	run.Status.Phase = courierv1alpha1.PhasePending
	run.Status.Branch = ""
	run.Status.HeadRepo = ""
	run.Status.HeadSHA = ""
	statusErr := r.patchStatus(ctx, before, run)
	return errors.Join(cause, releaseErr, statusErr)
}

// releaseClaim rolls a retryable launch failure back to Pending, attempting
// both sides even if one fails. Returning the joined error keeps the
// original launch/branch failure visible while exposing a stranded source
// claim or status update to the controller. A repair attempt in flight, if
// any, survives intact exactly as rejectClaim leaves it (#547): the attempt
// is deferred, its reservation stays held at the source for the outcome the
// parked loop will eventually report, and the relaunch renders the same
// repair contract.
// slotReserver is the optional reservation half of the external capacity
// seam: a gate that implements it can hold a start against a slot-configured
// check until the run leaves the capacity-consuming phases.
type slotReserver interface {
	ReserveSlot(capacityID, reservationID string) error
	ReleaseSlot(capacityID, reservationID string) error
}

// slotAdmitter is the atomic admission half of the slot seam: a gate that
// implements it checks availability and records the reservation under one
// lock, so two runs cannot both take the last start.
type slotAdmitter interface {
	AdmitSlot(capacityID, reservationID string) error
}

// errSlotAdmissionExhausted reports that the atomic admission found no
// start available at the decision instant; the caller releases the
// source claim and requeues instead of writing Claimed.
var errSlotAdmissionExhausted = errors.New("slot admission exhausted")

// reserveSlotReservation records the run's slot reservation at the
// admission decision, atomically when the gate admits. A duplicate
// (already reserved) or undiscovered capacity is not an error: the
// reconcile-time reservation reconciliation converges. Any other error
// fails the claim before the status write.
func (r *CoderRunReconciler) reserveSlotReservation(ctx context.Context, run *courierv1alpha1.CoderRun, capacityID string) error {
	reserver, ok := r.ExternalCapacity.(slotReserver)
	if r.ExternalCapacity == nil || !ok {
		return nil
	}
	// Percent-only identities have no slot policy to reserve against.
	if sg, ok := r.ExternalCapacity.(slotGate); ok {
		if _, configured := sg.SlotAvailability(capacityID); !configured {
			return nil
		}
	}
	if admitter, ok := r.ExternalCapacity.(slotAdmitter); ok {
		if err := admitter.AdmitSlot(capacityID, run.Name); err != nil {
			switch {
			case errors.Is(err, extcap.ErrCapacityExhausted):
				return errSlotAdmissionExhausted
			case errors.Is(err, extcap.ErrDuplicateReservation), errors.Is(err, extcap.ErrNoEngineCapacity):
				return nil
			default:
				return err
			}
		}
		return nil
	}
	if err := reserver.ReserveSlot(capacityID, run.Name); err != nil && !errors.Is(err, extcap.ErrDuplicateReservation) && !errors.Is(err, extcap.ErrNoEngineCapacity) {
		return err
	}
	return nil
}

// reconcileSlotReservation holds a slot reservation for every run in a
// capacity-consuming phase and releases it for every other phase. It is
// idempotent: a duplicate reserve or an unknown release is the expected
// steady state on repeat reconciles, and a failed lane lookup or a
// not-yet-discovered capacity is skipped rather than failing the
// reconcile — the admission gate still protects new starts.
func (r *CoderRunReconciler) reconcileSlotReservation(ctx context.Context, run *courierv1alpha1.CoderRun) {
	reserver, ok := r.ExternalCapacity.(slotReserver)
	if r.ExternalCapacity == nil || !ok {
		return
	}
	var lane courierv1alpha1.LaneProfile
	if err := r.Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: run.Spec.Lane}, &lane); err != nil {
		return
	}
	capacityID := lane.CapacityIdentity()
	if run.Status.Phase == courierv1alpha1.PhaseClaimed {
		// A Claimed run is still pre-launch, so re-admission is checked
		// atomically like the initial decision: a record-only reserve
		// here would let a run whose reservation was lost (restart)
		// take capacity a Pending run already admitted against.
		if admitter, ok := r.ExternalCapacity.(slotAdmitter); ok {
			if err := admitter.AdmitSlot(capacityID, run.Name); err != nil && !errors.Is(err, extcap.ErrDuplicateReservation) && !errors.Is(err, extcap.ErrNoEngineCapacity) && !errors.Is(err, extcap.ErrCapacityExhausted) {
				log.FromContext(ctx).V(1).Info("slot admission failed", "run", run.Name, "capacityID", capacityID, "error", err.Error())
			}
		} else if err := reserver.ReserveSlot(capacityID, run.Name); err != nil && !errors.Is(err, extcap.ErrDuplicateReservation) && !errors.Is(err, extcap.ErrNoEngineCapacity) {
			log.FromContext(ctx).V(1).Info("slot reservation failed", "run", run.Name, "capacityID", capacityID, "error", err.Error())
		}
		return
	}
	if PhaseConsumesCapacity(run.Status.Phase) {
		// Running runs already launched: restore accounting with a
		// record-only reserve; the start is not re-admitted.
		if err := reserver.ReserveSlot(capacityID, run.Name); err != nil && !errors.Is(err, extcap.ErrDuplicateReservation) && !errors.Is(err, extcap.ErrNoEngineCapacity) {
			log.FromContext(ctx).V(1).Info("slot reservation failed", "run", run.Name, "capacityID", capacityID, "error", err.Error())
		}
		return
	}
	if err := reserver.ReleaseSlot(capacityID, run.Name); err != nil && !errors.Is(err, extcap.ErrUnknownReservation) && !errors.Is(err, extcap.ErrNoEngineCapacity) {
		log.FromContext(ctx).V(1).Info("slot release failed", "run", run.Name, "capacityID", capacityID, "error", err.Error())
	}
}

// releaseSlotReservation drops the run's slot reservation unconditionally.
// releaseClaim uses it because the phase is still Claimed at rollback time,
// so the phase-based reconcile would re-reserve instead.
func (r *CoderRunReconciler) releaseSlotReservation(ctx context.Context, run *courierv1alpha1.CoderRun) {
	reserver, ok := r.ExternalCapacity.(slotReserver)
	if r.ExternalCapacity == nil || !ok {
		return
	}
	var lane courierv1alpha1.LaneProfile
	if err := r.Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: run.Spec.Lane}, &lane); err != nil {
		return
	}
	if err := reserver.ReleaseSlot(lane.CapacityIdentity(), run.Name); err != nil && !errors.Is(err, extcap.ErrUnknownReservation) && !errors.Is(err, extcap.ErrNoEngineCapacity) {
		log.FromContext(ctx).V(1).Info("slot release failed", "run", run.Name, "capacityID", lane.CapacityIdentity(), "error", err.Error())
	}
}

func (r *CoderRunReconciler) releaseClaim(ctx context.Context, run *courierv1alpha1.CoderRun, adapter source.Adapter, item source.WorkItem, cause error) error {
	// Attempt both sides of the rollback even if one fails. Returning the
	// joined error keeps the original launch/branch failure visible while
	// exposing a stranded source claim or status update to the controller.
	r.releaseSlotReservation(ctx, run)
	releaseErr := adapter.Release(ctx, item)
	before := run.DeepCopy()
	run.Status.Phase = courierv1alpha1.PhasePending
	run.Status.Branch = ""
	run.Status.HeadRepo = ""
	run.Status.HeadSHA = ""
	statusErr := r.patchStatus(ctx, before, run)
	return errors.Join(cause, releaseErr, statusErr)
}

// guardClearedForDeletion gates a run delete that bypasses the terminal
// reap: it stages the guard teardown and reports whether the run may be
// deleted now. A run deleted with a live guard cascades through garbage
// collection, which applies no ordering between the guard's ingress policy
// and the guard pod the policy bounds — the pod could serve after its
// boundary is gone. The staged teardown's authoritative absence gate is
// what makes the delete safe, so a pending teardown holds the delete and the
// caller retries on the ordinary workqueue path. A deployment configured
// without guard CIDRs (or a run that never provisioned one) has no guard
// resources, and the teardown returns nil immediately: the delete proceeds
// exactly as it did before the gate existed.
func (r *CoderRunReconciler) guardClearedForDeletion(ctx context.Context, run *courierv1alpha1.CoderRun) (bool, error) {
	if r.GitGuardTeardown == nil {
		return true, nil
	}
	err := r.GitGuardTeardown(ctx, run)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, ErrGuardTeardownPending):
		log.FromContext(ctx).V(1).Info("stale-work delete held until guard teardown observes the guard pod gone", "run", run.Name)
		return false, nil
	default:
		return false, err
	}
}

// abandonCIRepairAttempt ends a repair attempt that was still in flight when
// the run terminalized for a reason the park loop never graded — a permanent
// launch rejection, a missing head, a wedged coordinator, or an ordinary
// path that ended the run outside the loop. The attempt's fence must not
// outlive the run: an unsettled reservation would defer the source's
// hand-out against a run that can never report, so the abandonment is
// recorded on the terminal status write as durable retry intent, and the
// reap gate that blocks deletion while a close is owed covers it like every
// other settlement. Result unsupported names an attempt that ended without
// a documented ending and carries no head — the vocabulary finishCIPark
// records for the non-repushed endings.
//
// A fenced in-flight attempt overwrites a settlement the run already owes:
// the record carries one owed close, and a source grants a later reservation
// only after the earlier outcome committed (a deferral with a held fence
// refuses the next reservation), so the owed record is already moot at the
// source while the live fence is not. An unfenced context is cleared without
// touching an owed close: there is no grant to answer.
func abandonCIRepairAttempt(run *courierv1alpha1.CoderRun) {
	if run.Status.CIRepair == nil {
		return
	}
	if run.Status.CIRepair.FenceToken != "" {
		run.Status.CISettlement = &courierv1alpha1.CISettlement{
			FenceToken:     run.Status.CIRepair.FenceToken,
			IdempotencyKey: ciparkRepairKey(run, run.Status.CIRepair.Attempt),
			Result:         courierv1alpha1.CIParkOutcomeUnsupported,
		}
	}
	run.Status.CIRepair = nil
}

// terminateMissingHead ends a fix-pr run whose pull request head repository is
// gone (a deleted fork). Unlike a transient resolution failure, the condition
// cannot recover by re-claiming, so the claim is released and the run
// terminalizes NeedsHuman rather than cycling claim and release on every
// reconcile. This is the one path where the branch identity is cleared too:
// the head it names no longer exists, and the terminal PR enrichment reads a
// branch to observe, so leaving it set would send a fresh observation at a ref
// that cannot resolve. The cause is handled here, so it is logged and not
// returned as a reconcile error.
func (r *CoderRunReconciler) terminateMissingHead(ctx context.Context, run *courierv1alpha1.CoderRun, cause error) (ctrl.Result, error) {
	log.FromContext(ctx).Info("terminating fix-pr run: pull request head repository is missing",
		"run", run.Name, "branch", run.Status.Branch, "cause", cause.Error())
	adapter, item, err := r.adapterAndWorkItem(run)
	if err != nil {
		return ctrl.Result{}, err
	}
	run.Status.Branch = ""
	run.Status.HeadRepo = ""
	run.Status.HeadSHA = ""
	return r.terminateNeedsHuman(ctx, run, adapter, item, &SecureNeedsHumanError{Reason: "HeadRepositoryGone", Detail: cause.Error()})
}

// secureLaunchFailure handles an error from LaunchSecure. The permanent classes
// launchRejection selects — a rendered pod spec the API server refuses outright,
// a probe pod pinned to a node whose name it does not name, a lane whose sizing
// could never launch, and a contribute run whose own source refuses the
// execution context it stored — terminalize the run, and fence the round first:
// a resumed launch reaches the launcher with a live worker and a credentialed
// broker already provisioned, and a NeedsHuman run is no longer observed and is
// reaped only after its retention window, so a fence deferred past this
// reconcile would leave the untrusted executor running and the broker holding
// credentials for all of it. A ProbeIdentity verdict can only arise on a first
// pass, before any topology pod exists, so its fence is a no-op riding the same
// branch, while a refused contribution context is raised after the worker and
// broker exist and its fence is the real one. A fence
// that fails does not terminalize: the claim is released and the next pass
// retries the fence. Every other error keeps the launch path's transient
// behaviour — the claim is released back to Pending — because a signal that
// clears on a later pass must not strand the run (terminalPreflightVerdict).
//
// A permanent-class verdict that is not one of the terminal classes — the
// broker's named-pod RBAC grant, the operator's own grants, the namespace's
// Pod Security label — is a deployment misconfiguration the operator must fix,
// but a misconfiguration that a later pass may find already repaired. It
// neither terminalizes nor returns to the tight claim/release cycle: the
// durable preflight gate records the failure, and the next attempt waits out
// a bounded, growing delay before it is made. An ordinary error is not
// gated: the design classifies it as transient, and it clears on a later
// pass.
func (r *CoderRunReconciler) secureLaunchFailure(ctx context.Context, run *courierv1alpha1.CoderRun, adapter source.Adapter, item source.WorkItem, err error) (ctrl.Result, error) {
	if permanent := launchRejection(err); permanent != nil {
		if fenceErr := r.Secure.Fence(ctx, run); fenceErr != nil {
			return ctrl.Result{}, r.releaseClaim(ctx, run, adapter, item, fenceErr)
		}
		return r.Secure.transitionNeedsHuman(ctx, run, permanent.Detail)
	}
	var verdict *SecureNeedsHumanError
	if errors.As(err, &verdict) {
		if armErr := r.armPreflightBackoff(ctx, run); armErr != nil {
			// The gate could not be recorded, so the bound this pass
			// wanted does not exist and the run keeps the ordinary requeue.
			// The claim is still owed back to the source, so the rollback
			// proceeds and the write failure rides along with the launch
			// failure rather than stranding the claim.
			return ctrl.Result{}, r.releaseClaim(ctx, run, adapter, item, errors.Join(err, armErr))
		}
	}
	return ctrl.Result{}, r.releaseClaim(ctx, run, adapter, item, err)
}

// terminateNeedsHuman ends a run whose permanent, actionable deployment
// failure requeueing cannot fix — a missing pull request head, a rendered pod
// spec the API server rejects outright. This is the legacy launcher's ending:
// the claim is released and the run terminalizes NeedsHuman naming the cause,
// rather than cycling claim and release on every reconcile. The secure launch
// path terminalizes the same way through transitionNeedsHuman, which records
// its own SecurePreflightFailed condition and settles the claim through the
// terminal lifecycle report; this path carries the cause in the run's terminal
// diagnostic instead. It leaves the run's branch identity untouched, so a
// fix-pr run keeps the head its terminal PR enrichment observes. The cause is
// handled here, so it is logged and not returned as a reconcile error.
func (r *CoderRunReconciler) terminateNeedsHuman(ctx context.Context, run *courierv1alpha1.CoderRun, adapter source.Adapter, item source.WorkItem, cause *SecureNeedsHumanError) (ctrl.Result, error) {
	log.FromContext(ctx).Info("terminating run: permanent deployment failure a human must fix",
		"run", run.Name, "reason", cause.Reason, "cause", cause.Detail)
	releaseErr := adapter.Release(ctx, item)
	terminalResult, terminalErr := r.transitionTerminal(ctx, run, courierv1alpha1.PhaseNeedsHuman, "", terminalLifecycleIntent{error: cause.Detail}, nil)
	return terminalResult, errors.Join(releaseErr, terminalErr)
}

// terminateEscalationBriefRefused ends a run whose claim the source refused
// because the escalation brief delivered with the transferred work could not
// be acknowledged (#1169): the delivering peer keeps the hand-off available
// and refuses any claim that does not echo the exact stored brief, so retrying
// the same claim can never succeed and the run fails terminally with an
// infrastructure-failure diagnostic while the work stays available. The claim
// was refused before any lease or label write, so nothing is held: unlike
// terminateNeedsHuman there is no release to attempt, and the unacquired
// terminalization publishes no lifecycle report — a failed report would fire
// the source's failed-attempt accounting for work that never executed. The
// cause is handled here, so it is logged and not returned as a reconcile error.
func (r *CoderRunReconciler) terminateEscalationBriefRefused(ctx context.Context, run *courierv1alpha1.CoderRun, cause error) (ctrl.Result, error) {
	log.FromContext(ctx).Info("terminating run: source refused the escalation brief acknowledgment",
		"run", run.Name, "cause", cause.Error())
	diagnostic := &courierv1alpha1.TerminalDiagnostic{
		Category:   courierv1alpha1.TerminalDiagnosticCategoryInfrastructureFailure,
		Reason:     boundedDiagnosticReason(cause.Error()),
		ObservedAt: &metav1.Time{Time: r.clock().UTC()},
	}
	return r.transitionTerminal(ctx, run, courierv1alpha1.PhaseFailed, "", terminalLifecycleIntent{error: cause.Error(), diagnostic: diagnostic, unacquired: true}, nil)
}

// terminateStuckTerminatingCollision bounds the stuck-terminating provisioning
// collision (#560). A run-owned coordinator pod whose deletion is in flight
// holds the deterministic slot; while it stays Terminating (finalizer, delayed
// node eviction) the run requeues as provisioning-in-flight forever. Once the
// pod has been terminating longer than the configured grace, the run
// terminalizes NeedsHuman naming the blocking pod, which frees the lane slot
// (terminal phases do not consume admission capacity) and releases the source
// claim through the terminal lifecycle. The pod itself is never deleted here.
func (r *CoderRunReconciler) terminateStuckTerminatingCollision(ctx context.Context, run *courierv1alpha1.CoderRun, adapter source.Adapter, item source.WorkItem, collision *ProvisioningCollisionError) (ctrl.Result, error) {
	grace := r.provisioningCollisionGrace()
	terminating := r.clock().Sub(collision.Since)
	if terminating < grace {
		// Still inside the grace window: the ordinary 5s
		// provisioning-in-flight requeue continues unchanged.
		return ctrl.Result{RequeueAfter: provisioningInFlightRequeueDelay}, nil
	}
	cause := secureNeedsHuman("ProvisioningCollisionStuckTerminating",
		"coordinator pod %s (uid %s) has been Terminating since %s, beyond the %s provisioning-collision grace; the slot is blocked and a human must clear it",
		collision.PodName, collision.PodUID, collision.Since.UTC().Format(time.RFC3339), grace)
	log.FromContext(ctx).Info("terminating run: coordinator pod stuck Terminating beyond provisioning-collision grace",
		"run", run.Name, "pod", collision.PodName, "podUID", collision.PodUID, "terminating", terminating.String(), "grace", grace.String())
	releaseErr := adapter.Release(ctx, item)
	// The cause Detail alone lives only in the pending LifecycleReported
	// message and can be replaced when the report publishes, so the blocking
	// pod's identity rides its own condition in the same status patch.
	intent := terminalLifecycleIntent{error: cause.Detail}
	intent.conditions = []metav1.Condition{{
		Type:               provisioningCollisionCondition,
		Status:             metav1.ConditionTrue,
		Reason:             provisioningCollisionStuckTerminatingReason,
		Message:            fmt.Sprintf("coordinator pod %s (uid %s) stuck Terminating beyond %s provisioning-collision grace", collision.PodName, collision.PodUID, grace),
		LastTransitionTime: metav1.NewTime(r.clock()),
	}}
	terminalResult, terminalErr := r.transitionTerminal(ctx, run, courierv1alpha1.PhaseNeedsHuman, "", intent, nil)
	return terminalResult, errors.Join(releaseErr, terminalErr)
}

// resolveCompleted closes the source work for a Done run and then applies the
// reap policy. A valid done-at marker proves Resolve succeeded on an earlier
// reconcile — Courier writes the marker only afterwards — so a run inside its
// retention window never mutates the source again. A missing or malformed
// marker proves nothing: the source resolve must then succeed before the
// retention clock starts, because a run whose source could not be resolved is
// never reaped. A resolve refused permanently is the one exception: the same
// closed-target or moved-ownership class the lifecycle report settles as
// refused can never succeed on retry, so holding the run retries nothing and
// the clock starts instead (#664).
func (r *CoderRunReconciler) resolveCompleted(ctx context.Context, run *courierv1alpha1.CoderRun) (ctrl.Result, error) {
	// An unfinished teardown — a guard pod still present, or a teardown write
	// that failed outright — holds the reap for the same reason the terminal
	// dispatch does; the resolve below still runs, and the hold's requeue
	// retries the teardown.
	teardownHeld := false
	if r.GitGuardTeardown != nil {
		if err := r.GitGuardTeardown(ctx, run); err != nil {
			teardownHeld = true
			if errors.Is(err, ErrGuardTeardownPending) {
				log.FromContext(ctx).V(1).Info("guard pod still present; holding the Done reap", "run", run.Name)
			} else {
				log.FromContext(ctx).Error(err, "Done legacy git guard teardown failed; holding the reap", "run", run.Name)
			}
		}
	}
	if _, ok := doneAtMarker(run); !ok {
		adapter, item, err := r.adapterAndWorkItem(run)
		if err != nil {
			return ctrl.Result{}, err
		}
		if err := adapter.Resolve(ctx, item); err != nil {
			if !errors.Is(err, source.ErrPermanentRefusal) {
				return ctrl.Result{}, err
			}
			log.FromContext(ctx).Info("source resolve permanently refused; settling the Done run for retention",
				"run", run.Name, "error", err.Error())
		}
		// The marker is stamped at the first settled resolve, not inside the
		// reaper: a reap held on unfinished guard teardown must not
		// re-present the source resolve on every retry pass. The stamp still
		// follows the resolve — #664's resolve-before-clock rule — so a run
		// the source never answered is never reaped.
		if err := r.stampReapMarker(ctx, run, doneAtAnnotation); err != nil {
			return ctrl.Result{}, err
		}
	}
	if teardownHeld {
		log.FromContext(ctx).V(1).Info("reap held until guard teardown observes the guard pod gone", "run", run.Name)
		return ctrl.Result{RequeueAfter: provisioningInFlightRequeueDelay}, nil
	}
	return r.reapDone(ctx, run)
}

func (r *CoderRunReconciler) observeRunning(ctx context.Context, run *courierv1alpha1.CoderRun) (ctrl.Result, error) {
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(run.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	// Soft-stop ingress (#238): before any secure observation, translate the
	// human's annotation into the operator-owned control request. The request
	// is fenced to the live coordinator pod, so a secure control and a legacy
	// coordinator are stamped by the same rule; a cleared or changed value is
	// persisted here, before the reconcile continues.
	if err := r.syncSoftStop(ctx, run, pods.Items); err != nil {
		return ctrl.Result{}, err
	}
	// The secure topology's operator-owned observation runs before the
	// coordinator-termination handler below: a terminated control pod must
	// fence its worker and take the broker down in the same reconcile that
	// terminalizes the run. A terminal run is never relaunched, and an
	// AwaitingReview, HandedOff, or BlockedExternal run is never reaped, so fencing left to a
	// later reconcile could never run at all — the untrusted executor and the
	// credentialed broker would outlive their supervisor indefinitely.
	if r.Secure != nil {
		securePods := make([]corev1.Pod, 0, len(pods.Items))
		for i := range pods.Items {
			if podBelongsToRun(&pods.Items[i], run) {
				securePods = append(securePods, pods.Items[i])
			}
		}
		result, handled, err := r.Secure.ObserveTopology(ctx, run, securePods)
		if err != nil || handled {
			return result, err
		}
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !podBelongsToRun(pod, run) {
			continue
		}
		// The world, not the operator's clock, knows when the coordinator
		// started: record the container's own start time, once, from whatever
		// state the pod is in. Recording a terminated pod's start before
		// transitionTerminal lets the terminal patch pair a RunDuration with
		// it in the same reconcile.
		if run.Status.StartedAt == nil {
			if start := coordinatorContainerStart(pod); !start.IsZero() {
				before := run.DeepCopy()
				run.Status.StartedAt = &metav1.Time{Time: start}
				if run.Status.WaitDuration == "" {
					run.Status.WaitDuration = durationString(start.Sub(run.CreationTimestamp.Time))
				}
				if err := r.patchStatus(ctx, before, run); err != nil {
					return ctrl.Result{}, err
				}
			}
		}
		exitCode, terminationReason, terminationOutcome, terminationSummary, terminated := coordinatorTermination(pod)
		if !terminated {
			continue
		}
		// A coordinator whose deletion is in flight is being deliberately
		// torn down: its recorded exit belongs to that teardown, not to the
		// model's work, and the two are indistinguishable — a wedge-reaped
		// coordinator can carry a cancelled-stream failure exit or even exit
		// 0 inside the shutdown window. Never map it, exactly as
		// topologyBroken, coordinatorPodOf and activeOperationValid treat a
		// terminating pod: checkLiveness re-observes the transition, and the
		// disappearance backstop takes the deferred relaunch charge once the
		// object is provably gone. The mirror case — a meaningful exit
		// followed by deletion of the object (node drain, manual delete) —
		// takes the same pod-loss relaunch by decision: a timestamp ordering
		// test cannot separate the cases, because graceful deletion stamps
		// deletionTimestamp with a value of the request plus the grace
		// period, while the kubelet may end the SIGTERM'd container at any
		// point after the request — a teardown exit can therefore read as
		// finished before the stamp's value. A deleted coordinator is
		// untrusted by construction, and the resumed run re-reads the
		// world. (#369)
		if pod.DeletionTimestamp != nil {
			continue
		}
		// The broker's fenced pre-exit write reaches the API server before the
		// pod's termination is observed, but the two watch streams deliver out
		// of order: this cached run can still predate the write. Re-read through
		// the uncached reader before classifying, exactly as the fenced no-change
		// path refreshes (#720), so the ending settles on the API server's truth
		// — a stale read would park an escalation as an ordinary human decision
		// and publish that report before the record ever arrives (#930).
		live := &courierv1alpha1.CoderRun{}
		if err := r.reader().Get(ctx, client.ObjectKeyFromObject(run), live); err != nil {
			return ctrl.Result{}, err
		}
		// The re-read is by name, not identity: a run deleted and recreated
		// under the same name, one being deleted, or one already out of
		// Running is not the run this observation settled. Re-observe instead
		// of pairing the old incarnation's pod exit with the replacement.
		if live.UID != run.UID || !live.DeletionTimestamp.IsZero() ||
			live.Status.Phase != courierv1alpha1.PhaseRunning {
			return ctrl.Result{RequeueAfter: observationRequeueDelay}, nil
		}
		run = live
		// The trusted native terminal result (#127) classifies the ending when
		// one exists for this incarnation: the persisted status result fenced
		// to this pod's UID, or the pod's own validated termination handoff as
		// the fallback channel. The operator classifies from that evidence —
		// never from the exit code or the model's prose alone — and keeps the
		// legacy exit-code mapping for every run without one. An
		// infrastructure failure never terminalizes here: it is the
		// relaunch/resume case bounded by the crashloop counter (HARNESS.md
		// §8), and the world observation that follows a published handoff
		// stays the only route to a successful AwaitingReview.
		trusted, hasTrusted := trustedNativeResult(run, pod)
		if hasTrusted && trusted.Kind == courierv1alpha1.NativeResultInfrastructureFailed {
			return r.relaunchInfrastructureFailure(ctx, run, pod, trusted)
		}
		// An escalation record fenced to another incarnation belongs to a
		// coordinator whose exit was never observed: this pod's ending
		// supersedes it. The stale record is dropped on its own write, before
		// any phase branching, so every route from here carries a status that
		// describes only the ending this run actually settled — source
		// reporting can never publish a lost pod's lane transfer beside a
		// replacement's ordinary ending (#930).
		if run.Status.Escalation != nil && run.Status.Escalation.CoordinatorPodUID != string(pod.UID) {
			staleEscalation := run.DeepCopy()
			run.Status.Escalation = nil
			if err := r.patchStatusFenced(ctx, staleEscalation, run); err != nil {
				return ctrl.Result{}, err
			}
		}
		phase := phaseForExit(run.Spec.Mode, exitCode, terminationOutcome)
		if hasTrusted {
			phase = phaseForNativeResult(run.Spec.Mode, trusted.Kind)
		}
		// noChangeHold marks the evidence-incomplete resolve-issue no-change
		// ending: terminalized to NeedsHuman, it still owes the source work
		// item an explanation that no PR is coming and why.
		noChangeHold := false
		// A no_change ending of a resolve-issue run is not merely a declared
		// question, whether it arrives as a trusted native result or as the
		// legacy shim's verified exit. When the coordinator's durable close
		// proposal — fenced to this pod's incarnation — is present, the ask is
		// claimed satisfied by existing work, and the conclusion upgrades to
		// AlreadyDone, settling through the source's own evidence-gated close
		// policy. Without that proposal the ending is evidence-incomplete and
		// parks NeedsHuman. It never resolves on the coordinator's word alone,
		// and never to AwaitingReview, which would imply an unverified pull
		// request; the shim records no proposal at all, so its ending always
		// takes the human hold (#720).
		resolveIssueNoChange := run.Spec.Mode == courierv1alpha1.ModeResolveIssue &&
			((hasTrusted && trusted.Kind == courierv1alpha1.NativeResultNoChange) ||
				(!hasTrusted && exitCode == exitDeclaredNoChange))
		if resolveIssueNoChange {
			var grounded bool
			phase, grounded = resolveIssueNoChangePhase(run, string(pod.UID))
			if !grounded {
				// The fenced pre-exit write can outrun this informer's cache;
				// consult the API server before declaring the conclusion
				// evidence-incomplete.
				grounded = r.refreshFencedNoChange(ctx, run, string(pod.UID))
				if grounded {
					phase = courierv1alpha1.PhaseAlreadyDone
				}
			}
			noChangeHold = !grounded
		}
		if phase == courierv1alpha1.PhaseVerifying {
			before := run.DeepCopy()
			run.Status.VerifiedPublicationHead = ""
			if hasTrusted && trusted.Kind == courierv1alpha1.NativeResultPublished {
				run.Status.VerifiedPublicationHead = trusted.PublishedHead
			}
			// Record a declared no_change_needed fix-pr run (exit 3) so its terminal
			// report can say no change was pushed; exit 0 also lands here but may have
			// pushed a fix, so only the declared exit sets the flag.
			// A rebase run that found the branch already current declares
			// no_change the same way (its report must say nothing was pushed);
			// the later AwaitingReview gate stays fix-pr-only, because a
			// current rebase branch is a healthy PR, not unresolved feedback.
			if (run.Spec.Mode == courierv1alpha1.ModeFixPR || run.Spec.Mode == courierv1alpha1.ModeRebase) && (exitCode == exitDeclaredNoChange || (hasTrusted && trusted.Kind == courierv1alpha1.NativeResultNoChange)) {
				run.Status.DeclaredNoChange = true
			}
			run.Status.Phase = courierv1alpha1.PhaseVerifying
			if terminationSummary != nil {
				run.Status.Telemetry = terminationSummary
			}
			if err := r.patchStatusObserved(ctx, before, run); err != nil {
				return ctrl.Result{}, err
			}
			r.emitPhaseTransition(run, courierv1alpha1.PhaseVerifying, map[string]any{"exit_code": exitCode})
			return ctrl.Result{RequeueAfter: observationRequeueDelay}, nil
		}
		// An external-dependency block carries the coordinator's bounded
		// reason into the source report, exactly like a declared question.
		// A no_change_needed fix-pr run no longer terminalizes directly: it
		// is routed to Verifying, which settles it against the world.
		intent := terminalLifecycleIntent{}
		// An escalated ending carries the coordinator's bounded brief for the
		// lane's escalation target (#930). The record is taken whole from the
		// validated handoff and stamped with the incarnation fence and the
		// operator's clock; a lost or invalid handoff record falls back to the
		// fenced record the control persisted before exit, and only a run with
		// no valid record anywhere parks as an ordinary human decision.
		trustedKind := courierv1alpha1.NativeResultKind("")
		if hasTrusted {
			trustedKind = trusted.Kind
		}
		if escalatedEnding(terminationOutcome, trustedKind) {
			grantedTarget := executor.EscalationGrantTarget(pod)
			if message, valid := parseCoordinatorTermination(pod); valid {
				if record := grantedEscalation(message.Escalation, grantedTarget); record != nil {
					record.CoordinatorPodUID = string(pod.UID)
					record.At = metav1.NewTime(r.clock().UTC())
					intent.escalation = record
				}
			}
			// The handoff is the fallback channel for a terminal-result write
			// that never landed (#127); an escalation record rides the same
			// fenced write, so it is the fallback channel for a lost handoff
			// (#930): the record the control persisted before exit is believed
			// when it fences to this very pod and re-validates whole.
			if intent.escalation == nil && run.Status.Escalation != nil &&
				run.Status.Escalation.CoordinatorPodUID == string(pod.UID) {
				if record := grantedEscalation(run.Status.Escalation, grantedTarget); record != nil {
					record.CoordinatorPodUID = string(pod.UID)
					record.At = metav1.NewTime(r.clock().UTC())
					intent.escalation = record
				}
			}
		}
		// A record the ending did not settle — one no channel accepted, or
		// one this pod left before declaring a different outcome — is
		// dropped on its own write before the terminal transition, so the
		// durable status and the report never carry a transfer the lane did
		// not grant.
		if intent.escalation == nil && run.Status.Escalation != nil {
			staleEscalation := run.DeepCopy()
			run.Status.Escalation = nil
			if err := r.patchStatusFenced(ctx, staleEscalation, run); err != nil {
				return ctrl.Result{}, err
			}
		}
		// Workspace-safety evidence is acquired only for the endings whose
		// recovery channel is the fenced capacity path: the confirmed
		// capacity-exhausted handoff, and the exact #455 forge-unavailability
		// pairing (declared blocked_external carried by a validated
		// forge-unavailable handoff category). A task-shaped blocked_external
		// declaration opens nothing here.
		if terminationOutcome == string(executor.OutcomeCapacityExhausted) || (hasTrusted && trusted.Kind == courierv1alpha1.NativeResultCapacityExhausted) || trustedForgeUnavailableHandoff(pod, terminationOutcome) {
			evidenceBefore := run.DeepCopy()
			if r.Secure != nil {
				if message, valid := parseCoordinatorTermination(pod); valid {
					run.Status.WorkspaceSafety = boundedWorkspaceSafety(message.WorkspaceSafety)
				}
			} else {
				safety, pending, err := r.legacyWorkspaceObservation(ctx, run, pod)
				if err != nil {
					return ctrl.Result{}, err
				}
				if pending {
					return ctrl.Result{RequeueAfter: observationRequeueDelay}, nil
				}
				run.Status.WorkspaceSafety = safety
				if safety != nil {
					intent.conditions = append(intent.conditions, legacyObservationCondition(run, metav1.NewTime(r.clock())))
				}
			}
			if !reflect.DeepEqual(evidenceBefore.Status.WorkspaceSafety, run.Status.WorkspaceSafety) {
				if err := r.patchStatus(ctx, evidenceBefore, run); err != nil {
					return ctrl.Result{}, err
				}
			}
		}
		if phase == courierv1alpha1.PhaseBlockedExternal {
			intent.error = terminationReason
		}
		// A no_change ending carries the coordinator's bounded conclusion into
		// the source report: for a grounded AlreadyDone it is the explanation
		// beside the close proposal, and for the evidence-incomplete NeedsHuman
		// fallback — native or legacy shim — it is the reason the human is
		// being asked to review.
		if resolveIssueNoChange {
			if reason := strings.TrimSpace(terminationReason); reason != "" {
				intent.error = reason
			} else {
				intent.error = trusted.Reason
			}
		}
		// A diagnostic explains a non-success ending. Successful handoffs
		// (Verifying, AwaitingReview) carry no failure cause, so they get none.
		// The diagnostic's reason is operator-derived (category + kubelet
		// state); the executor's freeform termination text is intentionally
		// not an input, so a model-controlled needs-decision question or
		// verifier fail-reason cannot land on the durable status.
		if phase == courierv1alpha1.PhaseFailed || phase == courierv1alpha1.PhaseNeedsHuman || phase == courierv1alpha1.PhaseBlockedExternal {
			exit := exitCode
			handoffCategory := coordinatorHandoffCategory(pod)
			handoffValid := coordinatorHandoffValid(pod)
			k8sFailure := kubernetesFailureEvidence(pod, handoffValid)
			// One capture clock: the hint deadline is stamped against the same
			// instant as the diagnostic's ObservedAt, so the two durable
			// timestamps cannot disagree.
			capturedAt := r.clock()
			// A rejected escalation declaration is an ordinary human park: the
			// escalated category is recorded only when the operator accepted
			// the record, so the durable diagnostic agrees with the report
			// (#930 review).
			diagnosticOutcome := terminationOutcome
			diagnosticTrusted := trustedKind
			if intent.escalation == nil {
				if strings.TrimSpace(handoffCategory) == string(courierv1alpha1.TerminalDiagnosticCategoryEscalated) {
					handoffCategory = ""
				}
				if strings.TrimSpace(diagnosticOutcome) == outcomeEscalated {
					diagnosticOutcome = "needs_decision"
				}
				if diagnosticTrusted == courierv1alpha1.NativeResultEscalated {
					diagnosticTrusted = ""
				}
			}
			intent.diagnostic = buildTerminalDiagnostic(capturedAt, &exit, "", diagnosticOutcome, handoffCategory, k8sFailure, pod, diagnosticTrusted)
			// A validated capacity-exhaustion handoff may carry the provider's
			// own quota-reset hint (#866). Only the confirmed exhaustion
			// category persists it, and only as an absolute deadline derived
			// from the operator's capture clock.
			if intent.diagnostic.Category == courierv1alpha1.TerminalDiagnosticCategoryCapacityExhaustion {
				if reset, ok := providerResetDeadline(capturedAt, pod); ok {
					intent.diagnostic.ProviderResetAt = reset
				}
			}
			// A decision or external-blocker ending may carry the executor's
			// bounded notice-delivery receipt (#942). Copy it beside the cause;
			// it never alters the phase, result, or category computed above.
			intent.diagnostic.Notice = coordinatorHandoffNotice(pod)
		}
		if phase == courierv1alpha1.PhaseBlockedExternal && hasTrusted && trusted.Kind == courierv1alpha1.NativeResultCapacityExhausted {
			if result, handled, err := r.maybeEnterCapacityPark(ctx, run, pod, intent); handled {
				return result, err
			}
		}
		result, err := r.transitionTerminal(ctx, run, phase, "", intent, terminationSummary)
		if err == nil && noChangeHold {
			// Best-effort, once per run: the hold's explanation belongs on the
			// source work item, not only on the CoderRun.
			r.commentAlreadyDoneHold(ctx, run)
		}
		return result, err
	}
	result, handled, err := r.checkLiveness(ctx, run, pods.Items)
	if err != nil {
		return ctrl.Result{}, err
	}
	if handled {
		return result, nil
	}
	// Liveness reaps a live pod whose activity went silent, and its requeue
	// (the stuck-terminating and deferred-charge cases) is propagated, not
	// dropped. Pod loss needs no heartbeat at all: there is no pod left to
	// heartbeat from, so the backstop is checked independently of the
	// heartbeat's state — legacy pods never write one. The backstop covers
	// both a missing coordinator and one the cache can only see as an
	// unobservable dead object.
	if result.RequeueAfter > 0 {
		return result, nil
	}
	if coordinator := coordinatorPodOf(pods.Items, run); coordinator == nil || coordinatorPodUnrecoverable(coordinator) {
		return r.observeMissingCoordinator(ctx, run)
	}
	if r.Secure != nil && r.Secure.Config.InstallationTokenMinter != nil {
		// App-mode rotation runs last, after every supervision scan above:
		// a mint or Secret-write failure must never silence the operator's
		// observation of a terminating or wedged run. Its error requeues
		// through backoff and the broker's own expiry margin fails the
		// broker's operations closed in the meantime.
		if err := r.Secure.EnsureInstallationToken(ctx, run); err != nil {
			return ctrl.Result{}, err
		}
		// The healthy settle schedules the next rotation pass at the
		// refresh window; every other return already requeues through its
		// own path and re-ensures on the way back through here.
		return ctrl.Result{RequeueAfter: r.Secure.InstallationTokenRequeueDelay(ctx, run)}, nil
	}
	if r.LegacyGitCredentials != nil {
		// The legacy App-mode counterpart of the secure rotation above, with
		// the same last-runner rule and the same error-backoff contract. Only
		// a coordinator that was rendered with the installation contract has
		// a credential to rotate: a static legacy run settles to the same
		// zero result it always did (#871).
		if coordinator := coordinatorPodOf(pods.Items, run); coordinatorRendersGitInstallation(coordinator) {
			if err := r.LegacyGitCredentials.EnsureInstallationToken(ctx, run); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: r.LegacyGitCredentials.InstallationTokenRequeueDelay(ctx, run)}, nil
		}
	}
	return ctrl.Result{}, nil
}

// maxSoftStopRequestIDLength mirrors the CRD's controlRequest.id maxLength:
// an annotation value beyond it can never be stamped, so ingress skips it
// instead of failing the reconcile.
const maxSoftStopRequestIDLength = 128

// softStopDisarmed reports whether the annotation value id has already been
// served or disarmed and must not stamp again: it is the live record, it was
// acknowledged, or it was disarmed unacknowledged by a torn-down
// incarnation. Re-annotating with a fresh value — or withdrawing the
// annotation and re-adding it — is what re-arms a request.
func softStopDisarmed(run *courierv1alpha1.CoderRun, id string) bool {
	if current := run.Status.ControlRequest; current != nil && current.ID == id {
		return true
	}
	if ack := run.Status.ControlRequestAck; ack != nil && ack.ID == id {
		return true
	}
	if cond := apimeta.FindStatusCondition(run.Status.Conditions, courierv1alpha1.ConditionSoftStopObserved); cond != nil && cond.Message == courierv1alpha1.SoftStopDisarmMessage(id) {
		return true
	}
	return false
}

// syncSoftStop translates the human's soft-stop annotation on a Running run
// into the operator-owned control request and persists the change. A value
// never served or disarmed stamps a fresh request fenced to the live
// coordinator pod and clears any unacknowledged-observation; a cleared
// annotation clears the record, its acknowledgement, and its observation;
// a value already served, acknowledged, or disarmed — or a vanished
// coordinator — leaves the record untouched. It is the sole writer of
// status.controlRequest and never charges or relaunches the run.
func (r *CoderRunReconciler) syncSoftStop(ctx context.Context, run *courierv1alpha1.CoderRun, pods []corev1.Pod) error {
	id := run.Annotations[courierv1alpha1.SoftStopAnnotation]
	if len(id) > maxSoftStopRequestIDLength {
		// The request ID is CRD-bounded; a longer annotation cannot become a
		// record. Skip the stamp rather than failing the reconcile: an
		// invalid human value must not wedge observation or liveness for the
		// run. Correcting the annotation re-arms ingress.
		return nil
	}
	if id == "" {
		if run.Status.ControlRequest == nil && run.Status.ControlRequestAck == nil &&
			apimeta.FindStatusCondition(run.Status.Conditions, courierv1alpha1.ConditionSoftStopObserved) == nil {
			// No stamped request to clear, but a lineage-only observation
			// may still stand: advance its occurrence the same way, so a
			// re-add of the same ID does not resurrect the pre-withdrawal
			// lineage. The withdrawn flag makes the advance once-only.
			if run.Status.LastControlRequestID != "" && !run.Status.LastControlRequestWithdrawn {
				accepted, acceptedAt, acceptedStamped, acceptedSeq, _ := precondition.DecodeAcceptedRequestSequence(run.Annotations[courierv1alpha1.LastControlRequestAnnotation])
				retainedAt, retainedStamped := precondition.DecodeStamp(run.Status.LastControlRequestAt)
				if precondition.NewerRequestIDSequenced(accepted, run.Status.LastControlRequestID, acceptedSeq, run.Status.LastControlRequestSequence, acceptedAt, retainedAt, acceptedStamped, retainedStamped) == run.Status.LastControlRequestID {
					if beforeRV, err := strconv.ParseUint(run.ResourceVersion, 10, 64); err == nil && beforeRV > 0 {
						before := run.DeepCopy()
						run.Status.LastControlRequestAt = precondition.EncodeStamp(r.clock())
						run.Status.LastControlRequestSequence = before.ResourceVersion
						run.Status.LastControlRequestWithdrawn = true
						return r.patchStatusObserved(ctx, before, run)
					}
				}
			}
			return nil
		}
		before := run.DeepCopy()
		// The human withdrew the soft-stop: clear the record, its
		// acknowledgement, and its unacknowledged-observation, so a later
		// value — even a repeat of an old one — is a fresh request.
		run.Status.ControlRequest = nil
		run.Status.ControlRequestAck = nil
		clearSoftStopCondition(run)
		// Advance the retained occurrence across the withdrawal when the
		// retained memory still names the resolved request: a re-add of the
		// same ID then stamps fresh on a generation a confirmation prepared
		// before the withdrawal cannot match. Only a retained memory that
		// currently wins against the last-accepted memory advances, so a
		// newer accepted ID is never overtaken by the withdrawn one.
		if run.Status.LastControlRequestID != "" && !run.Status.LastControlRequestWithdrawn {
			accepted, acceptedAt, acceptedStamped, acceptedSeq, _ := precondition.DecodeAcceptedRequestSequence(run.Annotations[courierv1alpha1.LastControlRequestAnnotation])
			retainedAt, retainedStamped := precondition.DecodeStamp(run.Status.LastControlRequestAt)
			if precondition.NewerRequestIDSequenced(accepted, run.Status.LastControlRequestID, acceptedSeq, run.Status.LastControlRequestSequence, acceptedAt, retainedAt, acceptedStamped, retainedStamped) == run.Status.LastControlRequestID {
				if beforeRV, err := strconv.ParseUint(before.ResourceVersion, 10, 64); err == nil && beforeRV > 0 {
					run.Status.LastControlRequestAt = precondition.EncodeStamp(r.clock())
					run.Status.LastControlRequestSequence = before.ResourceVersion
					run.Status.LastControlRequestWithdrawn = true
				}
			}
		}
		return r.patchStatusObserved(ctx, before, run)
	}
	before := run.DeepCopy()
	// Persist the lineage for accepted annotation changes independently of
	// controller stamping: record the annotation value as the last-seen
	// request ID even when there is no live coordinator to stamp a record
	// for, and even when the value is disarmed. This keeps the action
	// lineage from reverting to an older value (or the no-request digest)
	// across a withdrawal that lands before the controller stamps. The
	// stamp refreshes on every observation that supersedes the API's
	// last-accepted memory, even when the retained ID already names the
	// live value, for the same reason as the retry path: observing the
	// same ID after an acceptance of a different ID proves the live value
	// is newer than that acceptance.
	accepted, acceptedAt, acceptedStamped, acceptedSeq, _ := precondition.DecodeAcceptedRequestSequence(run.Annotations[courierv1alpha1.LastControlRequestAnnotation])
	retainedAt, retainedStamped := precondition.DecodeStamp(run.Status.LastControlRequestAt)
	if run.Status.LastControlRequestID != id ||
		observationSupersedesAccepted(id, accepted, acceptedAt, acceptedStamped, retainedAt, retainedStamped, acceptedSeq, run.Status.LastControlRequestSequence) {
		run.Status.LastControlRequestID = id
		run.Status.LastControlRequestAt = precondition.EncodeStamp(r.clock())
		run.Status.LastControlRequestSequence = before.ResourceVersion
		run.Status.LastControlRequestWithdrawn = false
	} else if run.Status.LastControlRequestWithdrawn {
		run.Status.LastControlRequestWithdrawn = false
	}
	// The patches below that carry the lineage observation are fenced to the
	// resource version that supplied the annotation, as in syncRetry: a
	// concurrent acceptance between the read and the patch rejects them and
	// the error requeues for a fresh read.
	lineageChanged := before.Status.LastControlRequestID != run.Status.LastControlRequestID ||
		before.Status.LastControlRequestAt != run.Status.LastControlRequestAt ||
		before.Status.LastControlRequestSequence != run.Status.LastControlRequestSequence ||
		before.Status.LastControlRequestWithdrawn != run.Status.LastControlRequestWithdrawn
	if softStopDisarmed(run, id) {
		if lineageChanged {
			return r.patchStatusObserved(ctx, before, run)
		}
		return nil
	}
	pod := coordinatorPodOf(pods, run)
	if pod == nil {
		// A request is fenced to one control incarnation; with no live
		// coordinator there is nothing to address it to, so it is not
		// stamped. The lineage is still persisted above.
		if lineageChanged {
			return r.patchStatusObserved(ctx, before, run)
		}
		return nil
	}
	// A new value stamps a fresh request and clears any prior
	// unacknowledged-observation.
	run.Status.ControlRequest = &courierv1alpha1.ControlRequest{
		ID:           id,
		Kind:         courierv1alpha1.ControlRequestSoftStop,
		TargetPodUID: string(pod.UID),
		RequestedAt:  metav1.NewTime(r.clock()),
	}
	clearSoftStopCondition(run)
	return r.patchStatusObserved(ctx, before, run)
}

// clearSoftStopCondition removes the SoftStopObserved condition from a run.
func clearSoftStopCondition(run *courierv1alpha1.CoderRun) {
	apimeta.RemoveStatusCondition(&run.Status.Conditions, courierv1alpha1.ConditionSoftStopObserved)
}

// softStopBeforeRelaunch disarms a run's control request before its control
// incarnation is torn down by a relaunch. A request addressed to the dying
// incarnation is void: the record is cleared so a fresh incarnation starts
// from a clean control state, and the value that was disarmed is remembered
// so the replacement is never handed its predecessor's request. If the named
// incarnation never acknowledged the request, the run records that as a
// SoftStopObserved observation; an acknowledged request is cleared silently,
// its acknowledgement retained as the record of the settled value.
func softStopBeforeRelaunch(run *courierv1alpha1.CoderRun, now time.Time) {
	record := run.Status.ControlRequest
	if record != nil {
		if ack := run.Status.ControlRequestAck; ack == nil || ack.ID != record.ID {
			observeSoftStopDisarm(run, record.ID, now)
		}
		// Only the request is disarmed: an acknowledgement (matching or
		// older) stays as the settled-value memory that keeps a repeated
		// annotation from re-targeting the replacement.
		run.Status.ControlRequest = nil
	}
	// The current annotation names the newest request addressed to the dying
	// incarnation, whether or not the controller projected it: a newer
	// annotation can supersede a projected record before the projection
	// lands, and the record path alone would leave that newer value armed
	// for the replacement. Disarm it after the record so it is the value
	// the observation remembers — the condition carries one value, and the
	// annotation is what syncSoftStop hands the replacement. The disarmed
	// check skips settled and already-remembered values. An oversized value
	// can never become a record and stays inert, as syncSoftStop treats it.
	if id := run.Annotations[courierv1alpha1.SoftStopAnnotation]; id != "" &&
		len(id) <= maxSoftStopRequestIDLength && !softStopDisarmed(run, id) {
		observeSoftStopDisarm(run, id, now)
	}
}

// observeSoftStopDisarm records the fixed unacknowledged observation that
// disarms a request value. syncSoftStop refuses any re-stamp whose value
// matches it, so a torn-down incarnation's request never reaches its
// replacement while the observation stands.
func observeSoftStopDisarm(run *courierv1alpha1.CoderRun, id string, now time.Time) {
	apimeta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
		Type:               courierv1alpha1.ConditionSoftStopObserved,
		Status:             metav1.ConditionTrue,
		Reason:             courierv1alpha1.ConditionReasonUnacknowledged,
		Message:            courierv1alpha1.SoftStopDisarmMessage(id),
		LastTransitionTime: metav1.NewTime(now),
	})
}

// controllerHeadRef reconstructs the run's resolved head identity from its
// status. An empty status.headRepo means a same-repository head: the observer
// treats the base repository as the head repository, which also preserves the
// behavior of runs persisted before head identity was recorded.
func controllerHeadRef(run *courierv1alpha1.CoderRun) HeadRef {
	return HeadRef{Repo: run.Status.HeadRepo, Branch: run.Status.Branch, SHA: run.Status.HeadSHA}
}

func (r *CoderRunReconciler) observeVerifying(ctx context.Context, run *courierv1alpha1.CoderRun) (ctrl.Result, error) {
	if r.Observer == nil {
		return r.transitionTerminal(ctx, run, courierv1alpha1.PhaseNeedsHuman, "", terminalLifecycleIntent{}, nil)
	}
	observation, err := r.Observer.Observe(ctx, run.Spec.Repo, controllerHeadRef(run))
	if err != nil {
		// A posted follow-up's bound governs even a failed observation: a
		// sustained forge outage cannot pin the run past the bound it promised.
		// The ending reports the answer as unverified, not absent: the outage
		// means the controller never read whether the reviewer answered. It is
		// an operational failure, never a human decision (#1225).
		if r.reviewerFollowUpBoundPassed(run) {
			log.FromContext(ctx).V(1).Info("reviewer follow-up bound passed but the forge was unreachable; ending as an operational failure",
				"run", run.Name, "pr", run.Status.PR)
			// Settle the ending's source side before the run ends, as every
			// loop bail-out does (#553): the failed observation grades an
			// in-flight attempt failed-closed and releases any live deferral.
			if _, err := r.abandonCIPark(ctx, run, observation); err != nil {
				return ctrl.Result{}, err
			}
			return r.failNoChangeSettlement(ctx, run, run.Status.PR, fmt.Sprintf("no changes pushed; the reviewer follow-up's %s bound passed, but the forge was unreachable on this wake, so whether the reviewer answered could not be verified", r.reviewerFollowUpBound()))
		}
		if r.noChangeSettleRetryExpired(run) {
			return r.failNoChangeSettleRetryExpired(ctx, run, run.Status.PR, observation)
		}
		return ctrl.Result{RequeueAfter: observationRequeueDelay}, nil
	}
	pr := observation.PR
	state := observeState(observation)
	if state == observationMerged {
		// Someone merged the PR while this run was working: the work shipped.
		// Done resolves the source and applies the reap policy; it is not a
		// case for a human.
		//
		// The merged branch is checked before the park loop runs, so a parked
		// run reaches Done here with its park record and its deferral intact
		// — exactly the shape every loop bail-out hands to the abandon. The
		// deferral must be settled the same way before the run terminalizes:
		// the abandon is a no-op without a park record and a live fence, and
		// it settles the reservation under a live one rather than leaving it
		// stranded against a run that is now Done (#555).
		if _, err := r.abandonCIPark(ctx, run, observation); err != nil {
			return ctrl.Result{}, err
		}
		return r.transitionTerminal(ctx, run, courierv1alpha1.PhaseDone, pr, terminalLifecycleIntent{}, nil)
	}
	// The mechanical-CI park-and-resume policy, when the lane declares one,
	// owns every observation that is not already terminal. It reports
	// handled=false when no policy applies, and the ordinary grading path
	// below is then unchanged.
	handled, result, err := r.observeCIPark(ctx, run, observation)
	if err != nil {
		return ctrl.Result{}, err
	}
	if handled {
		// A CI-park requeue is still a verification wait, so the anchored
		// no-change retry window bounds it too: once the window passes a
		// declared no-change run ends as an operational failure instead of
		// requeueing and holding its source item past the bound (#1159, #1225).
		// A failure settlement awaiting its second observation is exempt,
		// since ending would stop an authorized repair mid-recovery. The
		// exemption reads the settlement's recorded candidate, so a green or
		// pending flap clears it and ends at the window again.
		if run.Status.Phase == courierv1alpha1.PhaseVerifying && r.noChangeSettleRetryExpired(run) &&
			run.Status.FailedCheckFingerprint == "" {
			return r.failNoChangeSettleRetryExpired(ctx, run, observation.PR, observation)
		}
		return result, nil
	}
	if state == observationFailed {
		// Queue-backed fix-pr work has a source-owned retry policy. Keep
		// resolve-issue observers alive so this run can carry the original issue
		// to review after the PR is repaired by a later run.
		if run.Spec.Mode != courierv1alpha1.ModeFixPR {
			fingerprint := checkSetFingerprint(observation)
			settled := fingerprint != "" && fingerprint == run.Status.FailedCheckFingerprint
			before := run.DeepCopy()
			if pr != "" {
				run.Status.PR = pr
			}
			run.Status.CheckFingerprint = ""
			run.Status.FailedCheckFingerprint = fingerprint
			if err := r.patchStatus(ctx, before, run); err != nil {
				return ctrl.Result{}, err
			}
			if settled {
				return r.transitionTerminal(ctx, run, courierv1alpha1.PhaseHandedOff, pr, terminalLifecycleIntent{}, nil)
			}
			return ctrl.Result{RequeueAfter: observationRequeueDelay}, nil
		}
		return r.transitionTerminal(ctx, run, courierv1alpha1.PhaseFailed, pr, terminalLifecycleIntent{ciFailure: true}, nil)
	}
	if state == observationNeedsHuman {
		return r.transitionTerminal(ctx, run, courierv1alpha1.PhaseNeedsHuman, pr, terminalLifecycleIntent{}, nil)
	}
	// status.checkFingerprint is the prior all-green candidate: the identity
	// of the last poll on which every observed check passed. Green settles
	// only onto an identical candidate — two consecutive all-green
	// observations of the same check set. A pending or empty observation
	// clears the candidate, because checks that have not registered yet can
	// still appear at any later poll; a changed identity resets it the same
	// way. A fix-pr red observation is recognized immediately and skips the
	// green settle; a resolve-issue red observation waits for a second
	// consecutive identical fully-failed observation before handing off.
	fingerprint := ""
	if state == observationPassed {
		fingerprint = checkSetFingerprint(observation)
	}
	settled := fingerprint != "" && fingerprint == run.Status.CheckFingerprint
	before := run.DeepCopy()
	if pr != "" {
		run.Status.PR = pr
	}
	run.Status.CheckFingerprint = fingerprint
	run.Status.FailedCheckFingerprint = ""
	if err := r.patchStatus(ctx, before, run); err != nil {
		return ctrl.Result{}, err
	}
	if settled {
		// Green CI does not prove queued review feedback was addressed. A
		// no-change attempt on an open PR settles only on an evidence-gated
		// reading of the forge review state; everything else waits (#1025).
		if run.Status.DeclaredNoChange && run.Spec.Mode == courierv1alpha1.ModeFixPR {
			return r.settleDeclaredNoChange(ctx, run, pr, observation.Head)
		}
		return r.transitionTerminal(ctx, run, courierv1alpha1.PhaseAwaitingReview, pr, terminalLifecycleIntent{}, nil)
	}
	// A run holding a posted reviewer follow-up decides its wall-clock bound
	// on every wake, not only on a settled-green one: a check set that never
	// settles green delays this wake's decision, never the ending the bound
	// promised (#1118).
	if r.reviewerFollowUpBoundPassed(run) {
		return r.failReviewerFollowUpExpired(ctx, run, pr)
	}
	// The anchored no-change retry window bounds every verification wait,
	// not only the retry-read path.
	if r.noChangeSettleRetryExpired(run) {
		return r.failNoChangeSettleRetryExpired(ctx, run, pr, observation)
	}
	return ctrl.Result{RequeueAfter: observationRequeueDelay}, nil
}

// settleDeclaredNoChange settles a declared no-change fix-pr run only on a
// positive, evidence-gated reading of the forge review state at the observed
// head (#1025). A reading that is not a verified resolution is never a human
// decision (#1225): standing actionable feedback is reported as unresolved
// work and the item returns to the source's queue for repair under its own
// attempt policy, a forge state that could not be read is an operational
// failure, and an unchanged attempt is no progress — NeedsHuman stays reserved
// for an explicit question that requires an operator. A read that never
// completed transiently holds the run in its existing verification wait
// instead: the coordinator exited before Verifying, which reserves no worker
// capacity, so every wake retries the forge read alone and publishes nothing
// until fresh evidence decides. That retry is bounded by a wall-clock window
// anchored on the first incomplete read: a window that passes without a
// completed read ends as an operational failure, so an endpoint that stays
// unavailable cannot pin a non-terminal run — and its source item —
// indefinitely. One reading is not settled directly: the #1118 shape —
// comment-only reviewer questions the run's author answered without a push —
// takes the run's one bounded reviewer follow-up first, and the wait's every
// wake is decided by this same gate.
func (r *CoderRunReconciler) settleDeclaredNoChange(ctx context.Context, run *courierv1alpha1.CoderRun, pr string, headSHA string) (ctrl.Result, error) {
	if run.Status.ReviewerFollowUp != nil {
		return r.observeReviewerFollowUp(ctx, run, pr, headSHA)
	}
	evidence, readErr := r.readNoChangeEvidence(ctx, run, pr, headSHA)
	if readErr != nil && forge.IsTransientAvailability(readErr) {
		// A read that never completed observed nothing, so this wake retries
		// the read alone: no report publishes and no attempt replays. The
		// retry is bounded — the first incomplete read anchors a wall-clock
		// window, and a window that passes without a completed read ends as
		// an operational failure instead of pinning a non-terminal run
		// indefinitely.
		now := r.clock()
		if run.Status.NoChangeSettleRetrySince == nil {
			before := run.DeepCopy()
			run.Status.NoChangeSettleRetrySince = &metav1.Time{Time: now.UTC()}
			if err := r.patchStatus(ctx, before, run); err != nil {
				return ctrl.Result{}, err
			}
			log.FromContext(ctx).V(1).Info("no-change settlement could not read the forge review state; anchoring the bounded verification retry",
				"run", run.Name, "pr", pr, "error", readErr.Error(), "bound", noChangeSettleRetryBound.String())
			return ctrl.Result{RequeueAfter: observationRequeueDelay}, nil
		}
		if !now.Before(run.Status.NoChangeSettleRetrySince.Time.Add(noChangeSettleRetryBound)) {
			log.FromContext(ctx).V(1).Info("no-change settlement retry window exhausted without a completed read; ending as an operational failure",
				"run", run.Name, "pr", pr, "error", readErr.Error())
			return r.failNoChangeSettlement(ctx, run, pr, fmt.Sprintf("no changes pushed; the forge review evidence could not be read within the %s retry window, so resolution is not verified", noChangeSettleRetryBound))
		}
		log.FromContext(ctx).V(1).Info("no-change settlement could not read the forge review state; keeping the bounded verification wait",
			"run", run.Name, "pr", pr, "error", readErr.Error())
		return ctrl.Result{RequeueAfter: observationRequeueDelay}, nil
	}
	if readErr != nil {
		// A read that could not be taken at all is an operational failure,
		// never a human decision: the item returns to the source's queue
		// under its own attempt policy (#1225).
		log.FromContext(ctx).V(1).Info("no-change settlement could not read the forge review state; ending as an operational failure",
			"run", run.Name, "pr", pr, "error", readErr.Error())
		return r.failNoChangeSettlement(ctx, run, pr, "no changes pushed; the forge review evidence could not be read, so resolution is not verified")
	}
	switch evidence.Verdict {
	case PRFeedbackResolved:
		return r.settleNoChangeResolved(ctx, run, pr, headSHA, evidence)
	case PRFeedbackAnsweredQuestions:
		if evidence.ReviewerFollowUpPosted {
			// The forge already carries this round's notice: a fresh
			// attempt must not post it again. The durable guard is the
			// notice itself, since a reissued run holds no status record.
			log.FromContext(ctx).V(1).Info("answered no-change round already carries a reviewer follow-up notice; ending as no progress",
				"run", run.Name, "pr", pr)
			return r.failNoChangeSettlement(ctx, run, pr, "no changes pushed; the reviewer follow-up for these questions was already posted, so the round is not handed back again")
		}
		return r.startReviewerFollowUp(ctx, run, pr, headSHA, evidence)
	case PRFeedbackUnresolved:
		// Standing actionable feedback is unresolved work, not a decision:
		// report it with its bounded reading and return the item to the
		// source's queue for repair under its own attempt policy, never an
		// already-addressed claim (#1225).
		log.FromContext(ctx).V(1).Info("no-change settlement reports standing feedback as unresolved work; returning the item for repair",
			"run", run.Name, "pr", pr)
		return r.failNoChangeSettlement(ctx, run, pr, fmt.Sprintf("no changes pushed; %s; the queued feedback is unresolved work and the item is returned for repair, not resolved", evidence.Evidence))
	default:
		// An unchanged attempt that established no resolution is no progress,
		// not a human decision (#1225).
		log.FromContext(ctx).V(1).Info("no-change settlement established no resolution; ending as no progress",
			"run", run.Name, "pr", pr, "verdict", string(evidence.Verdict))
		return r.failNoChangeSettlement(ctx, run, pr, "no changes pushed; forge review evidence establishes no resolution, so the attempt made no progress")
	}
}

// failNoChangeSettlement ends a declared no-change settlement as an
// operational failure or no progress (#1225): the run terminalizes Failed and
// the source receives the failed result with the bounded reason, so the item
// stays active and the source's own attempt policy governs any repair re-issue.
// NeedsHuman stays reserved for an explicit question that requires an operator.
func (r *CoderRunReconciler) failNoChangeSettlement(ctx context.Context, run *courierv1alpha1.CoderRun, pr string, reason string) (ctrl.Result, error) {
	return r.transitionTerminal(ctx, run, courierv1alpha1.PhaseFailed, pr, terminalLifecycleIntent{
		noChangeFailure: reason,
	}, nil)
}

// noChangeSettleRetryExpired reports whether the anchored verification retry
// window passed without a completed settlement. A started follow-up ended the
// retry wait with its completed read, so the follow-up's own bound governs.
func (r *CoderRunReconciler) noChangeSettleRetryExpired(run *courierv1alpha1.CoderRun) bool {
	if run.Status.NoChangeSettleRetrySince == nil || run.Status.ReviewerFollowUp != nil {
		return false
	}
	return !r.clock().Before(run.Status.NoChangeSettleRetrySince.Time.Add(noChangeSettleRetryBound))
}

// failNoChangeSettleRetryExpired ends a run whose bounded verification retry
// window passed without a completed settlement: the waits that only requeue —
// pending checks, failed observations — are bounded by the same window, so
// the run cannot stay an active owner past its budget. The ending is an
// operational failure, never a human decision (#1225): the item returns to the
// source's queue under its own attempt policy.
//
// The ending's source-side liability is settled before the run ends, exactly as
// the loop's other endings and bail-outs do: an established deferral is
// released first, so the source is never left deferred against an opportunity
// that is already over.
func (r *CoderRunReconciler) failNoChangeSettleRetryExpired(ctx context.Context, run *courierv1alpha1.CoderRun, pr string, observation PRObservation) (ctrl.Result, error) {
	log.FromContext(ctx).V(1).Info("no-change settlement retry window exhausted without a completed settlement; ending as an operational failure",
		"run", run.Name, "pr", pr)
	if _, err := r.abandonCIPark(ctx, run, observation); err != nil {
		return ctrl.Result{}, err
	}
	return r.failNoChangeSettlement(ctx, run, pr, fmt.Sprintf("no changes pushed; the bounded %s verification retry window expired before the settlement completed, so resolution is not verified", noChangeSettleRetryBound))
}

// settleNoChangeResolved settles the already-addressed outcome on a positive
// resolved reading: the run reaches AwaitingReview and the source receives the
// bounded evidence, never a push claim (#1025). The human head-approval gate
// behind this reading is unchanged by the #1118 follow-up route.
func (r *CoderRunReconciler) settleNoChangeResolved(ctx context.Context, run *courierv1alpha1.CoderRun, pr string, headSHA string, evidence PRFeedbackEvidence) (ctrl.Result, error) {
	return r.transitionTerminal(ctx, run, courierv1alpha1.PhaseAwaitingReview, pr, terminalLifecycleIntent{
		alreadyAddressed:   true,
		evidence:           evidence.Evidence,
		noChangeSettleHead: headSHA,
	}, nil)
}

// startReviewerFollowUp posts the one bounded reviewer follow-up for an
// answered no-change round (#1118) and holds the run in its verification wait.
// The durable record is written before the post, so the notice can never post
// twice: a failed status patch leaves nothing posted, and a controller restart
// after the record resumes the same wait instead of posting again. If the
// record lands and the post is then lost, the recorded wait expires to the
// operational ending rather than risk a second notice. Every failure — no
// configured channel or a refused post — ends as an operational failure
// instead of replaying: one generation, no retry loop, and never a human
// decision (#1225).
func (r *CoderRunReconciler) startReviewerFollowUp(ctx context.Context, run *courierv1alpha1.CoderRun, pr string, headSHA string, evidence PRFeedbackEvidence) (ctrl.Result, error) {
	number, err := strconv.Atoi(strings.TrimSpace(pr))
	if r.ReviewerFollowUp == nil || err != nil || number <= 0 {
		log.FromContext(ctx).V(1).Info("answered no-change round has no reviewer follow-up channel; ending as an operational failure",
			"run", run.Name)
		return r.failNoChangeSettlement(ctx, run, pr, "no changes pushed; the reviewer follow-up channel is not configured, so the answered questions cannot be handed back")
	}
	before := run.DeepCopy()
	run.Status.ReviewerFollowUp = &courierv1alpha1.ReviewerFollowUpRecord{
		At:      metav1.NewTime(r.clock().UTC()),
		HeadSHA: headSHA,
	}
	if err := r.patchStatus(ctx, before, run); err != nil {
		return ctrl.Result{}, err
	}
	body := reviewerFollowUpNotice(forge.StatusNoticeBinding{
		Type:  forge.StatusNoticeTypeReviewerFollowUp,
		RunID: run.Name,
		Repo:  run.Spec.Repo,
		Ref:   number,
		Head:  headSHA,
		At:    run.Status.ReviewerFollowUp.At.Time.UTC().Format(time.RFC3339),
	}, evidence, r.reviewerFollowUpBound())
	if err := r.ReviewerFollowUp.PostReviewerFollowUp(ctx, run.Spec.Repo, number, body); err != nil {
		log.FromContext(ctx).V(1).Info("reviewer follow-up post failed; ending as an operational failure",
			"run", run.Name, "pr", pr, "error", err.Error())
		return r.failNoChangeSettlement(ctx, run, pr, "no changes pushed; the reviewer follow-up notice could not be posted, so the answered questions were not handed back")
	}
	log.FromContext(ctx).V(1).Info("answered no-change questions handed back to the reviewer; bounded follow-up wait started",
		"run", run.Name, "pr", pr, "bound", r.reviewerFollowUpBound().String())
	return ctrl.Result{RequeueAfter: reviewerFollowUpRequeueDelay}, nil
}

// observeReviewerFollowUp decides one wake of the bounded reviewer follow-up
// wait (#1118). The wait re-reads the forge review state as fresh evidence on
// every wake and applies the same settlement gate: a resolved reading settles
// the already-addressed outcome — even one that lands after the bound —; a
// still-answered round keeps waiting until the bound passes; and every other
// outcome ends as an operational failure or no progress, never a human
// decision (#1225). A read that never completed while the bound remains keeps
// the existing wait — the wake reposts nothing, starts no second generation,
// and launches no worker — and ends only once the window is exhausted. The
// follow-up is one generation, and no loop follows the ending.
func (r *CoderRunReconciler) observeReviewerFollowUp(ctx context.Context, run *courierv1alpha1.CoderRun, pr string, headSHA string) (ctrl.Result, error) {
	evidence, readErr := r.readNoChangeEvidence(ctx, run, pr, headSHA)
	switch {
	case readErr != nil:
		// A read that never completed observed nothing: it proves neither a
		// resolution nor an answer. Keep the wait this generation already
		// holds while the bound remains; only a permanent failure or an
		// exhausted window ends the wait.
		if forge.IsTransientAvailability(readErr) && !r.reviewerFollowUpBoundPassed(run) {
			log.FromContext(ctx).V(1).Info("reviewer follow-up wake could not read the forge review state; keeping the bounded wait",
				"run", run.Name, "pr", pr, "error", readErr.Error())
			return ctrl.Result{RequeueAfter: reviewerFollowUpRequeueDelay}, nil
		}
		log.FromContext(ctx).V(1).Info("reviewer follow-up wake could not read the forge review state; ending as an operational failure",
			"run", run.Name, "pr", pr, "error", readErr.Error())
		return r.failNoChangeSettlement(ctx, run, pr, "no changes pushed; the forge review evidence could not be read, so resolution is not verified")
	case evidence.Verdict == PRFeedbackResolved:
		return r.settleNoChangeResolved(ctx, run, pr, headSHA, evidence)
	case evidence.Verdict == PRFeedbackAnsweredQuestions:
		if r.reviewerFollowUpBoundPassed(run) {
			return r.failReviewerFollowUpExpired(ctx, run, pr)
		}
		// The reviewer has not answered yet: keep the bounded wait.
		return ctrl.Result{RequeueAfter: reviewerFollowUpRequeueDelay}, nil
	default:
		log.FromContext(ctx).V(1).Info("reviewer follow-up wake read a non-settling state; ending as no progress",
			"run", run.Name, "pr", pr, "verdict", string(evidence.Verdict))
		return r.failNoChangeSettlement(ctx, run, pr, "no changes pushed; forge review evidence does not confirm the queued feedback is resolved")
	}
}

// reviewerFollowUpBoundPassed reports whether a posted reviewer follow-up's
// wait bound has elapsed (#1118).
func (r *CoderRunReconciler) reviewerFollowUpBoundPassed(run *courierv1alpha1.CoderRun) bool {
	return run.Status.ReviewerFollowUp != nil &&
		!r.clock().Before(run.Status.ReviewerFollowUp.At.Time.Add(r.reviewerFollowUpBound()))
}

// failReviewerFollowUpExpired ends a run whose reviewer follow-up wait passed
// its bound without a settling reading (#1118): the reviewer never answered, so
// the open questions remain unresolved work and the item returns to the
// source's queue for repair under its own attempt policy — never a human
// decision (#1225).
func (r *CoderRunReconciler) failReviewerFollowUpExpired(ctx context.Context, run *courierv1alpha1.CoderRun, pr string) (ctrl.Result, error) {
	log.FromContext(ctx).V(1).Info("reviewer follow-up bound passed without an answer; ending as no progress",
		"run", run.Name, "pr", pr)
	return r.failNoChangeSettlement(ctx, run, pr, fmt.Sprintf("no changes pushed; the reviewer did not answer the bounded follow-up within %s, so the questions remain open", r.reviewerFollowUpBound()))
}

// reviewerFollowUpBound returns the configured reviewer follow-up wait bound.
// Zero falls back to the package default (#1118).
func (r *CoderRunReconciler) reviewerFollowUpBound() time.Duration {
	if r.ReviewerFollowUpBound > 0 {
		return r.ReviewerFollowUpBound
	}
	return defaultReviewerFollowUpBound
}

// readNoChangeEvidence reads the forge review state for a declared no-change
// attempt. A non-nil error means the reading could not be taken at all — no
// resolver, an unparseable PR identity, or a failed read — so the caller fails
// closed rather than infer a verdict. When the read never completed
// (forge.IsTransientAvailability) the world was never observed: the waits that
// only retry this read re-offer it — the first settle under its bounded
// window, the bounded follow-up under its bound, the durable report retry
// under its cadence — while a permanent failure ends the run as an
// operational failure (#1225). The reading carries the run's trusted notice
// context (#1206), so its verified reviewer follow-up is not participant feedback.
func (r *CoderRunReconciler) readNoChangeEvidence(ctx context.Context, run *courierv1alpha1.CoderRun, pr string, headSHA string) (PRFeedbackEvidence, error) {
	if r.PRFeedback == nil {
		return PRFeedbackEvidence{}, errors.New("no pull-request feedback resolver is configured")
	}
	number, err := strconv.Atoi(strings.TrimSpace(pr))
	if err != nil || number <= 0 {
		return PRFeedbackEvidence{}, fmt.Errorf("invalid pull request reference %q", pr)
	}
	notices := r.noChangeNoticeContext(ctx, run, number)
	evidence, err := r.PRFeedback.PRFeedback(ctx, run.Spec.Repo, number, headSHA, notices)
	if err != nil {
		log.FromContext(ctx).V(1).Info("no-change feedback evidence unavailable; failing closed",
			"run", run.Name, "error", err.Error())
		return PRFeedbackEvidence{}, err
	}
	return evidence, nil
}

// noChangeNoticeContext assembles the trusted publication context a no-change
// reading applies to its own status notices (#1206): the run's recorded
// reviewer follow-up generation and head, and the posting credential's own
// authenticated publisher. A run without a recorded follow-up, a deployment
// without a follow-up channel, or a publisher the posting credential cannot
// resolve yields an empty or partial context, and the reading exempts nothing
// — every newer comment keeps standing as feedback.
func (r *CoderRunReconciler) noChangeNoticeContext(ctx context.Context, run *courierv1alpha1.CoderRun, ref int) PRFeedbackNotices {
	record := run.Status.ReviewerFollowUp
	if record == nil || r.ReviewerFollowUp == nil {
		return PRFeedbackNotices{}
	}
	notices := PRFeedbackNotices{
		RunID:        run.Name,
		Ref:          ref,
		FollowUpAt:   record.At.Time.UTC().Format(time.RFC3339),
		FollowUpHead: strings.TrimSpace(record.HeadSHA),
	}
	publisher, ok := r.ReviewerFollowUp.(ReviewerFollowUpPublisher)
	if !ok {
		return notices
	}
	login, err := publisher.FollowUpPublisher(ctx, run.Spec.Repo)
	if err != nil {
		log.FromContext(ctx).V(1).Info("reviewer follow-up publisher identity unresolved; no notice will be exempted",
			"run", run.Name, "error", err.Error())
		return notices
	}
	notices.Publisher = strings.TrimSpace(login)
	return notices
}

// enrichTerminalPR best-effort refreshes the observed PR for a run that
// reaches a NeedsHuman or Failed terminal state without passing through
// Verifying, so a PR the coordinator opened is still published. It never
// changes the run's phase and never blocks terminalization: with no observer,
// no resolved branch, or an observation error it returns the run's
// best-known PR, preserving any already-recorded value.
func (r *CoderRunReconciler) enrichTerminalPR(ctx context.Context, run *courierv1alpha1.CoderRun) string {
	pr := run.Status.PR
	if r.Observer == nil || run.Status.Branch == "" {
		return pr
	}
	observation, err := r.Observer.Observe(ctx, run.Spec.Repo, controllerHeadRef(run))
	if err != nil {
		log.FromContext(ctx).V(1).Info("terminal PR enrichment skipped; observation failed",
			"repo", run.Spec.Repo, "branch", run.Status.Branch, "pr", pr, "error", err.Error())
		return pr
	}
	if observation.PR == "" {
		return pr
	}
	return observation.PR
}

func (r *CoderRunReconciler) transitionTerminal(ctx context.Context, run *courierv1alpha1.CoderRun, phase courierv1alpha1.Phase, pr string, intent terminalLifecycleIntent, telemetry *courierv1alpha1.RunTelemetry) (ctrl.Result, error) {
	if phase == courierv1alpha1.PhaseNeedsHuman || phase == courierv1alpha1.PhaseFailed || phase == courierv1alpha1.PhaseBlockedExternal {
		if pr == "" {
			pr = r.enrichTerminalPR(ctx, run)
		}
	}
	adapter, item, err := r.adapterAndWorkItem(run)
	if err != nil {
		return ctrl.Result{}, err
	}
	phaseChanged := run.Status.Phase != phase
	// FinishedAt is set once, on the run's first terminal transition, so its
	// absence marks this reconcile as the one that records the run's metrics.
	firstTerminal := run.Status.FinishedAt == nil
	before := run.DeepCopy()
	// Record the head the settlement's evidence reading observed so a delayed
	// report retry re-reads the forge against the certified head, not the
	// claim-time head. Set after the before-copy so the status patch carries it.
	if intent.noChangeSettleHead != "" {
		run.Status.NoChangeSettleHeadSHA = intent.noChangeSettleHead
	}
	// The run's control request is void once it is torn down: clear it and its
	// acknowledgement so the terminal state carries no live request (#238).
	run.Status.ControlRequest = nil
	run.Status.ControlRequestAck = nil
	// A repair attempt still in flight is abandoned, not left dangling: its
	// fence is settled as unsupported on this same write so the source stops
	// deferring against a run that can never report (#547).
	abandonCIRepairAttempt(run)
	run.Status.Phase = phase
	if pr != "" {
		run.Status.PR = pr
	}
	if telemetry != nil {
		run.Status.Telemetry = telemetry
	}
	// The escalation record of an escalated ending (#930) is written once, in
	// this same status patch as the terminal phase. The operator-stamped
	// record wins even when the control's fenced pre-exit write already
	// landed: At is when the operator recorded the escalation, and the
	// operator re-stamps the fence and clock on the record it believes.
	if intent.escalation != nil {
		run.Status.Escalation = intent.escalation
	}
	if phaseChanged {
		// finishedAt marks when the run's own execution ended: it is
		// recorded on every terminal transition, set-once, so a later
		// merge-confirmed Done (#250) never moves it.
		if run.Status.FinishedAt == nil {
			run.Status.FinishedAt = &metav1.Time{Time: r.clock().UTC()}
			if run.Status.StartedAt != nil && run.Status.RunDuration == "" {
				run.Status.RunDuration = durationString(run.Status.FinishedAt.Time.Sub(run.Status.StartedAt.Time))
			}
		}
		if intent.diagnostic != nil && run.Status.TerminalDiagnostic == nil {
			run.Status.TerminalDiagnostic = intent.diagnostic
		}
		// Caller-supplied conditions land in the same status patch as the phase
		// change, so the recorded reason for the transition is never split from
		// it across a failed write.
		for _, cond := range intent.conditions {
			apimeta.SetStatusCondition(&run.Status.Conditions, cond)
		}
		// Persist report intent with the phase so retries can reproduce the same
		// lifecycle without extending the CRD status schema. An unacquired
		// terminalization settles NotRequired in the same patch instead: no
		// report is owed, and a crash can never re-arm the report path.
		if intent.unacquired {
			r.setLifecycleReport(run, true, lifecycleReportNotRequiredReason, lifecycleReportNotRequiredMessage)
		} else {
			r.setLifecycleReport(run, false, pendingLifecycleReason(intent), pendingLifecycleMessage(intent))
		}
	}
	// Write the terminal phase first so the run stops holding lane capacity
	// regardless of whether the source lifecycle report below succeeds. The
	// run's own terminalization must never depend on the source.
	if run.Status.Phase != before.Status.Phase || run.Status.PR != before.Status.PR || run.Status.NoChangeSettleHeadSHA != before.Status.NoChangeSettleHeadSHA || !reflect.DeepEqual(run.Status.Telemetry, before.Status.Telemetry) || !reflect.DeepEqual(run.Status.TerminalDiagnostic, before.Status.TerminalDiagnostic) || !reflect.DeepEqual(run.Status.ControlRequest, before.Status.ControlRequest) || !reflect.DeepEqual(run.Status.ControlRequestAck, before.Status.ControlRequestAck) || !reflect.DeepEqual(run.Status.WorkspaceSafety, before.Status.WorkspaceSafety) || !reflect.DeepEqual(run.Status.Escalation, before.Status.Escalation) || !reflect.DeepEqual(run.Status.Conditions, before.Status.Conditions) || !reflect.DeepEqual(run.Status.CapacityPark, before.Status.CapacityPark) || !reflect.DeepEqual(run.Status.CIRepair, before.Status.CIRepair) || !reflect.DeepEqual(run.Status.CISettlement, before.Status.CISettlement) {
		// The settlement write is fenced to the observed run incarnation: a
		// run replaced while the ending is classified never receives it.
		if err := r.patchStatusFenced(ctx, before, run); err != nil {
			return ctrl.Result{}, err
		}
	}
	if run.Status.Phase != before.Status.Phase {
		r.emitPhaseTransition(run, phase, map[string]any{"branch": run.Status.Branch, "pr": run.Status.PR})
	}
	if !phaseChanged {
		// Already in this terminal phase; the lifecycle was published (or
		// dropped) on the reconcile that entered it.
		return ctrl.Result{}, nil
	}
	// The run's metrics are recorded once, on its first terminal transition.
	// A later transition that corrects the ending — a confirmed merge
	// settling AwaitingReview as Done (#250) — must not count the same run
	// twice.
	if firstTerminal {
		r.metrics().ObserveTerminal(run)
		r.metrics().ObserveTerminalDiagnostic(run)
	}
	if intent.unacquired {
		// The source refused the claim before it acquired any lease: there is
		// no execution to report, and a failed report would fire the source's
		// failed-attempt accounting for work that never ran (#1169 review).
		return ctrl.Result{}, nil
	}
	return r.publishTerminalLifecycle(ctx, run, adapter, item, phase, intent)
}

// pendingLifecycleReason stores retry intent in the standard condition reason;
// its message preserves a coordinator explanation across report retries.
func pendingLifecycleReason(intent terminalLifecycleIntent) string {
	if intent.alreadyAddressed {
		return lifecycleReportPendingAlreadyAddressedReason
	}
	if intent.noChangeFailure != "" {
		return lifecycleReportPendingNoChangeFailureReason
	}
	if intent.ciFailure {
		return lifecycleReportPendingExternalVerificationFailureReason
	}
	if intent.skipPRFixQueueMark {
		return lifecycleReportPendingBlockedReportParksPRFixReason
	}
	if intent.error != "" {
		return lifecycleReportPendingWithErrorReason
	}
	return lifecycleReportPendingReason
}

// pendingLifecycleMessage is the condition message that reproduces a
// pending report: the bounded evidence for an already-addressed
// settlement, the bounded no-change failure reason otherwise, or the report
// error.
func pendingLifecycleMessage(intent terminalLifecycleIntent) string {
	if intent.alreadyAddressed {
		return intent.evidence
	}
	if intent.noChangeFailure != "" {
		return intent.noChangeFailure
	}
	return intent.error
}

func pendingLifecycleIntent(run *courierv1alpha1.CoderRun) terminalLifecycleIntent {
	cond := apimeta.FindStatusCondition(run.Status.Conditions, lifecycleReportedCondition)
	if cond == nil || cond.Status != metav1.ConditionFalse {
		return terminalLifecycleIntent{}
	}
	if cond.Reason == lifecycleReportPendingAlreadyAddressedReason {
		return terminalLifecycleIntent{alreadyAddressed: true, evidence: cond.Message}
	}
	if cond.Reason == lifecycleReportPendingNoChangeFailureReason {
		return terminalLifecycleIntent{noChangeFailure: cond.Message}
	}
	return terminalLifecycleIntent{
		skipPRFixQueueMark: cond.Reason == lifecycleReportPendingBlockedReportParksPRFixReason,
		ciFailure:          cond.Reason == lifecycleReportPendingExternalVerificationFailureReason,
		error:              cond.Message,
		// The durable diagnostic rides the report intent, so a retried
		// report reproduces the same disposition and diagnostic.
		diagnostic: run.Status.TerminalDiagnostic,
	}
}

// publishTerminalLifecycle reports the terminal lifecycle to the source and
// records the outcome on the run's LifecycleReported condition. The run is
// already in its terminal phase, so no outcome here blocks terminalization.
// A superseded rejection means this attempt was replaced by a newer generation
// of the same work: the report is dropped, not retried. A permanent refusal
// means the source rejected the report for a durable reason: the report
// settles as refused, not retried. A transient failure leaves a pending
// report that a later reconcile retries; the source's idempotency key makes
// the retry safe. The run itself is never held by the report.
func (r *CoderRunReconciler) publishTerminalLifecycle(ctx context.Context, run *courierv1alpha1.CoderRun, adapter source.Adapter, item source.WorkItem, phase courierv1alpha1.Phase, intent terminalLifecycleIntent) (ctrl.Result, error) {
	// An already-done conclusion settles through the source's own
	// evidence-gated close policy, never through the ordinary lifecycle report.
	// The close proposal is re-derived from the durable, incarnation-fenced
	// status record, and the source's resolution — not the operator's — decides
	// whether the work item closes.
	if phase == courierv1alpha1.PhaseAlreadyDone {
		return r.settleAlreadyDoneClose(ctx, run, adapter, item, intent)
	}
	err := r.publishSourceLifecycle(ctx, run, adapter, item, phase, intent)
	retryToken := run.Status.LifecycleReportActiveRetryToken
	if retryToken == "" && lifecycleReportUnsupported(run) && lifecycleReportRetryRequested(run) {
		retryToken = run.Annotations[retryLifecycleReportAnnotation]
	}
	switch {
	case err == nil:
		if markErr := r.markLifecycleReportOutcome(ctx, run, true, lifecycleReportPublishedReason, "", retryToken, lifecycleReportAcceptedSupportReason); markErr != nil {
			return ctrl.Result{}, markErr
		}
		// A capacity-exhaustion ending is not finished with the source until
		// the attempt is settled with fencing: the published report makes the
		// work recoverable, and the fenced settlement releases this attempt's
		// ownership so a compatible worker can take it (#327).
		if isCapacityExhaustionRun(run) {
			return r.recoverCapacityExhaustion(ctx, run, adapter, item)
		}
		return ctrl.Result{}, nil
	case errors.Is(err, source.ErrSuperseded):
		log.FromContext(ctx).Info("dropping superseded source lifecycle report",
			"run", run.Name, "phase", phase, "error", err.Error())
		return ctrl.Result{}, r.markLifecycleReportOutcome(ctx, run, true, lifecycleReportSupersededReason, err.Error(), "", lifecycleReportSupersededReason)
	case errors.Is(err, source.ErrUnsupportedOutcome):
		log.FromContext(ctx).Info("source does not support terminal lifecycle outcome; awaiting explicit retry",
			"run", run.Name, "phase", phase, "error", err.Error())
		return ctrl.Result{}, r.markLifecycleReportOutcome(ctx, run, false, pendingLifecycleReason(intent), pendingLifecycleMessage(intent), retryToken, lifecycleReportUnsupportedOutcomeReason)
	case errors.Is(err, source.ErrPermanentRefusal):
		// The source refused the report for a durable reason — a closed
		// target or a worker identity that no longer owns the work — and
		// retrying the same report can never change that. Settle it so the
		// run's retention clock starts instead of retrying every
		// lifecycleReportRequeueDelay forever (#561).
		log.FromContext(ctx).Info("settling terminal lifecycle report permanently refused by the source",
			"run", run.Name, "phase", phase, "error", err.Error())
		return ctrl.Result{}, r.markLifecycleReportOutcome(ctx, run, true, lifecycleReportPermanentRefusalReason, err.Error(), "", lifecycleReportPermanentRefusalReason)
	default:
		log.FromContext(ctx).Info("terminal lifecycle report failed; will retry",
			"run", run.Name, "phase", phase, "error", err.Error())
		// Keep the explanation in the pending condition so a declared block's
		// lifecycle report can be reproduced exactly on every retry.
		retryToken := run.Status.LifecycleReportActiveRetryToken
		if retryToken == "" && lifecycleReportUnsupported(run) && lifecycleReportRetryRequested(run) {
			retryToken = run.Annotations[retryLifecycleReportAnnotation]
		}
		return ctrl.Result{RequeueAfter: lifecycleReportRequeueDelay}, r.markLifecycleReportOutcome(ctx, run, false, pendingLifecycleReason(intent), pendingLifecycleMessage(intent), retryToken, lifecycleReportRetryableReason)
	}
}

func (r *CoderRunReconciler) publishSourceLifecycle(ctx context.Context, run *courierv1alpha1.CoderRun, adapter source.Adapter, item source.WorkItem, phase courierv1alpha1.Phase, intent terminalLifecycleIntent) error {
	state := stateForTerminalPhase(phase)
	legacyNoChange := phase == courierv1alpha1.PhaseAwaitingReview && run.Status.DeclaredNoChange && run.Spec.Mode == courierv1alpha1.ModeFixPR && !intent.alreadyAddressed
	if legacyNoChange {
		state = source.StateInProgress
	}
	// An escalated ending is a lane transfer, not a human park (#930): the
	// work moved to the lane's escalation target, so the source item stays
	// live instead of waiting for a human who is not the addressee. A peer
	// that does not accept the escalated outcome settles the ordinary human
	// park: its state is selected as NeedsHuman from the start, never an
	// in-progress write a retried report could undo (#930 review).
	escalation := escalationReportFor(run)
	if escalation != nil {
		state = source.StateInProgress
		if support, ok := adapter.(source.EscalatedOutcomeSupporter); ok && !support.SupportsEscalatedOutcome(item.ID) {
			state = source.StateNeedsHuman
		}
	}
	if isCapacityExhaustionRun(run) {
		lifecycle := lifecycleForPhase(phase, run.Spec.Mode, state, run.Status.PR, startedAtForRun(run), intent)
		lifecycle.Result = source.ResultCapacityExhausted
		lifecycle.IdempotencyKey = lifecycleIdempotencyKey(run, phase)
		return reportLifecycle(ctx, adapter, item, lifecycle)
	}
	if state != "" {
		if err := adapter.Transition(ctx, item, state); err != nil {
			return err
		}
	}
	var startedAt *time.Time
	if run.Status.StartedAt != nil {
		// Copy the time to a local before taking its address: the lifecycle
		// report must carry the observed start, not a pointer into the run's
		// live status that a later mutation could move.
		t := run.Status.StartedAt.Time
		startedAt = &t
	}
	lifecycle := lifecycleForPhase(phase, run.Spec.Mode, state, run.Status.PR, startedAt, intent)
	if run.Spec.Mode == courierv1alpha1.ModeFixPR && lifecycle.Result == source.ResultReady && !run.Status.DeclaredNoChange {
		lifecycle.PublishedHead = run.Status.VerifiedPublicationHead
	}
	// The already-addressed result is a settlement claim, so it rides only the
	// phase that settled it; a parked or failed phase keeps its own result.
	if intent.alreadyAddressed && phase == courierv1alpha1.PhaseAwaitingReview {
		lifecycle.Result = source.ResultAlreadyAddressed
		lifecycle.Evidence = intent.evidence
	}
	// Fail closed for retained pre-migration AwaitingReview no-change reports
	// that carry no evidence-verified settlement: replay must not certify
	// unresolved feedback.
	if legacyNoChange {
		lifecycle.Result = source.ResultBlockedExternal
		lifecycle.Error = "no changes pushed; queued feedback resolution is not verified"
	}
	// An escalated ending publishes its own result and the brief the
	// escalation target judges (#930), never the blocked result: the source
	// item was transferred, not parked for a human.
	if escalation != nil {
		lifecycle.Result = source.ResultEscalated
		lifecycle.Escalation = escalation
		lifecycle.Error = escalationExplanation(escalation)
	}
	lifecycle.IdempotencyKey = lifecycleIdempotencyKey(run, phase)
	if run.Status.Telemetry != nil {
		if raw, err := json.Marshal(run.Status.Telemetry); err == nil {
			lifecycle.Telemetry = raw
		}
	}
	return reportLifecycle(ctx, adapter, item, lifecycle)
}

// escalationReportFor returns the source-neutral escalation report of a run
// that recorded an escalation (#930), or nil when it carries none. The
// durable record is re-validated, so a record that never satisfied the
// API's bounds is never published.
func escalationReportFor(run *courierv1alpha1.CoderRun) *source.EscalationReport {
	if run == nil || run.Status.Escalation == nil {
		return nil
	}
	// The record must belong to the settled ending being reported: the
	// terminal diagnostic fences that ending to the pod that produced it,
	// and a record fenced to any other incarnation — or an ending without
	// pod evidence — belongs to an ending that was never settled. A lost
	// coordinator's lane transfer must never ride a replacement's report
	// (#930).
	diagnostic := run.Status.TerminalDiagnostic
	if diagnostic == nil || diagnostic.Container == nil ||
		run.Status.Escalation.CoordinatorPodUID != diagnostic.Container.PodUID {
		return nil
	}
	record := boundedEscalation(run.Status.Escalation)
	if record == nil {
		return nil
	}
	return &source.EscalationReport{
		Target:                 record.Target,
		DecisionNeeded:         record.Brief.DecisionNeeded,
		AlternativesConsidered: record.Brief.AlternativesConsidered,
		Evidence:               record.Brief.Evidence,
		WorkCompleted:          record.Brief.WorkCompleted,
	}
}

// escalationExplanation is the human-facing explanation an escalated report
// carries: the decision the run could not settle, bounded to the API's own
// limit on the brief's decision text.
func escalationExplanation(report *source.EscalationReport) string {
	decision := strings.TrimSpace(report.DecisionNeeded)
	if len(decision) <= courierv1alpha1.MaxEscalationDecisionBytes {
		return decision
	}
	limit := courierv1alpha1.MaxEscalationDecisionBytes
	for limit > 0 && !utf8.ValidString(decision[:limit]) {
		limit--
	}
	return decision[:limit]
}

// stateForTerminalPhase is the source state published for a terminal phase.
// Only phases reached through transitionTerminal carry a state; everything else
// publishes none. A human decision parks the item for a human; an operational
// ending leaves it active and re-offerable under the source's own policy.
func stateForTerminalPhase(phase courierv1alpha1.Phase) source.State {
	switch phase {
	case courierv1alpha1.PhaseAwaitingReview:
		return source.StateInReview
	case courierv1alpha1.PhaseBlockedExternal:
		// A recoverable block keeps the source item active so it can be
		// re-issued when the prerequisite is satisfied; it is not parked
		// for a human.
		return source.StateInProgress
	case courierv1alpha1.PhaseNeedsHuman:
		return source.StateNeedsHuman
	case courierv1alpha1.PhaseFailed:
		// Every Failed ending is operational: an external verification
		// failure, a rebase attempt failure (#715), or a coordinator
		// failure. The item stays active and re-offerable, and the source's
		// own attempt policy governs it. A rebase semantic conflict parks
		// NeedsHuman instead, through the NeedsHuman case below.
		return source.StateInProgress
	default:
		return ""
	}
}

// setLifecycleReport records the terminal lifecycle-report condition on the run
// in memory; callers persist it through patchStatus. The operator is the only
// writer of a run's conditions.
func (r *CoderRunReconciler) setLifecycleReport(run *courierv1alpha1.CoderRun, published bool, reason, message string) {
	statusValue := metav1.ConditionTrue
	if !published {
		statusValue = metav1.ConditionFalse
	}
	apimeta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
		Type:               lifecycleReportedCondition,
		Status:             statusValue,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: metav1.NewTime(r.clock()),
	})
}

func (r *CoderRunReconciler) markLifecycleReportOutcome(ctx context.Context, run *courierv1alpha1.CoderRun, published bool, reason, message, retryToken, supportReason string) error {
	before := run.DeepCopy()
	if reason != lifecycleReportUnsupportedOutcomeReason {
		r.setLifecycleReport(run, published, reason, message)
	}
	switch supportReason {
	case lifecycleReportUnsupportedOutcomeReason:
		r.setLifecycleReportCapability(run, metav1.ConditionFalse, lifecycleReportUnsupportedOutcomeReason, "source rejected this lifecycle outcome as unsupported")
	case lifecycleReportAcceptedSupportReason:
		r.setLifecycleReportCapability(run, metav1.ConditionTrue, lifecycleReportAcceptedSupportReason, "source accepted this lifecycle outcome")
	case lifecycleReportSupersededReason:
		r.setLifecycleReportCapability(run, metav1.ConditionUnknown, lifecycleReportSupersededReason, "source lifecycle report was superseded before acceptance could be determined")
	case lifecycleReportPermanentRefusalReason:
		r.setLifecycleReportCapability(run, metav1.ConditionUnknown, lifecycleReportPermanentRefusalReason, "source permanently refused this lifecycle report; retrying the same report cannot succeed")
	case lifecycleReportRetryableReason:
		r.setLifecycleReportCapability(run, metav1.ConditionUnknown, lifecycleReportRetryableReason, "source report failed transiently; automatic retry remains enabled")
	}
	if supportReason == lifecycleReportRetryableReason {
		if retryToken != "" {
			run.Status.LifecycleReportActiveRetryToken = retryToken
		}
	} else {
		if retryToken != "" {
			run.Status.LifecycleReportRetryToken = retryToken
		}
		run.Status.LifecycleReportActiveRetryToken = ""
	}
	err := r.patchStatus(ctx, before, run)
	if err == nil {
		// Every call to markLifecycleReportOutcome resolves exactly one
		// report attempt — the first publication at terminalization or one
		// retry via retryTerminalLifecycle — so one attempt outcome is
		// counted per call. A settled report never re-enters here: the
		// reconcile gates skip a run whose LifecycleReported is positively
		// settled, so re-reconciles never double-count. Pending outcomes are
		// not results; the unsettled backlog is observable through
		// courier_coderuns_lifecycle_pending.
		r.recordLifecycleReportOutcome(run.Spec.Source, run.Spec.Lane, run.Spec.Mode, reason, supportReason)
	}
	return err
}

// recordLifecycleReportOutcome maps one report attempt's outcome arguments to
// one of the five bounded report outcomes: Published, Superseded, and
// PermanentRefusal are terminal report states, while UnsupportedOutcome and
// Retryable arrive on the capability condition.
func (r *CoderRunReconciler) recordLifecycleReportOutcome(sourceName, lane string, mode courierv1alpha1.Mode, reason, supportReason string) {
	rec := r.metrics()
	switch {
	case supportReason == lifecycleReportUnsupportedOutcomeReason:
		rec.ObserveLifecycleReportOutcome(sourceName, lane, mode, lifecycleOutcomeUnsupported)
	case supportReason == lifecycleReportRetryableReason:
		rec.ObserveLifecycleReportOutcome(sourceName, lane, mode, lifecycleOutcomeRetryable)
	case reason == lifecycleReportPublishedReason:
		rec.ObserveLifecycleReportOutcome(sourceName, lane, mode, lifecycleOutcomePublished)
	case reason == lifecycleReportSupersededReason:
		rec.ObserveLifecycleReportOutcome(sourceName, lane, mode, lifecycleOutcomeSuperseded)
	case reason == lifecycleReportPermanentRefusalReason:
		rec.ObserveLifecycleReportOutcome(sourceName, lane, mode, lifecycleOutcomePermanentRefusal)
	}
}

func (r *CoderRunReconciler) setLifecycleReportCapability(run *courierv1alpha1.CoderRun, statusValue metav1.ConditionStatus, reason, message string) {
	apimeta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
		Type: lifecycleReportSupportedCondition, Status: statusValue, Reason: reason, Message: message,
		LastTransitionTime: metav1.NewTime(r.clock()),
	})
}

// lifecycleReportPending reports a terminal run whose lifecycle report has not
// yet been published. Compatibility is tracked independently so this condition
// retains the original report intent for retries.
func lifecycleReportPending(run *courierv1alpha1.CoderRun) bool {
	switch run.Status.Phase {
	case courierv1alpha1.PhaseAwaitingReview, courierv1alpha1.PhaseHandedOff, courierv1alpha1.PhaseNeedsHuman, courierv1alpha1.PhaseFailed, courierv1alpha1.PhaseBlockedExternal, courierv1alpha1.PhaseAlreadyDone:
	default:
		return false
	}
	cond := apimeta.FindStatusCondition(run.Status.Conditions, lifecycleReportedCondition)
	return cond != nil && cond.Status == metav1.ConditionFalse
}

// lifecycleReportSettled reports whether the run's source lifecycle report has
// reached the positive, settled state DESIGN.md §1291 demands before world
// observation can close the loop: the LifecycleReported condition carries
// Status=True with reason Published, Superseded, PermanentRefusal, or
// NotRequired. A missing, Unknown, or False condition does not satisfy the
// gate, and Status=True with any other reason is treated as not yet settled
// too — only these are the reasons the condition's Status=True carries in
// practice, but the helper defends the invariant by name. The gate keeps a
// legacy, partially upgraded, or corrupted terminal CoderRun from being
// finished by world observation before the source has proof of the in-review
// lifecycle.
func lifecycleReportSettled(run *courierv1alpha1.CoderRun) bool {
	cond := apimeta.FindStatusCondition(run.Status.Conditions, lifecycleReportedCondition)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		return false
	}
	return cond.Reason == lifecycleReportPublishedReason || cond.Reason == lifecycleReportSupersededReason ||
		cond.Reason == lifecycleReportPermanentRefusalReason || cond.Reason == lifecycleReportNotRequiredReason
}

// lifecycleReportConditionState renders the LifecycleReported condition as a
// short, log-friendly string: "<missing>" when absent, otherwise
// "<status>/<reason>". Used only for diagnostic logging.
func lifecycleReportConditionState(run *courierv1alpha1.CoderRun) string {
	cond := apimeta.FindStatusCondition(run.Status.Conditions, lifecycleReportedCondition)
	if cond == nil {
		return "<missing>"
	}
	return string(cond.Status) + "/" + cond.Reason
}

func lifecycleReportUnsupported(run *courierv1alpha1.CoderRun) bool {
	cond := apimeta.FindStatusCondition(run.Status.Conditions, lifecycleReportSupportedCondition)
	return cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == lifecycleReportUnsupportedOutcomeReason
}

func lifecycleReportRetryRequested(run *courierv1alpha1.CoderRun) bool {
	token, ok := run.Annotations[retryLifecycleReportAnnotation]
	return ok && validLifecycleReportRetryToken(token) && token != run.Status.LifecycleReportRetryToken
}

func lifecycleReportRetryTokenInvalid(run *courierv1alpha1.CoderRun) bool {
	token, ok := run.Annotations[retryLifecycleReportAnnotation]
	return ok && !validLifecycleReportRetryToken(token)
}

func validLifecycleReportRetryToken(token string) bool {
	return token != "" && utf8.ValidString(token) && utf8.RuneCountInString(token) <= 128
}

// reconcileEvidence owns the run's failure-evidence lifecycle at the terminal
// boundary the operator can prove. A run the operator has world-verified as
// landed (AwaitingReview, Done) has its evidence Secrets deleted; a dirty
// terminal (Failed, NeedsHuman) run gains the informational EvidenceCaptured
// condition when its evidence is present in the world. It never touches the
// phase: the intake is the only writer of the evidence Secrets and the
// condition is derived from the world, so a nil intake or a phase with no
// evidence action is a no-op, and a transient API failure requeues.
func (r *CoderRunReconciler) reconcileEvidence(ctx context.Context, run *courierv1alpha1.CoderRun) error {
	if r.Evidence == nil {
		return nil
	}
	switch run.Status.Phase {
	case courierv1alpha1.PhaseAwaitingReview, courierv1alpha1.PhaseDone, courierv1alpha1.PhaseAlreadyDone:
		// The operator's own world observation proved the work landed, so the
		// evidence it captured is no longer needed. The delete is idempotent: a
		// run with no Secret simply lists nothing and leaves nothing to delete.
		return r.Evidence.DeleteEvidenceForRun(ctx, run)
	case courierv1alpha1.PhaseFailed, courierv1alpha1.PhaseNeedsHuman, courierv1alpha1.PhaseBlockedExternal:
		secrets, err := r.Evidence.ListEvidenceForRun(ctx, run)
		if err != nil {
			return err
		}
		if len(secrets) == 0 {
			// No Secret in the world. The condition is informational, and
			// absence of a Secret is never proof of absence, so neither set nor
			// remove it: a terminal run that already captured keeps its mark.
			return nil
		}
		before := run.DeepCopy()
		if !r.setEvidenceCaptured(run) {
			// The condition already carries this exact state; a terminal run
			// must not emit a redundant status patch on every reconcile.
			return nil
		}
		return r.patchStatus(ctx, before, run)
	}
	return nil
}

// setEvidenceCaptured records the informational EvidenceCaptured condition on
// the run in memory; the caller persists it through patchStatus. It reports
// whether the condition changed, so an unchanged terminal run skips the write.
func (r *CoderRunReconciler) setEvidenceCaptured(run *courierv1alpha1.CoderRun) bool {
	return apimeta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
		Type:               EvidenceConditionType,
		Status:             metav1.ConditionTrue,
		Reason:             EvidenceReasonCaptured,
		Message:            fmt.Sprintf("failure evidence Secrets exist; retrieve by label %s=%s", EvidenceLabelKey, evidenceLabelValue(run.Name)),
		ObservedGeneration: run.Generation,
		LastTransitionTime: metav1.NewTime(r.clock()),
	})
}

// retryTerminalLifecycle re-attempts a terminal run's pending source report on
// a later reconcile. The phase is already durable, so this only ever touches
// the report and its condition — except a pending already-addressed no-change
// settlement, which must re-read the forge and re-verify the settled head's CI
// before it may republish (retryAlreadyAddressedNoChange).
func (r *CoderRunReconciler) retryTerminalLifecycle(ctx context.Context, run *courierv1alpha1.CoderRun) (ctrl.Result, error) {
	adapter, item, err := r.adapterAndWorkItem(run)
	if err != nil {
		return ctrl.Result{}, err
	}
	intent := pendingLifecycleIntent(run)
	if intent.alreadyAddressed && run.Status.Phase == courierv1alpha1.PhaseAwaitingReview {
		return r.retryAlreadyAddressedNoChange(ctx, run, adapter, item)
	}
	return r.publishTerminalLifecycle(ctx, run, adapter, item, run.Status.Phase, intent)
}

// retryAlreadyAddressedNoChange republishes a pending already-addressed
// no-change report only after re-reading the forge review state and
// re-verifying CI on the head the settlement observed (#1025). Replaying the
// evidence stored at settle time would suppress a change request, comment, or
// red check that arrived after the settle, so a fresh reading decides.
func (r *CoderRunReconciler) retryAlreadyAddressedNoChange(ctx context.Context, run *courierv1alpha1.CoderRun, adapter source.Adapter, item source.WorkItem) (ctrl.Result, error) {
	pr := run.Status.PR
	settleHead := run.Status.NoChangeSettleHeadSHA
	if settleHead == "" {
		// A run settled before the field existed carries no recorded settle
		// head; the claim-time head is the best available reading target.
		settleHead = run.Status.HeadSHA
	}
	evidence, readErr := r.readNoChangeEvidence(ctx, run, pr, settleHead)
	if readErr != nil {
		// A forge read that never completed observed nothing, so it proves
		// nothing: recoverable infrastructure, not a decision. Requeue on the
		// durable report-retry cadence like the CI re-verification below, rather
		// than ending on a blip. A permanent failure is an operational ending,
		// never a human decision (#1225).
		if forge.IsTransientAvailability(readErr) {
			return ctrl.Result{RequeueAfter: lifecycleReportRequeueDelay}, nil
		}
		log.FromContext(ctx).V(1).Info("pending already-addressed report re-read could not be taken; ending as an operational failure",
			"run", run.Name, "error", readErr.Error())
		return r.failNoChangeSettlement(ctx, run, pr, "no changes pushed; the forge review evidence could not be re-read, so the claim cannot be republished")
	}
	if evidence.Verdict != PRFeedbackResolved {
		// The fresh reading is not a positive resolution: the claim cannot be
		// republished, and the standing feedback is unresolved work returned to
		// the source's queue for repair under its own attempt policy — never a
		// human decision (#1225).
		log.FromContext(ctx).V(1).Info("pending already-addressed report re-read is not a positive resolution; returning the item for repair",
			"run", run.Name, "verdict", string(evidence.Verdict))
		return r.failNoChangeSettlement(ctx, run, pr, "no changes pushed; the fresh forge reading does not confirm the queued feedback is resolved, so the claim cannot be republished")
	}
	// The settlement was certified on a green head: re-verify the CI premise
	// before republishing, so a check that turned red on that head is not
	// suppressed by the stale claim.
	if r.Observer == nil {
		return r.failNoChangeSettlement(ctx, run, pr, "no changes pushed; CI re-verification is unavailable, so the claim cannot be republished")
	}
	observation, err := r.Observer.Observe(ctx, run.Spec.Repo, controllerHeadRef(run))
	if err != nil {
		// Transient read failure: keep the report pending under the
		// report-retry cadence; never publish the claim unverified.
		return ctrl.Result{RequeueAfter: lifecycleReportRequeueDelay}, nil
	}
	switch state := observeState(observation); {
	case state == observationMerged:
		// The pull request shipped: the claim stands, and the merge observation
		// settles the run Done once the report is published.
	case state == observationPending:
		// Checks are still resolving on the head: keep the report pending and
		// retry; never publish the claim unverified.
		return ctrl.Result{RequeueAfter: lifecycleReportRequeueDelay}, nil
	case state == observationPassed && settleHead != "" && strings.EqualFold(observation.Head, settleHead):
		// Still green on the head the settlement observed.
	default:
		log.FromContext(ctx).V(1).Info("pending already-addressed report CI re-verification is not green on the settled head; ending as an operational failure",
			"run", run.Name, "state", string(state))
		return r.failNoChangeSettlement(ctx, run, pr, "no changes pushed; CI is no longer verified green on the settled head, so the claim cannot be republished")
	}
	return r.publishTerminalLifecycle(ctx, run, adapter, item, run.Status.Phase, terminalLifecycleIntent{
		alreadyAddressed: true,
		evidence:         evidence.Evidence,
	})
}

// lifecycleIdempotencyKey derives the publication identity from the run's
// namespace, name, and the terminal phase. It is deterministic across
// reconciles, so a retry after a failed status patch re-reports the same
// lifecycle with the same key and a deduplicating source ignores it.
func lifecycleIdempotencyKey(run *courierv1alpha1.CoderRun, phase courierv1alpha1.Phase) string {
	key := fmt.Sprintf("coderun/%s/%s/%s", run.Namespace, run.Name, string(phase))
	if run.UID != "" {
		key = key + "/" + string(run.UID)
	}
	return key
}

func reportLifecycle(ctx context.Context, adapter source.Adapter, item source.WorkItem, lifecycle source.Lifecycle) error {
	reporter, ok := adapter.(source.Reporter)
	if !ok {
		return nil
	}
	return reporter.Report(ctx, item, lifecycle)
}

// lifecycleForPhase maps a terminal phase to its source lifecycle report.
// startedAt is the recorded coordinator start, so sources can report real run
// durations; nil when the run never reached a recorded start.
func startedAtForRun(run *courierv1alpha1.CoderRun) *time.Time {
	if run.Status.StartedAt == nil {
		return nil
	}
	t := run.Status.StartedAt.Time
	return &t
}

func lifecycleForPhase(phase courierv1alpha1.Phase, runMode courierv1alpha1.Mode, state source.State, pr string, startedAt *time.Time, intent terminalLifecycleIntent) source.Lifecycle {
	lifecycle := source.Lifecycle{State: state, PR: pr, StartedAt: startedAt}
	switch phase {
	case courierv1alpha1.PhaseAwaitingReview:
		if pr != "" {
			lifecycle.Result = source.ResultReady
		}
	case courierv1alpha1.PhaseFailed:
		if intent.noChangeFailure != "" {
			// A declared no-change settlement that ends without a verified
			// resolution is an operational ending, never a human decision:
			// the failed report carries the bounded reason and leaves the
			// item active, so the source's own attempt policy governs any
			// repair re-issue (#1225).
			lifecycle.Result = source.ResultFailed
			lifecycle.Error = intent.noChangeFailure
		} else if intent.ciFailure {
			lifecycle.Result = source.ResultFailed
			lifecycle.Error = externalVerificationFailureReason
		} else if runMode == courierv1alpha1.ModeRebase {
			// A rebase attempt that ended Failed — a moved remote head, a
			// leased push refusal, a check verdict on the replay — is writer
			// contention or a mechanical verdict, never a human decision: the
			// failed report hands the episode to the source's own attempt cap
			// (#715). A rebase semantic conflict does not land here: the
			// executor parks it NeedsHuman instead.
			lifecycle.Result = source.ResultFailed
			lifecycle.Error = rebaseAttemptFailedReason
		} else {
			// A coordinator failure is an operational ending, never a
			// decision: it settles as the source-neutral failed result
			// (Dispatch's "failed" outcome) and leaves the item active, so
			// the source's own attempt policy governs the re-offer. The
			// bounded diagnostic category and reason ride the report so the
			// source can tell this ending apart from a genuine NeedsHuman.
			lifecycle.Result = source.ResultFailed
			lifecycle.Error = operationalFailureSummary(intent.diagnostic)
		}
	case courierv1alpha1.PhaseHandedOff:
		lifecycle.Result = source.ResultHandedOff
		lifecycle.Error = externalVerificationFailureReason
	case courierv1alpha1.PhaseNeedsHuman:
		lifecycle.Result = source.ResultBlocked
		lifecycle.Error = intent.error
		if lifecycle.Error == "" {
			lifecycle.Error = "run requires human intervention"
		}
		lifecycle.BlockedReportParksPRFix = intent.skipPRFixQueueMark
		// The rebase semantic-conflict refusal rides the blocked report as
		// bounded evidence for the source's episode transfer (#1077); the
		// slice is copied so the lifecycle never aliases the durable status.
		if intent.diagnostic != nil && intent.diagnostic.RebaseRefusal != nil {
			refusal := intent.diagnostic.RebaseRefusal
			lifecycle.RebaseRefusal = &source.RebaseRefusal{
				Kind:               refusal.Kind,
				ConflictingFiles:   slices.Clone(refusal.ConflictingFiles),
				Explanation:        refusal.Explanation,
				BaseRef:            refusal.BaseRef,
				ExpectedRemoteHead: refusal.ExpectedRemoteHead,
			}
		}
	case courierv1alpha1.PhaseBlockedExternal:
		lifecycle.Result = source.ResultBlockedExternal
		lifecycle.Error = intent.error
		if lifecycle.Error == "" {
			lifecycle.Error = "run is blocked on an external prerequisite"
		}
	case courierv1alpha1.PhaseAlreadyDone:
		// Defensive fallback: the already-done close is normally settled by
		// settleAlreadyDoneClose, which builds the close proposal from the
		// durable, incarnation-fenced status record. This case only marks the
		// result so a direct lifecycle report for an already-done phase is
		// never misclassified as a success or a declared question.
		lifecycle.Result = source.ResultAlreadyDone
		if intent.error != "" {
			lifecycle.Error = intent.error
		}
	}
	return lifecycle
}

// statusPatchFlavor selects how applyStatusPatch fences the status write.
type statusPatchFlavor int

const (
	// flavorMerge writes a merge patch unconditionally, beside any
	// concurrent write.
	flavorMerge statusPatchFlavor = iota
	// flavorFencedUID conditions the write on the observed incarnation's
	// UID.
	flavorFencedUID
	// flavorObservedUIDRV conditions the write on the UID and the observed
	// resource version: any writer that touched the run since the
	// observation rejects the patch.
	flavorObservedUIDRV
)

// patchStatus writes a narrow JSON merge patch through the status subresource.
// It includes only changed operator-owned fields, preserving harness-owned
// fields that the patch omits.
func (r *CoderRunReconciler) patchStatus(ctx context.Context, before, after *courierv1alpha1.CoderRun) error {
	return r.applyStatusPatch(ctx, before, after, flavorMerge)
}

// patchStatusFenced is the settlement write: it applies the same status diff
// only to the run incarnation behind the observed UID, so a run deleted and
// recreated under the same name between the observation and the write is
// never terminalized by the old incarnation's ending.
func (r *CoderRunReconciler) patchStatusFenced(ctx context.Context, before, after *courierv1alpha1.CoderRun) error {
	return r.applyStatusPatch(ctx, before, after, flavorFencedUID)
}

// patchStatusObserved is the fenced write: it applies the same status diff
// only while the run is still the observed incarnation and its resource
// version has not moved on since the read that supplied the write. Any
// writer that touched the run in between — the actions API recording an
// annotation under optimistic concurrency, a harness status write, an
// earlier patch of this very reconcile — fails the resource-version test
// and the write is not committed; the error requeues for a fresh read.
// The relaunch charge needs the fence so a soft-stop accepted between the
// read and the charge is not committed beside it: an unfenced patch would
// hand the replacement its predecessor's request. The lineage observations
// need it so a stamp is never written from a read a concurrent acceptance
// has moved past.
func (r *CoderRunReconciler) patchStatusObserved(ctx context.Context, before, after *courierv1alpha1.CoderRun) error {
	return r.applyStatusPatch(ctx, before, after, flavorObservedUIDRV)
}

func (r *CoderRunReconciler) applyStatusPatch(ctx context.Context, before, after *courierv1alpha1.CoderRun, flavor statusPatchFlavor) error {
	if before == nil || after == nil {
		return errors.New("coderun controller: status patch requires a run")
	}
	// PhaseEnteredAt is replaceable, not set-once: every phase change
	// restamps it with the reconciler clock's now in the same write, so the
	// persisted marker always matches the persisted phase.
	now := r.clock().UTC()
	phaseChanged := before.Status.Phase != after.Status.Phase
	if phaseChanged {
		after.Status.PhaseEnteredAt = &metav1.Time{Time: now}
	}
	var fields status.OperatorPatch
	if before.Status.Phase != after.Status.Phase {
		fields.Phase = after.Status.Phase
	}
	if before.Status.PhaseEnteredAt != after.Status.PhaseEnteredAt {
		fields.PhaseEnteredAt = after.Status.PhaseEnteredAt
	}
	if before.Status.Branch != after.Status.Branch {
		branch := after.Status.Branch
		fields.Branch = &branch
	}
	if before.Status.HeadRepo != after.Status.HeadRepo {
		headRepo := after.Status.HeadRepo
		fields.HeadRepo = &headRepo
	}
	if before.Status.HeadSHA != after.Status.HeadSHA {
		headSHA := after.Status.HeadSHA
		fields.HeadSHA = &headSHA
	}
	if before.Status.VerifiedPublicationHead != after.Status.VerifiedPublicationHead {
		fields.VerifiedPublicationHead = &after.Status.VerifiedPublicationHead
	}
	if before.Status.NoChangeSettleHeadSHA != after.Status.NoChangeSettleHeadSHA {
		settleHead := after.Status.NoChangeSettleHeadSHA
		fields.NoChangeSettleHeadSHA = &settleHead
	}
	// ReviewerFollowUp is set once: the one bounded follow-up record is
	// emitted on the nil-to-set transition and never cleared (#1118).
	if before.Status.ReviewerFollowUp == nil && after.Status.ReviewerFollowUp != nil {
		fields.ReviewerFollowUp = after.Status.ReviewerFollowUp
	}
	// NoChangeSettleRetrySince is anchored by the first incomplete read and
	// cleared when a repair replaces the head it bounded (#1136): a spent
	// window must never park a run that has moved on to a new head.
	if !reflect.DeepEqual(before.Status.NoChangeSettleRetrySince, after.Status.NoChangeSettleRetrySince) {
		if after.Status.NoChangeSettleRetrySince == nil {
			fields.ClearNoChangeSettleRetrySince()
		} else {
			fields.NoChangeSettleRetrySince = after.Status.NoChangeSettleRetrySince
		}
	}
	if before.Status.PR != after.Status.PR {
		fields.PR = after.Status.PR
	}
	if !reflect.DeepEqual(before.Status.WorkspaceSafety, after.Status.WorkspaceSafety) {
		fields.WorkspaceSafety = after.Status.WorkspaceSafety
	}
	// WorkspaceLoss is set-once: the first loss observation is final, so it is
	// emitted only on the nil-to-set transition (#1175).
	if before.Status.WorkspaceLoss == nil && after.Status.WorkspaceLoss != nil {
		fields.WorkspaceLoss = after.Status.WorkspaceLoss
	}
	// SourceReceipt is replaceable, not set-once: a re-claim around admission
	// rotates the source fencing token, and settlement must fence against the
	// live claim, so a changed non-empty receipt is re-emitted (#388). An
	// empty value alone never clears a persisted receipt.
	if before.Status.SourceReceipt != after.Status.SourceReceipt && after.Status.SourceReceipt != "" {
		receipt := after.Status.SourceReceipt
		fields.SourceReceipt = &receipt
	}
	// Set-once fields: emitted only on the empty-to-set transition, so a
	// patch can never clear a recorded timestamp.
	if before.Status.AdmittedAt == nil && after.Status.AdmittedAt != nil {
		fields.AdmittedAt = after.Status.AdmittedAt
	}
	if before.Status.StartedAt == nil && after.Status.StartedAt != nil {
		fields.StartedAt = after.Status.StartedAt
	}
	if before.Status.FinishedAt == nil && after.Status.FinishedAt != nil {
		fields.FinishedAt = after.Status.FinishedAt
	}
	if before.Status.WaitDuration == "" && after.Status.WaitDuration != "" {
		fields.WaitDuration = after.Status.WaitDuration
	}
	if before.Status.RunDuration == "" && after.Status.RunDuration != "" {
		fields.RunDuration = after.Status.RunDuration
	}
	if before.Status.CheckFingerprint != after.Status.CheckFingerprint {
		fingerprint := after.Status.CheckFingerprint
		fields.CheckFingerprint = &fingerprint
	}
	if before.Status.FailedCheckFingerprint != after.Status.FailedCheckFingerprint {
		fingerprint := after.Status.FailedCheckFingerprint
		fields.FailedCheckFingerprint = &fingerprint
	}
	if before.Status.DeclaredNoChange != after.Status.DeclaredNoChange {
		declaredNoChange := after.Status.DeclaredNoChange
		fields.DeclaredNoChange = &declaredNoChange
	}
	if before.Status.LifecycleReportRetryToken != after.Status.LifecycleReportRetryToken {
		token := after.Status.LifecycleReportRetryToken
		fields.LifecycleReportRetryToken = &token
	}
	if before.Status.LifecycleReportActiveRetryToken != after.Status.LifecycleReportActiveRetryToken {
		token := after.Status.LifecycleReportActiveRetryToken
		fields.LifecycleReportActiveRetryToken = &token
	}
	if before.Status.Restarts != after.Status.Restarts {
		restarts := after.Status.Restarts
		fields.Restarts = &restarts
	}
	// PublicationPolicy is set-once: emitted only on the empty-to-set
	// transition, like the timestamps above, so a persisted policy can never
	// be rewritten or cleared by a later patch — including one carrying a
	// mutated in-memory copy.
	if before.Status.PublicationPolicy == nil && after.Status.PublicationPolicy != nil {
		fields.PublicationPolicy = after.Status.PublicationPolicy
	}
	// SkillPins is set-once like PublicationPolicy: emitted only on the
	// nil-to-set transition (#658), so a persisted pin can never be rewritten
	// or cleared by a later patch. The pointer-to-slice keeps an empty pin
	// set expressible: a plain slice's omitempty would drop it, and an
	// omitted key leaves the pre-pin state standing instead of the pin.
	if before.Status.SkillPins == nil && after.Status.SkillPins != nil {
		pins := after.Status.SkillPins
		fields.SkillPins = &pins
	}
	if before.Status.TerminalDiagnostic == nil && after.Status.TerminalDiagnostic != nil {
		fields.TerminalDiagnostic = after.Status.TerminalDiagnostic
	}
	if before.Status.TerminalDiagnostic != nil && after.Status.TerminalDiagnostic == nil {
		fields.ClearTerminalDiagnostic()
	}
	// The escalation record belongs to the settling transition (#930): the
	// operator writes the record it stamped, even over the control's fenced
	// pre-exit write, because At is when the operator recorded it. A clear
	// is supersession: a record fenced to a different coordinator, or a
	// hand-off that never escalated, describes an ending that was never
	// observed, so classification drops it and status carries only the
	// ending the run actually settled.
	if !reflect.DeepEqual(before.Status.Escalation, after.Status.Escalation) {
		if after.Status.Escalation == nil {
			fields.ClearEscalation()
		} else {
			fields.Escalation = after.Status.Escalation
		}
	}
	// CIPark is the operator-owned park record (#475). It is replaceable,
	// not set-once: the operator rewrites it as the park advances, and an
	// explicit null clears it, because a merge patch leaves an omitted
	// nested object untouched.
	if !reflect.DeepEqual(before.Status.CIPark, after.Status.CIPark) {
		if after.Status.CIPark == nil {
			fields.ClearCIPark()
		} else {
			fields.CIPark = after.Status.CIPark
		}
	}
	if !reflect.DeepEqual(before.Status.CapacityPark, after.Status.CapacityPark) {
		if after.Status.CapacityPark == nil {
			fields.ClearCapacityPark()
		} else {
			fields.CapacityPark = after.Status.CapacityPark
		}
	}
	// CIRepair is the operator-owned repair context (#494). The record is
	// cleared once the repair attempt it describes has been observed, so a
	// relaunch before that still finds the repair goal it needs. It follows
	// the same explicit-null clear semantics as CIPark.
	if !reflect.DeepEqual(before.Status.CIRepair, after.Status.CIRepair) {
		if after.Status.CIRepair == nil {
			fields.ClearCIRepair()
		} else {
			fields.CIRepair = after.Status.CIRepair
		}
	}
	// CISettlement is the operator-owned pending settlement record (#475). It
	// is recorded when an attempt's outcome is known and cleared only once
	// the source has accepted the settlement — the clear is the proof of
	// delivery. It follows the same explicit-null clear semantics as CIPark.
	if !reflect.DeepEqual(before.Status.CISettlement, after.Status.CISettlement) {
		if after.Status.CISettlement == nil {
			fields.ClearCISettlement()
		} else {
			fields.CISettlement = after.Status.CISettlement
		}
	}
	// CIParkDeferral is the operator-owned pending park-notice record (#475).
	// It is recorded when the park is established and cleared once the source
	// has accepted the notice, or once the opportunity it describes has
	// ended. It follows the same explicit-null clear semantics as CIPark.
	if !reflect.DeepEqual(before.Status.CIParkDeferral, after.Status.CIParkDeferral) {
		if after.Status.CIParkDeferral == nil {
			fields.ClearCIParkDeferral()
		} else {
			fields.CIParkDeferral = after.Status.CIParkDeferral
		}
	}
	// CIParkRelease is the operator-owned pending deferral-release record
	// (#534). It follows the CISettlement's explicit-null clear semantics:
	// recorded before the close is attempted and cleared only once the close
	// resolves at the source — accepted or moot.
	if !reflect.DeepEqual(before.Status.CIParkRelease, after.Status.CIParkRelease) {
		if after.Status.CIParkRelease == nil {
			fields.ClearCIParkRelease()
		} else {
			fields.CIParkRelease = after.Status.CIParkRelease
		}
	}
	// RetryRequest is the operator-owned explicit-retry record (#97/#606). It is
	// replaceable across request lifetimes and never cleared back to nil — a
	// settled record is durable audit state, and a fresh request replaces it
	// wholesale — so it needs no explicit-null clear path. The record's own
	// serialization always carries reason and settledAt, so a replacement clears a
	// predecessor's stale sub-keys under a JSON merge patch.
	if !reflect.DeepEqual(before.Status.RetryRequest, after.Status.RetryRequest) {
		fields.RetryRequest = after.Status.RetryRequest
	}
	// LastRetryRequestID is the withdrawal-resistant memory of the newest
	// observed retry request: emitted when the observed value changes to a
	// non-empty one and never cleared, so a withdrawal cannot revert the
	// action lineage to an older durable record. Its stamp rides with it,
	// ordering the memory against the action API's last-accepted
	// annotation.
	if before.Status.LastRetryRequestID != after.Status.LastRetryRequestID && after.Status.LastRetryRequestID != "" {
		fields.LastRetryRequestID = after.Status.LastRetryRequestID
		fields.LastRetryRequestAt = after.Status.LastRetryRequestAt
		fields.LastRetryRequestSequence = after.Status.LastRetryRequestSequence
	} else if (before.Status.LastRetryRequestAt != after.Status.LastRetryRequestAt ||
		before.Status.LastRetryRequestSequence != after.Status.LastRetryRequestSequence) && after.Status.LastRetryRequestID != "" {
		fields.LastRetryRequestAt = after.Status.LastRetryRequestAt
		fields.LastRetryRequestSequence = after.Status.LastRetryRequestSequence
	}
	if before.Status.LastRetryRequestWithdrawn != after.Status.LastRetryRequestWithdrawn {
		withdrawn := after.Status.LastRetryRequestWithdrawn
		fields.LastRetryRequestWithdrawn = &withdrawn
	}
	// ControlRequest is replaceable, not set-once: a changed value replaces
	// the record and a cleared record emits an explicit null, because a merge
	// patch leaves an omitted nested object untouched.
	if !reflect.DeepEqual(before.Status.ControlRequest, after.Status.ControlRequest) {
		if after.Status.ControlRequest == nil {
			fields.ClearControlRequest()
		} else {
			if err := fields.SetControlRequest(*after.Status.ControlRequest); err != nil {
				return err
			}
		}
	}
	// ControlRequestAck is operator-cleared only (relaunch and
	// terminalization disarm the control pair); the harness writes records
	// through the broker's trusted status path.
	if !reflect.DeepEqual(before.Status.ControlRequestAck, after.Status.ControlRequestAck) {
		if after.Status.ControlRequestAck == nil {
			fields.ClearControlRequestAck()
		} else {
			if err := fields.SetControlRequestAck(*after.Status.ControlRequestAck); err != nil {
				return err
			}
		}
	}
	// LastControlRequestID is the withdrawal-resistant memory of the newest
	// observed soft-stop request: emitted when the observed value changes to a
	// non-empty one and never cleared, so a withdrawal cannot revert the
	// action lineage to the no-request digest. Its stamp rides with it,
	// ordering the memory against the action API's last-accepted
	// annotation.
	if before.Status.LastControlRequestID != after.Status.LastControlRequestID && after.Status.LastControlRequestID != "" {
		fields.LastControlRequestID = after.Status.LastControlRequestID
		fields.LastControlRequestAt = after.Status.LastControlRequestAt
		fields.LastControlRequestSequence = after.Status.LastControlRequestSequence
	} else if (before.Status.LastControlRequestAt != after.Status.LastControlRequestAt ||
		before.Status.LastControlRequestSequence != after.Status.LastControlRequestSequence) && after.Status.LastControlRequestID != "" {
		fields.LastControlRequestAt = after.Status.LastControlRequestAt
		fields.LastControlRequestSequence = after.Status.LastControlRequestSequence
	}
	if before.Status.LastControlRequestWithdrawn != after.Status.LastControlRequestWithdrawn {
		withdrawn := after.Status.LastControlRequestWithdrawn
		fields.LastControlRequestWithdrawn = &withdrawn
	}
	if !reflect.DeepEqual(before.Status.Conditions, after.Status.Conditions) {
		if err := fields.SetConditions(after.Status.Conditions); err != nil {
			return err
		}
	}
	if !reflect.DeepEqual(before.Status.Telemetry, after.Status.Telemetry) {
		fields.Telemetry = after.Status.Telemetry
	}
	if reflect.DeepEqual(fields, status.OperatorPatch{}) {
		return nil
	}
	writer := status.NewOperatorWriter(r.statusWriter())
	var err error
	switch flavor {
	case flavorFencedUID:
		err = writer.PatchFenced(ctx, client.ObjectKeyFromObject(after), fields, string(after.UID))
	case flavorObservedUIDRV:
		err = writer.PatchObserved(ctx, client.ObjectKeyFromObject(after), fields, string(after.UID), before.ResourceVersion)
	default:
		err = writer.Patch(ctx, client.ObjectKeyFromObject(after), fields)
	}
	if err != nil {
		return err
	}
	// Metrics are recorded only after a successful status write, matching the
	// terminal-observation contract: a failed patch must not record anything
	// (see TestTerminalStatusPatchFailureRecordsNoMetrics).
	r.recordStatusMetrics(before, after, now)
	return nil
}

// recordStatusMetrics derives the transition-path observability signals from
// the same status diff the patch applied. It runs only after the patch
// succeeded, so a failed write never records a signal the persisted status
// does not back. The phase duration is observed for the phase the run left,
// and only when a durable PhaseEnteredAt marker existed for it — a run whose
// previous phase had no marker (a pre-upgrade run, or any run's first
// transition into a phase, such as Pending) records its transition but no
// fabricated duration.
func (r *CoderRunReconciler) recordStatusMetrics(before, after *courierv1alpha1.CoderRun, now time.Time) {
	rec := r.metrics()
	if before.Status.Phase != after.Status.Phase {
		if before.Status.Phase != "" && after.Status.Phase != "" {
			rec.ObservePhaseTransition(after.Spec.Lane, after.Spec.Mode, before.Status.Phase, after.Status.Phase)
			switch {
			case before.Status.Phase == courierv1alpha1.PhaseVerifying &&
				after.Status.Phase == courierv1alpha1.PhaseAwaitingReview:
				rec.ObserveVerificationOutcome(after.Spec.Lane, after.Spec.Mode, verificationOutcomeGreen)
			case before.Status.Phase == courierv1alpha1.PhaseVerifying &&
				(after.Status.Phase == courierv1alpha1.PhaseFailed || after.Status.Phase == courierv1alpha1.PhaseHandedOff):
				rec.ObserveVerificationOutcome(after.Spec.Lane, after.Spec.Mode, verificationOutcomeRed)
			case before.Status.Phase == courierv1alpha1.PhaseVerifying &&
				after.Status.Phase == courierv1alpha1.PhaseNeedsHuman:
				rec.ObserveVerificationOutcome(after.Spec.Lane, after.Spec.Mode, verificationOutcomeUnobservable)
			}
		}
		if before.Status.PhaseEnteredAt != nil && !before.Status.PhaseEnteredAt.IsZero() {
			rec.ObservePhaseDuration(after.Spec.Lane, after.Spec.Mode,
				before.Status.Phase, now.Sub(before.Status.PhaseEnteredAt.Time))
		}
	}
	if after.Status.Restarts > before.Status.Restarts {
		rec.ObserveInfraRestarts(after.Spec.Lane, after.Spec.Mode, after.Status.Restarts-before.Status.Restarts)
	}
	// Telemetry can land after the first terminal transition (the harness
	// termination handoff patches status later), so tokens are counted as
	// per-kind deltas on every telemetry change: a nil→set telemetry with
	// values yields exactly the full amounts, later growth yields increments,
	// and an identical re-patch yields nothing. The derived Total is never
	// emitted.
	if !reflect.DeepEqual(before.Status.Telemetry, after.Status.Telemetry) &&
		after.Status.Telemetry != nil && after.Status.Telemetry.Tokens != nil {
		var beforeTokens courierv1alpha1.TokenUsage
		if before.Status.Telemetry != nil && before.Status.Telemetry.Tokens != nil {
			beforeTokens = *before.Status.Telemetry.Tokens
		}
		afterTokens := after.Status.Telemetry.Tokens
		pairs := []struct {
			kind          string
			after, before int64
		}{
			{tokenKinds[0], afterTokens.Input, beforeTokens.Input},
			{tokenKinds[1], afterTokens.Output, beforeTokens.Output},
			{tokenKinds[2], afterTokens.Reasoning, beforeTokens.Reasoning},
			{tokenKinds[3], afterTokens.CacheRead, beforeTokens.CacheRead},
			{tokenKinds[4], afterTokens.CacheWrite, beforeTokens.CacheWrite},
		}
		for _, p := range pairs {
			if d := p.after - p.before; d > 0 {
				rec.ObserveTokenDelta(after.Spec.Lane, after.Spec.Mode, p.kind, d)
			}
		}
	}
}

// reader returns the reader world reads go through, preferring the injected
// API reader and falling back to the cached client. SetupWithManager requires
// APIReader in production, so the fallback serves only direct-construction
// tests and the pod-loss confirmation never runs against cached state.
func (r *CoderRunReconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *CoderRunReconciler) statusWriter() status.PatchWriter {
	if r.StatusWriter != nil {
		return r.StatusWriter
	}
	return status.KubePatchWriter{Client: r.Client}
}

// hasCoordinatorContainer reports whether pod declares the coordinator
// container. The legacy coordinator pod and the secure topology's control pod
// both name it that way, while its worker and broker pods do not.
func hasCoordinatorContainer(pod *corev1.Pod) bool {
	for _, container := range pod.Spec.Containers {
		if container.Name == coordinatorContainerName {
			return true
		}
	}
	return false
}

// coordinatorPodOf returns the run's coordinator pod among pods: a pod owned
// by, or labeled for, the run that carries the coordinator container. A run
// whose control pod vanished is therefore recognized even while the rest of a
// secure topology survives. A coordinator that is being deleted is neither
// the live coordinator nor a confirmed loss, so the caller hands the
// judgement to the backstop's live read.
func coordinatorPodOf(pods []corev1.Pod, run *courierv1alpha1.CoderRun) *corev1.Pod {
	for i := range pods {
		pod := &pods[i]
		if !podBelongsToRun(pod, run) || !hasCoordinatorContainer(pod) {
			continue
		}
		if pod.DeletionTimestamp != nil {
			continue
		}
		return pod
	}
	return nil
}

// coordinatorPodUnrecoverable reports whether pod is a terminal-phase object
// (Failed or Succeeded) that records no coordinator termination status — an
// Evicted pod or one that failed scheduling, the shapes Kubernetes leaves
// when it never started or never reported the container. No exit code was
// ever reported, so no model outcome can be inferred from such an object:
// it is an unobservable dead coordinator, the same infrastructure loss as a
// vanished pod.
func coordinatorPodUnrecoverable(pod *corev1.Pod) bool {
	if pod.Status.Phase != corev1.PodFailed && pod.Status.Phase != corev1.PodSucceeded {
		return false
	}
	_, _, _, _, terminated := coordinatorTermination(pod)
	return !terminated
}

func podBelongsToRun(pod *corev1.Pod, run *courierv1alpha1.CoderRun) bool {
	if pod == nil || run == nil || pod.Namespace != run.Namespace {
		return false
	}
	for _, owner := range pod.OwnerReferences {
		if owner.Controller != nil && *owner.Controller && owner.Name == run.Name && owner.Kind == "CoderRun" {
			return true
		}
	}
	// Two run-label schemes are accepted: the digest-bounded executor value,
	// which topology.RunLabelValue renders identically by delegating to it,
	// and the legacy pre-digest truncation that pods created before the
	// digest scheme carry until they are replaced.
	label := pod.Labels[executor.LabelRun]
	return label == executor.RunLabelValue(run.Name) ||
		label == executor.LegacyRunLabelValue(run.Name)
}

type terminationMessage struct {
	Phase           string                                   `json:"phase"`
	Result          string                                   `json:"result"`
	ExitCode        int32                                    `json:"exit_code"`
	Reason          string                                   `json:"reason"`
	Outcome         string                                   `json:"outcome"`
	ResultKind      string                                   `json:"result_kind,omitempty"`
	PublishedHead   string                                   `json:"published_head,omitempty"`
	Category        string                                   `json:"category,omitempty"`
	Summary         *courierv1alpha1.RunTelemetry            `json:"summary"`
	WorkspaceSafety *courierv1alpha1.WorkspaceSafetyEvidence `json:"workspace_safety,omitempty"`
	// Escalation carries the escalation record of an escalated ending (#930).
	// The coordinator leaves the incarnation fence and the instant unstamped:
	// the operator stamps both when it records the escalation.
	Escalation *courierv1alpha1.Escalation `json:"escalation,omitempty"`
	// RebaseRefusal is the executor's bounded structured refusal evidence for
	// a rebase semantic conflict (#1077); absent on every other ending.
	RebaseRefusal *courierv1alpha1.RebaseRefusalEvidence `json:"rebase_refusal,omitempty"`
	// ProviderResetAfterSeconds is the producer-bounded (#866) quota-reset
	// hint on a capacity_exhausted ending: seconds from the validated handoff
	// until the exhausted allowance may return. Absent on every other ending,
	// where it carries no meaning.
	ProviderResetAfterSeconds int64 `json:"provider_reset_after_seconds,omitempty"`
	// Notice is the executor's bounded receipt for delivering the human-attention
	// notice on a needs-decision or external-blocker ending, carried apart from
	// the work outcome (#942). It is copied onto the terminal diagnostic only
	// after validation, and never read to decide the phase or result.
	Notice *courierv1alpha1.NoticeDelivery `json:"notice,omitempty"`
}

// maxEscalationTargetRunes bounds the escalation target the operator records.
// It matches the API's own bound on status.escalation.target, which
// kubebuilder's MaxLength=253 measures in Unicode code points, so a target
// that passes admission always passes here too — a multibyte target is never
// dropped for its byte length alone.
const maxEscalationTargetRunes = 253

// grantedEscalation validates an escalation record (#930) against the
// escalation target the run's lane grants the observed coordinator. The
// target is the lane's routing authority, never model text: a record naming
// any target other than the granted one — compared verbatim, so a padded
// spelling is rejected here exactly as the broker rejects it — or one that
// fails the shared bounds and brief validation yields nil, so a misdirected
// declaration is never believed or forwarded to the source.
func grantedEscalation(in *courierv1alpha1.Escalation, grantedTarget string) *courierv1alpha1.Escalation {
	record := boundedEscalation(in)
	if record == nil || grantedTarget == "" || in.Target != grantedTarget {
		return nil
	}
	return record
}

// boundedEscalation validates an escalation record carried by a termination
// handoff (#930). The record is trusted whole: an out-of-bound target, a
// brief that fails the shared validation, or an absent record yields nil, so
// a malformed declaration is never partially believed. Bounds only: the
// caller checks the target against the lane's grant.
func boundedEscalation(in *courierv1alpha1.Escalation) *courierv1alpha1.Escalation {
	if in == nil {
		return nil
	}
	target := strings.TrimSpace(in.Target)
	if target == "" || utf8.RuneCountInString(target) > maxEscalationTargetRunes {
		return nil
	}
	brief := in.Brief
	if err := executor.ValidateEscalationBrief(&brief); err != nil {
		return nil
	}
	return &courierv1alpha1.Escalation{
		Target: target,
		Brief: courierv1alpha1.EscalationBrief{
			DecisionNeeded:         brief.DecisionNeeded,
			AlternativesConsidered: append([]string(nil), brief.AlternativesConsidered...),
			Evidence:               brief.Evidence,
			WorkCompleted:          brief.WorkCompleted,
		},
	}
}

func boundedWorkspaceSafety(in *courierv1alpha1.WorkspaceSafetyEvidence) *courierv1alpha1.WorkspaceSafetyEvidence {
	if in == nil || (in.State != "clean" && in.State != "dirty" && in.State != "empty" && in.State != "unknown" && in.State != "pushed") {
		return nil
	}
	bound := func(value string, max int) string {
		if len(value) > max {
			return ""
		}
		return value
	}
	return &courierv1alpha1.WorkspaceSafetyEvidence{State: in.State, Branch: bound(in.Branch, 256), Head: bound(in.Head, 128), RemoteHead: bound(in.RemoteHead, 128)}
}

// boundedNoticeDelivery validates the notice receipt a validated handoff carried
// (#942). Only a known delivery state survives; an unknown state or an
// over-long identifier is dropped rather than persisted, so a malformed or
// inflated handoff can never reach the durable status or the read model. The
// receipt never changes the phase, result, or category — it is copied beside
// them.
func boundedNoticeDelivery(in *courierv1alpha1.NoticeDelivery) *courierv1alpha1.NoticeDelivery {
	if in == nil {
		return nil
	}
	switch in.State {
	case courierv1alpha1.NoticeDeliveryNotAttempted,
		courierv1alpha1.NoticeDeliveryPosted,
		courierv1alpha1.NoticeDeliveryFailed,
		courierv1alpha1.NoticeDeliveryUnknown:
	default:
		return nil
	}
	bound := func(value string, max int) string {
		if len(value) > max {
			return ""
		}
		return value
	}
	return &courierv1alpha1.NoticeDelivery{
		State:     in.State,
		NoticeID:  bound(in.NoticeID, 128),
		CommentID: bound(in.CommentID, 128),
	}
}

// boundedRebaseRefusal re-bounds the executor's refusal evidence before it
// reaches the durable status (#1077): the executor already bounded it, but a
// handoff this operator did not produce must never write an oversized or
// control-character-bearing value onto the run.
func boundedRebaseRefusal(in *courierv1alpha1.RebaseRefusalEvidence) *courierv1alpha1.RebaseRefusalEvidence {
	if in == nil || strings.TrimSpace(in.Kind) == "" {
		return nil
	}
	kind := strings.TrimSpace(in.Kind)
	if utf8.RuneCountInString(kind) > 64 {
		kind = string([]rune(kind)[:64])
	}
	files := make([]string, 0, len(in.ConflictingFiles))
	for _, file := range in.ConflictingFiles {
		file = strings.TrimSpace(file)
		if file == "" || utf8.RuneCountInString(file) > 200 || hasControlChar(file) {
			continue
		}
		files = append(files, file)
		if len(files) == 20 {
			break
		}
	}
	explanation := terminalDiagnosticRedactor.Redact(strings.TrimSpace(in.Explanation))
	if utf8.RuneCountInString(explanation) > 1000 {
		explanation = string([]rune(explanation)[:1000])
	}
	baseRef := strings.TrimSpace(in.BaseRef)
	if utf8.RuneCountInString(baseRef) > 200 {
		baseRef = string([]rune(baseRef)[:200])
	}
	remoteHead := strings.TrimSpace(in.ExpectedRemoteHead)
	if utf8.RuneCountInString(remoteHead) > 100 {
		remoteHead = string([]rune(remoteHead)[:100])
	}
	return &courierv1alpha1.RebaseRefusalEvidence{
		Kind:               kind,
		ConflictingFiles:   files,
		Explanation:        explanation,
		BaseRef:            baseRef,
		ExpectedRemoteHead: remoteHead,
	}
}

// hasControlChar reports whether text carries a C0 control character or DEL.
func hasControlChar(text string) bool {
	for _, r := range text {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func validTerminationPhaseResult(exitCode int32, phase, result string) bool {
	switch exitCode {
	case 0:
		return phase == "Verifying" && result == "success"
	case 2:
		return phase == "NeedsHuman" && result == "needs-human"
	case exitDeclaredNoChange:
		return phase == "NoChangeNeeded" && result == "success"
	default:
		return phase == "Failed" && result == "failure"
	}
}

// coordinatorContainerStart returns the coordinator container's start time as
// the pod's status records it: the Running state while the container is up,
// the Terminated state once it has exited. A zero result means the pod never
// reached a recorded start, which leaves StartedAt unset.
func coordinatorContainerStart(pod *corev1.Pod) time.Time {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name != coordinatorContainerName {
			continue
		}
		if cs.State.Running != nil {
			return cs.State.Running.StartedAt.Time
		}
		if cs.State.Terminated != nil {
			return cs.State.Terminated.StartedAt.Time
		}
	}
	return time.Time{}
}

// durationString renders a duration in Go format, clamping a negative value
// (clock skew between the kubelet and the apiserver) to zero.
func durationString(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	return d.Round(time.Second).String()
}

const handoffPrefix = "COURIER_TERMINATION "

func parseCoordinatorTermination(pod *corev1.Pod) (terminationMessage, bool) {
	if pod == nil {
		return terminationMessage{}, false
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name != coordinatorContainerName || status.State.Terminated == nil {
			continue
		}
		terminated := status.State.Terminated
		var message terminationMessage
		rawMessage := strings.TrimSpace(terminated.Message)
		payload, ok := strings.CutPrefix(rawMessage, handoffPrefix)
		if !ok || json.Unmarshal([]byte(payload), &message) != nil || message.ExitCode != terminated.ExitCode || !validTerminationPhaseResult(terminated.ExitCode, message.Phase, message.Result) {
			return terminationMessage{}, false
		}
		return message, true
	}
	return terminationMessage{}, false
}

func coordinatorHandoffCategory(pod *corev1.Pod) string {
	message, valid := parseCoordinatorTermination(pod)
	if !valid {
		return ""
	}
	return strings.TrimSpace(message.Category)
}

func coordinatorHandoffValid(pod *corev1.Pod) bool {
	_, valid := parseCoordinatorTermination(pod)
	return valid
}

// providerResetDeadline turns the validated capacity-exhaustion handoff's
// quota-reset hint (#866) into an absolute deadline stamped with the
// operator's clock. The direction of trust is one-way and conservative: an
// overlong-but-bounded host hint only ever delays re-claim up to the 24h
// horizon, so a slow host cannot hammer; a missing, malformed, zero,
// negative, or beyond-horizon value never invents a reset time, and the
// cooldown falls back to the plain window. Only a validated handoff whose
// declared outcome is capacity exhaustion is read at all.
func providerResetDeadline(now time.Time, pod *corev1.Pod) (*metav1.Time, bool) {
	message, valid := parseCoordinatorTermination(pod)
	if !valid || message.Outcome != string(executor.OutcomeCapacityExhausted) {
		return nil, false
	}
	seconds := message.ProviderResetAfterSeconds
	if seconds <= 0 || seconds > int64(capacityProviderResetHorizon/time.Second) {
		return nil, false
	}
	return &metav1.Time{Time: now.UTC().Add(time.Duration(seconds) * time.Second)}, true
}

// coordinatorHandoffNotice reads the notice-delivery receipt a validated
// termination handoff carried and returns it bounded and validated (#942). An
// absent or invalid receipt yields nil; the read is advisory and never decides
// the run's phase, result, or category.
func coordinatorHandoffNotice(pod *corev1.Pod) *courierv1alpha1.NoticeDelivery {
	message, valid := parseCoordinatorTermination(pod)
	if !valid {
		return nil
	}
	return boundedNoticeDelivery(message.Notice)
}

func coordinatorTermination(pod *corev1.Pod) (int32, string, string, *courierv1alpha1.RunTelemetry, bool) {
	if pod == nil {
		return 0, "", "", nil, false
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name != coordinatorContainerName || status.State.Terminated == nil {
			continue
		}
		terminated := status.State.Terminated
		code, reason, outcome := terminated.ExitCode, "", ""
		var summary *courierv1alpha1.RunTelemetry
		if message, valid := parseCoordinatorTermination(pod); valid {
			reason, outcome = strings.TrimSpace(message.Reason), strings.TrimSpace(message.Outcome)
			summary = message.Summary
		}
		return code, reason, outcome, summary, true
	}
	return 0, "", "", nil, false
}

// exitDeclaredNoChange is the executor's verified no_change_needed exit.
const exitDeclaredNoChange = 3

// outcomeBlockedExternal is the executor's declared external-prerequisite
// outcome, carried in the trusted termination handoff on exit 2.
const outcomeBlockedExternal = "blocked_external"

// outcomeEscalated is the executor's declared escalation outcome (#930),
// carried in the trusted termination handoff on exit 2. It marks a lane
// transfer, so the ending parks like a decision without being one.
const outcomeEscalated = "escalated"

// exitNeedsHuman is the executor's NeedsHuman exit: a declared decision or
// external block, or a guard refusal.
const exitNeedsHuman = 2

// trustedForgeUnavailableHandoff reports the exact #455 pairing that shares
// the capacity-exhausted workspace-safety evidence gate: the executor
// declared blocked_external while the same validated termination handoff
// carries the forge-unavailable diagnostic category — the transient
// forge-read ending where the world was never observed and the published
// work must stay recoverable. Any other blocked_external declaration is a
// task-shaped prerequisite block and never opens this gate.
func trustedForgeUnavailableHandoff(pod *corev1.Pod, terminationOutcome string) bool {
	return terminationOutcome == string(executor.OutcomeBlockedExternal) &&
		coordinatorHandoffCategory(pod) == string(courierv1alpha1.TerminalDiagnosticCategoryForgeUnavailable)
}

// outcomeCapacityExhausted is the executor's affirmative structured
// declaration that execution capacity was confirmed exhausted (#320/#327).
// It arrives only through the trusted termination handoff — never inferred
// from transport status — and routes the run to the recoverable
// BlockedExternal capacity path instead of a failure or a human park.
const outcomeCapacityExhausted = "capacity_exhausted"

// phaseForExit maps the executor's exit code and declared outcome to the run's
// next phase. A fix-pr no_change_needed declaration is settled against the
// world, not the coordinator's word: it is routed to Verifying, which reaches
// Done only when the PR is already merged and AwaitingReview only after stable
// green checks. A blocked_external declaration becomes a recoverable
// dependency block; a needs_decision declaration (or any exit 2 without a
// recognized external-block outcome) remains NeedsHuman. Other failure exits
// remain Failed. This is the legacy classification contract: a native run
// whose trusted terminal result exists is classified by
// phaseForNativeResult instead (#127).
func phaseForExit(mode courierv1alpha1.Mode, exitCode int32, outcome string) courierv1alpha1.Phase {
	switch exitCode {
	case 0:
		return courierv1alpha1.PhaseVerifying
	case 2:
		if outcome == outcomeBlockedExternal || outcome == outcomeCapacityExhausted {
			// A confirmed capacity exhaustion is a recoverable wait on an
			// external resource, not a verdict on the work and not a human
			// park; the diagnostic category keeps it distinguishable from a
			// task-shaped external block (#327).
			return courierv1alpha1.PhaseBlockedExternal
		}
		return courierv1alpha1.PhaseNeedsHuman
	case exitDeclaredNoChange:
		switch mode {
		case courierv1alpha1.ModeFixPR, courierv1alpha1.ModeRebase:
			return courierv1alpha1.PhaseVerifying
		case courierv1alpha1.ModeResolveIssue:
			// A legacy shim's resolve-issue no_change ending is evidence-incomplete
			// by construction — the shim records no durable close proposal — so it
			// parks NeedsHuman exactly like the native ending's ungrounded default,
			// and the caller still re-checks a fenced proposal before terminalizing.
			// It never reaches AwaitingReview, whose source state would claim an
			// unverified pull request is in review (#720).
			return courierv1alpha1.PhaseNeedsHuman
		}
		return courierv1alpha1.PhaseAwaitingReview
	default:
		return courierv1alpha1.PhaseFailed
	}
}

// nativeResultKindOf reports the trusted native terminal result kind a valid
// termination handoff carries (#127), or empty when the message carries none
// or an unrecognized one — an unknown kind is never a classification.
func nativeResultKindOf(message terminationMessage) courierv1alpha1.NativeResultKind {
	switch kind := courierv1alpha1.NativeResultKind(strings.TrimSpace(message.ResultKind)); kind {
	case courierv1alpha1.NativeResultPublished, courierv1alpha1.NativeResultNoChange,
		courierv1alpha1.NativeResultNeedsHuman, courierv1alpha1.NativeResultEscalated,
		courierv1alpha1.NativeResultBlockedExternal,
		courierv1alpha1.NativeResultCapacityExhausted, courierv1alpha1.NativeResultBudgetExhausted,
		courierv1alpha1.NativeResultWorkloadFailed,
		courierv1alpha1.NativeResultInfrastructureFailed:
		return kind
	default:
		return ""
	}
}

// trustedNativeResult returns the trusted native coordinator terminal result
// that classifies this coordinator pod's termination, when one exists (#127).
// The persisted status result is authoritative when it fences to this pod's
// UID — the fence that keeps a stale incarnation's result from classifying a
// replacement's termination; otherwise the pod's own validated termination
// handoff carries the kind as the fallback channel for a status write that
// never landed. A run with neither has no trusted result and keeps the legacy
// exit-code classification.
func trustedNativeResult(run *courierv1alpha1.CoderRun, pod *corev1.Pod) (courierv1alpha1.NativeResult, bool) {
	if pod == nil {
		return courierv1alpha1.NativeResult{}, false
	}
	if result := run.Status.NativeResult; result != nil &&
		result.CoordinatorPodUID == string(pod.UID) && nativeResultKindOf(terminationMessage{ResultKind: string(result.Kind)}) != "" {
		return *result, true
	}
	if message, valid := parseCoordinatorTermination(pod); valid {
		if kind := nativeResultKindOf(message); kind != "" {
			result := courierv1alpha1.NativeResult{Kind: kind, Reason: strings.TrimSpace(message.Reason)}
			if kind == courierv1alpha1.NativeResultPublished && message.ExitCode == 0 && couriergit.ValidOID(message.PublishedHead) {
				result.PublishedHead = message.PublishedHead
			}
			return result, true
		}
	}
	return courierv1alpha1.NativeResult{}, false
}

// escalatedEnding reports whether the ending is an escalation (#930). A
// trusted native result is authoritative: when one exists, only its kind can
// declare an escalation — a handoff declaring escalated cannot turn another
// trusted ending (a workload failure, say) into an escalation. Without a
// trusted result, the outcome the handoff carries decides.
func escalatedEnding(terminationOutcome string, trustedKind courierv1alpha1.NativeResultKind) bool {
	if trustedKind != "" {
		return trustedKind == courierv1alpha1.NativeResultEscalated
	}
	return strings.TrimSpace(terminationOutcome) == outcomeEscalated
}

// phaseForNativeResult maps the trusted native terminal result onto the run's
// next phase (#127). The routes mirror the legacy exit-code mapping exactly —
// a published or no-change result still only hands the run to the operator's
// own world verification, never to a successful AwaitingReview on the
// coordinator's word. An infrastructure failure is not mapped here: it is the
// relaunch/resume case the caller routes through the crashloop-bounded
// relaunch before any terminal phase is chosen (HARNESS.md §8).
func phaseForNativeResult(mode courierv1alpha1.Mode, kind courierv1alpha1.NativeResultKind) courierv1alpha1.Phase {
	switch kind {
	case courierv1alpha1.NativeResultPublished:
		return courierv1alpha1.PhaseVerifying
	case courierv1alpha1.NativeResultNoChange:
		if mode == courierv1alpha1.ModeFixPR || mode == courierv1alpha1.ModeRebase {
			return courierv1alpha1.PhaseVerifying
		}
		if mode == courierv1alpha1.ModeResolveIssue {
			// A resolve-issue no_change is not a declared question: it claims the
			// ask is already satisfied by existing work. It parks NeedsHuman by
			// default (no grounded proposal) and is upgraded to AlreadyDone by
			// the caller when the coordinator's incarnation-fenced close proposal
			// is present. It never routes to AwaitingReview, which would imply an
			// unverified pull request awaiting review.
			return courierv1alpha1.PhaseNeedsHuman
		}
		return courierv1alpha1.PhaseAwaitingReview
	case courierv1alpha1.NativeResultNeedsHuman:
		return courierv1alpha1.PhaseNeedsHuman
	case courierv1alpha1.NativeResultEscalated:
		// An escalated ending parks like a decision without being one: the
		// work moved to the lane's escalation target, so the run is never
		// failed and never consumes a failed-attempt budget.
		return courierv1alpha1.PhaseNeedsHuman
	case courierv1alpha1.NativeResultBlockedExternal, courierv1alpha1.NativeResultCapacityExhausted:
		return courierv1alpha1.PhaseBlockedExternal
	default:
		// workload_failed and any unmapped kind fail closed onto the terminal
		// failure verdict on the work.
		return courierv1alpha1.PhaseFailed
	}
}

// infrastructureFailureReason is the human-facing cause a trusted
// infrastructure-failure relaunch event carries (#127).
const infrastructureFailureEventReason = "coordinator reported an infrastructure failure"

// infrastructureFailureCeilingReason is the human-facing cause the ceiling
// hand-off carries when trusted infrastructure failures accumulated to the
// restart ceiling (#127).
const infrastructureFailureCeilingReason = "coordinator infrastructure failures reached the infrastructure restart ceiling"

// relaunchInfrastructureFailure is the recovery route for a coordinator that
// ended with a trusted infrastructure-failure result (#127): the
// infrastructure failed around the work — a model gateway or stream failure,
// a status write that will not land, a publication transport failure — so the
// ending is never a terminal verdict on the work. The run relaunches and
// resumes from durable state exactly like pod loss, bounded by the same
// crashloop ceiling, after the terminated pod is deleted so the
// deterministic name is free for the replacement. At the ceiling the run is
// handed to a human and the terminated pod is preserved as the ending's only
// record of the cause, exactly as the wedge and pod-loss paths preserve an
// unrecoverable object. A delete that conflicts re-observes instead of
// charging: the next reconcile re-classifies the same terminated pod.
func (r *CoderRunReconciler) relaunchInfrastructureFailure(ctx context.Context, run *courierv1alpha1.CoderRun, pod *corev1.Pod, trusted courierv1alpha1.NativeResult) (ctrl.Result, error) {
	// For secure runs the surviving round — the untrusted worker and the
	// credentialed broker — must not outlive the supervisor: the loss is
	// confirmed by the trusted result, so the fence runs on this reconcile
	// exactly as the pod-loss paths do (#215).
	if r.Secure != nil {
		if err := r.Secure.Fence(ctx, run); err != nil {
			return ctrl.Result{}, err
		}
	}
	diagnostic := buildTerminalDiagnostic(r.clock(), nil, "", "", "", false, pod, trusted.Kind)
	if run.Status.Restarts < r.maxRestarts() {
		if err := r.deleteObservedPod(ctx, pod); err != nil {
			if apierrors.IsConflict(err) {
				// The pod changed between observation and deletion: re-observe
				// instead of acting on a world that no longer exists.
				return ctrl.Result{RequeueAfter: observationRequeueDelay}, nil
			}
			return ctrl.Result{}, err
		}
		present, err := coordinatorObjectPresentLive(ctx, r.reader(), run)
		if err != nil || present {
			// The deterministic name is not provably free yet; the charge is
			// deferred until a live read shows the object gone, so one
			// physical ending is charged exactly once.
			return ctrl.Result{RequeueAfter: observationRequeueDelay}, nil
		}
	}
	return r.relaunchAfterInfraLoss(ctx, run, infrastructureFailureCeilingReason, infrastructureFailureEventReason, diagnostic)
}
