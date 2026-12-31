package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/source"
)

// defaultCapacityCooldownWindow bounds how long an exhausted capacity
// identity pauses new discovery and admission after a confirmed exhaustion
// (#327). It is a bounded re-claim control, not a provider reset time: the
// real reset belongs to the provider and Courier never invents one, so the
// window is the floor when no reliable hint exists — it only guarantees the
// exhausted capacity stops hammering while unrelated capacity keeps working,
// and a still-dead pool simply re-enters the window on its next confirmed
// exhaustion. A validated provider reset hint on the exhaustion handoff
// extends the deadline past this floor (#866); the window itself remains
// anti-hammering, never an invented reset.
const defaultCapacityCooldownWindow = 15 * time.Minute

// capacityProviderResetHorizon bounds how far a validated provider reset
// hint (#866) may extend a cooldown deadline. It is the shared producer-side
// bound, so a rendered hint and the operator's check cannot drift: the
// capture path rejects hints past it, and the cooldown fold re-checks it
// defensively against durable evidence, so no value — crafted, drifted, or
// clock-skewed — can hold a capacity identity past the horizon.
const capacityProviderResetHorizon = executor.ProviderResetHorizon

// Capacity-recovery condition reasons written on CoderRun.Status.Conditions
// under ConditionCapacityRecovery. Settled is the only success; Unsupported,
// Stale, and UnsafeWork stop automatic attempts and wait for an operator or
// a source-side mechanism; PendingWriters and Retryable re-drive on a bounded
// timer.
const (
	capacityRecoverySettled        = "Settled"
	capacityRecoveryUnsupported    = "Unsupported"
	capacityRecoveryStale          = "Stale"
	capacityRecoveryUnsafeWork     = "UnsafeWork"
	capacityRecoveryPendingWriters = "PendingWriters"
	capacityRecoveryRetryable      = "Retryable"
)

const conditionCapacityCooldownRecorded = "CapacityCooldownRecorded"

func capacityCooldownRecorded(run *courierv1alpha1.CoderRun) bool {
	condition := apimeta.FindStatusCondition(run.Status.Conditions, conditionCapacityCooldownRecorded)
	return condition != nil && condition.Status == metav1.ConditionTrue
}

func (r *CoderRunReconciler) capacityCooldownWindow() time.Duration {
	if r.CapacityCooldownWindow > 0 {
		return r.CapacityCooldownWindow
	}
	return defaultCapacityCooldownWindow
}

// isCapacityExhaustionRun reports a run that ended on a recoverable capacity
// handoff: the BlockedExternal phase carrying one of the durable capacity
// categories — the confirmed capacity exhaustion, the model-provider
// availability handoff (provider-unavailable), the forge-read availability
// handoff (forge-unavailable), or the spent model/agent child-process budget
// (model-transport-error). All of them mean "this capacity could not complete
// the attempt for availability reasons"; none is a task-correctness verdict.
// Phase and category are both required — a plain external block is not a
// capacity event, and a capacity category on any other phase proves nothing
// this path may act on.
func isCapacityExhaustionRun(run *courierv1alpha1.CoderRun) bool {
	if run == nil || run.Status.Phase != courierv1alpha1.PhaseBlockedExternal || run.Status.TerminalDiagnostic == nil {
		return false
	}
	switch run.Status.TerminalDiagnostic.Category {
	case courierv1alpha1.TerminalDiagnosticCategoryCapacityExhaustion,
		courierv1alpha1.TerminalDiagnosticCategoryProviderUnavailable,
		courierv1alpha1.TerminalDiagnosticCategoryForgeUnavailable,
		courierv1alpha1.TerminalDiagnosticCategoryModelTransportError:
		return true
	}
	return false
}

// capacityRecoveryPending reports an exhaustion run whose fenced settlement
// has not reached a durable automation-stopping state. True means a later
// reconcile (or a restarted controller) should re-drive settlement.
func capacityRecoveryPending(run *courierv1alpha1.CoderRun) bool {
	if !isCapacityExhaustionRun(run) {
		return false
	}
	cond := apimeta.FindStatusCondition(run.Status.Conditions, courierv1alpha1.ConditionCapacityRecovery)
	if cond == nil {
		return true
	}
	if cond.Status == metav1.ConditionTrue && cond.Reason == capacityRecoverySettled {
		return false
	}
	switch cond.Reason {
	case capacityRecoveryUnsupported, capacityRecoveryStale, capacityRecoveryUnsafeWork:
		return false
	}
	return true
}

// recoverCapacityExhaustion drives the #327 recovery settlement for one
// exhaustion run: it records the capacity cooldown, refuses to release while
// any writer for the run is still alive or the unpushed-work state is
// unresolved, then settles the attempt through the adapter's optional fenced
// CapacityRecovery boundary. Every outcome is persisted as the run's
// CapacityRecovery condition so a controller restart re-derives exactly this
// decision from the cluster. An adapter without the capability is recorded
// Unsupported — the core never simulates fencing with ordinary Release.
func (r *CoderRunReconciler) recoverCapacityExhaustion(ctx context.Context, run *courierv1alpha1.CoderRun, adapter source.Adapter, item source.WorkItem) (ctrl.Result, error) {
	// Cooldown registration depends only on the trusted persisted diagnostic,
	// never on source report availability.
	if err := r.recordCapacityCooldown(ctx, run); err != nil {
		return ctrl.Result{}, err
	}
	// Ownership handoff remains gated on the positively accepted report.
	report := apimeta.FindStatusCondition(run.Status.Conditions, lifecycleReportedCondition)
	if report == nil || report.Status != metav1.ConditionTrue {
		return ctrl.Result{}, nil
	}
	if report.Reason == "Superseded" {
		// A newer source generation owns the work; this attempt must not
		// settle or release anything, fenced or not.
		return ctrl.Result{}, r.setCapacityRecovery(ctx, run, metav1.ConditionFalse, capacityRecoveryStale,
			"the lifecycle report was superseded; a newer source attempt owns the work")
	}

	// Never allow overlapping writers: settlement waits until every pod of
	// this run's topology has terminated, so a draining worker can never
	// write after ownership moves.
	var pods corev1.PodList
	if err := r.reader().List(ctx, &pods, client.InNamespace(run.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !podBelongsToRun(pod, run) || pod.Labels[executor.LabelComponent] == executor.GitGuardComponentName {
			continue
		}
		if !pod.DeletionTimestamp.IsZero() || (pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed) {
			return ctrl.Result{RequeueAfter: observationRequeueDelay}, r.setCapacityRecovery(ctx, run, metav1.ConditionFalse, capacityRecoveryPendingWriters,
				"run topology still has live pods; settlement waits for every writer to terminate")
		}
	}

	if !safeCapacityWorkspace(run.Status.WorkspaceSafety, run.Status.Branch, run.Status.HeadSHA) {
		return ctrl.Result{}, r.setCapacityRecovery(ctx, run, metav1.ConditionFalse, capacityRecoveryUnsafeWork,
			"trusted workspace evidence does not prove partial work is safely held remotely; ownership remains held")
	}

	preparer, ok := adapter.(source.CapacityRecoveryPreparer)
	if !ok {
		return ctrl.Result{}, r.setCapacityRecovery(ctx, run, metav1.ConditionFalse, capacityRecoveryUnsupported,
			"source does not provide authoritative capacity-recovery proof; ownership remains held")
	}
	key := capacitySettlementKey(run)
	proof, err := preparer.PrepareCapacityRecovery(ctx, item, source.CapacityRecoveryAttempt{RunUID: string(run.UID), IdempotencyKey: key})
	if err != nil {
		if errors.Is(err, source.ErrStaleCapacitySettlement) || errors.Is(err, source.ErrSuperseded) {
			return ctrl.Result{}, r.setCapacityRecovery(ctx, run, metav1.ConditionFalse, capacityRecoveryStale, err.Error())
		}
		if errors.Is(err, source.ErrUnsupportedCapacityRecovery) {
			return ctrl.Result{}, r.setCapacityRecovery(ctx, run, metav1.ConditionFalse, capacityRecoveryUnsupported, err.Error())
		}
		return ctrl.Result{RequeueAfter: lifecycleReportRequeueDelay}, r.setCapacityRecovery(ctx, run, metav1.ConditionFalse, capacityRecoveryRetryable, err.Error())
	}
	if proof.FenceToken == "" || proof.WorkIdentity == "" || proof.SafetyProof == "" {
		return ctrl.Result{}, r.setCapacityRecovery(ctx, run, metav1.ConditionFalse, capacityRecoveryUnsafeWork,
			"source returned incomplete authoritative safety proof; ownership remains held")
	}
	handoff := source.CapacityHandoff{FenceToken: proof.FenceToken, IdempotencyKey: key, WorkIdentity: proof.WorkIdentity, Branch: proof.Branch, PR: proof.PR}
	lane := &courierv1alpha1.LaneProfile{}
	if err := r.reader().Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: run.Spec.Lane}, lane); err == nil {
		handoff.CapacityIdentity = lane.CapacityIdentity()
	} else {
		return ctrl.Result{}, r.setCapacityRecovery(ctx, run, metav1.ConditionFalse, capacityRecoveryRetryable, "read capacity identity for source settlement: "+err.Error())
	}
	recovery, ok := adapter.(source.CapacityRecovery)
	if !ok {
		return ctrl.Result{}, r.setCapacityRecovery(ctx, run, metav1.ConditionFalse, capacityRecoveryUnsupported,
			"source cannot atomically settle capacity recovery; ownership remains held")
	}
	if err := recovery.SettleCapacityExhaustion(ctx, item, handoff); err != nil {
		if errors.Is(err, source.ErrStaleCapacitySettlement) || errors.Is(err, source.ErrSuperseded) {
			return ctrl.Result{}, r.setCapacityRecovery(ctx, run, metav1.ConditionFalse, capacityRecoveryStale, err.Error())
		}
		if errors.Is(err, source.ErrUnsupportedCapacityRecovery) {
			return ctrl.Result{}, r.setCapacityRecovery(ctx, run, metav1.ConditionFalse, capacityRecoveryUnsupported, err.Error())
		}
		return ctrl.Result{RequeueAfter: lifecycleReportRequeueDelay}, r.setCapacityRecovery(ctx, run, metav1.ConditionFalse, capacityRecoveryRetryable, err.Error())
	}
	return ctrl.Result{}, r.setCapacityRecovery(ctx, run, metav1.ConditionTrue, capacityRecoverySettled,
		"source accepted authoritative safe handoff and settled this attempt")
}

func safeCapacityWorkspace(evidence *courierv1alpha1.WorkspaceSafetyEvidence, branch, head string) bool {
	if evidence == nil {
		return false
	}
	switch evidence.State {
	case "empty":
		return true
	case "pushed":
		// Production evidence names the private integration branch, not the
		// remote work branch; either naming is safe once head and remote
		// head agree.
		return evidence.RemoteHead != "" && evidence.Head != "" && evidence.RemoteHead == evidence.Head &&
			branch != "" && (evidence.Branch == branch || evidence.Branch == "integration")
	default:
		return false
	}
}

// recordCapacityCooldown stamps (or monotonically extends) the capacity
// identity's cooldown on its LaneProfile status. The write is idempotent per
// run: a retried recovery for the same run never double-counts, and a newer
// exhaustion from a different run extends the window so repeatedly failing
// capacity keeps pausing. Unrelated capacity identities are untouched.
// capacityCooldownEpoch names the park epoch a cooldown marker covers: the
// wake count of the run's current park record, or "initial" before any park
// exists. A re-exhaustion after a wake reuses the first park's ParkedAt, so
// the epoch — not the timestamp — distinguishes a new exhaustion cycle.
func capacityCooldownEpoch(run *courierv1alpha1.CoderRun) string {
	if run.Status.CapacityPark != nil {
		return fmt.Sprintf("wake:%d", run.Status.CapacityPark.WakeAttempts)
	}
	return "initial"
}

func (r *CoderRunReconciler) recordCapacityCooldown(ctx context.Context, run *courierv1alpha1.CoderRun) error {
	// Persist an attempt-owned event marker before changing shared lane state.
	// This makes retries and A/B/A interleavings idempotent without a growing
	// history list on the LaneProfile. A marker from an earlier park epoch
	// does not cover a new exhaustion: when the current park's epoch differs
	// from the marker's recorded epoch, clear the marker so the write below
	// records a new transition time the lane recompute extends the window
	// from.
	if marker := apimeta.FindStatusCondition(run.Status.Conditions, conditionCapacityCooldownRecorded); marker != nil && marker.Status == metav1.ConditionTrue &&
		((strings.Contains(marker.Message, "epoch ") && !strings.Contains(marker.Message, "epoch "+capacityCooldownEpoch(run))) ||
			(run.Status.CapacityPark != nil && !run.Status.CapacityPark.ParkedAt.IsZero() &&
				run.Status.CapacityPark.ParkedAt.After(marker.LastTransitionTime.Time))) {
		conditions := run.Status.Conditions[:0]
		for _, condition := range run.Status.Conditions {
			if condition.Type != conditionCapacityCooldownRecorded {
				conditions = append(conditions, condition)
			}
		}
		run.Status.Conditions = conditions
	}
	if !capacityCooldownRecorded(run) {
		before := run.DeepCopy()
		apimeta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
			Type: conditionCapacityCooldownRecorded, Status: metav1.ConditionTrue,
			Reason: "Recorded", Message: fmt.Sprintf("confirmed capacity exhaustion registered (epoch %s)", capacityCooldownEpoch(run)),
			LastTransitionTime: metav1.NewTime(r.clock()),
		})
		if err := r.patchStatus(ctx, before, run); err != nil {
			return err
		}
	}
	// Always recompute the lane cooldown from durable markers: the marker
	// write above is only the first write, and a retry must repair a lane
	// write lost to a stop or conflict rather than trusting the marker.
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		return r.recordCapacityCooldownLane(ctx, run)
	})
}

func (r *CoderRunReconciler) recordCapacityCooldownLane(ctx context.Context, run *courierv1alpha1.CoderRun) error {
	lane := &courierv1alpha1.LaneProfile{}
	if err := r.reader().Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: run.Spec.Lane}, lane); err != nil {
		if apierrors.IsNotFound(err) {
			// The lane object is gone; there is no capacity identity left to
			// cool down. Settlement proceeds — the source side is still the
			// authority on ownership.
			log.FromContext(ctx).Info("capacity cooldown skipped: LaneProfile no longer exists",
				"run", run.Name, "lane", run.Spec.Lane)
			return nil
		}
		return fmt.Errorf("get LaneProfile %s/%s: %w", run.Namespace, run.Spec.Lane, err)
	}
	identity := lane.CapacityIdentity()
	// Recompute the active window from durable per-run first-event timestamps.
	// This makes cross-object patch gaps harmless and bounds the evidence by
	// the cooldown window rather than accumulating a lane-owned history list.
	var runs courierv1alpha1.CoderRunList
	if err := r.reader().List(ctx, &runs, client.InNamespace(run.Namespace)); err != nil {
		return fmt.Errorf("list capacity exhaustion evidence: %w", err)
	}
	var lanes courierv1alpha1.LaneProfileList
	if err := r.reader().List(ctx, &lanes, client.InNamespace(run.Namespace)); err != nil {
		return fmt.Errorf("list capacity evidence lanes: %w", err)
	}
	laneByName := make(map[string]*courierv1alpha1.LaneProfile, len(lanes.Items))
	for i := range lanes.Items {
		laneByName[lanes.Items[i].Name] = &lanes.Items[i]
	}
	// The run may have been patched through the direct client while this list
	// came from a lagging cache. Overlay it so its event is never undercounted.
	foundCurrent := false
	for i := range runs.Items {
		if runs.Items[i].UID == run.UID && runs.Items[i].Name == run.Name {
			runs.Items[i] = *run.DeepCopy()
			foundCurrent = true
			break
		}
	}
	if !foundCurrent {
		runs.Items = append(runs.Items, *run.DeepCopy())
	}
	now := r.clock().UTC()
	window := r.capacityCooldownWindow()
	count := 0
	var latest time.Time
	latestRun := ""
	var eligible time.Time
	for i := range runs.Items {
		event := &runs.Items[i]
		if !isCapacityExhaustionRun(event) || event.Spec.Lane == "" {
			continue
		}
		eventLane := laneByName[event.Spec.Lane]
		if eventLane == nil || eventLane.CapacityIdentity() != identity {
			continue
		}
		marker := apimeta.FindStatusCondition(event.Status.Conditions, conditionCapacityCooldownRecorded)
		if marker == nil || marker.Status != metav1.ConditionTrue {
			continue
		}
		// Each qualifying event contributes a deadline: the window end from
		// its marker, extended by the durable provider reset hint when the
		// event's own confirmed-exhaustion diagnostic carries one and it is
		// later (#866). The horizon re-check is defensive — capture bounded
		// the hint already, but durable state must never hold a lane past it.
		deadline := marker.LastTransitionTime.Time.Add(window)
		if diagnostic := event.Status.TerminalDiagnostic; diagnostic != nil &&
			diagnostic.Category == courierv1alpha1.TerminalDiagnosticCategoryCapacityExhaustion &&
			diagnostic.ProviderResetAt != nil {
			if reset := diagnostic.ProviderResetAt.Time; reset.After(deadline) &&
				!reset.After(marker.LastTransitionTime.Time.Add(capacityProviderResetHorizon)) {
				deadline = reset
			}
		}
		if !deadline.After(now) {
			continue
		}
		count++
		if marker.LastTransitionTime.Time.After(latest) || (marker.LastTransitionTime.Time.Equal(latest) && event.Name > latestRun) {
			latest = marker.LastTransitionTime.Time
			latestRun = event.Name
		}
		if deadline.After(eligible) {
			eligible = deadline
		}
	}
	before := lane.DeepCopy()
	if count == 0 {
		if lane.Status.CapacityCooldown != nil && lane.Status.CapacityCooldown.CapacityID == identity {
			lane.Status.CapacityCooldown = nil
		}
	} else {
		lane.Status.CapacityCooldown = &courierv1alpha1.CapacityCooldown{
			CapacityID:       identity,
			Reason:           fmt.Sprintf("run %s reported a recoverable capacity handoff", latestRun),
			LastExhaustedRun: latestRun,
			ExhaustionCount:  count,
			NextEligibleAt:   metav1.NewTime(eligible),
		}
	}
	if equality.Semantic.DeepEqual(before.Status.CapacityCooldown, lane.Status.CapacityCooldown) {
		return nil
	}
	if err := r.Status().Patch(ctx, lane, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("record capacity cooldown on lane %s: %w", lane.Name, err)
	}
	if lane.Status.CapacityCooldown == nil {
		log.FromContext(ctx).Info("capacity cooldown cleared: no live exhaustion markers", "lane", lane.Name, "capacityID", identity)
		return nil
	}
	log.FromContext(ctx).Info("capacity cooldown recorded",
		"lane", lane.Name, "capacityID", identity,
		"nextEligibleAt", lane.Status.CapacityCooldown.NextEligibleAt.Time,
		"exhaustionCount", lane.Status.CapacityCooldown.ExhaustionCount)
	return nil
}

// setCapacityRecovery persists the recovery condition through the operator
// status patch. It writes the in-memory condition first so the patch diff
// carries it.
func (r *CoderRunReconciler) setCapacityRecovery(ctx context.Context, run *courierv1alpha1.CoderRun, statusValue metav1.ConditionStatus, reason, message string) error {
	before := run.DeepCopy()
	r.noteCapacityParkSettlement(run, statusValue, reason)
	apimeta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
		Type:               courierv1alpha1.ConditionCapacityRecovery,
		Status:             statusValue,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: metav1.NewTime(r.clock()),
	})
	if err := r.patchStatus(ctx, before, run); err != nil {
		log.FromContext(ctx).Error(err, "persisting capacity recovery condition failed", "run", run.Name, "reason", reason)
		return err
	}
	return nil
}

// capacitySettlementKey is the deterministic settlement identity of one run
// attempt: retries of the same attempt carry the same key, and no other run
// can present it.
func capacitySettlementKey(run *courierv1alpha1.CoderRun) string {
	return fmt.Sprintf("capacity/%s/%s/%s", run.Namespace, run.Name, string(run.UID))
}

// observeCapacityWorkspaceLoss records the durable fact that a
// capacity-exhaustion run's workspace is no longer accessible (#1175): every
// pod the run owns — the only handle to its pod-scoped workspace — is gone,
// while the workspace-safety evidence does not prove partial work is safely
// held remotely. A missing pod never proves a clean tree or a dead writer,
// so the record claims only inaccessibility; settlement stays gated exactly
// as before, and proven-safe work is never recorded as lost. The first
// observation is final.
func (r *CoderRunReconciler) observeCapacityWorkspaceLoss(ctx context.Context, run *courierv1alpha1.CoderRun) error {
	if !isCapacityExhaustionRun(run) || run.Status.WorkspaceLoss != nil {
		return nil
	}
	if safeCapacityWorkspace(run.Status.WorkspaceSafety, run.Status.Branch, run.Status.HeadSHA) {
		return nil
	}
	var pods corev1.PodList
	if err := r.reader().List(ctx, &pods, client.InNamespace(run.Namespace)); err != nil {
		return err
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !podBelongsToRun(pod, run) || pod.Labels[executor.LabelComponent] == executor.GitGuardComponentName {
			continue
		}
		// A pod object still exists: the workspace handle may survive with it,
		// so loss is recorded only when the object itself is provably gone.
		return nil
	}
	before := run.DeepCopy()
	run.Status.WorkspaceLoss = &courierv1alpha1.WorkspaceLossRecord{
		ObservedAt:             metav1.NewTime(r.clock()),
		LastVerifiedRemoteHead: lastVerifiedRemoteHead(run),
	}
	return r.patchStatus(ctx, before, run)
}

// lastVerifiedRemoteHead is the last remote head the run verified: the
// workspace evidence's fetched remote tip when present, else the run's
// resolved PR head. Empty when neither exists.
func lastVerifiedRemoteHead(run *courierv1alpha1.CoderRun) string {
	if evidence := run.Status.WorkspaceSafety; evidence != nil && evidence.RemoteHead != "" {
		return evidence.RemoteHead
	}
	return run.Status.HeadSHA
}
