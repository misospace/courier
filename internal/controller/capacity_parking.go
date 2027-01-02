package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/source"
)

const (
	defaultCapacityParkDuration = time.Hour
	defaultCapacityParkWakes    = 3
	defaultCapacityParkProbe    = time.Minute
	maxCapacityParkReceiptBytes = 16 * 1024
)

type capacityParkingPolicy struct {
	MaxPark       time.Duration
	MaxWake       int
	ProbeInterval time.Duration
}

func capacityParkPolicyFor(lane *courierv1alpha1.LaneProfile) (capacityParkingPolicy, bool) {
	if lane == nil || lane.Spec.CapacityParking == nil {
		return capacityParkingPolicy{}, false
	}
	declared := lane.Spec.CapacityParking
	policy := capacityParkingPolicy{
		MaxPark:       time.Duration(declared.MaxParkSeconds) * time.Second,
		MaxWake:       declared.MaxWakeAttempts,
		ProbeInterval: time.Duration(declared.ProbeIntervalSeconds) * time.Second,
	}
	if policy.MaxPark <= 0 {
		policy.MaxPark = defaultCapacityParkDuration
	}
	if policy.MaxWake <= 0 {
		policy.MaxWake = defaultCapacityParkWakes
	}
	if policy.ProbeInterval <= 0 {
		policy.ProbeInterval = defaultCapacityParkProbe
	}
	return policy, true
}

func capacityParkLaneCompatDigest(lane *courierv1alpha1.LaneProfile) string {
	if lane == nil {
		return ""
	}
	canonical, err := json.Marshal(struct {
		Roles     map[string]string                `json:"roles"`
		Transport string                           `json:"transport,omitempty"`
		Context   *courierv1alpha1.ContextPolicy   `json:"context,omitempty"`
		Reasoning *courierv1alpha1.ReasoningPolicy `json:"reasoning,omitempty"`
	}{
		Roles:     lane.Spec.Roles,
		Transport: lane.Spec.Transport,
		Context:   lane.Spec.Context,
		Reasoning: lane.Spec.Reasoning,
	})
	if err != nil {
		return ""
	}
	return sha256Identity(canonical)
}

func sha256Identity(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func sourceReceiptDigest(receipt string) string {
	if receipt == "" {
		return ""
	}
	return sha256Identity([]byte(receipt))
}

func sourceWorkIdentity(adapter source.Adapter, workItemID string) string {
	if identifier, ok := adapter.(source.WorkIdentifier); ok {
		return identifier.WorkIdentity(workItemID)
	}
	return ""
}

func capacityParkKey(run *courierv1alpha1.CoderRun, cursor time.Time) string {
	key := fmt.Sprintf("capacity-park/%s/%s/%s", run.Namespace, run.Name, string(run.UID))
	if !cursor.IsZero() {
		key += fmt.Sprintf("/%d", cursor.Unix())
	}
	return key
}

func boundedParkProbe(now, earliest time.Time, interval time.Duration, run *courierv1alpha1.CoderRun, salt string) time.Time {
	if interval <= 0 {
		interval = defaultCapacityParkProbe
	}
	base := now.Add(interval)
	if earliest.After(base) {
		base = earliest
	} else if earliest.After(now) {
		base = earliest
	}
	jitterCeiling := interval / 2
	if jitterCeiling <= 0 {
		jitterCeiling = time.Second
	}
	digest := sha256.Sum256([]byte(string(run.UID) + "\x00" + salt + "\x00" + fmt.Sprint(base.UnixNano())))
	offset := time.Duration(uint64(digest[0])<<16|uint64(digest[1])<<8|uint64(digest[2])) % jitterCeiling
	return base.Add(offset)
}

func checkpointHasResumableState(checkpoint *courierv1alpha1.Checkpoint) bool {
	if checkpoint == nil {
		return false
	}
	emptyBudget := checkpoint.Budget == nil ||
		(checkpoint.Budget.ToolCallsUsed == 0 && checkpoint.Budget.WallClockSecondsUsed == 0)
	return len(checkpoint.CompletedBriefs) > 0 || strings.TrimSpace(checkpoint.Plan) != "" || !emptyBudget
}

func capacityParkCheckpoint(run *courierv1alpha1.CoderRun) (*courierv1alpha1.Checkpoint, bool) {
	if run == nil || run.Status.WorkspaceLoss != nil {
		return nil, false
	}
	if !safeCapacityWorkspace(run.Status.WorkspaceSafety, run.Status.Branch, run.Status.HeadSHA) {
		return nil, false
	}
	checkpoint := run.Status.Checkpoint
	if checkpoint == nil || !courierv1alpha1.CheckpointWithinBounds(checkpoint) || !checkpointHasResumableState(checkpoint) {
		return nil, false
	}
	if courierv1alpha1.CheckpointDigest(checkpoint) == "" {
		return nil, false
	}
	return checkpoint.DeepCopy(), true
}

func capacityParkCheckpointStillValid(run *courierv1alpha1.CoderRun, park *courierv1alpha1.CapacityParkState) bool {
	if run == nil || park == nil || !park.CheckpointValid {
		return false
	}
	checkpoint, ok := capacityParkCheckpoint(run)
	if !ok || checkpoint == nil {
		return false
	}
	digest := courierv1alpha1.CheckpointDigest(checkpoint)
	return digest != "" && park.CheckpointDigest != "" && digest == park.CheckpointDigest
}

func capacityParkPending(run *courierv1alpha1.CoderRun) bool {
	return run != nil && run.Status.CapacityPark != nil &&
		run.Status.Phase == courierv1alpha1.PhaseBlockedExternal &&
		run.Status.CapacityPark.State == courierv1alpha1.CapacityParkParked
}

func capacityParkCooldownDeadline(park *courierv1alpha1.CapacityParkState, policy capacityParkingPolicy) time.Time {
	if park == nil {
		return time.Time{}
	}
	start := park.ParkedAt.Time
	if start.IsZero() {
		return time.Time{}
	}
	return start.Add(policy.MaxPark)
}

func clampCapacityParkProbe(now time.Time, park *courierv1alpha1.CapacityParkState, maxPark time.Duration, next time.Time) time.Time {
	if next.Before(now.Add(time.Second)) {
		next = now.Add(time.Second)
	}
	if maxPark > 0 && park != nil && !park.ParkedAt.IsZero() {
		if deadline := park.ParkedAt.Time.Add(maxPark); deadline.After(now) && next.After(deadline) {
			next = deadline
		}
	}
	if park != nil && park.OwnershipExpiresAt != nil {
		renewBefore := park.OwnershipExpiresAt.Time.Add(-5 * time.Second)
		if next.After(renewBefore) {
			next = renewBefore
		}
		if next.Before(now.Add(time.Second)) {
			next = now.Add(time.Second)
		}
	}
	return next
}

func (r *CoderRunReconciler) capacityParkLane(ctx context.Context, run *courierv1alpha1.CoderRun) (*courierv1alpha1.LaneProfile, bool, error) {
	lane := &courierv1alpha1.LaneProfile{}
	if err := r.reader().Get(ctx, client.ObjectKey{Namespace: run.Namespace, Name: run.Spec.Lane}, lane); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return lane, true, nil
}

func (r *CoderRunReconciler) capacityParkWritersDrained(ctx context.Context, run *courierv1alpha1.CoderRun, controlPod *corev1.Pod) (bool, error) {
	var pods corev1.PodList
	if err := r.reader().List(ctx, &pods, client.InNamespace(run.Namespace)); err != nil {
		return false, err
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !podBelongsToRun(pod, run) || pod.Labels[executor.LabelComponent] == executor.GitGuardComponentName {
			continue
		}
		if controlPod != nil && pod.UID == controlPod.UID {
			continue
		}
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		return false, nil
	}
	return true, nil
}

func (r *CoderRunReconciler) deleteParkedRunPods(ctx context.Context, run *courierv1alpha1.CoderRun) error {
	var pods corev1.PodList
	if err := r.reader().List(ctx, &pods, client.InNamespace(run.Namespace)); err != nil {
		return err
	}
	var errs []error
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !podBelongsToRun(pod, run) || pod.Labels[executor.LabelComponent] == executor.GitGuardComponentName {
			continue
		}
		if pod.DeletionTimestamp != nil {
			continue
		}
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed || coordinatorTerminated(pod) {
			if err := r.deleteObservedPod(ctx, pod); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func coordinatorTerminated(pod *corev1.Pod) bool {
	_, _, _, _, terminated := coordinatorTermination(pod)
	return terminated
}

func validateCapacityOwnershipProof(proof source.CapacityOwnershipProof, expectedWorkIdentity string, now, notAfter time.Time) bool {
	if proof.FenceToken == "" || len(proof.FenceToken) > maxCapacityParkReceiptBytes {
		return false
	}
	if expectedWorkIdentity != "" && proof.WorkIdentity != expectedWorkIdentity {
		return false
	}
	if proof.WorkIdentity == "" || len(proof.Generation) > 128 || len(proof.WorkIdentity) > 256 {
		return false
	}
	if !proof.ExpiresAt.After(now) || proof.ExpiresAt.After(notAfter) {
		return false
	}
	return true
}

func (r *CoderRunReconciler) retainCapacityOwnership(ctx context.Context, adapter source.Adapter, item source.WorkItem, run *courierv1alpha1.CoderRun, lane *courierv1alpha1.LaneProfile, park *courierv1alpha1.CapacityParkState, deadline time.Time) (source.CapacityOwnershipProof, error) {
	retainer, ok := adapter.(source.CapacityOwnershipRetainer)
	if !ok {
		return source.CapacityOwnershipProof{}, source.ErrUnsupportedCapacityRecovery
	}
	cursor := time.Time{}
	if park != nil && park.OwnershipExpiresAt != nil {
		cursor = park.OwnershipExpiresAt.Time
	}
	request := source.CapacityOwnershipRenewal{
		FenceToken:       run.Status.SourceReceipt,
		IdempotencyKey:   capacityParkKey(run, cursor),
		WorkIdentity:     sourceWorkIdentity(adapter, item.ID),
		CapacityIdentity: lane.CapacityIdentity(),
		NotAfter:         deadline,
	}
	proof, err := retainer.RenewCapacityOwnership(ctx, item, request)
	if err != nil {
		return source.CapacityOwnershipProof{}, err
	}
	if !validateCapacityOwnershipProof(proof, request.WorkIdentity, r.clock().UTC(), deadline) {
		return source.CapacityOwnershipProof{}, fmt.Errorf("source returned an invalid capacity-ownership proof")
	}
	return proof, nil
}

func (r *CoderRunReconciler) maybeEnterCapacityPark(ctx context.Context, run *courierv1alpha1.CoderRun, pod *corev1.Pod, intent terminalLifecycleIntent) (ctrl.Result, bool, error) {
	if run == nil || intent.diagnostic == nil || intent.diagnostic.Category != courierv1alpha1.TerminalDiagnosticCategoryCapacityExhaustion {
		return ctrl.Result{}, false, nil
	}
	lane, found, err := r.capacityParkLane(ctx, run)
	if err != nil {
		return ctrl.Result{}, true, err
	}
	if !found {
		return ctrl.Result{}, false, nil
	}
	policy, enabled := capacityParkPolicyFor(lane)
	if !enabled {
		return ctrl.Result{}, false, nil
	}
	adapter, item, err := r.adapterAndWorkItem(run)
	if err != nil {
		return ctrl.Result{}, true, err
	}
	now := r.clock().UTC()
	before := run.DeepCopy()
	checkpoint, checkpointValid := capacityParkCheckpoint(run)
	checkpointDigest := ""
	if checkpoint != nil {
		checkpointDigest = courierv1alpha1.CheckpointDigest(checkpoint)
	}
	existingPark := run.Status.CapacityPark.DeepCopy()
	basePark := func() *courierv1alpha1.CapacityParkState {
		park := &courierv1alpha1.CapacityParkState{
			ParkedAt:         metav1.NewTime(now),
			UpdatedAt:        &metav1.Time{Time: now},
			CheckpointValid:  checkpointValid,
			CheckpointDigest: checkpointDigest,
			Branch:           run.Status.Branch,
			HeadSHA:          run.Status.HeadSHA,
			LastCommit:       run.Status.LastCommit,
			MaxWakeAttempts:  policy.MaxWake,
			LaneCompatDigest: capacityParkLaneCompatDigest(lane),
		}
		if run.Status.WorkspaceSafety != nil {
			park.WorkState = run.Status.WorkspaceSafety.State
		}
		if existingPark != nil && !existingPark.ParkedAt.IsZero() &&
			(existingPark.State == courierv1alpha1.CapacityParkResumed || existingPark.State == courierv1alpha1.CapacityParkResuming) {
			park.ParkedAt = existingPark.ParkedAt
			park.WakeAttempts = existingPark.WakeAttempts
			if existingPark.MaxWakeAttempts > 0 {
				park.MaxWakeAttempts = existingPark.MaxWakeAttempts
			}
		}
		return park
	}
	if run.Annotations[courierv1alpha1.SoftStopAnnotation] != "" {
		park := basePark()
		park.State = courierv1alpha1.CapacityParkSettling
		park.SourceOwnership = courierv1alpha1.CapacityParkOwnershipSettled
		park.RecoveryResult = "operator-cancelled"
		park.ResumeEligible = false
		park.MaxWakeAttempts = policy.MaxWake
		run.Status.CapacityPark = park
		if err := r.patchStatus(ctx, before, run); err != nil {
			return ctrl.Result{}, true, err
		}
		return ctrl.Result{}, false, nil
	}
	if checkpointValid {
		drained, err := r.capacityParkWritersDrained(ctx, run, pod)
		if err != nil {
			return ctrl.Result{}, true, err
		}
		if !drained {
			return ctrl.Result{RequeueAfter: observationRequeueDelay}, true, nil
		}
		deadline := now.Add(policy.MaxPark)
		if existingPark != nil && !existingPark.ParkedAt.IsZero() {
			if existingDeadline := capacityParkCooldownDeadline(existingPark, policy); existingDeadline.Before(deadline) {
				deadline = existingDeadline
			}
		}
		proof, retainErr := r.retainCapacityOwnership(ctx, adapter, item, run, lane, existingPark, deadline)
		if retainErr == nil {
			park := basePark()
			park.State = courierv1alpha1.CapacityParkParked
			park.WaitReason = "capacity-cooldown"
			park.SourceOwnership = courierv1alpha1.CapacityParkOwnershipRetained
			park.SourceGeneration = proof.Generation
			park.SourceReceiptDigest = sourceReceiptDigest(proof.FenceToken)
			park.OwnershipExpiresAt = &metav1.Time{Time: proof.ExpiresAt}
			park.WritersDrained = true
			nextProbe := clampCapacityParkProbe(now, park, policy.MaxPark, boundedParkProbe(now, time.Time{}, policy.ProbeInterval, run, "enter"))
			park.NextProbeAt = &metav1.Time{Time: nextProbe}
			run.Status.SourceReceipt = proof.FenceToken
			run.Status.CapacityPark = park
			run.Status.Phase = courierv1alpha1.PhaseBlockedExternal
			run.Status.TerminalDiagnostic = intent.diagnostic
			run.Status.ControlRequest = nil
			run.Status.ControlRequestAck = nil
			if err := r.patchStatus(ctx, before, run); err != nil {
				return ctrl.Result{}, true, err
			}
			r.emitPhaseTransition(run, courierv1alpha1.PhaseBlockedExternal, map[string]any{"parked": true, "branch": run.Status.Branch})
			if err := r.recordCapacityCooldown(ctx, run); err != nil {
				return ctrl.Result{RequeueAfter: observationRequeueDelay}, true, err
			}
			if err := r.deleteParkedRunPods(ctx, run); err != nil {
				return ctrl.Result{RequeueAfter: observationRequeueDelay}, true, err
			}
			remaining := park.NextProbeAt.Time.Sub(now)
			if remaining < time.Second {
				remaining = time.Second
			}
			return ctrl.Result{RequeueAfter: remaining}, true, nil
		}
		if errors.Is(retainErr, source.ErrStaleCapacitySettlement) || errors.Is(retainErr, source.ErrSuperseded) {
			park := basePark()
			park.State = courierv1alpha1.CapacityParkDiscarded
			park.SourceOwnership = courierv1alpha1.CapacityParkOwnershipNone
			park.RecoveryResult = "stale-authority"
			park.ResumeEligible = false
			park.MaxWakeAttempts = policy.MaxWake
			run.Status.CapacityPark = park
			if err := r.patchStatus(ctx, before, run); err != nil {
				return ctrl.Result{}, true, err
			}
			return ctrl.Result{}, false, nil
		}
		park := basePark()
		park.State = courierv1alpha1.CapacityParkSettling
		park.SourceOwnership = courierv1alpha1.CapacityParkOwnershipSettled
		if errors.Is(retainErr, source.ErrUnsupportedCapacityRecovery) {
			park.RecoveryResult = "source-unsupported"
		} else {
			park.RecoveryResult = "ownership-unavailable"
		}
		park.ResumeEligible = true
		park.MaxWakeAttempts = policy.MaxWake
		run.Status.CapacityPark = park
		if err := r.patchStatus(ctx, before, run); err != nil {
			return ctrl.Result{}, true, err
		}
		return ctrl.Result{}, false, nil
	}
	park := basePark()
	park.State = courierv1alpha1.CapacityParkSettling
	park.SourceOwnership = courierv1alpha1.CapacityParkOwnershipSettled
	park.RecoveryResult = "checkpoint-invalid"
	park.ResumeEligible = false
	park.MaxWakeAttempts = policy.MaxWake
	run.Status.CapacityPark = park
	if err := r.patchStatus(ctx, before, run); err != nil {
		return ctrl.Result{}, true, err
	}
	return ctrl.Result{}, false, nil
}

// resolveLiveHead resolves the head a capacity-resume authority check must
// judge against: the live forge head for fix-pr and rebase runs, and the
// derived branch plus its live commit for resolve-issue and contribute runs.
// shaKnown reports whether a live commit was actually read. Without a
// configured BranchHeadResolver, resolve-issue and contribute runs report
// shaKnown false and keep the branch-only authority resolveRunBranch
// provides. With a resolver configured, a missing branch is
// errLiveHeadBranchMissing: every caller is a capacity-resume check, and a
// branch that was published at park time and is now gone is stale authority,
// not an inconclusive read.
// errLiveHeadBranchMissing marks a capacity-resume check whose work branch
// was published at park time but no longer exists on the forge.
var errLiveHeadBranchMissing = errors.New("capacity resume: work branch no longer exists")

func (r *CoderRunReconciler) resolveLiveHead(ctx context.Context, run *courierv1alpha1.CoderRun) (head HeadRef, shaKnown bool, err error) {
	switch run.Spec.Mode {
	case courierv1alpha1.ModeResolveIssue, courierv1alpha1.ModeContribute:
		head, err = resolveRunBranch(ctx, run, r.PRHeadResolver)
		if err != nil {
			return head, false, err
		}
		if r.BranchHeadResolver == nil {
			return head, false, nil
		}
		repo := run.Spec.Repo
		if run.Spec.Mode == courierv1alpha1.ModeContribute {
			repo = run.Spec.WorkRepo
		}
		sha, found, err := r.BranchHeadResolver.ResolveBranchHead(ctx, repo, head.Branch)
		if err != nil {
			return HeadRef{}, false, err
		}
		if !found {
			return HeadRef{}, false, errLiveHeadBranchMissing
		}
		head.SHA = sha
		return head, true, nil
	default:
		head, err = resolveRunBranch(ctx, run, r.PRHeadResolver)
		return head, head.SHA != "", err
	}
}

func (r *CoderRunReconciler) reconcileCapacityPark(ctx context.Context, run *courierv1alpha1.CoderRun) (ctrl.Result, error) {
	fresh := &courierv1alpha1.CoderRun{}
	if err := r.reader().Get(ctx, client.ObjectKeyFromObject(run), fresh); err != nil {
		return ctrl.Result{}, err
	}
	if fresh.UID != run.UID || fresh.Status.Phase != courierv1alpha1.PhaseBlockedExternal ||
		fresh.Status.CapacityPark == nil || fresh.Status.CapacityPark.State != courierv1alpha1.CapacityParkParked {
		return ctrl.Result{RequeueAfter: observationRequeueDelay}, nil
	}
	run = fresh
	if err := r.deleteParkedRunPods(ctx, run); err != nil {
		return ctrl.Result{}, err
	}
	// Always re-register the cooldown and reload: the marker condition
	// alone does not prove the lane write landed, and a stop or conflict
	// between the two writes must be repaired on retry.
	if err := r.recordCapacityCooldown(ctx, run); err != nil {
		return ctrl.Result{}, err
	}
	reloaded := &courierv1alpha1.CoderRun{}
	if err := r.reader().Get(ctx, client.ObjectKeyFromObject(run), reloaded); err != nil {
		return ctrl.Result{}, err
	}
	run = reloaded
	park := run.Status.CapacityPark.DeepCopy()
	now := r.clock().UTC()
	rotatedReceipt := ""
	adapter, item, err := r.adapterAndWorkItem(run)
	if err != nil {
		return ctrl.Result{}, err
	}
	lane, found, err := r.capacityParkLane(ctx, run)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !found {
		return r.abandonCapacityPark(ctx, run, "policy-disabled", false)
	}
	policy, enabled := capacityParkPolicyFor(lane)
	if !enabled {
		return r.abandonCapacityPark(ctx, run, "policy-disabled", false)
	}
	if run.Annotations[courierv1alpha1.SoftStopAnnotation] != "" {
		return r.abandonCapacityPark(ctx, run, "operator-cancelled", false)
	}
	if !capacityParkCheckpointStillValid(run, park) {
		return r.abandonCapacityPark(ctx, run, "checkpoint-corrupt", false)
	}
	if park.LaneCompatDigest != "" && park.LaneCompatDigest != capacityParkLaneCompatDigest(lane) {
		return r.abandonCapacityPark(ctx, run, "lane-incompatible", false)
	}
	deadline := capacityParkCooldownDeadline(park, policy)
	if deadline.IsZero() || !now.Before(deadline) {
		return r.abandonCapacityPark(ctx, run, "park-expired", false)
	}
	maxWake := park.MaxWakeAttempts
	if maxWake <= 0 {
		maxWake = policy.MaxWake
	}
	if park.WakeAttempts >= maxWake {
		return r.abandonCapacityPark(ctx, run, "wake-budget-exhausted", false)
	}
	writersDrained, err := r.capacityParkWritersDrained(ctx, run, nil)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !writersDrained {
		return r.updateCapacityParkWait(ctx, run, park, policy.MaxPark, "", "writers-active", boundedParkProbe(now, time.Time{}, policy.ProbeInterval, run, "writers"))
	}
	proof, retainErr := r.retainCapacityOwnership(ctx, adapter, item, run, lane, park, deadline)
	if retainErr != nil {
		if errors.Is(retainErr, source.ErrStaleCapacitySettlement) || errors.Is(retainErr, source.ErrSuperseded) {
			return r.abandonCapacityPark(ctx, run, "stale-authority", false)
		}
		if errors.Is(retainErr, source.ErrUnsupportedCapacityRecovery) {
			return r.abandonCapacityPark(ctx, run, "source-unsupported", true)
		}
		if park.OwnershipExpiresAt != nil && !now.Before(park.OwnershipExpiresAt.Time) {
			return r.abandonCapacityPark(ctx, run, "ownership-lost", false)
		}
		earliest := time.Time{}
		if park.OwnershipExpiresAt != nil {
			remaining := park.OwnershipExpiresAt.Time.Sub(now) / 2
			if remaining > 0 {
				earliest = now.Add(remaining)
			}
		}
		return r.updateCapacityParkWait(ctx, run, park, policy.MaxPark, "", "ownership-renewal", boundedParkProbe(now, earliest, policy.ProbeInterval, run, "renew"))
	}
	park.SourceOwnership = courierv1alpha1.CapacityParkOwnershipRetained
	park.SourceGeneration = proof.Generation
	park.SourceReceiptDigest = sourceReceiptDigest(proof.FenceToken)
	park.OwnershipExpiresAt = &metav1.Time{Time: proof.ExpiresAt}
	rotatedReceipt = proof.FenceToken
	if park.NextProbeAt != nil && now.Before(park.NextProbeAt.Time) {
		return r.updateCapacityParkWait(ctx, run, park, policy.MaxPark, rotatedReceipt, park.WaitReason, park.NextProbeAt.Time)
	}
	if lane.Suspended() {
		return r.updateCapacityParkWait(ctx, run, park, policy.MaxPark, rotatedReceipt, "lane-suspended", boundedParkProbe(now, time.Time{}, policy.ProbeInterval, run, "suspended"))
	}
	var lanes courierv1alpha1.LaneProfileList
	if err := r.reader().List(ctx, &lanes, client.InNamespace(run.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	if cooldown, active := courierv1alpha1.CapacityCooldownActive(lane, lanes.Items, now); active {
		return r.updateCapacityParkWait(ctx, run, park, policy.MaxPark, rotatedReceipt, "capacity-cooldown", boundedParkProbe(now, cooldown.NextEligibleAt.Time, policy.ProbeInterval, run, "cooldown"))
	}
	if posture, blocked := externalCapacityBlocks(r.ExternalCapacity, lane.CapacityIdentity(), ""); blocked {
		return r.updateCapacityParkWait(ctx, run, park, policy.MaxPark, rotatedReceipt, "external-capacity", boundedParkProbe(now, time.Time{}, policy.ProbeInterval, run, string(posture.State)))
	}
	var runs courierv1alpha1.CoderRunList
	if err := r.reader().List(ctx, &runs, client.InNamespace(run.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	if !laneHasCapacity(runs.Items, run.Spec.Lane, lane.Spec.Concurrency) {
		return r.updateCapacityParkWait(ctx, run, park, policy.MaxPark, rotatedReceipt, "lane-full", boundedParkProbe(now, time.Time{}, policy.ProbeInterval, run, "full"))
	}
	liveHead, shaKnown, err := r.resolveLiveHead(ctx, run)
	if errors.Is(err, errLiveHeadBranchMissing) {
		if park.WorkState == "pushed" || park.HeadSHA != "" || park.LastCommit != "" {
			return r.abandonCapacityPark(ctx, run, "stale-authority", false)
		}
		// An unpublished empty park never published a branch; absence is
		// expected and the branch-only check below still applies.
		liveHead, shaKnown, err = HeadRef{Branch: park.Branch}, false, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if park.Branch != "" && liveHead.Branch != park.Branch {
		return r.abandonCapacityPark(ctx, run, "stale-authority", false)
	}
	if shaKnown && liveHead.SHA != "" && park.HeadSHA == "" && park.LastCommit == "" {
		// A live head appeared where the park recorded no authority: the
		// world changed under the checkpoint.
		return r.abandonCapacityPark(ctx, run, "stale-authority", false)
	}
	if run.Spec.Mode == courierv1alpha1.ModeFixPR || run.Spec.Mode == courierv1alpha1.ModeRebase {
		// LastCommit is the latest remote-confirmed commit the checkpoint's
		// published work sits on; when recorded it is the sole head
		// authority. HeadSHA authorizes only when no LastCommit was recorded.
		if park.LastCommit != "" {
			if liveHead.SHA != park.LastCommit {
				return r.abandonCapacityPark(ctx, run, "stale-authority", false)
			}
		} else if park.HeadSHA != "" && liveHead.SHA != "" && liveHead.SHA != park.HeadSHA {
			return r.abandonCapacityPark(ctx, run, "stale-authority", false)
		}
	} else if shaKnown && park.LastCommit != "" {
		if liveHead.SHA != park.LastCommit {
			return r.abandonCapacityPark(ctx, run, "stale-authority", false)
		}
	} else if park.HeadSHA != "" && liveHead.SHA != "" && liveHead.SHA != park.HeadSHA {
		return r.abandonCapacityPark(ctx, run, "stale-authority", false)
	}
	latest := &courierv1alpha1.CoderRun{}
	if err := r.reader().Get(ctx, client.ObjectKeyFromObject(run), latest); err != nil {
		return ctrl.Result{}, err
	}
	if latest.UID != run.UID || latest.Status.Phase != courierv1alpha1.PhaseBlockedExternal ||
		latest.Status.CapacityPark == nil || latest.Status.CapacityPark.State != courierv1alpha1.CapacityParkParked {
		return ctrl.Result{RequeueAfter: observationRequeueDelay}, nil
	}
	before := latest.DeepCopy()
	run = latest
	park = run.Status.CapacityPark.DeepCopy()
	park.SourceOwnership = courierv1alpha1.CapacityParkOwnershipRetained
	park.SourceGeneration = proof.Generation
	park.SourceReceiptDigest = sourceReceiptDigest(proof.FenceToken)
	park.OwnershipExpiresAt = &metav1.Time{Time: proof.ExpiresAt}
	park.State = courierv1alpha1.CapacityParkResuming
	park.WakeAttempts++
	park.LastWakeReason = "capacity-available"
	park.LastWakeAt = &metav1.Time{Time: now}
	park.WaitReason = ""
	park.NextProbeAt = nil
	park.UpdatedAt = &metav1.Time{Time: now}
	run.Status.CapacityPark = park
	run.Status.SourceReceipt = proof.FenceToken
	run.Status.Phase = courierv1alpha1.PhaseClaimed
	if err := r.patchStatusObserved(ctx, before, run); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: observationRequeueDelay}, nil
		}
		return ctrl.Result{}, err
	}
	r.emitPhaseTransition(run, courierv1alpha1.PhaseClaimed, map[string]any{"wake": "capacity-available"})
	if err := r.deleteParkedRunPods(ctx, run); err != nil {
		log.FromContext(ctx).V(1).Info("parked pod cleanup unfinished", "run", run.Name, "error", err.Error())
	}
	return ctrl.Result{RequeueAfter: provisioningInFlightRequeueDelay}, nil
}

func (r *CoderRunReconciler) updateCapacityParkWait(ctx context.Context, run *courierv1alpha1.CoderRun, park *courierv1alpha1.CapacityParkState, maxPark time.Duration, receipt, reason string, next time.Time) (ctrl.Result, error) {
	now := r.clock().UTC()
	next = clampCapacityParkProbe(now, park, maxPark, next)
	park.WaitReason = reason
	park.NextProbeAt = &metav1.Time{Time: next}
	park.UpdatedAt = &metav1.Time{Time: now}
	before := run.DeepCopy()
	run.Status.CapacityPark = park
	if receipt != "" {
		run.Status.SourceReceipt = receipt
	}
	if err := r.patchStatusObserved(ctx, before, run); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: observationRequeueDelay}, nil
		}
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: next.Sub(now)}, nil
}

func (r *CoderRunReconciler) validateCapacityResume(run *courierv1alpha1.CoderRun, adapter source.Adapter, item source.WorkItem, lane *courierv1alpha1.LaneProfile, head HeadRef) (string, *courierv1alpha1.Checkpoint, bool) {
	resume := run.Spec.Resume
	if resume == nil {
		return "", nil, false
	}
	if _, enabled := capacityParkPolicyFor(lane); !enabled {
		return "policy-disabled", nil, false
	}
	if run.Annotations[courierv1alpha1.SoftStopAnnotation] != "" {
		return "operator-cancelled", nil, false
	}
	if resume.PredecessorUID == "" {
		return "stale-authority", nil, false
	}
	if resume.Checkpoint == nil || !courierv1alpha1.CheckpointWithinBounds(resume.Checkpoint) ||
		!checkpointHasResumableState(resume.Checkpoint) ||
		resume.CheckpointDigest == "" || courierv1alpha1.CheckpointDigest(resume.Checkpoint) != resume.CheckpointDigest {
		return "checkpoint-corrupt", nil, false
	}
	if resume.Mode != run.Spec.Mode || resume.Repo != run.Spec.Repo ||
		resume.WorkRepo != run.Spec.WorkRepo || resume.Ref != run.Spec.Ref ||
		resume.Source != run.Spec.Source || resume.SourceAgent != run.Spec.SourceAgent {
		return "stale-authority", nil, false
	}
	objective := ""
	if run.Spec.Mode == courierv1alpha1.ModeContribute {
		execution, err := r.Sources.ContributionExecution(run)
		if err != nil {
			// The successor's objective cannot be resolved, so the resume
			// record cannot be bound to it; fail closed.
			return "stale-authority", nil, false
		}
		objective = execution.Goal
	}
	goalDigest := source.CapacityResumeGoalDigest(run.Spec, head.Branch, objective)
	if (resume.GoalDigest != "" || goalDigest != "") && resume.GoalDigest != goalDigest {
		return "stale-authority", nil, false
	}
	if head.Branch == "" || resume.Branch == "" || head.Branch != resume.Branch {
		return "stale-authority", nil, false
	}
	if resume.Mode == courierv1alpha1.ModeFixPR || resume.Mode == courierv1alpha1.ModeRebase {
		if head.SHA == "" || (resume.HeadSHA == "" && resume.LastCommit == "") {
			return "stale-authority", nil, false
		}
		// LastCommit is the latest remote-confirmed commit the checkpoint's
		// published work sits on; when recorded it is the sole head
		// authority, so a reset to the older HeadSHA does not pass. HeadSHA
		// authorizes only when no LastCommit was recorded.
		if resume.LastCommit != "" {
			if head.SHA != resume.LastCommit {
				return "stale-authority", nil, false
			}
		} else if resume.HeadSHA != "" && head.SHA != resume.HeadSHA {
			return "stale-authority", nil, false
		}
	} else if resume.LastCommit != "" && head.SHA != "" {
		if head.SHA != resume.LastCommit {
			return "stale-authority", nil, false
		}
	} else if resume.HeadSHA == "" && resume.LastCommit == "" && head.SHA != "" {
		// A live head appeared where the resume record held no authority.
		return "stale-authority", nil, false
	} else if resume.HeadSHA != "" && resume.HeadSHA != head.SHA {
		return "stale-authority", nil, false
	}
	if resume.PR != "" && run.Status.PR != "" && resume.PR != run.Status.PR {
		return "stale-authority", nil, false
	}
	currentWork := sourceWorkIdentity(adapter, item.ID)
	if _, identifies := adapter.(source.WorkIdentifier); identifies {
		if resume.WorkIdentity == "" || currentWork == "" || currentWork != resume.WorkIdentity {
			return "stale-authority", nil, false
		}
	} else if resume.WorkIdentity != "" && currentWork != resume.WorkIdentity {
		return "stale-authority", nil, false
	}
	if resume.LaneCompatDigest == "" || lane == nil || resume.LaneCompatDigest != capacityParkLaneCompatDigest(lane) {
		return "lane-incompatible", nil, false
	}
	return "", resume.Checkpoint.DeepCopy(), true
}

func (r *CoderRunReconciler) recordCapacityResume(run *courierv1alpha1.CoderRun, resume *courierv1alpha1.CapacityResume, lane *courierv1alpha1.LaneProfile, head HeadRef, reason string, ok bool) {
	now := r.clock().UTC()
	state := &courierv1alpha1.CapacityParkState{
		State:            courierv1alpha1.CapacityParkResuming,
		ParkedAt:         metav1.NewTime(now),
		UpdatedAt:        &metav1.Time{Time: now},
		CheckpointValid:  ok,
		SourceOwnership:  courierv1alpha1.CapacityParkOwnershipSettled,
		WritersDrained:   true,
		Branch:           head.Branch,
		HeadSHA:          head.SHA,
		WakeAttempts:     1,
		LastWakeReason:   "fresh-claim",
		LastWakeAt:       &metav1.Time{Time: now},
		LaneCompatDigest: capacityParkLaneCompatDigest(lane),
	}
	if resume != nil {
		state.CheckpointDigest = resume.CheckpointDigest
		state.LastCommit = resume.LastCommit
		if resume.LaneCompatDigest != "" {
			state.LaneCompatDigest = resume.LaneCompatDigest
		}
		if resume.ParkedAt != nil {
			state.ParkedAt = *resume.ParkedAt
		}
		if ok {
			state.RecoveryResult = ""
		}
	}
	if !ok {
		state.State = courierv1alpha1.CapacityParkDiscarded
		state.CheckpointValid = false
		state.SourceOwnership = courierv1alpha1.CapacityParkOwnershipNone
		state.WritersDrained = false
		state.WakeAttempts = 0
		state.LastWakeReason = ""
		state.LastWakeAt = nil
		state.RecoveryResult = reason
		state.LastRecoveryAt = &metav1.Time{Time: now}
	}
	if policy, ok := capacityParkPolicyFor(lane); ok {
		state.MaxWakeAttempts = policy.MaxWake
	}
	run.Status.CapacityPark = state
}

func (r *CoderRunReconciler) reconcileClaimedResume(ctx context.Context, run *courierv1alpha1.CoderRun, adapter source.Adapter, item source.WorkItem) (bool, ctrl.Result, error) {
	if run.Spec.Resume == nil && !(run.Status.CapacityPark != nil && run.Status.CapacityPark.State == courierv1alpha1.CapacityParkResuming) {
		return false, ctrl.Result{}, nil
	}
	if run.Status.CapacityPark != nil && run.Status.CapacityPark.State == courierv1alpha1.CapacityParkDiscarded {
		return false, ctrl.Result{}, nil
	}
	lane, found, err := r.capacityParkLane(ctx, run)
	if err != nil {
		return true, ctrl.Result{}, err
	}
	if !found {
		lane = nil
	}
	if run.Spec.Resume != nil {
		// A retained-ownership park that woke this successor must be judged by
		// the park record below — expiry, checkpoint validity, ownership
		// renewal, suspension, and cooldown — not by the spec.resume gate,
		// which would relaunch without them. The fresh-claim record carries
		// Settled ownership, so only a Resuming park with Retained ownership
		// falls through to the park handling.
		if park := run.Status.CapacityPark; park != nil && park.State == courierv1alpha1.CapacityParkResuming &&
			park.SourceOwnership == courierv1alpha1.CapacityParkOwnershipRetained {
			// Fall through to the retained-park checks below.
		} else if park != nil && park.State != courierv1alpha1.CapacityParkResuming {
			return false, ctrl.Result{}, nil
		} else {
			head, _, err := r.resolveLiveHead(ctx, run)
			if errors.Is(err, errLiveHeadBranchMissing) && (run.Spec.Resume.HeadSHA != "" || run.Spec.Resume.LastCommit != "") {
				before := run.DeepCopy()
				r.recordCapacityResume(run, run.Spec.Resume, lane, head, "stale-authority", false)
				if err := r.patchStatus(ctx, before, run); err != nil {
					return true, ctrl.Result{}, err
				}
				return false, ctrl.Result{}, nil
			}
			if errors.Is(err, errLiveHeadBranchMissing) {
				// An unpublished empty resume has no live SHA to judge;
				// fall back to the derived branch for validation.
				head, err = resolveRunBranch(ctx, run, r.PRHeadResolver)
				if err != nil {
					return true, ctrl.Result{}, err
				}
			} else if err != nil {
				return true, ctrl.Result{}, err
			}
			reason, _, ok := r.validateCapacityResume(run, adapter, item, lane, head)
			if ok {
				return false, ctrl.Result{}, nil
			}
			before := run.DeepCopy()
			r.recordCapacityResume(run, run.Spec.Resume, lane, head, reason, false)
			if err := r.patchStatus(ctx, before, run); err != nil {
				return true, ctrl.Result{}, err
			}
			return false, ctrl.Result{}, nil
		}
	}
	park := run.Status.CapacityPark
	// A launch that succeeded but whose Running status patch failed leaves
	// a live coordinator holding the run. No abandonment or repark path
	// below may release the lane slot while that writer continues; let the
	// launch retry proceed instead, exactly as the Claimed
	// external-capacity check does.
	live, err := r.hasLiveCoordinatorPod(ctx, run)
	if err != nil {
		return true, ctrl.Result{}, err
	}
	if live {
		return false, ctrl.Result{}, nil
	}
	policy, enabled := capacityParkPolicyFor(lane)
	if !enabled {
		return r.abandonClaimedCapacityPark(ctx, run, "policy-disabled", false)
	}
	now := r.clock().UTC()
	if run.Annotations[courierv1alpha1.SoftStopAnnotation] != "" {
		return r.abandonClaimedCapacityPark(ctx, run, "operator-cancelled", false)
	}
	deadline := capacityParkCooldownDeadline(park, policy)
	if deadline.IsZero() || !now.Before(deadline) {
		return r.abandonClaimedCapacityPark(ctx, run, "park-expired", false)
	}
	if !capacityParkCheckpointStillValid(run, park) {
		return r.abandonClaimedCapacityPark(ctx, run, "checkpoint-corrupt", false)
	}
	// The parked head is judged against the live forge, not the run's
	// persisted status: a pull request or work branch can change between
	// the wake check and this launch retry.
	liveHead, shaKnown, err := r.resolveLiveHead(ctx, run)
	if errors.Is(err, errLiveHeadBranchMissing) {
		if park.WorkState == "pushed" || park.HeadSHA != "" || park.LastCommit != "" {
			return r.abandonClaimedCapacityPark(ctx, run, "stale-authority", false)
		}
		liveHead, shaKnown, err = HeadRef{Branch: park.Branch}, false, nil
	}
	if err != nil {
		return true, ctrl.Result{}, err
	}
	if park.Branch != "" && liveHead.Branch != park.Branch {
		return r.abandonClaimedCapacityPark(ctx, run, "stale-authority", false)
	}
	if shaKnown && liveHead.SHA != "" && park.HeadSHA == "" && park.LastCommit == "" {
		return r.abandonClaimedCapacityPark(ctx, run, "stale-authority", false)
	}
	if run.Spec.Mode == courierv1alpha1.ModeFixPR || run.Spec.Mode == courierv1alpha1.ModeRebase {
		if park.LastCommit != "" {
			if liveHead.SHA != park.LastCommit {
				return r.abandonClaimedCapacityPark(ctx, run, "stale-authority", false)
			}
		} else if park.HeadSHA != "" && liveHead.SHA != "" && liveHead.SHA != park.HeadSHA {
			return r.abandonClaimedCapacityPark(ctx, run, "stale-authority", false)
		}
	} else if shaKnown && park.LastCommit != "" {
		if liveHead.SHA != park.LastCommit {
			return r.abandonClaimedCapacityPark(ctx, run, "stale-authority", false)
		}
	} else if park.HeadSHA != "" && liveHead.SHA != "" && liveHead.SHA != park.HeadSHA {
		return r.abandonClaimedCapacityPark(ctx, run, "stale-authority", false)
	}
	if park.LaneCompatDigest != "" && lane != nil && park.LaneCompatDigest != capacityParkLaneCompatDigest(lane) {
		return r.abandonClaimedCapacityPark(ctx, run, "lane-incompatible", false)
	}
	proof, retainErr := r.retainCapacityOwnership(ctx, adapter, item, run, lane, park, deadline)
	if retainErr != nil {
		if errors.Is(retainErr, source.ErrStaleCapacitySettlement) || errors.Is(retainErr, source.ErrSuperseded) {
			return r.abandonClaimedCapacityPark(ctx, run, "stale-authority", false)
		}
		if errors.Is(retainErr, source.ErrUnsupportedCapacityRecovery) {
			return r.abandonClaimedCapacityPark(ctx, run, "source-unsupported", true)
		}
		if park.OwnershipExpiresAt != nil && !now.Before(park.OwnershipExpiresAt.Time) {
			return r.abandonClaimedCapacityPark(ctx, run, "ownership-lost", false)
		}
		earliest := time.Time{}
		if park.OwnershipExpiresAt != nil {
			remaining := park.OwnershipExpiresAt.Time.Sub(now) / 2
			if remaining > 0 {
				earliest = now.Add(remaining)
			}
		}
		return r.reparkClaimedCapacityPark(ctx, run, park, nil, "ownership-renewal", boundedParkProbe(now, earliest, policy.ProbeInterval, run, "claim-renew"), policy)
	}
	if lane.Suspended() {
		return r.reparkClaimedCapacityPark(ctx, run, park, &proof, "lane-suspended", boundedParkProbe(now, time.Time{}, policy.ProbeInterval, run, "claim-suspended"), policy)
	}
	var lanes courierv1alpha1.LaneProfileList
	if err := r.reader().List(ctx, &lanes, client.InNamespace(run.Namespace)); err != nil {
		return true, ctrl.Result{}, err
	}
	if cooldown, active := courierv1alpha1.CapacityCooldownActive(lane, lanes.Items, now); active {
		return r.reparkClaimedCapacityPark(ctx, run, park, &proof, "capacity-cooldown", boundedParkProbe(now, cooldown.NextEligibleAt.Time, policy.ProbeInterval, run, "claim-cooldown"), policy)
	}
	if posture, blocked := externalCapacityBlocks(r.ExternalCapacity, lane.CapacityIdentity(), ""); blocked {
		return r.reparkClaimedCapacityPark(ctx, run, park, &proof, "external-capacity", boundedParkProbe(now, time.Time{}, policy.ProbeInterval, run, string(posture.State)), policy)
	}
	before := run.DeepCopy()
	applyCapacityOwnershipProof(park, proof)
	run.Status.SourceReceipt = proof.FenceToken
	run.Status.CapacityPark = park
	if err := r.patchStatus(ctx, before, run); err != nil {
		return true, ctrl.Result{}, err
	}
	return false, ctrl.Result{}, nil
}

func applyCapacityOwnershipProof(park *courierv1alpha1.CapacityParkState, proof source.CapacityOwnershipProof) {
	park.SourceOwnership = courierv1alpha1.CapacityParkOwnershipRetained
	park.SourceGeneration = proof.Generation
	park.SourceReceiptDigest = sourceReceiptDigest(proof.FenceToken)
	park.OwnershipExpiresAt = &metav1.Time{Time: proof.ExpiresAt}
}

func ensureCapacityParkDiagnostic(run *courierv1alpha1.CoderRun, now time.Time) {
	if run.Status.TerminalDiagnostic != nil {
		return
	}
	observedAt := metav1.NewTime(now)
	run.Status.TerminalDiagnostic = &courierv1alpha1.TerminalDiagnostic{
		Category:   courierv1alpha1.TerminalDiagnosticCategoryCapacityExhaustion,
		Reason:     categoryDiagnosticReason(courierv1alpha1.TerminalDiagnosticCategoryCapacityExhaustion),
		ObservedAt: &observedAt,
	}
}

func (r *CoderRunReconciler) abandonClaimedCapacityPark(ctx context.Context, run *courierv1alpha1.CoderRun, result string, resumeEligible bool) (bool, ctrl.Result, error) {
	now := r.clock().UTC()
	before := run.DeepCopy()
	park := run.Status.CapacityPark
	if park == nil {
		park = &courierv1alpha1.CapacityParkState{}
		run.Status.CapacityPark = park
	}
	park.State = courierv1alpha1.CapacityParkSettling
	park.WaitReason = ""
	park.NextProbeAt = nil
	park.RecoveryResult = result
	park.LastRecoveryAt = &metav1.Time{Time: now}
	park.UpdatedAt = &metav1.Time{Time: now}
	if result == "checkpoint-corrupt" {
		park.CheckpointValid = false
	}
	park.ResumeEligible = resumeEligible && park.CheckpointValid
	if park.SourceOwnership == "" || park.SourceOwnership == courierv1alpha1.CapacityParkOwnershipRetained {
		park.SourceOwnership = courierv1alpha1.CapacityParkOwnershipSettled
	}
	ensureCapacityParkDiagnostic(run, now)
	run.Status.Phase = courierv1alpha1.PhaseBlockedExternal
	r.setLifecycleReport(run, false, lifecycleReportPendingReason, "")
	if err := r.patchStatus(ctx, before, run); err != nil {
		return true, ctrl.Result{}, err
	}
	return true, ctrl.Result{RequeueAfter: observationRequeueDelay}, nil
}

func (r *CoderRunReconciler) reparkClaimedCapacityPark(ctx context.Context, run *courierv1alpha1.CoderRun, park *courierv1alpha1.CapacityParkState, proof *source.CapacityOwnershipProof, reason string, next time.Time, policy capacityParkingPolicy) (bool, ctrl.Result, error) {
	now := r.clock().UTC()
	before := run.DeepCopy()
	if proof != nil {
		applyCapacityOwnershipProof(park, *proof)
		run.Status.SourceReceipt = proof.FenceToken
	}
	if park.WakeAttempts > 0 {
		park.WakeAttempts--
	}
	park.State = courierv1alpha1.CapacityParkParked
	park.WaitReason = reason
	park.UpdatedAt = &metav1.Time{Time: now}
	next = clampCapacityParkProbe(now, park, policy.MaxPark, next)
	park.NextProbeAt = &metav1.Time{Time: next}
	run.Status.CapacityPark = park
	ensureCapacityParkDiagnostic(run, now)
	run.Status.Phase = courierv1alpha1.PhaseBlockedExternal
	if err := r.patchStatus(ctx, before, run); err != nil {
		return true, ctrl.Result{}, err
	}
	return true, ctrl.Result{RequeueAfter: next.Sub(now)}, nil
}

func (r *CoderRunReconciler) markCapacityParkResumed(run *courierv1alpha1.CoderRun) {
	if run == nil || run.Status.CapacityPark == nil || run.Status.CapacityPark.State != courierv1alpha1.CapacityParkResuming {
		return
	}
	now := r.clock().UTC()
	run.Status.TerminalDiagnostic = nil
	park := run.Status.CapacityPark
	park.State = courierv1alpha1.CapacityParkResumed
	park.RecoveryResult = "resumed"
	park.LastRecoveryAt = &metav1.Time{Time: now}
	park.UpdatedAt = &metav1.Time{Time: now}
}

func (r *CoderRunReconciler) noteCapacityParkSettlement(run *courierv1alpha1.CoderRun, statusValue metav1.ConditionStatus, reason string) {
	park := run.Status.CapacityPark
	if park == nil {
		return
	}
	now := r.clock().UTC()
	park.UpdatedAt = &metav1.Time{Time: now}
	if statusValue == metav1.ConditionTrue && reason == capacityRecoverySettled {
		park.State = courierv1alpha1.CapacityParkSettled
		switch park.RecoveryResult {
		case "", "source-unsupported", "ownership-unavailable":
			park.RecoveryResult = "fallback-settled"
		}
		park.NextProbeAt = nil
		park.WaitReason = ""
		park.LastRecoveryAt = &metav1.Time{Time: now}
		return
	}
	if statusValue != metav1.ConditionFalse {
		return
	}
	switch reason {
	case capacityRecoveryStale:
		park.State = courierv1alpha1.CapacityParkDiscarded
		park.RecoveryResult = "stale-authority"
		park.ResumeEligible = false
		park.NextProbeAt = nil
		park.WaitReason = ""
		park.LastRecoveryAt = &metav1.Time{Time: now}
	case capacityRecoveryUnsupported:
		park.State = courierv1alpha1.CapacityParkDiscarded
		park.RecoveryResult = "source-unsupported"
		park.ResumeEligible = false
		park.NextProbeAt = nil
		park.WaitReason = ""
		park.LastRecoveryAt = &metav1.Time{Time: now}
	case capacityRecoveryUnsafeWork:
		if park.RecoveryResult == "" {
			park.RecoveryResult = "unsafe-work"
		}
		park.State = courierv1alpha1.CapacityParkDiscarded
		park.ResumeEligible = false
		park.NextProbeAt = nil
		park.WaitReason = ""
		park.LastRecoveryAt = &metav1.Time{Time: now}
	}
}

func (r *CoderRunReconciler) abandonCapacityPark(ctx context.Context, run *courierv1alpha1.CoderRun, result string, resumeEligible bool) (ctrl.Result, error) {
	now := r.clock().UTC()
	before := run.DeepCopy()
	park := run.Status.CapacityPark
	if park == nil {
		park = &courierv1alpha1.CapacityParkState{}
		run.Status.CapacityPark = park
	}
	park.State = courierv1alpha1.CapacityParkSettling
	park.WaitReason = ""
	park.NextProbeAt = nil
	park.RecoveryResult = result
	park.LastRecoveryAt = &metav1.Time{Time: now}
	park.UpdatedAt = &metav1.Time{Time: now}
	if result == "checkpoint-corrupt" {
		park.CheckpointValid = false
	}
	park.ResumeEligible = resumeEligible && park.CheckpointValid
	if park.SourceOwnership == "" || park.SourceOwnership == courierv1alpha1.CapacityParkOwnershipRetained {
		park.SourceOwnership = courierv1alpha1.CapacityParkOwnershipSettled
	}
	if run.Status.Phase != courierv1alpha1.PhaseBlockedExternal {
		run.Status.Phase = courierv1alpha1.PhaseBlockedExternal
	}
	r.setLifecycleReport(run, false, lifecycleReportPendingReason, "")
	if err := r.patchStatusObserved(ctx, before, run); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: observationRequeueDelay}, nil
}
