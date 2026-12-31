package controller

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/branch"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/source"
)

type parkingSource struct {
	*capacitySource
	clock      func() time.Time
	renewErr   error
	renewCalls []source.CapacityOwnershipRenewal
	workPrefix string
	renewLease time.Duration
}

func (s *parkingSource) RenewCapacityOwnership(_ context.Context, _ source.WorkItem, request source.CapacityOwnershipRenewal) (source.CapacityOwnershipProof, error) {
	s.renewCalls = append(s.renewCalls, request)
	if s.renewErr != nil {
		return source.CapacityOwnershipProof{}, s.renewErr
	}
	expires := request.NotAfter
	if s.renewLease > 0 {
		if leased := s.clock().Add(s.renewLease); leased.Before(expires) {
			expires = leased
		}
	}
	workIdentity := request.WorkIdentity
	if workIdentity == "" {
		workIdentity = "work"
	}
	if s.workPrefix != "" {
		workIdentity = s.workPrefix + ":" + workIdentity
	}
	token := request.FenceToken
	if token == "" {
		token = "retained-receipt"
	}
	return source.CapacityOwnershipProof{
		FenceToken:   token,
		WorkIdentity: workIdentity,
		Generation:   "gen-7",
		ExpiresAt:    expires,
	}, nil
}

func (s *parkingSource) WorkIdentity(id string) string {
	return "work/" + id
}

type parkingFixture struct {
	client client.Client
	lane   *courierv1alpha1.LaneProfile
	run    *courierv1alpha1.CoderRun
	pod    *corev1.Pod
	source *parkingSource
	now    time.Time
}

func newParkingFixture(t *testing.T, lanePolicy *courierv1alpha1.CapacityParkingPolicy) *parkingFixture {
	t.Helper()
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	lane := admissionLane("pool-a", 1)
	lane.Spec.Roles = map[string]string{"coordinator": "test-model"}
	lane.Spec.CapacityParking = lanePolicy
	branchName := branch.ResolveIssueBranch("acme/widgets", 1)
	run := admissionRun("parked", "pool-a", courierv1alpha1.PhaseRunning)
	run.UID = "run-uid"
	run.Spec.WorkItemID = "work-item"
	run.Status.Branch = branchName
	run.Status.HeadSHA = "abc123"
	run.Status.LastCommit = "abc123"
	run.Status.SourceReceipt = "receipt-1"
	run.Status.Checkpoint = &courierv1alpha1.Checkpoint{
		Plan:            "finish the fix",
		CompletedBriefs: []courierv1alpha1.Brief{{ID: "b1", Summary: "implemented", Commit: "abc123"}},
		Budget:          &courierv1alpha1.CheckpointBudget{ToolCallsUsed: 4, WallClockSecondsUsed: 30},
	}
	run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{
		State: "pushed", Branch: branchName, Head: "abc123", RemoteHead: "abc123",
	}
	pod := parkingPod(run, `{"phase":"NeedsHuman","result":"needs-human","exit_code":2,"reason":"provider allowance spent","outcome":"capacity_exhausted","result_kind":"capacity_exhausted","category":"capacity-exhaustion","workspace_safety":{"state":"pushed","branch":"`+branchName+`","head":"abc123","remoteHead":"abc123"}}`)
	src := &parkingSource{capacitySource: &capacitySource{admissionSource: &admissionSource{}}, clock: func() time.Time { return now }}
	c := capacityTestClient(t, lane, run, pod)
	return &parkingFixture{client: c, lane: lane, run: run, pod: pod, source: src, now: now}
}

func parkingPod(run *courierv1alpha1.CoderRun, message string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      run.Name + "-control",
			Namespace: run.Namespace,
			UID:       types.UID("pod-uid"),
			Labels:    map[string]string{executor.LabelRun: executor.RunLabelValue(run.Name)},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodFailed,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: coordinatorContainerName,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 2,
					Message:  "COURIER_TERMINATION " + message,
				}},
			}},
		},
	}
}

func (f *parkingFixture) reconciler(secure bool, launch func(context.Context, *courierv1alpha1.CoderRun) error) *CoderRunReconciler {
	r := &CoderRunReconciler{
		Client:       f.client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": f.source}),
		StatusWriter: fakeStatusWriter{client: f.client},
		Now:          func() time.Time { return f.now },
	}
	if launch != nil {
		r.Launch = launch
	}
	if secure {
		r.Secure = &SecureControl{Client: f.client, APIReader: f.client, Config: SecureConfig{Now: func() time.Time { return f.now }}}
	}
	return r
}

func (f *parkingFixture) storedRun(t *testing.T) courierv1alpha1.CoderRun {
	t.Helper()
	var run courierv1alpha1.CoderRun
	if err := f.client.Get(context.Background(), client.ObjectKeyFromObject(f.run), &run); err != nil {
		t.Fatal(err)
	}
	return run
}

func TestCapacityParkRetainsOwnershipFreesCapacityAndResumesAfterCooldown(t *testing.T) {
	ctx := context.Background()
	f := newParkingFixture(t, &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60})
	entered := f.reconciler(true, nil)
	result, err := entered.Reconcile(ctx, admissionRequest(f.run.Name))
	if err != nil || result.RequeueAfter <= 0 {
		t.Fatalf("park reconcile = %#v, %v", result, err)
	}
	stored := f.storedRun(t)
	if stored.Status.Phase != courierv1alpha1.PhaseBlockedExternal || stored.Status.CapacityPark == nil {
		t.Fatalf("stored phase/park = %q/%#v", stored.Status.Phase, stored.Status.CapacityPark)
	}
	park := stored.Status.CapacityPark
	if park.State != courierv1alpha1.CapacityParkParked || park.SourceOwnership != courierv1alpha1.CapacityParkOwnershipRetained {
		t.Fatalf("park state/ownership = %q/%q", park.State, park.SourceOwnership)
	}
	if !park.CheckpointValid || park.CheckpointDigest != courierv1alpha1.CheckpointDigest(f.run.Status.Checkpoint) {
		t.Fatalf("checkpoint validity/digest = %v/%q", park.CheckpointValid, park.CheckpointDigest)
	}
	if !park.WritersDrained || park.SourceGeneration != "gen-7" || park.OwnershipExpiresAt == nil {
		t.Fatalf("park evidence = %#v", park)
	}
	if park.NextProbeAt == nil || !park.NextProbeAt.Time.After(f.now) {
		t.Fatalf("next probe = %v, want after %v", park.NextProbeAt, f.now)
	}
	if len(f.source.renewCalls) != 1 || len(f.source.settled) != 0 || len(f.source.reports) != 0 {
		t.Fatalf("source calls renew=%d settled=%d reports=%d", len(f.source.renewCalls), len(f.source.settled), len(f.source.reports))
	}
	if stored.Status.Checkpoint == nil || stored.Status.Checkpoint.Budget == nil || stored.Status.Checkpoint.Budget.ToolCallsUsed != 4 {
		t.Fatalf("checkpoint lost at park: %#v", stored.Status.Checkpoint)
	}
	if _, err := getPod(ctx, f.client, f.pod); err == nil {
		t.Fatal("terminated control pod was not deleted after park")
	}
	var lane courierv1alpha1.LaneProfile
	if err := f.client.Get(ctx, client.ObjectKeyFromObject(f.lane), &lane); err != nil {
		t.Fatal(err)
	}
	if !lane.CooldownActive(f.now) || lane.Status.CapacityCooldown.NextEligibleAt.Time.Before(f.now.Add(14*time.Minute)) {
		t.Fatalf("lane cooldown = %#v", lane.Status.CapacityCooldown)
	}

	var launched []string
	otherLauncher := func(_ context.Context, run *courierv1alpha1.CoderRun) error {
		launched = append(launched, run.Name)
		return nil
	}
	otherLane := admissionLane("pool-b", 1)
	otherLane.Spec.Roles = map[string]string{"coordinator": "test-model"}
	if err := f.client.Create(ctx, otherLane); err != nil {
		t.Fatal(err)
	}
	other := admissionRun("unrelated", "pool-b", courierv1alpha1.PhasePending)
	other.Spec.WorkItemID = "other-work"
	if err := f.client.Create(ctx, other); err != nil {
		t.Fatal(err)
	}
	wokeReconciler := f.reconciler(false, otherLauncher)
	if _, err := wokeReconciler.Reconcile(ctx, admissionRequest(other.Name)); err != nil {
		t.Fatalf("unrelated run reconcile: %v", err)
	}
	if len(launched) != 1 || launched[0] != other.Name {
		t.Fatalf("unrelated launches = %v, want the unrelated run admitted beside the parked run", launched)
	}
	var storedOther courierv1alpha1.CoderRun
	if err := f.client.Get(ctx, client.ObjectKeyFromObject(other), &storedOther); err != nil {
		t.Fatal(err)
	}
	if storedOther.Status.Phase != courierv1alpha1.PhaseRunning {
		t.Fatalf("unrelated phase = %q, want Running", storedOther.Status.Phase)
	}
	storedOther.Status.Phase = courierv1alpha1.PhaseDone
	if err := f.client.Status().Update(ctx, &storedOther); err != nil {
		t.Fatal(err)
	}
	if admitted := admittedCount([]courierv1alpha1.CoderRun{f.storedRun(t), storedOther}, "pool-a"); admitted != 0 {
		t.Fatalf("parked run still consumes pool-a capacity: admitted=%d", admitted)
	}

	// A controller restart before the probe re-derives the same park and does
	// not launch or settle again.
	restarted := f.reconciler(false, otherLauncher)
	if _, err := restarted.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
		t.Fatalf("restarted park reconcile: %v", err)
	}
	if stored := f.storedRun(t); stored.Status.CapacityPark.WakeAttempts != 0 || stored.Status.Phase != courierv1alpha1.PhaseBlockedExternal {
		t.Fatalf("restart changed park prefix: %#v", stored.Status.CapacityPark)
	}
	if len(f.source.settled) != 0 || len(launched) != 1 {
		t.Fatalf("restart settled or launched: settled=%d launches=%v", len(f.source.settled), launched)
	}

	f.now = f.now.Add(20 * time.Minute)
	result, err = restarted.Reconcile(ctx, admissionRequest(f.run.Name))
	if err != nil || result.RequeueAfter == 0 {
		t.Fatalf("wake reconcile = %#v, %v", result, err)
	}
	stored = f.storedRun(t)
	if stored.Status.Phase != courierv1alpha1.PhaseClaimed || stored.Status.CapacityPark.State != courierv1alpha1.CapacityParkResuming {
		t.Fatalf("wake phase/park = %q/%#v", stored.Status.Phase, stored.Status.CapacityPark)
	}
	if stored.Status.CapacityPark.WakeAttempts != 1 || stored.Status.CapacityPark.LastWakeReason != "capacity-available" {
		t.Fatalf("wake record = %#v", stored.Status.CapacityPark)
	}
	if stored.Status.TerminalDiagnostic == nil || stored.Status.TerminalDiagnostic.Category != courierv1alpha1.TerminalDiagnosticCategoryCapacityExhaustion {
		t.Fatalf("wake lost the capacity diagnostic needed for fallback: %#v", stored.Status.TerminalDiagnostic)
	}
	if len(f.source.renewCalls) < 2 {
		t.Fatalf("wake did not revalidate ownership: renew calls = %d", len(f.source.renewCalls))
	}
	lastRenew := f.source.renewCalls[len(f.source.renewCalls)-1]
	if lastRenew.FenceToken != "receipt-1" || lastRenew.CapacityIdentity != "pool-a" {
		t.Fatalf("wake renewal = %#v", lastRenew)
	}
	if _, err := restarted.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
		t.Fatalf("claimed resume reconcile: %v", err)
	}
	stored = f.storedRun(t)
	if stored.Status.Phase != courierv1alpha1.PhaseRunning || stored.Status.CapacityPark.State != courierv1alpha1.CapacityParkResumed {
		t.Fatalf("resumed phase/park = %q/%#v", stored.Status.Phase, stored.Status.CapacityPark)
	}
	if stored.Status.CapacityPark.RecoveryResult != "resumed" {
		t.Fatalf("recovery result = %q, want resumed", stored.Status.CapacityPark.RecoveryResult)
	}
	if stored.Status.TerminalDiagnostic != nil {
		t.Fatalf("resumed run kept stale terminal diagnostic: %#v", stored.Status.TerminalDiagnostic)
	}
	if len(launched) != 2 || launched[1] != f.run.Name {
		t.Fatalf("resume launches = %v, want parked run launched once", launched)
	}
	if len(f.source.settled) != 0 || len(f.source.reports) != 0 || len(f.source.claimed) != 1 {
		t.Fatalf("same-run resume must not settle/re-report/re-claim: settled=%d reports=%d claims=%d", len(f.source.settled), len(f.source.reports), len(f.source.claimed))
	}
	if stored.Status.Restarts != 0 {
		t.Fatalf("provider wait consumed infrastructure restarts: %d", stored.Status.Restarts)
	}
}

func TestCapacityParkUnsupportedSourceSettlesForFreshClaimResume(t *testing.T) {
	ctx := context.Background()
	f := newParkingFixture(t, &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60})
	f.source.workPrefix = ""
	fallback := &capacitySource{admissionSource: f.source.admissionSource}
	r := &CoderRunReconciler{
		Client:       f.client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": fallback}),
		StatusWriter: fakeStatusWriter{client: f.client},
		Now:          func() time.Time { return f.now },
		Secure:       &SecureControl{Client: f.client, APIReader: f.client, Config: SecureConfig{Now: func() time.Time { return f.now }}},
	}
	if _, err := r.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
		t.Fatal(err)
	}
	stored := f.storedRun(t)
	if len(fallback.settled) != 1 {
		t.Fatalf("fallback settlements = %d, want existing fenced handoff", len(fallback.settled))
	}
	if stored.Status.CapacityPark == nil || stored.Status.CapacityPark.State != courierv1alpha1.CapacityParkSettled ||
		!stored.Status.CapacityPark.ResumeEligible || stored.Status.CapacityPark.RecoveryResult != "fallback-settled" {
		t.Fatalf("fallback park = %#v", stored.Status.CapacityPark)
	}
	if stored.Status.Checkpoint == nil || stored.Status.CapacityPark.CheckpointDigest != courierv1alpha1.CheckpointDigest(stored.Status.Checkpoint) {
		t.Fatalf("fallback lost checkpoint identity: %#v", stored.Status.CapacityPark)
	}
	if cond := findCondition(stored.Status.Conditions, courierv1alpha1.ConditionCapacityRecovery); cond == nil || cond.Reason != capacityRecoverySettled {
		t.Fatalf("capacity recovery condition = %#v", cond)
	}
}

func TestCapacityParkInvalidCheckpointUsesExistingPathWithoutResume(t *testing.T) {
	ctx := context.Background()
	f := newParkingFixture(t, &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60})
	f.run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{
		State: "dirty", Branch: f.run.Status.Branch, Head: "abc123",
	}
	f.pod = parkingPod(f.run, `{"phase":"NeedsHuman","result":"needs-human","exit_code":2,"reason":"provider allowance spent","outcome":"capacity_exhausted","result_kind":"capacity_exhausted","category":"capacity-exhaustion","workspace_safety":{"state":"dirty","branch":"`+f.run.Status.Branch+`","head":"abc123"}}`)
	f.client = capacityTestClient(t, f.lane, f.run, f.pod)
	f.source = &parkingSource{capacitySource: &capacitySource{admissionSource: &admissionSource{}}, clock: func() time.Time { return f.now }}
	fallback := &capacitySource{admissionSource: f.source.admissionSource}
	r := &CoderRunReconciler{
		Client:       f.client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": fallback}),
		StatusWriter: fakeStatusWriter{client: f.client},
		Now:          func() time.Time { return f.now },
		Secure:       &SecureControl{Client: f.client, APIReader: f.client, Config: SecureConfig{Now: func() time.Time { return f.now }}},
	}
	if _, err := r.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
		t.Fatal(err)
	}
	stored := f.storedRun(t)
	if stored.Status.CapacityPark == nil || stored.Status.CapacityPark.CheckpointValid ||
		stored.Status.CapacityPark.ResumeEligible || stored.Status.CapacityPark.RecoveryResult != "checkpoint-invalid" {
		t.Fatalf("invalid checkpoint park = %#v", stored.Status.CapacityPark)
	}
	if len(fallback.settled) != 0 {
		t.Fatalf("unsafe workspace settled ownership: %#v", fallback.settled)
	}
	if cond := findCondition(stored.Status.Conditions, courierv1alpha1.ConditionCapacityRecovery); cond == nil || cond.Reason != capacityRecoveryUnsafeWork {
		t.Fatalf("capacity recovery condition = %#v, want UnsafeWork", cond)
	}
}

func TestCapacityParkWakeHonorsSuspensionCancellationCorruptionAndOwnership(t *testing.T) {
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	base := func(t *testing.T) *parkingFixture {
		t.Helper()
		f := newParkingFixture(t, &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60})
		return f
	}
	t.Run("lane suspension", func(t *testing.T) {
		ctx := context.Background()
		f := base(t)
		if _, err := f.reconciler(true, nil).Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
			t.Fatal(err)
		}
		f.now = now.Add(20 * time.Minute)
		var lane courierv1alpha1.LaneProfile
		if err := f.client.Get(ctx, client.ObjectKeyFromObject(f.lane), &lane); err != nil {
			t.Fatal(err)
		}
		lane.Annotations = map[string]string{courierv1alpha1.SuspendAnnotation: "true"}
		if err := f.client.Update(ctx, &lane); err != nil {
			t.Fatal(err)
		}
		launches := 0
		r := f.reconciler(false, func(context.Context, *courierv1alpha1.CoderRun) error { launches++; return nil })
		if _, err := r.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
			t.Fatal(err)
		}
		stored := f.storedRun(t)
		if stored.Status.Phase != courierv1alpha1.PhaseBlockedExternal || stored.Status.CapacityPark.WaitReason != "lane-suspended" ||
			stored.Status.CapacityPark.WakeAttempts != 0 || launches != 0 {
			t.Fatalf("suspended park = phase %q park %#v launches %d", stored.Status.Phase, stored.Status.CapacityPark, launches)
		}
	})
	t.Run("operator cancellation", func(t *testing.T) {
		ctx := context.Background()
		f := base(t)
		if _, err := f.reconciler(true, nil).Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
			t.Fatal(err)
		}
		stored := f.storedRun(t)
		stored.Annotations = map[string]string{courierv1alpha1.SoftStopAnnotation: "stop-1"}
		if err := f.client.Update(ctx, &stored); err != nil {
			t.Fatal(err)
		}
		launches := 0
		r := f.reconciler(false, func(context.Context, *courierv1alpha1.CoderRun) error { launches++; return nil })
		if _, err := r.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
			t.Fatal(err)
		}
		stored = f.storedRun(t)
		if stored.Status.CapacityPark.State != courierv1alpha1.CapacityParkSettling ||
			stored.Status.CapacityPark.RecoveryResult != "operator-cancelled" || stored.Status.CapacityPark.ResumeEligible || launches != 0 {
			t.Fatalf("cancelled park = %#v launches %d", stored.Status.CapacityPark, launches)
		}
	})
	t.Run("checkpoint corruption", func(t *testing.T) {
		ctx := context.Background()
		f := base(t)
		if _, err := f.reconciler(true, nil).Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
			t.Fatal(err)
		}
		stored := f.storedRun(t)
		stored.Status.Checkpoint.Plan = "tampered"
		if err := f.client.Status().Update(ctx, &stored); err != nil {
			t.Fatal(err)
		}
		launches := 0
		r := f.reconciler(false, func(context.Context, *courierv1alpha1.CoderRun) error { launches++; return nil })
		if _, err := r.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
			t.Fatal(err)
		}
		stored = f.storedRun(t)
		if stored.Status.CapacityPark.State != courierv1alpha1.CapacityParkSettling ||
			stored.Status.CapacityPark.RecoveryResult != "checkpoint-corrupt" || stored.Status.CapacityPark.CheckpointValid || launches != 0 {
			t.Fatalf("corrupt park = %#v launches %d", stored.Status.CapacityPark, launches)
		}
	})
	t.Run("stale ownership renewal", func(t *testing.T) {
		ctx := context.Background()
		f := base(t)
		if _, err := f.reconciler(true, nil).Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
			t.Fatal(err)
		}
		f.now = now.Add(20 * time.Minute)
		f.source.renewErr = source.ErrStaleCapacitySettlement
		launches := 0
		r := f.reconciler(false, func(context.Context, *courierv1alpha1.CoderRun) error { launches++; return nil })
		if _, err := r.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
			t.Fatal(err)
		}
		stored := f.storedRun(t)
		if stored.Status.CapacityPark.State != courierv1alpha1.CapacityParkSettling ||
			stored.Status.CapacityPark.RecoveryResult != "stale-authority" || stored.Status.CapacityPark.ResumeEligible || launches != 0 {
			t.Fatalf("stale park = %#v launches %d", stored.Status.CapacityPark, launches)
		}
	})
	t.Run("park expiry", func(t *testing.T) {
		ctx := context.Background()
		f := base(t)
		if _, err := f.reconciler(true, nil).Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
			t.Fatal(err)
		}
		f.now = now.Add(61 * time.Minute)
		launches := 0
		r := f.reconciler(false, func(context.Context, *courierv1alpha1.CoderRun) error { launches++; return nil })
		if _, err := r.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
			t.Fatal(err)
		}
		stored := f.storedRun(t)
		if stored.Status.CapacityPark.RecoveryResult != "park-expired" || stored.Status.CapacityPark.ResumeEligible || launches != 0 {
			t.Fatalf("expired park = %#v launches %d", stored.Status.CapacityPark, launches)
		}
	})
	t.Run("lane model and context change", func(t *testing.T) {
		ctx := context.Background()
		f := base(t)
		if _, err := f.reconciler(true, nil).Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
			t.Fatal(err)
		}
		var lane courierv1alpha1.LaneProfile
		if err := f.client.Get(ctx, client.ObjectKeyFromObject(f.lane), &lane); err != nil {
			t.Fatal(err)
		}
		lane.Spec.Roles["coordinator"] = "other-model"
		if err := f.client.Update(ctx, &lane); err != nil {
			t.Fatal(err)
		}
		f.now = now.Add(20 * time.Minute)
		launches := 0
		r := f.reconciler(false, func(context.Context, *courierv1alpha1.CoderRun) error { launches++; return nil })
		if _, err := r.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
			t.Fatal(err)
		}
		stored := f.storedRun(t)
		if stored.Status.CapacityPark.RecoveryResult != "lane-incompatible" || stored.Status.CapacityPark.ResumeEligible || launches != 0 {
			t.Fatalf("lane-incompatible park = %#v launches %d", stored.Status.CapacityPark, launches)
		}
	})
	t.Run("wake budget exhausted", func(t *testing.T) {
		ctx := context.Background()
		f := newParkingFixture(t, &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 1, ProbeIntervalSeconds: 60})
		if _, err := f.reconciler(true, nil).Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
			t.Fatal(err)
		}
		stored := f.storedRun(t)
		stored.Status.CapacityPark.WakeAttempts = 1
		if err := f.client.Status().Update(ctx, &stored); err != nil {
			t.Fatal(err)
		}
		f.now = now.Add(20 * time.Minute)
		launches := 0
		r := f.reconciler(false, func(context.Context, *courierv1alpha1.CoderRun) error { launches++; return nil })
		if _, err := r.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
			t.Fatal(err)
		}
		stored = f.storedRun(t)
		if stored.Status.CapacityPark.RecoveryResult != "wake-budget-exhausted" || stored.Status.CapacityPark.ResumeEligible || launches != 0 {
			t.Fatalf("wake budget park = %#v launches %d", stored.Status.CapacityPark, launches)
		}
	})
}

func TestCapacityParkAbandonsWhenLiveForgeHeadChanges(t *testing.T) {
	ctx := context.Background()
	f := newParkingFixture(t, &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60})
	f.run.Spec.Mode = courierv1alpha1.ModeFixPR
	f.run.Spec.Ref = 42
	f.run.Spec.WorkItemID = "fix-42"
	f.run.Status.Branch = "fix-branch"
	f.run.Status.HeadSHA = "old-head"
	f.run.Status.LastCommit = "old-head"
	if err := f.client.Update(ctx, f.run); err != nil {
		t.Fatal(err)
	}
	resolver := ExistingPRHeadResolverFunc(func(context.Context, *courierv1alpha1.CoderRun) (HeadRef, error) {
		return HeadRef{Repo: "acme/widgets", Branch: "fix-branch", SHA: "new-head"}, nil
	})
	r := f.reconciler(true, nil)
	r.PRHeadResolver = resolver
	if _, err := r.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
		t.Fatal(err)
	}
	f.now = f.now.Add(20 * time.Minute)
	r = f.reconciler(false, nil)
	r.PRHeadResolver = resolver
	if _, err := r.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
		t.Fatal(err)
	}
	stored := f.storedRun(t)
	if stored.Status.CapacityPark == nil || stored.Status.CapacityPark.RecoveryResult != "stale-authority" ||
		stored.Status.CapacityPark.State != courierv1alpha1.CapacityParkSettling || stored.Status.Phase == courierv1alpha1.PhaseClaimed {
		t.Fatalf("changed live head woke parked run: phase=%q park=%#v", stored.Status.Phase, stored.Status.CapacityPark)
	}
}

func TestCapacityParkWakeAcceptsLiveHeadAtLastPublishedCommit(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	checkpoint := &courierv1alpha1.Checkpoint{Plan: "fix review", CompletedBriefs: []courierv1alpha1.Brief{{ID: "b1", Summary: "done"}}}
	lane := admissionLane("pool-a", 1)
	lane.Spec.CapacityParking = &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60}
	run := admissionRun("fix", "pool-a", courierv1alpha1.PhaseBlockedExternal)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Spec.Ref = 42
	run.Spec.WorkItemID = "fix-42"
	run.Status.Branch = "fix-branch"
	run.Status.HeadSHA = "abc123"
	run.Status.LastCommit = "new-head"
	run.Status.Checkpoint = checkpoint.DeepCopy()
	run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "pushed", Branch: "fix-branch", Head: "abc123", RemoteHead: "abc123"}
	run.Status.CapacityPark = &courierv1alpha1.CapacityParkState{
		State:            courierv1alpha1.CapacityParkParked,
		ParkedAt:         metav1.NewTime(now),
		UpdatedAt:        &metav1.Time{Time: now},
		CheckpointValid:  true,
		CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint),
		Branch:           "fix-branch",
		HeadSHA:          "abc123",
		LastCommit:       "new-head",
		LaneCompatDigest: capacityParkLaneCompatDigest(lane),
	}
	src := &parkingSource{capacitySource: &capacitySource{admissionSource: &admissionSource{}}, clock: func() time.Time { return now }}
	c := capacityTestClient(t, lane, run)
	r := &CoderRunReconciler{
		Client: c, Sources: NewSourceRegistry(map[string]source.Adapter{"test": src}),
		StatusWriter: fakeStatusWriter{client: c}, Now: func() time.Time { return now },
		PRHeadResolver: ExistingPRHeadResolverFunc(func(context.Context, *courierv1alpha1.CoderRun) (HeadRef, error) {
			return HeadRef{Repo: "acme/widgets", Branch: "fix-branch", SHA: "new-head"}, nil
		}),
	}
	if _, err := r.Reconcile(ctx, admissionRequest(run.Name)); err != nil {
		t.Fatal(err)
	}
	var stored courierv1alpha1.CoderRun
	if err := c.Get(ctx, client.ObjectKeyFromObject(run), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseClaimed || stored.Status.CapacityPark.State != courierv1alpha1.CapacityParkResuming {
		t.Fatalf("live head at last published commit did not wake parked run: phase=%q park=%#v", stored.Status.Phase, stored.Status.CapacityPark)
	}
}

func TestCapacityParkWakeRejectsVanishedResolveIssueBranch(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	checkpoint := &courierv1alpha1.Checkpoint{Plan: "fix review", CompletedBriefs: []courierv1alpha1.Brief{{ID: "b1", Summary: "done"}}}
	lane := admissionLane("pool-a", 1)
	lane.Spec.CapacityParking = &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60}
	run := admissionRun("issue", "pool-a", courierv1alpha1.PhaseBlockedExternal)
	run.Spec.Mode = courierv1alpha1.ModeResolveIssue
	run.Spec.Ref = 1
	run.Spec.WorkItemID = "work-item"
	branchName := branch.ResolveIssueBranch("acme/widgets", 1)
	run.Status.Branch = branchName
	run.Status.HeadSHA = "abc123"
	run.Status.Checkpoint = checkpoint.DeepCopy()
	run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "pushed", Branch: branchName, Head: "abc123", RemoteHead: "abc123"}
	run.Status.CapacityPark = &courierv1alpha1.CapacityParkState{
		State:            courierv1alpha1.CapacityParkParked,
		ParkedAt:         metav1.NewTime(now),
		UpdatedAt:        &metav1.Time{Time: now},
		CheckpointValid:  true,
		CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint),
		Branch:           branchName,
		HeadSHA:          "abc123",
		LaneCompatDigest: capacityParkLaneCompatDigest(lane),
	}
	src := &parkingSource{capacitySource: &capacitySource{admissionSource: &admissionSource{}}, clock: func() time.Time { return now }}
	c := capacityTestClient(t, lane, run)
	r := &CoderRunReconciler{
		Client: c, Sources: NewSourceRegistry(map[string]source.Adapter{"test": src}),
		StatusWriter: fakeStatusWriter{client: c}, Now: func() time.Time { return now },
		BranchHeadResolver: BranchHeadResolverFunc(func(context.Context, string, string) (string, bool, error) {
			return "", false, nil
		}),
	}
	if _, err := r.Reconcile(ctx, admissionRequest(run.Name)); err != nil {
		t.Fatal(err)
	}
	var stored courierv1alpha1.CoderRun
	if err := c.Get(ctx, client.ObjectKeyFromObject(run), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.CapacityPark.RecoveryResult != "stale-authority" || stored.Status.Phase == courierv1alpha1.PhaseClaimed {
		t.Fatalf("vanished published branch woke parked run: phase=%q park=%#v", stored.Status.Phase, stored.Status.CapacityPark)
	}
}

func TestSafeCapacityWorkspaceAcceptsIntegrationBranchEvidence(t *testing.T) {
	// Production evidence names the private integration branch, not the
	// remote work branch; a pushed state with matching head and remote
	// head is safe either way.
	evidence := &courierv1alpha1.WorkspaceSafetyEvidence{State: "pushed", Branch: "integration", Head: "abc123", RemoteHead: "abc123"}
	if !safeCapacityWorkspace(evidence, "courier/acme/widgets/issue-1", "abc123") {
		t.Fatal("integration-branch pushed evidence rejected")
	}
	evidence.Branch = "other-branch"
	if safeCapacityWorkspace(evidence, "courier/acme/widgets/issue-1", "abc123") {
		t.Fatal("unrelated branch evidence accepted")
	}
}

func TestCapacityParkWakeAcceptsUnpublishedEmptyBranch(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	checkpoint := &courierv1alpha1.Checkpoint{Plan: "fix review", CompletedBriefs: []courierv1alpha1.Brief{{ID: "b1", Summary: "done"}}}
	lane := admissionLane("pool-a", 1)
	lane.Spec.CapacityParking = &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60}
	run := admissionRun("issue", "pool-a", courierv1alpha1.PhaseBlockedExternal)
	run.Spec.Mode = courierv1alpha1.ModeResolveIssue
	run.Spec.Ref = 1
	run.Spec.WorkItemID = "work-item"
	branchName := branch.ResolveIssueBranch("acme/widgets", 1)
	run.Status.Branch = branchName
	run.Status.Checkpoint = checkpoint.DeepCopy()
	run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "empty", Branch: branchName, Head: "abc123", RemoteHead: "abc123"}
	run.Status.CapacityPark = &courierv1alpha1.CapacityParkState{
		State:            courierv1alpha1.CapacityParkParked,
		ParkedAt:         metav1.NewTime(now),
		UpdatedAt:        &metav1.Time{Time: now},
		CheckpointValid:  true,
		CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint),
		Branch:           branchName,
		LaneCompatDigest: capacityParkLaneCompatDigest(lane),
	}
	src := &parkingSource{capacitySource: &capacitySource{admissionSource: &admissionSource{}}, clock: func() time.Time { return now }}
	c := capacityTestClient(t, lane, run)
	r := &CoderRunReconciler{
		Client: c, Sources: NewSourceRegistry(map[string]source.Adapter{"test": src}),
		StatusWriter: fakeStatusWriter{client: c}, Now: func() time.Time { return now },
		BranchHeadResolver: BranchHeadResolverFunc(func(context.Context, string, string) (string, bool, error) {
			return "", false, nil
		}),
	}
	if _, err := r.Reconcile(ctx, admissionRequest(run.Name)); err != nil {
		t.Fatal(err)
	}
	var stored courierv1alpha1.CoderRun
	if err := c.Get(ctx, client.ObjectKeyFromObject(run), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseClaimed || stored.Status.CapacityPark.State != courierv1alpha1.CapacityParkResuming {
		t.Fatalf("unpublished empty park did not wake: phase=%q park=%#v", stored.Status.Phase, stored.Status.CapacityPark)
	}
}

func TestCapacityParkWakeRejectsAppearedUnpublishedBranch(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	checkpoint := &courierv1alpha1.Checkpoint{Plan: "fix review", CompletedBriefs: []courierv1alpha1.Brief{{ID: "b1", Summary: "done"}}}
	lane := admissionLane("pool-a", 1)
	lane.Spec.CapacityParking = &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60}
	run := admissionRun("issue", "pool-a", courierv1alpha1.PhaseBlockedExternal)
	run.Spec.Mode = courierv1alpha1.ModeResolveIssue
	run.Spec.Ref = 1
	run.Spec.WorkItemID = "work-item"
	branchName := branch.ResolveIssueBranch("acme/widgets", 1)
	run.Status.Branch = branchName
	run.Status.Checkpoint = checkpoint.DeepCopy()
	run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "empty", Branch: branchName, Head: "abc123", RemoteHead: "abc123"}
	run.Status.CapacityPark = &courierv1alpha1.CapacityParkState{
		State:            courierv1alpha1.CapacityParkParked,
		ParkedAt:         metav1.NewTime(now),
		UpdatedAt:        &metav1.Time{Time: now},
		CheckpointValid:  true,
		CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint),
		Branch:           branchName,
		LaneCompatDigest: capacityParkLaneCompatDigest(lane),
	}
	src := &parkingSource{capacitySource: &capacitySource{admissionSource: &admissionSource{}}, clock: func() time.Time { return now }}
	c := capacityTestClient(t, lane, run)
	r := &CoderRunReconciler{
		Client: c, Sources: NewSourceRegistry(map[string]source.Adapter{"test": src}),
		StatusWriter: fakeStatusWriter{client: c}, Now: func() time.Time { return now },
		BranchHeadResolver: BranchHeadResolverFunc(func(context.Context, string, string) (string, bool, error) {
			return "appeared-sha", true, nil
		}),
	}
	if _, err := r.Reconcile(ctx, admissionRequest(run.Name)); err != nil {
		t.Fatal(err)
	}
	var stored courierv1alpha1.CoderRun
	if err := c.Get(ctx, client.ObjectKeyFromObject(run), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.CapacityPark.RecoveryResult != "stale-authority" || stored.Status.Phase == courierv1alpha1.PhaseClaimed {
		t.Fatalf("appeared branch woke unpublished park: phase=%q park=%#v", stored.Status.Phase, stored.Status.CapacityPark)
	}
}

func TestCapacityParkClaimedResumeDoesNotReparkLiveCoordinator(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	checkpoint := &courierv1alpha1.Checkpoint{Plan: "fix review", CompletedBriefs: []courierv1alpha1.Brief{{ID: "b1", Summary: "done"}}}
	lane := admissionLane("pool-a", 1)
	lane.Spec.CapacityParking = &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60}
	lane.Annotations = map[string]string{courierv1alpha1.SuspendAnnotation: "true"}
	run := admissionRun("fix", "pool-a", courierv1alpha1.PhaseClaimed)
	run.UID = "run-uid"
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Spec.Ref = 42
	run.Spec.WorkItemID = "fix-42"
	run.Status.Branch = "fix-branch"
	run.Status.HeadSHA = "abc123"
	run.Status.Checkpoint = checkpoint.DeepCopy()
	run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "pushed", Branch: "fix-branch", Head: "abc123", RemoteHead: "abc123"}
	run.Status.CapacityPark = &courierv1alpha1.CapacityParkState{
		State:            courierv1alpha1.CapacityParkResuming,
		SourceOwnership:  courierv1alpha1.CapacityParkOwnershipRetained,
		ParkedAt:         metav1.NewTime(now),
		UpdatedAt:        &metav1.Time{Time: now},
		CheckpointValid:  true,
		CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint),
		Branch:           "fix-branch",
		HeadSHA:          "abc123",
		LaneCompatDigest: capacityParkLaneCompatDigest(lane),
	}
	controller := true
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: run.Name + "-coordinator", Namespace: run.Namespace, UID: types.UID("pod-uid"),
			Labels:          map[string]string{executor.LabelRun: executor.RunLabelValue(run.Name)},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "courier.misospace.dev/v1alpha1", Kind: "CoderRun", Name: run.Name, UID: run.UID, Controller: &controller}},
		},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: coordinatorContainerName}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	src := &parkingSource{capacitySource: &capacitySource{admissionSource: &admissionSource{}}, clock: func() time.Time { return now }}
	c := capacityTestClient(t, lane, run, pod)
	launches := 0
	r := &CoderRunReconciler{
		Client: c, Sources: NewSourceRegistry(map[string]source.Adapter{"test": src}),
		StatusWriter: fakeStatusWriter{client: c}, Now: func() time.Time { return now },
		PRHeadResolver: ExistingPRHeadResolverFunc(func(context.Context, *courierv1alpha1.CoderRun) (HeadRef, error) {
			return HeadRef{Repo: "acme/widgets", Branch: "fix-branch", SHA: "abc123"}, nil
		}),
		Launch: func(context.Context, *courierv1alpha1.CoderRun) error { launches++; return nil },
	}
	if _, err := r.Reconcile(ctx, admissionRequest(run.Name)); err != nil {
		t.Fatal(err)
	}
	if launches == 0 {
		t.Fatal("live coordinator was reparked instead of relaunched on a suspended lane")
	}
	var stored courierv1alpha1.CoderRun
	if err := c.Get(ctx, client.ObjectKeyFromObject(run), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseRunning || stored.Status.CapacityPark.State != courierv1alpha1.CapacityParkResumed {
		t.Fatalf("live coordinator reparked: phase=%q park=%#v", stored.Status.Phase, stored.Status.CapacityPark)
	}
}

func TestCapacityParkClaimedResumeDoesNotAbandonLiveCoordinator(t *testing.T) {
	// A launch that succeeded but whose Running patch failed leaves a live
	// coordinator: even an expired park must not abandon the run and release
	// the lane slot under it.
	ctx := context.Background()
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	checkpoint := &courierv1alpha1.Checkpoint{Plan: "fix review", CompletedBriefs: []courierv1alpha1.Brief{{ID: "b1", Summary: "done"}}}
	lane := admissionLane("pool-a", 1)
	lane.Spec.CapacityParking = &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60}
	run := admissionRun("fix", "pool-a", courierv1alpha1.PhaseClaimed)
	run.UID = "run-uid"
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Spec.Ref = 42
	run.Spec.WorkItemID = "fix-42"
	run.Status.Branch = "fix-branch"
	run.Status.HeadSHA = "abc123"
	run.Status.Checkpoint = checkpoint.DeepCopy()
	run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "pushed", Branch: "fix-branch", Head: "abc123", RemoteHead: "abc123"}
	run.Status.CapacityPark = &courierv1alpha1.CapacityParkState{
		State:            courierv1alpha1.CapacityParkResuming,
		SourceOwnership:  courierv1alpha1.CapacityParkOwnershipRetained,
		ParkedAt:         metav1.NewTime(now.Add(-2 * time.Hour)),
		UpdatedAt:        &metav1.Time{Time: now},
		CheckpointValid:  true,
		CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint),
		Branch:           "fix-branch",
		HeadSHA:          "abc123",
		LaneCompatDigest: capacityParkLaneCompatDigest(lane),
	}
	controller := true
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: run.Name + "-coordinator", Namespace: run.Namespace, UID: types.UID("pod-uid"),
			Labels:          map[string]string{executor.LabelRun: executor.RunLabelValue(run.Name)},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "courier.misospace.dev/v1alpha1", Kind: "CoderRun", Name: run.Name, UID: run.UID, Controller: &controller}},
		},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: coordinatorContainerName}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	src := &parkingSource{capacitySource: &capacitySource{admissionSource: &admissionSource{}}, clock: func() time.Time { return now }}
	c := capacityTestClient(t, lane, run, pod)
	launches := 0
	r := &CoderRunReconciler{
		Client: c, Sources: NewSourceRegistry(map[string]source.Adapter{"test": src}),
		StatusWriter: fakeStatusWriter{client: c}, Now: func() time.Time { return now },
		PRHeadResolver: ExistingPRHeadResolverFunc(func(context.Context, *courierv1alpha1.CoderRun) (HeadRef, error) {
			return HeadRef{Repo: "acme/widgets", Branch: "fix-branch", SHA: "abc123"}, nil
		}),
		Launch: func(context.Context, *courierv1alpha1.CoderRun) error { launches++; return nil },
	}
	if _, err := r.Reconcile(ctx, admissionRequest(run.Name)); err != nil {
		t.Fatal(err)
	}
	if launches == 0 {
		t.Fatal("expired park abandoned a run with a live coordinator")
	}
	var stored courierv1alpha1.CoderRun
	if err := c.Get(ctx, client.ObjectKeyFromObject(run), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.CapacityPark.RecoveryResult == "park-expired" {
		t.Fatalf("expired park abandoned live coordinator: %#v", stored.Status.CapacityPark)
	}
}

func TestCapacityParkWakeRejectsMovedResolveIssueBranch(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	checkpoint := &courierv1alpha1.Checkpoint{Plan: "fix review", CompletedBriefs: []courierv1alpha1.Brief{{ID: "b1", Summary: "done"}}}
	lane := admissionLane("pool-a", 1)
	lane.Spec.CapacityParking = &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60}
	run := admissionRun("issue", "pool-a", courierv1alpha1.PhaseBlockedExternal)
	run.Spec.Mode = courierv1alpha1.ModeResolveIssue
	run.Spec.Ref = 1
	run.Spec.WorkItemID = "work-item"
	branchName := branch.ResolveIssueBranch("acme/widgets", 1)
	run.Status.Branch = branchName
	run.Status.HeadSHA = "abc123"
	run.Status.Checkpoint = checkpoint.DeepCopy()
	run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "pushed", Branch: branchName, Head: "abc123", RemoteHead: "abc123"}
	run.Status.CapacityPark = &courierv1alpha1.CapacityParkState{
		State:            courierv1alpha1.CapacityParkParked,
		ParkedAt:         metav1.NewTime(now),
		UpdatedAt:        &metav1.Time{Time: now},
		CheckpointValid:  true,
		CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint),
		Branch:           branchName,
		HeadSHA:          "abc123",
		LaneCompatDigest: capacityParkLaneCompatDigest(lane),
	}
	src := &parkingSource{capacitySource: &capacitySource{admissionSource: &admissionSource{}}, clock: func() time.Time { return now }}
	c := capacityTestClient(t, lane, run)
	r := &CoderRunReconciler{
		Client: c, Sources: NewSourceRegistry(map[string]source.Adapter{"test": src}),
		StatusWriter: fakeStatusWriter{client: c}, Now: func() time.Time { return now },
		BranchHeadResolver: BranchHeadResolverFunc(func(context.Context, string, string) (string, bool, error) {
			return "moved-sha", true, nil
		}),
	}
	if _, err := r.Reconcile(ctx, admissionRequest(run.Name)); err != nil {
		t.Fatal(err)
	}
	var stored courierv1alpha1.CoderRun
	if err := c.Get(ctx, client.ObjectKeyFromObject(run), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.CapacityPark.RecoveryResult != "stale-authority" || stored.Status.Phase == courierv1alpha1.PhaseClaimed {
		t.Fatalf("moved resolve-issue branch woke parked run: phase=%q park=%#v", stored.Status.Phase, stored.Status.CapacityPark)
	}
}

func TestCapacityParkClaimedResumeRejectsMovedLiveHead(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	checkpoint := &courierv1alpha1.Checkpoint{Plan: "fix review", CompletedBriefs: []courierv1alpha1.Brief{{ID: "b1", Summary: "done"}}}
	lane := admissionLane("pool-a", 1)
	lane.Spec.CapacityParking = &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60}
	run := admissionRun("fix", "pool-a", courierv1alpha1.PhaseClaimed)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Spec.Ref = 42
	run.Spec.WorkItemID = "fix-42"
	run.Status.Branch = "fix-branch"
	run.Status.HeadSHA = "abc123"
	run.Status.Checkpoint = checkpoint.DeepCopy()
	run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "pushed", Branch: "fix-branch", Head: "abc123", RemoteHead: "abc123"}
	run.Status.CapacityPark = &courierv1alpha1.CapacityParkState{
		State:            courierv1alpha1.CapacityParkResuming,
		SourceOwnership:  courierv1alpha1.CapacityParkOwnershipRetained,
		ParkedAt:         metav1.NewTime(now),
		UpdatedAt:        &metav1.Time{Time: now},
		CheckpointValid:  true,
		CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint),
		Branch:           "fix-branch",
		HeadSHA:          "abc123",
		LastCommit:       "abc123",
		LaneCompatDigest: capacityParkLaneCompatDigest(lane),
	}
	src := &parkingSource{capacitySource: &capacitySource{admissionSource: &admissionSource{}}, clock: func() time.Time { return now }}
	c := capacityTestClient(t, lane, run)
	launches := 0
	r := &CoderRunReconciler{
		Client: c, Sources: NewSourceRegistry(map[string]source.Adapter{"test": src}),
		StatusWriter: fakeStatusWriter{client: c}, Now: func() time.Time { return now },
		PRHeadResolver: ExistingPRHeadResolverFunc(func(context.Context, *courierv1alpha1.CoderRun) (HeadRef, error) {
			return HeadRef{Repo: "acme/widgets", Branch: "fix-branch", SHA: "moved-sha"}, nil
		}),
		Launch: func(context.Context, *courierv1alpha1.CoderRun) error { launches++; return nil },
	}
	if _, err := r.Reconcile(ctx, admissionRequest(run.Name)); err != nil {
		t.Fatal(err)
	}
	if launches != 0 {
		t.Fatalf("moved live head launched %d writers through claimed resume", launches)
	}
	var stored courierv1alpha1.CoderRun
	if err := c.Get(ctx, client.ObjectKeyFromObject(run), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.CapacityPark.RecoveryResult != "stale-authority" {
		t.Fatalf("moved live head in claimed resume = %#v, want stale-authority", stored.Status.CapacityPark)
	}
}

func TestCapacityParkWaitsForOtherWriterDrain(t *testing.T) {
	ctx := context.Background()
	f := newParkingFixture(t, &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60})
	worker := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      f.run.Name + "-worker",
			Namespace: f.run.Namespace,
			UID:       types.UID("worker-uid"),
			Labels:    map[string]string{executor.LabelRun: executor.RunLabelValue(f.run.Name)},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	f.client = capacityTestClient(t, f.lane, f.run, f.pod, worker)
	entered := f.reconciler(true, nil)
	result, err := entered.Reconcile(ctx, admissionRequest(f.run.Name))
	if err != nil || result.RequeueAfter <= 0 {
		t.Fatalf("drain reconcile = %#v, %v", result, err)
	}
	stored := f.storedRun(t)
	if stored.Status.Phase != courierv1alpha1.PhaseRunning || stored.Status.CapacityPark != nil {
		t.Fatalf("parked before the writer drained: phase %q park %#v", stored.Status.Phase, stored.Status.CapacityPark)
	}
	worker.Status.Phase = corev1.PodSucceeded
	if err := f.client.Status().Update(ctx, worker); err != nil {
		t.Fatal(err)
	}
	if _, err := entered.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
		t.Fatal(err)
	}
	stored = f.storedRun(t)
	if stored.Status.CapacityPark == nil || stored.Status.CapacityPark.State != courierv1alpha1.CapacityParkParked {
		t.Fatalf("park did not start after drain: %#v", stored.Status.CapacityPark)
	}
}

func TestCapacityParkEntryClampsProbeToOwnershipLease(t *testing.T) {
	f := newParkingFixture(t, &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 3600})
	f.source.renewLease = 30 * time.Second
	f.client = capacityTestClient(t, f.lane, f.run, f.pod)
	if _, err := f.reconciler(true, nil).Reconcile(context.Background(), admissionRequest(f.run.Name)); err != nil {
		t.Fatal(err)
	}
	stored := f.storedRun(t)
	park := stored.Status.CapacityPark
	if park == nil || park.OwnershipExpiresAt == nil || park.NextProbeAt == nil {
		t.Fatalf("park = %#v", park)
	}
	if park.NextProbeAt.Time.After(park.OwnershipExpiresAt.Time.Add(-5 * time.Second)) {
		t.Fatalf("next probe %v is past ownership expiry %v", park.NextProbeAt.Time, park.OwnershipExpiresAt.Time)
	}
	if park.NextProbeAt.Time.After(f.now.Add(31 * time.Second)) {
		t.Fatalf("next probe %v was not clamped to the ownership lease", park.NextProbeAt.Time)
	}
}

func TestCapacityParkRejectsCorruptCheckpointInClaimedWindow(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	f := newParkingFixture(t, &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60})
	if _, err := f.reconciler(true, nil).Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
		t.Fatal(err)
	}
	f.now = now.Add(20 * time.Minute)
	launches := 0
	r := f.reconciler(false, func(context.Context, *courierv1alpha1.CoderRun) error { launches++; return nil })
	if _, err := r.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
		t.Fatal(err)
	}
	stored := f.storedRun(t)
	if stored.Status.Phase != courierv1alpha1.PhaseClaimed || stored.Status.CapacityPark.State != courierv1alpha1.CapacityParkResuming {
		t.Fatalf("wake phase/park = %q/%#v", stored.Status.Phase, stored.Status.CapacityPark)
	}
	stored.Status.Checkpoint.Plan = "tampered while claimed"
	if err := f.client.Status().Update(ctx, &stored); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
		t.Fatal(err)
	}
	stored = f.storedRun(t)
	if launches != 0 {
		t.Fatalf("corrupt claimed checkpoint launched %d writers", launches)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseBlockedExternal ||
		stored.Status.CapacityPark.State != courierv1alpha1.CapacityParkSettling ||
		stored.Status.CapacityPark.RecoveryResult != "checkpoint-corrupt" {
		t.Fatalf("corrupt claimed park = phase %q park %#v", stored.Status.Phase, stored.Status.CapacityPark)
	}
}

func TestCapacityParkLeavesTransientAndNonCapacityEndingsOnDistinctPolicies(t *testing.T) {
	ctx := context.Background()
	f := newParkingFixture(t, &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60})
	f.run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "empty"}
	f.pod = parkingPod(f.run, `{"phase":"NeedsHuman","result":"needs-human","exit_code":2,"reason":"transient rate limit","outcome":"blocked_external","result_kind":"blocked_external","category":"provider-unavailable","workspace_safety":{"state":"pushed","branch":"`+f.run.Status.Branch+`","head":"abc123","remoteHead":"abc123"}}`)
	f.client = capacityTestClient(t, f.lane, f.run, f.pod)
	fallback := &capacitySource{admissionSource: &admissionSource{}}
	r := &CoderRunReconciler{
		Client:       f.client,
		Sources:      NewSourceRegistry(map[string]source.Adapter{"test": fallback}),
		StatusWriter: fakeStatusWriter{client: f.client},
		Now:          func() time.Time { return f.now },
	}
	if _, err := r.Reconcile(ctx, admissionRequest(f.run.Name)); err != nil {
		t.Fatal(err)
	}
	stored := f.storedRun(t)
	if stored.Status.CapacityPark != nil {
		t.Fatalf("transient provider-unavailable ending entered capacity park: %#v", stored.Status.CapacityPark)
	}
	if len(fallback.settled) != 1 {
		t.Fatalf("transient availability handoff settlements = %d, want existing fenced recovery", len(fallback.settled))
	}
}

type contributionObjectiveSource struct {
	admissionSource
	goal string
}

func (s *contributionObjectiveSource) WorkIdentity(id string) string { return "work/" + id }
func (s *contributionObjectiveSource) ContributionExecution(run *courierv1alpha1.CoderRun) (executor.ContributionExecution, error) {
	return executor.ContributionExecution{Goal: s.goal, BaseRef: "main"}, nil
}

func TestCapacityResumeBindsContributeObjective(t *testing.T) {
	checkpoint := &courierv1alpha1.Checkpoint{Plan: "contribute", CompletedBriefs: []courierv1alpha1.Brief{{ID: "b1", Summary: "done"}}}
	lane := admissionLane("pool-a", 1)
	lane.Spec.CapacityParking = &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60}
	mkRun := func(objective string) *courierv1alpha1.CoderRun {
		run := admissionRun("contrib", "pool-a", courierv1alpha1.PhasePending)
		run.Spec.Mode = courierv1alpha1.ModeContribute
		run.Spec.Ref = 7
		run.Spec.WorkRepo = "acme/fork"
		run.Spec.WorkItemID = "contrib-1"
		run.Spec.Resume = &courierv1alpha1.CapacityResume{
			PredecessorUID: "pred-uid",
			Checkpoint:     checkpoint, CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint),
			Mode: courierv1alpha1.ModeContribute, Repo: "acme/widgets", Ref: 7, WorkRepo: "acme/fork",
			Source: "test", Branch: "goal-branch",
			WorkIdentity:     "work/contrib-1",
			LaneCompatDigest: capacityParkLaneCompatDigest(lane),
		}
		run.Spec.Resume.GoalDigest = source.CapacityResumeGoalDigest(run.Spec, "goal-branch", objective)
		return run
	}
	for _, tc := range []struct {
		name      string
		recorded  string
		resolved  string
		wantStale bool
	}{
		{"matching objective resumes", "objective A", "objective A", false},
		{"changed objective discards", "objective A", "objective B", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := mkRun(tc.recorded)
			src := &contributionObjectiveSource{goal: tc.resolved}
			r := &CoderRunReconciler{
				Client:  capacityTestClient(t, lane, run),
				Sources: NewSourceRegistry(map[string]source.Adapter{"test": src}),
			}
			reason, _, ok := r.validateCapacityResume(run, src, source.WorkItem{ID: "contrib-1"}, lane, HeadRef{Branch: "goal-branch"})
			if tc.wantStale && (ok || reason != "stale-authority") {
				t.Fatalf("validateCapacityResume = (%q, %v), want stale-authority", reason, ok)
			}
			if !tc.wantStale && !ok {
				t.Fatalf("validateCapacityResume = (%q, %v), want resume", reason, ok)
			}
		})
	}
}

func TestCapacityResumeRetainedParkUsesParkHandlingNotSpecGate(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	checkpoint := &courierv1alpha1.Checkpoint{Plan: "fix review", CompletedBriefs: []courierv1alpha1.Brief{{ID: "b1", Summary: "done"}}}
	lane := admissionLane("pool-a", 1)
	lane.Spec.CapacityParking = &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60}
	run := admissionRun("fix", "pool-a", courierv1alpha1.PhaseClaimed)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Spec.Ref = 42
	run.Spec.WorkItemID = "fix-42"
	run.Spec.Resume = &courierv1alpha1.CapacityResume{
		PredecessorUID: "pred-uid",
		Checkpoint:     checkpoint, CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint),
		Mode: courierv1alpha1.ModeFixPR, Repo: "acme/widgets", Ref: 42, Source: "test",
		Branch: "fix-branch", HeadSHA: "new-head",
		WorkIdentity:     "work/fix-42",
		LaneCompatDigest: capacityParkLaneCompatDigest(lane),
	}
	run.Spec.Resume.GoalDigest = source.CapacityResumeGoalDigest(run.Spec, "fix-branch", "")
	run.Status.Branch = "fix-branch"
	run.Status.HeadSHA = "new-head"
	run.Status.Checkpoint = checkpoint.DeepCopy()
	run.Status.CapacityPark = &courierv1alpha1.CapacityParkState{
		State:            courierv1alpha1.CapacityParkResuming,
		SourceOwnership:  courierv1alpha1.CapacityParkOwnershipRetained,
		ParkedAt:         metav1.NewTime(now.Add(-2 * time.Hour)),
		UpdatedAt:        &metav1.Time{Time: now},
		CheckpointValid:  true,
		CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint),
		Branch:           "fix-branch",
		HeadSHA:          "new-head",
		LaneCompatDigest: capacityParkLaneCompatDigest(lane),
	}
	src := &parkingSource{capacitySource: &capacitySource{admissionSource: &admissionSource{}}, clock: func() time.Time { return now }}
	c := capacityTestClient(t, lane, run)
	launches := 0
	r := &CoderRunReconciler{
		Client: c, Sources: NewSourceRegistry(map[string]source.Adapter{"test": src}),
		StatusWriter: fakeStatusWriter{client: c}, Now: func() time.Time { return now },
		PRHeadResolver: ExistingPRHeadResolverFunc(func(context.Context, *courierv1alpha1.CoderRun) (HeadRef, error) {
			return HeadRef{Repo: "acme/widgets", Branch: "fix-branch", SHA: "new-head"}, nil
		}),
		Launch: func(context.Context, *courierv1alpha1.CoderRun) error { launches++; return nil },
	}
	if _, err := r.Reconcile(ctx, admissionRequest(run.Name)); err != nil {
		t.Fatal(err)
	}
	if launches != 0 {
		t.Fatalf("expired retained park launched %d writers through the spec.resume gate", launches)
	}
	var stored courierv1alpha1.CoderRun
	if err := c.Get(ctx, client.ObjectKeyFromObject(run), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.CapacityPark.RecoveryResult != "park-expired" {
		t.Fatalf("expired retained park = %#v, want park-expired abandonment", stored.Status.CapacityPark)
	}
}

func TestCapacityResumeRequiresFreshClaimAndMatchingAuthority(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	branchName := branch.ResolveIssueBranch("acme/widgets", 1)
	checkpoint := &courierv1alpha1.Checkpoint{
		Plan:            "resume plan",
		CompletedBriefs: []courierv1alpha1.Brief{{ID: "b1", Summary: "done"}},
	}
	resume := func() *courierv1alpha1.CapacityResume {
		return &courierv1alpha1.CapacityResume{
			PredecessorUID:   "predecessor-uid",
			Checkpoint:       checkpoint.DeepCopy(),
			CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint),
			GoalDigest:       source.CapacityResumeGoalDigest(courierv1alpha1.CoderRunSpec{Mode: courierv1alpha1.ModeResolveIssue, Repo: "acme/widgets", Ref: 1}, branchName, ""),
			Mode:             courierv1alpha1.ModeResolveIssue,
			Repo:             "acme/widgets",
			Ref:              1,
			Source:           "test",
			Branch:           branchName,
			LastCommit:       "abc123",
		}
	}
	t.Run("fresh claim resumes matching checkpoint", func(t *testing.T) {
		lane := admissionLane("pool-a", 1)
		lane.Spec.CapacityParking = &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60}
		run := admissionRun("successor", "pool-a", courierv1alpha1.PhasePending)
		run.Spec.WorkItemID = "fresh-work"
		run.Spec.Resume = resume()
		run.Spec.AssignmentKind = "ci-failure"
		run.Spec.AssignmentReasons = []string{"checks failed"}
		run.Spec.Resume.GoalDigest = source.CapacityResumeGoalDigest(run.Spec, branchName, "")
		run.Spec.Resume.WorkIdentity = "work/fresh-work"
		run.Spec.Resume.LaneCompatDigest = capacityParkLaneCompatDigest(lane)
		src := &parkingSource{capacitySource: &capacitySource{admissionSource: &admissionSource{}}, clock: func() time.Time { return now }}
		c := capacityTestClient(t, lane, run)
		launches := 0
		r := &CoderRunReconciler{Client: c, Sources: NewSourceRegistry(map[string]source.Adapter{"test": src}), StatusWriter: fakeStatusWriter{client: c}, Now: func() time.Time { return now },
			Launch: func(_ context.Context, launched *courierv1alpha1.CoderRun) error {
				launches++
				if launched.Status.CapacityPark == nil || launched.Status.CapacityPark.State != courierv1alpha1.CapacityParkResuming {
					t.Fatalf("launch park state = %#v", launched.Status.CapacityPark)
				}
				return nil
			}}
		if _, err := r.Reconcile(ctx, admissionRequest(run.Name)); err != nil {
			t.Fatal(err)
		}
		var stored courierv1alpha1.CoderRun
		if err := c.Get(ctx, client.ObjectKeyFromObject(run), &stored); err != nil {
			t.Fatal(err)
		}
		if len(src.claimed) != 1 || launches != 1 || stored.Status.Phase != courierv1alpha1.PhaseRunning {
			t.Fatalf("claims=%d launches=%d phase=%q", len(src.claimed), launches, stored.Status.Phase)
		}
		if stored.Status.CapacityPark == nil || stored.Status.CapacityPark.State != courierv1alpha1.CapacityParkResumed ||
			stored.Status.CapacityPark.RecoveryResult != "resumed" || !stored.Status.CapacityPark.CheckpointValid {
			t.Fatalf("successor park = %#v", stored.Status.CapacityPark)
		}
	})
	t.Run("mismatch discards resume authority", func(t *testing.T) {
		lane := admissionLane("pool-a", 1)
		lane.Spec.CapacityParking = &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60}
		run := admissionRun("mismatch", "pool-a", courierv1alpha1.PhasePending)
		run.Spec.WorkItemID = "issue-1"
		run.Spec.Resume = resume()
		run.Spec.Resume.WorkIdentity = "work/issue-1"
		run.Spec.Resume.LaneCompatDigest = capacityParkLaneCompatDigest(lane)
		run.Spec.AssignmentKind = "ci-failure"
		run.Spec.AssignmentReasons = []string{"changed objective"}
		run.Spec.Resume.GoalDigest = source.CapacityResumeGoalDigest(courierv1alpha1.CoderRunSpec{Mode: courierv1alpha1.ModeResolveIssue, Repo: "acme/widgets", Ref: 1}, branchName, "")
		src := &parkingSource{capacitySource: &capacitySource{admissionSource: &admissionSource{}}, clock: func() time.Time { return now }}
		c := capacityTestClient(t, lane, run)
		launches := 0
		r := &CoderRunReconciler{Client: c, Sources: NewSourceRegistry(map[string]source.Adapter{"test": src}), StatusWriter: fakeStatusWriter{client: c}, Now: func() time.Time { return now },
			Launch: func(context.Context, *courierv1alpha1.CoderRun) error { launches++; return nil }}
		if _, err := r.Reconcile(ctx, admissionRequest(run.Name)); err != nil {
			t.Fatal(err)
		}
		var stored courierv1alpha1.CoderRun
		if err := c.Get(ctx, client.ObjectKeyFromObject(run), &stored); err != nil {
			t.Fatal(err)
		}
		if launches != 1 || stored.Status.Phase != courierv1alpha1.PhaseRunning {
			t.Fatalf("fresh run did not continue: launches=%d phase=%q", launches, stored.Status.Phase)
		}
		if stored.Status.CapacityPark == nil || stored.Status.CapacityPark.State != courierv1alpha1.CapacityParkDiscarded ||
			stored.Status.CapacityPark.RecoveryResult != "stale-authority" || stored.Status.CapacityPark.ResumeEligible {
			t.Fatalf("discarded park = %#v", stored.Status.CapacityPark)
		}
	})
}

func TestCapacityResumeAcceptsFixPRHeadAtLastPublishedCommit(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	checkpoint := &courierv1alpha1.Checkpoint{Plan: "fix review", CompletedBriefs: []courierv1alpha1.Brief{{ID: "b1", Summary: "done"}}}
	lane := admissionLane("pool-a", 1)
	lane.Spec.CapacityParking = &courierv1alpha1.CapacityParkingPolicy{MaxParkSeconds: 3600, MaxWakeAttempts: 3, ProbeIntervalSeconds: 60}
	for _, tc := range []struct {
		name     string
		head     string
		wantDisc bool
	}{
		{"fresh head matches confirmed last commit", "new-head", false},
		{"fresh head reset to original head despite last commit", "old-head", true},
		{"fresh head moved past resume authority", "unrelated-head", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := admissionRun("fix", "pool-a", courierv1alpha1.PhasePending)
			run.Spec.Mode = courierv1alpha1.ModeFixPR
			run.Spec.Ref = 42
			run.Spec.WorkItemID = "fix-42"
			run.Spec.Resume = &courierv1alpha1.CapacityResume{
				PredecessorUID: "pred-uid",
				Checkpoint:     checkpoint, CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint),
				Mode: courierv1alpha1.ModeFixPR, Repo: "acme/widgets", Ref: 42, Source: "test",
				Branch: "fix-branch", HeadSHA: "old-head", LastCommit: "new-head",
				WorkIdentity:     "work/fix-42",
				LaneCompatDigest: capacityParkLaneCompatDigest(lane),
			}
			run.Spec.Resume.GoalDigest = source.CapacityResumeGoalDigest(run.Spec, "fix-branch", "")
			src := &parkingSource{capacitySource: &capacitySource{admissionSource: &admissionSource{}}, clock: func() time.Time { return now }}
			c := capacityTestClient(t, lane, run)
			launches := 0
			r := &CoderRunReconciler{
				Client: c, Sources: NewSourceRegistry(map[string]source.Adapter{"test": src}),
				StatusWriter: fakeStatusWriter{client: c}, Now: func() time.Time { return now },
				PRHeadResolver: ExistingPRHeadResolverFunc(func(context.Context, *courierv1alpha1.CoderRun) (HeadRef, error) {
					return HeadRef{Repo: "acme/widgets", Branch: "fix-branch", SHA: tc.head}, nil
				}),
				Launch: func(context.Context, *courierv1alpha1.CoderRun) error { launches++; return nil },
			}
			if _, err := r.Reconcile(ctx, admissionRequest(run.Name)); err != nil {
				t.Fatal(err)
			}
			var stored courierv1alpha1.CoderRun
			if err := c.Get(ctx, client.ObjectKeyFromObject(run), &stored); err != nil {
				t.Fatal(err)
			}
			if launches != 1 || stored.Status.Phase != courierv1alpha1.PhaseRunning {
				t.Fatalf("launches=%d phase=%q", launches, stored.Status.Phase)
			}
			discarded := stored.Status.CapacityPark != nil && stored.Status.CapacityPark.State == courierv1alpha1.CapacityParkDiscarded
			if discarded != tc.wantDisc {
				t.Fatalf("discarded=%v want %v park=%#v", discarded, tc.wantDisc, stored.Status.CapacityPark)
			}
		})
	}
}

func getPod(ctx context.Context, c client.Client, pod *corev1.Pod) (*corev1.Pod, error) {
	var stored corev1.Pod
	if err := c.Get(ctx, client.ObjectKeyFromObject(pod), &stored); err != nil {
		return nil, err
	}
	return &stored, nil
}

func findCondition(conditions []metav1.Condition, conditionType string) *metav1.Condition {
	for i := range conditions {
		if conditions[i].Type == conditionType {
			return &conditions[i]
		}
	}
	return nil
}
