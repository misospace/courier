package controller

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/source"
	"github.com/misospace/courier/internal/status"
)

var capacityLossClock = time.Date(2026, 10, 13, 0, 0, 0, 0, time.UTC)

// capacityLossRun builds the #1175 fixture: a BlockedExternal capacity-
// exhaustion run whose lifecycle report has positively settled, so the
// terminal reconcile reaches both the workspace-loss observation and the
// fenced settlement gate.
func capacityLossRun(name string) *courierv1alpha1.CoderRun {
	run := admissionRun(name, "pool-a", courierv1alpha1.PhaseBlockedExternal)
	run.UID = "run-uid"
	run.Spec.Source, run.Spec.WorkItemID = "fake", "work"
	run.Status.Branch = "branch"
	run.Status.TerminalDiagnostic = &courierv1alpha1.TerminalDiagnostic{Category: courierv1alpha1.TerminalDiagnosticCategoryCapacityExhaustion}
	run.Status.Conditions = append(run.Status.Conditions, metav1.Condition{Type: lifecycleReportedCondition, Status: metav1.ConditionTrue, Reason: "Published"})
	return run
}

func capacityLossReconciler(c client.Client, s *capacitySource, now func() time.Time) *CoderRunReconciler {
	return &CoderRunReconciler{Client: c, Sources: NewSourceRegistry(map[string]source.Adapter{"fake": s}), StatusWriter: status.KubePatchWriter{Client: c}, Now: now}
}

func storedCapacityLossRun(t *testing.T, c client.Client, run *courierv1alpha1.CoderRun) courierv1alpha1.CoderRun {
	t.Helper()
	var stored courierv1alpha1.CoderRun
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(run), &stored); err != nil {
		t.Fatal(err)
	}
	return stored
}

// TestCapacityWorkspaceLossRecordedWhenEveryPodGone pins the #1175 receipt:
// with no pod left to hold the pod-scoped workspace and evidence that does
// not prove the work safe, the run carries the loss record with the last
// verified remote head, while settlement stays gated exactly as before.
func TestCapacityWorkspaceLossRecordedWhenEveryPodGone(t *testing.T) {
	run := capacityLossRun("exhausted")
	run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "dirty", Branch: "branch", Head: "h", RemoteHead: "r"}
	c := capacityTestClient(t, admissionLane("pool-a", 1), run)
	s := &capacitySource{admissionSource: &admissionSource{}}
	r := capacityLossReconciler(c, s, func() time.Time { return capacityLossClock })
	if _, err := r.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	stored := storedCapacityLossRun(t, c, run)
	loss := stored.Status.WorkspaceLoss
	if loss == nil {
		t.Fatal("workspace loss was not recorded")
	}
	if !loss.ObservedAt.Time.Equal(capacityLossClock) {
		t.Errorf("observedAt = %v, want %v", loss.ObservedAt.Time, capacityLossClock)
	}
	if loss.LastVerifiedRemoteHead != "r" {
		t.Errorf("lastVerifiedRemoteHead = %q, want %q", loss.LastVerifiedRemoteHead, "r")
	}
	cond := apimeta.FindStatusCondition(stored.Status.Conditions, courierv1alpha1.ConditionCapacityRecovery)
	if cond == nil || cond.Reason != capacityRecoveryUnsafeWork {
		t.Fatalf("condition = %#v, want reason %s", cond, capacityRecoveryUnsafeWork)
	}
	if s.prepareCalls != 0 || len(s.settled) != 0 {
		t.Fatalf("settlement was attempted despite unsafe work: prepare=%d settled=%#v", s.prepareCalls, s.settled)
	}
}

// TestCapacityWorkspaceLossNotRecordedWhileRunPodRemains pins that a pod
// object still existing — even a terminated coordinator object — keeps the
// workspace handle potentially reachable, so no loss is recorded.
func TestCapacityWorkspaceLossNotRecordedWhileRunPodRemains(t *testing.T) {
	run := capacityLossRun("exhausted")
	run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "dirty", Branch: "branch", Head: "h", RemoteHead: "r"}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "coordinator-gone", Namespace: run.Namespace, Labels: map[string]string{executor.LabelRun: executor.RunLabelValue(run.Name), executor.LabelComponent: "coordinator"}},
		Status:     corev1.PodStatus{Phase: corev1.PodFailed},
	}
	c := capacityTestClient(t, admissionLane("pool-a", 1), run, pod)
	s := &capacitySource{admissionSource: &admissionSource{}}
	r := capacityLossReconciler(c, s, func() time.Time { return capacityLossClock })
	if _, err := r.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	stored := storedCapacityLossRun(t, c, run)
	if stored.Status.WorkspaceLoss != nil {
		t.Fatalf("loss recorded while a run pod object remains: %#v", stored.Status.WorkspaceLoss)
	}
}

// TestCapacityWorkspaceLossNotRecordedWhileLivePodRemains pins the same
// guard for a live pod: the workspace handle may survive with it.
func TestCapacityWorkspaceLossNotRecordedWhileLivePodRemains(t *testing.T) {
	run := capacityLossRun("exhausted")
	run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "dirty", Branch: "branch", Head: "h", RemoteHead: "r"}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "writer", Namespace: run.Namespace, Labels: map[string]string{executor.LabelRun: executor.RunLabelValue(run.Name)}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	c := capacityTestClient(t, admissionLane("pool-a", 1), run, pod)
	s := &capacitySource{admissionSource: &admissionSource{}}
	r := capacityLossReconciler(c, s, func() time.Time { return capacityLossClock })
	if _, err := r.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	stored := storedCapacityLossRun(t, c, run)
	if stored.Status.WorkspaceLoss != nil {
		t.Fatalf("loss recorded while a live pod remains: %#v", stored.Status.WorkspaceLoss)
	}
}

// TestCapacityWorkspaceLossGitGuardPodAloneDoesNotHold pins that the
// git-guard sidecar — which never held the writer workspace — does not keep
// the workspace reachable on its own.
func TestCapacityWorkspaceLossGitGuardPodAloneDoesNotHold(t *testing.T) {
	run := capacityLossRun("exhausted")
	run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "dirty", Branch: "branch", Head: "h", RemoteHead: "r"}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "git-guard", Namespace: run.Namespace, Labels: map[string]string{executor.LabelRun: executor.RunLabelValue(run.Name), executor.LabelComponent: executor.GitGuardComponentName}},
	}
	c := capacityTestClient(t, admissionLane("pool-a", 1), run, pod)
	s := &capacitySource{admissionSource: &admissionSource{}}
	r := capacityLossReconciler(c, s, func() time.Time { return capacityLossClock })
	if _, err := r.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	stored := storedCapacityLossRun(t, c, run)
	loss := stored.Status.WorkspaceLoss
	if loss == nil {
		t.Fatal("git-guard pod alone must not hold the workspace: loss was not recorded")
	}
	if loss.LastVerifiedRemoteHead != "r" {
		t.Errorf("lastVerifiedRemoteHead = %q, want %q", loss.LastVerifiedRemoteHead, "r")
	}
}

// TestCapacityWorkspaceLossNeverRecordsProvenSafeWork pins that proven-safe
// work keeps settling automatically and is never recorded as lost.
func TestCapacityWorkspaceLossNeverRecordsProvenSafeWork(t *testing.T) {
	run := capacityLossRun("exhausted")
	run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "pushed", Branch: "branch", Head: "h", RemoteHead: "h"}
	c := capacityTestClient(t, admissionLane("pool-a", 1), run)
	s := &capacitySource{admissionSource: &admissionSource{}}
	r := capacityLossReconciler(c, s, func() time.Time { return capacityLossClock })
	if _, err := r.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	stored := storedCapacityLossRun(t, c, run)
	if stored.Status.WorkspaceLoss != nil {
		t.Fatalf("proven-safe work recorded as lost: %#v", stored.Status.WorkspaceLoss)
	}
	cond := apimeta.FindStatusCondition(stored.Status.Conditions, courierv1alpha1.ConditionCapacityRecovery)
	if cond == nil || cond.Reason != capacityRecoverySettled || cond.Status != metav1.ConditionTrue {
		t.Fatalf("condition = %#v, want True Settled", cond)
	}
}

// TestCapacityWorkspaceLossNilEvidenceFallsBackToRunHead pins the guidance
// the record carries when no remote tip was ever verified: the run's resolved
// PR head, and nothing at all when the run resolved none.
func TestCapacityWorkspaceLossNilEvidenceFallsBackToRunHead(t *testing.T) {
	for _, tc := range []struct {
		name    string
		headSHA string
		want    string
	}{
		{name: "resolved-pr-head", headSHA: "pr-head-sha", want: "pr-head-sha"},
		{name: "no-head-at-all", headSHA: "", want: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := capacityLossRun("exhausted")
			run.Status.HeadSHA = tc.headSHA
			c := capacityTestClient(t, admissionLane("pool-a", 1), run)
			s := &capacitySource{admissionSource: &admissionSource{}}
			r := capacityLossReconciler(c, s, func() time.Time { return capacityLossClock })
			if _, err := r.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			stored := storedCapacityLossRun(t, c, run)
			loss := stored.Status.WorkspaceLoss
			if loss == nil {
				t.Fatal("workspace loss was not recorded")
			}
			if loss.LastVerifiedRemoteHead != tc.want {
				t.Errorf("lastVerifiedRemoteHead = %q, want %q", loss.LastVerifiedRemoteHead, tc.want)
			}
		})
	}
}

// TestCapacityWorkspaceLossFirstObservationIsFinal pins the idempotency: a
// later reconcile — even with a moved clock — never re-stamps or replaces
// the record.
func TestCapacityWorkspaceLossFirstObservationIsFinal(t *testing.T) {
	run := capacityLossRun("exhausted")
	run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "dirty", Branch: "branch", Head: "h", RemoteHead: "r"}
	c := capacityTestClient(t, admissionLane("pool-a", 1), run)
	s := &capacitySource{admissionSource: &admissionSource{}}
	now := capacityLossClock
	r := capacityLossReconciler(c, s, func() time.Time { return now })
	if _, err := r.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	first := storedCapacityLossRun(t, c, run).Status.WorkspaceLoss
	if first == nil {
		t.Fatal("workspace loss was not recorded")
	}
	now = now.Add(time.Hour)
	if _, err := r.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("second Reconcile() error = %v", err)
	}
	second := storedCapacityLossRun(t, c, run).Status.WorkspaceLoss
	if second == nil {
		t.Fatal("workspace loss disappeared")
	}
	if !second.ObservedAt.Time.Equal(first.ObservedAt.Time) {
		t.Errorf("observedAt moved from %v to %v: the first observation must be final", first.ObservedAt.Time, second.ObservedAt.Time)
	}
	if second.LastVerifiedRemoteHead != first.LastVerifiedRemoteHead {
		t.Errorf("lastVerifiedRemoteHead moved from %q to %q", first.LastVerifiedRemoteHead, second.LastVerifiedRemoteHead)
	}
}

// TestCapacityWorkspaceLossRecordNeverGatesSettlement pins that a record
// stamped by an earlier observation never gates a later settlement: when the
// evidence turns proven-safe, the attempt still settles and the record stays
// exactly as first observed.
func TestCapacityWorkspaceLossRecordNeverGatesSettlement(t *testing.T) {
	run := capacityLossRun("exhausted")
	run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "pushed", Branch: "branch", Head: "h", RemoteHead: "h"}
	run.Status.WorkspaceLoss = &courierv1alpha1.WorkspaceLossRecord{
		ObservedAt:             metav1.NewTime(capacityLossClock.Add(-time.Hour)),
		LastVerifiedRemoteHead: "earlier-head",
	}
	c := capacityTestClient(t, admissionLane("pool-a", 1), run)
	s := &capacitySource{admissionSource: &admissionSource{}}
	r := capacityLossReconciler(c, s, func() time.Time { return capacityLossClock })
	if _, err := r.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	stored := storedCapacityLossRun(t, c, run)
	cond := apimeta.FindStatusCondition(stored.Status.Conditions, courierv1alpha1.ConditionCapacityRecovery)
	if cond == nil || cond.Reason != capacityRecoverySettled || cond.Status != metav1.ConditionTrue {
		t.Fatalf("condition = %#v, want True Settled despite the loss record", cond)
	}
	loss := stored.Status.WorkspaceLoss
	if loss == nil || !loss.ObservedAt.Time.Equal(capacityLossClock.Add(-time.Hour)) || loss.LastVerifiedRemoteHead != "earlier-head" {
		t.Fatalf("loss record was re-stamped or replaced: %#v", loss)
	}
}

// TestCapacityWorkspaceLossScopeGuardOutsideCapacity pins that the record is
// written only for capacity-exhaustion runs: a plain terminal run with no
// pods never carries one, however dirty its evidence reads.
func TestCapacityWorkspaceLossScopeGuardOutsideCapacity(t *testing.T) {
	for _, tc := range []struct {
		name  string
		phase courierv1alpha1.Phase
	}{
		{name: "failed-without-capacity-diagnostic", phase: courierv1alpha1.PhaseFailed},
		{name: "blocked-external-without-diagnostic", phase: courierv1alpha1.PhaseBlockedExternal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := admissionRun("plain", "pool-a", tc.phase)
			run.Status.WorkspaceSafety = &courierv1alpha1.WorkspaceSafetyEvidence{State: "dirty"}
			c := capacityTestClient(t, admissionLane("pool-a", 1), run)
			r := admissionReconciler(c)
			if _, err := r.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			stored := storedCapacityLossRun(t, c, run)
			if stored.Status.WorkspaceLoss != nil {
				t.Fatalf("non-capacity run recorded a loss: %#v", stored.Status.WorkspaceLoss)
			}
		})
	}
}
