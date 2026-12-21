package controller

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/source"
)

// An escalated ending (#930) is a lane transfer: the coordinator hit a design
// question it could not settle, declared the escalated outcome with a bounded
// brief, and the operator records that ending durably and reports it to the
// source as its own lifecycle result. These tests pin the recognition, the
// durable record, the classification, and the source report — and the fact
// that a lane which grants no escalation keeps the ordinary needs-decision
// ending untouched.

func TestEscalatedEndingRecordsEscalationAndReportsEscalation(t *testing.T) {
	record := &courierv1alpha1.Escalation{
		Target: "design-review-lane",
		Brief: courierv1alpha1.EscalationBrief{
			DecisionNeeded:         "Which persistence backend should the service use?",
			AlternativesConsidered: []string{"Postgres", "DynamoDB"},
			Evidence:               "the repository documents both, with no winner",
			WorkCompleted:          "the read path is implemented and tested",
		},
	}
	run, reconciler, src := escalationFixture(t, record, courierv1alpha1.NativeResultKind(""))
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(context.Background(), admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phase = %q, want NeedsHuman", stored.Status.Phase)
	}
	escalation := stored.Status.Escalation
	if escalation == nil {
		t.Fatal("status.escalation = nil, want the durable escalation record")
	}
	if escalation.Target != record.Target {
		t.Fatalf("escalation target = %q, want %q", escalation.Target, record.Target)
	}
	if escalation.Brief.DecisionNeeded != record.Brief.DecisionNeeded {
		t.Fatalf("escalation decision = %q, want %q", escalation.Brief.DecisionNeeded, record.Brief.DecisionNeeded)
	}
	if len(escalation.Brief.AlternativesConsidered) != 2 || escalation.Brief.AlternativesConsidered[0] != "Postgres" {
		t.Fatalf("escalation alternatives = %#v, want the coordinator's alternatives", escalation.Brief.AlternativesConsidered)
	}
	if escalation.Brief.Evidence != record.Brief.Evidence || escalation.Brief.WorkCompleted != record.Brief.WorkCompleted {
		t.Fatalf("escalation brief = %#v, want the coordinator's brief", escalation.Brief)
	}
	// The operator stamps the incarnation fence and its own clock: the
	// coordinator never claims them.
	if escalation.CoordinatorPodUID != escalationPodUID {
		t.Fatalf("escalation coordinatorPodUID = %q, want %q", escalation.CoordinatorPodUID, escalationPodUID)
	}
	if escalation.At.IsZero() {
		t.Fatal("escalation at = zero, want the operator's clock")
	}
	diagnostic := stored.Status.TerminalDiagnostic
	if diagnostic == nil {
		t.Fatal("terminal diagnostic = nil, want the escalated diagnostic")
	}
	if diagnostic.Category != courierv1alpha1.TerminalDiagnosticCategoryEscalated {
		t.Fatalf("diagnostic category = %q, want %q", diagnostic.Category, courierv1alpha1.TerminalDiagnosticCategoryEscalated)
	}
	if diagnostic.Outcome != "escalated" {
		t.Fatalf("diagnostic outcome = %q, want escalated", diagnostic.Outcome)
	}
	if len(src.reports) != 1 {
		t.Fatalf("reports = %#v, want exactly one lifecycle report", src.reports)
	}
	report := src.reports[0]
	if report.Result != source.ResultEscalated {
		t.Fatalf("report result = %q, want %q", report.Result, source.ResultEscalated)
	}
	if report.State != source.StateInProgress {
		t.Fatalf("report state = %q, want %q: the work was transferred, not parked for a human", report.State, source.StateInProgress)
	}
	if report.Escalation == nil {
		t.Fatal("report escalation = nil, want the escalation brief")
	}
	if report.Escalation.Target != record.Target || report.Escalation.DecisionNeeded != record.Brief.DecisionNeeded {
		t.Fatalf("report escalation = %#v, want the durable record's target and decision", report.Escalation)
	}
	if report.Error != record.Brief.DecisionNeeded {
		t.Fatalf("report error = %q, want the decision text", report.Error)
	}
	var sawInProgress bool
	for _, state := range src.transitions {
		if state == source.StateNeedsHuman {
			t.Fatal("the escalated run parked the source item for a human")
		}
		if state == source.StateInProgress {
			sawInProgress = true
		}
	}
	if !sawInProgress {
		t.Fatalf("transitions = %#v, want the in-progress route", src.transitions)
	}
}

// TestEscalatedNativeResultKindIsRecognized pins the native channel: the
// trusted "escalated" result kind is a classification, it parks the run like
// a decision without being one, and it classifies as the escalated category.
func TestEscalatedNativeResultKindIsRecognized(t *testing.T) {
	if got := nativeResultKindOf(terminationMessage{ResultKind: string(courierv1alpha1.NativeResultEscalated)}); got != courierv1alpha1.NativeResultEscalated {
		t.Fatalf("nativeResultKindOf = %q, want %q", got, courierv1alpha1.NativeResultEscalated)
	}
	if got := phaseForNativeResult(courierv1alpha1.ModeResolveIssue, courierv1alpha1.NativeResultEscalated); got != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phaseForNativeResult = %q, want %q", got, courierv1alpha1.PhaseNeedsHuman)
	}
	if got := categoryForNativeResultKind(courierv1alpha1.NativeResultEscalated); got != courierv1alpha1.TerminalDiagnosticCategoryEscalated {
		t.Fatalf("categoryForNativeResultKind = %q, want %q", got, courierv1alpha1.TerminalDiagnosticCategoryEscalated)
	}
	if !knownTerminalDiagnosticCategory(courierv1alpha1.TerminalDiagnosticCategoryEscalated) {
		t.Fatal("the escalated category is not a known terminal diagnostic category")
	}
	if got := classifyTerminalDiagnostic("", nil, "escalated", false, courierv1alpha1.NativeResultKind("")); got != courierv1alpha1.TerminalDiagnosticCategoryEscalated {
		t.Fatalf("classifyTerminalDiagnostic = %q, want %q", got, courierv1alpha1.TerminalDiagnosticCategoryEscalated)
	}
}

// TestEscalatedNativeEndingParksAsNeedsHuman drives the native channel
// through the reconcile: the run parks, the category is the escalated one,
// and the durable record and the source report follow the native handoff.
func TestEscalatedNativeEndingParksAsNeedsHuman(t *testing.T) {
	record := &courierv1alpha1.Escalation{
		Target: "design-review-lane",
		Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "Which queue should the worker consume?"},
	}
	run, reconciler, src := escalationFixture(t, record, courierv1alpha1.NativeResultEscalated)
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(context.Background(), admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phase = %q, want NeedsHuman", stored.Status.Phase)
	}
	if stored.Status.Escalation == nil {
		t.Fatal("status.escalation = nil, want the durable escalation record")
	}
	if stored.Status.TerminalDiagnostic == nil || stored.Status.TerminalDiagnostic.Category != courierv1alpha1.TerminalDiagnosticCategoryEscalated {
		t.Fatalf("terminal diagnostic = %#v, want the escalated category", stored.Status.TerminalDiagnostic)
	}
	if len(src.reports) != 1 || src.reports[0].Result != source.ResultEscalated {
		t.Fatalf("reports = %#v, want one escalated report", src.reports)
	}
}

// TestEscalationRecordSurvivesALostHandoff pins the durable promise of the
// fenced pre-exit write (#930 review): the control persists the redacted
// record before exit, so a handoff that never lands — or lands without the
// record — cannot lose it. The operator believes the fenced status record and
// still reports the lane transfer.
func TestEscalationRecordSurvivesALostHandoff(t *testing.T) {
	record := &courierv1alpha1.Escalation{
		Target: "design-review-lane",
		Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
	}
	fenced := record.DeepCopy()
	fenced.CoordinatorPodUID = escalationPodUID
	fenced.At = metav1.NewTime(time.Date(2026, 10, 26, 11, 59, 0, 0, time.UTC))
	// The handoff carries the escalated kind but no record: the shape a lost
	// or truncated handoff takes when the fenced write already landed.
	run, reconciler, src := escalationFixtureWith(t, nil, courierv1alpha1.NativeResultEscalated, fenced)
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(context.Background(), admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phase = %q, want NeedsHuman", stored.Status.Phase)
	}
	if stored.Status.Escalation == nil || stored.Status.Escalation.Target != record.Target {
		t.Fatalf("status.escalation = %#v, want the fenced record's content kept, re-stamped by the operator", stored.Status.Escalation)
	}
	if len(src.reports) != 1 || src.reports[0].Result != source.ResultEscalated {
		t.Fatalf("reports = %#v, want the escalated report the record carries", src.reports)
	}
	if src.reports[0].Escalation == nil || src.reports[0].Escalation.DecisionNeeded != record.Brief.DecisionNeeded {
		t.Fatalf("report escalation = %#v, want the fenced record's brief", src.reports[0].Escalation)
	}
}

// divergentRunReader stands in for an API server that holds the fenced
// pre-exit write while the controller's cached run has not caught up with
// it: every read goes to the embedded client except the run it serves from
// a fixed live copy.
type divergentRunReader struct {
	client.Client
	live *courierv1alpha1.CoderRun
}

func (d divergentRunReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	target, ok := obj.(*courierv1alpha1.CoderRun)
	if !ok || key.Namespace != d.live.Namespace || key.Name != d.live.Name {
		return d.Client.Get(ctx, key, obj, opts...)
	}
	*target = *d.live.DeepCopy()
	return nil
}

// TestCacheLaggingRunStillSettlesTheFencedEscalation pins the cache-lag
// refresh (#930 review): the broker's fenced pre-exit write reaches the API
// server before the pod's termination is observed, but the two watch streams
// deliver out of order, so the controller's cached run can predate the write.
// With the handoff lost and the cache stale, the ending must still settle on
// the fenced result and record the API server holds — never as an ordinary
// human block published from a stale read.
func TestCacheLaggingRunStillSettlesTheFencedEscalation(t *testing.T) {
	record := &courierv1alpha1.Escalation{
		Target: "design-review-lane",
		Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
	}
	fenced := record.DeepCopy()
	fenced.CoordinatorPodUID = escalationPodUID
	fenced.At = metav1.NewTime(time.Date(2026, 10, 26, 11, 59, 0, 0, time.UTC))

	// The cached run (the tracker) is stale: it has not caught up with the
	// fenced pre-exit write. The handoff is lost as well — the terminated
	// coordinator left no message, so the pod carries no kind and no record.
	run, reconciler, src := escalationFixtureWith(t, nil, courierv1alpha1.NativeResultKind(""), nil)
	ctx := context.Background()
	var pods corev1.PodList
	if err := reconciler.Client.List(ctx, &pods, client.InNamespace(run.Namespace)); err != nil {
		t.Fatal(err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.UID != escalationPodUID {
			continue
		}
		for j := range pod.Status.ContainerStatuses {
			if pod.Status.ContainerStatuses[j].State.Terminated != nil {
				pod.Status.ContainerStatuses[j].State.Terminated.Message = ""
			}
		}
		if err := reconciler.Client.Update(ctx, pod); err != nil {
			t.Fatal(err)
		}
	}

	// The API server holds the fenced write the cache has not delivered.
	live := run.DeepCopy()
	live.Status.NativeResult = &courierv1alpha1.NativeResult{
		Kind:              courierv1alpha1.NativeResultEscalated,
		CoordinatorPodUID: escalationPodUID,
		At:                metav1.NewTime(time.Date(2026, 10, 26, 11, 59, 0, 0, time.UTC)),
	}
	live.Status.Escalation = fenced
	reconciler.APIReader = divergentRunReader{Client: reconciler.Client, live: live}

	if _, err := reconciler.Reconcile(ctx, admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(ctx, admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phase = %q, want NeedsHuman", stored.Status.Phase)
	}
	// The stale tracker never receives the record, and must not: the
	// field-diff status patch writes only what changed, and the record is
	// unchanged between the transition's before-copy and the run — it
	// already lives on the API server the divergent reader serves, exactly
	// as the broker's fenced write left it. What the ending must settle is
	// the phase and the published lane transfer.
	if len(src.reports) != 1 || src.reports[0].Result != source.ResultEscalated {
		t.Fatalf("reports = %#v, want the escalated report the fenced record carries", src.reports)
	}
	if src.reports[0].Escalation == nil || src.reports[0].Escalation.DecisionNeeded != record.Brief.DecisionNeeded {
		t.Fatalf("report escalation = %#v, want the fenced record's brief", src.reports[0].Escalation)
	}
}

// TestStaleEscalationRecordIsDroppedByReplacementEnding pins the supersession
// fence (#930 review): a record persisted by a coordinator whose exit was
// never observed must not survive into a replacement's ending. When the
// observed ending fences to a different pod, the stale record is dropped, and
// the replacement's ordinary needs_decision ending reports as an ordinary
// human decision — never as the lost pod's lane transfer.
func TestStaleEscalationRecordIsDroppedByReplacementEnding(t *testing.T) {
	stale := &courierv1alpha1.Escalation{
		Target:            "design-review-lane",
		Brief:             courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
		CoordinatorPodUID: "stale-pod-uid",
		At:                metav1.NewTime(time.Date(2026, 10, 26, 11, 0, 0, 0, time.UTC)),
	}
	// The replacement pod ends an ordinary needs_decision: the handoff
	// carries no escalation record and no trusted kind.
	run, reconciler, src := escalationFixtureWith(t, nil, courierv1alpha1.NativeResultKind(""), stale)
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(context.Background(), admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Escalation != nil {
		t.Fatalf("status.escalation = %#v, want the stale record dropped", stored.Status.Escalation)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phase = %q, want NeedsHuman", stored.Status.Phase)
	}
	if len(src.reports) != 1 || src.reports[0].Result != source.ResultBlocked {
		t.Fatalf("reports = %#v, want the replacement's ordinary blocked report", src.reports)
	}
	if src.reports[0].Escalation != nil {
		t.Fatalf("report escalation = %#v, want none: the lost pod's transfer must never publish", src.reports[0].Escalation)
	}
}

// TestInfraCeilingDropsTheLostCoordinatorEscalation pins the lifecycle fence
// (#930 review): a coordinator can persist its pre-exit escalation record and
// disappear before its exit is observed, and the record survives the relaunch.
// When the replacement reaches the restart ceiling with a trusted
// infrastructure failure, the ceiling ending is not an escalation: the lost
// coordinator's record must be dropped, never published as a lane transfer
// over the human handoff.
func TestInfraCeilingDropsTheLostCoordinatorEscalation(t *testing.T) {
	stale := &courierv1alpha1.Escalation{
		Target:            "design-review-lane",
		Brief:             courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
		CoordinatorPodUID: "stale-pod-uid",
		At:                metav1.NewTime(time.Date(2026, 10, 26, 11, 0, 0, 0, time.UTC)),
	}
	// The replacement ends with a trusted infrastructure failure: the handoff
	// carries the kind and no record, and the lost coordinator's record sits
	// on the status. The run is already at the restart ceiling.
	run, reconciler, src := escalationFixtureWith(t, nil, courierv1alpha1.NativeResultInfrastructureFailed, stale)
	ctx := context.Background()
	var tracked courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(ctx, admissionKey(run.Name), &tracked); err != nil {
		t.Fatal(err)
	}
	tracked.Status.Restarts = 3
	// The fake client carries the status subresource: a plain Update drops
	// status changes, so the charge goes through the status writer like the
	// production status patch does.
	if err := reconciler.Client.Status().Update(ctx, &tracked); err != nil {
		t.Fatal(err)
	}
	reconciler.MaxRestarts = 3

	if _, err := reconciler.Reconcile(ctx, admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(ctx, admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phase = %q, want NeedsHuman", stored.Status.Phase)
	}
	if stored.Status.Escalation != nil {
		t.Fatalf("status.escalation = %#v, want the lost coordinator's record dropped", stored.Status.Escalation)
	}
	if len(src.reports) != 1 || src.reports[0].Result != source.ResultBlocked {
		t.Fatalf("reports = %#v, want the human handoff's blocked report", src.reports)
	}
	if src.reports[0].Escalation != nil {
		t.Fatalf("report escalation = %#v, want none: the ceiling is not an escalation", src.reports[0].Escalation)
	}
}

// TestEscalationReportIsFencedToTheSettledEnding pins the report-layer fence
// (#930 review): the terminal diagnostic fences the settled ending to the pod
// that produced it, and a record fenced to any other incarnation — or an
// ending without pod evidence, like the secure topology's ceiling hand-off —
// must never publish as the run's lane transfer. A legitimate escalated
// ending fences its record and its diagnostic to the same pod and still
// publishes.
func TestEscalationReportIsFencedToTheSettledEnding(t *testing.T) {
	record := &courierv1alpha1.Escalation{
		Target:            "design-review-lane",
		Brief:             courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
		CoordinatorPodUID: "pod-uid-settled",
		At:                metav1.NewTime(time.Date(2026, 10, 26, 11, 59, 0, 0, time.UTC)),
	}
	runWith := func(diagnostic *courierv1alpha1.TerminalDiagnostic) *courierv1alpha1.CoderRun {
		run := &courierv1alpha1.CoderRun{}
		run.Status.Escalation = record.DeepCopy()
		run.Status.TerminalDiagnostic = diagnostic
		return run
	}

	settled := runWith(&courierv1alpha1.TerminalDiagnostic{
		Container: &courierv1alpha1.TerminalContainerDiagnostic{PodUID: "pod-uid-settled"},
	})
	report := escalationReportFor(settled)
	if report == nil || report.Target != record.Target || report.DecisionNeeded != record.Brief.DecisionNeeded {
		t.Fatalf("report = %#v, want the settled ending's lane transfer", report)
	}

	foreign := runWith(&courierv1alpha1.TerminalDiagnostic{
		Container: &courierv1alpha1.TerminalContainerDiagnostic{PodUID: "pod-uid-other"},
	})
	if report := escalationReportFor(foreign); report != nil {
		t.Fatalf("report = %#v, want none: the record belongs to another incarnation", report)
	}

	undocumented := runWith(nil)
	if report := escalationReportFor(undocumented); report != nil {
		t.Fatalf("report = %#v, want none: an ending without pod evidence is not settled", report)
	}

	noContainer := runWith(&courierv1alpha1.TerminalDiagnostic{})
	if report := escalationReportFor(noContainer); report != nil {
		t.Fatalf("report = %#v, want none: a diagnostic without a pod fence settles nothing", report)
	}
}

// TestRefreshRevalidatesTheRunBeforeSettling pins the identity fence of the
// uncached refresh (#930 review): the re-read is by name, so the object it
// returns must be revalidated against the observation it would settle — a
// run deleted and recreated under the same name, one being deleted, or one
// already out of Running is not the run this pod's exit settles. The
// observation re-observes instead of pairing the old exit with the
// replacement.
func TestRefreshRevalidatesTheRunBeforeSettling(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(live *courierv1alpha1.CoderRun)
	}{
		{
			name: "recreated under the same name",
			mutate: func(live *courierv1alpha1.CoderRun) {
				live.UID = types.UID("recreated-run-uid")
			},
		},
		{
			name: "being deleted",
			mutate: func(live *courierv1alpha1.CoderRun) {
				stamped := metav1.NewTime(time.Date(2026, 10, 26, 12, 0, 0, 0, time.UTC))
				live.DeletionTimestamp = &stamped
			},
		},
		{
			name: "already out of Running",
			mutate: func(live *courierv1alpha1.CoderRun) {
				live.Status.Phase = courierv1alpha1.PhaseNeedsHuman
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run, reconciler, src := escalationFixtureWith(t, nil, courierv1alpha1.NativeResultEscalated, nil)
			live := run.DeepCopy()
			tc.mutate(live)
			reconciler.APIReader = divergentRunReader{Client: reconciler.Client, live: live}
			ctx := context.Background()
			result, err := reconciler.Reconcile(ctx, admissionRequest(run.Name))
			if err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if result.RequeueAfter == 0 {
				t.Fatalf("result = %#v, want a re-observe requeue", result)
			}
			var stored courierv1alpha1.CoderRun
			if err := reconciler.Client.Get(ctx, admissionKey(run.Name), &stored); err != nil {
				t.Fatal(err)
			}
			if stored.Status.Phase != courierv1alpha1.PhaseRunning {
				t.Fatalf("phase = %q, want Running: a foreign object must not settle the run", stored.Status.Phase)
			}
			if len(src.reports) != 0 {
				t.Fatalf("reports = %#v, want none: the old incarnation's exit must not report", src.reports)
			}
		})
	}
}

// TestOperatorStampedRecordWinsOverThePreExitWrite pins the documented
// record time (#930 review): At is when the operator recorded the escalation.
// When the control's fenced pre-exit write already landed, the settling
// transition saves the operator-stamped record — the same brief, re-stamped
// with the operator's fence and clock — instead of retaining the control
// process's pre-exit timestamp.
func TestOperatorStampedRecordWinsOverThePreExitWrite(t *testing.T) {
	record := &courierv1alpha1.Escalation{
		Target: "design-review-lane",
		Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
	}
	preExit := record.DeepCopy()
	preExit.CoordinatorPodUID = escalationPodUID
	preExit.At = metav1.NewTime(time.Date(2026, 10, 26, 11, 59, 0, 0, time.UTC))
	run, reconciler, _ := escalationFixtureWith(t, record, courierv1alpha1.NativeResultEscalated, preExit)
	ctx := context.Background()
	if _, err := reconciler.Reconcile(ctx, admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(ctx, admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Escalation == nil {
		t.Fatal("status.escalation = nil, want the operator-stamped record")
	}
	// The fixture's clock stamps the recording time, after the pre-exit
	// write's own timestamp.
	want := metav1.NewTime(time.Date(2026, 10, 26, 12, 0, 1, 0, time.UTC))
	if !stored.Status.Escalation.At.Time.Equal(want.Time) {
		t.Fatalf("escalation at = %v, want the operator's clock %v, not the pre-exit write's", stored.Status.Escalation.At.Time, want.Time)
	}
	if stored.Status.Escalation.CoordinatorPodUID != escalationPodUID {
		t.Fatalf("escalation fence = %q, want the settling pod's", stored.Status.Escalation.CoordinatorPodUID)
	}
}

// TestOperatorRecordReplacesAStaleFullBrief pins the whole-record write
// (#930 review): the control persists the full brief before fitting the
// handoff to the kubelet budget. When the fit drops the alternatives and
// shortens the other optional fields, the operator's record is the shorter
// one — every field of the patch is explicit, so the stored brief is exactly
// the record the operator stamped and a retry reports the same brief the
// first attempt reported, never the pre-exit write's fuller one.
func TestOperatorRecordReplacesAStaleFullBrief(t *testing.T) {
	preExit := &courierv1alpha1.Escalation{
		Target: "design-review-lane",
		Brief: courierv1alpha1.EscalationBrief{
			DecisionNeeded:         "Which persistence backend should the service use?",
			AlternativesConsidered: []string{"sqlite", "postgres"},
			Evidence:               "the service writes through two adapters",
			WorkCompleted:          "the schema draft is merged",
		},
		CoordinatorPodUID: escalationPodUID,
		At:                metav1.NewTime(time.Date(2026, 10, 26, 11, 59, 0, 0, time.UTC)),
	}
	short := &courierv1alpha1.Escalation{
		Target: "design-review-lane",
		Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
	}
	run, reconciler, _ := escalationFixtureWith(t, short, courierv1alpha1.NativeResultEscalated, preExit)
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(context.Background(), admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Escalation == nil {
		t.Fatal("status.escalation = nil, want the operator's record")
	}
	if got := stored.Status.Escalation.Brief.AlternativesConsidered; len(got) != 0 {
		t.Fatalf("alternatives = %#v, want none: the shorter handoff record replaces the pre-exit write whole", got)
	}
	if got := stored.Status.Escalation.Brief.Evidence; got != "" {
		t.Fatalf("evidence = %q, want empty: the shorter handoff record replaces the pre-exit write whole", got)
	}
	if got := stored.Status.Escalation.Brief.WorkCompleted; got != "" {
		t.Fatalf("workCompleted = %q, want empty: the shorter handoff record replaces the pre-exit write whole", got)
	}
	if got := stored.Status.Escalation.Brief.DecisionNeeded; got != short.Brief.DecisionNeeded {
		t.Fatalf("decisionNeeded = %q, want the operator-stamped record's brief", got)
	}
}

// fencedPatchRecorder records every fenced status write and applies them.
type fencedPatchRecorder struct {
	fakeStatusWriter
	fenced map[string][][]byte
}

func (w *fencedPatchRecorder) PatchStatusFenced(ctx context.Context, name types.NamespacedName, patch []byte, uid string) error {
	if w.fenced == nil {
		w.fenced = map[string][][]byte{}
	}
	w.fenced[uid] = append(w.fenced[uid], append([]byte(nil), patch...))
	return w.fakeStatusWriter.PatchStatusFenced(ctx, name, patch, uid)
}

// TestSettlementWriteIsFencedToTheObservedIncarnation pins the write-side
// fence (#930 review): the settlement write is conditional on the run
// incarnation the observation belonged to, so a run replaced under the same
// name while the ending is classified never receives the old pod's terminal
// state.
func TestSettlementWriteIsFencedToTheObservedIncarnation(t *testing.T) {
	record := &courierv1alpha1.Escalation{
		Target: "design-review-lane",
		Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
	}
	run, reconciler, _ := escalationFixtureWith(t, record, courierv1alpha1.NativeResultEscalated, nil)
	recorder := &fencedPatchRecorder{fakeStatusWriter: fakeStatusWriter{client: reconciler.Client}}
	reconciler.StatusWriter = recorder
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	patches := recorder.fenced[string(run.UID)]
	if len(patches) == 0 {
		t.Fatalf("fenced writes = %#v, want the settlement write fenced to the observed run %q", recorder.fenced, run.UID)
	}
	recorded := false
	for _, patch := range patches {
		if strings.Contains(string(patch), "design-review-lane") {
			recorded = true
		}
	}
	if !recorded {
		t.Fatalf("fenced settlement patches = %#v, want the escalation record", patches)
	}
}

// TestEscalationCleanupWritesAreFenced pins the cleanup half of the write
// fence (#930 review): stale-record cleanup before the terminal write is
// itself conditional on the observed run incarnation, so a delayed cleanup
// from an old incarnation can never erase a replacement run's pre-exit
// escalation record.
func TestEscalationCleanupWritesAreFenced(t *testing.T) {
	stale := &courierv1alpha1.Escalation{
		Target:            escalationGrantTarget,
		Brief:             courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
		CoordinatorPodUID: "stale-pod-uid",
		At:                metav1.NewTime(time.Date(2026, 10, 26, 11, 0, 0, 0, time.UTC)),
	}
	run, reconciler, _ := escalationFixtureWith(t, nil, courierv1alpha1.NativeResultKind(""), stale)
	recorder := &fencedPatchRecorder{fakeStatusWriter: fakeStatusWriter{client: reconciler.Client}}
	reconciler.StatusWriter = recorder
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	cleared := false
	for _, patch := range recorder.fenced[string(run.UID)] {
		if strings.Contains(string(patch), `"escalation":null`) {
			cleared = true
		}
	}
	if !cleared {
		t.Fatalf("fenced writes = %#v, want the stale-record clear fenced to the observed run", recorder.fenced)
	}
}

// TestLaneEditDoesNotRevokeAnActiveRunsEscalation pins the launch-time
// grant (#930 review): the coordinator declares against the target fixed in
// its pod environment at launch, so an operator editing the lane's target
// while the run is active must not turn the run's granted escalation into an
// ordinary human park — the pod's own launch-time grant is the authority.
func TestLaneEditDoesNotRevokeAnActiveRunsEscalation(t *testing.T) {
	record := &courierv1alpha1.Escalation{
		Target: escalationGrantTarget,
		Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
	}
	run, reconciler, src := escalationFixtureWith(t, record, courierv1alpha1.NativeResultEscalated, nil)
	ctx := context.Background()
	var lane courierv1alpha1.LaneProfile
	laneKey := client.ObjectKey{Namespace: admissionNamespace, Name: "pool-a"}
	if err := reconciler.Client.Get(ctx, laneKey, &lane); err != nil {
		t.Fatal(err)
	}
	lane.Spec.Escalation = &courierv1alpha1.EscalationPolicy{Target: "changed-target"}
	if err := reconciler.Client.Update(ctx, &lane); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(ctx, admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(ctx, admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Escalation == nil || stored.Status.Escalation.Target != escalationGrantTarget {
		t.Fatalf("status.escalation = %#v, want the launch-time grant %q kept", stored.Status.Escalation, escalationGrantTarget)
	}
	if len(src.reports) != 1 || src.reports[0].Result != source.ResultEscalated || src.reports[0].Escalation == nil {
		t.Fatalf("reports = %#v, want the escalated report sent to the launch-time grant", src.reports)
	}
}

// TestEscalationToAnUngrantedTargetIsNotForwarded pins the target grant
// (#930 review): the escalation target is routing authority the lane
// configuration grants, never model text. A handoff record naming any target
// other than the lane's grant is dropped whole — it never persists and never
// reaches the source as a lane transfer.
func TestEscalationToAnUngrantedTargetIsNotForwarded(t *testing.T) {
	record := &courierv1alpha1.Escalation{
		Target: "other-queue",
		Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
	}
	run, reconciler, src := escalationFixtureGranting(t, record, courierv1alpha1.NativeResultEscalated, nil, escalationGrantTarget)
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(context.Background(), admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phase = %q, want NeedsHuman", stored.Status.Phase)
	}
	if stored.Status.Escalation != nil {
		t.Fatalf("status.escalation = %#v, want the ungranted record dropped whole", stored.Status.Escalation)
	}
	if stored.Status.TerminalDiagnostic == nil || stored.Status.TerminalDiagnostic.Category != courierv1alpha1.TerminalDiagnosticCategoryNeedsDecision {
		t.Fatalf("terminal diagnostic = %#v, want the ordinary human-park category, never escalated", stored.Status.TerminalDiagnostic)
	}
	if len(src.reports) != 1 || src.reports[0].Result == source.ResultEscalated || src.reports[0].Escalation != nil {
		t.Fatalf("reports = %#v, want an ordinary report with no lane transfer", src.reports)
	}
}

// TestPaddedEscalationTargetIsRejectedLikeTheBroker pins the verbatim grant
// comparison (#930 review): the controller compares the handoff record's
// target against the launch grant verbatim, so a padded spelling the broker
// rejects is rejected here too — the same record is valid or invalid
// regardless of which channel delivered it.
func TestPaddedEscalationTargetIsRejectedLikeTheBroker(t *testing.T) {
	record := &courierv1alpha1.Escalation{
		Target: " " + escalationGrantTarget + " ",
		Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
	}
	run, reconciler, src := escalationFixtureGranting(t, record, courierv1alpha1.NativeResultEscalated, nil, escalationGrantTarget)
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(context.Background(), admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phase = %q, want NeedsHuman", stored.Status.Phase)
	}
	if stored.Status.Escalation != nil {
		t.Fatalf("status.escalation = %#v, want the padded target rejected like the broker rejects it", stored.Status.Escalation)
	}
	if len(src.reports) != 1 || src.reports[0].Result == source.ResultEscalated || src.reports[0].Escalation != nil {
		t.Fatalf("reports = %#v, want an ordinary report with no lane transfer", src.reports)
	}
}

// TestUngrantedEscalatedEndingSelectsTheHumanParkState pins the state
// selection on the no-grant path (#930 review): a peer that will not accept
// the escalated outcome settles the ordinary human park from the start, so
// the item is never transitioned in-progress and a retried report cannot
// undo the park.
func TestUngrantedEscalatedEndingSelectsTheHumanParkState(t *testing.T) {
	record := &courierv1alpha1.Escalation{
		Target: escalationGrantTarget,
		Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
	}
	run, reconciler, src := escalationFixtureWith(t, record, courierv1alpha1.NativeResultEscalated, nil)
	src.escalationOutcomeUnsupported = true
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if len(src.transitions) == 0 {
		t.Fatalf("transitions = %#v, want the human-park transition", src.transitions)
	}
	for _, state := range src.transitions {
		if state == source.StateInProgress {
			t.Fatalf("transitions = %#v, want no in-progress transition on a peer without the escalated outcome", src.transitions)
		}
	}
	if src.transitions[0] != source.StateNeedsHuman {
		t.Fatalf("transition = %q, want %q", src.transitions[0], source.StateNeedsHuman)
	}
	if len(src.reports) != 1 || src.reports[0].State != source.StateNeedsHuman {
		t.Fatalf("reports = %#v, want the human-park report state", src.reports)
	}
}

// TestStatusEscalationRecordWithUngrantedTargetIsDropped pins the fallback
// channel's target grant (#930 review): the record the control persisted
// before exit is consulted only when the lane grants its target. A fenced
// record naming an ungranted target is dropped from status before the
// terminal transition, so the report fence cannot publish it either.
func TestStatusEscalationRecordWithUngrantedTargetIsDropped(t *testing.T) {
	preExit := &courierv1alpha1.Escalation{
		Target:            "other-queue",
		Brief:             courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
		CoordinatorPodUID: escalationPodUID,
		At:                metav1.NewTime(time.Date(2026, 10, 26, 11, 59, 0, 0, time.UTC)),
	}
	run, reconciler, src := escalationFixtureGranting(t, nil, courierv1alpha1.NativeResultEscalated, preExit, escalationGrantTarget)
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(context.Background(), admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phase = %q, want NeedsHuman", stored.Status.Phase)
	}
	if stored.Status.Escalation != nil {
		t.Fatalf("status.escalation = %#v, want the ungranted record dropped", stored.Status.Escalation)
	}
	if len(src.reports) != 1 || src.reports[0].Result == source.ResultEscalated || src.reports[0].Escalation != nil {
		t.Fatalf("reports = %#v, want an ordinary report with no lane transfer", src.reports)
	}
}

// TestEscalationOnALaneWithNoGrantIsDropped pins the grant's absence: a lane
// that declares no escalation policy grants nothing, so an escalated
// declaration naming any target is dropped whole and parks as an ordinary
// human decision.
func TestEscalationOnALaneWithNoGrantIsDropped(t *testing.T) {
	record := &courierv1alpha1.Escalation{
		Target: escalationGrantTarget,
		Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
	}
	run, reconciler, src := escalationFixtureGranting(t, record, courierv1alpha1.NativeResultEscalated, nil, "")
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(context.Background(), admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phase = %q, want NeedsHuman", stored.Status.Phase)
	}
	if stored.Status.Escalation != nil {
		t.Fatalf("status.escalation = %#v, want no record on a lane that grants no escalation", stored.Status.Escalation)
	}
	if len(src.reports) != 1 || src.reports[0].Result == source.ResultEscalated || src.reports[0].Escalation != nil {
		t.Fatalf("reports = %#v, want an ordinary report with no lane transfer", src.reports)
	}
}

// TestTrustedNonEscalatedResultBeatsAnEscalatedHandoff pins the trusted
// result's precedence (#930 review): a trusted native result is the
// authority on the ending, so the same pod's handoff declaring escalated
// cannot turn a trusted failure into an escalation — the run settles as the
// trusted failure and no escalation record or lane transfer is published.
func TestTrustedNonEscalatedResultBeatsAnEscalatedHandoff(t *testing.T) {
	record := &courierv1alpha1.Escalation{
		Target: escalationGrantTarget,
		Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
	}
	run, reconciler, src := escalationFixtureWith(t, record, courierv1alpha1.NativeResultWorkloadFailed, nil)
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(context.Background(), admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want Failed from the trusted workload_failed result", stored.Status.Phase)
	}
	if stored.Status.Escalation != nil {
		t.Fatalf("status.escalation = %#v, want no escalation record beside a trusted failure", stored.Status.Escalation)
	}
	if stored.Status.TerminalDiagnostic == nil || stored.Status.TerminalDiagnostic.Category != courierv1alpha1.TerminalDiagnosticCategoryWorkloadFailure {
		t.Fatalf("terminal diagnostic = %#v, want the trusted workload failure category, never escalated", stored.Status.TerminalDiagnostic)
	}
	if len(src.reports) != 1 || src.reports[0].Result == source.ResultEscalated {
		t.Fatalf("reports = %#v, want the failed report, never escalated", src.reports)
	}
}

// TestClassifyEscalatedCategoryNeedsTheEscalationEnding pins the diagnostic
// half of the trusted-result precedence (#930 review): a handoff's escalated
// category is believed only when the ending is actually an escalation —
// trusted kind escalated, or no trusted kind and the handoff declares the
// escalated outcome — and never classifies a trusted failure as one.
func TestClassifyEscalatedCategoryNeedsTheEscalationEnding(t *testing.T) {
	escalated := courierv1alpha1.TerminalDiagnosticCategoryEscalated
	for _, tc := range []struct {
		name    string
		handoff string
		outcome string
		trusted courierv1alpha1.NativeResultKind
		want    courierv1alpha1.TerminalDiagnosticCategory
	}{
		{"declared escalation", "escalated", "escalated", "", escalated},
		{"trusted escalation", "escalated", "needs_decision", courierv1alpha1.NativeResultEscalated, escalated},
		{"escalated category beside a trusted failure", "escalated", "escalated", courierv1alpha1.NativeResultWorkloadFailed, courierv1alpha1.TerminalDiagnosticCategoryWorkloadFailure},
		{"escalated category with a needs-decision outcome", "escalated", "needs_decision", "", courierv1alpha1.TerminalDiagnosticCategoryNeedsDecision},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := classifyTerminalDiagnostic(tc.handoff, nil, tc.outcome, false, tc.trusted); got != tc.want {
				t.Fatalf("category = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestInvalidEscalationRecordIsDroppedWhole proves the record is trusted
// whole: an over-bound or malformed escalation never reaches the durable
// status and never reaches the source, and the run still parks as an
// ordinary human decision.
func TestInvalidEscalationRecordIsDroppedWhole(t *testing.T) {
	tests := []struct {
		name   string
		record *courierv1alpha1.Escalation
	}{
		{
			name:   "no record at all",
			record: nil,
		},
		{
			name:   "blank target",
			record: &courierv1alpha1.Escalation{Target: "   ", Brief: courierv1alpha1.EscalationBrief{DecisionNeeded: "a decision"}},
		},
		{
			name:   "over-bound target",
			record: &courierv1alpha1.Escalation{Target: strings.Repeat("t", 254), Brief: courierv1alpha1.EscalationBrief{DecisionNeeded: "a decision"}},
		},
		{
			name:   "blank decision",
			record: &courierv1alpha1.Escalation{Target: "design-review-lane", Brief: courierv1alpha1.EscalationBrief{DecisionNeeded: "  "}},
		},
		{
			name: "over-bound decision",
			record: &courierv1alpha1.Escalation{Target: "design-review-lane", Brief: courierv1alpha1.EscalationBrief{
				DecisionNeeded: strings.Repeat("d", courierv1alpha1.MaxEscalationDecisionBytes+1),
			}},
		},
		{
			name: "too many alternatives",
			record: &courierv1alpha1.Escalation{Target: "design-review-lane", Brief: courierv1alpha1.EscalationBrief{
				DecisionNeeded:         "a decision",
				AlternativesConsidered: []string{"a", "b", "c", "d", "e"},
			}},
		},
		{
			name: "over-bound evidence",
			record: &courierv1alpha1.Escalation{Target: "design-review-lane", Brief: courierv1alpha1.EscalationBrief{
				DecisionNeeded: "a decision",
				Evidence:       strings.Repeat("e", courierv1alpha1.MaxEscalationEvidenceBytes+1),
			}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			run, reconciler, src := escalationFixture(t, tc.record, courierv1alpha1.NativeResultKind(""))
			if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			var stored courierv1alpha1.CoderRun
			if err := reconciler.Client.Get(context.Background(), admissionKey(run.Name), &stored); err != nil {
				t.Fatal(err)
			}
			if stored.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
				t.Fatalf("phase = %q, want NeedsHuman", stored.Status.Phase)
			}
			if stored.Status.Escalation != nil {
				t.Fatalf("status.escalation = %#v, want none", stored.Status.Escalation)
			}
			if len(src.reports) != 1 {
				t.Fatalf("reports = %#v, want exactly one lifecycle report", src.reports)
			}
			if src.reports[0].Result == source.ResultEscalated {
				t.Fatalf("report result = %q, want no escalate report", src.reports[0].Result)
			}
		})
	}
}

// TestMultibyteTargetWithinTheCodePointBoundIsKept pins the shared target
// contract: the API bounds the escalation target in Unicode code points
// (kubebuilder MaxLength=253), so a 253-code-point multibyte target passes
// admission and the operator records it — its byte length never drops a
// valid escalation (#930).
func TestMultibyteTargetWithinTheCodePointBoundIsKept(t *testing.T) {
	target := strings.Repeat("é", maxEscalationTargetRunes)
	if len(target) <= maxEscalationTargetRunes {
		t.Fatalf("fixture target must exceed the bound in bytes to prove the contract: %d bytes", len(target))
	}
	record := &courierv1alpha1.Escalation{
		Target: target,
		Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "a decision"},
	}
	run, reconciler, src := escalationFixture(t, record, courierv1alpha1.NativeResultKind(""))
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(context.Background(), admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Escalation == nil {
		t.Fatal("status.escalation = nil, want the multibyte target kept")
	}
	if stored.Status.Escalation.Target != target {
		t.Fatalf("target = %q, want the declared multibyte target", stored.Status.Escalation.Target)
	}
	if len(src.reports) != 1 {
		t.Fatalf("reports = %#v, want exactly one lifecycle report", src.reports)
	}
	if src.reports[0].Result != source.ResultEscalated {
		t.Fatalf("report result = %q, want the escalated report", src.reports[0].Result)
	}
}

// TestNeedsDecisionEndingIsUnchanged pins the lane that grants no
// escalation: the handoff is today's needs_decision shape, so nothing about
// the ending changes — no escalation record, and the ordinary blocked report.
func TestNeedsDecisionEndingIsUnchanged(t *testing.T) {
	run, reconciler, src := escalationFixture(t, nil, courierv1alpha1.NativeResultKind(""))
	// The needs_decision handoff carries no escalation object at all.
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(context.Background(), admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phase = %q, want NeedsHuman", stored.Status.Phase)
	}
	if stored.Status.Escalation != nil {
		t.Fatalf("status.escalation = %#v, want none", stored.Status.Escalation)
	}
	if len(src.reports) != 1 {
		t.Fatalf("reports = %#v, want exactly one lifecycle report", src.reports)
	}
	report := src.reports[0]
	if report.Result != source.ResultBlocked {
		t.Fatalf("report result = %q, want %q", report.Result, source.ResultBlocked)
	}
	if report.State != source.StateNeedsHuman {
		t.Fatalf("report state = %q, want %q", report.State, source.StateNeedsHuman)
	}
	if report.Escalation != nil {
		t.Fatalf("report escalation = %#v, want none", report.Escalation)
	}
}

// TestEscalatedEndingConsumesNoFailedAttemptBudget proves the ending takes
// none of Courier's own failure and park budgets: it is not a failure phase,
// it records no CI-park attempt, it charges no relaunch, and the source
// never receives a failed report.
func TestEscalatedEndingConsumesNoFailedAttemptBudget(t *testing.T) {
	record := &courierv1alpha1.Escalation{
		Target: "design-review-lane",
		Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
	}
	run, reconciler, src := escalationFixture(t, record, courierv1alpha1.NativeResultEscalated)
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(context.Background(), admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase == courierv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want a park rather than a failure", stored.Status.Phase)
	}
	if stored.Status.CIPark != nil {
		t.Fatalf("CIPark = %#v, want no park record: an escalation consumes no repair attempt", stored.Status.CIPark)
	}
	if stored.Status.Restarts != 0 {
		t.Fatalf("restarts = %d, want 0: an escalation charges no relaunch", stored.Status.Restarts)
	}
	if stored.Status.TerminalDiagnostic != nil && isFailureDiagnosticCategory(stored.Status.TerminalDiagnostic.Category) {
		t.Fatalf("diagnostic category = %q, want no failure category", stored.Status.TerminalDiagnostic.Category)
	}
	for _, report := range src.reports {
		if report.Result == source.ResultFailed {
			t.Fatal("the escalate ending published the failed result")
		}
	}
	for _, event := range src.events {
		if event == "report:failed" {
			t.Fatal("the escalate ending published a failed report")
		}
	}
}

// isFailureDiagnosticCategory reports whether a terminal diagnostic category
// names a failure of the run's own work or infrastructure.
func isFailureDiagnosticCategory(category courierv1alpha1.TerminalDiagnosticCategory) bool {
	switch category {
	case courierv1alpha1.TerminalDiagnosticCategoryWorkloadFailure,
		courierv1alpha1.TerminalDiagnosticCategoryInfrastructureFailure,
		courierv1alpha1.TerminalDiagnosticCategoryExecutorCrash,
		courierv1alpha1.TerminalDiagnosticCategoryModelTransportError,
		courierv1alpha1.TerminalDiagnosticCategoryVerifierRejection,
		courierv1alpha1.TerminalDiagnosticCategoryKubernetesFailure:
		return true
	default:
		return false
	}
}

// TestEscalatedReportRejectedByAnOlderSourceNeverFailsTheRun pins the
// compatibility posture on the operator side: a source that does not know the
// escalated outcome refuses the report, the run parks the report pending an
// explicit operator retry, and the run itself is never failed.
func TestEscalatedReportRejectedByAnOlderSourceNeverFailsTheRun(t *testing.T) {
	record := &courierv1alpha1.Escalation{
		Target: "design-review-lane",
		Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"},
	}
	run, reconciler, src := escalationFixture(t, record, courierv1alpha1.NativeResultEscalated)
	src.reportErr = source.ErrUnsupportedOutcome
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest(run.Name)); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var stored courierv1alpha1.CoderRun
	if err := reconciler.Client.Get(context.Background(), admissionKey(run.Name), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phase = %q, want NeedsHuman: an unsupported outcome is never a failure", stored.Status.Phase)
	}
	supported := apimeta.FindStatusCondition(stored.Status.Conditions, lifecycleReportSupportedCondition)
	if supported == nil || supported.Status != metav1.ConditionFalse || supported.Reason != lifecycleReportUnsupportedOutcomeReason {
		t.Fatalf("lifecycle report capability = %#v, want the unsupported-outcome condition", supported)
	}
	if stored.Status.Escalation == nil {
		t.Fatal("status.escalation = nil, want the durable record even when the source rejects the report")
	}
}

// escalationPodUID is the incarnation the escalation fixtures fence to.
const escalationPodUID = "pod-uid-escalated"

// escalationFixture builds a Running run and its terminated coordinator pod
// in one fake world, exactly as the native-result fixtures do, and renders the
// escalation record into the COURIER_TERMINATION line the coordinator emits.
func escalationFixture(t *testing.T, record *courierv1alpha1.Escalation, kind courierv1alpha1.NativeResultKind) (*courierv1alpha1.CoderRun, *CoderRunReconciler, *capacitySource) {
	t.Helper()
	return escalationFixtureWith(t, record, kind, nil)
}

// escalationFixtureWith builds the same fixture with one addition: a status
// record pre-set as if the control's fenced pre-exit write had landed before
// the process died. The handoff line is rendered independently of it.
// escalationGrantTarget is the escalation target the fixtures' lane grants
// when no test record names one.
const escalationGrantTarget = "design-review-lane"

// escalationFixtureWith builds an escalated-ending fixture on a lane that
// grants the target the test record names (or the shared test target when
// none is named), mirroring an admitted lane whose grant is the target its
// runs escalate to.
func escalationFixtureWith(t *testing.T, record *courierv1alpha1.Escalation, kind courierv1alpha1.NativeResultKind, statusRecord *courierv1alpha1.Escalation) (*courierv1alpha1.CoderRun, *CoderRunReconciler, *capacitySource) {
	t.Helper()
	grant := escalationGrantTarget
	if record != nil && record.Target != "" {
		grant = record.Target
	} else if statusRecord != nil && statusRecord.Target != "" {
		grant = statusRecord.Target
	}
	return escalationFixtureGranting(t, record, kind, statusRecord, grant)
}

// escalationFixtureGranting builds the escalation fixture with an explicit
// lane grant; an empty grant leaves the lane with no escalation policy.
func escalationFixtureGranting(t *testing.T, record *courierv1alpha1.Escalation, kind courierv1alpha1.NativeResultKind, statusRecord *courierv1alpha1.Escalation, grant string) (*courierv1alpha1.CoderRun, *CoderRunReconciler, *capacitySource) {
	t.Helper()
	run := admissionRun("escalated", "pool-a", courierv1alpha1.PhaseRunning)
	run.UID = types.UID("run-uid")
	run.Spec.Mode, run.Spec.Source, run.Spec.WorkItemID = courierv1alpha1.ModeResolveIssue, "fake", "escalated-work"
	run.Status.Branch = "courier/acme/widgets/issue-1"
	run.Status.Escalation = statusRecord
	lane := admissionLaneWithCoordinator("pool-a", 1)
	if grant != "" {
		lane.Spec.Escalation = &courierv1alpha1.EscalationPolicy{Target: grant}
	}
	pod, err := executor.BuildCoordinatorPod(run, lane, executor.DefaultPodConfig())
	if err != nil {
		t.Fatal(err)
	}
	pod.UID = types.UID(escalationPodUID)
	pod.Status.Phase = corev1.PodFailed
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "coordinator",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode:   2,
			FinishedAt: metav1.NewTime(time.Date(2026, 10, 26, 12, 0, 0, 0, time.UTC)),
			Message:    escalationHandoffPayload(record, kind),
		}},
	}}
	c := capacityTestClient(t, lane, run, pod)
	s := &capacitySource{admissionSource: &admissionSource{}}
	r := &CoderRunReconciler{
		Client:    c,
		APIReader: c,
		Sources:   NewSourceRegistry(map[string]source.Adapter{"fake": s}),
		Now:       func() time.Time { return time.Date(2026, 10, 26, 12, 0, 1, 0, time.UTC) },
	}
	return run, r, s
}

// escalationHandoffPayload renders the exact COURIER_TERMINATION line an
// escalated ending carries: the NeedsHuman/needs-human pair on exit 2, the
// escalated outcome and category, and the escalation record the coordinator
// leaves unstamped. A nil record renders the needs_decision handoff, which is
// today's shape for a lane that grants no escalation.
func escalationHandoffPayload(record *courierv1alpha1.Escalation, kind courierv1alpha1.NativeResultKind) string {
	line := struct {
		Phase      string                      `json:"phase"`
		Result     string                      `json:"result"`
		ExitCode   int32                       `json:"exit_code"`
		Reason     string                      `json:"reason"`
		Outcome    string                      `json:"outcome,omitempty"`
		ResultKind string                      `json:"result_kind,omitempty"`
		Category   string                      `json:"category,omitempty"`
		Escalation *courierv1alpha1.Escalation `json:"escalation,omitempty"`
	}{
		Phase:    "NeedsHuman",
		Result:   "needs-human",
		ExitCode: 2,
		Reason:   "coordinator needs a decision: which persistence backend should the service use?",
		Outcome:  "needs_decision",
		Category: string(courierv1alpha1.TerminalDiagnosticCategoryNeedsDecision),
	}
	if record != nil {
		line.Outcome = "escalated"
		line.Reason = "coordinator escalated an unresolved design question"
		line.Category = string(courierv1alpha1.TerminalDiagnosticCategoryEscalated)
		line.Escalation = record
	}
	if kind != "" {
		line.ResultKind = string(kind)
	}
	payload, err := json.Marshal(line)
	if err != nil {
		return ""
	}
	return "COURIER_TERMINATION " + string(payload)
}
