package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/source"
	"github.com/misospace/courier/internal/status"
)

// ciparkAlternatingObserver alternates the world's single mechanical check
// between pending and passed. The park therefore never settles green twice in
// a row, never wakes a repair, and never finishes: every reconcile takes one
// of the CI park's waits.
type ciparkAlternatingObserver struct {
	calls int
}

func (o *ciparkAlternatingObserver) Observe(context.Context, string, HeadRef) (PRObservation, error) {
	o.calls++
	state := CheckStatePending
	if o.calls%2 == 0 {
		state = CheckStatePassed
	}
	return PRObservation{PR: "42", Head: "abc", Checks: []CheckObservation{{Name: "build", State: state}}}, nil
}

// A run that holds a posted reviewer follow-up and then parks on CI must
// still evaluate that follow-up's bound: the park's waits are the ordinary
// path's waits, so a bound that passes while the run waits on CI ends the run
// as an operational failure instead of letting the park window expire first
// (#1158, #1225).
func TestCIParkReviewerFollowUpBoundEndsAsOperationalFailure(t *testing.T) {
	item := &ciparkSource{}
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Spec.Mode = courierv1alpha1.ModeFixPR
	run.Status.DeclaredNoChange = true
	run.Status.LastCommit = "abc"
	run.Status.PR = "42"
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	run.Status.ReviewerFollowUp = &courierv1alpha1.ReviewerFollowUpRecord{At: metav1.NewTime(now), HeadSHA: "abc"}
	lane := admissionLane("local", 1)
	lane.Spec.CIRepair = &courierv1alpha1.CIRepairPolicy{
		MechanicalChecks:         []string{"build"},
		MaxAttempts:              1,
		ObservationWindowSeconds: 3600,
	}
	client := phaseClient(t, lane, run)
	followUp := &fakeReviewerFollowUp{}
	reconciler := &CoderRunReconciler{
		Client:                client,
		Sources:               NewSourceRegistry(map[string]source.Adapter{"test": item}),
		StatusWriter:          status.KubePatchWriter{Client: client},
		Observer:              &ciparkAlternatingObserver{},
		ReviewerFollowUp:      followUp,
		ReviewerFollowUpBound: 10 * time.Minute,
		Now:                   func() time.Time { return now },
	}
	ctx := context.Background()

	// The park is established and the wait continues: the run keeps its
	// verification phase and the source is told about the park exactly once.
	result, err := reconciler.Reconcile(ctx, admissionRequest("run"))
	if err != nil {
		t.Fatalf("first Reconcile() error = %v", err)
	}
	if result.RequeueAfter != ciparkPollDelay {
		t.Fatalf("RequeueAfter = %v, want %v: the run waits on the park cadence while the follow-up bound is open", result.RequeueAfter, ciparkPollDelay)
	}
	var waiting courierv1alpha1.CoderRun
	if err := client.Get(ctx, admissionKey("run"), &waiting); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if waiting.Status.Phase != courierv1alpha1.PhaseVerifying {
		t.Fatalf("phase = %q, want the run still parked while the follow-up bound is open", waiting.Status.Phase)
	}
	if len(item.parks) != 1 {
		t.Fatalf("park notices = %d, want exactly one", len(item.parks))
	}

	// The bound passes while the run is still waiting on CI: the next wait
	// ends the run as an operational failure instead of waiting again.
	now = now.Add(10 * time.Minute)
	if _, err := reconciler.Reconcile(ctx, admissionRequest("run")); err != nil {
		t.Fatalf("bound Reconcile() error = %v", err)
	}
	var parked courierv1alpha1.CoderRun
	if err := client.Get(ctx, admissionKey("run"), &parked); err != nil {
		t.Fatalf("get run after the bound: %v", err)
	}
	if parked.Status.Phase != courierv1alpha1.PhaseFailed {
		t.Fatalf("phase = %q, want the operational failure once the follow-up bound passed", parked.Status.Phase)
	}
	if len(item.reports) != 1 || item.reports[0].Result != source.ResultFailed {
		t.Fatalf("reports = %#v, want one failed report", item.reports)
	}
	if item.reports[0].State != source.StateInProgress {
		t.Fatalf("report state = %q, want %q: the item stays active for repair", item.reports[0].State, source.StateInProgress)
	}
	if !strings.Contains(item.reports[0].Error, "bounded follow-up") {
		t.Fatalf("report error = %q, want it to name the expired bounded follow-up", item.reports[0].Error)
	}

	// The ending's source-side liability is settled exactly once: the notice
	// was never duplicated, and the deferral it established was released once.
	if len(item.parks) != 1 {
		t.Fatalf("park notices = %d, want exactly one across the whole wait", len(item.parks))
	}
	if len(item.releases) != 1 {
		t.Fatalf("deferral releases = %d, want exactly one: the park owes the source a single close", len(item.releases))
	}
	if parked.Status.CIPark != nil {
		t.Fatalf("park record = %#v, want it cleared with the park", parked.Status.CIPark)
	}
	if followUp.posts != 0 {
		t.Fatalf("follow-up posts = %d, want none on the CI park path", followUp.posts)
	}
}
