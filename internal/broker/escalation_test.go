package broker

import (
	"context"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	courier "github.com/misospace/courier/api/v1alpha1"
)

func validEscalationFixture(coordinatorUID string) *courier.Escalation {
	return &courier.Escalation{
		Target: "design-review-lane",
		Brief: courier.EscalationBrief{
			DecisionNeeded:         "Which persistence backend should the service use?",
			AlternativesConsidered: []string{"Postgres", "DynamoDB"},
			Evidence:               "the repository documents both, with no winner",
			WorkCompleted:          "the read path implemented and tested",
		},
		CoordinatorPodUID: coordinatorUID,
		At:                metav1.NewTime(metav1.Now().Rfc3339Copy().Time),
	}
}

// TestStatusWriterAppliesEscalationRecord proves the escalation record (#930)
// lands on the run's status through the same fenced write as every other
// harness field, standalone or beside a terminal result, and that the
// idempotent retry of the identical write succeeds — a lost acknowledgment
// must resolve, not deny.
func TestStatusWriterAppliesEscalationRecord(t *testing.T) {
	w, c, identity := statusFixture(t)
	record := validEscalationFixture(string(identity.ControlPodUID))
	if err := w.Write(context.Background(), identity, HarnessPatch{Escalation: record}, nil); err != nil {
		t.Fatalf("write escalation record: %v", err)
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{Escalation: record.DeepCopy()}, nil); err != nil {
		t.Fatalf("idempotent rewrite of the identical record: %v", err)
	}
	var run courier.CoderRun
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.Escalation == nil || run.Status.Escalation.Target != "design-review-lane" ||
		run.Status.Escalation.Brief.DecisionNeeded != record.Brief.DecisionNeeded ||
		run.Status.Escalation.CoordinatorPodUID != string(identity.ControlPodUID) {
		t.Fatalf("persisted record = %#v, want the fenced escalation record", run.Status.Escalation)
	}
}

// TestStatusWriterEscalationRecordIsSetOncePerIncarnation proves one control
// incarnation cannot record two different escalations: a different record for
// the same incarnation is refused, and the recorded one stands.
func TestStatusWriterEscalationRecordIsSetOncePerIncarnation(t *testing.T) {
	w, c, identity := statusFixture(t)
	first := validEscalationFixture(string(identity.ControlPodUID))
	if err := w.Write(context.Background(), identity, HarnessPatch{Escalation: first}, nil); err != nil {
		t.Fatalf("write first record: %v", err)
	}
	conflicting := validEscalationFixture(string(identity.ControlPodUID))
	conflicting.Target = "other-lane"
	if err := w.Write(context.Background(), identity, HarnessPatch{Escalation: conflicting}, nil); err == nil {
		t.Fatal("conflicting record for the same incarnation was accepted")
	}
	var run courier.CoderRun
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.Escalation == nil || run.Status.Escalation.Target != "design-review-lane" {
		t.Fatalf("recorded record = %#v, want the first record left standing", run.Status.Escalation)
	}
}

// TestStatusWriterEscalationRecordFencesIdentity proves the fence keeps a
// foreign or forged writer out and malformed records never reach the API: a
// UID that is not the authenticated incarnation, a missing time, an empty or
// over-long target, and an out-of-bound brief are each refused before any
// status write.
func TestStatusWriterEscalationRecordFencesIdentity(t *testing.T) {
	w, _, identity := statusFixture(t)

	foreign := validEscalationFixture("some-other-pod-uid")
	if err := w.Write(context.Background(), identity, HarnessPatch{Escalation: foreign}, nil); err == nil {
		t.Fatal("record attributing itself to another incarnation was accepted")
	}

	untimed := validEscalationFixture(string(identity.ControlPodUID))
	untimed.At = metav1.Time{}
	if err := w.Write(context.Background(), identity, HarnessPatch{Escalation: untimed}, nil); err == nil {
		t.Fatal("record without a time was accepted")
	}

	emptyTarget := validEscalationFixture(string(identity.ControlPodUID))
	emptyTarget.Target = ""
	if err := w.Write(context.Background(), identity, HarnessPatch{Escalation: emptyTarget}, nil); err == nil {
		t.Fatal("record with an empty target was accepted")
	}

	overlongTarget := validEscalationFixture(string(identity.ControlPodUID))
	overlongTarget.Target = strings.Repeat("t", courier.MaxEscalationTargetChars+1)
	if err := w.Write(context.Background(), identity, HarnessPatch{Escalation: overlongTarget}, nil); err == nil {
		t.Fatal("record with an over-long target was accepted")
	}

	blankDecision := validEscalationFixture(string(identity.ControlPodUID))
	blankDecision.Brief.DecisionNeeded = " "
	if err := w.Write(context.Background(), identity, HarnessPatch{Escalation: blankDecision}, nil); err == nil {
		t.Fatal("record with a blank decision was accepted")
	}

	longDecision := validEscalationFixture(string(identity.ControlPodUID))
	longDecision.Brief.DecisionNeeded = strings.Repeat("d", courier.MaxEscalationDecisionBytes+1)
	if err := w.Write(context.Background(), identity, HarnessPatch{Escalation: longDecision}, nil); err == nil {
		t.Fatal("record with an over-bound decision was accepted")
	}
}
