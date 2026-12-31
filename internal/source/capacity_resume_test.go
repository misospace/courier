package source

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

type capacityResumeAdapter struct {
	testAdapter
}

func (*capacityResumeAdapter) WorkIdentity(id string) string { return "work/" + id }

func settledCapacityPredecessor() *courierv1alpha1.CoderRun {
	checkpoint := &courierv1alpha1.Checkpoint{
		Plan:            "finish the fix",
		CompletedBriefs: []courierv1alpha1.Brief{{ID: "b1", Summary: "done", Commit: "abc123"}},
		Budget:          &courierv1alpha1.CheckpointBudget{ToolCallsUsed: 7, WallClockSecondsUsed: 42},
	}
	parkedAt := metav1.NewTime(time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC))
	return &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Namespace: "courier", Name: "predecessor", UID: types.UID("predecessor-uid")},
		Spec: courierv1alpha1.CoderRunSpec{
			Mode: courierv1alpha1.ModeResolveIssue, Source: "dispatch", WorkItemID: "issue-1",
			Repo: "acme/widgets", Ref: 1, Lane: "local",
		},
		Status: courierv1alpha1.CoderRunStatus{
			Phase:              courierv1alpha1.PhaseBlockedExternal,
			TerminalDiagnostic: &courierv1alpha1.TerminalDiagnostic{Category: courierv1alpha1.TerminalDiagnosticCategoryCapacityExhaustion},
			Branch:             "courier/acme/widgets/issue-1",
			HeadSHA:            "abc123",
			PR:                 "42",
			LastCommit:         "abc123",
			Checkpoint:         checkpoint,
			CapacityPark: &courierv1alpha1.CapacityParkState{
				State:            courierv1alpha1.CapacityParkSettled,
				ParkedAt:         parkedAt,
				CheckpointValid:  true,
				CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint),
				ResumeEligible:   true,
				LaneCompatDigest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			},
			Conditions: []metav1.Condition{
				{Type: courierv1alpha1.ConditionCapacityRecovery, Status: metav1.ConditionTrue, Reason: "Settled"},
				{Type: courierv1alpha1.ConditionLifecycleReported, Status: metav1.ConditionTrue, Reason: "Published"},
			},
		},
	}
}

func TestCapacityResumeFromPredecessorRequiresSettledEligibleCheckpoint(t *testing.T) {
	predecessor := settledCapacityPredecessor()
	resume := capacityResumeFromPredecessor(&capacityResumeAdapter{}, predecessor)
	if resume == nil {
		t.Fatal("settled eligible predecessor did not produce a resume record")
	}
	if resume.PredecessorUID != "predecessor-uid" || resume.CheckpointDigest != courierv1alpha1.CheckpointDigest(predecessor.Status.Checkpoint) ||
		resume.Branch != predecessor.Status.Branch || resume.WorkIdentity != "work/issue-1" ||
		resume.LaneCompatDigest != predecessor.Status.CapacityPark.LaneCompatDigest ||
		resume.ParkedAt == nil || !resume.ParkedAt.Time.Equal(predecessor.Status.CapacityPark.ParkedAt.Time) {
		t.Fatalf("resume = %#v", resume)
	}
	if resume.Checkpoint == nil || resume.Checkpoint.Budget == nil || resume.Checkpoint.Budget.ToolCallsUsed != 7 {
		t.Fatalf("resume checkpoint = %#v", resume.Checkpoint)
	}

	corrupt := predecessor.DeepCopy()
	corrupt.Status.Checkpoint.Plan = "tampered"
	if got := capacityResumeFromPredecessor(&capacityResumeAdapter{}, corrupt); got != nil {
		t.Fatalf("corrupt checkpoint produced resume: %#v", got)
	}

	ineligible := predecessor.DeepCopy()
	ineligible.Status.CapacityPark.ResumeEligible = false
	if got := capacityResumeFromPredecessor(&capacityResumeAdapter{}, ineligible); got != nil {
		t.Fatalf("ineligible park produced resume: %#v", got)
	}

	unsettled := predecessor.DeepCopy()
	unsettled.Status.CapacityPark.State = courierv1alpha1.CapacityParkSettling
	if got := capacityResumeFromPredecessor(&capacityResumeAdapter{}, unsettled); got != nil {
		t.Fatalf("unsettled park produced resume: %#v", got)
	}
}

type contributionGoalAdapter struct {
	testAdapter
	goal string
}

func (a *contributionGoalAdapter) WorkIdentity(id string) string { return "work/" + id }
func (a *contributionGoalAdapter) ContributionExecution(run *courierv1alpha1.CoderRun) (ContributionExecution, error) {
	return ContributionExecution{Goal: a.goal, BaseRef: "main"}, nil
}

func TestCapacityResumeGoalDigestBindsContributeObjective(t *testing.T) {
	predecessor := settledCapacityPredecessor()
	predecessor.Spec.Mode = courierv1alpha1.ModeContribute
	predecessor.Spec.WorkRepo = "acme/fork"
	first := capacityResumeFromPredecessor(&contributionGoalAdapter{goal: "objective A"}, predecessor)
	second := capacityResumeFromPredecessor(&contributionGoalAdapter{goal: "objective B"}, predecessor)
	if first == nil || second == nil {
		t.Fatalf("contribute predecessors produced resume = %#v / %#v", first, second)
	}
	if first.GoalDigest == second.GoalDigest {
		t.Fatalf("goal digests collide across objectives: %s", first.GoalDigest)
	}
	if first.GoalDigest != CapacityResumeGoalDigest(predecessor.Spec, predecessor.Status.Branch, "objective A") {
		t.Fatalf("goal digest = %s, want the objective-bound digest", first.GoalDigest)
	}
	if got := capacityResumeFromPredecessor(&capacityResumeAdapter{}, predecessor); got != nil {
		t.Fatalf("contribute predecessor without a contribution provider produced resume: %#v", got)
	}
}

func TestRunnerCarriesResumeCheckpointIntoSuccessorSpec(t *testing.T) {
	ctx := context.Background()
	predecessor := settledCapacityPredecessor()
	kube := newTestClient(t, testLane(), predecessor)
	adapter := &capacityResumeAdapter{testAdapter: testAdapter{items: []WorkItem{{
		ID: "issue-1", Mode: string(courierv1alpha1.ModeResolveIssue), Repo: "acme/widgets", Ref: 1,
	}}}}
	runner := NewRunner(kube, adapter, RunnerConfig{Source: "dispatch", LaneProfile: "local", Namespace: "courier"})
	if err := runner.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	var runs courierv1alpha1.CoderRunList
	if err := kube.List(ctx, &runs, client.InNamespace("courier")); err != nil {
		t.Fatal(err)
	}
	var successor *courierv1alpha1.CoderRun
	for i := range runs.Items {
		if runs.Items[i].Name != predecessor.Name {
			successor = &runs.Items[i]
		}
	}
	if successor == nil || successor.Spec.Resume == nil {
		t.Fatalf("successor = %#v", successor)
	}
	if successor.Spec.Resume.PredecessorUID != "predecessor-uid" ||
		successor.Spec.Resume.CheckpointDigest != courierv1alpha1.CheckpointDigest(predecessor.Status.Checkpoint) ||
		successor.Spec.Resume.Branch != predecessor.Status.Branch {
		t.Fatalf("successor resume = %#v", successor.Spec.Resume)
	}
}
