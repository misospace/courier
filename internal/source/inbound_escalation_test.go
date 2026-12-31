package source

import (
	"context"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The inbound escalation brief (#1169) is durable run data: the runner copies
// the brief the source delivered with a work item into the run's immutable
// spec, so a relaunched or resumed coordinator — and the claim echo — keep it
// across restarts. An ordinary item materializes with no brief.
func TestRunnerMaterializesTheDeliveredBriefIntoTheRunSpec(t *testing.T) {
	brief := &InboundEscalationBrief{
		Target:                 "design-review-lane",
		DecisionNeeded:         "Which persistence backend should the service use?",
		AlternativesConsidered: []string{"Postgres", "DynamoDB"},
		Evidence:               "the repository documents both",
		WorkCompleted:          "the read path is implemented",
	}
	adapter := &testAdapter{items: []WorkItem{
		{ID: "opaque-brief", Mode: "resolve-issue", Repo: "acme/widgets", Ref: 1, Lane: "source-lane", InboundEscalationBrief: brief},
		{ID: "opaque-plain", Mode: "resolve-issue", Repo: "acme/widgets", Ref: 2, Lane: "source-lane"},
	}}
	kubeClient := newTestClient(t, testLane())
	runner := NewRunner(kubeClient, adapter, RunnerConfig{Source: "dispatch", LaneProfile: "local", Namespace: "courier"})

	if err := runner.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	var runs courierv1alpha1.CoderRunList
	if err := kubeClient.List(context.Background(), &runs, client.InNamespace("courier")); err != nil {
		t.Fatal(err)
	}
	if len(runs.Items) != 2 {
		t.Fatalf("created %d runs, want 2", len(runs.Items))
	}
	for i := range runs.Items {
		run := &runs.Items[i]
		switch run.Spec.WorkItemID {
		case "opaque-brief":
			got := run.Spec.InboundEscalationBrief
			if got == nil {
				t.Fatal("run spec carries no inbound brief, want the delivered one")
			}
			if got.Target != brief.Target || got.DecisionNeeded != brief.DecisionNeeded ||
				got.Evidence != brief.Evidence || got.WorkCompleted != brief.WorkCompleted {
				t.Fatalf("spec brief = %#v, want %#v", got, brief)
			}
			if len(got.AlternativesConsidered) != 2 || got.AlternativesConsidered[0] != "Postgres" {
				t.Fatalf("spec alternatives = %#v", got.AlternativesConsidered)
			}
		case "opaque-plain":
			if run.Spec.InboundEscalationBrief != nil {
				t.Fatalf("ordinary run spec brief = %#v, want none", run.Spec.InboundEscalationBrief)
			}
		default:
			t.Fatalf("unexpected run workItemID = %q", run.Spec.WorkItemID)
		}
	}
}

// TestWorkItemSpecCarriesTheInboundBrief pins the RunSpec copy: the brief
// survives the WorkItem → RunSpec materialization step whole.
func TestWorkItemSpecCarriesTheInboundBrief(t *testing.T) {
	brief := &InboundEscalationBrief{Target: "design-review-lane", DecisionNeeded: "a decision"}
	item := WorkItem{ID: "opaque", Mode: "resolve-issue", Repo: "acme/widgets", Ref: 1, InboundEscalationBrief: brief}
	spec := item.Spec("dispatch")
	if spec.InboundEscalationBrief != brief {
		t.Fatalf("spec brief = %#v, want the item's brief", spec.InboundEscalationBrief)
	}
	plain := WorkItem{ID: "opaque", Mode: "resolve-issue", Repo: "acme/widgets", Ref: 1}
	if plain.Spec("dispatch").InboundEscalationBrief != nil {
		t.Fatal("an item without a brief must produce a spec without one")
	}
}
