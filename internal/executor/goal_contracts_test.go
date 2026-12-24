package executor

import (
	"strings"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// The #1155 goal contracts: the coordinator reads the requirements it was
// given before it writes code, works the review's findings one by one, and
// reads its own diff the way a reviewer would. Each contract belongs to a
// bounded set of modes, so these tests pin the mode scoping as well as the
// wording.

// contractGoal renders the coordinator goal for a mode so the contract tests
// assert against the text the coordinator actually receives.
func contractGoal(t *testing.T, mode courierv1alpha1.Mode) string {
	t.Helper()
	run := &courierv1alpha1.CoderRun{
		Spec: courierv1alpha1.CoderRunSpec{
			Mode: mode,
			Repo: "acme/widgets",
			Ref:  7,
		},
	}
	var (
		goal string
		err  error
	)
	if mode == courierv1alpha1.ModeContribute {
		run.Spec.Ref = 0
		goal, err = GoalWithContribution(run, ContributionExecution{Goal: "Add a retry helper", BaseRef: "main"})
	} else {
		goal, err = Goal(run)
	}
	if err != nil {
		t.Fatalf("Goal(%s) error = %v", mode, err)
	}
	return goal
}

// assertContractOnce fails unless the contract appears exactly once, so a
// goal cannot carry the same guidance twice.
func assertContractOnce(t *testing.T, goal, contract string) {
	t.Helper()
	if got := strings.Count(goal, contract); got != 1 {
		t.Fatalf("goal carries the contract %d times, want exactly once:\n%q", got, goal)
	}
}

// TestRequirementsContractScopesToAuthoringModes pins that the requirements
// contract reaches the two modes that author a change from an issue and from
// an admitted objective. The fix-pr mode takes over an existing pull request
// and has no issue acceptance criteria to read, so it must not carry the
// contract.
func TestRequirementsContractScopesToAuthoringModes(t *testing.T) {
	resolve := contractGoal(t, courierv1alpha1.ModeResolveIssue)
	if !strings.Contains(resolve, requirementsContract) {
		t.Fatalf("resolve-issue goal omits the requirements contract:\n%q", resolve)
	}
	contribute := contractGoal(t, courierv1alpha1.ModeContribute)
	if !strings.Contains(contribute, requirementsContract) {
		t.Fatalf("contribute goal omits the requirements contract:\n%q", contribute)
	}
	fix := contractGoal(t, courierv1alpha1.ModeFixPR)
	if strings.Contains(fix, requirementsContract) {
		t.Fatalf("fix-pr goal carries the requirements contract:\n%q", fix)
	}
}

// TestRemediationContractScopesToFixPR pins that the remediation contract
// belongs to the fix-pr mode alone: findings arrive as review feedback on a
// pull request, so the resolve-issue and contribute goals must not tell the
// coordinator to work findings it was never given.
func TestRemediationContractScopesToFixPR(t *testing.T) {
	fix := contractGoal(t, courierv1alpha1.ModeFixPR)
	if !strings.Contains(fix, remediationContract) {
		t.Fatalf("fix-pr goal omits the remediation contract:\n%q", fix)
	}
	resolve := contractGoal(t, courierv1alpha1.ModeResolveIssue)
	if strings.Contains(resolve, remediationContract) {
		t.Fatalf("resolve-issue goal carries the remediation contract:\n%q", resolve)
	}
	contribute := contractGoal(t, courierv1alpha1.ModeContribute)
	if strings.Contains(contribute, remediationContract) {
		t.Fatalf("contribute goal carries the remediation contract:\n%q", contribute)
	}
}

// TestFixPRRemediationContractSurvivesWithoutReviewHandoff pins that the
// remediation guidance is not gated on a machine-readable handoff: findings
// also arrive as ordinary review prose, so a fix-pr goal without a handoff
// must carry the same contract a handoff-bearing goal carries.
func TestFixPRRemediationContractSurvivesWithoutReviewHandoff(t *testing.T) {
	invocation, err := NewInvocationWithReviewHandoff(handoffTestRun(courierv1alpha1.ModeFixPR), handoffTestLane(), "/workspace", ContributionExecution{}, "")
	if err != nil {
		t.Fatalf("build invocation without a review handoff: %v", err)
	}
	if !strings.Contains(invocation.Goal, remediationContract) {
		t.Fatalf("fix-pr goal without a handoff omits the remediation contract:\n%q", invocation.Goal)
	}
	plain := contractGoal(t, courierv1alpha1.ModeFixPR)
	if !strings.Contains(plain, remediationContract) {
		t.Fatalf("plain fix-pr goal omits the remediation contract:\n%q", plain)
	}
}

// TestSelfReviewContractScopesToAuthoringModes pins that every mode that
// authors code carries the self-review contract, and that the rebase mode
// does not: a rebase run is trusted deterministic execution, so a coordinator
// that reviews its own diff there would be reviewing work it never wrote.
func TestSelfReviewContractScopesToAuthoringModes(t *testing.T) {
	resolve := contractGoal(t, courierv1alpha1.ModeResolveIssue)
	if !strings.Contains(resolve, selfReviewContract) {
		t.Fatalf("resolve-issue goal omits the self-review contract:\n%q", resolve)
	}
	fix := contractGoal(t, courierv1alpha1.ModeFixPR)
	if !strings.Contains(fix, selfReviewContract) {
		t.Fatalf("fix-pr goal omits the self-review contract:\n%q", fix)
	}
	contribute := contractGoal(t, courierv1alpha1.ModeContribute)
	if !strings.Contains(contribute, selfReviewContract) {
		t.Fatalf("contribute goal omits the self-review contract:\n%q", contribute)
	}
	rebase := contractGoal(t, courierv1alpha1.ModeRebase)
	if strings.Contains(rebase, selfReviewContract) {
		t.Fatalf("rebase goal carries the self-review contract:\n%q", rebase)
	}
}

// TestFixPRGoalCarriesRemediationFragments pins the three sentences the
// remediation contract is built from, so rewording the contract cannot drop
// one of the obligations the review loop depends on.
func TestFixPRGoalCarriesRemediationFragments(t *testing.T) {
	goal := contractGoal(t, courierv1alpha1.ModeFixPR)
	for _, fragment := range []string{
		"resolve every blocker and major finding",
		"handle minor findings per repository policy",
		"verify each finding against the current head",
	} {
		if !strings.Contains(goal, fragment) {
			t.Fatalf("fix-pr goal omits the remediation fragment %q:\n%q", fragment, goal)
		}
	}
}

// TestGoalContractsNeverNameForgeCLI pins that the new sentences stay
// forge-neutral: the coordinator reaches the forge through the configured
// capability, so a contract naming a forge's own CLI would bind the goal to
// one forge.
func TestGoalContractsNeverNameForgeCLI(t *testing.T) {
	for _, mode := range []courierv1alpha1.Mode{
		courierv1alpha1.ModeResolveIssue,
		courierv1alpha1.ModeFixPR,
		courierv1alpha1.ModeContribute,
		courierv1alpha1.ModeRebase,
	} {
		goal := contractGoal(t, mode)
		if forgeCLINames.MatchString(goal) {
			t.Fatalf("%s goal references a forge-specific CLI:\n%q", mode, goal)
		}
	}
}

// TestGoalContractsAppearExactlyOnce pins that no goal carries the same
// contract twice: duplicated guidance wastes context and reads as two
// separate obligations. The handoff-bearing fix-pr goal is included because
// the handoff block must not repeat the remediation wording.
func TestGoalContractsAppearExactlyOnce(t *testing.T) {
	resolve := contractGoal(t, courierv1alpha1.ModeResolveIssue)
	assertContractOnce(t, resolve, requirementsContract)
	assertContractOnce(t, resolve, selfReviewContract)

	fix := contractGoal(t, courierv1alpha1.ModeFixPR)
	assertContractOnce(t, fix, remediationContract)
	assertContractOnce(t, fix, selfReviewContract)

	contribute := contractGoal(t, courierv1alpha1.ModeContribute)
	assertContractOnce(t, contribute, requirementsContract)
	assertContractOnce(t, contribute, selfReviewContract)

	withHandoff, err := NewInvocationWithReviewHandoff(handoffTestRun(courierv1alpha1.ModeFixPR), handoffTestLane(), "/workspace", ContributionExecution{}, handoffPayload)
	if err != nil {
		t.Fatalf("build invocation with a review handoff: %v", err)
	}
	assertContractOnce(t, withHandoff.Goal, remediationContract)
	assertContractOnce(t, withHandoff.Goal, selfReviewContract)
}
