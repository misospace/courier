package main

import (
	"strings"
	"testing"
)

// The fix-pr follow-up summary (#1150): the coordinator posts one summary
// comment on the existing pull request after its local validation and before
// it creates the fix commit and pushes.

func TestApplyFixPRFollowUpGoalStatesTheOrderAndTheContent(t *testing.T) {
	got := applyFixPRFollowUpGoal("Take over PR #7.", "fix-pr")
	if !strings.HasPrefix(got, "Take over PR #7.\n\n") {
		t.Fatalf("the instruction must follow the goal it extends: %q", got)
	}
	instruction := strings.TrimPrefix(got, "Take over PR #7.\n\n")
	if instruction != fixPRFollowUpContract {
		t.Fatalf("appended instruction = %q, want the follow-up contract %q", instruction, fixPRFollowUpContract)
	}
	for _, want := range []string{
		// The order: validate, then post the summary, then commit, then push.
		"run the relevant local validation first, then post the summary, then create the fix commit, then push",
		// What the summary carries.
		"names the head the round started from and the review findings it addresses",
		"describes the changes it prepared",
		"reports the local validation it completed",
		// What the summary must not claim.
		"claims nothing about a commit that does not exist yet, about the publication, about CI, or about a review result",
		// The round that already committed locally.
		"post the summary before the push and never rewrite history to reorder them",
		// Retry safety.
		"Post one summary per round and never a duplicate",
		"keep the prepared work and report that failure",
		"the summary comment is never proof that the work was published",
		// The write travels through the configured forge capability.
		"through the configured forge capability",
	} {
		if !strings.Contains(instruction, want) {
			t.Errorf("instruction omits %q: %q", want, instruction)
		}
	}
}

func TestApplyFixPRFollowUpGoalLeavesOtherModesUnchanged(t *testing.T) {
	for _, mode := range []string{"resolve-issue", "contribute", "rebase"} {
		goal := "Open a PR to address issue #7."
		if got := applyFixPRFollowUpGoal(goal, mode); got != goal {
			t.Fatalf("%s goal changed: %q", mode, got)
		}
	}
}

func TestApplyFixPRFollowUpGoalIsIdempotent(t *testing.T) {
	once := applyFixPRFollowUpGoal("Take over PR #7.", "fix-pr")
	twice := applyFixPRFollowUpGoal(once, "fix-pr")
	if twice != once {
		t.Fatalf("a repeated composition added the instruction twice: %q", twice)
	}
}

func TestApplyFixPRFollowUpGoalKeepsAnEmptyGoalEmpty(t *testing.T) {
	if got := applyFixPRFollowUpGoal("   ", "fix-pr"); got != "   " {
		t.Fatalf("an empty goal became %q", got)
	}
}
