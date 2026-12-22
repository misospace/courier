package main

import "strings"

// The fix-pr follow-up summary (#1150). The coordinator posts one summary
// comment on the existing pull request after its local validation and before
// it creates the fix commit and pushes, so the summary describes the round
// the reviewer is about to read. A summary posted after the push describes
// the preceding round instead.
//
// The instruction is composed here because only this path's coordinator can
// act on it: its model holds the run's configured forge capability, and only
// that capability writes the comment. The native control pod's model-facing
// forge surface is read-only, so the shared goal stays identical in both
// paths.
//
// This is a coordinator instruction, not an executor notice: the executor's
// own outcome notices (run_session.go) are published after the run ends and
// never carry this summary.

// fixPRFollowUpContract states the follow-up summary a fix-pr round posts and
// the order it posts it in.
const fixPRFollowUpContract = "Post one follow-up summary comment on this pull request through the configured forge capability when the round prepares changes, and post it before you create the fix commit and push: run the relevant local validation first, then post the summary, then create the fix commit, then push. The summary names the head the round started from and the review findings it addresses, describes the changes it prepared, and reports the local validation it completed; it claims nothing about a commit that does not exist yet, about the publication, about CI, or about a review result. When the round already created its commits, post the summary before the push and never rewrite history to reorder them. Post one summary per round and never a duplicate; when the post, the commit, or the push fails, keep the prepared work and report that failure; the summary comment is never proof that the work was published."

// applyFixPRFollowUpGoal composes the follow-up summary instruction into a
// fix-pr run's goal. Every other mode keeps exactly the goal it had, and so
// does a fix-pr run whose goal already carries the instruction.
func applyFixPRFollowUpGoal(goal, mode string) string {
	if !strings.EqualFold(mode, "fix-pr") {
		return goal
	}
	trimmed := strings.TrimSpace(goal)
	if trimmed == "" || strings.Contains(trimmed, fixPRFollowUpContract) {
		return goal
	}
	return trimmed + "\n\n" + fixPRFollowUpContract
}
