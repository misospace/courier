package main

import (
	"crypto/rand"
	"encoding/hex"
	"strings"
	"sync"

	"github.com/misospace/courier/internal/forge"
)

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

// fixPRSummaryScope names the producer of the follow-up summary's marker line.
const fixPRSummaryScope = "fix-pr-summary"

// fixPRAttemptIdentity is this executor process's identity among its run's
// attempts: one token per process, stable for every retry that resumes the
// same session, and fresh for every pod relaunch that regenerates the round's
// work. It rides the summary marker so a lost attempt's summary is never a
// receipt for a regenerated attempt's different work.
var fixPRAttemptIdentity = sync.OnceValue(func() string {
	nonce := make([]byte, 8)
	if _, err := rand.Read(nonce); err != nil {
		panic("courier-executor: entropy unavailable")
	}
	return hex.EncodeToString(nonce)
})

// fixPRSummaryMarker returns the marker line that identifies one fix-pr
// round's follow-up summary. It rides Courier's own notice marker prefix, so
// a consumer that must not read Courier's writes as participant feedback never
// reads the summary as a reviewer's comment, and the coordinator recognizes
// its own summary when it reconciles an ambiguous post.
//
// The identity is the run that owns the round beside the attempt of this
// executor process that composed the goal, because the reconciliation answers
// one question: has the work this attempt prepares already been summarised? A
// retry that resumes the same session keeps both and therefore recognizes the
// summary it already published, while a regenerated attempt — a pod relaunch
// under the same run, whose re-adopted workspace lost the previous attempt's
// local work — carries a different marker and posts its own summary instead
// of inheriting the lost attempt's description of the round. A run without an
// identity falls back to the head the round started from, which is the only
// stable identity such a round has.
func fixPRSummaryMarker(runID, startHead, attempt string) string {
	identity := markerIdentity(runID)
	if identity == "" {
		identity = shortCommitHead(strings.TrimSpace(startHead))
	}
	if identity == "" {
		return ""
	}
	if attempt = markerIdentity(attempt); attempt != "" {
		identity += ":" + attempt
	}
	return forge.CourierNoticeMarkerPrefix + fixPRSummaryScope + ":" + identity + " -->"
}

// markerIdentity reduces a run identity to the characters a marker line may
// carry. A newline or a comment terminator inside the identity would break
// the marker as a first line, and a marker that is not one first line cannot
// be recognized by the reconciliation that looks for it.
func markerIdentity(runID string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(runID) {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteRune('-')
		}
	}
	return b.String()
}

// fixPRFollowUpContract states the follow-up summary a fix-pr round posts,
// the order it posts it in, the marker that identifies the round's own
// summary so an ambiguous post can be reconciled instead of duplicated, and
// the publisher provenance a marker match needs before it counts as a
// receipt: anyone can quote the marker line, so only a comment the run's own
// publishing identity authored can suppress the summary. The same rules
// govern the first pass and every retry: a verified match suppresses, a
// verified foreign match or no match posts, and anything that cannot be
// verified withholds.
func fixPRFollowUpContract(marker string) string {
	return "Post one follow-up summary comment on this pull request through the configured forge capability when the round prepares changes, and post it before you create the fix commit and push: run the relevant local validation first, then post the summary, then create the fix commit, then push. The summary starts with the marker line " + marker + " as its exact first line, and its body names the head the round started from and the review findings it addresses, describes the changes it prepared, and reports the local validation it completed; it claims nothing about a commit that does not exist yet, about the publication, about CI, or about a review result. Before you post, read this pull request's comments and look for a comment whose first line is that marker line exactly and whose author is the publishing identity your forge credential acts as, resolved through the capability's viewer tool. A verified match means this round's summary already landed, so post nothing and continue with the commit and the push. A marker line carried by any other verified author is not a receipt, because anyone can quote the marker. When no comment carries the marker, or the only matches are verified as somebody else's, post the summary. A marker match whose author you cannot verify, or a listing you could not read completely, settles nothing: on the first pass and on any retry alike, keep the prepared work and report the ambiguity instead of posting, committing, or pushing on it. When a post fails or its response is lost, read the comments again before you retry and apply the same rules to the fresh listing. When the round already created its commits, post the summary before the push and never rewrite history to reorder them. Post one summary per round and never a duplicate; when the post, the commit, or the push fails, keep the prepared work and report that failure; the summary comment is never proof that the work was published."
}

// applyFixPRFollowUpGoal composes the follow-up summary instruction into a
// fix-pr run's goal. Every other mode keeps exactly the goal it had, and so
// does a fix-pr run whose goal already carries the instruction or whose
// round has no marker to carry.
func applyFixPRFollowUpGoal(goal, mode, marker string) string {
	if !strings.EqualFold(mode, "fix-pr") {
		return goal
	}
	trimmed := strings.TrimSpace(goal)
	if trimmed == "" || marker == "" {
		return goal
	}
	contract := fixPRFollowUpContract(marker)
	if strings.Contains(trimmed, contract) {
		return goal
	}
	return trimmed + "\n\n" + contract
}
