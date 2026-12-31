package controller

import (
	"context"
	"fmt"
	"time"

	"github.com/misospace/courier/internal/forge"
)

// reviewerFollowUpRequeueDelay is the slow cadence at which a run holding a
// posted reviewer follow-up (#1118) re-reads the forge review state. The wait
// observes one authoritative reading per wake, never a poll: the bound is
// wall-clock from the recorded follow-up and is checked on every wake, so a
// pending or flapping check set only delays the next decision, never extends
// the wait past its bound.
const reviewerFollowUpRequeueDelay = 5 * time.Minute

// defaultReviewerFollowUpBound is how long a posted reviewer follow-up waits
// for a reviewer answer before the run ends as an operational failure (#1118,
// #1225). The follow-up is one generation: the bound passes once, the ending
// happens once, and no retry loop follows.
const defaultReviewerFollowUpBound = 1 * time.Hour

// ReviewerFollowUpPoster is the optional forge write seam a declared no-change
// fix-pr run uses to hand answered reviewer questions back to the reviewer
// (#1118): it posts the one bounded follow-up notice on the pull request
// through the configured forge comment capability — never a forge-specific
// CLI. The write identity is the deployment's explicitly configured forge
// comment identity, the same one the already-done announcements use (#727); a
// deployment without it has no follow-up channel, and the answered round ends
// as an operational failure like every other unsettled reading (#1225).
type ReviewerFollowUpPoster interface {
	// PostReviewerFollowUp posts the bounded follow-up notice as a comment on
	// the pull request. An error means the notice did not publish: the caller
	// fails closed rather than replaying, because the follow-up is one
	// generation with no retry loop.
	PostReviewerFollowUp(ctx context.Context, repo string, number int, body string) error
}

// reviewerFollowUpNoticeMax bounds the follow-up notice. It is larger than
// the evidence bound on purpose: the notice carries the fixed framing plus
// the already-bounded evidence, and a direct pull-request comment has no
// downstream 500-byte constraint to satisfy. The limit keeps the rendered
// text bounded in depth; the marker, framing plus the evidence bound cannot
// reach it, so the request is never cut mid-word and the marker survives.
const reviewerFollowUpNoticeMax = 1000

// reviewerFollowUpNoticeMarker is the notice's exact first line: Courier's
// own notice marker, so the classifier and any later reader recognize this
// write as the operator's, never as the author answering.
const reviewerFollowUpNoticeMarker = forge.CourierNoticeMarkerPrefix + "reviewer-followup -->"

// reviewerFollowUpNotice renders the bounded follow-up notice from trusted
// fields only — the classified reading's bounded evidence and the wait bound,
// under the notice marker first line. The claim matches the classifier's
// evidence: an author comment followed the comment-only review, which is not
// stated as proof the questions were answered. Review and comment bodies
// never reach the notice, and the rendered text passes the credential
// redactor and the notice bound; the marker is machine text and stands
// outside both.
func reviewerFollowUpNotice(evidence PRFeedbackEvidence, bound time.Duration) string {
	text := fmt.Sprintf("Courier: a comment from this pull request's author followed its comment-only review feedback without a code change. This is the run's one bounded reviewer follow-up: please re-review the open questions against the discussion. %s If no reviewer decision settles or blocks these questions within %s, the run ends as an operational failure and the work returns to the queue for repair.", evidence.Evidence, bound)
	return boundTextTo(reviewerFollowUpNoticeMarker+"\n"+prFeedbackRedactor.Redact(text), reviewerFollowUpNoticeMax)
}
