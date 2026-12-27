package controller

import (
	"context"
	"fmt"
	"strings"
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
// for a reviewer answer before the run parks for an operator (#1118). The
// follow-up is one generation: the bound passes once, the park happens once,
// and no retry loop follows.
const defaultReviewerFollowUpBound = 1 * time.Hour

// ReviewerFollowUpPoster is the optional forge write seam a declared no-change
// fix-pr run uses to hand answered reviewer questions back to the reviewer
// (#1118): it posts the one bounded follow-up notice on the pull request
// through the configured forge comment capability — never a forge-specific
// CLI. The write identity is the deployment's explicitly configured forge
// comment identity, the same one the already-done announcements use (#727); a
// deployment without it has no follow-up channel, and the answered round fails
// closed to the operator park like every other unsettled reading.
type ReviewerFollowUpPoster interface {
	// PostReviewerFollowUp posts the bounded follow-up notice as a comment on
	// the pull request. An error means the notice did not publish: the caller
	// fails closed rather than replaying, because the follow-up is one
	// generation with no retry loop.
	PostReviewerFollowUp(ctx context.Context, repo string, number int, body string) error
}

// ReviewerFollowUpPublisher is the optional identity seam a follow-up poster
// answers with the forge login its notices are attributed to (#1206): the
// posting credential's own authenticated publisher, resolved through the same
// provider that posts the notice. A poster that cannot answer leaves the
// deployment's notice identity unestablished, and no comment is ever exempted
// as Courier's own write.
type ReviewerFollowUpPublisher interface {
	// FollowUpPublisher reports the forge login the poster's credential
	// authenticates as for the repository hosting the run.
	FollowUpPublisher(ctx context.Context, repo string) (string, error)
}

// reviewerFollowUpNoticeMax bounds the follow-up notice. It is larger than
// the evidence bound on purpose: the notice carries the fixed framing plus
// the already-bounded evidence, and a direct pull-request comment has no
// downstream 500-byte constraint to satisfy. The limit keeps the rendered
// text bounded in depth; the body bound reserves the marker's rendered width,
// so the trusted marker always survives and the request is never cut
// mid-word.
const reviewerFollowUpNoticeMax = 1000

// reviewerFollowUpNotice renders the bounded follow-up notice from trusted
// fields only — the notice's structured binding, the classified reading's
// bounded evidence, and the wait bound. The notice's first line is the
// trusted status-notice marker (#1206): it binds the notice to its type, run,
// repository, pull request, head, and producing generation, and carries the
// digest of the body that follows it, so the settlement's reading can prove
// the comment is this run's own unedited follow-up and never participant
// feedback. The claim matches the classifier's evidence: an author comment
// followed the comment-only review, which is not stated as proof the questions
// were answered. Review and comment bodies never reach the notice, and the
// rendered text passes the credential redactor and the notice bound; the
// marker is machine text and stands outside both.
func reviewerFollowUpNotice(binding forge.StatusNoticeBinding, evidence PRFeedbackEvidence, bound time.Duration) string {
	text := fmt.Sprintf("Courier: a comment from this pull request's author followed its comment-only review feedback without a code change. This is the run's one bounded reviewer follow-up: please re-review the open questions against the discussion. %s If no reviewer decision settles or blocks these questions within %s, the run parks for an operator decision.", evidence.Evidence, bound)
	// The digest field's width never varies (64 hex characters), so a probe
	// marker reserves the exact final width for the body bound.
	probe := binding
	probe.Digest = strings.Repeat("0", 64)
	bodyBound := reviewerFollowUpNoticeMax - len(forge.StatusNoticeMarkerLine(probe)) - 1
	if bodyBound < 0 {
		bodyBound = 0
	}
	body := boundTextTo(prFeedbackRedactor.Redact(text), bodyBound)
	binding.Digest = forge.StatusNoticeDigest(body)
	return forge.StatusNoticeMarkerLine(binding) + "\n" + body
}
