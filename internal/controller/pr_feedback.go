package controller

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/misospace/courier/internal/forge"
	courierlog "github.com/misospace/courier/internal/log"
)

// PRFeedbackVerdict is the classified review-feedback state of one pull
// request head. The verdict decides whether a declared no-change fix-pr
// attempt may settle or must keep waiting (#1025): only a positive
// "resolved" reading of authoritative forge state may settle, and every
// other answer — unresolved feedback, a failed read, or no resolver at
// all — fails closed to the recoverable wait.
type PRFeedbackVerdict string

const (
	// PRFeedbackUnresolved means the forge reports a changes-requested
	// review on the observed head (or a review whose commit cannot be
	// pinned to it): queued feedback still needs work, so the attempt
	// must not settle and the work item stays re-offerable.
	PRFeedbackUnresolved PRFeedbackVerdict = "unresolved"
	// PRFeedbackResolved means the forge reports no changes-requested
	// review on the observed head: every change request is stale against
	// an older commit, or none exists. The queued feedback is resolved
	// without a push, so a declared no-change attempt may settle.
	PRFeedbackResolved PRFeedbackVerdict = "resolved"
)

// PRFeedbackEvidence carries one classified reading. Evidence is bounded
// operator-facing text rendered only from trusted forge fields — the head
// identity and review counts — never from review or comment bodies. It rides
// the source's already-addressed settlement so the record names the evidence
// behind it, and it never decides anything by itself: only Verdict
// participates in a settlement decision.
type PRFeedbackEvidence struct {
	Verdict  PRFeedbackVerdict
	Evidence string
}

// PRFeedbackResolver reads the review state of one pull request through the
// configured forge capability — never a forge-specific CLI — and classifies
// whether queued review feedback is unresolved on headSHA. The read is the
// registry-selected provider's list-reviews capability for the repository
// hosting the pull request, so an enterprise registration's reads never
// leave for another destination.
//
// An error — an unsupported capability, a failed read, or an incomplete
// listing — means the evidence is incomplete, and the caller must fail
// closed to the recoverable wait rather than infer a verdict.
type PRFeedbackResolver interface {
	PRFeedback(ctx context.Context, repo string, number int, headSHA string) (PRFeedbackEvidence, error)
}

// PRFeedbackResolverFunc adapts a function to PRFeedbackResolver.
type PRFeedbackResolverFunc func(context.Context, string, int, string) (PRFeedbackEvidence, error)

func (f PRFeedbackResolverFunc) PRFeedback(ctx context.Context, repo string, number int, headSHA string) (PRFeedbackEvidence, error) {
	return f(ctx, repo, number, headSHA)
}

// prFeedbackEvidenceMax bounds one evidence string. The bound is well below
// the source's own cap so a bounded reading can never be refused as
// oversized downstream.
const prFeedbackEvidenceMax = 500

var prFeedbackRedactor = courierlog.NewRedactor()

// ClassifyPRFeedback is the single classification rule a PRFeedbackResolver
// applies to one head's review listing:
//
//   - a changes-requested review pinned to headSHA is unresolved feedback;
//   - a changes-requested review whose commit the forge does not report is
//     unresolved too — staleness cannot be proven, so it fails closed;
//   - a changes-requested review pinned to an older commit is stale against
//     the observed head and never blocks;
//   - with no changes-requested review on headSHA the feedback is resolved.
//
// Only the structured review state and commit identity participate; review
// and comment bodies never decide, the same rule the check observation
// applies. The returned evidence is bounded and rendered only from trusted
// fields.
func ClassifyPRFeedback(reviews []forge.Review, headSHA string) (PRFeedbackVerdict, string) {
	headSHA = strings.TrimSpace(headSHA)
	onHead := 0
	onOlder := 0
	for _, review := range reviews {
		if !strings.EqualFold(strings.TrimSpace(review.State), "changes_requested") {
			continue
		}
		commit := strings.TrimSpace(review.CommitSHA)
		if headSHA == "" || commit == "" || commit == headSHA {
			// An empty observed head or an unreported review commit cannot
			// prove staleness, so the review fails closed as unresolved.
			onHead++
			continue
		}
		onOlder++
	}
	verdict := PRFeedbackResolved
	if onHead > 0 {
		verdict = PRFeedbackUnresolved
	}
	return verdict, prFeedbackEvidenceText(verdict, headSHA, len(reviews), onHead, onOlder)
}

func prFeedbackEvidenceText(verdict PRFeedbackVerdict, headSHA string, total int, onHead int, onOlder int) string {
	var text string
	if verdict == PRFeedbackUnresolved {
		text = fmt.Sprintf("forge list-reviews: %d changes-requested review(s) on head %s; %d review(s) observed", onHead, headSHA, total)
	} else {
		text = fmt.Sprintf("forge list-reviews: no changes-requested review on head %s; %d review(s) observed; %d changes-requested on older commits are stale", headSHA, total, onOlder)
	}
	return boundPRFeedbackEvidence(prFeedbackRedactor.Redact(strings.TrimSpace(text)))
}

// boundPRFeedbackEvidence truncates free text to at most prFeedbackEvidenceMax
// bytes, cutting on a rune boundary so a multi-byte value never arrives
// mangled (the same convention the dispatch external-wait evidence sets).
func boundPRFeedbackEvidence(text string) string {
	if len(text) <= prFeedbackEvidenceMax {
		return text
	}
	max := prFeedbackEvidenceMax
	for max > 0 && !utf8.RuneStart(text[max]) {
		max--
	}
	return text[:max]
}
