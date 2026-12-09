package controller

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/misospace/courier/internal/forge"
	courierlog "github.com/misospace/courier/internal/log"
)

// PRFeedbackVerdict is the classified review state of one pull request head.
// The verdict decides whether a declared no-change fix-pr attempt may settle
// (#1025): only a positive "resolved" reading of authoritative forge state
// may settle, and every other answer — unresolved feedback, an unknown
// state, a failed read, or no resolver at all — fails closed to the
// recoverable wait.
type PRFeedbackVerdict string

const (
	// PRFeedbackUnresolved means a reviewer's current decision still
	// requests changes: the queued feedback stands, so the attempt must not
	// settle and the work item stays re-offerable. The commit a review was
	// submitted against never retires its request — a different commit is
	// not proof a human request was addressed.
	PRFeedbackUnresolved PRFeedbackVerdict = "unresolved"
	// PRFeedbackResolved means the review state positively records human
	// review acceptance on the observed head: at least one reviewer's
	// current decision is an approval attributable to a human, and no
	// reviewer's current decision requests changes. Absence of a
	// changes-requested review proves nothing on its own; only an accepted
	// decision settles.
	PRFeedbackResolved PRFeedbackVerdict = "resolved"
	// PRFeedbackUnknown means the reading carries no established review
	// decision — comment-only reviews, no reviews, an approval that cannot
	// be attributed to a human reviewer, a review order the forge does not
	// report, or review vocabulary the classifier does not recognize. It
	// fails closed to the recoverable wait: uncertainty is never recorded
	// as resolution.
	PRFeedbackUnknown PRFeedbackVerdict = "unknown"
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
// the queued review feedback for headSHA. The read is the registry-selected
// provider's list-reviews capability for the repository hosting the pull
// request, so an enterprise registration's reads never leave for another
// destination.
//
// An error means the evidence is incomplete and the caller must fail closed
// to the recoverable wait rather than infer a verdict: an unsupported
// capability, a failed read, a listing that hit its page cap (reviews
// beyond the cap were never seen), or a head that is no longer current at
// decision time (the reading would certify stale evidence). A verdict of
// Unknown is a reading, not an error: the state was seen and decides
// nothing.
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

// reviewerDecision is one reviewer's current review decision: the latest
// decision-state review the listing reports for that author.
type reviewerDecision struct {
	state string
	at    string
	seq   int
}

// ClassifyPRFeedback is the single classification rule a PRFeedbackResolver
// applies to one complete review listing. Each reviewer's current decision
// is their latest changes-requested or approved review; COMMENTED,
// DISMISSED, and PENDING reviews never change a decision, matching GitHub's
// own review-decision semantics. A listing's review commit identity does not
// participate: a review pinned to another commit is not proven stale, and a
// newer commit is not proof a request was addressed.
//
//   - any reviewer whose current decision requests changes is unresolved;
//   - otherwise a human approval with no outstanding change request is
//     resolved — the positive review-state record that queued feedback was
//     accepted without a push;
//   - anything else — no decision, an approval attributable only to a
//     forge bot or an anonymous author, reviews the forge does not order,
//     or a review state outside the known vocabulary — is unknown.
//
// Only the structured review state, author identity, and submission order
// decide; review and comment bodies never do. The returned evidence is
// bounded and rendered only from trusted fields.
func ClassifyPRFeedback(reviews []forge.Review, headSHA string) (PRFeedbackVerdict, string) {
	headSHA = strings.TrimSpace(headSHA)
	total := len(reviews)
	decisions := map[string]reviewerDecision{}
	var unrecognized, unordered bool
	for i, review := range reviews {
		state := strings.ToLower(strings.TrimSpace(review.State))
		switch state {
		case "changes_requested", "approved":
		case "commented", "dismissed", "pending":
			continue
		default:
			// Review vocabulary the classifier does not know must not be
			// read as neutral: it could be a request for changes.
			unrecognized = true
			continue
		}
		author := strings.TrimSpace(review.Author)
		at := strings.TrimSpace(review.SubmittedAt)
		current, seen := decisions[author]
		if !seen {
			decisions[author] = reviewerDecision{state: state, at: at, seq: i}
			continue
		}
		if current.at == "" || at == "" {
			// A decision the forge does not time cannot be ordered against
			// another decision from the same reviewer.
			unordered = true
			continue
		}
		if at > current.at || (at == current.at && i > current.seq) {
			decisions[author] = reviewerDecision{state: state, at: at, seq: i}
		}
	}
	blocking, approving, unattributed := 0, 0, 0
	for author, decision := range decisions {
		switch decision.state {
		case "changes_requested":
			blocking++
		case "approved":
			// Human review authority settles: a forge bot or an anonymous
			// author never stands in for it.
			if author == "" || strings.HasSuffix(strings.ToLower(author), "[bot]") {
				unattributed++
			} else {
				approving++
			}
		}
	}
	switch {
	case unordered || unrecognized:
		// The reading itself is indeterminate: an order the forge does not
		// report or a state outside the known vocabulary can neither settle
		// nor block, and uncertainty is never recorded as resolution.
		reason := "review decision order unreported"
		if unrecognized {
			reason = "unrecognized review state"
		}
		return PRFeedbackUnknown, prFeedbackEvidenceUnknownText(headSHA, total, reason)
	case blocking > 0:
		return PRFeedbackUnresolved, prFeedbackEvidenceText(PRFeedbackUnresolved, headSHA, total, blocking, approving)
	case approving == 0:
		reason := "no review decision"
		if unattributed > 0 {
			reason = "approval not attributable to a human reviewer"
		} else if total == 0 {
			reason = "no reviews"
		}
		return PRFeedbackUnknown, prFeedbackEvidenceUnknownText(headSHA, total, reason)
	default:
		return PRFeedbackResolved, prFeedbackEvidenceText(PRFeedbackResolved, headSHA, total, blocking, approving)
	}
}

func prFeedbackEvidenceText(verdict PRFeedbackVerdict, headSHA string, total int, blocking int, approving int) string {
	var text string
	if verdict == PRFeedbackUnresolved {
		text = fmt.Sprintf("forge list-reviews: %d reviewer(s) hold a changes-requested decision on head %s; %d review(s) observed", blocking, headSHA, total)
	} else {
		text = fmt.Sprintf("forge list-reviews: %d human approval(s) and no outstanding changes-requested decision on head %s; %d review(s) observed", approving, headSHA, total)
	}
	return boundPRFeedbackEvidence(prFeedbackRedactor.Redact(strings.TrimSpace(text)))
}

func prFeedbackEvidenceUnknownText(headSHA string, total int, reason string) string {
	text := fmt.Sprintf("forge list-reviews: %s on head %s; %d review(s) observed; only an approved review decision settles resolution", reason, headSHA, total)
	return boundPRFeedbackEvidence(prFeedbackRedactor.Redact(text))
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
