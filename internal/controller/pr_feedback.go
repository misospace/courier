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
// state, a failed read, or no resolver at all — ends the run as an
// operational failure or no progress returned for repair, never a human park
// (#1225): uncertainty is never recorded as resolution. The one exception is
// the answered-questions verdict (#1118): a comment-only round the run's
// author answered takes the run's one bounded reviewer follow-up before any
// ending, and it still never settles on its own.
type PRFeedbackVerdict string

const (
	// PRFeedbackUnresolved means a reviewer's current decision still
	// requests changes: the queued feedback stands, so the attempt must not
	// settle and the run reports the feedback as unresolved work returned
	// for repair (#1225). The commit a review was submitted against never
	// retires its request — a different commit is not proof a human request
	// was addressed.
	PRFeedbackUnresolved PRFeedbackVerdict = "unresolved"
	// PRFeedbackResolved means the review state positively records review
	// acceptance of the observed head: at least one reviewer's current
	// decision is an approval attributable to a human reviewer — a non-bot
	// account the forge attributes to a repository relationship — or listed
	// by the deployment's opt-in trusted reviewer policy for the repository
	// or under its global posture for every repository under one exact owner
	// scope on one exact forge registration (#1117/#1180), and
	// independent of the pull request's author — and submitted against the
	// observed head, no reviewer's current decision requests changes, and no
	// review or comment is more recent than that approval apart from the run's
	// own verified reviewer follow-up notice (#1206).
	// Absence of a changes-requested review proves nothing on its own; an
	// approval against another commit does not certify this head; only an
	// accepted, head-correlated decision with no newer feedback settles.
	PRFeedbackResolved PRFeedbackVerdict = "resolved"
	// PRFeedbackUnknown means the reading carries no established, current
	// review acceptance of the observed head — comment-only or decisionless,
	// an approval not attributable to a human or not submitted against the
	// observed head, review or comment activity newer than the last head
	// approval that is not the run's own verified reviewer follow-up notice
	// (#1206), a review order the forge does not report, or review vocabulary
	// the classifier does not recognize. The attempt ends as no progress
	// returned for repair (#1225): uncertainty is never recorded as resolution
	// or as a human park.
	PRFeedbackUnknown PRFeedbackVerdict = "unknown"
	// PRFeedbackAnsweredQuestions means the comment-only shape of #1118: a
	// reviewer left questions as comment-only feedback (a COMMENTED review),
	// and the pull request's forge-reported author then commented after that
	// review without a push, on the observed head. It is not a resolution — no
	// review acceptance exists — and it never settles the already-addressed
	// gate; it routes the declared no-change settlement to its one bounded
	// reviewer follow-up instead of ending the answered round directly.
	// An unanswered round, a standing changes-requested decision, and any
	// reading the forge cannot establish stay unknown or unresolved as before.
	PRFeedbackAnsweredQuestions PRFeedbackVerdict = "answered-questions"
)

// PRFeedbackEvidence carries one classified reading. Evidence is bounded
// operator-facing text rendered only from trusted forge fields — the head
// identity and review counts — never from review or comment bodies. It rides
// the source's already-addressed settlement so the record names the evidence
// behind it, and it never decides anything by itself: only Verdict, and on
// an answered-questions reading ReviewerFollowUpPosted, participate in a
// settlement decision.
type PRFeedbackEvidence struct {
	Verdict  PRFeedbackVerdict
	Evidence string
	// ReviewerFollowUpPosted is set only on an answered-questions reading
	// whose round already carries a follow-up notice on the forge. The
	// notice is the durable per-round guard: a fresh run re-reads the world
	// and must not post the same follow-up again, even though the notice
	// itself never counts as an author answer.
	ReviewerFollowUpPosted bool
}

// PRFeedbackResolver reads the review state of one pull request through the
// configured forge capability — never a forge-specific CLI — and classifies
// the queued review feedback for headSHA. The read is the registry-selected
// provider's list-reviews capability for the repository hosting the pull
// request, so an enterprise registration's reads never leave for another
// destination. notices carries the settlement's trusted publication context
// for its own status notices (#1206); the reading applies it to the feedback
// fence and never resolves any of it from the forge itself.
//
// An error means the evidence is incomplete and the caller must fail closed
// rather than infer a verdict: an unsupported
// capability, a failed read, a listing (review, conversation, or inline
// comment) that hit its page cap (entries beyond the cap were never seen), or
// a head that is no longer current at decision time (the reading would certify
// stale evidence). A verdict of Unknown is a reading, not an error: the state
// was seen and decides nothing.
type PRFeedbackResolver interface {
	PRFeedback(ctx context.Context, repo string, number int, headSHA string, notices PRFeedbackNotices) (PRFeedbackEvidence, error)
}

// PRFeedbackResolverFunc adapts a function to PRFeedbackResolver.
type PRFeedbackResolverFunc func(context.Context, string, int, string, PRFeedbackNotices) (PRFeedbackEvidence, error)

func (f PRFeedbackResolverFunc) PRFeedback(ctx context.Context, repo string, number int, headSHA string, notices PRFeedbackNotices) (PRFeedbackEvidence, error) {
	return f(ctx, repo, number, headSHA, notices)
}

// PRFeedbackTrust carries the opt-in trusted reviewer posture for one
// classification (#1117). Policy is the deployment's trust policy —
// repository-scoped listings, plus the global posture (#1180) that trusts a
// login across every repository under one exact owner scope on one exact forge
// registration; Author is the forge-reported login of the pull request's
// author, so a trusted approval can be checked for independence; Registration
// names the forge registration that served the read, empty when the
// deployment loaded no registry — the global posture reaches a repository only
// on its bound registration, so an approval read through another endpoint
// never settles through the posture. The zero value keeps the human-only
// default: no approval settles on trust alone, and a policy never widens trust
// beyond what it lists.
type PRFeedbackTrust struct {
	Policy       *TrustedReviewerPolicy
	Author       string
	Registration string
}

// PRFeedbackNotices carries the settlement's trusted publication context for
// its own status notices (#1206). Every field is evidence the settlement
// holds about writes it or its configured identity made, and the reading
// exempts a comment from the newer-feedback fence only when the comment's
// marker proves every field of this context; an empty or partial context
// exempts nothing, so every newer comment keeps standing as feedback. The
// context is never resolved from the forge listing itself — a marker or a bot
// login read back from the pull request proves nothing on its own.
type PRFeedbackNotices struct {
	// Publisher is the forge login the deployment's configured reviewer
	// follow-up identity posts under (#727/#1118), resolved from the posting
	// credential's own authenticated publisher — never from the read
	// credential, which may authenticate as a different account. An empty
	// value establishes no notice identity, and no comment qualifies.
	Publisher string
	// RunID is the CoderRun name whose declared no-change attempt settles. A
	// notice marker binds its run identity here: a notice belonging to any
	// other run — an earlier attempt at the same pull request, for instance —
	// is never the settlement's own write.
	RunID string
	// Ref is the pull request number under settlement. A notice marker binds
	// its target reference here: a notice posted for another issue or pull
	// request is not the settlement's own write.
	Ref int
	// FollowUpAt is the run's recorded reviewer follow-up generation identity
	// (ReviewerFollowUpRecord.At, rendered RFC3339 UTC), the exact attempt the
	// settlement's one bounded follow-up notice was produced by. A notice
	// marker binds its generation here: a notice from another generation is
	// never this settlement's own.
	FollowUpAt string
	// FollowUpHead is the pull request head the recorded follow-up was posted
	// against (ReviewerFollowUpRecord.HeadSHA). A notice marker binds its head
	// here: a notice published against another head is never exempted on this
	// head's settlement.
	FollowUpHead string
}

// prFeedbackEvidenceMax bounds one evidence string. The bound is well below
// the source's own cap so a bounded reading can never be refused as
// oversized downstream.
const prFeedbackEvidenceMax = 500

var prFeedbackRedactor = courierlog.NewRedactor()

// reviewerDecision is one reviewer's current review decision: the latest
// decision-state review the listing reports for that author, with the commit
// identity it was submitted against and the author association the forge
// reported.
type reviewerDecision struct {
	state       string
	at          string
	seq         int
	commit      string
	association string
}

// ClassifyPRFeedback is the single classification rule a PRFeedbackResolver
// applies to one complete review listing plus the complete conversation and
// inline-comment listings. Each reviewer's current decision is their latest
// changes-requested or approved review; COMMENTED and PENDING reviews never
// change a decision. A DISMISSED review holds none: the forge rewrites a
// dismissed review's own state in place, so a dismissed request is already
// absent from the listing's decisions, and retiring an author's earlier
// decision on a dismissal's strength would hide a standing request the
// dismissal never touched. Only the structured review state, author identity
// and its forge attribution, submission order, review commit, and comment
// timestamps decide; review and comment bodies never do. The one body text
// consulted is Courier's own notice marker, which only ever removes the
// operator's own notice comments from consideration and never grants a shape.
//
//   - any reviewer whose current decision requests changes is unresolved, on
//     any commit — a review request is never retired by a different commit,
//     and a standing request outranks an indeterminate reading: a review
//     state outside the known vocabulary or a decision the forge does not
//     order never masks it;
//   - otherwise an approval submitted against the observed head by a reviewer
//     the forge attributes to a repository relationship, with no reviewer
//     holding a changes-requested decision and no review or comment more
//     recent than that approval, is resolved — the positive, current
//     review-state record that queued feedback was accepted without a push;
//   - a bot can hold a changes-requested decision that blocks a settlement,
//     but it can grant one only under the deployment's opt-in trust policy:
//     an approval from a reviewer the policy lists for this repository
//     (#1117), or under its global posture for every repository under one
//     exact owner scope on the one forge registration the posture is bound
//     to (#1180) — so a same-login account on another endpoint never grants
//     it —
//     stands in for human review authority when it is submitted against the
//     observed head by an account independent of the pull request's author —
//     an approval by the author itself is self-approval, and an author the
//     forge does not report cannot be ruled out, so both fail closed;
//   - anything else — no decision, an approval attributable only to a forge
//     bot the policy does not list, an anonymous author, or an account with
//     no attributed repository relationship, an approval pinned to another
//     commit, feedback newer than the last head approval, reviews the forge
//     does not order, or a review state outside the known vocabulary — is
//     unknown.
//
// Any review or comment newer than the last head approval — bot-authored or
// human — is unaddressed feedback that fails closed: an actionable automated
// review or comment may itself be the trigger for the handed-out item, so
// authorship never certifies it as addressed. The one exception is the run's
// own verified reviewer follow-up notice (#1206), and only that notice: a
// comment the forge attributes to the deployment's configured follow-up
// identity, whose first-line status marker binds it to the reviewer-follow-up
// type and to this settlement's run, repository, pull request, recorded
// follow-up generation, and head, whose body digests to the digest the marker
// carries, and that reports a publication time and an update time with no
// edit after it — is Courier's own write inside the settlement lifecycle, not
// participant feedback, so it never fences a head approval. Every fact is
// required: the marker text is forgeable, a marker bound to another run,
// target, generation, or head belongs to another context, a body that
// digests differently was edited after publication, and a comment the forge
// does not fully time has an edit history nothing can verify. A review is
// never excepted, because a review carries decision semantics, and a
// needs-decision or external-blocker notice, a coverage comment, or any other
// write keeps standing as feedback however it is marked. One comment-only
// state is classified apart (#1118): reviewer questions that the pull
// request's forge-reported author followed with comments, without a push, are
// answered-questions, routing the settlement to its bounded reviewer
// follow-up instead of a direct park. The returned evidence is bounded and
// rendered only from trusted fields.
func ClassifyPRFeedback(repo string, reviews []forge.Review, issueComments, reviewComments []forge.Comment, headSHA string, trust PRFeedbackTrust, notices PRFeedbackNotices) PRFeedbackEvidence {
	headSHA = strings.TrimSpace(headSHA)
	total := len(reviews)
	comments := len(issueComments) + len(reviewComments)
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
		commit := strings.TrimSpace(review.Commit)
		association := strings.TrimSpace(review.AuthorAssociation)
		current, seen := decisions[author]
		if !seen {
			decisions[author] = reviewerDecision{state: state, at: at, seq: i, commit: commit, association: association}
			continue
		}
		if current.at == "" || at == "" {
			// A decision the forge does not time cannot be ordered against
			// another decision from the same reviewer.
			unordered = true
			continue
		}
		if at > current.at || (at == current.at && i > current.seq) {
			decisions[author] = reviewerDecision{state: state, at: at, seq: i, commit: commit, association: association}
		}
	}
	blocking := 0
	headApprovals, otherCommit, unattributed, selfApproval, unreportedAuthor := 0, 0, 0, 0, 0
	latestHeadApproval := ""
	for author, decision := range decisions {
		switch decision.state {
		case "changes_requested":
			blocking++
		case "approved":
			// Human review authority settles; the deployment's opt-in trust
			// policy (#1117) is the only exception: a reviewer it lists for
			// this repository stands in for human authority under the same
			// fences and the independence guard below.
			human := author != "" &&
				!strings.HasSuffix(strings.ToLower(author), "[bot]") &&
				humanReviewAssociation(decision.association)
			if !human && !trust.Policy.Trusts(repo, author, trust.Registration) {
				unattributed++
				continue
			}
			if !human {
				// A trusted reviewer must be independent of the change it
				// accepts: self-approval and an unreported author both fail
				// closed. The guard is author-scoped — it never compares
				// against the deployment's own reviewer identity.
				reportedAuthor := strings.TrimSpace(trust.Author)
				if reportedAuthor == "" {
					unreportedAuthor++
					continue
				}
				if strings.EqualFold(author, reportedAuthor) {
					selfApproval++
					continue
				}
			}
			if decision.at == "" {
				unordered = true
				continue
			}
			// A head-correlated approval is the only one that certifies this
			// head; an approval pinned to another commit proves nothing about
			// the observed head.
			if headSHA == "" || !strings.EqualFold(decision.commit, headSHA) {
				otherCommit++
				continue
			}
			headApprovals++
			if decision.at > latestHeadApproval {
				latestHeadApproval = decision.at
			}
		}
	}
	switch {
	case blocking > 0:
		// A standing changes-requested is a definite reading: it reports
		// unresolved even when the listing also carries an indeterminate
		// state or an unorderable decision, so the operator-facing reason
		// names the request that stands.
		return PRFeedbackEvidence{Verdict: PRFeedbackUnresolved, Evidence: prFeedbackEvidenceText(PRFeedbackUnresolved, headSHA, total, comments, blocking, headApprovals)}
	case unordered || unrecognized:
		// With no changes-requested standing, the reading itself is
		// indeterminate: an order the forge does not report or a state
		// outside the known vocabulary can neither settle nor block, and
		// uncertainty is never recorded as resolution.
		reason := "review decision order unreported"
		if unrecognized {
			reason = "unrecognized review state"
		}
		return PRFeedbackEvidence{Verdict: PRFeedbackUnknown, Evidence: prFeedbackEvidenceUnknownText(headSHA, total, comments, reason)}
	case headApprovals == 0:
		// A purely comment-only round whose questions the pull request's own
		// author answered without a push is the bounded reviewer follow-up
		// shape (#1118): hand it back to the reviewer instead of parking the
		// answered round. Any approval attempt, an unreported author, or a
		// shape the forge cannot establish keeps the unknown verdict.
		if selfApproval == 0 && otherCommit == 0 && unreportedAuthor == 0 && unattributed == 0 {
			if answered, posted := answeredQuestions(reviews, issueComments, reviewComments, trust.Author, headSHA); answered {
				// A prior notice on this round keeps the verdict so a run
				// already holding the wait keeps waiting; only the flag
				// stops a fresh run from posting a second notice.
				return PRFeedbackEvidence{Verdict: PRFeedbackAnsweredQuestions, Evidence: prFeedbackEvidenceAnsweredText(headSHA, total, comments), ReviewerFollowUpPosted: posted}
			}
		}
		reason := "no review decision"
		switch {
		case selfApproval > 0:
			reason = "approval from the pull request's own author"
		case otherCommit > 0:
			reason = "approval not on the observed head"
		case unreportedAuthor > 0:
			reason = "pull request author unreported; trusted approval not verifiable"
		case unattributed > 0:
			reason = "approval not attributable to a human reviewer"
			if trust.Policy.Configured(repo, trust.Registration) {
				reason = "approval from a reviewer not trusted for this repository"
			}
		case total == 0:
			reason = "no reviews"
		}
		return PRFeedbackEvidence{Verdict: PRFeedbackUnknown, Evidence: prFeedbackEvidenceUnknownText(headSHA, total, comments, reason)}
	}
	// A head-correlated approval — human or trusted — is the settlement
	// candidate. Any review or comment activity newer than the last such
	// approval is feedback that approval did not address, so the reading
	// establishes no accepted resolution of the current head.
	newer, timeMissing := hasNewerFeedback(repo, reviews, issueComments, reviewComments, latestHeadApproval, headSHA, notices)
	switch {
	case timeMissing:
		return PRFeedbackEvidence{Verdict: PRFeedbackUnknown, Evidence: prFeedbackEvidenceUnknownText(headSHA, total, comments, "feedback time unreported")}
	case newer:
		return PRFeedbackEvidence{Verdict: PRFeedbackUnknown, Evidence: prFeedbackEvidenceUnknownText(headSHA, total, comments, "feedback after the last head approval")}
	default:
		return PRFeedbackEvidence{Verdict: PRFeedbackResolved, Evidence: prFeedbackEvidenceText(PRFeedbackResolved, headSHA, total, comments, blocking, headApprovals)}
	}
}

// answeredQuestions reports whether the listing carries the #1118 shape: a
// reviewer left questions as comment-only feedback — a COMMENTED review
// correlated to the observed head — and the pull request's forge-reported
// author then published at least one comment after the latest such review. The
// shape decides from structured fields only: review state, forge-reported
// authorship, the review's reported commit, and comment creation times.
//
// Fail-closed boundaries: an unreported pull request author cannot attribute
// the answers; the latest question review authored by the pull request's
// author is a degenerate self-round, not a handed-back question; a COMMENTED
// review the forge does not time cannot be ordered against the rest of the
// listing; a COMMENTED review the forge reports against a commit other than the
// observed head proves nothing about this head — the same head correlation an
// approval must satisfy before it settles — so questions left against an older
// head do not hand a follow-up back on the current one; an answer must be
// created after the question, so editing an older comment never passes it off
// as a later answer; and a Courier notice comment posted under the author's
// identity is the operator's own write, never an answer — its first-line marker
// is the only body text consulted here, and it only ever deducts a comment from
// consideration. alreadyPosted reports a follow-up notice on this round: the
// forge itself is the durable guard across reissues, since a fresh run holds
// no record of the previous run's notice.
func answeredQuestions(reviews []forge.Review, issueComments, reviewComments []forge.Comment, author, headSHA string) (answered, alreadyPosted bool) {
	author = strings.TrimSpace(author)
	headSHA = strings.TrimSpace(headSHA)
	if author == "" || headSHA == "" {
		return false, false
	}
	latestQuestion, latestQuestionAuthor, latestQuestionCommit := "", "", ""
	for _, review := range reviews {
		if strings.ToLower(strings.TrimSpace(review.State)) != "commented" {
			continue
		}
		at := strings.TrimSpace(review.SubmittedAt)
		if at == "" {
			return false, false
		}
		if at > latestQuestion {
			latestQuestion = at
			latestQuestionAuthor = strings.TrimSpace(review.Author)
			latestQuestionCommit = strings.TrimSpace(review.Commit)
		}
	}
	if latestQuestion == "" {
		return false, false
	}
	if strings.EqualFold(latestQuestionAuthor, author) {
		return false, false
	}
	if !strings.EqualFold(latestQuestionCommit, headSHA) {
		return false, false
	}
	for _, set := range [][]forge.Comment{issueComments, reviewComments} {
		for _, comment := range set {
			// The forge notice is the durable per-round guard across
			// reissues: a notice on this round means the follow-up was
			// already posted, whatever run posted it. An untimed notice
			// cannot be ordered, so it suppresses conservatively; a
			// notice at or before the latest question belongs to an
			// earlier round and does not.
			if isReviewerFollowUpNotice(comment.Body) {
				if published := strings.TrimSpace(comment.CreatedAt); published == "" || published > latestQuestion {
					alreadyPosted = true
				}
				continue
			}
			if !strings.EqualFold(strings.TrimSpace(comment.Author), author) {
				continue
			}
			if isCourierNotice(comment.Body) {
				continue
			}
			if published := strings.TrimSpace(comment.CreatedAt); published != "" && published > latestQuestion {
				answered = true
			}
		}
	}
	return answered, alreadyPosted
}

// isReviewerFollowUpNotice reports whether a comment is a Courier
// reviewer-followup notice: the exact marker on its first line.
func isReviewerFollowUpNotice(body string) bool {
	if binding, ok := forge.ParseStatusNoticeBinding(body); ok {
		return binding.Type == forge.StatusNoticeTypeReviewerFollowUp
	}
	// Rounds that received a follow-up before the structured marker existed
	// carry the legacy identity-only marker; it still proves a notice was
	// posted on the round, so the cross-run guard keeps honoring it.
	line, _, _ := strings.Cut(body, "\n")
	return strings.TrimSuffix(line, "\r") == forge.CourierNoticeMarkerPrefix+"reviewer-followup -->"
}

// isCourierNotice reports whether a comment carries Courier's own notice
// marker on its first line. The marker is machine-written identity text, so
// recognizing it never reads model-authored content.
func isCourierNotice(body string) bool {
	line, _, _ := strings.Cut(body, "\n")
	return strings.HasPrefix(strings.TrimSuffix(line, "\r"), forge.CourierNoticeMarkerPrefix)
}

// humanReviewAssociation reports whether a forge-reported author association
// identifies an account with a standing relationship to the repository. Only
// these associations stand in for human review authority; NONE, MANNEQUIN, an
// empty value, or anything the vocabulary does not recognize fails closed.
func humanReviewAssociation(association string) bool {
	switch strings.ToUpper(strings.TrimSpace(association)) {
	case "OWNER", "MEMBER", "COLLABORATOR", "CONTRIBUTOR", "FIRST_TIME_CONTRIBUTOR", "FIRST_TIMER":
		return true
	default:
		return false
	}
}

// hasNewerFeedback reports whether any review (approved, changes-requested, or
// commented) or any comment is more recent than newestApproval, and whether a
// feedback signal carried no timestamp the forge could order. Authorship does
// not gate this fence: a newer automated review or comment may itself be the
// actionable trigger for the handed-out item, so any newer feedback — bot or
// human — fails closed rather than being certified as addressed. The one
// exception is the run's own verified reviewer follow-up notice (#1206): a
// comment passing courierStatusNotice is the settlement's own write inside the
// lifecycle, not participant feedback, and never fences the head approval.
func hasNewerFeedback(repo string, reviews []forge.Review, issueComments, reviewComments []forge.Comment, newestApproval, headSHA string, notices PRFeedbackNotices) (newer, timeMissing bool) {
	noted := func(at string) {
		at = strings.TrimSpace(at)
		if at == "" {
			timeMissing = true
			return
		}
		if at > newestApproval {
			newer = true
		}
	}
	for _, review := range reviews {
		switch strings.ToLower(strings.TrimSpace(review.State)) {
		case "approved", "changes_requested", "commented":
		default:
			continue
		}
		noted(review.SubmittedAt)
	}
	for _, set := range [][]forge.Comment{issueComments, reviewComments} {
		for _, comment := range set {
			if courierStatusNotice(repo, comment, headSHA, notices) {
				continue
			}
			published := strings.TrimSpace(comment.CreatedAt)
			if updated := strings.TrimSpace(comment.UpdatedAt); updated > published {
				published = updated
			}
			noted(published)
		}
	}
	return newer, timeMissing
}

// courierStatusNotice reports whether a comment is this settlement's own
// verified reviewer follow-up notice (#1206): the forge attributes it to the
// deployment's configured follow-up identity, its first-line status marker
// binds it to the reviewer-follow-up type and to every field of the
// settlement's trusted notice context — run, repository, pull request,
// recorded follow-up generation, and the head under settlement — its body
// digests to the digest the marker carries, and the forge reports both a
// publication time and an update time with no edit after publication. Every
// fact is required: the marker text is forgeable and proves nothing alone, a
// marker bound to another run, target, generation, or head belongs to another
// context, a body that digests differently was edited after publication, a
// comment the forge does not fully time has an edit history nothing can
// verify, and a publisher or generation the settlement has not established
// vouches for nothing. Needs-decision and external-blocker notices, coverage
// comments, and every other write stay participant feedback; so does an
// ordinary comment from the publisher's own account, which carries no status
// marker.
func courierStatusNotice(repo string, comment forge.Comment, headSHA string, notices PRFeedbackNotices) bool {
	publisher := strings.TrimSpace(notices.Publisher)
	if publisher == "" || strings.TrimSpace(notices.RunID) == "" || notices.Ref < 1 ||
		strings.TrimSpace(notices.FollowUpAt) == "" || strings.TrimSpace(notices.FollowUpHead) == "" {
		return false
	}
	binding, ok := forge.ParseStatusNoticeBinding(comment.Body)
	if !ok || binding.Type != forge.StatusNoticeTypeReviewerFollowUp {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(comment.Author), publisher) {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(binding.RunID), strings.TrimSpace(notices.RunID)) {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(binding.Repo), strings.TrimSpace(repo)) {
		return false
	}
	if binding.Ref != notices.Ref {
		return false
	}
	head := strings.TrimSpace(headSHA)
	if head == "" || !strings.EqualFold(strings.TrimSpace(binding.Head), head) ||
		!strings.EqualFold(strings.TrimSpace(binding.Head), strings.TrimSpace(notices.FollowUpHead)) {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(binding.At), strings.TrimSpace(notices.FollowUpAt)) {
		return false
	}
	if forge.StatusNoticeBodyDigest(comment.Body) != binding.Digest {
		return false
	}
	published := strings.TrimSpace(comment.CreatedAt)
	updated := strings.TrimSpace(comment.UpdatedAt)
	if published == "" || updated == "" {
		// A comment the forge does not fully time has no verifiable edit
		// history: the unedited rule fails closed rather than proving it.
		return false
	}
	return updated <= published
}

func prFeedbackEvidenceText(verdict PRFeedbackVerdict, headSHA string, total int, comments int, blocking int, approving int) string {
	var text string
	if verdict == PRFeedbackUnresolved {
		text = fmt.Sprintf("forge list-reviews: %d reviewer(s) hold a changes-requested decision on head %s; %d review(s) observed", blocking, headSHA, total)
	} else {
		text = fmt.Sprintf("forge list-reviews: %d approval(s) and no outstanding changes-requested decision on head %s; %d review(s) observed", approving, headSHA, total)
	}
	if comments > 0 {
		text = fmt.Sprintf("%s; %d comment(s) observed", text, comments)
	}
	return boundPRFeedbackEvidence(prFeedbackRedactor.Redact(strings.TrimSpace(text)))
}

func prFeedbackEvidenceUnknownText(headSHA string, total int, comments int, reason string) string {
	text := fmt.Sprintf("forge list-reviews: %s on head %s; %d review(s) observed; only an approved review decision settles resolution", reason, headSHA, total)
	if comments > 0 {
		text = fmt.Sprintf("%s; %d comment(s) observed", text, comments)
	}
	return boundPRFeedbackEvidence(prFeedbackRedactor.Redact(text))
}

func prFeedbackEvidenceAnsweredText(headSHA string, total int, comments int) string {
	text := fmt.Sprintf("forge list-reviews: comment-only reviewer feedback followed by a comment from the pull request's author without a push on head %s; %d review(s) and %d comment(s) observed; a reviewer decision on the questions is pending", headSHA, total, comments)
	return boundPRFeedbackEvidence(prFeedbackRedactor.Redact(text))
}

// boundPRFeedbackEvidence truncates free text to at most prFeedbackEvidenceMax
// bytes, cutting on a rune boundary so a multi-byte value never arrives
// mangled (the same convention the dispatch external-wait evidence sets).
func boundPRFeedbackEvidence(text string) string {
	return boundTextTo(text, prFeedbackEvidenceMax)
}

// boundTextTo truncates text to at most limit bytes, cutting on a rune
// boundary so a multi-byte value never arrives mangled.
func boundTextTo(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	max := limit
	for max > 0 && !utf8.RuneStart(text[max]) {
		max--
	}
	return text[:max]
}
