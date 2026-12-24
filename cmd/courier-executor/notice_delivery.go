package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/broker"
	"github.com/misospace/courier/internal/forge"
	"github.com/misospace/courier/internal/github"
	courierlog "github.com/misospace/courier/internal/log"
)

// Human-attention notices (a needs-decision question or an external-blocker
// explanation) are delivered through the configured forge capability seam —
// never a forge-specific CLI — and their delivery is recorded apart from the
// run's work outcome (#942). Their first-line marker prefix is
// forge.CourierNoticeMarkerPrefix, shared with consumers that must recognize
// Courier's own writes.

// errNoticeCapabilityUnavailable marks a pre-submit refusal: the forge write
// capability was not offered, so nothing left the process.
var errNoticeCapabilityUnavailable = errors.New("forge comment capability unavailable")

// maxNoticeReasonBytes bounds the non-durable event reason so a forge or
// transport message can never be recorded unbounded.
const maxNoticeReasonBytes = 256

// computeNoticeID is the deterministic notice identity scoped to run, pod
// incarnation, outcome scope, and intended issue/PR. A retry inside one
// incarnation recomputes the same identity, so reconciliation recognizes it and
// never duplicates; a different outcome, target, or incarnation is a genuinely
// different notice.
func computeNoticeID(runID, incarnation, scope, repo string, ref int) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{runID, incarnation, scope, repo, strconv.Itoa(ref)}, "\x00")))
	return hex.EncodeToString(sum[:])
}

// noticeMarkerLine is the non-secret identity marker carried in the notice body
// so an authoritative re-read recognizes this exact notice. It is never model
// text and never a secret, so it survives redaction unchanged.
func noticeMarkerLine(identity string) string {
	return forge.CourierNoticeMarkerPrefix + identity + " -->"
}

// forgeProvider resolves the configured forge capability seam for a run write.
// Every forge read and write goes through the returned forge.Provider, never
// through a forge-specific client method directly.
func (r reporter) forgeProvider() (*github.Provider, error) {
	client, err := github.NewClient(r.cfg.GitHubAPIBase, r.cfg.GitHubToken)
	if err != nil {
		return nil, err
	}
	return github.NewProvider(forge.ProviderConfig{Name: "github", Endpoint: r.cfg.GitHubAPIBase}, client), nil
}

// postOutcomeNotice delivers a terminal decision or external-blocker notice and
// returns the bounded delivery receipt kept separate from the run's ending
// (#942). The NeedsHuman outcome the caller returns stands on the declaration
// alone: a delivered notice never makes work succeed, and a failed or unknown
// delivery never reclassifies it.
func (r reporter) postOutcomeNotice(ctx context.Context, body, outcome string) *courierv1alpha1.NoticeDelivery {
	return r.deliverNotice(ctx, body, outcome, true)
}

// postOutcomeComment posts the criterion-coverage handoff comment, a separate
// publication that restates validator-derived verdict data rather than a
// declared-outcome claim. It routes through the same forge seam but never
// reconciles (it is not a decision notice) and keeps the legacy best-effort
// contract: a forge failure never blocks the handoff.
func (r reporter) postOutcomeComment(ctx context.Context, body string) {
	r.deliverNotice(ctx, body, "coverage", false)
}

// deliverNotice writes one notice through the forge capability and records its
// delivery state. When reconcile is set it first reads authoritative existing
// comments so a notice that already landed is never duplicated, and any read
// that cannot rule out an earlier delivery withholds the write as unknown: an
// unread, truncated, or unattributable world is never proof of absence, so
// submitting anyway is the blind retry the reconciliation contract forbids
// (#942). A listing capability a reconciliation-required notice cannot read
// through withholds the write as not attempted. A success is only ever claimed
// from a forge response or an observed existing notice; a lost response or a
// transient forge failure is unknown, never proof of failure, and never
// triggers a blind retry. It is best-effort for the run's ending: the receipt
// travels on the durable handoff while the ending stands on its own.
func (r reporter) deliverNotice(ctx context.Context, body, scope string, reconcile bool) *courierv1alpha1.NoticeDelivery {
	identity := computeNoticeID(r.cfg.RunID, r.cfg.PodUID, scope, r.cfg.Repo, r.cfg.Ref)
	delivery := &courierv1alpha1.NoticeDelivery{State: courierv1alpha1.NoticeDeliveryNotAttempted, NoticeID: identity}

	if ctx.Err() != nil {
		return r.finishNotice(delivery, "run is stale or cancelled; the notice was not delivered")
	}
	if r.cfg.Ref < 1 {
		return r.finishNotice(delivery, "no issue/PR reference to comment on")
	}
	if _, _, ok := broker.SplitOwnerRepo(r.cfg.Repo); !ok {
		return r.finishNotice(delivery, "no owner/repo to comment on")
	}
	provider, err := r.forgeProvider()
	if err != nil {
		return r.finishNotice(delivery, err.Error())
	}
	return r.deliverNoticeWith(ctx, delivery, provider, body, identity, scope, reconcile)
}

// deliverNoticeWith carries out one delivery against the seam. The interface,
// not a concrete provider, lets reconciliation's read outcomes — including a
// capability the provider never offered — be pinned in tests without a forge.
func (r reporter) deliverNoticeWith(ctx context.Context, delivery *courierv1alpha1.NoticeDelivery, provider noticeForge, body, identity, scope string, reconcile bool) *courierv1alpha1.NoticeDelivery {
	// Redact the model-authored body, then carry the identity marker ahead of it
	// so reconciliation can recognize this notice without trusting any model text.
	notice := noticeMarkerLine(identity) + "\n\n" + r.red.Redact(body)

	if reconcile {
		if !provider.Capabilities().Available(forge.CapabilityListComments).Available {
			return r.finishNotice(delivery, "the forge offers no comment listing, so an earlier delivery cannot be ruled out and the notice was withheld")
		}
		commentID, result := findNoticeComment(ctx, provider, r.cfg.Repo, r.cfg.Ref, identity)
		switch result {
		case noticeReadInconclusive:
			delivery.State = courierv1alpha1.NoticeDeliveryUnknown
			return r.finishNotice(delivery, "existing notices could not be read conclusively; the notice was withheld so a possibly-landed earlier write is not duplicated")
		case noticeObserved:
			delivery.State = courierv1alpha1.NoticeDeliveryPosted
			delivery.CommentID = commentID
			return r.finishNotice(delivery, "")
		case noticeAbsent:
		}
	}
	if ctx.Err() != nil {
		return r.finishNotice(delivery, "run is stale or cancelled; the notice was not delivered")
	}

	comment, writeErr := r.writeNotice(ctx, provider, notice)
	switch {
	case writeErr == nil:
		delivery.State = courierv1alpha1.NoticeDeliveryPosted
		delivery.CommentID = comment.ID
		return r.finishNotice(delivery, "")
	case errors.Is(writeErr, errNoticeCapabilityUnavailable):
		return r.finishNotice(delivery, writeErr.Error())
	case forge.IsTransientAvailability(writeErr):
		delivery.State = courierv1alpha1.NoticeDeliveryUnknown
		return r.finishNotice(delivery, "forge unavailable or the response was lost; the notice may have been posted: "+writeErr.Error())
	default:
		delivery.State = courierv1alpha1.NoticeDeliveryFailed
		return r.finishNotice(delivery, "the forge refused the notice: "+writeErr.Error())
	}
}

// noticeForge is the seam surface one notice delivery needs: the capability
// report, the completeness-aware read reconciliation relies on, and the two
// comment writes. The completeness read stays off the forge-neutral Provider
// interface so bounded listings keep their existing semantics elsewhere.
type noticeForge interface {
	Capabilities() forge.Capabilities
	ListCommentsComplete(context.Context, forge.PullRequestRef) ([]forge.Comment, bool, error)
	CommentPullRequest(context.Context, forge.PullRequestRef, string) (forge.Comment, error)
	CommentWorkItem(context.Context, forge.WorkItemRef, string) (forge.Comment, error)
}

// writeNotice posts one notice through the seam: a pull-request conversation for
// a fix-pr run, a work-item conversation otherwise. A capability the provider
// does not offer is a pre-submit refusal, never a write attempt.
func (r reporter) writeNotice(ctx context.Context, provider noticeForge, notice string) (forge.Comment, error) {
	if strings.EqualFold(r.cfg.Mode, "fix-pr") {
		if !provider.Capabilities().Available(forge.CapabilityComment).Available {
			return forge.Comment{}, errNoticeCapabilityUnavailable
		}
		return provider.CommentPullRequest(ctx, forge.PullRequestRef{Repo: r.cfg.Repo, Number: r.cfg.Ref}, notice)
	}
	if !provider.Capabilities().Available(forge.CapabilityCommentWorkItem).Available {
		return forge.Comment{}, errNoticeCapabilityUnavailable
	}
	return provider.CommentWorkItem(ctx, forge.WorkItemRef{Repo: r.cfg.Repo, ID: strconv.Itoa(r.cfg.Ref)}, notice)
}

// noticeReconciliation is the outcome of one authoritative notice lookup:
// noticeAbsent is a proved-empty exhaustive listing, noticeObserved is the
// notice's own marker already published on this exact target by this run's own
// publisher, and noticeReadInconclusive is a read that cannot rule out an
// earlier delivery — it failed, stopped at the listing bound, or matched the
// marker without a verified publisher.
type noticeReconciliation int

const (
	noticeAbsent noticeReconciliation = iota
	noticeObserved
	noticeReadInconclusive
)

// findNoticeComment reports the forge comment identity of the notice already
// posted for this identity on this exact target. A match counts only when the
// marker sits at its defined boundary — the exact first line of the body,
// where the producer writes it — and the forge attributes that body to the
// publisher this run's own credential resolves to. The marker identity is
// identity, not authentication: any other attributed publisher, and a
// credential that cannot vouch for itself, leave provenance unverified, so the
// match withholds rather than claiming a receipt that could suppress a
// delivery. The login compares case-insensitively, as GitHub treats account
// names and the rest of this codebase compares forge identities. Anything short
// of a verified match, including a failed or bound-truncated read, is
// inconclusive and the caller must not write blind.
func findNoticeComment(ctx context.Context, provider noticeForge, repo string, ref int, identity string) (string, noticeReconciliation) {
	comments, complete, err := provider.ListCommentsComplete(ctx, forge.PullRequestRef{Repo: repo, Number: ref})
	if err != nil || !complete {
		return "", noticeReadInconclusive
	}
	marker := noticeMarkerLine(identity)
	for _, comment := range comments {
		if commentFirstLine(comment.Body) != marker {
			continue
		}
		publisher, verified := authenticatedPublisher(ctx, provider, repo)
		if !verified || !strings.EqualFold(comment.Author, publisher) {
			return "", noticeReadInconclusive
		}
		return comment.ID, noticeObserved
	}
	return "", noticeAbsent
}

// authenticatedPublisher resolves the forge login this run's publishing
// credential authenticates as for the repository the notice is posted on, so a
// marker match can be tied to the identity that writes the notice. A provider
// offering no identity resolution, a credential that cannot answer, and an
// empty login all leave the publisher unverifiable, which a match must never
// be read as.
func authenticatedPublisher(ctx context.Context, provider noticeForge, repo string) (string, bool) {
	resolver, ok := provider.(forge.PublisherResolver)
	if !ok {
		return "", false
	}
	login, err := resolver.AuthenticatedPublisher(ctx, repo)
	if err != nil {
		return "", false
	}
	login = strings.TrimSpace(login)
	return login, login != ""
}

// commentFirstLine returns the body's first line without its line terminator,
// the boundary at which a managed marker is defined to live.
func commentFirstLine(body string) string {
	line, _, _ := strings.Cut(body, "\n")
	return strings.TrimSuffix(line, "\r")
}

// finishNotice records the best-effort legacy outcome.comment event reflecting
// the delivery and returns the receipt for the durable handoff. The event keeps
// its old ok/error vocabulary so existing consumers stay compatible.
func (r reporter) finishNotice(delivery *courierv1alpha1.NoticeDelivery, reason string) *courierv1alpha1.NoticeDelivery {
	if delivery.State == courierv1alpha1.NoticeDeliveryPosted {
		r.event(courierlog.EventOutcomeComment, courierlog.StatusOK, map[string]any{
			"status":    "ok",
			"state":     string(delivery.State),
			"notice_id": delivery.NoticeID,
		})
		return delivery
	}
	detail := map[string]any{
		"status":    "error",
		"state":     string(delivery.State),
		"notice_id": delivery.NoticeID,
	}
	if reason != "" {
		detail["reason"] = boundedNoticeReason(r.red.Redact(reason))
	}
	r.event(courierlog.EventOutcomeComment, courierlog.StatusError, detail)
	return delivery
}

// boundedNoticeReason trims a non-durable event reason to the bound, on a rune
// boundary, after the caller redacts it.
func boundedNoticeReason(reason string) string {
	if len(reason) <= maxNoticeReasonBytes {
		return reason
	}
	limit := maxNoticeReasonBytes
	for limit > 0 && !utf8.ValidString(reason[:limit]) {
		limit--
	}
	return reason[:limit]
}
