package harness

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/misospace/courier/internal/devenv"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/forge"
	couriergit "github.com/misospace/courier/internal/git"
)

// SnapshotProvider supplies the sanitized read-only snapshot for the next
// dispatch (HARNESS.md §5). The first call of an incarnation seeds control's
// integration tree from the broker's live observation; later calls render
// from that tree, so every snapshot carries all integrated — and possibly
// still unpublished — brief work.
type Snapshot struct {
	// Data is the snapshot bundle: a git bundle whose fixed work ref the
	// worker's unpack fetches.
	Data []byte
	// Tip is the exact commit the snapshot was built from. It is the
	// dispatched base tip every returned artifact's ancestry must reach.
	Tip string
	// BaseTip is the pinned base ref's tip at snapshot time.
	BaseTip string
	// ContractState is the development-bootstrap contract's state at the
	// snapshot tip relative to the base tip (#414). Trusted control computes
	// it from its own tree with pure git reads before any dispatch; it is
	// never a claim from the model or the worker.
	ContractState devenv.State
}

type SnapshotProvider func(context.Context) (Snapshot, error)

// Publisher is the trusted publication seam: only the coordinator's own
// control path may integrate and publish, through the run's broker, under
// the resolved publication policy. It is deliberately unreachable from a
// BriefResult, a worker result, or any delegate: subagents return untrusted
// artifacts and cannot publish (HARNESS.md §5).
type Publisher interface {
	// Integrate validates one completed brief's untrusted bundle against the
	// dispatched snapshot tip and commits one local integration commit. It
	// publishes nothing: publication is the round's own act, reached
	// through Publish.
	Integrate(ctx context.Context, req IntegrationRequest) (Integration, error)
	// Publish fast-forwards the pinned work ref to the integration head
	// through the broker and returns the broker-confirmed publication.
	Publish(ctx context.Context) (Publication, error)
}

// PullRequestOpener is the publication engine's optional pull-request seam
// (#844): it opens the run's pull request at the broker-confirmed head and
// returns the broker's re-read identity. The Publisher interface stays the
// two-method snapshot/publication contract every fixture implements; the
// finish flow discovers this seam from the engine it already holds, so an
// absent seam on a run that opens a pull request is a named wiring failure,
// never a silent skip.
type PullRequestOpener interface {
	OpenPullRequest(ctx context.Context, title, body string, draft bool) (PullRequest, error)
}

// PullRequestCommenter is the publication engine's optional pull-request
// comment seam: it posts one trusted-control comment on the run's pinned
// fix-pr pull request through the broker. Like PullRequestOpener, the
// Publisher interface stays the two-method snapshot/publication contract
// every fixture implements; the finish flow discovers this seam from the
// engine it already holds, so a publisher without it simply posts no comment
// — the seam is additive, and the model-facing forge surface stays read-only.
type PullRequestCommenter interface {
	CommentPullRequest(ctx context.Context, body string) error
}

// PublishableWorkChecker is the publication engine's optional seam that
// reports whether the integration tree holds work beyond the seeded tip
// that Publish would publish. The finish flow uses it to suppress the
// fix-pr follow-up summary when a declared changes outcome has no work
// behind it — a no-change attempt posts no summary.
type PublishableWorkChecker interface {
	HasPublishableWork(ctx context.Context) (bool, error)
}

// IntegrationHeadReader is the publication engine's optional seam for the head
// of new integrated work: the commit the round's summary binds to and the tree
// the final-validation gate checks. The Publisher interface stays the two-method
// contract every fixture implements; a publisher without this seam falls back to
// the ledger's last recorded integration commit.
type IntegrationHeadReader interface {
	IntegrationHead(ctx context.Context) (string, error)
}

// PublicationHeadPinner is the publication engine's optional seam for a round
// whose final-validation gate and summary bind one integration tip: PublishPinned
// publishes exactly that head and refuses the base re-sync plain Publish performs
// when the base advances — a re-sync would merge the moved base into the
// integration tree and push the resulting head, a tree the round never validated
// or summarized. The pinned publish ends the round without pushing, so a new
// finish attempt re-validates and re-summarizes the tree it publishes. Like the
// other optional seams, the Publisher interface stays the two-method contract
// every fixture implements, and the finish flow discovers this seam from the
// engine it already holds.
type PublicationHeadPinner interface {
	PublishPinned(ctx context.Context, head string) (Publication, error)
}

// PublicationEngine is the trusted control-side implementation of the
// snapshot and publication seams: it seeds and renders snapshots from its
// private integration tree, validates and integrates returned artifacts,
// and publishes through the run's broker, whose independent §4 enforcement
// and post-push observation decide every outcome. This side classifies the
// world: idempotent recovery after a crash, re-sync when the base advances,
// and NeedsHuman when the work tip is foreign.
type PublicationEngine struct {
	broker *BrokerClient
	tree   *Integrator

	seeded           bool
	seedTip          string
	seedWorkRefExist bool
	seedAtAnchor     bool
	lastConfirmed    string
}

// NewPublicationEngine wires the publication engine to one broker client
// and one integration tree.
func NewPublicationEngine(broker *BrokerClient, tree *Integrator) (*PublicationEngine, error) {
	if broker == nil || strings.TrimSpace(broker.BaseURL) == "" {
		return nil, errors.New("harness: publication requires a broker client")
	}
	if tree == nil || !filepath.IsAbs(tree.Dir) {
		return nil, errors.New("harness: publication requires an integration tree")
	}
	return &PublicationEngine{broker: broker, tree: tree}, nil
}

// PrepareSnapshot implements the SnapshotProvider seam.
func (e *PublicationEngine) PrepareSnapshot(ctx context.Context) (Snapshot, error) {
	if !e.seeded {
		return e.seed(ctx)
	}
	return e.tree.Render(ctx)
}

// seed absorbs the live world into this incarnation's integration tree and
// records it as the seed publication evidence: the world at incarnation
// start, before anything this incarnation did. It is the engine's own
// recovery when a publication is attempted before any snapshot, brief, or
// shell has prepared one — a recovered incarnation whose run is soft-stopped
// at its first step boundary still publishes from the world's evidence, not
// from a refused unseeded publish.
func (e *PublicationEngine) seed(ctx context.Context) (Snapshot, error) {
	snap, err := retried(ctx, func(ctx context.Context) (BrokerSnapshot, error) {
		return e.broker.Snapshot(ctx)
	})
	if err != nil {
		return Snapshot{}, e.classify(err, "the seed snapshot read")
	}
	tip, err := e.tree.Seed(ctx, snap.Data)
	if err != nil {
		return Snapshot{}, err
	}
	if tip != snap.Tip {
		return Snapshot{}, errors.New("harness: seeded tree does not match the observed snapshot tip")
	}
	e.seeded = true
	e.seedTip = tip
	e.seedWorkRefExist = snap.WorkRefExists
	e.seedAtAnchor = snap.AtAnchor
	// The seed is the world at incarnation start: nothing this
	// incarnation published is confirmed yet.
	e.lastConfirmed = ""
	// The seed snapshot dispatches too, so it carries the contract state
	// the same way a rendered snapshot does (#414): the first dispatch of
	// an incarnation is the one that must bootstrap the workspace.
	state := e.tree.ContractState(ctx, tip)
	return Snapshot{Data: snap.Data, Tip: tip, BaseTip: e.tree.BaseTip(), ContractState: state}, nil
}

// WorkRefBeyondAnchor reports the broker's live observation of the pinned
// work ref: whether it exists and holds a tip beyond the admission anchor.
// It is the soft-stop finish's world input (#238) — a tip at the anchor (or
// an absent ref) is ordinary pre-existing state, never this run's work.
func (e *PublicationEngine) CapacityWorkspaceSafety(ctx context.Context) (executor.WorkspaceSafetyEvidence, error) {
	workspace := &couriergit.Workspace{Directory: e.tree.Dir}
	state, err := workspace.WorkState(ctx, e.tree.BaseTip())
	if err != nil {
		return executor.WorkspaceSafetyEvidence{}, err
	}
	head, err := e.tree.Head(ctx)
	if err != nil {
		return executor.WorkspaceSafetyEvidence{}, err
	}
	branch, err := workspace.CurrentBranch(ctx)
	if err != nil {
		return executor.WorkspaceSafetyEvidence{}, err
	}
	if state == couriergit.WorkStateDirty {
		return executor.WorkspaceSafetyEvidence{State: "dirty", Branch: branch, Head: head}, nil
	}
	if state != couriergit.WorkStateCommitted && state != couriergit.WorkStateNone {
		return executor.WorkspaceSafetyEvidence{State: "unknown", Branch: branch, Head: head}, nil
	}
	if branch != "integration" {
		return executor.WorkspaceSafetyEvidence{State: "unknown", Branch: branch, Head: head}, nil
	}
	snap, err := retried(ctx, func(ctx context.Context) (BrokerSnapshot, error) {
		return e.broker.Snapshot(ctx)
	})
	if err != nil {
		return executor.WorkspaceSafetyEvidence{}, e.classify(err, "the capacity workspace proof")
	}
	if state == couriergit.WorkStateNone {
		return executor.WorkspaceSafetyEvidence{State: "empty", Branch: branch, Head: head, RemoteHead: snap.Tip}, nil
	}
	if !snap.WorkRefExists || snap.Tip != head {
		return executor.WorkspaceSafetyEvidence{State: "unknown", Branch: branch, Head: head}, nil
	}
	return executor.WorkspaceSafetyEvidence{State: "pushed", Branch: branch, Head: head, RemoteHead: snap.Tip}, nil
}

func (e *PublicationEngine) WorkRefBeyondAnchor(ctx context.Context) (bool, error) {
	snap, err := retried(ctx, func(ctx context.Context) (BrokerSnapshot, error) {
		return e.broker.Snapshot(ctx)
	})
	if err != nil {
		return false, e.classify(err, "the work-ref observation")
	}
	return snap.WorkRefExists && !snap.AtAnchor, nil
}

// Integrate implements the Publisher seam.
func (e *PublicationEngine) Integrate(ctx context.Context, req IntegrationRequest) (Integration, error) {
	return e.tree.Integrate(ctx, req)
}

// Publish publishes the current integration head through the broker
// (HARNESS.md §4): full-closure bundle import against the broker's own fresh
// observation, then publication that the broker confirms by post-push
// observation. When the world has moved, the engine re-observes and
// classifies once per round: its own previously published state is
// fast-forwarded, a base advance is re-synced with a merge, and a foreign
// tip is never rebased onto or adopted. An engine that was never prepared
// seeds from the live world first, so a publication reached before any
// snapshot, brief, or shell — a soft stop acknowledged at a recovered
// incarnation's first step boundary — confirms the world's own evidence
// idempotently instead of refusing to publish.
func (e *PublicationEngine) Publish(ctx context.Context) (Publication, error) {
	return e.publish(ctx, "")
}

// PublishPinned implements the PublicationHeadPinner seam: it publishes
// exactly the pinned integration head and refuses to publish a head the pin
// did not name — including the merged head a base re-sync would create. A
// pin that is not a valid object ID is an internal inconsistency, refused
// before the tree is read.
func (e *PublicationEngine) PublishPinned(ctx context.Context, head string) (Publication, error) {
	if !couriergit.ValidOID(head) {
		return Publication{}, fmt.Errorf("harness: pinned publication requires a valid integration tip, got %q", head)
	}
	return e.publish(ctx, head)
}

// publish runs the publication loop, optionally pinned to one integration
// head: a pinned publication refuses a tree head that moved off the pin and
// refuses the base re-sync that would change it, so the head the round
// validated is the only head it can publish.
func (e *PublicationEngine) publish(ctx context.Context, pinned string) (Publication, error) {
	if !e.seeded {
		if _, err := e.seed(ctx); err != nil {
			return Publication{}, err
		}
	}
	expected := e.expectedTip()
	for round := 0; round <= worldReconcileRounds; round++ {
		head, bundle, err := e.tree.PublishBundle(ctx)
		if err != nil {
			return Publication{}, err
		}
		if pinned != "" && head != pinned {
			return Publication{}, fmt.Errorf("harness: the integration tree head %s is not the pinned publication tip %s", head, pinned)
		}
		if head == e.seedTip {
			// Nothing was integrated beyond the seeded tip. What this head
			// could publish is decided by the world's own evidence, never by
			// the live OID: a seed at the admission anchor (or a work ref
			// that did not exist) is ordinary pre-existing state and no
			// publication of this run; a seed beyond the anchor may be this
			// run's own unconfirmed publication, which the broker confirms
			// idempotently — without a duplicate push — while it holds the
			// trusted evidence, and refuses otherwise (§4).
			if !e.seedWorkRefExist || e.seedAtAnchor {
				return Publication{}, ErrNothingToPublish
			}
			if err := retriedCall(ctx, func(ctx context.Context) error {
				return e.broker.ImportBundle(ctx, bundle, head, expected)
			}); err != nil {
				return Publication{}, e.classify(err, "the seeded publication confirmation import")
			}
			result, pubErr := retried(ctx, func(ctx context.Context) (Publication, error) {
				return e.broker.Publish(ctx, expected, head)
			})
			if pubErr != nil {
				return Publication{}, e.classify(pubErr, "the seeded publication confirmation")
			}
			e.lastConfirmed = result.OID
			return result, nil
		}
		if err := retriedCall(ctx, func(ctx context.Context) error {
			return e.broker.ImportBundle(ctx, bundle, head, expected)
		}); err == nil {
			result, pubErr := retried(ctx, func(ctx context.Context) (Publication, error) {
				return e.broker.Publish(ctx, expected, head)
			})
			if pubErr == nil {
				e.lastConfirmed = result.OID
				return result, nil
			}
		}
		// Either the import or the publication was refused by the broker:
		// re-observe the world once and classify before retrying.
		reconciled, err := e.reconcile(ctx, head, expected, pinned)
		if err != nil {
			return Publication{}, err
		}
		expected = reconciled.expected
	}
	return Publication{}, &PublicationBlockedError{Reason: "the live work ref did not settle across reconciliation rounds; refusing to race it"}
}

// HasPublishableWork implements the PublishableWorkChecker seam: it reports
// whether the integration tree holds NEW integrated work beyond the seeded
// tip. A head still at the seed means no new work was prepared this
// incarnation, whether Publish would answer ErrNothingToPublish or confirm an
// already-published tip idempotently — either way there is no new work for
// the fix-pr follow-up summary to describe. An engine that was never prepared
// seeds from the live world first, exactly as Publish does, so the verdict
// never depends on whether a snapshot had been rendered yet.
func (e *PublicationEngine) HasPublishableWork(ctx context.Context) (bool, error) {
	if !e.seeded {
		if _, err := e.seed(ctx); err != nil {
			return false, err
		}
	}
	head, _, err := e.tree.PublishBundle(ctx)
	if err != nil {
		return false, err
	}
	return head != e.seedTip, nil
}

// IntegrationHead implements the IntegrationHeadReader seam for new integrated
// work. It returns empty at the seeded tip or before preparation, when there is
// nothing new to validate or summarize; it never seeds from the broker.
func (e *PublicationEngine) IntegrationHead(ctx context.Context) (string, error) {
	head, err := e.publicationHead(ctx)
	if err != nil || head == "" || head == e.seedTip {
		return "", err
	}
	return head, nil
}

// OpenPullRequest opens the run's pull request through the broker's pull-
// request creation route (#842). It publishes first: the route pins the pull
// request head to the exact live work tip, so the head it cites must be a
// broker-confirmed publication. Publish is idempotent against the world, so
// this stays correct when the branch was published by an earlier call or an
// earlier incarnation. The broker then enforces the body contracts and the
// pinned-head duplicate guard before any forge write and confirms the
// created pull request by re-read. A create that succeeded but whose
// response was lost is recovered by the duplicate guard's adoption, so the
// transport-class retry is safe.
func (e *PublicationEngine) OpenPullRequest(ctx context.Context, title, body string, draft bool) (PullRequest, error) {
	pub, err := e.Publish(ctx)
	if err != nil {
		return PullRequest{}, err
	}
	pr, err := retried(ctx, func(ctx context.Context) (PullRequest, error) {
		return e.broker.CreatePullRequest(ctx, pub.OID, title, body, draft)
	})
	if err != nil {
		return PullRequest{}, e.classify(err, "the pull request creation")
	}
	return pr, nil
}

// CommentPullRequest posts one comment on the run's pinned fix-pr pull
// request through the broker's comment route, reconciled by the body's
// first-line round marker so a lost response never duplicates the summary.
// It is the trusted control path's forge write for the follow-up summary:
// the broker confirms the pinned PR identity and exact live head before the
// write and re-verifies after it, and the model-facing forge surface stays
// read-only.
//
// A summary body that binds an integration tip (the native path's
// "Round final integration tip" line) is checked against the tree this round
// would publish before anything posts: a body describing another tree is an
// internal inconsistency, refused rather than posted, because the pull
// request would carry a receipt for a tree it never receives.
//
// The marker dedup is what lets a lost response stop being a duplicate:
// before posting, the comment listing is read and a marker match is settled
// as a receipt (the summary already landed for this tree, post nothing), an
// unverifiable match (delivery uncertain — withhold the post rather than risk
// a duplicate), or no match (post). A receipt binds to a tree: the
// publisher's own summary for a different integration tip — an earlier round
// whose tree was lost and redone — is not a receipt for this publication, so
// the round posts the summary describing the tree it is about to publish. A
// listing that could not be read completely is never
// proof the summary is missing, so a failed listing refuses the post; and a
// transport-class post failure — the comment may have landed — is reconciled
// against a fresh listing under the same verdicts before the original
// error is returned. A body with no first line carries no marker and posts
// directly. The post itself stays a single attempt, deliberately not wrapped
// in the transport retry loop: a comment is not idempotent at the forge. A
// transient failure is classified as a transient publication error and a
// definite broker refusal as a blocked world, exactly like the rest of the
// publication taxonomy; the caller decides the ending.
func (e *PublicationEngine) CommentPullRequest(ctx context.Context, body string) error {
	marker := commentMarker(body)
	head, err := e.publicationHead(ctx)
	if err != nil {
		return e.classify(err, "the integration head observation")
	}
	if binding := summaryTipBinding(body); binding != "" && binding != head {
		return fmt.Errorf("harness: the summary binds integration tip %s but the publication target is %s", binding, head)
	}
	if marker != "" {
		existing, err := e.broker.ListPullRequestComments(ctx)
		if err != nil {
			return e.classify(err, "the pull request comment listing")
		}
		verdict := reconcileMarker(existing, marker, head)
		if verdict == markerReceipt {
			// This round's summary for this tree already landed: post nothing.
			return nil
		}
		if verdict == markerUnverified {
			return unverifiedMarkerBlocked()
		}
	}
	if err := e.broker.CommentPullRequest(ctx, body); err != nil {
		if marker != "" && isBrokerRetryable(err) {
			// The comment may have landed before the response was
			// lost: reconcile against the listing instead of guessing.
			if landed, err := e.broker.ListPullRequestComments(ctx); err == nil {
				verdict := reconcileMarker(landed, marker, head)
				if verdict == markerReceipt {
					return nil
				}
				if verdict == markerUnverified {
					return unverifiedMarkerBlocked()
				}
			}
		}
		return e.classify(err, "the pull request comment")
	}
	return nil
}

// publicationHead resolves the integration head this engine would publish
// now: the tree's HEAD when the engine is prepared, and empty when it was
// never prepared. An unprepared engine has no publication target, so a
// binding-bearing summary refuses against it while a body without a binding
// posts as before.
func (e *PublicationEngine) publicationHead(ctx context.Context) (string, error) {
	if !e.seeded {
		return "", nil
	}
	return e.tree.Head(ctx)
}

// commentMarker returns the body's exact first line — the round marker a
// follow-up summary carries — and empty when the body has no first line.
func commentMarker(body string) string {
	if idx := strings.IndexByte(body, '\n'); idx >= 0 {
		body = body[:idx]
	}
	if strings.TrimSpace(body) == "" {
		return ""
	}
	return body
}

// markerVerdict is what a comment listing says about a round marker.
type markerVerdict int

const (
	// markerAbsent says no comment the listing carries matches the marker.
	markerAbsent markerVerdict = iota
	// markerReceipt says the publisher's own marker comment for this
	// publication target is on the pull request: the summary describing the
	// tree about to publish already landed. A match binding another tree is
	// not a receipt.
	markerReceipt
	// markerUnverified says a marker comment is on the pull request but its
	// author is unverifiable: the comment may be this run's own earlier post
	// or a stranger's quotation of the marker, and the listing cannot tell
	// the two apart, so it settles nothing either way.
	markerUnverified
)

// reconcileMarker reports what the listing says about the marker for the
// publication target `head`. The trusted
// listing carries the authenticated publisher's own comments beside any
// comment whose author it cannot verify, so a match with a non-empty author is
// a receipt and a match with an empty author is unverifiable. A receipt binds
// to a tree: a publisher-authored match whose body binds a different
// integration tip than `head` describes another tree — the publisher's own
// earlier summary for a round whose tree was lost and redone — and settles
// nothing for this publication. A receipt wins
// over an unverifiable match: the summary is confirmed landed whatever else
// the listing carries.
func reconcileMarker(comments []forge.Comment, marker string, head string) markerVerdict {
	unverified := false
	for _, comment := range comments {
		if commentMarker(comment.Body) != marker {
			continue
		}
		if strings.TrimSpace(comment.Author) == "" {
			unverified = true
			continue
		}
		if binding := summaryTipBinding(comment.Body); binding != "" && binding != head {
			continue
		}
		return markerReceipt
	}
	if unverified {
		return markerUnverified
	}
	return markerAbsent
}

// unverifiedMarkerBlocked reports the withheld post of an unverifiable marker
// match as a blocked world: this round's summary may already be on the pull
// request, or the marker may be a stranger's quotation of it, and the listing
// cannot tell the two apart. Delivery is uncertain, a duplicate post is not
// recoverable, and the condition needs a resolution the run cannot take, so
// the run ends classified rather than posting blindly or pushing a head whose
// round summary cannot be confirmed.
func unverifiedMarkerBlocked() error {
	return &PublicationBlockedError{Reason: "the round marker is on a comment whose author the listing cannot verify; the summary post is withheld and delivery is uncertain"}
}

// expectedTip derives the expected work tip for this incarnation's first
// publication attempt: the last broker-confirmed OID when this process has
// one, the admission anchor when the work ref existed at seed time, and
// absent otherwise — the run's first commit creates the ref.
func (e *PublicationEngine) expectedTip() string {
	if e.lastConfirmed != "" {
		return e.lastConfirmed
	}
	if e.seedWorkRefExist {
		return e.seedTip
	}
	return ""
}

// reconciledWorld is one fresh-observation classification: the expected tip
// the next attempt must cite. The loop re-renders the bundle from the tree
// afterward, so a base re-sync merge is picked up automatically.
type reconciledWorld struct {
	expected string
}

// reconcile re-observes the live world once and classifies it against this
// run's publication evidence. It never rebases onto or adopts a foreign tip.
// A pinned publication refuses the base re-sync: merging a moved base would
// change the tree head to one the round never validated or summarized.
func (e *PublicationEngine) reconcile(ctx context.Context, head, expected, pinned string) (*reconciledWorld, error) {
	snap, err := retried(ctx, func(ctx context.Context) (BrokerSnapshot, error) {
		return e.broker.Snapshot(ctx)
	})
	if err != nil {
		return nil, e.classify(err, "the world observation")
	}
	// Absorb the fresh snapshot bundle and resolve its tips locally: the
	// world facts classification runs on are objects git verified, and the
	// broker's claimed tips are used only for the cross-check that the
	// bundle carries the world it reported.
	live, baseTip, err := e.tree.Absorb(ctx, snap.Data)
	if err != nil {
		return nil, err
	}
	if live != snap.Tip || baseTip != snap.BaseTip {
		return nil, errors.New("harness: the world snapshot does not match the broker's claimed observation")
	}
	// The exact proposal is already live: the crash-after-push recovery
	// path. Publication confirms it idempotently while this broker holds
	// the trusted evidence; a broker that cannot vouch for the OID refuses,
	// and that refusal is terminal (§4).
	if live == head {
		return &reconciledWorld{expected: live}, nil
	}
	behind, err := couriergit.IsAncestor(ctx, e.tree.Dir, live, head)
	if err != nil {
		return nil, fmt.Errorf("harness: world ancestry check failed: %w", err)
	}
	baseMoved := snap.BaseTip != e.tree.BaseTip()
	// Base advance: re-sync trusted integration with the live base and let
	// the caller retry against the merged head — but never on top of a
	// work tip this engine cannot vouch for, whatever its ancestry: a
	// rewind to an unadoptable tip blocks before any merge is attempted.
	if baseMoved {
		if snap.WorkRefExists && live != expected && live != e.seedTip {
			return nil, &PublicationBlockedError{Reason: fmt.Sprintf("the live work tip advanced beyond this run's publication evidence (live %s, expected %s); a foreign tip is never adopted", live, expected)}
		}
		if pinned != "" {
			// A pinned round cannot publish the re-sync merge head: it was never validated or summarized.
			return nil, &PublicationBlockedError{Reason: fmt.Sprintf("the base advanced during a pinned publication (pinned %s): re-syncing would merge it into the integration tree and publish a head the round never validated or summarized, so the push is refused and a new finish attempt must re-validate and re-summarize the tree it publishes", pinned)}
		}
		baseTip, err := e.tree.RefreshBase(ctx, snap.Data)
		if err != nil {
			return nil, err
		}
		if err := e.tree.MergeBase(ctx, baseTip); err != nil {
			// The merge state never outlives this decision: a left-behind
			// MERGE_HEAD would silently turn the next integration commit
			// into a bogus two-parent merge.
			if abortErr := e.tree.AbortMerge(ctx); abortErr != nil {
				return nil, fmt.Errorf("harness: conflicted base re-sync could not be aborted: %w", abortErr)
			}
			var conflict *couriergit.MergeConflictError
			if errors.As(err, &conflict) {
				return nil, &PublicationBlockedError{Reason: fmt.Sprintf("base re-sync merge conflicts in %d path(s); resolving them is human work", len(conflict.Paths))}
			}
			return nil, fmt.Errorf("harness: base re-sync merge failed: %w", err)
		}
		return &reconciledWorld{expected: expected}, nil
	}
	if behind {
		// The live tip is an ancestor of this run's head. Only a tip this
		// engine can vouch for — its own last confirmed publication or the
		// seed-time world — is adopted as the next expected tip; a local
		// ancestry fact alone is not publication evidence (§4).
		if live == e.lastConfirmed || live == e.seedTip {
			return &reconciledWorld{expected: live}, nil
		}
	}
	// The work tip moved with no explanation this engine can vouch for: a
	// foreign tip is never adopted.
	return nil, &PublicationBlockedError{Reason: fmt.Sprintf("the live work tip advanced beyond this run's publication evidence (live %s, expected %s); a foreign tip is never adopted", live, expected)}
}

// retriedCall is retried for calls that report only an error.
func retriedCall(ctx context.Context, call func(context.Context) error) error {
	_, err := retried(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, call(ctx)
	})
	return err
}

// ErrNothingToPublish reports a declared "changes" outcome with no work
// behind it: the integration head is still the seeded snapshot tip and
// nothing was published this incarnation. Publishing it would push the
// snapshot tip itself — for an initially-absent work ref, the base tip — so
// it is refused instead.
var ErrNothingToPublish = errors.New("harness: no work was integrated or published in this incarnation")

// retried runs one broker call with bounded transport-class retries. A
// definite denial returns immediately.
func retried[T any](ctx context.Context, call func(context.Context) (T, error)) (T, error) {
	var zero T
	var lastErr error
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			if err := sleepForRetry(ctx); err != nil {
				return zero, err
			}
		}
		result, err := call(ctx)
		if err == nil {
			return result, nil
		}
		lastErr = err
		if !isBrokerRetryable(err) || attempt >= publishRetryRounds {
			return zero, lastErr
		}
	}
}

// classify maps a broker failure to the publication error taxonomy. A
// definite denial is a fact the broker stated — a non-retryable status error
// inside the same 4xx denial range the prerequisite classifier applies — so
// it is a blocked world; only transport-class failure that persisted past
// the bounded rounds is an infrastructure failure. A non-retryable broker
// error that states no denial is a local construction or decoding failure
// the broker never answered (#743): every publication call site treats it
// as the infrastructure path — the relaunch recovery the prerequisite
// classifier's local-failure class establishes — never as a denial, so no
// run reason says "the broker denied" for a failure the broker never
// stated.
func (e *PublicationEngine) classify(err error, what string) error {
	if err == nil {
		return nil
	}
	var blocked *PublicationBlockedError
	if errors.As(err, &blocked) {
		return blocked
	}
	var callErr *BrokerCallError
	if errors.As(err, &callErr) && !callErr.Retryable && definiteWorkerRejectionStatus(callErr.StatusCode) {
		return &PublicationBlockedError{Reason: fmt.Sprintf("the broker denied %s (%s)", what, callErr.Category), Err: err}
	}
	return &TransientPublicationError{Err: err}
}

func sleepForRetry(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(publishRetryDelay):
		return nil
	}
}
