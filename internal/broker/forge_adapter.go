package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/misospace/courier/internal/forge"
)

// ForgeAdapter translates typed forge reads into the broker policy observer.
// Mutations are delegated to PolicyEngine, which owns authorization and
// post-mutation verification; provider credentials never leave the provider.
type ForgeAdapter struct {
	provider forge.Provider
	policy   forge.RepositoryPolicyProvider
	heads    forge.PullRequestHeadLister
	mu       sync.Mutex
	created  map[int]struct{}
	p        Policy
	base     forge.Repository
	work     forge.Repository
}

var _ Observer = (*ForgeAdapter)(nil)

// NewForgeAdapter binds provider reads to canonical repositories pinned by
// trusted admission. The repositories must come from ResolveRepository, not
// model input. A separate policy provider may be supplied for provider-neutral
// adapters; provider is used as the head lister when it implements that facet.
func NewForgeAdapter(p Policy, provider forge.Provider, repositories forge.RepositoryPolicyProvider, base, work forge.Repository) (*ForgeAdapter, error) {
	if provider == nil || repositories == nil {
		return nil, errors.New("forge adapter: provider and repository policy provider are required")
	}
	if p.BaseRepo == "" || p.WorkRepo == "" || base.Canonical != p.BaseRepo || work.Canonical != p.WorkRepo || base.ID == "" || work.ID == "" {
		return nil, errors.New("forge adapter: pinned canonical repository identities are required")
	}
	if provider.Config().Name != p.Provider {
		return nil, errors.New("forge adapter: provider does not match pinned policy")
	}
	caps := provider.Capabilities()
	for _, capability := range []forge.Capability{forge.CapabilityReadPullRequest, forge.CapabilityCreatePullRequest, forge.CapabilityUpdatePullRequest} {
		if !caps.Available(capability).Available {
			return nil, fmt.Errorf("forge adapter: provider capability %q is unavailable", capability)
		}
	}
	headLister, _ := provider.(forge.PullRequestHeadLister)
	return &ForgeAdapter{provider: provider, policy: repositories, heads: headLister, created: make(map[int]struct{}), p: p, base: base, work: work}, nil
}

func (a *ForgeAdapter) checkedRepository(ctx context.Context, pinned forge.Repository) (forge.Repository, error) {
	live, err := a.policy.ResolveRepository(ctx, pinned.Canonical)
	if err != nil {
		return forge.Repository{}, &providerFailure{message: "forge adapter: canonical repository revalidation read failed", cause: err}
	}
	if live.ID == "" || live.Canonical != pinned.Canonical || live.ID != pinned.ID || live.DefaultRef == "" {
		return forge.Repository{}, errors.New("forge adapter: canonical repository identity changed")
	}
	return live, nil
}

func (a *ForgeAdapter) readRepository(ctx context.Context, repo string, capability forge.Capability) (forge.Repository, error) {
	pinned, ok := a.repository(repo)
	if !ok {
		return forge.Repository{}, errors.New("forge adapter: repository is outside pinned policy")
	}
	if !a.provider.Capabilities().Available(capability).Available {
		return forge.Repository{}, forge.ErrUnsupported
	}
	return a.checkedRepository(ctx, pinned)
}

// providerFailure collapses a provider read, write, or repository
// revalidation error to a fixed, credential-free message while preserving the
// cause's transient-availability classification: a transient failure means
// the world was never observed, and the route layer must answer it retryably,
// never as a verified denial. A definite refusal carries no marker, so it
// stays definite through every boundary that wraps it.
type providerFailure struct {
	message string
	cause   error
}

func (e *providerFailure) Error() string               { return e.message }
func (e *providerFailure) Unwrap() error               { return e.cause }
func (e *providerFailure) TransientAvailability() bool { return forge.IsTransientAvailability(e.cause) }

// WorkItem reads one work item from a repository pinned to this run.
func (a *ForgeAdapter) WorkItem(ctx context.Context, repo, id string) (forge.WorkItem, error) {
	canonical, err := a.readRepository(ctx, repo, forge.CapabilityReadWorkItem)
	if err != nil {
		return forge.WorkItem{}, err
	}
	item, err := a.provider.ReadWorkItem(ctx, forge.WorkItemRef{Repo: canonical.Canonical, ID: id})
	if err != nil {
		return forge.WorkItem{}, &providerFailure{message: "forge adapter: work item read failed", cause: err}
	}
	return item, nil
}

// Reviews lists reviews on one pull request in a repository pinned to this run.
func (a *ForgeAdapter) Reviews(ctx context.Context, repo string, number int) ([]forge.Review, error) {
	canonical, err := a.readRepository(ctx, repo, forge.CapabilityListReviews)
	if err != nil {
		return nil, err
	}
	reviews, err := a.provider.ListReviews(ctx, forge.PullRequestRef{Repo: canonical.Canonical, Number: number})
	if err != nil {
		return nil, &providerFailure{message: "forge adapter: reviews read failed", cause: err}
	}
	return reviews, nil
}

// Comments lists comments on one pull request in a repository pinned to this run.
func (a *ForgeAdapter) Comments(ctx context.Context, repo string, number int) ([]forge.Comment, error) {
	canonical, err := a.readRepository(ctx, repo, forge.CapabilityListComments)
	if err != nil {
		return nil, err
	}
	comments, err := a.provider.ListComments(ctx, forge.PullRequestRef{Repo: canonical.Canonical, Number: number})
	if err != nil {
		return nil, &providerFailure{message: "forge adapter: comments read failed", cause: err}
	}
	return comments, nil
}

// Checks lists checks attached to the requested head SHA of one pull request
// in a repository pinned to this run. Any head SHA in the pinned repository
// may be asked about; the run's own publication heads arrive through the
// typed publication routes, not through this read.
func (a *ForgeAdapter) Checks(ctx context.Context, repo string, number int, headSHA string) ([]forge.Check, error) {
	canonical, err := a.readRepository(ctx, repo, forge.CapabilityReadChecks)
	if err != nil {
		return nil, err
	}
	checks, err := a.provider.ReadChecks(ctx, forge.PullRequestRef{Repo: canonical.Canonical, Number: number}, headSHA)
	if err != nil {
		return nil, &providerFailure{message: "forge adapter: checks read failed", cause: err}
	}
	return checks, nil
}

// ReadPullRequest reads one pull request from a repository pinned to this run.
func (a *ForgeAdapter) ReadPullRequest(ctx context.Context, repo string, number int) (forge.PullRequest, error) {
	canonical, err := a.readRepository(ctx, repo, forge.CapabilityReadPullRequest)
	if err != nil {
		return forge.PullRequest{}, err
	}
	pr, err := a.provider.ReadPullRequest(ctx, forge.PullRequestRef{Repo: canonical.Canonical, Number: number})
	if err != nil {
		return forge.PullRequest{}, &providerFailure{message: "forge adapter: pull request read failed", cause: err}
	}
	return pr, nil
}

func (a *ForgeAdapter) Repository(ctx context.Context, repo, ref string) (RepositoryState, error) {
	pinned, ok := a.repository(repo)
	if !ok || ref == "" {
		return RepositoryState{}, errors.New("forge adapter: repository or ref is outside pinned policy")
	}
	live, err := a.checkedRepository(ctx, pinned)
	if err != nil {
		return RepositoryState{}, err
	}
	state, err := a.policy.ReadRef(ctx, live, ref)
	if err != nil {
		return RepositoryState{}, &providerFailure{message: "forge adapter: live ref read failed", cause: err}
	}
	if state.Ref != ref || state.Exists && state.OID == "" {
		return RepositoryState{}, errors.New("forge adapter: provider returned incomplete or different ref identity")
	}
	out := RepositoryState{Repo: live.Canonical, Ref: ref, Exists: state.Exists, OID: state.OID, Default: ref == live.DefaultRef}
	protection, protectionErr := a.policy.ReadEffectiveProtection(ctx, live, ref)
	writable, writeErr := a.policy.CanWriteRepository(ctx, live)
	if protectionErr == nil {
		out.Protected, out.ProtectionKnown = protection.Protected, true
	}
	if writeErr == nil {
		out.Writable, out.WriteKnown = writable, true
	}
	// Unknown facts are conveyed as unknown; PolicyEngine consistently denies them.
	return out, nil
}

func (a *ForgeAdapter) PullRequest(ctx context.Context, number int) (PullRequestState, error) {
	a.mu.Lock()
	_, createdByAdapter := a.created[number]
	a.mu.Unlock()
	if number <= 0 || (a.p.Mode == ModeFixPR && number != a.p.PRNumber) || (a.p.Mode != ModeFixPR && !createdByAdapter) {
		return PullRequestState{}, errors.New("forge adapter: pull request is outside pinned policy")
	}
	return a.readPullRequest(ctx, number)
}

// readPullRequest performs the pinned read-and-verify of one pull request. The
// caller owns the policy gate that authorizes the number; this never consults
// a.created, so a create can verify its own result before registering it.
func (a *ForgeAdapter) readPullRequest(ctx context.Context, number int) (PullRequestState, error) {
	base, err := a.checkedRepository(ctx, a.base)
	if err != nil {
		return PullRequestState{}, err
	}
	work, err := a.checkedRepository(ctx, a.work)
	if err != nil {
		return PullRequestState{}, err
	}
	pr, err := a.provider.ReadPullRequest(ctx, forge.PullRequestRef{Repo: base.Canonical, Number: number})
	if err != nil {
		return PullRequestState{}, &providerFailure{message: "forge adapter: pull request read failed", cause: err}
	}
	if pr.Number != number || pr.BaseRepo == "" || pr.BaseRef == "" || pr.BaseSHA == "" || pr.HeadRepo == "" || pr.HeadRef == "" || pr.HeadSHA == "" {
		return PullRequestState{}, errors.New("forge adapter: pull request identity is incomplete")
	}
	// Resolve both identities afresh; same-name substitutions are not accepted.
	actualBase, err := a.policy.ResolveRepository(ctx, pr.BaseRepo)
	if err != nil {
		return PullRequestState{}, &providerFailure{message: "forge adapter: pull request base repository resolution failed", cause: err}
	}
	if actualBase.ID == "" || actualBase.ID != base.ID || actualBase.Canonical != base.Canonical {
		return PullRequestState{}, errors.New("forge adapter: pull request base identity mismatch")
	}
	actualHead, err := a.policy.ResolveRepository(ctx, pr.HeadRepo)
	if err != nil {
		return PullRequestState{}, &providerFailure{message: "forge adapter: pull request head repository resolution failed", cause: err}
	}
	if actualHead.ID == "" || actualHead.ID != work.ID || actualHead.Canonical != work.Canonical {
		return PullRequestState{}, errors.New("forge adapter: pull request head identity mismatch")
	}
	return PullRequestState{Number: pr.Number, State: pr.State, BaseRepo: actualBase.Canonical, BaseRef: pr.BaseRef, BaseOID: pr.BaseSHA, HeadRepo: actualHead.Canonical, HeadRef: pr.HeadRef, HeadOID: pr.HeadSHA, Title: pr.Title, Body: pr.Body, Draft: pr.Draft}, nil
}

func (a *ForgeAdapter) FindPullRequest(ctx context.Context, headRepo, headRef string) ([]PullRequestState, error) {
	if a.heads == nil {
		return nil, forge.ErrUnsupported
	}
	if headRepo != a.p.WorkRepo || headRef != a.p.WorkRef {
		return nil, errors.New("forge adapter: head is outside pinned policy")
	}
	base, err := a.checkedRepository(ctx, a.base)
	if err != nil {
		return nil, err
	}
	work, err := a.checkedRepository(ctx, a.work)
	if err != nil {
		return nil, err
	}
	pulls, err := a.heads.ListPullRequestsByHead(ctx, forge.PullRequestRef{Repo: base.Canonical}, work.Canonical, headRef)
	if err != nil {
		return nil, &providerFailure{message: "forge adapter: pull request head listing failed", cause: err}
	}
	out := make([]PullRequestState, 0, len(pulls))
	for _, pr := range pulls {
		if pr.BaseRepo != base.Canonical || pr.HeadRepo != work.Canonical || pr.HeadRef != headRef {
			continue
		}
		if pr.Number <= 0 || pr.BaseRef == "" || pr.BaseSHA == "" || pr.HeadSHA == "" {
			return nil, fmt.Errorf("forge adapter: listed pull request has incomplete identity")
		}
		out = append(out, PullRequestState{Number: pr.Number, State: pr.State, BaseRepo: pr.BaseRepo, BaseRef: pr.BaseRef, BaseOID: pr.BaseSHA, HeadRepo: pr.HeadRepo, HeadRef: pr.HeadRef, HeadOID: pr.HeadSHA, Title: pr.Title, Body: pr.Body, Draft: pr.Draft})
	}
	return out, nil
}

// CreatePullRequest passes the pinned full head identity through to the
// provider, so a contribution's cross-repository head (fork head into base,
// HeadRepo distinct from the base) is created as <fork-owner>:<head-ref> with
// the repository identity carried separately. A resolve-issue policy pins the
// work repository to the base, so its head stays same-repository by
// construction; a fix-pr policy never creates.
func (a *ForgeAdapter) CreatePullRequest(ctx context.Context, in CreatePullRequest) (int, error) {
	if (a.p.Mode != ModeResolveIssue && a.p.Mode != ModeContribute) || in.BaseRepo != a.p.BaseRepo || in.BaseRef != a.p.BaseRef || in.HeadRepo != a.p.WorkRepo || in.HeadRef != a.p.WorkRef {
		return 0, errors.New("forge adapter: pull request destination differs from pinned policy")
	}
	base, err := a.checkedRepository(ctx, a.base)
	if err != nil {
		return 0, err
	}
	work, err := a.checkedRepository(ctx, a.work)
	if err != nil {
		return 0, err
	}
	if _, err := a.Repository(ctx, a.p.BaseRepo, a.p.BaseRef); err != nil {
		return 0, err
	}
	if _, err := a.Repository(ctx, a.p.WorkRepo, a.p.WorkRef); err != nil {
		return 0, err
	}
	before, err := a.FindPullRequest(ctx, work.Canonical, in.HeadRef)
	if err != nil {
		return 0, err
	}
	if len(before) != 0 {
		return 0, errors.New("forge adapter: pull request already exists for pinned full head")
	}
	head := work.Canonical + ":" + in.HeadRef
	created, err := a.provider.CreatePullRequest(ctx, forge.CreatePullRequestInput{Repo: base.Canonical, Head: head, HeadRepo: work.Canonical, HeadRef: in.HeadRef, Base: in.BaseRef, Title: in.Title, Body: in.Body, Draft: in.Draft})
	if err != nil {
		return 0, &providerFailure{message: "forge adapter: create pull request failed", cause: err}
	}
	if created.Number <= 0 {
		return 0, errors.New("forge adapter: provider returned invalid pull request number")
	}
	if created.BaseRepo != base.Canonical || created.BaseRef != in.BaseRef || created.HeadRepo != work.Canonical || created.HeadRef != in.HeadRef || created.HeadSHA == "" {
		return 0, errors.New("forge adapter: created pull request does not match pinned full identity")
	}
	// Verify the create through the same pinned read path before registering it,
	// so a.created only ever holds numbers this adapter fully verified.
	if _, err := a.readPullRequest(ctx, created.Number); err != nil {
		return 0, err
	}
	// Resolve identities again after creation; repository replacement during the
	// mutation must not be accepted as a valid result.
	if _, err := a.checkedRepository(ctx, a.base); err != nil {
		return 0, err
	}
	if _, err := a.checkedRepository(ctx, a.work); err != nil {
		return 0, err
	}
	matches, err := a.FindPullRequest(ctx, work.Canonical, in.HeadRef)
	if err != nil {
		return 0, err
	}
	if len(matches) != 1 || matches[0].Number != created.Number {
		return 0, errors.New("forge adapter: duplicate or mismatched pull request appeared during creation")
	}
	// Register only the exact result of this create, now fully verified, so
	// PolicyEngine can read it back and independently verify all pinned identities.
	a.mu.Lock()
	a.created[created.Number] = struct{}{}
	a.mu.Unlock()
	return created.Number, nil
}

func (a *ForgeAdapter) UpdatePullRequest(ctx context.Context, number int, in UpdatePullRequest) error {
	if number != a.p.PRNumber || a.p.Mode != ModeFixPR {
		return errors.New("forge adapter: pull request update is outside pinned policy")
	}
	if in.Draft != nil {
		return forge.ErrUnsupported
	}
	before, err := a.PullRequest(ctx, number)
	if err != nil {
		return err
	}
	_, err = a.provider.UpdatePullRequest(ctx, forge.PullRequestRef{Repo: a.base.Canonical, Number: number}, forge.UpdatePullRequestInput{Title: in.Title, Body: in.Body})
	if err != nil {
		return &providerFailure{message: "forge adapter: update pull request failed", cause: err}
	}
	after, err := a.PullRequest(ctx, number)
	if err != nil {
		return &providerFailure{message: "forge adapter: post-update pull request read failed", cause: err}
	}
	if before.BaseRepo != after.BaseRepo || before.BaseRef != after.BaseRef || before.HeadRepo != after.HeadRepo || before.HeadRef != after.HeadRef || before.HeadOID != after.HeadOID {
		return errors.New("forge adapter: pull request identity changed during metadata update")
	}
	return nil
}

// CommentPullRequest posts one comment on the pinned fix-pr pull request. It
// is the ForgeAdapter facet of the trusted control path's forge write: the
// PolicyEngine has already confirmed the pinned PR identity and exact live
// head, so this gates on the pinned policy (fix-pr mode and the pinned PR
// number), requires the provider's comment capability, and delegates the
// write to the provider on the pinned base repository. A provider without the
// comment capability answers forge.ErrUnsupported rather than faking a post.
func (a *ForgeAdapter) CommentPullRequest(ctx context.Context, number int, body string) error {
	if number != a.p.PRNumber || a.p.Mode != ModeFixPR {
		return errors.New("forge adapter: pull request comment is outside pinned policy")
	}
	if !a.provider.Capabilities().Available(forge.CapabilityComment).Available {
		return forge.ErrUnsupported
	}
	if _, err := a.provider.CommentPullRequest(ctx, forge.PullRequestRef{Repo: a.base.Canonical, Number: number}, body); err != nil {
		return &providerFailure{message: "forge adapter: comment pull request failed", cause: err}
	}
	return nil
}

// completeCommentLister is the optional completeness facet of a provider's
// comment listing: the forge-neutral Provider interface keeps ListComments
// bounded, so a provider that bounds its conversation read reports whether
// the listing was complete through this facet instead of truncating silently.
type completeCommentLister interface {
	ListCommentsComplete(context.Context, forge.PullRequestRef) ([]forge.Comment, bool, error)
}

// incompleteCommentListingError marks a comment listing that stopped at the
// provider's page bound: comments beyond it were never seen, so the listing
// can never rule out a marker hidden past the bound. The read left the world
// unobserved, so it classifies as transient availability — the listing fails
// closed — and never as a verified absence.
type incompleteCommentListingError struct{}

func (incompleteCommentListingError) Error() string {
	return "comment listing stopped at the provider's page bound"
}
func (incompleteCommentListingError) TransientAvailability() bool { return true }

// unverifiablePublisherError marks a comment listing whose publisher identity
// could not be verified: the provider offers no identity resolution, the
// credential cannot answer, or it answers with an empty login. The provenance
// of every listed comment is then unknown, so the listing fails closed — the
// world was never observed, hence transient availability — rather than answer
// with comments whose authorship cannot be tied to this run's publisher.
type unverifiablePublisherError struct{}

func (unverifiablePublisherError) Error() string {
	return "publisher identity is unverifiable"
}
func (unverifiablePublisherError) TransientAvailability() bool { return true }

// authenticatedPublisher resolves the forge login this adapter's provider
// credential publishes as for the canonical repository, so a listing's
// provenance can be tied to the identity that writes the summary. No identity
// resolution, a failed resolution, and an empty login all leave the publisher
// unverifiable, which the comment listing fails closed on: a marker match with
// unverified provenance must never suppress a post.
func (a *ForgeAdapter) authenticatedPublisher(ctx context.Context, repo string) (string, error) {
	resolver, ok := a.provider.(forge.PublisherResolver)
	if !ok {
		return "", unverifiablePublisherError{}
	}
	login, err := resolver.AuthenticatedPublisher(ctx, repo)
	if err != nil {
		return "", unverifiablePublisherError{}
	}
	login = strings.TrimSpace(login)
	if login == "" {
		return "", unverifiablePublisherError{}
	}
	return login, nil
}

// reconcilableComments keeps the comments a marker reconciliation can act on,
// comparing logins case-insensitively as GitHub treats account names: the
// authenticated publisher's own writes, and any comment whose author the
// listing cannot verify. A comment with a verified foreign author is dropped —
// anyone can quote the marker, so a stranger's marker never reaches
// reconciliation and never suppresses a post. An unverifiable author is kept
// rather than dropped: the provider may be describing this run's own earlier
// post, and a reconciliation that never saw it would read the filtered listing
// as proof the summary is missing and post a duplicate. The reconciliation
// tells the two apart by the author field: a marker match with a non-empty
// author is a receipt, and a match with an empty author withholds.
func reconcilableComments(comments []forge.Comment, publisher string) []forge.Comment {
	kept := make([]forge.Comment, 0, len(comments))
	for _, comment := range comments {
		if strings.TrimSpace(comment.Author) == "" || strings.EqualFold(comment.Author, publisher) {
			kept = append(kept, comment)
		}
	}
	return kept
}

// ListComments is the Observer facet of the pinned comment listing: the
// PolicyEngine has already confirmed the pinned PR identity and exact live
// head, so this gates on the pinned policy (fix-pr mode and the pinned PR
// number), requires the provider's comment-listing capability, resolves the
// authenticated publisher, and reads the complete listing on the pinned base
// repository. A provider without the capability answers forge.ErrUnsupported
// rather than an empty listing. The listing carries the authenticated
// publisher's own comments beside any comment whose author it cannot verify,
// so marker reconciliation can tell a receipt from an uncertain match; a
// verified foreign author never reaches it, because anyone can quote the
// marker. A provider that cannot vouch for its publisher identity fails the
// listing closed as transient. The read prefers the provider's completeness
// facet when it exposes one, and an incomplete listing fails closed as
// transient: a capped listing drops the newest comments, so marker dedup may
// never read a truncated listing as proof of absence. A provider without the
// facet is read through ListComments, whose Provider contract implies
// completeness.
func (a *ForgeAdapter) ListComments(ctx context.Context, number int) ([]forge.Comment, error) {
	if number != a.p.PRNumber || a.p.Mode != ModeFixPR {
		return nil, errors.New("forge adapter: comment listing is outside pinned policy")
	}
	canonical, err := a.readRepository(ctx, a.p.BaseRepo, forge.CapabilityListComments)
	if err != nil {
		return nil, err
	}
	publisher, err := a.authenticatedPublisher(ctx, canonical.Canonical)
	if err != nil {
		return nil, &providerFailure{message: "forge adapter: comments read failed", cause: err}
	}
	ref := forge.PullRequestRef{Repo: canonical.Canonical, Number: number}
	if lister, ok := a.provider.(completeCommentLister); ok {
		comments, complete, err := lister.ListCommentsComplete(ctx, ref)
		if err != nil {
			return nil, &providerFailure{message: "forge adapter: comments read failed", cause: err}
		}
		if !complete {
			return nil, &providerFailure{message: "forge adapter: comments read failed", cause: incompleteCommentListingError{}}
		}
		return reconcilableComments(comments, publisher), nil
	}
	comments, err := a.provider.ListComments(ctx, ref)
	if err != nil {
		return nil, &providerFailure{message: "forge adapter: comments read failed", cause: err}
	}
	return reconcilableComments(comments, publisher), nil
}

func (a *ForgeAdapter) repository(name string) (forge.Repository, bool) {
	if name == a.p.BaseRepo {
		return a.base, true
	}
	if name == a.p.WorkRepo {
		return a.work, true
	}
	return forge.Repository{}, false
}
