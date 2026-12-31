package github

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/controller"
	"github.com/misospace/courier/internal/forge"
	"github.com/misospace/courier/internal/reviewhandoff"
)

// Observer reads pull requests and their CI state from GitHub.
type Observer struct {
	Client *Client
	// Registrations optionally carries the deployment's forge registry. When
	// set, every observation read resolves the registration serving the
	// repository under observation and goes to that registration's endpoint,
	// the same routing secure-mode admission applies (#340/#378): a GitHub
	// Enterprise registration's reads never leave for the public API. A
	// registry that cannot settle a repository — no or ambiguous match — is a
	// read error, never a silent fallback to the client's own destination.
	// When nil (legacy wiring), reads use the client's base URL unchanged, so
	// default GitHub.com deployments stay behaviorally unchanged.
	Registrations *forge.Registry
	// TrustedReviewers optionally carries the deployment's opt-in trusted
	// reviewer policy for no-change review settlement (#1117): forge logins
	// whose current-head approvals may settle a declared no-change attempt,
	// either for exactly the repositories a listing names or, under the
	// global posture (#1180), for every repository under one exact owner
	// scope on one exact forge registration. Nil keeps the human-only
	// default. The policy is consulted only while classifying a review
	// reading, from the forge-reported review and pull request identities —
	// never from review or comment text.
	TrustedReviewers *controller.TrustedReviewerPolicy
}

var _ controller.WorldObserver = Observer{}
var _ controller.ExistingPRHeadResolver = Observer{}
var _ controller.PullRequestReader = Observer{}
var _ controller.ReviewHandoffResolver = Observer{}
var _ controller.PRFeedbackResolver = Observer{}

// registrationFor returns the registration selected for a repository, or nil
// when no registry is loaded and the observer's own destination is authoritative.
// Selection failures (invalid or unmatched, ambiguous) propagate: a loaded
// registry is the source of truth for destination, so an unsettled repository
// must not quietly inherit the GitHub.com default.
func (o Observer) registrationFor(repository string) (*forge.Registration, error) {
	if o.Client == nil {
		return nil, fmt.Errorf("GitHub observer: nil client")
	}
	if o.Registrations == nil {
		return nil, nil
	}
	registration, err := o.Registrations.Select(repository)
	if err != nil {
		return nil, fmt.Errorf("GitHub observer: %w", err)
	}
	return registration, nil
}

// ProviderForRepository builds a forge provider for one repository's reads:
// against the selected registration's endpoint and identity when a registry is
// loaded, otherwise against the observer's own client. Rebuilt per read on
// purpose — routing is decided by the repository, not by which client happened
// to be wired first.
func (o Observer) ProviderForRepository(repository string) (*Provider, error) {
	registration, err := o.registrationFor(repository)
	if err != nil {
		return nil, err
	}
	return o.providerFor(registration)
}

// providerFor builds the forge provider for one repository's reads from the
// registration serving it: the registration's endpoint and identity when a
// registry is loaded, otherwise the observer's own client. The seam lets a
// caller that already resolved the registration — the PR feedback read, whose
// trust scope (#1180) is bound to the registration serving the read — build
// the provider without selecting twice.
func (o Observer) providerFor(registration *forge.Registration) (*Provider, error) {
	if registration == nil {
		return NewProvider(forge.ProviderConfig{Name: "github"}, o.Client), nil
	}
	client, err := o.Client.WithBaseURL(registration.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("GitHub observer: provider %q endpoint %q is not usable: %w", registration.Name, registration.Endpoint, err)
	}
	return NewProvider(forge.ProviderConfig{Name: registration.Name, Endpoint: registration.Endpoint}, client), nil
}

// ClientForRepository returns the client whose destination serves one
// repository, carrying the observer's read credential to that registration's
// endpoint. This is the routing seam for client-level observation reads.
func (o Observer) ClientForRepository(repository string) (*Client, error) {
	provider, err := o.ProviderForRepository(repository)
	if err != nil {
		return nil, err
	}
	return provider.client, nil
}

// Observe reads the open pull request for a run's head and its CI state from
// the base repository. The pull request lives on, and its checks are reported
// by, the base repository; the head owner comes from the resolved head
// identity, because a fork pull request's head lives on the fork.
//
// The head listing goes through the identity-checked forge capability, never a
// forge-specific query. GitHub's head selector carries no repository identity,
// so a same-owner fork whose branch matches the run's would otherwise be
// published as this run's pull request, number, draft flag, head SHA, checks,
// and statuses included. The listing compares the full base- and
// head-repository identity from the response, refuses a response missing
// either identity, and paginates every page, so a record beyond the first page
// is observed too. A record claiming the head selector from another repository
// is kept visible and fails the observation closed: the run's own pull request
// is then unverified, which is not the same claim as "no pull request", and an
// unverifiable world is never published (#365).
func (o Observer) Observe(ctx context.Context, base string, head controller.HeadRef) (controller.PRObservation, error) {
	if o.Client == nil {
		return controller.PRObservation{}, fmt.Errorf("GitHub observer: nil client")
	}
	if strings.TrimSpace(head.Branch) == "" {
		return controller.PRObservation{}, fmt.Errorf("GitHub observer: empty head branch")
	}
	baseOwner, baseRepo, err := splitRepository(base)
	if err != nil {
		return controller.PRObservation{}, err
	}
	// The pull request lives on the base repository, so the registration
	// serving the base repository decides the destination for every read here,
	// including the head-repository listing and the base-repository checks.
	client, err := o.ClientForRepository(base)
	if err != nil {
		return controller.PRObservation{}, err
	}
	// A fork pull request is listed on the base repository but its head
	// repository is the fork. An empty head repository means a same-repository
	// head, so the base repository is also the head repository.
	headRepo := base
	if resolved := strings.TrimSpace(head.Repo); resolved != "" {
		if _, _, err := splitRepository(resolved); err != nil {
			return controller.PRObservation{}, fmt.Errorf("GitHub observer: invalid head repository %q: %w", resolved, err)
		}
		headRepo = resolved
	}
	provider := NewProvider(forge.ProviderConfig{Name: "github"}, client)
	pulls, foreign, err := provider.ListPullRequestsWithForeign(ctx, forge.PullRequestRef{Repo: base}, headRepo, head.Branch)
	if err != nil {
		return controller.PRObservation{}, err
	}
	if len(foreign) > 0 {
		return controller.PRObservation{}, fmt.Errorf(
			"GitHub observer: %d pull request(s) claim head %s from a repository other than %s; the run's own pull request is unverified",
			len(foreign), head.Branch, headRepo)
	}
	for _, pull := range pulls {
		if !strings.EqualFold(pull.State, "open") {
			continue
		}
		// Check runs and commit statuses attach to the head commit on the
		// base repository. The branch name is only a fallback for heads
		// resolved without a SHA, which are always same-repository heads.
		ref := pull.HeadSHA
		if ref == "" {
			ref = head.SHA
		}
		if ref == "" {
			ref = head.Branch
		}
		checks, err := client.GetCheckRuns(ctx, baseOwner, baseRepo, ref)
		if err != nil {
			return controller.PRObservation{}, err
		}
		statuses, err := client.GetCommitStatuses(ctx, baseOwner, baseRepo, ref)
		if err != nil {
			return controller.PRObservation{}, err
		}
		observed := controller.PRObservation{PR: strconv.Itoa(pull.Number), Draft: pull.Draft, Head: pull.HeadSHA}
		for _, check := range checks.CheckRuns {
			observed.Checks = append(observed.Checks, controller.CheckObservation{Name: check.Name, State: checkState(check.Status, check.Conclusion), Output: checkOutput(check.Output)})
		}
		for _, status := range statuses.Statuses {
			observed.Checks = append(observed.Checks, controller.CheckObservation{Name: status.Context, State: commitStatusState(status.State)})
		}
		return observed, nil
	}
	// No open PR. A merged one means the work already shipped, which is
	// different from a branch that never had a PR.
	for _, pull := range pulls {
		if pull.Merged {
			return controller.PRObservation{PR: strconv.Itoa(pull.Number), Merged: true}, nil
		}
	}
	return controller.PRObservation{}, nil
}

// ResolveHead resolves the head identity of the pull request the run was
// admitted against: the head repository, branch, and commit, plus the live
// base ref the pull request currently targets. The pull request is read
// through the forge capability on the operator's own read identity, so the
// resolution is the same identity-checked read admission performs and never
// a forge-specific CLI.
func (o Observer) ResolveHead(ctx context.Context, run *courierv1alpha1.CoderRun) (controller.HeadRef, error) {
	if o.Client == nil {
		return controller.HeadRef{}, fmt.Errorf("GitHub observer: nil client")
	}
	if run == nil {
		return controller.HeadRef{}, fmt.Errorf("GitHub observer: nil run")
	}
	owner, repo, err := splitRepository(run.Spec.Repo)
	if err != nil {
		return controller.HeadRef{}, err
	}
	client, err := o.ClientForRepository(run.Spec.Repo)
	if err != nil {
		return controller.HeadRef{}, err
	}
	pull, err := client.GetPullRequest(ctx, owner, repo, run.Spec.Ref)
	if err != nil {
		return controller.HeadRef{}, err
	}
	if strings.TrimSpace(pull.Head.Ref) == "" {
		return controller.HeadRef{}, fmt.Errorf("GitHub observer: pull request %d has no head ref", run.Spec.Ref)
	}
	// The base the pull request currently targets travels with the head: the
	// pull request was already read, so the live target ref costs no second
	// read and reaches a consumer that must pin the same base.
	return controller.HeadRef{Repo: pull.Head.Repo.FullName, Branch: pull.Head.Ref, SHA: pull.Head.SHA, BaseRef: pull.Base.Ref}, nil
}

// ResolveBranchHead reads the live commit a work branch points at through
// the forge capability on the operator's own read identity. A branch that
// does not exist yet reports found=false with no error, so first claims for
// new work are not failed by an absent branch; other read failures surface
// as errors so a capacity-resume check retries rather than trusting a
// persisted head.
func (o Observer) ResolveBranchHead(ctx context.Context, repo, branch string) (string, bool, error) {
	if o.Client == nil {
		return "", false, fmt.Errorf("GitHub observer: nil client")
	}
	owner, name, err := splitRepository(repo)
	if err != nil {
		return "", false, err
	}
	client, err := o.ClientForRepository(repo)
	if err != nil {
		return "", false, err
	}
	ref, err := client.GetBranchRef(ctx, owner, name, branch)
	if err != nil {
		var apiErr *APIError
		if errors.As(err, &apiErr) && apiErr.StatusCode == 404 {
			return "", false, nil
		}
		return "", false, err
	}
	return ref.Object.SHA, true, nil
}

// Capabilities reports the forge capabilities of the observer's provider. The
// capability set belongs to the GitHub adapter, not to one endpoint, so the
// observer's own client answers for every registration it can route to.
func (o Observer) Capabilities() forge.Capabilities {
	return NewProvider(forge.ProviderConfig{Name: "github"}, o.Client).Capabilities()
}

// ReadPullRequest reads the exact pull request through a provider built on the
// endpoint of the registration serving the pull request's base repository, so
// post-review merge observation follows the same host routing as admission.
func (o Observer) ReadPullRequest(ctx context.Context, ref forge.PullRequestRef) (forge.PullRequest, error) {
	provider, err := o.ProviderForRepository(ref.Repo)
	if err != nil {
		return forge.PullRequest{}, err
	}
	return provider.ReadPullRequest(ctx, ref)
}

// ReviewHandoff reads the pull-request reviewer's machine-readable
// remediation handoff ("review-handoff/v1", #755) through the forge
// capability of the registration serving the base repository: the conversation
// comments and the native review bodies are listed through the provider, and
// the validated body the forge published most recently for headSHA under the
// forge-reported reviewerLogin author wins. Publication freshness is the
// forge-reported container time — a comment's last edit (its republish) or
// creation, a native review's submission — never container order and never
// the payload's opaque review_id (#846). A body carrying the managed
// marker from another author is never parsed — the marker alone is forgeable,
// so the forge-reported author is the trust anchor. A trusted author's body
// that fails validation is returned as an error, so a broken handoff surfaces
// instead of silently degrading; the fix-pr launch treats every failure here
// as "no structured input" and keeps the unstructured inspection goal.
func (o Observer) ReviewHandoff(ctx context.Context, repo string, number int, reviewerLogin, headSHA string) (string, bool, error) {
	if strings.TrimSpace(reviewerLogin) == "" || strings.TrimSpace(headSHA) == "" || number <= 0 {
		return "", false, nil
	}
	provider, err := o.ProviderForRepository(repo)
	if err != nil {
		return "", false, err
	}
	ref := forge.PullRequestRef{Repo: repo, Number: number}
	comments, err := provider.ListComments(ctx, ref)
	if err != nil {
		return "", false, err
	}
	reviews, err := provider.ListReviews(ctx, ref)
	if err != nil {
		return "", false, err
	}
	bodies := make([]reviewhandoff.Body, 0, len(comments)+len(reviews))
	for _, comment := range comments {
		published := comment.CreatedAt
		if comment.UpdatedAt != "" {
			published = comment.UpdatedAt
		}
		bodies = append(bodies, reviewhandoff.Body{Author: comment.Author, Content: comment.Body, PublishedAt: published})
	}
	for _, review := range reviews {
		bodies = append(bodies, reviewhandoff.Body{Author: review.Author, Content: review.Body, PublishedAt: review.SubmittedAt})
	}
	_, raw, found, err := reviewhandoff.Find(bodies, reviewerLogin, headSHA)
	if err != nil {
		return "", false, fmt.Errorf("GitHub observer: reviewer handoff body failed validation: %w", err)
	}
	return raw, found, nil
}

// PRFeedback reads the review state of one pull request through the configured
// forge capability of the registration serving its base repository — never a
// forge-specific CLI — and classifies the queued review feedback for headSHA.
// The reading draws on the review listing, the conversation comments, and the
// inline review comments, so newly actionable feedback that carries no review
// decision (a fresh inline or conversation comment) is seen and cannot be
// suppressed as resolved. Classification applies the deployment's opt-in
// trusted reviewer policy (#1117) to the forge-reported review and pull
// request identities: a listed reviewer's head-correlated approval may settle
// where a human-association approval would, but an approval by the pull
// request's own author never settles through the policy. notices carries the
// caller's trusted publication context for its own status notices (#1206):
// the reading exempts a comment from the newer-feedback fence only when the
// comment proves every field of that context, and never resolves any of it
// from the listing itself. The classification
// carries the registration serving the read, so the global trust posture
// (#1180) settles only on the forge registration the deployment bound it to:
// an approval read through another endpoint — where the same login names a
// different account — never settles. Every listing must be complete and the head
// current to decide: a listing that hit its page cap, or a pull request head
// that no longer equals the observed head, is an error, so the caller fails
// closed rather than certifying stale or partial evidence. Any other error —
// invalid input, an unsupported capability, or a failed read — likewise means
// the evidence is incomplete.
func (o Observer) PRFeedback(ctx context.Context, repo string, number int, headSHA string, notices controller.PRFeedbackNotices) (controller.PRFeedbackEvidence, error) {
	if strings.TrimSpace(repo) == "" {
		return controller.PRFeedbackEvidence{}, fmt.Errorf("GitHub observer: empty repository")
	}
	if number <= 0 {
		return controller.PRFeedbackEvidence{}, fmt.Errorf("GitHub observer: invalid pull request number %d", number)
	}
	if strings.TrimSpace(headSHA) == "" {
		return controller.PRFeedbackEvidence{}, fmt.Errorf("GitHub observer: empty head")
	}
	registration, err := o.registrationFor(repo)
	if err != nil {
		return controller.PRFeedbackEvidence{}, err
	}
	provider, err := o.providerFor(registration)
	if err != nil {
		return controller.PRFeedbackEvidence{}, err
	}
	ref := forge.PullRequestRef{Repo: repo, Number: number}
	reviews, complete, err := provider.ListReviewsComplete(ctx, ref)
	if err != nil {
		return controller.PRFeedbackEvidence{}, err
	}
	if !complete {
		return controller.PRFeedbackEvidence{}, fmt.Errorf("GitHub observer: review listing for %s#%d hit the %d-page cap; reviews beyond it were never seen", repo, number, conversationListPageCap)
	}
	issueComments, issueComplete, err := provider.ListCommentsComplete(ctx, ref)
	if err != nil {
		return controller.PRFeedbackEvidence{}, err
	}
	if !issueComplete {
		return controller.PRFeedbackEvidence{}, fmt.Errorf("GitHub observer: conversation-comment listing for %s#%d hit the %d-page cap; comments beyond it were never seen", repo, number, conversationListPageCap)
	}
	reviewComments, reviewComplete, err := provider.ListReviewCommentsComplete(ctx, ref)
	if err != nil {
		return controller.PRFeedbackEvidence{}, err
	}
	if !reviewComplete {
		return controller.PRFeedbackEvidence{}, fmt.Errorf("GitHub observer: inline-comment listing for %s#%d hit the %d-page cap; comments beyond it were never seen", repo, number, conversationListPageCap)
	}
	// Head currency is read last so a commit arriving during any listing above moves the head and fails this check closed.
	pull, err := provider.ReadPullRequest(ctx, ref)
	if err != nil {
		return controller.PRFeedbackEvidence{}, err
	}
	current := strings.TrimSpace(pull.HeadSHA)
	if current == "" || !strings.EqualFold(current, headSHA) {
		return controller.PRFeedbackEvidence{}, fmt.Errorf("GitHub observer: pull request %s#%d head moved from %s; the review reading is not current", repo, number, headSHA)
	}
	// The trust scope (#1180) is bound to the registration serving the read:
	// the registration's key when a registry is loaded, and the legacy
	// registration — the deployment's own single forge endpoint — when it
	// loaded none, so a global posture settles only on the endpoint it is
	// bound to.
	servingRegistration := forge.LegacyRegistration
	if registration != nil {
		servingRegistration = registration.Name
	}
	return controller.ClassifyPRFeedback(repo, reviews, issueComments, reviewComments, headSHA, controller.PRFeedbackTrust{
		Policy:       o.TrustedReviewers,
		Author:       pull.Author,
		Registration: servingRegistration,
	}, notices), nil
}

func splitRepository(repository string) (string, string, error) {
	parts := strings.Split(repository, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("GitHub observer: invalid repository %q", repository)
	}
	return parts[0], parts[1], nil
}

// checkState maps a GitHub check run's status and conclusion to a
// CheckState. Unrecognized upstream values map to CheckStateUnknown, not
// failed, so an uncertain verdict stays uncertain for fail-closed consumers
// instead of masquerading as a failure.
func checkState(status, conclusion string) controller.CheckState {
	switch strings.ToLower(status) {
	case "queued", "in_progress", "pending", "requested", "waiting":
		return controller.CheckStatePending
	}
	switch strings.ToLower(conclusion) {
	case "success", "skipped", "neutral":
		return controller.CheckStatePassed
	case "failure", "timed_out", "cancelled", "startup_failure":
		return controller.CheckStateFailed
	default:
		return controller.CheckStateUnknown
	}
}

// commitStatusState maps a GitHub commit status's state to a CheckState with
// the same unrecognized-to-unknown rule as checkState.
func commitStatusState(state string) controller.CheckState {
	switch strings.ToLower(state) {
	case "pending":
		return controller.CheckStatePending
	case "success":
		return controller.CheckStatePassed
	case "failure", "error":
		return controller.CheckStateFailed
	default:
		return controller.CheckStateUnknown
	}
}
