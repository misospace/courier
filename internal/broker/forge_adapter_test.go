package broker

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/misospace/courier/internal/forge"
)

var errMissing = errors.New("missing")

type adapterForge struct {
	cfg        forge.ProviderConfig
	pr         forge.PullRequest
	created    int
	lastCreate forge.CreatePullRequestInput
	pulls      []forge.PullRequest
}

func (f *adapterForge) Config() forge.ProviderConfig { return f.cfg }
func (f *adapterForge) Capabilities() forge.Capabilities {
	return forge.NewCapabilities(forge.CapabilityReadWorkItem, forge.CapabilityReadPullRequest, forge.CapabilityListReviews, forge.CapabilityListComments, forge.CapabilityReadChecks, forge.CapabilityCreatePullRequest, forge.CapabilityUpdatePullRequest)
}
func (f *adapterForge) ReadWorkItem(context.Context, forge.WorkItemRef) (forge.WorkItem, error) {
	return forge.WorkItem{}, forge.ErrUnsupported
}
func (f *adapterForge) ReadPullRequest(_ context.Context, r forge.PullRequestRef) (forge.PullRequest, error) {
	if f.pr.Number == 0 {
		return forge.PullRequest{}, forge.ErrUnsupported
	}
	if r.Number != f.pr.Number {
		return forge.PullRequest{}, errMissing
	}
	return f.pr, nil
}
func (f *adapterForge) ListReviews(context.Context, forge.PullRequestRef) ([]forge.Review, error) {
	return nil, forge.ErrUnsupported
}
func (f *adapterForge) ListComments(context.Context, forge.PullRequestRef) ([]forge.Comment, error) {
	return nil, forge.ErrUnsupported
}
func (f *adapterForge) ReadChecks(context.Context, forge.PullRequestRef, string) ([]forge.Check, error) {
	return nil, forge.ErrUnsupported
}
func (f *adapterForge) CreatePullRequest(_ context.Context, in forge.CreatePullRequestInput) (forge.PullRequest, error) {
	f.created++
	f.lastCreate = in
	f.pr = forge.PullRequest{Number: f.created, Repo: in.Repo, BaseRepo: in.Repo, BaseRef: in.Base, BaseSHA: "base-oid", HeadRepo: in.HeadRepo, HeadRef: in.HeadRef, HeadSHA: "work-oid", State: "open", Title: in.Title, Body: in.Body, Draft: in.Draft}
	return f.pr, nil
}
func (f *adapterForge) UpdatePullRequest(context.Context, forge.PullRequestRef, forge.UpdatePullRequestInput) (forge.PullRequest, error) {
	return f.pr, nil
}
func (f *adapterForge) CommentPullRequest(context.Context, forge.PullRequestRef, string) (forge.Comment, error) {
	return forge.Comment{}, forge.ErrUnsupported
}
func (f *adapterForge) CommentWorkItem(context.Context, forge.WorkItemRef, string) (forge.Comment, error) {
	return forge.Comment{}, forge.ErrUnsupported
}
func (f *adapterForge) ListPullRequestsByHead(_ context.Context, base forge.PullRequestRef, repo, ref string) ([]forge.PullRequest, error) {
	if f.pulls != nil {
		return f.pulls, nil
	}
	if f.pr.Number > 0 && f.pr.BaseRepo == base.Repo && f.pr.HeadRepo == repo && f.pr.HeadRef == ref {
		return []forge.PullRequest{f.pr}, nil
	}
	return nil, nil
}

type adapterRepos struct {
	repos map[string]forge.Repository
	errs  map[string]error
	err   error
}

func (r adapterRepos) ResolveRepository(_ context.Context, name string) (forge.Repository, error) {
	if err, ok := r.errs[name]; ok {
		return forge.Repository{}, err
	}
	if r.err != nil {
		return forge.Repository{}, r.err
	}
	got, ok := r.repos[name]
	if !ok {
		return forge.Repository{}, errMissing
	}
	return got, nil
}
func (r adapterRepos) ReadRef(_ context.Context, repo forge.Repository, ref string) (forge.RefState, error) {
	return forge.RefState{Ref: ref, OID: "work-oid", Exists: true}, nil
}
func (r adapterRepos) ReadEffectiveProtection(context.Context, forge.Repository, string) (forge.Protection, error) {
	return forge.Protection{}, nil
}
func (r adapterRepos) CanWriteRepository(context.Context, forge.Repository) (bool, error) {
	return true, nil
}

type adapterPusher struct{}

func (adapterPusher) IsAncestor(context.Context, string, string, string) (bool, error) {
	return true, nil
}
func (adapterPusher) Push(context.Context, string, string, string) error { return nil }

func TestForgeAdapterPinnedForgeReads(t *testing.T) {
	base := forge.Repository{ID: "1", Canonical: "org/repo", DefaultRef: "main"}
	provider := &adapterForge{cfg: forge.ProviderConfig{Name: "test"}}
	policy := Policy{RunUID: "uid", Mode: ModeResolveIssue, Provider: "test", BaseRepo: base.Canonical, BaseRef: "main", WorkRepo: base.Canonical, WorkRef: "branch", SourceIssue: SourceIssue{Owner: "org", Name: "repo", Number: 1}}
	adapter, err := NewForgeAdapter(policy, provider, adapterRepos{repos: map[string]forge.Repository{base.Canonical: base}}, base, base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := adapter.WorkItem(context.Background(), "other/repo", "1"); err == nil {
		t.Fatal("cross-repository work-item read succeeded")
	}
	if _, err := adapter.WorkItem(context.Background(), base.Canonical, "1"); err == nil {
		t.Fatal("provider work-item failure was not returned")
	}
	if _, err := adapter.ReadPullRequest(context.Background(), "other/repo", 1); err == nil {
		t.Fatal("cross-repository pull-request read succeeded")
	}
}

// TestForgeAdapterRevalidationPreservesTransientClassification pins that a
// transient repository revalidation failure stays retryable instead of
// collapsing into a definite denial: every model-facing read revalidates its
// pinned repository live, so a transient provider failure must survive to the
// route layer's 503 classification.
func TestForgeAdapterRevalidationPreservesTransientClassification(t *testing.T) {
	base := forge.Repository{ID: "1", Canonical: "org/repo", DefaultRef: "main"}
	policy := Policy{RunUID: "uid", Mode: ModeResolveIssue, Provider: "test", BaseRepo: base.Canonical, BaseRef: "main", WorkRepo: base.Canonical, WorkRef: "branch", SourceIssue: SourceIssue{Owner: "org", Name: "repo", Number: 1}}
	cases := []struct {
		name      string
		err       error
		wantRetry bool
	}{
		{"transient revalidation failure", transientForgeError{}, true},
		{"definite revalidation failure", errMissing, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			provider := &adapterForge{cfg: forge.ProviderConfig{Name: "test"}}
			adapter, err := NewForgeAdapter(policy, provider, adapterRepos{err: tc.err}, base, base)
			if err != nil {
				t.Fatal(err)
			}
			_, err = adapter.WorkItem(context.Background(), base.Canonical, "1")
			if err == nil {
				t.Fatal("revalidation failure was not returned")
			}
			if got := forge.IsTransientAvailability(err); got != tc.wantRetry {
				t.Fatalf("IsTransientAvailability = %v, want %v", got, tc.wantRetry)
			}
		})
	}
}

func TestForgeAdapterResolveCreateAndVerifyPullRequest(t *testing.T) {
	ctx := context.Background()
	base := forge.Repository{ID: "1", Canonical: "org/repo", DefaultRef: "main"}
	work := forge.Repository{ID: "1", Canonical: "org/repo", DefaultRef: "main"}
	provider := &adapterForge{cfg: forge.ProviderConfig{Name: "test"}}
	policy := Policy{RunUID: "uid", Mode: ModeResolveIssue, Provider: "test", BaseRepo: base.Canonical, BaseRef: "main", BaseOID: "base-oid", WorkRepo: work.Canonical, WorkRef: "courier/issue-1", WorkInitiallyAbsent: false, WorkAnchorOID: "work-oid", SourceIssue: SourceIssue{Owner: "org", Name: "repo", Number: 1}}
	repos := adapterRepos{repos: map[string]forge.Repository{base.Canonical: base}}
	adapter, err := NewForgeAdapter(policy, provider, repos, base, work)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := NewPolicyEngine(policy, adapter, adapterPusher{})
	if err != nil {
		t.Fatal(err)
	}
	created, _, err := engine.CreatePullRequest(ctx, "work-oid", "title", "Closes org/repo#1", false)
	if err != nil {
		t.Fatalf("CreatePullRequest: %v", err)
	}
	if created.Number != 1 || created.BaseRepo != base.Canonical || created.BaseRef != "main" || created.HeadRepo != work.Canonical || created.HeadRef != policy.WorkRef || created.HeadOID != "work-oid" {
		t.Fatalf("created PR identity = %#v", created)
	}
}

func TestForgeAdapterContributeCreatesCrossRepoPullRequest(t *testing.T) {
	ctx := context.Background()
	base := forge.Repository{ID: "1", Canonical: "org/repo", DefaultRef: "main"}
	work := forge.Repository{ID: "2", Canonical: "fork/repo", DefaultRef: "main"}
	provider := &adapterForge{cfg: forge.ProviderConfig{Name: "test"}}
	policy := Policy{RunUID: "uid", Mode: ModeContribute, Provider: "test", BaseRepo: base.Canonical, BaseRef: "main", BaseOID: "base-oid", WorkRepo: work.Canonical, WorkRef: "courier/org/repo/goal-abc12345", WorkAnchorOID: "work-oid", SourceIssue: SourceIssue{Owner: "org", Name: "repo", Number: 1}}
	repos := adapterRepos{repos: map[string]forge.Repository{base.Canonical: base, work.Canonical: work}}
	adapter, err := NewForgeAdapter(policy, provider, repos, base, work)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := NewPolicyEngine(policy, adapter, adapterPusher{})
	if err != nil {
		t.Fatal(err)
	}
	created, _, err := engine.CreatePullRequest(ctx, "work-oid", "title", "Refs #1", false)
	if err != nil {
		t.Fatalf("CreatePullRequest: %v", err)
	}
	if created.Number <= 0 || created.HeadRepo != work.Canonical || created.HeadRef != policy.WorkRef || created.BaseRepo != base.Canonical || created.HeadOID != "work-oid" {
		t.Fatalf("created PR identity = %#v", created)
	}
	if got := provider.lastCreate; got.Head != work.Canonical+":"+policy.WorkRef || got.HeadRepo != work.Canonical || got.Repo != base.Canonical {
		t.Fatalf("provider create input = %#v", got)
	}
}

func TestForgeAdapterContributeRediscoveryAdoptsExistingPullRequest(t *testing.T) {
	ctx := context.Background()
	base := forge.Repository{ID: "1", Canonical: "org/repo", DefaultRef: "main"}
	work := forge.Repository{ID: "2", Canonical: "fork/repo", DefaultRef: "main"}
	provider := &adapterForge{cfg: forge.ProviderConfig{Name: "test"}, pr: forge.PullRequest{Number: 5, Repo: base.Canonical, BaseRepo: base.Canonical, BaseRef: "main", BaseSHA: "base-oid", HeadRepo: work.Canonical, HeadRef: "courier/org/repo/goal-abc12345", HeadSHA: "work-oid", State: "open", Title: "title", Body: "Refs #1"}}
	policy := Policy{RunUID: "uid", Mode: ModeContribute, Provider: "test", BaseRepo: base.Canonical, BaseRef: "main", BaseOID: "base-oid", WorkRepo: work.Canonical, WorkRef: "courier/org/repo/goal-abc12345", WorkAnchorOID: "work-oid", SourceIssue: SourceIssue{Owner: "org", Name: "repo", Number: 1}}
	repos := adapterRepos{repos: map[string]forge.Repository{base.Canonical: base, work.Canonical: work}}
	adapter, err := NewForgeAdapter(policy, provider, repos, base, work)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := NewPolicyEngine(policy, adapter, adapterPusher{})
	if err != nil {
		t.Fatal(err)
	}
	created, _, err := engine.CreatePullRequest(ctx, "work-oid", "title", "Refs #1", false)
	if err != nil {
		t.Fatalf("CreatePullRequest: %v", err)
	}
	if created.Number != 5 || created.HeadRepo != work.Canonical || created.HeadRef != policy.WorkRef || created.BaseRepo != base.Canonical || created.HeadOID != "work-oid" {
		t.Fatalf("created PR identity = %#v, want the rediscovered PR 5", created)
	}
	if provider.created != 0 {
		t.Fatalf("provider created = %d, want 0 (no duplicate create)", provider.created)
	}
}

func TestForgeAdapterContributeAmbiguousHeadFailsClosed(t *testing.T) {
	ctx := context.Background()
	base := forge.Repository{ID: "1", Canonical: "org/repo", DefaultRef: "main"}
	work := forge.Repository{ID: "2", Canonical: "fork/repo", DefaultRef: "main"}
	provider := &adapterForge{cfg: forge.ProviderConfig{Name: "test"}, pulls: []forge.PullRequest{
		{Number: 5, Repo: base.Canonical, BaseRepo: base.Canonical, BaseRef: "main", BaseSHA: "base-oid", HeadRepo: work.Canonical, HeadRef: "courier/org/repo/goal-abc12345", HeadSHA: "work-oid", State: "open"},
		{Number: 6, Repo: base.Canonical, BaseRepo: base.Canonical, BaseRef: "main", BaseSHA: "base-oid", HeadRepo: work.Canonical, HeadRef: "courier/org/repo/goal-abc12345", HeadSHA: "work-oid", State: "open"},
	}}
	policy := Policy{RunUID: "uid", Mode: ModeContribute, Provider: "test", BaseRepo: base.Canonical, BaseRef: "main", BaseOID: "base-oid", WorkRepo: work.Canonical, WorkRef: "courier/org/repo/goal-abc12345", WorkAnchorOID: "work-oid", SourceIssue: SourceIssue{Owner: "org", Name: "repo", Number: 1}}
	repos := adapterRepos{repos: map[string]forge.Repository{base.Canonical: base, work.Canonical: work}}
	adapter, err := NewForgeAdapter(policy, provider, repos, base, work)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := NewPolicyEngine(policy, adapter, adapterPusher{})
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = engine.CreatePullRequest(ctx, "work-oid", "title", "Refs #1", false)
	if err == nil {
		t.Fatal("CreatePullRequest succeeded with two PRs claiming the pinned head")
	}
	if !strings.Contains(err.Error(), "multiple pull requests claim the pinned head") {
		t.Fatalf("error = %v, want the multiple-claim denial", err)
	}
	if provider.created != 0 {
		t.Fatalf("provider created = %d, want 0", provider.created)
	}
}

// TestForgeAdapterIdentityResolutionFailureNamesTheRead pins what a failed
// re-resolution of a pull request's base or head reports: the read that failed,
// never an identity mismatch that was never observed, and the cause's
// classification, so a definite refusal never becomes retryable.
func TestForgeAdapterIdentityResolutionFailureNamesTheRead(t *testing.T) {
	base := forge.Repository{ID: "1", Canonical: "org/repo", DefaultRef: "main"}
	work := forge.Repository{ID: "2", Canonical: "fork/repo", DefaultRef: "main"}
	policy := Policy{RunUID: "uid", Mode: ModeFixPR, PRNumber: 7, Provider: "test", BaseRepo: base.Canonical, BaseRef: "main", BaseOID: "base-oid", WorkRepo: work.Canonical, WorkRef: "courier/work", WorkAnchorOID: "work-oid", HeadAnchorOID: "work-oid"}
	for _, tc := range []struct {
		name   string
		alias  string
		prBase string
		prHead string
		want   string
	}{
		{"base", "org/repo-renamed", "org/repo-renamed", work.Canonical, "pull request base repository resolution failed"},
		{"head", "fork/repo-renamed", base.Canonical, "fork/repo-renamed", "pull request head repository resolution failed"},
	} {
		for _, variant := range []struct {
			name  string
			err   error
			retry bool
		}{
			{"transient", transientForgeError{}, true},
			{"definite", errMissing, false},
		} {
			t.Run(tc.name+"/"+variant.name, func(t *testing.T) {
				provider := &adapterForge{cfg: forge.ProviderConfig{Name: "test"}, pr: forge.PullRequest{Number: 7, Repo: base.Canonical, BaseRepo: tc.prBase, BaseRef: "main", BaseSHA: "base-oid", HeadRepo: tc.prHead, HeadRef: "courier/work", HeadSHA: "work-oid", State: "open"}}
				repos := adapterRepos{repos: map[string]forge.Repository{base.Canonical: base, work.Canonical: work}, errs: map[string]error{tc.alias: variant.err}}
				adapter, err := NewForgeAdapter(policy, provider, repos, base, work)
				if err != nil {
					t.Fatal(err)
				}
				_, err = adapter.PullRequest(context.Background(), policy.PRNumber)
				if err == nil {
					t.Fatal("the injected resolution failure did not fail the read")
				}
				if !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "mismatch") {
					t.Fatalf("error = %v, want %q and no asserted mismatch", err, tc.want)
				}
				if got := forge.IsTransientAvailability(err); got != variant.retry {
					t.Fatalf("IsTransientAvailability = %v, want %v: %v", got, variant.retry, err)
				}
			})
		}
	}
}

// commentForge is a provider double that supports pull-request comments and
// records the pinned write, so a test can drive ForgeAdapter.CommentPullRequest
// through its capability gate and delegation without touching a real forge.
type commentForge struct {
	adapterForge
	commentErr    error
	commentedBody string
	commentedRef  forge.PullRequestRef
	comments      int
}

func (f *commentForge) Capabilities() forge.Capabilities {
	caps := f.adapterForge.Capabilities()
	caps.Register(forge.CapabilityComment, forge.Availability{Available: true})
	return caps
}

func (f *commentForge) CommentPullRequest(_ context.Context, ref forge.PullRequestRef, body string) (forge.Comment, error) {
	f.comments++
	f.commentedRef, f.commentedBody = ref, body
	if f.commentErr != nil {
		return forge.Comment{}, f.commentErr
	}
	return forge.Comment{ID: "1", Body: body}, nil
}

// TestForgeAdapterCommentPullRequest pins the adapter facet of the trusted
// control path's forge write: it posts on the pinned fix-pr pull request,
// refuses a number outside the pinned policy and a non-fix-pr mode before any
// provider call, answers a provider without the comment capability as
// unsupported, and preserves a transient provider failure's classification.
func TestForgeAdapterCommentPullRequest(t *testing.T) {
	ctx := context.Background()
	base := forge.Repository{ID: "1", Canonical: "org/repo", DefaultRef: "main"}
	work := forge.Repository{ID: "1", Canonical: "org/repo", DefaultRef: "main"}
	fixPRPolicy := Policy{RunUID: "uid", Mode: ModeFixPR, Provider: "test", BaseRepo: base.Canonical, BaseRef: "main", BaseOID: "base-oid", WorkRepo: work.Canonical, WorkRef: "courier/work", WorkInitiallyAbsent: false, WorkAnchorOID: "work-oid", PRNumber: 7, HeadAnchorOID: "work-oid"}
	repos := adapterRepos{repos: map[string]forge.Repository{base.Canonical: base}}

	t.Run("posts on the pinned pull request", func(t *testing.T) {
		provider := &commentForge{adapterForge: adapterForge{cfg: forge.ProviderConfig{Name: "test"}}}
		adapter, err := NewForgeAdapter(fixPRPolicy, provider, repos, base, work)
		if err != nil {
			t.Fatal(err)
		}
		if err := adapter.CommentPullRequest(ctx, 7, "<!-- courier-notice:fix-pr-summary:run-1 -->\n\nsummary"); err != nil {
			t.Fatalf("CommentPullRequest: %v", err)
		}
		if provider.comments != 1 || provider.commentedRef.Repo != base.Canonical || provider.commentedRef.Number != 7 || !strings.Contains(provider.commentedBody, "fix-pr-summary:run-1") {
			t.Fatalf("provider comment = ref %#v comments=%d body=%q", provider.commentedRef, provider.comments, provider.commentedBody)
		}
	})

	t.Run("refuses a number outside the pinned policy", func(t *testing.T) {
		provider := &commentForge{adapterForge: adapterForge{cfg: forge.ProviderConfig{Name: "test"}}}
		adapter, err := NewForgeAdapter(fixPRPolicy, provider, repos, base, work)
		if err != nil {
			t.Fatal(err)
		}
		if err := adapter.CommentPullRequest(ctx, 8, "summary"); err == nil {
			t.Fatal("accepted a pull request number outside the pinned policy")
		}
		if provider.comments != 0 {
			t.Fatal("refused write still reached the provider")
		}
	})

	t.Run("refuses a non-fix-pr policy", func(t *testing.T) {
		resolvePolicy := Policy{RunUID: "uid", Mode: ModeResolveIssue, Provider: "test", BaseRepo: base.Canonical, BaseRef: "main", BaseOID: "base-oid", WorkRepo: work.Canonical, WorkRef: "courier/work", SourceIssue: SourceIssue{Owner: "org", Name: "repo", Number: 1}}
		provider := &commentForge{adapterForge: adapterForge{cfg: forge.ProviderConfig{Name: "test"}}}
		adapter, err := NewForgeAdapter(resolvePolicy, provider, repos, base, work)
		if err != nil {
			t.Fatal(err)
		}
		if err := adapter.CommentPullRequest(ctx, 7, "summary"); err == nil {
			t.Fatal("resolve-issue commented a pull request")
		}
		if provider.comments != 0 {
			t.Fatal("refused write still reached the provider")
		}
	})

	t.Run("refuses a provider without the comment capability", func(t *testing.T) {
		provider := &adapterForge{cfg: forge.ProviderConfig{Name: "test"}}
		adapter, err := NewForgeAdapter(fixPRPolicy, provider, repos, base, work)
		if err != nil {
			t.Fatal(err)
		}
		if err := adapter.CommentPullRequest(ctx, 7, "summary"); !errors.Is(err, forge.ErrUnsupported) {
			t.Fatalf("error = %v, want forge.ErrUnsupported", err)
		}
	})

	t.Run("preserves transient classification", func(t *testing.T) {
		provider := &commentForge{adapterForge: adapterForge{cfg: forge.ProviderConfig{Name: "test"}}, commentErr: transientForgeError{}}
		adapter, err := NewForgeAdapter(fixPRPolicy, provider, repos, base, work)
		if err != nil {
			t.Fatal(err)
		}
		if err := adapter.CommentPullRequest(ctx, 7, "summary"); !forge.IsTransientAvailability(err) {
			t.Fatalf("error = %v, want transient classification", err)
		}
	})
}

// commentListingForge is a provider double that supports the comment-listing
// facet, with an optional completeness report and an optional capability
// removal, so a test can drive ForgeAdapter.ListComments through the capability
// gate, the completeness path, and the bounded fallback without touching a real
// forge.
type commentListingForge struct {
	adapterForge
	comments      []forge.Comment
	complete      bool
	listErr       error
	completeErr   error
	listCalls     int
	completeCalls int
	lastRef       forge.PullRequestRef
	noCapability  bool
}

func (f *commentListingForge) Capabilities() forge.Capabilities {
	caps := f.adapterForge.Capabilities()
	if f.noCapability {
		caps.Register(forge.CapabilityListComments, forge.Availability{Available: false})
	}
	return caps
}

func (f *commentListingForge) ListComments(_ context.Context, ref forge.PullRequestRef) ([]forge.Comment, error) {
	f.listCalls++
	f.lastRef = ref
	if f.listErr != nil {
		return nil, f.listErr
	}
	return append([]forge.Comment(nil), f.comments...), nil
}

func (f *commentListingForge) AuthenticatedPublisher(context.Context, string) (string, error) {
	return "courier-bot", nil
}

func (f *commentListingForge) ListCommentsComplete(_ context.Context, ref forge.PullRequestRef) ([]forge.Comment, bool, error) {
	f.completeCalls++
	f.lastRef = ref
	if f.completeErr != nil {
		return nil, false, f.completeErr
	}
	return append([]forge.Comment(nil), f.comments...), f.complete, nil
}

// TestForgeAdapterListComments pins the adapter facet of the pinned comment
// listing: it reads the complete listing on the pinned fix-pr pull request
// through the completeness facet, keeps the publisher's own comments and any
// comment whose author cannot be verified while dropping verified foreign
// authors, refuses a number outside the pinned policy and a non-fix-pr mode
// before any provider call, answers a provider without the listing capability
// as unsupported, fails closed as transient when the listing is incomplete,
// and falls back to the bounded listing for a provider without the
// completeness facet.
func TestForgeAdapterListComments(t *testing.T) {
	ctx := context.Background()
	base := forge.Repository{ID: "1", Canonical: "org/repo", DefaultRef: "main"}
	work := forge.Repository{ID: "1", Canonical: "org/repo", DefaultRef: "main"}
	fixPRPolicy := Policy{RunUID: "uid", Mode: ModeFixPR, Provider: "test", BaseRepo: base.Canonical, BaseRef: "main", BaseOID: "base-oid", WorkRepo: work.Canonical, WorkRef: "courier/work", WorkInitiallyAbsent: false, WorkAnchorOID: "work-oid", PRNumber: 7, HeadAnchorOID: "work-oid"}
	repos := adapterRepos{repos: map[string]forge.Repository{base.Canonical: base}}

	t.Run("reads the complete listing on the pinned pull request", func(t *testing.T) {
		provider := &commentListingForge{adapterForge: adapterForge{cfg: forge.ProviderConfig{Name: "test"}}, comments: []forge.Comment{{ID: "1", Body: "marker", Author: "courier-bot"}}, complete: true}
		adapter, err := NewForgeAdapter(fixPRPolicy, provider, repos, base, work)
		if err != nil {
			t.Fatal(err)
		}
		comments, err := adapter.ListComments(ctx, 7)
		if err != nil {
			t.Fatalf("ListComments: %v", err)
		}
		if len(comments) != 1 || comments[0].ID != "1" {
			t.Fatalf("comments = %#v, want the pinned listing", comments)
		}
		if provider.completeCalls != 1 || provider.listCalls != 0 {
			t.Fatalf("completeness path = complete %d / bounded %d, want only the completeness read", provider.completeCalls, provider.listCalls)
		}
		if provider.lastRef.Repo != base.Canonical || provider.lastRef.Number != 7 {
			t.Fatalf("provider read ref = %#v, want the pinned base repository and number", provider.lastRef)
		}
	})

	t.Run("keeps the publisher's own comments and drops verified foreign authors", func(t *testing.T) {
		provider := &commentListingForge{adapterForge: adapterForge{cfg: forge.ProviderConfig{Name: "test"}}, comments: []forge.Comment{
			{ID: "1", Body: "mine", Author: "courier-bot"},
			{ID: "2", Body: "theirs", Author: "someone-else"},
			{ID: "3", Body: "case variant", Author: "Courier-Bot"},
		}, complete: true}
		adapter, err := NewForgeAdapter(fixPRPolicy, provider, repos, base, work)
		if err != nil {
			t.Fatal(err)
		}
		comments, err := adapter.ListComments(ctx, 7)
		if err != nil {
			t.Fatalf("ListComments: %v", err)
		}
		if len(comments) != 2 || comments[0].ID != "1" || comments[1].ID != "3" {
			t.Fatalf("comments = %#v, want the publisher's own comments only: anyone can quote the marker, so a verified foreign author must never reach reconciliation", comments)
		}
	})

	t.Run("keeps a comment whose author cannot be verified", func(t *testing.T) {
		provider := &commentListingForge{adapterForge: adapterForge{cfg: forge.ProviderConfig{Name: "test"}}, comments: []forge.Comment{
			{ID: "1", Body: "unattributed", Author: ""},
			{ID: "2", Body: "whitespace author", Author: "  "},
		}, complete: true}
		adapter, err := NewForgeAdapter(fixPRPolicy, provider, repos, base, work)
		if err != nil {
			t.Fatal(err)
		}
		comments, err := adapter.ListComments(ctx, 7)
		if err != nil {
			t.Fatalf("ListComments: %v", err)
		}
		if len(comments) != 2 {
			t.Fatalf("comments = %#v, want the unattributed comments kept: the provider may be describing this run's own earlier post, and dropping it would read the listing as proof the summary is missing", comments)
		}
	})

	t.Run("refuses a number outside the pinned policy", func(t *testing.T) {
		provider := &commentListingForge{adapterForge: adapterForge{cfg: forge.ProviderConfig{Name: "test"}}, complete: true}
		adapter, err := NewForgeAdapter(fixPRPolicy, provider, repos, base, work)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := adapter.ListComments(ctx, 8); err == nil {
			t.Fatal("accepted a pull request number outside the pinned policy")
		}
		if provider.completeCalls != 0 || provider.listCalls != 0 {
			t.Fatal("refused read still reached the provider")
		}
	})

	t.Run("refuses a non-fix-pr policy", func(t *testing.T) {
		resolvePolicy := Policy{RunUID: "uid", Mode: ModeResolveIssue, Provider: "test", BaseRepo: base.Canonical, BaseRef: "main", BaseOID: "base-oid", WorkRepo: work.Canonical, WorkRef: "courier/work", SourceIssue: SourceIssue{Owner: "org", Name: "repo", Number: 1}}
		provider := &commentListingForge{adapterForge: adapterForge{cfg: forge.ProviderConfig{Name: "test"}}, complete: true}
		adapter, err := NewForgeAdapter(resolvePolicy, provider, repos, base, work)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := adapter.ListComments(ctx, 7); err == nil {
			t.Fatal("resolve-issue read a pull request comment listing")
		}
		if provider.completeCalls != 0 || provider.listCalls != 0 {
			t.Fatal("refused read still reached the provider")
		}
	})

	t.Run("refuses a provider without the listing capability", func(t *testing.T) {
		provider := &commentListingForge{adapterForge: adapterForge{cfg: forge.ProviderConfig{Name: "test"}}, noCapability: true, complete: true}
		adapter, err := NewForgeAdapter(fixPRPolicy, provider, repos, base, work)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := adapter.ListComments(ctx, 7); !errors.Is(err, forge.ErrUnsupported) {
			t.Fatalf("error = %v, want forge.ErrUnsupported", err)
		}
		if provider.completeCalls != 0 || provider.listCalls != 0 {
			t.Fatal("capability-refused read still reached the provider")
		}
	})

	t.Run("fails closed as transient when the listing is incomplete", func(t *testing.T) {
		provider := &commentListingForge{adapterForge: adapterForge{cfg: forge.ProviderConfig{Name: "test"}}, comments: []forge.Comment{{ID: "1", Body: "old"}}, complete: false}
		adapter, err := NewForgeAdapter(fixPRPolicy, provider, repos, base, work)
		if err != nil {
			t.Fatal(err)
		}
		comments, err := adapter.ListComments(ctx, 7)
		if err == nil {
			t.Fatal("accepted an incomplete listing as complete")
		}
		if comments != nil {
			t.Fatalf("incomplete listing returned comments: %#v", comments)
		}
		if !forge.IsTransientAvailability(err) {
			t.Fatalf("error = %v, want transient classification so the post is refused, never read as absence", err)
		}
	})

	t.Run("preserves a transient provider failure's classification", func(t *testing.T) {
		provider := &commentListingForge{adapterForge: adapterForge{cfg: forge.ProviderConfig{Name: "test"}}, completeErr: transientForgeError{}}
		adapter, err := NewForgeAdapter(fixPRPolicy, provider, repos, base, work)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := adapter.ListComments(ctx, 7); !forge.IsTransientAvailability(err) {
			t.Fatalf("error = %v, want transient classification", err)
		}
	})

	t.Run("falls back to the bounded listing without the completeness facet", func(t *testing.T) {
		provider := &boundedCommentForge{adapterForge: adapterForge{cfg: forge.ProviderConfig{Name: "test"}}, comments: []forge.Comment{
			{ID: "1", Body: "marker", Author: "courier-bot"},
			{ID: "2", Body: "theirs", Author: "someone-else"},
			{ID: "3", Body: "unattributed", Author: ""},
		}}
		adapter, err := NewForgeAdapter(fixPRPolicy, provider, repos, base, work)
		if err != nil {
			t.Fatal(err)
		}
		comments, err := adapter.ListComments(ctx, 7)
		if err != nil {
			t.Fatalf("ListComments: %v", err)
		}
		if len(comments) != 2 || comments[0].ID != "1" || comments[1].ID != "3" {
			t.Fatalf("comments = %#v, want the bounded listing under the same provenance filter: the publisher's own comment and the unattributed one, never the verified foreign author", comments)
		}
		if provider.listCalls != 1 {
			t.Fatalf("bounded listing calls = %d, want one", provider.listCalls)
		}
	})
}

// boundedCommentForge is a provider double that offers only the bounded comment
// listing, without the completeness facet, so a test pins the adapter's fallback
// to ListComments for providers that never truncate.
type boundedCommentForge struct {
	adapterForge
	comments  []forge.Comment
	listCalls int
}

func (f *boundedCommentForge) AuthenticatedPublisher(context.Context, string) (string, error) {
	return "courier-bot", nil
}

func (f *boundedCommentForge) ListComments(_ context.Context, _ forge.PullRequestRef) ([]forge.Comment, error) {
	f.listCalls++
	return append([]forge.Comment(nil), f.comments...), nil
}
