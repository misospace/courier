package broker

import (
	"context"
	"errors"
	"testing"

	"github.com/misospace/courier/internal/forge"
)

// commentForge is a provider that can comment on a pull request.
type commentForge struct {
	adapterForge
	commented []string
	refs      []forge.PullRequestRef
}

func (f *commentForge) Capabilities() forge.Capabilities {
	return forge.NewCapabilities(forge.CapabilityReadPullRequest, forge.CapabilityCreatePullRequest, forge.CapabilityUpdatePullRequest, forge.CapabilityComment)
}

func (f *commentForge) CommentPullRequest(_ context.Context, ref forge.PullRequestRef, body string) (forge.Comment, error) {
	f.refs = append(f.refs, ref)
	f.commented = append(f.commented, body)
	return forge.Comment{ID: "c1", Body: body}, nil
}

// TestForgeAdapterCommentPullRequestIsPinnedAndCapabilityGated pins the
// adapter's comment path: the comment lands on the pinned pull request, an
// empty body never reaches the provider, and a provider without the comment
// capability fails closed.
func TestForgeAdapterCommentPullRequestIsPinnedAndCapabilityGated(t *testing.T) {
	base := forge.Repository{ID: "1", Canonical: "org/repo", DefaultRef: "main"}
	repos := adapterRepos{repos: map[string]forge.Repository{base.Canonical: base}}
	provider := &commentForge{adapterForge: adapterForge{cfg: forge.ProviderConfig{Name: "test"}}}
	policy := Policy{RunUID: "uid", Mode: ModeRebase, Provider: "test", BaseRepo: base.Canonical, BaseRef: "main", BaseOID: "base-oid", WorkRepo: base.Canonical, WorkRef: "branch", WorkAnchorOID: "work-oid", HeadAnchorOID: "work-oid", PRNumber: 7}
	adapter, err := NewForgeAdapter(policy, provider, repos, base, base)
	if err != nil {
		t.Fatal(err)
	}
	comment, err := adapter.CommentPullRequest(context.Background(), "a trusted note")
	if err != nil {
		t.Fatalf("comment failed: %v", err)
	}
	if comment.ID != "c1" {
		t.Fatalf("unexpected comment: %#v", comment)
	}
	if len(provider.refs) != 1 || provider.refs[0].Repo != base.Canonical || provider.refs[0].Number != 7 {
		t.Fatalf("comment reached the wrong pull request: %#v", provider.refs)
	}
	if len(provider.commented) != 1 || provider.commented[0] != "a trusted note" {
		t.Fatalf("comment bodies = %#v", provider.commented)
	}
	if _, err := adapter.CommentPullRequest(context.Background(), "   "); err == nil {
		t.Fatal("accepted an empty comment body")
	}
	if len(provider.commented) != 1 {
		t.Fatalf("refused comment reached the provider: %#v", provider.commented)
	}

	resolve := Policy{RunUID: "uid", Mode: ModeResolveIssue, Provider: "test", BaseRepo: base.Canonical, BaseRef: "main", BaseOID: "base-oid", WorkRepo: base.Canonical, WorkRef: "branch", SourceIssue: SourceIssue{Owner: "org", Name: "repo", Number: 1}}
	resolveAdapter, err := NewForgeAdapter(resolve, provider, repos, base, base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := resolveAdapter.CommentPullRequest(context.Background(), "note"); err == nil {
		t.Fatal("commented under a policy that may not comment")
	}

	// A provider that does not advertise the comment capability fails closed.
	plain := &adapterForge{cfg: forge.ProviderConfig{Name: "test"}}
	plainAdapter, err := NewForgeAdapter(policy, plain, repos, base, base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := plainAdapter.CommentPullRequest(context.Background(), "note"); err == nil {
		t.Fatal("commented through a provider without the comment capability")
	} else if !errors.Is(err, forge.ErrUnsupported) {
		t.Fatalf("unexpected refusal: %v", err)
	}
}
