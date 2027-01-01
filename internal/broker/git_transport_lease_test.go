package broker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	couriergit "github.com/misospace/courier/internal/git"
)

// TestGitTransportPushLeaseRewritesWithTheLeaseAndRefusesAStaleLease covers
// the transport's leased publication: the rewrite lands under the lease, and
// a branch that moved under the lease is refused rather than overwritten.
func TestGitTransportPushLeaseRewritesWithTheLeaseAndRefusesAStaleLease(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	remote := filepath.Join(root, "trusted.git")
	repo := filepath.Join(root, "source")
	gitTransportCommand(t, "", "init", "--bare", remote)
	gitTransportCommand(t, "", "init", repo)
	gitTransportCommand(t, repo, "config", "user.email", "test@example.invalid")
	gitTransportCommand(t, repo, "config", "user.name", "test")
	if err := os.WriteFile(filepath.Join(repo, "file"), []byte("base\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	gitTransportCommand(t, repo, "add", "file")
	gitTransportCommand(t, repo, "commit", "-m", "base")
	gitTransportCommand(t, repo, "branch", "-M", "main")
	base := strings.TrimSpace(string(gitTransportCommand(t, repo, "rev-parse", "HEAD")))
	if err := os.WriteFile(filepath.Join(repo, "work"), []byte("work\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	gitTransportCommand(t, repo, "add", "--all", "--", ".")
	gitTransportCommand(t, repo, "commit", "-m", "work")
	published := strings.TrimSpace(string(gitTransportCommand(t, repo, "rev-parse", "HEAD")))
	gitTransportCommand(t, repo, "push", remote, "HEAD:refs/heads/work")
	gitTransportCommand(t, repo, "checkout", "-b", "rewrite", base)
	if err := os.WriteFile(filepath.Join(repo, "file"), []byte("rewritten\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	gitTransportCommand(t, repo, "add", "--all", "--", ".")
	gitTransportCommand(t, repo, "commit", "-m", "rewrite")
	proposed := strings.TrimSpace(string(gitTransportCommand(t, repo, "rev-parse", "HEAD")))
	bundle := filepath.Join(root, "proposal.bundle")
	gitTransportCommand(t, repo, "bundle", "create", bundle, "rewrite")
	gitBroker, err := couriergit.NewBroker(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(gitBroker.Directory())
	if err := gitBroker.ImportBundleForLease(ctx, bundle, proposed, published); err != nil {
		t.Fatalf("ImportBundleForLease: %v", err)
	}

	policy := Policy{RunUID: "run", Mode: ModeRebase, Provider: "test", BaseRepo: "org/project", BaseRef: "main", BaseOID: base, WorkRepo: "org/project", WorkRef: "work", WorkAnchorOID: published, HeadAnchorOID: published, PRNumber: 7}
	pusher, err := NewGitPusher(ctx, GitTransportConfig{Policy: policy, Git: gitBroker, Resolver: staticGitEndpoints{"org/project": remote}})
	if err != nil {
		t.Fatalf("NewGitPusher: %v", err)
	}
	if err := pusher.PushLease(ctx, "org/project", policy.WorkRef, proposed, published); err != nil {
		t.Fatalf("PushLease: %v", err)
	}
	if got := strings.TrimSpace(string(gitTransportCommand(t, "", "--git-dir", remote, "rev-parse", "refs/heads/work"))); got != proposed {
		t.Fatalf("remote tip = %s, want the rewritten commit %s", got, proposed)
	}

	// A concurrent writer moves the branch: the lease is stale now.
	gitTransportCommand(t, repo, "checkout", "-b", "foreign", base)
	if err := os.WriteFile(filepath.Join(repo, "foreign"), []byte("foreign\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	gitTransportCommand(t, repo, "add", "--all", "--", ".")
	gitTransportCommand(t, repo, "commit", "-m", "foreign")
	foreign := strings.TrimSpace(string(gitTransportCommand(t, repo, "rev-parse", "HEAD")))
	gitTransportCommand(t, repo, "push", "--force", remote, "HEAD:refs/heads/work")

	err = pusher.PushLease(ctx, "org/project", policy.WorkRef, proposed, published)
	if !errors.Is(err, couriergit.ErrPushLeaseRefused) {
		t.Fatalf("stale lease answer = %v, want a refused lease", err)
	}
	if got := strings.TrimSpace(string(gitTransportCommand(t, "", "--git-dir", remote, "rev-parse", "refs/heads/work"))); got != foreign {
		t.Fatalf("remote tip = %s, want the concurrent writer's commit %s", got, foreign)
	}

	// The destination stays pinned to the work repository and ref.
	if err := pusher.PushLease(ctx, "org/project", "main", proposed, published); err == nil {
		t.Fatal("accepted the base ref as a leased publication target")
	}
	if err := pusher.PushLease(ctx, "other/project", policy.WorkRef, proposed, published); err == nil {
		t.Fatal("accepted an unpinned repository as a leased publication target")
	}
}
