package git

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestBrokerPushWithLeaseRewritesHistoryAndRefusesAStaleLease covers the
// leased publication's transport contract: the push rewrites the remote
// branch's history under the lease, and a branch that moved under the lease
// makes the push fail instead of overwriting the concurrent writer.
func TestBrokerPushWithLeaseRewritesHistoryAndRefusesAStaleLease(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	remote := filepath.Join(root, "remote.git")
	source := filepath.Join(root, "source")
	initBare(t, remote)
	initRepo(t, source)
	writeFile(t, filepath.Join(source, "base.txt"), "base\n")
	commit(t, source, "base")
	git(t, source, "branch", "-M", "main")
	base := strings.TrimSpace(string(mustGit(t, source, "rev-parse", "HEAD")))
	writeFile(t, filepath.Join(source, "work.txt"), "work\n")
	commit(t, source, "work")
	published := strings.TrimSpace(string(mustGit(t, source, "rev-parse", "HEAD")))
	git(t, source, "push", remote, "HEAD:refs/heads/work")

	// A rewritten history: the same base with a different change, so the
	// rewritten commit does not descend from the published tip.
	git(t, source, "checkout", "-b", "rewrite", base)
	writeFile(t, filepath.Join(source, "base.txt"), "rewritten\n")
	commit(t, source, "rewrite")
	proposed := strings.TrimSpace(string(mustGit(t, source, "rev-parse", "HEAD")))
	bundle := filepath.Join(root, "rewrite.bundle")
	git(t, source, "bundle", "create", bundle, "HEAD")

	broker, err := NewBroker(ctx, root)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	defer os.RemoveAll(broker.Directory())
	if err := broker.ImportBundleForLease(ctx, bundle, proposed, published); err != nil {
		t.Fatalf("ImportBundleForLease: %v", err)
	}
	if err := broker.PushWithLease(ctx, remote, "work", proposed, published, "", ""); err != nil {
		t.Fatalf("PushWithLease: %v", err)
	}
	if got := strings.TrimSpace(string(mustGit(t, remote, "rev-parse", "refs/heads/work"))); got != proposed {
		t.Fatalf("remote tip = %s, want the rewritten commit %s", got, proposed)
	}

	// A concurrent writer moves the remote branch: the lease is stale now.
	git(t, source, "checkout", "-b", "foreign", base)
	writeFile(t, filepath.Join(source, "foreign.txt"), "foreign\n")
	git(t, source, "add", "--all", "--", ".")
	git(t, source, "commit", "-m", "foreign")
	foreign := strings.TrimSpace(string(mustGit(t, source, "rev-parse", "HEAD")))
	git(t, source, "push", "--force", remote, "HEAD:refs/heads/work")

	err = broker.PushWithLease(ctx, remote, "work", proposed, published, "", "")
	if !errors.Is(err, ErrPushLeaseRefused) {
		t.Fatalf("stale lease answer = %v, want a refused lease", err)
	}
	if got := strings.TrimSpace(string(mustGit(t, remote, "rev-parse", "refs/heads/work"))); got != foreign {
		t.Fatalf("remote tip = %s, want the concurrent writer's commit %s", got, foreign)
	}
}

// TestBrokerImportBundleForLeaseAcceptsARewriteTheOrdinaryImportRejects
// pins the difference between the two import paths: an ordinary publication
// is fast-forward only, while a leased publication stages a rewrite whose
// history does not descend from the leased tip.
func TestBrokerImportBundleForLeaseAcceptsARewriteTheOrdinaryImportRejects(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	source := filepath.Join(root, "source")
	initRepo(t, source)
	writeFile(t, filepath.Join(source, "file.txt"), "base\n")
	commit(t, source, "base")
	base := strings.TrimSpace(string(mustGit(t, source, "rev-parse", "HEAD")))
	writeFile(t, filepath.Join(source, "file.txt"), "work\n")
	commit(t, source, "work")
	published := strings.TrimSpace(string(mustGit(t, source, "rev-parse", "HEAD")))
	git(t, source, "checkout", "-b", "rewrite", base)
	writeFile(t, filepath.Join(source, "file.txt"), "rewritten\n")
	commit(t, source, "rewrite")
	proposed := strings.TrimSpace(string(mustGit(t, source, "rev-parse", "HEAD")))
	bundle := filepath.Join(root, "rewrite.bundle")
	git(t, source, "bundle", "create", bundle, "HEAD")

	broker, err := NewBroker(ctx, root)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	defer os.RemoveAll(broker.Directory())
	if err := broker.ImportBundle(ctx, bundle, proposed, published); err == nil {
		t.Fatal("the ordinary import accepted a rewrite")
	}
	if err := broker.ImportBundleForLease(ctx, bundle, proposed, published); err != nil {
		t.Fatalf("ImportBundleForLease rejected a rewrite: %v", err)
	}
	if err := broker.ImportBundleForLease(ctx, bundle, proposed, "not-an-oid"); err == nil {
		t.Fatal("the lease import accepted an invalid expected tip")
	}
}

// TestBrokerPushWithLeaseRejectsInvalidInputs keeps the leased push's input
// validation as strict as the ordinary push's.
func TestBrokerPushWithLeaseRejectsInvalidInputs(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	remote := filepath.Join(root, "remote.git")
	source := filepath.Join(root, "source")
	initBare(t, remote)
	initRepo(t, source)
	writeFile(t, filepath.Join(source, "file.txt"), "one\n")
	commit(t, source, "one")
	base := strings.TrimSpace(string(mustGit(t, source, "rev-parse", "HEAD")))
	broker, err := NewBroker(ctx, root)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	defer os.RemoveAll(broker.Directory())
	if err := broker.PushWithLease(ctx, remote, "work", base, "", "", ""); err == nil {
		t.Fatal("accepted an empty lease")
	}
	if err := broker.PushWithLease(ctx, remote, "work", base, "not-an-oid", "", ""); err == nil {
		t.Fatal("accepted an invalid lease object ID")
	}
	if err := broker.PushWithLease(ctx, remote, "-f", base, base, "", ""); err == nil {
		t.Fatal("accepted a hostile ref")
	}
	if err := broker.PushWithLease(ctx, "https://user:secret@example.invalid/repo.git", "work", base, base, "", ""); err == nil {
		t.Fatal("accepted URL userinfo")
	} else if strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "user") {
		t.Fatalf("error leaked URL credentials: %v", err)
	}
	if err := broker.PushWithLease(ctx, remote, "work", "not-an-oid", base, "", ""); err == nil {
		t.Fatal("accepted an invalid proposed commit")
	}
}
