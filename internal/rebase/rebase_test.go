package rebase

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/misospace/courier/internal/git"
)

// TestMain isolates git from the developer's global and system config and
// pins the identity the scripted rebase continue commits with, exactly as
// internal/git's suite does.
func TestMain(m *testing.M) {
	home, err := os.MkdirTemp("", "courier-rebase-test-")
	if err != nil {
		panic(err)
	}
	for key, value := range map[string]string{
		"GIT_CONFIG_GLOBAL":   filepath.Join(home, "gitconfig"),
		"GIT_CONFIG_NOSYSTEM": "1",
		"GIT_AUTHOR_NAME":     "Courier Rebase Test",
		"GIT_AUTHOR_EMAIL":    "courier-rebase-test@example.invalid",
		"GIT_COMMITTER_NAME":  "Courier Rebase Test",
		"GIT_COMMITTER_EMAIL": "courier-rebase-test@example.invalid",
	} {
		if err := os.Setenv(key, value); err != nil {
			panic(err)
		}
	}
	code := m.Run()
	_ = os.RemoveAll(home)
	os.Exit(code)
}

func runGit(t *testing.T, directory string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = directory
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("git %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return strings.TrimSpace(string(out))
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// fixture builds a base repository with a moved main and a PR branch off the
// original main. mainEdits and prEdits apply after the shared first commit,
// so the PR branch is one base move behind and the edits decide whether the
// replay conflicts.
type fixture struct {
	origin    string // the remote repository (also the base repo)
	workspace string // the prepared clone
	base      string // the base branch tip's ref name ("main")
	branch    string // the PR head branch
	head      string // the remote head OID observed at admission
}

func newFixture(t *testing.T, mainEdits, prEdits map[string]string) fixture {
	t.Helper()
	origin := t.TempDir()
	runGit(t, origin, "init", "--initial-branch=main")
	runGit(t, origin, "config", "user.name", "Courier Rebase Test")
	runGit(t, origin, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(origin, "shared.txt"), "one\ntwo\nthree\n")
	writeFile(t, filepath.Join(origin, "code.go"), "package main\n\nfunc main() {\n\tx := 1\n\t_ = x\n}\n")
	// notes.md exists in the shared base so both-side edits of it are content
	// conflicts, not add/add conflicts: the mechanical rules classify the
	// former, and an add/add carries no base content to prove anything with.
	writeFile(t, filepath.Join(origin, "notes.md"), "intro\n# header\nbody\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "base")
	runGit(t, origin, "checkout", "-b", "pr-branch")
	for path, content := range prEdits {
		writeFile(t, filepath.Join(origin, path), content)
	}
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "pr change")
	runGit(t, origin, "checkout", "main")
	for path, content := range mainEdits {
		writeFile(t, filepath.Join(origin, path), content)
	}
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "main move")
	// writer-branch gives the contention test a branch to move the PR ref to.
	runGit(t, origin, "branch", "writer-branch")

	head := runGit(t, origin, "rev-parse", "pr-branch")
	workspace := filepath.Join(t.TempDir(), "ws")
	if _, err := git.Prepare(context.Background(), git.PrepareOptions{
		RemoteURL: origin,
		Directory: workspace,
		Base:      "main",
		Branch:    "pr-branch",
		// The rebase execution path adopts the branch verbatim: preparation
		// must never start the merge fix-pr would (#715).
		SkipBaseSync: true,
	}); err != nil {
		t.Fatal(err)
	}
	return fixture{origin: origin, workspace: workspace, base: "main", branch: "pr-branch", head: head}
}

// newEquivalentDropFixture builds a PR branch whose first commit carries a
// patch the upstream base already has, and whose second commit is unique to
// the PR. The upstream twin of the first commit landed after the branch point,
// so it is not in the PR branch's history: the replay drops the equivalent
// commit as previously applied and the PR's commit count falls by one.
func newEquivalentDropFixture(t *testing.T) fixture {
	t.Helper()
	origin := t.TempDir()
	runGit(t, origin, "init", "--initial-branch=main")
	runGit(t, origin, "config", "user.name", "Courier Rebase Test")
	runGit(t, origin, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(origin, "base.txt"), "base\n")
	// The dependency bump lives in go.sum. The fixture has no go.mod, so the
	// bounded build check never runs here.
	writeFile(t, filepath.Join(origin, "go.sum"), "example.com/one v1.0.0 h1:one\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "base")
	runGit(t, origin, "checkout", "-b", "pr-branch")
	writeFile(t, filepath.Join(origin, "go.sum"), "example.com/one v1.0.0 h1:one\nexample.com/two v2.0.0 h1:two\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "bump dependency")
	writeFile(t, filepath.Join(origin, "pr.txt"), "pr content\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "pr change")
	// The same bump lands upstream, independently, after the branch point.
	runGit(t, origin, "checkout", "main")
	writeFile(t, filepath.Join(origin, "go.sum"), "example.com/one v1.0.0 h1:one\nexample.com/two v2.0.0 h1:two\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "upstream dependency bump")
	runGit(t, origin, "branch", "writer-branch")
	return prepareFixture(t, origin)
}

// newMergeFixture builds a PR branch that merged the base and then fell
// behind it again: the replay flattens the sync merge, so the PR's commit
// count falls while every PR change survives in the branch content.
func newMergeFixture(t *testing.T) fixture {
	t.Helper()
	origin := t.TempDir()
	runGit(t, origin, "init", "--initial-branch=main")
	runGit(t, origin, "config", "user.name", "Courier Rebase Test")
	runGit(t, origin, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(origin, "base.txt"), "base\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "base")
	runGit(t, origin, "checkout", "-b", "pr-branch")
	writeFile(t, filepath.Join(origin, "pr.txt"), "pr content\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "pr change")
	runGit(t, origin, "checkout", "main")
	writeFile(t, filepath.Join(origin, "main.txt"), "main content\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "main move")
	// The PR branch merges the base, and the base moves again afterwards:
	// the branch is behind the base tip and its history carries a merge.
	runGit(t, origin, "checkout", "pr-branch")
	runGit(t, origin, "merge", "--no-edit", "main")
	runGit(t, origin, "checkout", "main")
	writeFile(t, filepath.Join(origin, "later.txt"), "later content\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "later main move")
	runGit(t, origin, "branch", "writer-branch")
	return prepareFixture(t, origin)
}

// prepareFixture clones the origin the way the rebase lane prepares a
// workspace — adopting the PR branch verbatim, without the base merge the
// fix-pr path would start — and records the admission head.
func prepareFixture(t *testing.T, origin string) fixture {
	t.Helper()
	head := runGit(t, origin, "rev-parse", "pr-branch")
	workspace := filepath.Join(t.TempDir(), "ws")
	if _, err := git.Prepare(context.Background(), git.PrepareOptions{
		RemoteURL: origin,
		Directory: workspace,
		Base:      "main",
		Branch:    "pr-branch",
		// The rebase execution path adopts the branch verbatim: preparation
		// must never start the merge fix-pr would (#715).
		SkipBaseSync: true,
	}); err != nil {
		t.Fatal(err)
	}
	return fixture{origin: origin, workspace: workspace, base: "main", branch: "pr-branch", head: head}
}

func execute(t *testing.T, f fixture, expectedHead string) Result {
	t.Helper()
	result, err := Execute(context.Background(), Options{
		Repo:         "acme/widgets",
		Base:         f.base,
		Branch:       f.branch,
		ExpectedHead: expectedHead,
		Workspace:    f.workspace,
		RemoteURL:    f.origin,
		CheckTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	return result
}

func remoteHead(t *testing.T, f fixture) string {
	t.Helper()
	head, exists, err := git.RemoteBranchHead(context.Background(), f.origin, f.branch)
	if err != nil || !exists {
		t.Fatalf("remote head: %v (exists=%v)", err, exists)
	}
	return head
}

// reclone prepares a fresh workspace from the fixture's origin, exactly as a
// fresh pod's preparation would.
func reclone(t *testing.T, f fixture) fixture {
	t.Helper()
	workspace := filepath.Join(t.TempDir(), "ws")
	if _, err := git.Prepare(context.Background(), git.PrepareOptions{
		RemoteURL: f.origin, Directory: workspace, Base: f.base, Branch: f.branch, SkipBaseSync: true,
	}); err != nil {
		t.Fatal(err)
	}
	f.workspace = workspace
	return f
}

// A clean replay publishes the rebased head to the existing PR branch, and
// the workspace preparation that preceded it started no merge.
func TestMechanicalRebasePublishesThroughLease(t *testing.T) {
	f := newFixture(t,
		map[string]string{"other.txt": "main content\n"},
		map[string]string{"pr.txt": "pr content\n"},
	)
	ws := &git.Workspace{Directory: f.workspace, Base: f.base}
	if merged, err := ws.MergeInProgress(context.Background()); err != nil || merged {
		t.Fatalf("merge in progress = %v (%v); preparation must never merge for rebase", merged, err)
	}
	if contained, err := ws.ContainsBase(context.Background()); err != nil || contained {
		t.Fatalf("contains base = %v (%v); the adopted branch must stay unsynced", contained, err)
	}
	result := execute(t, f, f.head)
	if result.Outcome != OutcomePublished {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if result.Head == "" || result.Head == f.head {
		t.Fatalf("head = %q, want a new rebased head", result.Head)
	}
	if result.LeaseHead != f.head {
		t.Fatalf("lease head = %q, want the admission head %q", result.LeaseHead, f.head)
	}
	if got := remoteHead(t, f); got != result.Head {
		t.Fatalf("remote head = %q, want the published head", got)
	}
	ws = &git.Workspace{Directory: f.workspace, Base: f.base}
	contained, err := ws.ContainsBase(context.Background())
	if err != nil || !contained {
		t.Fatalf("rebased branch contains base = %v (%v)", contained, err)
	}
	// The remote never gained a ref: publication went to the one existing branch.
	exists, err := git.RemoteBranchExists(context.Background(), f.origin, "never-created")
	if err != nil || exists {
		t.Fatalf("unexpected branch creation check result %v (%v)", exists, err)
	}
}

// A PR commit whose patch the upstream base already carries is dropped by the
// replay as previously applied, so the PR's commit count falls by one. That
// drop is the upstream's own patch, not lost work: the attempt publishes and
// the published branch still carries the PR's unique commit.
func TestRebasePublishesWhenReplayDropsAnUpstreamEquivalentCommit(t *testing.T) {
	f := newEquivalentDropFixture(t)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomePublished {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if got := remoteHead(t, f); got != result.Head {
		t.Fatalf("remote head = %q, want the published head %q", got, result.Head)
	}
	published := reclone(t, f)
	ws := &git.Workspace{Directory: published.workspace, Base: published.base}
	count, err := ws.CommitCount(context.Background(), ws.BaseRevisionRef(), "HEAD")
	if err != nil {
		t.Fatalf("CommitCount: %v", err)
	}
	if count != 1 {
		t.Fatalf("published commit count over the base = %d, want only the PR's unique commit", count)
	}
	data, err := os.ReadFile(filepath.Join(published.workspace, "pr.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "pr content\n" {
		t.Fatalf("published pr.txt = %q, want the PR's own content", data)
	}
}

// Flattening a base-sync merge falls the commit count, and the merge-back
// proves nothing was lost: the attempt publishes the flattened branch with
// every PR change intact.
func TestRebasePublishesWhenReplayFlattensABaseSyncMerge(t *testing.T) {
	f := newMergeFixture(t)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomePublished {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	published := reclone(t, f)
	data, err := os.ReadFile(filepath.Join(published.workspace, "pr.txt"))
	if err != nil || string(data) != "pr content\n" {
		t.Fatalf("published pr.txt = %q (%v), want the PR's own content", data, err)
	}
	data, err = os.ReadFile(filepath.Join(published.workspace, "later.txt"))
	if err != nil || string(data) != "later content\n" {
		t.Fatalf("published later.txt = %q (%v), want the moved base content", data, err)
	}
}

// newRevertedUpstreamFixture builds a PR branch whose first commit carries a
// dependency bump and whose second commit is unique to the PR. The upstream
// takes the same bump independently after the branch point — so the replay
// drops the PR's commit as previously applied and the count falls by one —
// and then reverts it, so the upstream tip no longer carries the change.
func newRevertedUpstreamFixture(t *testing.T) fixture {
	t.Helper()
	origin := t.TempDir()
	runGit(t, origin, "init", "--initial-branch=main")
	runGit(t, origin, "config", "user.name", "Courier Rebase Test")
	runGit(t, origin, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(origin, "base.txt"), "base\n")
	writeFile(t, filepath.Join(origin, "go.sum"), "example.com/one v1.0.0 h1:one\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "base")
	runGit(t, origin, "checkout", "-b", "pr-branch")
	writeFile(t, filepath.Join(origin, "go.sum"), "example.com/one v1.0.0 h1:one\nexample.com/two v2.0.0 h1:two\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "bump dependency")
	writeFile(t, filepath.Join(origin, "pr.txt"), "pr content\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "pr change")
	// The same bump lands upstream independently, then upstream reverts it:
	// git's patch equivalence still marks the PR's bump as upstream-carried,
	// but the tip no longer carries the change.
	runGit(t, origin, "checkout", "main")
	writeFile(t, filepath.Join(origin, "go.sum"), "example.com/one v1.0.0 h1:one\nexample.com/two v2.0.0 h1:two\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "upstream dependency bump")
	runGit(t, origin, "revert", "--no-edit", "HEAD")
	runGit(t, origin, "branch", "writer-branch")
	return prepareFixture(t, origin)
}

// newMaskedMergeFixture builds a PR branch whose history carries a merge
// commit with a merge-only edit, plus an empty commit whose twin landed
// upstream. The replay flattens the merge and keeps the empty commit, so the
// count fall matches the one upstream-equivalent commit while the merge-only
// edit is lost: matching totals cannot tell the two apart.
func newMaskedMergeFixture(t *testing.T) fixture {
	t.Helper()
	origin := t.TempDir()
	runGit(t, origin, "init", "--initial-branch=main")
	runGit(t, origin, "config", "user.name", "Courier Rebase Test")
	runGit(t, origin, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(origin, "base.txt"), "base\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "base")
	runGit(t, origin, "checkout", "-b", "pr-branch")
	runGit(t, origin, "commit", "--allow-empty", "-m", "pr empty")
	writeFile(t, filepath.Join(origin, "f.txt"), "pr content\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "pr change")
	runGit(t, origin, "checkout", "main")
	writeFile(t, filepath.Join(origin, "main.txt"), "main content\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "main move")
	// The PR branch merges the base with a merge-only edit, and the base moves
	// again afterwards: the branch is behind the base tip and carries a merge.
	runGit(t, origin, "checkout", "pr-branch")
	runGit(t, origin, "merge", "--no-commit", "main")
	writeFile(t, filepath.Join(origin, "merge-only.txt"), "merge-only content\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "merge with merge-only edit")
	runGit(t, origin, "checkout", "main")
	runGit(t, origin, "commit", "--allow-empty", "-m", "upstream empty")
	runGit(t, origin, "branch", "writer-branch")
	return prepareFixture(t, origin)
}

// A drop git's patch equivalence explains can still lose the change: upstream
// added the PR's patch and later reverted it, so the tip no longer carries it.
// Merging the pre-rebase head back moves the rebased tree, and the verifier
// must refuse instead of publishing a branch with neither the commit nor its
// change.
func TestRebaseRefusesWhenUpstreamRevertedAnEquivalentCommit(t *testing.T) {
	f := newRevertedUpstreamFixture(t)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomeFailed {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if !strings.Contains(result.Reason, "provably carry") {
		t.Fatalf("reason = %q, want the lost-change refusal named", result.Reason)
	}
	if got := remoteHead(t, f); got != f.head {
		t.Fatalf("remote head = %q, want the untouched admission head", got)
	}
}

// Flattening this merge loses the resolution made only in the merge; the
// equivalent empty commit upstream is no compensation for that loss. The
// merge-back re-applies the merge-only file and moves the tree, and the
// verifier must refuse instead of publishing.
func TestRebaseRefusesWhenAnEquivalentCommitMasksAMergeFlatten(t *testing.T) {
	f := newMaskedMergeFixture(t)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomeFailed {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if !strings.Contains(result.Reason, "provably carry") {
		t.Fatalf("reason = %q, want the lost-change refusal named", result.Reason)
	}
	if got := remoteHead(t, f); got != f.head {
		t.Fatalf("remote head = %q, want the untouched admission head", got)
	}
}

// newPartialCarryFixture builds a PR branch with a dependency bump and a
// second commit editing two files; upstream takes the bump and independently
// makes the edit to one of them. The replay drops the bump and shrinks the
// second commit to the other file's edit — a retained commit whose
// upstream-carried portion no longer appears in the replayed patch.
func newPartialCarryFixture(t *testing.T) fixture {
	t.Helper()
	origin := t.TempDir()
	runGit(t, origin, "init", "--initial-branch=main")
	runGit(t, origin, "config", "user.name", "Courier Rebase Test")
	runGit(t, origin, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(origin, "base.txt"), "base\n")
	writeFile(t, filepath.Join(origin, "go.sum"), "example.com/one v1.0.0 h1:one\n")
	writeFile(t, filepath.Join(origin, "x.txt"), "x-old\n")
	writeFile(t, filepath.Join(origin, "y.txt"), "y-old\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "base")
	runGit(t, origin, "checkout", "-b", "pr-branch")
	writeFile(t, filepath.Join(origin, "go.sum"), "example.com/one v1.0.0 h1:one\nexample.com/two v2.0.0 h1:two\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "bump dependency")
	writeFile(t, filepath.Join(origin, "x.txt"), "x-new\n")
	writeFile(t, filepath.Join(origin, "y.txt"), "y-new\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "edit X and Y")
	runGit(t, origin, "checkout", "main")
	writeFile(t, filepath.Join(origin, "go.sum"), "example.com/one v1.0.0 h1:one\nexample.com/two v2.0.0 h1:two\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "upstream dependency bump")
	writeFile(t, filepath.Join(origin, "x.txt"), "x-new\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "upstream edit X")
	runGit(t, origin, "branch", "writer-branch")
	return prepareFixture(t, origin)
}

// A retained commit whose replay shrank — upstream independently carried part
// of its patch — loses no work: the count fell once, the merge-back finds
// every change in the branch content, and the attempt publishes.
func TestRebasePublishesWhenUpstreamTookPartOfARetainedCommit(t *testing.T) {
	f := newPartialCarryFixture(t)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomePublished {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	published := reclone(t, f)
	for path, want := range map[string]string{
		"go.sum": "example.com/one v1.0.0 h1:one\nexample.com/two v2.0.0 h1:two\n",
		"x.txt":  "x-new\n",
		"y.txt":  "y-new\n",
	} {
		data, err := os.ReadFile(filepath.Join(published.workspace, path))
		if err != nil || string(data) != want {
			t.Fatalf("published %s = %q (%v), want %q", path, data, err, want)
		}
	}
}

// newRevertedTwinFlipFixture builds the ambiguous case no commit-granular
// reconciliation can decide: the PR fixes one line, moves another to the same
// pre-fix text, then fixes it too — and upstream independently makes and
// reverts the first fix. Git drops the PR's first commit as previously
// applied, and the branch would publish with the first line still unfixed.
func newRevertedTwinFlipFixture(t *testing.T) fixture {
	t.Helper()
	origin := t.TempDir()
	runGit(t, origin, "init", "--initial-branch=main")
	runGit(t, origin, "config", "user.name", "Courier Rebase Test")
	runGit(t, origin, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(origin, "lines.txt"), "dup\nmid\nfixed\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "base")
	runGit(t, origin, "checkout", "-b", "pr-branch")
	writeFile(t, filepath.Join(origin, "lines.txt"), "fixed\nmid\nfixed\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "fix the first line")
	writeFile(t, filepath.Join(origin, "lines.txt"), "fixed\nmid\ndup\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "move the third line to dup")
	writeFile(t, filepath.Join(origin, "lines.txt"), "fixed\nmid\nfixed\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "fix the third line too")
	runGit(t, origin, "checkout", "main")
	writeFile(t, filepath.Join(origin, "lines.txt"), "fixed\nmid\nfixed\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "upstream fix the first line")
	writeFile(t, filepath.Join(origin, "lines.txt"), "dup\nmid\nfixed\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "upstream revert the first-line fix")
	runGit(t, origin, "branch", "writer-branch")
	return prepareFixture(t, origin)
}

// When two PR commits share one context-free change identity and upstream
// carries and reverts one of them, no ordering or tip evidence can say which
// the dropped commit was — but the content verdict needs no such guess: the
// first line's fix is missing from the branch, the merge-back re-applies it,
// and the verifier refuses.
func TestRebaseRefusesWhenAmbiguousDropLostTheFirstTwinEdit(t *testing.T) {
	f := newRevertedTwinFlipFixture(t)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomeFailed {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if !strings.Contains(result.Reason, "provably carry") {
		t.Fatalf("reason = %q, want the lost-change refusal named", result.Reason)
	}
	if got := remoteHead(t, f); got != f.head {
		t.Fatalf("remote head = %q, want the untouched admission head", got)
	}
}

// newEmptyTwinFixture builds a PR branch whose history carries an
// intentionally empty commit whose twin landed upstream, plus a commit whose
// patch the upstream base already carries. The replay keeps the empty commit
// and drops the equivalent one, so the commit count falls by one; git's patch
// equivalence reads the empty commit as equivalent to its twin as well, so
// the totals cannot say which commit went missing.
func newEmptyTwinFixture(t *testing.T) fixture {
	t.Helper()
	origin := t.TempDir()
	runGit(t, origin, "init", "--initial-branch=main")
	runGit(t, origin, "config", "user.name", "Courier Rebase Test")
	runGit(t, origin, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(origin, "base.txt"), "base\n")
	// The dependency bump lives in go.sum. The fixture has no go.mod, so the
	// bounded build check never runs here.
	writeFile(t, filepath.Join(origin, "go.sum"), "example.com/one v1.0.0 h1:one\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "base")
	runGit(t, origin, "checkout", "-b", "pr-branch")
	runGit(t, origin, "commit", "--allow-empty", "-m", "pr empty")
	writeFile(t, filepath.Join(origin, "go.sum"), "example.com/one v1.0.0 h1:one\nexample.com/two v2.0.0 h1:two\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "bump dependency")
	writeFile(t, filepath.Join(origin, "pr.txt"), "pr content\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "pr change")
	// The upstream takes the same bump independently and carries an empty
	// commit of its own. Neither twin is in the PR branch's history.
	runGit(t, origin, "checkout", "main")
	writeFile(t, filepath.Join(origin, "go.sum"), "example.com/one v1.0.0 h1:one\nexample.com/two v2.0.0 h1:two\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "upstream dependency bump")
	runGit(t, origin, "commit", "--allow-empty", "-m", "upstream empty")
	runGit(t, origin, "branch", "writer-branch")
	return prepareFixture(t, origin)
}

// A PR history that carries an intentionally empty commit whose twin landed
// upstream, plus a commit whose patch the upstream base already has: the
// replay keeps the empty commit and drops the equivalent one. The totals
// cannot say which commit went missing, and content does not care: nothing
// was lost, and the attempt publishes.
func TestRebasePublishesWhenAnEmptyCommitMasksTheDroppedCommit(t *testing.T) {
	f := newEmptyTwinFixture(t)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomePublished {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if got := remoteHead(t, f); got != result.Head {
		t.Fatalf("remote head = %q, want the published head %q", got, result.Head)
	}
	published := reclone(t, f)
	ws := &git.Workspace{Directory: published.workspace, Base: published.base}
	count, err := ws.CommitCount(context.Background(), ws.BaseRevisionRef(), "HEAD")
	if err != nil {
		t.Fatalf("CommitCount: %v", err)
	}
	if count != 2 {
		t.Fatalf("published commit count over the base = %d, want the empty commit and the PR's own commit", count)
	}
	data, err := os.ReadFile(filepath.Join(published.workspace, "pr.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "pr content\n" {
		t.Fatalf("published pr.txt = %q, want the PR's own content", data)
	}
}

// newContextDriftFixture builds a PR branch whose first commit carries a
// dependency bump and whose second commit edits a line, and an upstream that
// takes the same bump independently and edits a line inside the PR commit's
// diff context. The replay drops the bump and replays the edit with its
// context moved: the change survived, but the patch texts no longer match.
func newContextDriftFixture(t *testing.T) fixture {
	t.Helper()
	origin := t.TempDir()
	runGit(t, origin, "init", "--initial-branch=main")
	runGit(t, origin, "config", "user.name", "Courier Rebase Test")
	runGit(t, origin, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(origin, "base.txt"), "base\n")
	writeFile(t, filepath.Join(origin, "go.sum"), "example.com/one v1.0.0 h1:one\n")
	writeFile(t, filepath.Join(origin, "work.txt"), "one\ntwo\nthree\nfour\nfive\nsix\nseven\neight\nnine\nten\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "base")
	runGit(t, origin, "checkout", "-b", "pr-branch")
	writeFile(t, filepath.Join(origin, "go.sum"), "example.com/one v1.0.0 h1:one\nexample.com/two v2.0.0 h1:two\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "bump dependency")
	writeFile(t, filepath.Join(origin, "work.txt"), "one\ntwo\nthree\nfour\nfive-pr\nsix\nseven\neight\nnine\nten\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "pr change")
	// The same bump lands upstream independently, and upstream edits a line
	// beside the PR's edit: the replay keeps the PR's change with its context
	// moved, so git's patch equivalence no longer pairs the two.
	runGit(t, origin, "checkout", "main")
	writeFile(t, filepath.Join(origin, "go.sum"), "example.com/one v1.0.0 h1:one\nexample.com/two v2.0.0 h1:two\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "upstream dependency bump")
	writeFile(t, filepath.Join(origin, "work.txt"), "one\ntwo\nthree\nfour\nfive\nsix\nseven\neight-up\nnine\nten\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "upstream line edit")
	runGit(t, origin, "branch", "writer-branch")
	return prepareFixture(t, origin)
}

// A replay whose diff context moved keeps the commit's change, and the count
// fall is explained by the one commit upstream dropped. Reading the retained
// commit as dropped would name a second commit the count never lost and
// refuse a valid rebase: the attempt publishes.
func TestRebasePublishesWhenAnUpstreamEditMovedTheReplayedCommitContext(t *testing.T) {
	f := newContextDriftFixture(t)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomePublished {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if got := remoteHead(t, f); got != result.Head {
		t.Fatalf("remote head = %q, want the published head %q", got, result.Head)
	}
	published := reclone(t, f)
	ws := &git.Workspace{Directory: published.workspace, Base: published.base}
	count, err := ws.CommitCount(context.Background(), ws.BaseRevisionRef(), "HEAD")
	if err != nil {
		t.Fatalf("CommitCount: %v", err)
	}
	if count != 1 {
		t.Fatalf("published commit count over the base = %d, want only the PR's replayed change", count)
	}
	data, err := os.ReadFile(filepath.Join(published.workspace, "work.txt"))
	if err != nil {
		t.Fatal(err)
	}
	want := "one\ntwo\nthree\nfour\nfive-pr\nsix\nseven\neight-up\nnine\nten\n"
	if string(data) != want {
		t.Fatalf("published work.txt = %q, want the PR's edit on the moved context", data)
	}
}

// newModeRevertFixture builds a PR branch whose only commit flips a file's
// exec bit, and an upstream that flips the same bit and reverts it. The
// replay drops the mode-only commit as previously applied, and the tip no
// longer carries the mode change.
func newModeRevertFixture(t *testing.T) fixture {
	t.Helper()
	origin := t.TempDir()
	runGit(t, origin, "init", "--initial-branch=main")
	runGit(t, origin, "config", "user.name", "Courier Rebase Test")
	runGit(t, origin, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(origin, "script.sh"), "one\ntwo\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "base")
	runGit(t, origin, "checkout", "-b", "pr-branch")
	if err := os.Chmod(filepath.Join(origin, "script.sh"), 0o755); err != nil {
		t.Fatal(err)
	}
	runGit(t, origin, "commit", "-am", "flip the exec bit")
	// Upstream takes the same flip independently, then reverts it: git's
	// patch equivalence still marks the PR's flip as upstream-carried, but
	// the tip no longer carries the mode change.
	runGit(t, origin, "checkout", "main")
	if err := os.Chmod(filepath.Join(origin, "script.sh"), 0o755); err != nil {
		t.Fatal(err)
	}
	runGit(t, origin, "commit", "-am", "upstream flip")
	if err := os.Chmod(filepath.Join(origin, "script.sh"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, origin, "commit", "-am", "upstream revert")
	runGit(t, origin, "branch", "writer-branch")
	return prepareFixture(t, origin)
}

// A mode-only drop is a real drop: upstream added the flip and reverted it,
// so the exec bit is lost from the branch. The merge-back compares trees,
// which see the mode, and the verifier must refuse.
func TestRebaseRefusesWhenUpstreamRevertedAModeOnlyCommit(t *testing.T) {
	f := newModeRevertFixture(t)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomeFailed {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if !strings.Contains(result.Reason, "provably carry") {
		t.Fatalf("reason = %q, want the lost-change refusal named", result.Reason)
	}
	if got := remoteHead(t, f); got != f.head {
		t.Fatalf("remote head = %q, want the untouched admission head", got)
	}
}

// newTwinEditsFixture builds a PR branch whose two commits make the same
// context-free one-line replacement at different positions in one file, and
// an upstream that takes the first fix independently. The replay drops the
// first commit and keeps the second: the count falls, and both occurrences
// are fixed in the branch content.
func newTwinEditsFixture(t *testing.T) fixture {
	t.Helper()
	origin := t.TempDir()
	runGit(t, origin, "init", "--initial-branch=main")
	runGit(t, origin, "config", "user.name", "Courier Rebase Test")
	runGit(t, origin, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(origin, "base.txt"), "base\n")
	writeFile(t, filepath.Join(origin, "work.txt"), "one\ndup\nthree\nfour\nfive\ndup\nseven\neight\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "base")
	runGit(t, origin, "checkout", "-b", "pr-branch")
	writeFile(t, filepath.Join(origin, "work.txt"), "one\nfixed\nthree\nfour\nfive\ndup\nseven\neight\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "fix the first dup")
	writeFile(t, filepath.Join(origin, "work.txt"), "one\nfixed\nthree\nfour\nfive\nfixed\nseven\neight\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "fix the second dup")
	// Upstream takes the first fix independently; the second stays the PR's.
	runGit(t, origin, "checkout", "main")
	writeFile(t, filepath.Join(origin, "work.txt"), "one\nfixed\nthree\nfour\nfive\ndup\nseven\neight\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "upstream fix the first dup")
	runGit(t, origin, "branch", "writer-branch")
	return prepareFixture(t, origin)
}

// Twin edits at different positions need no commit-level reconciliation:
// the count fell for the twin upstream took, the branch carries both fixes,
// and the merge-back proves it, so the attempt publishes.
func TestRebasePublishesWhenReplayRetainsOneOfTwoIdenticalChanges(t *testing.T) {
	f := newTwinEditsFixture(t)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomePublished {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if got := remoteHead(t, f); got != result.Head {
		t.Fatalf("remote head = %q, want the published head %q", got, result.Head)
	}
	published := reclone(t, f)
	ws := &git.Workspace{Directory: published.workspace, Base: published.base}
	count, err := ws.CommitCount(context.Background(), ws.BaseRevisionRef(), "HEAD")
	if err != nil {
		t.Fatalf("CommitCount: %v", err)
	}
	if count != 1 {
		t.Fatalf("published commit count over the base = %d, want only the replayed second fix", count)
	}
	data, err := os.ReadFile(filepath.Join(published.workspace, "work.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "one\nfixed\nthree\nfour\nfive\nfixed\nseven\neight\n" {
		t.Fatalf("published work.txt = %q, want both occurrences fixed", data)
	}
}

// newTwinEditsReversedFixture is newTwinEditsFixture with the upstream choice
// reversed: upstream takes the SECOND fix independently, far enough from the
// first that git drops the second commit and replays the first. Which
// original the single replay stands for is unknowable and need not be known:
// both occurrences are fixed in the branch content.
func newTwinEditsReversedFixture(t *testing.T) fixture {
	t.Helper()
	origin := t.TempDir()
	runGit(t, origin, "init", "--initial-branch=main")
	runGit(t, origin, "config", "user.name", "Courier Rebase Test")
	runGit(t, origin, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(origin, "base.txt"), "base\n")
	writeFile(t, filepath.Join(origin, "work.txt"), "one\ndup\nthree\nfour\nfive\ndup\nseven\neight\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "base")
	runGit(t, origin, "checkout", "-b", "pr-branch")
	writeFile(t, filepath.Join(origin, "work.txt"), "one\nfixed\nthree\nfour\nfive\ndup\nseven\neight\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "fix the first dup")
	writeFile(t, filepath.Join(origin, "work.txt"), "one\nfixed\nthree\nfour\nfive\nfixed\nseven\neight\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "fix the second dup")
	// Upstream takes the second fix independently; the first stays the PR's.
	runGit(t, origin, "checkout", "main")
	writeFile(t, filepath.Join(origin, "work.txt"), "one\ndup\nthree\nfour\nfive\nfixed\nseven\neight\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "upstream fix the second dup")
	runGit(t, origin, "branch", "writer-branch")
	return prepareFixture(t, origin)
}

// The verifier must not care which twin the replay stands for: whichever
// original git dropped, the branch content carries both fixes, the merge-back
// changes nothing, and a rebase that lost nothing publishes.
func TestRebasePublishesWhenUpstreamTookTheLaterOfTwoIdenticalChanges(t *testing.T) {
	f := newTwinEditsReversedFixture(t)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomePublished {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if got := remoteHead(t, f); got != result.Head {
		t.Fatalf("remote head = %q, want the published head %q", got, result.Head)
	}
	published := reclone(t, f)
	data, err := os.ReadFile(filepath.Join(published.workspace, "work.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "one\nfixed\nthree\nfour\nfive\nfixed\nseven\neight\n" {
		t.Fatalf("published work.txt = %q, want both occurrences fixed", data)
	}
}

// newDroppedContextDriftFixture builds a PR branch whose first commit edits a
// line and whose second commit is unique, and an upstream that lands the same
// line edit independently and then edits a line inside that edit's hunk
// context. The replay drops the PR's edit and the tip still carries it despite
// the drifted context.
func newDroppedContextDriftFixture(t *testing.T) fixture {
	t.Helper()
	origin := t.TempDir()
	runGit(t, origin, "init", "--initial-branch=main")
	runGit(t, origin, "config", "user.name", "Courier Rebase Test")
	runGit(t, origin, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(origin, "base.txt"), "base\n")
	writeFile(t, filepath.Join(origin, "work.txt"), "l1\nl2\nl3\nl4\nl5\nl6\nl7\nl8\nl9\nl10\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "base")
	runGit(t, origin, "checkout", "-b", "pr-branch")
	writeFile(t, filepath.Join(origin, "work.txt"), "l1\nl2\nl3\nl4\nl5-pr\nl6\nl7\nl8\nl9\nl10\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "edit line five")
	writeFile(t, filepath.Join(origin, "pr.txt"), "pr content\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "pr change")
	// Upstream lands the same line edit and then edits line eight — inside
	// the landed edit's hunk context.
	runGit(t, origin, "checkout", "main")
	writeFile(t, filepath.Join(origin, "work.txt"), "l1\nl2\nl3\nl4\nl5-pr\nl6\nl7\nl8\nl9\nl10\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "upstream edit line five")
	writeFile(t, filepath.Join(origin, "work.txt"), "l1\nl2\nl3\nl4\nl5-pr\nl6\nl7\nl8-up\nl9\nl10\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "upstream edit line eight")
	runGit(t, origin, "branch", "writer-branch")
	return prepareFixture(t, origin)
}

// An upstream edit beside the dropped change moves the patch's context, not
// the change: the merge-back compares content and still finds it carried, so
// the attempt publishes.
func TestRebasePublishesWhenUpstreamDriftedTheDroppedCommitContext(t *testing.T) {
	f := newDroppedContextDriftFixture(t)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomePublished {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if got := remoteHead(t, f); got != result.Head {
		t.Fatalf("remote head = %q, want the published head %q", got, result.Head)
	}
	published := reclone(t, f)
	data, err := os.ReadFile(filepath.Join(published.workspace, "work.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "l1\nl2\nl3\nl4\nl5-pr\nl6\nl7\nl8-up\nl9\nl10\n" {
		t.Fatalf("published work.txt = %q, want both edits on the drifted context", data)
	}
	if data, err := os.ReadFile(filepath.Join(published.workspace, "pr.txt")); err != nil || string(data) != "pr content\n" {
		t.Fatalf("published pr.txt = %q (%v), want the PR's own content", data, err)
	}
}

// newPartialModeRevertFixture builds a PR branch whose commit adds a line and
// flips a file's exec bit, and an upstream that lands the same commit and
// reverts only the exec bit. The replay drops the PR's commit as previously
// applied, and the tip carries only the text part of its change.
func newPartialModeRevertFixture(t *testing.T) fixture {
	t.Helper()
	origin := t.TempDir()
	runGit(t, origin, "init", "--initial-branch=main")
	runGit(t, origin, "config", "user.name", "Courier Rebase Test")
	runGit(t, origin, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(origin, "script.sh"), "one\ntwo\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "base")
	runGit(t, origin, "checkout", "-b", "pr-branch")
	writeFile(t, filepath.Join(origin, "script.sh"), "one\ntwo\nextra\n")
	if err := os.Chmod(filepath.Join(origin, "script.sh"), 0o755); err != nil {
		t.Fatal(err)
	}
	runGit(t, origin, "commit", "-am", "add a line and flip the exec bit")
	// Upstream lands the same commit and reverts only the exec bit: git's
	// patch equivalence still marks the PR's commit as upstream-carried, and
	// the tip's surviving text part proves nothing about the lost mode part.
	runGit(t, origin, "checkout", "main")
	writeFile(t, filepath.Join(origin, "script.sh"), "one\ntwo\nextra\n")
	if err := os.Chmod(filepath.Join(origin, "script.sh"), 0o755); err != nil {
		t.Fatal(err)
	}
	runGit(t, origin, "commit", "-am", "upstream same commit")
	if err := os.Chmod(filepath.Join(origin, "script.sh"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, origin, "commit", "-am", "upstream revert the exec bit")
	runGit(t, origin, "branch", "writer-branch")
	return prepareFixture(t, origin)
}

// A surviving part of a change does not prove the whole change: upstream
// landed the mixed commit and reverted its mode part, so the drop would
// publish a branch missing the executable bit. The merge-back re-applies the
// bit and moves the tree, and the verifier must refuse.
func TestRebaseRefusesWhenUpstreamRevertedPartOfAnEquivalentCommit(t *testing.T) {
	f := newPartialModeRevertFixture(t)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomeFailed {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if !strings.Contains(result.Reason, "provably carry") {
		t.Fatalf("reason = %q, want the lost-change refusal named", result.Reason)
	}
	if got := remoteHead(t, f); got != f.head {
		t.Fatalf("remote head = %q, want the untouched admission head", got)
	}
}

// A comment-only overlap where the PR side extends the main side is
// mechanical: the superset keeps both edits and the replay publishes.
func TestMechanicalCommentSubsetConflictResolves(t *testing.T) {
	f := newFixture(t,
		map[string]string{"notes.md": "intro\n# header (main)\nbody\n"},
		map[string]string{"notes.md": "intro\n# header (main)\n# pr addition\nbody\n"},
	)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomePublished {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	data, err := os.ReadFile(filepath.Join(f.workspace, "notes.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "# header (main)") || !strings.Contains(string(data), "# pr addition") {
		t.Fatalf("resolved file lost an edit: %s", data)
	}
	if strings.Contains(string(data), "<<<<<<<") {
		t.Fatalf("resolved file still carries conflict markers: %s", data)
	}
}

// A two-sided code edit is never resolved: the attempt stops for a human
// with the conflict summary, publishes nothing, and leaves the remote
// branch exactly where it was.
func TestSemanticConflictStopsForHuman(t *testing.T) {
	f := newFixture(t,
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 3\n\t_ = x\n}\n"},
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 2\n\t_ = x\n}\n"},
	)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomeSemanticConflict {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if result.Conflict == nil || len(result.Conflict.Files) != 1 || result.Conflict.Files[0] != "code.go" {
		t.Fatalf("conflict = %#v, want code.go named for the human", result.Conflict)
	}
	if got := remoteHead(t, f); got != f.head {
		t.Fatalf("remote head = %q, want the untouched admission head", got)
	}
	// The workspace was restored: a relaunch starts from the admission head.
	ws := &git.Workspace{Directory: f.workspace}
	if head, err := ws.Head(context.Background()); err != nil || head != f.head {
		t.Fatalf("workspace head = %q (%v), want the restored branch", head, err)
	}
}

// Mixed conflicts are all-or-nothing: one non-mechanical hunk declines the
// whole replay even when another file resolved mechanically.
func TestSemanticConflictIsAllOrNothing(t *testing.T) {
	f := newFixture(t,
		map[string]string{
			"code.go": "package main\n\nfunc main() {\n\tx := 3\n\t_ = x\n}\n",
			"docs.md": "a\n# main note\nb\n",
		},
		map[string]string{
			"code.go": "package main\n\nfunc main() {\n\tx := 2\n\t_ = x\n}\n",
			"docs.md": "a\n# main note\n# pr note\nb\n",
		},
	)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomeSemanticConflict {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if got := remoteHead(t, f); got != f.head {
		t.Fatalf("remote head = %q, want the untouched admission head", got)
	}
}

// A PR branch that moved after admission is declined before anything runs:
// one attempt per episode, no publication, no mutation.
func TestMovedRemoteHeadDeclines(t *testing.T) {
	f := newFixture(t,
		map[string]string{"other.txt": "main content\n"},
		map[string]string{"pr.txt": "pr content\n"},
	)
	runGit(t, f.origin, "update-ref", "refs/heads/pr-branch", runGit(t, f.origin, "rev-parse", "main"))
	result := execute(t, f, f.head)
	if result.Outcome != OutcomeRemoteHeadMoved {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if got := remoteHead(t, f); got != runGit(t, f.origin, "rev-parse", "main") {
		t.Fatalf("remote head moved by the engine: %q", got)
	}
}

// A writer that moves the PR branch during the attempt meets the leased
// push: git refuses, nothing is published, and the ending names the writer.
func TestConflictingActiveWriterIsRefusedByLease(t *testing.T) {
	f := newFixture(t,
		map[string]string{"other.txt": "main content\n"},
		map[string]string{"pr.txt": "pr content\n"},
	)
	hooks := filepath.Join(f.workspace, ".git", "hooks")
	if err := os.MkdirAll(hooks, 0o755); err != nil {
		t.Fatal(err)
	}
	script := "#!/bin/sh\n" + fmt.Sprintf("git -C %q update-ref refs/heads/pr-branch %q\n", f.origin, "refs/heads/writer-branch") + "exit 0\n"
	if err := os.WriteFile(filepath.Join(hooks, "pre-push"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	result := execute(t, f, f.head)
	if result.Outcome != OutcomeRemoteHeadMoved {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if got := remoteHead(t, f); got != runGit(t, f.origin, "rev-parse", "writer-branch") {
		t.Fatalf("remote head = %q, want the writer's own push to stand", got)
	}
}

// A restart after a published attempt sees the moved head and declines
// against the stale admission lease; against the live head the same branch
// is already current, so the attempt claims nothing and pushes nothing.
func TestRestartSeesWorldNotMemory(t *testing.T) {
	f := newFixture(t,
		map[string]string{"other.txt": "main content\n"},
		map[string]string{"pr.txt": "pr content\n"},
	)
	first := execute(t, f, f.head)
	if first.Outcome != OutcomePublished {
		t.Fatalf("first outcome = %q (%s)", first.Outcome, first.Reason)
	}
	published := remoteHead(t, f)
	// Relaunch against the stale admission head: declined, remote untouched.
	stale := execute(t, f, f.head)
	if stale.Outcome != OutcomeRemoteHeadMoved {
		t.Fatalf("stale restart outcome = %q (%s)", stale.Outcome, stale.Reason)
	}
	if got := remoteHead(t, f); got != published {
		t.Fatalf("restart mutated the remote: %q", got)
	}
	// A fresh pod re-prepares the workspace and re-reads the live head: the
	// published branch already contains the base, so the attempt claims
	// nothing and pushes nothing.
	second := execute(t, reclone(t, f), published)
	if second.Outcome != OutcomeUpToDate {
		t.Fatalf("up-to-date restart outcome = %q (%s)", second.Outcome, second.Reason)
	}
	if got := remoteHead(t, f); got != published {
		t.Fatalf("up-to-date attempt pushed: %q", got)
	}
}

// A branch that already contains the base tip is up to date: nothing is
// pushed and the ending says so.
func TestUpToDateBranchPushesNothing(t *testing.T) {
	f := newFixture(t,
		map[string]string{"other.txt": "main content\n"},
		map[string]string{"pr.txt": "pr content\n"},
	)
	// Someone resolves the conflict by merging on the PR branch before the
	// rebase attempt starts.
	runGit(t, f.origin, "checkout", "pr-branch")
	runGit(t, f.origin, "merge", "--no-edit", "main")
	head := runGit(t, f.origin, "rev-parse", "pr-branch")
	result := execute(t, reclone(t, f), head)
	if result.Outcome != OutcomeUpToDate {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if got := remoteHead(t, f); got != head {
		t.Fatalf("remote head = %q, want the untouched merge head", got)
	}
}

// A bounded Go build broken in a PR-touched path is a semantic verdict on
// the replay: stop for a human, publish nothing, and carry the conflict
// evidence a refusal note needs.
func TestBoundedCheckFailureInPRTouchedPathStops(t *testing.T) {
	f := newFixture(t,
		map[string]string{"other.txt": "main content\n"},
		map[string]string{
			"go.mod":    "module example.com/prbreak\n\ngo 1.21\n",
			"broken.go": "package main\n\nfunc broken() {\n",
		},
	)
	result := execute(t, f, f.head)
	if result.Outcome != OutcomeSemanticConflict {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if result.Conflict == nil {
		t.Fatal("conflict report = nil, want the semantic verdict's evidence")
	}
	if got := remoteHead(t, f); got != f.head {
		t.Fatalf("remote head = %q, want the untouched admission head", got)
	}
}

// A PR-touched build error reported after many unrelated paths must still be
// seen: the failure-path extraction inspects every captured diagnostic rather
// than stopping at a path cap that could hide the replay's own breakage.
func TestBoundedCheckPRTouchedErrorAfterManyUnrelatedPathsStops(t *testing.T) {
	f := newFixture(t,
		map[string]string{"other.txt": "main content\n"},
		map[string]string{
			"go.mod":    "module example.com/manypaths\n\ngo 1.21\n",
			"broken.go": "package main\n\nfunc broken() {\n",
		},
	)
	script := "#!/bin/sh\n" +
		"for i in $(seq 1 70); do echo \"unrelated$i.go:1:1: syntax error\"; done\n" +
		"echo 'broken.go:3:1: syntax error: unexpected EOF' >&2\n" +
		"exit 1\n"
	t.Setenv("PATH", writeFakeGo(t, script)+string(os.PathListSeparator)+os.Getenv("PATH"))
	result := execute(t, f, f.head)
	if result.Outcome != OutcomeSemanticConflict {
		t.Fatalf("outcome = %q (%s), want the PR-touched error after unrelated paths to stop publication", result.Outcome, result.Reason)
	}
	if result.Conflict == nil || !strings.Contains(result.Reason, "PR-touched path") {
		t.Fatalf("result = %+v, want a semantic conflict naming the PR-touched path", result)
	}
	if got := remoteHead(t, f); got != f.head {
		t.Fatalf("remote head = %q, want the untouched admission head", got)
	}
}

// A bounded Go build failure on paths the PR never touched predates the
// rebase and does not block the mechanical publication.
func TestBoundedCheckFailureOutsidePRPathsPublishes(t *testing.T) {
	// The base module itself is broken; the PR touches only a text file.
	origin := t.TempDir()
	runGit(t, origin, "init", "--initial-branch=main")
	runGit(t, origin, "config", "user.name", "Courier Rebase Test")
	runGit(t, origin, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(origin, "go.mod"), "module example.com/broken\n\ngo 1.21\n")
	writeFile(t, filepath.Join(origin, "broken.go"), "package main\n\nfunc broken() {\n")
	writeFile(t, filepath.Join(origin, "notes.md"), "intro\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "broken base")
	runGit(t, origin, "checkout", "-b", "pr-branch")
	writeFile(t, filepath.Join(origin, "notes.md"), "intro\npr\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "pr note")
	runGit(t, origin, "checkout", "main")
	writeFile(t, filepath.Join(origin, "main.txt"), "main\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "main move")
	head := runGit(t, origin, "rev-parse", "pr-branch")
	workspace := filepath.Join(t.TempDir(), "ws")
	if _, err := git.Prepare(context.Background(), git.PrepareOptions{
		RemoteURL: origin, Directory: workspace, Base: "main", Branch: "pr-branch", SkipBaseSync: true,
	}); err != nil {
		t.Fatal(err)
	}
	f := fixture{origin: origin, workspace: workspace, base: "main", branch: "pr-branch", head: head}
	result := execute(t, f, head)
	if result.Outcome != OutcomePublished {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
}

// A build failure in a file the base changed after the PR forked is not the
// PR's doing: the touched-path set must come from the fork point, not the
// live base tip, or base-only changes read as PR changes and block a valid
// replay.
func TestBoundedCheckBaseOnlyFailureAfterForkPublishes(t *testing.T) {
	origin := t.TempDir()
	runGit(t, origin, "init", "--initial-branch=main")
	runGit(t, origin, "config", "user.name", "Courier Rebase Test")
	runGit(t, origin, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(origin, "go.mod"), "module example.com/forkpoint\n\ngo 1.21\n")
	writeFile(t, filepath.Join(origin, "notes.md"), "intro\n")
	writeFile(t, filepath.Join(origin, "code.go"), "package main\n\nfunc main() {}\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "base")
	runGit(t, origin, "checkout", "-b", "pr-branch")
	writeFile(t, filepath.Join(origin, "notes.md"), "intro\npr\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "pr note")
	runGit(t, origin, "checkout", "main")
	writeFile(t, filepath.Join(origin, "broken.go"), "package main\n\nfunc broken() {\n")
	runGit(t, origin, "add", "--all", "--", ".")
	runGit(t, origin, "commit", "-m", "main breaks the build after the fork")
	head := runGit(t, origin, "rev-parse", "pr-branch")
	script := "#!/bin/sh\necho 'broken.go:3:1: syntax error: unexpected EOF' >&2\nexit 1\n"
	t.Setenv("PATH", writeFakeGo(t, script)+string(os.PathListSeparator)+os.Getenv("PATH"))
	workspace := filepath.Join(t.TempDir(), "ws")
	if _, err := git.Prepare(context.Background(), git.PrepareOptions{
		RemoteURL: origin, Directory: workspace, Base: "main", Branch: "pr-branch", SkipBaseSync: true,
	}); err != nil {
		t.Fatal(err)
	}
	f := fixture{origin: origin, workspace: workspace, base: "main", branch: "pr-branch", head: head}
	result := execute(t, f, head)
	if result.Outcome != OutcomePublished {
		t.Fatalf("outcome = %q (%s), want a publish on a base-only failure", result.Outcome, result.Reason)
	}
}

// A bounded Go build that fails with output past the capture bound cannot be
// attributed: the discarded tail may carry the PR-touched-path error that
// would have stopped publication. The attempt stops even when the retained
// prefix names only unrelated paths, because the evidence is incomplete — and
// it stops as a failed attempt: an environment verdict carries no conflict
// evidence, no human decision, and no PR note.
func TestBoundedCheckOverflowStopsPublication(t *testing.T) {
	// overBoundPayload builds build output whose unrelated diagnostics alone
	// exceed the given bound, with the PR-touched-path error placed past it —
	// exactly the evidence a truncated capture would lose.
	overBoundPayload := func(bound int) string {
		var payload strings.Builder
		for payload.Len() <= bound {
			fmt.Fprintf(&payload, "unrelated/pkg%d/file.go:%d:1: undefined: filler\n", payload.Len(), payload.Len())
		}
		return payload.String() + "touched.go:9:9: undefined: afterTheBound\n"
	}
	tests := []struct {
		name   string
		stream string // the fake toolchain's output stream
		bound  int
	}{
		{name: "stderr past the bound", stream: ">&2", bound: maxToolStderrBytes},
		{name: "stdout past the bound", stream: "", bound: maxBuildOutputBytes},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t,
				map[string]string{"other.txt": "main content\n"},
				map[string]string{
					"go.mod":     "module example.com/overflow\n\ngo 1.21\n",
					"touched.go": "package main\n\nfunc touched() {}\n",
				},
			)
			payload := filepath.Join(t.TempDir(), "build-output.txt")
			writeFile(t, payload, overBoundPayload(tt.bound))
			script := fmt.Sprintf("#!/bin/sh\ncat '%s' %s\nexit 1\n", payload, tt.stream)
			t.Setenv("PATH", writeFakeGo(t, script)+string(os.PathListSeparator)+os.Getenv("PATH"))
			result := execute(t, f, f.head)
			if result.Outcome != OutcomeFailed {
				t.Fatalf("outcome = %q (%s), want the attempt failed on incomplete evidence", result.Outcome, result.Reason)
			}
			if result.Conflict != nil {
				t.Fatalf("conflict report = %+v, want none on an environment verdict", result.Conflict)
			}
			if !strings.Contains(result.Reason, "capture bound") {
				t.Fatalf("reason = %q, want the bounded overflow diagnostic", result.Reason)
			}
			if got := remoteHead(t, f); got != f.head {
				t.Fatalf("remote head = %q, want the untouched admission head", got)
			}
		})
	}
}

// A bounded Go build that fails before source attribution — a toolchain or
// environment refusal that names no source path — is incomplete evidence, not
// a failure the PR caused elsewhere: the attempt stops rather than publish a
// replay nothing verified, and it stops as a failed attempt without conflict
// evidence.
func TestBoundedCheckUnattributableFailureStopsPublication(t *testing.T) {
	f := newFixture(t,
		map[string]string{"other.txt": "main content\n"},
		map[string]string{
			"go.mod":   "module example.com/unattributable\n\ngo 1.21\n",
			"notes.md": "intro\n# header\nbody\npr addition\n",
		},
	)
	script := "#!/bin/sh\necho 'go: example.com/unattributable requires go >= 1.99 (running go 1.21; GOTOOLCHAIN=local)' >&2\nexit 1\n"
	t.Setenv("PATH", writeFakeGo(t, script)+string(os.PathListSeparator)+os.Getenv("PATH"))
	result := execute(t, f, f.head)
	if result.Outcome != OutcomeFailed {
		t.Fatalf("outcome = %q (%s), want the attempt failed on incomplete evidence", result.Outcome, result.Reason)
	}
	if result.Conflict != nil {
		t.Fatalf("conflict report = %+v, want none on an environment verdict", result.Conflict)
	}
	if !strings.Contains(result.Reason, "attributable source path") {
		t.Fatalf("reason = %q, want the unattributable-build diagnostic", result.Reason)
	}
	if got := remoteHead(t, f); got != f.head {
		t.Fatalf("remote head = %q, want the untouched admission head", got)
	}
}

// A bounded Go build cut short by its check deadline never produced a complete
// verdict: the attempt stops even when the retained output names no path, and
// it stops as a failed attempt without conflict evidence.
// A bounded Go build that fails with no output at all names no attributable
// source path: incomplete evidence stops publication as a failed attempt.
func TestBoundedCheckSilentFailureStopsPublication(t *testing.T) {
	f := newFixture(t,
		map[string]string{"other.txt": "main content\n"},
		map[string]string{
			"go.mod":     "module example.com/silentbuild\n\ngo 1.21\n",
			"touched.go": "package main\n\nfunc touched() {}\n",
		},
	)
	script := "#!/bin/sh\nexit 1\n"
	t.Setenv("PATH", writeFakeGo(t, script)+string(os.PathListSeparator)+os.Getenv("PATH"))
	result := execute(t, f, f.head)
	if result.Outcome != OutcomeFailed {
		t.Fatalf("outcome = %q (%s), want the attempt failed on incomplete evidence", result.Outcome, result.Reason)
	}
	if result.Conflict != nil {
		t.Fatalf("conflict report = %+v, want none on an environment verdict", result.Conflict)
	}
	if !strings.Contains(result.Reason, "attributable source path") {
		t.Fatalf("reason = %q, want the unattributable-build diagnostic", result.Reason)
	}
	if got := remoteHead(t, f); got != f.head {
		t.Fatalf("remote head = %q, want the untouched admission head", got)
	}
}

func TestBoundedCheckTimeoutStopsPublication(t *testing.T) {
	f := newFixture(t,
		map[string]string{"other.txt": "main content\n"},
		map[string]string{
			"go.mod":   "module example.com/slowcheck\n\ngo 1.21\n",
			"notes.md": "intro\n# header\nbody\npr addition\n",
		},
	)
	// exec replaces the shell with sleep, so the deadline kill closes the
	// capture pipes with the process instead of waiting out an orphan.
	script := "#!/bin/sh\nexec sleep 30\n"
	t.Setenv("PATH", writeFakeGo(t, script)+string(os.PathListSeparator)+os.Getenv("PATH"))
	result, err := Execute(context.Background(), Options{
		Repo:         "acme/widgets",
		Base:         f.base,
		Branch:       f.branch,
		ExpectedHead: f.head,
		Workspace:    f.workspace,
		RemoteURL:    f.origin,
		CheckTimeout: 150 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if result.Outcome != OutcomeFailed {
		t.Fatalf("outcome = %q (%s), want the attempt failed on the incomplete check", result.Outcome, result.Reason)
	}
	if result.Conflict != nil {
		t.Fatalf("conflict report = %+v, want none on an environment verdict", result.Conflict)
	}
	if !strings.Contains(result.Reason, "deadline") {
		t.Fatalf("reason = %q, want the check-deadline diagnostic", result.Reason)
	}
	if got := remoteHead(t, f); got != f.head {
		t.Fatalf("remote head = %q, want the untouched admission head", got)
	}
}

// A dependency-resolution failure is an environment verdict, not a semantic
// one: the go command reports it at the import site, so the named path is the
// importing file, never proof the replay broke the build. The attempt stops
// on incomplete evidence with the resolution diagnostic, and the reason never
// claims a PR-touched-path failure. Because the verdict is about the check
// environment, not the replay's code, the attempt fails without conflict
// evidence: no human-decision report and no PR note belong to it.
func TestBoundedCheckDependencyResolutionStopsPublication(t *testing.T) {
	tests := []struct {
		name       string
		script     string
		diagnostic string
	}{
		{
			name:       "proxy disabled",
			script:     "#!/bin/sh\necho 'code.go:6:2: module lookup disabled by GOPROXY=off' >&2\nexit 1\n",
			diagnostic: "module lookup disabled by GOPROXY=off",
		},
		{
			name: "cache not approved",
			script: "#!/bin/sh\n" +
				"echo 'code.go:6:2: example.com/dep@v1.0.0: reading http://10.0.0.9:8123/example.com/dep/@v/v1.0.0.zip: 404 Not Found' >&2\n" +
				"echo '\tserver response:' >&2\n" +
				"echo '\tdependency cache: \"example.com/dep@v1.0.0\" is not approved for this deployment (incomplete artifact set).' >&2\n" +
				"exit 1\n",
			diagnostic: "404 Not Found",
		},
		{
			name: "missing go.sum entry",
			script: "#!/bin/sh\n" +
				"echo 'code.go:6:2: missing go.sum entry for module providing package example.com/dep (imported by example.com/depcheck); to add:' >&2\n" +
				"echo '\tgo get example.com/depcheck' >&2\n" +
				"exit 1\n",
			diagnostic: "missing go.sum entry",
		},
		{
			name: "proxy unreachable",
			script: "#!/bin/sh\n" +
				"echo 'code.go:6:2: example.com/dep@v1.0.0: Get \"http://10.0.0.9:8123/example.com/dep/@v/v1.0.0.zip\": dial tcp 10.0.0.9:8123: connect: connection refused' >&2\n" +
				"exit 1\n",
			diagnostic: "connection refused",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t,
				map[string]string{"other.txt": "main content\n"},
				map[string]string{
					"go.mod":  "module example.com/depcheck\n\ngo 1.21\n",
					"code.go": "package main\n\nimport _ \"example.com/dep\"\n\nfunc main() {}\n",
				},
			)
			t.Setenv("PATH", writeFakeGo(t, tt.script)+string(os.PathListSeparator)+os.Getenv("PATH"))
			result := execute(t, f, f.head)
			if result.Outcome != OutcomeFailed {
				t.Fatalf("outcome = %q (%s), want the attempt failed on incomplete evidence", result.Outcome, result.Reason)
			}
			if result.Conflict != nil {
				t.Fatalf("conflict report = %+v, want none on an environment verdict", result.Conflict)
			}
			if !strings.Contains(result.Reason, "could not resolve a module dependency") {
				t.Fatalf("reason = %q, want the dependency-resolution diagnostic", result.Reason)
			}
			if !strings.Contains(result.Reason, tt.diagnostic) {
				t.Fatalf("reason = %q, want it to carry the %q diagnostic", result.Reason, tt.diagnostic)
			}
			if strings.Contains(result.Reason, "PR-touched path") {
				t.Fatalf("reason = %q, must not attribute a dependency failure to a PR-touched path", result.Reason)
			}
			if got := remoteHead(t, f); got != f.head {
				t.Fatalf("remote head = %q, want the untouched admission head", got)
			}
		})
	}
}

// A genuine compile failure in a PR-touched path is still a semantic verdict
// on the replay: the dependency-resolution guard must not swallow it.
func TestBoundedCheckCompileFailureOnTouchedPathStillStops(t *testing.T) {
	f := newFixture(t,
		map[string]string{"other.txt": "main content\n"},
		map[string]string{
			"go.mod":    "module example.com/compilebreak\n\ngo 1.21\n",
			"broken.go": "package main\n\nfunc broken() {\n",
		},
	)
	script := "#!/bin/sh\necho 'broken.go:3:1: syntax error: unexpected EOF' >&2\nexit 1\n"
	t.Setenv("PATH", writeFakeGo(t, script)+string(os.PathListSeparator)+os.Getenv("PATH"))
	result := execute(t, f, f.head)
	if result.Outcome != OutcomeSemanticConflict {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if !strings.Contains(result.Reason, "PR-touched path") {
		t.Fatalf("reason = %q, want the PR-touched-path diagnostic", result.Reason)
	}
	if got := remoteHead(t, f); got != f.head {
		t.Fatalf("remote head = %q, want the untouched admission head", got)
	}
}

func TestBoundedCheckCompilerEchoStopsAsSemanticConflict(t *testing.T) {
	f := newFixture(t,
		map[string]string{"other.txt": "main content\n"},
		map[string]string{
			"go.mod":    "module example.com/compilebreak\n\ngo 1.21\n",
			"broken.go": "package main\n\nvar n int = \"dial tcp\"\n",
		},
	)
	script := "#!/bin/sh\necho 'broken.go:3:13: cannot use \"dial tcp\" (untyped string constant) as int value in variable declaration' >&2\nexit 1\n"
	t.Setenv("PATH", writeFakeGo(t, script)+string(os.PathListSeparator)+os.Getenv("PATH"))
	result := execute(t, f, f.head)
	if result.Outcome != OutcomeSemanticConflict {
		t.Fatalf("outcome = %q (%s), want the compiler failure to remain a semantic conflict", result.Outcome, result.Reason)
	}
	if result.Conflict == nil {
		t.Fatal("conflict report = nil, want the semantic verdict's evidence")
	}
	if !strings.Contains(result.Reason, "PR-touched path") {
		t.Fatalf("reason = %q, want the PR-touched-path diagnostic", result.Reason)
	}
	if got := remoteHead(t, f); got != f.head {
		t.Fatalf("remote head = %q, want the untouched admission head", got)
	}
}

// dependencyResolutionDiagnostic recognizes the go command's
// dependency-resolution diagnostics and nothing else: a compiler diagnostic
// that happens to name a file is not a resolution failure.
func TestDependencyResolutionDiagnostic(t *testing.T) {
	for _, tt := range []struct {
		output string
		want   string
	}{
		{output: "code.go:6:2: module lookup disabled by GOPROXY=off\n", want: "code.go:6:2: module lookup disabled by GOPROXY=off"},
		{output: "go: example.com/dep@latest: module lookup disabled by GOPROXY=off\n", want: "go: example.com/dep@latest: module lookup disabled by GOPROXY=off"},
		{output: "go: example.com/dep@latest: unrecognized import path \"example.com/dep\" (GOPROXY=off)\n", want: "go: example.com/dep@latest: unrecognized import path \"example.com/dep\" (GOPROXY=off)"},
		{output: "code.go:6:2: missing go.sum entry for module providing package example.com/dep\n", want: "code.go:6:2: missing go.sum entry for module providing package example.com/dep"},
		{output: "code.go:6:2: example.com/dep@v1.0.0: reading http://10.0.0.9:8123/example.com/dep/@v/v1.0.0.zip: 404 Not Found\n\tserver response:\n\tdependency cache: \"example.com/dep@v1.0.0\" is not approved for this deployment\n", want: "code.go:6:2: example.com/dep@v1.0.0: reading http://10.0.0.9:8123/example.com/dep/@v/v1.0.0.zip: 404 Not Found"},
		{output: "broken.go:3:1: syntax error: unexpected EOF\n", want: ""},
		{output: "code.go:6:2: example.com/dep@v1.0.0: reading http://proxy.example/dep/@v/v1.0.0.info: 500 Internal Server Error\n", want: "code.go:6:2: example.com/dep@v1.0.0: reading http://proxy.example/dep/@v/v1.0.0.info: 500 Internal Server Error"},
		{output: "code.go:6:2: example.com/dep@v1.0.0: reading http://proxy.example/dep/@v/v1.0.0.info\n\tserver response: 500 Internal Server Error\n\tdependency cache storage error: contact the deployment administrator\n", want: "server response: 500 Internal Server Error"},
		{output: "code.go:9:9: undefined: foo\n", want: ""},
		{output: "broken.go:3:13: cannot use \"dial tcp\" (untyped string constant) as int value in variable declaration\n", want: ""},
		{output: "broken.go:3:13: cannot use \"connection refused\" (untyped string constant) as int value in variable declaration\n", want: ""},
		{output: "broken.go:3:13: cannot use \"missing go.sum entry\" (untyped string constant) as int value in variable declaration\n", want: ""},
		{output: "broken.go:3:13: cannot use \"example.com/dep@latest: module lookup disabled by GOPROXY=off\" (untyped string constant) as int value in variable declaration\n", want: ""},
		{output: "broken.go:3:13: cannot use \"404 Not Found\" (untyped string constant) as int value in variable declaration\n", want: ""},
		{output: "\tdependency cache: \"example.com/dep@v1.0.0\" is not approved for this deployment\n", want: "dependency cache: \"example.com/dep@v1.0.0\" is not approved for this deployment"},
		{output: "broken.go:3:13: cannot use \"example.com/dep@v1.0.0: Get \\\"https://proxy.example/dep/@v/v1.0.0.info\\\": dial tcp\" (untyped string constant) as int value in variable declaration\n", want: ""},
		{output: "code.go:6:2: example.com/dep@v1.0.0: Get \"https://proxy.example/dep/@v/v1.0.0.info\": dial tcp 127.0.0.1:1: connect: connection refused\n", want: "code.go:6:2: example.com/dep@v1.0.0: Get \"https://proxy.example/dep/@v/v1.0.0.info\": dial tcp 127.0.0.1:1: connect: connection refused"},
		{output: "code.go:6:2: example.com/dep@v1.0.0: reading http://proxy.example/dep/@v/v1.0.0.info\n\tserver response: dial tcp 127.0.0.1:1: connect: connection refused\n", want: "server response: dial tcp 127.0.0.1:1: connect: connection refused"},
		{output: "", want: ""},
	} {
		if got := dependencyResolutionDiagnostic(tt.output); got != tt.want {
			t.Fatalf("dependencyResolutionDiagnostic(%q) = %q, want %q", tt.output, got, tt.want)
		}
	}
}

// writeFakeGo installs an executable stand-in for the go binary and returns
// the directory holding it, so a test can drive the bounded build check's
// process-level outcomes without a real toolchain.
func writeFakeGo(t *testing.T, script string) string {
	t.Helper()
	directory := t.TempDir()
	executable := filepath.Join(directory, "go")
	if err := os.WriteFile(executable, []byte(script), 0o700); err != nil {
		t.Fatalf("write fake go: %v", err)
	}
	return directory
}

// The leased push refuses an empty lease outright: an unconditional force
// push is never an accident away.
func TestPushForceWithLeaseRequiresLease(t *testing.T) {
	w := &git.Workspace{Directory: t.TempDir(), Branch: "pr-branch"}
	if err := w.PushForceWithLease(context.Background(), ""); err == nil {
		t.Fatal("empty lease was accepted")
	} else if !strings.Contains(err.Error(), "expected remote head") {
		t.Fatalf("err = %v", err)
	}
}

// A missing remote branch is never recreated: the publication only ever
// targets the existing PR branch.
func TestVanishedBranchDeclines(t *testing.T) {
	f := newFixture(t,
		map[string]string{"other.txt": "main content\n"},
		map[string]string{"pr.txt": "pr content\n"},
	)
	// Delete the branch in the origin, then restore the writer-branch under
	// the PR name so the admission head no longer matches anything.
	runGit(t, f.origin, "update-ref", "-d", "refs/heads/pr-branch")
	result := execute(t, f, f.head)
	if result.Outcome != OutcomeRemoteHeadMoved {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if _, exists, _ := git.RemoteBranchHead(context.Background(), f.origin, f.branch); exists {
		t.Fatal("vanished branch was recreated")
	}
}

// validateOptions fails closed on a call that cannot lease its publication.
func TestValidateOptionsRequiresLeaseInputs(t *testing.T) {
	_, err := Execute(context.Background(), Options{Workspace: t.TempDir(), RemoteURL: "origin"})
	if err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("err = %v, want missing-input failure", err)
	}
	if !errors.Is(err, err) {
		t.Fatal("unreachable")
	}
}

// A mechanically sound replay that the injected publication authorization
// declines ends not-authorized with the head lease intact and nothing pushed —
// the fix-pr boundary case where the live pull request was retargeted while the
// bounded checks ran, leaving the head OID the lease proves unchanged.
func TestPublicationAuthorizationDeclinesWithoutPush(t *testing.T) {
	f := newFixture(t,
		map[string]string{"notes.md": "intro\n# header (main)\nbody\n"},
		map[string]string{"notes.md": "intro\n# header (main)\n# pr addition\nbody\n"},
	)
	calls := 0
	result, err := Execute(context.Background(), Options{
		Repo:         "acme/widgets",
		Base:         f.base,
		Branch:       f.branch,
		ExpectedHead: f.head,
		Workspace:    f.workspace,
		RemoteURL:    f.origin,
		CheckTimeout: 30 * time.Second,
		Authorize: func(context.Context) string {
			calls++
			return `it now targets base "release", not the replayed base "main"`
		},
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if result.Outcome != OutcomeNotAuthorized {
		t.Fatalf("outcome = %q (%s), want not-authorized", result.Outcome, result.Reason)
	}
	if calls != 1 {
		t.Fatalf("authorize consulted %d times, want exactly once at the publication seam", calls)
	}
	if result.LeaseHead != f.head {
		t.Fatalf("lease head = %q, want the admission head preserved", result.LeaseHead)
	}
	if got := remoteHead(t, f); got != f.head {
		t.Fatalf("remote head = %q, want the untouched admission head: a declined authorization publishes nothing", got)
	}
}

// A granted authorization publishes normally: the seam declines only on a
// non-empty reason, never by default.
func TestPublicationAuthorizationAllowsPublicationWhenGranted(t *testing.T) {
	f := newFixture(t,
		map[string]string{"other.txt": "main content\n"},
		map[string]string{"pr.txt": "pr content\n"},
	)
	calls := 0
	result, err := Execute(context.Background(), Options{
		Repo:         "acme/widgets",
		Base:         f.base,
		Branch:       f.branch,
		ExpectedHead: f.head,
		Workspace:    f.workspace,
		RemoteURL:    f.origin,
		CheckTimeout: 30 * time.Second,
		Authorize:    func(context.Context) string { calls++; return "" },
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if result.Outcome != OutcomePublished {
		t.Fatalf("outcome = %q (%s), want published", result.Outcome, result.Reason)
	}
	if calls != 1 {
		t.Fatalf("authorize consulted %d times, want exactly once", calls)
	}
	if got := remoteHead(t, f); got != result.Head {
		t.Fatalf("remote head = %q, want the published head", got)
	}
}

// A moved remote head is declined by the lease before the publication seam is
// consulted: an authorization can never resurrect a replay the lease refused.
func TestPublicationAuthorizationNotConsultedWhenHeadMoved(t *testing.T) {
	f := newFixture(t,
		map[string]string{"other.txt": "main content\n"},
		map[string]string{"pr.txt": "pr content\n"},
	)
	runGit(t, f.origin, "update-ref", "refs/heads/pr-branch", runGit(t, f.origin, "rev-parse", "main"))
	calls := 0
	result, err := Execute(context.Background(), Options{
		Repo:         "acme/widgets",
		Base:         f.base,
		Branch:       f.branch,
		ExpectedHead: f.head,
		Workspace:    f.workspace,
		RemoteURL:    f.origin,
		CheckTimeout: 30 * time.Second,
		Authorize:    func(context.Context) string { calls++; return "" },
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if result.Outcome != OutcomeRemoteHeadMoved {
		t.Fatalf("outcome = %q (%s), want remote-head-moved", result.Outcome, result.Reason)
	}
	if calls != 0 {
		t.Fatalf("authorize consulted %d times, want zero: a lease refusal precedes the seam", calls)
	}
}
