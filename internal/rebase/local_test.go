package rebase

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/misospace/courier/internal/git"
)

// localFixture is a plain local repository: a base branch, a pull request
// branch off it, and the base moved forward. It owns no remote, which is the
// world the local replay runs in.
type localFixture struct {
	dir     string
	base    string
	branch  string
	head    string
	baseTip string
}

func newLocalFixture(t *testing.T, mainEdits, prEdits map[string]string) localFixture {
	t.Helper()
	dir := t.TempDir()
	runGit(t, dir, "init", "--initial-branch=main")
	runGit(t, dir, "config", "user.name", "Courier Rebase Test")
	runGit(t, dir, "config", "user.email", "courier-rebase-test@example.invalid")
	writeFile(t, filepath.Join(dir, "shared.txt"), "one\ntwo\nthree\n")
	writeFile(t, filepath.Join(dir, "code.go"), "package main\n\nfunc main() {\n\tx := 1\n\t_ = x\n}\n")
	runGit(t, dir, "add", "--all", "--", ".")
	runGit(t, dir, "commit", "-m", "base")
	runGit(t, dir, "checkout", "-b", "pr-branch")
	for path, content := range prEdits {
		writeFile(t, filepath.Join(dir, path), content)
	}
	runGit(t, dir, "add", "--all", "--", ".")
	runGit(t, dir, "commit", "-m", "pr change")
	runGit(t, dir, "checkout", "main")
	for path, content := range mainEdits {
		writeFile(t, filepath.Join(dir, path), content)
	}
	if len(mainEdits) > 0 {
		runGit(t, dir, "add", "--all", "--", ".")
		runGit(t, dir, "commit", "-m", "main move")
	}
	baseTip := runGit(t, dir, "rev-parse", "main")
	// The engine reads the base containment through the workspace's base
	// remote ref. The local replay owns no remote, so the base is published
	// under that name.
	runGit(t, dir, "update-ref", "refs/remotes/origin/main", baseTip)
	head := runGit(t, dir, "rev-parse", "pr-branch")
	runGit(t, dir, "checkout", "pr-branch")
	return localFixture{dir: dir, base: "main", branch: "pr-branch", head: head, baseTip: baseTip}
}

func localOptions(f localFixture) LocalOptions {
	return LocalOptions{
		Repo:         "acme/widgets",
		Base:         f.base,
		Branch:       f.branch,
		Workspace:    f.dir,
		BaseRevision: f.base,
		ExpectedHead: f.head,
		Goal:         "replay the pull request onto its live base",
		Publish: func(ctx context.Context, leaseHead, proposedHead string) (LocalPublishOutcome, string, error) {
			return LocalPublishPublished, "", nil
		},
	}
}

// recordingPublish captures what the publication callback was handed.
type recordingPublish struct {
	calls    int
	lease    string
	proposed string
	outcome  LocalPublishOutcome
	reason   string
	err      error
}

func (p *recordingPublish) publish(ctx context.Context, leaseHead, proposedHead string) (LocalPublishOutcome, string, error) {
	p.calls++
	p.lease = leaseHead
	p.proposed = proposedHead
	if p.outcome == "" {
		p.outcome = LocalPublishPublished
	}
	return p.outcome, p.reason, p.err
}

// A clean replay rewrites the branch onto the base and publishes it under the
// lease the attempt read: the callback receives the lease head and the
// rebased head, and the branch now carries the base tip.
func TestLocalRepublishPublishesThroughLease(t *testing.T) {
	f := newLocalFixture(t,
		map[string]string{"shared.txt": "one\ntwo\nthree\nfour\n"},
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 2\n\t_ = x\n}\n"},
	)
	publisher := &recordingPublish{}
	opts := localOptions(f)
	opts.Publish = publisher.publish
	result, err := ExecuteLocal(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != OutcomePublished {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if publisher.calls != 1 {
		t.Fatalf("publish calls = %d, want exactly one", publisher.calls)
	}
	if publisher.lease != f.head {
		t.Fatalf("lease head = %q, want the head the attempt read", publisher.lease)
	}
	if publisher.proposed != result.Head || result.Head == "" {
		t.Fatalf("published head = %q (%q), want the rebased head", publisher.proposed, result.Head)
	}
	if result.Head == f.head {
		t.Fatal("the replay published the admission head; the branch was not rewritten")
	}
	if mergeBase := runGit(t, f.dir, "merge-base", f.baseTip, result.Head); mergeBase != f.baseTip {
		t.Fatalf("merge base = %q, want the base tip %q: the branch was not replayed onto the base", mergeBase, f.baseTip)
	}
	if !strings.Contains(result.Reason, "published") {
		t.Fatalf("reason = %q, want the publication named", result.Reason)
	}
}

// A branch that already contains the base has nothing to replay and nothing
// to publish.
func TestLocalUpToDatePublishesNothing(t *testing.T) {
	f := newLocalFixture(t, nil, map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 2\n\t_ = x\n}\n"})
	publisher := &recordingPublish{}
	opts := localOptions(f)
	opts.Publish = publisher.publish
	result, err := ExecuteLocal(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != OutcomeUpToDate {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if publisher.calls != 0 {
		t.Fatalf("publish calls = %d, want none", publisher.calls)
	}
}

// A two-sided code edit is never resolved mechanically: the attempt stops for
// a human and publishes nothing.
func TestLocalSemanticConflictPublishesNothing(t *testing.T) {
	f := newLocalFixture(t,
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 3\n\t_ = x\n}\n"},
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 2\n\t_ = x\n}\n"},
	)
	publisher := &recordingPublish{}
	opts := localOptions(f)
	opts.Publish = publisher.publish
	result, err := ExecuteLocal(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != OutcomeSemanticConflict {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if result.Conflict == nil || len(result.Conflict.Files) != 1 || result.Conflict.Files[0] != "code.go" {
		t.Fatalf("conflict = %#v, want code.go named for the human", result.Conflict)
	}
	if publisher.calls != 0 {
		t.Fatalf("publish calls = %d, want none", publisher.calls)
	}
	// The workspace was restored: the branch still sits at the leased head.
	workspace := &git.Workspace{Directory: f.dir}
	if head, err := workspace.Head(context.Background()); err != nil || head != f.head {
		t.Fatalf("workspace head = %q (%v), want the restored branch", head, err)
	}
}

// A workspace that does not sit at the leased head is a stale checkout: the
// attempt declines and publishes nothing.
func TestLocalRemoteHeadMovedWhenWorkspaceHeadDiffers(t *testing.T) {
	f := newLocalFixture(t,
		map[string]string{"shared.txt": "one\ntwo\nthree\nfour\n"},
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 2\n\t_ = x\n}\n"},
	)
	publisher := &recordingPublish{}
	opts := localOptions(f)
	opts.ExpectedHead = f.baseTip
	opts.Publish = publisher.publish
	result, err := ExecuteLocal(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != OutcomeRemoteHeadMoved {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if publisher.calls != 0 {
		t.Fatalf("publish calls = %d, want none", publisher.calls)
	}
}

// A writer that moved the branch between the read and the publication
// refuses the lease: the attempt ends as writer contention, not a failure.
func TestLocalLeaseMovedFromPublishCallback(t *testing.T) {
	f := newLocalFixture(t,
		map[string]string{"shared.txt": "one\ntwo\nthree\nfour\n"},
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 2\n\t_ = x\n}\n"},
	)
	publisher := &recordingPublish{outcome: LocalPublishLeaseMoved, reason: "the work ref moved"}
	opts := localOptions(f)
	opts.Publish = publisher.publish
	result, err := ExecuteLocal(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != OutcomeRemoteHeadMoved {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if !strings.Contains(result.Reason, "the work ref moved") {
		t.Fatalf("reason = %q, want the callback's reason", result.Reason)
	}
}

// The publication is refused by the callback as unauthorized: nothing is
// published and the lease stays intact.
func TestLocalNotAuthorizedFromPublishCallback(t *testing.T) {
	f := newLocalFixture(t,
		map[string]string{"shared.txt": "one\ntwo\nthree\nfour\n"},
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 2\n\t_ = x\n}\n"},
	)
	publisher := &recordingPublish{outcome: LocalPublishNotAuthorized, reason: "the pull request no longer authorizes the replay"}
	opts := localOptions(f)
	opts.Publish = publisher.publish
	result, err := ExecuteLocal(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != OutcomeNotAuthorized {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if !strings.Contains(result.Reason, "no longer authorizes") {
		t.Fatalf("reason = %q, want the callback's reason", result.Reason)
	}
}

// An Authorize seam that declines stops the attempt before the publication
// runs: the callback is never asked.
func TestLocalAuthorizeDeclinesBeforePublish(t *testing.T) {
	f := newLocalFixture(t,
		map[string]string{"shared.txt": "one\ntwo\nthree\nfour\n"},
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 2\n\t_ = x\n}\n"},
	)
	publisher := &recordingPublish{}
	opts := localOptions(f)
	opts.Publish = publisher.publish
	opts.Authorize = func(ctx context.Context) string {
		return "pull request #7 no longer authorizes the replay; nothing was published"
	}
	result, err := ExecuteLocal(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != OutcomeNotAuthorized {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if !strings.Contains(result.Reason, "no longer authorizes") {
		t.Fatalf("reason = %q, want the decline reason", result.Reason)
	}
	if publisher.calls != 0 {
		t.Fatalf("publish calls = %d, want none", publisher.calls)
	}
}

// A conflicted file over the prompt bound is an input-size limitation, not a
// decision: it is never sent truncated, and the conflict report says so.
func TestLocalOversizedConflictIsPreserved(t *testing.T) {
	f := newLocalFixture(t,
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 3\n\t_ = x\n}\n"},
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 2\n\t_ = x\n}\n"},
	)
	resolver := &localResolver{files: map[string]string{"code.go": "package main\n"}}
	publisher := &recordingPublish{}
	opts := localOptions(f)
	opts.Publish = publisher.publish
	opts.ModelResolver = resolver
	opts.AssistMaxFileBytes = 8
	result, err := ExecuteLocal(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != OutcomeSemanticConflict {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if result.Conflict == nil || !result.Conflict.OversizedInput {
		t.Fatalf("conflict = %#v, want the oversized input reported", result.Conflict)
	}
	if resolver.calls != 0 {
		t.Fatalf("resolver calls = %d, want none: the file was never sent", resolver.calls)
	}
	if publisher.calls != 0 {
		t.Fatalf("publish calls = %d, want none", publisher.calls)
	}
}

// A configured resolver is consulted for the rejected conflict, and the
// replay publishes the resolution it validated.
func TestLocalResolverResolvesTheRejectedConflict(t *testing.T) {
	f := newLocalFixture(t,
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 3\n\t_ = x\n}\n"},
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 2\n\t_ = x\n}\n"},
	)
	resolver := &localResolver{files: map[string]string{
		"code.go": "package main\n\nfunc main() {\n\tx := 9\n\t_ = x\n}\n",
	}}
	publisher := &recordingPublish{}
	opts := localOptions(f)
	opts.Publish = publisher.publish
	opts.ModelResolver = resolver
	result, err := ExecuteLocal(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if resolver.calls != 1 {
		t.Fatalf("resolver calls = %d, want exactly one", resolver.calls)
	}
	if result.Outcome != OutcomePublished {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if publisher.calls != 1 {
		t.Fatalf("publish calls = %d, want exactly one", publisher.calls)
	}
	data, err := os.ReadFile(filepath.Join(f.dir, "code.go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "x := 9") {
		t.Fatalf("resolved file = %s, want the model's resolution", data)
	}
}

// Without a resolver the same conflict is a decision the closed rules cannot
// make: the attempt stops for a human and publishes nothing.
func TestLocalWithoutResolverTheConflictStops(t *testing.T) {
	f := newLocalFixture(t,
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 3\n\t_ = x\n}\n"},
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 2\n\t_ = x\n}\n"},
	)
	publisher := &recordingPublish{}
	opts := localOptions(f)
	opts.Publish = publisher.publish
	result, err := ExecuteLocal(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != OutcomeSemanticConflict {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if publisher.calls != 0 {
		t.Fatalf("publish calls = %d, want none", publisher.calls)
	}
}

// A required bounded check that cannot run fails the attempt closed: nothing
// is published on an unverified replay.
func TestLocalRequiredCheckToolFailsClosed(t *testing.T) {
	f := newLocalFixture(t,
		map[string]string{"shared.txt": "one\ntwo\nthree\nfour\n"},
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 2\n\t_ = x\n}\n"},
	)
	writeFile(t, filepath.Join(f.dir, "go.mod"), "module example.com/widgets\n\ngo 1.21\n")
	runGit(t, f.dir, "add", "--all", "--", ".")
	runGit(t, f.dir, "commit", "-m", "module")
	// The replay is leased to the branch head, which moved with the commit.
	f.head = runGit(t, f.dir, "rev-parse", "pr-branch")
	publisher := &recordingPublish{}
	opts := localOptions(f)
	opts.Publish = publisher.publish
	opts.RequireCheckTool = true
	t.Setenv("PATH", gitOnlyPath(t))
	result, err := ExecuteLocal(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != OutcomeFailed {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if !strings.Contains(result.Reason, "Go toolchain is unavailable") {
		t.Fatalf("reason = %q, want the missing toolchain named", result.Reason)
	}
	if publisher.calls != 0 {
		t.Fatalf("publish calls = %d, want none", publisher.calls)
	}
}

// The required inputs are named when they are missing.
func TestLocalValidateRequiresItsInputs(t *testing.T) {
	opts := LocalOptions{}
	err := validateLocalOptions(opts)
	if err == nil {
		t.Fatal("missing inputs were accepted")
	}
	for _, want := range []string{"workspace directory", "base ref", "PR head branch", "base revision", "expected remote head", "publication callback"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %q, want %q named", err, want)
		}
	}
}

// gitOnlyPath returns a PATH directory that holds git and nothing else, so a
// Go toolchain lookup fails while git still runs.
func gitOnlyPath(t *testing.T) string {
	t.Helper()
	gitPath, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	script := "#!/bin/sh\nexec \"" + gitPath + "\" \"$@\"\n"
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

// localResolver answers the engine's single model-assisted turn.
type localResolver struct {
	calls int
	files map[string]string
}

func (r *localResolver) Resolve(ctx context.Context, req AssistRequest) (*AssistResolution, error) {
	r.calls++
	return &AssistResolution{Files: r.files, Model: "test/model"}, nil
}
