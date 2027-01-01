package harness

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	courier "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/forge"
	"github.com/misospace/courier/internal/rebase"
)

// preflightWorld is a local repository rendered as the broker's snapshot: a
// base branch, a pull request branch off it, and the base moved forward.
type preflightWorld struct {
	head    string
	baseTip string
	bundle  []byte
}

func newPreflightWorld(t *testing.T, mainEdits, prEdits map[string]string) preflightWorld {
	t.Helper()
	dir := t.TempDir()
	gitCmd(t, dir, "init", "--quiet", "--initial-branch=main", ".")
	gitCmd(t, dir, "config", "gc.auto", "0")
	writeFile(t, filepath.Join(dir, "shared.txt"), "one\ntwo\nthree\n")
	writeFile(t, filepath.Join(dir, "code.go"), "package main\n\nfunc main() {\n\tx := 1\n\t_ = x\n}\n")
	writeFile(t, filepath.Join(dir, "notes.md"), "intro\n# header\nbody\n")
	gitCmd(t, dir, "add", "--all", "--", ".")
	gitCommit(t, dir, "base")
	gitCmd(t, dir, "checkout", "--quiet", "-b", "pr-branch")
	for path, content := range prEdits {
		writeFile(t, filepath.Join(dir, path), content)
	}
	gitCmd(t, dir, "add", "--all", "--", ".")
	gitCommit(t, dir, "pr change")
	gitCmd(t, dir, "checkout", "--quiet", "main")
	for path, content := range mainEdits {
		writeFile(t, filepath.Join(dir, path), content)
	}
	gitCmd(t, dir, "add", "--all", "--", ".")
	gitCommit(t, dir, "main move")
	head := gitRev(t, dir, "rev-parse", "pr-branch")
	baseTip := gitRev(t, dir, "rev-parse", "main")
	gitCmd(t, dir, "update-ref", snapshotWorkRef, head)
	gitCmd(t, dir, "update-ref", snapshotBaseRef, baseTip)
	return preflightWorld{head: head, baseTip: baseTip, bundle: gitBundle(t, dir, snapshotWorkRef, snapshotBaseRef)}
}

// fakePreflightBroker records every broker call the pre-flight makes.
type fakePreflightBroker struct {
	snapshot   BrokerSnapshot
	snapshots  int
	imports    []string
	publishes  []string
	comments   []string
	importErr  error
	publishErr error
	// publishRetrySucceeds fails the first PublishLease call with publishErr
	// and answers the retries successfully — the broker's confirmation settling
	// a push that landed while its post-push observation was unavailable.
	publishRetrySucceeds bool
	publishCalls         int
}

func (b *fakePreflightBroker) Snapshot(ctx context.Context) (BrokerSnapshot, error) {
	b.snapshots++
	return b.snapshot, nil
}

func (b *fakePreflightBroker) ImportLeaseBundle(ctx context.Context, bundle []byte, proposedOID, expectedTip string) error {
	b.imports = append(b.imports, proposedOID+"|"+expectedTip)
	return b.importErr
}

func (b *fakePreflightBroker) PublishLease(ctx context.Context, expectedWorkOID, proposedOID string) (Publication, error) {
	b.publishCalls++
	b.publishes = append(b.publishes, expectedWorkOID+"|"+proposedOID)
	if b.publishErr != nil && !(b.publishRetrySucceeds && b.publishCalls > 1) {
		return Publication{}, b.publishErr
	}
	return Publication{OID: proposedOID}, nil
}

func (b *fakePreflightBroker) CommentPullRequest(ctx context.Context, body string) error {
	b.comments = append(b.comments, body)
	return nil
}

// fakeForgeReader answers the pull-request reads in order, so a test can
// make the pull request drift between the first read and the publication
// boundary.
type fakeForgeReader struct {
	records []forge.PullRequest
	errs    []error
	calls   int
}

func (f *fakeForgeReader) ReadPullRequest(ctx context.Context, repo string, number int) (forge.PullRequest, error) {
	index := f.calls
	f.calls++
	if index < len(f.errs) && f.errs[index] != nil {
		return forge.PullRequest{}, f.errs[index]
	}
	if index < len(f.records) {
		return f.records[index], nil
	}
	if len(f.records) > 0 {
		// The publication boundary re-reads the pull request; an unchanged
		// world answers the same record again.
		return f.records[len(f.records)-1], nil
	}
	return forge.PullRequest{}, errors.New("no pull request recorded")
}

// countingResolver records the model-assisted turns the replay asked for.
type countingResolver struct {
	calls int
	files map[string]string
}

func (r *countingResolver) Resolve(ctx context.Context, req rebase.AssistRequest) (*rebase.AssistResolution, error) {
	r.calls++
	return &rebase.AssistResolution{Files: r.files, Model: "test/model"}, nil
}

func preflightPullRequest(world preflightWorld, conflicting bool) forge.PullRequest {
	mergeable := !conflicting
	state := "clean"
	if conflicting {
		state = "dirty"
	}
	return forge.PullRequest{
		Number:         7,
		Repo:           "acme/widgets",
		BaseRepo:       "acme/widgets",
		BaseRef:        "main",
		HeadRepo:       "acme/widgets",
		HeadRef:        "pr-branch",
		HeadSHA:        world.head,
		State:          "open",
		Mergeable:      &mergeable,
		MergeableState: state,
	}
}

func preflightConfig(t *testing.T, world preflightWorld, broker *fakePreflightBroker, reader *fakeForgeReader) RebasePreflightConfig {
	t.Helper()
	broker.snapshot = BrokerSnapshot{
		Data:          world.bundle,
		Tip:           world.head,
		BaseTip:       world.baseTip,
		WorkRefExists: true,
	}
	return RebasePreflightConfig{
		Mode:         courier.ModeFixPR,
		Repo:         "acme/widgets",
		Ref:          7,
		Branch:       "pr-branch",
		ExpectedHead: world.head,
		Goal:         "replay the pull request onto its live base",
		Broker:       broker,
		Forge:        reader,
		WorkspaceDir: filepath.Join(t.TempDir(), "preflight"),
	}
}

// mechanicalEdits make the replay stop on a comment-only overlap the closed
// rules resolve: the pull request side extends the base side.
var (
	mechanicalMainEdits = map[string]string{"notes.md": "intro\n# header (main)\nbody\n"}
	mechanicalPREdits   = map[string]string{"notes.md": "intro\n# header (main)\n# pr addition\nbody\n"}
	semanticMainEdits   = map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 3\n\t_ = x\n}\n"}
	semanticPREdits     = map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 2\n\t_ = x\n}\n"}
)

// A pull request the forge does not report as conflicting changes nothing: no
// snapshot, no import, no publication, no comment, and no model turn.
func TestRebasePreflightCleanPullRequestChangesNothing(t *testing.T) {
	world := newPreflightWorld(t,
		map[string]string{"shared.txt": "one\ntwo\nthree\nfour\n"},
		map[string]string{"code.go": "package main\n\nfunc main() {\n\tx := 2\n\t_ = x\n}\n"},
	)
	broker := &fakePreflightBroker{}
	reader := &fakeForgeReader{records: []forge.PullRequest{preflightPullRequest(world, false)}}
	resolver := &countingResolver{}
	cfg := preflightConfig(t, world, broker, reader)
	cfg.ModelResolver = resolver
	result, err := RunRebasePreflight(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != PreflightNotNeeded {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if broker.snapshots != 0 || len(broker.imports) != 0 || len(broker.publishes) != 0 || len(broker.comments) != 0 {
		t.Fatalf("broker calls = %d snapshots, %d imports, %d publishes, %d comments; want none", broker.snapshots, len(broker.imports), len(broker.publishes), len(broker.comments))
	}
	if resolver.calls != 0 {
		t.Fatalf("resolver calls = %d, want none", resolver.calls)
	}
}

// A conflicting pull request whose conflict the closed rules resolve is
// replayed and published under the lease, with no forge write at all.
func TestRebasePreflightMechanicalConflictPublishes(t *testing.T) {
	world := newPreflightWorld(t, mechanicalMainEdits, mechanicalPREdits)
	broker := &fakePreflightBroker{}
	reader := &fakeForgeReader{records: []forge.PullRequest{preflightPullRequest(world, true)}}
	cfg := preflightConfig(t, world, broker, reader)
	result, err := RunRebasePreflight(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != PreflightPublished {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if len(broker.imports) != 1 || len(broker.publishes) != 1 {
		t.Fatalf("imports = %v, publishes = %v; want one of each", broker.imports, broker.publishes)
	}
	if !strings.HasSuffix(broker.imports[0], "|"+world.head) {
		t.Fatalf("import = %q, want the lease head %q", broker.imports[0], world.head)
	}
	published := strings.SplitN(broker.publishes[0], "|", 2)
	if published[0] != world.head {
		t.Fatalf("published under %q, want the lease head %q", published[0], world.head)
	}
	if published[1] == world.head {
		t.Fatal("the publication carried the admission head; the branch was not rewritten")
	}
	if len(broker.comments) != 0 {
		t.Fatalf("comments = %v, want none: the pre-flight writes no forge state", broker.comments)
	}
	if result.EngineResult == nil || result.EngineResult.Outcome != rebase.OutcomePublished {
		t.Fatalf("engine result = %#v, want the published replay", result.EngineResult)
	}
}

// A conflict the closed rules cannot resolve stops the pre-flight for a
// human, and nothing is published.
func TestRebasePreflightSemanticConflictPublishesNothing(t *testing.T) {
	world := newPreflightWorld(t, semanticMainEdits, semanticPREdits)
	broker := &fakePreflightBroker{}
	reader := &fakeForgeReader{records: []forge.PullRequest{preflightPullRequest(world, true)}}
	cfg := preflightConfig(t, world, broker, reader)
	result, err := RunRebasePreflight(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != PreflightSemanticConflict {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if len(broker.imports) != 0 || len(broker.publishes) != 0 {
		t.Fatalf("imports = %v, publishes = %v; want none", broker.imports, broker.publishes)
	}
	if !strings.Contains(result.Reason, "code.go") {
		t.Fatalf("reason = %q, want the conflicting file named", result.Reason)
	}
}

// A conflict whose file is over the prompt bound is an input-size
// limitation: it needs a full-context worker, and nothing is published.
func TestRebasePreflightOversizedConflictNeedsFullContext(t *testing.T) {
	world := newPreflightWorld(t, semanticMainEdits, semanticPREdits)
	broker := &fakePreflightBroker{}
	reader := &fakeForgeReader{records: []forge.PullRequest{preflightPullRequest(world, true)}}
	resolver := &countingResolver{}
	cfg := preflightConfig(t, world, broker, reader)
	cfg.ModelResolver = resolver
	cfg.AssistMaxFileBytes = 8
	result, err := RunRebasePreflight(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != PreflightFullContext {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if resolver.calls != 0 {
		t.Fatalf("resolver calls = %d, want none: the file was never sent", resolver.calls)
	}
	if len(broker.imports) != 0 || len(broker.publishes) != 0 {
		t.Fatalf("imports = %v, publishes = %v; want none", broker.imports, broker.publishes)
	}
}

// The model-assisted turn belongs to the conflict the rules rejected, and it
// runs only when a resolver was configured: without one the same conflict is
// a decision for a human.
func TestRebasePreflightResolverIsUsedOnlyWhenProvided(t *testing.T) {
	world := newPreflightWorld(t, semanticMainEdits, semanticPREdits)
	resolver := &countingResolver{files: map[string]string{
		"code.go": "package main\n\nfunc main() {\n\tx := 9\n\t_ = x\n}\n",
	}}
	broker := &fakePreflightBroker{}
	reader := &fakeForgeReader{records: []forge.PullRequest{preflightPullRequest(world, true)}}
	cfg := preflightConfig(t, world, broker, reader)
	cfg.ModelResolver = resolver
	result, err := RunRebasePreflight(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != PreflightPublished {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if resolver.calls != 1 {
		t.Fatalf("resolver calls = %d, want exactly one", resolver.calls)
	}

	denied := &fakePreflightBroker{}
	deniedReader := &fakeForgeReader{records: []forge.PullRequest{preflightPullRequest(world, true)}}
	deniedCfg := preflightConfig(t, world, denied, deniedReader)
	deniedResult, err := RunRebasePreflight(context.Background(), deniedCfg)
	if err != nil {
		t.Fatal(err)
	}
	if deniedResult.Outcome != PreflightSemanticConflict {
		t.Fatalf("outcome without a resolver = %q (%s)", deniedResult.Outcome, deniedResult.Reason)
	}
	if len(denied.publishes) != 0 {
		t.Fatalf("publishes = %v, want none", denied.publishes)
	}
}

// The rebase lane always replays: it has no merge-state gate, because a
// rebase run exists to replay the branch.
func TestRebasePreflightRebaseModeReplaysWithoutTheConflictGate(t *testing.T) {
	world := newPreflightWorld(t, mechanicalMainEdits, mechanicalPREdits)
	broker := &fakePreflightBroker{}
	reader := &fakeForgeReader{records: []forge.PullRequest{preflightPullRequest(world, false)}}
	cfg := preflightConfig(t, world, broker, reader)
	cfg.Mode = courier.ModeRebase
	result, err := RunRebasePreflight(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != PreflightPublished {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if len(broker.publishes) != 1 {
		t.Fatalf("publishes = %v, want one", broker.publishes)
	}
}

// A rebase lane conflict the rules cannot resolve stops for a human.
func TestRebasePreflightRebaseModeSemanticConflict(t *testing.T) {
	world := newPreflightWorld(t, semanticMainEdits, semanticPREdits)
	broker := &fakePreflightBroker{}
	reader := &fakeForgeReader{records: []forge.PullRequest{preflightPullRequest(world, true)}}
	cfg := preflightConfig(t, world, broker, reader)
	cfg.Mode = courier.ModeRebase
	result, err := RunRebasePreflight(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != PreflightSemanticConflict {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if len(broker.publishes) != 0 {
		t.Fatalf("publishes = %v, want none", broker.publishes)
	}
}

// A work ref that moved before the replay started declines the replay: the
// lease names a head the world no longer holds.
func TestRebasePreflightMovedSnapshotTipDeclines(t *testing.T) {
	world := newPreflightWorld(t, mechanicalMainEdits, mechanicalPREdits)
	broker := &fakePreflightBroker{}
	reader := &fakeForgeReader{records: []forge.PullRequest{preflightPullRequest(world, true)}}
	cfg := preflightConfig(t, world, broker, reader)
	broker.snapshot.Tip = world.baseTip
	result, err := RunRebasePreflight(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != PreflightRemoteHeadMoved {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if len(broker.imports) != 0 || len(broker.publishes) != 0 {
		t.Fatalf("imports = %v, publishes = %v; want none", broker.imports, broker.publishes)
	}
}

// A pull request that drifts between the first read and the publication
// boundary no longer authorizes the rewrite: nothing is published.
func TestRebasePreflightDriftAtPublicationBoundaryDeclines(t *testing.T) {
	world := newPreflightWorld(t, mechanicalMainEdits, mechanicalPREdits)
	drifted := preflightPullRequest(world, true)
	drifted.HeadSHA = strings.Repeat("a", 40)
	broker := &fakePreflightBroker{}
	reader := &fakeForgeReader{records: []forge.PullRequest{preflightPullRequest(world, true), drifted}}
	cfg := preflightConfig(t, world, broker, reader)
	result, err := RunRebasePreflight(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != PreflightNotAuthorized {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if len(broker.imports) != 0 || len(broker.publishes) != 0 {
		t.Fatalf("imports = %v, publishes = %v; want none", broker.imports, broker.publishes)
	}
}

// A lease the broker refuses because the work ref moved is writer
// contention, not a failure.
func TestRebasePreflightLeaseMovedAtPublication(t *testing.T) {
	world := newPreflightWorld(t, mechanicalMainEdits, mechanicalPREdits)
	broker := &fakePreflightBroker{publishErr: fmt.Errorf("harness: %w", ErrLeaseMoved)}
	reader := &fakeForgeReader{records: []forge.PullRequest{preflightPullRequest(world, true)}}
	cfg := preflightConfig(t, world, broker, reader)
	result, err := RunRebasePreflight(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != PreflightRemoteHeadMoved {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
}

// A retryable refusal may mean the post-push observation was transiently
// unavailable while the push landed. The pre-flight retries the broker's own
// publication confirmation, which settles the retry by re-running its
// mandatory postflight — the run never settles on a tip equality the broker
// did not confirm.
func TestRebasePreflightRetryablePublishFailureRetriesBrokerConfirmation(t *testing.T) {
	shrinkRetryDelays(t)
	world := newPreflightWorld(t, mechanicalMainEdits, mechanicalPREdits)
	broker := &fakePreflightBroker{
		publishErr:           &BrokerCallError{StatusCode: http.StatusServiceUnavailable, Category: "is temporarily unavailable", Retryable: true},
		publishRetrySucceeds: true,
	}
	reader := &fakeForgeReader{records: []forge.PullRequest{preflightPullRequest(world, true)}}
	cfg := preflightConfig(t, world, broker, reader)
	result, err := RunRebasePreflight(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != PreflightPublished {
		t.Fatalf("outcome = %q (%s), want published", result.Outcome, result.Reason)
	}
	if len(broker.publishes) < 2 {
		t.Fatalf("publishes = %v, want the confirmation retried", broker.publishes)
	}
	for _, pub := range broker.publishes {
		if pub != broker.publishes[0] {
			t.Fatalf("publishes = %v, want every retry to re-cite the original lease", broker.publishes)
		}
	}
	if broker.snapshots != 1 {
		t.Fatalf("snapshots = %d, want 1 (settlement rides the broker's confirmation, not a re-observation)", broker.snapshots)
	}
}

// A retryable refusal that never confirms means the broker never settled the
// publication: the run reports the publication failure after the bounded
// retries.
func TestRebasePreflightRetryablePublishFailureWithoutConfirmationFails(t *testing.T) {
	shrinkRetryDelays(t)
	world := newPreflightWorld(t, mechanicalMainEdits, mechanicalPREdits)
	broker := &fakePreflightBroker{
		publishErr: &BrokerCallError{StatusCode: http.StatusServiceUnavailable, Category: "is temporarily unavailable", Retryable: true},
	}
	reader := &fakeForgeReader{records: []forge.PullRequest{preflightPullRequest(world, true)}}
	cfg := preflightConfig(t, world, broker, reader)
	result, err := RunRebasePreflight(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != PreflightFailed {
		t.Fatalf("outcome = %q (%s), want failed", result.Outcome, result.Reason)
	}
	if len(broker.publishes) < 2 {
		t.Fatalf("publishes = %v, want the bounded retries to run", broker.publishes)
	}
}

// A definite (non-retryable) refusal is not retried: the broker's denial is
// authoritative and the run settles as a failure without another call.
func TestRebasePreflightDefinitePublishRefusalIsNotRetried(t *testing.T) {
	world := newPreflightWorld(t, mechanicalMainEdits, mechanicalPREdits)
	broker := &fakePreflightBroker{
		publishErr: &BrokerCallError{StatusCode: http.StatusUnprocessableEntity, Category: "denied the operation"},
	}
	reader := &fakeForgeReader{records: []forge.PullRequest{preflightPullRequest(world, true)}}
	cfg := preflightConfig(t, world, broker, reader)
	result, err := RunRebasePreflight(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != PreflightFailed {
		t.Fatalf("outcome = %q (%s), want failed", result.Outcome, result.Reason)
	}
	if len(broker.publishes) != 1 {
		t.Fatalf("publishes = %v, want one call (a definite refusal is not retried)", broker.publishes)
	}
	if broker.snapshots != 1 {
		t.Fatalf("snapshots = %d, want 1 (no re-observation for a definite refusal)", broker.snapshots)
	}
}

// A pull request that does not exist is a human's problem, not a failure.
func TestRebasePreflightMissingPullRequestNeedsHuman(t *testing.T) {
	world := newPreflightWorld(t, mechanicalMainEdits, mechanicalPREdits)
	broker := &fakePreflightBroker{}
	reader := &fakeForgeReader{errs: []error{&BrokerCallError{StatusCode: http.StatusNotFound, Category: "denied the operation"}}}
	cfg := preflightConfig(t, world, broker, reader)
	result, err := RunRebasePreflight(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != PreflightNeedsHuman {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if !strings.Contains(result.Reason, "does not exist") {
		t.Fatalf("reason = %q, want the missing pull request named", result.Reason)
	}
}

// An unreadable forge parks the run for a bounded retry: the world was never
// observed, so the pre-flight replays nothing.
func TestRebasePreflightUnreadableForgeIsBlocked(t *testing.T) {
	world := newPreflightWorld(t, mechanicalMainEdits, mechanicalPREdits)
	broker := &fakePreflightBroker{}
	reader := &fakeForgeReader{errs: []error{forge.ErrUnsupported}}
	cfg := preflightConfig(t, world, broker, reader)
	result, err := RunRebasePreflight(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != PreflightBlockedExternal {
		t.Fatalf("outcome = %q (%s)", result.Outcome, result.Reason)
	}
	if broker.snapshots != 0 {
		t.Fatalf("snapshots = %d, want none", broker.snapshots)
	}
}

// The configuration is named when it is incomplete.
func TestRebasePreflightValidatesItsConfiguration(t *testing.T) {
	if _, err := RunRebasePreflight(context.Background(), RebasePreflightConfig{}); err == nil {
		t.Fatal("an empty configuration was accepted")
	}
	world := newPreflightWorld(t, mechanicalMainEdits, mechanicalPREdits)
	broker := &fakePreflightBroker{}
	reader := &fakeForgeReader{records: []forge.PullRequest{preflightPullRequest(world, true)}}
	cfg := preflightConfig(t, world, broker, reader)
	cfg.Mode = courier.ModeResolveIssue
	if _, err := RunRebasePreflight(context.Background(), cfg); err == nil {
		t.Fatal("an unrelated mode was accepted")
	}
}

// The pre-flight workspace is dedicated: the run's own tree is never the
// replay's tree.
func TestRebasePreflightWorkspaceIsDedicated(t *testing.T) {
	world := newPreflightWorld(t, mechanicalMainEdits, mechanicalPREdits)
	broker := &fakePreflightBroker{}
	reader := &fakeForgeReader{records: []forge.PullRequest{preflightPullRequest(world, true)}}
	cfg := preflightConfig(t, world, broker, reader)
	stale := filepath.Join(cfg.WorkspaceDir, "stale")
	if err := os.MkdirAll(stale, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := RunRebasePreflight(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatalf("the stale workspace survived the pre-flight: %v", err)
	}
}
