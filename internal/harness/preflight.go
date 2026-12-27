package harness

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	courier "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/forge"
	couriergit "github.com/misospace/courier/internal/git"
	"github.com/misospace/courier/internal/rebase"
)

// The rebase pre-flight is the control-side replay: it takes the live pull
// request's own conflict verdict, replays the branch onto the pinned base
// mechanically, and publishes the rewrite through the broker's leased
// publication. It runs before any worker or model turn, so a conflict a
// trusted rule can resynchronize never reaches the coordinator as a
// mid-merge workspace.
//
// It is deterministic: every decision comes from the forge's own pull request
// record, the broker's own snapshot, and the closed mechanical rules. The one
// optional seam is the model-assisted conflict resolution, and it is consulted
// only when a caller configured a resolver — a nil resolver is the
// closed-rules engine alone.
//
// It writes no forge state. The pull request is read, the git rewrite is
// imported and published through the broker, and the human-readable refusal
// note is the caller's to post: a pre-flight that found nothing to replay
// leaves the world exactly as it found it.

// PreflightBroker is the broker surface the pre-flight needs: one live
// observation, the leased import of a rewritten bundle, and the leased
// publication of the rewritten head.
type PreflightBroker interface {
	// Snapshot observes the live work tip, the base tip, and the seed bundle.
	Snapshot(ctx context.Context) (BrokerSnapshot, error)
	// ImportLeaseBundle imports a bundle that rewrites history, under the
	// lease the publication will be made with.
	ImportLeaseBundle(ctx context.Context, bundle []byte, proposedOID, expectedTip string) error
	// PublishLease publishes the rewritten head under the lease.
	PublishLease(ctx context.Context, expectedWorkOID, proposedOID string) (Publication, error)
	// CommentPullRequest writes one comment on the pinned pull request.
	CommentPullRequest(ctx context.Context, body string) error
}

// PreflightForgeReader reads the pinned pull request. It is a read-only
// surface: the pre-flight never mutates the forge.
type PreflightForgeReader interface {
	ReadPullRequest(ctx context.Context, repo string, number int) (forge.PullRequest, error)
}

// RebasePreflightOutcome is the terminal classification of one pre-flight.
type RebasePreflightOutcome string

const (
	// PreflightNotNeeded: the pull request is not in a conflict state the
	// pre-flight may act on, or no head was named to lease the replay to.
	// Nothing was read beyond the pull request and nothing was changed.
	PreflightNotNeeded RebasePreflightOutcome = "not-needed"
	// PreflightFullContext: the conflict's input was over the model prompt
	// bound, so it was never sent truncated and needs a full-context worker
	// rather than a human ruling. Nothing was published.
	PreflightFullContext RebasePreflightOutcome = "full-context"
	// PreflightPublished: the rewritten head was published under the lease.
	PreflightPublished RebasePreflightOutcome = "published"
	// PreflightUpToDate: the branch already contains the base tip; there was
	// nothing to replay and nothing to publish.
	PreflightUpToDate RebasePreflightOutcome = "up-to-date"
	// PreflightNoChangeNeeded: the repair condition is moot — the pull
	// request is no longer open.
	PreflightNoChangeNeeded RebasePreflightOutcome = "no-change-needed"
	// PreflightSemanticConflict: a conflicted hunk outside the mechanical
	// rules stopped the replay. A human must decide; nothing was published.
	PreflightSemanticConflict RebasePreflightOutcome = "semantic-conflict"
	// PreflightRemoteHeadMoved: the leased head moved before the publication
	// could land. Nothing was published.
	PreflightRemoteHeadMoved RebasePreflightOutcome = "remote-head-moved"
	// PreflightNotAuthorized: the live pull request no longer authorizes the
	// replay. Nothing was published.
	PreflightNotAuthorized RebasePreflightOutcome = "not-authorized"
	// PreflightFailed: the pre-flight failed for a reason that is neither a
	// semantic conflict nor writer contention.
	PreflightFailed RebasePreflightOutcome = "failed"
	// PreflightNeedsHuman: the pinned pull request could not be verified —
	// it is gone, or its identity no longer matches the run's.
	PreflightNeedsHuman RebasePreflightOutcome = "needs-human"
	// PreflightBlockedExternal: the forge could not be read, so the world was
	// never observed and the run is parked for a bounded retry.
	PreflightBlockedExternal RebasePreflightOutcome = "blocked-external"
)

// forgeMergeStateConflict is the forge's machine-readable merge verdict for a
// real merge conflict against the base branch. Only this value licenses a
// rewrite: a bare mergeable no also answers requests blocked by required
// checks or reviews.
const forgeMergeStateConflict = "dirty"

// preflightWorkspaceBranch is the short branch name the dedicated pre-flight
// workspace holds: the integration branch's short name, which is what the
// engine compares against the checked-out branch. It never leaves the control
// pod.
const preflightWorkspaceBranch = "integration"

// RebasePreflightConfig describes one pre-flight. Repo, Ref, and Branch
// name the pinned pull request; HeadRepo is the repository its head branch
// lives in (empty means Repo); ExpectedHead is the admission-pinned head the
// replay is leased to.
type RebasePreflightConfig struct {
	// Mode is the run's mode: fix-pr or rebase.
	Mode courier.Mode
	// Repo is the base repository the pull request is filed against.
	Repo string
	// Ref is the pull request number.
	Ref int
	// Branch is the pull request's head ref.
	Branch string
	// HeadRepo is the repository the head branch lives in; empty means Repo.
	HeadRepo string
	// ExpectedHead is the admission-pinned head the replay is leased to. In
	// fix-pr mode an empty value falls back to the head the forge reports.
	ExpectedHead string
	// Goal is the run's goal text, carried into a model-assisted resolution
	// request as context; reason text only.
	Goal string
	// ModelResolver, when non-nil, is the one model-assisted conflict
	// resolution turn the replay may use. nil means the closed-rules engine
	// alone.
	ModelResolver rebase.ModelResolver
	// AssistMaxFileBytes bounds one conflicted file's content included in
	// the model-assisted prompt; zero uses the engine's default.
	AssistMaxFileBytes int
	// AssistMaxDiffBytes bounds one side's diff included in the
	// model-assisted prompt; zero uses the engine's default.
	AssistMaxDiffBytes int
	// RequireCheckTool demands that the bounded Go build check can run.
	RequireCheckTool bool
	// Broker is the run's broker client.
	Broker PreflightBroker
	// Forge reads the pinned pull request.
	Forge PreflightForgeReader
	// WorkspaceDir is the dedicated pre-flight directory. It is emptied
	// before the replay and never shared with the run's other work.
	WorkspaceDir string
}

// RebasePreflightResult is the terminal record of one pre-flight.
type RebasePreflightResult struct {
	// Outcome is the pre-flight's classification.
	Outcome RebasePreflightOutcome
	// Reason is a bounded, human-readable summary of the classification.
	Reason string
	// EngineResult is the replay engine's own result, set when the engine
	// ran.
	EngineResult *rebase.Result
}

// RunRebasePreflight runs the pre-flight once. A configuration fault is an
// error; every other ending is a classified result, because the caller acts
// on the classification, not on an exception.
func RunRebasePreflight(ctx context.Context, cfg RebasePreflightConfig) (RebasePreflightResult, error) {
	if err := validatePreflightConfig(cfg); err != nil {
		return RebasePreflightResult{}, err
	}
	pullRequest, err := cfg.Forge.ReadPullRequest(ctx, cfg.Repo, cfg.Ref)
	if err != nil {
		return preflightReadFailure(cfg, err), nil
	}
	headRepo := preflightHeadRepo(cfg)

	// A pull request that is no longer open settles the run: the fix is moot
	// for fix-pr, and the replay is unauthorized for rebase.
	if !strings.EqualFold(pullRequest.State, "open") {
		observed := pullRequest.State
		if pullRequest.Merged {
			observed = "merged"
		}
		if cfg.Mode == courier.ModeFixPR {
			return RebasePreflightResult{Outcome: PreflightNoChangeNeeded,
				Reason: fmt.Sprintf("pull request #%d of %q is %s, not open; the repair condition is moot, so nothing was changed", cfg.Ref, cfg.Repo, observed)}, nil
		}
		return RebasePreflightResult{Outcome: PreflightNotAuthorized,
			Reason: fmt.Sprintf("pull request #%d of %q is %s, not open; the replay is not authorized and nothing was published", cfg.Ref, cfg.Repo, observed)}, nil
	}

	// The replay publishes a rewrite, so it re-asserts the base and head
	// identity from its own read rather than trusting an earlier one.
	if reason := preflightBaseReason(pullRequest, cfg); reason != "" {
		return RebasePreflightResult{Outcome: PreflightNeedsHuman, Reason: reason}, nil
	}
	if reason := preflightHeadReason(pullRequest, cfg, headRepo); reason != "" {
		return RebasePreflightResult{Outcome: PreflightNeedsHuman, Reason: reason}, nil
	}

	// Only the forge's explicit conflict verdict licenses a rewrite. A clean,
	// pending, blocked, or unreported merge state changes nothing.
	if cfg.Mode == courier.ModeFixPR && !forgeReportsConflict(pullRequest) {
		return RebasePreflightResult{Outcome: PreflightNotNeeded,
			Reason: fmt.Sprintf("pull request #%d of %q is not in a machine-verified conflict state with its base; the pre-flight changes nothing", cfg.Ref, cfg.Repo)}, nil
	}

	leaseHead := strings.TrimSpace(cfg.ExpectedHead)
	if cfg.Mode == courier.ModeFixPR && leaseHead == "" {
		leaseHead = strings.TrimSpace(pullRequest.HeadSHA)
	}
	if leaseHead == "" {
		if cfg.Mode == courier.ModeFixPR {
			return RebasePreflightResult{Outcome: PreflightNotNeeded,
				Reason: "neither the admission pin nor the forge answer named a head commit to lease the replay to"}, nil
		}
		return RebasePreflightResult{}, errors.New("harness: the rebase pre-flight requires the admission-pinned head to lease the replay to")
	}

	snapshot, err := cfg.Broker.Snapshot(ctx)
	if err != nil {
		return RebasePreflightResult{Outcome: PreflightFailed,
			Reason: fmt.Sprintf("the broker snapshot read failed: %s", brokerReason(err))}, nil
	}
	if !snapshot.WorkRefExists {
		return RebasePreflightResult{Outcome: PreflightFailed,
			Reason: "the broker reports no work ref, so the replay has no branch to rewrite"}, nil
	}
	if snapshot.Tip == "" || snapshot.BaseTip == "" {
		return RebasePreflightResult{Outcome: PreflightFailed,
			Reason: "the broker snapshot carries no usable tips, so the replay has no base to replay onto"}, nil
	}
	if snapshot.Tip != leaseHead {
		return RebasePreflightResult{Outcome: PreflightRemoteHeadMoved,
			Reason: fmt.Sprintf("the work ref tip %s is not the leased head %s; a writer moved it, so nothing was published", shortOID(snapshot.Tip), shortOID(leaseHead))}, nil
	}

	tree, err := preparePreflightWorkspace(ctx, cfg, snapshot, pullRequest.BaseRef)
	if err != nil {
		return RebasePreflightResult{Outcome: PreflightFailed, Reason: err.Error()}, nil
	}

	authorize := func(ctx context.Context) string {
		current, err := cfg.Forge.ReadPullRequest(ctx, cfg.Repo, cfg.Ref)
		if err != nil {
			return fmt.Sprintf("pull request #%d of %q could not be re-read at the publication boundary (%s); the run declines the rewrite rather than publish onto a target it cannot confirm", cfg.Ref, cfg.Repo, brokerReason(err))
		}
		if reason := preflightDriftReason(current, cfg, pullRequest.BaseRef, headRepo, leaseHead); reason != "" {
			return fmt.Sprintf("pull request #%d of %q no longer authorizes the replay at the publication boundary: %s; nothing was published", cfg.Ref, cfg.Repo, reason)
		}
		return ""
	}
	publish := func(ctx context.Context, leaseHead, proposedHead string) (rebase.LocalPublishOutcome, string, error) {
		head, bundle, err := tree.PublishBundle(ctx)
		if err != nil {
			return rebase.LocalPublishFailed, "render the publication bundle: " + err.Error(), nil
		}
		if head != proposedHead {
			return rebase.LocalPublishFailed, fmt.Sprintf("the publication bundle carries head %s, not the replayed head %s", shortOID(head), shortOID(proposedHead)), nil
		}
		if err := cfg.Broker.ImportLeaseBundle(ctx, bundle, head, leaseHead); err != nil {
			return rebase.LocalPublishFailed, "the broker refused the leased import: " + brokerReason(err), nil
		}
		if _, err := cfg.Broker.PublishLease(ctx, leaseHead, head); err != nil {
			switch {
			case errors.Is(err, ErrLeaseMoved):
				return rebase.LocalPublishLeaseMoved, "the broker refused the leased publication because the work ref moved: " + err.Error(), nil
			case errors.Is(err, ErrLeaseNotAuthorized):
				return rebase.LocalPublishNotAuthorized, "the broker refused the leased publication because the pull request no longer authorizes it: " + err.Error(), nil
			}
			// A retryable refusal means the broker's post-push observation was
			// transiently unavailable: the push may already have landed. Re-observe
			// the durable remote tip before settling the run — an uncertain outcome
			// is not a failure when the proposed OID is live.
			if isBrokerRetryable(err) {
				if snapshot, snapshotErr := cfg.Broker.Snapshot(ctx); snapshotErr == nil && snapshot.Tip == head {
					return rebase.LocalPublishPublished, "", nil
				}
			}
			return rebase.LocalPublishFailed, "the broker refused the leased publication: " + brokerReason(err), nil
		}
		return rebase.LocalPublishPublished, "", nil
	}

	engineResult, err := rebase.ExecuteLocal(ctx, rebase.LocalOptions{
		Repo:               cfg.Repo,
		Base:               pullRequest.BaseRef,
		Branch:             cfg.Branch,
		Workspace:          cfg.WorkspaceDir,
		WorkspaceBranch:    preflightWorkspaceBranch,
		BaseRevision:       snapshotBaseRef,
		ExpectedHead:       leaseHead,
		Goal:               cfg.Goal,
		ModelResolver:      cfg.ModelResolver,
		AssistMaxFileBytes: cfg.AssistMaxFileBytes,
		AssistMaxDiffBytes: cfg.AssistMaxDiffBytes,
		RequireCheckTool:   cfg.RequireCheckTool,
		Authorize:          authorize,
		Publish:            publish,
	})
	if err != nil {
		return RebasePreflightResult{}, err
	}
	return preflightOutcome(cfg, engineResult), nil
}

func validatePreflightConfig(cfg RebasePreflightConfig) error {
	var missing []string
	if cfg.Mode != courier.ModeFixPR && cfg.Mode != courier.ModeRebase {
		missing = append(missing, "mode")
	}
	if strings.TrimSpace(cfg.Repo) == "" {
		missing = append(missing, "repository")
	}
	if cfg.Ref < 1 {
		missing = append(missing, "pull request number")
	}
	if strings.TrimSpace(cfg.Branch) == "" {
		missing = append(missing, "pull request head branch")
	}
	if strings.TrimSpace(cfg.WorkspaceDir) == "" {
		missing = append(missing, "workspace directory")
	} else if !filepath.IsAbs(cfg.WorkspaceDir) {
		return errors.New("harness: the rebase pre-flight workspace directory must be absolute")
	}
	if cfg.Broker == nil {
		missing = append(missing, "broker client")
	}
	if cfg.Forge == nil {
		missing = append(missing, "forge reader")
	}
	if len(missing) > 0 {
		return fmt.Errorf("harness: the rebase pre-flight is missing %s", strings.Join(missing, ", "))
	}
	return nil
}

// preflightOutcome maps the replay engine's result onto the pre-flight's
// classification. The engine's own reason rides along, and a semantic
// conflict names the files a human has to decide.
func preflightOutcome(cfg RebasePreflightConfig, engine rebase.Result) RebasePreflightResult {
	result := RebasePreflightResult{EngineResult: &engine}
	switch engine.Outcome {
	case rebase.OutcomePublished:
		result.Outcome = PreflightPublished
		result.Reason = engine.Reason
	case rebase.OutcomeUpToDate:
		result.Outcome = PreflightUpToDate
		result.Reason = engine.Reason
	case rebase.OutcomeSemanticConflict:
		if cfg.Mode == courier.ModeFixPR && engine.Conflict != nil && engine.Conflict.OversizedInput {
			result.Outcome = PreflightFullContext
			result.Reason = engine.Reason
			return result
		}
		result.Outcome = PreflightSemanticConflict
		result.Reason = engine.Reason
		if engine.Conflict != nil && len(engine.Conflict.Files) > 0 {
			result.Reason = fmt.Sprintf("%s (files: %s)", engine.Reason, strings.Join(engine.Conflict.Files, ", "))
		}
	case rebase.OutcomeRemoteHeadMoved:
		result.Outcome = PreflightRemoteHeadMoved
		result.Reason = engine.Reason
	case rebase.OutcomeNotAuthorized:
		result.Outcome = PreflightNotAuthorized
		result.Reason = engine.Reason
	default:
		result.Outcome = PreflightFailed
		result.Reason = engine.Reason
	}
	return result
}

// preparePreflightWorkspace seeds the dedicated pre-flight tree from the
// broker's snapshot and pins what the replay needs: an identity for the
// replayed commits, and the base revision published as the workspace's base
// remote ref, because the engine reads the base containment through it and
// the local replay owns no remote.
func preparePreflightWorkspace(ctx context.Context, cfg RebasePreflightConfig, snapshot BrokerSnapshot, baseRef string) (*Integrator, error) {
	if err := os.RemoveAll(cfg.WorkspaceDir); err != nil {
		return nil, fmt.Errorf("the pre-flight workspace could not be cleared: %w", err)
	}
	if err := os.MkdirAll(cfg.WorkspaceDir, 0o700); err != nil {
		return nil, fmt.Errorf("the pre-flight workspace could not be created: %w", err)
	}
	tree := NewIntegrator(cfg.WorkspaceDir, nil)
	tip, err := tree.Seed(ctx, snapshot.Data)
	if err != nil {
		return nil, fmt.Errorf("the pre-flight workspace could not be seeded: %w", err)
	}
	if tip != snapshot.Tip {
		return nil, errors.New("harness: the seeded pre-flight tree does not match the observed snapshot tip")
	}
	// The replayed commits need an identity: the control image configures
	// none of its own.
	for _, setting := range [][]string{{"user.name", "courier"}, {"user.email", "courier@invalid"}} {
		if _, err := couriergit.Hardened(ctx, cfg.WorkspaceDir, "config", setting[0], setting[1]); err != nil {
			return nil, fmt.Errorf("the pre-flight workspace identity could not be set: %w", err)
		}
	}
	base, err := couriergit.ResolveCommit(ctx, cfg.WorkspaceDir, snapshotBaseRef)
	if err != nil {
		return nil, fmt.Errorf("the pre-flight base revision is unavailable: %w", err)
	}
	if _, err := couriergit.Hardened(ctx, cfg.WorkspaceDir, "update-ref", preflightBaseRemoteRef(baseRef), base); err != nil {
		return nil, fmt.Errorf("the pre-flight base ref could not be published: %w", err)
	}
	return tree, nil
}

// preflightBaseRemoteRef is the workspace-local ref the engine reads the
// base through. The local replay owns no remote, so the pinned base revision
// is published under this name.
func preflightBaseRemoteRef(baseRef string) string {
	return "refs/remotes/origin/" + baseRef
}

// forgeReportsConflict reports only the forge's unambiguous conflict answer:
// the authoritative mergeable no whose reported state names the conflict.
func forgeReportsConflict(pullRequest forge.PullRequest) bool {
	return pullRequest.Mergeable != nil && !*pullRequest.Mergeable && pullRequest.MergeableState == forgeMergeStateConflict
}

// preflightHeadRepo is the repository the pull request's head branch lives
// in: the configured one, or the base repository when none was configured.
func preflightHeadRepo(cfg RebasePreflightConfig) string {
	if headRepo := strings.TrimSpace(cfg.HeadRepo); headRepo != "" {
		return headRepo
	}
	return cfg.Repo
}

// preflightBaseReason names why the pull request's base identity does not
// match the run's, or "" when it does.
func preflightBaseReason(pullRequest forge.PullRequest, cfg RebasePreflightConfig) string {
	baseRepo := pullRequest.BaseRepo
	if baseRepo == "" {
		baseRepo = pullRequest.Repo
	}
	switch {
	case baseRepo == "" || pullRequest.BaseRef == "":
		return fmt.Sprintf("pull request #%d of %q has an incomplete base identity, so the pre-flight refuses to replay it", cfg.Ref, cfg.Repo)
	case baseRepo != cfg.Repo:
		return fmt.Sprintf("pull request #%d of %q targets base repository %q, not the run's repository; the pre-flight refuses to replay it", cfg.Ref, cfg.Repo, baseRepo)
	}
	if !safeRefComponent(pullRequest.BaseRef) {
		return fmt.Sprintf("pull request #%d of %q names an unusable base ref, so the pre-flight refuses to replay it", cfg.Ref, cfg.Repo)
	}
	return ""
}

// preflightHeadReason names why the pull request's head identity is not the
// branch this run may replay, or "" when it is.
func preflightHeadReason(pullRequest forge.PullRequest, cfg RebasePreflightConfig, headRepo string) string {
	switch {
	case pullRequest.HeadRef == "" || pullRequest.HeadRepo == "":
		return fmt.Sprintf("pull request #%d of %q carries no head repository or ref, so the pre-flight refuses to replay another head", cfg.Ref, cfg.Repo)
	case pullRequest.HeadRef != cfg.Branch:
		return fmt.Sprintf("pull request #%d of %q has head ref %q, not the run's branch %q, so the pre-flight refuses to replay another head", cfg.Ref, cfg.Repo, pullRequest.HeadRef, cfg.Branch)
	case pullRequest.HeadRepo != headRepo:
		return fmt.Sprintf("pull request #%d of %q has head repository %q, not the run's %q, so the pre-flight refuses to replay another head", cfg.Ref, cfg.Repo, pullRequest.HeadRepo, headRepo)
	case strings.TrimSpace(pullRequest.HeadSHA) == "":
		return fmt.Sprintf("pull request #%d of %q names no head commit, so the pre-flight has nothing to lease the replay to", cfg.Ref, cfg.Repo)
	}
	return ""
}

// preflightDriftReason names why the pull request no longer authorizes the
// replay at the publication boundary, or "" while it still does. A retarget
// or a close leaves the head OID the lease proves unchanged, so only this
// fresh read catches it.
func preflightDriftReason(pullRequest forge.PullRequest, cfg RebasePreflightConfig, baseRef, headRepo, leaseHead string) string {
	switch {
	case !strings.EqualFold(pullRequest.State, "open"):
		observed := pullRequest.State
		if pullRequest.Merged {
			observed = "merged"
		}
		return fmt.Sprintf("it is %s, not open", observed)
	case preflightBaseReason(pullRequest, cfg) != "":
		return "its base identity is incomplete or no longer the run's"
	case pullRequest.BaseRef != baseRef:
		return fmt.Sprintf("it now targets base %q, not the replayed base %q", pullRequest.BaseRef, baseRef)
	case leaseHead != "" && pullRequest.HeadSHA != leaseHead:
		return fmt.Sprintf("its head %q is no longer the leased head %q", pullRequest.HeadSHA, leaseHead)
	}
	return preflightHeadReason(pullRequest, cfg, headRepo)
}

// preflightReadFailure classifies a failed pull-request read. A missing pull
// request is a human's problem, an unreadable forge is a bounded retry, and
// anything else is a failure of the pre-flight itself.
func preflightReadFailure(cfg RebasePreflightConfig, err error) RebasePreflightResult {
	var callErr *BrokerCallError
	if errors.As(err, &callErr) && callErr.StatusCode == http.StatusNotFound {
		return RebasePreflightResult{Outcome: PreflightNeedsHuman,
			Reason: fmt.Sprintf("pull request #%d of %q does not exist, so the pinned pull request is unverified; the run neither opens a replacement nor adopts another pull request", cfg.Ref, cfg.Repo)}
	}
	if errors.Is(err, forge.ErrUnsupported) {
		return RebasePreflightResult{Outcome: PreflightBlockedExternal,
			Reason: fmt.Sprintf("pull request #%d of %q could not be read to check its merge state before the fix: the forge read-pull-request capability is unavailable; the run refuses to replay on a world it cannot observe", cfg.Ref, cfg.Repo)}
	}
	if forge.IsTransientAvailability(err) || isBrokerRetryable(err) {
		return RebasePreflightResult{Outcome: PreflightBlockedExternal,
			Reason: fmt.Sprintf("pull request #%d of %q could not be read to check its merge state before the fix: %s; the forge was temporarily unavailable, so the run is parked for bounded retry by the operator", cfg.Ref, cfg.Repo, brokerReason(err))}
	}
	return RebasePreflightResult{Outcome: PreflightFailed,
		Reason: fmt.Sprintf("pull request #%d of %q could not be read to check its merge state before the fix: %s", cfg.Ref, cfg.Repo, brokerReason(err))}
}

// brokerReason renders a failure for a human-readable reason. A broker
// failure is named by its own fixed category; any other failure is named by
// its own message, as the executor's own pre-flight names it.
func brokerReason(err error) string {
	if err == nil {
		return ""
	}
	var callErr *BrokerCallError
	if errors.As(err, &callErr) {
		return callErr.Category
	}
	return err.Error()
}

// safeRefComponent reports whether a forge-supplied ref name is usable as a
// ref path component. A name that is empty, absolute, or carries a traversal
// component is refused before it reaches a git argument.
func safeRefComponent(ref string) bool {
	if ref == "" || strings.HasPrefix(ref, "/") || strings.HasSuffix(ref, "/") || strings.Contains(ref, "..") {
		return false
	}
	for _, r := range ref {
		if r <= ' ' || r == 0x7f || r == '~' || r == '^' || r == ':' || r == '?' || r == '*' || r == '[' || r == '\\' {
			return false
		}
	}
	return true
}

// shortOID abbreviates an object ID for a human-readable reason.
func shortOID(oid string) string {
	if len(oid) > 12 {
		return oid[:12]
	}
	return oid
}
