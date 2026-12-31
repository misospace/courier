package rebase

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/misospace/courier/internal/git"
)

// The local replay is the same trusted engine without a remote: the workspace
// already holds the leased head and the pinned base revision, and the
// publication is a callback instead of a git push. Everything that decides
// what may land — the closed mechanical rules, the single bounded
// model-assisted turn, the replay verification, and the bounded repository
// checks — is the engine's own, unchanged; only the transport of the
// publication differs. The lease is still explicit: the caller states the head
// the replay is made under, and the publication callback is handed that head
// and the rebased head to publish under it.

// LocalPublishOutcome is the verdict one local publication callback returns.
type LocalPublishOutcome string

const (
	// LocalPublishPublished: the callback published the rebased head under
	// the lease it was given.
	LocalPublishPublished LocalPublishOutcome = "published"
	// LocalPublishLeaseMoved: the head the publication was leased to no
	// longer sits where the replay read it; nothing was published.
	LocalPublishLeaseMoved LocalPublishOutcome = "remote-head-moved"
	// LocalPublishNotAuthorized: the live pull request the rewrite rides no
	// longer authorizes it; nothing was published.
	LocalPublishNotAuthorized LocalPublishOutcome = "not-authorized"
	// LocalPublishFailed: the publication itself failed.
	LocalPublishFailed LocalPublishOutcome = "failed"
)

// maxLocalReasonBytes bounds a reason the publication callback supplied, so a
// callback's own text can never grow the run's termination diagnostic without
// limit.
const maxLocalReasonBytes = 512

// LocalOptions describes one local rebase attempt. Repo, Base, and Branch
// name the pull request for human-facing reason text; the workspace's own
// branch is WorkspaceBranch, which defaults to Branch. ExpectedHead is the
// head the replay is leased to: the workspace must sit at it, and the
// publication is made under it. BaseRevision is the pinned base the replay
// runs onto — the local variant has no remote to read a live base from.
type LocalOptions struct {
	// Repo is the base repository identity ("owner/name"); reason text only.
	Repo string
	// Base is the pull request's live base ref; reason text and the base
	// the containment checks read.
	Base string
	// Branch is the pull request's head branch; reason text only.
	Branch string
	// Workspace is the prepared checkout directory.
	Workspace string
	// WorkspaceBranch is the branch the workspace holds; empty means Branch.
	WorkspaceBranch string
	// BaseRevision is the pinned base revision the replay runs onto.
	BaseRevision string
	// ExpectedHead is the head the replay is leased to. The workspace must
	// sit at it, and the publication is made under it.
	ExpectedHead string
	// Goal is the run's goal text, carried into a model-assisted resolution
	// request as context; reason text only.
	Goal string
	// ModelResolver, when non-nil, is consulted at most once per rebase
	// episode for the files the mechanical rules rejected. nil means the
	// closed-rules engine alone.
	ModelResolver ModelResolver
	// AssistMaxFileBytes bounds one conflicted file's content included in
	// the model-assisted prompt; zero uses DefaultAssistMaxFileBytes.
	AssistMaxFileBytes int
	// AssistMaxDiffBytes bounds one side's diff included in the
	// model-assisted prompt; zero uses DefaultAssistMaxDiffBytes.
	AssistMaxDiffBytes int
	// LockfileTimeout bounds the allowlisted lockfile regeneration inside a
	// model-assisted episode; zero uses DefaultLockfileTimeout.
	LockfileTimeout time.Duration
	// CheckTimeout bounds each bounded repository check invocation; zero
	// uses DefaultCheckTimeout.
	CheckTimeout time.Duration
	// RequireCheckTool demands that the bounded Go build check can actually
	// run. A repository with a go.mod and no Go toolchain in the control
	// image fails the attempt instead of passing unchecked.
	RequireCheckTool bool
	// Authorize is consulted once immediately before the publication. A
	// non-empty return declines it with that reason and publishes nothing.
	Authorize func(ctx context.Context) (decline string)
	// Publish publishes the rebased head under the lease head it is given.
	// It returns the verdict, a bounded reason for a refusal, and an error
	// for a failed publication.
	Publish func(ctx context.Context, leaseHead, proposedHead string) (LocalPublishOutcome, string, error)
}

// ExecuteLocal runs one rebase attempt against a workspace that owns no
// remote. It is deterministic, bounded, and side-effect-free until the
// publication callback runs. An error return means the attempt could not be
// classified at all (configuration or infrastructure); a classified ending —
// including failure — comes back as a Result.
//
// The model-assisted report rides the Result whenever a configured resolver
// ran at least one turn, whatever the ending.
func ExecuteLocal(ctx context.Context, opts LocalOptions) (Result, error) {
	var assist *AssistReport
	if opts.ModelResolver != nil {
		assist = &AssistReport{}
	}
	result, err := executeLocalAttempt(ctx, opts, assist)
	if err == nil && assist != nil && assist.Attempted {
		result.Assist = assist
	}
	return result, err
}

// executeLocalAttempt is ExecuteLocal's body; the wrapper exists so every
// ending of one attempt can carry the same assist report.
func executeLocalAttempt(ctx context.Context, opts LocalOptions, assist *AssistReport) (Result, error) {
	if err := validateLocalOptions(opts); err != nil {
		return Result{}, err
	}
	workspaceBranch := strings.TrimSpace(opts.WorkspaceBranch)
	if workspaceBranch == "" {
		workspaceBranch = strings.TrimSpace(opts.Branch)
	}
	w := &git.Workspace{
		Directory:    opts.Workspace,
		Base:         opts.Base,
		BaseRevision: opts.BaseRevision,
		Branch:       workspaceBranch,
		SkipBaseSync: true,
	}
	// The engine's own options carry the workspace's branch: the replay
	// verification compares it against the branch the workspace holds, and
	// the mechanical resolution reads the base through the pinned revision.
	internal := Options{
		Repo:               opts.Repo,
		Base:               opts.Base,
		Branch:             workspaceBranch,
		ExpectedHead:       opts.ExpectedHead,
		Workspace:          opts.Workspace,
		Goal:               opts.Goal,
		ModelResolver:      opts.ModelResolver,
		AssistMaxFileBytes: opts.AssistMaxFileBytes,
		AssistMaxDiffBytes: opts.AssistMaxDiffBytes,
		LockfileTimeout:    opts.LockfileTimeout,
		CheckTimeout:       opts.CheckTimeout,
	}
	result := Result{LeaseHead: opts.ExpectedHead}

	origHead, err := w.Head(ctx)
	if err != nil {
		return localInfra(ctx, w, opts, "record the pre-rebase head", err)
	}
	// The workspace must be the branch the lease names: a checkout that
	// diverges from the head this attempt leased would replay stale commits
	// and publish them over the newer ones.
	if origHead != opts.ExpectedHead {
		return Result{Outcome: OutcomeRemoteHeadMoved, LeaseHead: opts.ExpectedHead,
			Reason: fmt.Sprintf("the workspace head %s is not the leased head %s; refusing to replay a stale checkout", short(origHead), short(opts.ExpectedHead)),
		}, nil
	}
	// The replayed commits' changed paths, taken from the fork point so
	// base-only changes made after the fork never read as PR changes; used to
	// attribute bounded-check failures, never to widen the mechanical rules.
	forkPoint, err := w.MergeBase(ctx, w.BaseRevisionRef(), origHead)
	if err != nil {
		return localInfra(ctx, w, opts, "find the PR's fork point against the base", err)
	}
	touched, err := w.DiffPaths(ctx, forkPoint, origHead)
	if err != nil {
		return localInfra(ctx, w, opts, "list the PR's changed paths", err)
	}
	// Already current: the branch contains the base tip. Nothing to do, and
	// explicitly nothing to publish. The containment check reads the base
	// through the workspace's base remote ref, so a workspace that owns no
	// remote carries the pinned base revision under that name.
	current, err := w.ContainsBase(ctx)
	if err != nil {
		return localInfra(ctx, w, opts, "compare the branch with the base tip", err)
	}
	if current {
		result.Outcome = OutcomeUpToDate
		result.Reason = fmt.Sprintf("PR branch %q already contains base %q; nothing to rebase or push", opts.Branch, opts.Base)
		return result, nil
	}

	if err := w.Rebase(ctx, w.BaseRevisionRef()); err != nil {
		var conflictErr *git.RebaseConflictError
		if !errors.As(err, &conflictErr) {
			if abortErr := w.RebaseAbort(ctx); abortErr != nil {
				return localInfra(ctx, w, opts, "abort the failed rebase", abortErr)
			}
			return localInfra(ctx, w, opts, "rebase onto "+opts.Base, err)
		}
		// The replay stopped: classify every hunk mechanically, hand the
		// rejected set to the configured resolver, or stop for a human.
		// Either way nothing is published until the publication callback.
		if resolveErr := resolveConflicts(ctx, w, internal, origHead, conflictErr.Paths, assist); resolveErr != nil {
			var semantic *semanticError
			if errors.As(resolveErr, &semantic) {
				if abortErr := w.RebaseAbort(ctx); abortErr != nil {
					return localInfra(ctx, w, opts, "abort the stopped rebase", abortErr)
				}
				return Result{Outcome: OutcomeSemanticConflict,
					Reason:    semantic.reason,
					Conflict:  &ConflictReport{Base: opts.Base, Files: semantic.files, Reason: semantic.reason, OversizedInput: semantic.oversized},
					LeaseHead: opts.ExpectedHead,
				}, nil
			}
			var unavailable *resolverUnavailableError
			if errors.As(resolveErr, &unavailable) {
				if abortErr := w.RebaseAbort(ctx); abortErr != nil {
					return localInfra(ctx, w, opts, "abort the failed resolution", abortErr)
				}
				return Result{Outcome: OutcomeFailed, Reason: unavailable.Error(), LeaseHead: opts.ExpectedHead}, nil
			}
			if abortErr := w.RebaseAbort(ctx); abortErr != nil {
				return localInfra(ctx, w, opts, "abort the failed resolution", abortErr)
			}
			return localInfra(ctx, w, opts, "resolve the rebase conflicts", resolveErr)
		}
	}

	if err := verifyRebasedHistory(ctx, w, internal, origHead); err != nil {
		return localInfra(ctx, w, opts, "verify the rebased branch", err)
	}
	// A bounded check that cannot run is not a passing check: the attempt
	// fails closed rather than publishing a replay nothing verified.
	if opts.RequireCheckTool {
		if reason, unavailable := checkToolUnavailable(w.Directory); unavailable {
			return Result{Outcome: OutcomeFailed, Reason: reason, LeaseHead: opts.ExpectedHead}, nil
		}
	}
	// Bounded repository checks before publication. A failure attributed to a
	// replayed path is a semantic verdict on the replay: stop for a human,
	// publish nothing. A check that produced no verdict at all fails the
	// attempt as check infrastructure; no human decision belongs to it.
	if reason, verdict := checkRebasedTree(ctx, w, internal, touched); verdict != checkVerdictPass {
		if verdict == checkVerdictSemantic {
			return Result{Outcome: OutcomeSemanticConflict,
				Reason:    reason,
				Conflict:  &ConflictReport{Base: opts.Base, Files: []string{}, Reason: reason},
				LeaseHead: opts.ExpectedHead,
			}, nil
		}
		return Result{Outcome: OutcomeFailed, Reason: reason, LeaseHead: opts.ExpectedHead}, nil
	}

	newHead, err := w.Head(ctx)
	if err != nil {
		return localInfra(ctx, w, opts, "read the rebased head", err)
	}
	// Last look at the world the head OID cannot prove: the live pull
	// request this rewrite rides. Declining here publishes nothing and
	// keeps the lease intact.
	if opts.Authorize != nil {
		if decline := opts.Authorize(ctx); decline != "" {
			result.Outcome = OutcomeNotAuthorized
			result.Reason = decline
			return result, nil
		}
	}
	outcome, reason, err := opts.Publish(ctx, opts.ExpectedHead, newHead)
	if err != nil {
		result.Outcome = OutcomeFailed
		result.Reason = boundText("the publication failed: "+err.Error(), maxLocalReasonBytes)
		return result, nil
	}
	switch outcome {
	case LocalPublishPublished:
		result.Outcome = OutcomePublished
		result.Head = newHead
		result.Reason = fmt.Sprintf("rebased PR branch %q onto %q and published %s through the leased push", opts.Branch, opts.Base, short(newHead))
	case LocalPublishLeaseMoved:
		result.Outcome = OutcomeRemoteHeadMoved
		result.Reason = boundedReason(reason, "the leased publication was refused because the remote head moved during the attempt; nothing was published")
	case LocalPublishNotAuthorized:
		result.Outcome = OutcomeNotAuthorized
		result.Reason = boundedReason(reason, "the publication was refused because the live pull request no longer authorizes the replay; nothing was published")
	default:
		result.Outcome = OutcomeFailed
		result.Reason = boundedReason(reason, "the publication failed; nothing was published")
	}
	return result, nil
}

func validateLocalOptions(opts LocalOptions) error {
	var missing []string
	if strings.TrimSpace(opts.Workspace) == "" {
		missing = append(missing, "workspace directory")
	}
	if strings.TrimSpace(opts.Base) == "" {
		missing = append(missing, "base ref")
	}
	if strings.TrimSpace(opts.Branch) == "" {
		missing = append(missing, "PR head branch")
	}
	if strings.TrimSpace(opts.WorkspaceBranch) == "" && strings.TrimSpace(opts.Branch) == "" {
		missing = append(missing, "workspace branch")
	}
	if strings.TrimSpace(opts.BaseRevision) == "" {
		missing = append(missing, "base revision")
	}
	if strings.TrimSpace(opts.ExpectedHead) == "" {
		missing = append(missing, "expected remote head")
	}
	if opts.Publish == nil {
		missing = append(missing, "publication callback")
	}
	if len(missing) > 0 {
		return fmt.Errorf("rebase: missing %s", strings.Join(missing, ", "))
	}
	return nil
}

// localInfra converts an unexpected git failure into a failed outcome with a
// bounded reason, keeping the lease head the attempt read.
func localInfra(ctx context.Context, w *git.Workspace, opts LocalOptions, doing string, err error) (Result, error) {
	result, infraErr := classifyInfra(ctx, w, doing, err)
	result.LeaseHead = opts.ExpectedHead
	return result, infraErr
}

// boundedReason returns the callback's reason when it carries one, and the
// fixed fallback otherwise. The reason is bounded either way.
func boundedReason(reason, fallback string) string {
	trimmed := strings.TrimSpace(reason)
	if trimmed == "" {
		return fallback
	}
	return boundText(trimmed, maxLocalReasonBytes)
}

// checkToolUnavailable reports whether the bounded Go build check cannot run
// in this image: the repository is a Go module and the toolchain is absent.
// A check that cannot run is not a passing check, so the attempt fails closed
// instead of publishing a replay nothing verified.
func checkToolUnavailable(directory string) (reason string, unavailable bool) {
	if _, err := os.Stat(filepath.Join(directory, "go.mod")); err != nil {
		return "", false
	}
	if _, err := exec.LookPath("go"); err == nil {
		return "", false
	}
	return "bounded Go build check cannot run: Go toolchain is unavailable in the control image", true
}
