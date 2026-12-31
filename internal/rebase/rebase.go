// Package rebase implements the trusted, bounded mechanical rebase execution
// path (#715). It exists so a rebase CoderRun never rides the ordinary PR-fix
// path: there is no model session, no merge-based workspace preparation, and
// no open-ended goal. A rebase is prepared by adopting the existing PR branch
// verbatim, replayed onto the pull request's live base by deterministic code,
// and published to the existing PR branch only through a force-with-lease tied
// to the remote head this attempt observed.
//
// Hard walls (misospace/courier#715, misospace/dispatch#1327):
//
//   - Only mechanical conflict resolution may land. Every conflicted hunk is
//     classified by closed rules; a hunk outside the rules stops the attempt
//     for a human with the conflict summary — it is never "resolved" by
//     picking a side.
//   - The push is an explicit compare-and-set: a concurrent writer that moved
//     the PR branch between the attempt's read and its push fails the attempt
//     instead of being overwritten.
//   - One attempt per conflicting episode: the engine runs once per execution
//     and never retries itself. Reissue policy belongs to the source.
//   - Publication goes only to the existing PR branch. The engine never
//     creates a ref, never merges, and never edits code semantics.
//   - A non-fast-forward rewrite rides the live pull request, whose target and
//     open state the head OID cannot prove: a retarget or close leaves the head
//     OID unchanged. A caller that carries a pull request therefore injects an
//     Authorize seam that re-confirms the request is still open and still names
//     this head and base immediately before the leased push, and the engine
//     publishes nothing when it declines. The re-check narrows the window
//     between reading the forge and pushing git but cannot close it — no atomic
//     GitHub-API-plus-git transaction exists — so the lease still carries the
//     residual race and the head lease is never relaxed to compensate.
package rebase

import (
	"bufio"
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

// Outcome is the terminal classification of one rebase attempt. It maps onto
// the executor's termination contract and from there onto the source report;
// it is never a claim of success the world has not verified.
type Outcome string

const (
	// OutcomePublished: the rebased head passed the bounded checks and was
	// pushed to the existing PR branch under the lease. It is still only a
	// handoff to the operator's own verification (CI, mergeable state).
	OutcomePublished Outcome = "published"
	// OutcomeUpToDate: the branch already contains the base tip, so there was
	// nothing to rebase and nothing to push.
	OutcomeUpToDate Outcome = "up-to-date"
	// OutcomeSemanticConflict: a conflicted hunk outside the mechanical rules
	// stopped the attempt. A human must decide; the remote branch is
	// untouched.
	OutcomeSemanticConflict Outcome = "semantic-conflict"
	// OutcomeRemoteHeadMoved: the PR branch was not at the expected head, or
	// moved before this attempt's leased push could land. The attempt ends
	// without publishing; the source's own attempt policy governs any reissue.
	OutcomeRemoteHeadMoved Outcome = "remote-head-moved"
	// OutcomeNotAuthorized: the replay was mechanically sound and the remote
	// head still sat at the lease head, but the injected Authorize seam (see
	// Options.Authorize) declined the publication — the live pull request the
	// rewrite rides is no longer open or no longer names this head and base.
	// Nothing was pushed and the head lease is preserved.
	OutcomeNotAuthorized Outcome = "not-authorized"
	// OutcomeFailed: the attempt failed for a reason that is neither a
	// semantic conflict nor writer contention (git or check infrastructure).
	OutcomeFailed Outcome = "failed"
)

// DefaultCheckTimeout bounds one bounded repository check invocation. A check
// that exceeds it fails the check, never the lease.
const DefaultCheckTimeout = 10 * time.Minute

// maxRebaseRounds bounds how many conflict rounds (one per replayed commit
// needing resolution) one attempt may resolve, so a pathological branch can
// never turn mechanical resolution into an unbounded loop.
const maxRebaseRounds = 256

// maxConflictFileBytes bounds the size of a conflicted file the parser will
// classify. Anything larger is declined as non-mechanical: a mechanical
// resolution must be verifiable by reading the whole conflict.
const maxConflictFileBytes = 4 << 20

// Options describe one rebase attempt. Repo, Base, and Branch are the PR
// identity admission resolved; ExpectedHead is the remote head OID observed
// then, and is the lease the publication pushes under.
type Options struct {
	// Repo is the base repository identity ("owner/name"); reason text only.
	Repo string
	// Base is the pull request's live base ref, resolved from the PR itself.
	Base string
	// Branch is the existing PR head branch. It is never created.
	Branch string
	// ExpectedHead is the remote head OID observed at admission. Publication
	// is leased to this exact OID.
	ExpectedHead string
	// Workspace is the prepared checkout directory (cloned with
	// git.PrepareOptions.SkipBaseSync).
	Workspace string
	// RemoteURL is the work-branch remote URL the workspace was cloned from,
	// used for the pre-publication remote identity reads.
	RemoteURL string
	// RemoteName is the work-branch remote; empty means origin.
	RemoteName string
	// BaseRemoteURL names the repository that owns Base when it is not the
	// work-branch remote (fork topology). Empty means Base lives on
	// RemoteName.
	BaseRemoteURL string
	// Goal is the run's goal text, carried into a model-assisted resolution
	// request as context for why the pull request exists; reason text only.
	Goal string
	// ModelResolver, when non-nil, is consulted at most once per rebase
	// episode for the files the mechanical rules rejected (the first round
	// that rejects; a later round that rejects again stops for a human with
	// its own conflicts). nil means the same closed-rules engine with one
	// deliberate refinement: a conflicted path that is not a regular file —
	// or not a name the filesystem accepts at all — stops the attempt for a
	// human instead of being read or written through. Every such episode
	// still ends parked for a human, and no model-assisted code can run on
	// that path.
	ModelResolver ModelResolver
	// AssistMaxFileBytes bounds one conflicted file's content included in
	// the model-assisted prompt; zero uses DefaultAssistMaxFileBytes. It is
	// operator configuration: a conflicted file over the bound is never sent
	// truncated, and the conflict is routed to a full-context worker instead.
	AssistMaxFileBytes int
	// AssistMaxDiffBytes bounds one side's diff included in the
	// model-assisted prompt; zero uses DefaultAssistMaxDiffBytes.
	AssistMaxDiffBytes int
	// LockfileTimeout bounds the allowlisted lockfile regeneration inside a
	// model-assisted episode; zero uses DefaultLockfileTimeout. It never
	// bounds a model-assisted turn — the run's own context governs that.
	LockfileTimeout time.Duration
	// CheckTimeout bounds each bounded repository check invocation; zero uses
	// DefaultCheckTimeout.
	CheckTimeout time.Duration
	// Authorize is consulted once immediately before the leased force-push,
	// after the remote head has been re-confirmed to still sit at the lease
	// head. It re-checks the external state a non-fast-forward rewrite depends
	// on but the head OID cannot prove — for a fix-pr pre-flight, that the
	// pinned pull request is still open and still names this head and base. A
	// non-empty return declines publication with that reason and pushes
	// nothing; the head lease is preserved. The re-check narrows but cannot
	// close the race between reading the forge and pushing git (no atomic
	// API+git transaction exists), so the residual window stays documented and
	// the lease stays intact. A nil Authorizer publishes whenever the head
	// lease holds, which is the standalone rebase lane's unchanged behavior.
	Authorize func(ctx context.Context) (decline string)
}

// AssistFileByteLimit returns the effective per-file prompt bound: the
// operator's configured value when it is positive, the built-in default
// otherwise. A non-positive configured value falls back to the default rather
// than widening or narrowing the bound silently.
func (o Options) AssistFileByteLimit() int {
	if o.AssistMaxFileBytes > 0 {
		return o.AssistMaxFileBytes
	}
	return DefaultAssistMaxFileBytes
}

// AssistDiffByteLimit returns the effective per-side diff prompt bound: the
// operator's configured value when it is positive, the built-in default
// otherwise.
func (o Options) AssistDiffByteLimit() int {
	if o.AssistMaxDiffBytes > 0 {
		return o.AssistMaxDiffBytes
	}
	return DefaultAssistMaxDiffBytes
}

// AssistOversizedFileLimit returns the effective bound that classifies a
// rejected conflicted file as oversized input: the stricter of the
// operator's prompt bound and the engine's fixed conflict-content bound.
// A resolution over maxConflictFileBytes is never written, and a conflicted
// file over that bound is never mechanically classified, so a file past the
// content bound cannot close on the assist path whatever the prompt bound
// says. Such a conflict is an input-size limitation the full-context worker
// owns.
func (o Options) AssistOversizedFileLimit() int {
	if limit := o.AssistFileByteLimit(); limit <= maxConflictFileBytes {
		return limit
	}
	return maxConflictFileBytes
}

// ConflictReport is the human decision evidence a semantic-conflict outcome
// carries: which files conflicted and why they are not mechanical.
type ConflictReport struct {
	// Base is the base ref the rebase stopped on.
	Base string `json:"base"`
	// Files are the conflicted paths that are not mechanically resolvable.
	Files []string `json:"files"`
	// Reason is a bounded, human-readable summary of why each file needs a
	// decision.
	Reason string `json:"reason"`
	// OversizedInput reports that the conflict was not a decision at all:
	// a conflicted file was over the effective assist bound, so it was never
	// sent truncated and the conflict needs a full-context worker instead
	// of a human ruling.
	OversizedInput bool `json:"oversizedInput,omitempty"`
}

// Result is the terminal record of one attempt.
type Result struct {
	Outcome Outcome
	// Reason is a bounded human-readable summary for the run's termination
	// diagnostic and the source report.
	Reason string
	// Head is the published remote head after OutcomePublished.
	Head string
	// Conflict is set for OutcomeSemanticConflict.
	Conflict *ConflictReport
	// LeaseHead is the remote head this attempt read at start and leased its
	// publication to.
	LeaseHead string
	// Assist records the model-assisted resolution turns when a resolver was
	// configured and at least one turn ran; nil otherwise, including every
	// nil-resolver attempt.
	Assist *AssistReport
	// ResolverUnavailable reports an OutcomeFailed ending caused by a
	// resolver transport/infrastructure failure.
	ResolverUnavailable bool
	// ResolverRetryable reports whether that resolver failure was typed
	// retryable by the resolver.
	ResolverRetryable bool
	// ResolverStarted reports that a delta was observed before that resolver
	// failure, so the turn had already begun producing output.
	ResolverStarted bool
}

// Execute runs one rebase attempt. It is deterministic, bounded, and
// side-effect-free on the remote until the final leased push. An error return
// means the attempt could not be classified at all (infrastructure); a
// classified ending — including failure — comes back as a Result.
//
// The model-assisted report rides the Result whenever a configured resolver
// ran at least one turn, whatever the ending: the attempt's evidence belongs
// to the attempt, not to its success.
func Execute(ctx context.Context, opts Options) (Result, error) {
	var assist *AssistReport
	if opts.ModelResolver != nil {
		assist = &AssistReport{}
	}
	result, err := executeAttempt(ctx, opts, assist)
	if err == nil && assist != nil && assist.Attempted {
		result.Assist = assist
	}
	return result, err
}

// executeAttempt is Execute's body; the wrapper exists so every ending of
// one attempt — published, semantic, contended, failed — can carry the same
// assist report without each return site repeating the attach.
func executeAttempt(ctx context.Context, opts Options, assist *AssistReport) (Result, error) {
	if err := validateOptions(opts); err != nil {
		return Result{}, err
	}
	w := &git.Workspace{
		Directory:     opts.Workspace,
		RemoteURL:     strings.TrimSpace(opts.RemoteURL),
		RemoteName:    remoteName(opts.RemoteName),
		BaseRemoteURL: opts.BaseRemoteURL,
		Base:          opts.Base,
		Branch:        opts.Branch,
	}
	result := Result{}

	// The lease head is re-read fresh at execution start: it is the value this
	// attempt will hold the push to, not a projection of admission state.
	head, exists, err := git.RemoteBranchHead(ctx, w.RemoteURL, opts.Branch)
	if err != nil {
		return classifyInfra(ctx, w, "read the PR branch's remote head", err)
	}
	if !exists {
		return Result{Outcome: OutcomeRemoteHeadMoved,
			Reason: fmt.Sprintf("PR branch %q no longer exists on the remote; refusing to recreate it", opts.Branch),
		}, nil
	}
	result.LeaseHead = head
	if opts.ExpectedHead != "" && head != opts.ExpectedHead {
		return Result{Outcome: OutcomeRemoteHeadMoved,
			Reason: fmt.Sprintf("PR branch %q is at %s, not the expected head %s observed at admission; a writer moved it, so this attempt declines without publishing", opts.Branch, short(head), short(opts.ExpectedHead)),
		}, nil
	}

	// Refresh the work remote so the lease head and the base tip are the live
	// ones. Prepare already fetched; this re-fetch bounds the window between
	// clone and decision but never between push and lease — the lease does.
	if err := w.Fetch(ctx); err != nil {
		return classifyInfra(ctx, w, "fetch the work remote", err)
	}
	if w.BaseRemoteURL != "" && w.BaseRemoteURL != w.RemoteURL {
		if err := w.EnsureBaseRemote(ctx); err != nil {
			return classifyInfra(ctx, w, "configure the base remote", err)
		}
		if err := w.FetchBase(ctx); err != nil {
			return classifyInfra(ctx, w, "fetch the base remote", err)
		}
	}

	origHead, err := w.Head(ctx)
	if err != nil {
		return classifyInfra(ctx, w, "record the pre-rebase head", err)
	}
	// The workspace must be the branch the lease names: a checkout that
	// diverges from the remote head this attempt leased would replay stale
	// commits and publish them over the newer ones. The executor prepares a
	// fresh workspace immediately before this call, so a mismatch is a
	// workspace preparation fault and never an input the engine papers over.
	if origHead != head {
		return Result{Outcome: OutcomeFailed,
			Reason: fmt.Sprintf("workspace head %s is not the leased PR branch head %s; refusing to replay a stale checkout", short(origHead), short(head)),
		}, nil
	}
	// PR-touched files: the diff the replayed commits own, taken from the
	// fork point so base-only changes made after the fork never read as PR
	// changes. Used to attribute bounded-check failures; never to widen the
	// mechanical rules.
	forkPoint, err := w.MergeBase(ctx, w.BaseRevisionRef(), origHead)
	if err != nil {
		return classifyInfra(ctx, w, "find the PR's fork point against the base", err)
	}
	touched, err := w.DiffPaths(ctx, forkPoint, origHead)
	if err != nil {
		return classifyInfra(ctx, w, "list the PR's changed paths", err)
	}

	// Already current: the branch contains the base tip. Nothing to do, and
	// explicitly nothing to push.
	current, err := w.ContainsBase(ctx)
	if err != nil {
		return classifyInfra(ctx, w, "compare the branch with the base tip", err)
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
				return classifyInfra(ctx, w, "abort the failed rebase", abortErr)
			}
			return classifyInfra(ctx, w, "rebase onto "+opts.Base, err)
		}
		// The replay stopped: classify every hunk mechanically, hand the
		// rejected set to the configured resolver, or stop for a human.
		// Either way the remote is untouched until publication.
		if resolveErr := resolveConflicts(ctx, w, opts, origHead, conflictErr.Paths, assist); resolveErr != nil {
			var semantic *semanticError
			if errors.As(resolveErr, &semantic) {
				// Abort restores the branch exactly; the episode stays at one
				// attempt, and the conflict summary names the decision.
				if abortErr := w.RebaseAbort(ctx); abortErr != nil {
					return classifyInfra(ctx, w, "abort the stopped rebase", abortErr)
				}
				return Result{Outcome: OutcomeSemanticConflict,
					Reason:    semantic.reason,
					Conflict:  &ConflictReport{Base: opts.Base, Files: semantic.files, Reason: semantic.reason, OversizedInput: semantic.oversized},
					LeaseHead: result.LeaseHead,
				}, nil
			}
			var unavailable *resolverUnavailableError
			if errors.As(resolveErr, &unavailable) {
				// A resolver that cannot be reached is infrastructure, not a
				// semantic verdict: the attempt fails, the rebase is aborted,
				// and the ending stays distinct from NeedsHuman so the
				// source's failure policy — not a human queue — governs it.
				if abortErr := w.RebaseAbort(ctx); abortErr != nil {
					return classifyInfra(ctx, w, "abort the failed resolution", abortErr)
				}
				return Result{Outcome: OutcomeFailed, Reason: unavailable.Error(), LeaseHead: result.LeaseHead, ResolverUnavailable: true, ResolverRetryable: unavailable.retryable, ResolverStarted: unavailable.started}, nil
			}
			var tidyInfra *lockfileTidyInfraError
			if errors.As(resolveErr, &tidyInfra) {
				// An environmental tidy failure is infrastructure, not a
				// verdict on the resolved content; the source's attempt policy
				// governs any reissue.
				if abortErr := w.RebaseAbort(ctx); abortErr != nil {
					return classifyInfra(ctx, w, "abort the failed resolution", abortErr)
				}
				return Result{Outcome: OutcomeFailed, Reason: tidyInfra.Error()}, nil
			}
			if abortErr := w.RebaseAbort(ctx); abortErr != nil {
				return classifyInfra(ctx, w, "abort the failed resolution", abortErr)
			}
			return classifyInfra(ctx, w, "resolve the rebase conflicts", resolveErr)
		}
	}

	if err := verifyRebasedHistory(ctx, w, opts, origHead); err != nil {
		return classifyInfra(ctx, w, "verify the rebased branch", err)
	}

	// Bounded repository checks before publication. A failure attributed to a
	// PR-touched path is a semantic verdict on the replay: stop for a human,
	// publish nothing. A check that produced no verdict at all is check
	// infrastructure: the attempt fails, and no human decision or PR note
	// belongs to an environment condition. A failure attributed only elsewhere
	// predates the rebase and does not block mechanical publication.
	if reason, verdict := checkRebasedTree(ctx, w, opts, touched); verdict != checkVerdictPass {
		if verdict == checkVerdictSemantic {
			return Result{Outcome: OutcomeSemanticConflict,
				Reason:    reason,
				Conflict:  &ConflictReport{Base: opts.Base, Files: []string{}, Reason: reason},
				LeaseHead: result.LeaseHead,
			}, nil
		}
		return Result{Outcome: OutcomeFailed, Reason: reason}, nil
	}

	newHead, err := w.Head(ctx)
	if err != nil {
		return classifyInfra(ctx, w, "read the rebased head", err)
	}
	// Publish only to the branch that still exists at the leased OID. The
	// existence check doubles as a creation guard: a vanished PR branch is
	// never silently recreated.
	live, exists, err := git.RemoteBranchHead(ctx, w.RemoteURL, opts.Branch)
	if err != nil {
		return classifyInfra(ctx, w, "verify the PR branch before publication", err)
	}
	if !exists || live != result.LeaseHead {
		return Result{Outcome: OutcomeRemoteHeadMoved,
			Reason: fmt.Sprintf("PR branch %q moved to %s after this attempt read it at %s; the leased publication declines rather than discarding the writer", opts.Branch, short(live), short(result.LeaseHead)),
		}, nil
	}
	// Last look at the world the head OID cannot prove: the live pull request
	// this rewrite rides. A retarget or close does not move the leased head, so
	// only a fresh read tells us the target still authorizes a non-fast-forward
	// publication. Declining here pushes nothing and keeps the lease intact; the
	// residual race against the push below is documented, never papered over by
	// loosening the lease.
	if opts.Authorize != nil {
		if decline := opts.Authorize(ctx); decline != "" {
			result.Outcome = OutcomeNotAuthorized
			result.Reason = decline
			return result, nil
		}
	}
	if err := w.PushForceWithLease(ctx, result.LeaseHead); err != nil {
		// A lease refusal is writer contention, not an infrastructure fault.
		if isLeaseRefusal(err) {
			return Result{Outcome: OutcomeRemoteHeadMoved,
				Reason: fmt.Sprintf("the leased push of PR branch %q was refused because the remote head moved during the attempt; nothing was published", opts.Branch),
			}, nil
		}
		return classifyInfra(ctx, w, "publish the rebased head", err)
	}
	result.Outcome = OutcomePublished
	result.Head = newHead
	result.Reason = fmt.Sprintf("rebased PR branch %q onto %q and published %s through the leased push", opts.Branch, opts.Base, short(newHead))
	return result, nil
}

func validateOptions(opts Options) error {
	var missing []string
	if strings.TrimSpace(opts.Base) == "" {
		missing = append(missing, "base ref")
	}
	if strings.TrimSpace(opts.Branch) == "" {
		missing = append(missing, "PR head branch")
	}
	if strings.TrimSpace(opts.Workspace) == "" {
		missing = append(missing, "workspace directory")
	}
	if strings.TrimSpace(opts.RemoteURL) == "" {
		missing = append(missing, "remote URL")
	}
	if strings.TrimSpace(opts.ExpectedHead) == "" {
		missing = append(missing, "expected remote head")
	}
	if len(missing) > 0 {
		return fmt.Errorf("rebase: missing %s", strings.Join(missing, ", "))
	}
	return nil
}

func remoteName(name string) string {
	if strings.TrimSpace(name) == "" {
		return "origin"
	}
	return strings.TrimSpace(name)
}

func short(oid string) string {
	if len(oid) > 12 {
		return oid[:12]
	}
	return oid
}

// classifyInfra converts an unexpected git failure into a failed outcome with
// a bounded reason. The workspace is never pushed from here.
func classifyInfra(ctx context.Context, w *git.Workspace, doing string, err error) (Result, error) {
	// A failed attempt must not leave the workspace mid-rebase; the branch may
	// be adopted again by a relaunch.
	if inProgress, inErr := w.RebaseInProgress(ctx); inErr == nil && inProgress {
		_ = w.RebaseAbort(ctx)
	}
	return Result{Outcome: OutcomeFailed, Reason: fmt.Sprintf("could not %s: %v", doing, err)}, nil
}

// isLeaseRefusal reports whether a push failure is git's stale-info lease
// refusal rather than a transport or authentication fault.
func isLeaseRefusal(err error) bool {
	var commandErr *git.CommandError
	if !errors.As(err, &commandErr) {
		return false
	}
	msg := strings.ToLower(commandErr.Stderr)
	return strings.Contains(msg, "stale info") ||
		strings.Contains(msg, "cannot lock ref") ||
		strings.Contains(msg, "fetch first") ||
		strings.Contains(msg, "behind its remote counterpart")
}

// verifyRebasedHistory enforces the invariants a mechanical rebase must hold
// before any check or publication: the rebase fully completed, the tree is
// clean, the branch identity is unchanged, the base tip is contained, and no
// replayed change was lost. The replay drops commits whose change git reads as
// previously applied, so a commit-count fall is accepted only on a content
// verdict, never a commit one: merging the pre-rebase head back onto the
// rebased branch must be clean and change nothing, which proves the branch
// already carries every change the PR makes — whichever commits the replay
// chose to keep, keep whole, or shrink. A flattened merge that lost only what
// upstream already carries publishes; one that lost a merge-only edit does
// not, because the merge-back brings the lost content and moves the tree.
func verifyRebasedHistory(ctx context.Context, w *git.Workspace, opts Options, origHead string) error {
	inProgress, err := w.RebaseInProgress(ctx)
	if err != nil {
		return err
	}
	if inProgress {
		return errors.New("the rebase did not complete")
	}
	dirty, err := w.StatusPorcelain(ctx)
	if err != nil {
		return err
	}
	if len(dirty) > 0 {
		return fmt.Errorf("the rebased tree is not clean (%d path(s) pending)", len(dirty))
	}
	branch, err := w.CurrentBranch(ctx)
	if err != nil {
		return err
	}
	if branch != opts.Branch {
		return fmt.Errorf("the workspace is on %q, not the PR branch %q", branch, opts.Branch)
	}
	contained, err := w.ContainsBase(ctx)
	if err != nil {
		return err
	}
	if !contained {
		return fmt.Errorf("the rebased branch does not contain base %q", opts.Base)
	}
	before, err := w.CommitCount(ctx, w.BaseRevisionRef(), origHead)
	if err != nil {
		return err
	}
	after, err := w.CommitCount(ctx, w.BaseRevisionRef(), "HEAD")
	if err != nil {
		return err
	}
	if before == after {
		return nil
	}
	if after > before {
		return fmt.Errorf("the rebase changed the PR's commit count from %d to %d: the replay invented commits", before, after)
	}
	// A count fell means the replay dropped a change git read as previously
	// applied — and upstream history can carry a change the tip has since
	// reverted, so the drop is proven safe only when the pre-rebase head
	// merges back into the rebased branch without changing it. A replay that
	// also resolved conflicts mechanically deviates from the merge-back on
	// purpose and refuses here: a sound drop and a resolution together are
	// rare enough that the conservative stop beats proving them apart.
	carried, err := w.CarriesBranchChanges(ctx, w.BaseRevisionRef(), origHead, "HEAD")
	if err != nil {
		return fmt.Errorf("verify the rebased branch still carries the PR's changes: %w", err)
	}
	if !carried {
		return fmt.Errorf("the rebase changed the PR's commit count from %d to %d, and the rebased branch does not provably carry every change of %s: publishing would risk losing it",
			before, after, short(origHead))
	}
	return nil
}

// checkVerdict classifies one bounded-check outcome on a replay. Only a
// verdict about the replay's own code may stop an attempt for a human; an
// environment that produced no verdict fails the attempt instead.
type checkVerdict int

const (
	// checkVerdictPass: the check passed, or a completed failure names only
	// paths the PR never touched and predates the rebase.
	checkVerdictPass checkVerdict = iota
	// checkVerdictIncomplete: the check produced no verdict — an environment
	// refusal, an overflowed capture, or a deadline.
	checkVerdictIncomplete
	// checkVerdictSemantic: the replay failed the check on a PR-touched path.
	checkVerdictSemantic
)

// checkRebasedTree runs the bounded repository checks and classifies the
// outcome: reason is the bounded evidence, and the verdict says whether the
// attempt may publish, fails as check infrastructure, or stops for a human on
// a verdict about the replay's own code. The only check this release defines
// is a bounded Go build, and only when the repository is a Go module;
// repositories without a recognized toolchain pass with no check, which is
// documented behavior.
func checkRebasedTree(ctx context.Context, w *git.Workspace, opts Options, touched []string) (reason string, verdict checkVerdict) {
	if _, err := os.Stat(filepath.Join(w.Directory, "go.mod")); err != nil {
		return "", checkVerdictPass
	}
	timeout := opts.CheckTimeout
	if timeout <= 0 {
		timeout = DefaultCheckTimeout
	}
	checkCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(checkCtx, "go", "build", "./...")
	cmd.Dir = w.Directory
	cmd.Env = append(os.Environ(), "GOFLAGS=-mod=readonly", "GOWORK=off")
	var stdout, stderr cappedBuffer
	stdout.limit = maxBuildOutputBytes
	stderr.limit = maxToolStderrBytes
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err == nil {
		return "", checkVerdictPass
	}
	// A failed build whose output overflowed a capture bound cannot be
	// attributed: the discarded tail may carry the PR-touched-path error
	// that would have stopped publication. Incomplete evidence stops the
	// attempt rather than publishing on a partial verdict.
	if stdout.overflow || stderr.overflow {
		return fmt.Sprintf("the bounded Go build failed and its output overflowed the %d MiB stdout / %d MiB stderr capture bound; the discarded tail may carry a PR-touched-path error, so the attempt stops rather than publish on incomplete evidence",
			maxBuildOutputBytes>>20, maxToolStderrBytes>>20), checkVerdictIncomplete
	}
	// A build cut short by its deadline never produced a complete verdict;
	// the same incomplete evidence stops the attempt.
	if checkCtx.Err() != nil {
		return fmt.Sprintf("the bounded Go build check did not complete within its %s deadline; an incomplete verdict stops the attempt rather than publish",
			timeout), checkVerdictIncomplete
	}
	output := stdout.String() + stderr.String()
	// A dependency-resolution failure is an environment verdict, not a
	// semantic one: the go command reports it at the importing file, so the
	// named path proves nothing about the replay. Stop on incomplete evidence
	// with the resolution diagnostic, never as a PR-touched-path failure.
	if diagnostic := dependencyResolutionDiagnostic(output); diagnostic != "" {
		return fmt.Sprintf("the bounded Go build could not complete: the check environment could not resolve a module dependency (%s), so no verdict on the replay exists; the attempt stops rather than publish on incomplete evidence",
			boundText(diagnostic, 200)), checkVerdictIncomplete
	}
	failed := normalizePaths(buildFailurePaths(output), w.Directory)
	// A build that failed before source attribution — a missing or older
	// toolchain, an unavailable dependency, or another environment refusal
	// that names no source path — is incomplete evidence, not a failure the
	// PR caused elsewhere: it stops the attempt rather than publish a replay
	// nothing verified.
	if len(failed) == 0 {
		return "the bounded Go build failed without naming any attributable source path; the toolchain or the environment refused the build before source attribution, so the attempt stops rather than publish on incomplete evidence", checkVerdictIncomplete
	}
	prFailed := intersect(failed, touched)
	if len(prFailed) == 0 {
		return fmt.Sprintf("the bounded Go build fails on paths the PR never touched (%s); the failure predates the rebase, so the mechanical publication proceeds",
			truncateJoin(failed, 5)), checkVerdictPass
	}
	return fmt.Sprintf("the bounded Go build fails in PR-touched path(s) %s after the rebase; a mechanical replay must not publish a build it broke",
		truncateJoin(prFailed, 5)), checkVerdictSemantic
}

// dependencyResolutionMarkers are the go command's module-resolution
// diagnostics at the start of the diagnostic message. Transport errors are
// recognized separately with module-fetch context because compiler diagnostics
// can echo arbitrary string constants.
var dependencyResolutionMarkers = []string{
	"module lookup disabled by GOPROXY=",
	"missing go.sum entry",
	"no required module provides package",
	"cannot find module providing package",
	"unrecognized import path",
}

var dependencyTransportMarkers = []string{
	"dial tcp",
	"connection refused",
	"no such host",
	"i/o timeout",
	"TLS handshake",
	"server response:",
	"404 Not Found",
	"410 Gone",
	// A proxy 5xx (including the dependency cache's storage-error 500) is an
	// environment failure, not a verdict on the replay's code.
	"500 Internal Server Error",
	"dependency cache storage error",
}

// dependencyResolutionDiagnostic returns the first line of the build output
// that carries a dependency-resolution diagnostic, bounded for a reason, or
// empty when the output names none.
func dependencyResolutionDiagnostic(output string) string {
	scanner := bufio.NewScanner(strings.NewReader(output))
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	moduleFetch := false
	for scanner.Scan() {
		raw := scanner.Text()
		line := strings.TrimSpace(raw)
		message := dependencyDiagnosticMessage(line)
		if dependencyResolutionMessage(message) {
			return line
		}
		if strings.HasPrefix(message, "dependency cache:") && hasModuleFetchContext(message) &&
			strings.Contains(message, "is not approved for this deployment") {
			return line
		}
		fetchLine := moduleFetchDiagnostic(message)
		indented := len(raw) > 0 && (raw[0] == ' ' || raw[0] == '\t')
		if fetchLine {
			moduleFetch = true
		} else if line != "" && !indented {
			moduleFetch = false
		}
		if moduleFetch && (fetchLine || indented) {
			for _, marker := range dependencyTransportMarkers {
				if strings.Contains(message, marker) {
					return line
				}
			}
		}
	}
	return ""
}

func dependencyDiagnosticMessage(line string) string {
	if strings.HasPrefix(line, "go:") {
		line = strings.TrimSpace(strings.TrimPrefix(line, "go:"))
	}
	if idx := strings.Index(line, ".go:"); idx > 0 {
		rest := line[idx+len(".go:"):]
		if colon := strings.Index(rest, ": "); colon >= 0 {
			line = strings.TrimSpace(rest[colon+2:])
		}
	}
	return line
}

func dependencyResolutionMessage(message string) bool {
	for _, marker := range dependencyResolutionMarkers {
		if strings.HasPrefix(message, marker) {
			return true
		}
		idx := strings.Index(message, ": "+marker)
		if idx < 0 {
			continue
		}
		prefix := message[:idx]
		if (strings.Contains(prefix, "@") || strings.Contains(prefix, "/")) &&
			!strings.ContainsAny(prefix, " \t\"") {
			return true
		}
	}
	return false
}

func moduleFetchDiagnostic(message string) bool {
	if !hasModuleFetchContext(message) {
		return false
	}
	if strings.HasPrefix(message, "Get \"") || strings.HasPrefix(message, "get \"") {
		return true
	}
	prefix := message
	if idx := strings.Index(prefix, ":"); idx >= 0 {
		prefix = prefix[:idx]
	}
	if strings.ContainsAny(prefix, " \t\"") {
		return false
	}
	return strings.Contains(prefix, "@") ||
		strings.Contains(message, ": reading ") ||
		strings.Contains(message, ": Get \"") ||
		strings.Contains(message, ": get \"")
}

func hasModuleFetchContext(line string) bool {
	return strings.Contains(line, "@v") ||
		strings.Contains(line, "http://") ||
		strings.Contains(line, "https://")
}

// buildFailurePaths extracts every file path a Go build named in its
// errors. The build's output is already bounded by the capture limits, so
// every captured diagnostic is inspected: stopping at a path cap could miss
// a PR-touched error reported after unrelated paths and publish a broken
// replay.
func buildFailurePaths(output string) []string {
	seen := map[string]struct{}{}
	var paths []string
	for _, raw := range strings.Split(output, "\n") {
		line := strings.TrimSpace(raw)
		idx := strings.Index(line, ".go:")
		if idx <= 0 {
			continue
		}
		path := line[:idx+3]
		if strings.ContainsAny(path, " \t") || strings.HasPrefix(path, "-") {
			continue
		}
		if _, ok := seen[path]; ok {
			continue
		}
		seen[path] = struct{}{}
		paths = append(paths, path)
	}
	return paths
}

// normalizePaths makes extracted check paths comparable with the diff paths:
// a leading "./" is dropped and an absolute path inside the workspace is made
// workspace-relative. A path that resolves outside the workspace is dropped —
// it can never be a PR-touched path of this replay.
func normalizePaths(paths []string, directory string) []string {
	var out []string
	for _, path := range paths {
		clean := strings.TrimPrefix(path, "./")
		if filepath.IsAbs(clean) {
			rel, err := filepath.Rel(directory, clean)
			if err != nil || strings.HasPrefix(rel, "..") {
				continue
			}
			clean = rel
		}
		out = append(out, clean)
	}
	return out
}

func intersect(candidates, touched []string) []string {
	set := make(map[string]struct{}, len(touched))
	for _, t := range touched {
		set[t] = struct{}{}
	}
	var out []string
	for _, c := range candidates {
		if _, ok := set[c]; ok {
			out = append(out, c)
		}
	}
	return out
}

func truncateJoin(values []string, max int) string {
	if len(values) > max {
		return strings.Join(values[:max], ", ") + fmt.Sprintf(" (and %d more)", len(values)-max)
	}
	return strings.Join(values, ", ")
}
