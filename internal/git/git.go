// Package git contains the small set of git operations used by a coordinator
// workspace.  It intentionally knows nothing about a forge: a remote is just
// a git remote URL and pushing is done with git's normal refspecs.
package git

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

const defaultRemote = "origin"

// PrepareOptions describes a coordinator checkout.
//
// Base and Branch are required deliberately.  In particular, callers must not
// silently fall back to an issue number (or another shared branch) when the
// deterministic branch is unavailable.
type PrepareOptions struct {
	RemoteURL string
	Directory string
	Base      string
	Branch    string
	// BaseRemoteURL optionally names the repository that owns Base. It is
	// needed when RemoteURL points at a fork: Base lives upstream, so syncing
	// against origin would merge the fork's (possibly stale) base branch.
	// Empty, or equal to RemoteURL, means Base lives on RemoteURL.
	BaseRemoteURL string
	// RemoteName is normally left empty for origin.  It is configurable so the
	// package remains useful with repositories that use another remote name.
	RemoteName string
	// SkipBaseSync adopts an existing remote work branch without merging the
	// base into it. Ordinary run modes must never set it: the base sync is
	// what keeps a normal push a fast-forward. Rebase work sets it (#715),
	// because its whole contract is a history rewrite published through an
	// explicitly leased force-push — a merge started by preparation would
	// contradict the rebase and leave the branch mid-merge under a mode whose
	// coordinator can never resolve one.
	SkipBaseSync bool
}

// Workspace is a checked-out coordinator workspace.
type Workspace struct {
	Directory     string
	RemoteURL     string
	RemoteName    string
	BaseRemoteURL string
	Base          string
	Branch        string
	Adopted       bool
	// Conflict is set when adoption's base sync stopped on merge conflicts.
	// The merge is left in progress so the coordinator can resolve it; the
	// branch is adopted but not yet synchronized with Base.
	Conflict *MergeConflictError
	// SkipBaseSync records that this workspace was prepared without the base
	// sync: rebase work adopts the branch verbatim (#715). Ordinary run modes
	// never set it, and a coordinator that finds it set must not assume the
	// branch is synchronized with Base.
	SkipBaseSync bool
}

// MergeConflictError reports a base sync that stopped on conflicting paths.
// It is actionable work for the coordinator, not a setup failure.
type MergeConflictError struct {
	Base  string
	Paths []string
}

func (e *MergeConflictError) Error() string {
	return fmt.Sprintf("merge of %s stopped on conflicts in %d path(s): %s", e.Base, len(e.Paths), strings.Join(e.Paths, ", "))
}

// baseRemoteName is the remote that owns Base. It is a dedicated fetch-only
// remote whenever Base lives somewhere other than the work-branch remote.
const baseRemoteName = "upstream"

func (w *Workspace) baseRemote() string {
	if w.BaseRemoteURL != "" && w.BaseRemoteURL != w.RemoteURL {
		return baseRemoteName
	}
	return w.remoteName()
}

// remoteName is the configured work-branch remote, defaulting to origin.
func (w *Workspace) remoteName() string {
	if w.RemoteName == "" {
		return defaultRemote
	}
	return w.RemoteName
}

func (w *Workspace) baseRemoteRef(ref string) string {
	return w.baseRemote() + "/" + ref
}

// BaseRevisionRef returns the workspace-local ref the run's base branch is
// anchored to: the base remote's ref when the base lives on a separate
// upstream (the fork topology), the work-branch remote's otherwise. Trusted
// callers that resolve run-scoped base content — such as the development
// bootstrap contract's approval check (#414) — resolve through this ref,
// never through the bare branch name, which on a fork workspace resolves to
// the fork's own branch rather than the operator-approved base.
func (w *Workspace) BaseRevisionRef() string {
	return w.baseRemoteRef(w.Base)
}

// ensureBaseRemote adds the base remote when Base does not live on the
// work-branch remote. An existing remote is updated, so re-preparing a
// workspace is idempotent.
func (w *Workspace) ensureBaseRemote(ctx context.Context) error {
	_, err := run(ctx, w.Directory, "remote", "get-url", baseRemoteName)
	if err == nil {
		_, err = run(ctx, w.Directory, "remote", "set-url", baseRemoteName, "--", w.BaseRemoteURL)
		return err
	}
	var commandErr *CommandError
	if !errors.As(err, &commandErr) {
		return err
	}
	_, err = run(ctx, w.Directory, "remote", "add", baseRemoteName, "--", w.BaseRemoteURL)
	return err
}

// WorkState describes local evidence left by an executor after it exits.
type WorkState string

const (
	WorkStateNone      WorkState = "none"
	WorkStateDirty     WorkState = "dirty"
	WorkStateCommitted WorkState = "committed"
)

// TrustDirectory adds only the configured workspace to Git's global
// safe.directory list. Kubernetes volumes can be mounted with an owner that
// differs from the process UID; this preserves Git's ownership protection
// while allowing the coordinator to operate on that one configured path.
func TrustDirectory(ctx context.Context, directory string) error {
	directory = filepath.Clean(strings.TrimSpace(directory))
	if directory == "." || !filepath.IsAbs(directory) {
		return fmt.Errorf("git trust directory: path must be absolute: %q", directory)
	}
	if strings.ContainsAny(directory, "\x00\n\r") {
		return errors.New("git trust directory: path contains control characters")
	}
	_, err := run(ctx, "", "config", "--global", "--add", "safe.directory", directory)
	return err
}

// Head returns the current local commit at the workspace boundary.
func (w *Workspace) Head(ctx context.Context) (string, error) {
	if w == nil || strings.TrimSpace(w.Directory) == "" {
		return "", errors.New("git head: workspace directory is required")
	}
	out, err := run(ctx, w.Directory, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

// WorkState reports whether the executor left uncommitted changes, one or
// more commits beyond startCommit, or no meaningful repository work. It does
// not inspect a forge or remote branch.
func (w *Workspace) WorkState(ctx context.Context, startCommit string) (WorkState, error) {
	if w == nil || strings.TrimSpace(w.Directory) == "" {
		return "", errors.New("git work state: workspace directory is required")
	}
	startCommit = strings.TrimSpace(startCommit)
	if startCommit == "" {
		return "", errors.New("git work state: starting commit is required")
	}
	// Untracked scratch files cannot invalidate completed commits, but they
	// also cannot turn a no-op into successful work.
	dirty, err := run(ctx, w.Directory, "status", "--porcelain=v1", "--untracked-files=no", "--", ".")
	if err != nil {
		return "", err
	}
	if len(bytes.TrimSpace(dirty)) > 0 {
		return WorkStateDirty, nil
	}
	countOutput, err := run(ctx, w.Directory, "rev-list", "--count", startCommit+"..HEAD")
	if err != nil {
		return "", err
	}
	count, err := strconv.Atoi(strings.TrimSpace(string(countOutput)))
	if err != nil {
		return "", fmt.Errorf("git work state: parse commit count: %w", err)
	}
	if count > 0 {
		return WorkStateCommitted, nil
	}
	untracked, err := run(ctx, w.Directory, "ls-files", "--others", "--exclude-standard", "--", ".")
	if err != nil {
		return "", err
	}
	if len(untracked) > 0 {
		return WorkStateDirty, nil
	}
	return WorkStateNone, nil
}

// CurrentBranch returns the short name of the branch checked out at HEAD, or
// "" when HEAD is detached. A missing or unreadable ref is an error.
func (w *Workspace) CurrentBranch(ctx context.Context) (string, error) {
	if w == nil || strings.TrimSpace(w.Directory) == "" {
		return "", errors.New("git current branch: workspace directory is required")
	}
	out, err := run(ctx, w.Directory, "symbolic-ref", "--quiet", "--short", "HEAD")
	if err != nil {
		if exitCode(err) == 1 {
			return "", nil
		}
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

// StatusPorcelain lists the workspace's current change paths in porcelain v1
// form, including untracked files. An empty result is a clean worktree.
func (w *Workspace) StatusPorcelain(ctx context.Context) ([]string, error) {
	if w == nil || strings.TrimSpace(w.Directory) == "" {
		return nil, errors.New("git status: workspace directory is required")
	}
	out, err := run(ctx, w.Directory, "status", "--porcelain=v1", "-z", "--untracked-files=all", "--", ".")
	if err != nil {
		return nil, err
	}
	// With -z each entry is NUL-separated: "XY path", and a rename or copy
	// (R/C status) is followed by the origin path as its own record, which is
	// not a change of its own.
	var paths []string
	records := strings.Split(string(out), "\x00")
	for i := 0; i < len(records); i++ {
		record := records[i]
		if len(record) < 4 {
			continue
		}
		if isRenameStatus(record[:2]) {
			i++
		}
		paths = append(paths, record[3:])
	}
	return paths, nil
}

// isRenameStatus reports whether a porcelain v1 status pair is a rename (R)
// or copy (C) entry whose next NUL record is the origin path.
func isRenameStatus(status string) bool {
	return status[0] == 'R' || status[0] == 'C'
}

// CommitsOnBranchSince reports how many commits are reachable from the local
// branch ref but not from startCommit. A branch ref that cannot be resolved
// (e.g. it does not exist) reports 0 with no error, because the absence of
// the ref means no work landed on that branch. Any other failure is an error.
func (w *Workspace) CommitsOnBranchSince(ctx context.Context, branch, startCommit string) (int, error) {
	if w == nil || strings.TrimSpace(w.Directory) == "" {
		return 0, errors.New("git commits on branch: workspace directory is required")
	}
	branch = strings.TrimSpace(branch)
	if branch == "" {
		return 0, errors.New("git commits on branch: branch is required")
	}
	startCommit = strings.TrimSpace(startCommit)
	if startCommit == "" {
		return 0, errors.New("git commits on branch: starting commit is required")
	}
	out, err := run(ctx, w.Directory, "rev-list", "--count", startCommit+".."+branch)
	if err != nil {
		if exitCode(err) == 128 {
			return 0, nil
		}
		return 0, err
	}
	count, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		return 0, fmt.Errorf("git commits on branch: parse commit count: %w", err)
	}
	return count, nil
}

// Brief describes one completed delegation unit.  Objective and Outcome are
// both included in the commit message so the log remains useful if a status
// checkpoint is lost.
type Brief struct {
	ID string
	// Summary is the compact handoff text used by callers that already have a
	// completed brief summary.  Objective and Outcome are the more structured
	// form; at least Summary or Objective must be supplied.
	Summary   string
	Objective string
	Outcome   string
}

// CommandError preserves git's stderr and exit code for callers that need to
// distinguish a missing ref from an actual command failure.
//
// A command error carries no availability marker of its own: the transient
// classification belongs to the remote-publication read alone, so a failed
// local git command — a workspace head read, a merge, a status — can never
// be mistaken for evidence about a forge.
type CommandError struct {
	Args   []string
	Err    error
	Stderr string
	// started records whether the git process started. A process that
	// never started failed inside the local executor — a missing or
	// non-executable git binary, for instance — which is evidence about
	// this machine's configuration, never about the remote.
	started bool
}

func (e *CommandError) Error() string {
	if e.Stderr == "" {
		return fmt.Sprintf("git %s: %v", strings.Join(e.Args, " "), e.Err)
	}
	return fmt.Sprintf("git %s: %v: %s", strings.Join(e.Args, " "), e.Err, e.Stderr)
}

func (e *CommandError) Unwrap() error { return e.Err }

// ExitCode returns git's process exit code, or -1 if git did not start.
func (e *CommandError) ExitCode() int {
	var exitErr *exec.ExitError
	if !errors.As(e.Err, &exitErr) {
		return -1
	}
	return exitErr.ExitCode()
}

// exitCode reports the exit code of the git command behind err, or -1 when
// err is not a *CommandError. The -1 answer reads as "no exit code to
// classify" and can never match the codes callers classify on.
func exitCode(err error) int {
	var commandErr *CommandError
	if !errors.As(err, &commandErr) {
		return -1
	}
	return commandErr.ExitCode()
}

// cutShort reports whether the command's process started but produced no
// verdict of its own: it was killed by a signal, by its deadline, or by its
// cancellation before git answered, so the world the command meant to
// observe was never observed. A process that never started is a local
// executor failure and is never cut short.
func (e *CommandError) cutShort() bool {
	if !e.started {
		return false
	}
	var exitErr *exec.ExitError
	if !errors.As(e.Err, &exitErr) {
		return true
	}
	return exitErr.ExitCode() == -1
}

func run(ctx context.Context, directory string, args ...string) ([]byte, error) {
	return runWithEnv(ctx, directory, nil, args...)
}

// runWithEnv is run with extra environment variables layered over the
// process environment. Only trusted values pass through it — the editor pin
// for a scripted rebase continue, a locally created temporary index path —
// never repository-controlled content.
func runWithEnv(ctx context.Context, directory string, env []string, args ...string) ([]byte, error) {
	return runWithEnvAndStdin(ctx, directory, env, nil, args...)
}

// runWithEnvAndStdin is runWithEnv with bytes piped to the command's stdin,
// so a patch travels to git's own readers — patch identification among them
// — without a shell or a temporary file.
func runWithEnvAndStdin(ctx context.Context, directory string, env []string, stdin []byte, args ...string) ([]byte, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", args...)
	if directory != "" {
		cmd.Dir = directory
	}
	if len(env) > 0 {
		cmd.Env = append(os.Environ(), env...)
	}
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr boundedBuffer
	stdout.limit = maxStdoutBytes
	// Overflowing stdout stops git at once; the retained bytes are never
	// handed back as the command's answer.
	stdout.onOverflow = cancel
	stderr.limit = maxStderrBytes
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	// Start and Wait are separated so a start failure — the local executor
	// could not launch git at all — is distinguishable from a process that
	// ran and was killed, which carry different availability evidence.
	if err := cmd.Start(); err != nil {
		return nil, &CommandError{Args: append([]string(nil), args...), Err: err, Stderr: strings.TrimSpace(stderr.String())}
	}
	if err := cmd.Wait(); err != nil {
		if stdout.overflow {
			return nil, errOutputTooLarge
		}
		return nil, &CommandError{Args: append([]string(nil), args...), Err: err, Stderr: strings.TrimSpace(stderr.String()), started: true}
	}
	if stdout.overflow {
		return nil, errOutputTooLarge
	}
	return stdout.Bytes(), nil
}

// Clone clones remoteURL into destination.  Arguments are passed directly to
// git; no shell is involved, so URLs and paths cannot become shell syntax.
func Clone(ctx context.Context, remoteURL, destination string) error {
	if strings.TrimSpace(remoteURL) == "" {
		return errors.New("git clone: remote URL is required")
	}
	if strings.TrimSpace(destination) == "" {
		return errors.New("git clone: destination is required")
	}
	if err := os.MkdirAll(filepath.Dir(destination), 0o755); err != nil {
		return fmt.Errorf("create clone parent: %w", err)
	}
	_, err := run(ctx, "", "clone", "--", remoteURL, destination)
	return err
}

// RemoteBranchHead reports the commit remoteURL advertises for the branch,
// without requiring a local clone. An absent branch returns an empty sha and
// false; a failed read is an error, never a guess about what the remote holds.
// Deciding what the advertised commit means for a run is the caller's job.
//
// This is the boundary the transient-availability marker lives at, and it
// lives here alone: a remote read that left the remote unobserved is
// transport evidence, while a read of the local workspace — or any other
// local git command — is evidence about this machine and never classifies as
// forge unavailability.
func RemoteBranchHead(ctx context.Context, remoteURL, branch string) (string, bool, error) {
	if strings.TrimSpace(remoteURL) == "" {
		return "", false, errors.New("remote URL is required")
	}
	if err := validateRef(branch, "branch"); err != nil {
		return "", false, err
	}
	out, err := run(ctx, "", "ls-remote", "--heads", "--", remoteURL, "refs/heads/"+branch)
	if err != nil {
		// The marker is decided here, at the remote-read boundary, and
		// only here. A git process that never started failed inside the
		// local executor and carries no transport evidence at all, so it
		// fails closed without probing the endpoint. A process that
		// started and was cut short before git answered left the remote
		// unobserved, which is transport evidence on its own. A process
		// that ran and failed is classified by the remote's own network
		// endpoint, never by git's stderr text: an endpoint that cannot
		// be reached, closes or stalls before answering, or answers
		// 429/5xx kept the read from observing the world, while an
		// endpoint that answered — and a probe the caller's own
		// cancellation cut short, which yields no evidence — leaves
		// git's verdict standing. A remote with no probeable network
		// endpoint (a local path, an unknown scheme) fails closed too.
		var commandErr *CommandError
		if errors.As(err, &commandErr) {
			switch {
			case commandErr.cutShort():
				err = &remoteUnavailableError{err: commandErr}
			case commandErr.started && !remoteEndpointAvailable(ctx, remoteURL):
				err = &remoteUnavailableError{err: commandErr}
			}
		}
		return "", false, err
	}
	trimmed := strings.TrimSpace(string(out))
	if trimmed == "" {
		return "", false, nil
	}
	return strings.Fields(trimmed)[0], true, nil
}

// RemoteBranchExists reports whether remoteURL advertises the branch, without
// requiring a local clone. It is the forge-agnostic half of the "adopt only
// when orphaned" guard: deciding what an existing remote branch means is the
// caller's job. Callers that must prove particular commits are published need
// RemoteBranchHead: a ref's mere existence does not say which commit it holds.
func RemoteBranchExists(ctx context.Context, remoteURL, branch string) (bool, error) {
	_, exists, err := RemoteBranchHead(ctx, remoteURL, branch)
	return exists, err
}

// destinationState describes what a preparation destination already holds.
type destinationState int

const (
	// destinationFree means the destination is missing or holds no entries,
	// so a clone can populate it.
	destinationFree destinationState = iota
	// destinationCheckout means the destination holds a git checkout, whose
	// contents preparation clears before cloning.
	destinationCheckout
	// destinationOccupied means the destination holds entries but no git
	// checkout.
	destinationOccupied
)

// inspectDestination classifies a preparation destination.  A missing or empty
// directory is free, a directory holding a .git entry — a directory or the
// gitdir-pointer file of a linked worktree — is a checkout, and a directory
// holding anything else is occupied.  The .git entry is inspected without
// following symlinks, so a linked entry is judged by what it is.
//
// The destination itself is inspected with os.Lstat for the same reason: a
// symlink standing at the workspace path is refused rather than followed,
// because preparation of a checkout would then clear the contents of the
// directory the link points at — a checkout outside the configured workspace.
func inspectDestination(directory string) (destinationState, error) {
	info, err := os.Lstat(directory)
	if err != nil {
		if os.IsNotExist(err) {
			return destinationFree, nil
		}
		return destinationFree, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return destinationFree, fmt.Errorf("prepare: workspace path %q is a symlink; preparation refuses it instead of following it into another directory", directory)
	}
	if !info.IsDir() {
		return destinationOccupied, nil
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		return destinationFree, err
	}
	if len(entries) == 0 {
		return destinationFree, nil
	}
	if _, err := os.Lstat(filepath.Join(directory, ".git")); err != nil {
		if os.IsNotExist(err) {
			return destinationOccupied, nil
		}
		return destinationFree, err
	}
	return destinationCheckout, nil
}

// clearableDirectory reports whether a destination may be emptied.  The clear
// step removes everything under the path, so the filesystem root and a
// top-level system directory are refused: a misconfigured workspace path must
// never be able to wipe one.
//
// A mounted volume root is the workspace the design contemplates — the pod
// mounts the workspace volume at /workspace, a single-segment path — so it is
// allowed: a mount root is a volume's own root, not a system directory, and
// the clear step only empties it, never removes it.
func clearableDirectory(directory string) (bool, error) {
	cleaned := filepath.Clean(directory)
	if cleaned == string(filepath.Separator) {
		return false, nil
	}
	if pathSegments(cleaned) >= 2 {
		return true, nil
	}
	return isMountRoot(cleaned)
}

// pathSegments counts the non-empty components of a cleaned path.
func pathSegments(cleaned string) int {
	segments := 0
	for _, segment := range strings.Split(cleaned, string(filepath.Separator)) {
		if segment != "" {
			segments++
		}
	}
	return segments
}

// clearWorkspace empties a directory that holds a git checkout, so the clone
// that follows starts from nothing: no stale commit, no stale merge, no
// uncommitted edit, no untracked file, no stale remote, and no stale index.
//
// Only the directory's entries are removed, never the directory itself: the
// workspace is a mounted volume root in the pod, and removing the mount point
// fails with EBUSY.  The directory is opened once, refusing a symlink at the
// path, and every removal is anchored to that open directory: no entry — a
// symlink inside the checkout or a symlink swapped in after the destination
// was classified — can redirect a removal to another directory, and an
// anchored removal unlinks a symlink while leaving its target alone.
func clearWorkspace(directory string) error {
	clearable, err := clearableDirectory(directory)
	if err != nil {
		return err
	}
	if !clearable {
		return fmt.Errorf("refusing to clear %q: a workspace path must not be the filesystem root or a top-level system directory", directory)
	}
	info, err := os.Lstat(directory)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing to clear %q: the workspace path is a symlink", directory)
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	entries, err := dir.Readdirnames(-1)
	closeErr := dir.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	for _, name := range entries {
		if err := root.RemoveAll(name); err != nil {
			return err
		}
	}
	return nil
}

// Prepare clones a repository and checks out its deterministic work branch.
// If the branch already exists on the remote, it is adopted and synchronized
// with Base before returning.  New branches are created from the fetched Base.
//
// A destination that already holds a git checkout is rebuilt rather than
// reused: an earlier attempt can leave one behind, carrying commits, merges,
// uncommitted edits, untracked files, and remotes the run must not inherit.
// Preparation clears the checkout's contents and clones afresh, so the
// workspace ends up indistinguishable from a fresh clone.  A destination that
// holds files but no git checkout is refused: preparation never deletes
// anything it did not create.  A symlink standing at the destination is
// refused too: clearing through it would empty the directory it points at,
// not the workspace.
func Prepare(ctx context.Context, options PrepareOptions) (*Workspace, error) {
	if strings.TrimSpace(options.RemoteURL) == "" {
		return nil, errors.New("prepare: remote URL is required")
	}
	if strings.TrimSpace(options.Directory) == "" {
		return nil, errors.New("prepare: directory is required")
	}
	if err := validateRef(options.Base, "base"); err != nil {
		return nil, err
	}
	if err := validateRef(options.Branch, "branch"); err != nil {
		return nil, err
	}
	remoteName := options.RemoteName
	if remoteName == "" {
		remoteName = defaultRemote
	}
	if err := validateRef(remoteName, "remote name"); err != nil {
		return nil, err
	}

	state, err := inspectDestination(options.Directory)
	if err != nil {
		return nil, err
	}
	switch state {
	case destinationOccupied:
		return nil, fmt.Errorf("prepare: directory %q already holds files and is not a git checkout", options.Directory)
	case destinationCheckout:
		if err := clearWorkspace(options.Directory); err != nil {
			return nil, fmt.Errorf("prepare: clear the workspace directory %q: %w", options.Directory, err)
		}
	}
	if err := Clone(ctx, options.RemoteURL, options.Directory); err != nil {
		return nil, err
	}
	workspace := &Workspace{
		Directory:     options.Directory,
		RemoteURL:     options.RemoteURL,
		RemoteName:    remoteName,
		BaseRemoteURL: strings.TrimSpace(options.BaseRemoteURL),
		Base:          options.Base,
		Branch:        options.Branch,
		SkipBaseSync:  options.SkipBaseSync,
	}
	if workspace.BaseRemoteURL != "" && workspace.BaseRemoteURL != options.RemoteURL {
		if err := workspace.ensureBaseRemote(ctx); err != nil {
			return nil, err
		}
	}
	if err := workspace.fetch(ctx); err != nil {
		return nil, err
	}

	exists, err := workspace.remoteBranchExists(ctx)
	if err != nil {
		return nil, err
	}
	if exists {
		if err := workspace.Adopt(ctx); err != nil {
			return nil, err
		}
		return workspace, nil
	}

	if _, err := run(ctx, workspace.Directory, "checkout", "-b", workspace.Branch, workspace.baseRemoteRef(workspace.Base)); err != nil {
		return nil, err
	}
	return workspace, nil
}

// Adopt checks out an existing remote work branch and synchronizes it with the
// configured base before returning.  It is separate from Prepare so resume
// code can make the adoption step explicit, while Prepare remains the normal
// clone-and-prepare entry point.  A base sync that stops on conflicts is not
// an error: the branch stays checked out with the merge in progress and the
// conflict recorded on w.Conflict for the coordinator to resolve. A workspace
// prepared with SkipBaseSync adopts the branch verbatim instead: rebase work
// must never find its branch mid-merge before execution begins (#715).
func (w *Workspace) Adopt(ctx context.Context) error {
	if err := validateRef(w.Base, "base"); err != nil {
		return err
	}
	if err := validateRef(w.Branch, "branch"); err != nil {
		return err
	}
	if err := w.fetch(ctx); err != nil {
		return err
	}
	exists, err := w.remoteBranchExists(ctx)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("adopt: remote branch %q does not exist", w.Branch)
	}
	if _, err := run(ctx, w.Directory, "checkout", "-B", w.Branch, w.remoteRef(w.Branch)); err != nil {
		return err
	}
	if w.SkipBaseSync {
		w.Adopted = true
		return nil
	}
	// This order is intentional: adoption always synchronizes to base before
	// a coordinator can inspect or change the worktree.
	if err := w.SyncToBase(ctx); err != nil {
		var conflict *MergeConflictError
		if !errors.As(err, &conflict) {
			return err
		}
		w.Conflict = conflict
	}
	w.Adopted = true
	return nil
}

func (w *Workspace) remoteRef(ref string) string {
	return w.RemoteName + "/" + ref
}

func (w *Workspace) fetch(ctx context.Context) error {
	_, err := run(ctx, w.Directory, "fetch", "--prune", w.RemoteName)
	return err
}

func (w *Workspace) remoteBranchExists(ctx context.Context) (bool, error) {
	_, err := run(ctx, w.Directory, "show-ref", "--verify", "--quiet", "refs/remotes/"+w.remoteRef(w.Branch))
	if err == nil || exitCode(err) == 1 {
		return err == nil, nil
	}
	return false, err
}

// SyncToBase fetches Base and merges it into the current work branch.  A merge
// preserves the remote branch's ancestry, allowing a normal push after
// adoption; callers never need an unadvertised force-push. Base is fetched
// from the remote that owns it: the upstream remote when the work-branch
// remote is a fork, origin otherwise.
func (w *Workspace) SyncToBase(ctx context.Context) error {
	if err := validateRef(w.Base, "base"); err != nil {
		return err
	}
	if w.baseRemote() != w.remoteName() {
		if _, err := run(ctx, w.Directory, "fetch", "--prune", w.baseRemote()); err != nil {
			return err
		}
	} else if err := w.fetch(ctx); err != nil {
		return err
	}
	_, err := run(ctx, w.Directory, "merge", "--no-edit", w.baseRemoteRef(w.Base))
	if err == nil {
		return nil
	}
	// A conflicted merge leaves unmerged paths; anything else is a real
	// failure and fails closed.
	paths, pathsErr := w.UnmergedPaths(ctx)
	if pathsErr != nil || len(paths) == 0 {
		return err
	}
	return &MergeConflictError{Base: w.baseRemoteRef(w.Base), Paths: paths}
}

// UnmergedPaths lists the paths git still considers conflicted. The paths are
// repository-controlled names that feed the engine's reads, writes, and error
// summaries, so they must arrive exactly as git holds them: with -z each entry
// is NUL-separated and never C-quoted, where git's default output quotes a
// name carrying non-ASCII or special bytes (a conflicted "café.txt" would
// arrive as the literal string "caf\303\251.txt") and a newline split plus a
// trim would also strip a genuine leading space. The -z form keeps the parse
// exact even for paths git would otherwise quote; only truly empty entries
// are dropped, never a trim.
func (w *Workspace) UnmergedPaths(ctx context.Context) ([]string, error) {
	out, err := run(ctx, w.Directory, "diff", "--name-only", "--diff-filter=U", "-z")
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, entry := range strings.Split(string(out), "\x00") {
		if entry != "" {
			paths = append(paths, entry)
		}
	}
	return paths, nil
}

// MergeInProgress reports whether a merge is still pending (MERGE_HEAD set).
func (w *Workspace) MergeInProgress(ctx context.Context) (bool, error) {
	_, err := run(ctx, w.Directory, "rev-parse", "--quiet", "--verify", "MERGE_HEAD")
	if err == nil || exitCode(err) == 1 {
		return err == nil, nil
	}
	return false, err
}

// ContainsBase reports whether HEAD already includes the fetched Base.
func (w *Workspace) ContainsBase(ctx context.Context) (bool, error) {
	_, err := run(ctx, w.Directory, "merge-base", "--is-ancestor", w.baseRemoteRef(w.Base), "HEAD")
	if err == nil || exitCode(err) == 1 {
		return err == nil, nil
	}
	return false, err
}

// Fetch fetches the work-branch remote. It is the exported form of the fetch
// the workspace preparation performs, so a consumer that adopted a branch
// without a base sync can still refresh remote state deliberately.
func (w *Workspace) Fetch(ctx context.Context) error {
	return w.fetch(ctx)
}

// FetchBase fetches the remote that owns Base (the dedicated upstream remote
// for a fork topology, the work-branch remote otherwise). The base-sync merge
// normally performs this fetch; a workspace that skipped the sync fetches
// deliberately before reading base content.
func (w *Workspace) FetchBase(ctx context.Context) error {
	_, err := run(ctx, w.Directory, "fetch", "--prune", w.baseRemote())
	return err
}

// EnsureBaseRemote adds or updates the dedicated base remote for a fork
// topology. It is the exported form of the preparation-time setup so a
// consumer that adopted a branch without a base sync can still configure the
// base remote before fetching it.
func (w *Workspace) EnsureBaseRemote(ctx context.Context) error {
	return w.ensureBaseRemote(ctx)
}

// DiffPaths lists the paths that differ between two revisions.
func (w *Workspace) DiffPaths(ctx context.Context, from, to string) ([]string, error) {
	out, err := run(ctx, w.Directory, "diff", "--name-only", from, to)
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, line := range strings.Split(string(out), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			paths = append(paths, line)
		}
	}
	return paths, nil
}

// CommitCount counts the commits reachable from to but not from.
func (w *Workspace) CommitCount(ctx context.Context, from, to string) (int, error) {
	out, err := run(ctx, w.Directory, "rev-list", "--count", from+".."+to)
	if err != nil {
		return 0, err
	}
	count, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		return 0, fmt.Errorf("parse commit count %q: %w", strings.TrimSpace(string(out)), err)
	}
	return count, nil
}

// emptyPatchIdentity is the identity every empty commit shares: an empty
// commit carries no change, so any two of them stand in for each other.
const emptyPatchIdentity = "empty"

// DroppedCommits returns the OIDs of the commits in the original range
// baseRef..origHead whose change the rebased history does not carry.
//
// A commit is carried when some replayed commit makes the same change, and
// "the same change" is git's own patch identity computed without the diff
// context: an upstream edit beside a retained commit's change moves the patch
// text while the change survives, and reading the retained commit as dropped
// would refuse a valid rebase. The base's own commits take no part in the
// comparison, because a patch the base carries is not evidence that the replay
// carried it — the base's copy is the very thing the replay dropped.
//
// Counts cannot answer this. They say how many commits went missing, never
// which: git's patch equivalence reads an intentionally empty commit as
// equivalent to an equally empty twin while the replay keeps it. The
// identities decide, and a caller pairs them with the count to confirm the
// named commits explain the fall.
//
// A replayed commit accounts for at most one original. Two commits making
// the same change at different positions share one context-free identity,
// and one replayed commit proves only that one of them was carried: if
// upstream took the first and the replay kept the second, the first is a
// drop the count fell for, not a commit the set lookup may spare.
//
// When an identity's originals outnumber the replayed commits that carry it,
// which original is the drop is decided by the base tip, not by the order the
// range is walked: the replay is credited to the originals the tip cannot
// prove, and the tip-carried originals — the safe drops — are the ones left
// named. Crediting by traversal order would spend the replay on a tip-carried
// original and then ask the tip to prove a change it lacks, refusing a rebase
// that lost nothing.
func (w *Workspace) DroppedCommits(ctx context.Context, baseRef, origHead, rebasedHead string) ([]string, error) {
	carried, err := w.replayedChangeCounts(ctx, baseRef, rebasedHead)
	if err != nil {
		return nil, err
	}
	originals, err := w.commitsInRange(ctx, baseRef, origHead)
	if err != nil {
		return nil, err
	}
	identities := make(map[string][]string)
	for _, oid := range originals {
		identity, err := w.commitChangeIdentity(ctx, oid)
		if err != nil {
			return nil, err
		}
		identities[identity] = append(identities[identity], oid)
	}
	droppedSet := make(map[string]bool)
	for identity, group := range identities {
		replayed := carried[identity]
		if replayed >= len(group) {
			continue
		}
		if replayed == 0 {
			// The replay carries none of this identity: every original is a
			// drop, and no tip proof is needed to choose among them here — the
			// caller proves each named drop.
			for _, oid := range group {
				droppedSet[oid] = true
			}
			continue
		}
		// The replay carries some but not all of this shared identity; the base
		// tip decides which originals the replay cannot cover, preferring to
		// name the ones it still proves.
		named, err := w.dropPreferTipCarried(ctx, baseRef, group, len(group)-replayed)
		if err != nil {
			return nil, err
		}
		for _, oid := range named {
			droppedSet[oid] = true
		}
	}
	var dropped []string
	for _, oid := range originals {
		if droppedSet[oid] {
			dropped = append(dropped, oid)
		}
	}
	return dropped, nil
}

// dropPreferTipCarried names count of the same-identity originals to treat as
// drops, choosing the ones the base tip still carries first: those are safe to
// lose, so the replay is left credited to the originals the tip cannot prove.
// Only when the tip carries fewer than count does it name an original the tip
// lost, which the caller's tip proof then refuses. A check that cannot run is
// reported, never guessed.
func (w *Workspace) dropPreferTipCarried(ctx context.Context, baseRef string, group []string, count int) ([]string, error) {
	var carried, lost []string
	for _, oid := range group {
		holds, err := w.CarriesCommitChange(ctx, baseRef, oid)
		if err != nil {
			return nil, err
		}
		if holds {
			carried = append(carried, oid)
		} else {
			lost = append(lost, oid)
		}
	}
	if count <= len(carried) {
		return carried[:count], nil
	}
	return append(append([]string{}, carried...), lost[:count-len(carried)]...), nil
}

// replayedChangeCounts returns how many of the replayed commits carry each
// change identity: every non-merge commit of the replayed range, identified
// by its context-free patch. The count, not mere presence, is what stops one
// replayed commit from marking several originals as carried.
func (w *Workspace) replayedChangeCounts(ctx context.Context, baseRef, rebasedHead string) (map[string]int, error) {
	oids, err := w.commitsInRange(ctx, baseRef, rebasedHead)
	if err != nil {
		return nil, err
	}
	carried := make(map[string]int, len(oids))
	for _, oid := range oids {
		identity, err := w.commitChangeIdentity(ctx, oid)
		if err != nil {
			return nil, err
		}
		carried[identity]++
	}
	return carried, nil
}

// commitChangeIdentity returns git's patch identity for a commit's change,
// computed from the commit's diff without context or hunk positions: a moved
// position or a changed neighborhood keeps the identity while the patch text
// changes. --binary keeps a binary change content-sensitive. An empty commit
// carries no change and every empty commit shares one identity.
func (w *Workspace) commitChangeIdentity(ctx context.Context, commit string) (string, error) {
	patch, err := run(ctx, w.Directory, "show", "--format=", "--unified=0", "--binary", commit)
	if err != nil {
		return "", err
	}
	if len(bytes.TrimSpace(patch)) == 0 {
		return emptyPatchIdentity, nil
	}
	out, err := runWithEnvAndStdin(ctx, w.Directory, nil, patch, "patch-id")
	if err != nil {
		return "", err
	}
	fields := strings.Fields(string(out))
	if len(fields) == 0 || !isPatchID(fields[0]) {
		// git patch-id answers one identity per patch and nothing else; any
		// other shape is an unreadable answer, never a guess.
		return "", fmt.Errorf("git patch-id: unexpected output %q", strings.TrimSpace(string(out)))
	}
	return fields[0], nil
}

// isPatchID reports whether s is a patch identity: hex of the length git's
// patch identification emits.
func isPatchID(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for _, c := range []byte(s) {
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
		if !isHex {
			return false
		}
	}
	return true
}

// commitsInRange returns the OIDs of the non-merge commits reachable from to
// but not from. Merges are left out because the replay flattens them: they
// are not comparable as patches, and a caller that must account for them
// names them separately.
func (w *Workspace) commitsInRange(ctx context.Context, from, to string) ([]string, error) {
	out, err := run(ctx, w.Directory, "rev-list", "--no-merges", from+".."+to)
	if err != nil {
		return nil, err
	}
	var oids []string
	for _, line := range strings.Split(string(out), "\n") {
		if line == "" {
			continue
		}
		oid, ok := canonicalOID(line)
		if !ok {
			return nil, fmt.Errorf("git rev-list: unexpected output %q", line)
		}
		oids = append(oids, oid)
	}
	return oids, nil
}

// MergeCommits returns the OIDs of the merge commits in the range from..to.
// The replay flattens every merge it replays: a merge commit's own edit — the
// resolution made only in the merge — is carried by no replayed commit, so a
// caller that must account for every commit the replay dropped needs the
// range's merges named separately.
func (w *Workspace) MergeCommits(ctx context.Context, from, to string) ([]string, error) {
	out, err := run(ctx, w.Directory, "rev-list", "--merges", from+".."+to)
	if err != nil {
		return nil, err
	}
	var oids []string
	for _, line := range strings.Split(string(out), "\n") {
		if line == "" {
			continue
		}
		oid, ok := canonicalOID(line)
		if !ok {
			return nil, fmt.Errorf("git rev-list --merges: unexpected output %q", line)
		}
		oids = append(oids, oid)
	}
	return oids, nil
}

// CarriesCommitChange reports whether the tree at ref still carries the change
// commit makes: replaying the commit onto ref with a full three-way merge
// changes nothing.
//
// A patch the upstream base carries in its history may be absent from the
// tip's tree — upstream added the change and later reverted it — and a
// replay drops such a commit as previously applied, so the change would be
// lost from the published branch. This check is what tells that drop from one
// the tip still proves. Reverse-applying the commit's patch instead would
// decide the verdict by the patch's original context and mode expectations:
// an upstream edit beside the carried change would refuse a change the tip
// has, and a patch whose text applies while its mode silently does not would
// accept a change the tip lost. A three-way replay judges the change itself:
// a carried change merges to the tip's own tree, a reverted part — text or
// mode — replays and moves it. A replay that conflicts cannot prove the tip
// carries the change and reports false.
//
// An empty commit replays nothing and always reports true: dropping one
// cannot lose work. A check that could not run reports the error, never a guess.
func (w *Workspace) CarriesCommitChange(ctx context.Context, ref, commit string) (bool, error) {
	mergeBase, err := w.replayBaseFor(ctx, commit)
	if err != nil {
		return false, err
	}
	tipTree, err := w.treeOID(ctx, ref)
	if err != nil {
		return false, err
	}
	out, err := run(ctx, w.Directory, "merge-tree", "--write-tree", "--merge-base="+mergeBase, ref, commit)
	if err != nil {
		// merge-tree exits 1 on conflicts — the one verdict it renders
		// outside the tree comparison. Any other failure could not merge.
		if exitCode(err) == 1 {
			return false, nil
		}
		return false, err
	}
	replayed, ok := canonicalOID(firstLine(out))
	if !ok {
		return false, fmt.Errorf("git merge-tree: unexpected output %q", firstLine(out))
	}
	return replayed == tipTree, nil
}

// replayBaseFor returns the commit's parent for the three-way replay. A root
// commit has no parent, so it returns a synthetic commit whose tree is empty:
// merge-tree reads that commit's empty tree as the merge base, which merges the
// root's whole-tree addition exactly as the empty tree would. It must be a
// commit and not the bare empty-tree OID because git resolves --merge-base to
// a commit before git 2.44 and rejects a tree there.
func (w *Workspace) replayBaseFor(ctx context.Context, commit string) (string, error) {
	out, err := run(ctx, w.Directory, "rev-list", "--parents", "-n", "1", commit)
	if err != nil {
		return "", err
	}
	fields := strings.Fields(string(out))
	if len(fields) == 0 || fields[0] == "" {
		return "", fmt.Errorf("git rev-list: unexpected output %q", strings.TrimSpace(string(out)))
	}
	if len(fields) > 1 {
		_, parent := canonicalOID(fields[1])
		if !parent {
			return "", fmt.Errorf("git rev-list: unexpected parent %q", fields[1])
		}
		return fields[1], nil
	}
	// The empty tree answers in any hash algorithm; hard-coding SHA-1's would not.
	empty, err := run(ctx, w.Directory, "hash-object", "-t", "tree", "/dev/null")
	if err != nil {
		return "", err
	}
	emptyTree, ok := canonicalOID(strings.TrimSpace(string(empty)))
	if !ok {
		return "", fmt.Errorf("git hash-object: unexpected empty tree %q", strings.TrimSpace(string(empty)))
	}
	// commit-tree wraps the empty tree in a parentless commit so --merge-base
	// resolves on every supported git; the commit is left dangling and merged
	// only for this verdict.
	base, err := run(ctx, w.Directory, "commit-tree", emptyTree, "-m", "courier: empty merge base")
	if err != nil {
		return "", err
	}
	oid, ok := canonicalOID(strings.TrimSpace(string(base)))
	if !ok {
		return "", fmt.Errorf("git commit-tree: unexpected base commit %q", strings.TrimSpace(string(base)))
	}
	return oid, nil
}

// treeOID resolves a revision's tree.
func (w *Workspace) treeOID(ctx context.Context, rev string) (string, error) {
	out, err := run(ctx, w.Directory, "rev-parse", "--verify", "--quiet", rev+"^{tree}")
	if err != nil {
		return "", err
	}
	oid, ok := canonicalOID(strings.TrimSpace(string(out)))
	if !ok {
		return "", fmt.Errorf("git rev-parse: unexpected tree %q", strings.TrimSpace(string(out)))
	}
	return oid, nil
}

func firstLine(out []byte) string {
	line, _, _ := strings.Cut(string(out), "\n")
	return strings.TrimSpace(line)
}

// RebaseConflictError reports a rebase that stopped on conflicting paths. It
// is actionable for the mechanical resolver, not a setup failure.
type RebaseConflictError struct {
	Upstream string
	Paths    []string
}

func (e *RebaseConflictError) Error() string {
	return fmt.Sprintf("rebase onto %s stopped on conflicts in %d path(s): %s", e.Upstream, len(e.Paths), strings.Join(e.Paths, ", "))
}

// Rebase replays the current branch's commits onto upstreamRef, recording
// conflict markers in the base-side-inclusive diff3 style so the mechanical
// resolver can tell one-sided from two-sided edits. A stop on conflicts is
// returned as *RebaseConflictError; the rebase stays in progress so the
// resolver can classify the hunks. Anything else fails closed.
func (w *Workspace) Rebase(ctx context.Context, upstreamRef string) error {
	_, err := run(ctx, w.Directory, "-c", "merge.conflictstyle=diff3", "rebase", upstreamRef)
	if err == nil {
		return nil
	}
	paths, pathsErr := w.UnmergedPaths(ctx)
	if pathsErr != nil || len(paths) == 0 {
		return err
	}
	return &RebaseConflictError{Upstream: upstreamRef, Paths: paths}
}

// RebaseContinue resumes an in-progress rebase after the resolver staged its
// mechanical resolutions. The editor is pinned to true so the continue never
// opens one. A continue that stops again — the next replayed commit conflicts
// — is classified exactly like Rebase's stop: *RebaseConflictError with the
// unmerged paths, so the resolver's round loop can classify the new round
// instead of seeing an unattributable plain error. Anything else fails
// closed. upstreamRef names the rebase's upstream for the error record only.
func (w *Workspace) RebaseContinue(ctx context.Context, upstreamRef string) error {
	_, err := runWithEnv(ctx, w.Directory, []string{"GIT_EDITOR=true"}, "rebase", "--continue")
	if err == nil {
		return nil
	}
	paths, pathsErr := w.UnmergedPaths(ctx)
	if pathsErr != nil || len(paths) == 0 {
		return err
	}
	return &RebaseConflictError{Upstream: upstreamRef, Paths: paths}
}

// RebaseAbort stops an in-progress rebase and restores the branch to its
// pre-rebase state.
func (w *Workspace) RebaseAbort(ctx context.Context) error {
	_, err := run(ctx, w.Directory, "rebase", "--abort")
	return err
}

// LiteralPathspec renders a repository-relative path as a git pathspec that
// selects exactly that file. Git pathspec entries that begin with ':' are
// read as magic (exclusion, globs, and the rest), so a repository-controlled
// name whose first byte is ':' would change meaning instead of naming the
// file; the ":(top,literal)" form anchors at the repository top and treats
// the remainder as a literal path. Every path the repository itself
// produced — and only such a path — goes through this.
func LiteralPathspec(path string) string {
	return ":(top,literal)" + path
}

// Stage records a resolved path in the index so a scripted rebase continue
// can commit it. The path is a repository-controlled name, so it is passed
// as a literal anchored pathspec: a name whose first byte is ':' would
// otherwise activate pathspec magic instead of selecting exactly that file.
func (w *Workspace) Stage(ctx context.Context, path string) error {
	_, err := run(ctx, w.Directory, "add", "--", LiteralPathspec(path))
	return err
}

// RebaseInProgress reports whether a rebase is still pending (a rebase state
// directory exists). Unlike MergeInProgress it covers rebase state, which a
// mechanical resolver must clear before any publication.
func (w *Workspace) RebaseInProgress(ctx context.Context) (bool, error) {
	// Rebase state spans two possible state directories: the merge-style
	// rebase-merge and the apply-style rebase-apply.
	inProgress, err := w.gitPathExists(ctx, "rebase-merge")
	if err != nil || inProgress {
		return inProgress, err
	}
	return w.gitPathExists(ctx, "rebase-apply")
}

// gitPathExists reports whether a git state path exists. The --git-path
// answer is workspace-relative when git prints one, and the stat is a
// presence probe: a path that cannot be stated is simply absent.
func (w *Workspace) gitPathExists(ctx context.Context, name string) (bool, error) {
	out, err := run(ctx, w.Directory, "rev-parse", "--git-path", name)
	if err != nil {
		return false, err
	}
	gitPath := strings.TrimSpace(string(out))
	if !filepath.IsAbs(gitPath) {
		gitPath = filepath.Join(w.Directory, gitPath)
	}
	_, statErr := os.Stat(gitPath)
	return statErr == nil, nil
}

// CommitMessage builds the durable handoff message for a completed brief.
func CommitMessage(brief Brief) (string, error) {
	summary := strings.TrimSpace(brief.Summary)
	objective := strings.TrimSpace(brief.Objective)
	outcome := strings.TrimSpace(brief.Outcome)
	if summary == "" {
		summary = objective
	}
	if summary == "" {
		return "", errors.New("commit brief: objective is required")
	}
	var body []string
	if objective != "" && objective != summary {
		body = append(body, "Objective: "+objective)
	}
	if outcome != "" {
		body = append(body, "Outcome: "+outcome)
	}
	if len(body) == 0 {
		return summary, nil
	}
	return summary + "\n\n" + strings.Join(body, "\n"), nil
}

// CommitBrief stages all workspace changes and creates exactly one commit for
// the completed brief.  The returned SHA is the commit that should be pushed
// and recorded in the run checkpoint.
func (w *Workspace) CommitBrief(ctx context.Context, brief Brief) (string, error) {
	message, err := CommitMessage(brief)
	if err != nil {
		return "", err
	}
	if _, err := run(ctx, w.Directory, "add", "--all", "--", "."); err != nil {
		return "", err
	}
	if _, err := run(ctx, w.Directory, "diff", "--cached", "--quiet"); err == nil {
		return "", errors.New("commit brief: no changes to commit")
	} else {
		var commandErr *CommandError
		if !errors.As(err, &commandErr) || commandErr.ExitCode() != 1 {
			return "", err
		}
	}
	if _, err := run(ctx, w.Directory, "commit", "-m", message); err != nil {
		return "", err
	}
	sha, err := run(ctx, w.Directory, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(sha)), nil
}

// Push publishes the current work branch using an explicit refspec.
func (w *Workspace) Push(ctx context.Context) error {
	if err := validateRef(w.Branch, "branch"); err != nil {
		return err
	}
	_, err := run(ctx, w.Directory, "push", w.RemoteName, "HEAD:refs/heads/"+w.Branch)
	return err
}

// PushForceWithLease publishes the current work branch by rewriting its
// remote history, refusing the push unless the remote branch still carries
// expectedRemoteHead (#715). The lease is git's own compare-and-set: a
// concurrent writer that moved the remote branch between this process's last
// read and the push makes the push fail instead of silently discarding that
// writer's commits. Only an existing branch may be rewritten — the refspec
// targets refs/heads/<Branch>, never a new ref — and expectedRemoteHead must
// name the exact OID the caller observed, so an empty lease is refused rather
// than turning into an unconditional force push.
func (w *Workspace) PushForceWithLease(ctx context.Context, expectedRemoteHead string) error {
	if err := validateRef(w.Branch, "branch"); err != nil {
		return err
	}
	expectedRemoteHead = strings.TrimSpace(expectedRemoteHead)
	if expectedRemoteHead == "" {
		return errors.New("push: force-with-lease requires the expected remote head OID")
	}
	lease := "refs/heads/" + w.Branch + ":" + expectedRemoteHead
	_, err := run(ctx, w.Directory, "push",
		"--force-with-lease="+lease,
		w.RemoteName, "HEAD:refs/heads/"+w.Branch)
	return err
}

func validateRef(ref, label string) error {
	if strings.TrimSpace(ref) == "" {
		return fmt.Errorf("%s is required", label)
	}
	if strings.HasPrefix(ref, "-") {
		return fmt.Errorf("invalid %s %q", label, ref)
	}
	// check-ref-format is itself argumentized and catches all of git's ref
	// rules, including control characters and ambiguous sequences.
	if _, err := run(context.Background(), "", "check-ref-format", "--branch", ref); err != nil {
		return fmt.Errorf("invalid %s %q: %w", label, ref, err)
	}
	return nil
}
