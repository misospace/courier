package git

import (
	"context"
	"encoding/hex"
	"errors"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// Broker owns a private bare repository used to validate and publish worker
// bundles. Create it with NewBroker; its directory should be private to a run.
const (
	askpassScript    = "#!/bin/sh\ncase \"$1\" in *Username*) printf \"%s\\n\" \"$COURIER_GIT_USERNAME\" ;; *) printf \"%s\\n\" \"$COURIER_GIT_TOKEN\" ;; esac\n"
	askpassEnvPrefix = "GIT_ASKPASS="
	sshAskpassPrefix = "SSH_ASKPASS="
)

type Broker struct {
	directory string
}

// ErrPushLeaseRefused reports that a force-with-lease push was refused
// because the remote branch no longer carries the leased object ID. It is the
// only verdict this package reads out of git's own output; that output never
// leaves the package.
var ErrPushLeaseRefused = errors.New("git broker: push lease refused")

// NewBroker creates a private bare repository beneath parent. The caller owns
// its lifetime and should remove the returned broker directory when the run ends.
func NewBroker(ctx context.Context, parent string) (*Broker, error) {
	if strings.TrimSpace(parent) == "" {
		return nil, errors.New("git broker: parent directory is required")
	}
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return nil, errors.New("git broker: cannot create parent directory")
	}
	dir, err := os.MkdirTemp(parent, "git-broker-")
	if err != nil {
		return nil, errors.New("git broker: cannot create private repository")
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		_ = os.RemoveAll(dir)
		return nil, errors.New("git broker: cannot secure private repository")
	}
	if _, err := brokerGit(ctx, dir, "init", "--bare", "--quiet"); err != nil {
		_ = os.RemoveAll(dir)
		return nil, errors.New("git broker: cannot initialize private repository")
	}
	return &Broker{directory: dir}, nil
}

// Directory returns the private bare repository path, primarily for lifecycle
// management and tests. Do not expose it to model-controlled processes.
func (b *Broker) Directory() string {
	if b == nil {
		return ""
	}
	return b.directory
}

// ImportBundle imports the proposed commit from a git bundle and confirms it
// is a commit. expectedTip is the exact current remote commit; empty means the
// pinned branch was observed absent. For an existing branch, proposedOID must
// descend from expectedTip. OIDs may be SHA-1 or SHA-256 and are compared
// exactly after Git resolves them to full object IDs.
func (b *Broker) ImportBundle(ctx context.Context, bundlePath, proposedOID, expectedTip string) error {
	return b.importBundle(ctx, bundlePath, proposedOID, expectedTip, true)
}

// ImportBundleForLease imports the proposed commit from a git bundle for a
// leased publication. It validates the bundle path, the proposed OID, and the
// expected tip exactly like ImportBundle, but it does not require the
// proposed commit to descend from the expected tip: a rebase rewrites
// history, so the old tip may not be in the bundle at all. The expected tip
// must still name a canonical object ID when it is given, so the lease the
// caller publishes under is always an exact object identity.
func (b *Broker) ImportBundleForLease(ctx context.Context, bundlePath, proposedOID, expectedTip string) error {
	return b.importBundle(ctx, bundlePath, proposedOID, expectedTip, false)
}

func (b *Broker) importBundle(ctx context.Context, bundlePath, proposedOID, expectedTip string, requireFastForward bool) error {
	if b == nil || b.directory == "" {
		return errors.New("git broker: repository is unavailable")
	}
	bundlePath = filepath.Clean(strings.TrimSpace(bundlePath))
	if bundlePath == "." || !filepath.IsAbs(bundlePath) || hasControl(bundlePath) {
		return errors.New("git broker: bundle path must be an absolute local path")
	}
	bundleParent, err := filepath.EvalSymlinks(filepath.Dir(bundlePath))
	if err != nil {
		return errors.New("git broker: bundle path is unavailable")
	}
	bundlePath = filepath.Join(bundleParent, filepath.Base(bundlePath))
	bundleInfo, err := os.Lstat(bundlePath)
	if err != nil || !bundleInfo.Mode().IsRegular() {
		return errors.New("git broker: bundle must be a regular non-symlink file")
	}
	proposedOID, ok := canonicalOID(proposedOID)
	if !ok {
		return errors.New("git broker: invalid proposed commit OID")
	}
	if expectedTip != "" {
		var ok bool
		if expectedTip, ok = canonicalOID(expectedTip); !ok {
			return errors.New("git broker: invalid expected tip OID")
		}
	}
	scratch, err := os.MkdirTemp(filepath.Dir(b.directory), "git-bundle-check-")
	if err != nil {
		return errors.New("git broker: cannot create isolated bundle repository")
	}
	defer os.RemoveAll(scratch)
	if _, err := brokerGit(ctx, scratch, "init", "--bare", "--quiet"); err != nil {
		return errors.New("git broker: cannot initialize isolated bundle repository")
	}
	if _, err := brokerGit(ctx, scratch, "fetch", "--no-tags", "--", bundlePath, proposedOID); err != nil {
		return errors.New("git broker: bundle import failed")
	}
	proposed, err := resolveCommitIn(ctx, scratch, proposedOID)
	if err != nil {
		return errors.New("git broker: proposed OID is not in the bundle")
	}
	if requireFastForward && expectedTip != "" {
		expected, err := resolveCommitIn(ctx, scratch, expectedTip)
		if err != nil {
			return errors.New("git broker: expected tip is unavailable in the bundle")
		}
		if _, err := brokerGit(ctx, scratch, "merge-base", "--is-ancestor", expected, proposed); err != nil {
			return errors.New("git broker: proposed commit is not a fast-forward of expected tip")
		}
	}
	if _, err := brokerGit(ctx, b.directory, "fetch", "--no-tags", "--", scratch, proposed); err != nil {
		return errors.New("git broker: cannot retain validated commit")
	}
	return nil
}

// IsAncestor reports whether ancestor is an ancestor of descendant among
// commits already imported into the broker's private repository.
func (b *Broker) IsAncestor(ctx context.Context, ancestor, descendant string) (bool, error) {
	if b == nil || b.directory == "" {
		return false, errors.New("git broker: repository is unavailable")
	}
	ancestor, ok := canonicalOID(ancestor)
	if !ok {
		return false, errors.New("git broker: invalid ancestor object ID")
	}
	descendant, ok = canonicalOID(descendant)
	if !ok {
		return false, errors.New("git broker: invalid descendant object ID")
	}
	ancestorCommit, err := b.resolveCommit(ctx, ancestor)
	if err != nil {
		return false, errors.New("git broker: ancestor is not an imported commit")
	}
	descendantCommit, err := b.resolveCommit(ctx, descendant)
	if err != nil {
		return false, errors.New("git broker: descendant is not an imported commit")
	}
	err = brokerGitExit(ctx, b.directory, "merge-base", "--is-ancestor", ancestorCommit, descendantCommit)
	if err == nil {
		return true, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		return false, nil
	}
	return false, errors.New("git broker: ancestry check failed")
}

// Push publishes an imported commit to exactly the supplied pinned remote URL
// and branch ref. It uses a normal, non-force push; server-side fast-forward
// checks remain authoritative if the remote changes after observation.
func (b *Broker) Push(ctx context.Context, remoteURL, ref, proposedOID string) error {
	return b.push(ctx, remoteURL, ref, proposedOID, "", "")
}

// PushWithCredentials uses a private askpass helper. Credentials are supplied
// only through the child environment and never through argv, URL, or errors.
func (b *Broker) PushWithCredentials(ctx context.Context, remoteURL, ref, proposedOID, username, token string) error {
	return b.push(ctx, remoteURL, ref, proposedOID, username, token)
}

// DeleteRef deletes one branch ref from the remote. The ref is validated
// exactly as a push destination; no local object is required.
func (b *Broker) DeleteRef(ctx context.Context, remoteURL, ref string) error {
	return b.deleteRef(ctx, remoteURL, ref, "", "")
}

func (b *Broker) DeleteRefWithCredentials(ctx context.Context, remoteURL, ref, username, token string) error {
	return b.deleteRef(ctx, remoteURL, ref, username, token)
}

func (b *Broker) deleteRef(ctx context.Context, remoteURL, ref, username, token string) error {
	if b == nil || b.directory == "" {
		return errors.New("git broker: repository is unavailable")
	}
	if err := validateBrokerURL(remoteURL); err != nil {
		return err
	}
	if err := validateRef(ref, "branch"); err != nil {
		return errors.New("git broker: invalid destination ref")
	}
	if username != "" || token != "" {
		if username == "" || token == "" || hasControl(username) || hasControl(token) {
			return errors.New("git broker: invalid transport credentials")
		}
		askpass, err := writeAskpassHelper(filepath.Dir(b.directory))
		if err != nil {
			return errors.New("git broker: cannot initialize credential helper")
		}
		defer os.Remove(askpass)
		env := []string{
			askpassEnvPrefix + askpass,
			sshAskpassPrefix + askpass,
			"COURIER_GIT_USERNAME=" + username,
			"COURIER_GIT_TOKEN=" + token,
		}
		if _, err := brokerGitRun(ctx, b.directory, env, "-c", "protocol.ext.allow=never", "push", "--porcelain", "--delete", "--", remoteURL, ref); err != nil {
			return errors.New("git broker: ref deletion failed")
		}
		return nil
	}
	if _, err := brokerGit(ctx, b.directory, "-c", "protocol.ext.allow=never", "push", "--porcelain", "--delete", "--", remoteURL, ref); err != nil {
		return errors.New("git broker: ref deletion failed")
	}
	return nil
}

func (b *Broker) push(ctx context.Context, remoteURL, ref, proposedOID, username, token string) error {
	if b == nil || b.directory == "" {
		return errors.New("git broker: repository is unavailable")
	}
	if err := validateBrokerURL(remoteURL); err != nil {
		return err
	}
	if err := validateRef(ref, "branch"); err != nil {
		return errors.New("git broker: invalid destination ref")
	}
	proposedOID, ok := canonicalOID(proposedOID)
	if !ok {
		return errors.New("git broker: invalid proposed commit OID")
	}
	commit, err := b.resolveCommit(ctx, proposedOID)
	if err != nil {
		return errors.New("git broker: proposed OID is not an imported commit")
	}
	refspec := commit + ":refs/heads/" + ref
	if username != "" || token != "" {
		if username == "" || token == "" || hasControl(username) || hasControl(token) {
			return errors.New("git broker: invalid transport credentials")
		}
		askpass, err := writeAskpassHelper(filepath.Dir(b.directory))
		if err != nil {
			return errors.New("git broker: cannot initialize credential helper")
		}
		defer os.Remove(askpass)
		env := []string{
			askpassEnvPrefix + askpass,
			sshAskpassPrefix + askpass,
			"COURIER_GIT_USERNAME=" + username,
			"COURIER_GIT_TOKEN=" + token,
		}
		if _, err := brokerGitRun(ctx, b.directory, env, "-c", "protocol.ext.allow=never", "push", "--porcelain", "--", remoteURL, refspec); err != nil {
			return errors.New("git broker: push failed")
		}
		return nil
	}
	if _, err := brokerGit(ctx, b.directory, "-c", "protocol.ext.allow=never", "push", "--porcelain", "--", remoteURL, refspec); err != nil {
		return errors.New("git broker: push failed")
	}
	return nil
}

// PushWithLease publishes an imported commit by rewriting the remote branch
// history, refusing the push unless the remote branch still carries
// leaseOID. The lease is git's own compare-and-set: a concurrent writer that
// moved the branch between the caller's last read and the push makes the
// push fail instead of discarding that writer's commits. Only an existing
// branch may be rewritten — the refspec targets refs/heads/<ref>, never a new
// ref — and the lease must name the exact object ID the caller observed, so
// an empty lease is refused rather than turning into an unconditional force
// push.
//
// A refused lease answers ErrPushLeaseRefused and every other failure
// answers the same generic refusal: git's output decides the class and never
// leaves this package.
func (b *Broker) PushWithLease(ctx context.Context, remoteURL, ref, proposedOID, leaseOID, username, token string) error {
	if b == nil || b.directory == "" {
		return errors.New("git broker: repository is unavailable")
	}
	if err := validateBrokerURL(remoteURL); err != nil {
		return err
	}
	if err := validateRef(ref, "branch"); err != nil {
		return errors.New("git broker: invalid destination ref")
	}
	proposedOID, ok := canonicalOID(proposedOID)
	if !ok {
		return errors.New("git broker: invalid proposed commit OID")
	}
	leaseOID, ok = canonicalOID(leaseOID)
	if !ok {
		return errors.New("git broker: invalid lease object ID")
	}
	commit, err := b.resolveCommit(ctx, proposedOID)
	if err != nil {
		return errors.New("git broker: proposed OID is not an imported commit")
	}
	refspec := commit + ":refs/heads/" + ref
	args := []string{"-c", "protocol.ext.allow=never", "push", "--force-with-lease=refs/heads/" + ref + ":" + leaseOID, "--porcelain", "--", remoteURL, refspec}
	if username != "" || token != "" {
		if username == "" || token == "" || hasControl(username) || hasControl(token) {
			return errors.New("git broker: invalid transport credentials")
		}
		askpass, err := writeAskpassHelper(filepath.Dir(b.directory))
		if err != nil {
			return errors.New("git broker: cannot initialize credential helper")
		}
		defer os.Remove(askpass)
		env := []string{
			askpassEnvPrefix + askpass,
			sshAskpassPrefix + askpass,
			"COURIER_GIT_USERNAME=" + username,
			"COURIER_GIT_TOKEN=" + token,
		}
		if err := leasePushGit(ctx, b.directory, env, args...); err != nil {
			return classifyPushFailure(err)
		}
		return nil
	}
	if err := leasePushGit(ctx, b.directory, nil, args...); err != nil {
		return classifyPushFailure(err)
	}
	return nil
}

// leasePushGit runs the leased push with the hardened environment and keeps
// both of git's output streams attached to the failure.
//
// The shared hardened runner drops git's stdout when the command fails, and
// git reports a refused push on stdout in porcelain mode, so the leased push
// keeps both streams for the refusal class. Neither stream is ever returned
// to the caller.
func leasePushGit(ctx context.Context, directory string, env []string, args ...string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = directory
	cmd.Env = append(hardenedEnv(directory), env...)
	var stdout, stderr boundedBuffer
	stdout.limit = maxStdoutBytes
	stdout.onOverflow = cancel
	stderr.limit = maxStderrBytes
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return &CommandError{Args: append([]string(nil), args...), Err: err}
	}
	if err := cmd.Wait(); err != nil {
		if stdout.overflow {
			return errOutputTooLarge
		}
		return &CommandError{Args: append([]string(nil), args...), Err: err, Stderr: strings.TrimSpace(stderr.String() + "\n" + stdout.String()), started: true}
	}
	if stdout.overflow {
		return errOutputTooLarge
	}
	return nil
}

// leaseRefusalMarkers are the phrasings git uses when a force-with-lease
// push is refused because the remote branch moved.
var leaseRefusalMarkers = []string{"stale info", "cannot lock ref", "fetch first", "behind its remote counterpart"}

// leaseRefused reports whether git's output describes a refused lease.
func leaseRefused(output string) bool {
	lowered := strings.ToLower(output)
	for _, marker := range leaseRefusalMarkers {
		if strings.Contains(lowered, marker) {
			return true
		}
	}
	return false
}

// classifyPushFailure turns a failed push into one of the two answers the
// broker states: a refused lease, or a generic failure.
func classifyPushFailure(err error) error {
	var commandErr *CommandError
	if errors.As(err, &commandErr) && leaseRefused(commandErr.Stderr) {
		return ErrPushLeaseRefused
	}
	return errors.New("git broker: push failed")
}

// Observe returns the live advertised OID for the exact branch ref. exists is
// false only when the remote does not advertise the ref.
func (b *Broker) Observe(ctx context.Context, remoteURL, ref string) (oid string, exists bool, err error) {
	if err := validateBrokerURL(remoteURL); err != nil {
		return "", false, err
	}
	if err := validateRef(ref, "branch"); err != nil {
		return "", false, errors.New("git broker: invalid observation ref")
	}
	out, runErr := brokerGit(ctx, "", "-c", "protocol.ext.allow=never", "ls-remote", "--heads", "--", remoteURL, "refs/heads/"+ref)
	if runErr != nil {
		return "", false, errors.New("git broker: remote observation failed")
	}
	line := strings.TrimSpace(string(out))
	if line == "" {
		return "", false, nil
	}
	fields := strings.Fields(line)
	if len(fields) != 2 || fields[1] != "refs/heads/"+ref || validOID(fields[0]) != nil {
		return "", false, errors.New("git broker: invalid remote observation")
	}
	return strings.ToLower(fields[0]), true, nil
}

func (b *Broker) resolveCommit(ctx context.Context, oid string) (string, error) {
	return resolveCommitIn(ctx, b.directory, oid)
}

func resolveCommitIn(ctx context.Context, directory, oid string) (string, error) {
	oid, ok := canonicalOID(oid)
	if !ok {
		return "", errInvalid
	}
	out, err := brokerGit(ctx, directory, "rev-parse", "--verify", oid+"^{commit}")
	if err != nil {
		return "", err
	}
	resolved := strings.TrimSpace(string(out))
	if validOID(resolved) != nil {
		return "", errors.New("invalid resolved OID")
	}
	return strings.ToLower(resolved), nil
}

func brokerGit(ctx context.Context, directory string, args ...string) ([]byte, error) {
	return brokerGitRun(ctx, directory, nil, args...)
}

// brokerGitRun accepts only internally assembled Git arguments. Callers validate
// every remote URL, ref, and object ID before constructing args; no request text
// or model-controlled string may be passed through this variadic boundary.
func brokerGitRun(ctx context.Context, directory string, env []string, args ...string) ([]byte, error) {
	stdout, _, err := hardened(ctx, directory, env, args)
	if err != nil {
		// Never propagate Git's stderr: transports routinely echo credentialed URLs.
		return nil, errors.New("git command failed")
	}
	return stdout, nil
}

func brokerGitExit(ctx context.Context, directory string, args ...string) error {
	return HardenedExit(ctx, directory, args...)
}

func writeAskpassHelper(parent string) (string, error) {
	file, err := os.CreateTemp(parent, "git-askpass-")
	if err != nil {
		return "", err
	}
	name := file.Name()
	if _, err := file.WriteString(askpassScript); err != nil {
		_ = file.Close()
		_ = os.Remove(name)
		return "", err
	}
	if err := file.Chmod(0o700); err != nil {
		_ = file.Close()
		_ = os.Remove(name)
		return "", err
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(name)
		return "", err
	}
	return name, nil
}

func validOID(oid string) error {
	if _, ok := canonicalOID(oid); !ok {
		return errInvalid
	}
	return nil
}

var errInvalid = errors.New("invalid object ID")

// canonicalOID normalizes a claimed object ID to the exact form used in git
// arguments, reporting invalid input. The returned string is constructed
// byte-by-byte from verified hex bytes only: it is the single choke point
// that stands between any remote- or request-claimed OID and a git argv
// element, so an argv value can never carry option syntax, separators, or
// any non-hex byte.
func canonicalOID(oid string) (string, bool) {
	if (len(oid) != 40 && len(oid) != 64) || strings.TrimSpace(oid) != oid {
		return "", false
	}
	decoded, err := hex.DecodeString(oid)
	if err != nil || len(decoded)*2 != len(oid) {
		return "", false
	}
	encoded := strings.ToLower(hex.EncodeToString(decoded))
	var built strings.Builder
	built.Grow(len(encoded))
	for i := 0; i < len(encoded); i++ {
		c := encoded[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return "", false
		}
		built.WriteByte(c)
	}
	return built.String(), true
}

func hasControl(value string) bool {
	for _, r := range value {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func validateBrokerURL(raw string) error {
	if raw == "" || strings.TrimSpace(raw) != raw || hasControl(raw) || strings.HasPrefix(raw, "-") {
		return errors.New("git broker: invalid remote URL")
	}
	if filepath.IsAbs(raw) {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("git broker: invalid remote URL")
	}
	switch u.Scheme {
	case "https", "ssh":
		if u.Host == "" || strings.Contains(u.Host, "@") {
			return errors.New("git broker: invalid remote URL")
		}
	case "file":
		if u.Host != "" && u.Host != "localhost" || !filepath.IsAbs(u.Path) {
			return errors.New("git broker: invalid remote URL")
		}
	default:
		return errors.New("git broker: unsupported remote URL")
	}
	return nil
}

// ValidOID reports whether an object ID is syntactically valid (40 or 64
// lowercase-or-uppercase hex digits).
func ValidOID(oid string) bool { return validOID(oid) == nil }
