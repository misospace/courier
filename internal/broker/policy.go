package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/misospace/courier/internal/forge"
	couriergit "github.com/misospace/courier/internal/git"
)

// Mode identifies the trusted admission path that resolved a publication policy.
type Mode string

const (
	ModeResolveIssue Mode = "resolve-issue"
	ModeFixPR        Mode = "fix-pr"
	// ModeContribute publishes a contribution from an approved fork: the
	// base repository is read-only, every push goes only to the distinct
	// work (head) repository, and the pull request opens from the fork
	// head into the base.
	ModeContribute Mode = "contribute"
	// ModeRebase rewrites an existing pull request's branch onto its live
	// base. The rewrite is published under an explicit lease, never as an
	// ordinary push: the ordinary publication path is fast-forward only.
	ModeRebase Mode = "rebase"
)

// ErrLeaseMoved reports that the leased work tip no longer carries the object
// ID the caller observed, so the lease the caller holds is stale.
var ErrLeaseMoved = errors.New("broker: lease moved")

// ErrLeaseNotAuthorized reports that the pinned pull request did not
// authorize the leased publication.
var ErrLeaseNotAuthorized = errors.New("broker: lease not authorized")

// maxCommentBodyBytes bounds one trusted pull request comment body.
const maxCommentBodyBytes = 16 << 10

// Policy is a resolved, run-UID-bound publication policy. Treat it as immutable
// after passing it to NewPolicyEngine; the engine takes its own value copy.
type Policy struct {
	RunUID              string
	Mode                Mode
	Provider            string
	BaseRepo            string
	BaseRef             string
	BaseOID             string
	WorkRepo            string
	WorkRef             string
	WorkInitiallyAbsent bool
	WorkAnchorOID       string
	PRNumber            int
	HeadAnchorOID       string
	// SourceIssue is the trusted source-side issue identity for
	// resolve-issue runs. It is resolved at admission from the
	// immutable CoderRun spec, never from a model input, and the
	// engine refuses a resolve-issue create whose PR body does not
	// carry a closing reference to this exact identity. fix-pr
	// runs leave it zero because the existing PR's identity is
	// already pinned through PRNumber and HeadAnchorOID.
	SourceIssue SourceIssue
	// AllowClosingLinkage records an explicit admission-time policy choice
	// that permits a contribute-mode pull request body to carry closing
	// keywords ("Fixes #N"). Contribute bodies default to non-closing
	// wording ("Refs #N" or a plain issue URL); the flag is set only by
	// trusted admission into the publication policy, never inferred from
	// goal text or model output, and requires a trusted source-issue
	// identity. resolve-issue linkage is always closing and fix-pr carries
	// no body-linkage contract, so the flag is meaningful only for
	// contribute.
	AllowClosingLinkage bool
	// Criteria is the acceptance-criterion set pinned at admission
	// (#249/#280), reconstructed from the persisted publication policy and
	// verified by digest at binding. A zero CriterionSet means no set was
	// pinned (fix-pr runs, policies admitted before the criterion
	// contract); an empty pinned set is carried as a set with no criteria
	// and a digest. Carriage is the identification boundary's whole job:
	// enforcing the set at a publication boundary is #281 (native) and
	// #282 (legacy handoff).
	Criteria CriterionSet
}

// StagedRef is the run-scoped branch on the work repository that durably
// holds staged-but-unpublished work. It is never the pinned work ref and
// never a pull request head; publishing is the only act that moves the work
// ref. Empty when the run UID is not staging-safe.
func (p Policy) StagedRef() string {
	if !stagingSafe(p.RunUID) {
		return ""
	}
	return "courier/staged/" + p.RunUID
}

func stagingSafe(value string) bool {
	if value == "" || strings.HasPrefix(value, "-") || strings.HasSuffix(value, ".") || strings.HasSuffix(value, ".lock") || strings.Contains(value, "..") || strings.Contains(value, "/") {
		return false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			continue
		}
		return false
	}
	return true
}

// RepositoryState is a complete live observation. Unknown protection or write
// permission is represented by Known=false and is always denied.
type RepositoryState struct {
	Repo            string
	Ref             string
	Exists          bool
	OID             string
	Default         bool
	Protected       bool
	ProtectionKnown bool
	Writable        bool
	WriteKnown      bool
}

// PullRequestState carries full identities; branch names alone are insufficient.
type PullRequestState struct {
	Number   int
	State    string
	BaseRepo string
	BaseRef  string
	BaseOID  string
	HeadRepo string
	HeadRef  string
	HeadOID  string
	Title    string
	Body     string
	Draft    bool
}

// Observer is the typed, authoritative forge read surface required for safe publication.
type Observer interface {
	Repository(context.Context, string, string) (RepositoryState, error)
	PullRequest(context.Context, int) (PullRequestState, error)
	FindPullRequest(context.Context, string, string) ([]PullRequestState, error)
	CreatePullRequest(context.Context, CreatePullRequest) (int, error)
	UpdatePullRequest(context.Context, int, UpdatePullRequest) error
	CommentPullRequest(context.Context, int, string) error
	ListComments(context.Context, int) ([]forge.Comment, error)
}

// Pusher deliberately exposes only normal non-force publication to one explicit ref.
type Pusher interface {
	IsAncestor(context.Context, string, string, string) (bool, error)
	Push(context.Context, string, string, string) error
}

// LeasePusher publishes one rewritten commit under an explicit lease. It is a
// separate capability from Pusher: a transport that cannot publish under a
// lease must never be trusted with one.
type LeasePusher interface {
	PushLease(ctx context.Context, repo, ref, oid, leaseOID string) error
}

// StagedWorkPusher is the optional pusher capability that durably stages
// unpublished work on the run's staging ref — a branch on the work repository
// that is never the pinned work ref or a pull request head. A pusher without
// it cannot stage; staging fails closed rather than falling back to a
// broker-local-only copy.
type StagedWorkPusher interface {
	PushStaged(context.Context, string, string, string) error
	DeleteStaged(context.Context, string, string) error
}

type CreatePullRequest struct {
	BaseRepo, BaseRef, HeadRepo, HeadRef, Title, Body string
	Draft                                             bool
}

type UpdatePullRequest struct {
	Title, Body string
	Draft       *bool
}

type PublicationRequest struct {
	RunUID          string
	ExpectedWorkOID string // empty only when the pinned resolve-issue ref was absent
	ProposedOID     string
}

type PublicationResult struct {
	OID              string
	AlreadyPublished bool
}

type PolicyEngine struct {
	mu          sync.Mutex
	policy      Policy
	observer    Observer
	pusher      Pusher
	snapshotter Snapshotter
	// confirmed is the single exact tip confirmed by this process. It is not
	// durable evidence: after restart, only the admission anchor is trusted.
	confirmed string
	// attempted is the exact tip whose push this process issued when the
	// mandatory post-push observation failed transiently. It is strictly weaker
	// than confirmed: the push was fully preflighted, but its postflight never
	// completed, so it is re-entry trust only — it lets the retry the retryable
	// answer enables re-observe the tip and re-run the mandatory postflight
	// instead of landing on a definite denial. It is NOT completed authorization:
	// only a completed postflight (Publish's fast path re-validating live-base
	// ancestry, or the push postflight) promotes it to confirmed. Consumers that
	// gate a forge write on completed authorization require confirmed, not this.
	// At most one of confirmed and attempted is set.
	attempted string
}

// runTip is the tip this process may re-enter publication for: the last
// observed confirmation, or a push whose mandatory postflight never completed.
// Callers must hold e.mu. Only confirmed is completed authorization; consumers
// that enforce a mandatory postflight-equivalent check must pass confirmed, not
// runTip, as the evidence they trust.
func (e *PolicyEngine) runTip() string {
	if e.attempted != "" {
		return e.attempted
	}
	return e.confirmed
}

// NewPolicyEngine fails closed when any required provider capability is absent.
// The snapshotter is optional at construction; a snapshot request without one
// fails closed at request time.
func NewPolicyEngine(policy Policy, observer Observer, pusher Pusher) (*PolicyEngine, error) {
	return newPolicyEngine(policy, observer, pusher, nil)
}

// NewPolicyEngineWithSnapshotter wires the seed-snapshot capability beside
// the publication engine.
func NewPolicyEngineWithSnapshotter(policy Policy, observer Observer, pusher Pusher, snapshotter Snapshotter) (*PolicyEngine, error) {
	if snapshotter == nil {
		return nil, errors.New("publication policy: snapshotter is required")
	}
	return newPolicyEngine(policy, observer, pusher, snapshotter)
}

func newPolicyEngine(policy Policy, observer Observer, pusher Pusher, snapshotter Snapshotter) (*PolicyEngine, error) {
	if observer == nil || pusher == nil {
		return nil, errors.New("publication policy: observer and normal pusher capabilities are required")
	}
	if err := validatePolicy(policy); err != nil {
		return nil, err
	}
	return &PolicyEngine{policy: policy, observer: observer, pusher: pusher, snapshotter: snapshotter}, nil
}

func validatePolicy(p Policy) error {
	if p.RunUID == "" || p.Provider == "" || p.BaseRepo == "" || p.BaseRef == "" || p.BaseOID == "" || p.WorkRepo == "" || p.WorkRef == "" {
		return errors.New("publication policy: run UID, provider, repositories, refs, and base OID are required")
	}
	if p.BaseRepo == p.WorkRepo && p.BaseRef == p.WorkRef {
		return errors.New("publication policy: base ref cannot also be the publication destination")
	}
	switch p.Mode {
	case ModeResolveIssue:
		if p.PRNumber != 0 || p.HeadAnchorOID != "" || (!p.WorkInitiallyAbsent && p.WorkAnchorOID == "") {
			return errors.New("publication policy: invalid resolve-issue anchors")
		}
		// A resolve-issue create must enforce authoritative
		// source-issue linkage. Without SourceIssue the engine
		// cannot prove the PR body references the same issue the
		// operator admitted; admission refusing to set it is a
		// configuration error, not a model-error recovery path.
		if p.SourceIssue.IsZero() {
			return errors.New("publication policy: resolve-issue requires a trusted source-issue identity for PR linkage")
		}
		if p.SourceIssue.Number <= 0 {
			return errors.New("publication policy: resolve-issue source-issue number must be positive")
		}
		if p.SourceIssue.Canonical() != p.BaseRepo {
			return fmt.Errorf("publication policy: resolve-issue source-issue repository %q does not match base repository %q", p.SourceIssue.Canonical(), p.BaseRepo)
		}
		// Criterion pin integrity at the engine boundary, mirroring the
		// binding: a carried set is either fully zero (unpinned, or
		// admitted before the contract) or a digest-carrying pin naming
		// exactly this policy's trusted source issue. A half-set must
		// never reach a publication boundary.
		if p.Criteria.IsPinned() {
			if p.Criteria.Issue.IsZero() || p.Criteria.Issue != p.SourceIssue {
				return errors.New("publication policy: pinned criterion set does not name the policy's trusted source issue")
			}
		} else if !p.Criteria.Issue.IsZero() || len(p.Criteria.Criteria) > 0 {
			return errors.New("publication policy: criterion set carries an identity or rows without a set digest")
		}
	case ModeFixPR:
		if p.PRNumber <= 0 || p.HeadAnchorOID == "" || p.WorkInitiallyAbsent || p.WorkAnchorOID != p.HeadAnchorOID {
			return errors.New("publication policy: fix-pr requires an exact PR head anchor")
		}
		if p.Criteria.IsPinned() || !p.Criteria.Issue.IsZero() || len(p.Criteria.Criteria) > 0 {
			return errors.New("publication policy: fix-pr policies carry no criterion contract")
		}
	case ModeRebase:
		// A rebase publishes under a lease against the pinned pull request's
		// head, so it pins the same anchors a fix-pr policy pins.
		if p.PRNumber <= 0 || p.HeadAnchorOID == "" || p.WorkInitiallyAbsent || p.WorkAnchorOID != p.HeadAnchorOID {
			return errors.New("publication policy: rebase requires an exact PR head anchor")
		}
		if p.Criteria.IsPinned() || !p.Criteria.Issue.IsZero() || len(p.Criteria.Criteria) > 0 {
			return errors.New("publication policy: rebase policies carry no criterion contract")
		}
	case ModeContribute:
		if p.PRNumber != 0 || p.HeadAnchorOID != "" {
			return errors.New("publication policy: contribute carries fix-pr anchors")
		}
		// The structural fork invariant: a contribute policy pushes only to
		// the work repository, so a contribute policy whose work repository
		// is the base would make the base writable at this boundary.
		// Admission requires an approved fork; the engine refuses to model
		// anything else.
		if p.WorkRepo == p.BaseRepo {
			return errors.New("publication policy: contribute requires a head repository distinct from the base")
		}
		if p.WorkInitiallyAbsent && p.WorkAnchorOID != "" || !p.WorkInitiallyAbsent && p.WorkAnchorOID == "" {
			return errors.New("publication policy: contribute has inconsistent initial work tip")
		}
		// Upstream issue context is optional for a contribution, but when
		// present it must be a coherent identity on the base repository:
		// it is the only identity a linkage reference may name.
		if !p.SourceIssue.IsZero() {
			if p.SourceIssue.Number <= 0 {
				return errors.New("publication policy: contribute source-issue number must be positive")
			}
			if p.SourceIssue.Canonical() != p.BaseRepo {
				return fmt.Errorf("publication policy: contribute source-issue repository %q does not match base repository %q", p.SourceIssue.Canonical(), p.BaseRepo)
			}
		}
		// Closing wording gates on a trusted identity: without one there is
		// nothing a "Fixes #N" reference could provably name, so an
		// admission that sets the gate without one is a configuration
		// error, not a publication path.
		if p.AllowClosingLinkage && p.SourceIssue.IsZero() {
			return errors.New("publication policy: closing linkage requires a trusted source-issue identity")
		}
		// The criterion pin integrity rule is the resolve-issue rule: a
		// contribution with pinned criteria pins them against its optional
		// upstream issue identity, and a half-set never reaches a
		// publication boundary.
		if p.Criteria.IsPinned() {
			if p.SourceIssue.IsZero() || p.Criteria.Issue != p.SourceIssue {
				return errors.New("publication policy: pinned criterion set does not name the policy's trusted source issue")
			}
		} else if !p.Criteria.Issue.IsZero() || len(p.Criteria.Criteria) > 0 {
			return errors.New("publication policy: criterion set carries an identity or rows without a set digest")
		}
	default:
		return fmt.Errorf("publication policy: unsupported mode %q", p.Mode)
	}
	return nil
}

// Publish performs fresh preflight, one ordinary push, and mandatory postflight.
// The push's own success/failure report never decides the outcome: an uncertain
// push is confirmed idempotently only when the live ref equals this exact
// proposed OID and every policy check still passes, and rejected otherwise.
func (e *PolicyEngine) Publish(ctx context.Context, req PublicationRequest) (PublicationResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.policy
	if req.RunUID == "" || req.RunUID != p.RunUID {
		return PublicationResult{}, errors.New("publication denied: run UID does not match bound policy")
	}
	if p.Mode == ModeRebase {
		return PublicationResult{}, errors.New("publication denied: rebase requires leased publication")
	}
	if req.ProposedOID == "" || req.ExpectedWorkOID == "" && !p.WorkInitiallyAbsent {
		return PublicationResult{}, errors.New("publication denied: proposed OID and expected work tip are required")
	}
	base, work, pr, err := e.observe(ctx)
	if err != nil {
		return PublicationResult{}, err
	}
	if err = e.checkBase(base); err != nil {
		return PublicationResult{}, err
	}
	if err = e.checkDestination(work); err != nil {
		return PublicationResult{}, err
	}
	if err = e.checkPR(pr, work.OID, e.runTip()); err != nil {
		return PublicationResult{}, err
	}

	if work.Exists {
		trusted := e.runTip() == work.OID
		anchor := p.WorkAnchorOID
		if p.Mode == ModeFixPR {
			anchor = p.HeadAnchorOID
		}
		if !trusted && work.OID != anchor {
			return PublicationResult{}, errors.New("publication denied: live work tip is not an admitted or previously confirmed run tip")
		}
	}
	if work.Exists && work.OID == req.ProposedOID {
		// A live OID alone cannot establish run ownership after a restart. Only
		// this process's own publication attempt — an observed confirmation, or
		// a push whose postflight never completed — may make it idempotent, and
		// only after the mandatory postflight is re-run against the world just
		// observed. An attempted tip's postflight was interrupted, so a base that
		// advanced off the pushed tip must not be blessed by the already-live
		// shortcut: revalidate live-base ancestry before it becomes confirmed.
		if e.runTip() != work.OID {
			return PublicationResult{}, errors.New("publication denied: exact live proposal lacks trusted run evidence")
		}
		if pr != nil && pr.HeadOID != work.OID {
			return PublicationResult{}, errors.New("publication denied: pull request head differs from live work tip")
		}
		if !p.WorkInitiallyAbsent && work.OID == p.WorkAnchorOID {
			return PublicationResult{}, errors.New("publication denied: proposed OID is the admitted anchor, not a new publication")
		}
		included, err := e.pusher.IsAncestor(ctx, p.BaseRepo, base.OID, req.ProposedOID)
		if err != nil {
			return PublicationResult{}, &providerFailure{message: "live base ancestry check failed", cause: err}
		}
		if !included {
			return PublicationResult{}, errors.New("publication denied: live base tip is no longer an ancestor of the live proposal")
		}
		e.confirmed, e.attempted = work.OID, ""
		return PublicationResult{OID: req.ProposedOID, AlreadyPublished: true}, nil
	}
	if req.ExpectedWorkOID == "" {
		if !p.WorkInitiallyAbsent || work.Exists {
			return PublicationResult{}, errors.New("publication denied: pinned work ref is no longer absent")
		}
	} else if !work.Exists || work.OID != req.ExpectedWorkOID {
		return PublicationResult{}, errors.New("publication denied: live work tip differs from expected tip")
	}
	// A moved base is safe only when the proposed integration already includes
	// its current tip; policy identity remains pinned to the admitted ref.
	baseIncluded, err := e.pusher.IsAncestor(ctx, p.BaseRepo, base.OID, req.ProposedOID)
	if err != nil {
		return PublicationResult{}, &providerFailure{message: "live base ancestry check failed", cause: err}
	}
	if !baseIncluded {
		return PublicationResult{}, errors.New("publication denied: proposed commit does not include the live base tip")
	}
	ancestor := req.ExpectedWorkOID
	if ancestor == "" {
		ancestor = p.BaseOID
	}
	ok, err := e.pusher.IsAncestor(ctx, p.WorkRepo, ancestor, req.ProposedOID)
	if err != nil {
		return PublicationResult{}, &providerFailure{message: "fast-forward ancestry check failed", cause: err}
	}
	if !ok {
		return PublicationResult{}, errors.New("publication denied: proposed commit is not a fast-forward")
	}

	// A failed postflight must not leave an older in-process confirmation usable
	// as evidence for the newly observed world.
	e.confirmed, e.attempted = "", ""
	pushErr := e.pusher.Push(ctx, p.WorkRepo, p.WorkRef, req.ProposedOID)
	// Re-read everything whether push returned success, failure, or uncertainty.
	base, work, pr, observeErr := e.observe(ctx)
	if observeErr != nil {
		// Nothing of the world was observed, so this attempt is the only
		// evidence its own tip can have. Keeping it is what lets the retry the
		// retryable answer enables confirm idempotently; a definite
		// observation failure answers a definite denial and keeps nothing.
		// Fail-closed by design: the confirmation cleared before the push is
		// not restored, so an uncertain push costs a prior confirmed tip its
		// re-entry evidence. Recovering it would need durable state this
		// engine deliberately does not keep.
		if forge.IsTransientAvailability(observeErr) {
			e.attempted = req.ProposedOID
		}
		return PublicationResult{}, &providerFailure{message: "post-push observation failed; publication outcome is unconfirmed", cause: observeErr}
	}
	if err = e.checkBase(base); err != nil {
		e.confirmed = ""
		return PublicationResult{}, fmt.Errorf("post-push policy check: %w", err)
	}
	if err = e.checkDestination(work); err != nil {
		e.confirmed = ""
		return PublicationResult{}, errors.New("post-push policy check failed")
	}
	if !work.Exists || work.OID != req.ProposedOID {
		e.confirmed = ""
		if pushErr != nil {
			return PublicationResult{}, errors.New("push failed or was uncertain and exact proposed OID is not live")
		}
		return PublicationResult{}, errors.New("publication denied: live work tip does not equal proposed OID")
	}
	// The exact proposed OID is live, so publication is confirmed idempotently.
	// The transport's own report does not decide this: whether Push returned
	// success, failure or an uncertain outcome, the mandatory post-push
	// observation and the policy checks above decide. This call holds trusted
	// pre-push evidence — the proposal was imported into the broker store and
	// passed ancestry checks against the expected work tip and live base — so an
	// exact live match is sufficient to confirm. A fresh broker after a crash
	// never reaches here for a caller-supplied OID: the pre-push equality check
	// above rejects that without trusted in-process confirmation.
	if err = e.checkPR(pr, work.OID, req.ProposedOID); err != nil {
		e.confirmed = ""
		return PublicationResult{}, errors.New("post-push PR identity check failed")
	}
	baseIncluded, err = e.pusher.IsAncestor(ctx, p.BaseRepo, base.OID, req.ProposedOID)
	if err != nil {
		// The push itself landed and was observed live; only the mandatory
		// ancestry recheck failed. Keep the classification, and with it the
		// attempt evidence on a transient read, so the retry the 503 enables
		// re-runs the full shortcut postflight instead of landing on the
		// definite denial for an untrusted tip.
		e.confirmed = ""
		if forge.IsTransientAvailability(err) {
			e.attempted = req.ProposedOID
		}
		return PublicationResult{}, &providerFailure{message: "post-push live base ancestry check failed; publication postflight is incomplete", cause: err}
	}
	if !baseIncluded {
		e.confirmed = ""
		return PublicationResult{}, errors.New("post-push proposed commit does not include the live base tip")
	}
	e.confirmed = req.ProposedOID
	return PublicationResult{OID: req.ProposedOID, AlreadyPublished: pushErr != nil}, nil
}

// PublishLease performs fresh preflight, one leased push, and the mandatory
// postflight for a publication that rewrites the work branch's history.
//
// The lease is the caller's evidence: the expected work tip must be exactly
// the tip the live work ref carries, so a branch that moved since the caller
// observed it fails closed instead of being overwritten. The pinned pull
// request must still authorize the publication with the same identity, and
// the proposed commit must include the live base tip, so a rewrite published
// against a base that moved on is refused.
//
// The push's own report never decides the outcome: an uncertain push is
// confirmed only when the live ref equals this exact proposed OID and every
// policy check still passes, and rejected otherwise. A refused lease — the
// remote branch moved between the preflight and the push — answers
// ErrLeaseMoved after the postflight observation, so the caller learns that
// its lease is stale rather than that its push failed.
func (e *PolicyEngine) PublishLease(ctx context.Context, req PublicationRequest) (PublicationResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.policy
	if req.RunUID == "" || req.RunUID != p.RunUID {
		return PublicationResult{}, errors.New("publication denied: run UID does not match bound policy")
	}
	if req.ProposedOID == "" || req.ExpectedWorkOID == "" {
		return PublicationResult{}, errors.New("publication denied: proposed OID and expected work tip are required")
	}
	if p.Mode != ModeFixPR && p.Mode != ModeRebase {
		return PublicationResult{}, errors.New("publication denied: leased publication requires a fix-pr or rebase policy")
	}
	leasePusher, ok := e.pusher.(LeasePusher)
	if !ok {
		return PublicationResult{}, errors.New("publication denied: the configured transport cannot publish under a lease")
	}
	base, work, pr, err := e.observe(ctx)
	if err != nil {
		return PublicationResult{}, err
	}
	if err = e.checkBase(base); err != nil {
		return PublicationResult{}, err
	}
	if err = e.checkDestination(work); err != nil {
		return PublicationResult{}, err
	}
	// This process may have issued the push for this exact proposal while its
	// mandatory post-push observation was transiently unavailable (the attempt
	// evidence). Confirm it idempotently only by re-running the full postflight
	// against the world just observed — pull-request identity, the admitted
	// anchor guard, and live-base containment — never on the live tip alone: a
	// base that advanced or a pull request that moved rejects the confirmation
	// instead of blessing it, and only a completed postflight promotes the
	// attempt to confirmed.
	if work.Exists && work.OID == req.ProposedOID && e.runTip() == work.OID {
		if err := e.checkPR(pr, work.OID, e.runTip()); err != nil {
			return PublicationResult{}, err
		}
		if !p.WorkInitiallyAbsent && work.OID == p.WorkAnchorOID {
			return PublicationResult{}, errors.New("publication denied: proposed OID is the admitted anchor, not a new publication")
		}
		baseIncluded, err := e.pusher.IsAncestor(ctx, p.BaseRepo, base.OID, req.ProposedOID)
		if err != nil {
			return PublicationResult{}, &providerFailure{message: "live base ancestry check failed", cause: err}
		}
		if !baseIncluded {
			return PublicationResult{}, errors.New("publication denied: live base tip is no longer an ancestor of the live proposal")
		}
		e.confirmed, e.attempted = work.OID, ""
		return PublicationResult{OID: req.ProposedOID, AlreadyPublished: true}, nil
	}
	if !work.Exists || work.OID != req.ExpectedWorkOID {
		return PublicationResult{}, fmt.Errorf("%w: live work tip differs from the expected lease tip", ErrLeaseMoved)
	}
	if err = e.checkPR(pr, work.OID, e.runTip()); err != nil {
		return PublicationResult{}, fmt.Errorf("%w: %s", ErrLeaseNotAuthorized, err)
	}
	// A rewrite published against a base that moved on is refused: the
	// proposal must include the live base tip, exactly like an ordinary
	// publication.
	baseIncluded, err := e.pusher.IsAncestor(ctx, p.BaseRepo, base.OID, req.ProposedOID)
	if err != nil {
		return PublicationResult{}, &providerFailure{message: "live base ancestry check failed", cause: err}
	}
	if !baseIncluded {
		return PublicationResult{}, errors.New("publication denied: proposed commit does not include the live base tip")
	}

	// A failed postflight must not leave an older in-process confirmation
	// usable as evidence for the newly observed world.
	e.confirmed, e.attempted = "", ""
	pushErr := leasePusher.PushLease(ctx, p.WorkRepo, p.WorkRef, req.ProposedOID, req.ExpectedWorkOID)
	// Re-read everything whether the push returned success, failure, or
	// uncertainty.
	base, work, pr, observeErr := e.observe(ctx)
	if observeErr != nil {
		if forge.IsTransientAvailability(observeErr) {
			e.attempted = req.ProposedOID
		}
		return PublicationResult{}, &providerFailure{message: "post-push observation failed; publication outcome is unconfirmed", cause: observeErr}
	}
	if err = e.checkBase(base); err != nil {
		e.confirmed = ""
		return PublicationResult{}, fmt.Errorf("post-push policy check: %w", err)
	}
	if err = e.checkDestination(work); err != nil {
		e.confirmed = ""
		return PublicationResult{}, errors.New("post-push policy check failed")
	}
	// A refused lease is the remote branch moving under the caller: the
	// lease is stale whatever the work ref now carries.
	if errors.Is(pushErr, couriergit.ErrPushLeaseRefused) {
		return PublicationResult{}, fmt.Errorf("%w: the remote branch moved under the lease", ErrLeaseMoved)
	}
	if !work.Exists || work.OID != req.ProposedOID {
		e.confirmed = ""
		if pushErr != nil {
			return PublicationResult{}, errors.New("push failed or was uncertain and exact proposed OID is not live")
		}
		return PublicationResult{}, errors.New("publication denied: live work tip does not equal proposed OID")
	}
	if err = e.checkPR(pr, work.OID, req.ProposedOID); err != nil {
		e.confirmed = ""
		return PublicationResult{}, errors.New("post-push PR identity check failed")
	}
	baseIncluded, err = e.pusher.IsAncestor(ctx, p.BaseRepo, base.OID, req.ProposedOID)
	if err != nil {
		e.confirmed = ""
		if forge.IsTransientAvailability(err) {
			e.attempted = req.ProposedOID
		}
		return PublicationResult{}, &providerFailure{message: "post-push live base ancestry check failed; publication postflight is incomplete", cause: err}
	}
	if !baseIncluded {
		e.confirmed = ""
		return PublicationResult{}, errors.New("post-push proposed commit does not include the live base tip")
	}
	e.confirmed = req.ProposedOID
	return PublicationResult{OID: req.ProposedOID, AlreadyPublished: pushErr != nil}, nil
}

func (e *PolicyEngine) observe(ctx context.Context) (RepositoryState, RepositoryState, *PullRequestState, error) {
	p := e.policy
	base, err := e.observer.Repository(ctx, p.BaseRepo, p.BaseRef)
	if err != nil {
		return RepositoryState{}, RepositoryState{}, nil, &providerFailure{message: "observe pinned base failed", cause: err}
	}
	work, err := e.observer.Repository(ctx, p.WorkRepo, p.WorkRef)
	if err != nil {
		return RepositoryState{}, RepositoryState{}, nil, &providerFailure{message: "observe pinned work ref failed", cause: err}
	}
	var pr *PullRequestState
	if p.Mode == ModeFixPR || p.Mode == ModeRebase {
		observed, err := e.observer.PullRequest(ctx, p.PRNumber)
		if err != nil {
			return RepositoryState{}, RepositoryState{}, nil, &providerFailure{message: "observe pinned pull request failed", cause: err}
		}
		pr = &observed
	}
	return base, work, pr, nil
}

func (e *PolicyEngine) checkBase(s RepositoryState) error {
	p := e.policy
	if s.Repo != p.BaseRepo || s.Ref != p.BaseRef || !s.Exists || s.OID == "" {
		return errors.New("publication denied: pinned base identity or ref is missing or changed")
	}
	// The base is an input, not a publication destination; default and
	// protected base branches are expected and must remain readable.
	return nil
}

func (e *PolicyEngine) checkDestination(s RepositoryState) error {
	p := e.policy
	if s.Repo != p.WorkRepo || s.Ref != p.WorkRef {
		return errors.New("publication denied: observer returned a different work repository or ref")
	}
	if !s.ProtectionKnown || !s.WriteKnown {
		return errors.New("publication denied: work protection or write permission is unknown")
	}
	if s.Default || s.Protected {
		return errors.New("publication denied: work ref is default or protected")
	}
	if !s.Writable {
		return errors.New("publication denied: broker cannot write pinned work repository")
	}
	if !s.Exists && !p.WorkInitiallyAbsent {
		return errors.New("publication denied: admitted work ref was deleted")
	}
	if s.Exists && s.OID == "" {
		return errors.New("publication denied: work ref has no observed OID")
	}
	return nil
}

// checkPR verifies the pinned pull request identity and that its head is a tip
// the caller is entitled to trust. The caller passes the exact evidence that
// call site is authorized to grant: Publish re-entry passes runTip (confirmed or
// attempted) so an interrupted postflight can be re-observed, while a consumer
// gating a forge write on completed authorization passes confirmed only. Reading
// the trust from the caller rather than the engine keeps an attempted tip from
// silently authorizing a check whose mandatory postflight it never completed.
func (e *PolicyEngine) checkPR(pr *PullRequestState, workOID, trustedTip string) error {
	p := e.policy
	if p.Mode != ModeFixPR && p.Mode != ModeRebase {
		return nil
	}
	if pr == nil || pr.Number != p.PRNumber || pr.BaseRepo != p.BaseRepo || pr.BaseRef != p.BaseRef || pr.HeadRepo != p.WorkRepo || pr.HeadRef != p.WorkRef {
		return errors.New("publication denied: live pull request base or full head identity changed")
	}
	if pr.State != "open" {
		return errors.New("publication denied: pinned pull request is not open")
	}
	if workOID == "" || pr.HeadOID != workOID {
		return errors.New("publication denied: pull request head differs from exact live work tip")
	}
	if trustedTip != pr.HeadOID && pr.HeadOID != p.HeadAnchorOID {
		return errors.New("publication denied: pull request head is not an admitted or previously confirmed run tip")
	}
	return nil
}

// ErrNoStagedWork reports that the run holds no staged-but-unpublished work:
// the staging ref does not exist. It is an ordinary absence, not a failure.
var ErrNoStagedWork = errors.New("publication policy: no staged work for this run")

// StageRequest is one staged-work proposal: the proposed OID must already be
// imported into the broker's store and must be a fast-forward of the live
// work tip named by ExpectedWorkOID (empty only when the work ref was
// admitted absent, in which case the admitted base tip is the bound).
// Staging is preservation, not publication, so it imposes no base-ancestry
// requirement: a base that advances during the run must not discard
// prepared work that publication would re-sync before pushing.
type StageRequest struct {
	RunUID          string
	ExpectedWorkOID string
	ProposedOID     string
}

// StageResult names the staged head and the staging ref that holds it.
type StageResult struct {
	OID       string `json:"oid"`
	StagedRef string `json:"stagedRef"`
}

// StageUnpublishedWork durably stages one imported proposal on the run's
// staging ref, never the pinned work ref: a fresh broker (and a fresh control
// incarnation) recovers the staged head from the remote, not from the
// previous broker's private store. It preflights and postflights against the
// live world and never moves the work ref, so a staged round still publishes
// only behind its declared summary. Unlike Publish, it imposes no
// base-ancestry requirement: staging preserves work for recovery and must
// survive a base advance that Publish would re-sync before pushing, and its
// only ancestry bound is the fast-forward check against the expected tip.
func (e *PolicyEngine) StageUnpublishedWork(ctx context.Context, req StageRequest) (StageResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.policy
	stagedRef := p.StagedRef()
	if stagedRef == "" || stagedRef == p.WorkRef || stagedRef == p.BaseRef {
		return StageResult{}, errors.New("publication denied: this run has no staging ref")
	}
	stager, ok := e.pusher.(StagedWorkPusher)
	if !ok {
		return StageResult{}, errors.New("publication denied: this broker cannot stage unpublished work durably")
	}
	if req.RunUID == "" || req.RunUID != p.RunUID || req.ProposedOID == "" {
		return StageResult{}, errors.New("publication denied: stage run UID and proposed OID are required")
	}
	if req.ExpectedWorkOID == "" && p.WorkInitiallyAbsent == false {
		return StageResult{}, errors.New("publication denied: expected work tip is required")
	}
	base, work, _, err := e.observe(ctx)
	if err != nil {
		return StageResult{}, err
	}
	if err = e.checkBase(base); err != nil {
		return StageResult{}, err
	}
	if err = e.checkDestination(work); err != nil {
		return StageResult{}, err
	}
	if work.Exists && work.OID == req.ProposedOID {
		return StageResult{}, errors.New("publication denied: proposed OID is already the live work tip")
	}
	if req.ExpectedWorkOID == "" {
		if work.Exists {
			return StageResult{}, errors.New("publication denied: pinned work ref is no longer absent")
		}
	} else if !work.Exists || work.OID != req.ExpectedWorkOID {
		return StageResult{}, errors.New("publication denied: live work tip differs from expected tip")
	}
	if work.Exists {
		trusted := e.runTip() == work.OID
		anchor := p.WorkAnchorOID
		if p.Mode == ModeFixPR {
			anchor = p.HeadAnchorOID
		}
		if !trusted && work.OID != anchor {
			return StageResult{}, errors.New("publication denied: live work tip is not an admitted or previously confirmed run tip")
		}
	}
	// No base-ancestry check: staging moves only the private staging ref,
	// so a proposal behind the live base is preserved for recovery and
	// re-synced by Publish, which alone enforces live-base inclusion.
	ancestor := req.ExpectedWorkOID
	if ancestor == "" {
		ancestor = p.BaseOID
	}
	ok, err = e.pusher.IsAncestor(ctx, p.WorkRepo, ancestor, req.ProposedOID)
	if err != nil {
		return StageResult{}, &providerFailure{message: "staged fast-forward ancestry check failed", cause: err}
	}
	if !ok {
		return StageResult{}, errors.New("publication denied: staged commit is not a fast-forward")
	}
	current, err := e.observer.Repository(ctx, p.WorkRepo, stagedRef)
	if err != nil {
		return StageResult{}, &providerFailure{message: "observe staging ref failed", cause: err}
	}
	if current.Ref != stagedRef {
		return StageResult{}, errors.New("publication denied: observer returned a different staging ref")
	}
	if current.Exists && current.OID != req.ProposedOID {
		ahead, err := e.pusher.IsAncestor(ctx, p.WorkRepo, current.OID, req.ProposedOID)
		if err != nil {
			return StageResult{}, &providerFailure{message: "staged ref ancestry check failed", cause: err}
		}
		if !ahead {
			return StageResult{}, errors.New("publication denied: staged ref has moved with a tip this proposal does not descend from")
		}
	}
	if err := stager.PushStaged(ctx, p.WorkRepo, stagedRef, req.ProposedOID); err != nil {
		return StageResult{}, &providerFailure{message: "staging push failed", cause: err}
	}
	base, work, _, err = e.observe(ctx)
	if err != nil {
		return StageResult{}, &providerFailure{message: "post-stage observation failed", cause: err}
	}
	if err = e.checkBase(base); err != nil {
		return StageResult{}, fmt.Errorf("post-stage policy check: %w", err)
	}
	if work.Exists && work.OID != req.ExpectedWorkOID || !work.Exists && req.ExpectedWorkOID != "" {
		return StageResult{}, errors.New("post-stage policy check failed: work tip moved during staging")
	}
	staged, err := e.observer.Repository(ctx, p.WorkRepo, stagedRef)
	if err != nil {
		return StageResult{}, &providerFailure{message: "post-stage staging observation failed", cause: err}
	}
	if !staged.Exists || staged.OID != req.ProposedOID {
		return StageResult{}, errors.New("post-stage policy check failed: staging ref does not hold the proposed OID")
	}
	return StageResult{OID: req.ProposedOID, StagedRef: stagedRef}, nil
}

// DeleteStagedWork removes the run's staging ref once its head has been
// published: the published head is recoverable from the work ref itself, so
// the staging copy is hygiene, and a failure leaves a stale ref that the
// next seed treats as already-published when it equals the live tip.
func (e *PolicyEngine) DeleteStagedWork(ctx context.Context, req StageRequest) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.policy
	stagedRef := p.StagedRef()
	if stagedRef == "" || req.RunUID == "" || req.RunUID != p.RunUID || req.ProposedOID == "" {
		return errors.New("publication denied: delete-staged request is malformed")
	}
	stager, ok := e.pusher.(StagedWorkPusher)
	if !ok {
		return errors.New("publication denied: this broker cannot stage unpublished work durably")
	}
	staged, err := e.observer.Repository(ctx, p.WorkRepo, stagedRef)
	if err != nil {
		return &providerFailure{message: "observe staging ref failed", cause: err}
	}
	if !staged.Exists || staged.OID != req.ProposedOID {
		return errors.New("publication denied: staging ref does not hold the proposed OID")
	}
	work, err := e.observer.Repository(ctx, p.WorkRepo, p.WorkRef)
	if err != nil {
		return &providerFailure{message: "observe work ref failed", cause: err}
	}
	if !work.Exists || work.OID != req.ProposedOID {
		return errors.New("publication denied: proposed OID is not the published work tip")
	}
	if err := stager.DeleteStaged(ctx, p.WorkRepo, stagedRef); err != nil {
		return &providerFailure{message: "staging ref deletion failed", cause: err}
	}
	remaining, err := e.observer.Repository(ctx, p.WorkRepo, stagedRef)
	if err != nil {
		return &providerFailure{message: "post-delete staging observation failed", cause: err}
	}
	if remaining.Exists {
		return errors.New("post-delete policy check failed: staging ref still exists")
	}
	return nil
}

// StagedSnapshotForControl renders the staged head with the live base tip,
// the same bundle shape as SnapshotForControl but with the staging ref as
// the work ref, so a fresh incarnation can restore staged work into its
// integration tree without treating the staging ref as the live world.
func (e *PolicyEngine) StagedSnapshotForControl(ctx context.Context) (EngineSnapshot, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.policy
	if e.snapshotter == nil {
		return EngineSnapshot{}, errors.New("publication policy: snapshot capability is not configured")
	}
	stagedRef := p.StagedRef()
	if stagedRef == "" {
		return EngineSnapshot{}, ErrNoStagedWork
	}
	for attempt := 0; attempt < snapshotRenderRounds; attempt++ {
		base, work, _, err := e.observe(ctx)
		if err != nil {
			return EngineSnapshot{}, err
		}
		if err = e.checkBase(base); err != nil {
			return EngineSnapshot{}, err
		}
		staged, err := e.observer.Repository(ctx, p.WorkRepo, stagedRef)
		if err != nil {
			return EngineSnapshot{}, err
		}
		if !staged.Exists || staged.OID == "" {
			return EngineSnapshot{}, ErrNoStagedWork
		}
		if staged.OID == work.OID && work.Exists {
			// The staged head is already the live work tip: the world
			// itself carries the work, so there is nothing to restore.
			return EngineSnapshot{}, ErrNoStagedWork
		}
		data, err := e.snapshotter.Snapshot(ctx, SnapshotRequest{
			WorkRepo: p.WorkRepo, WorkRef: stagedRef, WorkOID: staged.OID, WorkExists: true,
			BaseRepo: p.BaseRepo, BaseRef: p.BaseRef, BaseOID: base.OID,
		})
		if errors.Is(err, ErrSnapshotTipMoved) {
			continue
		}
		if err != nil {
			return EngineSnapshot{}, err
		}
		return EngineSnapshot{
			Tip: staged.OID, BaseTip: base.OID, WorkRefExists: work.Exists,
			AtAnchor: work.Exists && work.OID == p.WorkAnchorOID, Data: data,
		}, nil
	}
	return EngineSnapshot{}, fmt.Errorf("publication denied: staged refs kept moving while rendering the snapshot (%d attempts): %w", snapshotRenderRounds, ErrSnapshotTipMoved)
}

// CreatePullRequest is resolve-issue- and contribute-only and adopts no head
// whose full identity the policy does not pin, including a same-name fork PR
// whose head repository differs from the pinned work repository. For a
// contribution the pinned work repository is the approved fork, so the create
// opens a cross-repository pull request from fork head into base, and the
// returned PR is re-read and fully verified.
//
// The body contract is mode-aware. A resolve-issue body must carry a
// closing-keyword reference to the trusted source issue (validatePolicy
// rejects a policy with an unset SourceIssue for resolve-issue runs). A
// contribute body defaults to non-closing wording: closing keywords require
// the admission-time AllowClosingLinkage choice and, when present, must name
// the trusted upstream issue identity. The check runs before the forge write
// so a model that picks the wrong issue number, a different repository, or a
// closing keyword the policy never admitted never gets to create a PR. Both
// the cross-repo form ("Closes owner/repo#N") and the bare form ("Closes #N")
// are accepted when the trusted source identity matches.
//
// When the policy carries a criterion set pinned at admission (#249/#281),
// the body must additionally satisfy ValidateCriterionEvidence against that
// exact pin. Both body contracts run before any forge read or write, so a
// refusal has nothing to undo and a corrected body is a fresh call; the
// duplicate-PR guard still precedes creation. A refusal returns the
// structured *CriteriaError so the caller sees each violation (missing IDs,
// unknown IDs, stale digests, bad status shape, coverage lie) rather than a
// bare denial. An unpinned policy (pre-contract runs) and a pinned empty set
// are vacuous passes: linkage is then the only body contract. On success the
// parsed report is returned (nil when no block was required) so a partial
// honest record surfaces its derived coverage to the caller; carriage of
// that result into outcome comments and telemetry is the executor boundary's
// job, not the engine's.
//
// Discovery before creation is the durable idempotency boundary: a create
// that succeeded but was never recorded is recovered by base/head repos and
// refs, never by title text. Exactly one open pull request at the exact
// pinned full identity (including head OID) whose body satisfies this
// policy's body contracts is adopted without a forge write; zero proceeds to
// create; anything else — multiple PRs claiming the pinned head, a closed or
// merged PR, a PR whose head differs from the published tip, or a PR body
// that violates the linkage or criterion contract (a foreign publication on
// the run's head) — fails closed rather than guessing.
func (e *PolicyEngine) CreatePullRequest(ctx context.Context, oid, title, body string, draft bool) (PullRequestState, *CriteriaReport, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.policy
	if p.Mode != ModeResolveIssue && p.Mode != ModeContribute {
		return PullRequestState{}, nil, errors.New("publication denied: fix-pr cannot create or retarget a pull request")
	}
	if err := validateBodyLinkage(p, body); err != nil {
		return PullRequestState{}, nil, fmt.Errorf("publication denied: %w", err)
	}
	// The criterion-evidence boundary (#281) is checked beside linkage,
	// before any forge observation, so a deficient body reaches no forge
	// write and names every violation for the repair loop.
	var report *CriteriaReport
	if p.Criteria.IsPinned() {
		var err error
		report, err = ValidateCriterionEvidence(body, p.Criteria)
		if err != nil {
			return PullRequestState{}, nil, err
		}
	}
	base, work, _, err := e.observe(ctx)
	if err != nil {
		return PullRequestState{}, nil, err
	}
	if err = e.checkBase(base); err != nil {
		return PullRequestState{}, nil, err
	}
	if err = e.checkDestination(work); err != nil {
		return PullRequestState{}, nil, err
	}
	if !work.Exists || oid == "" || work.OID != oid {
		return PullRequestState{}, nil, errors.New("publication denied: proposed OID is not the exact live head")
	}
	pulls, err := e.observer.FindPullRequest(ctx, p.WorkRepo, p.WorkRef)
	if err != nil {
		return PullRequestState{}, nil, &providerFailure{message: "check existing pull request failed", cause: err}
	}
	existing := pullsForPinnedHead(p, pulls)
	if len(existing) > 1 {
		return PullRequestState{}, nil, errors.New("publication denied: multiple pull requests claim the pinned head")
	}
	if len(existing) == 1 {
		// The PR's existence is itself durable evidence of a create at the
		// published tip, but a forge may let anyone open a PR from a branch
		// this run owns, so discovery alone cannot prove the record is this
		// run's create. Before adoption reports a discovered PR as
		// published, its body must satisfy exactly the contract this call
		// enforces; a body that does not is a foreign publication on the
		// run's head and fails closed to a human instead of being blessed.
		if !matchesPR(p, existing[0], oid) {
			return PullRequestState{}, nil, errors.New("publication denied: an existing pull request for the pinned head does not match the pinned identity")
		}
		if err := validateBodyLinkage(p, existing[0].Body); err != nil {
			return PullRequestState{}, nil, fmt.Errorf("publication denied: discovered pull request body violates the pinned linkage contract: %w", err)
		}
		if p.Criteria.IsPinned() {
			adoptedReport, err := ValidateCriterionEvidence(existing[0].Body, p.Criteria)
			if err != nil {
				return PullRequestState{}, nil, fmt.Errorf("publication denied: discovered pull request body violates the pinned criterion contract: %w", err)
			}
			return existing[0], adoptedReport, nil
		}
		return existing[0], nil, nil
	}
	// Opening a pull request is a forge write, so its head must be a tip whose
	// publication completed its postflight (confirmed) or the admitted anchor. An
	// attempted tip whose postflight never completed is not authorization: its
	// retry must confirm (revalidating live-base ancestry) before a PR is opened.
	if e.confirmed != oid && oid != p.WorkAnchorOID {
		return PullRequestState{}, nil, errors.New("publication denied: pull request head is not an admitted or previously confirmed run tip")
	}
	number, err := e.observer.CreatePullRequest(ctx, CreatePullRequest{BaseRepo: p.BaseRepo, BaseRef: p.BaseRef, HeadRepo: p.WorkRepo, HeadRef: p.WorkRef, Title: title, Body: body, Draft: draft})
	if err != nil {
		return PullRequestState{}, nil, &providerFailure{message: "create pull request failed", cause: err}
	}
	if number <= 0 {
		return PullRequestState{}, nil, errors.New("publication denied: provider returned invalid pull request number")
	}
	created, err := e.observer.PullRequest(ctx, number)
	if err != nil {
		return PullRequestState{}, nil, &providerFailure{message: "verify created pull request failed", cause: err}
	}
	liveBase, err := e.observer.Repository(ctx, p.BaseRepo, p.BaseRef)
	if err != nil {
		return PullRequestState{}, nil, &providerFailure{message: "observe pinned base after create failed", cause: err}
	}
	if e.checkBase(liveBase) != nil {
		return PullRequestState{}, nil, errors.New("publication denied: pinned base changed while creating pull request")
	}
	liveWork, err := e.observer.Repository(ctx, p.WorkRepo, p.WorkRef)
	if err != nil {
		return PullRequestState{}, nil, &providerFailure{message: "observe pinned work ref after create failed", cause: err}
	}
	if e.checkDestination(liveWork) != nil || !liveWork.Exists || liveWork.OID != oid {
		return PullRequestState{}, nil, errors.New("publication denied: pinned work tip changed while creating pull request")
	}
	if !matchesPR(p, created, oid) {
		return PullRequestState{}, nil, errors.New("publication denied: created pull request identity or head differs from pinned policy")
	}
	// Close the create race: a provider may return one PR while another matching
	// PR is created concurrently. Confirm the complete pinned head list again.
	pulls, err = e.observer.FindPullRequest(ctx, p.WorkRepo, p.WorkRef)
	if err != nil {
		return PullRequestState{}, nil, &providerFailure{message: "recheck pull requests after create failed", cause: err}
	}
	found := false
	for _, candidate := range pullsForPinnedHead(p, pulls) {
		if candidate.Number == number && matchesPR(p, candidate, oid) {
			found = true
			continue
		}
		return PullRequestState{}, nil, errors.New("publication denied: concurrent pull request exists for pinned head")
	}
	if !found {
		return PullRequestState{}, nil, errors.New("publication denied: created pull request is absent from pinned head recheck")
	}
	return created, report, nil
}

// validateBodyLinkage applies the mode-aware pull request body contract:
// resolve-issue requires closing linkage to the trusted source issue, and
// contribute defaults to non-closing wording with closing keywords gated by
// the admission-time AllowClosingLinkage choice. fix-pr has no body-linkage
// contract and never reaches a body-creating path.
func validateBodyLinkage(p Policy, body string) error {
	if p.Mode == ModeContribute {
		return ValidateContributeLinkage(body, p.SourceIssue, p.AllowClosingLinkage)
	}
	return ValidateLinkage(body, p.SourceIssue)
}

// pullsForPinnedHead keeps the records that claim the pinned full head
// identity. The forge observer contract already filters foreign records out;
// the engine filters again so discovery, adoption, and the post-create race
// recheck all reason over the same pinned identity, never over a record the
// observer should not have returned.
func pullsForPinnedHead(p Policy, pulls []PullRequestState) []PullRequestState {
	out := make([]PullRequestState, 0, len(pulls))
	for _, candidate := range pulls {
		if candidate.HeadRepo == p.WorkRepo && candidate.HeadRef == p.WorkRef {
			out = append(out, candidate)
		}
	}
	return out
}

// UpdateFixPR updates metadata only after confirming the pinned PR and exact live head.
//
// There is deliberately no resolve-issue body-update surface: a resolve-issue
// run publishes its body only through CreatePullRequest, where both body
// contracts are enforced, so the criterion-evidence boundary (#281) has no
// update path to guard. fix-pr runs carry no criterion contract at all
// (validatePolicy and the binding reject criterion pins on a fix-pr policy),
// so body updates there remain governed by nothing but the pinned identity.
func (e *PolicyEngine) UpdateFixPR(ctx context.Context, update UpdatePullRequest) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.policy
	if p.Mode != ModeFixPR {
		return errors.New("publication denied: metadata update requires fix-pr policy")
	}
	if update.Title == "" && update.Body == "" && update.Draft == nil {
		return errors.New("publication denied: empty pull request update")
	}
	base, work, pr, err := e.observe(ctx)
	if err != nil {
		return err
	}
	if err = e.checkBase(base); err != nil {
		return err
	}
	if err = e.checkDestination(work); err != nil {
		return err
	}
	// checkPR enforces the exact live head (pr.HeadOID == work.OID) and that the
	// head is an admitted or previously confirmed run tip, which is sufficient for
	// metadata: a tip this run published is admitted, a foreign tip is not.
	if err = e.checkPR(pr, work.OID, e.confirmed); err != nil {
		return err
	}
	if err = e.observer.UpdatePullRequest(ctx, p.PRNumber, update); err != nil {
		return &providerFailure{message: "update pinned pull request failed", cause: err}
	}
	liveBase, live, livePR, err := e.observe(ctx)
	if err != nil {
		return err
	}
	if err = e.checkBase(liveBase); err != nil {
		return errors.New("post-update pinned base check failed")
	}
	if err = e.checkDestination(live); err != nil {
		return errors.New("post-update work policy check failed")
	}
	if err = e.checkPR(livePR, live.OID, e.confirmed); err != nil {
		return errors.New("post-update pull request identity check failed")
	}
	return nil
}

// CommentPullRequest posts one comment on the pinned fix-pr pull request. It
// is the trusted control path's forge write for the follow-up summary: the
// model-facing forge surface stays read-only, so the summary travels this
// route instead, and only this route carries it.
//
// The gate mirrors UpdateFixPR exactly: fix-pr only, the pinned PR identity
// and exact live head confirmed before the write (checkPR requires the head
// to be an admitted or previously confirmed run tip), and a full re-observe
// after the write so a comment that landed on a pull request whose identity
// moved underneath it is never reported as posted. A resolve-issue or
// contribute run never comments through this path — it has no pinned pull
// request to comment on before it publishes.
func (e *PolicyEngine) CommentPullRequest(ctx context.Context, body string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.policy
	if p.Mode != ModeFixPR && p.Mode != ModeRebase {
		return errors.New("publication denied: pull request comment requires a fix-pr or rebase policy")
	}
	if strings.TrimSpace(body) == "" {
		return errors.New("publication denied: empty pull request comment")
	}
	if len(body) > maxCommentBodyBytes {
		return fmt.Errorf("publication denied: comment body exceeds %d bytes", maxCommentBodyBytes)
	}
	trustedTip := e.confirmed
	if p.Mode == ModeRebase {
		trustedTip = e.runTip()
	}
	base, work, pr, err := e.observe(ctx)
	if err != nil {
		return err
	}
	if err = e.checkBase(base); err != nil {
		return err
	}
	if err = e.checkDestination(work); err != nil {
		return err
	}
	// checkPR enforces the exact live head (pr.HeadOID == work.OID) and that
	// the head is an admitted or previously confirmed run tip: a comment
	// posts on the pull request this run owns at the head it owns, never on
	// a foreign or moved tip.
	if err = e.checkPR(pr, work.OID, trustedTip); err != nil {
		return err
	}
	if err = e.observer.CommentPullRequest(ctx, p.PRNumber, body); err != nil {
		return &providerFailure{message: "comment on pinned pull request failed", cause: err}
	}
	liveBase, live, livePR, err := e.observe(ctx)
	if err != nil {
		return err
	}
	if err = e.checkBase(liveBase); err != nil {
		return errors.New("post-comment pinned base check failed")
	}
	if err = e.checkDestination(live); err != nil {
		return errors.New("post-comment work policy check failed")
	}
	if err = e.checkPR(livePR, live.OID, trustedTip); err != nil {
		return errors.New("post-comment pull request identity check failed")
	}
	return nil
}

// ListPullRequestComments reads the complete comment listing on the pinned
// fix-pr pull request: the trusted control path's marker-dedup read, so a
// follow-up summary can reconcile against existing comments before posting and
// after an ambiguous failure instead of posting blind. The gate mirrors
// CommentPullRequest exactly — fix-pr only, fresh observation under the lock,
// and the pinned PR identity and exact live head confirmed before the read —
// so a listing never answers for a pull request whose identity moved
// underneath it. Provider failures classify the same way: transient stays
// retryable, definite stays a denial.
func (e *PolicyEngine) ListPullRequestComments(ctx context.Context) ([]forge.Comment, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.policy
	if p.Mode != ModeFixPR {
		return nil, errors.New("publication denied: pull request comment listing requires fix-pr policy")
	}
	base, work, pr, err := e.observe(ctx)
	if err != nil {
		return nil, err
	}
	if err = e.checkBase(base); err != nil {
		return nil, err
	}
	if err = e.checkDestination(work); err != nil {
		return nil, err
	}
	if err = e.checkPR(pr, work.OID, e.confirmed); err != nil {
		return nil, err
	}
	comments, err := e.observer.ListComments(ctx, p.PRNumber)
	if err != nil {
		return nil, &providerFailure{message: "list comments on pinned pull request failed", cause: err}
	}
	return comments, nil
}

func matchesPR(p Policy, pr PullRequestState, oid string) bool {
	return pr.Number > 0 && pr.State == "open" && pr.BaseRepo == p.BaseRepo && pr.BaseRef == p.BaseRef && pr.HeadRepo == p.WorkRepo && pr.HeadRef == p.WorkRef && pr.HeadOID == oid
}

// EngineSnapshot is one fresh world observation plus the seed bundle
// rendered from it for trusted control.
type EngineSnapshot struct {
	Tip           string
	BaseTip       string
	WorkRefExists bool
	// AtAnchor reports whether the observed work tip is the admission
	// anchor: world truth a relaying control cannot derive itself, and the
	// distinction between "no work was integrated or published" and "the
	// seed tip may be this run's own unconfirmed publication".
	AtAnchor bool
	Data     []byte
}

// snapshotRenderRounds bounds the re-observe/re-render loop when a pinned
// ref moves between observation and fetch. It is a race-recovery bound, not
// a duration limit.
const snapshotRenderRounds = 3

// SnapshotForControl renders the sanitized seed snapshot for trusted
// control: the pinned work tip when the work ref exists, the pinned base
// tip when it was admitted absent, the base tip, and a self-contained
// bundle of both. The world is observed fresh under the engine lock and the
// fetches are verified against the observation, so a racing remote is
// re-observed instead of guessed.
func (e *PolicyEngine) SnapshotForControl(ctx context.Context) (EngineSnapshot, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.policy
	if e.snapshotter == nil {
		return EngineSnapshot{}, errors.New("publication policy: snapshot capability is not configured")
	}
	for attempt := 0; attempt < snapshotRenderRounds; attempt++ {
		base, work, _, err := e.observe(ctx)
		if err != nil {
			return EngineSnapshot{}, fmt.Errorf("publication denied: observe pinned refs for snapshot failed: %w", err)
		}
		if err = e.checkBase(base); err != nil {
			return EngineSnapshot{}, err
		}
		workExists := work.Exists
		if workExists && (work.Repo != p.WorkRepo || work.Ref != p.WorkRef || work.OID == "") {
			return EngineSnapshot{}, errors.New("publication denied: observer returned a different work repository or ref")
		}
		if !workExists && !p.WorkInitiallyAbsent {
			return EngineSnapshot{}, errors.New("publication denied: admitted work ref was deleted")
		}
		tip := base.OID
		if workExists {
			tip = work.OID
		}
		data, err := e.snapshotter.Snapshot(ctx, SnapshotRequest{
			WorkRepo: p.WorkRepo, WorkRef: p.WorkRef, WorkOID: work.OID, WorkExists: workExists,
			BaseRepo: p.BaseRepo, BaseRef: p.BaseRef, BaseOID: base.OID,
		})
		if errors.Is(err, ErrSnapshotTipMoved) {
			continue
		}
		if err != nil {
			return EngineSnapshot{}, err
		}
		return EngineSnapshot{
			Tip:           tip,
			BaseTip:       base.OID,
			WorkRefExists: workExists,
			AtAnchor:      workExists && tip == p.WorkAnchorOID,
			Data:          data,
		}, nil
	}
	return EngineSnapshot{}, fmt.Errorf("publication denied: pinned refs kept moving while rendering the snapshot (%d attempts): %w", snapshotRenderRounds, ErrSnapshotTipMoved)
}
