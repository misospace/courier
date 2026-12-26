// Package forge contains the forge-agnostic contract the core uses to read
// issues and work items and pull/merge requests and to create, update, and
// comment on them. Concrete forge implementations belong in sibling packages
// (for example, internal/github).
//
// The contract exposes no merge or raw-passthrough verb by design: merging is
// a human gate, and a raw passthrough would let a provider smuggle in
// forge-specific behavior the core must never see.
package forge

import (
	"context"
	"errors"
	"sort"
)

// ErrUnsupported is returned when a provider does not support an operation it
// was asked to perform. It lets a provider decline cleanly rather than fake a
// result, and it is the only error the contract defines for capability misses.
var ErrUnsupported = errors.New("forge: operation not supported by provider")

// Capability names one operation a forge provider can register support for.
//
// The vocabulary is deliberately closed and contains no merge and no
// raw-passthrough capability. Capabilities.Register refuses any capability
// outside the constants below, so a provider can never advertise a verb that
// has no corresponding method on Provider: the forbidden verbs are
// unrepresentable.
type Capability string

const (
	CapabilityReadWorkItem      Capability = "read-work-item"
	CapabilityReadPullRequest   Capability = "read-pull-request"
	CapabilityListReviews       Capability = "list-reviews"
	CapabilityListComments      Capability = "list-comments"
	CapabilityReadChecks        Capability = "read-checks"
	CapabilityCreatePullRequest Capability = "create-pull-request"
	CapabilityUpdatePullRequest Capability = "update-pull-request"
	CapabilityComment           Capability = "comment"
	CapabilityCommentWorkItem   Capability = "comment-work-item"

	CapabilityListWorkItemsByLabel Capability = "list-work-items-by-label"
	CapabilityRemoveWorkItemLabel  Capability = "remove-work-item-label"
)

// knownCapabilities is the closed capability vocabulary. Register accepts
// only a capability present here, which is what keeps merge and
// raw-passthrough unrepresentable: they have no constant and therefore
// cannot be registered.
var knownCapabilities = map[Capability]struct{}{
	CapabilityReadWorkItem:         {},
	CapabilityReadPullRequest:      {},
	CapabilityListReviews:          {},
	CapabilityListComments:         {},
	CapabilityReadChecks:           {},
	CapabilityCreatePullRequest:    {},
	CapabilityUpdatePullRequest:    {},
	CapabilityComment:              {},
	CapabilityCommentWorkItem:      {},
	CapabilityListWorkItemsByLabel: {},
	CapabilityRemoveWorkItemLabel:  {},
}

// Availability is the diagnostic for a capability. Detail explains
// unavailability in one short line and is empty by convention when the
// capability is available.
//
// Detail must not carry a credential: Register passes it through RedactDetail,
// which is a minimal last-line guard over the common leak shapes (URL
// userinfo, bearer tokens), not a guarantee that an arbitrary secret is
// removed. Providers keep secrets out of Detail; the redaction is a backstop.
type Availability struct {
	Available bool   `json:"available"`
	Detail    string `json:"detail,omitempty"`
}

// available is the diagnostic for a usable capability.
func available() Availability { return Availability{Available: true} }

// unavailable is the diagnostic for a capability that cannot be used now.
// detail is passed through RedactDetail before it is returned, so the common
// credential shapes (URL userinfo, bearer tokens) do not pass through.
func unavailable(detail string) Availability {
	return Availability{Available: false, Detail: RedactDetail(detail)}
}

// Capabilities is the set of operations a provider registers, each with a
// safe availability diagnostic. A capability that is registered but not
// currently usable reports Available: false with a redacted detail rather than
// being removed, so callers can distinguish "not offered" from "offered but
// down".
//
// The zero value is usable: Has reports false and Available reports an
// unavailable diagnostic for every capability.
type Capabilities struct {
	entries map[Capability]Availability
}

// NewCapabilities registers the given capabilities as available. Capabilities
// outside the closed vocabulary are ignored by Register.
func NewCapabilities(caps ...Capability) Capabilities {
	c := Capabilities{entries: make(map[Capability]Availability, len(caps))}
	for _, capability := range caps {
		c.Register(capability, available())
	}
	return c
}

// Register adds or replaces the diagnostic for one capability. Registering a
// capability does not make an operation exist on the interface; it only
// advertises support and readiness.
//
// A capability outside the closed vocabulary is not registered, so the
// registry can never advertise a verb the Provider interface does not define
// (for example a forged "merge" or "raw"). The diagnostic Detail is passed
// through RedactDetail whether or not the capability is available.
func (c *Capabilities) Register(capability Capability, a Availability) {
	if _, ok := knownCapabilities[capability]; !ok {
		return
	}
	if c.entries == nil {
		c.entries = make(map[Capability]Availability)
	}
	a.Detail = RedactDetail(a.Detail)
	c.entries[capability] = a
}

// Clone returns a copy of the capability set that shares no state with the
// original, so a provider can hand out its capabilities without letting a
// caller mutate the provider's internal registration through Register.
func (c Capabilities) Clone() Capabilities {
	out := Capabilities{entries: make(map[Capability]Availability, len(c.entries))}
	for capability, a := range c.entries {
		out.entries[capability] = a
	}
	return out
}

// Has reports whether a capability is registered at all, regardless of whether
// it is currently available.
func (c Capabilities) Has(capability Capability) bool {
	_, ok := c.entries[capability]
	return ok
}

// Available returns the diagnostic for a capability: unavailable when the
// capability is not registered.
func (c Capabilities) Available(capability Capability) Availability {
	if a, ok := c.entries[capability]; ok {
		return a
	}
	return unavailable("capability not registered")
}

// List returns the registered capabilities sorted by name, for stable output.
func (c Capabilities) List() []Capability {
	caps := make([]Capability, 0, len(c.entries))
	for capability := range c.entries {
		caps = append(caps, capability)
	}
	sort.Slice(caps, func(i, j int) bool { return caps[i] < caps[j] })
	return caps
}

// WorkItemRef identifies a work item (issue/ticket) in a repository.
type WorkItemRef struct {
	Repo string
	ID   string
}

// PullRequestRef identifies a pull/merge request in a repository.
type PullRequestRef struct {
	Repo   string
	Number int
}

// WorkItem is a provider-neutral issue or work item read from a forge.
type WorkItem struct {
	ID     string
	Repo   string
	Title  string
	Body   string
	State  string
	Labels []string
	URL    string
}

// PullRequest is a provider-neutral pull/merge request.
//
// Repo is an alias of BaseRepo (the repository the request is filed against),
// retained for the original contract. HeadRepo owns the source branch. For a pull request opened from a
// fork the two differ: Repo stays the base and HeadRepo names the fork. Both
// are reported by the forge and are never substituted from the repository the
// request was made against, so a missing identity (for example a deleted fork)
// stays detectable.
type PullRequest struct {
	Number   int
	Repo     string // Base repository; kept for existing consumers.
	BaseRepo string
	BaseRef  string
	BaseSHA  string
	HeadRepo string
	HeadRef  string
	HeadSHA  string
	Title    string
	Body     string
	State    string
	Draft    bool
	URL      string
	Merged   bool
	// Author is the forge-reported login of the account that opened the
	// request, when the forge reports one. It is the forge-verified identity
	// of the change's author, so a consumer that gates review authority on
	// independence — a trusted reviewer must never approve its own pull
	// request — reads it here. An empty value means the forge reported no
	// author and the comparison cannot be established.
	Author string
	// Mergeable is the forge's current answer to whether the request's head
	// can merge into its base ref. Nil means the forge gave no answer — the
	// computation is still pending, or the provider does not report
	// mergeability — and a caller must treat it as unverifiable, never as
	// satisfied (#513). False is the forge's authoritative no, and it names
	// no reason: GitHub answers false for a merge conflict and has been
	// observed answering false for requests merely blocked by required
	// checks or reviews. A caller that needs the conflict itself must
	// require MergeableState to name it.
	Mergeable *bool
	// MergeableState is the forge's machine-readable merge verdict when the
	// forge reports one, empty when it does not. The values are forge
	// vocabulary — GitHub reports clean, dirty, blocked, behind, unstable,
	// has_hooks, draft, and unknown — so a consumer may only decide from a
	// value its provider defines, and a conflict decision requires the
	// provider's explicit conflict value, never the Mergeable boolean alone.
	MergeableState string
}

// Review is a provider-neutral review on a pull request.
type Review struct {
	ID     string
	Author string
	State  string
	Body   string
	// SubmittedAt is when the forge reports the review was submitted; it
	// orders one reviewer's decisions and never decides one by itself.
	SubmittedAt string
	// Commit is the commit identity the forge reports the review was
	// submitted against, when it reports one. It correlates an approving
	// decision to a specific head so a settlement can require the approval to
	// cover the observed head; a missing value means the correlation cannot be
	// established. It never retires a changes-requested decision: a different
	// commit is not proof a review request was addressed.
	Commit string
	// AuthorAssociation is the forge-reported relationship of the review
	// author to the repository (GitHub's author_association: OWNER, MEMBER,
	// COLLABORATOR, CONTRIBUTOR, FIRST_TIME_CONTRIBUTOR, FIRST_TIMER,
	// MANNEQUIN, NONE). It is provenance for review authority, never a verdict
	// input on its own; an empty value means the forge reported no attribution
	// and a consumer that grants authority on association must treat it as
	// unattributed.
	AuthorAssociation string
}

// CourierNoticeMarkerPrefix is the first-line prefix of every Courier-authored
// notice comment: Courier writes it as the body's exact first line, never as
// model text and never carrying a secret. A consumer that must not read
// Courier's own writes as fresh participant feedback matches this prefix; the
// identity suffix after it is producer-defined.
const CourierNoticeMarkerPrefix = "<!-- courier-notice:"

// Comment is a provider-neutral comment on a pull request or work item.
type Comment struct {
	ID     string
	Author string
	Body   string
	URL    string
	// CreatedAt and UpdatedAt are the forge-reported RFC3339 publication and
	// last-edit times, when the forge provides them. A body edited in place
	// was republished at UpdatedAt.
	CreatedAt string
	UpdatedAt string
}

// Check is a provider-neutral CI/check result attached to a commit.
type Check struct {
	Name       string
	State      string
	Conclusion string
	URL        string
	// Output is the check's bounded log evidence: the provider's published
	// diagnostic output, cut to a fixed bound by the provider that reads
	// it. It is evidence for a report or a prompt, never an input to a
	// verdict: only Name and State classify a check.
	Output string
}

// CreatePullRequestInput is the provider-neutral request to open a pull
// request.
type CreatePullRequestInput struct {
	Repo     string
	Title    string
	Head     string // Legacy provider-native head selector.
	HeadRepo string
	HeadRef  string
	Base     string
	Body     string
	Draft    bool
}

// UpdatePullRequestInput is the provider-neutral request to update a pull
// request. A field left at its zero value is left unchanged by the provider.
//
// Draft state is deliberately not part of this contract: it is set at
// creation time, and providers such as GitHub do not support draft mutation
// through their update endpoint.
type UpdatePullRequestInput struct {
	Title string
	Body  string
	State string
}

// ProviderConfig is the forge-agnostic configuration for a provider. It is
// deliberately independent of LaneProfile: LaneProfile describes hardware and
// model lanes, never the forge or its credentials.
//
// CredentialRef is a reference that the broker resolves into a real
// credential. It must not itself be a secret, and a resolved credential is
// never returned through this package.
type ProviderConfig struct {
	Name          string
	Endpoint      string
	CredentialRef string
}

// Provider is the forge boundary used by the core. It is the only way the core
// reads or writes forge state. The contract deliberately omits any merge or
// raw-passthrough verb: merging is a human gate, and a raw request would let a
// provider smuggle in forge-specific behavior the core must never see.
//
// A provider implements the operations it supports and returns ErrUnsupported
// for the rest; Capabilities advertises which are usable up front.
// Repository is a provider-canonical repository identity and its default ref.
type Repository struct {
	ID         string
	Canonical  string
	DefaultRef string
}

// RefState is the live state of an exact branch ref. Exists distinguishes an
// absent ref from a read that could not establish its state.
type RefState struct {
	Ref    string
	OID    string
	Exists bool
}

// Protection describes whether the provider can authoritatively establish
// effective write protection for a ref and credential.
type Protection struct {
	Protected bool
}

// RepositoryPolicyProvider exposes the typed reads needed to resolve and
// validate publication policy. It is separate from Provider so existing forge
// adapters need not claim semantics they cannot support.
type RepositoryPolicyProvider interface {
	ResolveRepository(context.Context, string) (Repository, error)
	ReadRef(context.Context, Repository, string) (RefState, error)
	ReadEffectiveProtection(context.Context, Repository, string) (Protection, error)
	CanWriteRepository(context.Context, Repository) (bool, error)
}

// PullRequestHeadLister lists all pull requests that may share a head branch.
// Implementations must include every state; callers compare full head identity.
type PullRequestHeadLister interface {
	ListPullRequestsByHead(context.Context, PullRequestRef, string, string) ([]PullRequest, error)
}

// WorkItemKind selects which forge objects a labeled listing returns. A
// forge's issues endpoint commonly serves both issues and pull requests, so
// the caller states the kind it wants and the provider filters exactly.
type WorkItemKind string

const (
	WorkItemKindIssue       WorkItemKind = "issue"
	WorkItemKindPullRequest WorkItemKind = "pull-request"
)

// LabeledWorkItemLister optionally lists open work items carrying a given
// label in one repository. Implementations return only currently open items
// of exactly the requested kind — a pull request never appears in an issue
// listing and an issue never appears in a pull-request listing — and each
// returned WorkItem carries its repository and forge-native ID. It is the
// typed read behind label-driven source adapters; without it such an adapter
// has no discovery, so a provider that cannot list by label must not claim
// the capability.
type LabeledWorkItemLister interface {
	ListWorkItemsByLabel(context.Context, string /* repo */, string /* label */, WorkItemKind) ([]WorkItem, error)
}

// WorkItemLabelMutator optionally removes one label from one work item. The
// removal is idempotent: removing a label the item no longer carries is
// success, never an error, because a settled run must be able to retire its
// trigger label on every retry without inventing a distinct failure. It is
// the typed write behind label-driven source adapters; no other label
// mutation is part of the contract.
type WorkItemLabelMutator interface {
	RemoveWorkItemLabel(context.Context, WorkItemRef, string /* label */) error
}

// PublisherResolver optionally reports the forge login the provider's current
// credential publishes as. Supporting it is not universal: a credential that
// cannot vouch for its own identity simply does not implement this, and a
// consumer reconciling one managed body must then withhold rather than accept
// an attributed marker it cannot tie to its own publisher.
type PublisherResolver interface {
	// AuthenticatedPublisher reports the login the provider's credential
	// authenticates as for the owner/name repository the identity is resolved
	// for: a publishing identity is a property of a credential and a
	// repository, not of the credential alone. An empty login means the
	// credential cannot provide a trustworthy publisher identity, which a
	// caller must read as unknown.
	AuthenticatedPublisher(ctx context.Context, repo string) (string, error)
}

// Provider interface remains the model-influenced forge surface.
type Provider interface {
	// Config returns the provider's forge-agnostic configuration. It never
	// includes a resolved credential.
	Config() ProviderConfig
	// Capabilities reports the operations this provider registers and whether
	// each is currently available.
	Capabilities() Capabilities

	// ReadWorkItem reads a work item (issue/ticket) by reference. For forges
	// with numeric issue identities the reference ID is the decimal issue
	// number — the same identity a CoderRun pins in its immutable spec.
	ReadWorkItem(context.Context, WorkItemRef) (WorkItem, error)
	// ReadPullRequest reads a pull/merge request by reference.
	ReadPullRequest(context.Context, PullRequestRef) (PullRequest, error)
	// ListReviews lists the reviews on a pull/merge request.
	ListReviews(context.Context, PullRequestRef) ([]Review, error)
	// ListComments lists the comments on a pull/merge request.
	ListComments(context.Context, PullRequestRef) ([]Comment, error)
	// ReadChecks lists the CI/check results attached to the given head commit
	// of a pull/merge request.
	ReadChecks(context.Context, PullRequestRef, string /* headSHA */) ([]Check, error)

	// CreatePullRequest opens a new pull/merge request.
	CreatePullRequest(context.Context, CreatePullRequestInput) (PullRequest, error)
	// UpdatePullRequest applies the non-zero fields of the input to a pull
	// request and returns the updated request.
	UpdatePullRequest(context.Context, PullRequestRef, UpdatePullRequestInput) (PullRequest, error)
	// CommentPullRequest adds a comment to a pull/merge request.
	CommentPullRequest(context.Context, PullRequestRef, string /* body */) (Comment, error)
	// CommentWorkItem adds a comment to a work item (issue/ticket).
	CommentWorkItem(context.Context, WorkItemRef, string /* body */) (Comment, error)
}
