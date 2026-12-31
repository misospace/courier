package controller

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/branch"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/source"
)

var (
	ErrSourceRegistryRequired = errors.New("coderun controller: source registry is required")
	ErrUnknownSource          = errors.New("coderun controller: unknown source")
	ErrMissingWorkItemID      = errors.New("coderun controller: work item ID is required")
	ErrPRHeadResolverRequired = errors.New("coderun controller: fix-pr head resolver is required")
	ErrEmptyResolvedBranch    = errors.New("coderun controller: branch resolver returned an empty branch")
	// ErrHeadRepositoryGone reports that a fix-pr run's pull request no longer
	// names a head repository — typically a fork deleted after the run was
	// filed. The condition is permanent for the pull request's current head,
	// so callers terminate NeedsHuman instead of cycling claim and release.
	ErrHeadRepositoryGone = errors.New("coderun controller: pull request head repository is missing")
	// ErrContributionContextUnsupported reports that the source owning a run
	// supplies no contribution execution surface at all. It is reported as an
	// ordinary error, like any other unresolved source, because a later
	// deployment can wire an adapter that does; see launchContribution for what
	// a contribute run treats as permanent.
	ErrContributionContextUnsupported = errors.New("coderun controller: source does not supply a contribution execution context")
)

// SourceRegistry keeps source adapters behind the source name persisted in a
// CoderRun spec. The registry is deliberately explicit: source identity must
// never be inferred from a Kubernetes name or numeric ref.
type SourceRegistry struct {
	Adapters map[string]source.Adapter
}

// NewSourceRegistry constructs a registry keyed by adapter name.
func NewSourceRegistry(adapters map[string]source.Adapter) *SourceRegistry {
	registry := &SourceRegistry{Adapters: make(map[string]source.Adapter, len(adapters))}
	for name, adapter := range adapters {
		registry.Adapters[name] = adapter
	}
	return registry
}

// Register adds or replaces an adapter under name.
func (r *SourceRegistry) Register(name string, adapter source.Adapter) {
	if r == nil || strings.TrimSpace(name) == "" || adapter == nil {
		return
	}
	if r.Adapters == nil {
		r.Adapters = make(map[string]source.Adapter)
	}
	r.Adapters[name] = adapter
}

// ConfiguredSourceNames returns the distinct source names an adapter in this
// registry can stamp onto a run's spec.source. A registry key is either a bare
// source name or a "source:agent" compound (dispatch and cron bind one adapter
// per agent or lane), and lookupRun resolves a run through exactly that pair,
// so the base name before the first ':' is the spec.source value the key
// serves. The list is sorted and deduplicated, and nil when no key carries a
// usable base name: it is an inventory of configured
// source names, not of adapters, so several bindings under one source name
// contribute one entry. Built-in adapters registered unconditionally are
// always in the inventory: their source names resolve in every deployment, so
// an Empty read model entry for one states "configured, no runs yet", never
// "unused configuration" — the inventory describes what the process can
// serve, not what has run.
func (r *SourceRegistry) ConfiguredSourceNames() []string {
	if r == nil {
		return nil
	}
	seen := make(map[string]bool, len(r.Adapters))
	names := make([]string, 0, len(r.Adapters))
	for key := range r.Adapters {
		base, _, _ := strings.Cut(key, ":")
		if base == "" || seen[base] {
			continue
		}
		seen[base] = true
		names = append(names, base)
	}
	if len(names) == 0 {
		return nil
	}
	sort.Strings(names)
	return names
}

func (r *SourceRegistry) lookup(name string) (source.Adapter, error) {
	if r == nil {
		return nil, ErrSourceRegistryRequired
	}
	adapter, ok := r.Adapters[name]
	if !ok || adapter == nil {
		return nil, fmt.Errorf("%w: %q", ErrUnknownSource, name)
	}
	return adapter, nil
}

func (r *SourceRegistry) lookupRun(run *courierv1alpha1.CoderRun) (source.Adapter, error) {
	if run == nil {
		return nil, fmt.Errorf("%w: nil run", ErrUnknownSource)
	}
	if run.Spec.SourceAgent != "" {
		return r.lookup(run.Spec.Source + ":" + run.Spec.SourceAgent)
	}
	return r.lookup(run.Spec.Source)
}

// ContributionExecution resolves the adapter owning the run and asks it for the
// source-neutral execution input its own durable context encodes (#624). The
// registry never decodes source context itself: an adapter that materializes
// contribute runs implements executor.ContributionContext, and a source that
// does not fails closed here. That is what keeps core from ever learning a
// source's context key while still refusing to launch a contribute coordinator
// with no admitted objective.
func (r *SourceRegistry) ContributionExecution(run *courierv1alpha1.CoderRun) (executor.ContributionExecution, error) {
	adapter, err := r.lookupRun(run)
	if err != nil {
		return executor.ContributionExecution{}, err
	}
	provider, ok := adapter.(executor.ContributionContext)
	if !ok {
		return executor.ContributionExecution{}, fmt.Errorf("%w: source %q", ErrContributionContextUnsupported, run.Spec.Source)
	}
	return provider.ContributionExecution(run)
}

// launchContribution resolves the contribution execution input one launch
// renders into the coordinator goal, and is empty for every run that carries
// its whole goal in the spec.
//
// A refusal from the adapter owning the run is permanent: the context it
// refused lives in the immutable spec, so the run terminalizes NeedsHuman with
// that reason rather than relaunching without an objective. A failure to reach
// an owning adapter at all — no registry wired, no adapter registered under the
// run's source, a source that supplies no contribution surface — is reported as
// an ordinary error, exactly as every other unresolved source is, because a
// later deployment can wire it.
func launchContribution(registry *SourceRegistry, run *courierv1alpha1.CoderRun) (executor.ContributionExecution, error) {
	if run.Spec.Mode != courierv1alpha1.ModeContribute {
		return executor.ContributionExecution{}, nil
	}
	contribution, err := registry.ContributionExecution(run)
	if err == nil {
		return contribution, nil
	}
	if errors.Is(err, ErrSourceRegistryRequired) || errors.Is(err, ErrUnknownSource) || errors.Is(err, ErrContributionContextUnsupported) {
		return executor.ContributionExecution{}, err
	}
	return executor.ContributionExecution{}, secureNeedsHuman(contributionContextReason, "%v", err)
}

// HeadRef identifies the exact head of a pull request: the repository that
// owns the branch, the branch itself, and the head commit. A fix-pr run must
// prepare from this identity rather than resolving a branch by name alone.
// BaseRef names the pull request's live target ref — the base the request
// currently targets, a stacked or fork request included — so a consumer can
// pin the same base the pull request names instead of a deployment default.
// It is empty when the resolution did not read a pull request that names a
// base.
type HeadRef struct {
	Repo    string
	Branch  string
	SHA     string
	BaseRef string
}

// ExistingPRHeadResolver resolves the head currently attached to an
// existing pull request. A fix-pr run must use this injected source/forge
// lookup; it must never synthesize a branch from the PR number.
type ExistingPRHeadResolver interface {
	ResolveHead(context.Context, *courierv1alpha1.CoderRun) (HeadRef, error)
}

// ExistingPRHeadResolverFunc adapts a function to ExistingPRHeadResolver.
type ExistingPRHeadResolverFunc func(context.Context, *courierv1alpha1.CoderRun) (HeadRef, error)

func (f ExistingPRHeadResolverFunc) ResolveHead(ctx context.Context, run *courierv1alpha1.CoderRun) (HeadRef, error) {
	return f(ctx, run)
}

// BranchHeadResolver reads the live commit a work branch currently points
// at. found reports whether the branch exists; a branch that has not been
// created yet reports found=false with no error, so first claims for new
// work are not failed by an absent branch.
type BranchHeadResolver interface {
	ResolveBranchHead(context.Context, string, string) (sha string, found bool, err error)
}

// BranchHeadResolverFunc adapts a function to BranchHeadResolver.
type BranchHeadResolverFunc func(context.Context, string, string) (string, bool, error)

func (f BranchHeadResolverFunc) ResolveBranchHead(ctx context.Context, repo, branch string) (string, bool, error) {
	return f(ctx, repo, branch)
}

func sourceWorkItem(run *courierv1alpha1.CoderRun) (source.WorkItem, error) {
	if run == nil || strings.TrimSpace(run.Spec.WorkItemID) == "" {
		return source.WorkItem{}, ErrMissingWorkItemID
	}
	context := run.Spec.SourceContext
	// Receipts are persisted after claim; prefer them when rebuilding a work item
	// so retries and settlement retain the source-issued fencing token.
	if run.Status.SourceReceipt != "" {
		context = run.Status.SourceReceipt
	}
	return source.WorkItem{
		ID:      run.Spec.WorkItemID,
		Context: context,
		Mode:    string(run.Spec.Mode),
		Repo:    run.Spec.Repo,
		Ref:     run.Spec.Ref,
		Lane:    run.Spec.Lane,
		Debug:   run.Spec.Debug,
		// The durable brief rides the work item so the admission claim can echo
		// it back as the escalation-hand-off acknowledgment (#1169). The work ID
		// carries only the brief's digest, never its text (#1169 review).
		InboundEscalationBrief: inboundBriefFromAPI(run.Spec.InboundEscalationBrief),
	}, nil
}

// inboundBriefFromAPI converts the run spec's persisted brief back to the
// source-neutral form (#1169). The spec copy was already bounded to the
// delivering peer's contract, so the conversion copies values whole and is the
// inverse of the runner's spec conversion.
func inboundBriefFromAPI(brief *courierv1alpha1.InboundEscalationBrief) *source.InboundEscalationBrief {
	if brief == nil {
		return nil
	}
	return &source.InboundEscalationBrief{
		Target:                 brief.Target,
		DecisionNeeded:         brief.DecisionNeeded,
		AlternativesConsidered: append([]string(nil), brief.AlternativesConsidered...),
		Evidence:               brief.Evidence,
		WorkCompleted:          brief.WorkCompleted,
	}
}

func resolveRunBranch(ctx context.Context, run *courierv1alpha1.CoderRun, resolver ExistingPRHeadResolver) (HeadRef, error) {
	if run == nil {
		return HeadRef{}, ErrEmptyResolvedBranch
	}
	switch run.Spec.Mode {
	case courierv1alpha1.ModeResolveIssue:
		resolved := branch.ResolveIssueBranch(run.Spec.Repo, run.Spec.Ref)
		if resolved == "" {
			return HeadRef{}, fmt.Errorf("%w: resolve-issue", ErrEmptyResolvedBranch)
		}
		return HeadRef{Repo: run.Spec.Repo, Branch: resolved}, nil
	case courierv1alpha1.ModeFixPR, courierv1alpha1.ModeRebase:
		// A rebase run resolves the same live PR identity a fix-pr run does
		// (#715): the head repository, branch, and commit, plus the live base
		// ref the pull request targets. The rebase execution path pins its
		// lease to the resolved head and rebase-only work never re-targets a
		// different PR than the one admission read.
		if resolver == nil {
			return HeadRef{}, ErrPRHeadResolverRequired
		}
		head, err := resolver.ResolveHead(ctx, run)
		if err != nil {
			return HeadRef{}, err
		}
		if strings.TrimSpace(head.Branch) == "" {
			return HeadRef{}, ErrEmptyResolvedBranch
		}
		if strings.TrimSpace(head.Repo) == "" {
			return HeadRef{}, fmt.Errorf("%w: %s head repository is empty", ErrHeadRepositoryGone, run.Spec.Mode)
		}
		return head, nil
	case courierv1alpha1.ModeContribute:
		if strings.TrimSpace(run.Spec.WorkRepo) == "" {
			return HeadRef{}, fmt.Errorf("%w: contribute requires spec.workRepo", ErrEmptyResolvedBranch)
		}
		resolved := branch.ResolveGoalBranch(run.Spec.Repo, run.Spec.WorkItemID)
		if resolved == "" {
			return HeadRef{}, fmt.Errorf("%w: contribute", ErrEmptyResolvedBranch)
		}
		// The branch re-derives purely from the immutable spec (base repo plus
		// idempotency key), so a restart re-derives the same branch. The head
		// repository is the approved fork named by spec.workRepo, not the base,
		// and the goal branch is a mutable branch ref: no head commit is
		// resolved at claim, so SHA stays empty.
		return HeadRef{Repo: run.Spec.WorkRepo, Branch: resolved}, nil
	default:
		return HeadRef{}, fmt.Errorf("%w: unsupported mode %q", ErrEmptyResolvedBranch, run.Spec.Mode)
	}
}
