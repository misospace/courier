package controller

import (
	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// RebaseModelGrantContext is an optional source-adapter surface reporting
// whether one rebase run's durable source context carries the source's
// affirmative per-hand-out authorization for model-assisted conflict
// resolution (#924). An adapter that never grants, an unknown source, or an
// undecodable context reads as no authorization — the mechanical-only path —
// never as an error.
type RebaseModelGrantContext interface {
	RebaseModelGranted(run *courierv1alpha1.CoderRun) bool
}

// launchRebaseModelGrant asks the adapter owning the run for its per-hand-out
// model-assist grant; every unresolved lookup and unsupported adapter reads
// as no grant, so absence is the mechanical default rather than a refusal.
func launchRebaseModelGrant(registry *SourceRegistry, run *courierv1alpha1.CoderRun) bool {
	adapter, err := registry.lookupRun(run)
	if err != nil {
		return false
	}
	provider, ok := adapter.(RebaseModelGrantContext)
	if !ok {
		return false
	}
	return provider.RebaseModelGranted(run)
}
