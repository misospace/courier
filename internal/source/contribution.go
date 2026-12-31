package source

import (
	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// Translating a source's own durable context into it is that source's job (see
// ContributionContext). The generic renderer receives only this bounded,
// source-neutral shape: it never parses source-owned context and never learns
// a source's context key. The Goal is untrusted task data — it grants no
// repository authority, mutates no policy, selects no credential, and moves no
// publication target.
type ContributionExecution struct {
	// Goal is the admitted objective, carried verbatim from the source's
	// validated admission so every relaunch renders the same coordinator goal.
	Goal string
	// BaseRef is the base branch the contribution was admitted against.
	BaseRef string
}

// ContributionContext is the optional source-adapter surface that supplies a
// contribute-mode run's execution input (#624). An adapter that materializes
// contribute runs decodes its own durable source context into the
// source-neutral input the goal renderer needs. Decoding must read durable run
// state alone — no source or forge contact — so a resume or relaunch renders
// the identical goal, and must fail closed with a specific reason when required
// context is missing or malformed, so no coordinator launches without an
// admitted objective.
type ContributionContext interface {
	ContributionExecution(run *courierv1alpha1.CoderRun) (ContributionExecution, error)
}
