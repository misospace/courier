package source

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// CapacityResumeGoalDigest hashes the immutable objective fields that
// authorize reusing a capacity checkpoint. Branch is resolved from the live
// head. Objective carries the adapter-resolved contribute objective, which
// lives in durable source context rather than the spec, so a changed
// contribution objective changes the digest even when every spec field
// matches. It is empty for non-contribute modes.
func CapacityResumeGoalDigest(spec courierv1alpha1.CoderRunSpec, branch, objective string) string {
	objectiveFields := struct {
		Mode              courierv1alpha1.Mode `json:"mode"`
		Repo              string               `json:"repo"`
		WorkRepo          string               `json:"workRepo"`
		Ref               int                  `json:"ref"`
		Branch            string               `json:"branch"`
		AssignmentKind    string               `json:"assignmentKind"`
		AssignmentReasons []string             `json:"assignmentReasons"`
		Objective         string               `json:"objective"`
	}{spec.Mode, spec.Repo, spec.WorkRepo, spec.Ref, branch, spec.AssignmentKind, spec.AssignmentReasons, objective}
	encoded, err := json.Marshal(objectiveFields)
	if err != nil {
		return ""
	}
	digest := sha256.Sum256(encoded)
	return "sha256:" + hex.EncodeToString(digest[:])
}

const maxCapacityResumeSpecBytes = 72 * 1024

func capacityResumeFromPredecessor(adapter Adapter, predecessor *courierv1alpha1.CoderRun) *courierv1alpha1.CapacityResume {
	if adapter == nil || predecessor == nil || !settledCapacityExhaustion(predecessor) {
		return nil
	}
	park := predecessor.Status.CapacityPark
	if park == nil || park.State != courierv1alpha1.CapacityParkSettled ||
		!park.CheckpointValid || !park.ResumeEligible {
		return nil
	}
	checkpoint := predecessor.Status.Checkpoint
	if checkpoint == nil || !courierv1alpha1.CheckpointWithinBounds(checkpoint) {
		return nil
	}
	digest := courierv1alpha1.CheckpointDigest(checkpoint)
	if digest == "" || park.CheckpointDigest == "" || digest != park.CheckpointDigest {
		return nil
	}
	if predecessor.Spec.Mode != courierv1alpha1.ModeResolveIssue &&
		predecessor.Spec.Mode != courierv1alpha1.ModeFixPR &&
		predecessor.Spec.Mode != courierv1alpha1.ModeContribute {
		return nil
	}
	if predecessor.Status.Branch == "" {
		return nil
	}
	workIdentity := ""
	if identifier, ok := adapter.(WorkIdentifier); ok {
		workIdentity = identifier.WorkIdentity(predecessor.Spec.WorkItemID)
	}
	objective := ""
	if predecessor.Spec.Mode == courierv1alpha1.ModeContribute {
		provider, ok := adapter.(ContributionContext)
		if !ok {
			return nil
		}
		execution, err := provider.ContributionExecution(predecessor)
		if err != nil || execution.Goal == "" {
			// A contribute checkpoint without a resolvable objective cannot
			// be bound to an identity; fail closed and resume nothing.
			return nil
		}
		objective = execution.Goal
	}
	resume := &courierv1alpha1.CapacityResume{
		PredecessorUID:   string(predecessor.UID),
		GoalDigest:       CapacityResumeGoalDigest(predecessor.Spec, predecessor.Status.Branch, objective),
		Checkpoint:       checkpoint.DeepCopy(),
		CheckpointDigest: digest,
		Mode:             predecessor.Spec.Mode,
		Repo:             predecessor.Spec.Repo,
		WorkRepo:         predecessor.Spec.WorkRepo,
		Ref:              predecessor.Spec.Ref,
		Source:           predecessor.Spec.Source,
		SourceAgent:      predecessor.Spec.SourceAgent,
		WorkIdentity:     workIdentity,
		Branch:           predecessor.Status.Branch,
		HeadSHA:          predecessor.Status.HeadSHA,
		PR:               predecessor.Status.PR,
		LastCommit:       predecessor.Status.LastCommit,
		LaneCompatDigest: park.LaneCompatDigest,
	}
	if !park.ParkedAt.IsZero() {
		parkedAt := park.ParkedAt
		resume.ParkedAt = &parkedAt
	}
	encoded, err := json.Marshal(resume)
	if err != nil || len(encoded) > maxCapacityResumeSpecBytes {
		return nil
	}
	return resume
}
