package source

import (
	"encoding/json"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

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
	resume := &courierv1alpha1.CapacityResume{
		PredecessorUID:   string(predecessor.UID),
		GoalDigest:       courierv1alpha1.CapacityResumeGoalDigest(predecessor.Spec, predecessor.Status.Branch),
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
