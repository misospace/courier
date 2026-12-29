package v1alpha1

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// Bounds on one durable checkpoint. The harness already keeps checkpoints
// compact; these bounds are the core's independent fail-closed check before a
// checkpoint is used as resumable authority.
const (
	MaxCheckpointPlanBytes         = 16 * 1024
	MaxCheckpointBriefs            = 64
	MaxCheckpointBriefIDBytes      = 128
	MaxCheckpointBriefSummaryBytes = 4096
	MaxCheckpointBriefCommitBytes  = 128
	MaxCheckpointJSONBytes         = 64 * 1024
)

// CheckpointDigest returns the canonical sha256 identity of a checkpoint.
// The form is "sha256:<hex>" over normalized plan, completed briefs, and
// consumed budget; nil and empty collections normalize identically so a
// status round-trip cannot change the digest.
func CheckpointDigest(checkpoint *Checkpoint) string {
	if checkpoint == nil {
		return ""
	}
	briefs := make([]Brief, 0, len(checkpoint.CompletedBriefs))
	briefs = append(briefs, checkpoint.CompletedBriefs...)
	var budget *CheckpointBudget
	if checkpoint.Budget != nil &&
		(checkpoint.Budget.ToolCallsUsed != 0 || checkpoint.Budget.WallClockSecondsUsed != 0) {
		budget = &CheckpointBudget{
			ToolCallsUsed:        checkpoint.Budget.ToolCallsUsed,
			WallClockSecondsUsed: checkpoint.Budget.WallClockSecondsUsed,
		}
	}
	canonical, err := json.Marshal(struct {
		Plan            string            `json:"plan,omitempty"`
		CompletedBriefs []Brief           `json:"completedBriefs"`
		Budget          *CheckpointBudget `json:"budget,omitempty"`
	}{
		Plan:            checkpoint.Plan,
		CompletedBriefs: briefs,
		Budget:          budget,
	})
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(canonical)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// CheckpointWithinBounds reports whether a checkpoint is structurally bounded
// enough to be treated as durable resumable authority. It claims nothing about
// whether the checkpoint captures uncommitted workspace bytes; that is the
// trusted workspace-safety evidence's separate decision.
func CheckpointWithinBounds(checkpoint *Checkpoint) bool {
	if checkpoint == nil {
		return false
	}
	if len(checkpoint.Plan) > MaxCheckpointPlanBytes {
		return false
	}
	if len(checkpoint.CompletedBriefs) > MaxCheckpointBriefs {
		return false
	}
	for i := range checkpoint.CompletedBriefs {
		brief := &checkpoint.CompletedBriefs[i]
		if len(brief.ID) > MaxCheckpointBriefIDBytes ||
			len(brief.Summary) > MaxCheckpointBriefSummaryBytes ||
			len(brief.Commit) > MaxCheckpointBriefCommitBytes {
			return false
		}
	}
	if checkpoint.Budget != nil &&
		(checkpoint.Budget.ToolCallsUsed < 0 || checkpoint.Budget.WallClockSecondsUsed < 0) {
		return false
	}
	encoded, err := json.Marshal(checkpoint)
	if err != nil || len(encoded) > MaxCheckpointJSONBytes {
		return false
	}
	return true
}
