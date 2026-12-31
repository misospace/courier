package readapi

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

func TestProjectRunDetailCapacityParkSurfacesBoundedWaitingState(t *testing.T) {
	now := time.Date(2026, 10, 13, 12, 20, 0, 0, time.UTC)
	parkedAt := metav1.NewTime(now.Add(-5 * time.Minute))
	expires := metav1.NewTime(now.Add(30 * time.Minute))
	run := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "parked", Namespace: "runs"},
		Spec:       courierv1alpha1.CoderRunSpec{Mode: courierv1alpha1.ModeResolveIssue, Source: "dispatch", WorkItemID: "w", Repo: "acme/widgets", Ref: 1, Lane: "pool"},
		Status: courierv1alpha1.CoderRunStatus{
			Phase: courierv1alpha1.PhaseBlockedExternal,
			CapacityPark: &courierv1alpha1.CapacityParkState{
				State:              courierv1alpha1.CapacityParkParked,
				ParkedAt:           parkedAt,
				WaitReason:         "capacity-cooldown",
				CheckpointValid:    true,
				CheckpointDigest:   "sha256:" + strings.Repeat("a", 64),
				WorkState:          "pushed",
				Branch:             "courier/acme/widgets/issue-1",
				LastCommit:         "abc123",
				SourceOwnership:    courierv1alpha1.CapacityParkOwnershipRetained,
				SourceGeneration:   "gen-7",
				OwnershipExpiresAt: &expires,
				WritersDrained:     true,
				WakeAttempts:       1,
				MaxWakeAttempts:    3,
				LastWakeReason:     "capacity-available",
				RecoveryResult:     "resumed",
				ResumeEligible:     true,
			},
		},
	}
	detail := ProjectRunDetail(run, Options{Now: now})
	if detail.CapacityPark == nil {
		t.Fatal("capacityPark missing from projected run detail")
	}
	park := detail.CapacityPark
	if park.State != "parked" || park.WaitReason != "capacity-cooldown" || !park.CheckpointValid ||
		park.ParkedAgeSeconds != 300 || park.SourceOwnership != "retained" ||
		park.WakeAttempts != 1 || park.MaxWakeAttempts != 3 || park.LastWakeReason != "capacity-available" ||
		park.RecoveryResult != "resumed" || !park.ResumeEligible || !park.WritersDrained {
		t.Fatalf("capacity park projection = %#v", park)
	}
	if park.CheckpointDigest != "sha256:"+strings.Repeat("a", 64) || park.OwnershipExpiresAt == nil {
		t.Fatalf("capacity park identity = %#v", park)
	}
}
