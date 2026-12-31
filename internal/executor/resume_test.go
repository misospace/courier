package executor

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// resumeCheckpointFixture is the durable checkpoint a capacity-parked
// predecessor leaves behind: the plan, the briefs it completed, and the
// coordination budget it consumed.
func resumeCheckpointFixture() *courierv1alpha1.Checkpoint {
	return &courierv1alpha1.Checkpoint{
		Plan: "1. finish the remaining work",
		CompletedBriefs: []courierv1alpha1.Brief{
			{ID: "b1", Summary: "implement the fix", Commit: "def456"},
		},
		Budget: &courierv1alpha1.CheckpointBudget{ToolCallsUsed: 12, WallClockSecondsUsed: 90},
	}
}

// TestResumeCheckpointRoundTripsThroughEnv pins the restart contract (#934):
// the operator pins the checkpoint into the pod env at admission, and the
// control pod reconstructs the identical checkpoint from that environment —
// never a re-read of the live run.
func TestResumeCheckpointRoundTripsThroughEnv(t *testing.T) {
	inv := Invocation{
		RunName: "r", Namespace: "n", Ref: 1, Goal: "g", Model: "m", Workspace: "/w",
		Mode:   courierv1alpha1.ModeResolveIssue,
		Resume: resumeCheckpointFixture(),
	}
	values := contextEnvValues(t, inv)
	raw, ok := values[EnvResumeCheckpoint]
	if !ok {
		t.Fatalf("%s missing from the run context", EnvResumeCheckpoint)
	}
	decoded, err := InvocationFromEnv(func(name string) string { return values[name] })
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded.Resume, inv.Resume) {
		t.Fatalf("reconstructed checkpoint = %+v, want %+v", decoded.Resume, inv.Resume)
	}
	if !strings.Contains(raw, "finish the remaining work") {
		t.Fatalf("%s = %q, want the checkpoint's plan", EnvResumeCheckpoint, raw)
	}
}

// TestRunContextEnvironmentCarriesResumeCheckpointOnlyWhenPresent pins that
// the checkpoint travels only when the run carries one: absence is meaningful
// to the reconstruction boundary, never an empty stand-in.
func TestRunContextEnvironmentCarriesResumeCheckpointOnlyWhenPresent(t *testing.T) {
	inv := Invocation{
		RunName: "r", Namespace: "n", Ref: 1, Goal: "g", Model: "m", Workspace: "/w",
		Mode: courierv1alpha1.ModeResolveIssue,
	}
	for _, env := range RunContextEnvironment(inv) {
		if env.Name == EnvResumeCheckpoint {
			t.Fatal("a run with no checkpoint must not emit the resume checkpoint")
		}
	}
}

// TestInvocationFromEnvRejectsMalformedResumeCheckpoint pins the fail-closed
// reconstruction: a malformed checkpoint is a configuration failure the
// control pod must surface, never a session that silently resumes from
// nothing.
func TestInvocationFromEnvRejectsMalformedResumeCheckpoint(t *testing.T) {
	values := map[string]string{
		"COURIER_RUN_NAME": "r", "COURIER_RUN_NAMESPACE": "n", "COURIER_MODE": "resolve-issue",
		"COURIER_REF": "1", "COURIER_GOAL": "g", "COURIER_MODEL": "m", "COURIER_WORKSPACE": "/w",
		EnvResumeCheckpoint: "{not a checkpoint",
	}
	_, err := InvocationFromEnv(func(name string) string { return values[name] })
	if !errors.Is(err, ErrInvalidResumeCheckpoint) {
		t.Fatalf("malformed checkpoint error = %v, want ErrInvalidResumeCheckpoint", err)
	}

	// The legacy environment keeps its shape: no checkpoint, no error.
	delete(values, EnvResumeCheckpoint)
	legacy, err := InvocationFromEnv(func(name string) string { return values[name] })
	if err != nil {
		t.Fatal(err)
	}
	if legacy.Resume != nil {
		t.Fatalf("legacy env reconstructed checkpoint %+v, want nil", legacy.Resume)
	}
}

// TestResumeCheckpointSelectsOnlyVerifiedAuthority pins the selection table
// (#934): the successor's own spec record wins when it verifies, a run
// resuming its own park record falls back to the status checkpoint, and
// anything that does not verify resumes nothing.
func TestResumeCheckpointSelectsOnlyVerifiedAuthority(t *testing.T) {
	checkpoint := resumeCheckpointFixture()
	digest := courierv1alpha1.CheckpointDigest(checkpoint)

	specResume := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-1", Namespace: "courier-system"},
		Spec: courierv1alpha1.CoderRunSpec{
			Mode:   courierv1alpha1.ModeResolveIssue,
			Ref:    7,
			Resume: &courierv1alpha1.CapacityResume{Checkpoint: checkpoint, CheckpointDigest: digest},
		},
	}
	if got := resumeCheckpoint(specResume); got != checkpoint {
		t.Fatalf("selected checkpoint = %+v, want the verified spec record", got)
	}

	// The spec record and the run's own park record are independent inputs,
	// so each case states both rather than deriving one from the other.
	withPark := func(resumeDigest string, park *courierv1alpha1.CapacityParkState) *courierv1alpha1.CoderRun {
		run := &courierv1alpha1.CoderRun{
			ObjectMeta: metav1.ObjectMeta{Name: "run-1", Namespace: "courier-system"},
			Spec: courierv1alpha1.CoderRunSpec{
				Mode: courierv1alpha1.ModeResolveIssue,
				Ref:  7,
				Resume: &courierv1alpha1.CapacityResume{
					Checkpoint:       checkpoint,
					CheckpointDigest: resumeDigest,
				},
			},
		}
		run.Status.CapacityPark = park
		return run
	}

	mismatched := "sha256:" + strings.Repeat("0", 64)
	if got := resumeCheckpoint(withPark(mismatched, nil)); got != nil {
		t.Fatalf("selected checkpoint = %+v, want none for a digest mismatch", got)
	}

	discarded := &courierv1alpha1.CapacityParkState{State: courierv1alpha1.CapacityParkDiscarded}
	if got := resumeCheckpoint(withPark(digest, discarded)); got != nil {
		t.Fatalf("selected checkpoint = %+v, want none for a discarded park", got)
	}

	parked := &courierv1alpha1.CapacityParkState{State: courierv1alpha1.CapacityParkParked}
	if got := resumeCheckpoint(withPark(digest, parked)); got != nil {
		t.Fatalf("selected checkpoint = %+v, want none outside the resuming launch", got)
	}
	resumingSpec := &courierv1alpha1.CapacityParkState{State: courierv1alpha1.CapacityParkResuming}
	if got := resumeCheckpoint(withPark(digest, resumingSpec)); got != checkpoint {
		t.Fatalf("selected checkpoint = %+v, want the verified spec record", got)
	}

	// A run resuming its own park record reads the checkpoint in its status.
	newer := &courierv1alpha1.Checkpoint{Plan: "newer second-park checkpoint"}
	resuming := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-2", Namespace: "courier-system"},
		Spec:       courierv1alpha1.CoderRunSpec{Mode: courierv1alpha1.ModeResolveIssue, Ref: 7, Resume: &courierv1alpha1.CapacityResume{Checkpoint: checkpoint, CheckpointDigest: digest}},
		Status: courierv1alpha1.CoderRunStatus{
			Checkpoint: newer,
			CapacityPark: &courierv1alpha1.CapacityParkState{
				State:            courierv1alpha1.CapacityParkResuming,
				CheckpointValid:  true,
				CheckpointDigest: courierv1alpha1.CheckpointDigest(newer),
			},
		},
	}
	if got := resumeCheckpoint(resuming); got != newer {
		t.Fatalf("selected checkpoint = %+v, want the newer verified status checkpoint", got)
	}
	resuming.Status.CapacityPark.CheckpointDigest = "sha256:" + strings.Repeat("1", 64)
	if got := resumeCheckpoint(resuming); got != checkpoint {
		t.Fatalf("selected checkpoint = %+v, want the verified spec fallback", got)
	}

	invalid := &courierv1alpha1.CapacityParkState{
		State:            courierv1alpha1.CapacityParkResuming,
		CheckpointValid:  false,
		CheckpointDigest: digest,
	}
	resumingInvalid := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-2", Namespace: "courier-system"},
		Spec:       courierv1alpha1.CoderRunSpec{Mode: courierv1alpha1.ModeResolveIssue, Ref: 7},
		Status: courierv1alpha1.CoderRunStatus{
			Checkpoint:   checkpoint,
			CapacityPark: invalid,
		},
	}
	if got := resumeCheckpoint(resumingInvalid); got != nil {
		t.Fatalf("selected checkpoint = %+v, want none for an invalid checkpoint", got)
	}

	stale := &courierv1alpha1.CapacityParkState{
		State:            courierv1alpha1.CapacityParkResuming,
		CheckpointValid:  true,
		CheckpointDigest: "sha256:" + strings.Repeat("1", 64),
	}
	resumingStale := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-2", Namespace: "courier-system"},
		Spec:       courierv1alpha1.CoderRunSpec{Mode: courierv1alpha1.ModeResolveIssue, Ref: 7},
		Status: courierv1alpha1.CoderRunStatus{
			Checkpoint:   checkpoint,
			CapacityPark: stale,
		},
	}
	if got := resumeCheckpoint(resumingStale); got != nil {
		t.Fatalf("selected checkpoint = %+v, want none for a stale digest", got)
	}

	settled := &courierv1alpha1.CapacityParkState{
		State:            courierv1alpha1.CapacityParkSettled,
		CheckpointValid:  true,
		CheckpointDigest: digest,
	}
	resumingSettled := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-2", Namespace: "courier-system"},
		Spec:       courierv1alpha1.CoderRunSpec{Mode: courierv1alpha1.ModeResolveIssue, Ref: 7},
		Status: courierv1alpha1.CoderRunStatus{
			Checkpoint:   checkpoint,
			CapacityPark: settled,
		},
	}
	if got := resumeCheckpoint(resumingSettled); got != nil {
		t.Fatalf("selected checkpoint = %+v, want none outside a resuming park", got)
	}

	// A run with no park and no spec record resumes nothing.
	ordinary := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-3", Namespace: "courier-system"},
		Spec:       courierv1alpha1.CoderRunSpec{Mode: courierv1alpha1.ModeResolveIssue, Ref: 7},
	}
	if got := resumeCheckpoint(ordinary); got != nil {
		t.Fatalf("selected checkpoint = %+v, want none for an ordinary run", got)
	}
}

// TestNewInvocationCarriesResumeCheckpoint pins that the invocation carries
// the verified checkpoint and nothing else: an ordinary run resumes nothing.
func TestNewInvocationCarriesResumeCheckpoint(t *testing.T) {
	checkpoint := resumeCheckpointFixture()
	run := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-1", Namespace: "courier-system"},
		Spec: courierv1alpha1.CoderRunSpec{
			Mode:   courierv1alpha1.ModeResolveIssue,
			Repo:   "acme/widgets",
			Ref:    7,
			Resume: &courierv1alpha1.CapacityResume{Checkpoint: checkpoint, CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint)},
		},
	}
	lane := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "local", Namespace: "courier-system"},
		Spec:       courierv1alpha1.LaneProfileSpec{Roles: map[string]string{"coordinator": "m1"}},
	}
	inv, err := NewInvocation(run, lane, "/workspace")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(inv.Resume, checkpoint) {
		t.Fatalf("invocation checkpoint = %+v, want %+v", inv.Resume, checkpoint)
	}

	run.Spec.Resume.CheckpointDigest = "sha256:" + strings.Repeat("0", 64)
	unverified, err := NewInvocation(run, lane, "/workspace")
	if err != nil {
		t.Fatal(err)
	}
	if unverified.Resume != nil {
		t.Fatalf("invocation checkpoint = %+v, want none for an unverified checkpoint", unverified.Resume)
	}
}

// TestGoalCarriesBoundedCapacityResumeContract pins the contract a resumed
// coordinator receives (#934): the durable checkpoint as the only earlier
// state, the plan and completed briefs, the consumed budget, and the
// refusals — no repeated brief, no claimed workspace bytes, no restart of the
// task.
func TestGoalCarriesBoundedCapacityResumeContract(t *testing.T) {
	checkpoint := resumeCheckpointFixture()
	run := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-1", Namespace: "courier-system"},
		Spec: courierv1alpha1.CoderRunSpec{
			Mode: courierv1alpha1.ModeResolveIssue,
			Ref:  7,
			Resume: &courierv1alpha1.CapacityResume{
				Checkpoint:       checkpoint,
				CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint),
			},
		},
	}
	goal, err := Goal(run)
	if err != nil {
		t.Fatalf("Goal() error = %v", err)
	}
	for _, fragment := range []string{
		"Capacity-resume contract",
		"the durable checkpoint below is the only state of the earlier work",
		"no earlier conversation continues",
		"This is a new model session",
		"1. finish the remaining work",
		"- b1: implement the fix (commit: def456)",
		"Consumed coordination budget so far: 12 tool calls, 90 wall-clock seconds.",
		"Do not: re-dispatch or repeat a completed brief ID",
		"the workspace is re-seeded from the run branch",
		"uncommitted bytes are not captured",
	} {
		if !strings.Contains(goal, fragment) {
			t.Fatalf("resume goal %q missing fragment %q", goal, fragment)
		}
	}
}

// TestGoalWithoutResumeCheckpointIsUnchanged pins that an ordinary run's
// goal stays byte-identical: the resume contract is driven by the verified
// checkpoint's presence, not by the mode.
func TestGoalWithoutResumeCheckpointIsUnchanged(t *testing.T) {
	run := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-1", Namespace: "courier-system"},
		Spec:       courierv1alpha1.CoderRunSpec{Mode: courierv1alpha1.ModeResolveIssue, Ref: 7},
	}
	goal, err := Goal(run)
	if err != nil {
		t.Fatalf("Goal() error = %v", err)
	}
	if strings.Contains(goal, "Capacity-resume contract") {
		t.Fatalf("ordinary goal carries the resume contract: %q", goal)
	}

	// A run whose checkpoint does not verify keeps the ordinary goal: a
	// stale checkpoint is never a starting state.
	checkpoint := resumeCheckpointFixture()
	unverified := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-1", Namespace: "courier-system"},
		Spec: courierv1alpha1.CoderRunSpec{
			Mode: courierv1alpha1.ModeResolveIssue,
			Ref:  7,
			Resume: &courierv1alpha1.CapacityResume{
				Checkpoint:       checkpoint,
				CheckpointDigest: "sha256:" + strings.Repeat("0", 64),
			},
		},
	}
	unverifiedGoal, err := Goal(unverified)
	if err != nil {
		t.Fatalf("Goal() error = %v", err)
	}
	if unverifiedGoal != goal {
		t.Fatalf("unverified checkpoint changed the goal:\n got %q\nwant %q", unverifiedGoal, goal)
	}
}

// TestGoalBoundsTheResumeCheckpoint pins the bounds of the resume contract:
// the plan and the briefs are cut, and every cut is marked so the coordinator
// can tell a cut context from a complete one.
func TestGoalBoundsTheResumeCheckpoint(t *testing.T) {
	plan := strings.Repeat("p", repairPlanMaxBytes*2)
	summary := strings.Repeat("s", repairBriefMaxBytes*4)
	checkpoint := &courierv1alpha1.Checkpoint{
		Plan:            plan,
		CompletedBriefs: []courierv1alpha1.Brief{{ID: "b1", Summary: summary, Commit: "def456"}},
	}
	run := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-1", Namespace: "courier-system"},
		Spec: courierv1alpha1.CoderRunSpec{
			Mode: courierv1alpha1.ModeResolveIssue,
			Ref:  7,
			Resume: &courierv1alpha1.CapacityResume{
				Checkpoint:       checkpoint,
				CheckpointDigest: courierv1alpha1.CheckpointDigest(checkpoint),
			},
		},
	}
	goal, err := Goal(run)
	if err != nil {
		t.Fatalf("Goal() error = %v", err)
	}
	if len(goal) > repairCheckpointMaxBytes+4096 {
		t.Fatalf("resume goal is %d bytes, want the checkpoint bounded", len(goal))
	}
	if !strings.Contains(goal, repairTruncated) {
		t.Fatalf("resume goal %q must mark the cut checkpoint", goal)
	}
	if strings.Contains(goal, plan) || strings.Contains(goal, summary) {
		t.Fatal("resume goal carries the whole unbounded plan or summary")
	}
}
