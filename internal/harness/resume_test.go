package harness

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
)

// resumeFixture is the durable checkpoint a capacity-parked predecessor left
// behind: the plan, the briefs it completed, and the budget it consumed.
func resumeFixture() *courierv1alpha1.Checkpoint {
	return &courierv1alpha1.Checkpoint{
		Plan: "1. finish the remaining work",
		CompletedBriefs: []courierv1alpha1.Brief{
			{ID: "b0", Summary: "earlier work", Commit: "commit-0"},
		},
		Budget: &courierv1alpha1.CheckpointBudget{ToolCallsUsed: 7, WallClockSecondsUsed: 120},
	}
}

// TestBriefRegistrySeedsCompletedBriefs pins the ledger half of the resume
// contract (#934): the seeded briefs keep the checkpoint's order, count as
// completed rather than in flight, and their IDs are spent — a re-dispatch is
// the duplicate it is.
func TestBriefRegistrySeedsCompletedBriefs(t *testing.T) {
	registry := NewBriefRegistry()
	registry.SeedCompleted(&courierv1alpha1.Checkpoint{
		CompletedBriefs: []courierv1alpha1.Brief{
			{ID: "b1", Summary: "first", Commit: "c1"},
			{ID: "b2", Summary: "second"},
		},
	})
	if ids := registry.BriefIDs(); len(ids) != 2 || ids[0] != "b1" || ids[1] != "b2" {
		t.Fatalf("brief IDs = %v, want the checkpoint's order", ids)
	}
	completed := registry.CompletedBriefs()
	if len(completed) != 2 || completed[0].ID != "b1" || completed[0].Commit != "c1" || completed[1].ID != "b2" {
		t.Fatalf("completed briefs = %+v, want the seeded briefs", completed)
	}
	if registry.HasInFlight() {
		t.Fatal("a seeded brief is work in flight")
	}
	if _, err := registry.Register(Brief{ID: "b1", Role: "coder", Objective: "redo", SuccessCheck: "tests pass"}); !errors.Is(err, ErrDuplicateBrief) {
		t.Fatalf("re-dispatch error = %v, want ErrDuplicateBrief", err)
	}
}

// TestRunBudgetSeedConsumptionResumesFromConsumedElapsed pins the budget
// half of the resume contract (#934): the tool-call tally continues from the
// predecessor's count, and the wall clock resumes from the consumed elapsed
// time, so the capacity park's wait never counts against the lane's bound.
func TestRunBudgetSeedConsumptionResumesFromConsumedElapsed(t *testing.T) {
	now := time.Now()
	clock := func() time.Time { return now }
	ledger := newRunBudgetLedger(RunBudget{MaxToolCalls: 100, WallClock: 10 * time.Minute}, clock, nil, nil)

	ledger.seedConsumption(7, 120)
	ledger.begin()
	if got := ledger.consumption().ToolCalls; got != 7 {
		t.Fatalf("tool calls = %d, want the predecessor's 7", got)
	}
	if got := ledger.wallClockUsed(); got != 120 {
		t.Fatalf("wall clock = %d seconds, want the consumed 120", got)
	}

	// The park waited an hour before this run resumed; the wait is not the
	// run's consumption, so the resumed clock still reads the consumed time.
	now = now.Add(time.Hour)
	ledger.seedConsumption(0, 120)
	if got := ledger.wallClockUsed(); got != 120 {
		t.Fatalf("wall clock = %d seconds, want the consumed 120 without the park wait", got)
	}

	// The resumed run's own spending continues from the inherited tally.
	if !ledger.reserveToolCall(RoleCoordinator) {
		t.Fatal("a tool call inside the ceiling was refused")
	}
	if got := ledger.consumption().ToolCalls; got != 8 {
		t.Fatalf("tool calls = %d, want 8", got)
	}
}

// TestCoordinatorResumeCarriesPriorBriefsIntoLaterCheckpoint pins the
// resume contract end to end (#934): the inherited plan and the inherited
// briefs are the run's starting state, so the checkpoint the run publishes
// keeps them alongside the work this incarnation completed.
func TestCoordinatorResumeCarriesPriorBriefsIntoLaterCheckpoint(t *testing.T) {
	gateway, _, cleanup := gatewayFor(
		gatewayResponse{body: sse(
			contentChunk("delegating"),
			toolCallChunk(0, "call-1", toolDelegate, `{"id":"b1","role":"coder","objective":"Do the work","successCheck":"tests pass"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-2", toolShell, `{"command":"echo work"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(contentChunk("work done"), finishChunk("stop"))},
		gatewayResponse{body: sse(contentChunk(`{"outcome":"blocked_external","missing":"nothing left"}`), finishChunk("stop"))},
	)
	defer cleanup()
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.snapshotTip = "snap-tip"
	worker.packArtifact = []byte("bundle-bytes")

	transport := &recordingStatusTransport{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Worker:    delegator,
		Snapshot:  snapshotProvider("snap-tip"),
		Publisher: &mockPublisher{},
		Status:    NewStatusReporter(transport, testControlUID, testWorkerUID, 0),
	})
	if err != nil {
		t.Fatal(err)
	}

	invocation := testInvocation()
	invocation.Resume = resumeFixture()
	if result := coordinator.Run(context.Background(), invocation); result.Outcome != executor.OutcomeBlockedExternal {
		t.Fatalf("outcome = %q (%v)", result.Outcome, result.Err)
	}

	var checkpoint *courierv1alpha1.Checkpoint
	for _, patch := range transport.sent() {
		if patch.Checkpoint != nil {
			checkpoint = patch.Checkpoint
		}
	}
	if checkpoint == nil {
		t.Fatal("the completed brief published no durable checkpoint")
	}
	if checkpoint.Plan != "1. finish the remaining work" {
		t.Fatalf("checkpoint plan = %q, want the inherited plan", checkpoint.Plan)
	}
	ids := make([]string, 0, len(checkpoint.CompletedBriefs))
	for _, brief := range checkpoint.CompletedBriefs {
		ids = append(ids, brief.ID)
	}
	if len(ids) != 2 || ids[0] != "b0" || ids[1] != "b1" {
		t.Fatalf("checkpoint briefs = %v, want the inherited brief and the completed one", ids)
	}
}

// TestCoordinatorResumePreservesConsumedBudget pins that a resumed run's
// checkpoint carries the budget its predecessor consumed, so a park never
// resets the lane's bound.
func TestCoordinatorResumePreservesConsumedBudget(t *testing.T) {
	gateway, _, cleanup := gatewayFor(
		gatewayResponse{body: sse(contentChunk(`{"outcome":"blocked_external","missing":"nothing left"}`), finishChunk("stop"))},
	)
	defer cleanup()

	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Budget:    RunBudget{MaxToolCalls: 100, WallClock: 10 * time.Minute},
	})
	if err != nil {
		t.Fatal(err)
	}
	invocation := testInvocation()
	invocation.Resume = resumeFixture()
	coordinator.Run(context.Background(), invocation)

	consumption, ok := coordinator.BudgetConsumption()
	if !ok {
		t.Fatal("a budgeted run reports no consumption")
	}
	if consumption.ToolCalls < 7 {
		t.Fatalf("tool calls = %d, want the inherited 7", consumption.ToolCalls)
	}
	if consumption.ElapsedSeconds < 120 {
		t.Fatalf("elapsed = %d seconds, want the inherited 120", consumption.ElapsedSeconds)
	}
}

// TestCoordinatorCapacityExhaustionPersistsCheckpoint pins the park's
// durability requirement (#934): a capacity-exhausted run records the
// checkpoint its successor resumes from before it claims the parkable
// ending.
func TestCoordinatorCapacityExhaustionPersistsCheckpoint(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{
		status:  429,
		errBody: `{"error":{"type":"insufficient_quota"}}`,
	})
	defer cleanup()

	transport := &recordingStatusTransport{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Status:    NewStatusReporter(transport, testControlUID, testWorkerUID, 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	invocation := testInvocation()
	invocation.Resume = resumeFixture()
	invocation.CapacityParking = true
	result := coordinator.Run(context.Background(), invocation)
	if result.Outcome != executor.OutcomeCapacityExhausted {
		t.Fatalf("outcome = %q (%v), want capacity_exhausted", result.Outcome, result.Err)
	}

	var checkpoint *courierv1alpha1.Checkpoint
	for _, patch := range transport.sent() {
		if patch.Checkpoint != nil {
			checkpoint = patch.Checkpoint
		}
	}
	if checkpoint == nil {
		t.Fatal("the capacity-exhausted run published no durable checkpoint")
	}
	if len(checkpoint.CompletedBriefs) != 1 || checkpoint.CompletedBriefs[0].ID != "b0" {
		t.Fatalf("checkpoint briefs = %+v, want the inherited brief", checkpoint.CompletedBriefs)
	}
	if checkpoint.Plan != "1. finish the remaining work" {
		t.Fatalf("checkpoint plan = %q, want the inherited plan", checkpoint.Plan)
	}
}

// TestCoordinatorCapacityExhaustionFailsClosedWhenCheckpointDoesNotLand pins
// the fail-closed half: a park without a durable checkpoint is not resumable,
// so the run ends as an infrastructure failure instead of claiming a parkable
// capacity ending.
func TestCoordinatorCapacityExhaustionFailsClosedWhenCheckpointDoesNotLand(t *testing.T) {
	shrinkRetryDelays(t)
	gateway, _, cleanup := gatewayFor(gatewayResponse{
		status:  429,
		errBody: `{"error":{"type":"insufficient_quota"}}`,
	})
	defer cleanup()

	transport := &recordingStatusTransport{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Status:    NewStatusReporter(&failingCheckpointTransport{inner: transport}, testControlUID, testWorkerUID, 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	invocation := testInvocation()
	invocation.CapacityParking = true
	result := coordinator.Run(context.Background(), invocation)
	if result.Outcome == executor.OutcomeCapacityExhausted {
		t.Fatalf("outcome = %q, want an infrastructure failure without a durable checkpoint", result.Outcome)
	}
	if result.Kind != courierv1alpha1.NativeResultInfrastructureFailed {
		t.Fatalf("kind = %q (%v), want an infrastructure failure", result.Kind, result.Err)
	}
	if result.Err == nil || !strings.Contains(result.Err.Error(), "durable status record") {
		t.Fatalf("error = %v, want the unsettled durable checkpoint write named", result.Err)
	}
}

// TestCoordinatorCapacityExhaustionWithoutParkingKeepsExistingEnding pins that
// the capacity-checkpoint persistence is opt-in: a lane without capacity
// parking keeps the existing capacity-exhausted ending and writes no extra
// checkpoint.
func TestCoordinatorCapacityExhaustionWithoutParkingKeepsExistingEnding(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{
		status:  429,
		errBody: `{"error":{"type":"insufficient_quota"}}`,
	})
	defer cleanup()

	transport := &recordingStatusTransport{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Status:    NewStatusReporter(transport, testControlUID, testWorkerUID, 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	result := coordinator.Run(context.Background(), testInvocation())
	if result.Outcome != executor.OutcomeCapacityExhausted {
		t.Fatalf("outcome = %q (%v), want capacity_exhausted", result.Outcome, result.Err)
	}
	for _, patch := range transport.sent() {
		if patch.Checkpoint != nil {
			t.Fatalf("non-opt-in capacity ending wrote a checkpoint: %+v", patch.Checkpoint)
		}
	}
}
