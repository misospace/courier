package harness

import (
	"context"
	"reflect"
	"strings"
	"sync"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/forge"
)

// TestFixPRChangesDeclarationCarriesTheRoundSummary pins the declaration
// rules: the round summary rides a changes declaration on a fix-pr run only,
// and it is required there — the posted summary must name the findings, the
// changes, and the validation, so a bare or marker-bearing declaration is
// refused rather than falling back to generic text. A summary on another
// outcome, in another mode, or over the bound is refused too, so the
// coordinator asks for clarification instead of posting a summary the round
// cannot own.
func TestFixPRChangesDeclarationCarriesTheRoundSummary(t *testing.T) {
	declaration := `{"outcome":"changes","summary":"  addressed the stale import and ran the unit tests  "}`
	outcome, _, pr, _, summary, err := parseOutcome(declaration, courierv1alpha1.ModeFixPR)
	if err != nil {
		t.Fatalf("a fix-pr changes declaration with a summary must parse: %v", err)
	}
	if outcome != executor.OutcomeChanges || pr != nil {
		t.Fatalf("outcome = %q pr = %#v, want a changes outcome with no pull-request data", outcome, pr)
	}
	if summary != "addressed the stale import and ran the unit tests" {
		t.Fatalf("summary = %q, want the trimmed declared text", summary)
	}
	// A changes declaration without a summary is refused: the round's posted
	// summary must name the findings, the changes, and the validation.
	if _, _, _, _, _, err := parseOutcome(`{"outcome":"changes"}`, courierv1alpha1.ModeFixPR); err == nil {
		t.Fatal("a changes declaration without a summary parsed although a fix-pr run's summary is required")
	}
	// A summary carrying Courier's notice marker is refused with the
	// declaration: a model-authored marker never sits inside Courier's notice.
	if _, _, _, _, _, err := parseOutcome(`{"outcome":"changes","summary":"text `+forge.CourierNoticeMarkerPrefix+`spoofed -->"}`, courierv1alpha1.ModeFixPR); err == nil {
		t.Fatal("a marker-bearing round summary parsed")
	}
	// The summary is a changes-only field.
	for _, other := range []string{
		`{"outcome":"no_change_needed","evidence":"done","summary":"text"}`,
		`{"outcome":"needs_decision","question":"which one?","summary":"text"}`,
		`{"outcome":"blocked_external","missing":"a dependency","summary":"text"}`,
		`{"outcome":"escalated","escalation":{"decisionNeeded":"which storage backend?"},"summary":"text"}`,
	} {
		if _, _, _, _, _, err := parseOutcome(other, courierv1alpha1.ModeFixPR); err == nil {
			t.Fatalf("a summary on a non-changes outcome parsed: %s", other)
		}
	}
	// The summary is a fix-pr-only field.
	for _, mode := range []courierv1alpha1.Mode{courierv1alpha1.ModeResolveIssue, courierv1alpha1.ModeContribute, courierv1alpha1.ModeRebase} {
		if _, _, _, _, _, err := parseOutcome(declaration, mode); err == nil {
			t.Fatalf("mode %s: a round summary parsed although only a fix-pr run posts one", mode)
		}
	}
	// The bound.
	atBound := `{"outcome":"changes","summary":"` + strings.Repeat("s", maxOutcomeSummaryBytes) + `"}`
	if _, _, _, _, summary, err := parseOutcome(atBound, courierv1alpha1.ModeFixPR); err != nil || len(summary) != maxOutcomeSummaryBytes {
		t.Fatalf("a summary at the bound must parse: length = %d, err = %v", len(summary), err)
	}
	overBound := `{"outcome":"changes","summary":"` + strings.Repeat("s", maxOutcomeSummaryBytes+1) + `"}`
	if _, _, _, _, _, err := parseOutcome(overBound, courierv1alpha1.ModeFixPR); err == nil {
		t.Fatal("an over-bound round summary parsed")
	}
}

// preparedHeadOne and preparedHeadTwo are two prepared integration heads:
// the work a round publishes, which its summary's marker identifies.
const (
	preparedHeadOne = "1111111111111111111111111111111111111111"
	preparedHeadTwo = "2222222222222222222222222222222222222222"
)

// TestFixPRSummaryBodyCarriesTheDeclaredSummary pins the body: the round's
// marker is the exact first line, the trusted fields stay, the declared text
// rides between them and the closing claim, and the closing claim stays.
func TestFixPRSummaryBodyCarriesTheDeclaredSummary(t *testing.T) {
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"

	body := fixPRSummaryBody(inv, "addressed the stale import; ran the unit tests", preparedHeadOne)
	first, _, _ := strings.Cut(body, "\n")
	if first != "<!-- courier-notice:fix-pr-summary:run-1:"+preparedHeadOne+" -->" {
		t.Fatalf("first line = %q, want the round's marker", first)
	}
	if !strings.Contains(body, "abc123def456") {
		t.Fatalf("body = %q, want the head the round started from", body)
	}
	if !strings.Contains(body, "addressed the stale import; ran the unit tests") {
		t.Fatalf("body = %q, want the round's declared text", body)
	}
	if !strings.Contains(body, "it claims nothing about a commit that does not exist yet, about the publication, about CI, or about a review result.") {
		t.Fatalf("body = %q, want the closing claim", body)
	}
	// A round with no usable declared summary posts none: the renderer
	// returns empty rather than a summary that cannot name the findings,
	// the changes, and the validation.
	if body := fixPRSummaryBody(inv, "", preparedHeadOne); body != "" {
		t.Fatalf("body = %q, want no summary when the round declared none", body)
	}
}

// TestFixPRSummaryMarkerBindsToThePreparedWork pins that the marker
// identifies the work the round prepared, not the run alone: a round that
// prepared different work carries a different marker, so its summary is not
// suppressed by the summary of work a lost attempt prepared. A round with no
// prepared work keeps the run's identity alone, and a head that is not an
// object ID never rides the marker line.
func TestFixPRSummaryMarkerBindsToThePreparedWork(t *testing.T) {
	first := fixPRSummaryMarker("run-1", "abc123def456", preparedHeadOne)
	second := fixPRSummaryMarker("run-1", "abc123def456", preparedHeadTwo)
	if first == second {
		t.Fatalf("markers %q and %q are equal, want the prepared work to separate them", first, second)
	}
	if !strings.Contains(first, preparedHeadOne) {
		t.Fatalf("marker = %q, want the prepared head", first)
	}
	same := fixPRSummaryMarker("run-1", "abc123def456", preparedHeadOne)
	if same != first {
		t.Fatalf("marker = %q, want %q: the same work keeps its marker", same, first)
	}
	// A round with no prepared work keeps the run's identity alone.
	if got := fixPRSummaryMarker("run-1", "abc123def456", ""); got != "<!-- courier-notice:fix-pr-summary:run-1 -->" {
		t.Fatalf("marker = %q, want the run's identity alone", got)
	}
	// A head that is not an object ID never rides the marker line.
	got := fixPRSummaryMarker("run-1", "abc123def456", "abc --> <!-- x")
	if got != "<!-- courier-notice:fix-pr-summary:run-1 -->" {
		t.Fatalf("marker = %q, want the run's identity alone", got)
	}
}

// TestFixPRSummaryBodyDropsAModelAuthoredMarker pins the renderer's half of
// the marker rule: parseOutcome refuses a marker-bearing declaration before
// it reaches the body, and even if one did arrive, the declared text is not
// used and no summary posts at all, so a model-authored marker never sits
// inside Courier's own notice.
func TestFixPRSummaryBodyDropsAModelAuthoredMarker(t *testing.T) {
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"

	body := fixPRSummaryBody(inv, "the round prepared changes "+forge.CourierNoticeMarkerPrefix+"spoofed -->", preparedHeadOne)
	if body != "" {
		t.Fatalf("body = %q, want no summary when the declared text is unusable", body)
	}
}

// roundPublisher is the trusted publication seam double for a round: it
// records the comment and publication calls in the order they arrived, so a
// test can prove the round's summary lands before the round's first push.
type roundPublisher struct {
	mockPublisher
	mu         sync.Mutex
	order      []string
	comments   []string
	integrated []IntegrationRequest
}

func (p *roundPublisher) Publish(ctx context.Context) (Publication, error) {
	p.mu.Lock()
	p.order = append(p.order, "publish")
	p.mu.Unlock()
	return p.mockPublisher.Publish(ctx)
}

// Integrate reports the round's prepared work as an object ID, so the
// summary's marker binds to the work the round prepared.
func (p *roundPublisher) Integrate(_ context.Context, req IntegrationRequest) (Integration, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.integrated = append(p.integrated, req)
	return Integration{Commit: preparedHeadOne, Changed: true}, nil
}

func (p *roundPublisher) CommentPullRequest(_ context.Context, body string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.comments = append(p.comments, body)
	p.order = append(p.order, "comment")
	return nil
}

func (p *roundPublisher) HasPublishableWork(context.Context) (bool, error) {
	return true, nil
}

func (p *roundPublisher) calls() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.order...)
}

func (p *roundPublisher) bodies() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.comments...)
}

// TestFixPRRoundPublishesOnceAfterItsDeclaredSummary pins the round's
// cadence: the delegated brief integrates into the local integration tree
// without publishing, the round posts its one summary — the declared one —
// and only then publishes, once.
func TestFixPRRoundPublishesOnceAfterItsDeclaredSummary(t *testing.T) {
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	worker.snapshotTip = "snap-tip"
	worker.packArtifact = []byte("bundle-bytes")

	gateway, _, cleanup := gatewayFor(
		// Coordinator: delegate.
		gatewayResponse{body: sse(
			contentChunk("delegating"),
			toolCallChunk(0, "call-1", toolDelegate, `{"id":"b1","role":"coder","objective":"Do the work","successCheck":"tests pass"}`),
			finishChunk("tool_calls"),
		)},
		// Coder: shell, then done.
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-2", toolShell, `{"command":"echo work"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(contentChunk("work done"), finishChunk("stop"))},
		// Coordinator: declare the round's changes with its summary.
		gatewayResponse{body: sse(contentChunk(`{"outcome":"changes","summary":"addressed the stale import; ran the unit tests"}`), finishChunk("stop"))},
	)
	defer cleanup()

	publisher := &roundPublisher{}
	transport := &recordingStatusTransport{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Worker:    delegator,
		Snapshot:  snapshotProvider("snap-tip"),
		Publisher: publisher,
		Status:    NewStatusReporter(transport, testControlUID, testWorkerUID, 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"

	result := coordinator.Run(context.Background(), inv)
	if result.Kind != courierv1alpha1.NativeResultPublished || result.Outcome != executor.OutcomeChanges {
		t.Fatalf("result = %+v, want a published changes ending", result)
	}
	// The round published once: the brief's integration stayed local until
	// the round's own publication.
	if got := publisher.count(); got != 1 {
		t.Fatalf("publishes = %d, want the round's one publication", got)
	}
	bodies := publisher.bodies()
	if len(bodies) != 1 {
		t.Fatalf("comments = %d, want the round's one summary", len(bodies))
	}
	if !strings.Contains(bodies[0], "addressed the stale import; ran the unit tests") {
		t.Fatalf("summary = %q, want the round's declared summary", bodies[0])
	}
	if !strings.Contains(bodies[0], "fix-pr-summary:run-1") {
		t.Fatalf("summary = %q, want the round's marker", bodies[0])
	}
	// The marker binds to the work the round prepared, so a round that
	// prepared different work is not suppressed by this round's summary.
	if !strings.Contains(bodies[0], "fix-pr-summary:run-1:"+preparedHeadOne) {
		t.Fatalf("summary = %q, want the marker bound to the prepared work", bodies[0])
	}
	if !reflect.DeepEqual(publisher.calls(), []string{"comment", "publish"}) {
		t.Fatalf("seam order = %q, want the summary before the round's first push", publisher.calls())
	}
	// The brief's tool-visible outcome names the integration, not a
	// publication: the round had published nothing yet.
	brief, ok := coordinator.Briefs().Result("b1")
	if !ok {
		t.Fatal("the completed brief has no recorded result")
	}
	if !strings.Contains(brief.Summary, "[integrated as "+preparedHeadOne+"]") {
		t.Fatalf("brief outcome = %q, want the integration named", brief.Summary)
	}
	if strings.Contains(brief.Summary, "and published") {
		t.Fatalf("brief outcome = %q, want no publication claim", brief.Summary)
	}
	// The round's briefs become durably complete when the round publishes:
	// until then their commits live only in the local tree, so the durable
	// checkpoint carries one write — the round's, with the confirmed
	// published head — and never the brief's local commit on its own.
	var checkpoints []StatusPatch
	for _, patch := range transport.sent() {
		if patch.Checkpoint != nil {
			checkpoints = append(checkpoints, patch)
		}
	}
	if len(checkpoints) != 1 {
		t.Fatalf("checkpoint writes = %d, want the round's one, written after the publication", len(checkpoints))
	}
	if checkpoints[0].LastCommit != "remote-1" {
		t.Fatalf("round checkpoint lastCommit = %q, want the confirmed published head", checkpoints[0].LastCommit)
	}
	if len(checkpoints[0].Checkpoint.CompletedBriefs) != 1 || checkpoints[0].Checkpoint.CompletedBriefs[0].ID != "b1" {
		t.Fatalf("round checkpoint = %#v, want the round's completed brief", checkpoints[0].Checkpoint)
	}
}

// TestFixPRNonChangesEndingPreservesTheIntegratedWork pins the preservation
// rule: a fix-pr round publishes once, at its end, so a declared ending other
// than changes still publishes the round's locally integrated work — no
// summary posts, because a non-changes declaration carries none — the
// declared outcome is never overridden, and the durable checkpoint records
// the published head, so the work never disappears with the pod and recovery
// never redoes it.
func TestFixPRNonChangesEndingPreservesTheIntegratedWork(t *testing.T) {
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	worker.snapshotTip = "snap-tip"
	worker.packArtifact = []byte("bundle-bytes")

	gateway, _, cleanup := gatewayFor(
		// Coordinator: delegate.
		gatewayResponse{body: sse(
			contentChunk("delegating"),
			toolCallChunk(0, "call-1", toolDelegate, `{"id":"b1","role":"coder","objective":"Do the work","successCheck":"tests pass"}`),
			finishChunk("tool_calls"),
		)},
		// Coder: shell, then done.
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-2", toolShell, `{"command":"echo work"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(contentChunk("work done"), finishChunk("stop"))},
		// Coordinator: the brief integrated, but a human decision is needed.
		gatewayResponse{body: sse(contentChunk(`{"outcome":"needs_decision","question":"which storage backend?"}`), finishChunk("stop"))},
	)
	defer cleanup()

	publisher := &roundPublisher{}
	transport := &recordingStatusTransport{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Worker:    delegator,
		Snapshot:  snapshotProvider("snap-tip"),
		Publisher: publisher,
		Status:    NewStatusReporter(transport, testControlUID, testWorkerUID, 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"

	result := coordinator.Run(context.Background(), inv)
	if result.Kind != courierv1alpha1.NativeResultNeedsHuman || result.Outcome != executor.OutcomeNeedsDecision {
		t.Fatalf("result = %+v, want the declared needs-human ending, never overridden by the preservation", result)
	}
	if got := publisher.count(); got != 1 {
		t.Fatalf("publishes = %d, want the preserved integration published once", got)
	}
	if bodies := publisher.bodies(); len(bodies) != 0 {
		t.Fatalf("comments = %d, want none: a non-changes declaration carries no summary", len(bodies))
	}
	if !strings.Contains(result.Reason, "published at remote-1") || !strings.Contains(result.Reason, "without a round summary") {
		t.Fatalf("reason = %q, want the preservation recorded", result.Reason)
	}
	var checkpoints []StatusPatch
	for _, patch := range transport.sent() {
		if patch.Checkpoint != nil {
			checkpoints = append(checkpoints, patch)
		}
	}
	if len(checkpoints) != 1 || checkpoints[0].LastCommit != "remote-1" {
		t.Fatalf("checkpoint writes = %#v, want the preservation's one, naming the published head", checkpoints)
	}
	if len(checkpoints[0].Checkpoint.CompletedBriefs) != 1 || checkpoints[0].Checkpoint.CompletedBriefs[0].ID != "b1" {
		t.Fatalf("preservation checkpoint = %#v, want the round's completed brief", checkpoints[0].Checkpoint)
	}
}

// TestFixPRPreservationFailureNeverOverridesTheDeclaredEnding pins the
// preservation's failure side: a publication the world refuses rides the
// ending's reason, and the declared outcome stands — the preservation never
// masks the decision the run needs a human for.
func TestFixPRPreservationFailureNeverOverridesTheDeclaredEnding(t *testing.T) {
	publisher := &summaryGatePublisher{hasWork: true, publishErr: &PublicationBlockedError{Reason: "the live work tip is foreign"}}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR

	result := coordinator.finish(context.Background(), inv, executor.OutcomeNeedsDecision, "", "which base?", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultNeedsHuman || result.Outcome != executor.OutcomeNeedsDecision {
		t.Fatalf("result = %+v, want the declared needs-human ending, never overridden", result)
	}
	if !strings.Contains(result.Reason, "could not be published") {
		t.Fatalf("reason = %q, want the preservation failure recorded", result.Reason)
	}
}

// TestPreservationIsFixPROnly pins the mode gate: every other mode publishes
// each brief as it integrates, so its declared endings preserve nothing —
// the world already holds the work.
func TestPreservationIsFixPROnly(t *testing.T) {
	publisher := &summaryGatePublisher{hasWork: true}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})

	result := coordinator.finish(context.Background(), testInvocation(), executor.OutcomeNeedsDecision, "", "which base?", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultNeedsHuman {
		t.Fatalf("result = %+v, want the declared needs-human ending", result)
	}
	if publisher.publishes != 0 {
		t.Fatalf("publishes = %d, want none: preservation is a fix-pr behavior", publisher.publishes)
	}
}

// TestFixPREscalatedEndingPreservesTheIntegratedWork pins the escalated
// wiring: the preservation note rides the escalation handoff, so the
// escalation target sees both the decision and where the round's work stands.
func TestFixPREscalatedEndingPreservesTheIntegratedWork(t *testing.T) {
	publisher := &summaryGatePublisher{hasWork: true}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR

	brief := &courierv1alpha1.EscalationBrief{DecisionNeeded: "which storage backend?"}
	result := coordinator.finish(context.Background(), inv, executor.OutcomeEscalated, "", "summary", nil, nil, brief)
	if result.Kind != courierv1alpha1.NativeResultNeedsHuman {
		t.Fatalf("result = %+v, want the no-target escalation park", result)
	}
	if publisher.publishes != 1 {
		t.Fatalf("publishes = %d, want the preserved integration published once", publisher.publishes)
	}
	if !strings.Contains(result.Reason, "published at remote-1") {
		t.Fatalf("reason = %q, want the preservation recorded", result.Reason)
	}
}

// TestOtherModesKeepThePerBriefPublishCadence pins that every other mode
// keeps its per-brief publish: the brief publishes as it completes, and the
// round's finish publishes the head the briefs already reached.
func TestOtherModesKeepThePerBriefPublishCadence(t *testing.T) {
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	worker.snapshotTip = "snap-tip"
	worker.packArtifact = []byte("bundle-bytes")

	gateway, _, cleanup := gatewayFor(
		// Coordinator: delegate.
		gatewayResponse{body: sse(
			contentChunk("delegating"),
			toolCallChunk(0, "call-1", toolDelegate, `{"id":"b1","role":"coder","objective":"Do the work","successCheck":"tests pass"}`),
			finishChunk("tool_calls"),
		)},
		// Coder: shell, then done.
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-2", toolShell, `{"command":"echo work"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(contentChunk("work done"), finishChunk("stop"))},
		// Coordinator: declare the changes.
		gatewayResponse{body: sse(contentChunk(`{"outcome":"changes","prTitle":"Resolve issue #7","prBody":"Closes #7. Ships the fix."}`), finishChunk("stop"))},
	)
	defer cleanup()

	publisher := &roundPublisher{}
	transport := &recordingStatusTransport{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Worker:    delegator,
		Snapshot:  snapshotProvider("snap-tip"),
		Publisher: publisher,
		Status:    NewStatusReporter(transport, testControlUID, testWorkerUID, 0),
	})
	if err != nil {
		t.Fatal(err)
	}

	result := coordinator.Run(context.Background(), testInvocation())
	if result.Kind != courierv1alpha1.NativeResultPublished || result.Outcome != executor.OutcomeChanges {
		t.Fatalf("result = %+v, want a published changes ending", result)
	}
	if got := publisher.count(); got != 2 {
		t.Fatalf("publishes = %d, want the per-brief publication and the finish publication", got)
	}
	if len(publisher.bodies()) != 0 {
		t.Fatalf("comments = %d, want none outside fix-pr mode", len(publisher.bodies()))
	}
	brief, ok := coordinator.Briefs().Result("b1")
	if !ok {
		t.Fatal("the completed brief has no recorded result")
	}
	if !strings.Contains(brief.Summary, "[integrated as "+preparedHeadOne+" and published]") {
		t.Fatalf("brief outcome = %q, want the publication named", brief.Summary)
	}
	var checkpoints []StatusPatch
	for _, patch := range transport.sent() {
		if patch.Checkpoint != nil {
			checkpoints = append(checkpoints, patch)
		}
	}
	if len(checkpoints) != 1 || checkpoints[0].LastCommit != preparedHeadOne {
		t.Fatalf("checkpoint writes = %#v, want the brief's checkpoint naming the published commit", checkpoints)
	}
}
