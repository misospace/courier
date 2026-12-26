package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/protocol"
)

// pullRequestDeclaration is the declared changes title/body a resolve-issue
// run must carry for the finish step (#844).
var pullRequestDeclaration = &declaredPullRequest{
	title: "Resolve issue #7",
	body:  "Closes #7. Ships the fix.",
}

// fixPRRoundGateway scripts a fix-pr round with two briefs: each brief is
// delegated, works on the worker, and returns its own result text, so the
// round's summary can be checked against both briefs.
func fixPRRoundGateway(t *testing.T) *Gateway {
	t.Helper()
	delegate := func(id, objective string) gatewayResponse {
		return gatewayResponse{body: sse(
			contentChunk("delegating"),
			toolCallChunk(0, "call-"+id, toolDelegate, fmt.Sprintf(`{"id":%q,"role":"coder","objective":%q,"successCheck":"tests pass"}`, id, objective)),
			finishChunk("tool_calls"),
		)}
	}
	work := gatewayResponse{body: sse(
		contentChunk("working"),
		toolCallChunk(0, "call-shell", toolShell, `{"command":"echo work"}`),
		finishChunk("tool_calls"),
	)}
	done := func(text string) gatewayResponse {
		return gatewayResponse{body: sse(contentChunk(text), finishChunk("stop"))}
	}
	gateway, _, cleanup := gatewayFor(
		delegate("b1", "Repair the parser"),
		work,
		done("repaired the parser"),
		delegate("b2", "Harden the parser"),
		work,
		done("hardened the parser"),
		gatewayResponse{body: sse(contentChunk(`{"outcome":"changes"}`), finishChunk("stop"))},
	)
	t.Cleanup(cleanup)
	return gateway
}

// TestFixPRRoundPostsOneSummaryAndPublishesOnce drives a fix-pr round with
// two briefs through the real delegation path: the briefs integrate into the
// local tree without publishing, the round posts one summary that names both
// of them, and the round publishes once, after that summary.
func TestFixPRRoundPostsOneSummaryAndPublishesOnce(t *testing.T) {
	gateway := fixPRRoundGateway(t)
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	worker.snapshotTip = "snap-tip"
	worker.packArtifact = []byte("bundle-bytes")
	publisher := &summaryGatePublisher{hasWork: true}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Worker:    delegator,
		Publisher: publisher,
		Snapshot:  snapshotProvider("snap-tip"),
	})
	if err != nil {
		t.Fatal(err)
	}
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"
	// The round's final integration tree carries its completed local check:
	// the publication boundary refuses an unvalidated tree.
	recordCheck(coordinator, "round-check", "commit-2", protocol.ResultCompleted, 0)

	result := coordinator.Run(context.Background(), inv)
	if result.Outcome != executor.OutcomeChanges || result.Err != nil {
		t.Fatalf("result = %+v, want a declared changes ending", result)
	}
	if publisher.integrations != 2 {
		t.Fatalf("integrations = %d, want one per brief", publisher.integrations)
	}
	if publisher.publishes != 1 {
		t.Fatalf("publishes = %d, want the round published once", publisher.publishes)
	}
	if publisher.commentPosts != 1 || publisher.comments != 1 {
		t.Fatalf("comment posts = %d landed comments = %d, want exactly one summary for the round", publisher.commentPosts, publisher.comments)
	}
	if !reflect.DeepEqual(publisher.order, []string{"integrate", "integrate", "comment", "publish"}) {
		t.Fatalf("seam order = %q, want the summary before the round's single publish", publisher.order)
	}
	marker := fixPRSummaryMarker(inv.RunName, inv.HeadSHA)
	if !strings.HasPrefix(publisher.commentedBody, marker) {
		t.Fatalf("commented body = %q, want the round's marker as its first line", publisher.commentedBody)
	}
	// The summary describes the whole round: both briefs' objectives and
	// both briefs' results.
	for _, want := range []string{"Repair the parser", "Harden the parser", "repaired the parser", "hardened the parser", "abc123def456"} {
		if !strings.Contains(publisher.commentedBody, want) {
			t.Fatalf("commented body = %q, want it to name %q", publisher.commentedBody, want)
		}
	}
}

// TestFixPRRoundRecordsThePublishedHeadOnlyAfterTheRoundPublishes pins the
// durable record of a fix-pr round: while the round's briefs complete nothing
// is pushed and their commits exist only in the pod-local tree, so the
// checkpoint records them only when the round publishes — a checkpoint must
// never present a commit the world does not hold as completed work — and the
// confirmed publication is recorded once, naming the head the round pushed.
func TestFixPRRoundRecordsThePublishedHeadOnlyAfterTheRoundPublishes(t *testing.T) {
	gateway := fixPRRoundGateway(t)
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	worker.snapshotTip = "snap-tip"
	worker.packArtifact = []byte("bundle-bytes")
	publisher := &summaryGatePublisher{hasWork: true}
	transport := &recordingStatusTransport{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Worker:    delegator,
		Publisher: publisher,
		Snapshot:  snapshotProvider("snap-tip"),
		Status:    NewStatusReporter(transport, testControlUID, testWorkerUID, 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"
	// The round's final integration tree carries its completed local check:
	// the publication boundary refuses an unvalidated tree.
	recordCheck(coordinator, "round-check", "commit-2", protocol.ResultCompleted, 0)

	if result := coordinator.Run(context.Background(), inv); result.Err != nil {
		t.Fatalf("result = %+v, want a declared changes ending", result)
	}
	var checkpoints []StatusPatch
	for _, patch := range transport.sent() {
		if patch.Checkpoint != nil {
			checkpoints = append(checkpoints, patch)
		}
	}
	if len(checkpoints) != 1 {
		t.Fatalf("checkpoint patches = %d, want exactly one: the round's completed briefs are recorded when the round publishes, never while their commits are pod-local", len(checkpoints))
	}
	final := checkpoints[0]
	if final.LastCommit != "remote-1" {
		t.Fatalf("last commit = %q, want the confirmed publication OID", final.LastCommit)
	}
	if len(final.Checkpoint.CompletedBriefs) != 2 {
		t.Fatalf("completed briefs = %d, want the round's two briefs", len(final.Checkpoint.CompletedBriefs))
	}
	for _, brief := range final.Checkpoint.CompletedBriefs {
		if brief.Commit == "" {
			t.Fatalf("brief %s commit = %q, want the integration commit the published head now holds", brief.ID, brief.Commit)
		}
	}
}

// TestFixPRSummaryFailureLeavesTheRoundUnrecorded pins the recovery contract
// of the failed summary post: the round's prepared work stays in the pod-local
// tree, nothing publishes, and the durable record claims no completed brief —
// the prepared tree is staging, not a completed-work record. A restart then
// reopens the work from the world instead of trusting a claim the world cannot
// confirm, and the run's ending surfaces the delivery failure.
func TestFixPRSummaryFailureLeavesTheRoundUnrecorded(t *testing.T) {
	t.Run("a transient comment failure ends the run without a record", func(t *testing.T) {
		publisher := &summaryGatePublisher{hasWork: true, commentErr: brokerUnavailable()}
		transport := &recordingStatusTransport{}
		coordinator := coordinatorWithFinishSeams(t, publisher, transport)
		inv := testInvocation()
		inv.Mode = courierv1alpha1.ModeFixPR
		inv.HeadSHA = "abc123def456"

		result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "done", nil, nil, nil)
		if result.Kind != courierv1alpha1.NativeResultInfrastructureFailed {
			t.Fatalf("result = %+v, want an infrastructure failure", result)
		}
		if publisher.publishes != 0 {
			t.Fatalf("publishes = %d, want none: a round whose summary cannot post does not push", publisher.publishes)
		}
		for _, patch := range transport.sent() {
			if patch.Checkpoint != nil {
				t.Fatal("no completed-brief record may name an unpublished round: the durable record must not present pod-local work as completed")
			}
		}
	})

	t.Run("a withheld summary ends the run blocked-external without a record", func(t *testing.T) {
		publisher := &summaryGatePublisher{hasWork: true, commentErr: &PublicationBlockedError{Reason: "summary withheld"}}
		transport := &recordingStatusTransport{}
		coordinator := coordinatorWithFinishSeams(t, publisher, transport)
		inv := testInvocation()
		inv.Mode = courierv1alpha1.ModeFixPR
		inv.HeadSHA = "abc123def456"

		result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "done", nil, nil, nil)
		if result.Kind != courierv1alpha1.NativeResultBlockedExternal || result.Outcome != executor.OutcomeBlockedExternal {
			t.Fatalf("result = %+v, want a blocked-external ending", result)
		}
		if publisher.publishes != 0 {
			t.Fatalf("publishes = %d, want none: a withheld summary does not push", publisher.publishes)
		}
		for _, patch := range transport.sent() {
			if patch.Checkpoint != nil {
				t.Fatal("no completed-brief record may name an unpublished round")
			}
		}
	})
}

// TestFixPRFinishRefusesAnUnvalidatedFinalTree pins the round's validate →
// summarize → publish order at the finish boundary: a declared changes
// outcome whose final integration tree carries no completed local check —
// not even one that ran against another tip — posts no summary and publishes
// nothing. The run ends classified, never with an unvalidated tree pushed.
func TestFixPRFinishRefusesAnUnvalidatedFinalTree(t *testing.T) {
	publisher := &summaryGatePublisher{hasWork: true}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"
	if _, err := coordinator.Briefs().Register(Brief{ID: "b1", Role: "coder", Objective: "Repair the parser", SuccessCheck: "tests pass"}); err != nil {
		t.Fatal(err)
	}
	coordinator.Briefs().RecordResult("b1", BriefResult{BriefID: "b1", Summary: "Repaired the parser", Commit: "commit-1"})
	// A check that ran against another tip validated that other state, and
	// a dispatch that never produced an exit status is no run at all.
	recordCheck(coordinator, "stale-check", "commit-0", protocol.ResultCompleted, 0)
	recordCheck(coordinator, "never-ran", "commit-1", protocol.ResultFailed, -1)

	result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "done", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultWorkloadFailed {
		t.Fatalf("result = %+v, want a workload failure for an unvalidated final tree", result)
	}
	if publisher.commentPosts != 0 || publisher.publishes != 0 {
		t.Fatalf("comment posts = %d publishes = %d, want neither: an unvalidated tree posts no summary and publishes nothing", publisher.commentPosts, publisher.publishes)
	}
}

// TestFixPRFinishRefusesAFailedFinalCheck pins the gate's validation semantics
// at the finish boundary: a check that ran against the final integration tree
// and failed — a nonzero exit — is fresh failing evidence, not validation. A
// round whose final tree carries only failed checks posts no summary and
// publishes nothing, even though a check did run against that exact tree.
func TestFixPRFinishRefusesAFailedFinalCheck(t *testing.T) {
	publisher := &summaryGatePublisher{hasWork: true}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"
	if _, err := coordinator.Briefs().Register(Brief{ID: "b1", Role: "coder", Objective: "Repair the parser", SuccessCheck: "tests pass"}); err != nil {
		t.Fatal(err)
	}
	coordinator.Briefs().RecordResult("b1", BriefResult{BriefID: "b1", Summary: "Repaired the parser", Commit: "commit-1"})
	// The only check against the final tree ran and failed: a nonzero exit is
	// evidence the tree failed validation, not that it was validated.
	recordCheck(coordinator, "failed-check", "commit-1", protocol.ResultFailed, 1)

	result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "done", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultWorkloadFailed {
		t.Fatalf("result = %+v, want a workload failure for a final tree whose only check failed", result)
	}
	if publisher.commentPosts != 0 || publisher.publishes != 0 {
		t.Fatalf("comment posts = %d publishes = %d, want neither: a tree whose only check failed posts no summary and publishes nothing", publisher.commentPosts, publisher.publishes)
	}
}

// TestFinishRecordsNoCheckpointWithoutCompletedBriefs pins the guard on the
// publication record: an incarnation that completed no briefs writes no
// checkpoint, even when its publication confirms the world's evidence. The
// broker replaces the checkpoint wholesale, and an empty record from a
// recovery incarnation must never erase the durable record an earlier
// incarnation left.
func TestFinishRecordsNoCheckpointWithoutCompletedBriefs(t *testing.T) {
	publisher := &summaryGatePublisher{hasWork: false}
	transport := &recordingStatusTransport{}
	coordinator := coordinatorWithFinishSeams(t, publisher, transport)
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"

	result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "done", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultPublished {
		t.Fatalf("result = %+v, want the recovered publication confirmed", result)
	}
	if publisher.publishes != 1 {
		t.Fatalf("publishes = %d, want the world's evidence confirmed once", publisher.publishes)
	}
	for _, patch := range transport.sent() {
		if patch.Checkpoint != nil {
			t.Fatal("an incarnation that completed no brief must not write an empty checkpoint over the record an earlier incarnation left")
		}
	}
}

// TestFixPRRoundWithoutWorkPostsNoSummary pins the other side: a brief whose
// artifact carries no committed changes integrates nothing, so the round
// posts no summary claiming it prepared changes.
func TestFixPRRoundWithoutWorkPostsNoSummary(t *testing.T) {
	gateway, _, cleanup := gatewayFor(
		gatewayResponse{body: sse(
			contentChunk("delegating"),
			toolCallChunk(0, "call-b1", toolDelegate, `{"id":"b1","role":"coder","objective":"Repair the parser","successCheck":"tests pass"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(contentChunk("work done"), finishChunk("stop"))},
		gatewayResponse{body: sse(contentChunk(`{"outcome":"changes"}`), finishChunk("stop"))},
	)
	defer cleanup()
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	worker.snapshotTip = "snap-tip"
	// No pack artifact: the brief produced no committed work, so nothing is
	// integrated and no summary describes prepared changes.
	publisher := &summaryGatePublisher{hasWork: false}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Worker:    delegator,
		Publisher: publisher,
		Snapshot:  snapshotProvider("snap-tip"),
	})
	if err != nil {
		t.Fatal(err)
	}
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"

	coordinator.Run(context.Background(), inv)
	if publisher.commentPosts != 0 {
		t.Fatalf("comment posts = %d, want none: a brief that changed nothing prepares no summary", publisher.commentPosts)
	}
	if publisher.integrations != 0 {
		t.Fatalf("integrations = %d, want none: an empty artifact integrates nothing", publisher.integrations)
	}
}

// relaunchPublisher stands in for the broker's idempotent create route: the
// same pinned head always resolves to the same pull request, so a relaunch
// adopts rather than duplicates (#844).
type relaunchPublisher struct {
	mockPublisher
	mu sync.Mutex
}

func (p *relaunchPublisher) OpenPullRequest(_ context.Context, title, body string, draft bool) (PullRequest, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pullRequests = append(p.pullRequests, pullRequestCall{title: title, body: body, draft: draft})
	return PullRequest{Number: 900, State: "open"}, nil
}

// coveragePublisher stands in for the broker create route returning derived
// criterion coverage alongside the created pull request (#844).
type coveragePublisher struct {
	mockPublisher
}

func (p *coveragePublisher) OpenPullRequest(_ context.Context, title, body string, draft bool) (PullRequest, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pullRequests = append(p.pullRequests, pullRequestCall{title: title, body: body, draft: draft})
	return PullRequest{Number: 901, State: "open", Coverage: "set=sha256:" + strings.Repeat("a", 64)}, nil
}

func coordinatorWithFinishSeams(t *testing.T, publisher Publisher, transport StatusTransport) *Coordinator {
	t.Helper()
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: &Gateway{BaseURL: "http://gateway.invalid"},
		Bindings:  testBindings(),
		Publisher: publisher,
		Status:    NewStatusReporter(transport, testControlUID, testWorkerUID, 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	return coordinator
}

// TestFinishOpensTheDeclaredPullRequestOnceAndRecordsItsIdentity is the
// done-condition core of #844: a declared changes ending publishes the branch,
// opens exactly one pull request through the broker path with the model's
// declared title and body as a non-draft, and records the created number on
// the status path before claiming published.
func TestFinishOpensTheDeclaredPullRequestOnceAndRecordsItsIdentity(t *testing.T) {
	publisher := &mockPublisher{}
	transport := &recordingStatusTransport{}
	coordinator := coordinatorWithFinishSeams(t, publisher, transport)

	result := coordinator.finish(context.Background(), testInvocation(), executor.OutcomeChanges, "done", nil, pullRequestDeclaration, nil)
	if result.Kind != courierv1alpha1.NativeResultPublished || result.Outcome != executor.OutcomeChanges {
		t.Fatalf("result = %+v, want a published changes ending", result)
	}
	if publisher.count() != 1 {
		t.Fatalf("publications = %d, want the branch published once before the pull request", publisher.count())
	}
	if publisher.opens() != 1 {
		t.Fatalf("pull-request opens = %d, want exactly one", publisher.opens())
	}
	call := publisher.pullRequests[0]
	if call.title != pullRequestDeclaration.title || call.body != pullRequestDeclaration.body {
		t.Fatalf("open call = %+v, want the declared title and body", call)
	}
	if call.draft {
		t.Fatal("the pull request was opened as a draft; trusted control owns draft-ness")
	}
	if !strings.Contains(result.Reason, "#901") {
		t.Fatalf("reason = %q, want the created pull request number named", result.Reason)
	}
	var recorded *PullRequestRecord
	for _, patch := range transport.sent() {
		if patch.PullRequest != nil {
			recorded = patch.PullRequest
		}
	}
	if recorded == nil || recorded.Number != 901 {
		t.Fatalf("status patches = %+v, want the created number recorded through the status path", transport.sent())
	}
}

// TestFinishCoverageRidesTheReason proves the derived criterion coverage the
// broker returns is surfaced in the terminal reason, not swallowed (#844).
func TestFinishCoverageRidesTheReason(t *testing.T) {
	transport := &recordingStatusTransport{}
	coordinator := coordinatorWithFinishSeams(t, &coveragePublisher{}, transport)

	result := coordinator.finish(context.Background(), testInvocation(), executor.OutcomeChanges, "done", nil, pullRequestDeclaration, nil)
	if result.Kind != courierv1alpha1.NativeResultPublished {
		t.Fatalf("result = %+v, want a published ending", result)
	}
	if !strings.Contains(result.Reason, "set=sha256:"+strings.Repeat("a", 64)) {
		t.Fatalf("reason = %q, want the derived coverage named", result.Reason)
	}
}

// TestFinishAdoptsTheSamePullRequestIdentityOnRelaunch proves the crash-and-
// relaunch path: the broker's idempotent create route resolves the same pull
// request for the same pinned head, and re-recording the identical identity
// through the status path is the accepted idempotent rewrite — one pull
// request across the relaunch, no second open at a different number.
func TestFinishAdoptsTheSamePullRequestIdentityOnRelaunch(t *testing.T) {
	publisher := &relaunchPublisher{}
	transport := &recordingStatusTransport{}
	coordinator := coordinatorWithFinishSeams(t, publisher, transport)

	inv := testInvocation()
	for attempt := 0; attempt < 2; attempt++ {
		result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "done", nil, pullRequestDeclaration, nil)
		if result.Kind != courierv1alpha1.NativeResultPublished {
			t.Fatalf("attempt %d result = %+v, want a published ending", attempt, result)
		}
		if !strings.Contains(result.Reason, "#900") {
			t.Fatalf("attempt %d reason = %q, want the adopted identity named", attempt, result.Reason)
		}
	}
	if publisher.opens() != 2 {
		t.Fatalf("pull-request opens = %d, want the create route called once per incarnation", publisher.opens())
	}
	numbers := map[int]bool{}
	for _, patch := range transport.sent() {
		if patch.PullRequest != nil {
			numbers[patch.PullRequest.Number] = true
		}
	}
	if len(numbers) != 1 || !numbers[900] {
		t.Fatalf("recorded identities = %v, want only the adopted pull request #900", numbers)
	}
}

// TestFinishIsBlockedExternalWhenThePullRequestCreateIsRefused proves the
// blocked-classification contract: when the trusted world refuses the create
// — the body contract, a foreign tip, a moved base — nothing is claimed
// published, the pull request is never recorded, and the ending is
// blocked_external (#844).
func TestFinishIsBlockedExternalWhenThePullRequestCreateIsRefused(t *testing.T) {
	publisher := &mockPublisher{}
	publisher.pullRequestErr = &PublicationBlockedError{Reason: "the pull-request body contract refused the declared body"}
	transport := &recordingStatusTransport{}
	coordinator := coordinatorWithFinishSeams(t, publisher, transport)

	result := coordinator.finish(context.Background(), testInvocation(), executor.OutcomeChanges, "done", nil, pullRequestDeclaration, nil)
	if result.Kind != courierv1alpha1.NativeResultBlockedExternal || result.Outcome != executor.OutcomeBlockedExternal {
		t.Fatalf("result = %+v, want a blocked_external ending", result)
	}
	if !strings.Contains(result.Reason, "body contract") {
		t.Fatalf("reason = %q, want the broker's refusal stated", result.Reason)
	}
	for _, patch := range transport.sent() {
		if patch.PullRequest != nil {
			t.Fatalf("status patches = %+v, want nothing recorded for a refused create", transport.sent())
		}
	}
}

// TestFinishOpensNoPullRequestForRunsWithoutThatPath proves the mode gate:
// fix-pr and rebase runs take over pull requests that already exist, so their
// declared changes ending never calls the create seam even when the publisher
// could open one (#844).
func TestFinishOpensNoPullRequestForRunsWithoutThatPath(t *testing.T) {
	for _, mode := range []courierv1alpha1.Mode{courierv1alpha1.ModeFixPR, courierv1alpha1.ModeRebase} {
		publisher := &mockPublisher{}
		transport := &recordingStatusTransport{}
		coordinator := coordinatorWithFinishSeams(t, publisher, transport)
		inv := testInvocation()
		inv.Mode = mode

		result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "done", nil, nil, nil)
		if result.Kind != courierv1alpha1.NativeResultPublished {
			t.Fatalf("mode %s: result = %+v, want a published ending", mode, result)
		}
		if publisher.opens() != 0 {
			t.Fatalf("mode %s: pull-request opens = %d, want none", mode, publisher.opens())
		}
		for _, patch := range transport.sent() {
			if patch.PullRequest != nil {
				t.Fatalf("mode %s: status patches = %+v, want no pull-request identity", mode, transport.sent())
			}
		}
	}
}

// TestFinishIsInfrastructureFailureWithoutThePullRequestPath proves the seam
// is load-bearing: an opens-mode changes ending on a build with no
// pull-request path never reports published (#844).
func TestFinishIsInfrastructureFailureWithoutThePullRequestPath(t *testing.T) {
	transport := &recordingStatusTransport{}
	coordinator := coordinatorWithFinishSeams(t, &stubPublisher{}, transport)

	result := coordinator.finish(context.Background(), testInvocation(), executor.OutcomeChanges, "done", nil, pullRequestDeclaration, nil)
	if result.Kind != courierv1alpha1.NativeResultInfrastructureFailed {
		t.Fatalf("result = %+v, want an infrastructure failure without the pull-request path", result)
	}
	if result.Err == nil || !strings.Contains(result.Err.Error(), "pull request creation is not configured") {
		t.Fatalf("error = %v, want the missing seam named", result.Err)
	}
}

// pullRequestFailingTransport serves errors only to pull-request identity
// writes, standing in for a broker status-path failure after a create
// succeeded.
type pullRequestFailingTransport struct {
	recordingStatusTransport
}

func (f *pullRequestFailingTransport) PostStatus(_ context.Context, patch StatusPatch) error {
	if patch.PullRequest != nil {
		return errors.New("status transport refused")
	}
	return f.recordingStatusTransport.PostStatus(context.Background(), patch)
}

// TestFinishIsInfrastructureFailureWhenTheIdentityNeverBecomesDurable proves
// the recovery contract: a created pull request whose status write fails
// never yields a published claim; the infrastructure ending lets relaunch
// adopt the same pull request and re-record it idempotently.
func TestFinishIsInfrastructureFailureWhenTheIdentityNeverBecomesDurable(t *testing.T) {
	publisher := &mockPublisher{}
	transport := &pullRequestFailingTransport{}
	coordinator := coordinatorWithFinishSeams(t, publisher, transport)

	result := coordinator.finish(context.Background(), testInvocation(), executor.OutcomeChanges, "done", nil, pullRequestDeclaration, nil)
	if result.Kind != courierv1alpha1.NativeResultInfrastructureFailed {
		t.Fatalf("result = %+v, want an infrastructure failure on the lost status write", result)
	}
	if result.Err == nil || !strings.Contains(result.Err.Error(), "901") {
		t.Fatalf("error = %v, want the created pull request number named for recovery", result.Err)
	}
}

// TestParseOutcomePullRequestDeclaration pins the mode-gated grammar: a
// changes ending on a run that opens its pull request must declare a bounded
// title and body, and a run that never opens one must not declare them (#844).
func TestParseOutcomePullRequestDeclaration(t *testing.T) {
	const valid = `{"outcome":"changes","prTitle":"Resolve issue #7","prBody":"Closes #7. Ships the fix."}`
	var longTitle = `{"outcome":"changes","prTitle":"` + strings.Repeat("t", 257) + `","prBody":"Closes #7. Ships the fix."}`
	var longBody = `{"outcome":"changes","prTitle":"Resolve issue #7","prBody":"` + strings.Repeat("b", 64*1024+1) + `","x":1}`

	for _, mode := range []courierv1alpha1.Mode{courierv1alpha1.ModeResolveIssue, courierv1alpha1.ModeContribute} {
		if _, _, _, _, err := parseOutcome(`{"outcome":"changes"}`, mode); err == nil {
			t.Fatalf("mode %s: a bare changes declaration parsed without the required prTitle and prBody", mode)
		}
		if _, _, _, _, err := parseOutcome(`{"outcome":"changes","prTitle":"Resolve issue #7"}`, mode); err == nil {
			t.Fatalf("mode %s: a changes declaration missing prBody parsed", mode)
		}
		if _, _, pr, _, err := parseOutcome(valid, mode); err != nil || pr == nil ||
			pr.title != "Resolve issue #7" || pr.body != "Closes #7. Ships the fix." {
			t.Fatalf("mode %s: the valid declaration must parse into the declared title and body: pr = %#v, err = %v", mode, pr, err)
		}
		if _, _, _, _, err := parseOutcome(longTitle, mode); err == nil {
			t.Fatalf("mode %s: an over-bound prTitle parsed", mode)
		}
	}
	for _, mode := range []courierv1alpha1.Mode{courierv1alpha1.ModeFixPR, courierv1alpha1.ModeRebase} {
		if _, _, pr, _, err := parseOutcome(`{"outcome":"changes"}`, mode); err != nil || pr != nil {
			t.Fatalf("mode %s: a bare changes declaration must parse with no pull-request data: pr = %#v, err = %v", mode, pr, err)
		}
		if _, _, _, _, err := parseOutcome(valid, mode); err == nil {
			t.Fatalf("mode %s: a pr-carrying changes declaration parsed although this run never opens a pull request", mode)
		}
	}
	if _, _, _, _, err := parseOutcome(`{"outcome":"no_change_needed","evidence":"done","prTitle":"Resolve issue #7","prBody":"Closes #7. Ships the fix."}`, courierv1alpha1.ModeResolveIssue); err == nil {
		t.Fatal("pull-request fields on a non-changes outcome parsed")
	}
	// The bound is checked before the JSON tail: an over-bound body rides in
	// a document whose parse would otherwise succeed.
	if _, _, _, _, err := parseOutcome(longBody, courierv1alpha1.ModeResolveIssue); err == nil {
		t.Fatal("an over-bound prBody parsed")
	}
}

// TestHarnessFramingCarriesTheModeGrammar ties the mode-aware framing and
// injected clarification to the parser (#845 review): the changes shape each
// mode's text teaches must parse for that mode, and the text for a run that
// never opens a pull request never documents the pull-request fields as
// declarable — the grammar the model reads is exactly the grammar
// parseOutcome accepts for its run.
func TestHarnessFramingCarriesTheModeGrammar(t *testing.T) {
	const prShape = `{"outcome":"changes","prTitle":"...","prBody":"..."}`
	const bareShape = `{"outcome":"changes"}`
	for _, text := range []func(courierv1alpha1.Mode) string{harnessFraming, func(mode courierv1alpha1.Mode) string { return outcomeClarification(mode, nil) }} {
		for _, mode := range []courierv1alpha1.Mode{courierv1alpha1.ModeResolveIssue, courierv1alpha1.ModeContribute} {
			doc := text(mode)
			if !strings.Contains(doc, prShape) {
				t.Fatalf("mode %s: the mode text never teaches the required pr-carrying changes shape", mode)
			}
			if _, _, pr, _, err := parseOutcome(prShape, mode); err != nil || pr == nil {
				t.Fatalf("mode %s: the changes shape the text teaches must parse: pr = %#v, err = %v", mode, pr, err)
			}
			// The text claims a bare changes declaration is refused here;
			// the parser must say the same.
			if _, _, _, _, err := parseOutcome(bareShape, mode); err == nil {
				t.Fatalf("mode %s: the mode text claims a bare changes declaration is refused, but the parser accepted it", mode)
			}
		}
		for _, mode := range []courierv1alpha1.Mode{courierv1alpha1.ModeFixPR, courierv1alpha1.ModeRebase, courierv1alpha1.Mode("")} {
			doc := text(mode)
			if !strings.Contains(doc, bareShape) {
				t.Fatalf("mode %s: the mode text never teaches the bare changes shape", mode)
			}
			if strings.Contains(doc, `"prTitle"`) {
				t.Fatalf("mode %s: the mode text documents pull-request fields to a run that never opens one", mode)
			}
			if _, _, pr, _, err := parseOutcome(bareShape, mode); err != nil || pr != nil {
				t.Fatalf("mode %s: the changes shape the text teaches must parse: pr = %#v, err = %v", mode, pr, err)
			}
		}
	}
}

// TestOutcomeClarificationIsLaneGated ties the correction prompt to the
// lane's escalation grant (#930 review): a lane that grants escalation is
// offered the escalated declaration and its bounds, and the shape the text
// teaches parses; a lane that grants none keeps the text byte-for-byte as
// before the grant. The clarification's digest moves with the grant, so the
// provenance record pins the exact bytes the run can receive.
func TestOutcomeClarificationIsLaneGated(t *testing.T) {
	const escalatedShape = `{"outcome":"escalated","escalation":{"decisionNeeded":"...","alternativesConsidered":["..."],"evidence":"...","workCompleted":"..."}}`
	policy := &courierv1alpha1.EscalationPolicy{Target: "design-review-lane"}

	granted := outcomeClarification(courierv1alpha1.ModeResolveIssue, policy)
	if !strings.Contains(granted, escalatedShape) {
		t.Fatalf("escalation lane: the clarification never offers the escalated declaration shape:\n%s", granted)
	}
	if _, _, _, escalation, err := parseOutcome(escalatedShape, courierv1alpha1.ModeResolveIssue); err != nil || escalation == nil {
		t.Fatalf("escalation lane: the escalated shape the text teaches must parse: err = %v", err)
	}
	for _, bound := range []string{
		fmt.Sprintf("at most %d bytes", courierv1alpha1.MaxEscalationDecisionBytes),
		fmt.Sprintf("at most %d entries", courierv1alpha1.MaxEscalationAlternatives),
	} {
		if !strings.Contains(granted, bound) {
			t.Fatalf("escalation lane: the clarification never renders the bound %q:\n%s", bound, granted)
		}
	}

	denied := outcomeClarification(courierv1alpha1.ModeResolveIssue, nil)
	if strings.Contains(denied, "escalated") {
		t.Fatalf("no-escalation lane: the clarification offers an outcome the lane could not use:\n%s", denied)
	}

	// The digest must record the grant: the same run assembled with and
	// without the policy carries different outcome.clarification sections.
	clarificationDigest := func(escalation *courierv1alpha1.EscalationPolicy) string {
		surface, err := AssembleModelSurface(testBindings(), nil, nil, ModelSurfaceInputs{
			GatewayTransport: "openai",
			Mode:             courierv1alpha1.ModeResolveIssue,
			Escalation:       escalation,
		})
		if err != nil {
			t.Fatal(err)
		}
		var decoded modelSurface
		if err := json.Unmarshal(surface.Encoding, &decoded); err != nil {
			t.Fatal(err)
		}
		for _, section := range decoded.Sections {
			if section.Name == "outcome.clarification" {
				return section.Digest
			}
		}
		t.Fatalf("sections = %+v, want an outcome.clarification section", decoded.Sections)
		return ""
	}
	if grantedDigest, deniedDigest := clarificationDigest(policy), clarificationDigest(nil); grantedDigest == deniedDigest {
		t.Fatalf("the clarification digest never moved with the lane's escalation grant: %s", grantedDigest)
	}
}

// TestStatusReporterRecordsPullRequestIdentity proves the harness side of
// the durable record: the created number rides a dedicated status patch, and
// the broker fence — not the reporter — owns one-identity-per-run (#844).
func TestStatusReporterRecordsPullRequestIdentity(t *testing.T) {
	transport := &recordingStatusTransport{}
	reporter := testReporter(transport)
	if err := reporter.PullRequestOpened(context.Background(), 844); err != nil {
		t.Fatal(err)
	}
	patches := transport.sent()
	if len(patches) != 1 || patches[0].PullRequest == nil || patches[0].PullRequest.Number != 844 {
		t.Fatalf("patches = %+v, want one patch carrying pull request 844", patches)
	}
	if err := reporter.PullRequestOpened(context.Background(), 0); err == nil {
		t.Fatal("a malformed pull-request number reached the wire")
	}
	if len(transport.sent()) != 1 {
		t.Fatal("the malformed write reached the broker")
	}
}

// TestCriteriaEnvelopeIsPinnedIntoTheCoordinatorSession proves the native
// coordinator receives the operator's pinned criterion envelope as system
// framing — it has no shell to read COURIER_CRITERIA itself — and that the
// model-surface digest covers the identical section text (#844).
func TestCriteriaEnvelopeIsPinnedIntoTheCoordinatorSession(t *testing.T) {
	criteriaJSON := modelsurfaceCriteriaJSON(t, "sha256:"+strings.Repeat("b", 64))
	gateway, mock, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk(`{"outcome":"blocked_external","missing":"a decision from the human"}`), finishChunk("stop"))})
	defer cleanup()
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
	})
	if err != nil {
		t.Fatal(err)
	}
	inv := testInvocation()
	inv.Criteria = criteriaJSON
	result := coordinator.Run(context.Background(), inv)
	if result.Kind != courierv1alpha1.NativeResultBlockedExternal {
		t.Fatalf("result = %+v, want the blocked_external ending", result)
	}
	if len(mock.calls) != 1 {
		t.Fatalf("model requests = %d, want one", len(mock.calls))
	}
	var request struct {
		Messages []Message `json:"messages"`
	}
	if err := json.Unmarshal([]byte(mock.calls[0].rawBody), &request); err != nil {
		t.Fatal(err)
	}
	pinned := criteriaEnvelopeSection(criteriaJSON)
	var pinnedAt string
	for _, message := range request.Messages {
		if message.Role == "system" && message.Content == pinned {
			pinnedAt = message.Role
		}
	}
	if pinnedAt == "" {
		t.Fatalf("no system message carries the pinned criterion envelope:\n%s", mock.calls[0].rawBody)
	}
	// The model-surface section digest must be the digest of the identical
	// pinned text: the transcript and the provenance cannot drift.
	surface, err := coordinator.ModelSurface(ModelSurfaceInputs{
		GatewayTransport: "openai",
		CriteriaJSON:     criteriaJSON,
		Mode:             inv.Mode,
		Escalation:       inv.Escalation,
	})
	if err != nil {
		t.Fatal(err)
	}
	var decoded modelSurface
	if err := json.Unmarshal(surface.Encoding, &decoded); err != nil {
		t.Fatalf("decode: %v", err)
	}
	var found bool
	for _, candidate := range decoded.Sections {
		if candidate.Name != "criteria.envelope" {
			continue
		}
		found = true
		if candidate.Role != "system" || candidate.Digest != textDigest(pinned) {
			t.Fatalf("section = %+v, want the system digest of the pinned section text", candidate)
		}
	}
	if !found {
		t.Fatalf("sections = %+v, want a criteria.envelope section", decoded.Sections)
	}
	// The mode-specific grammar sections must carry the digest of the exact
	// text this run's mode pins, so the framing the model reads and the
	// provenance record cannot drift by mode (#845 review).
	for _, want := range []struct {
		name, text string
	}{
		{"coordinator.framing", harnessFraming(inv.Mode)},
		{"outcome.clarification", outcomeClarification(inv.Mode, inv.Escalation)},
	} {
		var match bool
		for _, candidate := range decoded.Sections {
			if candidate.Name != want.name {
				continue
			}
			match = true
			if candidate.Digest != textDigest(want.text) {
				t.Fatalf("section %q digest = %q, want the digest of the mode-specific pinned text", want.name, candidate.Digest)
			}
		}
		if !match {
			t.Fatalf("sections = %+v, want a %s section", decoded.Sections, want.name)
		}
	}
}

// TestFinishOpensNoPullRequestWithoutAStatusPath proves ordering: the
// identity write is load-bearing, so a build that cannot make the identity
// durable must refuse the side effect, not open a pull request it can never
// record (#844).
func TestFinishOpensNoPullRequestWithoutAStatusPath(t *testing.T) {
	publisher := &mockPublisher{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: &Gateway{BaseURL: "http://gateway.invalid"},
		Bindings:  testBindings(),
		Publisher: publisher,
	})
	if err != nil {
		t.Fatal(err)
	}
	result := coordinator.finish(context.Background(), testInvocation(), executor.OutcomeChanges, "done", nil, pullRequestDeclaration, nil)
	if result.Kind != courierv1alpha1.NativeResultInfrastructureFailed {
		t.Fatalf("result = %+v, want an infrastructure failure without a status path", result)
	}
	if publisher.opens() != 0 {
		t.Fatalf("pull-request opens = %d, want none without a status path", publisher.opens())
	}
}
