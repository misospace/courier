package e2e

// TestFixtureForgeReadControlPath drives a broker-routed model-facing forge
// read through the production control wiring (#893): the coordinator's forge
// tool, the production BrokerForgeClient, the broker's /v1/forge/call route,
// and the production ForgeAdapter over the local-git double. The read that
// names the run's pinned repository reaches the provider; the read that
// names another repository is refused by the adapter's pinned policy before
// the provider sees it; and a credential no longer bound to a live control
// pod is refused at the route's authentication, also before the provider.
//
// Every refusal is evidence the model itself receives: the scripted gateway
// records the transcript it was sent, so the tool results the harness fed
// back — the provider's answer and the denials — are asserted as the model
// saw them, and the run still finishes and publishes through them.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/forge/forgetest"
	"github.com/misospace/courier/internal/harness"
	"github.com/misospace/courier/internal/topology"
)

// forgeReadCrossRepo is a repository outside the run's pinned policy. The
// adapter must refuse it before any provider call.
const forgeReadCrossRepo = "other/repo"

// TestFixtureForgeReadControlPath is the #893 end-to-end regression.
func TestFixtureForgeReadControlPath(t *testing.T) {
	if envtestClient == nil {
		t.Skip("KUBEBUILDER_ASSETS is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), fixtureDeadline)
	defer cancel()

	canonical := fixtureOwner + "/" + fixtureRepo
	f := newFixtureWorld(t, []modelResponse{
		{sse: sse(contentChunk("probe"), finishChunk("stop"))},
		{sse: sse(toolCallChunk(0, "call-forge-read", "forge",
			`{"operation":"read-work-item","arguments":{"repo":"`+canonical+`","id":"`+fmt.Sprint(fixtureIssue)+`"}}`),
			finishChunk("tool_calls"))},
		{sse: sse(toolCallChunk(0, "call-forge-cross", "forge",
			`{"operation":"read-work-item","arguments":{"repo":"`+forgeReadCrossRepo+`","id":"1"}}`),
			finishChunk("tool_calls"))},
		{sse: sse(contentChunk(fixtureChangesDeclaration()), finishChunk("stop"))},
	}, fixtureProposal{name: "widget.txt", content: "the widget\n"})
	f.src = newRecordingSource("receipt-" + f.git.BaseOID[:8])
	f.sourceAdapter = f.src
	f.runName = "e2e-forge-read"
	f.laneName = "e2e-lane-forge-read"
	f.namespace = "courier-runs-forge-read"
	f.prepareCluster(t)
	f.admit(t, ctx)

	gateway := f.newGateway()
	f.buildPublication(t, ctx)

	reviews := newTokenReviews("system:serviceaccount:"+f.namespace+":"+topology.ControlSAName(f.run.Name),
		f.controlSAUID, f.controlPod.Name, string(f.controlPod.UID))
	reviews.register(fixtureBrokerToken, "system:serviceaccount:"+f.namespace+":"+topology.ControlSAName(f.run.Name),
		f.controlSAUID, f.controlPod.Name, string(f.controlPod.UID))
	authenticator := f.buildAuthenticator(t, ctx, reviews)
	f.statusTransport, f.reporter = f.buildStatusPath(t, ctx, authenticator, f.controlPod, fixtureBrokerToken)

	probe := f.newProbe(t, ctx, authenticator, fixtureBrokerToken)
	f.capabilityGate(t, ctx, gateway, probe)
	f.importProposal(t, ctx, f.proposal, "", fixtureBrokerToken)

	// The model-facing forge seam: the production client over the fixture's
	// broker listener, with the control incarnation's own credential — the
	// same wiring cmd/courier-control performs from the run identity.
	f.forge = &harness.BrokerForgeClient{
		BaseURL:     f.brokerServer.URL,
		TokenSource: harness.NewStaticBrokerTokenSource([]byte(fixtureBrokerToken)),
		HTTP:        f.brokerServer.Client(),
	}

	readsBefore := pinnedWorkItemReads(f.provider, canonical)
	delegator := f.newDelegator(t, f.controlPod, f.workerKey)
	f.publisher = f.publisherFor(t, f.proposal, "", fixtureBrokerToken)
	coordinator := f.newCoordinator(t, gateway, delegator, f.publisher, f.reporter)

	f.result = coordinator.Run(ctx, f.invocation(t))
	if f.result.Kind != courierv1alpha1.NativeResultPublished {
		t.Fatalf("harness result = %+v, want a published ending", f.result)
	}
	if exceeded := f.model.Exceeded(); exceeded != 0 {
		t.Fatalf("the scripted gateway received %d unscripted requests", exceeded)
	}

	// The seam was offered to the model: the coordinator's turn presented
	// the forge tool alongside the others.
	log := f.model.RequestLog()
	if len(log) != 4 {
		t.Fatalf("model requests = %d, want the probe plus the two forge turns plus the declaration", len(log))
	}
	if !slices.Contains(log[1].Tools, "forge") {
		t.Fatalf("tools offered on the coordinator's first turn = %v, want the forge seam", log[1].Tools)
	}

	// The pinned read reached the provider exactly once through the route,
	// and the model received the provider's answer verbatim.
	if got := pinnedWorkItemReads(f.provider, canonical) - readsBefore; got != 1 {
		t.Fatalf("broker-routed work-item reads of %q = %d, want exactly one", canonical, got)
	}
	assertToolResult(t, log, "call-forge-read", "Add the widget", "")

	// The cross-repository read was refused by the adapter's pinned policy
	// before the provider saw it, and the model received the route's own
	// denial — a definite one the run carries on past.
	if ops := unpinningOps(f.provider, forgeReadCrossRepo); len(ops) != 0 {
		t.Fatalf("the provider recorded %d calls for %q: the pinned policy refused before the provider", len(ops), forgeReadCrossRepo)
	}
	assertToolResult(t, log, "call-forge-cross", "denied the operation", "Add the widget")

	// The unauthenticated refusal: a credential bound to a control pod that
	// no longer exists is refused at the route's authentication, before any
	// policy check and before the provider.
	reviews.register("stale-forge-credential", "system:serviceaccount:"+f.namespace+":"+topology.ControlSAName(f.run.Name),
		f.controlSAUID, f.controlPod.Name, "gone-control-pod-uid")
	stale := &harness.BrokerForgeClient{
		BaseURL:     f.brokerServer.URL,
		TokenSource: harness.NewStaticBrokerTokenSource([]byte("stale-forge-credential")),
		HTTP:        f.brokerServer.Client(),
	}
	readsBeforeStale := pinnedWorkItemReads(f.provider, canonical)
	_, err := stale.Call(ctx, "read-work-item", `{"repo":"`+canonical+`","id":"`+fmt.Sprint(fixtureIssue)+`"}`)
	var callErr *harness.BrokerCallError
	if !errors.As(err, &callErr) {
		t.Fatalf("stale-credential read error = %v, want the broker's own refusal", err)
	}
	if callErr.StatusCode != http.StatusUnauthorized {
		t.Fatalf("stale-credential read status = %d, want %d", callErr.StatusCode, http.StatusUnauthorized)
	}
	if callErr.Retryable {
		t.Fatalf("stale-credential refusal = %+v, want a definite one a retry cannot change", callErr)
	}
	if got := pinnedWorkItemReads(f.provider, canonical) - readsBeforeStale; got != 0 {
		t.Fatalf("the refused credential still drove %d provider reads", got)
	}
}

// pinnedWorkItemReads counts the provider's work-item reads of one
// repository: the reads that cleared the adapter's pinned policy.
func pinnedWorkItemReads(provider *forgetest.LocalGit, repo string) int {
	reads := 0
	for _, op := range provider.OpsOf(forgetest.LocalGitOpReadWorkItem) {
		if op.Repo == repo {
			reads++
		}
	}
	return reads
}

// unpinningOps counts every provider call naming one repository: for a
// repository outside the pinned policy, the honest count is zero.
func unpinningOps(provider *forgetest.LocalGit, repo string) []forgetest.LocalGitOp {
	var ops []forgetest.LocalGitOp
	for _, op := range provider.Ops() {
		if op.Repo == repo {
			ops = append(ops, op)
		}
	}
	return ops
}

// assertToolResult asserts the transcript the model was sent next carries a
// tool result for one call id containing wanted and excluding unwanted.
func assertToolResult(t *testing.T, log []modelRequest, callID, wanted, unwanted string) {
	t.Helper()
	for _, request := range log {
		for _, message := range request.Messages {
			if message.Role != "tool" || message.ToolCallID != callID {
				continue
			}
			if !strings.Contains(message.Content, wanted) {
				t.Fatalf("tool result for %s = %q, want it to contain %q", callID, message.Content, wanted)
			}
			if unwanted != "" && strings.Contains(message.Content, unwanted) {
				t.Fatalf("tool result for %s = %q, want no %q in a refusal", callID, message.Content, unwanted)
			}
			return
		}
	}
	t.Fatalf("no tool result for %s reached the model: %v", callID, log)
}
