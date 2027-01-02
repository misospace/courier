package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/devenv"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/protocol"
)

// pullRequestDeclaration is the declared changes title/body a resolve-issue
// run must carry for the finish step (#844).
var pullRequestDeclaration = &declaredPullRequest{
	title: "Resolve issue #7",
	body:  "Closes #7. Ships the fix.",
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

	result := coordinator.finish(context.Background(), testInvocation(), executor.OutcomeChanges, "", "done", nil, pullRequestDeclaration, nil)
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

	result := coordinator.finish(context.Background(), testInvocation(), executor.OutcomeChanges, "", "done", nil, pullRequestDeclaration, nil)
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
		result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "", "done", nil, pullRequestDeclaration, nil)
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

	result := coordinator.finish(context.Background(), testInvocation(), executor.OutcomeChanges, "", "done", nil, pullRequestDeclaration, nil)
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
		// A fix-pr changes declaration carries its round summary; a rebase
		// declaration carries none. Neither mode opens a pull request.
		summary := ""
		if mode == courierv1alpha1.ModeFixPR {
			summary = "addressed the findings"
		}
		result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, summary, "done", nil, nil, nil)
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

	result := coordinator.finish(context.Background(), testInvocation(), executor.OutcomeChanges, "", "done", nil, pullRequestDeclaration, nil)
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

	result := coordinator.finish(context.Background(), testInvocation(), executor.OutcomeChanges, "", "done", nil, pullRequestDeclaration, nil)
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
		if _, _, _, _, _, err := parseOutcome(`{"outcome":"changes"}`, mode); err == nil {
			t.Fatalf("mode %s: a bare changes declaration parsed without the required prTitle and prBody", mode)
		}
		if _, _, _, _, _, err := parseOutcome(`{"outcome":"changes","prTitle":"Resolve issue #7"}`, mode); err == nil {
			t.Fatalf("mode %s: a changes declaration missing prBody parsed", mode)
		}
		if _, _, pr, _, _, err := parseOutcome(valid, mode); err != nil || pr == nil ||
			pr.title != "Resolve issue #7" || pr.body != "Closes #7. Ships the fix." {
			t.Fatalf("mode %s: the valid declaration must parse into the declared title and body: pr = %#v, err = %v", mode, pr, err)
		}
		if _, _, _, _, _, err := parseOutcome(longTitle, mode); err == nil {
			t.Fatalf("mode %s: an over-bound prTitle parsed", mode)
		}
	}
	for _, mode := range []courierv1alpha1.Mode{courierv1alpha1.ModeRebase, courierv1alpha1.Mode("")} {
		if _, _, pr, _, _, err := parseOutcome(`{"outcome":"changes"}`, mode); err != nil || pr != nil {
			t.Fatalf("mode %s: a bare changes declaration must parse with no pull-request data: pr = %#v, err = %v", mode, pr, err)
		}
		if _, _, _, _, _, err := parseOutcome(valid, mode); err == nil {
			t.Fatalf("mode %s: a pr-carrying changes declaration parsed although this run never opens a pull request", mode)
		}
	}
	// A fix-pr changes declaration must carry the round's summary: the posted
	// summary names the findings, the changes, and the validation, so a bare
	// declaration is refused rather than rendered generically.
	if _, _, _, _, _, err := parseOutcome(`{"outcome":"changes"}`, courierv1alpha1.ModeFixPR); err == nil {
		t.Fatal("a bare changes declaration parsed for fix-pr although its round summary is required")
	}
	if _, _, _, _, summary, err := parseOutcome(`{"outcome":"changes","summary":"did the work"}`, courierv1alpha1.ModeFixPR); err != nil || summary == "" {
		t.Fatalf("the summary-carrying changes declaration must parse for fix-pr: summary = %q, err = %v", summary, err)
	}
	if _, _, _, _, _, err := parseOutcome(valid, courierv1alpha1.ModeFixPR); err == nil {
		t.Fatal("a pr-carrying changes declaration parsed for fix-pr although this run never opens a pull request")
	}
	if _, _, _, _, _, err := parseOutcome(`{"outcome":"no_change_needed","evidence":"done","prTitle":"Resolve issue #7","prBody":"Closes #7. Ships the fix."}`, courierv1alpha1.ModeResolveIssue); err == nil {
		t.Fatal("pull-request fields on a non-changes outcome parsed")
	}
	// The bound is checked before the JSON tail: an over-bound body rides in
	// a document whose parse would otherwise succeed.
	if _, _, _, _, _, err := parseOutcome(longBody, courierv1alpha1.ModeResolveIssue); err == nil {
		t.Fatal("an over-bound prBody parsed")
	}
}

// TestHarnessFramingCarriesTheModeGrammar ties the mode-aware framing and
// injected clarification to the parser (#845 review): the changes shape each
// mode's text teaches must parse for that mode, and the text for a run that
// never opens a pull request never documents the pull-request fields as
// declarable — the grammar the model reads is exactly the grammar
// parseOutcome accepts for its run. A fix-pr run's text teaches the round's
// summary field as required, never the bare changes shape, and the summary
// shape it documents parses there and nowhere else.
func TestHarnessFramingCarriesTheModeGrammar(t *testing.T) {
	const prShape = `{"outcome":"changes","prTitle":"...","prBody":"..."}`
	const bareShape = `{"outcome":"changes"}`
	const summaryShape = `{"outcome":"changes","summary":"..."}`
	for _, text := range []func(courierv1alpha1.Mode) string{harnessFraming, func(mode courierv1alpha1.Mode) string { return outcomeClarification(mode, nil) }} {
		for _, mode := range []courierv1alpha1.Mode{courierv1alpha1.ModeResolveIssue, courierv1alpha1.ModeContribute} {
			doc := text(mode)
			if !strings.Contains(doc, prShape) {
				t.Fatalf("mode %s: the mode text never teaches the required pr-carrying changes shape", mode)
			}
			if _, _, pr, _, _, err := parseOutcome(prShape, mode); err != nil || pr == nil {
				t.Fatalf("mode %s: the changes shape the text teaches must parse: pr = %#v, err = %v", mode, pr, err)
			}
			// The text claims a bare changes declaration is refused here;
			// the parser must say the same.
			if _, _, _, _, _, err := parseOutcome(bareShape, mode); err == nil {
				t.Fatalf("mode %s: the mode text claims a bare changes declaration is refused, but the parser accepted it", mode)
			}
		}
		for _, mode := range []courierv1alpha1.Mode{courierv1alpha1.ModeRebase, courierv1alpha1.Mode("")} {
			doc := text(mode)
			if !strings.Contains(doc, bareShape) {
				t.Fatalf("mode %s: the mode text never teaches the bare changes shape", mode)
			}
			if strings.Contains(doc, `"prTitle"`) {
				t.Fatalf("mode %s: the mode text documents pull-request fields to a run that never opens one", mode)
			}
			if _, _, pr, _, _, err := parseOutcome(bareShape, mode); err != nil || pr != nil {
				t.Fatalf("mode %s: the changes shape the text teaches must parse: pr = %#v, err = %v", mode, pr, err)
			}
		}
		// The fix-pr grammar teaches the round's summary field as required:
		// the shape it documents parses for a fix-pr run and for no other
		// mode, the bare shape never appears in its text, and the parser
		// refuses the bare shape there just as the text says.
		doc := text(courierv1alpha1.ModeFixPR)
		if !strings.Contains(doc, summaryShape) {
			t.Fatalf("the fix-pr text never teaches the round summary shape:\n%s", doc)
		}
		if strings.Contains(doc, bareShape) {
			t.Fatalf("the fix-pr text teaches the bare changes shape although its round summary is required:\n%s", doc)
		}
		if _, _, _, _, _, err := parseOutcome(bareShape, courierv1alpha1.ModeFixPR); err == nil {
			t.Fatal("the fix-pr text claims a changes declaration without a summary is refused, but the parser accepted it")
		}
		if _, _, _, _, summary, err := parseOutcome(summaryShape, courierv1alpha1.ModeFixPR); err != nil || summary == "" {
			t.Fatalf("the summary shape the fix-pr text teaches must parse: summary = %q, err = %v", summary, err)
		}
		for _, mode := range []courierv1alpha1.Mode{courierv1alpha1.ModeResolveIssue, courierv1alpha1.ModeContribute, courierv1alpha1.ModeRebase} {
			if _, _, _, _, _, err := parseOutcome(summaryShape, mode); err == nil {
				t.Fatalf("mode %s: a round summary parsed although only a fix-pr run posts one", mode)
			}
		}
	}
}

// TestFixPRFramingMatchesTheRoundCadence ties the fix-pr framing to the
// round's real cadence: the round publishes once, after the declaration
// reaches trusted control, so the text asks for locally integrated and
// validated work and names the publication as control's act. A text that
// demands a push the coordinator cannot make is a goal it can never meet,
// and a coordinator that believes it may never declare the outcome that
// triggers the publication. Every other mode publishes each brief as it
// completes, so its text still names the push.
func TestFixPRFramingMatchesTheRoundCadence(t *testing.T) {
	text := harnessFraming(courierv1alpha1.ModeFixPR)
	if strings.Contains(text, "pushed to the run branch") {
		t.Fatalf("the fix-pr framing demands a push before the declaration:\n%s", text)
	}
	if strings.Contains(text, "integrated and published head") {
		t.Fatalf("the fix-pr framing validates against a head this round has not published:\n%s", text)
	}
	if !strings.Contains(text, "locally integrated and validated") {
		t.Fatalf("the fix-pr framing never asks for the locally integrated and validated work:\n%s", text)
	}
	if !strings.Contains(text, "trusted control publishes the integrated work") {
		t.Fatalf("the fix-pr framing never names the publication as trusted control's act:\n%s", text)
	}
	clarification := outcomeClarification(courierv1alpha1.ModeFixPR, nil)
	if strings.Contains(clarification, "pushed to the run branch") {
		t.Fatalf("the fix-pr clarification demands a push before the declaration:\n%s", clarification)
	}
	if !strings.Contains(harnessFraming(courierv1alpha1.ModeRebase), "pushed to the run branch") {
		t.Fatal("a mode that publishes each brief as it completes must still name the push")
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
	if _, _, _, escalation, _, err := parseOutcome(escalatedShape, courierv1alpha1.ModeResolveIssue); err != nil || escalation == nil {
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
	result := coordinator.finish(context.Background(), testInvocation(), executor.OutcomeChanges, "", "done", nil, pullRequestDeclaration, nil)
	if result.Kind != courierv1alpha1.NativeResultInfrastructureFailed {
		t.Fatalf("result = %+v, want an infrastructure failure without a status path", result)
	}
	if publisher.opens() != 0 {
		t.Fatalf("pull-request opens = %d, want none without a status path", publisher.opens())
	}
}

// headProviderPublisher is a mockPublisher that also implements the
// IntegrationHeadProvider seam, returning a fixed head.
type headProviderPublisher struct {
	mockPublisher
	head string
}

func (p *headProviderPublisher) IntegrationHead(context.Context) (string, error) {
	return p.head, nil
}

// TestPreparedWorkHeadUsesIntegrationHeadProvider pins that when the
// publisher implements the IntegrationHeadProvider seam, preparedWorkHead
// returns the integration tree head rather than a registration-ordered
// brief commit. This is the fix for the ordering bug: briefs registered as
// [A, B, C] may integrate as [C, A, B], and the actual head is B's commit,
// not C's (the last in registration order).
func TestPreparedWorkHeadUsesIntegrationHeadProvider(t *testing.T) {
	publisher := &headProviderPublisher{head: "actual-integration-head"}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: &Gateway{BaseURL: "http://gateway.invalid"},
		Bindings:  testBindings(),
		Publisher: publisher,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Record a brief result with a different commit to prove the seam wins.
	if _, err := coordinator.briefs.Register(Brief{ID: "brief-1", Role: "worker", Objective: "test", SuccessCheck: "done"}); err != nil {
		t.Fatal(err)
	}
	coordinator.briefs.RecordResult("brief-1", BriefResult{
		BriefID: "brief-1",
		Summary: "done",
		Commit:  "registration-order-commit",
	})
	head := coordinator.preparedWorkHead(context.Background())
	if head != "actual-integration-head" {
		t.Fatalf("preparedWorkHead = %q, want the integration head %q", head, "actual-integration-head")
	}
}

// TestPreparedWorkHeadFallsBackToBriefRegistry pins that when the publisher
// does not implement the IntegrationHeadProvider seam, preparedWorkHead
// falls back to the brief registry's recorded commits.
func TestPreparedWorkHeadFallsBackToBriefRegistry(t *testing.T) {
	publisher := &mockPublisher{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: &Gateway{BaseURL: "http://gateway.invalid"},
		Bindings:  testBindings(),
		Publisher: publisher,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coordinator.briefs.Register(Brief{ID: "brief-1", Role: "worker", Objective: "test", SuccessCheck: "done"}); err != nil {
		t.Fatal(err)
	}
	if _, err := coordinator.briefs.Register(Brief{ID: "brief-2", Role: "worker", Objective: "test", SuccessCheck: "done"}); err != nil {
		t.Fatal(err)
	}
	coordinator.briefs.RecordResult("brief-1", BriefResult{
		BriefID: "brief-1",
		Summary: "done",
		Commit:  "commit-from-brief-1",
	})
	coordinator.briefs.RecordResult("brief-2", BriefResult{
		BriefID: "brief-2",
		Summary: "done",
		Commit:  "commit-from-brief-2",
	})
	head := coordinator.preparedWorkHead(context.Background())
	if head != "commit-from-brief-2" {
		t.Fatalf("preparedWorkHead = %q, want the last registered brief's commit %q", head, "commit-from-brief-2")
	}
}

// TestPreparedWorkHeadEmptyWhenNoCommits pins that preparedWorkHead returns
// an empty string when no brief has a recorded commit.
func TestPreparedWorkHeadEmptyWhenNoCommits(t *testing.T) {
	publisher := &mockPublisher{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: &Gateway{BaseURL: "http://gateway.invalid"},
		Bindings:  testBindings(),
		Publisher: publisher,
	})
	if err != nil {
		t.Fatal(err)
	}
	head := coordinator.preparedWorkHead(context.Background())
	if head != "" {
		t.Fatalf("preparedWorkHead = %q, want empty when no commits are recorded", head)
	}
}

func newWorkspaceReportCoordinator(t *testing.T, forge ForgeOps) *Coordinator {
	t.Helper()
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport:           &Gateway{BaseURL: "http://gateway.invalid"},
		Bindings:            testBindings(),
		Forge:               forge,
		WorkerWorkspacePath: "/test-worker-root",
	})
	if err != nil {
		t.Fatal(err)
	}
	return coordinator
}

func setWorkspaceReportSnapshot(c *Coordinator, ready bool, tip string, gen uint64, state devenv.State) {
	c.snapshotMu.Lock()
	defer c.snapshotMu.Unlock()
	c.snapshotReady, c.snapshotTip, c.snapshotGen, c.workspaceContractState = ready, tip, gen, state
}

func workspaceReportContains(t *testing.T, report, want string) {
	t.Helper()
	if !strings.Contains(report, want) {
		t.Fatalf("workspace report missing %q:\n%s", want, report)
	}
}

func workspaceReportNotContains(t *testing.T, report, want string) {
	t.Helper()
	if strings.Contains(report, want) {
		t.Fatalf("workspace report unexpectedly contains %q:\n%s", want, report)
	}
}

func workspaceReportToolsLine(report string) string {
	for _, line := range strings.Split(report, "\n") {
		if strings.Contains(line, "Tools for this role:") {
			return line
		}
	}
	return ""
}

func TestWorkspaceReportActivationOnlyTooling(t *testing.T) {
	coordinator := newWorkspaceReportCoordinator(t, nil)
	setWorkspaceReportSnapshot(coordinator, true, "tip-1", 2, devenv.StateApproved)
	coordinator.recordBootstrapReceipt(BootstrapReceipt{
		Status: BootstrapReceiptApplied,
		Diagnostics: map[string]string{
			"courier-mise-version":   "mise 2026.1.0",
			"courier-mise-path":      "/usr/local/bin/mise",
			"courier-mise-toolchain": "/usr/local/share/courier/mise-data",
			"courier-mise-offline":   "true",
			"courier-mise-tools":     "go@1.27.5, helm@4.3.3",
		},
	})
	coordinator.storeBootstrapEnv([]string{"MISE_DATA_DIR=/tmp/xyz-secret-value", "PATH=/xyz-secret-path", "GOFLAGS=-mod=mod-secret"})

	report := coordinator.workspaceReport(RoleCoordinator, coordinator.coordinatorTools())
	for _, want := range []string{"mise 2026.1.0", "/usr/local/bin/mise", "/usr/local/share/courier/mise-data", "activation", "base-PATH", "MISE_DATA_DIR", "Activated environment key names (3)", "go@1.27.5", "helm@4.3.3", "Activation-provided tools (installed, from approved .mise/config.toml): go@1.27.5, helm@4.3.3"} {
		workspaceReportContains(t, report, want)
	}
	for _, unwanted := range []string{"/tmp/xyz-secret-value", "/xyz-secret-path", "-mod=mod-secret"} {
		workspaceReportNotContains(t, report, unwanted)
	}
}

func TestWorkspaceReportMissingTooling(t *testing.T) {
	coordinator := newWorkspaceReportCoordinator(t, nil)
	report := coordinator.workspaceReport(RoleCoordinator, coordinator.coordinatorTools())
	workspaceReportContains(t, report, "not yet materialized")
	workspaceReportContains(t, report, "Contract state: unknown")
	workspaceReportContains(t, report, "not available via activation")
	workspaceReportContains(t, report, "does not imply any command ran")
	workspaceReportContains(t, report, "none observed yet in this incarnation")
	workspaceReportNotContains(t, report, "courier-mise-version:")

	setWorkspaceReportSnapshot(coordinator, true, "tip-1", 1, devenv.StateApproved)
	workspaceReportContains(t, coordinator.workspaceReport(RoleCoordinator, coordinator.coordinatorTools()), "NOT yet proven available")
}

func TestWorkspaceReportNamesWorkerRoot(t *testing.T) {
	coordinator := newWorkspaceReportCoordinator(t, nil)
	setWorkspaceReportSnapshot(coordinator, true, "tip-1", 1, devenv.StateApproved)
	for _, report := range []string{
		coordinator.workspaceReport(RoleCoordinator, coordinator.coordinatorTools()),
		coordinator.workspaceReport("coder", coordinator.subagentTools()),
	} {
		workspaceReportContains(t, report, "fixed worker root /test-worker-root")
		workspaceReportNotContains(t, report, "path unknown to control")
	}

	unconfigured, err := NewCoordinator(CoordinatorConfig{
		Transport: &Gateway{BaseURL: "http://gateway.invalid"},
		Bindings:  testBindings(),
	})
	if err != nil {
		t.Fatal(err)
	}
	workspaceReportContains(t, unconfigured.workspaceReport(RoleCoordinator, unconfigured.coordinatorTools()), "fixed worker root (path unknown to control)")
}

func TestWorkspaceReportChangedWorkspace(t *testing.T) {
	coordinator := newWorkspaceReportCoordinator(t, nil)
	setWorkspaceReportSnapshot(coordinator, true, "tip-1", 1, devenv.StateApproved)
	coordinator.recordBootstrapReceipt(BootstrapReceipt{Status: BootstrapReceiptApplied, Diagnostics: map[string]string{"courier-mise-version": "mise 1.0"}})
	coordinator.storeBootstrapEnv([]string{"OLD_KEY=old-secret-value"})
	first := coordinator.workspaceReport(RoleCoordinator, coordinator.coordinatorTools())
	workspaceReportContains(t, first, "tip-1")
	workspaceReportContains(t, first, "mise 1.0")
	workspaceReportContains(t, first, "Activation-provided tools: none observed in the applied bootstrap diagnostics")

	setWorkspaceReportSnapshot(coordinator, true, "tip-2", 5, devenv.StateApproved)
	coordinator.recordBootstrapReceipt(BootstrapReceipt{Status: BootstrapReceiptApplied, Diagnostics: map[string]string{"courier-mise-version": "mise 2.0"}})
	coordinator.storeBootstrapEnv([]string{"NEW_KEY=new-secret-value"})
	second := coordinator.workspaceReport(RoleCoordinator, coordinator.coordinatorTools())
	workspaceReportContains(t, second, "Activation-provided tools: none observed in the applied bootstrap diagnostics")
	for _, want := range []string{"tip-2", "Workspace generation: 5", "mise 2.0", "NEW_KEY"} {
		workspaceReportContains(t, second, want)
	}
	for _, unwanted := range []string{"tip-1", "mise 1.0", "OLD_KEY", "new-secret-value"} {
		workspaceReportNotContains(t, second, unwanted)
	}
}

func TestWorkspaceReportRestrictedDelegatedRole(t *testing.T) {
	coordinator := newWorkspaceReportCoordinator(t, surfaceStubForge{})
	coordinatorReport := coordinator.workspaceReport(RoleCoordinator, coordinator.coordinatorTools())
	delegatedReport := coordinator.workspaceReport("coder", coordinator.subagentTools())
	workspaceReportContains(t, coordinatorReport, "broker-mediated read operations only")
	workspaceReportContains(t, coordinatorReport, "Forge: available;")
	workspaceReportContains(t, delegatedReport, "Forge: not available to sub-agents")
	if got := workspaceReportToolsLine(coordinatorReport); !strings.Contains(got, "forge") || !strings.Contains(got, "check") || !strings.Contains(got, "delegate") {
		t.Fatalf("coordinator tools line = %q", got)
	}
	if got := workspaceReportToolsLine(delegatedReport); !strings.Contains(got, "Tools for this role: shell") || strings.Contains(got, "Tools for this role: shell,") {
		t.Fatalf("delegated tools line = %q, want shell only", got)
	}
	workspaceReportContains(t, newWorkspaceReportCoordinator(t, nil).workspaceReport(RoleCoordinator, coordinator.coordinatorTools()), "Forge: unavailable.")
}

func TestWorkspaceReportEvidenceBackedChecks(t *testing.T) {
	coordinator := newWorkspaceReportCoordinator(t, nil)
	setWorkspaceReportSnapshot(coordinator, true, "tip-1", 3, devenv.StateAbsent)
	coordinator.checks.mu.Lock()
	entry := &checkEntry{key: "k1", receipt: &checkReceipt{command: "go test ./internal/harness", status: protocol.ResultCompleted, exitCode: 0, gen: 3}, done: make(chan struct{})}
	close(entry.done)
	coordinator.checks.entries["k1"] = entry
	coordinator.checks.mu.Unlock()

	// A receipt from an older generation describes a workspace that no
	// longer exists and must not be reported as evidence for this one.
	coordinator.checks.mu.Lock()
	stale := &checkEntry{key: "k0", receipt: &checkReceipt{command: "stale command", status: protocol.ResultCompleted, exitCode: 0, gen: 2}, done: make(chan struct{})}
	close(stale.done)
	coordinator.checks.entries["k0"] = stale
	coordinator.checks.mu.Unlock()
	report := coordinator.workspaceReport(RoleCoordinator, coordinator.coordinatorTools())
	workspaceReportContains(t, report, "go test ./internal/harness — exit 0, generation 3")
	workspaceReportNotContains(t, report, "stale command")
	workspaceReportNotContains(t, report, "mise run test")
}
