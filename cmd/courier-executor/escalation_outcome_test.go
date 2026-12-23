package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/misospace/courier/internal/executor"
)

// The escalated outcome (#930): a run that hits an unresolved design question
// hands a bounded brief to the lane's escalation target. A lane that grants no
// target routes nothing, so the run parks exactly as it does today — as a
// human decision — and the brief's decision becomes the question it posts.

const escalationDecision = "Which payment provider should the run use?"

func escalationDeclaration(t *testing.T, brief map[string]any) string {
	t.Helper()
	encoded, err := json.Marshal(map[string]any{"outcome": "escalated", "escalation": brief})
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

// escalationRun runs one resolve-issue run whose coordinator declares the
// given escalation brief, and returns the exit code, the handoff line, and
// the comments the run posted.
func escalationRun(t *testing.T, brief map[string]any, policy string) (int, map[string]any, []string) {
	t.Helper()
	root := t.TempDir()
	remote := remoteWithExistingBranch(t, root)
	fakeOpenCode := filepath.Join(root, "opencode")
	writeExecutable(t, fakeOpenCode, fmt.Sprintf("#!/bin/sh\ncase \"$1\" in mcp) exit 0;; esac\nmkdir -p \"$COURIER_SCRATCH_DIR\"\nprintf '%s' > \"$COURIER_SCRATCH_DIR/outcome.json\"\nexit 0\n", escalationDeclaration(t, brief)))

	var mu sync.Mutex
	var comments []string
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/comments") {
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			comments = append(comments, string(body))
			mu.Unlock()
			_, _ = w.Write([]byte(`{"id":1}`))
			return
		}
		_, _ = io.WriteString(w, `[]`)
	}))
	defer api.Close()
	setResolveIssueEnv(t, root, remote, api.URL, fakeOpenCode)
	t.Setenv("COURIER_REF", "7")
	t.Setenv("COURIER_RUN_NAME", "coderrun-it-7")
	t.Setenv("GITHUB_TOKEN", "test-token")
	if policy != "" {
		t.Setenv(executor.EnvEscalationPolicy, policy)
	}

	var output bytes.Buffer
	var errorsOut bytes.Buffer
	code := run(context.Background(), &output, &errorsOut)
	mu.Lock()
	defer mu.Unlock()
	return code, terminationLineJSON(t, output.String()), comments
}

// TestRunDeclaredEscalatedReachesNeedsHumanWithEscalationRecord pins the
// escalate ending: the run parks for a human like any other decision, and
// the handoff carries the lane's declared target and the coordinator's
// bounded brief.
func TestRunDeclaredEscalatedReachesNeedsHumanWithEscalationRecord(t *testing.T) {
	brief := map[string]any{
		"decisionNeeded":         escalationDecision,
		"alternativesConsidered": []string{"stripe", "adyen"},
		"evidence":               "the repository names both providers",
		"workCompleted":          "the retry helper is implemented",
	}
	code, handoff, comments := escalationRun(t, brief, `{"target":"design-queue"}`)
	if code != exitNeedsHuman {
		t.Fatalf("run exit code = %d, want %d", code, exitNeedsHuman)
	}
	if handoff["phase"] != "NeedsHuman" || handoff["result"] != "needs-human" {
		t.Fatalf("handoff = %#v, want the human-decision ending", handoff)
	}
	if handoff["outcome"] != outcomeEscalated {
		t.Fatalf("handoff outcome = %v, want %q", handoff["outcome"], outcomeEscalated)
	}
	if handoff["category"] != string(terminalCategoryEscalated) {
		t.Fatalf("handoff category = %v, want %q", handoff["category"], terminalCategoryEscalated)
	}
	record, ok := handoff["escalation"].(map[string]any)
	if !ok {
		t.Fatalf("handoff carries no escalation record: %#v", handoff)
	}
	if record["target"] != "design-queue" {
		t.Fatalf("escalation target = %v, want the lane's declared target", record["target"])
	}
	declared, ok := record["brief"].(map[string]any)
	if !ok {
		t.Fatalf("escalation record carries no brief: %#v", record)
	}
	if declared["decisionNeeded"] != escalationDecision {
		t.Fatalf("brief decision = %v, want %q", declared["decisionNeeded"], escalationDecision)
	}
	if declared["workCompleted"] != "the retry helper is implemented" {
		t.Fatalf("brief work completed = %v", declared["workCompleted"])
	}
	if len(comments) != 1 {
		t.Fatalf("comments = %d, want the escalation brief posted once", len(comments))
	}
	for _, want := range []string{escalationDecision, "stripe", "adyen", "the repository names both providers", "the retry helper is implemented"} {
		if !strings.Contains(comments[0], want) {
			t.Fatalf("comment %q omits %q", comments[0], want)
		}
	}
}

// TestRunDeclaredEscalatedWithoutLaneTargetParksAsNeedsDecision pins the
// lane gate: a lane that grants no escalation target routes nothing, so the
// run ends exactly as an ordinary needs-decision run does — the same phase,
// result, exit code, outcome kind, and category — and the brief's decision
// is the question it posts.
func TestRunDeclaredEscalatedWithoutLaneTargetParksAsNeedsDecision(t *testing.T) {
	brief := map[string]any{
		"decisionNeeded": escalationDecision,
		"evidence":       "the repository names both providers",
	}
	code, handoff, comments := escalationRun(t, brief, "")
	if code != exitNeedsHuman {
		t.Fatalf("run exit code = %d, want %d", code, exitNeedsHuman)
	}
	if handoff["phase"] != "NeedsHuman" || handoff["result"] != "needs-human" {
		t.Fatalf("handoff = %#v, want the human-decision ending", handoff)
	}
	if handoff["outcome"] != outcomeNeedsDecision {
		t.Fatalf("handoff outcome = %v, want %q", handoff["outcome"], outcomeNeedsDecision)
	}
	if handoff["category"] != string(terminalCategoryNeedsDecision) {
		t.Fatalf("handoff category = %v, want %q", handoff["category"], terminalCategoryNeedsDecision)
	}
	if _, ok := handoff["escalation"]; ok {
		t.Fatalf("a lane with no escalation target must route no escalation: %#v", handoff)
	}
	reason, _ := handoff["reason"].(string)
	if !strings.Contains(reason, escalationDecision) {
		t.Fatalf("handoff reason = %q, want the declared decision", reason)
	}
	// The ordinary needs-decision notice path delivers the receipt: the
	// handoff carries the notice record exactly as a needs_decision
	// ending's does (#942).
	notice, ok := handoff["notice"].(map[string]any)
	if !ok {
		t.Fatalf("handoff carries no notice delivery record: %#v", handoff)
	}
	if notice["state"] != "posted" {
		t.Fatalf("notice state = %v, want posted", notice["state"])
	}
	if len(comments) != 1 {
		t.Fatalf("comments = %d, want the decision posted once", len(comments))
	}
	if !strings.Contains(comments[0], escalationDecision) {
		t.Fatalf("comment = %q, want the declared decision", comments[0])
	}
}

// TestRunEscalatedDeclarationWithoutDecisionBecomesFailed pins that a brief
// without the decision it must settle is an invalid declaration: a failed
// run, never a human-attention signal.
func TestRunEscalatedDeclarationWithoutDecisionBecomesFailed(t *testing.T) {
	code, handoff, _ := escalationRun(t, map[string]any{"evidence": "the repository names both providers"}, `{"target":"design-queue"}`)
	if code != exitFailed {
		t.Fatalf("run exit code = %d, want %d", code, exitFailed)
	}
	if handoff["phase"] != "Failed" {
		t.Fatalf("handoff = %#v, want a failed run", handoff)
	}
	if !strings.Contains(handoff["reason"].(string), "invalid outcome declaration") {
		t.Fatalf("handoff reason = %q, want the invalid declaration", handoff["reason"])
	}
}

// TestRunEscalatedBriefRedactsRegisteredCredentials pins the security
// boundary on the legacy producer (#930): the brief is model text, so a
// registered credential quoted into any of its fields — including each
// alternative — must be redacted before it reaches the handoff record and the
// posted comment. The lane's target is operator configuration and survives.
func TestRunEscalatedBriefRedactsRegisteredCredentials(t *testing.T) {
	const synthetic = "synthetic-provider-key-0123456789"
	t.Setenv("SYNTHETIC_PROVIDER_KEY", synthetic)
	brief := map[string]any{
		"decisionNeeded":         "which credential should the run use? " + synthetic,
		"alternativesConsidered": []string{"rotate " + synthetic, "revoke " + synthetic},
		"evidence":               "the trace shows " + synthetic,
		"workCompleted":          "verified against " + synthetic,
	}
	code, handoff, comments := escalationRun(t, brief, `{"target":"design-queue"}`)
	if code != exitNeedsHuman {
		t.Fatalf("run exit code = %d, want %d", code, exitNeedsHuman)
	}
	record, ok := handoff["escalation"].(map[string]any)
	if !ok {
		t.Fatalf("handoff carries no escalation record: %#v", handoff)
	}
	if record["target"] != "design-queue" {
		t.Fatalf("escalation target = %v, want the lane's declared target", record["target"])
	}
	encoded, err := json.Marshal(handoff)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), synthetic) {
		t.Fatalf("handoff retains the credential: %s", encoded)
	}
	if !strings.Contains(string(encoded), "[REDACTED]") {
		t.Fatalf("handoff lost the redaction placeholder: %s", encoded)
	}
	if len(comments) != 1 {
		t.Fatalf("comments = %d, want the escalation brief posted once", len(comments))
	}
	if strings.Contains(comments[0], synthetic) {
		t.Fatalf("posted comment retains the credential: %q", comments[0])
	}
}

// TestRunOverBoundEscalationBriefBecomesFailed pins that an over-bound brief
// is refused whole: the declaration is invalid, never truncated into a
// plausible escalation.
func TestRunOverBoundEscalationBriefBecomesFailed(t *testing.T) {
	brief := map[string]any{
		"decisionNeeded": strings.Repeat("d", 513),
	}
	code, handoff, _ := escalationRun(t, brief, `{"target":"design-queue"}`)
	if code != exitFailed {
		t.Fatalf("run exit code = %d, want %d", code, exitFailed)
	}
	if handoff["phase"] != "Failed" {
		t.Fatalf("handoff = %#v, want a failed run", handoff)
	}
	if !strings.Contains(handoff["reason"].(string), "invalid outcome declaration") {
		t.Fatalf("handoff reason = %q, want the invalid declaration", handoff["reason"])
	}
}

// TestRunEscapeHeavyEscalationBriefReachesHandoffTruncated pins the budget
// defense on the legacy producer: a brief inside the API's own bounds whose
// JSON escaping overruns the 4 KiB handoff budget must reach the operator
// as a truncated record, never as a NeedsHuman park with no escalation and
// no brief for the source.
func TestRunEscapeHeavyEscalationBriefReachesHandoffTruncated(t *testing.T) {
	esc := "<"
	brief := map[string]any{
		"decisionNeeded": strings.Repeat(esc, 512),
		"evidence":       strings.Repeat(esc, 512),
	}
	code, handoff, _ := escalationRun(t, brief, `{"target":"design-queue"}`)
	if code != exitNeedsHuman {
		t.Fatalf("run exit code = %d, want %d", code, exitNeedsHuman)
	}
	record, ok := handoff["escalation"].(map[string]any)
	if !ok {
		t.Fatalf("handoff carries no escalation record: %#v", handoff)
	}
	if record["target"] != "design-queue" {
		t.Fatalf("escalation target = %v, want the lane's declared target", record["target"])
	}
	declared, ok := record["brief"].(map[string]any)
	if !ok {
		t.Fatalf("escalation record carries no brief: %#v", record)
	}
	if decision, _ := declared["decisionNeeded"].(string); strings.TrimSpace(decision) == "" {
		t.Fatalf("escalation brief lost its decision: %#v", declared)
	}
}

// TestRunMalformedEscalationPolicyFailsClosed pins the configuration gate: a
// malformed declared policy fails the run closed instead of silently granting
// no escalation and parking an escalated declaration as a human decision.
func TestRunMalformedEscalationPolicyFailsClosed(t *testing.T) {
	root := t.TempDir()
	remote := remoteWithExistingBranch(t, root)
	fakeOpenCode := filepath.Join(root, "opencode")
	writeExecutable(t, fakeOpenCode, "#!/bin/sh\nexit 0\n")
	prServer := fakeLinkedPRServer(t)
	setResolveIssueEnv(t, root, remote, prServer.URL, fakeOpenCode)
	t.Setenv(executor.EnvEscalationPolicy, "{not a policy")

	var output bytes.Buffer
	var errorsOut bytes.Buffer
	if code := run(context.Background(), &output, &errorsOut); code != exitFailed {
		t.Fatalf("run exit code = %d, want %d; stderr=%q", code, exitFailed, errorsOut.String())
	}
	handoff := terminationLineJSON(t, output.String())
	if handoff["phase"] != "Failed" {
		t.Fatalf("handoff = %#v, want a failed run", handoff)
	}
	if !strings.Contains(handoff["reason"].(string), executor.EnvEscalationPolicy) {
		t.Fatalf("handoff reason = %q, want the malformed policy named", handoff["reason"])
	}
}
