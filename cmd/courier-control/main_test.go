package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/harness"
	courierlog "github.com/misospace/courier/internal/log"
	"github.com/misospace/courier/internal/protocol"
	"github.com/misospace/courier/internal/skills"
	"github.com/misospace/courier/internal/topology"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// recordingTransport is the fake trusted status path the terminal-result
// persistence tests use: it records patches and serves a scripted error
// queue, one error per PostStatus until the queue is empty.
type recordingTransport struct {
	patches []harness.StatusPatch
	errs    []error
}

func (r *recordingTransport) PostStatus(_ context.Context, patch harness.StatusPatch) error {
	r.patches = append(r.patches, patch)
	if len(r.errs) > 0 {
		err := r.errs[0]
		r.errs = r.errs[1:]
		return err
	}
	return nil
}

func TestControlFailsClosedWithoutIdentity(t *testing.T) {
	if err := runArgs(nil); err == nil || !strings.Contains(err.Error(), "identity environment") {
		t.Fatalf("run() error = %v, want missing identity", err)
	}
}

func TestControlFailsClosedWithoutSigningKey(t *testing.T) {
	t.Setenv(topology.EnvRunUID, "run")
	t.Setenv(topology.EnvControlPodUID, "control")
	t.Setenv(topology.EnvWorkerPodUID, "worker")
	t.Setenv(topology.EnvWorkerURL, "http://worker:8080")
	t.Setenv(topology.EnvBrokerURL, "https://broker:8443")
	t.Setenv(topology.EnvSigningKeyFile, "definitely-missing.key")
	if err := runArgs(nil); err == nil {
		t.Fatal("a missing signing key must fail startup")
	}
}

// The native handoff payload must satisfy the operator's
// validTerminationPhaseResult vocabulary exactly, or the trusted reason and
// outcome are discarded. These are the exact combos courier-control emits.
func TestTerminationForMatchesOperatorSchema(t *testing.T) {
	tests := []struct {
		name   string
		result executor.HarnessResult
		want   termination
	}{
		{"changes", executor.HarnessResult{Outcome: executor.OutcomeChanges, Reason: "published through the broker"},
			termination{Phase: "Verifying", Result: "success", ExitCode: 0, Outcome: "changes"}},
		{"no change needed", executor.HarnessResult{Outcome: executor.OutcomeNoChangeNeeded, Reason: "evidence"},
			termination{Phase: "NoChangeNeeded", Result: "success", ExitCode: 3, Outcome: "no_change_needed"}},
		{"needs decision", executor.HarnessResult{Outcome: executor.OutcomeNeedsDecision, Reason: "a question"},
			termination{Phase: "NeedsHuman", Result: "needs-human", ExitCode: 2, Outcome: "needs_decision"}},
		{"blocked external", executor.HarnessResult{Outcome: executor.OutcomeBlockedExternal, Reason: "missing x"},
			termination{Phase: "NeedsHuman", Result: "needs-human", ExitCode: 2, Outcome: "blocked_external"}},
		{"undeclared ending", executor.HarnessResult{Reason: "undeclared ending"},
			termination{Phase: "Failed", Result: "failure", ExitCode: 1, Outcome: ""}},
		{"publication failure after changes", executor.HarnessResult{Outcome: executor.OutcomeChanges, Err: errors.New("push failed")},
			termination{Phase: "Failed", Result: "failure", ExitCode: 1, Outcome: "changes"}},
	}
	for _, tt := range tests {
		got := terminationFor(tt.result, "")
		if got.Phase != tt.want.Phase || got.Result != tt.want.Result || got.ExitCode != tt.want.ExitCode || got.Outcome != tt.want.Outcome {
			t.Fatalf("%s: termination = %+v, want %+v", tt.name, got, tt.want)
		}
	}
}

// TestTerminationForRendersProviderResetHint pins the handoff rendering of
// the capacity-exhaustion reset hint: only a capacity-exhausted result with
// a hint emits provider_reset_after_seconds, sub-second remainders round up
// so they never collapse to no-hint, and a hint past the 24h horizon clamps.
func TestTerminationForRendersProviderResetHint(t *testing.T) {
	capacity := func(d time.Duration) executor.HarnessResult {
		return executor.HarnessResult{
			Outcome:            executor.OutcomeCapacityExhausted,
			Kind:               courierv1alpha1.NativeResultCapacityExhausted,
			Reason:             "provider allowance exhausted",
			CapacityResetAfter: d,
		}
	}
	tests := []struct {
		name   string
		result executor.HarnessResult
		want   string
	}{
		{"capacity hint renders whole seconds", capacity(9 * time.Hour), `"provider_reset_after_seconds":32400`},
		{"sub-second rounds up", capacity(time.Millisecond), `"provider_reset_after_seconds":1`},
		{"beyond the horizon clamps", capacity(48 * time.Hour), `"provider_reset_after_seconds":86400`},
		{"capacity without hint omits", capacity(0), ""},
		{
			"blocked external stays hint-free",
			executor.HarnessResult{Outcome: executor.OutcomeBlockedExternal, Reason: "rate limited", CapacityResetAfter: time.Hour},
			"",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			line, err := json.Marshal(terminationFor(tt.result, ""))
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Contains(string(line), "provider_reset_after_seconds"); got != (tt.want != "") {
				t.Fatalf("line = %s, want field present = %v", line, tt.want != "")
			}
			if tt.want != "" && !strings.Contains(string(line), tt.want) {
				t.Fatalf("line = %s, want %s", line, tt.want)
			}
		})
	}
}

func TestBoundReason(t *testing.T) {
	if got := boundReason("short"); got != "short" {
		t.Fatalf("boundReason(short) = %q", got)
	}
	long := strings.Repeat("x", maxTerminationReasonBytes+100)
	got := boundReason(long)
	if len(got) > maxTerminationReasonBytes {
		t.Fatalf("boundReason did not bound the reason: %d bytes", len(got))
	}
	if !utf8.ValidString(got) {
		t.Fatalf("boundReason produced invalid UTF-8: %q", got)
	}
	if !strings.HasSuffix(got, executor.TerminationTruncationSuffix) {
		t.Fatalf("boundReason = %q, want the shared truncation suffix", got)
	}
}

// TestHandoffStaysWithinTerminationBudget pins #210's done-condition:
// an 8 KiB escape-heavy reason (the worst case the capability-table
// detail strings can produce) must yield an emitted handoff line at or
// under the 4 KiB Kubernetes pod termination-message budget, and the
// surviving line must parse back as JSON with phase / result / exit_code
// intact and a non-empty reason. Without the line fit the same payload
// marshals to well past 4 KiB and the controller's parseCoordinatorTermination
// rejects the entire handoff.
func TestHandoffStaysWithinTerminationBudget(t *testing.T) {
	// Eight-byte unit covering all six escaping characters: the two
	// quotes, two backslashes and newline double in length, while <, >
	// and & expand to six-byte \uXXXX escapes. 1024 units make exactly
	// 8192 raw bytes (8 KiB); the marshaled payload overshoots the 4
	// KiB budget by far, so the line fit has to fire.
	unit := `"` + `"` + `\` + `\` + "\n" + "<>&"
	if len(unit) != 8 {
		t.Fatalf("test unit is %d bytes, want 8", len(unit))
	}
	reason := strings.Repeat(unit, executor.MaxTerminationLineBytes/len(unit))
	if len(reason) != executor.MaxTerminationLineBytes {
		t.Fatalf("reason is %d bytes, want %d", len(reason), executor.MaxTerminationLineBytes)
	}

	payload := termination{
		Phase:    "NeedsHuman",
		Result:   "needs-human",
		ExitCode: 2,
		Outcome:  "needs_decision",
		Reason:   reason,
	}
	line := executor.FitTerminationLine(&payload)
	if len(line) > executor.MaxTerminationLineBytes {
		t.Fatalf("termination line is %d bytes, want <= %d", len(line), executor.MaxTerminationLineBytes)
	}
	if !bytes.HasPrefix([]byte(line), []byte(executor.TerminationLinePrefix)) {
		t.Fatalf("termination line is missing the wire prefix %q: %q", executor.TerminationLinePrefix, line)
	}
	body := strings.TrimSuffix(strings.TrimPrefix(line, executor.TerminationLinePrefix), "\n")
	var parsed struct {
		Phase    string `json:"phase"`
		Result   string `json:"result"`
		ExitCode int32  `json:"exit_code"`
		Reason   string `json:"reason"`
		Outcome  string `json:"outcome,omitempty"`
	}
	if err := json.Unmarshal([]byte(body), &parsed); err != nil {
		t.Fatalf("termination line is not valid JSON: %v: %q", err, body)
	}
	if parsed.Phase != "NeedsHuman" {
		t.Fatalf("phase = %q, want %q", parsed.Phase, "NeedsHuman")
	}
	if parsed.Result != "needs-human" {
		t.Fatalf("result = %q, want %q", parsed.Result, "needs-human")
	}
	if parsed.ExitCode != 2 {
		t.Fatalf("exit_code = %d, want 2", parsed.ExitCode)
	}
	if parsed.Outcome != "needs_decision" {
		t.Fatalf("outcome = %q, want %q", parsed.Outcome, "needs_decision")
	}
	if parsed.Reason == "" {
		t.Fatal("reason was emptied by the line fit")
	}
	if !utf8.ValidString(parsed.Reason) {
		t.Fatalf("trimmed reason is not valid UTF-8: %q", parsed.Reason)
	}
	if !strings.HasSuffix(parsed.Reason, executor.TerminationTruncationSuffix) {
		t.Fatalf("trimmed reason %q does not end with the shared truncation suffix", parsed.Reason)
	}
}

// TestHandoffFitsEscapeHeavyBareReason covers the case where
// declareNeedsHuman hands boundReason a raw reason that survives the
// raw-byte cap but still escapes past 4 KiB — the exact failure mode
// filed as #210. boundReason alone caps raw bytes; the line fit the
// handoff applies afterwards must close the gap that escape inflation
// opens.
func TestHandoffFitsEscapeHeavyBareReason(t *testing.T) {
	// 4096 raw bytes of `&` expand to 24,576 escaped bytes — well past
	// 4 KiB even after boundReason's 1200-byte cap. The line fit has
	// to cut the reason regardless.
	reason := strings.Repeat("&", 4096)
	if len(reason) != 4096 {
		t.Fatalf("reason is %d bytes, want 4096", len(reason))
	}

	payload := termination{
		Phase:    "Failed",
		Result:   "failure",
		ExitCode: 1,
		Reason:   reason,
	}
	line := executor.FitTerminationLine(&payload)
	if len(line) > executor.MaxTerminationLineBytes {
		t.Fatalf("termination line is %d bytes, want <= %d", len(line), executor.MaxTerminationLineBytes)
	}
	body := strings.TrimSuffix(strings.TrimPrefix(line, executor.TerminationLinePrefix), "\n")
	var parsed struct {
		Phase    string `json:"phase"`
		Result   string `json:"result"`
		ExitCode int32  `json:"exit_code"`
		Reason   string `json:"reason"`
	}
	if err := json.Unmarshal([]byte(body), &parsed); err != nil {
		t.Fatalf("termination line is not valid JSON: %v: %q", err, body)
	}
	if parsed.Phase != "Failed" {
		t.Fatalf("phase = %q, want %q", parsed.Phase, "Failed")
	}
	if parsed.Result != "failure" {
		t.Fatalf("result = %q, want %q", parsed.Result, "failure")
	}
	if parsed.ExitCode != 1 {
		t.Fatalf("exit_code = %d, want 1", parsed.ExitCode)
	}
	if parsed.Reason == "" {
		t.Fatal("reason was emptied by the line fit")
	}
}

// TestHandoffKeepsUTF8ReasonOnShrink pins the rune-boundary guarantee
// when the line fit cuts a multi-byte reason. A long CJK reason (no
// JSON escaping, so the marshaler leaves the bytes alone) overruns the
// 4 KiB budget in raw form; the cut must land on a rune boundary,
// leaving a valid-UTF-8, non-empty reason ending with the shared
// truncation marker.
func TestHandoffKeepsUTF8ReasonOnShrink(t *testing.T) {
	reason := strings.Repeat("你", 1500)
	if len(reason) != 4500 {
		t.Fatalf("reason is %d bytes, want 4500", len(reason))
	}

	payload := termination{
		Phase:    "NeedsHuman",
		Result:   "needs-human",
		ExitCode: 2,
		Reason:   reason,
	}
	line := executor.FitTerminationLine(&payload)
	if len(line) > executor.MaxTerminationLineBytes {
		t.Fatalf("termination line is %d bytes, want <= %d", len(line), executor.MaxTerminationLineBytes)
	}
	body := strings.TrimSuffix(strings.TrimPrefix(line, executor.TerminationLinePrefix), "\n")
	var parsed struct {
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal([]byte(body), &parsed); err != nil {
		t.Fatalf("termination line is not valid JSON: %v: %q", err, body)
	}
	if parsed.Reason == "" {
		t.Fatal("reason was emptied by the line fit")
	}
	if !utf8.ValidString(parsed.Reason) {
		t.Fatalf("trimmed reason is not valid UTF-8: %q", parsed.Reason)
	}
	if !strings.HasSuffix(parsed.Reason, executor.TerminationTruncationSuffix) {
		t.Fatalf("trimmed reason %q does not end with the shared truncation suffix", parsed.Reason)
	}
}

// The truncation boundary must not split a multi-byte rune: the trusted
// termination reason stays valid UTF-8 within the byte bound.
func TestBoundReasonSplitsOnRuneBoundary(t *testing.T) {
	long := strings.Repeat("a", maxTerminationReasonBytes-len(executor.TerminationTruncationSuffix)-1) +
		"é" + strings.Repeat("b", 20)
	got := boundReason(long)
	if len(got) > maxTerminationReasonBytes {
		t.Fatalf("truncated reason is %d bytes, want <= %d", len(got), maxTerminationReasonBytes)
	}
	if !utf8.ValidString(got) {
		t.Fatalf("truncated reason is not valid UTF-8: %q", got)
	}
	if !strings.HasSuffix(got, executor.TerminationTruncationSuffix) {
		t.Fatalf("truncated reason lost its suffix: %q", got)
	}
}

// A gate failure that is not a *GateError must not panic the probe loop and
// must still fail closed: no re-probe rounds, declare NeedsHuman.
func TestClassifyGateFailureNonGateErrorFailsClosed(t *testing.T) {
	reason, retryable := classifyGateFailure(errors.New("gate exploded"))
	if retryable {
		t.Fatal("a non-GateError gate failure must not be retryable")
	}
	if reason == "" || !strings.Contains(reason, "gate exploded") {
		t.Fatalf("reason = %q, want a safe reason naming the failure", reason)
	}
}

func TestClassifyGateFailureGateError(t *testing.T) {
	transient := &harness.GateError{Failed: []harness.Capability{
		{Name: "broker", State: harness.StateUnavailable, Detail: "is unreachable", Required: true, Retryable: true},
	}}
	reason, retryable := classifyGateFailure(transient)
	if !retryable {
		t.Fatal("an all-transient GateError must stay retryable")
	}
	if !strings.Contains(reason, "broker") {
		t.Fatalf("reason = %q, want the capability table", reason)
	}

	permanent := &harness.GateError{Failed: []harness.Capability{
		{Name: "broker", State: harness.StateUnavailable, Detail: "is unreachable", Required: true, Retryable: true},
		{Name: "forge-operations", State: harness.StateUnavailable, Detail: "operation missing", Required: true},
	}}
	if _, retryable := classifyGateFailure(permanent); retryable {
		t.Fatal("a GateError with a permanent failure must not be retryable")
	}

	wrapped := fmt.Errorf("gate: %w", transient)
	if _, retryable := classifyGateFailure(wrapped); !retryable {
		t.Fatal("a wrapped GateError must still be classified as retryable")
	}
}

// A confirmed provider allowance exhaustion is a recoverable availability
// condition: the gate must declare blocked-external, not NeedsHuman (#320).
func TestExhaustedGateIsRecoverable(t *testing.T) {
	exhausted := &harness.GateError{Failed: []harness.Capability{
		{Name: "model-binding:coordinator", State: harness.StateUnavailable, Detail: "allowance", Required: true, Availability: harness.ProviderAllowanceExhausted},
	}}
	if !exhaustedGate(exhausted) {
		t.Fatal("an exhausted model-binding gate must be recoverable")
	}
	if !exhaustedGate(fmt.Errorf("gate: %w", exhausted)) {
		t.Fatal("a wrapped exhausted gate must be recoverable")
	}
	other := &harness.GateError{Failed: []harness.Capability{
		{Name: "forge-operations", State: harness.StateUnavailable, Detail: "missing", Required: true},
	}}
	if exhaustedGate(other) {
		t.Fatal("a non-exhausted gate must not be treated as recoverable exhaustion")
	}
	// An exhaustion must not mask a permanent non-exhaustion failure: that
	// gate is a configuration problem for a human, not a recoverable wait.
	mixed := &harness.GateError{Failed: []harness.Capability{
		{Name: "model-binding:coordinator", State: harness.StateUnavailable, Detail: "allowance", Required: true, Availability: harness.ProviderAllowanceExhausted},
		{Name: "model-binding:coder", State: harness.StateUnavailable, Detail: "auth rejected", Required: true, Availability: harness.ProviderAuthenticationFailed},
	}}
	if exhaustedGate(mixed) {
		t.Fatal("an exhaustion alongside a permanent auth failure must not be recoverable")
	}
	// A transient failure alongside exhaustion stays recoverable.
	transientMixed := &harness.GateError{Failed: []harness.Capability{
		{Name: "model-binding:coordinator", State: harness.StateUnavailable, Detail: "allowance", Required: true, Availability: harness.ProviderAllowanceExhausted},
		{Name: "git-remote", State: harness.StateUnavailable, Detail: "starting", Required: true, Retryable: true},
	}}
	if !exhaustedGate(transientMixed) {
		t.Fatal("exhaustion with only transient co-failures must stay recoverable")
	}
	if exhaustedGate(errors.New("not a gate error")) {
		t.Fatal("a non-GateError must not be treated as exhaustion")
	}
}

// The probe must mint a fresh operation ID per attempt: the worker keeps
// replay state in process memory, so a fixed probe opID would conflict (409)
// on every re-probe round and transient recovery would be impossible.
func TestProbeWorkerSurvivesRepeatedProbes(t *testing.T) {
	pub, priv, err := protocol.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	uid := fmt.Sprintf("worker-%d", time.Now().UnixNano())
	realWorker, err := protocol.NewWorker(protocol.WorkerConfig{
		RunUID: "run", ControlPodUID: "control", WorkerPodUID: uid, PublicKey: pub,
		WorkspaceDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(realWorker.Handler())
	defer server.Close()
	identity := &controlIdentity{
		runUID:            "run",
		controlUID:        "control",
		workerUID:         uid,
		workerURL:         server.URL,
		brokerURL:         "https://broker:8443",
		signingKey:        priv,
		brokerTokenSource: harness.NewStaticBrokerTokenSource([]byte("token")),
		brokerCA:          []byte("ca"),
	}
	for attempt := 0; attempt < 3; attempt++ {
		capability := identity.probeWorker(context.Background())
		if capability.State != harness.StateHealthy {
			t.Fatalf("probe attempt %d = %+v, want healthy (a fixed opID conflicts on the second probe)", attempt, capability)
		}
	}
}

// TestCompactionSinkEmitsSessionCompacted pins #297's telemetry contract: the
// harness's applied-compaction event reaches the run's structured log as one
// session.compacted line carrying the role, the bound model, and the
// before/after/net/digested counts.
//
// It also pins two things the contract is specific about. The counts are
// verbose-only in the emitter, so the event marks itself Verbose or they
// never reach the store at info level. And the event sets no Status:
// compaction is observability, and a line carrying a status would let it be
// read as a liveness or completion claim about the run.
func TestCompactionSinkEmitsSessionCompacted(t *testing.T) {
	var stdout, stderr bytes.Buffer
	sink := compactionSink{
		emitter: courierlog.NewEmitter(&stdout, courierlog.LevelInfo),
		stderr:  &stderr,
		invocation: executor.Invocation{
			RunName: "run-1",
			Repo:    "owner/name",
			Ref:     7,
			Mode:    courierv1alpha1.ModeResolveIssue,
		},
	}
	sink.SessionCompacted(harness.CompactEvent{
		Role:           "coder",
		Model:          "test/coder",
		Before:         1200,
		After:          480,
		NetSaved:       720,
		DigestedTokens: 900,
	})
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want a clean emission", stderr.String())
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("emitted %d lines, want exactly one: %q", len(lines), stdout.String())
	}
	var event map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &event); err != nil {
		t.Fatalf("emitted line is not JSON: %v: %q", err, lines[0])
	}
	if event["event"] != courierlog.EventSessionCompacted {
		t.Fatalf("event = %v, want %q", event["event"], courierlog.EventSessionCompacted)
	}
	if event["run_id"] != "run-1" || event["repo"] != "owner/name" {
		t.Fatalf("run identity = %v/%v, want the invocation's", event["run_id"], event["repo"])
	}
	if event["role"] != "coder" || event["model"] != "test/coder" {
		t.Fatalf("role/model = %v/%v, want coder/test-coder", event["role"], event["model"])
	}
	if _, ok := event["status"]; ok {
		t.Fatalf("session.compacted carries status %v; compaction is observability, never status", event["status"])
	}
	detail, ok := event["detail"].(map[string]any)
	if !ok {
		t.Fatalf("detail = %v, want the verbose counts at info level", event["detail"])
	}
	for key, want := range map[string]float64{"before": 1200, "after": 480, "reclaimed": 720, "digested": 900} {
		if detail[key] != want {
			t.Fatalf("detail[%q] = %v, want %v", key, detail[key], want)
		}
	}
}

// TestBudgetSinkEmitsSessionBudgetExhausted pins #901's telemetry contract:
// the harness's single budget-trip event reaches the run's structured log as
// one session.budget_exhausted line carrying the exhausted axis, the observed
// count, the declared limit, and the tripping role — the counts the issue
// requires operators to read without inferring them from the terminal result.
// Like session.compacted, the event marks itself Verbose and sets no Status:
// the trip is observability, and the budget_exhausted terminal kind remains
// the classification surface.
func TestBudgetSinkEmitsSessionBudgetExhausted(t *testing.T) {
	var stdout, stderr bytes.Buffer
	sink := budgetSink{
		emitter: courierlog.NewEmitter(&stdout, courierlog.LevelInfo),
		stderr:  &stderr,
		invocation: executor.Invocation{
			RunName: "run-1",
			Repo:    "owner/name",
			Ref:     7,
			Mode:    courierv1alpha1.ModeResolveIssue,
		},
	}
	sink.BudgetExhausted(harness.BudgetExhaustedEvent{
		Axis:  "tool_calls",
		Count: 41,
		Limit: 40,
		Role:  "coordinator",
	})
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want a clean emission", stderr.String())
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("emitted %d lines, want exactly one: %q", len(lines), stdout.String())
	}
	var event map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &event); err != nil {
		t.Fatalf("emitted line is not JSON: %v: %q", err, lines[0])
	}
	if event["event"] != courierlog.EventSessionBudgetExhausted {
		t.Fatalf("event = %v, want %q", event["event"], courierlog.EventSessionBudgetExhausted)
	}
	if event["run_id"] != "run-1" || event["repo"] != "owner/name" {
		t.Fatalf("run identity = %v/%v, want the invocation's", event["run_id"], event["repo"])
	}
	if event["role"] != "coordinator" {
		t.Fatalf("role = %v, want coordinator", event["role"])
	}
	if _, ok := event["status"]; ok {
		t.Fatalf("session.budget_exhausted carries status %v; the trip is observability, never status", event["status"])
	}
	detail, ok := event["detail"].(map[string]any)
	if !ok {
		t.Fatalf("detail = %v, want the verbose counts at info level", event["detail"])
	}
	if detail["budget"] != "tool_calls" || detail["count"] != float64(41) || detail["limit"] != float64(40) {
		t.Fatalf("detail = %v, want budget tool_calls with count 41 and limit 40", detail)
	}
}

// TestBudgetSinkEmitsSessionBudgetWarning pins the near-limit half of #901's
// telemetry contract: the warning event reaches the run's structured log as
// one session.budget_warning line carrying the warning axis, the observed
// count, the declared limit, and the crossing role — the line that shows an
// operator a run approaching its ceiling before it binds. Verbose, no
// Status, exactly like the trip line.
func TestBudgetSinkEmitsSessionBudgetWarning(t *testing.T) {
	var stdout, stderr bytes.Buffer
	sink := budgetSink{
		emitter: courierlog.NewEmitter(&stdout, courierlog.LevelInfo),
		stderr:  &stderr,
		invocation: executor.Invocation{
			RunName: "run-1",
			Repo:    "owner/name",
			Ref:     7,
			Mode:    courierv1alpha1.ModeResolveIssue,
		},
	}
	sink.BudgetNearLimit(harness.BudgetWarningEvent{
		Axis:  "wall_clock",
		Count: 240,
		Limit: 300,
		Role:  "coordinator",
	})
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want a clean emission", stderr.String())
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("emitted %d lines, want exactly one: %q", len(lines), stdout.String())
	}
	var event map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &event); err != nil {
		t.Fatalf("emitted line is not JSON: %v: %q", err, lines[0])
	}
	if event["event"] != courierlog.EventSessionBudgetWarning {
		t.Fatalf("event = %v, want %q", event["event"], courierlog.EventSessionBudgetWarning)
	}
	if event["role"] != "coordinator" {
		t.Fatalf("role = %v, want coordinator", event["role"])
	}
	if _, ok := event["status"]; ok {
		t.Fatalf("session.budget_warning carries status %v; the warning is observability, never status", event["status"])
	}
	detail, ok := event["detail"].(map[string]any)
	if !ok {
		t.Fatalf("detail = %v, want the verbose counts at info level", event["detail"])
	}
	if detail["budget"] != "wall_clock" || detail["count"] != float64(240) || detail["limit"] != float64(300) {
		t.Fatalf("detail = %v, want budget wall_clock with count 240 and limit 300", detail)
	}
}

// TestEmitRunBudgetPinsConsumptionLine pins the per-run budget-consumption
// half of #901's telemetry contract: one run.budget line carrying the tool
// calls reserved against the declared ceiling, the elapsed seconds against
// the declared wall clock, and the trip state. Absent bounds are omitted,
// never zero-valued claims; no Status; Verbose like model.telemetry.
func TestEmitRunBudgetPinsConsumptionLine(t *testing.T) {
	var stdout, stderr bytes.Buffer
	emitter := courierlog.NewEmitter(&stdout, courierlog.LevelInfo)
	emitRunBudget(emitter, executor.Invocation{
		RunName: "run-1",
		Repo:    "owner/name",
		Ref:     7,
		Mode:    courierv1alpha1.ModeResolveIssue,
	}, harness.BudgetConsumption{
		ToolCalls:        33,
		MaxToolCalls:     40,
		ElapsedSeconds:   100,
		WallClockSeconds: 300,
		Tripped:          true,
		TripAxis:         "tool_calls",
	})
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want a clean emission", stderr.String())
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("emitted %d lines, want exactly one: %q", len(lines), stdout.String())
	}
	var event map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &event); err != nil {
		t.Fatalf("emitted line is not JSON: %v: %q", err, lines[0])
	}
	if event["event"] != courierlog.EventRunBudget {
		t.Fatalf("event = %v, want %q", event["event"], courierlog.EventRunBudget)
	}
	if event["run_id"] != "run-1" || event["repo"] != "owner/name" {
		t.Fatalf("run identity = %v/%v, want the invocation's", event["run_id"], event["repo"])
	}
	if _, ok := event["status"]; ok {
		t.Fatalf("run.budget carries status %v; the consumption is observability, never status", event["status"])
	}
	detail, ok := event["detail"].(map[string]any)
	if !ok {
		t.Fatalf("detail = %v, want the verbose counts at info level", event["detail"])
	}
	want := map[string]any{
		"tool_calls":         float64(33),
		"max_tool_calls":     float64(40),
		"elapsed_seconds":    float64(100),
		"wall_clock_seconds": float64(300),
		"tripped":            true,
		"trip_axis":          "tool_calls",
	}
	for key, value := range want {
		if detail[key] != value {
			t.Fatalf("detail[%q] = %v, want %v", key, detail[key], value)
		}
	}
	// A single-axis declaration omits the other axis entirely.
	stdout.Reset()
	emitRunBudget(emitter, executor.Invocation{RunName: "run-2"}, harness.BudgetConsumption{ToolCalls: 5, MaxToolCalls: 10})
	if err := json.Unmarshal([]byte(strings.TrimSpace(stdout.String())), &event); err != nil {
		t.Fatal(err)
	}
	detail = event["detail"].(map[string]any)
	if _, ok := detail["wall_clock_seconds"]; ok {
		t.Fatalf("detail = %v, want no wall-clock field when the wall clock is undeclared", detail)
	}
	if _, ok := detail["trip_axis"]; ok {
		t.Fatalf("detail = %v, want no trip axis on an untripped run", detail)
	}
	if detail["tripped"] != false {
		t.Fatalf("detail = %v, want tripped false", detail)
	}
}

// TestModelRequestSinkEmitsModelCall pins #738's per-request telemetry
// contract: one model.call line per model request the native harness sent,
// carrying the run identity, the role and bound model, the request class and
// attempt, and — when the provider reported usage — the token counts. The
// event marks itself Verbose so the counts reach the store at info level.
func TestModelRequestSinkEmitsModelCall(t *testing.T) {
	var stdout, stderr bytes.Buffer
	sink := modelRequestSink{
		emitter: courierlog.NewEmitter(&stdout, courierlog.LevelInfo),
		stderr:  &stderr,
		runUID:  "uid-1",
		invocation: executor.Invocation{
			RunName: "run-1",
			Repo:    "owner/name",
			Ref:     7,
			Mode:    courierv1alpha1.ModeResolveIssue,
			Lane:    "local",
		},
	}
	sink.ModelRequestObserved(harness.RequestObservation{
		Class:                 harness.RequestWork,
		Role:                  "coordinator",
		Model:                 "test/coordinator",
		Attempt:               0,
		OK:                    true,
		Usage:                 &harness.Usage{InputTokens: 120, OutputTokens: 30, CacheReadTokens: 80, CacheWriteTokens: 5, SpendUSD: spendPointer(0.0042)},
		EstimatedPromptTokens: 150,
	})
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want a clean emission", stderr.String())
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("emitted %d lines, want exactly one: %q", len(lines), stdout.String())
	}
	var event map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &event); err != nil {
		t.Fatalf("emitted line is not JSON: %v: %q", err, lines[0])
	}
	if event["event"] != courierlog.EventModelCall {
		t.Fatalf("event = %v, want %q", event["event"], courierlog.EventModelCall)
	}
	if event["run_id"] != "run-1" || event["repo"] != "owner/name" || event["mode"] != string(courierv1alpha1.ModeResolveIssue) {
		t.Fatalf("run identity = %v/%v/%v, want the invocation's", event["run_id"], event["repo"], event["mode"])
	}
	if event["role"] != "coordinator" || event["model"] != "test/coordinator" {
		t.Fatalf("role/model = %v/%v, want the observation's", event["role"], event["model"])
	}
	if event["status"] != courierlog.StatusOK {
		t.Fatalf("status = %v, want ok (a successful attempt)", event["status"])
	}
	detail, ok := event["detail"].(map[string]any)
	if !ok {
		t.Fatalf("detail = %v, want the per-request fields at info level", event["detail"])
	}
	if detail["class"] != "work" || detail["attempt"] != float64(0) {
		t.Fatalf("class/attempt = %v/%v, want work/0", detail["class"], detail["attempt"])
	}
	if detail["usage_reported"] != true {
		t.Fatalf("usage_reported = %v, want true", detail["usage_reported"])
	}
	if detail["estimated_prompt_tokens"] != float64(150) {
		t.Fatalf("estimated_prompt_tokens = %v, want 150 (the harness's account, separate from provider usage)", detail["estimated_prompt_tokens"])
	}
	for key, want := range map[string]float64{"input_tokens": 120, "output_tokens": 30, "cache_read_tokens": 80, "cache_write_tokens": 5} {
		if detail[key] != want {
			t.Fatalf("detail[%q] = %v, want %v (the provider's report)", key, detail[key], want)
		}
	}
	// #960: lane/run UID correlation, the gateway-visible model half, and the
	// gateway-reported spend on the request's own line.
	if event["lane"] != "local" || event["run_uid"] != "uid-1" {
		t.Fatalf("correlation identity = %v/%v, want local/uid-1", event["lane"], event["run_uid"])
	}
	if detail["gateway_model_id"] != "coordinator" {
		t.Fatalf("gateway_model_id = %v, want the provider half of the binding", detail["gateway_model_id"])
	}
	if detail["spend_reported"] != true || detail["spend_usd"] != 0.0042 {
		t.Fatalf("spend = %v/%v, want reported 0.0042", detail["spend_reported"], detail["spend_usd"])
	}
}

func spendPointer(v float64) *float64 { return &v }

// TestModelRequestSinkFailedAttemptReportsAbsence pins the explicit-absence
// rule at the log boundary: a request whose provider did not report usage is
// recorded with usage_reported false and no token fields, and a failed attempt
// carries an error status that is scoped to that one request, never the run.
func TestModelRequestSinkFailedAttemptReportsAbsence(t *testing.T) {
	var stdout, stderr bytes.Buffer
	sink := modelRequestSink{
		emitter: courierlog.NewEmitter(&stdout, courierlog.LevelInfo),
		stderr:  &stderr,
		invocation: executor.Invocation{
			RunName: "run-1",
			Repo:    "owner/name",
			Ref:     7,
			Mode:    courierv1alpha1.ModeResolveIssue,
		},
	}
	sink.ModelRequestObserved(harness.RequestObservation{
		Class:                 harness.RequestWork,
		Role:                  "coder",
		Model:                 "test/coder",
		Attempt:               1,
		OK:                    false,
		Usage:                 nil,
		EstimatedPromptTokens: 200,
	})
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("emitted %d lines, want exactly one: %q", len(lines), stdout.String())
	}
	var event map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &event); err != nil {
		t.Fatalf("emitted line is not JSON: %v: %q", err, lines[0])
	}
	if event["event"] != courierlog.EventModelCall {
		t.Fatalf("event = %v, want %q", event["event"], courierlog.EventModelCall)
	}
	if event["status"] != courierlog.StatusError {
		t.Fatalf("status = %v, want error (a failed attempt)", event["status"])
	}
	detail, ok := event["detail"].(map[string]any)
	if !ok {
		t.Fatalf("detail = %v, want the per-request fields", event["detail"])
	}
	if detail["usage_reported"] != false {
		t.Fatalf("usage_reported = %v, want false (the provider reported none)", detail["usage_reported"])
	}
	// #960: no usage means spend is unknown, explicitly, not a zero.
	if detail["spend_reported"] != false {
		t.Fatalf("spend_reported = %v, want false with no usage report", detail["spend_reported"])
	}
	if _, present := detail["spend_usd"]; present {
		t.Fatal("detail carries spend_usd for a request with no spend; absence must not become a zero")
	}
	if detail["attempt"] != float64(1) {
		t.Fatalf("attempt = %v, want 1 (a retry)", detail["attempt"])
	}
	for _, key := range []string{"input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens"} {
		if _, present := detail[key]; present {
			t.Fatalf("detail carries %q for a request with no usage; absence must not become a zero", key)
		}
	}
}

// TestBootstrapReceiptSinkCarriesStderrTails pins the failed receipt's
// diagnostic evidence (#797): the workspace.bootstrap event's detail carries
// the bounded stderr tails a failed task returned, so the exact download or
// pin that refused is recoverable from the run log, while the durable reason
// stays fixed-text.
func TestBootstrapReceiptSinkCarriesStderrTails(t *testing.T) {
	var stdout bytes.Buffer
	sink := bootstrapReceiptSink{
		emitter: courierlog.NewEmitter(&stdout, courierlog.LevelInfo),
		stderr:  io.Discard,
		invocation: executor.Invocation{
			RunName: "run-1", Repo: "owner/name", Ref: 7, Mode: courierv1alpha1.ModeResolveIssue,
		},
	}
	sink.BootstrapRecorded(harness.BootstrapReceipt{
		Status:              harness.BootstrapReceiptFailed,
		Reason:              "the approved bootstrap contract failed with exit code 1",
		BootstrapExitCode:   1,
		CaptureExitCode:     -1,
		BootstrapStderrTail: "mise: go@1.27.3 download failed",
		CaptureStderrTail:   "",
	})
	var event map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(stdout.String())), &event); err != nil {
		t.Fatalf("emitted line is not JSON: %v: %q", err, stdout.String())
	}
	detail, ok := event["detail"].(map[string]any)
	if !ok {
		t.Fatalf("detail = %v, want the receipt fields at info level", event["detail"])
	}
	if detail["bootstrap_stderr"] != "mise: go@1.27.3 download failed" {
		t.Fatalf("detail[bootstrap_stderr] = %v, want the task's bounded tail", detail["bootstrap_stderr"])
	}
	if _, present := detail["capture_stderr"]; present {
		t.Fatalf("detail[capture_stderr] = %v, want absent when the capture never ran", detail["capture_stderr"])
	}
	// The durable reason stays the fixed-text prefix, not the tail.
	if detail["reason"] != "the approved bootstrap contract failed with exit code 1" {
		t.Fatalf("detail[reason] = %v, want the fixed-text reason", detail["reason"])
	}
}

// TestEmitModelTelemetry pins #738's per-run summary contract: one
// model.telemetry line carrying the request tallies by class, the per
// role/model table, the usage split, the token sums (present only when some
// provider reported usage), and the compaction account. It sets no status:
// the summary is observability, never a run-outcome claim.
func TestEmitModelTelemetry(t *testing.T) {
	var stdout bytes.Buffer
	emitter := courierlog.NewEmitter(&stdout, courierlog.LevelInfo)
	invocation := executor.Invocation{RunName: "run-1", Repo: "owner/name", Ref: 7, Mode: courierv1alpha1.ModeResolveIssue, Lane: "local"}
	emitModelTelemetry(emitter, invocation, "uid-1", harness.ModelTelemetrySummary{
		TotalRequests:            5,
		ProbeRequests:            2,
		WorkRequests:             3,
		Retries:                  1,
		ByRoleModel:              []harness.RoleModelRequests{{Role: "coder", Model: "test/coder", Requests: 3, Retries: 1, UsageReported: 1, UsageMissing: 2}},
		UsageReported:            2,
		UsageMissing:             3,
		SpendReported:            2,
		SpendUnknown:             3,
		SpendUSD:                 0.0042,
		InputTokens:              400,
		OutputTokens:             30,
		CacheReadTokens:          5,
		CacheWriteTokens:         3,
		MaxInputTokens:           300,
		MaxEstimatedPromptTokens: 400,
		Compactions:              1,
		CompactionsNetSaved:      800,
		LastCompactionBefore:     1000,
		LastCompactionAfter:      600,
	}, "")
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("emitted %d lines, want exactly one: %q", len(lines), stdout.String())
	}
	var event map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &event); err != nil {
		t.Fatalf("emitted line is not JSON: %v: %q", err, lines[0])
	}
	if event["event"] != courierlog.EventModelTelemetry {
		t.Fatalf("event = %v, want %q", event["event"], courierlog.EventModelTelemetry)
	}
	if event["run_id"] != "run-1" || event["repo"] != "owner/name" {
		t.Fatalf("run identity = %v/%v, want the invocation's", event["run_id"], event["repo"])
	}
	if _, ok := event["status"]; ok {
		t.Fatalf("model.telemetry carries status %v; the summary is observability, never a run-outcome claim", event["status"])
	}
	detail, ok := event["detail"].(map[string]any)
	if !ok {
		t.Fatalf("detail = %v, want the summary fields at info level", event["detail"])
	}
	if _, present := detail["model_surface"]; present {
		t.Fatalf("model.telemetry carries model_surface %v when no digest was computed", detail["model_surface"])
	}
	for key, want := range map[string]float64{
		"requests": 5, "probe_requests": 2, "work_requests": 3, "retries": 1,
		"usage_reported": 2, "usage_missing": 3,
		"max_estimated_prompt_tokens": 400,
		"compactions":                 1, "compactions_net_saved": 800,
		"last_compaction_before": 1000, "last_compaction_after": 600,
	} {
		if detail[key] != want {
			t.Fatalf("detail[%q] = %v, want %v", key, detail[key], want)
		}
	}
	// The provider token sums appear because some provider reported usage.
	for key, want := range map[string]float64{"input_tokens": 400, "output_tokens": 30, "cache_read_tokens": 5, "cache_write_tokens": 3, "max_input_tokens": 300} {
		if detail[key] != want {
			t.Fatalf("detail[%q] = %v, want %v (provider-reported, some provider reported)", key, detail[key], want)
		}
	}
	// The per role/model table is present and carries the cell's split.
	cells, ok := detail["by_role_model"].([]any)
	if !ok || len(cells) != 1 {
		t.Fatalf("by_role_model = %v, want one cell", detail["by_role_model"])
	}
	cell := cells[0].(map[string]any)
	if cell["role"] != "coder" || cell["model"] != "test/coder" || cell["requests"] != float64(3) || cell["retries"] != float64(1) {
		t.Fatalf("cell = %v, want the coder cell's tallies", cell)
	}
	// #960: lane and run UID ride the summary line for correlation.
	if event["lane"] != "local" || event["run_uid"] != "uid-1" {
		t.Fatalf("correlation identity = %v/%v, want local/uid-1", event["lane"], event["run_uid"])
	}
	// #960: the spend split and the sum over gateway-reported requests.
	if detail["spend_reported"] != float64(2) || detail["spend_unknown"] != float64(3) {
		t.Fatalf("spend split = %v/%v, want 2 reported / 3 unknown", detail["spend_reported"], detail["spend_unknown"])
	}
	if detail["spend_usd"] != 0.0042 {
		t.Fatalf("spend_usd = %v, want the gateway-reported sum", detail["spend_usd"])
	}
}

// TestEmitModelTelemetryWithNoReportedUsageOmitsTokenSums pins the explicit
// absence rule at the summary boundary: a run whose providers never reported
// usage carries no token-sum fields (they would read as a free run), while the
// always-known counts — including the usage-missing tally — are still present.
func TestEmitModelTelemetryWithNoReportedUsageOmitsTokenSums(t *testing.T) {
	var stdout bytes.Buffer
	emitter := courierlog.NewEmitter(&stdout, courierlog.LevelInfo)
	invocation := executor.Invocation{RunName: "run-1", Repo: "owner/name", Ref: 7, Mode: courierv1alpha1.ModeResolveIssue}
	emitModelTelemetry(emitter, invocation, "uid-2", harness.ModelTelemetrySummary{
		TotalRequests:            2,
		ProbeRequests:            1,
		WorkRequests:             1,
		UsageMissing:             2,
		SpendUnknown:             2,
		MaxEstimatedPromptTokens: 300,
	}, "sha256:0000000000000000000000000000000000000000000000000000000000000000")
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	var event map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &event); err != nil {
		t.Fatalf("emitted line is not JSON: %v: %q", err, lines[0])
	}
	detail := event["detail"].(map[string]any)
	if detail["usage_missing"] != float64(2) || detail["usage_reported"] != float64(0) {
		t.Fatalf("usage split = %v/%v, want 2 missing / 0 reported", detail["usage_missing"], detail["usage_reported"])
	}
	// #960: a gateway that never named a spend is an explicit unknown, never
	// a zero sum: the counts say so and spend_usd stays absent.
	if detail["spend_unknown"] != float64(2) || detail["spend_reported"] != float64(0) {
		t.Fatalf("spend split = %v/%v, want 2 unknown / 0 reported", detail["spend_unknown"], detail["spend_reported"])
	}
	if detail["model_surface"] != "sha256:0000000000000000000000000000000000000000000000000000000000000000" {
		t.Fatalf("model_surface = %v, want the run's digest string", detail["model_surface"])
	}
	for _, key := range []string{"input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens", "max_input_tokens", "spend_usd"} {
		if _, present := detail[key]; present {
			t.Fatalf("summary carries %q when no provider reported usage; absence must not become a zero", key)
		}
	}
}

// TestRunTelemetryFrom pins the #960 compact status projection: a run with no
// observed request claims nothing. Spend states how much of the run its sum
// covers: "reported" when the gateway priced every request, "partial" for a
// subtotal, and the explicit "unknown" when it priced none, never a zero.
// ModelCalls counts completed model turns only: probes, failed retries, and
// transport-rejected requests stay in the log split, not status. Total counts
// each token once, so an OpenAI report's cached subset is never added to the
// input count that already contains it.
func TestRunTelemetryFrom(t *testing.T) {
	if got := runTelemetryFrom(harness.ModelTelemetrySummary{}); got != nil {
		t.Fatalf("runTelemetryFrom(zero) = %+v, want nil", got)
	}
	// The OpenAI shape: the 40 cached tokens are inside the 100 input tokens,
	// so the parts overlap and the counted-once total is 122.
	reported := runTelemetryFrom(harness.ModelTelemetrySummary{
		TotalRequests: 4, CompletedWorkRequests: 2, UsageReported: 4, InputTokens: 100, OutputTokens: 20,
		CacheReadTokens: 40, CacheWriteTokens: 2, TokenTotal: 122, SpendReported: 4, SpendUSD: 0.0125,
	})
	if reported == nil || reported.ModelCalls != 2 {
		t.Fatalf("reported = %+v, want 2 completed model calls, not the 4 observed requests", reported)
	}
	if reported.Tokens == nil || reported.Tokens.Total != 122 {
		t.Fatalf("tokens = %+v, want each token counted once, not the 162 the overlapping parts sum to", reported.Tokens)
	}
	if reported.SpendState != courierv1alpha1.SpendStateReported || reported.SpendUSD != "0.0125" {
		t.Fatalf("spend = %q/%q, want reported/0.0125", reported.SpendState, reported.SpendUSD)
	}
	// The same account with two requests the gateway left unpriced is a
	// subtotal, and the state says so.
	partial := runTelemetryFrom(harness.ModelTelemetrySummary{
		TotalRequests: 4, CompletedWorkRequests: 2, UsageReported: 4, InputTokens: 100, OutputTokens: 20,
		TokenTotal: 120, SpendReported: 2, SpendUnknown: 2, SpendUSD: 0.0125,
	})
	if partial == nil || partial.SpendState != courierv1alpha1.SpendStatePartial || partial.SpendUSD != "0.0125" {
		t.Fatalf("partial = %+v, want the same subtotal under the partial state", partial)
	}
	// A stated-free request beside unpriced ones is partial: $0 is never the
	// whole account of a run the gateway priced only in part.
	free := runTelemetryFrom(harness.ModelTelemetrySummary{
		TotalRequests: 2, UsageReported: 2, InputTokens: 10, TokenTotal: 10, SpendReported: 1, SpendUnknown: 1, SpendUSD: 0,
	})
	if free == nil || free.SpendState != courierv1alpha1.SpendStatePartial || free.SpendUSD != "0" {
		t.Fatalf("free = %+v, want a partial $0 subtotal, never a complete reported run", free)
	}
	unknown := runTelemetryFrom(harness.ModelTelemetrySummary{
		TotalRequests: 2, UsageMissing: 2, SpendUnknown: 2,
	})
	if unknown == nil || unknown.SpendState != courierv1alpha1.SpendStateUnknown || unknown.SpendUSD != "" {
		t.Fatalf("unknown = %+v, want explicit unknown with no spend sum", unknown)
	}
	if unknown.Tokens != nil {
		t.Fatalf("tokens = %+v, want none when no provider reported usage", unknown.Tokens)
	}
}

// TestTerminationCarriesUsageSummary proves the summary rides the handoff
// line the operator parses: the summary key appears with the spend fields,
// and is absent when the run observed no model request.
func TestTerminationCarriesUsageSummary(t *testing.T) {
	payload := terminationFor(executor.HarnessResult{Outcome: executor.OutcomeChanges}, "")
	payload.Summary = runTelemetryFrom(harness.ModelTelemetrySummary{
		TotalRequests: 2, CompletedWorkRequests: 1, UsageReported: 1, SpendReported: 1, SpendUSD: 0.5,
	})
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	var line map[string]any
	if err := json.Unmarshal(raw, &line); err != nil {
		t.Fatal(err)
	}
	summary, ok := line["summary"].(map[string]any)
	if !ok || summary["modelCalls"] != float64(1) || summary["spendState"] != "reported" || summary["spendUsd"] != "0.5" {
		t.Fatalf("summary = %v, want the reported-spend compact form", line["summary"])
	}
	payload.Summary = nil
	if raw, err = json.Marshal(payload); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "summary") {
		t.Fatalf("handoff carries a summary key with no telemetry: %s", raw)
	}
}

// TestTerminationForCarriesTrustedResultKind proves the trusted native
// terminal result kind (#127) rides the handoff line alongside the legacy
// phase/result/exit vocabulary, so an infrastructure failure stays
// distinguishable from a workload failure on the fallback channel too.
func TestTerminationForCarriesTrustedResultKind(t *testing.T) {
	tests := []struct {
		name   string
		result executor.HarnessResult
		want   courierv1alpha1.NativeResultKind
	}{
		{"published", executor.HarnessResult{Outcome: executor.OutcomeChanges, Kind: courierv1alpha1.NativeResultPublished}, courierv1alpha1.NativeResultPublished},
		{"no change", executor.HarnessResult{Outcome: executor.OutcomeNoChangeNeeded, Kind: courierv1alpha1.NativeResultNoChange}, courierv1alpha1.NativeResultNoChange},
		{"needs human", executor.HarnessResult{Outcome: executor.OutcomeNeedsDecision, Kind: courierv1alpha1.NativeResultNeedsHuman}, courierv1alpha1.NativeResultNeedsHuman},
		{"blocked external", executor.HarnessResult{Outcome: executor.OutcomeBlockedExternal, Kind: courierv1alpha1.NativeResultBlockedExternal}, courierv1alpha1.NativeResultBlockedExternal},
		{"capacity exhausted", executor.HarnessResult{Outcome: executor.OutcomeCapacityExhausted, Kind: courierv1alpha1.NativeResultCapacityExhausted}, courierv1alpha1.NativeResultCapacityExhausted},
		{"workload failure", executor.HarnessResult{Kind: courierv1alpha1.NativeResultWorkloadFailed, Reason: "undeclared ending"}, courierv1alpha1.NativeResultWorkloadFailed},
		{"infrastructure failure", executor.HarnessResult{Kind: courierv1alpha1.NativeResultInfrastructureFailed, Err: errors.New("harness: model stream failed")}, courierv1alpha1.NativeResultInfrastructureFailed},
		{"legacy shape carries no kind", executor.HarnessResult{Outcome: executor.OutcomeChanges}, ""},
	}
	for _, tt := range tests {
		got := terminationFor(tt.result, "")
		if got.ResultKind != string(tt.want) {
			t.Fatalf("%s: result_kind = %q, want %q", tt.name, got.ResultKind, tt.want)
		}
	}
}

// TestPersistTerminalResultWritesThroughTheTrustedPath proves the pre-exit
// persistence (#127): the bounded result travels through the harness status
// reporter with this incarnation's fencing UID, a failed write is reported
// and not fatal (the termination handoff remains the fallback channel), and
// a kindless payload writes nothing.
func TestPersistTerminalResultWritesThroughTheTrustedPath(t *testing.T) {
	identity := &controlIdentity{controlKubeUID: "control-kube-uid"}
	result := courierv1alpha1.NativeResult{
		Kind:              courierv1alpha1.NativeResultInfrastructureFailed,
		Reason:            "harness: model stream failed",
		CoordinatorPodUID: "control-kube-uid",
		At:                metav1.NewTime(time.Date(2026, 10, 26, 12, 0, 0, 0, time.UTC)),
	}
	t.Run("write lands", func(t *testing.T) {
		transport := &recordingTransport{}
		persistTerminalResult(terminationFor(executor.HarnessResult{
			Kind:   courierv1alpha1.NativeResultInfrastructureFailed,
			Reason: result.Reason,
		}, ""), nil, harness.NewStatusReporter(transport, "control-kube-uid", "worker", 0), identity)
		if len(transport.patches) != 1 || transport.patches[0].TerminalResult == nil ||
			transport.patches[0].TerminalResult.Kind != courierv1alpha1.NativeResultInfrastructureFailed ||
			transport.patches[0].TerminalResult.CoordinatorPodUID != "control-kube-uid" {
			t.Fatalf("persisted patches = %#v, want one fenced infrastructure failure", transport.patches)
		}
	})
	t.Run("failed write is not fatal", func(t *testing.T) {
		transport := &recordingTransport{errs: []error{&harness.BrokerCallError{Category: "unavailable", Retryable: true}, &harness.BrokerCallError{Category: "unavailable", Retryable: true}, &harness.BrokerCallError{Category: "unavailable", Retryable: true}, &harness.BrokerCallError{Category: "unavailable", Retryable: true}}}
		persistTerminalResult(terminationFor(executor.HarnessResult{
			Kind:   courierv1alpha1.NativeResultInfrastructureFailed,
			Reason: result.Reason,
		}, ""), nil, harness.NewStatusReporter(transport, "control-kube-uid", "worker", 0), identity)
		if len(transport.patches) == 0 {
			t.Fatal("no write attempt was made")
		}
	})
	t.Run("kindless payload writes nothing", func(t *testing.T) {
		transport := &recordingTransport{}
		persistTerminalResult(termination{Phase: "Failed", Result: "failure", ExitCode: 1, Reason: "x"}, nil, harness.NewStatusReporter(transport, "control-kube-uid", "worker", 0), identity)
		if len(transport.patches) != 0 {
			t.Fatalf("patches = %d, want none for a legacy-shaped payload", len(transport.patches))
		}
	})
}

// TestPersistTerminalResultStampsTheEscalationRecord proves the escalated
// ending's bounded brief (#930) rides the same fenced pre-exit write as the
// terminal result: the control forges the fence and the instant, the handoff
// payload's own record stays unstamped, and the persisted record is the one
// the handoff was built with — a lost handoff must not lose the record.
func TestPersistTerminalResultStampsTheEscalationRecord(t *testing.T) {
	stamp := time.Date(2026, 11, 3, 9, 0, 0, 0, time.UTC)
	previous := clockNow
	clockNow = func() time.Time { return stamp }
	defer func() { clockNow = previous }()

	identity := &controlIdentity{controlKubeUID: "control-kube-uid"}
	brief := &courierv1alpha1.EscalationBrief{DecisionNeeded: "Which persistence backend should the service use?"}
	payload := terminationFor(executor.HarnessResult{
		Outcome:    executor.OutcomeEscalated,
		Kind:       courierv1alpha1.NativeResultEscalated,
		Reason:     `{"outcome":"escalated","decision_needed":"Which persistence backend should the service use?"}`,
		Escalation: brief,
	}, "design-review-lane")
	if payload.Escalation == nil || payload.Escalation.Target != "design-review-lane" {
		t.Fatalf("handoff payload lost the escalation record: %#v", payload.Escalation)
	}
	transport := &recordingTransport{}
	persistTerminalResult(payload, nil, harness.NewStatusReporter(transport, "control-kube-uid", "worker", 0), identity)
	if len(transport.patches) != 1 || transport.patches[0].TerminalResult == nil ||
		transport.patches[0].TerminalResult.Kind != courierv1alpha1.NativeResultEscalated {
		t.Fatalf("persisted patches = %#v, want one fenced escalated result", transport.patches)
	}
	record := transport.patches[0].Escalation
	if record == nil {
		t.Fatal("escalation record was not written beside the terminal result")
	}
	if record.CoordinatorPodUID != "control-kube-uid" || !record.At.Equal(&metav1.Time{Time: stamp}) {
		t.Fatalf("record fence = %#v, want the control incarnation UID and the pre-exit instant", record)
	}
	if record.Target != "design-review-lane" || record.Brief.DecisionNeeded != brief.DecisionNeeded {
		t.Fatalf("record content = %#v, want the handoff record", record)
	}
	// The handoff payload's own record must not be mutated by stamping.
	if payload.Escalation.CoordinatorPodUID != "" || !payload.Escalation.At.IsZero() {
		t.Fatalf("stamping mutated the handoff record: %#v", payload.Escalation)
	}
}

// TestPersistTerminalResultKeepsModelTextOutOfDurableReason pins the trust
// boundary (#127 review): the coordinator's declared evidence, question, or
// missing-dependency text rides the termination handoff — the pre-existing
// surface for it — but never the durable nativeResult.reason, which is the
// fixed code-owned label for the kind. The kind, fencing UID, and timestamp
// behavior are unchanged.
func TestPersistTerminalResultKeepsModelTextOutOfDurableReason(t *testing.T) {
	tests := []struct {
		name    string
		outcome executor.DeclaredOutcome
		kind    courierv1alpha1.NativeResultKind
		summary string
	}{
		{
			name:    "no_change evidence",
			outcome: executor.OutcomeNoChangeNeeded,
			kind:    courierv1alpha1.NativeResultNoChange,
			summary: `{"outcome":"no_change_needed","evidence":"the fix already landed in commit abcdef0 last Tuesday"}`,
		},
		{
			name:    "needs_decision question",
			outcome: executor.OutcomeNeedsDecision,
			kind:    courierv1alpha1.NativeResultNeedsHuman,
			summary: `{"outcome":"needs_decision","question":"which base branch should this target, release-1 or main?"}`,
		},
		{
			name:    "blocked_external missing dependency",
			outcome: executor.OutcomeBlockedExternal,
			kind:    courierv1alpha1.NativeResultBlockedExternal,
			summary: `{"outcome":"blocked_external","missing":"approval from the security team on the signing policy"}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			identity := &controlIdentity{controlKubeUID: "control-kube-uid"}
			payload := terminationFor(executor.HarnessResult{
				Outcome: tt.outcome,
				Kind:    tt.kind,
				Reason:  tt.summary,
			}, "")
			// The handoff channel keeps the model-authored text: it feeds the
			// kubelet termination message and the operator's source report.
			if !strings.Contains(payload.Reason, tt.summary) {
				t.Fatalf("handoff reason %q lost the coordinator's declared text — the termination handoff is the surface for it", payload.Reason)
			}
			transport := &recordingTransport{}
			persistTerminalResult(payload, nil, harness.NewStatusReporter(transport, "control-kube-uid", "worker", 0), identity)
			if len(transport.patches) != 1 || transport.patches[0].TerminalResult == nil {
				t.Fatalf("persisted patches = %#v, want exactly one terminal result", transport.patches)
			}
			result := transport.patches[0].TerminalResult
			if result.Kind != tt.kind {
				t.Fatalf("kind = %q, want %q", result.Kind, tt.kind)
			}
			if result.Reason != courierv1alpha1.NativeResultReason(tt.kind) {
				t.Fatalf("durable reason = %q, want the fixed code-owned label %q", result.Reason, courierv1alpha1.NativeResultReason(tt.kind))
			}
			if strings.Contains(result.Reason, "last Tuesday") || strings.Contains(result.Reason, "which base branch") || strings.Contains(result.Reason, "security team") {
				t.Fatalf("durable reason %q carries model-authored text", result.Reason)
			}
			if result.CoordinatorPodUID != "control-kube-uid" || result.At.IsZero() {
				t.Fatalf("fencing = %#v, want the incarnation UID and a timestamp", result)
			}
		})
	}
}

// The skills capability failure (#659) is a named, required capability row:
// the operator sees the loader's precise error, not a generic control failure.
func TestSkillLoadErrorCapabilityNamesTheFailure(t *testing.T) {
	skillsErr := &skillLoadError{err: errors.New(`skill "alpha" content digest "sha256:01" does not match the run's pinned digest`)}
	capability := skillsErr.capability()
	if capability.Name != "skills" || capability.State != harness.StateUnavailable || !capability.Required {
		t.Fatalf("capability = %#v, want a required unavailable skills row", capability)
	}
	if !strings.Contains(capability.Detail, "does not match the run's pinned digest") {
		t.Fatalf("detail = %q, want the loader's precise error", capability.Detail)
	}
	if !strings.Contains(skillsErr.reason(), "failed to load") {
		t.Fatalf("reason = %q, want the fail-closed class", skillsErr.reason())
	}
}

// The skills.loaded event carries the loaded identities at info level
// (Verbose): names, origins, digests, bounded descriptions, and asset counts
// reach the log store on every pinned run — never instruction bodies.
func TestEmitSkillsLoadedCarriesIdentitiesAtInfoLevel(t *testing.T) {
	var out strings.Builder
	loaded := skills.LoadedSkills{
		Visible: []skills.SkillView{
			{
				Name:        "alpha",
				Origin:      skills.OriginBundle,
				Digest:      "sha256:" + strings.Repeat("a", 64),
				Description: "does alpha things",
				Files:       []string{"scripts/run.sh"},
				FilesBytes:  20,
			},
			{
				Name:        "repo-guide",
				Origin:      skills.OriginRepository,
				Description: "untrusted content",
			},
		},
		Shadowed: []string{"twin"},
		Rejected: []skills.RejectedSkill{{Name: "broken", Reason: "SKILL.md carries no instructions"}},
	}
	emitSkillsLoaded(executor.Invocation{
		RunName: "run-1", Repo: "acme/widgets", Ref: 7, Mode: courierv1alpha1.ModeResolveIssue,
	}, loaded, courierlog.NewEmitter(&out, courierlog.LevelInfo), io.Discard)
	line := out.String()
	if !strings.Contains(line, `"skills.loaded"`) {
		t.Fatalf("emitted = %s, want a skills.loaded event", line)
	}
	for _, want := range []string{`"name":"alpha"`, `"origin":"bundle"`, `"digest":"sha256:`, "does alpha things", "twin", "broken"} {
		if !strings.Contains(line, want) {
			t.Fatalf("emitted detail missing %q:\n%s", want, line)
		}
	}
	if strings.Contains(line, "alpha instructions") {
		t.Fatal("skill instruction bodies must never reach telemetry")
	}
}

// TestCompletionAdvisorySinkEmitsEvaluation pins the #935 telemetry
// contract: one run.completion_advisory line per evaluation, carrying the
// configured mode, the trigger outcome, the verdict, what the harness did
// with it, a bounded reason, and the usage the provider reported. The line
// is Verbose so it reaches the log store at info level, and a degraded
// evaluation is the one case that carries error status.
func TestCompletionAdvisorySinkEmitsEvaluation(t *testing.T) {
	var stdout, stderr bytes.Buffer
	sink := completionAdvisorySink{
		emitter: courierlog.NewEmitter(&stdout, courierlog.LevelInfo),
		stderr:  &stderr,
		invocation: executor.Invocation{
			RunName: "run-1",
			Repo:    "owner/name",
			Ref:     7,
			Mode:    courierv1alpha1.ModeResolveIssue,
		},
	}
	usage := &harness.Usage{InputTokens: 120, OutputTokens: 18}
	sink.CompletionAdvisoryObserved(harness.CompletionAdvisoryEvent{
		Mode:           "act",
		Trigger:        "",
		Verdict:        "continue",
		Outcome:        "continued",
		Reason:         "the goal is not done",
		Model:          "judge-model",
		ElapsedMillis:  250,
		Usage:          usage,
		AdvisoryNumber: 1,
	})
	sink.CompletionAdvisoryObserved(harness.CompletionAdvisoryEvent{
		Mode:    "observe",
		Trigger: "cap-reached",
		Outcome: "skipped",
		Model:   "judge-model",
	})
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want clean emissions", stderr.String())
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("emitted %d lines, want exactly two: %q", len(lines), stdout.String())
	}
	var continued, skipped map[string]any
	for _, line := range lines {
		var event map[string]any
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatalf("emitted line is not JSON: %v: %q", err, line)
		}
		if event["event"] != courierlog.EventCompletionAdvisory {
			t.Fatalf("event = %v, want %q", event["event"], courierlog.EventCompletionAdvisory)
		}
		if event["run_id"] != "run-1" || event["repo"] != "owner/name" {
			t.Fatalf("run identity = %v/%v, want the invocation's", event["run_id"], event["repo"])
		}
		detail, ok := event["detail"].(map[string]any)
		if !ok {
			t.Fatalf("detail = %v, want the verbose payload at info level", event["detail"])
		}
		if detail["mode"] == "act" {
			continued = detail
			if event["status"] != courierlog.StatusOK {
				t.Fatalf("continued evaluation status = %v, want ok", event["status"])
			}
			if detail["outcome"] != "continued" || detail["verdict"] != "continue" || detail["reason"] != "the goal is not done" {
				t.Fatalf("detail = %v, want the continued evaluation", detail)
			}
			if detail["usage_reported"] != true || detail["input_tokens"] != float64(120) || detail["output_tokens"] != float64(18) {
				t.Fatalf("detail = %v, want the provider-reported usage", detail)
			}
		} else {
			skipped = detail
			if detail["outcome"] != "skipped" || detail["trigger"] != "cap-reached" {
				t.Fatalf("detail = %v, want the skipped evaluation", detail)
			}
			if detail["usage_reported"] != false {
				t.Fatalf("detail = %v, want an explicit usage absence, never a zero", detail)
			}
		}
	}
	if continued == nil || skipped == nil {
		t.Fatalf("emissions = %q, want one continued and one skipped evaluation", stdout.String())
	}
}

// TestCompletionAdvisorySinkDegradedCarriesErrorStatus pins the one status
// case: a degraded evaluation reports the advisory path's failure beside
// the run's existing behavior — a fact about the check, never a run-status
// claim.
func TestCompletionAdvisorySinkDegradedCarriesErrorStatus(t *testing.T) {
	var stdout bytes.Buffer
	sink := completionAdvisorySink{
		emitter: courierlog.NewEmitter(&stdout, courierlog.LevelInfo),
		stderr:  io.Discard,
		invocation: executor.Invocation{
			RunName: "run-1",
			Mode:    courierv1alpha1.ModeResolveIssue,
		},
	}
	sink.CompletionAdvisoryObserved(harness.CompletionAdvisoryEvent{
		Mode:    "act",
		Outcome: "degraded",
		Reason:  "harness: completion advisory degraded (provider): gateway down",
		Model:   "judge-model",
	})
	var event map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(stdout.String())), &event); err != nil {
		t.Fatalf("emitted line is not JSON: %v", err)
	}
	if event["status"] != courierlog.StatusError {
		t.Fatalf("status = %v, want error for a degraded evaluation", event["status"])
	}
}
