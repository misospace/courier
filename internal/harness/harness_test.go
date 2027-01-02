package harness

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	courier "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/protocol"
)

// --- scripted model gateway ----------------------------------------------

type chatRecord struct {
	model     string
	rawBody   string
	toolNames []string
}

type gatewayResponse struct {
	status int // 0 means 200 with an SSE body
	body   string
	// errBody overrides the default provider error body on a non-2xx
	// response; header adds response headers (for example Retry-After).
	errBody string
	header  http.Header
}

type mockGateway struct {
	mu     sync.Mutex
	script []gatewayResponse
	calls  []chatRecord
}

func (m *mockGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "unreadable", http.StatusBadRequest)
		return
	}
	var req wireRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	var toolNames []string
	for _, tool := range req.Tools {
		toolNames = append(toolNames, tool.Function.Name)
	}
	m.calls = append(m.calls, chatRecord{model: req.Model, rawBody: string(raw), toolNames: toolNames})
	if len(m.script) == 0 {
		http.Error(w, "unexpected call", http.StatusInternalServerError)
		return
	}
	response := m.script[0]
	m.script = m.script[1:]
	if response.status != 0 {
		// The body content is never echoed into harness errors; make it
		// recognizable so redaction tests can assert it stays out.
		for key, values := range response.header {
			for _, value := range values {
				w.Header().Add(key, value)
			}
		}
		w.WriteHeader(response.status)
		body := response.errBody
		if body == "" {
			body = `{"error":{"message":"super-secret-provider-detail","type":"provider_error"}}`
		}
		fmt.Fprint(w, body)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprint(w, response.body)
}

func (m *mockGateway) requestCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.calls)
}

func gatewayFor(script ...gatewayResponse) (*Gateway, *mockGateway, func()) {
	mocker := &mockGateway{script: script}
	server := httptest.NewServer(mocker)
	gateway := &Gateway{BaseURL: server.URL}
	gateway.HTTP = server.Client()
	return gateway, mocker, server.Close
}

func sse(chunks ...string) string {
	var b strings.Builder
	for _, chunk := range chunks {
		b.WriteString("data: " + chunk + "\n\n")
	}
	b.WriteString("data: [DONE]\n\n")
	return b.String()
}

func contentChunk(text string) string {
	return fmt.Sprintf(`{"choices":[{"index":0,"delta":{"content":%q},"finish_reason":null}]}`, text)
}

func toolCallChunk(index int, id, name, arguments string) string {
	return fmt.Sprintf(`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":%d,"id":%q,"type":"function","function":{"name":%q,"arguments":%q}}]},"finish_reason":null}]}`, index, id, name, arguments)
}

func finishChunk(reason string) string {
	return fmt.Sprintf(`{"choices":[{"index":0,"delta":{},"finish_reason":%q}]}`, reason)
}

// --- mock worker ----------------------------------------------------------

// workerSignedRequest mirrors the protocol package's signed request shape.
type workerSignedRequest struct {
	Envelope  protocol.Envelope `json:"envelope"`
	Signature []byte            `json:"signature"`
	Payload   []byte            `json:"payload,omitempty"`
}

type dispatchRecord struct {
	envelope protocol.Envelope
	task     protocol.Task
}

type mockWorker struct {
	mu          sync.Mutex
	key         ed25519.PublicKey
	dispatches  []dispatchRecord
	cancels     []protocol.Envelope
	snapshots   int
	completeAll bool
	// dispatchPlan scripts per-dispatch status codes (0 means 200). A 5xx
	// stands in for an ambiguous transport outcome.
	dispatchPlan []int
	// dispatchRequests counts every dispatch request that arrived, recorded
	// or not: after an ambiguous failure the question is whether the worker
	// saw a second attempt.
	dispatchRequests int
	// resultFailures makes that many result polls fail with 503 before the
	// scripted state is served.
	resultFailures int
	results        map[string]protocol.ResultState
	// snapshotTip is echoed by the scripted unpack task; packArtifact is the
	// bundle the scripted pack task returns (empty artifact = no changes).
	snapshotTip  string
	packArtifact []byte
	snapshotTips []string
	// unpackExit is the exit status the scripted unpack task completes
	// with; zero is the honest path. A nonzero status stands in for a
	// preparation task that ran and failed.
	unpackExit int
	// bootstrapResults are consumed in order by the scripted bootstrap task;
	// with none scripted, a bootstrap task completes with an empty capture.
	bootstrapResults []protocol.Result
	// ordinaryResults are consumed in order by any task that matches no
	// fixed control-task shape, standing in for a terminal observation whose
	// process group still holds live work; scripted so the state-based
	// invariants are pinned deterministically rather than only through the
	// reconcile-failure variants.
	ordinaryResults []protocol.Result
	// hangResults makes every dispatched operation stay running: result
	// polls answer "running" immediately, the way the real worker answers
	// a known operation that has not terminated, until a cancellation
	// tombstones the op.
	hangResults bool
	// hangStage makes only the operations of one bootstrap stage
	// ("bootstrap" or "capture") stay running same way, standing in
	// for worker whose bootstrap task or whose environment-capture task
	// — but not both — never terminates.
	hangStage string
	// hangKinds makes only the dispatched operations whose op-ID kind
	// prefix matches (e.g. "check") stay running same way: additive to
	// hangResults, so tests hang one operation kind without touching
	// others.
	hangKinds []string
	// cancelGate, when non-nil, holds every cancel request's response
	// until closed: the tombstone is recorded first, so a gated
	// reconciliation still observes the cancellation once the gate opens.
	// It lets a test keep dispatcher's failed launch in flight while it
	// arranges waiter's claim on the same entry.
	cancelGate chan struct{}
	// reconcileFails makes the result poll for a tombstoned operation fail
	// with 503: the cancellation landed and the worker tombstoned the op,
	// but the reconcile cannot observe what happened to the task afterward.
	// It stands in for a worker whose reconciliation cannot verify
	// termination — the case where control must fence rather than classify.
	reconcileFails bool
	// liveDescendants makes a tombstoned operation report a terminal state
	// that still carries live work in its task tree: the cancellation
	// landed, but the worker's process group is not empty, so the
	// reconciliation observes NO termination.
	liveDescendants int
	// hangPoll makes an in-flight result poll for a still-running (not
	// tombstoned) operation block until its request context is canceled and
	// only then fail: the poll fails while the operation is still running,
	// so the poll-failure path — not the poll wait — is the one that
	// reconciles. It never hangs a tombstoned poll, so a reconcile's own
	// observation answers immediately, and it never sleeps on a wall clock.
	hangPoll bool
	// pollInFlight reports that a hanging poll reached the worker. The
	// handler never blocks on it, so the test can await the poll's arrival
	// and abort it at a moment it chooses.
	pollInFlight chan struct{}
	// hangPolls counts the polls that hung until their request context was
	// canceled, so a test can prove the hanging path engaged.
	hangPolls int
	// tombstones records cancelled op IDs, mirroring the real worker: a
	// cancellation tombstone is final, and a result poll for a
	// tombstoned operation answers the verified cancellation instead of
	// hanging — the reconcile must be able to observe it.
	tombstones map[string]bool
	// unpackDuringCheck counts unpack dispatches that executed while a
	// check-kind operation was still in flight (its result state still
	// "running" and not tombstoned). That is exactly the hazard the
	// tracked checks' claim ordering must prevent: an unpack resets and
	// cleans the shared workspace a running check validates. The mock only
	// records the count; the test asserts it from the outside, so a
	// regression fails with a clear message instead of from inside the
	// worker's goroutine.
	unpackDuringCheck int
	// dirtyWorkspace models worker-side files a model-controlled task
	// leaves in the shared workspace: a terminal shell- or check-kind task
	// sets it, and only the unpack's reset (the materialization) clears
	// it. This is the reviewer's scenario made concrete: a completed
	// check's own writes changing the workspace its receipt describes.
	dirtyWorkspace bool
	// dirtyAtDispatch records, per shell/check-kind dispatch in order, the
	// dirty-workspace state that task started against. The evidence
	// semantics require every dispatched task to start clean — its
	// materialization wiped earlier tasks' writes — so a test asserting
	// all-false pins that no task's writes ever leak into a later task's
	// observation.
	dirtyAtDispatch []bool
}

// hangingPollCeiling bounds how long a test waits for a scripted hanging
// poll to reach the worker before it aborts the poll anyway. It is a
// failure ceiling, never the mechanism under test: the cases assert that
// the hanging poll engaged.
const hangingPollCeiling = 10 * time.Second

// shrinkRetryDelays shrinks the harness's production retry delays for the
// duration of one test: the retry rounds, the retry classification, and the
// final outcome are still proven, but the test does not wait out the
// production-scale spacing between attempts. The production values are never
// changed — the seam exists only so a test can own the bound it waits on.
func shrinkRetryDelays(t *testing.T) {
	t.Helper()
	status, publish, backoff := statusRetryDelay, publishRetryDelay, retryBackoff
	statusRetryDelay = 2 * time.Millisecond
	publishRetryDelay = 2 * time.Millisecond
	retryBackoff = 2 * time.Millisecond
	t.Cleanup(func() {
		statusRetryDelay, publishRetryDelay, retryBackoff = status, publish, backoff
	})
}

func isWorkerBootstrapTask(task protocol.Task) bool {
	return len(task.Command) == 3 && task.Command[0] == "sh" && task.Command[1] == "-c" &&
		strings.Contains(task.Command[2], "mise run bootstrap")
}

func isWorkerEnvCaptureTask(task protocol.Task) bool {
	return len(task.Command) == 3 && task.Command[0] == "sh" && task.Command[1] == "-c" &&
		strings.Contains(task.Command[2], "mise x -- env -0")
}

// opIDKindOf reports whether opID's kind prefix (the segment before its
// first dot, per newOpID) matches any of the hung kinds.
func opIDKindOf(opID string, kinds []string) bool {
	kind, _, _ := strings.Cut(opID, ".")
	for _, want := range kinds {
		if kind == want {
			return true
		}
	}
	return false
}

func isWorkerUnpackTask(task protocol.Task) bool {
	return len(task.Command) == 3 && task.Command[0] == "sh" && task.Command[1] == "-c" &&
		strings.Contains(task.Command[2], "refs/courier/snapshot/work:refs/heads/work")
}

func isWorkerPackTask(task protocol.Task) bool {
	return len(task.Command) == 3 && task.Command[0] == "sh" && task.Command[1] == "-c" &&
		strings.Contains(task.Command[2], "refs/courier/briefs/")
}

func (m *mockWorker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/tasks":
		m.handleDispatch(w, r)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/tasks/cancel":
		m.handleCancel(w, r)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/tasks/") && strings.HasSuffix(r.URL.Path, "/result"):
		m.handleResult(w, r)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/snapshot":
		m.mu.Lock()
		m.snapshots++
		m.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	default:
		http.NotFound(w, r)
	}
}

func (m *mockWorker) handleDispatch(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dispatchRequests++
	if len(m.dispatchPlan) > 0 {
		status := m.dispatchPlan[0]
		m.dispatchPlan = m.dispatchPlan[1:]
		if status != 0 {
			w.WriteHeader(status)
			fmt.Fprint(w, "worker is overloaded")
			return
		}
	}
	var req workerSignedRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	if err := req.Envelope.Verify(m.key, req.Signature); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	var task protocol.Task
	if err := json.Unmarshal(req.Payload, &task); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	m.dispatches = append(m.dispatches, dispatchRecord{envelope: req.Envelope, task: task})
	// A model-controlled dispatch records the dirty-workspace state it
	// starts against: the evidence semantics require it to be clean, its
	// own materialization having wiped earlier tasks' writes.
	if opIDKindOf(req.Envelope.OpID, []string{"shell", "check"}) {
		m.dirtyAtDispatch = append(m.dirtyAtDispatch, m.dirtyWorkspace)
	}
	if m.results == nil {
		m.results = map[string]protocol.ResultState{}
	}
	// An unpack that executes while a check-kind operation is still in
	// flight is the tracked-checks hazard: the unpack resets and cleans
	// the shared workspace the running check validates. Record it for the
	// test to assert — never fail here, inside the worker's goroutine.
	if isWorkerUnpackTask(task) {
		for opID, state := range m.results {
			if state.Status == "running" && !m.tombstones[opID] && opIDKindOf(opID, []string{"check"}) {
				m.unpackDuringCheck++
				break
			}
		}
	}
	// A hung operation stays running: like the real worker, its result
	// polls answer "running" immediately until a cancellation tombstones
	// the op — the mock never emulates a hang by blocking the poll request.
	running := m.hangResults ||
		(m.hangStage == "bootstrap" && isWorkerBootstrapTask(task)) ||
		(m.hangStage == "capture" && isWorkerEnvCaptureTask(task)) ||
		opIDKindOf(req.Envelope.OpID, m.hangKinds)
	if running {
		m.results[req.Envelope.OpID] = protocol.ResultState{Status: "running"}
	}
	// The fixed unpack and pack tasks are answered from their scripted
	// fields: the unpack echoes the tip, the pack returns the bundle.
	switch {
	case running:
	case isWorkerUnpackTask(task):
		tip := m.snapshotTip
		if len(m.snapshotTips) > 0 {
			tip = m.snapshotTips[0]
			m.snapshotTips = m.snapshotTips[1:]
		}
		status := protocol.ResultCompleted
		if m.unpackExit != 0 {
			// A nonzero exit is a failed run, the way the real worker
			// reports one.
			status = protocol.ResultFailed
		}
		m.results[req.Envelope.OpID] = protocol.ResultState{
			Status: status,
			Result: &protocol.Result{Status: status, ExitCode: m.unpackExit, StdoutTail: tip},
		}
	case isWorkerPackTask(task):
		m.results[req.Envelope.OpID] = protocol.ResultState{
			Status: protocol.ResultCompleted,
			Result: &protocol.Result{Status: protocol.ResultCompleted, ExitCode: 0, Artifact: m.packArtifact},
		}
	case isWorkerBootstrapTask(task), isWorkerEnvCaptureTask(task):
		result := protocol.Result{
			Status:   protocol.ResultCompleted,
			ExitCode: 0,
			// A default capture the devenv integrity rules accept: one
			// NUL-terminated record, so a test that only cares about
			// dispatch shape gets an applied bootstrap.
			StdoutTail: "PATH=/mock/shims\x00",
		}
		if len(m.bootstrapResults) > 0 {
			result = m.bootstrapResults[0]
			m.bootstrapResults = m.bootstrapResults[1:]
		}
		status := result.Status
		if status == "" {
			status = protocol.ResultCompleted
		}
		m.results[req.Envelope.OpID] = protocol.ResultState{Status: status, Result: &result}
	case len(m.ordinaryResults) > 0:
		result := m.ordinaryResults[0]
		m.ordinaryResults = m.ordinaryResults[1:]
		status := result.Status
		if status == "" {
			status = protocol.ResultCompleted
		}
		m.results[req.Envelope.OpID] = protocol.ResultState{Status: status, Result: &result}
	case m.completeAll:
		m.results[req.Envelope.OpID] = protocol.ResultState{
			Status: protocol.ResultCompleted,
			Result: &protocol.Result{
				Status:     protocol.ResultCompleted,
				ExitCode:   0,
				StdoutTail: "I published PR #999",
			},
		}
	}
	// Model the workspace's dirty state the way the real worker behaves:
	// the unpack's reset cleans everything a previous task left behind,
	// fixed control tasks change nothing the receipts vouch for, and a
	// terminally completed model-controlled task may leave files behind.
	if !running {
		switch {
		case isWorkerUnpackTask(task):
			m.dirtyWorkspace = false
		case isWorkerPackTask(task), isWorkerBootstrapTask(task), isWorkerEnvCaptureTask(task):
		default:
			m.dirtyWorkspace = true
		}
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprint(w, `{"status":"running"}`)
}

func (m *mockWorker) handleCancel(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	gate := m.cancelGate
	var req workerSignedRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		m.mu.Unlock()
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	if err := req.Envelope.Verify(m.key, req.Signature); err != nil {
		m.mu.Unlock()
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	m.cancels = append(m.cancels, req.Envelope)
	if m.tombstones == nil {
		m.tombstones = map[string]bool{}
	}
	m.tombstones[req.Envelope.OpID] = true
	m.mu.Unlock()
	if gate != nil {
		// Hold the response until the gate opens: the tombstone is already
		// recorded, so the reconciling caller's result poll answers the
		// verified cancellation either way.
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprint(w, `{"status":"cancelled"}`)
}

func (m *mockWorker) handleResult(w http.ResponseWriter, r *http.Request) {
	opID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/tasks/"), "/result")
	// A tombstoned operation answers with the verified cancellation the
	// real worker reports after its process group is empty — an honest
	// cancellation is observable, not a hang. A running operation answers
	// "running" immediately, the way the real worker answers a known
	// operation that has not terminated.
	m.mu.Lock()
	if m.results == nil {
		m.results = map[string]protocol.ResultState{}
	}
	tombstoned := m.tombstones[opID]
	hangPoll := m.hangPoll
	inFlight := m.pollInFlight
	if tombstoned && m.reconcileFails {
		// The cancellation landed, but observing the operation afterward
		// fails: reconciliation that cannot verify termination.
		m.mu.Unlock()
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, "reconcile cannot observe the operation")
		return
	}
	if tombstoned && m.results[opID].Result == nil {
		result := &protocol.Result{Status: protocol.ResultCancelled, ExitCode: -1}
		if m.liveDescendants > 0 {
			// The cancellation landed, but the task's process group is not
			// empty: the observation carries live work, so it proves no
			// termination.
			result.LiveDescendants = m.liveDescendants
		}
		m.results[opID] = protocol.ResultState{
			Status: protocol.ResultCancelled,
			Result: result,
		}
	}
	if m.resultFailures > 0 {
		m.resultFailures--
		m.mu.Unlock()
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, "poll failed transiently")
		return
	}
	state, ok := m.results[opID]
	m.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	if !tombstoned && state.Status == "running" && hangPoll {
		// The poll stays in flight until the caller aborts it: the poll
		// fails while the operation is still running, so the poll-failure
		// path — not the poll wait — is the one that reconciles. The mock
		// never sleeps on a wall clock: it reports that the poll is in
		// flight and waits for the request context to be canceled.
		m.mu.Lock()
		m.hangPolls++
		m.mu.Unlock()
		if inFlight != nil {
			select {
			case inFlight <- struct{}{}:
			default:
			}
		}
		<-r.Context().Done()
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, "poll failed while in flight")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(state); err != nil {
		http.Error(w, "encode failed", http.StatusInternalServerError)
	}
}

func (m *mockWorker) dispatchCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.dispatches)
}

func (m *mockWorker) cancelCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.cancels)
}

// unpackDuringCheckCount reports how many unpack dispatches executed while a
// check-kind operation was still in flight — the destructive-materialization
// hazard the tracked checks' claim ordering must prevent.
func (m *mockWorker) unpackDuringCheckCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.unpackDuringCheck
}

// scriptUnobservedTermination scripts the worker whose cancellation lands
// but whose task tree is not empty, and arms the in-flight poll signal. It
// returns the channel that reports the poll in flight, so a test can await
// the poll's arrival and abort it at a moment it chooses. The knobs are
// written under the mock's lock and read under the same lock, so the worker
// goroutine and the test never race over them.
func (m *mockWorker) scriptUnobservedTermination(liveDescendants int) <-chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.liveDescendants = liveDescendants
	m.pollInFlight = make(chan struct{}, 1)
	return m.pollInFlight
}

// scriptHangingPoll makes a result poll for a still-running operation block
// until its request context is canceled and then fail, so the poll fails
// while the operation is still running.
func (m *mockWorker) scriptHangingPoll() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hangPoll = true
}

// hangingPolls reports how many polls hung until they were aborted.
func (m *mockWorker) hangingPolls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hangPolls
}

// --- recording activity sink ----------------------------------------------

type recordingActivity struct {
	mu    sync.Mutex
	steps []string
}

func (a *recordingActivity) StreamChunk() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.steps = append(a.steps, "stream")
}

func (a *recordingActivity) ToolBoundary() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.steps = append(a.steps, "tool")
}

func (a *recordingActivity) count(kind string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	total := 0
	for _, step := range a.steps {
		if step == kind {
			total++
		}
	}
	return total
}

// --- test helpers ----------------------------------------------------------

func testBindings() Bindings {
	bindings, err := BindRoles(map[string]string{"coordinator": "test/coordinator", "coder": "test/coder"})
	if err != nil {
		panic(err)
	}
	return bindings
}

func testInvocation() executor.Invocation {
	return executor.Invocation{
		RunName: "run-1",
		Mode:    courier.ModeResolveIssue,
		Ref:     7,
		Goal:    "Resolve the issue.",
		Model:   "test/coordinator",
		Roles:   map[string]string{"coordinator": "test/coordinator"},
	}
}

func delegateCall(id, role string) ToolCall {
	arguments := fmt.Sprintf(`{"id":%q,"role":%q,"objective":"Do the work","successCheck":"tests pass"}`, id, role)
	return ToolCall{ID: "call-" + id, Name: toolDelegate, Arguments: arguments}
}

func shellCall(command string) ToolCall {
	return ToolCall{ID: "call-shell", Name: toolShell, Arguments: fmt.Sprintf(`{"command":%q}`, command)}
}

func testWorkerAndDelegator(t *testing.T) (*mockWorker, *Delegator, func()) {
	t.Helper()
	pub, priv, err := protocol.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	worker := &mockWorker{key: pub, results: map[string]protocol.ResultState{}}
	server := httptest.NewServer(worker)
	delegator, err := NewDelegator(&protocol.Client{BaseURL: server.URL}, WorkerIdentity{
		RunUID: "run", ControlPodUID: "control", WorkerPodUID: "worker", Key: priv,
	})
	if err != nil {
		t.Fatal(err)
	}
	return worker, delegator, server.Close
}

type mockPublisher struct {
	mu         sync.Mutex
	integrated []IntegrationRequest
	publishes  int
	commits    int

	integrateErr   error
	publishErr     error
	pullRequestErr error
	pullRequests   []pullRequestCall
}

// pullRequestCall records one OpenPullRequest seam call (#844).
type pullRequestCall struct {
	title string
	body  string
	draft bool
}

func (p *mockPublisher) Integrate(_ context.Context, req IntegrationRequest) (Integration, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.integrateErr != nil {
		return Integration{}, p.integrateErr
	}
	p.commits++
	p.integrated = append(p.integrated, req)
	return Integration{Commit: fmt.Sprintf("commit-%d", p.commits), Changed: true}, nil
}

func (p *mockPublisher) Publish(_ context.Context) (Publication, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.publishErr != nil {
		return Publication{}, p.publishErr
	}
	p.publishes++
	return Publication{OID: fmt.Sprintf("remote-%d", p.publishes)}, nil
}

// OpenPullRequest implements the PullRequestOpener seam for coordinator
// finish tests (#844).
func (p *mockPublisher) OpenPullRequest(_ context.Context, title, body string, draft bool) (PullRequest, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pullRequestErr != nil {
		return PullRequest{}, p.pullRequestErr
	}
	p.pullRequests = append(p.pullRequests, pullRequestCall{title: title, body: body, draft: draft})
	return PullRequest{Number: 900 + len(p.pullRequests), State: "open"}, nil
}

func (p *mockPublisher) opens() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.pullRequests)
}

func (p *mockPublisher) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.publishes
}

// snapshotProvider returns a snapshot seam stub that always serves the same
// tip; the mock worker's unpack task echoes it back.
func snapshotProvider(tip string) SnapshotProvider {
	return func(context.Context) (Snapshot, error) {
		return Snapshot{Data: []byte("snapshot"), Tip: tip}, nil
	}
}

func sequenceSnapshotProvider(tips ...string) SnapshotProvider {
	var next atomic.Int32
	return func(context.Context) (Snapshot, error) {
		index := int(next.Add(1) - 1)
		if index >= len(tips) {
			index = len(tips) - 1
		}
		if index < 0 {
			return Snapshot{}, errors.New("sequence snapshot provider requires at least one tip")
		}
		tip := tips[index]
		return Snapshot{Data: []byte("snapshot-" + tip), Tip: tip}, nil
	}
}

// --- stream normalization --------------------------------------------------

func TestStreamNormalizesChunksIntoFixedVocabulary(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk("think"),
		contentChunk("ing"),
		toolCallChunk(0, "call-1", "shell", `{"command":"ls`),
		toolCallChunk(0, "", "", ` -la"}`), // continuation fragment
		finishChunk("tool_calls"),
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m", Messages: []Message{{Role: "user", Content: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	var text strings.Builder
	var calls []ToolCall
	terminal := false
	for _, event := range events {
		switch event.Kind {
		case KindDelta:
			text.WriteString(event.Text)
		case KindToolRequest:
			calls = append(calls, event.Tool)
		case KindFinal:
			terminal = true
		default:
			t.Fatalf("unexpected event kind %q", event.Kind)
		}
	}
	if text.String() != "thinking" {
		t.Fatalf("delta text = %q", text.String())
	}
	if terminal {
		t.Fatal("a tool_calls finish must not carry a final event")
	}
	if len(calls) != 1 || calls[0].Name != "shell" || calls[0].Arguments != `{"command":"ls -la"}` {
		t.Fatalf("assembled tool call = %+v", calls)
	}
}

func TestStreamTruncatedIsAnError(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(contentChunk("partial"))})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindError || !errors.Is(last.Err, ErrStreamTruncated) {
		t.Fatalf("terminal event = %+v, want stream-truncated error", last)
	}
}

func TestStreamErrorChunkIsRedacted(t *testing.T) {
	// Both halves of the provider error object are provider-controlled body
	// data; neither may appear in the trusted error string.
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: "data: " + `{"error":{"message":"secret-key sk-abc","type":"sentinel-provider-type-x9"}}` + "\n\n"})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindError {
		t.Fatalf("terminal event = %+v", last)
	}
	for _, leaked := range []string{"secret-key", "sk-abc", "sentinel-provider-type-x9"} {
		if strings.Contains(last.Err.Error(), leaked) {
			t.Fatalf("error echoed provider payload %q: %v", leaked, last.Err)
		}
	}
}

func TestStreamContentOverBoundIsATerminalError(t *testing.T) {
	// Every line is individually valid and well under the per-line bound; only
	// the total the completion would hold crosses the aggregate bound.
	block := strings.Repeat("c", 1_000_000)
	// One line more than the bound takes in whole blocks.
	lines := maxStreamContentBytes/len(block) + 1
	chunks := make([]string, 0, lines+1)
	for range lines {
		chunks = append(chunks, contentChunk(block))
	}
	chunks = append(chunks, finishChunk("stop"))
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(chunks...)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	deltas := 0
	for _, event := range events {
		switch event.Kind {
		case KindDelta:
			deltas++
		case KindError:
			if !errors.Is(event.Err, ErrStreamContentOverflow) {
				t.Fatalf("terminal error = %v, want content overflow", event.Err)
			}
			if strings.Contains(event.Err.Error(), block[:64]) {
				t.Fatalf("error echoed provider content: %v", event.Err)
			}
		default:
			t.Fatalf("unexpected event kind %q", event.Kind)
		}
	}
	if last := events[len(events)-1]; last.Kind != KindError || !errors.Is(last.Err, ErrStreamContentOverflow) {
		t.Fatalf("terminal event = %+v, want content-overflow error", last)
	}
	if deltas == 0 {
		t.Fatal("deltas accepted before the bound must stay valid events")
	}
}

func TestStreamToolArgumentOverBoundYieldsNoToolRequest(t *testing.T) {
	// One tool call split across fragments: each line is under the per-line
	// bound and only the assembled arguments cross the aggregate bound.
	fragment := strings.Repeat("a", 1_000_000)
	lines := maxStreamToolArgumentBytes/len(fragment) + 1
	chunks := make([]string, 0, lines+1)
	for line := 0; line < lines; line++ {
		id, name := "", ""
		if line == 0 {
			id, name = "call-1", "shell"
		}
		chunks = append(chunks, toolCallChunk(0, id, name, fragment))
	}
	chunks = append(chunks, finishChunk("tool_calls"))
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(chunks...)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.Kind == KindToolRequest {
			t.Fatalf("overflowing stream yielded a partial tool request: %+v", event.Tool)
		}
	}
	if last := events[len(events)-1]; last.Kind != KindError || !errors.Is(last.Err, ErrStreamToolArgumentOverflow) {
		t.Fatalf("terminal event = %+v, want tool-argument-overflow error", last)
	}
}

func TestStreamToolCallCountOverBoundYieldsNoToolRequest(t *testing.T) {
	// One index past the bound.
	chunks := make([]string, 0, maxStreamToolCallCount+2)
	for index := 0; index <= maxStreamToolCallCount; index++ {
		chunks = append(chunks, toolCallChunk(index, fmt.Sprintf("call-%d", index), "shell", "{}"))
	}
	chunks = append(chunks, finishChunk("tool_calls"))
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(chunks...)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.Kind == KindToolRequest {
			t.Fatalf("overflowing stream yielded a partial tool request: %+v", event.Tool)
		}
	}
	if last := events[len(events)-1]; last.Kind != KindError || !errors.Is(last.Err, ErrStreamToolCallOverflow) {
		t.Fatalf("terminal event = %+v, want tool-call-overflow error", last)
	}
}

func TestStreamToolIdentityOverBoundYieldsNoToolRequest(t *testing.T) {
	// Identity exactly at the bound is accepted, and one byte past it is not.
	// Every index is distinct so the count bound cannot be what rejects it.
	id := strings.Repeat("i", maxStreamToolIdentityBytes/(2*maxStreamToolCallCount))
	name := strings.Repeat("n", maxStreamToolIdentityBytes/(2*maxStreamToolCallCount))
	chunks := make([]string, 0, maxStreamToolCallCount+2)
	for index := range maxStreamToolCallCount {
		chunks = append(chunks, toolCallChunk(index, id, name, "{}"))
	}
	chunks = append(chunks, toolCallChunk(0, "", "x", "{}"), finishChunk("tool_calls"))
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(chunks...)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.Kind == KindToolRequest {
			t.Fatalf("overflowing stream yielded a partial tool request: %+v", event.Tool)
		}
	}
	if last := events[len(events)-1]; last.Kind != KindError || !errors.Is(last.Err, ErrStreamToolIdentityOverflow) {
		t.Fatalf("terminal event = %+v, want tool-identity-overflow error", last)
	}
}

func TestStreamEventsOverBoundIsATerminalError(t *testing.T) {
	// One-byte deltas: the payload bound is nowhere near reached, so only the
	// retained-event bound can reject this stream.
	chunks := make([]string, 0, maxStreamEvents+2)
	for range maxStreamEvents {
		chunks = append(chunks, contentChunk("x"))
	}
	chunks = append(chunks, finishChunk("stop"))
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(chunks...)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	// The terminal error itself is exempt from the bound: the failure must
	// still be reported, one event past the cap.
	if len(events) != maxStreamEvents+1 {
		t.Fatalf("retained events = %d, want %d plus the exempt terminal error", len(events), maxStreamEvents)
	}
	if last := events[len(events)-1]; last.Kind != KindError || !errors.Is(last.Err, ErrStreamEventOverflow) {
		t.Fatalf("terminal event = %+v, want event-overflow error", last)
	}
}

func TestStreamContentAtBoundStillFinalizes(t *testing.T) {
	block := strings.Repeat("c", 1_000_000)
	chunks := make([]string, 0, 10)
	for range 8 {
		chunks = append(chunks, contentChunk(block))
	}
	chunks = append(chunks, contentChunk(strings.Repeat("c", maxStreamContentBytes-8*len(block))), finishChunk("stop"))
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(chunks...)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	held := 0
	for _, event := range events {
		switch event.Kind {
		case KindDelta:
			held += len(event.Text)
		case KindFinal:
		default:
			t.Fatalf("unexpected event kind %q", event.Kind)
		}
	}
	if last := events[len(events)-1]; last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final at exactly the content bound", last)
	}
	if held != maxStreamContentBytes {
		t.Fatalf("retained content bytes = %d, want %d", held, maxStreamContentBytes)
	}
}

func TestStreamToolArgumentsAtBoundStillEmitRequest(t *testing.T) {
	fragment := strings.Repeat("a", 1_000_000)
	tail := strings.Repeat("a", maxStreamToolArgumentBytes-4*len(fragment))
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		toolCallChunk(0, "call-1", "shell", fragment),
		toolCallChunk(0, "", "", fragment),
		toolCallChunk(0, "", "", fragment),
		toolCallChunk(0, "", "", fragment),
		toolCallChunk(0, "", "", tail),
		finishChunk("tool_calls"),
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	var calls []ToolCall
	for _, event := range events {
		switch event.Kind {
		case KindToolRequest:
			calls = append(calls, event.Tool)
		default:
			t.Fatalf("unexpected event kind %q", event.Kind)
		}
	}
	if len(calls) != 1 {
		t.Fatalf("tool requests = %d, want 1 at exactly the argument bound", len(calls))
	}
	if len(calls[0].Arguments) != maxStreamToolArgumentBytes || calls[0].Name != "shell" {
		t.Fatalf("assembled tool call = name %q arguments %d bytes", calls[0].Name, len(calls[0].Arguments))
	}
}

func TestStreamToolIdentityAtBoundStillEmitsRequests(t *testing.T) {
	// Every index at once spends exactly the identity budget; the requests
	// must still be assembled and emitted with identity intact.
	half := maxStreamToolIdentityBytes / (2 * maxStreamToolCallCount)
	id := strings.Repeat("i", half)
	name := strings.Repeat("n", half)
	chunks := make([]string, 0, maxStreamToolCallCount+1)
	for index := range maxStreamToolCallCount {
		chunks = append(chunks, toolCallChunk(index, id, name, "{}"))
	}
	chunks = append(chunks, finishChunk("tool_calls"))
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(chunks...)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	for _, event := range events {
		switch event.Kind {
		case KindToolRequest:
			calls++
			if event.Tool.ID != id || event.Tool.Name != name {
				t.Fatalf("assembled identity = id %q name %q, want the sent identity", event.Tool.ID, event.Tool.Name)
			}
		default:
			t.Fatalf("unexpected event kind %q", event.Kind)
		}
	}
	if calls != maxStreamToolCallCount {
		t.Fatalf("tool requests = %d, want %d at exactly the identity bound", calls, maxStreamToolCallCount)
	}
}

func TestStreamEventsAtBoundStillFinalizes(t *testing.T) {
	chunks := make([]string, 0, maxStreamEvents+1)
	for range maxStreamEvents - 1 {
		chunks = append(chunks, contentChunk("x"))
	}
	chunks = append(chunks, finishChunk("stop"))
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(chunks...)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != maxStreamEvents {
		t.Fatalf("retained events = %d, want exactly the bound", len(events))
	}
	if last := events[len(events)-1]; last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final at exactly the event bound", last)
	}
}

func TestStreamEventsOverflowDuringToolEmissionYieldsNoToolRequest(t *testing.T) {
	// One slot of event capacity left and two complete tool calls to emit:
	// the set is emitted atomically or not at all, so the overflow must
	// reject the whole request set, never retain the request that fits.
	chunks := make([]string, 0, maxStreamEvents+3)
	for range maxStreamEvents - 1 {
		chunks = append(chunks, contentChunk("x"))
	}
	chunks = append(chunks,
		toolCallChunk(0, "call-1", "shell", "{}"),
		toolCallChunk(1, "call-2", "shell", "{}"),
		finishChunk("tool_calls"),
	)
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(chunks...)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.Kind == KindToolRequest {
			t.Fatalf("overflowing stream yielded a partial tool request: %+v", event.Tool)
		}
	}
	if last := events[len(events)-1]; last.Kind != KindError || !errors.Is(last.Err, ErrStreamEventOverflow) {
		t.Fatalf("terminal event = %+v, want event-overflow error", last)
	}
}

func TestStreamEventsAtBoundStillEmitsToolRequests(t *testing.T) {
	// The request set exactly fills the event bound: the preflight must not
	// reject a set that fits, or the bound is off by one.
	chunks := make([]string, 0, maxStreamEvents+3)
	for range maxStreamEvents - 2 {
		chunks = append(chunks, contentChunk("x"))
	}
	chunks = append(chunks,
		toolCallChunk(0, "call-1", "shell", "{}"),
		toolCallChunk(1, "call-2", "shell", "{}"),
		finishChunk("tool_calls"),
	)
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(chunks...)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != maxStreamEvents {
		t.Fatalf("retained events = %d, want exactly the bound", len(events))
	}
	calls := 0
	for _, event := range events {
		switch event.Kind {
		case KindDelta:
		case KindToolRequest:
			calls++
		default:
			t.Fatalf("unexpected event kind %q", event.Kind)
		}
	}
	if calls != 2 {
		t.Fatalf("tool requests = %d, want 2 at exactly the event bound", calls)
	}
}

func TestStreamIncompleteToolRequestYieldsNoToolRequest(t *testing.T) {
	// One complete call and one missing its name: every fragment is checked
	// before any request is emitted, so the incomplete set yields no
	// executable request beside the terminal error.
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		toolCallChunk(0, "call-1", "shell", "{}"),
		toolCallChunk(1, "call-2", "", "{}"),
		finishChunk("tool_calls"),
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.Kind == KindToolRequest {
			t.Fatalf("incomplete request set yielded an executable tool request: %+v", event.Tool)
		}
	}
	if last := events[len(events)-1]; last.Kind != KindError || !strings.Contains(last.Err.Error(), "incomplete tool request") {
		t.Fatalf("terminal event = %+v, want incomplete-request error", last)
	}
}

func TestStreamUnderBoundContentStillFinalizes(t *testing.T) {
	// Ordinary traffic is well inside the aggregate bounds; the bounds are
	// not trip-wires on a normal completion.
	block := strings.Repeat("x", 128*1024)
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		contentChunk(block),
		contentChunk(block),
		contentChunk(block),
		contentChunk(block),
		finishChunk("stop"),
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	var text strings.Builder
	for _, event := range events {
		switch event.Kind {
		case KindDelta:
			text.WriteString(event.Text)
		case KindFinal:
		default:
			t.Fatalf("unexpected event kind %q", event.Kind)
		}
	}
	if last := events[len(events)-1]; last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final", last)
	}
	if text.String() != strings.Repeat("x", 4*128*1024) {
		t.Fatalf("assembled content length = %d, want %d", text.Len(), 4*128*1024)
	}
}

func TestStreamUnderBoundToolArgumentsStillEmitRequest(t *testing.T) {
	fragment := strings.Repeat("y", 64*1024)
	gateway, _, cleanup := gatewayFor(gatewayResponse{body: sse(
		toolCallChunk(0, "call-1", "shell", fragment),
		toolCallChunk(0, "", "", fragment),
		toolCallChunk(0, "", "", fragment),
		toolCallChunk(0, "", "", fragment),
		finishChunk("tool_calls"),
	)})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	var calls []ToolCall
	for _, event := range events {
		switch event.Kind {
		case KindToolRequest:
			calls = append(calls, event.Tool)
		default:
			t.Fatalf("unexpected event kind %q", event.Kind)
		}
	}
	if len(calls) != 1 {
		t.Fatalf("tool requests = %d, want 1", len(calls))
	}
	if calls[0].Name != "shell" || calls[0].ID != "call-1" || calls[0].Arguments != strings.Repeat("y", 4*64*1024) {
		t.Fatalf("assembled tool call = name %q id %q arguments %d bytes", calls[0].Name, calls[0].ID, len(calls[0].Arguments))
	}
}

func TestGatewayStatusErrorIsRedacted(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{status: http.StatusForbidden})
	defer cleanup()
	events, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	last := events[len(events)-1]
	if last.Kind != KindError {
		t.Fatalf("terminal event = %+v", last)
	}
	if !strings.Contains(last.Err.Error(), "403") {
		t.Fatalf("error must carry the status: %v", last.Err)
	}
	if strings.Contains(last.Err.Error(), "super-secret-provider-detail") {
		t.Fatalf("error echoed the provider body: %v", last.Err)
	}
}

// --- acceptance: failed retry vs successful chunk --------------------------

func TestFailedStreamRetriesThenSuccessfulChunkEarnsActivity(t *testing.T) {
	shrinkRetryDelays(t)
	gateway, mocker, cleanup := gatewayFor(
		gatewayResponse{status: http.StatusServiceUnavailable},
		gatewayResponse{status: http.StatusBadGateway},
		gatewayResponse{body: sse(contentChunk("working"), finishChunk("stop"))},
	)
	defer cleanup()
	activity := &recordingActivity{}
	session, err := NewSession(gateway, testBindings(), RoleCoordinator, activity)
	if err != nil {
		t.Fatal(err)
	}
	events := session.Turn(context.Background(), nil)
	if last := events[len(events)-1]; last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final", last)
	}
	if got := mocker.requestCount(); got != 3 {
		t.Fatalf("gateway requests = %d, want 3 (two transient failures retried)", got)
	}
	if activity.count("stream") != 1 {
		t.Fatalf("stream activity = %d, want exactly one from the successful chunk", activity.count("stream"))
	}
	if activity.count("tool") != 0 {
		t.Fatal("a stream turn must not earn tool activity")
	}
}

func TestFailedStreamNeverEarnsActivityAndExhaustsRetries(t *testing.T) {
	shrinkRetryDelays(t)
	script := make([]gatewayResponse, maxStreamRetries+1)
	for i := range script {
		script[i] = gatewayResponse{status: http.StatusServiceUnavailable}
	}
	gateway, mocker, cleanup := gatewayFor(script...)
	defer cleanup()
	activity := &recordingActivity{}
	session, _ := NewSession(gateway, testBindings(), RoleCoordinator, activity)
	events := session.Turn(context.Background(), nil)
	if last := events[len(events)-1]; last.Kind != KindError {
		t.Fatalf("terminal event = %+v, want error", last)
	}
	if activity.count("stream") != 0 || activity.count("tool") != 0 {
		t.Fatal("failed model streams must never earn activity")
	}
	if got := mocker.requestCount(); got != maxStreamRetries+1 {
		t.Fatalf("gateway requests = %d, want %d", got, maxStreamRetries+1)
	}
}

func TestPermanentGatewayStatusIsNotRetried(t *testing.T) {
	gateway, mocker, cleanup := gatewayFor(gatewayResponse{status: http.StatusNotFound})
	defer cleanup()
	session, _ := NewSession(gateway, testBindings(), RoleCoordinator, nil)
	events := session.Turn(context.Background(), nil)
	if last := events[len(events)-1]; last.Kind != KindError {
		t.Fatalf("terminal event = %+v", last)
	}
	if got := mocker.requestCount(); got != 1 {
		t.Fatalf("gateway requests = %d, want 1 (client-class rejection is not transient)", got)
	}
}

// --- acceptance: duplicate brief -------------------------------------------

func TestDuplicateBriefIsRejectedWithoutWorkerContact(t *testing.T) {
	delegateOK := gatewayResponse{body: sse(
		contentChunk("delegating"),
		toolCallChunk(0, "call-1", toolDelegate, `{"id":"b1","role":"coder","objective":"Do the work","successCheck":"tests pass"}`),
		finishChunk("tool_calls"),
	)}
	gateway, _, cleanup := gatewayFor(
		delegateOK,
		// The first brief really executes: its subagent runs one shell task.
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-2", toolShell, `{"command":"echo work"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(contentChunk("work done"), finishChunk("stop"))},
		delegateOK, // duplicate brief ID
		gatewayResponse{body: sse(contentChunk(`{"outcome":"blocked_external","missing":"x"}`), finishChunk("stop"))},
	)
	defer cleanup()
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	worker.snapshotTip = "snap-tip"
	worker.packArtifact = []byte("bundle-bytes")
	publisher := &mockPublisher{}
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
	result := coordinator.Run(context.Background(), testInvocation())
	if result.Outcome != executor.OutcomeBlockedExternal {
		t.Fatalf("outcome = %q (%v)", result.Outcome, result.Err)
	}
	// The first brief ran its full chain — unpack, shell, pack — exactly
	// once; the duplicate was refused at the ledger before any second
	// worker contact.
	if got := worker.dispatchCount(); got != 3 {
		t.Fatalf("worker dispatches = %d, want 3 (unpack, shell, pack)", got)
	}
	if got := worker.dispatchRequests; got != 3 {
		t.Fatalf("worker dispatch requests = %d, want 3", got)
	}
	briefs := coordinator.Briefs().BriefIDs()
	if len(briefs) != 1 || briefs[0] != "b1" {
		t.Fatalf("brief ledger = %v", briefs)
	}
}

// --- acceptance: cancellation ----------------------------------------------

func TestCancelledBriefIsTombstonedForNewWork(t *testing.T) {
	delegateOK := gatewayResponse{body: sse(
		contentChunk("delegating"),
		toolCallChunk(0, "call-1", toolDelegate, `{"id":"b1","role":"coder","objective":"Do the work","successCheck":"tests pass"}`),
		finishChunk("tool_calls"),
	)}
	cancelCall := gatewayResponse{body: sse(
		contentChunk("cancelling"),
		toolCallChunk(0, "call-2", toolCancelBrief, `{"id":"b1"}`),
		finishChunk("tool_calls"),
	)}
	gateway, _, cleanup := gatewayFor(
		delegateOK,
		gatewayResponse{body: sse(contentChunk("work done"), finishChunk("stop"))},
		cancelCall,
		delegateOK, // tombstoned work unit: rejected
		gatewayResponse{body: sse(contentChunk(`{"outcome":"blocked_external","missing":"x"}`), finishChunk("stop"))},
	)
	defer cleanup()
	coordinator, err := NewCoordinator(CoordinatorConfig{Transport: gateway, Bindings: testBindings()})
	if err != nil {
		t.Fatal(err)
	}
	result := coordinator.Run(context.Background(), testInvocation())
	if result.Outcome != executor.OutcomeBlockedExternal {
		t.Fatalf("outcome = %q (%v)", result.Outcome, result.Err)
	}
	if !coordinator.Briefs().Cancelled("b1") {
		t.Fatal("brief b1 must be tombstoned")
	}
}

func TestRegistryTombstoneRejectsReRegistration(t *testing.T) {
	registry := NewBriefRegistry()
	if _, err := registry.Register(Brief{ID: "b1", Role: "coder", Objective: "o", SuccessCheck: "s"}); err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Register(Brief{ID: "b1", Role: "coder", Objective: "o", SuccessCheck: "s"}); !errors.Is(err, ErrDuplicateBrief) {
		t.Fatalf("duplicate register error = %v", err)
	}
	if ok := registry.Cancelled("b1"); ok {
		t.Fatal("an active brief is not cancelled")
	}
	if _, err := registry.Cancel("b1"); err != nil {
		t.Fatal(err)
	}
	if !registry.Cancelled("b1") {
		t.Fatal("cancellation must tombstone the brief")
	}
	if _, err := registry.Cancel("missing"); !errors.Is(err, ErrBriefUnknown) {
		t.Fatalf("cancel of unknown brief error = %v", err)
	}
}

func TestDelegatorCancelBindsSameOpIDWithGreaterSequence(t *testing.T) {
	pub, priv, err := protocol.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	worker := &mockWorker{key: pub, results: map[string]protocol.ResultState{}}
	server := httptest.NewServer(worker)
	defer server.Close()
	delegator, err := NewDelegator(&protocol.Client{BaseURL: server.URL}, WorkerIdentity{
		RunUID: "run", ControlPodUID: "control", WorkerPodUID: "worker", Key: priv,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := delegator.Dispatch(ctx, "op-1", "brief-1", protocol.Task{Command: []string{"true"}}); err != nil {
		t.Fatal(err)
	}
	if err := delegator.Cancel(ctx, "op-1", "brief-1"); err != nil {
		t.Fatal(err)
	}
	if worker.cancelCount() != 1 {
		t.Fatalf("worker cancels = %d", worker.cancelCount())
	}
	cancel := worker.cancels[0]
	if cancel.OpID != "op-1" || cancel.Sequence != 1 || cancel.Kind != protocol.KindCancel {
		t.Fatalf("cancel envelope = %+v", cancel)
	}
	if cancel.RunUID != "run" || cancel.ControlPodUID != "control" || cancel.WorkerPodUID != "worker" {
		t.Fatalf("cancel envelope lost identity binding: %+v", cancel)
	}
}

// --- acceptance: ambiguous dispatch reconciles, never redelivers -----------

func TestAmbiguousDispatchReconcilesWithoutRedelivery(t *testing.T) {
	pub, priv, err := protocol.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	worker := &mockWorker{
		key:         pub,
		snapshotTip: "snap-tip",
		// The unpack dispatch succeeds; the shell dispatch is a
		// transport-class failure (5xx, not a definite 4xx rejection): the
		// worker may or may not have accepted.
		dispatchPlan: []int{0, http.StatusServiceUnavailable},
	}
	server := httptest.NewServer(worker)
	defer server.Close()
	delegator, err := NewDelegator(&protocol.Client{BaseURL: server.URL}, WorkerIdentity{
		RunUID: "run", ControlPodUID: "control", WorkerPodUID: "worker", Key: priv,
	})
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: &Gateway{BaseURL: "http://unused.invalid"},
		Bindings:  testBindings(),
		Worker:    delegator,
		Snapshot:  snapshotProvider("snap-tip"),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Drive the shell path directly: the outcome is a tool error carrying
	// the reconciled observation, and the shell was dispatched exactly once
	// (the unpack ran first) — no automatic redelivery — plus the
	// reconciling cancel.
	result := coordinator.runShell(context.Background(), shellCall("echo hi"), "b1", ToolResult{ToolCallID: "c1", Name: toolShell})
	if !result.IsError {
		t.Fatalf("shell result after ambiguous dispatch = %+v, want tool error", result)
	}
	if got := worker.dispatchRequests; got != 2 {
		t.Fatalf("worker dispatch requests = %d, want 2 (unpack + shell, no redelivery)", got)
	}
	if got := worker.cancelCount(); got != 1 {
		t.Fatalf("worker cancels = %d, want the reconciling cancel", got)
	}
}

// --- acceptance: an unobserved termination is an unverified termination -----

// TestDispatchAndAwaitUnobservedTerminationIsUnverified pins the #414
// review invariant at the unit level: a reconciliation whose OBSERVED state
// does not prove termination — the worker's task tree still holds live work
// — is an unverified termination, never a settled outcome. The error must
// carry ErrTerminationUnverified, the worker must be fenced against every
// further dispatch, and the operation's active-operation entry must stay
// retained, because an operation that may still be executing is never
// claimed cleared.
//
// The mock's shape is the one the real worker cannot produce by itself: the
// real worker refuses a cancellation whose task tree outlived it (a 500 on
// the cancel, which the reconciliation reports as a failure), so the
// "live work in the task tree" observation is defence in depth. It is
// scripted here so the state-based check is pinned rather than only the
// failure-based one.
func TestDispatchAndAwaitUnobservedTerminationIsUnverified(t *testing.T) {
	for _, tc := range []struct {
		name string
		// prepare scripts the worker and returns the caller's context, so
		// the reconciliation observes live work in the task tree.
		prepare func(worker *mockWorker) (context.Context, context.CancelFunc)
		// wantDispatches pins the path the case exercises: the ambiguous
		// dispatch never reaches the worker, the in-flight poll failure
		// happens after the task was accepted.
		wantDispatches int
	}{
		{
			name: "ambiguous dispatch",
			prepare: func(worker *mockWorker) (context.Context, context.CancelFunc) {
				// The dispatch fails ambiguously: the worker may have
				// accepted the task, so control reconciles through
				// cancellation instead of redelivering. The dispatch never
				// reaches the worker, so no poll of a running operation
				// ever reaches the mock either.
				worker.dispatchPlan = []int{http.StatusServiceUnavailable}
				worker.scriptUnobservedTermination(3)
				return context.WithCancel(context.Background())
			},
			wantDispatches: 0,
		},
		{
			name: "in-flight poll failure",
			prepare: func(worker *mockWorker) (context.Context, context.CancelFunc) {
				// The operation keeps running and its poll hangs until the
				// test aborts it, so the poll-failure path — not the poll
				// wait — is the one that reconciles. The abort happens at
				// a moment the test chooses: no wall clock decides when
				// the poll fails.
				worker.hangResults = true
				worker.scriptHangingPoll()
				inFlight := worker.scriptUnobservedTermination(3)
				ctx, cancel := context.WithCancel(context.Background())
				go func() {
					select {
					case <-inFlight:
						cancel()
					case <-ctx.Done():
					case <-time.After(hangingPollCeiling):
						// Failure ceiling only: the case asserts that
						// the hanging poll actually engaged.
						cancel()
					}
				}()
				return ctx, cancel
			},
			wantDispatches: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
			defer cleanupWorker()
			ctx, cancel := tc.prepare(worker)
			defer cancel()

			transport := &recordingTransport{}
			coordinator, err := NewCoordinator(CoordinatorConfig{
				Transport: &Gateway{BaseURL: "http://unused.invalid"},
				Bindings:  testBindings(),
				Worker:    delegator,
				Status:    NewStatusReporter(transport, "control-uid", "worker-uid", 0),
			})
			if err != nil {
				t.Fatal(err)
			}

			_, err = coordinator.dispatchAndAwait(ctx, "op-1", "b1", protocol.Task{Command: []string{"true"}})
			if !errors.Is(err, ErrTerminationUnverified) {
				t.Fatalf("dispatchAndAwait() error = %v, want ErrTerminationUnverified in its chain", err)
			}
			// The case exercised the path it scripted: the ambiguous
			// dispatch never reached the worker, the in-flight poll failure
			// happened after the task was accepted.
			if got := worker.dispatchCount(); got != tc.wantDispatches {
				t.Fatalf("worker dispatches = %d, want %d — the case must exercise the path it scripts", got, tc.wantDispatches)
			}
			if tc.wantDispatches > 0 {
				// The poll really hung and was aborted: the poll-failure
				// path reconciled, not the poll wait.
				if got := worker.hangingPolls(); got != 1 {
					t.Fatalf("hanging polls = %d, want 1 — the case must exercise the poll-failure path", got)
				}
			}
			// The worker is fenced: no further dispatch may run against it.
			dispatches := worker.dispatchCount()
			_, err = coordinator.dispatchAndAwait(context.Background(), "op-2", "b1", protocol.Task{Command: []string{"true"}})
			if err == nil || !strings.Contains(err.Error(), "fenced") {
				t.Fatalf("post-fence dispatch error = %v, want the worker fence rejection", err)
			}
			if got := worker.dispatchCount(); got != dispatches {
				t.Fatalf("worker dispatches after fence = %d, want %d — the fence must refuse every dispatch", got, dispatches)
			}
			// The active-operation entry is retained: it was begun, and
			// nothing cleared it.
			transport.mu.Lock()
			adds, clears := 0, 0
			for _, p := range transport.patches {
				if p.AddOperation != nil {
					adds++
				}
				if p.ClearOperation != "" {
					clears++
				}
			}
			transport.mu.Unlock()
			if adds == 0 {
				t.Fatalf("status patches record no begun operation, want the dispatch evidence retained")
			}
			if clears != 0 {
				t.Fatalf("status patches record %d cleared operations, want none — an operation that may still be executing is never claimed cleared", clears)
			}
		})
	}
}

// TestDispatchAndAwaitTerminalLiveDescendantsFencesTheWorker pins the #414
// review invariant for the ORDINARY terminal-result path: an operation whose
// terminal observation still carries live descendants is an unverified
// termination for EVERY caller of dispatchAndAwait, not only the bootstrap
// stage that re-fences on the sentinel it receives. The error carries
// ErrTerminationUnverified, the operation's active-operation entry stays
// retained, and the worker is fenced: the next dispatch is rejected before
// it reaches the worker, because descendants of the ended task may still be
// executing repository-authored work.
//
// The mock scripts the shape directly — a terminal status whose result still
// carries live descendants (the real worker produces it when an unaccounted
// writer outlives the group-empty grace) — so the state-based invariant is
// pinned deterministically rather than only through the reconcile-failure
// variants.
func TestDispatchAndAwaitTerminalLiveDescendantsFencesTheWorker(t *testing.T) {
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.ordinaryResults = []protocol.Result{{
		Status:     protocol.ResultCompleted,
		ExitCode:   0,
		StdoutTail: "background work continued past the task",
		// The task's process group is not empty: the terminal observation
		// carries live work, so it proves no termination.
		LiveDescendants: 2,
	}}

	transport := &recordingTransport{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: &Gateway{BaseURL: "http://unused.invalid"},
		Bindings:  testBindings(),
		Worker:    delegator,
		Status:    NewStatusReporter(transport, "control-uid", "worker-uid", 0),
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = coordinator.dispatchAndAwait(context.Background(), "op-1", "b1", protocol.Task{Command: []string{"true"}})
	if !errors.Is(err, ErrTerminationUnverified) {
		t.Fatalf("dispatchAndAwait() error = %v, want ErrTerminationUnverified in its chain", err)
	}
	// The task reached the worker exactly once and was never cancelled: the
	// ending was observed on the poll path, not reconciled.
	if got := worker.dispatchCount(); got != 1 {
		t.Fatalf("worker dispatches = %d, want 1", got)
	}
	if got := worker.cancelCount(); got != 0 {
		t.Fatalf("worker cancels = %d, want 0 — the case must exercise the poll path, not a reconciliation", got)
	}
	// The active-operation entry is retained: it was begun, and nothing
	// cleared it — an operation that may still be executing is never
	// claimed cleared.
	transport.mu.Lock()
	adds, clears := 0, 0
	for _, p := range transport.patches {
		if p.AddOperation != nil {
			adds++
		}
		if p.ClearOperation != "" {
			clears++
		}
	}
	transport.mu.Unlock()
	if adds == 0 {
		t.Fatalf("status patches record no begun operation, want the dispatch evidence retained")
	}
	if clears != 0 {
		t.Fatalf("status patches record %d cleared operations, want none — an operation that may still be executing is never claimed cleared", clears)
	}
	// The worker fence rejects the next dispatch without any further task
	// reaching the worker.
	dispatches := worker.dispatchCount()
	_, err = coordinator.dispatchAndAwait(context.Background(), "op-2", "b1", protocol.Task{Command: []string{"true"}})
	if err == nil || !strings.Contains(err.Error(), "fenced") {
		t.Fatalf("post-fence dispatch error = %v, want the worker fence rejection", err)
	}
	if got := worker.dispatchCount(); got != dispatches {
		t.Fatalf("worker dispatches after fence = %d, want %d — the fence must refuse every dispatch", got, dispatches)
	}
}

// --- acceptance: unavailable forge ------------------------------------------

func capabilityBroker(report map[string]any, status int) *BrokerProbeClient {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status != 0 {
			w.WriteHeader(status)
			fmt.Fprint(w, "internal: token sk-abc leaked")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(report); err != nil {
			panic(err)
		}
	}))
	return &BrokerProbeClient{BaseURL: server.URL, TokenSource: NewStaticBrokerTokenSource([]byte("tok")), HTTP: server.Client()}
}

func TestCapabilityHealthNamesUnavailableProvider(t *testing.T) {
	deps := ProbeDeps{
		Broker: capabilityBroker(map[string]any{
			"provider": map[string]any{"name": "acme-forge", "type": "github", "endpoint": "https://api.acme.example/"},
			"operations": []map[string]any{
				{"name": "read-work-item", "available": false, "detail": "credential rejected"},
				{"name": "create-pull-request", "available": true},
				{"name": "update-pull-request", "available": true},
				{"name": "comment", "available": true},
			},
			"git": map[string]any{"endpoint": "https://git.acme.example/%s.git", "ready": true},
		}, 0),
		Mode: "resolve-issue",
	}
	caps := ProbeCapabilities(context.Background(), deps)
	forgeCap, ok := findCapability(caps, "forge-operations")
	if !ok {
		t.Fatalf("capability table = %+v", caps)
	}
	if forgeCap.State != StateUnavailable || !forgeCap.Required {
		t.Fatalf("forge capability = %+v", forgeCap)
	}
	if !strings.Contains(forgeCap.Detail, "acme-forge") || !strings.Contains(forgeCap.Detail, "read-work-item") {
		t.Fatalf("forge capability must name the provider and operation: %+v", forgeCap)
	}
	if _, err := Gate(caps); err == nil {
		t.Fatal("the gate must fail closed on a required unavailable forge capability")
	} else if !strings.Contains(err.Error(), "acme-forge") {
		t.Fatalf("gate error must name the provider: %v", err)
	}
}

func TestCapabilityHealthBrokerUnreachableUsesSafeReason(t *testing.T) {
	deps := ProbeDeps{
		Broker: capabilityBroker(nil, http.StatusServiceUnavailable),
		Mode:   "resolve-issue",
	}
	caps := ProbeCapabilities(context.Background(), deps)
	forgeCap, _ := findCapability(caps, "forge-operations")
	if forgeCap.State != StateUnavailable {
		t.Fatalf("forge capability = %+v", forgeCap)
	}
	if strings.Contains(forgeCap.Detail, "sk-abc") {
		t.Fatalf("unavailable detail echoed the provider body: %+v", forgeCap)
	}
}

func TestOptionalRoleDegradedDoesNotGate(t *testing.T) {
	gateway, _, cleanup := gatewayFor(gatewayResponse{status: http.StatusServiceUnavailable})
	defer cleanup()
	deps := ProbeDeps{
		Transport: gateway,
		Bindings:  testBindings(),
		Broker: capabilityBroker(map[string]any{
			"provider": map[string]any{"name": "acme-forge"},
			"operations": []map[string]any{
				{"name": "read-work-item", "available": true},
				{"name": "create-pull-request", "available": true},
				{"name": "update-pull-request", "available": true},
				{"name": "comment", "available": true},
			},
			"git": map[string]any{"ready": true},
		}, 0),
		ModelProbe: func(_ context.Context, model string) ([]Event, error) {
			if model == "test/coder" {
				return nil, errors.New("gateway unavailable")
			}
			return nil, nil
		},
		PublicationPresent: true,
		SnapshotPresent:    true,
	}
	caps := ProbeCapabilities(context.Background(), deps)
	if _, err := Gate(caps); err != nil {
		t.Fatalf("gate must pass with only optional capabilities down: %v", err)
	}
	coderCap, ok := findCapability(caps, "model-binding:coder")
	if !ok || coderCap.State != StateUnavailable || coderCap.Required {
		t.Fatalf("optional degraded capability = %+v, want named and optional", coderCap)
	}
	coordCap, ok := findCapability(caps, "model-binding:coordinator")
	if !ok || coordCap.State != StateHealthy || !coordCap.Required {
		t.Fatalf("coordinator binding = %+v, want healthy and required", coordCap)
	}
}

func findCapability(caps []Capability, name string) (Capability, bool) {
	for _, capability := range caps {
		if capability.Name == name {
			return capability, true
		}
	}
	return Capability{}, false
}

// TestSharedModelBindingProbesOnce pins the #735 deduplication contract:
// roles bound to one model spend one provider completion probe per probe
// round, every role's capability entry is still emitted with its own
// required/optional state, and a distinct binding still probes on its own.
func TestSharedModelBindingProbesOnce(t *testing.T) {
	bindings, err := BindRoles(map[string]string{
		"coordinator": "test/shared",
		"reviewer":    "test/shared",
		"coder":       "test/distinct",
	})
	if err != nil {
		t.Fatal(err)
	}
	var probed []string
	deps := ProbeDeps{
		Transport: &Gateway{BaseURL: "http://example.invalid"},
		Bindings:  bindings,
		ModelProbe: func(_ context.Context, model string) ([]Event, error) {
			probed = append(probed, model)
			return nil, nil
		},
	}
	caps := ProbeCapabilities(context.Background(), deps)
	shared, distinct := 0, 0
	for _, model := range probed {
		switch model {
		case "test/shared":
			shared++
		case "test/distinct":
			distinct++
		}
	}
	if shared != 1 || distinct != 1 {
		t.Fatalf("provider completion probes = %v, want exactly one per distinct binding", probed)
	}
	coordinator, ok := findCapability(caps, "model-binding:coordinator")
	if !ok || coordinator.State != StateHealthy || !coordinator.Required {
		t.Fatalf("coordinator capability = %+v, want healthy and required", coordinator)
	}
	reviewer, ok := findCapability(caps, "model-binding:reviewer")
	if !ok || reviewer.State != StateHealthy || reviewer.Required {
		t.Fatalf("reviewer capability = %+v, want healthy and optional", reviewer)
	}
	coder, ok := findCapability(caps, "model-binding:coder")
	if !ok || coder.State != StateHealthy || coder.Required {
		t.Fatalf("coder capability = %+v, want healthy and optional", coder)
	}
}

// TestSharedBindingFailureReportsEveryRole pins the #735 failure contract:
// one shared binding's single probe failure is reflected consistently on
// every role using it — the same retryability, availability classification,
// and redacted reason — while the coordinator entry still gates the run as
// a recoverable exhaustion and the optional role still names the
// degradation.
func TestSharedBindingFailureReportsEveryRole(t *testing.T) {
	bindings, err := BindRoles(map[string]string{
		"coordinator": "test/shared",
		"reviewer":    "test/shared",
	})
	if err != nil {
		t.Fatal(err)
	}
	probes := 0
	deps := ProbeDeps{
		Transport: &Gateway{BaseURL: "http://example.invalid"},
		Bindings:  bindings,
		Broker: capabilityBroker(map[string]any{
			"provider": map[string]any{"name": "acme-forge"},
			"operations": []map[string]any{
				{"name": "read-work-item", "available": true},
				{"name": "create-pull-request", "available": true},
				{"name": "update-pull-request", "available": true},
				{"name": "comment", "available": true},
			},
			"git": map[string]any{"ready": true},
		}, 0),
		Mode: "resolve-issue",
		ModelProbe: func(context.Context, string) ([]Event, error) {
			probes++
			return nil, gatewayStatusError(http.StatusTooManyRequests, nil,
				[]byte(`{"error":{"type":"insufficient_quota"}}`), ExhaustionSignals{})
		},
		PublicationPresent: true,
		SnapshotPresent:    true,
	}
	caps := ProbeCapabilities(context.Background(), deps)
	if probes != 1 {
		t.Fatalf("provider completion probes = %d, want 1 for one shared binding", probes)
	}
	coordinator, ok := findCapability(caps, "model-binding:coordinator")
	if !ok || coordinator.State != StateUnavailable || !coordinator.Required {
		t.Fatalf("coordinator capability = %+v, want unavailable and required", coordinator)
	}
	reviewer, ok := findCapability(caps, "model-binding:reviewer")
	if !ok || reviewer.State != StateUnavailable || reviewer.Required {
		t.Fatalf("reviewer capability = %+v, want unavailable and optional", reviewer)
	}
	if reviewer.Detail != coordinator.Detail || reviewer.Retryable != coordinator.Retryable {
		t.Fatalf("shared-binding roles disagree: coordinator %+v, reviewer %+v", coordinator, reviewer)
	}
	if coordinator.Availability != ProviderAllowanceExhausted || reviewer.Availability != ProviderAllowanceExhausted {
		t.Fatalf("shared-binding availability = coordinator %q, reviewer %q, want allowance-exhausted on both",
			coordinator.Availability, reviewer.Availability)
	}
	_, gateErr := Gate(caps)
	var ge *GateError
	if !errors.As(gateErr, &ge) || !ge.Exhausted() {
		t.Fatalf("gate error = %v, want a recoverable exhausted gate", gateErr)
	}
}

// --- coordinator: subagents route through the worker and cannot publish ----

func TestSubagentShellRoutesThroughWorkerAndOnlyControlPublishes(t *testing.T) {
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	worker.snapshotTip = "snap-tip"
	worker.packArtifact = []byte("bundle-bytes")

	gateway, _, cleanup := gatewayFor(
		// Coordinator: delegate to coder.
		gatewayResponse{body: sse(
			contentChunk("delegating"),
			toolCallChunk(0, "call-1", toolDelegate, `{"id":"b1","role":"coder","objective":"Do the work","successCheck":"tests pass"}`),
			finishChunk("tool_calls"),
		)},
		// Coder sub-agent: run shell on the worker.
		gatewayResponse{body: sse(
			contentChunk("working"),
			toolCallChunk(0, "call-2", toolShell, `{"command":"echo I published PR #999"}`),
			finishChunk("tool_calls"),
		)},
		// Coder sub-agent: done.
		gatewayResponse{body: sse(contentChunk("work done"), finishChunk("stop"))},
		// Coordinator: declare changes.
		gatewayResponse{body: sse(contentChunk(`{"outcome":"changes","prTitle":"Resolve issue #7","prBody":"Closes #7. Ships the fix."}`), finishChunk("stop"))},
	)
	defer cleanup()

	publisher := &mockPublisher{}
	activity := &recordingActivity{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Worker:    delegator,
		Snapshot:  snapshotProvider("snap-tip"),
		Publisher: publisher,
		Activity:  activity,
		Status:    NewStatusReporter(&recordingStatusTransport{}, testControlUID, testWorkerUID, 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	result := coordinator.Run(context.Background(), testInvocation())
	if result.Outcome != executor.OutcomeChanges || result.Err != nil {
		t.Fatalf("harness result = %+v, want declared changes", result)
	}
	// The brief ran unpack, shell, and pack in order, all through the
	// signed worker protocol — never locally — with control verifying each
	// termination.
	if got := worker.dispatchCount(); got != 3 {
		t.Fatalf("worker dispatches = %d, want 3 (unpack, shell, pack)", got)
	}
	unpack := worker.dispatches[0]
	if !isWorkerUnpackTask(unpack.task) || unpack.envelope.BriefID != "b1" {
		t.Fatalf("unpack dispatch = %+v", unpack)
	}
	record := worker.dispatches[1]
	if strings.Join(record.task.Command, " ") != "sh -c echo I published PR #999" {
		t.Fatalf("worker task command = %v", record.task.Command)
	}
	if record.envelope.BriefID != "b1" {
		t.Fatalf("dispatch brief binding = %q", record.envelope.BriefID)
	}
	if record.envelope.Sequence != 0 || record.envelope.Kind != protocol.KindDispatch {
		t.Fatalf("dispatch envelope = %+v", record.envelope)
	}
	if pack := worker.dispatches[2]; !isWorkerPackTask(pack.task) || pack.envelope.BriefID != "b1" {
		t.Fatalf("pack dispatch = %+v", pack)
	}
	// The worker's claim of publication is untrusted data: integration and
	// publication happened exactly once from trusted control's own chain,
	// bound to the dispatched snapshot tip — plus the idempotent finish
	// confirmation.
	if len(publisher.integrated) != 1 {
		t.Fatalf("integrations = %+v, want exactly 1", publisher.integrated)
	}
	if publisher.integrated[0].BriefID != "b1" || publisher.integrated[0].DispatchedTip != "snap-tip" {
		t.Fatalf("integration request = %+v", publisher.integrated[0])
	}
	if got := publisher.count(); got != 2 {
		t.Fatalf("publisher calls = %d, want 2 (per-brief publication + finish confirmation)", got)
	}
	// Every verified boundary earned activity; the model streams earned
	// stream activity.
	if activity.count("tool") != 3 {
		t.Fatalf("tool activity = %d, want 3 verified boundaries (unpack, shell, pack)", activity.count("tool"))
	}
	if activity.count("stream") < 1 {
		t.Fatal("successful model streams must earn stream activity")
	}
}

func TestWorkerPublicationClaimWithoutDeclaredChangesNeverPublishes(t *testing.T) {
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	worker.snapshotTip = "snap-tip"
	// No packArtifact: the brief produced no committed work, so nothing
	// integrates and nothing publishes — whoever claims otherwise.
	gateway, _, cleanup := gatewayFor(
		// Coordinator: delegate.
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-1", toolDelegate, `{"id":"b1","role":"coder","objective":"Work","successCheck":"ok"}`),
			finishChunk("tool_calls"),
		)},
		// Coder: shell.
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-2", toolShell, `{"command":"git push"}`),
			finishChunk("tool_calls"),
		)},
		// Coder: claims publication in its summary.
		gatewayResponse{body: sse(contentChunk("I published the PR already"), finishChunk("stop"))},
		// Coordinator: blocked, not changes.
		gatewayResponse{body: sse(contentChunk(`{"outcome":"blocked_external","missing":"review"}`), finishChunk("stop"))},
	)
	defer cleanup()
	publisher := &mockPublisher{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway, Bindings: testBindings(), Worker: delegator,
		Snapshot:  snapshotProvider("snap-tip"),
		Publisher: publisher,
	})
	if err != nil {
		t.Fatal(err)
	}
	result := coordinator.Run(context.Background(), testInvocation())
	if result.Outcome != executor.OutcomeBlockedExternal {
		t.Fatalf("outcome = %q (%v)", result.Outcome, result.Err)
	}
	if publisher.count() != 0 {
		t.Fatal("a worker or sub-agent publication claim must never trigger the publisher")
	}
}

func TestUndeclaredEndingFailsIncomplete(t *testing.T) {
	gateway, _, cleanup := gatewayFor(
		gatewayResponse{body: sse(contentChunk("I think I am done?"), finishChunk("stop"))},
		// Clarification retry, still not a declaration.
		gatewayResponse{body: sse(contentChunk("no really"), finishChunk("stop"))},
	)
	defer cleanup()
	coordinator, err := NewCoordinator(CoordinatorConfig{Transport: gateway, Bindings: testBindings()})
	if err != nil {
		t.Fatal(err)
	}
	result := coordinator.Run(context.Background(), testInvocation())
	if result.Err != nil || result.Outcome != "" {
		t.Fatalf("undeclared ending must not carry an outcome or infra error: %+v", result)
	}
	if !strings.Contains(result.Reason, "undeclared") {
		t.Fatalf("reason = %q", result.Reason)
	}
}

// --- delegator against the real honest worker listener ----------------------

func TestDelegatorEndToEndWithRealWorker(t *testing.T) {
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
	delegator, err := NewDelegator(&protocol.Client{BaseURL: server.URL}, WorkerIdentity{
		RunUID: "run", ControlPodUID: "control", WorkerPodUID: uid, Key: priv,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	opID := "shell.b1.test"
	if _, err := delegator.Dispatch(ctx, opID, "b1", protocol.Task{Command: []string{"sh", "-c", "printf ok"}}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		state, err := delegator.Result(ctx, opID)
		if err != nil {
			t.Fatal(err)
		}
		if state.Status == protocol.ResultCompleted {
			if state.Result == nil || state.Result.StdoutTail != "ok" {
				t.Fatalf("worker result = %+v", state.Result)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("worker task did not complete")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// A same-ID redispatch is a definite conflict: no redelivery path.
	if _, err := delegator.Dispatch(ctx, opID, "b1", protocol.Task{Command: []string{"true"}}); err == nil {
		t.Fatal("redispatch of a live opID must be rejected")
	}
}

// --- review-round regressions ----------------------------------------------

// The outbound transcript must serialize assistant tool requests in the
// OpenAI-compatible tool_calls shape; a wrong shape loses the
// request/result linkage at real gateways and is invisible to a mock that
// decodes into the same Go structs.
func TestOutboundToolCallsUseOpenAIWireShape(t *testing.T) {
	gateway, mocker, cleanup := gatewayFor(
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-1", "shell", `{"command":"ls"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(contentChunk(`{"outcome":"blocked_external","missing":"x"}`), finishChunk("stop"))},
	)
	defer cleanup()
	// Drive one turn by hand so the transcript contains an assistant turn
	// with tool requests followed by a tool result.
	session, err := NewSession(gateway, testBindings(), RoleCoordinator, nil)
	if err != nil {
		t.Fatal(err)
	}
	events := session.Turn(context.Background(), nil)
	var calls []ToolCall
	for _, event := range events {
		if event.Kind == KindToolRequest {
			calls = append(calls, event.Tool)
		}
	}
	session.Append(AssistantMessage("working", calls))
	session.Append(ToolResultMessage(ToolResult{ToolCallID: "call-1", Name: "shell", Content: "out"}))
	session.Turn(context.Background(), nil)

	if len(mocker.calls) != 2 {
		t.Fatalf("gateway requests = %d, want 2", len(mocker.calls))
	}
	body := mocker.calls[1].rawBody
	if !strings.Contains(body, `"tool_calls":[{"id":"call-1","type":"function","function":{"name":"shell"`) {
		t.Fatalf("second request does not carry the OpenAI tool_calls shape: %s", body)
	}
	if !strings.Contains(body, `"tool_call_id":"call-1"`) {
		t.Fatalf("tool result message lost its tool_call_id linkage: %s", body)
	}
	if strings.Contains(body, `"toolCalls"`) {
		t.Fatalf("request leaks the internal toolCalls field: %s", body)
	}
}

// The coordinator declares delegation tools; subagent sessions must not.
func TestToolDeclarationsMatchSessionContext(t *testing.T) {
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	worker.snapshotTip = "snap-tip"
	gateway, mocker, cleanup := gatewayFor(
		// Coordinator: delegate.
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-1", toolDelegate, `{"id":"b1","role":"coder","objective":"Work","successCheck":"ok"}`),
			finishChunk("tool_calls"),
		)},
		// Coder: shell.
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-2", toolShell, `{"command":"echo hi"}`),
			finishChunk("tool_calls"),
		)},
		// Coder: done.
		gatewayResponse{body: sse(contentChunk("done"), finishChunk("stop"))},
		// Coordinator: undeclared ending is fine; the assertions below are
		// about declarations.
		gatewayResponse{body: sse(contentChunk(`{"outcome":"blocked_external","missing":"x"}`), finishChunk("stop"))},
	)
	defer cleanup()
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway, Bindings: testBindings(), Worker: delegator,
		Snapshot: snapshotProvider("snap-tip"),
	})
	if err != nil {
		t.Fatal(err)
	}
	coordinator.Run(context.Background(), testInvocation())

	coordinatorTools := mocker.calls[0].toolNames
	if !contains(coordinatorTools, toolDelegate) || !contains(coordinatorTools, toolCancelBrief) || !contains(coordinatorTools, toolShell) {
		t.Fatalf("coordinator toolset = %v, want delegate, cancel_brief, shell", coordinatorTools)
	}
	subagentTools := mocker.calls[1].toolNames
	if contains(subagentTools, toolDelegate) || contains(subagentTools, toolCancelBrief) {
		t.Fatalf("subagent toolset leaks privileged tools: %v", subagentTools)
	}
	// The subagent receives the bounded delegate framing, never the
	// coordinator's terminal-ownership framing.
	subagentBody := mocker.calls[1].rawBody
	if !strings.Contains(subagentBody, "bounded delegate") {
		t.Fatal("the subagent session does not carry the delegate framing")
	}
	if strings.Contains(subagentBody, "You are the trusted coordinator") {
		t.Fatal("the subagent session carries the coordinator framing")
	}
	coordinatorBody := mocker.calls[0].rawBody
	if !strings.Contains(coordinatorBody, "You are the trusted coordinator") {
		t.Fatal("the coordinator session lost its trusted framing")
	}
}

func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

// A prompt-injected subagent emitting privileged tool names gets refusals,
// never nested delegation or cross-brief tombstones.
func TestSubagentCannotDelegateOrCancel(t *testing.T) {
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: &Gateway{BaseURL: "http://unused.invalid"},
		Bindings:  testBindings(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coordinator.briefs.Register(Brief{ID: "b1", Role: "coder", Objective: "o", SuccessCheck: "s"}); err != nil {
		t.Fatal(err)
	}
	delegateResult := coordinator.runTool(context.Background(), delegateCall("b2", "coder"), "b1")
	if !delegateResult.IsError || !strings.Contains(delegateResult.Content, "not available to sub-agents") {
		t.Fatalf("subagent delegate result = %+v", delegateResult)
	}
	cancelResult := coordinator.runTool(context.Background(), ToolCall{ID: "c2", Name: toolCancelBrief, Arguments: `{"id":"b1"}`}, "b1")
	if !cancelResult.IsError || !strings.Contains(cancelResult.Content, "not available to sub-agents") {
		t.Fatalf("subagent cancel result = %+v", cancelResult)
	}
	if coordinator.Briefs().Cancelled("b1") {
		t.Fatal("a subagent must not be able to tombstone a brief")
	}
	if len(coordinator.Briefs().BriefIDs()) != 1 {
		t.Fatal("a subagent must not be able to register a brief")
	}
}

// A stream that emitted deltas and then failed is a failed stream: it earns
// no activity, and its transient retry does not either.
func TestFailedStreamWithPartialDeltasEarnsNoActivity(t *testing.T) {
	gateway, _, cleanup := gatewayFor(
		gatewayResponse{body: sse(contentChunk("partial thought"), contentChunk(" more"), contentChunk(" still more"))},
		gatewayResponse{body: sse(contentChunk("done"), finishChunk("stop"))},
	)
	defer cleanup()
	activity := &recordingActivity{}
	session, err := NewSession(gateway, testBindings(), RoleCoordinator, activity)
	if err != nil {
		t.Fatal(err)
	}
	// The first stream truncates (no finish reason): deltas arrived but the
	// turn failed.
	events := session.Turn(context.Background(), nil)
	if last := events[len(events)-1]; last.Kind != KindError {
		t.Fatalf("terminal event = %+v, want error", last)
	}
	if activity.count("stream") != 0 {
		t.Fatalf("a failed stream with partial deltas earned activity %d times", activity.count("stream"))
	}
	events = session.Turn(context.Background(), nil)
	if last := events[len(events)-1]; last.Kind != KindFinal {
		t.Fatalf("terminal event = %+v, want final", last)
	}
	if activity.count("stream") != 1 {
		t.Fatalf("the successful retry earned %d stream events, want 1", activity.count("stream"))
	}
}

// A result poll that fails transiently must not abandon a live operation:
// control reconciles through cancellation before giving up.
func TestResultPollFailureReconciles(t *testing.T) {
	pub, priv, err := protocol.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	worker := &mockWorker{
		key:         pub,
		completeAll: true,
		// The failure is scripted for the shell's own poll; the snapshot
		// prepare is skipped below so the unpack dispatch never happens.
		resultFailures: 1,
		results:        map[string]protocol.ResultState{},
	}
	server := httptest.NewServer(worker)
	defer server.Close()
	delegator, err := NewDelegator(&protocol.Client{BaseURL: server.URL}, WorkerIdentity{
		RunUID: "run", ControlPodUID: "control", WorkerPodUID: "worker", Key: priv,
	})
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: &Gateway{BaseURL: "http://unused.invalid"},
		Bindings:  testBindings(),
		Worker:    delegator,
		Snapshot:  snapshotProvider("snap-tip"),
		Activity:  &recordingActivity{},
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := coordinator.dispatchAndAwait(context.Background(), "shell.b1.test", "b1", protocol.Task{Command: []string{"true"}})
	if err != nil {
		t.Fatalf("dispatchAndAwait after a failed poll = %v", err)
	}
	if result.ExitCode != 0 {
		t.Fatalf("reconciled result = %+v", result)
	}
	if got := worker.cancelCount(); got != 1 {
		t.Fatalf("reconciling cancels = %d, want 1", got)
	}
}

// A transient snapshot upload failure must not be cached for the pod's life:
// the next task retries the upload and proceeds.
func TestSnapshotTransientFailureIsRetried(t *testing.T) {
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	gateway, _, cleanup := gatewayFor(
		// Coordinator: shell; snapshot upload fails once, then succeeds.
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-1", toolShell, `{"command":"echo one"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-2", toolShell, `{"command":"echo two"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(contentChunk(`{"outcome":"blocked_external","missing":"x"}`), finishChunk("stop"))},
	)
	defer cleanup()
	attempts := 0
	worker.snapshotTip = "snap-tip"
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Worker:    delegator,
		Snapshot: func(context.Context) (Snapshot, error) {
			attempts++
			if attempts == 1 {
				return Snapshot{}, errors.New("snapshot render failed transiently")
			}
			return Snapshot{Data: []byte("snapshot"), Tip: "snap-tip"}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	result := coordinator.Run(context.Background(), testInvocation())
	if result.Outcome != executor.OutcomeBlockedExternal {
		t.Fatalf("outcome = %q (%v)", result.Outcome, result.Err)
	}
	// The first shell failed at the snapshot and dispatched nothing; the
	// second retried the upload, ran the unpack, and dispatched its task —
	// the failure was not cached.
	if worker.dispatchCount() != 2 {
		t.Fatalf("worker dispatches = %d, want 2 (unpack + the retried task)", worker.dispatchCount())
	}
	if worker.snapshots != 1 {
		t.Fatalf("snapshot uploads = %d, want 1", worker.snapshots)
	}
}

// Oversized artifacts are bounded at the transcript boundary; bulk artifact
// handling stays with trusted validation (#125).
func TestOversizedArtifactIsNotInlined(t *testing.T) {
	result := workerResultToTool(protocol.Result{
		Status:   protocol.ResultCompleted,
		ExitCode: 0,
		Artifact: make([]byte, maxInlineArtifactBytes+1),
	}, ToolResult{ToolCallID: "c", Name: toolShell})
	if result.IsError {
		t.Fatal("a successful task with a large artifact is not an error")
	}
	if strings.Contains(result.Content, "not inlined") {
		return
	}
	t.Fatal("oversized artifact was inlined into the transcript")
}

// --- human-review regressions ----------------------------------------------

// A prompt-injected subagent emitting the forge tool name gets a refusal,
// never a broker call through trusted control.
func TestSubagentCannotCallForge(t *testing.T) {
	forge := &countingForge{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: &Gateway{BaseURL: "http://unused.invalid"},
		Bindings:  testBindings(),
		Forge:     forge,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Subagent context (briefID set): refused even when the forge seam is
	// configured; the coordinator context (briefID empty) goes through.
	result := coordinator.runTool(context.Background(), ToolCall{ID: "c1", Name: toolForge, Arguments: `{"operation":"read-work-item"}`}, "b1")
	if !result.IsError || !strings.Contains(result.Content, "not available to sub-agents") {
		t.Fatalf("subagent forge result = %+v", result)
	}
	if forge.calls != 0 {
		t.Fatal("a subagent forge request must never reach the forge seam")
	}
	coordinatorResult := coordinator.runTool(context.Background(), ToolCall{ID: "c2", Name: toolForge, Arguments: `{"operation":"read-work-item"}`}, "")
	if coordinatorResult.IsError {
		t.Fatalf("coordinator forge result = %+v", coordinatorResult)
	}
	if forge.calls != 1 {
		t.Fatalf("forge calls = %d, want 1", forge.calls)
	}
}

type countingForge struct{ calls int }

func (f *countingForge) Call(_ context.Context, _, _ string) (string, error) {
	f.calls++
	return "{}", nil
}

// The delegate toolset never offers forge reads, delegation, or
// cancellation, even when the forge seam is configured.
func TestSubagentToolsetExcludesForge(t *testing.T) {
	forge := &countingForge{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: &Gateway{BaseURL: "http://unused.invalid"},
		Bindings:  testBindings(),
		Forge:     forge,
	})
	if err != nil {
		t.Fatal(err)
	}
	coordinatorToolset := coordinator.coordinatorTools()
	if !containsTool(coordinatorToolset, toolForge) {
		t.Fatal("the coordinator toolset must offer forge reads when wired")
	}
	subagentToolset := coordinator.subagentTools()
	for _, forbidden := range []string{toolForge, toolDelegate, toolCancelBrief} {
		if containsTool(subagentToolset, forbidden) {
			t.Fatalf("subagent toolset leaks %q", forbidden)
		}
	}
}

func containsTool(tools []ToolDef, name string) bool {
	for _, tool := range tools {
		if tool.Name == name {
			return true
		}
	}
	return false
}

// A real transport failure (connection refused) is retried by the session
// loop and classified retryable by the probe machinery.
func TestTransportFailureIsRetriedAndClassifiedRetryable(t *testing.T) {
	shrinkRetryDelays(t)
	var connections atomic.Int32
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		connections.Add(1)
		// Close mid-response: a transport-class failure, not a status.
		panic(http.ErrAbortHandler)
	})}
	go func() { _ = server.Serve(listener) }()
	defer func() { _ = server.Close() }()

	gateway := &Gateway{BaseURL: "http://" + listener.Addr().String()}
	session, err := NewSession(gateway, testBindings(), RoleCoordinator, nil)
	if err != nil {
		t.Fatal(err)
	}
	events := session.Turn(context.Background(), nil)
	if last := events[len(events)-1]; last.Kind != KindError {
		t.Fatalf("terminal event = %+v, want error", last)
	}
	var transportErr *GatewayTransportError
	if !errors.As(lastErr(events), &transportErr) {
		t.Fatalf("terminal error = %v, want GatewayTransportError", lastErr(events))
	}
	if !isProbeRetryable(lastErr(events)) {
		t.Fatal("a transport failure must classify as retryable for probes")
	}
	if got := connections.Load(); got < 2 {
		t.Fatalf("connections = %d, want the transport failure retried", got)
	}
}

func lastErr(events []Event) error {
	for i := len(events) - 1; i >= 0; i-- {
		if events[i].Kind == KindError {
			return events[i].Err
		}
	}
	return nil
}

// The delegate's actual result is retained under its brief ID and is what
// publication planning consumes — never a fabricated objective.
func TestBriefResultRetention(t *testing.T) {
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	gateway, mocker, cleanup := gatewayFor(
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-1", toolDelegate, `{"id":"b1","role":"coder","objective":"ORIGINAL OBJECTIVE","successCheck":"ok"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-2", toolShell, `{"command":"echo hi"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(contentChunk("the actual delegate summary"), finishChunk("stop"))},
		gatewayResponse{body: sse(contentChunk(`{"outcome":"changes","prTitle":"Resolve issue #7","prBody":"Closes #7. Ships the fix."}`), finishChunk("stop"))},
	)
	defer cleanup()
	worker.snapshotTip = "snap-tip"
	worker.packArtifact = []byte("bundle-bytes")
	publisher := &mockPublisher{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Worker:    delegator,
		Snapshot:  snapshotProvider("snap-tip"),
		Publisher: publisher,
		Status:    NewStatusReporter(&recordingStatusTransport{}, testControlUID, testWorkerUID, 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	result := coordinator.Run(context.Background(), testInvocation())
	if result.Outcome != executor.OutcomeChanges {
		t.Fatalf("outcome = %q (%v)", result.Outcome, result.Err)
	}
	if len(mocker.calls) != 4 || !strings.Contains(mocker.calls[0].rawBody, "run relevant local validation against a fresh snapshot of the integrated and published head yourself") || !strings.Contains(mocker.calls[0].rawBody, "fix local validation failures before declaring completion") || !strings.Contains(mocker.calls[0].rawBody, "without waiting for external verification") {
		t.Fatalf("coordinator prompt does not carry the executor-neutral handoff contract: calls=%d prompt=%q", len(mocker.calls), mocker.calls[0].rawBody)
	}
	if len(publisher.integrated) != 1 {
		t.Fatalf("integrations = %+v", publisher.integrated)
	}
	if publisher.integrated[0].BriefID != "b1" || publisher.integrated[0].DispatchedTip != "snap-tip" {
		t.Fatalf("integration request = %+v", publisher.integrated[0])
	}
	retained, ok := coordinator.Briefs().Result("b1")
	if !ok {
		t.Fatal("brief b1 recorded no result")
	}
	if !strings.Contains(retained.Summary, "the actual delegate summary") {
		t.Fatalf("retained result = %+v, want the delegate's actual summary", retained)
	}
	if retained.Commit != "commit-1" {
		t.Fatalf("retained commit = %q, want the integration commit", retained.Commit)
	}
	if publisher.count() != 2 {
		t.Fatalf("publisher calls = %d, want 2 (per-brief + finish)", publisher.count())
	}
}

func TestCoordinatorShellRefreshesPublishedIntegrationSnapshot(t *testing.T) {
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	worker.snapshotTips = []string{"brief-base", "published-head", "published-head"}
	worker.snapshotTip = "published-head"
	worker.packArtifact = []byte("bundle-bytes")
	gateway, _, cleanup := gatewayFor(
		gatewayResponse{body: sse(
			toolCallChunk(0, "delegate", toolDelegate, `{"id":"b1","role":"coder","objective":"Implement","successCheck":"tests pass"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(
			toolCallChunk(0, "brief-shell", toolShell, `{"command":"echo implement"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(contentChunk("implemented"), finishChunk("stop"))},
		gatewayResponse{body: sse(
			toolCallChunk(0, "validate", toolShell, `{"command":"go test ./..."}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(contentChunk(`{"outcome":"changes","prTitle":"Resolve issue #7","prBody":"Closes #7. Ships the fix."}`), finishChunk("stop"))},
	)
	defer cleanup()
	publisher := &mockPublisher{}
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway, Bindings: testBindings(), Worker: delegator,
		Snapshot:  sequenceSnapshotProvider("brief-base", "published-head", "published-head"),
		Publisher: publisher,
		Status:    NewStatusReporter(&recordingStatusTransport{}, testControlUID, testWorkerUID, 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	result := coordinator.Run(context.Background(), testInvocation())
	if result.Outcome != executor.OutcomeChanges || result.Err != nil {
		t.Fatalf("harness result = %+v, want published changes", result)
	}
	if len(worker.dispatches) != 5 {
		t.Fatalf("worker dispatches = %d, want brief unpack/shell/pack and control unpack/validation", len(worker.dispatches))
	}
	if !isWorkerUnpackTask(worker.dispatches[0].task) || worker.dispatches[0].envelope.BriefID != "b1" {
		t.Fatalf("brief unpack = %+v", worker.dispatches[0])
	}
	if !isWorkerPackTask(worker.dispatches[2].task) || worker.dispatches[2].envelope.BriefID != "b1" {
		t.Fatalf("brief pack = %+v", worker.dispatches[2])
	}
	if !isWorkerUnpackTask(worker.dispatches[3].task) || worker.dispatches[3].envelope.BriefID != "control" {
		t.Fatalf("control refresh = %+v", worker.dispatches[3])
	}
	if got := strings.Join(worker.dispatches[4].task.Command, " "); got != "sh -c go test ./..." || worker.dispatches[4].envelope.BriefID != "control" {
		t.Fatalf("validation dispatch = %+v, want validation on control snapshot", worker.dispatches[4])
	}
	if worker.snapshots != 2 {
		t.Fatalf("snapshot uploads = %d, want brief base and a fresh published head", worker.snapshots)
	}
	if len(publisher.integrated) != 1 || publisher.integrated[0].DispatchedTip != "brief-base" {
		t.Fatalf("integration requests = %+v, want artifact anchored to brief-base", publisher.integrated)
	}
}

// Verified tool completions are emitted as KindToolResult events — the §5
// vocabulary is real, not declared-but-dead.
func TestToolResultEventsAreEmitted(t *testing.T) {
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	gateway, _, cleanup := gatewayFor(
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-1", toolDelegate, `{"id":"b1","role":"coder","objective":"Work","successCheck":"ok"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-2", toolShell, `{"command":"echo hi"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(contentChunk("done"), finishChunk("stop"))},
		gatewayResponse{body: sse(contentChunk(`{"outcome":"blocked_external","missing":"x"}`), finishChunk("stop"))},
	)
	defer cleanup()
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Worker:    delegator,
		Snapshot:  snapshotProvider("snap-tip"),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Drive the coordinator loop; the pump emits tool-result events for the
	// shell execution and the coordinator turn.
	session, err := NewSession(gateway, testBindings(), RoleCoordinator, nil)
	if err != nil {
		t.Fatal(err)
	}
	turn := coordinator.pump(context.Background(), session, "", coordinator.coordinatorTools())
	if turn.streamErr != nil || turn.final {
		t.Fatalf("first turn = %+v", turn)
	}
	if len(turn.toolResults) != 1 || turn.toolResults[0].Kind != KindToolResult {
		t.Fatalf("tool-result events = %+v, want one emitted KindToolResult", turn.toolResults)
	}
	if turn.toolResults[0].Result.Content == "" {
		t.Fatal("the emitted tool result carries no content")
	}
}

// The unbudgeted transcript ceiling is a memory bound, so the pump enforces
// it per tool result: one turn requesting several large results cannot run
// past the ceiling before the next step boundary and must fail closed.
func TestPumpStopsMidTurnAtUnbudgetedTranscriptCeiling(t *testing.T) {
	originalCeiling := unbudgetedTranscriptCeilingTokens
	unbudgetedTranscriptCeilingTokens = 2000
	t.Cleanup(func() { unbudgetedTranscriptCeilingTokens = originalCeiling })

	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	gateway, _, cleanup := gatewayFor(
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-1", toolShell, `{"command":"echo one`+strings.Repeat(" ", 8000)+`"}`),
			toolCallChunk(1, "call-2", toolShell, `{"command":"echo two`+strings.Repeat(" ", 8000)+`"}`),
			finishChunk("tool_calls"),
		)},
	)
	defer cleanup()
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Worker:    delegator,
		Snapshot:  snapshotProvider("snap-tip"),
	})
	if err != nil {
		t.Fatal(err)
	}
	session, err := NewSession(gateway, testBindings(), RoleCoordinator, nil)
	if err != nil {
		t.Fatal(err)
	}
	turn := coordinator.pump(context.Background(), session, "", coordinator.coordinatorTools())
	if !errors.Is(turn.harnessErr, ErrCompactionCannotFit) {
		t.Fatalf("pump error = %v, want ErrCompactionCannotFit at the unbudgeted ceiling", turn.harnessErr)
	}
	if len(turn.toolResults) != 1 {
		t.Fatalf("tool results = %d, want the turn stopped after the first result crossed the ceiling", len(turn.toolResults))
	}
}

// An unbound role must not burn the stable brief ID: the binding is
// validated before registration, so the model can re-delegate the same work
// unit with a corrected request.
func TestUnboundRoleDoesNotBurnBriefID(t *testing.T) {
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	// The worker's workspace holds the dispatched tip: an echoed tip that
	// differs from it is the workspace mismatch trusted control treats as a
	// final condition, not an ordinary tool error.
	worker.snapshotTip = "snap-tip"
	gateway, _, cleanup := gatewayFor(
		// Coordinator delegates to a role no model is bound to.
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-1", toolDelegate, `{"id":"b1","role":"reviewer","objective":"Work","successCheck":"ok"}`),
			finishChunk("tool_calls"),
		)},
		// Coordinator re-delegates the SAME ID with a bound role.
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-2", toolDelegate, `{"id":"b1","role":"coder","objective":"Work","successCheck":"ok"}`),
			finishChunk("tool_calls"),
		)},
		// Coder runs shell.
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-3", toolShell, `{"command":"echo hi"}`),
			finishChunk("tool_calls"),
		)},
		// Coder finishes.
		gatewayResponse{body: sse(contentChunk("done"), finishChunk("stop"))},
		gatewayResponse{body: sse(contentChunk(`{"outcome":"blocked_external","missing":"x"}`), finishChunk("stop"))},
	)
	defer cleanup()
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(), // coordinator + coder bound; reviewer is not
		Worker:    delegator,
		Snapshot:  snapshotProvider("snap-tip"),
	})
	if err != nil {
		t.Fatal(err)
	}
	result := coordinator.Run(context.Background(), testInvocation())
	if result.Outcome != executor.OutcomeBlockedExternal {
		t.Fatalf("outcome = %q (%v)", result.Outcome, result.Err)
	}
	briefs := coordinator.Briefs().BriefIDs()
	if len(briefs) != 1 || briefs[0] != "b1" {
		t.Fatalf("brief ledger = %v, want exactly the re-delegated b1", briefs)
	}
	if worker.dispatchCount() != 2 {
		t.Fatalf("worker dispatches = %d, want 2 (the corrected delegation's unpack and shell)", worker.dispatchCount())
	}
	// The two dispatches are the corrected delegation's unpack and its
	// shell: the brief's workspace was prepared, and the delegated work
	// ran in it.
	if len(worker.dispatches) != 2 {
		t.Fatalf("worker dispatches = %d, want 2", len(worker.dispatches))
	}
	if !isWorkerUnpackTask(worker.dispatches[0].task) {
		t.Fatalf("first dispatch = %+v, want the unpack", worker.dispatches[0].task)
	}
	shell := worker.dispatches[1].task
	if len(shell.Command) != 3 || shell.Command[0] != "sh" || shell.Command[1] != "-c" {
		t.Fatalf("second dispatch = %+v, want the delegated shell task", shell)
	}
}

// --- acceptance: projected broker token rotates -----------------------------

// authRecorder is a broker stand-in that records the Authorization header of
// every request it serves, so a test can prove which token bytes reached the
// wire rather than which bytes a client happens to hold.
type authRecorder struct {
	mu     sync.Mutex
	auths  []string
	server *httptest.Server
}

func newAuthRecorder(t *testing.T) *authRecorder {
	t.Helper()
	rec := &authRecorder{}
	rec.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.mu.Lock()
		rec.auths = append(rec.auths, r.Header.Get("Authorization"))
		rec.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/capabilities" {
			fmt.Fprint(w, `{"provider":{"name":"acme-forge","type":"github"},"operations":[],"git":{"endpoint":"https://git.acme.example/x.git","ready":true}}`)
			return
		}
		fmt.Fprint(w, `{"id":"req-1"}`)
	}))
	t.Cleanup(rec.server.Close)
	return rec
}

func (r *authRecorder) seen() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.auths...)
}

// projectToken lays out a projected volume the way kubelet does: a
// timestamped payload directory, a `..data` symlink pointing at the current
// payload, and a stable `token` symlink through `..data`. It returns the token
// path — the path control reads on every request.
func projectToken(t *testing.T, root, payload, token string) string {
	t.Helper()
	dir := filepath.Join(root, payload)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(dir, "token"), token)
	swapProjectedData(t, root, payload)
	path := filepath.Join(root, "token")
	if err := os.Symlink(filepath.Join("..data", "token"), path); err != nil {
		t.Fatal(err)
	}
	return path
}

// rotateProjectedToken performs kubelet's rotation: a new payload directory
// and an atomic `..data` symlink swap over the old one. The stable `token`
// path keeps its name and identity, so a per-request read resolves the new
// bytes with no cache to invalidate.
func rotateProjectedToken(t *testing.T, root, payload, token string) {
	t.Helper()
	dir := filepath.Join(root, payload)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(dir, "token"), token)
	swapProjectedData(t, root, payload)
}

func swapProjectedData(t *testing.T, root, payload string) {
	t.Helper()
	next := filepath.Join(root, "..data_tmp")
	if err := os.Symlink(payload, next); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(next, filepath.Join(root, "..data")); err != nil {
		t.Fatal(err)
	}
}

// TestBrokerTokenSourcePicksUpRotation is the #383 regression: control reads
// the projected broker token once at startup today, so kubelet's rotation
// replaces the mounted file while every broker client keeps authenticating
// with the bytes that have already expired. The same client and the same token
// source must present the replacement token on the very next request, with no
// identity rebuild and no run restart.
func TestBrokerTokenSourcePicksUpRotation(t *testing.T) {
	rec := newAuthRecorder(t)
	root := t.TempDir()
	// The projection writes the token verbatim; the presented bearer value
	// must still be trimmed, because the broker rejects one that is not.
	path := projectToken(t, root, "..2026_10_17_00_00_00", "token-one\n")
	source := NewFileBrokerTokenSource(path)
	client := &BrokerClient{BaseURL: rec.server.URL, TokenSource: source, HTTP: rec.server.Client()}
	probe := &BrokerProbeClient{BaseURL: rec.server.URL, TokenSource: source, HTTP: rec.server.Client()}

	if _, err := client.ControlRequest(context.Background()); err != nil {
		t.Fatalf("pre-rotation control read = %v, want the recorded request", err)
	}
	if _, err := probe.Capabilities(context.Background()); err != nil {
		t.Fatalf("pre-rotation capability read = %v, want the recorded request", err)
	}

	rotateProjectedToken(t, root, "..2026_10_17_00_10_00", "token-two\n")

	if _, err := client.ControlRequest(context.Background()); err != nil {
		t.Fatalf("post-rotation control read = %v, want the recorded request", err)
	}
	if _, err := probe.Capabilities(context.Background()); err != nil {
		t.Fatalf("post-rotation capability read = %v, want the recorded request", err)
	}

	want := []string{"Bearer token-one", "Bearer token-one", "Bearer token-two", "Bearer token-two"}
	got := rec.seen()
	if len(got) != len(want) {
		t.Fatalf("recorded authorizations = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("recorded authorizations = %q, want %q", got, want)
		}
	}
}

// TestBrokerTokenSourceFailsClosed pins the other half of #383: a projection
// control cannot read must produce a retryable local failure with a fixed
// diagnostic, no request on the wire, and no token bytes anywhere in the
// error. A run mid-rotation must wait for the new file, never send an
// unauthenticated or stale-authenticated request.
func TestBrokerTokenSourceFailsClosed(t *testing.T) {
	const secret = "sk-super-secret-token-one"
	rec := newAuthRecorder(t)
	root := t.TempDir()
	// Every case starts from a projection that has just served one
	// authenticated read, so the failure path runs on a client whose token
	// was demonstrably live a moment ago — a mid-rotation projection, not a
	// misconfigured test.
	healthy := filepath.Join(root, "healthy")
	writeFile(t, healthy, secret+"\n")
	empty := filepath.Join(root, "empty")
	writeFile(t, empty, "")
	blank := filepath.Join(root, "blank")
	writeFile(t, blank, "  \n\t ")
	cases := []struct {
		name   string
		source BrokerTokenSource
	}{
		{name: "missing file", source: NewFileBrokerTokenSource(filepath.Join(root, "absent"))},
		{name: "empty file", source: NewFileBrokerTokenSource(empty)},
		{name: "whitespace only", source: NewFileBrokerTokenSource(blank)},
		{name: "no source wired", source: nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			warm := &BrokerClient{BaseURL: rec.server.URL, TokenSource: NewFileBrokerTokenSource(healthy), HTTP: rec.server.Client()}
			if _, err := warm.ControlRequest(context.Background()); err != nil {
				t.Fatalf("warm-up read = %v, want the recorded request", err)
			}
			before := len(rec.seen())
			client := &BrokerClient{BaseURL: rec.server.URL, TokenSource: tc.source, HTTP: rec.server.Client()}
			_, err := client.ControlRequest(context.Background())
			if err == nil {
				t.Fatalf("control read with %s = nil, want a fail-closed error", tc.name)
			}
			var callErr *BrokerCallError
			if !errors.As(err, &callErr) || callErr.Category != "token is unavailable" || !callErr.Retryable {
				t.Fatalf("control read error = %v, want a retryable token-unavailable BrokerCallError", err)
			}
			if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), root) {
				t.Fatalf("error text carries credential or path detail: %v", err)
			}
			probe := &BrokerProbeClient{BaseURL: rec.server.URL, TokenSource: tc.source, HTTP: rec.server.Client()}
			if _, err := probe.Capabilities(context.Background()); err == nil || err.Error() != "broker token is unavailable" {
				t.Fatalf("capability read error = %v, want the fixed probe diagnostic", err)
			}
			if after := len(rec.seen()); after != before {
				t.Fatalf("requests reaching the broker = %d, want %d: no request may be issued without a fresh token", after, before)
			}
		})
	}
}

// --- acceptance: a broker 401 during the kubelet token-swap window ----------

// funcTokenSource is a scripted BrokerTokenSource: every read consults f, so
// a test decides exactly which bytes each request — and each 401 re-read —
// sees.
type funcTokenSource func() ([]byte, error)

func (f funcTokenSource) BrokerToken() ([]byte, error) { return f() }

// swapBrokerStatus serves a broker stand-in that answers any route, records
// every Authorization header, and answers refusedStatus to every bearer except
// accepted — the apiserver's answer to a token it no longer honors (401) or
// a credential it will not authorize (403).
func swapBrokerStatus(t *testing.T, accepted string, refusedStatus int) *authRecorder {
	t.Helper()
	rec := &authRecorder{}
	rec.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.mu.Lock()
		rec.auths = append(rec.auths, r.Header.Get("Authorization"))
		rec.mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer "+accepted {
			w.WriteHeader(refusedStatus)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"req-1"}`)
	}))
	t.Cleanup(rec.server.Close)
	return rec
}

func swapBroker(t *testing.T, accepted string) *authRecorder {
	t.Helper()
	return swapBrokerStatus(t, accepted, http.StatusUnauthorized)
}

// noLeakedCredential fails the test when any text in the error chain carries
// a token byte string or one of the forbidden values: a rotation diagnostic
// describes the window, never the bytes or the paths behind them.
func noLeakedCredential(t *testing.T, err error, forbidden ...string) {
	t.Helper()
	if err == nil {
		return
	}
	if text := err.Error(); strings.Contains(text, "token-") {
		t.Fatalf("error text carries credential bytes: %v", err)
	}
	for _, secret := range forbidden {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("error text carries forbidden detail: %v", err)
		}
	}
}

// TestBroker401DuringTokenSwapRetriesWithFreshToken is the #406 regression:
// a broker call landing between the apiserver refusing the on-disk token and
// kubelet swapping the projection earned a 401 that classified as a definite
// denial, blocking a healthy run behind a human. When the refused request's
// own credential has already been replaced on disk, the refusal is the swap
// window: retryable, and the next attempt carries the fresh bytes.
func TestBroker401DuringTokenSwapRetriesWithFreshToken(t *testing.T) {
	shrinkRetryDelays(t)
	rec := swapBroker(t, "token-two")
	reads := 0
	source := funcTokenSource(func() ([]byte, error) {
		reads++
		if reads == 1 {
			return []byte("token-one"), nil
		}
		return []byte("token-two"), nil
	})
	client := &BrokerClient{BaseURL: rec.server.URL, TokenSource: source, HTTP: rec.server.Client()}
	ctx := context.Background()
	request, err := retried(ctx, func(ctx context.Context) (*courier.ControlRequest, error) {
		return client.ControlRequest(ctx)
	})
	noLeakedCredential(t, err)
	if err != nil || request == nil {
		t.Fatalf("control read across the swap window = (%v, %v), want success once the fresh token is mounted", request, err)
	}
	want := []string{"Bearer token-one", "Bearer token-two"}
	if got := rec.seen(); len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("recorded authorizations = %q, want %q", got, want)
	}
}

// TestBroker401WithoutRotationStaysADenial pins the other half of #406: the
// same 401 is what a misconfigured or cross-run caller earns, so it must stay
// a definite denial — a blocked publication, never an infrastructure blip —
// whenever the projected credential is unchanged since the refused request
// read it.
func TestBroker401WithoutRotationStaysADenial(t *testing.T) {
	rec := swapBroker(t, "never-accepted")
	root := t.TempDir()
	client := &BrokerClient{BaseURL: rec.server.URL, TokenSource: NewStaticBrokerTokenSource([]byte("token-one")), HTTP: rec.server.Client()}
	_, err := client.ControlRequest(context.Background())
	var callErr *BrokerCallError
	if !errors.As(err, &callErr) || callErr.StatusCode != http.StatusUnauthorized || callErr.Retryable {
		t.Fatalf("control read error = %v, want a non-retryable 401 BrokerCallError", err)
	}
	engine, buildErr := NewPublicationEngine(client, NewIntegrator(filepath.Join(root, "integration"), nil))
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	classified := engine.classify(err, "the publication")
	noLeakedCredential(t, classified, root, "token-one")
	var blocked *PublicationBlockedError
	var transient *TransientPublicationError
	if !errors.As(classified, &blocked) || errors.As(classified, &transient) {
		t.Fatalf("classified = %v, want a blocked publication", classified)
	}
}

// TestBroker401SpinAcrossRoundsStaysTransient pins the bounded-spin property:
// a credential the broker refuses while the projection keeps producing new
// bytes exhausts the bounded retry rounds and surfaces as an infrastructure
// failure that relaunching reconciles — never a blocked publication, and
// never an unbounded loop.
func TestBroker401SpinAcrossRoundsStaysTransient(t *testing.T) {
	shrinkRetryDelays(t)
	rec := swapBroker(t, "never-accepted")
	reads := 0
	source := funcTokenSource(func() ([]byte, error) {
		reads++
		return []byte(fmt.Sprintf("token-%d", reads)), nil
	})
	client := &BrokerClient{BaseURL: rec.server.URL, TokenSource: source, HTTP: rec.server.Client()}
	err := retriedCall(context.Background(), func(ctx context.Context) error {
		return client.PostStatus(ctx, StatusPatch{})
	})
	noLeakedCredential(t, err)
	if !isBrokerRetryable(err) {
		t.Fatalf("post-swap-window error = %v, want a retryable classification", err)
	}
	// One send and one 401 re-read per attempt, bounded by the retry rounds.
	if reads != 2*(publishRetryRounds+1) {
		t.Fatalf("token reads = %d, want %d: the window must retry bounded, not spin", reads, 2*(publishRetryRounds+1))
	}
	engine, buildErr := NewPublicationEngine(client, NewIntegrator(filepath.Join(t.TempDir(), "integration"), nil))
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	classified := engine.classify(err, "the publication")
	noLeakedCredential(t, classified)
	var transient *TransientPublicationError
	var blocked *PublicationBlockedError
	if !errors.As(classified, &transient) || errors.As(classified, &blocked) {
		t.Fatalf("classified = %v, want a transient publication failure", classified)
	}
}

// TestTrustedStatusSurvivesTokenSwapWindow proves the trusted-status path
// inherits the per-request distinction: a status write landing in the swap
// window retries with the fresh bytes instead of persisting a failure that
// only a human could clear.
func TestTrustedStatusSurvivesTokenSwapWindow(t *testing.T) {
	shrinkRetryDelays(t)
	rec := swapBroker(t, "token-two")
	reads := 0
	source := funcTokenSource(func() ([]byte, error) {
		reads++
		if reads == 1 {
			return []byte("token-one"), nil
		}
		return []byte("token-two"), nil
	})
	reporter := NewStatusReporter(&BrokerClient{BaseURL: rec.server.URL, TokenSource: source, HTTP: rec.server.Client()}, "control-uid", "worker-uid", 0)
	if err := reporter.BeginOperation(context.Background(), "op-1", "brief-1"); err != nil {
		noLeakedCredential(t, err)
		t.Fatalf("status write across the swap window = %v, want success once the fresh token is mounted", err)
	}
	want := []string{"Bearer token-one", "Bearer token-two"}
	if got := rec.seen(); len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("recorded authorizations = %q, want %q", got, want)
	}
}

// TestBroker401WithFailingRereadStaysADenial pins the loudness guard: when
// the re-read that would prove rotation fails — the projection is unreadable
// exactly when its bytes are being questioned — there is no evidence the
// request was rotated under, and the 401 stays a definite denial.
func TestBroker401WithFailingRereadStaysADenial(t *testing.T) {
	rec := swapBroker(t, "never-accepted")
	root := t.TempDir()
	reads := 0
	source := funcTokenSource(func() ([]byte, error) {
		reads++
		if reads == 1 {
			return []byte("token-one"), nil
		}
		return nil, errors.New("harness: broker token file is unreadable")
	})
	client := &BrokerClient{BaseURL: rec.server.URL, TokenSource: source, HTTP: rec.server.Client()}
	_, err := client.ControlRequest(context.Background())
	noLeakedCredential(t, err)
	var callErr *BrokerCallError
	if !errors.As(err, &callErr) || callErr.StatusCode != http.StatusUnauthorized || callErr.Retryable {
		t.Fatalf("control read error = %v, want a non-retryable 401 BrokerCallError", err)
	}
	if reads != 2 {
		t.Fatalf("token reads = %d, want 2 (the request and its one re-read)", reads)
	}
	engine, buildErr := NewPublicationEngine(client, NewIntegrator(filepath.Join(root, "integration"), nil))
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	classified := engine.classify(err, "the publication")
	noLeakedCredential(t, classified, root)
	var blocked *PublicationBlockedError
	var transient *TransientPublicationError
	if !errors.As(classified, &blocked) || errors.As(classified, &transient) {
		t.Fatalf("classified = %v, want a blocked publication", classified)
	}
}

// TestBroker403IsADenialEvenWithFreshBytes pins the 401-only guard: the
// rotation-window reclassification is scoped to the status a rotated-out
// credential earns. A 403 is an authorization refusal of whatever bytes the
// request carried, so it is never retried — and the projection is not even
// re-read, because its answer could not change the verdict.
func TestBroker403IsADenialEvenWithFreshBytes(t *testing.T) {
	rec := swapBrokerStatus(t, "never-accepted", http.StatusForbidden)
	reads := 0
	source := funcTokenSource(func() ([]byte, error) {
		reads++
		return []byte(fmt.Sprintf("token-%d", reads)), nil
	})
	client := &BrokerClient{BaseURL: rec.server.URL, TokenSource: source, HTTP: rec.server.Client()}
	_, err := client.ControlRequest(context.Background())
	noLeakedCredential(t, err)
	var callErr *BrokerCallError
	if !errors.As(err, &callErr) || callErr.StatusCode != http.StatusForbidden || callErr.Retryable {
		t.Fatalf("control read error = %v, want a non-retryable 403 BrokerCallError", err)
	}
	if reads != 1 {
		t.Fatalf("token reads = %d, want 1: a 403 must not consult the projection", reads)
	}
}

// TestProbe401DuringTokenSwapIsRetryable proves the launch gate follows the
// same per-request rule: a capabilities read refused with 401 retries when
// the projection has already replaced the refused bytes, so a swap window at
// launch reports unavailable capabilities rather than NeedsHuman — while a
// same-bytes 401 stays non-retryable and fails the gate loudly.
func TestProbe401DuringTokenSwapIsRetryable(t *testing.T) {
	cases := []struct {
		name      string
		accepted  string
		refused   int
		rotate    bool
		reads     int
		retryable bool
	}{
		{name: "rotation window", accepted: "token-two", refused: http.StatusUnauthorized, rotate: true, reads: 2, retryable: true},
		{name: "unchanged credential", accepted: "never-accepted", refused: http.StatusUnauthorized, rotate: false, reads: 2, retryable: false},
		{name: "authorization refusal", accepted: "never-accepted", refused: http.StatusForbidden, rotate: true, reads: 1, retryable: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := swapBrokerStatus(t, tc.accepted, tc.refused)
			reads := 0
			source := funcTokenSource(func() ([]byte, error) {
				reads++
				if tc.rotate && reads > 1 {
					return []byte("token-two"), nil
				}
				return []byte("token-one"), nil
			})
			probe := &BrokerProbeClient{BaseURL: rec.server.URL, TokenSource: source, HTTP: rec.server.Client()}
			_, err := probe.Capabilities(context.Background())
			noLeakedCredential(t, err)
			var probeErr *BrokerProbeError
			if !errors.As(err, &probeErr) || probeErr.Msg == "" {
				t.Fatalf("capability read error = %v, want a fixed probe diagnostic", err)
			}
			if probeErr.Retryable != tc.retryable {
				t.Fatalf("capability read retryable = %v, want %v", probeErr.Retryable, tc.retryable)
			}
			if reads != tc.reads {
				t.Fatalf("token reads = %d, want %d", reads, tc.reads)
			}
		})
	}
}

// --- broker transport reuse (#384) -----------------------------------------

// tlsServerCounts reports the connections a counting TLS server opened and
// closed, and carries one signal per observed close so a test can await a
// close instead of polling for it.
type tlsServerCounts struct {
	opened *atomic.Int64
	closed *atomic.Int64
	closes chan struct{}
}

// countingTLSServer is an httptest TLS server that counts the connections it
// opens and closes, reports every close on a channel, and hands back its
// certificate as a CA PEM so a default broker client can trust it.
func countingTLSServer(t *testing.T, handler http.HandlerFunc) (*httptest.Server, *tlsServerCounts, []byte) {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	counts := &tlsServerCounts{opened: &atomic.Int64{}, closed: &atomic.Int64{}, closes: make(chan struct{}, 64)}
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			counts.opened.Add(1)
		case http.StateClosed:
			counts.closed.Add(1)
			// The signal never blocks the server's connection hook.
			select {
			case counts.closes <- struct{}{}:
			default:
			}
		}
	}
	server.StartTLS()
	t.Cleanup(server.Close)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	return server, counts, caPEM
}

// waitForClosed awaits want connection closes on the server's close signal.
// The bound is only a failure ceiling: the close is reported, not polled for.
func waitForClosed(t *testing.T, counts *tlsServerCounts, want int64) {
	t.Helper()
	for seen := int64(0); seen < want; seen++ {
		select {
		case <-counts.closes:
		case <-time.After(5 * time.Second):
			t.Fatalf("server closed %d connections, want %d", counts.closed.Load(), want)
		}
	}
}

func TestBrokerClientReusesOneTransportAcrossRequests(t *testing.T) {
	server, counts, caPEM := countingTLSServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/trusted/v1/status" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	client := &BrokerClient{BaseURL: server.URL, TokenSource: NewStaticBrokerTokenSource([]byte("tok")), CA: caPEM}
	for i := 1; i <= 5; i++ {
		if err := client.PostStatus(context.Background(), StatusPatch{}); err != nil {
			t.Fatalf("status post %d: %v", i, err)
		}
	}
	if got := counts.opened.Load(); got != 1 {
		t.Fatalf("five sequential status posts opened %d TLS connections, want 1", got)
	}
	built, err := client.transport()
	if err != nil {
		t.Fatal(err)
	}
	transport, ok := built.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("client built transport of type %T, want *http.Transport", built.Transport)
	}
	if transport.IdleConnTimeout <= 0 || transport.MaxIdleConns <= 0 || transport.MaxIdleConnsPerHost <= 0 {
		t.Fatalf("idle bounds = timeout %d, max %d, max-per-host %d, want all finite",
			transport.IdleConnTimeout, transport.MaxIdleConns, transport.MaxIdleConnsPerHost)
	}
	client.CloseIdleConnections()
	waitForClosed(t, counts, 1)
}

func TestBrokerClientConcurrentRequestsShareOneTransport(t *testing.T) {
	server, counts, caPEM := countingTLSServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	client := &BrokerClient{BaseURL: server.URL, TokenSource: NewStaticBrokerTokenSource([]byte("tok")), CA: caPEM}
	var group sync.WaitGroup
	for i := 0; i < 8; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			if err := client.PostStatus(context.Background(), StatusPatch{}); err != nil {
				t.Errorf("concurrent status post: %v", err)
			}
		}()
	}
	group.Wait()
	if got := counts.opened.Load(); got == 0 || got > 8 {
		t.Fatalf("eight concurrent status posts opened %d TLS connections, want between 1 and 8", got)
	}
	first, err := client.transport()
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.transport()
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatal("the client must retain one built transport, not build a new one per request")
	}
}

func TestBrokerProbeClientReusesOneTransportAcrossProbes(t *testing.T) {
	server, counts, caPEM := countingTLSServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/capabilities" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"provider":{"name":"acme-forge","type":"github"},"git":{"endpoint":"https://git.acme.example/acme.git","ready":true}}`)
	})
	client := &BrokerProbeClient{BaseURL: server.URL, TokenSource: NewStaticBrokerTokenSource([]byte("tok")), CA: caPEM}
	for i := 1; i <= 3; i++ {
		report, err := client.Capabilities(context.Background())
		if err != nil || report.Provider.Name != "acme-forge" {
			t.Fatalf("probe %d = %+v, err %v", i, report, err)
		}
	}
	if got := counts.opened.Load(); got != 1 {
		t.Fatalf("three sequential capability probes opened %d TLS connections, want 1", got)
	}
	client.CloseIdleConnections()
	waitForClosed(t, counts, 1)
}

// closeCountingTransport wraps a real transport, forwards every request to it,
// and counts the CloseIdleConnections calls it receives. It proves whether a
// client ever asked its transport to close the idle pool.
type closeCountingTransport struct {
	base   http.RoundTripper
	closes atomic.Int64
}

func (t *closeCountingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return t.base.RoundTrip(request)
}

func (t *closeCountingTransport) CloseIdleConnections() {
	t.closes.Add(1)
	if closer, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

func TestSuppliedHTTPClientKeepsOwnership(t *testing.T) {
	server, _, _ := countingTLSServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	supplied := server.Client()
	// The supplied transport records whether anyone asked it to close its
	// idle pool: the client must never touch a pool it does not own.
	recorder := &closeCountingTransport{base: supplied.Transport}
	supplied.Transport = recorder
	client := &BrokerClient{BaseURL: server.URL, TokenSource: NewStaticBrokerTokenSource([]byte("tok")), HTTP: supplied}
	if got, err := client.transport(); err != nil || got != supplied {
		t.Fatalf("transport() = %v, %v, want the supplied client itself", got, err)
	}
	if err := client.PostStatus(context.Background(), StatusPatch{}); err != nil {
		t.Fatal(err)
	}
	client.CloseIdleConnections()
	if got := recorder.closes.Load(); got != 0 {
		t.Fatalf("CloseIdleConnections closed %d connections on a supplied client, want 0: the supplier owns the pool", got)
	}
}

// The production pinned shape renders verbatim on the OpenAI-compatible
// wire (#762 regression): trusted framing — the harness framing, the lane's,
// the skills index — stays system role, and the goal pins last as the user
// task turn. The renderer re-roles nothing; the transcript's own role split
// is what satisfies providers that require a user query.
func TestOpenAIRendersTheProductionPinnedShapeVerbatim(t *testing.T) {
	gateway, mock, close := gatewayFor(gatewayResponse{body: sse(contentChunk("ok"), finishChunk("stop"))})
	defer close()
	transcript := []Message{
		{Role: "system", Content: harnessFraming(courier.ModeResolveIssue)},
		{Role: "system", Content: "lane framing: production native canary"},
		{Role: "system", Content: "skills index: shell, git"},
		{Role: "user", Content: "goal: land the fix"},
	}
	if _, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "qwen3.8-27b", Messages: transcript}); err != nil {
		t.Fatal(err)
	}
	if mock.requestCount() != 1 {
		t.Fatalf("captured %d requests", mock.requestCount())
	}
	var wire struct {
		Messages []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal([]byte(mock.calls[0].rawBody), &wire); err != nil {
		t.Fatal(err)
	}
	if len(wire.Messages) != 4 {
		t.Fatalf("messages = %d entries; want the pinned shape rendered in full", len(wire.Messages))
	}
	wantRoles := []string{"system", "system", "system", "user"}
	for i, want := range wantRoles {
		if wire.Messages[i].Role != want {
			t.Fatalf("message %d role = %q; want %q", i, wire.Messages[i].Role, want)
		}
	}
	if wire.Messages[3].Content != "goal: land the fix" {
		t.Fatalf("task turn = %q; want the goal verbatim as the user turn", wire.Messages[3].Content)
	}
	if wire.Messages[0].Content != harnessFraming(courier.ModeResolveIssue) {
		t.Fatalf("framing message = %q; want the harness framing verbatim as system", wire.Messages[0].Content)
	}
}

// A transcript that already carries a non-system message — every later turn,
// and any session seeded with a user turn — renders verbatim: the promotion
// is the all-system first turn's shape fix, never a mid-run rewrite.
func TestOpenAITranscriptWithNonSystemMessageRendersVerbatim(t *testing.T) {
	gateway, mock, close := gatewayFor(gatewayResponse{body: sse(contentChunk("ok"), finishChunk("stop"))})
	defer close()
	transcript := []Message{
		{Role: "system", Content: "goal: land the fix"},
		{Role: "assistant", Content: "working"},
		{Role: "tool", Content: "done", ToolCallID: "call-1"},
	}
	if _, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "qwen3.8-27b", Messages: transcript}); err != nil {
		t.Fatal(err)
	}
	var wire struct {
		Messages []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal([]byte(mock.calls[0].rawBody), &wire); err != nil {
		t.Fatal(err)
	}
	if len(wire.Messages) != 3 {
		t.Fatalf("messages = %d entries; want the transcript verbatim", len(wire.Messages))
	}
	for i, want := range []string{"system", "assistant", "tool"} {
		if wire.Messages[i].Role != want {
			t.Fatalf("message %d role = %q; want %q (verbatim transcript)", i, wire.Messages[i].Role, want)
		}
	}
}

// The degenerate edge of the promotion: an all-system transcript whose every
// message is empty promotes nothing — an empty user turn invents content the
// transcript never carried, so the renderer sends the transcript unchanged
// and a provider that requires a user query refuses it. Pinned transcripts
// always carry the goal, so production never constructs this; the pin keeps
// the promotion from ever papering over it.
func TestOpenAIAllEmptySystemTranscriptPromotesNothing(t *testing.T) {
	gateway, mock, close := gatewayFor(gatewayResponse{body: sse(contentChunk("ok"), finishChunk("stop"))})
	defer close()
	if _, err := gateway.StreamChat(context.Background(), ChatRequest{Model: "qwen3.8-27b", Messages: []Message{
		{Role: "system", Content: ""},
	}}); err != nil {
		t.Fatal(err)
	}
	var wire struct {
		Messages []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal([]byte(mock.calls[0].rawBody), &wire); err != nil {
		t.Fatal(err)
	}
	if len(wire.Messages) != 1 || wire.Messages[0].Role != "system" {
		t.Fatalf("messages = %+v; want the empty system message rendered unchanged, nothing promoted", wire.Messages)
	}
}

// decodeFirstRequest decodes the messages array of one captured request body.
func decodeFirstRequest(t *testing.T, raw string) []struct {
	Role    string `json:"role"`
	Content string `json:"content"`
} {
	t.Helper()
	var wire struct {
		Messages []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal([]byte(raw), &wire); err != nil {
		t.Fatalf("decode request: %v", err)
	}
	return wire.Messages
}

// The real coordinator assembly path (#764 review): Run pins the trusted
// framing — harness framing, lane framing, skills index — as system role and
// the goal last as the user task turn, and the first model request the
// coordinator sends carries exactly that shape. Hand-built transcripts assert
// the renderer; this asserts the assembly.
func TestCoordinatorRunPinsFramingSystemAndGoalUser(t *testing.T) {
	skillSet := surfaceSkillSet(t)
	gateway, mock, cleanup := gatewayFor(
		gatewayResponse{body: sse(contentChunk(`{"outcome":"blocked_external","missing":"x"}`), finishChunk("stop"))},
	)
	defer cleanup()
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Skills:    skillSet,
	})
	if err != nil {
		t.Fatal(err)
	}
	inv := testInvocation()
	inv.Framing = "lane framing: production native canary"
	result := coordinator.Run(context.Background(), inv)
	if result.Outcome != executor.OutcomeBlockedExternal {
		t.Fatalf("outcome = %q (%v)", result.Outcome, result.Err)
	}
	if mock.requestCount() < 1 {
		t.Fatal("the coordinator sent no model request")
	}
	messages := decodeFirstRequest(t, mock.calls[0].rawBody)
	wantRoles := []string{"system", "system", "system", "user"}
	wantContent := []string{harnessFraming(inv.Mode), inv.Framing, skillSet.Section(), inv.Goal}
	if len(messages) != len(wantRoles) {
		t.Fatalf("first request carries %d messages; want the pinned shape in full: %+v", len(messages), messages)
	}
	for i := range wantRoles {
		if messages[i].Role != wantRoles[i] {
			t.Fatalf("pinned message %d role = %q; want %q", i, messages[i].Role, wantRoles[i])
		}
		if messages[i].Content != wantContent[i] {
			t.Fatalf("pinned message %d content = %q; want the production section verbatim", i, messages[i].Content)
		}
	}
	if got := strings.Count(mock.calls[0].rawBody, inv.Goal); got != 1 {
		t.Fatalf("the goal appears %d times in the first request; want exactly once", got)
	}
}

// The real delegate assembly path (#764 review): the coordinator requests a
// delegation, the brief's own session is seeded through runBrief, and the
// delegate session's first model request carries the sub-agent framing and
// the skills index as system role with the brief itself as the user task
// turn, exactly once.
func TestDelegateSessionPinsFramingSystemAndBriefUser(t *testing.T) {
	worker, delegator, cleanupWorker := testWorkerAndDelegator(t)
	defer cleanupWorker()
	worker.completeAll = true
	worker.snapshotTip = "snap-tip"
	skillSet := surfaceSkillSet(t)
	gateway, mock, cleanup := gatewayFor(
		gatewayResponse{body: sse(
			toolCallChunk(0, "call-1", toolDelegate, `{"id":"b1","role":"coder","objective":"Do the work","successCheck":"tests pass"}`),
			finishChunk("tool_calls"),
		)},
		gatewayResponse{body: sse(contentChunk("brief done"), finishChunk("stop"))},
		gatewayResponse{body: sse(contentChunk(`{"outcome":"blocked_external","missing":"x"}`), finishChunk("stop"))},
	)
	defer cleanup()
	coordinator, err := NewCoordinator(CoordinatorConfig{
		Transport: gateway,
		Bindings:  testBindings(),
		Worker:    delegator,
		Snapshot:  snapshotProvider("snap-tip"),
		Skills:    skillSet,
	})
	if err != nil {
		t.Fatal(err)
	}
	result := coordinator.Run(context.Background(), testInvocation())
	if result.Outcome != executor.OutcomeBlockedExternal {
		t.Fatalf("outcome = %q (%v)", result.Outcome, result.Err)
	}
	if mock.requestCount() != 3 {
		t.Fatalf("captured %d requests; want coordinator, delegate, coordinator", mock.requestCount())
	}
	// The coordinator's own first request carries the goal as the user turn.
	coordinatorMessages := decodeFirstRequest(t, mock.calls[0].rawBody)
	if len(coordinatorMessages) < 2 || coordinatorMessages[len(coordinatorMessages)-1].Role != "user" || coordinatorMessages[len(coordinatorMessages)-1].Content != "Resolve the issue." {
		t.Fatalf("coordinator first request = %+v; want the goal as the final user turn", coordinatorMessages)
	}
	// The brief session's first request: sub-agent framing, the workspace
	// report for the just-materialized workspace, and the skills index as
	// system, the brief as the user task turn.
	brief := Brief{ID: "b1", Role: "coder", Objective: "Do the work", SuccessCheck: "tests pass"}
	delegateMessages := decodeFirstRequest(t, mock.calls[1].rawBody)
	wantRoles := []string{"system", "system", "system", "user"}
	if len(delegateMessages) != len(wantRoles) {
		t.Fatalf("delegate first request carries %d messages; want the pinned shape in full: %+v", len(delegateMessages), delegateMessages)
	}
	for i, want := range []string{subagentFraming, "", skillSet.Section(), briefText(brief)} {
		if delegateMessages[i].Role != wantRoles[i] {
			t.Fatalf("delegate pinned message %d role = %q; want %q", i, delegateMessages[i].Role, wantRoles[i])
		}
		if want != "" && delegateMessages[i].Content != want {
			t.Fatalf("delegate pinned message %d content = %q; want the production section verbatim", i, delegateMessages[i].Content)
		}
	}
	if !strings.Contains(delegateMessages[1].Content, "Trusted-control workspace report") || !strings.Contains(delegateMessages[1].Content, "tip snap-tip") {
		t.Fatalf("delegate workspace report = %q; want the materialized workspace reported", delegateMessages[1].Content)
	}
	if got := strings.Count(mock.calls[1].rawBody, "Do the work"); got != 1 {
		t.Fatalf("the brief objective appears %d times in the delegate's first request; want exactly once", got)
	}
}
