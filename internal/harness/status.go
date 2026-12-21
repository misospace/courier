package harness

import (
	"context"
	"errors"
	"sync"
	"time"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// statusRetryRounds bounds retries of one trusted status write inside a
// single harness operation, and statusRetryDelay spaces them. They are
// availability retries for a broker that is momentarily unreachable, never a
// duration limit on work.
const statusRetryRounds = 3

// statusRetryDelay is a variable, not a constant, so an in-process test can
// shrink it. Production never reassigns it: the delay is the production
// spacing between availability retries.
var statusRetryDelay = 2 * time.Second

// defaultHeartbeatCadence bounds heartbeat status writes while successful
// activity is continuous (§7: coalescing to at most one patch per cadence).
const defaultHeartbeatCadence = 15 * time.Second

// StatusPatch is one trusted status request to the run's broker. The broker
// validates it against the authenticated control incarnation and applies it
// under resourceVersion CAS against a fresh read, so adding or clearing one
// active operation can never drop another entry or another incarnation's
// state.
type StatusPatch struct {
	Heartbeat  *courierv1alpha1.Heartbeat  `json:"heartbeat,omitempty"`
	Checkpoint *courierv1alpha1.Checkpoint `json:"checkpoint,omitempty"`
	LastCommit string                      `json:"lastCommit,omitempty"`

	AddOperation        *OperationAddition `json:"addOperation,omitempty"`
	ClearOperation      string             `json:"clearOperation,omitempty"`
	ReconcileOperations bool               `json:"reconcileOperations,omitempty"`

	// TerminalResult persists the trusted native coordinator terminal result
	// (#127) before the control process exits. The broker fences it to the
	// authenticated control incarnation, so a stale incarnation cannot
	// record a result, and one incarnation's recorded result is final.
	// +optional
	TerminalResult *courierv1alpha1.NativeResult `json:"terminalResult,omitempty"`

	// NoChange persists a resolve-issue run's grounded no-change close
	// proposal (#720) alongside the terminal result, in the same fenced
	// write. The broker fences it to the authenticated control incarnation
	// exactly like TerminalResult: a stale incarnation cannot record one,
	// and one incarnation's recorded proposal is final.
	// +optional
	NoChange *courierv1alpha1.NoChangeClose `json:"noChange,omitempty"`

	// Escalation persists an escalated run's bounded brief (#930) alongside
	// the terminal result, in the same fenced write: the record passed the
	// trusted redactor before it reached this patch, so a lost termination
	// handoff cannot lose the record. The broker fences it to the
	// authenticated control incarnation exactly like TerminalResult: a stale
	// incarnation cannot record one, and one incarnation's record is final.
	// +optional
	Escalation *courierv1alpha1.Escalation `json:"escalation,omitempty"`

	// ControlRequestAck acknowledges the control request this incarnation
	// served. The broker fences it to the live request the ack names, so it
	// can never acknowledge a request that was not served to this
	// incarnation.
	// +optional
	ControlRequestAck *courierv1alpha1.ControlRequestAck `json:"controlRequestAck,omitempty"`

	// ModelSurface persists the run's model-surface provenance digest (#730)
	// before any model execution. The broker fences it to the authenticated
	// control incarnation: one incarnation's recorded digest is final for
	// that incarnation, and a replacement incarnation records its own.
	// +optional
	ModelSurface *courierv1alpha1.ModelSurfaceProvenance `json:"modelSurface,omitempty"`

	// PullRequest records the pull request the run's broker created for this
	// run through the pull-request creation route (#844): the number the
	// create route returned, which the broker re-read from the forge before
	// answering. The broker records it as the run's pull-request identity —
	// the same status field the operator's verification reads — and refuses
	// a different number once one is recorded, so the identical rewrite is
	// the idempotent retry.
	// +optional
	PullRequest *PullRequestRecord `json:"pullRequest,omitempty"`
}

// PullRequestRecord carries the created pull request's number. The run's
// branch and head-repository identities are already recorded on the run, so
// the number is the missing half of the identity the operator's Verifying
// phase verifies through the forge read-pull-request capability.
type PullRequestRecord struct {
	Number int `json:"number"`
}

// OperationAddition carries the operation ID (the set's key) and its entry.
type OperationAddition struct {
	OpID      string                          `json:"opID"`
	Operation courierv1alpha1.ActiveOperation `json:"operation"`
}

// StatusTransport is the trusted status path to the run's broker. The broker
// alone holds the status-write identity; the harness only ever asks.
type StatusTransport interface {
	PostStatus(ctx context.Context, patch StatusPatch) error
}

// StatusReporter is the harness's earned-activity and operation-evidence
// writer (HARNESS.md §6). It is the ActivitySink: a stream chunk from a
// role-bound model session and a verified tool boundary are the only earned
// signals, coalesced to at most one patch per cadence — retries, raw output,
// dispatch, and cancellation never call it. It also owns the active-operation
// set: an entry is persisted before its task is dispatched and cleared only
// on independently observed termination, with the earned tool heartbeat
// written in the same update on completion.
type StatusReporter struct {
	transport  StatusTransport
	controlUID string
	workerUID  string
	now        func() time.Time
	cadence    time.Duration

	mu            sync.Mutex
	lastWritten   time.Time
	writing       bool
	pendingClears []string
	// statusDebt holds the newest failed CheckpointPublished patch: at least
	// one completed unit lacks its durable status record. It supersedes any
	// older debt (the ledger only grows), and only a successful write of the
	// current full checkpoint clears it.
	statusDebt *StatusPatch
}

// NewStatusReporter builds the reporter for one control incarnation. A
// non-positive cadence uses status.DefaultHeartbeatCadence.
func NewStatusReporter(transport StatusTransport, controlUID, workerUID string, cadence time.Duration) *StatusReporter {
	if cadence <= 0 {
		cadence = defaultHeartbeatCadence
	}
	return &StatusReporter{
		transport:  transport,
		controlUID: controlUID,
		workerUID:  workerUID,
		now:        time.Now,
		cadence:    cadence,
	}
}

// StreamChunk records an earned stream heartbeat.
func (r *StatusReporter) StreamChunk() {
	r.recordHeartbeat("stream")
}

// ToolBoundary records an earned tool heartbeat.
func (r *StatusReporter) ToolBoundary() {
	r.recordHeartbeat("tool")
}

// heartbeatWriteTimeout bounds one inline heartbeat attempt. The model
// stream path calls this sink synchronously, so a hung broker must never
// hold it: the attempt is dropped on timeout and retried by the next earned
// activity. It is a liveness bound on the write, not a work limit.
const heartbeatWriteTimeout = 10 * time.Second

func (r *StatusReporter) recordHeartbeat(kind string) {
	if r == nil || r.transport == nil {
		return
	}
	// The cadence decision is taken under the lock, but the write is not:
	// an in-flight marker coalesces concurrent earned signals while the
	// transport call runs lock-free, so a slow broker can never stall the
	// model stream path under the mutex. A failed write leaves lastWritten
	// untouched, so the next earned activity retries it.
	r.mu.Lock()
	now := r.now()
	if r.writing || (!r.lastWritten.IsZero() && now.Sub(r.lastWritten) < r.cadence) {
		r.mu.Unlock()
		return
	}
	r.writing = true
	patch := StatusPatch{Heartbeat: &courierv1alpha1.Heartbeat{
		At:                metav1.NewTime(now),
		Kind:              kind,
		CoordinatorPodUID: r.controlUID,
	}}
	r.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), heartbeatWriteTimeout)
	defer cancel()
	err := r.transport.PostStatus(ctx, patch)

	r.mu.Lock()
	r.writing = false
	if err == nil {
		r.lastWritten = now
	}
	r.mu.Unlock()
}

// ReconcileOperations drops every persisted active-operation entry at control
// process start. A fresh process holds no in-flight operation in memory, and
// the broker serves only the one live control incarnation, so any persisted
// entry refers to process memory that no longer exists. Persistent failure is
// not fatal: stale entries are ignored by the operator and by the validity
// rules, so hygiene is best-effort.
func (r *StatusReporter) ReconcileOperations(ctx context.Context) error {
	if r == nil || r.transport == nil {
		return nil
	}
	return r.retried(ctx, StatusPatch{ReconcileOperations: true})
}

// BeginOperation persists the active-operation entry before the task is
// dispatched. The write must be acknowledged before dispatch; a transport
// failure is retried because the idempotent re-add resolves an uncertain
// acknowledgment, and a persistent failure fails the dispatch — an operation
// without dispatch evidence must never run.
func (r *StatusReporter) BeginOperation(ctx context.Context, opID, briefID string) error {
	if r == nil || r.transport == nil {
		return nil
	}
	// Flush earlier clears opportunistically: a retained entry whose
	// operation has been verified terminated would otherwise suppress
	// stall reaping with nothing live behind it.
	r.flushPendingClears(ctx)
	now := r.now()
	patch := StatusPatch{AddOperation: &OperationAddition{
		OpID: opID,
		Operation: courierv1alpha1.ActiveOperation{
			BriefID:           briefID,
			CoordinatorPodUID: r.controlUID,
			WorkerPodUID:      r.workerUID,
			DispatchedAt:      metav1.NewTime(now),
		},
	}}
	return r.retried(ctx, patch)
}

// EndOperation clears one operation entry after independently observed
// termination. A verified completion also writes the earned tool heartbeat in
// the same update; a verified cancellation or death clears without a
// heartbeat. A failed clear retains the entry for opportunistic retry — it is
// never claimed cleared while it may still be executing, and a retained
// entry errs toward suppression, never toward reaping live work.
func (r *StatusReporter) EndOperation(ctx context.Context, opID string, completed bool) error {
	if r == nil || r.transport == nil {
		return nil
	}
	patch := StatusPatch{ClearOperation: opID}
	if completed {
		patch.Heartbeat = &courierv1alpha1.Heartbeat{
			At:                metav1.NewTime(r.now()),
			Kind:              "tool",
			CoordinatorPodUID: r.controlUID,
		}
	}
	err := r.retried(ctx, patch)
	if err == nil {
		if completed {
			r.mu.Lock()
			r.lastWritten = r.now()
			r.mu.Unlock()
		}
		return nil
	}
	// The entry is retained for the flush: it is never claimed cleared while
	// it may still be executing, and retention errs toward suppression, never
	// toward reaping live work. On a completed operation the heartbeat half
	// may still be earned through the coalescing sink on the next boundary.
	r.mu.Lock()
	r.pendingClears = append(r.pendingClears, opID)
	r.mu.Unlock()
	return err
}

// CheckpointPublished records the completed-brief checkpoint and — after a
// broker-confirmed remote publication — the confirmed OID as lastCommit. The
// caller does not acknowledge the unit complete until this write is durable.
// A failed write is retained as status debt: the run cannot reach a
// successful ending while any completed unit lacks its durable record,
// because finish reconciles the debt in trusted control before honoring any
// declared outcome (§7) — a model declaration is never the gate.
func (r *StatusReporter) CheckpointPublished(ctx context.Context, checkpoint *courierv1alpha1.Checkpoint, lastCommit string) error {
	if r == nil || r.transport == nil {
		return nil
	}
	patch := StatusPatch{Checkpoint: checkpoint, LastCommit: lastCommit}
	if err := r.retried(ctx, patch); err != nil {
		r.mu.Lock()
		r.statusDebt = &patch
		r.mu.Unlock()
		return err
	}
	r.mu.Lock()
	r.statusDebt = nil
	r.mu.Unlock()
	return nil
}

// ControlRequestAck durably acknowledges the control request this
// incarnation served, through the broker's trusted status path. The broker
// fences the acknowledgement to the live request it names, and the caller
// consumes the request only after this write returns success (§6's
// persist-before-consume, same shape as persist-before-dispatch).
func (r *StatusReporter) ControlRequestAck(ctx context.Context, id string) error {
	if r == nil || r.transport == nil {
		return errors.New("harness: control acknowledgement has no trusted status path")
	}
	return r.retried(ctx, StatusPatch{ControlRequestAck: &courierv1alpha1.ControlRequestAck{
		ID: id,
		At: metav1.NewTime(r.now()),
	}})
}

// TerminalResult persists the trusted native coordinator terminal result
// (#127) through the broker's trusted status path, before the control
// process exits. The result is the durable intent the operator classifies
// from — the exit code and the kubelet termination handoff are only the
// fallback channels when this write never landed. A failed write is
// reported to the caller, which proceeds to exit with the termination
// handoff; the absence of a persisted result never grants trust, it only
// keeps the legacy classification. A grounded no-change close proposal
// (#720) and an escalated run's bounded brief (#930) ride the same fenced
// write when the caller carries them; a nil record writes nothing new.
func (r *StatusReporter) TerminalResult(ctx context.Context, result courierv1alpha1.NativeResult, noChange *courierv1alpha1.NoChangeClose, escalation *courierv1alpha1.Escalation) error {
	if r == nil || r.transport == nil {
		return nil
	}
	if result.Kind == "" {
		return nil
	}
	return r.retried(ctx, StatusPatch{TerminalResult: &result, NoChange: noChange, Escalation: escalation})
}

// ModelSurface persists the run's model-surface provenance digest (#730)
// through the broker's trusted status path, before any model execution. The
// record is fenced to this exact incarnation: the reporter stamps the
// authenticated control UID and its own clock, exactly as a heartbeat does.
// The write must be acknowledged before the first model request, on the same
// persist-before-use contract as BeginOperation: a run without its persisted
// provenance does not run a model. A persistent failure is returned to the
// caller, which fails closed on the infrastructure path — recovery is the
// relaunch bounded by the crashloop backstop, never a model-visible choice.
func (r *StatusReporter) ModelSurface(ctx context.Context, schemaVersion int, digest string) error {
	if r == nil || r.transport == nil {
		return nil
	}
	if digest == "" || r.controlUID == "" {
		return errors.New("harness: model-surface provenance is malformed")
	}
	return r.retried(ctx, StatusPatch{ModelSurface: &courierv1alpha1.ModelSurfaceProvenance{
		SchemaVersion:     schemaVersion,
		Digest:            digest,
		CoordinatorPodUID: r.controlUID,
		At:                metav1.NewTime(r.now()),
	}})
}

// durable reports whether this reporter can carry a load-bearing status
// write (#844). Telemetry writes tolerate an unconfigured path; an identity
// write does not, and callers gate on this before taking side effects whose
// record they can never make durable.
func (r *StatusReporter) durable() bool {
	return r != nil && r.transport != nil
}

// PullRequestOpened records the pull request the run's broker created
// through its pull-request creation route (#844), through the broker's
// trusted status path, before the finish honors the published result. The
// broker writes it into the run's recorded pull-request identity and
// refuses a different number once one is recorded, so a re-write of the
// same number — the relaunch recovery, where the create route adopts the
// discovered pull request instead of creating a second one — is the
// idempotent retry. A persistent failure is returned to the caller, which
// fails closed on the infrastructure path: recovery is the relaunch that
// adopts and re-records, never a claim of a pull request the status path
// never persisted.
func (r *StatusReporter) PullRequestOpened(ctx context.Context, number int) error {
	if r == nil {
		return errors.New("harness: pull-request identity has no status path")
	}
	if r.transport == nil {
		return errors.New("harness: pull-request identity has no configured status path")
	}
	if number <= 0 {
		return errors.New("harness: pull-request identity is malformed")
	}
	return r.retried(ctx, StatusPatch{PullRequest: &PullRequestRecord{Number: number}})
}

// ReconcileDebt retries a retained checkpoint write. The broker's
// lastCommit validation re-checks the recorded OID against the live work
// ref on every attempt, so the retry is the revalidation, and rewriting the
// same checkpoint is idempotent. A persistent failure keeps the debt and
// reports an infrastructure failure — recovery is a relaunch that
// reconciles against the world, never a model-visible choice.
func (r *StatusReporter) ReconcileDebt(ctx context.Context) error {
	if r == nil || r.transport == nil {
		return nil
	}
	r.mu.Lock()
	debt := r.statusDebt
	r.mu.Unlock()
	if debt == nil {
		return nil
	}
	if err := r.retried(ctx, *debt); err != nil {
		return err
	}
	r.mu.Lock()
	r.statusDebt = nil
	r.mu.Unlock()
	return nil
}

// flushPendingClears retries retained clear operations, best-effort: a clear
// that fails again stays pending for the next opportunity.
func (r *StatusReporter) flushPendingClears(ctx context.Context) {
	if r == nil || r.transport == nil {
		return
	}
	r.mu.Lock()
	pending := r.pendingClears
	r.pendingClears = nil
	r.mu.Unlock()
	for _, opID := range pending {
		if err := r.transport.PostStatus(ctx, StatusPatch{ClearOperation: opID}); err != nil {
			r.mu.Lock()
			r.pendingClears = append(r.pendingClears, opID)
			r.mu.Unlock()
		}
	}
}

// Flush drops every pending clear and reports whether all succeeded. The
// coordinator calls it on its finish path so a run that ends cleanly does not
// leave suppression evidence behind.
func (r *StatusReporter) Flush(ctx context.Context) error {
	if r == nil || r.transport == nil {
		return nil
	}
	r.flushPendingClears(ctx)
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.pendingClears) > 0 {
		return errors.New("harness: active-operation clears remain unresolved")
	}
	return nil
}

func (r *StatusReporter) retried(ctx context.Context, patch StatusPatch) error {
	var err error
	for round := 0; ; round++ {
		err = r.transport.PostStatus(ctx, patch)
		if err == nil || !isBrokerRetryable(err) {
			return err
		}
		if round >= statusRetryRounds {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(statusRetryDelay):
		}
	}
}
