package broker

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	courier "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/topology"
)

// HarnessPatch is the closed set of status fields trusted harness control may
// write. It intentionally has no arbitrary map or raw status escape hatch.
// Active-operation changes are typed operations, not a map replacement: the
// writer applies add/clear against its fresh read under resourceVersion CAS,
// so clearing one entry can never drop another entry or another incarnation's
// state.
type HarnessPatch struct {
	Checkpoint *courier.Checkpoint `json:"checkpoint,omitempty"`
	Heartbeat  *courier.Heartbeat  `json:"heartbeat,omitempty"`
	LastCommit *string             `json:"lastCommit,omitempty"`

	// AddOperation registers one dispatched operation under its operation ID.
	// It is idempotent: re-adding the identical entry succeeds, and a
	// conflicting re-add is refused.
	AddOperation *OperationAddition `json:"addOperation,omitempty"`
	// ClearOperation removes exactly one operation entry by ID. Clearing an
	// absent ID succeeds: clears are retried idempotently.
	ClearOperation string `json:"clearOperation,omitempty"`
	// ReconcileOperations drops the entire active-operation set. A fresh
	// control process holds no in-flight operation in memory, only one live
	// control incarnation may exist (the authentication layer enforces it),
	// so every persisted entry at process start refers to process memory that
	// no longer exists. The broker refuses writes from any but the current
	// control incarnation, so this cannot drop a concurrent writer's state.
	ReconcileOperations bool `json:"reconcileOperations,omitempty"`
	// ControlRequestAck persists the harness's durable acknowledgement of the
	// control request the live incarnation served. The writer fences it to a
	// matching live request on every CAS attempt.
	ControlRequestAck *courier.ControlRequestAck `json:"controlRequestAck,omitempty"`
	// TerminalResult persists the trusted native coordinator terminal result
	// (#127). The writer fences it to the authenticated control incarnation:
	// a stale incarnation cannot record a result, one incarnation's recorded
	// result is final, and a replacement incarnation records its own.
	TerminalResult *courier.NativeResult `json:"terminalResult,omitempty"`
	// NoChange persists a resolve-issue run's grounded no-change close
	// proposal (#720). writer fences it authenticated control incarnation
	// exactly like TerminalResult: stale incarnation cannot record one, one
	// incarnation's recorded proposal is final, and replacement incarnation
	// records its own.
	NoChange *courier.NoChangeClose `json:"noChange,omitempty"`
	// Escalation persists an escalated run's bounded brief (#930) alongside
	// the terminal result, in the same fenced write: the record passed the
	// trusted redactor before it reached the patch, so a lost termination
	// handoff cannot lose the record. The writer fences it to the
	// authenticated control incarnation exactly like TerminalResult: a stale
	// incarnation cannot record one, one incarnation's record is final, and
	// a replacement incarnation records its own.
	Escalation *courier.Escalation `json:"escalation,omitempty"`
	// ModelSurface persists the run's model-surface provenance digest (#730)
	// before model execution. It is fenced exactly like TerminalResult: the
	// authenticated incarnation's UID, one digest final per incarnation,
	// and a replacement incarnation records its own.
	ModelSurface *courier.ModelSurfaceProvenance `json:"modelSurface,omitempty"`
	// PullRequest records the pull request this run's broker created through
	// the pull-request creation route (#844). The number is the create
	// route's own re-read identity echoed back by the harness; the writer
	// records it as the run's pull-request identity (status.pr, the field
	// the operator's verification already reads as a number) and refuses a
	// different number once one is recorded, so the identical rewrite — the
	// relaunch that adopted the discovered pull request — is the idempotent
	// retry.
	PullRequest *PullRequestRecord `json:"pullRequest,omitempty"`
}

// PullRequestRecord carries the created pull request's number. The run's
// work branch and head identity are already recorded on the run, so the
// number is the missing half of the identity the operator's Verifying phase
// verifies through the forge read-pull-request capability.
type PullRequestRecord struct {
	Number int `json:"number"`
}

// OperationAddition carries the operation ID (the map key) and the entry.
type OperationAddition struct {
	OpID      string                  `json:"opID"`
	Operation courier.ActiveOperation `json:"operation"`
}

// StatusIdentity is the authenticated run and control-pod incarnation supplied
// by the broker's authentication layer.
type StatusIdentity struct {
	RunUID                types.UID
	ControlPod            string
	ControlPodUID         types.UID
	ControlServiceAccount string
}

// StatusValidator re-checks operation-specific live-world preconditions. It is
// called with a fresh run and pod on every CAS attempt, including after conflict.
type StatusValidator func(context.Context, *courier.CoderRun, *corev1.Pod, HarnessPatch) error

// StatusWriter combines an uncached live reader with a client authorized for
// the named run's status subresource only.
type StatusWriter struct {
	reader    ctrlclient.Reader
	writer    ctrlclient.Client
	namespace string
	runName   string
}

func NewStatusWriter(reader ctrlclient.Reader, writer ctrlclient.Client, namespace, runName string) (*StatusWriter, error) {
	if reader == nil || writer == nil || namespace == "" || runName == "" {
		return nil, fmt.Errorf("broker status configuration is incomplete")
	}
	return &StatusWriter{reader: reader, writer: writer, namespace: namespace, runName: runName}, nil
}

// Write applies only HarnessPatch fields after validating the authenticated
// incarnation and current control pod. Status Update carries resourceVersion,
// so concurrent edits conflict instead of silently replacing map/list state.
func (w *StatusWriter) Write(ctx context.Context, identity StatusIdentity, patch HarnessPatch, validate StatusValidator) error {
	if w == nil || w.reader == nil || w.writer == nil {
		return fmt.Errorf("broker status writer is not configured")
	}
	if identity.RunUID == "" || identity.ControlPod == "" || identity.ControlPodUID == "" || identity.ControlServiceAccount == "" {
		return fmt.Errorf("authenticated status identity is incomplete")
	}
	if patch.Checkpoint == nil && patch.Heartbeat == nil && patch.LastCommit == nil &&
		patch.AddOperation == nil && patch.ClearOperation == "" && !patch.ReconcileOperations &&
		patch.ControlRequestAck == nil && patch.TerminalResult == nil && patch.NoChange == nil &&
		patch.Escalation == nil && patch.ModelSurface == nil && patch.PullRequest == nil {
		return fmt.Errorf("empty harness status patch")
	}
	// An acknowledgement names the request it acknowledges and carries its
	// timestamp; either missing is a malformed request, refused before any
	// live read so a definite denial never reaches the CAS path and is
	// miscategorized as transient availability.
	if patch.ControlRequestAck != nil && (patch.ControlRequestAck.ID == "" || patch.ControlRequestAck.At.IsZero()) {
		return fmt.Errorf("control request acknowledgement is malformed")
	}
	// A terminal result must carry a known kind, its own time, and the
	// authenticated control incarnation's UID: the fence that keeps a stale
	// or foreign writer from recording a result for this run (#127). The
	// set-once check against the fresh run runs inside the CAS loop below.
	if patch.TerminalResult != nil {
		if err := validTerminalResult(patch.TerminalResult); err != nil {
			return err
		}
		if patch.TerminalResult.CoordinatorPodUID != string(identity.ControlPodUID) {
			return fmt.Errorf("terminal result UID does not match the authenticated control incarnation")
		}
	}
	// A close proposal must carry grounded criterion rows within bounds, its
	// own time, and the authenticated control incarnation's UID: the fence
	// keeps a stale or foreign writer from recording a conclusion for this
	// run (#720). The set-once check against the fresh run runs inside the
	// CAS loop below.
	if patch.NoChange != nil {
		if err := validNoChange(patch.NoChange); err != nil {
			return err
		}
		if patch.NoChange.CoordinatorPodUID != string(identity.ControlPodUID) {
			return fmt.Errorf("no-change close UID does not match the authenticated control incarnation")
		}
	}
	// An escalation record must carry its target and brief within the API's
	// own bounds, its own time, and the authenticated control incarnation's
	// UID: the fence keeps a stale or foreign writer from recording an
	// escalation for this run (#930). The set-once check against the fresh
	// run runs inside the CAS loop below.
	if patch.Escalation != nil {
		if err := validEscalation(patch.Escalation); err != nil {
			return err
		}
		if patch.Escalation.CoordinatorPodUID != string(identity.ControlPodUID) {
			return fmt.Errorf("escalation record UID does not match the authenticated control incarnation")
		}
		// The record rides the same fenced pre-exit write as the escalated
		// terminal result (#930): a standalone record is not a declaration,
		// and a write declaring another outcome cannot carry one.
		if patch.TerminalResult == nil || patch.TerminalResult.Kind != courier.NativeResultEscalated {
			return fmt.Errorf("escalation record must ride an escalated terminal result")
		}
	}
	// A model-surface provenance record must carry a digest, a known schema
	// version, its own time, and the authenticated control incarnation's
	// UID (#730). The set-once check against the fresh run runs inside the
	// CAS loop below.
	if patch.ModelSurface != nil {
		if err := validModelSurface(patch.ModelSurface); err != nil {
			return err
		}
		if patch.ModelSurface.CoordinatorPodUID != string(identity.ControlPodUID) {
			return fmt.Errorf("model-surface provenance UID does not match the authenticated control incarnation")
		}
	}
	// A pull-request record must carry a real number (#844). The
	// one-identity check against the fresh run runs inside the CAS loop
	// below.
	if patch.PullRequest != nil && patch.PullRequest.Number <= 0 {
		return fmt.Errorf("pull request identity is malformed")
	}
	if patch.LastCommit != nil && validate == nil {
		return fmt.Errorf("lastCommit requires live-world validation")
	}
	// UID fencing: a heartbeat or operation entry is only ever written for the
	// authenticated current control incarnation. A stale incarnation cannot
	// authenticate at all, but the belt-and-suspenders check keeps a confused
	// or forging caller from attributing activity to another pod.
	if patch.Heartbeat != nil && patch.Heartbeat.CoordinatorPodUID != string(identity.ControlPodUID) {
		return fmt.Errorf("heartbeat UID does not match the authenticated control incarnation")
	}
	if patch.AddOperation != nil {
		if err := validOperationIdentity(identity, patch.AddOperation); err != nil {
			return err
		}
	}

	key := types.NamespacedName{Namespace: w.namespace, Name: w.runName}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		run := &courier.CoderRun{}
		if err := w.reader.Get(ctx, key, run); err != nil {
			if apierrors.IsNotFound(err) {
				return fmt.Errorf("read CoderRun for status: %w", err)
			}
			return &StatusUnavailableError{Err: fmt.Errorf("read CoderRun for status: %w", err)}
		}
		if run.UID != identity.RunUID || run.DeletionTimestamp != nil {
			return fmt.Errorf("authenticated CoderRun incarnation is no longer live")
		}
		pod := &corev1.Pod{}
		if err := w.reader.Get(ctx, types.NamespacedName{Namespace: w.namespace, Name: identity.ControlPod}, pod); err != nil {
			if apierrors.IsNotFound(err) {
				return fmt.Errorf("read current control pod: %w", err)
			}
			return &StatusUnavailableError{Err: fmt.Errorf("read current control pod: %w", err)}
		}
		ownerName, ownerUID, ok := ControllerRunOwner(pod)
		if pod.UID != identity.ControlPodUID || pod.DeletionTimestamp != nil || pod.Spec.ServiceAccountName != identity.ControlServiceAccount || !ok || ownerName != w.runName || ownerUID != identity.RunUID || pod.Labels[topology.LabelRun] != topology.RunLabelValue(w.runName) || pod.Labels["courier.misospace.dev/component"] != "coordinator" {
			return fmt.Errorf("authenticated control pod is stale or is not owned by this CoderRun")
		}
		pods := &corev1.PodList{}
		if err := w.reader.List(ctx, pods, ctrlclient.InNamespace(w.namespace)); err != nil {
			return &StatusUnavailableError{Err: fmt.Errorf("list current control pods: %w", err)}
		}
		current := 0
		for i := range pods.Items {
			candidate := &pods.Items[i]
			candidateOwner, candidateUID, owned := ControllerRunOwner(candidate)
			if candidate.DeletionTimestamp == nil && candidate.Spec.ServiceAccountName == identity.ControlServiceAccount && owned && candidateOwner == w.runName && candidateUID == identity.RunUID {
				current++
				if candidate.UID != identity.ControlPodUID || candidate.Name != identity.ControlPod {
					return fmt.Errorf("authenticated control pod is not the current run incarnation")
				}
			}
		}
		if current != 1 {
			return fmt.Errorf("expected exactly one live control pod for CoderRun, found %d", current)
		}
		// An escalation record is routing authority only for the target the
		// authenticated incarnation was launched with (#930 review): the
		// launch-time grant is fixed in this pod's environment, so a record
		// naming any other target — or a pod launched with no grant — is
		// refused before it can be persisted to status.
		if patch.Escalation != nil && patch.Escalation.Target != executor.EscalationGrantTarget(pod) {
			return fmt.Errorf("escalation target is not the grant the authenticated control incarnation was launched with")
		}
		// Fenced against the fresh run on every CAS attempt: an
		// acknowledgement is served only when it names the live request that
		// fences to this exact authenticated incarnation. A mismatch is a
		// definite denial, never transient availability.
		if patch.ControlRequestAck != nil {
			request := run.Status.ControlRequest
			if request == nil || request.ID != patch.ControlRequestAck.ID || request.TargetPodUID != string(identity.ControlPodUID) {
				return fmt.Errorf("control request acknowledgement does not fence to the live request")
			}
		}
		if validate != nil {
			if err := validate(ctx, run, pod, patch); err != nil {
				// A validator that reports its own backend failure (e.g. a
				// transient provider read) stays transient; anything else is
				// a definite live-world mismatch.
				var unavailable *StatusUnavailableError
				if errors.As(err, &unavailable) {
					return err
				}
				return fmt.Errorf("validate live status preconditions: %w", err)
			}
		}

		run = run.DeepCopy()
		if patch.Checkpoint != nil {
			run.Status.Checkpoint = patch.Checkpoint.DeepCopy()
		}
		if patch.Heartbeat != nil {
			heartbeat := *patch.Heartbeat
			run.Status.Heartbeat = &heartbeat
		}
		if patch.LastCommit != nil {
			run.Status.LastCommit = *patch.LastCommit
		}
		if patch.ControlRequestAck != nil {
			run.Status.ControlRequestAck = patch.ControlRequestAck.DeepCopy()
		}
		if patch.TerminalResult != nil {
			// Set-once per incarnation: re-writing the identical result is the
			// idempotent retry (a lost acknowledgment resolves the same way a
			// re-added operation does); a different result for the same
			// incarnation is refused, because one control process cannot
			// honestly end twice. A replacement incarnation — a different UID
			// after a relaunch — records its own result over the stale one.
			if existing := run.Status.NativeResult; existing != nil && existing.CoordinatorPodUID == patch.TerminalResult.CoordinatorPodUID {
				if !sameTerminalResult(existing, patch.TerminalResult) {
					return fmt.Errorf("a terminal result is already recorded for this control incarnation")
				}
			}
			run.Status.NativeResult = patch.TerminalResult.DeepCopy()
		}
		if patch.NoChange != nil {
			// Set-once per incarnation, mirroring the terminal result: the
			// identical rewrite is the idempotent retry, a different proposal
			// for the same incarnation is refused, and a replacement
			// incarnation records its own (#720).
			if existing := run.Status.NoChange; existing != nil && existing.CoordinatorPodUID == patch.NoChange.CoordinatorPodUID {
				if !sameNoChange(existing, patch.NoChange) {
					return fmt.Errorf("a no-change close is already recorded for this control incarnation")
				}
			}
			run.Status.NoChange = patch.NoChange.DeepCopy()
		}
		if patch.Escalation != nil {
			// Set-once per incarnation, mirroring the terminal result: the
			// identical rewrite is the idempotent retry, a different record
			// for the same incarnation is refused, and a replacement
			// incarnation records its own (#930).
			if existing := run.Status.Escalation; existing != nil && existing.CoordinatorPodUID == patch.Escalation.CoordinatorPodUID {
				if !sameEscalation(existing, patch.Escalation) {
					return fmt.Errorf("an escalation record is already recorded for this control incarnation")
				}
			}
			run.Status.Escalation = patch.Escalation.DeepCopy()
		}
		if patch.ModelSurface != nil {
			// Set-once per incarnation, mirroring the terminal result (#730):
			// the identical rewrite is the idempotent retry, a different
			// digest for the same incarnation is refused — one control
			// process cannot honestly assemble two model surfaces — and a
			// replacement incarnation records its own.
			if existing := run.Status.ModelSurface; existing != nil && existing.CoordinatorPodUID == patch.ModelSurface.CoordinatorPodUID {
				if !sameModelSurface(existing, patch.ModelSurface) {
					return fmt.Errorf("a model-surface provenance is already recorded for this control incarnation")
				}
			}
			run.Status.ModelSurface = patch.ModelSurface.DeepCopy()
		}
		if patch.PullRequest != nil {
			// One pull request per run, fenced by value: the identical
			// rewrite is the idempotent retry (a re-record after a lost
			// write or a relaunch that adopted the same pull request), a
			// different number after one is recorded is refused — the
			// create route can never legitimately open a second pull
			// request at the pinned head, so a mismatch is a forgery or a
			// confused caller, never recovery (#844). The fence compares
			// numerically when the recorded identity parses as a number —
			// the consumers already read it that way — and an identity
			// that is neither a matching number nor matching text
			// (a hand-recorded URL, say) is refused rather than silently
			// rewritten: no one may launder an unverifiable identity into
			// a canonical one.
			recorded := strconv.Itoa(patch.PullRequest.Number)
			if existing := strings.TrimSpace(run.Status.PR); existing != "" {
				if existingNumber, convErr := strconv.Atoi(existing); convErr == nil {
					if existingNumber != patch.PullRequest.Number {
						return fmt.Errorf("a different pull request is already recorded for this run")
					}
				} else if existing != recorded {
					return fmt.Errorf("a different pull request is already recorded for this run")
				}
			}
			run.Status.PR = recorded
		}
		if patch.ReconcileOperations {
			run.Status.ActiveOperations = nil
		}
		if patch.AddOperation != nil {
			operations := run.Status.ActiveOperations
			if operations == nil {
				operations = make(map[string]courier.ActiveOperation, 1)
			}
			if existing, ok := operations[patch.AddOperation.OpID]; ok {
				if !sameOperationEvidence(existing, patch.AddOperation.Operation) {
					return fmt.Errorf("operation %s is already recorded with different evidence", patch.AddOperation.OpID)
				}
			} else {
				if len(operations) >= maxActiveOperations {
					return fmt.Errorf("active-operation set is full (%d entries)", maxActiveOperations)
				}
				operations[patch.AddOperation.OpID] = patch.AddOperation.Operation
			}
			run.Status.ActiveOperations = operations
		}
		if patch.ClearOperation != "" {
			delete(run.Status.ActiveOperations, patch.ClearOperation)
			if len(run.Status.ActiveOperations) == 0 {
				run.Status.ActiveOperations = nil
			}
		}
		if err := w.writer.Status().Update(ctx, run); err != nil {
			if apierrors.IsConflict(err) {
				return err
			}
			return &StatusUnavailableError{Err: fmt.Errorf("update CoderRun status: %w", err)}
		}
		return nil
	})
	if apierrors.IsConflict(err) {
		return &StatusConflictError{Err: err}
	}
	return err
}

// StatusUnavailableError reports a temporary failure of the status backend:
// an API-server read or write that failed without a definite answer, or a
// provider read a live-world validator depends on. Callers treat it as
// transient availability, never as a denial.
type StatusUnavailableError struct{ Err error }

func (e *StatusUnavailableError) Error() string { return e.Err.Error() }
func (e *StatusUnavailableError) Unwrap() error { return e.Err }

// StatusConflictError reports a status write that lost the
// resourceVersion CAS race past every retry. Callers treat it as
// transient: the write raced a concurrent status edit, and re-reading
// the world is always safe.
type StatusConflictError struct{ Err error }

func (e *StatusConflictError) Error() string { return e.Err.Error() }
func (e *StatusConflictError) Unwrap() error { return e.Err }

// sameOperationEvidence reports whether two records of one operation carry
// identical evidence. Timestamps compare as instants, not as struct values:
// a re-acknowledged write may carry a different clock representation of
// the same second, and refusing it would break the idempotent re-add that
// resolves an uncertain acknowledgment.
func sameOperationEvidence(a, b courier.ActiveOperation) bool {
	return a.BriefID == b.BriefID &&
		a.CoordinatorPodUID == b.CoordinatorPodUID &&
		a.WorkerPodUID == b.WorkerPodUID &&
		a.DispatchedAt.Equal(&b.DispatchedAt)
}

// validTerminalResult checks one terminal result's structural identity: a
// known kind, a non-zero timestamp, and a reason within the shared durable
// bound (#127) — the same constant the CRD validation and the control
// binary's persistence use, so the three ends cannot drift.
func validTerminalResult(result *courier.NativeResult) error {
	switch result.Kind {
	case courier.NativeResultPublished, courier.NativeResultNoChange,
		courier.NativeResultNeedsHuman, courier.NativeResultEscalated,
		courier.NativeResultBlockedExternal, courier.NativeResultCapacityExhausted,
		courier.NativeResultBudgetExhausted, courier.NativeResultWorkloadFailed,
		courier.NativeResultInfrastructureFailed:
	default:
		return fmt.Errorf("terminal result kind is malformed")
	}
	if result.At.IsZero() {
		return fmt.Errorf("terminal result carries no time")
	}
	if len(result.Reason) > courier.MaxNativeResultReasonBytes {
		return fmt.Errorf("terminal result reason exceeds its bound")
	}
	if result.PublishedHead != "" && (result.Kind != courier.NativeResultPublished || !publishedHeadPattern.MatchString(result.PublishedHead)) {
		return fmt.Errorf("terminal result carries an invalid publication head")
	}
	return nil
}

var publishedHeadPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)

// sameTerminalResult reports whether two records of one incarnation's
// terminal result carry identical evidence. Timestamps compare as instants,
// so the idempotent retry of one write resolves cleanly.
func sameTerminalResult(a, b *courier.NativeResult) bool {
	return a.Kind == b.Kind && a.Reason == b.Reason && a.PublishedHead == b.PublishedHead && a.CoordinatorPodUID == b.CoordinatorPodUID && a.At.Equal(&b.At)
}

// modelSurfaceDigestPattern is the digest shape the CRD validation enforces
// on ModelSurfaceProvenance.Digest; the broker enforces the same shape so a
// malformed record fails closed ahead of the apiserver.
var modelSurfaceDigestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// validModelSurface checks one model-surface provenance record's structure
// (#730): a known schema version, a digest in the canonical shape, a
// timestamp, and a UID that the caller checks against the authenticated
// identity.
func validModelSurface(record *courier.ModelSurfaceProvenance) error {
	if record.SchemaVersion < courier.ModelSurfaceSchemaV1 {
		return fmt.Errorf("model-surface provenance carries an unknown schema version")
	}
	if !modelSurfaceDigestPattern.MatchString(record.Digest) {
		return fmt.Errorf("model-surface provenance digest is malformed")
	}
	if record.At.IsZero() {
		return fmt.Errorf("model-surface provenance carries no time")
	}
	if record.CoordinatorPodUID == "" || len(record.CoordinatorPodUID) > 128 {
		return fmt.Errorf("model-surface provenance UID is malformed")
	}
	return nil
}

// sameModelSurface reports whether two records of one incarnation's
// model-surface provenance carry identical evidence. Timestamps compare as
// instants, so the idempotent retry of one write resolves cleanly.
func sameModelSurface(a, b *courier.ModelSurfaceProvenance) bool {
	return a.SchemaVersion == b.SchemaVersion && a.Digest == b.Digest &&
		a.CoordinatorPodUID == b.CoordinatorPodUID && a.At.Equal(&b.At)
}

// validNoChange checks one close proposal's structure against the API bounds
// (#720): grounded criterion rows within count and field bounds, evidence
// within its bound, a timestamp, and a UID that is checked against the
// authenticated identity by the caller. Byte length is used for the ceilings
// so the broker fails closed ahead of any apiserver truncation difference;
// Unicode code points are used for the excerpt floor, mirroring the CRD's
// MinLength.
func validNoChange(proposal *courier.NoChangeClose) error {
	if len(proposal.Criteria) < 1 || len(proposal.Criteria) > courier.MaxNoChangeCriteria {
		return fmt.Errorf("no-change close criterion count is out of bounds")
	}
	if len(proposal.Evidence) > courier.MaxNoChangeEvidenceBytes {
		return fmt.Errorf("no-change close evidence exceeds its bound")
	}
	if proposal.At.IsZero() {
		return fmt.Errorf("no-change close carries no time")
	}
	if proposal.CoordinatorPodUID == "" || len(proposal.CoordinatorPodUID) > 128 {
		return fmt.Errorf("no-change close UID is malformed")
	}
	for _, criterion := range proposal.Criteria {
		if criterion.Criterion == "" || len(criterion.Criterion) > courier.MaxNoChangeCriterionBytes {
			return fmt.Errorf("no-change close criterion text is out of bounds")
		}
		// The one canonical repository-relative grammar the harness parser
		// also enforces, bounds included: a model-authored path that could
		// escape a repository root never persists and never reaches a close
		// transport.
		if !courier.ValidNoChangeClosePath(criterion.Path) {
			return fmt.Errorf("no-change close criterion path is malformed")
		}
		if utf8.RuneCountInString(criterion.Excerpt) < courier.MinNoChangeExcerptBytes ||
			len(criterion.Excerpt) > courier.MaxNoChangeExcerptBytes {
			return fmt.Errorf("no-change close excerpt is out of bounds")
		}
	}
	return nil
}

// validEscalation reports whether an escalation record carries a target and
// brief within the API's own bounds (#930): the grammar the operator applies
// to the handoff record, so a record that could never be believed is refused
// before it reaches durable status.
func validEscalation(record *courier.Escalation) error {
	target := strings.TrimSpace(record.Target)
	if target == "" || utf8.RuneCountInString(target) > courier.MaxEscalationTargetChars {
		return fmt.Errorf("escalation target is out of bounds")
	}
	if err := executor.ValidateEscalationBrief(&record.Brief); err != nil {
		return fmt.Errorf("escalation brief is out of bounds: %w", err)
	}
	if record.At.IsZero() {
		return fmt.Errorf("escalation record carries no time")
	}
	if record.CoordinatorPodUID == "" || len(record.CoordinatorPodUID) > 128 {
		return fmt.Errorf("escalation record UID is malformed")
	}
	return nil
}

// sameEscalation reports whether two records of one incarnation's escalation
// carry identical content. Timestamps compare as instants, so the idempotent
// retry of one write resolves cleanly.
func sameEscalation(a, b *courier.Escalation) bool {
	if a.CoordinatorPodUID != b.CoordinatorPodUID || !a.At.Equal(&b.At) || a.Target != b.Target {
		return false
	}
	return reflect.DeepEqual(a.Brief, b.Brief)
}

// sameNoChange reports whether two records of one incarnation's close
// proposal carry identical content. Timestamps compare as instants, so the
// idempotent retry of one write resolves cleanly.
func sameNoChange(a, b *courier.NoChangeClose) bool {
	if a.CoordinatorPodUID != b.CoordinatorPodUID || !a.At.Equal(&b.At) || a.Evidence != b.Evidence {
		return false
	}
	if len(a.Criteria) != len(b.Criteria) {
		return false
	}
	for i := range a.Criteria {
		if a.Criteria[i] != b.Criteria[i] {
			return false
		}
	}
	return true
}

// maxActiveOperations bounds the per-run active-operation set. It is a fixed
// resource bound on delivered status state (the same class as the artifact
// bundle bounds), not a cap on model behavior: concurrent operations are
// single digits by construction.
const maxActiveOperations = 64

// validOperationIdentity checks one operation addition's structural identity:
// the entry must attribute itself to the authenticated control incarnation,
// carry a well-formed operation ID and brief ID, and name its worker pod.
func validOperationIdentity(identity StatusIdentity, addition *OperationAddition) error {
	if !validOperationID(addition.OpID) {
		return fmt.Errorf("operation ID is malformed")
	}
	if !validOperationID(addition.Operation.BriefID) {
		return fmt.Errorf("operation brief ID is malformed")
	}
	if addition.Operation.CoordinatorPodUID != string(identity.ControlPodUID) {
		return fmt.Errorf("operation UID does not match the authenticated control incarnation")
	}
	if addition.Operation.WorkerPodUID == "" {
		return fmt.Errorf("operation carries no worker pod UID")
	}
	return nil
}

// validOperationID reports whether the identifier is a bounded single path
// segment from the same conservative alphabet the harness mints operation and
// brief IDs from.
func validOperationID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, r := range id {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '-', r == '_':
		default:
			return false
		}
	}
	return true
}
