// Package status contains the status-writing contract shared by the operator
// and the coordinator harness.
//
// Status is split deliberately: the operator owns lifecycle and observed-world
// fields, while the harness owns its checkpoint, activity heartbeat, and last
// brief commit. Each writer emits a narrow JSON merge patch against the status
// subresource containing only its own fields, so one writer cannot overwrite
// the other's status and a partial write never removes fields it omitted.
package status

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

// DefaultHeartbeatCadence bounds status writes while successful activity is
// continuous. A caller can provide a shorter cadence for a deployment that
// needs tighter liveness observation.
const DefaultHeartbeatCadence = 15 * time.Second

var (
	ErrNilPatcher = errors.New("status: nil patcher")
	ErrNilWriter  = errors.New("status: nil writer")
)

// PatchWriter is the narrow status transport used by both writers. The patch
// is a JSON merge patch document applied to a CoderRun's status subresource;
// fields absent from the patch are left untouched. Keeping this interface
// small makes status behavior testable without an API server and leaves
// transport/authentication to controller-runtime.
type PatchWriter interface {
	PatchStatus(context.Context, types.NamespacedName, []byte) error
	// PatchStatusFenced applies the same patch only while the named run is
	// still the incarnation identified by uid: a run deleted and recreated
	// under the same name rejects the patch instead of receiving it.
	PatchStatusFenced(context.Context, types.NamespacedName, []byte, string) error
	// PatchStatusObserved applies the same patch only while the named run is
	// still the incarnation identified by uid and its resource version has
	// not moved on: any writer that touched the run between the caller's
	// read and this write rejects the patch instead of receiving it. An
	// empty resource version conditions on the uid alone.
	PatchStatusObserved(context.Context, types.NamespacedName, []byte, string, string) error
}

// KubePatchWriter adapts a controller-runtime client to PatchWriter. Status
// is patched through the status subresource with a JSON merge patch.
type KubePatchWriter struct {
	Client client.Client
}

// PatchStatus merges a status-subresource patch into the named CoderRun. The
// payload must contain only the caller's owned status fields under "status".
func (w KubePatchWriter) PatchStatus(ctx context.Context, name types.NamespacedName, patch []byte) error {
	if w.Client == nil {
		return ErrNilPatcher
	}
	if name.Name == "" {
		return fmt.Errorf("status: empty object name")
	}
	return w.patchStatus(ctx, name, types.MergePatchType, patch)
}

// PatchStatusFenced merges a status patch only into the run incarnation the
// caller observed. The merge document is sent as an RFC 6902 document whose
// first operation tests metadata.uid, so a run deleted and recreated under
// the same name between the caller's read and this write rejects the patch
// instead of receiving it. The document carries whole field values, so add
// operations reproduce the merge patch's effect.
//
// A run nobody has written to yet has no status member at all, and an RFC
// 6902 add operation requires its parent to exist. When the API server
// rejects the document for that reason, the writer creates the status member
// and the caller's fields in one document that tests the run's uid and the
// resource version it observed.
func (w KubePatchWriter) PatchStatusFenced(ctx context.Context, name types.NamespacedName, patch []byte, uid string) error {
	if w.Client == nil {
		return ErrNilPatcher
	}
	if name.Name == "" {
		return fmt.Errorf("status: empty object name")
	}
	if uid == "" {
		// A run observed through the API always carries a UID; without one
		// there is no identity to condition on.
		return w.PatchStatus(ctx, name, patch)
	}
	document, err := fencedPatchDocument(patch, uid)
	if err != nil {
		return err
	}
	err = w.patchStatus(ctx, name, types.JSONPatchType, document)
	if err == nil {
		return nil
	}
	// Only a client-side rejection can be the missing-parent case; every other
	// failure belongs to the API server or the transport.
	if !apierrors.IsInvalid(err) && !apierrors.IsBadRequest(err) {
		return err
	}
	return w.recoverMissingStatus(ctx, name, patch, uid, err)
}

// PatchStatusObserved merges a status patch only into the run incarnation the
// caller observed, rejecting the patch when the run's resource version moved
// on between the caller's read and this write. The merge document is sent as
// an RFC 6902 document whose leading operations test metadata.uid and
// metadata.resourceVersion: a run deleted and recreated under the same name
// fails the UID test, and a run any writer touched in the meantime — an
// annotation ingress, a status field, anything — fails the resource-version
// test instead of receiving the patch. An empty resource version conditions
// on the UID alone.
//
// The missing-status recovery is the fenced write's: the recovery document
// tests the UID and the live resource version, so a run another writer
// touched in the meantime rejects recovery too.
func (w KubePatchWriter) PatchStatusObserved(ctx context.Context, name types.NamespacedName, patch []byte, uid, resourceVersion string) error {
	if w.Client == nil {
		return ErrNilPatcher
	}
	if name.Name == "" {
		return fmt.Errorf("status: empty object name")
	}
	if uid == "" {
		// A run observed through the API always carries a UID; without one
		// there is no identity to condition on.
		return w.PatchStatus(ctx, name, patch)
	}
	document, err := observedPatchDocument(patch, uid, resourceVersion)
	if err != nil {
		return err
	}
	err = w.patchStatus(ctx, name, types.JSONPatchType, document)
	if err == nil {
		return nil
	}
	if !apierrors.IsInvalid(err) && !apierrors.IsBadRequest(err) {
		return err
	}
	return w.recoverMissingStatus(ctx, name, patch, uid, err)
}

// recoverMissingStatus retries a fenced write the API server rejected. The
// rejection cannot be read apart from a failed uid test — both surface as a
// rejected request — so the live object decides. A run that is a different
// incarnation, or that already carries a status member, keeps the original
// rejection: the fence held, and the run must not be mutated. Only the
// observed incarnation with no status member gets the member created.
//
// The member and the caller's fields are created by one document, not by a
// seed write and a retry: a seed write carries no precondition, so a run
// replaced under the same name between the live read and the write would take
// the seed. The recovery document tests the uid and the resource version the
// live read observed, so a replaced run — or one another writer touched in the
// meantime — rejects the whole document instead of taking it.
func (w KubePatchWriter) recoverMissingStatus(ctx context.Context, name types.NamespacedName, patch []byte, uid string, patchErr error) error {
	live := &unstructured.Unstructured{}
	live.SetGroupVersionKind(courierv1alpha1.GroupVersion.WithKind("CoderRun"))
	if err := w.Client.Get(ctx, name, live); err != nil {
		return patchErr
	}
	if string(live.GetUID()) != uid {
		return patchErr
	}
	// A status member that is present but null is as good as absent: the
	// fields cannot be added under it, so the whole member is replaced.
	if member, ok := live.Object["status"]; ok && member != nil {
		return patchErr
	}
	document, err := missingStatusPatchDocument(patch, uid, live.GetResourceVersion())
	if err != nil {
		return err
	}
	return w.patchStatus(ctx, name, types.JSONPatchType, document)
}

// patchStatus sends a raw patch to the named run's status subresource.
func (w KubePatchWriter) patchStatus(ctx context.Context, name types.NamespacedName, patchType types.PatchType, data []byte) error {
	obj := &courierv1alpha1.CoderRun{}
	obj.Namespace = name.Namespace
	obj.Name = name.Name
	return w.Client.Status().Patch(ctx, obj, client.RawPatch(patchType, data))
}

// patchOperation is one RFC 6902 operation.
type patchOperation struct {
	Op    string          `json:"op"`
	Path  string          `json:"path"`
	Value json.RawMessage `json:"value,omitempty"`
}

// fencedPatchDocument turns a status merge document into an RFC 6902
// document whose first operation tests the run's UID and whose remaining
// operations add each status field whole. A failing test rejects the patch.
func fencedPatchDocument(mergePatch []byte, uid string) ([]byte, error) {
	return observedPatchDocument(mergePatch, uid, "")
}

// observedPatchDocument turns a status merge document into an RFC 6902
// document whose leading operations test the run's UID and — when a resource
// version is supplied — the resource version the caller observed, and whose
// remaining operations add each status field whole. A failing test rejects
// the patch: a run replaced under the same name fails the UID test, and a run
// any writer touched in the meantime — an annotation ingress, a status field,
// anything — fails the resource-version test instead of receiving the patch.
func observedPatchDocument(mergePatch []byte, uid, resourceVersion string) ([]byte, error) {
	fields, err := statusFields(mergePatch)
	if err != nil {
		return nil, err
	}
	uidValue, err := json.Marshal(uid)
	if err != nil {
		return nil, fmt.Errorf("status: encode uid precondition: %w", err)
	}
	operations := []patchOperation{{Op: "test", Path: "/metadata/uid", Value: uidValue}}
	if resourceVersion != "" {
		rvValue, err := json.Marshal(resourceVersion)
		if err != nil {
			return nil, fmt.Errorf("status: encode resource version precondition: %w", err)
		}
		operations = append(operations, patchOperation{Op: "test", Path: "/metadata/resourceVersion", Value: rvValue})
	}
	pointerEscape := strings.NewReplacer("~", "~0", "/", "~1")
	for field, value := range fields {
		operations = append(operations, patchOperation{
			Op:    "add",
			Path:  "/status/" + pointerEscape.Replace(field),
			Value: value,
		})
	}
	return json.Marshal(operations)
}

// missingStatusPatchDocument turns a status merge document into the RFC 6902
// document that creates a run's status member and the caller's fields in one
// write. The member does not exist yet, so the fields cannot be added under
// it one by one; the whole member is added instead, which carries the
// caller's fields whole.
//
// The document tests the run's UID and the resource version the live read
// observed before it adds anything. A run replaced under the same name fails
// the UID test, and a run another writer touched in the meantime fails the
// resource-version test, so neither takes the write.
func missingStatusPatchDocument(mergePatch []byte, uid, resourceVersion string) ([]byte, error) {
	fields, err := statusFields(mergePatch)
	if err != nil {
		return nil, err
	}
	if fields == nil {
		fields = map[string]json.RawMessage{}
	}
	value, err := json.Marshal(fields)
	if err != nil {
		return nil, fmt.Errorf("status: encode status: %w", err)
	}
	uidValue, err := json.Marshal(uid)
	if err != nil {
		return nil, fmt.Errorf("status: encode uid precondition: %w", err)
	}
	resourceVersionValue, err := json.Marshal(resourceVersion)
	if err != nil {
		return nil, fmt.Errorf("status: encode resource version precondition: %w", err)
	}
	operations := []patchOperation{
		{Op: "test", Path: "/metadata/uid", Value: uidValue},
		{Op: "test", Path: "/metadata/resourceVersion", Value: resourceVersionValue},
		{Op: "add", Path: "/status", Value: value},
	}
	return json.Marshal(operations)
}

// statusFields decodes the status fields a merge document carries.
func statusFields(mergePatch []byte) (map[string]json.RawMessage, error) {
	var document struct {
		Status map[string]json.RawMessage `json:"status"`
	}
	if err := json.Unmarshal(mergePatch, &document); err != nil {
		return nil, fmt.Errorf("status: decode merge patch: %w", err)
	}
	return document.Status, nil
}

// OperatorPatch contains only fields owned by the operator: lifecycle and
// observed-world fields. Empty values are omitted, which is appropriate for
// additive observed status and avoids clearing harness-owned fields or
// previously published operator fields. Branch, HeadRepo, HeadSHA,
// CheckFingerprint, FailedCheckFingerprint, and Restarts are pointers because the operator must be
// able to clear them back to their zero values — a failed launch discards a
// stale resolved branch and head identity, a pending or reshaped check
// observation discards stale green evidence, and a run that demonstrates
// liveness resets its consecutive-crashloop counter to 0 — which omitempty on
// a plain string or int cannot express: omitempty on a pointer omits only
// nil, so a pointer to zero is still emitted. AdmittedAt, StartedAt,
// FinishedAt, WaitDuration, and RunDuration are set-once: they are emitted
// only on the transition from empty to set, so a nil or empty value is
// omitted and a patch can never clear a recorded timestamp.
type OperatorPatch struct {
	Phase                   courierv1alpha1.Phase `json:"phase,omitempty"`
	Branch                  *string               `json:"branch,omitempty"`
	HeadRepo                *string               `json:"headRepo,omitempty"`
	HeadSHA                 *string               `json:"headSHA,omitempty"`
	VerifiedPublicationHead *string               `json:"verifiedPublicationHead,omitempty"`
	// NoChangeSettleHeadSHA is the PR head the already-addressed no-change
	// settlement's evidence reading observed, recorded at settlement so a
	// delayed report retry re-reads the forge against the certified head.
	// Emitted only when set, so a patch never clears a recorded settle head.
	NoChangeSettleHeadSHA *string `json:"noChangeSettleHeadSHA,omitempty"`
	// ReviewerFollowUp is the durable record of the one bounded reviewer
	// follow-up a declared no-change run posted for answered reviewer
	// questions (#1118). It is set once — the follow-up posts exactly once —
	// and never cleared, so a patch can never make the wait re-post.
	// +optional
	ReviewerFollowUp *courierv1alpha1.ReviewerFollowUpRecord `json:"reviewerFollowUp,omitempty"`
	// NoChangeSettleRetrySince anchors the bounded verification-only retry of
	// a declared no-change settlement's forge read: the first read that never
	// completed transiently (#1136). The window is anchored by the first
	// incomplete read and cleared when a repair replaces the head it bounded,
	// so a spent anchor never parks a run that has moved on.
	NoChangeSettleRetrySince *metav1.Time                             `json:"noChangeSettleRetrySince,omitempty"`
	PR                       string                                   `json:"pr,omitempty"`
	WorkspaceSafety          *courierv1alpha1.WorkspaceSafetyEvidence `json:"workspaceSafety,omitempty"`
	// WorkspaceLoss is the operator-owned durable receipt that a
	// capacity-exhaustion run's workspace is no longer accessible (#1175). It
	// is set once — the first observation is final — and never cleared, so a
	// patch can never re-stamp or remove a recorded loss.
	// +optional
	WorkspaceLoss *courierv1alpha1.WorkspaceLossRecord `json:"workspaceLoss,omitempty"`
	// SourceReceipt is replaceable: a re-claim rotates the source fencing
	// token and the caller re-emits the changed value so settlement fences
	// against the live claim (#388). It is emitted only when non-empty, so a
	// patch never clears a persisted receipt.
	SourceReceipt *string `json:"sourceReceipt,omitempty"`
	// AdmittedAt is set once, when the run leaves Pending past the lane
	// capacity/suspend gate.
	AdmittedAt *metav1.Time `json:"admittedAt,omitempty"`
	// StartedAt is set once, when the coordinator container first ran.
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// FinishedAt is set once, when the run reaches a terminal phase.
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`
	// PhaseEnteredAt is replaceable, not set-once: it is re-emitted on every
	// phase change so the persisted marker always matches the current phase.
	// Like the other replaceable fields, the diff is on non-nil inequality.
	PhaseEnteredAt *metav1.Time `json:"phaseEnteredAt,omitempty"`
	// WaitDuration is set once, when StartedAt is recorded.
	WaitDuration string `json:"waitDuration,omitempty"`
	// RunDuration is set once, when FinishedAt is recorded.
	RunDuration                     string  `json:"runDuration,omitempty"`
	CheckFingerprint                *string `json:"checkFingerprint,omitempty"`
	FailedCheckFingerprint          *string `json:"failedCheckFingerprint,omitempty"`
	DeclaredNoChange                *bool   `json:"declaredNoChange,omitempty"`
	LifecycleReportRetryToken       *string `json:"lifecycleReportRetryToken,omitempty"`
	LifecycleReportActiveRetryToken *string `json:"lifecycleReportActiveRetryToken,omitempty"`
	Restarts                        *int    `json:"restarts,omitempty"`
	// PublicationPolicy is the operator-resolved immutable publication
	// destination, persisted once at secure admission. The caller enforces
	// set-once semantics: the operator only emits the field when the run's
	// status has no policy yet, and never mutates a persisted one.
	// +optional
	PublicationPolicy *courierv1alpha1.PublicationPolicy `json:"publicationPolicy,omitempty"`
	// SkillPins is the run's pinned skill-bundle set (#658), persisted once
	// at secure admission beside the publication policy. The caller enforces
	// set-once semantics like PublicationPolicy's. It is a pointer to a
	// slice because an empty selection is a legitimate pin: omitempty on a
	// plain slice would drop an empty set instead of persisting it, and a
	// pin that can vanish is no pin at all.
	// +optional
	SkillPins *[]courierv1alpha1.SkillPin `json:"skillPins,omitempty"`
	// Telemetry is the compact per-run summary the operator persists from
	// the coordinator's termination handoff (#172). Pointer so it is emitted
	// only when set and cleared only by an explicit write.
	Telemetry *courierv1alpha1.RunTelemetry `json:"telemetry,omitempty"`
	// TerminalDiagnostic is the operator-owned durable terminal runtime
	// diagnostic (#272). It is set once at terminalization and never cleared.
	// +optional
	TerminalDiagnostic *courierv1alpha1.TerminalDiagnostic `json:"terminalDiagnostic,omitempty"`
	// Escalation is the operator-owned durable record of an escalated ending
	// (#930): the target the unresolved design question was routed to and the
	// coordinator's bounded brief. The settling transition writes the record
	// it stamped, whole, even over the control's fenced pre-exit write — At
	// is when the operator recorded the escalation. The clears are
	// supersession — a record fenced to a different coordinator belongs to an
	// ending that was never observed, and a replacement incarnation's
	// terminal classification drops it so status describes only the ending
	// the run actually settled.
	// +optional
	Escalation *courierv1alpha1.Escalation `json:"escalation,omitempty"`
	// ControlRequest is the operator-owned fenced control request (#238).
	// It is raw JSON rather than a typed pointer because the field is
	// replaceable, not set-once: a changed value replaces the record and an
	// explicit JSON null clears it — an omitted field alone cannot clear a
	// nested object under merge-patch semantics. Set it with
	// SetControlRequest or ClearControlRequest rather than by hand.
	// +optional
	ControlRequest json.RawMessage `json:"controlRequest,omitempty"`
	// ControlRequestAck is the operator-side view of the harness-owned
	// acknowledgement (#238). Raw for the same reason as ControlRequest: the
	// operator may only clear it (relaunch and terminalization disarm the
	// control pair), never write a record.
	// +optional
	ControlRequestAck json.RawMessage `json:"controlRequestAck,omitempty"`
	// LastControlRequestID is the withdrawal-resistant memory of the most
	// recent soft-stop request the controller observed on the annotation:
	// emitted when the observed value changes to a non-empty one and never
	// cleared, so a withdrawal cannot revert the action lineage to the
	// no-request digest.
	// +optional
	LastControlRequestID string `json:"lastControlRequestId,omitempty"`
	// LastControlRequestAt stamps when the controller observed
	// LastControlRequestID, ordering that memory against the action
	// API's stamped last-accepted annotation.
	// +optional
	LastControlRequestAt string `json:"lastControlRequestAt,omitempty"`
	// LastControlRequestSequence is the resource version of the read that
	// supplied the observation, the primary ordering key when both
	// memories carry it.
	// +optional
	LastControlRequestSequence string `json:"lastControlRequestSequence,omitempty"`
	// LastControlRequestWithdrawn is true once the controller has advanced the retained occurrence for a withdrawal of LastControlRequestID.
	// +optional
	LastControlRequestWithdrawn *bool `json:"lastControlRequestWithdrawn,omitempty"`
	// Conditions is the operator-owned condition set, raw for the same
	// merge-patch reason: removing the last condition requires an explicit
	// null, which an omitted empty slice cannot express. Set it with
	// SetConditions rather than by hand.
	// +optional
	Conditions json.RawMessage `json:"conditions,omitempty"`
	// CIPark is the operator-owned park record (#475). The pointer carries
	// the record when it is set; a cleared record is expressed by
	// ClearCIPark, because a merge patch removes a nested object only when
	// the patch carries an explicit null.
	// +optional
	CIPark *courierv1alpha1.CIParkState `json:"cipark,omitempty"`
	// CapacityPark is the operator-owned resumable-capacity-park record (#934).
	// It follows the same clear semantics as CIPark.
	// +optional
	CapacityPark *courierv1alpha1.CapacityParkState `json:"capacityPark,omitempty"`
	// CIRepair is the operator-owned repair context (#494). It follows the
	// same clear semantics as CIPark: assign the pointer to set the record
	// and call ClearCIRepair to remove it.
	// +optional
	CIRepair *courierv1alpha1.CIRepairContext `json:"ciRepair,omitempty"`
	// CISettlement is the operator-owned pending settlement record (#475). It
	// follows the same clear semantics as CIRepair: assign the pointer to set
	// the record and call ClearCISettlement to remove it.
	// +optional
	CISettlement *courierv1alpha1.CISettlement `json:"ciSettlement,omitempty"`
	// CIParkDeferral is the operator-owned pending park-notice record (#475).
	// It follows the same clear semantics as CIRepair: assign the pointer to
	// set the record and call ClearCIParkDeferral to remove it.
	// +optional
	CIParkDeferral *courierv1alpha1.CIParkDeferral `json:"ciparkDeferral,omitempty"`
	// CIParkRelease is the operator-owned pending deferral-release record
	// (#534). It follows the same clear semantics as CIRepair: assign the
	// pointer to set the record and call ClearCIParkRelease to remove it.
	// +optional
	CIParkRelease *courierv1alpha1.CIParkRelease `json:"ciparkRelease,omitempty"`

	// RetryRequest is the operator-owned explicit-retry record (#97/#606). It is
	// replaceable across request lifetimes but never cleared once set — a settled
	// record is durable audit state, and a fresh request replaces it wholesale —
	// so unlike CIPark it needs no explicit-null clear path. The record's own
	// serialization always carries reason and settledAt so a replacement clears a
	// predecessor's stale sub-keys under a JSON merge patch.
	// +optional
	RetryRequest *courierv1alpha1.RetryRequest `json:"retryRequest,omitempty"`
	// LastRetryRequestID is the withdrawal-resistant memory of the most
	// recent retry request the controller observed on the annotation:
	// emitted when the observed value changes to a non-empty one and never
	// cleared, so a withdrawal cannot revert the action lineage to an
	// older durable record.
	// +optional
	LastRetryRequestID string `json:"lastRetryRequestId,omitempty"`
	// LastRetryRequestAt stamps when the controller observed
	// LastRetryRequestID, ordering that memory against the action
	// API's stamped last-accepted annotation.
	// +optional
	LastRetryRequestAt string `json:"lastRetryRequestAt,omitempty"`
	// LastRetryRequestSequence is the resource version of the read that
	// supplied the observation, the primary ordering key when both
	// memories carry it.
	// +optional
	LastRetryRequestSequence string `json:"lastRetryRequestSequence,omitempty"`
	// LastRetryRequestWithdrawn is true once the controller has advanced the retained occurrence for a withdrawal of LastRetryRequestID.
	// +optional
	LastRetryRequestWithdrawn *bool `json:"lastRetryRequestWithdrawn,omitempty"`

	// clearCIPark, clearCIRepair, clearCISettlement, clearCIParkDeferral,
	// clearNoChangeSettleRetrySince, and clearEscalation distinguish a record
	// the operator cleared from a record it never mentioned: only the former
	// may be encoded as an explicit null, because an omitted key leaves the
	// persisted record untouched.
	clearCIPark                   bool
	clearCapacityPark             bool
	clearTerminalDiagnostic       bool
	clearCIRepair                 bool
	clearCISettlement             bool
	clearCIParkDeferral           bool
	clearNoChangeSettleRetrySince bool
	clearCIParkRelease            bool
	clearEscalation               bool
}

// MarshalJSON encodes the operator patch. The clearable records — CIPark,
// CIRepair, and the rest — are nested objects the operator must be able to
// clear, and a JSON merge patch removes a key only when the patch carries an
// explicit null — an omitted key leaves the record untouched. A plain pointer
// cannot express that third state, so the clearable records are encoded here:
// the typed pointer carries the record and the cleared flag carries the
// explicit null. Every other field keeps the default encoding.
func (p OperatorPatch) MarshalJSON() ([]byte, error) {
	type alias OperatorPatch
	document := struct {
		alias
		CIPark                   json.RawMessage `json:"cipark,omitempty"`
		CapacityPark             json.RawMessage `json:"capacityPark,omitempty"`
		TerminalDiagnostic       json.RawMessage `json:"terminalDiagnostic,omitempty"`
		CIRepair                 json.RawMessage `json:"ciRepair,omitempty"`
		CISettlement             json.RawMessage `json:"ciSettlement,omitempty"`
		CIParkDeferral           json.RawMessage `json:"ciparkDeferral,omitempty"`
		CIParkRelease            json.RawMessage `json:"ciparkRelease,omitempty"`
		NoChangeSettleRetrySince json.RawMessage `json:"noChangeSettleRetrySince,omitempty"`
		Escalation               json.RawMessage `json:"escalation,omitempty"`
	}{alias: alias(p)}
	// The set flag is computed from the typed pointer before it enters the
	// any-typed record slot: an interface holding a typed nil pointer is not
	// == nil, so the pointer's own nil-ness must be decided here.
	for _, clearable := range []struct {
		dst     *json.RawMessage
		set     bool
		record  any
		clear   bool
		name    string
		marshal func(any) ([]byte, error)
	}{
		{&document.CIPark, p.CIPark != nil, p.CIPark, p.clearCIPark, "cipark", json.Marshal},
		{&document.CapacityPark, p.CapacityPark != nil, p.CapacityPark, p.clearCapacityPark, "capacityPark", json.Marshal},
		{&document.TerminalDiagnostic, p.TerminalDiagnostic != nil, p.TerminalDiagnostic, p.clearTerminalDiagnostic, "terminalDiagnostic", json.Marshal},
		{&document.CIRepair, p.CIRepair != nil, p.CIRepair, p.clearCIRepair, "ciRepair", json.Marshal},
		{&document.CISettlement, p.CISettlement != nil, p.CISettlement, p.clearCISettlement, "ciSettlement", json.Marshal},
		{&document.CIParkDeferral, p.CIParkDeferral != nil, p.CIParkDeferral, p.clearCIParkDeferral, "ciparkDeferral", json.Marshal},
		{&document.CIParkRelease, p.CIParkRelease != nil, p.CIParkRelease, p.clearCIParkRelease, "ciparkRelease", json.Marshal},
		{&document.NoChangeSettleRetrySince, p.NoChangeSettleRetrySince != nil, p.NoChangeSettleRetrySince, p.clearNoChangeSettleRetrySince, "noChangeSettleRetrySince", json.Marshal},
		{&document.Escalation, p.Escalation != nil, p.Escalation, p.clearEscalation, "escalation", marshalEscalationPatch},
	} {
		if !clearable.set {
			if clearable.clear {
				*clearable.dst = json.RawMessage("null")
			}
			continue
		}
		encoded, err := clearable.marshal(clearable.record)
		if err != nil {
			return nil, fmt.Errorf("status: encode %s: %w", clearable.name, err)
		}
		*clearable.dst = encoded
	}
	return json.Marshal(document)
}

// escalationPatchForm renders the escalation record for a patch with every
// field present. The API type's omitempty tags suit storage, but under a
// merge patch an omitted empty field leaves the previous record's value
// standing: when the operator replaces a fuller pre-exit brief with the
// shorter one the handoff carried, the stale alternatives, evidence, and
// work fields would survive. The patch form makes every field explicit —
// empty strings overwrite, and a nil alternatives list marshals as null,
// which removes the key — so the stored record is exactly the record the
// operator stamped.
type escalationPatchForm struct {
	Target            string                   `json:"target"`
	Brief             escalationBriefPatchForm `json:"brief"`
	CoordinatorPodUID string                   `json:"coordinatorPodUID"`
	At                metav1.Time              `json:"at"`
}

type escalationBriefPatchForm struct {
	DecisionNeeded         string   `json:"decisionNeeded"`
	AlternativesConsidered []string `json:"alternativesConsidered"`
	Evidence               string   `json:"evidence"`
	WorkCompleted          string   `json:"workCompleted"`
}

func marshalEscalationPatch(record any) ([]byte, error) {
	escalation, ok := record.(*courierv1alpha1.Escalation)
	if !ok || escalation == nil {
		return json.Marshal(record)
	}
	return json.Marshal(escalationPatchForm{
		Target: escalation.Target,
		Brief: escalationBriefPatchForm{
			DecisionNeeded:         escalation.Brief.DecisionNeeded,
			AlternativesConsidered: escalation.Brief.AlternativesConsidered,
			Evidence:               escalation.Brief.Evidence,
			WorkCompleted:          escalation.Brief.WorkCompleted,
		},
		CoordinatorPodUID: escalation.CoordinatorPodUID,
		At:                escalation.At,
	})
}

// ClearCIPark emits an explicit JSON null for the park record, clearing it:
// a merge patch leaves an omitted nested object untouched, so only null
// removes it.
func (p *OperatorPatch) ClearCIPark() {
	p.CIPark = nil
	p.clearCIPark = true
}

// ClearCIRepair emits an explicit JSON null for the repair context, clearing
// it: a merge patch leaves an omitted nested object untouched, so only null
// removes it.
// ClearCapacityPark emits an explicit JSON null for the capacity-park record.
func (p *OperatorPatch) ClearCapacityPark() {
	p.CapacityPark = nil
	p.clearCapacityPark = true
}

// ClearTerminalDiagnostic emits an explicit JSON null for the terminal
// diagnostic, used only when a capacity park resumes the same run.
func (p *OperatorPatch) ClearTerminalDiagnostic() {
	p.TerminalDiagnostic = nil
	p.clearTerminalDiagnostic = true
}

func (p *OperatorPatch) ClearCIRepair() {
	p.CIRepair = nil
	p.clearCIRepair = true
}

// ClearCISettlement emits an explicit JSON null for the pending settlement
// record, clearing it: a merge patch leaves an omitted nested object
// untouched, so only null removes it.
func (p *OperatorPatch) ClearCISettlement() {
	p.CISettlement = nil
	p.clearCISettlement = true
}

// ClearCIParkDeferral emits an explicit JSON null for the pending park-notice
// record, clearing it: a merge patch leaves an omitted nested object
// untouched, so only null removes it.
func (p *OperatorPatch) ClearCIParkDeferral() {
	p.CIParkDeferral = nil
	p.clearCIParkDeferral = true
}

// ClearCIParkRelease emits an explicit JSON null for the pending
// deferral-release record, clearing it: a merge patch leaves an omitted
// nested object untouched, so only null removes it.
func (p *OperatorPatch) ClearCIParkRelease() {
	p.CIParkRelease = nil
	p.clearCIParkRelease = true
}

// ClearNoChangeSettleRetrySince emits an explicit JSON null for the anchored
// retry window, clearing it: a merge patch leaves an omitted key untouched,
// so only null removes it.
func (p *OperatorPatch) ClearNoChangeSettleRetrySince() {
	p.NoChangeSettleRetrySince = nil
	p.clearNoChangeSettleRetrySince = true
}

// ClearEscalation emits an explicit JSON null for the escalation record,
// clearing it: a merge patch leaves an omitted nested object untouched, so
// only null removes it. The one clear is supersession (#930) — a replacement
// incarnation's terminal classification drops a record fenced to a different
// coordinator, whose exit was never observed.
func (p *OperatorPatch) ClearEscalation() {
	p.Escalation = nil
	p.clearEscalation = true
}

// SetControlRequest encodes one operator control request into the patch,
// replacing any previously recorded record when the patch is applied.
func (p *OperatorPatch) SetControlRequest(record courierv1alpha1.ControlRequest) error {
	data, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("status: encode control request: %w", err)
	}
	p.ControlRequest = data
	return nil
}

// ClearControlRequest emits an explicit JSON null for the control request,
// clearing the record: a merge patch leaves omitted fields untouched, so only
// null removes a nested object.
func (p *OperatorPatch) ClearControlRequest() {
	p.ControlRequest = json.RawMessage("null")
}

// SetControlRequestAck encodes an acknowledgement into the patch. The
// operator clears acknowledgements only (the harness writes them through the
// broker); the patch path exists so a disarm can clear a stale record.
func (p *OperatorPatch) SetControlRequestAck(ack courierv1alpha1.ControlRequestAck) error {
	data, err := json.Marshal(ack)
	if err != nil {
		return fmt.Errorf("status: encode control request acknowledgement: %w", err)
	}
	p.ControlRequestAck = data
	return nil
}

// ClearControlRequestAck emits an explicit JSON null for the acknowledgement.
func (p *OperatorPatch) ClearControlRequestAck() {
	p.ControlRequestAck = json.RawMessage("null")
}

// SetConditions encodes the operator-owned condition set. An empty set emits
// an explicit null: the conditions array is replaced wholesale by a merge
// patch, and removing the last condition requires more than an omitted
// (empty and therefore dropped) slice.
func (p *OperatorPatch) SetConditions(conditions []metav1.Condition) error {
	if len(conditions) == 0 {
		p.Conditions = json.RawMessage("null")
		return nil
	}
	data, err := json.Marshal(conditions)
	if err != nil {
		return fmt.Errorf("status: encode conditions: %w", err)
	}
	p.Conditions = data
	return nil
}

// HarnessPatch contains only fields owned by the coordinator harness: its
// checkpoint, its activity heartbeat, and the last brief commit it published.
type HarnessPatch struct {
	Checkpoint *courierv1alpha1.Checkpoint `json:"checkpoint,omitempty"`
	Heartbeat  *courierv1alpha1.Heartbeat  `json:"heartbeat,omitempty"`
	LastCommit string                      `json:"lastCommit,omitempty"`
	// ControlRequestAck is the harness-owned acknowledgement of the control
	// request this incarnation served (#238). The broker's trusted status
	// listener fences it to a matching live operator request.
	// +optional
	ControlRequestAck *courierv1alpha1.ControlRequestAck `json:"controlRequestAck,omitempty"`
}

// OperatorWriter writes only operator-owned status fields.
type OperatorWriter struct {
	patcher PatchWriter
}

// NewOperatorWriter constructs an operator status writer.
func NewOperatorWriter(patcher PatchWriter) *OperatorWriter {
	return &OperatorWriter{patcher: patcher}
}

// Patch merges operator-owned status fields into the named run.
func (w *OperatorWriter) Patch(ctx context.Context, name types.NamespacedName, fields OperatorPatch) error {
	if w == nil || w.patcher == nil {
		return ErrNilWriter
	}
	patch, err := marshalPatch(name, fields)
	if err != nil {
		return err
	}
	return w.patcher.PatchStatus(ctx, name, patch)
}

// PatchFenced merges operator-owned status fields into the named run only if
// it is still the incarnation identified by uid.
func (w *OperatorWriter) PatchFenced(ctx context.Context, name types.NamespacedName, fields OperatorPatch, uid string) error {
	if w == nil || w.patcher == nil {
		return ErrNilWriter
	}
	patch, err := marshalPatch(name, fields)
	if err != nil {
		return err
	}
	return w.patcher.PatchStatusFenced(ctx, name, patch, uid)
}

// PatchObserved merges operator-owned status fields into the named run only
// while it is still the incarnation identified by uid and its resource
// version has not moved on since the caller's read.
func (w *OperatorWriter) PatchObserved(ctx context.Context, name types.NamespacedName, fields OperatorPatch, uid, resourceVersion string) error {
	if w == nil || w.patcher == nil {
		return ErrNilWriter
	}
	patch, err := marshalPatch(name, fields)
	if err != nil {
		return err
	}
	return w.patcher.PatchStatusObserved(ctx, name, patch, uid, resourceVersion)
}

// HarnessWriter writes only harness-owned status fields.
type HarnessWriter struct {
	patcher PatchWriter
}

// NewHarnessWriter constructs a harness status writer.
func NewHarnessWriter(patcher PatchWriter) *HarnessWriter {
	return &HarnessWriter{patcher: patcher}
}

// Patch merges harness-owned status fields into the named run.
func (w *HarnessWriter) Patch(ctx context.Context, name types.NamespacedName, fields HarnessPatch) error {
	if w == nil || w.patcher == nil {
		return ErrNilWriter
	}
	patch, err := marshalPatch(name, fields)
	if err != nil {
		return err
	}
	return w.patcher.PatchStatus(ctx, name, patch)
}

// Checkpoint persists a checkpoint without touching the heartbeat or any
// operator-owned status field.
func (w *HarnessWriter) Checkpoint(ctx context.Context, name types.NamespacedName, checkpoint *courierv1alpha1.Checkpoint) error {
	return w.Patch(ctx, name, HarnessPatch{Checkpoint: checkpoint})
}

// Heartbeat persists a heartbeat without touching the checkpoint or any
// operator-owned status field.
func (w *HarnessWriter) Heartbeat(ctx context.Context, name types.NamespacedName, heartbeat *courierv1alpha1.Heartbeat) error {
	return w.Patch(ctx, name, HarnessPatch{Heartbeat: heartbeat})
}

// mergePatch is the JSON merge patch document for a status subresource. Only
// the status fields are present: the object is identified by the patch
// request, so the body never carries identity that a merge could misapply.
type mergePatch struct {
	Status interface{} `json:"status"`
}

func marshalPatch(name types.NamespacedName, fields interface{}) ([]byte, error) {
	if name.Name == "" {
		return nil, fmt.Errorf("status: empty object name")
	}
	return json.Marshal(mergePatch{Status: fields})
}

// Clock is the small time dependency needed by Heartbeat. Tests can provide a
// deterministic clock without sleeping.
type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

// Heartbeat records successful activity and coalesces writes to at most one
// status patch per cadence. The caller should invoke Record only after a
// successful model stream chunk or tool boundary; failed attempts must not
// keep a run alive.
//
// This legacy reporter always records an empty coordinatorPodUID: the
// §6 trusted path in internal/harness is the only writer that supplies
// one. The run API requires a non-empty value (CRD minLength=1), so its
// writes are rejected; the reporter is inert against the CRD and exists
// only for this package's own tests.
type Heartbeat struct {
	writer  *HarnessWriter
	name    types.NamespacedName
	clock   Clock
	cadence time.Duration

	coordinatorPodUID string

	mu          sync.Mutex
	lastWritten time.Time
	pending     *courierv1alpha1.Heartbeat
}

// NewHeartbeat constructs a coalescing heartbeat reporter. A non-positive
// cadence uses DefaultHeartbeatCadence.
func NewHeartbeat(writer *HarnessWriter, name types.NamespacedName, clock Clock, cadence time.Duration) *Heartbeat {
	if clock == nil {
		clock = realClock{}
	}
	if cadence <= 0 {
		cadence = DefaultHeartbeatCadence
	}
	return &Heartbeat{
		writer:  writer,
		name:    name,
		clock:   clock,
		cadence: cadence,
	}
}

// Record records a successful activity kind. The first activity is written
// immediately. Further activity is coalesced until cadence has elapsed, at
// which point the newest activity is written. A failed write is not counted,
// so the next activity retries it.
func (h *Heartbeat) Record(ctx context.Context, kind string) error {
	if h == nil || h.writer == nil {
		return ErrNilWriter
	}
	now := h.clock.Now()
	heartbeat := &courierv1alpha1.Heartbeat{
		At:                metav1.NewTime(now),
		Kind:              kind,
		CoordinatorPodUID: h.coordinatorPodUID,
	}

	h.mu.Lock()
	h.pending = heartbeat
	if !h.lastWritten.IsZero() && now.Sub(h.lastWritten) < h.cadence {
		h.mu.Unlock()
		return nil
	}
	err := h.writer.Heartbeat(ctx, h.name, h.pending)
	if err == nil {
		h.lastWritten = now
		h.pending = nil
	}
	h.mu.Unlock()
	return err
}
