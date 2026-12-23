package status

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

type recordedPatch struct {
	name  types.NamespacedName
	patch []byte
}

type fakePatcher struct {
	patches []recordedPatch
	err     error
}

func (f *fakePatcher) PatchStatus(_ context.Context, name types.NamespacedName, patch []byte) error {
	f.patches = append(f.patches, recordedPatch{
		name:  name,
		patch: append([]byte(nil), patch...),
	})
	return f.err
}

func (f *fakePatcher) PatchStatusFenced(_ context.Context, name types.NamespacedName, patch []byte, _ string) error {
	f.patches = append(f.patches, recordedPatch{
		name:  name,
		patch: append([]byte(nil), patch...),
	})
	return f.err
}

func (f *fakePatcher) PatchStatusObserved(_ context.Context, name types.NamespacedName, patch []byte, _, _ string) error {
	f.patches = append(f.patches, recordedPatch{
		name:  name,
		patch: append([]byte(nil), patch...),
	})
	return f.err
}

// TestKubePatchWriterFencedRejectsAReplacedRun pins the settlement write's
// identity precondition (#930 review): the fenced write applies only while
// the run is the incarnation the caller observed. A run replaced under the
// same name fails the document's uid test and keeps its status; the observed
// incarnation receives the patch.
func TestKubePatchWriterFencedRejectsAReplacedRun(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := courierv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	run := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "run", UID: "observed-uid"},
		Status:     courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhaseRunning},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&courierv1alpha1.CoderRun{}).
		WithRuntimeObjects(run).Build()
	writer := KubePatchWriter{Client: c}
	name := types.NamespacedName{Namespace: "default", Name: "run"}
	patch, err := marshalPatch(name, OperatorPatch{Phase: courierv1alpha1.PhaseNeedsHuman})
	if err != nil {
		t.Fatal(err)
	}

	if err := writer.PatchStatusFenced(context.Background(), name, patch, "replacement-uid"); err == nil {
		t.Fatal("PatchStatusFenced applied a patch to a run that is not the observed incarnation")
	}
	var stored courierv1alpha1.CoderRun
	if err := c.Get(context.Background(), name, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseRunning {
		t.Fatalf("phase = %q, want Running: the rejected patch must not land", stored.Status.Phase)
	}
	if err := writer.PatchStatusFenced(context.Background(), name, patch, "observed-uid"); err != nil {
		t.Fatalf("PatchStatusFenced for the observed incarnation: %v", err)
	}
	if err := c.Get(context.Background(), name, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phase = %q, want NeedsHuman from the fenced patch", stored.Status.Phase)
	}
}

// TestKubePatchWriterObservedRejectsAMovedOnRun pins the relaunch charge
// write's precondition: the charge applies only while the run's resource
// version stands at the observed value. An annotation ingress that commits
// between the reconcile's read and the charge moves the version on, and the
// charge is rejected instead of committing beside the write — the run stays
// where the observation left it, and the next reconcile retries from a fresh
// read that sees the annotation.
func TestKubePatchWriterObservedRejectsAMovedOnRun(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	if err := courierv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	run := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "run", UID: "observed-uid", ResourceVersion: "41"},
		Status:     courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhaseRunning},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&courierv1alpha1.CoderRun{}).
		WithRuntimeObjects(run).Build()
	writer := KubePatchWriter{Client: c}
	name := types.NamespacedName{Namespace: "default", Name: "run"}

	// The snapshot the reconcile charged from: resource version 41.
	patch, err := marshalPatch(name, OperatorPatch{Phase: courierv1alpha1.PhaseClaimed})
	if err != nil {
		t.Fatal(err)
	}

	// An annotation ingress commits after the snapshot and moves the version
	// on — the race the relaunch charge must not commit beside.
	moved := &courierv1alpha1.CoderRun{}
	if err := c.Get(ctx, name, moved); err != nil {
		t.Fatal(err)
	}
	moved.Annotations = map[string]string{courierv1alpha1.SoftStopAnnotation: "req-1"}
	if err := c.Update(ctx, moved); err != nil {
		t.Fatal(err)
	}

	if err := writer.PatchStatusObserved(ctx, name, patch, "observed-uid", "41"); err == nil {
		t.Fatal("PatchStatusObserved applied a charge beside a moved-on resource version")
	}
	var stored courierv1alpha1.CoderRun
	if err := c.Get(ctx, name, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseRunning {
		t.Fatalf("phase = %q, want Running: the rejected charge must not land", stored.Status.Phase)
	}
	if stored.Annotations[courierv1alpha1.SoftStopAnnotation] != "req-1" {
		t.Fatalf("annotations = %v, want the ingress write intact", stored.Annotations)
	}

	// The charge retried from a read that observes the ingress write lands.
	if err := writer.PatchStatusObserved(ctx, name, patch, "observed-uid", stored.ResourceVersion); err != nil {
		t.Fatalf("PatchStatusObserved for the observed version: %v", err)
	}
	if err := c.Get(ctx, name, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseClaimed {
		t.Fatalf("phase = %q, want Claimed from the observed charge", stored.Status.Phase)
	}
}

func TestStatusWritersOwnDisjointFields(t *testing.T) {
	patcher := &fakePatcher{}
	name := types.NamespacedName{Namespace: "default", Name: "run"}
	operator := NewOperatorWriter(patcher)
	harness := NewHarnessWriter(patcher)

	phase := courierv1alpha1.PhaseRunning
	branch := "courier/issue-7"
	fingerprint := "observed-check-set"
	failedFingerprint := "observed-red-check-set"
	restarts := 2
	operatorFields := OperatorPatch{
		Phase:                  phase,
		Branch:                 &branch,
		PR:                     "#42",
		CheckFingerprint:       &fingerprint,
		FailedCheckFingerprint: &failedFingerprint,
		Restarts:               &restarts,
	}
	if err := operatorFields.SetConditions([]metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue}}); err != nil {
		t.Fatalf("encode conditions: %v", err)
	}
	if err := operator.Patch(context.Background(), name, operatorFields); err != nil {
		t.Fatalf("operator patch: %v", err)
	}
	checkpoint := &courierv1alpha1.Checkpoint{Plan: "finish the work"}
	if err := harness.Patch(context.Background(), name, HarnessPatch{
		Checkpoint: checkpoint,
		LastCommit: "abc123",
	}); err != nil {
		t.Fatalf("harness patch: %v", err)
	}

	if len(patcher.patches) != 2 {
		t.Fatalf("patch count = %d, want 2", len(patcher.patches))
	}

	var operatorPayload map[string]interface{}
	if err := json.Unmarshal(patcher.patches[0].patch, &operatorPayload); err != nil {
		t.Fatalf("decode operator patch: %v", err)
	}
	var harnessPayload map[string]interface{}
	if err := json.Unmarshal(patcher.patches[1].patch, &harnessPayload); err != nil {
		t.Fatalf("decode harness patch: %v", err)
	}
	operatorStatus := operatorPayload["status"].(map[string]interface{})
	harnessStatus := harnessPayload["status"].(map[string]interface{})
	for _, field := range []string{"phase", "branch", "pr", "checkFingerprint", "failedCheckFingerprint", "restarts", "conditions"} {
		if _, ok := operatorStatus[field]; !ok {
			t.Errorf("operator status missing owned field %q", field)
		}
	}
	for _, field := range []string{"checkpoint", "heartbeat", "lastCommit"} {
		if _, ok := operatorStatus[field]; ok {
			t.Errorf("operator patch unexpectedly contains harness field %q", field)
		}
	}
	if _, ok := harnessStatus["checkpoint"]; !ok {
		t.Error("harness patch missing checkpoint")
	}
	if _, ok := harnessStatus["lastCommit"]; !ok {
		t.Error("harness patch missing lastCommit")
	}
	for _, field := range []string{"phase", "branch", "pr", "checkFingerprint", "restarts", "conditions", "heartbeat"} {
		if _, ok := harnessStatus[field]; ok {
			t.Errorf("harness patch unexpectedly contains field %q", field)
		}
	}
}

func TestHeartbeatCoalescesSuccessfulActivity(t *testing.T) {
	clock := &fakeClock{now: time.Unix(100, 0)}
	patcher := &fakePatcher{}
	name := types.NamespacedName{Namespace: "default", Name: "run"}
	reporter := NewHeartbeat(NewHarnessWriter(patcher), name, clock, 10*time.Second)

	if err := reporter.Record(context.Background(), "stream"); err != nil {
		t.Fatalf("first activity: %v", err)
	}
	clock.now = clock.now.Add(2 * time.Second)
	if err := reporter.Record(context.Background(), "tool"); err != nil {
		t.Fatalf("coalesced activity: %v", err)
	}
	if got := len(patcher.patches); got != 1 {
		t.Fatalf("patches after coalesced activity = %d, want 1", got)
	}

	clock.now = clock.now.Add(8 * time.Second)
	if err := reporter.Record(context.Background(), "tool"); err != nil {
		t.Fatalf("cadence activity: %v", err)
	}
	if got := len(patcher.patches); got != 2 {
		t.Fatalf("patches after cadence = %d, want 2", got)
	}
	if got := decodeHeartbeat(t, patcher.patches[1].patch); got.Kind != "tool" || !got.At.Time.Equal(clock.now) {
		t.Fatalf("heartbeat = %#v, want latest tool activity at %v", got, clock.now)
	}
}

func TestHeartbeatRetriesFailedWriteAndDoesNotAdvanceClock(t *testing.T) {
	clock := &fakeClock{now: time.Unix(100, 0)}
	writeErr := errors.New("status conflict")
	patcher := &fakePatcher{err: writeErr}
	reporter := NewHeartbeat(NewHarnessWriter(patcher), types.NamespacedName{Name: "run"}, clock, time.Second)

	if err := reporter.Record(context.Background(), "stream"); !errors.Is(err, writeErr) {
		t.Fatalf("first error = %v, want %v", err, writeErr)
	}
	patcher.err = nil
	clock.now = clock.now.Add(100 * time.Millisecond)
	if err := reporter.Record(context.Background(), "tool"); err != nil {
		t.Fatalf("retry error = %v", err)
	}
	if got := len(patcher.patches); got != 2 {
		t.Fatalf("patches = %d, want failed attempt plus retry", got)
	}
}

func TestHeartbeatPatchPreservesOperatorFieldsByConstruction(t *testing.T) {
	clock := &fakeClock{now: time.Unix(100, 0)}
	patcher := &fakePatcher{}
	reporter := NewHeartbeat(NewHarnessWriter(patcher), types.NamespacedName{Name: "run"}, clock, time.Second)

	if err := reporter.Record(context.Background(), "stream"); err != nil {
		t.Fatalf("activity: %v", err)
	}
	var payload struct {
		Status map[string]json.RawMessage `json:"status"`
	}
	if err := json.Unmarshal(patcher.patches[0].patch, &payload); err != nil {
		t.Fatalf("decode patch: %v", err)
	}
	if _, ok := payload.Status["checkpoint"]; ok {
		t.Error("heartbeat patch unexpectedly contains checkpoint")
	}
	for _, field := range []string{"phase", "branch", "pr", "checkFingerprint", "failedCheckFingerprint", "restarts", "conditions"} {
		if _, ok := payload.Status[field]; ok {
			t.Errorf("heartbeat patch unexpectedly contains operator field %q", field)
		}
	}
}

func TestMarshalPatchCarriesOnlyStatus(t *testing.T) {
	patch, err := marshalPatch(types.NamespacedName{Namespace: "default", Name: "run"}, HarnessPatch{})
	if err != nil {
		t.Fatalf("marshal patch: %v", err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal(patch, &got); err != nil {
		t.Fatalf("decode patch: %v", err)
	}
	if !reflect.DeepEqual(got, map[string]interface{}{"status": map[string]interface{}{}}) {
		t.Fatalf("patch = %#v, want a status-only document", got)
	}
}

// decodeRestartStatus decodes a status patch and returns the restarts field
// (as a raw number) plus whether the key was present at all.
func decodeRestartStatus(t *testing.T, patch []byte) (value float64, present bool) {
	t.Helper()
	var payload struct {
		Status map[string]interface{} `json:"status"`
	}
	if err := json.Unmarshal(patch, &payload); err != nil {
		t.Fatalf("decode patch: %v", err)
	}
	raw, ok := payload.Status["restarts"]
	if !ok {
		return 0, false
	}
	num, ok := raw.(float64)
	if !ok {
		t.Fatalf("restarts = %#v, want a JSON number", raw)
	}
	return num, true
}

func TestOperatorPatchNullableRestartsClearsToZero(t *testing.T) {
	name := types.NamespacedName{Namespace: "default", Name: "run"}

	zero := 0
	two := 2

	// A pointer to zero must be emitted, so the operator can clear the
	// counter back to 0; omitempty on a plain int cannot express this.
	patch, err := marshalPatch(name, OperatorPatch{Restarts: &zero})
	if err != nil {
		t.Fatalf("marshal zero patch: %v", err)
	}
	if value, present := decodeRestartStatus(t, patch); !present {
		t.Fatal("restarts key omitted for a pointer to zero; a nullable counter must be able to clear to 0")
	} else if value != 0 {
		t.Fatalf("restarts = %v for a pointer to zero, want 0", value)
	}

	// A nil Restarts must omit the key entirely, leaving the field untouched.
	patch, err = marshalPatch(name, OperatorPatch{Restarts: nil})
	if err != nil {
		t.Fatalf("marshal nil patch: %v", err)
	}
	if value, present := decodeRestartStatus(t, patch); present {
		t.Fatalf("restarts = %v for a nil pointer, want the key omitted", value)
	}

	// A pointer to a nonzero value must emit that value.
	patch, err = marshalPatch(name, OperatorPatch{Restarts: &two})
	if err != nil {
		t.Fatalf("marshal two patch: %v", err)
	}
	if value, present := decodeRestartStatus(t, patch); !present {
		t.Fatal("restarts key omitted for a pointer to a nonzero value")
	} else if value != 2 {
		t.Fatalf("restarts = %v for a pointer to 2, want 2", value)
	}
}

// statusClient builds a fake client whose merge-patch handling mirrors the
// status subresource, seeded with one CoderRun.
func statusClient(t *testing.T, run *courierv1alpha1.CoderRun) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := courierv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("add Courier scheme: %v", err)
	}
	return fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&courierv1alpha1.CoderRun{}).
		WithRuntimeObjects(run).
		Build()
}

func statusTestRun() *courierv1alpha1.CoderRun {
	return &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run", Namespace: "default"},
		Status: courierv1alpha1.CoderRunStatus{
			Phase:      courierv1alpha1.PhaseClaimed,
			Checkpoint: &courierv1alpha1.Checkpoint{Plan: "seeded checkpoint"},
		},
	}
}

func TestSequentialOperatorWritesPreserveOtherFields(t *testing.T) {
	name := types.NamespacedName{Namespace: "default", Name: "run"}
	kube := statusClient(t, statusTestRun())
	writer := NewOperatorWriter(KubePatchWriter{Client: kube})

	if err := writer.Patch(context.Background(), name, OperatorPatch{Phase: courierv1alpha1.PhaseRunning}); err != nil {
		t.Fatalf("phase write: %v", err)
	}
	branch := "courier/issue-7"
	if err := writer.Patch(context.Background(), name, OperatorPatch{Branch: &branch}); err != nil {
		t.Fatalf("branch write: %v", err)
	}
	fingerprint := "observed-check-set"
	if err := writer.Patch(context.Background(), name, OperatorPatch{CheckFingerprint: &fingerprint}); err != nil {
		t.Fatalf("fingerprint write: %v", err)
	}
	// The pointer form must let a reshaped check set clear stale evidence.
	cleared := ""
	if err := writer.Patch(context.Background(), name, OperatorPatch{CheckFingerprint: &cleared}); err != nil {
		t.Fatalf("fingerprint clear: %v", err)
	}

	var run courierv1alpha1.CoderRun
	if err := kube.Get(context.Background(), name, &run); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status.Phase != courierv1alpha1.PhaseRunning {
		t.Fatalf("phase = %q, want Running preserved after the branch write", run.Status.Phase)
	}
	if run.Status.Branch != branch {
		t.Fatalf("branch = %q, want %q", run.Status.Branch, branch)
	}
	if run.Status.CheckFingerprint != "" {
		t.Fatalf("checkFingerprint = %q, want cleared by the empty pointer write", run.Status.CheckFingerprint)
	}
	if run.Status.Checkpoint == nil || run.Status.Checkpoint.Plan != "seeded checkpoint" {
		t.Fatalf("harness checkpoint was disturbed by operator writes: %#v", run.Status.Checkpoint)
	}
}

func TestSequentialOperatorWritesFailedCheckFingerprintRoundTripsAndClears(t *testing.T) {
	name := types.NamespacedName{Namespace: "default", Name: "run"}
	kube := statusClient(t, statusTestRun())
	writer := NewOperatorWriter(KubePatchWriter{Client: kube})

	fingerprint := "observed-red-check-set"
	if err := writer.Patch(context.Background(), name, OperatorPatch{FailedCheckFingerprint: &fingerprint}); err != nil {
		t.Fatalf("failed fingerprint write: %v", err)
	}
	var run courierv1alpha1.CoderRun
	if err := kube.Get(context.Background(), name, &run); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status.FailedCheckFingerprint != fingerprint {
		t.Fatalf("failedCheckFingerprint = %q, want %q", run.Status.FailedCheckFingerprint, fingerprint)
	}
	// The pointer form must let a pending or green observation clear stale red
	// evidence, mirroring CheckFingerprint.
	cleared := ""
	if err := writer.Patch(context.Background(), name, OperatorPatch{FailedCheckFingerprint: &cleared}); err != nil {
		t.Fatalf("failed fingerprint clear: %v", err)
	}
	if err := kube.Get(context.Background(), name, &run); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status.FailedCheckFingerprint != "" {
		t.Fatalf("failedCheckFingerprint = %q, want cleared by the empty pointer write", run.Status.FailedCheckFingerprint)
	}
}

func TestSequentialHarnessWritesPreserveOtherFields(t *testing.T) {
	name := types.NamespacedName{Namespace: "default", Name: "run"}
	kube := statusClient(t, statusTestRun())
	writer := NewHarnessWriter(KubePatchWriter{Client: kube})

	if err := writer.Checkpoint(context.Background(), name, &courierv1alpha1.Checkpoint{Plan: "revised plan"}); err != nil {
		t.Fatalf("checkpoint write: %v", err)
	}
	if err := writer.Heartbeat(context.Background(), name, &courierv1alpha1.Heartbeat{Kind: "tool"}); err != nil {
		t.Fatalf("heartbeat write: %v", err)
	}

	var run courierv1alpha1.CoderRun
	if err := kube.Get(context.Background(), name, &run); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status.Checkpoint == nil || run.Status.Checkpoint.Plan != "revised plan" {
		t.Fatalf("checkpoint = %#v, want the revised plan preserved after the heartbeat write", run.Status.Checkpoint)
	}
	if run.Status.Heartbeat == nil || run.Status.Heartbeat.Kind != "tool" {
		t.Fatalf("heartbeat = %#v, want the tool heartbeat", run.Status.Heartbeat)
	}
	if run.Status.Phase != courierv1alpha1.PhaseClaimed {
		t.Fatalf("phase = %q, want Claimed preserved; operator fields must be untouched", run.Status.Phase)
	}
}

func decodeHeartbeat(t *testing.T, patch []byte) courierv1alpha1.Heartbeat {
	t.Helper()
	var payload struct {
		Status struct {
			Heartbeat courierv1alpha1.Heartbeat `json:"heartbeat"`
		} `json:"status"`
	}
	if err := json.Unmarshal(patch, &payload); err != nil {
		t.Fatalf("decode heartbeat patch: %v", err)
	}
	return payload.Status.Heartbeat
}

type fakeClock struct {
	now time.Time
}

func (c *fakeClock) Now() time.Time { return c.now }

func TestOperatorWriterCarriesTerminalDiagnostic(t *testing.T) {
	patcher := &fakePatcher{}
	writer := NewOperatorWriter(patcher)
	diagnostic := &courierv1alpha1.TerminalDiagnostic{Category: courierv1alpha1.TerminalDiagnosticCategoryExecutorCrash}
	if err := writer.Patch(context.Background(), types.NamespacedName{Namespace: "ns", Name: "run"}, OperatorPatch{TerminalDiagnostic: diagnostic}); err != nil {
		t.Fatal(err)
	}
	var document struct {
		Status map[string]json.RawMessage `json:"status"`
	}
	if err := json.Unmarshal(patcher.patches[0].patch, &document); err != nil {
		t.Fatal(err)
	}
	var got courierv1alpha1.TerminalDiagnostic
	if err := json.Unmarshal(document.Status["terminalDiagnostic"], &got); err != nil {
		t.Fatal(err)
	}
	if got.Category != diagnostic.Category {
		t.Fatalf("terminalDiagnostic category = %q, want %q", got.Category, diagnostic.Category)
	}
}

func TestOperatorWriterCarriesPublicationPolicy(t *testing.T) {
	patcher := &fakePatcher{}
	writer := NewOperatorWriter(patcher)
	policy := &courierv1alpha1.PublicationPolicy{
		RunUID:              "run-uid",
		ProviderConfigRef:   "github",
		ProviderEndpoint:    "https://api.github.com/",
		CredentialRefDigest: "abc",
		BaseRepo:            "a/b",
		BaseRef:             "main",
		BaseOID:             "oid",
		WorkRepo:            "a/b",
		WorkRef:             "courier/a/b/issue-1",
		WorkInitiallyAbsent: true,
	}
	err := writer.Patch(context.Background(), types.NamespacedName{Namespace: "ns", Name: "run"}, OperatorPatch{PublicationPolicy: policy})
	if err != nil {
		t.Fatal(err)
	}
	if len(patcher.patches) != 1 {
		t.Fatalf("patches = %d", len(patcher.patches))
	}
	var document struct {
		Status struct {
			PublicationPolicy *courierv1alpha1.PublicationPolicy `json:"publicationPolicy"`
		} `json:"status"`
	}
	if err := json.Unmarshal(patcher.patches[0].patch, &document); err != nil {
		t.Fatal(err)
	}
	if document.Status.PublicationPolicy == nil || document.Status.PublicationPolicy.ProviderConfigRef != "github" {
		t.Fatalf("patched policy = %+v", document.Status.PublicationPolicy)
	}
}

// TestOperatorWriterCarriesSkillPins pins that the skill-pin patch carries a
// set — including the empty set, which is a legitimate pin (#658): omitempty
// on a plain slice would drop it, so the pointer-to-slice keeps an empty
// selection expressible while a nil pointer stays omitted.
func TestOperatorWriterCarriesSkillPins(t *testing.T) {
	patcher := &fakePatcher{}
	writer := NewOperatorWriter(patcher)
	pins := []courierv1alpha1.SkillPin{{Name: "repo-tour", Digest: "sha256:" + strings.Repeat("b", 64)}}
	empty := []courierv1alpha1.SkillPin{}
	err := writer.Patch(context.Background(), types.NamespacedName{Namespace: "ns", Name: "run"}, OperatorPatch{SkillPins: &pins})
	if err != nil {
		t.Fatal(err)
	}
	err = writer.Patch(context.Background(), types.NamespacedName{Namespace: "ns", Name: "run"}, OperatorPatch{SkillPins: &empty})
	if err != nil {
		t.Fatal(err)
	}
	err = writer.Patch(context.Background(), types.NamespacedName{Namespace: "ns", Name: "run"}, OperatorPatch{})
	if err != nil {
		t.Fatal(err)
	}
	if len(patcher.patches) != 3 {
		t.Fatalf("patches = %d", len(patcher.patches))
	}
	var payload struct {
		Status map[string]json.RawMessage `json:"status"`
	}
	if err := json.Unmarshal(patcher.patches[0].patch, &payload); err != nil {
		t.Fatal(err)
	}
	var got []courierv1alpha1.SkillPin
	if err := json.Unmarshal(payload.Status["skillPins"], &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Name != "repo-tour" {
		t.Fatalf("patched pins = %+v", got)
	}
	// The empty set persists as an explicit empty array, not an omitted key.
	var emptyPayload struct {
		Status map[string]json.RawMessage `json:"status"`
	}
	if err := json.Unmarshal(patcher.patches[1].patch, &emptyPayload); err != nil {
		t.Fatal(err)
	}
	raw, ok := emptyPayload.Status["skillPins"]
	if !ok || strings.TrimSpace(string(raw)) != "[]" {
		t.Fatalf("empty pin set patch = %s, want an explicit empty skillPins array", patcher.patches[1].patch)
	}
	// An unset patch omits the key entirely, never a null that would clear.
	var unsetPayload struct {
		Status map[string]json.RawMessage `json:"status"`
	}
	if err := json.Unmarshal(patcher.patches[2].patch, &unsetPayload); err != nil {
		t.Fatal(err)
	}
	if _, ok := unsetPayload.Status["skillPins"]; ok {
		t.Fatalf("unset patch carries skillPins: %s", patcher.patches[2].patch)
	}
}

// decodeCIRecords decodes the park and repair records of a status patch and
// returns them along with whether their keys were present at all.
func decodeCIRecords(t *testing.T, patch []byte) (park *courierv1alpha1.CIParkState, repair *courierv1alpha1.CIRepairContext, parkPresent, repairPresent bool) {
	t.Helper()
	var payload struct {
		Status map[string]json.RawMessage `json:"status"`
	}
	if err := json.Unmarshal(patch, &payload); err != nil {
		t.Fatalf("decode patch: %v", err)
	}
	if raw, ok := payload.Status["cipark"]; ok {
		parkPresent = true
		if err := json.Unmarshal(raw, &park); err != nil {
			t.Fatalf("decode cipark: %v", err)
		}
	}
	if raw, ok := payload.Status["ciRepair"]; ok {
		repairPresent = true
		if err := json.Unmarshal(raw, &repair); err != nil {
			t.Fatalf("decode ciRepair: %v", err)
		}
	}
	return park, repair, parkPresent, repairPresent
}

// TestOperatorPatchCIParkAndCIRepairRecords pins the patch semantics of the
// two CI records: an unmentioned record is omitted so a narrow patch never
// disturbs it, a set record is carried, and a cleared record is carried as an
// explicit null — a merge patch removes a nested object only on null.
func TestOperatorPatchCIParkAndCIRepairRecords(t *testing.T) {
	name := types.NamespacedName{Namespace: "default", Name: "run"}

	patch, err := marshalPatch(name, OperatorPatch{})
	if err != nil {
		t.Fatalf("marshal empty patch: %v", err)
	}
	if _, _, parkPresent, repairPresent := decodeCIRecords(t, patch); parkPresent || repairPresent {
		t.Fatalf("empty patch carries the CI records: %s", patch)
	}

	park := &courierv1alpha1.CIParkState{Head: "abc123", Attempts: 1}
	repair := &courierv1alpha1.CIRepairContext{Head: "abc123", Attempt: 1, FailedChecks: []string{"unit"}}
	patch, err = marshalPatch(name, OperatorPatch{CIPark: park, CIRepair: repair})
	if err != nil {
		t.Fatalf("marshal records patch: %v", err)
	}
	gotPark, gotRepair, parkPresent, repairPresent := decodeCIRecords(t, patch)
	if !parkPresent || !repairPresent {
		t.Fatalf("patch omits the set CI records: %s", patch)
	}
	if gotPark == nil || gotPark.Head != park.Head || gotPark.Attempts != park.Attempts {
		t.Fatalf("cipark = %#v, want %#v", gotPark, park)
	}
	if gotRepair == nil || gotRepair.Head != repair.Head || gotRepair.Attempt != repair.Attempt {
		t.Fatalf("ciRepair = %#v, want %#v", gotRepair, repair)
	}

	cleared := OperatorPatch{}
	cleared.ClearCIPark()
	cleared.ClearCIRepair()
	patch, err = marshalPatch(name, cleared)
	if err != nil {
		t.Fatalf("marshal cleared patch: %v", err)
	}
	var document struct {
		Status map[string]json.RawMessage `json:"status"`
	}
	if err := json.Unmarshal(patch, &document); err != nil {
		t.Fatalf("decode cleared patch: %v", err)
	}
	for _, key := range []string{"cipark", "ciRepair"} {
		if string(document.Status[key]) != "null" {
			t.Fatalf("%s = %s, want an explicit null: %s", key, document.Status[key], patch)
		}
	}
}

// TestOperatorPatchClearsEscalationRecord pins the supersession clear (#930
// review): the escalation record is durable audit state set once, and the
// explicit-null clear removes a stale record fenced to a coordinator whose
// exit was never observed — an omitted key would leave it standing.
func TestOperatorPatchClearsEscalationRecord(t *testing.T) {
	name := types.NamespacedName{Namespace: "default", Name: "run"}
	kube := statusClient(t, statusTestRun())
	writer := NewOperatorWriter(KubePatchWriter{Client: kube})
	ctx := context.Background()

	record := &courierv1alpha1.Escalation{
		Target: "design-review-lane",
		Brief:  courierv1alpha1.EscalationBrief{DecisionNeeded: "a decision"},
	}
	if err := writer.Patch(ctx, name, OperatorPatch{Escalation: record}); err != nil {
		t.Fatalf("record write: %v", err)
	}
	var run courierv1alpha1.CoderRun
	if err := kube.Get(ctx, name, &run); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status.Escalation == nil || run.Status.Escalation.Target != record.Target {
		t.Fatalf("escalation = %#v, want the written record", run.Status.Escalation)
	}

	cleared := OperatorPatch{}
	cleared.ClearEscalation()
	if err := writer.Patch(ctx, name, cleared); err != nil {
		t.Fatalf("record clear: %v", err)
	}
	if err := kube.Get(ctx, name, &run); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status.Escalation != nil {
		t.Fatalf("escalation = %#v, want the record cleared", run.Status.Escalation)
	}
}

// TestOperatorPatchClearsCIParkAndCIRepairRecords drives the two records
// through a real merge patch: a set record is persisted, and a cleared record
// is removed from the status instead of surviving as a stale record.
func TestOperatorPatchClearsCIParkAndCIRepairRecords(t *testing.T) {
	name := types.NamespacedName{Namespace: "default", Name: "run"}
	kube := statusClient(t, statusTestRun())
	writer := NewOperatorWriter(KubePatchWriter{Client: kube})
	ctx := context.Background()

	park := &courierv1alpha1.CIParkState{Head: "abc123", ParkedAt: metav1.Now(), Attempts: 1}
	repair := &courierv1alpha1.CIRepairContext{Head: "abc123", Attempt: 1, FailedChecks: []string{"unit"}}
	if err := writer.Patch(ctx, name, OperatorPatch{CIPark: park, CIRepair: repair}); err != nil {
		t.Fatalf("records write: %v", err)
	}
	var run courierv1alpha1.CoderRun
	if err := kube.Get(ctx, name, &run); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status.CIPark == nil || run.Status.CIPark.Head != park.Head {
		t.Fatalf("cipark = %#v, want the written park record", run.Status.CIPark)
	}
	if run.Status.CIRepair == nil || run.Status.CIRepair.Head != repair.Head {
		t.Fatalf("ciRepair = %#v, want the written repair context", run.Status.CIRepair)
	}

	// A patch that mentions neither record must leave both untouched: the
	// operator patch is narrow, so an unrelated write never drops the park
	// record of a run that is still parked.
	if err := writer.Patch(ctx, name, OperatorPatch{Phase: courierv1alpha1.PhaseVerifying}); err != nil {
		t.Fatalf("phase write: %v", err)
	}
	if err := kube.Get(ctx, name, &run); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status.CIPark == nil || run.Status.CIRepair == nil {
		t.Fatalf("unrelated patch dropped the CI records: %#v", run.Status)
	}

	cleared := OperatorPatch{}
	cleared.ClearCIPark()
	cleared.ClearCIRepair()
	if err := writer.Patch(ctx, name, cleared); err != nil {
		t.Fatalf("records clear: %v", err)
	}
	if err := kube.Get(ctx, name, &run); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if run.Status.CIPark != nil {
		t.Fatalf("cipark = %#v, want the record cleared", run.Status.CIPark)
	}
	if run.Status.CIRepair != nil {
		t.Fatalf("ciRepair = %#v, want the record cleared", run.Status.CIRepair)
	}
}

// recordedStatusPatch is one raw patch the writer sent to the status
// subresource.
type recordedStatusPatch struct {
	patchType types.PatchType
	data      []byte
}

// fencedTestClient wraps a client to reproduce what the API server does that
// the fake client cannot: reject a fenced document whose parent status
// member is missing, and report a stored object that carries no status
// member at all. A typed CoderRun always serializes an empty status member,
// so the fake client alone can express neither behavior.
type fencedTestClient struct {
	client.Client
	writer *fencedTestWriter
	// statusMemberless reports the live object as carrying no status member.
	statusMemberless bool
	// resourceVersion reports the live object with this resource version, so a
	// test can present a version the store has already moved past.
	resourceVersion string
	gets            int
}

func (c *fencedTestClient) Status() client.SubResourceWriter { return c.writer }

func (c *fencedTestClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.gets++
	if err := c.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil
	}
	if c.statusMemberless {
		delete(u.Object, "status")
	}
	if c.resourceVersion != "" {
		u.SetResourceVersion(c.resourceVersion)
	}
	return nil
}

// fencedTestWriter records the patches the writer sends and rejects the first
// JSON patch with the configured error.
type fencedTestWriter struct {
	client.SubResourceWriter
	reject  error
	patches []recordedStatusPatch
}

func (w *fencedTestWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	data, err := patch.Data(obj)
	if err != nil {
		return err
	}
	w.patches = append(w.patches, recordedStatusPatch{patchType: patch.Type(), data: append([]byte(nil), data...)})
	if w.reject != nil && patch.Type() == types.JSONPatchType {
		rejection := w.reject
		w.reject = nil
		return rejection
	}
	return w.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

// apiServerRejection is the rejection the API server raises for a document
// whose parent member is missing.
func apiServerRejection(name string) error {
	return apierrors.NewInvalid(
		schema.GroupKind{Group: courierv1alpha1.GroupVersion.Group, Kind: "CoderRun"},
		name,
		field.ErrorList{field.Invalid(field.NewPath("status"), "", "the server rejected our request due to an error in our request")},
	)
}

// fencedTestRun builds the client the fenced-write tests write through.
func fencedTestRun(t *testing.T, run *courierv1alpha1.CoderRun) (*fencedTestClient, *fencedTestWriter) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := courierv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	base := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&courierv1alpha1.CoderRun{}).
		WithRuntimeObjects(run).Build()
	writer := &fencedTestWriter{SubResourceWriter: base.Status()}
	return &fencedTestClient{Client: base, writer: writer}, writer
}

// TestKubePatchWriterFencedCreatesTheMissingStatusMember pins the recovery
// the fenced write needs when the run carries no status member (#1139): one
// document creates the member and carries the caller's fields, so the write
// is not split into a seed and a retry.
func TestKubePatchWriterFencedCreatesTheMissingStatusMember(t *testing.T) {
	run := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "run", UID: "observed-uid", ResourceVersion: "41"},
	}
	c, recorder := fencedTestRun(t, run)
	c.statusMemberless = true
	recorder.reject = apiServerRejection("run")

	name := types.NamespacedName{Namespace: "default", Name: "run"}
	patch, err := marshalPatch(name, OperatorPatch{Phase: courierv1alpha1.PhaseNeedsHuman})
	if err != nil {
		t.Fatal(err)
	}
	if err := (KubePatchWriter{Client: c}).PatchStatusFenced(context.Background(), name, patch, "observed-uid"); err != nil {
		t.Fatalf("fenced write on a run with no status member: %v", err)
	}

	var stored courierv1alpha1.CoderRun
	if err := c.Client.Get(context.Background(), name, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseNeedsHuman {
		t.Fatalf("phase = %q, want NeedsHuman", stored.Status.Phase)
	}
	if len(recorder.patches) != 2 {
		t.Fatalf("patches = %d, want the rejected document and the recovery document", len(recorder.patches))
	}
	if recorder.patches[0].patchType != types.JSONPatchType {
		t.Fatalf("first patch type = %q, want a JSON patch", recorder.patches[0].patchType)
	}
	if recorder.patches[1].patchType != types.JSONPatchType {
		t.Fatalf("recovery patch type = %q, want a JSON patch", recorder.patches[1].patchType)
	}
	operations := decodePatchOperations(t, recorder.patches[1].data)
	if len(operations) != 3 {
		t.Fatalf("recovery operations = %d, want the uid test, the resource-version test, and the status", len(operations))
	}
	if operations[0].Op != "test" || operations[0].Path != "/metadata/uid" {
		t.Fatalf("first operation = %#v, want a test on metadata.uid", operations[0])
	}
	if operations[1].Op != "test" || operations[1].Path != "/metadata/resourceVersion" {
		t.Fatalf("second operation = %#v, want a test on metadata.resourceVersion", operations[1])
	}
	if operations[2].Op != "add" || operations[2].Path != "/status" {
		t.Fatalf("third operation = %#v, want an add of the whole status member", operations[2])
	}
}

// TestKubePatchWriterFencedRecoveryRejectsAStaleResourceVersion pins that
// the recovery write is conditioned on the resource version the live read
// observed: a run another writer touched in the meantime rejects the
// document, and the run keeps the write it already carries.
func TestKubePatchWriterFencedRecoveryRejectsAStaleResourceVersion(t *testing.T) {
	run := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "run", UID: "observed-uid", ResourceVersion: "41"},
	}
	c, recorder := fencedTestRun(t, run)
	c.statusMemberless = true
	c.resourceVersion = "40"
	recorder.reject = apiServerRejection("run")

	name := types.NamespacedName{Namespace: "default", Name: "run"}
	patch, err := marshalPatch(name, OperatorPatch{Phase: courierv1alpha1.PhaseNeedsHuman})
	if err != nil {
		t.Fatal(err)
	}
	err = (KubePatchWriter{Client: c}).PatchStatusFenced(context.Background(), name, patch, "observed-uid")
	if err == nil {
		t.Fatal("the recovery write landed on a run another writer had touched")
	}
	var stored courierv1alpha1.CoderRun
	if err := c.Client.Get(context.Background(), name, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != "" {
		t.Fatalf("phase = %q, want empty: the rejected write must not land", stored.Status.Phase)
	}
}

// TestKubePatchWriterFencedRejectionKeepsAnExistingStatus pins that a
// rejected fenced write leaves a run that already carries a status member
// alone: the rejection was not the missing-parent case, so no member is
// created and no retry is attempted.
func TestKubePatchWriterFencedRejectionKeepsAnExistingStatus(t *testing.T) {
	run := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "run", UID: "observed-uid"},
		Status:     courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhaseRunning},
	}
	c, recorder := fencedTestRun(t, run)
	recorder.reject = apiServerRejection("run")

	name := types.NamespacedName{Namespace: "default", Name: "run"}
	patch, err := marshalPatch(name, OperatorPatch{Phase: courierv1alpha1.PhaseNeedsHuman})
	if err != nil {
		t.Fatal(err)
	}
	err = (KubePatchWriter{Client: c}).PatchStatusFenced(context.Background(), name, patch, "observed-uid")
	if err == nil {
		t.Fatal("fenced write reported success after the API server rejected it")
	}
	if len(recorder.patches) != 1 {
		t.Fatalf("patches = %d, want only the rejected document", len(recorder.patches))
	}
	var stored courierv1alpha1.CoderRun
	if err := c.Client.Get(context.Background(), name, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != courierv1alpha1.PhaseRunning {
		t.Fatalf("phase = %q, want Running: the rejected write must not land", stored.Status.Phase)
	}
}

// TestKubePatchWriterFencedRejectionKeepsAReplacedRun pins that a rejection
// whose live run is a different incarnation leaves the replacement untouched:
// the status member the recovery would create must not appear on it.
func TestKubePatchWriterFencedRejectionKeepsAReplacedRun(t *testing.T) {
	run := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "run", UID: "replacement-uid"},
	}
	c, recorder := fencedTestRun(t, run)
	c.statusMemberless = true
	recorder.reject = apiServerRejection("run")

	name := types.NamespacedName{Namespace: "default", Name: "run"}
	patch, err := marshalPatch(name, OperatorPatch{Phase: courierv1alpha1.PhaseNeedsHuman})
	if err != nil {
		t.Fatal(err)
	}
	err = (KubePatchWriter{Client: c}).PatchStatusFenced(context.Background(), name, patch, "observed-uid")
	if err == nil {
		t.Fatal("fenced write reported success after the API server rejected it")
	}
	if len(recorder.patches) != 1 {
		t.Fatalf("patches = %d, want only the rejected document", len(recorder.patches))
	}
	var stored courierv1alpha1.CoderRun
	if err := c.Client.Get(context.Background(), name, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Phase != "" {
		t.Fatalf("phase = %q, want empty: the rejected write must not land", stored.Status.Phase)
	}
}

// TestKubePatchWriterFencedWriteKeepsOtherFailuresUntouched pins that only
// a client-side rejection is recovered from: any other failure is returned
// unchanged, and the writer makes no further call.
func TestKubePatchWriterFencedWriteKeepsOtherFailuresUntouched(t *testing.T) {
	run := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "run", UID: "observed-uid"},
	}
	c, recorder := fencedTestRun(t, run)
	c.statusMemberless = true
	recorder.reject = apierrors.NewNotFound(schema.GroupResource{Group: courierv1alpha1.GroupVersion.Group, Resource: "coderruns"}, "run")

	name := types.NamespacedName{Namespace: "default", Name: "run"}
	patch, err := marshalPatch(name, OperatorPatch{Phase: courierv1alpha1.PhaseNeedsHuman})
	if err != nil {
		t.Fatal(err)
	}
	err = (KubePatchWriter{Client: c}).PatchStatusFenced(context.Background(), name, patch, "observed-uid")
	if !apierrors.IsNotFound(err) {
		t.Fatalf("error = %v, want the original NotFound", err)
	}
	if len(recorder.patches) != 1 {
		t.Fatalf("patches = %d, want only the rejected document", len(recorder.patches))
	}
	if c.gets != 0 {
		t.Fatalf("gets = %d, want no read for a failure that is not a rejection", c.gets)
	}
}

// TestFencedPatchDocumentTestsTheUIDFirst pins the document shape the
// incarnation fence depends on: the first operation tests metadata.uid, and
// every status field follows as an add operation under /status.
func TestFencedPatchDocumentTestsTheUIDFirst(t *testing.T) {
	branch := "courier/issue-7"
	patch, err := marshalPatch(types.NamespacedName{Namespace: "default", Name: "run"}, OperatorPatch{
		Phase:  courierv1alpha1.PhaseNeedsHuman,
		Branch: &branch,
	})
	if err != nil {
		t.Fatal(err)
	}
	document, err := fencedPatchDocument(patch, "observed-uid")
	if err != nil {
		t.Fatal(err)
	}
	operations := decodePatchOperations(t, document)
	if len(operations) != 3 {
		t.Fatalf("operations = %d, want the uid test and one add per field", len(operations))
	}
	if operations[0].Op != "test" || operations[0].Path != "/metadata/uid" {
		t.Fatalf("first operation = %#v, want a test on metadata.uid", operations[0])
	}
	if string(operations[0].Value) != `"observed-uid"` {
		t.Fatalf("uid test value = %s, want the observed uid", operations[0].Value)
	}
	for _, operation := range operations[1:] {
		if operation.Op != "add" || !strings.HasPrefix(operation.Path, "/status/") {
			t.Fatalf("operation = %#v, want an add under /status", operation)
		}
	}
}

// TestMissingStatusPatchDocumentTestsTheUIDAndResourceVersion pins the
// preconditions of the recovery write: the document tests the run's uid and
// the resource version the live read observed, and it adds the caller's whole
// status in one operation, so a replaced run or one another writer touched
// rejects the write instead of taking it.
func TestMissingStatusPatchDocumentTestsTheUIDAndResourceVersion(t *testing.T) {
	branch := "courier/issue-7"
	patch, err := marshalPatch(types.NamespacedName{Namespace: "default", Name: "run"}, OperatorPatch{
		Phase:  courierv1alpha1.PhaseNeedsHuman,
		Branch: &branch,
	})
	if err != nil {
		t.Fatal(err)
	}
	document, err := missingStatusPatchDocument(patch, "observed-uid", "41")
	if err != nil {
		t.Fatal(err)
	}
	operations := decodePatchOperations(t, document)
	if len(operations) != 3 {
		t.Fatalf("operations = %d, want the uid test, the resource-version test, and the status", len(operations))
	}
	if operations[0].Op != "test" || operations[0].Path != "/metadata/uid" {
		t.Fatalf("first operation = %#v, want a test on metadata.uid", operations[0])
	}
	if string(operations[0].Value) != `"observed-uid"` {
		t.Fatalf("uid test value = %s, want the observed uid", operations[0].Value)
	}
	if operations[1].Op != "test" || operations[1].Path != "/metadata/resourceVersion" {
		t.Fatalf("second operation = %#v, want a test on metadata.resourceVersion", operations[1])
	}
	if string(operations[1].Value) != `"41"` {
		t.Fatalf("resource-version test value = %s, want the observed resource version", operations[1].Value)
	}
	if operations[2].Op != "add" || operations[2].Path != "/status" {
		t.Fatalf("third operation = %#v, want an add of the whole status member", operations[2])
	}
	var status map[string]json.RawMessage
	if err := json.Unmarshal(operations[2].Value, &status); err != nil {
		t.Fatalf("decode the added status: %v", err)
	}
	if len(status) != 2 {
		t.Fatalf("added status = %s, want the caller's whole status", operations[2].Value)
	}
	for _, field := range []string{"phase", "branch"} {
		if _, ok := status[field]; !ok {
			t.Fatalf("added status misses the %q field: %s", field, operations[2].Value)
		}
	}
}

// decodePatchOperations decodes an RFC 6902 document into its operations.
func decodePatchOperations(t *testing.T, document []byte) []patchOperation {
	t.Helper()
	var operations []patchOperation
	if err := json.Unmarshal(document, &operations); err != nil {
		t.Fatalf("decode patch document: %v", err)
	}
	return operations
}
