package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	courier "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/topology"
)

const (
	testNamespace = "runs"
	testRunName   = "run-a"
)

func statusFixture(t *testing.T) (*StatusWriter, client.Client, StatusIdentity) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := courier.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	uid := types.UID("run-uid-a")
	podUID := types.UID("pod-uid-a")
	controller := true
	run := &courier.CoderRun{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: testRunName, UID: uid}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "control-a", UID: podUID, Labels: map[string]string{"courier.misospace.dev/coderrun": testRunName, "courier.misospace.dev/component": "coordinator"}, OwnerReferences: []metav1.OwnerReference{{APIVersion: courier.GroupVersion.String(), Kind: "CoderRun", Name: testRunName, UID: uid, Controller: &controller}}}, Spec: corev1.PodSpec{ServiceAccountName: "control-sa", Containers: []corev1.Container{{Name: "coordinator", Env: []corev1.EnvVar{{Name: executor.EnvEscalationPolicy, Value: `{"target":"design-review-lane"}`}}}}}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&courier.CoderRun{}).WithObjects(run, pod).Build()
	w, err := NewStatusWriter(c, c, testNamespace, testRunName)
	if err != nil {
		t.Fatal(err)
	}
	return w, c, StatusIdentity{RunUID: uid, ControlPod: pod.Name, ControlPodUID: podUID, ControlServiceAccount: "control-sa"}
}

func TestStatusWriterBindsSanitizedRunLabel(t *testing.T) {
	long := strings.Repeat("a", 63) + "-overflow"
	if topology.RunLabelValue(long) == long {
		t.Fatalf("test precondition: %q must overflow the label cap", long)
	}
	scheme := runtime.NewScheme()
	if err := courier.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	uid := types.UID("run-uid-long")
	podUID := types.UID("pod-uid-long")
	controller := true
	run := &courier.CoderRun{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: long, UID: uid}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "control-long", UID: podUID, Labels: map[string]string{topology.LabelRun: topology.RunLabelValue(long), "courier.misospace.dev/component": "coordinator"}, OwnerReferences: []metav1.OwnerReference{{APIVersion: courier.GroupVersion.String(), Kind: "CoderRun", Name: long, UID: uid, Controller: &controller}}}, Spec: corev1.PodSpec{ServiceAccountName: "control-sa"}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&courier.CoderRun{}).WithObjects(run, pod).Build()
	w, err := NewStatusWriter(c, c, testNamespace, long)
	if err != nil {
		t.Fatal(err)
	}
	identity := StatusIdentity{RunUID: uid, ControlPod: pod.Name, ControlPodUID: podUID, ControlServiceAccount: "control-sa"}
	checkpoint := &courier.Checkpoint{Plan: "long-run"}
	if err := w.Write(context.Background(), identity, HarnessPatch{Checkpoint: checkpoint}, nil); err != nil {
		t.Fatalf("Write rejected a control pod labeled with the sanitized run label: %v", err)
	}

	pod.Labels[topology.LabelRun] = long
	if err := c.Update(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{Checkpoint: &courier.Checkpoint{Plan: "raw"}}, nil); err == nil {
		t.Fatal("Write accepted a control pod labeled with the raw run name")
	}
}

func TestStatusWriterRejectsCrossRunIdentity(t *testing.T) {
	w, c, identity := statusFixture(t)
	other := &courier.CoderRun{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "run-b", UID: "run-uid-b"}}
	if err := c.Create(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	identity.RunUID = other.UID
	value := "sha"
	if err := w.Write(context.Background(), identity, HarnessPatch{LastCommit: &value}, nil); err == nil {
		t.Fatal("expected cross-run identity rejection")
	}
	got := &courier.CoderRun{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(other), got); err != nil {
		t.Fatal(err)
	}
	if got.Status.LastCommit != "" {
		t.Fatalf("other run was modified: %#v", got.Status)
	}
}

func TestStatusWriterRequiresLiveValidatorForLastCommit(t *testing.T) {
	w, _, identity := statusFixture(t)
	value := "published-sha"
	if err := w.Write(context.Background(), identity, HarnessPatch{LastCommit: &value}, nil); err == nil {
		t.Fatal("expected lastCommit without live-world validator to be rejected")
	}
}

func TestStatusWriterRejectsUnlabeledDuplicateControlPod(t *testing.T) {
	w, c, identity := statusFixture(t)
	controller := true
	duplicate := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace,
		Name:      "control-duplicate",
		UID:       "pod-uid-duplicate",
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: courier.GroupVersion.String(),
			Kind:       "CoderRun",
			Name:       testRunName,
			UID:        identity.RunUID,
			Controller: &controller,
		}},
	}, Spec: corev1.PodSpec{ServiceAccountName: identity.ControlServiceAccount}}
	if err := c.Create(context.Background(), duplicate); err != nil {
		t.Fatal(err)
	}

	checkpoint := &courier.Checkpoint{Plan: "must-not-write"}
	if err := w.Write(context.Background(), identity, HarnessPatch{Checkpoint: checkpoint}, nil); err == nil {
		t.Fatal("expected unlabeled duplicate control pod to make identity ambiguous")
	}
	got := &courier.CoderRun{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Checkpoint != nil {
		t.Fatalf("ambiguous control pod identity modified run status: %#v", got.Status)
	}
}

func TestStatusWriterRejectsStaleControlPod(t *testing.T) {
	w, c, identity := statusFixture(t)
	pod := &corev1.Pod{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: identity.ControlPod}, pod); err != nil {
		t.Fatal(err)
	}
	pod.UID = "replacement-pod-uid"
	if err := c.Update(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
	value := "sha"
	if err := w.Write(context.Background(), identity, HarnessPatch{LastCommit: &value}, nil); err == nil {
		t.Fatal("expected stale pod rejection")
	}
}

type conflictOnceClient struct {
	client.Client
	onConflict func(context.Context) error
	conflicted bool
}

func (c *conflictOnceClient) Status() client.SubResourceWriter {
	return conflictOnceStatusWriter{SubResourceWriter: c.Client.Status(), parent: c}
}

type conflictOnceStatusWriter struct {
	client.SubResourceWriter
	parent *conflictOnceClient
}

func (w conflictOnceStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if !w.parent.conflicted {
		w.parent.conflicted = true
		if err := w.parent.onConflict(ctx); err != nil {
			return err
		}
		return apierrors.NewConflict(schema.GroupResource{Group: courier.GroupVersion.Group, Resource: "coderruns"}, testRunName, errors.New("simulated concurrent status write"))
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

func TestStatusWriterRetriesCASAndRevalidatesLiveWorld(t *testing.T) {
	w, c, identity := statusFixture(t)
	conditions := []metav1.Condition{{Type: "operator", Status: metav1.ConditionTrue, Reason: "concurrent"}}
	injected := false
	wrapped := &conflictOnceClient{Client: c, onConflict: func(ctx context.Context) error {
		live := &courier.CoderRun{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: testRunName}, live); err != nil {
			return err
		}
		live.Status.Conditions = conditions
		live.Status.Phase = courier.PhaseRunning
		if err := c.Status().Update(ctx, live); err != nil {
			return err
		}
		injected = true
		return nil
	}}
	w.writer = wrapped
	lastCommit := "published-sha"
	validated := 0
	validate := func(_ context.Context, run *courier.CoderRun, _ *corev1.Pod, patch HarnessPatch) error {
		validated++
		if patch.LastCommit == nil || *patch.LastCommit != lastCommit {
			t.Fatal("callback received unexpected patch")
		}
		if injected && run.Status.Phase != courier.PhaseRunning {
			t.Fatalf("retry callback did not see concurrent phase: %q", run.Status.Phase)
		}
		return nil
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{LastCommit: &lastCommit}, validate); err != nil {
		t.Fatal(err)
	}
	if validated < 2 {
		t.Fatalf("validation calls = %d, want revalidation after conflict", validated)
	}
	got := &courier.CoderRun{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.LastCommit != lastCommit || got.Status.Phase != courier.PhaseRunning || len(got.Status.Conditions) != 1 || got.Status.Conditions[0].Type != "operator" {
		t.Fatalf("concurrent fields lost or patch missing: %#v", got.Status)
	}
}

func TestStatusWriterOnlyChangesRequestedHarnessFields(t *testing.T) {
	w, c, identity := statusFixture(t)
	live := &courier.CoderRun{}
	key := client.ObjectKey{Namespace: testNamespace, Name: testRunName}
	if err := c.Get(context.Background(), key, live); err != nil {
		t.Fatal(err)
	}
	live.Status.Phase = courier.PhaseRunning
	live.Status.Branch = "operator-branch"
	live.Status.LastCommit = "old"
	live.Status.Checkpoint = &courier.Checkpoint{Plan: "existing"}
	if err := c.Status().Update(context.Background(), live); err != nil {
		t.Fatal(err)
	}
	checkpoint := &courier.Checkpoint{Plan: "new"}
	if err := w.Write(context.Background(), identity, HarnessPatch{Checkpoint: checkpoint}, nil); err != nil {
		t.Fatal(err)
	}
	got := &courier.CoderRun{}
	if err := c.Get(context.Background(), key, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Checkpoint.Plan != "new" || got.Status.Phase != courier.PhaseRunning || got.Status.Branch != "operator-branch" || got.Status.LastCommit != "old" {
		t.Fatalf("status fields unexpectedly changed: %#v", got.Status)
	}
}

func activeOpFixture(opID string, coordinatorUID string) OperationAddition {
	return OperationAddition{
		OpID: opID,
		Operation: courier.ActiveOperation{
			BriefID:           "brief-1",
			CoordinatorPodUID: coordinatorUID,
			WorkerPodUID:      "worker-uid-a",
			DispatchedAt:      metav1.NewTime(metav1.Now().Rfc3339Copy().Time),
		},
	}
}

func TestStatusWriterAppliesAndClearsOperationEntries(t *testing.T) {
	w, c, identity := statusFixture(t)
	key := client.ObjectKey{Namespace: testNamespace, Name: testRunName}

	first := activeOpFixture("shell.brief-1.aaaa", string(identity.ControlPodUID))
	second := activeOpFixture("shell.brief-2.bbbb", string(identity.ControlPodUID))
	if err := w.Write(context.Background(), identity, HarnessPatch{AddOperation: &first}, nil); err != nil {
		t.Fatal(err)
	}
	// An identical re-add is idempotent: an uncertain acknowledgment is
	// resolved by re-sending the same entry.
	if err := w.Write(context.Background(), identity, HarnessPatch{AddOperation: &first}, nil); err != nil {
		t.Fatalf("identical re-add refused: %v", err)
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{AddOperation: &second}, nil); err != nil {
		t.Fatal(err)
	}
	got := &courier.CoderRun{}
	if err := c.Get(context.Background(), key, got); err != nil {
		t.Fatal(err)
	}
	if len(got.Status.ActiveOperations) != 2 {
		t.Fatalf("activeOperations = %#v, want two entries", got.Status.ActiveOperations)
	}
	// Clearing one entry must never drop the other.
	if err := w.Write(context.Background(), identity, HarnessPatch{ClearOperation: first.OpID}, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), key, got); err != nil {
		t.Fatal(err)
	}
	if _, ok := got.Status.ActiveOperations[second.OpID]; !ok {
		t.Fatalf("clearing %s dropped %s: %#v", first.OpID, second.OpID, got.Status.ActiveOperations)
	}
	if _, ok := got.Status.ActiveOperations[first.OpID]; ok {
		t.Fatalf("cleared entry %s survived: %#v", first.OpID, got.Status.ActiveOperations)
	}
	// Clearing an absent ID succeeds: clears are retried idempotently.
	if err := w.Write(context.Background(), identity, HarnessPatch{ClearOperation: first.OpID}, nil); err != nil {
		t.Fatalf("idempotent clear refused: %v", err)
	}
}

func TestStatusWriterRefusesConflictingReAdd(t *testing.T) {
	w, c, identity := statusFixture(t)
	addition := activeOpFixture("shell.brief-1.aaaa", string(identity.ControlPodUID))
	if err := w.Write(context.Background(), identity, HarnessPatch{AddOperation: &addition}, nil); err != nil {
		t.Fatal(err)
	}
	conflicting := addition
	conflicting.Operation.WorkerPodUID = "worker-uid-other"
	if err := w.Write(context.Background(), identity, HarnessPatch{AddOperation: &conflicting}, nil); err == nil {
		t.Fatal("expected a conflicting re-add of the same operation ID to be refused")
	}
	got := &courier.CoderRun{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.ActiveOperations[addition.OpID].WorkerPodUID != "worker-uid-a" {
		t.Fatalf("conflicting re-add overwrote dispatch evidence: %#v", got.Status.ActiveOperations)
	}
}

func TestStatusWriterFencesOperationAndHeartbeatIdentity(t *testing.T) {
	w, _, identity := statusFixture(t)
	foreign := activeOpFixture("shell.brief-1.aaaa", "pod-uid-previous-incarnation")
	if err := w.Write(context.Background(), identity, HarnessPatch{AddOperation: &foreign}, nil); err == nil {
		t.Fatal("expected an operation attributing itself to another control incarnation to be refused")
	}
	emptyWorker := activeOpFixture("shell.brief-1.aaaa", string(identity.ControlPodUID))
	emptyWorker.Operation.WorkerPodUID = ""
	if err := w.Write(context.Background(), identity, HarnessPatch{AddOperation: &emptyWorker}, nil); err == nil {
		t.Fatal("expected an operation without a worker UID to be refused")
	}
	malformed := activeOpFixture("shell/brief-1/aaaa", string(identity.ControlPodUID))
	if err := w.Write(context.Background(), identity, HarnessPatch{AddOperation: &malformed}, nil); err == nil {
		t.Fatal("expected a malformed operation ID to be refused")
	}
	foreignHeartbeat := &courier.Heartbeat{At: metav1.Now(), Kind: "tool", CoordinatorPodUID: "pod-uid-previous"}
	if err := w.Write(context.Background(), identity, HarnessPatch{Heartbeat: foreignHeartbeat}, nil); err == nil {
		t.Fatal("expected a heartbeat for another control incarnation to be refused")
	}
	unattributed := &courier.Heartbeat{At: metav1.Now(), Kind: "tool"}
	if err := w.Write(context.Background(), identity, HarnessPatch{Heartbeat: unattributed}, nil); err == nil {
		t.Fatal("expected an unattributed heartbeat to be refused")
	}
}

func TestStatusWriterReconcileOperationsDropsEveryEntry(t *testing.T) {
	w, c, identity := statusFixture(t)
	key := client.ObjectKey{Namespace: testNamespace, Name: testRunName}
	own := activeOpFixture("shell.brief-1.aaaa", string(identity.ControlPodUID))
	stale := activeOpFixture("shell.brief-0.0000", "pod-uid-previous-incarnation")
	if err := w.Write(context.Background(), identity, HarnessPatch{AddOperation: &own}, nil); err != nil {
		t.Fatal(err)
	}
	// The stale-incarnation entry cannot be added through the fence; write it
	// directly to model a set persisted by a previous incarnation.
	live := &courier.CoderRun{}
	if err := c.Get(context.Background(), key, live); err != nil {
		t.Fatal(err)
	}
	live.Status.ActiveOperations = map[string]courier.ActiveOperation{
		own.OpID:   own.Operation,
		stale.OpID: stale.Operation,
	}
	if err := c.Status().Update(context.Background(), live); err != nil {
		t.Fatal(err)
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{ReconcileOperations: true}, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), key, live); err != nil {
		t.Fatal(err)
	}
	if len(live.Status.ActiveOperations) != 0 {
		t.Fatalf("reconcile left entries behind: %#v", live.Status.ActiveOperations)
	}
}

func TestStatusWriterBoundsOperationSet(t *testing.T) {
	w, _, identity := statusFixture(t)
	for i := 0; i < maxActiveOperations; i++ {
		addition := activeOpIDFixture(i, string(identity.ControlPodUID))
		if err := w.Write(context.Background(), identity, HarnessPatch{AddOperation: &addition}, nil); err != nil {
			t.Fatalf("entry %d refused: %v", i, err)
		}
	}
	overflow := activeOpIDFixture(maxActiveOperations, string(identity.ControlPodUID))
	if err := w.Write(context.Background(), identity, HarnessPatch{AddOperation: &overflow}, nil); err == nil {
		t.Fatal("expected the bounded set to refuse another entry")
	}
}

func activeOpIDFixture(i int, coordinatorUID string) OperationAddition {
	return OperationAddition{
		OpID: "shell.brief-" + fmt.Sprint(i) + ".aaaa",
		Operation: courier.ActiveOperation{
			BriefID:           "brief-1",
			CoordinatorPodUID: coordinatorUID,
			WorkerPodUID:      "worker-uid-a",
			DispatchedAt:      metav1.NewTime(metav1.Now().Rfc3339Copy().Time),
		},
	}
}

// failingListReader fails every pod list, standing in for an API server
// that cannot answer the exactly-one-live-control scan.
type failingListReader struct {
	client.Client
}

func (failingListReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return errors.New("api server unavailable")
}

// TestStatusWriterAppliesTerminalResult proves the trusted native terminal
// result (#127) lands on the run's status through the same fenced write as
// every other harness field: the kind, reason, and incarnation UID persist,
// and the idempotent retry of the identical write succeeds — a lost
// acknowledgment must resolve, not deny.
func TestStatusWriterAppliesTerminalResult(t *testing.T) {
	w, c, identity := statusFixture(t)
	result := &courier.NativeResult{
		Kind:              courier.NativeResultPublished,
		Reason:            "published through the broker",
		CoordinatorPodUID: string(identity.ControlPodUID),
		At:                metav1.NewTime(metav1.Now().Rfc3339Copy().Time),
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{TerminalResult: result}, nil); err != nil {
		t.Fatalf("write terminal result: %v", err)
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{TerminalResult: result.DeepCopy()}, nil); err != nil {
		t.Fatalf("idempotent rewrite of the identical result: %v", err)
	}
	var run courier.CoderRun
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.NativeResult == nil || run.Status.NativeResult.Kind != courier.NativeResultPublished ||
		run.Status.NativeResult.CoordinatorPodUID != string(identity.ControlPodUID) {
		t.Fatalf("persisted result = %#v, want the fenced published result", run.Status.NativeResult)
	}
}

// TestStatusWriterTerminalResultIsSetOncePerIncarnation proves one control
// incarnation cannot honestly end twice: a different result for the same
// incarnation is refused, and the recorded one stands.
func TestStatusWriterTerminalResultIsSetOncePerIncarnation(t *testing.T) {
	w, c, identity := statusFixture(t)
	first := &courier.NativeResult{
		Kind:              courier.NativeResultPublished,
		Reason:            "published through the broker",
		CoordinatorPodUID: string(identity.ControlPodUID),
		At:                metav1.NewTime(metav1.Now().Rfc3339Copy().Time),
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{TerminalResult: first}, nil); err != nil {
		t.Fatalf("write first result: %v", err)
	}
	conflicting := &courier.NativeResult{
		Kind:              courier.NativeResultWorkloadFailed,
		Reason:            "undeclared ending",
		CoordinatorPodUID: string(identity.ControlPodUID),
		At:                metav1.NewTime(metav1.Now().Rfc3339Copy().Time),
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{TerminalResult: conflicting}, nil); err == nil {
		t.Fatal("conflicting result for the same incarnation was accepted")
	}
	var run courier.CoderRun
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.NativeResult == nil || run.Status.NativeResult.Kind != courier.NativeResultPublished {
		t.Fatalf("recorded result = %#v, want the first result left standing", run.Status.NativeResult)
	}
}

// TestStatusWriterTerminalResultReplacedByNewIncarnation proves a replacement
// incarnation records its own result over the stale one: the same-name
// replacement after an infrastructure relaunch must not inherit its
// predecessor's classification (#127).
func TestStatusWriterTerminalResultReplacedByNewIncarnation(t *testing.T) {
	w, c, identity := statusFixture(t)
	stale := &courier.NativeResult{
		Kind:              courier.NativeResultInfrastructureFailed,
		Reason:            "harness: model stream failed",
		CoordinatorPodUID: string(identity.ControlPodUID),
		At:                metav1.NewTime(metav1.Now().Rfc3339Copy().Time),
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{TerminalResult: stale}, nil); err != nil {
		t.Fatalf("write stale-incarnation result: %v", err)
	}
	// A second control pod for the same run, authenticated as itself.
	controller := true
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace, Name: "control-b", UID: "pod-uid-b",
		Labels:          map[string]string{"courier.misospace.dev/coderrun": testRunName, "courier.misospace.dev/component": "coordinator"},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: courier.GroupVersion.String(), Kind: "CoderRun", Name: testRunName, UID: identity.RunUID, Controller: &controller}},
	}, Spec: corev1.PodSpec{ServiceAccountName: "control-sa"}}
	if err := c.Create(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
	var run courier.CoderRun
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(context.Background(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "control-a"}}); err != nil {
		t.Fatal(err)
	}
	// Re-read the run so its resourceVersion is current for the next write.
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	fresh := &courier.NativeResult{
		Kind:              courier.NativeResultPublished,
		Reason:            "soft stop: published through the broker",
		CoordinatorPodUID: "pod-uid-b",
		At:                metav1.NewTime(metav1.Now().Rfc3339Copy().Time),
	}
	if err := w.Write(context.Background(), StatusIdentity{RunUID: identity.RunUID, ControlPod: "control-b", ControlPodUID: "pod-uid-b", ControlServiceAccount: "control-sa"}, HarnessPatch{TerminalResult: fresh}, nil); err != nil {
		t.Fatalf("new incarnation recording its own result: %v", err)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.NativeResult == nil || run.Status.NativeResult.CoordinatorPodUID != "pod-uid-b" ||
		run.Status.NativeResult.Kind != courier.NativeResultPublished {
		t.Fatalf("recorded result = %#v, want the new incarnation's result", run.Status.NativeResult)
	}
}

// TestStatusWriterFencesTerminalResultIdentity proves the fence: a result
// attributing itself to any other incarnation is refused, an unknown kind is
// refused, and a result-less patch shape is still an empty patch.
func TestStatusWriterFencesTerminalResultIdentity(t *testing.T) {
	w, _, identity := statusFixture(t)
	foreign := &courier.NativeResult{
		Kind:              courier.NativeResultPublished,
		CoordinatorPodUID: "pod-uid-not-this-incarnation",
		At:                metav1.NewTime(metav1.Now().Rfc3339Copy().Time),
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{TerminalResult: foreign}, nil); err == nil {
		t.Fatal("a foreign incarnation's terminal result was accepted")
	}
	unknown := &courier.NativeResult{
		Kind:              courier.NativeResultKind("genuinely_done"),
		CoordinatorPodUID: string(identity.ControlPodUID),
		At:                metav1.NewTime(metav1.Now().Rfc3339Copy().Time),
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{TerminalResult: unknown}, nil); err == nil {
		t.Fatal("an unknown result kind was accepted")
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{TerminalResult: &courier.NativeResult{Kind: courier.NativeResultPublished, CoordinatorPodUID: string(identity.ControlPodUID)}}, nil); err == nil {
		t.Fatal("a result with no time was accepted")
	}
}

// TestStatusWriterBoundsTerminalResultReason proves the durable-reason bound
// is the shared MaxNativeResultReasonBytes contract (#127 review): exactly at
// the bound the write lands, one byte over is a definite refusal — and the
// constant the broker enforces is the same one the CRD annotation and the
// control binary's persistence derive from, so the three ends cannot drift.
func TestStatusWriterBoundsTerminalResultReason(t *testing.T) {
	w, c, identity := statusFixture(t)
	atBound := &courier.NativeResult{
		Kind:              courier.NativeResultInfrastructureFailed,
		Reason:            strings.Repeat("a", courier.MaxNativeResultReasonBytes),
		CoordinatorPodUID: string(identity.ControlPodUID),
		At:                metav1.NewTime(metav1.Now().Rfc3339Copy().Time),
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{TerminalResult: atBound}, nil); err != nil {
		t.Fatalf("reason at the shared bound was refused: %v", err)
	}
	var run courier.CoderRun
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.NativeResult == nil || len(run.Status.NativeResult.Reason) != courier.MaxNativeResultReasonBytes {
		t.Fatalf("persisted reason length = %d, want the full at-bound reason", len(run.Status.NativeResult.Reason))
	}
	overBound := &courier.NativeResult{
		Kind:              courier.NativeResultInfrastructureFailed,
		Reason:            strings.Repeat("a", courier.MaxNativeResultReasonBytes+1),
		CoordinatorPodUID: string(identity.ControlPodUID),
		At:                metav1.NewTime(metav1.Now().Rfc3339Copy().Time),
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{TerminalResult: overBound}, nil); err == nil {
		t.Fatal("a reason over the shared bound was accepted")
	}
}

// testModelSurface returns a well-formed provenance record attributed to the
// given incarnation.
func testModelSurface(uid types.UID, digest string) *courier.ModelSurfaceProvenance {
	return &courier.ModelSurfaceProvenance{
		SchemaVersion:     courier.ModelSurfaceSchemaV1,
		Digest:            digest,
		CoordinatorPodUID: string(uid),
		At:                metav1.NewTime(metav1.Now().Rfc3339Copy().Time),
	}
}

// TestStatusWriterAppliesModelSurface proves the model-surface provenance
// digest (#730) lands on the run's status through the same fenced write as
// every other harness field, and the idempotent rewrite of the identical
// record succeeds — a lost acknowledgment must resolve, not deny.
func TestStatusWriterAppliesModelSurface(t *testing.T) {
	w, c, identity := statusFixture(t)
	digest := "sha256:" + strings.Repeat("a", 64)
	record := testModelSurface(identity.ControlPodUID, digest)
	if err := w.Write(context.Background(), identity, HarnessPatch{ModelSurface: record}, nil); err != nil {
		t.Fatalf("write model-surface provenance: %v", err)
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{ModelSurface: record.DeepCopy()}, nil); err != nil {
		t.Fatalf("idempotent rewrite of the identical record: %v", err)
	}
	var run courier.CoderRun
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.ModelSurface == nil || run.Status.ModelSurface.Digest != digest ||
		run.Status.ModelSurface.SchemaVersion != courier.ModelSurfaceSchemaV1 ||
		run.Status.ModelSurface.CoordinatorPodUID != string(identity.ControlPodUID) {
		t.Fatalf("persisted record = %#v, want the fenced digest record", run.Status.ModelSurface)
	}
}

// TestStatusWriterModelSurfaceIsSetOncePerIncarnation proves one control
// incarnation cannot honestly assemble two model surfaces: a different digest
// for the same incarnation is refused, and the recorded one stands.
func TestStatusWriterModelSurfaceIsSetOncePerIncarnation(t *testing.T) {
	w, c, identity := statusFixture(t)
	first := testModelSurface(identity.ControlPodUID, "sha256:"+strings.Repeat("a", 64))
	if err := w.Write(context.Background(), identity, HarnessPatch{ModelSurface: first}, nil); err != nil {
		t.Fatalf("write first record: %v", err)
	}
	conflicting := testModelSurface(identity.ControlPodUID, "sha256:"+strings.Repeat("b", 64))
	if err := w.Write(context.Background(), identity, HarnessPatch{ModelSurface: conflicting}, nil); err == nil {
		t.Fatal("conflicting digest for the same incarnation was accepted")
	}
	var run courier.CoderRun
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.ModelSurface == nil || run.Status.ModelSurface.Digest != first.Digest {
		t.Fatalf("recorded digest = %#v, want the first record left standing", run.Status.ModelSurface)
	}
}

// TestStatusWriterModelSurfaceReplacedByNewIncarnation proves a replacement
// incarnation records its own provenance over the stale one: a relaunch may
// run a different image, and its assembled surface is its own to record (#730).
func TestStatusWriterModelSurfaceReplacedByNewIncarnation(t *testing.T) {
	w, c, identity := statusFixture(t)
	stale := testModelSurface(identity.ControlPodUID, "sha256:"+strings.Repeat("a", 64))
	if err := w.Write(context.Background(), identity, HarnessPatch{ModelSurface: stale}, nil); err != nil {
		t.Fatalf("write stale-incarnation record: %v", err)
	}
	controller := true
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: testNamespace, Name: "control-b", UID: "pod-uid-b",
		Labels:          map[string]string{"courier.misospace.dev/coderrun": testRunName, "courier.misospace.dev/component": "coordinator"},
		OwnerReferences: []metav1.OwnerReference{{APIVersion: courier.GroupVersion.String(), Kind: "CoderRun", Name: testRunName, UID: identity.RunUID, Controller: &controller}},
	}, Spec: corev1.PodSpec{ServiceAccountName: "control-sa"}}
	if err := c.Create(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
	var run courier.CoderRun
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(context.Background(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "control-a"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	fresh := testModelSurface("pod-uid-b", "sha256:"+strings.Repeat("b", 64))
	if err := w.Write(context.Background(), StatusIdentity{RunUID: identity.RunUID, ControlPod: "control-b", ControlPodUID: "pod-uid-b", ControlServiceAccount: "control-sa"}, HarnessPatch{ModelSurface: fresh}, nil); err != nil {
		t.Fatalf("new incarnation recording its own provenance: %v", err)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.ModelSurface == nil || run.Status.ModelSurface.CoordinatorPodUID != "pod-uid-b" ||
		run.Status.ModelSurface.Digest != fresh.Digest {
		t.Fatalf("recorded record = %#v, want the new incarnation's record", run.Status.ModelSurface)
	}
}

// TestStatusWriterFencesModelSurfaceIdentity proves the fence and the
// structural validation (#730): a record attributing itself to any other
// incarnation is refused, an unknown schema version, a malformed digest, and
// a record with no time are refused.
func TestStatusWriterFencesModelSurfaceIdentity(t *testing.T) {
	w, _, identity := statusFixture(t)
	foreign := testModelSurface("pod-uid-not-this-incarnation", "sha256:"+strings.Repeat("a", 64))
	if err := w.Write(context.Background(), identity, HarnessPatch{ModelSurface: foreign}, nil); err == nil {
		t.Fatal("a foreign incarnation's provenance record was accepted")
	}
	unknownVersion := testModelSurface(identity.ControlPodUID, "sha256:"+strings.Repeat("a", 64))
	unknownVersion.SchemaVersion = 0
	if err := w.Write(context.Background(), identity, HarnessPatch{ModelSurface: unknownVersion}, nil); err == nil {
		t.Fatal("an unknown schema version was accepted")
	}
	malformed := testModelSurface(identity.ControlPodUID, "sha256:zz")
	if err := w.Write(context.Background(), identity, HarnessPatch{ModelSurface: malformed}, nil); err == nil {
		t.Fatal("a malformed digest was accepted")
	}
	noTime := testModelSurface(identity.ControlPodUID, "sha256:"+strings.Repeat("a", 64))
	noTime.At = metav1.Time{}
	if err := w.Write(context.Background(), identity, HarnessPatch{ModelSurface: noTime}, nil); err == nil {
		t.Fatal("a record with no time was accepted")
	}
}

// TestStatusWriterAppliesPullRequestIdentity proves the created pull
// request (#844) lands on status.pr — the number-string identity the
// operator's verification already reads — as a decimal, and the identical
// rewrite is the idempotent retry.
func TestStatusWriterAppliesPullRequestIdentity(t *testing.T) {
	w, c, identity := statusFixture(t)
	if err := w.Write(context.Background(), identity, HarnessPatch{PullRequest: &PullRequestRecord{Number: 845}}, nil); err != nil {
		t.Fatalf("write pull-request identity: %v", err)
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{PullRequest: &PullRequestRecord{Number: 845}}, nil); err != nil {
		t.Fatalf("idempotent rewrite of the identical identity: %v", err)
	}
	var run courier.CoderRun
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.PR != "845" {
		t.Fatalf("status.pr = %q, want the recorded number", run.Status.PR)
	}
}

// TestStatusWriterPullRequestIsOneIdentityPerRun proves the create route
// can never legitimately open a second pull request at the pinned head, so
// a different number after one is recorded is refused and the recorded one
// stands — the same value written by a replacement incarnation is the
// adopted-pull-request recovery and stays accepted.
func TestStatusWriterPullRequestIsOneIdentityPerRun(t *testing.T) {
	w, c, identity := statusFixture(t)
	if err := w.Write(context.Background(), identity, HarnessPatch{PullRequest: &PullRequestRecord{Number: 845}}, nil); err != nil {
		t.Fatalf("write first identity: %v", err)
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{PullRequest: &PullRequestRecord{Number: 999}}, nil); err == nil {
		t.Fatal("a second pull-request identity was accepted")
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{PullRequest: &PullRequestRecord{Number: 845}}, nil); err != nil {
		t.Fatalf("a replacement incarnation re-recording the adopted identity: %v", err)
	}
	var run courier.CoderRun
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.PR != "845" {
		t.Fatalf("status.pr = %q, want the first identity left standing", run.Status.PR)
	}
}

// TestStatusWriterRejectsMalformedPullRequestIdentity proves the structural
// bound: only a real positive number is a pull-request identity, and the
// malformed write never touches the run.
func TestStatusWriterRejectsMalformedPullRequestIdentity(t *testing.T) {
	w, c, identity := statusFixture(t)
	for _, number := range []int{0, -1} {
		if err := w.Write(context.Background(), identity, HarnessPatch{PullRequest: &PullRequestRecord{Number: number}}, nil); err == nil {
			t.Fatalf("malformed pull-request number %d was accepted", number)
		}
	}
	var run courier.CoderRun
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.PR != "" {
		t.Fatalf("status.pr = %q, want the refused writes to have recorded nothing", run.Status.PR)
	}
}

// TestStatusWriterPullRequestFenceComparesNumerically proves the fence
// survives non-canonical identities the operator may already have recorded:
// a recorded " 845 " still matches a write of 845 and normalizes, while an
// identity that is not a number (a hand-recorded URL) is refused rather than
// laundered into a canonical number (#844).
func TestStatusWriterPullRequestFenceComparesNumerically(t *testing.T) {
	w, c, identity := statusFixture(t)
	seed := func(value string) {
		var run courier.CoderRun
		if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
			t.Fatal(err)
		}
		run.Status.PR = value
		if err := c.Status().Update(context.Background(), &run); err != nil {
			t.Fatal(err)
		}
	}
	seed(" 845 ")
	if err := w.Write(context.Background(), identity, HarnessPatch{PullRequest: &PullRequestRecord{Number: 845}}, nil); err != nil {
		t.Fatalf("write matching a whitespace-recorded number: %v", err)
	}
	var run courier.CoderRun
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.PR != "845" {
		t.Fatalf("status.pr = %q, want the canonical number", run.Status.PR)
	}
	seed("https://github.com/owner/repo/pull/845")
	if err := w.Write(context.Background(), identity, HarnessPatch{PullRequest: &PullRequestRecord{Number: 845}}, nil); err == nil {
		t.Fatal("a non-numeric recorded identity was rewritten without proof it names the same pull request")
	}
	if err := w.Write(context.Background(), identity, HarnessPatch{PullRequest: &PullRequestRecord{Number: 846}}, nil); err == nil {
		t.Fatal("a different number than the recorded identity was accepted")
	}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: testRunName}, &run); err != nil {
		t.Fatal(err)
	}
	if run.Status.PR != "https://github.com/owner/repo/pull/845" {
		t.Fatalf("status.pr = %q, want the refused writes to have left the recorded identity standing", run.Status.PR)
	}
}
