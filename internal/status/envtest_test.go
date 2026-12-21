package status

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

var (
	envtestClient client.Client
	envtestServer *envtest.Environment
)

func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		os.Exit(m.Run())
	}

	envtestServer = &envtest.Environment{
		CRDDirectoryPaths:     []string{"../../charts/courier/crd-manifests"},
		ErrorIfCRDPathMissing: true,
	}
	config, err := envtestServer.Start()
	if err != nil {
		panic(err)
	}
	scheme := runtime.NewScheme()
	if err := courierv1alpha1.AddToScheme(scheme); err != nil {
		_ = envtestServer.Stop()
		panic(err)
	}
	envtestClient, err = client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		_ = envtestServer.Stop()
		panic(err)
	}
	exitCode := m.Run()
	if err := envtestServer.Stop(); err != nil && exitCode == 0 {
		exitCode = 1
	}
	os.Exit(exitCode)
}

// envtestRun builds a run the API server accepts: a resolve-issue run with a
// source, a work item, a repo, a ref, and a lane.
func envtestRun(name string) *courierv1alpha1.CoderRun {
	return &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: courierv1alpha1.CoderRunSpec{
			Mode:       courierv1alpha1.ModeResolveIssue,
			Source:     "manual",
			WorkItemID: name,
			Repo:       "acme/widgets",
			Ref:        14,
			Lane:       "envtest-lane",
		},
	}
}

func envtestKey(name string) types.NamespacedName {
	return types.NamespacedName{Namespace: "default", Name: name}
}

// envtestStatusMember reads the run as unstructured and reports whether the
// stored object carries a status member at all, alongside its raw content.
func envtestStatusMember(t *testing.T, name string) (bool, string) {
	t.Helper()
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(courierv1alpha1.GroupVersion.WithKind("CoderRun"))
	if err := envtestClient.Get(context.Background(), envtestKey(name), u); err != nil {
		t.Fatalf("get run %q: %v", name, err)
	}
	raw, ok := u.Object["status"]
	if !ok {
		return false, ""
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		t.Fatalf("encode status member: %v", err)
	}
	return true, string(encoded)
}

// TestEnvtestFencedPatchOnAFreshRun pins the fenced write against the real
// API server (#1139): a run nobody has written to yet stores no status
// member, and an RFC 6902 add operation requires its parent to exist. The
// fenced write must still land the operator's field.
func TestEnvtestFencedPatchOnAFreshRun(t *testing.T) {
	if envtestClient == nil {
		t.Skip("KUBEBUILDER_ASSETS is not set")
	}
	ctx := context.Background()
	name := "fenced-fresh"
	if err := envtestClient.Create(ctx, envtestRun(name)); err != nil {
		t.Fatal(err)
	}
	var stored courierv1alpha1.CoderRun
	if err := envtestClient.Get(ctx, envtestKey(name), &stored); err != nil {
		t.Fatal(err)
	}
	if present, _ := envtestStatusMember(t, name); present {
		t.Fatal("fresh run already carries a status member; the regression is not exercised")
	}

	writer := KubePatchWriter{Client: envtestClient}
	patch, err := marshalPatch(envtestKey(name), OperatorPatch{Phase: courierv1alpha1.PhaseRunning})
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.PatchStatusFenced(ctx, envtestKey(name), patch, string(stored.UID)); err != nil {
		t.Fatalf("fenced patch on a run with no status member: %v", err)
	}

	var updated courierv1alpha1.CoderRun
	if err := envtestClient.Get(ctx, envtestKey(name), &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != courierv1alpha1.PhaseRunning {
		t.Fatalf("phase = %q, want Running", updated.Status.Phase)
	}
	if present, _ := envtestStatusMember(t, name); !present {
		t.Fatal("status member still absent after the fenced patch")
	}
}

// TestEnvtestFencedPatchPreservesHarnessOwnedStatus pins that the fenced
// write touches only the operator's field: the harness-owned checkpoint and
// last commit must survive it.
func TestEnvtestFencedPatchPreservesHarnessOwnedStatus(t *testing.T) {
	if envtestClient == nil {
		t.Skip("KUBEBUILDER_ASSETS is not set")
	}
	ctx := context.Background()
	name := "fenced-harness-status"
	if err := envtestClient.Create(ctx, envtestRun(name)); err != nil {
		t.Fatal(err)
	}
	var stored courierv1alpha1.CoderRun
	if err := envtestClient.Get(ctx, envtestKey(name), &stored); err != nil {
		t.Fatal(err)
	}
	seed := &courierv1alpha1.CoderRun{}
	seed.Namespace, seed.Name = "default", name
	if err := envtestClient.Status().Patch(ctx, seed,
		client.RawPatch(types.MergePatchType, []byte(`{"status":{"checkpoint":{"plan":"keep me"},"lastCommit":"abc123"}}`)),
	); err != nil {
		t.Fatalf("seed harness status: %v", err)
	}

	writer := KubePatchWriter{Client: envtestClient}
	patch, err := marshalPatch(envtestKey(name), OperatorPatch{Phase: courierv1alpha1.PhaseVerifying})
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.PatchStatusFenced(ctx, envtestKey(name), patch, string(stored.UID)); err != nil {
		t.Fatalf("fenced patch over a harness-written status: %v", err)
	}

	var updated courierv1alpha1.CoderRun
	if err := envtestClient.Get(ctx, envtestKey(name), &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != courierv1alpha1.PhaseVerifying {
		t.Fatalf("phase = %q, want Verifying", updated.Status.Phase)
	}
	if updated.Status.Checkpoint == nil || updated.Status.Checkpoint.Plan != "keep me" {
		t.Fatalf("checkpoint = %#v, want the harness checkpoint intact", updated.Status.Checkpoint)
	}
	if updated.Status.LastCommit != "abc123" {
		t.Fatalf("lastCommit = %q, want abc123", updated.Status.LastCommit)
	}
}

// TestEnvtestFencedPatchRejectsAStaleUID pins the incarnation fence against
// the real API server: a run deleted and recreated under the same name must
// reject the fenced write, and the replacement must not be mutated — not even
// by the status member the recovery path would otherwise create.
func TestEnvtestFencedPatchRejectsAStaleUID(t *testing.T) {
	if envtestClient == nil {
		t.Skip("KUBEBUILDER_ASSETS is not set")
	}
	ctx := context.Background()
	name := "fenced-stale-uid"
	if err := envtestClient.Create(ctx, envtestRun(name)); err != nil {
		t.Fatal(err)
	}
	var original courierv1alpha1.CoderRun
	if err := envtestClient.Get(ctx, envtestKey(name), &original); err != nil {
		t.Fatal(err)
	}
	if err := replaceEnvtestRun(ctx, name); err != nil {
		t.Fatal(err)
	}
	var replacement courierv1alpha1.CoderRun
	if err := envtestClient.Get(ctx, envtestKey(name), &replacement); err != nil {
		t.Fatal(err)
	}
	if replacement.UID == original.UID {
		t.Fatal("recreated run kept the original uid; the fence is not exercised")
	}

	writer := KubePatchWriter{Client: envtestClient}
	patch, err := marshalPatch(envtestKey(name), OperatorPatch{Phase: courierv1alpha1.PhaseRunning})
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.PatchStatusFenced(ctx, envtestKey(name), patch, string(original.UID)); err == nil {
		t.Fatal("fenced patch applied to a run that is not the observed incarnation")
	}

	var updated courierv1alpha1.CoderRun
	if err := envtestClient.Get(ctx, envtestKey(name), &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != "" {
		t.Fatalf("phase = %q, want empty: the rejected patch must not land", updated.Status.Phase)
	}
	if present, content := envtestStatusMember(t, name); present {
		t.Fatalf("status member created on the replacement run: %s", content)
	}
}

// TestEnvtestFencedPatchRejectsAReplacementInTheRecoveryWindow pins the
// window between the recovery's live read and its write: a run replaced
// under the same name in that window must reject the whole write, and the
// replacement must not gain a status member it was never given.
func TestEnvtestFencedPatchRejectsAReplacementInTheRecoveryWindow(t *testing.T) {
	if envtestClient == nil {
		t.Skip("KUBEBUILDER_ASSETS is not set")
	}
	ctx := context.Background()
	name := "fenced-recovery-window"
	if err := envtestClient.Create(ctx, envtestRun(name)); err != nil {
		t.Fatal(err)
	}
	var original courierv1alpha1.CoderRun
	if err := envtestClient.Get(ctx, envtestKey(name), &original); err != nil {
		t.Fatal(err)
	}

	// The replacement happens in the window: after the writer's live read of
	// the run, before the write that read decided on.
	var replaceErr error
	writer := KubePatchWriter{Client: &replacingClient{
		Client: envtestClient,
		afterRead: func(ctx context.Context) error {
			replaceErr = replaceEnvtestRun(ctx, name)
			return nil
		},
	}}
	patch, err := marshalPatch(envtestKey(name), OperatorPatch{Phase: courierv1alpha1.PhaseRunning})
	if err != nil {
		t.Fatal(err)
	}
	err = writer.PatchStatusFenced(ctx, envtestKey(name), patch, string(original.UID))
	if replaceErr != nil {
		t.Fatalf("replace the run: %v", replaceErr)
	}
	if err == nil {
		t.Fatal("the fenced write landed on a run that is not the observed incarnation")
	}

	var replacement courierv1alpha1.CoderRun
	if err := envtestClient.Get(ctx, envtestKey(name), &replacement); err != nil {
		t.Fatal(err)
	}
	if replacement.UID == original.UID {
		t.Fatal("the run was not replaced; the window is not exercised")
	}
	if present, content := envtestStatusMember(t, name); present {
		t.Fatalf("status member created on the replacement run: %s", content)
	}
}

// replacingClient runs a hook after the writer's live read of a run, so a
// test can replace the run in the window between that read and the write it
// decided on.
type replacingClient struct {
	client.Client
	afterRead func(context.Context) error
}

func (c *replacingClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if _, ok := obj.(*unstructured.Unstructured); !ok || c.afterRead == nil {
		return nil
	}
	afterRead := c.afterRead
	c.afterRead = nil
	return afterRead(ctx)
}

// replaceEnvtestRun deletes the named run and creates its replacement under
// the same name.
func replaceEnvtestRun(ctx context.Context, name string) error {
	var original courierv1alpha1.CoderRun
	if err := envtestClient.Get(ctx, envtestKey(name), &original); err != nil {
		return err
	}
	if err := envtestClient.Delete(ctx, &original); err != nil {
		return err
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := envtestClient.Get(ctx, envtestKey(name), &courierv1alpha1.CoderRun{})
		if apierrors.IsNotFound(err) {
			break
		}
		if err != nil {
			return err
		}
		if time.Now().After(deadline) {
			return errors.New("run was not deleted in time")
		}
		time.Sleep(50 * time.Millisecond)
	}
	return envtestClient.Create(ctx, envtestRun(name))
}
