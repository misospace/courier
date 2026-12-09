package litellm

import (
	"context"
	"os"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/misospace/courier/internal/connector"
)

var (
	envtestServer     *envtest.Environment
	envtestRESTConfig *rest.Config
)

func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		os.Exit(m.Run())
	}

	envtestServer = &envtest.Environment{
		CRDDirectoryPaths:     []string{"testdata"},
		ErrorIfCRDPathMissing: true,
	}
	config, err := envtestServer.Start()
	if err != nil {
		panic(err)
	}
	envtestRESTConfig = config
	exitCode := m.Run()
	if err := envtestServer.Stop(); err != nil && exitCode == 0 {
		exitCode = 1
	}
	os.Exit(exitCode)
}

func requireEnvtest(t *testing.T) {
	t.Helper()
	if envtestRESTConfig == nil {
		t.Skip("KUBEBUILDER_ASSETS is not set")
	}
}

func createNamespace(t *testing.T, ctx context.Context, name string) string {
	t.Helper()
	clientset, err := kubernetes.NewForConfig(envtestRESTConfig)
	if err != nil {
		t.Fatalf("clientset: %v", err)
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if _, err := clientset.CoreV1().Namespaces().Create(ctx, ns, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	t.Cleanup(func() {
		_ = clientset.CoreV1().Namespaces().Delete(context.Background(), name, metav1.DeleteOptions{})
	})
	return name
}

func createCR(t *testing.T, ctx context.Context, dyn dynamic.Interface, gvr schema.GroupVersionResource, obj *unstructured.Unstructured) *unstructured.Unstructured {
	t.Helper()
	created, err := dyn.Resource(gvr).Namespace(obj.GetNamespace()).Create(ctx, obj, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create %s: %v", obj.GetName(), err)
	}
	return created
}

func TestDiscoverInstalledCRDsAvailable(t *testing.T) {
	requireEnvtest(t)
	ctx := context.Background()
	ns := createNamespace(t, ctx, "litellm-available")
	dyn := dynamic.NewForConfigOrDie(envtestRESTConfig)

	created := createCR(t, ctx, dyn, proxyGVR, proxyObject(ns, "gw", nil, false))
	// The status subresource drops status on create, so Ready rides a separate update.
	if err := unstructured.SetNestedSlice(created.Object, []any{map[string]any{
		"type":               "Ready",
		"status":             "True",
		"reason":             "Reconciled",
		"message":            "proxy ready",
		"lastTransitionTime": "2026-01-01T00:00:00Z",
	}}, "status", "conditions"); err != nil {
		t.Fatalf("set conditions: %v", err)
	}
	if _, err := dyn.Resource(proxyGVR).Namespace(ns).UpdateStatus(ctx, created, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update proxy status: %v", err)
	}
	createCR(t, ctx, dyn, modelGVR, modelObject(ns, "free", nil, "", ""))
	createCR(t, ctx, dyn, modelGVR, modelObject(ns, "pinned", nil, "gw", ""))

	d := &Discovery{Dynamic: dyn, Namespaces: []string{ns}}
	res := d.Discover(ctx)

	if res.TotalProxies() != 1 || res.TotalModels() != 2 {
		t.Fatalf("counts = %d proxies, %d models, want 1 and 2", res.TotalProxies(), res.TotalModels())
	}
	if res.Availability != connector.AvailabilityAvailable {
		t.Errorf("availability = %q, want available", res.Availability)
	}
	if res.Capability != connector.CapabilitySupported {
		t.Errorf("capability = %q, want supported", res.Capability)
	}
	if res.Diagnostics.Ambiguous.Count+res.Diagnostics.Dangling.Count+res.Diagnostics.NotReady.Count != 0 {
		t.Errorf("unexpected diagnostics: %+v", res.Diagnostics)
	}
}

func TestDiscoverAbsentCRDs(t *testing.T) {
	requireEnvtest(t)
	ctx := context.Background()

	// A second bare control plane without the LiteLLM CRDs: absence is a
	// cluster-global condition discovered only against a real API server.
	bare := &envtest.Environment{}
	config, err := bare.Start()
	if err != nil {
		t.Fatalf("start bare envtest: %v", err)
	}
	t.Cleanup(func() { _ = bare.Stop() })

	d := &Discovery{Dynamic: dynamic.NewForConfigOrDie(config), Namespaces: []string{"default"}}
	res := d.Discover(ctx)

	if !res.Diagnostics.CRDsAbsent {
		t.Fatalf("crdsAbsent = false, want the absent-CRD diagnostic: %+v", res.Diagnostics)
	}
	if res.Capability != connector.CapabilityUnsupported {
		t.Errorf("capability = %q, want unsupported", res.Capability)
	}
	if res.Availability != connector.AvailabilityUnsupported {
		t.Errorf("availability = %q, want unsupported", res.Availability)
	}
}

func TestDiscoverForbidden(t *testing.T) {
	requireEnvtest(t)
	ctx := context.Background()
	ns := createNamespace(t, ctx, "litellm-forbidden")

	user, err := envtestServer.AddUser(envtest.User{Name: "litellm-unprivileged"}, envtestServer.Config)
	if err != nil {
		t.Fatalf("add user: %v", err)
	}
	dyn := dynamic.NewForConfigOrDie(user.Config())

	d := &Discovery{Dynamic: dyn, Namespaces: []string{ns}}
	res := d.Discover(ctx)

	if res.Diagnostics.CRDsAbsent {
		t.Errorf("crdsAbsent = true, want the forbidden class while the CRDs exist")
	}
	if res.Capability != connector.CapabilitySupported {
		t.Errorf("capability = %q, want supported", res.Capability)
	}
	if res.Availability != connector.AvailabilityUnreachable {
		t.Errorf("availability = %q, want unreachable", res.Availability)
	}
	if res.Diagnostics.Forbidden.Count != 1 || len(res.Diagnostics.Forbidden.Samples) != 1 ||
		res.Diagnostics.Forbidden.Samples[0] != ns {
		t.Errorf("forbidden = %+v, want the namespace sampled once", res.Diagnostics.Forbidden)
	}
	if len(res.Namespaces) != 1 || !res.Namespaces[0].Forbidden {
		t.Errorf("namespace status = %+v, want Forbidden", res.Namespaces)
	}
}
