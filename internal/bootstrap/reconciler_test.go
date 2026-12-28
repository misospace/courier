package bootstrap

import (
	"context"
	"errors"
	"testing"
	"time"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestReconcileAllCreatesMissingProfileWithOwnerLabel(t *testing.T) {
	kubeClient := newBootstrapClient(t)
	provider := &staticProvider{profiles: []Profile{{
		Name:         "local",
		RuntimeImage: "ghcr.io/misospace/coordinator:1.0.0",
		Concurrency:  3,
		Roles:        map[string]string{"coordinator": "claude-sonnet-4-5", "coder": "gpt-5"},
		Framing:      "One A100 GPU, no load tool.\nPrefer a single parallel worker.\n",
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	var got courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "local"}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Labels[OwnerLabelKey] != OwnerLabelValue {
		t.Fatalf("labels = %#v, want the owner label", got.Labels)
	}
	if got.Spec.RuntimeImage != "ghcr.io/misospace/coordinator:1.0.0" {
		t.Fatalf("runtimeImage = %q, want the configured image", got.Spec.RuntimeImage)
	}
	if got.Spec.Concurrency != 3 {
		t.Fatalf("concurrency = %d, want 3", got.Spec.Concurrency)
	}
	if got.Spec.Roles["coordinator"] != "claude-sonnet-4-5" || got.Spec.Roles["coder"] != "gpt-5" {
		t.Fatalf("roles = %#v, want both roles", got.Spec.Roles)
	}
	if got.Spec.Framing != "One A100 GPU, no load tool.\nPrefer a single parallel worker.\n" {
		t.Fatalf("framing = %q, want the multi-line framing round-tripped", got.Spec.Framing)
	}
}

func TestReconcileAllRestoresDriftedManagedProfile(t *testing.T) {
	drifted := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "courier",
			Name:        "local",
			Labels:      map[string]string{OwnerLabelKey: OwnerLabelValue},
			Annotations: map[string]string{courierv1alpha1.SuspendAnnotation: "true"},
		},
		Spec: courierv1alpha1.LaneProfileSpec{
			Concurrency: 1,
			Roles:       map[string]string{"coordinator": "old-model", "coder": "old-model"},
		},
	}
	kubeClient := newBootstrapClient(t, drifted)
	provider := &staticProvider{profiles: []Profile{{
		Name:         "local",
		RuntimeImage: "ghcr.io/misospace/coordinator:2.0.0",
		Concurrency:  3,
		Roles:        map[string]string{"coordinator": "claude-opus-4-5", "coder": "gpt-5"},
		Framing:      "Restore the framing when any spec field drifts.\n",
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	var got courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "local"}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.Concurrency != 3 {
		t.Fatalf("concurrency = %d, want 3", got.Spec.Concurrency)
	}
	if got.Spec.RuntimeImage != "ghcr.io/misospace/coordinator:2.0.0" {
		t.Fatalf("runtimeImage = %q, want the restored image", got.Spec.RuntimeImage)
	}
	if got.Spec.Roles["coordinator"] != "claude-opus-4-5" || got.Spec.Roles["coder"] != "gpt-5" {
		t.Fatalf("roles = %#v, want the desired roles", got.Spec.Roles)
	}
	if got.Spec.Framing != "Restore the framing when any spec field drifts.\n" {
		t.Fatalf("framing = %q, want the framing round-tripped on restore", got.Spec.Framing)
	}
	if got.Annotations[courierv1alpha1.SuspendAnnotation] != "true" {
		t.Fatalf("suspend annotation = %q, want it preserved through a drift restore", got.Annotations[courierv1alpha1.SuspendAnnotation])
	}
}

func TestReconcileAllIsIdempotent(t *testing.T) {
	// The fake client has no cache-staleness fidelity, so the get-then-create
	// race is not exercised here; AlreadyExists/Conflict absorption is covered
	// by the interceptor tests.
	kubeClient := newBootstrapClient(t)
	provider := &staticProvider{profiles: []Profile{{
		Name: "local", Concurrency: 1, Roles: map[string]string{"coder": "gpt-5"},
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	var first courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "local"}, &first); err != nil {
		t.Fatal(err)
	}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	var second courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "local"}, &second); err != nil {
		t.Fatal(err)
	}
	if second.ResourceVersion != first.ResourceVersion {
		t.Fatalf("resourceVersion changed %s -> %s, want no write on steady state", first.ResourceVersion, second.ResourceVersion)
	}
}

func TestReconcileAllBlockedByUnmanagedProfile(t *testing.T) {
	existing := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Namespace: "courier", Name: "local"},
		Spec: courierv1alpha1.LaneProfileSpec{
			Concurrency: 7,
			Roles:       map[string]string{"coder": "gpt-5"},
		},
	}
	kubeClient := newBootstrapClient(t, existing)
	provider := &staticProvider{profiles: []Profile{{
		Name: "local", Concurrency: 1, Roles: map[string]string{"coder": "claude-sonnet-4-5"},
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	err := r.ReconcileAll(context.Background())
	if !errors.Is(err, ErrProfileUnmanaged) {
		t.Fatalf("error = %v, want ErrProfileUnmanaged", err)
	}
	var got courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "local"}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.Concurrency != 7 || got.Spec.Roles["coder"] != "gpt-5" {
		t.Fatalf("unmanaged spec was modified: %#v", got.Spec)
	}
	if got.Labels != nil {
		t.Fatalf("unmanaged labels were modified: %#v", got.Labels)
	}
}

func TestReconcileAllLeavesUnlistedProfilesUntouched(t *testing.T) {
	userLane := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Namespace: "courier", Name: "user-lane"},
		Spec: courierv1alpha1.LaneProfileSpec{
			Concurrency: 5,
			Roles:       map[string]string{"coder": "gpt-5"},
		},
	}
	kubeClient := newBootstrapClient(t, userLane)
	provider := &staticProvider{profiles: []Profile{
		{Name: "local", Concurrency: 1, Roles: map[string]string{"coder": "claude-sonnet-4-5"}},
		{Name: "managed", Concurrency: 2, Roles: map[string]string{"coder": "claude-sonnet-4-5"}},
	}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}

	// The config shrinks: "managed" is no longer listed.
	provider.profiles = []Profile{
		{Name: "local", Concurrency: 1, Roles: map[string]string{"coder": "claude-sonnet-4-5"}},
	}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}

	var managed courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "managed"}, &managed); err != nil {
		t.Fatalf("previously managed profile was deleted: %v", err)
	}
	if managed.Spec.Concurrency != 2 {
		t.Fatalf("left-behind managed profile was modified: %d", managed.Spec.Concurrency)
	}

	var user courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "user-lane"}, &user); err != nil {
		t.Fatalf("user profile was deleted: %v", err)
	}
	if user.Spec.Concurrency != 5 {
		t.Fatalf("user profile spec was modified: %d", user.Spec.Concurrency)
	}
	if _, ok := user.Labels[OwnerLabelKey]; ok {
		t.Fatal("user profile was labeled as bootstrap-managed")
	}
}

func TestReconcileAllNoConfigIsNoop(t *testing.T) {
	kubeClient := newBootstrapClient(t)
	provider := &staticProvider{}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatalf("ReconcileAll() = %v, want nil for an empty config", err)
	}
	var lanes courierv1alpha1.LaneProfileList
	if err := kubeClient.List(context.Background(), &lanes, client.InNamespace("courier")); err != nil {
		t.Fatal(err)
	}
	if len(lanes.Items) != 0 {
		t.Fatalf("created %d LaneProfiles, want none", len(lanes.Items))
	}
}

func TestReconcileAllWrapsProviderError(t *testing.T) {
	want := errors.New("config unavailable")
	kubeClient := newBootstrapClient(t)
	provider := &staticProvider{err: want}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	err := r.ReconcileAll(context.Background())
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want wrapped %v", err, want)
	}
}

func TestReconcilerStartValidation(t *testing.T) {
	kubeClient := newBootstrapClient(t)
	provider := &staticProvider{profiles: []Profile{{Name: "local", Roles: map[string]string{"coder": "gpt-5"}}}}
	// Validation errors return before the ticker loop, so an uncanceled
	// context is safe here.
	if err := (&Reconciler{Client: kubeClient, Provider: provider}).Start(context.Background()); err == nil {
		t.Fatal("missing namespace was accepted")
	}
	if err := (&Reconciler{Client: kubeClient, Namespace: "courier"}).Start(context.Background()); err == nil {
		t.Fatal("missing provider was accepted")
	}
}

func TestReconcilerStartRunsPassesAndReturnsOnContextDone(t *testing.T) {
	kubeClient := newBootstrapClient(t)
	provider := &staticProvider{profiles: []Profile{{Name: "local", Concurrency: 1, Roles: map[string]string{"coder": "gpt-5"}}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider, Interval: 20 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Start(ctx) }()

	// Wait for the immediate pass to create the profile.
	deadline := time.After(2 * time.Second)
	for {
		var got courierv1alpha1.LaneProfile
		if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: "courier", Name: "local"}, &got); err == nil {
			break
		}
		select {
		case <-deadline:
			t.Fatal("immediate pass did not create the profile")
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Start() = %v, want nil on context done", err)
	}
}

func TestEnsureAbsorbsCreateAlreadyExists(t *testing.T) {
	laneResource := schema.GroupResource{
		Group:    "courier.misospace.dev",
		Resource: "laneprofiles",
	}
	// Only the write is intercepted; Get flows through to the fake client.
	kubeClient := fake.NewClientBuilder().
		WithScheme(bootstrapScheme()).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				return apierrors.NewAlreadyExists(laneResource, obj.GetName())
			},
		}).
		Build()
	provider := &staticProvider{profiles: []Profile{{
		Name: "local", Concurrency: 1, Roles: map[string]string{"coder": "gpt-5"},
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatalf("ReconcileAll() = %v, want nil (AlreadyExists absorbed)", err)
	}
}

func TestEnsureAbsorbsUpdateConflict(t *testing.T) {
	existing := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "courier",
			Name:      "local",
			Labels:    map[string]string{OwnerLabelKey: OwnerLabelValue},
		},
		Spec: courierv1alpha1.LaneProfileSpec{
			Concurrency: 1,
			Roles:       map[string]string{"coder": "old-model"},
		},
	}
	laneResource := schema.GroupResource{
		Group:    "courier.misospace.dev",
		Resource: "laneprofiles",
	}
	kubeClient := fake.NewClientBuilder().
		WithScheme(bootstrapScheme()).
		WithObjects(existing).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				return apierrors.NewConflict(laneResource, obj.GetName(), nil)
			},
		}).
		Build()
	provider := &staticProvider{profiles: []Profile{{
		Name: "local", Concurrency: 2, Roles: map[string]string{"coder": "gpt-5"},
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatalf("ReconcileAll() = %v, want nil (Conflict absorbed)", err)
	}
}

func TestReconcileAllCollisionDedupKeepsReturningError(t *testing.T) {
	existing := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Namespace: "courier", Name: "local"},
		Spec: courierv1alpha1.LaneProfileSpec{
			Concurrency: 7,
			Roles:       map[string]string{"coder": "gpt-5"},
		},
	}
	kubeClient := newBootstrapClient(t, existing)
	provider := &staticProvider{profiles: []Profile{{
		Name: "local", Concurrency: 1, Roles: map[string]string{"coder": "claude-sonnet-4-5"},
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider, Interval: 20 * time.Millisecond}
	for pass := 1; pass <= 2; pass++ {
		err := r.ReconcileAll(context.Background())
		if !errors.Is(err, ErrProfileUnmanaged) {
			t.Fatalf("pass %d: error = %v, want ErrProfileUnmanaged", pass, err)
		}
	}

	// The fix guards Start's per-pass logging (logPassErrors): a persistent
	// collision must not make Start exit. Run Start for a few ticks with the
	// collision in place and confirm it stays alive and returns nil on context
	// done. No log capture: liveness is the contract.
	startCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Start(startCtx) }()
	select {
	case err := <-done:
		t.Fatalf("Start() = %v, want it to keep running on a persistent collision", err)
	case <-time.After(500 * time.Millisecond):
		cancel()
	}
	if err := <-done; err != nil {
		t.Fatalf("Start() = %v, want nil on context done", err)
	}
}

func TestReconcileAllTransientGetErrorKeepsCollisionState(t *testing.T) {
	existing := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Namespace: "courier", Name: "local"},
		Spec: courierv1alpha1.LaneProfileSpec{
			Concurrency: 7,
			Roles:       map[string]string{"coder": "gpt-5"},
		},
	}
	// Only the pass-2 Get is intercepted; it fails transiently (neither
	// NotFound nor a collision), then flows through to the fake client.
	getFailing := false
	kubeClient := fake.NewClientBuilder().
		WithScheme(bootstrapScheme()).
		WithObjects(existing).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if getFailing {
					return errors.New("transient get failure")
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).
		Build()
	provider := &staticProvider{profiles: []Profile{{
		Name: "local", Concurrency: 1, Roles: map[string]string{"coder": "claude-sonnet-4-5"},
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}

	// Pass 1: the unmanaged same-name profile collides.
	err := r.ReconcileAll(context.Background())
	if !errors.Is(err, ErrProfileUnmanaged) {
		t.Fatalf("pass 1: error = %v, want ErrProfileUnmanaged", err)
	}
	if !collidingName(r, "local") {
		t.Fatal("pass 1: name not marked colliding")
	}

	// Pass 2: a transient Get failure must not settle the collision.
	getFailing = true
	if err := r.ReconcileAll(context.Background()); err == nil {
		t.Fatal("pass 2: expected the transient get error")
	} else if errors.Is(err, ErrProfileUnmanaged) {
		t.Fatalf("pass 2: error = %v, want the transient get error", err)
	}
	if !collidingName(r, "local") {
		t.Fatal("pass 2: transient get failure settled the collision")
	}

	// Pass 3: the collision persists and the dedup state is intact.
	getFailing = false
	err = r.ReconcileAll(context.Background())
	if !errors.Is(err, ErrProfileUnmanaged) {
		t.Fatalf("pass 3: error = %v, want ErrProfileUnmanaged", err)
	}
	if !collidingName(r, "local") {
		t.Fatal("pass 3: collision state was lost")
	}
}

// TestReconcileAllCarriesResourcesOntoSpec pins the mirror direction: what a
// profile configures is what the managed LaneProfile carries, so the lane stays
// the single source of pod sizing.
func TestReconcileAllCarriesResourcesOntoSpec(t *testing.T) {
	kubeClient := newBootstrapClient(t)
	provider := &staticProvider{profiles: []Profile{{
		Name:  "local",
		Roles: map[string]string{"coordinator": "claude-sonnet-4-5"},
		Resources: courierv1alpha1.PodResources{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("750m"),
				corev1.ResourceMemory: resource.MustParse("2Gi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("4"),
				corev1.ResourceMemory: resource.MustParse("8Gi"),
			},
		}}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	var got courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "local"}, &got); err != nil {
		t.Fatal(err)
	}
	assertResources(t, got.Spec.Resources, "750m", "2Gi", "4", "8Gi")
}

// TestReconcileAllCarriesContextOntoSpec pins the mirror direction for the
// declared context budget (#295): what a profile configures is what the
// managed LaneProfile carries, with nothing resolved on the way through.
func TestReconcileAllCarriesContextOntoSpec(t *testing.T) {
	kubeClient := newBootstrapClient(t)
	provider := &staticProvider{profiles: []Profile{{
		Name:  "local",
		Roles: map[string]string{"coordinator": "claude-sonnet-4-5"},
		Context: &courierv1alpha1.ContextPolicy{
			CompactAtPercent:  60,
			OutputReservation: 8192,
			Roles: map[string]courierv1alpha1.ContextBudget{
				"coder": {MaxInputTokens: 200000, OutputReservation: 24576},
			},
		},
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	var got courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "local"}, &got); err != nil {
		t.Fatal(err)
	}
	ctx := got.Spec.Context
	if ctx == nil {
		t.Fatal("spec.context is nil, want the declared policy")
	}
	if ctx.CompactAtPercent != 60 || ctx.OutputReservation != 8192 {
		t.Fatalf("policy = %#v, want the declared fraction and reservation", ctx)
	}
	coder := ctx.Roles["coder"]
	if coder.MaxInputTokens != 200000 || coder.OutputReservation != 24576 || coder.CompactAtPercent != 0 {
		t.Fatalf("coder budget = %#v, want the declared ceiling and override with the fraction left inherited", coder)
	}
}

// TestReconcileAllCarriesReasoningOntoSpec pins the mirror direction for the
// declared reasoning-effort policy (#1213): what a profile configures is what
// the managed LaneProfile carries, with nothing resolved on the way through.
func TestReconcileAllCarriesReasoningOntoSpec(t *testing.T) {
	kubeClient := newBootstrapClient(t)
	provider := &staticProvider{profiles: []Profile{{
		Name:  "local",
		Roles: map[string]string{"coordinator": "claude-sonnet-4-5", "coder": "claude-sonnet-4-5"},
		Reasoning: &courierv1alpha1.ReasoningPolicy{
			Effort: courierv1alpha1.ReasoningEffortMedium,
			Roles: map[string]courierv1alpha1.ReasoningEffort{
				"coordinator": courierv1alpha1.ReasoningEffortHigh,
			},
		},
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	var got courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "local"}, &got); err != nil {
		t.Fatal(err)
	}
	reasoning := got.Spec.Reasoning
	if reasoning == nil {
		t.Fatal("spec.reasoning is nil, want the declared policy")
	}
	if reasoning.Effort != courierv1alpha1.ReasoningEffortMedium {
		t.Fatalf("policy effort = %q, want the declared default", reasoning.Effort)
	}
	if reasoning.Roles["coordinator"] != courierv1alpha1.ReasoningEffortHigh {
		t.Fatalf("coordinator override = %q, want the declared override", reasoning.Roles["coordinator"])
	}
}

// TestReconcileAllCarriesBudgetOntoSpec pins the mirror direction for the
// declared coordination budget (#901): what a profile configures is what the
// managed LaneProfile carries, with nothing enforced or resolved on the way
// through.
func TestReconcileAllCarriesBudgetOntoSpec(t *testing.T) {
	kubeClient := newBootstrapClient(t)
	provider := &staticProvider{profiles: []Profile{{
		Name:  "local",
		Roles: map[string]string{"coordinator": "claude-sonnet-4-5"},
		Budget: &courierv1alpha1.BudgetPolicy{
			MaxToolCalls:     200,
			WallClockSeconds: 3600,
		},
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	var got courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "local"}, &got); err != nil {
		t.Fatal(err)
	}
	budget := got.Spec.Budget
	if budget == nil {
		t.Fatal("spec.budget is nil, want the declared policy")
	}
	if budget.MaxToolCalls != 200 || budget.WallClockSeconds != 3600 {
		t.Fatalf("budget = %#v, want the declared bounds", budget)
	}
}

// TestReconcileAllDoesNotChurnDefaultedContext closes the meet between the
// parser's mirrored CRD default and the API server's default: a config that
// omits the policy-level compactAtPercent, evaluated against a managed
// LaneProfile already carrying the server-defaulted 75, must not update the
// object. Without the mirror, every 60s pass would rewrite an unchanged lane.
func TestReconcileAllDoesNotChurnDefaultedContext(t *testing.T) {
	profiles, err := Parse([]byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
    context:
      outputReservation: 8192
`))
	if err != nil {
		t.Fatal(err)
	}
	defaulted := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "courier",
			Name:      "local",
			Labels:    map[string]string{OwnerLabelKey: OwnerLabelValue},
		},
		Spec: courierv1alpha1.LaneProfileSpec{
			Concurrency: 1,
			Roles:       map[string]string{"coder": "gpt-5"},
			Context: &courierv1alpha1.ContextPolicy{
				CompactAtPercent:  75,
				OutputReservation: 8192,
			},
		},
	}
	updates := 0
	kubeClient := fake.NewClientBuilder().
		WithScheme(bootstrapScheme()).
		WithObjects(defaulted).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if _, ok := obj.(*courierv1alpha1.LaneProfile); ok {
					updates++
				}
				return c.Update(ctx, obj, opts...)
			},
		}).Build()
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: &staticProvider{profiles: profiles}}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if updates != 0 {
		t.Fatalf("updates = %d, want 0: the parser's mirrored default must equal the server-defaulted spec", updates)
	}
}

// TestReconcileAllCarriesSkillsOntoSpec pins the mirror direction for the
// skill selection (#658): what a profile configures is what the managed
// LaneProfile carries, and a profile with no skills produces a nil spec list
// so the reconciler never rewrites an unchanged lane over absence.
func TestReconcileAllCarriesSkillsOntoSpec(t *testing.T) {
	kubeClient := newBootstrapClient(t)
	provider := &staticProvider{profiles: []Profile{
		{
			Name:   "local",
			Roles:  map[string]string{"coordinator": "claude-sonnet-4-5"},
			Skills: []string{"simple-english", "repo-tour"},
		},
		{
			Name:  "bare",
			Roles: map[string]string{"coordinator": "claude-sonnet-4-5"},
		},
	}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	var got courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "local"}, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Spec.Skills) != 2 || got.Spec.Skills[0] != "simple-english" || got.Spec.Skills[1] != "repo-tour" {
		t.Fatalf("spec.skills = %#v, want the declared selection carried verbatim", got.Spec.Skills)
	}
	var bare courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "bare"}, &bare); err != nil {
		t.Fatal(err)
	}
	if bare.Spec.Skills != nil {
		t.Fatalf("bare spec.skills = %#v, want nil when the profile declares none", bare.Spec.Skills)
	}
	// Steady state must not rewrite the managed lane: nil skills on both
	// sides of the DeepEqual.
	var first, second courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "bare"}, &first); err != nil {
		t.Fatal(err)
	}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "bare"}, &second); err != nil {
		t.Fatal(err)
	}
	if second.ResourceVersion != first.ResourceVersion {
		t.Fatalf("resourceVersion changed %s -> %s, want no write on steady state", first.ResourceVersion, second.ResourceVersion)
	}
}

func TestReconcileAllCreatesProfileWithSuspendedTrue(t *testing.T) {
	kubeClient := newBootstrapClient(t)
	suspended := true
	provider := &staticProvider{profiles: []Profile{{
		Name:      "local",
		Roles:     map[string]string{"coordinator": "claude-sonnet-4-5"},
		Suspended: &suspended,
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	var got courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "local"}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[courierv1alpha1.SuspendAnnotation] != "true" {
		t.Fatalf("suspend annotation = %q, want %q", got.Annotations[courierv1alpha1.SuspendAnnotation], "true")
	}
	if !got.Suspended() {
		t.Fatal("Suspended() = false, want true")
	}
}

func TestReconcileAllCreatesProfileWithSuspendedFalse(t *testing.T) {
	kubeClient := newBootstrapClient(t)
	notSuspended := false
	provider := &staticProvider{profiles: []Profile{{
		Name:      "local",
		Roles:     map[string]string{"coordinator": "claude-sonnet-4-5"},
		Suspended: &notSuspended,
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	var got courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "local"}, &got); err != nil {
		t.Fatal(err)
	}
	if _, exists := got.Annotations[courierv1alpha1.SuspendAnnotation]; exists {
		t.Fatalf("suspend annotation should not exist when suspended=false, got %q", got.Annotations[courierv1alpha1.SuspendAnnotation])
	}
	if got.Suspended() {
		t.Fatal("Suspended() = true, want false")
	}
}

func TestReconcileAllCreatesProfileWithSuspendedOmitted(t *testing.T) {
	kubeClient := newBootstrapClient(t)
	provider := &staticProvider{profiles: []Profile{{
		Name:  "local",
		Roles: map[string]string{"coordinator": "claude-sonnet-4-5"},
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	var got courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "local"}, &got); err != nil {
		t.Fatal(err)
	}
	if _, exists := got.Annotations[courierv1alpha1.SuspendAnnotation]; exists {
		t.Fatalf("suspend annotation should not exist when suspended is omitted, got %q", got.Annotations[courierv1alpha1.SuspendAnnotation])
	}
}

func TestReconcileAllUpdatesSuspendedFromFalseToTrue(t *testing.T) {
	// The profile spec matches the existing lane exactly, so only the suspend
	// declaration can move the lane: dropping annotationsNeedUpdate from the
	// update condition would leave the annotation unset and fail here.
	existing := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "courier",
			Name:        "local",
			Labels:      map[string]string{OwnerLabelKey: OwnerLabelValue},
			Annotations: map[string]string{"example.com/note": "keep"},
		},
		Spec: courierv1alpha1.LaneProfileSpec{
			Concurrency: 1,
			Roles:       map[string]string{"coordinator": "claude-sonnet-4-5"},
		},
	}
	kubeClient := newBootstrapClient(t, existing)
	suspended := true
	provider := &staticProvider{profiles: []Profile{{
		Name:        "local",
		Concurrency: 1,
		Roles:       map[string]string{"coordinator": "claude-sonnet-4-5"},
		Suspended:   &suspended,
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	var got courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "local"}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[courierv1alpha1.SuspendAnnotation] != "true" {
		t.Fatalf("suspend annotation = %q, want %q after update", got.Annotations[courierv1alpha1.SuspendAnnotation], "true")
	}
	if got.Annotations["example.com/note"] != "keep" {
		t.Fatalf("unrelated annotation = %q, want it preserved through an annotation-only update", got.Annotations["example.com/note"])
	}
}

func TestReconcileAllUpdatesSuspendedFromTrueToFalse(t *testing.T) {
	// Same isolation as the false->true test: matching spec means only the
	// suspend declaration triggers the update, so the annotation-only removal
	// path is exercised rather than a coincidental spec change.
	existing := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "courier",
			Name:      "local",
			Labels:    map[string]string{OwnerLabelKey: OwnerLabelValue},
			Annotations: map[string]string{
				courierv1alpha1.SuspendAnnotation: "true",
				"example.com/note":                "keep",
			},
		},
		Spec: courierv1alpha1.LaneProfileSpec{
			Concurrency: 1,
			Roles:       map[string]string{"coordinator": "claude-sonnet-4-5"},
		},
	}
	kubeClient := newBootstrapClient(t, existing)
	notSuspended := false
	provider := &staticProvider{profiles: []Profile{{
		Name:        "local",
		Concurrency: 1,
		Roles:       map[string]string{"coordinator": "claude-sonnet-4-5"},
		Suspended:   &notSuspended,
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	var got courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "local"}, &got); err != nil {
		t.Fatal(err)
	}
	if _, exists := got.Annotations[courierv1alpha1.SuspendAnnotation]; exists {
		t.Fatalf("suspend annotation should be removed when suspended=false, got %q", got.Annotations[courierv1alpha1.SuspendAnnotation])
	}
	if got.Annotations["example.com/note"] != "keep" {
		t.Fatalf("unrelated annotation = %q, want it preserved through an annotation-only removal", got.Annotations["example.com/note"])
	}
}

// TestReconcileAllSuspendAuthoritativeOnManagedLane drives one managed lane
// through the ownership cases #987 calls out, keeping the profile spec
// identical to the lane on every pass so the suspend declaration — never a
// spec change — is what the reconciler acts on.
func TestReconcileAllSuspendAuthoritativeOnManagedLane(t *testing.T) {
	yes, no := true, false
	const unrelatedKey = "example.com/note"
	profileFor := func(suspended *bool) Profile {
		return Profile{
			Name:        "local",
			Concurrency: 1,
			Roles:       map[string]string{"coordinator": "claude-sonnet-4-5"},
			Suspended:   suspended,
		}
	}
	existing := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "courier",
			Name:        "local",
			Labels:      map[string]string{OwnerLabelKey: OwnerLabelValue},
			Annotations: map[string]string{unrelatedKey: "keep"},
		},
		Spec: courierv1alpha1.LaneProfileSpec{
			Concurrency: 1,
			Roles:       map[string]string{"coordinator": "claude-sonnet-4-5"},
		},
	}
	kubeClient := newBootstrapClient(t, existing)
	provider := &staticProvider{profiles: []Profile{profileFor(&no)}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	ctx := context.Background()
	get := func() courierv1alpha1.LaneProfile {
		var got courierv1alpha1.LaneProfile
		if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: "courier", Name: "local"}, &got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	// drift edits the live object the way an operator would, between passes.
	drift := func(value string, del bool) {
		obj := get()
		if obj.Annotations == nil {
			obj.Annotations = map[string]string{}
		}
		if del {
			delete(obj.Annotations, courierv1alpha1.SuspendAnnotation)
		} else {
			obj.Annotations[courierv1alpha1.SuspendAnnotation] = value
		}
		if err := kubeClient.Update(ctx, &obj); err != nil {
			t.Fatal(err)
		}
	}

	// Manual drift to "true" while declared false is reverted.
	drift("true", false)
	if err := r.ReconcileAll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := get(); got.Annotations[courierv1alpha1.SuspendAnnotation] != "" || got.Annotations[unrelatedKey] != "keep" {
		t.Fatalf("manual drift to true not reverted: annotations = %#v", got.Annotations)
	}

	// A manual present-but-empty annotation is deleted, not left in place.
	drift("", false)
	if err := r.ReconcileAll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := get(); got.Annotations[unrelatedKey] != "keep" {
		t.Fatalf("unrelated annotation lost: annotations = %#v", got.Annotations)
	}
	if _, present := get().Annotations[courierv1alpha1.SuspendAnnotation]; present {
		t.Fatalf("present-empty suspend annotation not deleted: %#v", get().Annotations)
	}

	// A manual removal while declared false is steady state: no re-add.
	drift("", true)
	if err := r.ReconcileAll(ctx); err != nil {
		t.Fatal(err)
	}
	if _, present := get().Annotations[courierv1alpha1.SuspendAnnotation]; present {
		t.Fatalf("reconciler re-added a suspend annotation it does not declare: %#v", get().Annotations)
	}

	// Declaration sets it; dropping the declaration afterward leaves it.
	provider.profiles = []Profile{profileFor(&yes)}
	if err := r.ReconcileAll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := get(); got.Annotations[courierv1alpha1.SuspendAnnotation] != "true" {
		t.Fatalf("declare true: suspend = %q, want %q", got.Annotations[courierv1alpha1.SuspendAnnotation], "true")
	}
	provider.profiles = []Profile{profileFor(nil)}
	if err := r.ReconcileAll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := get(); got.Annotations[courierv1alpha1.SuspendAnnotation] != "true" || got.Annotations[unrelatedKey] != "keep" {
		t.Fatalf("omission after declaration changed the annotation: %#v", got.Annotations)
	}
}

func TestReconcileAllPreservesOperatorAnnotationWhenSuspendedOmitted(t *testing.T) {
	existing := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "courier",
			Name:      "local",
			Labels:    map[string]string{OwnerLabelKey: OwnerLabelValue},
			Annotations: map[string]string{
				courierv1alpha1.SuspendAnnotation: "true",
			},
		},
		Spec: courierv1alpha1.LaneProfileSpec{
			Concurrency: 1,
			Roles:       map[string]string{"coordinator": "claude-sonnet-4-5"},
		},
	}
	kubeClient := newBootstrapClient(t, existing)
	provider := &staticProvider{profiles: []Profile{{
		Name:  "local",
		Roles: map[string]string{"coordinator": "claude-sonnet-4-5"},
	}}}
	r := &Reconciler{Client: kubeClient, Namespace: "courier", Provider: provider}
	if err := r.ReconcileAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	var got courierv1alpha1.LaneProfile
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "courier", Name: "local"}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations[courierv1alpha1.SuspendAnnotation] != "true" {
		t.Fatalf("suspend annotation = %q, want %q preserved from operator", got.Annotations[courierv1alpha1.SuspendAnnotation], "true")
	}
}

type staticProvider struct {
	profiles []Profile
	err      error
}

func (p *staticProvider) Profiles(context.Context) ([]Profile, error) {
	return p.profiles, p.err
}

// collidingName reports whether name is in the collision state, under the
// reconciler's mutex.
func collidingName(r *Reconciler, name string) bool {
	r.collisionMu.Lock()
	defer r.collisionMu.Unlock()
	return r.collidingNames[name]
}

func newBootstrapClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	return fake.NewClientBuilder().WithScheme(bootstrapScheme()).WithObjects(objs...).Build()
}

func bootstrapScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	_ = courierv1alpha1.AddToScheme(scheme)
	return scheme
}
