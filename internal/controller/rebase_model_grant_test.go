package controller

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/source"
	"github.com/misospace/courier/internal/source/adhoc"
)

// rebaseGrantStub is a source adapter that exposes the optional
// RebaseModelGrantContext surface with a fixed answer; the embedded interface
// methods are never called on the rebase launch path.
type rebaseGrantStub struct {
	source.Adapter
	granted bool
}

func (s rebaseGrantStub) RebaseModelGranted(*courierv1alpha1.CoderRun) bool { return s.granted }

func rebaseGrantRun(sourceName string) *courierv1alpha1.CoderRun {
	return &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-1", Namespace: "default", UID: types.UID("run-1-uid")},
		Spec: courierv1alpha1.CoderRunSpec{
			Mode: courierv1alpha1.ModeRebase, Source: sourceName, WorkItemID: "item",
			Repo: "acme/widgets", Ref: 42, Lane: "rebase-lane",
		},
		Status: courierv1alpha1.CoderRunStatus{
			Phase:    courierv1alpha1.PhaseClaimed,
			Branch:   "courier/rebase/acme-widgets/42",
			HeadRepo: "acme/widgets",
			HeadSHA:  "headsha",
		},
	}
}

func TestRebaseModelGrantRegistryResolution(t *testing.T) {
	for _, tc := range []struct {
		name     string
		registry *SourceRegistry
		source   string
		want     bool
	}{
		{
			name:     "nil registry",
			registry: nil,
			source:   "dispatch",
			want:     false,
		},
		{
			name:     "unknown source",
			registry: NewSourceRegistry(map[string]source.Adapter{"cron": rebaseGrantStub{granted: true}}),
			source:   "dispatch",
			want:     false,
		},
		{
			name:     "adapter without the grant surface",
			registry: NewSourceRegistry(map[string]source.Adapter{"dispatch": adhoc.New(nil, nil)}),
			source:   "dispatch",
			want:     false,
		},
		{
			name:     "adapter grants",
			registry: NewSourceRegistry(map[string]source.Adapter{"dispatch": rebaseGrantStub{granted: true}}),
			source:   "dispatch",
			want:     true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := launchRebaseModelGrant(tc.registry, rebaseGrantRun(tc.source)); got != tc.want {
				t.Fatalf("launchRebaseModelGrant() = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestRebaseModelGrantLaunchPodEnvMatrix pins the launch-layer gate: a rebase
// pod carries the model-assist env only when the deployment arms the
// capability AND the owning source adapter affirms the per-hand-out grant;
// every other combination renders the mechanical-only pod.
func TestRebaseModelGrantLaunchPodEnvMatrix(t *testing.T) {
	const (
		assistEnv     = "COURIER_REBASE_MODEL_ASSIST"
		gatewayURLEnv = "COURIER_MODEL_GATEWAY_URL"
		gatewayKeyEnv = "COURIER_MODEL_GATEWAY_API_KEY"
	)
	for _, tc := range []struct {
		name       string
		sourceName string
		adapter    source.Adapter
		assist     bool
		wantAssist bool
	}{
		{
			name:       "armed deployment with source grant",
			sourceName: "dispatch",
			adapter:    rebaseGrantStub{granted: true},
			assist:     true,
			wantAssist: true,
		},
		{
			name:       "armed deployment without source grant",
			sourceName: "dispatch",
			adapter:    rebaseGrantStub{granted: false},
			assist:     true,
			wantAssist: false,
		},
		{
			name:       "grant without armed deployment",
			sourceName: "dispatch",
			adapter:    rebaseGrantStub{granted: true},
			assist:     false,
			wantAssist: false,
		},
		{
			name:       "adapter without the grant surface fails closed",
			sourceName: "adhoc",
			adapter:    adhoc.New(nil, nil),
			assist:     true,
			wantAssist: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := rebaseGrantRun(tc.sourceName)
			lane := &courierv1alpha1.LaneProfile{
				ObjectMeta: metav1.ObjectMeta{Name: "rebase-lane", Namespace: "default"},
				Spec:       courierv1alpha1.LaneProfileSpec{Roles: map[string]string{"coordinator": "test-model"}},
			}
			fakeClient := fake.NewClientBuilder().
				WithScheme(launcherScheme(t)).
				WithStatusSubresource(&courierv1alpha1.CoderRun{}).
				WithRuntimeObjects(run, lane).
				Build()
			launcher := &CoordinatorLauncher{
				Client: fakeClient,
				Pod: executor.PodConfig{
					Image:                 "example/opencode:test",
					BaseBranch:            "main",
					RebaseModelAssist:     tc.assist,
					ModelGatewayURL:       "https://gw.example",
					ModelGatewayKeySecret: "gw-key",
				},
				Sources: NewSourceRegistry(map[string]source.Adapter{tc.sourceName: tc.adapter}),
				PRHeadResolver: ExistingPRHeadResolverFunc(func(context.Context, *courierv1alpha1.CoderRun) (HeadRef, error) {
					return HeadRef{
						Repo:    "acme/widgets",
						Branch:  "courier/rebase/acme-widgets/42",
						SHA:     "headsha",
						BaseRef: "main",
					}, nil
				}),
			}

			if err := launcher.Launch(context.Background(), run); err != nil {
				t.Fatalf("Launch() error = %v", err)
			}
			var pod corev1.Pod
			if err := fakeClient.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "run-1-coordinator"}, &pod); err != nil {
				t.Fatalf("get coordinator pod: %v", err)
			}
			env := podEnvironmentByName(t, &pod)
			for _, name := range []string{assistEnv, gatewayURLEnv, gatewayKeyEnv} {
				_, present := env[name]
				if present != tc.wantAssist {
					t.Fatalf("%s present = %v, want %v", name, present, tc.wantAssist)
				}
			}
			if !tc.wantAssist {
				return
			}
			if got := env[assistEnv]; got.Value != "enabled" || got.ValueFrom != nil {
				t.Fatalf("%s = %+v, want the literal enabled flag", assistEnv, got)
			}
			if got := env[gatewayURLEnv]; got.Value != "https://gw.example" {
				t.Fatalf("%s = %+v, want the configured gateway URL", gatewayURLEnv, got)
			}
			key := env[gatewayKeyEnv]
			if key.Value != "" || key.ValueFrom == nil || key.ValueFrom.SecretKeyRef == nil ||
				key.ValueFrom.SecretKeyRef.Name != "gw-key" || key.ValueFrom.SecretKeyRef.Key != "key" {
				t.Fatalf("%s = %+v, want the gw-key SecretKeyRef under key \"key\"", gatewayKeyEnv, key)
			}
		})
	}
}
