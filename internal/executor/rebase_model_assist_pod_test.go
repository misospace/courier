package executor

import (
	"strings"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// The rebase model-assist configuration reaches generated coordinator pods
// as exactly the three environment variables the executor reads (#732),
// emitted only when the capability is enabled — absence is the meaningful
// fail-closed default — and the API key stays a SecretKeyRef registered in
// the shared credential enumeration the evidence intake re-scans.
func TestBuildCoordinatorPodCarriesRebaseModelAssistEnv(t *testing.T) {
	run := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-1", Namespace: "runs", UID: types.UID("uid-1")},
		Spec: courierv1alpha1.CoderRunSpec{
			Mode: courierv1alpha1.ModeRebase, Repo: "acme/widgets", Ref: 42, Lane: "local",
		},
	}
	lane := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "local", Namespace: "runs"},
		Spec:       courierv1alpha1.LaneProfileSpec{Roles: map[string]string{"coordinator": "test/model"}},
	}
	envByName := func(pod *corev1.Pod) map[string]corev1.EnvVar {
		values := map[string]corev1.EnvVar{}
		for _, env := range pod.Spec.Containers[0].Env {
			values[env.Name] = env
		}
		return values
	}
	const assistEnv = "COURIER_REBASE_MODEL_ASSIST"
	const gatewayURLEnv = "COURIER_MODEL_GATEWAY_URL"
	const gatewayKeyEnv = "COURIER_MODEL_GATEWAY_API_KEY"

	// Disabled: neither the assist flag nor any supporting variable is
	// emitted, because absence is the fail-closed default the executor
	// parses as off.
	disabled, err := BuildCoordinatorPod(run, lane, PodConfig{Image: "example/test"})
	if err != nil {
		t.Fatalf("BuildCoordinatorPod() disabled error = %v", err)
	}
	values := envByName(disabled)
	for _, name := range []string{assistEnv, gatewayURLEnv, gatewayKeyEnv} {
		if _, ok := values[name]; ok {
			t.Fatalf("a disabled configuration must not emit %s", name)
		}
	}

	// Enabled without a gateway URL is a configuration error, failed closed
	// in the builder exactly as at startup.
	if _, err := BuildCoordinatorPod(run, lane, PodConfig{Image: "example/test", RebaseModelAssist: true}); err == nil ||
		!strings.Contains(err.Error(), "COURIER_MODEL_GATEWAY_URL") {
		t.Fatalf("enabled without url err = %v, want the fail-closed configuration error", err)
	}
	if err := (PodConfig{Image: "example/test", WorkspacePath: "/workspace", RebaseModelAssist: true}).Validate(); err == nil ||
		!strings.Contains(err.Error(), "COURIER_MODEL_GATEWAY_URL") {
		t.Fatalf("Validate() enabled without url = %v, want the fail-closed configuration error", err)
	}

	// Enabled: the flag, the trimmed gateway URL, and the API key as a
	// SecretKeyRef under the configured key name.
	enabled, err := BuildCoordinatorPod(run, lane, PodConfig{
		Image:                 "example/test",
		RebaseModelAssist:     true,
		ModelGatewayURL:       "  http://gateway:4000/v1  ",
		ModelGatewayKeySecret: "gateway-key",
		ModelGatewayKeyName:   "api-key",
	})
	if err != nil {
		t.Fatalf("BuildCoordinatorPod() enabled error = %v", err)
	}
	values = envByName(enabled)
	if got := values[assistEnv]; got.Value != "enabled" || got.ValueFrom != nil {
		t.Fatalf("%s = %+v, want the literal enabled flag", assistEnv, got)
	}
	if got := values[gatewayURLEnv]; got.Value != "http://gateway:4000/v1" || got.ValueFrom != nil {
		t.Fatalf("%s = %+v, want the trimmed gateway URL", gatewayURLEnv, got)
	}
	key := values[gatewayKeyEnv]
	if key.Value != "" || key.ValueFrom == nil || key.ValueFrom.SecretKeyRef == nil ||
		key.ValueFrom.SecretKeyRef.Name != "gateway-key" || key.ValueFrom.SecretKeyRef.Key != "api-key" {
		t.Fatalf("%s = %+v, want the SecretKeyRef under the configured key name", gatewayKeyEnv, key)
	}

	// An enabled configuration never widens the credential to a pod of
	// another mode: a credential only the rebase path reads stays off
	// fix-pr, resolve-issue, and contribute pods.
	otherRun := run.DeepCopy()
	otherRun.Spec.Mode = courierv1alpha1.ModeFixPR
	other, err := BuildCoordinatorPod(otherRun, lane, PodConfig{
		Image:                 "example/test",
		RebaseModelAssist:     true,
		ModelGatewayURL:       "http://gateway:4000/v1",
		ModelGatewayKeySecret: "gateway-key",
	})
	if err != nil {
		t.Fatalf("BuildCoordinatorPod() non-rebase error = %v", err)
	}
	values = envByName(other)
	for _, name := range []string{assistEnv, gatewayURLEnv, gatewayKeyEnv} {
		if _, ok := values[name]; ok {
			t.Fatalf("a non-rebase run must not carry %s", name)
		}
	}
}

// The prompt bounds ride the pods that resolve conflicts: a rebase pod and
// the fix-pr pod whose pre-flight replays the branch. The rebase pod carries
// them only when the capability is enabled — absence means the built-in
// default — and the fix-pr pod carries them whenever a bound is configured,
// because its pre-flight classifies oversized conflicts with no model
// resolver. Neither rides a resolve-issue or contribute pod.
func TestBuildCoordinatorPodCarriesRebaseAssistBounds(t *testing.T) {
	lane := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "local", Namespace: "runs"},
		Spec:       courierv1alpha1.LaneProfileSpec{Roles: map[string]string{"coordinator": "test/model"}},
	}
	envByName := func(pod *corev1.Pod) map[string]corev1.EnvVar {
		values := map[string]corev1.EnvVar{}
		for _, env := range pod.Spec.Containers[0].Env {
			values[env.Name] = env
		}
		return values
	}
	runFor := func(mode courierv1alpha1.Mode) *courierv1alpha1.CoderRun {
		ref := 42
		if mode == courierv1alpha1.ModeContribute {
			ref = 0
		}
		return &courierv1alpha1.CoderRun{
			ObjectMeta: metav1.ObjectMeta{Name: "run-1", Namespace: "runs", UID: types.UID("uid-1")},
			Spec: courierv1alpha1.CoderRunSpec{
				Mode: mode, Repo: "acme/widgets", Ref: ref, Lane: "local",
			},
		}
	}
	const fileEnv = EnvRebaseAssistMaxFileBytes
	const diffEnv = EnvRebaseAssistMaxDiffBytes

	// Enabled with bounds: both the rebase pod and the fix-pr pod carry them.
	for _, mode := range []courierv1alpha1.Mode{courierv1alpha1.ModeRebase, courierv1alpha1.ModeFixPR} {
		pod, err := BuildCoordinatorPod(runFor(mode), lane, PodConfig{
			Image:                    "example/test",
			RebaseModelAssist:        true,
			ModelGatewayURL:          "http://gateway:4000/v1",
			RebaseAssistMaxFileBytes: 131072,
			RebaseAssistMaxDiffBytes: 65536,
		})
		if err != nil {
			t.Fatalf("BuildCoordinatorPod(%s) error = %v", mode, err)
		}
		values := envByName(pod)
		if got := values[fileEnv]; got.Value != "131072" {
			t.Fatalf("%s pod %s = %+v, want the configured file bound", mode, fileEnv, got)
		}
		if got := values[diffEnv]; got.Value != "65536" {
			t.Fatalf("%s pod %s = %+v, want the configured diff bound", mode, diffEnv, got)
		}
	}

	// A fix-pr pod carries the bounds with the capability disabled: its
	// pre-flight replays the branch with the closed mechanical rules and no
	// model resolver, and still classifies oversized conflicts against the
	// operator's configured bounds. It never carries the assist flag.
	disabledFixPR, err := BuildCoordinatorPod(runFor(courierv1alpha1.ModeFixPR), lane, PodConfig{
		Image:                    "example/test",
		RebaseAssistMaxFileBytes: 131072,
		RebaseAssistMaxDiffBytes: 65536,
	})
	if err != nil {
		t.Fatalf("BuildCoordinatorPod(fix-pr, disabled) error = %v", err)
	}
	values := envByName(disabledFixPR)
	if got := values[fileEnv]; got.Value != "131072" {
		t.Fatalf("disabled fix-pr pod %s = %+v, want the configured file bound", fileEnv, got)
	}
	if got := values[diffEnv]; got.Value != "65536" {
		t.Fatalf("disabled fix-pr pod %s = %+v, want the configured diff bound", diffEnv, got)
	}
	if _, ok := values["COURIER_REBASE_MODEL_ASSIST"]; ok {
		t.Fatal("a fix-pr pod must not carry the assist flag")
	}

	// A pod of another mode never carries the bounds: they configure the
	// rebase conflict path only.
	for _, mode := range []courierv1alpha1.Mode{courierv1alpha1.ModeResolveIssue, courierv1alpha1.ModeContribute} {
		pod, err := BuildCoordinatorPod(runFor(mode), lane, PodConfig{
			Image:                    "example/test",
			RebaseModelAssist:        true,
			ModelGatewayURL:          "http://gateway:4000/v1",
			RebaseAssistMaxFileBytes: 131072,
			RebaseAssistMaxDiffBytes: 65536,
			Contribution:             ContributionExecution{Goal: "contribute the change", BaseRef: "main"},
		})
		if err != nil {
			t.Fatalf("BuildCoordinatorPod(%s) error = %v", mode, err)
		}
		values := envByName(pod)
		for _, name := range []string{fileEnv, diffEnv} {
			if _, ok := values[name]; ok {
				t.Fatalf("a %s pod must not carry %s", mode, name)
			}
		}
	}

	// No bound configured and a disabled capability both render nothing:
	// the built-in default is the fail-closed absence.
	for name, cfg := range map[string]PodConfig{
		"no bound": {Image: "example/test", RebaseModelAssist: true, ModelGatewayURL: "http://gateway:4000/v1"},
		"disabled": {Image: "example/test", RebaseAssistMaxFileBytes: 131072, RebaseAssistMaxDiffBytes: 65536},
	} {
		pod, err := BuildCoordinatorPod(runFor(courierv1alpha1.ModeRebase), lane, cfg)
		if err != nil {
			t.Fatalf("BuildCoordinatorPod(%s) error = %v", name, err)
		}
		values := envByName(pod)
		for _, variable := range []string{fileEnv, diffEnv} {
			if _, ok := values[variable]; ok {
				t.Fatalf("%s configuration must not emit %s", name, variable)
			}
		}
	}
}

// The assist flag must reach the rendered goal, not just the environment:
// the goal the pod carries is what the coordinator model reads as its
// contract, so an assist-enabled rebase pod must carry the assist-authorized
// goal and a pod built without the flag the mechanical-only one (#732). The
// goal travels as COURIER_GOAL through RunContextEnvironment.
func TestBuildCoordinatorPodCarriesRebaseAssistGoal(t *testing.T) {
	run := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-1", Namespace: "runs", UID: types.UID("uid-1")},
		Spec: courierv1alpha1.CoderRunSpec{
			Mode: courierv1alpha1.ModeRebase, Repo: "acme/widgets", Ref: 42, Lane: "local",
		},
	}
	lane := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "local", Namespace: "runs"},
		Spec:       courierv1alpha1.LaneProfileSpec{Roles: map[string]string{"coordinator": "test/model"}},
	}
	goalOf := func(pod *corev1.Pod) string {
		for _, env := range pod.Spec.Containers[0].Env {
			if env.Name == "COURIER_GOAL" {
				return env.Value
			}
		}
		return ""
	}

	enabled, err := BuildCoordinatorPod(run, lane, PodConfig{
		Image:             "example/test",
		RebaseModelAssist: true,
		ModelGatewayURL:   "http://gateway:4000/v1",
	})
	if err != nil {
		t.Fatalf("BuildCoordinatorPod() enabled error = %v", err)
	}
	goal := goalOf(enabled)
	if !strings.Contains(goal, "model-assisted resolution attempt") {
		t.Fatalf("an assist-enabled rebase pod must carry the assist-authorized goal:\n%s", goal)
	}
	if strings.Contains(goal, "never resolves a two-sided code conflict") {
		t.Fatalf("an assist-enabled rebase pod must not forbid the authorized resolution:\n%s", goal)
	}

	disabled, err := BuildCoordinatorPod(run, lane, PodConfig{Image: "example/test"})
	if err != nil {
		t.Fatalf("BuildCoordinatorPod() disabled error = %v", err)
	}
	goal = goalOf(disabled)
	if !strings.Contains(goal, "never resolves a two-sided code conflict") {
		t.Fatalf("a rebase pod built without the flag must carry the mechanical-only goal:\n%s", goal)
	}
}
