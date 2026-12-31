package executor

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TestNewInvocationCarriesLaneReasoningPolicy pins the invocation contract
// for #1213: the lane's declared reasoning policy rides the invocation,
// deep-copied so a later mutation of the LaneProfile object cannot change
// what the run was admitted with, and stays nil when the lane declares none.
func TestNewInvocationCarriesLaneReasoningPolicy(t *testing.T) {
	run := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-rsn", Namespace: "courier-system"},
		Spec: courierv1alpha1.CoderRunSpec{
			Mode: courierv1alpha1.ModeResolveIssue,
			Repo: "acme/widgets",
			Ref:  7,
		},
	}
	policy := &courierv1alpha1.ReasoningPolicy{
		Effort: courierv1alpha1.ReasoningEffortMedium,
		Roles: map[string]courierv1alpha1.ReasoningEffort{
			"coordinator": courierv1alpha1.ReasoningEffortHigh,
			"coder":       courierv1alpha1.ReasoningEffortLow,
		},
	}
	lane := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "local", Namespace: "courier-system"},
		Spec: courierv1alpha1.LaneProfileSpec{
			Roles:     map[string]string{"coordinator": "m1", "coder": "m2"},
			Reasoning: policy,
		},
	}
	inv, err := NewInvocation(run, lane, "/workspace")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(inv.Reasoning, policy) {
		t.Fatalf("invocation reasoning = %+v, want %+v", inv.Reasoning, policy)
	}
	// Mutating the lane's policy after admission must not change the
	// invocation: the run carries its own pinned copy.
	policy.Roles["coordinator"] = courierv1alpha1.ReasoningEffortLow
	if inv.Reasoning.Roles["coordinator"] != courierv1alpha1.ReasoningEffortHigh {
		t.Fatalf("invocation reasoning aliases the lane's policy: %+v", inv.Reasoning)
	}

	bare, err := NewInvocation(run, &courierv1alpha1.LaneProfile{
		Spec: courierv1alpha1.LaneProfileSpec{Roles: map[string]string{"coordinator": "m1"}},
	}, "/workspace")
	if err != nil {
		t.Fatal(err)
	}
	if bare.Reasoning != nil {
		t.Fatalf("a lane with no reasoning policy gave the invocation %+v, want nil", bare.Reasoning)
	}
}

// TestRunContextEnvironmentCarriesReasoningPolicy pins that the declared
// policy travels as COURIER_REASONING_JSON and only when one is pinned: its
// absence is meaningful to the reconstruction boundary, never an empty
// stand-in.
func TestRunContextEnvironmentCarriesReasoningPolicy(t *testing.T) {
	inv := Invocation{
		RunName: "r", Namespace: "n", Ref: 1, Goal: "g", Model: "m", Workspace: "/w",
		Mode: courierv1alpha1.ModeResolveIssue,
		Reasoning: &courierv1alpha1.ReasoningPolicy{
			Effort: courierv1alpha1.ReasoningEffortMedium,
			Roles:  map[string]courierv1alpha1.ReasoningEffort{"coder": courierv1alpha1.ReasoningEffortLow},
		},
	}
	seen := map[string]string{}
	for _, env := range RunContextEnvironment(inv) {
		seen[env.Name] = env.Value
	}
	raw, ok := seen[EnvReasoningPolicy]
	if !ok {
		t.Fatalf("COURIER_REASONING_JSON missing from %v", seen)
	}
	var decoded courierv1alpha1.ReasoningPolicy
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		t.Fatalf("COURIER_REASONING_JSON is not a reasoning policy: %v", err)
	}
	if !reflect.DeepEqual(decoded, *inv.Reasoning) {
		t.Fatalf("COURIER_REASONING_JSON = %+v, want %+v", decoded, *inv.Reasoning)
	}

	delete(seen, EnvReasoningPolicy)
	inv.Reasoning = nil
	for _, env := range RunContextEnvironment(inv) {
		if env.Name == EnvReasoningPolicy {
			t.Fatal("a nil policy must not emit COURIER_REASONING_JSON")
		}
	}
}

// TestReasoningPolicyRoundTripsThroughEnv pins the restart contract (#1213):
// the operator pins the policy into the pod env at admission, and a
// restarted control pod reconstructs the identical policy from that pinned
// environment — never a re-read of the live LaneProfile.
func TestReasoningPolicyRoundTripsThroughEnv(t *testing.T) {
	inv := Invocation{
		RunName: "r", Namespace: "n", Ref: 1, Goal: "g", Model: "m", Workspace: "/w",
		Mode: courierv1alpha1.ModeResolveIssue,
		Reasoning: &courierv1alpha1.ReasoningPolicy{
			Effort: courierv1alpha1.ReasoningEffortMedium,
			Roles: map[string]courierv1alpha1.ReasoningEffort{
				"coordinator": courierv1alpha1.ReasoningEffortHigh,
				"coder":       courierv1alpha1.ReasoningEffortLow,
			},
		},
	}
	values := contextEnvValues(t, inv)
	first, err := InvocationFromEnv(func(name string) string { return values[name] })
	if err != nil {
		t.Fatal(err)
	}
	// A restart is a fresh reconstruction from the same pinned env.
	second, err := InvocationFromEnv(func(name string) string { return values[name] })
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("restart reconstruction diverged:\n got %+v\nwant %+v", second, first)
	}
	if !reflect.DeepEqual(first.Reasoning, inv.Reasoning) {
		t.Fatalf("reconstructed reasoning = %+v, want %+v", first.Reasoning, inv.Reasoning)
	}
}

// TestInvocationFromEnvRejectsMalformedReasoningPolicy pins the fail-closed
// reconstruction: a malformed policy is a configuration failure the control
// pod must surface, never a session that silently drops the declared effort.
func TestInvocationFromEnvRejectsMalformedReasoningPolicy(t *testing.T) {
	values := map[string]string{
		"COURIER_RUN_NAME": "r", "COURIER_RUN_NAMESPACE": "n", "COURIER_MODE": "resolve-issue",
		"COURIER_REF": "1", "COURIER_GOAL": "g", "COURIER_MODEL": "m", "COURIER_WORKSPACE": "/w",
		EnvReasoningPolicy: "{not a policy",
	}
	_, err := InvocationFromEnv(func(name string) string { return values[name] })
	if !errors.Is(err, ErrInvalidReasoningPolicy) {
		t.Fatalf("malformed policy error = %v, want ErrInvalidReasoningPolicy", err)
	}

	// The legacy environment keeps its shape: no policy, no error.
	delete(values, EnvReasoningPolicy)
	legacy, err := InvocationFromEnv(func(name string) string { return values[name] })
	if err != nil {
		t.Fatal(err)
	}
	if legacy.Reasoning != nil {
		t.Fatalf("legacy env reconstructed reasoning %+v, want nil", legacy.Reasoning)
	}
}
