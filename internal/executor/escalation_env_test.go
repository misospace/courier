package executor

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The lane's escalation target (#930) reaches a coordinator as operator
// configuration: it travels in the run-context environment beside the context
// and budget policies, and it reaches the goal only for a lane that names a
// target.

// TestEscalationGrantTargetReadsTheLaunchTimePodEnv pins the shared pod-grant
// lookup used by the controller and the broker (#930 review): the grant is
// the launch-time env value with the kubelet escaping inverted, and a pod
// with no value grants nothing.
func TestEscalationGrantTargetReadsTheLaunchTimePodEnv(t *testing.T) {
	pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{
		Name: "coordinator",
		Env:  []corev1.EnvVar{{Name: EnvEscalationPolicy, Value: `{"target":"lane-$$x"}`}},
	}}}}
	if got := EscalationGrantTarget(pod); got != "lane-$x" {
		t.Fatalf("EscalationGrantTarget = %q, want the unescaped launch-time grant lane-$x", got)
	}
	if got := EscalationGrantTarget(&corev1.Pod{}); got != "" {
		t.Fatalf("EscalationGrantTarget(no env) = %q, want no grant", got)
	}
	if got := EscalationGrantTarget(nil); got != "" {
		t.Fatalf("EscalationGrantTarget(nil) = %q, want no grant", got)
	}
}

// escalationTestRun is a resolve-issue run the escalation goal and env tests
// render.
func escalationTestRun() *courierv1alpha1.CoderRun {
	return &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-1", Namespace: "runs"},
		Spec: courierv1alpha1.CoderRunSpec{
			Mode: courierv1alpha1.ModeResolveIssue, Repo: "acme/widgets", Ref: 7, Lane: "local",
		},
	}
}

// escalationTestLane is a lane with a coordinator role and, when a target is
// wanted, a declared escalation policy.
func escalationTestLane(target string) *courierv1alpha1.LaneProfile {
	lane := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "local", Namespace: "runs"},
		Spec: courierv1alpha1.LaneProfileSpec{
			Roles: map[string]string{"coordinator": "test/coordinator"},
		},
	}
	if target != "" {
		lane.Spec.Escalation = &courierv1alpha1.EscalationPolicy{Target: target}
	}
	return lane
}

// TestNewInvocationCarriesLaneEscalation pins the invocation contract: the
// lane's declared escalation target rides the invocation, deep-copied so a
// later edit of the LaneProfile object cannot change what the run was
// admitted with, and stays nil when the lane declares none.
func TestNewInvocationCarriesLaneEscalation(t *testing.T) {
	inv, err := NewInvocation(escalationTestRun(), escalationTestLane("design-queue"), "/workspace")
	if err != nil {
		t.Fatal(err)
	}
	if inv.Escalation == nil || inv.Escalation.Target != "design-queue" {
		t.Fatalf("invocation escalation = %+v, want the lane's declared target", inv.Escalation)
	}
	lane := escalationTestLane("design-queue")
	inv, err = NewInvocation(escalationTestRun(), lane, "/workspace")
	if err != nil {
		t.Fatal(err)
	}
	lane.Spec.Escalation.Target = "other-queue"
	if inv.Escalation.Target != "design-queue" {
		t.Fatalf("invocation escalation aliases the lane's policy: %+v", inv.Escalation)
	}

	bare, err := NewInvocation(escalationTestRun(), escalationTestLane(""), "/workspace")
	if err != nil {
		t.Fatal(err)
	}
	if bare.Escalation != nil {
		t.Fatalf("a lane with no escalation gave the invocation %+v, want nil", bare.Escalation)
	}
}

// TestRunContextEnvironmentCarriesEscalationPolicy pins that the declared
// target travels as COURIER_ESCALATION_JSON and only when the lane names
// one: its absence is meaningful to the reconstruction boundary, never an
// empty stand-in.
func TestRunContextEnvironmentCarriesEscalationPolicy(t *testing.T) {
	inv := Invocation{
		RunName: "r", Namespace: "n", Ref: 1, Goal: "g", Model: "m", Workspace: "/w",
		Mode:       courierv1alpha1.ModeResolveIssue,
		Escalation: &courierv1alpha1.EscalationPolicy{Target: "design-queue"},
	}
	seen := map[string]string{}
	for _, env := range RunContextEnvironment(inv) {
		seen[env.Name] = env.Value
	}
	raw, ok := seen[EnvEscalationPolicy]
	if !ok {
		t.Fatalf("COURIER_ESCALATION_JSON missing from %v", seen)
	}
	var decoded courierv1alpha1.EscalationPolicy
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		t.Fatalf("COURIER_ESCALATION_JSON is not an escalation policy: %v", err)
	}
	if !reflect.DeepEqual(decoded, *inv.Escalation) {
		t.Fatalf("COURIER_ESCALATION_JSON = %+v, want %+v", decoded, *inv.Escalation)
	}

	inv.Escalation = nil
	for _, env := range RunContextEnvironment(inv) {
		if env.Name == EnvEscalationPolicy {
			t.Fatal("a lane with no escalation target must not emit COURIER_ESCALATION_JSON")
		}
	}
}

// TestRunContextEnvironmentEscapesDollarSignsForKubelet pins the transfer
// contract (#930): the kubelet reduces "$$" to "$" and expands "$(VAR)"
// references in container env values, so the rendered escalation value
// doubles every dollar sign — the kubelet's own escape, which the
// expansion reverses exactly. The delivered value is the declared
// target's bytes, and an opaque identity is never rewritten between
// admission and the coordinator.
func TestRunContextEnvironmentEscapesDollarSignsForKubelet(t *testing.T) {
	const target = `billing$$design/$(team)`
	inv := Invocation{
		RunName: "r", Namespace: "n", Ref: 1, Goal: "g", Model: "m", Workspace: "/w",
		Mode:       courierv1alpha1.ModeResolveIssue,
		Escalation: &courierv1alpha1.EscalationPolicy{Target: target},
	}
	var raw string
	for _, env := range RunContextEnvironment(inv) {
		if env.Name == EnvEscalationPolicy {
			raw = env.Value
		}
	}
	if raw == "" {
		t.Fatal("COURIER_ESCALATION_JSON missing from the rendered environment")
	}
	if !strings.Contains(raw, `$$$$`) || !strings.Contains(raw, `$$(team)`) {
		t.Fatalf("rendered value does not double every dollar sign: %s", raw)
	}
	// Undoing the kubelet's expansion — "$$" back to "$" — restores the
	// marshaled policy byte-for-byte, so the coordinator reads the
	// declared target verbatim.
	restored := strings.ReplaceAll(raw, "$$", "$")
	var decoded courierv1alpha1.EscalationPolicy
	if err := json.Unmarshal([]byte(restored), &decoded); err != nil {
		t.Fatalf("restored value is not an escalation policy: %v", err)
	}
	if decoded.Target != target {
		t.Fatalf("delivered target = %q, want the declared %q", decoded.Target, target)
	}
}

// TestEscalationPolicyRoundTripsThroughEnv pins the restart contract: the
// operator pins the lane's escalation target into the pod env at admission,
// and a restarted control pod reconstructs the identical target from that
// pinned environment — never a re-read of the live LaneProfile.
func TestEscalationPolicyRoundTripsThroughEnv(t *testing.T) {
	inv := Invocation{
		RunName: "r", Namespace: "n", Ref: 1, Goal: "g", Model: "m", Workspace: "/w",
		Mode:       courierv1alpha1.ModeResolveIssue,
		Escalation: &courierv1alpha1.EscalationPolicy{Target: "design-queue"},
	}
	values := contextEnvValues(t, inv)
	first, err := InvocationFromEnv(func(name string) string { return values[name] })
	if err != nil {
		t.Fatal(err)
	}
	second, err := InvocationFromEnv(func(name string) string { return values[name] })
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("restart reconstruction diverged:\n got %+v\nwant %+v", second, first)
	}
	if !reflect.DeepEqual(first.Escalation, inv.Escalation) {
		t.Fatalf("reconstructed escalation = %+v, want %+v", first.Escalation, inv.Escalation)
	}
}

// TestInvocationFromEnvRejectsMalformedEscalationPolicy pins the fail-closed
// reconstruction: a malformed policy is a configuration failure the control
// pod must surface, never a session that silently loses its escalation
// target.
func TestInvocationFromEnvRejectsMalformedEscalationPolicy(t *testing.T) {
	values := map[string]string{
		"COURIER_RUN_NAME": "r", "COURIER_RUN_NAMESPACE": "n", "COURIER_MODE": "resolve-issue",
		"COURIER_REF": "1", "COURIER_GOAL": "g", "COURIER_MODEL": "m", "COURIER_WORKSPACE": "/w",
		EnvEscalationPolicy: "{not a policy",
	}
	_, err := InvocationFromEnv(func(name string) string { return values[name] })
	if !errors.Is(err, ErrInvalidEscalationPolicy) {
		t.Fatalf("malformed escalation policy error = %v, want ErrInvalidEscalationPolicy", err)
	}

	// The legacy environment keeps its shape: no escalation, no error.
	delete(values, EnvEscalationPolicy)
	legacy, err := InvocationFromEnv(func(name string) string { return values[name] })
	if err != nil {
		t.Fatal(err)
	}
	if legacy.Escalation != nil {
		t.Fatalf("legacy env reconstructed escalation %+v, want nil", legacy.Escalation)
	}
}

// TestGoalWithoutEscalationTargetIsByteIdentical pins the goal contract: a
// lane that grants no escalation keeps today's goal bytes exactly — the
// coordinator is never told an outcome its lane could not use.
func TestGoalWithoutEscalationTargetIsByteIdentical(t *testing.T) {
	plain, err := NewInvocation(escalationTestRun(), escalationTestLane(""), "/workspace")
	if err != nil {
		t.Fatal(err)
	}
	today := "You own this run's completion end to end, and you exercise it by declaring an outcome: write JSON to /var/tmp/courier-scratch/outcome.json — {\"outcome\":\"changes\"} once your work is committed and pushed to the run branch; {\"outcome\":\"no_change_needed\",\"evidence\":\"...\"} when the work is already done, citing the evidence; {\"outcome\":\"needs_decision\",\"question\":\"...\"} only for a decision you cannot make yourself; {\"outcome\":\"blocked_external\",\"missing\":\"...\"} when something outside this run is missing. A run that ends without a valid declaration fails as incomplete."
	if !strings.Contains(plain.Goal, today) {
		t.Fatalf("goal lost today's outcome contract:\n%s", plain.Goal)
	}
	if strings.Contains(plain.Goal, "escalated") {
		t.Fatalf("a lane with no escalation target was told the escalated outcome:\n%s", plain.Goal)
	}
}

// TestGoalWithEscalationTargetTeachesTheEscalatedOutcome pins the goal
// contract for a lane that grants an escalation target: the coordinator is
// told the escalated declaration shape, and everything else about the goal
// stays the same.
func TestGoalWithEscalationTargetTeachesTheEscalatedOutcome(t *testing.T) {
	plain, err := NewInvocation(escalationTestRun(), escalationTestLane(""), "/workspace")
	if err != nil {
		t.Fatal(err)
	}
	escalating, err := NewInvocation(escalationTestRun(), escalationTestLane("design-queue"), "/workspace")
	if err != nil {
		t.Fatal(err)
	}
	if escalating.Goal == plain.Goal {
		t.Fatal("a lane with an escalation target rendered the ordinary goal")
	}
	for _, want := range []string{
		`{"outcome":"escalated"`,
		`"escalation":{"decisionNeeded":"..."`,
		`"alternativesConsidered":["..."]`,
		`"evidence":"..."`,
		`"workCompleted":"..."}`,
		"design decision this run cannot settle",
		"instead of needs_decision",
	} {
		if !strings.Contains(escalating.Goal, want) {
			t.Fatalf("goal omits %q:\n%s", want, escalating.Goal)
		}
	}
	// The clause is the only difference: the ordinary goal is a prefix of
	// the escalating one up to the contract, and both carry the same tail.
	if !strings.Contains(escalating.Goal, "A run that ends without a valid declaration fails as incomplete.") {
		t.Fatalf("escalating goal lost the contract tail:\n%s", escalating.Goal)
	}
}
