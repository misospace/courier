package executor

import (
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The lane name is run identity for telemetry correlation (#960): present
// exactly when recorded, reconstructed by InvocationFromEnv so the control
// pod sees the operator's value, and absent for a legacy invocation rather
// than an empty stand-in.
func TestLaneEnvContract(t *testing.T) {
	laned := Invocation{
		RunName: "run-1", Namespace: "runs", Lane: "gpu-lane",
		Mode: courierv1alpha1.ModeResolveIssue, Repo: "acme/widgets", Ref: 1,
		Goal: "g", Model: "m", Workspace: "/w",
	}
	values := map[string]string{}
	for _, env := range RunContextEnvironment(laned) {
		values[env.Name] = env.Value
	}
	if got := values["COURIER_LANE"]; got != "gpu-lane" {
		t.Fatalf("COURIER_LANE = %q, want the recorded lane name", got)
	}
	decoded, err := InvocationFromEnv(func(name string) string { return values[name] })
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Lane != "gpu-lane" {
		t.Fatalf("round trip Lane = %q, want %q", decoded.Lane, "gpu-lane")
	}

	// A laneless invocation emits nothing: absence is meaningful.
	unlaned := laned
	unlaned.Lane = ""
	values = map[string]string{}
	for _, env := range RunContextEnvironment(unlaned) {
		values[env.Name] = env.Value
	}
	if _, ok := values["COURIER_LANE"]; ok {
		t.Fatal("a laneless invocation must not emit COURIER_LANE")
	}
	decoded, err = InvocationFromEnv(func(name string) string { return values[name] })
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Lane != "" {
		t.Fatalf("round trip Lane = %q, want empty", decoded.Lane)
	}
}

// newInvocation carries the run's recorded spec lane into the invocation, so
// every pod rendering and every telemetry line can name the lane.
func TestNewInvocationCarriesRunLane(t *testing.T) {
	run := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-1", Namespace: "runs"},
		Spec: courierv1alpha1.CoderRunSpec{
			Mode: courierv1alpha1.ModeResolveIssue, Repo: "acme/widgets", Ref: 1, Lane: "local",
		},
	}
	lane := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "renamed-lane", Namespace: "runs"},
		Spec:       courierv1alpha1.LaneProfileSpec{Roles: map[string]string{"coordinator": "test/model"}},
	}
	inv, err := NewInvocation(run, lane, "/workspace")
	if err != nil {
		t.Fatal(err)
	}
	if inv.Lane != "local" {
		t.Fatalf("Lane = %q, want the recorded spec lane, not the lane object name", inv.Lane)
	}
}
