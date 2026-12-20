package topology

import (
	"strings"
	"testing"

	"github.com/misospace/courier/internal/executor"
)

// The advisory independent completion check (#935) is deployment
// configuration rendered into the control pod: the mode and the decision
// model reach courier-control as environment, and the disabled baseline
// renders neither. The render fails closed on a contradictory or unknown
// declaration rather than reaching a pod that would park the run.

func controlAdvisoryInputs(mode, model string) ControlInputs {
	return ControlInputs{
		Image:                   "harness:test",
		Run:                     executor.Invocation{Goal: "the goal", Model: "m", Roles: map[string]string{"coordinator": "m"}, Workspace: ControlWorkspacePath},
		GatewayURL:              "http://gateway:4000/v1",
		GatewayKeyMounted:       true,
		ControlSAUID:            "sa",
		WorkerPodUID:            "w",
		ControlIncarnationUID:   "c",
		WorkerURL:               "http://worker:8080",
		BrokerURL:               "https://broker:8443",
		BrokerStatusURL:         "https://broker:8444",
		CompletionAdvisoryMode:  mode,
		CompletionAdvisoryModel: model,
	}
}

func TestControlPodRendersTheCompletionAdvisoryBinding(t *testing.T) {
	for _, mode := range []string{"observe", "act"} {
		pod, err := ControlPod(controlPodTestRun(), controlAdvisoryInputs(mode, "judge-model"))
		if err != nil {
			t.Fatalf("mode %q: %v", mode, err)
		}
		env := controlEnv(pod)
		if env[EnvCompletionAdvisoryMode] != mode {
			t.Fatalf("mode %q: advisory mode env = %q", mode, env[EnvCompletionAdvisoryMode])
		}
		if env[EnvCompletionAdvisoryModel] != "judge-model" {
			t.Fatalf("mode %q: advisory model env = %q", mode, env[EnvCompletionAdvisoryModel])
		}
	}
}

func TestControlPodDisabledBaselineRendersNoAdvisoryEnvironment(t *testing.T) {
	for _, inputs := range []ControlInputs{
		controlAdvisoryInputs("", ""),
		controlAdvisoryInputs("off", ""),
	} {
		pod, err := ControlPod(controlPodTestRun(), inputs)
		if err != nil {
			t.Fatal(err)
		}
		env := controlEnv(pod)
		if _, ok := env[EnvCompletionAdvisoryMode]; ok {
			t.Fatal("the disabled baseline must render no advisory mode environment")
		}
		if _, ok := env[EnvCompletionAdvisoryModel]; ok {
			t.Fatal("the disabled baseline must render no advisory model environment")
		}
	}
}

func TestControlPodFailsClosedOnContradictoryAdvisoryDeclarations(t *testing.T) {
	cases := []struct{ mode, model, want string }{
		{"observe", "", "without a decision model"},
		{"act", "   ", "without a decision model"},
		{"off", "judge-model", "an off completion advisory with a decision model"},
		{"shadow", "judge-model", "unknown completion advisory mode"},
	}
	for _, tc := range cases {
		_, err := ControlPod(controlPodTestRun(), controlAdvisoryInputs(tc.mode, tc.model))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("mode %q model %q: error = %v, want it to contain %q", tc.mode, tc.model, err, tc.want)
		}
	}
}
