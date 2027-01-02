package topology

import (
	"testing"

	"github.com/misospace/courier/internal/executor"
)

// The library-documentation adapter (#1255) is deployment configuration
// rendered into the control pod: the fixed endpoint and source reach
// courier-control as environment, and the API key mounts as a file.
// An absent URL renders nothing and leaves the adapter disabled.

func controlLibDocsInputs() ControlInputs {
	return ControlInputs{
		Image:                 "harness:test",
		Run:                   executor.Invocation{Goal: "the goal", Model: "m", Roles: map[string]string{"coordinator": "m"}, Workspace: ControlWorkspacePath},
		GatewayURL:            "http://gateway:4000/v1",
		ControlSAUID:          "sa",
		WorkerPodUID:          "w",
		ControlIncarnationUID: "c",
		WorkerURL:             "http://worker:8080",
		BrokerURL:             "https://broker:8443",
		BrokerStatusURL:       "https://broker:8444",
		LibDocsURL:            "https://context7.com/api/v2",
		LibDocsSource:         "Context7",
		LibDocsKeySecret:      "run-1-libdocs",
		LibDocsKeyName:        "key",
	}
}

func TestControlPodRendersLibDocsBinding(t *testing.T) {
	pod, err := ControlPod(controlPodTestRun(), controlLibDocsInputs())
	if err != nil {
		t.Fatal(err)
	}
	env := controlEnv(pod)
	if env[EnvLibDocsURL] != "https://context7.com/api/v2" {
		t.Fatalf("libdocs URL env = %q", env[EnvLibDocsURL])
	}
	if env[EnvLibDocsSource] != "Context7" {
		t.Fatalf("libdocs source env = %q", env[EnvLibDocsSource])
	}
	if env[EnvLibDocsKeyFile] != controlLibDocsKeyPath {
		t.Fatalf("libdocs key file env = %q", env[EnvLibDocsKeyFile])
	}
}

func TestControlPodDisabledBaselineRendersNoLibDocsEnvironment(t *testing.T) {
	inputs := controlLibDocsInputs()
	inputs.LibDocsURL = ""
	inputs.LibDocsSource = ""
	inputs.LibDocsKeySecret = ""
	pod, err := ControlPod(controlPodTestRun(), inputs)
	if err != nil {
		t.Fatal(err)
	}
	env := controlEnv(pod)
	for _, name := range []string{EnvLibDocsURL, EnvLibDocsSource, EnvLibDocsKeyFile} {
		if _, ok := env[name]; ok {
			t.Fatalf("the disabled baseline must render no %s environment", name)
		}
	}
}
