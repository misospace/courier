package executor

import (
	"errors"
	"testing"
)

func TestInvocationRebaseAssistEnvRoundTrip(t *testing.T) {
	inv := Invocation{
		RunName:                  "run-1",
		Namespace:                "runs",
		Mode:                     "rebase",
		Repo:                     "acme/widgets",
		Ref:                      7,
		Goal:                     "rebase",
		Model:                    "test/model",
		Workspace:                "/workspace",
		RebaseModelAssist:        true,
		RebaseAssistMaxFileBytes: 4096,
		RebaseAssistMaxDiffBytes: 2048,
	}
	values := map[string]string{}
	for _, env := range RunContextEnvironment(inv) {
		values[env.Name] = env.Value
	}
	if values[EnvRebaseModelAssist] != "enabled" {
		t.Fatalf("%s = %q, want enabled", EnvRebaseModelAssist, values[EnvRebaseModelAssist])
	}
	if values[EnvRebaseAssistMaxFileBytes] != "4096" || values[EnvRebaseAssistMaxDiffBytes] != "2048" {
		t.Fatalf("bounds = %q/%q, want 4096/2048", values[EnvRebaseAssistMaxFileBytes], values[EnvRebaseAssistMaxDiffBytes])
	}
	got, err := InvocationFromEnv(func(name string) string { return values[name] })
	if err != nil {
		t.Fatalf("InvocationFromEnv: %v", err)
	}
	if !got.RebaseModelAssist || got.RebaseAssistMaxFileBytes != 4096 || got.RebaseAssistMaxDiffBytes != 2048 {
		t.Fatalf("reconstructed assist = %+v, want enabled with bounds 4096/2048", got)
	}
}

func TestInvocationRebaseAssistOmittedByDefault(t *testing.T) {
	inv := Invocation{RunName: "run-1", Namespace: "runs", Mode: "rebase", Repo: "acme/widgets", Ref: 7, Goal: "rebase", Model: "test/model", Workspace: "/workspace"}
	for _, env := range RunContextEnvironment(inv) {
		if env.Name == EnvRebaseModelAssist || env.Name == EnvRebaseAssistMaxFileBytes || env.Name == EnvRebaseAssistMaxDiffBytes {
			t.Fatalf("a deterministic invocation emitted %s=%q", env.Name, env.Value)
		}
	}
}

func TestInvocationFromEnvRejectsMalformedRebaseAssistBounds(t *testing.T) {
	base := map[string]string{
		"COURIER_RUN_NAME":          "run-1",
		"COURIER_RUN_NAMESPACE":     "runs",
		"COURIER_MODE":              "rebase",
		"COURIER_REPO":              "acme/widgets",
		"COURIER_REF":               "7",
		"COURIER_GOAL":              "rebase",
		"COURIER_MODEL":             "test/model",
		"COURIER_WORKSPACE":         "/workspace",
		"COURIER_ROLES_JSON":        `{"coordinator":"test/model"}`,
		EnvRebaseModelAssist:        "enabled",
		EnvRebaseAssistMaxFileBytes: "not-a-number",
	}
	if _, err := InvocationFromEnv(func(name string) string { return base[name] }); !errors.Is(err, ErrInvalidRebaseAssist) {
		t.Fatalf("err = %v, want ErrInvalidRebaseAssist", err)
	}
	base[EnvRebaseAssistMaxFileBytes] = "-1"
	if _, err := InvocationFromEnv(func(name string) string { return base[name] }); !errors.Is(err, ErrInvalidRebaseAssist) {
		t.Fatalf("negative bound err = %v, want ErrInvalidRebaseAssist", err)
	}
}
