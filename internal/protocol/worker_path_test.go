package protocol

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeVerifier(t *testing.T, dir, output string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "verifier"), []byte("#!/bin/sh\nprintf '%s' '"+output+"'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
}

func TestWorkerResolvesBareCommandAgainstTaskEnvPath(t *testing.T) {
	taskBin := t.TempDir()
	processBin := t.TempDir()
	writeVerifier(t, taskBin, "task-path")
	writeVerifier(t, processBin, "process-path")
	t.Setenv("PATH", processBin+string(os.PathListSeparator)+os.Getenv("PATH"))

	result := dispatchTaskEnv(t, Task{
		Command: []string{"verifier"},
		Env:     []string{"PATH=" + taskBin},
	})
	if result.Status != ResultCompleted || result.ExitCode != 0 {
		t.Fatalf("result = %+v, want completed", result)
	}
	if result.StdoutTail != "task-path" {
		t.Fatalf("verifier output = %q, want the task PATH binary", result.StdoutTail)
	}
}

func TestWorkerResolvesRelativePathAgainstWorkspaceDir(t *testing.T) {
	worker, _, _ := newTestWorker(t)
	binDir := filepath.Join(worker.config.WorkspaceDir, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeVerifier(t, binDir, "workspace-bin")
	// A process-PATH verifier with the same name must not win: the relative
	// entry is resolved against the workspace, not the worker cwd.
	processBin := t.TempDir()
	writeVerifier(t, processBin, "process-path")
	t.Setenv("PATH", processBin)

	result := worker.runTask(context.Background(), Task{
		Command: []string{"verifier"},
		Env:     []string{"PATH=bin"},
	})
	if result.Status != ResultCompleted || result.StdoutTail != "workspace-bin" {
		t.Fatalf("result = %+v, want workspace-bin from relative PATH entry", result)
	}
}

func TestWorkerRunTaskEmptyCommand(t *testing.T) {
	worker, _, _ := newTestWorker(t)
	result := worker.runTask(context.Background(), Task{})
	if result.Status != ResultFailed || result.ExitCode != -1 {
		t.Fatalf("result = %+v, want Failed/-1", result)
	}
}

func TestWorkerNonExecutableBareCommandReports126(t *testing.T) {
	binDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(binDir, "verifier"), []byte("#!/bin/sh\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	result := dispatchTaskEnv(t, Task{
		Command: []string{"verifier"},
		Env:     []string{"PATH=" + binDir},
	})
	if result.Status != ResultFailed || result.ExitCode != 126 {
		t.Fatalf("result = %+v, want Failed/126", result)
	}
	if !strings.Contains(result.StderrTail, "permission denied") {
		t.Fatalf("stderr = %q, want permission-denied reason", result.StderrTail)
	}
}

func TestWorkerExecutableLaterInPATHWinsOverNonExecutable(t *testing.T) {
	nonExec := t.TempDir()
	if err := os.WriteFile(filepath.Join(nonExec, "verifier"), []byte("#!/bin/sh\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	execDir := t.TempDir()
	writeVerifier(t, execDir, "exec-path")

	result := dispatchTaskEnv(t, Task{
		Command: []string{"verifier"},
		Env:     []string{"PATH=" + nonExec + string(os.PathListSeparator) + execDir},
	})
	if result.Status != ResultCompleted || result.StdoutTail != "exec-path" {
		t.Fatalf("result = %+v, want completed exec-path", result)
	}
}

func TestWorkerResolveExecutableRejectsSlashContainingName(t *testing.T) {
	worker, _, _ := newTestWorker(t)
	for _, name := range []string{"sub/verifier", ".", ".."} {
		resolved, ok, _ := worker.resolveExecutable(name, os.Getenv("PATH"))
		if ok || resolved != "" {
			t.Fatalf("resolveExecutable(%q) = (%q, %v), want rejected", name, resolved, ok)
		}
	}
}

func TestWorkerMissingBareCommandFailsWithoutWorkerPathFallback(t *testing.T) {
	result := dispatchTaskEnv(t, Task{
		Command: []string{"definitely-missing-verifier-xyz"},
		Env:     []string{"PATH=/nonexistent-task-bin"},
	})
	if result.Status != ResultFailed || result.ExitCode != 127 {
		t.Fatalf("result = %+v, want Failed/127 (missing-tool, not the -1 no-exit-status sentinel)", result)
	}
	if !strings.Contains(result.StderrTail, `exec: "definitely-missing-verifier-xyz": executable file not found in $PATH`) {
		t.Fatalf("stderr = %q, want not-found reason", result.StderrTail)
	}
}
