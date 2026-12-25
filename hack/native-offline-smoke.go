package main

import (
	"fmt"
	"os"
	"os/exec"
	"strings"

	"github.com/misospace/courier/internal/devenv"
)

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func shell(script string, env []string) *exec.Cmd {
	cmd := exec.Command("/bin/sh", "-c", script)
	cmd.Env = env
	cmd.Stderr = os.Stderr
	return cmd
}

func main() {
	if os.Getuid() != 65532 {
		must(fmt.Errorf("unexpected worker UID %d", os.Getuid()))
	}
	baseEnv := os.Environ()
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	oid := strings.TrimSpace(string(head))
	fmt.Printf("Bootstrap source: %s; worker UID: %d\n", oid, os.Getuid())
	bootstrap, err := devenv.BootstrapScript(oid)
	must(err)
	cmd := shell(bootstrap, baseEnv)
	cmd.Stdout = os.Stdout
	must(cmd.Run())

	capture, err := devenv.EnvCaptureScript(oid)
	must(err)
	raw, err := shell(capture, baseEnv).Output()
	must(err)
	delta, _, err := devenv.ParseEnvCapture(string(raw), baseEnv)
	must(err)
	fmt.Printf("Environment capture: %d bytes, %d changed keys\n", len(raw), len(delta))

	cmd = shell(`set -eu
test "$MISE_DATA_DIR" = /courier-toolchain-cache/mise-data
test "$MISE_OFFLINE" = true
test -d "$MISE_DATA_DIR/shims"
test ! -L "$MISE_DATA_DIR/shims"
test -w "$MISE_DATA_DIR/shims"
test -L "$MISE_DATA_DIR/installs"
test -x ./bin/controller-gen
test -x ./bin/setup-envtest
case "$(command -v go)" in "$MISE_DATA_DIR"/installs/*) ;; *) exit 1 ;; esac
case "$(command -v helm)" in "$MISE_DATA_DIR"/installs/*) ;; *) exit 1 ;; esac
go version
helm version --short`, devenv.MergeEnv(baseEnv, delta))
	cmd.Stdout = os.Stdout
	must(cmd.Run())
	fmt.Println("PASS: offline bootstrap, environment capture, and follow-up tool command")
}
