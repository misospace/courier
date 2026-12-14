package extcap

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestCodexAppServerCompatibility runs the adapter against a real Codex
// app-server binary over its documented Unix-socket transport, with no
// ChatGPT sign-in and therefore no live subscription credentials. It proves
// the transport framing, the initialize/initialized handshake, and the
// account/rateLimits/read method name against the pinned upstream build,
// which the mock fake cannot establish. Point COURIER_CODEX_APP_SERVER_BIN at
// the binary from an openai/codex release (the codex-app-server artifact of a
// rust-v* tag, the version this adapter is qualified against).
func TestCodexAppServerCompatibility(t *testing.T) {
	bin := os.Getenv("COURIER_CODEX_APP_SERVER_BIN")
	if bin == "" {
		t.Skip("set COURIER_CODEX_APP_SERVER_BIN to a real codex app-server binary to exercise the pinned upstream protocol")
	}
	if _, err := os.Stat(bin); err != nil {
		t.Fatalf("COURIER_CODEX_APP_SERVER_BIN: %v", err)
	}
	home := t.TempDir()
	dir := t.TempDir()
	socketPath := filepath.Join(dir, "as.sock")
	if len(socketPath) > maxUnixSocketPathLength {
		t.Skipf("socket path %q exceeds the %d-byte connect limit", socketPath, maxUnixSocketPathLength)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	var serverOut bytes.Buffer
	cmd := exec.CommandContext(ctx, bin, "--listen", "unix://"+socketPath)
	cmd.Env = append(os.Environ(), "CODEX_HOME="+home)
	cmd.Stdout = &serverOut
	cmd.Stderr = &serverOut
	if err := cmd.Start(); err != nil {
		t.Fatalf("start app-server: %v", err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	}()
	if err := waitForSocket(ctx, socketPath); err != nil {
		t.Fatalf("app-server never listened on its socket: %v\n%s", err, serverOut.String())
	}

	p, err := newCodexProvider(codexCheck("unix://"+socketPath), nil, nil)
	if err != nil {
		t.Fatalf("newCodexProvider: %v", err)
	}
	_, err = p.Remaining(ctx)
	// An app-server with no ChatGPT sign-in answers the handshake and then
	// refuses the read with a JSON-RPC error. A framing, handshake, or method
	// mismatch surfaces instead as a transport error or an invalid
	// observation, so the refusal is the compatibility verdict.
	if err == nil {
		t.Fatal("Remaining = nil error against an unauthenticated app-server, want a rate-limits refusal")
	}
	if errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Remaining error = %v, want the app-server's rate-limits refusal\n%s", err, serverOut.String())
	}
	if !strings.Contains(err.Error(), "refused the rate-limits read") {
		t.Fatalf("Remaining error = %v, want a rate-limits refusal, not a transport failure\n%s", err, serverOut.String())
	}
	t.Logf("pinned app-server completed the handshake and refused the unauthenticated read: %v", err)
}

func waitForSocket(ctx context.Context, path string) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := os.Stat(path); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
