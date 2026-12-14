package extcap

import (
	"bytes"
	"context"
	"encoding/json"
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
// the transport framing, the initialize/initialized handshake and its result
// shape, the account/rateLimits/read method name, and the JSON-RPC error
// frame shape against the pinned upstream build, which the mock fake cannot
// establish. Point COURIER_CODEX_APP_SERVER_BIN at the binary from an
// openai/codex release (the codex-app-server artifact of a rust-v* tag, the
// version this adapter is qualified against).
func TestCodexAppServerCompatibility(t *testing.T) {
	bin := os.Getenv("COURIER_CODEX_APP_SERVER_BIN")
	if bin == "" {
		t.Skip("set COURIER_CODEX_APP_SERVER_BIN to a real codex app-server binary to exercise the pinned upstream protocol")
	}
	if _, err := os.Stat(bin); err != nil {
		// go test runs the test binary from the package directory, so a
		// repo-root-relative path does not resolve here.
		t.Fatalf("COURIER_CODEX_APP_SERVER_BIN: %v (give an absolute path)", err)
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
	// The replay asserts the refusal of an app-server with no ChatGPT
	// sign-in, so the runner's own auth environment must not reach it.
	cmd.Env = codexAppServerEnv(home)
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

	// The end-to-end read: an app-server with no ChatGPT sign-in answers the
	// handshake and then refuses the read, and the provider surfaces that
	// refusal as its own error rather than an invalid observation.
	_, err = p.Remaining(ctx)
	if err == nil {
		t.Fatal("Remaining = nil error against an unauthenticated app-server, want a rate-limits refusal")
	}
	if errors.Is(err, ErrInvalid) || errors.Is(err, ErrStaleObservation) {
		t.Fatalf("Remaining error = %v, want the app-server's rate-limits refusal\n%s", err, serverOut.String())
	}
	if !strings.Contains(err.Error(), "refused the rate-limits read") {
		t.Fatalf("Remaining error = %v, want a rate-limits refusal, not a transport failure\n%s", err, serverOut.String())
	}

	// The response shapes behind that read, through the same exchange the
	// provider runs: the handshake result must carry the user agent the
	// adapter requires, and the refusal must be a JSON-RPC error frame whose
	// message proves the method name dispatched to the account handler. An
	// unknown method fails request parsing with a different message instead.
	conn, err := p.dial(ctx)
	if err != nil {
		t.Fatalf("dial app-server: %v\n%s", err, serverOut.String())
	}
	defer conn.CloseNow()
	conn.SetReadLimit(maxCodexResponseBytes)
	initialize, limits, err := codexExchange(ctx, conn)
	if err != nil {
		t.Fatalf("protocol exchange: %v\n%s", err, serverOut.String())
	}
	if initialize.Error != nil {
		t.Fatalf("initialize refused: jsonrpc error code %d\n%s", initialize.Error.Code, serverOut.String())
	}
	var handshake codexInitializeResult
	if err := json.Unmarshal(initialize.Result, &handshake); err != nil {
		t.Fatalf("decode initialize result: %v\n%s", err, serverOut.String())
	}
	if strings.TrimSpace(handshake.UserAgent) == "" {
		t.Fatalf("initialize result carries no user agent\n%s", serverOut.String())
	}
	codexAssertPinnedVersion(t, handshake.UserAgent, serverOut.String())
	if limits.Error == nil {
		t.Fatalf("rate-limits read = result, want the app-server's refusal\n%s", serverOut.String())
	}
	if limits.Error.Code == 0 || strings.TrimSpace(limits.Error.Message) == "" {
		t.Fatalf("rate-limits refusal is not a shaped JSON-RPC error: code %d message %q\n%s", limits.Error.Code, limits.Error.Message, serverOut.String())
	}
	if !strings.Contains(limits.Error.Message, "authentication required") {
		t.Fatalf("rate-limits refusal message = %q, want the authentication refusal that proves the method dispatched\n%s", limits.Error.Message, serverOut.String())
	}
	t.Logf("pinned app-server qualified: user agent %q, rate-limits refusal code %d", handshake.UserAgent, limits.Error.Code)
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

// codexAssertPinnedVersion requires the handshake user agent to name the
// app-server version this adapter is qualified against, so a binary that
// drifts from the pinned release fails the compatibility test instead of
// passing it. The check runs only when the pinned version is given, so a
// local run against any build still exercises the protocol.
func codexAssertPinnedVersion(t *testing.T, userAgent, out string) {
	t.Helper()
	version := strings.TrimPrefix(strings.TrimSpace(os.Getenv("COURIER_CODEX_APP_SERVER_VERSION")), "rust-v")
	if version == "" {
		return
	}
	if !strings.Contains(userAgent, version) {
		t.Fatalf("app-server user agent %q does not name the pinned version %q\n%s", userAgent, version, out)
	}
}
