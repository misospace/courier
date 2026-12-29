package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/devenv"
)

func TestCoordinatorDockerfileUsesNumericIdentity(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "Dockerfile"))
	if err != nil {
		t.Fatalf("read Dockerfile: %v", err)
	}
	dockerfile := string(data)
	if !strings.Contains(dockerfile, "groupadd --gid 65532 courier") ||
		!strings.Contains(dockerfile, "useradd --create-home --uid 65532 --gid 65532 courier") {
		t.Fatal("coordinator Dockerfile does not create the documented 65532 user/group")
	}
	if !strings.Contains(dockerfile, "USER 65532:65532") {
		t.Fatal("coordinator Dockerfile does not select the numeric 65532:65532 user")
	}
	if strings.Contains(dockerfile, "\nUSER courier\n") {
		t.Fatal("coordinator Dockerfile regressed to a named-only runtime user")
	}
}

func TestCoordinatorDockerfileShipsProcessTreeTools(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "Dockerfile"))
	if err != nil {
		t.Fatalf("read Dockerfile: %v", err)
	}
	dockerfile := string(data)

	// First "AS coordinator\n" is the bootstrap coordinator stage; the
	// coordinator-go FROM line comes later and only prefixes it.
	stageStart := strings.Index(dockerfile, "AS coordinator\n")
	if stageStart < 0 {
		t.Fatal("Dockerfile does not define coordinator stage")
	}
	stageEnd := strings.Index(dockerfile[stageStart:], "\nFROM ")
	if stageEnd < 0 {
		stageEnd = len(dockerfile) - stageStart
	}
	stage := dockerfile[stageStart : stageStart+stageEnd]

	if !strings.Contains(stage, "procps") {
		t.Fatal("coordinator Dockerfile does not install procps (ps, pgrep, pkill required by the runtime process-tree preflight)")
	}
}

// The ssh endpoint probe (internal/git) resolves an ssh remote's effective
// endpoint through the ssh binary git itself invokes, so the images that run
// the executor must ship an ssh client: without one, ssh-remote availability
// evidence is silently absent and every ssh remote fails closed to git's own
// verdict.
func TestCoordinatorDockerfileShipsSSH(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "Dockerfile"))
	if err != nil {
		t.Fatalf("read Dockerfile: %v", err)
	}
	stage := coordinatorStage(t, string(data))
	if !strings.Contains(stage, "openssh-client") {
		t.Fatal("coordinator Dockerfile does not install openssh-client (the ssh endpoint probe resolves ssh remotes through the ssh binary git invokes)")
	}
}

func TestCoordinatorImageProcessTreeTools(t *testing.T) {
	image := os.Getenv("COURIER_COORDINATOR_IMAGE")
	if image == "" {
		t.Skip("set COURIER_COORDINATOR_IMAGE to run the coordinator process-tree image test")
	}
	dockerPath, err := exec.LookPath("docker")
	if err != nil {
		t.Skip("docker CLI not found on PATH; install Docker to run the coordinator process-tree image test")
	}

	run := func(args ...string) (string, string, error) {
		cmd := exec.Command(dockerPath, args...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		runErr := cmd.Run()
		return stdout.String(), stderr.String(), runErr
	}

	// Smoke test runs inside the built runtime image, not against CI host
	// utilities: the shipped image must carry the process-tree tools the
	// OpenCode runtime preflight requires, and they must actually terminate
	// a two-level tree, and it must carry the ssh client the ssh endpoint
	// probe resolves ssh remotes through. Availability is a toolchain
	// contract; no extra runtime privileges are granted or implied.
	probe := `set -eu
for tool in ps pgrep pkill; do
	command -v "$tool" >/dev/null || { echo "missing required tool: $tool" >&2; exit 1; }
done
command -v ssh >/dev/null || { echo "missing required tool: ssh (the ssh endpoint probe resolves ssh remotes through it)" >&2; exit 1; }
sh -c 'sleep 30 & sleep 30; wait' &
child=$!
tries=0
until [ -n "$(pgrep -P "$child" 2>/dev/null)" ] || [ "$tries" -ge 50 ]; do
	sleep 0.1; tries=$((tries+1))
done
tree="$(pgrep -P "$child" 2>/dev/null || true)"
test -n "$tree"
ps -o pid= -p "$child" >/dev/null
pkill -TERM -P "$child"
tries=0
until [ -z "$(pgrep -P "$child" 2>/dev/null)" ] || [ "$tries" -ge 50 ]; do
	sleep 0.1; tries=$((tries+1))
done
left="$(pgrep -P "$child" 2>/dev/null || true)"
test -z "$left"
kill -TERM "$child" 2>/dev/null || true
echo PROCTREE_OK`
	stdout, stderr, err := run(
		"run", "--rm",
		"--user", "65532:65532",
		"--entrypoint", "sh",
		image,
		"-c", probe,
	)
	if err != nil {
		t.Fatalf("process-tree probe failed in image %s: %s", image, snippet(stderr))
	}
	if !strings.Contains(stdout, "PROCTREE_OK") {
		t.Fatalf("process-tree probe in image %s did not confirm termination: %s", image, snippet(stderr))
	}
}

func TestCoordinatorGoDockerfilePinsToolchainCachePath(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "Dockerfile"))
	if err != nil {
		t.Fatalf("read Dockerfile: %v", err)
	}
	dockerfile := string(data)

	stageStart := strings.Index(dockerfile, "FROM coordinator AS coordinator-go")
	if stageStart < 0 {
		t.Fatal("Dockerfile does not define the coordinator-go stage")
	}
	stage := dockerfile[stageStart:]
	stageEnd := strings.Index(stage, "\nFROM ")
	if stageEnd < 0 {
		stageEnd = len(stage)
	}
	stage = stage[:stageEnd]

	if !strings.Contains(stage, "GOMODCACHE=/courier-toolchain-cache/go-mod") {
		t.Fatal("coordinator-go stage does not pin GOMODCACHE to /courier-toolchain-cache/go-mod")
	}
	if !strings.Contains(stage, "GOCACHE=/courier-toolchain-cache/go-build") {
		t.Fatal("coordinator-go stage does not pin GOCACHE to /courier-toolchain-cache/go-build")
	}
	if !strings.Contains(stage, "mkdir -p /courier-toolchain-cache") ||
		!strings.Contains(stage, "chown 65532:65532 /courier-toolchain-cache") {
		t.Fatal("coordinator-go stage does not create /courier-toolchain-cache owned by 65532")
	}
}

// The approved bootstrap contract is not hermetic against the secure
// worker's network contract unless the tools the contract's own pins name
// are baked into the image (#797): the coordinator-go stage must install the
// repository's pinned toolchain into the data dir the devenv scripts pin
// mise to, and pre-materialize the envtest asset store beside it, both from
// the Makefile/.mise pins at build time — never fetched at runtime.
func TestCoordinatorGoDockerfileBakesHermeticToolchainContract(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "Dockerfile"))
	if err != nil {
		t.Fatalf("read Dockerfile: %v", err)
	}
	dockerfile := string(data)

	stageStart := strings.Index(dockerfile, "FROM coordinator AS coordinator-go")
	if stageStart < 0 {
		t.Fatal("Dockerfile does not define the coordinator-go stage")
	}
	stage := dockerfile[stageStart:]
	stageEnd := strings.Index(stage, "\nFROM ")
	if stageEnd < 0 {
		stageEnd = len(stage)
	}
	stage = stage[:stageEnd]

	if !strings.Contains(stage, "MISE_DATA_DIR="+devenv.DefaultToolchainDir) {
		t.Fatal("coordinator-go stage does not bake the mise data dir into the devenv default toolchain dir")
	}
	if !strings.Contains(stage, "mise install --locked") {
		t.Fatal("coordinator-go stage does not install the pinned toolchain from the committed lock")
	}
	if !strings.Contains(stage, "XDG_DATA_HOME="+EnvtestStorePath) {
		t.Fatal("coordinator-go stage does not bake the envtest asset store into the devenv envtest store path")
	}
	// The contract's tools step (hack/tools.sh) resolves repo-local tools
	// offline only when the bake preserves their executables beside the mise
	// data, with the pins file tools.sh compares against the Makefile (#797):
	// a bake that discards them leaves the runtime bootstrap a network-bound
	// go install.
	const toolsBin = "/usr/local/share/courier/tools/bin"
	if !strings.Contains(stage, "GOBIN="+toolsBin+" go install \"sigs.k8s.io/controller-tools/cmd/controller-gen@") ||
		!strings.Contains(stage, "GOBIN="+toolsBin+" go install \"sigs.k8s.io/controller-runtime/tools/setup-envtest@") {
		t.Fatal("coordinator-go stage does not bake the repo-local tools the contract's tools step resolves")
	}
	if !strings.Contains(stage, "/usr/local/share/courier/tools/.tool-pins") {
		t.Fatal("coordinator-go stage does not record the baked tools' pins for hack/tools.sh to verify")
	}
}

// coordinatorStage returns the Dockerfile text of the bootstrap coordinator
// stage: everything from its FROM line to the next FROM.
func coordinatorStage(t *testing.T, dockerfile string) string {
	t.Helper()
	stageStart := strings.Index(dockerfile, "AS coordinator\n")
	if stageStart < 0 {
		t.Fatal("Dockerfile does not define the coordinator stage")
	}
	stage := dockerfile[stageStart:]
	stageEnd := strings.Index(stage, "\nFROM ")
	if stageEnd < 0 {
		stageEnd = len(stage)
	}
	return stage[:stageEnd]
}

// The repository development bootstrap contract (#414) dispatches
// `mise run bootstrap`; the runtime images must ship a pinned mise binary
// downloaded at build time with checksum verification — never fetched at
// runtime.
func TestCoordinatorDockerfileShipsPinnedMise(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "Dockerfile"))
	if err != nil {
		t.Fatalf("read Dockerfile: %v", err)
	}
	stage := coordinatorStage(t, string(data))
	if !strings.Contains(stage, "ARG MISE_VERSION=") {
		t.Fatal("coordinator stage does not pin a MISE_VERSION")
	}
	if !strings.Contains(stage, "sha256sum -c -") ||
		!strings.Contains(stage, "mise-") {
		t.Fatal("coordinator stage does not verify a downloaded mise binary against a pinned checksum")
	}
	if !strings.Contains(stage, "install -m 0755 /tmp/mise /usr/local/bin/mise") {
		t.Fatal("coordinator stage does not install mise to /usr/local/bin/mise")
	}
}

// The harness-go stage is the secure path's Go toolchain contract: the
// harness binaries on the coordinator-go base, so a lane that selects a Go
// runtime provisions its secure workers with the same pinned toolchain as
// legacy lanes.
func TestHarnessGoDockerfileLayersBinariesOnToolchainBase(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "Dockerfile"))
	if err != nil {
		t.Fatalf("read Dockerfile: %v", err)
	}
	dockerfile := string(data)
	stageStart := strings.Index(dockerfile, "FROM coordinator-go AS harness-go")
	if stageStart < 0 {
		t.Fatal("Dockerfile does not define the harness-go stage on the coordinator-go base")
	}
	stage := dockerfile[stageStart:]
	stageEnd := strings.Index(stage, "\nFROM ")
	if stageEnd < 0 {
		stageEnd = len(stage)
	}
	stage = stage[:stageEnd]

	for _, binary := range []string{"courier-control", "courier-worker", "courier-broker"} {
		if !strings.Contains(stage, "/usr/local/bin/"+binary) {
			t.Fatalf("harness-go stage does not copy %s", binary)
		}
	}
	if !strings.Contains(stage, "USER 65532:65532") {
		t.Fatal("harness-go stage does not select the numeric 65532:65532 user")
	}
}

func TestCoordinatorImageScratchBoundary(t *testing.T) {
	image := os.Getenv("COURIER_COORDINATOR_IMAGE")
	if image == "" {
		t.Skip("set COURIER_COORDINATOR_IMAGE to run the pinned OpenCode scratch boundary image test")
	}
	dockerPath, err := exec.LookPath("docker")
	if err != nil {
		t.Skip("docker CLI not found on PATH; install Docker to run the scratch boundary image test")
	}
	// The model-driven delegated-agent denial check is intentionally omitted: the pinned OpenCode
	// permission boundary only triggers on a model-emitted tool call and CI has no deterministic
	// model path. This test covers the deterministic parts: 65532 can write the scratch mount
	// and the pinned binary accepts the emitted permission schema; `opencode mcp list` is the
	// first subcommand that loads and validates OPENCODE_CONFIG, while `--help` and `--version`
	// exit 0 even when the config is schema-invalid.

	run := func(args ...string) (string, string, error) {
		cmd := exec.Command(dockerPath, args...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		runErr := cmd.Run()
		return stdout.String(), stderr.String(), runErr
	}

	// The per-run scratch dir must be writable by the 65532 coordinator identity.
	scratchDir := t.TempDir()
	if err := os.Chmod(scratchDir, 0o777); err != nil {
		t.Fatalf("chmod scratch bind dir %s: %v", scratchDir, err)
	}
	stdout, stderr, err := run(
		"run", "--rm",
		"--user", "65532:65532",
		"--mount", "type=bind,src="+scratchDir+",dst=/var/tmp/courier-scratch",
		"--entrypoint", "sh",
		image,
		"-c", "mkdir -p /var/tmp/courier-scratch && touch /var/tmp/courier-scratch/probe && test -w /var/tmp/courier-scratch/probe && echo SCRATCH_OK",
	)
	if err != nil {
		t.Fatalf("scratch probe failed for image %s mounting %s at /var/tmp/courier-scratch: %s", image, scratchDir, snippet(stderr))
	}
	if !strings.Contains(stdout, "SCRATCH_OK") {
		t.Fatalf("scratch probe for image %s did not confirm a writable /var/tmp/courier-scratch: %s", image, snippet(stderr))
	}

	// The pinned opencode must accept the emitted config schema (the permission
	// object) for both effort surfaces (#1213): the OpenAI-compatible
	// reasoningEffort option and the Anthropic Messages effort option.
	roles := map[string]string{"coordinator": "litellm/qwen"}
	reasoning := &courierv1alpha1.ReasoningPolicy{Effort: courierv1alpha1.ReasoningEffortMedium}
	surfaces := map[string][]byte{}
	for _, transport := range []string{"", "anthropic"} {
		data, err := marshalOpenCodeConfig(roles, reasoning, transport, "coordinator", "", "", "")
		if err != nil {
			t.Fatalf("marshalOpenCodeConfig(transport=%q) error = %v", transport, err)
		}
		surfaces[transport] = data
	}
	configDir := t.TempDir()
	if err := os.Chmod(configDir, 0o777); err != nil {
		t.Fatalf("chmod config dir %s: %v", configDir, err)
	}

	const configMount = "/etc/courier/opencode"
	configEnv := "OPENCODE_CONFIG=" + configMount + "/opencode.json"
	for transport, configData := range surfaces {
		configPath := filepath.Join(configDir, "opencode.json")
		if err := os.WriteFile(configPath, configData, 0o644); err != nil {
			t.Fatalf("write opencode config %s: %v", configPath, err)
		}
		mcpOut, mcpErr, _ := run(
			"run", "--rm",
			"--user", "65532:65532",
			"-e", configEnv,
			"--mount", "type=bind,src="+configDir+",dst="+configMount+",readonly",
			"--entrypoint", "sh",
			image,
			"-c", "opencode mcp list",
		)
		if isConfigSchemaError(mcpOut + mcpErr) {
			t.Fatalf("opencode in image %s rejected the transport=%q config at %s with a permission/schema validation error; fix marshalOpenCodeConfig", image, transport, configPath)
		}
	}
}

func TestCoordinatorImageToolchainReferenceBoundary(t *testing.T) {
	image := os.Getenv("COURIER_COORDINATOR_IMAGE")
	if image == "" {
		t.Skip("set COURIER_COORDINATOR_IMAGE to run the pinned toolchain reference boundary image test")
	}
	dockerPath, err := exec.LookPath("docker")
	if err != nil {
		t.Skip("docker CLI not found on PATH; install Docker to run the toolchain reference boundary image test")
	}

	run := func(args ...string) (string, string, error) {
		cmd := exec.Command(dockerPath, args...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		runErr := cmd.Run()
		return stdout.String(), stderr.String(), runErr
	}

	// The same host dir is mounted read-write at the toolchain cache and
	// read-only at the reference: 65532 must write the cache, read the
	// reference back, and be denied a write to it at the filesystem level.
	cacheDir := t.TempDir()
	if err := os.Chmod(cacheDir, 0o777); err != nil {
		t.Fatalf("chmod toolchain cache bind dir %s: %v", cacheDir, err)
	}
	stdout, stderr, err := run(
		"run", "--rm",
		"--user", "65532:65532",
		"--mount", "type=bind,src="+cacheDir+",dst=/courier-toolchain-cache",
		"--mount", "type=bind,src="+cacheDir+",dst=/courier-toolchain,readonly",
		"--entrypoint", "sh",
		image,
		"-c", "touch /courier-toolchain-cache/probe && test -f /courier-toolchain/probe && ! touch /courier-toolchain/forbidden && echo TOOLCHAIN_RO_OK",
	)
	if err != nil {
		t.Fatalf("toolchain reference probe failed for image %s mounting %s: %s", image, cacheDir, snippet(stderr))
	}
	if !strings.Contains(stdout, "TOOLCHAIN_RO_OK") {
		t.Fatalf("toolchain reference probe for image %s did not confirm the read-only /courier-toolchain boundary: %s", image, snippet(stderr))
	}
}

func isConfigSchemaError(output string) bool {
	lower := strings.ToLower(output)
	hasSubject := strings.Contains(lower, "permission") || strings.Contains(lower, "config")
	hasErrorKind := strings.Contains(lower, "invalid") || strings.Contains(lower, "schema")
	return hasSubject && hasErrorKind
}

func snippet(output string) string {
	output = strings.TrimSpace(output)
	const max = 200
	if len(output) > max {
		return output[:max] + "..."
	}
	return output
}

// TestCoordinatorImageOpenCodeEffortWire pins #1219 on the provider wire: the
// pinned OpenCode runtime must render the lane's declared effort in the request
// key the selected surface's provider SDK reads — a wrong config key is
// silently ignored by that SDK and leaves the effort out of the request, so
// this test fails in CI. The test runs the image's opencode against a localhost
// capture server with a config emitted by marshalOpenCodeConfig for a declared
// effort, augmented only with a fake provider whose base URL is the capture
// server; external HTTP is pointed at a dead proxy.
//
// Anthropic surface: the captured /v1/messages request carries
// output_config.effort equal to the declared level and no
// reasoningEffort/reasoning_effort key anywhere in the body. OpenAI-compatible
// surface: the captured /v1/chat/completions request carries reasoning_effort
// equal to the declared level and no effort/output_config key anywhere.
func TestCoordinatorImageOpenCodeEffortWire(t *testing.T) {
	image := os.Getenv("COURIER_COORDINATOR_IMAGE")
	if image == "" {
		t.Skip("set COURIER_COORDINATOR_IMAGE to run the pinned OpenCode effort wire image test")
	}
	dockerPath, err := exec.LookPath("docker")
	if err != nil {
		t.Skip("docker CLI not found on PATH; install Docker to run the pinned OpenCode effort wire image test")
	}

	capture := newWireCaptureServer(t)
	defer capture.Close()

	for _, tc := range []struct {
		name        string
		transport   string
		providerID  string
		providerNpm string
		model       string
		pathSuffix  string
		wireKey     string
		forbidden   []string
	}{
		{
			name:        "anthropic",
			transport:   "anthropic",
			providerID:  "wire-anthropic",
			providerNpm: "@ai-sdk/anthropic",
			model:       "wire-anthropic/fake-model",
			pathSuffix:  "/v1/messages",
			wireKey:     "output_config.effort",
			forbidden:   []string{"reasoningEffort", "reasoning_effort"},
		},
		{
			name:        "openai-compatible",
			transport:   "",
			providerID:  "wire-openai",
			providerNpm: "@ai-sdk/openai-compatible",
			model:       "wire-openai/fake-model",
			pathSuffix:  "/v1/chat/completions",
			wireKey:     "reasoning_effort",
			forbidden:   []string{"effort", "output_config"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const declared = courierv1alpha1.ReasoningEffortMedium
			raw, err := marshalOpenCodeConfig(
				map[string]string{coordinatorRole: tc.model},
				&courierv1alpha1.ReasoningPolicy{Effort: declared},
				tc.transport, coordinatorRole, "", "", "",
			)
			if err != nil {
				t.Fatalf("marshalOpenCodeConfig(transport=%q) error = %v", tc.transport, err)
			}
			configDir := writeWireProbeConfig(t, raw, tc.providerID, tc.providerNpm, "http://"+capture.addr())
			canary := "COURIER-EFFORT-WIRE-CANARY-1219-" + tc.name
			output, runErr := capture.runOpenCode(t, dockerPath, image, configDir, tc.model, canary)
			request := capture.requestContaining(t, canary, output, runErr)
			if runErr != nil {
				t.Fatalf("opencode run failed after the provider request was captured: %v; output:\n%s", runErr, output)
			}
			if !strings.HasSuffix(request.path, tc.pathSuffix) {
				t.Fatalf("captured request path = %q, want it to end with %q; body: %s", request.path, tc.pathSuffix, snippet(string(request.body)))
			}
			var body map[string]any
			if err := json.Unmarshal(request.body, &body); err != nil {
				t.Fatalf("captured request body is not JSON: %v; body: %s", err, snippet(string(request.body)))
			}
			assertWireEffort(t, body, tc.wireKey, string(declared), request.body)
			if keys := findJSONKeys(body, tc.forbidden); len(keys) > 0 {
				t.Fatalf("captured request carries forbidden effort keys %v; body: %s", keys, snippet(string(request.body)))
			}
		})
	}
}

// wireCaptureServer is a localhost HTTP capture server standing in for the
// provider endpoint: it records every request body and answers with the SSE or
// JSON shape the request's API implies, so the pinned opencode completes its
// run against a fake provider. The container runs with --network host, so
// 127.0.0.1 names the test host's loopback.
type wireCaptureServer struct {
	listener net.Listener
	server   *http.Server

	mu       sync.Mutex
	requests []wireCapturedRequest
}

type wireCapturedRequest struct {
	path string
	body []byte
}

func newWireCaptureServer(t *testing.T) *wireCaptureServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen wire capture server: %v", err)
	}
	c := &wireCaptureServer{listener: listener}
	c.server = &http.Server{Handler: http.HandlerFunc(c.serveHTTP)}
	go func() { _ = c.server.Serve(listener) }()
	return c
}

func (c *wireCaptureServer) Close() { _ = c.server.Close() }

func (c *wireCaptureServer) addr() string { return c.listener.Addr().String() }

func (c *wireCaptureServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	c.mu.Lock()
	c.requests = append(c.requests, wireCapturedRequest{path: r.URL.Path, body: body})
	c.mu.Unlock()

	var payload map[string]any
	_ = json.Unmarshal(body, &payload)
	stream, _ := payload["stream"].(bool)
	switch {
	case strings.HasSuffix(r.URL.Path, "/messages"):
		if stream {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte(anthropicWireStreamResponse))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(anthropicWireJSONResponse))
	case strings.HasSuffix(r.URL.Path, "/chat/completions"):
		if stream {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte(chatWireStreamResponse))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(chatWireJSONResponse))
	default:
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}
}

// The fake provider answers a streaming request with a minimal valid event
// sequence so the pinned opencode finishes its run and exits; the assertions
// read the captured request, not the response.
const anthropicWireStreamResponse = `event: message_start
data: {"type":"message_start","message":{"id":"msg_wireprobe","type":"message","role":"assistant","model":"fake-model","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":1,"output_tokens":0}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":1}}

event: message_stop
data: {"type":"message_stop"}

`

const anthropicWireJSONResponse = `{"id":"msg_wireprobe","type":"message","role":"assistant","model":"fake-model","content":[{"type":"text","text":"hi"}],"stop_reason":"end_turn","stop_sequence":null,"usage":{"input_tokens":1,"output_tokens":1}}`

const chatWireStreamResponse = `data: {"id":"chatcmpl-wireprobe","object":"chat.completion.chunk","created":1700000000,"model":"fake-model","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}

data: {"id":"chatcmpl-wireprobe","object":"chat.completion.chunk","created":1700000000,"model":"fake-model","choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":null}]}

data: {"id":"chatcmpl-wireprobe","object":"chat.completion.chunk","created":1700000000,"model":"fake-model","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: [DONE]

`

const chatWireJSONResponse = `{"id":"chatcmpl-wireprobe","object":"chat.completion","created":1700000000,"model":"fake-model","choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`

// runOpenCode launches the image's pinned opencode against the capture server.
// --pure skips external plugins and --title a fixed title skips the separate
// title-generation request, so the agent-loop request is the one that carries
// the probe prompt. External HTTP is pointed at a dead proxy (localhost bypasses
// it), so the run needs no external network. The config dir is a fresh host dir
// mounted read-only. No home mount: the image's /home/courier is empty and
// owned by the runtime uid, so runtime state lands in the container layer and
// is discarded with --rm, as in the deployment pod. A host home mount would
// leave uid-65532-owned nested dirs the host test process cannot remove,
// failing the t.TempDir cleanup even when every assertion passes. The timeout
// is generous: a fresh container cold-starts a 185MB runtime binary and
// bootstraps an instance, which a loaded CI runner can take minutes to do; a
// timeout is an infrastructure failure, not a contract failure.
func (c *wireCaptureServer) runOpenCode(t *testing.T, dockerPath, image, configDir, model, prompt string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, dockerPath,
		"run", "--rm",
		"--network", "host",
		"--user", "65532:65532",
		"-e", "OPENCODE_CONFIG="+opencodeConfigMountPath+"/"+opencodeConfigFilename,
		"-e", "HTTP_PROXY=http://127.0.0.1:9",
		"-e", "HTTPS_PROXY=http://127.0.0.1:9",
		"-e", "NO_PROXY=127.0.0.1,localhost",
		"--mount", "type=bind,src="+configDir+",dst="+opencodeConfigMountPath+",readonly",
		"--entrypoint", "opencode",
		image,
		"run", "--pure", "--title", "wire-probe",
		"--model", model,
		"--format", "json",
		"--agent", coordinatorRole,
		"--dir", "/workspace",
		prompt,
	)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		return string(out), fmt.Errorf("opencode run timed out after 5 minutes: %w", ctx.Err())
	}
	return string(out), err
}

// requestContaining returns the captured provider request whose body carries
// the probe canary, preferring the agent-loop request (a body with tools) over
// any other canary-bearing request, and failing with the run output when none
// did.
func (c *wireCaptureServer) requestContaining(t *testing.T, canary, output string, runErr error) wireCapturedRequest {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	var first *wireCapturedRequest
	for i := range c.requests {
		req := &c.requests[i]
		if !bytes.Contains(req.body, []byte(canary)) {
			continue
		}
		if first == nil {
			first = req
		}
		var body map[string]any
		if err := json.Unmarshal(req.body, &body); err == nil {
			if tools, ok := body["tools"].([]any); ok && len(tools) > 0 {
				return *req
			}
		}
	}
	if first != nil {
		return *first
	}
	var paths []string
	for i := range c.requests {
		paths = append(paths, c.requests[i].path)
	}
	t.Fatalf("no captured provider request contains the canary %q (run error: %v; opencode output:\n%s); captured %d request(s): %s", canary, runErr, output, len(c.requests), strings.Join(paths, ", "))
	return wireCapturedRequest{}
}

// writeWireProbeConfig takes the config emitted by marshalOpenCodeConfig and
// adds only a fake provider whose base URL is the capture server, so the
// emitted agent effort option is the one under test on the wire.
func writeWireProbeConfig(t *testing.T, raw []byte, providerID, providerNpm, baseURL string) string {
	t.Helper()
	var config map[string]any
	if err := json.Unmarshal(raw, &config); err != nil {
		t.Fatalf("marshalOpenCodeConfig output is not JSON: %v", err)
	}
	config["provider"] = map[string]any{
		providerID: map[string]any{
			"npm":  providerNpm,
			"name": "Wire Probe",
			"options": map[string]any{
				"baseURL": baseURL + "/v1",
				"apiKey":  "wire-probe",
			},
			"models": map[string]any{
				"fake-model": map[string]any{
					"name":  "Fake Model",
					"limit": map[string]any{"context": 200000, "output": 16000},
				},
			},
		},
	}
	augmented, err := json.Marshal(config)
	if err != nil {
		t.Fatalf("marshal wire probe config: %v", err)
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o777); err != nil {
		t.Fatalf("chmod config dir %s: %v", dir, err)
	}
	path := filepath.Join(dir, opencodeConfigFilename)
	if err := os.WriteFile(path, augmented, 0o644); err != nil {
		t.Fatalf("write wire probe config %s: %v", path, err)
	}
	return dir
}

// assertWireEffort pins the declared level on the request key the selected
// surface's provider SDK renders.
func assertWireEffort(t *testing.T, body map[string]any, wireKey, want string, raw []byte) {
	t.Helper()
	switch wireKey {
	case "output_config.effort":
		outputConfig, ok := body["output_config"].(map[string]any)
		if !ok {
			t.Fatalf("captured request has no output_config object; body: %s", snippet(string(raw)))
		}
		if got, _ := outputConfig["effort"].(string); got != want {
			t.Fatalf("captured request output_config.effort = %q, want the declared level %q; body: %s", got, want, snippet(string(raw)))
		}
	case "reasoning_effort":
		if got, _ := body["reasoning_effort"].(string); got != want {
			t.Fatalf("captured request reasoning_effort = %q, want the declared level %q; body: %s", got, want, snippet(string(raw)))
		}
	default:
		t.Fatalf("unknown wire key %q", wireKey)
	}
}

// findJSONKeys returns the dotted paths of every key in value that equals one
// of names, so a test can pin the absence of a wrong-surface effort key anywhere
// in the captured request body.
func findJSONKeys(value any, names []string) []string {
	var hits []string
	var walk func(any, string)
	walk = func(v any, path string) {
		switch node := v.(type) {
		case map[string]any:
			for k, child := range node {
				for _, name := range names {
					if k == name {
						hits = append(hits, path+"."+k)
					}
				}
				walk(child, path+"."+k)
			}
		case []any:
			for i, child := range node {
				walk(child, fmt.Sprintf("%s[%d]", path, i))
			}
		}
	}
	walk(value, "$")
	return hits
}
