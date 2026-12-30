package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/misospace/courier/internal/harness"
	"github.com/misospace/courier/internal/rebase"
)

// sseGateway is the OpenAI-compatible SSE test double, in the exact stream
// shape harness.Gateway's normalizer parses: data lines of JSON chunks, a
// trailing usage chunk, and a [DONE] sentinel. It records every request
// body so tests can assert the model and prompt the adapter actually sent.
type sseGateway struct {
	mu       sync.Mutex
	body     string
	last     string
	auth     string
	status   int
	statuses []int
	calls    int
}

func (g *sseGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls++
	g.auth = r.Header.Get("Authorization")
	g.last = readAll(r)
	status := g.status
	if len(g.statuses) > 0 {
		status = g.statuses[0]
		g.statuses = g.statuses[1:]
	}
	if status != 0 && status != http.StatusOK {
		w.WriteHeader(status)
		fmt.Fprint(w, `{"error":{"message":"rejected"}}`)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprint(w, g.body)
}

func readAll(r *http.Request) string {
	var sb strings.Builder
	// The request body is small in tests; one bounded read suffices.
	buf := make([]byte, 1<<20)
	n, _ := r.Body.Read(buf)
	sb.Write(buf[:n])
	return sb.String()
}

// stream builds the SSE body for a turn: content deltas, a stop finish, and
// the usage chunk the transport's include_usage request asks for.
func stream(usage string, deltas ...string) string {
	var sb strings.Builder
	for _, delta := range deltas {
		fmt.Fprintf(&sb, "data: %s\n\n", fmt.Sprintf(`{"choices":[{"index":0,"delta":{"content":%q},"finish_reason":null}]}`, delta))
	}
	sb.WriteString("data: " + `{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\n")
	if usage != "" {
		sb.WriteString("data: " + fmt.Sprintf(`{"choices":[],"usage":%s}`, usage) + "\n\n")
	}
	sb.WriteString("data: [DONE]\n\n")
	return sb.String()
}

func newAssistGateway(t *testing.T, sse *sseGateway) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(sse)
	t.Cleanup(server.Close)
	return server
}

func testConfig(url string) config {
	return config{
		RebaseAssist:       "true",
		ModelGatewayURL:    url,
		ModelGatewayAPIKey: "gateway-secret-key",
		Model:              "litellm/qwen3.8-27b",
	}
}

func fastRebaseAssistBackoff(t *testing.T) {
	t.Helper()
	orig := rebaseAssistBackoffBase
	rebaseAssistBackoffBase = time.Millisecond
	t.Cleanup(func() { rebaseAssistBackoffBase = orig })
}

func (g *sseGateway) callCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.calls
}

func assistRequest() rebase.AssistRequest {
	return rebase.AssistRequest{
		Goal:     "replay the pull request onto its live base",
		Base:     "main",
		Branch:   "pr-branch",
		PRDiff:   "diff --git a/code.go b/code.go",
		BaseDiff: "diff --git a/code.go b/code.go",
		Conflicts: []rebase.ConflictFile{
			{Path: "code.go", Content: "<<<<<<< HEAD\nx := 3\n=======\nx := 2\n>>>>>>> pr-branch\n"},
		},
	}
}

// A resolution answer parses into files, and the turn's request carries the
// configured model and the engine's prompt; the usage chunk's counts surface
// in the resolution.
func TestGatewayResolverResolvesFiles(t *testing.T) {
	answer := `Sure — here is the resolution.
{"files":[{"path":"code.go","content":"package main\n\nfunc main() {\n\tx := 5\n\t_ = x\n}\n"}]}`
	sse := &sseGateway{body: stream(`{"prompt_tokens":110,"completion_tokens":37}`, answer)}
	server := newAssistGateway(t, sse)
	resolver, err := newRebaseAssistResolver(testConfig(server.URL))
	if err != nil || resolver == nil {
		t.Fatalf("resolver = %#v (%v), want built", resolver, err)
	}
	resolution, err := resolver.Resolve(context.Background(), assistRequest())
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if got := resolution.Files["code.go"]; !strings.Contains(got, "x := 5") {
		t.Fatalf("resolved content = %q, want the model's file", got)
	}
	if resolution.InputTokens != 110 || resolution.OutputTokens != 37 {
		t.Fatalf("usage = %d/%d, want the provider's report", resolution.InputTokens, resolution.OutputTokens)
	}
	if resolution.Model != "litellm/qwen3.8-27b" {
		t.Fatalf("model = %q, want the configured coordinator model", resolution.Model)
	}
	// The request the adapter sent: the gateway half of the configured model
	// (the provider half is Courier-side routing and never reaches the
	// gateway, #812), one user message carrying the engine's prompt, and the
	// gateway key in the header alone.
	sse.mu.Lock()
	defer sse.mu.Unlock()
	if !strings.Contains(sse.last, `"model":"qwen3.8-27b"`) {
		t.Fatalf("request model = %s, want the gateway half of the configured model", sse.last)
	}
	if strings.Contains(sse.last, "litellm/") {
		t.Fatalf("request leaked the provider half of the binding: %s", sse.last)
	}
	if !strings.Contains(sse.last, "x := 3") || !strings.Contains(sse.last, "refusal") {
		t.Fatalf("request prompt missing the conflict evidence: %s", sse.last)
	}
	if sse.auth != "Bearer gateway-secret-key" {
		t.Fatalf("authorization = %q, want the configured gateway key", sse.auth)
	}
}

// A refusal answer maps to a resolution whose Refusal is set and whose file
// map is empty: the engine treats the decline as the whole answer.
func TestGatewayResolverRefusal(t *testing.T) {
	sse := &sseGateway{body: stream("", `{"refusal":"the conflict needs a product decision"}`)}
	server := newAssistGateway(t, sse)
	resolver, _ := newRebaseAssistResolver(testConfig(server.URL))
	resolution, err := resolver.Resolve(context.Background(), assistRequest())
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if resolution.Refusal == "" || len(resolution.Files) != 0 {
		t.Fatalf("resolution = %#v, want the refusal and no files", resolution)
	}
	if sse.callCount() != 1 {
		t.Fatalf("gateway calls = %d, want 1", sse.callCount())
	}
}

// A gateway stream error — a non-2xx response, here — surfaces as the
// resolver error the engine classifies as an unavailable resolver, never as
// a resolution.
func TestGatewayResolverStreamError(t *testing.T) {
	sse := &sseGateway{status: http.StatusServiceUnavailable}
	server := newAssistGateway(t, sse)
	resolver, _ := newRebaseAssistResolver(testConfig(server.URL))
	_, err := resolver.Resolve(context.Background(), assistRequest())
	if err == nil {
		t.Fatal("Resolve succeeded on an error stream")
	}
	var gatewayErr *harness.GatewayError
	if !errors.As(err, &gatewayErr) {
		t.Fatalf("err = %v, want a classified gateway error", err)
	}
}

func TestGatewayResolverRetriesTransient500BeforeDelta(t *testing.T) {
	fastRebaseAssistBackoff(t)
	answer := `{"files":[{"path":"code.go","content":"package main\n"}]}`
	sse := &sseGateway{body: stream("", answer), statuses: []int{http.StatusInternalServerError}}
	server := newAssistGateway(t, sse)
	resolver, _ := newRebaseAssistResolver(testConfig(server.URL))
	resolution, err := resolver.Resolve(context.Background(), assistRequest())
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if resolution.Files["code.go"] != "package main\n" {
		t.Fatalf("resolution = %#v, want the retried answer", resolution)
	}
	if sse.callCount() != 2 {
		t.Fatalf("gateway calls = %d, want 2", sse.callCount())
	}
}

// A stream error after a delta is a partial turn: retrying could duplicate
// model spend for an already-started turn, so it returns immediately and is
// marked Started so the engine does not treat it as a pre-turn failure.
func TestGatewayResolverNoRetryAfterDelta(t *testing.T) {
	fastRebaseAssistBackoff(t)
	body := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"},\"finish_reason\":null}]}\n\n" +
		"data: {\"error\":{\"type\":\"server_error\",\"message\":\"boom\"}}\n\n"
	sse := &sseGateway{body: body}
	server := newAssistGateway(t, sse)
	resolver, _ := newRebaseAssistResolver(testConfig(server.URL))
	_, err := resolver.Resolve(context.Background(), assistRequest())
	if err == nil {
		t.Fatal("Resolve succeeded on a mid-stream error")
	}
	var failure *rebase.ResolverFailure
	if !errors.As(err, &failure) || !failure.Started {
		t.Fatalf("err = %v, want a ResolverFailure marked Started", err)
	}
	if sse.callCount() != 1 {
		t.Fatalf("gateway calls = %d, want 1 after a delta", sse.callCount())
	}
}

// A retryable failure keeps its retryability after a delta; Started is what
// distinguishes it from a pre-turn availability failure.
func TestClassifyResolverErrorMarksStarted(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		started   bool
		retryable bool
	}{
		{name: "gateway after delta", err: &harness.GatewayError{Status: http.StatusInternalServerError, Availability: harness.ProviderUnavailable, Retryable: true}, started: true, retryable: true},
		{name: "gateway before delta", err: &harness.GatewayError{Status: http.StatusInternalServerError, Availability: harness.ProviderUnavailable, Retryable: true}, started: false, retryable: true},
		{name: "transport after delta", err: &harness.GatewayTransportError{Err: errors.New("reset")}, started: true, retryable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failure, ok := classifyResolverError(tc.err, tc.started).(*rebase.ResolverFailure)
			if !ok || failure.Started != tc.started || failure.Retryable != tc.retryable {
				t.Fatalf("classifyResolverError(%v, %v) = %#v, want Started=%v Retryable=%v", tc.err, tc.started, failure, tc.started, tc.retryable)
			}
		})
	}
}

func TestGatewayResolverRepeated500ExhaustsRetries(t *testing.T) {
	fastRebaseAssistBackoff(t)
	sse := &sseGateway{statuses: []int{http.StatusInternalServerError, http.StatusInternalServerError, http.StatusInternalServerError}}
	server := newAssistGateway(t, sse)
	resolver, _ := newRebaseAssistResolver(testConfig(server.URL))
	_, err := resolver.Resolve(context.Background(), assistRequest())
	if err == nil {
		t.Fatal("Resolve succeeded on repeated 500s")
	}
	var failure *rebase.ResolverFailure
	if !errors.As(err, &failure) {
		t.Fatalf("err = %v, want a ResolverFailure", err)
	}
	if !failure.Retryable || failure.Availability != string(harness.ProviderUnavailable) {
		t.Fatalf("failure = %+v, want retryable provider-unavailable", failure)
	}
	var gatewayErr *harness.GatewayError
	if !errors.As(err, &gatewayErr) || gatewayErr.Status != http.StatusInternalServerError ||
		!gatewayErr.Retryable || gatewayErr.Availability != harness.ProviderUnavailable {
		t.Fatalf("err = %v, want GatewayError 500 ProviderUnavailable retryable", err)
	}
	if sse.callCount() != 3 {
		t.Fatalf("gateway calls = %d, want 3", sse.callCount())
	}
}

// A response holding no JSON object at all is the model failing to answer
// in the agreed shape — a decision failure, not a down gateway: it maps to
// a refusal the engine classifies as the model declining, never an error.
func TestGatewayResolverNoJSONIsRefusal(t *testing.T) {
	sse := &sseGateway{body: stream("", "I cannot help with that request.")}
	server := newAssistGateway(t, sse)
	resolver, _ := newRebaseAssistResolver(testConfig(server.URL))
	resolution, err := resolver.Resolve(context.Background(), assistRequest())
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if !strings.Contains(resolution.Refusal, "no JSON object") || len(resolution.Files) != 0 {
		t.Fatalf("resolution = %#v, want the no-JSON refusal and no files", resolution)
	}
}

// A complete JSON object that will not decode is the same decision failure:
// the answer arrived but not in the agreed shape.
func TestGatewayResolverUndecodableJSONIsRefusal(t *testing.T) {
	sse := &sseGateway{body: stream("", `{"files":"not a list"}`)}
	server := newAssistGateway(t, sse)
	resolver, _ := newRebaseAssistResolver(testConfig(server.URL))
	resolution, err := resolver.Resolve(context.Background(), assistRequest())
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if !strings.Contains(resolution.Refusal, "undecodable") || len(resolution.Files) != 0 {
		t.Fatalf("resolution = %#v, want the undecodable refusal and no files", resolution)
	}
}

// A response that overruns the assembled-response bound mid-stream is the
// model failing to answer in the agreed shape too: it maps to the over-bound
// refusal the engine treats as a decline, never a transport error. The
// overrun arrives as several deltas, each under the gateway's own per-line
// bound, so this exercises the adapter's accumulation check.
func TestGatewayResolverOverCapIsRefusal(t *testing.T) {
	huge := strings.Repeat("x", 900_000)
	sse := &sseGateway{body: stream("", huge, huge, huge, huge, huge)}
	server := newAssistGateway(t, sse)
	resolver, _ := newRebaseAssistResolver(testConfig(server.URL))
	resolution, err := resolver.Resolve(context.Background(), assistRequest())
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if !strings.Contains(resolution.Refusal, "exceeded") || len(resolution.Files) != 0 {
		t.Fatalf("resolution = %#v, want the over-bound refusal and no files", resolution)
	}
}

// A gateway rejection on the assist turn names the exact gateway model id it
// was answered for — the resolution-unavailable reason a run ends with has to
// identify which id the gateway refused (#812) — while the provider's own body
// stays redacted.
func TestGatewayResolverRejectionNamesGatewayModel(t *testing.T) {
	sse := &sseGateway{status: http.StatusForbidden}
	server := newAssistGateway(t, sse)
	resolver, _ := newRebaseAssistResolver(testConfig(server.URL))
	_, err := resolver.Resolve(context.Background(), assistRequest())
	if err == nil {
		t.Fatal("Resolve succeeded on a 403")
	}
	var gatewayErr *harness.GatewayError
	if !errors.As(err, &gatewayErr) {
		t.Fatalf("err = %v, want a classified gateway error", err)
	}
	if gatewayErr.Model != "qwen3.8-27b" {
		t.Fatalf("error model = %q, want the gateway half of the binding", gatewayErr.Model)
	}
	if !strings.Contains(err.Error(), `for model "qwen3.8-27b"`) {
		t.Fatalf("err = %v, want the rejected gateway model named", err)
	}
	if sse.callCount() != 1 {
		t.Fatalf("gateway calls = %d, want 1 on a non-retryable 403", sse.callCount())
	}
}

// Env parsing: enabled with a URL builds; enabled without a URL is a
// configuration error; anything else is disabled and builds nil.
func TestNewRebaseAssistResolverEnv(t *testing.T) {
	cfg := testConfig("http://gateway:4000/v1")
	resolver, err := newRebaseAssistResolver(cfg)
	if err != nil || resolver == nil {
		t.Fatalf("enabled+url = (%#v, %v), want built", resolver, err)
	}
	for _, value := range []string{"1", "ENABLED", "True"} {
		cfg.RebaseAssist = value
		if resolver, err = newRebaseAssistResolver(cfg); err != nil || resolver == nil {
			t.Fatalf("enabled value %q = (%#v, %v), want built", value, resolver, err)
		}
	}
	cfg.ModelGatewayURL = ""
	if _, err := newRebaseAssistResolver(cfg); err == nil || !strings.Contains(err.Error(), "COURIER_MODEL_GATEWAY_URL") {
		t.Fatalf("enabled without url err = %v, want a configuration error", err)
	}
	for _, value := range []string{"", "0", "false", "off", "yes-but"} {
		cfg.RebaseAssist = value
		cfg.ModelGatewayURL = "http://gateway:4000/v1"
		if resolver, err = newRebaseAssistResolver(cfg); err != nil || resolver != nil {
			t.Fatalf("disabled value %q = (%#v, %v), want nil", value, resolver, err)
		}
	}
}

// The prompt bounds are operator configuration read from the run
// environment: an absent value keeps the built-in default, a positive one
// is carried through, and a malformed or non-positive one fails the run
// closed rather than resolving under a bound nobody chose.
func TestReadConfigRebaseAssistBounds(t *testing.T) {
	base := map[string]string{
		"COURIER_REPO_URL":  "https://git.example/acme/widgets.git",
		"COURIER_BRANCH":    "feature/7",
		"COURIER_GOAL":      "write to /var/tmp/courier-scratch/outcome.json",
		"COURIER_MODEL":     "model",
		"COURIER_WORKSPACE": "/workspace",
	}
	read := func(values map[string]string) (config, error) {
		return readConfig(func(name string) string { return values[name] })
	}
	cfg, err := read(base)
	if err != nil {
		t.Fatalf("readConfig() error = %v", err)
	}
	if cfg.RebaseAssistMaxFileBytes != 0 || cfg.RebaseAssistMaxDiffBytes != 0 {
		t.Fatalf("bounds = %d/%d, want the built-in defaults", cfg.RebaseAssistMaxFileBytes, cfg.RebaseAssistMaxDiffBytes)
	}

	configured := map[string]string{}
	for name, value := range base {
		configured[name] = value
	}
	configured["COURIER_REBASE_ASSIST_MAX_FILE_BYTES"] = " 131072 "
	configured["COURIER_REBASE_ASSIST_MAX_DIFF_BYTES"] = "65536"
	cfg, err = read(configured)
	if err != nil {
		t.Fatalf("readConfig() error = %v", err)
	}
	if cfg.RebaseAssistMaxFileBytes != 131072 || cfg.RebaseAssistMaxDiffBytes != 65536 {
		t.Fatalf("bounds = %d/%d, want the configured 131072/65536", cfg.RebaseAssistMaxFileBytes, cfg.RebaseAssistMaxDiffBytes)
	}

	for _, value := range []string{"0", "-1", "abc", "12.5"} {
		broken := map[string]string{}
		for name, existing := range base {
			broken[name] = existing
		}
		broken["COURIER_REBASE_ASSIST_MAX_FILE_BYTES"] = value
		if _, err := read(broken); err == nil || !strings.Contains(err.Error(), "COURIER_REBASE_ASSIST_MAX_FILE_BYTES") {
			t.Fatalf("file bound %q error = %v, want the fail-closed configuration error", value, err)
		}
		broken["COURIER_REBASE_ASSIST_MAX_FILE_BYTES"] = ""
		broken["COURIER_REBASE_ASSIST_MAX_DIFF_BYTES"] = value
		if _, err := read(broken); err == nil || !strings.Contains(err.Error(), "COURIER_REBASE_ASSIST_MAX_DIFF_BYTES") {
			t.Fatalf("diff bound %q error = %v, want the fail-closed configuration error", value, err)
		}
	}
}
