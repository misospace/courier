package courier

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	courier "github.com/misospace/courier/api/v1alpha1"
	bootstrap "github.com/misospace/courier/internal/bootstrap"
	"github.com/misospace/courier/internal/skills"
	"github.com/misospace/courier/internal/source/cron"
	"github.com/misospace/courier/internal/topology"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"
)

func TestChartRendersDispatchConfiguration(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	enabled := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test/custom-api",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.queueLane=queue-x",
		"--set", "dispatch.laneProfile=lane-y",
		"--set", "dispatch.pollInterval=47s",
		"--set", "dispatch.httpTimeout=19s",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.tokenSecret.key=agent-token",
	)
	for _, want := range []string{
		"--dispatch-enabled=true",
		"--dispatch-base-url=https://dispatch.example.test/custom-api",
		"--dispatch-agent-name=example-agent",
		"--dispatch-queue-lane=queue-x",
		"--dispatch-lane=lane-y",
		"--dispatch-poll-interval=47s",
		"--dispatch-http-timeout=19s",
		"name: DISPATCH_AGENT_TOKEN\n            valueFrom:\n              secretKeyRef:\n                key: agent-token\n                name: dispatch-token-secret",
	} {
		if !strings.Contains(enabled, want) {
			t.Fatalf("Dispatch-enabled chart output is missing %q", want)
		}
	}

	disabled := runHelm(t, chartDir, "template", "courier", ".", "--set", "dispatch.enabled=false")
	for _, unwanted := range []string{
		"--dispatch-enabled",
		"--dispatch-base-url",
		"--dispatch-agent-name",
		"--dispatch-queue-lane",
		"--dispatch-lane",
		"--dispatch-poll-interval",
		"--dispatch-http-timeout",
		"DISPATCH_AGENT_TOKEN",
	} {
		if strings.Contains(disabled, unwanted) {
			t.Fatalf("Dispatch-disabled chart output unexpectedly contains %q", unwanted)
		}
	}
}

// TestChartRendersDeprecatedPRFixExclusionsArg pins the compatibility
// surface of the retired PR-fix wire exclusions (#1169 review): a deployment
// that still passes --dispatch-pr-fix-exclusions through manager args must
// keep rendering, because cmd/main.go registers the flag as a deprecated
// no-op and the chart's flag registries pin it like every other registered
// flag. The chart never appends the flag itself.
func TestChartRendersDeprecatedPRFixExclusionsArg(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	rendered := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.queueLane=queue-x",
		"--set", "dispatch.laneProfile=lane-y",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.tokenSecret.key=agent-token",
		"--set-string", "controllers.main.containers.main.args={--dispatch-pr-fix-exclusions=true}",
	)
	args := managerContainerArgs(t, rendered)
	found := false
	for _, arg := range args {
		if arg == "--dispatch-pr-fix-exclusions=true" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("rendered manager args dropped the operator-supplied deprecated PR-fix exclusion flag:\n%v", args)
	}
}

func TestChartRendersLabelSourceConfiguration(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")
	enabled := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "labelSource.enabled=true",
		"--set", "labelSource.repos={owner/one,owner/two}",
		"--set", "labelSource.triggerLabel=forge-work",
		"--set", "labelSource.fixLabel=review-fix",
		"--set", "labelSource.lane=lane-y",
		"--set", "labelSource.pollInterval=47s",
	)
	for _, want := range []string{
		"--label-source-enabled=true",
		"--label-source-repos=owner/one,owner/two",
		"--label-source-trigger-label=forge-work",
		"--label-source-fix-label=review-fix",
		"--label-source-lane=lane-y",
		"--label-source-poll-interval=47s",
	} {
		if !strings.Contains(enabled, want) {
			t.Fatalf("Label-source-enabled chart output is missing %q", want)
		}
	}

	disabled := runHelm(t, chartDir, "template", "courier", ".", "--set", "dispatch.enabled=false")
	for _, unwanted := range []string{
		"--label-source-enabled",
		"--label-source-repos",
		"--label-source-trigger-label",
		"--label-source-fix-label",
		"--label-source-lane",
		"--label-source-poll-interval",
	} {
		if strings.Contains(disabled, unwanted) {
			t.Fatalf("Label-source-disabled chart output unexpectedly contains %q", unwanted)
		}
	}
}

// TestChartLabelSourceAcceptsOperatorCredentialSeam pins the chart's
// label-source guard against the operator's own forge credential: the
// observer-only seam is a credential argument on its own (#638), and a
// deployment that names no credential at all fails the render.
func TestChartLabelSourceAcceptsOperatorCredentialSeam(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	seamOnly := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "labelSource.enabled=true",
		"--set", "labelSource.repos={owner/one}",
		"--set", "labelSource.lane=lane-y",
		"--set-string", "controllers.main.containers.main.args[0]=--leader-elect",
		"--set-string", "controllers.main.containers.main.args[1]=--observer-credential-secret=forge-creds",
	)
	if !strings.Contains(seamOnly, "--observer-credential-secret=forge-creds") {
		t.Fatal("label-source chart output is missing the observer credential seam argument")
	}

	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "labelSource.enabled=true",
		"--set", "labelSource.repos={owner/one}",
		"--set", "labelSource.lane=lane-y",
		"--set-string", "controllers.main.containers.main.args[0]=--leader-elect",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail without an operator credential argument, but it succeeded:\n%s", out)
	}
	for _, want := range []string{"--observer-credential-secret", "--github-credential-secret", "--git-credential-secret"} {
		if !strings.Contains(out, want) {
			t.Fatalf("label-source credential guard message is missing %q:\n%s", want, out)
		}
	}
}

// TestChartLabelSourceCredentialGuardFollowsManagerParsing pins the
// credential guard's scan semantics against the manager's flag parser: a
// later empty occurrence wins over an earlier non-empty one, and a
// credential behind a positional argument stays invisible to the scan.
// Both renders fail like the startup exit the manager's parser would cause
// instead of shipping a manifest the manager would exit on.
func TestChartLabelSourceCredentialGuardFollowsManagerParsing(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	emptyLast, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "labelSource.enabled=true",
		"--set", "labelSource.repos={owner/one}",
		"--set", "labelSource.lane=lane-y",
		"--set-string", "controllers.main.containers.main.args={--leader-elect,--observer-credential-secret,forge-creds,--observer-credential-secret=}",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail when a trailing empty --observer-credential-secret= resolves last, but it succeeded:\n%s", emptyLast)
	}
	if !strings.Contains(emptyLast, "labelSource.enabled requires a non-empty") {
		t.Fatalf("trailing empty credential did not reach the credential guard:\n%s", emptyLast)
	}

	behindPositional, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "labelSource.enabled=true",
		"--set", "labelSource.repos={owner/one}",
		"--set", "labelSource.lane=lane-y",
		"--set-string", "controllers.main.containers.main.args={run-positional,--observer-credential-secret=forge-creds}",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail when the credential sits behind a positional argument, but it succeeded:\n%s", behindPositional)
	}
	if !strings.Contains(behindPositional, "labelSource.enabled requires a non-empty") {
		t.Fatalf("credential behind a positional argument did not reach the credential guard:\n%s", behindPositional)
	}
}

func TestRBACResourceNamesMatchCoderunCRD(t *testing.T) {
	crd := mustReadChartFile(t, "crd-manifests/courier.misospace.dev_coderruns.yaml")
	generated := mustReadRepositoryFile(t, "config/rbac/role.yaml")
	values := mustReadRepositoryFile(t, "charts/courier/values.yaml")

	if !strings.Contains(crd, "plural: coderruns") {
		t.Fatal("CoderRun CRD does not declare the coderruns plural")
	}
	for _, resource := range []string{"coderruns", "coderruns/status", "coderruns/finalizers"} {
		if !strings.Contains(generated, "- "+resource) {
			t.Fatalf("generated RBAC is missing resource %q", resource)
		}
		if !strings.Contains(values, "resources: ["+resource+"]") {
			t.Fatalf("chart RBAC is missing resource %q", resource)
		}
	}
	for _, content := range []struct {
		name string
		data string
	}{
		{name: "generated RBAC", data: generated},
		{name: "chart values", data: values},
	} {
		if strings.Contains(content.data, "coderuns") {
			t.Fatalf("%s still contains the stale coderuns resource name", content.name)
		}
	}

	// The failure-evidence intake (#115) grants the operator
	// create/get/list/patch/delete on secrets through a namespaced Role in the
	// chart, deliberately not through the generated operator ClusterRole.
	const evidenceRole = `    evidence:
      type: Role
      rules:
        - apiGroups: [""]
          resources: [secrets]
          verbs: [create, get, list, patch, delete]`
	if !strings.Contains(values, evidenceRole) {
		t.Fatal("chart values is missing the namespaced evidence Role with verbs [create, get, list, patch, delete] on secrets")
	}
	const evidenceBinding = `    evidence:
      type: RoleBinding
      roleRef:
        identifier: evidence
      subjects:
        - identifier: main`
	if !strings.Contains(values, evidenceBinding) {
		t.Fatal("chart values is missing the evidence RoleBinding to the main service account")
	}

	// The generated operator ClusterRole's secrets grant must stay
	// create/delete/get/list — no patch — so the namespaced grant never
	// widens the cluster-wide operator ClusterRole.
	secretsIdx := strings.Index(generated, "- secrets")
	if secretsIdx < 0 {
		t.Fatal("generated RBAC has no secrets resource")
	}
	secretsBlock := generated[secretsIdx:]
	if next := strings.Index(secretsBlock, "\n- apiGroups:"); next >= 0 {
		secretsBlock = secretsBlock[:next]
	}
	for _, want := range []string{"- create", "- delete", "- get", "- list"} {
		if !strings.Contains(secretsBlock, want) {
			t.Fatalf("generated RBAC secrets block is missing verb %q", want)
		}
	}
	if strings.Contains(secretsBlock, "- patch") {
		t.Fatal("generated RBAC secrets block must not carry the patch verb")
	}
}

func copyChart(t *testing.T) string {
	t.Helper()
	temporary := t.TempDir()
	chartDir := filepath.Join(temporary, "courier")
	if err := os.CopyFS(chartDir, os.DirFS(".")); err != nil {
		t.Fatalf("copy chart: %v", err)
	}
	return chartDir
}

func mustReadChartFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(".", path))
	if err != nil {
		t.Fatalf("read chart file %s: %v", path, err)
	}
	return string(data)
}

func mustReadRepositoryFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", path))
	if err != nil {
		t.Fatalf("read repository file %s: %v", path, err)
	}
	return string(data)
}

// chartProbeImage returns the chart's secure.probeImage value.
func chartProbeImage(t *testing.T) string {
	t.Helper()
	var values struct {
		Secure struct {
			ProbeImage string `json:"probeImage"`
		} `json:"secure"`
	}
	if err := yaml.Unmarshal([]byte(mustReadRepositoryFile(t, "charts/courier/values.yaml")), &values); err != nil {
		t.Fatalf("parse chart values: %v", err)
	}
	image := strings.TrimSpace(values.Secure.ProbeImage)
	if image == "" {
		t.Fatal("chart values carry no secure.probeImage")
	}
	if !regexp.MustCompile(`^[^@\s]+@sha256:[0-9a-f]{64}$`).MatchString(image) {
		t.Fatalf("chart secure.probeImage = %q, want a digest-pinned image reference", image)
	}
	return image
}

func runHelm(t *testing.T, chartDir string, args ...string) string {
	t.Helper()
	command := exec.Command("helm", args...)
	command.Dir = chartDir
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("helm %s: %v\n%s", strings.Join(args, " "), err, output)
	}
	return string(output)
}

func runHelmOutput(t *testing.T, chartDir string, args ...string) (string, error) {
	t.Helper()
	command := exec.Command("helm", args...)
	command.Dir = chartDir
	output, err := command.CombinedOutput()
	return string(output), err
}

// configureChartRepository adds the chart's upstream helm repository. The
// fetch is the only network step the chart tests need, so a refusal must
// name itself instead of exiting silently: go test does not show the
// subprocess streams of a failing test, so the command output is captured
// into the report, and one transient refusal gets a bounded retry. The
// repository config is process-global, so configuration and retry run once
// per test run and a persistent refusal skips the remaining tests
// immediately with the same captured output — the in-container image lane
// admits no egress guarantee for a third-party Pages host, and chart
// rendering is that lane's incidental coverage, not its contract: the CI
// chart job owns the authoritative gate and runs this package after its own
// hard repository-setup step, so a skip can never replace a runner-side
// failure.
var configureChartRepositoryOnce sync.Once
var configureChartRepositoryFailure string

func configureChartRepository(t *testing.T) {
	t.Helper()
	configureChartRepositoryOnce.Do(func() {
		var output []byte
		var err error
		for attempt := 1; attempt <= 3; attempt++ {
			output, err = exec.Command("helm", "repo", "add", "bjw-s-labs", "https://bjw-s-labs.github.io/helm-charts").CombinedOutput()
			if err == nil {
				return
			}
			if attempt < 3 {
				time.Sleep(time.Duration(attempt) * time.Second)
			}
		}
		configureChartRepositoryFailure = fmt.Sprintf("skipping chart rendering: configure chart repository: %v\n%s", err, output)
	})
	if configureChartRepositoryFailure != "" {
		t.Skip(configureChartRepositoryFailure)
	}
}

// chartDoc returns the first rendered document of the given kind whose body
// contains the needle. Renderers interleave template sources, so the kind
// alone can be ambiguous; the needle pins the document. The kind matches the
// whole "kind:" line so "Service" does not match "ServiceAccount".
func chartDoc(t *testing.T, rendered, kind, needle string) string {
	t.Helper()
	for _, doc := range strings.Split(rendered, "\n---") {
		if strings.Contains(doc, "kind: "+kind+"\n") && strings.Contains(doc, needle) {
			return doc
		}
	}
	t.Fatalf("no %s document containing %q found in:\n%s", kind, needle, rendered)
	return ""
}

func TestServiceMonitorOptional(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// Off by default: no ServiceMonitor and no metrics Service.
	disabled := runHelm(t, chartDir, "template", "courier", ".")
	for _, unwanted := range []string{
		"kind: ServiceMonitor",
		"courier-metrics",
	} {
		if strings.Contains(disabled, unwanted) {
			t.Fatalf("ServiceMonitor-disabled chart output unexpectedly contains %q", unwanted)
		}
	}

	// Enabled: a ServiceMonitor and a Service exposing port 8080.
	enabled := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "serviceMonitor.enabled=true",
	)
	for _, want := range []string{
		"kind: ServiceMonitor",
		"apiVersion: monitoring.coreos.com/v1",
		"kind: Service",
		"name: courier-metrics",
		"port: 8080",
		"path: /metrics",
		"interval: 30s",
		"scrapeTimeout: 10s",
	} {
		if !strings.Contains(enabled, want) {
			t.Fatalf("ServiceMonitor-enabled chart output is missing %q", want)
		}
	}

	// The metrics Service's selector must exactly equal the controller
	// Deployment's pod selector (spec.selector.matchLabels) so the Service
	// tracks the controller pods and nothing else.
	service := findDocument(t, enabled, "kind: Service", "name: courier-metrics")
	deployment := findDocument(t, enabled, "kind: Deployment", "name: courier")
	selector := blockLines(t, service, "selector:", 0)
	podSelector := deploymentPodSelector(t, deployment)
	if len(selector) == 0 {
		t.Fatal("metrics Service has no selector labels")
	}
	if !sameLabelSet(selector, podSelector) {
		t.Fatalf("metrics Service selector %v does not exactly equal the controller Deployment pod selector %v", selector, podSelector)
	}

	// The ServiceMonitor's selector must match labels actually present on
	// the metrics Service, or Prometheus would discover nothing to scrape.
	monitor := findDocument(t, enabled, "kind: ServiceMonitor", "name: courier-metrics")
	serviceLabels := blockLines(t, service, "labels:", 0)
	monitorSelector := blockLines(t, monitor, "matchLabels:", 0)
	if len(monitorSelector) == 0 {
		t.Fatal("ServiceMonitor has no selector matchLabels")
	}
	have := make(map[string]bool, len(serviceLabels))
	for _, label := range serviceLabels {
		have[label] = true
	}
	for _, label := range monitorSelector {
		if !have[label] {
			t.Fatalf("ServiceMonitor selector label %q is not set on the metrics Service (%v)", label, serviceLabels)
		}
	}
}

func TestChartRendersEvidenceIntake(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// Off by default: no intake flags and no evidence Service.
	disabled := runHelm(t, chartDir, "template", "courier", ".")
	for _, unwanted := range []string{
		"--evidence-intake",
		"courier-evidence",
	} {
		if strings.Contains(disabled, unwanted) {
			t.Fatalf("Evidence-disabled chart output unexpectedly contains %q", unwanted)
		}
	}

	// Disabled evidence must not render the namespaced Secret authority, even
	// though values.yaml defines it statically.
	for _, kind := range []string{"kind: Role", "kind: RoleBinding"} {
		for _, doc := range missingDocuments(disabled, kind, "name: courier-evidence") {
			t.Fatalf("Evidence-disabled chart output rendered a document with %q and %q:\n%s", kind, "name: courier-evidence", doc)
		}
	}

	// Enabled: the intake flags and a ClusterIP Service exposing port 80 to
	// the listener's port. helm template without --namespace uses "default"
	// for Release.Namespace, so the service URL is the default-namespace one.
	enabled := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "evidence.enabled=true",
		"--set", "evidence.keySecret=evidence-key",
	)
	for _, want := range []string{
		"--evidence-intake-key-secret=evidence-key",
		"--evidence-intake-bind=:8082",
		"--evidence-intake-service=http://courier-evidence.default.svc",
		"kind: Service",
		"name: courier-evidence",
		"port: 80",
		"targetPort: 8082",
	} {
		if !strings.Contains(enabled, want) {
			t.Fatalf("Evidence-enabled chart output is missing %q", want)
		}
	}

	// Enabled evidence carries the namespaced Secret authority: a Role and a
	// RoleBinding that bjw-s names "<release>-<identifier>", so "courier-evidence".
	findDocument(t, enabled, "kind: Role", "name: courier-evidence")
	findDocument(t, enabled, "kind: RoleBinding", "name: courier-evidence")

	// The evidence Service's selector must exactly equal the controller
	// Deployment's pod selector so the Service tracks the controller pods
	// and nothing else.
	service := findDocument(t, enabled, "kind: Service", "name: courier-evidence")
	deployment := findDocument(t, enabled, "kind: Deployment", "name: courier")
	selector := blockLines(t, service, "selector:", 0)
	podSelector := deploymentPodSelector(t, deployment)
	if len(selector) == 0 {
		t.Fatal("evidence Service has no selector labels")
	}
	if !sameLabelSet(selector, podSelector) {
		t.Fatalf("evidence Service selector %v does not exactly equal the controller Deployment pod selector %v", selector, podSelector)
	}

	// Enabled without the key secret fails the render.
	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "evidence.enabled=true",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail without evidence.keySecret, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "requires evidence.keySecret") {
		t.Fatalf("helm template failed without the expected message:\n%s", out)
	}
}

// TestChartRendersNoLiteLLMDiscovery pins the removal of the LiteLLM operator
// discovery integration (#959): no chart configuration renders a --litellm
// flag or the discovery RBAC, leftover litellm.* values are inert, a raw
// discovery arg fails the render through the parser-exit guard instead of
// reaching a manager that exits at startup, and the ordinary secure
// deployment path still renders its deployment-supplied model-gateway flags.
func TestChartRendersNoLiteLLMDiscovery(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	assertNoDiscovery := func(what, rendered string) {
		t.Helper()
		if strings.Contains(rendered, "--litellm") {
			t.Fatalf("%s unexpectedly renders a litellm flag:\n%s", what, rendered)
		}
		for _, kind := range []string{"kind: Role", "kind: RoleBinding"} {
			for _, doc := range missingDocuments(rendered, kind, "name: courier-litellm-discovery") {
				t.Fatalf("%s rendered a document with %q and %q:\n%s", what, kind, "name: courier-litellm-discovery", doc)
			}
		}
	}

	assertNoDiscovery("default chart output", runHelm(t, chartDir, "template", "courier", "."))

	// Leftover litellm.* values are inert: the manager no longer defines the
	// discovery flags, so the chart renders neither the flags nor the
	// namespaced RBAC they needed.
	assertNoDiscovery("chart output with leftover litellm values", runHelm(t, chartDir, "template", "courier", ".",
		"--set", "litellm.enabled=true",
		"--set", "litellm.operatorNamespaces={llm-a,llm-b}",
		"--set", "litellm.proxySelector=app=litellm",
	))

	// A raw discovery arg fails the render through the parser-exit guard:
	// the manager no longer defines the flag, so an upgrade carrying it must
	// fail at render time instead of booting a manager that exits at
	// startup.
	rawArg, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set-string", "controllers.main.containers.main.args[0]=--litellm-operator-namespace=llm-a",
	)
	if err == nil || !strings.Contains(rawArg, "the manager exits at startup") {
		t.Fatalf("chart output with a raw litellm arg render error = %v, want the parser-exit guard:\n%s", err, rawArg)
	}

	// The ordinary secure deployment path still renders: the deployment's
	// model-gateway endpoint and key ride the manager args.
	secure := runHelm(t, chartDir, secureRenderArgs(
		"--set", "secure.modelGateway.url=http://litellm:4000/v1",
		"--set", "secure.modelGateway.keySecret=model-gateway-key",
	)...)
	for _, want := range []string{
		"--secure-mode=true",
		"--run-namespace=courier-runs",
		"--model-gateway-url=http://litellm:4000/v1",
		"--model-gateway-key-secret=model-gateway-key",
	} {
		if !strings.Contains(secure, want) {
			t.Fatalf("ordinary secure chart output is missing %q:\n%s", want, secure)
		}
	}
	assertNoDiscovery("ordinary secure chart output", secure)
}

// TestChartTwoTokenManagerArgsWinOverValues pins #1006 on the per-lane
// manager args: a two-token value the old hasPrefix scan could not see must
// win over the values-derived flag instead of being overridden by it, while
// the inline form, valueless boolean flags, and repeated flags keep
// rendering as they do today.
func TestChartTwoTokenManagerArgsWinOverValues(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	dispatchValues := []string{
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://values-dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.queueLane=queue-x",
		"--set", "dispatch.laneProfile=lane-y",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
	}

	twoTokenArgs := append([]string{"template", "courier", "."}, dispatchValues...)
	twoTokenArgs = append(twoTokenArgs, "--set-string", "controllers.main.containers.main.args={--dispatch-base-url,https://user-dispatch.example.test}")
	twoToken := runHelm(t, chartDir, twoTokenArgs...)
	if count := strings.Count(twoToken, "--dispatch-base-url"); count != 1 {
		t.Fatalf("two-token --dispatch-base-url produced %d flags, want exactly 1:\n%s", count, twoToken)
	}
	if count := strings.Count(twoToken, "https://user-dispatch.example.test"); count != 1 {
		t.Fatalf("the user's --dispatch-base-url value rendered %d times, want exactly 1:\n%s", count, twoToken)
	}
	if strings.Contains(twoToken, "--dispatch-base-url=https://values-dispatch.example.test") {
		t.Fatal("the values-derived --dispatch-base-url rode behind the user's explicit two-token arg")
	}

	repeatedArgs := append([]string{"template", "courier", "."}, dispatchValues...)
	repeatedArgs = append(repeatedArgs, "--set-string", "controllers.main.containers.main.args={--dispatch-base-url,https://a.example,--dispatch-base-url,https://b.example}")
	repeated := runHelm(t, chartDir, repeatedArgs...)
	if count := strings.Count(repeated, "--dispatch-base-url"); count != 2 {
		t.Fatalf("repeated --dispatch-base-url produced %d flags, want the user's two:\n%s", count, repeated)
	}
	if strings.Contains(repeated, "--dispatch-base-url=https://values-dispatch.example.test") {
		t.Fatal("the values-derived --dispatch-base-url rode behind repeated explicit args")
	}

	bareBoolArgs := append([]string{"template", "courier", "."}, dispatchValues...)
	bareBoolArgs = append(bareBoolArgs, "--set-string", "controllers.main.containers.main.args[0]=--dispatch-enabled")
	bareBool := runHelm(t, chartDir, bareBoolArgs...)
	if count := strings.Count(bareBool, "--dispatch-enabled"); count != 1 {
		t.Fatalf("bare --dispatch-enabled produced %d mentions, want exactly the user's flag:\n%s", count, bareBool)
	}
}

// TestChartTwoTokenSecureArgsWinOverValues pins #1006 on the credential and
// image scans: a two-token --run-namespace wins over the values-derived
// flag, and the label-source credential guard sees a two-token
// --observer-credential-secret exactly as it sees the inline form.
func TestChartTwoTokenSecureArgsWinOverValues(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out := runHelm(t, chartDir, secureRenderArgs(
		"--set-string", "controllers.main.containers.main.args={--run-namespace,user-runs-explicit}",
	)...)
	if count := strings.Count(out, "--run-namespace"); count != 1 {
		t.Fatalf("two-token --run-namespace produced %d flags, want exactly 1:\n%s", count, out)
	}
	if count := strings.Count(out, "user-runs-explicit"); count != 1 {
		t.Fatalf("the user's --run-namespace value rendered %d times, want exactly 1:\n%s", count, out)
	}
	if strings.Contains(out, "--run-namespace=courier-runs") {
		t.Fatal("the values-derived --run-namespace rode behind the user's explicit two-token arg")
	}

	seam := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "labelSource.enabled=true",
		"--set", "labelSource.repos={owner/one}",
		"--set", "labelSource.lane=lane-y",
		"--set-string", "controllers.main.containers.main.args={--leader-elect,--observer-credential-secret,forge-creds}",
	)
	if count := strings.Count(seam, "--observer-credential-secret"); count != 1 {
		t.Fatalf("two-token --observer-credential-secret produced %d mentions, want exactly 1:\n%s", count, seam)
	}
}

// TestChartTwoTokenServiceArgsWinOverValues pins #1006 on the service
// blocks: a two-token --evidence-intake-bind or --operator-api-bind wins
// over the values-derived flag instead of being overridden by it.
func TestChartTwoTokenServiceArgsWinOverValues(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// The bind-port guard (#1129) refuses a raw bind that diverges from the
	// family's values port, so the values port is pinned to the raw arg's
	// port the way #1128 aligned the console pins: the test still proves the
	// two-token arg wins, now on a matching render.
	evidence := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "evidence.enabled=true",
		"--set", "evidence.keySecret=evidence-key",
		"--set", "evidence.port=9091",
		"--set-string", "controllers.main.containers.main.args={--evidence-intake-bind,:9091}",
	)
	if count := strings.Count(evidence, "--evidence-intake-bind"); count != 1 {
		t.Fatalf("two-token --evidence-intake-bind produced %d flags, want exactly 1:\n%s", count, evidence)
	}
	if strings.Contains(evidence, "--evidence-intake-bind=:9091") {
		t.Fatal("the values-derived --evidence-intake-bind rode behind the user's explicit two-token arg")
	}

	operatorAPI := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "operatorAPI.enabled=true",
		"--set", "operatorAPI.keySecret=action-token",
		"--set", "operatorAPI.port=9095",
		"--set-string", "controllers.main.containers.main.args={--operator-api-bind,:9095}",
	)
	if count := strings.Count(operatorAPI, "--operator-api-bind"); count != 1 {
		t.Fatalf("two-token --operator-api-bind produced %d flags, want exactly 1:\n%s", count, operatorAPI)
	}
	if strings.Contains(operatorAPI, "--operator-api-bind=:9095") {
		t.Fatal("the values-derived --operator-api-bind rode behind the user's explicit two-token arg")
	}
}

// managerContainerArgs returns the manager Deployment's main container args:
// the final argv cmd/main.go parses.
func managerContainerArgs(t *testing.T, rendered string) []string {
	t.Helper()
	return deploymentContainerArgs(t, rendered, "courier", "main")
}

// consoleContainerArgs returns the console Deployment's console container
// args: the final argv cmd/courier-console parses.
func consoleContainerArgs(t *testing.T, rendered string) []string {
	t.Helper()
	return deploymentContainerArgs(t, rendered, "courier-console", "console")
}

// deploymentContainerArgs yaml.Unmarshals the named Deployment from the
// rendered output and returns the named container's args, immune to how the
// YAML renderer spells the sequence.
func deploymentContainerArgs(t *testing.T, rendered, deploymentName, containerName string) []string {
	t.Helper()
	doc := findDocument(t, rendered, "kind: Deployment", "name: "+deploymentName)
	var deployment struct {
		Spec struct {
			Template struct {
				Spec struct {
					Containers []struct {
						Name string   `json:"name"`
						Args []string `json:"args"`
					} `json:"containers"`
				} `json:"spec"`
			} `json:"template"`
		} `json:"spec"`
	}
	if err := yaml.Unmarshal([]byte(doc), &deployment); err != nil {
		t.Fatalf("unmarshal %s Deployment: %v", deploymentName, err)
	}
	for _, container := range deployment.Spec.Template.Spec.Containers {
		if container.Name == containerName {
			return container.Args
		}
	}
	t.Fatalf("%s Deployment has no %s container", deploymentName, containerName)
	return nil
}

// parseGoFlagArgs resolves args the way cmd/main.go's flag.Parse does:
// parsing ends at the first positional argument or --, --flag=value and a
// bare --flag value take the value, a bare boolean flag takes none, and the
// last occurrence wins. The second result reports whether parsing reached
// the end of the list.
func parseGoFlagArgs(t *testing.T, args []string, bools map[string]bool) (map[string]string, bool) {
	t.Helper()
	resolved := map[string]string{}
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if len(arg) < 2 || arg[0] != '-' {
			return resolved, false
		}
		minuses := 1
		if arg[1] == '-' {
			minuses = 2
			if len(arg) == 2 {
				return resolved, false
			}
		}
		name := arg[minuses:]
		if name[0] == '-' || name[0] == '=' {
			return resolved, false
		}
		value := ""
		inline := false
		if eq := strings.Index(name, "="); eq >= 0 {
			value, name, inline = name[eq+1:], name[:eq], true
		}
		if name == "h" || name == "help" {
			return resolved, false
		}
		if !inline {
			if bools[name] {
				resolved[name] = "true"
				continue
			}
			if i+1 >= len(args) {
				t.Fatalf("arg %q ends the list without the value the manager's parser would consume", arg)
			}
			i++
			value = args[i]
		}
		resolved[name] = value
	}
	return resolved, true
}

// TestChartManagerRawArgParseBoundary covers the render-time guard on parse
// boundaries in the manager's raw args: a values-enabled listener family the
// chart still has to inject cannot reach a manager whose args stop at a
// positional argument or --, so the render fails instead of shipping a manager
// that never starts the configured listeners. A bare value-taking flag consumes
// its next argument whatever it looks like, so a split value is not a boundary.
func TestChartManagerRawArgParseBoundary(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// The #970 shape: a raw listener flag written behind a positional argument
	// is one the manager never parses, and the values-derived flags the chart
	// appends ride behind the same boundary.
	for _, boundary := range []string{"positional", "--", "-"} {
		out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
			"--set", "contributeAPI.enabled=true",
			"--set", "contributeAPI.keySecret=admission-key",
			"--set", "contributeAPI.readKeySecret=read-key",
			"--set-string", "controllers.main.containers.main.args[0]="+boundary,
			"--set-string", "controllers.main.containers.main.args[1]=--contribute-admission-bind=:9",
		)
		if err == nil || !strings.Contains(out, "carry a positional argument or --") {
			t.Fatalf("manager raw args with boundary %q render error = %v, want the boundary guard:\n%s", boundary, err, out)
		}
	}

	// The boundary fails the render wherever it sits: flags parsed before it
	// do not make the flags appended after it reachable.
	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "evidence.enabled=true",
		"--set", "evidence.keySecret=evidence-key",
		"--set-string", "controllers.main.containers.main.args[0]=--leader-elect",
		"--set-string", "controllers.main.containers.main.args[1]=positional",
	)
	if err == nil || !strings.Contains(out, "carry a positional argument or --") {
		t.Fatalf("manager boundary after a parsed flag render error = %v, want the boundary guard:\n%s", err, out)
	}

	// A split value is not a boundary: --evidence-intake-bind consumes :9091
	// whatever it looks like, the manager parses the whole list, and the
	// values-derived flags appended after it land in the parsed region. The
	// values port is pinned to the raw bind's port so the #1129 bind-port
	// guard accepts the render this boundary test is about.
	rendered := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "evidence.enabled=true",
		"--set", "evidence.keySecret=evidence-key",
		"--set", "evidence.port=9091",
		"--set-string", "controllers.main.containers.main.args={--evidence-intake-bind,:9091}",
	)
	args := managerContainerArgs(t, rendered)
	resolved, reachedEnd := parseGoFlagArgs(t, args, map[string]bool{
		"dispatch-enabled":     true,
		"label-source-enabled": true, "leader-elect": true,
		"rebase-model-assist": true, "secure-mode": true, "zap-devel": true,
	})
	if !reachedEnd {
		t.Fatalf("manager args did not parse to the end of the list, want every flag parsed:\n%v", args)
	}
	if got := resolved["evidence-intake-bind"]; got != ":9091" {
		t.Fatalf("parsed --evidence-intake-bind = %q, want the raw two-token value %q:\n%v", got, ":9091", args)
	}
	if got := resolved["evidence-intake-key-secret"]; got != "evidence-key" {
		t.Fatalf("parsed --evidence-intake-key-secret = %q, want the values-derived %q:\n%v", got, "evidence-key", args)
	}
	if got := resolved["evidence-intake-service"]; got != "http://courier-evidence.default.svc" {
		t.Fatalf("parsed --evidence-intake-service = %q, want the values-derived %q:\n%v", got, "http://courier-evidence.default.svc", args)
	}
}

// TestChartManagerInjectedArgsRefuseArgBoundary pins the fail-closed
// boundary guard beyond the listener families: a values-derived flag the
// chart still has to inject cannot ride behind a raw positional argument,
// --, or - that stops Go's flag parsing, so the render fails instead of
// shipping an argv the manager never parses. The label-source row pins
// that a bare boolean written behind the boundary does not count as
// present: with every other injection suppressed, the bool alone still
// refuses the render.
func TestChartManagerInjectedArgsRefuseArgBoundary(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	dispatchValues := []string{
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://values-dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.queueLane=queue-x",
		"--set", "dispatch.laneProfile=lane-y",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
	}
	cases := []struct {
		name    string
		set     []string
		mgr     []string
		wantErr string
	}{
		{
			name:    "default executor image behind --",
			mgr:     []string{"--", "--executor-image=raw-exec"},
			wantErr: "carry a positional argument, --, or -:",
		},
		{
			name:    "metrics MCP URL behind a positional",
			set:     []string{"--set", "executor.mcp.metricsURL=https://values-mcp.example.test"},
			mgr:     []string{"positional", "--metrics-mcp-url=https://raw-mcp.example.test"},
			wantErr: "carry a positional argument, --, or -:",
		},
		{
			name:    "dispatch config behind --",
			set:     dispatchValues,
			mgr:     []string{"--", "--dispatch-base-url=https://raw-dispatch.example.test"},
			wantErr: "carry a positional argument, --, or -:",
		},
		{
			name:    "bare dispatch-enabled bool behind a positional",
			set:     dispatchValues,
			mgr:     []string{"positional", "--dispatch-enabled"},
			wantErr: "carry a positional argument, --, or -:",
		},
		{
			name: "label-source bool is the only pending injection behind a positional",
			set: []string{
				"--set", "labelSource.enabled=true",
				"--set", "labelSource.repos={owner/one}",
				"--set", "labelSource.lane=lane-y",
				"--set", "labelSource.triggerLabel=",
				"--set", "labelSource.fixLabel=",
				"--set", "labelSource.pollInterval=",
			},
			mgr: []string{
				"--observer-credential-secret=obs-creds",
				"--label-source-repos=owner/one",
				"--label-source-lane=lane-y",
				"positional",
				"--label-source-enabled",
			},
			wantErr: "carry a positional argument, --, or -:",
		},
		{
			name: "operator-api token secret behind -",
			set: []string{
				"--set", "operatorAPI.enabled=true",
				"--set", "operatorAPI.keySecret=values-ops",
			},
			mgr: []string{"-", "--operator-api-token-secret=raw-ops"},
			// the listener family refuses first, with the #1039 guard
			wantErr: "carry a positional argument or --",
		},
	}
	for _, tc := range cases {
		helmArgs := append([]string{"template", "courier", "."}, tc.set...)
		for i, arg := range tc.mgr {
			helmArgs = append(helmArgs, "--set-string", fmt.Sprintf("controllers.main.containers.main.args[%d]=%s", i, arg))
		}
		out, err := runHelmOutput(t, chartDir, helmArgs...)
		if err == nil || !strings.Contains(out, tc.wantErr) {
			t.Errorf("%s: render error = %v, want the boundary guard %q:\n%s", tc.name, err, tc.wantErr, out)
		}
	}
}

// TestChartManagerOwnedSecureBrokerScansRespectBoundary pins #1132: the
// --owned-namespace, --secure-mode, and --broker-tokenreview-cluster-role
// presence scans resolve through courier.scanGoFlags. A raw occurrence behind
// Go's first-non-flag boundary is never seen, so with every other values-derived
// injection pinned in the parsed region the flag under test is the only pending
// injection, and the general boundary guard refuses the render instead of
// shipping an argv whose manager parses neither the operator's raw flag nor a
// chart injection. The same occurrence in the parsed region still suppresses the
// injection exactly once, as before.
func TestChartManagerOwnedSecureBrokerScansRespectBoundary(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// Parsed-region args that suppress every other values-derived injection a
	// default render would append (executor image, opencode agent, the
	// retention family), leaving the flag under test as the only pending one.
	parsedBase := []string{
		"--leader-elect",
		"--git-remote-template=https://github.com/%s.git",
		"--git-credential-secret=courier-github",
		"--executor-image=exec:1",
		"--opencode-agent=coord",
		"--done-retention=5m",
		"--failed-retention=168h",
		"--needs-human-retention=168h",
		"--terminal-audit-keep=5",
	}
	secureSuppression := []string{
		"--forge-providers-file=/etc/courier/forge-providers.json",
		"--run-namespace=courier-runs",
		"--harness-image=harness:1",
		"--lane-runtime-image=lane:1",
		"--probe-image=probe@sha256:0000000000000000000000000000000000000000000000000000000000000000",
	}
	secureSet := []string{
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
	}

	render := func(set []string, mgr []string) (string, error) {
		args := append([]string{"template", "courier", "."}, set...)
		return runHelmOutput(t, chartDir, append(args,
			"--set-string", "controllers.main.containers.main.args={"+strings.Join(mgr, ",")+"}")...)
	}

	cases := []struct {
		name     string
		set      []string
		parsed   []string
		boundary []string
		needle   string
	}{
		{
			name:     "owned-namespace",
			set:      []string{"--set", "ownership.namespaces[0]=courier-runs"},
			parsed:   append(append([]string{}, parsedBase...), "--owned-namespace=courier-runs"),
			boundary: append(append([]string{}, parsedBase...), "positional", "--owned-namespace=courier-runs"),
			needle:   "--owned-namespace=",
		},
		{
			name:     "secure-mode",
			set:      secureSet,
			parsed:   append(append(append([]string{}, parsedBase...), secureSuppression...), "--secure-mode=true"),
			boundary: append(append(append([]string{}, parsedBase...), secureSuppression...), "positional", "--secure-mode=true"),
			needle:   "--secure-mode=true",
		},
		{
			name:     "broker-tokenreview",
			set:      append(append([]string{}, secureSet...), "--set", "secure.brokerTokenReviewClusterRole=custom-role"),
			parsed:   append(append(append([]string{}, parsedBase...), secureSuppression...), "--secure-mode=true", "--broker-tokenreview-cluster-role=custom-role"),
			boundary: append(append(append([]string{}, parsedBase...), secureSuppression...), "--secure-mode=true", "positional", "--broker-tokenreview-cluster-role=custom-role"),
			needle:   "--broker-tokenreview-cluster-role=",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name+" behind a boundary refuses the render", func(t *testing.T) {
			out, err := render(tc.set, tc.boundary)
			if err == nil || !strings.Contains(out, "carry a positional argument, --, or -:") {
				t.Fatalf("%s behind a boundary: render error = %v, want the general boundary guard:\n%s", tc.name, err, out)
			}
		})
		t.Run(tc.name+" in the parsed region suppresses the injection", func(t *testing.T) {
			out, err := render(tc.set, tc.parsed)
			if err != nil {
				t.Fatalf("%s in the parsed region must render: %v\n%s", tc.name, err, out)
			}
			if got := strings.Count(out, tc.needle); got != 1 {
				t.Fatalf("%s in the parsed region produced %d %q flags, want exactly 1 (the raw occurrence, with the chart injection suppressed):\n%s", tc.name, got, tc.needle, out)
			}
		})
	}
}

// TestChartManagerEffectiveArgvAfterParsedRegion parses the rendered
// manager argv the way cmd/main.go does: a bare boolean consumes no next
// argument, an explicit two-token raw flag wins over the values-derived
// one, and the remaining values-derived injections land in the parsed
// region where the manager actually reads them.
func TestChartManagerEffectiveArgvAfterParsedRegion(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	bools := map[string]bool{
		"dispatch-enabled":     true,
		"label-source-enabled": true, "leader-elect": true,
		"rebase-model-assist": true, "secure-mode": true, "zap-devel": true,
	}

	dispatchRendered := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://values-dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.queueLane=queue-x",
		"--set", "dispatch.laneProfile=lane-y",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set-string", "controllers.main.containers.main.args[0]=--dispatch-enabled",
		"--set-string", "controllers.main.containers.main.args[1]=--dispatch-base-url",
		"--set-string", "controllers.main.containers.main.args[2]=https://raw-dispatch.example.test",
	)
	if count := strings.Count(dispatchRendered, "--dispatch-base-url"); count != 1 {
		t.Fatalf("bare bool plus two-token --dispatch-base-url produced %d base-url flags, want exactly the user's:\n%s", count, dispatchRendered)
	}
	args := managerContainerArgs(t, dispatchRendered)
	resolved, reachedEnd := parseGoFlagArgs(t, args, bools)
	if !reachedEnd {
		t.Fatalf("manager args did not parse to the end of the list, want every flag parsed:\n%v", args)
	}
	if got := resolved["dispatch-enabled"]; got != "true" {
		t.Fatalf("parsed --dispatch-enabled = %q, want the bare boolean %q to consume no next argument:\n%v", got, "true", args)
	}
	if got := resolved["dispatch-base-url"]; got != "https://raw-dispatch.example.test" {
		t.Fatalf("parsed --dispatch-base-url = %q, want the raw two-token override (the values-derived flag rode behind it):\n%v", got, args)
	}
	if got := resolved["dispatch-agent-name"]; got != "example-agent" {
		t.Fatalf("parsed --dispatch-agent-name = %q, want the values-derived %q:\n%v", got, "example-agent", args)
	}
	if got := resolved["dispatch-queue-lane"]; got != "queue-x" {
		t.Fatalf("parsed --dispatch-queue-lane = %q, want the values-derived %q:\n%v", got, "queue-x", args)
	}
	if got := resolved["dispatch-lane"]; got != "lane-y" {
		t.Fatalf("parsed --dispatch-lane = %q, want the values-derived %q:\n%v", got, "lane-y", args)
	}

	executorRendered := runHelm(t, chartDir, "template", "courier", ".",
		"--set-string", "controllers.main.containers.main.args[0]=--executor-image=raw-exec",
	)
	if count := strings.Count(executorRendered, "--executor-image"); count != 1 {
		t.Fatalf("raw --executor-image produced %d flags, want exactly the user's (the values-derived default rode behind it):\n%s", count, executorRendered)
	}
	args = managerContainerArgs(t, executorRendered)
	resolved, reachedEnd = parseGoFlagArgs(t, args, bools)
	if !reachedEnd {
		t.Fatalf("manager args did not parse to the end of the list, want every flag parsed:\n%v", args)
	}
	if got := resolved["executor-image"]; got != "raw-exec" {
		t.Fatalf("parsed --executor-image = %q, want the explicit override %q:\n%v", got, "raw-exec", args)
	}
}

// TestChartManagerListenerBindArgPortGuard closes #1129: each manager listener
// family's Service targetPort follows the family's values port on the Pod IP,
// while a raw bind arg moves only the manager's listen address. An effective
// raw bind naming any other port fails the render naming both values, and a
// loopback host fails even on a matching port, instead of shipping a manager
// that listens where its Service never routes; a matching bind — bare, on a
// non-loopback host, or under a port override — renders with the Service
// following the values port.
func TestChartManagerListenerBindArgPortGuard(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	families := []struct {
		name        string
		enableArgs  []string
		bindFlag    string
		valuesPort  int
		serviceName string
		errPortText string
	}{
		{
			"evidence",
			[]string{"--set", "evidence.enabled=true", "--set", "evidence.keySecret=evidence-key"},
			"evidence-intake-bind", 8082, "courier-evidence", "contradicts evidence.port 8082",
		},
		{
			"contributeAPI",
			[]string{"--set", "contributeAPI.enabled=true", "--set", "contributeAPI.keySecret=admission-key"},
			"contribute-admission-bind", 8083, "courier-contribute-api", "contradicts contributeAPI.port 8083",
		},
		{
			"readAPI",
			[]string{"--set", "readAPI.enabled=true", "--set", "readAPI.keySecret=read-key"},
			"readapi-bind", 8084, "courier-read-api", "contradicts readAPI.port 8084",
		},
		{
			"operatorAPI",
			[]string{"--set", "operatorAPI.enabled=true", "--set", "operatorAPI.keySecret=action-token"},
			"operator-api-bind", 8085, "courier-operator-api", "contradicts operatorAPI.port 8085",
		},
	}

	for _, fam := range families {
		// Every raw bind spelling that diverges from the family's values port
		// fails the render naming both values: the double-dash inline, the
		// single-dash, and the two-token forms.
		for _, diverging := range []struct {
			name string
			args []string
		}{
			{"double-dash inline", []string{"--set-string", "controllers.main.containers.main.args[0]=--" + fam.bindFlag + "=:9999"}},
			{"single-dash", []string{"--set-string", "controllers.main.containers.main.args[0]=-" + fam.bindFlag + "=:9999"}},
			{"two-token", []string{"--set-string", "controllers.main.containers.main.args[0]=--" + fam.bindFlag, "--set-string", "controllers.main.containers.main.args[1]=:9999"}},
		} {
			out, err := runHelmOutput(t, chartDir, append(append([]string{"template", "courier", "."}, fam.enableArgs...), diverging.args...)...)
			if err == nil || !strings.Contains(out, `":9999"`) || !strings.Contains(out, fam.errPortText) {
				t.Fatalf("%s %s diverging bind render error = %v, want the bind-port guard naming both values:\n%s", fam.name, diverging.name, err, out)
			}
		}

		// A loopback host is unreachable from the Pod IP the family's
		// Service targets, so a loopback bind fails even when its port
		// matches the values port.
		for _, loopback := range []string{"127.0.0.1", "127.5.5.5", "[::1]", "localhost", "LOCALHOST"} {
			bind := fmt.Sprintf("%s:%d", loopback, fam.valuesPort)
			out, err := runHelmOutput(t, chartDir, append(append([]string{"template", "courier", "."}, fam.enableArgs...),
				"--set-string", "controllers.main.containers.main.args[0]=--"+fam.bindFlag+"="+bind)...)
			if err == nil || !strings.Contains(out, "loopback") || !strings.Contains(out, bind) {
				t.Fatalf("%s loopback bind %s render error = %v, want the loopback-bind guard:\n%s", fam.name, bind, err, out)
			}
		}

		// A matching bind renders with exactly the raw arg and the family
		// Service routing to the values port.
		matching := append(append([]string{"template", "courier", "."}, fam.enableArgs...),
			"--set-string", "controllers.main.containers.main.args[0]=--"+fam.bindFlag+"="+fmt.Sprintf(":%d", fam.valuesPort))
		out := runHelm(t, chartDir, matching...)
		if n := strings.Count(out, "--"+fam.bindFlag); n != 1 {
			t.Fatalf("%s matching bind rendered %d bind flags, want exactly the raw arg:\n%s", fam.name, n, out)
		}
		service := chartDoc(t, out, "Service", fam.serviceName)
		if !strings.Contains(service, "targetPort: "+fmt.Sprintf("%d", fam.valuesPort)) {
			t.Fatalf("%s matching bind render lost the Service targetPort:\n%s", fam.name, service)
		}
	}

	// The guard follows the effective bind: last occurrence wins, so a
	// matching arg behind a diverging one renders and the reverse fails.
	lastWins := runHelm(t, chartDir, append(append([]string{"template", "courier", "."},
		"--set", "evidence.enabled=true", "--set", "evidence.keySecret=evidence-key"),
		"--set-string", "controllers.main.containers.main.args[0]=--evidence-intake-bind=:9999",
		"--set-string", "controllers.main.containers.main.args[1]=--evidence-intake-bind=:8082",
	)...)
	if n := strings.Count(lastWins, "--evidence-intake-bind"); n != 2 {
		t.Fatalf("last-wins matching bind rendered %d evidence-intake-bind flags, want the 2 raw args and no derived flag:\n%s", n, lastWins)
	}
	lastDiverges, err := runHelmOutput(t, chartDir, append(append([]string{"template", "courier", "."},
		"--set", "evidence.enabled=true", "--set", "evidence.keySecret=evidence-key"),
		"--set-string", "controllers.main.containers.main.args[0]=--evidence-intake-bind=:8082",
		"--set-string", "controllers.main.containers.main.args[1]=--evidence-intake-bind=:9999",
	)...)
	if err == nil || !strings.Contains(lastDiverges, ":9999") || !strings.Contains(lastDiverges, "contradicts evidence.port 8082") {
		t.Fatalf("last-wins diverging bind render error = %v, want the bind-port guard:\n%s", err, lastDiverges)
	}

	// A matching non-loopback host-prefixed bind renders, the derived flag
	// stays suppressed, and the Service follows evidence.port: the guard
	// refuses loopback hosts, not every host-prefixed form.
	for _, matchingHost := range []string{"0.0.0.0:8082", "10.244.1.7:8082", "[::]:8082"} {
		hostMatch := runHelm(t, chartDir, append(append([]string{"template", "courier", "."},
			"--set", "evidence.enabled=true", "--set", "evidence.keySecret=evidence-key"),
			"--set-string", "controllers.main.containers.main.args[0]=--evidence-intake-bind="+matchingHost,
		)...)
		if !strings.Contains(hostMatch, "--evidence-intake-bind="+matchingHost) || strings.Contains(hostMatch, "--evidence-intake-bind=:8082") {
			t.Fatalf("matching host-prefixed bind %s did not suppress the derived flag:\n%s", matchingHost, hostMatch)
		}
		hostService := chartDoc(t, hostMatch, "Service", "courier-evidence")
		if !strings.Contains(hostService, "targetPort: 8082") {
			t.Fatalf("matching host-prefixed bind %s render lost the Service targetPort:\n%s", matchingHost, hostService)
		}
	}

	// A value with no colon fails closed: the guard compares the port portion,
	// so a bare value never matches the values port.
	noColon, err := runHelmOutput(t, chartDir, append(append([]string{"template", "courier", "."},
		"--set", "evidence.enabled=true", "--set", "evidence.keySecret=evidence-key"),
		"--set-string", "controllers.main.containers.main.args[0]=--evidence-intake-bind=9999",
	)...)
	if err == nil || !strings.Contains(noColon, `"9999"`) || !strings.Contains(noColon, "contradicts evidence.port 8082") {
		t.Fatalf("no-colon bind render error = %v, want the bind-port guard naming both values:\n%s", err, noColon)
	}

	// A matching bind under an evidence.port override renders with the Service
	// following the override, and no derived flag duplicates the raw arg.
	override := runHelm(t, chartDir, append(append([]string{"template", "courier", "."},
		"--set", "evidence.enabled=true", "--set", "evidence.keySecret=evidence-key",
		"--set", "evidence.port=9999"),
		"--set-string", "controllers.main.containers.main.args[0]=--evidence-intake-bind=:9999",
	)...)
	overrideDeployment := findDocument(t, override, "kind: Deployment", "name: courier")
	if n := strings.Count(overrideDeployment, "--evidence-intake-bind=:9999"); n != 1 {
		t.Fatalf("matching override bind rendered %d --evidence-intake-bind=:9999 mentions, want exactly the raw arg:\n%s", n, override)
	}
	overrideService := chartDoc(t, override, "Service", "courier-evidence")
	if !strings.Contains(overrideService, "targetPort: 9999") {
		t.Fatalf("matching override bind did not keep the Service on evidence.port:\n%s", overrideService)
	}
}

// TestChartRendersContributeAPIStatusReads checks the #819 read token:
// the manager flag is rendered only when contributeAPI.readKeySecret is
// set, and never on its own — reads ride the admission listener.
func TestChartRendersContributeAPIStatusReads(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// Off by default: no contribute flags at all.
	disabled := runHelm(t, chartDir, "template", "courier", ".")
	if strings.Contains(disabled, "--contribute-") {
		t.Fatal("default chart output unexpectedly renders contribute flags")
	}

	// Admission without a read token: reads stay off.
	admissionOnly := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "contributeAPI.enabled=true",
		"--set", "contributeAPI.keySecret=admission-key",
	)
	for _, want := range []string{
		"--contribute-admission-key-secret=admission-key",
		"--contribute-admission-bind=:8083",
	} {
		if !strings.Contains(admissionOnly, want) {
			t.Fatalf("contribute-enabled chart output is missing %q", want)
		}
	}
	if strings.Contains(admissionOnly, "--contribute-read-key-secret") {
		t.Fatal("chart rendered a read token flag without contributeAPI.readKeySecret")
	}

	// With a read token: the read flag rides the same listener.
	enabled := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "contributeAPI.enabled=true",
		"--set", "contributeAPI.keySecret=admission-key",
		"--set", "contributeAPI.readKeySecret=read-key",
	)
	if !strings.Contains(enabled, "--contribute-read-key-secret=read-key") {
		t.Fatal("chart output is missing --contribute-read-key-secret=read-key")
	}
}

// TestChartRendersReadAPI checks the read API chart wiring: the manager
// flags and the ClusterIP Service appear only when readAPI.enabled is set,
// the bearer-token Secret name is passed through, and enabling without a
// key Secret fails the render instead of serving an unauthenticated API.
func TestChartRendersReadAPI(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// Off by default: no read API flags and no Service.
	disabled := runHelm(t, chartDir, "template", "courier", ".")
	if strings.Contains(disabled, "--readapi-") {
		t.Fatal("default chart output unexpectedly renders read API flags")
	}
	if strings.Contains(disabled, "courier-read-api") {
		t.Fatal("default chart output unexpectedly renders the read API Service")
	}

	// Enabled without a key Secret fails the render.
	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "readAPI.enabled=true",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail without readAPI.keySecret, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "readAPI.enabled requires readAPI.keySecret") {
		t.Fatalf("helm template failed without the expected message:\n%s", out)
	}

	// Enabled with a key Secret: the flags and the Service are rendered.
	enabled := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "readAPI.enabled=true",
		"--set", "readAPI.keySecret=read-token",
	)
	for _, want := range []string{
		"--readapi-token-secret=read-token",
		"--readapi-bind=:8084",
	} {
		if !strings.Contains(enabled, want) {
			t.Fatalf("read API chart output is missing %q", want)
		}
	}
	service := chartDoc(t, enabled, "Service", "courier-read-api")
	for _, want := range []string{"type: ClusterIP", "port: 80", "targetPort: 8084"} {
		if !strings.Contains(service, want) {
			t.Errorf("read API Service is missing %q:\n%s", want, service)
		}
	}
}

// TestChartRendersOperatorAPI checks the operator action API chart wiring: the
// manager flags and the ClusterIP Service appear only when operatorAPI.enabled
// is set, the bearer-token Secret name and bind port are passed through, and
// enabling without a key Secret fails the render instead of serving an
// unauthenticated API.
func TestChartRendersOperatorAPI(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// Off by default: no operator action API flags and no Service.
	disabled := runHelm(t, chartDir, "template", "courier", ".")
	if strings.Contains(disabled, "--operator-api-") {
		t.Fatal("default chart output unexpectedly renders operator action API flags")
	}
	if strings.Contains(disabled, "courier-operator-api") {
		t.Fatal("default chart output unexpectedly renders the operator action API Service")
	}

	// Enabled without a key Secret fails the render.
	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "operatorAPI.enabled=true",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail without operatorAPI.keySecret, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "operatorAPI.enabled requires operatorAPI.keySecret") {
		t.Fatalf("helm template failed without the expected message:\n%s", out)
	}

	// Enabled with a key Secret: the flags and the Service are rendered.
	enabled := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "operatorAPI.enabled=true",
		"--set", "operatorAPI.keySecret=action-token",
	)
	for _, want := range []string{
		"--operator-api-token-secret=action-token",
		"--operator-api-bind=:8085",
	} {
		if !strings.Contains(enabled, want) {
			t.Fatalf("operator action API chart output is missing %q", want)
		}
	}
	service := chartDoc(t, enabled, "Service", "courier-operator-api")
	for _, want := range []string{"type: ClusterIP", "port: 80", "targetPort: 8085"} {
		if !strings.Contains(service, want) {
			t.Errorf("operator action API Service is missing %q:\n%s", want, service)
		}
	}

	// A non-default port drives both the bind arg and the Service targetPort.
	custom := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "operatorAPI.enabled=true",
		"--set", "operatorAPI.keySecret=action-token",
		"--set", "operatorAPI.port=9091",
	)
	if !strings.Contains(custom, "--operator-api-bind=:9091") {
		t.Fatal("operator action API chart output is missing --operator-api-bind=:9091")
	}
	service = chartDoc(t, custom, "Service", "courier-operator-api")
	if !strings.Contains(service, "targetPort: 9091") {
		t.Errorf("operator action API Service is missing targetPort: 9091:\n%s", service)
	}
}

// TestChartRendersRetentionConfiguration checks the #287 retention block is
// rendered as the matching manager flags, and that an explicit args override
// wins over the value.
func TestChartRendersRetentionConfiguration(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "retention.done=15m",
		"--set", "retention.failed=72h",
		"--set", "retention.needsHuman=240h",
		"--set", "retention.auditKeep=9",
	)
	for _, want := range []string{
		"--done-retention=15m",
		"--failed-retention=72h",
		"--needs-human-retention=240h",
		"--terminal-audit-keep=9",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("retention chart output is missing %q", want)
		}
	}

	// An explicit manager arg wins over the value, mirroring the evidence block.
	overridden := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "controllers.main.containers.main.args={--leader-elect,--done-retention=1m}",
		"--set", "retention.done=15m",
	)
	if strings.Contains(overridden, "--done-retention=15m") {
		t.Fatal("explicit --done-retention arg did not win over the retention.done value")
	}
	if !strings.Contains(overridden, "--done-retention=1m") {
		t.Fatalf("explicit --done-retention arg missing from output")
	}
}

// TestChartTwoTokenExplicitArgsWin pins #1054: the chart's remaining manager
// scans (file, retention, leader-election) resolve explicit operator args
// with Go flag-package semantics, so the two-token spelling (--flag value)
// suppresses the values-derived flag the same way the inline spelling does —
// the binary runs the operator's value and the chart never appends its own
// past it.
func TestChartTwoTokenExplicitArgsWin(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// Retention flags: the values-derived --done-retention must not ride
	// behind the operator's two-token override.
	retention := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "retention.done=15m",
		"--set", "controllers.main.containers.main.args={--done-retention,5m}",
	)
	if strings.Contains(retention, "--done-retention=15m") {
		t.Fatal("two-token --done-retention arg did not win over the retention.done value")
	}
	// Counts anchor to the manager Deployment so unrelated documents can't trip them.
	retentionDoc := findDocument(t, retention, "kind: Deployment", "name: courier")
	if count := strings.Count(retentionDoc, "--done-retention"); count != 1 {
		t.Fatalf("two-token --done-retention produced %d mentions, want exactly 1:\n%s", count, retentionDoc)
	}
	if count := strings.Count(retentionDoc, "5m"); count != 1 {
		t.Fatalf("two-token --done-retention value produced %d mentions, want exactly 1:\n%s", count, retentionDoc)
	}

	// failed-retention: the values-derived flag must not ride behind the
	// operator's two-token override.
	failedRetention := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "retention.failed=72h",
		"--set", "controllers.main.containers.main.args={--failed-retention,48h}",
	)
	if strings.Contains(failedRetention, "--failed-retention=72h") {
		t.Fatal("two-token --failed-retention arg did not win over the retention.failed value")
	}
	failedRetentionDoc := findDocument(t, failedRetention, "kind: Deployment", "name: courier")
	if count := strings.Count(failedRetentionDoc, "--failed-retention"); count != 1 {
		t.Fatalf("two-token --failed-retention produced %d mentions, want exactly 1:\n%s", count, failedRetentionDoc)
	}
	if count := strings.Count(failedRetentionDoc, "48h"); count != 1 {
		t.Fatalf("two-token --failed-retention value produced %d mentions, want exactly 1:\n%s", count, failedRetentionDoc)
	}

	// needs-human-retention: the values-derived flag must not ride behind the
	// operator's two-token override.
	needsHumanRetention := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "retention.needsHuman=240h",
		"--set", "controllers.main.containers.main.args={--needs-human-retention,120h}",
	)
	if strings.Contains(needsHumanRetention, "--needs-human-retention=240h") {
		t.Fatal("two-token --needs-human-retention arg did not win over the retention.needsHuman value")
	}
	needsHumanRetentionDoc := findDocument(t, needsHumanRetention, "kind: Deployment", "name: courier")
	if count := strings.Count(needsHumanRetentionDoc, "--needs-human-retention"); count != 1 {
		t.Fatalf("two-token --needs-human-retention produced %d mentions, want exactly 1:\n%s", count, needsHumanRetentionDoc)
	}
	if count := strings.Count(needsHumanRetentionDoc, "120h"); count != 1 {
		t.Fatalf("two-token --needs-human-retention value produced %d mentions, want exactly 1:\n%s", count, needsHumanRetentionDoc)
	}

	// terminal-audit-keep: a chart-appended --terminal-audit-keep=9 behind the
	// operator's two-token override would make the flag-name count 2.
	terminalAuditKeep := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "retention.auditKeep=9",
		"--set-string", "controllers.main.containers.main.args={--terminal-audit-keep,5}",
	)
	if strings.Contains(terminalAuditKeep, "--terminal-audit-keep=9") {
		t.Fatal("two-token --terminal-audit-keep arg did not win over the retention.auditKeep value")
	}
	terminalAuditKeepDoc := findDocument(t, terminalAuditKeep, "kind: Deployment", "name: courier")
	if count := strings.Count(terminalAuditKeepDoc, "--terminal-audit-keep"); count != 1 {
		t.Fatalf("two-token --terminal-audit-keep produced %d mentions, want exactly 1:\n%s", count, terminalAuditKeepDoc)
	}
	// Pin the token adjacent to the flag in the parsed argv instead of
	// counting the literal, whose YAML spelling a numeric value may change.
	if !nextArgTokenIs(managerContainerArgs(t, terminalAuditKeep), "--terminal-audit-keep", "5") {
		t.Fatalf("two-token --terminal-audit-keep value token 5 does not follow the flag:\n%s", terminalAuditKeepDoc)
	}

	// leader-election-id: same rule for the ownership value.
	leaderElection := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "ownership.leaderElectionID=chart-id",
		"--set", "controllers.main.containers.main.args={--leader-election-id,user-id}",
	)
	if strings.Contains(leaderElection, "chart-id") {
		t.Fatal("two-token --leader-election-id arg did not win over the ownership.leaderElectionID value")
	}
	if !strings.Contains(leaderElection, "user-id") {
		t.Fatal("two-token --leader-election-id value missing from output")
	}

	// Manager file flags: an explicit --bootstrap-lane-profiles-file arg
	// suppresses the whole ConfigMap + mount + flag injection.
	valuesFile := filepath.Join(chartDir, "values-lanes.yaml")
	values := `laneProfiles:
  bootstrap:
    runtimeImage: ghcr.io/misospace/courier-go:0.1.0
    concurrency: 2
    roles:
      coordinator: litellm/qwen3.8-27b
`
	if err := os.WriteFile(valuesFile, []byte(values), 0o600); err != nil {
		t.Fatalf("write lane values: %v", err)
	}
	lanes := runHelm(t, chartDir, "template", "courier", ".",
		"--values", "values-lanes.yaml",
		"--set", "controllers.main.containers.main.args={--bootstrap-lane-profiles-file,/custom/profiles.yaml}",
	)
	if !strings.Contains(lanes, "/custom/profiles.yaml") {
		t.Fatal("two-token --bootstrap-lane-profiles-file arg missing from output")
	}
	if strings.Contains(lanes, "/etc/courier/lane-profiles/profiles.yaml") {
		t.Fatal("two-token --bootstrap-lane-profiles-file arg did not win over the chart-injected path")
	}
	if strings.Contains(lanes, "courier-bootstrap-lane-profiles") {
		t.Fatal("explicit --bootstrap-lane-profiles-file arg still rendered the chart ConfigMap")
	}

	// cron-schedules-file: an explicit two-token arg suppresses the whole
	// ConfigMap + mount + flag injection while the poll interval survives.
	cron := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "cron.schedules.nightly.repo=misospace/courier",
		"--set", "cron.schedules.nightly.issue=15",
		"--set", "cron.schedules.nightly.lane=frontier",
		"--set", "cron.schedules.nightly.schedule=* * * * *",
		"--set", "cron.pollInterval=45s",
		"--set", "controllers.main.containers.main.args={--leader-elect,--cron-schedules-file,/custom/schedules.yaml}",
	)
	if !strings.Contains(cron, "/custom/schedules.yaml") {
		t.Fatal("two-token --cron-schedules-file arg missing from output")
	}
	cronDoc := findDocument(t, cron, "kind: Deployment", "name: courier")
	if count := strings.Count(cronDoc, "--cron-schedules-file"); count != 1 {
		t.Fatalf("two-token --cron-schedules-file produced %d mentions, want exactly 1:\n%s", count, cronDoc)
	}
	for _, unwanted := range []string{
		"courier-cron-schedules",
		"/etc/courier/cron-schedules",
		"--cron-schedules-file=/etc/courier/cron-schedules/schedules.yaml",
	} {
		if strings.Contains(cron, unwanted) {
			t.Fatalf("two-token --cron-schedules-file arg did not disable the cron transport: output contains %q:\n%s", unwanted, cron)
		}
	}
	if !strings.Contains(cronDoc, "--cron-poll-interval=45s") {
		t.Fatalf("cron poll interval lost under explicit-arg precedence:\n%s", cronDoc)
	}

	// skill-bundles-file: an explicit two-token arg suppresses the whole
	// ConfigMap + mount + flag injection.
	bundles := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "skillBundles.local.source=/etc/courier/skill-bundles/local",
		"--set", "controllers.main.containers.main.args={--leader-elect,--skill-bundles-file,/custom/bundles.yaml}",
	)
	if !strings.Contains(bundles, "/custom/bundles.yaml") {
		t.Fatal("two-token --skill-bundles-file arg missing from output")
	}
	bundlesDoc := findDocument(t, bundles, "kind: Deployment", "name: courier")
	if count := strings.Count(bundlesDoc, "--skill-bundles-file"); count != 1 {
		t.Fatalf("two-token --skill-bundles-file produced %d mentions, want exactly 1:\n%s", count, bundlesDoc)
	}
	for _, unwanted := range []string{
		"courier-bootstrap-skill-bundles",
		"/etc/courier/skill-bundles-config",
	} {
		if strings.Contains(bundles, unwanted) {
			t.Fatalf("two-token --skill-bundles-file arg did not disable the skillBundles transport: output contains %q:\n%s", unwanted, bundles)
		}
	}

	// external-capacity-checks-file: an explicit two-token arg disables the
	// chart transport: no ConfigMap, no mount, no injected flag, no checksum.
	capacity := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "externalCapacity.enabled=true",
		"--set", "externalCapacity.checks[0].capacityID=minimax-pool",
		"--set", "externalCapacity.checks[0].provider=minimax",
		"--set", "externalCapacity.checks[0].credentialSecretName=courier-minimax",
		"--set", "externalCapacity.checks[0].credentialSecretKey=token",
		"--set", "controllers.main.containers.main.args={--leader-elect,--external-capacity-checks-file,/custom/checks.yaml}",
	)
	if !strings.Contains(capacity, "/custom/checks.yaml") {
		t.Fatal("two-token --external-capacity-checks-file arg missing from output")
	}
	capacityDoc := findDocument(t, capacity, "kind: Deployment", "name: courier")
	if count := strings.Count(capacityDoc, "--external-capacity-checks-file"); count != 1 {
		t.Fatalf("two-token --external-capacity-checks-file produced %d mentions, want exactly 1:\n%s", count, capacityDoc)
	}
	for _, unwanted := range []string{
		"courier-external-capacity-checks",
		"/etc/courier/external-capacity",
		"checksum/configMaps",
	} {
		if strings.Contains(capacity, unwanted) {
			t.Fatalf("two-token --external-capacity-checks-file arg did not disable the externalCapacity transport: output contains %q:\n%s", unwanted, capacity)
		}
	}
}

// findDocument returns the YAML document (a block of the multi-doc helm
// output separated by ---) that contains a line equal to kindLine and a
// line equal to nameLine.
func findDocument(t *testing.T, output, kindLine, nameLine string) string {
	t.Helper()
	for _, doc := range strings.Split(output, "\n---") {
		hasKind, hasName := false, false
		for _, line := range strings.Split(doc, "\n") {
			switch strings.TrimSpace(line) {
			case kindLine:
				hasKind = true
			case nameLine:
				hasName = true
			}
		}
		if hasKind && hasName {
			return doc
		}
	}
	t.Fatalf("no document with a line %q and a line %q", kindLine, nameLine)
	return ""
}

// nextArgTokenIs reports whether parsed args carry flag immediately followed
// by token. It pins a two-token value to its own flag instead of counting the
// literal anywhere in the document, and operates on the argv the binary
// parses rather than the YAML rendering of the args list.
func nextArgTokenIs(args []string, flag, token string) bool {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == flag {
			return args[i+1] == token
		}
	}
	return false
}

// missingDocuments returns every document (a block of the multi-doc helm
// output separated by ---) that contains a line equal to kindLine and a line
// equal to nameLine. It is the inverse of findDocument: an empty result is the
// expected outcome for an assertion that a resource must not be rendered.
func missingDocuments(output, kindLine, nameLine string) []string {
	var matches []string
	for _, doc := range strings.Split(output, "\n---") {
		hasKind, hasName := false, false
		for _, line := range strings.Split(doc, "\n") {
			switch strings.TrimSpace(line) {
			case kindLine:
				hasKind = true
			case nameLine:
				hasName = true
			}
		}
		if hasKind && hasName {
			matches = append(matches, doc)
		}
	}
	return matches
}

// deploymentPodSelector returns the "key: value" lines of the controller
// Deployment's spec.selector.matchLabels (its pod selector).
func deploymentPodSelector(t *testing.T, doc string) []string {
	t.Helper()
	return blockLines(t, doc, "matchLabels:", 0)
}

// sameLabelSet reports whether a and b hold the same label lines, regardless
// of order or duplication.
func sameLabelSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	counts := make(map[string]int, len(a))
	for _, label := range a {
		counts[label]++
	}
	for _, label := range b {
		counts[label]--
	}
	for _, n := range counts {
		if n != 0 {
			return false
		}
	}
	return true
}

// blockLines returns the "key: value" lines in the indented block that
// follows the first line equal to header at or after line fromLine.
func blockLines(t *testing.T, doc, header string, fromLine int) []string {
	t.Helper()
	lines := strings.Split(doc, "\n")
	start := -1
	for i := fromLine; i < len(lines); i++ {
		if strings.TrimSpace(lines[i]) == header {
			start = i
			break
		}
	}
	if start < 0 {
		t.Fatalf("header %q not found in document", header)
	}
	headerIndent := leadingSpaces(lines[start])
	var out []string
	for i := start + 1; i < len(lines); i++ {
		line := lines[i]
		if strings.TrimSpace(line) == "" {
			continue
		}
		if leadingSpaces(line) <= headerIndent {
			break
		}
		out = append(out, strings.TrimSpace(line))
	}
	return out
}

func leadingSpaces(line string) int {
	return len(line) - len(strings.TrimLeft(line, " "))
}

func TestChartRendersMultipleLaneBindings(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=normal",
		"--set", "dispatch.lanes[0].laneProfile=default",
		"--set", "dispatch.lanes[0].agentName=courier-local",
		"--set", "dispatch.lanes[1].queueLane=normal",
		"--set", "dispatch.lanes[1].laneProfile=cloud",
		"--set", "dispatch.lanes[1].agentName=courier-cloud",
	)
	for _, want := range []string{
		"--dispatch-lane-binding=normal:default:courier-local",
		"--dispatch-lane-binding=normal:cloud:courier-cloud",
		"DISPATCH_AGENT_TOKEN",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("multi-lane chart output is missing %q", want)
		}
	}
	for _, unwanted := range []string{
		"--dispatch-queue-lane=",
		"--dispatch-lane=",
	} {
		if strings.Contains(out, unwanted) {
			t.Fatalf("multi-lane chart output unexpectedly contains %q", unwanted)
		}
	}
}

// TestChartRendersDispatchFallbackQueueLanes pins the rendering of a lane
// binding's fallback queue lanes. A single implicit binding keeps the bare
// shorthand so its durable source identity does not change; explicit and
// multi-binding forms carry the resolved agent identity.
func TestChartRendersDispatchFallbackQueueLanes(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=frontier",
		"--set", "dispatch.lanes[0].laneProfile=frontier",
		"--set", "dispatch.lanes[0].fallbackQueueLanes[0]=local",
		"--set", "dispatch.lanes[0].fallbackQueueLanes[1]=remote",
	)
	for _, want := range []string{
		"--dispatch-queue-lane=frontier",
		"--dispatch-lane=frontier",
		"--dispatch-fallback-queue-lanes=local,remote",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("chart output is missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "--dispatch-lane-binding") {
		t.Fatalf("single implicit fallback binding unexpectedly uses lane-binding form:\n%s", out)
	}

	out = runHelm(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=frontier",
		"--set", "dispatch.lanes[0].laneProfile=frontier",
		"--set", "dispatch.lanes[1].queueLane=normal",
		"--set", "dispatch.lanes[1].laneProfile=default",
		"--set", "dispatch.lanes[1].fallbackQueueLanes[0]=local",
	)
	if !strings.Contains(out, "--dispatch-lane-binding=normal:default:example-agent-normal:local") {
		t.Fatalf("chart output is missing the derived-agent fallback binding arg:\n%s", out)
	}

	out = runHelm(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=frontier",
		"--set", "dispatch.lanes[0].laneProfile=frontier",
		"--set", "dispatch.lanes[0].agentName=courier-frontier",
		"--set", "dispatch.lanes[0].fallbackQueueLanes[0]=local",
	)
	if !strings.Contains(out, "--dispatch-lane-binding=frontier:frontier:courier-frontier:local") {
		t.Fatalf("chart output is missing the explicit-agent fallback binding arg:\n%s", out)
	}

	out = runHelm(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=frontier",
		"--set", "dispatch.lanes[0].laneProfile=frontier",
		"--set-string", "dispatch.lanes[0].fallbackQueueLanes[0]= local ",
	)
	if !strings.Contains(out, "--dispatch-fallback-queue-lanes=local") {
		t.Fatalf("chart output did not trim the fallback queue lane:\n%s", out)
	}
	if strings.Contains(out, "--dispatch-lane-binding") {
		t.Fatalf("single implicit fallback binding unexpectedly uses lane-binding form:\n%s", out)
	}
}

// TestChartRendersDispatchFallbackQueueLanesEmptyKeepsBindingForm pins that a
// binding without fallback queue lanes keeps the binding arg it always had:
// the fallback segment never appears on its own.
func TestChartRendersDispatchFallbackQueueLanesEmptyKeepsBindingForm(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=frontier",
		"--set", "dispatch.lanes[0].laneProfile=frontier",
		"--set", "dispatch.lanes[0].agentName=courier-frontier",
	)
	if !strings.Contains(out, "--dispatch-lane-binding=frontier:frontier:courier-frontier") {
		t.Fatalf("chart output is missing the plain binding arg:\n%s", out)
	}
	for _, unwanted := range []string{
		"--dispatch-lane-binding=frontier:frontier:courier-frontier:",
		"--dispatch-fallback-queue-lanes",
	} {
		if strings.Contains(out, unwanted) {
			t.Fatalf("chart output unexpectedly contains %q", unwanted)
		}
	}
}

// TestChartRendersDispatchShorthandFallbackQueueLanes pins the shorthand
// rendering: the fallback queue lanes of the single queue lane become their
// own manager arg, next to the queue lane and the LaneProfile.
func TestChartRendersDispatchShorthandFallbackQueueLanes(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.queueLane=frontier",
		"--set", "dispatch.laneProfile=frontier",
		"--set", "dispatch.fallbackQueueLanes[0]=local",
		"--set", "dispatch.fallbackQueueLanes[1]=remote",
	)
	for _, want := range []string{
		"--dispatch-queue-lane=frontier",
		"--dispatch-lane=frontier",
		"--dispatch-fallback-queue-lanes=local,remote",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("chart output is missing %q:\n%s", want, out)
		}
	}
}

// TestChartRejectsInvalidDispatchFallbackQueueLanes pins the refusals: a
// blank fallback lane, a repeated fallback lane, a fallback lane that repeats
// the queue lane it follows, and a fallback lane on a dedicated rebase
// executor all fail the render instead of reaching the manager.
func TestChartRejectsInvalidDispatchFallbackQueueLanes(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	base := []string{
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
	}
	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "blank fallback lane rejected",
			args:    []string{"--set", "dispatch.lanes[0].queueLane=frontier", "--set", "dispatch.lanes[0].laneProfile=frontier", "--set", "dispatch.lanes[0].fallbackQueueLanes[0]="},
			wantErr: "must not name a blank queue lane",
		},
		{
			name:    "whitespace fallback lane rejected",
			args:    []string{"--set", "dispatch.lanes[0].queueLane=frontier", "--set", "dispatch.lanes[0].laneProfile=frontier", "--set-string", "dispatch.lanes[0].fallbackQueueLanes[0]=   "},
			wantErr: "must not name a blank queue lane",
		},
		{
			name:    "repeated fallback lane rejected",
			args:    []string{"--set", "dispatch.lanes[0].queueLane=frontier", "--set", "dispatch.lanes[0].laneProfile=frontier", "--set", "dispatch.lanes[0].fallbackQueueLanes[0]=local", "--set", "dispatch.lanes[0].fallbackQueueLanes[1]=local"},
			wantErr: "duplicate fallback queue lane",
		},
		{
			name:    "fallback lane repeating the queue lane rejected",
			args:    []string{"--set", "dispatch.lanes[0].queueLane=frontier", "--set", "dispatch.lanes[0].laneProfile=frontier", "--set", "dispatch.lanes[0].fallbackQueueLanes[0]=frontier"},
			wantErr: "repeats the queueLane of its dispatch.lanes entry",
		},
		{
			name:    "fallback lane on a rebase executor rejected",
			args:    []string{"--set", "dispatch.lanes[0].queueLane=rebase-lane", "--set", "dispatch.lanes[0].laneProfile=rebase", "--set", "dispatch.lanes[0].agentName=courier-rebase", "--set", "dispatch.lanes[0].rebaseExecutor=true", "--set", "dispatch.lanes[0].fallbackQueueLanes[0]=local"},
			wantErr: "cannot declare fallbackQueueLanes",
		},
		{
			name:    "blank shorthand fallback lane rejected",
			args:    []string{"--set", "dispatch.queueLane=frontier", "--set", "dispatch.laneProfile=frontier", "--set", "dispatch.fallbackQueueLanes[0]="},
			wantErr: "must not name a blank queue lane",
		},
		{
			name:    "repeated shorthand fallback lane rejected",
			args:    []string{"--set", "dispatch.queueLane=frontier", "--set", "dispatch.laneProfile=frontier", "--set", "dispatch.fallbackQueueLanes[0]=local", "--set", "dispatch.fallbackQueueLanes[1]=local"},
			wantErr: "duplicate fallback queue lane",
		},
		{
			name:    "shorthand fallback lane repeating the queue lane rejected",
			args:    []string{"--set", "dispatch.queueLane=frontier", "--set", "dispatch.laneProfile=frontier", "--set", "dispatch.fallbackQueueLanes[0]=frontier"},
			wantErr: "repeats dispatch.queueLane",
		},
		{
			name:    "shorthand fallback lanes with lane bindings rejected",
			args:    []string{"--set", "dispatch.lanes[0].queueLane=frontier", "--set", "dispatch.lanes[0].laneProfile=frontier", "--set", "dispatch.fallbackQueueLanes[0]=local"},
			wantErr: "cannot be combined with dispatch.lanes",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			out, err := runHelmOutput(t, chartDir, append(append([]string{"template", "courier", "."}, base...), test.args...)...)
			if err == nil {
				t.Fatalf("expected helm template to fail, but it succeeded:\n%s", out)
			}
			if !strings.Contains(out, test.wantErr) {
				t.Fatalf("helm template failed without the expected message %q:\n%s", test.wantErr, out)
			}
		})
	}
}

func TestChartRejectsAmbiguousDispatchLaneValues(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.queueLane=queue-x",
		"--set", "dispatch.lanes[0].queueLane=normal",
		"--set", "dispatch.lanes[0].laneProfile=default",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "cannot be combined") {
		t.Fatalf("helm template failed without the expected message:\n%s", out)
	}
}

func TestChartRejectsDuplicateDispatchAgentIdentity(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=normal",
		"--set", "dispatch.lanes[0].laneProfile=default",
		"--set", "dispatch.lanes[0].agentName=worker",
		"--set", "dispatch.lanes[1].queueLane=normal",
		"--set", "dispatch.lanes[1].laneProfile=escalation",
		"--set", "dispatch.lanes[1].agentName=worker",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail for duplicate agentName, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "duplicate agentName") {
		t.Fatalf("helm template failed without the expected duplicate agentName message:\n%s", out)
	}

	out, err = runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=normal",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail for an incomplete lane binding, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "requires queueLane and laneProfile") {
		t.Fatalf("helm template failed without the expected message:\n%s", out)
	}
}

func TestChartRendersRebaseExecutorBinding(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=normal",
		"--set", "dispatch.lanes[0].laneProfile=default",
		"--set", "dispatch.lanes[0].agentName=courier-local",
		"--set", "dispatch.lanes[1].queueLane=rebase-lane",
		"--set", "dispatch.lanes[1].laneProfile=courier-rebase",
		"--set", "dispatch.lanes[1].agentName=courier-rebase",
		"--set", "dispatch.lanes[1].rebaseExecutor=true",
	)
	for _, want := range []string{
		"--dispatch-lane-binding=normal:default:courier-local",
		"--dispatch-lane-binding=rebase-lane:courier-rebase:courier-rebase",
		"--dispatch-rebase-executor=courier-rebase",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("rebase-executor chart output is missing %q", want)
		}
	}
	if strings.Contains(out, "--dispatch-rebase-executor=courier-local") {
		t.Fatal("rebase-executor chart output names a binding that is not the rebase executor")
	}
}

func TestChartRejectsRebaseExecutorWithoutAgentName(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=rebase-lane",
		"--set", "dispatch.lanes[0].laneProfile=courier-rebase",
		"--set", "dispatch.lanes[0].rebaseExecutor=true",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail for a rebase executor without an agentName, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "rebaseExecutor true requires an explicit agentName") {
		t.Fatalf("helm template failed without the expected rebaseExecutor message:\n%s", out)
	}
}

func TestChartRejectsRebaseExecutorWithOperatorSuppliedLaneBindings(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=rebase-lane",
		"--set", "dispatch.lanes[0].laneProfile=courier-rebase",
		"--set", "dispatch.lanes[0].agentName=courier-rebase",
		"--set", "dispatch.lanes[0].rebaseExecutor=true",
		"--set-string", "controllers.main.containers.main.args[0]=--dispatch-lane-binding=other-lane:other-profile:other-agent",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail for a rebase executor with operator-supplied lane bindings, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "rebaseExecutor cannot be combined with operator-supplied --dispatch-lane-binding args") {
		t.Fatalf("helm template failed without the expected rebaseExecutor message:\n%s", out)
	}
}

func TestChartOperatorSuppliedRebaseExecutorWins(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=rebase-lane",
		"--set", "dispatch.lanes[0].laneProfile=courier-rebase",
		"--set", "dispatch.lanes[0].agentName=courier-rebase",
		"--set", "dispatch.lanes[0].rebaseExecutor=true",
		"--set-string", "controllers.main.containers.main.args[0]=--dispatch-rebase-executor=courier-other",
	)
	if !strings.Contains(out, "--dispatch-rebase-executor=courier-other") {
		t.Fatalf("chart output is missing the operator-supplied rebase executor")
	}
	if strings.Contains(out, "--dispatch-rebase-executor=courier-rebase") {
		t.Fatal("chart output renders a values-derived rebase executor next to an operator-supplied one")
	}
}

func TestChartRejectsRebaseExecutorWithoutDispatchEnabled(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=false",
		"--set", "dispatch.lanes[0].queueLane=rebase-lane",
		"--set", "dispatch.lanes[0].laneProfile=courier-rebase",
		"--set", "dispatch.lanes[0].agentName=courier-rebase",
		"--set", "dispatch.lanes[0].rebaseExecutor=true",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail for a rebase executor without Dispatch, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "rebaseExecutor requires dispatch.enabled") {
		t.Fatalf("helm template failed without the expected rebaseExecutor message:\n%s", out)
	}
}

func TestChartRendersRebaseCapableBinding(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=normal",
		"--set", "dispatch.lanes[0].laneProfile=default",
		"--set", "dispatch.lanes[0].agentName=courier-local",
		"--set", "dispatch.lanes[1].queueLane=normal",
		"--set", "dispatch.lanes[1].laneProfile=courier-escalation",
		"--set", "dispatch.lanes[1].agentName=courier-escalation",
		"--set", "dispatch.lanes[1].rebaseCapable=true",
	)
	for _, want := range []string{
		"--dispatch-lane-binding=normal:default:courier-local",
		"--dispatch-lane-binding=normal:courier-escalation:courier-escalation",
		"--dispatch-rebase-capable=courier-escalation",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("rebase-capable chart output is missing %q", want)
		}
	}
	if strings.Contains(out, "--dispatch-rebase-executor") {
		t.Fatal("rebase-capable chart output renders a rebase executor")
	}
	if strings.Contains(out, "--dispatch-rebase-capable=courier-local") {
		t.Fatal("rebase-capable chart output names a binding that is not rebase capable")
	}
}

func TestChartOperatorSuppliedRebaseCapableWins(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=normal",
		"--set", "dispatch.lanes[0].laneProfile=courier-escalation",
		"--set", "dispatch.lanes[0].agentName=courier-escalation",
		"--set", "dispatch.lanes[0].rebaseCapable=true",
		"--set-string", "controllers.main.containers.main.args[0]=--dispatch-rebase-capable=courier-other",
	)
	if !strings.Contains(out, "--dispatch-rebase-capable=courier-other") {
		t.Fatalf("chart output is missing the operator-supplied rebase-capable binding")
	}
	if strings.Contains(out, "--dispatch-rebase-capable=courier-escalation") {
		t.Fatal("chart output renders a values-derived rebase-capable binding next to an operator-supplied one")
	}
}

func TestChartRejectsRebaseCapableWithoutAgentName(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=normal",
		"--set", "dispatch.lanes[0].laneProfile=default",
		"--set", "dispatch.lanes[0].rebaseCapable=true",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail for a rebase-capable binding without an agentName, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "rebaseCapable true requires an explicit agentName") {
		t.Fatalf("helm template failed without the expected rebaseCapable message:\n%s", out)
	}
}

func TestChartRejectsRebaseCapableWithRebaseExecutor(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=rebase-lane",
		"--set", "dispatch.lanes[0].laneProfile=courier-rebase",
		"--set", "dispatch.lanes[0].agentName=courier-rebase",
		"--set", "dispatch.lanes[0].rebaseExecutor=true",
		"--set", "dispatch.lanes[0].rebaseCapable=true",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail for a binding set both rebaseExecutor and rebaseCapable, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "cannot set both rebaseExecutor and rebaseCapable") {
		t.Fatalf("helm template failed without the expected rebaseCapable message:\n%s", out)
	}
}

func TestChartRejectsRebaseCapableWithOperatorSuppliedLaneBindings(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "dispatch.lanes[0].queueLane=normal",
		"--set", "dispatch.lanes[0].laneProfile=default",
		"--set", "dispatch.lanes[0].agentName=courier-local",
		"--set", "dispatch.lanes[0].rebaseCapable=true",
		"--set-string", "controllers.main.containers.main.args[0]=--dispatch-lane-binding=other-lane:other-profile:other-agent",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail for a rebase-capable binding with operator-supplied lane bindings, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "rebaseCapable cannot be combined with operator-supplied --dispatch-lane-binding args") {
		t.Fatalf("helm template failed without the expected rebaseCapable message:\n%s", out)
	}
}

func TestChartRejectsRebaseCapableWithoutDispatchEnabled(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "dispatch.enabled=false",
		"--set", "dispatch.lanes[0].queueLane=normal",
		"--set", "dispatch.lanes[0].laneProfile=default",
		"--set", "dispatch.lanes[0].agentName=courier-local",
		"--set", "dispatch.lanes[0].rebaseCapable=true",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail for a rebase-capable binding without Dispatch, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "rebaseCapable requires dispatch.enabled") {
		t.Fatalf("helm template failed without the expected rebaseCapable message:\n%s", out)
	}
}

func TestChartRendersSecureTopologyConfiguration(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	enabled := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
		"--set", "secure.dependencyCacheService=cache-system/go-cache",
		"--set", "secure.modelGateway.url=http://litellm:4000/v1",
		"--set", "secure.modelGateway.keySecret=gateway-key",
		"--set", "secure.modelGateway.cidr=10.10.0.0/32",
		"--set", "secure.modelGateway.port=4000",
	)
	for _, want := range []string{
		"--secure-mode=true",
		"--forge-providers-file=/etc/courier/forge-providers.json",
		"--run-namespace=courier-runs",
		"--dependency-cache-service=cache-system/go-cache",
		"--model-gateway-url=http://litellm:4000/v1",
		"--model-gateway-key-secret=gateway-key",
		"--model-gateway-cidr=10.10.0.0/32",
		"--model-gateway-port=4000",
		"--probe-image=" + chartProbeImage(t),
		"name: courier-forge-providers",
		"courier-broker-tokenreview",
		"mountPath: /etc/courier",
	} {
		if !strings.Contains(enabled, want) {
			t.Fatalf("secure-enabled chart output is missing %q", want)
		}
	}
	if !strings.Contains(enabled, "\"serves\": [") && !strings.Contains(enabled, "\"serves\":") {
		t.Fatalf("providers ConfigMap does not carry the serves patterns")
	}

	disabled := runHelm(t, chartDir, "template", "courier", ".")
	for _, unwanted := range []string{
		"--secure-mode",
		"--forge-providers-file",
		"--run-namespace",
		"courier-forge-providers",
		"courier-broker-tokenreview",
	} {
		if strings.Contains(disabled, unwanted) {
			t.Fatalf("secure-disabled chart output unexpectedly contains %q", unwanted)
		}
	}
}

// secureRenderArgs returns the helm template arguments that render a secure
// release, extended with the caller's own --set arguments.
func secureRenderArgs(extra ...string) []string {
	args := []string{"template", "courier", ".",
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
	}
	return append(args, extra...)
}

// modelGatewayPolicyArgs returns the --set arguments that configure the
// model-gateway egress NetworkPolicy's destination.
func modelGatewayPolicyArgs() []string {
	return []string{
		"--set", "secure.modelGateway.networkPolicy.namespace=courier-native",
		"--set", "secure.modelGateway.networkPolicy.podSelector.app=courier-native-model-gateway",
		"--set", "secure.modelGateway.networkPolicy.port=4000",
	}
}

// TestChartRendersCompletionAdvisory pins the #935 chart contract: the
// advisory independent completion check is deployment configuration that
// renders into the manager args only when configured, in the harness's mode
// vocabulary, and a half-configured block fails the render instead of
// reaching a manager that would park runs.
func TestChartRendersCompletionAdvisory(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	for _, mode := range []string{"observe", "act"} {
		args := secureRenderArgs(
			"--set", "secure.modelGateway.url=http://litellm:4000/v1",
			"--set", "secure.completionAdvisory.mode="+mode,
			"--set", "secure.completionAdvisory.model=judge-model",
		)
		out := runHelm(t, chartDir, args...)
		if !strings.Contains(out, "--completion-advisory-mode="+mode) {
			t.Fatalf("mode %q: chart output is missing the advisory mode flag:\n%s", mode, out)
		}
		if !strings.Contains(out, "--completion-advisory-model=judge-model") {
			t.Fatalf("mode %q: chart output is missing the advisory model flag:\n%s", mode, out)
		}
	}

	// The disabled baseline renders no advisory flags at all.
	baseline := runHelm(t, chartDir, secureRenderArgs()...)
	for _, unwanted := range []string{"--completion-advisory-mode", "--completion-advisory-model"} {
		if strings.Contains(baseline, unwanted) {
			t.Fatalf("baseline chart output unexpectedly contains %q", unwanted)
		}
	}

	// The advisory is secure-mode configuration: a configured block on a
	// non-secure install stays inert, like every other secure.* block,
	// instead of rendering args whose manager exits at startup without
	// --secure-mode.
	inert := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "secure.completionAdvisory.mode=observe",
		"--set", "secure.completionAdvisory.model=judge-model",
	)
	for _, unwanted := range []string{"--completion-advisory-mode", "--completion-advisory-model"} {
		if strings.Contains(inert, unwanted) {
			t.Fatalf("non-secure chart output unexpectedly contains %q", unwanted)
		}
	}

	rejects := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "observe without a decision model",
			args: secureRenderArgs(
				"--set", "secure.modelGateway.url=http://litellm:4000/v1",
				"--set", "secure.completionAdvisory.mode=observe",
			),
			want: "requires secure.completionAdvisory.model",
		},
		{
			name: "act without a gateway",
			args: secureRenderArgs(
				"--set", "secure.completionAdvisory.mode=act",
				"--set", "secure.completionAdvisory.model=judge-model",
			),
			want: "requires secure.modelGateway.url",
		},
		{
			name: "off with a decision model",
			args: secureRenderArgs(
				"--set", "secure.completionAdvisory.mode=off",
				"--set", "secure.completionAdvisory.model=judge-model",
			),
			want: "the disabled baseline carries no decision model",
		},
		{
			name: "unknown mode",
			args: secureRenderArgs(
				"--set", "secure.modelGateway.url=http://litellm:4000/v1",
				"--set", "secure.completionAdvisory.mode=shadow",
				"--set", "secure.completionAdvisory.model=judge-model",
			),
			want: "not a valid completion-advisory mode",
		},
	}
	for _, reject := range rejects {
		t.Run(reject.name, func(t *testing.T) {
			out, err := runHelmOutput(t, chartDir, reject.args...)
			if err == nil {
				t.Fatalf("expected helm template to fail for %s, but it succeeded:\n%s", reject.name, out)
			}
			if !strings.Contains(out, reject.want) {
				t.Fatalf("helm template failed without the expected message for %s:\n%s", reject.name, out)
			}
		})
	}
}

func TestChartRendersLibDocs(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out := runHelm(t, chartDir, secureRenderArgs(
		"--set", "secure.libdocs.url=https://context7.com/api/v2",
		"--set", "secure.libdocs.source=Context7",
		"--set", "secure.libdocs.keySecret=courier-system/libdocs-key",
		"--set", "secure.libdocs.keySecretKey=key",
	)...)
	for _, want := range []string{
		"--libdocs-url=https://context7.com/api/v2",
		"--libdocs-source=Context7",
		"--libdocs-key-secret=courier-system/libdocs-key",
		"--libdocs-key-name=key",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("chart output is missing %q:\n%s", want, out)
		}
	}
	baseline := runHelm(t, chartDir, secureRenderArgs()...)
	for _, unwanted := range []string{"--libdocs-url", "--libdocs-source", "--libdocs-key-secret", "--libdocs-key-name"} {
		if strings.Contains(baseline, unwanted) {
			t.Fatalf("baseline chart output unexpectedly contains %q", unwanted)
		}
	}
}

// renderedNetworkPolicy is the subset of a rendered NetworkPolicy the
// model-gateway policy tests assert on.
type renderedNetworkPolicy struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Metadata   struct {
		Name      string            `json:"name"`
		Namespace string            `json:"namespace"`
		Labels    map[string]string `json:"labels"`
	} `json:"metadata"`
	Spec struct {
		PodSelector struct {
			MatchLabels map[string]string `json:"matchLabels"`
		} `json:"podSelector"`
		PolicyTypes []string `json:"policyTypes"`
		Egress      []struct {
			To []struct {
				NamespaceSelector *struct {
					MatchLabels map[string]string `json:"matchLabels"`
				} `json:"namespaceSelector"`
				PodSelector *struct {
					MatchLabels map[string]string `json:"matchLabels"`
				} `json:"podSelector"`
			} `json:"to"`
			Ports []struct {
				Protocol string `json:"protocol"`
				Port     int    `json:"port"`
			} `json:"ports"`
		} `json:"egress"`
	} `json:"spec"`
}

// parseRenderedNetworkPolicy parses a rendered NetworkPolicy document. It
// also returns the document's generic form, so a test can assert on the
// presence or absence of a key and not only on its parsed value.
func parseRenderedNetworkPolicy(t *testing.T, doc string) (renderedNetworkPolicy, map[string]any) {
	t.Helper()
	var policy renderedNetworkPolicy
	if err := yaml.Unmarshal([]byte(doc), &policy); err != nil {
		t.Fatalf("parse rendered NetworkPolicy: %v\n%s", err, doc)
	}
	var generic map[string]any
	if err := yaml.Unmarshal([]byte(doc), &generic); err != nil {
		t.Fatalf("parse rendered NetworkPolicy: %v\n%s", err, doc)
	}
	return policy, generic
}

// selectorSelects reports whether a pod carrying the given labels is selected
// by the given label selector.
func selectorSelects(selector, labels map[string]string) bool {
	for key, value := range selector {
		if labels[key] != value {
			return false
		}
	}
	return true
}

// writeNetworkPolicySelectorValues writes a values file that configures the
// model-gateway NetworkPolicy's pod selector. It exists for the selector
// cases --set cannot express, such as a key or a value with a space.
func writeNetworkPolicySelectorValues(t *testing.T, chartDir, name, selector string) {
	t.Helper()
	values := `secure:
  enabled: true
  runNamespace: courier-runs
  providers:
    - name: github
      type: github
      endpoint: https://api.github.com/
      serves:
        - misospace/*
      credentials:
        forge-api:
          secretName: forge-creds
          key: token
  modelGateway:
    networkPolicy:
      namespace: courier-native
      podSelector:
` + selector + `      port: 4000
`
	if err := os.WriteFile(filepath.Join(chartDir, name), []byte(values), 0o600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

// TestDefaultChartRenderCreatesNoNetworkPolicies keeps chart-owned deployment
// policies opt-in behind explicit values; per-run secure isolation is
// operator-owned, mandatory in secure mode, and never a chart resource. The
// secure case carries its own arguments so a later change to the shared
// secureRenderArgs helper cannot silently redefine what it guards.
func TestDefaultChartRenderCreatesNoNetworkPolicies(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	secureOnly := []string{
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
	}
	for _, testCase := range []struct {
		name string
		args []string
	}{
		{name: "default"},
		{name: "cache without secure mode", args: []string{"--set", "secure.dependencyCache.enabled=true"}},
		{name: "secure mode without chart policy", args: secureOnly},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			// One constant drives the release name, the values-level
			// fullnameOverride that pins the controller Deployment's name,
			// and the guard below: the library's fullname derivation may
			// change between common-chart releases, so the Deployment check
			// must depend on the pinned override instead — the only way it
			// can fail is a render that genuinely lost the controller
			// Deployment.
			const releaseName = "courier"
			output := runHelm(t, chartDir, append([]string{
				"template", releaseName, ".",
				"--set", "fullnameOverride=" + releaseName,
			}, testCase.args...)...)
			// A render that lost the controller Deployment guards nothing,
			// even if another chart Deployment (e.g. the dependency cache's)
			// survived; pin the guard to the controller Deployment by name.
			var controllerDeployment bool
			for _, doc := range strings.Split(output, "\n---") {
				var header struct {
					Kind     string `json:"kind"`
					Metadata struct {
						Name string `json:"name"`
					} `json:"metadata"`
				}
				if err := yaml.Unmarshal([]byte(doc), &header); err != nil {
					t.Fatalf("parse rendered document header: %v\n%s", err, doc)
				}
				if header.Kind == "NetworkPolicy" {
					t.Fatalf("render unexpectedly contains a NetworkPolicy document:\n%s", doc)
				}
				if header.Kind == "Deployment" && header.Metadata.Name == releaseName {
					controllerDeployment = true
				}
			}
			if !controllerDeployment {
				t.Fatal("render produced no controller Deployment, so the zero-policy assertion guards nothing")
			}
		})
	}
}

// TestChartRendersModelGatewayNetworkPolicy covers #763: the chart owns the
// deployment-level model-gateway egress policy, renders it into the run
// namespace, and shapes it exactly like the policy that replaces the
// deployment's hand-authored copy. The shape, the drift guard, and the
// unconfigured render share one chart copy and one dependency build.
func TestChartRendersModelGatewayNetworkPolicy(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// The chart hardcodes the operator's coordinator label keys; the guard
	// below checks that they stay the ones the operator stamps.
	wantSource := map[string]string{
		"courier.misospace.dev/component": "coordinator",
		"app.kubernetes.io/component":     "coordinator",
	}

	out := runHelm(t, chartDir, secureRenderArgs(modelGatewayPolicyArgs()...)...)
	doc := findDocument(t, out, "kind: NetworkPolicy", "name: courier-model-gateway-egress")
	policy, generic := parseRenderedNetworkPolicy(t, doc)

	t.Run("policy shape", func(t *testing.T) {
		if policy.APIVersion != "networking.k8s.io/v1" || policy.Kind != "NetworkPolicy" {
			t.Fatalf("rendered policy is %s/%s, want networking.k8s.io/v1/NetworkPolicy", policy.APIVersion, policy.Kind)
		}
		if policy.Metadata.Name != "courier-model-gateway-egress" {
			t.Fatalf("rendered policy name = %q", policy.Metadata.Name)
		}
		// The policy lives in the run namespace, where the operator creates
		// the run's control pods, and not in the release namespace.
		if policy.Metadata.Namespace != "courier-runs" {
			t.Fatalf("rendered policy namespace = %q, want the run namespace", policy.Metadata.Namespace)
		}
		if policy.Metadata.Labels["app.kubernetes.io/managed-by"] != "courier" {
			t.Fatalf("rendered policy labels = %v", policy.Metadata.Labels)
		}
		if !reflect.DeepEqual(policy.Spec.PolicyTypes, []string{"Egress"}) {
			t.Fatalf("rendered policy types = %v, want [Egress]", policy.Spec.PolicyTypes)
		}
		spec, _ := generic["spec"].(map[string]any)
		if _, ok := spec["ingress"]; ok {
			t.Fatal("the rendered policy must not carry an ingress rule: it grants egress only")
		}
		if !reflect.DeepEqual(policy.Spec.PodSelector.MatchLabels, wantSource) {
			t.Fatalf("rendered source selector = %v, want %v", policy.Spec.PodSelector.MatchLabels, wantSource)
		}
		if len(policy.Spec.Egress) != 1 {
			t.Fatalf("rendered policy carries %d egress rules, want 1", len(policy.Spec.Egress))
		}
		rule := policy.Spec.Egress[0]
		if len(rule.To) != 1 {
			t.Fatalf("rendered egress rule carries %d peers, want 1", len(rule.To))
		}
		peer := rule.To[0]
		if peer.NamespaceSelector == nil || peer.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != "courier-native" {
			t.Fatalf("rendered egress peer namespace selector = %+v", peer.NamespaceSelector)
		}
		wantPeer := map[string]string{"app": "courier-native-model-gateway"}
		if peer.PodSelector == nil || !reflect.DeepEqual(peer.PodSelector.MatchLabels, wantPeer) {
			t.Fatalf("rendered egress peer pod selector = %+v, want %v", peer.PodSelector, wantPeer)
		}
		if len(rule.Ports) != 1 {
			t.Fatalf("rendered egress rule carries %d ports, want 1", len(rule.Ports))
		}
		if rule.Ports[0].Protocol != "TCP" || rule.Ports[0].Port != 4000 {
			t.Fatalf("rendered egress port = %+v, want TCP/4000", rule.Ports[0])
		}
	})

	t.Run("source selector drift guard", func(t *testing.T) {
		source := policy.Spec.PodSelector.MatchLabels

		// The rendered selector must carry exactly the chart's hardcoded
		// coordinator keys: a dropped or an added key is the drift this
		// guard exists for.
		if !reflect.DeepEqual(source, wantSource) {
			t.Fatalf("rendered source selector = %v, want exactly %v", source, wantSource)
		}
		if len(source) == 0 {
			t.Fatal("the rendered source selector is empty: it would select every pod in the run namespace")
		}

		// Every label the chart selects on must be stamped on a coordinator
		// pod with the same value.
		coordinator := topology.Labels("drift-check", topology.ComponentCoordinator)
		for key, value := range source {
			stamped, ok := coordinator[key]
			if !ok {
				t.Fatalf("the chart's source selector carries %q, which the operator never stamps on a coordinator pod", key)
			}
			if stamped != value {
				t.Fatalf("the chart's source selector carries %s=%q, the operator stamps %q", key, value, stamped)
			}
		}

		// The selector must never match a worker or a broker pod.
		for _, component := range []string{topology.ComponentWorker, topology.ComponentBroker} {
			if selectorSelects(source, topology.Labels("drift-check", component)) {
				t.Fatalf("the chart's source selector selects %s pods", component)
			}
		}

		// Nor a probe pod: a probe carries the component label of the
		// workload whose policy it exercises.
		run := &courier.CoderRun{ObjectMeta: metav1.ObjectMeta{Name: "drift-check", Namespace: "courier-runs"}}
		if selectorSelects(source, topology.ProbePod(run, "node-a", "busybox:1.38", "").Labels) {
			t.Fatal("the chart's source selector selects the worker's probe pod")
		}
		if selectorSelects(source, topology.BrokerProbePod(run, "node-a", "busybox:1.38", "").Labels) {
			t.Fatal("the chart's source selector selects the broker's probe pod")
		}

		// The per-run label cannot be encoded in a static chart template: its
		// value is per run, so a selector carrying it would select nothing.
		if _, ok := source[topology.LabelRun]; ok {
			t.Fatalf("the chart's source selector must not carry the per-run label %q", topology.LabelRun)
		}
	})

	t.Run("numeric pod selector value renders as a string", func(t *testing.T) {
		rendered := runHelm(t, chartDir, secureRenderArgs(append(modelGatewayPolicyArgs(),
			"--set", "secure.modelGateway.networkPolicy.podSelector.portnum=4000")...)...)
		document := findDocument(t, rendered, "kind: NetworkPolicy", "name: courier-model-gateway-egress")
		if !strings.Contains(document, `portnum: "4000"`) {
			t.Fatalf("a numeric pod selector value must render as a quoted string:\n%s", document)
		}
	})

	t.Run("no policy without the block", func(t *testing.T) {
		secure := runHelm(t, chartDir, secureRenderArgs()...)
		if strings.Contains(secure, "kind: NetworkPolicy") {
			t.Fatal("a secure render without the networkPolicy block must render no NetworkPolicy")
		}
		legacy := runHelm(t, chartDir, "template", "courier", ".")
		if strings.Contains(legacy, "kind: NetworkPolicy") {
			t.Fatal("a legacy render must render no NetworkPolicy")
		}
	})
}

// TestChartRejectsPartialModelGatewayNetworkPolicy covers the render-time
// guard: a half-configured block fails the render naming the missing field,
// so the misconfiguration surfaces at helm template/upgrade time instead of
// as a blackholed model path at run time.
func TestChartRejectsPartialModelGatewayNetworkPolicy(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	cases := []struct {
		name  string
		extra []string
		want  string
	}{
		{
			name:  "namespace only",
			extra: []string{"--set", "secure.modelGateway.networkPolicy.namespace=courier-native"},
			want:  "secure.modelGateway.networkPolicy.podSelector is required when the block is configured",
		},
		{
			name:  "pod selector only",
			extra: []string{"--set", "secure.modelGateway.networkPolicy.podSelector.app=gateway"},
			want:  "secure.modelGateway.networkPolicy.namespace is required when the block is configured",
		},
		{
			name:  "port only",
			extra: []string{"--set", "secure.modelGateway.networkPolicy.port=4000"},
			want:  "secure.modelGateway.networkPolicy.namespace is required when the block is configured",
		},
		{
			name: "namespace is not a DNS-1123 label",
			extra: []string{
				"--set", "secure.modelGateway.networkPolicy.namespace=Bad_Namespace",
				"--set", "secure.modelGateway.networkPolicy.podSelector.app=gateway",
				"--set", "secure.modelGateway.networkPolicy.port=4000",
			},
			want: `secure.modelGateway.networkPolicy.namespace "Bad_Namespace" must be a valid DNS-1123 label (lowercase alphanumeric or '-', at most 63 characters, starting and ending with an alphanumeric)`,
		},
		{
			name: "port is not a number",
			extra: []string{
				"--set", "secure.modelGateway.networkPolicy.namespace=courier-native",
				"--set", "secure.modelGateway.networkPolicy.podSelector.app=gateway",
				"--set", "secure.modelGateway.networkPolicy.port=true",
			},
			want: "secure.modelGateway.networkPolicy.port must be a number",
		},
		{
			name: "port is out of range",
			extra: []string{
				"--set", "secure.modelGateway.networkPolicy.namespace=courier-native",
				"--set", "secure.modelGateway.networkPolicy.podSelector.app=gateway",
				"--set", "secure.modelGateway.networkPolicy.port=70000",
			},
			want: "secure.modelGateway.networkPolicy.port must be between 1 and 65535",
		},
		{
			name: "run namespace is not a DNS-1123 label",
			extra: []string{
				"--set", "secure.runNamespace=Bad_Namespace",
				"--set", "secure.modelGateway.networkPolicy.namespace=courier-native",
				"--set", "secure.modelGateway.networkPolicy.podSelector.app=gateway",
				"--set", "secure.modelGateway.networkPolicy.port=4000",
			},
			want: `secure.runNamespace "Bad_Namespace" must be a valid DNS-1123 label (lowercase alphanumeric or '-', at most 63 characters, starting and ending with an alphanumeric)`,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			out, err := runHelmOutput(t, chartDir, secureRenderArgs(testCase.extra...)...)
			if err == nil {
				t.Fatalf("expected helm template to fail, but it succeeded:\n%s", out)
			}
			if !strings.Contains(out, testCase.want) {
				t.Fatalf("helm template failed without the expected message %q:\n%s", testCase.want, out)
			}
		})
	}

	// The selector cases --set cannot express: a key or a value carrying a
	// space, and an empty key.
	selectorCases := []struct {
		name     string
		selector string
		want     string
	}{
		{
			name:     "empty key",
			selector: "        \"\": gateway\n",
			want:     `secure.modelGateway.networkPolicy.podSelector key "" is not a valid label key`,
		},
		{
			name:     "key with whitespace",
			selector: "        \"a b\": gateway\n",
			want:     `secure.modelGateway.networkPolicy.podSelector key "a b" is not a valid label key`,
		},
		{
			name:     "value with whitespace",
			selector: "        app: \"a b\"\n",
			want:     `secure.modelGateway.networkPolicy.podSelector value "a b" for key "app" is not a valid label value`,
		},
	}
	for _, testCase := range selectorCases {
		t.Run(testCase.name, func(t *testing.T) {
			writeNetworkPolicySelectorValues(t, chartDir, "values-netpol.yaml", testCase.selector)
			out, err := runHelmOutput(t, chartDir, "template", "courier", ".", "--values", "values-netpol.yaml")
			if err == nil {
				t.Fatalf("expected helm template to fail, but it succeeded:\n%s", out)
			}
			if !strings.Contains(out, testCase.want) {
				t.Fatalf("helm template failed without the expected message %q:\n%s", testCase.want, out)
			}
		})
	}
}

// TestChartRendersSecureBrokerBindingAuthority covers #640: the secure operator
// must be able to create its per-run broker TokenReview ClusterRoleBinding under
// API-server anti-escalation enforcement, which requires `bind` on the effective
// broker ClusterRole. The grant is resourceNames-scoped to exactly that role —
// never `*`, never `escalate` — and rendered only in secure mode, so a
// legacy-only release gains no new authority.
func TestChartRendersSecureBrokerBindingAuthority(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	secureArgs := func(extra ...string) []string {
		args := []string{"template", "courier", ".",
			"--namespace", "courier-native",
			"--set", "secure.enabled=true",
			"--set", "secure.runNamespace=courier-runs",
			"--set", "secure.providers[0].name=github",
			"--set", "secure.providers[0].type=github",
			"--set", "secure.providers[0].endpoint=https://api.github.com/",
			"--set", "secure.providers[0].serves[0]=misospace/*",
			"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
			"--set", "secure.providers[0].credentials.forge-api.key=token",
		}
		return append(args, extra...)
	}

	const binderRole = "name: courier-broker-tokenreview-binder"

	enabled := runHelm(t, chartDir, secureArgs()...)
	role := findDocument(t, enabled, "kind: ClusterRole", binderRole)
	for _, want := range []string{
		"resources: [clusterroles]",
		"verbs: [bind]",
		"resourceNames: [courier-broker-tokenreview]",
	} {
		if !strings.Contains(role, want) {
			t.Fatalf("secure broker binder ClusterRole is missing %q:\n%s", want, role)
		}
	}
	// Anti-escalation must stay scoped: only the bind verb, no escalate, no
	// wildcard resourceNames, and the grant must not widen the operator's
	// existing clusterrolebindings rule.
	if strings.Contains(role, "escalate") || strings.Contains(role, "[*]") {
		t.Fatalf("secure broker binder must be scoped to bind on one role:\n%s", role)
	}
	binding := findDocument(t, enabled, "kind: ClusterRoleBinding", binderRole)
	if !strings.Contains(binding, "kind: ServiceAccount") ||
		!strings.Contains(binding, "name: courier\n") ||
		!strings.Contains(binding, "namespace: courier-native") {
		t.Fatalf("secure broker binder ClusterRoleBinding must bind the operator service account:\n%s", binding)
	}

	// A custom broker TokenReview ClusterRole name (#632) must re-scope the bind
	// grant to that name and leave no reference to the historical default.
	custom := runHelm(t, chartDir, secureArgs(
		"--set", "secure.brokerTokenReviewClusterRole=courier-native-broker-tokenreview",
	)...)
	customRole := findDocument(t, custom, "kind: ClusterRole", binderRole)
	if !strings.Contains(customRole, "resourceNames: [courier-native-broker-tokenreview]") {
		t.Fatalf("custom broker role must re-scope the bind grant:\n%s", customRole)
	}
	if strings.Contains(customRole, "resourceNames: [courier-broker-tokenreview]") {
		t.Fatalf("custom broker role must not keep a bind grant on the historical name:\n%s", customRole)
	}

	// Legacy-only mode renders neither the broker role nor its binder grant.
	disabled := runHelm(t, chartDir, "template", "courier", ".")
	for _, unwanted := range []string{
		"broker-tokenreview-binder",
		"verbs: [bind]",
		"resources: [clusterroles]",
		"courier-broker-tokenreview",
	} {
		if strings.Contains(disabled, unwanted) {
			t.Fatalf("secure-disabled chart output unexpectedly contains %q", unwanted)
		}
	}
}

// TestChartRendersBootstrapLaneProfiles checks the #74 laneProfiles values
// transport: the values serialize into a release ConfigMap that the manager
// reads through the --bootstrap-lane-profiles-file seam, the rendered output
// never contains a LaneProfile manifest (the original CRD-ordering race stays
// closed), and the full portable spec — runtimeImage, multiple roles, and
// multi-line framing — round-trips exactly through the manager's own parser.
func TestChartRendersBootstrapLaneProfiles(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	valuesFile := filepath.Join(chartDir, "values-lanes.yaml")
	values := `laneProfiles:
  bootstrap:
    runtimeImage: ghcr.io/misospace/courier-go:0.1.0
    concurrency: 2
    roles:
      coordinator: litellm/qwen3.8-27b
      reviewer: litellm-anthropic/MiniMax-M3
    framing: |
      keep parallelism modest
      and leave the pull request ready for review
  cloud:
    concurrency: 4
    roles:
      coordinator: openai/gpt-5
    framing: elastic capacity, fan out freely
`
	if err := os.WriteFile(valuesFile, []byte(values), 0o600); err != nil {
		t.Fatalf("write lane values: %v", err)
	}

	out := runHelm(t, chartDir, "template", "courier", ".", "--values", "values-lanes.yaml")
	assertNoLaneProfileManifest(t, out)
	for _, want := range []string{
		"--bootstrap-lane-profiles-file=/etc/courier/lane-profiles/profiles.yaml",
		"name: courier-bootstrap-lane-profiles",
		"mountPath: /etc/courier/lane-profiles",
		"checksum/configMaps:",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("bootstrap-lanes chart output is missing %q", want)
		}
	}

	configMap := findDocument(t, out, "kind: ConfigMap", "name: courier-bootstrap-lane-profiles")
	var rendered struct {
		Data map[string]string `json:"data"`
	}
	if err := yaml.Unmarshal([]byte(configMap), &rendered); err != nil {
		t.Fatalf("parse rendered bootstrap ConfigMap: %v", err)
	}
	config, ok := rendered.Data["profiles.yaml"]
	if !ok {
		t.Fatalf("bootstrap ConfigMap carries no profiles.yaml key:\n%s", configMap)
	}
	profiles, err := bootstrap.Parse([]byte(config))
	if err != nil {
		t.Fatalf("manager parser rejected the rendered bootstrap config: %v", err)
	}
	wantProfiles := []bootstrap.Profile{
		{
			Name:         "bootstrap",
			RuntimeImage: "ghcr.io/misospace/courier-go:0.1.0",
			Concurrency:  2,
			Roles: map[string]string{
				"coordinator": "litellm/qwen3.8-27b",
				"reviewer":    "litellm-anthropic/MiniMax-M3",
			},
			Framing: "keep parallelism modest\nand leave the pull request ready for review\n",
		},
		{
			Name:        "cloud",
			Concurrency: 4,
			Roles:       map[string]string{"coordinator": "openai/gpt-5"},
			Framing:     "elastic capacity, fan out freely",
		},
	}
	if !reflect.DeepEqual(profiles, wantProfiles) {
		t.Fatalf("bootstrap config round-trip mismatch:\n got: %#v\nwant: %#v", profiles, wantProfiles)
	}

	// Dispatch stays decoupled from the bootstrap lanes: referencing a
	// bootstrap lane name by laneProfile renders both features together.
	combined := runHelm(t, chartDir, "template", "courier", ".",
		"--values", "values-lanes.yaml",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.queueLane=queue-x",
		"--set", "dispatch.laneProfile=bootstrap",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
	)
	assertNoLaneProfileManifest(t, combined)
	for _, want := range []string{
		"--dispatch-queue-lane=queue-x",
		"--dispatch-lane=bootstrap",
		"--bootstrap-lane-profiles-file=/etc/courier/lane-profiles/profiles.yaml",
	} {
		if !strings.Contains(combined, want) {
			t.Fatalf("dispatch-plus-lanes chart output is missing %q", want)
		}
	}
}

// TestChartValidatesBootstrapLaneSuspension pins the #987 chart contract:
// an explicit suspended boolean survives serialization into the rendered
// bootstrap ConfigMap and through the manager's own parser — including
// false, which must not be dropped — and a non-boolean value fails rendering
// instead of silently managing or ignoring the suspend annotation.
func TestChartValidatesBootstrapLaneSuspension(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	valuesFile := filepath.Join(chartDir, "values-suspend.yaml")
	values := `laneProfiles:
   paused:
     concurrency: 1
     suspended: true
     roles:
       coordinator: litellm/qwen3.8-27b
     framing: paused lane
   live:
     concurrency: 1
     suspended: false
     roles:
       coordinator: litellm/qwen3.8-27b
     framing: live lane
`
	if err := os.WriteFile(valuesFile, []byte(values), 0o600); err != nil {
		t.Fatalf("write suspend lane values: %v", err)
	}

	out := runHelm(t, chartDir, "template", "courier", ".", "--values", "values-suspend.yaml")
	configMap := findDocument(t, out, "kind: ConfigMap", "name: courier-bootstrap-lane-profiles")
	var rendered struct {
		Data map[string]string `json:"data"`
	}
	if err := yaml.Unmarshal([]byte(configMap), &rendered); err != nil {
		t.Fatalf("parse rendered bootstrap ConfigMap: %v", err)
	}
	config, ok := rendered.Data["profiles.yaml"]
	if !ok {
		t.Fatalf("bootstrap ConfigMap carries no profiles.yaml key:\n%s", configMap)
	}
	if !strings.Contains(config, "suspended: false") {
		t.Fatalf("explicit suspended: false did not survive serialization:\n%s", config)
	}
	profiles, err := bootstrap.Parse([]byte(config))
	if err != nil {
		t.Fatalf("manager parser rejected the rendered bootstrap config: %v", err)
	}
	managed := map[string]*bool{}
	for _, profile := range profiles {
		managed[profile.Name] = profile.Suspended
	}
	if managed["paused"] == nil || *managed["paused"] != true {
		t.Fatalf("lane paused lost suspended: true through the round-trip: %#v", managed)
	}
	if managed["live"] == nil || *managed["live"] != false {
		t.Fatalf("lane live lost suspended: false through the round-trip: %#v", managed)
	}

	invalidOut, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "laneProfiles.local.roles.coordinator=litellm/qwen3.8-27b",
		"--set", `laneProfiles.local.suspended="no"`,
	)
	if err == nil {
		t.Fatalf("expected helm template to fail on a non-boolean suspended value, but it succeeded:\n%s", invalidOut)
	}
	if !strings.Contains(invalidOut, "suspended must be a boolean") {
		t.Fatalf("helm template failed without the expected message:\n%s", invalidOut)
	}
}

// TestChartRollsManagerOnBootstrapLaneChanges pins the #74 upgrade contract:
// changing the laneProfiles values changes the manager pod template (via the
// library's configMaps checksum), identical values render a stable checksum,
// and the default render carries no bootstrap transport at all.
func TestChartRollsManagerOnBootstrapLaneChanges(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	writeLaneValues := func(framing string) string {
		t.Helper()
		path := filepath.Join(chartDir, "values-lanes.yaml")
		values := "laneProfiles:\n  local:\n    concurrency: 1\n    roles:\n      coordinator: litellm/qwen3.8-27b\n    framing: " + framing + "\n"
		if err := os.WriteFile(path, []byte(values), 0o600); err != nil {
			t.Fatalf("write lane values: %v", err)
		}
		return path
	}

	first := configMapsChecksum(t, runHelm(t, chartDir, "template", "courier", ".", "--values", writeLaneValues("keep it modest")))
	repeat := configMapsChecksum(t, runHelm(t, chartDir, "template", "courier", ".", "--values", writeLaneValues("keep it modest")))
	if first != repeat {
		t.Fatalf("identical lane values produced different pod-template checksums: %s vs %s", first, repeat)
	}
	changed := configMapsChecksum(t, runHelm(t, chartDir, "template", "courier", ".", "--values", writeLaneValues("capacity is elastic, fan out freely")))
	if first == changed {
		t.Fatalf("changed lane values did not change the pod-template checksum %s", first)
	}

	defaultRender := runHelm(t, chartDir, "template", "courier", ".")
	if strings.Contains(defaultRender, "checksum/configMaps") {
		t.Fatal("default render unexpectedly carries a configMaps checksum annotation")
	}
	for _, unwanted := range []string{
		"--bootstrap-lane-profiles-file",
		"courier-bootstrap-lane-profiles",
		"/etc/courier/lane-profiles",
	} {
		if strings.Contains(defaultRender, unwanted) {
			t.Fatalf("default render unexpectedly contains %q", unwanted)
		}
	}
}

// TestChartRejectsInvalidBootstrapLaneValues covers the render-time lane
// validation and the explicit-arg precedence: a user-supplied
// --bootstrap-lane-profiles-file arg wins over the laneProfiles values, which
// then render no ConfigMap, mount, or flag of their own.
func TestChartRejectsInvalidBootstrapLaneValues(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "laneProfiles.Local.roles.coordinator=litellm/qwen3.8-27b",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail for an invalid lane name, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "must be a valid DNS-1123 label") {
		t.Fatalf("helm template failed without the expected DNS-1123 message:\n%s", out)
	}

	out, err = runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "laneProfiles.local.concurrency=1",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail for a lane without roles, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "requires at least one entry under roles") {
		t.Fatalf("helm template failed without the expected roles message:\n%s", out)
	}

	out, err = runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "laneProfiles.local=null",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail for a non-mapping lane entry, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "must be a mapping of lane spec fields") {
		t.Fatalf("helm template failed without the expected mapping message:\n%s", out)
	}

	overridden := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "laneProfiles.local.roles.coordinator=litellm/qwen3.8-27b",
		"--set", "controllers.main.containers.main.args={--leader-elect,--bootstrap-lane-profiles-file=/custom/profiles.yaml}",
	)
	assertNoBootstrapTransport(t, overridden)
	if !strings.Contains(overridden, "--bootstrap-lane-profiles-file=/custom/profiles.yaml") {
		t.Fatalf("explicit --bootstrap-lane-profiles-file arg missing from output")
	}

	// The two-argument flag form must be recognized too: Go's flag package
	// takes the last occurrence, so an undetected split-form override would
	// let the chart's appended flag silently replace the user's path.
	split := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "laneProfiles.local.roles.coordinator=litellm/qwen3.8-27b",
		"--set", "controllers.main.containers.main.args={--leader-elect,--bootstrap-lane-profiles-file,/custom/profiles.yaml}",
	)
	assertNoBootstrapTransport(t, split)
	if !strings.Contains(split, "/custom/profiles.yaml") {
		t.Fatalf("split-form --bootstrap-lane-profiles-file path missing from output")
	}
}

// assertNoBootstrapTransport fails when a rendered chart still carries any
// part of the laneProfiles transport: the ConfigMap, the volume mount, or the
// pod template's configMaps checksum.
func assertNoBootstrapTransport(t *testing.T, output string) {
	t.Helper()
	for _, unwanted := range []string{
		"courier-bootstrap-lane-profiles",
		"/etc/courier/lane-profiles",
		"checksum/configMaps",
	} {
		if strings.Contains(output, unwanted) {
			t.Fatalf("explicit file arg did not disable the laneProfiles transport: output contains %q", unwanted)
		}
	}
}

// assertNoLaneProfileManifest fails when any rendered document is a LaneProfile
// object. The check is line-anchored: the LaneProfile CRD itself renders an
// indented names.kind field, which must not trip the guard.
func assertNoLaneProfileManifest(t *testing.T, output string) {
	t.Helper()
	manifest := regexp.MustCompile(`(?m)^kind: LaneProfile$`)
	for _, doc := range strings.Split(output, "\n---") {
		if manifest.MatchString(doc) {
			t.Fatalf("chart rendered a LaneProfile manifest:\n%s", doc)
		}
	}
}

// configMapsChecksum returns the pod template's configMaps checksum annotation
// value from a rendered chart.
func configMapsChecksum(t *testing.T, output string) string {
	t.Helper()
	match := regexp.MustCompile(`checksum/configMaps: ([0-9a-f]{64})`).FindStringSubmatch(output)
	if match == nil {
		t.Fatalf("rendered output carries no checksum/configMaps annotation")
	}
	return match[1]
}

// TestChartRendersSkillBundles checks the skillBundles values transport:
// values serialize into a release ConfigMap the manager reads through the
// --skill-bundles-file seam, the rendered config round-trips through the
// manager's own parser and resolver, and an omitted source defaults to
// /etc/courier/skill-bundles/<name>.
func TestChartRendersSkillBundles(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")
	valuesFile := filepath.Join(chartDir, "values-skills.yaml")
	bundleDir := t.TempDir()
	files := map[string]string{
		"SKILL.md":           "# simple english\n",
		"assets/glossary.md": "words\n",
	}
	for rel, content := range files {
		full := filepath.Join(bundleDir, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	values := "skillBundles:\n  simple-english:\n    source: " + bundleDir + "\n  no-source: {}\n"
	if err := os.WriteFile(valuesFile, []byte(values), 0o600); err != nil {
		t.Fatalf("write skill values: %v", err)
	}
	out := runHelm(t, chartDir, "template", "courier", ".", "--values", "values-skills.yaml")
	for _, want := range []string{
		"--skill-bundles-file=/etc/courier/skill-bundles-config/bundles.yaml",
		"name: courier-bootstrap-skill-bundles",
		"mountPath: /etc/courier/skill-bundles-config",
		"checksum/configMaps:",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("skill-bundles chart output missing %q", want)
		}
	}
	configMap := findDocument(t, out, "kind: ConfigMap", "name: courier-bootstrap-skill-bundles")
	var rendered struct {
		Data map[string]string `json:"data"`
	}
	if err := yaml.Unmarshal([]byte(configMap), &rendered); err != nil {
		t.Fatalf("parse rendered skill-bundle ConfigMap: %v", err)
	}
	config, ok := rendered.Data["bundles.yaml"]
	if !ok {
		t.Fatalf("skill-bundle ConfigMap carries no bundles.yaml key:\n%s", configMap)
	}
	specs, err := skills.Parse([]byte(config))
	if err != nil {
		t.Fatalf("manager parser rejected rendered skill-bundle config: %v", err)
	}
	if len(specs) != 2 {
		t.Fatalf("expected two bundle specs, got %#v", specs)
	}
	if specs[0].Name != "no-source" || specs[0].Source != "/etc/courier/skill-bundles/no-source" {
		t.Fatalf("default source missing for no-source entry: %#v", specs[0])
	}
	var resolved bool
	for _, spec := range specs {
		if spec.Name != "simple-english" {
			continue
		}
		if spec.Source != bundleDir {
			t.Fatalf("simple-english source = %q, want %q", spec.Source, bundleDir)
		}
		bundle, err := skills.Resolve(spec)
		if err != nil {
			t.Fatalf("manager resolver rejected rendered bundle: %v", err)
		}
		if bundle.Files != 2 || bundle.Bytes != int64(len("# simple english\n")+len("words\n")) {
			t.Fatalf("unexpected resolution counts: files=%d bytes=%d", bundle.Files, bundle.Bytes)
		}
		if !regexp.MustCompile(`^sha256:[0-9a-f]{64}$`).MatchString(bundle.Digest) {
			t.Fatalf("digest %q does not match sha256:<64 lowercase hex>", bundle.Digest)
		}
		resolved = true
	}
	if !resolved {
		t.Fatal("simple-english spec missing from rendered config")
	}
}

// TestChartRejectsInvalidSkillBundleValues covers render-time skill-bundle
// validation and explicit-arg precedence: a user-supplied
// --skill-bundles-file arg wins over skillBundles values, which then render
// no ConfigMap, mount, or flag of their own.
func TestChartRejectsInvalidSkillBundleValues(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "skillBundles.Bad.source=/etc/courier/skill-bundles/bad",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail for an invalid bundle name, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "must be a valid DNS-1123 label") {
		t.Fatalf("helm template failed without the expected DNS-1123 message:\n%s", out)
	}

	out, err = runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "skillBundles.local.source=relative/path",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail for a relative bundle source, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "must be an absolute path") {
		t.Fatalf("helm template failed without the expected absolute-path message:\n%s", out)
	}

	out, err = runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "skillBundles.local=null",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail for a non-mapping bundle entry, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "must be a mapping of bundle fields") {
		t.Fatalf("helm template failed without the expected mapping message:\n%s", out)
	}

	overridden := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "skillBundles.local.source=/etc/courier/skill-bundles/local",
		"--set", "controllers.main.containers.main.args={--leader-elect,--skill-bundles-file=/custom/bundles.yaml}",
	)
	for _, unwanted := range []string{
		"courier-bootstrap-skill-bundles",
		"/etc/courier/skill-bundles-config",
	} {
		if strings.Contains(overridden, unwanted) {
			t.Fatalf("explicit --skill-bundles-file arg did not disable the skillBundles transport: output contains %q", unwanted)
		}
	}
	if !strings.Contains(overridden, "--skill-bundles-file=/custom/bundles.yaml") {
		t.Fatalf("explicit --skill-bundles-file arg missing from output")
	}
}

// TestChartRendersCronSchedules checks the cron.schedules values transport:
// values serialize into a release ConfigMap the manager reads through the
// --cron-schedules-file seam, the rendered config round-trips through the
// manager's own parser, and the poll interval rides along.
func TestChartRendersCronSchedules(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")
	valuesFile := filepath.Join(chartDir, "values-cron.yaml")
	values := `cron:
  schedules:
    nightly-triage:
      repo: misospace/courier
      issue: 15
      lane: frontier
      schedule: "30 2 * * *"
      timezone: America/New_York
    weekly-sweep:
      repo: misospace/courier
      issue: 99
      lane: local
      schedule: "0 4 * * 1"
      mode: fix-pr
      debug: true
  pollInterval: 45s
`
	if err := os.WriteFile(valuesFile, []byte(values), 0o600); err != nil {
		t.Fatalf("write cron values: %v", err)
	}
	out := runHelm(t, chartDir, "template", "courier", ".", "--values", "values-cron.yaml")
	for _, want := range []string{
		"--cron-schedules-file=/etc/courier/cron-schedules/schedules.yaml",
		"--cron-poll-interval=45s",
		"name: courier-cron-schedules",
		"mountPath: /etc/courier/cron-schedules",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("cron chart output missing %q", want)
		}
	}
	configMap := findDocument(t, out, "kind: ConfigMap", "name: courier-cron-schedules")
	var rendered struct {
		Data map[string]string `json:"data"`
	}
	if err := yaml.Unmarshal([]byte(configMap), &rendered); err != nil {
		t.Fatalf("parse rendered cron ConfigMap: %v", err)
	}
	config, ok := rendered.Data["schedules.yaml"]
	if !ok {
		t.Fatalf("cron ConfigMap carries no schedules.yaml key:\n%s", configMap)
	}
	schedules, err := cron.Parse([]byte(config))
	if err != nil {
		t.Fatalf("manager parser rejected rendered cron config: %v", err)
	}
	if len(schedules) != 2 {
		t.Fatalf("parsed %d schedules, want 2", len(schedules))
	}
	if schedules[0].Name != "nightly-triage" || schedules[0].Repo != "misospace/courier" ||
		schedules[0].Issue != 15 || schedules[0].Lane != "frontier" ||
		schedules[0].Schedule != "30 2 * * *" || schedules[0].Timezone != "America/New_York" ||
		schedules[0].Mode != cron.ModeResolveIssue {
		t.Fatalf("nightly-triage round-trip mismatch: %#v", schedules[0])
	}
	if schedules[1].Name != "weekly-sweep" || schedules[1].Mode != cron.ModeFixPR ||
		!schedules[1].Debug || schedules[1].Lane != "local" {
		t.Fatalf("weekly-sweep round-trip mismatch: %#v", schedules[1])
	}
}

// TestChartRejectsInvalidCronValues covers render-time job validation and
// explicit-arg precedence: a user-supplied --cron-schedules-file arg wins
// over cron.schedules values, and the poll interval is still rendered when
// that precedence path is taken.
func TestChartRejectsInvalidCronValues(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")
	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "cron.schedules.Bad_Name.repo=misospace/courier",
		"--set", "cron.schedules.Bad_Name.issue=15",
		"--set", "cron.schedules.Bad_Name.lane=frontier",
		"--set", "cron.schedules.Bad_Name.schedule=* * * * *",
	)
	if err == nil {
		t.Fatalf("expected helm template fail for an invalid job name, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "must be a valid DNS-1123 label") {
		t.Fatalf("helm template failed without expected DNS-1123 message:\n%s", out)
	}
	out, err = runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "cron.schedules.nightly.repo=misospace/courier",
		"--set", "cron.schedules.nightly.lane=frontier",
		"--set", "cron.schedules.nightly.schedule=* * * * *",
	)
	if err == nil {
		t.Fatalf("expected helm template fail for a job without issue, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "requires a positive integer issue number") {
		t.Fatalf("helm template failed without expected issue message:\n%s", out)
	}
	out, err = runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "cron.schedules.nightly.repo=misospace/courier",
		"--set", "cron.schedules.nightly.issue=-5",
		"--set", "cron.schedules.nightly.lane=frontier",
		"--set", "cron.schedules.nightly.schedule=* * * * *",
	)
	if err == nil {
		t.Fatalf("expected helm template fail for a negative issue, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "requires a positive integer issue number") {
		t.Fatalf("helm template failed without expected issue message:\n%s", out)
	}
	out, err = runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "cron.schedules.nightly.repo=misospace/courier",
		"--set-json", "cron.schedules.nightly.issue=12.5",
		"--set", "cron.schedules.nightly.lane=frontier",
		"--set", "cron.schedules.nightly.schedule=* * * * *",
	)
	if err == nil {
		t.Fatalf("expected helm template fail for a fractional issue, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "requires a positive integer issue number") {
		t.Fatalf("helm template failed without expected issue message:\n%s", out)
	}
	out, err = runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "cron.schedules.nightly.repo=misospace/courier",
		"--set", "cron.schedules.nightly.issue=15",
		"--set", "cron.schedules.nightly.lane=frontier",
		"--set", "cron.schedules.nightly.schedule=* * * * *",
		"--set", "cron.schedules.nightly.mode=scheduled",
	)
	if err == nil {
		t.Fatalf("expected helm template fail for an invalid mode, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "mode must be resolve-issue or fix-pr") {
		t.Fatalf("helm template failed without expected mode message:\n%s", out)
	}
	overridden := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "cron.schedules.nightly.repo=misospace/courier",
		"--set", "cron.schedules.nightly.issue=15",
		"--set", "cron.schedules.nightly.lane=frontier",
		"--set", "cron.schedules.nightly.schedule=* * * * *",
		"--set", "cron.pollInterval=45s",
		"--set", "controllers.main.containers.main.args={--leader-elect,--cron-schedules-file=/custom/schedules.yaml}",
	)
	if strings.Contains(overridden, "courier-cron-schedules") || strings.Contains(overridden, "/etc/courier/cron-schedules") {
		t.Fatalf("explicit file arg did not disable cron transport:\n%s", overridden)
	}
	if !strings.Contains(overridden, "--cron-schedules-file=/custom/schedules.yaml") {
		t.Fatalf("explicit --cron-schedules-file arg missing from output")
	}
	if !strings.Contains(overridden, "--cron-poll-interval=45s") {
		t.Fatalf("cron poll interval lost under explicit-arg precedence")
	}
}

func TestChartRendersSideBySideOwnershipConfiguration(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// The default install carries no ownership surface at all: one
	// controller keeps the backward-compatible boundary.
	unscoped := runHelm(t, chartDir, "template", "courier", ".")
	for _, unwanted := range []string{"--owned-namespace", "--leader-election-id", "--broker-tokenreview-cluster-role"} {
		if strings.Contains(unscoped, unwanted) {
			t.Fatalf("default chart output unexpectedly contains %q", unwanted)
		}
	}
	if !strings.Contains(unscoped, "kind: CustomResourceDefinition") {
		t.Fatal("default chart output must still render the CRDs")
	}

	// A secure canary beside v1: owned run namespace, distinct lease,
	// distinct broker TokenReview ClusterRole, CRDs managed out-of-band.
	scoped := runHelm(t, chartDir, "template", "courier-native", ".",
		"--namespace", "courier-native-system",
		"--set", "crds.enabled=false",
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
		"--set", "secure.brokerTokenReviewClusterRole=courier-native-broker-tokenreview",
		"--set", "ownership.namespaces[0]=courier-runs",
		"--set", "ownership.leaderElectionID=courier-native.misospace.dev",
	)
	for _, want := range []string{
		"--owned-namespace=courier-runs",
		"--leader-election-id=courier-native.misospace.dev",
		"--broker-tokenreview-cluster-role=courier-native-broker-tokenreview",
		"name: courier-native-broker-tokenreview",
	} {
		if !strings.Contains(scoped, want) {
			t.Fatalf("scoped chart output missing %q", want)
		}
	}
	if strings.Contains(scoped, "kind: CustomResourceDefinition") {
		t.Fatal("crds.enabled=false must render no CRDs so a second release never claims them")
	}
	if strings.Contains(scoped, "name: courier-broker-tokenreview\n") {
		t.Fatal("an overridden broker TokenReview name must replace the historical name entirely")
	}

	// An explicit arg equal to the value stays valid; a contradicting one
	// fails instead of binding brokers to a ClusterRole that is never
	// rendered.
	aligned := runHelm(t, chartDir, "template", "courier-native", ".",
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
		"--set", "secure.brokerTokenReviewClusterRole=courier-native-broker-tokenreview",
		"--set-string", "controllers.main.containers.main.args[0]=--leader-elect",
		"--set-string", "controllers.main.containers.main.args[1]=--broker-tokenreview-cluster-role=courier-native-broker-tokenreview",
	)
	if count := strings.Count(aligned, "--broker-tokenreview-cluster-role="); count != 1 {
		t.Fatalf("aligned explicit arg produced %d broker TokenReview flags, want exactly 1", count)
	}
	out, err := runHelmOutput(t, chartDir, "template", "courier-native", ".",
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
		"--set", "secure.brokerTokenReviewClusterRole=courier-native-broker-tokenreview",
		"--set-string", "controllers.main.containers.main.args[0]=--broker-tokenreview-cluster-role=some-other-role",
	)
	if err == nil || !strings.Contains(out, "contradicts the rendered broker TokenReview ClusterRole") {
		t.Fatalf("expected a contradicting explicit broker role arg to fail, err = %v:\n%s", err, out)
	}

	// With the value left empty the chart renders the historical ClusterRole
	// name: an aligned explicit arg stays valid, a contradicting one fails
	// instead of binding brokers to a ClusterRole that is never rendered.
	historical := runHelm(t, chartDir, "template", "courier-historical", ".",
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
		"--set-string", "controllers.main.containers.main.args[0]=--broker-tokenreview-cluster-role=courier-broker-tokenreview",
	)
	if count := strings.Count(historical, "--broker-tokenreview-cluster-role="); count != 1 {
		t.Fatalf("historical-aligned explicit arg produced %d broker TokenReview flags, want exactly 1", count)
	}
	if !strings.Contains(historical, "name: courier-broker-tokenreview") {
		t.Fatal("historical-aligned explicit arg must render the ClusterRole under the historical name")
	}
	out, err = runHelmOutput(t, chartDir, "template", "courier-historical", ".",
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
		"--set-string", "controllers.main.containers.main.args[0]=--broker-tokenreview-cluster-role=some-other-role",
	)
	if err == nil || !strings.Contains(out, "contradicts the rendered broker TokenReview ClusterRole") {
		t.Fatalf("expected a contradicting explicit broker role arg to fail with an empty value, err = %v:\n%s", err, out)
	}

	// The bare "--broker-tokenreview-cluster-role <name>" form is parsed by
	// the operator's flag parser too: an aligned bare pair stays valid, a
	// contradicting one fails, and a bare flag with no capturable value
	// fails at render instead of surfacing as an operator flag-parse error.
	bareAligned := runHelm(t, chartDir, "template", "courier-native", ".",
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
		"--set", "secure.brokerTokenReviewClusterRole=courier-native-broker-tokenreview",
		"--set-string", "controllers.main.containers.main.args[0]=--broker-tokenreview-cluster-role",
		"--set-string", "controllers.main.containers.main.args[1]=courier-native-broker-tokenreview",
	)
	if count := strings.Count(bareAligned, "--broker-tokenreview-cluster-role="); count != 0 {
		t.Fatalf("aligned bare broker role arg produced %d generated equals-form flags, want 0", count)
	}
	if !strings.Contains(bareAligned, "- --broker-tokenreview-cluster-role\n") || !strings.Contains(bareAligned, "- courier-native-broker-tokenreview\n") {
		t.Fatal("aligned bare broker role pair must survive rendering as container args")
	}
	if !strings.Contains(bareAligned, "name: courier-native-broker-tokenreview") {
		t.Fatal("aligned bare broker role arg must still render the ClusterRole")
	}
	out, err = runHelmOutput(t, chartDir, "template", "courier-native", ".",
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
		"--set", "secure.brokerTokenReviewClusterRole=courier-native-broker-tokenreview",
		"--set-string", "controllers.main.containers.main.args[0]=--broker-tokenreview-cluster-role",
		"--set-string", "controllers.main.containers.main.args[1]=some-other-role",
	)
	if err == nil || !strings.Contains(out, "contradicts the rendered broker TokenReview ClusterRole") {
		t.Fatalf("expected a contradicting bare broker role arg to fail, err = %v:\n%s", err, out)
	}
	out, err = runHelmOutput(t, chartDir, "template", "courier-native", ".",
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
		"--set-string", "controllers.main.containers.main.args[0]=--broker-tokenreview-cluster-role",
		"--set-string", "controllers.main.containers.main.args[1]=--leader-elect",
	)
	if err == nil || !strings.Contains(out, "has no value at render time") {
		t.Fatalf("expected a bare broker role arg with a flag-like value to fail, err = %v:\n%s", err, out)
	}

	// A bare flag as the final argument has no next argument to consume.
	out, err = runHelmOutput(t, chartDir, "template", "courier-native", ".",
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
		"--set-string", "controllers.main.containers.main.args[0]=--broker-tokenreview-cluster-role",
	)
	if err == nil || !strings.Contains(out, "has no value at render time") {
		t.Fatalf("expected a bare broker role arg with no following argument to fail, err = %v:\n%s", err, out)
	}

	// The single-dash form is accepted by the operator's flag parser too:
	// a contradicting one fails at render.
	out, err = runHelmOutput(t, chartDir, "template", "courier-native", ".",
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
		"--set", "secure.brokerTokenReviewClusterRole=courier-native-broker-tokenreview",
		"--set-string", "controllers.main.containers.main.args[0]=-broker-tokenreview-cluster-role=some-other-role",
	)
	if err == nil || !strings.Contains(out, "contradicts the rendered broker TokenReview ClusterRole") {
		t.Fatalf("expected a contradicting single-dash broker role arg to fail, err = %v:\n%s", err, out)
	}
}

func TestChartRejectsOwnershipBoundaryThatStrandsRuns(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	secureBase := []string{
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
	}

	// The boundary must carry secure.runNamespace, or the secure controller
	// owns nothing.
	out, err := runHelmOutput(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...), "--set", "ownership.namespaces[0]=somewhere-else")...)
	if err == nil || !strings.Contains(out, "must appear in ownership.namespaces") {
		t.Fatalf("expected a boundary excluding secure.runNamespace to fail, err = %v:\n%s", err, out)
	}

	// Discovery materializes runs in the release namespace; a boundary that
	// excludes it would strand every discovered run.
	out, err = runHelmOutput(t, chartDir, "template", "courier", ".",
		"--namespace", "courier-system",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.queueLane=queue-x",
		"--set", "dispatch.laneProfile=lane-y",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set", "ownership.namespaces[0]=somewhere-else",
	)
	if err == nil || !strings.Contains(out, "do not own") {
		t.Fatalf("expected a boundary excluding the discovery namespace to fail, err = %v:\n%s", err, out)
	}

	// An explicit --owned-namespace arg is the effective boundary: the same
	// couplings must apply to it, and it must not be silently overridden by
	// ownership.namespaces.
	out, err = runHelmOutput(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set-string", "controllers.main.containers.main.args[0]=--owned-namespace=somewhere-else")...)
	if err == nil || !strings.Contains(out, "must appear in explicit --owned-namespace args") {
		t.Fatalf("expected an explicit boundary excluding secure.runNamespace to fail, err = %v:\n%s", err, out)
	}

	aligned := runHelm(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set-string", "controllers.main.containers.main.args[0]=--owned-namespace=courier-runs")...)
	if count := strings.Count(aligned, "--owned-namespace="); count != 1 {
		t.Fatalf("aligned explicit owned-namespace arg produced %d owned-namespace flags, want exactly 1", count)
	}

	// The bare flag form takes its value from the next argument, so the
	// couplings see the same effective list.
	bare := runHelm(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set-string", "controllers.main.containers.main.args[0]=--owned-namespace",
			"--set-string", "controllers.main.containers.main.args[1]=courier-runs")...)
	if count := strings.Count(bare, "--owned-namespace"); count != 1 {
		t.Fatalf("bare explicit owned-namespace arg produced %d owned-namespace flags, want exactly 1", count)
	}

	// The operator's flag parser consumes the next argument after a bare
	// --owned-namespace unconditionally, so a bare flag without a capturable
	// value fails at render.
	out, err = runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set-string", "controllers.main.containers.main.args[0]=--owned-namespace")
	if err == nil || !strings.Contains(out, "has no value at render time") {
		t.Fatalf("expected a bare owned-namespace flag without a value to fail, err = %v:\n%s", err, out)
	}

	// Explicit args and agreeing ownership.namespaces render the explicit
	// boundary exactly once.
	agreeing := runHelm(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set-string", "controllers.main.containers.main.args[0]=--owned-namespace=courier-runs",
			"--set", "ownership.namespaces[0]=courier-runs")...)
	if count := strings.Count(agreeing, "--owned-namespace="); count != 1 {
		t.Fatalf("agreeing explicit arg and ownership.namespaces produced %d owned-namespace flags, want exactly 1", count)
	}

	out, err = runHelmOutput(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set-string", "controllers.main.containers.main.args[0]=--owned-namespace=somewhere-else",
			"--set", "ownership.namespaces[0]=courier-runs")...)
	if err == nil || !strings.Contains(out, "disagree") {
		t.Fatalf("expected contradicting explicit args and ownership.namespaces to fail, err = %v:\n%s", err, out)
	}

	out, err = runHelmOutput(t, chartDir, "template", "courier", ".",
		"--namespace", "courier-system",
		"--set", "dispatch.enabled=true",
		"--set", "dispatch.baseURL=https://dispatch.example.test",
		"--set", "dispatch.agentName=example-agent",
		"--set", "dispatch.queueLane=queue-x",
		"--set", "dispatch.laneProfile=lane-y",
		"--set", "dispatch.tokenSecret.name=dispatch-token-secret",
		"--set-string", "controllers.main.containers.main.args[0]=--owned-namespace=somewhere-else",
	)
	if err == nil || !strings.Contains(out, "do not own") {
		t.Fatalf("expected an explicit boundary excluding the discovery namespace to fail, err = %v:\n%s", err, out)
	}

	// An explicit owned namespace name that is not a DNS-1123 label fails at
	// render too.
	out, err = runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set-string", "controllers.main.containers.main.args[0]=--owned-namespace=Bad_Name")
	if err == nil || !strings.Contains(out, "DNS-1123 label") {
		t.Fatalf("expected an invalid explicit owned namespace to fail, err = %v:\n%s", err, out)
	}

	// A secure release with discovery and no explicit list derives a
	// boundary of just secure.runNamespace, so it must live there.
	out, err = runHelmOutput(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--namespace", "courier-system",
			"--set", "dispatch.enabled=true",
			"--set", "dispatch.baseURL=https://dispatch.example.test",
			"--set", "dispatch.agentName=example-agent",
			"--set", "dispatch.queueLane=queue-x",
			"--set", "dispatch.laneProfile=lane-y",
			"--set", "dispatch.tokenSecret.name=dispatch-token-secret")...)
	if err == nil || !strings.Contains(out, "must be deployed there") {
		t.Fatalf("expected secure discovery outside secure.runNamespace to fail, err = %v:\n%s", err, out)
	}

	// An explicit --run-namespace arg is the run namespace the manager
	// parses, inline or two-token, and the boundary must carry it.
	out, err = runHelmOutput(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set-string", "controllers.main.containers.main.args[0]=--run-namespace=elsewhere",
			"--set-string", "controllers.main.containers.main.args[1]=--owned-namespace=courier-runs")...)
	if err == nil || !strings.Contains(out, "the explicit --run-namespace arg \"elsewhere\" must appear in explicit --owned-namespace args") {
		t.Fatalf("expected an inline run namespace outside the boundary to fail, err = %v:\n%s", err, out)
	}
	out, err = runHelmOutput(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set-string", "controllers.main.containers.main.args={--run-namespace,elsewhere,--owned-namespace,courier-runs}")...)
	if err == nil || !strings.Contains(out, "must appear in explicit --owned-namespace args") {
		t.Fatalf("expected a two-token run namespace outside the boundary to fail, err = %v:\n%s", err, out)
	}

	// A boundary that carries the user's run namespace renders: the
	// values-derived secure.runNamespace neither misfires the check nor
	// rides behind the explicit arg.
	alignedRun := runHelm(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set-string", "controllers.main.containers.main.args={--run-namespace,elsewhere,--owned-namespace,elsewhere}")...)
	if count := strings.Count(alignedRun, "--run-namespace"); count != 1 {
		t.Fatalf("aligned explicit run namespace produced %d run-namespace flags, want exactly 1:\n%s", count, alignedRun)
	}
	if strings.Contains(alignedRun, "--run-namespace=courier-runs") {
		t.Fatal("the values-derived --run-namespace rode behind the aligned explicit arg")
	}

	// An explicit empty value leaves the manager without a run namespace,
	// so the render fails instead of CrashLoopBackOff.
	out, err = runHelmOutput(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set-string", "controllers.main.containers.main.args[0]=--run-namespace=")...)
	if err == nil || !strings.Contains(out, "effective run namespace is empty") {
		t.Fatalf("expected an explicit empty run namespace to fail, err = %v:\n%s", err, out)
	}

	// An owned namespace name that is not a DNS-1123 label fails at render.
	out, err = runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "ownership.namespaces[0]=Bad_Name")
	if err == nil || !strings.Contains(out, "DNS-1123 label") {
		t.Fatalf("expected an invalid owned namespace to fail, err = %v:\n%s", err, out)
	}
}

func TestChartRendersDependencyCache(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	secureBase := []string{
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
	}

	// Disabled by default: no cache resources and no cache operator flag.
	disabled := runHelm(t, chartDir, append(append([]string{"template", "courier", "."}, secureBase...),
		"--set", "secure.dependencyCache.enabled=false")...)
	for _, unwanted := range []string{
		"kind: PersistentVolumeClaim",
		"dependency-cache",
	} {
		if strings.Contains(disabled, unwanted) {
			t.Fatalf("dependency-cache-disabled secure chart output unexpectedly contains %q", unwanted)
		}
	}

	enabled := runHelm(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set", "secure.dependencyCache.enabled=true")...)
	for _, want := range []string{
		"name: courier-dependency-cache",
		"kind: PersistentVolumeClaim",
		"kind: Service",
		"kind: Deployment",
		"kind: NetworkPolicy",
		"/usr/local/bin/courier-dependency-cache",
		"--root=/var/lib/courier/dependency-cache",
		"--dependency-cache-service=default/courier-dependency-cache",
		"automountServiceAccountToken: false",
		"readOnly: true",
		"courier.misospace.dev/component: worker",
	} {
		if !strings.Contains(enabled, want) {
			t.Fatalf("dependency-cache-enabled chart output is missing %q", want)
		}
	}
	// The store volume mounts read-only in the serving pod, and the cache
	// policy denies egress (no egress rules rendered).
	if !strings.Contains(enabled, "mountPath: /var/lib/courier/dependency-cache") {
		t.Fatalf("cache Deployment does not mount the store:\n%s", enabled)
	}
	cachePolicy := chartDoc(t, enabled, "NetworkPolicy", "courier-dependency-cache")
	if strings.Contains(cachePolicy, "egress:") {
		t.Fatalf("cache NetworkPolicy must deny all egress:\n%s", cachePolicy)
	}
	if !strings.Contains(cachePolicy, "kubernetes.io/metadata.name: courier-runs") {
		t.Fatalf("cache NetworkPolicy must admit only the run namespace:\n%s", cachePolicy)
	}
	// The run's control pods are admitted too: the rebase pre-flight's
	// bounded Go build check resolves modules through the same cache the
	// worker uses. Each component peer must stay paired with the
	// run-namespace selector, so count the peers' namespace selectors.
	if !strings.Contains(cachePolicy, "courier.misospace.dev/component: coordinator") {
		t.Fatalf("cache NetworkPolicy must admit the run's control pods:\n%s", cachePolicy)
	}
	if got := strings.Count(cachePolicy, "namespaceSelector:"); got != 2 {
		t.Fatalf("cache NetworkPolicy ingress must pair both component peers with the run namespace selector (got %d):\n%s", got, cachePolicy)
	}

	// Release identity scopes every selector: two courier releases sharing a
	// namespace must not route each other's workers to the wrong approved
	// store, fight over cache pod ownership, or share a policy boundary.
	cacheService := chartDoc(t, enabled, "Service", "courier-dependency-cache")
	selectorPart := cacheService[strings.Index(cacheService, "selector:"):]
	if !strings.Contains(selectorPart, "app.kubernetes.io/instance: courier") {
		t.Fatalf("cache Service selector must carry release identity:\n%s", cacheService)
	}
	cacheDeployment := chartDoc(t, enabled, "Deployment", "--root=/var/lib/courier/dependency-cache")
	matchLabels := cacheDeployment[strings.Index(cacheDeployment, "matchLabels:"):]
	if !strings.Contains(matchLabels, "app.kubernetes.io/instance: courier") {
		t.Fatalf("cache Deployment selector must carry release identity:\n%s", cacheDeployment)
	}
	templateBody := cacheDeployment[strings.Index(cacheDeployment, "\n  template:"):]
	if !strings.Contains(templateBody, "\n        app.kubernetes.io/instance: courier") {
		t.Fatalf("cache pod template labels must carry release identity:\n%s", cacheDeployment)
	}
	if !strings.Contains(cachePolicy, "app.kubernetes.io/instance: courier") {
		t.Fatalf("cache NetworkPolicy pod selector must carry release identity:\n%s", cachePolicy)
	}

	// An external dependencyCacheService alongside the rendered one is
	// rejected: two silent sources of approved modules is not a
	// configuration, it is an accident.
	out, err := runHelmOutput(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set", "secure.dependencyCache.enabled=true",
			"--set", "secure.dependencyCacheService=cache-system/go-cache")...)
	if err == nil || !strings.Contains(out, "mutually exclusive") {
		t.Fatalf("expected enabled cache plus external dependencyCacheService to fail, err = %v:\n%s", err, out)
	}

	// A dependencyCachePort that contradicts the rendered Service port would
	// pin workers to a GOPROXY address the cache never serves.
	out, err = runHelmOutput(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set", "secure.dependencyCache.enabled=true",
			"--set", "secure.dependencyCachePort=9999")...)
	if err == nil || !strings.Contains(out, "contradicts the rendered dependency cache port") {
		t.Fatalf("expected contradicting cache port to fail, err = %v:\n%s", err, out)
	}
}

func TestChartRejectsDependencyCacheReplicaScaling(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	secureBase := []string{
		"--set", "secure.enabled=true",
		"--set", "secure.runNamespace=courier-runs",
		"--set", "secure.providers[0].name=github",
		"--set", "secure.providers[0].type=github",
		"--set", "secure.providers[0].endpoint=https://api.github.com/",
		"--set", "secure.providers[0].serves[0]=misospace/*",
		"--set", "secure.providers[0].credentials.forge-api.secretName=forge-creds",
		"--set", "secure.providers[0].credentials.forge-api.key=token",
	}

	// The default render still succeeds, and the cache still serves from a
	// single replica.
	rendered := runHelm(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set", "secure.dependencyCache.enabled=true")...)
	cacheDeployment := chartDoc(t, rendered, "Deployment", "--root=/var/lib/courier/dependency-cache")
	if !strings.Contains(cacheDeployment, "\n  replicas: 1\n") {
		t.Fatalf("cache Deployment must render one replica by default:\n%s", cacheDeployment)
	}

	// A second replica cannot attach the ReadWriteOnce store volume on
	// another node, so the render fails instead of deploying pods that
	// strand in ContainerCreating behind a healthy-looking Service.
	out, err := runHelmOutput(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set", "secure.dependencyCache.enabled=true",
			"--set", "secure.dependencyCache.replicas=2")...)
	if err == nil {
		t.Fatalf("expected a dependency-cache replica count above one to fail:\n%s", out)
	}
	for _, want := range []string{
		"secure.dependencyCache.replicas",
		"ReadWriteOnce",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("dependency-cache replica failure is missing %q, err = %v:\n%s", want, err, out)
		}
	}

	// Zero replicas leave the cache Service without a pod, so every secure
	// worker fails its dependency-cache preflight probe.
	out, err = runHelmOutput(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set", "secure.dependencyCache.enabled=true",
			"--set", "secure.dependencyCache.replicas=0")...)
	if err == nil || !strings.Contains(out, "secure.dependencyCache.replicas") {
		t.Fatalf("expected a dependency-cache replica count below one to fail, err = %v:\n%s", err, out)
	}

	// A fractional count passes the int truncation but the Deployment would
	// render a replica count Kubernetes cannot accept, so the guard rejects
	// the original value, not its truncation.
	out, err = runHelmOutput(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set", "secure.dependencyCache.enabled=true",
			"--set", "secure.dependencyCache.replicas=1.5")...)
	if err == nil || !strings.Contains(out, "secure.dependencyCache.replicas") {
		t.Fatalf("expected a fractional dependency-cache replica count to fail, err = %v:\n%s", err, out)
	}

	// The invalid value is rejected even when the cache is not rendered
	// yet, so it cannot reach a cluster on the release that turns it on.
	out, err = runHelmOutput(t, chartDir,
		append(append([]string{"template", "courier", "."}, secureBase...),
			"--set", "secure.dependencyCache.enabled=false",
			"--set", "secure.dependencyCache.replicas=2")...)
	if err == nil || !strings.Contains(out, "secure.dependencyCache.replicas") {
		t.Fatalf("expected an invalid dependency-cache replica count to fail with the cache disabled, err = %v:\n%s", err, out)
	}

	// The guard does not depend on secure mode either: an operator who sets
	// the value without enabling secure mode gets the same rejection.
	out, err = runHelmOutput(t, chartDir,
		"template", "courier", ".",
		"--set", "secure.dependencyCache.replicas=2")
	if err == nil || !strings.Contains(out, "secure.dependencyCache.replicas") {
		t.Fatalf("expected an invalid dependency-cache replica count to fail with secure mode disabled, err = %v:\n%s", err, out)
	}
}

// operatorConsoleRenderArgs returns the helm template arguments that render
// a token-mode operator console, extended with the caller's own --set
// arguments.
func operatorConsoleRenderArgs(extra ...string) []string {
	args := []string{"template", "courier", ".",
		"--set", "operatorConsole.enabled=true",
		"--set", "operatorConsole.auth.sessionKeySecret=courier-console-session",
		"--set", "operatorConsole.auth.operatorTokensSecret=courier-console-tokens",
	}
	return append(args, extra...)
}

// TestChartOperatorConsoleDefaultDisabled covers #821's posture: the console
// is disabled by default, so the default render contains no console
// Deployment or Service and never any Ingress.
func TestChartOperatorConsoleDefaultDisabled(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	disabled := runHelm(t, chartDir, "template", "courier", ".")
	for _, unwanted := range []string{
		"courier-console",
		"--auth-mode",
		"--session-key-file",
		"--operator-tokens-file",
		"--trusted-header",
		"--cookie-secure",
		"kind: NetworkPolicy",
	} {
		if strings.Contains(disabled, unwanted) {
			t.Fatalf("console-disabled chart output unexpectedly contains %q", unwanted)
		}
	}
	if strings.Contains(disabled, "kind: Ingress") {
		t.Fatal("console-disabled chart output unexpectedly contains an Ingress")
	}
}

func TestChartOperatorConsoleReplicaGuard(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	enabled := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contribute.url=http://courier-contribute-api",
		"--set", "operatorConsole.contribute.tokenSecret=courier-contribute-token",
	)...)
	if !strings.Contains(enabled, "name: courier-console") {
		t.Fatal("enabled console render did not succeed")
	}

	// The console's contribution attempt state is per-process, so the chart
	// refuses any configuration that runs zero or two consoles, scales the
	// console, or rolls it without recreating it.
	for _, tc := range []struct {
		name    string
		set     string
		message string
	}{
		{"two replicas", "controllers.console.replicas=2", "controllers.console.replicas"},
		{"two replicas as string", "controllers.console.replicas=\"2\"", "controllers.console.replicas"},
		{"zero replicas", "controllers.console.replicas=0", "controllers.console.replicas"},
		{"fractional replicas", "controllers.console.replicas=1.5", "controllers.console.replicas"},
		{"autoscaler", "controllers.console.horizontalPodAutoscaler.maxReplicas=3", "controllers.console.horizontalPodAutoscaler"},
		{"rolling update", "controllers.console.strategy=RollingUpdate", "controllers.console.strategy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := runHelmOutput(t, chartDir,
				append(operatorConsoleRenderArgs(
					"--set", "operatorConsole.contribute.url=http://courier-contribute-api",
					"--set", "operatorConsole.contribute.tokenSecret=courier-contribute-token",
				), "--set", tc.set)...)
			if err == nil || !strings.Contains(out, tc.message) {
				t.Fatalf("expected %s to fail with %q, err = %v:\n%s", tc.set, tc.message, err, out)
			}
		})
	}

	// With the console disabled the knobs are inert: the same values render
	// fine because no console workload exists to scale.
	disabled := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "controllers.console.replicas=2",
		"--set", "controllers.console.horizontalPodAutoscaler.maxReplicas=3")
	if strings.Contains(disabled, "courier-console") {
		t.Fatal("disabled console render produced a console workload")
	}
}

// TestChartOperatorConsoleRawEnabledReplicaGuard closes the
// deployment-boundary bypass: controllers.console.enabled=true without an
// operatorConsole block still starts console pods — the same liveness
// console-networkpolicy.yaml.tpl derives — and raw --contribute-* args on
// that path are documented, so the one-replica guard must fail those
// renders too, not only the operatorConsole.enabled convenience path.
func TestChartOperatorConsoleRawEnabledReplicaGuard(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// The raw-enabled path is operator-supplied end to end (image tag and
	// any --contribute-* args come from the operator), so only a safe
	// topology is asserted here: exactly one console pod still renders.
	raw := []string{"template", "courier", ".",
		"--set", "controllers.console.enabled=true",
		"--set", "controllers.console.containers.console.image.tag=v0.1.25",
	}
	rendered := runHelm(t, chartDir, raw...)
	if !strings.Contains(rendered, "name: courier-console") {
		t.Fatal("raw-enabled console render did not produce a console workload")
	}

	for _, tc := range []struct {
		name    string
		set     string
		message string
	}{
		{"two replicas", "controllers.console.replicas=2", "controllers.console.replicas"},
		{"zero replicas", "controllers.console.replicas=0", "controllers.console.replicas"},
		{"autoscaler", "controllers.console.horizontalPodAutoscaler.maxReplicas=3", "controllers.console.horizontalPodAutoscaler"},
		{"rolling update", "controllers.console.strategy=RollingUpdate", "controllers.console.strategy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := runHelmOutput(t, chartDir, append(append([]string{}, raw...), "--set", tc.set)...)
			if err == nil || !strings.Contains(out, tc.message) {
				t.Fatalf("expected raw-enabled %s to fail with %q, err = %v:\n%s", tc.set, tc.message, err, out)
			}
		})
	}
}

// TestChartOperatorConsoleEnabled covers the enabled token-mode render: a
// second controller Deployment running the courier-console binary, a
// ClusterIP-only Service in front of it, the session and token Secrets
// mounted read-only, and no Ingress anywhere.
func TestChartOperatorConsoleEnabled(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	enabled := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.backendURL=http://read-api.default.svc",
	)...)
	for _, want := range []string{
		"--auth-mode=token",
		"--session-key-file=/etc/courier/console/session-key",
		"--operator-tokens-file=/etc/courier/console/tokens",
		"--backend-url=http://read-api.default.svc",
		"--bind=:8084",
		"--cookie-secure=true",
		"/usr/local/bin/courier-console",
		"secretName: courier-console-session",
		"secretName: courier-console-tokens",
		"readOnly: true",
	} {
		if !strings.Contains(enabled, want) {
			t.Fatalf("console-enabled chart output is missing %q", want)
		}
	}

	// The console Deployment and its ClusterIP Service exist under the
	// documented names.
	consoleDeployment := findDocument(t, enabled, "kind: Deployment", "name: courier-console")
	if !strings.Contains(consoleDeployment, "runAsNonRoot: true") {
		t.Fatal("console Deployment does not carry the runAsNonRoot pod posture")
	}
	service := findDocument(t, enabled, "kind: Service", "name: courier-console")
	for _, want := range []string{"type: ClusterIP", "port: 80", "targetPort: 8084"} {
		if !strings.Contains(service, want) {
			t.Fatalf("console Service is missing %q:\n%s", want, service)
		}
	}

	// The manager Deployment keeps the name a one-controller release
	// renders, so enabling the console does not recreate it.
	findDocument(t, enabled, "kind: Deployment", "name: courier")

	// No Ingress anywhere: exposure is a deployment concern. Token mode
	// renders no ingress NetworkPolicy either: it authenticates a shared
	// token over the wire, not the network position.
	if strings.Contains(enabled, "kind: Ingress") {
		t.Fatal("console-enabled chart output unexpectedly contains an Ingress")
	}
	if strings.Contains(enabled, "kind: NetworkPolicy") {
		t.Fatal("token-mode console chart output unexpectedly contains a NetworkPolicy")
	}

	// The cookie posture is explicit in the render: the opt-out flips the
	// Deployment arg and nothing else.
	optOut := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.auth.cookieSecure=false",
	)...)
	if !strings.Contains(optOut, "--cookie-secure=false") {
		t.Fatal("console chart output did not carry the cookieSecure opt-out")
	}
	if strings.Contains(optOut, "--cookie-secure=true") {
		t.Fatal("cookieSecure opt-out render still carries the secure cookie arg")
	}
}

// TestChartOperatorConsoleTrustedProxy pins the values-driven --trusted-proxy
// injection and its raw-arg override: the per-client limits (login throttle,
// OIDC pending sign-ins) key on the TCP peer unless the deployment's proxies
// are named, and the raw arg wins when both are present.
func TestChartOperatorConsoleTrustedProxy(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	named := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set-json", `operatorConsole.auth.trustedProxy="10.0.0.0/8,192.168.0.0/16"`,
	)...)
	if !strings.Contains(named, "--trusted-proxy=10.0.0.0/8,192.168.0.0/16") {
		t.Fatal("console output is missing the values-driven --trusted-proxy")
	}

	unnamed := runHelm(t, chartDir, operatorConsoleRenderArgs()...)
	if strings.Contains(unnamed, "--trusted-proxy") {
		t.Fatal("console output carries --trusted-proxy without the value set")
	}

	overridden := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.auth.trustedProxy=10.0.0.0/8",
		"--set-string", "controllers.console.containers.console.args[0]=--trusted-proxy=172.16.0.0/12",
	)...)
	if strings.Contains(overridden, "--trusted-proxy=10.0.0.0/8") || !strings.Contains(overridden, "--trusted-proxy=172.16.0.0/12") {
		t.Fatal("the raw --trusted-proxy arg did not override the value")
	}
}

// operatorConsoleHeaderRenderArgs returns the helm template arguments that
// render a header-mode operator console with one proxy peer, extended with
// the caller's own --set arguments.
func operatorConsoleHeaderRenderArgs(extra ...string) []string {
	args := []string{"template", "courier", ".",
		"--set", "operatorConsole.enabled=true",
		"--set", "operatorConsole.auth.mode=header",
		"--set", "operatorConsole.auth.trustedHeader=X-Forwarded-User",
		"--set-json", `operatorConsole.auth.headerAllowedPeers=[{"namespaceSelector":{"kubernetes.io/metadata.name":"proxy-ns"},"podSelector":{"app.kubernetes.io/name":"oauth2-proxy"}}]`,
	}
	return append(args, extra...)
}

// TestChartOperatorConsoleHeaderModeNetworkPolicy covers the boundary the
// CHANGES_REQUESTED review of #821 requires: header mode trusts the identity
// header its source network carries, so the chart must enforce the
// proxy-only precondition rather than document it. The render pairs header
// mode with a default-deny-ingress NetworkPolicy selecting exactly the
// console pods and allowing exactly the configured peers: an in-cluster
// client outside those peers gets no route to the console, so a forged
// trusted header never reaches Identity.
func TestChartOperatorConsoleHeaderModeNetworkPolicy(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	header := runHelm(t, chartDir, operatorConsoleHeaderRenderArgs()...)

	// The trusted header arg replaces the secret-file args and no console
	// Secret volumes are rendered.
	for _, want := range []string{
		"--auth-mode=header",
		"--trusted-header=X-Forwarded-User",
	} {
		if !strings.Contains(header, want) {
			t.Fatalf("console header-mode chart output is missing %q", want)
		}
	}
	for _, unwanted := range []string{
		"--session-key-file",
		"--operator-tokens-file",
		"secretName: courier-console-session",
		"secretName: courier-console-tokens",
	} {
		if strings.Contains(header, unwanted) {
			t.Fatalf("console header-mode chart output unexpectedly contains %q", unwanted)
		}
	}

	policyDoc := findDocument(t, header, "kind: NetworkPolicy", "name: courier-console-header-ingress")
	var policy struct {
		Spec struct {
			PodSelector struct {
				MatchLabels map[string]string `json:"matchLabels"`
			} `json:"podSelector"`
			PolicyTypes []string `json:"policyTypes"`
			Ingress     []struct {
				From []struct {
					NamespaceSelector *struct {
						MatchLabels map[string]string `json:"matchLabels"`
					} `json:"namespaceSelector"`
					PodSelector *struct {
						MatchLabels map[string]string `json:"matchLabels"`
					} `json:"podSelector"`
				} `json:"from"`
				Ports []struct {
					Protocol string `json:"protocol"`
					Port     int64  `json:"port"`
				} `json:"ports"`
			} `json:"ingress"`
		} `json:"spec"`
	}
	if err := yaml.Unmarshal([]byte(policyDoc), &policy); err != nil {
		t.Fatalf("parse console NetworkPolicy: %v\n%s", err, policyDoc)
	}

	// The policy constrains ingress on the pods the console Deployment
	// actually runs, so the default-deny covers the workload, not a name.
	deploymentDoc := findDocument(t, header, "kind: Deployment", "name: courier-console")
	var deployment struct {
		Spec struct {
			Selector struct {
				MatchLabels map[string]string `json:"matchLabels"`
			} `json:"selector"`
		} `json:"spec"`
	}
	if err := yaml.Unmarshal([]byte(deploymentDoc), &deployment); err != nil {
		t.Fatalf("parse console Deployment: %v\n%s", err, deploymentDoc)
	}
	if !reflect.DeepEqual(policy.Spec.PodSelector.MatchLabels, deployment.Spec.Selector.MatchLabels) {
		t.Fatalf("NetworkPolicy podSelector %v does not match the console Deployment selector %v",
			policy.Spec.PodSelector.MatchLabels, deployment.Spec.Selector.MatchLabels)
	}

	if !reflect.DeepEqual(policy.Spec.PolicyTypes, []string{"Ingress"}) {
		t.Fatalf("NetworkPolicy policyTypes = %v, want exactly [Ingress]: the console's egress probe must stay open",
			policy.Spec.PolicyTypes)
	}

	// Exactly one rule, allowing exactly the configured peer to exactly the
	// console port: no empty from (all sources), no extra source, no
	// ipBlock. A client elsewhere in the cluster has no route that this
	// policy admits, so it cannot forge the identity header.
	if len(policy.Spec.Ingress) != 1 {
		t.Fatalf("NetworkPolicy carries %d ingress rules, want exactly 1", len(policy.Spec.Ingress))
	}
	rule := policy.Spec.Ingress[0]
	if len(rule.From) != 1 {
		t.Fatalf("ingress rule admits %d sources, want exactly 1", len(rule.From))
	}
	if rule.From[0].NamespaceSelector == nil ||
		!reflect.DeepEqual(rule.From[0].NamespaceSelector.MatchLabels, map[string]string{"kubernetes.io/metadata.name": "proxy-ns"}) {
		t.Fatalf("ingress rule namespaceSelector = %+v, want the configured proxy namespace", rule.From[0].NamespaceSelector)
	}
	if rule.From[0].PodSelector == nil ||
		!reflect.DeepEqual(rule.From[0].PodSelector.MatchLabels, map[string]string{"app.kubernetes.io/name": "oauth2-proxy"}) {
		t.Fatalf("ingress rule podSelector = %+v, want the configured proxy pods", rule.From[0].PodSelector)
	}
	if len(rule.Ports) != 1 || rule.Ports[0].Protocol != "TCP" || rule.Ports[0].Port != 8084 {
		t.Fatalf("ingress rule ports = %+v, want exactly TCP/8084", rule.Ports)
	}
	if strings.Contains(policyDoc, "ipBlock") {
		t.Fatal("console header NetworkPolicy admits an ipBlock")
	}

	// The port override moves the policy's allowed port with the bind,
	// probe, and Service target.
	overridden := runHelm(t, chartDir, operatorConsoleHeaderRenderArgs(
		"--set", "operatorConsole.port=9099",
	)...)
	overriddenPolicy := findDocument(t, overridden, "kind: NetworkPolicy", "name: courier-console-header-ingress")
	if !strings.Contains(overriddenPolicy, "port: 9099") {
		t.Fatalf("port override did not move the NetworkPolicy's allowed port:\n%s", overriddenPolicy)
	}

	// A raw --auth-mode override in the controller args cannot slip past the
	// boundary: the guards and the policy key off the mode the binary
	// actually runs. An args override to header mode without peers fails the
	// render even when operatorConsole.auth.mode stays token.
	overrideArgs := []string{
		"--set", "controllers.console.containers.console.args[0]=--auth-mode=header",
		"--set", "controllers.console.containers.console.args[1]=--trusted-header=X-Forwarded-User",
	}
	overriddenMode, err := runHelmOutput(t, chartDir, operatorConsoleRenderArgs(overrideArgs...)...)
	if err == nil || !strings.Contains(overriddenMode, "operatorConsole.auth.headerAllowedPeers") {
		t.Fatalf("expected an args-override header console without peers to fail on headerAllowedPeers, err = %v:\n%s", err, overriddenMode)
	}

	// With peers supplied, the same override gets its policy: the boundary
	// ships with the effective header mode, not only the values block.
	forced := runHelm(t, chartDir, operatorConsoleRenderArgs(append(overrideArgs,
		"--set-json", `operatorConsole.auth.headerAllowedPeers=[{"podSelector":{"app.kubernetes.io/name":"oauth2-proxy"}}]`,
	)...)...)
	paired := findDocument(t, forced, "kind: NetworkPolicy", "name: courier-console-header-ingress")
	if !strings.Contains(paired, "app.kubernetes.io/name: oauth2-proxy") {
		t.Fatalf("args-override header console policy is missing the configured peer:\n%s", paired)
	}
}

// TestChartOperatorConsoleHeaderToTokenArgsOverride covers the reverse
// args-override direction of the header-mode boundary test: values header
// mode with a raw --auth-mode=token override must render exactly the token
// console — the session-key and operator-tokens Secret mounts and flags, no
// trusted-header flag, no NetworkPolicy — and must fail the render when the
// token Secrets are missing, so the chart and the binary agree on which
// mode actually runs instead of rendering one that exits on startup.
func TestChartOperatorConsoleHeaderToTokenArgsOverride(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	overrideArgs := operatorConsoleHeaderRenderArgs(
		"--set", "controllers.console.containers.console.args[0]=--auth-mode=token",
	)

	// Without the token Secrets the render fails naming the missing value:
	// the effective token mode needs them even though the values block
	// still says header.
	out, err := runHelmOutput(t, chartDir, overrideArgs...)
	if err == nil || !strings.Contains(out, "operatorConsole.enabled requires operatorConsole.auth.sessionKeySecret") {
		t.Fatalf("expected a header-to-token args override without the token Secrets to fail on sessionKeySecret, err = %v:\n%s", err, out)
	}

	// With the Secrets supplied, the same override renders the full token
	// console: both Secret mounts and their file flags, no trusted-header
	// flag, and no NetworkPolicy.
	tokenized := runHelm(t, chartDir, append(overrideArgs,
		"--set", "operatorConsole.auth.sessionKeySecret=courier-console-session",
		"--set", "operatorConsole.auth.operatorTokensSecret=courier-console-tokens",
	)...)
	for _, want := range []string{
		"--session-key-file=/etc/courier/console/session-key",
		"--operator-tokens-file=/etc/courier/console/tokens",
		"secretName: courier-console-session",
		"secretName: courier-console-tokens",
	} {
		if !strings.Contains(tokenized, want) {
			t.Fatalf("header-to-token args-override console is missing %q:\n%s", want, tokenized)
		}
	}
	for _, unwanted := range []string{"--trusted-header", "kind: NetworkPolicy"} {
		if strings.Contains(tokenized, unwanted) {
			t.Fatalf("header-to-token args-override console unexpectedly contains %q:\n%s", unwanted, tokenized)
		}
	}
}

// TestChartTwoTokenConsoleArgsWinOverValues pins #1054 on the console: a
// double-dash two-token override (bare flag + separate value token) suppresses
// the values-derived console flags the same way the inline and single-dash
// spellings do.
func TestChartTwoTokenConsoleArgsWinOverValues(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	peers := []string{"--set-json", `operatorConsole.auth.headerAllowedPeers=[{"podSelector":{"app.kubernetes.io/name":"oauth2-proxy"}}]`}

	// auth-mode: a two-token --auth-mode override on a values token-mode console
	// renders the header console — no injected --auth-mode= and the header-ingress
	// boundary the mode requires. The chart only injects session-key and
	// operator-tokens flags while the effective mode is token (the same miss
	// that injects --auth-mode=token), so those absences add no coverage here.
	headerForced := runHelm(t, chartDir, operatorConsoleRenderArgs(append([]string{
		"--set-string", "controllers.console.containers.console.args[0]=--auth-mode",
		"--set-string", "controllers.console.containers.console.args[1]=header",
		"--set-string", "controllers.console.containers.console.args[2]=--trusted-header=X-Lab-User",
	}, peers...)...)...)
	authModeDeployment := findDocument(t, headerForced, "kind: Deployment", "name: courier-console")
	if strings.Contains(authModeDeployment, "--auth-mode=") {
		t.Fatalf("two-token --auth-mode override did not suppress the values-derived --auth-mode flag:\n%s", authModeDeployment)
	}
	if count := strings.Count(authModeDeployment, "--auth-mode"); count != 1 {
		t.Fatalf("two-token --auth-mode produced %d mentions in the console Deployment, want exactly 1:\n%s", count, authModeDeployment)
	}
	if !strings.Contains(headerForced, "name: courier-console-header-ingress") {
		t.Fatalf("two-token --auth-mode header console rendered no header-ingress boundary:\n%s", headerForced)
	}

	// trusted-header: a two-token --trusted-header override on a values header
	// console replaces the values-derived flag instead of being shadowed by it.
	headerRaw := runHelm(t, chartDir, operatorConsoleHeaderRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--trusted-header",
		"--set-string", "controllers.console.containers.console.args[1]=X-Proxy-User",
	)...)
	trustedHeaderDeployment := findDocument(t, headerRaw, "kind: Deployment", "name: courier-console")
	if strings.Contains(trustedHeaderDeployment, "--trusted-header=") {
		t.Fatalf("two-token --trusted-header override did not suppress the values-derived flag:\n%s", trustedHeaderDeployment)
	}
	if count := strings.Count(trustedHeaderDeployment, "--trusted-header"); count != 1 {
		t.Fatalf("two-token --trusted-header produced %d mentions in the console Deployment, want exactly 1:\n%s", count, trustedHeaderDeployment)
	}
	if !strings.Contains(headerRaw, "name: courier-console-header-ingress") {
		t.Fatalf("two-token --trusted-header header console rendered no header-ingress boundary:\n%s", headerRaw)
	}

	// backend-url and forge-base-url: two-token overrides beat the values-derived
	// flags instead of being shadowed by appended chart flags.
	urlsOverridden := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.backendURL=http://courier-main.ns.svc",
		"--set", "operatorConsole.forgeURL=http://forge.internal",
		"--set-string", "controllers.console.containers.console.args[0]=--backend-url",
		"--set-string", "controllers.console.containers.console.args[1]=http://raw-backend",
		"--set-string", "controllers.console.containers.console.args[2]=--forge-base-url",
		"--set-string", "controllers.console.containers.console.args[3]=http://raw-forge",
	)...)
	urlsDeployment := findDocument(t, urlsOverridden, "kind: Deployment", "name: courier-console")
	if strings.Contains(urlsDeployment, "--backend-url=http://courier-main.ns.svc") || strings.Contains(urlsDeployment, "--forge-base-url=http://forge.internal") {
		t.Fatalf("two-token URL overrides did not suppress the values-derived flags:\n%s", urlsDeployment)
	}
	if count := strings.Count(urlsDeployment, "--backend-url"); count != 1 {
		t.Fatalf("two-token --backend-url produced %d mentions in the console Deployment, want exactly 1:\n%s", count, urlsDeployment)
	}
	if count := strings.Count(urlsDeployment, "--forge-base-url"); count != 1 {
		t.Fatalf("two-token --forge-base-url produced %d mentions in the console Deployment, want exactly 1:\n%s", count, urlsDeployment)
	}
	if !strings.Contains(urlsDeployment, "http://raw-backend") || !strings.Contains(urlsDeployment, "http://raw-forge") {
		t.Fatalf("two-token URL overrides are missing from the console args:\n%s", urlsDeployment)
	}

	// bind: a two-token --bind suppresses the port-derived flag. The chart
	// derives the Service targetPort and probes from operatorConsole.port, so
	// set it to the same value and the render stays internally consistent.
	bindOverride := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.port=9999",
		"--set-string", "controllers.console.containers.console.args[0]=--bind",
		"--set-string", "controllers.console.containers.console.args[1]=:9999",
	)...)
	if strings.Contains(bindOverride, "--bind=:9999") {
		t.Fatalf("two-token bind override did not suppress the port-derived flag:\n%s", bindOverride)
	}
	bindDeployment := findDocument(t, bindOverride, "kind: Deployment", "name: courier-console")
	if count := strings.Count(bindDeployment, "--bind"); count != 1 {
		t.Fatalf("two-token --bind produced %d mentions in the console Deployment, want exactly 1:\n%s", count, bindDeployment)
	}
	if !nextArgTokenIs(consoleContainerArgs(t, bindOverride), "--bind", ":9999") {
		t.Fatalf("two-token --bind value token :9999 does not follow the flag:\n%s", bindOverride)
	}

	// session-key-file and operator-tokens-file at the canonical paths in the
	// split-value spelling: the bare flag consumes the next argument, so the
	// chart appends no values-derived duplicate — exactly one occurrence each.
	credentialFiles := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--session-key-file",
		"--set-string", "controllers.console.containers.console.args[1]=/etc/courier/console/session-key",
		"--set-string", "controllers.console.containers.console.args[2]=--operator-tokens-file",
		"--set-string", "controllers.console.containers.console.args[3]=/etc/courier/console/tokens",
	)...)
	credentialDeployment := findDocument(t, credentialFiles, "kind: Deployment", "name: courier-console")
	for _, pin := range [][2]string{
		{"--session-key-file", "/etc/courier/console/session-key"},
		{"--operator-tokens-file", "/etc/courier/console/tokens"},
	} {
		flag, token := pin[0], pin[1]
		if n := strings.Count(credentialDeployment, flag); n != 1 {
			t.Fatalf("split-value raw %s rendered %d occurrences, want exactly 1 (no values-derived duplicate):\n%s", flag, n, credentialDeployment)
		}
		if !nextArgTokenIs(consoleContainerArgs(t, credentialFiles), flag, token) {
			t.Fatalf("split-value raw %s value token %s does not follow the flag:\n%s", flag, token, credentialDeployment)
		}
	}

	// contribute-token-file and readapi-token-file at the canonical paths in the
	// split-value spelling: the bare flag consumes the next argument, so the
	// chart appends no values-derived duplicate — exactly one occurrence each.
	contributeFiles := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contribute.url=http://courier-contribute-api",
		"--set", "operatorConsole.contribute.tokenSecret=contribute-token",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-token-file",
		"--set-string", "controllers.console.containers.console.args[1]=/etc/courier/console/contribute-token",
	)...)
	contributeDeployment := findDocument(t, contributeFiles, "kind: Deployment", "name: courier-console")
	if n := strings.Count(contributeDeployment, "--contribute-token-file"); n != 1 {
		t.Fatalf("split-value raw --contribute-token-file rendered %d occurrences, want exactly 1 (no values-derived duplicate):\n%s", n, contributeDeployment)
	}
	if !nextArgTokenIs(consoleContainerArgs(t, contributeFiles), "--contribute-token-file", "/etc/courier/console/contribute-token") {
		t.Fatalf("split-value raw --contribute-token-file value token does not follow the flag:\n%s", contributeDeployment)
	}

	readAPI := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.readAPITokenSecret=courier-readapi-token",
		"--set-string", "controllers.console.containers.console.args[0]=--readapi-token-file",
		"--set-string", "controllers.console.containers.console.args[1]=/etc/courier/console/readapi-token",
	)...)
	readAPIDeployment := findDocument(t, readAPI, "kind: Deployment", "name: courier-console")
	if n := strings.Count(readAPIDeployment, "--readapi-token-file"); n != 1 {
		t.Fatalf("split-value raw --readapi-token-file rendered %d occurrences, want exactly 1 (no values-derived duplicate):\n%s", n, readAPIDeployment)
	}
	if !nextArgTokenIs(consoleContainerArgs(t, readAPI), "--readapi-token-file", "/etc/courier/console/readapi-token") {
		t.Fatalf("split-value raw --readapi-token-file value token does not follow the flag:\n%s", readAPIDeployment)
	}

	// cookie-secure is a boolean: a bare --cookie-secure records a value and
	// consumes nothing, so it suppresses the derived --cookie-secure= flag
	// without swallowing the next flag, and the inline --bind suppresses too.
	// operatorConsole.port matches the inline bind so the Service targetPort
	// and probes derived from it keep routing to the port the binary binds.
	cookieSet := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.port=9999",
		"--set-string", "controllers.console.containers.console.args[0]=--cookie-secure",
		"--set-string", "controllers.console.containers.console.args[1]=--bind=:9999",
	)...)
	if strings.Contains(cookieSet, "--cookie-secure=") {
		t.Fatalf("bare --cookie-secure did not suppress the derived --cookie-secure flag:\n%s", cookieSet)
	}
	cookieDeployment := findDocument(t, cookieSet, "kind: Deployment", "name: courier-console")
	if count := strings.Count(cookieDeployment, "--bind"); count != 1 {
		t.Fatalf("bare boolean --cookie-secure swallowed the next flag: --bind produced %d mentions in the console Deployment, want exactly 1:\n%s", count, cookieDeployment)
	}
	if count := strings.Count(cookieDeployment, "--cookie-secure"); count != 1 {
		t.Fatalf("bare --cookie-secure produced %d mentions in the console Deployment, want exactly 1:\n%s", count, cookieDeployment)
	}
}

// TestChartOperatorConsoleSingleDashRawArgOverrides covers the single-dash
// spellings Go's flag parser accepts for every raw console flag the enabled
// path resolves: auth-mode, trusted-header, session-key-file,
// operator-tokens-file, backend-url, forge-base-url, readapi-token-file,
// bind, and cookie-secure. A -flag, -flag=value, or bare -flag that consumes
// the next argument must drive the mode guards, injection suppression, and
// Secret mounts exactly as the --flag spellings do, mirroring the single-dash
// cases the contribute pairs earned in #968 and #969.
func TestChartOperatorConsoleSingleDashRawArgOverrides(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	peers := []string{"--set-json", `operatorConsole.auth.headerAllowedPeers=[{"podSelector":{"app.kubernetes.io/name":"oauth2-proxy"}}]`}

	// A single-dash -auth-mode=header override on a values token-mode console
	// renders the header console: no session-key or operator-tokens flags or
	// Secret mounts, no injected --auth-mode= or --trusted-header= because
	// the raw args already carry both, and the header-ingress NetworkPolicy
	// the effective mode requires.
	headerForced := runHelm(t, chartDir, operatorConsoleRenderArgs(append([]string{
		"--set-string", "controllers.console.containers.console.args[0]=-auth-mode=header",
		"--set-string", "controllers.console.containers.console.args[1]=-trusted-header=X-Lab-User",
	}, peers...)...)...)
	for _, unwanted := range []string{
		"--auth-mode=",
		"--trusted-header=",
		"--session-key-file",
		"--operator-tokens-file",
		"secretName: courier-console-session",
		"secretName: courier-console-tokens",
	} {
		if strings.Contains(headerForced, unwanted) {
			t.Fatalf("single-dash header-override console unexpectedly contains %q:\n%s", unwanted, headerForced)
		}
	}
	if !strings.Contains(headerForced, "name: courier-console-header-ingress") {
		t.Fatalf("single-dash header-override console rendered no header-ingress boundary:\n%s", headerForced)
	}

	// The boundary follows the single-dash mode: without peers the same
	// override fails the render, even though operatorConsole.auth.mode in
	// values still says token.
	out, err := runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=-auth-mode=header",
		"--set-string", "controllers.console.containers.console.args[1]=-trusted-header=X-Lab-User",
	)...)
	if err == nil || !strings.Contains(out, "operatorConsole.auth.headerAllowedPeers") {
		t.Fatalf("single-dash header override without peers render error = %v, want the headerAllowedPeers guard:\n%s", err, out)
	}

	// A bare -auth-mode consumes the next argument as its value, so the two
	// argument spelling runs the same header console the = spelling does.
	bareHeader := runHelm(t, chartDir, operatorConsoleRenderArgs(append([]string{
		"--set-string", "controllers.console.containers.console.args[0]=-auth-mode",
		"--set-string", "controllers.console.containers.console.args[1]=header",
		"--set-string", "controllers.console.containers.console.args[2]=-trusted-header=X-Lab-User",
	}, peers...)...)...)
	if strings.Contains(bareHeader, "--session-key-file") || !strings.Contains(bareHeader, "name: courier-console-header-ingress") {
		t.Fatalf("bare single-dash -auth-mode did not render the header console:\n%s", bareHeader)
	}

	// Last occurrence wins across spellings: a single-dash -auth-mode=token
	// behind a double-dash --auth-mode=header override runs the token
	// console, so the chart mounts the token Secrets and renders no policy.
	lastWins := runHelm(t, chartDir, operatorConsoleHeaderRenderArgs(
		"--set", "operatorConsole.auth.sessionKeySecret=courier-console-session",
		"--set", "operatorConsole.auth.operatorTokensSecret=courier-console-tokens",
		"--set-string", "controllers.console.containers.console.args[0]=--auth-mode=header",
		"--set-string", "controllers.console.containers.console.args[1]=-auth-mode=token",
	)...)
	for _, want := range []string{
		"--session-key-file=/etc/courier/console/session-key",
		"--operator-tokens-file=/etc/courier/console/tokens",
		"secretName: courier-console-session",
	} {
		if !strings.Contains(lastWins, want) {
			t.Fatalf("single-dash last-wins token override is missing %q:\n%s", want, lastWins)
		}
	}
	if strings.Contains(lastWins, "kind: NetworkPolicy") {
		t.Fatalf("single-dash last-wins token override still rendered the header boundary:\n%s", lastWins)
	}

	// A bare -auth-mode consumes the next argument whatever it looks like,
	// so a following dash-prefixed flag becomes its value and the mode is
	// the invalid string the binary would exit on: fail the render.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=-auth-mode",
		"--set-string", "controllers.console.containers.console.args[1]=-trusted-header=X-Lab-User",
	)...)
	if err == nil || !strings.Contains(out, "must be token, header, or oidc") {
		t.Fatalf("bare -auth-mode swallowing a dash-prefixed flag render error = %v, want the mode guard:\n%s", err, out)
	}

	// The blocking configuration: values header mode without a
	// trustedHeader, the header supplied only by a single-dash raw arg. The
	// binary runs this configuration, so the render must succeed and let the
	// raw arg carry the header instead of injecting one.
	rawHeaderOnly := runHelm(t, chartDir, append([]string{
		"template", "courier", ".",
		"--set", "operatorConsole.enabled=true",
		"--set", "operatorConsole.auth.mode=header",
		"--set-string", "controllers.console.containers.console.args[0]=-trusted-header=X-Proxy-User",
	}, peers...)...)
	if strings.Contains(rawHeaderOnly, "--trusted-header=") || strings.Contains(rawHeaderOnly, "--session-key-file") {
		t.Fatalf("single-dash trusted-header override did not clear the header-mode guard:\n%s", rawHeaderOnly)
	}
	if !strings.Contains(rawHeaderOnly, "-trusted-header=X-Proxy-User") || !strings.Contains(rawHeaderOnly, "name: courier-console-header-ingress") {
		t.Fatalf("single-dash trusted-header override dropped the raw arg or the boundary:\n%s", rawHeaderOnly)
	}

	// A single-dash session-key-file or operator-tokens-file at the
	// canonical path suppresses the values-derived flag while the mode's
	// Secret mounts stay: the chart no longer appends a flag that would win
	// over the raw one. A non-canonical path fails the render instead; the
	// canonical-path guard test owns that case.
	customFiles := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=-session-key-file=/etc/courier/console/session-key",
		"--set-string", "controllers.console.containers.console.args[1]=-operator-tokens-file=/etc/courier/console/tokens",
	)...)
	customDeployment := findDocument(t, customFiles, "kind: Deployment", "name: courier-console")
	for _, unwanted := range []string{
		"--session-key-file=/etc/courier/console/session-key",
		"--operator-tokens-file=/etc/courier/console/tokens",
	} {
		if strings.Contains(customDeployment, unwanted) {
			t.Fatalf("single-dash file override did not suppress %q:\n%s", unwanted, customDeployment)
		}
	}
	for _, want := range []string{
		"-session-key-file=/etc/courier/console/session-key",
		"-operator-tokens-file=/etc/courier/console/tokens",
		"secretName: courier-console-session",
	} {
		if !strings.Contains(customDeployment, want) {
			t.Fatalf("single-dash file override is missing %q:\n%s", want, customDeployment)
		}
	}

	// Single-dash backend and forge URL overrides beat the values-derived
	// flags instead of being shadowed by appended chart flags.
	urlsOverridden := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.backendURL=http://courier-main.ns.svc",
		"--set", "operatorConsole.forgeURL=http://forge.internal",
		"--set-string", "controllers.console.containers.console.args[0]=-backend-url=http://raw-backend",
		"--set-string", "controllers.console.containers.console.args[1]=-forge-base-url=http://raw-forge",
	)...)
	urlsDeployment := findDocument(t, urlsOverridden, "kind: Deployment", "name: courier-console")
	if strings.Contains(urlsDeployment, "--backend-url=http://courier-main.ns.svc") || strings.Contains(urlsDeployment, "--forge-base-url=http://forge.internal") {
		t.Fatalf("single-dash URL overrides did not suppress the values-derived flags:\n%s", urlsDeployment)
	}
	if !strings.Contains(urlsDeployment, "-backend-url=http://raw-backend") || !strings.Contains(urlsDeployment, "-forge-base-url=http://raw-forge") {
		t.Fatalf("single-dash URL overrides are missing from the console args:\n%s", urlsDeployment)
	}

	// A single-dash readapi token file at the canonical path suppresses the
	// values-derived flag the readAPITokenSecret injection would have added.
	readAPI := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.readAPITokenSecret=courier-readapi-token",
		"--set-string", "controllers.console.containers.console.args[0]=-readapi-token-file=/etc/courier/console/readapi-token",
	)...)
	readAPIDeployment := findDocument(t, readAPI, "kind: Deployment", "name: courier-console")
	if strings.Contains(readAPIDeployment, "--readapi-token-file=/etc/courier/console/readapi-token") {
		t.Fatalf("single-dash readapi token file did not suppress the values-derived flag:\n%s", readAPIDeployment)
	}
	if !strings.Contains(readAPIDeployment, "-readapi-token-file=/etc/courier/console/readapi-token") {
		t.Fatalf("single-dash readapi token file is missing from the console args:\n%s", readAPIDeployment)
	}

	// A single-dash bind at operatorConsole.port suppresses the
	// port-derived flag: the binary binds the operator's address, not an
	// appended flag.
	bindOverride := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.port=9999",
		"--set-string", "controllers.console.containers.console.args[0]=-bind=:9999",
	)...)
	if strings.Contains(bindOverride, "--bind=:9999") || !strings.Contains(bindOverride, "-bind=:9999") {
		t.Fatalf("single-dash bind override did not suppress the port-derived flag:\n%s", bindOverride)
	}

	// cookie-secure is a boolean: a bare -cookie-secure records a value and
	// consumes nothing, so it suppresses the derived --cookie-secure= flag
	// without swallowing the next flag, and the = spelling suppresses too.
	for _, cookieArg := range []string{"-cookie-secure", "-cookie-secure=false"} {
		cookieSet := runHelm(t, chartDir, operatorConsoleRenderArgs(
			"--set-string", "controllers.console.containers.console.args[0]="+cookieArg,
			"--set-string", "controllers.console.containers.console.args[1]=-bind=:8084",
		)...)
		if strings.Contains(cookieSet, "--cookie-secure") {
			t.Fatalf("raw %q did not suppress the derived --cookie-secure flag:\n%s", cookieArg, cookieSet)
		}
		if strings.Contains(cookieSet, "--bind=:8084") {
			t.Fatalf("bare boolean %q swallowed the next flag:\n%s", cookieArg, cookieSet)
		}
	}
}

// TestChartOperatorConsoleCredentialFileCanonicalPath covers the
// render-time guard on raw credential-file args: the chart mounts the
// session key and operator tokens Secrets at exactly one path each, so a
// raw --session-key-file or --operator-tokens-file arg naming any other
// path fails the render with the canonical path named, in both Go flag
// spellings and in the split-value spelling, while the canonical path
// renders and suppresses the values-derived flag.
func TestChartOperatorConsoleCredentialFileCanonicalPath(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	for _, spelling := range []string{"-", "--"} {
		out, err := runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
			"--set-string", "controllers.console.containers.console.args[0]="+spelling+"session-key-file=/custom/session-key",
		)...)
		if err == nil || !strings.Contains(out, "/etc/courier/console/session-key") {
			t.Fatalf("raw %ssession-key-file=/custom render error = %v, want the canonical-path guard:\n%s", spelling, err, out)
		}
		out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
			"--set-string", "controllers.console.containers.console.args[0]="+spelling+"operator-tokens-file=/custom/tokens",
		)...)
		if err == nil || !strings.Contains(out, "/etc/courier/console/tokens") {
			t.Fatalf("raw %soperator-tokens-file=/custom render error = %v, want the canonical-path guard:\n%s", spelling, err, out)
		}
	}

	// The split-value spelling resolves the same way: the bare flag
	// consumes the next argument whatever it looks like, and the parsed
	// path fails the guard.
	out, err := runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--session-key-file",
		"--set-string", "controllers.console.containers.console.args[1]=/custom/session-key",
	)...)
	if err == nil || !strings.Contains(out, "/etc/courier/console/session-key") {
		t.Fatalf("split-value raw --session-key-file render error = %v, want the canonical-path guard:\n%s", err, out)
	}

	// An empty value names no path either: the flag parses, points the
	// binary at nothing, and the guard names the canonical path.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--session-key-file=",
	)...)
	if err == nil || !strings.Contains(out, "/etc/courier/console/session-key") {
		t.Fatalf("empty raw --session-key-file render error = %v, want the canonical-path guard:\n%s", err, out)
	}

	// The canonical path renders: the raw args stay, the values-derived
	// duplicate is suppressed (exactly one occurrence of each flag), and
	// the token-mode Secret mounts stay.
	canonical := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--session-key-file=/etc/courier/console/session-key",
		"--set-string", "controllers.console.containers.console.args[1]=--operator-tokens-file=/etc/courier/console/tokens",
	)...)
	deployment := findDocument(t, canonical, "kind: Deployment", "name: courier-console")
	for _, want := range []string{
		"--session-key-file=/etc/courier/console/session-key",
		"--operator-tokens-file=/etc/courier/console/tokens",
		"secretName: courier-console-session",
		"secretName: courier-console-tokens",
	} {
		if !strings.Contains(deployment, want) {
			t.Fatalf("canonical raw credential files did not render %q:\n%s", want, deployment)
		}
	}
	for _, flag := range []string{"--session-key-file=", "--operator-tokens-file="} {
		if n := strings.Count(deployment, flag); n != 1 {
			t.Fatalf("canonical raw credential file rendered %d occurrences of %q, want exactly 1 (no values-derived duplicate):\n%s", n, flag, deployment)
		}
	}
}

// TestChartOperatorConsoleTokenFileCanonicalPath covers the render-time
// guard on raw token-file args: the chart mounts the contribution token and
// the read API token Secrets at exactly one path each, so a raw
// --contribute-token-file or --readapi-token-file arg naming any other path
// fails the render with the canonical path named, in both Go flag spellings
// and in the split-value spelling, while the canonical path renders and
// suppresses the values-derived flag.
func TestChartOperatorConsoleTokenFileCanonicalPath(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	contributeValues := []string{
		"--set", "operatorConsole.contribute.url=http://courier-contribute-api",
		"--set", "operatorConsole.contribute.tokenSecret=contribute-token",
	}
	readAPIValues := []string{
		"--set", "operatorConsole.readAPITokenSecret=courier-readapi-token",
	}

	for _, spelling := range []string{"-", "--"} {
		out, err := runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(append([]string{}, contributeValues...),
			"--set-string", "controllers.console.containers.console.args[0]="+spelling+"contribute-token-file=/custom/contribute-token")...)...)
		if err == nil || !strings.Contains(out, "canonical path /etc/courier/console/contribute-token") {
			t.Fatalf("raw %scontribute-token-file=/custom render error = %v, want the canonical-path guard:\n%s", spelling, err, out)
		}
		out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(append([]string{}, readAPIValues...),
			"--set-string", "controllers.console.containers.console.args[0]="+spelling+"readapi-token-file=/custom/readapi-token")...)...)
		if err == nil || !strings.Contains(out, "canonical path /etc/courier/console/readapi-token") {
			t.Fatalf("raw %sreadapi-token-file=/custom render error = %v, want the canonical-path guard:\n%s", spelling, err, out)
		}
	}

	// The split-value spelling resolves the same way: the bare flag
	// consumes the next argument whatever it looks like, and the parsed
	// path fails the guard.
	out, err := runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(append([]string{}, contributeValues...),
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-token-file",
		"--set-string", "controllers.console.containers.console.args[1]=/custom/contribute-token")...)...)
	if err == nil || !strings.Contains(out, "canonical path /etc/courier/console/contribute-token") {
		t.Fatalf("split-value raw --contribute-token-file render error = %v, want the canonical-path guard:\n%s", err, out)
	}
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(append([]string{}, readAPIValues...),
		"--set-string", "controllers.console.containers.console.args[0]=--readapi-token-file",
		"--set-string", "controllers.console.containers.console.args[1]=/custom/readapi-token")...)...)
	if err == nil || !strings.Contains(out, "canonical path /etc/courier/console/readapi-token") {
		t.Fatalf("split-value raw --readapi-token-file render error = %v, want the canonical-path guard:\n%s", err, out)
	}

	// The canonical paths render: the raw args stay, the values-derived
	// duplicates are suppressed (exactly one occurrence of each flag), and
	// the Secret mounts stay.
	canonicalContribute := runHelm(t, chartDir, operatorConsoleRenderArgs(append(append([]string{}, contributeValues...),
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-token-file=/etc/courier/console/contribute-token")...)...)
	contributeDeployment := findDocument(t, canonicalContribute, "kind: Deployment", "name: courier-console")
	for _, want := range []string{
		"--contribute-token-file=/etc/courier/console/contribute-token",
		"mountPath: /etc/courier/console/contribute-token",
	} {
		if !strings.Contains(contributeDeployment, want) {
			t.Fatalf("canonical raw contribute token file did not render %q:\n%s", want, contributeDeployment)
		}
	}
	if n := strings.Count(contributeDeployment, "--contribute-token-file="); n != 1 {
		t.Fatalf("canonical raw contribute token file rendered %d occurrences of %q, want exactly 1 (no values-derived duplicate):\n%s", n, "--contribute-token-file=", contributeDeployment)
	}

	canonicalReadAPI := runHelm(t, chartDir, operatorConsoleRenderArgs(append(append([]string{}, readAPIValues...),
		"--set-string", "controllers.console.containers.console.args[0]=--readapi-token-file=/etc/courier/console/readapi-token")...)...)
	readAPIDeployment := findDocument(t, canonicalReadAPI, "kind: Deployment", "name: courier-console")
	for _, want := range []string{
		"--readapi-token-file=/etc/courier/console/readapi-token",
		"mountPath: /etc/courier/console/readapi-token",
	} {
		if !strings.Contains(readAPIDeployment, want) {
			t.Fatalf("canonical raw read API token file did not render %q:\n%s", want, readAPIDeployment)
		}
	}
	if n := strings.Count(readAPIDeployment, "--readapi-token-file="); n != 1 {
		t.Fatalf("canonical raw read API token file rendered %d occurrences of %q, want exactly 1 (no values-derived duplicate):\n%s", n, "--readapi-token-file=", readAPIDeployment)
	}

	// An empty value names no path: the flag parses, points the binary at
	// nothing, and the guard names the canonical path.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(append([]string{}, readAPIValues...),
		"--set-string", "controllers.console.containers.console.args[0]=--readapi-token-file=",
	)...)...)
	if err == nil || !strings.Contains(out, "canonical path /etc/courier/console/readapi-token") {
		t.Fatalf("empty raw --readapi-token-file render error = %v, want the canonical-path guard:\n%s", err, out)
	}

	// The canonical path is the chart's mount path, so a raw token-file arg
	// also needs the Secret the chart mounts it from: without it the binary
	// reads a file the chart never mounted and exits at startup.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contribute.url=http://courier-contribute-api",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-token-file=/etc/courier/console/contribute-token",
	)...)
	if err == nil || !strings.Contains(out, "operatorConsole.contribute.tokenSecret must be set with a raw --contribute-token-file arg") {
		t.Fatalf("canonical raw contribute token file without tokenSecret render error = %v, want the mount-availability guard:\n%s", err, out)
	}
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--readapi-token-file=/etc/courier/console/readapi-token",
	)...)
	if err == nil || !strings.Contains(out, "operatorConsole.readAPITokenSecret must be set with a raw --readapi-token-file arg") {
		t.Fatalf("canonical raw read API token file without readAPITokenSecret render error = %v, want the mount-availability guard:\n%s", err, out)
	}
}

// TestChartOperatorConsoleRawArgParseBoundary covers the render-time guard
// on parse boundaries in a values-enabled console's raw args: Go stops flag
// parsing at a positional argument or --, so every values-derived flag the
// chart appends lands behind where courier-console stops parsing, and the
// render fails instead of shipping a console that starts on its own
// defaults. A bare value-taking flag consumes its next argument whatever
// it looks like, so a split value is not a boundary.
func TestChartOperatorConsoleRawArgParseBoundary(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	for _, boundary := range []string{"positional", "--", "-"} {
		out, err := runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
			"--set-string", "controllers.console.containers.console.args[0]="+boundary,
		)...)
		if err == nil || !strings.Contains(out, "carry a positional argument or --") {
			t.Fatalf("console raw args ending at %q render error = %v, want the boundary guard:\n%s", boundary, err, out)
		}
	}

	// The boundary fails the render wherever it sits: flags parsed before
	// it do not make the flags appended after it reachable.
	out, err := runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--cookie-secure=false",
		"--set-string", "controllers.console.containers.console.args[1]=positional",
	)...)
	if err == nil || !strings.Contains(out, "carry a positional argument or --") {
		t.Fatalf("console boundary after a parsed flag render error = %v, want the boundary guard:\n%s", err, out)
	}

	// A bare value-taking flag consumes the next argument, so --bind's
	// value is not a boundary: the console parses the whole list and the
	// render succeeds with the values-derived flags appended after it.
	splitValue := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--bind",
		"--set-string", "controllers.console.containers.console.args[1]=:8084",
	)...)
	splitDeployment := findDocument(t, splitValue, "kind: Deployment", "name: courier-console")
	if !strings.Contains(splitDeployment, "- --bind") || !strings.Contains(splitDeployment, "- :8084") || !strings.Contains(splitDeployment, "--auth-mode=token") {
		t.Fatalf("console split-value arg is not a boundary:\n%s", splitDeployment)
	}
}

// TestChartOperatorConsoleRejectsIncompleteConfiguration covers the
// render-time guards: an enabled console without the required secret
// references for its chosen auth mode fails the render naming the missing
// value, so the misconfiguration surfaces at upgrade time.
func TestChartOperatorConsoleRejectsIncompleteConfiguration(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	cases := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "token mode without the session key secret",
			args: []string{
				"--set", "operatorConsole.enabled=true",
				"--set", "operatorConsole.auth.operatorTokensSecret=courier-console-tokens",
			},
			want: "operatorConsole.enabled requires operatorConsole.auth.sessionKeySecret",
		},
		{
			name: "token mode without the operator tokens secret",
			args: []string{
				"--set", "operatorConsole.enabled=true",
				"--set", "operatorConsole.auth.sessionKeySecret=courier-console-session",
			},
			want: "operatorConsole.enabled requires operatorConsole.auth.operatorTokensSecret",
		},
		{
			name: "header mode without the trusted header",
			args: []string{
				"--set", "operatorConsole.enabled=true",
				"--set", "operatorConsole.auth.mode=header",
			},
			want: "operatorConsole.enabled requires operatorConsole.auth.trustedHeader",
		},
		{
			name: "header mode without allowed peers",
			args: []string{
				"--set", "operatorConsole.enabled=true",
				"--set", "operatorConsole.auth.mode=header",
				"--set", "operatorConsole.auth.trustedHeader=X-Forwarded-User",
			},
			want: "operatorConsole.auth.headerAllowedPeers",
		},
		{
			name: "header mode with an unknown peer selector key",
			args: []string{
				"--set", "operatorConsole.enabled=true",
				"--set", "operatorConsole.auth.mode=header",
				"--set", "operatorConsole.auth.trustedHeader=X-Forwarded-User",
				"--set-json", `operatorConsole.auth.headerAllowedPeers=[{"podSelectors":{"app.kubernetes.io/name":"proxy"}}]`,
			},
			want: `headerAllowedPeers entry key "podSelectors" is not namespaceSelector or podSelector`,
		},
		{
			name: "header mode with an empty peer selector",
			args: []string{
				"--set", "operatorConsole.enabled=true",
				"--set", "operatorConsole.auth.mode=header",
				"--set", "operatorConsole.auth.trustedHeader=X-Forwarded-User",
				"--set-json", `operatorConsole.auth.headerAllowedPeers=[{"namespaceSelector":{}}]`,
			},
			want: "must carry at least one label",
		},
		{
			name: "non-boolean cookieSecure",
			args: []string{
				"--set", "operatorConsole.enabled=true",
				"--set", "operatorConsole.auth.sessionKeySecret=courier-console-session",
				"--set", "operatorConsole.auth.operatorTokensSecret=courier-console-tokens",
				"--set", "operatorConsole.auth.cookieSecure=maybe",
			},
			want: "operatorConsole.auth.cookieSecure must be a boolean",
		},
		{
			name: "header values overridden to token mode without the token secrets",
			args: []string{
				"--set", "operatorConsole.enabled=true",
				"--set", "operatorConsole.auth.mode=header",
				"--set", "operatorConsole.auth.trustedHeader=X-Forwarded-User",
				"--set", "controllers.console.containers.console.args[0]=--auth-mode=token",
			},
			want: "operatorConsole.enabled requires operatorConsole.auth.sessionKeySecret",
		},
		{
			name: "token values overridden to header mode without a trusted header",
			args: []string{
				"--set", "operatorConsole.enabled=true",
				"--set", "operatorConsole.auth.sessionKeySecret=courier-console-session",
				"--set", "operatorConsole.auth.operatorTokensSecret=courier-console-tokens",
				"--set", "controllers.console.containers.console.args[0]=--auth-mode=header",
			},
			want: "operatorConsole.enabled requires operatorConsole.auth.trustedHeader",
		},
		{
			name: "unknown auth mode via raw args override",
			args: []string{
				"--set", "operatorConsole.enabled=true",
				"--set", "operatorConsole.auth.sessionKeySecret=courier-console-session",
				"--set", "operatorConsole.auth.operatorTokensSecret=courier-console-tokens",
				"--set", "controllers.console.containers.console.args[0]=--auth-mode=cookie",
			},
			want: "must be token, header, or oidc",
		},
		{
			name: "unknown auth mode",
			args: []string{
				"--set", "operatorConsole.enabled=true",
				"--set", "operatorConsole.auth.mode=cookie",
				"--set", "operatorConsole.auth.sessionKeySecret=courier-console-session",
				"--set", "operatorConsole.auth.operatorTokensSecret=courier-console-tokens",
			},
			want: "must be token, header, or oidc",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fullArgs := append([]string{"template", "courier", "."}, testCase.args...)
			out, err := runHelmOutput(t, chartDir, fullArgs...)
			if err == nil {
				t.Fatalf("expected helm template to fail, but it succeeded:\n%s", out)
			}
			if !strings.Contains(out, testCase.want) {
				t.Fatalf("helm template failed without the expected message %q:\n%s", testCase.want, out)
			}
		})
	}
}

// operatorConsoleOIDCRenderArgs returns the helm template arguments that
// render an oidc-mode operator console with the provider fields every oidc
// render needs (the authorization source is the caller's: a subject allowlist
// or a group claim with allowed groups), extended with the caller's own
// arguments.
func operatorConsoleOIDCRenderArgs(extra ...string) []string {
	args := []string{"template", "courier", ".",
		"--set", "operatorConsole.enabled=true",
		"--set", "operatorConsole.auth.mode=oidc",
		"--set", "operatorConsole.auth.sessionKeySecret=courier-console-session",
		"--set", "operatorConsole.auth.oidc.issuer=https://auth.example.com/application/o/courier",
		"--set", "operatorConsole.auth.oidc.clientID=courier-console",
		"--set", "operatorConsole.auth.oidc.clientSecret=courier-console-oidc",
		"--set", "operatorConsole.auth.oidc.callbackURL=https://console.example.com/auth/oidc/callback",
	}
	return append(args, extra...)
}

// TestChartOperatorConsoleOIDCMode covers the oidc render end to end: the
// chart injects the flow's flags, mounts the session key and the client
// secret into the console container only, requires no operator tokens
// secret, and renders no ingress boundary — oidc authenticates over the
// wire, not the network position.
func TestChartOperatorConsoleOIDCMode(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	oidcRender := runHelm(t, chartDir, operatorConsoleOIDCRenderArgs(
		"--set-json", `operatorConsole.auth.oidc.allowedSubjects=["operator-1"]`,
	)...)
	for _, want := range []string{
		"--auth-mode=oidc",
		"--session-key-file=/etc/courier/console/session-key",
		"--oidc-issuer=https://auth.example.com/application/o/courier",
		"--oidc-client-id=courier-console",
		"--oidc-client-secret-file=/etc/courier/console/oidc-client-secret",
		"--oidc-callback-url=https://console.example.com/auth/oidc/callback",
		"--oidc-allowed-subjects=operator-1",
		"--bind=:8084",
		"--cookie-secure=true",
		"secretName: courier-console-session",
		"secretName: courier-console-oidc",
		"mountPath: /etc/courier/console/oidc-client-secret",
	} {
		if !strings.Contains(oidcRender, want) {
			t.Fatalf("oidc-mode chart output is missing %q", want)
		}
	}
	// A numeric port in either URL authority is valid and must survive the
	// guards: the binary's URL parser accepts it.
	portRender := runHelm(t, chartDir, operatorConsoleOIDCRenderArgs(
		"--set-json", `operatorConsole.auth.oidc.allowedSubjects=["operator-1"]`,
		"--set", "operatorConsole.auth.oidc.issuer=https://auth.example.com:8443/application/o/courier",
		"--set", "operatorConsole.auth.oidc.callbackURL=https://console.example.com:8443/auth/oidc/callback",
	)...)
	for _, want := range []string{
		"--oidc-issuer=https://auth.example.com:8443/application/o/courier",
		"--oidc-callback-url=https://console.example.com:8443/auth/oidc/callback",
	} {
		if !strings.Contains(portRender, want) {
			t.Fatalf("oidc-mode port render is missing %q", want)
		}
	}
	// The operator tokens secret is a token-mode credential: an oidc render
	// never injects its flag, and no render of this shape requires it.
	if strings.Contains(oidcRender, "--operator-tokens-file") {
		t.Fatal("oidc-mode console render injected the token-mode operator tokens flag")
	}
	if strings.Contains(oidcRender, "kind: NetworkPolicy") {
		t.Fatal("oidc-mode console chart output unexpectedly contains a NetworkPolicy")
	}
	if strings.Contains(oidcRender, "kind: Ingress") {
		t.Fatal("oidc-mode console chart output unexpectedly contains an Ingress")
	}
	// Credential isolation: the client secret mounts into the console
	// controller only, never the manager.
	consoleDeployment := findDocument(t, oidcRender, "kind: Deployment", "name: courier-console")
	if !strings.Contains(consoleDeployment, "secretName: courier-console-oidc") {
		t.Fatal("console Deployment does not mount the OIDC client secret")
	}
	managerDeployment := findDocument(t, oidcRender, "kind: Deployment", "name: courier")
	if strings.Contains(managerDeployment, "courier-console-oidc") {
		t.Fatal("manager Deployment references the OIDC client secret")
	}

	// Group-claim authorization: no subject allowlist, a claim, and its
	// allowed values render as their own flags.
	groups := runHelm(t, chartDir, operatorConsoleOIDCRenderArgs(
		"--set", "operatorConsole.auth.oidc.groupClaim=groups",
		"--set-json", `operatorConsole.auth.oidc.allowedGroups=["courier-operators"]`,
		"--set-json", `operatorConsole.auth.oidc.scopes=["openid","profile","email","groups"]`,
	)...)
	for _, want := range []string{
		"--oidc-group-claim=groups",
		"--oidc-allowed-groups=courier-operators",
		"--oidc-scopes=openid,profile,email,groups",
	} {
		if !strings.Contains(groups, want) {
			t.Fatalf("oidc group-claim chart output is missing %q", want)
		}
	}
	if strings.Contains(groups, "--oidc-allowed-subjects") {
		t.Fatal("oidc group-claim chart output injected a subject allowlist flag")
	}
}

// TestChartOperatorConsoleOIDCRejectsIncompleteConfiguration pins the oidc
// render guards to the binary's own startup rules: every provider field,
// the session key, and an explicit authorization source must resolve, the
// URLs must carry the shape the console parses, and a raw secret-file arg
// may only name the canonical mount path.
func TestChartOperatorConsoleOIDCRejectsIncompleteConfiguration(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	oidcBase := []string{
		"--set", "operatorConsole.enabled=true",
		"--set", "operatorConsole.auth.mode=oidc",
	}
	oidcComplete := append(append([]string{}, oidcBase...),
		"--set", "operatorConsole.auth.sessionKeySecret=courier-console-session",
		"--set", "operatorConsole.auth.oidc.issuer=https://auth.example.com/application/o/courier",
		"--set", "operatorConsole.auth.oidc.clientID=courier-console",
		"--set", "operatorConsole.auth.oidc.clientSecret=courier-console-oidc",
		"--set", "operatorConsole.auth.oidc.callbackURL=https://console.example.com/auth/oidc/callback",
		"--set-json", `operatorConsole.auth.oidc.allowedSubjects=["operator-1"]`,
	)
	cases := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "oidc mode without the session key secret",
			args: append(append([]string{}, oidcComplete...), "--set", "operatorConsole.auth.sessionKeySecret="),
			want: "oidc mode requires operatorConsole.auth.sessionKeySecret",
		},
		{
			name: "oidc mode without the issuer",
			args: append(append([]string{}, oidcComplete...), "--set", "operatorConsole.auth.oidc.issuer="),
			want: "requires operatorConsole.auth.oidc.issuer",
		},
		{
			name: "oidc issuer with a query string",
			args: append(append([]string{}, oidcComplete...), "--set", "operatorConsole.auth.oidc.issuer=https://auth.example.com/o/courier?x=1"),
			want: "issuer must be an absolute https URL without userinfo, query, or fragment",
		},
		{
			name: "oidc issuer with userinfo",
			args: append(append([]string{}, oidcComplete...), "--set", "operatorConsole.auth.oidc.issuer=https://user:pw@auth.example.com/o/courier"),
			want: "issuer must be an absolute https URL without userinfo, query, or fragment",
		},
		{
			name: "oidc issuer over plaintext http",
			args: append(append([]string{}, oidcComplete...), "--set", "operatorConsole.auth.oidc.issuer=http://auth.example.com/o/courier"),
			want: "issuer must be an absolute https URL without userinfo, query, or fragment",
		},
		{
			name: "oidc allowed subjects entry with a comma",
			args: append(append([]string{}, oidcComplete...), "--set-json", `operatorConsole.auth.oidc.allowedSubjects=["operator-1,operator-2"]`),
			want: "allowedSubjects entries must not be blank or contain commas",
		},
		{
			name: "oidc allowed subjects entry that is blank",
			args: append(append([]string{}, oidcComplete...), "--set-json", `operatorConsole.auth.oidc.allowedSubjects=[""]`),
			want: "allowedSubjects entries must not be blank or contain commas",
		},
		{
			name: "oidc allowed groups entry with a comma",
			args: append(append([]string{}, oidcComplete...), "--set-json", `operatorConsole.auth.oidc.allowedGroups=["ops,west"]`),
			want: "allowedGroups entries must not be blank or contain commas",
		},
		{
			name: "oidc allowed groups entry that is blank",
			args: append(append([]string{}, oidcComplete...), "--set-json", `operatorConsole.auth.oidc.allowedGroups=["ops",""]`),
			want: "allowedGroups entries must not be blank or contain commas",
		},
		{
			name: "oidc mode without the client id",
			args: append(append([]string{}, oidcComplete...), "--set", "operatorConsole.auth.oidc.clientID="),
			want: "requires operatorConsole.auth.oidc.clientID",
		},
		{
			name: "oidc mode without the client secret",
			args: append(append([]string{}, oidcComplete...), "--set", "operatorConsole.auth.oidc.clientSecret="),
			want: "requires operatorConsole.auth.oidc.clientSecret",
		},
		{
			name: "oidc mode without the callback URL",
			args: append(append([]string{}, oidcComplete...), "--set", "operatorConsole.auth.oidc.callbackURL="),
			want: "requires operatorConsole.auth.oidc.callbackURL",
		},
		{
			name: "oidc callback URL with the wrong path",
			args: append(append([]string{}, oidcComplete...), "--set", "operatorConsole.auth.oidc.callbackURL=https://console.example.com/callback"),
			want: "whose path is exactly /auth/oidc/callback",
		},
		{
			name: "oidc callback URL with a fragment",
			args: append(append([]string{}, oidcComplete...), "--set", "operatorConsole.auth.oidc.callbackURL=https://console.example.com/auth/oidc/callback#frag"),
			want: "whose path is exactly /auth/oidc/callback",
		},
		{
			name: "oidc callback URL over plaintext http",
			args: append(append([]string{}, oidcComplete...), "--set", "operatorConsole.auth.oidc.callbackURL=http://console.example.com/auth/oidc/callback"),
			want: "must be an absolute https URL without userinfo, query, or fragment whose path is exactly /auth/oidc/callback",
		},
		{
			name: "oidc scope entry that is blank",
			args: append(append([]string{}, oidcComplete...), "--set-json", `operatorConsole.auth.oidc.scopes=["openid",""]`),
			want: "scopes entries must not be blank",
		},
		{
			name: "oidc raw scopes arg with a blank entry",
			args: append(append([]string{}, oidcComplete...), "--set-json", `controllers.console.containers.console.args=["--oidc-scopes=openid,"]`),
			want: "--oidc-scopes carries a blank list entry",
		},
		{
			name: "oidc raw allowedSubjects arg with a blank entry",
			args: append(append([]string{}, oidcComplete...), "--set-json", `controllers.console.containers.console.args=["--oidc-allowed-subjects=operator,,"]`),
			want: "--oidc-allowed-subjects carries a blank list entry",
		},
		{
			name: "oidc scopes values entry with a comma",
			args: append(append([]string{}, oidcComplete...), "--set-json", `operatorConsole.auth.oidc.scopes=["openid","profile,"]`),
			want: "scopes entries must not be blank or contain commas",
		},
		{
			name: "oidc issuer with a non-numeric port",
			args: append(append([]string{}, oidcComplete...), "--set", "operatorConsole.auth.oidc.issuer=https://idp.example.com:abc"),
			want: "issuer must be an absolute https URL",
		},
		{
			name: "oidc callback URL with a non-numeric port",
			args: append(append([]string{}, oidcComplete...), "--set", "operatorConsole.auth.oidc.callbackURL=https://console.example.com:abc/auth/oidc/callback"),
			want: "callbackURL must be an absolute https URL",
		},
		{
			name: "oidc mode without an authorization source",
			args: []string{
				"--set", "operatorConsole.enabled=true",
				"--set", "operatorConsole.auth.mode=oidc",
				"--set", "operatorConsole.auth.sessionKeySecret=courier-console-session",
				"--set", "operatorConsole.auth.oidc.issuer=https://auth.example.com/application/o/courier",
				"--set", "operatorConsole.auth.oidc.clientID=courier-console",
				"--set", "operatorConsole.auth.oidc.clientSecret=courier-console-oidc",
				"--set", "operatorConsole.auth.oidc.callbackURL=https://console.example.com/auth/oidc/callback",
			},
			want: "requires an authorization source",
		},
		{
			name: "oidc group claim without allowed groups",
			args: append(append([]string{}, oidcBase...),
				"--set", "operatorConsole.auth.sessionKeySecret=courier-console-session",
				"--set", "operatorConsole.auth.oidc.issuer=https://auth.example.com/application/o/courier",
				"--set", "operatorConsole.auth.oidc.clientID=courier-console",
				"--set", "operatorConsole.auth.oidc.clientSecret=courier-console-oidc",
				"--set", "operatorConsole.auth.oidc.callbackURL=https://console.example.com/auth/oidc/callback",
				"--set", "operatorConsole.auth.oidc.groupClaim=groups",
			),
			want: "groupClaim requires operatorConsole.auth.oidc.allowedGroups",
		},
		{
			name: "oidc raw client-secret file outside the canonical mount path",
			args: append(append([]string{}, oidcComplete...),
				"--set-string", "controllers.console.containers.console.args[0]=--oidc-client-secret-file=/etc/other/secret",
			),
			want: "must name the canonical path /etc/courier/console/oidc-client-secret",
		},
		{
			name: "oidc scopes without openid in values",
			args: append(append([]string{}, oidcComplete...),
				"--set-json", `operatorConsole.auth.oidc.scopes=["profile","email"]`,
			),
			want: "scopes must include openid",
		},
		{
			name: "oidc scopes without openid via raw args",
			args: append(append([]string{}, oidcComplete...),
				"--set-string", "controllers.console.containers.console.args[0]=--oidc-scopes=profile\\,email",
			),
			want: "scopes must include openid",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fullArgs := append([]string{"template", "courier", "."}, testCase.args...)
			out, err := runHelmOutput(t, chartDir, fullArgs...)
			if err == nil {
				t.Fatalf("expected helm template to fail, but it succeeded:\n%s", out)
			}
			if !strings.Contains(out, testCase.want) {
				t.Fatalf("helm template failed without the expected message %q:\n%s", testCase.want, out)
			}
		})
	}
}

// TestChartOperatorConsoleOIDCContributeGuard pins the read-only oidc
// console: the contribution pair is a token-mode write surface, so a render
// pairing it with oidc mode fails instead of shipping an unused admission
// credential.
func TestChartOperatorConsoleOIDCContributeGuard(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out, err := runHelmOutput(t, chartDir, operatorConsoleOIDCRenderArgs(
		"--set-json", `operatorConsole.auth.oidc.allowedSubjects=["operator-1"]`,
		"--set", "operatorConsole.contribute.url=http://courier-contribute-api",
		"--set", "operatorConsole.contribute.tokenSecret=courier-contribute-token",
	)...)
	if err == nil || !strings.Contains(out, "operatorConsole.contribute requires token mode") {
		t.Fatalf("oidc render with the contribution pair error = %v, want the token-mode guard:\n%s", err, out)
	}
}

// TestChartOperatorConsoleOIDCRawArgsOverride pins the effective-mode
// discipline for oidc: a raw --auth-mode=oidc override drives the oidc
// guards and flag injection even when the values say header, and a raw oidc
// flag replaces the values-derived injection for that flag.
func TestChartOperatorConsoleOIDCRawArgsOverride(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	rendered := runHelm(t, chartDir,
		"template", "courier", ".",
		"--set", "operatorConsole.enabled=true",
		"--set", "operatorConsole.auth.mode=header",
		"--set", "operatorConsole.auth.sessionKeySecret=courier-console-session",
		"--set", "operatorConsole.auth.oidc.clientSecret=courier-console-oidc",
		"--set-string", "controllers.console.containers.console.args[0]=--auth-mode=oidc",
		"--set-string", "controllers.console.containers.console.args[1]=--oidc-issuer=https://raw.example.com",
		"--set-string", "controllers.console.containers.console.args[2]=--oidc-client-id=raw-client",
		"--set-string", "controllers.console.containers.console.args[3]=--oidc-client-secret-file=/etc/courier/console/oidc-client-secret",
		"--set-string", "controllers.console.containers.console.args[4]=--oidc-callback-url=https://console.example.com/auth/oidc/callback",
		"--set-string", "controllers.console.containers.console.args[5]=--oidc-allowed-subjects=raw-operator",
		"--set-string", "controllers.console.containers.console.args[6]=--oidc-scopes=openid\\,email",
	)
	for _, want := range []string{
		"--oidc-issuer=https://raw.example.com",
		"--oidc-client-id=raw-client",
		"--oidc-allowed-subjects=raw-operator",
		"--oidc-scopes=openid,email",
		"secretName: courier-console-oidc",
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("oidc raw-override render is missing %q:\n%s", want, rendered)
		}
	}
	if strings.Contains(rendered, "--trusted-header=") {
		t.Fatal("oidc raw-override render injected the header-mode trusted header")
	}
	// The values-derived injections for flags the raw args already carry are
	// skipped: the raw oidc issuer is the only --oidc-issuer the binary sees.
	if count := strings.Count(rendered, "--oidc-issuer="); count != 1 {
		t.Fatalf("oidc raw-override render carries %d --oidc-issuer flags, want 1", count)
	}
}

// TestChartOperatorConsolePortOverride pins the console's port coherence:
// an operatorConsole.port override moves --bind, the liveness probe, and the
// Service targetPort together, so an override can never render a console
// whose probe or Service points at a port the container does not listen on.
func TestChartOperatorConsolePortOverride(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.port=9090",
	)...)
	if !strings.Contains(out, "--bind=:9090") {
		t.Fatalf("console port override is missing from the --bind arg:\n%s", out)
	}
	service := findDocument(t, out, "kind: Service", "name: courier-console")
	if !strings.Contains(service, "targetPort: 9090") {
		t.Fatalf("console Service did not follow the port override:\n%s", service)
	}
	if strings.Contains(service, "targetPort: 8084") {
		t.Fatalf("console Service still targets the default port after an override:\n%s", service)
	}
	deployment := findDocument(t, out, "kind: Deployment", "name: courier-console")
	if !strings.Contains(deployment, "port: 9090") {
		t.Fatalf("console liveness probe did not follow the port override:\n%s", deployment)
	}
}

// TestChartOperatorConsoleBindArgPortGuard closes #1128: the console
// Service targetPort, the probes, and the header-ingress NetworkPolicy all
// derive from operatorConsole.port on the Pod IP, while a raw --bind arg
// can move only the binary's listen address. An effective raw bind naming
// any other port fails the render naming both values, and a loopback host
// fails even on a matching port, instead of shipping a console that
// listens where nothing routes to it; a matching bind — bare, on a
// non-loopback host, or under a port override — renders with the Service
// and probes following operatorConsole.port.
func TestChartOperatorConsoleBindArgPortGuard(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// Every raw bind spelling that diverges from the default port 8084
	// fails the render naming both values: the double-dash inline, the
	// single-dash, the two-token, and the host-prefixed forms, plus an
	// empty value the binary would take as its own default.
	for _, diverging := range []struct {
		name string
		args []string
		want string
	}{
		{
			"double-dash inline",
			[]string{"--set-string", "controllers.console.containers.console.args[0]=--bind=:9999"},
			":9999",
		},
		{
			"single-dash",
			[]string{"--set-string", "controllers.console.containers.console.args[0]=-bind=:9999"},
			":9999",
		},
		{
			"two-token",
			[]string{
				"--set-string", "controllers.console.containers.console.args[0]=--bind",
				"--set-string", "controllers.console.containers.console.args[1]=:9999",
			},
			":9999",
		},
		{
			"host-prefixed",
			[]string{"--set-string", "controllers.console.containers.console.args[0]=--bind=127.0.0.1:9999"},
			":9999",
		},
		{
			"empty",
			[]string{"--set-string", "controllers.console.containers.console.args[0]=--bind="},
			`--bind ""`,
		},
	} {
		out, err := runHelmOutput(t, chartDir, operatorConsoleRenderArgs(diverging.args...)...)
		if err == nil || !strings.Contains(out, diverging.want) || !strings.Contains(out, "operatorConsole.port 8084") {
			t.Fatalf("%s diverging bind render error = %v, want the bind-port guard naming both values:\n%s", diverging.name, err, out)
		}
	}

	// A loopback host is unreachable from the Pod IP the probes and the
	// Service target, so a loopback bind fails even when its port matches
	// operatorConsole.port.
	for _, loopback := range []string{"127.0.0.1:8084", "127.5.5.5:8084", "[::1]:8084", "localhost:8084", "LOCALHOST:8084"} {
		out, err := runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
			"--set-string", "controllers.console.containers.console.args[0]=--bind="+loopback,
		)...)
		if err == nil || !strings.Contains(out, "loopback") || !strings.Contains(out, loopback) {
			t.Fatalf("loopback bind %s render error = %v, want the loopback-bind guard:\n%s", loopback, err, out)
		}
	}

	// The guard follows the effective bind: last occurrence wins, so a
	// matching arg behind a diverging one renders and the reverse fails.
	lastWins := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--bind=:9999",
		"--set-string", "controllers.console.containers.console.args[1]=--bind=:8084",
	)...)
	lastDeployment := findDocument(t, lastWins, "kind: Deployment", "name: courier-console")
	if n := strings.Count(lastDeployment, "--bind"); n != 2 {
		t.Fatalf("last-wins matching bind rendered %d --bind mentions, want the 2 raw args and no derived flag:\n%s", n, lastWins)
	}
	lastDiverges, err := runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--bind=:8084",
		"--set-string", "controllers.console.containers.console.args[1]=--bind=:9999",
	)...)
	if err == nil || !strings.Contains(lastDiverges, ":9999") || !strings.Contains(lastDiverges, "operatorConsole.port 8084") {
		t.Fatalf("last-wins diverging bind render error = %v, want the bind-port guard:\n%s", err, lastDiverges)
	}

	// A matching non-loopback host-prefixed bind renders, the derived
	// flag stays suppressed, and the Service and probes follow
	// operatorConsole.port: the guard refuses loopback hosts, not every
	// host-prefixed form.
	for _, matchingHost := range []string{"0.0.0.0:8084", "10.244.1.7:8084"} {
		hostMatch := runHelm(t, chartDir, operatorConsoleRenderArgs(
			"--set-string", "controllers.console.containers.console.args[0]=--bind="+matchingHost,
		)...)
		hostDeployment := findDocument(t, hostMatch, "kind: Deployment", "name: courier-console")
		if !strings.Contains(hostDeployment, "--bind="+matchingHost) || strings.Contains(hostDeployment, "--bind=:8084") {
			t.Fatalf("matching host-prefixed bind %s did not suppress the derived flag:\n%s", matchingHost, hostMatch)
		}
		hostService := findDocument(t, hostMatch, "kind: Service", "name: courier-console")
		if !strings.Contains(hostService, "targetPort: 8084") {
			t.Fatalf("matching host-prefixed bind %s render lost the Service targetPort:\n%s", matchingHost, hostService)
		}
		if !strings.Contains(hostDeployment, "port: 8084") {
			t.Fatalf("matching host-prefixed bind %s render lost the probe port:\n%s", matchingHost, hostDeployment)
		}
	}

	// A matching bind under an operatorConsole.port override renders with
	// the Service and probes following the override, and no derived flag
	// duplicates the raw arg.
	override := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.port=9999",
		"--set-string", "controllers.console.containers.console.args[0]=--bind=:9999",
	)...)
	overrideDeployment := findDocument(t, override, "kind: Deployment", "name: courier-console")
	if n := strings.Count(overrideDeployment, "--bind=:9999"); n != 1 {
		t.Fatalf("matching override bind rendered %d --bind=:9999 mentions, want exactly the raw arg:\n%s", n, override)
	}
	overrideService := findDocument(t, override, "kind: Service", "name: courier-console")
	if !strings.Contains(overrideService, "targetPort: 9999") {
		t.Fatalf("matching override bind did not keep the Service on operatorConsole.port:\n%s", overrideService)
	}
	if !strings.Contains(overrideDeployment, "port: 9999") {
		t.Fatalf("matching override bind did not keep the probe on operatorConsole.port:\n%s", override)
	}
}

func TestChartRendersConsoleContributeForm(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	disabled := runHelm(t, chartDir, "template", "courier", ".")
	for _, unwanted := range []string{"--contribute-url", "--contribute-token-file"} {
		if strings.Contains(disabled, unwanted) {
			t.Fatalf("default chart output unexpectedly contains %q", unwanted)
		}
	}

	configured := []string{
		"--set", "operatorConsole.contribute.url=http://courier-contribute-api",
		"--set", "operatorConsole.contribute.tokenSecret=contribute-token",
	}
	enabled := runHelm(t, chartDir, operatorConsoleRenderArgs(configured...)...)
	for _, want := range []string{
		"--contribute-url=http://courier-contribute-api",
		"--contribute-token-file=/etc/courier/console/contribute-token",
		"mountPath: /etc/courier/console/contribute-token",
		"secretName: contribute-token",
	} {
		if !strings.Contains(enabled, want) {
			t.Fatalf("contribution form chart output is missing %q:\n%s", want, enabled)
		}
	}

	overridden := runHelm(t, chartDir, operatorConsoleRenderArgs(append(configured,
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-url=http://operator-override")...)...)
	if !strings.Contains(overridden, "--contribute-url=http://operator-override") {
		t.Fatal("console output is missing the operator-supplied contribution URL")
	}
	if strings.Contains(overridden, "--contribute-url=http://courier-contribute-api") {
		t.Fatal("operator-supplied contribution URL did not override the values-derived flag")
	}

	rawURLWithValuesToken := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contribute.tokenSecret=contribute-token",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-url=http://operator-override",
	)...)
	if !strings.Contains(rawURLWithValuesToken, "--contribute-url=http://operator-override") || strings.Contains(rawURLWithValuesToken, "--contribute-url=http://courier-contribute-api") {
		t.Fatal("raw contribution URL plus values token did not render as a complete effective pair")
	}
	if !strings.Contains(findDocument(t, rawURLWithValuesToken, "kind: Deployment", "name: courier-console"), "mountPath: /etc/courier/console/contribute-token") {
		t.Fatal("raw URL plus values token omitted the values-derived token mount")
	}

	out, err := runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contribute.url=http://courier-contribute-api",
	)...)
	if err == nil {
		t.Fatalf("expected helm template to fail without operatorConsole.contribute.tokenSecret, but it succeeded:\n%s", out)
	}
	for _, want := range []string{"operatorConsole.contribute.url", "operatorConsole.contribute.tokenSecret", "raw --contribute-url"} {
		if !strings.Contains(out, want) {
			t.Fatalf("contribution form guard message is missing %q:\n%s", want, out)
		}
	}

	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contribute.url=http://courier-contribute-api",
		"--set", "operatorConsole.contribute.tokenSecret=contribute-token",
		"--set", "operatorConsole.auth.mode=header",
		"--set", "operatorConsole.auth.trustedHeader=X-Operator",
		"--set-json", `operatorConsole.auth.headerAllowedPeers=[{"podSelector":{"app":"proxy"}}]`,
	)...)
	if err == nil || !strings.Contains(out, "operatorConsole.contribute requires token mode") {
		t.Fatalf("header-mode contribution render error = %v, want token-mode message:\n%s", err, out)
	}

	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-url=http://operator-override",
	)...)
	if err == nil || !strings.Contains(out, "operatorConsole.contribute.url") || !strings.Contains(out, "raw --contribute-url") {
		t.Fatalf("raw URL without effective token error = %v, want effective-pair message:\n%s", err, out)
	}

	// A bare --contribute-url whose value is the next argument is the
	// spelling the binary's parser accepts, and it must count toward the
	// pair guard the same as the = form.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-url",
		"--set-string", "controllers.console.containers.console.args[1]=http://operator-override",
	)...)
	if err == nil || !strings.Contains(out, "must be set together") {
		t.Fatalf("bare raw URL without token error = %v, want effective-pair message:\n%s", err, out)
	}

	bareWithValue := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contribute.tokenSecret=contribute-token",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-url",
		"--set-string", "controllers.console.containers.console.args[1]=http://operator-override",
	)...)
	if !strings.Contains(bareWithValue, "--contribute-token-file=/etc/courier/console/contribute-token") {
		t.Fatal("bare raw URL with a values token did not render the canonical token-file flag")
	}

	// The single-dash spelling is accepted by courier-console's flag parser,
	// so a raw -contribute-url counts toward the effective pair exactly as
	// --contribute-url does: a URL with no token fails the pair guard, so the
	// chart never renders a console the binary would start unpaired.
	for _, urlArg := range []string{
		"--contribute-url=http://operator-override",
		"-contribute-url=http://operator-override",
	} {
		out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
			"--set-string", "controllers.console.containers.console.args[0]="+urlArg,
		)...)
		if err == nil || !strings.Contains(out, "must be set together") ||
			!strings.Contains(out, "operatorConsole.contribute.url") ||
			!strings.Contains(out, "operatorConsole.contribute.tokenSecret") {
			t.Fatalf("enabled console with %q and no token render error = %v, want the effective-pair message:\n%s", urlArg, err, out)
		}
	}

	// A raw single-dash -contribute-url overrides the values-derived URL the
	// same way the double-dash form does, and because the scan sees it the
	// chart injects no duplicate --contribute-url that Go's last-wins parser
	// would use to drop the operator's value.
	singleDashOverride := runHelm(t, chartDir, operatorConsoleRenderArgs(append(configured,
		"--set-string", "controllers.console.containers.console.args[0]=-contribute-url=http://operator-override")...)...)
	if !strings.Contains(singleDashOverride, "-contribute-url=http://operator-override") {
		t.Fatal("console output is missing the single-dash operator-supplied contribution URL")
	}
	if strings.Contains(singleDashOverride, "--contribute-url=http://courier-contribute-api") {
		t.Fatal("single-dash contribution URL did not suppress the values-derived flag")
	}

	// A bare single-dash -contribute-url consumes the next argument as its
	// value whatever it looks like, so a dash-prefixed next argument is not a
	// token file: the pair is incomplete and the guard fails, exactly as the
	// binary would run it.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=-contribute-url",
		"--set-string", "controllers.console.containers.console.args[1]=--contribute-token-file=/etc/courier/console/contribute-token",
	)...)
	if err == nil || !strings.Contains(out, "must be set together") {
		t.Fatalf("bare single-dash contribution URL consuming a dash-prefixed arg render error = %v, want the effective-pair message:\n%s", err, out)
	}

	// A bare single-dash -contribute-url with a following value completes the
	// pair with a values tokenSecret, and the canonical token-file flag rides
	// the render.
	bareSingleDash := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contribute.tokenSecret=contribute-token",
		"--set-string", "controllers.console.containers.console.args[0]=-contribute-url",
		"--set-string", "controllers.console.containers.console.args[1]=http://operator-override",
	)...)
	if !strings.Contains(bareSingleDash, "--contribute-token-file=/etc/courier/console/contribute-token") {
		t.Fatal("bare single-dash contribution URL with a values token did not render the canonical token-file flag")
	}

	// The half pair fails in both directions: a raw token-file with no URL
	// anywhere fails the pair guard exactly as a URL without a token does.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-token-file=/etc/courier/console/contribute-token",
	)...)
	if err == nil || !strings.Contains(out, "must be set together") {
		t.Fatalf("raw token-file without URL render error = %v, want effective-pair message:\n%s", err, out)
	}

	// Go's last-wins parser leaves the final occurrence as the effective value,
	// so a trailing empty token-file is what courier-console parses: it does not
	// count as a token, the pair stays half, and the render fails — a values
	// tokenSecret does not mask the explicit empty final value.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contribute.tokenSecret=contribute-token",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-url=http://operator-override",
		"--set-string", "controllers.console.containers.console.args[1]=--contribute-token-file=/etc/courier/console/contribute-token",
		"--set-string", "controllers.console.containers.console.args[2]=--contribute-token-file=",
	)...)
	if err == nil || !strings.Contains(out, "must be set together") {
		t.Fatalf("last-wins empty token-file render error = %v, want effective-pair message:\n%s", err, out)
	}

	// The values-derived flags ride behind the raw args, so a positional
	// argument or -- in the raw args leaves an injected flag past where Go
	// stops parsing: the render fails instead of shipping a console the binary
	// would run as a half pair.
	for _, boundary := range []string{"operator-positional", "--"} {
		out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
			"--set", "operatorConsole.contribute.tokenSecret=contribute-token",
			"--set-string", "controllers.console.containers.console.args[0]=-contribute-url=http://example",
			"--set-string", "controllers.console.containers.console.args[1]="+boundary,
		)...)
		if err == nil || !strings.Contains(out, "cannot reach courier-console") || !strings.Contains(out, "operatorConsole.contribute.tokenSecret") {
			t.Fatalf("raw URL before %q with values token render error = %v, want reachability message:\n%s", boundary, err, out)
		}
	}

	// The same boundary guards the values-derived URL itself: behind a
	// positional argument neither injected flag is reachable.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contribute.url=http://courier-contribute-api",
		"--set", "operatorConsole.contribute.tokenSecret=contribute-token",
		"--set-string", "controllers.console.containers.console.args[0]=operator-positional",
	)...)
	if err == nil || !strings.Contains(out, "cannot reach courier-console") || !strings.Contains(out, "operatorConsole.contribute.url") {
		t.Fatalf("values pair behind a positional argument render error = %v, want reachability message:\n%s", err, out)
	}

	// A values override that omits the contribute block entirely must render
	// a contribution-free console, not an opaque template error.
	plain := runHelm(t, chartDir, operatorConsoleRenderArgs()...)
	if strings.Contains(plain, "--contribute-url") || strings.Contains(plain, "contribute-token") {
		t.Fatal("console without the contribute block unexpectedly rendered contribution configuration")
	}
}

// TestChartRendersConsoleActionsControls covers the guarded retry/soft-stop
// wiring (#828): operatorConsole.actions.url and tokenSecret inject
// --actions-url and --actions-token-file and mount the Secret in token mode,
// the actions URL additionally requires the manager to serve the operator
// actions API (operatorAPI.enabled or raw --operator-api-bind/
// --operator-api-token-secret in either flag spelling), half a pair fails the
// render, a raw token-file arg must come with the Secret and name the
// canonical mount path, a values pair behind a positional or -- fails the
// render, header mode fails because the controls need the session CSRF token,
// a raw arg wins over the values-derived flag and counts toward the pair
// guard, and a values override that omits the actions block renders an
// actions-free console.
func TestChartRendersConsoleActionsControls(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	disabled := runHelm(t, chartDir, "template", "courier", ".")
	for _, unwanted := range []string{"--actions-url", "--actions-token-file"} {
		if strings.Contains(disabled, unwanted) {
			t.Fatalf("default chart output unexpectedly contains %q", unwanted)
		}
	}

	// The actions URL only makes sense when the manager serves the operator
	// actions API, so every valid render enables operatorAPI in full.
	operatorAPI := []string{
		"--set", "operatorAPI.enabled=true",
		"--set", "operatorAPI.keySecret=courier-operator-api-token",
	}
	configured := append([]string{
		"--set", "operatorConsole.actions.url=http://courier-operator-api",
		"--set", "operatorConsole.actions.tokenSecret=actions-token",
	}, operatorAPI...)
	enabled := runHelm(t, chartDir, operatorConsoleRenderArgs(configured...)...)
	for _, want := range []string{
		"--actions-url=http://courier-operator-api",
		"--actions-token-file=/etc/courier/console/actions-token",
		"mountPath: /etc/courier/console/actions-token",
		"secretName: actions-token",
	} {
		if !strings.Contains(enabled, want) {
			t.Fatalf("actions controls chart output is missing %q:\n%s", want, enabled)
		}
	}
	if strings.Contains(enabled, "--contribute-url") {
		t.Fatal("actions-only console unexpectedly rendered contribution configuration")
	}

	overridden := runHelm(t, chartDir, operatorConsoleRenderArgs(append(configured,
		"--set-string", "controllers.console.containers.console.args[0]=--actions-url=http://operator-override")...)...)
	if !strings.Contains(overridden, "--actions-url=http://operator-override") {
		t.Fatal("console output is missing the operator-supplied actions URL")
	}
	if strings.Contains(overridden, "--actions-url=http://courier-operator-api") {
		t.Fatal("operator-supplied actions URL did not override the values-derived flag")
	}
	if !strings.Contains(overridden, "--actions-token-file=/etc/courier/console/actions-token") {
		t.Fatal("raw actions URL override dropped the values-derived token-file flag")
	}

	// A bare --actions-url whose value is the next argument is the spelling
	// the binary's parser accepts, and it must count toward the pair guard.
	bareWithValue := runHelm(t, chartDir, operatorConsoleRenderArgs(append(operatorAPI,
		"--set", "operatorConsole.actions.tokenSecret=actions-token",
		"--set-string", "controllers.console.containers.console.args[0]=--actions-url",
		"--set-string", "controllers.console.containers.console.args[1]=http://operator-override",
	)...)...)
	if !strings.Contains(bareWithValue, "--actions-token-file=/etc/courier/console/actions-token") {
		t.Fatal("bare raw actions URL with a values token did not render the canonical token-file flag")
	}

	// A bare --actions-url consumes the next argument however it looks, exactly
	// as courier-console's parser does: here the value is "-x". The pair must be
	// seen as half-configured (URL with no token) and fail the render, rather
	// than render a console that crash-loops on its own flag pair.
	out, err := runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(operatorAPI,
		"--set-string", "controllers.console.containers.console.args[0]=--actions-url",
		"--set-string", "controllers.console.containers.console.args[1]=-x",
	)...)...)
	if err == nil || !strings.Contains(out, "must be set together") {
		t.Fatalf("bare actions-url consuming a dash value error = %v, want effective-pair message:\n%s", err, out)
	}

	// A trailing bare --actions-url is a flag courier-console exits on at
	// startup, so the render fails with the parser-exit guard.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(operatorAPI,
		"--set-string", "controllers.console.containers.console.args[0]=--actions-url",
	)...)...)
	if err == nil || !strings.Contains(out, "end on a bare flag") {
		t.Fatalf("trailing bare actions-url render error = %v, want parser-exit guard:\n%s", err, out)
	}

	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(operatorAPI,
		"--set", "operatorConsole.actions.url=http://courier-operator-api",
	)...)...)
	if err == nil {
		t.Fatalf("expected helm template to fail without operatorConsole.actions.tokenSecret, but it succeeded:\n%s", out)
	}
	for _, want := range []string{"operatorConsole.actions.url", "operatorConsole.actions.tokenSecret", "raw --actions-url"} {
		if !strings.Contains(out, want) {
			t.Fatalf("actions pair guard message is missing %q:\n%s", want, out)
		}
	}

	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(operatorAPI,
		"--set", "operatorConsole.actions.tokenSecret=actions-token",
	)...)...)
	if err == nil || !strings.Contains(out, "must be set together") {
		t.Fatalf("tokenSecret-without-url render error = %v, want the effective-pair message:\n%s", err, out)
	}

	// Half a pair with only a raw URL is refused the same way.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(operatorAPI,
		"--set-string", "controllers.console.containers.console.args[0]=--actions-url=http://operator-override",
	)...)...)
	if err == nil || !strings.Contains(out, "must be set together") || !strings.Contains(out, "raw --actions-url") {
		t.Fatalf("raw URL without effective token error = %v, want effective-pair message:\n%s", err, out)
	}

	// A raw token-file arg completes the flag pair, but the chart mounts the
	// token content only from the Secret, so without it the binary would
	// start paired and exit reading a file that was never mounted.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(operatorAPI,
		"--set", "operatorConsole.actions.url=http://courier-operator-api",
		"--set-string", "controllers.console.containers.console.args[0]=--actions-token-file=/etc/courier/console/actions-token",
	)...)...)
	if err == nil || !strings.Contains(out, "operatorConsole.actions.tokenSecret must be set with a raw --actions-token-file") {
		t.Fatalf("raw token file without Secret render error = %v, want raw-token-file message:\n%s", err, out)
	}

	// The chart mounts the actions token Secret at exactly one path, so a raw
	// token-file arg naming any other path completes the pair but points the
	// binary at a file that is never mounted, and the render fails.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(configured,
		"--set-string", "controllers.console.containers.console.args[0]=--actions-token-file=/tmp/not-mounted",
	)...)...)
	if err == nil || !strings.Contains(out, "must name the canonical path") {
		t.Fatalf("raw token file with wrong path render error = %v, want canonical-path message:\n%s", err, out)
	}

	// A raw token-file arg naming the canonical path with the values pair is
	// a valid pairing and renders without a second token-file flag.
	rawToken := runHelm(t, chartDir, operatorConsoleRenderArgs(append(operatorAPI,
		"--set", "operatorConsole.actions.url=http://courier-operator-api",
		"--set", "operatorConsole.actions.tokenSecret=actions-token",
		"--set-string", "controllers.console.containers.console.args[0]=--actions-token-file=/etc/courier/console/actions-token",
	)...)...)
	if !strings.Contains(rawToken, "--actions-url=http://courier-operator-api") {
		t.Fatalf("raw canonical token file with values pair dropped the actions URL:\n%s", rawToken)
	}
	if n := strings.Count(rawToken, "--actions-token-file=/etc/courier/console/actions-token"); n != 1 {
		t.Fatalf("raw canonical token file rendered %d token-file flags, want 1:\n%s", n, rawToken)
	}

	// An explicit empty tokenSecretKey is refused rather than silently
	// remounting the default entry.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(configured,
		"--set", "operatorConsole.actions.tokenSecretKey=",
	)...)...)
	if err == nil || !strings.Contains(out, "operatorConsole.actions.tokenSecretKey must name a Secret entry") {
		t.Fatalf("empty actions tokenSecretKey render error = %v, want tokenSecretKey message:\n%s", err, out)
	}

	// The values-derived actions flags ride behind the raw args, so a
	// positional argument or -- leaves them past where courier-console stops
	// parsing; the render fails rather than claim a pair the binary never
	// parses.
	for _, boundary := range []string{"operator-positional", "--"} {
		out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(operatorAPI,
			"--set", "operatorConsole.actions.url=http://courier-operator-api",
			"--set", "operatorConsole.actions.tokenSecret=actions-token",
			"--set-string", "controllers.console.containers.console.args[0]="+boundary,
		)...)...)
		if err == nil || !strings.Contains(out, "cannot reach courier-console") || !strings.Contains(out, "operatorConsole.actions.url") {
			t.Fatalf("actions pair behind boundary %q render error = %v, want reachability message:\n%s", boundary, err, out)
		}
	}

	// The manager-serves check reads the operator-api args the way the
	// manager's flag parser does: an inline or a bare raw spelling both
	// serve the API without operatorAPI.enabled, and an empty bind leaves
	// it off.
	rawManager := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.actions.url=http://courier-operator-api",
		"--set", "operatorConsole.actions.tokenSecret=actions-token",
		"--set", "controllers.main.containers.main.args={--operator-api-bind=:8085,--operator-api-token-secret=courier-operator-api-token}",
	)...)
	if !strings.Contains(rawManager, "--actions-url=http://courier-operator-api") {
		t.Fatalf("inline raw operator-api manager args did not enable the actions console:\n%s", rawManager)
	}

	bareManager := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.actions.url=http://courier-operator-api",
		"--set", "operatorConsole.actions.tokenSecret=actions-token",
		"--set", "controllers.main.containers.main.args={--operator-api-bind,:8085,--operator-api-token-secret,courier-operator-api-token}",
	)...)
	if !strings.Contains(bareManager, "--actions-url=http://courier-operator-api") {
		t.Fatalf("bare raw operator-api manager args did not enable the actions console:\n%s", bareManager)
	}

	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.actions.url=http://courier-operator-api",
		"--set", "operatorConsole.actions.tokenSecret=actions-token",
		"--set", "controllers.main.containers.main.args={--operator-api-bind=,--operator-api-token-secret=courier-operator-api-token}",
	)...)
	if err == nil || !strings.Contains(out, "requires the manager to serve the operator actions API") {
		t.Fatalf("empty raw operator-api-bind render error = %v, want manager-serves message:\n%s", err, out)
	}

	// Header mode has no session CSRF token, so the controls are refused.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(operatorAPI,
		"--set", "operatorConsole.actions.url=http://courier-operator-api",
		"--set", "operatorConsole.actions.tokenSecret=actions-token",
		"--set", "operatorConsole.auth.mode=header",
		"--set", "operatorConsole.auth.trustedHeader=X-Operator",
		"--set-json", `operatorConsole.auth.headerAllowedPeers=[{"podSelector":{"app":"proxy"}}]`,
	)...)...)
	if err == nil || !strings.Contains(out, "operatorConsole.actions requires token mode") {
		t.Fatalf("header-mode actions render error = %v, want token-mode message:\n%s", err, out)
	}

	// oidc consoles stay read-only too: the controls work only in token
	// mode, and an oidc console fed the actions token file would exit on a
	// file the chart never mounts.
	out, err = runHelmOutput(t, chartDir, operatorConsoleOIDCRenderArgs(append(operatorAPI,
		"--set-json", `operatorConsole.auth.oidc.allowedSubjects=["operator-1"]`,
		"--set", "operatorConsole.actions.url=http://courier-operator-api",
		"--set", "operatorConsole.actions.tokenSecret=actions-token",
	)...)...)
	if err == nil || !strings.Contains(out, "operatorConsole.actions requires token mode") {
		t.Fatalf("oidc-mode actions render error = %v, want token-mode message:\n%s", err, out)
	}

	// A actions URL with no manager serving the operator actions API is a
	// dangling reference and fails the render.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.actions.url=http://courier-operator-api",
		"--set", "operatorConsole.actions.tokenSecret=actions-token",
	)...)
	if err == nil || !strings.Contains(out, "operatorConsole.actions.url requires the manager to serve the operator actions API") {
		t.Fatalf("actions-url-without-operatorAPI render error = %v, want manager-serves message:\n%s", err, out)
	}

	// A values override that omits the actions block entirely must render an
	// actions-free console, not an opaque template error.
	plain := runHelm(t, chartDir, operatorConsoleRenderArgs()...)
	if strings.Contains(plain, "--actions-url") || strings.Contains(plain, "actions-token") {
		t.Fatal("console without the actions block unexpectedly rendered actions configuration")
	}
}

// TestChartOperatorConsoleContributeStatus covers the contribution status
// wiring: operatorConsole.contributeStatus.url and tokenSecret inject
// --contribute-status-url and --contribute-status-token-file and mount the
// Secret in BOTH auth modes — the status view is mode-independent — while
// half a pair fails the render, a URL whose manager serves no status reads
// fails it, and raw args win over the values-derived flags and still count
// toward the pair guard in both spellings.
func TestChartOperatorConsoleContributeStatus(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	disabled := runHelm(t, chartDir, "template", "courier", ".")
	for _, unwanted := range []string{"--contribute-status-url", "--contribute-status-token-file"} {
		if strings.Contains(disabled, unwanted) {
			t.Fatalf("default chart output unexpectedly contains %q", unwanted)
		}
	}

	// The manager starts its admission listener (which answers status reads)
	// only with a bind, an admission key, and a read key, so every render that
	// points the console at the status URL enables contributeAPI in full.
	statusReadKey := []string{
		"--set", "contributeAPI.enabled=true",
		"--set", "contributeAPI.keySecret=contribute-admission-key",
		"--set", "contributeAPI.readKeySecret=contribute-read-key",
	}
	configured := append([]string{
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
	}, statusReadKey...)
	enabled := runHelm(t, chartDir, operatorConsoleRenderArgs(configured...)...)
	for _, want := range []string{
		"--contribute-status-url=http://courier-contribute-api",
		"--contribute-status-token-file=/etc/courier/console/contribute-status-token",
		"mountPath: /etc/courier/console/contribute-status-token",
		"secretName: contribute-status-token",
	} {
		if !strings.Contains(enabled, want) {
			t.Fatalf("contribution status chart output is missing %q:\n%s", want, enabled)
		}
	}
	deployment := findDocument(t, enabled, "kind: Deployment", "name: courier-console")
	if !strings.Contains(deployment, "secretName: contribute-status-token") || !strings.Contains(deployment, "subPath: contribute-status-token") {
		t.Fatalf("console Deployment did not mount the contribution status token Secret:\n%s", deployment)
	}

	// The status view is mode-independent: header mode renders the same
	// flag pair and Secret mount.
	headerMode := runHelm(t, chartDir, operatorConsoleHeaderRenderArgs(configured...)...)
	for _, want := range []string{
		"--contribute-status-url=http://courier-contribute-api",
		"--contribute-status-token-file=/etc/courier/console/contribute-status-token",
		"secretName: contribute-status-token",
	} {
		if !strings.Contains(headerMode, want) {
			t.Fatalf("header-mode contribution status render is missing %q:\n%s", want, headerMode)
		}
	}

	overridden := runHelm(t, chartDir, operatorConsoleRenderArgs(append(configured,
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url=http://operator-override")...)...)
	if !strings.Contains(overridden, "--contribute-status-url=http://operator-override") {
		t.Fatal("console output is missing the operator-supplied contribution status URL")
	}
	if strings.Contains(overridden, "--contribute-status-url=http://courier-contribute-api") {
		t.Fatal("operator-supplied contribution status URL did not override the values-derived flag")
	}
	if !strings.Contains(overridden, "--contribute-status-token-file=/etc/courier/console/contribute-status-token") {
		t.Fatal("raw contribution status URL override dropped the values-derived token-file flag")
	}

	rawURLWithValuesToken := runHelm(t, chartDir, operatorConsoleRenderArgs(append(statusReadKey,
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url=http://operator-override",
	)...)...)
	if !strings.Contains(rawURLWithValuesToken, "--contribute-status-url=http://operator-override") || strings.Contains(rawURLWithValuesToken, "--contribute-status-url=http://courier-contribute-api") {
		t.Fatal("raw contribution status URL plus values token did not render as a complete effective pair")
	}
	if !strings.Contains(findDocument(t, rawURLWithValuesToken, "kind: Deployment", "name: courier-console"), "mountPath: /etc/courier/console/contribute-status-token") {
		t.Fatal("raw URL plus values token omitted the values-derived token mount")
	}

	out, err := runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
	)...)
	if err == nil {
		t.Fatalf("expected helm template to fail without operatorConsole.contributeStatus.tokenSecret, but it succeeded:\n%s", out)
	}
	for _, want := range []string{"operatorConsole.contributeStatus.url", "operatorConsole.contributeStatus.tokenSecret", "raw --contribute-status-url"} {
		if !strings.Contains(out, want) {
			t.Fatalf("contribution status guard message is missing %q:\n%s", want, out)
		}
	}

	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
	)...)
	if err == nil || !strings.Contains(out, "must be set together") || !strings.Contains(out, "operatorConsole.contributeStatus.url") || !strings.Contains(out, "operatorConsole.contributeStatus.tokenSecret") {
		t.Fatalf("tokenSecret-without-url render error = %v, want the effective-pair message naming both value paths:\n%s", err, out)
	}

	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url=http://operator-override",
	)...)
	if err == nil || !strings.Contains(out, "operatorConsole.contributeStatus.url") || !strings.Contains(out, "raw --contribute-status-url") {
		t.Fatalf("raw URL without effective token error = %v, want effective-pair message:\n%s", err, out)
	}

	// A bare --contribute-status-url whose value is the next argument is the
	// spelling the binary's parser accepts, and it must count toward the
	// pair guard the same as the = form.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url",
		"--set-string", "controllers.console.containers.console.args[1]=http://operator-override",
	)...)
	if err == nil || !strings.Contains(out, "must be set together") {
		t.Fatalf("bare raw URL without token error = %v, want effective-pair message:\n%s", err, out)
	}

	bareWithValue := runHelm(t, chartDir, operatorConsoleRenderArgs(append(statusReadKey,
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url",
		"--set-string", "controllers.console.containers.console.args[1]=http://operator-override",
	)...)...)
	if !strings.Contains(bareWithValue, "--contribute-status-token-file=/etc/courier/console/contribute-status-token") {
		t.Fatal("bare raw URL with a values token did not render the canonical token-file flag")
	}

	// A raw token-file arg completes the binary's flag pair but only
	// tokenSecret mounts the file, so without it the console would start
	// paired and exit reading a file that was never mounted. Both arg
	// spellings must fail the render even when a URL is set.
	for _, spellings := range [][]string{
		{"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-token-file=/custom/path"},
		{"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-token-file",
			"--set-string", "controllers.console.containers.console.args[1]=/custom/path"},
	} {
		out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(
			[]string{"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api"},
			spellings...)...)...)

		if err == nil || !strings.Contains(out, "operatorConsole.contributeStatus.tokenSecret") || !strings.Contains(out, "mounts the contribution status token only") {
			t.Fatalf("raw token-file arg without tokenSecret render error = %v, want the mount-availability guard:\n%s", err, out)
		}
	}

	// With tokenSecret set, the Secret mount is the single canonical path,
	// so a raw token-file arg naming any other path would point the binary
	// at a file that is never mounted: the chart supports only the
	// canonical path and fails the render otherwise, in both spellings.
	for _, spellings := range [][]string{
		{"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-token-file=/custom/path"},
		{"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-token-file",
			"--set-string", "controllers.console.containers.console.args[1]=/custom/path"},
	} {
		out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(
			[]string{
				"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
				"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
			},
			spellings...)...)...)
		if err == nil || !strings.Contains(out, "canonical path /etc/courier/console/contribute-status-token") {
			t.Fatalf("non-canonical raw token-file arg with tokenSecret render error = %v, want the canonical-path guard:\n%s", err, out)
		}
	}

	// A raw token-file arg naming the canonical path survives alongside
	// tokenSecret without a duplicated flag, and the rendered Deployment and
	// argv agree: the arg's path is exactly the mount path.
	rawArgWithSecret := runHelm(t, chartDir, operatorConsoleRenderArgs(append(statusReadKey,
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-token-file=/etc/courier/console/contribute-status-token",
	)...)...)
	rawArgDeployment := findDocument(t, rawArgWithSecret, "kind: Deployment", "name: courier-console")
	if strings.Count(rawArgDeployment, "--contribute-status-token-file=") != 1 {
		t.Fatalf("raw canonical token-file arg did not suppress the values-derived flag:\n%s", rawArgDeployment)
	}
	if !strings.Contains(rawArgDeployment, "mountPath: /etc/courier/console/contribute-status-token") ||
		!strings.Contains(rawArgDeployment, "secretName: contribute-status-token") {
		t.Fatalf("canonical raw token-file arg with tokenSecret did not mount the Secret at the arg's path:\n%s", rawArgDeployment)
	}

	// A values override that omits the contributeStatus block entirely must
	// render a contribution-status-free console, not an opaque template
	// error.
	plain := runHelm(t, chartDir, operatorConsoleRenderArgs()...)
	if strings.Contains(plain, "--contribute-status") || strings.Contains(plain, "contribute-status-token") {
		t.Fatal("console without the contributeStatus block unexpectedly rendered contribution status configuration")
	}

	// An explicitly empty tokenSecretKey would project a Secret entry with
	// no key; fail the render instead of shipping an unmountable volume.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "operatorConsole.contributeStatus.tokenSecretKey=",
	)...)
	if err == nil || !strings.Contains(out, "operatorConsole.contributeStatus.tokenSecretKey must name a Secret entry") {
		t.Fatalf("empty tokenSecretKey render error = %v, want the empty-entry guard:\n%s", err, out)
	}

	// The read key lives on the manager, not the console: the status view is
	// useless when the console points at a listener that serves no reads, so
	// the chart fails the render for the values pair without a read key.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
	)...)
	if err == nil || !strings.Contains(out, "requires the manager to serve status reads") || !strings.Contains(out, "contributeAPI.readKeySecret") {
		t.Fatalf("status pair without a manager read key render error = %v, want the read-surface guard:\n%s", err, out)
	}

	// The same missing read key fails the render when the URL arrives as a
	// raw arg rather than through values.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url=http://operator-override",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
	)...)
	if err == nil || !strings.Contains(out, "requires the manager to serve status reads") {
		t.Fatalf("raw status URL with no read key render error = %v, want the read-surface guard:\n%s", err, out)
	}

	// contributeAPI.enabled with an empty readKeySecret is the common
	// misconfiguration: the listener runs, but it serves no reads.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "contributeAPI.enabled=true",
		"--set", "contributeAPI.keySecret=contribute-admission-key",
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
	)...)
	if err == nil || !strings.Contains(out, "requires the manager to serve status reads") {
		t.Fatalf("enabled render with an empty readKeySecret error = %v, want the read-surface guard:\n%s", err, out)
	}

	// A read key without a listener bind cannot serve reads either, so the
	// guard needs both effective args.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.main.containers.main.args[0]=--contribute-read-key-secret=courier-read-key",
	)...)
	if err == nil || !strings.Contains(out, "requires the manager to serve status reads") {
		t.Fatalf("read key without admission bind render error = %v, want the guard:\n%s", err, out)
	}

	// contributeAPI.enabled with an explicit readKeySecret supplies the read
	// key the status view needs, and the manager flag rides the render.
	readKeyEnabled := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "contributeAPI.enabled=true",
		"--set", "contributeAPI.keySecret=contribute-admission-key",
		"--set", "contributeAPI.readKeySecret=contribute-read-key",
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
	)...)
	if !strings.Contains(readKeyEnabled, "--contribute-read-key-secret=contribute-read-key") || !strings.Contains(readKeyEnabled, "--contribute-status-url=http://courier-contribute-api") {
		t.Fatalf("readKeySecret render is missing the read key or the status flag:\n%s", readKeyEnabled)
	}

	// A raw main-controller read key, admission bind, and admission key
	// satisfy the guard even with contributeAPI off, because the chart's own
	// scan of the manager args runs regardless of contributeAPI.enabled.
	rawReadKeyPair := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url=http://operator-override",
		"--set-string", "controllers.console.containers.console.args[1]=--contribute-status-token-file=/etc/courier/console/contribute-status-token",
		"--set-string", "controllers.main.containers.main.args[0]=--contribute-read-key-secret=courier-read-key",
		"--set-string", "controllers.main.containers.main.args[1]=--contribute-admission-bind=:8083",
		"--set-string", "controllers.main.containers.main.args[2]=--contribute-admission-key-secret=courier-admission-key",
	)...)
	if !strings.Contains(rawReadKeyPair, "--contribute-read-key-secret=courier-read-key") || !strings.Contains(rawReadKeyPair, "--contribute-status-url=http://operator-override") {
		t.Fatalf("raw status pair with a raw main read-key arg did not render:\n%s", rawReadKeyPair)
	}

	bareRawReadKeyPair := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url=http://operator-override",
		"--set-string", "controllers.console.containers.console.args[1]=--contribute-status-token-file=/etc/courier/console/contribute-status-token",
		"--set-string", "controllers.main.containers.main.args[0]=--contribute-read-key-secret",
		"--set-string", "controllers.main.containers.main.args[1]=courier-read-key",
		"--set-string", "controllers.main.containers.main.args[2]=--contribute-admission-bind=:8083",
		"--set-string", "controllers.main.containers.main.args[3]=--contribute-admission-key-secret=courier-admission-key",
	)...)
	if !strings.Contains(bareRawReadKeyPair, "--contribute-status-url=http://operator-override") {
		t.Fatalf("bare raw main read-key arg did not render the status pair:\n%s", bareRawReadKeyPair)
	}

	// A raw --contribute-read-key-secret= clears the values-derived read key
	// exactly as the operator's flag parser clears it: last occurrence wins.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "contributeAPI.enabled=true",
		"--set", "contributeAPI.keySecret=contribute-admission-key",
		"--set", "contributeAPI.readKeySecret=contribute-read-key",
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.main.containers.main.args[0]=--contribute-read-key-secret=",
	)...)
	if err == nil || !strings.Contains(out, "requires the manager to serve status reads") {
		t.Fatalf("empty raw read-key arg render error = %v, want the guard after the empty arg clears the values-derived read key:\n%s", err, out)
	}

	// A bare flag consumes the next argument as its value even when that
	// argument is itself dash-prefixed, exactly as Go's flag parser does: here
	// the bind flag is swallowed as the read key's value, so no bind is set and
	// the guard fails because the listener can never start.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.main.containers.main.args[0]=--contribute-read-key-secret",
		"--set-string", "controllers.main.containers.main.args[1]=--contribute-admission-bind=:8083",
	)...)
	if err == nil || !strings.Contains(out, "requires the manager to serve status reads") {
		t.Fatalf("bare read-key arg with a dash-prefixed value render error = %v, want the guard:\n%s", err, out)
	}

	// A bind and a read key with no admission key render a manager that exits
	// at startup (validateContributeAdmissionFlags), so the guard needs all
	// three manager args, not just the read pair.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.main.containers.main.args[0]=--contribute-read-key-secret=courier-read-key",
		"--set-string", "controllers.main.containers.main.args[1]=--contribute-admission-bind=:8083",
	)...)
	if err == nil || !strings.Contains(out, "requires the manager to serve status reads") {
		t.Fatalf("read key and bind without an admission key render error = %v, want the guard:\n%s", err, out)
	}

	// The single-dash spelling is accepted by Go's flag parser, so a raw
	// -contribute-read-key-secret / -contribute-admission-bind /
	// -contribute-admission-key-secret set satisfies the guard, not only --flag.
	singleDashReadKey := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url=http://operator-override",
		"--set-string", "controllers.console.containers.console.args[1]=--contribute-status-token-file=/etc/courier/console/contribute-status-token",
		"--set-string", "controllers.main.containers.main.args[0]=-contribute-read-key-secret=courier-read-key",
		"--set-string", "controllers.main.containers.main.args[1]=-contribute-admission-bind=:8083",
		"--set-string", "controllers.main.containers.main.args[2]=-contribute-admission-key-secret=courier-admission-key",
	)...)
	if !strings.Contains(singleDashReadKey, "--contribute-status-url=http://operator-override") {
		t.Fatalf("single-dash manager args did not satisfy the status-read guard:\n%s", singleDashReadKey)
	}

	// The same list is valid when the bare flag is followed by a non-dash
	// value and every required manager arg is present.
	bareReadKeyPair := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.main.containers.main.args[0]=--contribute-read-key-secret",
		"--set-string", "controllers.main.containers.main.args[1]=courier-read-key",
		"--set-string", "controllers.main.containers.main.args[2]=--contribute-admission-bind=:8083",
		"--set-string", "controllers.main.containers.main.args[3]=--contribute-admission-key-secret=courier-admission-key",
	)...)
	if !strings.Contains(bareReadKeyPair, "--contribute-read-key-secret") {
		t.Fatalf("valid bare flag list unexpectedly failed the guard:\n%s", bareReadKeyPair)
	}

	// The read-surface guard reads the effective status URL the enabled-path
	// console scan resolves, so a raw single-dash -contribute-status-url (the
	// spelling Go's flag parser accepts) must clear it too, not only --flag.
	// Without a manager read surface it fails, exactly as the double-dash form does.
	for _, urlArg := range []string{
		"--contribute-status-url=http://operator-override",
		"-contribute-status-url=http://operator-override",
	} {
		out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
			"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
			"--set-string", "controllers.console.containers.console.args[0]="+urlArg,
		)...)
		if err == nil || !strings.Contains(out, "requires the manager to serve status reads") {
			t.Fatalf("enabled-path console with %q and no read surface render error = %v, want the read-surface guard:\n%s", urlArg, err, out)
		}
	}

	// A bare -contribute-status-url consumes the next argument as its value even
	// when that argument is dash-prefixed, so the console still points at a
	// listener that must serve reads and the guard fails without one.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.console.containers.console.args[0]=-contribute-status-url",
		"--set-string", "controllers.console.containers.console.args[1]=--contribute-status-token-file=/etc/courier/console/contribute-status-token",
	)...)
	if err == nil || !strings.Contains(out, "requires the manager to serve status reads") {
		t.Fatalf("bare single-dash status URL render error = %v, want the read-surface guard:\n%s", err, out)
	}

	// A raw single-dash status URL satisfies the guard once the manager resolves
	// the read surface, and the single-dash spelling survives into the render.
	singleDashStatusOverride := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.console.containers.console.args[0]=-contribute-status-url=http://operator-override",
		"--set", "contributeAPI.enabled=true",
		"--set", "contributeAPI.keySecret=contribute-admission-key",
		"--set", "contributeAPI.readKeySecret=contribute-read-key",
	)...)
	if !strings.Contains(singleDashStatusOverride, "-contribute-status-url=http://operator-override") {
		t.Fatalf("single-dash status URL with a read surface did not render:\n%s", singleDashStatusOverride)
	}

	// Go stops flag parsing at the first argument it does not treat as a
	// flag, so read-surface args written behind that boundary reach neither
	// the manager nor the guard: the render must fail, not read them as a
	// satisfied read surface.
	for _, boundaryArg := range []string{"positional", "--", "-"} {
		out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
			"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
			"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url=http://operator-override",
			"--set-string", "controllers.console.containers.console.args[1]=--contribute-status-token-file=/etc/courier/console/contribute-status-token",
			"--set-string", "controllers.main.containers.main.args[0]="+boundaryArg,
			"--set-string", "controllers.main.containers.main.args[1]=--contribute-read-key-secret=courier-read-key",
			"--set-string", "controllers.main.containers.main.args[2]=--contribute-admission-bind=:8083",
			"--set-string", "controllers.main.containers.main.args[3]=--contribute-admission-key-secret=courier-admission-key",
		)...)
		if err == nil || !strings.Contains(out, "requires the manager to serve status reads") {
			t.Fatalf("manager read args behind boundary %q render error = %v, want the read-surface guard:\n%s", boundaryArg, err, out)
		}
	}

	// An unrelated split-value manager arg is not Go's first-non-flag boundary:
	// Go feeds :8080 to --metrics-bind-address and keeps parsing, so the
	// values-injected read surface written behind it still satisfies the guard.
	// (The same arg list is a valid deployment the chart must not reject.)
	metricsSplitValue := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "contributeAPI.enabled=true",
		"--set", "contributeAPI.keySecret=contribute-admission-key",
		"--set", "contributeAPI.readKeySecret=contribute-read-key",
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.main.containers.main.args[0]=--metrics-bind-address",
		"--set-string", "controllers.main.containers.main.args[1]=:8080",
	)...)
	if !strings.Contains(metricsSplitValue, "--contribute-status-url=http://courier-contribute-api") {
		t.Fatalf("an unrelated split-value manager arg falsely tripped the read-surface boundary:\n%s", metricsSplitValue)
	}

	// A registered boolean flag never consumes a separate value, so the
	// boundary written right after --leader-elect is still Go's first
	// non-flag argument: the values-injected read surface written behind it
	// is one the manager never parses, and the render must fail — the
	// boundary guard owns the case, the boundary being the root cause.
	for _, boundaryArg := range []string{"--", "positional"} {
		out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
			"--set", "contributeAPI.enabled=true",
			"--set", "contributeAPI.keySecret=contribute-admission-key",
			"--set", "contributeAPI.readKeySecret=contribute-read-key",
			"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
			"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
			"--set-string", "controllers.main.containers.main.args[0]=--leader-elect",
			"--set-string", "controllers.main.containers.main.args[1]="+boundaryArg,
		)...)
		if err == nil || !strings.Contains(out, "carry a positional argument or --") {
			t.Fatalf("bool manager flag followed by boundary %q render error = %v, want the boundary guard:\n%s", boundaryArg, err, out)
		}
	}

	// The same boolean flag alone consumes nothing: the values-injected read
	// surface behind it is still parsed, so the render succeeds.
	leaderElectBool := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "contributeAPI.enabled=true",
		"--set", "contributeAPI.keySecret=contribute-admission-key",
		"--set", "contributeAPI.readKeySecret=contribute-read-key",
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.main.containers.main.args[0]=--leader-elect",
	)...)
	if !strings.Contains(leaderElectBool, "--contribute-status-url=http://courier-contribute-api") {
		t.Fatalf("bool manager flag consumed the values-injected read surface:\n%s", leaderElectBool)
	}

	// A value-taking manager flag consumes the next argument whatever that
	// argument looks like: a raw read key written as --git-author-name's
	// value is never parsed as a read key, so the guard fails.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "contributeAPI.enabled=true",
		"--set", "contributeAPI.keySecret=contribute-admission-key",
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.main.containers.main.args[0]=--git-author-name",
		"--set-string", "controllers.main.containers.main.args[1]=--contribute-read-key-secret=courier-read-key",
	)...)
	if err == nil || !strings.Contains(out, "requires the manager to serve status reads") {
		t.Fatalf("read key swallowed as --git-author-name's value render error = %v, want the read-surface guard:\n%s", err, out)
	}

	// -h/--help makes the manager print usage and exit: the parser-exit
	// guard fails the render on every release, before the console's status
	// checks, even with a complete raw credential trio behind it.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.main.containers.main.args[0]=--help",
		"--set-string", "controllers.main.containers.main.args[1]=--contribute-read-key-secret=courier-read-key",
		"--set-string", "controllers.main.containers.main.args[2]=--contribute-admission-bind=:8083",
		"--set-string", "controllers.main.containers.main.args[3]=--contribute-admission-key-secret=courier-admission-key",
	)...)
	if err == nil || !strings.Contains(out, "the manager exits at startup") {
		t.Fatalf("--help before the raw credential trio render error = %v, want the parser-exit guard:\n%s", err, out)
	}

	// The console's own boolean flag consumes nothing, so a positional
	// argument behind --cookie-secure is Go's parse boundary: the status
	// URL behind it is one the console never parses, and every
	// values-derived flag the chart appends lands behind the same boundary,
	// so the render fails naming the boundary instead of starting a console
	// on its own defaults.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=--cookie-secure",
		"--set-string", "controllers.console.containers.console.args[1]=positional",
		"--set-string", "controllers.console.containers.console.args[2]=--contribute-status-url=http://operator-override",
	)...)
	if err == nil || !strings.Contains(out, "carry a positional argument or --") {
		t.Fatalf("console positional behind --cookie-secure render error = %v, want the boundary guard:\n%s", err, out)
	}

	// The boolean flag on its own still leaves the following flag parsed:
	// the status URL right after --cookie-secure is effective and its
	// read-surface guard fires.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.console.containers.console.args[0]=--cookie-secure",
		"--set-string", "controllers.console.containers.console.args[1]=--contribute-status-url=http://operator-override",
	)...)
	if err == nil || !strings.Contains(out, "requires the manager to serve status reads") {
		t.Fatalf("status URL behind a console boolean flag render error = %v, want the read-surface guard:\n%s", err, out)
	}

	// main.go reads the read key with strings.TrimSpace, so a whitespace-only
	// raw read secret starts no status reads and must fail the guard rather
	// than satisfy it on a value the manager treats as empty.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.main.containers.main.args[0]=--contribute-read-key-secret= ",
		"--set-string", "controllers.main.containers.main.args[1]=--contribute-admission-bind=:8083",
		"--set-string", "controllers.main.containers.main.args[2]=--contribute-admission-key-secret=courier-admission-key",
	)...)
	if err == nil || !strings.Contains(out, "requires the manager to serve status reads") {
		t.Fatalf("whitespace-only raw read secret render error = %v, want the read-surface guard:\n%s", err, out)
	}

	// The console's own split-value raw arg is not a boundary either: Go feeds
	// :8084 to --bind and still parses a following --contribute-status-url, so
	// the URL is effective and the read-surface guard fires without a manager.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.console.containers.console.args[0]=--bind",
		"--set-string", "controllers.console.containers.console.args[1]=:8084",
		"--set-string", "controllers.console.containers.console.args[2]=--contribute-status-url=http://operator-override",
	)...)
	if err == nil || !strings.Contains(out, "requires the manager to serve status reads") {
		t.Fatalf("console split-value raw arg hid the status URL from the guard, render error = %v:\n%s", err, out)
	}

	// The boundary also shields earlier effective flags: a clearing
	// occurrence behind a positional argument is invisible to Go, so the
	// read surface that precedes it still satisfies the guard. The chart's
	// default injections are pinned first — a boundary render refuses every
	// values-derived flag that would ride behind where Go stops parsing.
	postBoundaryClear := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set", "executor.openCode.agent=",
		"--set", "retention.done=",
		"--set", "retention.failed=",
		"--set", "retention.needsHuman=",
		"--set", "retention.auditKeep=0",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url=http://operator-override",
		"--set-string", "controllers.console.containers.console.args[1]=--contribute-status-token-file=/etc/courier/console/contribute-status-token",
		"--set-string", "controllers.main.containers.main.args[0]=--executor-image=ghcr.io/misospace/courier-opencode:test",
		"--set-string", "controllers.main.containers.main.args[1]=--contribute-read-key-secret=courier-read-key",
		"--set-string", "controllers.main.containers.main.args[2]=--contribute-admission-bind=:8083",
		"--set-string", "controllers.main.containers.main.args[3]=--contribute-admission-key-secret=courier-admission-key",
		"--set-string", "controllers.main.containers.main.args[4]=positional",
		"--set-string", "controllers.main.containers.main.args[5]=--contribute-read-key-secret=",
	)...)
	if !strings.Contains(postBoundaryClear, "--contribute-status-url=http://operator-override") {
		t.Fatalf("read-key clear behind a positional arg falsely cleared the effective read key:\n%s", postBoundaryClear)
	}

	// The console's own scan stops at the same boundary: a raw status URL
	// behind a positional argument is one the console binary never parses,
	// and the values-derived flags the chart appends land behind it too, so
	// the render fails naming the boundary instead of shipping a console
	// that starts on its own defaults with status reads unconfigured.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.console.containers.console.args[0]=positional",
		"--set-string", "controllers.console.containers.console.args[1]=--contribute-status-url=http://operator-override",
	)...)
	if err == nil || !strings.Contains(out, "carry a positional argument or --") {
		t.Fatalf("console positional before an inert status URL render error = %v, want the boundary guard:\n%s", err, out)
	}

	// The same boundary shields the values-derived flags, which ride after
	// the raw args: even with the manager read trio valid the render must
	// fail rather than claim a status view courier-console never parses.
	for _, boundaryArg := range []string{"positional", "--"} {
		out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(statusReadKey,
			"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
			"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
			"--set-string", "controllers.console.containers.console.args[0]="+boundaryArg,
		)...)...)
		if err == nil || !strings.Contains(out, "behind a positional argument or --") || !strings.Contains(out, "--contribute-status-url") {
			t.Fatalf("boundary %q hiding the injected status flags render error = %v, want the reachability guard:\n%s", boundaryArg, err, out)
		}
	}

	// The reachability guard fires before the read-surface guard, so the
	// same input with no manager reads names the boundary, not a read
	// surface missing for an inert URL.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.console.containers.console.args[0]=--",
	)...)
	if err == nil || !strings.Contains(out, "behind a positional argument or --") {
		t.Fatalf("inert values status URL with no manager reads render error = %v, want the reachability guard:\n%s", err, out)
	}

	// A raw status URL parsed before the boundary still leaves the injected
	// token-file flag behind it, so the console starts url-without-token-file
	// and the guard names that flag.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url=http://operator-override",
		"--set-string", "controllers.console.containers.console.args[1]=--",
	)...)
	if err == nil || !strings.Contains(out, "behind a positional argument or --") || !strings.Contains(out, "--contribute-status-token-file") {
		t.Fatalf("raw URL with boundary-hidden injected token-file render error = %v, want the token-file reachability guard:\n%s", err, out)
	}

	// Flags the raw scan resolves before a boundary need no injected flag,
	// but the boundary still strands every other values-derived flag the
	// enabled console appends — mode, credential files, bind, and cookie
	// posture — behind where Go stops parsing: the console would start on
	// its own defaults and exit reading credential files it never parses,
	// so the render fails naming the boundary.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(append(statusReadKey,
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url=http://operator-override",
		"--set-string", "controllers.console.containers.console.args[1]=--contribute-status-token-file=/etc/courier/console/contribute-status-token",
		"--set-string", "controllers.console.containers.console.args[2]=positional",
	)...)...)
	if err == nil || !strings.Contains(out, "carry a positional argument or --") {
		t.Fatalf("raw status pair before a boundary render error = %v, want the boundary guard:\n%s", err, out)
	}

	// One Secret entry for both jobs makes validateContributeReadFlags exit
	// the manager at startup, so equal effective read and admission entries
	// fail the render even when bind, admission key, and read key are set.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "contributeAPI.enabled=true",
		"--set", "contributeAPI.keySecret=contribute-admission-key",
		"--set", "contributeAPI.readKeySecret=contribute-admission-key",
		"--set", "operatorConsole.contributeStatus.url=http://courier-contribute-api",
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
	)...)
	if err == nil || !strings.Contains(out, "same Secret entry") {
		t.Fatalf("values-derived shared read/admission entry render error = %v, want the shared-entry guard:\n%s", err, out)
	}

	// Raw manager args collide the same way: last-occurrence effective names,
	// and the default token key on both sides.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url=http://operator-override",
		"--set-string", "controllers.console.containers.console.args[1]=--contribute-status-token-file=/etc/courier/console/contribute-status-token",
		"--set-string", "controllers.main.containers.main.args[0]=--contribute-read-key-secret=courier-admission-key",
		"--set-string", "controllers.main.containers.main.args[1]=--contribute-admission-bind=:8083",
		"--set-string", "controllers.main.containers.main.args[2]=--contribute-admission-key-secret=courier-admission-key",
	)...)
	if err == nil || !strings.Contains(out, "same Secret entry") {
		t.Fatalf("raw shared read/admission entry render error = %v, want the shared-entry guard:\n%s", err, out)
	}

	// The manager check only rejects one entry serving both jobs, so the same
	// Secret with distinct effective entry names stays valid.
	sharedSecretSplitEntries := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.contributeStatus.tokenSecret=contribute-status-token",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url=http://operator-override",
		"--set-string", "controllers.console.containers.console.args[1]=--contribute-status-token-file=/etc/courier/console/contribute-status-token",
		"--set-string", "controllers.main.containers.main.args[0]=--contribute-read-key-secret=courier-contribute-key",
		"--set-string", "controllers.main.containers.main.args[1]=--contribute-admission-bind=:8083",
		"--set-string", "controllers.main.containers.main.args[2]=--contribute-admission-key-secret=courier-contribute-key",
		"--set-string", "controllers.main.containers.main.args[3]=--contribute-read-key=status-token",
		"--set-string", "controllers.main.containers.main.args[4]=--contribute-admission-key=admission-token",
	)...)
	if !strings.Contains(sharedSecretSplitEntries, "--contribute-status-url=http://operator-override") {
		t.Fatalf("shared Secret with distinct entry names did not render:\n%s", sharedSecretSplitEntries)
	}

	// A live console with a shared entry cannot start its manager at all, so
	// the pairing fails the render even with no status URL configured.
	out, err = runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "contributeAPI.enabled=true",
		"--set", "contributeAPI.keySecret=contribute-admission-key",
		"--set", "contributeAPI.readKeySecret=contribute-admission-key",
	)...)
	if err == nil || !strings.Contains(out, "same Secret entry") {
		t.Fatalf("live console with a shared read/admission entry and no status URL render error = %v, want the shared-entry guard:\n%s", err, out)
	}
}

// TestChartContributeSharedEntryGuardWithoutConsole closes the manager-only
// gap on the shared-entry guard: with no live console, a release whose
// contributeAPI.readKeySecret names the same Secret entry as
// contributeAPI.keySecret still crash-loops validateContributeReadFlags
// (cmd/main.go), so the render must fail with operatorConsole.enabled=false.
func TestChartContributeSharedEntryGuardWithoutConsole(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// The values path with the default token key on both sides names one
	// entry for both jobs, and nothing rescues it when no console is live.
	out, err := runHelmOutput(t, chartDir,
		"template", "courier", ".",
		"--set", "operatorConsole.enabled=false",
		"--set", "contributeAPI.enabled=true",
		"--set", "contributeAPI.keySecret=contribute-admission-key",
		"--set", "contributeAPI.readKeySecret=contribute-admission-key")
	if err == nil || !strings.Contains(out, "same Secret entry") {
		t.Fatalf("manager-only shared read/admission entry render error = %v, want the shared-entry guard:\n%s", err, out)
	}

	// Raw manager args collide the same way with no console, and the guard
	// keeps the Go-flag resolution model: last occurrence wins and the key
	// defaults to token on both sides.
	out, err = runHelmOutput(t, chartDir,
		"template", "courier", ".",
		"--set-string", "controllers.main.containers.main.args[0]=--contribute-read-key-secret=courier-admission-key",
		"--set-string", "controllers.main.containers.main.args[1]=--contribute-admission-key-secret=courier-admission-key",
		"--set-string", "controllers.main.containers.main.args[2]=--contribute-read-key-secret=courier-admission-key")
	if err == nil || !strings.Contains(out, "same Secret entry") {
		t.Fatalf("manager-only raw shared read/admission entry render error = %v, want the shared-entry guard:\n%s", err, out)
	}

	// The manager check only rejects one entry serving both jobs, so the
	// same Secret with distinct effective entry names stays valid and the
	// raw --contribute-read-key/--contribute-admission-key names render.
	managerOnlySplitEntries := runHelm(t, chartDir,
		"template", "courier", ".",
		"--set-string", "controllers.main.containers.main.args[0]=--contribute-read-key-secret=courier-contribute-key",
		"--set-string", "controllers.main.containers.main.args[1]=--contribute-admission-key-secret=courier-contribute-key",
		"--set-string", "controllers.main.containers.main.args[2]=--contribute-read-key=status-token",
		"--set-string", "controllers.main.containers.main.args[3]=--contribute-admission-key=admission-token")
	if !strings.Contains(managerOnlySplitEntries, "--contribute-read-key=status-token") ||
		!strings.Contains(managerOnlySplitEntries, "--contribute-admission-key=admission-token") {
		t.Fatalf("manager-only shared Secret with distinct entry names did not render:\n%s", managerOnlySplitEntries)
	}
}

// TestChartManagerArgsParserExitGuardWithoutConsole closes the manager-only
// gap on the manager-args scan's broken outcome: a bare trailing flag, a
// malformed flag, -h/--help, or a flag the manager does not define makes
// flag.Parse (cmd/main.go) exit the manager at startup, so every release must
// fail the render instead of rendering a Deployment that crash-loops — with
// no live console to consume the scan's broken outcome first.
func TestChartManagerArgsParserExitGuardWithoutConsole(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// operatorConsole.enabled is false by default and litellm is off, so
	// nothing else consumes the scan's broken outcome: each manager args
	// list the manager would exit on must fail the render.
	brokenLists := []struct {
		name string
		args []string
	}{
		{
			name: "help flag",
			args: []string{"template", "courier", ".",
				"--set-string", "controllers.main.containers.main.args[0]=--help"},
		},
		{
			name: "malformed flag",
			args: []string{"template", "courier", ".",
				"--set", "controllers.main.containers.main.args={--=malformed}"},
		},
		{
			name: "unknown inline flag",
			args: []string{"template", "courier", ".",
				"--set-string", "controllers.main.containers.main.args[0]=--not-a-flag=x"},
		},
		{
			name: "unknown bare flag",
			args: []string{"template", "courier", ".",
				"--set-string", "controllers.main.containers.main.args[0]=--not-a-flag",
				"--set-string", "controllers.main.containers.main.args[1]=value"},
		},
		{
			// The chart's own flag injections follow raw args, so the raw
			// list carries its own executor image and empties every other
			// injection for the bare flag to end the list.
			name: "bare trailing flag",
			args: []string{
				"template", "courier", ".",
				"--set", "controllers.main.containers.main.args={--executor-image=ghcr.io/misospace/courier-opencode:v0.0.0,--done-retention}",
				"--set", "executor.openCode.agent=",
				"--set", "retention.done=",
				"--set", "retention.failed=",
				"--set", "retention.needsHuman=",
				"--set", "retention.auditKeep=",
			},
		},
	}
	for _, tc := range brokenLists {
		out, err := runHelmOutput(t, chartDir, tc.args...)
		if err == nil || !strings.Contains(out, "the manager exits at startup") {
			t.Fatalf("%s: manager-only render error = %v, want the parser-exit guard:\n%s", tc.name, err, out)
		}
	}

	// A known flag the scan does not watch still renders: the guard refuses
	// only flags the manager does not define, not flags outside the watch
	// list.
	knownUnwatched := runHelm(t, chartDir, "template", "courier", ".",
		"--set-string", "controllers.main.containers.main.args[0]=--metrics-bind-address=:9090")
	if !strings.Contains(knownUnwatched, "--metrics-bind-address=:9090") {
		t.Fatalf("known unwatched manager flag did not render:\n%s", knownUnwatched)
	}

	// A live console does not soften the guard: the manager still exits at
	// startup, and the render fails before the console's status checks run.
	out, err := runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set-string", "controllers.main.containers.main.args[0]=--help")...)
	if err == nil || !strings.Contains(out, "the manager exits at startup") {
		t.Fatalf("live console with broken manager args render error = %v, want the parser-exit guard:\n%s", err, out)
	}

	// A bare flag that consumes the next argument is not broken: the
	// two-token form the manager parses still renders.
	twoToken := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "controllers.main.containers.main.args={--done-retention,5m}")
	if !strings.Contains(twoToken, "--done-retention") {
		t.Fatalf("two-token manager args did not render:\n%s", twoToken)
	}
}

// TestChartOperatorConsoleRawEnabledContributeStatus closes the same
// deployment-boundary bypass on the read-surface guard: a console started
// only by raw controllers.console.enabled=true takes its
// --contribute-status-url from raw args, so that spelling must clear the
// manager status-read check exactly as the operatorConsole.enabled path does.
func TestChartOperatorConsoleRawEnabledContributeStatus(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	rawConsole := []string{"template", "courier", ".",
		"--set", "controllers.console.enabled=true",
		"--set", "controllers.console.containers.console.image.tag=v0.1.25",
	}

	// A raw status URL with no manager read surface fails the render in
	// every spelling Go's flag parser accepts.
	for _, urlArg := range []string{
		"--contribute-status-url=http://courier-contribute-api",
		"-contribute-status-url=http://courier-contribute-api",
	} {
		out, err := runHelmOutput(t, chartDir, append(append([]string{}, rawConsole...),
			"--set-string", "controllers.console.containers.console.args[0]="+urlArg)...)
		if err == nil || !strings.Contains(out, "requires the manager to serve status reads") {
			t.Fatalf("raw-enabled console with %q render error = %v, want the read-surface guard:\n%s", urlArg, err, out)
		}
	}

	// A bare flag consumes the next argument as its value even when that
	// argument is itself dash-prefixed, so the console still points at a
	// listener that must serve reads.
	out, err := runHelmOutput(t, chartDir, append(append([]string{}, rawConsole...),
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url",
		"--set-string", "controllers.console.containers.console.args[1]=--contribute-status-token-file=/etc/courier/console/contribute-status-token")...)
	if err == nil || !strings.Contains(out, "requires the manager to serve status reads") {
		t.Fatalf("bare raw status URL render error = %v, want the read-surface guard:\n%s", err, out)
	}

	// A trailing bare value-taking console flag is one courier-console
	// exits on, so the render fails rather than booting a console that
	// crash-loops.
	out, err = runHelmOutput(t, chartDir, append(append([]string{}, rawConsole...),
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url=http://courier-contribute-api",
		"--set-string", "controllers.console.containers.console.args[1]=--trusted-proxy")...)
	if err == nil || !strings.Contains(out, "courier-console exits at startup") {
		t.Fatalf("trailing bare console flag render error = %v, want the parser-exit guard:\n%s", err, out)
	}

	// A flag courier-console does not define is one its parser exits on too,
	// inline or bare, so the render fails for the same reason.
	out, err = runHelmOutput(t, chartDir, append(append([]string{}, rawConsole...),
		"--set-string", "controllers.console.containers.console.args[0]=--not-a-flag=x")...)
	if err == nil || !strings.Contains(out, "courier-console exits at startup") {
		t.Fatalf("unknown inline console flag render error = %v, want the parser-exit guard:\n%s", err, out)
	}

	// The same render succeeds once the manager resolves the bind, admission
	// key, and read key, from contributeAPI values or from raw manager args.
	fromValues := runHelm(t, chartDir, append(append([]string{}, rawConsole...),
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url=http://courier-contribute-api",
		"--set", "contributeAPI.enabled=true",
		"--set", "contributeAPI.keySecret=contribute-admission-key",
		"--set", "contributeAPI.readKeySecret=contribute-read-key")...)
	if !strings.Contains(fromValues, "name: courier-console") || !strings.Contains(fromValues, "--contribute-status-url=http://courier-contribute-api") {
		t.Fatalf("raw-enabled console with contributeAPI values did not render:\n%s", fromValues)
	}

	fromRawArgs := runHelm(t, chartDir, append(append([]string{}, rawConsole...),
		"--set-string", "controllers.console.containers.console.args[0]=-contribute-status-url=http://courier-contribute-api",
		"--set-string", "controllers.main.containers.main.args[0]=-contribute-read-key-secret=courier-read-key",
		"--set-string", "controllers.main.containers.main.args[1]=--contribute-admission-bind=:8083",
		"--set-string", "controllers.main.containers.main.args[2]=--contribute-admission-key-secret=courier-admission-key")...)
	if !strings.Contains(fromRawArgs, "contribute-status-url=http://courier-contribute-api") {
		t.Fatalf("raw-enabled console with raw manager read args did not render:\n%s", fromRawArgs)
	}

	// With no live console the raw args are inert: the same status URL
	// renders because no console pod will ever call it.
	inert := runHelm(t, chartDir, "template", "courier", ".",
		"--set-string", "controllers.console.containers.console.args[0]=--contribute-status-url=http://courier-contribute-api")
	if strings.Contains(inert, "name: courier-console") {
		t.Fatalf("disabled console with a raw status URL produced a console workload:\n%s", inert)
	}

	// Go stops flag parsing at the first argument it does not treat as a
	// flag, so a raw status URL behind a positional argument never reaches
	// the console binary and must not trip the read-surface guard either.
	boundaryInert := runHelm(t, chartDir, append(append([]string{}, rawConsole...),
		"--set-string", "controllers.console.containers.console.args[0]=positional",
		"--set-string", "controllers.console.containers.console.args[1]=--contribute-status-url=http://courier-contribute-api")...)
	if !strings.Contains(boundaryInert, "name: courier-console") {
		t.Fatalf("raw-enabled console with a status URL behind a positional arg did not render:\n%s", boundaryInert)
	}
}

// TestChartOperatorConsoleReadAPIToken covers the read API bearer-token
// wiring (#825): operatorConsole.readAPITokenSecret injects
// --readapi-token-file and mounts the Secret in BOTH auth modes — the run
// explorer is mode-independent — renders nothing without it, and yields the
// flag to a raw args override.
func TestChartOperatorConsoleReadAPIToken(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	tokenMode := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.readAPITokenSecret=courier-readapi-token",
	)...)
	for _, want := range []string{
		"--readapi-token-file=/etc/courier/console/readapi-token",
		"secretName: courier-readapi-token",
		"path: readapi-token",
	} {
		if !strings.Contains(tokenMode, want) {
			t.Fatalf("token-mode render with readAPITokenSecret is missing %q", want)
		}
	}

	// The explorer flag and its Secret mount follow the value, not the auth
	// mode: header mode gets the token file but none of the token-mode
	// session/tokens wiring.
	headerMode := runHelm(t, chartDir, operatorConsoleHeaderRenderArgs(
		"--set", "operatorConsole.readAPITokenSecret=courier-readapi-token",
	)...)
	for _, want := range []string{
		"--readapi-token-file=/etc/courier/console/readapi-token",
		"secretName: courier-readapi-token",
	} {
		if !strings.Contains(headerMode, want) {
			t.Fatalf("header-mode render with readAPITokenSecret is missing %q", want)
		}
	}
	for _, unwanted := range []string{
		"--session-key-file",
		"--operator-tokens-file",
		"secretName: courier-console-session",
		"secretName: courier-console-tokens",
	} {
		if strings.Contains(headerMode, unwanted) {
			t.Fatalf("header-mode render with readAPITokenSecret unexpectedly contains %q", unwanted)
		}
	}

	// No value, no wiring: the explorer stays off.
	plain := runHelm(t, chartDir, operatorConsoleRenderArgs()...)
	for _, unwanted := range []string{"--readapi-token-file", "secretName: courier-readapi-token"} {
		if strings.Contains(plain, unwanted) {
			t.Fatalf("readAPITokenSecret-less render unexpectedly contains %q", unwanted)
		}
	}

	// A raw --readapi-token-file override wins over the default injection:
	// the flag is never appended when one is already present. It must name
	// the canonical mount path, the only path the chart mounts the Secret
	// at. (The Secret volume itself stays mounted — it is driven by the
	// value, not the args.)
	overridden := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.readAPITokenSecret=courier-readapi-token",
		"--set", "controllers.console.containers.console.args[0]=--readapi-token-file=/etc/courier/console/readapi-token",
	)...)
	if !strings.Contains(overridden, "--readapi-token-file=/etc/courier/console/readapi-token") {
		t.Fatal("raw --readapi-token-file override is missing from the render")
	}
	overriddenDeployment := findDocument(t, overridden, "kind: Deployment", "name: courier-console")
	if n := strings.Count(overriddenDeployment, "--readapi-token-file="); n != 1 {
		t.Fatalf("raw --readapi-token-file override rendered %d occurrences of %q, want exactly 1 (no values-derived duplicate)", n, "--readapi-token-file=")
	}
	if !strings.Contains(overriddenDeployment, "mountPath: /etc/courier/console/readapi-token") {
		t.Fatal("raw --readapi-token-file override dropped the read API token mount")
	}

	// A raw path the chart never mounts fails the render with the canonical
	// path named.
	out, err := runHelmOutput(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.readAPITokenSecret=courier-readapi-token",
		"--set", "controllers.console.containers.console.args[0]=--readapi-token-file=/custom/path",
	)...)
	if err == nil || !strings.Contains(out, "canonical path /etc/courier/console/readapi-token") {
		t.Fatalf("raw --readapi-token-file=/custom/path render error = %v, want the canonical-path guard:\n%s", err, out)
	}
}

// TestChartOperatorConsoleForgeURL pins the #885 run-explorer forge link: an
// empty operatorConsole.forgeURL composes no outbound link (no --forge-base-url
// arg), a set value injects --forge-base-url, and a raw args value wins over
// the default injection.
func TestChartOperatorConsoleForgeURL(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// Default: no forge origin, so the explorer composes no outbound link.
	plain := runHelm(t, chartDir, operatorConsoleRenderArgs()...)
	if strings.Contains(plain, "--forge-base-url") {
		t.Fatalf("render with no operatorConsole.forgeURL unexpectedly set --forge-base-url:\n%s", plain)
	}

	// A configured forge origin reaches the console as --forge-base-url.
	linked := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.forgeURL=https://github.com",
	)...)
	if !strings.Contains(linked, "--forge-base-url=https://github.com") {
		t.Fatalf("render with operatorConsole.forgeURL is missing the injected arg:\n%s", linked)
	}

	// A raw --forge-base-url override wins: the default is never appended
	// beside it.
	overridden := runHelm(t, chartDir, operatorConsoleRenderArgs(
		"--set", "operatorConsole.forgeURL=https://github.com",
		"--set", "controllers.console.containers.console.args[0]=--forge-base-url=https://forge.internal",
	)...)
	if !strings.Contains(overridden, "--forge-base-url=https://forge.internal") {
		t.Fatalf("raw --forge-base-url override is missing from the render:\n%s", overridden)
	}
	if strings.Contains(overridden, "--forge-base-url=https://github.com") {
		t.Fatalf("default --forge-base-url was injected despite a raw override:\n%s", overridden)
	}
}

// TestChartExternalCapacity checks the externalCapacity checks transport
// (#981 minimax, #982 prometheus, #985 codex): off by default renders no flag,
// ConfigMap, or mount; a minimax check renders the checks.yaml ConfigMap the
// manager reads through --external-capacity-checks-file carrying Secret
// references only, the read-only mount, and the flag; a prometheus check
// renders with a query and a sample-freshness bound and no model or
// credential; a codex check renders with a Unix-socket app-server endpoint
// and the account it pins, and without any credential reference; the chart
// forwards fields
// faithfully and requires only capacityID and provider, since per-provider
// field requiredness is the manager's single source of truth (internal/extcap);
// an explicit --external-capacity-checks-file arg disables the transport.
func TestChartExternalCapacity(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	// Off by default: no flag, no ConfigMap, no mount.
	disabled := runHelm(t, chartDir, "template", "courier", ".")
	for _, unwanted := range []string{
		"--external-capacity-checks-file",
		"courier-external-capacity-checks",
		"/etc/courier/external-capacity",
	} {
		if strings.Contains(disabled, unwanted) {
			t.Fatalf("external-capacity-disabled chart output unexpectedly contains %q", unwanted)
		}
	}

	enabled := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "externalCapacity.enabled=true",
		"--set", "externalCapacity.checks[0].capacityID=minimax-pool",
		"--set", "externalCapacity.checks[0].provider=minimax",
		"--set", "externalCapacity.checks[0].modelName=general",
		"--set", "externalCapacity.checks[0].credentialSecretName=courier-minimax",
		"--set", "externalCapacity.checks[0].credentialSecretKey=token",
		"--set", "externalCapacity.checks[0].blockAtPercent=50",
		"--set", "externalCapacity.checks[0].baseURL=https://api.minimax.io",
	)
	for _, want := range []string{
		"--external-capacity-checks-file=/etc/courier/external-capacity/checks.yaml",
		"name: courier-external-capacity-checks",
		"mountPath: /etc/courier/external-capacity",
		"checksum/configMaps:",
	} {
		if !strings.Contains(enabled, want) {
			t.Fatalf("external-capacity chart output is missing %q", want)
		}
	}

	configMap := findDocument(t, enabled, "kind: ConfigMap", "name: courier-external-capacity-checks")
	var rendered struct {
		Data map[string]string `json:"data"`
	}
	if err := yaml.Unmarshal([]byte(configMap), &rendered); err != nil {
		t.Fatalf("parse rendered external-capacity ConfigMap: %v", err)
	}
	config, ok := rendered.Data["checks.yaml"]
	if !ok {
		t.Fatalf("external-capacity ConfigMap carries no checks.yaml key:\n%s", configMap)
	}
	var checksFile struct {
		Checks []map[string]any `json:"checks"`
	}
	if err := yaml.Unmarshal([]byte(config), &checksFile); err != nil {
		t.Fatalf("parse rendered checks.yaml: %v", err)
	}
	if len(checksFile.Checks) != 1 {
		t.Fatalf("checks.yaml carries %d checks, want 1:\n%s", len(checksFile.Checks), config)
	}
	check := checksFile.Checks[0]
	for key, want := range map[string]string{
		"capacityID":           "minimax-pool",
		"provider":             "minimax",
		"modelName":            "general",
		"credentialSecretName": "courier-minimax",
		"credentialSecretKey":  "token",
		"baseURL":              "https://api.minimax.io",
	} {
		if got := fmt.Sprintf("%v", check[key]); got != want {
			t.Fatalf("checks.yaml %s = %q, want %q:\n%s", key, got, want, config)
		}
	}
	if got := fmt.Sprintf("%v", check["blockAtPercent"]); got != "50" {
		t.Fatalf("checks.yaml blockAtPercent = %s, want 50:\n%s", got, config)
	}
	// Empty optional keys are omitted, never rendered empty.
	for _, absent := range []string{"resumeAtPercent", "pollIntervalSeconds", "timeoutSeconds"} {
		if _, ok := check[absent]; ok {
			t.Fatalf("checks.yaml carries unset optional key %q:\n%s", absent, config)
		}
	}
	// Secret references only: the check's key set is exactly the schema's,
	// so no field can carry a token value, and the render carries no
	// bearer-token surface of its own.
	wantKeys := []string{"capacityID", "provider", "modelName", "credentialSecretName", "credentialSecretKey", "blockAtPercent", "baseURL"}
	if len(check) != len(wantKeys) {
		t.Fatalf("checks.yaml check carries %d keys, want the %d schema keys:\n%s", len(check), len(wantKeys), config)
	}
	for _, key := range wantKeys {
		if _, ok := check[key]; !ok {
			t.Fatalf("checks.yaml check is missing key %q:\n%s", key, config)
		}
	}
	for _, unwanted := range []string{"Bearer ", "Authorization:", "minimax-api-key-value"} {
		if strings.Contains(enabled, unwanted) {
			t.Fatalf("external-capacity chart output unexpectedly contains %q", unwanted)
		}
	}

	// A prometheus check (#982) carries a query, a backend sample freshness
	// bound, and an http in-cluster origin, with no model and no credential
	// reference; the chart forwards it faithfully and the manager validates.
	prom := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "externalCapacity.enabled=true",
		"--set", "externalCapacity.checks[0].capacityID=local-pool",
		"--set", "externalCapacity.checks[0].provider=prometheus",
		"--set", "externalCapacity.checks[0].baseURL=http://prometheus-operated.monitoring.svc:9090",
		"--set", "externalCapacity.checks[0].query=pool_remaining_percent",
		"--set", "externalCapacity.checks[0].maxSampleAgeSeconds=90",
		"--set", "externalCapacity.checks[0].pollIntervalSeconds=30",
	)
	promConfigMap := findDocument(t, prom, "kind: ConfigMap", "name: courier-external-capacity-checks")
	var promRendered struct {
		Data map[string]string `json:"data"`
	}
	if err := yaml.Unmarshal([]byte(promConfigMap), &promRendered); err != nil {
		t.Fatalf("parse rendered external-capacity ConfigMap: %v", err)
	}
	promConfig := promRendered.Data["checks.yaml"]
	var promChecksFile struct {
		Checks []map[string]any `json:"checks"`
	}
	if err := yaml.Unmarshal([]byte(promConfig), &promChecksFile); err != nil {
		t.Fatalf("parse rendered prometheus checks.yaml: %v", err)
	}
	if len(promChecksFile.Checks) != 1 {
		t.Fatalf("checks.yaml carries %d prometheus checks, want 1:\n%s", len(promChecksFile.Checks), promConfig)
	}
	promCheck := promChecksFile.Checks[0]
	for key, want := range map[string]string{
		"capacityID": "local-pool",
		"provider":   "prometheus",
		"query":      "pool_remaining_percent",
		"baseURL":    "http://prometheus-operated.monitoring.svc:9090",
	} {
		if got := fmt.Sprintf("%v", promCheck[key]); got != want {
			t.Fatalf("checks.yaml %s = %q, want %q:\n%s", key, got, want, promConfig)
		}
	}
	if got := fmt.Sprintf("%v", promCheck["maxSampleAgeSeconds"]); got != "90" {
		t.Fatalf("checks.yaml maxSampleAgeSeconds = %s, want 90:\n%s", got, promConfig)
	}
	for _, absent := range []string{"modelName", "credentialSecretName", "credentialSecretKey"} {
		if _, ok := promCheck[absent]; ok {
			t.Fatalf("prometheus checks.yaml carries model/credential key %q:\n%s", absent, promConfig)
		}
	}

	// A codex check (#985) carries a Unix-socket app-server endpoint and the
	// account the reading must belong to, with no credential, model, query,
	// or backend sample bound; the chart forwards it faithfully and the
	// manager validates it.
	codex := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "externalCapacity.enabled=true",
		"--set", "externalCapacity.checks[0].capacityID=codex-plan",
		"--set", "externalCapacity.checks[0].provider=codex",
		"--set", "externalCapacity.checks[0].baseURL=unix:///run/codex/app-server.sock",
		"--set", "externalCapacity.checks[0].accountId=acc_123",
		"--set", "externalCapacity.checks[0].blockAtPercent=20",
		"--set", "externalCapacity.checks[0].resumeAtPercent=40",
	)
	codexConfigMap := findDocument(t, codex, "kind: ConfigMap", "name: courier-external-capacity-checks")
	var codexRendered struct {
		Data map[string]string `json:"data"`
	}
	if err := yaml.Unmarshal([]byte(codexConfigMap), &codexRendered); err != nil {
		t.Fatalf("parse rendered external-capacity ConfigMap: %v", err)
	}
	codexConfig := codexRendered.Data["checks.yaml"]
	var codexChecksFile struct {
		Checks []map[string]any `json:"checks"`
	}
	if err := yaml.Unmarshal([]byte(codexConfig), &codexChecksFile); err != nil {
		t.Fatalf("parse rendered codex checks.yaml: %v", err)
	}
	if len(codexChecksFile.Checks) != 1 {
		t.Fatalf("checks.yaml carries %d codex checks, want 1:\n%s", len(codexChecksFile.Checks), codexConfig)
	}
	codexCheck := codexChecksFile.Checks[0]
	for key, want := range map[string]string{
		"capacityID": "codex-plan",
		"provider":   "codex",
		"baseURL":    "unix:///run/codex/app-server.sock",
		"accountId":  "acc_123",
	} {
		if got := fmt.Sprintf("%v", codexCheck[key]); got != want {
			t.Fatalf("checks.yaml %s = %q, want %q:\n%s", key, got, want, codexConfig)
		}
	}
	for _, absent := range []string{"modelName", "query", "maxSampleAgeSeconds", "credentialSecretName", "credentialSecretKey"} {
		if _, ok := codexCheck[absent]; ok {
			t.Fatalf("codex checks.yaml carries key %q:\n%s", absent, codexConfig)
		}
	}

	// An explicit zero threshold is passed through for the manager to
	// reject, never dropped as falsy into a silent default.
	zeroed := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "externalCapacity.enabled=true",
		"--set", "externalCapacity.checks[0].capacityID=minimax-pool",
		"--set", "externalCapacity.checks[0].provider=minimax",
		"--set", "externalCapacity.checks[0].modelName=general",
		"--set", "externalCapacity.checks[0].credentialSecretName=courier-minimax",
		"--set", "externalCapacity.checks[0].credentialSecretKey=token",
		"--set", "externalCapacity.checks[0].blockAtPercent=0",
		"--set", "externalCapacity.checks[0].pollIntervalSeconds=0",
		"--set", "externalCapacity.checks[0].timeoutSeconds=0",
		"--set", "externalCapacity.checks[1].capacityID=local-pool",
		"--set", "externalCapacity.checks[1].provider=prometheus",
		"--set", "externalCapacity.checks[1].baseURL=http://prometheus-operated.monitoring.svc:9090",
		"--set", "externalCapacity.checks[1].query=pool_remaining_percent",
		"--set", "externalCapacity.checks[1].maxSampleAgeSeconds=0",
	)
	zeroConfigMap := findDocument(t, zeroed, "kind: ConfigMap", "name: courier-external-capacity-checks")
	for _, explicitZero := range []string{"blockAtPercent: 0", "maxSampleAgeSeconds: 0", "pollIntervalSeconds: 0", "timeoutSeconds: 0"} {
		if !strings.Contains(zeroConfigMap, explicitZero) {
			t.Fatalf("explicit %s was dropped from the rendered checks:\n%s", explicitZero, zeroConfigMap)
		}
	}

	// Enabled with no checks fails the render.
	out, err := runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "externalCapacity.enabled=true",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail without externalCapacity.checks, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "externalCapacity.enabled requires at least one entry in externalCapacity.checks") {
		t.Fatalf("helm template failed without the expected checks message:\n%s", out)
	}

	// A check missing the provider always fails the render. Per-provider field
	// requiredness (a minimax credential, a prometheus query) is validated by
	// the manager, the single source of truth across providers (#982).
	out, err = runHelmOutput(t, chartDir, "template", "courier", ".",
		"--set", "externalCapacity.enabled=true",
		"--set", "externalCapacity.checks[0].capacityID=pool-a",
	)
	if err == nil {
		t.Fatalf("expected helm template to fail for a check without provider, but it succeeded:\n%s", out)
	}
	if !strings.Contains(out, "requires each check to set capacityID and provider") {
		t.Fatalf("helm template failed without the expected per-check message:\n%s", out)
	}

	// An explicit --external-capacity-checks-file arg disables the chart
	// transport: no ConfigMap, no mount, no injected flag, no checksum.
	overridden := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "externalCapacity.enabled=true",
		"--set", "externalCapacity.checks[0].capacityID=minimax-pool",
		"--set", "externalCapacity.checks[0].provider=minimax",
		"--set", "externalCapacity.checks[0].modelName=general",
		"--set", "externalCapacity.checks[0].credentialSecretName=courier-minimax",
		"--set", "externalCapacity.checks[0].credentialSecretKey=token",
		"--set", "controllers.main.containers.main.args={--leader-elect,--external-capacity-checks-file=/custom/checks.yaml}",
	)
	if !strings.Contains(overridden, "--external-capacity-checks-file=/custom/checks.yaml") {
		t.Fatalf("explicit --external-capacity-checks-file arg missing from output")
	}
	for _, unwanted := range []string{
		"courier-external-capacity-checks",
		"/etc/courier/external-capacity",
		"checksum/configMaps",
	} {
		if strings.Contains(overridden, unwanted) {
			t.Fatalf("explicit file arg did not disable the externalCapacity transport: output contains %q", unwanted)
		}
	}
}

// TestChartExternalCapacityZai renders a zai check (#983): the chart forwards
// the provider, the Secret reference, and the thresholds, and it renders no
// model name because the coding-plan prompt pool is shared across models.
func TestChartExternalCapacityZai(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "externalCapacity.enabled=true",
		"--set", "externalCapacity.checks[0].capacityID=zai-pool",
		"--set", "externalCapacity.checks[0].provider=zai",
		"--set", "externalCapacity.checks[0].credentialSecretName=courier-zai",
		"--set", "externalCapacity.checks[0].credentialSecretKey=token",
		"--set", "externalCapacity.checks[0].blockAtPercent=20",
		"--set", "externalCapacity.checks[0].resumeAtPercent=40",
	)
	if !strings.Contains(out, "--external-capacity-checks-file=/etc/courier/external-capacity/checks.yaml") {
		t.Fatalf("external-capacity chart output is missing the checks file flag:\n%s", out)
	}

	configMap := findDocument(t, out, "kind: ConfigMap", "name: courier-external-capacity-checks")
	var rendered struct {
		Data map[string]string `json:"data"`
	}
	if err := yaml.Unmarshal([]byte(configMap), &rendered); err != nil {
		t.Fatalf("parse rendered external-capacity ConfigMap: %v", err)
	}
	config, ok := rendered.Data["checks.yaml"]
	if !ok {
		t.Fatalf("external-capacity ConfigMap carries no checks.yaml key:\n%s", configMap)
	}
	var checksFile struct {
		Checks []map[string]any `json:"checks"`
	}
	if err := yaml.Unmarshal([]byte(config), &checksFile); err != nil {
		t.Fatalf("parse rendered checks.yaml: %v", err)
	}
	if len(checksFile.Checks) != 1 {
		t.Fatalf("checks.yaml carries %d checks, want 1:\n%s", len(checksFile.Checks), config)
	}
	check := checksFile.Checks[0]
	for key, want := range map[string]string{
		"capacityID":           "zai-pool",
		"provider":             "zai",
		"credentialSecretName": "courier-zai",
		"credentialSecretKey":  "token",
	} {
		if got := fmt.Sprintf("%v", check[key]); got != want {
			t.Fatalf("checks.yaml %s = %q, want %q:\n%s", key, got, want, config)
		}
	}
	for key, want := range map[string]string{
		"blockAtPercent":  "20",
		"resumeAtPercent": "40",
	} {
		if got := fmt.Sprintf("%v", check[key]); got != want {
			t.Fatalf("checks.yaml %s = %q, want %q:\n%s", key, got, want, config)
		}
	}
	// The zai provider has no model dimension and no query, so the render
	// carries neither.
	for _, absent := range []string{"modelName", "query", "maxSampleAgeSeconds"} {
		if _, ok := check[absent]; ok {
			t.Fatalf("checks.yaml carries unsupported key %q:\n%s", absent, config)
		}
	}
	// Secret references only: the render carries no API key value.
	for _, unwanted := range []string{"Bearer ", "Authorization:", "zai-api-key-value"} {
		if strings.Contains(out, unwanted) {
			t.Fatalf("external-capacity chart output unexpectedly contains %q", unwanted)
		}
	}
}

// TestChartExternalCapacityNeuralwatt renders a neuralwatt check (#984): the
// chart forwards the provider, the Secret reference, and the thresholds, and it
// renders no model name because the quota document is account-wide.
func TestChartExternalCapacityNeuralwatt(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}

	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	out := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "externalCapacity.enabled=true",
		"--set", "externalCapacity.checks[0].capacityID=neuralwatt-pool",
		"--set", "externalCapacity.checks[0].provider=neuralwatt",
		"--set", "externalCapacity.checks[0].credentialSecretName=courier-neuralwatt",
		"--set", "externalCapacity.checks[0].credentialSecretKey=token",
		"--set", "externalCapacity.checks[0].blockAtPercent=20",
		"--set", "externalCapacity.checks[0].resumeAtPercent=40",
	)
	if !strings.Contains(out, "--external-capacity-checks-file=/etc/courier/external-capacity/checks.yaml") {
		t.Fatalf("external-capacity chart output is missing the checks file flag:\n%s", out)
	}

	configMap := findDocument(t, out, "kind: ConfigMap", "name: courier-external-capacity-checks")
	var rendered struct {
		Data map[string]string `json:"data"`
	}
	if err := yaml.Unmarshal([]byte(configMap), &rendered); err != nil {
		t.Fatalf("parse rendered external-capacity ConfigMap: %v", err)
	}
	config, ok := rendered.Data["checks.yaml"]
	if !ok {
		t.Fatalf("external-capacity ConfigMap carries no checks.yaml key:\n%s", configMap)
	}
	var checksFile struct {
		Checks []map[string]any `json:"checks"`
	}
	if err := yaml.Unmarshal([]byte(config), &checksFile); err != nil {
		t.Fatalf("parse rendered checks.yaml: %v", err)
	}
	if len(checksFile.Checks) != 1 {
		t.Fatalf("checks.yaml carries %d checks, want 1:\n%s", len(checksFile.Checks), config)
	}
	check := checksFile.Checks[0]
	for key, want := range map[string]string{
		"capacityID":           "neuralwatt-pool",
		"provider":             "neuralwatt",
		"credentialSecretName": "courier-neuralwatt",
		"credentialSecretKey":  "token",
	} {
		if got := fmt.Sprintf("%v", check[key]); got != want {
			t.Fatalf("checks.yaml %s = %q, want %q:\n%s", key, got, want, config)
		}
	}
	for key, want := range map[string]string{
		"blockAtPercent":  "20",
		"resumeAtPercent": "40",
	} {
		if got := fmt.Sprintf("%v", check[key]); got != want {
			t.Fatalf("checks.yaml %s = %s, want %s:\n%s", key, got, want, config)
		}
	}
	// The neuralwatt provider has no model dimension and no query, so the
	// render carries neither.
	for _, absent := range []string{"modelName", "query", "maxSampleAgeSeconds"} {
		if _, ok := check[absent]; ok {
			t.Fatalf("checks.yaml carries unsupported key %q:\n%s", absent, config)
		}
	}
	// Secret references only: the render carries no API key value.
	for _, unwanted := range []string{"Bearer ", "Authorization:", "neuralwatt-api-key-value"} {
		if strings.Contains(out, unwanted) {
			t.Fatalf("external-capacity chart output unexpectedly contains %q", unwanted)
		}
	}
}
