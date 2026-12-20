package courier

import (
	"encoding/json"
	"os/exec"
	"reflect"
	"strings"
	"testing"

	"github.com/prometheus/prometheus/promql/parser"
	"sigs.k8s.io/yaml"
)

// packagedAlerts mirrors the canonical A1-A8 severities the rendered
// PrometheusRule must preserve (observability/rules/courier-alerts.yml).
var packagedAlerts = map[string]string{
	"CourierSourceDiscoveryFailing":          "warning",
	"CourierLaneSaturatedQueueWaitRising":    "info",
	"CourierLaneReservationWedge":            "warning",
	"CourierRunFailureRateElevated":          "warning",
	"CourierLifecycleReportsStuck":           "warning",
	"CourierTerminalDiagnosticConcentration": "warning",
	"CourierMetricsScrapeErrors":             "warning",
	"CourierControllerDown":                  "critical",
}

type packagedRule struct {
	Alert       string            `json:"alert"`
	Expr        string            `json:"expr"`
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
}

type packagedPrometheusRule struct {
	Spec struct {
		Groups []struct {
			Name  string         `json:"name"`
			Rules []packagedRule `json:"rules"`
		} `json:"groups"`
	} `json:"spec"`
}

// TestChartPackagedObservabilityAssetsMatchSource is the asset drift check:
// the chart's packaged copies must stay byte-identical to the canonical
// observability/ sources, so a released chart carries the matching assets and
// no duplicate is maintained by hand.
func TestChartPackagedObservabilityAssetsMatchSource(t *testing.T) {
	for _, path := range []string{
		"observability/dashboards/courier-overview.json",
		"observability/rules/courier-alerts.yml",
	} {
		packaged := mustReadChartFile(t, path)
		source := mustReadRepositoryFile(t, path)
		if packaged != source {
			t.Fatalf("packaged chart asset %s has drifted from observability/ source", path)
		}
	}
}

func TestChartGrafanaDashboardOptional(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	disabled := runHelm(t, chartDir, "template", "courier", ".")
	for _, unwanted := range []string{"grafana-dashboards", "courier-overview.json"} {
		if strings.Contains(disabled, unwanted) {
			t.Fatalf("grafanaDashboards-disabled output unexpectedly contains %q", unwanted)
		}
	}

	enabled := runHelm(t, chartDir, "template", "courier", ".",
		"--namespace", "courier-system",
		"--set", "grafanaDashboards.enabled=true",
		"--set", "grafanaDashboards.labels.grafana_dashboard=1",
		"--set", "grafanaDashboards.annotations.owner=platform",
	)

	source := mustReadRepositoryFile(t, "observability/dashboards/courier-overview.json")
	var wantDashboard map[string]any
	if err := json.Unmarshal([]byte(source), &wantDashboard); err != nil {
		t.Fatalf("canonical dashboard JSON does not parse: %v", err)
	}

	doc := findDocument(t, enabled, "kind: ConfigMap", "name: courier-grafana-dashboards")
	if !strings.Contains(doc, "namespace: courier-system") {
		t.Fatalf("dashboard ConfigMap is not namespaced to the release namespace:\n%s", doc)
	}
	for _, want := range []string{"grafana_dashboard: \"1\"", "owner: \"platform\"", "app.kubernetes.io/name: courier"} {
		if !strings.Contains(doc, want) {
			t.Fatalf("dashboard ConfigMap is missing configured/common label or annotation %q:\n%s", want, doc)
		}
	}
	// The embedded JSON must equal the canonical asset (datasource variable and
	// Grafana {{ }} legend tokens survive verbatim, not Helm-interpolated).
	var cm struct {
		Data map[string]string `json:"data"`
	}
	if err := yaml.Unmarshal([]byte(doc), &cm); err != nil {
		t.Fatalf("parse dashboard ConfigMap: %v", err)
	}
	embedded := cm.Data["courier-overview.json"]
	if embedded == "" {
		t.Fatal("dashboard ConfigMap has no courier-overview.json data key")
	}
	var gotDashboard map[string]any
	if err := json.Unmarshal([]byte(embedded), &gotDashboard); err != nil {
		t.Fatalf("embedded dashboard JSON does not parse: %v", err)
	}
	if !reflect.DeepEqual(gotDashboard, wantDashboard) {
		t.Fatal("embedded dashboard JSON differs from the canonical release asset")
	}
	if !strings.Contains(embedded, "${DS_PROMETHEUS}") {
		t.Fatal("embedded dashboard lost its ${DS_PROMETHEUS} datasource variable")
	}
	if !strings.Contains(embedded, "{{source}}") {
		t.Fatal("embedded dashboard lost its Grafana {{ }} legend token (Helm interpolated it)")
	}
}

func TestChartPrometheusRuleOptional(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	disabled := runHelm(t, chartDir, "template", "courier", ".")
	if strings.Contains(disabled, "prometheus-rules") || strings.Contains(disabled, "kind: PrometheusRule") {
		t.Fatal("prometheusRule-disabled output unexpectedly renders a PrometheusRule")
	}

	enabled := runHelm(t, chartDir, "template", "courier", ".",
		"--namespace", "courier-system",
		"--set", "prometheusRule.enabled=true",
		"--set", "prometheusRule.labels.team=sre",
	)
	doc := findDocument(t, enabled, "kind: PrometheusRule", "name: courier-prometheus-rules")
	if !strings.Contains(doc, "namespace: courier-system") || !strings.Contains(doc, "team: \"sre\"") {
		t.Fatalf("PrometheusRule is missing the release namespace or configured label:\n%s", doc)
	}

	var rule packagedPrometheusRule
	if err := yaml.Unmarshal([]byte(doc), &rule); err != nil {
		t.Fatalf("parse PrometheusRule: %v", err)
	}
	if len(rule.Spec.Groups) != 1 {
		t.Fatalf("want one rule group, got %d", len(rule.Spec.Groups))
	}
	if got := rule.Spec.Groups[0].Name; got != "courier" {
		t.Fatalf("rule group name = %q, want courier", got)
	}
	if len(rule.Spec.Groups[0].Rules) != len(packagedAlerts) {
		t.Fatalf("want %d rules, got %d", len(packagedAlerts), len(rule.Spec.Groups[0].Rules))
	}
	var controllerDown packagedRule
	for _, r := range rule.Spec.Groups[0].Rules {
		wantSeverity, ok := packagedAlerts[r.Alert]
		if !ok {
			t.Fatalf("unexpected alert %q in rendered PrometheusRule", r.Alert)
		}
		if r.Labels["severity"] != wantSeverity {
			t.Errorf("%s: severity = %q, want %q", r.Alert, r.Labels["severity"], wantSeverity)
		}
		if _, isTemplate := r.Annotations["summary"]; !isTemplate {
			t.Errorf("%s: missing summary annotation", r.Alert)
		}
		if r.Alert == "CourierControllerDown" {
			controllerDown = r
		}
	}
	if controllerDown.Alert == "" {
		t.Fatal("CourierControllerDown missing from rendered PrometheusRule")
	}

	// A8's canonical job regex is the deployment-specific knob; the chart must
	// scope it to this release's metrics Service, leave no ".*courier.*" behind,
	// and keep the derived expression valid PromQL.
	if strings.Contains(doc, ".*courier.*") {
		t.Fatal("rendered PrometheusRule still carries the un-scoped .*courier.* job matcher")
	}
	if !strings.Contains(controllerDown.Expr, `up{service="courier-metrics",namespace="courier-system"}`) {
		t.Fatalf("CourierControllerDown not scoped to the release metrics Service: %s", controllerDown.Expr)
	}
	if _, err := parser.NewParser(parser.Options{}).ParseExpr(controllerDown.Expr); err != nil {
		t.Fatalf("derived CourierControllerDown expr is not valid PromQL: %v\n%s", err, controllerDown.Expr)
	}
	// Prometheus templating in annotations must be preserved, not consumed by Helm.
	if !strings.Contains(controllerDown.Annotations["summary"], "{{ $labels") &&
		!strings.Contains(enabled, "{{ $labels.") {
		t.Fatal("rendered PrometheusRule lost its Prometheus {{ $labels.* }} templating")
	}
}

func TestChartPrometheusRuleScrapeOverrides(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	byService := runHelm(t, chartDir, "template", "courier", ".",
		"--namespace", "monitoring",
		"--set", "prometheusRule.enabled=true",
		"--set", "prometheusRule.scrapeService=custom-courier-scrape",
	)
	doc := findDocument(t, byService, "kind: PrometheusRule", "name: courier-prometheus-rules")
	if !strings.Contains(doc, `up{service="custom-courier-scrape",namespace="monitoring"}`) {
		t.Fatalf("scrapeService override not applied:\n%s", doc)
	}

	raw := runHelm(t, chartDir, "template", "courier", ".",
		"--set", "prometheusRule.enabled=true",
		"--set", `prometheusRule.controllerDownMatcher=up{job="courier-operator"}`,
	)
	doc = findDocument(t, raw, "kind: PrometheusRule", "name: courier-prometheus-rules")
	if !strings.Contains(doc, `up{job="courier-operator"}`) {
		t.Fatalf("controllerDownMatcher override not applied:\n%s", doc)
	}
}

// TestChartObservabilityFlagsIndependent proves each flag installs on its own
// and that all three combine, so enabling one never requires another and the
// default render is unchanged.
func TestChartObservabilityFlagsIndependent(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	chartDir := copyChart(t)
	configureChartRepository(t)
	runHelm(t, chartDir, "dependency", "build")

	cases := []struct {
		name     string
		args     []string
		wantKind []string
	}{
		{"serviceMonitor only", []string{"serviceMonitor.enabled=true"}, []string{"kind: ServiceMonitor"}},
		{"dashboard only", []string{"grafanaDashboards.enabled=true"}, []string{"kind: ConfigMap"}},
		{"rule only", []string{"prometheusRule.enabled=true"}, []string{"kind: PrometheusRule"}},
		{"all three", []string{
			"serviceMonitor.enabled=true",
			"grafanaDashboards.enabled=true",
			"prometheusRule.enabled=true",
		}, []string{"kind: ServiceMonitor", "kind: ConfigMap", "kind: PrometheusRule"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"template", "courier", "."}
			for _, a := range tc.args {
				args = append(args, "--set", a)
			}
			out := runHelm(t, chartDir, args...)
			for _, kind := range tc.wantKind {
				if !strings.Contains(out, kind) {
					t.Fatalf("output missing %s for args %v", kind, tc.args)
				}
			}
			unwanted := map[string]bool{
				"kind: ServiceMonitor": true,
				"kind: ConfigMap":      true,
				"kind: PrometheusRule": true,
			}
			for _, kind := range tc.wantKind {
				delete(unwanted, kind)
			}
			for kind := range unwanted {
				if strings.Contains(out, kind) {
					t.Fatalf("output unexpectedly contains %s for args %v", kind, tc.args)
				}
			}
		})
	}
}
