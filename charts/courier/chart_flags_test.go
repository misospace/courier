package courier

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// boolFlagNames collects every flag registered as boolean (flag.Bool/BoolVar
// on any FlagSet receiver) in the Go package at dir.
type registryFlags struct {
	bools     map[string]bool
	value     map[string]bool
	bindFlags []string
	unsafe    []string // registrations whose boolness this test cannot see
}

func scanFlagRegistry(t *testing.T, dir string) registryFlags {
	t.Helper()
	reg := registryFlags{bools: map[string]bool{}, value: map[string]bool{}}
	fset := token.NewFileSet()
	//lint:ignore SA1019 the scan is build-tag agnostic by design; go/packages is not needed here.
	pkgs, err := parser.ParseDir(fset, dir, nil, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", dir, err)
	}
	for _, pkg := range pkgs {
		for name, file := range pkg.Files {
			if strings.HasSuffix(name, "_test.go") {
				continue
			}
			ast.Inspect(file, func(n ast.Node) bool {
				if decl, ok := n.(*ast.FuncDecl); ok && decl.Recv != nil && decl.Name.Name == "IsBoolFlag" {
					reg.unsafe = append(reg.unsafe, name+": IsBoolFlag method")
					return true
				}
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				nameArg := -1
				switch sel.Sel.Name {
				case "Bool", "BoolVar":
					nameArg = map[string]int{"Bool": 0, "BoolVar": 1}[sel.Sel.Name]
				case "String", "StringVar", "Int", "IntVar", "Int64", "Int64Var", "Float64", "Float64Var", "Duration", "DurationVar", "Var":
					nameArg = map[string]int{"StringVar": 1, "IntVar": 1, "Int64Var": 1, "Float64Var": 1, "DurationVar": 1, "Var": 1}[sel.Sel.Name]
					if nameArg < 0 {
						nameArg = 0
					}
				case "Func":
					// flag.Func produces a value with IsBoolFlag() true.
					reg.unsafe = append(reg.unsafe, name+": flag.Func")
				case "BindFlags":
					if recv, ok := sel.X.(*ast.Ident); ok {
						reg.bindFlags = append(reg.bindFlags, recv.Name)
					} else {
						reg.bindFlags = append(reg.bindFlags, "?")
					}
				}
				if nameArg < 0 || nameArg >= len(call.Args) {
					return true
				}
				lit, ok := call.Args[nameArg].(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					return true
				}
				flagName := strings.Trim(lit.Value, "`\"'")
				if sel.Sel.Name == "Bool" || sel.Sel.Name == "BoolVar" {
					reg.bools[flagName] = true
				} else {
					reg.value[flagName] = true
				}
				return true
			})
		}
	}
	return reg
}

func templateStringList(t *testing.T, source, varName string) []string {
	t.Helper()
	match := regexp.MustCompile(`\$` + varName + ` := \(list([^)]*)\)`).FindStringSubmatch(source)
	if match == nil {
		t.Fatalf("chart template declares no $%s list", varName)
	}
	var names []string
	for _, sub := range regexp.MustCompile(`"([^"]*)"`).FindAllStringSubmatch(match[1], -1) {
		names = append(names, sub[1])
	}
	return names
}

func sameStringSet(list []string, set map[string]bool) bool {
	if len(list) != len(set) {
		return false
	}
	for _, name := range list {
		if !set[name] {
			return false
		}
	}
	return true
}

// TestGoFlagRegistriesMatchBinaries pins the boolean-flag lists in
// templates/common.yaml.tpl and templates/_arg-scan.tpl and the
// courier.scanGoFlags define to the flag registries of the binaries that
// parse manager and console args, so the chart's arg model cannot drift from
// what cmd/main.go and cmd/courier-console/main.go actually accept.
func TestGoFlagRegistriesMatchBinaries(t *testing.T) {
	manager := scanFlagRegistry(t, filepath.Join("..", "..", "cmd"))
	console := scanFlagRegistry(t, filepath.Join("..", "..", "cmd", "courier-console"))

	// zap-devel is the one boolean flag sigs.k8s.io/controller-runtime
	// v0.25.3 pkg/log/zap BindFlags adds (the other four take values and
	// implement no IsBoolFlag). cmd/main.go binds exactly that receiver.
	if len(manager.bindFlags) != 1 || manager.bindFlags[0] != "opts" {
		t.Fatalf("cmd/main.go BindFlags receivers = %v, want the single zap receiver opts; extend this test if a new dependency registers flags", manager.bindFlags)
	}
	if !regexp.MustCompile(`opts := zap\.Options\{`).MatchString(mustReadRepositoryFile(t, "cmd/main.go")) {
		t.Fatal("cmd/main.go opts no longer comes from zap.Options; re-derive the zap-contributed boolean flags")
	}
	for _, reg := range []registryFlags{manager, console} {
		if len(reg.unsafe) > 0 {
			t.Fatalf("flag registration beyond Bool/BoolVar/String*/Var: %v; a flag.Func or IsBoolFlag value is boolean, so add its name to the bool list in charts/courier/templates/common.yaml.tpl", reg.unsafe)
		}
	}
	if len(console.bindFlags) > 0 {
		t.Fatalf("cmd/courier-console registers dependency flags through BindFlags %v; re-derive the console boolean list", console.bindFlags)
	}

	managerExpected := map[string]bool{"zap-devel": true}
	for name := range manager.bools {
		managerExpected[name] = true
	}
	template := mustReadChartFile(t, "templates/common.yaml.tpl")
	scan := mustReadChartFile(t, "templates/_arg-scan.tpl")
	if got := templateStringList(t, template, "managerBoolFlags"); !sameStringSet(got, managerExpected) {
		t.Fatalf("$managerBoolFlags = %v, want the boolean flags registered by cmd/main.go plus zap-devel %v", got, sortedKeys(managerExpected))
	}
	if got := templateStringList(t, scan, "consoleBoolFlags"); !sameStringSet(got, console.bools) {
		t.Fatalf("$consoleBoolFlags = %v, want the boolean flags registered by cmd/courier-console/main.go %v", got, sortedKeys(console.bools))
	}

	// $managerKnownFlags and $consoleKnownFlags pin every flag each binary
	// registers, so courier.scanGoFlags can refuse a flag the binary does
	// not define. The manager registry also carries the five
	// zap.Options.BindFlags flags and the kubeconfig flag
	// controller-runtime's pkg/client/config init registers on
	// flag.CommandLine; the console parses its own FlagSet, so its registry
	// is exactly parseFlags.
	managerKnown := map[string]bool{}
	for name := range manager.value {
		managerKnown[name] = true
	}
	for name := range manager.bools {
		managerKnown[name] = true
	}
	managerKnown["zap-devel"] = true
	managerKnown["zap-encoder"] = true
	managerKnown["zap-log-level"] = true
	managerKnown["zap-stacktrace-level"] = true
	managerKnown["zap-time-encoding"] = true
	managerKnown["kubeconfig"] = true
	if got := templateStringList(t, template, "managerKnownFlags"); !sameStringSet(got, managerKnown) {
		t.Fatalf("$managerKnownFlags = %v, want every flag cmd/main.go and its dependency flag registrations accept %v", got, sortedKeys(managerKnown))
	}
	consoleKnown := map[string]bool{}
	for name := range console.value {
		consoleKnown[name] = true
	}
	for name := range console.bools {
		consoleKnown[name] = true
	}
	if got := templateStringList(t, scan, "consoleKnownFlags"); !sameStringSet(got, consoleKnown) {
		t.Fatalf("$consoleKnownFlags = %v, want every flag cmd/courier-console/main.go registers %v", got, sortedKeys(consoleKnown))
	}

	// Every flag courier.scanGoFlags watches must exist in the binary that
	// resolves it: a bare watched value flag takes the next argument and a
	// bare watched boolean records true, and the pinned bool lists decide
	// which model each watched flag follows.
	managerWatch := []string{
		"contribute-read-key-secret", "contribute-admission-bind", "contribute-admission-key-secret", "contribute-read-key", "contribute-admission-key",
		"executor-image", "opencode-agent", "github-mcp-url", "context7-mcp-url", "metrics-mcp-url",
		"dispatch-base-url", "dispatch-agent-name", "dispatch-queue-lane", "dispatch-lane", "dispatch-lane-binding", "dispatch-fallback-queue-lanes",
		"dispatch-rebase-executor", "dispatch-rebase-capable", "dispatch-rebase-lane", "dispatch-poll-interval", "dispatch-http-timeout",
		"label-source-repos", "label-source-trigger-label", "label-source-fix-label", "label-source-lane", "label-source-poll-interval",
		"git-credential-secret", "github-credential-secret", "observer-credential-secret",
		"forge-providers-file", "run-namespace", "harness-image", "lane-runtime-image", "probe-image", "dependency-cache-service", "dependency-cache-port",
		"evidence-intake-key-secret", "evidence-intake-bind", "evidence-intake-service",
		"readapi-token-secret", "readapi-bind",
		"operator-api-token-secret", "operator-api-bind",
		"bootstrap-lane-profiles-file", "cron-schedules-file", "skill-bundles-file", "external-capacity-checks-file",
		"done-retention", "failed-retention", "needs-human-retention", "terminal-audit-keep", "leader-election-id",
		"owned-namespace", "broker-tokenreview-cluster-role",
	}
	consoleWatch := []string{"actions-token-file", "actions-url", "auth-mode", "backend-url", "bind", "contribute-status-token-file", "contribute-status-url", "contribute-token-file", "contribute-url", "cookie-secure", "forge-base-url", "oidc-allowed-groups", "oidc-allowed-subjects", "oidc-callback-url", "oidc-client-id", "oidc-client-secret-file", "oidc-group-claim", "oidc-issuer", "oidc-scopes", "operator-tokens-file", "readapi-token-file", "session-key-file", "trusted-header", "trusted-proxy"}
	for _, name := range managerWatch {
		if !manager.value[name] {
			t.Fatalf("watched manager flag --%s is not registered as a value flag in cmd/main.go", name)
		}
	}
	// A watched boolean resolves under the bool model: a bare --flag records
	// true and consumes no next argument, so the watch lists must pin them to
	// the binary's boolean registrations too.
	managerBoolWatch := []string{"dispatch-enabled", "label-source-enabled", "secure-mode"}
	for _, name := range managerBoolWatch {
		if !manager.bools[name] {
			t.Fatalf("watched manager flag --%s is not registered as a boolean flag in cmd/main.go", name)
		}
	}
	for _, name := range consoleWatch {
		if !console.value[name] && !console.bools[name] {
			t.Fatalf("watched console flag --%s is not registered in cmd/courier-console/main.go", name)
		}
	}
	for _, name := range append(append(managerWatch, managerBoolWatch...), consoleWatch...) {
		if !strings.Contains(template, `"`+name+`"`) {
			t.Fatalf("chart template no longer watches --%s", name)
		}
	}
	if !strings.Contains(scan, `define "courier.scanGoFlags"`) {
		t.Fatal(`templates/_arg-scan.tpl no longer defines "courier.scanGoFlags"`)
	}
}

func sortedKeys(set map[string]bool) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
