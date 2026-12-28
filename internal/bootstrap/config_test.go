package bootstrap

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
)

func TestParseValidDocument(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    runtimeImage: ghcr.io/misospace/coordinator:1.0.0
    concurrency: 3
    roles:
      coordinator: claude-sonnet-4-5
      coder: gpt-5
      reviewer: o3
    framing: |
      One A100 GPU, no load tool.
      Prefer a single parallel worker and batch reviews.
  - name: cloud
    roles:
      coordinator: claude-opus-4-5
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(profiles) != 2 {
		t.Fatalf("parsed %d profiles, want 2", len(profiles))
	}
	first := profiles[0]
	if first.Name != "local" {
		t.Fatalf("name = %q, want local", first.Name)
	}
	if first.RuntimeImage != "ghcr.io/misospace/coordinator:1.0.0" {
		t.Fatalf("runtimeImage = %q, want the configured image", first.RuntimeImage)
	}
	if first.Concurrency != 3 {
		t.Fatalf("concurrency = %d, want 3", first.Concurrency)
	}
	if len(first.Roles) != 3 || first.Roles["coordinator"] != "claude-sonnet-4-5" || first.Roles["coder"] != "gpt-5" || first.Roles["reviewer"] != "o3" {
		t.Fatalf("roles = %#v, want all three roles", first.Roles)
	}
	wantFraming := "One A100 GPU, no load tool.\nPrefer a single parallel worker and batch reviews.\n"
	if first.Framing != wantFraming {
		t.Fatalf("framing = %q, want %q", first.Framing, wantFraming)
	}
	second := profiles[1]
	if second.Name != "cloud" {
		t.Fatalf("second name = %q, want cloud", second.Name)
	}
	if second.Concurrency != 1 {
		t.Fatalf("second concurrency = %d, want default 1", second.Concurrency)
	}
}

func TestParseRequiresName(t *testing.T) {
	data := []byte(`profiles:
  - roles:
      coder: gpt-5
`)
	_, err := Parse(data)
	if err == nil || !strings.Contains(err.Error(), "name") {
		t.Fatalf("error = %v, want missing name rejected", err)
	}
}

func TestParseRejectsDuplicateNames(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
  - name: local
    roles:
      coder: o3
`)
	_, err := Parse(data)
	if err == nil || !strings.Contains(err.Error(), "duplicate") || !strings.Contains(err.Error(), "local") {
		t.Fatalf("error = %v, want duplicate name local rejected", err)
	}
}

func TestParseDefaultsOmittedConcurrency(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if profiles[0].Concurrency != 1 {
		t.Fatalf("concurrency = %d, want 1", profiles[0].Concurrency)
	}
}

func TestParseRejectsNegativeConcurrency(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    concurrency: -2
    roles:
      coder: gpt-5
`)
	_, err := Parse(data)
	if err == nil || !strings.Contains(err.Error(), "concurrency") {
		t.Fatalf("error = %v, want negative concurrency rejected", err)
	}
}

func TestParseRequiresRoles(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles: {}
`)
	_, err := Parse(data)
	if err == nil || !strings.Contains(err.Error(), "roles") {
		t.Fatalf("error = %v, want empty roles rejected", err)
	}
}

func TestParseRejectsEmptyRoleEntries(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      "": gpt-5
`)
	if _, err := Parse(data); err == nil {
		t.Fatal("empty role name was accepted")
	}

	data = []byte(`profiles:
  - name: local
    roles:
      coder: "  "
`)
	if _, err := Parse(data); err == nil {
		t.Fatal("empty model value was accepted")
	}
}

func TestParseRejectsUnknownFields(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
    surprise: true
`)
	_, err := Parse(data)
	if err == nil || !strings.Contains(err.Error(), "surprise") {
		t.Fatalf("error = %v, want unknown field surprise rejected", err)
	}
}

// TestParseRejectsResourcesClaims pins the narrowed bootstrap vocabulary: the
// config parses into PodResources, so resources.claims is an unknown field
// and the strict parse rejects it at startup rather than silently ignoring a
// value no renderer honours (#403).
func TestParseRejectsResourcesClaims(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
    resources:
      claims:
        - name: gpu
`)
	_, err := Parse(data)
	if err == nil || !strings.Contains(err.Error(), "claims") {
		t.Fatalf("error = %v, want unknown field claims rejected", err)
	}
}

func TestParseRejectsInvalidNameShapes(t *testing.T) {
	// DNS-1123 label violations: the error must name the requirement.
	dnsCases := []string{
		`profiles:
  - name: "Local/x"
    roles:
      coder: gpt-5
`,
		`profiles:
  - name: my_lane
    roles:
      coder: gpt-5
`,
		`profiles:
  - name: lane.beta
    roles:
      coder: gpt-5
`,
	}
	for _, data := range dnsCases {
		_, err := Parse([]byte(data))
		if err == nil || !strings.Contains(err.Error(), "DNS-1123") {
			t.Fatalf("error = %v, want a DNS-1123 label requirement", err)
		}
		if strings.Contains(err.Error(), "or '.'") {
			t.Fatalf("error = %v, want no guidance that dots are valid", err)
		}
	}
	// Empty-after-trim: caught by the name-is-required check.
	_, err := Parse([]byte(`profiles:
  - name: "   "
    roles:
      coder: gpt-5
`))
	if err == nil {
		t.Fatal("empty-after-trim name was accepted, want it rejected")
	}
}

func TestParseStoresTrimmedRoleEntries(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      " coordinator ": " gpt-5 "
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(profiles[0].Roles) != 1 {
		t.Fatalf("roles = %#v, want one entry", profiles[0].Roles)
	}
	if _, ok := profiles[0].Roles["coordinator"]; !ok {
		t.Fatalf("roles = %#v, want the trimmed key coordinator", profiles[0].Roles)
	}
	if profiles[0].Roles["coordinator"] != "gpt-5" {
		t.Fatalf("role coordinator = %q, want the trimmed value gpt-5", profiles[0].Roles["coordinator"])
	}
}

func TestParseRejectsDuplicateRolesAfterTrim(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      "coordinator ": gpt-5
      "coordinator": o3
`)
	_, err := Parse(data)
	if err == nil || !strings.Contains(err.Error(), "duplicate role") {
		t.Fatalf("error = %v, want duplicate role after trim rejected", err)
	}
}

func TestParseCoercesZeroConcurrencyToOne(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    concurrency: 0
    roles:
      coder: gpt-5
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if profiles[0].Concurrency != 1 {
		t.Fatalf("concurrency = %d, want 1 (explicit zero coerced)", profiles[0].Concurrency)
	}
}

func TestParseStoresTrimmedRuntimeImage(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    runtimeImage: "  ghcr.io/misospace/coordinator:1.0.0  "
    roles:
      coder: gpt-5
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if profiles[0].RuntimeImage != "ghcr.io/misospace/coordinator:1.0.0" {
		t.Fatalf("runtimeImage = %q, want it trimmed", profiles[0].RuntimeImage)
	}
}

// TestParseStoresResources pins that quantities parse without bespoke code and
// land on the profile verbatim, quantities included; an omitted key stays
// empty and is resolved later by EffectiveResources.
func TestParseStoresResources(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
    resources:
      requests:
        cpu: 250m
        memory: 512Mi
      limits:
        cpu: "2"
        memory: 4Gi
  - name: cloud
    roles:
      coder: gpt-5
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	assertResources(t, profiles[0].Resources, "250m", "512Mi", "2", "4Gi")
	if len(profiles[1].Resources.Requests) != 0 || len(profiles[1].Resources.Limits) != 0 {
		t.Fatalf("resources = %#v, want empty when the key is omitted", profiles[1].Resources)
	}
}

func assertResources(t *testing.T, got courierv1alpha1.PodResources, cpuReq, memReq, cpuLim, memLim string) {
	t.Helper()
	if got.Requests.Cpu().String() != cpuReq {
		t.Fatalf("cpu request = %s, want %s", got.Requests.Cpu(), cpuReq)
	}
	if got.Requests.Memory().String() != memReq {
		t.Fatalf("memory request = %s, want %s", got.Requests.Memory(), memReq)
	}
	if limit, ok := got.Limits[corev1.ResourceCPU]; !ok || limit.String() != cpuLim {
		t.Fatalf("cpu limit = %v, want %s", limit, cpuLim)
	}
	if limit, ok := got.Limits[corev1.ResourceMemory]; !ok || limit.String() != memLim {
		t.Fatalf("memory limit = %v, want %s", limit, memLim)
	}
}

func TestParseAcceptsSkillsAndStoresTrimmedNames(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
    skills:
      - simple-english
      - " repo-tour "
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	got := profiles[0].Skills
	if len(got) != 2 || got[0] != "simple-english" || got[1] != "repo-tour" {
		t.Fatalf("skills = %#v, want the trimmed selection in declared order", got)
	}
}

func TestParseSkillsAbsentStaysNil(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if profiles[0].Skills != nil {
		t.Fatalf("skills = %#v, want nil when the config declares none", profiles[0].Skills)
	}
}

func TestParseEmptySkillsListNormalizesToNil(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
    skills: []
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if profiles[0].Skills != nil {
		t.Fatalf("skills = %#v, want an empty list normalized to nil so the reconciler does not churn", profiles[0].Skills)
	}
}

func TestParseRejectsEmptySkillName(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
    skills:
      - "   "
`)
	_, err := Parse(data)
	if err == nil || !strings.Contains(err.Error(), "skill name must not be empty") {
		t.Fatalf("expected empty-skill rejection, got %v", err)
	}
}

func TestParseRejectsDuplicateSkillsAfterTrim(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
    skills:
      - simple-english
      - " simple-english "
`)
	_, err := Parse(data)
	if err == nil || !strings.Contains(err.Error(), `duplicate skill "simple-english" after trimming whitespace`) {
		t.Fatalf("expected duplicate-skill rejection, got %v", err)
	}
}

func TestParseRejectsInvalidSkillLabels(t *testing.T) {
	for _, name := range []string{"UPPER", "has_underscore", "-leading", "trailing-", "has.dot", "a b"} {
		data := []byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
    skills:
      - ` + name + `
`)
		_, err := Parse(data)
		if err == nil || !strings.Contains(err.Error(), "must be a valid DNS-1123 label") {
			t.Fatalf("skill %q: expected DNS-1123 rejection, got %v", name, err)
		}
	}
}

func TestParseRejectsMoreThanSixteenSkills(t *testing.T) {
	skills := make([]string, 17)
	for i := range skills {
		skills[i] = "skill-" + string(rune('a'+i))
	}
	data := "profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    skills:\n"
	for _, skill := range skills {
		data += "      - " + skill + "\n"
	}
	_, err := Parse([]byte(data))
	if err == nil || !strings.Contains(err.Error(), "skills must contain at most 16 entries") {
		t.Fatalf("expected over-cap rejection, got %v", err)
	}
	// Sixteen entries sit exactly at the cap and are accepted.
	skills = skills[:16]
	data = "profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    skills:\n"
	for _, skill := range skills {
		data += "      - " + skill + "\n"
	}
	profiles, err := Parse([]byte(data))
	if err != nil {
		t.Fatalf("Parse rejected a full sixteen-entry selection: %v", err)
	}
	if len(profiles[0].Skills) != 16 {
		t.Fatalf("skills = %#v, want all sixteen entries", profiles[0].Skills)
	}
}

func TestFileProviderRereadsOnEveryCall(t *testing.T) {
	path := filepath.Join(t.TempDir(), "profiles.yaml")
	initial := []byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
`)
	if err := os.WriteFile(path, initial, 0o644); err != nil {
		t.Fatal(err)
	}
	provider := &FileProvider{Path: path}
	profiles, err := provider.Profiles(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(profiles) != 1 || profiles[0].Name != "local" {
		t.Fatalf("profiles = %#v, want one local profile", profiles)
	}

	rotated := []byte(`profiles:
  - name: local
    concurrency: 4
    roles:
      coder: claude-sonnet-4-5
`)
	if err := os.WriteFile(path, rotated, 0o644); err != nil {
		t.Fatal(err)
	}
	profiles, err = provider.Profiles(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(profiles) != 1 || profiles[0].Concurrency != 4 || profiles[0].Roles["coder"] != "claude-sonnet-4-5" {
		t.Fatalf("after rotation profiles = %#v, want the new file content", profiles)
	}
}

func TestFileProviderMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "absent.yaml")
	provider := &FileProvider{Path: path}
	_, err := provider.Profiles(context.Background())
	if err == nil || !strings.Contains(err.Error(), path) {
		t.Fatalf("error = %v, want it to mention %s", err, path)
	}
}

func TestLoadFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "profiles.yaml")
	data := []byte(`profiles:
  - name: local
    concurrency: 2
    roles:
      coder: gpt-5
`)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	profiles, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(profiles) != 1 || profiles[0].Name != "local" || profiles[0].Concurrency != 2 {
		t.Fatalf("profiles = %#v", profiles)
	}
}

func TestParseAcceptsContextPolicy(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
    context:
      outputReservation: 8192
      roles:
        coder:
          maxInputTokens: 200000
          compactAtPercent: 60
          outputReservation: 24576
        reviewer:
          maxInputTokens: 100000
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	ctx := profiles[0].Context
	if ctx == nil {
		t.Fatal("context is nil, want the declared policy")
	}
	if ctx.CompactAtPercent != 75 {
		t.Fatalf("policy compactAtPercent = %d, want the CRD default 75 mirrored", ctx.CompactAtPercent)
	}
	if ctx.OutputReservation != 8192 {
		t.Fatalf("policy outputReservation = %d, want 8192", ctx.OutputReservation)
	}
	coder := ctx.Roles["coder"]
	if coder.MaxInputTokens != 200000 || coder.CompactAtPercent != 60 || coder.OutputReservation != 24576 {
		t.Fatalf("coder budget = %#v, want the declared ceiling and overrides", coder)
	}
	reviewer := ctx.Roles["reviewer"]
	if reviewer.MaxInputTokens != 100000 || reviewer.CompactAtPercent != 0 || reviewer.OutputReservation != 0 {
		t.Fatalf("reviewer budget = %#v, want the ceiling with unset fields left to inherit the lane policy", reviewer)
	}
}

func TestParseContextDefaultsWhenOmitted(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
    context: {}
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	ctx := profiles[0].Context
	if ctx == nil {
		t.Fatal("context is nil, want the declared empty policy")
	}
	if ctx.CompactAtPercent != 75 {
		t.Fatalf("policy compactAtPercent = %d, want the CRD default 75 mirrored", ctx.CompactAtPercent)
	}
	if ctx.OutputReservation != 0 || len(ctx.Roles) != 0 {
		t.Fatalf("policy = %#v, want zero reservation and no role entries", ctx)
	}
}

func TestParseAcceptsReasoningPolicy(t *testing.T) {
	profiles, err := Parse([]byte(`profiles:
   - name: local
     roles:
       coordinator: gpt-5
       coder: gpt-5
     reasoning:
       effort: medium
       roles:
         coordinator: high
`))
	if err != nil {
		t.Fatal(err)
	}
	reasoning := profiles[0].Reasoning
	if reasoning == nil {
		t.Fatal("reasoning is nil, want the declared policy")
	}
	if reasoning.Effort != courierv1alpha1.ReasoningEffortMedium {
		t.Fatalf("policy effort = %q, want the declared default", reasoning.Effort)
	}
	if reasoning.Roles["coordinator"] != courierv1alpha1.ReasoningEffortHigh {
		t.Fatalf("coordinator override = %q, want the declared override", reasoning.Roles["coordinator"])
	}
	if len(reasoning.Roles) != 1 {
		t.Fatalf("roles = %#v, want only the declared override", reasoning.Roles)
	}
}

func TestParseReasoningAbsent(t *testing.T) {
	profiles, err := Parse([]byte(`profiles:
   - name: local
     roles:
       coder: gpt-5
`))
	if err != nil {
		t.Fatal(err)
	}
	if profiles[0].Reasoning != nil {
		t.Fatalf("reasoning = %#v, want nil when the config declares none", profiles[0].Reasoning)
	}
}

func TestParseRejectsUnknownReasoningEffort(t *testing.T) {
	_, err := Parse([]byte(`profiles:
   - name: local
     roles:
       coder: gpt-5
     reasoning:
       effort: ultra
`))
	if err == nil || !strings.Contains(err.Error(), "ultra") {
		t.Fatalf("err = %v, want the unknown effort named", err)
	}
	_, err = Parse([]byte(`profiles:
   - name: local
     roles:
       coder: gpt-5
     reasoning:
       roles:
         coder: turbo
`))
	if err == nil || !strings.Contains(err.Error(), "turbo") {
		t.Fatalf("err = %v, want the unknown role effort named", err)
	}
	// A present-but-empty role value is rejected here exactly as the CRD's
	// enum rejects it at admission, not deferred to a late apply failure.
	_, err = Parse([]byte(`profiles:
   - name: local
     roles:
       coder: gpt-5
     reasoning:
       roles:
         coder: ""
`))
	if err == nil {
		t.Fatal("err = nil, want the empty role effort rejected")
	}
}

func TestParseAcceptsBudgetPolicy(t *testing.T) {
	profiles, err := Parse([]byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
    budget:
      maxToolCalls: 200
      wallClockSeconds: 3600
`))
	if err != nil {
		t.Fatal(err)
	}
	budget := profiles[0].Budget
	if budget == nil {
		t.Fatal("budget is nil, want the declared policy")
	}
	if budget.MaxToolCalls != 200 || budget.WallClockSeconds != 3600 {
		t.Fatalf("budget = %#v, want the declared bounds", budget)
	}
}

func TestParseBudgetAbsent(t *testing.T) {
	profiles, err := Parse([]byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
`))
	if err != nil {
		t.Fatal(err)
	}
	if profiles[0].Budget != nil {
		t.Fatalf("budget = %#v, want nil when the config declares none", profiles[0].Budget)
	}
}

func TestParseRejectsUnknownBudgetKeys(t *testing.T) {
	data := []byte("profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    budget:\n      maxToolCallsPct: 60\n")
	if _, err := Parse(data); err == nil || !strings.Contains(err.Error(), "unknown field") {
		t.Fatalf("error = %v, want unknown budget key rejected", err)
	}
}

func TestParseRejectsNegativeBudgetBounds(t *testing.T) {
	for _, content := range []string{
		"profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    budget:\n      maxToolCalls: -1\n",
		"profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    budget:\n      wallClockSeconds: -1\n",
	} {
		if _, err := Parse([]byte(content)); err == nil || !strings.Contains(err.Error(), "must not be negative") {
			t.Fatalf("error = %v, want negative budget bound rejected: %s", err, content)
		}
	}
}

// TestParseRejectsBudgetBoundsAboveCRDCaps mirrors the CRD maxima in parse:
// a profile whose bound the API server would refuse at admission must fail
// here, not churn a managed spec the server will not accept. Oversized
// wall-clock values are the safety case: the harness duration conversion
// would overflow them into a silently unenforced bound.
func TestParseRejectsBudgetBoundsAboveCRDCaps(t *testing.T) {
	for _, content := range []string{
		fmt.Sprintf("profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    budget:\n      maxToolCalls: %d\n", courierv1alpha1.BudgetPolicyMaxToolCalls+1),
		fmt.Sprintf("profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    budget:\n      wallClockSeconds: %d\n", courierv1alpha1.BudgetPolicyMaxWallClockSeconds+1),
	} {
		if _, err := Parse([]byte(content)); err == nil || !strings.Contains(err.Error(), "must not exceed") {
			t.Fatalf("error = %v, want over-cap budget bound rejected: %s", err, content)
		}
	}
	// The cap itself is the largest accepted declaration.
	for _, content := range []string{
		fmt.Sprintf("profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    budget:\n      maxToolCalls: %d\n", courierv1alpha1.BudgetPolicyMaxToolCalls),
		fmt.Sprintf("profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    budget:\n      wallClockSeconds: %d\n", courierv1alpha1.BudgetPolicyMaxWallClockSeconds),
	} {
		if _, err := Parse([]byte(content)); err != nil {
			t.Fatalf("cap-valued bound rejected: %v: %s", err, content)
		}
	}
}

func TestParseContextAbsent(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coder: gpt-5
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if profiles[0].Context != nil {
		t.Fatalf("context = %#v, want nil when the config declares none", profiles[0].Context)
	}
}

func TestParseRejectsUnknownContextKeys(t *testing.T) {
	for _, data := range [][]byte{
		[]byte("profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    context:\n      compactAtPct: 60\n"),
		[]byte("profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    context:\n      roles:\n        coder:\n          maxTokens: 1000\n"),
	} {
		if _, err := Parse(data); err == nil || !strings.Contains(err.Error(), "unknown field") {
			t.Fatalf("error = %v, want unknown context key rejected", err)
		}
	}
}

func TestParseRejectsContextPercentOutOfRange(t *testing.T) {
	for _, content := range []string{
		"profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    context:\n      compactAtPercent: 100\n",
		"profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    context:\n      compactAtPercent: -5\n",
		"profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    context:\n      roles:\n        coder:\n          compactAtPercent: 100\n",
		"profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    context:\n      roles:\n        coder:\n          compactAtPercent: -1\n",
	} {
		_, err := Parse([]byte(content))
		if err == nil || !strings.Contains(err.Error(), "compactAtPercent") {
			t.Fatalf("error = %v, want out-of-range compactAtPercent rejected: %s", err, content)
		}
	}
}

func TestParseRejectsNegativeContextReservations(t *testing.T) {
	for _, content := range []string{
		"profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    context:\n      outputReservation: -1\n",
		"profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    context:\n      roles:\n        coder:\n          outputReservation: -1\n",
		"profiles:\n  - name: local\n    roles:\n      coder: gpt-5\n    context:\n      roles:\n        coder:\n          maxInputTokens: -1\n",
	} {
		_, err := Parse([]byte(content))
		if err == nil || !strings.Contains(err.Error(), "negative") {
			t.Fatalf("error = %v, want negative context value rejected: %s", err, content)
		}
	}
}

func TestParseAcceptsCIRepairPolicy(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coordinator: claude-sonnet-4-5
    ciRepair:
      mechanicalChecks:
        - build
        - " test "
      maxAttempts: 2
      observationWindowSeconds: 900
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	policy := profiles[0].CIRepair
	if policy == nil {
		t.Fatal("ciRepair = nil, want the declared policy")
	}
	if len(policy.MechanicalChecks) != 2 || policy.MechanicalChecks[0] != "build" || policy.MechanicalChecks[1] != " test " {
		t.Fatalf("mechanicalChecks = %#v, want [build \" test \"] kept exactly as declared", policy.MechanicalChecks)
	}
	if policy.MaxAttempts != 2 {
		t.Fatalf("maxAttempts = %d, want 2", policy.MaxAttempts)
	}
	if policy.ObservationWindowSeconds != 900 {
		t.Fatalf("observationWindowSeconds = %d, want 900", policy.ObservationWindowSeconds)
	}
}

func TestParseCIRepairDefaultsObservationWindow(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coordinator: claude-sonnet-4-5
    ciRepair:
      mechanicalChecks:
        - build
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	policy := profiles[0].CIRepair
	if policy == nil {
		t.Fatal("ciRepair = nil, want the declared policy")
	}
	if policy.ObservationWindowSeconds != defaultCIRepairObservationWindowSeconds {
		t.Fatalf("observationWindowSeconds = %d, want %d", policy.ObservationWindowSeconds, defaultCIRepairObservationWindowSeconds)
	}
}

func TestParseRejectsOutOfBoundsCIRepairPolicy(t *testing.T) {
	cases := map[string]string{
		"maxAttempts": `    ciRepair:
      mechanicalChecks:
        - build
      maxAttempts: 9
`,
		"observationWindowSeconds": `    ciRepair:
      mechanicalChecks:
        - build
      observationWindowSeconds: 30
`,
		"emptyMechanicalCheck": `    ciRepair:
      mechanicalChecks:
        - ""
`,
	}
	for name, block := range cases {
		t.Run(name, func(t *testing.T) {
			data := []byte("profiles:\n  - name: local\n    roles:\n      coordinator: claude-sonnet-4-5\n" + block)
			if _, err := Parse(data); err == nil {
				t.Fatal("error = nil, want the out-of-bounds repair policy rejected")
			}
		})
	}
}

func TestParseSuspendedFieldOmitted(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coordinator: claude-sonnet-4-5
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if profiles[0].Suspended != nil {
		t.Fatalf("suspended = %v, want nil when omitted", *profiles[0].Suspended)
	}
}

func TestParseSuspendedFieldTrue(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coordinator: claude-sonnet-4-5
    suspended: true
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if profiles[0].Suspended == nil {
		t.Fatal("suspended = nil, want true")
	}
	if !*profiles[0].Suspended {
		t.Fatal("suspended = false, want true")
	}
}

func TestParseSuspendedFieldFalse(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coordinator: claude-sonnet-4-5
    suspended: false
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if profiles[0].Suspended == nil {
		t.Fatal("suspended = nil, want false")
	}
	if *profiles[0].Suspended {
		t.Fatal("suspended = true, want false")
	}
}

// TestParseRejectsNonBooleanSuspended pins the bootstrap half of the #987
// strict-boolean contract: only true/false are accepted, so a typo or a
// templated string never becomes an accidental suspension or a silently
// ignored field. The chart enforces the same rule at render time.
func TestParseRejectsNonBooleanSuspended(t *testing.T) {
	for _, tc := range []struct {
		name string
		doc  string
	}{
		{"string", "profiles:\n  - name: local\n    roles:\n      coordinator: claude-sonnet-4-5\n    suspended: affirmative\n"},
		{"quoted-true", "profiles:\n  - name: local\n    roles:\n      coordinator: claude-sonnet-4-5\n    suspended: \"true\"\n"},
		{"integer", "profiles:\n  - name: local\n    roles:\n      coordinator: claude-sonnet-4-5\n    suspended: 3\n"},
		{"list", "profiles:\n  - name: local\n    roles:\n      coordinator: claude-sonnet-4-5\n    suspended: [true]\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse([]byte(tc.doc)); err == nil {
				t.Fatalf("Parse accepted a non-boolean suspended:\n%s", tc.doc)
			}
		})
	}
}

// TestParseAcceptsEscalationTarget pins the bootstrap half of the #930
// escalation contract: a lane may name the target its unresolved design
// questions are routed to, and a canonical name is stored verbatim.
func TestParseAcceptsEscalationTarget(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coordinator: claude-sonnet-4-5
    escalation:
      target: "design-queue"
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if profiles[0].Escalation == nil {
		t.Fatal("escalation = nil, want the declared policy")
	}
	if profiles[0].Escalation.Target != "design-queue" {
		t.Fatalf("escalation.target = %q, want %q", profiles[0].Escalation.Target, "design-queue")
	}
}

// TestParseRejectsPaddedEscalationTarget pins the canonicality bootstrap and
// admission enforce alike (#930 review): the target is an opaque identity the
// source resolves, so a padded target is a configuration error, not a lane
// whose destination is the trimmed name — bootstrap must never silently
// change where the work is routed.
func TestParseRejectsPaddedEscalationTarget(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coordinator: claude-sonnet-4-5
    escalation:
      target: "  design-queue  "
`)
	if _, err := Parse(data); err == nil {
		t.Fatal("Parse accepted a padded escalation target")
	}
}

// TestParseEscalationAbsentStaysNil pins that a lane that declares no
// escalation grants none: the policy stays absent, so a run on that lane
// parks an escalated declaration as a human decision exactly as before.
func TestParseEscalationAbsentStaysNil(t *testing.T) {
	data := []byte(`profiles:
  - name: local
    roles:
      coordinator: claude-sonnet-4-5
`)
	profiles, err := Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	if profiles[0].Escalation != nil {
		t.Fatalf("escalation = %#v, want nil", profiles[0].Escalation)
	}
}

// TestParseRejectsUnusableEscalationTarget pins that a lane cannot declare
// an escalation that routes nowhere: an empty or over-long target is a
// configuration error, not a lane that grants no escalation.
func TestParseRejectsUnusableEscalationTarget(t *testing.T) {
	long := strings.Repeat("t", maxEscalationTarget+1)
	for _, tc := range []struct {
		name string
		doc  string
	}{
		{"empty", "profiles:\n  - name: local\n    roles:\n      coordinator: claude-sonnet-4-5\n    escalation:\n      target: \"   \"\n"},
		{"too long", "profiles:\n  - name: local\n    roles:\n      coordinator: claude-sonnet-4-5\n    escalation:\n      target: " + long + "\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse([]byte(tc.doc)); err == nil {
				t.Fatalf("Parse accepted an unusable escalation target:\n%s", tc.doc)
			}
		})
	}
}

// TestParseCountsEscalationTargetInCodePoints pins the shared target
// contract: the bound counts Unicode code points, like the CRD's own
// MaxLength, so a multibyte target within the bound is accepted even when
// its byte length exceeds it, and one code point beyond the bound is
// rejected (#930).
func TestParseCountsEscalationTargetInCodePoints(t *testing.T) {
	target := strings.Repeat("é", maxEscalationTarget)
	doc := "profiles:\n  - name: local\n    roles:\n      coordinator: claude-sonnet-4-5\n    escalation:\n      target: " + target + "\n"
	profiles, err := Parse([]byte(doc))
	if err != nil {
		t.Fatalf("Parse rejected a valid multibyte target (%d bytes, %d code points): %v", len(target), len([]rune(target)), err)
	}
	if profiles[0].Escalation == nil || profiles[0].Escalation.Target != target {
		t.Fatalf("escalation = %#v, want the declared multibyte target", profiles[0].Escalation)
	}

	overDoc := "profiles:\n  - name: local\n    roles:\n      coordinator: claude-sonnet-4-5\n    escalation:\n      target: " + target + "x\n"
	if _, err := Parse([]byte(overDoc)); err == nil {
		t.Fatal("Parse accepted a target one code point beyond the bound")
	}
}
