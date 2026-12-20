package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

type fakeExtractor struct {
	root string
	err  error
}

func (f fakeExtractor) Extract(context.Context, string) (string, func(), error) {
	if f.err != nil {
		return "", nil, f.err
	}
	return f.root, func() {}, nil
}

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

// buildContract renders a contract that covers the five canonical targets. The
// entries argument carries the entry list of the manager target.
func buildContract(t *testing.T, managerEntries string) string {
	t.Helper()
	var targets []string
	for _, name := range canonicalTargets {
		entries := managerEntries
		if name != "manager" {
			entries = "[]"
		}
		targets = append(targets, fmt.Sprintf(`{"target": %q, "entries": %s}`, name, entries))
	}
	return fmt.Sprintf(`{"schema": %q, "targets": [%s]}`, requirementsSchema, strings.Join(targets, ", "))
}

func buildSPDX(packages string) string {
	return fmt.Sprintf(`{"spdxVersion": "SPDX-2.3", "name": "test", "packages": [%s]}`, packages)
}

func buildPackage(name, version, license, purl string) string {
	refs := ""
	if purl != "" {
		refs = fmt.Sprintf(`, "externalRefs": [{"referenceCategory": "PACKAGE-MANAGER", "referenceType": "purl", "referenceLocator": %q}]`, purl)
	}
	return fmt.Sprintf(`{"name": %q, "versionInfo": %q, "licenseConcluded": "NOASSERTION", "licenseDeclared": %q%s}`, name, version, license, refs)
}

// benignSPDX renders an inventory with one unclassified package, so this
// input never adds a violation.
func benignSPDX(t *testing.T) string {
	t.Helper()
	return writeFile(t, "benign.spdx.json", buildSPDX(
		buildPackage("benign", "1.0.0", "NOASSERTION", "pkg:npm/benign@1.0.0")))
}

func runGate(t *testing.T, extractor imageExtractor, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr strings.Builder
	code := run(args, &stdout, &stderr, extractor)
	return code, stdout.String(), stderr.String()
}

func violationLines(stderr string) []string {
	var lines []string
	for _, line := range strings.Split(strings.TrimRight(stderr, "\n"), "\n") {
		if strings.TrimSpace(line) != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

const noticeEntry = `{
  "scope": "golang",
  "obligation": "notice",
  "delivery": "in-image",
  "evidence": [{"path": "/usr/share/doc/courier/third-party/go/go/LICENSE"}]
}`

const npmExceptionEntry = `{
  "scope": "npm",
  "obligation": "notice",
  "exception": {"reason": "the npm set travels with the image", "tracked_by": ["https://github.com/misospace/courier/issues/994"]}
}`

func TestCompliantContractAndSPDXPass(t *testing.T) {
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+noticeEntry+`, `+npmExceptionEntry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("github.com/misospace/courier", "v0.0.0", "AGPL-3.0-only", "pkg:golang/github.com%2Fmisospace%2Fcourier@v0.0.0")+", "+
			buildPackage("opencode-ai", "1.18.31", "MIT", "pkg:npm/opencode-ai@1.18.31")))

	code, stdout, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 0 {
		t.Fatalf("code = %d, want 0, stderr = %s", code, stderr)
	}
	if lines := violationLines(stderr); len(lines) != 0 {
		t.Fatalf("violations = %v, want none", lines)
	}
	if !strings.Contains(stdout, "packages=2") {
		t.Fatalf("stdout = %q, want the package count", stdout)
	}
	if !strings.Contains(stdout, "copyleft=0") {
		t.Fatalf("stdout = %q, want no copyleft package", stdout)
	}
}

func TestCopyleftPackageWithoutEntryIsAViolation(t *testing.T) {
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+noticeEntry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("libfoo", "1.2.3", "GPL-2.0-only", "pkg:npm/libfoo@1.2.3")))

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	for _, want := range []string{"target=manager", "component=libfoo", "GPL-2.0-only", "1.2.3", "config/redistribution/requirements.json"} {
		if !strings.Contains(lines[0], want) {
			t.Fatalf("violation %q does not name %q", lines[0], want)
		}
	}
}

func TestCopyleftPackageCoveredByNoticeEntryIsAViolation(t *testing.T) {
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+noticeEntry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("github.com/some/dependency", "1.0.0", "LGPL-2.1-only", "pkg:golang/github.com%2Fsome%2Fdependency@1.0.0")))

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	if !strings.Contains(lines[0], "component=github.com/some/dependency") {
		t.Fatalf("violation %q does not name the component", lines[0])
	}
}

func TestCopyleftPackageCoveredByAnExceptionPasses(t *testing.T) {
	entry := `{
  "scope": "debian",
  "obligation": "corresponding-source",
  "delivery": "third-party-source-archive",
  "exception": {"reason": "the archive lands later", "tracked_by": ["https://github.com/misospace/courier/issues/994"]}
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("libstdc++6", "12.2.0", "GPL-3.0-with-GCC-exception", "pkg:deb/debian/libstdc++6@12.2.0")))

	code, stdout, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 0 {
		t.Fatalf("code = %d, want 0, stderr = %s", code, stderr)
	}
	if lines := violationLines(stderr); len(lines) != 0 {
		t.Fatalf("violations = %v, want none", lines)
	}
	if !strings.Contains(stdout, "open_exceptions=1") {
		t.Fatalf("stdout = %q, want the open exception", stdout)
	}
}

func TestNoAssertionPackagesNeverFail(t *testing.T) {
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+noticeEntry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("mystery-a", "1.0.0", "NOASSERTION", "pkg:npm/mystery-a@1.0.0")+", "+
			buildPackage("mystery-b", "", "NOASSERTION", "")))

	code, stdout, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 0 {
		t.Fatalf("code = %d, want 0, stderr = %s", code, stderr)
	}
	if lines := violationLines(stderr); len(lines) != 0 {
		t.Fatalf("violations = %v, want none", lines)
	}
	if !strings.Contains(stdout, "unclassified=2") {
		t.Fatalf("stdout = %q, want the unclassified count", stdout)
	}
	if !strings.Contains(stdout, "mystery-a") || !strings.Contains(stdout, "mystery-b") {
		t.Fatalf("stdout = %q, want the unclassified names", stdout)
	}
}

func TestNoAssertionPackagesAddNoViolation(t *testing.T) {
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+noticeEntry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("mystery-a", "1.0.0", "NOASSERTION", "pkg:npm/mystery-a@1.0.0")+", "+
			buildPackage("libfoo", "1.2.3", "GPL-2.0-only", "pkg:npm/libfoo@1.2.3")))

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	if !strings.Contains(lines[0], "component=libfoo") {
		t.Fatalf("violation %q does not name the copyleft component", lines[0])
	}
}

func TestOwnModuleIsNeverCopyleft(t *testing.T) {
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+noticeEntry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("github.com/misospace/courier", "v1.2.3", "AGPL-3.0-only", "pkg:golang/github.com%2Fmisospace%2Fcourier@v1.2.3")))

	code, stdout, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 0 {
		t.Fatalf("code = %d, want 0, stderr = %s", code, stderr)
	}
	if lines := violationLines(stderr); len(lines) != 0 {
		t.Fatalf("violations = %v, want none", lines)
	}
	if !strings.Contains(stdout, "copyleft=0") {
		t.Fatalf("stdout = %q, want no copyleft package", stdout)
	}
}

func TestMissingTargetIsAViolation(t *testing.T) {
	contract := writeFile(t, "requirements.json",
		`{"schema": "courier-redistribution-requirements/v1", "targets": [{"target": "manager", "entries": []}]}`)
	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", benignSPDX(t))
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 4 {
		t.Fatalf("violations = %v, want one for each missing target", lines)
	}
	if !strings.Contains(lines[0], "target=coordinator") {
		t.Fatalf("violation %q does not name the missing target", lines[0])
	}
}

func TestUnknownTargetIsAViolation(t *testing.T) {
	contract := writeFile(t, "requirements.json",
		`{"schema": "courier-redistribution-requirements/v1", "targets": [
  {"target": "manager", "entries": []},
  {"target": "coordinator", "entries": []},
  {"target": "coordinator-go", "entries": []},
  {"target": "harness", "entries": []},
  {"target": "harness-go", "entries": []},
  {"target": "console", "entries": []}
]}`)
	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", benignSPDX(t))
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	if !strings.Contains(lines[0], "target=console") {
		t.Fatalf("violation %q does not name the unknown target", lines[0])
	}
}

func TestUnknownTargetArgumentIsAViolation(t *testing.T) {
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+noticeEntry+`]`))
	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "console", "--sbom", benignSPDX(t))
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	if !strings.Contains(lines[0], "target=console") {
		t.Fatalf("violation %q does not name the unknown target", lines[0])
	}
}

func TestEntryWithoutEvidenceAndExceptionIsAViolation(t *testing.T) {
	entry := `{"scope": "npm", "obligation": "notice", "delivery": "in-image"}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))
	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", benignSPDX(t))
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	for _, want := range []string{"component=npm", "no delivery evidence and no exception", "add the evidence or record an exception with the tracking issue"} {
		if !strings.Contains(lines[0], want) {
			t.Fatalf("violation %q does not contain %q", lines[0], want)
		}
	}
}

func TestExceptionWithoutTrackingURLIsAViolation(t *testing.T) {
	entry := `{"scope": "npm", "obligation": "notice", "exception": {"reason": "waiting for the archive"}}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))
	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", benignSPDX(t))
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	if !strings.Contains(lines[0], "tracked_by") {
		t.Fatalf("violation %q does not name the missing tracking URL", lines[0])
	}
}

func TestEvidenceOutsideTheImageRootIsAViolation(t *testing.T) {
	entry := `{"scope": "npm", "obligation": "notice", "evidence": [{"path": "/etc/passwd"}]}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))
	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", benignSPDX(t))
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	if !strings.Contains(lines[0], "/usr/share/doc/courier") {
		t.Fatalf("violation %q does not name the evidence root", lines[0])
	}
}

func TestImageEvidenceChecks(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "third-party", "git"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	tarball := filepath.Join(root, "third-party", "git", "git-v2.47.3.tar.gz")
	if err := os.WriteFile(tarball, []byte("tarball"), 0o600); err != nil {
		t.Fatalf("write tarball: %v", err)
	}
	digest, err := fileSHA256(tarball)
	if err != nil {
		t.Fatalf("digest: %v", err)
	}

	entry := fmt.Sprintf(`{
  "component": "git",
  "version": "2.47.3",
  "obligation": "corresponding-source",
  "delivery": "in-image",
  "evidence": [
    {"path": "/usr/share/doc/courier/third-party/git/git-v2.47.3.tar.gz", "sha256": %q},
    {"path": "/usr/share/doc/courier/third-party/git/COPYING"}
  ]
}`, digest)
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))

	code, _, stderr := runGate(t, fakeExtractor{root: root}, "--requirements", contract, "--target", "manager", "--image", "courier:ci")
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	if !strings.Contains(lines[0], "COPYING") {
		t.Fatalf("violation %q does not name the missing path", lines[0])
	}
}

func TestImageDigestMismatchIsAViolation(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "third-party", "git"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "third-party", "git", "COPYING"), []byte("copying"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	entry := `{
  "component": "git",
  "version": "2.47.3",
  "obligation": "corresponding-source",
  "delivery": "in-image",
  "evidence": [
    {"path": "/usr/share/doc/courier/third-party/git/COPYING", "sha256": "0000000000000000000000000000000000000000000000000000000000000000"}
  ]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))

	code, _, stderr := runGate(t, fakeExtractor{root: root}, "--requirements", contract, "--target", "manager", "--image", "courier:ci")
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	if !strings.Contains(lines[0], "sha256") {
		t.Fatalf("violation %q does not name the digest", lines[0])
	}
}

func TestImageEvidencePassesAgainstTheFakeTree(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "third-party", "go", "go"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "third-party", "go", "go", "LICENSE"), []byte("license"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(root, "third-party", "go", "modules", "github.com"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "third-party", "go", "modules", "github.com", "LICENSE"), []byte("license"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	entry := `{
  "scope": "golang",
  "obligation": "notice",
  "delivery": "in-image",
  "evidence": [
    {"path": "/usr/share/doc/courier/third-party/go/go/LICENSE"},
    {"glob": "/usr/share/doc/courier/third-party/go/modules/*"}
  ]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))

	code, _, stderr := runGate(t, fakeExtractor{root: root}, "--requirements", contract, "--target", "manager", "--image", "courier:ci")
	if code != 0 {
		t.Fatalf("code = %d, want 0, stderr = %s", code, stderr)
	}
	if lines := violationLines(stderr); len(lines) != 0 {
		t.Fatalf("violations = %v, want none", lines)
	}
}

func TestEvidenceLocationProblems(t *testing.T) {
	cases := []struct {
		value   string
		problem string
	}{
		{"/usr/share/doc/courier/third-party/git/COPYING", ""},
		{"/usr/share/doc/courier/third-party/go/modules/*", ""},
		{"/etc/passwd", "is outside " + evidenceRoot},
		{evidenceRoot, "is outside " + evidenceRoot},
		{"/usr/share/doc/courier/../secret", "contains a .. segment"},
		{"/usr/share/doc/courier/third-party/../../secret", "contains a .. segment"},
		{"/usr/share/doc/courier/third-party\x00go", "contains a null byte"},
	}
	for _, test := range cases {
		if got := evidenceLocationProblem(test.value); got != test.problem {
			t.Errorf("evidenceLocationProblem(%q) = %q, want %q", test.value, got, test.problem)
		}
	}
}

func TestLocalPathRejectsUnsafeLocations(t *testing.T) {
	root := t.TempDir()
	for _, value := range []string{
		"/etc/passwd",
		evidenceRoot,
		"/usr/share/doc/courier/../secret",
		"/usr/share/doc/courier/third-party/../../secret",
		"/usr/share/doc/courier/third-party\x00go/LICENSE",
	} {
		if got, err := localPath(root, value); err == nil {
			t.Errorf("localPath(%q) = %q, want a rejection", value, got)
		}
	}
	if globHasFile(root, "/usr/share/doc/courier/../*") {
		t.Errorf("globHasFile accepted a .. traversal pattern")
	}
	got, err := localPath(root, "/usr/share/doc/courier/third-party/git/COPYING")
	if err != nil {
		t.Fatalf("localPath: %v", err)
	}
	if want := filepath.Join(root, "third-party", "git", "COPYING"); got != want {
		t.Errorf("localPath = %q, want %q", got, want)
	}
}

func TestEvidencePathTraversalCannotReadOutsideTheImage(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(base, "secret"), []byte("secret"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	entry := `{
  "scope": "npm",
  "obligation": "notice",
  "evidence": [{"path": "/usr/share/doc/courier/../secret"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))

	code, _, stderr := runGate(t, fakeExtractor{root: root}, "--requirements", contract, "--target", "manager", "--image", "courier:ci")
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 2 {
		t.Fatalf("violations = %v, want the contract and the image rejection", lines)
	}
	for _, line := range lines {
		if !strings.Contains(line, "/usr/share/doc/courier/../secret") || !strings.Contains(line, "..") {
			t.Fatalf("violation %q does not name the rejected traversal", line)
		}
	}
}

func TestEvidenceGlobTraversalIsAViolation(t *testing.T) {
	entry := `{
  "scope": "npm",
  "obligation": "notice",
  "evidence": [{"glob": "/usr/share/doc/courier/../*"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", benignSPDX(t))
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 || !strings.Contains(lines[0], "contains a .. segment") {
		t.Fatalf("violations = %v, want the glob traversal rejection", lines)
	}
}

func TestEvidenceNullByteIsAViolation(t *testing.T) {
	entry := `{
  "scope": "npm",
  "obligation": "notice",
  "evidence": [{"path": "/usr/share/doc/courier/third-party\u0000go/LICENSE"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", benignSPDX(t))
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 || !strings.Contains(lines[0], "contains a null byte") {
		t.Fatalf("violations = %v, want the null byte rejection", lines)
	}
}

func TestEvidenceSymlinkEscapingTheRootIsAViolation(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	if err := os.MkdirAll(filepath.Join(root, "third-party", "go", "go"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	outside := filepath.Join(base, "outside")
	if err := os.WriteFile(outside, []byte("outside content"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	link := filepath.Join(root, "third-party", "go", "go", "LICENSE")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	entry := `{
  "scope": "golang",
  "obligation": "notice",
  "delivery": "in-image",
  "evidence": [{"path": "/usr/share/doc/courier/third-party/go/go/LICENSE"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))

	code, _, stderr := runGate(t, fakeExtractor{root: root}, "--requirements", contract, "--target", "manager", "--image", "courier:ci")
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 || !strings.Contains(lines[0], "resolves outside the image content") {
		t.Fatalf("violations = %v, want the escaping symlink rejection", lines)
	}
}

func TestEvidenceSymlinkInsideTheRootPasses(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "third-party", "go", "go"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "third-party", "go", "go", "LICENSE.real"), []byte("license"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := os.Symlink("LICENSE.real", filepath.Join(root, "third-party", "go", "go", "LICENSE")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	entry := `{
  "scope": "golang",
  "obligation": "notice",
  "delivery": "in-image",
  "evidence": [{"path": "/usr/share/doc/courier/third-party/go/go/LICENSE"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))

	code, _, stderr := runGate(t, fakeExtractor{root: root}, "--requirements", contract, "--target", "manager", "--image", "courier:ci")
	if code != 0 {
		t.Fatalf("code = %d, want 0, stderr = %s", code, stderr)
	}
	if lines := violationLines(stderr); len(lines) != 0 {
		t.Fatalf("violations = %v, want none", lines)
	}
}

func TestGlobMatchSymlinkEscapingTheRootDoesNotPass(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	modules := filepath.Join(root, "third-party", "go", "modules")
	if err := os.MkdirAll(modules, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	outside := filepath.Join(base, "outside")
	if err := os.WriteFile(outside, []byte("outside"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(modules, "dep")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	entry := `{
  "scope": "golang",
  "obligation": "notice",
  "delivery": "in-image",
  "evidence": [{"glob": "/usr/share/doc/courier/third-party/go/modules/*"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))

	code, _, stderr := runGate(t, fakeExtractor{root: root}, "--requirements", contract, "--target", "manager", "--image", "courier:ci")
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 || !strings.Contains(lines[0], "does not carry a file for") {
		t.Fatalf("violations = %v, want the glob rejection", lines)
	}
}

func TestStaleVersionEntryDoesNotCoverANewerPackage(t *testing.T) {
	entry := `{
  "component": "libfoo",
  "version": "1.2.3",
  "obligation": "corresponding-source",
  "delivery": "in-image",
  "evidence": [{"path": "/usr/share/doc/courier/third-party/libfoo/LICENSE"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("libfoo", "1.2.4", "GPL-2.0-only", "pkg:npm/libfoo@1.2.4")))

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	for _, want := range []string{"component=libfoo", "1.2.4", "pins the version 1.2.3"} {
		if !strings.Contains(lines[0], want) {
			t.Fatalf("violation %q does not name %q", lines[0], want)
		}
	}
}

func TestPinnedVersionEntryCoversTheSameVersion(t *testing.T) {
	entry := `{
  "component": "libfoo",
  "version": "1.2.3",
  "obligation": "corresponding-source",
  "delivery": "in-image",
  "evidence": [{"path": "/usr/share/doc/courier/third-party/libfoo/LICENSE"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("libfoo", "1.2.3", "GPL-2.0-only", "pkg:npm/libfoo@1.2.3")))

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 0 {
		t.Fatalf("code = %d, want 0, stderr = %s", code, stderr)
	}
	if lines := violationLines(stderr); len(lines) != 0 {
		t.Fatalf("violations = %v, want none", lines)
	}
}

func TestVersionUnpinnedEntryCoversAnyVersion(t *testing.T) {
	entry := `{
  "component": "libfoo",
  "obligation": "corresponding-source",
  "delivery": "in-image",
  "evidence": [{"path": "/usr/share/doc/courier/third-party/libfoo/LICENSE"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("libfoo", "1.2.4", "GPL-2.0-only", "pkg:npm/libfoo@1.2.4")))

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 0 {
		t.Fatalf("code = %d, want 0, stderr = %s", code, stderr)
	}
	if lines := violationLines(stderr); len(lines) != 0 {
		t.Fatalf("violations = %v, want none", lines)
	}
}

func TestStaleVersionEntryReportsForANoticeOnlyPackage(t *testing.T) {
	entries := `[
  {
    "scope": "npm",
    "obligation": "notice",
    "exception": {"reason": "the npm set travels with the image", "tracked_by": ["https://github.com/misospace/courier/issues/994"]}
  },
  {
    "component": "opencode-ai",
    "version": "1.18.31",
    "obligation": "notice",
    "delivery": "in-image",
    "evidence": [{"path": "/usr/share/doc/courier/third-party/opencode/LICENSE"}]
  }
]`
	contract := writeFile(t, "requirements.json", buildContract(t, entries))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("opencode-ai", "1.19.0", "MIT", "pkg:npm/opencode-ai@1.19.0")))

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	for _, want := range []string{"component=opencode-ai", "1.19.0", "pins the version 1.18.31"} {
		if !strings.Contains(lines[0], want) {
			t.Fatalf("violation %q does not name %q", lines[0], want)
		}
	}
}

func TestMatchingPinForANoticeOnlyPackagePasses(t *testing.T) {
	entry := `{
  "component": "opencode-ai",
  "version": "1.18.31",
  "obligation": "notice",
  "delivery": "in-image",
  "evidence": [{"path": "/usr/share/doc/courier/third-party/opencode/LICENSE"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("opencode-ai", "1.18.31", "MIT", "pkg:npm/opencode-ai@1.18.31")))

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 0 {
		t.Fatalf("code = %d, want 0, stderr = %s", code, stderr)
	}
	if lines := violationLines(stderr); len(lines) != 0 {
		t.Fatalf("violations = %v, want none", lines)
	}
}

func TestNoticePackageWithoutCoverageIsAViolation(t *testing.T) {
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+noticeEntry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("libbar", "1.0.0", "MIT", "pkg:npm/libbar@1.0.0")))

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	for _, want := range []string{"component=libbar", "MIT", "no contract entry covers it", "add a notice entry"} {
		if !strings.Contains(lines[0], want) {
			t.Fatalf("violation %q does not contain %q", lines[0], want)
		}
	}
}

func TestNoticePackageCoveredByScopeEntryPasses(t *testing.T) {
	entry := `{
  "scope": "npm",
  "obligation": "notice",
  "delivery": "in-image",
  "evidence": [{"path": "/usr/share/doc/courier/third-party/npm/LICENSE"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("libbar", "1.0.0", "MIT", "pkg:npm/libbar@1.0.0")))

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 0 {
		t.Fatalf("code = %d, want 0, stderr = %s", code, stderr)
	}
	if lines := violationLines(stderr); len(lines) != 0 {
		t.Fatalf("violations = %v, want none", lines)
	}
}

func TestNoticePackageCoveredByExceptionPasses(t *testing.T) {
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+npmExceptionEntry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("libbar", "1.0.0", "MIT", "pkg:npm/libbar@1.0.0")))

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 0 {
		t.Fatalf("code = %d, want 0, stderr = %s", code, stderr)
	}
	if lines := violationLines(stderr); len(lines) != 0 {
		t.Fatalf("violations = %v, want none", lines)
	}
}

func TestStaleVersionEntryReportsEvenWhenAScopeCoversThePackage(t *testing.T) {
	entries := `[
  {
    "scope": "golang",
    "obligation": "corresponding-source",
    "delivery": "in-image",
    "evidence": [{"path": "/usr/share/doc/courier/third-party/go/go/LICENSE"}]
  },
  {
    "component": "libfoo",
    "version": "1.2.3",
    "obligation": "corresponding-source",
    "delivery": "in-image",
    "evidence": [{"path": "/usr/share/doc/courier/third-party/libfoo/LICENSE"}]
  }
]`
	contract := writeFile(t, "requirements.json", buildContract(t, entries))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("libfoo", "1.2.4", "GPL-2.0-only", "pkg:golang/github.com%2Fsome%2Flibfoo@1.2.4")))

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	for _, want := range []string{"component=libfoo", "1.2.4", "pins the version 1.2.3"} {
		if !strings.Contains(lines[0], want) {
			t.Fatalf("violation %q does not name %q", lines[0], want)
		}
	}
}

func TestManifestCheck(t *testing.T) {
	entry := `{
  "component": "libfoo",
  "version": "1.2.3",
  "obligation": "corresponding-source",
  "delivery": "third-party-source-archive",
  "evidence": [{"path": "/usr/share/doc/courier/third-party/libfoo/LICENSE"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))
	manifest := writeFile(t, "manifest.json",
		`{"schema": "courier-third-party-source-manifest/v1", "release": "v1.0.0", "components": [
  {"name": "libfoo", "version": "1.2.3", "kind": "npm", "license": "GPL-2.0-only", "artifacts": []}
]}`)

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--manifest", manifest)
	if code != 0 {
		t.Fatalf("code = %d, want 0, stderr = %s", code, stderr)
	}
	if lines := violationLines(stderr); len(lines) != 0 {
		t.Fatalf("violations = %v, want none", lines)
	}

	empty := writeFile(t, "manifest.json",
		`{"schema": "courier-third-party-source-manifest/v1", "release": "v1.0.0", "components": []}`)
	code, _, stderr = runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--manifest", empty)
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	if !strings.Contains(lines[0], "component=libfoo") || !strings.Contains(lines[0], "package-third-party-source.py") {
		t.Fatalf("violation %q does not name the component and the action", lines[0])
	}
}

func TestSPDXWithoutPackagesIsAViolation(t *testing.T) {
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+noticeEntry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(""))
	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	if !strings.Contains(lines[0], "lists no packages") {
		t.Fatalf("violation %q does not name the empty inventory", lines[0])
	}
}

func TestWrongSchemaIsAUsageError(t *testing.T) {
	contract := writeFile(t, "requirements.json", `{"schema": "wrong/v1", "targets": []}`)
	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", benignSPDX(t))
	if code != 2 {
		t.Fatalf("code = %d, want 2", code)
	}
	if !strings.Contains(stderr, requirementsSchema) {
		t.Fatalf("stderr = %q, want the expected schema", stderr)
	}
}

func TestMissingFlagsAreAUsageError(t *testing.T) {
	code, _, _ := runGate(t, fakeExtractor{}, "--target", "manager")
	if code != 2 {
		t.Fatalf("code = %d, want 2", code)
	}
	code, _, _ = runGate(t, fakeExtractor{}, "--requirements", "requirements.json")
	if code != 2 {
		t.Fatalf("code = %d, want 2", code)
	}
}

func TestNoPackageInputIsAUsageError(t *testing.T) {
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+noticeEntry+`]`))
	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager")
	if code != 2 {
		t.Fatalf("code = %d, want 2", code)
	}
	if !strings.Contains(stderr, "at least one of --sbom, --image, or --manifest") {
		t.Fatalf("stderr = %q, want the missing-input error", stderr)
	}
}

func TestRepositoryContractCoversTheCanonicalTargets(t *testing.T) {
	agreement, err := loadContract(filepath.Join("..", "..", "config", "redistribution", "requirements.json"))
	if err != nil {
		t.Fatalf("load contract: %v", err)
	}
	if violations := checkContractTargets(agreement); len(violations) != 0 {
		t.Fatalf("violations = %v, want none", violations)
	}
	for _, target := range agreement.Targets {
		if violations := validateEntries(target.Target, target.Entries); len(violations) != 0 {
			t.Fatalf("target %s has violations %v", target.Target, violations)
		}
	}
}

func TestClassifyLicense(t *testing.T) {
	cases := []struct {
		license string
		want    licenseClass
	}{
		{"NOASSERTION", licenseUnclassified},
		{"NONE", licenseUnclassified},
		{"", licenseUnclassified},
		{"MIT", licenseNotice},
		{"Apache-2.0", licenseNotice},
		{"GPL-2.0-only", licenseCopyleft},
		{"LGPL-2.1-or-later", licenseCopyleft},
		{"AGPL-3.0-only", licenseCopyleft},
		{"GNU General Public License v2 or later", licenseCopyleft},
		{"Mozilla Public License 2.0", licenseNotice},
	}
	for _, test := range cases {
		class, _ := classifyLicense(test.license, test.license)
		if class != test.want {
			t.Errorf("classifyLicense(%q) = %v, want %v", test.license, class, test.want)
		}
	}
}

func TestScopeForPackage(t *testing.T) {
	cases := []struct {
		name string
		purl string
		want string
	}{
		{"libc6", "pkg:deb/debian/libc6@2.36", "debian"},
		{"opencode-ai", "pkg:npm/opencode-ai@1.18.31", "npm"},
		{"github.com/misospace/courier", "pkg:golang/github.com%2Fmisospace%2Fcourier@v0.0.0", "golang"},
		{"some-binary", "", "other"},
	}
	for _, test := range cases {
		pkg := spdxPackage{Name: test.name}
		if test.purl != "" {
			pkg.ExternalRefs = []spdxExternalRef{{ReferenceType: "purl", ReferenceLocator: test.purl}}
		}
		if got := scopeForPackage(pkg); got != test.want {
			t.Errorf("scopeForPackage(%s) = %s, want %s", test.name, got, test.want)
		}
	}
}

func TestImageExtractorErrorIsAViolation(t *testing.T) {
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+noticeEntry+`]`))
	code, _, stderr := runGate(t, fakeExtractor{err: errors.New("docker is not available")},
		"--requirements", contract, "--target", "manager", "--image", "courier:ci")
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	if !strings.Contains(lines[0], "cannot be inspected") {
		t.Fatalf("violation %q does not say that the image cannot be inspected", lines[0])
	}
}

func TestEmptyEvidenceFileIsAViolation(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "third-party", "go", "go"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "third-party", "go", "go", "LICENSE"), nil, 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	entry := `{
  "scope": "golang",
  "obligation": "notice",
  "delivery": "in-image",
  "evidence": [{"path": "/usr/share/doc/courier/third-party/go/go/LICENSE"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))

	code, _, stderr := runGate(t, fakeExtractor{root: root}, "--requirements", contract, "--target", "manager", "--image", "courier:ci")
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	if !strings.Contains(lines[0], "LICENSE") || !strings.Contains(lines[0], "empty") {
		t.Fatalf("violation %q does not name the empty file", lines[0])
	}
}

func TestManifestScopeObligationFailsClosedWithoutInventory(t *testing.T) {
	entry := `{
  "scope": "debian",
  "obligation": "corresponding-source",
  "delivery": "third-party-source-archive",
  "evidence": [{"path": "/usr/share/doc/courier/third-party/debian/LICENSE"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))
	manifest := writeFile(t, "manifest.json",
		`{"schema": "courier-third-party-source-manifest/v1", "release": "v1.0.0", "components": [
  {"name": "libstdc++6", "version": "12.2.0", "kind": "debian", "license": "GPL-3.0", "artifacts": []}
]}`)

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--manifest", manifest)
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	for _, want := range []string{"component=debian", "without an SPDX inventory", "--sbom"} {
		if !strings.Contains(lines[0], want) {
			t.Fatalf("violation %q does not contain %q", lines[0], want)
		}
	}
}

func TestManifestScopeProofRejectsWrongKind(t *testing.T) {
	entry := `{
  "scope": "debian",
  "obligation": "corresponding-source",
  "delivery": "third-party-source-archive",
  "evidence": [{"path": "/usr/share/doc/courier/third-party/debian/LICENSE"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("libstdc++6", "12.2.0", "GPL-3.0-with-GCC-exception", "pkg:deb/debian/libstdc++6@12.2.0")))
	manifest := writeFile(t, "manifest.json",
		`{"schema": "courier-third-party-source-manifest/v1", "release": "v1.0.0", "components": [
  {"name": "libstdc++6", "version": "12.2.0", "kind": "npm", "license": "GPL-3.0", "artifacts": []}
]}`)

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom, "--manifest", manifest)
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	for _, want := range []string{"component=debian", "libstdc++6", "12.2.0"} {
		if !strings.Contains(lines[0], want) {
			t.Fatalf("violation %q does not contain %q", lines[0], want)
		}
	}
}

func TestArchiveObligationWithoutManifestIsAViolation(t *testing.T) {
	entry := `{
  "component": "libfoo",
  "version": "1.2.3",
  "obligation": "corresponding-source",
  "delivery": "third-party-source-archive",
  "evidence": [{"path": "/usr/share/doc/courier/third-party/libfoo/LICENSE"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))
	sbom := benignSPDX(t)

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom)
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	if !strings.Contains(lines[0], "ran without --manifest") {
		t.Fatalf("violation %q does not name the missing manifest", lines[0])
	}
}

func TestManifestScopeProofCoversInventoryPackages(t *testing.T) {
	entry := `{
  "scope": "debian",
  "obligation": "corresponding-source",
  "delivery": "third-party-source-archive",
  "evidence": [{"path": "/usr/share/doc/courier/third-party/debian/LICENSE"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("libstdc++6", "12.2.0", "GPL-3.0-with-GCC-exception", "pkg:deb/debian/libstdc++6@12.2.0")))
	manifest := writeFile(t, "manifest.json",
		`{"schema": "courier-third-party-source-manifest/v1", "release": "v1.0.0", "components": [
  {"name": "libstdc++6", "version": "12.2.0", "kind": "debian", "license": "GPL-3.0", "artifacts": []}
]}`)

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom, "--manifest", manifest)
	if code != 0 {
		t.Fatalf("code = %d, want 0, stderr = %s", code, stderr)
	}
	if lines := violationLines(stderr); len(lines) != 0 {
		t.Fatalf("violations = %v, want none", lines)
	}
}

func TestManifestScopeProofRejectsUnrelatedComponent(t *testing.T) {
	entry := `{
  "scope": "debian",
  "obligation": "corresponding-source",
  "delivery": "third-party-source-archive",
  "evidence": [{"path": "/usr/share/doc/courier/third-party/debian/LICENSE"}]
}`
	contract := writeFile(t, "requirements.json", buildContract(t, `[`+entry+`]`))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("libstdc++6", "12.2.0", "GPL-3.0-with-GCC-exception", "pkg:deb/debian/libstdc++6@12.2.0")))
	manifest := writeFile(t, "manifest.json",
		`{"schema": "courier-third-party-source-manifest/v1", "release": "v1.0.0", "components": [
  {"name": "libfoo", "version": "1.2.0", "kind": "debian", "license": "GPL-2.0", "artifacts": []}
]}`)

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom, "--manifest", manifest)
	if code != 1 {
		t.Fatalf("code = %d, want 1", code)
	}
	lines := violationLines(stderr)
	if len(lines) != 1 {
		t.Fatalf("violations = %v, want exactly one", lines)
	}
	for _, want := range []string{"component=debian", "libstdc++6", "12.2.0"} {
		if !strings.Contains(lines[0], want) {
			t.Fatalf("violation %q does not contain %q", lines[0], want)
		}
	}
}

func TestManifestScopeProofSkipsComponentCoveredPackages(t *testing.T) {
	entries := `[
  {
    "scope": "debian",
    "obligation": "corresponding-source",
    "delivery": "third-party-source-archive",
    "evidence": [{"path": "/usr/share/doc/courier/third-party/debian/LICENSE"}]
  },
  {
    "component": "libstdc++6",
    "version": "12.2.0",
    "obligation": "corresponding-source",
    "delivery": "in-image",
    "evidence": [{"path": "/usr/share/doc/courier/third-party/libstdc++6/LICENSE"}]
  }
]`
	contract := writeFile(t, "requirements.json", buildContract(t, entries))
	sbom := writeFile(t, "sbom.spdx.json", buildSPDX(
		buildPackage("libstdc++6", "12.2.0", "GPL-3.0-with-GCC-exception", "pkg:deb/debian/libstdc++6@12.2.0")))
	manifest := writeFile(t, "manifest.json",
		`{"schema": "courier-third-party-source-manifest/v1", "release": "v1.0.0", "components": []}`)

	code, _, stderr := runGate(t, fakeExtractor{}, "--requirements", contract, "--target", "manager", "--sbom", sbom, "--manifest", manifest)
	if code != 0 {
		t.Fatalf("code = %d, want 0, stderr = %s", code, stderr)
	}
	if lines := violationLines(stderr); len(lines) != 0 {
		t.Fatalf("violations = %v, want none", lines)
	}
}

func TestContractGitDigestMatchesTheImageLicenseScript(t *testing.T) {
	script, err := os.ReadFile(filepath.Join("..", "..", "hack", "verify-image-licenses.sh"))
	if err != nil {
		t.Fatalf("read the image license script: %v", err)
	}
	digest := ""
	for _, line := range strings.Split(string(script), "\n") {
		if !strings.Contains(line, "git-v") || !strings.Contains(line, "sha256sum -c") {
			continue
		}
		digest = regexp.MustCompile(`[0-9a-f]{64}`).FindString(line)
		break
	}
	if digest == "" {
		t.Fatal("the image license script pins no sha256 for the git tarball")
	}

	agreement, err := loadContract(filepath.Join("..", "..", "config", "redistribution", "requirements.json"))
	if err != nil {
		t.Fatalf("load contract: %v", err)
	}
	pinned := false
	for _, target := range agreement.Targets {
		for _, entry := range target.Entries {
			if entry.Component == nil || *entry.Component != "git" {
				continue
			}
			for _, evidence := range entry.Evidence {
				if evidence.SHA256 == digest {
					pinned = true
				}
			}
		}
	}
	if !pinned {
		t.Fatalf("the contract does not pin the sha256 %s that hack/verify-image-licenses.sh pins", digest)
	}
}

func TestWorkflowsRunTheGateForEveryTarget(t *testing.T) {
	root := filepath.Join("..", "..")
	for _, workflow := range []string{
		filepath.Join(".github", "workflows", "ci.yaml"),
		filepath.Join(".github", "workflows", "release.yaml"),
	} {
		data, err := os.ReadFile(filepath.Join(root, workflow))
		if err != nil {
			t.Fatalf("read %s: %v", workflow, err)
		}
		for _, target := range canonicalTargets {
			pattern := regexp.MustCompile(`--target ` + regexp.QuoteMeta(target) + `\s`)
			if !pattern.Match(data) {
				t.Fatalf("%s does not run the gate for the target %s", workflow, target)
			}
		}
	}
}

func TestWorkflowsBuildTheCanonicalTargets(t *testing.T) {
	root := filepath.Join("..", "..")
	for _, workflow := range []string{
		filepath.Join(".github", "workflows", "ci.yaml"),
		filepath.Join(".github", "workflows", "release.yaml"),
	} {
		targets := workflowBuildTargets(t, filepath.Join(root, workflow))
		if len(targets) != len(canonicalTargets) {
			t.Fatalf("%s builds %v, want the five canonical targets", workflow, targets)
		}
		for _, target := range canonicalTargets {
			found := false
			for _, built := range targets {
				if built == target {
					found = true
				}
			}
			if !found {
				t.Fatalf("%s does not build the target %s", workflow, target)
			}
		}
	}
}

func workflowBuildTargets(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var targets []string
	seen := map[string]bool{}
	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "target:") {
			continue
		}
		name := strings.TrimSpace(strings.TrimPrefix(trimmed, "target:"))
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		targets = append(targets, name)
	}
	return targets
}
