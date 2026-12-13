// Command redistribution verifies that the third-party components conveyed in a
// Courier image meet the redistribution requirements recorded in
// config/redistribution/requirements.json.
//
// The gate never fails on a package whose SPDX license is NOASSERTION. It
// counts those packages and reports their names so that a reviewer can look at
// them by hand.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const (
	requirementsSchema     = "courier-redistribution-requirements/v1"
	manifestSchema         = "courier-third-party-source-manifest/v1"
	evidenceRoot           = "/usr/share/doc/courier"
	maxReportedNames       = 20
	imageExtractionTimeout = 10 * time.Minute
)

var canonicalTargets = []string{"manager", "coordinator", "coordinator-go", "harness", "harness-go"}

var knownScopes = map[string]bool{"debian": true, "npm": true, "golang": true, "other": true}

var knownObligations = map[string]bool{"corresponding-source": true, "notice": true}

var knownDeliveries = map[string]bool{"in-image": true, "third-party-source-archive": true}

type contract struct {
	Schema  string           `json:"schema"`
	Targets []contractTarget `json:"targets"`
}

type contractTarget struct {
	Target  string          `json:"target"`
	Entries []contractEntry `json:"entries"`
}

type contractEntry struct {
	Scope      *string            `json:"scope"`
	Component  *string            `json:"component"`
	Version    string             `json:"version"`
	Obligation string             `json:"obligation"`
	Delivery   string             `json:"delivery"`
	Evidence   []contractEvidence `json:"evidence"`
	Exception  *contractException `json:"exception"`
}

type contractEvidence struct {
	Path   string `json:"path"`
	Glob   string `json:"glob"`
	SHA256 string `json:"sha256"`
}

type contractException struct {
	Reason    string   `json:"reason"`
	TrackedBy []string `json:"tracked_by"`
}

func (e contractEntry) label() string {
	if e.Component != nil && *e.Component != "" {
		return *e.Component
	}
	if e.Scope != nil && *e.Scope != "" {
		return *e.Scope
	}
	return "unknown"
}

type sourceManifest struct {
	Schema     string              `json:"schema"`
	Release    string              `json:"release"`
	Components []manifestComponent `json:"components"`
}

type manifestComponent struct {
	Name    string `json:"name"`
	Version string `json:"version"`
	Kind    string `json:"kind"`
	License string `json:"license"`
}

type spdxDocument struct {
	Packages []spdxPackage `json:"packages"`
}

type spdxPackage struct {
	Name             string            `json:"name"`
	VersionInfo      string            `json:"versionInfo"`
	LicenseConcluded string            `json:"licenseConcluded"`
	LicenseDeclared  string            `json:"licenseDeclared"`
	ExternalRefs     []spdxExternalRef `json:"externalRefs"`
}

type spdxExternalRef struct {
	ReferenceCategory string `json:"referenceCategory"`
	ReferenceType     string `json:"referenceType"`
	ReferenceLocator  string `json:"referenceLocator"`
}

func (p spdxPackage) purl() string {
	for _, ref := range p.ExternalRefs {
		if strings.EqualFold(ref.ReferenceType, "purl") {
			return ref.ReferenceLocator
		}
	}
	return ""
}

type licenseClass int

const (
	licenseUnclassified licenseClass = iota
	licenseNotice
	licenseCopyleft
)

var licenseTokenPattern = regexp.MustCompile(`[A-Za-z0-9][A-Za-z0-9.+_-]*`)

// The full names of the copyleft licenses. A package reported under one of
// these names is copyleft even when it carries no GPL token.
var copyleftLicenseNames = []string{
	"GNU General Public License",
	"GNU Lesser General Public License",
	"GNU Affero General Public License",
}

// classifyLicense reads the concluded and the declared license of a package.
// A package is copyleft when one of the two licenses names the GPL family, as
// a token or as a full license name. A package whose licenses are all unknown
// is unclassified.
func classifyLicense(concluded, declared string) (licenseClass, string) {
	candidates := []string{concluded, declared}
	license := ""
	for _, candidate := range candidates {
		if isUnknownLicense(candidate) {
			continue
		}
		if license == "" {
			license = candidate
		}
	}
	if license == "" {
		return licenseUnclassified, ""
	}
	for _, candidate := range candidates {
		if isUnknownLicense(candidate) {
			continue
		}
		if isCopyleftLicense(candidate) {
			return licenseCopyleft, candidate
		}
	}
	return licenseNotice, license
}

func isUnknownLicense(license string) bool {
	switch strings.ToUpper(strings.TrimSpace(license)) {
	case "", "NOASSERTION", "NONE", "UNKNOWN":
		return true
	}
	return false
}

func isCopyleftLicense(license string) bool {
	upper := strings.ToUpper(license)
	for _, name := range copyleftLicenseNames {
		if strings.Contains(upper, strings.ToUpper(name)) {
			return true
		}
	}
	for _, token := range licenseTokenPattern.FindAllString(license, -1) {
		if strings.Contains(strings.ToUpper(token), "GPL") {
			return true
		}
	}
	return false
}

type imageExtractor interface {
	Extract(ctx context.Context, ref string) (root string, cleanup func(), err error)
}

type dockerExtractor struct{}

func (dockerExtractor) Extract(ctx context.Context, ref string) (string, func(), error) {
	out, err := exec.CommandContext(ctx, "docker", "create", ref).Output()
	if err != nil {
		return "", nil, fmt.Errorf("docker create %s: %w", ref, err)
	}
	container := strings.TrimSpace(string(out))
	dir, err := os.MkdirTemp("", "courier-redistribution-")
	if err != nil {
		_ = exec.Command("docker", "rm", container).Run()
		return "", nil, err
	}
	cleanup := func() {
		_ = exec.Command("docker", "rm", container).Run()
		_ = os.RemoveAll(dir)
	}
	// The trailing "/." copies the content of the directory, so the extracted
	// root maps one to one onto the evidence paths.
	copied, err := exec.CommandContext(ctx, "docker", "cp", container+":/usr/share/doc/courier/.", dir).CombinedOutput()
	if err != nil {
		cleanup()
		return "", nil, fmt.Errorf("docker cp %s: %w: %s", container, err, strings.TrimSpace(string(copied)))
	}
	return dir, cleanup, nil
}

type spdxReport struct {
	packages         int
	copyleft         int
	unclassified     int
	unclassifiedName []string
}

type openException struct {
	label     string
	trackedBy []string
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, dockerExtractor{}))
}

func run(args []string, stdout, stderr io.Writer, extractor imageExtractor) int {
	flags := flag.NewFlagSet("redistribution", flag.ContinueOnError)
	flags.SetOutput(stderr)
	requirementsPath := flags.String("requirements", "", "path of the redistribution requirements contract")
	target := flags.String("target", "", "image target to verify")
	sbomPath := flags.String("sbom", "", "path of the SPDX JSON file of the image")
	imageRef := flags.String("image", "", "image reference to inspect")
	manifestPath := flags.String("manifest", "", "path of the third-party source manifest")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if *requirementsPath == "" || *target == "" {
		fmt.Fprintln(stderr, "error: --requirements and --target are required")
		flags.Usage()
		return 2
	}
	if *sbomPath == "" && *imageRef == "" && *manifestPath == "" {
		fmt.Fprintln(stderr, "error: at least one of --sbom, --image, or --manifest is required")
		flags.Usage()
		return 2
	}

	agreement, err := loadContract(*requirementsPath)
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 2
	}

	var violations []string
	violations = append(violations, checkContractTargets(agreement)...)

	var selected *contractTarget
	for i := range agreement.Targets {
		if agreement.Targets[i].Target == *target {
			selected = &agreement.Targets[i]
			break
		}
	}
	if selected == nil {
		violations = append(violations, violationLine(*target, "contract",
			fmt.Sprintf("the contract has no entries for the target %s", *target),
			"add the target to config/redistribution/requirements.json"))
	}
	var entries []contractEntry
	if selected != nil {
		entries = selected.Entries
		violations = append(violations, validateEntries(*target, entries)...)
	}

	if *imageRef != "" {
		ctx, cancel := context.WithTimeout(context.Background(), imageExtractionTimeout)
		violations = append(violations, checkImage(ctx, *target, entries, *imageRef, extractor)...)
		cancel()
	}

	report := spdxReport{}
	var sbomDocument *spdxDocument
	var modulePath string
	if *sbomPath != "" {
		document, err := loadSPDX(*sbomPath)
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 2
		}
		modulePath, err = ownModulePath()
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 2
		}
		sbomViolations, sbomReport := checkSBOM(*target, entries, document, modulePath)
		violations = append(violations, sbomViolations...)
		report = sbomReport
		sbomDocument = &document
	}

	if obligations := countArchiveObligations(entries); obligations > 0 && *manifestPath == "" {
		violations = append(violations, violationLine(*target, "manifest",
			fmt.Sprintf("the contract carries %d third-party-source-archive %s without an exception and the gate ran without --manifest", obligations, obligationNoun(obligations)),
			"run the gate with --manifest pointing at the third-party source manifest"))
	}

	if *manifestPath != "" {
		manifest, err := loadManifest(*manifestPath)
		if err != nil {
			fmt.Fprintf(stderr, "error: %v\n", err)
			return 2
		}
		var packages []spdxPackage
		if sbomDocument != nil {
			packages = sbomDocument.Packages
		}
		violations = append(violations, checkManifest(*target, entries, manifest, packages, modulePath)...)
	}

	exceptions := openExceptions(entries)
	fmt.Fprintf(stdout, "target=%s packages=%d copyleft=%d unclassified=%d open_exceptions=%d\n",
		*target, report.packages, report.copyleft, report.unclassified, len(exceptions))
	if len(report.unclassifiedName) > 0 {
		fmt.Fprintf(stdout, "unclassified packages: %s\n", strings.Join(report.unclassifiedName, ", "))
	}
	for _, exception := range exceptions {
		fmt.Fprintf(stdout, "open exception: %s tracked by %s\n", exception.label, strings.Join(exception.trackedBy, " "))
	}

	if len(violations) > 0 {
		for _, violation := range violations {
			fmt.Fprintln(stderr, violation)
		}
		return 1
	}
	return 0
}

func violationLine(target, component, problem, action string) string {
	return fmt.Sprintf("target=%s component=%s: %s; %s", target, component, problem, action)
}

func loadContract(path string) (contract, error) {
	var agreement contract
	data, err := os.ReadFile(path)
	if err != nil {
		return agreement, fmt.Errorf("cannot read the requirements contract %s: %w", path, err)
	}
	if err := json.Unmarshal(data, &agreement); err != nil {
		return agreement, fmt.Errorf("cannot parse the requirements contract %s: %w", path, err)
	}
	if agreement.Schema != requirementsSchema {
		return agreement, fmt.Errorf("the requirements contract schema must be %s, got %q", requirementsSchema, agreement.Schema)
	}
	return agreement, nil
}

func loadSPDX(path string) (spdxDocument, error) {
	var document spdxDocument
	data, err := os.ReadFile(path)
	if err != nil {
		return document, fmt.Errorf("cannot read the SPDX file %s: %w", path, err)
	}
	if err := json.Unmarshal(data, &document); err != nil {
		return document, fmt.Errorf("cannot parse the SPDX file %s: %w", path, err)
	}
	return document, nil
}

func loadManifest(path string) (sourceManifest, error) {
	var manifest sourceManifest
	data, err := os.ReadFile(path)
	if err != nil {
		return manifest, fmt.Errorf("cannot read the source manifest %s: %w", path, err)
	}
	if err := json.Unmarshal(data, &manifest); err != nil {
		return manifest, fmt.Errorf("cannot parse the source manifest %s: %w", path, err)
	}
	if manifest.Schema != manifestSchema {
		return manifest, fmt.Errorf("the source manifest schema must be %s, got %q", manifestSchema, manifest.Schema)
	}
	return manifest, nil
}

func checkContractTargets(agreement contract) []string {
	var violations []string
	seen := map[string]bool{}
	for _, target := range agreement.Targets {
		if !isCanonicalTarget(target.Target) {
			violations = append(violations, violationLine(target.Target, "contract",
				fmt.Sprintf("the contract lists the unknown target %s", target.Target),
				"remove the target or use one of the five image targets"))
			continue
		}
		if seen[target.Target] {
			violations = append(violations, violationLine(target.Target, "contract",
				"the contract lists the target twice",
				"list the target once"))
			continue
		}
		seen[target.Target] = true
	}
	for _, name := range canonicalTargets {
		if !seen[name] {
			violations = append(violations, violationLine(name, "contract",
				fmt.Sprintf("the contract does not cover the target %s", name),
				"add the target to config/redistribution/requirements.json"))
		}
	}
	return violations
}

func isCanonicalTarget(name string) bool {
	for _, canonical := range canonicalTargets {
		if canonical == name {
			return true
		}
	}
	return false
}

func validateEntries(target string, entries []contractEntry) []string {
	var violations []string
	for _, entry := range entries {
		label := entry.label()
		hasScope := entry.Scope != nil
		hasComponent := entry.Component != nil
		switch {
		case hasScope && hasComponent:
			violations = append(violations, violationLine(target, label,
				"the entry declares a scope and a component",
				"declare exactly one of scope or component"))
		case !hasScope && !hasComponent:
			violations = append(violations, violationLine(target, label,
				"the entry declares neither a scope nor a component",
				"declare exactly one of scope or component"))
		}
		if hasScope {
			switch {
			case *entry.Scope == "":
				violations = append(violations, violationLine(target, label,
					"the scope is empty",
					"use one of debian, npm, golang, or other"))
			case !knownScopes[*entry.Scope]:
				violations = append(violations, violationLine(target, label,
					fmt.Sprintf("the scope %s is not a known scope", *entry.Scope),
					"use one of debian, npm, golang, or other"))
			}
		}
		if hasComponent && *entry.Component == "" {
			violations = append(violations, violationLine(target, label,
				"the component name is empty",
				"name the component"))
		}
		if !knownObligations[entry.Obligation] {
			violations = append(violations, violationLine(target, label,
				fmt.Sprintf("the obligation %s is not a known obligation", entry.Obligation),
				"use corresponding-source or notice"))
		}
		if entry.Delivery != "" && !knownDeliveries[entry.Delivery] {
			violations = append(violations, violationLine(target, label,
				fmt.Sprintf("the delivery %s is not a known delivery", entry.Delivery),
				"use in-image or third-party-source-archive"))
		}
		if len(entry.Evidence) == 0 && entry.Exception == nil {
			violations = append(violations, violationLine(target, label,
				"the entry has no delivery evidence and no exception",
				"add the evidence or record an exception with the tracking issue"))
		}
		if entry.Exception != nil {
			if strings.TrimSpace(entry.Exception.Reason) == "" {
				violations = append(violations, violationLine(target, label,
					"the exception has no reason",
					"state why the requirement is still open"))
			}
			if len(entry.Exception.TrackedBy) == 0 {
				violations = append(violations, violationLine(target, label,
					"the exception has no tracked_by URL",
					"add the tracking issue URL"))
			}
		}
		for _, evidence := range entry.Evidence {
			if evidence.Path == "" && evidence.Glob == "" {
				violations = append(violations, violationLine(target, label,
					"an evidence entry has neither a path nor a glob",
					"add the evidence path or the evidence glob"))
			}
			if evidence.Path != "" {
				if problem := evidenceLocationProblem(evidence.Path); problem != "" {
					violations = append(violations, violationLine(target, label,
						fmt.Sprintf("the evidence path %s %s", evidence.Path, problem),
						fmt.Sprintf("move the evidence under %s", evidenceRoot)))
				}
			}
			if evidence.Glob != "" {
				if problem := evidenceLocationProblem(evidence.Glob); problem != "" {
					violations = append(violations, violationLine(target, label,
						fmt.Sprintf("the evidence glob %s %s", evidence.Glob, problem),
						fmt.Sprintf("move the evidence under %s", evidenceRoot)))
				}
			}
			if evidence.SHA256 != "" && !isSHA256(evidence.SHA256) {
				violations = append(violations, violationLine(target, label,
					fmt.Sprintf("the evidence sha256 %s is not a hex digest", evidence.SHA256),
					"pin the lowercase hex sha256 of the file"))
			}
		}
	}
	return violations
}

// evidenceLocationProblem reports why an evidence path or glob cannot resolve
// inside the extraction root: a null byte, a location outside the evidence
// root, or a ".." segment. It returns an empty string when the location is safe.
func evidenceLocationProblem(value string) string {
	if strings.ContainsRune(value, 0) {
		return "contains a null byte"
	}
	if !strings.HasPrefix(value, evidenceRoot+"/") {
		return "is outside " + evidenceRoot
	}
	for _, segment := range strings.Split(value, "/") {
		if segment == ".." {
			return "contains a .. segment"
		}
	}
	return ""
}

func isSHA256(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, char := range value {
		switch {
		case char >= '0' && char <= '9':
		case char >= 'a' && char <= 'f':
		default:
			return false
		}
	}
	return true
}

func checkImage(ctx context.Context, target string, entries []contractEntry, ref string, extractor imageExtractor) []string {
	root, cleanup, err := extractor.Extract(ctx, ref)
	if err != nil {
		return []string{violationLine(target, "image",
			fmt.Sprintf("the image %s cannot be inspected: %v", ref, err),
			"make the image available to the gate and run the gate again")}
	}
	if cleanup != nil {
		defer cleanup()
	}
	return verifyImageEvidence(target, entries, root)
}

func verifyImageEvidence(target string, entries []contractEntry, root string) []string {
	resolvedRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return []string{violationLine(target, "image",
			fmt.Sprintf("the extraction root %s cannot be read: %v", root, err),
			"rebuild the image and run the gate again")}
	}
	var violations []string
	for _, entry := range entries {
		label := entry.label()
		for _, evidence := range entry.Evidence {
			switch {
			case evidence.Path != "":
				local, err := localPath(resolvedRoot, evidence.Path)
				if err != nil {
					violations = append(violations, violationLine(target, label,
						fmt.Sprintf("the evidence path %s is unsafe: %v", evidence.Path, err),
						fmt.Sprintf("keep the evidence under %s with no .. segments or null bytes", evidenceRoot)))
					continue
				}
				resolved, err := filepath.EvalSymlinks(local)
				if err != nil {
					violations = append(violations, violationLine(target, label,
						fmt.Sprintf("the image does not carry %s", evidence.Path),
						fmt.Sprintf("add the file to the image at %s", evidence.Path)))
					continue
				}
				if !isUnderRoot(resolvedRoot, resolved) {
					violations = append(violations, violationLine(target, label,
						fmt.Sprintf("the evidence path %s resolves outside the image content", evidence.Path),
						fmt.Sprintf("add a regular file to the image at %s", evidence.Path)))
					continue
				}
				info, err := os.Lstat(resolved)
				if err != nil || info.IsDir() {
					violations = append(violations, violationLine(target, label,
						fmt.Sprintf("the image does not carry %s", evidence.Path),
						fmt.Sprintf("add the file to the image at %s", evidence.Path)))
					continue
				}
				if info.Size() == 0 {
					violations = append(violations, violationLine(target, label,
						fmt.Sprintf("the image file %s is empty", evidence.Path),
						fmt.Sprintf("add the file content to the image at %s", evidence.Path)))
					continue
				}
				if evidence.SHA256 == "" {
					continue
				}
				digest, err := fileSHA256(resolved)
				if err != nil {
					violations = append(violations, violationLine(target, label,
						fmt.Sprintf("the image file %s cannot be read", evidence.Path),
						fmt.Sprintf("rebuild the image with a readable %s", evidence.Path)))
					continue
				}
				if digest != strings.ToLower(evidence.SHA256) {
					violations = append(violations, violationLine(target, label,
						fmt.Sprintf("the image file %s has the sha256 %s instead of the pinned %s", evidence.Path, digest, evidence.SHA256),
						fmt.Sprintf("rebuild the image with the pinned %s", evidence.Path)))
				}
			case evidence.Glob != "":
				if !globHasFile(resolvedRoot, evidence.Glob) {
					violations = append(violations, violationLine(target, label,
						fmt.Sprintf("the image does not carry a file for %s", evidence.Glob),
						fmt.Sprintf("add the files to the image under %s", evidence.Glob)))
				}
			}
		}
	}
	return violations
}

// localPath maps an evidence path or glob onto the extraction root. It rejects
// any location that could resolve outside the root, so the image check never
// reads a host file.
func localPath(root, value string) (string, error) {
	if strings.ContainsRune(value, 0) {
		return "", errors.New("the location contains a null byte")
	}
	relative, ok := strings.CutPrefix(value, evidenceRoot+"/")
	if !ok {
		return "", fmt.Errorf("the location is outside %s", evidenceRoot)
	}
	for _, segment := range strings.Split(relative, "/") {
		if segment == ".." {
			return "", errors.New("the location contains a .. segment")
		}
	}
	cleaned := filepath.Clean(filepath.FromSlash(strings.TrimPrefix(relative, "/")))
	if cleaned == "" || cleaned == "." || filepath.IsAbs(cleaned) {
		return "", fmt.Errorf("the location is outside %s", evidenceRoot)
	}
	return filepath.Join(root, cleaned), nil
}

// isUnderRoot reports whether path lies inside root. Both must be resolved
// absolute paths.
func isUnderRoot(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

func globHasFile(root, pattern string) bool {
	local, err := localPath(root, pattern)
	if err != nil {
		return false
	}
	matches, err := filepath.Glob(local)
	if err != nil {
		return false
	}
	for _, match := range matches {
		resolved, err := filepath.EvalSymlinks(match)
		if err != nil || !isUnderRoot(root, resolved) {
			continue
		}
		info, err := os.Lstat(resolved)
		if err != nil {
			continue
		}
		if info.IsDir() {
			if dirHasFile(root, resolved) {
				return true
			}
			continue
		}
		if info.Size() > 0 {
			return true
		}
	}
	return false
}

func dirHasFile(root, dir string) bool {
	found := false
	_ = filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if entry.IsDir() {
			return nil
		}
		resolved, err := filepath.EvalSymlinks(path)
		if err != nil || !isUnderRoot(root, resolved) {
			return nil
		}
		info, err := os.Lstat(resolved)
		if err != nil || info.IsDir() {
			return nil
		}
		if info.Size() > 0 {
			found = true
			return fs.SkipAll
		}
		return nil
	})
	return found
}

func fileSHA256(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		return "", err
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func checkSBOM(target string, entries []contractEntry, document spdxDocument, modulePath string) ([]string, spdxReport) {
	var violations []string
	report := spdxReport{}
	if len(document.Packages) == 0 {
		return append(violations, violationLine(target, "sbom",
			"the SPDX file lists no packages",
			"regenerate the SPDX inventory of the image")), report
	}
	for _, pkg := range document.Packages {
		report.packages++
		class, license := classifyLicense(pkg.LicenseConcluded, pkg.LicenseDeclared)
		if class == licenseUnclassified {
			report.unclassified++
			if len(report.unclassifiedName) < maxReportedNames {
				report.unclassifiedName = append(report.unclassifiedName, pkg.Name)
			}
			continue
		}
		if isOwnModule(pkg.Name, modulePath) {
			continue
		}
		if class == licenseCopyleft {
			report.copyleft++
		}
		covering, stale := componentCoverage(entries, pkg.Name, pkg.VersionInfo)
		if covering == nil && stale != nil {
			violations = append(violations, violationLine(target, pkg.Name,
				fmt.Sprintf("%s is licensed %s and the contract entry for it pins the version %s", describePackage(pkg), license, stale.Version),
				"update the pinned version in config/redistribution/requirements.json, or record an exception with the tracking issue"))
			continue
		}
		if covering == nil {
			covering = scopeCoverage(entries, scopeForPackage(pkg))
		}
		switch {
		case covering == nil:
			if class == licenseCopyleft {
				violations = append(violations, violationLine(target, pkg.Name,
					fmt.Sprintf("%s is licensed %s and no contract entry covers it", describePackage(pkg), license),
					"add an entry to config/redistribution/requirements.json with the source delivery, or record an exception with the tracking issue"))
			} else {
				violations = append(violations, violationLine(target, pkg.Name,
					fmt.Sprintf("%s is licensed %s and no contract entry covers it", describePackage(pkg), license),
					"add a notice entry to config/redistribution/requirements.json, or record an exception with the tracking issue"))
			}
		case class == licenseCopyleft && covering.Exception == nil && covering.Obligation == "notice":
			violations = append(violations, violationLine(target, pkg.Name,
				fmt.Sprintf("%s is licensed %s and its covering entry delivers a notice only", describePackage(pkg), license),
				"add a corresponding-source entry for it to config/redistribution/requirements.json"))
		}
	}
	return violations, report
}

func describePackage(pkg spdxPackage) string {
	if pkg.VersionInfo == "" {
		return pkg.Name
	}
	return fmt.Sprintf("%s %s", pkg.Name, pkg.VersionInfo)
}

func isOwnModule(name, modulePath string) bool {
	if modulePath == "" {
		return false
	}
	return name == modulePath || strings.HasPrefix(name, modulePath+"/")
}

// componentCoverage finds the component entry that covers a package by name
// and version: an entry covers it when it pins no version or the version the
// image carries. The second result names the first entry whose pinned version
// does not match, so a stale pin reports its own violation for a notice-only
// and a copyleft package alike.
func componentCoverage(entries []contractEntry, name, version string) (covering, stale *contractEntry) {
	for i := range entries {
		if entries[i].Component == nil || *entries[i].Component != name {
			continue
		}
		if entries[i].Version == "" || entries[i].Version == version {
			return &entries[i], nil
		}
		if stale == nil {
			stale = &entries[i]
		}
	}
	return nil, stale
}

// scopeCoverage finds the scope entry that covers every package of its scope.
func scopeCoverage(entries []contractEntry, scope string) *contractEntry {
	for i := range entries {
		if entries[i].Scope != nil && *entries[i].Scope == scope {
			return &entries[i]
		}
	}
	return nil
}

func scopeForPackage(pkg spdxPackage) string {
	purl := pkg.purl()
	if purl == "" {
		return "other"
	}
	return scopeForPurlType(purlType(purl))
}

func purlType(purl string) string {
	rest := strings.TrimPrefix(purl, "pkg:")
	rest = strings.TrimPrefix(rest, "//")
	rest = strings.TrimPrefix(rest, "/")
	separator := strings.Index(rest, "/")
	if separator < 0 {
		return ""
	}
	return strings.ToLower(rest[:separator])
}

func scopeForPurlType(purlType string) string {
	switch purlType {
	case "deb":
		return "debian"
	case "npm":
		return "npm"
	case "golang":
		return "golang"
	default:
		return "other"
	}
}

func checkManifest(target string, entries []contractEntry, manifest sourceManifest, packages []spdxPackage, modulePath string) []string {
	var violations []string
	for _, entry := range entries {
		if entry.Delivery != "third-party-source-archive" || entry.Exception != nil {
			continue
		}
		label := entry.label()
		if entry.Component != nil {
			covered := false
			for _, component := range manifest.Components {
				if manifestCoversEntry(entry, component) {
					covered = true
					break
				}
			}
			if !covered {
				violations = append(violations, violationLine(target, label,
					fmt.Sprintf("the third-party source manifest has no entry for %s", label),
					"add a manifest entry with pinned artifacts, see hack/package-third-party-source.py"))
			}
			continue
		}
		if len(packages) == 0 {
			violations = append(violations, violationLine(target, label,
				fmt.Sprintf("the gate cannot prove the third-party source obligation of scope %s without an SPDX inventory", label),
				"run the gate with --sbom pointing at the SPDX inventory of the image"))
			continue
		}
		scope := *entry.Scope
		for _, pkg := range packages {
			if isOwnModule(pkg.Name, modulePath) {
				continue
			}
			class, _ := classifyLicense(pkg.LicenseConcluded, pkg.LicenseDeclared)
			if class != licenseCopyleft || scopeForPackage(pkg) != scope {
				continue
			}
			if covering, _ := componentCoverage(entries, pkg.Name, pkg.VersionInfo); covering != nil {
				continue
			}
			if !manifestCoversPackage(scope, manifest, pkg) {
				violations = append(violations, violationLine(target, label,
					fmt.Sprintf("the third-party source manifest has no entry for %s", describePackage(pkg)),
					"add a manifest entry with pinned artifacts, see hack/package-third-party-source.py"))
			}
		}
	}
	return violations
}

// manifestCoversPackage reports whether the manifest carries the component the
// inventory package names: the same kind, name, and version.
func manifestCoversPackage(scope string, manifest sourceManifest, pkg spdxPackage) bool {
	for _, component := range manifest.Components {
		if !scopeMatchesKind(scope, component.Kind) {
			continue
		}
		if component.Name != pkg.Name {
			continue
		}
		if component.Version != pkg.VersionInfo {
			continue
		}
		return true
	}
	return false
}

func countArchiveObligations(entries []contractEntry) int {
	count := 0
	for _, entry := range entries {
		if entry.Delivery == "third-party-source-archive" && entry.Exception == nil {
			count++
		}
	}
	return count
}

func obligationNoun(count int) string {
	if count == 1 {
		return "obligation"
	}
	return "obligations"
}

// manifestCoversEntry reports whether the manifest carries the component the
// entry names: the same name and, when the entry pins one, the same version.
func manifestCoversEntry(entry contractEntry, component manifestComponent) bool {
	if entry.Component == nil {
		return false
	}
	if *entry.Component != component.Name {
		return false
	}
	return entry.Version == "" || entry.Version == component.Version
}

func scopeMatchesKind(scope, kind string) bool {
	switch scope {
	case "debian":
		return kind == "debian"
	case "npm":
		return kind == "npm"
	case "golang":
		return kind == "go"
	case "other":
		return true
	}
	return false
}

func openExceptions(entries []contractEntry) []openException {
	var exceptions []openException
	for _, entry := range entries {
		if entry.Exception == nil {
			continue
		}
		exceptions = append(exceptions, openException{label: entry.label(), trackedBy: entry.Exception.TrackedBy})
	}
	return exceptions
}

func ownModulePath() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		path := filepath.Join(dir, "go.mod")
		if data, err := os.ReadFile(path); err == nil {
			for _, line := range strings.Split(string(data), "\n") {
				line = strings.TrimSpace(line)
				if strings.HasPrefix(line, "module ") {
					return strings.TrimSpace(strings.TrimPrefix(line, "module ")), nil
				}
			}
			return "", fmt.Errorf("the go.mod at %s has no module line", path)
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return "", errors.New("no go.mod found")
}
