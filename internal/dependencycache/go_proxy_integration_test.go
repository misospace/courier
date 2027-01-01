package dependencycache

import (
	"archive/zip"
	"bytes"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"golang.org/x/mod/module"
)

// TestGoCommandBuildsThroughTheCache is the worker-side acceptance: a real
// go command resolves, downloads, and builds an approved module version
// through the cache alone — no other network access — and refused lookups
// surface the cache's approval diagnostic in go's own error output.
func TestGoCommandBuildsThroughTheCache(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go toolchain not on PATH")
	}
	root := t.TempDir()
	writePopulatedModule(t, root, "example.com/hello", "v1.0.0", "2026-01-02T03:04:05Z")
	writePopulatedModule(t, root, "example.com/hello", "v1.1.0", "2026-03-04T05:06:07Z")
	store, err := NewStore(root)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	server := httptest.NewServer(NewHandler(store, Options{LogRequests: false}))
	t.Cleanup(server.Close)

	workspace := t.TempDir()
	writeFile(t, workspace, "go.mod", "module secure.worker\n\ngo 1.21\n\nrequire example.com/hello v1.0.0\n")
	writeFile(t, workspace, "main.go", "package main\n\nimport (\n\t\"fmt\"\n\n\t\"example.com/hello\"\n)\n\nfunc main() {\n\tfmt.Println(hello.Greeting)\n}\n")

	scratch := goScratchDir(t)
	env := childGoEnv(t, server.URL, scratch)
	// Download: go fetches .info, .mod, and .zip from the cache and records
	// the checksums in go.sum (GOSUMDB=off, exactly the worker posture).
	if out, err := goRun(t, env, workspace, "mod", "download", "example.com/hello"); err != nil {
		t.Fatalf("go mod download through the cache failed: %v\n%s", err, out)
	}
	// Build: the cached Go build works.
	if out, err := goRun(t, env, workspace, "build", "./..."); err != nil {
		t.Fatalf("go build through the cache failed: %v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(workspace, "secure.worker")); err != nil {
		t.Fatalf("build produced no binary: %v", err)
	}
	// Resolution: the version list answers @v/list.
	out, err := goRun(t, env, workspace, "list", "-m", "-versions", "example.com/hello")
	if err != nil {
		t.Fatalf("go list -m -versions failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "v1.0.0") || !strings.Contains(out, "v1.1.0") {
		t.Fatalf("version list through the cache is incomplete: %q", out)
	}

	// Missing version: go must fail with the cache's actionable approval
	// diagnostic, not a network error, and never fall through to upstream
	// (the only GOPROXY is this cache).
	out, err = goRun(t, env, workspace, "mod", "download", "example.com/hello@v9.9.9")
	if err == nil {
		t.Fatalf("go mod download of an unapproved version succeeded: %s", out)
	}
	assertDiagnosticSurfaced(t, out)

	// Missing module: same failure shape for a module the administrator
	// never approved.
	other := t.TempDir()
	writeFile(t, other, "go.mod", "module absent.worker\n\ngo 1.21\n\nrequire example.com/absent v1.0.0\n")
	out, err = goRun(t, childGoEnv(t, server.URL, scratch), other, "mod", "download", "example.com/absent")
	if err == nil {
		t.Fatalf("go mod download of an unapproved module succeeded: %s", out)
	}
	assertDiagnosticSurfaced(t, out)
}

// TestGoCommandBuildsUppercaseModuleThroughTheCache is the issue #1246
// acceptance: a module with uppercase path components is stored under its
// escaped on-disk name ("!azure"), and a fresh go command retrieves it
// through the cache alone — the client may percent-encode the module escape
// character as %21, which the cache accepts.
func TestGoCommandBuildsUppercaseModuleThroughTheCache(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go toolchain not on PATH")
	}
	root := t.TempDir()
	writePopulatedModule(t, root, "example.com/Azure", "v1.0.0", "2026-01-02T03:04:05Z")
	store, err := NewStore(root)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	server := httptest.NewServer(NewHandler(store, Options{LogRequests: false}))
	t.Cleanup(server.Close)

	workspace := t.TempDir()
	writeFile(t, workspace, "go.mod", "module secure.worker\n\ngo 1.21\n\nrequire example.com/Azure v1.0.0\n")
	writeFile(t, workspace, "main.go", "package main\n\nimport (\n\t\"fmt\"\n\n\t\"example.com/Azure\"\n)\n\nfunc main() {\n\tfmt.Println(hello.Greeting)\n}\n")

	scratch := goScratchDir(t)
	env := childGoEnv(t, server.URL, scratch)
	if out, err := goRun(t, env, workspace, "mod", "download", "example.com/Azure"); err != nil {
		t.Fatalf("go mod download of uppercase module through the cache failed: %v\n%s", err, out)
	}
	if out, err := goRun(t, env, workspace, "build", "./..."); err != nil {
		t.Fatalf("go build of uppercase module through the cache failed: %v\n%s", err, out)
	}
	out, err := goRun(t, env, workspace, "list", "-m", "-versions", "example.com/Azure")
	if err != nil {
		t.Fatalf("go list -m -versions of uppercase module failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "v1.0.0") {
		t.Fatalf("version list through the cache is incomplete: %q", out)
	}
}

// TestGoCommandResolvesPseudoOnlyLatestThroughTheCache pins the @latest
// endpoint's contract for tagless modules: the go command filters
// pseudo-versions out of @v/list, so for a store holding only
// pseudo-versions, module@latest resolves only if @latest itself names the
// chronologically newest one.
func TestGoCommandResolvesPseudoOnlyLatestThroughTheCache(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go toolchain not on PATH")
	}
	root := t.TempDir()
	writePopulatedModule(t, root, "example.com/hello", "v0.0.0-20250101000000-aaaaaaaaaaaa", "2025-01-01T00:00:00Z")
	writePopulatedModule(t, root, "example.com/hello", "v0.0.0-20260101000000-bbbbbbbbbbbb", "2026-01-01T00:00:00Z")
	store, err := NewStore(root)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	server := httptest.NewServer(NewHandler(store, Options{LogRequests: false}))
	t.Cleanup(server.Close)

	workspace := t.TempDir()
	writeFile(t, workspace, "go.mod", "module secure.worker\n\ngo 1.21\n\nrequire example.com/hello v0.0.0-20250101000000-aaaaaaaaaaaa\n")
	writeFile(t, workspace, "main.go", "package main\n\nimport (\n\t\"fmt\"\n\n\t\"example.com/hello\"\n)\n\nfunc main() {\n\tfmt.Println(hello.Greeting)\n}\n")

	env := childGoEnv(t, server.URL, goScratchDir(t))
	out, err := goRun(t, env, workspace, "list", "-m", "example.com/hello@latest")
	if err != nil {
		t.Fatalf("go list -m example.com/hello@latest against a pseudo-only store failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "v0.0.0-20260101000000-bbbbbbbbbbbb") {
		t.Fatalf("@latest resolved %q, want the chronologically newest pseudo-version", out)
	}
}

// TestSeededCacheCompletesTransitiveMetadataVersions seeds a store through a
// file:// upstream where a superseded transitive version is required only by
// another module's go.mod, and checks the explicit per-version downloads
// complete its artifact set for cold clients.
func TestSeededCacheCompletesTransitiveMetadataVersions(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go toolchain not on PATH")
	}
	upstream := writeTransitiveUpstream(t)

	workspace := writeSeedWorkspace(t)
	storeRoot, children := seedCache(t, workspace, upstream, true)
	if !slices.Contains(children, "example.com/transitive@v1.0.0") {
		t.Fatalf("seed graph does not name the superseded version: %v", children)
	}
	if incomplete := auditDownloadTree(storeRoot, children); len(incomplete) != 0 {
		t.Fatalf("full seed left incomplete artifact sets: %v", incomplete)
	}

	server := serveDependencyCache(t, storeRoot)
	cold := childGoEnv(t, server.URL, goScratchDir(t))
	if out, err := goRun(t, cold, workspace, "mod", "download", "example.com/transitive@v1.0.0"); err != nil {
		t.Fatalf("cold go mod download of superseded version through the cache failed: %v\n%s", err, out)
	}
	if out, err := goRun(t, cold, workspace, "build", "./..."); err != nil {
		t.Fatalf("cold go build through the cache failed: %v\n%s", err, out)
	}

	partialWorkspace := writeSeedWorkspace(t)
	partialRoot, partialChildren := seedCache(t, partialWorkspace, upstream, false)
	if incomplete := auditDownloadTree(partialRoot, partialChildren); !slices.Contains(incomplete, "example.com/transitive@v1.0.0") {
		t.Fatalf("step-1-only seed audit did not name the superseded version: incomplete=%v children=%v", incomplete, partialChildren)
	}
	out, err := goRun(t, childGoEnv(t, serveDependencyCache(t, partialRoot).URL, goScratchDir(t)), partialWorkspace, "mod", "download", "example.com/transitive@v1.0.0")
	if err == nil {
		t.Fatalf("go mod download of superseded version through step-1-only cache succeeded: %s", out)
	}
	assertDiagnosticSurfaced(t, out)
}

// TestDocumentedSeedProcedureCompletesTransitiveVersions runs the seed
// procedure exactly as documented in charts/courier/values.yaml, in bash,
// against a file:// upstream, and checks the published store is complete
// for a cold client. The procedure must export its own GOMODCACHE: this
// test deliberately leaves GOMODCACHE out of the child environment.
func TestDocumentedSeedProcedureCompletesTransitiveVersions(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go toolchain not on PATH")
	}
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not on PATH")
	}
	upstream := writeTransitiveUpstream(t)
	workspace := writeSeedWorkspace(t)
	storeRoot := t.TempDir()
	if out, err := runDocumentedSeedProcedure(t, workspace, "file://"+filepath.ToSlash(upstream), storeRoot); err != nil {
		t.Fatalf("documented seed procedure failed: %v\n%s", err, out)
	}
	for _, version := range []string{"v1.0.0", "v1.2.0"} {
		assertArtifactSet(t, storeRoot, "example.com/transitive", version)
	}
	assertArtifactSet(t, storeRoot, "example.com/a", "v1.0.0")
	assertArtifactSet(t, storeRoot, "example.com/c", "v1.0.0")

	server := serveDependencyCache(t, storeRoot)
	cold := childGoEnv(t, server.URL, goScratchDir(t))
	if out, err := goRun(t, cold, workspace, "mod", "download", "example.com/transitive@v1.0.0"); err != nil {
		t.Fatalf("cold go mod download of superseded version through documented seed failed: %v\n%s", err, out)
	}
}

// TestDocumentedSeedProcedureStopsBeforePublishingIncompleteStore removes
// the superseded version's .zip from the upstream, so its per-version
// download fails. The documented procedure must stop before the copy, so
// the destination store stays empty.
func TestDocumentedSeedProcedureStopsBeforePublishingIncompleteStore(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go toolchain not on PATH")
	}
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not on PATH")
	}
	upstream := writeTransitiveUpstream(t)
	if err := os.Remove(filepath.Join(upstream, "example.com", "transitive", "@v", "v1.0.0.zip")); err != nil {
		t.Fatalf("remove superseded .zip from upstream: %v", err)
	}
	workspace := writeSeedWorkspace(t)
	storeRoot := t.TempDir()
	out, err := runDocumentedSeedProcedure(t, workspace, "file://"+filepath.ToSlash(upstream), storeRoot)
	if err == nil {
		t.Fatalf("documented seed procedure succeeded with an incomplete upstream: %s", out)
	}
	entries := 0
	_ = filepath.WalkDir(storeRoot, func(_ string, _ os.DirEntry, err error) error {
		if err == nil {
			entries++
		}
		return nil
	})
	if entries != 1 {
		t.Fatalf("failed seed procedure published %d entries to the store, want only the empty destination", entries)
	}
}

func writeTransitiveUpstream(t *testing.T) string {
	t.Helper()
	upstream := t.TempDir()
	writeProxyModule(t, upstream, "example.com/transitive", "v1.0.0", "2026-01-02T03:04:05Z",
		"module example.com/transitive\n\ngo 1.21\n", "transitive.go",
		"package transitive\n\nconst Value = \"transitive v1.0.0\"\n")
	writeProxyModule(t, upstream, "example.com/transitive", "v1.2.0", "2026-02-03T04:05:06Z",
		"module example.com/transitive\n\ngo 1.21\n", "transitive.go",
		"package transitive\n\nconst Value = \"transitive v1.2.0\"\n")
	writeProxyModule(t, upstream, "example.com/a", "v1.0.0", "2026-01-02T03:04:05Z",
		"module example.com/a\n\ngo 1.21\n\nrequire example.com/transitive v1.0.0\n", "a.go",
		"package a\n\nimport \"example.com/transitive\"\n\nconst Value = transitive.Value\n")
	writeProxyModule(t, upstream, "example.com/c", "v1.0.0", "2026-01-02T03:04:05Z",
		"module example.com/c\n\ngo 1.21\n\nrequire example.com/transitive v1.2.0\n", "c.go",
		"package c\n\nimport \"example.com/transitive\"\n\nconst Value = transitive.Value\n")
	writeVersionList(t, upstream, "example.com/transitive", []string{"v1.0.0", "v1.2.0"})
	writeVersionList(t, upstream, "example.com/a", []string{"v1.0.0"})
	writeVersionList(t, upstream, "example.com/c", []string{"v1.0.0"})
	return upstream
}

func assertArtifactSet(t *testing.T, root, modulePath, version string) {
	t.Helper()
	for _, ext := range ArtifactExts {
		if _, err := os.Stat(filepath.Join(root, modulePath, "@v", version+ext)); err != nil {
			t.Fatalf("seeded store is missing %s for %s@%s: %v", ext, modulePath, version, err)
		}
	}
}

// runDocumentedSeedProcedure extracts the bash block from
// charts/courier/values.yaml and runs it in bash in workspace, with the
// <store> placeholder replaced by storeRoot. GOMODCACHE is left out of the
// environment so only the procedure's own export can point the go commands
// and the copy at the same cache.
func runDocumentedSeedProcedure(t *testing.T, workspace, proxyURL, storeRoot string) (string, error) {
	t.Helper()
	script := strings.ReplaceAll(extractSeedProcedure(t), "<store>", storeRoot)
	scratch := goScratchDir(t)
	base := os.Environ()
	keep := make([]string, 0, len(base))
	for _, entry := range base {
		key, _, _ := strings.Cut(entry, "=")
		switch key {
		case "GOPROXY", "GOSUMDB", "GONOSUMDB", "GONOSUMCHECK", "GOFLAGS", "GONOSUMDBSUM", "GOVCS",
			"GOMODCACHE", "GOCACHE", "GOPATH", "GOTOOLCHAIN", "GOWORK", "HOME", "GOPRIVATE", "TMPDIR":
			continue
		}
		keep = append(keep, entry)
	}
	env := append(keep,
		"GOPROXY="+proxyURL,
		"GOSUMDB=off",
		"GOTOOLCHAIN=local",
		"GOWORK=off",
		"GOCACHE="+filepath.Join(scratch, "gocache"),
		"GOPATH="+filepath.Join(scratch, "gopath"),
		"HOME="+scratch,
		"TMPDIR="+scratch,
	)
	cmd := exec.Command("bash", "-c", script)
	cmd.Dir = workspace
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func extractSeedProcedure(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile("../../charts/courier/values.yaml")
	if err != nil {
		t.Fatalf("read values.yaml: %v", err)
	}
	var comments []string
	for _, raw := range strings.Split(string(data), "\n") {
		idx := strings.Index(raw, "#")
		if idx < 0 {
			continue
		}
		comments = append(comments, strings.TrimPrefix(raw[idx+1:], " "))
	}
	start := -1
	for i, text := range comments {
		if strings.Contains(text, "export GOMODCACHE=$(mktemp -d)") {
			start = i
			break
		}
	}
	if start < 0 {
		t.Fatalf("seed procedure not found in values.yaml")
	}
	for start > 0 && strings.TrimSpace(comments[start]) != "(" {
		start--
	}
	if strings.TrimSpace(comments[start]) != "(" {
		t.Fatalf("seed procedure in values.yaml is not inside a subshell")
	}
	end := -1
	for i := start; i < len(comments); i++ {
		if strings.TrimSpace(comments[i]) == ")" {
			end = i
			break
		}
	}
	if end < 0 {
		t.Fatalf("seed procedure in values.yaml is not terminated by a closing parenthesis")
	}
	return strings.Join(comments[start:end+1], "\n")
}

func serveDependencyCache(t *testing.T, root string) *httptest.Server {
	t.Helper()
	store, err := NewStore(root)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	server := httptest.NewServer(NewHandler(store, Options{LogRequests: false}))
	t.Cleanup(server.Close)
	return server
}

func writeSeedWorkspace(t *testing.T) string {
	t.Helper()
	workspace := t.TempDir()
	writeFile(t, workspace, "go.mod", "module secure.worker\n\ngo 1.21\n\nrequire (\n\texample.com/a v1.0.0\n\texample.com/c v1.0.0\n\texample.com/transitive v1.2.0 // indirect\n)\n")
	writeFile(t, workspace, "main.go", "package main\n\nimport (\n\t\"fmt\"\n\n\t\"example.com/a\"\n\t\"example.com/c\"\n)\n\nfunc main() {\n\tfmt.Println(a.Value, c.Value)\n}\n")
	return workspace
}

func seedCache(t *testing.T, workspace, upstream string, explicit bool) (string, []string) {
	t.Helper()
	scratch := goScratchDir(t)
	env := childGoEnv(t, "file://"+filepath.ToSlash(upstream), scratch)
	if out, err := goRun(t, env, workspace, "mod", "download", "all"); err != nil {
		t.Fatalf("seed go mod download all: %v\n%s", err, out)
	}
	out, err := goRun(t, env, workspace, "mod", "graph")
	if err != nil {
		t.Fatalf("seed go mod graph: %v\n%s", err, out)
	}
	children := parseGraphChildren(out)
	if len(children) == 0 {
		t.Fatalf("seed go mod graph returned no children: %q", out)
	}
	if explicit {
		for _, child := range children {
			if out, err := goRun(t, env, workspace, "mod", "download", child); err != nil {
				t.Fatalf("seed go mod download %s: %v\n%s", child, err, out)
			}
		}
	}
	storeRoot := t.TempDir()
	copyDownloadTree(t, filepath.Join(scratch, "modcache", "cache", "download"), storeRoot)
	return storeRoot, children
}

func parseGraphChildren(output string) []string {
	seen := make(map[string]bool)
	var children []string
	for _, line := range strings.Split(output, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		child := fields[1]
		if !strings.Contains(child, "@") || strings.HasPrefix(child, "go@") || strings.HasPrefix(child, "toolchain@") || seen[child] {
			continue
		}
		seen[child] = true
		children = append(children, child)
	}
	return children
}

func copyDownloadTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		out, err := os.Create(target)
		if err != nil {
			_ = in.Close()
			return err
		}
		_, copyErr := io.Copy(out, in)
		closeErr := out.Close()
		if err := in.Close(); err != nil {
			return err
		}
		if copyErr != nil {
			return copyErr
		}
		return closeErr
	})
	if err != nil {
		t.Fatalf("copy download tree: %v", err)
	}
}

func auditDownloadTree(root string, children []string) []string {
	var incomplete []string
	for _, child := range children {
		idx := strings.LastIndex(child, "@")
		if idx < 0 {
			continue
		}
		for _, ext := range ArtifactExts {
			if _, err := os.Stat(filepath.Join(root, child[:idx], "@v", child[idx+1:]+ext)); err != nil {
				incomplete = append(incomplete, child)
				break
			}
		}
	}
	return incomplete
}

func writeProxyModule(t *testing.T, root, modulePath, version, when, modBody, sourceName, sourceBody string) {
	t.Helper()
	var zipBuf bytes.Buffer
	zw := zip.NewWriter(&zipBuf)
	prefix := modulePath + "@" + version
	for _, file := range []struct{ name, body string }{
		{prefix + "/go.mod", modBody},
		{prefix + "/" + sourceName, sourceBody},
	} {
		w, err := zw.Create(file.name)
		if err != nil {
			t.Fatalf("zip create: %v", err)
		}
		if _, err := w.Write([]byte(file.body)); err != nil {
			t.Fatalf("zip write: %v", err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zip close: %v", err)
	}
	writeArtifact(t, root, modulePath, version, ExtInfo,
		fmt.Sprintf(`{"Version":"%s","Time":"%s"}`+"\n", version, when))
	writeArtifact(t, root, modulePath, version, ExtMod, modBody)
	writeArtifact(t, root, modulePath, version, ExtZip, zipBuf.String())
}

func writeVersionList(t *testing.T, root, modulePath string, versions []string) {
	t.Helper()
	dir := filepath.Join(root, modulePath, "@v")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir version list: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "list"), []byte(strings.Join(versions, "\n")+"\n"), 0o644); err != nil {
		t.Fatalf("write version list: %v", err)
	}
}

// assertDiagnosticSurfaced checks that the go command's output carries the
// cache's miss diagnostic (the 404 body), which is what a worker sees.
func assertDiagnosticSurfaced(t *testing.T, output string) {
	t.Helper()
	if !strings.Contains(output, "not approved") || !strings.Contains(output, "populate") {
		t.Fatalf("go output is missing the actionable approval diagnostic:\n%s", output)
	}
	for _, forbidden := range []string{"dial tcp", "proxy.golang.org", "connection refused", "lookup"} {
		if strings.Contains(output, forbidden) {
			t.Fatalf("go output suggests an upstream lookup (%q), the cache must never cause one:\n%s", forbidden, output)
		}
	}
}

// writePopulatedModule writes a complete, valid module version artifact set:
// a module zip with files under the <module>@<version>/ prefix plus the
// .info and .mod files, exactly as population via `go mod download` leaves
// them. when is the .info population timestamp. The on-disk directory uses
// the escaped module path, as the Go module cache does.
func writePopulatedModule(t *testing.T, root, modulePath, version, when string) {
	t.Helper()
	escapedModule, err := module.EscapePath(modulePath)
	if err != nil {
		t.Fatalf("escape module path %q: %v", modulePath, err)
	}
	var mod bytes.Buffer
	mod.WriteString("module " + modulePath + "\n\ngo 1.21\n")

	var zipBuf bytes.Buffer
	zw := zip.NewWriter(&zipBuf)
	prefix := modulePath + "@" + version
	for _, file := range []struct{ name, body string }{
		{prefix + "/go.mod", mod.String()},
		{prefix + "/hello.go", "package hello\n\nconst Greeting = \"hello from " + version + "\"\n"},
	} {
		w, err := zw.Create(file.name)
		if err != nil {
			t.Fatalf("zip create: %v", err)
		}
		if _, err := w.Write([]byte(file.body)); err != nil {
			t.Fatalf("zip write: %v", err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zip close: %v", err)
	}

	writeArtifact(t, root, escapedModule, version, ExtInfo,
		fmt.Sprintf(`{"Version":"%s","Time":"%s"}`+"\n", version, when))
	writeArtifact(t, root, escapedModule, version, ExtMod, mod.String())
	writeArtifact(t, root, escapedModule, version, ExtZip, zipBuf.String())
}

// childGoEnv builds the environment a worker-like go command runs with: the
// cache is the only GOPROXY, checksum-database lookups are off, and every
// cache and home directory is scoped to the test.
func childGoEnv(t *testing.T, proxyURL, scratch string) []string {
	t.Helper()
	base := os.Environ()
	keep := make([]string, 0, len(base))
	for _, entry := range base {
		key, _, _ := strings.Cut(entry, "=")
		switch key {
		case "GOPROXY", "GOSUMDB", "GONOSUMDB", "GONOSUMCHECK", "GOFLAGS", "GONOSUMDBSUM", "GOVCS",
			"GOMODCACHE", "GOCACHE", "GOPATH", "GOTOOLCHAIN", "GOWORK", "HOME", "GOPRIVATE":
			continue
		}
		keep = append(keep, entry)
	}
	return append(keep,
		"GOPROXY="+proxyURL,
		"GOSUMDB=off",
		"GOTOOLCHAIN=local",
		"GOWORK=off",
		"GOMODCACHE="+filepath.Join(scratch, "modcache"),
		"GOCACHE="+filepath.Join(scratch, "gocache"),
		"GOPATH="+filepath.Join(scratch, "gopath"),
		"HOME="+scratch,
	)
}

// goScratchDir returns a fresh scratch directory for go's caches and HOME.
// The go command marks downloaded modules read-only, which t.TempDir's
// cleanup refuses to remove, so this cleanup chmods everything writable
// before deleting.
func goScratchDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "courier-depcache-go-")
	if err != nil {
		t.Fatalf("scratch dir: %v", err)
	}
	t.Cleanup(func() {
		_ = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
			if err == nil {
				_ = os.Chmod(path, 0o755)
			}
			return nil
		})
		_ = os.RemoveAll(dir)
	})
	return dir
}

func goRun(t *testing.T, env []string, dir string, args ...string) (string, error) {
	t.Helper()
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func writeFile(t *testing.T, dir, name, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}
