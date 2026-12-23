package msuivendor

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
)

const testLicense = "GNU AFFERO GENERAL PUBLIC LICENSE Version 3\n"

func designPayload() map[string][]byte {
	payload := map[string][]byte{}
	for _, name := range DesignFiles {
		payload[name] = []byte("/* " + name + " */\n")
	}
	return payload
}

func manifestJSON(t *testing.T, version string, files map[string][]byte) []byte {
	t.Helper()
	m := Manifest{Version: version, Files: map[string]ManifestFile{}}
	for name, data := range files {
		sum := sha256Hex(data)
		m.Files[name] = ManifestFile{
			SHA256: sum,
			SRI:    "sha256-" + base64.StdEncoding.EncodeToString(mustHex(t, sum)),
			Size:   int64(len(data)),
		}
	}
	out, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	return append(out, '\n')
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	data, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("hex decode %q: %v", s, err)
	}
	return data
}

func pinJSON(version, tarballDigest string) []byte {
	pin := Pin{
		Package: "misospace/ui",
		Version: version,
		Release: releaseTagURL(version),
		Asset:   releaseAssetName(version),
		URL:     CanonicalReleaseURL(version),
		SHA256:  tarballDigest,
		License: "AGPL-3.0-only",
		LicenseFile: LicenseFile{
			Path:   "LICENSE",
			URL:    "https://raw.githubusercontent.com/misospace/ui/v" + version + "/LICENSE",
			SHA256: sha256Hex([]byte(testLicense)),
		},
	}
	out, err := json.MarshalIndent(pin, "", "  ")
	if err != nil {
		panic(err)
	}
	return append(out, '\n')
}

func writeTree(t *testing.T, dir, version string, payload map[string][]byte) {
	t.Helper()
	manifest := manifestJSON(t, version, payload)
	pin := pinJSON(version, sha256Hex([]byte("stand-in tarball for offline pin")))
	writeFile(t, filepath.Join(dir, ManifestName), manifest)
	writeFile(t, filepath.Join(dir, PinName), pin)
	writeFile(t, filepath.Join(dir, LicenseName), []byte(testLicense))
	for name, data := range payload {
		writeFile(t, filepath.Join(dir, filepath.FromSlash(name)), data)
	}
}

func writeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir for %s: %v", path, err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func buildTar(t *testing.T, files map[string][]byte) []byte {
	t.Helper()
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, name := range names {
		data := files[name]
		if err := tw.WriteHeader(&tar.Header{
			Name:     name,
			Mode:     0o644,
			Size:     int64(len(data)),
			Typeflag: tar.TypeReg,
		}); err != nil {
			t.Fatalf("tar header %s: %v", name, err)
		}
		if _, err := tw.Write(data); err != nil {
			t.Fatalf("tar write %s: %v", name, err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}
	return buf.Bytes()
}

func releaseTarball(t *testing.T, version string, payload map[string][]byte) []byte {
	t.Helper()
	files := map[string][]byte{ManifestName: manifestJSON(t, version, payload)}
	for name, data := range payload {
		files[name] = data
	}
	return buildTar(t, files)
}

func TestCanonicalReleaseURL(t *testing.T) {
	got := CanonicalReleaseURL("1.2.3")
	want := "https://github.com/misospace/ui/releases/download/v1.2.3/misospace-ui-1.2.3.tar.gz"
	if got != want {
		t.Fatalf("CanonicalReleaseURL(%q) = %q, want %q", "1.2.3", got, want)
	}
}

func TestParsePinValid(t *testing.T) {
	pin, err := ParsePin(pinJSON("0.1.0", sha256Hex([]byte("tarball"))))
	if err != nil {
		t.Fatalf("ParsePin: %v", err)
	}
	if pin.Version != "0.1.0" || pin.Package != "misospace/ui" {
		t.Fatalf("unexpected pin: %+v", pin)
	}
}

func TestParsePinRejects(t *testing.T) {
	base := func() Pin {
		pin, err := ParsePin(pinJSON("0.1.0", sha256Hex([]byte("tarball"))))
		if err != nil {
			t.Fatalf("baseline pin: %v", err)
		}
		return *pin
	}
	cases := []struct {
		name   string
		mutate func(*Pin)
	}{
		{"bad version", func(p *Pin) { p.Version = "1.2" }},
		{"non-numeric version", func(p *Pin) { p.Version = "1.2.x" }},
		{"short sha256", func(p *Pin) { p.SHA256 = strings.Repeat("a", 63) }},
		{"uppercase sha256", func(p *Pin) { p.SHA256 = strings.Repeat("A", 64) }},
		{"non-canonical url", func(p *Pin) { p.URL = "https://example.com/misospace-ui-0.1.0.tar.gz" }},
		{"http url", func(p *Pin) {
			p.URL = "http://github.com/misospace/ui/releases/download/v0.1.0/misospace-ui-0.1.0.tar.gz"
		}},
		{"bad license digest", func(p *Pin) { p.LicenseFile.SHA256 = "nope" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pin := base()
			tc.mutate(&pin)
			data, err := json.Marshal(pin)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			if _, err := ParsePin(data); err == nil {
				t.Fatalf("ParsePin accepted invalid pin after %s", tc.name)
			}
		})
	}
}

func TestParseManifestRejectsUnsafeKeys(t *testing.T) {
	valid := manifestJSON(t, "1.0.0", designPayload())
	if _, err := ParseManifest(valid); err != nil {
		t.Fatalf("ParseManifest on valid manifest: %v", err)
	}
	for _, key := range []string{"../../evil", "/etc/passwd", `design\evil.css`, "C:evil.css", "./design/tokens.css", "design/../tokens.css", "..", "design/.."} {
		t.Run(key, func(t *testing.T) {
			payload := designPayload()
			payload[key] = []byte("x")
			if _, err := ParseManifest(manifestJSON(t, "1.0.0", payload)); err == nil || !strings.Contains(err.Error(), "not a safe relative path") {
				t.Fatalf("ParseManifest did not reject unsafe key %q: %v", key, err)
			}
		})
	}
}

func TestParseManifestRejectsSRIDigestMismatch(t *testing.T) {
	sum := sha256Hex([]byte("x"))
	raw, err := hex.DecodeString(sum)
	if err != nil {
		t.Fatalf("hex decode: %v", err)
	}
	for _, tc := range []struct {
		name string
		sri  string
	}{
		{"empty", ""},
		{"wrong bytes", "sha256-" + base64.StdEncoding.EncodeToString([]byte("not the digest!!"))},
		{"wrong algorithm", "sha384-" + base64.StdEncoding.EncodeToString(raw)},
		{"digest without prefix", base64.StdEncoding.EncodeToString(raw)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := Manifest{Version: "1.0.0", Files: map[string]ManifestFile{
				"design/tokens.css": {SHA256: sum, SRI: tc.sri, Size: 1},
			}}
			data, err := json.Marshal(m)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			if _, err := ParseManifest(data); err == nil || !strings.Contains(err.Error(), "does not match its sha256") {
				t.Fatalf("ParseManifest accepted sri %q against sha256 %s", tc.sri, sum)
			}
		})
	}
}

func TestVerifyTreeValid(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir, "1.0.0", designPayload())
	if err := VerifyTree(dir); err != nil {
		t.Fatalf("VerifyTree on valid tree: %v", err)
	}
}

func TestVerifyTreeTamperedDesignFile(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir, "1.0.0", designPayload())
	writeFile(t, filepath.Join(dir, "design", "tokens.css"), []byte("/* tampered */\n"))
	err := VerifyTree(dir)
	if err == nil {
		t.Fatal("VerifyTree accepted a tampered design file")
	}
	if !strings.Contains(err.Error(), "tokens.css") {
		t.Fatalf("error does not name the tampered file: %v", err)
	}
}

func TestVerifyTreeRidingAlongFile(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir, "1.0.0", designPayload())
	writeFile(t, filepath.Join(dir, "README.md"), []byte("extra\n"))
	err := VerifyTree(dir)
	if err == nil {
		t.Fatal("VerifyTree accepted a riding-along file")
	}
	if !strings.Contains(err.Error(), "README.md") {
		t.Fatalf("error does not name the extra file: %v", err)
	}
}

func TestVerifyTreeMissingDesignFile(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir, "1.0.0", designPayload())
	if err := os.Remove(filepath.Join(dir, "design", "theme.js")); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if err := VerifyTree(dir); err == nil {
		t.Fatal("VerifyTree accepted a tree missing a design file")
	}
}

func TestVerifyTreeManifestSizeMismatch(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir, "1.0.0", designPayload())
	manifestPath := filepath.Join(dir, ManifestName)
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	mf := m.Files["design/tokens.css"]
	mf.Size++
	m.Files["design/tokens.css"] = mf
	out, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	writeFile(t, manifestPath, out)
	if err := VerifyTree(dir); err == nil {
		t.Fatal("VerifyTree accepted a manifest size mismatch")
	}
}

func TestVerifyTreeManifestDigestMismatch(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir, "1.0.0", designPayload())
	manifestPath := filepath.Join(dir, ManifestName)
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	mf := m.Files["design/tokens.css"]
	mf.SHA256 = sha256Hex([]byte("different content"))
	m.Files["design/tokens.css"] = mf
	out, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	writeFile(t, manifestPath, out)
	if err := VerifyTree(dir); err == nil {
		t.Fatal("VerifyTree accepted a manifest digest mismatch")
	}
}

func TestVerifyTreeVersionMismatch(t *testing.T) {
	dir := t.TempDir()
	payload := designPayload()
	manifest := manifestJSON(t, "9.9.9", payload)
	pin := pinJSON("1.0.0", sha256Hex([]byte("stand-in")))
	writeFile(t, filepath.Join(dir, ManifestName), manifest)
	writeFile(t, filepath.Join(dir, PinName), pin)
	writeFile(t, filepath.Join(dir, LicenseName), []byte(testLicense))
	for name, data := range payload {
		writeFile(t, filepath.Join(dir, filepath.FromSlash(name)), data)
	}
	err := VerifyTree(dir)
	if err == nil {
		t.Fatal("VerifyTree accepted a manifest/pin version mismatch")
	}
	if !strings.Contains(err.Error(), "version") {
		t.Fatalf("error does not mention version: %v", err)
	}
}

func TestVerifyTreeLicenseMismatch(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir, "1.0.0", designPayload())
	writeFile(t, filepath.Join(dir, LicenseName), []byte("MIT\n"))
	if err := VerifyTree(dir); err == nil {
		t.Fatal("VerifyTree accepted a license mismatch")
	}
}

func TestVerifyPinnedDigestMismatch(t *testing.T) {
	tarball := []byte("release tarball bytes")
	pinned := strings.Repeat("0", 64)
	err := VerifyPinnedDigest(tarball, pinned)
	if err == nil {
		t.Fatal("VerifyPinnedDigest accepted a mismatched digest")
	}
	msg := err.Error()
	for _, want := range []string{sha256Hex(tarball), pinned, "mismatch", "refusing"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("error %q does not mention %q", msg, want)
		}
	}
}

func TestVerifyPinnedDigestMatch(t *testing.T) {
	data := []byte("payload")
	if err := VerifyPinnedDigest(data, sha256Hex(data)); err != nil {
		t.Fatalf("VerifyPinnedDigest on matching digest: %v", err)
	}
}

func TestExtractReleaseSymlinkRejected(t *testing.T) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := tw.WriteHeader(&tar.Header{
		Name:     "design/link.css",
		Linkname: "tokens.css",
		Typeflag: tar.TypeSymlink,
	}); err != nil {
		t.Fatalf("header: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if _, err := ExtractRelease(buf.Bytes()); err == nil {
		t.Fatal("ExtractRelease accepted a symlink member")
	}
}

func TestExtractReleaseUnsafeNamesRejected(t *testing.T) {
	for _, name := range []string{"../evil.css", "design/../../evil.css", "/etc/evil.css", `design\evil.css`} {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			tw := tar.NewWriter(&buf)
			if err := tw.WriteHeader(&tar.Header{
				Name:     name,
				Mode:     0o644,
				Size:     2,
				Typeflag: tar.TypeReg,
			}); err != nil {
				t.Fatalf("header: %v", err)
			}
			tw.Write([]byte("x\n"))
			tw.Close()
			if _, err := ExtractRelease(buf.Bytes()); err == nil {
				t.Fatalf("ExtractRelease accepted unsafe member %q", name)
			}
		})
	}
}

func TestExtractReleaseRequiresFiles(t *testing.T) {
	files := map[string][]byte{
		ManifestName:            manifestJSON(t, "1.0.0", designPayload()),
		"design/primitives.css": []byte("a\n"),
		"design/theme.js":       []byte("b\n"),
		// design/tokens.css deliberately missing.
	}
	if _, err := ExtractRelease(buildTar(t, files)); err == nil {
		t.Fatal("ExtractRelease accepted a tarball missing a design file")
	}
}

func TestExtractReleaseGzipAndDirs(t *testing.T) {
	payload := designPayload()
	files := map[string][]byte{ManifestName: manifestJSON(t, "1.0.0", payload)}
	for name, data := range payload {
		files[name] = data
	}
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := tw.WriteHeader(&tar.Header{Name: "design/", Mode: 0o755, Typeflag: tar.TypeDir}); err != nil {
		t.Fatalf("dir header: %v", err)
	}
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		data := files[name]
		if err := tw.WriteHeader(&tar.Header{Name: "./" + name, Mode: 0o644, Size: int64(len(data)), Typeflag: tar.TypeReg}); err != nil {
			t.Fatalf("header %s: %v", name, err)
		}
		tw.Write(data)
	}
	tw.Close()
	zw := gzip.NewWriter(&buf)
	zw.Write(buf.Bytes())
	zw.Close()

	got, err := ExtractRelease(buf.Bytes())
	if err != nil {
		t.Fatalf("ExtractRelease on gzip tarball with ./ prefixes: %v", err)
	}
	if _, ok := got["design/tokens.css"]; !ok {
		t.Fatal("gzip tarball extraction lost design/tokens.css")
	}
}

func TestVerifyAgainstReleaseOK(t *testing.T) {
	dir := t.TempDir()
	payload := designPayload()
	tarball := releaseTarball(t, "1.0.0", payload)
	writeTree(t, dir, "1.0.0", payload)
	// Pin the tree to the actual tarball digest.
	pinData, err := os.ReadFile(filepath.Join(dir, PinName))
	if err != nil {
		t.Fatalf("read pin: %v", err)
	}
	var pin Pin
	if err := json.Unmarshal(pinData, &pin); err != nil {
		t.Fatalf("unmarshal pin: %v", err)
	}
	pin.SHA256 = sha256Hex(tarball)
	out, err := json.MarshalIndent(pin, "", "  ")
	if err != nil {
		t.Fatalf("marshal pin: %v", err)
	}
	writeFile(t, filepath.Join(dir, PinName), append(out, '\n'))

	if err := VerifyAgainstRelease(dir, tarball); err != nil {
		t.Fatalf("VerifyAgainstRelease on matching tree: %v", err)
	}
}

func TestVerifyAgainstReleaseDivergentSelfConsistentManifest(t *testing.T) {
	dir := t.TempDir()
	version := "1.0.0"
	releasePayload := designPayload()
	tarball := releaseTarball(t, version, releasePayload)

	// Checked-in tree: payload edited AND manifest recomputed so the tree is
	// self-consistent, but no longer byte-identical to the release.
	edited := map[string][]byte{}
	for name, data := range releasePayload {
		edited[name] = append(append([]byte{}, data...), []byte("/* edit */\n")...)
	}
	writeTree(t, dir, version, edited)
	pinData, err := os.ReadFile(filepath.Join(dir, PinName))
	if err != nil {
		t.Fatalf("read pin: %v", err)
	}
	var pin Pin
	if err := json.Unmarshal(pinData, &pin); err != nil {
		t.Fatalf("unmarshal pin: %v", err)
	}
	pin.SHA256 = sha256Hex(tarball)
	out, err := json.MarshalIndent(pin, "", "  ")
	if err != nil {
		t.Fatalf("marshal pin: %v", err)
	}
	writeFile(t, filepath.Join(dir, PinName), append(out, '\n'))

	// Sanity: the checked-in tree is self-consistent offline.
	if err := VerifyTree(dir); err != nil {
		t.Fatalf("baseline VerifyTree on edited tree: %v", err)
	}
	err = VerifyAgainstRelease(dir, tarball)
	if err == nil {
		t.Fatal("VerifyAgainstRelease accepted a divergent self-consistent manifest")
	}
	if !strings.Contains(err.Error(), ManifestName) {
		t.Fatalf("error does not name %s: %v", ManifestName, err)
	}
}

func TestUpdateRejectsMalformedInputs(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir, "1.0.0", designPayload())
	called := 0
	stub := func(string) ([]byte, error) { called++; return nil, nil }
	if err := Update(dir, "1.2", strings.Repeat("0", 64), stub); err == nil {
		t.Fatal("Update accepted a malformed version")
	}
	if err := Update(dir, "1.2.0", "xyz", stub); err == nil {
		t.Fatal("Update accepted a malformed digest")
	}
	if called != 0 {
		t.Fatalf("Update called download %d times for malformed inputs", called)
	}
}

func TestUpdateDigestMismatchWritesNothing(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir, "1.0.0", designPayload())
	before := snapshotTree(t, dir)

	tarball := releaseTarball(t, "2.0.0", map[string][]byte{
		"design/primitives.css": []byte("new primitives\n"),
		"design/theme.js":       []byte("new theme\n"),
		"design/tokens.css":     []byte("new tokens\n"),
	})
	var gotURL string
	stub := func(url string) ([]byte, error) {
		gotURL = url
		return tarball, nil
	}
	err := Update(dir, "2.0.0", strings.Repeat("0", 64), stub)
	if err == nil {
		t.Fatal("Update accepted a mismatched digest")
	}
	msg := err.Error()
	for _, want := range []string{"mismatch", "refusing"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("error %q does not mention %q", msg, want)
		}
	}
	if gotURL != CanonicalReleaseURL("2.0.0") {
		t.Fatalf("Update downloaded %q, want %q", gotURL, CanonicalReleaseURL("2.0.0"))
	}
	after := snapshotTree(t, dir)
	if before != after {
		t.Fatal("Update wrote files despite a digest mismatch")
	}
}

func TestUpdateHappyPath(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("atomic directory exchange is unavailable")
	}
	dir := t.TempDir()
	writeTree(t, dir, "1.0.0", designPayload())

	newPayload := map[string][]byte{
		"design/primitives.css": []byte(".ms-button { color: red; }\n"),
		"design/theme.js":       []byte("export const theme = { v: 2 };\n"),
		"design/tokens.css":     []byte(":root { --ms-primary: hsl(220 90% 56%); }\n"),
	}
	tarball := releaseTarball(t, "2.0.0", newPayload)
	digest := sha256Hex(tarball)
	stub := func(url string) ([]byte, error) {
		if url == licenseFileURL("2.0.0") {
			return []byte(testLicense), nil
		}
		return tarball, nil
	}

	if err := Update(dir, "2.0.0", digest, stub); err != nil {
		t.Fatalf("Update: %v", err)
	}

	for name, want := range newPayload {
		got, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(name)))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%s was not rewritten", name)
		}
	}
	gotManifest, err := os.ReadFile(filepath.Join(dir, ManifestName))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	files, err := ExtractRelease(tarball)
	if err != nil {
		t.Fatalf("re-extract: %v", err)
	}
	if !bytes.Equal(gotManifest, files[ManifestName]) {
		t.Fatal("manifest.json was not rewritten to the release manifest")
	}

	pin, err := ReadPin(dir)
	if err != nil {
		t.Fatalf("ReadPin after update: %v", err)
	}
	if pin.Version != "2.0.0" {
		t.Fatalf("pin version = %q, want 2.0.0", pin.Version)
	}
	if pin.SHA256 != digest {
		t.Fatalf("pin sha256 = %q, want %q", pin.SHA256, digest)
	}
	if pin.URL != CanonicalReleaseURL("2.0.0") || pin.Asset != "misospace-ui-2.0.0.tar.gz" || pin.Release != releaseTagURL("2.0.0") {
		t.Fatalf("pin url/asset/release not derived from version: %+v", pin)
	}
	if pin.License != "AGPL-3.0-only" || pin.LicenseFile.SHA256 != sha256Hex([]byte(testLicense)) {
		t.Fatalf("pin license fields were not preserved: %+v", pin)
	}
	if want := licenseFileURL("2.0.0"); pin.LicenseFile.URL != want {
		t.Fatalf("pin licenseFile.url = %q, want %q (must track the new version)", pin.LicenseFile.URL, want)
	}

	license, err := os.ReadFile(filepath.Join(dir, LicenseName))
	if err != nil {
		t.Fatalf("read license: %v", err)
	}
	if string(license) != testLicense {
		t.Fatal("Update rewrote LICENSE")
	}

	if err := VerifyTree(dir); err != nil {
		t.Fatalf("VerifyTree after update: %v", err)
	}
}

func TestUpdateLicenseDriftAborts(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir, "1.0.0", designPayload())
	before := snapshotTree(t, dir)

	tarball := releaseTarball(t, "2.0.0", designPayload())
	stub := func(url string) ([]byte, error) {
		if url == licenseFileURL("2.0.0") {
			return []byte("Changed license text\n"), nil
		}
		return tarball, nil
	}
	err := Update(dir, "2.0.0", sha256Hex(tarball), stub)
	if err == nil {
		t.Fatal("Update accepted a release whose license text differs from the vendored copy")
	}
	if !strings.Contains(err.Error(), "license") {
		t.Fatalf("error does not name the license: %v", err)
	}
	if after := snapshotTree(t, dir); after != before {
		t.Fatal("Update wrote files despite license drift")
	}
}

func TestUpdateRejectsDriftedTree(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir, "1.0.0", designPayload())
	writeFile(t, filepath.Join(dir, "design", "theme.js"), []byte("/* drifted locally */\n"))
	before := snapshotTree(t, dir)

	tarball := releaseTarball(t, "2.0.0", designPayload())
	called := 0
	stub := func(string) ([]byte, error) { called++; return tarball, nil }
	err := Update(dir, "2.0.0", sha256Hex(tarball), stub)
	if err == nil {
		t.Fatal("Update accepted a drifted tree")
	}
	if !strings.Contains(err.Error(), "existing vendor tree") {
		t.Fatalf("error does not name the tree precondition: %v", err)
	}
	if called != 0 {
		t.Fatalf("Update called download %d times against a drifted tree", called)
	}
	if after := snapshotTree(t, dir); after != before {
		t.Fatal("Update wrote files against a drifted tree")
	}
}

func TestUpdatePrunesDroppedFiles(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("atomic directory exchange is unavailable")
	}
	dir := t.TempDir()
	oldPayload := designPayload()
	oldPayload["design/dropped.css"] = []byte("/* dropped later */\n")
	writeTree(t, dir, "1.0.0", oldPayload)

	tarball := releaseTarball(t, "2.0.0", designPayload())
	stub := func(url string) ([]byte, error) {
		if url == licenseFileURL("2.0.0") {
			return []byte(testLicense), nil
		}
		return tarball, nil
	}
	if err := Update(dir, "2.0.0", sha256Hex(tarball), stub); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "design", "dropped.css")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Update left a file the new release dropped (stat err: %v)", err)
	}
	if err := VerifyTree(dir); err != nil {
		t.Fatalf("VerifyTree after update: %v", err)
	}
}

func TestUpdateManifestVersionMismatch(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir, "1.0.0", designPayload())
	payload := map[string][]byte{
		"design/primitives.css": []byte("a\n"),
		"design/theme.js":       []byte("b\n"),
		"design/tokens.css":     []byte("c\n"),
	}
	// Tarball whose manifest claims a version different from the requested one.
	files := map[string][]byte{ManifestName: manifestJSON(t, "3.0.0", payload)}
	for name, data := range payload {
		files[name] = data
	}
	rebuilt := buildTar(t, files)
	stub := func(string) ([]byte, error) { return rebuilt, nil }
	err := Update(dir, "2.0.0", sha256Hex(rebuilt), stub)
	if err == nil {
		t.Fatal("Update accepted a manifest version mismatch")
	}
	if !strings.Contains(err.Error(), "version") {
		t.Fatalf("error does not mention version: %v", err)
	}
}

func TestDownloadRejectsNonHTTPS(t *testing.T) {
	if _, err := Download("http://github.com/misospace/ui/releases/download/v0.1.0/misospace-ui-0.1.0.tar.gz"); err == nil {
		t.Fatal("Download accepted an http url")
	}
}

func TestHTTPSRedirectPolicy(t *testing.T) {
	https := &http.Request{URL: &url.URL{Scheme: "https"}}
	if err := checkHTTPSRedirect(https, []*http.Request{https}); err != nil {
		t.Fatalf("HTTPS redirect refused: %v", err)
	}
	if err := checkHTTPSRedirect(&http.Request{URL: &url.URL{Scheme: "http"}}, []*http.Request{https}); err == nil {
		t.Fatal("plain HTTP redirect accepted")
	}
	if err := checkHTTPSRedirect(https, make([]*http.Request, 10)); err == nil {
		t.Fatal("redirect limit not enforced")
	}
}

func TestUpdateRejectsUnlistedRequiredFile(t *testing.T) {
	dir := t.TempDir()
	writeTree(t, dir, "1.0.0", designPayload())
	before := snapshotTree(t, dir)
	manifestPayload := designPayload()
	delete(manifestPayload, "design/theme.js")
	release := designPayload()
	release[ManifestName] = manifestJSON(t, "2.0.0", manifestPayload)
	tarball := buildTar(t, release)
	err := Update(dir, "2.0.0", sha256Hex(tarball), func(url string) ([]byte, error) {
		if url != CanonicalReleaseURL("2.0.0") {
			t.Fatalf("unexpected download after invalid manifest: %s", url)
		}
		return tarball, nil
	})
	if err == nil || !strings.Contains(err.Error(), `required design file "design/theme.js"`) {
		t.Fatalf("expected missing manifest entry, got %v", err)
	}
	if snapshotTree(t, dir) != before {
		t.Fatal("invalid manifest changed the existing tree")
	}
}

func TestUpdateExchangeFailurePreservesTree(t *testing.T) {
	parent := t.TempDir()
	dir := filepath.Join(parent, "vendor")
	writeTree(t, dir, "1.0.0", designPayload())
	before := snapshotTree(t, dir)
	payload := designPayload()
	payload["design/theme.js"] = []byte("/* updated theme */\n")
	tarball := releaseTarball(t, "2.0.0", payload)
	refused := errors.New("exchange refused")
	err := update(dir, "2.0.0", sha256Hex(tarball), func(url string) ([]byte, error) {
		if url == licenseFileURL("2.0.0") {
			return []byte(testLicense), nil
		}
		return tarball, nil
	}, func(stage, dest string) error {
		if filepath.Dir(stage) != parent || dest != dir {
			t.Fatalf("expected sibling staging directory: %q -> %q", stage, dest)
		}
		if err := VerifyTree(stage); err != nil {
			t.Fatalf("staged replacement did not verify: %v", err)
		}
		if err := VerifyAgainstRelease(stage, tarball); err != nil {
			t.Fatalf("staged replacement did not match release: %v", err)
		}
		if snapshotTree(t, dir) != before {
			t.Fatal("original tree changed before publication")
		}
		return refused
	})
	if !errors.Is(err, refused) {
		t.Fatalf("expected exchange error, got %v", err)
	}
	if snapshotTree(t, dir) != before {
		t.Fatal("publication failure changed the original tree")
	}
	if entries, err := os.ReadDir(parent); err != nil || len(entries) != 1 || entries[0].Name() != "vendor" {
		t.Fatalf("staging directory was not cleaned up: %v, %v", entries, err)
	}
}

func TestVerifyTreeRealCheckedInTree(t *testing.T) {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Skip("runtime.Caller unavailable")
	}
	vendorDir := filepath.Join(filepath.Dir(thisFile), "..", "console", "static", "vendor", "misospace-ui")
	if _, err := os.Stat(vendorDir); err != nil {
		t.Skipf("checked-in vendor tree not found: %v", err)
	}
	if err := VerifyTree(vendorDir); err != nil {
		t.Fatalf("VerifyTree on the real checked-in tree: %v", err)
	}
}

func snapshotTree(t *testing.T, dir string) string {
	t.Helper()
	var out strings.Builder
	var walk func(rel string)
	walk = func(rel string) {
		entries, err := os.ReadDir(filepath.Join(dir, rel))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		sort.Strings(names)
		for _, name := range names {
			child := name
			if rel != "" {
				child = rel + "/" + name
			}
			full := filepath.Join(dir, filepath.FromSlash(child))
			info, err := os.Lstat(full)
			if err != nil {
				t.Fatalf("lstat %s: %v", child, err)
			}
			if info.IsDir() {
				fmt.Fprintf(&out, "d %s\n", child)
				walk(child)
				continue
			}
			data, err := os.ReadFile(full)
			if err != nil {
				t.Fatalf("read %s: %v", child, err)
			}
			fmt.Fprintf(&out, "f %s %s\n", child, sha256Hex(data))
		}
	}
	walk("")
	return out.String()
}
