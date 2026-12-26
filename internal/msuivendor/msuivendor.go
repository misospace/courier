// Package msuivendor maintains the vendored copy of the shared Misospace
// design-system assets under internal/console/static/vendor/misospace-ui.
//
// The contract is fail-closed: the sha256 recorded in PIN.json (or, for
// updates, the operator-supplied --digest) is the only accepted digest of a
// release tarball, a mismatch refuses the work outright, and there is never a
// fallback to digests published alongside the release (e.g. a .sha256 asset).
// Every function takes explicit inputs — bytes, directory paths, and a
// download func — so all behavior is testable without network or globals.
package msuivendor

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
)

const (
	// ManifestName is the checked-in file manifesting the payload.
	ManifestName = "manifest.json"
	// PinName is the checked-in consumer pin record.
	PinName = "PIN.json"
	// LicenseName is the checked-in AGPL license text.
	LicenseName = "LICENSE"

	releaseBase      = "https://github.com/misospace/ui/releases"
	maxDownloadBytes = 64 << 20
)

// DesignFiles are the payload files a vendor tree must always contain and a
// release tarball must always carry.
var DesignFiles = []string{
	"design/primitives.css",
	"design/theme.js",
	"design/tokens.css",
}

// CanonicalReleaseURL is the single source of the release tarball URL for a
// version.
func CanonicalReleaseURL(version string) string {
	return releaseBase + "/download/v" + version + "/misospace-ui-" + version + ".tar.gz"
}

func releaseTagURL(version string) string {
	return releaseBase + "/tag/v" + version
}

func releaseAssetName(version string) string {
	return "misospace-ui-" + version + ".tar.gz"
}

func licenseFileURL(version string) string {
	return "https://raw.githubusercontent.com/misospace/ui/v" + version + "/LICENSE"
}

// LicenseFile records the license text's provenance and digest.
type LicenseFile struct {
	Path   string `json:"path"`
	URL    string `json:"url"`
	SHA256 string `json:"sha256"`
}

// Pin is the consumer-side pin record for one vendored release.
type Pin struct {
	Package     string      `json:"package"`
	Version     string      `json:"version"`
	Release     string      `json:"release"`
	Asset       string      `json:"asset"`
	URL         string      `json:"url"`
	SHA256      string      `json:"sha256"`
	License     string      `json:"license"`
	LicenseFile LicenseFile `json:"licenseFile"`
}

// ParsePin shape-checks a PIN.json payload: X.Y.Z version, 64-char lowercase
// hex tarball digest, the canonical https release URL for that version, and a
// 64-char lowercase hex license digest.
func ParsePin(data []byte) (*Pin, error) {
	var pin Pin
	if err := json.Unmarshal(data, &pin); err != nil {
		return nil, fmt.Errorf("parse %s: %w", PinName, err)
	}
	if !isVersion(pin.Version) {
		return nil, fmt.Errorf("%s version %q is not X.Y.Z", PinName, pin.Version)
	}
	if !isHex64(pin.SHA256) {
		return nil, fmt.Errorf("%s sha256 %q is not 64 lowercase hex chars", PinName, pin.SHA256)
	}
	if want := CanonicalReleaseURL(pin.Version); pin.URL != want {
		return nil, fmt.Errorf("%s url %q is not the canonical release url %q", PinName, pin.URL, want)
	}
	if !isHex64(pin.LicenseFile.SHA256) {
		return nil, fmt.Errorf("%s licenseFile.sha256 %q is not 64 lowercase hex chars", PinName, pin.LicenseFile.SHA256)
	}
	return &pin, nil
}

// ReadPin reads and parses PIN.json from a vendor tree.
func ReadPin(vendorDir string) (*Pin, error) {
	data, err := os.ReadFile(filepath.Join(vendorDir, PinName))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", PinName, err)
	}
	return ParsePin(data)
}

// ManifestFile is one payload entry in manifest.json.
type ManifestFile struct {
	SHA256 string `json:"sha256"`
	SRI    string `json:"sri"`
	Size   int64  `json:"size"`
}

// Manifest is the checked-in payload manifest.
type Manifest struct {
	Version string                  `json:"version"`
	Files   map[string]ManifestFile `json:"files"`
}

// ParseManifest decodes a manifest.json payload, rejects any key that is not
// a safe relative path, and rejects entries whose sri is not the SRI form of
// their sha256 (a browser would refuse such a file even when the digest gate
// passes).
func ParseManifest(data []byte) (*Manifest, error) {
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("parse %s: %w", ManifestName, err)
	}
	if m.Files == nil {
		return nil, fmt.Errorf("%s has no files object", ManifestName)
	}
	for name, mf := range m.Files {
		if !isSafeRelPath(name) {
			return nil, fmt.Errorf("%s key %q is not a safe relative path", ManifestName, name)
		}
		if !isHex64(mf.SHA256) {
			return nil, fmt.Errorf("%s entry %q sha256 %q is not 64 lowercase hex chars", ManifestName, name, mf.SHA256)
		}
		if mf.Size <= 0 {
			return nil, fmt.Errorf("%s entry %q size %d is not positive", ManifestName, name, mf.Size)
		}
		if mf.SRI != sriForDigest(mf.SHA256) {
			return nil, fmt.Errorf("%s entry %q sri %q does not match its sha256 %s", ManifestName, name, mf.SRI, mf.SHA256)
		}
	}
	for _, name := range DesignFiles {
		if _, ok := m.Files[name]; !ok {
			return nil, fmt.Errorf("manifest does not list required design file %q", name)
		}
	}
	return &m, nil
}

// sriForDigest renders the SRI integrity string for a lowercase hex digest.
func sriForDigest(digest string) string {
	raw, err := hex.DecodeString(digest)
	if err != nil {
		return ""
	}
	return "sha256-" + base64.StdEncoding.EncodeToString(raw)
}

// VerifyPinnedDigest is the fail-closed digest gate: the tarball must match
// the pinned digest exactly; there is no fallback to release-published
// digests. Also used for the LICENSE text against pin licenseFile.sha256.
func VerifyPinnedDigest(tarball []byte, pinnedHex string) error {
	got := sha256Hex(tarball)
	if got != pinnedHex {
		return fmt.Errorf("sha256 mismatch: tarball digest %s does not match pinned digest %s; refusing to use this tarball (no fallback to release-provided digests)", got, pinnedHex)
	}
	return nil
}

// ExtractRelease parses a release tarball (plain tar or gzip-compressed,
// detected by magic) entirely in memory. Members must be regular files or
// directories with safe relative names; the manifest and the three design
// files must be present. Files are returned keyed by clean relative path.
func ExtractRelease(tarball []byte) (map[string][]byte, error) {
	body, err := openTarball(tarball)
	if err != nil {
		return nil, err
	}
	defer body.Close()

	files := map[string][]byte{}
	tr := tar.NewReader(body)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read tar: %w", err)
		}
		name, isRoot, err := tarMemberPath(hdr.Name)
		if err != nil {
			return nil, err
		}
		switch hdr.Typeflag {
		case tar.TypeReg:
			if isRoot {
				return nil, fmt.Errorf("tar member %q has an unsafe name", hdr.Name)
			}
			data, err := io.ReadAll(tr)
			if err != nil {
				return nil, fmt.Errorf("read tar member %q: %w", hdr.Name, err)
			}
			files[name] = data
		case tar.TypeDir:
			// Directories are structural; their names were already checked.
		default:
			return nil, fmt.Errorf("tar member %q has unsupported type %q: only regular files and directories are allowed", hdr.Name, hdr.Typeflag)
		}
	}

	required := append([]string{ManifestName}, DesignFiles...)
	for _, name := range required {
		if _, ok := files[name]; !ok {
			return nil, fmt.Errorf("release tarball is missing required file %q", name)
		}
	}
	return files, nil
}

// VerifyTree is the offline gate over a vendor directory: the manifest agrees
// with the pin, every manifest entry is present with matching size and
// digest, the design files are still listed, the LICENSE matches the pin, and
// nothing else rides along under the tree.
func VerifyTree(vendorDir string) error {
	pin, err := ReadPin(vendorDir)
	if err != nil {
		return err
	}
	manifestData, err := os.ReadFile(filepath.Join(vendorDir, ManifestName))
	if err != nil {
		return fmt.Errorf("read %s: %w", ManifestName, err)
	}
	manifest, err := ParseManifest(manifestData)
	if err != nil {
		return err
	}
	if manifest.Version != pin.Version {
		return fmt.Errorf("manifest version %q does not match pin version %q", manifest.Version, pin.Version)
	}
	allowed := map[string]bool{ManifestName: true, PinName: true, LicenseName: true}
	for name := range manifest.Files {
		allowed[name] = true
	}
	err = filepath.WalkDir(vendorDir, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(vendorDir, p)
		if err != nil {
			return err
		}
		if rel == "." || d.IsDir() {
			return nil
		}
		slash := filepath.ToSlash(rel)
		if !d.Type().IsRegular() {
			return fmt.Errorf("vendor tree contains non-regular file %q", slash)
		}
		if !allowed[slash] {
			return fmt.Errorf("vendor tree contains unexpected file %q: only %s, %s, %s and manifest entries may ride along", slash, ManifestName, PinName, LicenseName)
		}
		return nil
	})
	if err != nil {
		return err
	}

	for name, mf := range manifest.Files {
		data, err := os.ReadFile(filepath.Join(vendorDir, filepath.FromSlash(name)))
		if err != nil {
			return fmt.Errorf("manifest file %q: %w", name, err)
		}
		if int64(len(data)) != mf.Size {
			return fmt.Errorf("manifest file %q size %d does not match manifest size %d", name, len(data), mf.Size)
		}
		if got := sha256Hex(data); got != mf.SHA256 {
			return fmt.Errorf("manifest file %q digest %s does not match manifest digest %s", name, got, mf.SHA256)
		}
	}

	license, err := os.ReadFile(filepath.Join(vendorDir, LicenseName))
	if err != nil {
		return fmt.Errorf("read %s: %w", LicenseName, err)
	}
	if err := VerifyPinnedDigest(license, pin.LicenseFile.SHA256); err != nil {
		return fmt.Errorf("%s: %w", LicenseName, err)
	}
	return nil
}

// VerifyAgainstRelease is the online reanchor gate: the tarball must match
// the pin digest, its manifest must agree with the pin version, and the
// checked-in manifest and payload must be byte-identical to the tarball's.
func VerifyAgainstRelease(vendorDir string, tarball []byte) error {
	pin, err := ReadPin(vendorDir)
	if err != nil {
		return err
	}
	if err := VerifyPinnedDigest(tarball, pin.SHA256); err != nil {
		return err
	}
	files, err := ExtractRelease(tarball)
	if err != nil {
		return err
	}
	tarManifestData := files[ManifestName]
	tarManifest, err := ParseManifest(tarManifestData)
	if err != nil {
		return err
	}
	if tarManifest.Version != pin.Version {
		return fmt.Errorf("release manifest version %q does not match pin version %q", tarManifest.Version, pin.Version)
	}
	checkedManifestData, err := os.ReadFile(filepath.Join(vendorDir, ManifestName))
	if err != nil {
		return fmt.Errorf("read %s: %w", ManifestName, err)
	}
	if !bytes.Equal(checkedManifestData, tarManifestData) {
		return fmt.Errorf("checked-in %s is not byte-identical to the release manifest", ManifestName)
	}
	// The byte-identity check above proves the checked-in manifest parses
	// exactly like the release manifest, so its files map is the same map.
	for name := range tarManifest.Files {
		want, ok := files[name]
		if !ok {
			return fmt.Errorf("manifest file %q is missing from the release tarball", name)
		}
		got, err := os.ReadFile(filepath.Join(vendorDir, filepath.FromSlash(name)))
		if err != nil {
			return fmt.Errorf("manifest file %q: %w", name, err)
		}
		if !bytes.Equal(got, want) {
			return fmt.Errorf("checked-in %q is not byte-identical to the release copy", name)
		}
	}
	return nil
}

// Download fetches a URL over https only; a non-2xx response is an error.
func Download(url string) ([]byte, error) {
	if !strings.HasPrefix(url, "https://") {
		return nil, fmt.Errorf("refusing non-https url %q", url)
	}
	client := &http.Client{Timeout: 2 * time.Minute, CheckRedirect: checkHTTPSRedirect}
	resp, err := client.Get(url)
	if err != nil {
		return nil, fmt.Errorf("download %s: %w", url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, fmt.Errorf("download %s: unexpected status %s", url, resp.Status)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxDownloadBytes+1))
	if err != nil {
		return nil, fmt.Errorf("download %s: %w", url, err)
	}
	if len(data) > maxDownloadBytes {
		return nil, fmt.Errorf("download %s: response exceeds %d bytes", url, maxDownloadBytes)
	}
	return data, nil
}

func checkHTTPSRedirect(req *http.Request, via []*http.Request) error {
	if req.URL.Scheme != "https" {
		return errors.New("refusing non-https redirect")
	}
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}
	return nil
}

// Update downloads the canonical release tarball for version, verifies it
// against the operator-supplied digest and its own manifest, and only then
// writes the payload, manifest, and a rewritten PIN.json. It first runs the
// offline VerifyTree gate over the existing tree, so a drifted tree fails the
// update before any download or write.
//
// LICENSE is not part of the tarball. Before the pin's licenseFile.url may
// claim the new version, Update re-fetches the license from the new tag's
// canonical raw URL and verifies it against the digest already pinned for the
// checked-in text: a match proves the vendored bytes equal the new tag's, so
// the URL rewrite is true; a mismatch aborts before any write, and the
// operator must re-vendor LICENSE with a new digest deliberately.
//
// The replacement tree contains only the new manifest's payload and metadata.
// Update verifies it before atomically exchanging it with the live tree.
func Update(vendorDir, version, digestHex string, download func(string) ([]byte, error)) error {
	return update(vendorDir, version, digestHex, download, exchangeDirs)
}

func update(vendorDir, version, digestHex string, download func(string) ([]byte, error), exchange func(string, string) error) error {
	if !isVersion(version) {
		return fmt.Errorf("version %q is not X.Y.Z", version)
	}
	if !isHex64(digestHex) {
		return fmt.Errorf("digest %q is not 64 lowercase hex chars", digestHex)
	}
	if err := VerifyTree(vendorDir); err != nil {
		return fmt.Errorf("existing vendor tree: %w", err)
	}
	url := CanonicalReleaseURL(version)
	tarball, err := download(url)
	if err != nil {
		return fmt.Errorf("download %s: %w", url, err)
	}
	if err := VerifyPinnedDigest(tarball, digestHex); err != nil {
		return err
	}
	files, err := ExtractRelease(tarball)
	if err != nil {
		return err
	}
	manifestData := files[ManifestName]
	manifest, err := ParseManifest(manifestData)
	if err != nil {
		return err
	}
	if manifest.Version != version {
		return fmt.Errorf("release manifest version %q does not match requested version %q", manifest.Version, version)
	}
	for name, mf := range manifest.Files {
		data, ok := files[name]
		if !ok {
			return fmt.Errorf("release tarball is missing manifest file %q", name)
		}
		if int64(len(data)) != mf.Size {
			return fmt.Errorf("release file %q size %d does not match manifest size %d", name, len(data), mf.Size)
		}
		if got := sha256Hex(data); got != mf.SHA256 {
			return fmt.Errorf("release file %q digest %s does not match manifest digest %s", name, got, mf.SHA256)
		}
	}

	existingData, err := os.ReadFile(filepath.Join(vendorDir, PinName))
	if err != nil {
		return fmt.Errorf("read %s: %w", PinName, err)
	}
	existing, err := ParsePin(existingData)
	if err != nil {
		return err
	}

	newLicense, err := download(licenseFileURL(version))
	if err != nil {
		return fmt.Errorf("download %s: %w", licenseFileURL(version), err)
	}
	if err := VerifyPinnedDigest(newLicense, existing.LicenseFile.SHA256); err != nil {
		return fmt.Errorf("new-tag LICENSE: %w; upstream license text differs from the vendored copy — re-vendor LICENSE and update the pinned license digest before bumping", err)
	}

	next := *existing
	next.Version = version
	next.Release = releaseTagURL(version)
	next.Asset = releaseAssetName(version)
	next.URL = url
	next.SHA256 = digestHex
	// True provenance: the re-fetch above proved the checked-in text matches
	// this version's license.
	next.LicenseFile.URL = licenseFileURL(version)
	pinData, err := json.MarshalIndent(next, "", "  ")
	if err != nil {
		return fmt.Errorf("encode %s: %w", PinName, err)
	}
	pinData = append(pinData, '\n')

	payload := map[string][]byte{ManifestName: manifestData, PinName: pinData, LicenseName: newLicense}
	for name := range manifest.Files {
		if _, reserved := payload[name]; reserved {
			return fmt.Errorf("release manifest lists reserved file %q", name)
		}
		payload[name] = files[name]
	}
	return publishTree(filepath.Clean(vendorDir), payload, exchange)
}

func openTarball(tarball []byte) (io.ReadCloser, error) {
	if len(tarball) >= 2 && tarball[0] == 0x1f && tarball[1] == 0x8b {
		zr, err := gzip.NewReader(bytes.NewReader(tarball))
		if err != nil {
			return nil, fmt.Errorf("release tarball is gzip-marked but not valid gzip: %w", err)
		}
		return zr, nil
	}
	return io.NopCloser(bytes.NewReader(tarball)), nil
}

// unsafeRelPath reports whether a stripped, non-empty candidate name carries
// anything a safe relative path may not: a backslash, an absolute form, a
// drive-letter prefix, or a ".." element. Requiring the name to equal its own
// clean form covers every ".." spelling, including a trailing "/..", because
// cleaning always collapses such a name into something else.
func unsafeRelPath(name string) bool {
	if strings.Contains(name, `\`) || strings.HasPrefix(name, "/") {
		return true
	}
	if len(name) >= 2 && name[1] == ':' {
		return true
	}
	return name == ".." || strings.HasPrefix(name, "../") || path.Clean(name) != name
}

// tarMemberPath normalizes a tar member name and reports whether it is the
// tar root. Names must be clean, relative, slash-separated, and free of
// traversal, backslashes, absolute paths, and drive letters.
func tarMemberPath(raw string) (name string, isRoot bool, err error) {
	name = raw
	for strings.HasPrefix(name, "./") {
		name = name[2:]
	}
	name = strings.TrimSuffix(name, "/")
	if name == "" || name == "." {
		return "", true, nil
	}
	if unsafeRelPath(name) {
		return "", false, fmt.Errorf("tar member %q is not a safe relative path", raw)
	}
	return name, false, nil
}

func isSafeRelPath(name string) bool {
	if name == "" || name == "." {
		return false
	}
	return !unsafeRelPath(name)
}

func isVersion(v string) bool {
	parts := strings.Split(v, ".")
	if len(parts) != 3 {
		return false
	}
	for _, p := range parts {
		if p == "" {
			return false
		}
		for _, r := range p {
			if r < '0' || r > '9' {
				return false
			}
		}
	}
	return true
}

func isHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, r := range s {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func publishTree(vendorDir string, payload map[string][]byte, exchange func(string, string) error) error {
	info, err := os.Lstat(vendorDir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("vendor tree %q is not a directory", vendorDir)
	}
	stage, err := os.MkdirTemp(filepath.Dir(vendorDir), ".msui-vendor-*")
	if err != nil {
		return fmt.Errorf("stage vendor tree: %w", err)
	}
	defer os.RemoveAll(stage)
	for name, data := range payload {
		target := filepath.Join(stage, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return fmt.Errorf("stage directory for %q: %w", name, err)
		}
		if err := os.WriteFile(target, data, 0o644); err != nil {
			return fmt.Errorf("stage %q: %w", name, err)
		}
	}
	if err := VerifyTree(stage); err != nil {
		return fmt.Errorf("verify staged vendor tree: %w", err)
	}
	if err := os.Chmod(stage, info.Mode().Perm()); err != nil {
		return fmt.Errorf("set staged vendor directory mode: %w", err)
	}
	if err := exchange(stage, vendorDir); err != nil {
		return fmt.Errorf("atomically exchange vendor tree: %w", err)
	}
	return nil
}
