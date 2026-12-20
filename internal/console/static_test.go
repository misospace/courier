package console

import (
	"io/fs"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/misospace/courier/internal/msuivendor"
)

// TestStaticServesAllowlistedAssets pins the shared design-system payload
// and app assets as reachable, same-origin, and correctly typed under
// nosniff.
func TestStaticServesAllowlistedAssets(t *testing.T) {
	_, base := newTestServer(t, newTestSecrets(t), "")
	wantTypes := map[string]string{
		"main.css":                                  "text/css",
		"theme-controls.js":                         "text/javascript",
		"vendor/misospace-ui/design/tokens.css":     "text/css",
		"vendor/misospace-ui/design/primitives.css": "text/css",
		"vendor/misospace-ui/design/theme.js":       "text/javascript",
	}
	if len(wantTypes) != len(staticAssets) {
		var missing []string
		for name := range staticAssets {
			if _, ok := wantTypes[name]; !ok {
				missing = append(missing, name)
			}
		}
		t.Fatalf("staticAssets and the test's content-type table drifted; unmapped: %v", missing)
	}
	for name, wantType := range wantTypes {
		resp, body := get(t, nil, base+"/static/"+name)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /static/%s status = %d, want 200", name, resp.StatusCode)
		}
		if got := resp.Header.Get("Content-Type"); !strings.HasPrefix(got, wantType) {
			t.Fatalf("GET /static/%s Content-Type = %q, want prefix %q", name, got, wantType)
		}
		if strings.TrimSpace(body) == "" {
			t.Fatalf("GET /static/%s served an empty body", name)
		}
	}
}

// TestStaticRefusesNonAllowlistedPaths pins the allowlist as the route-level
// pin: nested vendor metadata and unknown names never reach the filesystem,
// and traversal cannot land on an allowlisted name.
func TestStaticRefusesNonAllowlistedPaths(t *testing.T) {
	_, base := newTestServer(t, newTestSecrets(t), "")
	for _, path := range []string{
		"/static/",
		"/static/main.css/",
		"/static/vendor/misospace-ui/PIN.json",
		"/static/vendor/misospace-ui/manifest.json",
		"/static/vendor/misospace-ui/LICENSE",
		"/static/vendor/misospace-ui/design/",
		"/static/vendor/misospace-ui/design/missing.css",
	} {
		resp, _ := get(t, nil, base+path)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("GET %s status = %d, want 404", path, resp.StatusCode)
		}
	}
	// Unclean paths may answer ServeMux's canonicalizing redirect, but they
	// must never themselves serve content.
	for _, path := range []string{
		"/static/vendor/misospace-ui/design/./theme.js",
		"/static/vendor/misospace-ui/design/../PIN.json",
		"/static/vendor/../main.css",
		"/static/main.css/../../go.mod",
	} {
		resp, body := get(t, nil, base+path)
		if resp.StatusCode == http.StatusOK {
			t.Fatalf("GET %s served content directly: %s", path, body)
		}
	}
}

// TestLayoutShipsSharedThemeControllerFirst pins the render order that keeps
// the theme correct on first paint, the same-origin posture the CSP
// requires, and the presence of the wired preference control on every page.
func TestLayoutShipsSharedThemeControllerFirst(t *testing.T) {
	secrets := newTestSecrets(t)
	_, base := newTestServer(t, secrets, "")
	client := login(t, base, secrets.token)
	// The login page renders unauthenticated; signed in it redirects away.
	pages := map[string]*http.Client{
		"/": client, "/runs": client, "/contribute": client, "/contributions": client, "/login": nil,
	}
	for path, pageClient := range pages {
		resp, page := get(t, pageClient, base+path)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", path, resp.StatusCode)
		}
		theme := `<script src="/static/vendor/misospace-ui/design/theme.js"`
		tokens := `<link rel="stylesheet" href="/static/vendor/misospace-ui/design/tokens.css"`
		primitives := `<link rel="stylesheet" href="/static/vendor/misospace-ui/design/primitives.css"`
		app := `<link rel="stylesheet" href="/static/main.css">`
		if i, j := strings.Index(page, theme), strings.Index(page, "</head>"); i < 0 || j < 0 || i > j {
			t.Fatalf("GET %s: theme.js must load synchronously in <head>:\n%s", path, page)
		}
		order := []int{
			strings.Index(page, theme),
			strings.Index(page, tokens),
			strings.Index(page, primitives),
			strings.Index(page, app),
		}
		for n := 1; n < len(order); n++ {
			if order[n-1] < 0 || order[n] < 0 || order[n-1] > order[n] {
				t.Fatalf("GET %s: stylesheet order tokens.css → primitives.css → main.css broken", path)
			}
		}
		// The server renders the controller's default preference (system) as
		// pressed so assistive tech sees a truthful state even before or
		// without theme-controls.js; the script re-syncs all three on load.
		for _, want := range []string{
			`role="group" aria-label="Color theme"`,
			`<button type="button" data-ms-theme="light" aria-pressed="false">Light</button>`,
			`<button type="button" data-ms-theme="dark" aria-pressed="false">Dark</button>`,
			`<button type="button" data-ms-theme="system" aria-pressed="true">System</button>`,
			`<script src="/static/theme-controls.js"></script>`,
		} {
			if !strings.Contains(page, want) {
				t.Errorf("GET %s: page missing %q", path, want)
			}
		}
		// CSP has no inline allowances: no inline scripts, styles, or handlers.
		if strings.Contains(page, "<script>") || strings.Contains(page, " onclick=") || strings.Contains(page, `style="`) {
			t.Errorf("GET %s: page carries inline script/style material the CSP would refuse", path)
		}
		assertPageReferences(t, path, page)
	}
}

// assertPageReferences pins the reference posture the CSP enforces: every
// subresource (script src, stylesheet href, img src) is same-origin, and the
// only absolute references allowed anywhere are https anchors that carry
// rel="noopener".
func assertPageReferences(t *testing.T, path, page string) {
	t.Helper()
	tag := regexp.MustCompile(`<(a|script|link|img)\b[^>]*>`)
	attr := regexp.MustCompile(`(?:src|href)="([^"]*)"`)
	rel := regexp.MustCompile(`rel="([^"]*)"`)
	for _, m := range tag.FindAllString(page, -1) {
		isAnchor := strings.HasPrefix(m, "<a ") || m == "<a>"
		for _, ref := range attr.FindAllStringSubmatch(m, -1) {
			v := ref[1]
			if !strings.HasPrefix(v, "http://") && !strings.HasPrefix(v, "https://") && !strings.HasPrefix(v, "//") {
				continue
			}
			if !isAnchor {
				t.Errorf("GET %s: %q in %q is a cross-origin subresource", path, v, m)
				continue
			}
			if !strings.HasPrefix(v, "https://") {
				t.Errorf("GET %s: anchor href %q is not https", path, v)
			}
			relMatch := rel.FindStringSubmatch(m)
			if relMatch == nil || !slices.Contains(strings.Fields(relMatch[1]), "noopener") {
				t.Errorf("GET %s: anchor to %q lacks noopener in rel: %q", path, v, m)
			}
		}
	}
}

// TestContributionDetailPageReferencesAreVetted covers the one page whose
// projected data can carry absolute references: forge links render as
// anchors, never as subresources, and only as vetted https URLs. This is the
// boundary of the layout test's same-origin scan.
func TestContributionDetailPageReferencesAreVetted(t *testing.T) {
	secrets := newTestSecrets(t)
	stub := &fakeContributeStatus{status: fullContributionStatus()}
	_, base := newContributeServer(t, secrets, stub)
	client := login(t, base, secrets.token)
	resp, page := get(t, client, base+"/contributions/courier-3f2a")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /contributions/courier-3f2a status = %d, want 200", resp.StatusCode)
	}
	if !strings.Contains(page, `<a href="https://github.com/misospace/courier/pull/42"`) {
		t.Fatalf("fixture did not render the forge anchor:\n%s", page)
	}
	assertPageReferences(t, "/contributions/courier-3f2a", page)
}

// TestLayoutVendorIntegrityMatchesManifest pins that every vendored design
// file the layout references carries the SRI digest recorded in the pinned
// manifest, so a vendor bump that rewrites manifest.json cannot silently
// drift the layout's integrity attributes.
func TestLayoutVendorIntegrityMatchesManifest(t *testing.T) {
	layout, err := fs.ReadFile(content, "templates/layout.html")
	if err != nil {
		t.Fatalf("read layout: %v", err)
	}
	manifestData, err := fs.ReadFile(content, "static/vendor/misospace-ui/"+msuivendor.ManifestName)
	if err != nil {
		t.Fatalf("read vendor manifest: %v", err)
	}
	manifest, err := msuivendor.ParseManifest(manifestData)
	if err != nil {
		t.Fatalf("parse vendor manifest: %v", err)
	}
	tag := regexp.MustCompile(`<(?:script|link)\b[^>]*>`)
	ref := regexp.MustCompile(`(?:src|href)="/static/vendor/misospace-ui/([^"]+)"`)
	integrity := regexp.MustCompile(`integrity="([^"]+)"`)
	seen := map[string]bool{}
	for _, m := range tag.FindAllString(string(layout), -1) {
		rm := ref.FindStringSubmatch(m)
		if rm == nil {
			continue
		}
		name := rm[1]
		want, ok := manifest.Files[name]
		if !ok {
			t.Fatalf("layout references vendored file %q that the manifest does not list", name)
		}
		im := integrity.FindStringSubmatch(m)
		if im == nil {
			t.Fatalf("layout references %q without an integrity attribute", name)
		}
		if im[1] != want.SRI {
			t.Fatalf("integrity for %q = %q, want manifest SRI %q", name, im[1], want.SRI)
		}
		seen[name] = true
	}
	for _, name := range msuivendor.DesignFiles {
		if !seen[name] {
			t.Errorf("layout does not reference vendored design file %q", name)
		}
	}
}
