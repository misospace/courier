package console

import (
	"io/fs"
	"net/http"
	"regexp"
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
		for _, want := range []string{
			`role="group" aria-label="Color theme"`,
			`data-ms-theme="light"`,
			`data-ms-theme="dark"`,
			`data-ms-theme="system"`,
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
		for _, ref := range regexp.MustCompile(`(?:src|href)="([^"]*)"`).FindAllStringSubmatch(page, -1) {
			if v := ref[1]; strings.HasPrefix(v, "http://") || strings.HasPrefix(v, "https://") || strings.HasPrefix(v, "//") {
				t.Errorf("GET %s: %q is not a same-origin reference", path, v)
			}
		}
	}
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
