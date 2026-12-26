package console

import (
	"io/fs"
	"net/http"
	"net/http/httptest"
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
		// One compact theme control cycles light → dark → system. The server
		// renders the controller's default preference (system) as the button
		// state so assistive tech sees a truthful default even before or
		// without theme-controls.js; the script re-syncs it on load.
		for _, want := range []string{
			`<button type="button" class="theme-toggle" data-ms-icon="system" aria-label="Theme: system" title="Theme: system">`,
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

// TestShellWidthContract pins the fluid-width posture the shell owes
// operators: no global width cap on the content column, one gutter stepping
// 16 → 24 → 32px at 640/1024px applied to nav, main, and footer alike so the
// shell edges align, a readable measure kept for prose, and the readable
// caps kept on the forms.
func TestShellWidthContract(t *testing.T) {
	css, err := fs.ReadFile(content, "static/main.css")
	if err != nil {
		t.Fatalf("read main.css: %v", err)
	}
	text := string(css)
	if strings.Contains(text, "max-width: 60rem") {
		t.Errorf("main.css re-introduced the 60rem shell cap")
	}
	mainRule := cssRule(t, text, "main")
	if strings.Contains(mainRule, "max-width") {
		t.Errorf("main carries a max-width; the shell must fill the window: %q", mainRule)
	}
	for _, want := range []string{
		"--ms-console-gutter: var(--ms-space-4)",
		"@media (min-width: 40rem)",
		"--ms-console-gutter: var(--ms-space-6)",
		"@media (min-width: 64rem)",
		"--ms-console-gutter: var(--ms-space-8)",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("main.css missing gutter step %q", want)
		}
	}
	for _, sel := range []string{"nav", "main", "footer"} {
		if rule := cssRule(t, text, sel); !strings.Contains(rule, "var(--ms-console-gutter)") {
			t.Errorf("%s does not pad with the shared gutter: %q", sel, rule)
		}
	}
	if rule := cssRule(t, text, "nav"); !strings.Contains(rule, "padding: var(--ms-space-4) var(--ms-console-gutter)") {
		t.Errorf("nav must keep its 16px vertical padding: %q", rule)
	}
	if !strings.Contains(text, "main p { max-width: 75ch; }") {
		t.Errorf("prose lost its readable measure cap")
	}
	for _, want := range []string{"max-width: 48rem", "max-width: 20rem", "max-width: 40rem"} {
		if !strings.Contains(text, want) {
			t.Errorf("a form readable cap (%q) disappeared", want)
		}
	}
}

// cssRule extracts a top-level rule's text for a bare element selector, so a
// width or padding contract can be pinned without a CSS parser.
func cssRule(t *testing.T, text, selector string) string {
	t.Helper()
	re := regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(selector) + ` \{`)
	loc := re.FindStringIndex(text)
	if loc == nil {
		t.Fatalf("main.css has no %q rule", selector)
	}
	end := strings.Index(text[loc[1]:], "}")
	if end < 0 {
		t.Fatalf("unterminated %q rule", selector)
	}
	return text[loc[0] : loc[1]+end]
}

// TestTablesScrollInsideTheirContainer pins that every rendered table ships
// inside a keyboard-focusable scroll container, so a wide table scrolls on
// its own instead of widening the page.
func TestTablesScrollInsideTheirContainer(t *testing.T) {
	secrets := newTestSecrets(t)
	body := runListJSON(t, 0, 50, 1, false, false, runItemJSON(t, map[string]any{
		"name": "run-1", "phase": "Running", "source": "github", "lane": "ci",
	}))
	backend := newStubReadAPI(t, http.StatusOK, body, nil)
	defer backend.Close()
	_, base := newTestServerWithToken(t, secrets, backend.URL, "tok")
	client := login(t, base, secrets.token)
	_, page := get(t, client, base+"/runs")
	assertTablesWrapped(t, "/runs", page)
	stub := &fakeContributeStatus{status: fullContributionStatus()}
	_, cbase := newContributeServer(t, secrets, stub)
	cclient := login(t, cbase, secrets.token)
	_, cpage := get(t, cclient, cbase+"/contributions/courier-3f2a")
	assertTablesWrapped(t, "/contributions/courier-3f2a", cpage)
}

func assertTablesWrapped(t *testing.T, path, page string) {
	t.Helper()
	tables := strings.Count(page, "<table")
	wrappers := strings.Count(page, `class="ms-table-scroll" tabindex="0" role="region"`)
	if tables == 0 || tables != wrappers {
		t.Errorf("GET %s: %d tables but %d scroll wrappers; every table must scroll inside its container", path, tables, wrappers)
	}
}

// TestNavMatchesVisualContract pins the shell navigation against the shared
// visual contract: the brand links to the app root with icon and wordmark,
// the active entry alone carries aria-current (once per rendered nav list —
// the inline list and the collapsed disclosure menu), and the right-aligned
// control cluster keeps the contract order: sign out, repository link, theme
// control, with exactly one theme control.
func TestNavMatchesVisualContract(t *testing.T) {
	secrets := newTestSecrets(t)
	_, base := newTestServer(t, secrets, "")
	client := login(t, base, secrets.token)
	pages := map[string]string{
		"/":              "/",
		"/runs":          "/runs",
		"/contribute":    "/contribute",
		"/contributions": "/contributions",
	}
	for path, activeHref := range pages {
		resp, page := get(t, client, base+path)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", path, resp.StatusCode)
		}
		for _, want := range []string{
			`<a class="brand" href="/">`,
			`<span class="brand-name">Courier</span>`,
			`<svg class="brand-icon"`,
			`<ul class="nav-links nav-links-inline">`,
			`<details class="nav-menu">`,
			`<div class="nav-controls">`,
			`href="https://github.com/misospace/courier"`,
		} {
			if !strings.Contains(page, want) {
				t.Errorf("GET %s: page missing %q", path, want)
			}
		}
		if got := strings.Count(page, `aria-current="page"`); got != 2 {
			t.Errorf("GET %s: aria-current count = %d, want 2 (inline + disclosure)", path, got)
		}
		if !strings.Contains(page, `href="`+activeHref+`" aria-current="page"`) {
			t.Errorf("GET %s: active entry %q is not marked current", path, activeHref)
		}
		for _, other := range pages {
			if other == activeHref {
				continue
			}
			if strings.Contains(page, `href="`+other+`" aria-current`) {
				t.Errorf("GET %s: inactive entry %q carries aria-current", path, other)
			}
		}
		isign := strings.Index(page, `class="signout"`)
		igh := strings.Index(page, `class="nav-icon-link"`)
		it := strings.Index(page, `class="theme-toggle"`)
		if isign < 0 || igh <= isign || it <= igh {
			t.Errorf("GET %s: control cluster order broken (signout=%d github=%d theme=%d)", path, isign, igh, it)
		}
		if got := strings.Count(page, `class="theme-toggle"`); got != 1 {
			t.Errorf("GET %s: theme controls = %d, want exactly 1", path, got)
		}
		assertPageReferences(t, path, page)
	}
}

// TestVersionLabelRendersAfterNav pins the nav's version label: a console
// configured with a build version renders it after the navigation and before
// the right-hand controls; a console without one renders no label at all.
func TestVersionLabelRendersAfterNav(t *testing.T) {
	secrets := newTestSecrets(t)
	server, err := NewServer(Config{
		Mode:           AuthModeToken,
		SessionKey:     []byte(secrets.sessionKey),
		OperatorTokens: [][]byte{[]byte(secrets.token)},
		Version:        "0.1.31",
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server.Handler())
	t.Cleanup(httpServer.Close)
	client := login(t, httpServer.URL, secrets.token)
	resp, page := get(t, client, httpServer.URL+"/")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", resp.StatusCode)
	}
	iv := strings.Index(page, `<span class="app-version">0.1.31</span>`)
	inav := strings.Index(page, "<nav>")
	ictl := strings.Index(page, `class="nav-controls"`)
	if iv < 0 || inav < 0 || ictl < 0 || iv <= inav || iv >= ictl {
		t.Fatalf("version label missing or not between the nav and the controls:\n%s", page)
	}
	_, base := newTestServer(t, secrets, "")
	plainClient := login(t, base, secrets.token)
	_, plainPage := get(t, plainClient, base+"/")
	if strings.Contains(plainPage, "app-version") {
		t.Fatalf("a console without a build version rendered a version label:\n%s", plainPage)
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
