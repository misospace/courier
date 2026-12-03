package console

import (
	"strings"
	"testing"

	"github.com/misospace/courier/internal/readapi"
)

// TestSafeRepoIdentityMirrorsReadAPI guards the console's local owner/name
// shape against drift from the read API that produces the projected identity.
// A link is composed only from a value this check admits, so the two must
// agree: the console must refuse exactly what the read model would withhold.
func TestSafeRepoIdentityMirrorsReadAPI(t *testing.T) {
	cases := []string{
		"owner/name",
		"misospace/courier",
		"a.b/c.d",
		"o-1/n-2",
		"",
		"owner",
		"owner/",
		"/name",
		"a/b/c",
		"./name",
		"../name",
		"owner/.",
		"owner/..",
		"./.",
		"../..",
		"owner /name",
		"owner/ name",
		"owner/name?x=1",
		"owner/name#frag",
		"owner/name/",
		strings.Repeat("a", 100) + "/" + strings.Repeat("b", 100),
		strings.Repeat("a", 101) + "/b",
	}
	for _, repo := range cases {
		if got, want := safeRepoIdentity(repo), readapi.SafeRepoIdentity(repo); got != want {
			t.Errorf("safeRepoIdentity(%q) = %q, want readapi.SafeRepoIdentity %q", repo, got, want)
		}
	}
}

func TestNewForgeLinksValidation(t *testing.T) {
	valid := []struct {
		in, base string
	}{
		{"", ""},
		{"https://github.com", "https://github.com"},
		{"https://github.com/", "https://github.com"},
		{"http://forge.internal", "http://forge.internal"},
	}
	for _, tc := range valid {
		links, err := newForgeLinks(tc.in)
		if err != nil {
			t.Fatalf("newForgeLinks(%q) error: %v", tc.in, err)
		}
		if links.base != tc.base {
			t.Errorf("newForgeLinks(%q).base = %q, want %q", tc.in, links.base, tc.base)
		}
	}
	invalid := []string{
		"ftp://github.com",
		"github.com/owner",
		"https://github.com/some/path",
		"https://github.com?q=1",
		"https://github.com#frag",
		"https://user:pw@github.com",
		"//github.com",
		"://bad",
	}
	for _, raw := range invalid {
		if _, err := newForgeLinks(raw); err == nil {
			t.Errorf("newForgeLinks(%q) accepted an unsafe forge origin", raw)
		}
	}
}

// TestNewServerRejectsInvalidForgeURL pins that an unsafe forge origin is a
// construction error, never a runtime surprise that composes bad links.
func TestNewServerRejectsInvalidForgeURL(t *testing.T) {
	secrets := newTestSecrets(t)
	for _, bad := range []string{"ftp://github.com", "https://github.com/path", "https://user@github.com"} {
		if _, err := NewServer(Config{
			Mode:           AuthModeToken,
			SessionKey:     []byte(secrets.sessionKey),
			OperatorTokens: [][]byte{[]byte(secrets.token)},
			ForgeBaseURL:   bad,
		}); err == nil {
			t.Errorf("NewServer accepted forge base URL %q", bad)
		}
	}
	// The default (empty) is valid and disables links.
	if _, err := NewServer(Config{
		Mode:           AuthModeToken,
		SessionKey:     []byte(secrets.sessionKey),
		OperatorTokens: [][]byte{[]byte(secrets.token)},
	}); err != nil {
		t.Fatalf("NewServer rejected the empty forge base URL: %v", err)
	}
}

func TestForgeLinksComposeOnlySafeURLs(t *testing.T) {
	disabled := &forgeLinks{}
	var nilLinks *forgeLinks
	safe := &forgeLinks{base: "https://github.com"}
	type call struct {
		repo   string
		number int
		want   string
	}
	for _, c := range []call{
		{"misospace/courier", 815, "https://github.com/misospace/courier/issues/815"},
		{"misospace/courier", 0, ""},
		{"misospace/courier", -3, ""},
		{"../evil", 1, ""},
		{"", 1, ""},
		{"misospace/courier/", 1, ""},
	} {
		if got := safe.issueURL(c.repo, c.number); got != c.want {
			t.Errorf("issueURL(%q,%d) = %q, want %q", c.repo, c.number, got, c.want)
		}
		if c.number > 0 && c.repo == "misospace/courier" {
			if got := safe.pullURL(c.repo, c.number); got != "https://github.com/misospace/courier/pull/815" {
				t.Errorf("pullURL(%q,%d) = %q, want the pull path on the configured origin", c.repo, c.number, got)
			}
		} else if got := safe.pullURL(c.repo, c.number); got != "" {
			t.Errorf("pullURL(%q,%d) = %q, want empty", c.repo, c.number, got)
		}
	}
	// A configured-but-empty base and the nil receiver compose nothing.
	for _, links := range []*forgeLinks{disabled, nilLinks} {
		if got := links.issueURL("misospace/courier", 1); got != "" {
			t.Errorf("links = %+v composed %q, want empty", links, got)
		}
	}
}
