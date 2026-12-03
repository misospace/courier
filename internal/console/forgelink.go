package console

import (
	"errors"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

// The read API deliberately projects no forge URL: it has nothing to trust
// about which host serves a repository. Composing an outbound issue or
// pull-request link is therefore the consumer's job, and this file is where
// the console owns it. A link is composed only from a configured forge origin
// that passed newForgeLinks, a repository that passes safeRepoIdentity, and a
// positive number — nothing else can reach an href. Without a configured
// forge origin the console keeps rendering plain numbers, the pre-#885
// behavior, so a console that never learns its host leaks nothing.

// repoIdentityPattern is the console's single forge "owner/name" link-safety
// bound, shared by the run explorer's issue/PR links and the contribution
// page's repository links. It mirrors readapi.SafeRepoIdentity, pinned by
// TestSafeRepoIdentityMirrorsReadAPI. The CRD's own pattern admits dot
// segments, and admission accepts a looser shape
// (internal/source/adhoc's repoPattern), so only this shape is ever embedded
// in a composed link; anything else stays plain text.
var repoIdentityPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,100}/[A-Za-z0-9._-]{1,100}$`)

// safeRepoIdentity returns repo when it is an unambiguous "owner/name"
// identity, and "" otherwise. Empty or dot segments are refused: a dot-only
// segment would let a projected value collapse onto another path in a
// browser.
func safeRepoIdentity(repo string) string {
	if !repoIdentityPattern.MatchString(repo) {
		return ""
	}
	owner, name, _ := strings.Cut(repo, "/")
	if owner == "." || owner == ".." || name == "." || name == ".." {
		return ""
	}
	return repo
}

// forgeLinks composes outbound issue and pull-request URLs. A nil *forgeLinks,
// or one built with an empty base, composes nothing: every method returns "",
// and the caller renders text instead of a link.
type forgeLinks struct {
	base string // validated origin without trailing slash; empty disables links
}

// newForgeLinks validates the configured forge base URL. An empty value
// disables outbound forge links. Otherwise it must be an absolute http(s)
// origin with no userinfo, path, query, or fragment: anything else could turn
// a composed link into a redirect to somewhere other than the forge the
// operator meant, so an invalid base is a construction error, never a runtime
// surprise.
func newForgeLinks(raw string) (*forgeLinks, error) {
	if raw == "" {
		return &forgeLinks{}, nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, errors.New("console: forge base URL is not a valid URL")
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("console: forge base URL must be an http(s) origin with no path, query, fragment, or userinfo")
	}
	if u.Path != "" && u.Path != "/" {
		return nil, errors.New("console: forge base URL must be an http(s) origin with no path, query, fragment, or userinfo")
	}
	return &forgeLinks{base: strings.TrimRight(u.Scheme+"://"+u.Host, "/")}, nil
}

// issueURL composes the safe link to a repository's issue, or "" when no safe
// link exists: no forge origin, a repository outside the strict owner/name
// shape (including one the read API withheld and a backend that drifted), or
// a non-positive number.
func (f *forgeLinks) issueURL(repo string, number int) string {
	return f.repoURL(repo, number, "issues")
}

// pullURL composes the safe link to a repository's pull request, under the
// same conditions as issueURL.
func (f *forgeLinks) pullURL(repo string, number int) string {
	return f.repoURL(repo, number, "pull")
}

func (f *forgeLinks) repoURL(repo string, number int, kind string) string {
	if f == nil || f.base == "" || number <= 0 || safeRepoIdentity(repo) == "" {
		return ""
	}
	return f.base + "/" + repo + "/" + kind + "/" + strconv.Itoa(number)
}
