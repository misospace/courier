package controller

import (
	"fmt"
	"sort"
	"strings"
)

// TrustedReviewerPolicy is the deployment's opt-in trust policy for no-change
// review settlement (#1117): the forge login identities whose current-head
// approvals may settle a declared no-change fix-pr attempt, either for exactly
// the repositories a specification names or, under the deployment's opt-in
// global posture (#1180), for every repository. Trust is an operator decision
// made at deployment configuration time; the code never hardcodes a login,
// never infers trust from review or comment text, and never trusts an account
// the policy does not list. The human-association default is unchanged — the
// policy only adds identities that may stand in for review authority, only
// where it lists them, and only where the approval is head-correlated,
// independent of the pull request's author, and unchallenged by newer
// feedback.
type TrustedReviewerPolicy struct {
	// trusted maps the lowercased "owner/repo" identity to the set of
	// lowercased trusted logins for that repository. Every repository the
	// policy names carries at least one reviewer: a specification without a
	// login is malformed and fails closed at startup.
	trusted map[string]map[string]struct{}
	// global carries the lowercased logins the deployment trusts across
	// every repository (#1180): the opt-in posture that names the
	// deployment's own reviewer identity as trusted everywhere, not only
	// where a specification names a repository.
	global map[string]struct{}
}

// NewTrustedReviewerPolicy builds the policy from the deployment's
// --trusted-reviewer specifications, each shaped "owner/repo=login": exactly
// one repository identity of the form owner/name and exactly one forge login.
// Specifications are matched case-insensitively; duplicate listings collapse.
// An empty specification carries no reviewer and is ignored; a list of only
// empty specifications yields a nil policy — trust disabled, the human-only
// default. A malformed specification is an error: a trust policy fails closed
// at startup rather than half-apply.
func NewTrustedReviewerPolicy(specs []string) (*TrustedReviewerPolicy, error) {
	trimmed := make([]string, 0, len(specs))
	for _, spec := range specs {
		spec = strings.TrimSpace(spec)
		if spec == "" {
			continue
		}
		trimmed = append(trimmed, spec)
	}
	if len(trimmed) == 0 {
		return nil, nil
	}
	policy := &TrustedReviewerPolicy{trusted: map[string]map[string]struct{}{}}
	for _, spec := range trimmed {
		repoPart, loginPart, found := strings.Cut(spec, "=")
		if !found {
			return nil, fmt.Errorf("trusted reviewer %q: want owner/repo=login", spec)
		}
		owner, name, valid := cutRepository(repoPart)
		if !valid {
			return nil, fmt.Errorf("trusted reviewer %q: repository %q is not owner/name", spec, repoPart)
		}
		loginPart, err := normalizeTrustedLogin(loginPart)
		if err != nil {
			return nil, fmt.Errorf("trusted reviewer %q: %w", spec, err)
		}
		repo := strings.ToLower(owner + "/" + name)
		logins, ok := policy.trusted[repo]
		if !ok {
			logins = map[string]struct{}{}
			policy.trusted[repo] = logins
		}
		logins[strings.ToLower(loginPart)] = struct{}{}
	}
	return policy, nil
}

// WithGlobalTrust returns a copy of the policy that additionally trusts the
// given logins across every repository (#1180): the deployment's opt-in
// posture that its configured reviewer identity stands in for review authority
// everywhere, not only where a --trusted-reviewer specification names a
// repository. Logins are validated with the same rules as a specification
// login; a malformed login is an error — the policy fails closed at startup
// rather than half-apply. A nil receiver — no --trusted-reviewer
// specifications — yields a policy carrying only the global trust. Any global
// trust the receiver already carries is kept.
func (p *TrustedReviewerPolicy) WithGlobalTrust(logins ...string) (*TrustedReviewerPolicy, error) {
	if len(logins) == 0 {
		return p, nil
	}
	global := make(map[string]struct{}, len(logins))
	if p != nil {
		for login := range p.global {
			global[login] = struct{}{}
		}
	}
	for _, login := range logins {
		normalized, err := normalizeTrustedLogin(login)
		if err != nil {
			return nil, fmt.Errorf("global trusted reviewer: %w", err)
		}
		global[strings.ToLower(normalized)] = struct{}{}
	}
	extended := &TrustedReviewerPolicy{global: global}
	if p != nil {
		extended.trusted = make(map[string]map[string]struct{}, len(p.trusted))
		for repo, logins := range p.trusted {
			copied := make(map[string]struct{}, len(logins))
			for login := range logins {
				copied[login] = struct{}{}
			}
			extended.trusted[repo] = copied
		}
	}
	return extended, nil
}

// normalizeTrustedLogin validates one forge login for the policy: it must be
// non-empty and carry no whitespace, '=', or '/', because a listed login is
// an exact identity, never a pattern or a repository path.
func normalizeTrustedLogin(login string) (string, error) {
	login = strings.TrimSpace(login)
	if login == "" {
		return "", fmt.Errorf("empty login")
	}
	if strings.ContainsAny(login, "= /\t") {
		return "", fmt.Errorf("login %q contains whitespace, '=', or '/'", login)
	}
	return login, nil
}

// Trusts reports whether the policy lists login as a trusted reviewer for
// repo: either under the repository's own listings or, when the deployment
// carries the global posture (#1180), under the policy's global trust that
// applies to every repository. Repository and login are matched
// case-insensitively: forge identities and repository names are
// case-insensitive, and a policy entry is an exact identity, never a pattern
// or a suffix.
func (p *TrustedReviewerPolicy) Trusts(repo, login string) bool {
	if p == nil {
		return false
	}
	repo = strings.TrimSpace(repo)
	login = strings.TrimSpace(login)
	if repo == "" || login == "" {
		return false
	}
	if _, ok := p.global[strings.ToLower(login)]; ok {
		return true
	}
	logins, ok := p.trusted[strings.ToLower(repo)]
	if !ok {
		return false
	}
	_, trusted := logins[strings.ToLower(login)]
	return trusted
}

// Configured reports whether the policy carries an explicit trust posture for
// repo: a configured repository has one the operator can be told about, while
// an unlisted repository keeps the human-only default and is never described
// as trusted or untrusted by policy. The global posture (#1180) configures
// every repository: the deployment has declared an explicit trust stance
// everywhere.
func (p *TrustedReviewerPolicy) Configured(repo string) bool {
	if p == nil {
		return false
	}
	repo = strings.TrimSpace(repo)
	if repo == "" {
		return false
	}
	if len(p.global) > 0 {
		return true
	}
	_, ok := p.trusted[strings.ToLower(repo)]
	return ok
}

// Specs renders the policy's repository-scoped listings back as sorted
// "owner/repo=login" specifications for startup logging and tests. Global
// trust (#1180) is not repository-scoped and is never rendered here. It never
// renders a credential or receipt.
func (p *TrustedReviewerPolicy) Specs() []string {
	if p == nil {
		return nil
	}
	specs := make([]string, 0, len(p.trusted))
	for repo, logins := range p.trusted {
		owner, name, _ := cutRepository(repo)
		for login := range logins {
			specs = append(specs, owner+"/"+name+"="+login)
		}
	}
	sort.Strings(specs)
	return specs
}

// cutRepository splits an "owner/name" repository identity into its two
// non-empty parts. It is the one repository shape the forge vocabulary and
// the policy share; anything else is not a repository identity.
func cutRepository(repository string) (owner, name string, valid bool) {
	owner, name, found := strings.Cut(strings.TrimSpace(repository), "/")
	if !found || owner == "" || name == "" || strings.Contains(name, "/") {
		return "", "", false
	}
	return owner, name, true
}
