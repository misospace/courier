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
// global posture (#1180), for every repository under one exact owner scope on
// one exact forge registration. Trust is an operator decision made at
// deployment configuration time; the code never hardcodes a login, never
// infers trust from review or comment text, and never trusts an account the
// policy does not list. The human-association default is unchanged — the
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
	// global carries the deployment's opt-in global posture (#1180): the
	// reviewer logins trusted for no-change review settlement across every
	// repository under one exact owner scope on one exact forge
	// registration. Nil carries no global posture.
	global *globalTrust
}

// globalTrust is the #1180 owner-scoped global posture: the logins trusted
// for no-change review settlement in every repository the forge reports under
// exactly owner, reached only through the one forge registration the operator
// binds the posture to. A forge login names one account per endpoint: the
// same login on a second endpoint is a different account, so the posture is
// scoped to the registration the configured reviewer identity is authenticated
// on and never reaches a repository that registration does not serve. The
// owner is one exact identity — never a pattern or a suffix — so a lookalike
// owner or an unrelated organization keeps the human-only default.
type globalTrust struct {
	// owner is the lowercased exact repository owner (organization or user)
	// the global trust is scoped to.
	owner string
	// logins carries the lowercased trusted logins for that owner.
	logins map[string]struct{}
	// registration is the exact forge registration key whose endpoint the
	// trusted reviewer identity is authenticated on, byte-equal to the
	// registry's own key. An empty value never matches: the posture fails
	// closed rather than reaching a repository through a registration the
	// operator did not bind it to.
	registration string
}

// NewTrustedReviewerPolicy builds the policy from the deployment's
// --trusted-reviewer specifications, each shaped "owner/repo=login": exactly
// one repository identity of the form owner/name and exactly one forge login.
// Specifications are matched case-insensitively; duplicate listings collapse.
// An empty specification carries no reviewer and is ignored; a list of only
// empty specifications yields a nil policy — trust disabled, the human-only
// default. A malformed specification is an error: a trust policy fails closed
// at startup rather than half-apply. The owner, repository name, and login
// must each be one exact forge identity; a value carrying any other character
// can never match a real identity, so it is rejected instead of accepted as a
// listing no approval can ever settle.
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
		if !isForgeIdentity(owner) || !isForgeIdentity(name) {
			return nil, fmt.Errorf("trusted reviewer %q: repository %q is not an exact owner/name identity", spec, repoPart)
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

// WithGlobalTrust returns a copy of the policy whose global posture (#1180)
// trusts the given login across every repository under exactly owner and
// served by exactly registration: the deployment's opt-in posture that its
// configured reviewer identity stands in for review authority across one exact
// organization or user on one exact forge, not only where a --trusted-reviewer
// specification names a repository. The registration names the forge the
// reviewer identity is authenticated on, so an account carrying the same login
// on a different endpoint — a different account — never settles through this
// posture. It takes exactly one owner, one login, and one registration and
// replaces any global trust the receiver already carries. All three must be
// one exact identity, validated with the same rules as a specification (the
// registration with the registry's own key rules). A malformed value is an
// error — the policy fails closed at startup rather than half-apply. A nil
// receiver — no --trusted-reviewer specifications — yields a policy carrying
// only the global trust.
func (p *TrustedReviewerPolicy) WithGlobalTrust(owner, login, registration string) (*TrustedReviewerPolicy, error) {
	normalizedOwner, err := normalizeTrustedOwner(owner)
	if err != nil {
		return nil, fmt.Errorf("global trusted reviewer: %w", err)
	}
	normalizedLogin, err := normalizeTrustedLogin(login)
	if err != nil {
		return nil, fmt.Errorf("global trusted reviewer: %w", err)
	}
	normalizedRegistration, err := normalizeTrustedRegistration(registration)
	if err != nil {
		return nil, fmt.Errorf("global trusted reviewer: %w", err)
	}
	global := &globalTrust{
		owner:        strings.ToLower(normalizedOwner),
		logins:       map[string]struct{}{strings.ToLower(normalizedLogin): {}},
		registration: normalizedRegistration,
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

// normalizeTrustedOwner validates the owner that scopes the global trust
// (#1180): it must be one exact forge owner identity. A value carrying any
// character outside the shared identity vocabulary, such as a pattern
// metacharacter or an embedded newline, can never match a real owner, so it
// is rejected at startup instead of being accepted as a scope whose intended
// approvals cannot settle.
func normalizeTrustedOwner(owner string) (string, error) {
	owner = strings.TrimSpace(owner)
	if owner == "" {
		return "", fmt.Errorf("empty owner")
	}
	if !isForgeIdentity(owner) {
		return "", fmt.Errorf("owner %q is not one exact forge owner identity", owner)
	}
	return owner, nil
}

// normalizeTrustedLogin validates one forge login for the policy: it must be
// one exact forge login identity. A GitHub App bot login carries the literal
// "[bot]" suffix the policy already accepts, so that suffix is the one
// bracketed form a login may take.
func normalizeTrustedLogin(login string) (string, error) {
	login = strings.TrimSpace(login)
	if login == "" {
		return "", fmt.Errorf("empty login")
	}
	base := strings.TrimSuffix(login, "[bot]")
	if base == "" || !isForgeIdentity(base) {
		return "", fmt.Errorf("login %q is not one exact forge login identity", login)
	}
	return login, nil
}

// normalizeTrustedRegistration validates the registration that scopes the
// global trust (#1180): it must be one forge registration key, following the
// registry's own name rules — non-empty, no surrounding whitespace, no control
// characters — so it can name the registration serving the reviewer's forge.
// The comparison against the serving registration stays byte-exact: registry
// keys are byte-exact, and two registrations differing only in case can
// coexist.
func normalizeTrustedRegistration(registration string) (string, error) {
	if registration != strings.TrimSpace(registration) || registration == "" {
		return "", fmt.Errorf("empty or padded registration")
	}
	if strings.ContainsAny(registration, "\x00\r\n") {
		return "", fmt.Errorf("registration %q contains control characters", registration)
	}
	return registration, nil
}

// isForgeIdentity reports whether value is one exact forge identity, an
// owner, a repository name, or a login: non-empty and built only from the
// ASCII letters, digits, '-', '_', and '.' those identities share across
// forges. Any other character makes the value unable to match a real
// identity, so the policy rejects it at startup rather than accepting a
// listing that can never match.
func isForgeIdentity(value string) bool {
	if value == "" {
		return false
	}
	for _, r := range value {
		if !isForgeIdentityChar(r) {
			return false
		}
	}
	return true
}

// isForgeIdentityChar reports whether r may appear in a forge identity.
func isForgeIdentityChar(r rune) bool {
	return r >= 'a' && r <= 'z' ||
		r >= 'A' && r <= 'Z' ||
		r >= '0' && r <= '9' ||
		r == '-' || r == '_' || r == '.'
}

// Trusts reports whether the policy lists login as a trusted reviewer for
// repo, read from the forge registration named registration: either under the
// repository's own listings or, when the deployment carries the global posture
// (#1180), under the policy's global trust — which reaches a repository only
// when the repository's owner is exactly the scoped owner and the registration
// serving the read is exactly the bound registration, so a lookalike owner, an
// unrelated organization, or a same-login account on another endpoint keeps the
// default. The repository-scoped listings are keyed by the repository identity
// the registry routes to one registration, so they need no registration
// argument. Repository and login are matched case-insensitively: forge
// identities and repository names are case-insensitive, and a policy entry is
// an exact identity, never a pattern or a suffix. The registration binding is
// compared byte-exactly, the registry's own key semantics.
func (p *TrustedReviewerPolicy) Trusts(repo, login, registration string) bool {
	if p == nil {
		return false
	}
	repo = strings.TrimSpace(repo)
	login = strings.TrimSpace(login)
	if repo == "" || login == "" {
		return false
	}
	if p.global != nil {
		if _, ok := p.global.logins[strings.ToLower(login)]; ok {
			if owner, _, valid := cutRepository(repo); valid && strings.EqualFold(owner, p.global.owner) && registration == p.global.registration {
				return true
			}
		}
	}
	logins, ok := p.trusted[strings.ToLower(repo)]
	if !ok {
		return false
	}
	_, trusted := logins[strings.ToLower(login)]
	return trusted
}

// Configured reports whether the policy carries an explicit trust posture for
// repo, read from the forge registration named registration: a configured
// repository has one the operator can be told about, while an unlisted
// repository keeps the human-only default and is never described as trusted or
// untrusted by policy. The global posture (#1180) configures every repository
// under its exact owner scope only when the registration serving the read is
// the bound registration.
func (p *TrustedReviewerPolicy) Configured(repo, registration string) bool {
	if p == nil {
		return false
	}
	repo = strings.TrimSpace(repo)
	if repo == "" {
		return false
	}
	if p.global != nil {
		if owner, _, valid := cutRepository(repo); valid && strings.EqualFold(owner, p.global.owner) && registration == p.global.registration {
			return true
		}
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
