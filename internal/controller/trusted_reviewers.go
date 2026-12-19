package controller

import (
	"fmt"
	"sort"
	"strings"
)

// TrustedReviewerPolicy is the deployment's opt-in, repository-scoped trust
// policy for no-change review settlement (#1117): the forge login identities
// whose current-head approvals may settle a declared no-change fix-pr attempt
// for exactly the repositories they are listed under. Trust is an operator
// decision made per repository at deployment configuration time; the code
// never hardcodes a login, never infers trust from review or comment text,
// and never trusts an account the policy does not list. The human-association
// default is unchanged — the policy only adds identities that may stand in for
// review authority, only for the repositories it names, and only where the
// approval is head-correlated, independent of the pull request's author, and
// unchallenged by newer feedback.
type TrustedReviewerPolicy struct {
	// trusted maps the lowercased "owner/repo" identity to the set of
	// lowercased trusted logins for that repository. Every repository the
	// policy names carries at least one reviewer: a specification without a
	// login is malformed and fails closed at startup.
	trusted map[string]map[string]struct{}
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
		loginPart = strings.TrimSpace(loginPart)
		if loginPart == "" {
			return nil, fmt.Errorf("trusted reviewer %q: empty login", spec)
		}
		if strings.ContainsAny(loginPart, "= /\t") {
			return nil, fmt.Errorf("trusted reviewer %q: login %q contains whitespace, '=', or '/'", spec, loginPart)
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

// Trusts reports whether the policy lists login as a trusted reviewer for
// repo. Repository and login are matched case-insensitively: forge identities
// and repository names are case-insensitive, and a policy entry is an exact
// identity, never a pattern or a suffix.
func (p *TrustedReviewerPolicy) Trusts(repo, login string) bool {
	if p == nil {
		return false
	}
	repo = strings.TrimSpace(repo)
	login = strings.TrimSpace(login)
	if repo == "" || login == "" {
		return false
	}
	logins, ok := p.trusted[strings.ToLower(repo)]
	if !ok {
		return false
	}
	_, trusted := logins[strings.ToLower(login)]
	return trusted
}

// Configured reports whether the policy names repo at all: a configured
// repository has an explicit trust posture the operator can be told about,
// while an unlisted repository keeps the human-only default and is never
// described as trusted or untrusted by policy.
func (p *TrustedReviewerPolicy) Configured(repo string) bool {
	if p == nil {
		return false
	}
	repo = strings.TrimSpace(repo)
	if repo == "" {
		return false
	}
	_, ok := p.trusted[strings.ToLower(repo)]
	return ok
}

// Specs renders the policy back as sorted "owner/repo=login" specifications
// for startup logging and tests. It never renders a credential or receipt.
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
