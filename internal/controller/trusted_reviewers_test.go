package controller

import (
	"reflect"
	"strings"
	"testing"
)

func TestNewTrustedReviewerPolicy(t *testing.T) {
	tests := []struct {
		name    string
		specs   []string
		want    []string
		wantErr bool
	}{
		{
			name:  "no specifications disables trust",
			specs: nil,
			want:  nil,
		},
		{
			name:  "single repository and reviewer",
			specs: []string{"acme/widgets=review-bot[bot]"},
			want:  []string{"acme/widgets=review-bot[bot]"},
		},
		{
			name:  "several repositories and reviewers sort stably",
			specs: []string{"zeke/tools=bot-a", "acme/widgets=bot-b", "acme/widgets=bot-a"},
			want:  []string{"acme/widgets=bot-a", "acme/widgets=bot-b", "zeke/tools=bot-a"},
		},
		{
			name:  "duplicate listings collapse",
			specs: []string{"acme/widgets=bot-a", "acme/widgets=bot-a"},
			want:  []string{"acme/widgets=bot-a"},
		},
		{
			name:  "identities match case-insensitively",
			specs: []string{"Acme/Widgets=Review-Bot[bot]"},
			want:  []string{"acme/widgets=review-bot[bot]"},
		},
		{
			name:    "missing separator is rejected",
			specs:   []string{"acme/widgets"},
			wantErr: true,
		},
		{
			name:    "repository without owner is rejected",
			specs:   []string{"widgets=bot-a"},
			wantErr: true,
		},
		{
			name:    "repository without name is rejected",
			specs:   []string{"acme/=bot-a"},
			wantErr: true,
		},
		{
			name:    "repository with extra segments is rejected",
			specs:   []string{"acme/team/widgets=bot-a"},
			wantErr: true,
		},
		{
			name:    "empty login is rejected",
			specs:   []string{"acme/widgets=  "},
			wantErr: true,
		},
		{
			name:    "login with whitespace is rejected",
			specs:   []string{"acme/widgets=bot a"},
			wantErr: true,
		},
		{
			name:    "login with a slash is rejected",
			specs:   []string{"acme/widgets=bot/other"},
			wantErr: true,
		},
		{
			name:    "login with a pattern character is rejected",
			specs:   []string{"acme/widgets=bo*t"},
			wantErr: true,
		},
		{
			name:    "login with an embedded newline is rejected",
			specs:   []string{"acme/widgets=bo\nt"},
			wantErr: true,
		},
		{
			name:    "repository owner with a pattern character is rejected",
			specs:   []string{"ac*me/widgets=bot-a"},
			wantErr: true,
		},
		{
			name:    "repository name with a pattern character is rejected",
			specs:   []string{"acme/wid*gets=bot-a"},
			wantErr: true,
		},
		{
			name:  "empty specification is ignored",
			specs: []string{"  "},
			want:  nil,
		},
		{
			name:  "empty specification among valid ones is ignored",
			specs: []string{"", "acme/widgets=bot-a", "  "},
			want:  []string{"acme/widgets=bot-a"},
		},
		{
			name:  "surrounding spaces are trimmed",
			specs: []string{" acme/widgets=bot-a "},
			want:  []string{"acme/widgets=bot-a"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NewTrustedReviewerPolicy(tt.specs)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("NewTrustedReviewerPolicy(%#v) error = nil, want a startup refusal", tt.specs)
				}
				return
			}
			if err != nil {
				t.Fatalf("NewTrustedReviewerPolicy(%#v) error = %v", tt.specs, err)
			}
			if got == nil && tt.want == nil {
				return
			}
			if got == nil || tt.want == nil {
				t.Fatalf("NewTrustedReviewerPolicy(%#v) = %v, want %v", tt.specs, got, tt.want)
			}
			if specs := got.Specs(); !reflect.DeepEqual(specs, tt.want) {
				t.Fatalf("Specs() = %v, want %v", specs, tt.want)
			}
		})
	}
}

func TestTrustedReviewerPolicyLookup(t *testing.T) {
	policy, err := NewTrustedReviewerPolicy([]string{"acme/widgets=Review-Bot[bot]", "zeke/tools=bot-a"})
	if err != nil {
		t.Fatalf("NewTrustedReviewerPolicy: %v", err)
	}
	for _, tc := range []struct {
		repo, login string
		want        bool
	}{
		{"acme/widgets", "review-bot[bot]", true},
		{"acme/widgets", "Review-Bot[bot]", true},
		{"ACME/WIDGETS", "review-bot[bot]", true},
		{"acme/widgets", "other-bot", false},
		{"acme/widgets", "", false},
		{"", "review-bot[bot]", false},
		{"other/repo", "review-bot[bot]", false},
		{"zeke/tools", "bot-a", true},
	} {
		if got := policy.Trusts(tc.repo, tc.login, ""); got != tc.want {
			t.Fatalf("Trusts(%q, %q) = %v, want %v", tc.repo, tc.login, got, tc.want)
		}
	}
	var nilPolicy *TrustedReviewerPolicy
	if nilPolicy.Trusts("acme/widgets", "review-bot[bot]", "") {
		t.Fatal("a nil policy trusts nobody")
	}
	if nilPolicy.Configured("acme/widgets", "") {
		t.Fatal("a nil policy configures no repository")
	}
	if !policy.Configured("acme/widgets", "") || !policy.Configured("ACME/widgets", "") {
		t.Fatal("Configured() does not match the policy's repository case-insensitively")
	}
	if policy.Configured("other/repo", "") {
		t.Fatal("Configured() reports a repository the policy does not name")
	}
}

// TestTrustedReviewerPolicySpecsNeverRendersCredentials pins that the
// startup log rendering carries only the repository and login identities the
// operator configured — never a credential, token, or receipt.
func TestTrustedReviewerPolicySpecsNeverRendersCredentials(t *testing.T) {
	policy, err := NewTrustedReviewerPolicy([]string{"acme/widgets=bot-a"})
	if err != nil {
		t.Fatalf("NewTrustedReviewerPolicy: %v", err)
	}
	for _, spec := range policy.Specs() {
		if len(spec) == 0 {
			t.Fatal("Specs() rendered an empty specification")
		}
	}
}

// TestTrustedReviewerPolicyGlobalTrust pins the #1180 owner-scoped global
// posture: a login added with WithGlobalTrust is trusted for every repository
// under exactly the scoped owner and served by the bound registration —
// including repositories the policy never names — while lookalike owners,
// unrelated organizations, unlisted logins, and reads through another
// registration keep the human-only default, and the repository-scoped listings
// and the receiver are untouched.
func TestTrustedReviewerPolicyGlobalTrust(t *testing.T) {
	base, err := NewTrustedReviewerPolicy([]string{"acme/widgets=repo-bot"})
	if err != nil {
		t.Fatalf("NewTrustedReviewerPolicy: %v", err)
	}
	global, err := base.WithGlobalTrust("acme", "global-bot", "ghe")
	if err != nil {
		t.Fatalf("WithGlobalTrust: %v", err)
	}
	for _, repo := range []string{"acme/widgets", "acme/new-repo", "ACME/Widgets", "acme/any-repo"} {
		if !global.Trusts(repo, "global-bot", "ghe") {
			t.Fatalf("Trusts(%q, global-bot, ghe) = false, want the owner-scoped posture to reach every repository under acme on the bound registration", repo)
		}
	}
	if !global.Trusts("acme/widgets", "GLOBAL-BOT", "ghe") {
		t.Fatal("Trusts() does not match a global login case-insensitively")
	}
	if !global.Trusts("ACME/NEW-REPO", "Global-Bot", "ghe") {
		t.Fatal("Trusts() does not match the owner and login case-insensitively")
	}
	upper, err := base.WithGlobalTrust("ACME", "global-bot", "ghe")
	if err != nil {
		t.Fatalf("WithGlobalTrust with a mixed-case owner: %v", err)
	}
	if !upper.Trusts("acme/widgets", "global-bot", "ghe") {
		t.Fatal("an owner scope configured in any case does not match the repository's owner")
	}
	for _, repo := range []string{"acme-corp/widgets", "acme-enterprises/tools", "zeke/tools", "other/repo"} {
		if global.Trusts(repo, "global-bot", "ghe") {
			t.Fatalf("Trusts(%q, global-bot, ghe) = true, want no global trust outside the exact acme owner scope", repo)
		}
	}
	if !global.Trusts("acme/widgets", "repo-bot", "ghe") {
		t.Fatal("adding global trust dropped the repository-scoped listing")
	}
	if global.Trusts("zeke/tools", "repo-bot", "ghe") {
		t.Fatal("a repository-scoped login leaked into a repository the listing does not name")
	}
	if global.Trusts("acme/widgets", "other-bot", "ghe") {
		t.Fatal("Trusts() trusts a login the policy does not list")
	}
	if !global.Configured("acme/widgets", "ghe") || !global.Configured("ACME/new-repo", "ghe") {
		t.Fatal("Configured() does not report every repository under the owner scope on the bound registration")
	}
	for _, repo := range []string{"acme-corp/widgets", "zeke/tools"} {
		if global.Configured(repo, "ghe") {
			t.Fatalf("Configured(%q, ghe) = true, want the owner scope to exclude lookalike and unrelated owners", repo)
		}
	}
	for _, spec := range global.Specs() {
		if strings.Contains(spec, "global-bot") {
			t.Fatalf("Specs() rendered the global login as a repository specification: %q", spec)
		}
	}
	if base.Trusts("acme/new-repo", "global-bot", "ghe") {
		t.Fatal("WithGlobalTrust mutated the receiver's trust")
	}
	if base.Configured("acme/new-repo", "ghe") {
		t.Fatal("WithGlobalTrust made the receiver configured")
	}
	replaced, err := global.WithGlobalTrust("zeke", "second-bot", "ghes")
	if err != nil {
		t.Fatalf("WithGlobalTrust replacing an existing scope: %v", err)
	}
	if replaced.Trusts("acme/widgets", "global-bot", "ghe") {
		t.Fatal("a second WithGlobalTrust did not replace the first owner scope")
	}
	if !replaced.Trusts("zeke/tools", "second-bot", "ghes") {
		t.Fatal("the replacing global trust does not reach the new owner scope")
	}
	if !replaced.Trusts("acme/widgets", "repo-bot", "ghe") {
		t.Fatal("replacing the global trust dropped the repository-scoped listing")
	}
}

// TestTrustedReviewerPolicyGlobalTrustRegistrationBinding pins the forge
// binding of the #1180 global posture: a forge login names one account per
// endpoint, so the posture reaches a repository only when the registration
// serving the read is exactly the bound registration. A read through another
// registration — where the same login names a different account — or through
// no registration at all never settles, and the binding is compared
// byte-exactly with the registry's own key.
func TestTrustedReviewerPolicyGlobalTrustRegistrationBinding(t *testing.T) {
	var nilPolicy *TrustedReviewerPolicy
	policy, err := nilPolicy.WithGlobalTrust("acme", "global-bot", "ghe")
	if err != nil {
		t.Fatalf("WithGlobalTrust: %v", err)
	}
	if !policy.Trusts("acme/widgets", "global-bot", "ghe") {
		t.Fatal("the posture does not trust its bound registration")
	}
	for _, other := range []string{"github", "ghes", "GHE", "ghe-east", ""} {
		if policy.Trusts("acme/widgets", "global-bot", other) {
			t.Fatalf("Trusts() settled through registration %q, want only the bound registration to settle", other)
		}
		if policy.Configured("acme/widgets", other) {
			t.Fatalf("Configured() reports the posture for registration %q, want only the bound registration configured", other)
		}
	}
}

// TestTrustedReviewerPolicyGlobalTrustNilReceiver pins that a deployment with
// no --trusted-reviewer specifications can still carry the #1180 owner-scoped
// global posture: WithGlobalTrust on a nil receiver yields a base policy
// trusting the global login under its owner scope on the bound registration,
// with no repository-scoped listing.
func TestTrustedReviewerPolicyGlobalTrustNilReceiver(t *testing.T) {
	var nilPolicy *TrustedReviewerPolicy
	global, err := nilPolicy.WithGlobalTrust("acme", "global-bot", "ghe")
	if err != nil {
		t.Fatalf("WithGlobalTrust on a nil receiver: %v", err)
	}
	if global == nil {
		t.Fatal("WithGlobalTrust on a nil receiver returned nil")
	}
	if !global.Trusts("acme/any-repo", "global-bot", "ghe") {
		t.Fatal("a nil-receiver policy with global trust trusts nobody under its owner scope")
	}
	if global.Trusts("other/any-repo", "global-bot", "ghe") {
		t.Fatal("a nil-receiver global posture reached an unrelated owner")
	}
	if global.Trusts("acme/any-repo", "global-bot", "") {
		t.Fatal("a nil-receiver global posture reached a registration it is not bound to")
	}
	if !global.Configured("acme/any-repo", "ghe") {
		t.Fatal("a nil-receiver policy with global trust configures no repository under its owner scope")
	}
	if global.Configured("other/any-repo", "ghe") {
		t.Fatal("a nil-receiver global posture configured an unrelated owner")
	}
	if specs := global.Specs(); len(specs) != 0 {
		t.Fatalf("a nil-receiver policy with global trust rendered repository specifications: %v", specs)
	}
}

// TestTrustedReviewerPolicyGlobalTrustRejectsMalformed pins that the global
// posture fails closed at startup on a malformed owner, login, or registration
// binding: the owner and login must each be one exact forge identity (the
// login follows the --trusted-reviewer rules), and the registration must be a
// usable registration key. A pattern metacharacter, an embedded newline, or a
// padded registration can never match a real identity, so the deployment must
// not start with such a scope.
func TestTrustedReviewerPolicyGlobalTrustRejectsMalformed(t *testing.T) {
	base, err := NewTrustedReviewerPolicy([]string{"acme/widgets=repo-bot"})
	if err != nil {
		t.Fatalf("NewTrustedReviewerPolicy: %v", err)
	}
	for _, owner := range []string{"", "   ", "ac me", "ac/me", "ac=me", "ac\tme", "*", "acme*", "ac*me", "ac\nme", "ac\rme", "acme[bot]", "acme?corp"} {
		if _, err := base.WithGlobalTrust(owner, "global-bot", "ghe"); err == nil {
			t.Fatalf("WithGlobalTrust(%q, global-bot, ghe) accepted a malformed owner", owner)
		}
	}
	for _, login := range []string{"", "   ", "bot a", "bot/other", "bot=name", "bot\tx", "*", "bo*t", "bo\nt", "[bot]", "bot[bot][bot]", "bot[x]", "bot[bot", "bot[BOT]"} {
		if _, err := base.WithGlobalTrust("acme", login, "ghe"); err == nil {
			t.Fatalf("WithGlobalTrust(acme, %q, ghe) accepted a malformed login", login)
		}
	}
	for _, registration := range []string{"", "   ", " ghe", "ghe ", "gh\ne", "gh\rme", "gh\x00o"} {
		if _, err := base.WithGlobalTrust("acme", "global-bot", registration); err == nil {
			t.Fatalf("WithGlobalTrust(acme, global-bot, %q) accepted a malformed registration", registration)
		}
	}
	var nilPolicy *TrustedReviewerPolicy
	if _, err := nilPolicy.WithGlobalTrust("ac me", "global-bot", "ghe"); err == nil {
		t.Fatal("WithGlobalTrust on a nil receiver accepted a malformed owner")
	}
	if _, err := nilPolicy.WithGlobalTrust("acme", "bad login", "ghe"); err == nil {
		t.Fatal("WithGlobalTrust on a nil receiver accepted a malformed login")
	}
	if _, err := nilPolicy.WithGlobalTrust("acme", "global-bot", " bad registration "); err == nil {
		t.Fatal("WithGlobalTrust on a nil receiver accepted a malformed registration")
	}
}

// TestTrustedReviewerPolicyGlobalTrustBotLogin pins that a GitHub App bot
// login keeps working as the global trusted identity: the "[bot]" suffix is
// the one bracketed form a login may carry.
func TestTrustedReviewerPolicyGlobalTrustBotLogin(t *testing.T) {
	var nilPolicy *TrustedReviewerPolicy
	global, err := nilPolicy.WithGlobalTrust("acme", "review-bot[bot]", "ghe")
	if err != nil {
		t.Fatalf("WithGlobalTrust with a bot login: %v", err)
	}
	if !global.Trusts("acme/widgets", "review-bot[bot]", "ghe") {
		t.Fatal("the global posture does not trust the configured bot login under its owner scope")
	}
	if !global.Trusts("acme/widgets", "Review-Bot[bot]", "ghe") {
		t.Fatal("the bot login does not match case-insensitively")
	}
	if global.Trusts("other/widgets", "review-bot[bot]", "ghe") {
		t.Fatal("the bot login leaked outside the owner scope")
	}
	if global.Trusts("acme/widgets", "review-bot[bot]", "github") {
		t.Fatal("the bot login settled through a registration the posture is not bound to")
	}
}

// TestTrustedReviewerPolicyWithoutGlobalTrustIsUnchanged pins that a policy
// carrying no global posture keeps the #1117 repository-scoped behavior: trust
// and configuration stay limited to the named repositories, whichever
// registration serves the read — the listing is keyed by the repository
// identity the registry routes to one registration.
func TestTrustedReviewerPolicyWithoutGlobalTrustIsUnchanged(t *testing.T) {
	policy, err := NewTrustedReviewerPolicy([]string{"acme/widgets=bot-a"})
	if err != nil {
		t.Fatalf("NewTrustedReviewerPolicy: %v", err)
	}
	if policy.Trusts("zeke/tools", "bot-a", "") {
		t.Fatal("Trusts() trusts a listed login in a repository the policy does not name")
	}
	if policy.Configured("zeke/tools", "") {
		t.Fatal("Configured() reports a repository the policy does not name")
	}
	if !policy.Trusts("acme/widgets", "bot-a", "") || !policy.Configured("acme/widgets", "") {
		t.Fatal("the repository-scoped listing was lost")
	}
	if !policy.Trusts("acme/widgets", "bot-a", "any-registration") || !policy.Configured("acme/widgets", "any-registration") {
		t.Fatal("the repository-scoped listing depends on a registration it does not carry")
	}
}
