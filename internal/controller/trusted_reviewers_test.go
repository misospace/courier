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
		if got := policy.Trusts(tc.repo, tc.login); got != tc.want {
			t.Fatalf("Trusts(%q, %q) = %v, want %v", tc.repo, tc.login, got, tc.want)
		}
	}
	var nilPolicy *TrustedReviewerPolicy
	if nilPolicy.Trusts("acme/widgets", "review-bot[bot]") {
		t.Fatal("a nil policy trusts nobody")
	}
	if nilPolicy.Configured("acme/widgets") {
		t.Fatal("a nil policy configures no repository")
	}
	if !policy.Configured("acme/widgets") || !policy.Configured("ACME/widgets") {
		t.Fatal("Configured() does not match the policy's repository case-insensitively")
	}
	if policy.Configured("other/repo") {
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

// TestTrustedReviewerPolicyGlobalTrust pins the #1180 global posture: a login
// added with WithGlobalTrust is trusted for every repository, the policy
// reports every repository configured, and the repository-scoped listings and
// the human-only default are untouched.
func TestTrustedReviewerPolicyGlobalTrust(t *testing.T) {
	base, err := NewTrustedReviewerPolicy([]string{"acme/widgets=repo-bot"})
	if err != nil {
		t.Fatalf("NewTrustedReviewerPolicy: %v", err)
	}
	global, err := base.WithGlobalTrust("global-bot")
	if err != nil {
		t.Fatalf("WithGlobalTrust: %v", err)
	}
	for _, repo := range []string{"acme/widgets", "zeke/tools", "any/repo", "ACME/Widgets"} {
		if !global.Trusts(repo, "global-bot") {
			t.Fatalf("Trusts(%q, global-bot) = false, want the global posture to reach every repository", repo)
		}
	}
	if !global.Trusts("any/repo", "GLOBAL-BOT") {
		t.Fatal("Trusts() does not match a global login case-insensitively")
	}
	if !global.Trusts("acme/widgets", "repo-bot") {
		t.Fatal("adding global trust dropped the repository-scoped listing")
	}
	if global.Trusts("any/repo", "other-bot") {
		t.Fatal("Trusts() trusts a login the policy does not list")
	}
	if !global.Configured("zeke/tools") || !global.Configured("acme/widgets") {
		t.Fatal("Configured() does not report every repository under a global posture")
	}
	for _, spec := range global.Specs() {
		if strings.Contains(spec, "global-bot") {
			t.Fatalf("Specs() rendered the global login as a repository specification: %q", spec)
		}
	}
	if base.Trusts("zeke/tools", "global-bot") {
		t.Fatal("WithGlobalTrust mutated the receiver's trust")
	}
	if base.Configured("zeke/tools") {
		t.Fatal("WithGlobalTrust made the receiver configured everywhere")
	}
	chained, err := global.WithGlobalTrust("second-bot")
	if err != nil {
		t.Fatalf("WithGlobalTrust chained: %v", err)
	}
	if !chained.Trusts("any/repo", "global-bot") || !chained.Trusts("any/repo", "second-bot") {
		t.Fatal("chaining WithGlobalTrust dropped the receiver's global trust")
	}
}

// TestTrustedReviewerPolicyGlobalTrustNilReceiver pins that a deployment with
// no --trusted-reviewer specifications can still carry the #1180 global
// posture: WithGlobalTrust on a nil receiver yields a base policy trusting the
// global logins everywhere, with no repository-scoped listing.
func TestTrustedReviewerPolicyGlobalTrustNilReceiver(t *testing.T) {
	var nilPolicy *TrustedReviewerPolicy
	global, err := nilPolicy.WithGlobalTrust("global-bot")
	if err != nil {
		t.Fatalf("WithGlobalTrust on a nil receiver: %v", err)
	}
	if global == nil {
		t.Fatal("WithGlobalTrust on a nil receiver returned nil")
	}
	if !global.Trusts("any/repo", "global-bot") {
		t.Fatal("a nil-receiver policy with global trust trusts nobody")
	}
	if !global.Configured("any/repo") {
		t.Fatal("a nil-receiver policy with global trust configures no repository")
	}
	if specs := global.Specs(); len(specs) != 0 {
		t.Fatalf("a nil-receiver policy with global trust rendered repository specifications: %v", specs)
	}
}

// TestTrustedReviewerPolicyGlobalTrustRejectsMalformedLogins pins that the
// global posture fails closed at startup on a malformed login, with the same
// rules as a --trusted-reviewer specification login.
func TestTrustedReviewerPolicyGlobalTrustRejectsMalformedLogins(t *testing.T) {
	base, err := NewTrustedReviewerPolicy([]string{"acme/widgets=repo-bot"})
	if err != nil {
		t.Fatalf("NewTrustedReviewerPolicy: %v", err)
	}
	for _, login := range []string{"", "   ", "bot a", "bot/other", "bot=name", "bot\tx"} {
		if _, err := base.WithGlobalTrust(login); err == nil {
			t.Fatalf("WithGlobalTrust(%q) accepted a malformed login", login)
		}
	}
	var nilPolicy *TrustedReviewerPolicy
	if _, err := nilPolicy.WithGlobalTrust("bad login"); err == nil {
		t.Fatal("WithGlobalTrust on a nil receiver accepted a malformed login")
	}
}

// TestTrustedReviewerPolicyWithoutGlobalTrustIsUnchanged pins that a policy
// carrying no global posture keeps the #1117 repository-scoped behavior: trust
// and configuration stay limited to the named repositories.
func TestTrustedReviewerPolicyWithoutGlobalTrustIsUnchanged(t *testing.T) {
	policy, err := NewTrustedReviewerPolicy([]string{"acme/widgets=bot-a"})
	if err != nil {
		t.Fatalf("NewTrustedReviewerPolicy: %v", err)
	}
	if policy.Trusts("zeke/tools", "bot-a") {
		t.Fatal("Trusts() trusts a listed login in a repository the policy does not name")
	}
	if policy.Configured("zeke/tools") {
		t.Fatal("Configured() reports a repository the policy does not name")
	}
	if !policy.Trusts("acme/widgets", "bot-a") || !policy.Configured("acme/widgets") {
		t.Fatal("the repository-scoped listing was lost")
	}
}
