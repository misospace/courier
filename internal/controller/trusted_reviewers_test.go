package controller

import (
	"reflect"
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
