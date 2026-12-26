package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/misospace/courier/internal/forge"
)

func TestProviderImplementsContract(t *testing.T) {
	var _ forge.Provider = NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: "https://api.github.com/", CredentialRef: "secret/gh"}, nil)
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: "https://api.github.com/", CredentialRef: "secret/gh"}, nil)
	if got := p.Config(); got.Name != "gh" || got.Endpoint != "https://api.github.com/" || got.CredentialRef != "secret/gh" {
		t.Fatalf("Config() = %#v, want the supplied config", got)
	}
	if got := p.Capabilities().Available(forge.CapabilityComment); !got.Available {
		t.Fatalf("CapabilityComment availability = %#v, want available", got)
	}
	if got := p.Capabilities().Available(forge.CapabilityCommentWorkItem); !got.Available {
		t.Fatalf("CapabilityCommentWorkItem availability = %#v, want available", got)
	}
	for _, capability := range []forge.Capability{forge.CapabilityListReviews, forge.CapabilityListComments} {
		if got := p.Capabilities().Available(capability); !got.Available {
			t.Fatalf("capability %q availability = %#v, want available", capability, got)
		}
	}
	for _, capability := range []forge.Capability{forge.CapabilityListWorkItemsByLabel, forge.CapabilityRemoveWorkItemLabel} {
		if got := p.Capabilities().Available(capability); !got.Available {
			t.Fatalf("capability %q availability = %#v, want available", capability, got)
		}
	}
}

func TestProviderCoveredOperations(t *testing.T) {
	var paths []string
	var patchBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/repos/acme/demo/pulls":
			_, _ = io.WriteString(w, `{"number":7,"state":"open","title":"t","body":"b","draft":false,"html_url":"https://github.com/acme/demo/pull/7","head":{"ref":"work","sha":"abc","repo":{"full_name":"acme/demo"}},"base":{"ref":"main","sha":"base123","repo":{"full_name":"acme/demo"}}}`)
		case r.Method == http.MethodPatch && r.URL.Path == "/repos/acme/demo/pulls/7":
			patchBody, _ = io.ReadAll(r.Body)
			_, _ = io.WriteString(w, `{"number":7,"state":"open","title":"updated","body":"b","draft":false,"html_url":"https://github.com/acme/demo/pull/7","head":{"ref":"work","sha":"abc","repo":{"full_name":"acme/demo"}},"base":{"ref":"main","sha":"base123","repo":{"full_name":"acme/demo"}}}`)
		case r.Method == http.MethodPost && r.URL.Path == "/repos/acme/demo/issues/7/comments":
			_, _ = io.WriteString(w, `{"id":9,"body":"looks good","html_url":"https://github.com/acme/demo/pull/7#issuecomment-9"}`)
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/demo/pulls/7":
			_, _ = io.WriteString(w, `{"number":7,"state":"open","title":"t","body":"b","draft":false,"html_url":"https://github.com/acme/demo/pull/7","head":{"ref":"work","sha":"abc","repo":{"full_name":"acme/demo"}},"base":{"ref":"main","sha":"base123","repo":{"full_name":"acme/demo"}}}`)
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/demo/commits/abc/check-runs":
			_, _ = io.WriteString(w, `{"total_count":1,"check_runs":[{"name":"ci","status":"completed","conclusion":"success","html_url":"https://github.com/acme/demo/check/1"}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL, CredentialRef: "secret/gh"}, client)
	ctx := context.Background()
	ref := forge.PullRequestRef{Repo: "acme/demo", Number: 7}

	created, err := p.CreatePullRequest(ctx, forge.CreatePullRequestInput{Repo: "acme/demo", Title: "t", Head: "work", Base: "main", Body: "b"})
	if err != nil {
		t.Fatalf("CreatePullRequest() error = %v", err)
	}
	if created.Number != 7 || created.HeadRef != "work" || created.Merged {
		t.Fatalf("CreatePullRequest() = %#v, want PR 7 with head ref work and not merged", created)
	}

	got, err := p.ReadPullRequest(ctx, ref)
	if err != nil {
		t.Fatalf("ReadPullRequest() error = %v", err)
	}
	if got.State != "open" || got.Repo != "acme/demo" || got.BaseRepo != "acme/demo" || got.BaseRef != "main" || got.BaseSHA != "base123" || got.HeadRepo != "acme/demo" || got.HeadRef != "work" || got.HeadSHA != "abc" {
		t.Fatalf("ReadPullRequest() = %#v, want full base and head identity", got)
	}

	checks, err := p.ReadChecks(ctx, ref, "abc")
	if err != nil {
		t.Fatalf("ReadChecks() error = %v", err)
	}
	if len(checks) != 1 || checks[0].Name != "ci" || checks[0].Conclusion != "success" {
		t.Fatalf("ReadChecks() = %#v, want one ci check with conclusion success", checks)
	}

	updated, err := p.UpdatePullRequest(ctx, ref, forge.UpdatePullRequestInput{Title: "updated"})
	if err != nil {
		t.Fatalf("UpdatePullRequest() error = %v", err)
	}
	if updated.Title != "updated" {
		t.Fatalf("UpdatePullRequest() = %#v, want title updated", updated)
	}
	// GitHub's PATCH endpoint does not support draft mutation, so the
	// provider must never send a draft field on update; draft is only set
	// at creation time.
	if strings.Contains(string(patchBody), "draft") {
		t.Fatalf("recorded PATCH body %q, must not contain a draft field", patchBody)
	}

	comment, err := p.CommentPullRequest(ctx, ref, "looks good")
	if err != nil {
		t.Fatalf("CommentPullRequest() error = %v", err)
	}
	if comment.Body != "looks good" || comment.ID != "9" {
		t.Fatalf("CommentPullRequest() = %#v, want comment 9 with body looks good", comment)
	}

	for _, path := range paths {
		if strings.Contains(path, "merge") {
			t.Fatalf("recorded request path %q touches a merge endpoint", path)
		}
	}
}

func TestProviderCommentWorkItem(t *testing.T) {
	var postPath string
	var postBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/repos/acme/demo/issues/42/comments":
			postPath = r.URL.Path
			postBody, _ = io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":9,"body":"run settled","html_url":"https://github.com/acme/demo/issues/42#issuecomment-9"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL, CredentialRef: "secret/gh"}, client)
	ctx := context.Background()

	comment, err := p.CommentWorkItem(ctx, forge.WorkItemRef{Repo: "acme/demo", ID: "42"}, "run settled")
	if err != nil {
		t.Fatalf("CommentWorkItem() error = %v", err)
	}
	if postPath != "/repos/acme/demo/issues/42/comments" {
		t.Fatalf("recorded POST path = %q, want /repos/acme/demo/issues/42/comments", postPath)
	}
	if !strings.Contains(string(postBody), `"body":"run settled"`) {
		t.Fatalf("recorded POST body = %q, want a body field with run settled", postBody)
	}
	if comment.ID != "9" || comment.Body != "run settled" || comment.URL != "https://github.com/acme/demo/issues/42#issuecomment-9" {
		t.Fatalf("CommentWorkItem() = %#v, want comment 9 with body run settled and its URL", comment)
	}

	if _, err := p.CommentWorkItem(ctx, forge.WorkItemRef{Repo: "acme/demo", ID: "404"}, "hello"); err == nil {
		t.Fatal("CommentWorkItem() on a missing issue error = nil, want error")
	}
	if _, err := p.CommentWorkItem(ctx, forge.WorkItemRef{Repo: "acme/demo", ID: "not-a-number"}, "hello"); err == nil {
		t.Fatal("CommentWorkItem() with a non-numeric work item ID error = nil, want error")
	}
}

// TestProviderAuthenticatedPublisher pins that publisher identity resolution
// rides the same client that posts the comments, and that a refused identity
// lookup crosses the boundary as an error rather than an empty login.
func TestProviderAuthenticatedPublisher(t *testing.T) {
	var refuse bool
	var seenAuth string
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		if r.Method != http.MethodGet || r.URL.Path != "/user" {
			http.NotFound(w, r)
			return
		}
		seenAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		if refuse {
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"message":"Forbidden"}`)
			return
		}
		_, _ = io.WriteString(w, `{"login":"courier-bot"}`)
	}))
	defer server.Close()

	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL, CredentialRef: "secret/gh"}, client)

	login, err := p.AuthenticatedPublisher(context.Background(), "acme/demo")
	if err != nil || login != "courier-bot" {
		t.Fatalf("AuthenticatedPublisher() = %q, %v", login, err)
	}
	if seenAuth != "Bearer token" {
		t.Fatalf("authorization = %q, want the posting credential", seenAuth)
	}
	if len(paths) != 1 || paths[0] != "/user" {
		t.Fatalf("request paths = %v, want the account read", paths)
	}

	refuse = true
	if _, err := p.AuthenticatedPublisher(context.Background(), "acme/demo"); err == nil {
		t.Fatal("AuthenticatedPublisher() on a refused lookup error = nil, want error")
	}
}

// TestProviderAuthenticatedPublisherInstallation pins that an installation
// credential resolves its publisher through the repository's installation —
// the app's bot login — because an installation token cannot read the account
// endpoint, and that the resolution never falls back to that endpoint.
func TestProviderAuthenticatedPublisherInstallation(t *testing.T) {
	var paths []string
	var seenAuth string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		if r.Method != http.MethodGet || r.URL.Path != "/repos/acme/demo/installation" {
			http.NotFound(w, r)
			return
		}
		seenAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"app_slug":"courier"}`)
	}))
	defer server.Close()

	source := &testInstallationSource{token: "installation-token"}
	client, err := NewBrokerInstallationClient(BrokerInstallationAuth{Owner: "acme", Endpoint: server.URL, HTTPClient: server.Client()}, source)
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL}, client)

	login, err := p.AuthenticatedPublisher(context.Background(), "acme/demo")
	if err != nil || login != "courier[bot]" {
		t.Fatalf("AuthenticatedPublisher() = %q, %v, want the app's bot login", login, err)
	}
	if len(paths) != 1 || paths[0] != "/repos/acme/demo/installation" {
		t.Fatalf("request paths = %v, want only the installation read", paths)
	}
	if seenAuth != "Bearer installation-token" {
		t.Fatalf("authorization = %q, want the installation token", seenAuth)
	}
	if len(source.repositories) != 1 || source.repositories[0] != "acme/demo" {
		t.Fatalf("token repositories = %v, want the resolved repository", source.repositories)
	}
}

// TestProviderAuthenticatedPublisherInstallationFails pins that a refused
// installation read leaves the publisher unverifiable: an error, never an
// empty login, and never a fallback to the account endpoint an installation
// token cannot read.
func TestProviderAuthenticatedPublisherInstallationFails(t *testing.T) {
	var paths []string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `{"message":"Forbidden"}`)
	}))
	defer server.Close()

	source := &testInstallationSource{token: "installation-token"}
	client, err := NewBrokerInstallationClient(BrokerInstallationAuth{Owner: "acme", Endpoint: server.URL, HTTPClient: server.Client()}, source)
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL}, client)

	login, err := p.AuthenticatedPublisher(context.Background(), "acme/demo")
	if err == nil {
		t.Fatal("AuthenticatedPublisher() on a refused installation read error = nil, want error")
	}
	if login != "" {
		t.Fatalf("AuthenticatedPublisher() = %q, want an empty login alongside the error", login)
	}
	if len(paths) != 1 || paths[0] != "/repos/acme/demo/installation" {
		t.Fatalf("request paths = %v, want only the installation read", paths)
	}
}

// TestProviderAuthenticatedPublisherInstallationWithoutAppSlug pins that an
// installation response naming no app slug is an error: a publisher login
// must never be an empty string a caller could read as a verified absence.
func TestProviderAuthenticatedPublisherInstallationWithoutAppSlug(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"app_slug":""}`)
	}))
	defer server.Close()

	source := &testInstallationSource{token: "installation-token"}
	client, err := NewBrokerInstallationClient(BrokerInstallationAuth{Owner: "acme", Endpoint: server.URL, HTTPClient: server.Client()}, source)
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL}, client)

	login, err := p.AuthenticatedPublisher(context.Background(), "acme/demo")
	if err == nil {
		t.Fatal("AuthenticatedPublisher() on an installation response without an app slug error = nil, want error")
	}
	if login != "" {
		t.Fatalf("AuthenticatedPublisher() = %q, want an empty login alongside the error", login)
	}
}

// TestProviderAuthenticatedPublisherUsesProjectedBotLogin pins the primary
// identity path: a broker client carrying the operator-projected App bot login
// answers the publisher from it without an API call, because GitHub gates the
// installation read that names the login on a JWT or federated credential.
func TestProviderAuthenticatedPublisherUsesProjectedBotLogin(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request %s %s: the projected login must not trigger an installation read", r.Method, r.URL.Path)
	}))
	defer server.Close()

	source := &testInstallationSource{token: "installation-token"}
	client, err := NewBrokerInstallationClient(BrokerInstallationAuth{Owner: "acme", Endpoint: server.URL, BotLogin: "courier[bot]", HTTPClient: server.Client()}, source)
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL}, client)

	login, err := p.AuthenticatedPublisher(context.Background(), "acme/demo")
	if err != nil || login != "courier[bot]" {
		t.Fatalf("AuthenticatedPublisher() = %q, %v, want the projected bot login", login, err)
	}
}

// A credential in an API error must not cross the provider boundary: the
// error string and the typed *APIError fields are sanitized, and the typed
// error itself survives the sanitization.
func TestProviderRedactsCredentialInAPIError(t *testing.T) {
	t.Run("error response message", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"message":"bad credentials: bearer abcdef123456"}`)
		}))
		defer server.Close()

		client, err := NewClient(server.URL, "token")
		if err != nil {
			t.Fatal(err)
		}
		p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL, CredentialRef: "secret/gh"}, client)
		_, err = p.ReadPullRequest(context.Background(), forge.PullRequestRef{Repo: "acme/demo", Number: 7})
		if err == nil {
			t.Fatal("ReadPullRequest() error = nil, want an API error")
		}
		if strings.Contains(err.Error(), "abcdef123456") {
			t.Fatalf("error leaks credential: %q", err)
		}
		if !strings.Contains(err.Error(), "[REDACTED]") {
			t.Fatalf("error = %q, want [REDACTED]", err)
		}
		var apiErr *APIError
		if !errors.As(err, &apiErr) {
			t.Fatalf("errors.As(*APIError) = false, want the typed error preserved: %v", err)
		}
		if apiErr.StatusCode != http.StatusUnauthorized {
			t.Fatalf("APIError.StatusCode = %d, want 401", apiErr.StatusCode)
		}
		if strings.Contains(apiErr.Message, "abcdef123456") || strings.Contains(apiErr.Body, "abcdef123456") {
			t.Fatalf("APIError fields leak credential: message=%q body=%q", apiErr.Message, apiErr.Body)
		}
	})

	t.Run("transport error with URL userinfo", func(t *testing.T) {
		client, err := NewClient("https://user:secrettoken@gh.example.com/", "token", urlDoer{})
		if err != nil {
			t.Fatal(err)
		}
		p := NewProvider(forge.ProviderConfig{Name: "gh"}, client)
		_, err = p.ReadPullRequest(context.Background(), forge.PullRequestRef{Repo: "acme/demo", Number: 7})
		if err == nil {
			t.Fatal("ReadPullRequest() error = nil, want a transport error")
		}
		if strings.Contains(err.Error(), "secrettoken") {
			t.Fatalf("error leaks credential: %q", err)
		}
		if !strings.Contains(err.Error(), "[REDACTED]") {
			t.Fatalf("error = %q, want [REDACTED]", err)
		}
	})
}

// urlDoer fails every request with the request URL in the error, like a real
// transport failure (for example a dial error) does.
type urlDoer struct{}

func (urlDoer) Do(req *http.Request) (*http.Response, error) {
	return nil, fmt.Errorf("Get %q: dial tcp: connection refused", req.URL.String())
}

func TestProviderForkIdentity(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/repos/acme/demo/pulls/7" {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, `{"number":7,"head":{"ref":"work","sha":"fork123","repo":{"full_name":"other/demo"}},"base":{"ref":"work","sha":"base123","repo":{"full_name":"acme/demo"}}}`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL}, client)
	got, err := p.ReadPullRequest(context.Background(), forge.PullRequestRef{Repo: "acme/demo", Number: 7})
	if err != nil {
		t.Fatal(err)
	}
	if got.Repo != "acme/demo" || got.BaseRepo != "acme/demo" || got.BaseRef != "work" || got.BaseSHA != "base123" || got.HeadRepo != "other/demo" || got.HeadRef != "work" || got.HeadSHA != "fork123" {
		t.Fatalf("fork identity lost across provider boundary: %#v", got)
	}
}

// TestProviderReadPullRequestAuthor pins that the provider carries the pull
// request's forge-reported author login across the boundary — the identity a
// trusted reviewer must be independent of (#1117) — and that a response
// without a reported user stays detectably empty.
func TestProviderReadPullRequestAuthor(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{
			name: "reported author crosses the boundary",
			body: `{"number":7,"head":{"ref":"work","sha":"abc","repo":{"full_name":"acme/demo"}},"base":{"ref":"main","sha":"base123","repo":{"full_name":"acme/demo"}},"user":{"login":"courier-worker[bot]"}}`,
			want: "courier-worker[bot]",
		},
		{
			name: "a response without a user stays empty",
			body: `{"number":7,"head":{"ref":"work","sha":"abc","repo":{"full_name":"acme/demo"}},"base":{"ref":"main","sha":"base123","repo":{"full_name":"acme/demo"}}}`,
			want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/repos/acme/demo/pulls/7" {
					http.NotFound(w, r)
					return
				}
				_, _ = io.WriteString(w, tt.body)
			}))
			defer server.Close()
			client, err := NewClient(server.URL, "token")
			if err != nil {
				t.Fatal(err)
			}
			p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL}, client)
			got, err := p.ReadPullRequest(context.Background(), forge.PullRequestRef{Repo: "acme/demo", Number: 7})
			if err != nil {
				t.Fatal(err)
			}
			if got.Author != tt.want {
				t.Fatalf("Author = %q, want %q", got.Author, tt.want)
			}
		})
	}
}

// boolPtr is a test helper for expected Mergeable values.
func boolPtr(b bool) *bool { return &b }

// TestProviderReadPullRequestMergeability pins the provider's conservative
// mergeability mapping (#513): GitHub's mergeable_state "dirty" is the
// authoritative conflict signal and wins over the boolean, a pending or
// absent answer maps to nil (unverifiable, never satisfied), and a computed
// answer passes through unchanged. The state string also passes through
// verbatim, so a conflict consumer can require "dirty" rather than trust the
// boolean alone — a mergeable false paired with a non-conflict state like
// "blocked" must stay readable as one.
func TestProviderReadPullRequestMergeability(t *testing.T) {
	cases := []struct {
		name      string
		body      string
		want      *bool
		wantState string
	}{
		{"dirty wins over mergeable true", `{"number":7,"state":"open","mergeable":true,"mergeable_state":"dirty","head":{"ref":"work","repo":{"full_name":"acme/demo"}},"base":{"ref":"main","repo":{"full_name":"acme/demo"}}}`, boolPtr(false), "dirty"},
		{"unknown state wins over stale mergeable true", `{"number":7,"state":"open","mergeable":true,"mergeable_state":"unknown","head":{"ref":"work","repo":{"full_name":"acme/demo"}},"base":{"ref":"main","repo":{"full_name":"acme/demo"}}}`, nil, "unknown"},
		{"mergeable true stays true", `{"number":7,"state":"open","mergeable":true,"mergeable_state":"clean","head":{"ref":"work","repo":{"full_name":"acme/demo"}},"base":{"ref":"main","repo":{"full_name":"acme/demo"}}}`, boolPtr(true), "clean"},
		{"mergeable false stays false", `{"number":7,"state":"open","mergeable":false,"mergeable_state":"clean","head":{"ref":"work","repo":{"full_name":"acme/demo"}},"base":{"ref":"main","repo":{"full_name":"acme/demo"}}}`, boolPtr(false), "clean"},
		{"blocked false keeps its state", `{"number":7,"state":"open","mergeable":false,"mergeable_state":"blocked","head":{"ref":"work","repo":{"full_name":"acme/demo"}},"base":{"ref":"main","repo":{"full_name":"acme/demo"}}}`, boolPtr(false), "blocked"},
		{"pending answer stays nil", `{"number":7,"state":"open","mergeable":null,"mergeable_state":"unknown","head":{"ref":"work","repo":{"full_name":"acme/demo"}},"base":{"ref":"main","repo":{"full_name":"acme/demo"}}}`, nil, "unknown"},
		{"absent answer stays nil", `{"number":7,"state":"open","head":{"ref":"work","repo":{"full_name":"acme/demo"}},"base":{"ref":"main","repo":{"full_name":"acme/demo"}}}`, nil, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/repos/acme/demo/pulls/7" {
					http.NotFound(w, r)
					return
				}
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()
			client, err := NewClient(server.URL, "token")
			if err != nil {
				t.Fatal(err)
			}
			p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL}, client)
			got, err := p.ReadPullRequest(context.Background(), forge.PullRequestRef{Repo: "acme/demo", Number: 7})
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case tc.want == nil && got.Mergeable != nil:
				t.Fatalf("Mergeable = %v, want nil (unverifiable)", *got.Mergeable)
			case tc.want != nil && got.Mergeable == nil:
				t.Fatalf("Mergeable = nil, want %v", *tc.want)
			case tc.want != nil && *got.Mergeable != *tc.want:
				t.Fatalf("Mergeable = %v, want %v", *got.Mergeable, *tc.want)
			case got.MergeableState != tc.wantState:
				t.Fatalf("MergeableState = %q, want %q", got.MergeableState, tc.wantState)
			}
		})
	}
}

func TestProviderMissingBaseRepository(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"number":7,"head":{"ref":"work","sha":"fork123","repo":{"full_name":"other/demo"}},"base":{"ref":"main","sha":"base123","repo":null}}`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL}, client)
	if _, err := p.ReadPullRequest(context.Background(), forge.PullRequestRef{Repo: "acme/demo", Number: 7}); err == nil || !strings.Contains(err.Error(), "missing the base repository identity") {
		t.Fatalf("ReadPullRequest() error = %v, want missing base repository", err)
	}
}

func TestProviderMissingHeadRepository(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"number":7,"head":{"ref":"work","sha":"fork123","repo":null},"base":{"ref":"main","sha":"base123","repo":{"full_name":"acme/demo"}}}`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL}, client)
	if _, err := p.ReadPullRequest(context.Background(), forge.PullRequestRef{Repo: "acme/demo", Number: 7}); err == nil || !strings.Contains(err.Error(), "missing the head repository identity") {
		t.Fatalf("ReadPullRequest() error = %v, want missing head repository", err)
	}
}

func TestProviderRepositoryPolicyReadsFailClosed(t *testing.T) {
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/repos/acme/demo", "/repos/Acme/Demo":
			_, _ = io.WriteString(w, `{"id":123,"full_name":"Acme/Demo","default_branch":"main","permissions":{"push":true}}`)
		case "/repos/Acme/Demo/git/ref/heads/main":
			_, _ = io.WriteString(w, `{"ref":"refs/heads/main","object":{"sha":"deadbeef"}}`)
		case "/repos/Acme/Demo/rules/branches/main":
			_, _ = io.WriteString(w, `[{"type":"required_status_checks"}]`)
		case "/repos/Acme/Demo/branches/main/protection":
			_, _ = io.WriteString(w, `{}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "secret")
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{}, client)
	ctx := context.Background()
	repository, err := p.ResolveRepository(ctx, "acme/demo")
	if err != nil || repository.ID != "123" || repository.Canonical != "Acme/Demo" || repository.DefaultRef != "main" {
		t.Fatalf("ResolveRepository() = %#v, %v", repository, err)
	}
	ref, err := p.ReadRef(ctx, repository, "main")
	if err != nil || !ref.Exists || ref.OID != "deadbeef" || ref.Ref != "main" {
		t.Fatalf("ReadRef() = %#v, %v (requests %v)", ref, err, paths)
	}
	protection, err := p.ReadEffectiveProtection(ctx, repository, "main")
	if err != nil || !protection.Protected {
		t.Fatalf("ReadEffectiveProtection() = %#v, %v", protection, err)
	}
	writable, err := p.CanWriteRepository(ctx, repository)
	if err != nil || !writable {
		t.Fatalf("CanWriteRepository() = %v, %v", writable, err)
	}
	if len(paths) != 4 {
		t.Fatalf("requests = %v, want repository, ref, rules, and permissions reads", paths)
	}
}

func TestProviderProtectionEstablishesUnprotectedOnlyFromBothAPIs(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/repos/acme/demo/rules/branches/main":
			_, _ = io.WriteString(w, `[]`)
		case "/repos/acme/demo/branches/main/protection":
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"message":"Not Found"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{}, client)
	_, err = p.ReadEffectiveProtection(context.Background(), forge.Repository{Canonical: "acme/demo"}, "main")
	if err != nil {
		t.Fatalf("ReadEffectiveProtection() error = %v, want authoritative unprotected result", err)
	}
}

// ListReviews and ListComments are covered reads: the provider maps GitHub's
// native review records and issue-conversation comment records to the
// forge-neutral shapes with decimal string IDs and RFC3339 publication times,
// and each read must hit its own endpoint — comments through
// issues/{n}/comments (where the reviewer's sticky comment lives) and reviews
// through pulls/{n}/reviews, never through the pulls/{n}/comments inline-review
// endpoint.
func TestProviderListReviewsAndComments(t *testing.T) {
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/repos/acme/demo/issues/7/comments":
			_, _ = io.WriteString(w, `[{"id":81,"body":"handoff body","html_url":"https://github.com/acme/demo/pull/7#issuecomment-81","created_at":"2026-02-01T02:03:04Z","updated_at":"2026-02-03T04:05:06Z","user":{"login":"courier-reviewer"}}]`)
		case "/repos/acme/demo/pulls/7/reviews":
			_, _ = io.WriteString(w, `[{"id":91,"state":"CHANGES_REQUESTED","body":"manage the lane","submitted_at":"2026-02-03T04:05:06Z","commit_id":"cafe1234","author_association":"MEMBER","user":{"login":"octocat"}}]`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL, CredentialRef: "secret/gh"}, client)
	ctx := context.Background()
	ref := forge.PullRequestRef{Repo: "acme/demo", Number: 7}

	reviews, err := p.ListReviews(ctx, ref)
	if err != nil {
		t.Fatalf("ListReviews() error = %v", err)
	}
	if len(reviews) != 1 || reviews[0].ID != "91" || reviews[0].Author != "octocat" || reviews[0].State != "CHANGES_REQUESTED" || reviews[0].Body != "manage the lane" || reviews[0].SubmittedAt != "2026-02-03T04:05:06Z" || reviews[0].Commit != "cafe1234" || reviews[0].AuthorAssociation != "MEMBER" {
		t.Fatalf("ListReviews() = %#v, want the mapped review record", reviews)
	}

	comments, err := p.ListComments(ctx, ref)
	if err != nil {
		t.Fatalf("ListComments() error = %v", err)
	}
	if len(comments) != 1 || comments[0].ID != "81" || comments[0].Author != "courier-reviewer" || comments[0].Body != "handoff body" || comments[0].URL != "https://github.com/acme/demo/pull/7#issuecomment-81" || comments[0].CreatedAt != "2026-02-01T02:03:04Z" || comments[0].UpdatedAt != "2026-02-03T04:05:06Z" {
		t.Fatalf("ListComments() = %#v, want the mapped comment record", comments)
	}

	want := "/repos/acme/demo/pulls/7/reviews,/repos/acme/demo/issues/7/comments"
	if got := strings.Join(paths, ","); got != want {
		t.Fatalf("request paths = %q, want %q", got, want)
	}
}

// The provider reports whether the bounded review listing saw every page
// (#1025): a capped listing must be visible to the caller as incomplete so
// the review-feedback reading fails closed instead of classifying a partial
// review set.
func TestProviderListReviewsCompleteReportsCapping(t *testing.T) {
	newTestClient := func(t *testing.T, handler http.HandlerFunc) *Client {
		t.Helper()
		server := httptest.NewServer(handler)
		t.Cleanup(server.Close)
		client, err := NewClient(server.URL, "token")
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	t.Run("short final page is complete", func(t *testing.T) {
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `[{"id":91,"state":"APPROVED","body":"lgtm","submitted_at":"2026-02-03T04:05:06Z","user":{"login":"octocat"}}]`)
		})
		p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: "unused"}, client)
		reviews, complete, err := p.ListReviewsComplete(context.Background(), forge.PullRequestRef{Repo: "acme/demo", Number: 7})
		if err != nil || len(reviews) != 1 || !complete {
			t.Fatalf("reviews = %d, complete = %v, err = %v; want one review from a complete listing", len(reviews), complete, err)
		}
	})
	t.Run("full page at the cap is incomplete", func(t *testing.T) {
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			entries := make([]map[string]any, 0, 100)
			for i := 0; i < 100; i++ {
				entries = append(entries, map[string]any{"id": i + 1, "state": "COMMENTED", "user": map[string]string{"login": "octocat"}})
			}
			out, err := json.Marshal(entries)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = w.Write(out)
		})
		p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: "unused"}, client)
		_, complete, err := p.ListReviewsComplete(context.Background(), forge.PullRequestRef{Repo: "acme/demo", Number: 7})
		if err != nil {
			t.Fatal(err)
		}
		if complete {
			t.Fatal("complete = true, want false when every capped page is full")
		}
	})
}

// ReadWorkItem is the typed trusted issue read admission pins criteria from
// (#280): the reference ID is the decimal issue number, the response's own
// number must equal the requested one (a misrouted or number-less response
// is refused), the payload is the issue's title/body/state, and a
// pull-request response is refused rather than laundered into an issue.
func TestProviderReadWorkItem(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/repos/acme/demo/issues/502":
			_, _ = io.WriteString(w, `{"number":502,"title":"Package the assets","body":"## Acceptance\n- built image contains the PNGs","state":"open","html_url":"https://github.com/acme/demo/issues/502"}`)
		case "/repos/acme/demo/issues/9":
			_, _ = io.WriteString(w, `{"number":9,"title":"a pull request in disguise","pull_request":{"url":"https://api.github.com/repos/acme/demo/pulls/9"}}`)
		case "/repos/acme/demo/issues/10":
			// A response naming a different number than the one requested.
			_, _ = io.WriteString(w, `{"number":11,"title":"wrong issue","body":"- unrelated"}`)
		case "/repos/acme/demo/issues/11":
			// A number-less response decodes to zero.
			_, _ = io.WriteString(w, `{"title":"no number","body":"- unrelated"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL, CredentialRef: "secret/gh"}, client)
	ctx := context.Background()

	if !p.Capabilities().Has(forge.CapabilityReadWorkItem) {
		t.Fatal("provider must register the read-work-item capability it now covers")
	}
	item, err := p.ReadWorkItem(ctx, forge.WorkItemRef{Repo: "acme/demo", ID: "502"})
	if err != nil {
		t.Fatalf("ReadWorkItem() error = %v", err)
	}
	if item.ID != "502" || item.Repo != "acme/demo" || item.Title != "Package the assets" ||
		item.Body != "## Acceptance\n- built image contains the PNGs" || item.State != "open" ||
		item.URL != "https://github.com/acme/demo/issues/502" {
		t.Fatalf("ReadWorkItem() = %#v, want the full issue snapshot", item)
	}
	if _, err := p.ReadWorkItem(ctx, forge.WorkItemRef{Repo: "acme/demo", ID: "9"}); err == nil {
		t.Fatal("a pull-request response must not be returned as a work item")
	}
	if _, err := p.ReadWorkItem(ctx, forge.WorkItemRef{Repo: "acme/demo", ID: "10"}); err == nil {
		t.Fatal("a response naming a different number than requested must be refused")
	}
	if _, err := p.ReadWorkItem(ctx, forge.WorkItemRef{Repo: "acme/demo", ID: "11"}); err == nil {
		t.Fatal("a number-less response must be refused")
	}
	if _, err := p.ReadWorkItem(ctx, forge.WorkItemRef{Repo: "acme/demo", ID: "not-a-number"}); err == nil {
		t.Fatal("a non-numeric work item ID must be rejected")
	}
}
func TestProviderListsPullRequestsByFullHeadAcrossPages(t *testing.T) {
	var pages []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pages = append(pages, r.URL.Query().Get("page"))
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("page") {
		case "1":
			items := make([]byte, 0, 12000)
			items = append(items, '[')
			for i := 1; i <= 100; i++ {
				if i > 1 {
					items = append(items, ',')
				}
				items = append(items, []byte(fmt.Sprintf(`{"number":%d,"state":"closed","head":{"ref":"work","sha":"head","repo":{"full_name":"octo/other"}},"base":{"ref":"main","sha":"base","repo":{"full_name":"acme/demo"}}}`, i))...)
			}
			items = append(items, ']')
			_, _ = w.Write(items)
		case "2":
			_, _ = io.WriteString(w, `[{"number":101,"state":"open","head":{"ref":"work","sha":"head2","repo":{"full_name":"octo/widgets"}},"base":{"ref":"main","sha":"base","repo":{"full_name":"acme/demo"}}}]`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	provider := NewProvider(forge.ProviderConfig{Name: "github"}, client)
	got, err := provider.ListPullRequestsByHead(context.Background(), forge.PullRequestRef{Repo: "acme/demo"}, "octo/widgets", "work")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Number != 101 || got[0].HeadRepo != "octo/widgets" {
		t.Fatalf("matches = %#v", got)
	}
	if len(pages) != 2 || pages[0] != "1" || pages[1] != "2" {
		t.Fatalf("pages = %v, want [1 2]", pages)
	}
}

// TestListPullRequestsWithForeignSeparatesForeignHeadClaims proves the
// foreign-aware listing: records whose identity matches the requested base and
// head pair come back as matches, and records claiming the owner:branch head
// selector from another repository (or another base) come back as foreign
// instead of being silently dropped, so a caller can fail closed on a world
// that only a foreign record claims.
func TestListPullRequestsWithForeignSeparatesForeignHeadClaims(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[` +
			`{"number":1,"state":"open","head":{"ref":"work","sha":"foreign","repo":{"full_name":"octo/other"}},"base":{"ref":"main","repo":{"full_name":"acme/demo"}}},` +
			`{"number":2,"state":"open","head":{"ref":"work","sha":"match","repo":{"full_name":"octo/widgets"}},"base":{"ref":"main","repo":{"full_name":"acme/demo"}}}` +
			`]`))
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	provider := NewProvider(forge.ProviderConfig{Name: "github"}, client)
	matches, foreign, err := provider.ListPullRequestsWithForeign(context.Background(), forge.PullRequestRef{Repo: "acme/demo"}, "octo/widgets", "work")
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 1 || matches[0].Number != 2 || matches[0].HeadRepo != "octo/widgets" {
		t.Fatalf("matches = %#v, want only PR 2", matches)
	}
	if len(foreign) != 1 || foreign[0].Number != 1 || foreign[0].HeadRepo != "octo/other" {
		t.Fatalf("foreign = %#v, want only PR 1 from octo/other", foreign)
	}
}

// TestListPullRequestsWithForeignAllForeignIsNotEmptyFailure proves that a
// response carrying only foreign claims yields zero matches with the foreign
// records still visible: the caller must see "the listing did not settle this
// head" rather than a bare empty set that reads like confirmed absence.
func TestListPullRequestsWithForeignAllForeignIsNotEmptyFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"number":7,"state":"open","head":{"ref":"work","sha":"foreign","repo":{"full_name":"octo/other"}},"base":{"ref":"main","repo":{"full_name":"acme/demo"}}}]`))
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	provider := NewProvider(forge.ProviderConfig{Name: "github"}, client)
	matches, foreign, err := provider.ListPullRequestsWithForeign(context.Background(), forge.PullRequestRef{Repo: "acme/demo"}, "octo/widgets", "work")
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 0 {
		t.Fatalf("matches = %#v, want none", matches)
	}
	if len(foreign) != 1 || foreign[0].Number != 7 {
		t.Fatalf("foreign = %#v, want PR 7 visible", foreign)
	}
	// The plain listing keeps its filtered contract for existing callers.
	filtered, err := provider.ListPullRequestsByHead(context.Background(), forge.PullRequestRef{Repo: "acme/demo"}, "octo/widgets", "work")
	if err != nil {
		t.Fatal(err)
	}
	if len(filtered) != 0 {
		t.Fatalf("filtered = %#v, want none", filtered)
	}
}

// forge.IsTransientAvailability must reach the typed errors through the
// redaction boundary wrappers (#455): a rate-limited or server-errored read
// stays transient after sanitization, a plain authorization verdict stays
// non-transient, and a transport failure the provider read wraps classifies
// without unwrapping by hand.
func TestBoundaryErrorPreservesTransientAvailability(t *testing.T) {
	rateLimited := boundaryError(&APIError{StatusCode: 429, Message: "rate limit exceeded"})
	if !forge.IsTransientAvailability(rateLimited) {
		t.Fatalf("forge.IsTransientAvailability(boundary(429)) = false, want true: %v", rateLimited)
	}
	serverError := boundaryError(&APIError{StatusCode: 500, Message: "Internal Server Error"})
	if !forge.IsTransientAvailability(serverError) {
		t.Fatalf("forge.IsTransientAvailability(boundary(500)) = false, want true: %v", serverError)
	}
	forbidden := boundaryError(&APIError{StatusCode: 403, Message: "Resource not accessible by integration"})
	if forge.IsTransientAvailability(forbidden) {
		t.Fatalf("forge.IsTransientAvailability(boundary(plain 403)) = true, want false: %v", forbidden)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic(http.ErrAbortHandler)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL, CredentialRef: "secret/gh"}, client)
	_, err = p.ReadPullRequest(context.Background(), forge.PullRequestRef{Repo: "acme/demo", Number: 7})
	if err == nil {
		t.Fatal("ReadPullRequest() error = nil, want a transport error")
	}
	if !forge.IsTransientAvailability(err) {
		t.Fatalf("forge.IsTransientAvailability(dropped connection) = false, want true: %v", err)
	}
}

// TestProviderCreatePullRequestCrossRepoHead pins the fork-backed create at
// the provider boundary: a full trusted head identity (HeadRepo distinct
// from the base) is sent as the GitHub "head-owner:branch" selector and the
// legacy Head field is ignored, so a contribute publication opens from the
// fork head into the base repository through the forge capability.
func TestProviderCreatePullRequestCrossRepoHead(t *testing.T) {
	var createBody struct {
		Title string `json:"title"`
		Head  string `json:"head"`
		Base  string `json:"base"`
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && r.URL.Path == "/repos/acme/demo/pulls" {
			_ = json.NewDecoder(r.Body).Decode(&createBody)
			_, _ = io.WriteString(w, `{"number":7,"state":"open","title":"t","body":"b","draft":false,"html_url":"https://github.com/acme/demo/pull/7","head":{"ref":"goal-abc","sha":"work123","repo":{"full_name":"octo/widgets"}},"base":{"ref":"main","sha":"base123","repo":{"full_name":"acme/demo"}}}`)
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL, CredentialRef: "secret/gh"}, client)
	created, err := p.CreatePullRequest(context.Background(), forge.CreatePullRequestInput{Repo: "acme/demo", Head: "model-controlled-stale-selector", HeadRepo: "octo/widgets", HeadRef: "goal-abc", Base: "main", Title: "t", Body: "b"})
	if err != nil {
		t.Fatalf("CreatePullRequest() error = %v", err)
	}
	if createBody.Head != "octo:goal-abc" || createBody.Base != "main" {
		t.Fatalf("create request = %+v, want head octo:goal-abc into main", createBody)
	}
	if created.Number != 7 || created.BaseRepo != "acme/demo" || created.HeadRepo != "octo/widgets" || created.HeadRef != "goal-abc" || created.HeadSHA != "work123" {
		t.Fatalf("CreatePullRequest() = %#v, want the full cross-repo identity from the response", created)
	}
}

func TestProviderListWorkItemsByLabelFiltersKind(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/acme/demo/issues" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `[{"number":5,"state":"open","title":"issue","html_url":"https://github.com/acme/demo/issues/5"},{"number":7,"state":"open","title":"pr","pull_request":{}}]`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL}, client)

	issues, err := p.ListWorkItemsByLabel(context.Background(), "acme/demo", "courier", forge.WorkItemKindIssue)
	if err != nil {
		t.Fatalf("ListWorkItemsByLabel(issue): %v", err)
	}
	if len(issues) != 1 || issues[0].ID != "5" || issues[0].Repo != "acme/demo" || issues[0].Title != "issue" {
		t.Fatalf("issues = %#v, want only the issue", issues)
	}

	pulls, err := p.ListWorkItemsByLabel(context.Background(), "acme/demo", "courier", forge.WorkItemKindPullRequest)
	if err != nil {
		t.Fatalf("ListWorkItemsByLabel(pull-request): %v", err)
	}
	if len(pulls) != 1 || pulls[0].ID != "7" || pulls[0].Title != "pr" {
		t.Fatalf("pulls = %#v, want only the pull request", pulls)
	}

	if _, err := p.ListWorkItemsByLabel(context.Background(), "acme/demo", "courier", "other"); err == nil {
		t.Fatal("ListWorkItemsByLabel with unknown kind succeeded, want error")
	}
}

func TestProviderRemoveWorkItemLabel(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete || r.URL.Path != "/repos/acme/demo/issues/7/labels/courier" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL}, client)

	if err := p.RemoveWorkItemLabel(context.Background(), forge.WorkItemRef{Repo: "acme/demo", ID: "7"}, "courier"); err != nil {
		t.Fatalf("RemoveWorkItemLabel: %v", err)
	}
	if err := p.RemoveWorkItemLabel(context.Background(), forge.WorkItemRef{Repo: "acme/demo", ID: "nope"}, "courier"); err == nil {
		t.Fatal("RemoveWorkItemLabel with malformed ID succeeded, want error")
	}
}

// TestProviderCrossesReadBoundIntact pins that a list read whose aggregate
// bytes cross the caller's budget surfaces forge.ErrReadTooLarge unchanged
// through the boundary redactor and stays a definite verdict: no retry can
// shrink the world that was observed.
func TestProviderCrossesReadBoundIntact(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(commentPage(100, strings.Repeat("x", 8<<10))); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	p := NewProvider(forge.ProviderConfig{Name: "gh", Endpoint: server.URL}, client)
	ctx := forge.WithReadByteBudget(context.Background(), 500<<10)
	ref := forge.PullRequestRef{Repo: "acme/demo", Number: 7}
	if _, err := p.ListComments(ctx, ref); !errors.Is(err, forge.ErrReadTooLarge) {
		t.Fatalf("ListComments error = %v, want ErrReadTooLarge", err)
	}
	if _, err := p.ListReviews(ctx, ref); !errors.Is(err, forge.ErrReadTooLarge) {
		t.Fatalf("ListReviews error = %v, want ErrReadTooLarge", err)
	}
	if _, err := p.ReadChecks(ctx, ref, "abc"); !errors.Is(err, forge.ErrReadTooLarge) {
		t.Fatalf("ReadChecks error = %v, want ErrReadTooLarge", err)
	}
	if forge.IsTransientAvailability(err) {
		t.Fatalf("ErrReadTooLarge classified as transient availability: %v", err)
	}
}
