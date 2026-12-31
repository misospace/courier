package harness

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/misospace/courier/internal/forge"
)

// leaseServer stands up a broker double for the leased routes.
func leaseServer(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server
}

func leaseClient(server *httptest.Server) *BrokerClient {
	return &BrokerClient{
		BaseURL:     server.URL,
		TokenSource: NewStaticBrokerTokenSource([]byte("valid-token")),
		HTTP:        server.Client(),
	}
}

// The leased import carries the proposal and the lease in the same headers
// the ordinary import uses, on the leased route.
func TestImportLeaseBundleSendsTheLeaseHeaders(t *testing.T) {
	var path, proposed, expected string
	var body []byte
	server := leaseServer(t, func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		proposed = r.Header.Get(headerProposedOID)
		expected = r.Header.Get(headerExpectedTip)
		body, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	})
	client := leaseClient(server)
	if err := client.ImportLeaseBundle(context.Background(), []byte("bundle-bytes"), "abc123", "def456"); err != nil {
		t.Fatal(err)
	}
	if path != brokerPathImportLease {
		t.Fatalf("path = %q, want the leased import route", path)
	}
	if proposed != "abc123" || expected != "def456" {
		t.Fatalf("headers = %q/%q, want the proposal and the lease", proposed, expected)
	}
	if string(body) != "bundle-bytes" {
		t.Fatalf("body = %q, want the bundle bytes", body)
	}
}

// The leased publication posts the same shape as the ordinary one, on the
// leased route, and the answer must name the proposal.
func TestPublishLeasePostsTheProposal(t *testing.T) {
	var path string
	var request struct {
		ExpectedWorkOID string `json:"expectedWorkOID"`
		ProposedOID     string `json:"proposedOID"`
	}
	server := leaseServer(t, func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&request)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(Publication{OID: "abc123"})
	})
	client := leaseClient(server)
	publication, err := client.PublishLease(context.Background(), "def456", "abc123")
	if err != nil {
		t.Fatal(err)
	}
	if path != brokerPathPublishLease {
		t.Fatalf("path = %q, want the leased publication route", path)
	}
	if request.ExpectedWorkOID != "def456" || request.ProposedOID != "abc123" {
		t.Fatalf("request = %#v, want the lease and the proposal", request)
	}
	if publication.OID != "abc123" {
		t.Fatalf("publication = %#v, want the confirmed OID", publication)
	}
}

// A publication answer that names another commit is malformed: the caller
// must not read it as its own proposal.
func TestPublishLeaseRejectsAForeignAnswer(t *testing.T) {
	server := leaseServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(Publication{OID: "other"})
	})
	client := leaseClient(server)
	if _, err := client.PublishLease(context.Background(), "def456", "abc123"); err == nil {
		t.Fatal("a foreign publication answer was accepted")
	}
}

// The two lease refusals carry their own verdict: a moved lease and an
// unauthorized one are distinct, and neither is a plain denial.
func TestPublishLeaseMapsTheLeaseRefusals(t *testing.T) {
	cases := []struct {
		status int
		want   error
	}{
		{http.StatusConflict, ErrLeaseMoved},
		{http.StatusPreconditionFailed, ErrLeaseNotAuthorized},
	}
	for _, tc := range cases {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			server := leaseServer(t, func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "refused", tc.status)
			})
			client := leaseClient(server)
			_, err := client.PublishLease(context.Background(), "def456", "abc123")
			if err == nil {
				t.Fatal("the refusal was accepted")
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
			if errors.Is(err, ErrLeaseMoved) && tc.want == ErrLeaseNotAuthorized {
				t.Fatalf("error = %v, want only the not-authorized verdict", err)
			}
			if errors.Is(err, ErrLeaseNotAuthorized) && tc.want == ErrLeaseMoved {
				t.Fatalf("error = %v, want only the moved verdict", err)
			}
			var callErr *BrokerCallError
			if !errors.As(err, &callErr) || callErr.StatusCode != tc.status {
				t.Fatalf("error = %v, want the broker status %d classified", err, tc.status)
			}
		})
	}
}

// A refusal that names neither lease verdict stays an ordinary denial.
func TestPublishLeaseKeepsOtherRefusalsPlain(t *testing.T) {
	server := leaseServer(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "denied", http.StatusUnprocessableEntity)
	})
	client := leaseClient(server)
	_, err := client.PublishLease(context.Background(), "def456", "abc123")
	if err == nil {
		t.Fatal("the refusal was accepted")
	}
	if errors.Is(err, ErrLeaseMoved) || errors.Is(err, ErrLeaseNotAuthorized) {
		t.Fatalf("error = %v, want an ordinary denial", err)
	}
	var callErr *BrokerCallError
	if !errors.As(err, &callErr) || callErr.Retryable {
		t.Fatalf("error = %v, want a definite denial", err)
	}
}

// The comment route carries the body and only the body.
func TestCommentPullRequestPostsTheBody(t *testing.T) {
	var path string
	var request struct {
		Body string `json:"body"`
	}
	server := leaseServer(t, func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&request)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"commented":true}`))
	})
	client := leaseClient(server)
	if err := client.CommentPullRequest(context.Background(), "the replay needs a human"); err != nil {
		t.Fatal(err)
	}
	if path != brokerPathPullRequestCmt {
		t.Fatalf("path = %q, want the comment route", path)
	}
	if request.Body != "the replay needs a human" {
		t.Fatalf("body = %q, want the comment text", request.Body)
	}
}

// The pull-request read asks the broker for the closed read capability and
// returns the record it confirmed.
func TestBrokerForgeReadPullRequest(t *testing.T) {
	var operation, arguments string
	server := leaseServer(t, func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Operation string          `json:"operation"`
			Arguments json.RawMessage `json:"arguments"`
		}
		_ = json.NewDecoder(r.Body).Decode(&request)
		operation = request.Operation
		arguments = string(request.Arguments)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"number":7,"baseRepo":"acme/widgets","baseRef":"main","headRepo":"acme/widgets","headRef":"pr-branch","headSHA":"abc123","state":"open"}`))
	})
	client := &BrokerForgeClient{
		BaseURL:     server.URL,
		TokenSource: NewStaticBrokerTokenSource([]byte("valid-token")),
		HTTP:        server.Client(),
	}
	pullRequest, err := client.ReadPullRequest(context.Background(), "acme/widgets", 7)
	if err != nil {
		t.Fatal(err)
	}
	if operation != "read-pull-request" {
		t.Fatalf("operation = %q, want the closed read capability", operation)
	}
	if !strings.Contains(arguments, `"repo":"acme/widgets"`) || !strings.Contains(arguments, `"number":7`) {
		t.Fatalf("arguments = %q, want the repository and the number", arguments)
	}
	if pullRequest.Number != 7 || pullRequest.BaseRepo != "acme/widgets" || pullRequest.HeadSHA != "abc123" {
		t.Fatalf("pull request = %#v, want the confirmed record", pullRequest)
	}
}

// A record that names another pull request, or no repository at all, is
// malformed: the caller must not act on somebody else's request.
func TestBrokerForgeReadPullRequestRejectsAForeignRecord(t *testing.T) {
	cases := []struct {
		name   string
		answer string
	}{
		{"another number", `{"number":8,"baseRepo":"acme/widgets","baseRef":"main"}`},
		{"no repository", `{"number":7,"baseRef":"main"}`},
		{"inconsistent repository", `{"number":7,"repo":"acme/other","baseRepo":"acme/widgets","baseRef":"main"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := leaseServer(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(tc.answer))
			})
			client := &BrokerForgeClient{
				BaseURL:     server.URL,
				TokenSource: NewStaticBrokerTokenSource([]byte("valid-token")),
				HTTP:        server.Client(),
			}
			if _, err := client.ReadPullRequest(context.Background(), "acme/widgets", 7); err == nil {
				t.Fatal("a foreign record was accepted")
			}
		})
	}
}

// The pull-request read satisfies the pre-flight's forge reader seam.
var _ PreflightForgeReader = (*BrokerForgeClient)(nil)

// The broker client satisfies the pre-flight's broker seam.
var _ PreflightBroker = (*BrokerClient)(nil)

// The lease sentinels are distinct verdicts.
func TestLeaseSentinelsAreDistinct(t *testing.T) {
	if errors.Is(ErrLeaseMoved, ErrLeaseNotAuthorized) || errors.Is(ErrLeaseNotAuthorized, ErrLeaseMoved) {
		t.Fatal("the lease sentinels are not distinct")
	}
	if !strings.Contains(ErrLeaseMoved.Error(), "moved") || !strings.Contains(ErrLeaseNotAuthorized.Error(), "authorized") {
		t.Fatalf("sentinels = %q / %q", ErrLeaseMoved, ErrLeaseNotAuthorized)
	}
}

// The forge record's identity is what the pre-flight reads.
func TestPreflightForgeReaderReturnsTheConfirmedRecord(t *testing.T) {
	reader := &fakeForgeReader{records: []forge.PullRequest{{Number: 7, BaseRepo: "acme/widgets"}}}
	pullRequest, err := reader.ReadPullRequest(context.Background(), "acme/widgets", 7)
	if err != nil {
		t.Fatal(err)
	}
	if pullRequest.Number != 7 {
		t.Fatalf("pull request = %#v, want the recorded one", pullRequest)
	}
}
