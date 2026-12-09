package github

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/misospace/courier/internal/controller"
)

// The observer's PR feedback read (#1025): the review state of one pull
// request head is classified through the registry-selected forge capability,
// reviews only, and every incomplete read — invalid input, unsupported
// capability, or failed listing — surfaces as an error so the caller fails
// closed instead of inferring a verdict.

func feedbackObserverWithReviews(t *testing.T, reviews string) (Observer, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/repos/acme/widgets/pulls/7/reviews" {
			t.Errorf("unexpected request %s %s: PRFeedback reads reviews only", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, reviews)
	}))
	client, err := NewClient(server.URL, "token")
	if err != nil {
		server.Close()
		t.Fatalf("build client: %v", err)
	}
	return Observer{Client: client}, server
}

func TestObserverPRFeedbackChangesRequestedOnHeadIsUnresolved(t *testing.T) {
	const head = "cafe1234cafe1234cafe1234cafe1234cafe1234"
	reviews := `[{"id":1,"state":"CHANGES_REQUESTED","body":"manage the lane","submitted_at":"2026-02-03T04:05:06Z","commit_id":"` + head + `","user":{"login":"octocat"}}]`
	observer, server := feedbackObserverWithReviews(t, reviews)
	defer server.Close()
	evidence, err := observer.PRFeedback(context.Background(), "acme/widgets", 7, head)
	if err != nil {
		t.Fatalf("PRFeedback() error = %v, want a classified reading", err)
	}
	if evidence.Verdict != controller.PRFeedbackUnresolved {
		t.Fatalf("Verdict = %q, want %q", evidence.Verdict, controller.PRFeedbackUnresolved)
	}
	if strings.TrimSpace(evidence.Evidence) == "" {
		t.Fatal("Evidence is empty, want bounded non-empty text")
	}
}

func TestObserverPRFeedbackChangesRequestedOnlyOnOlderCommitIsResolved(t *testing.T) {
	const head = "cafe1234cafe1234cafe1234cafe1234cafe1234"
	const older = "beef1234beef1234beef1234beef1234beef1234"
	reviews := `[{"id":1,"state":"CHANGES_REQUESTED","body":"manage the lane","submitted_at":"2026-02-03T04:05:06Z","commit_id":"` + older + `","user":{"login":"octocat"}},{"id":2,"state":"APPROVED","body":"lgtm","submitted_at":"2026-02-04T04:05:06Z","commit_id":"` + head + `","user":{"login":"approver"}}]`
	observer, server := feedbackObserverWithReviews(t, reviews)
	defer server.Close()
	evidence, err := observer.PRFeedback(context.Background(), "acme/widgets", 7, head)
	if err != nil {
		t.Fatalf("PRFeedback() error = %v, want a classified reading", err)
	}
	if evidence.Verdict != controller.PRFeedbackResolved {
		t.Fatalf("Verdict = %q, want %q", evidence.Verdict, controller.PRFeedbackResolved)
	}
	if strings.TrimSpace(evidence.Evidence) == "" {
		t.Fatal("Evidence is empty, want bounded non-empty text")
	}
}

func TestObserverPRFeedbackChangesRequestedWithoutCommitFailsClosed(t *testing.T) {
	const head = "cafe1234cafe1234cafe1234cafe1234cafe1234"
	// A changes-requested review whose commit GitHub does not report cannot
	// be proven stale, so the reading fails closed as unresolved.
	reviews := `[{"id":1,"state":"CHANGES_REQUESTED","body":"manage the lane","submitted_at":"2026-02-03T04:05:06Z","user":{"login":"octocat"}}]`
	observer, server := feedbackObserverWithReviews(t, reviews)
	defer server.Close()
	evidence, err := observer.PRFeedback(context.Background(), "acme/widgets", 7, head)
	if err != nil {
		t.Fatalf("PRFeedback() error = %v, want a classified reading", err)
	}
	if evidence.Verdict != controller.PRFeedbackUnresolved {
		t.Fatalf("Verdict = %q, want %q", evidence.Verdict, controller.PRFeedbackUnresolved)
	}
	if strings.TrimSpace(evidence.Evidence) == "" {
		t.Fatal("Evidence is empty, want bounded non-empty text")
	}
}

func TestObserverPRFeedbackReadErrorFailsClosed(t *testing.T) {
	const head = "cafe1234cafe1234cafe1234cafe1234cafe1234"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, `{"message":"boom"}`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatalf("build client: %v", err)
	}
	evidence, err := (Observer{Client: client}).PRFeedback(context.Background(), "acme/widgets", 7, head)
	if err == nil {
		t.Fatal("PRFeedback() error = nil, want the failed read to surface")
	}
	if evidence.Verdict != "" || evidence.Evidence != "" {
		t.Fatalf("PRFeedback() = %#v, want no verdict on a failed read", evidence)
	}
}

func TestObserverPRFeedbackInvalidInputsError(t *testing.T) {
	const head = "cafe1234cafe1234cafe1234cafe1234cafe1234"
	observer, server := feedbackObserverWithReviews(t, `[]`)
	defer server.Close()
	for _, tc := range []struct {
		name    string
		repo    string
		number  int
		headSHA string
	}{
		{"empty repo", "", 7, head},
		{"whitespace repo", "   ", 7, head},
		{"zero number", "acme/widgets", 0, head},
		{"negative number", "acme/widgets", -1, head},
		{"empty head", "acme/widgets", 7, ""},
		{"whitespace head", "acme/widgets", 7, "   "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evidence, err := observer.PRFeedback(context.Background(), tc.repo, tc.number, tc.headSHA)
			if err == nil {
				t.Fatal("PRFeedback() error = nil, want an error for invalid input")
			}
			if evidence.Verdict != "" || evidence.Evidence != "" {
				t.Fatalf("PRFeedback() = %#v, want no evidence on invalid input", evidence)
			}
		})
	}
}
