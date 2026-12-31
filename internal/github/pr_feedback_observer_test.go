package github

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/misospace/courier/internal/controller"
	"github.com/misospace/courier/internal/forge"
)

// The observer's PR feedback read (#1025): the review state of one pull
// request head is classified through the registry-selected forge capability
// from the review listing plus the conversation and inline-comment listings,
// so a fresh inline or conversation comment cannot be suppressed as resolved.
// The reading must be complete and current: a listing that hit the page cap or
// a head that moved past the observed head is an error, and every incomplete
// read — invalid input, unsupported capability, or failed listing — surfaces as
// an error so the caller fails closed instead of inferring a verdict.

const feedbackHead = "cafe1234cafe1234cafe1234cafe1234cafe1234"

func feedbackReviews(states ...[2]string) string {
	reviews := make([]map[string]any, 0, len(states))
	for i, entry := range states {
		reviews = append(reviews, map[string]any{
			"id":                 i + 1,
			"state":              entry[0],
			"body":               "feedback body",
			"submitted_at":       fmt.Sprintf("2026-02-0%dT04:05:06Z", (i%9)+1),
			"commit_id":          feedbackHead,
			"author_association": "MEMBER",
			"user":               map[string]string{"login": entry[1]},
		})
	}
	out, err := json.Marshal(reviews)
	if err != nil {
		panic(err)
	}
	return string(out)
}

func feedbackPullResponse(headSHA string) string {
	return `{"number":7,"state":"open","head":{"sha":"` + headSHA + `","ref":"agent/run","repo":{"full_name":"acme/widgets"}},"base":{"repo":{"full_name":"acme/widgets"},"ref":"main"}}`
}

// feedbackComment renders one conversation or inline comment from GitHub.
func feedbackComment(id int, author, createdAt string) map[string]any {
	return map[string]any{
		"id":         id,
		"body":       "feedback body",
		"created_at": createdAt,
		"user":       map[string]string{"login": author},
	}
}

// feedbackObserver serves one reviews body, the pull request head, and empty
// conversation and inline-comment listings.
func feedbackObserver(t *testing.T, reviews string, headSHA string) (Observer, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/pulls/7/reviews":
			fmt.Fprint(w, reviews)
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/issues/7/comments",
			r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/pulls/7/comments":
			fmt.Fprint(w, `[]`)
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/pulls/7":
			fmt.Fprint(w, feedbackPullResponse(headSHA))
		default:
			t.Errorf("unexpected request %s %s: PRFeedback reads reviews, the pull request head, and both comment listings", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	client, err := NewClient(server.URL, "token")
	if err != nil {
		server.Close()
		t.Fatalf("build client: %v", err)
	}
	return Observer{Client: client}, server
}

func TestObserverPRFeedbackChangesRequestedIsUnresolved(t *testing.T) {
	observer, server := feedbackObserver(t, feedbackReviews([2]string{"CHANGES_REQUESTED", "octocat"}), feedbackHead)
	defer server.Close()
	evidence, err := observer.PRFeedback(context.Background(), "acme/widgets", 7, feedbackHead, controller.PRFeedbackNotices{})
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

func TestObserverPRFeedbackHumanApprovalIsResolved(t *testing.T) {
	observer, server := feedbackObserver(t, feedbackReviews([2]string{"COMMENTED", "octocat"}, [2]string{"APPROVED", "maintainer"}), feedbackHead)
	defer server.Close()
	evidence, err := observer.PRFeedback(context.Background(), "acme/widgets", 7, feedbackHead, controller.PRFeedbackNotices{})
	if err != nil {
		t.Fatalf("PRFeedback() error = %v, want a classified reading", err)
	}
	if evidence.Verdict != controller.PRFeedbackResolved {
		t.Fatalf("Verdict = %q, want %q", evidence.Verdict, controller.PRFeedbackResolved)
	}
}

// Review authority rides on the attribution the forge reports: an approval
// whose author_association carries no repository relationship fails closed,
// even when the login looks human and the head is current.
func TestObserverPRFeedbackUnattributedApprovalIsUnknown(t *testing.T) {
	reviews := `[{"id":1,"state":"APPROVED","body":"feedback body","submitted_at":"2026-02-01T04:05:06Z","commit_id":"` + feedbackHead + `","author_association":"NONE","user":{"login":"maintainer"}}]`
	observer, server := feedbackObserver(t, reviews, feedbackHead)
	defer server.Close()
	evidence, err := observer.PRFeedback(context.Background(), "acme/widgets", 7, feedbackHead, controller.PRFeedbackNotices{})
	if err != nil {
		t.Fatalf("PRFeedback() error = %v, want a classified reading", err)
	}
	if evidence.Verdict != controller.PRFeedbackUnknown {
		t.Fatalf("Verdict = %q, want %q", evidence.Verdict, controller.PRFeedbackUnknown)
	}
}

// A fresh review comment with no decision is the exact trigger shape #1025
// hands out; the reading must report unknown, never settle as resolved.
func TestObserverPRFeedbackFreshCommentWithoutDecisionIsUnknown(t *testing.T) {
	observer, server := feedbackObserver(t, feedbackReviews([2]string{"COMMENTED", "octocat"}), feedbackHead)
	defer server.Close()
	evidence, err := observer.PRFeedback(context.Background(), "acme/widgets", 7, feedbackHead, controller.PRFeedbackNotices{})
	if err != nil {
		t.Fatalf("PRFeedback() error = %v, want a classified reading", err)
	}
	if evidence.Verdict != controller.PRFeedbackUnknown {
		t.Fatalf("Verdict = %q, want %q", evidence.Verdict, controller.PRFeedbackUnknown)
	}
}

// feedbackCommentsObserver serves an approval on the observed head plus the
// supplied conversation and inline-comment listings.
func feedbackCommentsObserver(t *testing.T, issueComments, reviewComments string) (Observer, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/pulls/7/reviews":
			fmt.Fprint(w, feedbackReviews([2]string{"APPROVED", "maintainer"}))
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/issues/7/comments":
			fmt.Fprint(w, issueComments)
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/pulls/7/comments":
			fmt.Fprint(w, reviewComments)
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/pulls/7":
			fmt.Fprint(w, feedbackPullResponse(feedbackHead))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	client, err := NewClient(server.URL, "token")
	if err != nil {
		server.Close()
		t.Fatalf("build client: %v", err)
	}
	return Observer{Client: client}, server
}

// A human conversation comment newer than the head approval is unaddressed
// feedback the review listing alone would miss; the reading stays unknown.
func TestObserverPRFeedbackNewerConversationCommentIsUnknown(t *testing.T) {
	comment, err := json.Marshal([]map[string]any{feedbackComment(1, "octocat", "2026-02-05T04:05:06Z")})
	if err != nil {
		t.Fatal(err)
	}
	observer, server := feedbackCommentsObserver(t, string(comment), `[]`)
	defer server.Close()
	evidence, err := observer.PRFeedback(context.Background(), "acme/widgets", 7, feedbackHead, controller.PRFeedbackNotices{})
	if err != nil {
		t.Fatalf("PRFeedback() error = %v, want a classified reading", err)
	}
	if evidence.Verdict != controller.PRFeedbackUnknown {
		t.Fatalf("Verdict = %q, want %q", evidence.Verdict, controller.PRFeedbackUnknown)
	}
}

// A human inline comment newer than the head approval likewise stays unknown.
func TestObserverPRFeedbackNewerInlineCommentIsUnknown(t *testing.T) {
	comment, err := json.Marshal([]map[string]any{feedbackComment(1, "octocat", "2026-02-05T04:05:06Z")})
	if err != nil {
		t.Fatal(err)
	}
	observer, server := feedbackCommentsObserver(t, `[]`, string(comment))
	defer server.Close()
	evidence, err := observer.PRFeedback(context.Background(), "acme/widgets", 7, feedbackHead, controller.PRFeedbackNotices{})
	if err != nil {
		t.Fatalf("PRFeedback() error = %v, want a classified reading", err)
	}
	if evidence.Verdict != controller.PRFeedbackUnknown {
		t.Fatalf("Verdict = %q, want %q", evidence.Verdict, controller.PRFeedbackUnknown)
	}
}

// A newer bot comment may itself be the actionable trigger for the handed-out
// item, so it fails closed rather than being certified as addressed.
func TestObserverPRFeedbackNewerBotCommentIsUnknown(t *testing.T) {
	comment, err := json.Marshal([]map[string]any{feedbackComment(1, "review-bot[bot]", "2026-02-05T04:05:06Z")})
	if err != nil {
		t.Fatal(err)
	}
	observer, server := feedbackCommentsObserver(t, string(comment), `[]`)
	defer server.Close()
	evidence, err := observer.PRFeedback(context.Background(), "acme/widgets", 7, feedbackHead, controller.PRFeedbackNotices{})
	if err != nil {
		t.Fatalf("PRFeedback() error = %v, want a classified reading", err)
	}
	if evidence.Verdict != controller.PRFeedbackUnknown {
		t.Fatalf("Verdict = %q, want %q", evidence.Verdict, controller.PRFeedbackUnknown)
	}
}

// The head must still be current at decision time: a retry whose reviews were
// read against a since-moved head cannot certify stale evidence.
func TestObserverPRFeedbackHeadMovedFailsClosed(t *testing.T) {
	observer, server := feedbackObserver(t, feedbackReviews([2]string{"APPROVED", "maintainer"}), "beef1234beef1234beef1234beef1234beef1234")
	defer server.Close()
	evidence, err := observer.PRFeedback(context.Background(), "acme/widgets", 7, feedbackHead, controller.PRFeedbackNotices{})
	if err == nil {
		t.Fatal("PRFeedback() error = nil, want the moved head to fail closed")
	}
	if evidence.Verdict != "" || evidence.Evidence != "" {
		t.Fatalf("PRFeedback() = %#v, want no verdict on a stale reading", evidence)
	}
}

// A commit arriving while the conversation or inline-comment listings are
// being read moves the head after the reviews were read. The head currency
// check runs after those listings, so the stale reading fails closed instead
// of settling on the earlier approval.
func TestObserverPRFeedbackHeadMovedDuringCommentListingsFailsClosed(t *testing.T) {
	var commentReads int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/repos/acme/widgets/pulls/7/reviews":
			fmt.Fprint(w, feedbackReviews([2]string{"APPROVED", "maintainer"}))
		case "/repos/acme/widgets/issues/7/comments", "/repos/acme/widgets/pulls/7/comments":
			commentReads++
			fmt.Fprint(w, `[]`)
		case "/repos/acme/widgets/pulls/7":
			if commentReads >= 2 {
				fmt.Fprint(w, feedbackPullResponse("beef1234beef1234beef1234beef1234beef1234"))
			} else {
				fmt.Fprint(w, feedbackPullResponse(feedbackHead))
			}
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatalf("build client: %v", err)
	}
	evidence, err := (Observer{Client: client}).PRFeedback(context.Background(), "acme/widgets", 7, feedbackHead, controller.PRFeedbackNotices{})
	if err == nil {
		t.Fatal("PRFeedback() error = nil, want the head that moved during the listings to fail closed")
	}
	if evidence.Verdict != "" || evidence.Evidence != "" {
		t.Fatalf("PRFeedback() = %#v, want no verdict on a stale reading", evidence)
	}
}

// GitHub returns success after the capped pages: a full-cap listing hides
// every review beyond it, so the authoritative reading must error instead of
// classifying the partial view.
func TestObserverPRFeedbackCappedListingFailsClosed(t *testing.T) {
	page := func(first int) string {
		entries := make([]map[string]any, 0, 100)
		for i := 0; i < 100; i++ {
			entries = append(entries, map[string]any{
				"id":           first + i,
				"state":        "APPROVED",
				"body":         "lgtm",
				"submitted_at": "2026-02-03T04:05:06Z",
				"commit_id":    feedbackHead,
				"user":         map[string]string{"login": fmt.Sprintf("approver-%d", first+i)},
			})
		}
		out, err := json.Marshal(entries)
		if err != nil {
			panic(err)
		}
		return string(out)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/repos/acme/widgets/pulls/7/reviews" {
			fmt.Fprint(w, page(0))
			return
		}
		t.Errorf("unexpected request %s %s: a capped listing must fail before the head read", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatalf("build client: %v", err)
	}
	evidence, err := (Observer{Client: client}).PRFeedback(context.Background(), "acme/widgets", 7, feedbackHead, controller.PRFeedbackNotices{})
	if err == nil {
		t.Fatal("PRFeedback() error = nil, want the capped listing to fail closed")
	}
	if evidence.Verdict != "" || evidence.Evidence != "" {
		t.Fatalf("PRFeedback() = %#v, want no verdict on a capped listing", evidence)
	}
}

// A capped conversation or inline-comment listing hides every comment beyond
// the cap, so a newer human reply could be unseen; the reading must error
// instead of certifying resolution from a partial view.
func TestObserverPRFeedbackCappedCommentListingFailsClosed(t *testing.T) {
	fullPage := func() string {
		entries := make([]map[string]any, 0, 100)
		for i := 0; i < 100; i++ {
			entries = append(entries, feedbackComment(i, "reviewer", "2026-02-01T04:05:06Z"))
		}
		out, err := json.Marshal(entries)
		if err != nil {
			panic(err)
		}
		return string(out)
	}
	for _, path := range []string{
		"/repos/acme/widgets/issues/7/comments",
		"/repos/acme/widgets/pulls/7/comments",
	} {
		t.Run(path, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/repos/acme/widgets/pulls/7/reviews":
					fmt.Fprint(w, feedbackReviews([2]string{"APPROVED", "maintainer"}))
				case "/repos/acme/widgets/pulls/7":
					fmt.Fprint(w, feedbackPullResponse(feedbackHead))
				case path:
					fmt.Fprint(w, fullPage())
				default:
					fmt.Fprint(w, `[]`)
				}
			}))
			defer server.Close()
			client, err := NewClient(server.URL, "token")
			if err != nil {
				t.Fatalf("build client: %v", err)
			}
			evidence, err := (Observer{Client: client}).PRFeedback(context.Background(), "acme/widgets", 7, feedbackHead, controller.PRFeedbackNotices{})
			if err == nil {
				t.Fatal("PRFeedback() error = nil, want a capped comment listing to fail closed")
			}
			if evidence.Verdict != "" || evidence.Evidence != "" {
				t.Fatalf("PRFeedback() = %#v, want no verdict on a capped comment listing", evidence)
			}
		})
	}
}

func TestObserverPRFeedbackReadErrorFailsClosed(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, `{"message":"boom"}`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "token")
	if err != nil {
		t.Fatalf("build client: %v", err)
	}
	evidence, err := (Observer{Client: client}).PRFeedback(context.Background(), "acme/widgets", 7, feedbackHead, controller.PRFeedbackNotices{})
	if err == nil {
		t.Fatal("PRFeedback() error = nil, want the failed read to surface")
	}
	if evidence.Verdict != "" || evidence.Evidence != "" {
		t.Fatalf("PRFeedback() = %#v, want no verdict on a failed read", evidence)
	}
}

func TestObserverPRFeedbackInvalidInputsError(t *testing.T) {
	observer, server := feedbackObserver(t, `[]`, feedbackHead)
	defer server.Close()
	for _, tc := range []struct {
		name    string
		repo    string
		number  int
		headSHA string
	}{
		{"empty repo", "", 7, feedbackHead},
		{"whitespace repo", "   ", 7, feedbackHead},
		{"zero number", "acme/widgets", 0, feedbackHead},
		{"negative number", "acme/widgets", -1, feedbackHead},
		{"empty head", "acme/widgets", 7, ""},
		{"whitespace head", "acme/widgets", 7, "   "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evidence, err := observer.PRFeedback(context.Background(), tc.repo, tc.number, tc.headSHA, controller.PRFeedbackNotices{})
			if err == nil {
				t.Fatal("PRFeedback() error = nil, want an error for invalid input")
			}
			if evidence.Verdict != "" || evidence.Evidence != "" {
				t.Fatalf("PRFeedback() = %#v, want no evidence on invalid input", evidence)
			}
		})
	}
}

// timelineFeedbackObserver serves the #1117 regression timeline through the
// forge capability: the trusted reviewer's two dismissed change requests, the
// approval on the observed head, the worker reply, the old thread's and the
// approval's informational inline comments, and the pull request identity
// carrying prAuthor as its forge-reported author.
func timelineFeedbackObserver(t *testing.T, prAuthor string) (Observer, *httptest.Server) {
	t.Helper()
	const (
		repo      = "misospace/musebridge"
		number    = 359
		head      = "fc3552d514f9470305b7edb0e7eb8fc60a8ea4f4"
		priorHead = "16f56db691ad7fda08bcf89592040f65f9e38aae"
		reviewer  = "its-saffron[bot]"
	)
	reviews, err := json.Marshal([]map[string]any{
		{"id": 1, "state": "DISMISSED", "body": "the eBay field group is wrong", "submitted_at": "2026-12-19T01:52:00Z", "commit_id": "9988776655443322110099887766554433221100", "author_association": "NONE", "user": map[string]string{"login": reviewer}},
		{"id": 2, "state": "DISMISSED", "body": "the eBay field group is wrong", "submitted_at": "2026-12-19T02:38:17Z", "commit_id": priorHead, "author_association": "NONE", "user": map[string]string{"login": reviewer}},
		{"id": 3, "state": "APPROVED", "body": "the original objection does not apply to this head; one informational finding", "submitted_at": "2026-12-19T03:44:20Z", "commit_id": head, "author_association": "NONE", "user": map[string]string{"login": reviewer}},
	})
	if err != nil {
		t.Fatal(err)
	}
	issueComments, err := json.Marshal([]map[string]any{feedbackComment(10, "courier-local-fast[bot]", "2026-12-19T03:38:57Z")})
	if err != nil {
		t.Fatal(err)
	}
	reviewComments, err := json.Marshal([]map[string]any{
		feedbackComment(20, reviewer, "2026-12-19T02:40:00Z"),
		feedbackComment(21, reviewer, "2026-12-19T03:44:20Z"),
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/misospace/musebridge/pulls/359/reviews":
			fmt.Fprint(w, string(reviews))
		case r.Method == http.MethodGet && r.URL.Path == "/repos/misospace/musebridge/issues/359/comments":
			fmt.Fprint(w, string(issueComments))
		case r.Method == http.MethodGet && r.URL.Path == "/repos/misospace/musebridge/pulls/359/comments":
			fmt.Fprint(w, string(reviewComments))
		case r.Method == http.MethodGet && r.URL.Path == "/repos/misospace/musebridge/pulls/359":
			fmt.Fprint(w, `{"number":359,"state":"open","head":{"sha":"`+head+`","ref":"agent/run","repo":{"full_name":"`+repo+`"}},"base":{"repo":{"full_name":"`+repo+`"},"ref":"main"},"user":{"login":"`+prAuthor+`"}}`)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	client, err := NewClient(server.URL, "token")
	if err != nil {
		server.Close()
		t.Fatalf("build client: %v", err)
	}
	return Observer{Client: client}, server
}

// The #1117 regression timeline through the forge capability: with the opt-in
// policy the trusted reviewer's head-correlated approval resolves the reading;
// without it the human-only default reports unknown; and a trusted reviewer
// that is the pull request's own author never settles, whatever the policy
// says.
func TestObserverPRFeedbackTrustedReviewerTimeline(t *testing.T) {
	const (
		repo      = "misospace/musebridge"
		head      = "fc3552d514f9470305b7edb0e7eb8fc60a8ea4f4"
		reviewer  = "its-saffron[bot]"
		runAuthor = "courier-local-fast[bot]"
	)
	policy, err := controller.NewTrustedReviewerPolicy([]string{repo + "=" + reviewer})
	if err != nil {
		t.Fatalf("NewTrustedReviewerPolicy: %v", err)
	}
	tests := []struct {
		name    string
		author  string
		policy  *controller.TrustedReviewerPolicy
		want    controller.PRFeedbackVerdict
		wantIn  string
		wantErr bool
	}{
		{
			name:   "trusted reviewer approval on the observed head resolves",
			author: runAuthor,
			policy: policy,
			want:   controller.PRFeedbackResolved,
			wantIn: "1 approval(s)",
		},
		{
			name:   "without the policy the human-only default reports unknown",
			author: runAuthor,
			want:   controller.PRFeedbackUnknown,
			wantIn: "approval not attributable to a human reviewer",
		},
		{
			name:   "a trusted reviewer that authored the pull request is self-approval",
			author: reviewer,
			policy: policy,
			want:   controller.PRFeedbackUnknown,
			wantIn: "approval from the pull request's own author",
		},
		{
			name:   "an unreported pull request author cannot be ruled out",
			author: "",
			policy: policy,
			want:   controller.PRFeedbackUnknown,
			wantIn: "pull request author unreported",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			observer, server := timelineFeedbackObserver(t, tt.author)
			defer server.Close()
			observer.TrustedReviewers = tt.policy
			evidence, err := observer.PRFeedback(context.Background(), repo, 359, head, controller.PRFeedbackNotices{})
			if tt.wantErr {
				if err == nil {
					t.Fatal("PRFeedback() error = nil, want an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("PRFeedback() error = %v, want a classified reading", err)
			}
			if evidence.Verdict != tt.want {
				t.Fatalf("Verdict = %q, want %q (evidence: %s)", evidence.Verdict, tt.want, evidence.Evidence)
			}
			if tt.wantIn != "" && !strings.Contains(evidence.Evidence, tt.wantIn) {
				t.Fatalf("Evidence = %q, want it to carry %q", evidence.Evidence, tt.wantIn)
			}
		})
	}
}

// The #1118 shape through the observer's read: comment-only reviewer questions
// answered by the pull request's forge-reported author classify as
// answered-questions, and the reading routes the declared no-change settlement
// to its bounded reviewer follow-up. An unanswered round keeps the unknown
// verdict.
func TestObserverPRFeedbackAnsweredQuestions(t *testing.T) {
	const runAuthor = "courier-worker[bot]"
	reviews := `[{"id":1,"state":"COMMENTED","body":"does the settlement deferral window stay bounded?","submitted_at":"2026-02-01T04:05:06Z","commit_id":"` + feedbackHead + `","author_association":"NONE","user":{"login":"pr-reviewer[bot]"}}]`
	answers, err := json.Marshal([]map[string]any{feedbackComment(1, runAuthor, "2026-02-02T04:05:06Z")})
	if err != nil {
		t.Fatal(err)
	}
	pull := `{"number":7,"state":"open","head":{"sha":"` + feedbackHead + `","ref":"agent/run","repo":{"full_name":"acme/widgets"}},"base":{"repo":{"full_name":"acme/widgets"},"ref":"main"},"user":{"login":"` + runAuthor + `"}}`
	serve := func(issueComments string) (Observer, *httptest.Server) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/pulls/7/reviews":
				fmt.Fprint(w, reviews)
			case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/issues/7/comments":
				fmt.Fprint(w, issueComments)
			case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/pulls/7/comments":
				fmt.Fprint(w, `[]`)
			case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/pulls/7":
				fmt.Fprint(w, pull)
			default:
				t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		client, err := NewClient(server.URL, "token")
		if err != nil {
			server.Close()
			t.Fatalf("build client: %v", err)
		}
		return Observer{Client: client}, server
	}

	t.Run("questions answered by the author are answered-questions", func(t *testing.T) {
		observer, server := serve(string(answers))
		defer server.Close()
		evidence, err := observer.PRFeedback(context.Background(), "acme/widgets", 7, feedbackHead, controller.PRFeedbackNotices{})
		if err != nil {
			t.Fatalf("PRFeedback() error = %v, want a classified reading", err)
		}
		if evidence.Verdict != controller.PRFeedbackAnsweredQuestions {
			t.Fatalf("Verdict = %q, want %q (evidence: %s)", evidence.Verdict, controller.PRFeedbackAnsweredQuestions, evidence.Evidence)
		}
	})

	t.Run("unanswered questions stay unknown", func(t *testing.T) {
		observer, server := serve(`[]`)
		defer server.Close()
		evidence, err := observer.PRFeedback(context.Background(), "acme/widgets", 7, feedbackHead, controller.PRFeedbackNotices{})
		if err != nil {
			t.Fatalf("PRFeedback() error = %v, want a classified reading", err)
		}
		if evidence.Verdict != controller.PRFeedbackUnknown {
			t.Fatalf("Verdict = %q, want %q", evidence.Verdict, controller.PRFeedbackUnknown)
		}
	})
}

// bindingFeedbackTransport answers the PR-feedback reads of two repositories
// under one owner that the registry routes to different endpoints: every
// endpoint reports the same approval by the same login on the observed head,
// and the transport records the host each read went to.
type bindingFeedbackTransport struct {
	hosts []string
}

func (t *bindingFeedbackTransport) Do(req *http.Request) (*http.Response, error) {
	t.hosts = append(t.hosts, req.URL.Host)
	body := `{}`
	path := req.URL.Path
	for _, repo := range []string{"acme/primary-widgets", "acme/mirror-widgets"} {
		switch {
		case strings.HasSuffix(path, "/repos/"+repo+"/pulls/7/reviews"):
			body = bindingFeedbackReviews()
		case strings.HasSuffix(path, "/repos/"+repo+"/pulls/7"):
			body = bindingFeedbackPull(repo)
		case strings.HasSuffix(path, "/repos/"+repo+"/issues/7/comments"),
			strings.HasSuffix(path, "/repos/"+repo+"/pulls/7/comments"):
			body = `[]`
		}
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}, nil
}

// bindingFeedbackReviews is one approval by the global-trust login on the
// observed head, attributed to no repository relationship: only the trust
// policy can carry it.
func bindingFeedbackReviews() string {
	reviews, err := json.Marshal([]map[string]any{
		{"id": 1, "state": "APPROVED", "body": "feedback body", "submitted_at": "2026-02-03T04:05:06Z", "commit_id": feedbackHead, "author_association": "NONE", "user": map[string]string{"login": "review-bot[bot]"}},
	})
	if err != nil {
		panic(err)
	}
	return string(reviews)
}

// bindingFeedbackPull is the head read: the observed head, still current,
// authored by an account independent of the trusted login.
func bindingFeedbackPull(repo string) string {
	return `{"number":7,"state":"open","head":{"sha":"` + feedbackHead + `","ref":"agent/run","repo":{"full_name":"` + repo + `"}},"base":{"repo":{"full_name":"` + repo + `"},"ref":"main"},"user":{"login":"courier-worker[bot]"}}`
}

// bindingFeedbackRegistry routes the two repositories under the same owner to
// two endpoints: "primary" serves acme/primary-widgets and "mirror" serves
// acme/mirror-widgets, each on its own host.
func bindingFeedbackRegistry(t *testing.T) *forge.Registry {
	t.Helper()
	providers := `{"providers":[` +
		`{"name":"primary","type":"github","endpoint":"https://primary.test/api/v3","credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["acme/primary-widgets"]},` +
		`{"name":"mirror","type":"github","endpoint":"https://mirror.test/api/v3","credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["acme/mirror-widgets"]}` +
		`]}`
	registry, err := forge.Load([]byte(providers), "github")
	if err != nil {
		t.Fatalf("load registry: %v", err)
	}
	return registry
}

// TestObserverPRFeedbackGlobalTrustRegistrationBinding is the #1180 forge-
// binding regression: the deployment routes two repositories under the same
// owner name to different forge endpoints, and the global trust posture is
// bound to one registration. The posture settles the approval read through
// the bound registration — including for a repository the policy never names
// — and never settles the approval read through the other registration, where
// the same login names a different account that the operator never configured
// as the reviewer.
func TestObserverPRFeedbackGlobalTrustRegistrationBinding(t *testing.T) {
	const bot = "review-bot[bot]"
	var nilPolicy *controller.TrustedReviewerPolicy
	primary, err := nilPolicy.WithGlobalTrust("acme", bot, "primary")
	if err != nil {
		t.Fatalf("WithGlobalTrust: %v", err)
	}
	mirror, err := nilPolicy.WithGlobalTrust("acme", bot, "mirror")
	if err != nil {
		t.Fatalf("WithGlobalTrust: %v", err)
	}
	tests := []struct {
		name     string
		repo     string
		policy   *controller.TrustedReviewerPolicy
		wantHost string
		want     controller.PRFeedbackVerdict
		wantIn   string
	}{
		{
			name:     "the bound registration settles the approval read through it",
			repo:     "acme/primary-widgets",
			policy:   primary,
			wantHost: "primary.test",
			want:     controller.PRFeedbackResolved,
			wantIn:   "1 approval(s)",
		},
		{
			name:     "the same login on another endpoint does not settle",
			repo:     "acme/mirror-widgets",
			policy:   primary,
			wantHost: "mirror.test",
			want:     controller.PRFeedbackUnknown,
			wantIn:   "approval not attributable to a human reviewer",
		},
		{
			name:     "the binding follows the declared registration",
			repo:     "acme/mirror-widgets",
			policy:   mirror,
			wantHost: "mirror.test",
			want:     controller.PRFeedbackResolved,
			wantIn:   "1 approval(s)",
		},
		{
			name:     "the bound registration does not settle through the other endpoint",
			repo:     "acme/primary-widgets",
			policy:   mirror,
			wantHost: "primary.test",
			want:     controller.PRFeedbackUnknown,
			wantIn:   "approval not attributable to a human reviewer",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			transport := &bindingFeedbackTransport{}
			client, err := New("token", transport)
			if err != nil {
				t.Fatalf("build client: %v", err)
			}
			observer := Observer{Client: client, Registrations: bindingFeedbackRegistry(t), TrustedReviewers: tt.policy}
			evidence, err := observer.PRFeedback(context.Background(), tt.repo, 7, feedbackHead, controller.PRFeedbackNotices{})
			if err != nil {
				t.Fatalf("PRFeedback() error = %v, want a classified reading", err)
			}
			if evidence.Verdict != tt.want {
				t.Fatalf("Verdict = %q, want %q (evidence: %s)", evidence.Verdict, tt.want, evidence.Evidence)
			}
			if tt.wantIn != "" && !strings.Contains(evidence.Evidence, tt.wantIn) {
				t.Fatalf("Evidence = %q, want it to carry %q", evidence.Evidence, tt.wantIn)
			}
			if len(transport.hosts) == 0 {
				t.Fatal("no reads recorded")
			}
			for _, host := range transport.hosts {
				if host != tt.wantHost {
					t.Fatalf("read went to %q, want the registration serving %s (%q)", host, tt.repo, tt.wantHost)
				}
			}
		})
	}
}

// TestObserverPRFeedbackLegacyTrustSettlement pins the #1180 legacy path: a
// deployment that loaded no forge provider registry has exactly one forge
// endpoint — the observer client's own destination — and its reads are served
// under the legacy registration. The global trust posture settles a
// registry-less read only when bound to that registration; a posture bound to
// any other registration — a registry key this deployment never loaded —
// never settles through it.
func TestObserverPRFeedbackLegacyTrustSettlement(t *testing.T) {
	const bot = "review-bot[bot]"
	var nilPolicy *controller.TrustedReviewerPolicy
	legacy, err := nilPolicy.WithGlobalTrust("acme", bot, forge.LegacyRegistration)
	if err != nil {
		t.Fatalf("WithGlobalTrust: %v", err)
	}
	other, err := nilPolicy.WithGlobalTrust("acme", bot, "ghe")
	if err != nil {
		t.Fatalf("WithGlobalTrust: %v", err)
	}
	tests := []struct {
		name   string
		policy *controller.TrustedReviewerPolicy
		want   controller.PRFeedbackVerdict
		wantIn string
	}{
		{
			name:   "a posture bound to the legacy registration settles the registry-less read",
			policy: legacy,
			want:   controller.PRFeedbackResolved,
			wantIn: "1 approval(s)",
		},
		{
			name:   "a posture bound to another registration never settles the registry-less read",
			policy: other,
			want:   controller.PRFeedbackUnknown,
			wantIn: "approval not attributable to a human reviewer",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/pulls/7/reviews":
					fmt.Fprint(w, bindingFeedbackReviews())
				case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/issues/7/comments",
					r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/pulls/7/comments":
					fmt.Fprint(w, `[]`)
				case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/pulls/7":
					fmt.Fprint(w, bindingFeedbackPull("acme/widgets"))
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			client, err := NewClient(server.URL, "token")
			if err != nil {
				t.Fatalf("build client: %v", err)
			}
			observer := Observer{Client: client, TrustedReviewers: tt.policy}
			evidence, err := observer.PRFeedback(context.Background(), "acme/widgets", 7, feedbackHead, controller.PRFeedbackNotices{})
			if err != nil {
				t.Fatalf("PRFeedback() error = %v, want a classified reading", err)
			}
			if evidence.Verdict != tt.want {
				t.Fatalf("Verdict = %q, want %q (evidence: %s)", evidence.Verdict, tt.want, evidence.Evidence)
			}
			if tt.wantIn != "" && !strings.Contains(evidence.Evidence, tt.wantIn) {
				t.Fatalf("Evidence = %q, want it to carry %q", evidence.Evidence, tt.wantIn)
			}
		})
	}
}

// TestObserverPRFeedbackLegacyNamedRegistrationSettles pins that the legacy
// sentinel is not a reserved name: when a registry IS loaded, a real
// registration legitimately named "legacy" is an ordinary registry key, and a
// posture bound to it settles through that registration's endpoint. The
// sentinel and the real key share a byte string, but they cannot cross-talk —
// the sentinel is only ever produced when no registry is loaded, and a
// registry-loaded read always carries the serving registration's own name.
func TestObserverPRFeedbackLegacyNamedRegistrationSettles(t *testing.T) {
	const bot = "review-bot[bot]"
	providers := `{"providers":[` +
		`{"name":"legacy","type":"github","endpoint":"https://legacy.test/api/v3","credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["acme/*"]}` +
		`]}`
	registry, err := forge.Load([]byte(providers), "github")
	if err != nil {
		t.Fatalf("load registry: %v", err)
	}
	var nilPolicy *controller.TrustedReviewerPolicy
	policy, err := nilPolicy.WithGlobalTrust("acme", bot, "legacy")
	if err != nil {
		t.Fatalf("WithGlobalTrust: %v", err)
	}
	transport := &bindingFeedbackTransport{}
	client, err := New("token", transport)
	if err != nil {
		t.Fatalf("build client: %v", err)
	}
	observer := Observer{Client: client, Registrations: registry, TrustedReviewers: policy}
	evidence, err := observer.PRFeedback(context.Background(), "acme/primary-widgets", 7, feedbackHead, controller.PRFeedbackNotices{})
	if err != nil {
		t.Fatalf("PRFeedback() error = %v, want a classified reading", err)
	}
	if evidence.Verdict != controller.PRFeedbackResolved {
		t.Fatalf("Verdict = %q, want %q (evidence: %s)", evidence.Verdict, controller.PRFeedbackResolved, evidence.Evidence)
	}
	if !strings.Contains(evidence.Evidence, "1 approval(s)") {
		t.Fatalf("Evidence = %q, want it to carry %q", evidence.Evidence, "1 approval(s)")
	}
	if len(transport.hosts) == 0 || transport.hosts[0] != "legacy.test" {
		t.Fatalf("read went to %v, want the registration named legacy serving the repository", transport.hosts)
	}
}
