package github

import (
	"context"
	"encoding/json"
	"fmt"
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
			t.Errorf("unexpected request %s %s: PRFeedback reads reviews, the pull request head, and both comment listings — never an identity endpoint", r.Method, r.URL.Path)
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

// feedbackCommentsObserver serves an approval on the observed head, the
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

// The observer applies the caller's notice posture (#1149): it never resolves
// a publisher identity from its own credential. A comment the forge attributes
// to the configured publisher login, whose marker binds it to the settlement's
// run, repository, and pull request, and that reports unedited is the
// operator's own write, so it does not defeat the head approval. A comment
// from another login still does, an ordinary comment from the publisher's own
// account without the marker stays feedback, a marker not bound to this
// settlement stays feedback, and an unset publisher leaves every comment
// standing as feedback.
func TestObserverPRFeedbackCourierOperationalNotice(t *testing.T) {
	const (
		publisher   = "courier-bot"
		runID       = "run-1"
		incarnation = "pod-uid-1"
	)
	noticeBody := forge.NoticeMarkerLine(forge.ComputeNoticeID(runID, incarnation, forge.NoticeScopeNeedsDecision, "acme/widgets", 7, feedbackHead)) + "\n\nthe run needs a decision"
	settlement := controller.PRFeedbackNotices{Publisher: publisher, RunID: runID, Ref: 7, Incarnation: incarnation}
	tests := []struct {
		name        string
		commentBy   string
		commentBody string
		notices     controller.PRFeedbackNotices
		want        controller.PRFeedbackVerdict
	}{
		{
			name:        "the deployment's own notice does not defeat the approval",
			commentBy:   publisher,
			commentBody: noticeBody,
			notices:     settlement,
			want:        controller.PRFeedbackResolved,
		},
		{
			name:        "another account's comment still defeats the approval",
			commentBy:   "octocat",
			commentBody: noticeBody,
			notices:     settlement,
			want:        controller.PRFeedbackUnknown,
		},
		{
			name:        "an ordinary comment from the publisher account stays feedback",
			commentBy:   publisher,
			commentBody: "a substantive reply from the publisher account",
			notices:     settlement,
			want:        controller.PRFeedbackUnknown,
		},
		{
			name:        "a notice bound to another run stays feedback",
			commentBy:   publisher,
			commentBody: forge.NoticeMarkerLine(forge.ComputeNoticeID("run-2", incarnation, forge.NoticeScopeNeedsDecision, "acme/widgets", 7, feedbackHead)) + "\n\nthe run needs a decision",
			notices:     settlement,
			want:        controller.PRFeedbackUnknown,
		},
		{
			name:        "an unset publisher leaves the comment standing",
			commentBy:   publisher,
			commentBody: noticeBody,
			notices:     controller.PRFeedbackNotices{RunID: runID, Ref: 7},
			want:        controller.PRFeedbackUnknown,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			commentMap := feedbackComment(1, tt.commentBy, "2026-02-05T04:05:06Z")
			commentMap["body"] = tt.commentBody
			// The forge always reports an update time; unedited means it equals
			// the creation time.
			commentMap["updated_at"] = "2026-02-05T04:05:06Z"
			comment, err := json.Marshal([]map[string]any{commentMap})
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/pulls/7/reviews":
					fmt.Fprint(w, feedbackReviews([2]string{"APPROVED", "maintainer"}))
				case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/issues/7/comments":
					fmt.Fprint(w, string(comment))
				case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/pulls/7/comments":
					fmt.Fprint(w, `[]`)
				case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/widgets/pulls/7":
					fmt.Fprint(w, feedbackPullResponse(feedbackHead))
				default:
					t.Errorf("unexpected request %s %s: PRFeedback reads reviews, the pull request head, and both comment listings — never an identity endpoint", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			client, err := NewClient(server.URL, "token")
			if err != nil {
				t.Fatalf("build client: %v", err)
			}
			evidence, err := (Observer{Client: client}).PRFeedback(context.Background(), "acme/widgets", 7, feedbackHead, tt.notices)
			if err != nil {
				t.Fatalf("PRFeedback() error = %v, want a classified reading", err)
			}
			if evidence.Verdict != tt.want {
				t.Fatalf("Verdict = %q, want %q (evidence: %s)", evidence.Verdict, tt.want, evidence.Evidence)
			}
		})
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
