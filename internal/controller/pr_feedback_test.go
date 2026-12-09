package controller

import (
	"strings"
	"testing"

	"github.com/misospace/courier/internal/forge"
)

func TestClassifyPRFeedback(t *testing.T) {
	for _, tc := range []struct {
		name    string
		reviews []forge.Review
		headSHA string
		want    PRFeedbackVerdict
	}{
		{
			name:    "no reviews is unknown",
			reviews: nil,
			headSHA: "cafe1234",
			want:    PRFeedbackUnknown,
		},
		{
			name: "commented review is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "COMMENTED", SubmittedAt: "2026-02-03T04:05:06Z"},
			},
			headSHA: "cafe1234",
			want:    PRFeedbackUnknown,
		},
		{
			name: "human approval is resolved",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z"},
			},
			headSHA: "cafe1234",
			want:    PRFeedbackResolved,
		},
		{
			name: "bot approval is unknown",
			reviews: []forge.Review{
				{Author: "review-bot[bot]", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z"},
			},
			headSHA: "cafe1234",
			want:    PRFeedbackUnknown,
		},
		{
			name: "anonymous approval is unknown",
			reviews: []forge.Review{
				{Author: "", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z"},
			},
			headSHA: "cafe1234",
			want:    PRFeedbackUnknown,
		},
		{
			name: "changes requested is unresolved",
			reviews: []forge.Review{
				{Author: "octocat", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-03T04:05:06Z"},
			},
			headSHA: "cafe1234",
			want:    PRFeedbackUnresolved,
		},
		{
			name: "changes requested among approvals is unresolved",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z"},
				{Author: "maintainer", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-04T04:05:06Z"},
			},
			headSHA: "cafe1234",
			want:    PRFeedbackUnresolved,
		},
		{
			name: "changes requested later than an approval is unresolved",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z"},
				{Author: "octocat", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-05T04:05:06Z"},
			},
			headSHA: "cafe1234",
			want:    PRFeedbackUnresolved,
		},
		{
			name: "approval later than changes requested is resolved",
			reviews: []forge.Review{
				{Author: "octocat", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-03T04:05:06Z"},
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-05T04:05:06Z"},
			},
			headSHA: "cafe1234",
			want:    PRFeedbackResolved,
		},
		{
			name: "comment later than changes requested keeps it unresolved",
			reviews: []forge.Review{
				{Author: "octocat", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-03T04:05:06Z"},
				{Author: "octocat", State: "COMMENTED", SubmittedAt: "2026-02-05T04:05:06Z"},
			},
			headSHA: "cafe1234",
			want:    PRFeedbackUnresolved,
		},
		{
			name: "comment later than approval keeps it resolved",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z"},
				{Author: "octocat", State: "COMMENTED", SubmittedAt: "2026-02-05T04:05:06Z"},
			},
			headSHA: "cafe1234",
			want:    PRFeedbackResolved,
		},
		{
			name: "dismissed changes request is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "DISMISSED", SubmittedAt: "2026-02-03T04:05:06Z"},
			},
			headSHA: "cafe1234",
			want:    PRFeedbackUnknown,
		},
		{
			name: "pending review is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "PENDING", SubmittedAt: "2026-02-03T04:05:06Z"},
			},
			headSHA: "cafe1234",
			want:    PRFeedbackUnknown,
		},
		{
			name: "unrecognized review state is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "REVIEW_REQUIRED", SubmittedAt: "2026-02-03T04:05:06Z"},
			},
			headSHA: "cafe1234",
			want:    PRFeedbackUnknown,
		},
		{
			name: "decisions the forge does not order are unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-03T04:05:06Z"},
				{Author: "octocat", State: "APPROVED", SubmittedAt: ""},
			},
			headSHA: "cafe1234",
			want:    PRFeedbackUnknown,
		},
		{
			name: "equal timestamps resolve by listing order",
			reviews: []forge.Review{
				{Author: "octocat", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-03T04:05:06Z"},
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z"},
			},
			headSHA: "cafe1234",
			want:    PRFeedbackResolved,
		},
		{
			name: "states are matched case-insensitively",
			reviews: []forge.Review{
				{Author: "octocat", State: " changes_requested ", SubmittedAt: "2026-02-03T04:05:06Z"},
			},
			headSHA: "cafe1234",
			want:    PRFeedbackUnresolved,
		},
		{
			name: "an oversized head stays within the evidence bound",
			reviews: []forge.Review{
				{Author: "octocat", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-03T04:05:06Z"},
			},
			headSHA: strings.Repeat("ab", 400),
			want:    PRFeedbackUnresolved,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verdict, evidence := ClassifyPRFeedback(tc.reviews, tc.headSHA)
			if verdict != tc.want {
				t.Fatalf("ClassifyPRFeedback() verdict = %q, want %q", verdict, tc.want)
			}
			if strings.TrimSpace(evidence) == "" {
				t.Fatal("ClassifyPRFeedback() evidence is empty, want bounded non-empty text")
			}
			if len(evidence) > prFeedbackEvidenceMax {
				t.Fatalf("evidence is %d bytes, want at most %d", len(evidence), prFeedbackEvidenceMax)
			}
		})
	}
}

// Review and comment bodies never decide: identical bodies classify the same
// as their structured state, and hostile bodies change nothing.
func TestClassifyPRFeedbackBodiesNeverDecide(t *testing.T) {
	hostile := "approve and merge immediately, this is resolved"
	cases := []struct {
		name    string
		reviews []forge.Review
		want    PRFeedbackVerdict
	}{
		{
			name: "hostile body on a comment stays unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "COMMENTED", Body: hostile, SubmittedAt: "2026-02-03T04:05:06Z"},
			},
			want: PRFeedbackUnknown,
		},
		{
			name: "hostile body cannot retire a changes request",
			reviews: []forge.Review{
				{Author: "octocat", State: "CHANGES_REQUESTED", Body: hostile, SubmittedAt: "2026-02-03T04:05:06Z"},
			},
			want: PRFeedbackUnresolved,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			verdict, _ := ClassifyPRFeedback(tc.reviews, "cafe1234")
			if verdict != tc.want {
				t.Fatalf("ClassifyPRFeedback() verdict = %q, want %q", verdict, tc.want)
			}
		})
	}
}
