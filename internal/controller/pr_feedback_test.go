package controller

import (
	"strings"
	"testing"

	"github.com/misospace/courier/internal/forge"
)

const testHead = "cafe1234"

func TestClassifyPRFeedback(t *testing.T) {
	for _, tc := range []struct {
		name           string
		reviews        []forge.Review
		issueComments  []forge.Comment
		reviewComments []forge.Comment
		headSHA        string
		want           PRFeedbackVerdict
	}{
		{
			name:    "no reviews is unknown",
			reviews: nil,
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			name: "commented review is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "COMMENTED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			name: "human approval on the observed head is resolved",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead, AuthorAssociation: "MEMBER"},
			},
			headSHA: testHead,
			want:    PRFeedbackResolved,
		},
		{
			name: "owner approval on the observed head is resolved",
			reviews: []forge.Review{
				{Author: "root", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead, AuthorAssociation: "OWNER"},
			},
			headSHA: testHead,
			want:    PRFeedbackResolved,
		},
		{
			name: "approval association is matched case-insensitively",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead, AuthorAssociation: " member "},
			},
			headSHA: testHead,
			want:    PRFeedbackResolved,
		},
		{
			// The forge reported no attribution: an approval whose author
			// association is unknown fails closed, never settles.
			name: "approval with no reported association is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			name: "approval from an account with no repository relationship is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead, AuthorAssociation: "NONE"},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			name: "approval from a mannequin account is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead, AuthorAssociation: "MANNEQUIN"},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			name: "approval with an unrecognized association is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead, AuthorAssociation: "GHOST"},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			name: "human approval on an older commit is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: "olderhead", AuthorAssociation: "MEMBER"},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			name: "human approval with no reported commit is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", AuthorAssociation: "MEMBER"},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			name: "bot approval is unknown",
			reviews: []forge.Review{
				{Author: "review-bot[bot]", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead, AuthorAssociation: "MEMBER"},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			name: "anonymous approval is unknown",
			reviews: []forge.Review{
				{Author: "", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead, AuthorAssociation: "MEMBER"},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			name: "changes requested is unresolved",
			reviews: []forge.Review{
				{Author: "octocat", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead},
			},
			headSHA: testHead,
			want:    PRFeedbackUnresolved,
		},
		{
			name: "changes requested among approvals is unresolved",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead},
				{Author: "maintainer", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-04T04:05:06Z", Commit: testHead},
			},
			headSHA: testHead,
			want:    PRFeedbackUnresolved,
		},
		{
			name: "changes requested later than an approval is unresolved",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead},
				{Author: "octocat", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-05T04:05:06Z", Commit: testHead},
			},
			headSHA: testHead,
			want:    PRFeedbackUnresolved,
		},
		{
			name: "approval later than changes requested is resolved",
			reviews: []forge.Review{
				{Author: "octocat", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: "olderhead"},
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-05T04:05:06Z", Commit: testHead, AuthorAssociation: "MEMBER"},
			},
			headSHA: testHead,
			want:    PRFeedbackResolved,
		},
		{
			// A fresh human comment after the approval is unaddressed feedback
			// and never settles the head.
			name: "human comment after approval is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead, AuthorAssociation: "MEMBER"},
			},
			issueComments: []forge.Comment{
				{Author: "maintainer", CreatedAt: "2026-02-05T04:05:06Z"},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			name: "human inline comment after approval is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead, AuthorAssociation: "MEMBER"},
			},
			reviewComments: []forge.Comment{
				{Author: "maintainer", CreatedAt: "2026-02-05T04:05:06Z"},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			name: "comment later than changes requested keeps it unresolved",
			reviews: []forge.Review{
				{Author: "octocat", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead},
				{Author: "octocat", State: "COMMENTED", SubmittedAt: "2026-02-05T04:05:06Z", Commit: testHead},
			},
			headSHA: testHead,
			want:    PRFeedbackUnresolved,
		},
		{
			name: "human comment before approval is resolved",
			reviews: []forge.Review{
				{Author: "octocat", State: "COMMENTED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: "olderhead"},
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-05T04:05:06Z", Commit: testHead, AuthorAssociation: "MEMBER"},
			},
			headSHA: testHead,
			want:    PRFeedbackResolved,
		},
		{
			// A newer bot comment may itself be the actionable trigger for the
			// handed-out item, so it fails closed rather than settling.
			name: "bot comment after approval is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead, AuthorAssociation: "MEMBER"},
			},
			issueComments: []forge.Comment{
				{Author: "review-bot[bot]", CreatedAt: "2026-02-09T04:05:06Z"},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			// A newer automated review may be the actionable trigger even with
			// an earlier human approval, so it fails closed.
			name: "bot commented review after approval is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead, AuthorAssociation: "MEMBER"},
				{Author: "review-bot[bot]", State: "COMMENTED", SubmittedAt: "2026-02-05T04:05:06Z", Commit: testHead},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			name: "bot inline comment after approval is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead, AuthorAssociation: "MEMBER"},
			},
			reviewComments: []forge.Comment{
				{Author: "review-bot[bot]", CreatedAt: "2026-02-05T04:05:06Z"},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			// A bot comment older than the head approval is not newer feedback;
			// the human approval still settles.
			name: "bot comment before approval is resolved",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-05T04:05:06Z", Commit: testHead, AuthorAssociation: "MEMBER"},
			},
			issueComments: []forge.Comment{
				{Author: "review-bot[bot]", CreatedAt: "2026-02-03T04:05:06Z"},
			},
			headSHA: testHead,
			want:    PRFeedbackResolved,
		},
		{
			name: "dismissed changes request is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "DISMISSED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			// A dismissed request holds no decision, so it never parks the
			// item: a head-correlated human approval still settles.
			name: "dismissed changes request with a head approval is resolved",
			reviews: []forge.Review{
				{Author: "octocat", State: "DISMISSED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead},
				{Author: "maintainer", State: "APPROVED", SubmittedAt: "2026-02-04T04:05:06Z", Commit: testHead, AuthorAssociation: "MEMBER"},
			},
			headSHA: testHead,
			want:    PRFeedbackResolved,
		},
		{
			// The forge dismisses a review's own state in place: a later
			// dismissal never retires a separate standing request from the
			// same author, so retiring on a dismissal's strength would hide
			// a request the dismissal never touched.
			name: "dismissed approval does not retire an earlier standing changes request",
			reviews: []forge.Review{
				{Author: "octocat", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead},
				{Author: "octocat", State: "DISMISSED", SubmittedAt: "2026-02-04T04:05:06Z", Commit: testHead},
			},
			headSHA: testHead,
			want:    PRFeedbackUnresolved,
		},
		{
			name: "pending review is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "PENDING", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			name: "unrecognized review state is unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "REVIEW_REQUIRED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			// A standing changes-requested outranks an indeterminate
			// reading: the untimed approval cannot be ordered against the
			// request, so the request stands and the reason names it.
			name: "standing changes request outranks an unordered later decision",
			reviews: []forge.Review{
				{Author: "octocat", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead},
				{Author: "octocat", State: "APPROVED", SubmittedAt: "", Commit: testHead},
			},
			headSHA: testHead,
			want:    PRFeedbackUnresolved,
		},
		{
			// An unorderable decision with no changes-requested standing
			// still cannot settle: the reading is indeterminate.
			name: "decisions the forge does not order are unknown",
			reviews: []forge.Review{
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead, AuthorAssociation: "MEMBER"},
				{Author: "octocat", State: "APPROVED", SubmittedAt: "", Commit: testHead},
			},
			headSHA: testHead,
			want:    PRFeedbackUnknown,
		},
		{
			// A standing changes-requested outranks a review state the
			// classifier does not recognize: the request is definite.
			name: "standing changes request outranks an unrecognized state",
			reviews: []forge.Review{
				{Author: "octocat", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead},
				{Author: "maintainer", State: "REVIEW_REQUIRED", SubmittedAt: "2026-02-04T04:05:06Z", Commit: testHead},
			},
			headSHA: testHead,
			want:    PRFeedbackUnresolved,
		},
		{
			name: "equal timestamps resolve by listing order",
			reviews: []forge.Review{
				{Author: "octocat", State: "CHANGES_REQUESTED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: "olderhead"},
				{Author: "octocat", State: "APPROVED", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead, AuthorAssociation: "MEMBER"},
			},
			headSHA: testHead,
			want:    PRFeedbackResolved,
		},
		{
			name: "states are matched case-insensitively",
			reviews: []forge.Review{
				{Author: "octocat", State: " changes_requested ", SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead},
			},
			headSHA: testHead,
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
			verdict, evidence := ClassifyPRFeedback(tc.reviews, tc.issueComments, tc.reviewComments, tc.headSHA)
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
				{Author: "octocat", State: "COMMENTED", Body: hostile, SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead},
			},
			want: PRFeedbackUnknown,
		},
		{
			name: "hostile body cannot retire a changes request",
			reviews: []forge.Review{
				{Author: "octocat", State: "CHANGES_REQUESTED", Body: hostile, SubmittedAt: "2026-02-03T04:05:06Z", Commit: testHead},
			},
			want: PRFeedbackUnresolved,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			verdict, _ := ClassifyPRFeedback(tc.reviews, nil, nil, testHead)
			if verdict != tc.want {
				t.Fatalf("ClassifyPRFeedback() verdict = %q, want %q", verdict, tc.want)
			}
		})
	}
}
