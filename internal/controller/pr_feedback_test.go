package controller

import (
	"strings"
	"testing"

	"github.com/misospace/courier/internal/forge"
)

func TestClassifyPRFeedback(t *testing.T) {
	const head = "cafe1234cafe1234cafe1234cafe1234cafe1234"
	const older = "beef1234beef1234beef1234beef1234beef1234"
	for _, tc := range []struct {
		name    string
		reviews []forge.Review
		headSHA string
		want    PRFeedbackVerdict
	}{
		{
			name:    "no reviews is resolved",
			reviews: nil,
			headSHA: head,
			want:    PRFeedbackResolved,
		},
		{
			name: "only approvals and comments is resolved",
			reviews: []forge.Review{
				{State: "APPROVED", CommitSHA: head},
				{State: "COMMENTED", CommitSHA: head},
			},
			headSHA: head,
			want:    PRFeedbackResolved,
		},
		{
			name: "changes requested on head is unresolved",
			reviews: []forge.Review{
				{State: "CHANGES_REQUESTED", CommitSHA: head},
			},
			headSHA: head,
			want:    PRFeedbackUnresolved,
		},
		{
			name: "changes requested without a commit fails closed",
			reviews: []forge.Review{
				{State: "CHANGES_REQUESTED", CommitSHA: ""},
			},
			headSHA: head,
			want:    PRFeedbackUnresolved,
		},
		{
			name: "changes requested on an older commit among approvals is resolved",
			reviews: []forge.Review{
				{State: "APPROVED", CommitSHA: head},
				{State: "CHANGES_REQUESTED", CommitSHA: older},
			},
			headSHA: head,
			want:    PRFeedbackResolved,
		},
		{
			name: "changes requested on an older commit and on head is unresolved",
			reviews: []forge.Review{
				{State: "CHANGES_REQUESTED", CommitSHA: older},
				{State: "CHANGES_REQUESTED", CommitSHA: head},
			},
			headSHA: head,
			want:    PRFeedbackUnresolved,
		},
		{
			name: "an oversized head stays within the evidence bound",
			reviews: []forge.Review{
				{State: "CHANGES_REQUESTED", CommitSHA: strings.Repeat("ab", 400)},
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
