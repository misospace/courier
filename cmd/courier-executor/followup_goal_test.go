package main

import (
	"strings"
	"testing"

	"github.com/misospace/courier/internal/forge"
)

// The fix-pr follow-up summary (#1150): the coordinator posts one summary
// comment on the existing pull request after its local validation and before
// it creates the fix commit and pushes.

func TestApplyFixPRFollowUpGoalStatesTheOrderAndTheContent(t *testing.T) {
	marker := fixPRSummaryMarker("coderrun-it-7", "abcdef1234567890", "0123456789abcdef")
	got := applyFixPRFollowUpGoal("Take over PR #7.", "fix-pr", marker)
	if !strings.HasPrefix(got, "Take over PR #7.\n\n") {
		t.Fatalf("the instruction must follow the goal it extends: %q", got)
	}
	instruction := strings.TrimPrefix(got, "Take over PR #7.\n\n")
	if instruction != fixPRFollowUpContract(marker) {
		t.Fatalf("appended instruction = %q, want the follow-up contract %q", instruction, fixPRFollowUpContract(marker))
	}
	for _, want := range []string{
		// The order: validate, then post the summary, then commit, then push.
		"run the relevant local validation first, then post the summary, then create the fix commit, then push",
		// What the summary carries.
		"names the head the round started from and the review findings it addresses",
		"describes the changes it prepared",
		"reports the local validation it completed",
		// What the summary must not claim.
		"claims nothing about a commit that does not exist yet, about the publication, about CI, or about a review result",
		// The round that already committed locally.
		"post the summary before the push and never rewrite history to reorder them",
		// The round's own marker, the provenance a match needs, and the
		// reconciliation an ambiguous post needs.
		"The summary starts with the marker line " + marker + " as its exact first line",
		"look for a comment whose first line is that marker line exactly and whose author is the publishing identity",
		"post nothing and continue with the commit and the push",
		"is not a receipt",
		"When no comment carries the marker, or the only matches are verified as somebody else's, post the summary",
		"A marker match whose author you cannot verify, or a listing you could not read completely, settles nothing",
		"on the first pass and on any retry alike, keep the prepared work and report the ambiguity",
		"read the comments again before you retry and apply the same rules to the fresh listing",
		// Retry safety.
		"Post one summary per round and never a duplicate",
		"keep the prepared work and report that failure",
		"the summary comment is never proof that the work was published",
		// The write travels through the configured forge capability.
		"through the configured forge capability",
	} {
		if !strings.Contains(instruction, want) {
			t.Errorf("instruction omits %q: %q", want, instruction)
		}
	}
}

func TestApplyFixPRFollowUpGoalLeavesOtherModesUnchanged(t *testing.T) {
	marker := fixPRSummaryMarker("coderrun-it-7", "abcdef1234567890", "0123456789abcdef")
	for _, mode := range []string{"resolve-issue", "contribute", "rebase"} {
		goal := "Open a PR to address issue #7."
		if got := applyFixPRFollowUpGoal(goal, mode, marker); got != goal {
			t.Fatalf("%s goal changed: %q", mode, got)
		}
	}
}

func TestApplyFixPRFollowUpGoalIsIdempotent(t *testing.T) {
	marker := fixPRSummaryMarker("coderrun-it-7", "abcdef1234567890", "0123456789abcdef")
	once := applyFixPRFollowUpGoal("Take over PR #7.", "fix-pr", marker)
	twice := applyFixPRFollowUpGoal(once, "fix-pr", marker)
	if twice != once {
		t.Fatalf("a repeated composition added the instruction twice: %q", twice)
	}
}

func TestApplyFixPRFollowUpGoalKeepsAnEmptyGoalEmpty(t *testing.T) {
	marker := fixPRSummaryMarker("coderrun-it-7", "abcdef1234567890", "0123456789abcdef")
	if got := applyFixPRFollowUpGoal("   ", "fix-pr", marker); got != "   " {
		t.Fatalf("an empty goal became %q", got)
	}
}

// TestApplyFixPRFollowUpGoalWithoutAMarkerKeepsTheGoal pins the refusal: a
// round with no marker has no way to recognize its own summary, so the
// instruction is not composed at all rather than composed without the
// reconciliation it depends on.
func TestApplyFixPRFollowUpGoalWithoutAMarkerKeepsTheGoal(t *testing.T) {
	goal := "Take over PR #7."
	if got := applyFixPRFollowUpGoal(goal, "fix-pr", ""); got != goal {
		t.Fatalf("a goal without a marker changed: %q", got)
	}
}

// TestFixPRSummaryMarkerIdentifiesTheRound pins the marker the coordinator
// carries in its own summary: it rides Courier's notice marker prefix, so a
// consumer never reads the summary as participant feedback; it is stable for
// the attempt that owns the round, so a retry that resumes the same session
// recognizes the summary the attempt already published; and a different run
// never shares it.
func TestFixPRSummaryMarkerIdentifiesTheRound(t *testing.T) {
	marker := fixPRSummaryMarker("coderrun-it-7", "abcdef1234567890", "0123456789abcdef")
	if !strings.HasPrefix(marker, forge.CourierNoticeMarkerPrefix) {
		t.Fatalf("marker %q must ride Courier's notice marker prefix", marker)
	}
	if !strings.HasSuffix(marker, " -->") {
		t.Fatalf("marker %q must end as a marker line", marker)
	}
	if strings.ContainsAny(marker, "\n\r") {
		t.Fatalf("marker %q must stay one line", marker)
	}
	if got := fixPRSummaryMarker("coderrun-it-7", "abcdef1234567890", "0123456789abcdef"); got != marker {
		t.Fatalf("marker = %q, want the stable %q", got, marker)
	}
	if got := fixPRSummaryMarker("coderrun-it-8", "abcdef1234567890", "0123456789abcdef"); got == marker {
		t.Fatalf("two runs share the marker %q", marker)
	}
	if !strings.Contains(marker, "coderrun-it-7") {
		t.Fatalf("marker %q must name the run that owns the round", marker)
	}
}

// TestFixPRSummaryMarkerDistinguishesRegeneratedAttempts pins the identity
// the marker binds the reconciliation to: two attempts of one run that
// regenerate the round's work carry different markers, so a lost attempt's
// summary is never a receipt for the regenerated attempt's different work —
// the regenerated attempt posts its own summary instead of pushing under the
// lost attempt's description.
func TestFixPRSummaryMarkerDistinguishesRegeneratedAttempts(t *testing.T) {
	first := fixPRSummaryMarker("coderrun-it-7", "abcdef1234567890", "aaaaaaaaaaaaaaaa")
	second := fixPRSummaryMarker("coderrun-it-7", "abcdef1234567890", "bbbbbbbbbbbbbbbb")
	if first == second {
		t.Fatalf("two attempts of one run share the marker %q: a regenerated attempt would inherit the lost attempt's summary receipt", first)
	}
	if !strings.Contains(first, "coderrun-it-7") || !strings.Contains(second, "coderrun-it-7") {
		t.Fatalf("markers %q and %q must both name the run that owns the rounds", first, second)
	}
}

// TestFixPRSummaryMarkerWithoutAnAttemptKeepsTheRunIdentity pins the
// composition: the attempt identity rides the run's identity, it never
// replaces it — an empty attempt leaves the run-keyed marker intact.
func TestFixPRSummaryMarkerWithoutAnAttemptKeepsTheRunIdentity(t *testing.T) {
	marker := fixPRSummaryMarker("coderrun-it-7", "abcdef1234567890", "")
	if want := forge.CourierNoticeMarkerPrefix + fixPRSummaryScope + ":coderrun-it-7 -->"; marker != want {
		t.Fatalf("marker = %q, want the run-keyed %q", marker, want)
	}
}

// TestFixPRSummaryMarkerFallsBackToTheRoundHead pins the fallback: a run
// without an identity still gets a stable marker, taken from the head the
// round started from.
func TestFixPRSummaryMarkerFallsBackToTheRoundHead(t *testing.T) {
	marker := fixPRSummaryMarker("  ", "abcdef1234567890", "0123456789abcdef")
	if !strings.Contains(marker, "abcdef1") {
		t.Fatalf("marker %q must fall back to the round's head", marker)
	}
	if got := fixPRSummaryMarker("", "abcdef1234567890", "0123456789abcdef"); got != marker {
		t.Fatalf("marker = %q, want the stable %q", got, marker)
	}
	if got := fixPRSummaryMarker("  ", "", "0123456789abcdef"); got != "" {
		t.Fatalf("a round with no identity at all produced the marker %q", got)
	}
}

// TestFixPRSummaryMarkerKeepsTheIdentityOnOneLine pins the identity
// sanitation: a run identity or an attempt identity that carries a newline or
// a comment terminator cannot become a marker line, so both are reduced to
// the characters a marker may carry.
func TestFixPRSummaryMarkerKeepsTheIdentityOnOneLine(t *testing.T) {
	marker := fixPRSummaryMarker("coder\nrun --> <!-- x", "abcdef1234567890", "att\nempt --> <!-- y")
	if strings.ContainsAny(marker, "\n\r") {
		t.Fatalf("marker %q must stay one line", marker)
	}
	if strings.Count(marker, "<!--") != 1 || strings.Count(marker, "-->") != 1 {
		t.Fatalf("marker %q must carry exactly one comment opener and one terminator", marker)
	}
}
