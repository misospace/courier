package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/forge"
	courierlog "github.com/misospace/courier/internal/log"
)

func TestComputeNoticeIDIsDeterministic(t *testing.T) {
	base := computeNoticeID("run-1", "uid-1", outcomeNeedsDecision, "acme/widgets", 7)
	if got := computeNoticeID("run-1", "uid-1", outcomeNeedsDecision, "acme/widgets", 7); got != base {
		t.Fatalf("same inputs produced %q and %q", base, got)
	}
	if len(base) != 64 {
		t.Fatalf("identity %q is not a 64-hex digest", base)
	}
	variants := []struct {
		name, runID, incarnation, scope, repo string
		ref                                   int
	}{
		{"run", "run-2", "uid-1", outcomeNeedsDecision, "acme/widgets", 7},
		{"incarnation", "run-1", "uid-2", outcomeNeedsDecision, "acme/widgets", 7},
		{"scope", "run-1", "uid-1", outcomeBlockedExternal, "acme/widgets", 7},
		{"repo", "run-1", "uid-1", outcomeNeedsDecision, "acme/other", 7},
		{"ref", "run-1", "uid-1", outcomeNeedsDecision, "acme/widgets", 8},
	}
	for _, variant := range variants {
		if got := computeNoticeID(variant.runID, variant.incarnation, variant.scope, variant.repo, variant.ref); got == base {
			t.Fatalf("variant %q collided with the base identity", variant.name)
		}
	}
	if !strings.Contains(noticeMarkerLine(base), noticeMarkerToken+":"+base) {
		t.Fatalf("marker %q does not carry the identity", noticeMarkerLine(base))
	}
}

func TestBoundedNoticeReasonTrimsToBound(t *testing.T) {
	long := strings.Repeat("a", maxNoticeReasonBytes+50)
	if got := boundedNoticeReason(long); len(got) != maxNoticeReasonBytes {
		t.Fatalf("bounded reason length = %d, want %d", len(got), maxNoticeReasonBytes)
	}
	short := "no issue/PR reference to comment on"
	if got := boundedNoticeReason(short); got != short {
		t.Fatalf("short reason was altered: %q", got)
	}
}

// forgeFixture answers comment listings with a test-supplied status and body,
// answers comment writes with postStatus, and records only the comments the
// forge actually created (status 0 means 200). When pageFill is positive every
// listing page answers with that many filler comments, so a read bounded at
// the client's page cap can be pinned without 2000 hand-written entries.
type forgeFixture struct {
	server     *httptest.Server
	mu         sync.Mutex
	posted     []string
	listStatus int
	pageFill   int
}

func (f *forgeFixture) comments() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.posted...)
}

func newForgeFixture(t *testing.T, postStatus, listStatus int, listBody string) *forgeFixture {
	t.Helper()
	fixture := &forgeFixture{listStatus: listStatus}
	filler := fillerComments()
	fixture.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/comments") {
			if r.Method == http.MethodPost {
				body, _ := io.ReadAll(r.Body)
				if postStatus != 0 && postStatus != http.StatusOK {
					w.WriteHeader(postStatus)
					_, _ = io.WriteString(w, `{"message":"refused"}`)
					return
				}
				fixture.mu.Lock()
				fixture.posted = append(fixture.posted, string(body))
				fixture.mu.Unlock()
				_, _ = io.WriteString(w, `{"id":99}`)
				return
			}
			if fixture.listStatus != 0 && fixture.listStatus != http.StatusOK {
				w.WriteHeader(fixture.listStatus)
				_, _ = io.WriteString(w, `{"message":"listing refused"}`)
				return
			}
			if fixture.pageFill > 0 {
				_, _ = io.WriteString(w, filler)
				return
			}
			if listBody != "" {
				_, _ = io.WriteString(w, listBody)
				return
			}
		}
		_, _ = io.WriteString(w, `[]`)
	}))
	t.Cleanup(fixture.server.Close)
	return fixture
}

// fillerComments returns one full listing page of comments that carry no
// notice marker, so a bounded read fills its cap without ever matching.
func fillerComments() string {
	var sb strings.Builder
	sb.WriteByte('[')
	for i := range 100 {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, `{"id":%d,"user":{"login":"filler"},"body":"filler comment %d"}`, 1000+i, i)
	}
	sb.WriteByte(']')
	return sb.String()
}

// needsDecisionRun drives a resolve-issue needs_decision run with the given ref
// (empty clears COURIER_REF) against the fixture, returning its exit code,
// stdout, and the comment bodies it posted.
func needsDecisionRun(t *testing.T, fixture *forgeFixture, ref, question string) (int, string, []string) {
	t.Helper()
	root := t.TempDir()
	remote := remoteWithExistingBranch(t, root)
	fakeOpenCode := filepath.Join(root, "opencode")
	writeExecutable(t, fakeOpenCode, fmt.Sprintf(`#!/bin/sh
case "$1" in mcp) exit 0;; esac
mkdir -p "$COURIER_SCRATCH_DIR"
printf '{"outcome":"needs_decision","question":"%s"}' > "$COURIER_SCRATCH_DIR/outcome.json"
exit 0
`, question))
	setResolveIssueEnv(t, root, remote, fixture.server.URL, fakeOpenCode)
	if ref != "" {
		t.Setenv("COURIER_REF", ref)
	}
	t.Setenv("COURIER_RUN_NAME", "coderrun-it-7")
	t.Setenv("GITHUB_TOKEN", "test-token")

	var output, errs strings.Builder
	code := run(context.Background(), &output, &errs)
	return code, output.String(), fixture.comments()
}

func noticeFromLine(t *testing.T, out string) map[string]any {
	t.Helper()
	line := terminationLineJSON(t, out)
	notice, ok := line["notice"].(map[string]any)
	if !ok {
		t.Fatalf("termination line carries no notice receipt: %v", line["notice"])
	}
	return notice
}

func TestOutcomeNoticePostedReceiptCarriedOnTermination(t *testing.T) {
	code, out, comments := needsDecisionRun(t, newForgeFixture(t, http.StatusOK, 0, ""), "7", "Which payment provider should the run use?")
	if code != exitNeedsHuman {
		t.Fatalf("exit = %d, want NeedsHuman; out=%q", code, out)
	}
	if len(comments) != 1 {
		t.Fatalf("comments = %d, want 1", len(comments))
	}
	notice := noticeFromLine(t, out)
	if notice["state"] != string(courierv1alpha1.NoticeDeliveryPosted) {
		t.Fatalf("notice state = %v, want posted", notice["state"])
	}
	if notice["commentID"] != "99" {
		t.Fatalf("notice commentID = %v, want 99", notice["commentID"])
	}
}

func TestOutcomeNoticeUnknownWhenForgeWriteFails(t *testing.T) {
	code, out, comments := needsDecisionRun(t, newForgeFixture(t, http.StatusInternalServerError, 0, ""), "7", "Which provider?")
	if code != exitNeedsHuman {
		t.Fatalf("exit = %d, want NeedsHuman; out=%q", code, out)
	}
	if len(comments) != 0 {
		t.Fatalf("a failed write must leave no comment, got %d", len(comments))
	}
	notice := noticeFromLine(t, out)
	if notice["state"] != string(courierv1alpha1.NoticeDeliveryUnknown) {
		t.Fatalf("a lost/5xx write must be unknown, not failed: %v", notice["state"])
	}
}

func TestOutcomeNoticeFailedOnDefinitiveRefusal(t *testing.T) {
	code, out, comments := needsDecisionRun(t, newForgeFixture(t, http.StatusUnprocessableEntity, 0, ""), "7", "Which provider?")
	if code != exitNeedsHuman {
		t.Fatalf("exit = %d, want NeedsHuman; out=%q", code, out)
	}
	if len(comments) != 0 {
		t.Fatalf("comments = %d, want 0", len(comments))
	}
	notice := noticeFromLine(t, out)
	if notice["state"] != string(courierv1alpha1.NoticeDeliveryFailed) {
		t.Fatalf("a 422 verdict must be failed: %v", notice["state"])
	}
}

func TestOutcomeNoticeNotAttemptedWithoutRef(t *testing.T) {
	code, out, comments := needsDecisionRun(t, newForgeFixture(t, http.StatusOK, 0, ""), "", "Which provider?")
	if code != exitNeedsHuman {
		t.Fatalf("exit = %d, want NeedsHuman; out=%q", code, out)
	}
	if len(comments) != 0 {
		t.Fatalf("a run with no ref must post nothing, got %d", len(comments))
	}
	notice := noticeFromLine(t, out)
	if notice["state"] != string(courierv1alpha1.NoticeDeliveryNotAttempted) {
		t.Fatalf("notice state = %v, want not_attempted", notice["state"])
	}
}

// TestOutcomeNoticeNotDuplicatedWhenAlreadyPosted seeds the target with a
// comment already carrying this run's notice identity, then proves the run
// recognizes it and posts nothing new, reporting a posted receipt with the
// observed comment id.
func TestOutcomeNoticeNotDuplicatedWhenAlreadyPosted(t *testing.T) {
	identity := computeNoticeID("coderrun-it-7", "", outcomeNeedsDecision, "acme/widgets", 7)
	seed := `[{"id":555,"user":{"login":"courier-bot"},"body":"` + strings.ReplaceAll(noticeMarkerLine(identity), `"`, `\"`) + `"}]`
	code, out, comments := needsDecisionRun(t, newForgeFixture(t, http.StatusOK, 0, seed), "7", "Which payment provider should the run use?")
	if code != exitNeedsHuman {
		t.Fatalf("exit = %d, want NeedsHuman; out=%q", code, out)
	}
	if len(comments) != 0 {
		t.Fatalf("an already-posted notice must not be duplicated, got %d new comments", len(comments))
	}
	notice := noticeFromLine(t, out)
	if notice["state"] != string(courierv1alpha1.NoticeDeliveryPosted) {
		t.Fatalf("notice state = %v, want posted", notice["state"])
	}
	if notice["commentID"] != "555" {
		t.Fatalf("notice commentID = %v, want the observed 555", notice["commentID"])
	}
}

// TestOutcomeNoticeQuotedMarkerDoesNotSuppressDelivery seeds a comment that
// quotes this run's marker inside someone else's prose. A mention outside the
// marker's defined boundary is not a posted receipt: the notice must still be
// delivered.
func TestOutcomeNoticeQuotedMarkerDoesNotSuppressDelivery(t *testing.T) {
	identity := computeNoticeID("coderrun-it-7", "", outcomeNeedsDecision, "acme/widgets", 7)
	quoted := "the executor writes `" + noticeMarkerLine(identity) + "` as the first line of every notice"
	seed := `[{"id":555,"user":{"login":"someone-else"},"body":"` + quoted + `"}]`
	code, out, comments := needsDecisionRun(t, newForgeFixture(t, http.StatusOK, 0, seed), "7", "Which payment provider should the run use?")
	if code != exitNeedsHuman {
		t.Fatalf("exit = %d, want NeedsHuman; out=%q", code, out)
	}
	if len(comments) != 1 {
		t.Fatalf("a quoted marker must not suppress delivery, got %d new comments", len(comments))
	}
	notice := noticeFromLine(t, out)
	if notice["state"] != string(courierv1alpha1.NoticeDeliveryPosted) {
		t.Fatalf("notice state = %v, want posted from the write", notice["state"])
	}
}

// TestOutcomeNoticeUnattributedMarkerIsInconclusive seeds a body whose first
// line is the marker but whose publisher the forge does not attribute. An
// unattributable match cannot be accepted as this run's receipt, and writing
// anyway could duplicate a delivery that landed, so the notice is withheld as
// unknown.
func TestOutcomeNoticeUnattributedMarkerIsInconclusive(t *testing.T) {
	identity := computeNoticeID("coderrun-it-7", "", outcomeNeedsDecision, "acme/widgets", 7)
	seed := `[{"id":555,"body":"` + strings.ReplaceAll(noticeMarkerLine(identity), `"`, `\"`) + `"}]`
	code, out, comments := needsDecisionRun(t, newForgeFixture(t, http.StatusOK, 0, seed), "7", "Which provider?")
	if code != exitNeedsHuman {
		t.Fatalf("exit = %d, want NeedsHuman; out=%q", code, out)
	}
	if len(comments) != 0 {
		t.Fatalf("an unattributed marker match must suppress the write, got %d comments", len(comments))
	}
	notice := noticeFromLine(t, out)
	if notice["state"] != string(courierv1alpha1.NoticeDeliveryUnknown) {
		t.Fatalf("an unattributed marker match must be unknown, got %v", notice["state"])
	}
}

// TestOutcomeNoticeWithheldWhenListingIsTruncated pins the bound-aware
// contract: a listing that stopped at the client's page cap without the marker
// cannot rule out a notice outside the listed window, so the write is
// suppressed and the receipt is unknown.
func TestOutcomeNoticeWithheldWhenListingIsTruncated(t *testing.T) {
	fixture := newForgeFixture(t, http.StatusOK, 0, "")
	fixture.pageFill = 100
	code, out, comments := needsDecisionRun(t, fixture, "7", "Which provider?")
	if code != exitNeedsHuman {
		t.Fatalf("exit = %d, want NeedsHuman; out=%q", code, out)
	}
	if len(comments) != 0 {
		t.Fatalf("a truncated listing must suppress the write, got %d comments", len(comments))
	}
	notice := noticeFromLine(t, out)
	if notice["state"] != string(courierv1alpha1.NoticeDeliveryUnknown) {
		t.Fatalf("a truncated listing must be unknown, got %v", notice["state"])
	}
}

// TestOutcomeNoticeWithheldWhenReconcileReadFails pins the reconciliation
// contract: an unread authoritative listing cannot rule out an earlier
// delivery, so the write is suppressed and the receipt is unknown — for a
// transient refusal and for a definitive one alike, because neither proves
// absence.
func TestOutcomeNoticeWithheldWhenReconcileReadFails(t *testing.T) {
	for _, refusal := range []int{http.StatusInternalServerError, http.StatusForbidden} {
		code, out, comments := needsDecisionRun(t, newForgeFixture(t, http.StatusOK, refusal, ""), "7", "Which provider?")
		if code != exitNeedsHuman {
			t.Fatalf("exit = %d, want NeedsHuman; out=%q", code, out)
		}
		if len(comments) != 0 {
			t.Fatalf("an unread listing (%d) must suppress the write, got %d comments", refusal, len(comments))
		}
		notice := noticeFromLine(t, out)
		if notice["state"] != string(courierv1alpha1.NoticeDeliveryUnknown) {
			t.Fatalf("an unread listing (%d) must be unknown, got %v", refusal, notice["state"])
		}
	}
}

// stubNoticeForge is a seam double pinning reconciliation's read outcomes and
// capability sets without a forge.
type stubNoticeForge struct {
	caps     forge.Capabilities
	comments []forge.Comment
	complete bool
	listErr  error
	writes   int
}

func (s *stubNoticeForge) Capabilities() forge.Capabilities { return s.caps }

func (s *stubNoticeForge) ListCommentsComplete(context.Context, forge.PullRequestRef) ([]forge.Comment, bool, error) {
	return s.comments, s.complete, s.listErr
}

func (s *stubNoticeForge) CommentPullRequest(context.Context, forge.PullRequestRef, string) (forge.Comment, error) {
	s.writes++
	return forge.Comment{ID: "1"}, nil
}

func (s *stubNoticeForge) CommentWorkItem(context.Context, forge.WorkItemRef, string) (forge.Comment, error) {
	s.writes++
	return forge.Comment{ID: "1"}, nil
}

func deliverWithStub(t *testing.T, stub *stubNoticeForge, scope string, reconcile bool) *courierv1alpha1.NoticeDelivery {
	t.Helper()
	r := reporter{
		events: courierlog.NewEmitter(io.Discard, courierlog.LevelInfo),
		red:    courierlog.NewRedactor(),
		cfg:    config{RunID: "run-1", Repo: "acme/widgets", Ref: 7},
	}
	identity := computeNoticeID("run-1", "", scope, "acme/widgets", 7)
	delivery := &courierv1alpha1.NoticeDelivery{State: courierv1alpha1.NoticeDeliveryNotAttempted, NoticeID: identity}
	return r.deliverNoticeWith(context.Background(), delivery, stub, "Which provider?", identity, scope, reconcile)
}

func TestOutcomeNoticeWithheldWithoutListCapability(t *testing.T) {
	stub := &stubNoticeForge{caps: forge.NewCapabilities(forge.CapabilityComment, forge.CapabilityCommentWorkItem)}
	delivery := deliverWithStub(t, stub, outcomeNeedsDecision, true)
	if delivery.State != courierv1alpha1.NoticeDeliveryNotAttempted {
		t.Fatalf("state = %v, want not_attempted when reconciliation has nothing to read", delivery.State)
	}
	if stub.writes != 0 {
		t.Fatalf("a reconciliation-required notice must never write blind, got %d writes", stub.writes)
	}
}

func TestCoverageCommentWritesWithoutListCapability(t *testing.T) {
	stub := &stubNoticeForge{caps: forge.NewCapabilities(forge.CapabilityComment, forge.CapabilityCommentWorkItem)}
	delivery := deliverWithStub(t, stub, "coverage", false)
	if delivery.State != courierv1alpha1.NoticeDeliveryPosted || stub.writes != 1 {
		t.Fatalf("the non-reconciling handoff comment must stay best-effort: state=%v writes=%d", delivery.State, stub.writes)
	}
}
