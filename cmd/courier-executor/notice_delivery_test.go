package main

import (
	"bytes"
	"context"
	"errors"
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
	"github.com/misospace/courier/internal/github"
	courierlog "github.com/misospace/courier/internal/log"
)

const noticeMarkerToken = "courier-notice"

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
// viewerLogin is the login the /user identity endpoint attributes the
// credential to; empty makes that endpoint refuse, pinning a credential that
// cannot vouch for its own publisher identity.
type forgeFixture struct {
	server      *httptest.Server
	mu          sync.Mutex
	posted      []string
	listStatus  int
	pageFill    int
	viewerLogin string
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
		if strings.HasSuffix(r.URL.Path, "/user") {
			fixture.mu.Lock()
			login := fixture.viewerLogin
			fixture.mu.Unlock()
			if login == "" {
				w.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(w, `{"message":"identity unavailable"}`)
				return
			}
			_, _ = fmt.Fprintf(w, `{"login":%q}`, login)
			return
		}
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
// comment already carrying this run's notice marker under the login the run's
// credential resolves to, then proves the run recognizes it as its own receipt
// and posts nothing new, reporting a posted receipt with the observed comment
// id.
func TestOutcomeNoticeNotDuplicatedWhenAlreadyPosted(t *testing.T) {
	identity := computeNoticeID("coderrun-it-7", "", outcomeNeedsDecision, "acme/widgets", 7)
	seed := `[{"id":555,"user":{"login":"courier-bot"},"body":"` + strings.ReplaceAll(noticeMarkerLine(identity), `"`, `\"`) + `"}]`
	fixture := newForgeFixture(t, http.StatusOK, 0, seed)
	fixture.viewerLogin = "courier-bot"
	code, out, comments := needsDecisionRun(t, fixture, "7", "Which payment provider should the run use?")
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
// line is the marker but whose publisher the forge does not attribute, while
// the run's credential does resolve to a login. A match the credential cannot
// vouch for cannot be accepted as this run's receipt, and writing anyway could
// duplicate a delivery that landed, so the notice is withheld as unknown.
func TestOutcomeNoticeUnattributedMarkerIsInconclusive(t *testing.T) {
	identity := computeNoticeID("coderrun-it-7", "", outcomeNeedsDecision, "acme/widgets", 7)
	seed := `[{"id":555,"body":"` + strings.ReplaceAll(noticeMarkerLine(identity), `"`, `\"`) + `"}]`
	fixture := newForgeFixture(t, http.StatusOK, 0, seed)
	fixture.viewerLogin = "courier-bot"
	code, out, comments := needsDecisionRun(t, fixture, "7", "Which provider?")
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

// TestOutcomeNoticeMarkerFromOtherPublisherIsUnknown seeds a marker match
// attributed to a login the run's credential does not resolve to. Another
// publisher's notice with this run's marker is not this run's receipt: the
// write is withheld as unknown rather than claimed or blindly retried, so a
// notice another actor posted under the same identity cannot be laundered
// into a duplicate or a false receipt.
func TestOutcomeNoticeMarkerFromOtherPublisherIsUnknown(t *testing.T) {
	identity := computeNoticeID("coderrun-it-7", "", outcomeNeedsDecision, "acme/widgets", 7)
	seed := `[{"id":555,"user":{"login":"someone-else"},"body":"` + strings.ReplaceAll(noticeMarkerLine(identity), `"`, `\"`) + `"}]`
	fixture := newForgeFixture(t, http.StatusOK, 0, seed)
	fixture.viewerLogin = "courier-bot"
	code, out, comments := needsDecisionRun(t, fixture, "7", "Which provider?")
	if code != exitNeedsHuman {
		t.Fatalf("exit = %d, want NeedsHuman; out=%q", code, out)
	}
	if len(comments) != 0 {
		t.Fatalf("a marker match from another publisher must suppress the write, got %d comments", len(comments))
	}
	notice := noticeFromLine(t, out)
	if notice["state"] != string(courierv1alpha1.NoticeDeliveryUnknown) {
		t.Fatalf("a mismatching publisher must be unknown, got %v", notice["state"])
	}
}

// TestOutcomeNoticeMarkerWithUnavailableIdentityIsUnknown seeds a marker match
// while the credential cannot answer for its own identity. Provenance stays
// unverifiable, so the match is withheld as unknown rather than accepted or
// blindly retried.
func TestOutcomeNoticeMarkerWithUnavailableIdentityIsUnknown(t *testing.T) {
	identity := computeNoticeID("coderrun-it-7", "", outcomeNeedsDecision, "acme/widgets", 7)
	seed := `[{"id":555,"user":{"login":"courier-bot"},"body":"` + strings.ReplaceAll(noticeMarkerLine(identity), `"`, `\"`) + `"}]`
	fixture := newForgeFixture(t, http.StatusOK, 0, seed)
	code, out, comments := needsDecisionRun(t, fixture, "7", "Which provider?")
	if code != exitNeedsHuman {
		t.Fatalf("exit = %d, want NeedsHuman; out=%q", code, out)
	}
	if len(comments) != 0 {
		t.Fatalf("an unverifiable publisher must suppress the write, got %d comments", len(comments))
	}
	notice := noticeFromLine(t, out)
	if notice["state"] != string(courierv1alpha1.NoticeDeliveryUnknown) {
		t.Fatalf("an unavailable identity must be unknown, got %v", notice["state"])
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
	writeErr error
	writes   int
}

func (s *stubNoticeForge) Capabilities() forge.Capabilities { return s.caps }

func (s *stubNoticeForge) ListCommentsComplete(context.Context, forge.PullRequestRef) ([]forge.Comment, bool, error) {
	return s.comments, s.complete, s.listErr
}

func (s *stubNoticeForge) CommentPullRequest(context.Context, forge.PullRequestRef, string) (forge.Comment, error) {
	s.writes++
	if s.writeErr != nil {
		return forge.Comment{}, s.writeErr
	}
	return forge.Comment{ID: "1"}, nil
}

func (s *stubNoticeForge) CommentWorkItem(context.Context, forge.WorkItemRef, string) (forge.Comment, error) {
	s.writes++
	if s.writeErr != nil {
		return forge.Comment{}, s.writeErr
	}
	return forge.Comment{ID: "1"}, nil
}

func deliverWithStub(t *testing.T, stub noticeForge, scope string, reconcile bool) *courierv1alpha1.NoticeDelivery {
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

// publisherStub layers the optional publisher identity resolution on top of
// the notice seam double, so each resolver outcome can be pinned against one
// seeded marker match.
type publisherStub struct {
	*stubNoticeForge
	publisher string
	err       error
}

func (s *publisherStub) AuthenticatedPublisher(context.Context) (string, error) {
	return s.publisher, s.err
}

// TestNoticePublisherResolutionGatesMarkerMatch pins that a marker match only
// becomes a receipt when the seam's optional identity resolution vouches for
// the comment's author: a matching publisher confirms it, a mismatching
// publisher, an empty login, and a resolver failure all withhold the write as
// unknown, and a seam offering no identity resolution at all withholds it too
// — identity is never assumed from the marker alone.
func TestNoticePublisherResolutionGatesMarkerMatch(t *testing.T) {
	identity := computeNoticeID("run-1", "", outcomeNeedsDecision, "acme/widgets", 7)
	marker := []forge.Comment{{ID: "555", Author: "courier-bot", Body: noticeMarkerLine(identity)}}
	for _, tc := range []struct {
		name      string
		publisher string
		err       error
		wantState courierv1alpha1.NoticeDeliveryState
	}{
		{"matching publisher confirms the receipt", "courier-bot", nil, courierv1alpha1.NoticeDeliveryPosted},
		{"mismatching publisher withholds", "someone-else", nil, courierv1alpha1.NoticeDeliveryUnknown},
		{"empty publisher withholds", "", nil, courierv1alpha1.NoticeDeliveryUnknown},
		{"resolver failure withholds", "", errors.New("identity refused"), courierv1alpha1.NoticeDeliveryUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &publisherStub{stubNoticeForge: &stubNoticeForge{
				caps:     forge.NewCapabilities(forge.CapabilityListComments, forge.CapabilityCommentWorkItem),
				complete: true,
				comments: marker,
			}, publisher: tc.publisher, err: tc.err}
			delivery := deliverWithStub(t, stub, outcomeNeedsDecision, true)
			if delivery.State != tc.wantState {
				t.Fatalf("state = %v, want %v", delivery.State, tc.wantState)
			}
			if stub.writes != 0 {
				t.Fatalf("a reconciling notice must never write blind, got %d writes", stub.writes)
			}
			if tc.wantState == courierv1alpha1.NoticeDeliveryPosted && delivery.CommentID != "555" {
				t.Fatalf("commentID = %v, want the observed 555", delivery.CommentID)
			}
		})
	}
}

// TestNoticePublisherMatchIsCaseInsensitive pins that the publisher check folds
// case the way every other forge identity comparison in this codebase does:
// GitHub may report an account login in any case, so a marker attributed to a
// login differing only by case is still this run's own notice. A login that
// differs by more than case stays a look-alike and withholds, so folding never
// suppresses a real delivery.
func TestNoticePublisherMatchIsCaseInsensitive(t *testing.T) {
	identity := computeNoticeID("run-1", "", outcomeNeedsDecision, "acme/widgets", 7)
	for _, tc := range []struct {
		name      string
		author    string
		publisher string
		wantState courierv1alpha1.NoticeDeliveryState
	}{
		{"comment author in a different case confirms the receipt", "CoUrIeR-Bot", "courier-bot", courierv1alpha1.NoticeDeliveryPosted},
		{"resolved publisher in a different case confirms the receipt", "courier-bot", "CoUrIeR-BOT", courierv1alpha1.NoticeDeliveryPosted},
		{"login differing by more than case withholds", "courier-robot", "courier-bot", courierv1alpha1.NoticeDeliveryUnknown},
		{"look-alike differing by case and a letter withholds", "Courier-Robot", "courier-bot", courierv1alpha1.NoticeDeliveryUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &publisherStub{stubNoticeForge: &stubNoticeForge{
				caps:     forge.NewCapabilities(forge.CapabilityListComments, forge.CapabilityCommentWorkItem),
				complete: true,
				comments: []forge.Comment{{ID: "555", Author: tc.author, Body: noticeMarkerLine(identity)}},
			}, publisher: tc.publisher}
			delivery := deliverWithStub(t, stub, outcomeNeedsDecision, true)
			if delivery.State != tc.wantState {
				t.Fatalf("state = %v, want %v", delivery.State, tc.wantState)
			}
			if stub.writes != 0 {
				t.Fatalf("a reconciling notice must never write blind, got %d writes", stub.writes)
			}
			if tc.wantState == courierv1alpha1.NoticeDeliveryPosted && delivery.CommentID != "555" {
				t.Fatalf("commentID = %v, want the observed 555", delivery.CommentID)
			}
		})
	}
}

// TestNoticeMarkerWithoutPublisherResolverIsUnknown pins the conservative
// fallback for a seam that does not implement publisher identity resolution:
// the marker match stays unverifiable, so the notice is withheld as unknown
// rather than accepted or retried blind.
func TestNoticeMarkerWithoutPublisherResolverIsUnknown(t *testing.T) {
	identity := computeNoticeID("run-1", "", outcomeNeedsDecision, "acme/widgets", 7)
	stub := &stubNoticeForge{
		caps:     forge.NewCapabilities(forge.CapabilityListComments, forge.CapabilityCommentWorkItem),
		complete: true,
		comments: []forge.Comment{{ID: "555", Author: "courier-bot", Body: noticeMarkerLine(identity)}},
	}
	delivery := deliverWithStub(t, stub, outcomeNeedsDecision, true)
	if delivery.State != courierv1alpha1.NoticeDeliveryUnknown {
		t.Fatalf("state = %v, want unknown when the seam cannot resolve a publisher", delivery.State)
	}
	if stub.writes != 0 {
		t.Fatalf("an unverifiable marker match must not write, got %d writes", stub.writes)
	}
}

// TestOutcomeNoticeEventCarriesForgeErrorDetail pins that the best-effort
// outcome.comment event for a failed or unknown write carries the redacted
// forge error, so the log keeps the diagnostic that distinguishes a
// definitive refusal from another failure — and that a credential-shaped
// fragment inside the forge's own error is still redacted.
func TestOutcomeNoticeEventCarriesForgeErrorDetail(t *testing.T) {
	secretToken := "ghp_" + strings.Repeat("a", 20)
	for _, tc := range []struct {
		name       string
		writeErr   error
		wantState  courierv1alpha1.NoticeDeliveryState
		wantReason string
		wantAbsent string
	}{
		{
			name:       "definitive refusal keeps the forge message",
			writeErr:   &github.APIError{StatusCode: http.StatusUnprocessableEntity, Message: "Validation Failed"},
			wantState:  courierv1alpha1.NoticeDeliveryFailed,
			wantReason: "Validation Failed",
		},
		{
			name:       "lost response keeps the HTTP status",
			writeErr:   &github.APIError{StatusCode: http.StatusInternalServerError},
			wantState:  courierv1alpha1.NoticeDeliveryUnknown,
			wantReason: "HTTP 500",
		},
		{
			name:       "a credential inside the forge error stays redacted",
			writeErr:   &github.APIError{StatusCode: http.StatusUnprocessableEntity, Message: "bad credential " + secretToken},
			wantState:  courierv1alpha1.NoticeDeliveryFailed,
			wantReason: courierlog.RedactedPlaceholder,
			wantAbsent: secretToken,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			r := reporter{
				events: courierlog.NewEmitter(&buf, courierlog.LevelDebug),
				red:    courierlog.NewRedactor(),
				cfg:    config{RunID: "run-1", Repo: "acme/widgets", Ref: 7},
			}
			stub := &stubNoticeForge{
				caps:     forge.NewCapabilities(forge.CapabilityListComments, forge.CapabilityCommentWorkItem),
				complete: true,
				writeErr: tc.writeErr,
			}
			identity := computeNoticeID("run-1", "", outcomeNeedsDecision, "acme/widgets", 7)
			delivery := &courierv1alpha1.NoticeDelivery{State: courierv1alpha1.NoticeDeliveryNotAttempted, NoticeID: identity}
			got := r.deliverNoticeWith(context.Background(), delivery, stub, "Which provider?", identity, outcomeNeedsDecision, true)
			if got.State != tc.wantState {
				t.Fatalf("state = %v, want %v", got.State, tc.wantState)
			}
			detail := eventDetail(t, findEvent(t, parseEvents(t, &buf), "outcome.comment"))
			reason, _ := detail["reason"].(string)
			if !strings.Contains(reason, tc.wantReason) {
				t.Fatalf("event reason %q does not carry %q", reason, tc.wantReason)
			}
			if tc.wantAbsent != "" && strings.Contains(reason, tc.wantAbsent) {
				t.Fatalf("event reason %q carries the unredacted credential", reason)
			}
		})
	}
}

// TestOutcomeNoticeNotAttemptedWhenWriteCapabilityUnavailable pins the
// pre-submit refusal: a forge that offers no comment capability for the run's
// mode never attempts a write, and the receipt stays not_attempted.
func TestOutcomeNoticeNotAttemptedWhenWriteCapabilityUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode string
		caps forge.Capabilities
	}{
		{"work-item mode without comment-work-item", "", forge.NewCapabilities(forge.CapabilityListComments, forge.CapabilityComment)},
		{"fix-pr mode without comment", "fix-pr", forge.NewCapabilities(forge.CapabilityListComments, forge.CapabilityCommentWorkItem)},
		{"rebase mode without comment", "rebase", forge.NewCapabilities(forge.CapabilityListComments, forge.CapabilityCommentWorkItem)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &stubNoticeForge{caps: tc.caps, complete: true}
			r := reporter{
				events: courierlog.NewEmitter(io.Discard, courierlog.LevelInfo),
				red:    courierlog.NewRedactor(),
				cfg:    config{RunID: "run-1", Repo: "acme/widgets", Ref: 7, Mode: tc.mode},
			}
			identity := computeNoticeID("run-1", "", outcomeNeedsDecision, "acme/widgets", 7)
			delivery := &courierv1alpha1.NoticeDelivery{State: courierv1alpha1.NoticeDeliveryNotAttempted, NoticeID: identity}
			got := r.deliverNoticeWith(context.Background(), delivery, stub, "Which provider?", identity, outcomeNeedsDecision, true)
			if got.State != courierv1alpha1.NoticeDeliveryNotAttempted {
				t.Fatalf("state = %v, want not_attempted on a pre-submit refusal", got.State)
			}
			if stub.writes != 0 {
				t.Fatalf("a pre-submit refusal must not write, got %d writes", stub.writes)
			}
		})
	}
}

// TestOutcomeNoticeNotAttemptedWhenRunStaleOrCancelled pins both cancellation
// gates: a run cancelled before any forge interaction delivers nothing, and a
// cancellation discovered after the reconciliation read withholds the write
// too. Both record not_attempted.
func TestOutcomeNoticeNotAttemptedWhenRunStaleOrCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	r := reporter{
		events: courierlog.NewEmitter(io.Discard, courierlog.LevelInfo),
		red:    courierlog.NewRedactor(),
		cfg:    config{RunID: "run-1", Repo: "acme/widgets", Ref: 7},
	}
	delivery := r.postOutcomeNotice(ctx, "Which provider?", outcomeNeedsDecision)
	if delivery.State != courierv1alpha1.NoticeDeliveryNotAttempted {
		t.Fatalf("state = %v, want not_attempted for a cancelled run", delivery.State)
	}

	stub := &stubNoticeForge{caps: forge.NewCapabilities(forge.CapabilityListComments), complete: true}
	identity := computeNoticeID("run-1", "", outcomeNeedsDecision, "acme/widgets", 7)
	d := &courierv1alpha1.NoticeDelivery{State: courierv1alpha1.NoticeDeliveryNotAttempted, NoticeID: identity}
	got := r.deliverNoticeWith(ctx, d, stub, "Which provider?", identity, outcomeNeedsDecision, true)
	if got.State != courierv1alpha1.NoticeDeliveryNotAttempted {
		t.Fatalf("state = %v, want not_attempted when cancellation follows the reconciliation read", got.State)
	}
	if stub.writes != 0 {
		t.Fatalf("a cancelled run must not write, got %d writes", stub.writes)
	}
}
