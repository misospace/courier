package broker

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/misospace/courier/internal/forge"
	couriergit "github.com/misospace/courier/internal/git"
)

// fakeLeasePusher is the ordinary pusher plus the leased publication
// capability, so a test can count the lease pushes and answer a refused
// lease.
type fakeLeasePusher struct {
	fakePusher
	leasePushes             int
	leaseRepo, leaseRef     string
	leaseOID, leaseLeaseOID string
	leaseErr                error
}

func (f *fakeLeasePusher) PushLease(_ context.Context, repo, ref, oid, leaseOID string) error {
	f.leasePushes++
	f.leaseRepo, f.leaseRef, f.leaseOID, f.leaseLeaseOID = repo, ref, oid, leaseOID
	if f.afterPush != nil {
		f.afterPush()
	}
	return f.leaseErr
}

// commentingObserver records the comments the policy engine writes.
type commentingObserver struct {
	*fakeObserver
	bodies  []string
	comment forge.Comment
	err     error
	after   func()
}

func (o *commentingObserver) CommentPullRequest(_ context.Context, body string) (forge.Comment, error) {
	o.bodies = append(o.bodies, body)
	if o.after != nil {
		o.after()
	}
	return o.comment, o.err
}

func leaseEngine(t *testing.T, p Policy, o Observer, w *fakeLeasePusher) *PolicyEngine {
	t.Helper()
	e, err := NewPolicyEngine(p, o, w)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestModeRebasePolicyAcceptedAndAnchorsValidated(t *testing.T) {
	p := goodPolicy(ModeRebase)
	if _, err := NewPolicyEngine(p, goodObserver(ModeRebase), &fakeLeasePusher{}); err != nil {
		t.Fatalf("rebase policy rejected: %v", err)
	}
	for name, mutate := range map[string]func(*Policy){
		"no PR number":        func(p *Policy) { p.PRNumber = 0 },
		"no head anchor":      func(p *Policy) { p.HeadAnchorOID = "" },
		"work absent":         func(p *Policy) { p.WorkInitiallyAbsent = true },
		"work anchor differs": func(p *Policy) { p.WorkAnchorOID = "other" },
		"criteria pinned": func(p *Policy) {
			p.Criteria = CriterionSet{Issue: SourceIssue{Owner: "org", Name: "repo", Number: 1}, Digest: "digest"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			broken := p
			mutate(&broken)
			if _, err := NewPolicyEngine(broken, goodObserver(ModeRebase), &fakeLeasePusher{}); err == nil {
				t.Fatal("accepted a rebase policy with broken anchors")
			}
		})
	}
}

func TestPublishRejectsRebaseMode(t *testing.T) {
	o := goodObserver(ModeRebase)
	w := &fakeLeasePusher{ancestor: true}
	e := leaseEngine(t, goodPolicy(ModeRebase), o, w)
	_, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
	if err == nil {
		t.Fatal("published a rebase through the ordinary publication path")
	}
	if !strings.Contains(err.Error(), "leased publication") {
		t.Fatalf("unexpected refusal: %v", err)
	}
	if w.pushes != 0 || w.leasePushes != 0 {
		t.Fatal("pushed a rebase through the ordinary publication path")
	}
}

func TestPublishLeaseRequiresExactLiveLeaseAndMatchingPullRequest(t *testing.T) {
	o := goodObserver(ModeRebase)
	w := &fakeLeasePusher{ancestor: true}
	e := leaseEngine(t, goodPolicy(ModeRebase), o, w)
	w.afterPush = func() { o.work.OID, o.pr.HeadOID = "new", "new" }
	got, err := e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
	if err != nil {
		t.Fatalf("leased publication failed: %v", err)
	}
	if got.OID != "new" {
		t.Fatalf("unexpected result: %#v", got)
	}
	if w.leasePushes != 1 {
		t.Fatalf("lease pushes = %d, want one", w.leasePushes)
	}
	if w.leaseRepo != "org/repo" || w.leaseRef != "courier/work" || w.leaseOID != "new" || w.leaseLeaseOID != "old" {
		t.Fatalf("unexpected lease push: %#v", w)
	}
	if e.confirmed != "new" {
		t.Fatalf("confirmed tip = %q, want the proposed OID", e.confirmed)
	}
}

func TestPublishLeaseFixPRPolicyPublishesUnderLease(t *testing.T) {
	o := goodObserver(ModeFixPR)
	w := &fakeLeasePusher{ancestor: true}
	e := leaseEngine(t, goodPolicy(ModeFixPR), o, w)
	w.afterPush = func() { o.work.OID, o.pr.HeadOID = "new", "new" }
	if _, err := e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err != nil {
		t.Fatalf("fix-pr leased publication failed: %v", err)
	}
	if w.leasePushes != 1 {
		t.Fatalf("lease pushes = %d, want one", w.leasePushes)
	}
}

func TestPublishLeaseDeniesMovedLeaseAndUnauthorizedPullRequest(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(*fakeObserver)
		wantErr error
	}{
		{"moved lease", func(o *fakeObserver) { o.work.OID = "moved" }, ErrLeaseMoved},
		{"closed pull request", func(o *fakeObserver) { o.pr.State = "closed" }, ErrLeaseNotAuthorized},
		{"retargeted pull request", func(o *fakeObserver) { o.pr.BaseRef = "release" }, ErrLeaseNotAuthorized},
		{"fork head", func(o *fakeObserver) { o.pr.HeadRepo = "fork/repo" }, ErrLeaseNotAuthorized},
		{"raced head", func(o *fakeObserver) { o.pr.HeadOID = "raced" }, ErrLeaseNotAuthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := goodObserver(ModeRebase)
			tc.mutate(o)
			w := &fakeLeasePusher{ancestor: true}
			e := leaseEngine(t, goodPolicy(ModeRebase), o, w)
			_, err := e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
			if err == nil {
				t.Fatal("accepted a publication the policy denies")
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("refusal %v does not carry %v", err, tc.wantErr)
			}
			if w.leasePushes != 0 {
				t.Fatal("pushed a denied publication")
			}
		})
	}
}

func TestPublishLeaseDeniesProposedCommitWithoutLiveBase(t *testing.T) {
	o := goodObserver(ModeRebase)
	w := &fakeLeasePusher{ancestor: false}
	e := leaseEngine(t, goodPolicy(ModeRebase), o, w)
	_, err := e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
	if err == nil {
		t.Fatal("published a commit that does not include the live base")
	}
	if w.leasePushes != 0 {
		t.Fatal("pushed a denied publication")
	}
}

func TestPublishLeaseRefusedLeaseIsReportedAsMoved(t *testing.T) {
	o := goodObserver(ModeRebase)
	w := &fakeLeasePusher{ancestor: true, leaseErr: couriergit.ErrPushLeaseRefused}
	e := leaseEngine(t, goodPolicy(ModeRebase), o, w)
	_, err := e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
	if !errors.Is(err, ErrLeaseMoved) {
		t.Fatalf("refused lease answer = %v, want a moved lease", err)
	}
	if e.confirmed != "" {
		t.Fatalf("refused lease left in-process confirmation: %q", e.confirmed)
	}
}

func TestPublishLeaseRequiresLeaseCapableTransport(t *testing.T) {
	o := goodObserver(ModeRebase)
	e, err := NewPolicyEngine(goodPolicy(ModeRebase), o, &fakePusher{ancestor: true})
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
	if err == nil {
		t.Fatal("published a lease without a lease-capable transport")
	}
}

func TestPublishLeaseRejectsForeignRunAndIncompleteRequest(t *testing.T) {
	o := goodObserver(ModeRebase)
	w := &fakeLeasePusher{ancestor: true}
	e := leaseEngine(t, goodPolicy(ModeRebase), o, w)
	if _, err := e.PublishLease(context.Background(), PublicationRequest{RunUID: "forged", ExpectedWorkOID: "old", ProposedOID: "new"}); err == nil {
		t.Fatal("accepted a foreign run UID")
	}
	if _, err := e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ProposedOID: "new"}); err == nil {
		t.Fatal("accepted a lease publication without an expected tip")
	}
	if w.leasePushes != 0 {
		t.Fatal("pushed a denied publication")
	}
}

func TestPublishLeasePostPushObservationFailureGatesTheRetryEvidence(t *testing.T) {
	world := goodObserver(ModeRebase)
	o := &postPushFailureObserver{fakeObserver: world, fail: transientForgeError{}}
	w := &fakeLeasePusher{ancestor: true}
	e, err := NewPolicyEngine(goodPolicy(ModeRebase), o, w)
	if err != nil {
		t.Fatal(err)
	}
	w.afterPush = func() { world.work.OID, world.pr.HeadOID, o.pushed = "new", "new", true }
	_, err = e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
	if err == nil {
		t.Fatal("the injected post-push observation failure did not fail publication")
	}
	if !forge.IsTransientAvailability(err) {
		t.Fatalf("transient observation failure lost its classification: %v", err)
	}
	if e.attempted != "new" {
		t.Fatalf("attempted tip = %q, want the proposed OID", e.attempted)
	}
	if e.confirmed != "" {
		t.Fatalf("failed postflight left in-process confirmation: %q", e.confirmed)
	}
}

func TestPublishLeaseDropsConfirmationWhenPostPushPullRequestCheckFails(t *testing.T) {
	o := goodObserver(ModeRebase)
	w := &fakeLeasePusher{ancestor: true}
	e := leaseEngine(t, goodPolicy(ModeRebase), o, w)
	w.afterPush = func() { o.work.OID = "new" }
	if _, err := e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err == nil {
		t.Fatal("accepted a post-push pull request head mismatch")
	}
	if e.confirmed != "" {
		t.Fatalf("failed postflight left in-process confirmation: %q", e.confirmed)
	}
}

// A leased push whose mandatory post-push observation failed transiently
// leaves only the attempt evidence. The retry the retryable answer enables
// confirms idempotently — but only by re-running the full postflight: the
// pull-request identity and the live-base containment are re-checked, and
// only a completed postflight promotes the attempt to confirmed.
func TestPublishLeaseRetryConfirmsAttemptedTipAfterFullPostflight(t *testing.T) {
	world := goodObserver(ModeRebase)
	o := &postPushFailureObserver{fakeObserver: world, fail: transientForgeError{}}
	w := &fakeLeasePusher{ancestor: true}
	e, err := NewPolicyEngine(goodPolicy(ModeRebase), o, w)
	if err != nil {
		t.Fatal(err)
	}
	w.afterPush = func() { world.work.OID, world.pr.HeadOID, o.pushed = "new", "new", true }
	if _, err := e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err == nil || !forge.IsTransientAvailability(err) {
		t.Fatalf("the injected post-push observation failure did not fail publication transiently: %v", err)
	}
	if e.attempted != "new" || e.confirmed != "" {
		t.Fatalf("attempted = %q confirmed = %q, want only the attempt recorded", e.attempted, e.confirmed)
	}
	o.fail = nil
	got, err := e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
	if err != nil {
		t.Fatalf("the retry did not confirm the landed push: %v", err)
	}
	if got.OID != "new" || !got.AlreadyPublished {
		t.Fatalf("unexpected confirmation: %#v", got)
	}
	if e.confirmed != "new" || e.attempted != "" {
		t.Fatalf("confirmed = %q attempted = %q, want the completed postflight to promote the attempt", e.confirmed, e.attempted)
	}
	if w.leasePushes != 1 {
		t.Fatalf("lease pushes = %d, want the confirmation to push nothing again", w.leasePushes)
	}
}

// The confirmation shortcut re-runs the mandatory live-base containment: a
// base that advanced while the observation was unavailable rejects the retry
// instead of blessing the already-live tip, and keeps the attempt evidence
// the way the ordinary publication shortcut does.
func TestPublishLeaseRetryRefusesConfirmationWhenLiveBaseAdvanced(t *testing.T) {
	world := goodObserver(ModeRebase)
	o := &postPushFailureObserver{fakeObserver: world, fail: transientForgeError{}}
	// The pre-push base inclusion passes; the retry's mandatory live-base
	// revalidation is the second answer and is false.
	w := &fakeLeasePusher{ancestorSeq: []bool{true, false}}
	e, err := NewPolicyEngine(goodPolicy(ModeRebase), o, w)
	if err != nil {
		t.Fatal(err)
	}
	w.afterPush = func() { world.work.OID, world.pr.HeadOID, o.pushed = "new", "new", true }
	if _, err := e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err == nil {
		t.Fatal("the injected post-push observation failure did not fail publication")
	}
	o.fail = nil
	world.base.OID = "base3"
	_, err = e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
	if err == nil || !strings.Contains(err.Error(), "no longer an ancestor") {
		t.Fatalf("retry refusal = %v, want the live-base containment rejection", err)
	}
	if e.confirmed != "" {
		t.Fatalf("failed confirmation promoted the attempt: %q", e.confirmed)
	}
	if e.attempted != "new" {
		t.Fatalf("attempted tip = %q, want the rejection to keep the attempt evidence", e.attempted)
	}
	if w.leasePushes != 1 {
		t.Fatalf("lease pushes = %d, want the refused retry to push nothing again", w.leasePushes)
	}
}

// The confirmation shortcut forwards a failed live-base ancestry revalidation
// with its classification and keeps the attempt evidence a later retry still
// needs, mirroring the ordinary publication shortcut.
func TestPublishLeaseShortcutAncestryReadFailureKeepsAttemptEvidence(t *testing.T) {
	world := goodObserver(ModeRebase)
	o := &postPushFailureObserver{fakeObserver: world, fail: transientForgeError{}}
	// The first call's pre-push inclusion passes; the retry's shortcut
	// ancestry read fails transiently; a later retry reads healthy.
	w := &fakeLeasePusher{ancestor: true, ancestorErrSeq: []error{nil, transientForgeError{}}}
	e, err := NewPolicyEngine(goodPolicy(ModeRebase), o, w)
	if err != nil {
		t.Fatal(err)
	}
	w.afterPush = func() { world.work.OID, world.pr.HeadOID, o.pushed = "new", "new", true }
	if _, err := e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err == nil {
		t.Fatal("the injected post-push observation failure did not fail publication")
	}
	if e.attempted != "new" {
		t.Fatalf("attempted tip = %q, want the proposed OID", e.attempted)
	}
	o.fail = nil
	_, err = e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
	if err == nil || !forge.IsTransientAvailability(err) {
		t.Fatalf("shortcut ancestry failure = %v, want a retryable provider failure", err)
	}
	if e.attempted != "new" || e.confirmed != "" {
		t.Fatalf("attempted = %q confirmed = %q, want the failure to keep the attempt evidence", e.attempted, e.confirmed)
	}
	w.ancestorErrSeq = nil
	got, err := e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
	if err != nil {
		t.Fatalf("the healthy retry did not confirm: %v", err)
	}
	if got.OID != "new" || !got.AlreadyPublished || e.confirmed != "new" || e.attempted != "" {
		t.Fatalf("unexpected confirmation: %#v confirmed=%q attempted=%q", got, e.confirmed, e.attempted)
	}
	if w.leasePushes != 1 {
		t.Fatalf("lease pushes = %d, want the confirmation to push nothing again", w.leasePushes)
	}
}

// Tip equality without the broker's own attempt evidence is never a
// confirmation: a fresh process (a restarted broker) or a foreign writer
// that left the proposal live answers the stale lease, not a published
// result.
func TestPublishLeaseDoesNotConfirmLiveTipWithoutOwnEvidence(t *testing.T) {
	o := goodObserver(ModeRebase)
	o.work.OID = "new"
	o.pr.HeadOID = "new"
	w := &fakeLeasePusher{ancestor: true}
	e := leaseEngine(t, goodPolicy(ModeRebase), o, w)
	_, err := e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
	if !errors.Is(err, ErrLeaseMoved) {
		t.Fatalf("refusal = %v, want the stale lease", err)
	}
	if e.confirmed != "" || e.attempted != "" {
		t.Fatalf("confirmed = %q attempted = %q, want tip equality alone to confirm nothing", e.confirmed, e.attempted)
	}
	if w.leasePushes != 0 {
		t.Fatal("pushed on a refused confirmation")
	}
}

// The confirmation shortcut re-validates the pull-request identity: a head
// that moved while the observation was unavailable rejects the retry instead
// of confirming a rewrite the live pull request no longer carries.
func TestPublishLeaseRetryRefusesConfirmationWhenPullRequestHeadMoved(t *testing.T) {
	world := goodObserver(ModeRebase)
	o := &postPushFailureObserver{fakeObserver: world, fail: transientForgeError{}}
	w := &fakeLeasePusher{ancestor: true}
	e, err := NewPolicyEngine(goodPolicy(ModeRebase), o, w)
	if err != nil {
		t.Fatal(err)
	}
	// The work ref lands on the proposal; the pull request head does not
	// follow it before the observation fails.
	w.afterPush = func() { world.work.OID, o.pushed = "new", true }
	if _, err := e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err == nil {
		t.Fatal("the injected post-push observation failure did not fail publication")
	}
	o.fail = nil
	world.pr.HeadOID = "raced"
	_, err = e.PublishLease(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
	if err == nil || !strings.Contains(err.Error(), "pull request head differs") {
		t.Fatalf("retry refusal = %v, want the pull-request identity rejection", err)
	}
	if e.confirmed != "" {
		t.Fatalf("failed confirmation promoted the attempt: %q", e.confirmed)
	}
}

func TestCommentPullRequestIsGatedAndRechecksIdentity(t *testing.T) {
	o := &commentingObserver{fakeObserver: goodObserver(ModeFixPR), comment: forge.Comment{ID: "c1"}}
	w := &fakeLeasePusher{ancestor: true}
	e := leaseEngine(t, goodPolicy(ModeFixPR), o, w)
	comment, err := e.CommentPullRequest(context.Background(), "a trusted note")
	if err != nil {
		t.Fatalf("comment failed: %v", err)
	}
	if comment.ID != "c1" {
		t.Fatalf("unexpected comment: %#v", comment)
	}
	if len(o.bodies) != 1 || o.bodies[0] != "a trusted note" {
		t.Fatalf("comment bodies = %#v", o.bodies)
	}

	if _, err := e.CommentPullRequest(context.Background(), "   "); err == nil {
		t.Fatal("accepted an empty comment body")
	}
	if _, err := e.CommentPullRequest(context.Background(), strings.Repeat("x", maxCommentBodyBytes+1)); err == nil {
		t.Fatal("accepted an oversized comment body")
	}
	if len(o.bodies) != 1 {
		t.Fatalf("refused comments reached the observer: %#v", o.bodies)
	}

	resolve := &commentingObserver{fakeObserver: goodObserver(ModeResolveIssue)}
	resolveEngine, err := NewPolicyEngine(goodPolicy(ModeResolveIssue), resolve, w)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := resolveEngine.CommentPullRequest(context.Background(), "note"); err == nil {
		t.Fatal("commented under a policy that may not comment")
	}
}

func TestCommentPullRequestRejectsChangedPullRequestAfterTheWrite(t *testing.T) {
	o := &commentingObserver{fakeObserver: goodObserver(ModeRebase)}
	o.after = func() { o.pr.HeadRepo = "fork/repo" }
	w := &fakeLeasePusher{ancestor: true}
	e := leaseEngine(t, goodPolicy(ModeRebase), o, w)
	if _, err := e.CommentPullRequest(context.Background(), "note"); err == nil {
		t.Fatal("accepted a comment whose pull request changed under it")
	}
}

func TestCommentPullRequestRequiresCommentCapableObserver(t *testing.T) {
	o := goodObserver(ModeRebase)
	w := &fakeLeasePusher{ancestor: true}
	e := leaseEngine(t, goodPolicy(ModeRebase), o, w)
	if _, err := e.CommentPullRequest(context.Background(), "note"); err == nil {
		t.Fatal("commented through an observer that cannot comment")
	}
}
