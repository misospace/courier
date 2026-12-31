package broker

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/misospace/courier/internal/forge"
)

type fakeObserver struct {
	base, work RepositoryState
	staged     *RepositoryState
	pr         PullRequestState
	pulls      []PullRequestState
	getErr     error
	created    CreatePullRequest
	updated    UpdatePullRequest
	// commentErr injects a forge-write failure into CommentPullRequest;
	// commentedNumber and commentedBody record the pinned write, and
	// comments counts the posts so a test can tell a posted comment from a
	// refused one.
	commentErr      error
	commentedNumber int
	commentedBody   string
	comments        int

	// listComments is the forge's current comment listing; listCommentsErr
	// injects a listing failure into ListComments.
	listComments    []forge.Comment
	listCommentsErr error
}

func (f *fakeObserver) Repository(_ context.Context, repo, ref string) (RepositoryState, error) {
	if f.getErr != nil {
		return RepositoryState{}, f.getErr
	}
	if repo == f.base.Repo && ref == f.base.Ref {
		return f.base, nil
	}
	if ref == f.work.Ref {
		return f.work, nil
	}
	if f.staged != nil && ref == f.staged.Ref {
		return *f.staged, nil
	}
	return RepositoryState{Repo: repo, Ref: ref}, nil
}
func (f *fakeObserver) PullRequest(_ context.Context, _ int) (PullRequestState, error) {
	if f.getErr != nil {
		return PullRequestState{}, f.getErr
	}
	return f.pr, nil
}
func (f *fakeObserver) FindPullRequest(_ context.Context, repo, ref string) ([]PullRequestState, error) {
	return append([]PullRequestState(nil), f.pulls...), nil
}
func (f *fakeObserver) CreatePullRequest(_ context.Context, in CreatePullRequest) (int, error) {
	f.created = in
	return 42, nil
}
func (f *fakeObserver) UpdatePullRequest(_ context.Context, _ int, in UpdatePullRequest) error {
	f.updated = in
	return nil
}
func (f *fakeObserver) CommentPullRequest(_ context.Context, number int, body string) error {
	f.comments++
	f.commentedNumber, f.commentedBody = number, body
	return f.commentErr
}
func (f *fakeObserver) ListComments(_ context.Context, _ int) ([]forge.Comment, error) {
	if f.listCommentsErr != nil {
		return nil, f.listCommentsErr
	}
	return append([]forge.Comment(nil), f.listComments...), nil
}

type fakePusher struct {
	observer                         *fakeObserver
	ancestor                         bool
	ancestorByOID                    map[string]bool
	ancestorSeq                      []bool
	ancestorErrSeq                   []error
	ancestorCalls                    int
	pushErr                          error
	pushes                           int
	pushedRepo, pushedRef, pushedOID string
	afterPush                        func()
	stageErr                         error
	stagedPushes                     int
	stagedRepo, stagedRef, stagedOID string
	afterPushStaged                  func()
	stagedDeletes                    int
	afterDeleteStaged                func()
}

func (f *fakePusher) IsAncestor(_ context.Context, _, ancestor, descendant string) (bool, error) {
	if f.ancestorByOID != nil {
		if answer, ok := f.ancestorByOID[ancestor]; ok {
			return answer, nil
		}
		return f.ancestor, nil
	}
	if f.ancestorErrSeq != nil {
		err := error(nil)
		if f.ancestorCalls < len(f.ancestorErrSeq) {
			err = f.ancestorErrSeq[f.ancestorCalls]
		}
		f.ancestorCalls++
		if err != nil {
			return false, err
		}
		return f.ancestor, nil
	}
	if f.ancestorSeq != nil {
		answer := f.ancestor
		if f.ancestorCalls < len(f.ancestorSeq) {
			answer = f.ancestorSeq[f.ancestorCalls]
		}
		f.ancestorCalls++
		return answer, nil
	}
	return f.ancestor, nil
}
func (f *fakePusher) Push(_ context.Context, repo, ref, oid string) error {
	f.pushes++
	f.pushedRepo, f.pushedRef, f.pushedOID = repo, ref, oid
	if f.afterPush != nil {
		f.afterPush()
	}
	return f.pushErr
}

func (f *fakePusher) PushStaged(_ context.Context, repo, ref, oid string) error {
	f.stagedPushes++
	f.stagedRepo, f.stagedRef, f.stagedOID = repo, ref, oid
	if f.afterPushStaged != nil {
		f.afterPushStaged()
	}
	return f.stageErr
}

func (f *fakePusher) DeleteStaged(_ context.Context, repo, ref string) error {
	f.stagedDeletes++
	if f.afterDeleteStaged != nil {
		f.afterDeleteStaged()
	}
	return f.stageErr
}

func goodObserver(mode Mode) *fakeObserver {
	f := &fakeObserver{base: RepositoryState{Repo: "org/repo", Ref: "main", Exists: true, OID: "base2", Default: true, Protected: true}, work: RepositoryState{Repo: "org/repo", Ref: "courier/work", Exists: true, OID: "old", ProtectionKnown: true, Writable: true, WriteKnown: true}}
	if mode == ModeFixPR || mode == ModeRebase {
		f.pr = PullRequestState{Number: 7, State: "open", BaseRepo: "org/repo", BaseRef: "main", HeadRepo: "org/repo", HeadRef: "courier/work", HeadOID: "old"}
	}
	return f
}
func goodPolicy(mode Mode) Policy {
	p := Policy{RunUID: "uid-1", Mode: mode, Provider: "gh", BaseRepo: "org/repo", BaseRef: "main", BaseOID: "base1", WorkRepo: "org/repo", WorkRef: "courier/work", WorkAnchorOID: "old"}
	if mode == ModeResolveIssue {
		p.WorkInitiallyAbsent = false
		p.SourceIssue = SourceIssue{Owner: "org", Name: "repo", Number: 502}
	} else {
		p.PRNumber = 7
		p.HeadAnchorOID = "old"
	}
	return p
}
func engine(t *testing.T, p Policy, o *fakeObserver, w *fakePusher) *PolicyEngine {
	t.Helper()
	w.observer = o
	e, err := NewPolicyEngine(p, o, w)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestNewEngineRejectsSameRefAsBaseAndWork(t *testing.T) {
	p := goodPolicy(ModeResolveIssue)
	p.WorkRef = p.BaseRef
	if _, err := NewPolicyEngine(p, goodObserver(ModeResolveIssue), &fakePusher{}); err == nil {
		t.Fatal("accepted base ref as publication destination")
	}
}

func TestPublishAllowsProtectedDefaultBaseAndUsesPinnedOrdinaryPush(t *testing.T) {
	o := goodObserver(ModeFixPR)
	w := &fakePusher{ancestor: true}
	e := engine(t, goodPolicy(ModeFixPR), o, w)
	w.afterPush = func() { o.work.OID = "new"; o.pr.HeadOID = "new" }
	got, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
	if err != nil {
		t.Fatal(err)
	}
	if got.OID != "new" || w.pushedRepo != "org/repo" || w.pushedRef != "courier/work" || w.pushedOID != "new" {
		t.Fatalf("unexpected publish: %#v %#v", got, w)
	}
}
func TestStageUnpublishedWorkPushesStagingRefOnly(t *testing.T) {
	o := goodObserver(ModeFixPR)
	w := &fakePusher{ancestor: true}
	e := engine(t, goodPolicy(ModeFixPR), o, w)
	w.afterPushStaged = func() {
		o.staged = &RepositoryState{Repo: "org/repo", Ref: "courier/staged/uid-1", Exists: true, OID: "new"}
	}
	got, err := e.StageUnpublishedWork(context.Background(), StageRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
	if err != nil {
		t.Fatal(err)
	}
	if got.OID != "new" || got.StagedRef != "courier/staged/uid-1" || w.stagedPushes != 1 || w.stagedRef != "courier/staged/uid-1" || w.pushes != 0 {
		t.Fatalf("unexpected stage: %#v pushes=%d staged=%#v", got, w.pushes, w)
	}
	if o.work.OID != "old" {
		t.Fatalf("work tip = %q, want unchanged old", o.work.OID)
	}
}

func TestStageUnpublishedWorkRejectsNonFastForwardAndWrongTip(t *testing.T) {
	o := goodObserver(ModeResolveIssue)
	w := &fakePusher{ancestor: true}
	e := engine(t, goodPolicy(ModeResolveIssue), o, w)
	if _, err := e.StageUnpublishedWork(context.Background(), StageRequest{RunUID: "uid-1", ExpectedWorkOID: "stale", ProposedOID: "new"}); err == nil {
		t.Fatal("accepted a stage against a stale expected tip")
	}
	if w.stagedPushes != 0 {
		t.Fatal("staged despite a denied preflight")
	}
	o2 := goodObserver(ModeResolveIssue)
	w2 := &fakePusher{ancestor: false}
	e2 := engine(t, goodPolicy(ModeResolveIssue), o2, w2)
	if _, err := e2.StageUnpublishedWork(context.Background(), StageRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err == nil {
		t.Fatal("accepted a non-fast-forward stage")
	}
}

// TestStageUnpublishedWorkPreservesWhenBaseAdvances pins the preservation
// contract: the live base (base2) has advanced past the admitted base
// (base1) and the proposal does not include it, yet staging must succeed —
// Publish remains the gate that re-syncs against the live base before any
// work-ref move.
func TestStageUnpublishedWorkPreservesWhenBaseAdvances(t *testing.T) {
	o := goodObserver(ModeFixPR)
	w := &fakePusher{ancestorByOID: map[string]bool{"base1": true, "base2": false, "old": true}}
	e := engine(t, goodPolicy(ModeFixPR), o, w)
	w.afterPushStaged = func() {
		o.staged = &RepositoryState{Repo: "org/repo", Ref: "courier/staged/uid-1", Exists: true, OID: "new"}
	}
	if _, err := e.StageUnpublishedWork(context.Background(), StageRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err != nil {
		t.Fatal(err)
	}
	if w.stagedPushes != 1 || w.pushes != 0 {
		t.Fatalf("stagedPushes = %d pushes = %d, want 1 staged push and no work-ref push", w.stagedPushes, w.pushes)
	}
}

// TestStageUnpublishedWorkPreservesProposalBehindBothBases pins that base
// ancestry gates nothing at staging: a proposal descending from the expected
// work tip but from neither the admitted nor the live base is still
// preserved, because only Publish enforces base freshness.
func TestStageUnpublishedWorkPreservesProposalBehindBothBases(t *testing.T) {
	o := goodObserver(ModeFixPR)
	w := &fakePusher{ancestorByOID: map[string]bool{"base1": false, "base2": false, "old": true}}
	e := engine(t, goodPolicy(ModeFixPR), o, w)
	w.afterPushStaged = func() {
		o.staged = &RepositoryState{Repo: "org/repo", Ref: "courier/staged/uid-1", Exists: true, OID: "new"}
	}
	if _, err := e.StageUnpublishedWork(context.Background(), StageRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err != nil {
		t.Fatal(err)
	}
	if w.stagedPushes != 1 {
		t.Fatalf("stagedPushes = %d, want 1", w.stagedPushes)
	}
}

func TestDeleteStagedWorkOnlyAtPublishedHead(t *testing.T) {
	o := goodObserver(ModeFixPR)
	o.staged = &RepositoryState{Repo: "org/repo", Ref: "courier/staged/uid-1", Exists: true, OID: "new"}
	w := &fakePusher{}
	e := engine(t, goodPolicy(ModeFixPR), o, w)
	w.afterDeleteStaged = func() { o.staged = nil }
	if err := e.DeleteStagedWork(context.Background(), StageRequest{RunUID: "uid-1", ProposedOID: "other"}); err == nil {
		t.Fatal("deleted a staging ref holding a different head")
	}
	if err := e.DeleteStagedWork(context.Background(), StageRequest{RunUID: "uid-1", ProposedOID: "new"}); err == nil {
		t.Fatal("deleted a staged head that is not the published work tip")
	}
	o.work.OID = "new"
	if err := e.DeleteStagedWork(context.Background(), StageRequest{RunUID: "uid-1", ProposedOID: "new"}); err != nil {
		t.Fatal(err)
	}
	if w.stagedDeletes != 1 {
		t.Fatalf("stagedDeletes = %d, want 1", w.stagedDeletes)
	}
}

func TestPublishRejectsRunUIDAndWrongRefOrRepository(t *testing.T) {
	for _, mutate := range []func(*fakeObserver){func(o *fakeObserver) { o.work.Ref = "other" }, func(o *fakeObserver) { o.work.Repo = "fork/repo" }} {
		o := goodObserver(ModeResolveIssue)
		mutate(o)
		w := &fakePusher{ancestor: true}
		e := engine(t, goodPolicy(ModeResolveIssue), o, w)
		_, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
		if err == nil {
			t.Fatal("accepted wrong pinned destination")
		}
	}
	o := goodObserver(ModeResolveIssue)
	w := &fakePusher{ancestor: true}
	e := engine(t, goodPolicy(ModeResolveIssue), o, w)
	if _, err := e.Publish(context.Background(), PublicationRequest{RunUID: "forged", ExpectedWorkOID: "old", ProposedOID: "new"}); err == nil {
		t.Fatal("accepted foreign run UID")
	}
}
func TestPublishRejectsProtectedAndUnknownDestination(t *testing.T) {
	for _, change := range []func(*RepositoryState){func(s *RepositoryState) { s.Protected = true }, func(s *RepositoryState) { s.ProtectionKnown = false }, func(s *RepositoryState) { s.WriteKnown = false }, func(s *RepositoryState) { s.Writable = false }, func(s *RepositoryState) { s.Default = true }} {
		o := goodObserver(ModeResolveIssue)
		change(&o.work)
		w := &fakePusher{ancestor: true}
		e := engine(t, goodPolicy(ModeResolveIssue), o, w)
		if _, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err == nil {
			t.Fatal("accepted unsafe destination")
		}
		if w.pushedOID != "" {
			t.Fatal("pushed before policy rejection")
		}
	}
}
func TestPublishRejectsForeignInitiallyPresentAndRacedAbsentTips(t *testing.T) {
	p := goodPolicy(ModeResolveIssue)
	o := goodObserver(ModeResolveIssue)
	o.work.OID = "foreign"
	w := &fakePusher{ancestor: true}
	e := engine(t, p, o, w)
	if _, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "foreign", ProposedOID: "new"}); err == nil {
		t.Fatal("accepted unadmitted initial work tip")
	}

	p.WorkInitiallyAbsent = true
	p.WorkAnchorOID = ""
	o = goodObserver(ModeResolveIssue)
	o.work.Exists = false
	o.work.OID = ""
	w = &fakePusher{ancestor: true}
	e = engine(t, p, o, w)
	o.work.Exists = true
	o.work.OID = "foreign"
	if _, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ProposedOID: "new"}); err == nil {
		t.Fatal("adopted a work ref that raced into existence")
	}
}

func TestPublishEnforcesExpectedTipAndFastForward(t *testing.T) {
	for _, tc := range []struct {
		name     string
		expected string
		ancestor bool
	}{{"head-race", "other", true}, {"not-ff", "old", false}} {
		t.Run(tc.name, func(t *testing.T) {
			o := goodObserver(ModeResolveIssue)
			w := &fakePusher{ancestor: tc.ancestor}
			e := engine(t, goodPolicy(ModeResolveIssue), o, w)
			_, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: tc.expected, ProposedOID: "new"})
			if err == nil {
				t.Fatal("accepted race/non-FF")
			}
			if w.pushedOID != "" {
				t.Fatal("pushed rejected candidate")
			}
		})
	}
}
func TestPublishRejectsForkHeadAndPRHeadRace(t *testing.T) {
	for _, mutate := range []func(*fakeObserver){func(o *fakeObserver) { o.pr.HeadRepo = "fork/repo" }, func(o *fakeObserver) { o.pr.HeadOID = "raced" }, func(o *fakeObserver) { o.pr.BaseRef = "release" }} {
		o := goodObserver(ModeFixPR)
		mutate(o)
		w := &fakePusher{ancestor: true}
		e := engine(t, goodPolicy(ModeFixPR), o, w)
		if _, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err == nil {
			t.Fatal("accepted changed PR identity/head")
		}
	}
}

// TestRestartDoesNotRecoverFromCallerOIDOrAncestry is the crash half of the
// uncertain-push contract. A previous process may have confirmed this exact OID
// in memory — via a successful push or via an uncertain push confirmed by exact
// live equality — but in-memory confirmation is not durable evidence. A fresh
// broker rejects a caller-supplied OID/ancestry that only the caller asserts.
func TestRestartDoesNotRecoverFromCallerOIDOrAncestry(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pushErr error
	}{
		{"after-successful-push", nil},
		{"after-confirmed-uncertain-push", errors.New("transport read-back failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := goodObserver(ModeFixPR)
			w := &fakePusher{ancestor: true, pushErr: tc.pushErr}
			first := engine(t, goodPolicy(ModeFixPR), o, w)
			w.afterPush = func() { o.work.OID = "new"; o.pr.HeadOID = "new" }
			got, err := first.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
			if err != nil {
				t.Fatalf("first publish failed: %v", err)
			}
			if first.confirmed != "new" {
				t.Fatalf("first process did not confirm exact tip: %q", first.confirmed)
			}
			if got.AlreadyPublished != (tc.pushErr != nil) {
				t.Fatalf("unexpected AlreadyPublished: %#v", got)
			}

			// A fresh broker process has no durable trusted evidence. The caller
			// can repeat the same OID and ancestry still does not establish
			// ownership.
			restarted := engine(t, goodPolicy(ModeFixPR), o, w)
			if _, err := restarted.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "new", ProposedOID: "next"}); err == nil {
				t.Fatal("accepted foreign descendant after restart")
			}
			if _, err := restarted.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "new", ProposedOID: "new"}); err == nil {
				t.Fatal("accepted caller-proposed OID as restart evidence")
			}
			if restarted.confirmed != "" {
				t.Fatalf("rejected caller OID still advanced confirmation: %q", restarted.confirmed)
			}
		})
	}
}

// TestPublishConfirmsUncertainPushWhenExactOIDIsLive covers the same-call case:
// the transport reports an uncertain push, but the mandatory post-push
// observation proves the exact proposed OID is live and every policy check
// passes. Full postflight confirms publication idempotently rather than failing.
func TestPublishConfirmsUncertainPushWhenExactOIDIsLive(t *testing.T) {
	o := goodObserver(ModeFixPR)
	w := &fakePusher{ancestor: true, pushErr: errors.New("transport read-back failed")}
	e := engine(t, goodPolicy(ModeFixPR), o, w)
	w.afterPush = func() { o.work.OID = "new"; o.pr.HeadOID = "new" }
	got, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
	if err != nil {
		t.Fatalf("uncertain push with exact live OID rejected: %v", err)
	}
	if got.OID != "new" || !got.AlreadyPublished {
		t.Fatalf("uncertain push not confirmed idempotently: %#v", got)
	}
	if e.confirmed != "new" {
		t.Fatalf("confirmed tip not advanced to exact live OID: %q", e.confirmed)
	}
	// The confirmed exact tip is now admitted, so a follow-on publication from
	// it proceeds without re-supplying trusted evidence.
	w.pushErr = nil
	w.afterPush = func() { o.work.OID = "next"; o.pr.HeadOID = "next" }
	if _, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "new", ProposedOID: "next"}); err != nil {
		t.Fatalf("confirmed tip not admitted for follow-on publication: %v", err)
	}
}

// TestPublishConfirmsUncertainPushForNewResolveRef is the resolve-issue,
// initially-absent variant of the same-call case: the confirmation rule is
// mode-agnostic and must not depend on a pre-existing work ref.
func TestPublishConfirmsUncertainPushForNewResolveRef(t *testing.T) {
	p := goodPolicy(ModeResolveIssue)
	p.WorkInitiallyAbsent = true
	p.WorkAnchorOID = ""
	o := goodObserver(ModeResolveIssue)
	o.work.Exists = false
	o.work.OID = ""
	w := &fakePusher{ancestor: true, pushErr: errors.New("transport read-back failed")}
	e := engine(t, p, o, w)
	w.afterPush = func() { o.work.Exists = true; o.work.OID = "new" }
	got, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ProposedOID: "new"})
	if err != nil {
		t.Fatalf("uncertain push creating a new resolve ref rejected: %v", err)
	}
	if got.OID != "new" || !got.AlreadyPublished {
		t.Fatalf("uncertain push not confirmed idempotently: %#v", got)
	}
	if e.confirmed != "new" {
		t.Fatalf("confirmed tip not advanced to exact live OID: %q", e.confirmed)
	}
}

// TestPublishDropsConfirmationWhenPostPushPRCheckFails covers an abnormal
// postflight: the work ref advances to the proposal but the pinned PR head does
// not follow, so publication must fail and no in-process confirmation may
// survive to be reused as evidence for the next observation.
func TestPublishDropsConfirmationWhenPostPushPRCheckFails(t *testing.T) {
	o := goodObserver(ModeFixPR)
	w := &fakePusher{ancestor: true}
	e := engine(t, goodPolicy(ModeFixPR), o, w)
	w.afterPush = func() { o.work.OID = "new" } // PR head stays at "old"
	if _, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err == nil {
		t.Fatal("accepted post-push PR head mismatch")
	}
	if e.confirmed != "" {
		t.Fatalf("failed postflight left in-process confirmation: %q", e.confirmed)
	}
}

// TestPublishDropsConfirmationWhenPostPushBaseAncestryFails covers the other
// abnormal postflight branch: the exact OID is live and the PR identity is
// intact, but the proposal no longer includes the live base tip. Publication
// must fail and, like the PR-check branch, clear any in-process confirmation.
func TestPublishDropsConfirmationWhenPostPushBaseAncestryFails(t *testing.T) {
	o := goodObserver(ModeResolveIssue)
	// Pre-push base-inclusion and fast-forward checks pass; the post-push
	// base-inclusion recheck fails.
	w := &fakePusher{ancestorSeq: []bool{true, true, false}}
	e := engine(t, goodPolicy(ModeResolveIssue), o, w)
	w.afterPush = func() { o.work.OID = "new" }
	if _, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err == nil {
		t.Fatal("accepted post-push base ancestry failure")
	}
	if e.confirmed != "" {
		t.Fatalf("failed postflight left in-process confirmation: %q", e.confirmed)
	}
}

// TestPublishRejectsUncertainPushWithoutExactLiveOID is the negative half: an
// uncertain push whose exact proposed OID is not live must still fail closed and
// leave no in-process confirmation behind.
func TestPublishRejectsUncertainPushWithoutExactLiveOID(t *testing.T) {
	o := goodObserver(ModeFixPR)
	w := &fakePusher{ancestor: true, pushErr: errors.New("transport read-back failed")}
	e := engine(t, goodPolicy(ModeFixPR), o, w)
	w.afterPush = func() { o.work.OID = "foreign"; o.pr.HeadOID = "foreign" }
	if _, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err == nil {
		t.Fatal("confirmed an uncertain push whose exact proposed OID is not live")
	}
	if e.confirmed != "" {
		t.Fatalf("uncertain push advanced in-memory confirmed tip: %q", e.confirmed)
	}
	// The unconfirmed foreign head is not admitted: the next attempt fails.
	if _, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "foreign", ProposedOID: "next"}); err == nil {
		t.Fatal("accepted unconfirmed head")
	}
}

// postPushFailureObserver fails every world observation once the run's push has
// landed, so a test injects exactly the mandatory post-push failure.
type postPushFailureObserver struct {
	*fakeObserver
	pushed bool
	fail   error
}

func (o *postPushFailureObserver) Repository(ctx context.Context, repo, ref string) (RepositoryState, error) {
	if o.pushed && o.fail != nil {
		return RepositoryState{}, o.fail
	}
	return o.fakeObserver.Repository(ctx, repo, ref)
}

func (o *postPushFailureObserver) PullRequest(ctx context.Context, number int) (PullRequestState, error) {
	if o.pushed && o.fail != nil {
		return PullRequestState{}, o.fail
	}
	return o.fakeObserver.PullRequest(ctx, number)
}

// TestPublishPostPushObservationFailureGatesTheRetryEvidence pins what the
// retryable answer of a failed post-push observation must leave behind. When the
// world was never observed, the push attempt is the only evidence its own tip
// can have, so the retry the retryable answer enables confirms idempotently and
// pushes nothing again. A definite observation failure is a definite denial and
// keeps no evidence, so the same retry stays refused.
func TestPublishPostPushObservationFailureGatesTheRetryEvidence(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		transient bool
	}{
		{"transient", transientForgeError{}, true},
		{"definite", errors.New("provider refused the read"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			world := goodObserver(ModeFixPR)
			o := &postPushFailureObserver{fakeObserver: world, fail: tc.err}
			w := &fakePusher{ancestor: true}
			e, err := NewPolicyEngine(goodPolicy(ModeFixPR), o, w)
			if err != nil {
				t.Fatal(err)
			}
			w.afterPush = func() {
				world.work.OID, world.pr.HeadOID, o.pushed = "new", "new", true
			}
			_, err = e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
			if err == nil {
				t.Fatal("the injected post-push observation failure did not fail publication")
			}
			if got := forge.IsTransientAvailability(err); got != tc.transient {
				t.Fatalf("IsTransientAvailability = %v, want %v: %v", got, tc.transient, err)
			}
			if e.confirmed != "" {
				t.Fatalf("failed postflight left in-process confirmation: %q", e.confirmed)
			}
			wantAttempted := ""
			if tc.transient {
				wantAttempted = "new"
			}
			if e.attempted != wantAttempted {
				t.Fatalf("attempted tip = %q, want %q", e.attempted, wantAttempted)
			}

			o.fail = nil
			got, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "new", ProposedOID: "new"})
			if !tc.transient {
				if err == nil || !strings.Contains(err.Error(), "not an admitted or previously confirmed") {
					t.Fatalf("definite observation failure left retry evidence: err = %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("retry after transient post-push observation failure denied: %v", err)
			}
			if got.OID != "new" || !got.AlreadyPublished {
				t.Fatalf("retry did not confirm idempotently: %#v", got)
			}
			if w.pushes != 1 {
				t.Fatalf("pushes = %d, want the retry to push nothing again", w.pushes)
			}
			if e.confirmed != "new" || e.attempted != "" {
				t.Fatalf("confirmation = %q attempted = %q, want the observed confirmation to replace the attempt", e.confirmed, e.attempted)
			}
		})
	}
}

// TestPublishAttemptedTipRefusesConfirmationWhenLiveBaseAdvanced is the
// publication-authorization regression for the attempted path. A push whose
// mandatory post-push observation failed transiently leaves only attempted
// evidence, which is weaker than a completed postflight. If the live base then
// advances off the pushed tip before the retry, the exact-live-proposal shortcut
// must re-run the mandatory live-base ancestry check and refuse, never promote
// attempted to confirmed the way an uninterrupted postflight would reject.
func TestPublishAttemptedTipRefusesConfirmationWhenLiveBaseAdvanced(t *testing.T) {
	world := goodObserver(ModeFixPR)
	o := &postPushFailureObserver{fakeObserver: world, fail: transientForgeError{}}
	// Pre-push base inclusion and fast-forward pass; the retry's mandatory
	// post-push base-ancestry revalidation is the third answer and is false.
	w := &fakePusher{ancestorSeq: []bool{true, true, false}}
	e, err := NewPolicyEngine(goodPolicy(ModeFixPR), o, w)
	if err != nil {
		t.Fatal(err)
	}
	w.afterPush = func() { world.work.OID, world.pr.HeadOID, o.pushed = "new", "new", true }
	if _, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err == nil {
		t.Fatal("the injected post-push observation failure did not fail publication")
	}
	if e.attempted != "new" || e.confirmed != "" {
		t.Fatalf("attempted = %q confirmed = %q, want only the attempt recorded", e.attempted, e.confirmed)
	}
	// The retry observes the base advanced off the pushed tip while the proposal
	// and PR head remain live at it.
	o.fail = nil
	world.base.OID = "base3"
	if _, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "new", ProposedOID: "new"}); err == nil {
		t.Fatal("confirmed an attempted tip whose live base no longer includes the proposal")
	}
	if e.confirmed != "" {
		t.Fatalf("failed postflight promoted attempted to confirmed: %q", e.confirmed)
	}
	if w.pushes != 1 {
		t.Fatalf("pushes = %d, want the refused retry to push nothing again", w.pushes)
	}
}

// TestPublishAncestryReadFailureKeepsTheObservationClassification pins that a
// failed IsAncestor read at any mandatory pre-authorization Publish check
// travels with its own classification and leaves retryable evidence: a
// transient read answers retryable and lands on an idempotent re-run, while a
// definite read never becomes retryable.
func TestPublishAncestryReadFailureKeepsTheObservationClassification(t *testing.T) {
	for _, s := range []struct {
		name   string
		seq    func(error) []error
		pushed bool
	}{
		{"pre-push base inclusion", func(err error) []error { return []error{err} }, false},
		{"pre-push fast-forward", func(err error) []error { return []error{nil, err} }, false},
		{"post-push base recheck", func(err error) []error { return []error{nil, nil, err} }, true},
	} {
		for _, tc := range []struct {
			name      string
			err       error
			transient bool
		}{
			{"transient", transientForgeError{}, true},
			{"definite", errors.New("provider refused the read"), false},
		} {
			t.Run(s.name+"/"+tc.name, func(t *testing.T) {
				o := goodObserver(ModeResolveIssue)
				w := &fakePusher{ancestor: true, ancestorErrSeq: s.seq(tc.err)}
				e := engine(t, goodPolicy(ModeResolveIssue), o, w)
				w.afterPush = func() { o.work.OID = "new" }
				_, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
				if err == nil {
					t.Fatal("the injected ancestry read failure did not fail publication")
				}
				if got := forge.IsTransientAvailability(err); got != tc.transient {
					t.Fatalf("IsTransientAvailability = %v, want %v: %v", got, tc.transient, err)
				}
				if strings.Contains(err.Error(), "publication denied") {
					t.Fatalf("a failed ancestry read is worded as a definite denial: %v", err)
				}
				if e.confirmed != "" {
					t.Fatalf("failed ancestry check left in-process confirmation: %q", e.confirmed)
				}
				wantPushes, wantAttempted := 0, ""
				if s.pushed {
					wantPushes = 1
					if tc.transient {
						wantAttempted = "new"
					}
				}
				if w.pushes != wantPushes {
					t.Fatalf("pushes = %d, want %d", w.pushes, wantPushes)
				}
				if e.attempted != wantAttempted {
					t.Fatalf("attempted = %q, want %q", e.attempted, wantAttempted)
				}
				if !tc.transient {
					return
				}
				w.ancestorErrSeq = nil
				got, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"})
				if err != nil {
					t.Fatalf("retry after transient ancestry read failure denied: %v", err)
				}
				if e.confirmed != "new" {
					t.Fatalf("confirmation = %q, want the retry to complete the postflight", e.confirmed)
				}
				if s.pushed {
					if !got.AlreadyPublished || w.pushes != 1 {
						t.Fatalf("retry re-pushed or did not confirm idempotently: %#v pushes %d", got, w.pushes)
					}
				} else if got.AlreadyPublished || w.pushes != 1 {
					t.Fatalf("pre-push retry did not publish once: %#v pushes %d", got, w.pushes)
				}
			})
		}
	}
}

// TestPublishShortcutAncestryReadFailureKeepsAttemptEvidence pins that the
// exact-live-proposal shortcut forwards a failed ancestry revalidation with its
// classification and keeps the attempted evidence a later retry still needs.
func TestPublishShortcutAncestryReadFailureKeepsAttemptEvidence(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		transient bool
	}{
		{"transient", transientForgeError{}, true},
		{"definite", errors.New("provider refused the read"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			world := goodObserver(ModeFixPR)
			o := &postPushFailureObserver{fakeObserver: world, fail: transientForgeError{}}
			w := &fakePusher{ancestor: true, ancestorErrSeq: []error{nil, nil, tc.err}}
			e, err := NewPolicyEngine(goodPolicy(ModeFixPR), o, w)
			if err != nil {
				t.Fatal(err)
			}
			w.afterPush = func() { world.work.OID, world.pr.HeadOID, o.pushed = "new", "new", true }
			if _, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err == nil {
				t.Fatal("the injected post-push observation failure did not fail publication")
			}
			o.fail = nil
			_, err = e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "new", ProposedOID: "new"})
			if err == nil {
				t.Fatal("the shortcut succeeded despite the injected ancestry read failure")
			}
			if got := forge.IsTransientAvailability(err); got != tc.transient {
				t.Fatalf("IsTransientAvailability = %v, want %v: %v", got, tc.transient, err)
			}
			if strings.Contains(err.Error(), "publication denied") {
				t.Fatalf("a failed ancestry read is worded as a definite denial: %v", err)
			}
			if e.attempted != "new" || e.confirmed != "" {
				t.Fatalf("ancestry read failure changed the evidence: confirmed %q attempted %q", e.confirmed, e.attempted)
			}
		})
	}
}

// TestSnapshotForControlPreservesTheObservationClassification pins that the
// snapshot render forwards a failed pinned-ref observation with its
// classification intact: the wrapper may fix the message, but a transient
// failure must stay retryable through it and a definite one must not become
// retryable.
func TestSnapshotForControlPreservesTheObservationClassification(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		transient bool
	}{
		{"transient", transientForgeError{}, true},
		{"definite", errors.New("provider refused the read"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, err := NewPolicyEngineWithSnapshotter(goodPolicy(ModeResolveIssue), failingServerObserver{err: tc.err}, &fakePusher{}, raceSnapshotter{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := e.SnapshotForControl(context.Background()); err == nil {
				t.Fatal("snapshot succeeded despite the injected observation failure")
			} else if got := forge.IsTransientAvailability(err); got != tc.transient {
				t.Fatalf("IsTransientAvailability = %v, want %v: %v", got, tc.transient, err)
			}
		})
	}
}

// TestAttemptedTipDoesNotAuthorizeForgeWrites pins that attempted evidence is
// re-entry trust only: a pull-request create or metadata update — forge writes
// that must rest on a publication whose postflight completed — is refused on an
// attempted tip the engine has not confirmed, and the forge is never reached.
// The same tip once confirmed is accepted, so the refusal is the missing
// postflight, not merely a non-anchor head.
func TestAttemptedTipDoesNotAuthorizeForgeWrites(t *testing.T) {
	t.Run("create", func(t *testing.T) {
		o := goodObserver(ModeResolveIssue)
		o.work.OID = "new"
		e := engine(t, goodPolicy(ModeResolveIssue), o, &fakePusher{})
		e.attempted = "new"
		if _, _, err := e.CreatePullRequest(context.Background(), "new", "title", "Closes org/repo#502", false); err == nil {
			t.Fatal("create opened a pull request at an unconfirmed attempted tip")
		}
		if o.created.Body != "" {
			t.Fatal("attempted tip reached the pull request forge write")
		}
		e.confirmed, e.attempted = "new", ""
		if _, _, err := e.CreatePullRequest(context.Background(), "new", "title", "Closes org/repo#502", false); err == nil {
			return
		}
		if o.created.Body == "" {
			t.Fatal("confirmed tip did not reach the pull request forge write")
		}
	})
	t.Run("update", func(t *testing.T) {
		o := goodObserver(ModeFixPR)
		o.work.OID, o.pr.HeadOID = "new", "new"
		e := engine(t, goodPolicy(ModeFixPR), o, &fakePusher{})
		e.attempted = "new"
		if err := e.UpdateFixPR(context.Background(), UpdatePullRequest{Title: "t"}); err == nil {
			t.Fatal("metadata update ran at an unconfirmed attempted tip")
		}
		if o.updated.Title != "" {
			t.Fatal("attempted tip reached the pull request update forge write")
		}
		e.confirmed, e.attempted = "new", ""
		if err := e.UpdateFixPR(context.Background(), UpdatePullRequest{Title: "t2"}); err != nil {
			t.Fatalf("metadata update at a confirmed tip rejected: %v", err)
		}
		if o.updated.Title != "t2" {
			t.Fatalf("pinned PR was not updated: %#v", o.updated)
		}
	})
}

// postCreateReadFailureObserver fails the n-th Repository re-observation that
// follows the pull-request create, so a test injects a read failure into the
// post-create base and work checks specifically.
type postCreateReadFailureObserver struct {
	*fakeObserver
	fail       error
	created    bool
	readsAfter int
	failAfter  int
}

func (o *postCreateReadFailureObserver) CreatePullRequest(ctx context.Context, in CreatePullRequest) (int, error) {
	number, err := o.fakeObserver.CreatePullRequest(ctx, in)
	o.created = true
	return number, err
}

func (o *postCreateReadFailureObserver) Repository(ctx context.Context, repo, ref string) (RepositoryState, error) {
	if o.created && o.fail != nil {
		o.readsAfter++
		if o.readsAfter >= o.failAfter {
			return RepositoryState{}, o.fail
		}
	}
	return o.fakeObserver.Repository(ctx, repo, ref)
}

func TestCreatePRPostCreateReadFailureNamesTheReadNotADenial(t *testing.T) {
	for _, s := range []struct {
		name      string
		failAfter int
		wantMsg   string
	}{
		{"base", 1, "observe pinned base after create failed"},
		{"work", 2, "observe pinned work ref after create failed"},
	} {
		for _, tc := range []struct {
			name      string
			err       error
			transient bool
		}{
			{"transient", transientForgeError{}, true},
			{"definite", errors.New("provider refused the read"), false},
		} {
			t.Run(s.name+"/"+tc.name, func(t *testing.T) {
				world := goodObserver(ModeResolveIssue)
				world.work.OID = "new"
				o := &postCreateReadFailureObserver{fakeObserver: world, fail: tc.err, failAfter: s.failAfter}
				e, err := NewPolicyEngine(goodPolicy(ModeResolveIssue), o, &fakePusher{})
				if err != nil {
					t.Fatal(err)
				}
				e.confirmed = "new"
				_, _, err = e.CreatePullRequest(context.Background(), "new", "title", "Closes org/repo#502", false)
				if err == nil {
					t.Fatal("create succeeded despite the injected post-create read failure")
				}
				if got := forge.IsTransientAvailability(err); got != tc.transient {
					t.Fatalf("IsTransientAvailability = %v, want %v: %v", got, tc.transient, err)
				}
				if !strings.Contains(err.Error(), s.wantMsg) || strings.Contains(err.Error(), "publication denied") {
					t.Fatalf("post-create read failure mis-worded: %v", err)
				}
			})
		}
	}
}

func TestUpdateFixPRGuardsPinnedIdentity(t *testing.T) {
	o := goodObserver(ModeFixPR)
	e := engine(t, goodPolicy(ModeFixPR), o, &fakePusher{})
	if err := e.UpdateFixPR(context.Background(), UpdatePullRequest{Title: "reviewed"}); err != nil {
		t.Fatalf("allowed metadata update rejected: %v", err)
	}
	if o.updated.Title != "reviewed" {
		t.Fatal("pinned PR was not updated")
	}
	for _, mutate := range []func(*fakeObserver){
		func(o *fakeObserver) { o.pr.HeadRepo = "foreign/repo" },
		func(o *fakeObserver) { o.work.OID = "foreign" },
	} {
		candidate := goodObserver(ModeFixPR)
		mutate(candidate)
		if err := engine(t, goodPolicy(ModeFixPR), candidate, &fakePusher{}).UpdateFixPR(context.Background(), UpdatePullRequest{Body: "body"}); err == nil {
			t.Fatal("accepted foreign PR identity or head")
		}
	}
	if err := e.UpdateFixPR(context.Background(), UpdatePullRequest{}); err == nil {
		t.Fatal("accepted empty update")
	}
	if err := engine(t, goodPolicy(ModeResolveIssue), goodObserver(ModeResolveIssue), &fakePusher{}).UpdateFixPR(context.Background(), UpdatePullRequest{Title: "bad"}); err == nil {
		t.Fatal("resolve-issue updated a PR")
	}
}

func TestUpdateFixPRAllowsConfirmedHeadAfterPublishAndRejectsForeignTip(t *testing.T) {
	o := goodObserver(ModeFixPR)
	w := &fakePusher{ancestor: true}
	e := engine(t, goodPolicy(ModeFixPR), o, w)
	// A successful publish advances the PR and work tips to "new" and confirms it.
	w.afterPush = func() { o.work.OID = "new"; o.pr.HeadOID = "new" }
	if _, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err != nil {
		t.Fatalf("publish old->new failed: %v", err)
	}
	// Metadata update at the exact new PR/work tip must now succeed.
	if err := e.UpdateFixPR(context.Background(), UpdatePullRequest{Title: "t2", Body: "b2"}); err != nil {
		t.Fatalf("metadata update at confirmed new tip rejected: %v", err)
	}
	if o.updated.Title != "t2" || o.updated.Body != "b2" {
		t.Fatalf("pinned PR was not updated: %#v", o.updated)
	}
	// A foreign tip this run never published is not admitted.
	o.work.OID = "foreign"
	o.pr.HeadOID = "foreign"
	if err := e.UpdateFixPR(context.Background(), UpdatePullRequest{Title: "x"}); err == nil {
		t.Fatal("accepted foreign head for metadata update")
	}
}

// TestCommentFixPRPostsPinnedSummary pins the trusted control path's forge
// write for the follow-up summary: a fix-pr policy posts the comment on the
// pinned pull request at the pinned head, and the observer records exactly
// that write.
func TestCommentFixPRPostsPinnedSummary(t *testing.T) {
	o := goodObserver(ModeFixPR)
	e := engine(t, goodPolicy(ModeFixPR), o, &fakePusher{})
	if err := e.CommentPullRequest(context.Background(), "<!-- courier-notice:fix-pr-summary:run-1 -->\n\nsummary"); err != nil {
		t.Fatalf("allowed comment rejected: %v", err)
	}
	if o.comments != 1 || o.commentedNumber != 7 || !strings.Contains(o.commentedBody, "fix-pr-summary:run-1") {
		t.Fatalf("pinned PR was not commented as pinned: comments=%d number=%d body=%q", o.comments, o.commentedNumber, o.commentedBody)
	}
}

// TestCommentFixPRGuardsPinnedIdentity pins the mode and identity gates: only
// a fix-pr policy comments, only on the pinned open pull request at its exact
// live head, and never with an empty body.
func TestCommentFixPRGuardsPinnedIdentity(t *testing.T) {
	for _, mutate := range []func(*fakeObserver){
		func(o *fakeObserver) { o.pr.HeadRepo = "foreign/repo" },
		func(o *fakeObserver) { o.work.OID = "foreign" },
		func(o *fakeObserver) { o.pr.State = "closed" },
		func(o *fakeObserver) { o.pr.Number = 99 },
	} {
		candidate := goodObserver(ModeFixPR)
		mutate(candidate)
		if err := engine(t, goodPolicy(ModeFixPR), candidate, &fakePusher{}).CommentPullRequest(context.Background(), "body"); err == nil {
			t.Fatal("accepted foreign PR identity, head, closed PR, or wrong number")
		}
	}
	o := goodObserver(ModeFixPR)
	e := engine(t, goodPolicy(ModeFixPR), o, &fakePusher{})
	if err := e.CommentPullRequest(context.Background(), "   \n  "); err == nil {
		t.Fatal("accepted empty comment")
	}
	if o.comments != 0 {
		t.Fatalf("empty comment reached the forge: %d posts", o.comments)
	}
	if err := engine(t, goodPolicy(ModeResolveIssue), goodObserver(ModeResolveIssue), &fakePusher{}).CommentPullRequest(context.Background(), "bad"); err == nil {
		t.Fatal("resolve-issue commented a PR")
	}
	if err := engine(t, contributePolicy(), goodObserver(ModeContribute), &fakePusher{}).CommentPullRequest(context.Background(), "bad"); err == nil {
		t.Fatal("contribute commented a PR")
	}
}

// TestCommentFixPRAllowsConfirmedHeadAfterPublishAndRejectsForeignTip mirrors
// the metadata-update contract for the comment route: a comment posts at the
// exact confirmed published head, and a foreign tip this run never published
// is never commented on.
func TestCommentFixPRAllowsConfirmedHeadAfterPublishAndRejectsForeignTip(t *testing.T) {
	o := goodObserver(ModeFixPR)
	w := &fakePusher{ancestor: true}
	e := engine(t, goodPolicy(ModeFixPR), o, w)
	w.afterPush = func() { o.work.OID = "new"; o.pr.HeadOID = "new" }
	if _, err := e.Publish(context.Background(), PublicationRequest{RunUID: "uid-1", ExpectedWorkOID: "old", ProposedOID: "new"}); err != nil {
		t.Fatalf("publish old->new failed: %v", err)
	}
	if err := e.CommentPullRequest(context.Background(), "summary at confirmed tip"); err != nil {
		t.Fatalf("comment at confirmed new tip rejected: %v", err)
	}
	if o.commentedBody != "summary at confirmed tip" {
		t.Fatalf("pinned PR was not commented: %#v", o)
	}
	o.work.OID = "foreign"
	o.pr.HeadOID = "foreign"
	if err := e.CommentPullRequest(context.Background(), "x"); err == nil {
		t.Fatal("accepted foreign head for comment")
	}
}

// TestCommentFixPRClassifiesProviderFailure pins the route boundary of the
// comment write's classification: a transient forge failure stays retryable
// (the world was never observed), a definite refusal stays definite.
func TestCommentFixPRClassifiesProviderFailure(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		transient bool
	}{
		{"transient", transientForgeError{}, true},
		{"definite", errors.New("provider refused the comment"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := goodObserver(ModeFixPR)
			o.commentErr = tc.err
			e := engine(t, goodPolicy(ModeFixPR), o, &fakePusher{})
			err := e.CommentPullRequest(context.Background(), "body")
			if err == nil {
				t.Fatal("comment succeeded despite the injected forge failure")
			}
			if got := forge.IsTransientAvailability(err); got != tc.transient {
				t.Fatalf("IsTransientAvailability = %v, want %v: %v", got, tc.transient, err)
			}
		})
	}
}

// TestListPullRequestCommentsRequiresFixPR pins the mode gate: the comment
// listing is the fix-pr trusted control path's marker-dedup read, so a
// non-fix-pr policy is refused before any observer read.
func TestListPullRequestCommentsRequiresFixPR(t *testing.T) {
	for _, tc := range []struct {
		mode   Mode
		policy Policy
	}{
		{ModeResolveIssue, goodPolicy(ModeResolveIssue)},
		{ModeContribute, contributePolicy()},
	} {
		e, err := NewPolicyEngine(tc.policy, goodObserver(tc.mode), &fakePusher{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.ListPullRequestComments(context.Background()); err == nil {
			t.Fatalf("%s policy read the comment listing", tc.mode)
		}
	}
}

// TestListPullRequestCommentsReturnsPinnedListing pins the happy path: a
// fix-pr policy at the pinned head reads the complete listing on the pinned
// pull request through the observer.
func TestListPullRequestCommentsReturnsPinnedListing(t *testing.T) {
	o := goodObserver(ModeFixPR)
	o.listComments = []forge.Comment{{ID: "1", Body: "marker"}, {ID: "2", Body: "summary"}}
	e := engine(t, goodPolicy(ModeFixPR), o, &fakePusher{})
	comments, err := e.ListPullRequestComments(context.Background())
	if err != nil {
		t.Fatalf("allowed listing rejected: %v", err)
	}
	if len(comments) != 2 || comments[0].ID != "1" || comments[1].ID != "2" {
		t.Fatalf("listing = %#v, want the pinned listing", comments)
	}
}

// TestListPullRequestCommentsWrapsProviderFailure pins the classification
// boundary: an observer listing failure is wrapped in providerFailure, and
// the classification survives — transient stays retryable, definite stays a
// denial.
func TestListPullRequestCommentsWrapsProviderFailure(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		transient bool
	}{
		{"transient", transientForgeError{}, true},
		{"definite", errors.New("provider refused the listing"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := goodObserver(ModeFixPR)
			o.listCommentsErr = tc.err
			e := engine(t, goodPolicy(ModeFixPR), o, &fakePusher{})
			_, err := e.ListPullRequestComments(context.Background())
			if err == nil {
				t.Fatal("listing succeeded despite the injected observer failure")
			}
			var failure *providerFailure
			if !errors.As(err, &failure) {
				t.Fatalf("error = %v (%T), want a providerFailure wrap", err, err)
			}
			if got := forge.IsTransientAvailability(err); got != tc.transient {
				t.Fatalf("IsTransientAvailability = %v, want %v: %v", got, tc.transient, err)
			}
		})
	}
}

// postCommentMutationObserver mutates the world right after the comment write
// lands, so a test injects a post-write identity move into the re-observation.
type postCommentMutationObserver struct {
	*fakeObserver
	after func()
}

func (o *postCommentMutationObserver) CommentPullRequest(ctx context.Context, number int, body string) error {
	err := o.fakeObserver.CommentPullRequest(ctx, number, body)
	if o.after != nil {
		after := o.after
		o.after = nil
		after()
	}
	return err
}

// TestCommentFixPRPostWriteIdentityCheck pins the mandatory post-write
// re-observation: a comment that landed on a pull request whose identity moved
// underneath it is never reported as posted.
func TestCommentFixPRPostWriteIdentityCheck(t *testing.T) {
	o := goodObserver(ModeFixPR)
	mutating := &postCommentMutationObserver{fakeObserver: o}
	mutating.after = func() { o.pr.HeadOID = "moved" }
	e, err := NewPolicyEngine(goodPolicy(ModeFixPR), mutating, &fakePusher{})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.CommentPullRequest(context.Background(), "body"); err == nil {
		t.Fatal("comment reported posted despite the post-write identity move")
	} else if !strings.Contains(err.Error(), "post-comment") {
		t.Fatalf("post-write failure mis-worded: %v", err)
	}
}

func TestNewEngineFailsClosedOnMissingCapabilityAndBadPolicy(t *testing.T) {
	if _, err := NewPolicyEngine(goodPolicy(ModeFixPR), goodObserver(ModeFixPR), nil); err == nil {
		t.Fatal("missing pusher accepted")
	}
	p := goodPolicy(ModeFixPR)
	p.WorkRepo = ""
	if _, err := NewPolicyEngine(p, goodObserver(ModeFixPR), &fakePusher{}); err == nil {
		t.Fatal("incomplete policy accepted")
	}
}
func TestCreatePRGuardsPinnedHeadAndReturnedIdentity(t *testing.T) {
	o := goodObserver(ModeResolveIssue)
	o.work.OID = "candidate"
	w := &fakePusher{}
	e := engine(t, goodPolicy(ModeResolveIssue), o, w)
	// The body must satisfy linkage before the engine ever touches
	// the work ref; "body" by itself is rejected before the head
	// guard runs, so the first error is the linkage rejection. Use
	// a body with valid linkage to exercise the head guard.
	if _, _, err := e.CreatePullRequest(context.Background(), "candidate", "title", "body", false); err == nil {
		t.Fatal("create accepted with missing linkage")
	}
	if _, _, err := e.CreatePullRequest(context.Background(), "candidate", "title", "Closes org/repo#502", false); err == nil {
		t.Fatal("create accepted without exact pinned work tip")
	}
	o.work.Exists = false
	o.work.OID = ""
	o.pulls = []PullRequestState{{Number: 9, HeadRepo: "fork/repo", HeadRef: "courier/work"}}
	if _, _, err := e.CreatePullRequest(context.Background(), "candidate", "title", "Closes org/repo#502", false); err == nil {
		t.Fatal("ignored same-name fork PR")
	}
}

// TestCreatePREnforcesSourceIssueLinkageBeforeForgeWrite is the broker half
// of the resolve-issue linkage contract. The linkage check runs first, so a
// body that names the wrong issue, a different source repository, an
// ambiguous multiple-match body, or no supported closing keyword at all is
// rejected before the broker calls CreatePullRequest on the underlying
// observer. The observer's CreatePullRequest is therefore never reached for
// an invalid body.
func TestCreatePREnforcesSourceIssueLinkageBeforeForgeWrite(t *testing.T) {
	o := goodObserver(ModeResolveIssue)
	o.work.OID = "candidate"
	w := &fakePusher{}
	e := engine(t, goodPolicy(ModeResolveIssue), o, w)
	cases := []struct {
		name string
		body string
	}{
		{"no-closing-reference", "This change ships the icon assets and updates the manifest."},
		{"vague-addresses", "Addresses #502"},
		{"wrong-issue-number", "Closes #999"},
		{"wrong-source-repository", "Closes other/repo#502"},
		{"ambiguous-multiple", "Closes #502. Closes #503."},
		{"substring-fake", "discloses #502"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := e.CreatePullRequest(context.Background(), "candidate", "title", tc.body, false); err == nil {
				t.Fatalf("create accepted body %q without valid linkage", tc.body)
			}
			if o.created.Body != "" {
				t.Fatalf("observer CreatePullRequest called with body %q despite invalid linkage", o.created.Body)
			}
		})
	}
}

func TestCreatePRAcceptsValidLinkage(t *testing.T) {
	o := goodObserver(ModeResolveIssue)
	w := &fakePusher{}
	e := engine(t, goodPolicy(ModeResolveIssue), o, w)
	// For a body that satisfies linkage, the linkage check must
	// not be the cause of any error. The fake observer's identity
	// does not match the pinned policy, so CreatePullRequest will
	// fail at the post-create identity check; that is fine — the
	// test only proves the failure is not a linkage rejection. The
	// observer is reached (o.created is set) once linkage has
	// passed and the head guards have accepted "old" as the
	// admitted anchor, so an empty created body indicates a
	// non-linkage guard rejected before the forge write.
	for _, body := range []string{
		"Closes #502",
		"Fixes #502",
		"Closes org/repo#502",
		"This change ships the icon assets. Closes #502.\n",
	} {
		o.created = CreatePullRequest{}
		_, _, err := e.CreatePullRequest(context.Background(), "old", "title", body, false)
		if err != nil {
			var le *LinkageError
			if errors.As(err, &le) {
				t.Fatalf("body %q rejected by linkage: %v", body, err)
			}
			continue
		}
		if o.created.Body == "" {
			t.Fatalf("body %q: accepted without reaching the observer", body)
		}
	}
}

func TestValidatePolicyRejectsResolveIssueWithoutSourceIssue(t *testing.T) {
	p := goodPolicy(ModeResolveIssue)
	p.SourceIssue = SourceIssue{}
	if _, err := NewPolicyEngine(p, goodObserver(ModeResolveIssue), &fakePusher{}); err == nil {
		t.Fatal("resolve-issue policy without SourceIssue accepted")
	}
}

func TestValidatePolicyRejectsResolveIssueWithMismatchedSourceRepo(t *testing.T) {
	p := goodPolicy(ModeResolveIssue)
	p.SourceIssue = SourceIssue{Owner: "other", Name: "repo", Number: 502}
	if _, err := NewPolicyEngine(p, goodObserver(ModeResolveIssue), &fakePusher{}); err == nil {
		t.Fatal("resolve-issue policy with mismatched source repository accepted")
	}
}

// --- criterion-evidence boundary at CreatePullRequest (#281) ---

// adoptObserver completes the create flow: its CreatePullRequest adopts the
// created identity so the engine's full post-create verification (read-back,
// head recheck) succeeds and a passing body can be asserted end to end.
type adoptObserver struct{ *fakeObserver }

func (a *adoptObserver) CreatePullRequest(ctx context.Context, in CreatePullRequest) (int, error) {
	number, err := a.fakeObserver.CreatePullRequest(ctx, in)
	if err != nil {
		return number, err
	}
	a.pr = PullRequestState{Number: number, State: "open", BaseRepo: in.BaseRepo, BaseRef: in.BaseRef, HeadRepo: in.HeadRepo, HeadRef: in.HeadRef, HeadOID: a.work.OID, Title: in.Title, Body: in.Body, Draft: in.Draft}
	a.pulls = []PullRequestState{a.pr}
	return number, nil
}

func criteriaEngine(t *testing.T, p Policy, o *adoptObserver) *PolicyEngine {
	t.Helper()
	e, err := NewPolicyEngine(p, o, &fakePusher{})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func galleryResolvePolicy(set CriterionSet) Policy {
	return Policy{RunUID: "uid-1", Mode: ModeResolveIssue, Provider: "gh", BaseRepo: "misospace/miso-gallery", BaseRef: "main", BaseOID: "base1", WorkRepo: "misospace/miso-gallery", WorkRef: "courier/work", WorkAnchorOID: "old", SourceIssue: misoGalleryIssue, Criteria: set}
}

func galleryResolveObserver() *adoptObserver {
	return &adoptObserver{fakeObserver: &fakeObserver{
		base: RepositoryState{Repo: "misospace/miso-gallery", Ref: "main", Exists: true, OID: "base2", Default: true, Protected: true},
		work: RepositoryState{Repo: "misospace/miso-gallery", Ref: "courier/work", Exists: true, OID: "old", ProtectionKnown: true, Writable: true, WriteKnown: true},
	}}
}

// TestCreatePREnforcesCriterionEvidenceBeforeForgeWrite is the native
// boundary of #281: every violation class is refused with the structured
// *CriteriaError naming the defect, and the observer's CreatePullRequest —
// the only forge write on this path — is never reached.
func TestCreatePREnforcesCriterionEvidenceBeforeForgeWrite(t *testing.T) {
	set := pinMisoGallerySet(t)
	honest := loadFixture(t, "miso-gallery-505-pr-honest.md")
	cases := []struct {
		name   string
		body   string
		assert func(*testing.T, *CriteriaError)
	}{
		{"block-missing", "Closes misospace/miso-gallery#502.\n\nShips the assets; the manifest is updated too.", func(t *testing.T, e *CriteriaError) {
			if !errors.Is(e, ErrCriteriaBlockMissing) {
				t.Errorf("want ErrCriteriaBlockMissing sentinel, reason %q", e.Reason)
			}
		}},
		{"missing-criterion-and-coverage-lie", loadFixture(t, "miso-gallery-505-pr-partial.md"), func(t *testing.T, e *CriteriaError) {
			if len(e.Missing) != 1 || e.Missing[0] != "AC-2" {
				t.Errorf("missing = %v, want [AC-2]", e.Missing)
			}
			if e.CoverageClaim != CoverageFull || e.CoverageDerived != CoveragePartial {
				t.Errorf("coverage claim %q derived %q: omitting AC-2 cannot claim full", e.CoverageClaim, e.CoverageDerived)
			}
		}},
		{"unknown-criterion", honest + "\n- AC-4 " + digestString("invented") + ": unknown\n", func(t *testing.T, e *CriteriaError) {
			if len(e.Unknown) != 1 || e.Unknown[0] != "AC-4" {
				t.Errorf("unknown = %v, want [AC-4]; the model cannot add criteria", e.Unknown)
			}
		}},
		{"malformed-trailing-row", honest + "\n- AC-\n", func(t *testing.T, e *CriteriaError) {
			if !strings.Contains(e.Reason, "malformed row") {
				t.Errorf("structural block defects must also travel as the structured type: %q", e.Reason)
			}
		}},
		{"stale-set-digest", strings.Replace(honest, set.Digest, "sha256:"+strings.Repeat("a", 64), 1), func(t *testing.T, e *CriteriaError) {
			if !strings.Contains(e.Reason, "the admitted criterion set is "+set.Digest) {
				t.Errorf("reason must name the admitted set digest: %q", e.Reason)
			}
		}},
		{"regression-check-without-location", strings.Replace(honest, "regression-check - `Dockerfile` `COPY assets/ assets/` ships the three PNGs; `tests/test_dockerfile_packaging.py::test_dockerfile_packages_assets` fails if that COPY line is removed", "regression-check - inspected by hand, no automation", 1), func(t *testing.T, e *CriteriaError) {
			if len(e.BadStatus) != 1 || e.BadStatus[0] != "AC-1" {
				t.Errorf("bad status = %v, want [AC-1] (automated claim with no citable location)", e.BadStatus)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			o := galleryResolveObserver()
			e := criteriaEngine(t, galleryResolvePolicy(set), o)
			_, report, err := e.CreatePullRequest(context.Background(), "old", "title", tc.body, false)
			if err == nil {
				t.Fatalf("create accepted a %s body", tc.name)
			}
			var cerr *CriteriaError
			if !errors.As(err, &cerr) {
				t.Fatalf("want *CriteriaError, got %T: %v", err, err)
			}
			if report != nil {
				t.Error("a rejected body must not surface a report")
			}
			if o.created.Body != "" {
				t.Fatalf("observer CreatePullRequest reached the forge despite %s rejection", tc.name)
			}
			tc.assert(t, cerr)
		})
	}
}

// TestCreatePRLinkagePrecedesCriterionEvidence pins the boundary order with
// bodies that fail both contracts at once: whichever order enforcement
// happened in, the answer must come from the linkage contract, never the
// criteria contract.
func TestCreatePRLinkagePrecedesCriterionEvidence(t *testing.T) {
	set := pinMisoGallerySet(t)
	o := galleryResolveObserver()
	e := criteriaEngine(t, galleryResolvePolicy(set), o)
	for name, body := range map[string]string{
		"no-block":      "Addresses the icon assets.",
		"perfect-block": "Addresses the icon assets.\n\n" + honestBlockFor(set),
	} {
		_, _, err := e.CreatePullRequest(context.Background(), "old", "title", body, false)
		if err == nil {
			t.Fatalf("%s: create accepted a body without a closing reference", name)
		}
		var le *LinkageError
		if !errors.As(err, &le) {
			t.Fatalf("%s: want linkage rejection, got %v", name, err)
		}
		var cerr *CriteriaError
		if errors.As(err, &cerr) {
			t.Fatalf("%s: criteria contract answered before linkage: %v", name, err)
		}
	}
}

func honestBlockFor(set CriterionSet) string {
	var b strings.Builder
	b.WriteString("courier-criteria:v1 source=" + strings.ToLower(set.Issue.Canonical()) + "#" + strconv.Itoa(set.Issue.Number) + " set=" + set.Digest + " coverage=full\n\n")
	for _, c := range set.Criteria {
		b.WriteString("- " + c.ID + " " + c.Digest + ": regression-check - internal/broker/criteria.go covers " + c.ID + "\n")
	}
	return b.String()
}

// TestCreatePRAcceptsHonestCriterionEvidence covers the two honest records
// from the shared truth table: both pass the native boundary, reach the
// forge write, and the parsed report surfaces its derived coverage to the
// caller — partial stays visible as partial.
func TestCreatePRAcceptsHonestCriterionEvidence(t *testing.T) {
	set := pinMisoGallerySet(t)
	for _, tc := range []struct{ fixture, want string }{
		{"miso-gallery-505-pr-honest.md", CoverageFull},
		{"miso-gallery-505-pr-honest-partial.md", CoveragePartial},
	} {
		t.Run(tc.want, func(t *testing.T) {
			body := loadFixture(t, tc.fixture)
			o := galleryResolveObserver()
			e := criteriaEngine(t, galleryResolvePolicy(set), o)
			pr, report, err := e.CreatePullRequest(context.Background(), "old", "title", body, false)
			if err != nil {
				t.Fatalf("honest %s record rejected: %v", tc.want, err)
			}
			if report == nil || report.Coverage != tc.want || report.DerivedCoverage(set) != tc.want {
				t.Fatalf("report = %+v, want derived coverage %s surfaced to the caller", report, tc.want)
			}
			if o.created.Body != body || pr.Number != 42 {
				t.Fatalf("forge write mismatch: created=%+v pr=%+v", o.created, pr)
			}
		})
	}
}

// TestCreatePRCriterionEvidenceVacuousPaths: a pinned empty set and an
// unpinned pre-contract policy are both vacuous passes — linkage remains
// the only body contract, with no report and no refusal.
func TestCreatePRCriterionEvidenceVacuousPaths(t *testing.T) {
	empty, err := ExtractCriteria("No acceptance section here.\n\n- this is not an acceptance section", misoGalleryIssue)
	if err != nil || !empty.IsEmpty() || !empty.IsPinned() {
		t.Fatalf("want a pinned empty set, got %+v err %v", empty, err)
	}
	for name, set := range map[string]CriterionSet{"pinned-empty": empty, "unpinned": {}} {
		t.Run(name, func(t *testing.T) {
			o := galleryResolveObserver()
			e := criteriaEngine(t, galleryResolvePolicy(set), o)
			_, report, err := e.CreatePullRequest(context.Background(), "old", "title", "Closes #502. Ships the assets with no evidence block.", false)
			if err != nil {
				t.Fatalf("vacuous %s policy rejected: %v", name, err)
			}
			if report != nil {
				t.Errorf("no block was required; report = %+v", report)
			}
			if o.created.Body == "" {
				t.Fatal("observer was not reached")
			}
		})
	}
}

// --- contribute mode: fork-backed publication (#599) ---

func contributePolicy() Policy {
	return Policy{RunUID: "uid-1", Mode: ModeContribute, Provider: "gh", BaseRepo: "org/repo", BaseRef: "main", BaseOID: "base1", WorkRepo: "fork/repo", WorkRef: "courier/org/repo/goal-abc", WorkAnchorOID: "old", SourceIssue: SourceIssue{Owner: "org", Name: "repo", Number: 502}}
}

func forkObserver() *adoptObserver {
	return &adoptObserver{fakeObserver: &fakeObserver{
		base: RepositoryState{Repo: "org/repo", Ref: "main", Exists: true, OID: "base2", Default: true, Protected: true},
		work: RepositoryState{Repo: "fork/repo", Ref: "courier/org/repo/goal-abc", Exists: true, OID: "old", ProtectionKnown: true, Writable: true, WriteKnown: true},
	}}
}

func TestValidatePolicyContributeRequiresDistinctFork(t *testing.T) {
	p := contributePolicy()
	p.WorkRepo = p.BaseRepo
	if _, err := NewPolicyEngine(p, forkObserver(), &fakePusher{}); err == nil {
		t.Fatal("contribute policy with the base as its own head repository accepted")
	}
}

func TestValidatePolicyContributeOptionalSourceIssue(t *testing.T) {
	p := contributePolicy()
	p.SourceIssue = SourceIssue{}
	if _, err := NewPolicyEngine(p, forkObserver(), &fakePusher{}); err != nil {
		t.Fatalf("contribute policy without upstream issue context rejected: %v", err)
	}
	for _, mutate := range []func(*Policy){
		func(p *Policy) { p.SourceIssue = SourceIssue{Owner: "other", Name: "repo", Number: 502} },
		func(p *Policy) { p.SourceIssue = SourceIssue{Owner: "org", Name: "repo", Number: 0} },
		func(p *Policy) { p.SourceIssue = SourceIssue{Owner: "org", Name: "repo", Number: -3} },
	} {
		bad := contributePolicy()
		mutate(&bad)
		if _, err := NewPolicyEngine(bad, forkObserver(), &fakePusher{}); err == nil {
			t.Fatal("incomplete or mismatched contribute source-issue accepted")
		}
	}
}

func TestValidatePolicyContributeRejectsFixPRAnchorsAndUnbackedClosingChoice(t *testing.T) {
	for _, mutate := range []func(*Policy){
		func(p *Policy) { p.PRNumber = 7 },
		func(p *Policy) { p.HeadAnchorOID = "old" },
		func(p *Policy) { p.AllowClosingLinkage = true; p.SourceIssue = SourceIssue{} },
		func(p *Policy) { p.WorkInitiallyAbsent = true },
		func(p *Policy) { p.WorkAnchorOID = "" },
	} {
		bad := contributePolicy()
		mutate(&bad)
		if _, err := NewPolicyEngine(bad, forkObserver(), &fakePusher{}); err == nil {
			t.Fatal("invalid contribute policy accepted")
		}
	}
}

func TestCreatePRContributeRejectsClosingLinkageWithoutPolicyChoice(t *testing.T) {
	o := forkObserver()
	e := criteriaEngine(t, contributePolicy(), o)
	for _, body := range []string{"Fixes #502", "Closes org/repo#502", "Resolves #502"} {
		_, _, err := e.CreatePullRequest(context.Background(), "old", "title", body, false)
		if err == nil {
			t.Fatalf("contribute create accepted closing body %q without an admission-time choice", body)
		}
		if !errors.Is(err, ErrClosingLinkageNotAdmitted) {
			t.Fatalf("err = %v, want ErrClosingLinkageNotAdmitted", err)
		}
	}
	if o.created.Body != "" {
		t.Fatalf("observer CreatePullRequest reached the forge despite unadmitted closing linkage: %q", o.created.Body)
	}
	// The non-closing default reaches the forge write.
	if _, _, err := e.CreatePullRequest(context.Background(), "old", "title", "Refs #502. Ships the contribution.", false); err != nil {
		t.Fatalf("non-closing default rejected: %v", err)
	}
	if o.created.Body == "" {
		t.Fatal("observer was not reached for the non-closing default")
	}
}

func TestCreatePRContributeAdmitsPolicyGatedClosingLinkage(t *testing.T) {
	p := contributePolicy()
	p.AllowClosingLinkage = true
	o := forkObserver()
	e := criteriaEngine(t, p, o)
	if _, _, err := e.CreatePullRequest(context.Background(), "old", "title", "Fixes #502. Ships the contribution.", false); err != nil {
		t.Fatalf("policy-gated closing linkage rejected: %v", err)
	}
	if o.created.Body == "" {
		t.Fatal("observer was not reached for admitted closing linkage")
	}
	for _, body := range []string{"Fixes #999", "Closes other/repo#502", "Fixes #502. Fixes #503."} {
		o2 := forkObserver()
		e2 := criteriaEngine(t, p, o2)
		if _, _, err := e2.CreatePullRequest(context.Background(), "old", "title", body, false); err == nil {
			t.Fatalf("closing body %q accepted despite disagreeing with the trusted identity", body)
		}
		if o2.created.Body != "" {
			t.Fatalf("observer reached the forge despite invalid closing body %q", body)
		}
	}
}

func TestCreatePRContributeLinkageOptionalWithoutIssueContext(t *testing.T) {
	p := contributePolicy()
	p.SourceIssue = SourceIssue{}
	o := forkObserver()
	e := criteriaEngine(t, p, o)
	if _, _, err := e.CreatePullRequest(context.Background(), "old", "title", "A goal summary with no issue anywhere.", false); err != nil {
		t.Fatalf("contribution without issue context rejected: %v", err)
	}
	o2 := forkObserver()
	e2 := criteriaEngine(t, p, o2)
	if _, _, err := e2.CreatePullRequest(context.Background(), "old", "title", "Fixes #7", false); err == nil {
		t.Fatal("closing reference accepted with no trusted identity")
	}
	if o2.created.Body != "" {
		t.Fatal("observer reached the forge despite a closing reference with no trusted identity")
	}
}

func pinnedDiscoveryPR(number int, mutate func(*PullRequestState)) PullRequestState {
	pr := PullRequestState{Number: number, State: "open", BaseRepo: "org/repo", BaseRef: "main", BaseOID: "base2", HeadRepo: "fork/repo", HeadRef: "courier/org/repo/goal-abc", HeadOID: "old", Body: "Refs #502. Ships the contribution."}
	if mutate != nil {
		mutate(&pr)
	}
	return pr
}

func TestCreatePRRediscoveryAdoptsSamePinnedPullRequest(t *testing.T) {
	o := forkObserver()
	o.pulls = []PullRequestState{pinnedDiscoveryPR(5, nil)}
	e := criteriaEngine(t, contributePolicy(), o)
	got, _, err := e.CreatePullRequest(context.Background(), "old", "title", "Refs #502", false)
	if err != nil {
		t.Fatalf("rediscovery failed: %v", err)
	}
	if got.Number != 5 || got.HeadRepo != "fork/repo" || got.HeadOID != "old" {
		t.Fatalf("rediscovered PR = %#v, want the existing fork-head PR 5", got)
	}
	if o.created.Body != "" {
		t.Fatal("a duplicate create reached the forge despite rediscovery")
	}
}

func TestCreatePRRediscoveryFailsClosedOnAmbiguousOrNonMatchingHead(t *testing.T) {
	cases := []struct {
		name   string
		pulls  []PullRequestState
		reason string
	}{
		{"ambiguous", []PullRequestState{pinnedDiscoveryPR(5, nil), pinnedDiscoveryPR(6, nil)}, "multiple pull requests claim the pinned head"},
		{"closed", []PullRequestState{pinnedDiscoveryPR(5, func(pr *PullRequestState) { pr.State = "closed" })}, "does not match the pinned identity"},
		{"merged", []PullRequestState{pinnedDiscoveryPR(5, func(pr *PullRequestState) { pr.State = "merged" })}, "does not match the pinned identity"},
		{"head-moved", []PullRequestState{pinnedDiscoveryPR(5, func(pr *PullRequestState) { pr.HeadOID = "stale" })}, "does not match the pinned identity"},
		{"base-moved", []PullRequestState{pinnedDiscoveryPR(5, func(pr *PullRequestState) { pr.BaseRef = "release" })}, "does not match the pinned identity"},
		{"foreign-body", []PullRequestState{pinnedDiscoveryPR(5, func(pr *PullRequestState) { pr.Body = "Fixes #999" })}, "discovered pull request body violates the pinned linkage contract"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			o := forkObserver()
			o.pulls = tc.pulls
			e := criteriaEngine(t, contributePolicy(), o)
			_, _, err := e.CreatePullRequest(context.Background(), "old", "title", "Refs #502", false)
			if err == nil {
				t.Fatal("create proceeded despite a non-adoptable pinned head listing")
			}
			if !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("err = %v, want reason %q", err, tc.reason)
			}
			if o.created.Body != "" {
				t.Fatal("a forge create reached the observer despite the failed-closed discovery")
			}
		})
	}
}

func TestCreatePRDiscoveryIgnoresForeignHeadClaims(t *testing.T) {
	// A record that does not claim the pinned full head identity (a
	// same-name fork or another branch) neither adopts nor blocks: create
	// proceeds under the normal guards.
	o := forkObserver()
	o.pulls = []PullRequestState{pinnedDiscoveryPR(9, func(pr *PullRequestState) { pr.HeadRepo = "other/repo" })}
	e := criteriaEngine(t, contributePolicy(), o)
	got, _, err := e.CreatePullRequest(context.Background(), "old", "title", "Refs #502", false)
	if err != nil {
		t.Fatalf("create blocked by a foreign head claim: %v", err)
	}
	if got.Number != 42 || o.created.Body == "" {
		t.Fatalf("expected the normal create path, got %#v", got)
	}
}

func TestResolveIssueRediscoveryAdoptsSamePinnedPullRequest(t *testing.T) {
	// The discovery-before-create boundary is shared: a resolve-issue
	// re-publish after a create whose number was never recorded adopts the
	// existing same-identity PR instead of failing or duplicating.
	o := goodObserver(ModeResolveIssue)
	o.pulls = []PullRequestState{{Number: 11, State: "open", BaseRepo: "org/repo", BaseRef: "main", BaseOID: "base2", HeadRepo: "org/repo", HeadRef: "courier/work", HeadOID: "old", Body: "Closes #502. Ships the fix."}}
	e := engine(t, goodPolicy(ModeResolveIssue), o, &fakePusher{})
	got, _, err := e.CreatePullRequest(context.Background(), "old", "title", "Closes #502", false)
	if err != nil {
		t.Fatalf("rediscovery failed: %v", err)
	}
	if got.Number != 11 {
		t.Fatalf("rediscovered PR = %#v, want 11", got)
	}
	if o.created.Body != "" {
		t.Fatal("a duplicate create reached the forge despite rediscovery")
	}
}
