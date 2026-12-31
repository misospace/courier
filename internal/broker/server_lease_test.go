package broker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/misospace/courier/internal/forge"
)

// leaseBundleImporter stages a bundle for a leased publication.
type leaseBundleImporter struct {
	serverImporter
	leaseCalls                 int
	leasePath                  string
	leaseProposed, leaseExpect string
}

func (i *leaseBundleImporter) ImportBundleForLease(_ context.Context, path, proposed, expected string) error {
	i.leaseCalls++
	i.leasePath, i.leaseProposed, i.leaseExpect = path, proposed, expected
	return i.err
}

// leaseRouteServer builds a server bound to a rebase policy whose observer
// can comment and whose transport can publish under a lease.
func leaseRouteServer(t *testing.T, policy Policy, o Observer, w *fakeLeasePusher, importer BundleImporter) *Server {
	t.Helper()
	cert, key := testTLSFiles(t)
	engine, err := NewPolicyEngine(policy, o, w)
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewServer(ServerConfig{Policy: engine, Authenticator: &testAuthenticator{runUID: "uid-1"}, Importer: importer, ScratchDir: t.TempDir(), TLSCertFile: cert, TLSKeyFile: key})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestServerLeaseRouteAnswersConflictAndPrecondition pins the two lease
// answers the route states: a stale lease is a conflict, and a pull request
// that does not authorize the publication is a failed precondition.
func TestServerLeaseRouteAnswersConflictAndPrecondition(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*commentingObserver)
		want   int
	}{
		{"moved lease", func(o *commentingObserver) { o.work.OID = "moved" }, http.StatusConflict},
		{"closed pull request", func(o *commentingObserver) { o.pr.State = "closed" }, http.StatusPreconditionFailed},
		{"retargeted pull request", func(o *commentingObserver) { o.pr.BaseRef = "release" }, http.StatusPreconditionFailed},
		{"raced head", func(o *commentingObserver) { o.pr.HeadOID = "raced" }, http.StatusPreconditionFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := &commentingObserver{fakeObserver: goodObserver(ModeRebase)}
			tc.mutate(o)
			w := &fakeLeasePusher{ancestor: true}
			s := leaseRouteServer(t, goodPolicy(ModeRebase), o, w, nil)
			req := httptest.NewRequest(http.MethodPost, PathPublishLease, strings.NewReader(`{"expectedWorkOID":"old","proposedOID":"new"}`))
			req.Header.Set("Authorization", "Bearer valid-token")
			rec := httptest.NewRecorder()
			s.Handler().ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d; body = %q", rec.Code, tc.want, rec.Body.String())
			}
			if w.leasePushes != 0 {
				t.Fatal("pushed a denied lease publication")
			}
		})
	}
}

func TestServerLeaseRoutePublishesAndAnswers(t *testing.T) {
	o := &commentingObserver{fakeObserver: goodObserver(ModeRebase)}
	w := &fakeLeasePusher{ancestor: true}
	w.afterPush = func() { o.work.OID, o.pr.HeadOID = "new", "new" }
	s := leaseRouteServer(t, goodPolicy(ModeRebase), o, w, nil)
	req := httptest.NewRequest(http.MethodPost, PathPublishLease, strings.NewReader(`{"expectedWorkOID":"old","proposedOID":"new"}`))
	req.Header.Set("Authorization", "Bearer valid-token")
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %q", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"OID":"new"`) {
		t.Fatalf("unexpected result body: %q", rec.Body.String())
	}
	if w.leasePushes != 1 {
		t.Fatalf("lease pushes = %d, want one", w.leasePushes)
	}
}

// TestServerCommentRouteIsGatedAndWritesTheComment pins the comment route:
// an empty body is refused before the policy sees it, and a commentable
// policy writes exactly one comment.
func TestServerCommentRouteIsGatedAndWritesTheComment(t *testing.T) {
	o := &commentingObserver{fakeObserver: goodObserver(ModeRebase), comment: forge.Comment{ID: "c1"}}
	w := &fakeLeasePusher{ancestor: true}
	s := leaseRouteServer(t, goodPolicy(ModeRebase), o, w, nil)
	req := httptest.NewRequest(http.MethodPost, PathCommentPR, strings.NewReader(`{"body":"a trusted note"}`))
	req.Header.Set("Authorization", "Bearer valid-token")
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %q", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"commented":true`) {
		t.Fatalf("unexpected result body: %q", rec.Body.String())
	}
	if len(o.bodies) != 1 || o.bodies[0] != "a trusted note" {
		t.Fatalf("comment bodies = %#v", o.bodies)
	}

	empty := httptest.NewRequest(http.MethodPost, PathCommentPR, strings.NewReader(`{"body":"   "}`))
	empty.Header.Set("Authorization", "Bearer valid-token")
	emptyRec := httptest.NewRecorder()
	s.Handler().ServeHTTP(emptyRec, empty)
	if emptyRec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("empty comment body status = %d, want 422", emptyRec.Code)
	}
	if len(o.bodies) != 1 {
		t.Fatalf("refused comment reached the observer: %#v", o.bodies)
	}
}

// leaseTip is the live work tip the lease import route admits: a bundle
// import carries the tip as an exact object ID on the wire.
const leaseTip = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

// leasePolicy is the rebase policy whose work tip and pull request head
// carry the lease tip.
func leasePolicy() Policy {
	p := goodPolicy(ModeRebase)
	p.WorkAnchorOID = leaseTip
	p.HeadAnchorOID = leaseTip
	return p
}

// leaseRouteObserver is the observer whose live work tip and pull request
// head carry the lease tip.
func leaseRouteObserver() *commentingObserver {
	world := goodObserver(ModeRebase)
	world.work.OID = leaseTip
	world.pr.HeadOID = leaseTip
	return &commentingObserver{fakeObserver: world}
}

// TestServerLeaseImportStagesTheBundleThroughTheLeaseImporter pins the lease
// import route: it stages the bundle through the lease importer, never
// through the ordinary fast-forward import.
func TestServerLeaseImportStagesTheBundleThroughTheLeaseImporter(t *testing.T) {
	o := leaseRouteObserver()
	w := &fakeLeasePusher{ancestor: true}
	importer := &leaseBundleImporter{}
	s := leaseRouteServer(t, leasePolicy(), o, w, importer)
	req := httptest.NewRequest(http.MethodPost, PathImportLease, strings.NewReader("pack bytes"))
	req.Header.Set("Authorization", "Bearer valid-token")
	req.Header.Set("X-Courier-Expected-Tip", leaseTip)
	req.Header.Set("X-Courier-Proposed-OID", strings.Repeat("b", 40))
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %q", rec.Code, rec.Body.String())
	}
	if importer.leaseCalls != 1 {
		t.Fatalf("lease import calls = %d, want one", importer.leaseCalls)
	}
	if importer.calls != 0 {
		t.Fatal("the lease import used the ordinary import path")
	}
	if importer.leaseProposed != strings.Repeat("b", 40) || importer.leaseExpect != leaseTip {
		t.Fatalf("unexpected lease import args: %#v", importer)
	}
	if !strings.HasPrefix(importer.leasePath, s.scratchDir+string(os.PathSeparator)) {
		t.Fatalf("lease bundle staged outside the private scratch: %q", importer.leasePath)
	}

	// A missing expected tip is refused: the lease import always carries one.
	missing := httptest.NewRequest(http.MethodPost, PathImportLease, strings.NewReader("pack bytes"))
	missing.Header.Set("Authorization", "Bearer valid-token")
	missing.Header.Set("X-Courier-Proposed-OID", strings.Repeat("b", 40))
	missingRec := httptest.NewRecorder()
	s.Handler().ServeHTTP(missingRec, missing)
	if missingRec.Code != http.StatusBadRequest {
		t.Fatalf("missing expected tip status = %d, want 400", missingRec.Code)
	}
	if importer.leaseCalls != 1 {
		t.Fatalf("refused lease import reached the importer: %d", importer.leaseCalls)
	}
}

// TestServerLeaseImportFailsClosedWithoutALeaseImporter pins the fail-closed
// answer for a transport that cannot stage a bundle for a lease.
func TestServerLeaseImportFailsClosedWithoutALeaseImporter(t *testing.T) {
	o := leaseRouteObserver()
	w := &fakeLeasePusher{ancestor: true}
	s := leaseRouteServer(t, leasePolicy(), o, w, &serverImporter{})
	req := httptest.NewRequest(http.MethodPost, PathImportLease, strings.NewReader("pack bytes"))
	req.Header.Set("Authorization", "Bearer valid-token")
	req.Header.Set("X-Courier-Expected-Tip", leaseTip)
	req.Header.Set("X-Courier-Proposed-OID", strings.Repeat("b", 40))
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422; body = %q", rec.Code, rec.Body.String())
	}
}
