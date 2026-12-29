package harness

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/broker"
	"github.com/misospace/courier/internal/executor"
	"github.com/misospace/courier/internal/forge"
	couriergit "github.com/misospace/courier/internal/git"
)

// --- world-truthful forge observer ------------------------------------------

// remoteObserver reads the live tip from the local bare remotes, so the
// broker's policy engine sees the world the test's git pushes actually
// create. Protection and writability are configured flags.
type remoteObserver struct {
	mu          sync.Mutex
	basePath    string
	workPath    string
	baseRef     string
	workRef     string
	workProtect bool

	// createdPR is the single pull request this forge double holds, and
	// pullCreates counts create calls, so a test can distinguish a create
	// from the duplicate guard's adoption of a discovered pull request.
	createdPR   *broker.PullRequestState
	pullCreates int

	// commentErr injects a forge-write failure into CommentPullRequest;
	// comments, commentedNumber, and commentedBody record the pinned
	// comment write so a test can tell a posted summary from a refused one.
	commentErr      error
	comments        int
	commentedNumber int
	commentedBody   string

	// listComments is the forge's current comment listing: every post is
	// appended to it, so a subsequent ListComments sees the summary the
	// double holds and the control path's marker reconciliation reads it.
	listComments []forge.Comment

	// authenticatedPublisher is the login the double's credential publishes
	// as: ListComments answers only that author's comments, mirroring the
	// broker adapter's provenance filter. Empty leaves provenance
	// unverifiable, and the listing fails.
	authenticatedPublisher string
}

func (o *remoteObserver) tip(path, ref string) (string, bool, error) {
	out, err := couriergit.Hardened(context.Background(), "", "ls-remote", "--heads", "--", path, "refs/heads/"+ref)
	if err != nil {
		return "", false, fmt.Errorf("ls-remote %s: %w", path, err)
	}
	line := strings.TrimSpace(string(out))
	if line == "" {
		return "", false, nil
	}
	fields := strings.Fields(line)
	if len(fields) != 2 {
		return "", false, fmt.Errorf("ls-remote output = %q", line)
	}
	return strings.ToLower(fields[0]), true, nil
}

func (o *remoteObserver) Repository(_ context.Context, repo, ref string) (broker.RepositoryState, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	state := broker.RepositoryState{Repo: repo, Ref: ref}
	if repo != "org/repo" {
		return broker.RepositoryState{}, errors.New("unknown repository")
	}
	oid, exists, err := o.tip(o.basePath, ref)
	if err != nil {
		return broker.RepositoryState{}, err
	}
	if ref == o.baseRef {
		state.Exists, state.OID, state.Default, state.Protected, state.ProtectionKnown = exists, oid, true, true, true
		state.WriteKnown = true
		return state, nil
	}
	if ref == o.workRef {
		state.Exists, state.OID = exists, oid
		state.Default, state.Protected, state.ProtectionKnown = false, o.workProtect, true
		state.Writable, state.WriteKnown = !o.workProtect, true
		return state, nil
	}
	// Any other ref (the run's staging ref) reports its live existence and
	// tip with unknown protection, exactly as a non-pinned ref read.
	state.Exists, state.OID = exists, oid
	return state, nil
}

func (o *remoteObserver) liveWorkTip() (string, bool, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.tip(o.workPath, o.workRef)
}

// pullRequests, pullRequest, and createPullRequest give the fixture a
// world-truthful pull-request surface: the created record carries the exact
// live head and base identities read at create time, and creates are
// counted so adoption can be told apart from a second write.
func (o *remoteObserver) PullRequest(_ context.Context, number int) (broker.PullRequestState, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.createdPR == nil || o.createdPR.Number != number {
		return broker.PullRequestState{}, errors.New("unknown pull request")
	}
	return *o.createdPR, nil
}

func (o *remoteObserver) FindPullRequest(_ context.Context, headRepo, headRef string) ([]broker.PullRequestState, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.createdPR == nil || o.createdPR.HeadRepo != headRepo || o.createdPR.HeadRef != headRef {
		return nil, nil
	}
	return []broker.PullRequestState{*o.createdPR}, nil
}

func (o *remoteObserver) CreatePullRequest(_ context.Context, req broker.CreatePullRequest) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.pullCreates++
	if o.createdPR != nil {
		return 0, errors.New("duplicate create: pull request already exists")
	}
	headOID, _, err := o.tip(o.workPath, o.workRef)
	if err != nil {
		return 0, err
	}
	baseOID, _, err := o.tip(o.basePath, o.baseRef)
	if err != nil {
		return 0, err
	}
	o.createdPR = &broker.PullRequestState{
		Number: 7, State: "open",
		BaseRepo: req.BaseRepo, BaseRef: req.BaseRef, BaseOID: baseOID,
		HeadRepo: req.HeadRepo, HeadRef: req.HeadRef, HeadOID: headOID,
		Title: req.Title, Body: req.Body, Draft: req.Draft,
	}
	return 7, nil
}

func (o *remoteObserver) UpdatePullRequest(context.Context, int, broker.UpdatePullRequest) error {
	return errors.New("not used in this fixture")
}

// CommentPullRequest records the pinned comment write so a fix-pr fixture
// test can assert the summary reached the forge exactly once, and injects a
// failure when commentErr is set. The write lands in listComments under the
// double's publisher login whether or not the post fails, so a lost-response
// test can reconcile the marker against the listing.
func (o *remoteObserver) CommentPullRequest(_ context.Context, number int, body string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.comments++
	o.commentedNumber, o.commentedBody = number, body
	o.listComments = append(o.listComments, forge.Comment{Author: o.authenticatedPublisher, Body: body})
	return o.commentErr
}

// ListComments answers the publisher's own comments only, mirroring the
// broker adapter's provenance filter: a listing whose authorship cannot be
// tied to the authenticated publisher fails closed rather than answer.
func (o *remoteObserver) ListComments(_ context.Context, _ int) ([]forge.Comment, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.authenticatedPublisher == "" {
		return nil, unverifiablePublisherError{}
	}
	comments := make([]forge.Comment, 0, len(o.listComments))
	for _, comment := range o.listComments {
		if strings.EqualFold(comment.Author, o.authenticatedPublisher) {
			comments = append(comments, comment)
		}
	}
	return comments, nil
}

// unverifiablePublisherError mirrors the broker adapter's fail-closed listing
// error: the double cannot vouch for comment provenance, so the listing fails
// as transient rather than answer with unattributed comments.
type unverifiablePublisherError struct{}

func (unverifiablePublisherError) Error() string               { return "publisher identity is unverifiable" }
func (unverifiablePublisherError) TransientAvailability() bool { return true }

// --- broker fixture ----------------------------------------------------------

type acceptAuthenticator struct{}

func (acceptAuthenticator) Authenticate(_ context.Context, token string) (broker.Identity, error) {
	if token != "valid-token" {
		return broker.Identity{}, errors.New("unauthorized")
	}
	return broker.Identity{RunUID: "run-uid"}, nil
}

type fileEndpointResolver struct {
	endpoints map[string]string
}

func (r fileEndpointResolver) Endpoint(_ context.Context, identity string) (string, error) {
	endpoint, ok := r.endpoints[identity]
	if !ok {
		return "", fmt.Errorf("repository %q is not pinned", identity)
	}
	return endpoint, nil
}

// testCertFiles writes a self-signed TLS certificate and key for the broker
// server constructor.
func testCertFiles(t *testing.T) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "broker-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certPath, keyPath
}

// observerWorkRef is the derived resolve-issue work branch the fixtures use.
const observerWorkRef = "courier/org/repo/issue-7"

// brokerFixture stands up the real broker: policy engine over the real git
// transport, real private bundle store, real (local) bare remotes, and a
// world-truthful observer. The work ref starts initially absent.
type brokerFixture struct {
	t        *testing.T
	server   *httptest.Server
	observer *remoteObserver
	policy   broker.Policy
	basePath string
	workPath string
	baseRef  string
	workRef  string
	baseOID  string
}

// rebuiltBroker stands up a fresh broker process over the same policy and
// the same live remotes: its in-process confirmation evidence is empty, the
// world is whatever the remotes now hold.
func (f *brokerFixture) rebuiltBroker() *BrokerClient {
	f.t.Helper()
	gitStore, err := couriergit.NewBroker(context.Background(), f.t.TempDir())
	if err != nil {
		f.t.Fatal(err)
	}
	transport, err := broker.NewGitPusher(context.Background(), broker.GitTransportConfig{
		Policy:   f.policy,
		Git:      gitStore,
		Resolver: fileEndpointResolver{endpoints: map[string]string{"org/repo": f.basePath}},
	})
	if err != nil {
		f.t.Fatal(err)
	}
	engine, err := broker.NewPolicyEngineWithSnapshotter(f.policy, f.observer, transport, transport)
	if err != nil {
		f.t.Fatal(err)
	}
	certFile, keyFile := testCertFiles(f.t)
	server, err := broker.NewServer(broker.ServerConfig{
		Policy:        engine,
		Authenticator: acceptAuthenticator{},
		Importer:      gitStore,
		Snapshot:      engine,
		ScratchDir:    f.t.TempDir(),
		TLSCertFile:   certFile,
		TLSKeyFile:    keyFile,
	})
	if err != nil {
		f.t.Fatal(err)
	}
	httpServer := httptest.NewServer(server.Handler())
	f.t.Cleanup(httpServer.Close)
	return &BrokerClient{BaseURL: httpServer.URL, TokenSource: NewStaticBrokerTokenSource([]byte("valid-token")), HTTP: httpServer.Client()}
}

func newBrokerFixture(t *testing.T) *brokerFixture {
	t.Helper()
	return newBrokerFixtureWithWorkRef(t, false)
}

// newBrokerFixtureWithWorkRef optionally seeds the work branch with one
// commit (a prior run's publication) before the broker's policy resolves,
// so the initially-existing variant of the publication flow runs against
// the same real chain.
func newBrokerFixtureWithWorkRef(t *testing.T, existingWorkRef bool) *brokerFixture {
	t.Helper()
	ctx := context.Background()
	// The pinned repository is one identity ("org/repo") serving both the
	// base ref and the derived work ref: one bare remote.
	remotes := t.TempDir()
	basePath := filepath.Join(remotes, "repo.git")
	workPath := basePath
	if _, err := couriergit.Hardened(ctx, "", "init", "--bare", "--quiet", "--initial-branch", "main", basePath); err != nil {
		t.Fatalf("init bare remote: %v", err)
	}
	// Seed the base ref with one commit.
	seed := t.TempDir()
	gitCmd(t, seed, "init", "--quiet", "--initial-branch", "main")
	gitCmd(t, seed, "config", "gc.auto", "0")
	writeFile(t, filepath.Join(seed, "a.txt"), "a\n")
	gitCmd(t, seed, "add", "a.txt")
	gitCommit(t, seed, "base")
	baseOID := gitRev(t, seed, "rev-parse", "HEAD")
	gitCmd(t, seed, "push", "--quiet", "--", basePath, "refs/heads/main:refs/heads/main")

	// The initially-existing variant: the work branch carries one commit
	// when this run is admitted, and the policy anchors to it.
	workAnchor := ""
	if existingWorkRef {
		writeFile(t, filepath.Join(seed, "prior.txt"), "prior work\n")
		gitCmd(t, seed, "add", "prior.txt")
		gitCommit(t, seed, "prior run publication")
		workAnchor = gitRev(t, seed, "rev-parse", "HEAD")
		gitCmd(t, seed, "push", "--quiet", "--", basePath, "refs/heads/main:refs/heads/"+observerWorkRef)
	}

	observer := &remoteObserver{
		basePath: basePath, workPath: workPath,
		baseRef: "main", workRef: observerWorkRef,
	}
	policy := broker.Policy{
		RunUID: "run-uid", Mode: broker.ModeResolveIssue, Provider: "test",
		BaseRepo: "org/repo", BaseRef: "main", BaseOID: baseOID,
		WorkRepo: "org/repo", WorkRef: observer.workRef,
		WorkInitiallyAbsent: !existingWorkRef,
		WorkAnchorOID:       workAnchor,
		SourceIssue:         broker.SourceIssue{Owner: "org", Name: "repo", Number: 1},
	}
	gitStore, err := couriergit.NewBroker(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	transport, err := broker.NewGitPusher(ctx, broker.GitTransportConfig{
		Policy:   policy,
		Git:      gitStore,
		Resolver: fileEndpointResolver{endpoints: map[string]string{"org/repo": basePath}},
	})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := broker.NewPolicyEngineWithSnapshotter(policy, observer, transport, transport)
	if err != nil {
		t.Fatal(err)
	}
	certFile, keyFile := testCertFiles(t)
	server, err := broker.NewServer(broker.ServerConfig{
		Policy:        engine,
		Authenticator: acceptAuthenticator{},
		Importer:      gitStore,
		Snapshot:      engine,
		ScratchDir:    t.TempDir(),
		TLSCertFile:   certFile,
		TLSKeyFile:    keyFile,
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server.Handler())
	t.Cleanup(httpServer.Close)
	return &brokerFixture{
		t: t, server: httpServer, observer: observer, policy: policy,
		basePath: basePath, workPath: workPath,
		baseRef: observer.baseRef, workRef: observer.workRef, baseOID: baseOID,
	}
}

func (f *brokerFixture) client() *BrokerClient {
	return &BrokerClient{BaseURL: f.server.URL, TokenSource: NewStaticBrokerTokenSource([]byte("valid-token")), HTTP: f.server.Client()}
}

// newFixPRBrokerFixture stands up the real broker over a fix-pr policy: the
// work branch already carries the run's pinned head, the forge double holds
// the open pull request at that exact head, and the observer records comment
// writes. It is the world the native fix-pr follow-up summary posts into.
func newFixPRBrokerFixture(t *testing.T) *brokerFixture {
	t.Helper()
	ctx := context.Background()
	remotes := t.TempDir()
	basePath := filepath.Join(remotes, "repo.git")
	workPath := basePath
	if _, err := couriergit.Hardened(ctx, "", "init", "--bare", "--quiet", "--initial-branch", "main", basePath); err != nil {
		t.Fatalf("init bare remote: %v", err)
	}
	// Seed the base ref with one commit.
	seed := t.TempDir()
	gitCmd(t, seed, "init", "--quiet", "--initial-branch", "main")
	gitCmd(t, seed, "config", "gc.auto", "0")
	writeFile(t, filepath.Join(seed, "a.txt"), "a\n")
	gitCmd(t, seed, "add", "a.txt")
	gitCommit(t, seed, "base")
	baseOID := gitRev(t, seed, "rev-parse", "HEAD")
	gitCmd(t, seed, "push", "--quiet", "--", basePath, "refs/heads/main:refs/heads/main")

	// The work branch carries the run's pinned head: the prior round's
	// publication, which is the head the fix-pr round started from.
	writeFile(t, filepath.Join(seed, "prior.txt"), "prior work\n")
	gitCmd(t, seed, "add", "prior.txt")
	gitCommit(t, seed, "prior run publication")
	workAnchor := gitRev(t, seed, "rev-parse", "HEAD")
	gitCmd(t, seed, "push", "--quiet", "--", basePath, "refs/heads/main:refs/heads/"+observerWorkRef)

	observer := &remoteObserver{
		basePath: basePath, workPath: workPath,
		baseRef: "main", workRef: observerWorkRef,
		// The double's credential vouches for this login, so the comment
		// listing answers the publisher's own comments only — the world the
		// provenance-checked marker reconciliation reads.
		authenticatedPublisher: "courier-bot",
		// The forge double holds the open pull request at the exact pinned
		// head, so the comment route's pinned-identity check reads it back.
		createdPR: &broker.PullRequestState{
			Number: 7, State: "open",
			BaseRepo: "org/repo", BaseRef: "main", BaseOID: baseOID,
			HeadRepo: "org/repo", HeadRef: observerWorkRef, HeadOID: workAnchor,
		},
	}
	policy := broker.Policy{
		RunUID: "run-uid", Mode: broker.ModeFixPR, Provider: "test",
		BaseRepo: "org/repo", BaseRef: "main", BaseOID: baseOID,
		WorkRepo: "org/repo", WorkRef: observerWorkRef,
		WorkInitiallyAbsent: false,
		WorkAnchorOID:       workAnchor,
		PRNumber:            7,
		HeadAnchorOID:       workAnchor,
	}
	gitStore, err := couriergit.NewBroker(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	transport, err := broker.NewGitPusher(ctx, broker.GitTransportConfig{
		Policy:   policy,
		Git:      gitStore,
		Resolver: fileEndpointResolver{endpoints: map[string]string{"org/repo": basePath}},
	})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := broker.NewPolicyEngineWithSnapshotter(policy, observer, transport, transport)
	if err != nil {
		t.Fatal(err)
	}
	certFile, keyFile := testCertFiles(t)
	server, err := broker.NewServer(broker.ServerConfig{
		Policy:        engine,
		Authenticator: acceptAuthenticator{},
		Importer:      gitStore,
		Snapshot:      engine,
		ScratchDir:    t.TempDir(),
		TLSCertFile:   certFile,
		TLSKeyFile:    keyFile,
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server.Handler())
	t.Cleanup(httpServer.Close)
	return &brokerFixture{
		t: t, server: httpServer, observer: observer, policy: policy,
		basePath: basePath, workPath: workPath,
		baseRef: observer.baseRef, workRef: observer.workRef, baseOID: baseOID,
	}
}

// commentEngine builds a publication engine over an arbitrary broker server
// for the comment route's classification tests; the comment seam needs no
// seeded tree, only the broker client and a tree path.
func commentEngine(t *testing.T, server *httptest.Server) *PublicationEngine {
	t.Helper()
	engine, err := NewPublicationEngine(&BrokerClient{BaseURL: server.URL, TokenSource: NewStaticBrokerTokenSource([]byte("x")), HTTP: server.Client()}, NewIntegrator(filepath.Join(t.TempDir(), "integration"), nil))
	if err != nil {
		t.Fatal(err)
	}
	return engine
}

// remoteWorkTip reads the live work ref tip from the bare remote.
func (f *brokerFixture) remoteWorkTip() (string, bool, error) {
	return f.observer.liveWorkTip()
}

// remoteStagedTip reads the live staging ref tip from the bare remote.
func (f *brokerFixture) remoteStagedTip() (string, bool, error) {
	return f.observer.tip(f.workPath, f.policy.StagedRef())
}

// engineFor builds a fresh control-side publication engine over a fresh
// integration tree, the way a new control incarnation would.
func (f *brokerFixture) engineFor() *PublicationEngine {
	f.t.Helper()
	dir := filepath.Join(f.t.TempDir(), "integration")
	// The tree is initialized here, before Seed, so the auto-gc disable
	// lands in it: a detached background gc writing into .git after the
	// last synchronous git command races t.TempDir cleanup on CI runners
	// and flakes the test at cleanup. The bootstrap and artifact tests pin
	// the same config on their integrator trees.
	if err := os.MkdirAll(dir, 0o700); err != nil {
		f.t.Fatalf("integration tree directory: %v", err)
	}
	gitCmd(f.t, dir, "init", "--quiet", "--initial-branch", "integration")
	gitCmd(f.t, dir, "config", "gc.auto", "0")
	gitCmd(f.t, dir, "config", "gc.autoDetach", "false")
	tree := NewIntegrator(dir, nil)
	engine, err := NewPublicationEngine(f.client(), tree)
	if err != nil {
		f.t.Fatal(err)
	}
	return engine
}

func (f *brokerFixture) prepare(t *testing.T, engine *PublicationEngine) string {
	t.Helper()
	snap, err := engine.PrepareSnapshot(context.Background())
	if err != nil {
		t.Fatalf("prepare snapshot: %v", err)
	}
	return snap.Tip
}

// workerBundle renders one brief's artifact bundle on top of the dispatched
// tip, the way the worker's fixed unpack and pack tasks would.
func (f *brokerFixture) workerBundle(dispatchedTip, briefID, file, content string, engine *PublicationEngine) []byte {
	f.t.Helper()
	snapshot, err := engine.PrepareSnapshot(context.Background())
	if err != nil {
		f.t.Fatal(err)
	}
	if snapshot.Tip != dispatchedTip {
		f.t.Fatalf("snapshot tip = %s, want the dispatched tip %s", snapshot.Tip, dispatchedTip)
	}
	return briefBundleFromSnapshot(f.t, snapshot.Data, briefID, file, content)
}

func (f *brokerFixture) request(briefID, dispatchedTip string, bundle []byte) IntegrationRequest {
	return IntegrationRequest{
		BriefID:       briefID,
		DispatchedTip: dispatchedTip,
		Bundle:        bundle,
		Brief:         Brief{ID: briefID, Role: "coder", Objective: "work", SuccessCheck: "ok"},
		Summary:       "summary of " + briefID,
	}
}

// briefBundleFromSnapshot simulates the worker: unpack the snapshot bundle,
// commit the mutation, pack the full-closure result bundle.
func briefBundleFromSnapshot(t *testing.T, snapshot []byte, briefID, file, content string) []byte {
	t.Helper()
	workspace := t.TempDir()
	gitCmd(t, workspace, "init", "--quiet", "--initial-branch=integration", ".")
	gitCmd(t, workspace, "config", "gc.auto", "0")
	snapshotPath := filepath.Join(workspace, "snapshot.pack")
	if err := os.WriteFile(snapshotPath, snapshot, 0o600); err != nil {
		t.Fatal(err)
	}
	gitCmd(t, workspace, "fetch", "--quiet", "--no-tags", snapshotPath,
		"+refs/courier/snapshot/work:refs/heads/work")
	gitCmd(t, workspace, "symbolic-ref", "HEAD", "refs/heads/work")
	gitCmd(t, workspace, "reset", "--quiet", "--hard", "refs/heads/work")
	writeFile(t, filepath.Join(workspace, file), content)
	gitCmd(t, workspace, "add", file)
	gitCommit(t, workspace, "brief "+briefID)
	gitCmd(t, workspace, "update-ref", ResultRefPrefix+briefID, "HEAD")
	bundlePath := filepath.Join(workspace, "artifact.bundle")
	if err := couriergit.BundleCreate(context.Background(), workspace, bundlePath, ResultRefPrefix+briefID); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(bundlePath)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestCapacityWorkspaceSafetyRequiresBrokerProof(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	if _, err := engine.PrepareSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	check := func(want string) executor.WorkspaceSafetyEvidence {
		t.Helper()
		evidence, err := engine.CapacityWorkspaceSafety(context.Background())
		if err != nil {
			t.Fatalf("capacity proof: %v", err)
		}
		if evidence.State != want {
			t.Fatalf("capacity state = %q, want %q (evidence %+v)", evidence.State, want, evidence)
		}
		return evidence
	}
	check("empty") // absent remote ref and clean anchor is safe only as no work
	bundle := f.workerBundle(f.baseOID, "proof", "proof.txt", "held\n", engine)
	integration, err := engine.Integrate(context.Background(), f.request("proof", f.baseOID, bundle))
	if err != nil {
		t.Fatal(err)
	}
	check("unknown") // local-only commit is not remote proof
	if _, err := engine.Publish(context.Background()); err != nil {
		t.Fatal(err)
	}
	pushed := check("pushed")
	if pushed.RemoteHead != integration.Commit || pushed.Head != integration.Commit {
		t.Fatalf("pushed proof = %+v, want matching commit", pushed)
	}
	writeFile(t, filepath.Join(engine.tree.Dir, "a.txt"), "dirty\n")
	dirty := check("dirty")
	if dirty.RemoteHead != "" {
		t.Fatalf("dirty workspace incorrectly claimed remote proof: %+v", dirty)
	}
}

// The full control→broker→remote chain: seed, integrate, publish,
// idempotent re-publish, stack a second brief.
func TestPublicationChainEndToEnd(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	if tip != f.baseOID {
		t.Fatalf("seeded tip = %s, want the base tip %s (work ref initially absent)", tip, f.baseOID)
	}

	// Brief 1: integrate and publish; the initially-absent work ref is
	// created with exactly the proposed commit.
	bundle := f.workerBundle(tip, "b1", "c.txt", "work one\n", engine)
	integration, err := engine.Integrate(context.Background(), f.request("b1", tip, bundle))
	if err != nil {
		t.Fatalf("integrate b1: %v", err)
	}
	if !integration.Changed {
		t.Fatal("brief 1 must integrate")
	}
	publication, err := engine.Publish(context.Background())
	if err != nil {
		t.Fatalf("publish b1: %v", err)
	}
	if publication.AlreadyPublished || publication.OID != integration.Commit {
		t.Fatalf("publication = %+v, want the fresh integration commit", publication)
	}
	remote, exists, err := f.remoteWorkTip()
	if err != nil || !exists || remote != integration.Commit {
		t.Fatalf("remote work tip = %q (exists %v, err %v), want the published commit", remote, exists, err)
	}

	// An idempotent re-publish confirms without a second push.
	again, err := engine.Publish(context.Background())
	if err != nil {
		t.Fatalf("re-publish: %v", err)
	}
	if !again.AlreadyPublished || again.OID != integration.Commit {
		t.Fatalf("re-publication = %+v, want idempotent confirmation", again)
	}
	if remote2, _, _ := f.remoteWorkTip(); remote2 != integration.Commit {
		t.Fatalf("remote moved during the idempotent confirm: %s", remote2)
	}

	// Brief 2: a fresh snapshot carries brief 1's integrated work.
	snapshot, err := engine.PrepareSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Tip != integration.Commit {
		t.Fatalf("second snapshot tip = %s, want the published commit", snapshot.Tip)
	}
	bundle2 := f.workerBundle(snapshot.Tip, "b2", "d.txt", "work two\n", engine)
	integration2, err := engine.Integrate(context.Background(), f.request("b2", snapshot.Tip, bundle2))
	if err != nil {
		t.Fatalf("integrate b2: %v", err)
	}
	if _, err := engine.Publish(context.Background()); err != nil {
		t.Fatalf("publish b2: %v", err)
	}
	remote2, _, err := f.remoteWorkTip()
	if err != nil || remote2 != integration2.Commit {
		t.Fatalf("remote work tip = %s (err %v), want the second publication", remote2, err)
	}
}

// Crash after a successful push: a new incarnation reconstructs from the
// remote and must not duplicate the publication.
func TestPublicationCrashAfterPushRecoversFromRemote(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "b1", "c.txt", "work\n", engine)
	integration, err := engine.Integrate(context.Background(), f.request("b1", tip, bundle))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Publish(context.Background()); err != nil {
		t.Fatal(err)
	}
	published := integration.Commit
	// The crash: everything control-side is replaced; the broker process
	// keeps its confirmed evidence.
	recovered := f.engineFor()
	snap, err := recovered.PrepareSnapshot(context.Background())
	if err != nil {
		t.Fatalf("recovered seed: %v", err)
	}
	if snap.Tip != published {
		t.Fatalf("recovered tip = %s, want the remote publication %s", snap.Tip, published)
	}
	// Declaring changes with no new work confirms idempotently: the seed
	// sits beyond the admission anchor on a tip the broker still vouches
	// for, so the publication is confirmed from the remote without a
	// duplicate push.
	confirmed, err := recovered.Publish(context.Background())
	if err != nil {
		t.Fatalf("publish after recovery: %v", err)
	}
	if !confirmed.AlreadyPublished || confirmed.OID != published {
		t.Fatalf("publish after recovery = %+v, want the idempotent confirmation of %s", confirmed, published)
	}
	// New work builds on the remote state and fast-forwards it; nothing is
	// duplicated.
	snapshot, err := recovered.PrepareSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	bundle2 := briefBundleFromSnapshot(t, snapshot.Data, "b2", "d.txt", "more work\n")
	integration2, err := recovered.Integrate(context.Background(), f.request("b2", snapshot.Tip, bundle2))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := recovered.Publish(context.Background()); err != nil {
		t.Fatalf("publish after recovery: %v", err)
	}
	remote, _, err := f.remoteWorkTip()
	if err != nil || remote != integration2.Commit {
		t.Fatalf("remote tip = %s (err %v), want exactly the second publication", remote, err)
	}
	remoteCommits := gitRev(t, f.workPath, "rev-list", "--count", f.baseOID+".."+remote)
	if remoteCommits != "2" {
		t.Fatalf("remote commits beyond base = %s, want exactly 2 (no duplicates)", remoteCommits)
	}
}

// A foreign tip on the work ref is never adopted: publication stops with a
// blocked classification and the remote is left alone.
func TestPublicationForeignTipIsBlocked(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "b1", "c.txt", "work\n", engine)
	integration, err := engine.Integrate(context.Background(), f.request("b1", tip, bundle))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Publish(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Another actor advances the run's work ref.
	foreign := t.TempDir()
	gitCmd(t, foreign, "init", "--quiet", "--initial-branch=main")
	gitCmd(t, foreign, "config", "gc.auto", "0")
	gitCmd(t, foreign, "fetch", "--quiet", "--", f.workPath, "+refs/heads/"+f.workRef+":refs/remotes/up")
	gitCmd(t, foreign, "reset", "--quiet", "--hard", "refs/remotes/up")
	writeFile(t, filepath.Join(foreign, "foreign.txt"), "someone else\n")
	gitCmd(t, foreign, "add", "-A")
	gitCommit(t, foreign, "foreign advance")
	gitCmd(t, foreign, "push", "--quiet", "--", f.workPath, "refs/heads/main:refs/heads/"+f.workRef)

	// New work integrates locally; publication must refuse.
	snapshot, err := engine.PrepareSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	_ = snapshot
	bundle2 := f.workerBundle(integration.Commit, "b2", "d.txt", "more\n", engine)
	if _, err := engine.Integrate(context.Background(), f.request("b2", integration.Commit, bundle2)); err != nil {
		t.Fatal(err)
	}
	_, err = engine.Publish(context.Background())
	if err == nil {
		t.Fatal("publication over a foreign tip must be blocked")
	}
	var blocked *PublicationBlockedError
	if !errors.As(err, &blocked) {
		t.Fatalf("error = %v, want PublicationBlockedError", err)
	}
	foreignTip, _, err := f.remoteWorkTip()
	if err != nil {
		t.Fatal(err)
	}
	// The foreign tip's commit message is still the last one on the ref:
	// the run never pushed over it.
	subject := gitRev(t, f.workPath, "log", "--format=%s", "-1", foreignTip)
	if subject != "foreign advance" {
		t.Fatalf("remote tip subject = %q, the foreign tip must be untouched", subject)
	}
}

// A base advance is recovered by re-syncing the integration with the live
// base and retrying — §4's "re-sync and retry" row.
func TestPublicationBaseAdvanceResync(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "b1", "c.txt", "work\n", engine)
	if _, err := engine.Integrate(context.Background(), f.request("b1", tip, bundle)); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Publish(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The base advances on the remote.
	seed := t.TempDir()
	gitCmd(t, seed, "init", "--quiet", "--initial-branch=main")
	gitCmd(t, seed, "config", "gc.auto", "0")
	gitCmd(t, seed, "fetch", "--quiet", "--", f.basePath, "+refs/heads/main:refs/remotes/up")
	gitCmd(t, seed, "reset", "--quiet", "--hard", "refs/remotes/up")
	writeFile(t, filepath.Join(seed, "base-advance.txt"), "new base work\n")
	gitCmd(t, seed, "add", "-A")
	gitCommit(t, seed, "base advance")
	gitCmd(t, seed, "push", "--quiet", "--", f.basePath, "refs/heads/main:refs/heads/main")

	// New work integrates from the stale base; publication re-syncs.
	snapshot, err := engine.PrepareSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	bundle2 := briefBundleFromSnapshot(t, snapshot.Data, "b2", "d.txt", "more\n")
	integration2, err := engine.Integrate(context.Background(), f.request("b2", snapshot.Tip, bundle2))
	if err != nil {
		t.Fatal(err)
	}
	publication, err := engine.Publish(context.Background())
	if err != nil {
		t.Fatalf("publish after base advance: %v", err)
	}
	remote, _, err := f.remoteWorkTip()
	if err != nil || remote != publication.OID {
		t.Fatalf("remote tip = %s (err %v), want the re-synced publication %s", remote, err, publication.OID)
	}
	// The published commit is a merge carrying the live base tip and the
	// run's own work.
	liveBase := gitRev(t, f.basePath, "rev-parse", "refs/heads/main")
	parents := gitRev(t, f.workPath, "log", "--format=%P", "-1", remote)
	if !strings.Contains(parents, liveBase) {
		t.Fatalf("published commit parents = %q, want the live base tip %s", parents, liveBase)
	}
	if !strings.Contains(parents, integration2.Commit) {
		t.Fatalf("published commit parents = %q, want the run's integration commit %s", parents, integration2.Commit)
	}
}

// A broker that keeps refusing is classified: a definite denial is blocked,
// transport failure is transient after the bounded retries, and a local
// construction or decoding failure — one the broker never answered — is
// never a denial either (#743).
func TestPublicationDenialClassification(t *testing.T) {
	shrinkRetryDelays(t)
	t.Run("definite denial", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "operation denied", http.StatusUnprocessableEntity)
		}))
		defer server.Close()
		engine := denialEngine(t, server)
		_, err := engine.Publish(context.Background())
		var blocked *PublicationBlockedError
		if !errors.As(err, &blocked) {
			t.Fatalf("error = %v, want PublicationBlockedError", err)
		}
	})
	t.Run("local failure is never a denial", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "operation denied", http.StatusUnprocessableEntity)
		}))
		defer server.Close()
		engine, err := NewPublicationEngine(&BrokerClient{
			BaseURL:     server.URL,
			TokenSource: NewStaticBrokerTokenSource([]byte("x")),
			CA:          []byte("not a pem block"),
		}, NewIntegrator(filepath.Join(t.TempDir(), "integration"), nil))
		if err != nil {
			t.Fatal(err)
		}
		_, err = engine.Publish(context.Background())
		var blocked *PublicationBlockedError
		if errors.As(err, &blocked) {
			t.Fatalf("error = %v, a local construction failure the broker never answered is not a denial", err)
		}
		var transient *TransientPublicationError
		if !errors.As(err, &transient) {
			t.Fatalf("error = %v, want TransientPublicationError", err)
		}
	})
	t.Run("transport exhaustion", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		}))
		defer server.Close()
		engine := denialEngine(t, server)
		_, err := engine.Publish(context.Background())
		var transient *TransientPublicationError
		if !errors.As(err, &transient) {
			t.Fatalf("error = %v, want TransientPublicationError", err)
		}
	})
}

// classify's denial predicate is the prerequisite classifier's: a
// non-retryable status inside the definite-denial range is the broker's own
// refusal, while a non-retryable status outside that range is a local
// failure the trusted world never refused (#743).
func TestPublicationClassifyDenialRange(t *testing.T) {
	engine, err := NewPublicationEngine(&BrokerClient{BaseURL: "http://localhost"}, NewIntegrator(filepath.Join(t.TempDir(), "integration"), nil))
	if err != nil {
		t.Fatal(err)
	}
	blocked := engine.classify(&BrokerCallError{StatusCode: http.StatusForbidden, Category: "denied the operation"}, "the seed snapshot read")
	var denial *PublicationBlockedError
	if !errors.As(blocked, &denial) || denial.Reason != "the broker denied the seed snapshot read (denied the operation)" {
		t.Fatalf("classify(403) = %v, want the broker-denied block", blocked)
	}
	outOfRange := engine.classify(&BrokerCallError{StatusCode: http.StatusFound, Category: "denied the operation"}, "the seed snapshot read")
	var transient *TransientPublicationError
	if !errors.As(outOfRange, &transient) {
		t.Fatalf("classify(302) = %v, want TransientPublicationError: a status outside the denial range is not a refusal", outOfRange)
	}
}

// seedTipEngine seeds a tree locally and points the engine at the given
// broker with its head exactly at the seed tip of an existing work ref that
// is not the admission anchor: the crash-after-push confirmation state.
func seedTipEngine(t *testing.T, client *BrokerClient) *PublicationEngine {
	t.Helper()
	ctx := context.Background()
	dir, _ := seedHarnessRepo(t, t.TempDir())
	gitCmd(t, dir, "update-ref", "refs/courier/snapshot/work", "HEAD")
	gitCmd(t, dir, "update-ref", "refs/courier/snapshot/base", "HEAD")
	bundlePath := filepath.Join(t.TempDir(), "s.bundle")
	if err := couriergit.BundleCreate(ctx, dir, bundlePath, "refs/courier/snapshot/work", "refs/courier/snapshot/base"); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(bundlePath)
	if err != nil {
		t.Fatal(err)
	}
	tree := NewIntegrator(filepath.Join(t.TempDir(), "integration"), nil)
	tip, err := tree.Seed(ctx, data)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := NewPublicationEngine(client, tree)
	if err != nil {
		t.Fatal(err)
	}
	engine.seeded = true
	engine.seedTip = tip
	engine.seedWorkRefExist = true
	engine.seedAtAnchor = false
	engine.lastConfirmed = tip
	return engine
}

// denialEngine is a seed-tip engine with one real integration commit, so
// Publish proposes something beyond the tip.
func denialEngine(t *testing.T, server *httptest.Server) *PublicationEngine {
	t.Helper()
	engine := seedTipEngine(t, &BrokerClient{BaseURL: server.URL, TokenSource: NewStaticBrokerTokenSource([]byte("x")), HTTP: server.Client()})
	writeFile(t, filepath.Join(engine.tree.Dir, "z.txt"), "z\n")
	gitCmd(t, engine.tree.Dir, "add", "z.txt")
	gitCommit(t, engine.tree.Dir, "work")
	return engine
}

// The seed-tip confirmation branch classifies its terminal broker errors
// like the rest of the engine: a definite denial is a blocked world, an
// exhausted retryable/transport failure is a relaunchable transient — a
// temporary broker outage during crash-after-push recovery never sends the
// run to NeedsHuman.
func TestPublicationSeedTipConfirmClassification(t *testing.T) {
	shrinkRetryDelays(t)
	t.Run("definite denial is blocked", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "operation denied", http.StatusUnprocessableEntity)
		}))
		defer server.Close()
		engine := seedTipEngine(t, &BrokerClient{BaseURL: server.URL, TokenSource: NewStaticBrokerTokenSource([]byte("x")), HTTP: server.Client()})
		_, err := engine.Publish(context.Background())
		var blocked *PublicationBlockedError
		if !errors.As(err, &blocked) {
			t.Fatalf("definite denial = %v, want PublicationBlockedError", err)
		}
	})
	t.Run("transport exhaustion is transient", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		}))
		defer server.Close()
		engine := seedTipEngine(t, &BrokerClient{BaseURL: server.URL, TokenSource: NewStaticBrokerTokenSource([]byte("x")), HTTP: server.Client()})
		_, err := engine.Publish(context.Background())
		var transient *TransientPublicationError
		if !errors.As(err, &transient) {
			t.Fatalf("transport exhaustion = %v, want TransientPublicationError", err)
		}
	})
}

func seedHarnessRepo(t *testing.T, dir string) (string, string) {
	t.Helper()
	gitCmd(t, dir, "init", "--quiet", "--initial-branch", "main")
	gitCmd(t, dir, "config", "gc.auto", "0")
	writeFile(t, filepath.Join(dir, "a.txt"), "a\n")
	gitCmd(t, dir, "add", "a.txt")
	gitCommit(t, dir, "base")
	return dir, gitRev(t, dir, "rev-parse", "HEAD")
}

// A fresh world with an initially-absent work ref and no integrated work has
// nothing to publish: publishing would create the ref at the base tip.
func TestPublicationNothingToPublishWithoutWork(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	f.prepare(t, engine)
	if _, err := engine.Publish(context.Background()); !errors.Is(err, ErrNothingToPublish) {
		t.Fatalf("publish without work = %v, want ErrNothingToPublish", err)
	}
	// An engine that never seeded reaches the same verdict: it seeds from
	// the live world first, and a world with no work beyond the anchor has
	// nothing to publish either.
	if _, err := f.engineFor().Publish(context.Background()); !errors.Is(err, ErrNothingToPublish) {
		t.Fatalf("unseeded publish = %v, want ErrNothingToPublish", err)
	}
}

// An initially-existing work ref with no integrated work has nothing to
// publish either: the no-work verdict must not depend on the seed-time ref
// state, and it must not burn reconciliation rounds first.
func TestPublicationNothingToPublishWithExistingWorkRef(t *testing.T) {
	f := newBrokerFixtureWithWorkRef(t, true)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	if tip == f.baseOID {
		t.Fatal("the seed must sit on the existing work ref, not the base")
	}
	if _, err := engine.Publish(context.Background()); !errors.Is(err, ErrNothingToPublish) {
		t.Fatalf("publish with an existing work ref and no work = %v, want ErrNothingToPublish", err)
	}
}

// A broker that cannot vouch for the seeded tip never lets the live OID
// stand in for ownership: the replacement-broker confirm is refused and the
// verdict is a blocked world, not a claimed publication.
func TestPublicationReplacedBrokerNeverInfersOwnership(t *testing.T) {
	f := newBrokerFixtureWithWorkRef(t, true)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "b1", "c.txt", "work\n", engine)
	integration, err := engine.Integrate(context.Background(), f.request("b1", tip, bundle))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Publish(context.Background()); err != nil {
		t.Fatal(err)
	}
	published := integration.Commit

	// The broker is replaced: its confirmation evidence is gone, the remote
	// still carries the publication.
	replacement := f.rebuiltBroker()
	tree := NewIntegrator(filepath.Join(t.TempDir(), "integration"), nil)
	recovered, err := NewPublicationEngine(replacement, tree)
	if err != nil {
		t.Fatal(err)
	}
	if snap, err := recovered.PrepareSnapshot(context.Background()); err != nil || snap.Tip != published {
		t.Fatalf("recovered seed = %+v (err %v), want the remote publication", snap, err)
	}
	_, err = recovered.Publish(context.Background())
	var blocked *PublicationBlockedError
	if !errors.As(err, &blocked) {
		t.Fatalf("publish against a replaced broker = %v, want a blocked world", err)
	}
	// The remote is untouched: no push, no duplicate, no rewind.
	remote, _, err := f.remoteWorkTip()
	if err != nil || remote != published {
		t.Fatalf("remote tip = %s (err %v), want the untouched publication", remote, err)
	}
}

// A foreign work tip that arrives together with a base advance blocks
// before any base re-sync merge is attempted: an unadoptable tip is never
// re-pathed around, whatever its ancestry.
func TestPublicationForeignTipWithBaseMoveBlocksBeforeResync(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "b1", "c.txt", "work\n", engine)
	if _, err := engine.Integrate(context.Background(), f.request("b1", tip, bundle)); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Publish(context.Background()); err != nil {
		t.Fatal(err)
	}
	// A foreign actor rewinds the work ref to an unrelated commit while the
	// base advances.
	foreign := t.TempDir()
	gitCmd(t, foreign, "init", "--quiet", "--initial-branch=main")
	gitCmd(t, foreign, "config", "gc.auto", "0")
	writeFile(t, filepath.Join(foreign, "foreign.txt"), "someone else\n")
	gitCmd(t, foreign, "add", "-A")
	gitCommit(t, foreign, "foreign tip")
	gitCmd(t, foreign, "push", "--quiet", "--force", "--", f.basePath, "refs/heads/main:refs/heads/"+f.workRef)
	seed := t.TempDir()
	gitCmd(t, seed, "init", "--quiet", "--initial-branch=main")
	gitCmd(t, seed, "config", "gc.auto", "0")
	gitCmd(t, seed, "fetch", "--quiet", "--", f.basePath, "+refs/heads/main:refs/remotes/up")
	gitCmd(t, seed, "reset", "--quiet", "--hard", "refs/remotes/up")
	writeFile(t, filepath.Join(seed, "base-advance.txt"), "new base\n")
	gitCmd(t, seed, "add", "-A")
	gitCommit(t, seed, "base advance")
	gitCmd(t, seed, "push", "--quiet", "--", f.basePath, "refs/heads/main:refs/heads/main")

	snapshot, err := engine.PrepareSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	bundle2 := briefBundleFromSnapshot(t, snapshot.Data, "b2", "d.txt", "more\n")
	if _, err := engine.Integrate(context.Background(), f.request("b2", snapshot.Tip, bundle2)); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Publish(context.Background()); err == nil {
		t.Fatal("publication over a foreign rewound tip must be blocked")
	}
	// The blocked verdict came before any base re-sync: no merge commit was
	// created and no merge is in progress.
	if inProgress, err := couriergit.MergeInProgress(context.Background(), engine.tree.Dir); err != nil || inProgress {
		t.Fatalf("merge state after the foreign-tip block: %v (%v)", inProgress, err)
	}
	merges := gitRev(t, engine.tree.Dir, "log", "--merges", "--format=%H")
	if strings.TrimSpace(merges) != "" {
		t.Fatalf("a base re-sync merge was attempted for an unadoptable tip: %s", merges)
	}
}

// A conflicted base re-sync leaves the integration tree usable: the merge
// state is aborted, and the next brief integrates as exactly one normal
// commit — never a bogus two-parent merge.
func TestPublicationConflictedResyncLeavesTreeUsable(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "b1", "c.txt", "work\n", engine)
	if _, err := engine.Integrate(context.Background(), f.request("b1", tip, bundle)); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Publish(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Advance the base with a change that will conflict with the run's work:
	// both touch c.txt.
	seed := t.TempDir()
	gitCmd(t, seed, "init", "--quiet", "--initial-branch=main")
	gitCmd(t, seed, "config", "gc.auto", "0")
	gitCmd(t, seed, "fetch", "--quiet", "--", f.basePath, "+refs/heads/main:refs/remotes/up")
	gitCmd(t, seed, "reset", "--quiet", "--hard", "refs/remotes/up")
	writeFile(t, filepath.Join(seed, "c.txt"), "conflicting base change\n")
	gitCmd(t, seed, "add", "-A")
	gitCommit(t, seed, "base advance")
	gitCmd(t, seed, "push", "--quiet", "--", f.basePath, "refs/heads/main:refs/heads/main")

	snapshot, err := engine.PrepareSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	bundle2 := briefBundleFromSnapshot(t, snapshot.Data, "b2", "d.txt", "more\n")
	if _, err := engine.Integrate(context.Background(), f.request("b2", snapshot.Tip, bundle2)); err != nil {
		t.Fatal(err)
	}
	_, err = engine.Publish(context.Background())
	var blocked *PublicationBlockedError
	if !errors.As(err, &blocked) || !strings.Contains(blocked.Reason, "conflicts") {
		t.Fatalf("publish error = %v, want a conflict-classified block", err)
	}
	// The tree is clean: the next brief integrates as one ordinary commit.
	if inProgress, err := couriergit.MergeInProgress(context.Background(), engine.tree.Dir); err != nil || inProgress {
		t.Fatalf("merge still in progress after the refused re-sync: %v (%v)", inProgress, err)
	}
	snapshot3, err := engine.PrepareSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	bundle3 := briefBundleFromSnapshot(t, snapshot3.Data, "b3", "e.txt", "later work\n")
	integration3, err := engine.Integrate(context.Background(), f.request("b3", snapshot3.Tip, bundle3))
	if err != nil {
		t.Fatalf("integrate after refused re-sync: %v", err)
	}
	if !integration3.Changed {
		t.Fatal("the post-conflict brief must integrate")
	}
	parents := gitRev(t, engine.tree.Dir, "log", "--format=%P", "-1", integration3.Commit)
	if strings.Count(strings.TrimSpace(parents), " ") != 0 {
		t.Fatalf("post-conflict integration commit has parents %q, want exactly one parent", parents)
	}
}

// TestOpenPullRequestThroughCreateRoute drives the full control→broker
// chain for the pull-request creation route (#842): the control side
// publishes, then asks the broker to open the run's pull request at the
// broker-confirmed head. The broker's body contract, duplicate guard, and
// re-read confirmation all run server-side; the client carries only OIDs.
func TestOpenPullRequestThroughCreateRoute(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "pr1", "pr.txt", "pull request work\n", engine)
	integration, err := engine.Integrate(context.Background(), f.request("pr1", tip, bundle))
	if err != nil {
		t.Fatalf("integrate: %v", err)
	}
	body := "What changed.\n\nCloses org/repo#1\n"
	pr, err := engine.OpenPullRequest(context.Background(), "fix: open a pull request", body, false)
	if err != nil {
		t.Fatalf("open pull request: %v", err)
	}
	if pr.Number != 7 || pr.State != "open" || pr.HeadOID != integration.Commit {
		t.Fatalf("pull request = %+v, want the confirmed create at the published head", pr)
	}
	if pr.HeadRepo != "org/repo" || pr.HeadRef != observerWorkRef {
		t.Fatalf("pull request head identity = %s %s, want the pinned work identity", pr.HeadRepo, pr.HeadRef)
	}
	if f.observer.pullCreates != 1 {
		t.Fatalf("forge creates = %d, want exactly one", f.observer.pullCreates)
	}

	// A second open publishes nothing new and adopts the discovered pull
	// request instead of writing a second one.
	again, err := engine.OpenPullRequest(context.Background(), "a different title", body, false)
	if err != nil {
		t.Fatalf("second open pull request: %v", err)
	}
	if again.Number != 7 || again.State != "open" || again.HeadOID != integration.Commit {
		t.Fatalf("adopted pull request = %+v, want adoption of the discovered one", again)
	}
	if f.observer.pullCreates != 1 {
		t.Fatalf("forge creates = %d after adoption, want the duplicate guard to forbid a second write", f.observer.pullCreates)
	}
}

// TestOpenPullRequestRefusesUnlinkageBody proves the broker's body contract
// runs before any forge write: a body without the closing reference to the
// pinned source issue is a definite denial, classified as a blocked world,
// and the forge records no create. The branch itself is still published.
func TestOpenPullRequestRefusesUnlinkageBody(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "pr2", "pr.txt", "work\n", engine)
	if _, err := engine.Integrate(context.Background(), f.request("pr2", tip, bundle)); err != nil {
		t.Fatalf("integrate: %v", err)
	}
	_, err := engine.OpenPullRequest(context.Background(), "fix: missing linkage", "no closing reference at all\n", false)
	var blocked *PublicationBlockedError
	if !errors.As(err, &blocked) {
		t.Fatalf("open error = %v, want a PublicationBlockedError", err)
	}
	if f.observer.pullCreates != 0 {
		t.Fatalf("forge creates = %d, want none: the body contract runs before any write", f.observer.pullCreates)
	}
	if _, exists, err := f.remoteWorkTip(); err != nil || !exists {
		t.Fatalf("the refused body must not roll back the publication (exists %v, err %v)", exists, err)
	}
}

// TestCreatePullRequestClientRefusesForeignHead pins the client→route
// head contract directly: a proposal that is not the exact live work tip
// earns the broker's definite 422, classified as a denial rather than a
// transport failure, and no pull request is created.
func TestCreatePullRequestClientRefusesForeignHead(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "pr3", "pr.txt", "work\n", engine)
	if _, err := engine.Integrate(context.Background(), f.request("pr3", tip, bundle)); err != nil {
		t.Fatalf("integrate: %v", err)
	}
	if _, err := engine.Publish(context.Background()); err != nil {
		t.Fatalf("publish: %v", err)
	}
	_, err := f.client().CreatePullRequest(context.Background(), f.baseOID, "fix: stale head", "Closes org/repo#1\n", false)
	var callErr *BrokerCallError
	if !errors.As(err, &callErr) || callErr.Retryable || callErr.StatusCode != 422 {
		t.Fatalf("create with a foreign head = %v, want a definite denial (422)", err)
	}
	if f.observer.pullCreates != 0 {
		t.Fatalf("forge creates = %d, want none for a refused head", f.observer.pullCreates)
	}
}

// TestCreatePullRequestClientRejectsInconsistentResponse pins the client's
// own answer guards over the create route: a 200 whose record does not
// carry the proposed head or carries a non-positive number is the same
// no-status mismatch a publication answer earns — never a creation — and a
// truncated record is retryable malformed, never a silent success.
func TestCreatePullRequestClientRejectsInconsistentResponse(t *testing.T) {
	const proposed = "1111111111111111111111111111111111111111"
	cases := []struct {
		name      string
		body      string
		retryable bool
	}{
		{"head does not match the proposal", `{"Number":7,"State":"open","HeadRepo":"org/repo","HeadRef":"r","HeadOID":"0000000000000000000000000000000000000000"}`, false},
		{"provider number is not positive", `{"Number":0,"State":"open","HeadRepo":"org/repo","HeadRef":"r","HeadOID":"` + proposed + `"}`, false},
		{"record is truncated", `{"Number":7,"State":"open","HeadOID":"` + proposed, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(server.Close)
			client := &BrokerClient{BaseURL: server.URL, TokenSource: NewStaticBrokerTokenSource([]byte("valid-token")), HTTP: server.Client()}
			_, err := client.CreatePullRequest(context.Background(), proposed, "title", "body", false)
			var callErr *BrokerCallError
			if !errors.As(err, &callErr) || callErr.Retryable != tc.retryable {
				t.Fatalf("create with inconsistent answer = %v, want failure (retryable = %v)", err, tc.retryable)
			}
		})
	}
}

// TestFixPRCommentRoutesThroughBroker drives the full control->broker->forge
// chain for the follow-up summary's comment route: the engine posts the
// summary, the broker confirms the pinned PR identity and exact live head
// before the forge write, and the comment lands on the pinned pull request
// exactly once. This is the native path's publication seam — the model-facing
// forge surface stays read-only.
func TestFixPRCommentRoutesThroughBroker(t *testing.T) {
	f := newFixPRBrokerFixture(t)
	engine := f.engineFor()
	body := "<!-- courier-notice:fix-pr-summary:run-1 -->\n\nsummary"
	if err := engine.CommentPullRequest(context.Background(), body); err != nil {
		t.Fatalf("comment: %v", err)
	}
	if f.observer.comments != 1 || f.observer.commentedNumber != 7 || f.observer.commentedBody != body {
		t.Fatalf("forge comment = number %d body %q (comments=%d), want the pinned summary", f.observer.commentedNumber, f.observer.commentedBody, f.observer.comments)
	}
}

// TestFixPRCommentRefusesAMovedHead pins the broker's authority boundary at
// the comment route: a pull request whose live head moved off the pinned head
// is a definite denial, classified as a blocked world, and nothing posts.
func TestFixPRCommentRefusesAMovedHead(t *testing.T) {
	f := newFixPRBrokerFixture(t)
	engine := f.engineFor()
	// A foreign actor advances the work ref off the pinned head.
	foreign := t.TempDir()
	gitCmd(t, foreign, "init", "--quiet", "--initial-branch=main")
	gitCmd(t, foreign, "config", "gc.auto", "0")
	gitCmd(t, foreign, "fetch", "--quiet", "--", f.workPath, "+refs/heads/"+f.workRef+":refs/remotes/up")
	gitCmd(t, foreign, "reset", "--quiet", "--hard", "refs/remotes/up")
	writeFile(t, filepath.Join(foreign, "foreign.txt"), "someone else\n")
	gitCmd(t, foreign, "add", "-A")
	gitCommit(t, foreign, "foreign advance")
	gitCmd(t, foreign, "push", "--quiet", "--", f.workPath, "refs/heads/main:refs/heads/"+f.workRef)

	err := engine.CommentPullRequest(context.Background(), "\nbody")
	var blocked *PublicationBlockedError
	if !errors.As(err, &blocked) {
		t.Fatalf("comment over a moved head = %v, want a blocked world", err)
	}
	if f.observer.comments != 0 {
		t.Fatalf("forge comments = %d, want none for a refused head", f.observer.comments)
	}
}

// TestFixPRCommentClassifiesBrokerRefusals pins the engine's classification of
// the comment route's answers: a definite broker denial is a blocked world,
// and a transport-class failure that persists is a transient publication
// failure — never a denial the broker never stated.
func TestFixPRCommentClassifiesBrokerRefusals(t *testing.T) {
	t.Run("definite denial is blocked", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "operation denied", http.StatusUnprocessableEntity)
		}))
		defer server.Close()
		err := commentEngine(t, server).CommentPullRequest(context.Background(), "\nbody")
		var blocked *PublicationBlockedError
		if !errors.As(err, &blocked) {
			t.Fatalf("error = %v, want PublicationBlockedError", err)
		}
	})
	t.Run("transport failure is transient", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		}))
		defer server.Close()
		err := commentEngine(t, server).CommentPullRequest(context.Background(), "\nbody")
		var transient *TransientPublicationError
		if !errors.As(err, &transient) {
			t.Fatalf("error = %v, want TransientPublicationError", err)
		}
	})
}

// TestFixPRCommentSuppressesDuplicateSummary pins the marker dedup through
// the real control->broker->forge chain: a summary whose round marker is
// already on the pinned pull request posts nothing a second time, so a
// re-entered control path never duplicates the notice.
func TestFixPRCommentSuppressesDuplicateSummary(t *testing.T) {
	f := newFixPRBrokerFixture(t)
	engine := f.engineFor()
	body := "<!-- courier-notice:fix-pr-summary:run-1 -->\n\nsummary"
	if err := engine.CommentPullRequest(context.Background(), body); err != nil {
		t.Fatalf("first comment: %v", err)
	}
	if err := engine.CommentPullRequest(context.Background(), body); err != nil {
		t.Fatalf("second comment: %v", err)
	}
	if f.observer.comments != 1 || f.observer.commentedBody != body {
		t.Fatalf("forge comments = %d body %q, want the summary posted exactly once", f.observer.comments, f.observer.commentedBody)
	}
}

// TestFixPRCommentMarkerRequiresPublisherProvenance pins the provenance check
// over marker dedup: a marker comment suppresses this round's summary only
// when the forge attributes it to the authenticated publisher. A marker line
// posted by anyone else never reaches reconciliation, so the post goes through
// instead of being silenced by a stranger's comment.
func TestFixPRCommentMarkerRequiresPublisherProvenance(t *testing.T) {
	body := "<!-- courier-notice:fix-pr-summary:run-1 -->\n\nsummary"

	t.Run("a marker from another author does not suppress the post", func(t *testing.T) {
		f := newFixPRBrokerFixture(t)
		engine := f.engineFor()
		f.observer.listComments = append(f.observer.listComments, forge.Comment{Author: "someone-else", Body: body})
		if err := engine.CommentPullRequest(context.Background(), body); err != nil {
			t.Fatalf("comment: %v", err)
		}
		if f.observer.comments != 1 || f.observer.commentedBody != body {
			t.Fatalf("forge comments = %d body %q, want the post to go through: a foreign marker must not suppress it", f.observer.comments, f.observer.commentedBody)
		}
	})

	t.Run("a marker from the publisher suppresses the post", func(t *testing.T) {
		f := newFixPRBrokerFixture(t)
		engine := f.engineFor()
		f.observer.listComments = append(f.observer.listComments, forge.Comment{Author: f.observer.authenticatedPublisher, Body: body})
		if err := engine.CommentPullRequest(context.Background(), body); err != nil {
			t.Fatalf("comment: %v", err)
		}
		if f.observer.comments != 0 {
			t.Fatalf("forge comments = %d, want the publisher's own marker to suppress the post", f.observer.comments)
		}
	})
}

// lostResponseCommentError is a transient forge write failure: the write's
// outcome is unconfirmed, which is the ambiguity the marker reconciliation
// resolves against a fresh listing instead of a blind repost.
type lostResponseCommentError struct{}

func (lostResponseCommentError) Error() string               { return "forge unavailable" }
func (lostResponseCommentError) TransientAvailability() bool { return true }

// TestFixPRCommentRecoversALostResponse pins the ambiguous-failure
// reconciliation: the post fails at the transport with the comment landed,
// and the re-list reads the marker back, so the summary is reported posted
// exactly once instead of a duplicate post or a phantom failure.
func TestFixPRCommentRecoversALostResponse(t *testing.T) {
	f := newFixPRBrokerFixture(t)
	f.observer.commentErr = lostResponseCommentError{}
	engine := f.engineFor()
	body := "<!-- courier-notice:fix-pr-summary:run-1 -->\n\nsummary"
	if err := engine.CommentPullRequest(context.Background(), body); err != nil {
		t.Fatalf("comment over a lost response: %v", err)
	}
	if f.observer.comments != 1 || f.observer.commentedBody != body {
		t.Fatalf("forge comments = %d body %q, want the landed summary", f.observer.comments, f.observer.commentedBody)
	}
}

// TestFixPRCommentRefusesToPostOnAnUnreadListing pins the fail-closed
// boundary of the dedup read: a listing that could not be read completely is
// not proof the summary is missing, so the post is refused rather than made
// blind against an incomplete listing.
func TestFixPRCommentRefusesToPostOnAnUnreadListing(t *testing.T) {
	var posts int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case brokerPathPullRequestComments:
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		case brokerPathPullRequestCmt:
			posts++
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer server.Close()
	err := commentEngine(t, server).CommentPullRequest(context.Background(), "<!-- courier-notice:fix-pr-summary:run-1 -->\n\nsummary")
	var transient *TransientPublicationError
	if !errors.As(err, &transient) {
		t.Fatalf("error = %v, want TransientPublicationError", err)
	}
	if posts != 0 {
		t.Fatalf("forge posts = %d, want none: an unreadable listing refuses the post", posts)
	}
}

// TestHasPublishableWorkFalseWithoutIntegratedWork pins the finish flow's
// suppression gate: a seeded engine whose integration head is still the seed
// tip reports no publishable work — the same world state that makes Publish
// return ErrNothingToPublish — so a declared changes outcome has nothing
// behind it to summarize.
func TestHasPublishableWorkFalseWithoutIntegratedWork(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	f.prepare(t, engine)
	has, err := engine.HasPublishableWork(context.Background())
	if err != nil {
		t.Fatalf("has publishable work: %v", err)
	}
	if has {
		t.Fatal("a seeded engine with no integrated work must report no publishable work")
	}
}

// TestHasPublishableWorkTrueAfterIntegrate pins the other side of the gate:
// once a brief's work is integrated beyond the seed tip, the engine reports
// publishable work, so the finish flow posts the follow-up summary.
func TestHasPublishableWorkTrueAfterIntegrate(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "b1", "c.txt", "work\n", engine)
	if _, err := engine.Integrate(context.Background(), f.request("b1", tip, bundle)); err != nil {
		t.Fatalf("integrate: %v", err)
	}
	has, err := engine.HasPublishableWork(context.Background())
	if err != nil {
		t.Fatalf("has publishable work: %v", err)
	}
	if !has {
		t.Fatal("an engine with integrated work beyond the seed tip must report publishable work")
	}
}

type stageImport struct {
	proposed string
	expected string
}

type stageCallLog struct {
	mu        sync.Mutex
	imports   []stageImport
	publishes int
}

func (l *stageCallLog) reset() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.imports, l.publishes = nil, 0
}

func (l *stageCallLog) counts() ([]stageImport, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]stageImport(nil), l.imports...), l.publishes
}

// stageEngine builds an engine whose broker client talks through a counting
// proxy to the fixture's real broker, so a test can observe the staging and
// publication routes StageUnpublishedWork does or does not take.
func stageEngine(t *testing.T, f *brokerFixture) (*PublicationEngine, *stageCallLog) {
	t.Helper()
	log := &stageCallLog{}
	target, err := url.Parse(f.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		log.mu.Lock()
		switch r.URL.Path {
		case brokerPathStage:
			log.imports = append(log.imports, stageImport{proposed: r.Header.Get(headerProposedOID), expected: r.Header.Get(headerExpectedTip)})
		case brokerPathPublish:
			log.publishes++
		}
		log.mu.Unlock()
		proxy.ServeHTTP(w, r)
	})
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	dir := filepath.Join(t.TempDir(), "integration")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("integration tree directory: %v", err)
	}
	gitCmd(t, dir, "init", "--quiet", "--initial-branch", "integration")
	gitCmd(t, dir, "config", "gc.auto", "0")
	gitCmd(t, dir, "config", "gc.autoDetach", "false")
	engine, err := NewPublicationEngine(&BrokerClient{BaseURL: server.URL, TokenSource: NewStaticBrokerTokenSource([]byte("valid-token")), HTTP: server.Client()}, NewIntegrator(dir, nil))
	if err != nil {
		t.Fatal(err)
	}
	return engine, log
}

// TestStageUnpublishedWorkAtSeedTipStagesNothing pins the no-work side: at
// the seed tip there is nothing to stage, so no import and no publication
// route is taken.
func TestStageUnpublishedWorkAtSeedTipStagesNothing(t *testing.T) {
	f := newBrokerFixture(t)
	engine, log := stageEngine(t, f)
	f.prepare(t, engine)
	log.reset()
	head, err := engine.StageUnpublishedWork(context.Background())
	if err != nil {
		t.Fatalf("stage: %v", err)
	}
	if head != "" {
		t.Fatalf("staged head = %q, want empty at the seed tip", head)
	}
	imports, publishes := log.counts()
	if len(imports) != 0 || publishes != 0 {
		t.Fatalf("imports = %v publishes = %d, want none at the seed tip", imports, publishes)
	}
}

// TestStageUnpublishedWorkStagesDurablyWithoutPublishing pins the changed
// side: the bundle is staged against the seed tip as expected tip, the
// staged head is returned and held on the remote staging ref, and the
// publication route is never called — the remote work ref stays at the seed
// tip.
func TestStageUnpublishedWorkStagesDurablyWithoutPublishing(t *testing.T) {
	f := newBrokerFixtureWithWorkRef(t, true)
	engine, log := stageEngine(t, f)
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "b1", "c.txt", "work\n", engine)
	integration, err := engine.Integrate(context.Background(), f.request("b1", tip, bundle))
	if err != nil {
		t.Fatalf("integrate: %v", err)
	}
	log.reset()
	head, err := engine.StageUnpublishedWork(context.Background())
	if err != nil {
		t.Fatalf("stage: %v", err)
	}
	if head != integration.Commit {
		t.Fatalf("staged head = %q, want the integrated commit %q", head, integration.Commit)
	}
	imports, publishes := log.counts()
	if len(imports) != 1 || imports[0].proposed != integration.Commit || imports[0].expected != tip {
		t.Fatalf("stages = %+v, want one stage of %s against expected tip %s", imports, integration.Commit, tip)
	}
	if publishes != 0 {
		t.Fatalf("publishes = %d, want none: staging never publishes", publishes)
	}
	remote, exists, err := f.remoteWorkTip()
	if err != nil || !exists || remote != tip {
		t.Fatalf("remote work tip = %q (exists %v, err %v), want the seed tip %q: staging must not move the work ref", remote, exists, err, tip)
	}
	staged, stagedExists, err := f.remoteStagedTip()
	if err != nil || !stagedExists || staged != integration.Commit {
		t.Fatalf("remote staged tip = %q (exists %v, err %v), want the integrated commit %q on the staging ref", staged, stagedExists, err, integration.Commit)
	}
}

// TestStagedWorkRestoresAcrossRebuiltBroker pins the durability contract:
// after staging, a fresh broker over the same remotes (its private store
// empty) and a fresh engine seed from the live world, then restore the
// staged head into the integration tree — without moving the work ref or
// treating the staged head as published.
func TestStagedWorkRestoresAcrossRebuiltBroker(t *testing.T) {
	f := newBrokerFixtureWithWorkRef(t, true)
	engine, _ := stageEngine(t, f)
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "b1", "c.txt", "work\n", engine)
	integration, err := engine.Integrate(context.Background(), f.request("b1", tip, bundle))
	if err != nil {
		t.Fatalf("integrate: %v", err)
	}
	if _, err := engine.StageUnpublishedWork(context.Background()); err != nil {
		t.Fatalf("stage: %v", err)
	}

	rebuilt := f.rebuiltBroker()
	dir := filepath.Join(t.TempDir(), "integration")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("integration tree directory: %v", err)
	}
	gitCmd(t, dir, "init", "--quiet", "--initial-branch", "integration")
	gitCmd(t, dir, "config", "gc.auto", "0")
	gitCmd(t, dir, "config", "gc.autoDetach", "false")
	fresh, err := NewPublicationEngine(rebuilt, NewIntegrator(dir, nil))
	if err != nil {
		t.Fatal(err)
	}
	snap, err := fresh.PrepareSnapshot(context.Background())
	if err != nil {
		t.Fatalf("seed rebuilt engine: %v", err)
	}
	if snap.Tip != integration.Commit {
		t.Fatalf("seed snapshot tip = %q, want the restored staged head %q", snap.Tip, integration.Commit)
	}
	head, err := fresh.IntegrationHead(context.Background())
	if err != nil {
		t.Fatalf("integration head: %v", err)
	}
	if head != integration.Commit {
		t.Fatalf("restored integration head = %q, want the staged commit %q", head, integration.Commit)
	}
	remote, exists, err := f.remoteWorkTip()
	if err != nil || !exists || remote != tip {
		t.Fatalf("remote work tip = %q (exists %v, err %v), want the seed tip %q: restore must not publish", remote, exists, err, tip)
	}
}

// TestRestoredStagedWorkBehindAdvancedBaseResyncs pins the cross-incarnation
// re-sync: staging preserves work built on the old base, the base advances
// before a rebuilt incarnation seeds, and publishing the restored head
// merges the live base instead of blocking on a head that does not include
// it.
func TestRestoredStagedWorkBehindAdvancedBaseResyncs(t *testing.T) {
	f := newBrokerFixtureWithWorkRef(t, true)
	engine, _ := stageEngine(t, f)
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "b1", "c.txt", "work\n", engine)
	integration, err := engine.Integrate(context.Background(), f.request("b1", tip, bundle))
	if err != nil {
		t.Fatalf("integrate: %v", err)
	}
	if _, err := engine.StageUnpublishedWork(context.Background()); err != nil {
		t.Fatalf("stage: %v", err)
	}
	seed := t.TempDir()
	gitCmd(t, seed, "init", "--quiet", "--initial-branch=main")
	gitCmd(t, seed, "config", "gc.auto", "0")
	gitCmd(t, seed, "fetch", "--quiet", "--", f.basePath, "+refs/heads/main:refs/remotes/up")
	gitCmd(t, seed, "reset", "--quiet", "--hard", "refs/remotes/up")
	writeFile(t, filepath.Join(seed, "base-advance.txt"), "new base work\n")
	gitCmd(t, seed, "add", "-A")
	gitCommit(t, seed, "base advance")
	gitCmd(t, seed, "push", "--quiet", "--", f.basePath, "refs/heads/main:refs/heads/main")

	rebuilt := f.rebuiltBroker()
	dir := filepath.Join(t.TempDir(), "integration")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("integration tree directory: %v", err)
	}
	gitCmd(t, dir, "init", "--quiet", "--initial-branch", "integration")
	gitCmd(t, dir, "config", "gc.auto", "0")
	gitCmd(t, dir, "config", "gc.autoDetach", "false")
	fresh, err := NewPublicationEngine(rebuilt, NewIntegrator(dir, nil))
	if err != nil {
		t.Fatal(err)
	}
	if snap, err := fresh.PrepareSnapshot(context.Background()); err != nil {
		t.Fatalf("seed rebuilt engine: %v", err)
	} else if snap.Tip != integration.Commit {
		t.Fatalf("seed snapshot tip = %q, want the restored staged head %q", snap.Tip, integration.Commit)
	}
	publication, err := fresh.Publish(context.Background())
	if err != nil {
		t.Fatalf("publish restored staged work behind advanced base: %v", err)
	}
	remote, _, err := f.remoteWorkTip()
	if err != nil || remote != publication.OID {
		t.Fatalf("remote tip = %s (err %v), want the re-synced publication %s", remote, err, publication.OID)
	}
	liveBase := gitRev(t, f.basePath, "rev-parse", "refs/heads/main")
	parents := gitRev(t, f.workPath, "log", "--format=%P", "-1", remote)
	if !strings.Contains(parents, liveBase) || !strings.Contains(parents, integration.Commit) {
		t.Fatalf("published commit parents = %q, want live base %s and staged commit %s", parents, liveBase, integration.Commit)
	}
}

// TestStaleStagedWorkIgnoredOnSeed pins that a staged tip behind the live
// work tip (a cleanup that never deleted it, or a later publish) is ignored
// at seed instead of rewinding the integration tree.
func TestStaleStagedWorkIgnoredOnSeed(t *testing.T) {
	f := newBrokerFixtureWithWorkRef(t, true)
	engine, _ := stageEngine(t, f)
	tip := f.prepare(t, engine)
	first := f.workerBundle(tip, "b1", "a.txt", "one\n", engine)
	integration, err := engine.Integrate(context.Background(), f.request("b1", tip, first))
	if err != nil {
		t.Fatalf("integrate: %v", err)
	}
	if _, err := engine.StageUnpublishedWork(context.Background()); err != nil {
		t.Fatalf("stage: %v", err)
	}
	second := f.workerBundle(integration.Commit, "b2", "b.txt", "two\n", engine)
	integration2, err := engine.Integrate(context.Background(), f.request("b2", integration.Commit, second))
	if err != nil {
		t.Fatalf("integrate second: %v", err)
	}
	if _, err := engine.Publish(context.Background()); err != nil {
		t.Fatalf("publish: %v", err)
	}
	// Simulate a staging ref left behind at the earlier head: fetch the
	// live work tip (a descendant) and push the earlier head back onto
	// the staging ref, as a cleanup that never ran would leave it.
	stale := t.TempDir()
	gitCmd(t, stale, "init", "--quiet", "--initial-branch", "main")
	gitCmd(t, stale, "fetch", "--quiet", "--", f.workPath, "refs/heads/"+f.workRef+":refs/heads/work")
	gitCmd(t, stale, "push", "--quiet", "--", f.workPath, integration.Commit+":refs/heads/"+f.policy.StagedRef())
	fresh, err := NewPublicationEngine(f.client(), NewIntegrator(filepath.Join(t.TempDir(), "integration"), nil))
	if err != nil {
		t.Fatal(err)
	}
	snap, err := fresh.PrepareSnapshot(context.Background())
	if err != nil {
		t.Fatalf("seed fresh engine: %v", err)
	}
	if snap.Tip != integration2.Commit {
		t.Fatalf("seed snapshot tip = %q, want the live tip %q", snap.Tip, integration2.Commit)
	}
}

// TestIntegrationHeadEmptyBeforePrepare pins that an engine that was never
// prepared reports no integration head: the round has not prepared any work,
// so the fix-pr summary marker has nothing to bind to.
func TestIntegrationHeadEmptyBeforePrepare(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	head, err := engine.IntegrationHead(context.Background())
	if err != nil {
		t.Fatalf("integration head: %v", err)
	}
	if head != "" {
		t.Fatalf("an unprepared engine must report an empty integration head, got %q", head)
	}
}

// TestIntegrationHeadEmptyAtSeedTip pins that a prepared engine whose
// integration tree is still at the seed tip reports no head: no new work was
// prepared this incarnation.
func TestIntegrationHeadEmptyAtSeedTip(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	f.prepare(t, engine)
	head, err := engine.IntegrationHead(context.Background())
	if err != nil {
		t.Fatalf("integration head: %v", err)
	}
	if head != "" {
		t.Fatalf("an engine at its seed tip must report an empty integration head, got %q", head)
	}
}

// TestIntegrationHeadReturnsIntegratedCommit pins that after a brief integrates,
// the engine reports the integration commit — the actual tree head, not a
// registration-ordered brief commit.
func TestIntegrationHeadReturnsIntegratedCommit(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "b1", "c.txt", "work\n", engine)
	integration, err := engine.Integrate(context.Background(), f.request("b1", tip, bundle))
	if err != nil {
		t.Fatalf("integrate: %v", err)
	}
	if !integration.Changed {
		t.Fatal("expected the integration to change the tree")
	}
	head, err := engine.IntegrationHead(context.Background())
	if err != nil {
		t.Fatalf("integration head: %v", err)
	}
	if head != integration.Commit {
		t.Fatalf("integration head %q does not match the integrated commit %q", head, integration.Commit)
	}
}

// TestIntegrationHeadTracksLatestIntegration pins that when two briefs
// integrate in sequence, the head tracks the most recent integration commit,
// regardless of registration order.
func TestIntegrationHeadTracksLatestIntegration(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	bundle1 := f.workerBundle(tip, "b1", "c.txt", "first\n", engine)
	integration1, err := engine.Integrate(context.Background(), f.request("b1", tip, bundle1))
	if err != nil {
		t.Fatalf("integrate b1: %v", err)
	}
	if !integration1.Changed {
		t.Fatal("expected the first integration to change the tree")
	}
	bundle2 := f.workerBundle(integration1.Commit, "b2", "d.txt", "second\n", engine)
	integration2, err := engine.Integrate(context.Background(), f.request("b2", integration1.Commit, bundle2))
	if err != nil {
		t.Fatalf("integrate b2: %v", err)
	}
	if !integration2.Changed {
		t.Fatal("expected the second integration to change the tree")
	}
	head, err := engine.IntegrationHead(context.Background())
	if err != nil {
		t.Fatalf("integration head: %v", err)
	}
	if head != integration2.Commit {
		t.Fatalf("integration head %q does not match the latest integrated commit %q", head, integration2.Commit)
	}
}

// summaryGatePublisher is a coordinator finish-flow double that implements
// the optional PublishableWorkChecker and PullRequestCommenter seams with
// call counters, so a test can prove the fix-pr summary is suppressed (or
// posted) exactly according to the publishable-work verdict. order records
// the seam calls in the order they arrived.
type summaryGatePublisher struct {
	mu               sync.Mutex
	hasWork          bool
	alreadyPublished bool
	comments         int
	commentedBody    string
	commentErr       error
	publishes        int
	publishErr       error
	order            []string
}

func (p *summaryGatePublisher) Integrate(context.Context, IntegrationRequest) (Integration, error) {
	return Integration{}, errors.New("not used in the summary-gate test")
}

func (p *summaryGatePublisher) Publish(context.Context) (Publication, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.publishes++
	p.order = append(p.order, "publish")
	if p.publishErr != nil {
		return Publication{}, p.publishErr
	}
	return Publication{OID: "remote-1", AlreadyPublished: p.alreadyPublished}, nil
}

func (p *summaryGatePublisher) HasPublishableWork(context.Context) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.hasWork, nil
}

func (p *summaryGatePublisher) CommentPullRequest(_ context.Context, body string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.comments++
	p.commentedBody = body
	p.order = append(p.order, "comment")
	return p.commentErr
}

// TestFinishSuppressesFixPRSummaryWithoutPublishableWork pins the review
// finding's fix: a fix-pr run that declares changes with no publishable work
// behind it posts no summary, and the run still reaches Publish (which
// refuses with ErrNothingToPublish). The comment seam is never called.
func TestFinishSuppressesFixPRSummaryWithoutPublishableWork(t *testing.T) {
	publisher := &summaryGatePublisher{hasWork: false, publishErr: ErrNothingToPublish}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"

	result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "", "done", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultWorkloadFailed {
		t.Fatalf("result = %+v, want a workload failure for a declared changes outcome with no work", result)
	}
	if publisher.comments != 0 {
		t.Fatalf("comment posts = %d, want none: a no-change attempt posts no summary", publisher.comments)
	}
	if publisher.publishes != 1 {
		t.Fatalf("publishes = %d, want the publish path still reached", publisher.publishes)
	}
}

// TestFinishPostsFixPRSummaryWithPublishableWork pins the complement: a fix-pr
// run whose declared changes outcome has publishable work behind it posts the
// follow-up summary through the comment seam before the publication, and the
// summary carries the content the model declared.
func TestFinishPostsFixPRSummaryWithPublishableWork(t *testing.T) {
	publisher := &summaryGatePublisher{hasWork: true}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"

	result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "addressed the stale import", "done", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultPublished {
		t.Fatalf("result = %+v, want a published changes ending", result)
	}
	if publisher.comments != 1 {
		t.Fatalf("comment posts = %d, want exactly one follow-up summary", publisher.comments)
	}
	if !strings.Contains(publisher.commentedBody, "fix-pr-summary") {
		t.Fatalf("commented body = %q, want the round's follow-up summary marker", publisher.commentedBody)
	}
	if !strings.Contains(publisher.commentedBody, "addressed the stale import") {
		t.Fatalf("commented body = %q, want the round's declared summary", publisher.commentedBody)
	}
	if !reflect.DeepEqual(publisher.order, []string{"comment", "publish"}) {
		t.Fatalf("seam order = %q, want the summary before the publish", publisher.order)
	}
}

// TestFinishWithholdsThePublicationWhenTheSummaryCannotPost pins the failure
// side: a summary that cannot post ends the run classified and withholds the
// publication, rather than pushing a head whose round summary is missing.
func TestFinishWithholdsThePublicationWhenTheSummaryCannotPost(t *testing.T) {
	publisher := &summaryGatePublisher{hasWork: true, commentErr: errors.New("forge unavailable")}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"

	result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "addressed the stale import", "done", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultInfrastructureFailed {
		t.Fatalf("result = %+v, want an infrastructure failure for a summary that could not post", result)
	}
	if publisher.publishes != 0 {
		t.Fatalf("publishes = %d, want none: the publish is withheld when the summary cannot post", publisher.publishes)
	}
}

// TestFinishRefusesAChangesDeclarationWithoutAUsableSummary pins the
// defense-in-depth half of the summary contract: parseOutcome requires a
// usable round summary on a fix-pr changes declaration, so one that reaches
// publication without it is a wiring bug — the run ends classified and the
// publish is withheld, never a first push without the round's summary.
func TestFinishRefusesAChangesDeclarationWithoutAUsableSummary(t *testing.T) {
	publisher := &summaryGatePublisher{hasWork: true}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"

	result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "", "done", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultInfrastructureFailed {
		t.Fatalf("result = %+v, want an infrastructure failure for an unusable round summary", result)
	}
	if publisher.publishes != 0 {
		t.Fatalf("publishes = %d, want none: the publish is withheld without the summary", publisher.publishes)
	}
	if publisher.comments != 0 {
		t.Fatalf("comments = %d, want none: no summary is fabricated", publisher.comments)
	}
}

// TestFixPRPreservationWithoutTheWorkCheckerSeam pins the optional seam's
// absence: a publisher that cannot report its local work keeps the world-only
// ending — the declared outcome and its reason stand untouched, the note
// helper returns empty, and nothing publishes.
func TestFixPRPreservationWithoutTheWorkCheckerSeam(t *testing.T) {
	publisher := &mockPublisher{}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR

	result := coordinator.finish(context.Background(), inv, executor.OutcomeNeedsDecision, "", "which base?", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultNeedsHuman {
		t.Fatalf("result = %+v, want the declared needs-human ending", result)
	}
	if publisher.count() != 0 {
		t.Fatalf("publishes = %d, want none: a publisher without the seam cannot report local work", publisher.count())
	}
	if result.Reason != "which base?" {
		t.Fatalf("reason = %q, want the declared message untouched: without the seam the note is empty", result.Reason)
	}
}

// TestSetRunModeRecordsTheRunMode pins the Run-start wiring: the run's mode
// is recorded on the coordinator, so the delegation path shapes the round's
// publication cadence by it and a coordinator reused across runs never
// carries an earlier run's mode.
func TestSetRunModeRecordsTheRunMode(t *testing.T) {
	coordinator := coordinatorWithFinishSeams(t, &summaryGatePublisher{}, &recordingStatusTransport{})
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR

	coordinator.setRunMode(inv)
	if coordinator.mode != courierv1alpha1.ModeFixPR {
		t.Fatalf("mode = %q, want the run's fix-pr mode", coordinator.mode)
	}

	inv.Mode = courierv1alpha1.ModeResolveIssue
	coordinator.setRunMode(inv)
	if coordinator.mode != courierv1alpha1.ModeResolveIssue {
		t.Fatalf("mode = %q, want the mode of the current run", coordinator.mode)
	}
}
