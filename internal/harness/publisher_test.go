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
	"github.com/misospace/courier/internal/protocol"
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

	// landAsUnverifiable makes CommentPullRequest record the landed comment
	// with an empty author: the forge stored the write but cannot attribute
	// it, the uncertain-delivery case the marker reconciliation withholds on
	// instead of claiming a receipt or posting a duplicate.
	landAsUnverifiable bool

	// authenticatedPublisher is the login the double's credential publishes
	// as: ListComments answers that author's comments and any comment whose
	// author cannot be verified, mirroring the broker adapter's provenance
	// filter. Empty leaves provenance unverifiable, and the listing fails.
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
	return broker.RepositoryState{}, errors.New("unknown ref")
}

func (o *remoteObserver) liveWorkTip() (string, bool, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.tip(o.workPath, o.workRef)
}

// pullRequests, pullRequest, and createPullRequest give the fixture a
// world-truthful pull-request surface: the created record carries the base
// identities read at create time, the head identity is read live on every
// call (the forge moves the PR head with its branch), and creates are
// counted so adoption can be told apart from a second write.
func (o *remoteObserver) PullRequest(_ context.Context, number int) (broker.PullRequestState, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.createdPR == nil || o.createdPR.Number != number {
		return broker.PullRequestState{}, errors.New("unknown pull request")
	}
	pr := *o.createdPR
	// The forge moves the pull request's head with its head branch: a push to
	// the work ref lands as the pull request's new head, so the double reports
	// the live work tip as the PR head the way the real forge does. A head
	// that moved off an admitted or confirmed run tip still settles as a
	// denial — the reporting follows the world, the policy judges it.
	if oid, exists, err := o.tip(o.workPath, o.workRef); err == nil && exists {
		pr.HeadOID = oid
	}
	return pr, nil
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
// failure when commentErr is set. The write lands in listComments — under the
// double's publisher login, or unattributed when landAsUnverifiable is set —
// whether or not the post fails, so a lost-response test can reconcile the
// marker against the listing.
func (o *remoteObserver) CommentPullRequest(_ context.Context, number int, body string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.comments++
	o.commentedNumber, o.commentedBody = number, body
	author := o.authenticatedPublisher
	if o.landAsUnverifiable {
		author = ""
	}
	o.listComments = append(o.listComments, forge.Comment{Author: author, Body: body})
	return o.commentErr
}

// ListComments answers the comments a marker reconciliation can act on,
// mirroring the broker adapter's provenance filter: the authenticated
// publisher's own comments and any comment whose author cannot be verified.
// A comment with a verified foreign author never reaches reconciliation, and
// a listing whose publisher identity cannot be vouched for fails closed
// rather than answer.
func (o *remoteObserver) ListComments(_ context.Context, _ int) ([]forge.Comment, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.authenticatedPublisher == "" {
		return nil, unverifiablePublisherError{}
	}
	comments := make([]forge.Comment, 0, len(o.listComments))
	for _, comment := range o.listComments {
		if strings.TrimSpace(comment.Author) == "" || strings.EqualFold(comment.Author, o.authenticatedPublisher) {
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

// A base advance during a pinned publication is refused, not recovered: the
// re-sync would merge the moved base into the integration tree and push the
// resulting head — a tree the round never validated or summarized — so the
// round ends without pushing and a new finish attempt re-validates and
// re-summarizes the tree it publishes.
func TestPublicationPinnedPublishRefusesABaseAdvance(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "b1", "c.txt", "work\n", engine)
	first, err := engine.Integrate(context.Background(), f.request("b1", tip, bundle))
	if err != nil {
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

	// New work integrates from the stale base; the pinned publication of it
	// meets the advanced base.
	snapshot, err := engine.PrepareSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	bundle2 := briefBundleFromSnapshot(t, snapshot.Data, "b2", "d.txt", "more\n")
	second, err := engine.Integrate(context.Background(), f.request("b2", snapshot.Tip, bundle2))
	if err != nil {
		t.Fatal(err)
	}
	pinned, err := engine.IntegrationHead(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if pinned != second.Commit {
		t.Fatalf("pinned tip = %s, want the integration commit %s", pinned, second.Commit)
	}
	_, err = engine.PublishPinned(context.Background(), pinned)
	var blocked *PublicationBlockedError
	if !errors.As(err, &blocked) {
		t.Fatalf("error = %v, want a PublicationBlockedError", err)
	}
	// The merged head never reached the broker: the remote still holds the
	// last confirmed publication, not a merge of the advanced base.
	remote, _, err := f.remoteWorkTip()
	if err != nil || remote != first.Commit {
		t.Fatalf("remote work tip = %q (err %v), want the unchanged %s", remote, err, first.Commit)
	}
	// The tree head is unchanged: no re-sync merge commit was created.
	head, err := engine.tree.Head(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if head != second.Commit {
		t.Fatalf("tree head = %s, want the unchanged integration commit %s", head, second.Commit)
	}
}

// A pinned publication with no base advance publishes exactly the pinned
// head: the pin is the tree's own head, so the round's validated tip is the
// tip the broker confirms.
func TestPublicationPinnedPublishPublishesThePinnedHead(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "b1", "c.txt", "work\n", engine)
	integration, err := engine.Integrate(context.Background(), f.request("b1", tip, bundle))
	if err != nil {
		t.Fatal(err)
	}
	pinned, err := engine.IntegrationHead(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	publication, err := engine.PublishPinned(context.Background(), pinned)
	if err != nil {
		t.Fatalf("pinned publish: %v", err)
	}
	if publication.AlreadyPublished || publication.OID != pinned || pinned != integration.Commit {
		t.Fatalf("publication = %+v, want the pinned head %s", publication, pinned)
	}
	remote, _, err := f.remoteWorkTip()
	if err != nil || remote != pinned {
		t.Fatalf("remote work tip = %q (err %v), want the pinned head %s", remote, err, pinned)
	}
}

// A stale pin is an internal inconsistency, refused as a plain error before
// anything pushes: the tree moved on since the pin was taken, so the pin
// names a head the publication must not publish.
func TestPublicationPinnedPublishRefusesAStalePin(t *testing.T) {
	f := newBrokerFixture(t)
	engine := f.engineFor()
	tip := f.prepare(t, engine)
	bundle := f.workerBundle(tip, "b1", "c.txt", "work\n", engine)
	if _, err := engine.Integrate(context.Background(), f.request("b1", tip, bundle)); err != nil {
		t.Fatal(err)
	}
	stale, err := engine.IntegrationHead(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// The tree moves on after the pin was taken.
	snapshot, err := engine.PrepareSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	bundle2 := briefBundleFromSnapshot(t, snapshot.Data, "b2", "d.txt", "more\n")
	if _, err := engine.Integrate(context.Background(), f.request("b2", snapshot.Tip, bundle2)); err != nil {
		t.Fatal(err)
	}
	_, err = engine.PublishPinned(context.Background(), stale)
	if err == nil {
		t.Fatal("a stale pin must be refused")
	}
	var blocked *PublicationBlockedError
	if errors.As(err, &blocked) {
		t.Fatalf("error = %v, want a plain internal-inconsistency error, not a blocked world", err)
	}
	if _, exists, _ := f.remoteWorkTip(); exists {
		t.Fatal("nothing may be pushed when the pin is stale")
	}
	// An empty or malformed pin is refused before the tree is read.
	if _, err := engine.PublishPinned(context.Background(), ""); err == nil {
		t.Fatal("an empty pin must be refused")
	}
	if _, err := engine.PublishPinned(context.Background(), "not-an-oid"); err == nil {
		t.Fatal("a malformed pin must be refused")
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

// TestFixPRCommentMarkerRequiresPublisherProvenance pins the provenance the
// marker dedup settles on: a marker comment suppresses this round's summary
// only when the forge attributes it to the authenticated publisher. A marker
// line posted by anyone else never reaches reconciliation, so the post goes
// through instead of being silenced by a stranger's comment; a marker line
// the listing cannot attribute settles nothing, so the post is withheld
// rather than risked as a duplicate.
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

	t.Run("a marker from an unverifiable author withholds the post", func(t *testing.T) {
		f := newFixPRBrokerFixture(t)
		engine := f.engineFor()
		f.observer.listComments = append(f.observer.listComments, forge.Comment{Author: "", Body: body})
		err := engine.CommentPullRequest(context.Background(), body)
		var blocked *PublicationBlockedError
		if !errors.As(err, &blocked) {
			t.Fatalf("comment over an unverifiable marker match = %v, want a withheld post", err)
		}
		if f.observer.comments != 0 {
			t.Fatalf("forge comments = %d, want none: an unverifiable marker match may be this run's own earlier post, so a second post must not be risked", f.observer.comments)
		}
	})

	t.Run("a receipt wins over an unverifiable match in the same listing", func(t *testing.T) {
		f := newFixPRBrokerFixture(t)
		engine := f.engineFor()
		f.observer.listComments = append(f.observer.listComments,
			forge.Comment{Author: "", Body: body},
			forge.Comment{Author: f.observer.authenticatedPublisher, Body: body},
		)
		if err := engine.CommentPullRequest(context.Background(), body); err != nil {
			t.Fatalf("comment: %v", err)
		}
		if f.observer.comments != 0 {
			t.Fatalf("forge comments = %d, want the publisher's own receipt to suppress the post whatever else the listing carries", f.observer.comments)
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

// TestFixPRCommentWithholdsWhenTheLandedCommentIsUnverifiable pins the
// uncertain-delivery ending of the ambiguous-failure reconciliation: the post
// fails at the transport, and the re-list finds the round marker on a comment
// the listing cannot attribute. Delivery stays uncertain — the run gets a
// classified withheld ending instead of a phantom success, and no second post
// is risked against the comment that may already be this run's own.
func TestFixPRCommentWithholdsWhenTheLandedCommentIsUnverifiable(t *testing.T) {
	f := newFixPRBrokerFixture(t)
	f.observer.commentErr = lostResponseCommentError{}
	f.observer.landAsUnverifiable = true
	engine := f.engineFor()
	body := "<!-- courier-notice:fix-pr-summary:run-1 -->\n\nsummary"
	err := engine.CommentPullRequest(context.Background(), body)
	var blocked *PublicationBlockedError
	if !errors.As(err, &blocked) {
		t.Fatalf("comment over an unverifiable landed marker = %v, want a withheld post", err)
	}
	if f.observer.comments != 1 {
		t.Fatalf("forge comments = %d, want exactly the one uncertain post", f.observer.comments)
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

// TestSummaryTipBindingReadsTheBodyBinding pins the binding line's parse:
// the exact OID on the body's binding line, and empty when the body carries
// no binding or an unusable one — a binding is a single token, so prose
// after the OID never becomes part of it.
func TestSummaryTipBindingReadsTheBodyBinding(t *testing.T) {
	marker := fixPRSummaryMarker("run-1", "abc123def456")
	body := marker + "\n\nRound start head: abc123def456\n\n" + summaryTipBindingPrefix + "2222222222222222222222222222222222222222\n\nFindings addressed:\n"
	if got := summaryTipBinding(body); got != "2222222222222222222222222222222222222222" {
		t.Fatalf("binding = %q, want the body's exact OID", got)
	}
	if got := summaryTipBinding(marker + "\n\nsummary"); got != "" {
		t.Fatalf("binding = %q, want empty for a body without a binding line", got)
	}
	if got := summaryTipBinding(summaryTipBindingPrefix + "two tokens"); got != "" {
		t.Fatalf("binding = %q, want empty for a malformed binding line", got)
	}
}

// TestFixPRCommentBindsTheReceiptToThePublishedTree pins the receipt's tree
// binding: the publisher's own summary for a different integration tree is
// not a receipt for this publication, so a round that redid its work after a
// lost pod posts the summary describing the tree it is about to publish
// instead of being silenced by the stale description. A summary that binds
// the tree about to publish is still deduplicated, so a lost response never
// duplicates it.
func TestFixPRCommentBindsTheReceiptToThePublishedTree(t *testing.T) {
	f := newFixPRBrokerFixture(t)
	marker := fixPRSummaryMarker("run-1", "abc123def456")

	// The first incarnation integrated a tree and posted its summary; its
	// publication never landed.
	engine1 := f.engineFor()
	seedTip1 := f.prepare(t, engine1)
	bundle1 := f.workerBundle(seedTip1, "b1", "c.txt", "first tree\n", engine1)
	int1, err := engine1.Integrate(context.Background(), f.request("b1", seedTip1, bundle1))
	if err != nil {
		t.Fatalf("integrate first tree: %v", err)
	}
	body1 := marker + "\n\n" + summaryTipBindingPrefix + int1.Commit
	if err := engine1.CommentPullRequest(context.Background(), body1); err != nil {
		t.Fatalf("first comment: %v", err)
	}

	// The restarted incarnation redid the work as a different tree: the
	// stale summary is not a receipt, so this round's own summary posts.
	engine2 := f.engineFor()
	seedTip2 := f.prepare(t, engine2)
	bundle2 := f.workerBundle(seedTip2, "b1", "c.txt", "redone tree\n", engine2)
	int2, err := engine2.Integrate(context.Background(), f.request("b1", seedTip2, bundle2))
	if err != nil {
		t.Fatalf("integrate redone tree: %v", err)
	}
	body2 := marker + "\n\n" + summaryTipBindingPrefix + int2.Commit
	if err := engine2.CommentPullRequest(context.Background(), body2); err != nil {
		t.Fatalf("second comment: %v", err)
	}
	if f.observer.comments != 2 {
		t.Fatalf("forge comments = %d, want the redone round's own summary beside the stale one: a receipt for a different tree must not suppress it", f.observer.comments)
	}
	if f.observer.commentedBody != body2 {
		t.Fatalf("landed body = %q, want the redone round's summary", f.observer.commentedBody)
	}

	// The same tree's summary is still deduplicated: a retry of this round's
	// own post reads its binding back and posts nothing.
	if err := engine2.CommentPullRequest(context.Background(), body2); err != nil {
		t.Fatalf("repeat comment: %v", err)
	}
	if f.observer.comments != 2 {
		t.Fatalf("forge comments = %d, want the same-tree summary deduplicated", f.observer.comments)
	}
}

// TestFixPRCommentRefusesABodyThatBindsAnotherTree pins the post-time binding
// check: a summary that describes a tree other than the one this round would
// publish is an internal inconsistency, refused before any forge write, so
// the pull request never carries a receipt for a tree it does not receive.
func TestFixPRCommentRefusesABodyThatBindsAnotherTree(t *testing.T) {
	f := newFixPRBrokerFixture(t)
	engine := f.engineFor()
	seedTip := f.prepare(t, engine)
	bundle := f.workerBundle(seedTip, "b1", "c.txt", "work\n", engine)
	if _, err := engine.Integrate(context.Background(), f.request("b1", seedTip, bundle)); err != nil {
		t.Fatalf("integrate: %v", err)
	}
	body := fixPRSummaryMarker("run-1", "abc123def456") + "\n\n" + summaryTipBindingPrefix + seedTip
	err := engine.CommentPullRequest(context.Background(), body)
	if err == nil {
		t.Fatal("a summary binding the seed tip instead of the published tree must refuse to post")
	}
	if f.observer.comments != 0 {
		t.Fatalf("forge comments = %d, want none: a mismatched binding refuses before the forge write", f.observer.comments)
	}
}

// TestFixPRRestartReopensTheRedoneRoundUnderItsOwnSummary pins the recovery
// the maintainer's decision requires across a summary post followed by pod
// loss: the lost round claims nothing complete, the restarted incarnation
// reopens the work from the world, revalidates the redone tree, and publishes
// it under its own summary — never under the stale receipt the lost round
// left on the pull request, and never without validation of the tree it
// pushes.
func TestFixPRRestartReopensTheRedoneRoundUnderItsOwnSummary(t *testing.T) {
	f := newFixPRBrokerFixture(t)
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"

	// Incarnation one: the round integrates its tree, posts its summary, and
	// the pod is lost before its publication lands. Nothing is pushed, so
	// the world keeps the anchor and no checkpoint ever records the round.
	engine1 := f.engineFor()
	seedTip1 := f.prepare(t, engine1)
	bundle1 := f.workerBundle(seedTip1, "b1", "c.txt", "first tree\n", engine1)
	int1, err := engine1.Integrate(context.Background(), f.request("b1", seedTip1, bundle1))
	if err != nil {
		t.Fatalf("integrate first tree: %v", err)
	}
	coord1 := coordinatorWithFinishSeams(t, engine1, &recordingStatusTransport{})
	if _, err := coord1.Briefs().Register(Brief{ID: "b1", Role: "coder", Objective: "Repair the parser", SuccessCheck: "tests pass"}); err != nil {
		t.Fatal(err)
	}
	coord1.Briefs().RecordResult("b1", BriefResult{BriefID: "b1", Summary: "Repaired the parser", Commit: int1.Commit})
	recordCheck(coord1, "check-1", int1.Commit, protocol.ResultCompleted, 0)
	body1, err := coord1.fixPRSummaryBody(context.Background(), fixPRRoundOf(inv))
	if err != nil {
		t.Fatalf("first incarnation's summary body: %v", err)
	}
	if err := engine1.CommentPullRequest(context.Background(), body1); err != nil {
		t.Fatalf("first incarnation's summary: %v", err)
	}

	// Incarnation two: a fresh tree from the world, the reopened work, its
	// own validation, and the round's finish.
	engine2 := f.engineFor()
	seedTip2 := f.prepare(t, engine2)
	bundle2 := f.workerBundle(seedTip2, "b1", "c.txt", "redone tree\n", engine2)
	int2, err := engine2.Integrate(context.Background(), f.request("b1", seedTip2, bundle2))
	if err != nil {
		t.Fatalf("integrate redone tree: %v", err)
	}
	coord2 := coordinatorWithFinishSeams(t, engine2, &recordingStatusTransport{})
	coord2.setFixPRRound(inv)
	if _, err := coord2.Briefs().Register(Brief{ID: "b1", Role: "coder", Objective: "Repair the parser", SuccessCheck: "tests pass"}); err != nil {
		t.Fatal(err)
	}
	coord2.Briefs().RecordResult("b1", BriefResult{BriefID: "b1", Summary: "Repaired the parser", Commit: int2.Commit})
	recordCheck(coord2, "check-2", int2.Commit, protocol.ResultCompleted, 0)

	result := coord2.finish(context.Background(), inv, executor.OutcomeChanges, "done", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultPublished {
		t.Fatalf("result = %+v, want the redone round published under its own summary", result)
	}
	if result.PublishedHead != int2.Commit {
		t.Fatalf("published head = %q, want the redone tree %q", result.PublishedHead, int2.Commit)
	}
	if f.observer.comments != 2 {
		t.Fatalf("forge comments = %d, want the redone round's own summary beside the stale one", f.observer.comments)
	}
	if !strings.Contains(f.observer.commentedBody, summaryTipBindingPrefix+int2.Commit) {
		t.Fatalf("landed body = %q, want the redone round's summary to bind its own tree", f.observer.commentedBody)
	}
	if strings.Contains(f.observer.commentedBody, int1.Commit) {
		t.Fatalf("landed body = %q, want no claim about the lost tree", f.observer.commentedBody)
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

// summaryGatePublisher is a coordinator finish-flow double that implements
// the optional PublishableWorkChecker and PullRequestCommenter seams with
// call counters, so a test can prove the fix-pr summary is suppressed (or
// posted) exactly according to the publishable-work verdict. order records
// the seam calls in the order they arrived. Integrate reports the
// integration commit and publishes nothing: publication is the round's own
// act. The comment seam reconciles a repeated round marker the way the
// broker's comment route does: a marker already on the pull request adds no
// comment.
type summaryGatePublisher struct {
	mu            sync.Mutex
	hasWork       bool
	hasWorkErr    error
	comments      int
	commentPosts  int
	commentedBody string
	commentErr    error
	publishes     int
	publishErr    error
	pinned        []string
	order         []string
	integrations  int
	landed        []string

	// onPublish runs inside Publish at the instant the publication lands,
	// the way a reviewer that answers the pushed head would: a test can read
	// the double's state at that moment and pin what the round left on the
	// pull request before its head moved.
	onPublish func(p *summaryGatePublisher)
}

func (p *summaryGatePublisher) Integrate(_ context.Context, _ IntegrationRequest) (Integration, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.integrations++
	p.order = append(p.order, "integrate")
	return Integration{Commit: fmt.Sprintf("commit-%d", p.integrations), Changed: true}, nil
}

func (p *summaryGatePublisher) Publish(context.Context) (Publication, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.publishLocked()
}

// PublishPinned implements the PublicationHeadPinner seam the way the real
// engine does: the round publishes the exact tip it validated, recorded in
// pinned, and the publish itself is indistinguishable from a plain one.
func (p *summaryGatePublisher) PublishPinned(_ context.Context, head string) (Publication, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pinned = append(p.pinned, head)
	return p.publishLocked()
}

func (p *summaryGatePublisher) publishLocked() (Publication, error) {
	p.publishes++
	p.order = append(p.order, "publish")
	if p.onPublish != nil {
		p.onPublish(p)
	}
	if p.publishErr != nil {
		return Publication{}, p.publishErr
	}
	return Publication{OID: "remote-1"}, nil
}

func (p *summaryGatePublisher) HasPublishableWork(context.Context) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.hasWork, p.hasWorkErr
}

func (p *summaryGatePublisher) CommentPullRequest(_ context.Context, body string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.commentPosts++
	p.order = append(p.order, "comment")
	if p.commentErr != nil {
		return p.commentErr
	}
	marker := commentMarker(body)
	for _, landed := range p.landed {
		if commentMarker(landed) == marker {
			return nil
		}
	}
	p.landed = append(p.landed, body)
	p.comments++
	p.commentedBody = body
	return nil
}

// unpinnablePublisher is a coordinator finish-flow double with the summary
// seams but no pinned-publication seam, the shape that must fail closed
// once a fix-pr round has an observed integration tip to publish. It is a
// standalone double rather than an embedding of summaryGatePublisher,
// whose PublishPinned would satisfy the seam it must lack.
type unpinnablePublisher struct {
	mu           sync.Mutex
	commentPosts int
	publishes    int
}

func (p *unpinnablePublisher) Integrate(_ context.Context, _ IntegrationRequest) (Integration, error) {
	return Integration{}, errors.New("not used in this test")
}

func (p *unpinnablePublisher) Publish(context.Context) (Publication, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.publishes++
	return Publication{OID: "remote-1"}, nil
}

func (p *unpinnablePublisher) HasPublishableWork(context.Context) (bool, error) { return true, nil }

func (p *unpinnablePublisher) CommentPullRequest(context.Context, string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.commentPosts++
	return nil
}

// TestFixPRFinishRefusesAnUnpinnablePublication pins the fail-closed
// boundary: a fix-pr round with a validated integration tip whose publisher
// cannot pin the publication ends as an infrastructure failure before any
// summary posts, rather than falling back to a plain publish that could
// re-sync an advanced base and push an unvalidated head.
func TestFixPRFinishRefusesAnUnpinnablePublication(t *testing.T) {
	publisher := &unpinnablePublisher{}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	inv := fixPRInvocation()
	if _, err := coordinator.Briefs().Register(Brief{ID: "b1", Role: "coder", Objective: "Repair the parser", SuccessCheck: "tests pass"}); err != nil {
		t.Fatal(err)
	}
	coordinator.Briefs().RecordResult("b1", BriefResult{BriefID: "b1", Summary: "Repaired the parser", Commit: "commit-1"})
	recordCheck(coordinator, "round-check", "commit-1", protocol.ResultCompleted, 0)

	result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "done", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultInfrastructureFailed {
		t.Fatalf("result = %+v, want an infrastructure failure for an unpinnable publication", result)
	}
	if publisher.commentPosts != 0 || publisher.publishes != 0 {
		t.Fatalf("comment posts = %d publishes = %d, want neither: an unpinnable round posts no summary and publishes nothing", publisher.commentPosts, publisher.publishes)
	}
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

	result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "done", nil, nil, nil)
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

// TestFinishPostsTheFixPRSummaryBeforeThePublication pins the round's
// order: the summary reaches the publisher before the round's single
// publication, so no push reaches the pull request before the summary that
// describes the round.
func TestFinishPostsTheFixPRSummaryBeforeThePublication(t *testing.T) {
	publisher := &summaryGatePublisher{hasWork: true}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"

	result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "done", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultPublished {
		t.Fatalf("result = %+v, want a published changes ending", result)
	}
	if publisher.comments != 1 {
		t.Fatalf("landed comments = %d, want exactly one follow-up summary", publisher.comments)
	}
	if publisher.publishes != 1 {
		t.Fatalf("publishes = %d, want the round published once", publisher.publishes)
	}
	if !reflect.DeepEqual(publisher.order, []string{"comment", "publish"}) {
		t.Fatalf("seam order = %q, want the summary before the publication", publisher.order)
	}
	if !strings.Contains(publisher.commentedBody, "fix-pr-summary") {
		t.Fatalf("commented body = %q, want the round's follow-up summary marker", publisher.commentedBody)
	}
}

// TestFixPRReviewOnPushReadsTheSummaryAlreadyPosted pins the native order at
// the instant of the push: a reviewer that answers the pushed head immediately
// reads exactly one round summary, with the round's marker as its first line,
// already on the pull request — the summary reached the forge before the
// round's single publication, so the reviewer never reads a head without the
// summary that describes it.
func TestFixPRReviewOnPushReadsTheSummaryAlreadyPosted(t *testing.T) {
	marker := fixPRSummaryMarker("run-1", "abc123def456")
	var commentsAtPush int
	var bodyAtPush string
	publisher := &summaryGatePublisher{hasWork: true}
	publisher.onPublish = func(p *summaryGatePublisher) {
		commentsAtPush, bodyAtPush = p.comments, p.commentedBody
	}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"

	result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "done", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultPublished {
		t.Fatalf("result = %+v, want a published changes ending", result)
	}
	if commentsAtPush != 1 {
		t.Fatalf("comments at push = %d, want exactly one: the reviewer answering the pushed head must find the round's summary already there", commentsAtPush)
	}
	if !strings.HasPrefix(bodyAtPush, marker) {
		t.Fatalf("body at push = %q, want the round's marker as its first line", bodyAtPush)
	}
}

// TestPublishIntegratedBriefPublishesWithoutPostingTheSummary pins the
// per-brief publish of every other mode: it carries no summary guard of its
// own, because a fix-pr round does not publish per brief at all.
func TestPublishIntegratedBriefPublishesWithoutPostingTheSummary(t *testing.T) {
	publisher := &summaryGatePublisher{hasWork: true}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})

	if err := coordinator.publishIntegratedBrief(context.Background()); err != nil {
		t.Fatalf("publish integrated brief: %v", err)
	}
	if publisher.commentPosts != 0 || publisher.publishes != 1 {
		t.Fatalf("comment posts = %d publishes = %d, want no comment and one publish", publisher.commentPosts, publisher.publishes)
	}
	if !reflect.DeepEqual(publisher.order, []string{"publish"}) {
		t.Fatalf("seam order = %q, want the publish alone", publisher.order)
	}
}

// TestSetFixPRRoundWiresTheRunIdentity pins the Run-start wiring: a fix-pr
// invocation stores the round's marker identity and starting head, and any
// other mode clears it, so a coordinator reused across runs never carries a
// stale round into a later summary. The mode travels beside it: a fix-pr
// round publishes once, after its summary, while every other mode keeps the
// per-brief publish.
func TestSetFixPRRoundWiresTheRunIdentity(t *testing.T) {
	coordinator := coordinatorWithFinishSeams(t, &summaryGatePublisher{}, &recordingStatusTransport{})
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"

	coordinator.setFixPRRound(inv)
	if !strings.Contains(coordinator.summaryRound.marker, "fix-pr-summary:run-1") {
		t.Fatalf("round marker = %q, want the round's marker naming the run", coordinator.summaryRound.marker)
	}
	if coordinator.summaryRound.head != "abc123def456" {
		t.Fatalf("round head = %q, want the head the round started from", coordinator.summaryRound.head)
	}
	if !coordinator.fixPRMode {
		t.Fatal("a fix-pr run must publish its round once, after the round's summary")
	}

	inv.Mode = courierv1alpha1.ModeResolveIssue
	coordinator.setFixPRRound(inv)
	if coordinator.summaryRound.marker != "" {
		t.Fatalf("round marker = %q, want it cleared outside fix-pr mode", coordinator.summaryRound.marker)
	}
	if coordinator.fixPRMode {
		t.Fatal("a run outside fix-pr mode must keep the per-brief publish")
	}
}

// recordCheck records one completed check outcome in the coordinator's
// registry, the way the check tool does after its dispatch returns. The tip
// is the integration tip the check ran against.
func recordCheck(coordinator *Coordinator, key, tip, status string, exitCode int) {
	entry, _ := coordinator.checks.claim(key, false)
	coordinator.checks.complete(entry, &checkReceipt{status: status, exitCode: exitCode, tip: tip})
}

// TestFixPRSummaryBodyNamesTheRoundEvidence pins the body's evidence: the
// head the round started from, the finding each brief addresses, the change
// the delegate prepared, and the local validation the round completed.
func TestFixPRSummaryBodyNamesTheRoundEvidence(t *testing.T) {
	coordinator := coordinatorWithFinishSeams(t, &summaryGatePublisher{}, &recordingStatusTransport{})
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"
	round := fixPRRoundOf(inv)

	if _, err := coordinator.Briefs().Register(Brief{ID: "b1", Role: "coder", Objective: "Repair the parser's nil map read", SuccessCheck: "tests pass"}); err != nil {
		t.Fatal(err)
	}
	coordinator.Briefs().RecordResult("b1", BriefResult{BriefID: "b1", Summary: "Repaired the parser's nil map read", Commit: "1111111111111111111111111111111111111111"})
	if _, err := coordinator.Briefs().Register(Brief{ID: "b2", Role: "coder", Objective: "Harden the parser's bounds check", SuccessCheck: "tests pass"}); err != nil {
		t.Fatal(err)
	}
	coordinator.Briefs().RecordResult("b2", BriefResult{BriefID: "b2", Summary: "Hardened the parser's nil map read", Commit: "2222222222222222222222222222222222222222"})
	recordCheck(coordinator, "check-1", "2222222222222222222222222222222222222222", protocol.ResultCompleted, 0)
	recordCheck(coordinator, "check-2", "2222222222222222222222222222222222222222", protocol.ResultFailed, 1)
	// A check that ran against an earlier integration tip validated that
	// earlier state, so it is not presented as validation of the fix.
	recordCheck(coordinator, "check-3", "1111111111111111111111111111111111111111", protocol.ResultCompleted, 0)

	body, err := coordinator.fixPRSummaryBody(context.Background(), round)
	if err != nil {
		t.Fatalf("summary body: %v", err)
	}
	first, _, _ := strings.Cut(body, "\n")
	if first != round.marker {
		t.Fatalf("first line = %q, want the round's marker %q", first, round.marker)
	}
	for _, want := range []string{
		"abc123def456",
		"Repair the parser's nil map read",
		"Repaired the parser's nil map read",
		"Harden the parser's bounds check",
		"Hardened the parser's nil map read",
		"Local validation completed:",
		"2 recorded checks ran against the integration snapshot at 2222222, 1 passed",
		summaryTipBindingPrefix + "2222222222222222222222222222222222222222",
		"This notice carries the round's marker; it claims nothing about a commit that does not exist yet, about the publication, about CI, or about a review result.",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("body = %q, want it to name %q", body, want)
		}
	}
	if strings.Contains(body, "3 recorded checks") {
		t.Fatalf("body = %q, want a check against an earlier tip left out", body)
	}
	if !strings.HasSuffix(body, "about a review result.") {
		t.Fatalf("body = %q, want the closing disclaimer as its last sentence", body)
	}
}

// TestFixPRSummaryBodyIsBounded pins the body's bounds: the model text is
// cut to the round's per-line budget, every brief keeps an entry, and the
// marker stays the exact first line.
func TestFixPRSummaryBodyIsBounded(t *testing.T) {
	coordinator := coordinatorWithFinishSeams(t, &summaryGatePublisher{}, &recordingStatusTransport{})
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"
	round := fixPRRoundOf(inv)

	long := strings.Repeat("x", 5000)
	const briefs = 12
	for i := 0; i < briefs; i++ {
		id := fmt.Sprintf("b%02d", i)
		if _, err := coordinator.Briefs().Register(Brief{ID: id, Role: "coder", Objective: long, SuccessCheck: "tests pass"}); err != nil {
			t.Fatal(err)
		}
		coordinator.Briefs().RecordResult(id, BriefResult{BriefID: id, Summary: long})
	}

	body, err := coordinator.fixPRSummaryBody(context.Background(), round)
	if err != nil {
		t.Fatalf("summary body: %v", err)
	}
	first, _, _ := strings.Cut(body, "\n")
	if first != round.marker {
		t.Fatalf("first line = %q, want the round's marker %q", first, round.marker)
	}
	if strings.Contains(first, "xxxx") {
		t.Fatalf("first line = %q, want no model text on the marker line", first)
	}
	budget := summaryEntryBudget(briefs)
	if budget != maxSummaryEntryBytes {
		t.Fatalf("per-line budget for %d briefs = %d, want the full %d-byte bound", briefs, budget, maxSummaryEntryBytes)
	}
	listed := 0
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "- ") {
			continue
		}
		if len(line) > budget {
			t.Fatalf("summary line = %d bytes, want at most the round's %d-byte budget", len(line), budget)
		}
		if strings.Contains(line, "(brief ") {
			listed++
		}
	}
	if listed != 2*briefs {
		t.Fatalf("named briefs = %d, want every one of the round's %d briefs in both lists", listed, briefs)
	}
	if strings.Contains(body, "were not listed") {
		t.Fatalf("body = %q, want no briefs left out of the summary", body)
	}
}

// TestFixPRSummaryNamesEveryBriefOfALargeRound pins the whole-round contract
// past any fixed count: a round with more briefs than the old cap still
// names every one of them, inside the shrunken per-line budget.
func TestFixPRSummaryNamesEveryBriefOfALargeRound(t *testing.T) {
	coordinator := coordinatorWithFinishSeams(t, &summaryGatePublisher{}, &recordingStatusTransport{})
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"
	round := fixPRRoundOf(inv)

	const briefs = 40
	long := strings.Repeat("y", 5000)
	for i := 0; i < briefs; i++ {
		id := fmt.Sprintf("b%02d", i)
		if _, err := coordinator.Briefs().Register(Brief{ID: id, Role: "coder", Objective: long, SuccessCheck: "tests pass"}); err != nil {
			t.Fatal(err)
		}
		coordinator.Briefs().RecordResult(id, BriefResult{BriefID: id, Summary: long})
	}

	body, err := coordinator.fixPRSummaryBody(context.Background(), round)
	if err != nil {
		t.Fatalf("summary body: %v", err)
	}
	budget := summaryEntryBudget(briefs)
	if budget >= maxSummaryEntryBytes {
		t.Fatalf("per-line budget for %d briefs = %d, want it shrunk below the full bound", briefs, budget)
	}
	listed := 0
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "- ") {
			continue
		}
		if len(line) > budget {
			t.Fatalf("summary line = %d bytes, want at most the round's %d-byte budget", len(line), budget)
		}
		if strings.Contains(line, "(brief ") {
			listed++
		}
	}
	if listed != 2*briefs {
		t.Fatalf("named briefs = %d, want every one of the round's %d briefs in both lists", listed, briefs)
	}
	for i := 0; i < briefs; i++ {
		if !strings.Contains(body, fmt.Sprintf("(brief b%02d)", i)) {
			t.Fatalf("body does not name brief b%02d", i)
		}
	}
	if strings.Contains(body, "were not listed") {
		t.Fatalf("body = %q, want no briefs left out of the summary", body)
	}
}

// headSeamPublisher stands in for a publication engine that reports its
// integration tree's actual head through the IntegrationHeadReader seam. The
// head it reports is the tree's integration order, which need not match the
// brief ledger's registration order — the case the summary binding and the
// final-tree gate must follow. A non-nil headErr makes the observation fail,
// the way an unreadable tree would.
type headSeamPublisher struct {
	summaryGatePublisher
	head    string
	headErr error
}

func (p *headSeamPublisher) IntegrationHead(context.Context) (string, error) {
	if p.headErr != nil {
		return "", p.headErr
	}
	return p.head, nil
}

// pinnedFinishPublisher stands in for a publication engine whose pinned
// publication meets a base advance: it records the pins it receives and
// answers the pinned publish with the engine's blocked world, so the test can
// prove the round ends classified without the plain publish ever running.
type pinnedFinishPublisher struct {
	headSeamPublisher
	pinnedErr error
	pinned    []string
}

func (p *pinnedFinishPublisher) PublishPinned(_ context.Context, head string) (Publication, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pinned = append(p.pinned, head)
	p.order = append(p.order, "publish-pinned")
	if p.pinnedErr != nil {
		return Publication{}, p.pinnedErr
	}
	return Publication{OID: head}, nil
}

// registerReorderedBriefs registers b1 then b2 in the ledger but leaves the
// tree's actual head at b1's commit — the shape the finding describes: briefs
// registered in one order, integrated in another, so the ledger's last commit
// (b2's) is behind the tree's head (b1's).
func registerReorderedBriefs(t *testing.T, coordinator *Coordinator, headCommit, ledgerCommit string) {
	t.Helper()
	if _, err := coordinator.Briefs().Register(Brief{ID: "b1", Role: "coder", Objective: "Repair the parser", SuccessCheck: "tests pass"}); err != nil {
		t.Fatal(err)
	}
	coordinator.Briefs().RecordResult("b1", BriefResult{BriefID: "b1", Summary: "Repaired the parser", Commit: headCommit})
	if _, err := coordinator.Briefs().Register(Brief{ID: "b2", Role: "coder", Objective: "Harden the parser", SuccessCheck: "tests pass"}); err != nil {
		t.Fatal(err)
	}
	coordinator.Briefs().RecordResult("b2", BriefResult{BriefID: "b2", Summary: "Hardened the parser", Commit: ledgerCommit})
}

func fixPRInvocation() executor.Invocation {
	inv := testInvocation()
	inv.Mode = courierv1alpha1.ModeFixPR
	inv.HeadSHA = "abc123def456"
	return inv
}

// TestFixPRSummaryBodyBindsTheIntegrationTreeHeadNotTheLedgerOrder pins the
// summary binding's source of truth: the body binds the integration tree's
// actual head, not the brief ledger's last recorded commit. When briefs
// register b1 then b2 but integrate b2 before b1, the tree ends at b1's
// commit; the binding names it, never the ledger's last commit.
func TestFixPRSummaryBodyBindsTheIntegrationTreeHeadNotTheLedgerOrder(t *testing.T) {
	headCommit, ledgerCommit := strings.Repeat("1", 40), strings.Repeat("2", 40)
	publisher := &headSeamPublisher{summaryGatePublisher: summaryGatePublisher{hasWork: true}, head: headCommit}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	registerReorderedBriefs(t, coordinator, headCommit, ledgerCommit)
	recordCheck(coordinator, "head-check", headCommit, protocol.ResultCompleted, 0)
	recordCheck(coordinator, "ledger-check", ledgerCommit, protocol.ResultFailed, 1)

	body, err := coordinator.fixPRSummaryBody(context.Background(), fixPRRoundOf(fixPRInvocation()))
	if err != nil {
		t.Fatalf("summary body: %v", err)
	}
	if !strings.Contains(body, summaryTipBindingPrefix+headCommit) {
		t.Fatalf("body = %q, want the binding to name the tree's actual head", body)
	}
	if strings.Contains(body, summaryTipBindingPrefix+ledgerCommit) {
		t.Fatalf("body = %q, want no binding to the ledger's last commit", body)
	}
	if !strings.Contains(body, "1 recorded check ran against the integration snapshot at 1111111, 1 passed") {
		t.Fatalf("body = %q, want the check count of the tree's actual head", body)
	}
}

// TestFixPRFinishGatesOnTheIntegrationTreeHeadNotTheLedger pins the gate's
// source of truth from the passing side: the final-tree gate checks the
// integration tree's actual head. A check that validated b1's commit — the
// tree's head, integrated last — validates the tree the round publishes, so
// the gate passes and the round publishes even though the ledger's last
// commit (b2's) carries no check.
func TestFixPRFinishGatesOnTheIntegrationTreeHeadNotTheLedger(t *testing.T) {
	headCommit := strings.Repeat("1", 40)
	publisher := &headSeamPublisher{summaryGatePublisher: summaryGatePublisher{hasWork: true}, head: headCommit}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	inv := fixPRInvocation()
	registerReorderedBriefs(t, coordinator, headCommit, strings.Repeat("2", 40))
	recordCheck(coordinator, "head-check", headCommit, protocol.ResultCompleted, 0)

	result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "done", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultPublished {
		t.Fatalf("result = %+v, want the round published: the tree's actual head is validated", result)
	}
	if publisher.publishes != 1 {
		t.Fatalf("publishes = %d, want the round published once", publisher.publishes)
	}
	if !strings.Contains(publisher.commentedBody, summaryTipBindingPrefix+headCommit) {
		t.Fatalf("commented body = %q, want the summary to bind the tree's actual head", publisher.commentedBody)
	}
}

// TestFixPRFinishRefusesWhenTheIntegrationTreeHeadIsUnvalidated pins the
// gate's refusal from the failing side, the finding's core: a check that
// validated the brief ledger's last recorded commit is not validation of the
// tree the round publishes when the tree's head is another brief's commit.
// The gate refuses to publish an unvalidated tree even though the ledger's
// last commit passed a check.
func TestFixPRFinishRefusesWhenTheIntegrationTreeHeadIsUnvalidated(t *testing.T) {
	ledgerCommit := strings.Repeat("2", 40)
	publisher := &headSeamPublisher{summaryGatePublisher: summaryGatePublisher{hasWork: true}, head: strings.Repeat("1", 40)}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	inv := fixPRInvocation()
	registerReorderedBriefs(t, coordinator, strings.Repeat("1", 40), ledgerCommit)
	recordCheck(coordinator, "ledger-check", ledgerCommit, protocol.ResultCompleted, 0)

	result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "done", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultWorkloadFailed {
		t.Fatalf("result = %+v, want a workload failure: the tree's actual head is unvalidated", result)
	}
	if publisher.commentPosts != 0 || publisher.publishes != 0 {
		t.Fatalf("comment posts = %d publishes = %d, want neither: an unvalidated tree posts no summary and publishes nothing", publisher.commentPosts, publisher.publishes)
	}
}

// TestFixPRFinishRefusesAnUnobservedIntegrationTree pins the head seam's
// error contract: when the integration tree's head cannot be observed, the
// gate refuses to bind or validate another tip in its place. The run ends
// classified for the operator to relaunch, never with a wrong-tree receipt.
func TestFixPRFinishRefusesAnUnobservedIntegrationTree(t *testing.T) {
	publisher := &headSeamPublisher{summaryGatePublisher: summaryGatePublisher{hasWork: true}, headErr: errors.New("integration tree unavailable")}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	inv := fixPRInvocation()
	registerReorderedBriefs(t, coordinator, strings.Repeat("1", 40), strings.Repeat("2", 40))
	recordCheck(coordinator, "ledger-check", strings.Repeat("2", 40), protocol.ResultCompleted, 0)

	result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "done", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultInfrastructureFailed {
		t.Fatalf("result = %+v, want an infrastructure failure for an unobserved tree", result)
	}
	if publisher.commentPosts != 0 || publisher.publishes != 0 {
		t.Fatalf("comment posts = %d publishes = %d, want neither: an unobserved tree posts no summary and publishes nothing", publisher.commentPosts, publisher.publishes)
	}
}

// TestFixPRFinishPinsPublicationToTheValidatedTip pins the finish path's
// pinned publication: the fix-pr round publishes through the publisher's
// pinned seam at the exact tip its gate validated and its summary binds, and
// a pinned publish that meets a base advance ends the round blocked-external
// — the merged head the re-sync would have pushed is never published.
func TestFixPRFinishPinsPublicationToTheValidatedTip(t *testing.T) {
	headCommit := strings.Repeat("1", 40)
	publisher := &pinnedFinishPublisher{
		headSeamPublisher: headSeamPublisher{
			summaryGatePublisher: summaryGatePublisher{hasWork: true},
			head:                 headCommit,
		},
		pinnedErr: &PublicationBlockedError{Reason: "the base advanced during a pinned publication"},
	}
	coordinator := coordinatorWithFinishSeams(t, publisher, &recordingStatusTransport{})
	inv := fixPRInvocation()
	registerReorderedBriefs(t, coordinator, headCommit, strings.Repeat("2", 40))
	recordCheck(coordinator, "head-check", headCommit, protocol.ResultCompleted, 0)

	result := coordinator.finish(context.Background(), inv, executor.OutcomeChanges, "done", nil, nil, nil)
	if result.Kind != courierv1alpha1.NativeResultBlockedExternal || result.Outcome != executor.OutcomeBlockedExternal {
		t.Fatalf("result = %+v, want a blocked-external ending: the merged head must never be published", result)
	}
	if len(publisher.pinned) != 1 || publisher.pinned[0] != headCommit {
		t.Fatalf("pinned tips = %q, want exactly the validated tip %s", publisher.pinned, headCommit)
	}
	if publisher.publishes != 0 {
		t.Fatalf("publishes = %d, want none: the pinned seam refuses, the plain publish never runs", publisher.publishes)
	}
}

// TestPublicationEngineIntegrationHeadTracksTheTree pins the seam's real
// implementation: it reports the integration tree's actual head — empty at the
// seeded tip, where there is no new work, and the integration commit once a
// brief is integrated beyond it.
func TestPublicationEngineIntegrationHeadTracksTheTree(t *testing.T) {
	f := newFixPRBrokerFixture(t)
	engine := f.engineFor()
	seedTip := f.prepare(t, engine)
	head, err := engine.IntegrationHead(context.Background())
	if err != nil {
		t.Fatalf("integration head at the seeded tip: %v", err)
	}
	if head != "" {
		t.Fatalf("integration head at the seeded tip = %q, want empty: no new work", head)
	}
	bundle := f.workerBundle(seedTip, "b1", "c.txt", "work\n", engine)
	integration, err := engine.Integrate(context.Background(), f.request("b1", seedTip, bundle))
	if err != nil {
		t.Fatalf("integrate: %v", err)
	}
	head, err = engine.IntegrationHead(context.Background())
	if err != nil {
		t.Fatalf("integration head after integrate: %v", err)
	}
	if head != integration.Commit {
		t.Fatalf("integration head = %q, want the integration commit %q", head, integration.Commit)
	}
}
