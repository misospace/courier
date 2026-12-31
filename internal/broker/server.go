package broker

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/misospace/courier/internal/forge"
	couriergit "github.com/misospace/courier/internal/git"
)

const (
	PathPublish        = "/v1/publication"
	PathPublishLease   = "/v1/publication/lease"
	PathImportBundle   = "/v1/bundles/import"
	PathImportLease    = "/v1/bundles/lease-import"
	PathStageBundle    = "/v1/bundles/stage"
	PathDeleteStaged   = "/v1/bundles/staged"
	PathStagedSnapshot = "/v1/git/staged-snapshot"
	PathSnapshot       = "/v1/git/snapshot"
	PathCreatePR       = "/v1/pull-requests"
	PathUpdatePR       = "/v1/pull-requests/update"
	PathCommentPR      = "/v1/pull-requests/comment"
	PathListComments   = "/v1/pull-requests/comments"
	PathTrustedStatus  = "/trusted/v1/status"
	PathForgeCall      = "/v1/forge/call"
	PathControlRequest = "/trusted/v1/control-request"
)

// RequestAuthenticator verifies a bearer token for each request. Implementations
// are expected to perform a live TokenReview and incarnation check, not cache success.
type RequestAuthenticator interface {
	Authenticate(context.Context, string) (Identity, error)
}

// ServerConfig must be backed by the operator-resolved immutable run policy.
// The trusted status endpoint is intentionally not served by this model-facing API;
// #123 must provide a separate caller boundary before status writes are enabled.
type BundleImporter interface {
	ImportBundle(ctx context.Context, bundlePath, proposedOID, expectedTip string) error
}

// LeaseBundleImporter imports a worker bundle for a leased publication. It is
// optional beside BundleImporter: a rewrite rewrites history, so the bundle
// may carry no fast-forward from the leased tip.
type LeaseBundleImporter interface {
	ImportBundleForLease(ctx context.Context, bundlePath, proposedOID, expectedTip string) error
}

// SnapshotHandler serves the seed-snapshot read for trusted control.
type SnapshotHandler interface {
	SnapshotForControl(ctx context.Context) (EngineSnapshot, error)
}

type ServerConfig struct {
	Policy        *PolicyEngine
	Authenticator RequestAuthenticator
	Importer      BundleImporter
	Snapshot      SnapshotHandler
	ScratchDir    string
	TLSCertFile   string
	TLSKeyFile    string
	// Capabilities optionally serves the read-only capability report. It is
	// captured at construction and never changes per request.
	Capabilities CapabilityReporter
	ForgeReader  ForgeReader
}

type Server struct {
	policy        *PolicyEngine
	authenticator RequestAuthenticator
	importer      BundleImporter
	snapshot      SnapshotHandler
	scratchDir    string
	capabilities  CapabilityReporter
	forgeReader   ForgeReader
	importMu      sync.Mutex
	handler       http.Handler
	// bodyReadBudget bounds each request body read inside the listener's
	// write deadline. It is apiBodyReadBudget in production; tests compress
	// it so the regressions below do not wait a production window.
	bodyReadBudget time.Duration
	// forgeReadBudget bounds the forge-read route — authentication and the
	// read together — inside the listener's write deadline. It is
	// ForgeReadBudget in production; tests compress it so the slow-auth
	// regression does not wait a production window.
	forgeReadBudget time.Duration
}

func NewServer(config ServerConfig) (*Server, error) {
	if config.Policy == nil || config.Authenticator == nil {
		return nil, errors.New("broker startup requires run-bound policy and identity backend")
	}
	if config.Importer != nil {
		if !filepath.IsAbs(config.ScratchDir) || strings.TrimSpace(config.ScratchDir) != config.ScratchDir {
			return nil, errors.New("broker startup requires an absolute private scratch directory for bundle import")
		}
		if err := os.MkdirAll(config.ScratchDir, 0o700); err != nil {
			return nil, errors.New("broker startup cannot create private scratch directory")
		}
		info, err := os.Lstat(config.ScratchDir)
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return nil, errors.New("broker startup requires a non-symlink scratch directory private to the broker")
		}
		if err := os.Chmod(config.ScratchDir, 0o700); err != nil {
			return nil, errors.New("broker startup cannot secure private scratch directory")
		}
	}
	if config.TLSCertFile == "" || config.TLSKeyFile == "" {
		return nil, errors.New("broker startup requires TLS certificate and key")
	}
	if _, err := tls.LoadX509KeyPair(config.TLSCertFile, config.TLSKeyFile); err != nil {
		return nil, fmt.Errorf("load broker TLS identity: %w", err)
	}
	s := &Server{policy: config.Policy, authenticator: config.Authenticator, importer: config.Importer, snapshot: config.Snapshot, scratchDir: config.ScratchDir, capabilities: config.Capabilities, forgeReader: config.ForgeReader, bodyReadBudget: apiBodyReadBudget, forgeReadBudget: ForgeReadBudget}
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+PathPublish, s.publish)
	mux.HandleFunc("POST "+PathPublishLease, s.publishLease)
	if s.importer != nil {
		mux.HandleFunc("POST "+PathImportBundle, s.importBundle)
		mux.HandleFunc("POST "+PathImportLease, s.importLeaseBundle)
		mux.HandleFunc("POST "+PathStageBundle, s.stageBundle)
	}
	mux.HandleFunc("DELETE "+PathDeleteStaged, s.deleteStaged)
	if s.snapshot != nil {
		mux.HandleFunc("GET "+PathSnapshot, s.snapshotForControl)
		mux.HandleFunc("GET "+PathStagedSnapshot, s.stagedSnapshotForControl)
	}
	if s.capabilities != nil {
		mux.HandleFunc("GET "+PathCapabilities, s.capabilityHandler)
	}
	mux.HandleFunc("POST "+PathCreatePR, s.createPR)
	mux.HandleFunc("PATCH "+PathUpdatePR, s.updatePR)
	mux.HandleFunc("POST "+PathCommentPR, s.commentPR)
	if s.policy.policy.Mode == ModeFixPR {
		mux.HandleFunc("GET "+PathListComments, s.listComments)
	}
	if s.forgeReader != nil {
		mux.HandleFunc("POST "+PathForgeCall, s.forgeCall)
	}
	s.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Bound the body read for every route before its handler runs, so a
		// client that sends its headers and then stalls its body cannot hold
		// the request past the listener's write deadline.
		s.boundBodyRead(w)
		// ServeMux normalizes dot segments and repeated slashes with redirects. Reject
		// those spellings instead of allowing a non-canonical request to be replayed.
		decoded, err := url.PathUnescape(r.URL.EscapedPath())
		if err != nil || decoded != r.URL.Path || r.URL.RawPath != "" || strings.Contains(r.URL.Path, "//") || strings.Contains(r.URL.Path, "\\") || strings.Contains(r.URL.Path, "/../") || strings.HasSuffix(r.URL.Path, "/..") || strings.Contains(r.URL.Path, "/./") || strings.HasSuffix(r.URL.Path, "/.") {
			http.NotFound(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	})
	return s, nil
}

// Handler exposes the typed HTTP API for embedding and tests; production serves it only over TLS.
func (s *Server) Handler() http.Handler { return s.handler }

// Inbound HTTP bounds for every TLS listener the broker serves, matching the
// evidence intake's treatment of the same bounded-bundle workload: they
// reclaim stalled and idle connections, and sit far above what a healthy
// 65 MiB import or snapshot read costs in-cluster. They are exported so the
// broker's trusted status listener applies the same budgets as the
// model-facing API listener.
const (
	InboundReadHeaderTimeout = 10 * time.Second
	InboundReadTimeout       = 60 * time.Second
	InboundWriteTimeout      = 30 * time.Second
	InboundIdleTimeout       = 120 * time.Second
	// apiResponseReserve is the share of the write deadline kept for
	// writing the answer once the request body read is done.
	apiResponseReserve = 5 * time.Second
	// apiBodyReadBudget bounds one handler's request body read. The write
	// deadline starts when the request headers arrive and the read bound is
	// longer than it, so a body read admitted up to the read bound could
	// push the answer past an expired write deadline. The budget ends
	// inside the write deadline with the response reserve between, and
	// still sits far above what a healthy 65 MiB upload costs in-cluster.
	apiBodyReadBudget = InboundWriteTimeout - apiResponseReserve
)

func (s *Server) ServeTLS(addr string, certFile, keyFile string) error {
	if s == nil || s.handler == nil {
		return errors.New("broker server is not initialized")
	}
	return s.newHTTPServer(addr).ListenAndServeTLS(certFile, keyFile)
}

func (s *Server) newHTTPServer(addr string) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           s.handler,
		TLSConfig:         &tls.Config{MinVersion: tls.VersionTLS13},
		ReadHeaderTimeout: InboundReadHeaderTimeout,
		ReadTimeout:       InboundReadTimeout,
		WriteTimeout:      InboundWriteTimeout,
		IdleTimeout:       InboundIdleTimeout,
	}
}

// boundBodyRead keeps the request body read inside the listener's write
// deadline. The listener's own read bound is longer than its write bound, so
// a client that sends its headers and then stalls its body would hold the
// request past the write deadline, and the answer would be written into an
// expired deadline. The body read instead takes the handler's budget, which
// ends inside the write deadline. A writer that does not support deadlines —
// an in-process test recorder — keeps the listener's own read bound.
func (s *Server) boundBodyRead(w http.ResponseWriter) {
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(s.bodyReadBudget))
}

// requestDeadlineExceeded reports whether a body read ended because the
// request's read deadline expired. Both inbound stacks surface the bound as
// os.ErrDeadlineExceeded: HTTP/1 through the connection deadline and HTTP/2
// through the per-stream read timer.
func requestDeadlineExceeded(err error) bool {
	return errors.Is(err, os.ErrDeadlineExceeded)
}

// denyBodyRead answers a request whose body read failed. A read cut short by
// the request deadline is an incomplete request, not a malformed one: the
// answer stays retryable so the caller's retry machinery reruns it instead of
// treating a stalled transport as a definite denial.
func denyBodyRead(w http.ResponseWriter, err error) {
	if requestDeadlineExceeded(err) {
		http.Error(w, "request timed out", http.StatusRequestTimeout)
		return
	}
	http.Error(w, "invalid request", http.StatusBadRequest)
}

func (s *Server) authenticate(w http.ResponseWriter, r *http.Request) (Identity, bool) {
	value := r.Header.Get("Authorization")
	if !strings.HasPrefix(value, "Bearer ") || strings.TrimSpace(strings.TrimPrefix(value, "Bearer ")) == "" || strings.TrimSpace(strings.TrimPrefix(value, "Bearer ")) != strings.TrimPrefix(value, "Bearer ") {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return Identity{}, false
	}
	identity, err := s.authenticator.Authenticate(r.Context(), strings.TrimPrefix(value, "Bearer "))
	if err != nil {
		// A backend that failed to answer is availability, not denial: 503
		// lets the caller retry, while a definite refusal stays a 401.
		var unavailable *IdentityUnavailableError
		if errors.As(err, &unavailable) {
			http.Error(w, "identity backend unavailable", http.StatusServiceUnavailable)
			return Identity{}, false
		}
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return Identity{}, false
	}
	if identity.RunUID == "" || string(identity.RunUID) != s.policy.policy.RunUID {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return Identity{}, false
	}
	return identity, true
}

// Bound request buffering and disk use; this is a transport resource limit, not a work-policy limit.
const maxBundleRequestBytes = 65 << 20

// importBundle answers the bundle-import route: the shared import below,
// nothing more.
func (s *Server) importBundle(w http.ResponseWriter, r *http.Request) {
	if _, _, ok := s.importBundleRequest(w, r, false, false, s.importer.ImportBundle); !ok {
		return
	}
	respond(w, map[string]bool{"imported": true}, nil)
}

// importLeaseBundle imports a worker bundle for a leased publication. It
// shares the ordinary import's authentication, bounds, and header validation
// and revalidates the world the same way, but it stages a bundle that may
// rewrite history: the expected tip is the lease the publication will be
// made under, so it is never empty here. The ordinary import path is never
// used — a rewrite is not a fast-forward of the leased tip.
func (s *Server) importLeaseBundle(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	if mode := s.policy.policy.Mode; mode != ModeFixPR && mode != ModeRebase {
		http.Error(w, "import denied", http.StatusUnprocessableEntity)
		return
	}
	importer, ok := s.importer.(LeaseBundleImporter)
	if !ok {
		http.Error(w, "bundle import failed", http.StatusUnprocessableEntity)
		return
	}
	if _, _, ok := s.importBundleRequest(w, r, true, true, importer.ImportBundleForLease); !ok {
		return
	}
	respond(w, map[string]bool{"imported": true}, nil)
}

// stageBundle answers the durable-staging route: the same validated import
// as the import route, then the policy engine stages the imported proposal
// on the run's staging ref — never the work ref.
func (s *Server) stageBundle(w http.ResponseWriter, r *http.Request) {
	identity, ok := s.authenticate(w, r)
	if !ok {
		return
	}
	proposed, expected, ok := s.importBundleRequest(w, r, true, false, s.importer.ImportBundle)
	if !ok {
		return
	}
	result, err := s.policy.StageUnpublishedWork(r.Context(), StageRequest{
		RunUID: string(identity.RunUID), ExpectedWorkOID: expected, ProposedOID: proposed,
	})
	if err != nil {
		if forge.IsTransientAvailability(err) {
			http.Error(w, "operation is temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		http.Error(w, "staging denied", http.StatusUnprocessableEntity)
		return
	}
	respond(w, result, nil)
}

// deleteStaged answers the staging-ref cleanup route: the caller names the
// proposed OID the staging ref must hold, and the policy engine deletes
// the ref only when it holds exactly that published head.
func (s *Server) deleteStaged(w http.ResponseWriter, r *http.Request) {
	identity, ok := s.authenticate(w, r)
	if !ok {
		return
	}
	if r.URL.RawQuery != "" || (r.Body != nil && r.ContentLength != 0) {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	proposed := r.Header.Get("X-Courier-Proposed-OID")
	if !validObjectID(proposed) {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	if err := s.policy.DeleteStagedWork(r.Context(), StageRequest{RunUID: string(identity.RunUID), ProposedOID: proposed}); err != nil {
		if forge.IsTransientAvailability(err) {
			http.Error(w, "operation is temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		http.Error(w, "staging deletion denied", http.StatusUnprocessableEntity)
		return
	}
	respond(w, map[string]bool{"deleted": true}, nil)
}

// stagedSnapshotForControl serves the staged head with the live base tip in
// the snapshot bundle shape, so a fresh incarnation can restore staged work
// after a broker replacement. No staged work is an ordinary absence (404).
func (s *Server) stagedSnapshotForControl(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	if r.URL.RawQuery != "" || r.Body != nil && r.ContentLength != 0 {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	snap, err := s.policy.StagedSnapshotForControl(r.Context())
	if err != nil {
		if errors.Is(err, ErrNoStagedWork) {
			http.Error(w, "no staged work", http.StatusNotFound)
			return
		}
		if errors.Is(err, ErrSnapshotTipMoved) {
			http.Error(w, "snapshot race, retry", http.StatusServiceUnavailable)
			return
		}
		if forge.IsTransientAvailability(err) {
			http.Error(w, "operation is temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		http.Error(w, "operation denied", http.StatusUnprocessableEntity)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("X-Courier-Snapshot-Tip", snap.Tip)
	w.Header().Set("X-Courier-Snapshot-Base-Tip", snap.BaseTip)
	w.Header().Set("X-Courier-Snapshot-Work-Ref-Exists", fmt.Sprintf("%t", snap.WorkRefExists))
	w.Header().Set("X-Courier-Snapshot-At-Anchor", fmt.Sprintf("%t", snap.AtAnchor))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(snap.Data)
}

// importBundleRequest validates and imports one bundle request, answering
// every refusal itself and returning the proposed and expected OIDs only on
// success.
func (s *Server) importBundleRequest(w http.ResponseWriter, r *http.Request, authenticated, requireTip bool, importFn func(context.Context, string, string, string) error) (string, string, bool) {
	if !authenticated {
		if _, ok := s.authenticate(w, r); !ok {
			return "", "", false
		}
	}
	info, err := os.Lstat(s.scratchDir)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		http.Error(w, "bundle import unavailable", http.StatusInternalServerError)
		return "", "", false
	}
	if r.URL.RawQuery != "" || r.ContentLength == 0 || r.ContentLength > maxBundleRequestBytes {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return "", "", false
	}
	// The proposed and expected OIDs travel in headers and the bundle bytes
	// form the raw body: the settled §5 bundle bound must be expressible on
	// the wire, and a text envelope would double it.
	req := struct {
		ExpectedTip string
		ProposedOID string
	}{
		ExpectedTip: r.Header.Get("X-Courier-Expected-Tip"),
		ProposedOID: r.Header.Get("X-Courier-Proposed-OID"),
	}
	bundle, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBundleRequestBytes))
	if err != nil {
		denyBodyRead(w, err)
		return "", "", false
	}
	if len(bundle) == 0 {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return "", "", false
	}
	if !validObjectID(req.ProposedOID) || requireTip && req.ExpectedTip == "" || req.ExpectedTip != "" && !validObjectID(req.ExpectedTip) {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return "", "", false
	}
	if valid, err := s.validImportTip(r.Context(), req.ExpectedTip); err != nil {
		respondImportObservation(w, err)
		return "", "", false
	} else if !valid {
		http.Error(w, "import denied", http.StatusUnprocessableEntity)
		return "", "", false
	}
	if err := r.Context().Err(); err != nil {
		http.Error(w, "request canceled", http.StatusRequestTimeout)
		return "", "", false
	}
	s.importMu.Lock()
	defer s.importMu.Unlock()
	if err := r.Context().Err(); err != nil {
		http.Error(w, "request canceled", http.StatusRequestTimeout)
		return "", "", false
	}
	info, err = os.Lstat(s.scratchDir)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		http.Error(w, "bundle import unavailable", http.StatusInternalServerError)
		return "", "", false
	}
	file, err := os.CreateTemp(s.scratchDir, "bundle-*")
	if err != nil {
		http.Error(w, "bundle import failed", http.StatusInternalServerError)
		return "", "", false
	}
	path := file.Name()
	defer os.Remove(path)
	if err = file.Chmod(0o600); err == nil {
		_, err = file.Write(bundle)
	}
	closeErr := file.Close()
	if err != nil || closeErr != nil {
		http.Error(w, "bundle import failed", http.StatusUnprocessableEntity)
		return "", "", false
	}
	// Re-observe while serialized with other imports so an admitted tip cannot
	// change between the initial check and importing the worker bundle.
	if valid, err := s.validImportTip(r.Context(), req.ExpectedTip); err != nil {
		respondImportObservation(w, err)
		return "", "", false
	} else if !valid {
		http.Error(w, "import denied", http.StatusUnprocessableEntity)
		return "", "", false
	}
	if err = importFn(r.Context(), path, req.ProposedOID, req.ExpectedTip); err != nil {
		http.Error(w, "bundle import failed", http.StatusUnprocessableEntity)
		return "", "", false
	}
	if err = r.Context().Err(); err != nil {
		http.Error(w, "request canceled", http.StatusRequestTimeout)
		return "", "", false
	}
	return req.ProposedOID, req.ExpectedTip, true
}

// validImportTip reports whether the bundle's tip is one this run may
// re-stage. A failed observation is returned, never collapsed into a denial:
// the retry the retryable answer enables must reach the re-observation
// instead of landing on the definite "import denied". Every other refusal is
// a check the observed world actually failed.
func (s *Server) validImportTip(ctx context.Context, expected string) (bool, error) {
	p := s.policy.policy
	if err := ctx.Err(); err != nil {
		return false, nil
	}
	s.policy.mu.Lock()
	defer s.policy.mu.Unlock()
	base, work, pr, err := s.policy.observe(ctx)
	if err != nil {
		return false, err
	}
	if s.policy.checkBase(base) != nil || s.policy.checkDestination(work) != nil {
		return false, nil
	}
	// Import re-stages the worker bundle so the retry can re-run Publish; it is
	// not a publication and enforces no live-base ancestry of its own. It trusts
	// runTip so a tip pushed under an interrupted postflight may be re-imported,
	// while Publish remains the place the mandatory postflight is enforced.
	if s.policy.checkPR(pr, work.OID, s.policy.runTip()) != nil {
		return false, nil
	}
	if expected == "" {
		return p.WorkInitiallyAbsent && !work.Exists, nil
	}
	if !work.Exists || work.OID != expected {
		return false, nil
	}
	return expected == p.WorkAnchorOID || expected == p.HeadAnchorOID || expected == s.policy.runTip(), nil
}

// respondImportObservation answers a failed tip re-observation. A transient
// failure means the world was never observed: the same retryable 503 every
// publication route gives, so the harness retries. A definite observation
// failure is the denial the route always stated.
func respondImportObservation(w http.ResponseWriter, err error) {
	if forge.IsTransientAvailability(err) {
		http.Error(w, "operation is temporarily unavailable", http.StatusServiceUnavailable)
		return
	}
	http.Error(w, "import denied", http.StatusUnprocessableEntity)
}

// snapshotForControl serves the seed snapshot: the live observed tips in
// headers and the bundle as the raw body. Only authenticated control reads
// it, and the bundle is broker-authored from the pinned refs it observed.
func (s *Server) snapshotForControl(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	if r.URL.RawQuery != "" || r.Body != nil && r.ContentLength != 0 {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	snap, err := s.snapshot.SnapshotForControl(r.Context())
	if err != nil {
		if errors.Is(err, ErrSnapshotTipMoved) {
			http.Error(w, "snapshot race, retry", http.StatusServiceUnavailable)
			return
		}
		if forge.IsTransientAvailability(err) {
			http.Error(w, "operation is temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		http.Error(w, "operation denied", http.StatusUnprocessableEntity)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("X-Courier-Snapshot-Tip", snap.Tip)
	w.Header().Set("X-Courier-Snapshot-Base-Tip", snap.BaseTip)
	w.Header().Set("X-Courier-Snapshot-Work-Ref-Exists", fmt.Sprintf("%t", snap.WorkRefExists))
	w.Header().Set("X-Courier-Snapshot-At-Anchor", fmt.Sprintf("%t", snap.AtAnchor))
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(snap.Data); err != nil {
		return
	}
}

func validObjectID(oid string) bool { return couriergit.ValidOID(oid) }

func (s *Server) publish(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	var req struct {
		ExpectedWorkOID string `json:"expectedWorkOID"`
		ProposedOID     string `json:"proposedOID"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	result, err := s.policy.Publish(r.Context(), PublicationRequest{RunUID: s.policy.policy.RunUID, ExpectedWorkOID: req.ExpectedWorkOID, ProposedOID: req.ProposedOID})
	respond(w, result, err)
}

// publishLease performs one leased publication of a rewritten head. A
// refused lease and a pull request that does not authorize the publication
// get their own answers: the caller learns which contract broke instead of a
// bare denial, and neither is retryable on the same request.
func (s *Server) publishLease(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	var req struct {
		ExpectedWorkOID string `json:"expectedWorkOID"`
		ProposedOID     string `json:"proposedOID"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	result, err := s.policy.PublishLease(r.Context(), PublicationRequest{RunUID: s.policy.policy.RunUID, ExpectedWorkOID: req.ExpectedWorkOID, ProposedOID: req.ProposedOID})
	if err != nil {
		if errors.Is(err, ErrLeaseMoved) {
			http.Error(w, "lease moved", http.StatusConflict)
			return
		}
		if errors.Is(err, ErrLeaseNotAuthorized) {
			http.Error(w, "lease not authorized", http.StatusPreconditionFailed)
			return
		}
	}
	respond(w, result, err)
}

func (s *Server) createPR(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	var req struct {
		OID   string `json:"oid"`
		Title string `json:"title"`
		Body  string `json:"body"`
		Draft bool   `json:"draft"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	result, report, err := s.policy.CreatePullRequest(r.Context(), req.OID, req.Title, req.Body, req.Draft)
	if err == nil && report != nil {
		// A validated evidence block surfaces its coverage (claim and
		// derivation agree by construction) so the caller can record the
		// honest partial state without re-parsing its own body.
		w.Header().Set("X-Courier-Criteria-Coverage", report.Coverage)
	}
	respond(w, result, err)
}

func (s *Server) updatePR(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	var req struct {
		Title string `json:"title"`
		Body  string `json:"body"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	respond(w, map[string]bool{"updated": true}, s.policy.UpdateFixPR(r.Context(), UpdatePullRequest{Title: req.Title, Body: req.Body}))
}

// commentPR posts one comment on the pinned fix-pr pull request. This is the
// trusted control path's forge write for the follow-up summary: the route is
// authenticated against the run's control identity and the policy engine
// enforces the fix-pr gate, the pinned PR identity, and the exact live head
// before the forge write. The model-facing forge surface stays read-only.
func (s *Server) commentPR(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	var req struct {
		Body string `json:"body"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	respond(w, map[string]bool{"commented": true}, s.policy.CommentPullRequest(r.Context(), req.Body))
}

// maxCommentsListResponseBytes bounds the comment-listing answer: the listing
// carries every comment body on the pinned pull request, and the bound keeps a
// runaway listing from consuming the response budget. A listing beyond it is a
// definite refusal, not an availability failure.
const maxCommentsListResponseBytes = 4 << 20

// listComments answers the complete comment listing on the pinned fix-pr
// pull request: the trusted control path's marker-dedup read, so a follow-up
// summary can reconcile against existing comments before posting and after an
// ambiguous failure. The route carries no body and no query; the policy engine
// confirms the pinned PR identity and exact live head under a fresh
// observation before the forge read.
func (s *Server) listComments(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	if r.URL.RawQuery != "" || r.Body != nil && r.ContentLength != 0 {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	comments, err := s.policy.ListPullRequestComments(r.Context())
	if err != nil {
		respond(w, nil, err)
		return
	}
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(comments); err != nil {
		respond(w, nil, err)
		return
	}
	if buf.Len() > maxCommentsListResponseBytes {
		http.Error(w, "comment listing exceeds the response bound", http.StatusUnprocessableEntity)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if _, err := w.Write(buf.Bytes()); err != nil {
		return
	}
}

func decodeJSON(w http.ResponseWriter, r *http.Request, target any) bool {
	if err := decodeJSONBody(r, target); err != nil {
		denyBodyRead(w, err)
		return false
	}
	return true
}

// decodeJSONBody reads one JSON body into target. The caller decides how a
// failed read is answered: a malformed body and a body that could not be read
// in time are different answers.
func decodeJSONBody(r *http.Request, target any) error {
	if r.URL.RawQuery != "" || r.ContentLength == 0 {
		return errors.New("invalid request")
	}
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(target); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err != nil {
			return err
		}
		return errors.New("invalid request")
	}
	return nil
}

// respond answers one publication-route result or failure. A transient
// provider failure means the world was never observed: the answer is the same
// retryable 503 the forge-read route gives, so the harness retries instead of
// reading a broker-stated denial. Every other failure is the definite 422.
func respond(w http.ResponseWriter, value any, err error) {
	if err != nil {
		var cerr *CriteriaError
		if errors.As(err, &cerr) {
			respondCriteriaViolation(w, cerr)
			return
		}
		if forge.IsTransientAvailability(err) {
			http.Error(w, "operation is temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		http.Error(w, "operation denied", http.StatusUnprocessableEntity)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(value); err != nil {
		return
	}
}

// criteriaViolation is the machine-readable refusal shape for the
// criterion-evidence contract (#249/#281): every violation class travels
// named — missing IDs, unknown IDs, duplicates, per-row digest mismatches,
// bad status shapes, and the coverage claim beside its derivation — so a
// corrected body is a fresh call fixing the exact defect instead of a
// guess against a bare denial. Everything in it is derived from the
// caller's own proposed body and the admission-pinned set the operator
// projected; no provider response or credential data is echoed.
type criteriaViolation struct {
	Error           string   `json:"error"`
	Reason          string   `json:"reason"`
	BlockMissing    bool     `json:"blockMissing"`
	Missing         []string `json:"missing,omitempty"`
	Unknown         []string `json:"unknown,omitempty"`
	Duplicate       []string `json:"duplicate,omitempty"`
	BadDigest       []string `json:"badDigest,omitempty"`
	BadStatus       []string `json:"badStatus,omitempty"`
	CoverageClaim   string   `json:"coverageClaim,omitempty"`
	CoverageDerived string   `json:"coverageDerived,omitempty"`
}

func respondCriteriaViolation(w http.ResponseWriter, cerr *CriteriaError) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusUnprocessableEntity)
	_ = json.NewEncoder(w).Encode(criteriaViolation{
		Error:           "criterion-evidence violation",
		Reason:          cerr.Reason,
		BlockMissing:    errors.Is(cerr, ErrCriteriaBlockMissing),
		Missing:         cerr.Missing,
		Unknown:         cerr.Unknown,
		Duplicate:       cerr.Duplicate,
		BadDigest:       cerr.BadDigest,
		BadStatus:       cerr.BadStatus,
		CoverageClaim:   cerr.CoverageClaim,
		CoverageDerived: cerr.CoverageDerived,
	})
}
