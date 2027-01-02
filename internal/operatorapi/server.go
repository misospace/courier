// Package operatorapi serves the operator's authenticated semantic actions over
// one named CoderRun (#827): a narrow, server-only frontend that records an
// explicit retry or soft-stop request through the same operator-owned
// annotation ingress the kubectl path uses, then returns the controller-owned
// state instead of claiming the action completed.
//
// The server owns transport, authentication, authorization to the target
// namespace, cheap authoritative pre-checks, optimistic annotation writes, and
// audit. It reimplements no retry or stop lifecycle: the controller remains the
// sole translator of the annotation into status.retryRequest /
// status.controlRequest and the sole authority on eligibility, idempotency,
// source fencing, and supersession. There is no generic patch/delete surface
// and no direct model-visible cluster credential — the server runs in the
// manager under its existing ServiceAccount.
package operatorapi

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/go-logr/logr"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/misospace/courier/internal/httpserve"
	courierlog "github.com/misospace/courier/internal/log"
	"github.com/misospace/courier/internal/sourceoffer"
)

// The routes the operator action API serves. /healthz is unauthenticated
// liveness for credential-less probes and serves no data; the two action routes
// hang off the same named-run path and are POST-only; /v1/capabilities is the
// authenticated capability report a frontend probes before it sends a
// versioned precondition.
const (
	PathHealthz      = "/healthz"
	PathRetry        = "/v1/runs/{name}/retry"
	PathSoftStop     = "/v1/runs/{name}/soft-stop"
	PathCapabilities = "/v1/capabilities"
)

const (
	// maxActionBodyBytes bounds an action body: a short opaque request ID plus
	// optional bounded notes. A body near this cap is a client bug or an
	// attack, so it is rejected before any parse or cluster contact.
	maxActionBodyBytes = 8 * 1024

	// maxRetryRequestIDRunes mirrors the bound the retry controller enforces
	// (validRetryRequestID): 128 Unicode code points. A longer value cannot
	// become a durable record, so it is refused at the frontend rather than
	// written and dropped by the controller.
	maxRetryRequestIDRunes = 128

	// maxSoftStopRequestIDBytes mirrors the bound syncSoftStop actually applies
	// before stamping: it skips any soft-stop annotation value longer than 128
	// bytes, so ingress refuses one with a 400 rather than writing a request
	// the controller would silently skip.
	maxSoftStopRequestIDBytes = 128

	// maxReasonRunes and maxActorRunes bound the untrusted audit fields. They
	// ride only into the audit log, never into the annotation or a response.
	maxReasonRunes = 280
	maxActorRunes  = 128

	// maxPreconditionRunes bounds the optional attempt-state precondition the
	// caller confirms against. It is a change detector over state the operator
	// can see, not a credential, so the bound only keeps the shape honest; the
	// digest itself is 64 hex characters, and this leaves room for growth.
	maxPreconditionRunes = 128

	// MaxReasonRunes is the exported form of the reason bound, so a cookie
	// frontend (the operator console) can refuse an over-long note locally
	// rather than send a request this server answers with a 400.
	MaxReasonRunes = maxReasonRunes

	// maxConcurrentActions caps in-flight cluster round trips. A saturated
	// budget sheds work with an immediate 503 rather than queueing unbounded
	// writers behind a busy API server, matching the read API's read budget.
	maxConcurrentActions = 4

	// actionRatePerSecond and actionRateBurst bound the action rate per
	// listener: the concurrency budget caps in-flight work, but serial requests
	// could otherwise mutate continuously. A token bucket sheds the excess with
	// a 429 instead.
	actionRatePerSecond = 5
	actionRateBurst     = 10

	// actionTimeout bounds one action's cluster round trips, so a stalled API
	// server maps to a 503 instead of holding the connection open forever.
	actionTimeout = 30 * time.Second

	unauthorizedMessage = "the operator action API requires a valid bearer token"
	contentTypeMessage  = "operator actions accept application/json only"
	bodyTooLargeMessage = "operator action request exceeds the size cap"
	busyMessage         = "the operator action API is at its concurrent-action budget; retry shortly"
	rateLimitedMessage  = "the operator action API is rate limited; retry shortly"
	timeoutMessage      = "the operator action API timed out before the cluster answered"
	internalMessage     = "the operator action failed"
	namespaceMessage    = "the action targets a namespace this operator does not own"
)

// Config is the construction input for a Server. Client, Token, and Bind are
// required when the server is enabled; the constructor fails closed on a
// missing one so a wiring mistake surfaces at startup, never as a listener that
// authenticates nothing.
type Config struct {
	// Client writes the action annotation. Required. It is the manager's
	// client, already RBAC-gated to patch CoderRun metadata.
	Client ctrlclient.Client
	// Reader is the authoritative read the pre-checks run against. Only
	// name-scoped Get calls are made. Deployments wire the direct (uncached)
	// API reader so a decision is made against live state, never a cache lag.
	// Defaults to Client when nil (tests).
	Reader ctrlclient.Reader
	// Token is the static bearer token frontends present. Required; it is
	// compared in constant time and never logged or echoed.
	Token string
	// Bind is the listener address (e.g. ":8085"). Empty disables the server
	// entirely: the constructor returns a no-op that never listens.
	Bind string
	// DefaultNamespace is applied when a request omits its namespace.
	DefaultNamespace string
	// OwnedNamespaces is the deployment-ownership boundary: the namespaces
	// this operator may act on. Non-empty restricts every action to exactly
	// these namespaces; empty means every namespace, the single-operator
	// default.
	OwnedNamespaces []string
	// Logger is the audit sink for every action. Defaults to a discard sink.
	Logger logr.Logger
}

// Server serves the operator's semantic action API over CoderRuns (#827). It is
// a thin, authenticated frontend: authentication, authorization to the target
// namespace, request bounding, cheap eligibility checks, an optimistic single-
// annotation write, and audit happen here; every durable state judgment belongs
// to the controller. Like the admission and read listeners it is a network
// endpoint, not a reconciler, so every replica answers.
type Server struct {
	writer           ctrlclient.Client
	reader           ctrlclient.Reader
	token            string
	bind             string
	defaultNamespace string
	ownedNamespaces  []string
	logger           logr.Logger
	redactor         *courierlog.Redactor
	actionSlots      chan struct{}
	limiter          *rateLimiter
	disabled         bool
}

// New builds the server. An empty Bind disables it: the constructor returns a
// no-op that never listens, so a deployment can leave the API off without a
// wiring branch at the call site. When enabled, a missing client or token is a
// construction error, and a missing reader falls back to the client.
func New(config Config) (*Server, error) {
	if strings.TrimSpace(config.Bind) == "" {
		return &Server{disabled: true}, nil
	}
	switch {
	case config.Client == nil:
		return nil, errors.New("operatorapi: server requires a client")
	case config.Token == "":
		return nil, errors.New("operatorapi: server requires a bearer token")
	}
	reader := config.Reader
	if reader == nil {
		reader = config.Client
	}
	logger := config.Logger
	if logger.GetSink() == nil {
		logger = logr.Discard()
	}
	// The server holds the bearer token, and untrusted audit fields could echo
	// it or other credential shapes, so the audit redactor registers the token
	// and pattern-redacts every field it logs.
	redactor := courierlog.NewRedactor()
	redactor.Register(config.Token)
	return &Server{
		writer:           config.Client,
		reader:           reader,
		token:            config.Token,
		bind:             strings.TrimSpace(config.Bind),
		defaultNamespace: strings.TrimSpace(config.DefaultNamespace),
		ownedNamespaces:  config.OwnedNamespaces,
		logger:           logger,
		redactor:         redactor,
		actionSlots:      make(chan struct{}, maxConcurrentActions),
		limiter:          newRateLimiter(actionRatePerSecond, actionRateBurst, time.Now),
	}, nil
}

// NeedLeaderElection reports that the server must run on every replica: it is a
// network listener with no per-resource bookkeeping to serialize. Duplicate
// requests stay idempotent at the annotation, not here.
func (s *Server) NeedLeaderElection() bool { return false }

// Start binds the listener and serves the action API until the context is done,
// then shuts down gracefully through the shared httpserve.ServeUntil. The
// disabled server never listens.
func (s *Server) Start(ctx context.Context) error {
	if s.disabled {
		return nil
	}
	ln, err := net.Listen("tcp", s.bind)
	if err != nil {
		return fmt.Errorf("operatorapi: server listening on %s: %w", s.bind, err)
	}
	srv := &http.Server{
		// Each action bounds its own cluster round trips with a deadline, so
		// no request wall-clock timeout is set here. The write timeout exceeds
		// the action deadline by a margin so a near-deadline action — or the
		// deadline-path 503 — is still written instead of dropping the
		// connection.
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       60 * time.Second,
		WriteTimeout:      actionTimeout + 10*time.Second,
		IdleTimeout:       120 * time.Second,
		Handler:           s.Handler(),
	}
	return httpserve.ServeUntil(ctx, srv, ln)
}

// Handler returns the server's HTTP handler. Authentication wraps the action
// routes and answers before any action routing, so an unauthenticated caller
// learns nothing about which routes exist; an authenticated request beyond the
// per-listener rate budget is then shed with a 429. /healthz sits outside the
// token and the rate budget: it is liveness for credential-less probes and
// serves no data. /v1/capabilities sits inside the token and the rate budget —
// it is the capability report a credentialed frontend probes — but reads no run
// and takes no action slot.
func (s *Server) Handler() http.Handler {
	actions := http.NewServeMux()
	actions.HandleFunc("POST "+PathRetry, s.handleRetry)
	actions.HandleFunc("POST "+PathSoftStop, s.handleSoftStop)
	actions.HandleFunc("GET "+PathCapabilities, s.handleCapabilities)

	authed := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, ok := bearerToken(r)
		if !ok || subtle.ConstantTimeCompare([]byte(token), []byte(s.token)) != 1 {
			writeError(w, http.StatusUnauthorized, unauthorizedMessage)
			return
		}
		if !s.limiter.allow() {
			writeError(w, http.StatusTooManyRequests, rateLimitedMessage)
			return
		}
		actions.ServeHTTP(w, r)
	})

	mux := http.NewServeMux()
	mux.HandleFunc("GET "+PathHealthz, s.handleHealthz)
	mux.Handle("/", authed)
	return sourceoffer.Wrap(mux)
}

// handleHealthz serves GET /healthz: unauthenticated liveness carrying no
// state, so a probe without credentials learns only that the listener is up.
func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

// acquire returns true when an action slot was taken and registers its release;
// it returns false when the budget is full so the handler can answer 503 before
// touching the cluster.
func (s *Server) acquire() (release func(), ok bool) {
	select {
	case s.actionSlots <- struct{}{}:
		return func() { <-s.actionSlots }, true
	default:
		return nil, false
	}
}

// bearerToken extracts the bearer token from the Authorization header, the same
// shape the read and admission APIs accept.
func bearerToken(r *http.Request) (string, bool) {
	scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || strings.ToLower(scheme) != "bearer" || token == "" {
		return "", false
	}
	return token, true
}
