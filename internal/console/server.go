// Package console implements the Courier operator console: a small,
// server-rendered interface for authenticated operators. It is deliberately
// independent of the operator binary and Kubernetes API. Beyond the standard
// library and the stdlib-only sourceoffer helper, the only external imports
// are github.com/coreos/go-oidc/v3 and golang.org/x/oauth2, used by the OIDC
// authentication mode alone; every other path stays dependency-free. Its pages render
// the operator read API's allowlisted projections over fixed or validated
// GET paths; the read API client lives in backend.go and decodes
// projection JSON into its own view types rather than importing the read
// API package, so the no-external-dependencies invariant holds. Contributions
// submit through the operator's HTTP admission API (#829), and the
// contribution pages read one run's lifecycle status from a second
// backend — the contribution listener's status route — over a separate
// status-read credential, with the same fixed-path discipline
// (contributions.go).
package console

import (
	"embed"
	"errors"
	"fmt"
	"html/template"
	"io/fs"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/misospace/courier/internal/sourceoffer"
)

//go:embed templates static
var content embed.FS

// AuthMode selects how the console authenticates an operator. See
// docs/operator-console.md; the console must only be reachable from the
// trusted proxy in header mode, because the trusted header is the identity.
type AuthMode string

const (
	// AuthModeToken authenticates by a shared operator token submitted to
	// /login, in exchange for an HMAC-signed session cookie.
	AuthModeToken AuthMode = "token"
	// AuthModeHeader trusts an upstream proxy to authenticate operators and
	// to carry the identity in a fixed header.
	AuthModeHeader AuthMode = "header"
	// AuthModeOIDC authenticates operators through a standard OIDC provider
	// (authorization-code flow with PKCE), in exchange for the same
	// HMAC-signed session cookie token mode mints.
	AuthModeOIDC AuthMode = "oidc"
)

// Config configures a Server. Secrets are carried as bytes read from files
// by the caller; the console never reads them from environment values.
type Config struct {
	// Mode selects the authentication model. Required.
	Mode AuthMode
	// Version is the console's build version, rendered in the nav after the
	// links. Empty renders no version label. It is a build-time value
	// injected with -ldflags "-X main.version=...", never a runtime flag.
	Version string
	// SessionKey is the HMAC signing key for session cookies and CSRF
	// tokens. Required in token mode.
	SessionKey []byte
	// OperatorTokens are the accepted shared operator tokens. Required in
	// token mode.
	OperatorTokens [][]byte
	// TrustedHeader names the header the upstream proxy sets to the
	// operator identity. Required in header mode.
	TrustedHeader string
	// BackendURL is the base URL of the operator read API. Empty renders the
	// backend-unavailable states and disables the run explorer.
	BackendURL string
	// BackendToken is the bearer token the console presents to the read
	// API's projection routes. Secrets reach it as bytes read from a mounted
	// file by the caller, never from an environment value. Empty disables
	// the run explorer (which needs the token) while leaving the
	// unauthenticated health probe working.
	BackendToken []byte
	// BackendTimeout bounds each backend request. Defaults to 5s.
	BackendTimeout time.Duration
	// ContributeURL is the base URL of the contribution admission API.
	ContributeURL string
	// ContributeToken authenticates requests to the contribution admission API.
	ContributeToken []byte
	// ContributeTimeout bounds each contribution request. Defaults to 20s.
	ContributeTimeout time.Duration
	// InsecureCookies opts out of the Secure session-cookie posture. The
	// default (false) sets Secure on every session cookie, because the
	// supported Helm deployment terminates TLS at a proxy and the hop that
	// reaches this listener is plaintext HTTP; the posture is never
	// inferred from r.TLS. Set true only for a console reachable solely
	// over plaintext the operator controls.
	InsecureCookies bool
	// DisableLoginRateLimit opts out of the failed-login throttle on
	// POST /login. The default (false) throttles per-client wrong-token
	// attempts (#889). Set true only when a trusted proxy in front of the
	// console already throttles login attempts.
	DisableLoginRateLimit bool
	// LoginFailureLimit is how many wrong token attempts one client may
	// make per window before POST /login is refused. Zero uses
	// DefaultLoginFailureLimit; valid values are 1 through 1000.
	LoginFailureLimit int
	// LoginFailureWindow is the fixed window LoginFailureLimit counts in.
	// Zero uses DefaultLoginFailureWindow; valid values are 1s through
	// 24h.
	LoginFailureWindow time.Duration
	// TrustedProxies are the proxy networks whose X-Forwarded-For the
	// login throttle may trust; nil (the default) never trusts a
	// forwarding header and the throttle key stays the TCP peer. Naming a
	// network makes X-Forwarded-For from it trusted, so list only proxies
	// you control, and only ones that strip a client-supplied
	// X-Forwarded-For or append the connecting peer's real address: the
	// rightmost unnamed hop is taken to be the client.
	TrustedProxies []*net.IPNet
	// ContributeStatusURL is the base URL of the contribution status API
	// (the manager's contribution listener serving GET
	// /v1/contributions/<run>). Empty renders the contribution pages'
	// not-configured state and sends no request.
	ContributeStatusURL string
	// ContributeStatusToken is the status-read bearer token the console
	// presents to the contribution status API. It is a different
	// credential than the admission token and the read API token: a
	// status-read token cannot admit, an admission token cannot read.
	// Secrets reach it as bytes read from a mounted file by the caller.
	ContributeStatusToken []byte
	// ForgeBaseURL is this deployment's forge origin (for example
	// https://github.com), the host the console trusts enough to link to.
	// The read API projects repository and work-item identity but no forge
	// URL, so composing a link is the consumer's decision. Empty (the
	// default) renders plain issue and pull-request numbers and composes no
	// outbound link. It must be an http(s) origin with no path, query,
	// fragment, or userinfo.
	ForgeBaseURL string
	// ActionsURL is the base URL of the operator actions API (the manager's
	// operator-api listener serving POST /v1/runs/{name}/retry and
	// /soft-stop, #827). Empty renders the run-detail controls as not
	// configured and sends no action request.
	ActionsURL string
	// ActionsToken is the bearer token the console presents to the operator
	// actions API. It is a different credential from the read API token: a
	// read token cannot act, an action token cannot read. Secrets reach it as
	// bytes read from a mounted file by the caller, never from an environment
	// value. Required with ActionsURL; half a pair is a construction error.
	ActionsToken []byte
	// ActionsTimeout bounds each operator actions API request. Defaults to
	// 10s. It must stay under the console's own write deadline so a slow
	// action returns a rendered outcome rather than a dropped connection.
	ActionsTimeout time.Duration
	// OIDCIssuerURL is the OIDC provider's issuer URL. Required in oidc
	// mode; it must be an absolute http(s) URL with no userinfo, query, or
	// fragment.
	OIDCIssuerURL string
	// OIDCClientID is the OAuth2 client id registered at the provider.
	// Required in oidc mode.
	OIDCClientID string
	// OIDCClientSecret is the OAuth2 client secret. Required in oidc mode.
	// It reaches the console as bytes read from a mounted file by the
	// caller, never from an environment value.
	OIDCClientSecret []byte
	// OIDCRedirectURL is this deployment's external callback URL, registered
	// at the provider. Required in oidc mode; its path must equal the
	// console's fixed callback route (/auth/oidc/callback) exactly.
	OIDCRedirectURL string
	// OIDCAllowedSubjects is the subject allowlist: an empty list disables
	// the subject check, and a non-empty list admits only its subjects.
	OIDCAllowedSubjects []string
	// OIDCGroupClaim names the ID-token claim carrying groups. When set,
	// OIDCAllowedGroups must be non-empty and the claim's value must
	// intersect it.
	OIDCGroupClaim string
	// OIDCAllowedGroups are the allowed group values for OIDCGroupClaim.
	OIDCAllowedGroups []string
	// OIDCScopes are the OIDC scopes requested at the provider. Empty
	// defaults to openid, profile, and email; the resolved set must contain
	// openid.
	OIDCScopes []string
}

// Server is the console's HTTP server. Construct it with NewServer and serve
// Handler.
type Server struct {
	auth *Authenticator
	// version mirrors cfg.Version for the nav's version label.
	version string
	// loginTrustedProxies mirrors cfg.TrustedProxies; see loginClientKey.
	loginTrustedProxies []*net.IPNet
	backend             Backend
	contribute          *httpContributeClient
	minter              contributeMinter
	settled             contributeSettled
	// contributions reads one contribution's lifecycle status from the
	// contribution listener. Nil when no status backend is configured.
	contributions contributeStatusClient
	// forge composes outbound issue and pull-request links for the run
	// explorer. It is never nil; with no ForgeBaseURL configured it
	// composes nothing.
	forge *forgeLinks
	// actions posts guarded retry and soft-stop requests to the operator
	// actions API. Nil when no actions backend is configured, which renders
	// the run-detail controls as not configured.
	actions *httpActionsClient
	// oidc runs the authorization-code flow in oidc mode. Nil in every
	// other mode; its routes are registered only when it is set.
	oidc  *oidcFlow
	pages map[string]*template.Template
	mux   *http.ServeMux
}

// pageTemplates are the rendered pages; each is parsed together with the
// shared layout so {{define "content"}} stays page-local.
var pageTemplates = []string{"overview", "runs", "run", "run-action", "contribute", "contributions", "contribution", "login", "forbidden"}

// NewServer validates the configuration fail-closed and returns a console
// server. An invalid configuration is a construction error, never a runtime
// surprise.
func NewServer(cfg Config) (*Server, error) {
	auth, err := newAuthenticator(cfg)
	if err != nil {
		return nil, err
	}
	if cfg.BackendTimeout == 0 {
		cfg.BackendTimeout = 5 * time.Second
	}
	if (cfg.ContributeURL == "") != (len(cfg.ContributeToken) == 0) {
		return nil, errors.New("console: contribution admission requires both ContributeURL and ContributeToken")
	}
	var contribute *httpContributeClient
	if cfg.ContributeURL != "" {
		if cfg.ContributeTimeout <= 0 {
			cfg.ContributeTimeout = 20 * time.Second
		}
		var err error
		contribute, err = newHTTPContributeClient(cfg.ContributeURL, cfg.ContributeToken, cfg.ContributeTimeout)
		if err != nil {
			return nil, err
		}
	}
	if (cfg.ActionsURL == "") != (len(cfg.ActionsToken) == 0) {
		return nil, errors.New("console: operator actions require both ActionsURL and ActionsToken")
	}
	var actions *httpActionsClient
	if cfg.ActionsURL != "" {
		if cfg.ActionsTimeout <= 0 {
			cfg.ActionsTimeout = 10 * time.Second
		}
		actions, err = newHTTPActionsClient(cfg.ActionsURL, cfg.ActionsToken, cfg.ActionsTimeout)
		if err != nil {
			return nil, err
		}
	}
	pages, err := parsePages(content)
	if err != nil {
		return nil, fmt.Errorf("parse console templates: %w", err)
	}
	forge, err := newForgeLinks(cfg.ForgeBaseURL)
	if err != nil {
		return nil, err
	}
	s := &Server{
		auth:                auth,
		version:             cfg.Version,
		loginTrustedProxies: cfg.TrustedProxies,
		backend:             NewBackend(cfg.BackendURL, cfg.BackendToken, cfg.BackendTimeout),
		contribute:          contribute,
		actions:             actions,
		forge:               forge,
		pages:               pages,
	}
	if cfg.Mode == AuthModeOIDC {
		flow, err := newOIDCFlow(cfg, auth)
		if err != nil {
			return nil, err
		}
		flow.server = s
		s.oidc = flow
	}
	if cfg.ContributeStatusURL != "" {
		contributions, err := newHTTPContributeStatusClient(cfg.ContributeStatusURL, cfg.ContributeStatusToken)
		if err != nil {
			return nil, err
		}
		s.contributions = contributions
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /source", sourceoffer.Serve)
	mux.HandleFunc("GET /static/{path...}", s.handleStatic)
	mux.HandleFunc("GET /login", s.handleLogin)
	mux.HandleFunc("POST /login", s.handleLoginSubmit)
	mux.HandleFunc("POST /logout", s.handleLogout)
	if s.oidc != nil {
		mux.HandleFunc("GET /auth/oidc/start", s.oidc.startHandler)
		mux.HandleFunc("GET "+oidcCallbackPath, s.oidc.callbackHandler)
	}
	s.mux = mux
	// Authenticated pages; unauthenticated token-mode requests are sent to
	// /login, header-mode requests without the trusted header are refused.
	mux.HandleFunc("GET /{$}", s.requireOperator(s.handleOverview))
	mux.HandleFunc("GET /runs", s.requireOperator(s.handleRuns))
	mux.HandleFunc("GET /runs/{name}", s.requireOperator(s.handleRun))
	mux.HandleFunc("GET /runs/{name}/retry", s.requireOperator(s.handleRetryConfirm))
	mux.HandleFunc("POST /runs/{name}/retry", s.requireOperator(s.handleRetrySubmit))
	mux.HandleFunc("GET /runs/{name}/soft-stop", s.requireOperator(s.handleSoftStopConfirm))
	mux.HandleFunc("POST /runs/{name}/soft-stop", s.requireOperator(s.handleSoftStopSubmit))
	mux.HandleFunc("GET /contribute", s.requireOperator(s.handleContribute))
	mux.HandleFunc("POST /contribute", s.requireOperator(s.handleContributeSubmit))
	mux.HandleFunc("POST /contribute/new", s.requireOperator(s.handleContributeNew))
	mux.HandleFunc("GET /contributions", s.requireOperator(s.handleContributions))
	mux.HandleFunc("GET /contributions/{run}", s.requireOperator(s.handleContribution))
	return s, nil
}

// Handler returns the fully wired handler: security headers on every
// response, then the routes.
func (s *Server) Handler() http.Handler {
	return s.securityHeaders(s.mux)
}

// parsePages parses every page template against the shared layout. Each page
// is parsed into its own template set so the per-page "content" definition
// never collides with another page's. The shared funcs are attached to each
// set so page templates may call them.
func parsePages(fsys fs.FS) (map[string]*template.Template, error) {
	pages := make(map[string]*template.Template, len(pageTemplates))
	for _, name := range pageTemplates {
		tmpl, err := template.New(name).Funcs(pageFuncs).ParseFS(fsys, "templates/layout.html", "templates/"+name+".html")
		if err != nil {
			return nil, err
		}
		pages[name] = tmpl
	}
	return pages, nil
}

// handleHealth serves the unauthenticated liveness endpoint.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	fmt.Fprint(w, "ok")
}

// staticAssets is the explicit allowlist of embed paths served under
// /static/. The nested vendor layout means the route pattern no longer pins
// one segment, so this set is the pin: nothing else under static/ — the
// vendor PIN.json, manifest.json, and LICENSE included — is reachable over
// HTTP. Keys are request paths relative to /static/ and values are embed
// paths; adding a file means adding an entry here.
var staticAssets = map[string]string{
	"main.css":                                  "static/main.css",
	"theme-controls.js":                         "static/theme-controls.js",
	"vendor/misospace-ui/design/tokens.css":     "static/vendor/misospace-ui/design/tokens.css",
	"vendor/misospace-ui/design/primitives.css": "static/vendor/misospace-ui/design/primitives.css",
	"vendor/misospace-ui/design/theme.js":       "static/vendor/misospace-ui/design/theme.js",
}

// handleStatic serves only allowlisted static assets. A name outside the
// set — including any nested or empty path — is a 404 and never reaches the
// filesystem.
func (s *Server) handleStatic(w http.ResponseWriter, r *http.Request) {
	embedPath, ok := staticAssets[r.PathValue("path")]
	if !ok {
		http.NotFound(w, r)
		return
	}
	http.ServeFileFS(w, r, content, embedPath)
}

// handleOverview renders the namespace overview over the read API's
// summary, lane, and source projections. It lives in overview.go.

// handleLogin renders the sign-in page: the token form in token mode, the
// provider sign-in affordance in oidc mode. In header mode there is nothing
// to sign in to: identity comes from the trusted proxy, so the page redirects
// to the overview.
func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	if s.auth.mode == AuthModeHeader {
		http.Redirect(w, r, "/", http.StatusSeeOther)
		return
	}
	if _, ok := s.auth.SessionFromRequest(r); ok {
		http.Redirect(w, r, "/", http.StatusSeeOther)
		return
	}
	data := s.pageData(r, "Sign in", "")
	s.render(w, http.StatusOK, "login", data)
}

// handleLoginSubmit exchanges an operator token for a session cookie. The
// login POST verifies a CSRF token only when the request already carries a
// session — the groundwork path — and always fails closed on a bad token:
// no cookie is set and the form re-renders. Once a client hits the
// failed-login limit its attempts are refused with 429 + Retry-After and the
// form re-renders with the wait, before the token is compared at all (#889).
// The retry check, the CSRF gate, the comparison, and the accounting run in
// that order as one serialized step per client key, so concurrent requests
// behind one key cannot race past the limit. A throttled request that also
// carries a bad CSRF token is answered 429, not 403: the throttle answers
// first, and neither answer mints a session. Rendering stays outside it.
func (s *Server) handleLoginSubmit(w http.ResponseWriter, r *http.Request) {
	if s.auth.mode == AuthModeHeader {
		http.Redirect(w, r, "/", http.StatusSeeOther)
		return
	}
	if s.auth.mode == AuthModeOIDC {
		// The token form has no meaning in oidc mode: no token is compared
		// and no session is minted under any circumstance.
		http.Redirect(w, r, "/login", http.StatusSeeOther)
		return
	}
	if err := r.ParseForm(); err != nil {
		http.Error(w, "bad form", http.StatusBadRequest)
		return
	}
	key := s.loginClientKey(r)
	// When a session already exists, its CSRF token must verify before the
	// request may mint another one. The gate runs inside the serialized
	// login step, after the retry check, so a throttled client never
	// reaches it.
	var csrfGate func() bool
	if sessionID, ok := s.auth.SessionFromRequest(r); ok {
		csrf := r.PostFormValue("csrf")
		csrfGate = func() bool { return csrfVerify(s.auth.key, sessionID, csrf) }
	}
	result, cookie, retry := s.auth.loginAttempt(key, r.PostFormValue("token"), csrfGate)
	switch result {
	case loginThrottled:
		seconds := int64(math.Ceil(retry.Seconds()))
		w.Header().Set("Retry-After", strconv.FormatInt(seconds, 10))
		data := s.pageData(r, "Sign in", "")
		data.LoginError = "Too many failed sign-in attempts. Try again in " + humanDuration(&seconds) + "."
		s.render(w, http.StatusTooManyRequests, "login", data)
	case loginCSRFRejected:
		http.Error(w, "forbidden", http.StatusForbidden)
	case loginBadToken:
		data := s.pageData(r, "Sign in", "")
		data.LoginError = "That token was not accepted."
		s.render(w, http.StatusUnauthorized, "login", data)
	case loginAccepted:
		http.SetCookie(w, cookie)
		http.Redirect(w, r, "/", http.StatusSeeOther)
	}
}

// loginClientKey keys the throttle on the TCP peer, or, when the peer is a
// named proxy, on the rightmost X-Forwarded-For hop that is not one. The scan
// runs right to left, so hops a client prepends cannot move its own key.
// Repeated header fields form one ordered list (RFC 7230 3.2.2), so every
// field is scanned, not just the first. The key is the canonical address, so
// alternate spellings of one client share one bucket.
func (s *Server) loginClientKey(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	if len(s.loginTrustedProxies) == 0 {
		return host
	}
	peer := net.ParseIP(strings.SplitN(host, "%", 2)[0])
	if peer == nil || !ipInProxies(peer, s.loginTrustedProxies) {
		return host
	}
	var hops []string
	for _, field := range r.Header.Values("X-Forwarded-For") {
		hops = append(hops, strings.Split(field, ",")...)
	}
	for i := len(hops) - 1; i >= 0; i-- {
		ip := parseForwardedHop(hops[i])
		if ip == nil {
			break
		}
		if !ipInProxies(ip, s.loginTrustedProxies) {
			return ip.String()
		}
	}
	return host
}

// parseForwardedHop parses one X-Forwarded-For element: a bare address,
// optionally bracketed (IPv6) and with a zone id dropped.
func parseForwardedHop(hop string) net.IP {
	hop = strings.TrimSpace(hop)
	hop = strings.TrimSuffix(strings.TrimPrefix(hop, "["), "]")
	if zone := strings.IndexByte(hop, '%'); zone >= 0 {
		hop = hop[:zone]
	}
	return net.ParseIP(hop)
}

func ipInProxies(ip net.IP, proxies []*net.IPNet) bool {
	for _, proxy := range proxies {
		if proxy.Contains(ip) {
			return true
		}
	}
	return false
}

// handleLogout destroys the session. The POST must carry the session's CSRF
// token; in header mode there is no session to destroy and no CSRF material,
// so the handler simply redirects.
func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	if s.auth.mode == AuthModeHeader {
		http.Redirect(w, r, "/login", http.StatusSeeOther)
		return
	}
	sessionID, ok := s.auth.SessionFromRequest(r)
	if !ok {
		http.Redirect(w, r, "/login", http.StatusSeeOther)
		return
	}
	if !csrfVerify(s.auth.key, sessionID, r.PostFormValue("csrf")) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	s.auth.Logout(sessionID)
	http.SetCookie(w, s.auth.expiredCookie())
	http.SetCookie(w, s.auth.expiredContributeIntentCookie())
	http.SetCookie(w, s.forgetContributeHistory())
	http.Redirect(w, r, "/login", http.StatusSeeOther)
}

// pageData is the flat view every page template renders. Pages read only the
// fields they care about.
type pageData struct {
	Title string
	// Active names the highlighted nav entry: "overview", "runs", or
	// "contributions".
	Active string
	// Version is the build version the nav renders after the links; empty
	// renders no label.
	Version string
	// Authenticated reports whether the request carried a recognized
	// operator identity; it gates the sign-out form.
	Authenticated bool
	// CSRF is the current session's CSRF token, empty in header mode.
	CSRF string
	// LoginError carries the rejected-login message.
	LoginError string
	// OIDCSignIn reports that the console authenticates through an OIDC
	// provider; the login page renders the provider sign-in affordance
	// instead of the token form.
	OIDCSignIn bool
	// BackendErr is the backend probe error, empty when healthy or when no
	// backend is configured.
	BackendErr string
	// RunName is the validated requested run name on the detail page.
	RunName     string
	Run         *RunDetailResult
	RunErr      string
	RunNotFound bool

	// Run detail actions. ActionsEnabled reports that the operator actions
	// API is configured; the controls render as not configured when it is
	// false. CanRetry and CanSoftStop are the gated affordances the detail
	// page offers as links to a confirmation step — display only. Retry also
	// respects the durable retry record: a run that already launched its one
	// replacement is not offered a retry the action API would categorically
	// refuse. RetryRequeued reports that posture so the page can say why no
	// action applies. The action API remains the sole authority on eligibility
	// and answers authoritatively regardless of what the page showed.
	ActionsEnabled bool
	CanRetry       bool
	CanSoftStop    bool
	RetryRequeued  bool

	// Overview page view. Only the overview page populates these.

	// Overview is the decoded namespace summary; nil when OverviewErr is set.
	Overview *OverviewResult
	// OverviewErr replaces the whole page body with one state message when
	// the namespace summary could not be read: an outage never renders as
	// an empty namespace.
	OverviewErr string
	// Lanes / Sources are the per-entity health rows and LanesTruncated /
	// SourcesTruncated state that the scan behind them hit the read API's
	// fetch cap; LanesErr / SourcesErr replace only their own section when
	// that one list could not be read.
	Lanes            []LaneRow
	LanesTruncated   bool
	LanesErr         string
	Sources          []SourceRow
	SourcesTruncated bool
	SourcesErr       string
	// PhaseRows are the run-phase chips in lifecycle order; ConditionRows
	// list the allowlisted condition backlog.
	PhaseRows     []PhaseCount
	ConditionRows []LabeledCount
	// RefreshSeconds is the meta-refresh interval for the page. Zero means
	// no auto-refresh: the overview sets it only when there is a backend
	// worth polling (slowly when healthy, slower on a backend error, never
	// when the backend is unconfigured).
	RefreshSeconds int

	// Run explorer view. Only the runs page populates these; every other
	// page leaves them at their zero value, which the runs template is the
	// only one that reads.

	// Runs are the current page's rows (may be empty — an empty page is a
	// valid result, distinct from RunsErr, which means no data could be
	// shown).
	Runs []runsRowView
	// RunsErr is a non-empty operator-facing state message that replaces
	// the table: the explorer is unconfigured, the read API is unreachable
	// or refused the token, or the submitted filters are invalid.
	RunsErr string
	// Filter echoes the current (validated) filter back into the form.
	Filter RunsFilter
	// PhaseOptions, ModeOptions, and AttemptOptions are the phase, work-mode,
	// and attempt-class dropdowns; PageSizes is the page-size dropdown,
	// always including the active page size.
	PhaseOptions   []string
	ModeOptions    []string
	AttemptOptions []string
	PageSizes      []int
	// PageSize is the page size actually in effect, for the dropdown.
	PageSize int
	// PageNumber is the 1-based page number shown to the operator.
	PageNumber int
	// Total is the cheap count from the read API (a floor once filtered,
	// a window when Truncated).
	Total     int
	More      bool
	Truncated bool
	// Filtered is true when any filter is active (drives a clear-filters
	// affordance and the "matching filters" note).
	Filtered bool
	// PrevURL / NextURL are pre-built, filter-preserving pagination links.
	// Empty means no such page.
	PrevURL string
	NextURL string
}

// pageData builds the view for a page, resolving the authenticated state for
// the request's mode.
func (s *Server) pageData(r *http.Request, title, active string) pageData {
	data := pageData{Title: title, Active: active, Version: s.version}
	data.OIDCSignIn = s.auth.mode == AuthModeOIDC
	if sessionID, ok := s.auth.sessionAndIdentity(r); ok {
		data.Authenticated = true
		if s.auth.mode == AuthModeToken || s.auth.mode == AuthModeOIDC {
			data.CSRF = csrfToken(s.auth.key, sessionID)
		}
	}
	return data
}

// renderOIDCLoginError re-renders the login page with one generic error;
// the OIDC flow's failures never carry provider-supplied text or token
// material into the page.
func (s *Server) renderOIDCLoginError(w http.ResponseWriter, r *http.Request, message string) {
	data := s.pageData(r, "Sign in", "")
	data.LoginError = message
	s.render(w, http.StatusBadRequest, "login", data)
}

// render executes the page through the shared layout. Pages carry their
// own view struct; the layout reads only the fields its chrome needs
// (title, active nav, authentication, refresh), which every page view
// provides.
func (s *Server) render(w http.ResponseWriter, status int, page string, data any) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	s.renderBody(w, page, data)
}

// renderBody executes the page template against the response body. Callers
// use it directly only after they already committed the status line and
// headers: the contribution submit path flushes the intent cookie before the
// admission call so a lost response cannot orphan the attempt's key.
func (s *Server) renderBody(w http.ResponseWriter, page string, data any) {
	if err := s.pages[page].ExecuteTemplate(w, "layout", data); err != nil {
		// Headers are already sent; the partial response is the best a
		// server-rendered page can do. The write error surfaces on the
		// connection.
		return
	}
}

// requireOperator guards an authenticated page: token mode redirects
// unauthenticated requests to /login; header mode refuses them with the
// forbidden page. The console must only be reachable from the trusted proxy
// that strips/sets the trusted header (docs/operator-console.md).
func (s *Server) requireOperator(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if _, ok := s.auth.sessionAndIdentity(r); ok {
			next(w, r)
			return
		}
		if s.auth.mode == AuthModeToken || s.auth.mode == AuthModeOIDC {
			http.Redirect(w, r, "/login", http.StatusSeeOther)
			return
		}
		s.render(w, http.StatusForbidden, "forbidden", pageData{Title: "Forbidden"})
	}
}

// securityHeaders applies the fixed header posture to every response. The
// no-store cache directive applies to everything but the stylesheet, which
// carries no authenticated material.
func (s *Server) securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; form-action 'self'; base-uri 'self'")
		h.Set("X-Frame-Options", "DENY")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		if !strings.HasPrefix(r.URL.Path, "/static/") {
			h.Set("Cache-Control", "no-store")
		}
		next.ServeHTTP(w, r)
	})
}
