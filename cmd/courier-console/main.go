// Command courier-console is the standalone Courier operator console: a
// small, server-rendered UI for authenticated operators. It is deliberately
// independent of the manager — it never talks to the Kubernetes API, and it
// reads the operator read API for the run explorer instead. Secrets are read
// from files (mounted Secret volumes), never from environment values; all
// server logic lives in internal/console.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/misospace/courier/internal/console"
)

const defaultBind = ":8084"

// version is the console's build version, shown in the nav after the links.
// Release builds inject it with -ldflags "-X main.version=<tag>"; "dev" is
// the local-build default.
var version = "dev"

func main() {
	if err := runArgs(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// serverTimeouts bound request and connection resources: a public-ish
// listener without them lets slow or idle clients pin goroutines and file
// descriptors. ReadTimeout bounds reading a whole request; WriteTimeout
// covers the write side and stays generous around the handler's bounded
// backend requests (backend-timeout defaults to 5s and bounds both the health
// probe and a run-explorer projection fetch); the console's handlers are small
// form posts and rendered pages.
const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second
	writeTimeout      = 30 * time.Second
	idleTimeout       = 90 * time.Second
)

// defaultBackendTimeout is the default bound on each backend request (the
// health probe and a run-explorer fetch). The test for the write bound pins
// against this same constant.
const defaultBackendTimeout = 5 * time.Second
const defaultContributeTimeout = 20 * time.Second
const defaultActionsTimeout = 10 * time.Second

func runArgs(args []string) error {
	bind, cfg, err := parseFlags(args)
	if err != nil {
		return err
	}
	cfg.Version = version
	server, err := console.NewServer(cfg)
	if err != nil {
		return fmt.Errorf("courier-console: %w", err)
	}
	if notice := loginThrottleNotice(cfg); notice != "" {
		log.Printf("courier-console: %s", notice)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	httpServer := newHTTPServer(bind, server.Handler())
	errCh := make(chan error, 1)
	go func() {
		log.Printf("courier-console listening on %s (auth mode %s)", bind, cfg.Mode)
		errCh <- httpServer.ListenAndServe()
	}()
	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("courier-console: %w", err)
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("courier-console shutdown: %w", err)
		}
		return nil
	}
}

// newHTTPServer builds the console's bounded listener. It is separate from
// runArgs so the timeout posture is testable without opening a socket.
func newHTTPServer(bind string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              bind,
		Handler:           handler,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}
}

// loginThrottleNotice returns the startup warning for a console whose
// per-client limits still key on the TCP peer: behind a proxy every client
// shares one bucket until --trusted-proxy names it. The token-mode throttle
// can opt out; the oidc pending table cannot, because its bound is
// structural, not the failure throttle.
func loginThrottleNotice(cfg console.Config) string {
	if len(cfg.TrustedProxies) != 0 {
		return ""
	}
	switch cfg.Mode {
	case console.AuthModeToken:
		if cfg.DisableLoginRateLimit {
			return ""
		}
	case console.AuthModeOIDC:
	default:
		return ""
	}
	return "per-client limits (login failures, pending OIDC sign-ins) key on the TCP peer, so behind a proxy every client shares one bucket; name the proxy with --trusted-proxy"
}

// parseFlags builds the server configuration from the command line. Secrets
// come from files only: each flag names a file the deployment mounts from a
// Secret. A missing or unreadable file is fatal.
func parseFlags(args []string) (string, console.Config, error) {
	flags := flag.NewFlagSet("courier-console", flag.ContinueOnError)
	var bind, authMode, sessionKeyFile, operatorTokensFile, trustedHeader, backendURL string
	var contributeURL, contributeStatusURL, contributeTokenFile, contributeStatusTokenFile, readAPITokenFile string
	var actionsURL, actionsTokenFile string
	var forgeBaseURL string
	var oidcIssuer, oidcClientID, oidcClientSecretFile, oidcCallbackURL string
	var oidcAllowedSubjects, oidcGroupClaim, oidcAllowedGroups, oidcScopes string
	var backendTimeout, contributeTimeout, actionsTimeout time.Duration
	var cookieSecure, loginRateLimit bool
	var loginFailureLimit int
	var loginFailureWindow time.Duration
	var trustedProxy string
	flags.StringVar(&bind, "bind", defaultBind, "listen address")
	flags.StringVar(&authMode, "auth-mode", string(console.AuthModeToken), "authentication mode: token, header, or oidc")
	flags.StringVar(&sessionKeyFile, "session-key-file", "", "file holding the HMAC session-signing key (required in token mode)")
	flags.StringVar(&operatorTokensFile, "operator-tokens-file", "", "file holding newline-separated accepted operator tokens (required in token mode)")
	flags.StringVar(&trustedHeader, "trusted-header", "", "trusted upstream identity header (required in header mode)")
	flags.StringVar(&backendURL, "backend-url", "", "base URL of the operator read API; empty renders the backend-unavailable states")
	flags.StringVar(&forgeBaseURL, "forge-base-url", "", "this deployment's forge origin (for example https://github.com) used to link run rows to their issue and pull request; empty renders plain numbers and composes no outbound link; must be an http(s) origin with no path, query, fragment, or userinfo")
	flags.StringVar(&readAPITokenFile, "readapi-token-file", "", "file holding the read API bearer token that enables the run explorer; empty leaves the explorer off")
	flags.StringVar(&contributeStatusURL, "contribute-status-url", "", "base URL of the contribution status API (GET /v1/contributions/<run> on the contribution listener); empty renders the contribution pages' not-configured state")
	flags.StringVar(&contributeStatusTokenFile, "contribute-status-token-file", "", "file holding the contribution status-read bearer token; required with --contribute-status-url, and it authenticates status reads only")
	flags.DurationVar(&backendTimeout, "backend-timeout", defaultBackendTimeout, "timeout for each operator read API request (the health probe and the run explorer)")
	flags.StringVar(&contributeURL, "contribute-url", "", "base URL of the contribution admission API")
	flags.StringVar(&contributeTokenFile, "contribute-token-file", "", "file holding the contribution admission bearer token")
	flags.DurationVar(&contributeTimeout, "contribute-timeout", defaultContributeTimeout, "contribution admission timeout")
	flags.StringVar(&actionsURL, "actions-url", "", "base URL of the operator actions API (POST /v1/runs/<run>/retry and /soft-stop on the operator-api listener); empty leaves the guarded run controls off")
	flags.StringVar(&actionsTokenFile, "actions-token-file", "", "file holding the operator actions API bearer token; required with --actions-url, and it authenticates actions only")
	flags.DurationVar(&actionsTimeout, "actions-timeout", defaultActionsTimeout, "operator actions API request timeout")
	flags.BoolVar(&cookieSecure, "cookie-secure", true, "set the Secure attribute on session cookies; false is an explicit opt-out for a console reachable only over plaintext the operator controls")
	flags.BoolVar(&loginRateLimit, "login-rate-limit", true, "throttle failed operator-token login attempts per client; false is an explicit opt-out for a console whose trusted proxy already throttles them")
	flags.IntVar(&loginFailureLimit, "login-rate-limit-attempts", console.DefaultLoginFailureLimit, "wrong token attempts one client may make per window before POST /login is refused; 1..1000")
	flags.DurationVar(&loginFailureWindow, "login-rate-limit-window", console.DefaultLoginFailureWindow, "fixed window the failed-login count lives in; 1s..24h")
	flags.StringVar(&trustedProxy, "trusted-proxy", "", "comma-separated CIDRs or bare IPs whose connections may carry X-Forwarded-For for the login throttle; list only proxies that strip a client-supplied header or append your real peer; ignored in header mode")
	flags.StringVar(&oidcIssuer, "oidc-issuer", "", "OIDC issuer URL (required in oidc mode)")
	flags.StringVar(&oidcClientID, "oidc-client-id", "", "OAuth2 client id registered at the OIDC provider (required in oidc mode)")
	flags.StringVar(&oidcClientSecretFile, "oidc-client-secret-file", "", "file holding the OIDC client secret (required in oidc mode)")
	flags.StringVar(&oidcCallbackURL, "oidc-callback-url", "", "this deployment's external OIDC callback URL, registered at the provider; its path must be /auth/oidc/callback (required in oidc mode)")
	flags.StringVar(&oidcAllowedSubjects, "oidc-allowed-subjects", "", "comma-separated OIDC subjects allowed to sign in")
	flags.StringVar(&oidcGroupClaim, "oidc-group-claim", "", "ID-token claim name carrying groups; requires --oidc-allowed-groups")
	flags.StringVar(&oidcAllowedGroups, "oidc-allowed-groups", "", "comma-separated allowed group values; required with --oidc-group-claim")
	flags.StringVar(&oidcScopes, "oidc-scopes", "openid,profile,email", "comma-separated OIDC scopes; the set must include openid")
	if err := flags.Parse(args); err != nil {
		return "", console.Config{}, err
	}
	proxies, err := parseTrustedProxies(trustedProxy)
	if err != nil {
		return "", console.Config{}, err
	}
	if loginFailureLimit == 0 || loginFailureWindow == 0 {
		return "", console.Config{}, errors.New("courier-console --login-rate-limit-attempts and --login-rate-limit-window must not be zero; omit them for the defaults")
	}
	if (contributeURL == "") != (contributeTokenFile == "") {
		return "", console.Config{}, errors.New("courier-console contribution admission requires both --contribute-url and --contribute-token-file")
	}
	if contributeTimeout <= 0 || contributeTimeout >= writeTimeout {
		return "", console.Config{}, fmt.Errorf("courier-console --contribute-timeout must be greater than zero and less than %s so the console write deadline can return the admission result", writeTimeout)
	}
	if (actionsURL == "") != (actionsTokenFile == "") {
		return "", console.Config{}, errors.New("courier-console operator actions require both --actions-url and --actions-token-file")
	}
	// The solo bound is the legacy sanity check on the flag itself: the
	// actions timeout must be positive and fit inside the write deadline even
	// when the guard is off.
	if actionsTimeout <= 0 || actionsTimeout >= writeTimeout {
		return "", console.Config{}, fmt.Errorf("courier-console --actions-timeout must be greater than zero and less than %s so the console write deadline can return the action result", writeTimeout)
	}
	// The combined bound applies only when actions are configured: with the
	// guard off the timeout rides no request path, so a read-only console
	// with a long backend timeout still starts. With it on, the submit reads
	// the run fresh before recording the action, so both call budgets share
	// the write deadline; zero backend means the server-side default.
	if actionsURL != "" {
		readBudget := backendTimeout
		if readBudget <= 0 {
			readBudget = defaultBackendTimeout
		}
		if actionsTimeout+readBudget >= writeTimeout {
			return "", console.Config{}, fmt.Errorf("courier-console --actions-timeout must be greater than zero and, together with --backend-timeout, less than %s so the console write deadline can return the action result after the submit's fresh run read", writeTimeout)
		}
	}
	cfg := console.Config{
		Mode:                  console.AuthMode(authMode),
		TrustedHeader:         trustedHeader,
		BackendURL:            backendURL,
		ForgeBaseURL:          forgeBaseURL,
		BackendTimeout:        backendTimeout,
		ContributeURL:         contributeURL,
		ContributeTimeout:     contributeTimeout,
		ContributeStatusURL:   contributeStatusURL,
		ActionsURL:            actionsURL,
		ActionsTimeout:        actionsTimeout,
		InsecureCookies:       !cookieSecure,
		DisableLoginRateLimit: !loginRateLimit,
		LoginFailureLimit:     loginFailureLimit,
		LoginFailureWindow:    loginFailureWindow,
		TrustedProxies:        proxies,
	}
	if contributeTokenFile != "" {
		token, err := readTrimmedFile(contributeTokenFile)
		if err != nil {
			return "", console.Config{}, err
		}
		cfg.ContributeToken = token
	}
	switch cfg.Mode {
	case console.AuthModeToken:
		if sessionKeyFile == "" || operatorTokensFile == "" {
			return "", console.Config{}, errors.New("courier-console token mode requires --session-key-file and --operator-tokens-file")
		}
		sessionKey, err := readTrimmedFile(sessionKeyFile)
		if err != nil {
			return "", console.Config{}, err
		}
		tokens, err := readTokensFile(operatorTokensFile)
		if err != nil {
			return "", console.Config{}, err
		}
		cfg.SessionKey = sessionKey
		cfg.OperatorTokens = tokens
	case console.AuthModeHeader:
		if trustedHeader == "" {
			return "", console.Config{}, errors.New("courier-console header mode requires --trusted-header")
		}
	case console.AuthModeOIDC:
		if sessionKeyFile == "" {
			return "", console.Config{}, errors.New("courier-console oidc mode requires --session-key-file")
		}
		if oidcIssuer == "" || oidcClientID == "" || oidcClientSecretFile == "" || oidcCallbackURL == "" {
			return "", console.Config{}, errors.New("courier-console oidc mode requires --oidc-issuer, --oidc-client-id, --oidc-client-secret-file, and --oidc-callback-url")
		}
		allowedSubjects, err := parseOIDCStringList("--oidc-allowed-subjects", oidcAllowedSubjects)
		if err != nil {
			return "", console.Config{}, err
		}
		allowedGroups, err := parseOIDCStringList("--oidc-allowed-groups", oidcAllowedGroups)
		if err != nil {
			return "", console.Config{}, err
		}
		scopes, err := parseOIDCStringList("--oidc-scopes", oidcScopes)
		if err != nil {
			return "", console.Config{}, err
		}
		if oidcGroupClaim != "" && len(allowedGroups) == 0 {
			return "", console.Config{}, errors.New("courier-console --oidc-group-claim requires --oidc-allowed-groups")
		}
		if len(allowedSubjects) == 0 && oidcGroupClaim == "" {
			return "", console.Config{}, errors.New("courier-console oidc mode requires an authorization source: --oidc-allowed-subjects, or --oidc-group-claim with --oidc-allowed-groups")
		}
		sessionKey, err := readTrimmedFile(sessionKeyFile)
		if err != nil {
			return "", console.Config{}, err
		}
		clientSecret, err := readTrimmedFile(oidcClientSecretFile)
		if err != nil {
			return "", console.Config{}, err
		}
		cfg.SessionKey = sessionKey
		cfg.OIDCIssuerURL = oidcIssuer
		cfg.OIDCClientID = oidcClientID
		cfg.OIDCClientSecret = clientSecret
		cfg.OIDCRedirectURL = oidcCallbackURL
		cfg.OIDCAllowedSubjects = allowedSubjects
		cfg.OIDCGroupClaim = oidcGroupClaim
		cfg.OIDCAllowedGroups = allowedGroups
		cfg.OIDCScopes = scopes
	default:
		return "", console.Config{}, fmt.Errorf("courier-console: unknown --auth-mode %q (want token, header, or oidc)", authMode)
	}
	if readAPITokenFile != "" {
		token, err := readTrimmedFile(readAPITokenFile)
		if err != nil {
			return "", console.Config{}, err
		}
		cfg.BackendToken = token
	}
	if (contributeStatusURL == "") != (contributeStatusTokenFile == "") {
		return "", console.Config{}, errors.New("courier-console contribution status reads require both --contribute-status-url and --contribute-status-token-file")
	}
	if contributeStatusTokenFile != "" {
		token, err := readTrimmedFile(contributeStatusTokenFile)
		if err != nil {
			return "", console.Config{}, err
		}
		cfg.ContributeStatusToken = token
	}
	if actionsTokenFile != "" {
		token, err := readTrimmedFile(actionsTokenFile)
		if err != nil {
			return "", console.Config{}, err
		}
		cfg.ActionsToken = token
	}
	return bind, cfg, nil
}

// parseOIDCStringList splits a comma-separated flag value, trimming spaces
// around entries. An entry that is empty after trimming is fatal: the lists
// are allowlists, and a silent drop would widen or narrow them without the
// operator saying so.
func parseOIDCStringList(flagName, list string) ([]string, error) {
	if list == "" {
		return nil, nil
	}
	var entries []string
	for _, entry := range strings.Split(list, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			return nil, fmt.Errorf("courier-console: %s carries an empty entry", flagName)
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

// parseTrustedProxies parses the comma-separated CIDR-or-IP list for the
// login throttle's selective X-Forwarded-For trust.
func parseTrustedProxies(list string) ([]*net.IPNet, error) {
	var nets []*net.IPNet
	for _, entry := range strings.Split(list, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if _, parsed, err := net.ParseCIDR(entry); err == nil {
			nets = append(nets, parsed)
			continue
		}
		if ip := net.ParseIP(entry); ip != nil {
			nets = append(nets, singleAddressNet(ip))
			continue
		}
		return nil, fmt.Errorf("courier-console: --trusted-proxy entry %q is not an IP or CIDR", entry)
	}
	return nets, nil
}

func singleAddressNet(ip net.IP) *net.IPNet {
	mask := net.CIDRMask(128, 128)
	if ip.To4() != nil {
		mask = net.CIDRMask(32, 32)
	}
	return &net.IPNet{IP: ip.Mask(mask), Mask: mask}
}

// readTrimmedFile reads the whole file and trims surrounding whitespace, so
// a Secret key's trailing newline never becomes part of the key.
func readTrimmedFile(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("courier-console: read %s: %w", path, err)
	}
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return nil, fmt.Errorf("courier-console: %s is empty", path)
	}
	return []byte(trimmed), nil
}

// readTokensFile parses newline-separated accepted operator tokens. Blank
// lines and surrounding whitespace are dropped; an empty file is fatal
// because a console that accepts no token can only be dead weight.
func readTokensFile(path string) ([][]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("courier-console: read %s: %w", path, err)
	}
	var tokens [][]byte
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		tokens = append(tokens, []byte(line))
	}
	if len(tokens) == 0 {
		return nil, fmt.Errorf("courier-console: %s carries no operator tokens", path)
	}
	return tokens, nil
}
