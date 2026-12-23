package main

import (
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/misospace/courier/internal/console"
)

// TestRunArgsFailsClosed covers the binary's flag validation: an incomplete
// or unknown configuration is a construction error, never a half-listening
// console.
func TestRunArgsFailsClosed(t *testing.T) {
	dir := t.TempDir()
	sessionKeyFile := filepath.Join(dir, "session-key")
	tokensFile := filepath.Join(dir, "tokens")
	if err := os.WriteFile(sessionKeyFile, []byte("key-material\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tokensFile, []byte("token-material\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "token mode without secrets",
			args: []string{"--auth-mode=token"},
			want: "requires --session-key-file and --operator-tokens-file",
		},
		{
			name: "token mode with a missing session key file",
			args: []string{"--session-key-file=" + filepath.Join(dir, "absent"), "--operator-tokens-file=" + tokensFile},
			want: "read",
		},
		{
			name: "token mode with a missing tokens file",
			args: []string{"--session-key-file=" + sessionKeyFile, "--operator-tokens-file=" + filepath.Join(dir, "absent")},
			want: "read",
		},
		{
			name: "header mode without a trusted header",
			args: []string{"--auth-mode=header"},
			want: "requires --trusted-header",
		},
		{
			name: "unknown auth mode",
			args: []string{"--auth-mode=cookie"},
			want: `unknown --auth-mode "cookie"`,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			err := runArgs(testCase.args)
			if err == nil {
				t.Fatalf("runArgs(%q) = nil, want an error naming %q", testCase.args, testCase.want)
			}
			if !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("runArgs(%q) error = %v, want it to name %q", testCase.args, err, testCase.want)
			}
		})
	}
}

// TestContributionFlags covers contribution flag pairing and file loading.
func TestContributionFlags(t *testing.T) {
	dir := t.TempDir()
	sessionKeyFile := filepath.Join(dir, "session-key")
	tokensFile := filepath.Join(dir, "tokens")
	contributionTokenFile := filepath.Join(dir, "contribute-token")
	for path, value := range map[string]string{sessionKeyFile: "key", tokensFile: "operator", contributionTokenFile: " admission-token\n"} {
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	base := []string{"--session-key-file=" + sessionKeyFile, "--operator-tokens-file=" + tokensFile}
	for _, args := range [][]string{{"--contribute-url=http://example.test"}, {"--contribute-token-file=" + contributionTokenFile}} {
		_, _, err := parseFlags(append(append([]string{}, base...), args...))
		if err == nil || !strings.Contains(err.Error(), "--contribute-url and --contribute-token-file") {
			t.Fatalf("pair args %v error = %v", args, err)
		}
	}
	_, cfg, err := parseFlags(append(append([]string{}, base...), "--contribute-url=https://example.test/", "--contribute-token-file="+contributionTokenFile, "--contribute-timeout=3s"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ContributeURL != "https://example.test/" || string(cfg.ContributeToken) != "admission-token" || cfg.ContributeTimeout != 3*time.Second {
		t.Fatalf("contribution config = %#v", cfg)
	}
	for _, timeout := range []string{"0s", "30s", "31s"} {
		_, _, err := parseFlags(append(append([]string{}, base...), "--contribute-timeout="+timeout))
		if err == nil || !strings.Contains(err.Error(), "less than 30s") {
			t.Errorf("timeout %s error = %v", timeout, err)
		}
	}
}

// TestHTTPServerTimeouts pins the bounded-listener posture of the console's
// http.Server: every listener timeout is set, and the write bound outlives
// the default backend probe a page render may take.
func TestHTTPServerTimeouts(t *testing.T) {
	srv := newHTTPServer(defaultBind, http.NewServeMux())
	for _, tc := range []struct {
		name    string
		timeout time.Duration
	}{
		{"ReadHeaderTimeout", srv.ReadHeaderTimeout},
		{"ReadTimeout", srv.ReadTimeout},
		{"WriteTimeout", srv.WriteTimeout},
		{"IdleTimeout", srv.IdleTimeout},
	} {
		if tc.timeout <= 0 {
			t.Errorf("%s = %v, want a bounded timeout", tc.name, tc.timeout)
		}
	}
	if srv.WriteTimeout <= defaultBackendTimeout {
		t.Errorf("WriteTimeout %v must outlive the %v default backend probe", srv.WriteTimeout, defaultBackendTimeout)
	}
}

// TestParseFlagsCookiePosture pins the binary's cookie posture plumbing:
// the default mints Secure session cookies, and --cookie-secure=false is
// the only opt-out. The console listener is plaintext HTTP in every
// supported deployment, so the posture must not depend on the listener.
func TestParseFlagsCookiePosture(t *testing.T) {
	dir := t.TempDir()
	sessionKeyFile := filepath.Join(dir, "session-key")
	tokensFile := filepath.Join(dir, "tokens")
	if err := os.WriteFile(sessionKeyFile, []byte("key-material\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tokensFile, []byte("token-material\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := []string{"--session-key-file=" + sessionKeyFile, "--operator-tokens-file=" + tokensFile}

	bind, cfg, err := parseFlags(base)
	if err != nil {
		t.Fatal(err)
	}
	if bind != defaultBind {
		t.Fatalf("default bind = %q, want %q", bind, defaultBind)
	}
	if cfg.InsecureCookies {
		t.Fatal("default cookie posture is insecure")
	}

	bind, cfg, err = parseFlags(append(base, "--cookie-secure=false", "--bind=:9099"))
	if err != nil {
		t.Fatal(err)
	}
	if bind != ":9099" {
		t.Fatalf("bind = %q, want :9099", bind)
	}
	if !cfg.InsecureCookies {
		t.Fatal("--cookie-secure=false did not opt out of the Secure posture")
	}
}

// TestParseFlagsForgeBaseURL pins the --forge-base-url plumbing (#885): the
// default is empty (no outbound forge links), and the flag carries the
// deployment's forge origin into the config verbatim. Shape validation is the
// console package's job at NewServer, so parseFlags only plumbs the string.
func TestParseFlagsForgeBaseURL(t *testing.T) {
	dir := t.TempDir()
	sessionKeyFile := filepath.Join(dir, "session-key")
	tokensFile := filepath.Join(dir, "tokens")
	if err := os.WriteFile(sessionKeyFile, []byte("key-material\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tokensFile, []byte("token-material\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := []string{"--session-key-file=" + sessionKeyFile, "--operator-tokens-file=" + tokensFile}

	_, cfg, err := parseFlags(base)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ForgeBaseURL != "" {
		t.Fatalf("default forge base URL = %q, want empty (no outbound links)", cfg.ForgeBaseURL)
	}

	_, cfg, err = parseFlags(append(base, "--forge-base-url=https://github.com"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ForgeBaseURL != "https://github.com" {
		t.Fatalf("forge base URL = %q, want https://github.com", cfg.ForgeBaseURL)
	}
}

// TestParseFlagsLoginRateLimit pins the throttle plumbing (#889): the
// default throttles failed logins, and --login-rate-limit=false is the only
// opt-out for a console whose trusted proxy already throttles them.
func TestParseFlagsLoginRateLimit(t *testing.T) {
	dir := t.TempDir()
	sessionKeyFile := filepath.Join(dir, "session-key")
	tokensFile := filepath.Join(dir, "tokens")
	if err := os.WriteFile(sessionKeyFile, []byte("key-material\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tokensFile, []byte("token-material\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := []string{"--session-key-file=" + sessionKeyFile, "--operator-tokens-file=" + tokensFile}

	_, cfg, err := parseFlags(base)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DisableLoginRateLimit {
		t.Fatal("default posture does not throttle failed logins")
	}
	if cfg.LoginFailureLimit != console.DefaultLoginFailureLimit || cfg.LoginFailureWindow != console.DefaultLoginFailureWindow {
		t.Fatalf("default throttle posture = (%d, %v), want (%d, %v)", cfg.LoginFailureLimit, cfg.LoginFailureWindow, console.DefaultLoginFailureLimit, console.DefaultLoginFailureWindow)
	}

	_, cfg, err = parseFlags(append(base, "--login-rate-limit=false"))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.DisableLoginRateLimit {
		t.Fatal("--login-rate-limit=false did not opt out of the throttle")
	}

	_, cfg, err = parseFlags(append(base, "--login-rate-limit-attempts=2", "--login-rate-limit-window=1m"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LoginFailureLimit != 2 || cfg.LoginFailureWindow != time.Minute {
		t.Fatalf("custom throttle flags = (%d, %v), want (2, 1m)", cfg.LoginFailureLimit, cfg.LoginFailureWindow)
	}

	// Out-of-range settings fail at construction, not at first login.
	if err := runArgs(append(base, "--login-rate-limit-attempts=0")); err == nil {
		t.Fatal("--login-rate-limit-attempts=0 was accepted")
	}
	if err := runArgs(append(base, "--login-rate-limit-window=500ms")); err == nil {
		t.Fatal("--login-rate-limit-window=500ms was accepted")
	}
}

// TestParseFlagsTrustedProxy pins the selective X-Forwarded-For trust
// plumbing: the default trusts no forwarding header, CIDR and bare-IP
// entries become proxy networks, and a malformed entry fails the parse.
func TestParseFlagsTrustedProxy(t *testing.T) {
	dir := t.TempDir()
	sessionKeyFile := filepath.Join(dir, "session-key")
	tokensFile := filepath.Join(dir, "tokens")
	if err := os.WriteFile(sessionKeyFile, []byte("key-material\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tokensFile, []byte("token-material\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := []string{"--session-key-file=" + sessionKeyFile, "--operator-tokens-file=" + tokensFile}

	_, cfg, err := parseFlags(base)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.TrustedProxies) != 0 {
		t.Fatalf("default configured %d trusted proxies, want 0", len(cfg.TrustedProxies))
	}

	_, cfg, err = parseFlags(append(base, "--trusted-proxy=10.0.0.0/8,192.168.1.5"))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.TrustedProxies) != 2 {
		t.Fatalf("trusted proxies = %d, want 2", len(cfg.TrustedProxies))
	}
	if !cfg.TrustedProxies[0].Contains(net.ParseIP("10.9.9.9")) {
		t.Fatal("CIDR entry does not contain its network")
	}
	if !cfg.TrustedProxies[1].Contains(net.ParseIP("192.168.1.5")) {
		t.Fatal("bare-IP entry does not contain its own address")
	}
	if cfg.TrustedProxies[1].Contains(net.ParseIP("192.168.1.6")) {
		t.Fatal("bare-IP entry is wider than a single address")
	}

	if _, _, err := parseFlags(append(base, "--trusted-proxy=not-an-ip")); err == nil {
		t.Fatal("--trusted-proxy=not-an-ip did not fail the parse")
	}
}

// TestParseFlagsReadAPITokenFile pins the explorer-enablement plumbing:
// without --readapi-token-file the explorer stays off, with one the token is
// read trimmed, and a configured-but-unreadable file fails the parse
// (fail-closed) rather than silently leaving the explorer off.
func TestParseFlagsReadAPITokenFile(t *testing.T) {
	dir := t.TempDir()
	sessionKeyFile := filepath.Join(dir, "session-key")
	tokensFile := filepath.Join(dir, "tokens")
	if err := os.WriteFile(sessionKeyFile, []byte("key-material\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tokensFile, []byte("token-material\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	readAPITokenFile := filepath.Join(dir, "readapi-token")
	if err := os.WriteFile(readAPITokenFile, []byte("read-api-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := []string{"--session-key-file=" + sessionKeyFile, "--operator-tokens-file=" + tokensFile}

	_, cfg, err := parseFlags(base)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.BackendToken) != 0 {
		t.Fatalf("default BackendToken = %q, want empty (explorer off)", cfg.BackendToken)
	}

	_, cfg, err = parseFlags(append(base, "--readapi-token-file="+readAPITokenFile))
	if err != nil {
		t.Fatal(err)
	}
	if string(cfg.BackendToken) != "read-api-secret" {
		t.Fatalf("BackendToken = %q, want %q (trailing whitespace trimmed)", cfg.BackendToken, "read-api-secret")
	}

	if _, _, err := parseFlags(append(base, "--readapi-token-file="+filepath.Join(dir, "absent"))); err == nil {
		t.Fatal("parseFlags with a missing read API token file = nil, want an error")
	} else if !strings.Contains(err.Error(), "read") {
		t.Fatalf("parseFlags error = %v, want it to name \"read\"", err)
	}
}

// TestParseFlagsContributeStatus pins the contribution status wiring: both
// flags or neither, the token file is read trimmed, and a header-mode console
// may carry the pair too.
func TestParseFlagsContributeStatus(t *testing.T) {
	dir := t.TempDir()
	sessionKeyFile := filepath.Join(dir, "session-key")
	tokensFile := filepath.Join(dir, "tokens")
	if err := os.WriteFile(sessionKeyFile, []byte("key-material\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tokensFile, []byte("token-material\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	statusTokenFile := filepath.Join(dir, "contribute-status-token")
	if err := os.WriteFile(statusTokenFile, []byte("status-read-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := []string{"--session-key-file=" + sessionKeyFile, "--operator-tokens-file=" + tokensFile}

	_, cfg, err := parseFlags(base)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ContributeStatusURL != "" || len(cfg.ContributeStatusToken) != 0 {
		t.Fatalf("default contribution status config = %q/%q, want both empty (pages off)", cfg.ContributeStatusURL, cfg.ContributeStatusToken)
	}

	_, cfg, err = parseFlags(append(base,
		"--contribute-status-url=http://courier-contribute:8090",
		"--contribute-status-token-file="+statusTokenFile))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ContributeStatusURL != "http://courier-contribute:8090" {
		t.Fatalf("ContributeStatusURL = %q", cfg.ContributeStatusURL)
	}
	if string(cfg.ContributeStatusToken) != "status-read-secret" {
		t.Fatalf("ContributeStatusToken = %q, want the trimmed token file content", cfg.ContributeStatusToken)
	}

	for _, args := range [][]string{
		{"--contribute-status-url=http://courier-contribute:8090"},
		{"--contribute-status-token-file=" + statusTokenFile},
	} {
		if _, _, err := parseFlags(append(base, args...)); err == nil {
			t.Fatalf("parseFlags %v = nil error, want the pair requirement rejected", args)
		} else if !strings.Contains(err.Error(), "--contribute-status-url and --contribute-status-token-file") {
			t.Fatalf("parseFlags %v error = %v, want it to name both flags", args, err)
		}
	}

	_, _, err = parseFlags(append(base,
		"--contribute-status-url=http://courier-contribute:8090",
		"--contribute-status-token-file="+filepath.Join(dir, "absent")))
	if err == nil {
		t.Fatal("parseFlags with a missing contribution status token file = nil, want an error")
	}
}

// TestParseFlagsActions covers the operator actions pair: both flags together
// configure the guarded run controls, half a pair or an out-of-range timeout
// is a startup error, and the token is read from the mounted file trimmed.
func TestParseFlagsActions(t *testing.T) {
	dir := t.TempDir()
	sessionKeyFile := filepath.Join(dir, "session-key")
	tokensFile := filepath.Join(dir, "tokens")
	if err := os.WriteFile(sessionKeyFile, []byte("key-material\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tokensFile, []byte("token-material\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	actionsTokenFile := filepath.Join(dir, "actions-token")
	if err := os.WriteFile(actionsTokenFile, []byte("actions-bearer-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := []string{"--session-key-file=" + sessionKeyFile, "--operator-tokens-file=" + tokensFile}

	_, cfg, err := parseFlags(base)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ActionsURL != "" || len(cfg.ActionsToken) != 0 {
		t.Fatalf("default actions config = %q/%q, want both empty (controls off)", cfg.ActionsURL, cfg.ActionsToken)
	}

	_, cfg, err = parseFlags(append(base,
		"--actions-url=http://courier-operator-api:8085",
		"--actions-token-file="+actionsTokenFile,
		"--actions-timeout=4s"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ActionsURL != "http://courier-operator-api:8085" {
		t.Fatalf("ActionsURL = %q", cfg.ActionsURL)
	}
	if string(cfg.ActionsToken) != "actions-bearer-secret" {
		t.Fatalf("ActionsToken = %q, want the trimmed token file content", cfg.ActionsToken)
	}
	if cfg.ActionsTimeout != 4*time.Second {
		t.Fatalf("ActionsTimeout = %s, want 4s", cfg.ActionsTimeout)
	}

	for _, args := range [][]string{
		{"--actions-url=http://courier-operator-api:8085"},
		{"--actions-token-file=" + actionsTokenFile},
	} {
		if _, _, err := parseFlags(append(base, args...)); err == nil {
			t.Fatalf("parseFlags %v = nil error, want the pair requirement rejected", args)
		} else if !strings.Contains(err.Error(), "--actions-url and --actions-token-file") {
			t.Fatalf("parseFlags %v error = %v, want it to name both flags", args, err)
		}
	}

	for _, timeout := range []string{"0s", "0", "30s", "60s"} {
		if _, _, err := parseFlags(append(base,
			"--actions-url=http://courier-operator-api:8085",
			"--actions-token-file="+actionsTokenFile,
			"--actions-timeout="+timeout)); err == nil || !strings.Contains(err.Error(), "--actions-timeout") {
			t.Fatalf("parseFlags --actions-timeout=%s error = %v, want a bound error", timeout, err)
		}
	}

	// The submit's fresh run read and the action call share the write
	// deadline, so the action timeout is bounded against both together.
	for _, tc := range []struct {
		backend, actions string
		wantErr          bool
	}{
		{"5s", "26s", true},  // 31s >= 30s: the old solo bound accepted this
		{"5s", "24s", false}, // 29s < 30s
		{"5s", "25s", true},  // 30s >= 30s, bound is strict
		{"0", "26s", true},   // zero backend budget counts as the 5s default
		{"9s", "20s", false}, // 29s < 30s
	} {
		_, _, err := parseFlags(append(base,
			"--actions-url=http://courier-operator-api:8085",
			"--actions-token-file="+actionsTokenFile,
			"--backend-timeout="+tc.backend,
			"--actions-timeout="+tc.actions))
		if tc.wantErr {
			if err == nil || !strings.Contains(err.Error(), "--actions-timeout") {
				t.Fatalf("parseFlags backend=%s actions=%s error = %v, want a combined bound error", tc.backend, tc.actions, err)
			}
		} else if err != nil {
			t.Fatalf("parseFlags backend=%s actions=%s error = %v, want accepted", tc.backend, tc.actions, err)
		}
	}

	// The combined bound applies only when actions is configured. A read-only
	// console with a long backend timeout must still start: the unused default
	// actions timeout cannot push it past the write deadline.
	for _, backend := range []string{"20s", "29s"} {
		if _, _, err := parseFlags(append(base, "--backend-timeout="+backend)); err != nil {
			t.Fatalf("parseFlags backend=%s without actions = %v, want accepted", backend, err)
		}
	}

	if _, _, err := parseFlags(append(base,
		"--actions-url=http://courier-operator-api:8085",
		"--actions-token-file="+filepath.Join(dir, "absent"))); err == nil {
		t.Fatal("parseFlags with a missing actions token file = nil, want an error")
	}
}

// TestLoginThrottleNotice pins when the binary warns at startup: a
// token- or oidc-mode console whose per-client limits still key on the
// TCP peer.
func TestLoginThrottleNotice(t *testing.T) {
	_, proxy, err := net.ParseCIDR("10.0.0.0/8")
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		cfg  console.Config
		warn bool
	}{
		{
			name: "token mode without trusted proxies",
			cfg:  console.Config{Mode: console.AuthModeToken},
			warn: true,
		},
		{
			name: "token mode with a trusted proxy",
			cfg:  console.Config{Mode: console.AuthModeToken, TrustedProxies: []*net.IPNet{proxy}},
		},
		{
			name: "token mode with the throttle opted out",
			cfg:  console.Config{Mode: console.AuthModeToken, DisableLoginRateLimit: true},
		},
		{
			name: "oidc mode without trusted proxies",
			cfg:  console.Config{Mode: console.AuthModeOIDC},
			warn: true,
		},
		{
			name: "oidc mode with a trusted proxy",
			cfg:  console.Config{Mode: console.AuthModeOIDC, TrustedProxies: []*net.IPNet{proxy}},
		},
		{
			name: "oidc mode with the login throttle opted out",
			cfg:  console.Config{Mode: console.AuthModeOIDC, DisableLoginRateLimit: true},
			warn: true,
		},
		{
			name: "header mode",
			cfg:  console.Config{Mode: console.AuthModeHeader, TrustedHeader: "X-Auth-User"},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			notice := loginThrottleNotice(testCase.cfg)
			if !testCase.warn {
				if notice != "" {
					t.Fatalf("loginThrottleNotice(%#v) = %q, want empty", testCase.cfg, notice)
				}
				return
			}
			if notice == "" {
				t.Fatalf("loginThrottleNotice(%#v) = empty, want a warning", testCase.cfg)
			}
			if !strings.Contains(notice, "--trusted-proxy") {
				t.Fatalf("notice %q does not name the --trusted-proxy remedy", notice)
			}
		})
	}
}

// TestParseFlagsOIDC pins the oidc-mode flag plumbing: every flag parses into
// its Config field, the required flags fail closed when missing, an empty
// comma entry is fatal, and oidc flags outside oidc mode are ignored.
func TestParseFlagsOIDC(t *testing.T) {
	dir := t.TempDir()
	sessionKeyFile := filepath.Join(dir, "session-key")
	secretFile := filepath.Join(dir, "client-secret")
	for path, value := range map[string]string{sessionKeyFile: "key-material\n", secretFile: " client-secret-material\n"} {
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	full := []string{
		"--auth-mode=oidc",
		"--session-key-file=" + sessionKeyFile,
		"--oidc-issuer=https://auth.example.test",
		"--oidc-client-id=courier-console",
		"--oidc-client-secret-file=" + secretFile,
		"--oidc-callback-url=https://console.example.test/auth/oidc/callback",
		"--oidc-allowed-subjects=subj-1, subj-2",
		"--oidc-group-claim=groups",
		"--oidc-allowed-groups=ops, sre",
		"--oidc-scopes=openid, email",
	}

	_, cfg, err := parseFlags(full)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Mode != console.AuthModeOIDC {
		t.Fatalf("mode = %q, want oidc", cfg.Mode)
	}
	if string(cfg.SessionKey) != "key-material" || string(cfg.OIDCClientSecret) != "client-secret-material" {
		t.Fatalf("secrets not read trimmed: key %q secret %q", cfg.SessionKey, cfg.OIDCClientSecret)
	}
	if cfg.OIDCIssuerURL != "https://auth.example.test" || cfg.OIDCClientID != "courier-console" || cfg.OIDCRedirectURL != "https://console.example.test/auth/oidc/callback" {
		t.Fatalf("oidc URLs = (%q, %q, %q)", cfg.OIDCIssuerURL, cfg.OIDCClientID, cfg.OIDCRedirectURL)
	}
	if strings.Join(cfg.OIDCAllowedSubjects, "|") != "subj-1|subj-2" || strings.Join(cfg.OIDCAllowedGroups, "|") != "ops|sre" || strings.Join(cfg.OIDCScopes, "|") != "openid|email" {
		t.Fatalf("oidc lists = (%v, %v, %v)", cfg.OIDCAllowedSubjects, cfg.OIDCAllowedGroups, cfg.OIDCScopes)
	}
	if cfg.OIDCGroupClaim != "groups" {
		t.Fatalf("group claim = %q, want groups", cfg.OIDCGroupClaim)
	}

	// The default scope list resolves to openid, profile, and email.
	_, cfg, err = parseFlags([]string{
		"--auth-mode=oidc",
		"--session-key-file=" + sessionKeyFile,
		"--oidc-issuer=https://auth.example.test",
		"--oidc-client-id=courier-console",
		"--oidc-client-secret-file=" + secretFile,
		"--oidc-callback-url=https://console.example.test/auth/oidc/callback",
		"--oidc-allowed-subjects=subj-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(cfg.OIDCScopes, ",") != "openid,profile,email" {
		t.Fatalf("default scopes = %v, want openid,profile,email", cfg.OIDCScopes)
	}

	for _, testCase := range []struct {
		name string
		args []string
		want string
	}{
		{"missing issuer", []string{"--auth-mode=oidc", "--session-key-file=" + sessionKeyFile, "--oidc-client-id=x", "--oidc-client-secret-file=" + secretFile, "--oidc-callback-url=https://console.example.test/auth/oidc/callback", "--oidc-allowed-subjects=s"}, "--oidc-issuer"},
		{"missing client id", []string{"--auth-mode=oidc", "--session-key-file=" + sessionKeyFile, "--oidc-issuer=https://auth.example.test", "--oidc-client-secret-file=" + secretFile, "--oidc-callback-url=https://console.example.test/auth/oidc/callback", "--oidc-allowed-subjects=s"}, "--oidc-client-id"},
		{"missing secret file", []string{"--auth-mode=oidc", "--session-key-file=" + sessionKeyFile, "--oidc-issuer=https://auth.example.test", "--oidc-client-id=x", "--oidc-callback-url=https://console.example.test/auth/oidc/callback", "--oidc-allowed-subjects=s"}, "--oidc-client-secret-file"},
		{"missing callback url", []string{"--auth-mode=oidc", "--session-key-file=" + sessionKeyFile, "--oidc-issuer=https://auth.example.test", "--oidc-client-id=x", "--oidc-client-secret-file=" + secretFile, "--oidc-allowed-subjects=s"}, "--oidc-callback-url"},
		{"missing session key file", []string{"--auth-mode=oidc", "--oidc-issuer=https://auth.example.test", "--oidc-client-id=x", "--oidc-client-secret-file=" + secretFile, "--oidc-callback-url=https://console.example.test/auth/oidc/callback", "--oidc-allowed-subjects=s"}, "--session-key-file"},
		{"empty subject entry", append(full, "--oidc-allowed-subjects=subj-1,,subj-2"), "empty entry"},
		{"empty group entry", append(full, "--oidc-allowed-groups=ops, "), "empty entry"},
		{"group claim without groups", []string{"--auth-mode=oidc", "--session-key-file=" + sessionKeyFile, "--oidc-issuer=https://auth.example.test", "--oidc-client-id=x", "--oidc-client-secret-file=" + secretFile, "--oidc-callback-url=https://console.example.test/auth/oidc/callback", "--oidc-allowed-subjects=s", "--oidc-group-claim=groups"}, "--oidc-allowed-groups"},
		{"no authorization source", []string{"--auth-mode=oidc", "--session-key-file=" + sessionKeyFile, "--oidc-issuer=https://auth.example.test", "--oidc-client-id=x", "--oidc-client-secret-file=" + secretFile, "--oidc-callback-url=https://console.example.test/auth/oidc/callback"}, "authorization source"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			_, _, err := parseFlags(testCase.args)
			if err == nil || !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("parseFlags error = %v, want it to name %q", err, testCase.want)
			}
		})
	}

	// oidc flags outside oidc mode are ignored, like --trusted-header in
	// token mode.
	tokensFile := filepath.Join(dir, "tokens")
	if err := os.WriteFile(tokensFile, []byte("operator\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, cfg, err = parseFlags([]string{
		"--session-key-file=" + sessionKeyFile,
		"--operator-tokens-file=" + tokensFile,
		"--oidc-issuer=https://auth.example.test",
		"--oidc-allowed-subjects=a,,b",
		"--oidc-group-claim=groups",
	})
	if err != nil {
		t.Fatalf("oidc flags in token mode must be ignored: %v", err)
	}
	if cfg.OIDCIssuerURL != "" || len(cfg.OIDCAllowedSubjects) != 0 || cfg.OIDCGroupClaim != "" {
		t.Fatalf("oidc flags leaked into token-mode config: %#v", cfg)
	}

	// The unknown-mode error names all three modes.
	err = runArgs([]string{"--auth-mode=cookie"})
	if err == nil || !strings.Contains(err.Error(), `unknown --auth-mode "cookie" (want token, header, or oidc)`) {
		t.Fatalf("unknown-mode error = %v", err)
	}
}
