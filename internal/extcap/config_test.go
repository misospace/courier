package extcap

import (
	"strings"
	"testing"
	"time"
)

const minimalChecks = `
checks:
  - capacityID: minimax-pool
    provider: minimax
    modelName: general
    credentialSecretName: courier-minimax
    credentialSecretKey: token
`

func TestParseChecksAppliesDefaults(t *testing.T) {
	checks, err := ParseChecks([]byte(minimalChecks))
	if err != nil {
		t.Fatalf("ParseChecks: %v", err)
	}
	if len(checks) != 1 {
		t.Fatalf("len = %d, want 1", len(checks))
	}
	got := checks[0]
	if *got.BlockAtPercent != DefaultBlockAtPercent || *got.ResumeAtPercent != DefaultResumeAtPercent {
		t.Fatalf("thresholds = %v/%v, want %v/%v", got.BlockAtPercent, got.ResumeAtPercent, DefaultBlockAtPercent, DefaultResumeAtPercent)
	}
	if *got.PollIntervalSeconds != 60 || *got.TimeoutSeconds != 10 {
		t.Fatalf("interval/timeout = %d/%d, want 60/10", *got.PollIntervalSeconds, *got.TimeoutSeconds)
	}
	if got.BaseURL != miniMaxDefaultBaseURL {
		t.Fatalf("BaseURL = %q, want %q", got.BaseURL, miniMaxDefaultBaseURL)
	}
}

func TestParseChecksPercentExplicitValues(t *testing.T) {
	const base = `checks:
  - capacityID: minimax-pool
    provider: minimax
    modelName: general
    credentialSecretName: courier-minimax
    credentialSecretKey: token
`
	for _, tc := range []struct {
		name    string
		extra   string
		wantErr string
	}{
		{"block zero rejected", "    blockAtPercent: 0\n", "blockAtPercent"},
		{"resume zero rejected", "    resumeAtPercent: 0\n", "resumeAtPercent"},
		{"explicit null takes default", "    blockAtPercent: null\n    resumeAtPercent: null\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checks, err := ParseChecks([]byte(base + tc.extra))
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("ParseChecks error = %v, want containing %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseChecks: %v", err)
			}
			if *checks[0].BlockAtPercent != DefaultBlockAtPercent || *checks[0].ResumeAtPercent != DefaultResumeAtPercent {
				t.Fatalf("thresholds = %v/%v, want defaults", *checks[0].BlockAtPercent, *checks[0].ResumeAtPercent)
			}
		})
	}
}

func TestParseChecksSecondsExplicitValues(t *testing.T) {
	const base = `checks:
  - capacityID: minimax-pool
    provider: minimax
    modelName: general
    credentialSecretName: courier-minimax
    credentialSecretKey: token
`
	for _, tc := range []struct {
		name    string
		extra   string
		wantErr string
	}{
		{"interval zero rejected", "    pollIntervalSeconds: 0\n", "pollIntervalSeconds"},
		{"interval negative rejected", "    pollIntervalSeconds: -5\n", "pollIntervalSeconds"},
		{"timeout zero rejected", "    timeoutSeconds: 0\n", "timeoutSeconds"},
		{"timeout negative rejected", "    timeoutSeconds: -5\n", "timeoutSeconds"},
		{"explicit null takes default", "    pollIntervalSeconds: null\n    timeoutSeconds: null\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checks, err := ParseChecks([]byte(base + tc.extra))
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("ParseChecks error = %v, want containing %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseChecks: %v", err)
			}
			if *checks[0].PollIntervalSeconds != int(DefaultPollInterval/time.Second) || *checks[0].TimeoutSeconds != int(DefaultTimeout/time.Second) {
				t.Fatalf("interval/timeout = %v/%v, want defaults", *checks[0].PollIntervalSeconds, *checks[0].TimeoutSeconds)
			}
		})
	}
}

func TestParseChecksTrims(t *testing.T) {
	data := `
checks:
  - capacityID: "  minimax-pool  "
    provider: " minimax"
    modelName: " general "
    credentialSecretName: " courier-minimax "
    credentialSecretKey: " token "
`
	checks, err := ParseChecks([]byte(data))
	if err != nil {
		t.Fatalf("ParseChecks: %v", err)
	}
	got := checks[0]
	if got.CapacityID != "minimax-pool" || got.ProviderName != "minimax" || got.ModelName != "general" ||
		got.CredentialSecretName != "courier-minimax" || got.CredentialSecretKey != "token" {
		t.Fatalf("fields not trimmed: %+v", got)
	}
}

func TestParseChecksErrors(t *testing.T) {
	cases := []struct {
		name    string
		data    string
		wantErr string
	}{
		{
			name:    "unknown field rejected",
			data:    "checks:\n  - capacityID: pool\n    provider: minimax\n    modelName: general\n    credentialSecretName: s\n    credentialSecretKey: token\n    blockAt: 42\n",
			wantErr: "unknown field",
		},
		{
			name:    "inline token value does not exist",
			data:    "checks:\n  - capacityID: pool\n    provider: minimax\n    modelName: general\n    credentialSecretName: s\n    credentialSecretKey: token\n    token: sk-abc\n",
			wantErr: "unknown field",
		},
		{
			name:    "empty checks",
			data:    "checks: []\n",
			wantErr: "at least one check",
		},
		{
			name:    "missing checks key",
			data:    "",
			wantErr: "at least one check",
		},
		{
			name:    "duplicate capacityID",
			data:    minimalChecks + strings.Replace(minimalChecks, "checks:\n", "", 1),
			wantErr: "duplicate capacityID",
		},
		{
			name:    "malformed yaml",
			data:    "checks: [",
			wantErr: "parse external capacity checks",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseChecks([]byte(tc.data)); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ParseChecks error = %v, want containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestValidateCheck(t *testing.T) {
	mutate := func(fn func(*CheckConfig)) CheckConfig {
		cfg := testCheck("pool")
		fn(&cfg)
		return cfg
	}
	cases := []struct {
		name    string
		cfg     CheckConfig
		wantErr string
	}{
		{"valid", testCheck("pool"), ""},
		{"missing capacityID", mutate(func(c *CheckConfig) { c.CapacityID = "" }), "capacityID is required"},
		{"dotted capacityID accepted", mutate(func(c *CheckConfig) { c.CapacityID = "team-a.pool.b/shared" }), ""},
		{"max-length capacityID accepted", mutate(func(c *CheckConfig) { c.CapacityID = strings.Repeat("x", 253) }), ""},
		{"multibyte max-length capacityID accepted", mutate(func(c *CheckConfig) { c.CapacityID = strings.Repeat("é", 253) }), ""},
		{"over-long capacityID rejected", mutate(func(c *CheckConfig) { c.CapacityID = strings.Repeat("x", 254) }), "must not exceed 253"},
		{"over-long multibyte capacityID rejected", mutate(func(c *CheckConfig) { c.CapacityID = strings.Repeat("é", 254) }), "must not exceed 253"},
		{"unknown provider", mutate(func(c *CheckConfig) { c.ProviderName = "openai" }), "unknown provider"},
		{"missing provider", mutate(func(c *CheckConfig) { c.ProviderName = "" }), "provider is required"},
		{"non-measured model rejected", mutate(func(c *CheckConfig) { c.ModelName = "video" }), "not supported"},
		{"block above resume", mutate(func(c *CheckConfig) { c.BlockAtPercent, c.ResumeAtPercent = percent(70), percent(60) }), "must not exceed"},
		{"block below range", mutate(func(c *CheckConfig) { c.BlockAtPercent, c.ResumeAtPercent = percent(0.5), percent(60) }), "blockAtPercent"},
		{"resume above range", mutate(func(c *CheckConfig) { c.ResumeAtPercent = percent(101) }), "resumeAtPercent"},
		{"percent negative", mutate(func(c *CheckConfig) { c.BlockAtPercent, c.ResumeAtPercent = percent(-1), percent(60) }), "blockAtPercent"},
		{"block explicit zero rejected", mutate(func(c *CheckConfig) { c.BlockAtPercent, c.ResumeAtPercent = percent(0), percent(60) }), "blockAtPercent"},
		{"resume explicit zero rejected", mutate(func(c *CheckConfig) { c.BlockAtPercent, c.ResumeAtPercent = percent(30), percent(0) }), "resumeAtPercent"},
		{"interval too small", mutate(func(c *CheckConfig) { c.PollIntervalSeconds = seconds(4) }), "pollIntervalSeconds"},
		{"interval too large", mutate(func(c *CheckConfig) { c.PollIntervalSeconds = seconds(3601) }), "pollIntervalSeconds"},
		{"interval explicit zero rejected", mutate(func(c *CheckConfig) { c.PollIntervalSeconds = seconds(0) }), "pollIntervalSeconds"},
		{"interval negative rejected", mutate(func(c *CheckConfig) { c.PollIntervalSeconds = seconds(-1) }), "pollIntervalSeconds"},
		{"timeout too small", mutate(func(c *CheckConfig) { c.TimeoutSeconds = seconds(-1) }), "timeoutSeconds"},
		{"timeout too large", mutate(func(c *CheckConfig) { c.TimeoutSeconds = seconds(121) }), "timeoutSeconds"},
		{"timeout explicit zero rejected", mutate(func(c *CheckConfig) { c.TimeoutSeconds = seconds(0) }), "timeoutSeconds"},
		{"freshness below floor", mutate(func(c *CheckConfig) { c.MaxAgeSeconds = 4 }), "maxAgeSeconds"},
		{"freshness above cap", mutate(func(c *CheckConfig) { c.MaxAgeSeconds = 86401 }), "maxAgeSeconds"},
		{"freshness below poll interval", mutate(func(c *CheckConfig) { c.PollIntervalSeconds, c.MaxAgeSeconds = seconds(120), 60 }), "must cover at least one poll interval"},
		{"missing secret name", mutate(func(c *CheckConfig) { c.CredentialSecretName = "" }), "credentialSecretName is required"},
		{"invalid secret name", mutate(func(c *CheckConfig) { c.CredentialSecretName = "Bad Name" }), "DNS-1123 subdomain"},
		{"missing secret key", mutate(func(c *CheckConfig) { c.CredentialSecretKey = "" }), "credentialSecretKey is required"},
		{"invalid secret key", mutate(func(c *CheckConfig) { c.CredentialSecretKey = "bad key!" }), "credentialSecretKey"},
		{"http non-loopback rejected", mutate(func(c *CheckConfig) { c.BaseURL = "http://api.example.com" }), "https"},
		{"non-http scheme rejected", mutate(func(c *CheckConfig) { c.BaseURL = "ftp://api.minimax.io" }), "scheme"},
		{"userinfo rejected", mutate(func(c *CheckConfig) { c.BaseURL = "https://user:sup3rs3cret@proxy.example.com" }), "userinfo"},
		{"query rejected", mutate(func(c *CheckConfig) { c.BaseURL = "https://api.minimax.io?token=x" }), "query or fragment"},
		{"fragment rejected", mutate(func(c *CheckConfig) { c.BaseURL = "https://api.minimax.io#frag" }), "query or fragment"},
		{"missing host rejected", mutate(func(c *CheckConfig) { c.BaseURL = "https://" }), "host"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			err := ValidateCheck(&cfg)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("ValidateCheck: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ValidateCheck error = %v, want containing %q", err, tc.wantErr)
			}
			if !strings.HasPrefix(err.Error(), "check ") {
				t.Fatalf("error %q lacks check prefix", err)
			}
		})
	}
}

func TestValidateCheckAllowsLoopbackBaseURL(t *testing.T) {
	for _, raw := range []string{
		"http://127.0.0.1:8080",
		"http://localhost:9",
		"http://[::1]:8080",
		"https://api.minimax.io",
		"https://gateway.example.com/minimax",
	} {
		cfg := testCheck("pool")
		cfg.BaseURL = raw
		if err := ValidateCheck(&cfg); err != nil {
			t.Fatalf("ValidateCheck(%q): %v", raw, err)
		}
	}
}

// TestValidateCheckNeverEchoesCredentialBearingBaseURL pins that rejecting a
// baseURL never repeats what it carried: the whole point of Secret-reference-
// only configuration is that a pasted credential stays out of startup logs.
func TestValidateCheckNeverEchoesCredentialBearingBaseURL(t *testing.T) {
	for _, raw := range []string{
		"https://user:SENTINEL-pa5sword@proxy.example.com",
		"https://user@proxy.example.com",
		"https://api.minimax.io?token=SENTINEL-query",
		"https://api.minimax.io#SENTINEL-fragment",
		"ftp://user:SENTINEL-ftp@proxy.example.com",
		"https://SENTINEL-unparseable:%zz",
	} {
		cfg := testCheck("pool")
		cfg.BaseURL = raw
		err := ValidateCheck(&cfg)
		if err == nil {
			t.Fatalf("ValidateCheck(%q) = nil, want rejection", raw)
		}
		if strings.Contains(err.Error(), "SENTINEL") {
			t.Fatalf("error echoes credential material: %v", err)
		}
	}
}

func TestParseChecksPinsProviderModel(t *testing.T) {
	const base = `checks:
  - capacityID: team-a.pool/shared
    provider: minimax
    credentialSecretName: courier-minimax
    credentialSecretKey: token
`
	checks, err := ParseChecks([]byte(base))
	if err != nil {
		t.Fatalf("ParseChecks: %v", err)
	}
	if checks[0].ModelName != "general" {
		t.Fatalf("ModelName = %q, want general", checks[0].ModelName)
	}
	if _, err := ParseChecks([]byte(base + "    modelName: video\n")); err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Fatalf("ParseChecks(video) error = %v, want not supported", err)
	}
}

func prometheusCheck() CheckConfig {
	return CheckConfig{
		CapacityID:          "prom-pool",
		ProviderName:        ProviderPrometheus,
		Query:               `sum(rate(x{job="p"}[5m]))`,
		MaxSampleAgeSeconds: 60,
		BaseURL:             "http://prometheus.monitoring.svc:9090",
	}
}

// TestValidateCheckPrometheus pins the prometheus check's validation contract:
// a query and a sample-age bound are mandatory, a model dimension is refused,
// the sample-age bound is bounded to [5,86400], and a plain http origin is
// reachable only while the check carries no credential (#982).
func TestValidateCheckPrometheus(t *testing.T) {
	cases := []struct {
		name    string
		cfg     CheckConfig
		wantErr string
	}{
		{"valid http without credential", prometheusCheck(), ""},
		{"valid sample age floor", func() CheckConfig { c := prometheusCheck(); c.MaxSampleAgeSeconds = 5; return c }(), ""},
		{"valid sample age cap", func() CheckConfig { c := prometheusCheck(); c.MaxSampleAgeSeconds = 86400; return c }(), ""},
		{"missing query", func() CheckConfig { c := prometheusCheck(); c.Query = ""; return c }(), "query is required"},
		{"modelName rejected", func() CheckConfig { c := prometheusCheck(); c.ModelName = "llama"; return c }(), "no model dimension"},
		{"maxSampleAgeSeconds unset", func() CheckConfig { c := prometheusCheck(); c.MaxSampleAgeSeconds = 0; return c }(), "maxSampleAgeSeconds is required"},
		{"maxSampleAgeSeconds above cap", func() CheckConfig { c := prometheusCheck(); c.MaxSampleAgeSeconds = 100000; return c }(), "maxSampleAgeSeconds"},
		{"maxSampleAgeSeconds below floor", func() CheckConfig { c := prometheusCheck(); c.MaxSampleAgeSeconds = 4; return c }(), "maxSampleAgeSeconds"},
		{
			"http with credential rejected",
			func() CheckConfig {
				c := prometheusCheck()
				c.CredentialSecretName, c.CredentialSecretKey = "prom-token", "token"
				return c
			}(),
			"https",
		},
		{
			"https with credential accepted",
			func() CheckConfig {
				c := prometheusCheck()
				c.BaseURL = "https://prom.example:9090"
				c.CredentialSecretName, c.CredentialSecretKey = "prom-token", "token"
				return c
			}(),
			"",
		},
		{
			"slot queries accepted with engineCapacity",
			func() CheckConfig {
				c := prometheusCheck()
				c.EngineCapacity = 6
				c.SlotActiveQuery, c.SlotQueuedQuery = "active", "queued"
				return c
			}(),
			"",
		},
		{"slot queries unpaired", func() CheckConfig {
			c := prometheusCheck()
			c.EngineCapacity = 6
			c.SlotActiveQuery = "active"
			return c
		}(), "set together"},
		{"slot queries require capacity source", func() CheckConfig {
			c := prometheusCheck()
			c.SlotActiveQuery, c.SlotQueuedQuery = "active", "queued"
			return c
		}(), "engineCapacity or slotCapacityURL"},
		{
			"slotCapacityURL with slot queries",
			func() CheckConfig {
				c := prometheusCheck()
				c.SlotActiveQuery, c.SlotQueuedQuery = "active", "queued"
				c.SlotCapacityURL = "http://engine:8080/props"
				return c
			}(),
			"",
		},
		{"slotCapacityURL without slot queries", func() CheckConfig {
			c := prometheusCheck()
			c.SlotCapacityURL = "http://engine:8080/props"
			return c
		}(), "requires slot queries"},
		{"slotCapacityURL bad scheme", func() CheckConfig {
			c := prometheusCheck()
			c.SlotActiveQuery, c.SlotQueuedQuery = "active", "queued"
			c.SlotCapacityURL = "ftp://engine/props"
			return c
		}(), "http(s) URL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			err := ValidateCheck(&cfg)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("ValidateCheck: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ValidateCheck error = %v, want containing %q", err, tc.wantErr)
			}
			if !strings.HasPrefix(err.Error(), "check ") {
				t.Fatalf("error %q lacks check prefix", err)
			}
		})
	}
}

// TestValidateCheckMinimaxForbidsQueryAndSampleAge pins that a provider with no
// query or backend-sample dimension rejects both fields, and that minimax still
// requires its credential Secret reference (#982).
func TestValidateCheckMinimaxForbidsQueryAndSampleAge(t *testing.T) {
	t.Run("query rejected", func(t *testing.T) {
		cfg := testCheck("pool")
		cfg.Query = "up"
		err := ValidateCheck(&cfg)
		if err == nil || !strings.Contains(err.Error(), "does not read a query expression") {
			t.Fatalf("ValidateCheck error = %v, want query rejection", err)
		}
	})
	t.Run("maxSampleAgeSeconds rejected", func(t *testing.T) {
		cfg := testCheck("pool")
		cfg.MaxSampleAgeSeconds = 60
		err := ValidateCheck(&cfg)
		if err == nil || !strings.Contains(err.Error(), "maxSampleAgeSeconds is not supported") {
			t.Fatalf("ValidateCheck error = %v, want sample-age rejection", err)
		}
	})
	t.Run("credentialSecretName still required", func(t *testing.T) {
		cfg := testCheck("pool")
		cfg.CredentialSecretName = ""
		err := ValidateCheck(&cfg)
		if err == nil || !strings.Contains(err.Error(), "credentialSecretName is required") {
			t.Fatalf("ValidateCheck error = %v, want credentialSecretName required", err)
		}
	})
	t.Run("credentialSecretKey still required", func(t *testing.T) {
		cfg := testCheck("pool")
		cfg.CredentialSecretKey = ""
		err := ValidateCheck(&cfg)
		if err == nil || !strings.Contains(err.Error(), "credentialSecretKey is required") {
			t.Fatalf("ValidateCheck error = %v, want credentialSecretKey required", err)
		}
	})
}

func codexConfig(baseURL string) CheckConfig {
	return CheckConfig{
		CapacityID:   "codex-pool",
		ProviderName: ProviderCodex,
		BaseURL:      baseURL,
		AccountID:    "acc_123",
	}
}

// TestValidateCheckCodex pins the codex check's validation contract: the
// endpoint is an explicit absolute unix:// socket path, the provider presents
// no bearer so a credential reference is refused, and the check has no model,
// query, or backend-sample dimension (#985).
func TestValidateCheckCodex(t *testing.T) {
	cases := []struct {
		name    string
		cfg     CheckConfig
		wantErr string
	}{
		{"valid socket accepted", codexConfig("unix:///run/app-server/app-server.sock"), ""},
		{
			"blank accountId rejected",
			func() CheckConfig {
				c := codexConfig("unix:///run/app-server/app-server.sock")
				c.AccountID = " \t"
				return c
			}(),
			"accountId is required",
		},
		{"triple-slash socket carries no userinfo", codexConfig("unix:///x.sock"), ""},
		{"107-byte socket path accepted", codexConfig("unix:///s/" + strings.Repeat("a", 104)), ""},
		{
			"accountId pinned accepted",
			func() CheckConfig {
				c := codexConfig("unix:///run/app-server/app-server.sock")
				c.AccountID = "acc_123"
				return c
			}(),
			"",
		},
		{
			"108-byte socket path rejected",
			codexConfig("unix:///s/" + strings.Repeat("a", 105)),
			"must not exceed 107 bytes",
		},
		{"missing baseURL", codexConfig(""), "baseURL is required"},
		{"ws scheme rejected", codexConfig("ws://127.0.0.1:8080"), "unix:// scheme"},
		{"wss scheme rejected", codexConfig("wss://codex-appserver.svc:8080"), "unix:// scheme"},
		{"http scheme rejected", codexConfig("http://codex-appserver.svc:8080"), "unix:// scheme"},
		{"single-slash relative path rejected", codexConfig("unix:/relative.sock"), "unix:// scheme"},
		{"opaque rejected", codexConfig("unix:sock.sock"), "unix:// scheme"},
		{"host after unix rejected", codexConfig("unix://relative/path"), "host"},
		{"hosted socket path rejected", codexConfig("unix://host/run/x.sock"), "host"},
		{"query rejected", codexConfig("unix:///run/x.sock?token=SENTINEL-query"), "query or fragment"},
		{"fragment rejected", codexConfig("unix:///run/x.sock#SENTINEL-fragment"), "query or fragment"},
		{
			"credential name and key rejected",
			func() CheckConfig {
				c := codexConfig("unix:///run/app-server/app-server.sock")
				c.CredentialSecretName, c.CredentialSecretKey = "courier-codex", "token"
				return c
			}(),
			"presents no bearer",
		},
		{
			"credential name only rejected",
			func() CheckConfig {
				c := codexConfig("unix:///run/app-server/app-server.sock")
				c.CredentialSecretName = "courier-codex"
				return c
			}(),
			"presents no bearer",
		},
		{
			"modelName rejected",
			func() CheckConfig {
				c := codexConfig("unix:///run/app-server/app-server.sock")
				c.ModelName = "gpt-5"
				return c
			}(),
			"no model dimension",
		},
		{
			"query expression rejected",
			func() CheckConfig {
				c := codexConfig("unix:///run/app-server/app-server.sock")
				c.Query = "up"
				return c
			}(),
			"does not read a query expression",
		},
		{
			"maxSampleAgeSeconds rejected",
			func() CheckConfig {
				c := codexConfig("unix:///run/app-server/app-server.sock")
				c.MaxSampleAgeSeconds = 60
				return c
			}(),
			"maxSampleAgeSeconds is not supported",
		},
		{
			"max-length accountId accepted",
			func() CheckConfig {
				c := codexConfig("unix:///run/app-server/app-server.sock")
				c.AccountID = strings.Repeat("x", 253)
				return c
			}(),
			"",
		},
		{
			"over-long accountId rejected",
			func() CheckConfig {
				c := codexConfig("unix:///run/app-server/app-server.sock")
				c.AccountID = strings.Repeat("x", 254)
				return c
			}(),
			"accountId must not exceed 253",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			err := ValidateCheck(&cfg)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("ValidateCheck: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ValidateCheck error = %v, want containing %q", err, tc.wantErr)
			}
			if !strings.HasPrefix(err.Error(), "check ") {
				t.Fatalf("error %q lacks check prefix", err)
			}
			if strings.Contains(err.Error(), "SENTINEL") {
				t.Fatalf("error echoes credential material: %v", err)
			}
		})
	}
}

// TestValidateCheckAccountIDRefusedWithoutAccountReporting pins that a check
// may pin an account only where the provider reports one: minimax and
// prometheus name no account, so a set accountId is refused (#985).
func TestValidateCheckAccountIDRefusedWithoutAccountReporting(t *testing.T) {
	cases := []struct {
		name string
		cfg  CheckConfig
	}{
		{"minimax", testCheck("pool")},
		{"prometheus", prometheusCheck()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			cfg.AccountID = "acc_123"
			err := ValidateCheck(&cfg)
			if err == nil || !strings.Contains(err.Error(), "does not report an account") {
				t.Fatalf("ValidateCheck error = %v, want an account refusal", err)
			}
			if !strings.HasPrefix(err.Error(), "check ") {
				t.Fatalf("error %q lacks check prefix", err)
			}
		})
	}
}

// TestParseChecksCodex pins that a codex check parses with its unix socket
// endpoint and the account it pins, and that the provider carries no
// credential reference and no model dimension to default (#985).
func TestParseChecksCodex(t *testing.T) {
	const doc = `checks:
  - capacityID: codex-pool
    provider: codex
    baseURL: unix:///run/app-server/app-server.sock
    accountId: acc_123
`
	checks, err := ParseChecks([]byte(doc))
	if err != nil {
		t.Fatalf("ParseChecks: %v", err)
	}
	if checks[0].BaseURL != "unix:///run/app-server/app-server.sock" {
		t.Fatalf("BaseURL = %q, want the unix socket endpoint", checks[0].BaseURL)
	}
	if checks[0].AccountID != "acc_123" {
		t.Fatalf("AccountID = %q, want acc_123", checks[0].AccountID)
	}
	if checks[0].ModelName != "" {
		t.Fatalf("ModelName = %q, want none", checks[0].ModelName)
	}
	if checks[0].CredentialSecretName != "" || checks[0].CredentialSecretKey != "" {
		t.Fatalf("credential reference = %q/%q, want none: the provider presents no bearer", checks[0].CredentialSecretName, checks[0].CredentialSecretKey)
	}
}

func zaiCheck() CheckConfig {
	return CheckConfig{
		CapacityID:           "zai-pool",
		ProviderName:         ProviderZai,
		CredentialSecretName: "courier-zai",
		CredentialSecretKey:  "token",
	}
}

// TestValidateCheckZai pins the zai check's validation contract: the coding
// plan key reference is mandatory, the shared prompt pool takes no modelName,
// the provider has no query or backend-sample dimension, and the origin stays
// on https unless the host is loopback (#983).
func TestValidateCheckZai(t *testing.T) {
	cases := []struct {
		name    string
		cfg     CheckConfig
		wantErr string
	}{
		{"valid", zaiCheck(), ""},
		{"modelName rejected", func() CheckConfig { c := zaiCheck(); c.ModelName = "glm-4.6"; return c }(), "no model dimension"},
		{"query rejected", func() CheckConfig { c := zaiCheck(); c.Query = "up"; return c }(), "does not read a query expression"},
		{"maxSampleAgeSeconds rejected", func() CheckConfig { c := zaiCheck(); c.MaxSampleAgeSeconds = 60; return c }(), "maxSampleAgeSeconds is not supported"},
		{"missing credential secret name", func() CheckConfig { c := zaiCheck(); c.CredentialSecretName = ""; return c }(), "credentialSecretName is required"},
		{"missing credential secret key", func() CheckConfig { c := zaiCheck(); c.CredentialSecretKey = ""; return c }(), "credentialSecretKey is required"},
		{"http origin rejected", func() CheckConfig { c := zaiCheck(); c.BaseURL = "http://api.z.ai"; return c }(), "https"},
		{"china region origin accepted", func() CheckConfig { c := zaiCheck(); c.BaseURL = "https://bigmodel.cn"; return c }(), ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			err := ValidateCheck(&cfg)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("ValidateCheck: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ValidateCheck error = %v, want containing %q", err, tc.wantErr)
			}
			if !strings.HasPrefix(err.Error(), "check ") {
				t.Fatalf("error %q lacks check prefix", err)
			}
		})
	}
}

// TestParseChecksZaiAppliesDefaults pins that a zai check takes the global
// origin and no model name, because the coding plan prompt pool is shared
// across models (#983).
func TestParseChecksZaiAppliesDefaults(t *testing.T) {
	const doc = `checks:
  - capacityID: zai-pool
    provider: zai
    credentialSecretName: courier-zai
    credentialSecretKey: token
`
	checks, err := ParseChecks([]byte(doc))
	if err != nil {
		t.Fatalf("ParseChecks: %v", err)
	}
	if checks[0].BaseURL != zaiDefaultBaseURL {
		t.Fatalf("BaseURL = %q, want %q", checks[0].BaseURL, zaiDefaultBaseURL)
	}
	if checks[0].ModelName != "" {
		t.Fatalf("ModelName = %q, want empty", checks[0].ModelName)
	}
	if _, err := ParseChecks([]byte(doc + "    modelName: glm-4.6\n")); err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Fatalf("ParseChecks(modelName) error = %v, want not supported", err)
	}
}

func neuralwattCheck() CheckConfig {
	return CheckConfig{
		CapacityID:           "neuralwatt-pool",
		ProviderName:         ProviderNeuralwatt,
		CredentialSecretName: "courier-neuralwatt",
		CredentialSecretKey:  "token",
	}
}

// TestValidateCheckNeuralwatt pins the neuralwatt check's validation contract:
// the API key reference is mandatory, the account-wide document takes no
// modelName, accountId, query, or backend-sample dimension, and the origin
// stays on https unless the host is loopback (#984).
func TestValidateCheckNeuralwatt(t *testing.T) {
	cases := []struct {
		name    string
		cfg     CheckConfig
		wantErr string
	}{
		{"valid", neuralwattCheck(), ""},
		{"modelName rejected", func() CheckConfig { c := neuralwattCheck(); c.ModelName = "nw-1"; return c }(), "no model dimension"},
		{"query rejected", func() CheckConfig { c := neuralwattCheck(); c.Query = "up"; return c }(), "does not read a query expression"},
		{"maxSampleAgeSeconds rejected", func() CheckConfig { c := neuralwattCheck(); c.MaxSampleAgeSeconds = 60; return c }(), "maxSampleAgeSeconds is not supported"},
		{"accountId rejected", func() CheckConfig { c := neuralwattCheck(); c.AccountID = "acc_123"; return c }(), "does not report an account"},
		{"missing credential secret name", func() CheckConfig { c := neuralwattCheck(); c.CredentialSecretName = ""; return c }(), "credentialSecretName is required"},
		{"missing credential secret key", func() CheckConfig { c := neuralwattCheck(); c.CredentialSecretKey = ""; return c }(), "credentialSecretKey is required"},
		{"http origin rejected", func() CheckConfig { c := neuralwattCheck(); c.BaseURL = "http://api.neuralwatt.com"; return c }(), "https"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			err := ValidateCheck(&cfg)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("ValidateCheck: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ValidateCheck error = %v, want containing %q", err, tc.wantErr)
			}
			if !strings.HasPrefix(err.Error(), "check ") {
				t.Fatalf("error %q lacks check prefix", err)
			}
		})
	}
}
