package extcap

import (
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	utilvalidation "k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/yaml"
)

// checkDocument is the wire shape of the external capacity checks file
// rendered by the chart and loaded via --external-capacity-checks-file.
type checkDocument struct {
	Checks []CheckConfig `json:"checks"`
}

// ParseChecks decodes a checks document strictly — unknown fields, including
// any inline token value, are rejected — then validates and defaults each
// check. At least one check is required: an empty file is a wiring mistake,
// not a way to disable the feature.
func ParseChecks(data []byte) ([]CheckConfig, error) {
	var document checkDocument
	if err := yaml.UnmarshalStrict(data, &document); err != nil {
		return nil, fmt.Errorf("parse external capacity checks: %w", err)
	}
	if len(document.Checks) == 0 {
		return nil, errors.New("external capacity checks: at least one check is required")
	}
	checks := make([]CheckConfig, 0, len(document.Checks))
	seen := make(map[string]int, len(document.Checks))
	for i := range document.Checks {
		if err := ValidateCheck(&document.Checks[i]); err != nil {
			return nil, fmt.Errorf("check %d: %w", i, err)
		}
		if first, ok := seen[document.Checks[i].CapacityID]; ok {
			return nil, fmt.Errorf("check %d: duplicate capacityID %q, first defined at check %d", i, document.Checks[i].CapacityID, first)
		}
		seen[document.Checks[i].CapacityID] = i
		checks = append(checks, document.Checks[i])
	}
	return checks, nil
}

// ValidateCheck trims, defaults, and bounds one check in place; New applies
// it to every entry. Errors are prefixed with check %q so a file-level
// failure names the offending identity.
func ValidateCheck(cfg *CheckConfig) error {
	cfg.CapacityID = strings.TrimSpace(cfg.CapacityID)
	name := fmt.Sprintf("check %q", cfg.CapacityID)
	if cfg.CapacityID == "" {
		return fmt.Errorf("%s: capacityID is required", name)
	}
	// The identity vocabulary is LaneProfile's own: a name (DNS subdomain)
	// or an opaque trimmed capacityGroup, at most 253 characters. Anything
	// narrower would make real shared-pool identities inexpressible (#981).
	// Rune count, matching the CRD MaxLength semantics.
	if n := utf8.RuneCountInString(cfg.CapacityID); n > maxCapacityIDLength {
		return fmt.Errorf("%s: capacityID must not exceed %d characters; got %d", name, maxCapacityIDLength, n)
	}
	cfg.ProviderName = strings.TrimSpace(cfg.ProviderName)
	if cfg.ProviderName == "" {
		return fmt.Errorf("%s: provider is required", name)
	}
	spec, ok := builtinProviders[cfg.ProviderName]
	if !ok {
		return fmt.Errorf("%s: unknown provider %q", name, cfg.ProviderName)
	}
	cfg.ModelName = strings.TrimSpace(cfg.ModelName)
	switch {
	case spec.measuredModel != "" && cfg.ModelName == "":
		cfg.ModelName = spec.measuredModel
	case spec.measuredModel != "" && cfg.ModelName != spec.measuredModel:
		return fmt.Errorf("%s: provider %q measures only %q; modelName %q is not supported", name, cfg.ProviderName, spec.measuredModel, cfg.ModelName)
	case spec.measuredModel == "" && spec.requiresModel && cfg.ModelName == "":
		return fmt.Errorf("%s: modelName is required", name)
	case spec.measuredModel == "" && !spec.requiresModel && cfg.ModelName != "":
		return fmt.Errorf("%s: provider %q has no model dimension; modelName %q is not supported", name, cfg.ProviderName, cfg.ModelName)
	}
	cfg.AccountID = strings.TrimSpace(cfg.AccountID)
	if spec.requiresAccountID && cfg.AccountID == "" {
		return fmt.Errorf("%s: accountId is required provider %q", name, cfg.ProviderName)
	}
	if cfg.AccountID != "" {
		if !spec.supportsAccountID {
			return fmt.Errorf("%s: provider %q does not report an account; accountId is not supported", name, cfg.ProviderName)
		}
		// Rune count, matching the CRD MaxLength semantics.
		if n := utf8.RuneCountInString(cfg.AccountID); n > maxCapacityIDLength {
			return fmt.Errorf("%s: accountId must not exceed %d characters; got %d", name, maxCapacityIDLength, n)
		}
	}
	if cfg.BlockAtPercent == nil {
		cfg.BlockAtPercent = percent(DefaultBlockAtPercent)
	}
	if cfg.ResumeAtPercent == nil {
		cfg.ResumeAtPercent = percent(DefaultResumeAtPercent)
	}
	if *cfg.BlockAtPercent < 1 || *cfg.BlockAtPercent > 100 {
		return fmt.Errorf("%s: blockAtPercent %v is outside [1,100]", name, *cfg.BlockAtPercent)
	}
	if *cfg.ResumeAtPercent < 1 || *cfg.ResumeAtPercent > 100 {
		return fmt.Errorf("%s: resumeAtPercent %v is outside [1,100]", name, *cfg.ResumeAtPercent)
	}
	if *cfg.BlockAtPercent > *cfg.ResumeAtPercent {
		return fmt.Errorf("%s: blockAtPercent %v must not exceed resumeAtPercent %v", name, *cfg.BlockAtPercent, *cfg.ResumeAtPercent)
	}
	if cfg.EngineCapacity < 0 {
		return fmt.Errorf("%s: engineCapacity %d must not be negative", name, cfg.EngineCapacity)
	}
	if cfg.EngineCapacity == 0 {
		if cfg.SlotCapacityURL == "" && (cfg.EngineCeilingPercent != nil || cfg.ReservedSlots != 0) {
			return fmt.Errorf("%s: engineCeilingPercent and reservedSlots require engineCapacity or slotCapacityURL", name)
		}
		if cfg.EngineCeilingPercent != nil && (math.IsNaN(*cfg.EngineCeilingPercent) || math.IsInf(*cfg.EngineCeilingPercent, 0) || *cfg.EngineCeilingPercent <= 0 || *cfg.EngineCeilingPercent > 100) {
			return fmt.Errorf("%s: engineCeilingPercent %v is outside (0,100]", name, *cfg.EngineCeilingPercent)
		}
		if cfg.ReservedSlots != 0 {
			return fmt.Errorf("%s: reservedSlots %d requires engineCapacity", name, cfg.ReservedSlots)
		}
	} else {
		if cfg.EngineCeilingPercent != nil && (math.IsNaN(*cfg.EngineCeilingPercent) || math.IsInf(*cfg.EngineCeilingPercent, 0) || *cfg.EngineCeilingPercent <= 0 || *cfg.EngineCeilingPercent > 100) {
			return fmt.Errorf("%s: engineCeilingPercent %v is outside (0,100]", name, *cfg.EngineCeilingPercent)
		}
		if cfg.ReservedSlots < 0 {
			return fmt.Errorf("%s: reservedSlots %d must not be negative", name, cfg.ReservedSlots)
		}
		if cfg.ReservedSlots > cfg.EngineCapacity {
			return fmt.Errorf("%s: reservedSlots %d must not exceed engineCapacity %d", name, cfg.ReservedSlots, cfg.EngineCapacity)
		}
	}
	if cfg.PollIntervalSeconds == nil {
		cfg.PollIntervalSeconds = seconds(int(DefaultPollInterval / time.Second))
	}
	if d := time.Duration(*cfg.PollIntervalSeconds) * time.Second; d < MinPollInterval || d > MaxPollInterval {
		return fmt.Errorf("%s: pollIntervalSeconds %d is outside [%d,%d]", name, *cfg.PollIntervalSeconds, int(MinPollInterval/time.Second), int(MaxPollInterval/time.Second))
	}
	if cfg.TimeoutSeconds == nil {
		cfg.TimeoutSeconds = seconds(int(DefaultTimeout / time.Second))
	}
	if d := time.Duration(*cfg.TimeoutSeconds) * time.Second; d < MinTimeout || d > MaxTimeout {
		return fmt.Errorf("%s: timeoutSeconds %d is outside [%d,%d]", name, *cfg.TimeoutSeconds, int(MinTimeout/time.Second), int(MaxTimeout/time.Second))
	}
	if cfg.MaxAgeSeconds != 0 {
		d := time.Duration(cfg.MaxAgeSeconds) * time.Second
		if d < MinFreshness || d > MaxFreshness {
			return fmt.Errorf("%s: maxAgeSeconds %d is outside [%d,%d]", name, cfg.MaxAgeSeconds, int(MinFreshness/time.Second), int(MaxFreshness/time.Second))
		}
		if poll := time.Duration(*cfg.PollIntervalSeconds) * time.Second; d < poll {
			return fmt.Errorf("%s: maxAgeSeconds %d must cover at least one poll interval (%ds)", name, cfg.MaxAgeSeconds, *cfg.PollIntervalSeconds)
		}
	}
	cfg.Query = strings.TrimSpace(cfg.Query)
	if spec.requiresQuery {
		if cfg.Query == "" {
			return fmt.Errorf("%s: query is required for provider %q", name, cfg.ProviderName)
		}
	} else if cfg.Query != "" {
		return fmt.Errorf("%s: provider %q does not read a query expression", name, cfg.ProviderName)
	}
	cfg.SlotActiveQuery = strings.TrimSpace(cfg.SlotActiveQuery)
	cfg.SlotQueuedQuery = strings.TrimSpace(cfg.SlotQueuedQuery)
	cfg.SlotCapacityURL = strings.TrimSpace(cfg.SlotCapacityURL)
	if (cfg.SlotActiveQuery == "") != (cfg.SlotQueuedQuery == "") {
		return fmt.Errorf("%s: slotActiveQuery and slotQueuedQuery must be set together", name)
	}
	if cfg.SlotActiveQuery != "" {
		if cfg.ProviderName != ProviderPrometheus {
			return fmt.Errorf("%s: provider %q does not read slot queries", name, cfg.ProviderName)
		}
		if cfg.EngineCapacity == 0 && cfg.SlotCapacityURL == "" {
			return fmt.Errorf("%s: slot queries require engineCapacity or slotCapacityURL", name)
		}
	}
	if cfg.SlotCapacityURL != "" {
		if cfg.ProviderName != ProviderPrometheus {
			return fmt.Errorf("%s: provider %q does not read slot capacity", name, cfg.ProviderName)
		}
		if cfg.SlotActiveQuery == "" {
			return fmt.Errorf("%s: slotCapacityURL requires slot queries", name)
		}
		if err := validateSlotCapacityURL(name, cfg.SlotCapacityURL); err != nil {
			return err
		}
	}
	if spec.requiresSampleAge {
		if cfg.MaxSampleAgeSeconds == 0 {
			return fmt.Errorf("%s: maxSampleAgeSeconds is required for provider %q", name, cfg.ProviderName)
		}
		if d := time.Duration(cfg.MaxSampleAgeSeconds) * time.Second; d < MinFreshness || d > MaxFreshness {
			return fmt.Errorf("%s: maxSampleAgeSeconds %d is outside [%d,%d]", name, cfg.MaxSampleAgeSeconds, int(MinFreshness/time.Second), int(MaxFreshness/time.Second))
		}
	} else if cfg.MaxSampleAgeSeconds != 0 {
		return fmt.Errorf("%s: provider %q has no backend sample to age; maxSampleAgeSeconds is not supported", name, cfg.ProviderName)
	}
	// Credential presence decides whether a plain http origin is acceptable:
	// an insecure origin may carry a query but never a bearer.
	cfg.CredentialSecretName = strings.TrimSpace(cfg.CredentialSecretName)
	cfg.CredentialSecretKey = strings.TrimSpace(cfg.CredentialSecretKey)
	hasCredential := cfg.CredentialSecretName != "" || cfg.CredentialSecretKey != ""
	cfg.BaseURL = strings.TrimSpace(cfg.BaseURL)
	if cfg.BaseURL == "" {
		cfg.BaseURL = spec.defaultBaseURL
	}
	if spec.unixSocketEndpoint {
		if err := validateUnixSocketBaseURL(name, cfg.BaseURL); err != nil {
			return err
		}
	} else if err := validateBaseURL(name, cfg.BaseURL, !spec.allowInsecureBaseURL || hasCredential); err != nil {
		return err
	}
	switch {
	case spec.forbidsCredential && hasCredential:
		return fmt.Errorf("%s: provider %q presents no bearer; credentialSecretName and credentialSecretKey are not supported", name, cfg.ProviderName)
	case spec.requiresCredential && cfg.CredentialSecretName == "":
		return fmt.Errorf("%s: credentialSecretName is required", name)
	case spec.requiresCredential && cfg.CredentialSecretKey == "":
		return fmt.Errorf("%s: credentialSecretKey is required", name)
	case hasCredential && (cfg.CredentialSecretName == "" || cfg.CredentialSecretKey == ""):
		return fmt.Errorf("%s: credentialSecretName and credentialSecretKey must be set together", name)
	}
	if cfg.CredentialSecretName != "" {
		if subErrs := utilvalidation.IsDNS1123Subdomain(cfg.CredentialSecretName); len(subErrs) > 0 {
			return fmt.Errorf("%s: credentialSecretName %q is not a valid DNS-1123 subdomain; got: %s", name, cfg.CredentialSecretName, strings.Join(subErrs, ", "))
		}
		if keyErrs := utilvalidation.IsConfigMapKey(cfg.CredentialSecretKey); len(keyErrs) > 0 {
			return fmt.Errorf("%s: credentialSecretKey %q is not a valid secret key name; got: %s", name, cfg.CredentialSecretKey, strings.Join(keyErrs, ", "))
		}
	}
	return nil
}

func percent(v float64) *float64 { return &v }

func seconds(v int) *int { return &v }

// maxCapacityIDLength matches the LaneProfile name and capacityGroup ceiling
// (MaxLength 253, counted in runes), the vocabulary a check's capacityID
// answers to.
const maxCapacityIDLength = 253

// validateSlotCapacityURL checks a capacity-discovery endpoint shape: an
// http(s) origin with a host and no userinfo, query, or fragment. No
// credential is ever sent to it, so plain http to an in-cluster engine is
// acceptable. The error never quotes the URL.
func validateSlotCapacityURL(name, raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%s: slotCapacityURL is not a valid URL", name)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%s: slotCapacityURL must be an http(s) URL with a host", name)
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("%s: slotCapacityURL must not carry userinfo, a query, or a fragment", name)
	}
	return nil
}

// validateBaseURL keeps a credential off the wire in plaintext. When
// requireHTTPS is set, only https origins or plain http to a loopback host are
// accepted; a caller clears it only for a provider that allows an insecure
// origin AND a check that carries no credential, so an unauthenticated
// in-cluster endpoint is reachable while a bearer never leaves in cleartext
// (#982). Either way userinfo, query, and fragment are refused. Errors never
// quote the raw URL: it may itself carry the credentials the check was meant to
// keep in a Secret.
func validateBaseURL(name, raw string, requireHTTPS bool) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%s: baseURL is not a valid URL", name)
	}
	if u.User != nil {
		return fmt.Errorf("%s: baseURL must not carry userinfo; credentials belong in the credential Secret reference", name)
	}
	if u.Host == "" {
		return fmt.Errorf("%s: baseURL must include a host", name)
	}
	switch u.Scheme {
	case "https":
	case "http":
		if requireHTTPS && !hostIsLoopback(u.Hostname()) {
			return fmt.Errorf("%s: baseURL must be https unless the host is loopback", name)
		}
	default:
		return fmt.Errorf("%s: baseURL must use the https scheme (or http with a loopback host)", name)
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return fmt.Errorf("%s: baseURL must not carry a query or fragment", name)
	}
	return nil
}

// maxUnixSocketPathLength is the Linux sun_path limit: a socket path must fit
// 107 bytes plus the NUL, so a longer path could never dial.
const maxUnixSocketPathLength = 107

// validateUnixSocketBaseURL keeps a socket endpoint an explicit, absolute
// path: the unix scheme, no userinfo, host, query, or fragment, and a path a
// connect() can address. The socket file itself is the credential, so a
// relative or ambient default is refused: the manager must reach exactly the
// socket the operator named (#985).
func validateUnixSocketBaseURL(name, raw string) error {
	_, err := unixSocketPath(name, raw)
	return err
}

// unixSocketPath applies the same full policy and returns the absolute socket
// path, so a provider constructor reuses the check's validation instead of a
// narrower duplicate.
func unixSocketPath(name, raw string) (string, error) {
	if raw == "" {
		return "", fmt.Errorf("%s: baseURL is required", name)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("%s: baseURL is not a valid URL", name)
	}
	if u.Scheme != "unix" || !strings.HasPrefix(raw, "unix://") {
		return "", fmt.Errorf("%s: baseURL must use the unix:// scheme", name)
	}
	if u.Opaque != "" {
		return "", fmt.Errorf("%s: baseURL must be a unix:// absolute socket path", name)
	}
	if u.User != nil {
		return "", fmt.Errorf("%s: baseURL must not carry userinfo; the socket file itself is the credential", name)
	}
	if u.Host != "" {
		return "", fmt.Errorf("%s: baseURL must not carry a host; the socket path follows unix://", name)
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", fmt.Errorf("%s: baseURL must not carry a query or fragment", name)
	}
	if !strings.HasPrefix(u.Path, "/") {
		return "", fmt.Errorf("%s: baseURL must carry an absolute socket path", name)
	}
	if len(u.Path) > maxUnixSocketPathLength {
		return "", fmt.Errorf("%s: socket path must not exceed %d bytes; got %d", name, maxUnixSocketPathLength, len(u.Path))
	}
	return u.Path, nil
}

// hostIsLoopback reports whether a URL host names the loopback interface, by
// name or by IP address, so a plaintext origin is only ever pointed at a host
// the operator reaches locally.
func hostIsLoopback(host string) bool {
	if host == "localhost" {
		return true
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback()
	}
	return false
}
