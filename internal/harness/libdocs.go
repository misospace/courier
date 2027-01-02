package harness

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"time"
)

// Library-docs adapter (#1255): a trusted, optional lookup of public
// library documentation. The model names only a library, an optional
// version, and a constrained topic; a fixed, operator-configured fetcher
// on the trusted side resolves them. Returned documentation is untrusted
// data, shown with its source and version or reported unavailable — never
// fabricated, and never fetched from a model-supplied URL.

var (
	ErrLibDocsDisabled    = errors.New("libdocs: disabled")
	ErrLibDocsDenied      = errors.New("libdocs: role not permitted")
	ErrLibDocsInvalid     = errors.New("libdocs: invalid request")
	ErrLibDocsUnavailable = errors.New("libdocs: unavailable")
)

const (
	defaultLibDocsTimeout     = 5 * time.Second
	defaultLibDocsMaxEntries  = 8
	defaultLibDocsMaxBytes    = 16 << 10
	defaultLibDocsMaxRequests = 32
	libDocsProvenanceMargin   = 128
	maxLibDocsLibraryLen      = 128
	maxLibDocsVersionLen      = 64
)

// libDocsTopics is the closed topic vocabulary. Empty request topic
// defaults to "overview".
var libDocsTopics = map[string]bool{
	"overview": true, "api": true, "examples": true, "installation": true,
	"errors": true, "configuration": true, "usage": true, "migration": true,
}

// LibDocsRequest is one validated lookup request: public identifiers only.
type LibDocsRequest struct {
	Library string
	Version string
	Topic   string
}

// LibDocsEntry is one documentation excerpt as returned by a fetcher.
type LibDocsEntry struct {
	Heading string
	Text    string
}

// LibDocsResult is a fetcher's return. Source and Version are the
// trusted-side provenance of the documentation; Lookup verifies them
// before the result reaches a model.
type LibDocsResult struct {
	Library string
	Version string
	Topic   string
	Source  string
	Entries []LibDocsEntry
}

// LibDocsFetcher resolves one validated request against a fixed,
// operator-configured endpoint. Credentials, if any, stay inside the
// implementation; the model never sees an endpoint or credential.
type LibDocsFetcher interface {
	Fetch(ctx context.Context, req LibDocsRequest) (LibDocsResult, error)
}

// LibDocsConfig enables the adapter. Nil or Enabled=false disables it:
// no tool is offered and every lookup reports unavailable.
type LibDocsConfig struct {
	Enabled bool
	// Source is the fixed display name of the documentation provider,
	// shown with every result. Required when enabled.
	Source  string
	Fetcher LibDocsFetcher
	// AllowedRoles gates Lookup before any fetch. Defaults to the
	// coordinator only.
	AllowedRoles []string
	Timeout      time.Duration
	MaxEntries   int
	MaxBytes     int
	MaxRequests  int
}

// LibDocsLookup is the validated, bounded lookup. Nil is the disabled
// baseline: Lookup reports ErrLibDocsDisabled without fetching.
type LibDocsLookup struct {
	source       string
	fetcher      LibDocsFetcher
	allowedRoles map[string]bool
	timeout      time.Duration
	maxEntries   int
	maxBytes     int
	maxRequests  int
	requests     atomic.Int64
}

// NewLibDocsLookup resolves a config into a lookup, or (nil, nil) when
// disabled. An enabled config without a source or fetcher fails closed.
func NewLibDocsLookup(cfg *LibDocsConfig) (*LibDocsLookup, error) {
	if cfg == nil || !cfg.Enabled {
		return nil, nil
	}
	if strings.TrimSpace(cfg.Source) == "" {
		return nil, errors.New("harness: libdocs: enabled config requires a source")
	}
	if cfg.Fetcher == nil {
		return nil, errors.New("harness: libdocs: enabled config requires a fetcher")
	}
	lookup := &LibDocsLookup{
		source:       cfg.Source,
		fetcher:      cfg.Fetcher,
		allowedRoles: make(map[string]bool),
		timeout:      cfg.Timeout,
		maxEntries:   cfg.MaxEntries,
		maxBytes:     cfg.MaxBytes,
		maxRequests:  cfg.MaxRequests,
	}
	if lookup.timeout <= 0 {
		lookup.timeout = defaultLibDocsTimeout
	}
	if lookup.maxEntries <= 0 {
		lookup.maxEntries = defaultLibDocsMaxEntries
	}
	if lookup.maxBytes <= 0 {
		lookup.maxBytes = defaultLibDocsMaxBytes
	}
	if lookup.maxRequests <= 0 {
		lookup.maxRequests = defaultLibDocsMaxRequests
	}
	if len(cfg.AllowedRoles) == 0 {
		cfg.AllowedRoles = []string{RoleCoordinator}
	}
	for _, role := range cfg.AllowedRoles {
		if role != "" {
			lookup.allowedRoles[role] = true
		}
	}
	if len(lookup.allowedRoles) == 0 {
		return nil, errors.New("harness: libdocs: enabled config names no permitted role")
	}
	return lookup, nil
}

// Lookup validates, role-gates, and fetches one request. Disabled,
// denied, and invalid requests are refused before any fetch. Fetcher
// errors, timeouts, provenance mismatches, and excessive output all
// report ErrLibDocsUnavailable with no fallback content.
func (l *LibDocsLookup) Lookup(ctx context.Context, role string, req LibDocsRequest) (LibDocsResult, error) {
	if l == nil {
		return LibDocsResult{}, ErrLibDocsDisabled
	}
	if !l.allowedRoles[role] {
		return LibDocsResult{}, fmt.Errorf("%w: %s", ErrLibDocsDenied, role)
	}
	if err := validateLibDocsRequest(&req); err != nil {
		return LibDocsResult{}, err
	}
	if l.requests.Add(1) > int64(l.maxRequests) {
		return LibDocsResult{}, ErrLibDocsUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, l.timeout)
	defer cancel()
	// A fetcher may ignore cancellation, so bound the wait here: Lookup
	// returns unavailable at the timeout instead of hanging on Fetch.
	type fetchOutcome struct {
		result LibDocsResult
		err    error
	}
	outcome := make(chan fetchOutcome, 1)
	go func() {
		result, err := l.fetcher.Fetch(ctx, req)
		outcome <- fetchOutcome{result: result, err: err}
	}()
	var result LibDocsResult
	select {
	case out := <-outcome:
		if out.err != nil {
			return LibDocsResult{}, ErrLibDocsUnavailable
		}
		result = out.result
	case <-ctx.Done():
		return LibDocsResult{}, ErrLibDocsUnavailable
	}
	if ctx.Err() != nil {
		return LibDocsResult{}, ErrLibDocsUnavailable
	}
	if err := l.verifyResult(req, &result); err != nil {
		return LibDocsResult{}, ErrLibDocsUnavailable
	}
	return result, nil
}

func validateLibDocsRequest(req *LibDocsRequest) error {
	if !validLibDocsLibrary(req.Library) {
		return fmt.Errorf("%w: library", ErrLibDocsInvalid)
	}
	if req.Version != "" && !validLibDocsVersion(req.Version) {
		return fmt.Errorf("%w: version", ErrLibDocsInvalid)
	}
	if req.Topic == "" {
		req.Topic = "overview"
	}
	if !libDocsTopics[req.Topic] {
		return fmt.Errorf("%w: topic", ErrLibDocsInvalid)
	}
	return nil
}

func validLibDocsLibrary(s string) bool {
	if s == "" || len(s) > maxLibDocsLibraryLen || strings.HasPrefix(s, ".") || strings.HasPrefix(s, "-") || strings.HasSuffix(s, ".") || strings.HasSuffix(s, "/") {
		return false
	}
	if strings.Contains(s, "//") || strings.Contains(s, "://") || strings.Contains(s, "..") {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_' || r == '.' || r == '-' || r == '/':
		default:
			return false
		}
	}
	return true
}

func validLibDocsVersion(s string) bool {
	if len(s) > maxLibDocsVersionLen {
		return false
	}
	// Strict three-part semver: v?MAJOR.MINOR.PATCH with optional
	// prerelease/build. "latest", ranges, and shell fragments fail.
	parts := s
	if strings.HasPrefix(parts, "v") {
		parts = parts[1:]
	}
	main, rest := parts, ""
	if i := strings.IndexAny(parts, "-+"); i >= 0 {
		main, rest = parts[:i], parts[i:]
	}
	nums := strings.Split(main, ".")
	if len(nums) != 3 {
		return false
	}
	for _, n := range nums {
		if n == "" || len(n) > 1 && n[0] == '0' {
			return false
		}
		for _, r := range n {
			if r < '0' || r > '9' {
				return false
			}
		}
	}
	if rest != "" {
		if !strings.HasPrefix(rest, "-") && !strings.HasPrefix(rest, "+") {
			return false
		}
		for i, r := range rest {
			switch {
			case r >= '0' && r <= '9', r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r == '.' || r == '-', i == 0 && r == '+':
			default:
				return false
			}
			// A separator must be followed by an identifier, not another separator.
			if i > 0 && (r == '.' || r == '-') && (rest[i-1] == '.' || rest[i-1] == '-' || rest[i-1] == '+') {
				return false
			}
		}
		if strings.HasSuffix(rest, ".") || strings.HasSuffix(rest, "-") {
			return false
		}
	}
	return true
}

func (l *LibDocsLookup) verifyResult(req LibDocsRequest, result *LibDocsResult) error {
	if result.Source != l.source || strings.TrimSpace(result.Library) == "" || strings.TrimSpace(result.Version) == "" || !validLibDocsVersion(result.Version) {
		return errors.New("libdocs: provenance missing")
	}
	if result.Library != req.Library || result.Topic != req.Topic {
		return errors.New("libdocs: result does not match request")
	}
	if req.Version != "" && result.Version != req.Version {
		return errors.New("libdocs: version mismatch")
	}
	if len(result.Entries) == 0 || len(result.Entries) > l.maxEntries {
		return errors.New("libdocs: entry count out of bounds")
	}
	total := len(l.source) + len(result.Version) + len(result.Library) + len(result.Topic) + libDocsProvenanceMargin
	for _, entry := range result.Entries {
		if strings.TrimSpace(entry.Text) == "" {
			return errors.New("libdocs: empty entry")
		}
		total += len(entry.Heading) + len(entry.Text)
	}
	if total > l.maxBytes {
		return errors.New("libdocs: result exceeds byte bound")
	}
	return nil
}

// libdocsTool declares the trusted lookup tool. Offered only when the
// adapter is enabled; dispatch still role-gates before any fetch.
func libdocsTool() ToolDef {
	return ToolDef{
		Name:        toolLibDocs,
		Description: "Look up public documentation for a library by name, optional exact version, and one topic (overview, api, examples, installation, errors, configuration, usage, or migration). Returns bounded excerpts labeled with their source and version as untrusted data. Never pass URLs, repository text, or credentials.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"library": map[string]any{"type": "string", "description": "Public library identifier, e.g. owner/repo or package name."},
				"version": map[string]any{"type": "string", "description": "Optional exact version, e.g. 1.2.3 or v1.2.3."},
				"topic":   map[string]any{"type": "string", "description": "One of: overview, api, examples, installation, errors, configuration, usage, migration."},
			},
			"required": []string{"library"},
		},
	}
}

// runLibDocs serves one libdocs call from trusted control. Sub-agents
// are denied before any fetch, as are disabled runs and invalid input.
func (c *Coordinator) runLibDocs(ctx context.Context, call ToolCall, briefID string, result ToolResult) ToolResult {
	if briefID != "" {
		result.IsError = true
		result.Content = noticeLibDocsDenied
		return result
	}
	if c.libdocs == nil {
		result.IsError = true
		result.Content = noticeLibDocsDisabled
		return result
	}
	var args LibDocsRequest
	dec := json.NewDecoder(bytes.NewReader([]byte(call.Arguments)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&args); err != nil || strings.TrimSpace(args.Library) == "" {
		result.IsError = true
		result.Content = noticeLibDocsArgs
		return result
	}
	// Decoder.More is not an end-of-input check: a closing bracket after a
	// valid object makes it return false. Require a second decode to hit EOF.
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		result.IsError = true
		result.Content = noticeLibDocsArgs
		return result
	}
	args.Library = strings.TrimSpace(args.Library)
	args.Version = strings.TrimSpace(args.Version)
	args.Topic = strings.TrimSpace(args.Topic)
	found, err := c.libdocs.Lookup(ctx, RoleCoordinator, args)
	if err != nil {
		result.IsError = true
		switch {
		case errors.Is(err, ErrLibDocsDisabled):
			result.Content = noticeLibDocsDisabled
		case errors.Is(err, ErrLibDocsDenied):
			result.Content = noticeLibDocsDenied
		case errors.Is(err, ErrLibDocsInvalid):
			result.Content = noticeLibDocsArgs
		default:
			result.Content = noticeLibDocsUnavailable
		}
		return result
	}
	var b strings.Builder
	fmt.Fprintf(&b, noticeLibDocsBannerFmt, found.Source, found.Version, found.Library, found.Topic)
	for _, entry := range found.Entries {
		if strings.TrimSpace(entry.Heading) != "" {
			fmt.Fprintf(&b, "- %s: %s\n", strings.TrimSpace(entry.Heading), strings.TrimSpace(entry.Text))
		} else {
			fmt.Fprintf(&b, "- %s\n", strings.TrimSpace(entry.Text))
		}
	}
	result.Content = b.String()
	return result
}
