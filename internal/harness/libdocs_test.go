package harness

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// fakeLibDocsFetcher is a local fixture: no network, no provider.
type fakeLibDocsFetcher struct {
	calls  int32
	result LibDocsResult
	err    error
	delay  time.Duration
}

func (f *fakeLibDocsFetcher) Fetch(ctx context.Context, req LibDocsRequest) (LibDocsResult, error) {
	atomic.AddInt32(&f.calls, 1)
	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-ctx.Done():
			return LibDocsResult{}, ctx.Err()
		}
	}
	if f.err != nil {
		return LibDocsResult{}, f.err
	}
	return f.result, nil
}

func libDocsFixtureFetcher() *fakeLibDocsFetcher {
	return &fakeLibDocsFetcher{result: LibDocsResult{
		Library: "owner/pkg", Version: "1.2.3", Topic: "overview", Source: "fixture-docs",
		Entries: []LibDocsEntry{{Heading: "Intro", Text: "public docs excerpt"}},
	}}
}

func libDocsCoordinator(t *testing.T, cfg *LibDocsConfig) *Coordinator {
	t.Helper()
	c, err := NewCoordinator(CoordinatorConfig{
		Transport: &Gateway{BaseURL: "http://unused.invalid"},
		Bindings:  testBindings(),
		LibDocs:   cfg,
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func enabledLibDocs(fetcher LibDocsFetcher) *LibDocsConfig {
	return &LibDocsConfig{Enabled: true, Source: "fixture-docs", Fetcher: fetcher}
}

func TestLibDocsVersionedLookupShowsSourceAndVersion(t *testing.T) {
	fetcher := libDocsFixtureFetcher()
	c := libDocsCoordinator(t, enabledLibDocs(fetcher))
	if !containsTool(c.coordinatorTools(), toolLibDocs) {
		t.Fatal("enabled libdocs must offer the tool")
	}
	result := c.runTool(context.TODO(), ToolCall{ID: "d1", Name: toolLibDocs, Arguments: `{"library":"owner/pkg","version":"1.2.3","topic":"overview"}`}, "")
	if result.IsError {
		t.Fatalf("libdocs result = %+v", result)
	}
	for _, want := range []string{"fixture-docs", "1.2.3", "public docs excerpt"} {
		if !strings.Contains(result.Content, want) {
			t.Fatalf("content %q missing %q", result.Content, want)
		}
	}
}

func TestLibDocsDisabledIsAbsentAndUnavailable(t *testing.T) {
	c := libDocsCoordinator(t, nil)
	if containsTool(c.coordinatorTools(), toolLibDocs) {
		t.Fatal("disabled libdocs must not offer the tool")
	}
	result := c.runTool(context.TODO(), ToolCall{ID: "d1", Name: toolLibDocs, Arguments: `{"library":"owner/pkg"}`}, "")
	if !result.IsError || !strings.Contains(result.Content, "not configured") {
		t.Fatalf("disabled result = %+v", result)
	}
	var lookup *LibDocsLookup
	if _, err := lookup.Lookup(context.TODO(), RoleCoordinator, LibDocsRequest{Library: "owner/pkg"}); !errors.Is(err, ErrLibDocsDisabled) {
		t.Fatalf("nil lookup error = %v, want ErrLibDocsDisabled", err)
	}
	if _, err := NewLibDocsLookup(&LibDocsConfig{Enabled: true, Source: "x"}); err == nil {
		t.Fatal("enabled config without fetcher must fail closed")
	}
}

func TestLibDocsDeniedRoleFetchesNothing(t *testing.T) {
	fetcher := libDocsFixtureFetcher()
	c := libDocsCoordinator(t, enabledLibDocs(fetcher))
	// Sub-agent dispatch is denied before any fetch.
	result := c.runTool(context.TODO(), ToolCall{ID: "d1", Name: toolLibDocs, Arguments: `{"library":"owner/pkg"}`}, "b1")
	if !result.IsError || !strings.Contains(result.Content, "sub-agents") {
		t.Fatalf("subagent result = %+v", result)
	}
	lookup, err := NewLibDocsLookup(enabledLibDocs(fetcher))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lookup.Lookup(context.TODO(), "reviewer", LibDocsRequest{Library: "owner/pkg"}); !errors.Is(err, ErrLibDocsDenied) {
		t.Fatalf("denied error = %v", err)
	}
	if got := atomic.LoadInt32(&fetcher.calls); got != 0 {
		t.Fatalf("fetcher calls = %d, want 0", got)
	}
}

func TestLibDocsUnsafeInputRejectedBeforeFetch(t *testing.T) {
	fetcher := libDocsFixtureFetcher()
	lookup, err := NewLibDocsLookup(enabledLibDocs(fetcher))
	if err != nil {
		t.Fatal(err)
	}
	for _, req := range []LibDocsRequest{
		{Library: "https://evil.example/pkg"}, {Library: "../secret"}, {Library: "pkg?x=1"},
		{Library: "owner/pkg", Version: "latest"}, {Library: "owner/pkg", Version: "1.2.3; rm -rf /"},
		{Library: "owner/pkg", Topic: "source-code"}, {Library: ""}, {Library: "owner/pkg", Version: "1.2"},
	} {
		if _, err := lookup.Lookup(context.TODO(), RoleCoordinator, req); !errors.Is(err, ErrLibDocsInvalid) {
			t.Fatalf("request %+v error = %v, want ErrLibDocsInvalid", req, err)
		}
	}
	if got := atomic.LoadInt32(&fetcher.calls); got != 0 {
		t.Fatalf("fetcher calls = %d, want 0", got)
	}
}

func TestLibDocsTimeoutIsUnavailable(t *testing.T) {
	fetcher := libDocsFixtureFetcher()
	fetcher.delay = time.Second
	cfg := enabledLibDocs(fetcher)
	cfg.Timeout = 10 * time.Millisecond
	lookup, err := NewLibDocsLookup(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lookup.Lookup(context.TODO(), RoleCoordinator, LibDocsRequest{Library: "owner/pkg", Version: "1.2.3"}); !errors.Is(err, ErrLibDocsUnavailable) {
		t.Fatalf("timeout error = %v", err)
	}
}

func TestLibDocsExcessiveOutputIsUnavailable(t *testing.T) {
	fetcher := libDocsFixtureFetcher()
	fetcher.result.Entries = []LibDocsEntry{{Heading: "Big", Text: strings.Repeat("x", 1<<20)}}
	cfg := enabledLibDocs(fetcher)
	cfg.MaxBytes = 1024
	lookup, err := NewLibDocsLookup(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lookup.Lookup(context.TODO(), RoleCoordinator, LibDocsRequest{Library: "owner/pkg", Version: "1.2.3"}); !errors.Is(err, ErrLibDocsUnavailable) {
		t.Fatalf("oversize error = %v", err)
	}
	fetcher2 := libDocsFixtureFetcher()
	fetcher2.result.Entries = make([]LibDocsEntry, 9)
	for i := range fetcher2.result.Entries {
		fetcher2.result.Entries[i] = LibDocsEntry{Heading: "H", Text: "text"}
	}
	cfg2 := enabledLibDocs(fetcher2)
	cfg2.MaxEntries = 8
	lookup2, err := NewLibDocsLookup(cfg2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lookup2.Lookup(context.TODO(), RoleCoordinator, LibDocsRequest{Library: "owner/pkg", Version: "1.2.3"}); !errors.Is(err, ErrLibDocsUnavailable) {
		t.Fatalf("too-many-entries error = %v", err)
	}
}

func TestLibDocsFetcherErrorAndVersionMismatchAreUnavailable(t *testing.T) {
	fetcher := libDocsFixtureFetcher()
	fetcher.err = errors.New("provider secret detail must not leak")
	lookup, err := NewLibDocsLookup(enabledLibDocs(fetcher))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lookup.Lookup(context.TODO(), RoleCoordinator, LibDocsRequest{Library: "owner/pkg", Version: "1.2.3"}); !errors.Is(err, ErrLibDocsUnavailable) {
		t.Fatalf("fetch error = %v", err)
	}
	fetcher.err = nil
	fetcher.result.Version = "9.9.9"
	if _, err := lookup.Lookup(context.TODO(), RoleCoordinator, LibDocsRequest{Library: "owner/pkg", Version: "1.2.3"}); !errors.Is(err, ErrLibDocsUnavailable) {
		t.Fatalf("version mismatch error = %v", err)
	}
}

func TestLibDocsUnversionedLookupRejectsMalformedFetcherVersion(t *testing.T) {
	for _, version := range []string{"latest", "https://evil.example/pkg", "1.2", "01.2.3"} {
		fetcher := libDocsFixtureFetcher()
		fetcher.result.Version = version
		lookup, err := NewLibDocsLookup(enabledLibDocs(fetcher))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := lookup.Lookup(context.TODO(), RoleCoordinator, LibDocsRequest{Library: "owner/pkg"}); !errors.Is(err, ErrLibDocsUnavailable) {
			t.Fatalf("fetcher version %q error = %v, want ErrLibDocsUnavailable", version, err)
		}
	}
}

func TestLibDocsVersionLeadingZeroAndSeparatorRejected(t *testing.T) {
	fetcher := libDocsFixtureFetcher()
	lookup, err := NewLibDocsLookup(enabledLibDocs(fetcher))
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range []string{"01.2.3", "1.02.3", "1.2.03", "1.2.3-.alpha", "1.2.3+.alpha", "1.2.3-alpha.-beta"} {
		if _, err := lookup.Lookup(context.TODO(), RoleCoordinator, LibDocsRequest{Library: "owner/pkg", Version: version}); !errors.Is(err, ErrLibDocsInvalid) {
			t.Fatalf("version %q error = %v, want ErrLibDocsInvalid", version, err)
		}
	}
	if got := atomic.LoadInt32(&fetcher.calls); got != 0 {
		t.Fatalf("fetcher calls = %d, want 0", got)
	}
	for _, version := range []string{"0.2.3", "1.2.3-alpha", "1.2.3+build"} {
		if !validLibDocsVersion(version) {
			t.Fatalf("version %q should be valid", version)
		}
	}
}

func TestLibDocsRequestCountExhaustionIsUnavailable(t *testing.T) {
	fetcher := libDocsFixtureFetcher()
	cfg := enabledLibDocs(fetcher)
	cfg.MaxRequests = 2
	lookup, err := NewLibDocsLookup(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err := lookup.Lookup(context.TODO(), RoleCoordinator, LibDocsRequest{Library: "owner/pkg", Version: "1.2.3"}); err != nil {
			t.Fatalf("lookup %d error = %v, want nil", i, err)
		}
	}
	if _, err := lookup.Lookup(context.TODO(), RoleCoordinator, LibDocsRequest{Library: "owner/pkg", Version: "1.2.3"}); !errors.Is(err, ErrLibDocsUnavailable) {
		t.Fatalf("exhausted error = %v, want ErrLibDocsUnavailable", err)
	}
	if got := atomic.LoadInt32(&fetcher.calls); got != 2 {
		t.Fatalf("fetcher calls = %d, want 2", got)
	}
}

func TestLibDocsTrailingJSONRejected(t *testing.T) {
	fetcher := libDocsFixtureFetcher()
	c := libDocsCoordinator(t, enabledLibDocs(fetcher))
	result := c.runTool(context.TODO(), ToolCall{ID: "d1", Name: toolLibDocs, Arguments: `{"library":"owner/pkg","version":"1.2.3"} {"extra":1}`}, "")
	if !result.IsError {
		t.Fatalf("trailing JSON result = %+v, want error", result)
	}
	if got := atomic.LoadInt32(&fetcher.calls); got != 0 {
		t.Fatalf("fetcher calls = %d, want 0", got)
	}
}
