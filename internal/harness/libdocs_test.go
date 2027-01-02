package harness

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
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

// blockingLibDocsFetcher ignores cancellation entirely, the case the
// cooperative fake cannot exercise: Lookup must still time out.
type blockingLibDocsFetcher struct {
	calls int32
}

func (f *blockingLibDocsFetcher) Fetch(ctx context.Context, req LibDocsRequest) (LibDocsResult, error) {
	atomic.AddInt32(&f.calls, 1)
	select {}
}

func TestLibDocsIgnoringFetcherTimesOut(t *testing.T) {
	lookup, err := NewLibDocsLookup(&LibDocsConfig{
		Enabled: true, Source: "fixture-docs", Fetcher: &blockingLibDocsFetcher{},
		Timeout: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := lookup.Lookup(context.Background(), RoleCoordinator, LibDocsRequest{Library: "owner/pkg", Version: "1.2.3"})
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrLibDocsUnavailable) {
			t.Fatalf("ignoring-fetcher error = %v, want ErrLibDocsUnavailable", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Lookup hung on a fetcher that ignores cancellation")
	}
}

func TestLibDocsTrailingJSONRejected(t *testing.T) {
	for _, args := range []string{
		`{"library":"owner/pkg","version":"1.2.3"} {"extra":1}`,
		`{"library":"owner/pkg","version":"1.2.3"}]`,
		`{"library":"owner/pkg","version":"1.2.3"}}`,
		`{"library":"owner/pkg","version":"1.2.3"} garbage`,
	} {
		fetcher := libDocsFixtureFetcher()
		c := libDocsCoordinator(t, enabledLibDocs(fetcher))
		result := c.runTool(context.TODO(), ToolCall{ID: "d1", Name: toolLibDocs, Arguments: args}, "")
		if !result.IsError {
			t.Fatalf("trailing JSON result for %s = %+v, want error", args, result)
		}
		if got := atomic.LoadInt32(&fetcher.calls); got != 0 {
			t.Fatalf("fetcher calls for %s = %d, want 0", args, got)
		}
	}
}

func TestParseLibDocsConfig(t *testing.T) {
	if cfg, err := ParseLibDocsConfig("", "", ""); cfg != nil || err != nil {
		t.Fatalf("empty config = %v, %v, want nil, nil", cfg, err)
	}
	cfg, err := ParseLibDocsConfig("https://context7.com/api/v2/", "", "key")
	if err != nil || cfg == nil || !cfg.Enabled || cfg.Source != "Context7" || cfg.Fetcher == nil {
		t.Fatalf("parsed config = %+v, %v", cfg, err)
	}
	if _, err := ParseLibDocsConfig("ftp://example.invalid/api", "", ""); err == nil {
		t.Fatal("non-http endpoint must fail closed")
	}
}

func TestContext7LibDocsFetcher(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("Authorization = %q, want Bearer test-key", r.Header.Get("Authorization"))
		}
		switch r.URL.Path {
		case "/api/v2/libs/search":
			if got := r.URL.Query().Get("libraryName"); got != "owner/pkg" {
				t.Errorf("libraryName = %q", got)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"id":"/owner/pkg","name":"pkg","versions":["latest","1.2.3"]}]`))
		case "/api/v2/context":
			if got := r.URL.Query().Get("libraryId"); got != "/owner/pkg" {
				t.Errorf("libraryId = %q", got)
			}
			if got := r.URL.Query().Get("version"); got != "1.2.3" {
				t.Errorf("version = %q", got)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"version":{"value":"1.2.3","status":"verified"},"codeSnippets":[{"codeTitle":"Install","codeList":[{"code":"go get owner/pkg"}]},{"codeTitle":"Use","codeList":[{"code":"pkg.Use()"}]} ],"infoSnippets":[{"content":"public docs excerpt"}]}`))
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	fetcher, err := NewContext7LibDocsFetcher(server.URL+"/api/v2", "Context7", "test-key", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	result, err := fetcher.Fetch(context.Background(), LibDocsRequest{Library: "owner/pkg", Version: "1.2.3", Topic: "overview"})
	if err != nil {
		t.Fatal(err)
	}
	if result.Library != "owner/pkg" || result.Version != "1.2.3" || result.Source != "Context7" || len(result.Entries) != 3 {
		t.Fatalf("result = %+v", result)
	}
	// Unversioned: the version is the context response's verified evidence.
	result, err = fetcher.Fetch(context.Background(), LibDocsRequest{Library: "owner/pkg", Topic: "overview"})
	if err != nil || result.Version != "1.2.3" {
		t.Fatalf("unversioned result = %+v, %v", result, err)
	}
}

func TestContext7LibDocsFetcherSkipsNonMatchingFirstResult(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/libs/search":
			_, _ = w.Write([]byte(`[{"id":"/other/pkg","name":"pkg","versions":["1.2.3"]},{"id":"/owner/pkg","name":"pkg","versions":["1.2.3"]}]`))
		case "/api/v2/context":
			if got := r.URL.Query().Get("libraryId"); got != "/owner/pkg" {
				t.Errorf("libraryId = %q, want /owner/pkg", got)
			}
			_, _ = w.Write([]byte(`{"version":{"value":"1.2.3","status":"verified"},"codeSnippets":[{"codeTitle":"T","codeList":[{"code":"x"}]}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	fetcher, err := NewContext7LibDocsFetcher(server.URL+"/api/v2", "Context7", "", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	result, err := fetcher.Fetch(context.Background(), LibDocsRequest{Library: "owner/pkg", Version: "1.2.3", Topic: "overview"})
	if err != nil || result.Library != "owner/pkg" {
		t.Fatalf("result = %+v, %v", result, err)
	}
}

func TestContext7LibDocsFetcherMatchesNameOnlyByFinalSegment(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/libs/search":
			_, _ = w.Write([]byte(`[{"id":"/owner/pkg","versions":["1.2.3"]}]`))
		case "/api/v2/context":
			_, _ = w.Write([]byte(`{"version":{"value":"1.2.3","status":"verified"},"codeSnippets":[{"codeTitle":"T","codeList":[{"code":"x"}]}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	fetcher, err := NewContext7LibDocsFetcher(server.URL+"/api/v2", "Context7", "", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fetcher.Fetch(context.Background(), LibDocsRequest{Library: "pkg", Version: "1.2.3", Topic: "overview"}); err != nil {
		t.Fatalf("name-only fetch: %v", err)
	}
}

func TestContext7LibDocsFetcherRejectsMismatchedIdentityAndVersion(t *testing.T) {
	cases := []struct {
		name        string
		searchBody  string
		contextBody string
		req         LibDocsRequest
	}{
		{
			name:       "no result matches",
			searchBody: `[{"id":"/other/pkg","name":"other","versions":["1.2.3"]}]`,
			req:        LibDocsRequest{Library: "owner/pkg", Version: "1.2.3", Topic: "overview"},
		},
		{
			name:       "name-only request matches two packages",
			searchBody: `[{"id":"/a/pkg","name":"pkg","versions":["1.2.3"]},{"id":"/b/pkg","name":"pkg","versions":["1.2.3"]}]`,
			req:        LibDocsRequest{Library: "pkg", Version: "1.2.3", Topic: "overview"},
		},
		{
			name:       "requested version not listed",
			searchBody: `[{"id":"/owner/pkg","name":"pkg","versions":["2.0.0"]}]`,
			req:        LibDocsRequest{Library: "owner/pkg", Version: "1.2.3", Topic: "overview"},
		},
		{
			name:        "context serves a different version",
			searchBody:  `[{"id":"/owner/pkg","name":"pkg","versions":["1.2.3"]}]`,
			contextBody: `{"version":{"value":"9.9.9","status":"verified"},"codeSnippets":[{"codeTitle":"T","codeList":[{"code":"x"}]}]}`,
			req:         LibDocsRequest{Library: "owner/pkg", Version: "1.2.3", Topic: "overview"},
		},
		{
			name:       "context gives no version evidence",
			searchBody: `[{"id":"/owner/pkg","name":"pkg","versions":["1.2.3"]}]`,
			req:        LibDocsRequest{Library: "owner/pkg", Version: "1.2.3", Topic: "overview"},
		},
		{
			name:        "context version has no status",
			searchBody:  `[{"id":"/owner/pkg","name":"pkg","versions":["1.2.3"]}]`,
			contextBody: `{"version":{"value":"1.2.3"},"codeSnippets":[{"codeTitle":"T","codeList":[{"code":"x"}]}]}`,
			req:         LibDocsRequest{Library: "owner/pkg", Version: "1.2.3", Topic: "overview"},
		},
		{
			name:       "unversioned context gives no version evidence",
			searchBody: `[{"id":"/owner/pkg","name":"pkg","versions":["1.2.3"]}]`,
			req:        LibDocsRequest{Library: "owner/pkg", Topic: "overview"},
		},
		{
			name:        "unversioned context version is a bare string",
			searchBody:  `[{"id":"/owner/pkg","name":"pkg","versions":["1.2.3"]}]`,
			contextBody: `{"version":"1.2.3","codeSnippets":[{"codeTitle":"T","codeList":[{"code":"x"}]}]}`,
			req:         LibDocsRequest{Library: "owner/pkg", Topic: "overview"},
		},
		{
			name:        "unversioned context version is unverified",
			searchBody:  `[{"id":"/owner/pkg","name":"pkg","versions":["1.2.3"]}]`,
			contextBody: `{"version":{"value":"1.2.3","status":"unverified"},"codeSnippets":[{"codeTitle":"T","codeList":[{"code":"x"}]}]}`,
			req:         LibDocsRequest{Library: "owner/pkg", Topic: "overview"},
		},
		{
			name:        "context version is unverified",
			searchBody:  `[{"id":"/owner/pkg","name":"pkg","versions":["1.2.3"]}]`,
			contextBody: `{"version":{"value":"1.2.3","status":"unverified"},"codeSnippets":[{"codeTitle":"T","codeList":[{"code":"x"}]}]}`,
			req:         LibDocsRequest{Library: "owner/pkg", Version: "1.2.3", Topic: "overview"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var contextCalls int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v2/libs/search":
					_, _ = w.Write([]byte(tc.searchBody))
				case "/api/v2/context":
					contextCalls++
					body := tc.contextBody
					if body == "" {
						body = `{"codeSnippets":[{"codeTitle":"T","codeList":[{"code":"x"}]}]}`
					}
					_, _ = w.Write([]byte(body))
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			fetcher, err := NewContext7LibDocsFetcher(server.URL+"/api/v2", "Context7", "", server.Client())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fetcher.Fetch(context.Background(), tc.req); err == nil {
				t.Fatal("fetch succeeded, want unavailable for mismatched identity/version")
			}
			if strings.Contains(tc.name, "context") && contextCalls == 0 {
				t.Fatal("context endpoint not exercised")
			}
		})
	}
}

func TestContext7LibDocsFetcherLabelsExplicitVersionAsRequested(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/libs/search":
			_, _ = w.Write([]byte(`[{"id":"/owner/pkg","name":"pkg","versions":["1.2.3"]}]`))
		case "/api/v2/context":
			_, _ = w.Write([]byte(`{"version":{"value":"v1.2.3","status":"verified"},"codeSnippets":[{"codeTitle":"T","codeList":[{"code":"x"}]}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	fetcher, err := NewContext7LibDocsFetcher(server.URL+"/api/v2", "Context7", "", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	lookup, err := NewLibDocsLookup(&LibDocsConfig{Enabled: true, Source: "Context7", Fetcher: fetcher})
	if err != nil || lookup == nil {
		t.Fatalf("lookup = %v, %v", lookup, err)
	}
	result, err := lookup.Lookup(context.Background(), RoleCoordinator, LibDocsRequest{Library: "owner/pkg", Version: "1.2.3", Topic: "overview"})
	if err != nil || result.Version != "1.2.3" {
		t.Fatalf("lookup = %+v, %v; want version labeled as requested", result, err)
	}
}
