package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// Context7 REST adapter for libdocs (#1255): the production fetcher, wired
// in cmd/courier-control from operator configuration. The endpoint and
// credential are fixed on the trusted side; the model supplies only a
// validated library, version, and topic. Documentation returned is
// untrusted data and reaches a model only through Lookup's provenance
// and bounds checks.

const defaultLibDocsSource = "Context7"

// ParseLibDocsConfig resolves operator libdocs configuration into a
// LibDocsConfig. An empty URL disables the adapter (the baseline); a URL
// enables it against the Context7 REST API, with an optional API key.
// A configured URL that is not an absolute http(s) endpoint fails closed.
func ParseLibDocsConfig(rawURL, rawSource, key string) (*LibDocsConfig, error) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return nil, nil
	}
	source := strings.TrimSpace(rawSource)
	if source == "" {
		source = defaultLibDocsSource
	}
	fetcher, err := NewContext7LibDocsFetcher(rawURL, source, key, nil)
	if err != nil {
		return nil, err
	}
	return &LibDocsConfig{Enabled: true, Source: source, Fetcher: fetcher}, nil
}

// context7Fetcher is a LibDocsFetcher over the Context7 REST API:
// GET /api/v2/libs/search to resolve the library, then
// GET /api/v2/context for the documentation snippets.
type context7Fetcher struct {
	baseURL string
	source  string
	key     string
	client  *http.Client
}

// NewContext7LibDocsFetcher builds a fetcher for baseURL, the API root
// (e.g. https://context7.com/api/v2). The key, when non-empty, rides as a
// Bearer token and is never exposed to the model.
func NewContext7LibDocsFetcher(baseURL, source, key string, client *http.Client) (LibDocsFetcher, error) {
	parsed, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, errors.New("harness: libdocs: endpoint must be an absolute http(s) URL without credentials, query, or fragment")
	}
	if client == nil {
		client = &http.Client{}
	}
	return &context7Fetcher{
		baseURL: strings.TrimRight(parsed.String(), "/"),
		source:  strings.TrimSpace(source),
		key:     strings.TrimSpace(key),
		client:  client,
	}, nil
}

func (f *context7Fetcher) Fetch(ctx context.Context, req LibDocsRequest) (LibDocsResult, error) {
	library, err := f.resolveLibrary(ctx, req)
	if err != nil {
		return LibDocsResult{}, err
	}
	version, err := f.selectVersion(req, library)
	if err != nil {
		return LibDocsResult{}, err
	}
	entries, err := f.fetchContext(ctx, library.ID, req, version)
	if err != nil {
		return LibDocsResult{}, err
	}
	if len(entries) == 0 {
		return LibDocsResult{}, errors.New("harness: libdocs: context7 returned no snippets")
	}
	return LibDocsResult{
		Library: req.Library, Version: version, Topic: req.Topic,
		Source: f.source, Entries: entries,
	}, nil
}

type context7SearchResult struct {
	ID       string   `json:"id"`
	Name     string   `json:"name"`
	Versions []string `json:"versions,omitempty"`
}

func (f *context7Fetcher) resolveLibrary(ctx context.Context, req LibDocsRequest) (context7SearchResult, error) {
	body, err := f.getJSON(ctx, "/libs/search", url.Values{
		"libraryName": {req.Library},
		"query":       {libDocsQuery(req)},
	})
	if err != nil {
		return context7SearchResult{}, err
	}
	var results []context7SearchResult
	if err := json.Unmarshal(body, &results); err != nil {
		var envelope struct {
			Results []context7SearchResult `json:"results"`
		}
		if err := json.Unmarshal(body, &envelope); err != nil {
			return context7SearchResult{}, errors.New("harness: libdocs: context7 search response is malformed")
		}
		results = envelope.Results
	}
	for _, result := range results {
		if strings.TrimSpace(result.ID) != "" {
			return result, nil
		}
	}
	return context7SearchResult{}, errors.New("harness: libdocs: context7 search found no library")
}

func (f *context7Fetcher) selectVersion(req LibDocsRequest, library context7SearchResult) (string, error) {
	if req.Version != "" {
		return req.Version, nil
	}
	for _, version := range library.Versions {
		if validLibDocsVersion(version) {
			return version, nil
		}
	}
	return "", errors.New("harness: libdocs: context7 search returned no usable version")
}

type context7ContextResponse struct {
	CodeSnippets []struct {
		CodeTitle string `json:"codeTitle"`
		CodeList  []struct {
			Code string `json:"code"`
		} `json:"codeList"`
	} `json:"codeSnippets"`
	InfoSnippets []struct {
		Content string `json:"content"`
	} `json:"infoSnippets"`
}

func (f *context7Fetcher) fetchContext(ctx context.Context, libraryID string, req LibDocsRequest, version string) ([]LibDocsEntry, error) {
	params := url.Values{
		"libraryId": {libraryID},
		"query":     {libDocsQuery(req)},
		"type":      {"json"},
	}
	if version != "" {
		params.Set("version", version)
	}
	body, err := f.getJSON(ctx, "/context", params)
	if err != nil {
		return nil, err
	}
	var response context7ContextResponse
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, errors.New("harness: libdocs: context7 context response is malformed")
	}
	var entries []LibDocsEntry
	for _, snippet := range response.CodeSnippets {
		var codes []string
		for _, item := range snippet.CodeList {
			if strings.TrimSpace(item.Code) != "" {
				codes = append(codes, item.Code)
			}
		}
		if len(codes) > 0 {
			entries = append(entries, LibDocsEntry{Heading: snippet.CodeTitle, Text: strings.Join(codes, "\n")})
		}
	}
	for _, snippet := range response.InfoSnippets {
		if strings.TrimSpace(snippet.Content) != "" {
			entries = append(entries, LibDocsEntry{Text: snippet.Content})
		}
	}
	return entries, nil
}

func libDocsQuery(req LibDocsRequest) string {
	return fmt.Sprintf("%s %s documentation", req.Library, req.Topic)
}

func (f *context7Fetcher) getJSON(ctx context.Context, path string, params url.Values) ([]byte, error) {
	endpoint := f.baseURL + path
	if encoded := params.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Accept", "application/json")
	if f.key != "" {
		request.Header.Set("Authorization", "Bearer "+f.key)
	}
	response, err := f.client.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("harness: libdocs: context7 status %d", response.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	// A truncated or trailing-garbage body must not parse as a result.
	dec := json.NewDecoder(strings.NewReader(string(body)))
	var probe any
	if err := dec.Decode(&probe); err != nil {
		return nil, errors.New("harness: libdocs: context7 response is malformed")
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, errors.New("harness: libdocs: context7 response has trailing data")
	}
	return body, nil
}
