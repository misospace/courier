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
	entries, servedVersion, err := f.fetchContext(ctx, library.ID, req, version)
	if err != nil {
		return LibDocsResult{}, err
	}
	if len(entries) == 0 {
		return LibDocsResult{}, errors.New("harness: libdocs: context7 returned no snippets")
	}
	// The search list proved only that a version is indexed; the label
	// requires the context response's own evidence for the served version:
	// present, valid, and verified. An explicit request must also match.
	// Absent, unverified, or mismatched evidence is unavailable.
	if !servedVersion.present || !servedVersion.verified || !validLibDocsVersion(servedVersion.value) {
		return LibDocsResult{}, errors.New("harness: libdocs: context7 did not verify the served version")
	}
	if req.Version != "" {
		// Label with the requested spelling: Lookup's provenance check
		// compares it exactly, and verified evidence matched it below.
		if !versionMatches(req.Version, servedVersion.value) {
			return LibDocsResult{}, errors.New("harness: libdocs: context7 did not verify the requested version")
		}
	} else {
		version = servedVersion.value
	}
	return LibDocsResult{
		Library: req.Library, Version: version, Topic: req.Topic,
		Source: f.source, Entries: entries,
	}, nil
}

type context7SearchResult struct {
	ID       string   `json:"id"`
	Name     string   `json:"name"`
	Title    string   `json:"title,omitempty"`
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
	var match *context7SearchResult
	for i := range results {
		if strings.TrimSpace(results[i].ID) == "" || !libDocsResultMatches(results[i], req.Library) {
			continue
		}
		if match != nil {
			return context7SearchResult{}, errors.New("harness: libdocs: context7 search is ambiguous for the requested library")
		}
		match = &results[i]
	}
	if match == nil {
		return context7SearchResult{}, errors.New("harness: libdocs: context7 search found no matching library")
	}
	return *match, nil
}

// libDocsResultMatches reports whether a search result is the requested
// library: its ID, or its display name and final ID segment, matches the
// request. A first result for a different package never qualifies.
func libDocsResultMatches(result context7SearchResult, requested string) bool {
	id := strings.TrimPrefix(strings.TrimSpace(result.ID), "/")
	want := strings.TrimPrefix(strings.TrimSpace(requested), "/")
	if id != "" && strings.EqualFold(id, want) {
		return true
	}
	if strings.Contains(want, "/") {
		return false
	}
	if strings.EqualFold(lastLibDocsSegment(id), want) {
		return true
	}
	name := strings.TrimSpace(result.Name)
	if name == "" {
		name = strings.TrimSpace(result.Title)
	}
	return name != "" && strings.EqualFold(want, name)
}

func lastLibDocsSegment(s string) string {
	if i := strings.LastIndexByte(s, '/'); i >= 0 {
		return s[i+1:]
	}
	return s
}

// versionMatches compares versions ignoring a leading "v".
func versionMatches(a, b string) bool {
	return strings.EqualFold(strings.TrimPrefix(a, "v"), strings.TrimPrefix(b, "v"))
}

func (f *context7Fetcher) selectVersion(req LibDocsRequest, library context7SearchResult) (string, error) {
	if req.Version != "" {
		// An explicit version is provider evidence only if the resolved
		// library lists it; Context7 may otherwise serve the closest release.
		for _, version := range library.Versions {
			if versionMatches(version, req.Version) {
				return req.Version, nil
			}
		}
		return "", errors.New("harness: libdocs: context7 search does not list the requested version")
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
	Version json.RawMessage `json:"version,omitempty"`
}

type context7VersionEvidence struct {
	value    string
	verified bool
	present  bool
}

func (f *context7Fetcher) fetchContext(ctx context.Context, libraryID string, req LibDocsRequest, version string) ([]LibDocsEntry, context7VersionEvidence, error) {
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
		return nil, context7VersionEvidence{}, err
	}
	var response context7ContextResponse
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, context7VersionEvidence{}, errors.New("harness: libdocs: context7 context response is malformed")
	}
	evidence, err := parseContext7VersionEvidence(response.Version)
	if err != nil {
		return nil, context7VersionEvidence{}, err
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
	return entries, evidence, nil
}

// parseContext7VersionEvidence reads the optional `version` member of a
// context response, accepting either a bare string or an object carrying the
// served version under value/version/name and a status. No member means the
// provider gave no evidence; a present member with no usable value is malformed.
func parseContext7VersionEvidence(raw json.RawMessage) (context7VersionEvidence, error) {
	if len(raw) == 0 {
		return context7VersionEvidence{}, nil
	}
	var asString string
	if err := json.Unmarshal(raw, &asString); err == nil {
		if strings.TrimSpace(asString) == "" {
			return context7VersionEvidence{}, errors.New("harness: libdocs: context7 version evidence is empty")
		}
		return context7VersionEvidence{value: asString, present: true}, nil
	}
	var obj struct {
		Value   string `json:"value"`
		Version string `json:"version"`
		Name    string `json:"name"`
		Status  string `json:"status"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return context7VersionEvidence{}, errors.New("harness: libdocs: context7 version evidence is malformed")
	}
	value := obj.Value
	if value == "" {
		value = obj.Version
	}
	if value == "" {
		value = obj.Name
	}
	if strings.TrimSpace(value) == "" {
		return context7VersionEvidence{}, errors.New("harness: libdocs: context7 version evidence has no version")
	}
	return context7VersionEvidence{value: value, verified: strings.EqualFold(obj.Status, "verified"), present: true}, nil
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
