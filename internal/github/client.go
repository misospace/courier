// Package github provides the small GitHub surface needed by a coordinator.
//
// It intentionally does not expose a merge operation. Merging is a human gate
// in Courier's workflow.
package github

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/misospace/courier/internal/forge"
)

const (
	defaultBaseURL      = "https://api.github.com/"
	apiVersion          = "2022-11-28"
	maxPullRequestPages = 1000
	// maxCheckPages bounds the check-runs and commit-status walks so a
	// misreporting forge cannot make the operator accumulate pages forever.
	maxCheckPages = 1000
	// maxCheckReadBytes bounds the aggregate response bytes GetCheckRuns and
	// GetCommitStatuses materialize across pages: four 1 MiB response pages.
	// Even one result from each walk stays a small fraction of the manager's
	// 128Mi memory limit, while ordinary check listings fit easily.
	maxCheckReadBytes = 4 << 20
)

// defaultRequestTimeout bounds one GitHub request end to end: the connection
// and TLS handshake, redirects, the wait for response headers, and the
// response-body read. The default transport carries it and every request context
// carries it too, so a forge that accepts a connection and then stalls fails the
// request instead of holding a reconcile, a broker policy read, or an executor
// handoff check open until process shutdown. It bounds a single request, never a
// run: a caller's earlier cancellation or deadline stays authoritative, and a
// paginated read gets the bound per page rather than once for the whole walk.
const defaultRequestTimeout = 30 * time.Second

// HTTPDoer is the part of http.Client used by Client. Keeping it small makes
// the GitHub adapter straightforward to test without a live repository.
type HTTPDoer interface {
	Do(*http.Request) (*http.Response, error)
}

// Client is a minimal GitHub REST API client for pull requests and CI checks.
type Client struct {
	baseURL         *url.URL
	token           string
	httpClient      HTTPDoer
	requestTimeout  time.Duration
	readOnly        bool
	endpointBound   bool
	appInstallation bool
	// botLogin is the GitHub App bot login (app-slug[bot]) this client's
	// installation credential publishes as, supplied by the trusted operator
	// that minted the credential. It is non-empty only when the operator
	// resolved and projected it; an installation credential cannot discover it
	// from the API itself, because the repository-installation lookup that
	// carries the app slug requires an app JWT or a federated credential, which
	// a minted installation token is not.
	botLogin string
}

// NewClient creates a GitHub client. baseURL is normally left as
// https://api.github.com/; a custom URL is useful for GitHub Enterprise and
// tests. The optional HTTP client replaces the default transport; either way
// every request is bounded by defaultRequestTimeout.
func NewClient(baseURL, token string, clients ...HTTPDoer) (*Client, error) {
	return newClient(baseURL, token, defaultRequestTimeout, clients...)
}

func newClient(baseURL, token string, requestTimeout time.Duration, clients ...HTTPDoer) (*Client, error) {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = defaultBaseURL
	}
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("parse GitHub base URL: %w", err)
	}
	if u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("GitHub base URL must include scheme and host")
	}
	if len(clients) > 1 {
		return nil, errors.New("at most one HTTP client may be supplied")
	}
	if requestTimeout <= 0 {
		requestTimeout = defaultRequestTimeout
	}
	httpClient := HTTPDoer(&http.Client{Timeout: requestTimeout})
	if len(clients) == 1 && clients[0] != nil {
		httpClient = clients[0]
	}
	return &Client{baseURL: u, token: token, httpClient: httpClient, requestTimeout: requestTimeout}, nil
}

// New creates a client against GitHub.com. Use NewClient when a GitHub
// Enterprise base URL is required.
func New(token string, httpClient ...HTTPDoer) (*Client, error) {
	return NewClient(defaultBaseURL, token, httpClient...)
}

// sameHTTPSBaseURL reports whether rightRaw parses to the same HTTPS origin
// and endpoint path as left, rejecting userinfo, query strings, fragments,
// opaque forms, and relative URLs. Endpoint-bound credentials use it to
// decide whether a re-destination request may reuse their identity.
func sameHTTPSBaseURL(left *url.URL, rightRaw string) bool {
	right, err := url.Parse(strings.TrimSpace(rightRaw))
	if err != nil || left == nil || right.Scheme != "https" || right.Host == "" || right.User != nil || right.RawQuery != "" || right.Fragment != "" || right.Opaque != "" {
		return false
	}
	return strings.EqualFold(left.Scheme, right.Scheme) && strings.EqualFold(left.Host, right.Host) && endpointPath(left) == endpointPath(right)
}

// WithBaseURL returns a client for a different API base URL carrying this
// client's credential, transport, and request bound. Secure-mode wiring uses
// it to build one client per registered endpoint from a single read
// identity: the registration decides the destination, and a credential is
// only ever sent to the endpoint its identity is scoped to. An empty base
// URL is refused rather than silently falling back to GitHub.com, so a
// missing endpoint configuration cannot redirect a custom registration's
// traffic (and credential) to the public API.
func (c *Client) WithBaseURL(baseURL string) (*Client, error) {
	if strings.TrimSpace(baseURL) == "" {
		return nil, errors.New("GitHub base URL must not be empty")
	}
	if c.endpointBound {
		if !sameHTTPSBaseURL(c.baseURL, baseURL) {
			return nil, errors.New("GitHub App credential refused a mismatched API endpoint")
		}
		return c, nil
	}
	return newClient(baseURL, c.token, c.requestTimeout, c.httpClient)
}

// PullRequest is the subset of a GitHub pull request that Courier needs.
type PullRequest struct {
	Number         int    `json:"number"`
	URL            string `json:"url"`
	HTMLURL        string `json:"html_url"`
	State          string `json:"state"`
	Title          string `json:"title"`
	Body           string `json:"body"`
	Draft          bool   `json:"draft"`
	Mergeable      *bool  `json:"mergeable"`
	MergeableState string `json:"mergeable_state"`
	MergedAt       string `json:"merged_at"`
	Head           Ref    `json:"head"`
	Base           Ref    `json:"base"`
	User           struct {
		Login string `json:"login"`
	} `json:"user"`
}

// Ref identifies a branch and its current commit in a pull request response.
type Ref struct {
	Ref   string  `json:"ref"`
	SHA   string  `json:"sha"`
	Label string  `json:"label,omitempty"`
	Repo  RepoRef `json:"repo,omitempty"`
}

// RepoRef is the repository identity GitHub attaches to a pull request head
// or base. It names the repository that owns the branch.
type RepoRef struct {
	Owner    RepoOwner `json:"owner,omitempty"`
	FullName string    `json:"full_name,omitempty"`
}

// RepoOwner is the GitHub account that owns a pull request's head or base
// repository.
type RepoOwner struct {
	Login string `json:"login,omitempty"`
}

// Repository is the authoritative repository metadata GitHub returns.
type Repository struct {
	ID            int64     `json:"id"`
	FullName      string    `json:"full_name"`
	DefaultBranch string    `json:"default_branch"`
	Owner         RepoOwner `json:"owner"`
	Permissions   *struct {
		Push     bool `json:"push"`
		Admin    bool `json:"admin"`
		Maintain bool `json:"maintain"`
		Triage   bool `json:"triage"`
		Pull     bool `json:"pull"`
	} `json:"permissions"`
}

// GitRef is a branch ref returned by GitHub's git database API.
type GitRef struct {
	Ref    string `json:"ref"`
	Object struct {
		SHA string `json:"sha"`
	} `json:"object"`
}

// Issue is the subset of a GitHub issue that Courier needs. The issues API
// also serves pull requests; PullRequest is non-nil exactly then, so callers
// can refuse to treat a pull request as a work item.
type Issue struct {
	Number      int       `json:"number"`
	Title       string    `json:"title"`
	Body        string    `json:"body"`
	State       string    `json:"state"`
	HTMLURL     string    `json:"html_url"`
	PullRequest *struct{} `json:"pull_request,omitempty"`
}

// GetIssue reads one issue from GitHub. It is a read-only typed issue read:
// no write capability is added here.
func (c *Client) GetIssue(ctx context.Context, owner, repo string, number int) (Issue, error) {
	var out Issue
	err := c.doJSON(ctx, http.MethodGet, repoEndpoint(owner, repo, "issues", strconv.Itoa(number)), nil, &out)
	return out, err
}

// maxListedIssuePages caps a label listing the same way the head listing is
// capped: an unbounded follower of a misbehaving endpoint must not turn one
// discovery poll into an unbounded loop.
const maxListedIssuePages = 1000

// ListIssuesByLabel lists open issues and pull requests carrying the given
// label, paginating every page. The issues API serves both kinds, so the
// caller filters by kind; each entry carries the PullRequest marker exactly
// when it is a pull request. The label is query-escaped, never path-joined.
func (c *Client) ListIssuesByLabel(ctx context.Context, owner, repo, label string) ([]Issue, error) {
	endpoint := repoEndpoint(owner, repo, "issues")
	queryBase := "labels=" + url.QueryEscape(label) + "&state=open"
	var out []Issue
	for page := 1; ; page++ {
		var current []Issue
		query := queryBase + "&page=" + strconv.Itoa(page) + "&per_page=100"
		err := c.doJSONQuery(ctx, http.MethodGet, endpoint, query, nil, &current)
		if err != nil {
			return nil, err
		}
		out = append(out, current...)
		if len(current) < 100 {
			return out, nil
		}
		if page == maxListedIssuePages {
			return nil, fmt.Errorf("GitHub label listing response exceeded %d pages", maxListedIssuePages)
		}
	}
}

// RemoveIssueLabel removes one label from an issue or pull request. The label
// goes to the endpoint builder unescaped: repoEndpoint path-escapes every
// segment exactly once, so a pre-escaped label would be double-escaped on the
// wire and silently miss. GitHub answers 404 when the label is no longer
// attached; that is the idempotent success a retrying caller needs, not an
// error.
func (c *Client) RemoveIssueLabel(ctx context.Context, owner, repo string, number int, label string) error {
	endpoint := repoEndpoint(owner, repo, "issues", strconv.Itoa(number), "labels", label)
	if err := c.doJSON(ctx, http.MethodDelete, endpoint, nil, nil); err != nil {
		var apiErr *APIError
		if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
			return nil
		}
		return err
	}
	return nil
}

// CreatePullRequestRequest is the payload for creating a pull request.
type CreatePullRequestRequest struct {
	Title string `json:"title"`
	Head  string `json:"head"`
	Base  string `json:"base"`
	Body  string `json:"body,omitempty"`
	Draft bool   `json:"draft,omitempty"`
}

// UpdatePullRequestRequest is the payload for updating a pull request. A
// field omitted from this value is left unchanged by GitHub.
//
// The draft state is not a field here on purpose: GitHub's PATCH endpoint
// does not support changing a pull request's draft state, so draft is only
// set when a pull request is created.
type UpdatePullRequestRequest struct {
	Title               string `json:"title,omitempty"`
	Body                string `json:"body,omitempty"`
	State               string `json:"state,omitempty"`
	Base                string `json:"base,omitempty"`
	MaintainerCanModify *bool  `json:"maintainer_can_modify,omitempty"`
}

// Comment is an issue/PR comment returned by GitHub.
type Comment struct {
	ID      int64  `json:"id"`
	Body    string `json:"body"`
	URL     string `json:"url"`
	HTMLURL string `json:"html_url"`
}

// CommentRequest is the payload for adding a PR comment.
type CommentRequest struct {
	Body string `json:"body"`
}

// IssueComment is one entry of GitHub's issue-comments conversation listing,
// which also serves pull requests. The reviewer's sticky comment lives here;
// inline review comments (the pull-request review-comments listing) are a
// different body and are never read by this client.
type IssueComment struct {
	ID        int64  `json:"id"`
	Body      string `json:"body"`
	HTMLURL   string `json:"html_url"`
	CreatedAt string `json:"created_at"`
	UpdatedAt string `json:"updated_at"`
	User      struct {
		Login string `json:"login"`
	} `json:"user"`
}

// PullRequestReview is one entry of GitHub's native pull-request reviews
// listing. The managed review body lives here.
type PullRequestReview struct {
	ID          int64  `json:"id"`
	Body        string `json:"body"`
	HTMLURL     string `json:"html_url"`
	State       string `json:"state"`
	SubmittedAt string `json:"submitted_at"`
	CommitID    string `json:"commit_id"`
	// AuthorAssociation is GitHub's reported relationship of the review
	// author to the repository.
	AuthorAssociation string `json:"author_association"`
	User              struct {
		Login string `json:"login"`
	} `json:"user"`
}

// PullRequestReviewComment is one entry of GitHub's pull-request review-comments
// listing: an inline diff comment anchored to a commit and a path. It carries no
// review state; a reviewer posts it without submitting a review, so a review
// listing alone never sees it.
type PullRequestReviewComment struct {
	ID        int64  `json:"id"`
	Body      string `json:"body"`
	HTMLURL   string `json:"html_url"`
	CommitID  string `json:"commit_id"`
	Path      string `json:"path"`
	CreatedAt string `json:"created_at"`
	UpdatedAt string `json:"updated_at"`
	User      struct {
		Login string `json:"login"`
	} `json:"user"`
}

// CheckRun is a single CI check reported by GitHub.
type CheckRun struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	DetailsURL string `json:"details_url"`
	HTMLURL    string `json:"html_url"`
	HeadSHA    string `json:"head_sha"`
	// Output is the diagnostic output the check published. GitHub sends it
	// only when the check published some, so it is a pointer.
	Output *CheckRunOutput `json:"output"`
}

// CheckRunOutput is the diagnostic output a GitHub check run publishes.
type CheckRunOutput struct {
	Title   string `json:"title"`
	Summary string `json:"summary"`
	Text    string `json:"text"`
}

const (
	// checkOutputMaxBytes bounds the log evidence one GitHub check carries
	// out of this package. A check run's published output is unbounded
	// upstream, and the evidence is only ever an input to a prompt or a
	// report: a bound keeps one chatty check from crowding out the rest of
	// a repair context.
	checkOutputMaxBytes = 2 * 1024

	// checkOutputTruncated marks evidence this package cut at the bound,
	// so a reader can tell a short log from a cut one.
	checkOutputTruncated = "[truncated]"
)

// checkOutput renders a check run's published output as bounded log
// evidence: title, summary, and text, in that order, cut to the per-check
// bound. It is the single renderer the forge capability and the controller
// observer share, so the evidence a capability read carries and the evidence
// an observation carries cannot drift.
//
// An absent or empty output yields an empty string: a check without
// evidence stays evidence-free rather than carrying placeholders.
func checkOutput(out *CheckRunOutput) string {
	if out == nil {
		return ""
	}
	parts := make([]string, 0, 3)
	for _, part := range []string{out.Title, out.Summary, out.Text} {
		if part = strings.TrimSpace(part); part != "" {
			parts = append(parts, part)
		}
	}
	if len(parts) == 0 {
		return ""
	}
	text := strings.Join(parts, "\n")
	if len(text) <= checkOutputMaxBytes {
		return text
	}
	cut := checkOutputMaxBytes - len(checkOutputTruncated)
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut] + checkOutputTruncated
}

// CheckRuns is the response from GitHub's check-runs endpoint.
type CheckRuns struct {
	TotalCount int        `json:"total_count"`
	CheckRuns  []CheckRun `json:"check_runs"`
}

type CommitStatus struct {
	State   string `json:"state"`
	Context string `json:"context"`
}

type CommitStatuses struct {
	TotalCount int            `json:"total_count"`
	Statuses   []CommitStatus `json:"statuses"`
}

// APIError reports a non-2xx GitHub response. Message and Body are retained
// for callers that need the provider's diagnostic, but both are passed
// through forge.RedactDetail so a credential in the provider's error
// response (for example a bearer token in the message) cannot be read back
// out of the typed error.
type APIError struct {
	StatusCode int
	Message    string
	Body       string
}

func (e *APIError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("GitHub API: %s", e.Message)
	}
	return fmt.Sprintf("GitHub API returned HTTP %d", e.StatusCode)
}

// TransientAvailability reports whether the API error describes a condition
// that kept the forge read from completing — a rate limit, a server error,
// or a 403 whose message or body names GitHub's rate-limit or abuse
// protection — rather than an authoritative answer about the requested
// resource. A plain 403 is an authorization verdict the forge did reach, so
// it is not transient.
func (e *APIError) TransientAvailability() bool {
	if e.StatusCode == http.StatusTooManyRequests {
		return true
	}
	if e.StatusCode >= http.StatusInternalServerError {
		return true
	}
	if e.StatusCode != http.StatusForbidden {
		return false
	}
	haystack := strings.ToLower(e.Message + "\n" + e.Body)
	for _, phrase := range []string{"rate limit", "secondary rate", "abuse"} {
		if strings.Contains(haystack, phrase) {
			return true
		}
	}
	return false
}

// transportError reports a failure the HTTP transport raised on the way to
// a decoded response: the request never reached the forge, or the
// connection was lost before or while the response body was read, so the
// world was not observed and the error is transient availability evidence
// for forge.IsTransientAvailability.
type transportError struct {
	err error
}

func (e *transportError) Error() string { return e.err.Error() }

func (e *transportError) Unwrap() error { return e.err }

func (e *transportError) TransientAvailability() bool { return true }

// CreatePullRequest opens a pull request from head into base.
func (c *Client) CreatePullRequest(ctx context.Context, owner, repo string, in CreatePullRequestRequest) (PullRequest, error) {
	var out PullRequest
	err := c.doJSON(ctx, http.MethodPost, repoEndpoint(owner, repo, "pulls"), in, &out)
	return out, err
}

// UpdatePullRequest updates metadata on an existing pull request. It does not
// merge the pull request; no merge endpoint is part of this client.
func (c *Client) UpdatePullRequest(ctx context.Context, owner, repo string, number int, in UpdatePullRequestRequest) (PullRequest, error) {
	var out PullRequest
	err := c.doJSON(ctx, http.MethodPatch, repoEndpoint(owner, repo, "pulls", strconv.Itoa(number)), in, &out)
	return out, err
}

// AddComment adds a comment to a pull request conversation.
func (c *Client) AddComment(ctx context.Context, owner, repo string, number int, body string) (Comment, error) {
	var out Comment
	err := c.doJSON(ctx, http.MethodPost, repoEndpoint(owner, repo, "issues", strconv.Itoa(number), "comments"), CommentRequest{Body: body}, &out)
	return out, err
}

// CreateComment posts a comment to an issue or pull request conversation,
// using the issue-comments endpoint that serves both.
func (c *Client) CreateComment(ctx context.Context, owner, repo string, number int, body string) error {
	_, err := c.AddComment(ctx, owner, repo, number, body)
	return err
}

// Viewer is the GitHub account the client's credential authenticates as.
type Viewer struct {
	Login string `json:"login"`
}

// GetViewer resolves the account this client's credential authenticates as,
// which is the identity every comment it posts is attributed to.
func (c *Client) GetViewer(ctx context.Context) (Viewer, error) {
	var out Viewer
	err := c.doJSON(ctx, http.MethodGet, "user", nil, &out)
	return out, err
}

// RepositoryInstallation is the app installation serving one repository. The
// app slug names the GitHub App whose bot publishes as the installation's
// identity.
type RepositoryInstallation struct {
	AppSlug string `json:"app_slug"`
}

// GetRepositoryInstallation reads the app installation serving one repository.
// GitHub gates this endpoint on an app JWT or a federated credential, not on a
// minted installation token: a Courier installation credential cannot serve it,
// so the broker resolves the publishing bot login from the operator-projected
// document instead (see BrokerInstallationAuth.BotLogin). This read remains for
// a credential that can authenticate with a JWT and for fixtures; it is not the
// production App-mode path.
func (c *Client) GetRepositoryInstallation(ctx context.Context, owner, repo string) (RepositoryInstallation, error) {
	var out RepositoryInstallation
	err := c.doJSON(ctx, http.MethodGet, repoEndpoint(owner, repo, "installation"), nil, &out)
	return out, err
}

// conversationListPageCap bounds the conversation and review listings.
// Bodies on an attacker-visible pull request can be inflated, and the
// reviewer's handoff rides one managed body, so an unbounded paged read of
// full bodies is a memory and API-quota lever on whoever lists it. A capped
// scan returns what it listed; a consumer looking for one managed body
// treats "not in the listed pages" exactly as absence, so the cap can never
// accept a body from outside the listing. Selection then picks the newest
// publication among what was listed (#846): a true newest reviewer body
// beyond the cap leaves the scan choosing an older listed one, a bounded
// staleness limit of the cap itself, not of the selection rule.
const conversationListPageCap = 20

// ListIssueComments lists the conversation comments on an issue or pull
// request, paginating up to conversationListPageCap pages. The
// issue-comments endpoint is where the reviewer's sticky comment lives; the
// pull-request review-comments endpoint serves inline diff comments and must
// never be read through this call. A capped listing is returned as-is; a
// consumer that must not read a capped listing as complete uses
// ListIssueCommentsComplete.
func (c *Client) ListIssueComments(ctx context.Context, owner, repo string, number int) ([]IssueComment, error) {
	comments, _, err := c.ListIssueCommentsComplete(ctx, owner, repo, number)
	return comments, err
}

// ListIssueCommentsComplete additionally reports whether the bounded listing
// saw every page: false means the page cap was reached with a full final page,
// so comments beyond the cap were never listed.
func (c *Client) ListIssueCommentsComplete(ctx context.Context, owner, repo string, number int) ([]IssueComment, bool, error) {
	endpoint := repoEndpoint(owner, repo, "issues", strconv.Itoa(number), "comments")
	var out []IssueComment
	for page := 1; page <= conversationListPageCap; page++ {
		var current []IssueComment
		err := c.doJSONQuery(ctx, http.MethodGet, endpoint, pageQuery(page), nil, &current)
		if err != nil {
			return nil, false, err
		}
		out = append(out, current...)
		if len(current) < 100 {
			return out, true, nil
		}
	}
	return out, false, nil
}

// ListPullRequestReviewCommentsComplete lists the inline diff comments on a
// pull request, paginating up to conversationListPageCap pages, and reports
// whether the listing saw every page. This is the review-comments endpoint; a
// reviewer's inline note never appears in the review or issue-comment listings.
func (c *Client) ListPullRequestReviewCommentsComplete(ctx context.Context, owner, repo string, number int) ([]PullRequestReviewComment, bool, error) {
	endpoint := repoEndpoint(owner, repo, "pulls", strconv.Itoa(number), "comments")
	var out []PullRequestReviewComment
	for page := 1; page <= conversationListPageCap; page++ {
		var current []PullRequestReviewComment
		err := c.doJSONQuery(ctx, http.MethodGet, endpoint, pageQuery(page), nil, &current)
		if err != nil {
			return nil, false, err
		}
		out = append(out, current...)
		if len(current) < 100 {
			return out, true, nil
		}
	}
	return out, false, nil
}

// ListPullRequestReviews lists the native reviews on a pull request,
// paginating up to conversationListPageCap pages. The managed review body
// lives in this listing. A capped listing is returned as-is: a consumer
// looking for one managed body treats absence from the listed pages exactly
// as absence. Consumers that must not read a capped listing as complete use
// ListPullRequestReviewsComplete.
func (c *Client) ListPullRequestReviews(ctx context.Context, owner, repo string, number int) ([]PullRequestReview, error) {
	reviews, _, err := c.ListPullRequestReviewsComplete(ctx, owner, repo, number)
	return reviews, err
}

// ListPullRequestReviewsComplete additionally reports whether the bounded
// listing saw every page: false means the page cap was reached with a full
// final page, so reviews beyond the cap were never listed.
func (c *Client) ListPullRequestReviewsComplete(ctx context.Context, owner, repo string, number int) ([]PullRequestReview, bool, error) {
	endpoint := repoEndpoint(owner, repo, "pulls", strconv.Itoa(number), "reviews")
	var out []PullRequestReview
	for page := 1; page <= conversationListPageCap; page++ {
		var current []PullRequestReview
		err := c.doJSONQuery(ctx, http.MethodGet, endpoint, pageQuery(page), nil, &current)
		if err != nil {
			return nil, false, err
		}
		out = append(out, current...)
		if len(current) < 100 {
			return out, true, nil
		}
	}
	return out, false, nil
}

// GetPullRequest reads the current pull request from GitHub.
func (c *Client) GetRepository(ctx context.Context, owner, repo string) (Repository, error) {
	var out Repository
	err := c.doJSON(ctx, http.MethodGet, repoEndpoint(owner, repo), nil, &out)
	if err != nil {
		return Repository{}, err
	}
	return out, nil
}

// GetBranchRef reads an exact branch ref and its current object OID.
func (c *Client) GetBranchRef(ctx context.Context, owner, repo, branch string) (GitRef, error) {
	var out GitRef
	err := c.doJSON(ctx, http.MethodGet, repoEndpoint(owner, repo, "git", "ref", "heads", branch), nil, &out)
	if err != nil {
		return GitRef{}, err
	}
	return out, nil
}

// GetEffectiveBranchRules reads GitHub's computed rules for a branch. The
// branch-rules endpoint includes classic branch protection and applicable
// rulesets; unlike querying only branch protection, it does not silently miss
// rulesets. A 404 means no effective rules only on GitHub versions that expose
// this endpoint; callers treat all other failures as unknown.
func (c *Client) GetEffectiveBranchRules(ctx context.Context, owner, repo, branch string) ([]json.RawMessage, error) {
	var out []json.RawMessage
	err := c.doJSON(ctx, http.MethodGet, repoEndpoint(owner, repo, "rules", "branches", branch), nil, &out)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// GetBranchProtection reads classic branch protection. GitHub returns 404 both
// for an unprotected branch and for inaccessible resources, so callers must
// not interpret that response as proof of no protection.
func (c *Client) GetBranchProtection(ctx context.Context, owner, repo, branch string) (json.RawMessage, error) {
	var out json.RawMessage
	err := c.doJSON(ctx, http.MethodGet, repoEndpoint(owner, repo, "branches", branch, "protection"), nil, &out)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// GetPullRequest reads the current pull request from GitHub.
func (c *Client) GetPullRequest(ctx context.Context, owner, repo string, number int) (PullRequest, error) {
	var out PullRequest
	err := c.doJSON(ctx, http.MethodGet, repoEndpoint(owner, repo, "pulls", strconv.Itoa(number)), nil, &out)
	return out, err
}

// PullRequestsForHeadAllPages paginates the all-state GitHub head query, whose
// owner:branch selector carries no repository identity, so a caller that reads
// through it must compare the base and head repository identity from each
// response. Reading a head listing for a run's own pull request goes through
// Provider.ListPullRequestsWithForeign, which does that comparison.
func (c *Client) PullRequestsForHeadAllPages(ctx context.Context, owner, repo, headOwner, branch string) ([]PullRequest, error) {
	endpoint := repoEndpoint(owner, repo, "pulls")
	var out []PullRequest
	for page := 1; ; page++ {
		var current []PullRequest
		err := c.doJSONQuery(ctx, http.MethodGet, endpoint, headFilterPageQuery(headOwner, branch, page), nil, &current)
		if err != nil {
			return nil, err
		}
		out = append(out, current...)
		if len(current) < 100 {
			return out, nil
		}
		if page == maxPullRequestPages {
			return nil, fmt.Errorf("GitHub pull-request response exceeded %d pages", maxPullRequestPages)
		}
	}
}

// headFilterQuery builds the pulls-list query for a head ref owned by
// headOwner. GitHub requires the owner:branch form of the head filter.
func headFilterQuery(headOwner, branch string) string {
	return "head=" + url.QueryEscape(headOwner) + ":" + url.QueryEscape(branch) + "&state=all"
}

func headFilterPageQuery(headOwner, branch string, page int) string {
	return headFilterQuery(headOwner, branch) + "&page=" + strconv.Itoa(page) + "&per_page=100"
}

// GetCheckRuns reads all CI checks for a commit, branch, or tag ref.
func (c *Client) GetCheckRuns(ctx context.Context, owner, repo, ref string) (CheckRuns, error) {
	ctx = forge.WithDefaultReadByteBudget(ctx, maxCheckReadBytes)
	endpoint := repoEndpoint(owner, repo, "commits", ref, "check-runs")
	var out CheckRuns
	for page := 1; ; page++ {
		var current CheckRuns
		err := c.doJSONQuery(ctx, http.MethodGet, endpoint, pageQuery(page), nil, &current)
		if err != nil {
			if errors.Is(err, forge.ErrReadTooLarge) {
				return CheckRuns{}, fmt.Errorf("GitHub check-runs response exceeded the aggregate read byte bound: %w", err)
			}
			return CheckRuns{}, err
		}
		if page == 1 {
			out.TotalCount = current.TotalCount
		} else if current.TotalCount != out.TotalCount {
			return CheckRuns{}, fmt.Errorf("GitHub check-runs total_count changed from %d to %d during pagination", out.TotalCount, current.TotalCount)
		}
		if len(current.CheckRuns) == 0 && len(out.CheckRuns) < out.TotalCount {
			return CheckRuns{}, fmt.Errorf("GitHub check-runs response ended after %d of %d checks", len(out.CheckRuns), out.TotalCount)
		}
		out.CheckRuns = append(out.CheckRuns, current.CheckRuns...)
		if len(out.CheckRuns) > out.TotalCount {
			return CheckRuns{}, fmt.Errorf("GitHub check-runs response returned %d of %d checks", len(out.CheckRuns), out.TotalCount)
		}
		if len(out.CheckRuns) == out.TotalCount {
			return out, nil
		}
		if page == maxCheckPages {
			return CheckRuns{}, fmt.Errorf("GitHub check-runs response exceeded %d pages", maxCheckPages)
		}
	}
}

// GetCommitStatuses reads all legacy statuses for a commit, branch, or tag ref.
func (c *Client) GetCommitStatuses(ctx context.Context, owner, repo, ref string) (CommitStatuses, error) {
	ctx = forge.WithDefaultReadByteBudget(ctx, maxCheckReadBytes)
	endpoint := repoEndpoint(owner, repo, "commits", ref, "status")
	var out CommitStatuses
	for page := 1; ; page++ {
		var current CommitStatuses
		err := c.doJSONQuery(ctx, http.MethodGet, endpoint, pageQuery(page), nil, &current)
		if err != nil {
			if errors.Is(err, forge.ErrReadTooLarge) {
				return CommitStatuses{}, fmt.Errorf("GitHub commit-status response exceeded the aggregate read byte bound: %w", err)
			}
			return CommitStatuses{}, err
		}
		if page == 1 {
			out.TotalCount = current.TotalCount
		} else if current.TotalCount != out.TotalCount {
			return CommitStatuses{}, fmt.Errorf("GitHub commit-status total_count changed from %d to %d during pagination", out.TotalCount, current.TotalCount)
		}
		if len(current.Statuses) == 0 && len(out.Statuses) < out.TotalCount {
			return CommitStatuses{}, fmt.Errorf("GitHub commit-status response ended after %d of %d statuses", len(out.Statuses), out.TotalCount)
		}
		out.Statuses = append(out.Statuses, current.Statuses...)
		if len(out.Statuses) > out.TotalCount {
			return CommitStatuses{}, fmt.Errorf("GitHub commit-status response returned %d of %d statuses", len(out.Statuses), out.TotalCount)
		}
		if len(out.Statuses) == out.TotalCount {
			return out, nil
		}
		if page == maxCheckPages {
			return CommitStatuses{}, fmt.Errorf("GitHub commit-status response exceeded %d pages", maxCheckPages)
		}
	}
}

func pageQuery(page int) string {
	return "page=" + strconv.Itoa(page) + "&per_page=100"
}

func repoEndpoint(owner, repo string, parts ...string) string {
	all := []string{"repos", owner, repo}
	all = append(all, parts...)
	for i := range all {
		all[i] = url.PathEscape(all[i])
	}
	return strings.Join(all, "/")
}

func (c *Client) endpointWithQuery(relative, query string) *url.URL {
	u := *c.baseURL
	basePath := u.EscapedPath()
	if !strings.HasPrefix(basePath, "/") {
		basePath = "/" + basePath
	}
	rawPath := strings.TrimRight(basePath, "/") + "/" + strings.TrimLeft(relative, "/")
	decodedPath, err := url.PathUnescape(rawPath)
	if err != nil {
		decodedPath = strings.TrimRight(u.Path, "/") + "/" + strings.TrimLeft(relative, "/")
		rawPath = ""
	}
	u.Path = decodedPath
	u.RawPath = rawPath
	if u.EscapedPath() == u.Path {
		u.RawPath = ""
	}
	u.RawQuery = query
	return &u
}

func (c *Client) doJSON(ctx context.Context, method, relative string, input, output any) error {
	return c.doJSONQuery(ctx, method, relative, "", input, output)
}

// doJSONQuery is doJSON with a raw query string, for list endpoints that
// filter server-side. The request context carries the client's bound so the
// response-body read is covered even when a caller injects an HTTPDoer with no
// timeout of its own; an earlier caller deadline remains the effective one.
func (c *Client) doJSONQuery(ctx context.Context, method, relative, query string, input, output any) error {
	if c.readOnly && method != http.MethodGet {
		return errors.New("GitHub App credential permits read-only API requests")
	}
	bound := c.requestTimeout
	if bound <= 0 {
		bound = defaultRequestTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	var body io.Reader
	if input != nil {
		encoded, err := json.Marshal(input)
		if err != nil {
			return fmt.Errorf("encode GitHub request: %w", err)
		}
		body = bytes.NewReader(encoded)
	}
	endpoint := c.endpointWithQuery(relative, query)
	req, err := http.NewRequestWithContext(ctx, method, endpoint.String(), body)
	if err != nil {
		return fmt.Errorf("create GitHub request: %w", err)
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", apiVersion)
	req.Header.Set("User-Agent", "courier")
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		if c.appInstallation {
			return err
		}
		return &transportError{err: fmt.Errorf("GitHub request: %w", err)}
	}
	if resp == nil {
		return errors.New("GitHub request: HTTP client returned a nil response")
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		if c.readOnly {
			return &transportError{err: errors.New("GitHub App response read failed")}
		}
		return &transportError{err: fmt.Errorf("read GitHub response: %w", err)}
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		apiErr := &APIError{StatusCode: resp.StatusCode, Body: forge.RedactDetail(string(data))}
		var payload struct {
			Message string `json:"message"`
		}
		if json.Unmarshal(data, &payload) == nil {
			apiErr.Message = forge.RedactDetail(payload.Message)
		}
		return apiErr
	}
	// A page of answer material counts against the caller's read bound, if
	// any; the error bodies above are diagnostics and never consume it.
	if err := forge.ConsumeReadBytes(ctx, int64(len(data))); err != nil {
		return err
	}
	if output == nil || len(data) == 0 {
		return nil
	}
	if err := json.Unmarshal(data, output); err != nil {
		return fmt.Errorf("decode GitHub response: %w", err)
	}
	return nil
}
