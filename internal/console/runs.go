package console

import (
	"errors"
	"fmt"
	"html/template"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// The run explorer reads the operator read API's paginated run projection and
// renders it server-side. There is no client-side JavaScript: filters and
// pagination are plain GET query state, so every view is a shareable URL and
// the console stays a thin, escaping renderer over an allowlisted projection.

// pageFuncs are the helpers page templates may call. They take only bounded,
// already-projected inputs and return plain strings; html/template escapes
// their results in context.
var pageFuncs = template.FuncMap{
	"humanDuration":       humanDuration,
	"formatPercent":       formatPercent,
	"availabilityClass":   availabilityClass,
	"availabilityLabel":   availabilityLabel,
	"freshnessClass":      freshnessClass,
	"freshnessLabel":      freshnessLabel,
	"attemptClass":        attemptClass,
	"attemptLabel":        attemptLabel,
	"retryClass":          retryClass,
	"podPresenceLabel":    podPresenceLabel,
	"runsLaneURL":         runsLaneURL,
	"runsLanePhaseURL":    runsLanePhaseURL,
	"runsSourceURL":       runsSourceURL,
	"contributeStatusURL": contributionRunURL,
	"isAdhocSource": func(source string) bool {
		return source == contributionSource
	},
}

// The explorer's filter bounds. They mirror the read API's own projection
// limits so the console rejects an out-of-range request up front (a friendly
// inline message) instead of forwarding a query the read API would answer
// with a bare 400. maxExplorerPageSize mirrors readapi.MaxPageSize and
// defaultPageSize mirrors readapi.DefaultPageSize; a test pins both so the two
// cannot drift. maxExplorerPage mirrors the read API's page ceiling.
// maxExplorerPhaseAge mirrors readapi.MaxFilterAgeSeconds. The phase, mode,
// and attempt sets are validated against readapi.ValidPhase, ValidMode, and
// ValidAttemptClass by a test, and the repository shape against
// readapi.SafeRepoIdentity.
const (
	maxExplorerPageSize  = 200
	defaultPageSize      = 50
	maxExplorerPage      = 1_000_000
	maxExplorerFilterLen = 253
	maxExplorerPhaseAge  = int64(100 * 365 * 24 * 60 * 60)
)

// explorerPageSizes is the page-size dropdown. A requested size outside this
// set (a hand-edited query, still within the read API's 1..200) is prepended
// so the dropdown always reflects the active page.
var explorerPageSizes = []int{10, 25, 50, 100, 200}

// phaseFilterOptions is the phase dropdown, in lifecycle order. It is the set
// of phases the read API accepts as a filter; ValidPhase guards the boundary
// in a test.
var phaseFilterOptions = []string{
	"Pending",
	"Claimed",
	"Running",
	"Verifying",
	"AwaitingReview",
	"HandedOff",
	"NeedsHuman",
	"BlockedExternal",
	"Done",
	"AlreadyDone",
	"Failed",
}

// modeFilterOptions is the work-mode dropdown; ValidMode guards it in a test.
var modeFilterOptions = []string{
	"resolve-issue",
	"fix-pr",
	"contribute",
	"rebase",
}

// attemptFilterOptions is the attempt-class dropdown, from the read API's
// attempt vocabulary; ValidAttemptClass guards it in a test.
var attemptFilterOptions = []string{
	"current",
	"parked",
	"retained",
	"reapable",
	"unknown",
}

var (
	knownPhases = func() map[string]bool {
		set := make(map[string]bool, len(phaseFilterOptions))
		for _, p := range phaseFilterOptions {
			set[p] = true
		}
		return set
	}()
	knownModes = func() map[string]bool {
		set := make(map[string]bool, len(modeFilterOptions))
		for _, m := range modeFilterOptions {
			set[m] = true
		}
		return set
	}()
	knownAttemptClasses = func() map[string]bool {
		set := make(map[string]bool, len(attemptFilterOptions))
		for _, c := range attemptFilterOptions {
			set[c] = true
		}
		return set
	}()
)

// runsRowView is one table row: the decoded projection plus the link and
// label decisions the template must not recompute. Numbers and repositories
// reach a URL only through the pre-composed fields, so every outbound forge
// link has already passed safeRepoIdentity and the configured-origin check.
type runsRowView struct {
	RunRow
	// IssueNumber is the run's source issue (its ref for a resolve-issue
	// run), 0 when the run has none or its mode is not resolve-issue — an
	// unknown mode makes ref's kind unstatable, so it stays text elsewhere.
	IssueNumber int
	// IssueURL is the safe forge link for IssueNumber, empty when no safe
	// link exists (no forge origin, withheld-shaped repository, or a
	// backend that drifted).
	IssueURL string
	// PRNumber is the pull request to display: the published PR, or a
	// fix-pr/rebase run's ref while its status PR is not yet recorded.
	// 0 means the row shows no PR at all.
	PRNumber int
	// PRURL is the safe forge link for PRNumber, empty under the same
	// conditions as IssueURL.
	PRURL string
}

// handleRuns serves the run explorer: it validates the query state, reads one
// page from the read API, and renders it. A backend that is unreachable or
// misconfigured renders a distinct state message, so an operator never reads
// an outage as an empty namespace.
func (s *Server) handleRuns(w http.ResponseWriter, r *http.Request) {
	data := s.pageData(r, "Runs", "runs")
	data.PhaseOptions = phaseFilterOptions
	data.ModeOptions = modeFilterOptions
	data.AttemptOptions = attemptFilterOptions

	filter, fieldErr := parseRunsFilter(r.URL.Query())
	data.Filter = filter
	if fieldErr != "" {
		// Keep the operator's (invalid) input visible in the form so they can
		// correct it; send nothing to the backend.
		data.PageSize = orDefaultPageSize(filter.PageSize)
		data.PageSizes = pageSizesWithOptions(data.PageSize)
		data.RunsErr = fieldErr
		s.render(w, http.StatusOK, "runs", data)
		return
	}

	result, err := s.backend.Runs(r.Context(), filter)
	if err != nil {
		data.PageSize = orDefaultPageSize(filter.PageSize)
		data.PageSizes = pageSizesWithOptions(data.PageSize)
		data.RunsErr = runsErrorMessage(err)
		s.render(w, http.StatusOK, "runs", data)
		return
	}

	for _, row := range result.Items {
		data.Runs = append(data.Runs, s.runRowView(row))
	}
	data.Total = result.Total
	data.More = result.More
	data.Truncated = result.Truncated
	// The page number, the dropdown, and the prev/next links all derive from
	// the request, so they cannot desynchronise from each other even if a
	// middlebox echoes a page the operator did not ask for. The backend only
	// supplies the rows and the more/truncated flags.
	data.PageNumber = filter.Page + 1
	data.PageSize = orDefaultPageSize(filter.PageSize)
	data.PageSizes = pageSizesWithOptions(data.PageSize)
	data.Filtered = filter.anyFilter()
	if filter.Page > 0 {
		data.PrevURL = runsURL(filter.Page-1, filter)
	}
	if result.More {
		data.NextURL = runsURL(filter.Page+1, filter)
	}
	s.render(w, http.StatusOK, "runs", data)
}

// runRowView decides the row's numbers and links. The displayed PR is the
// published one when the status recorded it; a fix-pr or rebase run whose PR
// is not yet recorded shows the PR it was delegated to work on (its ref). A
// link is composed only through forgeLinks, which refuses an unsafe
// repository or number, so a hostile or drifted projection can never steer an
// outbound href.
func (s *Server) runRowView(row RunRow) runsRowView {
	view := runsRowView{RunRow: row}
	if row.Work.Mode == "resolve-issue" && row.Work.Ref != nil {
		view.IssueNumber = *row.Work.Ref
		view.IssueURL = s.forge.issueURL(row.Work.Repo, view.IssueNumber)
	}
	if row.PRNumber != nil {
		view.PRNumber = *row.PRNumber
	} else if row.Work.Ref != nil && (row.Work.Mode == "fix-pr" || row.Work.Mode == "rebase") {
		view.PRNumber = *row.Work.Ref
	}
	if view.PRNumber > 0 {
		view.PRURL = s.forge.pullURL(row.Work.Repo, view.PRNumber)
	}
	return view
}

// parseRunsFilter reads the explorer's query state into a RunsFilter and
// validates it. Every input is bounded: an out-of-range page or page size, an
// unknown phase, mode, or attempt class, a repository outside the strict
// owner/name shape, a non-positive ref, an over-long or
// control-character-bearing filter value, or a phase-age bound outside
// 0..maxExplorerPhaseAge (inclusive bounds, gte <= lte) is rejected with an
// operator-facing message rather than forwarded, so the browser never drives
// an unbounded backend query. A returned non-empty message means the filter
// must not be sent.
func parseRunsFilter(q url.Values) (RunsFilter, string) {
	filter := RunsFilter{
		Lane:    strings.TrimSpace(q.Get("lane")),
		Source:  strings.TrimSpace(q.Get("source")),
		Phase:   strings.TrimSpace(q.Get("phase")),
		Repo:    strings.TrimSpace(q.Get("repo")),
		Mode:    strings.TrimSpace(q.Get("mode")),
		Attempt: strings.TrimSpace(q.Get("attempt")),
	}
	for _, value := range []string{filter.Lane, filter.Source} {
		if len(value) > maxExplorerFilterLen {
			return filter, fmt.Sprintf("Lane and source filters must be at most %d characters.", maxExplorerFilterLen)
		}
		if strings.ContainsFunc(value, unicode.IsControl) {
			return filter, "Lane and source filters may not contain control characters."
		}
	}
	if filter.Phase != "" && !knownPhases[filter.Phase] {
		return filter, "The phase filter must be one of the listed CoderRun phases."
	}
	if filter.Repo != "" && safeRepoIdentity(filter.Repo) == "" {
		return filter, "The repository filter must be a plain owner/name identity."
	}
	if filter.Mode != "" && !knownModes[filter.Mode] {
		return filter, "The mode filter must be one of the listed work modes."
	}
	if filter.Attempt != "" && !knownAttemptClasses[filter.Attempt] {
		return filter, "The attempt filter must be one of the listed attempt classes."
	}
	if raw := q.Get("ref"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			return filter, "The work-item reference must be a positive integer."
		}
		filter.Ref = n
	}
	minRaw, maxRaw := q.Get("phaseAgeSecondsGte"), q.Get("phaseAgeSecondsLte")
	for _, field := range []struct {
		raw string
		dst **int64
	}{{minRaw, &filter.MinPhaseAge}, {maxRaw, &filter.MaxPhaseAge}} {
		if field.raw == "" {
			continue
		}
		n, err := strconv.ParseInt(field.raw, 10, 64)
		if err != nil || n < 0 || n > maxExplorerPhaseAge {
			return filter, fmt.Sprintf("Phase-age bounds must be integers between 0 and %d seconds.", maxExplorerPhaseAge)
		}
		*field.dst = &n
	}
	if filter.MinPhaseAge != nil && filter.MaxPhaseAge != nil && *filter.MinPhaseAge > *filter.MaxPhaseAge {
		return filter, "The minimum phase age must not exceed the maximum phase age."
	}
	if raw := q.Get("page"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 || n > maxExplorerPage {
			return filter, "The page number must be between 0 and the maximum page."
		}
		filter.Page = n
	}
	if raw := q.Get("pageSize"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > maxExplorerPageSize {
			return filter, fmt.Sprintf("The page size must be between 1 and %d.", maxExplorerPageSize)
		}
		filter.PageSize = n
	}
	return filter, ""
}

// anyFilter reports whether any filter is active, so the page offers a
// clear-filters affordance and labels its count as filtered whenever it is.
func (f RunsFilter) anyFilter() bool {
	return f.Lane != "" || f.Source != "" || f.Phase != "" ||
		f.Repo != "" || f.Mode != "" || f.Attempt != "" || f.Ref > 0 ||
		f.MinPhaseAge != nil || f.MaxPhaseAge != nil
}

// runsErrorMessage maps a backend error to an operator-facing message. Each
// branch distinguishes a state the operator can act on: no backend, no token,
// a token the read API refuses, a read API that is busy, a 200 that is not a
// run list, a request that timed out, and an unreachable read API. None of
// them echo the backend's response body.
func runsErrorMessage(err error) string {
	switch {
	case errors.Is(err, ErrBackendUnavailable):
		return "The run explorer reads the operator read API, which is not configured for this console."
	case errors.Is(err, ErrBackendTokenMissing):
		return "The run explorer needs a read API bearer token. This console has a read API URL but no token, so it cannot authenticate."
	case errors.Is(err, ErrBackendUnexpectedResponse):
		return "The read API answered, but not with a run list. Check that the console's read API URL points at the read API and not through a proxy that rewrites the response."
	}
	var backendErr *BackendError
	if errors.As(err, &backendErr) {
		switch backendErr.Status {
		case http.StatusUnauthorized:
			return "The read API refused this console's bearer token. Check the console's read API token against the read API's configured token."
		case http.StatusBadRequest:
			return "The read API rejected the request. Adjust the filters or page size."
		case http.StatusServiceUnavailable:
			return "The read API is at its read budget or past its own deadline. Try again shortly."
		default:
			return fmt.Sprintf("The read API returned an unexpected status (%d).", backendErr.Status)
		}
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.Timeout() {
		return "The read API request timed out before it answered. Raise --backend-timeout or try again."
	}
	return "The operator read API could not be reached."
}

// runsURL builds a filter-preserving link to a page. The values are
// percent-encoded by url.Values, so the result carries no raw HTML; the
// template renders it in an href attribute context, which escapes it again.
func runsURL(page int, filter RunsFilter) string {
	query := url.Values{}
	if filter.Lane != "" {
		query.Set("lane", filter.Lane)
	}
	if filter.Source != "" {
		query.Set("source", filter.Source)
	}
	if filter.Phase != "" {
		query.Set("phase", filter.Phase)
	}
	if filter.Repo != "" {
		query.Set("repo", filter.Repo)
	}
	if filter.Mode != "" {
		query.Set("mode", filter.Mode)
	}
	if filter.Attempt != "" {
		query.Set("attempt", filter.Attempt)
	}
	if filter.Ref > 0 {
		query.Set("ref", strconv.Itoa(filter.Ref))
	}
	if filter.MinPhaseAge != nil {
		query.Set("phaseAgeSecondsGte", strconv.FormatInt(*filter.MinPhaseAge, 10))
	}
	if filter.MaxPhaseAge != nil {
		query.Set("phaseAgeSecondsLte", strconv.FormatInt(*filter.MaxPhaseAge, 10))
	}
	if filter.PageSize > 0 {
		query.Set("pageSize", strconv.Itoa(filter.PageSize))
	}
	if page > 0 {
		query.Set("page", strconv.Itoa(page))
	}
	if encoded := query.Encode(); encoded != "" {
		return "/runs?" + encoded
	}
	return "/runs"
}

// pageSizesWithOptions returns the dropdown options, with an active size that
// is not one of the preset sizes inserted first so the select reflects it.
func pageSizesWithOptions(active int) []int {
	for _, size := range explorerPageSizes {
		if size == active {
			return explorerPageSizes
		}
	}
	if active > 0 {
		return append([]int{active}, explorerPageSizes...)
	}
	return explorerPageSizes
}

func orDefaultPageSize(size int) int {
	if size <= 0 {
		return defaultPageSize
	}
	return size
}

// humanDuration renders a duration in coarse units. The input is a bounded,
// projected count; a nil value (no creation timestamp) reads as an em dash,
// never a fabricated zero age.
func humanDuration(seconds *int64) string {
	if seconds == nil {
		return "—"
	}
	s := *seconds
	if s < 0 {
		s = 0
	}
	d := time.Duration(s) * time.Second
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", s)
	case d < time.Hour:
		return fmt.Sprintf("%dm", int64(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh%02dm", int64(d.Hours()), int64(d.Minutes())%60)
	default:
		return fmt.Sprintf("%dd", int64(d.Hours())/24)
	}
}

// formatPercent renders an external-capacity remaining percentage rounded to
// whole percent; a nil value (no fresh reading) renders the em dash, never a
// zero that could read as an empty pool.
func formatPercent(percent *float64) string {
	if percent == nil {
		return "—"
	}
	return fmt.Sprintf("%.0f%%", math.Round(*percent))
}

// attemptClass maps the read API's attempt vocabulary to a badge class. The
// live attempt reads distinct from every ended-record class; an unrecognized
// value reads as unknown, never as current.
func attemptClass(class string) string {
	switch class {
	case "current":
		return "badge badge-current"
	case "parked", "retained":
		return "badge badge-retained"
	case "reapable":
		return "badge badge-reapable"
	default:
		return "badge badge-unknown"
	}
}

// attemptLabel names the attempt class; a value outside the vocabulary reads
// "unknown" so a drifted projection never echoes an invented class word.
func attemptLabel(class string) string {
	switch class {
	case "current", "parked", "retained", "reapable":
		return class
	default:
		return "unknown"
	}
}

// retryClass maps the projected retry-request state to a badge class. Moot is
// a settled state and reads neutral, not broken; the read API folds an
// out-of-enum state onto Unknown, so the default stays unknown defensively.
func retryClass(state string) string {
	switch state {
	case "Requested", "Requeued":
		return "badge badge-current"
	case "Refused":
		return "badge badge-stale"
	case "Moot":
		return "badge badge-retained"
	default:
		return "badge badge-unknown"
	}
}

// podPresenceLabel names the row's coordinator pod evidence. The read API
// derives it from durable status, so an unrecorded start states missing
// evidence, never a claim that no pod existed.
func podPresenceLabel(started bool) string {
	if started {
		return "pod started"
	}
	return "pod start not recorded"
}
