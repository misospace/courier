package forge

import (
	"strconv"
	"strings"
)

// The operational-notice scopes a Courier run's own forge writes carry. The
// scope doubles as the executor's declared-outcome kind for terminal notices;
// "coverage" is the criterion-coverage handoff comment. A consumer that
// recognizes Courier's own writes validates a notice against this vocabulary
// rather than trusting the marker's shape alone.
const (
	NoticeScopeNeedsDecision   = "needs_decision"
	NoticeScopeBlockedExternal = "blocked_external"
	NoticeScopeCoverage        = "coverage"
)

// IsNoticeScope reports whether scope is one of the known operational-notice
// scopes.
func IsNoticeScope(scope string) bool {
	switch scope {
	case NoticeScopeNeedsDecision, NoticeScopeBlockedExternal, NoticeScopeCoverage:
		return true
	default:
		return false
	}
}

// ComputeNoticeID is the deterministic notice identity scoped to the run, the
// pod incarnation, the outcome scope, and the intended issue/PR, rendered as
// the machine-readable binding "scope runID incarnation repo ref". A retry
// inside one incarnation recomputes the same identity, so reconciliation
// recognizes it and never duplicates; a different outcome, target, or
// incarnation is a genuinely different notice. The run component is the run's
// name, not its namespace: two runs sharing a name in different namespaces
// would bind identically, and a consumer verifies against the settlement it
// actually holds. The incarnation component fences the producer's own
// reconciliation; a consumer that verifies a notice against a settlement
// context checks the scope, run, repository, and reference fields, which the
// settlement context can establish.
func ComputeNoticeID(runID, incarnation, scope, repo string, ref int) string {
	return strings.Join([]string{scope, runID, incarnation, repo, strconv.Itoa(ref)}, " ")
}

// NoticeMarkerLine is the non-secret identity marker carried in the notice
// body so an authoritative re-read recognizes this exact notice. It is never
// model text and never a secret, so it survives redaction unchanged.
func NoticeMarkerLine(identity string) string {
	return CourierNoticeMarkerPrefix + identity + " -->"
}

// ParseNoticeBinding reports the settlement context a notice marker binds to:
// the outcome scope, run identity, repository, and issue/PR reference carried
// in the body's first-line marker. The incarnation component of the identity
// is producer-internal and is not returned: a consumer verifies a notice
// against a settlement context through the fields this reports. ok is false
// unless the first line is a Courier notice marker with exactly the five
// space-separated identity fields, a non-empty scope, run, and repository, and
// a reference of at least one; anything else — a malformed marker, a
// marker-bearing body that is not the first line, an ordinary comment — fails
// closed.
func ParseNoticeBinding(body string) (scope, runID, repo string, ref int, ok bool) {
	line, _, _ := strings.Cut(body, "\n")
	line = strings.TrimSuffix(line, "\r")
	if !strings.HasPrefix(line, CourierNoticeMarkerPrefix) || !strings.HasSuffix(line, " -->") {
		return "", "", "", 0, false
	}
	payload := strings.TrimSuffix(strings.TrimPrefix(line, CourierNoticeMarkerPrefix), " -->")
	fields := strings.Split(payload, " ")
	if len(fields) != 5 {
		return "", "", "", 0, false
	}
	scope, runID, repo, refText := fields[0], fields[1], fields[3], fields[4]
	if scope == "" || runID == "" || repo == "" {
		return "", "", "", 0, false
	}
	ref, err := strconv.Atoi(refText)
	// The canonical decimal form is the only form a producer writes; a
	// zero-padded or signed spelling is not the binding this contract defines.
	if err != nil || ref < 1 || strconv.Itoa(ref) != refText {
		return "", "", "", 0, false
	}
	return scope, runID, repo, ref, true
}
