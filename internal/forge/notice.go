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
// pod incarnation, the outcome scope, the intended issue/PR, and the PR head
// commit the notice was written against, rendered as the machine-readable
// binding "scope runID incarnation repo ref head". A retry inside one
// incarnation recomputes the same identity — every component is an input the
// producer holds fixed for its whole life — so reconciliation recognizes it
// and never duplicates; a different outcome, target, head, or incarnation is a
// genuinely different notice. The run component is the run's name, not its
// namespace: two runs sharing a name in different namespaces would bind
// identically, and a consumer verifies against the settlement it actually
// holds. The incarnation and head components fence a notice to the one attempt
// and head it belongs to: a consumer that verifies a notice against a
// settlement context checks the scope, run, incarnation, repository,
// reference, and head fields it reports, so a notice from an earlier
// incarnation or an earlier head is never exempted as this settlement's own
// write.
func ComputeNoticeID(runID, incarnation, scope, repo string, ref int, head string) string {
	return strings.Join([]string{scope, runID, incarnation, repo, strconv.Itoa(ref), head}, " ")
}

// NoticeMarkerLine is the non-secret identity marker carried in the notice
// body so an authoritative re-read recognizes this exact notice. It is never
// model text and never a secret, so it survives redaction unchanged.
func NoticeMarkerLine(identity string) string {
	return CourierNoticeMarkerPrefix + identity + " -->"
}

// NoticeBinding is the settlement context a notice marker binds to: the outcome
// scope, run identity, pod incarnation, repository, issue/PR reference, and the
// PR head commit the notice was written against. A consumer verifies a notice
// against the settlement it holds by matching every field.
type NoticeBinding struct {
	Scope       string
	RunID       string
	Incarnation string
	Repo        string
	Ref         int
	Head        string
}

// ParseNoticeBinding reports the settlement context a notice marker binds to:
// the outcome scope, run identity, pod incarnation, repository, issue/PR
// reference, and head commit carried in the body's first-line marker. ok is
// false unless the first line is a Courier notice marker with exactly the six
// space-separated identity fields, a non-empty scope, run, incarnation,
// repository, and head, and a reference of at least one; anything else — a
// malformed marker, a marker-bearing body that is not the first line, an
// ordinary comment, or a marker missing the incarnation or head binding —
// fails closed. The incarnation and head are reported, never discarded: they
// are what lets a settlement recognize only its own attempt's and head's
// notices.
func ParseNoticeBinding(body string) (NoticeBinding, bool) {
	line, _, _ := strings.Cut(body, "\n")
	line = strings.TrimSuffix(line, "\r")
	if !strings.HasPrefix(line, CourierNoticeMarkerPrefix) || !strings.HasSuffix(line, " -->") {
		return NoticeBinding{}, false
	}
	payload := strings.TrimSuffix(strings.TrimPrefix(line, CourierNoticeMarkerPrefix), " -->")
	fields := strings.Split(payload, " ")
	if len(fields) != 6 {
		return NoticeBinding{}, false
	}
	binding := NoticeBinding{
		Scope:       fields[0],
		RunID:       fields[1],
		Incarnation: fields[2],
		Repo:        fields[3],
		Head:        fields[5],
	}
	if binding.Scope == "" || binding.RunID == "" || binding.Incarnation == "" || binding.Repo == "" || binding.Head == "" {
		return NoticeBinding{}, false
	}
	ref, err := strconv.Atoi(fields[4])
	// The canonical decimal form is the only form a producer writes; a
	// zero-padded or signed spelling is not the binding this contract defines.
	if err != nil || ref < 1 || strconv.Itoa(ref) != fields[4] {
		return NoticeBinding{}, false
	}
	binding.Ref = ref
	return binding, true
}
