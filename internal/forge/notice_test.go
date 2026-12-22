package forge

import (
	"strings"
	"testing"
)

func TestComputeNoticeIDIsDeterministic(t *testing.T) {
	base := ComputeNoticeID("run-1", "uid-1", NoticeScopeNeedsDecision, "acme/widgets", 7, "abc1234")
	if got := ComputeNoticeID("run-1", "uid-1", NoticeScopeNeedsDecision, "acme/widgets", 7, "abc1234"); got != base {
		t.Fatalf("same inputs produced %q and %q", base, got)
	}
	variants := []struct {
		name, runID, incarnation, scope, repo string
		ref                                   int
		head                                  string
	}{
		{"run", "run-2", "uid-1", NoticeScopeNeedsDecision, "acme/widgets", 7, "abc1234"},
		{"incarnation", "run-1", "uid-2", NoticeScopeNeedsDecision, "acme/widgets", 7, "abc1234"},
		{"scope", "run-1", "uid-1", NoticeScopeBlockedExternal, "acme/widgets", 7, "abc1234"},
		{"repo", "run-1", "uid-1", NoticeScopeNeedsDecision, "acme/other", 7, "abc1234"},
		{"ref", "run-1", "uid-1", NoticeScopeNeedsDecision, "acme/widgets", 8, "abc1234"},
		{"head", "run-1", "uid-1", NoticeScopeNeedsDecision, "acme/widgets", 7, "def5678"},
	}
	for _, variant := range variants {
		if got := ComputeNoticeID(variant.runID, variant.incarnation, variant.scope, variant.repo, variant.ref, variant.head); got == base {
			t.Fatalf("variant %q collided with the base identity", variant.name)
		}
	}
	if !strings.Contains(NoticeMarkerLine(base), CourierNoticeMarkerPrefix+base+" -->") {
		t.Fatalf("marker %q does not carry the identity", NoticeMarkerLine(base))
	}
}

// TestComputeNoticeIDFitsDurableBound pins that the worst-case binding — a
// maximum-length run name, pod UID, scope, owner/repo, reference, and head
// commit — stays within the NoticeDelivery.NoticeID bound the CRD and the
// operator's receipt validation admit, so a legitimate run's identity is never
// dropped from the durable receipt.
func TestComputeNoticeIDFitsDurableBound(t *testing.T) {
	const durableBound = 576
	worst := ComputeNoticeID(
		strings.Repeat("r", 253),
		strings.Repeat("u", 36),
		NoticeScopeBlockedExternal,
		strings.Repeat("o", 39)+"/"+strings.Repeat("p", 100),
		9223372036854775807,
		strings.Repeat("a", 64),
	)
	if len(worst) > durableBound {
		t.Fatalf("worst-case identity %d bytes exceeds the %d-byte durable bound: %q", len(worst), durableBound, worst)
	}
}

func TestIsNoticeScope(t *testing.T) {
	for _, scope := range []string{NoticeScopeNeedsDecision, NoticeScopeBlockedExternal, NoticeScopeCoverage} {
		if !IsNoticeScope(scope) {
			t.Errorf("IsNoticeScope(%q) = false, want true", scope)
		}
	}
	for _, scope := range []string{"", "reviewer-followup", "Needs_Decision", "coverage "} {
		if IsNoticeScope(scope) {
			t.Errorf("IsNoticeScope(%q) = true, want false", scope)
		}
	}
}

func TestParseNoticeBinding(t *testing.T) {
	tests := []struct {
		name            string
		body            string
		wantScope       string
		wantRunID       string
		wantIncarnation string
		wantRepo        string
		wantRef         int
		wantHead        string
		wantOK          bool
	}{
		{
			name:      "a well-formed marker binds scope, run, incarnation, repository, ref, and head",
			body:      NoticeMarkerLine(ComputeNoticeID("run-1", "uid-1", NoticeScopeNeedsDecision, "acme/widgets", 7, "abc1234")) + "\n\nthe run needs a decision",
			wantScope: NoticeScopeNeedsDecision, wantRunID: "run-1", wantIncarnation: "uid-1", wantRepo: "acme/widgets", wantRef: 7, wantHead: "abc1234",
			wantOK: true,
		},
		{
			name:      "a carriage-return-terminated first line still binds",
			body:      NoticeMarkerLine(ComputeNoticeID("run-1", "uid-1", NoticeScopeBlockedExternal, "acme/widgets", 9, "deadbeef")) + "\r\n\r\nblocked",
			wantScope: NoticeScopeBlockedExternal, wantRunID: "run-1", wantIncarnation: "uid-1", wantRepo: "acme/widgets", wantRef: 9, wantHead: "deadbeef",
			wantOK: true,
		},
		{
			name:   "an unbound legacy marker does not parse",
			body:   CourierNoticeMarkerPrefix + "0123456789abcdef -->\n\nthe run needs a decision",
			wantOK: false,
		},
		{
			name:   "a marker that is not the first line does not parse",
			body:   "answered inline, quoting " + NoticeMarkerLine(ComputeNoticeID("run-1", "uid-1", NoticeScopeNeedsDecision, "acme/widgets", 7, "abc1234")),
			wantOK: false,
		},
		{
			name:   "an ordinary comment does not parse",
			body:   "a substantive reply",
			wantOK: false,
		},
		{
			name:   "a marker missing its closing suffix does not parse",
			body:   CourierNoticeMarkerPrefix + "needs_decision run-1 uid-1 acme/widgets 7 abc1234",
			wantOK: false,
		},
		{
			name:   "a marker with trailing text after the suffix does not parse",
			body:   NoticeMarkerLine(ComputeNoticeID("run-1", "uid-1", NoticeScopeNeedsDecision, "acme/widgets", 7, "abc1234")) + " extra\n\nbody",
			wantOK: false,
		},
		{
			name:   "a marker with too few fields does not parse",
			body:   "<!-- courier-notice:needs_decision run-1 acme/widgets -->\n\nbody",
			wantOK: false,
		},
		{
			name:   "a marker with too many fields does not parse",
			body:   "<!-- courier-notice:needs_decision run-1 uid-1 acme/widgets 7 abc1234 extra -->\n\nbody",
			wantOK: false,
		},
		{
			name:   "a marker with an empty incarnation does not parse",
			body:   "<!-- courier-notice:needs_decision run-1  acme/widgets 7 abc1234 -->\n\nbody",
			wantOK: false,
		},
		{
			name:   "a marker with an empty head does not parse",
			body:   "<!-- courier-notice:needs_decision run-1 uid-1 acme/widgets 7  -->\n\nbody",
			wantOK: false,
		},
		{
			name:   "a marker with a non-numeric ref does not parse",
			body:   "<!-- courier-notice:needs_decision run-1 uid-1 acme/widgets seven abc1234 -->\n\nbody",
			wantOK: false,
		},
		{
			name:   "a zero-padded ref is not the canonical binding",
			body:   "<!-- courier-notice:needs_decision run-1 uid-1 acme/widgets 007 abc1234 -->\n\nbody",
			wantOK: false,
		},
		{
			name:   "a signed ref is not the canonical binding",
			body:   "<!-- courier-notice:needs_decision run-1 uid-1 acme/widgets +7 abc1234 -->\n\nbody",
			wantOK: false,
		},
		{
			name:   "a marker with a zero ref does not parse",
			body:   "<!-- courier-notice:needs_decision run-1 uid-1 acme/widgets 0 abc1234 -->\n\nbody",
			wantOK: false,
		},
		{
			name:   "a marker with an empty run does not parse",
			body:   "<!-- courier-notice:needs_decision  uid-1 acme/widgets 7 abc1234 -->\n\nbody",
			wantOK: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			binding, ok := ParseNoticeBinding(tt.body)
			if ok != tt.wantOK {
				t.Fatalf("ParseNoticeBinding() ok = %v, want %v", ok, tt.wantOK)
			}
			if !ok {
				return
			}
			if binding.Scope != tt.wantScope || binding.RunID != tt.wantRunID || binding.Incarnation != tt.wantIncarnation ||
				binding.Repo != tt.wantRepo || binding.Ref != tt.wantRef || binding.Head != tt.wantHead {
				t.Fatalf("ParseNoticeBinding() = %+v, want (%q, %q, %q, %q, %d, %q)", binding,
					tt.wantScope, tt.wantRunID, tt.wantIncarnation, tt.wantRepo, tt.wantRef, tt.wantHead)
			}
		})
	}
}
