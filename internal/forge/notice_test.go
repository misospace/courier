package forge

import (
	"strings"
	"testing"
)

func TestStatusNoticeMarkerRoundTrip(t *testing.T) {
	binding := StatusNoticeBinding{
		Type:   StatusNoticeTypeReviewerFollowUp,
		RunID:  "run-1",
		Repo:   "acme/widgets",
		Ref:    42,
		Head:   "abc123",
		At:     "2026-12-27T05:24:52Z",
		Digest: StatusNoticeDigest("the notice body"),
	}
	line := StatusNoticeMarkerLine(binding)
	parsed, ok := ParseStatusNoticeBinding(line + "\n\nthe notice body")
	if !ok {
		t.Fatalf("ParseStatusNoticeBinding() rejected a rendered marker: %q", line)
	}
	if parsed != binding {
		t.Fatalf("ParseStatusNoticeBinding() = %#v, want %#v", parsed, binding)
	}
}

func TestStatusNoticeBindingRejections(t *testing.T) {
	valid := StatusNoticeBinding{
		Type:   StatusNoticeTypeReviewerFollowUp,
		RunID:  "run-1",
		Repo:   "acme/widgets",
		Ref:    42,
		Head:   "abc123",
		At:     "2026-12-27T05:24:52Z",
		Digest: StatusNoticeDigest("body"),
	}
	tests := []struct {
		name string
		body string
	}{
		{"ordinary comment", "looks good to me"},
		{"marker not first line", "preamble\n" + StatusNoticeMarkerLine(valid) + "\nbody"},
		{"executor bare-digest marker", CourierNoticeMarkerPrefix + strings.Repeat("0123456789abcdef", 4) + " -->\n\nnotice"},
		{"legacy fixed follow-up marker", CourierNoticeMarkerPrefix + "reviewer-followup -->\n\nnotice"},
		{"missing suffix", CourierNoticeMarkerPrefix + "status type=reviewer-followup run=r repo=a/b pr=42 head=h at=2026-12-27T05:24:52Z digest=" + valid.Digest},
		{"wrong field order", CourierNoticeMarkerPrefix + "status run=run-1 type=reviewer-followup repo=acme/widgets pr=42 head=abc123 at=2026-12-27T05:24:52Z digest=" + valid.Digest + " -->"},
		{"missing field", CourierNoticeMarkerPrefix + "status type=reviewer-followup run=run-1 repo=acme/widgets pr=42 head=abc123 at=2026-12-27T05:24:52Z -->"},
		{"extra field", StatusNoticeMarkerLine(valid) + " extra=x -->\nbody"},
		{"empty value", CourierNoticeMarkerPrefix + "status type= run=run-1 repo=acme/widgets pr=42 head=abc123 at=2026-12-27T05:24:52Z digest=" + valid.Digest + " -->"},
		{"zero ref", CourierNoticeMarkerPrefix + "status type=reviewer-followup run=run-1 repo=acme/widgets pr=0 head=abc123 at=2026-12-27T05:24:52Z digest=" + valid.Digest + " -->"},
		{"padded ref", CourierNoticeMarkerPrefix + "status type=reviewer-followup run=run-1 repo=acme/widgets pr=042 head=abc123 at=2026-12-27T05:24:52Z digest=" + valid.Digest + " -->"},
		{"non-numeric ref", CourierNoticeMarkerPrefix + "status type=reviewer-followup run=run-1 repo=acme/widgets pr=forty-two head=abc123 at=2026-12-27T05:24:52Z digest=" + valid.Digest + " -->"},
		{"short digest", CourierNoticeMarkerPrefix + "status type=reviewer-followup run=run-1 repo=acme/widgets pr=42 head=abc123 at=2026-12-27T05:24:52Z digest=abc123 -->"},
		{"uppercase digest", CourierNoticeMarkerPrefix + "status type=reviewer-followup run=run-1 repo=acme/widgets pr=42 head=abc123 at=2026-12-27T05:24:52Z digest=" + strings.ToUpper(valid.Digest) + " -->"},
		{"value with a space", CourierNoticeMarkerPrefix + "status type=reviewer-followup run=run 1 repo=acme/widgets pr=42 head=abc123 at=2026-12-27T05:24:52Z digest=" + valid.Digest + " -->"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, ok := ParseStatusNoticeBinding(tt.body); ok {
				t.Fatalf("ParseStatusNoticeBinding() accepted %q", tt.body)
			}
		})
	}
}

func TestStatusNoticeBodyDigest(t *testing.T) {
	binding := StatusNoticeBinding{
		Type:  StatusNoticeTypeReviewerFollowUp,
		RunID: "run-1",
		Repo:  "acme/widgets",
		Ref:   42,
		Head:  "abc123",
		At:    "2026-12-27T05:24:52Z",
	}
	body := "the notice body"
	binding.Digest = StatusNoticeDigest(body)
	notice := StatusNoticeMarkerLine(binding) + "\n" + body
	if got := StatusNoticeBodyDigest(notice); got != binding.Digest {
		t.Fatalf("StatusNoticeBodyDigest() = %q, want the producer digest %q", got, binding.Digest)
	}
	edited := StatusNoticeMarkerLine(binding) + "\nthe notice bodX"
	if got := StatusNoticeBodyDigest(edited); got == binding.Digest {
		t.Fatal("StatusNoticeBodyDigest() matched an edited body against the published digest")
	}
	if got := StatusNoticeBodyDigest(StatusNoticeMarkerLine(binding)); got != StatusNoticeDigest("") {
		t.Fatalf("StatusNoticeBodyDigest() of a marker-only body = %q, want the empty-body digest %q", got, StatusNoticeDigest(""))
	}
}
