package precondition

import (
	"strings"
	"testing"
)

// TestTokenIsLegacyAttemptDigest pins the legacy attempt token: 64 hex
// characters over the four canonical attempt values, with no version prefix.
// The wire carries this shape today, and a change to it would break every
// confirmation minted before the change.
func TestTokenIsLegacyAttemptDigest(t *testing.T) {
	token := Token("Running", 2, "abc123", "2026-12-21T20:00:00Z")
	if len(token) != 64 {
		t.Fatalf("token length = %d, want 64", len(token))
	}
	if strings.Trim(token, "0123456789abcdef") != "" {
		t.Fatalf("token %q is not lowercase hex", token)
	}
	if IsLineageToken(token) {
		t.Fatal("a legacy attempt token must not carry the lineage prefix")
	}
	if again := Token("Running", 2, "abc123", "2026-12-21T20:00:00Z"); again != token {
		t.Fatalf("token is not deterministic: %q != %q", again, token)
	}
	if other := Token("Running", 3, "abc123", "2026-12-21T20:00:00Z"); other == token {
		t.Fatal("a different restart count must change the token")
	}
}

// TestLineageIsOpaqueAndActionScoped pins the lineage digest: deterministic,
// 64 hex characters, different for a different action or a different request
// ID, and never the raw request ID. A request with no identity yet still has
// a lineage, so a confirmation prepared before any request exists binds to
// something.
func TestLineageIsOpaqueAndActionScoped(t *testing.T) {
	first := Lineage(ActionRetry, "req-1")
	if len(first) != 64 || strings.Trim(first, "0123456789abcdef") != "" {
		t.Fatalf("lineage %q is not a 64-hex digest", first)
	}
	if again := Lineage(ActionRetry, "req-1"); again != first {
		t.Fatalf("lineage is not deterministic: %q != %q", again, first)
	}
	if soft := Lineage(ActionSoftStop, "req-1"); soft == first {
		t.Fatal("the same request ID under two actions must yield two lineages")
	}
	if other := Lineage(ActionRetry, "req-2"); other == first {
		t.Fatal("two request IDs must yield two lineages")
	}
	empty := Lineage(ActionRetry, "")
	if empty == "" || len(empty) != 64 {
		t.Fatalf("lineage of an empty request ID = %q, want a 64-hex digest", empty)
	}
	if empty == first {
		t.Fatal("an empty request ID must not share a lineage with a named one")
	}
	if strings.Contains(first, "req-1") {
		t.Fatalf("lineage %q leaks the raw request ID", first)
	}
}

// TestLineageTokenIsVersionedAndLineageBound pins the versioned token: it
// carries the lineage prefix, it is not the legacy attempt digest over the
// same inputs, and it changes when the lineage changes while the attempt
// state does not. That last property is what makes a delayed duplicate of a
// superseded request fail its check.
func TestLineageTokenIsVersionedAndLineageBound(t *testing.T) {
	const (
		phase   = "Running"
		head    = "abc123"
		entered = "2026-12-21T20:00:00Z"
	)
	lineage := Lineage(ActionRetry, "req-1")
	token := LineageToken(phase, 2, head, entered, lineage)
	if !strings.HasPrefix(token, LineageTokenPrefix) {
		t.Fatalf("token %q does not carry the %q prefix", token, LineageTokenPrefix)
	}
	if !IsLineageToken(token) {
		t.Fatal("a prefixed token must be recognized as a lineage token")
	}
	if len(token) != len(LineageTokenPrefix)+64 {
		t.Fatalf("token length = %d, want %d", len(token), len(LineageTokenPrefix)+64)
	}
	if legacy := Token(phase, 2, head, entered); token == legacy {
		t.Fatal("the lineage token must differ from the legacy attempt token over the same attempt state")
	}
	if other := LineageToken(phase, 2, head, entered, Lineage(ActionRetry, "req-2")); other == token {
		t.Fatal("a different lineage must yield a different token")
	}
	if same := LineageToken(phase, 2, head, entered, lineage); same != token {
		t.Fatalf("token is not deterministic: %q != %q", same, token)
	}
	if moved := LineageToken(phase, 3, head, entered, lineage); moved == token {
		t.Fatal("a different attempt state must yield a different token")
	}
}
