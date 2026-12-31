package harness

import (
	"errors"
	"strings"
	"testing"
)

// TestUnbudgetedSessionCompactsAtGrowthCeiling fails before the growth policy existed: zero-budget sessions returned before planning.
func TestUnbudgetedSessionCompactsAtGrowthCeiling(t *testing.T) {
	originalCeiling := unbudgetedTranscriptCeilingTokens
	unbudgetedTranscriptCeilingTokens = 800
	t.Cleanup(func() { unbudgetedTranscriptCeilingTokens = originalCeiling })

	session := &Session{role: RoleCoordinator}
	pinned := Message{Role: "system", Content: "pinned goal"}
	session.Pin(pinned)
	appendTurns(session, 6)
	before := append([]Message(nil), session.Messages...)
	recent := append([]Message(nil), before[len(before)-2:]...)
	sink := &recordingSink{}
	session.compactions = sink

	event, compacted, err := session.Compact(nil)
	if err != nil {
		t.Fatal(err)
	}
	if !compacted {
		t.Fatal("Compact() did not trigger at the unbudgeted growth ceiling")
	}
	if event.Before < unbudgetedTranscriptCeilingTokens || event.After >= unbudgetedTranscriptCeilingTokens {
		t.Fatalf("event = %+v, want Before >= ceiling > After", event)
	}
	if len(sink.events) != 1 || sink.events[0] != event {
		t.Fatalf("sink events = %+v, want exactly the returned event", sink.events)
	}
	if !sameMessages(session.Messages[:1], []Message{pinned}) {
		t.Fatal("pinned message changed or was digested")
	}
	if !sameMessages(session.Messages[len(session.Messages)-2:], recent) {
		t.Fatal("most recent turn changed or was digested")
	}
	if len(session.Messages) >= len(before) {
		t.Fatalf("transcript has %d messages, want fewer than %d", len(session.Messages), len(before))
	}
	if !strings.Contains(session.Messages[1].Content, "[compacted:") {
		t.Fatalf("transcript has no digest: %+v", session.Messages[1])
	}
}

func TestUnbudgetedSessionNormalSizeNeverCompacts(t *testing.T) {
	session := &Session{}
	session.Pin(Message{Role: "system", Content: "goal"})
	session.Append(Message{Role: "user", Content: "small request"})
	session.Append(Message{Role: "assistant", Content: "small answer"})
	before := append([]Message(nil), session.Messages...)
	sink := &recordingSink{}
	session.compactions = sink

	if _, compacted, err := session.Compact(nil); err != nil || compacted {
		t.Fatalf("Compact() = %v, %v; want a no-op", compacted, err)
	}
	if !sameMessages(session.Messages, before) {
		t.Fatal("normal-size unbudgeted transcript changed")
	}
	if len(sink.events) != 0 {
		t.Fatalf("sink events = %d, want 0", len(sink.events))
	}
}

func TestUnbudgetedSessionFailsClosedWhenProtectedStateExceedsCeiling(t *testing.T) {
	originalCeiling := unbudgetedTranscriptCeilingTokens
	unbudgetedTranscriptCeilingTokens = 300
	t.Cleanup(func() { unbudgetedTranscriptCeilingTokens = originalCeiling })

	session := &Session{}
	session.Pin(Message{Role: "system", Content: strings.Repeat("p", 160*tokensPerChar)})
	session.Append(Message{Role: "assistant", Content: strings.Repeat("r", 160*tokensPerChar)})
	before := append([]Message(nil), session.Messages...)

	_, compacted, err := session.Compact(nil)
	if !errors.Is(err, ErrCompactionCannotFit) {
		t.Fatalf("Compact() error = %v, want ErrCompactionCannotFit", err)
	}
	if compacted {
		t.Fatal("Compact() reported success for protected state above the ceiling")
	}
	if !sameMessages(session.Messages, before) {
		t.Fatal("transcript changed after failed compaction")
	}
}

func TestUnbudgetedEnforceTranscriptGrowthBoundsMidTurnGrowth(t *testing.T) {
	originalCeiling := unbudgetedTranscriptCeilingTokens
	unbudgetedTranscriptCeilingTokens = 800
	t.Cleanup(func() { unbudgetedTranscriptCeilingTokens = originalCeiling })

	session := &Session{}
	session.Pin(Message{Role: "system", Content: "goal"})
	appendTurns(session, 6)
	session.Append(Message{Role: "assistant", Content: "calling tool"})
	// Mid-turn growth: one large tool result crosses the ceiling while the
	// step boundary has not run yet, and the protected current turn still
	// fits after compaction.
	session.Append(Message{Role: "tool", Content: strings.Repeat("x", 100*tokensPerChar)})
	sink := &recordingSink{}
	session.compactions = sink
	if err := session.EnforceTranscriptGrowth(nil); err != nil {
		t.Fatalf("EnforceTranscriptGrowth() = %v, want compaction to fit", err)
	}
	if len(sink.events) != 1 {
		t.Fatalf("compaction events = %d, want the mid-turn compaction", len(sink.events))
	}
	// A second call on a declared-budget session is untouched.
	declared := &Session{budget: ContextBudget{State: StateHealthy, EffectiveLimit: 100, CompactPoint: 80}}
	declared.Append(Message{Role: "tool", Content: strings.Repeat("y", 1000*tokensPerChar)})
	before := append([]Message(nil), declared.Messages...)
	if err := declared.EnforceTranscriptGrowth(nil); err != nil {
		t.Fatalf("declared session EnforceTranscriptGrowth() = %v, want no-op", err)
	}
	if !sameMessages(declared.Messages, before) {
		t.Fatal("declared-budget session changed mid-turn")
	}
}

func TestUnbudgetedEnforceTranscriptGrowthFailsClosedWhenTurnAloneExceedsCeiling(t *testing.T) {
	originalCeiling := unbudgetedTranscriptCeilingTokens
	unbudgetedTranscriptCeilingTokens = 200
	t.Cleanup(func() { unbudgetedTranscriptCeilingTokens = originalCeiling })

	session := &Session{}
	session.Append(Message{Role: "assistant", Content: "requesting"})
	session.Append(Message{Role: "tool", Content: strings.Repeat("z", 300*tokensPerChar)})
	if err := session.EnforceTranscriptGrowth(nil); !errors.Is(err, ErrCompactionCannotFit) {
		t.Fatalf("EnforceTranscriptGrowth() = %v, want ErrCompactionCannotFit", err)
	}
}

func TestUnbudgetedCompactionAccountsToolDeclarations(t *testing.T) {
	originalCeiling := unbudgetedTranscriptCeilingTokens
	unbudgetedTranscriptCeilingTokens = 500
	t.Cleanup(func() { unbudgetedTranscriptCeilingTokens = originalCeiling })

	session := &Session{}
	session.Pin(Message{Role: "system", Content: "goal"})
	session.Append(Message{Role: "user", Content: strings.Repeat("u", 460*tokensPerChar)})
	session.Append(Message{Role: "assistant", Content: "latest"})
	transcriptTokens := 0
	for _, message := range session.Messages {
		transcriptTokens += estimateMessageTokens(message)
	}
	tools := []ToolDef{{Name: "tool", Description: strings.Repeat("d", 100)}}
	toolTokens := estimateToolTokens(tools)
	if transcriptTokens >= unbudgetedTranscriptCeilingTokens || transcriptTokens+toolTokens < unbudgetedTranscriptCeilingTokens {
		t.Fatalf("invalid fixture: transcript %d + tools %d against ceiling %d", transcriptTokens, toolTokens, unbudgetedTranscriptCeilingTokens)
	}

	if _, compacted, err := session.Compact(tools); err != nil || !compacted {
		t.Fatalf("Compact(tools) = %v, %v; want tool declarations to trigger compaction", compacted, err)
	}
}
