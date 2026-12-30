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
