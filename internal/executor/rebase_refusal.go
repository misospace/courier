package executor

import (
	"fmt"
	"strings"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	courierlog "github.com/misospace/courier/internal/log"
	"github.com/misospace/courier/internal/rebase"
)

// BuildRebaseRefusal builds the bounded, redacted refusal evidence a
// semantic-conflict ending carries. Non-conforming file entries are dropped,
// never rewritten; oversized text is cut on a rune boundary within the
// receiver's UTF-16 length bound. It returns nil when the engine recorded no
// conflict.
func BuildRebaseRefusal(outcome rebase.Result, red *courierlog.Redactor) *courierv1alpha1.RebaseRefusalEvidence {
	if outcome.Conflict == nil {
		return nil
	}
	return &courierv1alpha1.RebaseRefusalEvidence{
		Kind:               "nonmechanical_conflict",
		ConflictingFiles:   BoundRefusalFiles(outcome.Conflict.Files),
		Explanation:        BoundRefusalText(strings.TrimSpace(red.Redact(outcome.Conflict.Reason)), 1000),
		BaseRef:            BoundRefusalText(strings.TrimSpace(outcome.Conflict.Base), 200),
		ExpectedRemoteHead: BoundRefusalText(strings.TrimSpace(outcome.LeaseHead), 100),
	}
}

// RebaseRefusalNote renders the human-readable pull-request note for one
// semantic conflict. Every field is already bounded and redacted.
// oversizedInput carries the engine's typed verdict, not a prose inference:
// the reason may contain arbitrary model output, so routing must not sniff it.
func RebaseRefusalNote(runID string, refusal *courierv1alpha1.RebaseRefusalEvidence, oversizedInput bool) string {
	closing := "The pull request branch was left untouched; the recorded evidence does not identify a concrete decision."
	if oversizedInput {
		closing = "The pull request branch was left untouched. The conflicted input was too large for a bounded resolution attempt, so the conflict needs full-context repair. This run started no worker."
	}
	if refusal != nil && refusal.Kind == "nonmechanical_conflict" && len(refusal.ConflictingFiles) > 0 && !oversizedInput {
		closing = "The pull request branch was left untouched; a human decision is required."
	}
	var b strings.Builder
	fmt.Fprintf(&b, "**Courier could not rebase this pull request mechanically** (run %s)\n\n", runID)
	if refusal == nil {
		b.WriteString(closing)
		return b.String()
	}
	if refusal.BaseRef != "" {
		fmt.Fprintf(&b, "- Base: `%s`\n", refusal.BaseRef)
	}
	if len(refusal.ConflictingFiles) > 0 {
		files := make([]string, len(refusal.ConflictingFiles))
		for i, file := range refusal.ConflictingFiles {
			files[i] = "`" + file + "`"
		}
		fmt.Fprintf(&b, "- Conflicting files: %s\n", strings.Join(files, ", "))
	}
	if refusal.ExpectedRemoteHead != "" {
		fmt.Fprintf(&b, "- Expected head: `%s`\n", refusal.ExpectedRemoteHead)
	}
	if refusal.Explanation != "" {
		fmt.Fprintf(&b, "- Reason: %s\n", refusal.Explanation)
	}
	b.WriteString("\n" + closing)
	return b.String()
}

// BoundRefusalFiles keeps the Dispatch-conforming file entries: trimmed,
// non-empty, no control characters, at most 200 UTF-16 code units — the
// receiver measures string length in UTF-16 units — capped at 20.
func BoundRefusalFiles(files []string) []string {
	bounded := make([]string, 0, len(files))
	for _, file := range files {
		file = strings.TrimSpace(file)
		if file == "" || utf16Len(file) > 200 || hasRefusalControlChar(file) {
			continue
		}
		bounded = append(bounded, file)
		if len(bounded) == 20 {
			break
		}
	}
	return bounded
}

// BoundRefusalText cuts text to at most max UTF-16 code units on a rune
// boundary: Dispatch's parser measures with JavaScript string length, which
// counts UTF-16 code units, so a Go rune count can exceed the receiver's
// bound and 400 the report.
func BoundRefusalText(text string, max int) string {
	if utf16Len(text) <= max {
		return text
	}
	units := 0
	for i, r := range text {
		width := 1
		if r >= 0x10000 {
			width = 2
		}
		if units+width > max {
			return text[:i]
		}
		units += width
	}
	return text
}

// utf16Len counts text's UTF-16 code units — the length JavaScript's .length
// reports for the string.
func utf16Len(text string) int {
	units := 0
	for _, r := range text {
		if r >= 0x10000 {
			units += 2
		} else {
			units++
		}
	}
	return units
}

// hasRefusalControlChar reports whether text carries a C0 control character
// or DEL, which Dispatch rejects in a conflicting-file entry.
func hasRefusalControlChar(text string) bool {
	for _, r := range text {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}
