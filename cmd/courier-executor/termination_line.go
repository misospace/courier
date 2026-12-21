package main

import (
	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/executor"
	"io"
	"os"
)

// emitTermination writes the legacy COURIER_TERMINATION line to stdout (and to
// cfg.TerminationFile when set). The whole line is bounded by the Kubernetes
// pod termination-message budget: when the marshalled payload would push the
// line past executor.MaxTerminationLineBytes, the compact telemetry summary
// is shrunk — subagent entries dropped lowest-runtime first, then the summary
// key itself — then optional rebase-refusal detail is dropped, so phase,
// result, exit_code, outcome and reason always survive.
func emitTermination(stdout io.Writer, cfg config, result termination) {
	line := fitTerminationLine(result)
	if line == "" {
		// A marshal failure leaves no handoff line; write nothing rather than
		// an empty handoff that would truncate the termination file.
		return
	}
	_, _ = io.WriteString(stdout, line)
	if cfg.TerminationFile == "" {
		return
	}
	// The file is an optional local handoff for an operator or sidecar. It is
	// never used for credentials and is replaced atomically enough for a single
	// writer in the ephemeral workspace.
	_ = os.WriteFile(cfg.TerminationFile, []byte(line), 0o600)
}

// fitTerminationLine renders the handoff line, shrinking the telemetry summary
// until the line fits the termination-message budget, then dropping optional
// rebase-refusal detail, and — only once those cannot give more ground —
// delegating the reason and escalation-brief fit to the shared
// executor.FitTerminationLine so the two COURIER_TERMINATION producers (here
// and courier-control) cannot drift on the wire prefix, the budget, or the
// truncation marker (#210). The summary always gives ground first, then the
// refusal's optional detail; then the reason, and then the escalation brief's
// model text (#930), each only as much as needed to fit and kept non-empty
// where the contract requires it. phase/result/exit_code/outcome and the
// refusal's typed kind are never touched. It may shrink result.Summary,
// result.RebaseRefusal, and the escalation brief in place: a caller must not
// reuse the passed pointers expecting the untouched payload.
func fitTerminationLine(result termination) string {
	line := marshalTerminationLine(result)
	for len(line) > executor.MaxTerminationLineBytes && result.Summary != nil {
		if len(result.Summary.Subagents) > 0 {
			// Subagents are ordered highest-runtime first, so the final entry
			// is the lowest-runtime; drop it and re-measure.
			result.Summary.Subagents = result.Summary.Subagents[:len(result.Summary.Subagents)-1]
		} else {
			// The scalar summary fields alone are tiny; with an empty subagent
			// list the summary earns no place in the budget.
			result.Summary = nil
		}
		line = marshalTerminationLine(result)
	}
	// The per-field refusal bounds alone can still overflow the serialized
	// line (20 files × 200 chars plus the explanation exceed the budget), so
	// drop optional refusal detail — largest evidence first, each re-measured —
	// before the reason gives ground. The typed kind always survives: dropping
	// it would degrade the structured refusal to an ordinary blocked report.
	for len(line) > executor.MaxTerminationLineBytes && result.RebaseRefusal != nil {
		if !dropRebaseRefusalDetail(result.RebaseRefusal) {
			break
		}
		line = marshalTerminationLine(result)
	}
	// Last resort: the summary and the optional refusal detail are gone yet the
	// line still overruns the budget. An escape-heavy reason marshals to far
	// more bytes than its raw length (each <, > or & becomes a six-byte \uXXXX
	// escape), so the raw-byte truncation in terminate cannot see the overrun.
	// The shared FitTerminationLine cuts the reason, then the escalation
	// brief's model text, until the line fits; the reason always stays
	// non-empty.
	return executor.FitTerminationLine(&result)
}

// dropRebaseRefusalDetail removes one optional refusal detail: the explanation
// first, then the conflicting-file entries lowest-index last, then the base
// ref, then the expected remote head. It returns false once only the typed
// kind remains, which the budget fit never drops.
func dropRebaseRefusalDetail(refusal *courierv1alpha1.RebaseRefusalEvidence) bool {
	switch {
	case refusal.Explanation != "":
		refusal.Explanation = ""
	case len(refusal.ConflictingFiles) > 0:
		refusal.ConflictingFiles = refusal.ConflictingFiles[:len(refusal.ConflictingFiles)-1]
	case refusal.BaseRef != "":
		refusal.BaseRef = ""
	case refusal.ExpectedRemoteHead != "":
		refusal.ExpectedRemoteHead = ""
	default:
		return false
	}
	return true
}

// marshalTerminationLine renders the handoff line for a fixed termination.
// It is a thin alias for the shared executor.MarshalTerminationLine, kept
// so the executor's own summary-shrink loop and any future local helper
// stay self-explanatory.
func marshalTerminationLine(result termination) string {
	return executor.MarshalTerminationLine(result)
}
