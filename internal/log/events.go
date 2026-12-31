// Package log emits Courier's structured run events: one JSON object per
// line on stdout, sized for Loki/VictoriaLogs-style ingestion. A deployment's
// normal log collection stack is the transport; this package owns only the
// line format, the run-scoped metadata, the debug gate, and redaction before
// anything is written.
//
// Every line is a self-contained JSON object with these stable fields:
//
//	time    string  RFC3339 UTC timestamp of the event
//	event   string  dotted event type (see the Event* constants)
//	run_id  string  CoderRun name; required on every event
//	lane    string  LaneProfile name the run used, when applicable
//	run_uid string  CoderRun UID, when applicable
//	repo    string  target repository, "owner/name"
//	ref     int     issue number (resolve-issue) or PR number (fix-pr)
//	mode    string  resolve-issue | fix-pr
//	brief   string  brief/subtask identifier, when applicable
//	role    string  model role (coordinator, coder, reviewer), when applicable
//	model   string  model binding, when applicable
//	status  string  outcome: ok, error, needs-human, or a phase name
//	detail  object  verbose diagnostic payload, included at debug level or when the event marks itself Verbose
//
// lane and run_uid carry the identity a gateway's own usage and spend logs
// correlate against: the name is not durable across a recreated CoderRun and
// the UID is (#960).
//
// Fixed fields are always safe to emit; detail is gated on the emitter's
// level, an event may opt in via its Verbose flag, and it is redacted
// before serialization in both modes. The event classes
// the future harness owns (model.call, tool.call, tool.result, brief.start,
// brief.complete) are declared here as constants so richer emitters can
// adopt the same contract without changing this package; the current
// disposable runtime instruments only the lifecycle boundaries Courier
// itself observes (run.start, workspace.ready, executor.start, run.exit,
// phase.transition). Event emission is best-effort: callers log failures
// without failing the work that produced the event.
package log

import (
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"time"
)

// Event types. Dotted lowercase so Loki/VictoriaLogs field filters read
// naturally: {event="run.exit"}.
const (
	// EventRunStart reports that a coordinator run began.
	EventRunStart = "run.start"
	// EventRunExit reports the coordinator's terminal result.
	EventRunExit = "run.exit"
	// EventWorkspaceReady reports a prepared or adopted git workspace.
	EventWorkspaceReady = "workspace.ready"
	// EventWorkspaceBootstrap reports the bounded workspace
	// development-bootstrap contract execution (#414): its status
	// (applied/skipped/failed), per-command elapsed times and exit codes,
	// the environment-delta key COUNT — never values — and the validated
	// mise diagnostics (executable path, version, data directory).
	EventWorkspaceBootstrap = "workspace.bootstrap"
	// EventExecutorStart reports an executor process invocation.
	EventExecutorStart = "executor.start"
	// EventExecutorContinuation reports a recoverable executor exit that
	// resumed the same session with a short state message. It also marks a
	// crash resume; the detail carries a kind distinguishing the two.
	EventExecutorContinuation = "executor.continuation"
	// EventModelCall reports one model request the native harness sent
	// (#738) — a capability-gate completion probe or a session turn attempt,
	// retries included, plus the request a transport's usage-field seam sent
	// and the provider rejected before the retry — carrying the attempt
	// number, the usage the provider reported when it did (an explicit
	// absence when it did not), and the harness's estimated prompt size. The
	// event is Verbose so the counts reach the log store at info level on
	// every run, not only on debug runs.
	EventModelCall = "model.call"
	// EventToolCall reports one tool invocation (future harness).
	EventToolCall = "tool.call"
	// EventToolResult reports one tool result (future harness).
	EventToolResult = "tool.result"
	// EventBriefStart reports the start of one delegation brief.
	EventBriefStart = "brief.start"
	// EventBriefComplete reports one completed delegation brief.
	EventBriefComplete = "brief.complete"
	// EventPhaseTransition reports a CoderRun lifecycle phase change.
	EventPhaseTransition = "phase.transition"
	// EventCapabilityStatus reports a bounded preflight of configured MCP
	// capability availability observed before the coordinator goal runs.
	EventCapabilityStatus = "capability.status"
	// EventOutcomeDeclared reports that a valid coordinator outcome
	// declaration classified the run's ending (#169). The declared kind rides
	// in the detail.
	EventOutcomeDeclared = "outcome.declared"
	// EventOutcomeComment reports the best-effort issue/PR comment a terminal
	// outcome posts (#169). A failed comment is an error event, never a run
	// failure.
	EventOutcomeComment = "outcome.comment"
	// EventLinkageReadFailed reports a forge read failure during the legacy
	// executor's authoritative-linkage check (#248). The check is fail-closed:
	// a transient forge outage cannot quietly become a Verifying success, so
	// the run either retries the read inside the captured session's bounded
	// continuation budget or escalates to NeedsHuman. The event is verbose so
	// the reason rides every non-debug run.
	EventLinkageReadFailed = "linkage.read.failed"
	// EventRunSummary reports the compact per-run telemetry tallied from the
	// coordinator's OpenCode event stream (#172), emitted next to the terminal
	// handoff. Its detail is always included (Verbose) so the summary reaches
	// the log store on every finished run, not only on debug runs.
	EventRunSummary = "run.summary"
	// EventModelTelemetry reports the run's per-run model-telemetry summary
	// (#738): the request counts by class and by role/model cell, the split
	// between requests whose provider reported usage and those whose did
	// not, the token sums the provider reported, the peaks, and the
	// compaction account, emitted next to the terminal handoff. The event is
	// Verbose so the summary reaches the log store at info level on every
	// finished run, not only on debug runs, like run.summary.
	EventModelTelemetry = "model.telemetry"
	// EventEvidenceCapture reports the best-effort failure-evidence capture
	// taken at a gated moment (#198). It carries trigger, totals, and outcome
	// only — never paths or content (#198).
	EventEvidenceCapture = "evidence.capture"
	// EventSessionCompacted reports one step-boundary compaction of a
	// role-bound model session (#243), carrying before/after token counts and
	// both the net savings and the gross digest size in the detail. It is
	// observability, never status, and lets operators see compaction in run
	// telemetry instead of inferring it from gateway failover.
	EventSessionCompacted = "session.compacted"
	// EventSessionBudgetExhausted reports the single trip of a run's
	// declared coordination budget (#901): the exhausted axis (tool_calls
	// or wall_clock) with the observed count and the declared limit, in the
	// role whose boundary tripped it. Like session.compacted it is
	// observability, never status, and lets operators see the budget bind
	// in run telemetry instead of inferring it from the terminal result.
	// The detail is Verbose so the counts reach the log store at info
	// level, matching session.compacted.
	EventSessionBudgetExhausted = "session.budget_exhausted"
	// EventSessionBudgetWarning reports one axis of a run's declared
	// coordination budget reaching its warning share (#901): the axis, the
	// observed count, and the declared limit, in the role whose boundary
	// crossed it. It fires at most once per axis and never after that
	// axis's trip, so the line means "this run is approaching its
	// ceiling." Like the trip event it is observability, never status. The
	// detail is Verbose, matching session.budget_exhausted.
	EventSessionBudgetWarning = "session.budget_warning"
	// EventRunBudget reports one finished run's coordination-budget
	// consumption (#901): tool calls reserved against the declared
	// ceiling, elapsed seconds against the declared wall clock, and
	// whether (and on which axis) the budget tripped. Emitted once next to
	// model.telemetry on runs whose lane declared a budget, so operators
	// see how close a run came to its ceiling without reading the terminal
	// result. Observability, never status; the detail is Verbose.
	EventRunBudget = "run.budget"
	// EventRunRetry reports one explicit operator-authorized retry-request
	// transition on a terminal CoderRun (#97/#606): the request ID and the
	// settled reason ride in the detail, and the status field carries the state
	// (Requested, Requeued, Moot, Refused). The event is always Verbose so the
	// audit trail reaches the log store on every finished request, not only on
	// debug runs.
	EventRunRetry = "run.retry"
	// EventSkillsLoaded reports the run's loaded pinned skill view (#659):
	// each visible skill's name, origin, content digest, file count, and
	// bounded description, plus the names a pinned bundle shadowed. Skill
	// identities are inspectable in run telemetry; instruction bodies are
	// not logged.
	EventSkillsLoaded = "skills.loaded"
	// EventRebaseModelAssist reports the model-assisted conflict-resolution
	// turns one rebase attempt ran (#732): the model that served them, the
	// turn count, the files they resolved, and the token spend. It is the
	// task/session evidence that the configured model actually executed on
	// the task — distinct from run.start's configured model field, which
	// names a binding, never an invocation. It is Verbose so the evidence
	// reaches the log store on every run that ran the assist.
	EventRebaseModelAssist = "rebase.model.assist"
	// EventRebasePreflight reports the mechanical replay a fix-pr run ran
	// before its session because the forge reported the pull request
	// conflicting with its live base (#887): the engine's verdict, the
	// published head when the replay landed, and the files a semantic
	// conflict stopped on. A clean or unverified merge state emits no event:
	// no replay was attempted. A conflicting request whose head neither the
	// admission pin nor the forge answer names carries detail status
	// "skipped" and the reason: the replay needs a head to lease to, so it
	// is declined and the ordinary path continues without publishing. A
	// replay the engine declines at its publication boundary — the pinned
	// request was retargeted, closed, or unreadable while the bounded checks
	// ran — carries detail status "not-authorized" and stops the run without
	// publishing. A conflict whose file is over the model prompt bound
	// carries detail status "full-context" and the reason (#1095): the file
	// was never sent truncated, so the conflict needs the full-context
	// coordinator and the run continues on the ordinary path.
	EventRebasePreflight = "rebase.preflight"
	// EventRunSurface reports the run's model-surface provenance (#730):
	// the schema version, the digest, and the canonical encoding that
	// produced it — the input identities (role bindings, section and tool
	// identities, pinned skill pairs, context and criteria identities),
	// carried as names and digests only. Prompt bodies, skill instruction
	// bodies, model output, workspace contents, and secret material are
	// never part of the encoding. The event is Verbose so the identities
	// reach the log store at info level on every finished run that computed
	// them, like run.summary.
	EventRunSurface = "run.surface"
	// EventCompletionAdvisory reports one evaluation of the advisory
	// independent completion check (#935): the configured mode, the trigger
	// outcome (the deterministic decline reason when the judge was not
	// asked), the judge's verdict when it gave one, what the harness did
	// with it (continued, observed, degraded, or skipped), a bounded
	// reason, the request's elapsed milliseconds, and the usage the
	// provider reported when it did. The judge's reason is model-authored
	// text and rides only here, bounded and redacted — never as an
	// instruction, a status claim, or a completion assertion. The event is
	// Verbose so the evaluations reach the log store at info level on
	// every run that configured the check, like session.budget_exhausted.
	EventCompletionAdvisory = "run.completion_advisory"
)

// Status values for the status field.
const (
	StatusOK         = "ok"
	StatusError      = "error"
	StatusNeedsHuman = "needs-human"
)

// ErrMissingRunID is returned when an event is emitted without run identity.
// Every event line must carry run_id, or a log store cannot filter to a run.
var ErrMissingRunID = errors.New("log: event requires a run_id")

// Level controls verbose event detail. It never weakens redaction.
type Level int

const (
	// LevelInfo emits lifecycle and state events without detail payloads.
	LevelInfo Level = iota
	// LevelDebug additionally includes each event's detail object.
	LevelDebug
)

// String returns the canonical level name used in COURIER_LOG_LEVEL.
func (l Level) String() string {
	switch l {
	case LevelDebug:
		return "debug"
	default:
		return "info"
	}
}

// ParseLevel maps a COURIER_LOG_LEVEL value to a Level. Unrecognized or
// empty values fall back to LevelInfo, so an unspecified run stays quiet.
func ParseLevel(value string) Level {
	if strings.EqualFold(strings.TrimSpace(value), "debug") {
		return LevelDebug
	}
	return LevelInfo
}

// Event is one structured run event. RunID is required; the remaining
// identity fields are filled from the run when the caller has them. Detail
// is verbose diagnostic data, included when the event marks itself Verbose
// (per-run debug) or the emitter runs at LevelDebug, and redacted in every
// case.
type Event struct {
	Type   string
	RunID  string
	Lane   string
	RunUID string
	Repo   string
	Ref    int
	Mode   string
	Brief  string
	Role   string
	Model  string
	Status string
	// Verbose marks event detail as belonging to a debug run. Because the
	// flag rides on the event, one process-wide emitter can serve runs of
	// mixed verbosity without a global switch: each caller decides per run.
	Verbose bool
	Detail  map[string]any
}

// eventLine is the serialized shape of an event. Field order is the wire
// contract; omitempty keeps optional fields out of lines that have no use
// for them.
type eventLine struct {
	Time   string          `json:"time"`
	Event  string          `json:"event"`
	RunID  string          `json:"run_id"`
	Lane   string          `json:"lane,omitempty"`
	RunUID string          `json:"run_uid,omitempty"`
	Repo   string          `json:"repo,omitempty"`
	Ref    int             `json:"ref,omitempty"`
	Mode   string          `json:"mode,omitempty"`
	Brief  string          `json:"brief,omitempty"`
	Role   string          `json:"role,omitempty"`
	Model  string          `json:"model,omitempty"`
	Status string          `json:"status,omitempty"`
	Detail json.RawMessage `json:"detail,omitempty"`
}

// Emitter writes structured run events as one JSON line per event. It is
// safe for concurrent use; lines are written atomically so a log stack never
// observes a partial event. The zero-value writer discards events.
type Emitter struct {
	w        io.Writer
	level    Level
	redactor *Redactor
	now      func() time.Time

	mu sync.Mutex
}

// NewEmitter constructs an emitter writing JSON lines to w at the given
// level. A nil w discards events. The emitter owns its Redactor; callers
// register the deployment's secret values on it via Redactor.
func NewEmitter(w io.Writer, level Level) *Emitter {
	if w == nil {
		w = io.Discard
	}
	return &Emitter{
		w:        w,
		level:    level,
		redactor: NewRedactor(),
		now:      time.Now,
	}
}

// Redactor returns the emitter's redactor. Register every secret value the
// process holds before emitting events that could carry it.
func (e *Emitter) Redactor() *Redactor {
	if e == nil {
		return NewRedactor()
	}
	return e.redactor
}

// Level returns the emitter's verbosity level.
func (e *Emitter) Level() Level {
	if e == nil {
		return LevelInfo
	}
	return e.level
}

// Emit serializes one event and writes it as a single JSON line. Events
// without RunID are rejected (ErrMissingRunID) rather than emitted: a line
// without run identity is unfilterable noise. Detail is included only at
// LevelDebug. Every string field passes through the redactor before
// serialization, and the finished line is redacted once more as defense in
// depth. A nil emitter discards events, so optional wiring needs no guard.
func (e *Emitter) Emit(event Event) error {
	if e == nil || e.w == nil {
		return nil
	}
	if strings.TrimSpace(event.RunID) == "" {
		return ErrMissingRunID
	}
	line := eventLine{
		Time:   e.now().UTC().Format(time.RFC3339),
		Event:  e.redactor.Redact(event.Type),
		RunID:  e.redactor.Redact(event.RunID),
		Lane:   e.redactor.Redact(event.Lane),
		RunUID: e.redactor.Redact(event.RunUID),
		Repo:   e.redactor.Redact(event.Repo),
		Ref:    event.Ref,
		Mode:   e.redactor.Redact(event.Mode),
		Brief:  e.redactor.Redact(event.Brief),
		Role:   e.redactor.Redact(event.Role),
		Model:  e.redactor.Redact(event.Model),
		Status: e.redactor.Redact(event.Status),
	}
	if event.Detail != nil && (event.Verbose || e.level == LevelDebug) {
		// Serialize the detail as JSON, redact the JSON text, and keep the
		// result raw: redaction therefore also covers detail keys, and the
		// caller's map is never mutated.
		if raw, err := json.Marshal(event.Detail); err == nil {
			line.Detail = json.RawMessage(e.redactor.Redact(string(raw)))
		}
	}
	payload, err := json.Marshal(line)
	if err != nil {
		return err
	}
	payload = []byte(e.redactor.Redact(string(payload)))

	e.mu.Lock()
	defer e.mu.Unlock()
	_, err = e.w.Write(append(payload, '\n'))
	return err
}
