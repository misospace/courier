package readapi

import (
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/precondition"
)

// softStopDisarmedObservation reports whether the SoftStopObserved condition
// names id as a request its incarnation never acknowledged: the disarm
// observation a relaunch leaves behind when it voids the request.
func softStopDisarmedObservation(run *courierv1alpha1.CoderRun, id string) bool {
	cond := apimeta.FindStatusCondition(run.Status.Conditions, courierv1alpha1.ConditionSoftStopObserved)
	return cond != nil && cond.Message == courierv1alpha1.SoftStopDisarmMessage(id)
}

// DefaultStaleWindow is the recency window a Freshness/Availability staleness
// judgment uses when Options.StaleWindow is unset.
const DefaultStaleWindow = 15 * time.Minute

// DefaultPageSize is the page size a list projection uses when none is given.
const DefaultPageSize = 50

// MaxTimelineEntries bounds a run detail's event timeline; newest entries win.
const MaxTimelineEntries = 32

// Timeline labels are the closed vocabulary emitted by ProjectRunTimeline.
const (
	TimelineCreated           = "created"
	TimelineAdmitted          = "admitted"
	TimelineStarted           = "started"
	TimelinePhase             = "phase"
	TimelineHeartbeat         = "heartbeat"
	TimelineCIParked          = "ci-parked"
	TimelineFinished          = "finished"
	TimelineCoordinatorExited = "coordinator-exited"
	TimelineResultRecorded    = "result-recorded"
	TimelineRetentionMarked   = "retention-marked"
	TimelineCondition         = "condition"
)

// Options carries the pure-projection inputs that are not cluster objects.
// Now is the observation instant (injected, never read from the wall clock);
// StaleWindow bounds Fresh/Stale judgments. The retention windows are the
// phase TTLs the reaper applies: the wiring passes the controller's own
// configured values, and a zero falls back to the defaults mirrored from
// internal/controller/reap.go, which are those flags' own defaults.
// ExternalCapacity projects the manager's live external-provider posture for
// one capacity identity (#981): the wiring closes over the extcap Registry,
// and a nil function (or a nil result for an identity) means no check is
// configured, so the lane projects as unrestricted.
type Options struct {
	Now                 time.Time
	StaleWindow         time.Duration
	DoneRetention       time.Duration
	FailedRetention     time.Duration
	NeedsHumanRetention time.Duration
	ExternalCapacity    func(capacityID string) *ExternalCapacityHealth
}

// Retention defaults mirrored from internal/controller/reap.go, which remains
// the authority; the wiring supplies the configured values so a deployment that
// overrides a flag never sees a projected expiry it cannot act on.
const (
	DefaultDoneRetention       = 5 * time.Minute
	DefaultFailedRetention     = 168 * time.Hour
	DefaultNeedsHumanRetention = 168 * time.Hour
)

func (o Options) now() time.Time {
	if o.Now.IsZero() {
		return time.Now()
	}
	return o.Now
}

func (o Options) window() time.Duration {
	if o.StaleWindow > 0 {
		return o.StaleWindow
	}
	return DefaultStaleWindow
}

// retentionWindowFor returns the retention window the reaper measures from the
// marker for this phase, and whether the phase has one at all. Review-parked
// terminal phases are exempt from reaping, so they have no window to state.
func (o Options) retentionWindowFor(phase courierv1alpha1.Phase) (time.Duration, bool) {
	switch phase {
	case courierv1alpha1.PhaseDone, courierv1alpha1.PhaseAlreadyDone:
		return positiveOrDefault(o.DoneRetention, DefaultDoneRetention), true
	case courierv1alpha1.PhaseFailed:
		return positiveOrDefault(o.FailedRetention, DefaultFailedRetention), true
	case courierv1alpha1.PhaseNeedsHuman:
		return positiveOrDefault(o.NeedsHumanRetention, DefaultNeedsHumanRetention), true
	}
	return 0, false
}

func positiveOrDefault(configured, fallback time.Duration) time.Duration {
	if configured > 0 {
		return configured
	}
	return fallback
}

// boundTruncate bounds s to max runes (DefaultTextBound when max <= 0),
// stripping control characters so hostile text cannot smuggle control
// sequences into a JSON surface. A truncated string ends with an ellipsis
// inside the bound.
func boundTruncate(s string, max int) string {
	if max <= 0 {
		max = DefaultTextBound
	}
	cleaned := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, s)
	runes := []rune(cleaned)
	if len(runes) <= max {
		return cleaned
	}
	keep := max - 1
	if keep < 0 {
		keep = 0
	}
	return string(runes[:keep]) + "…"
}

// bound is boundTruncate at the shared default bound.
func bound(s string) string { return boundTruncate(s, DefaultTextBound) }

// conditionAllowlist is the closed set of condition types this read model
// projects. Reasons are never projected: they are free text written along
// reconcile paths and can carry source-controlled or token-shaped content.
var conditionAllowlist = map[string]bool{
	courierv1alpha1.ConditionLifecycleReported:         true,
	courierv1alpha1.ConditionSoftStopObserved:          true,
	courierv1alpha1.ConditionCapacityRecovery:          true,
	courierv1alpha1.ConditionPullRequestClosedUnmerged: true,
	courierv1alpha1.ConditionCIRepairInapplicable:      true,
	courierv1alpha1.ConditionRetryRequest:              true,
}

// availabilityDiagnosticCategories are the terminal diagnostic categories
// that mark a source as unavailable (provider or forge read could not
// complete).
var availabilityDiagnosticCategories = map[courierv1alpha1.TerminalDiagnosticCategory]bool{
	courierv1alpha1.TerminalDiagnosticCategoryProviderUnavailable: true,
	courierv1alpha1.TerminalDiagnosticCategoryForgeUnavailable:    true,
}

// workspaceSafetySafeStates mirrors the operator's own capacity-recovery gate
// (safeCapacityWorkspace in internal/controller): only "empty" and "pushed"
// count as safe, and that gate fails closed on anything else. The read model
// derives its unsafe flag from this safe set rather than enumerating unsafe
// states, so an evidence state the vocabulary does not yet know can never read
// as safe here before the gate has accepted it.
var workspaceSafetySafeStates = map[string]bool{
	"empty":  true,
	"pushed": true,
}

// freshnessFor maps an optional observation time onto the freshness enum.
func freshnessFor(t *metav1.Time, opts Options) Freshness {
	if t == nil || t.Time.IsZero() {
		return FreshnessUnknown
	}
	if t.Time.After(opts.now().Add(-opts.window())) {
		return FreshnessFresh
	}
	return FreshnessStale
}

// lastActivity returns the most recent activity instant carried on a run:
// heartbeat, terminal diagnostic, finish, phase entry, or creation, whichever
// is latest. Nil when the run carries none (no creation timestamp).
func lastActivity(run *courierv1alpha1.CoderRun) *metav1.Time {
	var newest *metav1.Time
	consider := func(t *metav1.Time) {
		if t == nil || t.Time.IsZero() {
			return
		}
		if newest == nil || t.Time.After(newest.Time) {
			newest = t
		}
	}
	if run == nil {
		return nil
	}
	if run.Status.Heartbeat != nil {
		consider(&run.Status.Heartbeat.At)
	}
	if run.Status.TerminalDiagnostic != nil {
		consider(run.Status.TerminalDiagnostic.ObservedAt)
	}
	consider(run.Status.FinishedAt)
	consider(run.Status.PhaseEnteredAt)
	consider(&run.CreationTimestamp)
	return newest
}

// phaseAgeEvidence returns the basis naming the durable stamp a phase age
// measures from, and the age it yields. The projected value, the basis that
// names its clock, and the list filter that compares against it all read this
// one rule. ok is false when the run carries neither a phase-entry stamp nor a
// creation timestamp; a stamp in the future clamps to zero rather than
// reporting a negative age.
func phaseAgeEvidence(run *courierv1alpha1.CoderRun, opts Options) (string, time.Duration, bool) {
	at, basis := run.Status.PhaseEnteredAt, PhaseAgeBasisPhaseEnteredAt
	if at == nil || at.Time.IsZero() {
		at, basis = &run.CreationTimestamp, PhaseAgeBasisCreationTimestamp
	}
	if at == nil || at.Time.IsZero() {
		return "", 0, false
	}
	age := opts.now().Sub(at.Time)
	if age < 0 {
		age = 0
	}
	return basis, age, true
}

// phaseAge returns how long the run has been in its current phase, falling
// back to the creation timestamp when PhaseEnteredAt is unset.
func phaseAge(run *courierv1alpha1.CoderRun, opts Options) time.Duration {
	_, age, _ := phaseAgeEvidence(run, opts)
	return age
}

func secondsOf(d time.Duration) *int64 {
	s := int64(d / time.Second)
	return &s
}

// secondsOfAge projects a pending run's phase age for a health surface,
// omitting it when the run carries neither clock, so absence reads as absence
// on every surface rather than as a literal zero age.
func secondsOfAge(run *courierv1alpha1.CoderRun, opts Options) *int64 {
	_, age, ok := phaseAgeEvidence(run, opts)
	if !ok {
		return nil
	}
	return secondsOf(age)
}

// parsePRNumber extracts a pull-request number from Status.PR, which carries
// "number or URL". Nil when nothing parseable is present, so absence is
// explicit rather than a silent zero.
func parsePRNumber(pr string) *int {
	pr = strings.TrimSpace(pr)
	if pr == "" {
		return nil
	}
	if n, err := strconv.Atoi(pr); err == nil && n > 0 {
		return &n
	}
	if idx := strings.LastIndexByte(pr, '/'); idx >= 0 {
		if n, err := strconv.Atoi(strings.TrimSpace(pr[idx+1:])); err == nil && n > 0 {
			return &n
		}
	}
	return nil
}

// reapMarkerOrder is the fixed scan order of the retention markers, used so
// historical enumeration stays deterministic. The names mirror
// internal/controller/reap.go exactly; this package only reads them, the
// controller remains their sole writer.
var reapMarkerOrder = []string{
	AnnotationDoneAt,
	AnnotationAlreadyDoneAt,
	AnnotationFailedAt,
	AnnotationNeedsHumanAt,
}

// ReapMarkerForPhase names the retention marker the reaper measures from for
// this phase, mirroring internal/controller/reap.go and coderun_controller.go's
// terminal dispatch (exported so internal/controller can pin the mapping): Done reads done-at, AlreadyDone already-done-at, Failed
// failed-at, NeedsHuman needs-human-at. No other phase is reaped, so it has no
// marker to read. A run that transitioned between terminal phases can carry an
// earlier outcome's marker; the reaper reads only the current phase's, so a
// single scan across markers must not pick the clock up from another phase.
func ReapMarkerForPhase(phase courierv1alpha1.Phase) string {
	switch phase {
	case courierv1alpha1.PhaseDone:
		return AnnotationDoneAt
	case courierv1alpha1.PhaseAlreadyDone:
		return AnnotationAlreadyDoneAt
	case courierv1alpha1.PhaseFailed:
		return AnnotationFailedAt
	case courierv1alpha1.PhaseNeedsHuman:
		return AnnotationNeedsHumanAt
	}
	return ""
}

// CurrentReapMarker reports the marker the reaper reads for this run's phase and
// its parsed stamp, using the controller's exact parse semantics (exported so
// internal/controller can pin the semantics)
// (internal/controller/reap.go's reapMarker): the named annotation parsed as
// untrimmed RFC3339. Absent or malformed means false with no stamp — the
// controller starts a fresh window from either, never an immediate delete. The
// bool distinguishes "valid clock" from "no clock the reaper will honor" so the
// reap block never reads another phase's or a hand-edited marker as this run's
// retention expiry.
func CurrentReapMarker(run *courierv1alpha1.CoderRun) (string, *metav1.Time, bool) {
	marker := ReapMarkerForPhase(run.Status.Phase)
	if marker == "" {
		return "", nil, false
	}
	raw, ok := run.Annotations[marker]
	if !ok {
		return marker, nil, false
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return marker, nil, false
	}
	at := metav1.NewTime(t)
	return marker, &at, true
}

// recordedReapMarkers enumerates every retention marker the run carries with a
// valid untrimmed RFC3339 stamp, in the fixed scan order, for the historical
// timeline. Unlike currentReapMarker this spans phases: an earlier outcome's
// marker is a real recorded fact even when it no longer drives the clock.
// Malformed values carry no trustworthy instant and are omitted; the reap block
// names that case instead.
func recordedReapMarkers(run *courierv1alpha1.CoderRun) []struct {
	Annotation string
	At         *metav1.Time
} {
	var out []struct {
		Annotation string
		At         *metav1.Time
	}
	for _, key := range reapMarkerOrder {
		raw, ok := run.Annotations[key]
		if !ok {
			continue
		}
		t, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			continue
		}
		at := metav1.NewTime(t)
		out = append(out, struct {
			Annotation string
			At         *metav1.Time
		}{Annotation: key, At: &at})
	}
	return out
}

// retentionReasonFor names the retention outcome a marker implies, for ReapHealth.
func retentionReasonFor(marker string) string {
	switch marker {
	case AnnotationDoneAt, AnnotationAlreadyDoneAt:
		return "resolved"
	case AnnotationFailedAt:
		return "failed"
	case AnnotationNeedsHumanAt:
		return "needs-human"
	default:
		return ""
	}
}

// ProjectRunTimeline derives a bounded, deterministic timeline from recorded
// status timestamps only. The observation instant plays no part: every entry
// is a stamped fact the operator or the run's coordinator recorded on this
// object, and each entry names where it was recorded (Source) and who records
// it (Authority). RunDetail.TimelineObservedAt carries the read side
// separately, so the two are never confused.
func ProjectRunTimeline(run *courierv1alpha1.CoderRun) ([]TimelineView, bool) {
	if run == nil {
		return nil, false
	}
	var entries []TimelineView
	add := func(at *metav1.Time, label, detail, source, authority string) {
		if at == nil || at.Time.IsZero() {
			return
		}
		entry := TimelineView{
			At:        at.DeepCopy(),
			Label:     label,
			Source:    source,
			Authority: authority,
		}
		if detail != "" {
			entry.Detail = bound(detail)
		}
		entries = append(entries, entry)
	}
	add(&run.CreationTimestamp, TimelineCreated, "", TimelineSourceCreationTimestamp, TimelineAuthorityAPIServer)
	add(run.Status.AdmittedAt, TimelineAdmitted, "", TimelineSourceAdmittedAt, TimelineAuthorityOperator)
	add(run.Status.StartedAt, TimelineStarted, "", TimelineSourceStartedAt, TimelineAuthorityOperator)
	if run.Status.Phase != "" {
		add(run.Status.PhaseEnteredAt, TimelinePhase, string(run.Status.Phase), TimelineSourcePhaseEnteredAt, TimelineAuthorityOperator)
	}
	if hb := run.Status.Heartbeat; hb != nil {
		add(&hb.At, TimelineHeartbeat, "", TimelineSourceHeartbeatAt, TimelineAuthorityCoordinator)
	}
	if park := run.Status.CIPark; park != nil {
		add(&park.ParkedAt, TimelineCIParked, "", TimelineSourceCIParkParkedAt, TimelineAuthorityOperator)
	}
	add(run.Status.FinishedAt, TimelineFinished, "", TimelineSourceFinishedAt, TimelineAuthorityOperator)
	if diag := run.Status.TerminalDiagnostic; diag != nil {
		add(diag.ObservedAt, TimelineCoordinatorExited, "", TimelineSourceDiagnosticAt, TimelineAuthorityOperator)
	}
	if result := run.Status.NativeResult; result != nil {
		add(&result.At, TimelineResultRecorded, "", TimelineSourceNativeResultAt, TimelineAuthorityCoordinator)
	}
	for _, marker := range recordedReapMarkers(run) {
		add(marker.At, TimelineRetentionMarked, retentionReasonFor(marker.Annotation), TimelineSourceRetention+"/"+marker.Annotation, TimelineAuthorityOperator)
	}
	for i := range run.Status.Conditions {
		cond := run.Status.Conditions[i]
		if conditionAllowlist[cond.Type] {
			add(&cond.LastTransitionTime, TimelineCondition, string(cond.Type)+"="+string(cond.Status),
				TimelineSourceCondition+"["+cond.Type+"]", TimelineAuthorityOperator)
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		if !entries[i].At.Equal(entries[j].At) {
			return entries[i].At.Before(entries[j].At)
		}
		if entries[i].Label != entries[j].Label {
			return entries[i].Label < entries[j].Label
		}
		return entries[i].Detail < entries[j].Detail
	})
	truncated := len(entries) > MaxTimelineEntries
	if truncated {
		entries = append([]TimelineView(nil), entries[len(entries)-MaxTimelineEntries:]...)
	}
	if len(entries) == 0 {
		return nil, truncated
	}
	return entries, truncated
}

// markerPresent reports whether the run carries the named retention annotation
// at all, however unreadable, so the reap block can distinguish "no marker yet"
// from "a marker the controller's parse refuses".
func markerPresent(run *courierv1alpha1.CoderRun, marker string) bool {
	if marker == "" {
		return false
	}
	_, ok := run.Annotations[marker]
	return ok
}

// reapHolds derives why a run cannot be reaped yet from this object alone,
// mirroring the controller's gates (internal/controller/reap.go,
// internal/controller/capacity_recovery.go and coderun_controller.go's terminal
// dispatch). Only single-object facts are used: the per-repository audit floor
// compares other runs and is never derivable here, and whether the floor governs
// this run's phase is stated separately on ReapHealth. The ownership hold is
// reported only under the phase exemption it belongs to: the controller's
// Failed, NeedsHuman, Done, and AlreadyDone reap paths never consult workspace
// evidence, so an eligible-phase run must not inherit one.
func reapHolds(run *courierv1alpha1.CoderRun, marker string, markerAt *metav1.Time, markerValid bool, opts Options) []string {
	if !phaseIsReapEligible(run.Status.Phase) {
		holds := []string{"phase is not reap-eligible"}
		// A capacity-exhaustion run is the case where the phase exemption has a
		// reason behind it the operator needs: the object is retained because the
		// operator still owns the attempt's partial work. Only BlockedExternal
		// runs reach here, matching the controller, which settles ownership
		// before releasing capacity and never routes such a run to the reaper.
		if hold := capacityOwnershipHold(run); hold != "" {
			holds = append(holds, hold)
		}
		return holds
	}
	var holds []string
	switch {
	case !markerValid && markerPresent(run, marker):
		// The annotation exists but the controller's parse refuses it, which
		// starts a fresh window rather than measuring from the stamped time.
		holds = append(holds, "retention marker unreadable; the reaper will restart its window")
	case !markerValid:
		holds = append(holds, "no retention marker yet")
	default:
		if window, ok := opts.retentionWindowFor(run.Status.Phase); ok && markerAt != nil {
			// The window is the phase TTL the reaper measures from the marker it
			// actually reads. Until it passes, the reaper only requeues.
			if opts.now().Before(markerAt.Time.Add(window)) {
				holds = append(holds, "retention window still open")
			}
		}
	}
	// The report-settlement gate mirrors the controller's terminal dispatch
	// (internal/controller/coderun_controller.go): Failed, NeedsHuman, and
	// AlreadyDone runs are held until the LifecycleReported condition settles,
	// but a Done run is reaped through resolveCompleted, which gates on the
	// done-at marker and the source resolve instead, so an unsettled report
	// must not read as a Done-run hold.
	if phaseOwesLifecycleReport(run.Status.Phase) && !LifecycleReportSettled(run) {
		holds = append(holds, "source report not settled")
	}
	if run.Status.CISettlement != nil {
		holds = append(holds, "ci settlement outstanding")
	}
	if run.Status.CIParkRelease != nil {
		holds = append(holds, "ci park release outstanding")
	}
	if req := run.Status.RetryRequest; req != nil && req.State == courierv1alpha1.RetryRequestStateRequested {
		holds = append(holds, "retry request outstanding")
	}
	return holds
}

// capacityOwnershipHold mirrors the operator's capacity-recovery ownership gate
// (internal/controller/capacity_recovery.go). A capacity-exhaustion run sits in
// BlockedExternal, which the reaper never collects, and what keeps it there is
// the fenced settlement: the operator refuses to release ownership while the
// attempt's partial work is not proven safely held remotely. UnsafeWork is the
// controller's own stopping reason for exactly that, and workspace evidence the
// controller's gate would not accept says the same thing here. When the run
// also carries the durable workspace-loss record the hold is sharpened: the
// workspace is no longer reachable at all, not merely unproven. The record
// alone is enough to sharpen the hold: the controller writes it only when the
// workspace-safety evidence does not prove the work safe, and the first
// observation is final, so its presence is positive evidence the gate would
// not accept — even before the UnsafeWork condition is written, because the
// lifecycle-report gate can hold the reconcile that would write it. A
// settlement that has merely not run yet, with no unsafe evidence and no
// record, is reported as unsettled rather than as unsafe, and Settled and
// Stale release the hold — the attempt settled, or a newer attempt owns the
// work — leaving only the phase exemption, since a BlockedExternal run is
// never reaped and never consumes an audit-floor slot. The reason vocabulary
// mirrors the controller's; this package only reads it.
func capacityOwnershipHold(run *courierv1alpha1.CoderRun) string {
	if !IsCapacityExhaustionRun(run) {
		return ""
	}
	for i := range run.Status.Conditions {
		cond := run.Status.Conditions[i]
		if cond.Type != courierv1alpha1.ConditionCapacityRecovery {
			continue
		}
		switch cond.Reason {
		case CapacityRecoveryUnsafeWork:
			return unsafeWorkspaceHold(run)
		case CapacityRecoveryUnsupported:
			return "capacity recovery is unsupported: an operator must settle this attempt"
		case CapacityRecoveryStale:
			return ""
		case CapacityRecoverySettled:
			if cond.Status == metav1.ConditionTrue {
				return ""
			}
		}
		break
	}
	if run.Status.WorkspaceLoss != nil || (run.Status.WorkspaceSafety != nil && !capacityWorkspaceProvenSafe(run)) {
		return unsafeWorkspaceHold(run)
	}
	return "capacity recovery has not settled this attempt"
}

// unsafeWorkspaceHold names the ownership hold for workspace evidence the
// safety gate would not accept. The durable workspace-loss record sharpens it:
// the workspace that could have held the partial work is no longer accessible,
// so the edits it carried with it are gone (#1175). Only the unsafe holds read
// the record; Settled, Stale, and Unsupported keep their own wording.
func unsafeWorkspaceHold(run *courierv1alpha1.CoderRun) string {
	if run.Status.WorkspaceLoss != nil {
		return "workspace is no longer accessible: edits not pushed to the remote are lost; ownership is held until an operator settles or restarts the attempt"
	}
	return "unsafe workspace evidence holds ownership of partial work"
}

// capacityWorkspaceProvenSafe mirrors safeCapacityWorkspace in
// internal/controller/capacity_recovery.go exactly: "empty" proves nothing was
// left behind, "pushed" only proves safety when the recorded remote head and
// branch match the run's own, and anything else — including a state this
// vocabulary does not yet know — fails closed.
func capacityWorkspaceProvenSafe(run *courierv1alpha1.CoderRun) bool {
	evidence := run.Status.WorkspaceSafety
	if evidence == nil {
		return false
	}
	switch evidence.State {
	case "empty":
		return true
	case "pushed":
		// Production evidence names the private integration branch, not the
		// remote work branch; either naming is safe once head and remote
		// head agree.
		return evidence.RemoteHead != "" && evidence.Head != "" && evidence.RemoteHead == evidence.Head &&
			run.Status.Branch != "" && (evidence.Branch == run.Status.Branch || evidence.Branch == "integration")
	}
	return false
}

// retentionExpiry returns the instant the phase's retention window stops
// holding the run, measured from the marker the reaper reads. Nil when no valid
// marker has been stamped, because the window only starts at the first eligible
// observation. The row's attempt block and the detail's reap block share this
// helper so they can never state two different expiries.
func retentionExpiryFor(window time.Duration, markerAt *metav1.Time) *metav1.Time {
	if markerAt == nil || markerAt.Time.IsZero() {
		return nil
	}
	expires := metav1.NewTime(markerAt.Time.Add(window))
	return &expires
}

// projectAttempt classifies a row as the live attempt or a retained record from
// durable controller state alone: the phase's terminality, whether the reaper
// manages that phase, and the same holds the detail projection's reap block
// reads. The object's age plays no part, and no TTL is inferred.
func projectAttempt(run *courierv1alpha1.CoderRun, opts Options) AttemptState {
	marker, markerAt, markerValid := CurrentReapMarker(run)
	state := AttemptState{}
	if window, ok := opts.retentionWindowFor(run.Status.Phase); ok {
		state.ExpiresAt = retentionExpiryFor(window, markerAt)
	}
	switch {
	case run.Status.Phase != "" && !ValidPhase(run.Status.Phase):
		state.Class = AttemptUnknown
		state.Basis = []string{"phase is outside the projected phase enum: whether the attempt is terminal cannot be stated"}
	case !phaseIsTerminal(run.Status.Phase):
		state.Class = AttemptCurrent
		state.Basis = []string{currentAttemptBasis(run.Status.Phase)}
	case !phaseIsReapEligible(run.Status.Phase):
		// The same sentences the detail reap block states: the phase exemption,
		// plus the capacity-ownership hold when the operator still owns this
		// attempt's partial work.
		state.Class = AttemptParked
		state.Basis = reapHolds(run, marker, markerAt, markerValid, opts)
	default:
		holds := reapHolds(run, marker, markerAt, markerValid, opts)
		if len(holds) == 0 {
			state.Class = AttemptReapable
			state.Basis = []string{"the reaper manages this phase and no retention hold is recorded"}
			break
		}
		state.Class = AttemptRetained
		state.Basis = holds
	}
	return boundBasis(state)
}

// currentAttemptBasis names the controller-owned gate a non-terminal run sits in.
func currentAttemptBasis(phase courierv1alpha1.Phase) string {
	switch {
	case phase == "":
		return "the run has no phase yet and holds a discovery reservation"
	case phaseConsumesCapacity(phase):
		return "phase " + string(phase) + " holds an execution-capacity slot"
	case phaseReservesDiscovery(phase):
		return "phase " + string(phase) + " holds a discovery reservation"
	default:
		return "phase " + string(phase) + " is not terminal: execution ended and the operator still owns verification"
	}
}

// boundBasis bounds every basis sentence and caps the block, so a class
// explanation cannot grow a list row without bound.
func boundBasis(state AttemptState) AttemptState {
	const maxBasisEntries = 6
	bounded := make([]string, 0, len(state.Basis))
	for _, basis := range state.Basis {
		if len(bounded) == maxBasisEntries {
			break
		}
		bounded = append(bounded, bound(basis))
	}
	state.Basis = bounded
	return state
}

// projectWorkIdentity projects the repository and work-item reference. Only
// identities matching the strict owner/name shape cross; a field the boundary
// refuses is absent and named in Withheld, while a field that does not apply to
// the run (a contribute run's ref, a same-repository run's workRepo) is simply
// absent.
func projectWorkIdentity(run *courierv1alpha1.CoderRun) WorkIdentity {
	work := WorkIdentity{}
	if safe := SafeRepoIdentity(run.Spec.Repo); safe != "" {
		work.Repo = safe
	} else {
		work.Withheld = append(work.Withheld, "repo")
	}
	for _, candidate := range []struct {
		field string
		value string
		set   func(string)
	}{
		{"workRepo", run.Spec.WorkRepo, func(v string) { work.WorkRepo = v }},
		{"headRepo", run.Status.HeadRepo, func(v string) { work.HeadRepo = v }},
	} {
		if candidate.value == "" || candidate.value == work.Repo {
			continue
		}
		if safe := SafeRepoIdentity(candidate.value); safe != "" {
			candidate.set(safe)
		} else {
			work.Withheld = append(work.Withheld, candidate.field)
		}
	}
	if ValidMode(run.Spec.Mode) {
		work.Mode = string(run.Spec.Mode)
	} else {
		work.Withheld = append(work.Withheld, "mode")
	}
	if run.Spec.Ref > 0 {
		ref := run.Spec.Ref
		work.Ref = &ref
	}
	return work
}

// projectHeartbeat states the coordinator heartbeat's presence and recency.
func projectHeartbeat(run *courierv1alpha1.CoderRun, opts Options) HeartbeatHealth {
	if hb := run.Status.Heartbeat; hb != nil {
		at := hb.At.DeepCopy()
		return HeartbeatHealth{HasHeartbeat: true, LastHeartbeatAt: at, Freshness: freshnessFor(at, opts)}
	}
	return HeartbeatHealth{HasHeartbeat: false, Freshness: FreshnessUnknown}
}

// projectCoordinatorPresence derives coordinator presence from this object's
// phase and heartbeat. It is never a pod read: the run list projects no pods.
// A fresh heartbeat cannot attest a live pod because a relaunch retains it
// while the replacement pod is withheld, so pod-bearing phases stay Unknown
// for a fresh heartbeat. A stale heartbeat still reads Stale because that is
// heartbeat freshness only. Verifying and terminal phases read Empty because
// execution ended. Missing or zero timestamp evidence stays Unknown.
func projectCoordinatorPresence(run *courierv1alpha1.CoderRun, heartbeat HeartbeatHealth) CoordinatorPresence {
	presence := CoordinatorPresence{
		Started:      run.Status.StartedAt != nil && !run.Status.StartedAt.Time.IsZero(),
		Availability: AvailabilityUnknown,
	}
	switch {
	case phaseConsumesCapacity(run.Status.Phase):
		switch heartbeat.Freshness {
		case FreshnessFresh:
			presence.Availability = AvailabilityUnknown
		case FreshnessStale:
			presence.Availability = AvailabilityStale
		}
	case phaseIsTerminal(run.Status.Phase), run.Status.Phase == courierv1alpha1.PhaseVerifying:
		presence.Availability = AvailabilityEmpty
	}
	return presence
}

// projectPublication projects publication and verification evidence.
func projectPublication(run *courierv1alpha1.CoderRun) PublicationHealth {
	return PublicationHealth{
		LastCommit:                bound(run.Status.LastCommit),
		HasCheckFingerprint:       run.Status.CheckFingerprint != "",
		HasFailedCheckFingerprint: run.Status.FailedCheckFingerprint != "",
		DeclaredNoChange:          run.Status.DeclaredNoChange,
	}
}

// projectRetry projects the explicit-retry record's state and stamps. The
// request's free-text reason and source-owned attempt id never cross.
func projectRetry(run *courierv1alpha1.CoderRun) *RetryState {
	req := run.Status.RetryRequest
	if req == nil {
		return nil
	}
	state := string(req.State)
	if !validRetryState(req.State) {
		state = "Unknown"
	}
	view := RetryState{State: state}
	if !req.RequestedAt.Time.IsZero() {
		view.RequestedAt = req.RequestedAt.DeepCopy()
	}
	view.SettledAt = req.SettledAt.DeepCopy()
	return &view
}

// projectDiagnosticSummary projects the compact terminal cause. The free-form
// reason and every pod, image, node, and container identity stay behind.
func projectDiagnosticSummary(run *courierv1alpha1.CoderRun, opts Options) *TerminalDiagnosticSummary {
	diag := run.Status.TerminalDiagnostic
	if diag == nil {
		return nil
	}
	return &TerminalDiagnosticSummary{
		Category:   projectedDiagnosticCategory(diag.Category),
		Outcome:    bound(diag.Outcome),
		ExitCode:   diag.ExitCode,
		ObservedAt: diag.ObservedAt.DeepCopy(),
		Freshness:  freshnessFor(diag.ObservedAt, opts),
		Notice:     projectNoticeDelivery(diag.Notice),
	}
}

// projectNoticeDelivery projects the bounded human-attention notice-delivery
// receipt (#942): only the closed state and the bounded identifiers, never any
// notice text. A nil receipt projects to nil so absence is never read as a
// delivered notice.
func projectNoticeDelivery(in *courierv1alpha1.NoticeDelivery) *NoticeDeliveryView {
	if in == nil {
		return nil
	}
	return &NoticeDeliveryView{
		State:     string(in.State),
		NoticeID:  bound(in.NoticeID),
		CommentID: bound(in.CommentID),
	}
}

// ProjectRunSummary projects one run's list-row view.
func ProjectRunSummary(run *courierv1alpha1.CoderRun, opts Options) RunSummary {
	if run == nil {
		return RunSummary{
			ActivityFreshness: FreshnessUnknown,
			Heartbeat:         HeartbeatHealth{Freshness: FreshnessUnknown},
			CoordinatorState:  CoordinatorPresence{Availability: AvailabilityUnknown},
			Attempt:           AttemptState{Class: AttemptUnknown, Basis: []string{"no run object was projected"}},
		}
	}
	summary := RunSummary{
		Name:           run.Name,
		Namespace:      run.Namespace,
		Phase:          string(run.Status.Phase),
		Terminal:       phaseIsTerminal(run.Status.Phase),
		CreatedAt:      run.CreationTimestamp.DeepCopy(),
		PhaseEnteredAt: run.Status.PhaseEnteredAt.DeepCopy(),
		Source:         bound(run.Spec.Source),
		Lane:           bound(run.Spec.Lane),
		PRNumber:       parsePRNumber(run.Status.PR),
		Branch:         bound(run.Status.Branch),
		HeadSHA:        bound(run.Status.HeadSHA),
		Restarts:       run.Status.Restarts,
	}
	if summary.CreatedAt != nil && !summary.CreatedAt.Time.IsZero() {
		age := opts.now().Sub(summary.CreatedAt.Time)
		if age < 0 {
			age = 0
		}
		summary.AgeSeconds = secondsOf(age)
	}
	if activity := lastActivity(run); activity != nil {
		summary.ObservedAt = activity.DeepCopy()
	}
	summary.ActivityFreshness = freshnessFor(summary.ObservedAt, opts)
	if basis, age, ok := phaseAgeEvidence(run, opts); ok {
		summary.PhaseAgeSeconds = secondsOf(age)
		summary.PhaseAgeBasis = basis
	}
	summary.Work = projectWorkIdentity(run)
	summary.Attempt = projectAttempt(run, opts)
	summary.Heartbeat = projectHeartbeat(run, opts)
	summary.CoordinatorState = projectCoordinatorPresence(run, summary.Heartbeat)
	summary.Publication = projectPublication(run)
	summary.CIParked = run.Status.CIPark != nil
	summary.Retry = projectRetry(run)
	summary.Diagnostic = projectDiagnosticSummary(run, opts)
	return summary
}

// projectSourceAttempt derives the run's source-attempt posture from the
// durable retry record, the repair park and budget, and the lifecycle report
// gate. The record's identity fields are source receipts: presence, state,
// timestamps, and the closed refusal reason are everything a reader needs, and
// no raw identity crosses this surface; only the opaque lineage digest does,
// in ActionLineage.
func projectSourceAttempt(run *courierv1alpha1.CoderRun) SourceAttemptHealth {
	health := SourceAttemptHealth{
		Posture:          SourceAttemptPostureNone,
		ReportSettlement: SourceAttemptReportNotDue,
	}
	if run == nil {
		return health
	}
	if req := run.Status.RetryRequest; req != nil {
		health.HasRetryRequest = true
		health.Posture = SourceAttemptPostureFor(req.State)
		if !req.RequestedAt.Time.IsZero() {
			health.RequestedAt = req.RequestedAt.DeepCopy()
		}
		health.SettledAt = req.SettledAt.DeepCopy()
		health.RefusalReason = RetryRefusalFor(req.Reason)
	}
	if park := run.Status.CIPark; park != nil {
		consumed := int64(park.Attempts)
		health.RepairAttemptsConsumed = &consumed
	}
	if repair := run.Status.CIRepair; repair != nil {
		budget := int64(repair.MaxAttempts)
		health.RepairBudgetMaxAttempts = &budget
	}
	switch {
	case LifecycleReportSettled(run):
		health.ReportSettlement = SourceAttemptReportSettled
	case phaseOwesLifecycleReport(run.Status.Phase):
		health.ReportSettlement = SourceAttemptReportOutstanding
	}
	return health
}

// projectActionLineage projects the opaque lineage of the request each guarded
// action is currently bound to. The identity is the request the run records
// now — the live annotation value when it carries one, else the newer of
// the last request ID the action API accepted and the last observed request
// ID retained across a withdrawal, else the durable record's ID — and only
// its digest crosses this surface: the raw request ID and its receipt
// never do. The main digests also bind the occurrence via the higher write
// sequence among the last-accepted and retained memories when either names
// the resolved ID, so re-accepting the same ID — or restoring it after a
// later observation of another ID — yields a different lineage; the by-ID
// digests are ID-only, for the console's double-submit exception.
func projectActionLineage(run *courierv1alpha1.CoderRun) ActionLineage {
	retryID, retryGeneration := retryRequestIdentity(run)
	softStopID, softStopGeneration := softStopRequestIdentity(run)
	return ActionLineage{
		Retry:        precondition.LineageWithGeneration(precondition.ActionRetry, retryID, retryGeneration),
		SoftStop:     precondition.LineageWithGeneration(precondition.ActionSoftStop, softStopID, softStopGeneration),
		RetryByID:    precondition.Lineage(precondition.ActionRetry, retryID),
		SoftStopByID: precondition.Lineage(precondition.ActionSoftStop, softStopID),
	}
}

// requestGeneration binds a resolved identity to its occurrence: the higher
// write sequence among the last-accepted and retained memories, when either
// names the resolved ID. A later observation of a different ID advances the
// generation, so restoring an earlier ID does not resurrect its original
// lineage. The action API computes the same pair.
func requestGeneration(raw, retainedID, retainedSeq, resolvedID string) string {
	acceptedID, _, _, acceptedSeq, _ := precondition.DecodeAcceptedRequestSequence(raw)
	return precondition.OccurrenceGeneration(acceptedID, acceptedSeq, retainedID, retainedSeq, resolvedID)
}

// retryRequestIdentity names the request the run's retry is currently bound
// to: the annotation value when it carries one, else whichever of the last
// request ID the action API accepted (recorded at acceptance time, so it
// survives a withdrawal that lands before the controller observes the
// request) and the last observed request ID the controller retains across a
// withdrawal is newer, by write sequence when both carry one and by stamp
// otherwise, else the durable record's ID. The retained ID outranks the
// record, which is never cleared and may name an older request when a newer
// one was accepted but not yet recorded.
// An empty result means no retry has ever been requested for this run.
func retryRequestIdentity(run *courierv1alpha1.CoderRun) (string, string) {
	if run == nil {
		return "", ""
	}
	if id := run.Annotations[courierv1alpha1.RetryAnnotation]; id != "" {
		return id, requestGeneration(run.Annotations[courierv1alpha1.LastRetryRequestAnnotation], run.Status.LastRetryRequestID, run.Status.LastRetryRequestSequence, id)
	}
	accepted, acceptedAt, acceptedStamped, acceptedSeq, _ := precondition.DecodeAcceptedRequestSequence(run.Annotations[courierv1alpha1.LastRetryRequestAnnotation])
	retainedAt, retainedStamped := precondition.DecodeStamp(run.Status.LastRetryRequestAt)
	if id := precondition.NewerRequestIDSequenced(accepted, run.Status.LastRetryRequestID, acceptedSeq, run.Status.LastRetryRequestSequence, acceptedAt, retainedAt, acceptedStamped, retainedStamped); id != "" {
		return id, requestGeneration(run.Annotations[courierv1alpha1.LastRetryRequestAnnotation], run.Status.LastRetryRequestID, run.Status.LastRetryRequestSequence, id)
	}
	if rec := run.Status.RetryRequest; rec != nil {
		return rec.ID, requestGeneration(run.Annotations[courierv1alpha1.LastRetryRequestAnnotation], run.Status.LastRetryRequestID, run.Status.LastRetryRequestSequence, rec.ID)
	}
	return "", ""
}

// softStopRequestIdentity names the request the run's soft-stop is currently
// bound to: the annotation value when it carries one, else whichever of the
// last request ID the action API accepted (recorded at acceptance time, so
// it survives a withdrawal that lands before the controller observes the
// request) and the last observed request ID the controller retains across a
// withdrawal is newer, by write sequence when both carry one and by stamp
// otherwise, else the durable record's ID. The retained ID outranks the
// record, which may name an older request when a newer one was accepted but
// not yet stamped, so the lineage never reverts to an older request or the
// no-request digest.
func softStopRequestIdentity(run *courierv1alpha1.CoderRun) (string, string) {
	if run == nil {
		return "", ""
	}
	if id := run.Annotations[courierv1alpha1.SoftStopAnnotation]; id != "" {
		return id, requestGeneration(run.Annotations[courierv1alpha1.LastControlRequestAnnotation], run.Status.LastControlRequestID, run.Status.LastControlRequestSequence, id)
	}
	accepted, acceptedAt, acceptedStamped, acceptedSeq, _ := precondition.DecodeAcceptedRequestSequence(run.Annotations[courierv1alpha1.LastControlRequestAnnotation])
	retainedAt, retainedStamped := precondition.DecodeStamp(run.Status.LastControlRequestAt)
	if id := precondition.NewerRequestIDSequenced(accepted, run.Status.LastControlRequestID, acceptedSeq, run.Status.LastControlRequestSequence, acceptedAt, retainedAt, acceptedStamped, retainedStamped); id != "" {
		return id, requestGeneration(run.Annotations[courierv1alpha1.LastControlRequestAnnotation], run.Status.LastControlRequestID, run.Status.LastControlRequestSequence, id)
	}
	if rec := run.Status.ControlRequest; rec != nil {
		return rec.ID, requestGeneration(run.Annotations[courierv1alpha1.LastControlRequestAnnotation], run.Status.LastControlRequestID, run.Status.LastControlRequestSequence, rec.ID)
	}
	return "", ""
}

// ProjectRunDetail projects the single-run view. It is an allowlist: only the
// fields copied below are ever served, and every free-form string passes
// through boundTruncate.
func ProjectRunDetail(run *courierv1alpha1.CoderRun, opts Options) RunDetail {
	detail := RunDetail{
		RunSummary: ProjectRunSummary(run, opts),
		Incarnation: CoordinatorIncarnationHealth{
			State:           IncarnationUnknown,
			HistoryRecorded: false,
			Note:            IncarnationNoteNoHeartbeat,
		},
	}
	detail.Timeline, detail.TimelineTruncated = ProjectRunTimeline(run)
	// The projection's own observation instant, kept apart from every entry's
	// recorded stamp: it says when the read model read this object, not when
	// anything happened.
	if observed := metav1.NewTime(opts.now()); !observed.Time.IsZero() {
		detail.TimelineObservedAt = &observed
	}
	// Assigned before the nil guard so even a nil run carries the vocabulary's defaults.
	detail.SourceAttempt = projectSourceAttempt(run)
	// The lineage is always projected: a run with no request carries the
	// lineage of "no request yet", so a confirmation always has one to bind.
	detail.ActionLineage = projectActionLineage(run)
	if run == nil {
		return detail
	}

	// Started reads the row's own started evidence with the row's own guard, so
	// the two surfaces state one fact.
	detail.Incarnation.Started = run.Status.StartedAt != nil && !run.Status.StartedAt.Time.IsZero()
	detail.Incarnation.Restarts = run.Status.Restarts
	// A recorded heartbeat is retained across pod loss, so it is history of the
	// last-heartbeat incarnation, never a current-pod attestation.
	if run.Status.Heartbeat == nil {
		detail.Incarnation.Note = IncarnationNoteNoHeartbeat
	} else if phaseConsumesCapacity(run.Status.Phase) {
		detail.Incarnation.State = IncarnationHistorical
		detail.Incarnation.Note = IncarnationNoteHeartbeatHistorical
	} else if phaseIsTerminal(run.Status.Phase) || run.Status.Phase == courierv1alpha1.PhaseVerifying {
		detail.Incarnation.State = IncarnationHistorical
		detail.Incarnation.Note = IncarnationNoteExecutionEnded
	} else {
		// A launch-failure rollback keeps the heartbeat in Pending: the attempt
		// is deferred, not ended.
		detail.Incarnation.State = IncarnationHistorical
		detail.Incarnation.Note = IncarnationNoteAwaitingReadmission
	}

	if diag := run.Status.TerminalDiagnostic; diag != nil {
		redacted := &CoordinatorDiagnostic{
			Category:        string(diag.Category),
			ExitCode:        diag.ExitCode,
			Outcome:         bound(diag.Outcome),
			Reason:          bound(diag.Reason),
			ObservedAt:      diag.ObservedAt.DeepCopy(),
			Freshness:       freshnessFor(diag.ObservedAt, opts),
			ProviderResetAt: diag.ProviderResetAt.DeepCopy(),
			Notice:          projectNoticeDelivery(diag.Notice),
		}
		if diag.Container != nil {
			redacted.Container = &ContainerIdentity{
				Name:              bound(diag.Container.ContainerName),
				RestartCount:      diag.Container.RestartCount,
				TerminationReason: bound(diag.Container.TerminationReason),
			}
		}
		detail.Coordinator = redacted
		detail.TerminalReason = bound(diag.Reason)
	}

	if cp := run.Status.Checkpoint; cp != nil {
		detail.Checkpoint = CheckpointHealth{Present: true, BriefCount: len(cp.CompletedBriefs)}
	}

	if park := run.Status.CapacityPark; park != nil {
		health := &CapacityParkHealth{
			State:              bound(string(park.State)),
			ParkedAt:           park.ParkedAt.DeepCopy(),
			WaitReason:         bound(park.WaitReason),
			NextProbeAt:        park.NextProbeAt.DeepCopy(),
			CheckpointValid:    park.CheckpointValid,
			CheckpointDigest:   bound(park.CheckpointDigest),
			WorkState:          bound(park.WorkState),
			Branch:             bound(park.Branch),
			HeadSHA:            bound(park.HeadSHA),
			LastCommit:         bound(park.LastCommit),
			SourceOwnership:    bound(string(park.SourceOwnership)),
			SourceGeneration:   bound(park.SourceGeneration),
			OwnershipExpiresAt: park.OwnershipExpiresAt.DeepCopy(),
			WritersDrained:     park.WritersDrained,
			WakeAttempts:       park.WakeAttempts,
			MaxWakeAttempts:    park.MaxWakeAttempts,
			LastWakeReason:     bound(park.LastWakeReason),
			LastWakeAt:         park.LastWakeAt.DeepCopy(),
			RecoveryResult:     bound(park.RecoveryResult),
			LastRecoveryAt:     park.LastRecoveryAt.DeepCopy(),
			ResumeEligible:     park.ResumeEligible,
		}
		if !park.ParkedAt.IsZero() {
			if age := int64(opts.now().Sub(park.ParkedAt.Time) / time.Second); age > 0 {
				health.ParkedAgeSeconds = age
			}
		}
		detail.CapacityPark = health
	}

	if park := run.Status.CIPark; park != nil {
		detail.CIPark = &CIParkHealth{
			Head:        bound(park.Head),
			ParkedAt:    park.ParkedAt.DeepCopy(),
			Attempts:    park.Attempts,
			LastOutcome: bound(string(park.LastOutcome)),
		}
	}

	// The control projection mirrors the action API's response projection:
	// the surfaces never disagree about what is live, and the request ID —
	// a receipt — is never projected. The record projects only while the
	// soft-stop annotation still carries its id, so a superseding annotation
	// never shows the predecessor's state on the reload the console's
	// uncertain outcomes recommend. An annotation without a matching record
	// is pending — never absent — unless settled memory names it: an
	// acknowledgement makes it un-stampable (no live request), and a disarm
	// observation means a torn-down incarnation voided it (disarmed).
	if ann := run.Annotations[courierv1alpha1.SoftStopAnnotation]; ann != "" {
		rec := run.Status.ControlRequest
		switch {
		case rec != nil && rec.ID == ann:
			control := &ControlView{
				Acknowledged: run.Status.ControlRequestAck != nil && run.Status.ControlRequestAck.ID == rec.ID,
			}
			if !rec.RequestedAt.IsZero() {
				control.RequestedAt = rec.RequestedAt.DeepCopy()
			}
			detail.Control = control
		case run.Status.ControlRequestAck != nil && run.Status.ControlRequestAck.ID == ann:
			// Settled-value memory: this annotation can never stamp again.
		case softStopDisarmedObservation(run, ann):
			detail.Control = &ControlView{Disarmed: true}
		default:
			detail.Control = &ControlView{AwaitingProjection: true}
		}
	}

	detail.LifecycleReport = LifecycleReportHealth{
		HasActiveRetryToken: run.Status.LifecycleReportActiveRetryToken != "",
		HasLastRetryToken:   run.Status.LifecycleReportRetryToken != "",
	}
	for i := range run.Status.Conditions {
		cond := run.Status.Conditions[i]
		if cond.Type != courierv1alpha1.ConditionLifecycleReported {
			continue
		}
		detail.LifecycleReport.ConditionPresent = true
		detail.LifecycleReport.ConditionStatus = string(cond.Status)
		detail.LifecycleReport.ObservedAt = cond.LastTransitionTime.DeepCopy()
		break
	}

	detail.Admission = AdmissionHealth{
		AdmittedAt: run.Status.AdmittedAt.DeepCopy(),
	}
	if run.Status.AdmittedAt != nil && run.Status.Phase == courierv1alpha1.PhasePending {
		detail.Admission.Disagreement = true
		detail.Admission.Note = "admittedAt is stamped but phase is Pending: a released or wedged admission"
	}

	// The reap clock is the marker the reaper reads for this run's phase, parsed
	// with the controller's semantics — never the first marker present in any
	// order, which could measure the current phase from another outcome's stamp.
	marker, at, markerValid := CurrentReapMarker(run)
	detail.Reap = ReapHealth{
		MarkerAnnotation:       marker,
		MarkerAt:               at,
		Reason:                 retentionReasonFor(marker),
		EligibleByPhase:        phaseIsReapEligible(run.Status.Phase),
		Holds:                  reapHolds(run, marker, at, markerValid, opts),
		AuditFloorGovernsPhase: AuditFloorGovernsPhase(run.Status.Phase),
	}
	// The phase's retention window and the expiry the reaper reads off the
	// durable marker: the page can then say how long a retained run is still
	// held for, not only that it is held.
	if window, ok := opts.retentionWindowFor(run.Status.Phase); ok {
		detail.Reap.RetentionWindowSeconds = secondsOf(window)
		detail.Reap.RetentionExpiresAt = retentionExpiryFor(window, at)
	}

	if safety := run.Status.WorkspaceSafety; safety != nil {
		detail.WorkspaceSafety = &WorkspaceSafetyView{
			State:      bound(safety.State),
			Branch:     bound(safety.Branch),
			Head:       bound(safety.Head),
			RemoteHead: bound(safety.RemoteHead),
		}
	}

	if loss := run.Status.WorkspaceLoss; loss != nil {
		detail.WorkspaceLoss = &WorkspaceLossView{
			ObservedAt:             loss.ObservedAt.DeepCopy(),
			LastVerifiedRemoteHead: bound(loss.LastVerifiedRemoteHead),
		}
	}

	if nr := run.Status.NativeResult; nr != nil {
		detail.NativeResultKind = string(nr.Kind)
		detail.NativeResultAt = nr.At.DeepCopy()
	}

	if t := run.Status.Telemetry; t != nil {
		usage := &RunUsageView{ModelCalls: t.ModelCalls, SpendState: t.SpendState}
		if usage.SpendState == "" {
			// Telemetry predating gateway spend accounting: the projection
			// states the explicit unknown rather than repeating silence.
			usage.SpendState = courierv1alpha1.SpendStateUnknown
		}
		// Spend is the gateway's own accounting: it crosses only under a state
		// that says the sum covers priced requests, never as a stale value
		// beside another state.
		if t.SpendState == courierv1alpha1.SpendStateReported || t.SpendState == courierv1alpha1.SpendStatePartial {
			usage.SpendUSD = t.SpendUSD
		}
		if t.Tokens != nil {
			usage.Tokens = &TokenUsageView{
				Input:      t.Tokens.Input,
				Output:     t.Tokens.Output,
				Reasoning:  t.Tokens.Reasoning,
				CacheRead:  t.Tokens.CacheRead,
				CacheWrite: t.Tokens.CacheWrite,
				Total:      t.Tokens.Total,
			}
		}
		detail.Usage = usage
	}

	for i := range run.Status.Conditions {
		cond := run.Status.Conditions[i]
		if !conditionAllowlist[cond.Type] {
			continue
		}
		detail.Conditions = append(detail.Conditions, ConditionView{
			Type:       cond.Type,
			Status:     string(cond.Status),
			ObservedAt: cond.LastTransitionTime.DeepCopy(),
		})
	}

	return detail
}

// ProjectLaneHealth projects one lane's health from its LaneProfile (nil for a
// lane referenced by runs but not configured) and the namespace's runs. The
// cooldown check reads only the lane's own status; use ProjectLaneHealths for
// the cross-lane shared-capacity-group view.
func ProjectLaneHealth(name string, lane *courierv1alpha1.LaneProfile, runs []courierv1alpha1.CoderRun, opts Options) LaneHealth {
	return projectLane(name, lane, nil, runs, opts)
}

// ProjectLaneHealths projects every configured lane, honoring shared capacity
// groups: a cooldown on any lane profile with the same capacity identity
// blocks the lane (api.CapacityCooldownActive semantics). Lanes referenced by
// runs but with no LaneProfile are projected too, with an Unsupported
// availability, so the lane view never hides traffic it has runs for.
func ProjectLaneHealths(lanes []courierv1alpha1.LaneProfile, runs []courierv1alpha1.CoderRun, opts Options) []LaneHealth {
	configured := make(map[string]bool, len(lanes))
	healths := make([]LaneHealth, 0, len(lanes))
	for i := range lanes {
		configured[lanes[i].Name] = true
		healths = append(healths, projectLane(lanes[i].Name, &lanes[i], lanes, runs, opts))
	}
	referenced := map[string]bool{}
	for i := range runs {
		name := runs[i].Spec.Lane
		if name == "" || configured[name] || referenced[name] {
			continue
		}
		referenced[name] = true
		healths = append(healths, projectLane(name, nil, lanes, runs, opts))
	}
	sort.Slice(healths, func(i, j int) bool { return healths[i].Name < healths[j].Name })
	return healths
}

// derivedFromLane states how a lane's occupancy counts were derived, so a
// consumer never mistakes them for a live scheduler view. It mirrors the two
// operator gates exactly: admitted is the controller's execution-capacity
// gate (Claimed+Running), reserved is the source runner's discovery gate
// (empty phase, Pending, Claimed, Running). Reserved is a superset of
// admitted, so the two counts are never additive.
const derivedFromLane = "admitted = Claimed+Running (operator admission capacity); " +
	"reserved = empty-phase+Pending+Claimed+Running (source discovery reservation; a superset of admitted, so the two counts are not additive); " +
	"Verifying and terminal phases hold neither; occupied slots are never inferred from retained run count"

func projectLane(name string, lane *courierv1alpha1.LaneProfile, allLanes []courierv1alpha1.LaneProfile, runs []courierv1alpha1.CoderRun, opts Options) LaneHealth {
	health := LaneHealth{
		Availability: AvailabilityHealthy,
		Freshness:    FreshnessUnknown,
		DerivedFrom:  derivedFromLane,
	}
	var laneRuns []courierv1alpha1.CoderRun
	for i := range runs {
		if runs[i].Spec.Lane == name {
			laneRuns = append(laneRuns, runs[i])
		}
	}

	concurrency := 1
	if lane != nil {
		concurrency = lane.Spec.Concurrency
		if concurrency <= 0 {
			concurrency = 1
		}
		health.Name = lane.Name
		health.ConfiguredConcurrency = lane.Spec.Concurrency
		health.Suspended = lane.Suspended()
		if lane.Status.CapacityCooldown != nil {
			health.Cooldown = &CooldownHealth{
				CapacityID:      lane.Status.CapacityCooldown.CapacityID,
				Reason:          bound(lane.Status.CapacityCooldown.Reason),
				ExhaustionCount: lane.Status.CapacityCooldown.ExhaustionCount,
				NextEligibleAt:  lane.Status.CapacityCooldown.NextEligibleAt.DeepCopy(),
			}
		}
		if opts.ExternalCapacity != nil {
			health.ExternalCapacity = opts.ExternalCapacity(lane.CapacityIdentity())
		}
	}

	var oldestPending *courierv1alpha1.CoderRun
	wedged := false
	for i := range laneRuns {
		run := &laneRuns[i]
		if phaseConsumesCapacity(run.Status.Phase) {
			health.Admitted++
		}
		if phaseReservesDiscovery(run.Status.Phase) {
			health.Reserved++
			if run.Status.Phase == "" || run.Status.Phase == courierv1alpha1.PhasePending {
				if oldestPending == nil || phaseAge(run, opts) > phaseAge(oldestPending, opts) {
					oldestPending = run
				}
			}
		}
		// A wedge is an unadmitted discovery reservation that outlived the
		// staleness window: an empty-phase or Pending run no admission has
		// picked up. Claimed and Running runs reserve discovery too, but
		// they legitimately execute for hours, so age alone is not negative
		// evidence for them.
		if phaseAge(run, opts) > opts.window() && phaseReservesDiscovery(run.Status.Phase) && !phaseConsumesCapacity(run.Status.Phase) {
			wedged = true
		}
	}
	if oldestPending != nil {
		health.PendingOldestSeconds = secondsOfAge(oldestPending, opts)
	}
	health.Saturated = health.Admitted >= concurrency

	switch {
	case lane == nil:
		health.Name = name
		health.Availability = AvailabilityUnsupported
		health.Notes = append(health.Notes, "lane profile not found")
	case health.Suspended:
		health.Availability = AvailabilityBlocked
		health.Notes = append(health.Notes, "lane suspended by "+courierv1alpha1.SuspendAnnotation)
	default:
		if cooldown, active := courierv1alpha1.CapacityCooldownActive(lane, allLanes, opts.now()); active {
			health.Availability = AvailabilityBlocked
			health.Notes = append(health.Notes, "capacity cooldown active")
			if health.Cooldown == nil && cooldown != nil {
				health.Cooldown = &CooldownHealth{
					CapacityID:      cooldown.CapacityID,
					Reason:          bound(cooldown.Reason),
					ExhaustionCount: cooldown.ExhaustionCount,
					NextEligibleAt:  cooldown.NextEligibleAt.DeepCopy(),
				}
			}
		} else if ext := health.ExternalCapacity; ext != nil && ext.State != ExternalCapacityAvailable {
			// A configured identity's non-available posture holds admission
			// exactly as the gates do (#981): a confirmed threshold breach
			// reads Blocked, and unknown — never observed, failed, stale, or
			// invalid — reads Unavailable because the evidence to admit is
			// missing.
			if ext.State == ExternalCapacityBlocked {
				health.Availability = AvailabilityBlocked
			} else {
				health.Availability = AvailabilityUnavailable
			}
			health.Notes = append(health.Notes, "external capacity "+bound(ext.State)+" ("+bound(ext.Reason)+")")
		} else if wedged {
			health.Availability = AvailabilityStale
			health.Notes = append(health.Notes, "an unadmitted run has held a discovery reservation past the staleness window")
		} else if len(laneRuns) == 0 {
			health.Availability = AvailabilityEmpty
		}
	}
	return health
}

// ProjectSourceHealth projects one source adapter's health from its runs. The
// source is named by CoderRun.Spec.Source; a name with zero projected runs is
// Empty. The name is bounded like every other free-form projected string:
// spec.source carries no length bound of its own. The last-success and
// last-error outcomes are the latest recorded finish among the source's
// Done/AlreadyDone and Failed runs; runs parked in a waiting terminal phase
// are neither, and a run whose finish was never recorded stamps nothing.
func ProjectSourceHealth(name string, runs []courierv1alpha1.CoderRun, opts Options) SourceHealth {
	health := SourceHealth{
		Name:         bound(name),
		Availability: AvailabilityHealthy,
		Freshness:    FreshnessUnknown,
	}
	var oldestPending *courierv1alpha1.CoderRun
	staleRun := false
	var lastSuccess, lastError *metav1.Time
	considerFinish := func(dst **metav1.Time, at *metav1.Time) {
		if at == nil || at.Time.IsZero() {
			return
		}
		if *dst == nil || at.Time.After((*dst).Time) {
			*dst = at
		}
	}
	for i := range runs {
		run := &runs[i]
		if run.Spec.Source != name {
			continue
		}
		health.TotalRuns++
		if health.RunsByPhase == nil {
			health.RunsByPhase = map[string]int{}
		}
		health.RunsByPhase[string(run.Status.Phase)]++

		if activity := lastActivity(run); activity != nil {
			if health.ObservedAt == nil || activity.Time.After(health.ObservedAt.Time) {
				health.ObservedAt = activity.DeepCopy()
			}
		}

		switch run.Status.Phase {
		case courierv1alpha1.PhaseDone, courierv1alpha1.PhaseAlreadyDone:
			considerFinish(&lastSuccess, run.Status.FinishedAt)
		case courierv1alpha1.PhaseFailed:
			considerFinish(&lastError, run.Status.FinishedAt)
		}

		nonTerminal := !phaseIsTerminal(run.Status.Phase)
		if nonTerminal && run.Status.WorkspaceSafety != nil && !workspaceSafetySafeStates[run.Status.WorkspaceSafety.State] {
			health.Availability = AvailabilityBlocked
			health.Notes = append(health.Notes, "run "+run.Name+" holds unsafe workspace evidence")
		}
		if diag := run.Status.TerminalDiagnostic; diag != nil &&
			availabilityDiagnosticCategories[diag.Category] &&
			freshnessFor(diag.ObservedAt, opts) == FreshnessFresh {
			health.Availability = AvailabilityUnavailable
			health.Notes = append(health.Notes, "run "+run.Name+" recorded "+string(diag.Category))
		}
		if nonTerminal {
			if age := lastActivity(run); age == nil || opts.now().Sub(age.Time) > opts.window() {
				staleRun = true
			}
			if run.Status.Phase == "" || run.Status.Phase == courierv1alpha1.PhasePending {
				if oldestPending == nil || phaseAge(run, opts) > phaseAge(oldestPending, opts) {
					oldestPending = run
				}
			}
		}
	}

	if health.TotalRuns == 0 {
		health.Availability = AvailabilityEmpty
	} else {
		switch health.Availability {
		case AvailabilityBlocked, AvailabilityUnavailable:
			// Priority holds: safety and availability evidence outrank staleness.
		default:
			if staleRun {
				health.Availability = AvailabilityStale
				health.Notes = append(health.Notes, "a non-terminal run has had no activity past the staleness window")
			}
		}
	}
	if oldestPending != nil {
		health.OldestPendingSeconds = secondsOfAge(oldestPending, opts)
	}
	if lastSuccess != nil {
		health.LastSuccessAt = lastSuccess.DeepCopy()
	}
	if lastError != nil {
		health.LastErrorAt = lastError.DeepCopy()
	}
	health.Freshness = freshnessFor(health.ObservedAt, opts)
	sort.Strings(health.Notes)
	return health
}

// ProjectSourceHealths projects every source visible in runs plus every
// configured (known) source name, sorted by name. A known source with no runs
// projects Empty.
func ProjectSourceHealths(runs []courierv1alpha1.CoderRun, knownSources []string, opts Options) []SourceHealth {
	names := map[string]bool{}
	for i := range runs {
		names[runs[i].Spec.Source] = true
	}
	for _, name := range knownSources {
		names[name] = true
	}
	ordered := make([]string, 0, len(names))
	for name := range names {
		ordered = append(ordered, name)
	}
	sort.Strings(ordered)
	healths := make([]SourceHealth, 0, len(ordered))
	for _, name := range ordered {
		healths = append(healths, ProjectSourceHealth(name, runs, opts))
	}
	return healths
}

// ProjectOverview projects the single-namespace snapshot. knownSources is the
// configured source-name inventory (see ProjectSourceHealths); the overview's
// source counts always describe the same source set GET /v1/sources serves,
// so the two views can never disagree about which sources exist.
func ProjectOverview(namespace string, runs []courierv1alpha1.CoderRun, lanes []courierv1alpha1.LaneProfile, knownSources []string, opts Options) Overview {
	overview := Overview{
		Namespace:     namespace,
		ConditionRuns: map[string]int{},
	}
	now := metav1.NewTime(opts.now())
	overview.GeneratedAt = &now
	overview.Freshness = FreshnessFresh

	for i := range runs {
		run := &runs[i]
		overview.Runs.Total++
		if overview.Runs.ByPhase == nil {
			overview.Runs.ByPhase = map[string]int{}
		}
		overview.Runs.ByPhase[string(run.Status.Phase)]++
		for j := range run.Status.Conditions {
			if conditionAllowlist[run.Status.Conditions[j].Type] {
				overview.ConditionRuns[run.Status.Conditions[j].Type]++
			}
		}
	}
	if len(overview.ConditionRuns) == 0 {
		overview.ConditionRuns = nil
	}

	laneHealths := ProjectLaneHealths(lanes, runs, opts)
	overview.Lanes.Count = len(laneHealths)
	for _, l := range laneHealths {
		if l.Saturated {
			overview.Lanes.Saturated = true
		}
		if l.Suspended {
			overview.Lanes.Suspended = true
		}
		if l.Cooldown != nil {
			overview.Lanes.Cooldown = true
		}
		if l.Availability != AvailabilityHealthy && l.Availability != AvailabilityEmpty {
			overview.Lanes.Unhealthy++
		}
	}

	sourceHealths := ProjectSourceHealths(runs, knownSources, opts)
	overview.Sources.Count = len(sourceHealths)
	for _, s := range sourceHealths {
		switch s.Availability {
		case AvailabilityHealthy:
			overview.Sources.Healthy++
		case AvailabilityEmpty:
			overview.Sources.Empty++
		case AvailabilityStale:
			overview.Sources.Stale++
		case AvailabilityUnavailable:
			overview.Sources.Unavailable++
		case AvailabilityBlocked:
			overview.Sources.Blocked++
		}
	}
	return overview
}

// maxPage bounds the page offset the projector accepts: a page whose
// start offset could overflow int must never reach the offset math, so
// out-of-range pages land on an empty window instead of a wrapped one.
const maxPage = 1_000_000

// ProjectRunSummaries projects a paginated run list, ordered newest-first
// (creation time, then name for determinism). It sorts runs in place;
// callers that need their input order preserved must pass a copy.
func ProjectRunSummaries(runs []courierv1alpha1.CoderRun, page, pageSize int, opts Options) RunSummaryList {
	sort.SliceStable(runs, func(i, j int) bool {
		if !runs[i].CreationTimestamp.Time.Equal(runs[j].CreationTimestamp.Time) {
			return runs[i].CreationTimestamp.Time.After(runs[j].CreationTimestamp.Time)
		}
		return runs[i].Name < runs[j].Name
	})

	list := RunSummaryList{Items: []RunSummary{}, Pagination: pageBounds(len(runs), page, pageSize)}
	for i := list.Pagination.start(); i < len(runs) && i < list.Pagination.start()+list.Pagination.PageSize; i++ {
		list.Items = append(list.Items, ProjectRunSummary(&runs[i], opts))
	}
	return list
}

// pageStart is the single overflow-safe start-offset computation shared by
// pageBounds and Pagination.start: a page whose offset cannot be expressed
// as a non-negative in-range int lands past every total, which callers read
// as an empty window.
func pageStart(page, pageSize int) int {
	if page <= 1 || pageSize <= 0 {
		return 0
	}
	if page > maxPage {
		return int(^uint(0) >> 1)
	}
	start := (page - 1) * pageSize
	if start < 0 {
		return int(^uint(0) >> 1)
	}
	return start
}

// pageBounds clamps pagination inputs and returns the response pagination;
// Start is the absolute offset of the first item of the requested page.
func pageBounds(total, page, pageSize int) Pagination {
	if pageSize <= 0 {
		pageSize = DefaultPageSize
	}
	if page <= 0 {
		page = 1
	}
	start := pageStart(page, pageSize)
	if start > total {
		start = total
	}
	end := start + pageSize
	if end > total {
		end = total
	}
	return Pagination{
		Page:     page,
		PageSize: pageSize,
		Total:    total,
		More:     end < total,
	}
}

func (p Pagination) start() int { return pageStart(p.Page, p.PageSize) }
