package controller

import (
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/readapi"
)

// TestReadAPIIncarnationPhaseMirror pins the coordinator pod-bearing phases to
// the controller's admission capacity predicate, which holds the pod in Claimed
// and Running and releases it before Verifying.
func TestReadAPIIncarnationPhaseMirror(t *testing.T) {
	for _, phase := range []courierv1alpha1.Phase{
		"", courierv1alpha1.PhasePending, courierv1alpha1.PhaseClaimed, courierv1alpha1.PhaseRunning,
		courierv1alpha1.PhaseVerifying, courierv1alpha1.PhaseAwaitingReview,
		courierv1alpha1.PhaseHandedOff, courierv1alpha1.PhaseNeedsHuman,
		courierv1alpha1.PhaseDone, courierv1alpha1.PhaseAlreadyDone,
		courierv1alpha1.PhaseFailed, courierv1alpha1.PhaseBlockedExternal,
	} {
		if got, want := readapi.IsCoordinatorPodBearingPhase(phase), PhaseConsumesCapacity(phase); got != want {
			t.Errorf("phase %q: read API pod-bearing=%v, controller=%v", phase, got, want)
		}
	}
}

// TestReadAPIReapMirrorPinsControllerValues pins the reap facts the operator
// read model mirrors from this package. The read model states a retained run's
// phase TTL, its expiry off the durable marker, and which marker is present, so
// a value that moves here and not there would make the page promise an expiry or
// a marker the reaper will not honor. The wiring passes the configured flag
// values (cmd/main.go), so the retention pin covers the fallback every
// projection uses when nothing overrides it.
func TestReadAPIReapMirrorPinsControllerValues(t *testing.T) {
	for _, tc := range []struct {
		name       string
		controller time.Duration
		readapi    time.Duration
	}{
		{"done retention", defaultDoneRetention, readapi.DefaultDoneRetention},
		{"failed retention", defaultFailedRetention, readapi.DefaultFailedRetention},
		{"needs-human retention", defaultNeedsHumanRetention, readapi.DefaultNeedsHumanRetention},
	} {
		if tc.controller != tc.readapi {
			t.Errorf("%s: controller %s, readapi %s", tc.name, tc.controller, tc.readapi)
		}
	}
	for _, tc := range []struct {
		name       string
		controller string
		readapi    string
	}{
		{"done-at marker", doneAtAnnotation, readapi.AnnotationDoneAt},
		{"failed-at marker", failedAtAnnotation, readapi.AnnotationFailedAt},
		{"needs-human-at marker", needsHumanAtAnnotation, readapi.AnnotationNeedsHumanAt},
		{"already-done-at marker", alreadyDoneAtAnnotation, readapi.AnnotationAlreadyDoneAt},
	} {
		if tc.controller != tc.readapi {
			t.Errorf("%s: controller %q, readapi %q", tc.name, tc.controller, tc.readapi)
		}
	}
}

// TestReadAPICapacityMirrorPinsControllerValues pins the capacity-recovery
// vocabulary the read model reads to explain an ownership hold. A renamed reason
// or an added diagnostic category would otherwise silently change whether the
// page blames the unsafe-workspace gate, the operator wait, or nothing.
func TestReadAPICapacityMirrorPinsControllerValues(t *testing.T) {
	for _, tc := range []struct {
		name       string
		controller string
		readapi    string
	}{
		{"settled reason", capacityRecoverySettled, readapi.CapacityRecoverySettled},
		{"unsupported reason", capacityRecoveryUnsupported, readapi.CapacityRecoveryUnsupported},
		{"stale reason", capacityRecoveryStale, readapi.CapacityRecoveryStale},
		{"unsafe-work reason", capacityRecoveryUnsafeWork, readapi.CapacityRecoveryUnsafeWork},
	} {
		if tc.controller != tc.readapi {
			t.Errorf("%s: controller %q, readapi %q", tc.name, tc.controller, tc.readapi)
		}
	}

	// Every category the controller routes into capacity recovery, plus ones it
	// does not, in both the exempt and the governing phase.
	categories := []courierv1alpha1.TerminalDiagnosticCategory{
		courierv1alpha1.TerminalDiagnosticCategoryCapacityExhaustion,
		courierv1alpha1.TerminalDiagnosticCategoryProviderUnavailable,
		courierv1alpha1.TerminalDiagnosticCategoryForgeUnavailable,
		courierv1alpha1.TerminalDiagnosticCategoryModelTransportError,
		courierv1alpha1.TerminalDiagnosticCategoryExecutorCrash,
		courierv1alpha1.TerminalDiagnosticCategoryVerifierRejection,
		"",
	}
	for _, phase := range []courierv1alpha1.Phase{
		courierv1alpha1.PhaseBlockedExternal, courierv1alpha1.PhaseFailed, courierv1alpha1.PhaseNeedsHuman,
	} {
		for _, category := range categories {
			run := &courierv1alpha1.CoderRun{Status: courierv1alpha1.CoderRunStatus{
				Phase:              phase,
				TerminalDiagnostic: &courierv1alpha1.TerminalDiagnostic{Category: category},
			}}
			if got, want := readapi.IsCapacityExhaustionRun(run), isCapacityExhaustionRun(run); got != want {
				t.Errorf("capacity exhaustion phase=%s category=%s: readapi %v, controller %v", phase, category, got, want)
			}
		}
	}
	// A missing diagnostic is a distinct case the controller refuses.
	nilDiagnostic := &courierv1alpha1.CoderRun{Status: courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhaseBlockedExternal}}
	if got, want := readapi.IsCapacityExhaustionRun(nilDiagnostic), isCapacityExhaustionRun(nilDiagnostic); got != want {
		t.Errorf("capacity exhaustion without diagnostic: readapi %v, controller %v", got, want)
	}
}

// TestReadAPIAuditFloorMirrorPinsControllerPhases pins which phases the read
// model says consume an audit-floor slot. The page uses it to decide whether an
// unexplained retention may be the floor, so a phase that joins or leaves the
// floor here must move there too.
func TestReadAPIAuditFloorMirrorPinsControllerPhases(t *testing.T) {
	for _, phase := range []courierv1alpha1.Phase{
		courierv1alpha1.PhasePending, courierv1alpha1.PhaseClaimed, courierv1alpha1.PhaseRunning,
		courierv1alpha1.PhaseVerifying, courierv1alpha1.PhaseAwaitingReview, courierv1alpha1.PhaseHandedOff,
		courierv1alpha1.PhaseNeedsHuman, courierv1alpha1.PhaseDone, courierv1alpha1.PhaseAlreadyDone,
		courierv1alpha1.PhaseFailed, courierv1alpha1.PhaseBlockedExternal, "",
	} {
		if got, want := readapi.AuditFloorGovernsPhase(phase), auditFloorPhase(phase); got != want {
			t.Errorf("audit floor phase %q: readapi %v, controller %v", phase, got, want)
		}
	}
}

// TestReadAPIReapMarkerSelectionMatchesController pins the read model's
// current-phase marker selection against this package: the phase-to-marker
// mapping the terminal dispatch uses, and the controller.reapMarker parse the
// window is measured from. A run can transition between terminal phases and
// keep the earlier outcome's marker, so a projection that picked "the first
// marker present" would promise an expiry the reaper will not honor; this pin
// forces the projection to read exactly what reapTerminal reads.
func TestReadAPIReapMarkerSelectionMatchesController(t *testing.T) {
	for _, tc := range []struct {
		phase  courierv1alpha1.Phase
		marker string
	}{
		{courierv1alpha1.PhaseDone, doneAtAnnotation},
		{courierv1alpha1.PhaseAlreadyDone, alreadyDoneAtAnnotation},
		{courierv1alpha1.PhaseFailed, failedAtAnnotation},
		{courierv1alpha1.PhaseNeedsHuman, needsHumanAtAnnotation},
		{courierv1alpha1.PhaseRunning, ""},
		{courierv1alpha1.PhaseAwaitingReview, ""},
	} {
		if got := readapi.ReapMarkerForPhase(tc.phase); got != tc.marker {
			t.Errorf("phase %q: readapi names marker %q, controller dispatch reads %q", tc.phase, got, tc.marker)
		}
	}

	stale := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	valid := stale.Add(time.Hour).Format(time.RFC3339)
	for _, tc := range []struct {
		name        string
		phase       courierv1alpha1.Phase
		annotations map[string]string
	}{
		{"stale prior-phase marker only", courierv1alpha1.PhaseNeedsHuman, map[string]string{failedAtAnnotation: stale.Format(time.RFC3339)}},
		{"missing current marker", courierv1alpha1.PhaseDone, map[string]string{alreadyDoneAtAnnotation: valid}},
		{"whitespace-padded current marker", courierv1alpha1.PhaseDone, map[string]string{doneAtAnnotation: "  " + valid + " "}},
		{"malformed current marker", courierv1alpha1.PhaseFailed, map[string]string{failedAtAnnotation: "not-a-timestamp"}},
		{"valid current marker beside a stale one", courierv1alpha1.PhaseDone, map[string]string{failedAtAnnotation: stale.Format(time.RFC3339), doneAtAnnotation: valid}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := &courierv1alpha1.CoderRun{ObjectMeta: metav1.ObjectMeta{Annotations: tc.annotations}}
			run.Status.Phase = tc.phase
			marker := readapi.ReapMarkerForPhase(tc.phase)
			if marker == "" {
				t.Fatalf("fixture phase %q has no controller marker", tc.phase)
			}
			controllerAt, controllerOK := reapMarker(run, marker)
			_, readAPIAt, readAPIOK := readapi.CurrentReapMarker(run)
			if controllerOK != readAPIOK {
				t.Fatalf("controller honors marker %v, read model %v", controllerOK, readAPIOK)
			}
			if controllerOK && (readAPIAt == nil || !readAPIAt.Time.Equal(controllerAt)) {
				t.Fatalf("controller measures from %v, read model from %v", controllerAt, readAPIAt)
			}
			if !controllerOK && readAPIAt != nil {
				t.Fatalf("read model stamped %v where the controller starts a fresh window", readAPIAt)
			}
		})
	}
}

// TestReadAPISourceAttemptMirrorPinsRetrySemantics pins the source-attempt
// posture the run detail page states against this package's own retry record
// translation. setRetryCondition is the only writer of the RetryRequest
// condition and it tracks the record state one-for-one, so a posture that names
// a different settlement than the condition reason would tell an operator the
// retry settled when it did not. The refusal pin is the redaction half: the read
// model admits reasons only from the closed set the controller is allowed to
// persist, so a reason this package starts writing must be added there or the
// page reads it as unknown.
func TestReadAPISourceAttemptMirrorPinsRetrySemantics(t *testing.T) {
	for _, tc := range []struct {
		state  courierv1alpha1.RetryRequestState
		status metav1.ConditionStatus
		reason string
	}{
		{courierv1alpha1.RetryRequestStateRequested, metav1.ConditionUnknown, courierv1alpha1.ConditionReasonRetryRequested},
		{courierv1alpha1.RetryRequestStateRequeued, metav1.ConditionTrue, courierv1alpha1.ConditionReasonRetryRequeued},
		{courierv1alpha1.RetryRequestStateMoot, metav1.ConditionTrue, courierv1alpha1.ConditionReasonRetryMoot},
		{courierv1alpha1.RetryRequestStateRefused, metav1.ConditionFalse, courierv1alpha1.ConditionReasonRetryRefused},
	} {
		run := &courierv1alpha1.CoderRun{}
		setRetryCondition(run, tc.state, "upstream-closed", time.Now(), 1)
		cond := apimeta.FindStatusCondition(run.Status.Conditions, courierv1alpha1.ConditionRetryRequest)
		if cond == nil {
			t.Fatalf("state %q wrote no RetryRequest condition", tc.state)
		}
		if cond.Status != tc.status || cond.Reason != tc.reason {
			t.Fatalf("state %q wrote %s/%s, want %s/%s", tc.state, cond.Status, cond.Reason, tc.status, tc.reason)
		}
		posture := readapi.SourceAttemptPostureFor(tc.state)
		if want := sourceAttemptPostureForConditionReason(cond.Reason); posture != want {
			t.Errorf("state %q: condition reason %s, read model posture %q, want %q", tc.state, cond.Reason, posture, want)
		}
		if posture == readapi.SourceAttemptPostureUnknown {
			t.Errorf("state %q projects an unknown posture: the read model does not track this state", tc.state)
		}
	}

	// The default arms differ on purpose and this pins that divergence. The CRD
	// enum (api/v1alpha1/coderun_types.go) limits State to the four values above,
	// so no other state reaches either writer; if one somehow did,
	// setRetryCondition falls through to Requested/Unknown while
	// SourceAttemptPostureFor falls through to unknown posture. The read model
	// refusing to interpret an unrecognized state is the safe side of that
	// divergence, so it is asserted here rather than left implicit.
	outOfEnum := courierv1alpha1.RetryRequestState("Requeued-And-Moot")
	if got := readapi.SourceAttemptPostureFor(outOfEnum); got != readapi.SourceAttemptPostureUnknown {
		t.Errorf("out-of-enum state posture = %q, want %q", got, readapi.SourceAttemptPostureUnknown)
	}
	if got := sourceAttemptPostureForConditionReason("SomeUnwrittenReason"); got != "" {
		t.Errorf("unrecognized condition reason mapped to posture %q, want empty: the pin must not invent a posture", got)
	}

	// Every refusal or moot reason this package persists must be one the read
	// model admits by name; anything else reaches the page as unknown.
	for _, reason := range []string{
		courierv1alpha1.RetryRefusalNotRetryablePhase,
		courierv1alpha1.RetryRefusalAutomaticRecoveryChannel,
		courierv1alpha1.RetryRefusalActiveOwnerExists,
		courierv1alpha1.RetryRefusalAlreadyRequeued,
		courierv1alpha1.RetryRefusalUpstreamClosed,
		courierv1alpha1.RetryRefusalUnsupportedSource,
		courierv1alpha1.RetryRefusalStaleGeneration,
		courierv1alpha1.RetryRefusalSourceRefused,
		courierv1alpha1.RetryRefusalHeldForHuman,
	} {
		if got := readapi.RetryRefusalFor(reason); got != reason {
			t.Errorf("refusal reason %q reaches the page as %q", reason, got)
		}
	}
}

// TestReadAPIModeVocabularyPinsAPIEnum pins the read model's accepted work-mode
// set to the API enum. ValidMode gates what the projection projects and the list
// filters on, and the API carries no CRD enum on the field: a mode the API adds
// that the read model omits is withheld from every row and unmatched by any
// filter, while a mode it accepts that the API dropped filters on a value no run
// can hold.
func TestReadAPIModeVocabularyPinsAPIEnum(t *testing.T) {
	for _, mode := range []courierv1alpha1.Mode{
		courierv1alpha1.ModeResolveIssue, courierv1alpha1.ModeFixPR,
		courierv1alpha1.ModeContribute, courierv1alpha1.ModeRebase,
	} {
		if !readapi.ValidMode(mode) {
			t.Errorf("read model rejects API mode %q", mode)
		}
	}
	for _, mode := range []courierv1alpha1.Mode{"", "resolve_issue", "delete-everything"} {
		if readapi.ValidMode(mode) {
			t.Errorf("read model accepts mode %q the API enum does not define", mode)
		}
	}
}

// sourceAttemptPostureForConditionReason is the controller-side half of the
// posture pin: it names the posture the read model must derive for a condition
// reason, independently of the read model's state mapping.
func sourceAttemptPostureForConditionReason(reason string) string {
	switch reason {
	case courierv1alpha1.ConditionReasonRetryRequested:
		return readapi.SourceAttemptPostureRequested
	case courierv1alpha1.ConditionReasonRetryRequeued:
		return readapi.SourceAttemptPostureRequeued
	case courierv1alpha1.ConditionReasonRetryMoot:
		return readapi.SourceAttemptPostureMoot
	case courierv1alpha1.ConditionReasonRetryRefused:
		return readapi.SourceAttemptPostureRefused
	}
	return ""
}

// TestReadAPILifecycleReportMirrorPinsControllerGate pins the read model's
// lifecycle-report settlement against this package's own gate. The same rule
// decides a reap hold and the source-attempt posture the page states, so a gate
// that moves here and not there would let the page call an attempt settled while
// the controller still holds the run, or the other way round.
func TestReadAPILifecycleReportMirrorPinsControllerGate(t *testing.T) {
	for _, cond := range []*metav1.Condition{
		nil,
		{Type: lifecycleReportedCondition, Status: metav1.ConditionTrue, Reason: lifecycleReportPublishedReason},
		{Type: lifecycleReportedCondition, Status: metav1.ConditionTrue, Reason: lifecycleReportSupersededReason},
		{Type: lifecycleReportedCondition, Status: metav1.ConditionTrue, Reason: lifecycleReportPermanentRefusalReason},
		{Type: lifecycleReportedCondition, Status: metav1.ConditionTrue, Reason: lifecycleReportNotRequiredReason},
		{Type: lifecycleReportedCondition, Status: metav1.ConditionTrue, Reason: "Retrying"},
		{Type: lifecycleReportedCondition, Status: metav1.ConditionFalse, Reason: lifecycleReportPublishedReason},
		{Type: lifecycleReportedCondition, Status: metav1.ConditionUnknown, Reason: lifecycleReportPublishedReason},
		{Type: lifecycleReportedCondition, Status: metav1.ConditionFalse, Reason: "Backoff"},
	} {
		run := &courierv1alpha1.CoderRun{}
		if cond != nil {
			apimeta.SetStatusCondition(&run.Status.Conditions, *cond)
		}
		if got, want := readapi.LifecycleReportSettled(run), lifecycleReportSettled(run); got != want {
			described := "<missing>"
			if cond != nil {
				described = string(cond.Status) + "/" + cond.Reason
			}
			t.Errorf("lifecycle report %s: read model %v, controller %v", described, got, want)
		}
	}
}

// TestReadAPIDiagnosticCategoryVocabularyPinsAPIEnum pins the read model's
// projected terminal-diagnostic vocabulary to the API enum. A category the API
// defines but the projection omits folds onto "unknown" and strips the cause an
// operator triages from; an unrecognized category must fold, never echo verbatim
// unbounded text.
func TestReadAPIDiagnosticCategoryVocabularyPinsAPIEnum(t *testing.T) {
	for _, category := range []courierv1alpha1.TerminalDiagnosticCategory{
		courierv1alpha1.TerminalDiagnosticCategoryExecutorCrash,
		courierv1alpha1.TerminalDiagnosticCategoryModelTransportError,
		courierv1alpha1.TerminalDiagnosticCategoryContinuationExhaustion,
		courierv1alpha1.TerminalDiagnosticCategoryVerifierRejection,
		courierv1alpha1.TerminalDiagnosticCategoryKubernetesFailure,
		courierv1alpha1.TerminalDiagnosticCategoryNeedsDecision,
		courierv1alpha1.TerminalDiagnosticCategoryBlockedExternal,
		courierv1alpha1.TerminalDiagnosticCategoryCapacityExhaustion,
		courierv1alpha1.TerminalDiagnosticCategoryProviderUnavailable,
		courierv1alpha1.TerminalDiagnosticCategoryForgeUnavailable,
		courierv1alpha1.TerminalDiagnosticCategoryWorkloadFailure,
		courierv1alpha1.TerminalDiagnosticCategoryInfrastructureFailure,
		courierv1alpha1.TerminalDiagnosticCategoryUnknown,
	} {
		run := &courierv1alpha1.CoderRun{Status: courierv1alpha1.CoderRunStatus{
			Phase:              courierv1alpha1.PhaseFailed,
			TerminalDiagnostic: &courierv1alpha1.TerminalDiagnostic{Category: category},
		}}
		summary := readapi.ProjectRunSummary(run, readapi.Options{})
		if summary.Diagnostic == nil || summary.Diagnostic.Category != string(category) {
			t.Errorf("category %q projected %q: a known API category must survive, not fold to unknown",
				category, summary.Diagnostic.Category)
		}
	}
	unrecognized := &courierv1alpha1.CoderRun{Status: courierv1alpha1.CoderRunStatus{
		Phase:              courierv1alpha1.PhaseFailed,
		TerminalDiagnostic: &courierv1alpha1.TerminalDiagnostic{Category: "brand-new-cause"},
	}}
	if got := readapi.ProjectRunSummary(unrecognized, readapi.Options{}).Diagnostic.Category; got != string(courierv1alpha1.TerminalDiagnosticCategoryUnknown) {
		t.Errorf("unrecognized category projected %q, want it to fold to %q", got, courierv1alpha1.TerminalDiagnosticCategoryUnknown)
	}
}
