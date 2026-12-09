package controller

import (
	"context"
	"errors"
	"sort"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/source"
)

func terminalRunLabels() map[string]string {
	return map[string]string{"lane": "local", "mode": "resolve-issue", "phase": "Failed"}
}

func gatherMetric(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) *dto.Metric {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			if len(m.GetLabel()) != len(labels) {
				continue
			}
			match := true
			for _, lp := range m.GetLabel() {
				if labels[lp.GetName()] != lp.GetValue() {
					match = false
					break
				}
			}
			if match {
				return m
			}
		}
	}
	t.Fatalf("metric %s with labels %v not found", name, labels)
	return nil
}

func gaugeValue(t *testing.T, m *dto.Metric, name string) float64 {
	t.Helper()
	if m.GetGauge() == nil {
		t.Fatalf("metric %s is not a gauge", name)
	}
	return m.GetGauge().GetValue()
}

// gaugeValueIfPresent reports the named gauge's value for the given labels and
// whether the series exists at all, for assertions that a series may be
// legitimately absent (a phase with nothing retained).
func gaugeValueIfPresent(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) (float64, bool) {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			match := true
			for _, lp := range m.GetLabel() {
				if labels[lp.GetName()] != lp.GetValue() {
					match = false
					break
				}
			}
			if match && m.GetGauge() != nil {
				return m.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}

func histogramSample(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) (uint64, float64) {
	t.Helper()
	m := gatherMetric(t, reg, name, labels)
	if m.GetHistogram() == nil {
		t.Fatalf("metric %s is not a histogram", name)
	}
	h := m.GetHistogram()
	return h.GetSampleCount(), h.GetSampleSum()
}

// histogramSampleCount reports the sample count of a histogram sample, or 0
// when no sample exists for the labels, so a test can assert an observation
// did not happen.
func histogramSampleCount(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) uint64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			if len(m.GetLabel()) != len(labels) {
				continue
			}
			match := true
			for _, lp := range m.GetLabel() {
				if labels[lp.GetName()] != lp.GetValue() {
					match = false
					break
				}
			}
			if match && m.GetHistogram() != nil {
				return m.GetHistogram().GetSampleCount()
			}
		}
	}
	return 0
}

func TestTerminalRunObservesMetricsOnce(t *testing.T) {
	run := admissionRun("run1", "local", courierv1alpha1.PhaseRunning)
	run.CreationTimestamp = metav1.NewTime(timestampClock.Add(-1 * time.Hour))
	run.Status.AdmittedAt = &metav1.Time{Time: timestampClock.Add(-50 * time.Minute)}

	// The pod records the coordinator's own start 30m before it exits, so the
	// terminal reconcile pairs a 1800s run duration with the 12:00 clock.
	pod := coordinatorPod(run, 17)
	pod.Status.ContainerStatuses[0].State.Terminated.StartedAt = metav1.NewTime(timestampClock.Add(-30 * time.Minute))

	registry := prometheus.NewRegistry()
	recorder := NewRunRecorder(registry)

	client := phaseClient(t, run, admissionLane("local", 2), pod)
	r := timestampReconciler(client, timestampClock)
	r.Metrics = recorder

	if _, err := r.Reconcile(context.Background(), admissionRequest("run1")); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	labels := terminalRunLabels()
	if got := gaugeCounter(t, registry, labels); got != 1 {
		t.Fatalf("courier_coderuns_total = %v, want 1", got)
	}
	if count, sum := histogramSample(t, registry, "courier_coderun_run_duration_seconds", labels); count != 1 || sum != 1800 {
		t.Fatalf("run duration = (count %d, sum %v), want (1, 1800)", count, sum)
	}
	if count, sum := histogramSample(t, registry, "courier_coderun_queue_wait_seconds", labels); count != 1 || sum != 600 {
		t.Fatalf("queue wait = (count %d, sum %v), want (1, 600)", count, sum)
	}

	// Re-reconciling an already-terminal run must not observe the metrics
	// again.
	if _, err := r.Reconcile(context.Background(), admissionRequest("run1")); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}
	if got := gaugeCounter(t, registry, labels); got != 1 {
		t.Fatalf("courier_coderuns_total after re-reconcile = %v, want 1", got)
	}
	if count, _ := histogramSample(t, registry, "courier_coderun_run_duration_seconds", labels); count != 1 {
		t.Fatalf("run duration count after re-reconcile = %d, want 1", count)
	}
	if count, _ := histogramSample(t, registry, "courier_coderun_queue_wait_seconds", labels); count != 1 {
		t.Fatalf("queue wait count after re-reconcile = %d, want 1", count)
	}
}

func gaugeCounter(t *testing.T, reg *prometheus.Registry, labels map[string]string) float64 {
	t.Helper()
	m := gatherMetric(t, reg, "courier_coderuns_total", labels)
	if m.GetCounter() == nil {
		t.Fatalf("courier_coderuns_total is not a counter")
	}
	return m.GetCounter().GetValue()
}

func TestTerminalRunWithoutStartSkipsRunDuration(t *testing.T) {
	run := admissionRun("run1", "local", courierv1alpha1.PhaseRunning)
	run.CreationTimestamp = metav1.NewTime(timestampClock.Add(-1 * time.Hour))
	run.Status.AdmittedAt = &metav1.Time{Time: timestampClock.Add(-45 * time.Minute)}

	// coordinatorPod records no start time, so the run's StartedAt stays
	// unset and only the queue wait is observable.
	pod := coordinatorPod(run, 17)

	registry := prometheus.NewRegistry()
	recorder := NewRunRecorder(registry)

	client := phaseClient(t, run, admissionLane("local", 2), pod)
	r := timestampReconciler(client, timestampClock)
	r.Metrics = recorder

	if _, err := r.Reconcile(context.Background(), admissionRequest("run1")); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	labels := terminalRunLabels()
	if got := gaugeCounter(t, registry, labels); got != 1 {
		t.Fatalf("courier_coderuns_total = %v, want 1", got)
	}
	if count := histogramSampleCount(t, registry, "courier_coderun_run_duration_seconds", labels); count != 0 {
		t.Fatalf("run duration sample count = %d, want 0", count)
	}
	if count, sum := histogramSample(t, registry, "courier_coderun_queue_wait_seconds", labels); count != 1 || sum != 900 {
		t.Fatalf("queue wait = (count %d, sum %v), want (1, 900)", count, sum)
	}
}

func TestLaneCollectorInFlightAndSuspended(t *testing.T) {
	local := admissionLane("local", 2)
	local.Annotations = map[string]string{courierv1alpha1.SuspendAnnotation: "true"}
	cloud := admissionLane("cloud", 3)

	client := phaseClient(t,
		local,
		cloud,
		admissionRun("local-claimed", "local", courierv1alpha1.PhaseClaimed),
		admissionRun("local-running", "local", courierv1alpha1.PhaseRunning),
		admissionRun("local-verifying", "local", courierv1alpha1.PhaseVerifying),
		admissionRun("local-pending", "local", courierv1alpha1.PhasePending),
		admissionRun("local-done", "local", courierv1alpha1.PhaseDone),
		admissionRun("cloud-running", "cloud", courierv1alpha1.PhaseRunning),
		admissionRun("cloud-failed", "cloud", courierv1alpha1.PhaseFailed),
	)

	registry := prometheus.NewRegistry()
	registry.MustRegister(NewLaneCollector(client))

	if got := gaugeValue(t, gatherMetric(t, registry, "courier_coderuns_in_flight", map[string]string{"lane": "local"}), "courier_coderuns_in_flight"); got != 2 {
		t.Fatalf("in-flight local = %v, want 2 (Claimed + Running only)", got)
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_coderuns_in_flight", map[string]string{"lane": "cloud"}), "courier_coderuns_in_flight"); got != 1 {
		t.Fatalf("in-flight cloud = %v, want 1", got)
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_lane_suspended", map[string]string{"lane": "local"}), "courier_lane_suspended"); got != 1 {
		t.Fatalf("suspended local = %v, want 1", got)
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_lane_suspended", map[string]string{"lane": "cloud"}), "courier_lane_suspended"); got != 0 {
		t.Fatalf("suspended cloud = %v, want 0", got)
	}
}

// TestLaneCollectorCapacitySignals covers the discovery-side lane gauges:
// configured concurrency (defaulting a non-positive setting to 1), the
// deliberately broad reservation count, the Pending subset, and the oldest
// reservation age.
func TestLaneCollectorCapacitySignals(t *testing.T) {
	local := admissionLane("local", 2)
	zero := admissionLane("zero", 0)
	cloud := admissionLane("cloud", 3)
	// Creation timestamps pin the oldest-reservation ages.
	emptyPhase := admissionRun("local-empty", "local", "")
	emptyPhase.CreationTimestamp = metav1.NewTime(timestampClock.Add(-time.Hour))
	localPending := admissionRun("local-pending", "local", courierv1alpha1.PhasePending)
	localPending.CreationTimestamp = metav1.NewTime(timestampClock.Add(-30 * time.Minute))
	localClaimed := admissionRun("local-claimed", "local", courierv1alpha1.PhaseClaimed)
	localClaimed.CreationTimestamp = metav1.NewTime(timestampClock.Add(-45 * time.Minute))
	localRunning := admissionRun("local-running", "local", courierv1alpha1.PhaseRunning)
	localRunning.CreationTimestamp = metav1.NewTime(timestampClock.Add(-15 * time.Minute))
	localVerifying := admissionRun("local-verifying", "local", courierv1alpha1.PhaseVerifying)
	cloudPending := admissionRun("cloud-pending", "cloud", courierv1alpha1.PhasePending)
	cloudPending.CreationTimestamp = metav1.NewTime(timestampClock.Add(-2 * time.Hour))
	zeroPending := admissionRun("zero-pending", "zero", courierv1alpha1.PhasePending)

	client := phaseClient(t, local, zero, cloud,
		emptyPhase, localPending, localClaimed, localRunning, localVerifying,
		cloudPending, zeroPending,
	)
	collector := NewLaneCollector(client)
	collector.now = func() time.Time { return timestampClock }

	registry := prometheus.NewRegistry()
	registry.MustRegister(collector)

	if got := gaugeValue(t, gatherMetric(t, registry, "courier_lane_concurrency", map[string]string{"lane": "local"}), "courier_lane_concurrency"); got != 2 {
		t.Fatalf("concurrency local = %v, want 2", got)
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_lane_concurrency", map[string]string{"lane": "zero"}), "courier_lane_concurrency"); got != 1 {
		t.Fatalf("concurrency zero = %v, want 1 (runner default)", got)
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_lane_reservations", map[string]string{"lane": "local"}), "courier_lane_reservations"); got != 4 {
		t.Fatalf("reservations local = %v, want 4 (empty + Pending + Claimed + Running)", got)
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_lane_reservations", map[string]string{"lane": "cloud"}), "courier_lane_reservations"); got != 1 {
		t.Fatalf("reservations cloud = %v, want 1", got)
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_coderuns_pending", map[string]string{"lane": "local"}), "courier_coderuns_pending"); got != 1 {
		t.Fatalf("pending local = %v, want 1", got)
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_coderuns_pending", map[string]string{"lane": "cloud"}), "courier_coderuns_pending"); got != 1 {
		t.Fatalf("pending cloud = %v, want 1", got)
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_lane_oldest_reservation_age_seconds", map[string]string{"lane": "local"}), "courier_lane_oldest_reservation_age_seconds"); got != time.Hour.Seconds() {
		t.Fatalf("oldest reservation age local = %v, want %v", got, time.Hour.Seconds())
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_lane_oldest_reservation_age_seconds", map[string]string{"lane": "cloud"}), "courier_lane_oldest_reservation_age_seconds"); got != (2 * time.Hour).Seconds() {
		t.Fatalf("oldest reservation age cloud = %v, want %v", got, (2 * time.Hour).Seconds())
	}
	// The zero lane's only reservation has no creation timestamp: its age is
	// unknown, not zero, so the age series is absent while the reservation
	// and pending counts still count the run.
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_lane_reservations", map[string]string{"lane": "zero"}), "courier_lane_reservations"); got != 1 {
		t.Fatalf("reservations zero = %v, want 1 (the run still reserves the lane)", got)
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_coderuns_pending", map[string]string{"lane": "zero"}), "courier_coderuns_pending"); got != 1 {
		t.Fatalf("pending zero = %v, want 1", got)
	}
	if _, present := gaugeValueIfPresent(t, registry, "courier_lane_oldest_reservation_age_seconds", map[string]string{"lane": "zero"}); present {
		t.Fatal("oldest reservation age series present for a run without a creation timestamp, want absent")
	}
	// The existing gauges are unchanged by the new signals.
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_coderuns_in_flight", map[string]string{"lane": "local"}), "courier_coderuns_in_flight"); got != 2 {
		t.Fatalf("in-flight local = %v, want 2 (Claimed + Running only)", got)
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_lane_suspended", map[string]string{"lane": "local"}), "courier_lane_suspended"); got != 0 {
		t.Fatalf("suspended local = %v, want 0", got)
	}
}

// A lane with no reservations must not report an age series at all: absence
// is "no reservation", never a zero age.
func TestLaneCollectorOldestReservationAbsentWithoutReservations(t *testing.T) {
	local := admissionLane("local", 2)
	doneRun := admissionRun("local-done", "local", courierv1alpha1.PhaseDone)
	verifyingRun := admissionRun("local-verifying", "local", courierv1alpha1.PhaseVerifying)

	client := phaseClient(t, local, doneRun, verifyingRun)
	collector := NewLaneCollector(client)
	collector.now = func() time.Time { return timestampClock }

	registry := prometheus.NewRegistry()
	registry.MustRegister(collector)

	if _, present := gaugeValueIfPresent(t, registry, "courier_lane_oldest_reservation_age_seconds", map[string]string{"lane": "local"}); present {
		t.Fatal("oldest reservation age series present with no reservations, want absent")
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_lane_reservations", map[string]string{"lane": "local"}), "courier_lane_reservations"); got != 0 {
		t.Fatalf("reservations local = %v, want 0 for a drained lane", got)
	}
}

// The metrics must stay aggregatable: no label may carry work-item identity
// (repo, ref, work item, run name, PR), or cardinality would grow with the
// number of runs instead of staying bounded by lanes, modes, and phases. The
// label name sets are asserted against gathered output, not the label
// constants the metrics were constructed from.
func TestMetricLabelsExcludeIdentity(t *testing.T) {
	run := admissionRun("run1", "local", courierv1alpha1.PhaseFailed)
	run.Spec.Repo = "acme/widgets"
	run.Status.StartedAt = &metav1.Time{Time: timestampClock.Add(-30 * time.Minute)}
	run.Status.FinishedAt = &metav1.Time{Time: timestampClock}
	run.Status.AdmittedAt = &metav1.Time{Time: timestampClock.Add(-50 * time.Minute)}

	registry := prometheus.NewRegistry()
	recorder := NewRunRecorder(registry)
	recorder.ObserveTerminal(run)
	for _, name := range []string{
		"courier_coderun_run_duration_seconds",
		"courier_coderun_queue_wait_seconds",
		"courier_coderuns_total",
	} {
		assertGatheredLabelSet(t, registry, name, "lane", "mode", "phase")
	}
	recorder.ObserveReapRequest(courierv1alpha1.PhaseFailed)
	assertGatheredLabelSet(t, registry, "courier_coderuns_reap_requests_total", "phase")

	// The transition-path signals and their exact label-name sets.
	recorder.ObservePhaseTransition("local", run.Spec.Mode, courierv1alpha1.PhaseRunning, courierv1alpha1.PhaseFailed)
	assertGatheredLabelSet(t, registry, "courier_coderun_phase_transitions_total", "lane", "mode", "from", "to")
	recorder.ObservePhaseDuration("local", run.Spec.Mode, courierv1alpha1.PhaseRunning, time.Minute)
	assertGatheredLabelSet(t, registry, "courier_coderun_phase_duration_seconds", "lane", "mode", "phase")
	recorder.ObserveTerminalDiagnostic(run)
	assertGatheredLabelSet(t, registry, "courier_coderun_terminal_diagnostics_total", "lane", "mode", "category")
	recorder.ObserveInfraRestarts("local", run.Spec.Mode, 2)
	assertGatheredLabelSet(t, registry, "courier_coderun_infra_restarts_total", "lane", "mode")
	recorder.ObserveVerificationOutcome("local", run.Spec.Mode, verificationOutcomeGreen)
	assertGatheredLabelSet(t, registry, "courier_coderun_verification_outcomes_total", "lane", "mode", "result")
	for _, kind := range tokenKinds {
		recorder.ObserveTokenDelta("local", run.Spec.Mode, kind, 5)
	}
	assertGatheredLabelSet(t, registry, "courier_coderun_tokens_total", "lane", "mode", "kind")
	recorder.ObserveLifecycleReportOutcome(run.Spec.Source, "local", run.Spec.Mode, lifecycleOutcomePublished)
	assertGatheredLabelSet(t, registry, "courier_source_lifecycle_report_outcomes_total", "source", "lane", "mode", "result")

	// A drained lane must still appear on both lane gauges, reporting 0.
	// A pending run makes every new reservation gauge observable too; it does
	// not consume admission capacity, so in-flight stays 0. Its creation
	// timestamp is stamped so the oldest-reservation age series exists —
	// without one the age is unknown and the series is absent.
	doneRun := admissionRun("run2", "local", courierv1alpha1.PhaseDone)
	doneRun.Status.FinishedAt = &metav1.Time{Time: timestampClock.Add(-time.Hour)}
	pendingRun := admissionRun("run3", "local", courierv1alpha1.PhasePending)
	pendingRun.CreationTimestamp = metav1.NewTime(timestampClock.Add(-time.Minute))
	runsClient := phaseClient(t,
		admissionLane("local", 2),
		doneRun,
		pendingRun,
	)
	laneRegistry := prometheus.NewRegistry()
	laneRegistry.MustRegister(NewLaneCollector(runsClient))
	for _, name := range []string{
		"courier_coderuns_in_flight",
		"courier_lane_suspended",
		"courier_lane_concurrency",
		"courier_lane_reservations",
		"courier_coderuns_pending",
		"courier_lane_oldest_reservation_age_seconds",
	} {
		assertGatheredLabelSet(t, laneRegistry, name, "lane")
	}
	if got := gaugeValue(t, gatherMetric(t, laneRegistry, "courier_coderuns_in_flight", map[string]string{"lane": "local"}), "courier_coderuns_in_flight"); got != 0 {
		t.Fatalf("in-flight for a drained lane = %v, want 0", got)
	}

	// The terminal collector publishes both halves from one list, and its
	// gauges carry only the bounded terminal phase and lane labels.
	terminalRegistry := prometheus.NewRegistry()
	terminalCollector := NewTerminalCollector(runsClient)
	terminalCollector.now = func() time.Time { return timestampClock }
	terminalRegistry.MustRegister(terminalCollector)
	assertGatheredLabelSet(t, terminalRegistry, "courier_coderuns_oldest_terminal_age_seconds", "phase")
	assertGatheredLabelSet(t, terminalRegistry, "courier_coderuns_awaiting_reap", "phase")
	assertGatheredLabelSet(t, terminalRegistry, "courier_coderuns_lifecycle_pending", "lane")
	assertGatheredLabelSet(t, terminalRegistry, "courier_coderuns_lifecycle_pending_oldest_age_seconds", "lane")

	// No label value may carry work-item identity.
	identity := map[string]bool{
		run.Spec.Repo:       true,
		run.Spec.WorkItemID: true,
		run.Name:            true,
		"1":                 true,
	}
	for _, g := range []prometheus.Gatherer{registry, laneRegistry, terminalRegistry} {
		families, err := g.Gather()
		if err != nil {
			t.Fatalf("gather: %v", err)
		}
		for _, family := range families {
			for _, m := range family.GetMetric() {
				for _, lp := range m.GetLabel() {
					if identity[lp.GetValue()] {
						t.Fatalf("metric %s label %q carries identity value %q", family.GetName(), lp.GetName(), lp.GetValue())
					}
				}
			}
		}
	}
}

// assertGatheredLabelSet gathers the named family and asserts the observed
// label names are exactly want.
func assertGatheredLabelSet(t *testing.T, g prometheus.Gatherer, name string, want ...string) {
	t.Helper()
	families, err := g.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	got := map[string]bool{}
	found := false
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		found = true
		for _, m := range f.GetMetric() {
			for _, lp := range m.GetLabel() {
				got[lp.GetName()] = true
			}
		}
	}
	if !found {
		t.Fatalf("metric family %s not found in gathered output", name)
	}
	if len(got) != len(want) {
		t.Fatalf("%s label names = %v, want %v", name, sortedNames(got), want)
	}
	for _, w := range want {
		if !got[w] {
			t.Fatalf("%s label names = %v, want %v", name, sortedNames(got), want)
		}
	}
}

func sortedNames(set map[string]bool) []string {
	names := make([]string, 0, len(set))
	for name := range set {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// TestObserveTerminalClampsNegativeDurations checks the clock-skew guard:
// timestamps that disagree about the ordering of the run's own events fold
// into a zero sample, not a negative one.
func TestObserveTerminalClampsNegativeDurations(t *testing.T) {
	run := admissionRun("run1", "local", courierv1alpha1.PhaseFailed)
	run.CreationTimestamp = metav1.NewTime(timestampClock.Add(-1 * time.Hour))
	run.Status.StartedAt = &metav1.Time{Time: timestampClock.Add(-30 * time.Minute)}
	run.Status.FinishedAt = &metav1.Time{Time: timestampClock.Add(-40 * time.Minute)}
	run.Status.AdmittedAt = &metav1.Time{Time: timestampClock.Add(-70 * time.Minute)}

	registry := prometheus.NewRegistry()
	recorder := NewRunRecorder(registry)
	recorder.ObserveTerminal(run)

	labels := terminalRunLabels()
	if count, sum := histogramSample(t, registry, "courier_coderun_run_duration_seconds", labels); count != 1 || sum != 0 {
		t.Fatalf("run duration = (count %d, sum %v), want (1, 0) after clamping", count, sum)
	}
	if count, sum := histogramSample(t, registry, "courier_coderun_queue_wait_seconds", labels); count != 1 || sum != 0 {
		t.Fatalf("queue wait = (count %d, sum %v), want (1, 0) after clamping", count, sum)
	}
}

// TestTerminalStatusPatchFailureRecordsNoMetrics checks the ordering that
// keeps the metrics honest: the terminal phase is persisted before it is
// observed, so a failed status patch records nothing.
func TestTerminalStatusPatchFailureRecordsNoMetrics(t *testing.T) {
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Status.StartedAt = &metav1.Time{Time: timestampClock.Add(-30 * time.Minute)}
	pod := coordinatorPod(run, 17)

	base := phaseClient(t, run, pod)
	withWatch, ok := base.(client.WithWatch)
	if !ok {
		t.Fatal("fake client does not implement client.WithWatch")
	}
	failing := interceptor.NewClient(withWatch, interceptor.Funcs{
		SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
			return errors.New("status patch failed")
		},
	})

	registry := prometheus.NewRegistry()
	recorder := NewRunRecorder(registry)
	reconciler := &CoderRunReconciler{
		Client:  failing,
		Sources: NewSourceRegistry(map[string]source.Adapter{"test": &admissionSource{}}),
		Metrics: recorder,
	}
	if _, err := reconciler.Reconcile(context.Background(), admissionRequest("run")); err == nil {
		t.Fatal("Reconcile() error = nil, want the failed terminal status patch")
	}

	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	forbidden := map[string]bool{
		"courier_coderuns_total":                         true,
		"courier_coderun_phase_transitions_total":        true,
		"courier_coderun_phase_duration_seconds":         true,
		"courier_coderun_terminal_diagnostics_total":     true,
		"courier_coderun_infra_restarts_total":           true,
		"courier_coderun_verification_outcomes_total":    true,
		"courier_coderun_tokens_total":                   true,
		"courier_source_lifecycle_report_outcomes_total": true,
	}
	for _, f := range families {
		if forbidden[f.GetName()] {
			t.Fatalf("%s observed after a failed terminal status patch: %#v", f.GetName(), f)
		}
	}
}

// TestReapObservesReapRequestCounter checks the deletion half of the retention
// observability: an accepted delete request increments the phase-labelled
// counter exactly once, even though the object is gone.
func TestReapObservesReapRequestCounter(t *testing.T) {
	run := withReapMarker(
		terminalReapRun("failed", courierv1alpha1.PhaseFailed, timestampClock.Add(-11*time.Minute)),
		failedAtAnnotation, timestampClock.Add(-11*time.Minute))

	registry := prometheus.NewRegistry()
	recorder := NewRunRecorder(registry)

	c := phaseClient(t, run)
	r := terminalReapReconciler(c, &admissionSource{}, timestampClock, -1)
	r.Metrics = recorder

	if _, err := r.Reconcile(context.Background(), admissionRequest("failed")); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	m := gatherMetric(t, registry, "courier_coderuns_reap_requests_total", map[string]string{"phase": "Failed"})
	if m.GetCounter() == nil || m.GetCounter().GetValue() != 1 {
		t.Fatalf("courier_coderuns_reap_requests_total = %v, want 1", m.GetCounter())
	}
}

// TestTerminalCollectorReportsOldestPerPhase checks the age half of the
// retention observability on the merged collector: the gauge reports the age of
// the oldest retained run per terminal phase, ignoring non-terminal runs. The
// backlog half shares the collector and the list, but this fixture only pins
// the age series.
func TestTerminalCollectorReportsOldestPerPhase(t *testing.T) {
	now := timestampClock
	failedOld := terminalReapRun("failed-old", courierv1alpha1.PhaseFailed, now.Add(-3*time.Hour))
	failedNew := terminalReapRun("failed-new", courierv1alpha1.PhaseFailed, now.Add(-1*time.Hour))
	needs := terminalReapRun("needs", courierv1alpha1.PhaseNeedsHuman, now.Add(-2*time.Hour))
	pending := admissionRun("pending", "local", courierv1alpha1.PhasePending)

	c := phaseClient(t, failedOld, failedNew, needs, pending)
	collector := NewTerminalCollector(c)
	collector.now = func() time.Time { return now }

	registry := prometheus.NewRegistry()
	registry.MustRegister(collector)

	if got := gaugeValue(t, gatherMetric(t, registry, "courier_coderuns_oldest_terminal_age_seconds", map[string]string{"phase": "Failed"}), "courier_coderuns_oldest_terminal_age_seconds"); got != (3 * time.Hour).Seconds() {
		t.Fatalf("oldest Failed age = %v, want %v", got, (3 * time.Hour).Seconds())
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_coderuns_oldest_terminal_age_seconds", map[string]string{"phase": "NeedsHuman"}), "courier_coderuns_oldest_terminal_age_seconds"); got != (2 * time.Hour).Seconds() {
		t.Fatalf("oldest NeedsHuman age = %v, want %v", got, (2 * time.Hour).Seconds())
	}
}

// assertTerminalScrapeFailure gathers once and asserts the merged collector's
// failed-collection posture from that single snapshot: both per-half
// scrape-error counters counted the one failed List, and no terminal gauge
// family published a series — a page that listed before the failure is never
// reported on its own.
func assertTerminalScrapeFailure(t *testing.T, reg *prometheus.Registry) {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, name := range []string{
		"courier_terminal_age_scrape_errors_total",
		"courier_terminal_backlog_scrape_errors_total",
	} {
		value, found := 0.0, false
		for _, f := range families {
			if f.GetName() != name {
				continue
			}
			for _, m := range f.GetMetric() {
				if m.GetCounter() != nil && len(m.GetLabel()) == 0 {
					value, found = m.GetCounter().GetValue(), true
				}
			}
		}
		if !found {
			t.Fatalf("%s not found after one gather", name)
		}
		if value != 1 {
			t.Fatalf("%s = %v, want 1", name, value)
		}
	}
	for _, name := range []string{
		"courier_coderuns_oldest_terminal_age_seconds",
		"courier_coderuns_awaiting_reap",
		"courier_coderuns_lifecycle_pending",
		"courier_coderuns_lifecycle_pending_oldest_age_seconds",
	} {
		for _, f := range families {
			if f.GetName() == name && len(f.GetMetric()) > 0 {
				t.Fatalf("%s published a series despite the failed List", name)
			}
		}
	}
}

// TestTerminalCollectorListFailure checks the scrape-error path of the merged
// collector: one failed List fails the collection of both halves, so a single
// gather increments both dedicated counters and publishes no terminal gauges
// instead of silently dropping the scrape or panicking.
func TestTerminalCollectorListFailure(t *testing.T) {
	base := phaseClient(t)
	withWatch, ok := base.(client.WithWatch)
	if !ok {
		t.Fatal("fake client does not implement client.WithWatch")
	}
	failing := interceptor.NewClient(withWatch, interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
			return errors.New("list failed")
		},
	})

	registry := prometheus.NewRegistry()
	registry.MustRegister(NewTerminalCollector(failing))

	assertTerminalScrapeFailure(t, registry)
}

func patchReconciler(t *testing.T, c client.Client, now time.Time) (*CoderRunReconciler, *prometheus.Registry) {
	t.Helper()
	registry := prometheus.NewRegistry()
	r := timestampReconciler(c, now)
	r.Metrics = NewRunRecorder(registry)
	return r, registry
}

// TestPhaseTransitionsRecordPerChange drives a run through the phase writes
// the reconciler itself performs (Pending→Claimed→Running→terminal) and
// checks each observed change records exactly one transition with the right
// from/to, and that re-patching an unchanged phase records nothing.
func TestPhaseTransitionsRecordPerChange(t *testing.T) {
	run := admissionRun("run", "local", courierv1alpha1.PhasePending)
	client := phaseClient(t, run)
	r, registry := patchReconciler(t, client, timestampClock)
	ctx := context.Background()

	advance := func(to courierv1alpha1.Phase) {
		before := run.DeepCopy()
		run.Status.Phase = to
		if err := r.patchStatus(ctx, before, run); err != nil {
			t.Fatalf("patchStatus(%s): %v", to, err)
		}
	}
	advance(courierv1alpha1.PhaseClaimed)
	advance(courierv1alpha1.PhaseRunning)
	advance(courierv1alpha1.PhaseVerifying)
	advance(courierv1alpha1.PhaseFailed)

	expect := map[[2]string]float64{
		{couriverb(courierv1alpha1.PhasePending), couriverb(courierv1alpha1.PhaseClaimed)}:   1,
		{couriverb(courierv1alpha1.PhaseClaimed), couriverb(courierv1alpha1.PhaseRunning)}:   1,
		{couriverb(courierv1alpha1.PhaseRunning), couriverb(courierv1alpha1.PhaseVerifying)}: 1,
		{couriverb(courierv1alpha1.PhaseVerifying), couriverb(courierv1alpha1.PhaseFailed)}:  1,
	}
	for edge, want := range expect {
		m := gatherMetric(t, registry, "courier_coderun_phase_transitions_total", map[string]string{
			"lane": "local", "mode": "resolve-issue", "from": edge[0], "to": edge[1],
		})
		if m.GetCounter().GetValue() != want {
			t.Fatalf("transition %v→%v = %v, want %v", edge[0], edge[1], m.GetCounter().GetValue(), want)
		}
	}

	// Re-patching an unchanged phase (the re-reconcile case) must not record
	// a new transition, and must not restamp PhaseEnteredAt — a restamp on
	// every re-reconcile would silently reset phase age.
	before := run.DeepCopy()
	enteredAt := run.Status.PhaseEnteredAt
	if err := r.patchStatus(ctx, before, run); err != nil {
		t.Fatalf("unchanged patchStatus: %v", err)
	}
	if run.Status.PhaseEnteredAt != enteredAt {
		t.Fatalf("unchanged re-patch restamped PhaseEnteredAt: %v → %v", enteredAt, run.Status.PhaseEnteredAt)
	}
	m := gatherMetric(t, registry, "courier_coderun_phase_transitions_total", map[string]string{
		"lane": "local", "mode": "resolve-issue", "from": "Verifying", "to": "Failed",
	})
	if m.GetCounter().GetValue() != 1 {
		t.Fatalf("re-reconcile double-counted a transition: %v", m.GetCounter().GetValue())
	}
}

func couriverb(p courierv1alpha1.Phase) string { return string(p) }

// TestPhaseDurationObservedOnLeavingPhase checks the duration histogram: a
// run with a durable PhaseEnteredAt observes now−PhaseEnteredAt for the phase
// it left; a pre-upgrade run without the marker records its transition but no
// fabricated duration.
func TestPhaseDurationObservedOnLeavingPhase(t *testing.T) {
	run := admissionRun("run", "local", courierv1alpha1.PhaseRunning)
	run.Status.PhaseEnteredAt = &metav1.Time{Time: timestampClock.Add(-10 * time.Minute)}
	client := phaseClient(t, run)
	r, registry := patchReconciler(t, client, timestampClock)

	before := run.DeepCopy()
	run.Status.Phase = courierv1alpha1.PhaseVerifying
	if err := r.patchStatus(context.Background(), before, run); err != nil {
		t.Fatalf("patchStatus: %v", err)
	}
	if count, sum := histogramSample(t, registry, "courier_coderun_phase_duration_seconds", map[string]string{
		"lane": "local", "mode": "resolve-issue", "phase": "Running",
	}); count != 1 || sum != 600 {
		t.Fatalf("phase duration = (count %d, sum %v), want (1, 600)", count, sum)
	}

	// A pre-upgrade run without the marker: transition recorded, no duration.
	old := admissionRun("old", "local", courierv1alpha1.PhaseRunning)
	client2 := phaseClient(t, old)
	r2, registry2 := patchReconciler(t, client2, timestampClock)
	before = old.DeepCopy()
	old.Status.Phase = courierv1alpha1.PhaseVerifying
	if err := r2.patchStatus(context.Background(), before, old); err != nil {
		t.Fatalf("patchStatus: %v", err)
	}
	if got := gaugeCounterNamed(t, registry2, "courier_coderun_phase_transitions_total", map[string]string{
		"lane": "local", "mode": "resolve-issue", "from": "Running", "to": "Verifying",
	}); got != 1 {
		t.Fatalf("transition = %v, want 1", got)
	}
	if count := histogramSampleCount(t, registry2, "courier_coderun_phase_duration_seconds", map[string]string{
		"lane": "local", "mode": "resolve-issue", "phase": "Running",
	}); count != 0 {
		t.Fatalf("phase duration sample count = %d, want 0 for a run without PhaseEnteredAt", count)
	}
}

// TestPhaseDurationPinsVerifyingAgainstStartedAt covers the issue-324
// acceptance regression: a run waits in Verifying and merges after a timed
// AwaitingReview interval. The Verifying histogram sample must be
// now−PhaseEnteredAt, never now−StartedAt (the executor may have started
// long before verification began), and the AwaitingReview interval must be
// measured from the marker restamped at the Verifying→AwaitingReview write.
func TestPhaseDurationPinsVerifyingAgainstStartedAt(t *testing.T) {
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Status.StartedAt = &metav1.Time{Time: timestampClock.Add(-30 * time.Minute)}
	run.Status.PhaseEnteredAt = &metav1.Time{Time: timestampClock.Add(-10 * time.Minute)}
	client := phaseClient(t, run)
	r, registry := patchReconciler(t, client, timestampClock)
	ctx := context.Background()

	// Verification passes; the run parks in AwaitingReview.
	before := run.DeepCopy()
	run.Status.Phase = courierv1alpha1.PhaseAwaitingReview
	if err := r.patchStatus(ctx, before, run); err != nil {
		t.Fatalf("patchStatus(AwaitingReview): %v", err)
	}
	if count, sum := histogramSample(t, registry, "courier_coderun_phase_duration_seconds", map[string]string{
		"lane": "local", "mode": "resolve-issue", "phase": "Verifying",
	}); count != 1 || sum != 600 {
		t.Fatalf("Verifying duration = (count %d, sum %v), want (1, 600); now−StartedAt would be 1800", count, sum)
	}

	// The merge lands after a timed AwaitingReview interval.
	r2 := timestampReconciler(client, timestampClock.Add(5*time.Minute))
	r2.Metrics = r.Metrics
	before = run.DeepCopy()
	run.Status.Phase = courierv1alpha1.PhaseDone
	if err := r2.patchStatus(ctx, before, run); err != nil {
		t.Fatalf("patchStatus(Done): %v", err)
	}
	if count, sum := histogramSample(t, registry, "courier_coderun_phase_duration_seconds", map[string]string{
		"lane": "local", "mode": "resolve-issue", "phase": "AwaitingReview",
	}); count != 1 || sum != 300 {
		t.Fatalf("AwaitingReview duration = (count %d, sum %v), want (1, 300)", count, sum)
	}
}

func gaugeCounterNamed(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	m := gatherMetric(t, reg, name, labels)
	if m.GetCounter() == nil {
		t.Fatalf("%s is not a counter", name)
	}
	return m.GetCounter().GetValue()
}

// TestPhaseEnteredAtStampedAndPersisted checks the durable marker: it is
// stamped on the first observed phase change, moves on every later change,
// and reaches the persisted status.
func TestPhaseEnteredAtStampedAndPersisted(t *testing.T) {
	run := admissionRun("run", "local", courierv1alpha1.PhasePending)
	client := phaseClient(t, run)
	r, _ := patchReconciler(t, client, timestampClock)
	ctx := context.Background()

	before := run.DeepCopy()
	run.Status.Phase = courierv1alpha1.PhaseClaimed
	if err := r.patchStatus(ctx, before, run); err != nil {
		t.Fatalf("patchStatus: %v", err)
	}
	if run.Status.PhaseEnteredAt == nil || !run.Status.PhaseEnteredAt.Time.Equal(timestampClock) {
		t.Fatalf("PhaseEnteredAt = %v, want %v", run.Status.PhaseEnteredAt, timestampClock)
	}

	// The marker moves on the next transition, never staying behind.
	advance := timestampClock.Add(5 * time.Minute)
	r.Now = func() time.Time { return advance }
	before = run.DeepCopy()
	run.Status.Phase = courierv1alpha1.PhaseRunning
	if err := r.patchStatus(ctx, before, run); err != nil {
		t.Fatalf("patchStatus: %v", err)
	}
	if run.Status.PhaseEnteredAt == nil || !run.Status.PhaseEnteredAt.Time.Equal(advance) {
		t.Fatalf("PhaseEnteredAt = %v, want %v after the second transition", run.Status.PhaseEnteredAt, advance)
	}

	var persisted courierv1alpha1.CoderRun
	if err := client.Get(ctx, admissionKey("run"), &persisted); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if persisted.Status.PhaseEnteredAt == nil || !persisted.Status.PhaseEnteredAt.Time.Equal(advance) {
		t.Fatalf("persisted PhaseEnteredAt = %v, want %v", persisted.Status.PhaseEnteredAt, advance)
	}
}

// TestVerificationOutcomesRecordedFromTransition checks the derived
// verification dispositions: green on AwaitingReview, red on Failed and
// HandedOff, unobservable on NeedsHuman, and no counting for Verifying exits
// that are not verification verdicts.
func TestVerificationOutcomesRecordedFromTransition(t *testing.T) {
	cases := []struct {
		to     courierv1alpha1.Phase
		result string
		want   bool
	}{
		{courierv1alpha1.PhaseAwaitingReview, "green", true},
		{courierv1alpha1.PhaseFailed, "red", true},
		{courierv1alpha1.PhaseHandedOff, "red", true},
		{courierv1alpha1.PhaseNeedsHuman, "unobservable", true},
		{courierv1alpha1.PhaseDone, "green", false},
	}
	for _, tc := range cases {
		t.Run(string(tc.to), func(t *testing.T) {
			run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
			client := phaseClient(t, run)
			r, registry := patchReconciler(t, client, timestampClock)
			before := run.DeepCopy()
			run.Status.Phase = tc.to
			if err := r.patchStatus(context.Background(), before, run); err != nil {
				t.Fatalf("patchStatus: %v", err)
			}
			if tc.want {
				if got := gaugeCounterNamed(t, registry, "courier_coderun_verification_outcomes_total", map[string]string{
					"lane": "local", "mode": "resolve-issue", "result": tc.result,
				}); got != 1 {
					t.Fatalf("verification outcome %s = %v, want 1", tc.result, got)
				}
			}
			// No other result series may appear for this exit.
			for _, result := range []string{"green", "red", "unobservable"} {
				if result == tc.result && tc.want {
					continue
				}
				if _, present := counterValueIfPresent(t, registry, "courier_coderun_verification_outcomes_total", map[string]string{
					"lane": "local", "mode": "resolve-issue", "result": result,
				}); present {
					t.Fatalf("result %s must not be recorded for a Verifying→%s exit", result, tc.to)
				}
			}
		})
	}
}

func counterValueIfPresent(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) (float64, bool) {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			if len(m.GetLabel()) != len(labels) {
				continue
			}
			match := true
			for _, lp := range m.GetLabel() {
				if labels[lp.GetName()] != lp.GetValue() {
					match = false
					break
				}
			}
			if match && m.GetCounter() != nil {
				return m.GetCounter().GetValue(), true
			}
		}
	}
	return 0, false
}

// TestInfraRestartsCounterRecordsDelta checks that a relaunch's charged
// Restarts delta lands on the counter, and a reset back to zero does not.
func TestInfraRestartsCounterRecordsDelta(t *testing.T) {
	run := admissionRun("run", "local", courierv1alpha1.PhaseClaimed)
	run.Status.Restarts = 1
	client := phaseClient(t, run)
	r, registry := patchReconciler(t, client, timestampClock)

	before := run.DeepCopy()
	run.Status.Restarts = 3
	if err := r.patchStatus(context.Background(), before, run); err != nil {
		t.Fatalf("patchStatus: %v", err)
	}
	if got := gaugeCounterNamed(t, registry, "courier_coderun_infra_restarts_total", map[string]string{
		"lane": "local", "mode": "resolve-issue",
	}); got != 2 {
		t.Fatalf("infra restarts = %v, want 2 (the delta)", got)
	}

	// A liveness reset back to zero never records a negative delta.
	before = run.DeepCopy()
	run.Status.Restarts = 0
	if err := r.patchStatus(context.Background(), before, run); err != nil {
		t.Fatalf("patchStatus: %v", err)
	}
	if got := gaugeCounterNamed(t, registry, "courier_coderun_infra_restarts_total", map[string]string{
		"lane": "local", "mode": "resolve-issue",
	}); got != 2 {
		t.Fatalf("infra restarts after reset = %v, want 2", got)
	}
}

// TestTerminalDiagnosticsRecordedOnce checks the diagnostic counter: a
// terminal run with a durable diagnostic counts its category, one without
// counts "unknown", and a re-reconcile of the same terminal phase counts
// nothing new.
func TestTerminalDiagnosticsRecordedOnce(t *testing.T) {
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Status.PR = "7"
	run.Status.TerminalDiagnostic = &courierv1alpha1.TerminalDiagnostic{
		Category: courierv1alpha1.TerminalDiagnosticCategoryVerifierRejection,
	}
	client := phaseClient(t, run)
	r, registry := patchReconciler(t, client, timestampClock)
	ctx := context.Background()

	if _, err := r.transitionTerminal(ctx, run, courierv1alpha1.PhaseFailed, "7", terminalLifecycleIntent{}, nil); err != nil {
		t.Fatalf("transitionTerminal: %v", err)
	}
	if got := gaugeCounterNamed(t, registry, "courier_coderun_terminal_diagnostics_total", map[string]string{
		"lane": "local", "mode": "resolve-issue", "category": "verifier-rejection",
	}); got != 1 {
		t.Fatalf("terminal diagnostics = %v, want 1", got)
	}

	// Re-reconciling the already-terminal run must not count it again.
	if _, err := r.transitionTerminal(ctx, run, courierv1alpha1.PhaseFailed, "7", terminalLifecycleIntent{}, nil); err != nil {
		t.Fatalf("second transitionTerminal: %v", err)
	}
	if got := gaugeCounterNamed(t, registry, "courier_coderun_terminal_diagnostics_total", map[string]string{
		"lane": "local", "mode": "resolve-issue", "category": "verifier-rejection",
	}); got != 1 {
		t.Fatalf("terminal diagnostics after re-reconcile = %v, want 1", got)
	}

	// A terminal run without a diagnostic counts "unknown".
	plain := admissionRun("plain", "local", courierv1alpha1.PhaseVerifying)
	plain.Status.PR = "8"
	clientPlain := phaseClient(t, plain)
	rPlain, registryPlain := patchReconciler(t, clientPlain, timestampClock)
	if _, err := rPlain.transitionTerminal(ctx, plain, courierv1alpha1.PhaseFailed, "8", terminalLifecycleIntent{}, nil); err != nil {
		t.Fatalf("transitionTerminal(plain): %v", err)
	}
	if got := gaugeCounterNamed(t, registryPlain, "courier_coderun_terminal_diagnostics_total", map[string]string{
		"lane": "local", "mode": "resolve-issue", "category": "unknown",
	}); got != 1 {
		t.Fatalf("terminal diagnostics unknown = %v, want 1", got)
	}
}

// TestTokenDeltasRecordedFromTelemetryPatch checks the token counter's delta
// path: telemetry landing at terminal records the full amounts exactly once,
// a later growth records only the delta, and an identical re-patch records
// nothing. The derived Total is never emitted.
func TestTokenDeltasRecordedFromTelemetryPatch(t *testing.T) {
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Status.PR = "7"
	client := phaseClient(t, run)
	r, registry := patchReconciler(t, client, timestampClock)
	ctx := context.Background()

	_, err := r.transitionTerminal(ctx, run, courierv1alpha1.PhaseFailed, "7", terminalLifecycleIntent{},
		&courierv1alpha1.RunTelemetry{Tokens: &courierv1alpha1.TokenUsage{Input: 100, Output: 50, Reasoning: 10, CacheRead: 5}})
	if err != nil {
		t.Fatalf("transitionTerminal: %v", err)
	}
	want := map[string]float64{"input": 100, "output": 50, "reasoning": 10, "cache-read": 5}
	for kind, value := range want {
		if got := gaugeCounterNamed(t, registry, "courier_coderun_tokens_total", map[string]string{
			"lane": "local", "mode": "resolve-issue", "kind": kind,
		}); got != value {
			t.Fatalf("tokens kind %s = %v, want %v", kind, got, value)
		}
	}
	if _, present := counterValueIfPresent(t, registry, "courier_coderun_tokens_total", map[string]string{
		"lane": "local", "mode": "resolve-issue", "kind": "total",
	}); present {
		t.Fatal("the derived token Total must never be emitted")
	}

	// A later telemetry patch records only the grown delta.
	before := run.DeepCopy()
	run.Status.Telemetry.Tokens.Input += 20
	run.Status.Telemetry.Tokens.CacheWrite = 30
	if err := r.patchStatus(ctx, before, run); err != nil {
		t.Fatalf("patchStatus: %v", err)
	}
	if got := gaugeCounterNamed(t, registry, "courier_coderun_tokens_total", map[string]string{
		"lane": "local", "mode": "resolve-issue", "kind": "input",
	}); got != 120 {
		t.Fatalf("tokens input after delta = %v, want 120", got)
	}
	if got := gaugeCounterNamed(t, registry, "courier_coderun_tokens_total", map[string]string{
		"lane": "local", "mode": "resolve-issue", "kind": "cache-write",
	}); got != 30 {
		t.Fatalf("tokens cache-write = %v, want 30", got)
	}
	if got := gaugeCounterNamed(t, registry, "courier_coderun_tokens_total", map[string]string{
		"lane": "local", "mode": "resolve-issue", "kind": "output",
	}); got != 50 {
		t.Fatalf("tokens output after unchanged re-patch = %v, want 50", got)
	}

	// An identical re-patch records nothing.
	before = run.DeepCopy()
	if err := r.patchStatus(ctx, before, run); err != nil {
		t.Fatalf("identical patchStatus: %v", err)
	}
	if got := gaugeCounterNamed(t, registry, "courier_coderun_tokens_total", map[string]string{
		"lane": "local", "mode": "resolve-issue", "kind": "input",
	}); got != 120 {
		t.Fatalf("tokens input after identical re-patch = %v, want 120", got)
	}
}

// TestSpendFieldsPatchWithoutDoubleCount checks the #960 spend fields on the
// same delta path: a spend-only telemetry change persists but records no token
// delta, a replacement summary never re-adds what it already counted, and an
// unchanged re-patch (the restart re-read) records nothing.
func TestSpendFieldsPatchWithoutDoubleCount(t *testing.T) {
	run := admissionRun("run", "local", courierv1alpha1.PhaseVerifying)
	run.Status.PR = "7"
	client := phaseClient(t, run)
	r, registry := patchReconciler(t, client, timestampClock)
	ctx := context.Background()

	telemetry := &courierv1alpha1.RunTelemetry{
		ModelCalls: 3,
		Tokens:     &courierv1alpha1.TokenUsage{Input: 100, Output: 50},
		SpendState: courierv1alpha1.SpendStateUnknown,
	}
	if _, err := r.transitionTerminal(ctx, run, courierv1alpha1.PhaseFailed, "7", terminalLifecycleIntent{}, telemetry); err != nil {
		t.Fatalf("transitionTerminal: %v", err)
	}
	if got := gaugeCounterNamed(t, registry, "courier_coderun_tokens_total", map[string]string{
		"lane": "local", "mode": "resolve-issue", "kind": "input",
	}); got != 100 {
		t.Fatalf("tokens input = %v, want 100", got)
	}

	// A spend-only growth (gateway spend arrived late) patches status but
	// moves no token counter.
	before := run.DeepCopy()
	run.Status.Telemetry.SpendState = courierv1alpha1.SpendStateReported
	run.Status.Telemetry.SpendUSD = "0.25"
	if err := r.patchStatus(ctx, before, run); err != nil {
		t.Fatalf("patchStatus: %v", err)
	}
	if got := gaugeCounterNamed(t, registry, "courier_coderun_tokens_total", map[string]string{
		"lane": "local", "mode": "resolve-issue", "kind": "input",
	}); got != 100 {
		t.Fatalf("tokens input after spend-only patch = %v, want 100 (spend is not tokens)", got)
	}

	// A replacement summary that shrinks the token sums subtracts nothing
	// and adds nothing beyond the delta; the counters never double-count.
	before = run.DeepCopy()
	run.Status.Telemetry = &courierv1alpha1.RunTelemetry{
		ModelCalls: 1,
		Tokens:     &courierv1alpha1.TokenUsage{Input: 40, Output: 10},
		SpendState: courierv1alpha1.SpendStateReported,
		SpendUSD:   "0.01",
	}
	if err := r.patchStatus(ctx, before, run); err != nil {
		t.Fatalf("replacement patchStatus: %v", err)
	}
	if got := gaugeCounterNamed(t, registry, "courier_coderun_tokens_total", map[string]string{
		"lane": "local", "mode": "resolve-issue", "kind": "input",
	}); got != 100 {
		t.Fatalf("tokens input after replacement = %v, want 100 (a smaller replacement re-adds nothing)", got)
	}

	// An identical re-patch — the shape of a re-reconcile or an operator
	// restart re-reading the same persisted status — records nothing.
	before = run.DeepCopy()
	if err := r.patchStatus(ctx, before, run); err != nil {
		t.Fatalf("identical patchStatus: %v", err)
	}
	if got := gaugeCounterNamed(t, registry, "courier_coderun_tokens_total", map[string]string{
		"lane": "local", "mode": "resolve-issue", "kind": "input",
	}); got != 100 {
		t.Fatalf("tokens input after identical re-patch = %v, want 100", got)
	}
}

// TestLifecycleReportOutcomesRecordedPerAttempt checks the five report
// outcomes, counted from the source identity the report is published under,
// and that each attempt resolves to exactly one counted outcome (a settled
// report never re-enters the publish path, so re-reconciles never recount).
func TestLifecycleReportOutcomesRecordedPerAttempt(t *testing.T) {
	cases := []struct {
		name      string
		reportErr error
		result    string
	}{
		{"published", nil, "published"},
		{"superseded", source.ErrSuperseded, "superseded"},
		{"unsupported", source.ErrUnsupportedOutcome, "unsupported"},
		{"retryable", errors.New("transient source failure"), "retryable"},
		{"permanent-refusal", source.ErrPermanentRefusal, "permanent-refusal"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			run := admissionRun("run", "local", courierv1alpha1.PhaseFailed)
			run.Status.PR = "7"
			run.Status.FinishedAt = &metav1.Time{Time: timestampClock}
			run.Status.Conditions = append(run.Status.Conditions, metav1.Condition{
				Type:               courierv1alpha1.ConditionLifecycleReported,
				Status:             metav1.ConditionFalse,
				Reason:             lifecycleReportPendingReason,
				LastTransitionTime: metav1.NewTime(timestampClock),
			})
			src := &admissionSource{reportErr: tc.reportErr}
			client := phaseClient(t, run)
			r, registry := patchReconciler(t, client, timestampClock)
			r.Sources = NewSourceRegistry(map[string]source.Adapter{"test": src})

			if _, err := r.publishTerminalLifecycle(context.Background(), run, src, sourceWorkItemForTest(t, run), run.Status.Phase, terminalLifecycleIntent{}); err != nil {
				t.Fatalf("publishTerminalLifecycle: %v", err)
			}
			if got := gaugeCounterNamed(t, registry, "courier_source_lifecycle_report_outcomes_total", map[string]string{
				"source": "test", "lane": "local", "mode": "resolve-issue", "result": tc.result,
			}); got != 1 {
				t.Fatalf("lifecycle outcome %s = %v, want 1", tc.result, got)
			}

			// One attempt resolves to one counted outcome; a re-attempt is a
			// distinct attempt and counts again. A settled report never
			// re-enters publishTerminalLifecycle: the reconcile gates skip a
			// run whose LifecycleReported is positively settled, so
			// re-reconciles never double-count.
			if _, err := r.publishTerminalLifecycle(context.Background(), run, src, sourceWorkItemForTest(t, run), run.Status.Phase, terminalLifecycleIntent{}); err != nil {
				t.Fatalf("second publishTerminalLifecycle: %v", err)
			}
			if got := gaugeCounterNamed(t, registry, "courier_source_lifecycle_report_outcomes_total", map[string]string{
				"source": "test", "lane": "local", "mode": "resolve-issue", "result": tc.result,
			}); got != 2 {
				t.Fatalf("lifecycle outcome %s after re-attempt = %v, want 2", tc.result, got)
			}
		})
	}
}

func sourceWorkItemForTest(t *testing.T, run *courierv1alpha1.CoderRun) source.WorkItem {
	t.Helper()
	item, err := sourceWorkItem(run)
	if err != nil {
		t.Fatalf("sourceWorkItem: %v", err)
	}
	return item
}

// TestTerminalCollectorReportsBacklog checks the scrape-time backlog gauges on
// the merged collector: the per-phase count of retained terminal runs, the
// per-lane count of terminal runs whose lifecycle report has not settled, and
// the age of the oldest unsettled run from FinishedAt — with runs lacking
// FinishedAt skipped for age and settled runs excluded from the pending gauges.
// The age half is published from the same list but is pinned elsewhere.
func TestTerminalCollectorReportsBacklog(t *testing.T) {
	now := timestampClock
	settled := withLifecycleSettled(terminalReapRun("settled", courierv1alpha1.PhaseFailed, now.Add(-3*time.Hour)))
	pendingAged := withLifecycleReported(admissionRun("pending-aged", "local", courierv1alpha1.PhaseNeedsHuman), metav1.ConditionFalse, lifecycleReportPendingReason)
	pendingAged.Status.FinishedAt = &metav1.Time{Time: now.Add(-2 * time.Hour)}
	pendingNoFinish := withLifecycleReported(admissionRun("pending-nofinish", "cloud", courierv1alpha1.PhaseAwaitingReview), metav1.ConditionFalse, lifecycleReportPendingReason)
	running := admissionRun("running", "local", courierv1alpha1.PhaseRunning)

	c := phaseClient(t, settled, pendingAged, pendingNoFinish, running)
	collector := NewTerminalCollector(c)
	collector.now = func() time.Time { return now }

	registry := prometheus.NewRegistry()
	registry.MustRegister(collector)

	if got := gaugeValue(t, gatherMetric(t, registry, "courier_coderuns_awaiting_reap", map[string]string{"phase": "Failed"}), "courier_coderuns_awaiting_reap"); got != 1 {
		t.Fatalf("awaiting reap Failed = %v, want 1", got)
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_coderuns_awaiting_reap", map[string]string{"phase": "NeedsHuman"}), "courier_coderuns_awaiting_reap"); got != 1 {
		t.Fatalf("awaiting reap NeedsHuman = %v, want 1", got)
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_coderuns_lifecycle_pending", map[string]string{"lane": "local"}), "courier_coderuns_lifecycle_pending"); got != 1 {
		t.Fatalf("lifecycle pending local = %v, want 1 (the settled run is excluded)", got)
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_coderuns_lifecycle_pending", map[string]string{"lane": "cloud"}), "courier_coderuns_lifecycle_pending"); got != 1 {
		t.Fatalf("lifecycle pending cloud = %v, want 1", got)
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_coderuns_lifecycle_pending_oldest_age_seconds", map[string]string{"lane": "local"}), "courier_coderuns_lifecycle_pending_oldest_age_seconds"); got != (2 * time.Hour).Seconds() {
		t.Fatalf("oldest pending age local = %v, want %v", got, (2 * time.Hour).Seconds())
	}
	if _, present := gaugeValueIfPresent(t, registry, "courier_coderuns_lifecycle_pending_oldest_age_seconds", map[string]string{"lane": "cloud"}); present {
		t.Fatal("a pending run without FinishedAt must be skipped for the oldest-age gauge")
	}
}

// A lane collector scoped to one deployment's namespaces counts only that
// namespace's runs and seeds only its lanes; the unscoped default counts the
// whole cluster.
func TestLaneCollectorScopedToNamespace(t *testing.T) {
	local := admissionLane("local", 2)
	cloud := admissionLane("cloud", 1)
	cloud.Namespace = "foreign-ns"
	localClaimed := admissionRun("local-claimed", "local", courierv1alpha1.PhaseClaimed)
	localPending := admissionRun("local-pending", "local", courierv1alpha1.PhasePending)
	foreignClaimed := admissionRun("foreign-claimed", "cloud", courierv1alpha1.PhaseClaimed)
	foreignClaimed.Namespace = "foreign-ns"
	foreignPending := admissionRun("foreign-pending", "cloud", courierv1alpha1.PhasePending)
	foreignPending.Namespace = "foreign-ns"

	c := phaseClient(t, local, cloud, localClaimed, localPending, foreignClaimed, foreignPending)
	now := func() time.Time { return timestampClock }

	scoped := NewLaneCollector(c, "default")
	scoped.now = now
	scopedRegistry := prometheus.NewRegistry()
	scopedRegistry.MustRegister(scoped)
	if got := gaugeValue(t, gatherMetric(t, scopedRegistry, "courier_coderuns_in_flight", map[string]string{"lane": "local"}), "courier_coderuns_in_flight"); got != 1 {
		t.Fatalf("scoped in-flight local = %v, want 1", got)
	}
	if got := gaugeValue(t, gatherMetric(t, scopedRegistry, "courier_lane_reservations", map[string]string{"lane": "local"}), "courier_lane_reservations"); got != 2 {
		t.Fatalf("scoped reservations local = %v, want 2 (Claimed + Pending)", got)
	}
	if got := gaugeValue(t, gatherMetric(t, scopedRegistry, "courier_coderuns_pending", map[string]string{"lane": "local"}), "courier_coderuns_pending"); got != 1 {
		t.Fatalf("scoped pending local = %v, want 1", got)
	}
	if _, present := gaugeValueIfPresent(t, scopedRegistry, "courier_coderuns_in_flight", map[string]string{"lane": "cloud"}); present {
		t.Fatal("scoped collector must not count a foreign namespace's runs")
	}
	if _, present := gaugeValueIfPresent(t, scopedRegistry, "courier_coderuns_pending", map[string]string{"lane": "cloud"}); present {
		t.Fatal("scoped collector must not count a foreign namespace's pending runs")
	}
	if _, present := gaugeValueIfPresent(t, scopedRegistry, "courier_lane_suspended", map[string]string{"lane": "cloud"}); present {
		t.Fatal("scoped collector must not seed a foreign namespace's lane")
	}
	if _, present := gaugeValueIfPresent(t, scopedRegistry, "courier_lane_concurrency", map[string]string{"lane": "cloud"}); present {
		t.Fatal("scoped collector must not seed a foreign namespace's lane concurrency")
	}

	unscoped := NewLaneCollector(c)
	unscoped.now = now
	unscopedRegistry := prometheus.NewRegistry()
	unscopedRegistry.MustRegister(unscoped)
	if got := gaugeValue(t, gatherMetric(t, unscopedRegistry, "courier_coderuns_in_flight", map[string]string{"lane": "local"}), "courier_coderuns_in_flight"); got != 1 {
		t.Fatalf("unscoped in-flight local = %v, want 1", got)
	}
	if got := gaugeValue(t, gatherMetric(t, unscopedRegistry, "courier_coderuns_in_flight", map[string]string{"lane": "cloud"}), "courier_coderuns_in_flight"); got != 1 {
		t.Fatalf("unscoped in-flight cloud = %v, want 1", got)
	}
	if got := gaugeValue(t, gatherMetric(t, unscopedRegistry, "courier_coderuns_pending", map[string]string{"lane": "cloud"}), "courier_coderuns_pending"); got != 1 {
		t.Fatalf("unscoped pending cloud = %v, want 1", got)
	}
	if got := gaugeValue(t, gatherMetric(t, unscopedRegistry, "courier_lane_concurrency", map[string]string{"lane": "cloud"}), "courier_lane_concurrency"); got != 1 {
		t.Fatalf("unscoped lane concurrency cloud = %v, want 1", got)
	}
}

// TestLaneCollectorScopedReportsOperatorNamespaceLanes covers the bootstrap
// wiring (#837): a LaneProfile consulted in the operator namespace, outside
// the owned run namespaces, still seeds every lane gauge at zero, so a
// bootstrap-managed lane is reported instead of looking unscheduled. The run
// scope stays narrow — the operator namespace's runs are not counted — and a
// namespace outside the consulted scope stays invisible.
func TestLaneCollectorScopedReportsOperatorNamespaceLanes(t *testing.T) {
	local := admissionLane("local", 2)
	bootstrap := admissionLane("bootstrap", 3)
	bootstrap.Namespace = "operator-ns"
	foreign := admissionLane("foreign", 4)
	foreign.Namespace = "foreign-ns"
	localRunning := admissionRun("local-running", "local", courierv1alpha1.PhaseRunning)
	bootstrapRunning := admissionRun("bootstrap-running", "bootstrap", courierv1alpha1.PhaseRunning)
	bootstrapRunning.Namespace = "operator-ns"

	c := phaseClient(t, local, bootstrap, foreign, localRunning, bootstrapRunning)
	collector := NewLaneCollectorScoped(c, []string{"default"}, []string{"default", "operator-ns"})
	collector.now = func() time.Time { return timestampClock }
	registry := prometheus.NewRegistry()
	registry.MustRegister(collector)

	if got := gaugeValue(t, gatherMetric(t, registry, "courier_lane_concurrency", map[string]string{"lane": "bootstrap"}), "courier_lane_concurrency"); got != 3 {
		t.Fatalf("concurrency bootstrap = %v, want 3", got)
	}
	for name, want := range map[string]float64{
		"courier_coderuns_in_flight": 0,
		"courier_lane_suspended":     0,
		"courier_lane_reservations":  0,
		"courier_coderuns_pending":   0,
	} {
		if got := gaugeValue(t, gatherMetric(t, registry, name, map[string]string{"lane": "bootstrap"}), name); got != want {
			t.Fatalf("%s bootstrap = %v, want %v (seeded zero for an operator-namespace lane)", name, got, want)
		}
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_coderuns_in_flight", map[string]string{"lane": "local"}), "courier_coderuns_in_flight"); got != 1 {
		t.Fatalf("in-flight local = %v, want 1", got)
	}
	// The widened lane scope does not widen the run scope: the run in the
	// operator namespace is outside the owned run namespaces and uncounted.
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_coderuns_in_flight", map[string]string{"lane": "bootstrap"}), "courier_coderuns_in_flight"); got != 0 {
		t.Fatalf("in-flight bootstrap = %v, want 0 (runs stay scoped to the owned run namespaces)", got)
	}
	// A side-by-side deployment's namespace is in neither scope.
	for _, name := range []string{"courier_lane_concurrency", "courier_lane_suspended", "courier_coderuns_in_flight"} {
		if _, present := gaugeValueIfPresent(t, registry, name, map[string]string{"lane": "foreign"}); present {
			t.Fatalf("%s present for a foreign namespace's lane, want absent", name)
		}
	}
}

// TestLaneCollectorDedupesLaneProfilesByName pins the shared-name rule: lane
// labels carry only the name, so one name listed from several consulted
// namespaces seeds exactly one sample per gauge, and the consult-order-first
// copy is authoritative — first the owned run namespaces in scope order, then
// the operator namespace — the same copies the lane resolutions of runs in
// those namespaces read.
func TestLaneCollectorDedupesLaneProfilesByName(t *testing.T) {
	runSide := admissionLane("shared", 5)
	secondOwned := admissionLane("shared", 7)
	secondOwned.Namespace = "runs-b"
	operatorSide := admissionLane("shared", 9)
	operatorSide.Namespace = "operator-ns"
	operatorSide.Annotations = map[string]string{courierv1alpha1.SuspendAnnotation: "true"}

	c := phaseClient(t, runSide, secondOwned, operatorSide)
	collector := NewLaneCollectorScoped(c, []string{"default", "runs-b"}, []string{"default", "runs-b", "operator-ns"})
	collector.now = func() time.Time { return timestampClock }
	registry := prometheus.NewRegistry()
	registry.MustRegister(collector)

	if got := gaugeValue(t, gatherMetric(t, registry, "courier_lane_concurrency", map[string]string{"lane": "shared"}), "courier_lane_concurrency"); got != 5 {
		t.Fatalf("concurrency shared = %v, want 5 (the run-namespace copy wins)", got)
	}
	if got := gaugeValue(t, gatherMetric(t, registry, "courier_lane_suspended", map[string]string{"lane": "shared"}), "courier_lane_suspended"); got != 0 {
		t.Fatalf("suspended shared = %v, want 0 (the run-namespace copy wins)", got)
	}

	count := func(name string) int {
		families, err := registry.Gather()
		if err != nil {
			t.Fatalf("gather: %v", err)
		}
		n := 0
		for _, f := range families {
			if f.GetName() != name {
				continue
			}
			for _, m := range f.GetMetric() {
				for _, lp := range m.GetLabel() {
					if lp.GetName() == "lane" && lp.GetValue() == "shared" {
						n++
					}
				}
			}
		}
		return n
	}
	for _, name := range []string{
		"courier_coderuns_in_flight",
		"courier_lane_suspended",
		"courier_lane_concurrency",
		"courier_lane_reservations",
		"courier_coderuns_pending",
	} {
		if n := count(name); n != 1 {
			t.Fatalf("%s has %d samples for the shared lane, want exactly 1", name, n)
		}
	}
}

// TestLaneCollectorLaneProfileListFailureScoped keeps the scrape-error
// posture (#837): a failed LaneProfile read in the widened lane scope
// increments the dedicated counter instead of dropping the scrape or
// panicking, while CoderRun reads still succeed.
func TestLaneCollectorLaneProfileListFailureScoped(t *testing.T) {
	base := phaseClient(t, admissionRun("local-running", "local", courierv1alpha1.PhaseRunning))
	withWatch, ok := base.(client.WithWatch)
	if !ok {
		t.Fatal("fake client does not implement client.WithWatch")
	}
	failing := interceptor.NewClient(withWatch, interceptor.Funcs{
		List: func(_ context.Context, _ client.WithWatch, list client.ObjectList, _ ...client.ListOption) error {
			if _, ok := list.(*courierv1alpha1.LaneProfileList); ok {
				return errors.New("lane profile list failed")
			}
			return nil
		},
	})

	registry := prometheus.NewRegistry()
	registry.MustRegister(NewLaneCollectorScoped(failing, []string{"default"}, []string{"default", "operator-ns"}))

	m := gatherMetric(t, registry, "courier_metrics_scrape_errors_total", map[string]string{})
	if m.GetCounter() == nil || m.GetCounter().GetValue() != 1 {
		t.Fatalf("courier_metrics_scrape_errors_total = %v, want 1", m.GetCounter())
	}
}

// staticManagedLanes returns a managedLanes resolver pinned to one name set,
// the stand-in for a live bootstrap provider read.
func staticManagedLanes(names ...string) func(context.Context) (map[string]bool, error) {
	set := make(map[string]bool, len(names))
	for _, name := range names {
		set[name] = true
	}
	return func(context.Context) (map[string]bool, error) {
		return set, nil
	}
}

// TestLaneCollectorFiltersSharedOperatorNamespaceToManagedLanes pins the
// side-by-side rule (#837): two bootstrap-configured releases share
// POD_NAMESPACE but own disjoint run namespaces and manage distinct bootstrap
// lanes. Each collector seeds only its own managed lanes from the shared
// namespace — never its neighbor's — while its owned run-namespace pages
// stay unfiltered, even for a name the managed set does not list.
func TestLaneCollectorFiltersSharedOperatorNamespaceToManagedLanes(t *testing.T) {
	legacy := admissionLane("legacy-lane", 2)
	legacy.Namespace = "courier-system"
	native := admissionLane("native-lane", 7)
	native.Namespace = "courier-system"
	// An owned run-namespace profile whose name is in neither managed set:
	// owned pages are never filtered.
	unmanaged := admissionLane("unmanaged", 4)
	unmanaged.Namespace = "runs-v1"

	c := phaseClient(t, legacy, native, unmanaged)
	now := func() time.Time { return timestampClock }

	v1 := NewLaneCollectorManaged(c, []string{"runs-v1"}, []string{"runs-v1", "courier-system"}, staticManagedLanes("legacy-lane"))
	v1.now = now
	v1Registry := prometheus.NewRegistry()
	v1Registry.MustRegister(v1)
	if got := gaugeValue(t, gatherMetric(t, v1Registry, "courier_lane_concurrency", map[string]string{"lane": "legacy-lane"}), "courier_lane_concurrency"); got != 2 {
		t.Fatalf("concurrency legacy-lane = %v, want 2", got)
	}
	if _, present := gaugeValueIfPresent(t, v1Registry, "courier_lane_concurrency", map[string]string{"lane": "native-lane"}); present {
		t.Fatal("shared operator namespace leaked the neighbor's native-lane into the v1 release")
	}
	if got := gaugeValue(t, gatherMetric(t, v1Registry, "courier_lane_concurrency", map[string]string{"lane": "unmanaged"}), "courier_lane_concurrency"); got != 4 {
		t.Fatalf("concurrency unmanaged = %v, want 4 (owned run-namespace pages stay unfiltered)", got)
	}

	nativeRelease := NewLaneCollectorManaged(c, []string{"runs-native"}, []string{"runs-native", "courier-system"}, staticManagedLanes("native-lane"))
	nativeRelease.now = now
	nativeRegistry := prometheus.NewRegistry()
	nativeRegistry.MustRegister(nativeRelease)
	if got := gaugeValue(t, gatherMetric(t, nativeRegistry, "courier_lane_concurrency", map[string]string{"lane": "native-lane"}), "courier_lane_concurrency"); got != 7 {
		t.Fatalf("concurrency native-lane = %v, want 7", got)
	}
	for _, lane := range []string{"legacy-lane", "unmanaged"} {
		if _, present := gaugeValueIfPresent(t, nativeRegistry, "courier_lane_concurrency", map[string]string{"lane": lane}); present {
			t.Fatalf("the native release advertised %s, want absent", lane)
		}
	}
}

// TestLaneCollectorManagedLanesFailure pins the scrape-error posture for the
// managed-lane filter (#837): a failed provider read counts as a scrape
// failure instead of emitting a half-truth lane set, and no lane series are
// seeded from it.
func TestLaneCollectorManagedLanesFailure(t *testing.T) {
	c := phaseClient(t, admissionRun("local-running", "local", courierv1alpha1.PhaseRunning))
	failing := func(context.Context) (map[string]bool, error) {
		return nil, errors.New("bootstrap provider failed")
	}

	registry := prometheus.NewRegistry()
	registry.MustRegister(NewLaneCollectorManaged(c, []string{"default"}, []string{"default", "courier-system"}, failing))

	m := gatherMetric(t, registry, "courier_metrics_scrape_errors_total", map[string]string{})
	if m.GetCounter() == nil || m.GetCounter().GetValue() != 1 {
		t.Fatalf("courier_metrics_scrape_errors_total = %v, want 1", m.GetCounter())
	}
	if _, present := gaugeValueIfPresent(t, registry, "courier_lane_concurrency", map[string]string{"lane": "local"}); present {
		t.Fatal("a failed managed-lane read must not seed lane series")
	}
}

// The terminal collector scoped to one namespace reports only that namespace's
// oldest terminal run on the age half; the unscoped default sees the whole
// cluster's oldest.
func TestTerminalCollectorAgeScopedToNamespace(t *testing.T) {
	now := timestampClock
	owned := terminalReapRun("owned-failed", courierv1alpha1.PhaseFailed, now.Add(-3*time.Hour))
	foreign := terminalReapRun("foreign-failed", courierv1alpha1.PhaseFailed, now.Add(-5*time.Hour))
	foreign.Namespace = "foreign-ns"

	c := phaseClient(t, owned, foreign)

	scoped := NewTerminalCollector(c, "default")
	scoped.now = func() time.Time { return now }
	scopedRegistry := prometheus.NewRegistry()
	scopedRegistry.MustRegister(scoped)
	if got := gaugeValue(t, gatherMetric(t, scopedRegistry, "courier_coderuns_oldest_terminal_age_seconds", map[string]string{"phase": "Failed"}), "courier_coderuns_oldest_terminal_age_seconds"); got != (3 * time.Hour).Seconds() {
		t.Fatalf("scoped oldest Failed = %v, want %v", got, (3 * time.Hour).Seconds())
	}

	unscoped := NewTerminalCollector(c)
	unscoped.now = func() time.Time { return now }
	unscopedRegistry := prometheus.NewRegistry()
	unscopedRegistry.MustRegister(unscoped)
	if got := gaugeValue(t, gatherMetric(t, unscopedRegistry, "courier_coderuns_oldest_terminal_age_seconds", map[string]string{"phase": "Failed"}), "courier_coderuns_oldest_terminal_age_seconds"); got != (5 * time.Hour).Seconds() {
		t.Fatalf("unscoped oldest Failed = %v, want %v", got, (5 * time.Hour).Seconds())
	}
}

// The terminal collector scoped to one namespace reports only that namespace's
// terminal runs on the backlog half; the unscoped default reports both.
func TestTerminalCollectorBacklogScopedToNamespace(t *testing.T) {
	now := timestampClock
	owned := withLifecycleReported(admissionRun("owned-pending", "local", courierv1alpha1.PhaseNeedsHuman), metav1.ConditionFalse, lifecycleReportPendingReason)
	owned.Status.FinishedAt = &metav1.Time{Time: now.Add(-2 * time.Hour)}
	foreign := withLifecycleReported(admissionRun("foreign-pending", "cloud", courierv1alpha1.PhaseNeedsHuman), metav1.ConditionFalse, lifecycleReportPendingReason)
	foreign.Namespace = "foreign-ns"
	foreign.Status.FinishedAt = &metav1.Time{Time: now.Add(-5 * time.Hour)}

	c := phaseClient(t, owned, foreign)

	scoped := NewTerminalCollector(c, "default")
	scoped.now = func() time.Time { return now }
	scopedRegistry := prometheus.NewRegistry()
	scopedRegistry.MustRegister(scoped)
	if got := gaugeValue(t, gatherMetric(t, scopedRegistry, "courier_coderuns_awaiting_reap", map[string]string{"phase": "NeedsHuman"}), "courier_coderuns_awaiting_reap"); got != 1 {
		t.Fatalf("scoped awaiting reap NeedsHuman = %v, want 1", got)
	}
	if got := gaugeValue(t, gatherMetric(t, scopedRegistry, "courier_coderuns_lifecycle_pending", map[string]string{"lane": "local"}), "courier_coderuns_lifecycle_pending"); got != 1 {
		t.Fatalf("scoped lifecycle pending local = %v, want 1", got)
	}
	if got := gaugeValue(t, gatherMetric(t, scopedRegistry, "courier_coderuns_lifecycle_pending_oldest_age_seconds", map[string]string{"lane": "local"}), "courier_coderuns_lifecycle_pending_oldest_age_seconds"); got != (2 * time.Hour).Seconds() {
		t.Fatalf("scoped oldest pending age local = %v, want %v", got, (2 * time.Hour).Seconds())
	}
	if _, present := gaugeValueIfPresent(t, scopedRegistry, "courier_coderuns_lifecycle_pending", map[string]string{"lane": "cloud"}); present {
		t.Fatal("scoped collector must not count a foreign namespace's pending report")
	}

	unscoped := NewTerminalCollector(c)
	unscoped.now = func() time.Time { return now }
	unscopedRegistry := prometheus.NewRegistry()
	unscopedRegistry.MustRegister(unscoped)
	if got := gaugeValue(t, gatherMetric(t, unscopedRegistry, "courier_coderuns_awaiting_reap", map[string]string{"phase": "NeedsHuman"}), "courier_coderuns_awaiting_reap"); got != 2 {
		t.Fatalf("unscoped awaiting reap NeedsHuman = %v, want 2", got)
	}
	if got := gaugeValue(t, gatherMetric(t, unscopedRegistry, "courier_coderuns_lifecycle_pending", map[string]string{"lane": "local"}), "courier_coderuns_lifecycle_pending"); got != 1 {
		t.Fatalf("unscoped lifecycle pending local = %v, want 1", got)
	}
	if got := gaugeValue(t, gatherMetric(t, unscopedRegistry, "courier_coderuns_lifecycle_pending", map[string]string{"lane": "cloud"}), "courier_coderuns_lifecycle_pending"); got != 1 {
		t.Fatalf("unscoped lifecycle pending cloud = %v, want 1", got)
	}
	if got := gaugeValue(t, gatherMetric(t, unscopedRegistry, "courier_coderuns_lifecycle_pending_oldest_age_seconds", map[string]string{"lane": "cloud"}), "courier_coderuns_lifecycle_pending_oldest_age_seconds"); got != (5 * time.Hour).Seconds() {
		t.Fatalf("unscoped oldest pending age cloud = %v, want %v", got, (5 * time.Hour).Seconds())
	}
}

// TestTerminalCollectorSharesOneListAcrossHalves pins the consolidation (#854):
// one Collect() lists CoderRuns once per owned namespace — two namespaces, two
// lists — and both the age and backlog halves report the runs of every owned
// namespace from that single snapshot. The unscoped default lists the whole
// cluster exactly once.
func TestTerminalCollectorSharesOneListAcrossHalves(t *testing.T) {
	now := timestampClock
	owned := terminalReapRun("owned-failed", courierv1alpha1.PhaseFailed, now.Add(-3*time.Hour))
	neighbor := terminalReapRun("neighbor-failed", courierv1alpha1.PhaseFailed, now.Add(-1*time.Hour))
	neighbor.Namespace = "runs-b"

	base := phaseClient(t, owned, neighbor)
	withWatch, ok := base.(client.WithWatch)
	if !ok {
		t.Fatal("fake client does not implement client.WithWatch")
	}
	var runLists int
	counting := interceptor.NewClient(withWatch, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, objList client.ObjectList, opts ...client.ListOption) error {
			if _, ok := objList.(*courierv1alpha1.CoderRunList); ok {
				runLists++
			}
			return c.List(ctx, objList, opts...)
		},
	})

	scoped := NewTerminalCollector(counting, "default", "runs-b")
	scoped.now = func() time.Time { return now }
	scopedRegistry := prometheus.NewRegistry()
	scopedRegistry.MustRegister(scoped)

	labels := map[string]string{"phase": "Failed"}
	if got := gaugeValue(t, gatherMetric(t, scopedRegistry, "courier_coderuns_awaiting_reap", labels), "courier_coderuns_awaiting_reap"); got != 2 {
		t.Fatalf("scoped awaiting reap Failed = %v, want 2 (one retained run in each owned namespace)", got)
	}
	if got := gaugeValue(t, gatherMetric(t, scopedRegistry, "courier_coderuns_oldest_terminal_age_seconds", labels), "courier_coderuns_oldest_terminal_age_seconds"); got != (3 * time.Hour).Seconds() {
		t.Fatalf("scoped oldest Failed = %v, want %v (the older run, whichever namespace holds it)", got, (3 * time.Hour).Seconds())
	}

	// A final gather measures the list cost of exactly one Collect pass.
	runLists = 0
	if _, err := scopedRegistry.Gather(); err != nil {
		t.Fatalf("gather scoped: %v", err)
	}
	if runLists != 2 {
		t.Fatalf("CoderRun lists per scoped gather = %d, want 2 (one per owned namespace)", runLists)
	}

	unscoped := NewTerminalCollector(counting)
	unscoped.now = func() time.Time { return now }
	unscopedRegistry := prometheus.NewRegistry()
	unscopedRegistry.MustRegister(unscoped)
	if got := gaugeValue(t, gatherMetric(t, unscopedRegistry, "courier_coderuns_awaiting_reap", labels), "courier_coderuns_awaiting_reap"); got != 2 {
		t.Fatalf("unscoped awaiting reap Failed = %v, want 2", got)
	}
	runLists = 0
	if _, err := unscopedRegistry.Gather(); err != nil {
		t.Fatalf("gather unscoped: %v", err)
	}
	if runLists != 1 {
		t.Fatalf("CoderRun lists per unscoped gather = %d, want 1 (one cluster-wide list)", runLists)
	}
}

// TestTerminalCollectorFailedPagePublishesNoGauges pins the fail-fast posture
// across namespaces: a failed page for a later owned namespace fails the whole
// collection, so one gather counts the failure on both scrape-error counters
// and the runs the earlier namespace listed successfully are never published as
// partial terminal gauges.
func TestTerminalCollectorFailedPagePublishesNoGauges(t *testing.T) {
	now := timestampClock
	owned := terminalReapRun("owned-failed", courierv1alpha1.PhaseFailed, now.Add(-3*time.Hour))
	neighbor := terminalReapRun("neighbor-failed", courierv1alpha1.PhaseFailed, now.Add(-2*time.Hour))
	neighbor.Namespace = "runs-b"

	base := phaseClient(t, owned, neighbor)
	withWatch, ok := base.(client.WithWatch)
	if !ok {
		t.Fatal("fake client does not implement client.WithWatch")
	}
	failing := interceptor.NewClient(withWatch, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, objList client.ObjectList, opts ...client.ListOption) error {
			if _, ok := objList.(*courierv1alpha1.CoderRunList); ok {
				listOpts := client.ListOptions{}
				for _, opt := range opts {
					opt.ApplyToList(&listOpts)
				}
				if listOpts.Namespace == "runs-b" {
					return errors.New("list failed")
				}
			}
			return c.List(ctx, objList, opts...)
		},
	})

	collector := NewTerminalCollector(failing, "default", "runs-b")
	collector.now = func() time.Time { return now }
	registry := prometheus.NewRegistry()
	registry.MustRegister(collector)

	// The owned namespace's settled Failed run would have produced a Failed
	// phase series on the age and awaiting-reap gauges (settled runs leave
	// the pending gauges); the failed page suppresses even those, and both
	// halves count the failure once.
	assertTerminalScrapeFailure(t, registry)
}
