package source

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

const transitionGaugeName = "courier_source_last_transition_timestamp_seconds"

// bindingLabels names one binding's {source, lane, queue, agent} series.
func bindingLabels(sourceName, laneName, queueName, agentName string) map[string]string {
	return map[string]string{"source": sourceName, "lane": laneName, "queue": queueName, "agent": agentName}
}

// pausedSeriesLabels names one binding's paused-gauge series for a reason.
func pausedSeriesLabels(sourceName, laneName, queueName, agentName, reason string) map[string]string {
	return map[string]string{"source": sourceName, "lane": laneName, "queue": queueName, "agent": agentName, "reason": reason}
}

// transitionValue reads the binding's last-transition gauge.
func transitionValue(t *testing.T, reg *prometheus.Registry, sourceName, laneName, queueName, agentName string) (float64, bool) {
	t.Helper()
	return gaugeSeriesIfPresent(t, reg, transitionGaugeName, bindingLabels(sourceName, laneName, queueName, agentName))
}

// waitForCondition polls cond until it holds or the deadline passes.
func waitForCondition(t *testing.T, deadline time.Duration, cond func() bool) bool {
	t.Helper()
	end := time.Now().Add(deadline)
	for !cond() {
		if time.Now().After(end) {
			return cond()
		}
		time.Sleep(5 * time.Millisecond)
	}
	return true
}

// olderSourceAdapter is a minimal source adapter implementing only the base
// Adapter interface — no capacity, exclusion, identity, or ack capabilities. It
// stands in for an older source peer behind the local fake-client fixtures.
type olderSourceAdapter struct {
	items         []WorkItem
	discoverCalls int
}

func (a *olderSourceAdapter) Discover(context.Context) ([]WorkItem, error) {
	a.discoverCalls++
	return a.items, nil
}
func (a *olderSourceAdapter) Claim(context.Context, WorkItem) error             { return nil }
func (a *olderSourceAdapter) Release(context.Context, WorkItem) error           { return nil }
func (a *olderSourceAdapter) Transition(context.Context, WorkItem, State) error { return nil }
func (a *olderSourceAdapter) Resolve(context.Context, WorkItem) error           { return nil }

// transitionPresent reports whether the binding carries a transition series in
// already-gathered families, so a concurrent scraper can assert the
// paused-gauge/transition pairing on one snapshot.
func transitionPresent(families []*dto.MetricFamily, sourceName, laneName, queueName, agentName string) bool {
	for _, f := range families {
		if f.GetName() != transitionGaugeName {
			continue
		}
		for _, m := range f.GetMetric() {
			byName := map[string]string{}
			for _, lp := range m.GetLabel() {
				byName[lp.GetName()] = lp.GetValue()
			}
			if byName["source"] == sourceName && byName["lane"] == laneName && byName["queue"] == queueName && byName["agent"] == agentName {
				return true
			}
		}
	}
	return false
}

// TestBindingAvailabilityTransitionGauge pins the last-transition gauge: it is
// absent until the binding is first observed, stamped from the pinned clock,
// held across a repeat of the same state, and advanced only by a real reason
// change or resume.
func TestBindingAvailabilityTransitionGauge(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewDiscoveryMetrics(reg)
	clock := metricsClock
	metrics.Now = func() time.Time { return clock }
	const (
		sourceName = "dispatch"
		laneName   = "local"
	)

	if _, ok := transitionValue(t, reg, sourceName, laneName, testQueue, testSourceAgent); ok {
		t.Fatal("transition gauge present before any observation, want absent")
	}

	metrics.SetPaused(sourceName, laneName, testQueue, testSourceAgent, "lane-waiting")
	if v, ok := transitionValue(t, reg, sourceName, laneName, testQueue, testSourceAgent); !ok || v != float64(clock.Unix()) {
		t.Fatalf("transition after first observation = (%v, %v), want (%v, true)", v, ok, float64(clock.Unix()))
	}

	// A repeat of the same reason is not a transition, even when the clock
	// moves: the stamp must not advance.
	clock = clock.Add(time.Hour)
	metrics.SetPaused(sourceName, laneName, testQueue, testSourceAgent, "lane-waiting")
	if v, ok := transitionValue(t, reg, sourceName, laneName, testQueue, testSourceAgent); !ok || v != float64(metricsClock.Unix()) {
		t.Fatalf("transition after repeat reason = (%v, %v), want unchanged (%v, true)", v, ok, float64(metricsClock.Unix()))
	}

	clock = clock.Add(time.Hour)
	metrics.SetPaused(sourceName, laneName, testQueue, testSourceAgent, "lane-suspended")
	if v, ok := transitionValue(t, reg, sourceName, laneName, testQueue, testSourceAgent); !ok || v != float64(clock.Unix()) {
		t.Fatalf("transition after reason change = (%v, %v), want (%v, true)", v, ok, float64(clock.Unix()))
	}

	// Resuming is a transition too.
	clock = clock.Add(time.Hour)
	metrics.ClearPaused(sourceName, laneName, testQueue, testSourceAgent)
	if v, ok := transitionValue(t, reg, sourceName, laneName, testQueue, testSourceAgent); !ok || v != float64(clock.Unix()) {
		t.Fatalf("transition after resume = (%v, %v), want (%v, true)", v, ok, float64(clock.Unix()))
	}

	// A repeated clear is not a transition either.
	clock = clock.Add(time.Hour)
	metrics.ClearPaused(sourceName, laneName, testQueue, testSourceAgent)
	if v, ok := transitionValue(t, reg, sourceName, laneName, testQueue, testSourceAgent); !ok || v != float64(clock.Add(-time.Hour).Unix()) {
		t.Fatalf("transition after repeat clear = (%v, %v), want unchanged", v, ok)
	}
}

// TestBindingAvailabilityRetireBinding pins retirement: a retired binding loses
// its current-state series (paused gauge, transition gauge, last attempt and
// last success) while its counters survive as history, and other bindings are
// untouched.
func TestBindingAvailabilityRetireBinding(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewDiscoveryMetrics(reg)
	metrics.Now = func() time.Time { return metricsClock }
	const (
		sourceName  = "dispatch"
		retiredLane = "retired"
		keptLane    = "kept"
	)

	metrics.SetPaused(sourceName, retiredLane, testQueue, testSourceAgent, "lane-waiting")
	metrics.SetPaused(sourceName, keptLane, testQueue, testSourceAgent, "lane-suspended")
	metrics.IncAttempts(sourceName, retiredLane, testQueue, testSourceAgent)
	metrics.IncSuccesses(sourceName, retiredLane, testQueue, testSourceAgent)
	metrics.SetLastAttempt(sourceName, retiredLane, testQueue, testSourceAgent, metricsClock.Unix())
	metrics.SetLastSuccess(sourceName, retiredLane, testQueue, testSourceAgent, metricsClock.Unix())
	metrics.IncAttempts(sourceName, keptLane, testQueue, testSourceAgent)

	metrics.RetireBinding(sourceName, retiredLane, testQueue, testSourceAgent)

	retired := bindingLabels(sourceName, retiredLane, testQueue, testSourceAgent)
	for _, reason := range DiscoveryPauseReasons {
		if _, ok := gaugeSeriesIfPresent(t, reg, "courier_source_discovery_paused", pausedSeriesLabels(sourceName, retiredLane, testQueue, testSourceAgent, reason)); ok {
			t.Fatalf("paused gauge[%s] present after retirement, want absent", reason)
		}
	}
	for _, name := range []string{transitionGaugeName, "courier_source_last_attempt_timestamp_seconds", "courier_source_last_success_timestamp_seconds"} {
		if _, ok := gaugeSeriesIfPresent(t, reg, name, retired); ok {
			t.Fatalf("%s present after retirement, want absent", name)
		}
	}
	if v, ok := counterValueIfPresent(t, reg, "courier_source_discovery_attempts_total", retired); !ok || v != 1 {
		t.Fatalf("attempts after retirement = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := counterValueIfPresent(t, reg, "courier_source_discovery_successes_total", retired); !ok || v != 1 {
		t.Fatalf("successes after retirement = (%v, %v), want (1, true)", v, ok)
	}

	kept := bindingLabels(sourceName, keptLane, testQueue, testSourceAgent)
	if v, ok := counterValueIfPresent(t, reg, "courier_source_discovery_attempts_total", kept); !ok || v != 1 {
		t.Fatalf("kept binding attempts = (%v, %v), want (1, true)", v, ok)
	}
	assertExactlyOnePausedReason(t, reg, sourceName, keptLane, testQueue, testSourceAgent, "lane-suspended")
	if _, ok := transitionValue(t, reg, sourceName, keptLane, testQueue, testSourceAgent); !ok {
		t.Fatal("kept binding transition gauge absent, want present")
	}

	// A nil metrics is a no-op and must not panic.
	var nilMetrics *DiscoveryMetrics
	nilMetrics.RetireBinding(sourceName, retiredLane, testQueue, testSourceAgent)
}

// TestBindingAvailabilityRunnerStartRetiresBinding pins that a stopped runner
// retires its binding: after Start returns on a cancelled context, the binding's
// paused, transition, and timestamp series are gone.
func TestBindingAvailabilityRunnerStartRetiresBinding(t *testing.T) {
	reg := prometheus.NewRegistry()
	runner := newInstrumentedRunner(t, reg, newTestClient(t, testLane()), &testAdapter{}, RunnerConfig{Source: "dispatch", LaneProfile: "local", QueueLane: testQueue, Namespace: "courier"})
	clock := metricsClock
	runner.Now = func() time.Time { return clock }
	runner.Metrics.Now = func() time.Time { return clock }

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runner.Start(ctx) }()

	// Wait for the first poll to observe the binding before cancelling, so the
	// retirement has something real to remove.
	if !waitForCondition(t, 10*time.Second, func() bool {
		_, ok := transitionValue(t, reg, "dispatch", "local", testQueue, testSourceAgent)
		return ok
	}) {
		t.Fatal("first poll did not observe the binding in time")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Start did not return after cancel")
	}

	labels := bindingLabels("dispatch", "local", testQueue, testSourceAgent)
	for _, reason := range DiscoveryPauseReasons {
		if _, ok := gaugeSeriesIfPresent(t, reg, "courier_source_discovery_paused", pausedSeriesLabels("dispatch", "local", testQueue, testSourceAgent, reason)); ok {
			t.Fatalf("paused gauge[%s] present after Start returned, want absent", reason)
		}
	}
	for _, name := range []string{transitionGaugeName, "courier_source_last_attempt_timestamp_seconds", "courier_source_last_success_timestamp_seconds"} {
		if _, ok := gaugeSeriesIfPresent(t, reg, name, labels); ok {
			t.Fatalf("%s present after Start returned, want absent", name)
		}
	}
}

// TestBindingAvailabilitySiblingRunnerRetirementKeepsSurvivor pins the
// configured-worker retirement scenario end to end: two runners configured
// with the same queue lane and LaneProfile but distinct agent identities are
// separate bindings, so stopping one runner retires only its own current-state
// series and the surviving runner's series remain.
func TestBindingAvailabilitySiblingRunnerRetirementKeepsSurvivor(t *testing.T) {
	reg := prometheus.NewRegistry()
	clock := metricsClock
	kubeClient := newTestClient(t, testLane())
	const (
		sourceName = "dispatch"
		laneName   = "local"
		workerA    = "worker-a"
		workerB    = "worker-b"
	)
	siblingConfig := func(agent string) RunnerConfig {
		return RunnerConfig{Source: sourceName, LaneProfile: laneName, QueueLane: testQueue, SourceAgent: agent, Namespace: "courier"}
	}

	survivor := newInstrumentedRunner(t, reg, kubeClient, &testAdapter{}, siblingConfig(workerB))
	survivor.Now = func() time.Time { return clock }
	survivor.Metrics.Now = func() time.Time { return clock }
	if err := survivor.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Both siblings share one metrics layer, as the manager wires every
	// runner's metrics to the process registry.
	retiring := NewRunner(kubeClient, &testAdapter{}, siblingConfig(workerA))
	retiring.Metrics = survivor.Metrics
	retiring.Now = func() time.Time { return clock }
	done := make(chan error, 1)
	go func() { done <- retiring.Start(ctx) }()
	if !waitForCondition(t, 10*time.Second, func() bool {
		_, ok := transitionValue(t, reg, sourceName, laneName, testQueue, workerA)
		return ok
	}) {
		t.Fatal("first poll did not observe the retiring sibling in time")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Start did not return after cancel")
	}

	retiredLabels := bindingLabels(sourceName, laneName, testQueue, workerA)
	for _, reason := range DiscoveryPauseReasons {
		if _, ok := gaugeSeriesIfPresent(t, reg, "courier_source_discovery_paused", pausedSeriesLabels(sourceName, laneName, testQueue, workerA, reason)); ok {
			t.Fatalf("retired sibling paused gauge[%s] present, want absent", reason)
		}
	}
	for _, name := range []string{transitionGaugeName, "courier_source_last_attempt_timestamp_seconds", "courier_source_last_success_timestamp_seconds"} {
		if _, ok := gaugeSeriesIfPresent(t, reg, name, retiredLabels); ok {
			t.Fatalf("%s present for the retired sibling, want absent", name)
		}
	}

	survivorLabels := bindingLabels(sourceName, laneName, testQueue, workerB)
	assertPausedAllZero(t, reg, sourceName, laneName, testQueue, workerB)
	if _, ok := transitionValue(t, reg, sourceName, laneName, testQueue, workerB); !ok {
		t.Fatal("surviving sibling transition gauge absent, want present")
	}
	if _, ok := gaugeSeriesIfPresent(t, reg, "courier_source_last_success_timestamp_seconds", survivorLabels); !ok {
		t.Fatal("surviving sibling last success absent, want present")
	}
}

// TestBindingAvailabilityScenarios mirrors the #1179 acceptance scenarios for
// the availability signal: each pause state publishes exactly one paused reason
// and a transition stamped from the pinned clock.
func TestBindingAvailabilityScenarios(t *testing.T) {
	cooldownLane := testLane()
	cooldownLane.Name = "pool-lane"
	cooldownLane.Spec.CapacityGroup = "pool-a"
	cooldownLane.Status.CapacityCooldown = &courierv1alpha1.CapacityCooldown{
		CapacityID:     "pool-a",
		NextEligibleAt: metav1.NewTime(metricsClock.Add(time.Hour)),
	}
	suspendedLane := testLane()
	suspendedLane.Annotations = map[string]string{courierv1alpha1.SuspendAnnotation: "true"}

	for _, tc := range []struct {
		name   string
		objs   []client.Object
		lane   string
		reason string
	}{
		{
			name:   "absent at startup",
			lane:   "local",
			reason: "lane-waiting",
		},
		{
			name:   "suspension",
			lane:   "local",
			reason: "lane-suspended",
			objs:   []client.Object{suspendedLane},
		},
		{
			name:   "capacity cooldown",
			lane:   "pool-lane",
			reason: "capacity-cooldown",
			objs:   []client.Object{cooldownLane},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := metricsClock
			reg := prometheus.NewRegistry()
			runner := newInstrumentedRunner(t, reg, newTestClient(t, tc.objs...), &testAdapter{}, RunnerConfig{Source: "dispatch", LaneProfile: tc.lane, QueueLane: testQueue, Namespace: "courier"})
			runner.Now = func() time.Time { return clock }
			runner.Metrics.Now = func() time.Time { return clock }

			if err := runner.Poll(context.Background()); err != nil {
				t.Fatal(err)
			}
			assertExactlyOnePausedReason(t, reg, "dispatch", tc.lane, testQueue, testSourceAgent, tc.reason)
			if v, ok := transitionValue(t, reg, "dispatch", tc.lane, testQueue, testSourceAgent); !ok || v != float64(clock.Unix()) {
				t.Fatalf("transition = (%v, %v), want (%v, true)", v, ok, float64(clock.Unix()))
			}
		})
	}
}

// TestBindingAvailabilityRecoveryAfterResume pins that a paused binding resumes
// cleanly: once the gate clears, every paused reason is 0 and the transition
// advances to the resume time.
func TestBindingAvailabilityRecoveryAfterResume(t *testing.T) {
	clock := metricsClock
	reg := prometheus.NewRegistry()
	kubeClient := newTestClient(t)
	runner := newInstrumentedRunner(t, reg, kubeClient, &testAdapter{}, RunnerConfig{Source: "dispatch", LaneProfile: "local", QueueLane: testQueue, Namespace: "courier"})
	runner.Now = func() time.Time { return clock }
	runner.Metrics.Now = func() time.Time { return clock }

	if err := runner.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertExactlyOnePausedReason(t, reg, "dispatch", "local", testQueue, testSourceAgent, "lane-waiting")

	clock = clock.Add(time.Hour)
	if err := kubeClient.Create(context.Background(), testLane()); err != nil {
		t.Fatal(err)
	}
	if err := runner.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertPausedAllZero(t, reg, "dispatch", "local", testQueue, testSourceAgent)
	if v, ok := transitionValue(t, reg, "dispatch", "local", testQueue, testSourceAgent); !ok || v != float64(clock.Unix()) {
		t.Fatalf("transition after resume = (%v, %v), want (%v, true)", v, ok, float64(clock.Unix()))
	}
}

// TestBindingAvailabilityMultipleBindingsKeepSeparateSeries pins that distinct
// bindings carry independent availability series and that retiring one leaves
// the other intact.
func TestBindingAvailabilityMultipleBindingsKeepSeparateSeries(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewDiscoveryMetrics(reg)
	metrics.Now = func() time.Time { return metricsClock }

	metrics.SetPaused("dispatch", "lane-a", testQueue, testSourceAgent, "lane-waiting")
	metrics.SetPaused("dispatch", "lane-b", testQueue, testSourceAgent, "lane-suspended")

	assertExactlyOnePausedReason(t, reg, "dispatch", "lane-a", testQueue, testSourceAgent, "lane-waiting")
	assertExactlyOnePausedReason(t, reg, "dispatch", "lane-b", testQueue, testSourceAgent, "lane-suspended")

	metrics.RetireBinding("dispatch", "lane-a", testQueue, testSourceAgent)
	if samples := pausedGaugeSamples(t, reg, "dispatch", "lane-a", testQueue, testSourceAgent); len(samples) != 0 {
		t.Fatalf("retired binding paused samples = %v, want absent", samples)
	}
	if _, ok := transitionValue(t, reg, "dispatch", "lane-a", testQueue, testSourceAgent); ok {
		t.Fatal("retired binding transition gauge present, want absent")
	}
	assertExactlyOnePausedReason(t, reg, "dispatch", "lane-b", testQueue, testSourceAgent, "lane-suspended")
	if _, ok := transitionValue(t, reg, "dispatch", "lane-b", testQueue, testSourceAgent); !ok {
		t.Fatal("kept binding transition gauge absent, want present")
	}
}

// TestBindingAvailabilitySiblingBindingsKeepSeparateSeries pins the
// configured-worker scenario: two bindings sharing one queue lane and
// LaneProfile but carrying distinct agent identities are separate bindings,
// so their availability series never overwrite one another, and retiring one
// never removes the other's current state.
func TestBindingAvailabilitySiblingBindingsKeepSeparateSeries(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewDiscoveryMetrics(reg)
	metrics.Now = func() time.Time { return metricsClock }
	const (
		sourceName = "dispatch"
		laneName   = "local"
		workerA    = "worker-a"
		workerB    = "worker-b"
	)

	metrics.SetPaused(sourceName, laneName, testQueue, workerA, "lane-waiting")
	metrics.SetPaused(sourceName, laneName, testQueue, workerB, "lane-suspended")

	assertExactlyOnePausedReason(t, reg, sourceName, laneName, testQueue, workerA, "lane-waiting")
	assertExactlyOnePausedReason(t, reg, sourceName, laneName, testQueue, workerB, "lane-suspended")

	metrics.RetireBinding(sourceName, laneName, testQueue, workerA)
	if samples := pausedGaugeSamples(t, reg, sourceName, laneName, testQueue, workerA); len(samples) != 0 {
		t.Fatalf("retired sibling paused samples = %v, want absent", samples)
	}
	if _, ok := transitionValue(t, reg, sourceName, laneName, testQueue, workerA); ok {
		t.Fatal("retired sibling transition gauge present, want absent")
	}
	assertExactlyOnePausedReason(t, reg, sourceName, laneName, testQueue, workerB, "lane-suspended")
	if _, ok := transitionValue(t, reg, sourceName, laneName, testQueue, workerB); !ok {
		t.Fatal("surviving sibling transition gauge absent, want present")
	}
}

// TestBindingAvailabilityOlderSourceAdapter pins that an adapter implementing
// only the base Adapter interface still gets a correct availability signal.
func TestBindingAvailabilityOlderSourceAdapter(t *testing.T) {
	adapter := &olderSourceAdapter{}
	if _, ok := any(adapter).(CapacityBoundedDiscoverer); ok {
		t.Fatal("older source adapter must not implement CapacityBoundedDiscoverer")
	}
	if _, ok := any(adapter).(CapacityAwareDiscoverer); ok {
		t.Fatal("older source adapter must not implement CapacityAwareDiscoverer")
	}
	if _, ok := any(adapter).(DiscoveryExcluder); ok {
		t.Fatal("older source adapter must not implement DiscoveryExcluder")
	}
	if _, ok := any(adapter).(WorkIdentifier); ok {
		t.Fatal("older source adapter must not implement WorkIdentifier")
	}
	if _, ok := any(adapter).(HandoutAcker); ok {
		t.Fatal("older source adapter must not implement HandoutAcker")
	}

	clock := metricsClock
	reg := prometheus.NewRegistry()
	kubeClient := newTestClient(t)
	runner := newInstrumentedRunner(t, reg, kubeClient, adapter, RunnerConfig{Source: "legacy", LaneProfile: "local", QueueLane: testQueue, Namespace: "courier"})
	runner.Now = func() time.Time { return clock }
	runner.Metrics.Now = func() time.Time { return clock }

	if err := runner.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertExactlyOnePausedReason(t, reg, "legacy", "local", testQueue, testSourceAgent, "lane-waiting")
	if v, ok := transitionValue(t, reg, "legacy", "local", testQueue, testSourceAgent); !ok || v != float64(clock.Unix()) {
		t.Fatalf("transition = (%v, %v), want (%v, true)", v, ok, float64(clock.Unix()))
	}

	// The lane appears and the source is called: the binding resumes.
	clock = clock.Add(time.Hour)
	if err := kubeClient.Create(context.Background(), testLane()); err != nil {
		t.Fatal(err)
	}
	if err := runner.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertPausedAllZero(t, reg, "legacy", "local", testQueue, testSourceAgent)
	if v, ok := transitionValue(t, reg, "legacy", "local", testQueue, testSourceAgent); !ok || v != float64(clock.Unix()) {
		t.Fatalf("transition after resume = (%v, %v), want (%v, true)", v, ok, float64(clock.Unix()))
	}
	if adapter.discoverCalls != 1 {
		t.Fatalf("discover calls = %d, want 1", adapter.discoverCalls)
	}
}

// TestBindingAvailabilitySharedBindingRetireAndRestore pins the shared-binding
// retirement edge: two runners can share one binding identity, so when one
// stops and retires the identity's state, the remaining runner's next poll
// re-observes the binding and restores its series within one poll interval.
func TestBindingAvailabilitySharedBindingRetireAndRestore(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewDiscoveryMetrics(reg)
	metrics.Now = func() time.Time { return metricsClock }
	const (
		sourceName = "dispatch"
		laneName   = "local"
	)

	waiting := NewRunner(newTestClient(t), &testAdapter{}, RunnerConfig{Source: sourceName, LaneProfile: laneName, QueueLane: testQueue, Namespace: "missing-ns"})
	waiting.Metrics = metrics
	if err := waiting.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertExactlyOnePausedReason(t, reg, sourceName, laneName, testQueue, testSourceAgent, "lane-waiting")

	// One runner of the shared pair stops: the pair's state is retired even
	// though the other runner is still polling.
	metrics.RetireBinding(sourceName, laneName, testQueue, testSourceAgent)
	if samples := pausedGaugeSamples(t, reg, sourceName, laneName, testQueue, testSourceAgent); len(samples) != 0 {
		t.Fatalf("paused samples after retire = %v, want absent", samples)
	}
	if _, ok := transitionValue(t, reg, sourceName, laneName, testQueue, testSourceAgent); ok {
		t.Fatal("transition gauge present after retire, want absent")
	}

	// The remaining runner's next poll re-observes the binding.
	if err := waiting.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertExactlyOnePausedReason(t, reg, sourceName, laneName, testQueue, testSourceAgent, "lane-waiting")
	if _, ok := transitionValue(t, reg, sourceName, laneName, testQueue, testSourceAgent); !ok {
		t.Fatal("transition gauge absent after the shared binding was re-observed, want present")
	}
}

// TestBindingAvailabilityConcurrentRetireAndScrape runs concurrent
// SetPaused/ClearPaused/RetireBinding on one binding while a scraper gathers the
// registry. It asserts no panic and that every snapshot is consistent: a binding
// is either absent (retired) or carries a valid paused gauge.
func TestBindingAvailabilityConcurrentRetireAndScrape(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewDiscoveryMetrics(reg)
	metrics.Now = func() time.Time { return metricsClock }
	const (
		sourceName = "dispatch"
		laneName   = "local"
	)

	stop := make(chan struct{})
	var writers sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		writers.Add(1)
		go func(worker int) {
			defer writers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				switch worker % 3 {
				case 0:
					metrics.SetPaused(sourceName, laneName, testQueue, testSourceAgent, DiscoveryPauseReasons[worker%len(DiscoveryPauseReasons)])
				case 1:
					metrics.ClearPaused(sourceName, laneName, testQueue, testSourceAgent)
				case 2:
					metrics.RetireBinding(sourceName, laneName, testQueue, testSourceAgent)
				}
				runtime.Gosched()
			}
		}(worker)
	}

	const scrapes = 500
	for i := 0; i < scrapes; i++ {
		families, err := reg.Gather()
		if err != nil {
			t.Fatalf("gather: %v", err)
		}
		samples := pausedSamplesFromFamilies(families, sourceName, laneName, testQueue, testSourceAgent)
		if len(samples) == 0 {
			// The binding was retired; absence is a legal snapshot, and the
			// transition series leaves with it.
			if transitionPresent(families, sourceName, laneName, testQueue, testSourceAgent) {
				t.Fatal("transition series present while the binding is retired")
			}
			continue
		}
		if msg := checkPausedInvariant(samples); msg != "" {
			t.Fatalf("paused gauge invariant violated under concurrent retire: %s", msg)
		}
		// Both series come from one locked snapshot, so a live binding always
		// carries its transition series too.
		if !transitionPresent(families, sourceName, laneName, testQueue, testSourceAgent) {
			t.Fatal("transition series absent while the binding is live")
		}
	}
	close(stop)
	writers.Wait()
}
