package litellm

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/misospace/courier/internal/connector"
)

func findSeries(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) (float64, bool) {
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
			if match {
				switch {
				case m.GetCounter() != nil:
					return m.GetCounter().GetValue(), true
				case m.GetGauge() != nil:
					return m.GetGauge().GetValue(), true
				}
			}
		}
	}
	return 0, false
}

func availabilityCount(t *testing.T, reg *prometheus.Registry, state string) float64 {
	t.Helper()
	got, ok := findSeries(t, reg, connector.MetricDiagnosticsTotal, map[string]string{
		"connector": connectorName, "signal": connector.SignalAvailability, "reason": state,
	})
	if !ok {
		return 0
	}
	return got
}

func capabilityState(t *testing.T, reg *prometheus.Registry) (string, int) {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	states := map[string]int{}
	for _, f := range families {
		if f.GetName() != connector.MetricCapabilityInfo {
			continue
		}
		for _, m := range f.GetMetric() {
			labelValues := map[string]string{}
			for _, lp := range m.GetLabel() {
				labelValues[lp.GetName()] = lp.GetValue()
			}
			if labelValues["connector"] != connectorName || labelValues["capability"] != connector.CapabilityDiscovery {
				continue
			}
			states[labelValues["state"]]++
		}
	}
	if len(states) != 1 {
		t.Fatalf("capability states: %v, want exactly one advertised state", states)
	}
	for state, count := range states {
		return state, count
	}
	return "", 0
}

func registerEmitter(t *testing.T) (*prometheus.Registry, *connector.Emitter) {
	t.Helper()
	reg := prometheus.NewRegistry()
	emitter := connector.NewEmitter(reg, nil)
	emitter.RegisterConnector(connectorName, map[string][]string{
		connector.SignalAvailability: {
			connector.AvailabilityAvailable,
			connector.AvailabilityDegraded,
			connector.AvailabilityUnreachable,
			connector.AvailabilityUnsupported,
			connector.AvailabilityUnknown,
		},
	})
	return reg, emitter
}

func fakeDynamic(objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		proxyGVR: "LiteLLMProxyList",
		modelGVR: "LiteLLMModelList",
	}, objects...)
}

func proxyObject(namespace, name string, spec map[string]any, ready bool) *unstructured.Unstructured {
	status := map[string]any{}
	if ready {
		status["conditions"] = []any{map[string]any{
			"type":               "Ready",
			"status":             "True",
			"reason":             "Reconciled",
			"message":            "proxy ready",
			"lastTransitionTime": "2026-01-01T00:00:00Z",
		}}
	}
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": group + "/" + version,
		"kind":       "LiteLLMProxy",
		"metadata": map[string]any{
			"namespace": namespace,
			"name":      name,
		},
		"spec":   map[string]any{},
		"status": status,
	}}
	if spec != nil {
		obj.Object["spec"] = spec
	}
	return obj
}

func modelObject(namespace, name string, lbls map[string]string, ref, refNS string) *unstructured.Unstructured {
	metadata := map[string]any{"namespace": namespace, "name": name}
	if lbls != nil {
		anyLabels := map[string]any{}
		for k, v := range lbls {
			anyLabels[k] = v
		}
		metadata["labels"] = anyLabels
	}
	spec := map[string]any{
		"modelName": name,
		"params":    map[string]any{"model": "openai/gpt-mini"},
	}
	if ref != "" {
		spec["proxyRef"] = ref
	}
	if refNS != "" {
		spec["proxyNamespace"] = refNS
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": group + "/" + version,
		"kind":       "LiteLLMModel",
		"metadata":   metadata,
		"spec":       spec,
	}}
}

func selectorSpec(matchLabels map[string]string) map[string]any {
	anyLabels := map[string]any{}
	for k, v := range matchLabels {
		anyLabels[k] = v
	}
	return map[string]any{"modelSelector": map[string]any{"matchLabels": anyLabels}}
}

func sampleContains(samples []string, want string) bool {
	return strings.Contains(strings.Join(samples, ","), want)
}

func TestDiscoverBindingClassification(t *testing.T) {
	dyn := fakeDynamic(
		// ns a: one adopting proxy and one not-Ready proxy whose selector adopts nothing.
		proxyObject("a", "adopt", nil, true),
		proxyObject("a", "stale", selectorSpec(map[string]string{"tier": "none"}), false),
		// ns g: an overlapping selector pair, giving one single-owner and one ambiguous model.
		proxyObject("g", "gold", selectorSpec(map[string]string{"tier": "gold"}), true),
		proxyObject("g", "shard", selectorSpec(map[string]string{"shard": "two"}), true),
		// models: pinned, default-adopted, selector-matched, ambiguous, dangling.
		modelObject("a", "pinned", nil, "adopt", ""),
		modelObject("a", "adopted", nil, "", ""),
		modelObject("g", "gold-only", map[string]string{"tier": "gold"}, "", ""),
		modelObject("g", "ambiguous", map[string]string{"tier": "gold", "shard": "two"}, "", ""),
		modelObject("a", "dangling", nil, "ghost", ""),
		// ns b: no proxies; a model pinned across namespaces and one dangling there.
		modelObject("b", "cross-pinned", nil, "adopt", "a"),
		modelObject("b", "orphan", nil, "adopt", "b"),
	)
	reg, emitter := registerEmitter(t)
	d := &Discovery{Dynamic: dyn, Namespaces: []string{"a", "b", "g"}, Emitter: emitter}

	res := d.Discover(context.Background())

	if got := res.TotalProxies(); got != 4 {
		t.Errorf("TotalProxies = %d, want 4", got)
	}
	if got := res.TotalModels(); got != 7 {
		t.Errorf("TotalModels = %d, want 7", got)
	}
	if got := res.Diagnostics.Ambiguous.Count; got != 1 || !sampleContains(res.Diagnostics.Ambiguous.Samples, "g/ambiguous") {
		t.Errorf("ambiguous = %d %v, want exactly g/ambiguous", got, res.Diagnostics.Ambiguous.Samples)
	}
	if got := res.Diagnostics.Dangling.Count; got != 2 || !sampleContains(res.Diagnostics.Dangling.Samples, "a/dangling") ||
		!sampleContains(res.Diagnostics.Dangling.Samples, "b/orphan") {
		t.Errorf("dangling = %d %v, want a/dangling and b/orphan", got, res.Diagnostics.Dangling.Samples)
	}
	if got := res.Diagnostics.NotReady.Count; got != 1 || !sampleContains(res.Diagnostics.NotReady.Samples, "a/stale") {
		t.Errorf("notReady = %d %v, want a/stale", got, res.Diagnostics.NotReady.Samples)
	}
	// Every Ready proxy here serves a model (adopt also via the cross-namespace pin),
	// and the not-Ready stale proxy's emptiness is NotReady's finding alone.
	if res.Diagnostics.Unserved.Count != 0 {
		t.Errorf("unserved = %d %v, want 0", res.Diagnostics.Unserved.Count, res.Diagnostics.Unserved.Samples)
	}
	// Every pin here targets a configured namespace, so nothing is out of scope.
	if res.Diagnostics.OutOfScope.Count != 0 {
		t.Errorf("outOfScope = %d %v, want 0", res.Diagnostics.OutOfScope.Count, res.Diagnostics.OutOfScope.Samples)
	}
	if res.Availability != connector.AvailabilityDegraded {
		t.Errorf("availability = %q, want degraded", res.Availability)
	}
	if res.Capability != connector.CapabilitySupported {
		t.Errorf("capability = %q, want supported", res.Capability)
	}
	if got := availabilityCount(t, reg, connector.AvailabilityDegraded); got != 1 {
		t.Errorf("availability counter = %v, want 1", got)
	}
}

func TestDiscoverAllAdoptingProxyIsSufficient(t *testing.T) {
	dyn := fakeDynamic(
		proxyObject("ns", "solo", nil, true),
		modelObject("ns", "m", nil, "", ""),
	)
	d := &Discovery{Dynamic: dyn, Namespaces: []string{"ns"}}

	res := d.Discover(context.Background())

	if res.Availability != connector.AvailabilityAvailable {
		t.Errorf("availability = %q, want available", res.Availability)
	}
	if res.Diagnostics.Ambiguous.Count != 0 {
		t.Errorf("ambiguous = %d, want 0 for one adopting proxy", res.Diagnostics.Ambiguous.Count)
	}
}

func TestDiscoverReadyProxyWithoutEligibleModel(t *testing.T) {
	t.Run("selector mismatch with an existing model is degraded", func(t *testing.T) {
		dyn := fakeDynamic(
			proxyObject("ns", "gold", selectorSpec(map[string]string{"tier": "gold"}), true),
			modelObject("ns", "silver", map[string]string{"tier": "silver"}, "", ""),
		)
		d := &Discovery{Dynamic: dyn, Namespaces: []string{"ns"}}

		res := d.Discover(context.Background())

		if got := res.Diagnostics.Unserved.Count; got != 1 || !sampleContains(res.Diagnostics.Unserved.Samples, "ns/gold") {
			t.Errorf("unserved = %d %v, want ns/gold", got, res.Diagnostics.Unserved.Samples)
		}
		if res.Availability != connector.AvailabilityDegraded {
			t.Errorf("availability = %q, want degraded", res.Availability)
		}
	})

	t.Run("a served proxy does not mask an unserved one", func(t *testing.T) {
		dyn := fakeDynamic(
			proxyObject("ns", "gold", selectorSpec(map[string]string{"tier": "gold"}), true),
			proxyObject("ns", "plain", nil, true),
			modelObject("ns", "silver", map[string]string{"tier": "silver"}, "", ""),
		)
		d := &Discovery{Dynamic: dyn, Namespaces: []string{"ns"}}

		res := d.Discover(context.Background())

		if got := res.Diagnostics.Unserved.Count; got != 1 ||
			!sampleContains(res.Diagnostics.Unserved.Samples, "ns/gold") ||
			sampleContains(res.Diagnostics.Unserved.Samples, "ns/plain") {
			t.Errorf("unserved = %d %v, want only ns/gold", got, res.Diagnostics.Unserved.Samples)
		}
		if res.Diagnostics.Ambiguous.Count != 0 {
			t.Errorf("ambiguous = %d %v, want 0 for a single adopting proxy", res.Diagnostics.Ambiguous.Count, res.Diagnostics.Ambiguous.Samples)
		}
		if res.Availability != connector.AvailabilityDegraded {
			t.Errorf("availability = %q, want degraded", res.Availability)
		}
	})

	t.Run("explicit pin overrides a mismatched selector", func(t *testing.T) {
		dyn := fakeDynamic(
			proxyObject("ns", "gold", selectorSpec(map[string]string{"tier": "gold"}), true),
			modelObject("ns", "silver", map[string]string{"tier": "silver"}, "gold", ""),
		)
		d := &Discovery{Dynamic: dyn, Namespaces: []string{"ns"}}

		res := d.Discover(context.Background())

		if res.Diagnostics.Unserved.Count != 0 {
			t.Errorf("unserved = %d %v, want 0 for a pinned model", res.Diagnostics.Unserved.Count, res.Diagnostics.Unserved.Samples)
		}
		if res.Availability != connector.AvailabilityAvailable {
			t.Errorf("availability = %q, want available", res.Availability)
		}
	})

	t.Run("empty inventory stays NoModels' finding", func(t *testing.T) {
		dyn := fakeDynamic(proxyObject("ns", "gold", selectorSpec(map[string]string{"tier": "gold"}), true))
		d := &Discovery{Dynamic: dyn, Namespaces: []string{"ns"}}

		res := d.Discover(context.Background())

		if !res.Diagnostics.NoModels || res.Diagnostics.Unserved.Count != 0 {
			t.Errorf("noModels = %v unserved = %d, want NoModels only", res.Diagnostics.NoModels, res.Diagnostics.Unserved.Count)
		}
		if res.Availability != connector.AvailabilityDegraded {
			t.Errorf("availability = %q, want degraded", res.Availability)
		}
	})

	t.Run("a modelSelector that is not a map matches nothing", func(t *testing.T) {
		malformed := proxyObject("ns", "gold", map[string]any{"modelSelector": "tier=gold"}, true)
		dyn := fakeDynamic(malformed, modelObject("ns", "silver", map[string]string{"tier": "silver"}, "", ""))
		d := &Discovery{Dynamic: dyn, Namespaces: []string{"ns"}}

		res := d.Discover(context.Background())

		if got := res.Diagnostics.Unserved.Count; got != 1 || !sampleContains(res.Diagnostics.Unserved.Samples, "ns/gold") {
			t.Errorf("unserved = %d %v, want ns/gold: a present non-map selector is malformed, not adopt-everything", got, res.Diagnostics.Unserved.Samples)
		}
		if res.Availability != connector.AvailabilityDegraded {
			t.Errorf("availability = %q, want degraded", res.Availability)
		}
	})

	t.Run("an invalid matchExpression matches nothing", func(t *testing.T) {
		broken := proxyObject("ns", "gold", map[string]any{"modelSelector": map[string]any{
			"matchExpressions": []any{map[string]any{"key": "tier", "operator": "Bogus"}},
		}}, true)
		dyn := fakeDynamic(broken, modelObject("ns", "silver", map[string]string{"tier": "silver"}, "", ""))
		d := &Discovery{Dynamic: dyn, Namespaces: []string{"ns"}}

		res := d.Discover(context.Background())

		if got := res.Diagnostics.Unserved.Count; got != 1 || !sampleContains(res.Diagnostics.Unserved.Samples, "ns/gold") {
			t.Errorf("unserved = %d %v, want ns/gold", got, res.Diagnostics.Unserved.Samples)
		}
		if res.Availability != connector.AvailabilityDegraded {
			t.Errorf("availability = %q, want degraded", res.Availability)
		}
	})

	t.Run("a null modelSelector adopts every model", func(t *testing.T) {
		nullSelector := proxyObject("ns", "gw", map[string]any{"modelSelector": nil}, true)
		dyn := fakeDynamic(nullSelector, modelObject("ns", "silver", map[string]string{"tier": "silver"}, "", ""))
		d := &Discovery{Dynamic: dyn, Namespaces: []string{"ns"}}

		res := d.Discover(context.Background())

		if res.Diagnostics.Unserved.Count != 0 {
			t.Errorf("unserved = %d %v, want 0: upstream reads a null selector as unset", res.Diagnostics.Unserved.Count, res.Diagnostics.Unserved.Samples)
		}
		if res.Availability != connector.AvailabilityAvailable {
			t.Errorf("availability = %q, want available", res.Availability)
		}
	})
}

func TestDiscoverUnservedNeedsCompleteModelInventory(t *testing.T) {
	// A proxy in a fully read namespace can only be called unserved when no
	// unreadable namespace holds an explicit pin to it.
	failing := func(resource string, ns string, err func() error) k8stesting.ReactionFunc {
		return func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetResource().Resource == resource && action.GetNamespace() == ns {
				return true, nil, err()
			}
			return false, nil, nil
		}
	}
	objects := func() []runtime.Object {
		return []runtime.Object{
			proxyObject("open", "gold", selectorSpec(map[string]string{"tier": "gold"}), true),
			modelObject("open", "silver", map[string]string{"tier": "silver"}, "", ""),
		}
	}
	for _, tc := range []struct {
		name       string
		reactor    k8stesting.ReactionFunc
		wantUnserv int
		wantAvail  string
	}{
		{
			name: "a transport-failed namespace suppresses unserved",
			reactor: failing(modelResource, "hidden", func() error {
				return errors.New("dial tcp 10.0.0.1:6443: connect: connection refused")
			}),
			wantUnserv: 0,
			wantAvail:  connector.AvailabilityUnreachable,
		},
		{
			name: "a forbidden namespace suppresses unserved",
			reactor: failing(modelResource, "hidden", func() error {
				return apierrors.NewForbidden(schema.GroupResource{Group: group, Resource: modelResource}, "litellm", errors.New("nope"))
			}),
			wantUnserv: 0,
			wantAvail:  connector.AvailabilityDegraded,
		},
		{
			name: "a fully read inventory still reports unserved",
			reactor: failing(modelResource, "never", func() error {
				return errors.New("unused")
			}),
			wantUnserv: 1,
			wantAvail:  connector.AvailabilityDegraded,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dyn := fakeDynamic(objects()...)
			dyn.PrependReactor("list", "*", tc.reactor)
			d := &Discovery{Dynamic: dyn, Namespaces: []string{"open", "hidden"}}

			res := d.Discover(context.Background())

			if res.Diagnostics.Unserved.Count != tc.wantUnserv {
				t.Errorf("unserved = %d %v, want %d", res.Diagnostics.Unserved.Count, res.Diagnostics.Unserved.Samples, tc.wantUnserv)
			}
			if res.Availability != tc.wantAvail {
				t.Errorf("availability = %q, want %q", res.Availability, tc.wantAvail)
			}
		})
	}
}

func TestDiscoverUnservedSuppressedByUpstreamStatus(t *testing.T) {
	t.Run("observedModels covers a pin outside the listed namespaces", func(t *testing.T) {
		proxy := proxyObject("ns", "gold", selectorSpec(map[string]string{"tier": "gold"}), true)
		_ = unstructured.SetNestedField(proxy.Object, int64(1), "status", "observedModels")
		dyn := fakeDynamic(proxy, modelObject("ns", "silver", map[string]string{"tier": "silver"}, "", ""))
		d := &Discovery{Dynamic: dyn, Namespaces: []string{"ns"}}

		res := d.Discover(context.Background())

		if res.Diagnostics.Unserved.Count != 0 {
			t.Errorf("unserved = %d %v, want 0: upstream folded a pin this pass cannot see", res.Diagnostics.Unserved.Count, res.Diagnostics.Unserved.Samples)
		}
		if res.Availability != connector.AvailabilityAvailable {
			t.Errorf("availability = %q, want available", res.Availability)
		}
	})

	t.Run("a zero observedModels count is not serving evidence", func(t *testing.T) {
		proxy := proxyObject("ns", "gold", selectorSpec(map[string]string{"tier": "gold"}), true)
		_ = unstructured.SetNestedField(proxy.Object, int64(0), "status", "observedModels")
		dyn := fakeDynamic(proxy, modelObject("ns", "silver", map[string]string{"tier": "silver"}, "", ""))
		d := &Discovery{Dynamic: dyn, Namespaces: []string{"ns"}}

		res := d.Discover(context.Background())

		if got := res.Diagnostics.Unserved.Count; got != 1 || !sampleContains(res.Diagnostics.Unserved.Samples, "ns/gold") {
			t.Errorf("unserved = %d %v, want ns/gold: upstream rendered zero models", got, res.Diagnostics.Unserved.Samples)
		}
		if res.Availability != connector.AvailabilityDegraded {
			t.Errorf("availability = %q, want degraded", res.Availability)
		}
	})
}

func TestDiscoverPinsOutsideObservedScope(t *testing.T) {
	t.Run("pin into an unlisted namespace is out of scope, not dangling", func(t *testing.T) {
		dyn := fakeDynamic(
			proxyObject("ns", "gw", nil, true),
			modelObject("ns", "served", nil, "", ""),
			modelObject("ns", "elsewhere", nil, "gw2", "unlisted"),
		)
		d := &Discovery{Dynamic: dyn, Namespaces: []string{"ns"}}

		res := d.Discover(context.Background())

		if res.Diagnostics.Dangling.Count != 0 {
			t.Errorf("dangling = %d %v, want 0 for an unobserved target", res.Diagnostics.Dangling.Count, res.Diagnostics.Dangling.Samples)
		}
		if got := res.Diagnostics.OutOfScope.Count; got != 1 || !sampleContains(res.Diagnostics.OutOfScope.Samples, "ns/elsewhere") {
			t.Errorf("outOfScope = %d %v, want ns/elsewhere", got, res.Diagnostics.OutOfScope.Samples)
		}
		if res.Availability != connector.AvailabilityAvailable {
			t.Errorf("availability = %q, want available: an out-of-scope pin is not a binding failure", res.Availability)
		}
	})

	t.Run("pin to a selector-excluded proxy is out of scope, not dangling", func(t *testing.T) {
		managed := proxyObject("ns", "managed", nil, true)
		managed.SetLabels(map[string]string{"app": "litellm"})
		dyn := fakeDynamic(
			managed,
			proxyObject("ns", "unmanaged", nil, true),
			modelObject("ns", "served", nil, "", ""),
			modelObject("ns", "pinned", nil, "unmanaged", ""),
		)
		d := &Discovery{
			Dynamic:       dyn,
			Namespaces:    []string{"ns"},
			ProxySelector: labels.SelectorFromSet(labels.Set{"app": "litellm"}),
		}

		res := d.Discover(context.Background())

		if res.Diagnostics.Dangling.Count != 0 {
			t.Errorf("dangling = %d %v, want 0: the target may exist but be filtered", res.Diagnostics.Dangling.Count, res.Diagnostics.Dangling.Samples)
		}
		if got := res.Diagnostics.OutOfScope.Count; got != 1 || !sampleContains(res.Diagnostics.OutOfScope.Samples, "ns/pinned") {
			t.Errorf("outOfScope = %d %v, want ns/pinned", got, res.Diagnostics.OutOfScope.Samples)
		}
		if res.Diagnostics.Unserved.Count != 0 {
			t.Errorf("unserved = %d %v, want 0 for a managed proxy serving a model", res.Diagnostics.Unserved.Count, res.Diagnostics.Unserved.Samples)
		}
		if res.Availability != connector.AvailabilityAvailable {
			t.Errorf("availability = %q, want available", res.Availability)
		}
	})
}

func TestDiscoverStaleReadyCondition(t *testing.T) {
	t.Run("Ready left behind by an older generation is not ready", func(t *testing.T) {
		stale := proxyObject("ns", "gw", nil, true)
		stale.SetGeneration(2)
		conds, _, _ := unstructured.NestedSlice(stale.Object, "status", "conditions")
		conds[0].(map[string]any)["observedGeneration"] = int64(1)
		_ = unstructured.SetNestedSlice(stale.Object, conds, "status", "conditions")

		dyn := fakeDynamic(stale, modelObject("ns", "m", nil, "", ""))
		d := &Discovery{Dynamic: dyn, Namespaces: []string{"ns"}}

		res := d.Discover(context.Background())

		if got := res.Diagnostics.NotReady.Count; got != 1 || !sampleContains(res.Diagnostics.NotReady.Samples, "ns/gw") {
			t.Errorf("notReady = %d %v, want ns/gw for a stale Ready condition", got, res.Diagnostics.NotReady.Samples)
		}
		if res.Availability != connector.AvailabilityDegraded {
			t.Errorf("availability = %q, want degraded", res.Availability)
		}
	})

	t.Run("Ready stamped with the current generation is ready", func(t *testing.T) {
		current := proxyObject("ns", "gw", nil, true)
		current.SetGeneration(2)
		conds, _, _ := unstructured.NestedSlice(current.Object, "status", "conditions")
		conds[0].(map[string]any)["observedGeneration"] = int64(2)
		_ = unstructured.SetNestedSlice(current.Object, conds, "status", "conditions")

		dyn := fakeDynamic(current, modelObject("ns", "m", nil, "", ""))
		d := &Discovery{Dynamic: dyn, Namespaces: []string{"ns"}}

		res := d.Discover(context.Background())

		if res.Diagnostics.NotReady.Count != 0 {
			t.Errorf("notReady = %d %v, want 0", res.Diagnostics.NotReady.Count, res.Diagnostics.NotReady.Samples)
		}
		if res.Availability != connector.AvailabilityAvailable {
			t.Errorf("availability = %q, want available", res.Availability)
		}
	})
}

func TestDiscoverDiagnosticsBounded(t *testing.T) {
	var objects []runtime.Object
	objects = append(objects, proxyObject("ns", "gw", nil, true))
	for i := 0; i < 40; i++ {
		objects = append(objects, modelObject("ns", fmt.Sprintf("ghost-%02d", i), nil, "missing", ""))
	}
	d := &Discovery{Dynamic: fakeDynamic(objects...), Namespaces: []string{"ns"}}

	res := d.Discover(context.Background())

	if res.Diagnostics.Dangling.Count != 40 {
		t.Errorf("dangling count = %d, want 40", res.Diagnostics.Dangling.Count)
	}
	if len(res.Diagnostics.Dangling.Samples) != maxSamples {
		t.Errorf("dangling samples = %d, want capped at %d", len(res.Diagnostics.Dangling.Samples), maxSamples)
	}
}

func TestDiscoverProxySelectorScoped(t *testing.T) {
	labeled := proxyObject("ns", "managed", nil, true)
	labeled.SetLabels(map[string]string{"app": "litellm"})
	dyn := fakeDynamic(
		labeled,
		proxyObject("ns", "unmanaged", nil, true),
		modelObject("ns", "m", nil, "", ""),
	)
	d := &Discovery{
		Dynamic:       dyn,
		Namespaces:    []string{"ns"},
		ProxySelector: labels.SelectorFromSet(labels.Set{"app": "litellm"}),
	}

	res := d.Discover(context.Background())

	if res.TotalProxies() != 1 {
		t.Fatalf("proxies = %d, want only the labeled proxy", res.TotalProxies())
	}
	for _, action := range dyn.Actions() {
		listAction, ok := action.(k8stesting.ListActionImpl)
		if !ok {
			continue
		}
		switch listAction.GetResource().Resource {
		case proxyResource:
			if got := listAction.ListOptions.LabelSelector; got != "app=litellm" {
				t.Errorf("proxy list label selector = %q, want app=litellm", got)
			}
		case modelResource:
			if got := listAction.ListOptions.LabelSelector; got != "" {
				t.Errorf("model list label selector = %q, want empty", got)
			}
		}
		if listAction.GetResource().Resource == proxyResource && listAction.ListOptions.Limit != listPageLimit {
			t.Errorf("proxy list limit = %d, want %d", listAction.ListOptions.Limit, listPageLimit)
		}
	}
}

func TestDiscoverListErrorClassification(t *testing.T) {
	forbiddenOnce := func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetNamespace() == "denied" {
			return true, nil, apierrors.NewForbidden(
				schema.GroupResource{Group: group, Resource: action.GetResource().Resource}, "litellm", errors.New("nope"))
		}
		return false, nil, nil
	}
	for _, tc := range []struct {
		name        string
		reactor     k8stesting.ReactionFunc
		namespaces  []string
		wantAbsent  bool
		wantCap     string
		wantAvail   string
		wantCounts  map[string]int
		wantSamples []string
	}{
		{
			name: "unmapped kind is absent",
			reactor: func(k8stesting.Action) (bool, runtime.Object, error) {
				wrapped := fmt.Errorf("restmapper: %w", &meta.NoKindMatchError{
					GroupKind:        schema.GroupKind{Group: group, Kind: "LiteLLMProxy"},
					SearchedVersions: []string{version},
				})
				return true, nil, wrapped
			},
			namespaces: []string{"a"},
			wantAbsent: true,
			wantCap:    connector.CapabilityUnsupported,
			wantAvail:  connector.AvailabilityUnsupported,
		},
		{
			name: "unserved collection path is absent",
			reactor: func(action k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewNotFound(
					schema.GroupResource{Group: group, Resource: action.GetResource().Resource}, "")
			},
			namespaces: []string{"a"},
			wantAbsent: true,
			wantCap:    connector.CapabilityUnsupported,
			wantAvail:  connector.AvailabilityUnsupported,
		},
		{
			name: "every namespace forbidden is unreachable",
			reactor: func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewForbidden(
					schema.GroupResource{Group: group, Resource: "litellmproxies"}, "litellm", errors.New("nope"))
			},
			namespaces: []string{"a", "b"},
			wantCap:    connector.CapabilitySupported,
			wantAvail:  connector.AvailabilityUnreachable,
			wantCounts: map[string]int{"forbidden": 2},
		},
		{
			name:       "partial forbidden is degraded",
			reactor:    forbiddenOnce,
			namespaces: []string{"denied", "open"},
			wantCap:    connector.CapabilitySupported,
			wantAvail:  connector.AvailabilityDegraded,
			wantCounts: map[string]int{"forbidden": 1},
		},
		{
			name: "transport errors keep only a bounded class",
			reactor: func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("dial tcp 10.0.0.1:6443: connect: connection refused (secret body must not surface)")
			},
			namespaces: []string{"a"},
			wantCap:    connector.CapabilitySupported,
			wantAvail:  connector.AvailabilityUnreachable,
			wantCounts: map[string]int{"transport": 2},
		},
		{
			name: "a missing namespace is not CRD absence",
			reactor: func(action k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewNotFound(schema.GroupResource{Resource: "namespaces"}, action.GetNamespace())
			},
			namespaces:  []string{"typo"},
			wantCap:     connector.CapabilitySupported,
			wantAvail:   connector.AvailabilityUnreachable,
			wantCounts:  map[string]int{"transport": 2},
			wantSamples: []string{"typo/litellmproxies:namespace-absent", "typo/litellmmodels:namespace-absent"},
		},
		{
			name: "paged reads stop at the item cap and report the incomplete pass",
			reactor: func(action k8stesting.Action) (bool, runtime.Object, error) {
				kind := "LiteLLMProxyList"
				if action.GetResource().Resource == modelResource {
					kind = "LiteLLMModelList"
				}
				items := make([]any, 0, listPageLimit)
				for i := 0; i < listPageLimit; i++ {
					items = append(items, proxyObject("a", fmt.Sprintf("gw-%d", i), nil, true).Object)
				}
				return true, &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": group + "/" + version,
					"kind":       kind,
					"metadata":   map[string]any{"continue": "more"},
					"items":      items,
				}}, nil
			},
			namespaces:  []string{"a"},
			wantCap:     connector.CapabilitySupported,
			wantAvail:   connector.AvailabilityUnreachable,
			wantCounts:  map[string]int{"transport": 2},
			wantSamples: []string{"a/litellmproxies:truncated", "a/litellmmodels:truncated"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dyn := fakeDynamic()
			if tc.name == "partial forbidden is degraded" {
				// The open namespace still needs readable content to be otherwise healthy.
				dyn = fakeDynamic(proxyObject("open", "gw", nil, true), modelObject("open", "m", nil, "", ""))
			}
			dyn.PrependReactor("list", "*", tc.reactor)
			d := &Discovery{Dynamic: dyn, Namespaces: tc.namespaces}

			res := d.Discover(context.Background())

			if res.Diagnostics.CRDsAbsent != tc.wantAbsent {
				t.Errorf("crdsAbsent = %v, want %v", res.Diagnostics.CRDsAbsent, tc.wantAbsent)
			}
			if res.Capability != tc.wantCap {
				t.Errorf("capability = %q, want %q", res.Capability, tc.wantCap)
			}
			if res.Availability != tc.wantAvail {
				t.Errorf("availability = %q, want %q", res.Availability, tc.wantAvail)
			}
			counts := map[string]int{
				"forbidden": res.Diagnostics.Forbidden.Count,
				"transport": res.Diagnostics.Transport.Count,
			}
			for key, want := range tc.wantCounts {
				if counts[key] != want {
					t.Errorf("%s count = %d, want %d", key, counts[key], want)
				}
			}
			for _, want := range tc.wantSamples {
				if !sampleContains(res.Diagnostics.Transport.Samples, want) {
					t.Errorf("transport samples %v, want one containing %q", res.Diagnostics.Transport.Samples, want)
				}
			}
			for _, sample := range res.Diagnostics.Transport.Samples {
				if strings.Contains(sample, "connection refused") || strings.Contains(sample, "nope") {
					t.Errorf("transport sample %q leaks the error body", sample)
				}
			}
		})
	}
}

func TestDiscoverEmitterReportsCapabilityAndTransitions(t *testing.T) {
	reg, emitter := registerEmitter(t)
	dyn := fakeDynamic(proxyObject("ns", "gw", nil, true), modelObject("ns", "m", nil, "", ""))
	d := &Discovery{Dynamic: dyn, Namespaces: []string{"ns"}, Emitter: emitter}

	d.Discover(context.Background())

	if state, _ := capabilityState(t, reg); state != connector.CapabilitySupported {
		t.Fatalf("capability state = %q, want supported", state)
	}
	if got := availabilityCount(t, reg, connector.AvailabilityAvailable); got != 1 {
		t.Fatalf("available counter = %v, want 1", got)
	}

	dyn.PrependReactor("list", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(
			schema.GroupResource{Group: group, Resource: "litellmproxies"}, "litellm", errors.New("nope"))
	})
	d.Discover(context.Background())

	if got := availabilityCount(t, reg, connector.AvailabilityUnreachable); got != 1 {
		t.Errorf("unreachable counter = %v, want 1", got)
	}
	if got := availabilityCount(t, reg, connector.AvailabilityAvailable); got != 1 {
		t.Errorf("available counter = %v after transition, want the pass count preserved", got)
	}

	dyn2 := fakeDynamic()
	dyn2.PrependReactor("list", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, &meta.NoKindMatchError{GroupKind: schema.GroupKind{Group: group, Kind: "LiteLLMProxy"}}
	})
	d.Dynamic = dyn2
	d.Discover(context.Background())

	if state, count := capabilityState(t, reg); state != connector.CapabilityUnsupported || count != 1 {
		t.Errorf("capability state = %q (%d series), want a single unsupported series", state, count)
	}
	if got := availabilityCount(t, reg, connector.AvailabilityUnsupported); got != 1 {
		t.Errorf("unsupported counter = %v, want 1", got)
	}
}

func TestStartRequiresDynamicClient(t *testing.T) {
	d := &Discovery{}
	if err := d.Start(context.Background()); err == nil {
		t.Fatal("Start without a dynamic client must fail")
	}
}

func TestStartRunsPassesUntilContextEnd(t *testing.T) {
	reg, emitter := registerEmitter(t)
	dyn := fakeDynamic(proxyObject("ns", "gw", nil, true), modelObject("ns", "m", nil, "", ""))
	d := &Discovery{Dynamic: dyn, Namespaces: []string{"ns"}, Emitter: emitter, Interval: 5 * time.Millisecond}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Start(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if availabilityCount(t, reg, connector.AvailabilityAvailable) >= 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start returned %v after ctx cancel, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return after ctx cancel")
	}
	if got := availabilityCount(t, reg, connector.AvailabilityAvailable); got < 2 {
		t.Errorf("availability counter = %v, want at least an immediate and a ticked pass", got)
	}
}

type capturingSink struct{ events []connector.DiagnosticEvent }

func (s *capturingSink) EmitDiagnostic(event connector.DiagnosticEvent) {
	s.events = append(s.events, event)
}

func TestDiscoverDiagnosticCarriesBoundedSummary(t *testing.T) {
	sink := &capturingSink{}
	reg := prometheus.NewRegistry()
	emitter := connector.NewEmitter(reg, sink)
	emitter.RegisterConnector(connectorName, map[string][]string{
		connector.SignalAvailability: {
			connector.AvailabilityAvailable,
			connector.AvailabilityDegraded,
			connector.AvailabilityUnreachable,
			connector.AvailabilityUnsupported,
			connector.AvailabilityUnknown,
		},
	})
	// One not-Ready proxy and one pin confirmed dangling: both must reach the
	// connector envelope's log half, not only the aggregate availability state.
	dyn := fakeDynamic(
		proxyObject("ns", "stale", selectorSpec(map[string]string{"tier": "none"}), false),
		modelObject("ns", "dangling", nil, "ghost", ""),
	)
	d := &Discovery{Dynamic: dyn, Namespaces: []string{"ns"}, Emitter: emitter}

	d.Discover(context.Background())

	if len(sink.events) != 1 {
		t.Fatalf("diagnostic events = %d, want one availability event per pass", len(sink.events))
	}
	ev := sink.events[0]
	if ev.Signal != connector.SignalAvailability {
		t.Errorf("signal = %q, want availability", ev.Signal)
	}
	if ev.Reason != connector.AvailabilityDegraded {
		t.Errorf("reason = %q, want degraded", ev.Reason)
	}
	for _, want := range []string{"dangling=1", "ns/dangling", "notReady=1", "ns/stale"} {
		if !strings.Contains(ev.Detail, want) {
			t.Errorf("diagnostic detail %q missing %q", ev.Detail, want)
		}
	}
	if got := availabilityCount(t, reg, connector.AvailabilityDegraded); got != 1 {
		t.Errorf("availability counter = %v, want 1 (metric half unchanged)", got)
	}
}

func TestDiscoverPagesUpToButNotPastTheItemCap(t *testing.T) {
	var proxyListCalls int
	var fetchedSecondPage bool
	dyn := fakeDynamic()
	dyn.PrependReactor("list", "*", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetResource().Resource != proxyResource {
			return true, &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": group + "/" + version, "kind": "LiteLLMModelList",
				"metadata": map[string]any{}, "items": []any{},
			}}, nil
		}
		proxyListCalls++
		listAction, ok := action.(k8stesting.ListActionImpl)
		if !ok || listAction.ListOptions.Continue == "" {
			items := make([]any, 0, listPageLimit)
			for i := 0; i < listPageLimit; i++ {
				items = append(items, proxyObject("a", fmt.Sprintf("gw-%d", i), nil, true).Object)
			}
			return true, &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": group + "/" + version, "kind": "LiteLLMProxyList",
				"metadata": map[string]any{"continue": "page2"}, "items": items,
			}}, nil
		}
		fetchedSecondPage = true
		return true, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": group + "/" + version, "kind": "LiteLLMProxyList",
			"metadata": map[string]any{},
			"items":    []any{proxyObject("a", "gw-tail", nil, true).Object},
		}}, nil
	})
	d := &Discovery{Dynamic: dyn, Namespaces: []string{"a"}}

	res := d.Discover(context.Background())

	if !fetchedSecondPage {
		t.Fatal("second page never fetched: discovery truncated after the first 500-item page")
	}
	if proxyListCalls != 2 {
		t.Errorf("proxy list calls = %d, want 2: one full page plus its continuation", proxyListCalls)
	}
	if got := res.TotalProxies(); got != listPageLimit+1 {
		t.Errorf("TotalProxies = %d, want %d accumulated across pages", got, listPageLimit+1)
	}
	if res.Diagnostics.Transport.Count != 0 {
		t.Errorf("transport = %d %v, want no truncation while reads finish under the cap",
			res.Diagnostics.Transport.Count, res.Diagnostics.Transport.Samples)
	}
}
