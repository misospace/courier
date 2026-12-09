// Package litellm discovers LiteLLM operator custom resources (LiteLLMProxy,
// LiteLLMModel) through a dynamic unstructured client and reports bounded
// capability diagnostics through the connector emitter. The subsystem is
// opt-in: it does nothing until a caller constructs a Discovery and registers
// it with the manager, and it never requires the operator's CRDs to exist.
package litellm

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/misospace/courier/internal/connector"
)

const (
	connectorName = "litellm"

	group   = "litellm.home-operations.com"
	version = "v1alpha1"

	proxyResource = "litellmproxies"
	modelResource = "litellmmodels"

	listPageLimit   = 500
	maxListItems    = 5000
	maxSamples      = 5
	defaultInterval = time.Minute
)

// errListTruncated marks a read that hit maxListItems before its pages ended.
var errListTruncated = errors.New("litellm discovery: list truncated at item cap")

var (
	proxyGVR = schema.GroupVersionResource{Group: group, Version: version, Resource: proxyResource}
	modelGVR = schema.GroupVersionResource{Group: group, Version: version, Resource: modelResource}
)

// NamespaceStatus is one namespace's bounded outcome of a discovery pass.
type NamespaceStatus struct {
	Namespace string
	Proxies   int
	Models    int
	Forbidden bool
}

// CategoryDiagnostic bounds one finding category to a count plus a
// fixed-capacity name sample, so cluster fan-out cannot grow the payload.
type CategoryDiagnostic struct {
	Count   int
	Samples []string
}

func (c *CategoryDiagnostic) add(sample string) {
	c.Count++
	if len(c.Samples) < maxSamples {
		c.Samples = append(c.Samples, sample)
	}
}

// Diagnostics are the bounded findings of one discovery pass. Every category
// carries counts and samples only; raw API errors never reach it.
type Diagnostics struct {
	// CRDsAbsent is cluster-global: the kind has no mapping in scope.
	CRDsAbsent bool
	// Forbidden samples namespace names whose List was refused.
	Forbidden CategoryDiagnostic
	// Ambiguous samples models served by two or more proxies.
	Ambiguous CategoryDiagnostic
	// Dangling samples models whose spec.proxyRef names a proxy confirmed
	// absent from a fully observed namespace.
	Dangling CategoryDiagnostic
	// OutOfScope samples pinned models whose target proxy cannot be observed
	// — the namespace is unlisted or the proxy is selector-excluded — so the
	// pin is neither confirmed bound nor dangling; informational, never degraded.
	OutOfScope CategoryDiagnostic
	// NotReady samples proxies lacking a current Ready=True condition.
	NotReady CategoryDiagnostic
	// Unserved samples Ready proxies that neither a discovered model nor
	// upstream's own status.observedModels count evidences as served, and
	// only where every listed namespace's model inventory was read; an empty
	// inventory stays NoModels' own finding.
	Unserved CategoryDiagnostic
	// Transport samples "<namespace>/<resource>:<class>" for List calls that
	// failed for other reasons; the class is bounded, the body never is.
	Transport CategoryDiagnostic
	NoProxies bool
	NoModels  bool
}

// Result is one bounded discovery pass, including the availability decision
// and the capability state reported alongside it.
type Result struct {
	Namespaces   []NamespaceStatus
	Diagnostics  Diagnostics
	Capability   string
	Availability string
}

// TotalProxies sums the proxy counts of every namespace in the pass.
func (r Result) TotalProxies() int {
	total := 0
	for _, ns := range r.Namespaces {
		total += ns.Proxies
	}
	return total
}

// TotalModels sums the model counts of every namespace in the pass.
func (r Result) TotalModels() int {
	total := 0
	for _, ns := range r.Namespaces {
		total += ns.Models
	}
	return total
}

func (r Result) allNamespacesForbidden() bool {
	if len(r.Namespaces) == 0 {
		return false
	}
	for _, ns := range r.Namespaces {
		if !ns.Forbidden {
			return false
		}
	}
	return true
}

func (r Result) degraded() bool {
	return r.Diagnostics.Forbidden.Count > 0 ||
		r.Diagnostics.Ambiguous.Count > 0 ||
		r.Diagnostics.Dangling.Count > 0 ||
		r.Diagnostics.NotReady.Count > 0 ||
		r.Diagnostics.Unserved.Count > 0 ||
		r.Diagnostics.NoProxies ||
		r.Diagnostics.NoModels
}

// summary renders the bounded findings — a count and capped name sample per
// category — for the connector diagnostic's redacted, debug-gated log half.
func (dg Diagnostics) summary() string {
	var b strings.Builder
	add := func(name string, c CategoryDiagnostic) {
		fmt.Fprintf(&b, " %s=%d", name, c.Count)
		if len(c.Samples) > 0 {
			fmt.Fprintf(&b, "[%s]", strings.Join(c.Samples, ","))
		}
	}
	if dg.CRDsAbsent {
		b.WriteString(" crdsAbsent=true")
	}
	add("forbidden", dg.Forbidden)
	add("ambiguous", dg.Ambiguous)
	add("dangling", dg.Dangling)
	add("outOfScope", dg.OutOfScope)
	add("notReady", dg.NotReady)
	add("unserved", dg.Unserved)
	add("transport", dg.Transport)
	if dg.NoProxies {
		b.WriteString(" noProxies=true")
	}
	if dg.NoModels {
		b.WriteString(" noModels=true")
	}
	return strings.TrimPrefix(b.String(), " ")
}

// decide maps the pass outcome onto the closed capability and availability
// vocabularies; precedence (absent, then unreachable, then degraded) is the
// decision itself, not an implementation detail.
func (r *Result) decide() {
	switch {
	case r.Diagnostics.CRDsAbsent:
		r.Capability = connector.CapabilityUnsupported
		r.Availability = connector.AvailabilityUnsupported
	case r.allNamespacesForbidden(), r.Diagnostics.Transport.Count > 0:
		r.Capability = connector.CapabilitySupported
		r.Availability = connector.AvailabilityUnreachable
	case r.degraded():
		r.Capability = connector.CapabilitySupported
		r.Availability = connector.AvailabilityDegraded
	default:
		r.Capability = connector.CapabilitySupported
		r.Availability = connector.AvailabilityAvailable
	}
}

type proxyEntry struct {
	key       string
	namespace string
	selector  labels.Selector
	ready     bool
	serving   bool
}

type modelEntry struct {
	key       string
	namespace string
	labels    map[string]string
	ref       string
	refNS     string
}

// Discovery lists LiteLLM operator resources with a dynamic client and emits
// connector diagnostics per pass. It is a manager.Runnable and leader-elected
// by the manager default, like internal/bootstrap's reconciler.
type Discovery struct {
	Dynamic       dynamic.Interface
	Namespaces    []string
	ProxySelector labels.Selector
	Emitter       *connector.Emitter
	Interval      time.Duration
	Logger        logr.Logger
}

// Start registers the connector, runs one immediate pass, then a pass per tick
// until ctx ends. Pass outcomes are reported through diagnostics and logs,
// never returned.
func (d *Discovery) Start(ctx context.Context) error {
	if d.Dynamic == nil {
		return errors.New("litellm discovery: Dynamic client is required")
	}
	interval := d.Interval
	if interval <= 0 {
		interval = defaultInterval
	}
	d.Emitter.RegisterConnector(connectorName, map[string][]string{
		connector.SignalAvailability: {
			connector.AvailabilityAvailable,
			connector.AvailabilityDegraded,
			connector.AvailabilityUnreachable,
			connector.AvailabilityUnsupported,
			connector.AvailabilityUnknown,
		},
	})

	d.Discover(ctx)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			d.Discover(ctx)
		}
	}
}

// Discover runs one bounded pass over every configured namespace, classifies
// list failures and proxy/model bindings, reports the pass diagnostics, and
// returns the bounded summary.
func (d *Discovery) Discover(ctx context.Context) Result {
	res := Result{Namespaces: make([]NamespaceStatus, 0, len(d.Namespaces))}
	proxies := map[string]proxyEntry{}
	var models []modelEntry
	// observed records namespaces whose proxy List succeeded; a pin can
	// only be confirmed dangling where the proxy inventory is complete.
	observed := map[string]bool{}
	// modelsComplete is cleared once any namespace's model List fails, even
	// another's: an explicit pin in an unreadable namespace can serve a proxy
	// this pass sees, so no proxy's unserved state is then established.
	modelsComplete := true

	for _, ns := range d.Namespaces {
		st := NamespaceStatus{Namespace: ns}

		items, err := d.listKind(ctx, proxyGVR, ns, listOptions(d.ProxySelector))
		if err != nil {
			d.recordListError(&res, &st, ns, proxyResource, err)
		} else {
			observed[ns] = true
		}
		for _, item := range items {
			entry := proxyEntry{
				key:       ns + "/" + item.GetName(),
				namespace: ns,
				selector:  proxySelector(item),
				ready:     proxyReady(item),
				serving:   proxyReportsModels(item),
			}
			proxies[entry.key] = entry
			st.Proxies++
			if !entry.ready {
				res.Diagnostics.NotReady.add(entry.key)
			}
		}

		items, err = d.listKind(ctx, modelGVR, ns, listOptions(nil))
		if err != nil {
			d.recordListError(&res, &st, ns, modelResource, err)
			modelsComplete = false
		}
		for _, item := range items {
			models = append(models, modelFrom(item))
		}
		st.Models = len(items)

		if st.Forbidden {
			res.Diagnostics.Forbidden.add(ns)
		}
		res.Namespaces = append(res.Namespaces, st)
	}

	for _, m := range models {
		if m.ref != "" {
			if _, ok := proxies[m.refNS+"/"+m.ref]; ok {
				continue
			}
			// Absence is only confirmed where the pin's namespace was listed
			// with an unfiltered proxy inventory; upstream matchingModels
			// spans namespaces, so an unobserved target is out of scope, not
			// a missing proxy.
			if observed[m.refNS] && d.ProxySelector == nil {
				res.Diagnostics.Dangling.add(m.key)
			} else {
				res.Diagnostics.OutOfScope.add(m.key)
			}
			continue
		}
		if servingProxies(proxies, m) >= 2 {
			res.Diagnostics.Ambiguous.add(m.key)
		}
	}

	if res.TotalModels() > 0 && modelsComplete {
		for _, key := range unservedProxies(proxies, models) {
			res.Diagnostics.Unserved.add(key)
		}
	}

	res.Diagnostics.NoProxies = res.TotalProxies() == 0
	res.Diagnostics.NoModels = res.TotalModels() == 0

	res.decide()
	d.Emitter.Capability(connectorName, connector.CapabilityDiscovery, res.Capability)
	// The metric half carries the aggregate availability state; the bounded
	// counts and capped samples ride the redacted debug-gated log half (§6.1, §6.3).
	d.Emitter.DiagnosticDetail(connectorName, connector.SignalAvailability, res.Availability, res.Diagnostics.summary())

	d.logger().Info("litellm discovery pass",
		"namespaces", len(res.Namespaces),
		"proxies", res.TotalProxies(),
		"models", res.TotalModels(),
		"capability", res.Capability,
		"availability", res.Availability,
		"crdsAbsent", res.Diagnostics.CRDsAbsent,
		"forbidden", res.Diagnostics.Forbidden.Count,
		"ambiguous", res.Diagnostics.Ambiguous.Count,
		"dangling", res.Diagnostics.Dangling.Count,
		"outOfScope", res.Diagnostics.OutOfScope.Count,
		"notReady", res.Diagnostics.NotReady.Count,
		"unserved", res.Diagnostics.Unserved.Count,
		"transport", res.Diagnostics.Transport.Count,
	)
	return res
}

// listKind pages one kind in one namespace, accumulating at most maxListItems:
// paging bounds the round trips, the item cap bounds the accumulated slice,
// and a read that cannot finish within either is an incomplete read, reported
// as such and never mistaken for availability.
func (d *Discovery) listKind(ctx context.Context, gvr schema.GroupVersionResource, ns string, opts metav1.ListOptions) ([]unstructured.Unstructured, error) {
	opts.Limit = listPageLimit
	var items []unstructured.Unstructured
	for {
		list, err := d.Dynamic.Resource(gvr).Namespace(ns).List(ctx, opts)
		if err != nil {
			return nil, err
		}
		items = append(items, list.Items...)
		if list.GetContinue() == "" {
			return items, nil
		}
		if len(items) >= maxListItems {
			return nil, errListTruncated
		}
		opts.Continue = list.GetContinue()
	}
}

// recordListError folds a List failure onto bounded diagnostics: an unmapped
// kind is cluster-global absence, a truncated paged read and a 404 about the
// namespace itself are bounded incomplete-read findings, a 404 on the
// collection path means the CRD is not served, a 403 is per-namespace, and
// anything else keeps only its bounded class.
func (d *Discovery) recordListError(res *Result, st *NamespaceStatus, ns, resource string, err error) {
	switch {
	case errors.Is(err, errListTruncated):
		res.Diagnostics.Transport.add(ns + "/" + resource + ":truncated")
	case meta.IsNoMatchError(err):
		res.Diagnostics.CRDsAbsent = true
	case apierrors.IsNotFound(err) && !namespaceNotFound(err):
		res.Diagnostics.CRDsAbsent = true
	case apierrors.IsForbidden(err):
		st.Forbidden = true
	default:
		res.Diagnostics.Transport.add(ns + "/" + resource + ":" + transportClass(err))
	}
}

// namespaceNotFound reports a 404 whose target is the namespace itself, which
// a mistyped namespace returns; reading it as CRD absence would report the
// whole connector unsupported instead of the one bad namespace.
func namespaceNotFound(err error) bool {
	var statusErr *apierrors.StatusError
	if !errors.As(err, &statusErr) || statusErr.ErrStatus.Details == nil {
		return false
	}
	return statusErr.ErrStatus.Details.Kind == "namespaces"
}

func (d *Discovery) logger() logr.Logger {
	if d.Logger.GetSink() == nil {
		return logr.Discard()
	}
	return d.Logger
}

// transportClass buckets an unclassified List error without retaining its body.
func transportClass(err error) string {
	switch {
	case namespaceNotFound(err):
		return "namespace-absent"
	case apierrors.IsTimeout(err):
		return "timeout"
	case apierrors.IsServerTimeout(err):
		return "server-timeout"
	case apierrors.IsServiceUnavailable(err):
		return "unavailable"
	default:
		return "other"
	}
}

func listOptions(selector labels.Selector) metav1.ListOptions {
	opts := metav1.ListOptions{}
	if selector != nil {
		opts.LabelSelector = selector.String()
	}
	return opts
}

// proxySelector returns nil for an omitted or null selector, which adopts every
// unpinned model; a present non-map or otherwise invalid selector matches
// nothing, so it can never be read as adopt-everything.
func proxySelector(item unstructured.Unstructured) labels.Selector {
	raw, found, _ := unstructured.NestedFieldNoCopy(item.Object, "spec", "modelSelector")
	if !found || raw == nil {
		return nil
	}
	body, ok := raw.(map[string]any)
	if !ok {
		return labels.Nothing()
	}
	var sel metav1.LabelSelector
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(body, &sel); err != nil {
		return labels.Nothing()
	}
	converted, err := metav1.LabelSelectorAsSelector(&sel)
	if err != nil {
		return labels.Nothing()
	}
	return converted
}

// proxyReady reports a current Ready=True condition: upstream stamps the
// proxy's generation on every condition write, so a Ready left behind by an
// older generation says nothing about the current spec.
func proxyReady(item unstructured.Unstructured) bool {
	conds, found, err := unstructured.NestedSlice(item.Object, "status", "conditions")
	if err != nil || !found {
		return false
	}
	for _, c := range conds {
		cond, ok := c.(map[string]any)
		if !ok {
			continue
		}
		condType, _, _ := unstructured.NestedString(cond, "type")
		if condType == "Ready" {
			status, _, _ := unstructured.NestedString(cond, "status")
			if status != "True" {
				return false
			}
			observed, found, err := unstructured.NestedInt64(cond, "observedGeneration")
			if found && err == nil && observed < item.GetGeneration() {
				return false
			}
			return true
		}
	}
	return false
}

// proxyReportsModels reads upstream's own serving evidence: markReady stamps
// status.observedModels with the cluster-wide count of models folded into the
// config, so a positive count covers explicit pins from namespaces this pass
// never listed. The field is omitted at zero and absent until first ready.
func proxyReportsModels(item unstructured.Unstructured) bool {
	models, found, err := unstructured.NestedInt64(item.Object, "status", "observedModels")
	return err == nil && found && models > 0
}

func modelFrom(item unstructured.Unstructured) modelEntry {
	ref, _, _ := unstructured.NestedString(item.Object, "spec", "proxyRef")
	refNS, _, _ := unstructured.NestedString(item.Object, "spec", "proxyNamespace")
	if refNS == "" {
		refNS = item.GetNamespace()
	}
	return modelEntry{
		key:       item.GetNamespace() + "/" + item.GetName(),
		namespace: item.GetNamespace(),
		labels:    item.GetLabels(),
		ref:       ref,
		refNS:     refNS,
	}
}

// unservedProxies returns the sorted Ready proxy keys no discovered model is
// eligible to serve and whose status reports no folded models, the case
// upstream still marks Ready (markReady renders zero models happily): an
// explicit proxyRef pins to that proxy regardless of selector or namespace;
// an unpinned model is adopted only by same-namespace proxies with an omitted
// or matching modelSelector. A serving status therefore vouches for pins this
// pass could not observe, the way matchingModels spans namespaces upstream.
func unservedProxies(proxies map[string]proxyEntry, models []modelEntry) []string {
	served := make(map[string]bool, len(proxies))
	for _, m := range models {
		if m.ref != "" {
			key := m.refNS + "/" + m.ref
			if _, ok := proxies[key]; ok {
				served[key] = true
			}
			continue
		}
		for key, p := range proxies {
			if p.namespace == m.namespace && (p.selector == nil || p.selector.Matches(labels.Set(m.labels))) {
				served[key] = true
			}
		}
	}
	var unserved []string
	for key, p := range proxies {
		if p.ready && !p.serving && !served[key] {
			unserved = append(unserved, key)
		}
	}
	sort.Strings(unserved)
	return unserved
}

func servingProxies(proxies map[string]proxyEntry, m modelEntry) int {
	serving := 0
	for _, p := range proxies {
		if p.namespace != m.namespace {
			continue
		}
		if p.selector == nil || p.selector.Matches(labels.Set(m.labels)) {
			serving++
		}
	}
	return serving
}
