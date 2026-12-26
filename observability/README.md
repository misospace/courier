# Courier observability assets

Portable dashboard and alert-rule assets for Courier, implementing
[docs/observability-dashboards-and-alerts.md](../docs/observability-dashboards-and-alerts.md).
That document is the **normative specification**: it defines the views, the
health conditions, and the empty/unknown semantics in backend-neutral terms.
The files here are one rendering of it, not the definition.

## Purpose and framing

Everything in this directory is **opt-in**. Courier is observable as an
independently useful application through its own `/metrics` endpoint and
structured stdout logs; it never depends on Grafana, Alertmanager, Dispatch, or
any monitoring stack. Operators who want pre-built views and alerts can adopt
these assets as-is or as a starting point; operators with other backends should
implement the specification directly and are not promised identical assets or
feature parity.

## Layout

```
observability/
  rules/courier-alerts.yml     A1–A8 alert rules (Prometheus/vmalert compatible)
  dashboards/courier-overview.json  standalone Grafana dashboard (uid courier-overview)
  README.md                    this file
  doc.go, *_test.go            package documentation and asset tests
  testdata/                    golden summaries pinning asset content
```

## Installing the assets

**Alert rules (Prometheus).** Add the rule file to your Prometheus
configuration and point it at Courier's metrics endpoint (the operator's
`--metrics-bind-address`, default `:8080`; the Helm chart's
`serviceMonitor.enabled` renders the scrape objects, off by default):

```yaml
rule_files:
  - /etc/prometheus/rules/courier-alerts.yml
```

**Alert rules (VictoriaMetrics).** `vmalert` consumes the same file with
`-rule` / `-datasource.url` flags; the PromQL shapes used here are
VictoriaMetrics-compatible.

**Dashboard (Grafana).** Import `dashboards/courier-overview.json`. It is
standalone: one data-source template variable (`DS_PROMETHEUS`, matching
Prometheus or VictoriaMetrics data sources), no plugins, no folder
assumptions, and no dependence on any other dashboard.

### Through the Helm chart

The `courier` chart packages these same assets as opt-in resources. Every new
value defaults to off, so an existing install renders nothing new. Enable each
asset on its own:

```yaml
serviceMonitor:
  enabled: true
grafanaDashboards:
  enabled: true
  labels:
    grafana_dashboard: "1"
prometheusRule:
  enabled: true
```

`grafanaDashboards.enabled` renders a release-named ConfigMap
(`<release>-grafana-dashboards`) that holds this dashboard under the key
`courier-overview.json`. The build copies the JSON from this directory into the
chart, and the chart reads it back verbatim. It never rewrites the
`${DS_PROMETHEUS}` datasource variable or the panel `{{ }}` legend tokens. Point
a Grafana sidecar at the ConfigMap with a discovery label such as
`grafana_dashboard: "1"` shown above. A Grafana Operator `GrafanaDashboard` can
instead reference the ConfigMap with `configMapRef` and set its own selector and
datasource. Neither path makes the chart install a Grafana instance.

`prometheusRule.enabled` renders a namespaced `PrometheusRule`
(`<release>-prometheus-rules`). It carries the eight rules from
`rules/courier-alerts.yml` unchanged. Every expression, threshold, and severity
matches this file. The chart rewrites one thing: the A8 `CourierControllerDown`
matcher. See the next section.

## The one deployment-specific knob

`CourierControllerDown` (A8) matches scrape targets with
`up{job=~".*courier.*"}`. Adjust that job matcher to your scrape
configuration. Nothing else in these assets is deployment-specific.

The Helm chart scopes this matcher per release instead. A Prometheus scrape
labels every target with its Service name and namespace. Those are unique per
release, while the job label is not. The rendered rule matches
`up{service="<release>-metrics",namespace="<release namespace>"}`. Set
`prometheusRule.scrapeService` to match a different Service, or set
`prometheusRule.controllerDownMatcher` to replace the whole `up{...}` matcher.

## Missing state is rendered per identity

Three panels show a state that has no metric of its own: a configured binding
that has never completed a successful discovery, a lane whose
unsettled lifecycle report has no age yet or that has no unsettled report at
all, and a phase that is retained without an age or that has no retained run.
Each renders that state as one NaN-valued series per identity, using the
identity-enumerating series of the panel as the source of identities:

```
((<identity-enumerating series> unless on(<identity>) <primary metric>) * 0) / 0
```

The `unless` keeps exactly the identities that lack the primary series, `* 0`
gives them a zero-valued carrier, and `/ 0` turns that into NaN. The backend
therefore emits one series per missing identity whose value is never a
measured zero and never a number that could read as healthy. How a given
dashboard renders a NaN ("No value", "NaN", or omitted) is renderer-dependent
and is not guaranteed by these assets.

A global `absent(...)` cannot express this. It emits a sample only when NO
identity has a series, so the first source that succeeds, the first lane with
an unsettled report, or the first retained phase silently removes the
missing-state series for every other peer.

The enumeration has a coverage limit of its own: a source binding appears in
`courier_source_last_attempt_timestamp_seconds` only once it has been polled
at least once, because a skipped poll is not an attempt, and retirement deletes
that gauge with the binding's other current-state series. The missing state
therefore covers bindings that have been polled, never succeeded, and are
still live; a binding that has never been polled has no series anywhere and is
not enumerated, and a retired binding leaves the enumeration instead of
lingering as a stale never-succeeded.

## A2 compares queue-wait quantiles, not the mean

`CourierLaneSaturatedQueueWaitRising` (A2) fires when a lane sits at its
concurrency limit and its queue wait is getting worse. "Getting worse" is a
quantile comparison on `courier_coderun_queue_wait_seconds_bucket`: the p50
and the p90 are each compared across two consecutive 10m windows (the recent
window against the window 10m earlier), and the alert holds when EITHER
quantile is higher in the recent window.

The arithmetic mean of the queue wait (the `_sum` and `_count` series) is
deliberately not used. Under skewed queue waits the mean hides the tail: a
lane whose admissions move from typical to extreme keeps a flat mean, so a
mean-based comparison never sees it. The quantile comparison sees it as a
rising p90 even when the p50 and the mean stay flat.

A window without queue-wait samples yields no quantile value (NaN when the
bucket series exist without observations, no series at all when they do not
exist), so the comparison is false and the alert is suppressed rather than
inferred: no samples is missing telemetry, not a zero wait and not a rising
wait.

The quantile saturates at the highest configured bucket (3600s). Once more
than a tenth of a window's admissions exceed it, that window reports the top
bucket, so two windows beyond it compare equal and a tail that keeps
worsening past an hour is not visible in the p90 arm; the p50 arm still
catches a broad shift.

## OpenTelemetry pipelines: transport versus evaluator

OTLP is a **transport and data model, not an alert engine**. A viable OTel
integration names both halves:

- **Transport:** an OpenTelemetry Collector receives Courier's metrics (over
  OTLP or a scrape receiver) and optionally its structured stdout logs via a
  filelog receiver, and exports them to a TSDB.
- **Evaluator:** alert rules must run in something with a rules engine — a
  Prometheus server, VictoriaMetrics' `vmalert`, or a Grafana Mimir ruler.

Supported combinations:

| Transport | Evaluator | Dashboard | Alert catalogue |
| --- | --- | --- | --- |
| scrape `/metrics` | Prometheus / vmalert / Mimir ruler | any PromQL UI | supported |
| OTLP via Collector | Prometheus / vmalert / Mimir ruler | any TSDB UI | supported |
| OTLP via Collector | none | renders, but panels only | **unsupported** |
| OTel Collector processors only | — | — | **unsupported** |

The Collector's `routing`/`filter` processors may pre-process streams but are
not a general alert evaluator. An OTLP export with no evaluator renders the
dashboard but cannot evaluate the alert catalogue.

## What is deliberately excluded

**Connector panels and A9.** The dashboard implements specification sections
3.1–3.5 only. Section 3.6 (connector availability, exclusion pressure,
capability negotiation, protocol errors) and alert A9 are omitted because the
connector diagnostic signals do not exist yet (#291). Their absence affects no
other panel: Courier health is never gated on connector telemetry.

## Cardinality and privacy constraints

- Metric labels are bounded: the closed enums `source`, `lane`, `mode`,
  terminal `phase`, transition `from`/`to`, diagnostic `category`,
  verification and lifecycle `result`, token `kind`, and the discovery
  `reason` vocabulary, plus the configured binding identities `queue` (the
  source's queue lane) and `agent` (the binding's source agent identity, empty
  for a legacy bare binding). Run IDs, repository names, issue numbers, and
  error strings are never metric labels.
- Per-run correlation (`run_id`) lives in the structured log stream, not in
  metric dimensions; join it in logs, not in these panels.
- Log-derived views inherit Courier's redaction-before-export; integrations
  must not re-introduce unredacted content.
- Metrics and log retention are the deployed stack's responsibility; each
  panel's description states the effective window it shows.

## Unsupported combinations

Mirroring specification section 7:

- Identical dashboards, rules, or queries across backends is not promised;
  a backend may implement a subset but must mark unavailable views rather
  than render them as healthy.
- OTLP with no rules-engine evaluator cannot evaluate the alert catalogue.
- Any dependency on Dispatch telemetry for Courier health.
- Any dependency on specific namespaces, cluster or node names, credential
  sources, notification routes, Grafana, or Alertmanager.
- These assets are not deployment manifests; scraping and notification routing
  are downstream concerns.

## Verification

`go test ./observability/` validates both assets: every dashboard and alert
expression must parse as PromQL, reference only metrics Courier's collectors
actually register, and stay within the bounded label budget — the same budget
of label names for the rules and the dashboard. A golden summary pins the
dashboard's panel/query content so edits are deliberate. The alert scenarios
and the per-identity missing-state targets are evaluated against recorded
metrics, so the semantics above (a quantile comparison that fires on a rising
tail, a missing state emitted as its own series next to a healthy peer) are
checked, not just documented.

The Helm chart packages these two files verbatim. Its chart tests fail when the
packaged copy drifts from the files here, and the chart release job compares the
files inside the packaged OCI chart against this directory.

## Gaps the dashboard cannot paper over

Several specification views are marked "gap" or "partial" because the
underlying signals do not exist yet: per-source availability and discovery
latency, report latency, runs past their retention window, and restart causes.
Panels here render only what is computable today; see the specification's
section 2 for the full instrumentation-gap inventory.
