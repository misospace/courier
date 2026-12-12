# Terminal runtime diagnostics

When a `CoderRun` ends in a non-success terminal phase (`Failed`,
`NeedsHuman`, or `BlockedExternal`), the operator records
`status.terminalDiagnostic`: a bounded, redacted snapshot of how the
coordinator ended. It is captured **before pod cleanup**, is set once, and
survives pod deletion and controller restart. The purpose is to distinguish an
executor crash, a model transport error, continuation exhaustion, a verifier
rejection, and a Kubernetes/container failure after the pod needed to
diagnose them is gone.

## Categories

| Category | Meaning |
| --- | --- |
| `executor-crash` | The executor bootstrap/harness process failed before or around the model run, or a non-zero coordinator exit produced no valid handoff. |
| `model-transport-error` | The model/agent child process exited non-zero. |
| `continuation-exhaustion` | The bounded continuation budget was exhausted, or a no-progress loop was detected. |
| `verifier-rejection` | The verified world (git, the PR, or authoritative linkage) disagreed with the declared or expected outcome. |
| `kubernetes-failure` | Eviction, failed scheduling, OOMKill, or a lost pod. |
| `needs-decision` | The coordinator declared it needed a human decision. |
| `blocked-external` | The coordinator declared it was blocked on an external prerequisite. |
| `capacity-exhaustion` | Execution capacity, not task correctness, was confirmed exhausted by a structured provider signal. |
| `provider-unavailable` | The model provider repeatedly failed to serve this attempt without producing a structured allowance-exhaustion signal; the work was released for another capacity. |
| `forge-unavailable` | A forge read could not complete on a transient availability condition, so the world was never observed; the work was released for another capacity. |
| `workload-failure` | The trusted native coordinator explicitly classified its ending as the work's own failure — an undeclared ending, a declared `changes` with nothing integrated, or another verdict on the work, never on the infrastructure (#127). |
| `infrastructure-failure` | The trusted native coordinator explicitly classified its ending as an infrastructure failure around the work — a model gateway or stream failure, a status write that will not land, a publication transport failure. Recovery is the crashloop-bounded relaunch and resume, never a terminal verdict on the work (#127). |
| `unknown` | Evidence was missing or ambiguous. The operator never invents a cause. |

Classification uses the strongest available evidence: a concrete category the
executor emitted in its handoff wins; otherwise the trusted native terminal
result (#127) — `status.nativeResult` when it fences to the terminated pod's
incarnation, else the handoff's `result_kind` fallback — maps `needs_human`,
`blocked_external`, `capacity_exhausted`, `budget_exhausted` (a lane-declared
coordination budget spent without a declaration inside the enforced grace,
#901 — a verdict on the run's coordination, so it classifies as
`workload-failure`, never recoverable provider capacity), `workload_failed`,
and `infrastructure_failed` onto their categories, ahead of every
runtime-failure and exit-code heuristic; otherwise causal
Kubernetes/container
failure evidence (`OOMKilled`, `ContainerStatusUnknown`, authoritative eviction,
scheduling, or node-loss reasons; a `PodFailed` with no recorded terminated
state and no valid handoff; or a missing pod); otherwise a declared decision
or external block; otherwise a non-zero exit with no valid handoff is
`executor-crash`; otherwise `unknown`. `Error`, `Completed`, and `Shutdown` remain safe to display but do
not by themselves establish an infrastructure cause. The exact causal subsets
are maintained separately from the broader display allowlists in the operator.

The trusted result is recorded separately from this diagnostic, and its own
durable reason (`status.nativeResult.reason`) is a fixed code-owned label per
kind — the coordinator's declared evidence, question, or missing text stays
on the termination handoff and the source report, consistent with the
redaction policy below.

## Inspecting a run

While the `CoderRun` object exists:

```sh
kubectl get coderun <name> -n <namespace> -o jsonpath='{.status.terminalDiagnostic}' | jq .
kubectl get coderun <name> -n <namespace> -o yaml
kubectl describe coderun <name> -n <namespace>
```

The diagnostic's `container` block retains `podName`, `podUID`, `containerID`,
`image`, `nodeName`, `restartCount`, and `terminationReason`, so
kubectl-describe-equivalent inspection is possible after the pod is deleted.

## While the pod still exists

Before the pod is garbage-collected, inspect it directly with the retained
identity:

```sh
kubectl describe pod <podName> -n <namespace>
kubectl logs <podName> -c coordinator -n <namespace> --previous
```

## After the pod is deleted

Correlate the retained identity with node/runtime inspection and cluster events:

```sh
kubectl get events -n <namespace> --field-selector involvedObject.name=<podName>
```

A `kubernetes-failure` diagnostic with no `container` block means the pod was
already gone at capture; no container details are fabricated.

## Capacity reset hint

A `capacity-exhaustion` diagnostic may carry one extra field:

| Field | Meaning |
| --- | --- |
| `providerResetAt` | When the provider said the exhausted allowance may return. |

The value comes from the exhaustion handoff's
`provider_reset_after_seconds`, which every `COURIER_TERMINATION` producer
renders from the provider's own `Retry-After` hint: the native control process
reads it from the gateway response, and the legacy executor reads it from the
response headers the runtime serializes into its structured error event. The
operator turns the hint into an absolute deadline with its own capture clock
and records it here only when the handoff was validated, its declared outcome
is capacity exhaustion, and the hint is positive and within a 24-hour horizon.

The operator never invents the field. A missing, malformed, zero, or negative
hint leaves it absent, and so does every ending that is not a confirmed
capacity exhaustion — a transient rate limit never carries the hint, because
its `Retry-After` belongs to in-process retry policy. A provider `Retry-After`
beyond the 24-hour horizon is clamped down to the horizon by both producers
before the handoff, so the lane is held for the full horizon rather than
falling back to the plain window; the operator's own horizon check is a
defensive bound on durable state, not the normal clamp path.

`providerResetAt` is the durable evidence behind the lane cooldown, not the
cooldown itself. The `capacityCooldown.nextEligibleAt` on the `LaneProfile`
ends at the latest deadline across the contributing exhaustions — each event's
window end, or its validated `providerResetAt` when that is later — so
admission does not resume into capacity the provider says is still spent:

```sh
kubectl get laneprofile <name> -n <namespace> -o jsonpath='{.status.capacityCooldown}' | jq .
```

The deadline is recomputed from the retained per-run diagnostics, so it survives
a controller restart. On recompute, a stored `providerResetAt` more than 24
hours after its exhaustion marker is ignored, so no retained value can hold a
capacity identity past the horizon.

The read API returns the same value for one run. It appears as
`coordinator.providerResetAt` in the run detail response
(`GET /v1/runs/{name}`), and the read model copies it unchanged. Absence means
the operator recorded no authoritative hint. It does not mean no reset will
come, and the value is not the lane cooldown deadline. And like any stored
hint, one more than 24 hours after its exhaustion marker no longer holds the
lane: the cooldown recompute ignores it, so an aged `providerResetAt` in a run
detail is historical evidence, not a pending cooldown.

## Bounds and redaction

The reason is **operator-derived**: a short, allowlisted category label,
optionally followed by the kubelet's allowlisted `Terminated.Reason` and the
pod's `Status.Reason`, and (for the operator's own wedge-reap and pod-loss
ceiling paths) a fixed operator-controlled override. The executor's freeform
text — `needs-decision` questions, `blocked-external` missing descriptions,
verifier fail-reasons, bootstrap error strings — is never an input to the
diagnostic's reason. The user-facing explanation lives on the source issue
or pull request, where the executor's terminal handler posts it through the
registered-secret redactor.

The kubelet-derived and pod-derived text is constrained to a small allowlist
of values the runtime itself writes (`Completed`, `Error`, `OOMKilled`,
`ContainerStatusUnknown`, `Evicted`, `DeadlineExceeded`, `Preempt` for the
container; `Evicted`, `NodeAffinity`, `NodeLost`, `Shutdown`,
`Unschedulable`, `UnexpectedAdmissionError`, `Error`,
`ContainerStatusUnknown` for the pod). Any other value is dropped before it
reaches the operator-derived reason, so a non-pattern-matching secret in the
kubelet's `Terminated.Reason` or the pod's `Status.Reason` cannot land on
the durable status.

The reason is length-bounded to 1024 bytes and run through a defensive
pattern-redaction pass on whatever operator-derived text it does carry
(so a kubelet state reason that happens to look like a credential is
still replaced). Capture is best-effort, so an absent diagnostic is not
proof of success, and `unknown` means the evidence was missing or
ambiguous.

`container.terminationReason` applies the same allowlist, plus a hard
128-byte cap that mirrors the CRD's `+kubebuilder:validation:MaxLength=128`
in code. This prevents an overlong kubelet value from causing the API
server to reject the terminal status patch (which would block
terminalization and source reporting).

## How the diagnostic reaches the source

The diagnostic also decides how the run settles with its source.

An operational failure settles as the source's failed outcome. The Dispatch
task report carries `outcome: "failed"`. The item is not parked for a human.
The source's own attempt policy applies to the item. Examples are an executor
crash, a model transport error, a no-progress exhaustion, an infrastructure
failure, and a workload failure.

A genuine human decision keeps the blocked report. The Dispatch task report
carries `outcome: "blocked"`, and the Dispatch PR-fix queue receives its
`BLOCKED` mark. Examples are a `needs-decision` declaration and an operator
park such as the crashloop ceiling.

The failed report carries the diagnostic's category and its reason. For
example:

```text
coordinator failed (executor-crash): coordinator exited without a valid handoff
```

The category is the stable handle on the cause. The reason is the
operator-derived, bounded, and redacted text. The Dispatch task report has no
dedicated diagnostic field, so the category rides in the report's existing
`error` text. No new wire outcome or field is invented for it, and an older
Dispatch accepts the same report unchanged.
