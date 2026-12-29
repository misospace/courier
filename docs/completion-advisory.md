# Advisory independent completion check (#935)

A native coordinator can end a turn with a promise for later work or an
ambiguous stop: no valid outcome declaration, no active work behind it. A
model judging its own output can miss that. This document describes the
harness's answer — one narrow, advisory second opinion that is off by
default — and how to configure, observe, and roll it back.

The check never decides a run's ending. The deterministic machinery stays
the authority: the #901 coordination budget, the operator soft-stop, the
workspace-prerequisite latch, the clarification bound, and the publication
and no-progress checks. The judge advises; Courier still enforces.

## What it does

When a coordinator turn ends without tool requests and its final message is
not a valid outcome declaration, the harness can ask a separate, bounded
decision model one question about that stopped turn: did the run actually
finish its goal, or did it only promise future work without starting it?

The judge gets one bounded request in a conversation independent of the
coordinator's: a fixed framing plus a sanitized evidence summary — the mode,
the bounded goal, the bounded stopped message, the brief-ledger progress
counts, the remaining declared budget, and the declaration-parse failure
class. Every quoted field is framed as untrusted data. Untrusted fields
receive best-effort credential-shape masking before they are bounded:
credential-shaped spans are replaced with a placeholder by Courier's
last-line guard and the shared defensive pattern table, but this is not a
guarantee that arbitrary model text carries no credential. The judge
receives no transcript, no tools, no shell, no credentials, and no forge
access. The request carries the lane's declared lane-wide default
reasoning effort (#1213) like every other request of the run; the advisory
is not a lane role, so it has no role override.

Its answer must be exactly one JSON object:

```json
{"verdict":"continue","reason":"the goal is not done"}
```

The verdict is one of:

| Verdict | Meaning | What the harness does |
| --- | --- | --- |
| `continue` | The goal is not yet done; the run should continue its work. | In `act` mode: injects the harness's own clarification turn — the same bounded continuation the existing invalid-declaration path uses, consuming the same clarification budget — and the run proceeds. In `observe` mode: recorded only. |
| `suggest_human` | A human decision is needed. | Diagnostic only. |
| `suggest_external_wait` | An external prerequisite is missing. | Diagnostic only. |
| `ambiguous` | The judge cannot tell from the evidence. | Diagnostic only. |

Anything else — a malformed verdict, a timeout, a provider failure, an
unsupported configuration — degrades to the run's existing behavior. The
judge cannot assert success, fabricate a dependency, change lanes or
ownership, publish or merge, bypass validation, or override a deterministic
terminal result. Only the bounded continuation is ever automated, and it
consumes the run's existing budgets.

## When it triggers

The trigger is a deterministic policy evaluated before any judge request.
The check fires only when all of these hold:

- The turn ended without tool requests (`final`).
- The final message failed the outcome declaration parse — a verified
  completion never triggers the check.
- No model stream failed (a confirmed provider outage never triggers it).
- No workspace prerequisite is latched (a deterministic blocked outcome
  never triggers it).
- The operator soft-stop latch is not set (cancellation never triggers it).
- The budget-stop grace is not active (#901's enforced grace never triggers it).
- No brief work is in flight.
- The run has not spent its cap of **two** judge requests.
- The stop is not equivalent to one already judged: the stopped message is
  digested, and a repeated identical stop never earns a second request.

After the cap, every further stop skips without a request and the run ends
through its existing path — the baseline clarification while the
clarification budget remains, then the undeclared-ending workload failure.
There is no loop, no budget reset, and no infinite retry.

## Configuration

The decision-model binding is deployment configuration, never a lane role.
It rides the deployment's model gateway (`--model-gateway-url`) and the
lane's declared wire format, so a small local model served by the same
gateway works. The operator flags:

| Flag | Values | Meaning |
| --- | --- | --- |
| `--completion-advisory-mode` | `off` (default), `observe`, `act` | The check's rollout stage. |
| `--completion-advisory-model` | model identifier | The model the gateway serves the judge under. Required for `observe` and `act`. |

Startup fails fast on a half-configured binding: `observe` or `act` without
a model, a mode without `--model-gateway-url`, a mode without `--secure-mode`
(the check runs only in the native harness's control pod), or `off` with a
model set.

The Helm chart renders the same flags under `secure.completionAdvisory` when
`secure.enabled` is true; like every other `secure.*` block, the pair is
inert for a non-secure install:

```yaml
secure:
  modelGateway:
    url: http://litellm:4000/v1
  completionAdvisory:
    mode: observe
    model: qwen3-8b-local
```

The chart fails the render on the same contradictions the operator flags
reject. The operator renders the pair into every control pod it launches as
`COURIER_COMPLETION_ADVISORY_MODE` and
`COURIER_COMPLETION_ADVISORY_MODEL`; `courier-control` parses them at
startup. An unparseable or contradictory declaration in a running pod is
operator configuration the run cannot fix: the run declares `NeedsHuman`
with a `completion-advisory` capability entry instead of crashlooping.

### Modes

- **`off`** (default) — the disabled baseline. No judge request is ever
  made, no telemetry is emitted, and the run behaves exactly as it did
  before the check existed.
- **`observe`** — the check runs at its trigger point and records the
  verdict, but automates nothing: the run takes exactly the existing path
  (the clarification still fires). Use this stage to see what the judge
  would say on real runs before enabling automation.
- **`act`** — the `continue` verdict automates one bounded continuation:
  the harness's own clarification turn, which consumes the clarification
  budget. The check's per-run request cap (two) and duplicate-stop guard
  bound how many continuations it can automate; the clarification bound
  still governs the existing invalid-declaration path. Every other verdict
  is diagnostic.

### Rollback

Set `secure.completionAdvisory.mode` back to `off` (or clear it) and
upgrade the manager. The next control pods render no advisory environment
and every run takes the disabled baseline. No state, migration, or lane
change is involved: the binding is per-deployment configuration, and an
incarnation reads it once at startup.

## Telemetry

Each evaluation emits one `run.completion_advisory` structured event (Verbose,
so it reaches the log store at info level):

| Field | Meaning |
| --- | --- |
| `mode` | The configured mode (`observe` or `act`). |
| `trigger` | Empty when the judge was asked; otherwise the deterministic decline reason (`cap-reached`, `duplicate-stop`, and the never-override conditions). |
| `verdict` | The judge's verdict, when it gave one. |
| `outcome` | `continued` (the automated case), `observed` (diagnostic), `degraded` (the call or verdict failed), or `skipped` (the policy declined). |
| `reason` | The bounded judge reason, or the degradation detail. Model-authored text: bounded and redacted, never a status claim. |
| `model` | The decision model. |
| `advisory` | The 1-based index of the judge request in this run. |
| `elapsed_ms` | The request's wall time. |
| `usage_reported`, `input_tokens`, `output_tokens` | The provider's own report when it sent one; an explicit absence otherwise. |

A degraded evaluation carries `status: error` on the event — a fact about
the advisory path, never a run-status claim. The judge's request is also
tallied as a work request under the `completion-advisory` role, so the
terminal `model.telemetry` summary accounts for the check's spend.

## Failure boundaries

- **Malformed verdict** — degraded; the run keeps its existing behavior.
- **Judge timeout** (bounded at two minutes) or **provider failure** —
  degraded; the run keeps its existing behavior. The check never retries a
  failed judge request in-process.
- **Unsupported configuration** — the binding is validated at operator
  startup, at pod render, and at `courier-control` startup; a contradiction
  fails closed at the earliest point, and an unparseable one parks the run
  `NeedsHuman`.
- **Panicking or failing telemetry sink** — dropped where it stands; the
  check's decision and the run never learn of the loss.

## Non-goals

The check is not an interactive session replacement, a general multi-agent
planner, a new mandatory lane role, or a semantic veto over verified
completion. It adds no wall-clock deadline, requires no paid model, and has
no cross-repository dependency. Its whole contract is the paragraph above:
one bounded question at one decision point, one automated answer, and the
deterministic authority unchanged.