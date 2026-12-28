# Courier

Courier is a Kubernetes operator that runs autonomous coding *coordinators* in
pods. You feed it an issue (or a PR with feedback); it runs a coordinator that
plans, delegates to model sub-agents, locally validates and publishes a change,
then hands control back to the operator to observe CI, and a human to merge or
send back with feedback. A failed check follows the source's failure policy.

It is **model-agnostic** (run any models — cloud APIs, local servers, or a mix)
and **source-agnostic** (dispatch, GitHub labels, cron, CLI, and a web UI are all
adapters, none a dependency). It is **local-capable, not local-constrained**:
built so consumer-hardware local models can iterate their way to a locally
validated published PR, but equally happy driving cloud models.

Courier replaces a narrow one-shot executor with a long-lived, resumable
coordinator that can take feedback and iterate locally, then hand published work
to the operator for external verification — the loop that helps a model converge
on a change ready for human review.

Courier is designed as general infrastructure that anyone can run, not as a
system scoped to one operator's problems. Its core does not require a particular
organization, cluster, model provider, source queue, forge, or hardware: those
choices enter through `LaneProfile`, source adapters, executor implementations,
and forge clients. The GitHub + OpenCode path currently checked in is the first
reference deployment and a replaceable bootstrap configuration, not a product
boundary.

## Status

Courier is functional end to end. It can admit a `CoderRun`, claim its source
work, derive or adopt a branch, launch a coordinator, and map the completed pod
back to review/needs-human state. The legacy single-pod OpenCode coordinator
remains the default execution path and is explicitly insecure; the resumable
native harness (trusted control/broker/worker topology in `internal/harness/`
and `internal/topology/`, served by `cmd/courier-control`,
`cmd/courier-worker`, and `cmd/courier-broker`) has landed and is available as
an opt-in deployment-level secure mode (`--secure-mode`); model-facing forge
reads travel over an authenticated, broker-mediated route with a closed
read-only vocabulary, and PR creation goes through the broker's typed
publication route (#872, #127). Liveness recovery —
heartbeat liveness window, crashloop ceiling, and terminal reaping
(`internal/controller/liveness.go`, `internal/controller/reap.go`) — is
implemented. See [BOOTSTRAP.md](./BOOTSTRAP.md) for the legacy executor
contract and a manual first-run example, and [HARNESS.md](./HARNESS.md) for the
native harness contract. Contributor conventions are in
[AGENTS.md](./AGENTS.md). Security issues should be reported privately; see
[SECURITY.md](./SECURITY.md).

## Prerequisites

Building and testing this repository from source requires **git >= 2.41**
(CI runs git 2.43+). Worker-artifact validation unpacks delivered bundles with
`git bundle unbundle` into a quarantined object directory
(`GIT_OBJECT_DIRECTORY`, see `internal/git/bundle.go`); on git <= 2.40 that
command resolves the surrounding repository's local refs (including
`refs/courier/*`) against the quarantine store and dies with
`fatal: bad object <ref>` even for a fully self-contained bundle, which
`internal/harness` surfaces as `bundle is malformed or not self-contained`.
Upstream made bundle verification a connectivity check in git 2.41. On
Debian 12 / Ubuntu 22.04-era git (2.39) several `internal/harness` tests
(for example `TestPublicationChainEndToEnd`) fail from this version gap alone;
upgrade git before treating those failures as real.

## Development setup

One documented, non-interactive command prepares a clean checkout — no sudo,
no global config mutation, no git-hook installation:

```sh
hack/bootstrap.sh
```

It ensures a pinned, checksum-verified [mise](https://mise.jdx.dev) (user-scoped,
only when absent), then installs the pinned toolchain declared in
`.mise/config.toml` with `.mise/mise.lock` as committed lock data, plus
`controller-gen`, `setup-envtest`, and envtest assets from the Makefile pins —
no GNU make required (the `make` targets stay available where make is
installed). Re-running it is a no-op. Local dev tool versions live in
that config and lock (CI and the images pin independently; bump them
together).

After setup, verification is explicit:

```sh
mise run check # CI static job: generated-code diff, tidy diff, gofmt, vet, build, image-gating scripts
mise run test    # authoritative: codegen, fmt, vet, go test -race, envtest assets
```

Later shell commands reuse the same environment with `mise exec -- <command>`;
`mise run <task>` works without any shell activation. When the launcher's
directory (default `$HOME/.local/bin`, or `MISE_INSTALL_DIR`) is not on your
`PATH`, invoke it by the absolute path its ready report prints, e.g.
`"$HOME/.local/bin/mise" run check` — no shell activation required. `git` is a
host prerequisite that bootstrap fails clearly on when missing or too old; set
`BOOTSTRAP_ALLOW_OLD_GIT=1` to proceed knowingly on older git. GNU make is
optional: the tasks above do not require it. Without a C compiler, `mise run
test` fails fast saying so — the race suite requires cgo.

## Install

Published releases use the OCI chart `oci://ghcr.io/misospace/charts/courier`.
Replace `0.1.0` with the release you want:

```sh
helm install courier oci://ghcr.io/misospace/charts/courier \
  --version 0.1.0 \
  --namespace courier-system --create-namespace
```

A clean install pulls only the published chart and its referenced manager and
coordinator images. The chart defaults the manager image to
`ghcr.io/misospace/courier:0.1.0` and the coordinator image to
`ghcr.io/misospace/courier-opencode:0.1.0`; override the existing native values or
manager args when deploying a different executor configuration. A lane can
select a repository-specific coordinator/toolchain image with
`LaneProfile.spec.runtimeImage`; the optional published
`ghcr.io/misospace/courier-go:0.1.0` image is the first Courier dogfood example.

For local development, build the dependency and install from source instead:

```sh
helm dependency build charts/courier
helm install courier charts/courier --namespace courier-system --create-namespace
```

The chart installs the `CoderRun`/`LaneProfile` CRDs, the manager's RBAC, and the
Deployment. Deployment-specific choices — forge remote, credential secrets,
coordinator image — are plain values in `charts/courier/values.yaml`; nothing
assumes a particular cluster or GitOps tooling. Lanes can be supplied to the
manager as bootstrap config, and the manager creates and updates those
LaneProfiles itself, so installers never need to apply LaneProfile CRs beside
the release: set `laneProfiles` in the chart values and the manager receives
the lanes through its mounted bootstrap config file. Separately applied
(user-managed) LaneProfile CRs remain supported. See
[BOOTSTRAP.md](./BOOTSTRAP.md) for both paths.

Secure mode adds one cluster requirement: every run's broker must reach the
Kubernetes API server on port 443. Under identity-based CNIs such as Cilium,
the API server carries a reserved identity that plain NetworkPolicy `ipBlock`
rules cannot match, so the run namespace needs a companion policy from the CNI
itself. On Cilium, apply a `CiliumNetworkPolicy` like this in the run
namespace:

```yaml
apiVersion: cilium.io/v2
kind: CiliumNetworkPolicy
metadata:
  name: courier-broker-apiserver
spec:
  endpointSelector:
    matchLabels:
      courier.misospace.dev/component: broker
  enableDefaultDeny:
    ingress: false
    egress: false
  egress:
    - toEntities:
        - kube-apiserver
```

Without it, preflight's broker probe stops each run with a `BrokerEgress`
verdict instead of launching a broker that cannot reach the API server.
`enableDefaultDeny` keeps the companion policy additive. The companion policy
adds the API-server path. It does not decide the broker's default-deny mode,
so the run's own NetworkPolicy stays in sole charge of the broker's ingress
and egress. That NetworkPolicy already denies the broker every ingress except
from control, and every egress except DNS and TCP 443. The companion policy
therefore widens only the API-server path. The `ingress`/`egress` form of the
field needs a Cilium release that accepts it. Older releases take a boolean
and reject this form.
IP-based CNIs (kube-proxy) need nothing extra.

### Network policies: two roles

The chart installs no NetworkPolicy of its own. It renders one only behind an
explicit opt-in, and the opt-ins differ. Two need secure mode: the
model-gateway egress policy (`secure.enabled` plus a fully specified
`secure.modelGateway.networkPolicy` block) and the dependency-cache policy
(`secure.enabled` plus `secure.dependencyCache.enabled`). A third ships with
the console's header mode (console enabled, header auth, trusted header); it
default-denies ingress to the console pods except the trusted proxy and is
documented with the console in [docs/operator-console.md](./docs/operator-console.md).

A default, non-secure install creates no chart NetworkPolicy and needs no
node-IP, CIDR, or CNI-specific exception to start; policies you apply
yourself, like the Cilium companion above, stay untouched. Chart tests guard
that default-off posture for every chart-owned policy.

Per-run isolation in secure mode is the second role, and it is not optional.
When `secure.enabled` is true, the operator creates one NetworkPolicy for
each run's control, worker, and broker pods before it launches any run pod.
The chart policies and the per-run policies do different jobs: the gateway
policy only adds a path (control pods may reach the model gateway); the
dependency-cache policy constrains the cache pod itself (no egress, ingress
only from the run's workers and control pods on the cache port); the console
policy guards the console's header identity; the per-run policies fence
untrusted workers.
Secure-mode tests require the per-run policies to exist before any run pod
is created.

### Usage correlation

Every native run's `model.call` and `model.telemetry` events carry run
identity: the run name, the run UID, the lane name, the repo, and the role.
They also carry the model id the gateway sees. The lane name rides the run's
existing pod environment as `COURIER_LANE`, so an operator can join gateway
usage to a run.

A gateway request carries a spend report, or it carries none.
`status.telemetry.spendState` names how much of the run `spendUsd` covers:
`reported` when the gateway priced every model request, `partial` when it
priced some of them, and `unknown` when it priced none. `spendUsd` sums the
gateway's own prices and appears with `reported` and `partial`. A run with no
price records the explicit `unknown`, never a zero. The read API run detail
serves these facts in a nonsecret `usage` block. No credential material crosses
that projection. A run that ends before its first model request records no
telemetry, so a capability-gate failure keeps its probe spend in the logs.

Upgrade, rollback, and RBAC guidance for these fields lives in
[docs/observability-signals-and-health.md](docs/observability-signals-and-health.md)
and [docs/native-graduation-runbook.md](docs/native-graduation-runbook.md).

## Design

- **Inform, don't constrain.** Give the coordinator context and tools; trust its
  judgment. Prompts are goals plus tools, not scaffolding.
- **The world is the source of truth.** Git, the PR, and CI are ground truth;
  internal state is a hint reconciled toward the world.
- **No wall-clock deadlines.** Bound *stuck* (via activity liveness), not
  *duration*. Long runs on slow hardware are fine. The only duration bound is
  the coordination budget a lane opts into on `spec.budget` (#901), enforced
  by the harness.
- **Thin harness.** Git for durable state, the log stack for transcripts,
  Kubernetes for lifecycle. Build only what nothing else provides.

See [DESIGN.md](./DESIGN.md) for the full architecture — CRDs, reconcile loop,
checkpointing, liveness, contention, sources, and MCP surface.

## Custom resources

- **`CoderRun`** — one immutable attempt at one goal (resolve an issue or fix a
  PR). Carries its own resumable checkpoint in status; self-reaping.
- **`LaneProfile`** — a reusable model ensemble (which models fill the
  coordinator/coder/reviewer roles), concurrency, runtime framing, and an
  optional execution image. The seam that keeps Courier model- and
  toolchain-agnostic.

To free a lane's models without killing work in progress, suspend it:

```sh
kubectl annotate laneprofile local courier.misospace.dev/suspend=true   # finish in-flight runs, take nothing new
kubectl annotate laneprofile local courier.misospace.dev/suspend-        # resume
```

## License

Courier is licensed under **AGPL-3.0-only**. See [LICENSE](./LICENSE), [NOTICE](./NOTICE), and [licensing and corresponding source](./docs/licensing.md). Earlier Apache-2.0 grants remain valid; the original license is preserved in [LICENSES/Apache-2.0.txt](./LICENSES/Apache-2.0.txt).
