# Bootstrap dogfood path

The MVP uses a temporary headless OpenCode coordinator so Courier can begin
working on Courier before the resumable harness is complete.

This is one bootstrap assembly, not a required Courier stack. Courier is general
infrastructure intended for any operator to run; it is not scoped to the
original operator's organization or problems. Its core is model-, provider-,
source-, forge-, and hardware-agnostic, so operators can supply different
adapters, credentials, model gateways, and executor images without changing the
lifecycle machinery. The GitHub remote template, Secret names, OpenCode image,
and example LiteLLM model below are deployment defaults for this first dogfood
path and are all replaceable.

## Runtime requirements

The image selected with `--executor-image` must contain:

- `/usr/local/bin/courier-executor` built from `./cmd/courier-executor`;
- `git`;
- `ssh` (the executor's remote-publication availability probe resolves an
  ssh remote's effective endpoint through the ssh binary git invokes, so an
  ssh remote's transient-availability evidence requires it; images without
  `ssh` produce no ssh-remote evidence and fail closed);
- the `opencode` binary;
- process-tree utilities `ps`, `pgrep`, and `pkill` (the OpenCode runtime's
  subprocess preflight refuses tree-owning launches when they are missing,
  so a runtime image without them fails launches outright);
- a `mise` executable (the repository development bootstrap contract runs
  `mise run bootstrap`; the published images pin it at build time); and
- any OpenCode configuration needed to reach the models named by a
  `LaneProfile`.

Tool availability is part of this contract; extra runtime privileges are
not. The image runs unprivileged (uid/gid 65532) and the utilities must
work without added capabilities or namespace grants. When required tooling
is missing, the runtime preflight fails the launch promptly and explicitly
rather than degrading silently. Availability and ordinary process-tree
termination are verified against the built image by
`TestCoordinatorImageProcessTreeTools` (`internal/executor`), which CI runs
in the coordinator image job.

The published bootstrap image is
`ghcr.io/misospace/courier-opencode:0.1.0`; replace `0.1.0` with the Courier
release selected for the deployment. Build it from this repository's
`coordinator` Dockerfile target (Debian-based: the opencode npm package ships
glibc binaries) and publish it, or point `--executor-image` at an equivalent
image that satisfies the contract above:

```sh
make docker-build-coordinator EXECUTOR_IMG=ghcr.io/misospace/courier-opencode:0.1.0
```

For repository-specific toolchains, set `spec.runtimeImage` on the selected
`LaneProfile`. A non-empty value overrides `--executor-image` for runs on that
lane; an empty value keeps the deployment default. This is the generic runtime
selection seam, so another repository can select a different image without a
Courier code change.

Courier publishes `ghcr.io/misospace/courier-go:0.1.0` as the first dogfood
runtime. It layers Go 1.27.2, `make`, `controller-gen`, and Helm onto the
bootstrap image. It is an optional lane image, not part of the universal
coordinator contract:

```yaml
spec:
  runtimeImage: ghcr.io/misospace/courier-go:0.1.0
```

The image deliberately does not require the `gh` CLI. Forge operations use the
configured forge capability; `git` remains the local repository transport.

`spec.runtimeImage` also selects the secure worker's image: the broker pod
always renders the deployment `--harness-image` and the control pod renders
`--control-image` (falling back to the harness image when unset) — they carry
Courier's trusted binaries — while the worker — the untrusted execution
environment — renders the lane's image when set. A secure worker image must
carry `/usr/local/bin/courier-worker`; Courier publishes
`ghcr.io/misospace/courier-harness-go:<version>` as the secure Go toolchain
option, layering the harness binaries onto the same toolchain base as
`courier-go`, so one lane selection provisions both execution modes:

```yaml
spec:
  runtimeImage: ghcr.io/misospace/courier-harness-go:<release version>
```

Where this repository's own tests run — a contributor host or a lane toolchain
image — `git` must be >= 2.41 (see README Prerequisites): `internal/harness`
artifact validation unbundles with `GIT_OBJECT_DIRECTORY` quarantining objects,
and older git fails on `refs/courier/*` refs invisible in the quarantine store,
reporting self-contained bundles as `bundle is malformed or not
self-contained`. The published coordinator image builds git v2.47.3 from a
pinned GitHub release tarball, verifies the SHA-256, and positively asserts the
installed version satisfies the minimum; `hack/verify-courier-go-runtime.sh`
repeats the same numeric gate inside the `coordinator-go` image. A contributor
host or a non-default lane image must still verify its own runtime git version
directly.

Create `courier-github` in the operator namespace with `username` and `token`
keys. The token needs branch push, pull-request read, Checks read, and commit-status
read permissions, but must retain least privilege and must not have
administration or protected-branch bypass. The repository's default branch must
be protected so Courier cannot push or merge directly. Merge authority must
remain with a human maintainer.

Provider or gateway environment variables can be placed in another Secret and
selected with `--executor-environment-secret`.

## Commit identity (#317)

Coordinator pods commit work in a fresh clone, so they always receive a git
author and committer identity. Four operator flags configure it:
`--git-author-name`, `--git-author-email`, `--git-committer-name`, and
`--git-committer-email`. An unset, empty, or whitespace-only flag falls back
to the explicit default `Courier <courier@localhost>`, keeping default
behavior backward compatible. Configured values are validated at operator
startup and again at pod generation: no control characters or angle brackets,
and a non-empty email must contain `@` with no whitespace.

Precedence differs by path, deliberately. On the operator path the rendered
values are explicit container environment variables, so they win over
same-named keys in `--executor-environment-secret` (Kubernetes gives explicit
env precedence over `envFrom`). The standalone executor keeps the opposite
order: a non-empty `GIT_*` value already in its environment — a shell export
or a Secret key — is preserved, and only unset or blank names receive the
default.

Commit authorship is separate from forge authentication and from commit
signing: nothing derives identity from a token, and Courier hard-codes no
particular account upstream. GitHub links a commit to an account only when
the email is associated with that account — a verified account email or the
exact `<id>+<login>@users.noreply.github.com` address — so a deployment that
wants its commits attributed to its bot sets the flags to that verified
address, not to a guessed one.

## Failure evidence (#115)

When evidence capture is enabled, the operator persists a bounded snapshot of a
failed run's unrecoverable workspace state — uncommitted edits, local commits
not on the run branch — as Kubernetes Secrets owned by the `CoderRun`.

The mechanism is off by default and invisible when off. With no
`--evidence-intake-*` flags, and with the chart's default
`evidence.enabled: false`, the operator binds no intake listener, coordinator
pods receive no evidence environment and keep the kubelet's default
termination grace, the operator writes and deletes no evidence Secrets, and
run behavior is otherwise unchanged.

The design contract is in DESIGN.md § "Failure evidence for dirty runs
(#115)". The coordinator-pod wiring (#199) is implemented: with the intake
key and service configured, an armed coordinator pod receives
`COURIER_EVIDENCE_URL`, `COURIER_EVIDENCE_TOKEN`, `COURIER_EVIDENCE_NONCE`,
and `COURIER_POD_UID`, and is given a 45-second termination grace so a SIGTERM
capture can finish before the kubelet force-kills it. The executor capture
(#197 capture core, #198 executor triggers) is implemented: armed runs capture
and POST gated failure evidence. The operator's intake listener (#200) is
implemented: with the bind configured, the operator runs its own in-process
listener that re-verifies a POSTed bundle and persists it as a Secret. The
settings gate the mechanism together: with the bind empty nothing is
persisted, and with the key or service empty runs are never armed.

Enable it with three settings on the operator:

- `--evidence-intake-bind` (for example `:8082`): binds the operator's own
  write-only intake listener in-process. Empty leaves the listener off, so
  nothing is captured. The chart renders the `<release>-evidence` ClusterIP
  Service (named after the Helm release, so `courier-evidence` for a release
  named `courier`) that routes port 80 to the listener port; optionally
  restrict its ingress to coordinator pods with a NetworkPolicy.
- `--evidence-intake-key-secret`: name of a Secret in the operator namespace
  whose `key` entry holds a random HMAC key (for example
  `openssl rand -hex 32`). The operator derives each run's evidence token
  from this key, the run's identity, and a per-incarnation nonce, so a token
  is valid only for the incarnation it was minted for; rotating the key
  invalidates tokens of runs in flight until their next relaunch. The operator
  loads the key once at startup, so a rotation takes effect when the operator
  restarts. The operator fails closed at startup when this is configured and
  the Secret or its `key` entry is missing.
- `--evidence-intake-service`: the URL coordinators are told to POST to.
  Wiring coordinator pods requires it together with
  `--evidence-intake-key-secret`; when it is not set the chart derives
  `http://<release>-evidence.<release-namespace>.svc`.

The chart renders a namespaced `evidence` Role and RoleBinding (named
`<release>-evidence`) that grant the operator `create`, `get`, `list`, `patch`,
and `delete` on `secrets` in the namespace they render in — the operator's own
namespace, which is where bootstrap runs and their evidence Secrets live. That
grant is what persists bundles and derives the `EvidenceCaptured` condition.
It is deliberately a namespaced Role rather than part of the generated operator
ClusterRole, whose ClusterRoleBinding would widen the evidence verbs
cluster-wide and tie them to an install that has evidence disabled. The
residual is that the generated ClusterRole already grants `create`, `delete`,
`get`, `list`, and `update` on `secrets` cluster-wide for the secure-mode launcher, so
against a shipped install the evidence Role's marginal verb is `patch`, which
the intake needs to supersede a slot it already wrote. See DESIGN.md
§ Security and boundaries for the same boundary and its residual. The chart
renders the Role and binding only when `evidence.enabled` is true. Passing
`--evidence-intake-*` args by hand with `evidence.enabled=false` leaves the
intake without the evidence Role: the launcher's ClusterRole grant still covers
the first persist, the listing, and the cleanup, so what breaks is the intake's
supersede of a slot it already wrote. Evidence Secrets carry the label
`courier.misospace.dev/evidence: <run>` — the value is the run name sanitized
to a DNS label, hash-suffixed when the name is too long to fit one — one per
coordinator pod incarnation, and are garbage-collected with the run; the
operator also deletes them when a run reaches `AwaitingReview` or `Done` — the
states where its own world observation has proven the work landed — while a
`Verifying` run that falls to `NeedsHuman` keeps its evidence. A run in
`Failed`, `NeedsHuman`, or `BlockedExternal` with at least one evidence Secret
shows the `EvidenceCaptured` condition (`True`, reason `Captured`); the
condition is informational — retrieve by label, never by condition.

Evidence Secrets are ordinary Secrets: readable by anything in the namespace
that holds the run, and stored however the cluster stores them. Courier does
not encrypt them itself — encryption at rest is the deployment's etcd
configuration, and enabling it is recommended. Access control is the
deployment's namespace RBAC: keep `get` on Secrets where runs live limited to
the subjects that need it, and account for the operator's own reach over them —
the secure-launcher ClusterRole grant above plus the chart's namespaced
`credential-reader` Role, which already gives it `get` on every Secret in that
namespace. The intake listener is write-only: it has no read path, and a capture
token authenticates only its own incarnation's slot, so a compromised
coordinator can write that slot and nothing else.

Retrieval and application are manual, and the content is model-authored
untrusted data — review it before applying anything, never execute it, and
never let a tool or retry apply it unattended. Treat it like a patch from an
untrusted contributor. What the bundle can hold is bounded: content matching a
registered credential is withheld, and binary and over-limit content is never
stored at all — the manifest names it as present-but-not-preserved, and once
the pod is gone it is unrecoverable. A manifest alone is never a recoverable
patch.

```sh
# one Secret per pod incarnation, named courier-evidence-<run>-<inc> where
# <inc> is the first 8 hex characters of that incarnation's nonce (a long run
# name is truncated and hash-suffixed in both the Secret name and the label
# value, so list by label rather than guess a name);
# the manifest names what was captured and what was withheld (credentials,
# binary, and over-limit content are never stored)
kubectl -n courier-system get secrets -l courier.misospace.dev/evidence=<run>
kubectl -n courier-system get secret courier-evidence-<run>-<inc> \
  -o jsonpath='{.data.manifest\.json}' | base64 -d

# list entry paths first — the bundle is untrusted content and contains no
# symlink members, so extraction cannot create links
kubectl -n courier-system get secret courier-evidence-<run>-<inc> \
  -o jsonpath='{.data.bundle\.tar\.gz}' | base64 -d | tar -tzf -

# extract OUTSIDE any checkout, never as root, into a directory you create
# first. This command is safe only because the intake already rejected absolute
# and `..` entry paths and symlink members — never generalize it to arbitrary
# untrusted tars
mkdir -p /tmp/evidence-<run>
kubectl -n courier-system get secret courier-evidence-<run>-<inc> \
  -o jsonpath='{.data.bundle\.tar\.gz}' | base64 -d | tar -xzf - -C /tmp/evidence-<run>
```

Review the extracted files, apply the chosen ones to a fresh checkout with
`git apply`, and publish through normal human review. Evidence is never
adopted automatically: a #97 retry is a fresh attempt, never a restoration of
the old checkout, and deleting a `NeedsHuman` run deletes its evidence with it
— retrieve before deleting.

## Contribution admission API (#708)

The operator can serve one authenticated HTTP endpoint that admits ad-hoc
contributions: `POST /v1/contributions`. Non-kubectl frontends such as
Dispatch submit work through it. The endpoint is a thin frontend over the
same admission path `courierctl contribute` uses, so both frontends give one
submission the same durable run identity. The contract is in
docs/external-contributions.md § "Admission surface" and
DESIGN.md § "Contribution admission API".

The mechanism is off by default and invisible when off. With no
`--contribute-admission-*` flags, and with the chart's default
`contributeAPI.enabled: false`, the operator binds no admission listener and
run behavior is otherwise unchanged.

Enable it with two settings on the operator:

- `--contribute-admission-bind` (for example `:8083`): binds the operator's
  own admission listener in-process. The listener runs on every replica. The
  chart renders the `<release>-contribute-api` ClusterIP Service (named
  after the Helm release) that routes port 80 to the listener port; restrict
  its ingress to the frontends you trust with a NetworkPolicy or an ingress
  allowlist.
- `--contribute-admission-key-secret`: name of a Secret in the operator
  namespace whose `token` entry holds a random bearer token (for example
  `openssl rand -hex 32`). Every request must present this token as
  `Authorization: Bearer <token>`. The operator loads the token once at
  startup, so a rotation takes effect when the operator restarts. The
  operator fails closed at startup when this is configured and the Secret or
  its `token` entry is missing.
- `--contribute-read-key-secret` (optional, chart `contributeAPI.readKeySecret`):
  name of a Secret in the operator namespace whose `token` entry holds a
  second bearer token for the read-only status endpoint
  (`GET /v1/contributions/<run>`, #819). When it is set, the same listener
  answers status reads for callers presenting that token. The admission
  token never authenticates a read, and the read token never admits work.
  Leave it unset to keep status reads off.

The endpoint performs no authority decisions. The approved base repository,
the pinned base ref, the approved fork, and the lane are validated
server-side in the controller admission path, exactly as for the CLI. The
goal and the optional upstream issue are untrusted context. A request that
names a namespace outside the deployment's ownership boundary is refused
before the operator touches the cluster. A repeated request with the same
idempotency key resumes the existing run: it never creates a second CoderRun,
branch, or pull request. Responses carry run identity only, never the goal,
the issue text, the token, or any credential. Status reads project the
controller's recorded CoderRun status onto a fixed allowlist: phase, live
CI park, publication identity, bounded terminal cause, lifecycle
timestamps, and an observation timestamp — never goal text, issue text,
the idempotency key, or credentials. See
docs/external-contributions.md, "Status reads".

To enable native Dispatch discovery, configure the chart's `dispatch` values and
create the referenced Secret with the `DISPATCH_AGENT_TOKEN` value under the
configured key. The queue lane selects Dispatch work; `laneProfile` selects the
Courier `LaneProfile` for created runs. A single deployment can serve several
bindings through `dispatch.lanes`, each pairing a Dispatch `queueLane` with a
Courier `laneProfile` and running its own discovery runner. Add an optional
`agentName` when distinct bindings must share one queue; for example:

```yaml
dispatch:
  lanes:
    - { queueLane: local, laneProfile: local, agentName: courier-local }
    - { queueLane: local, laneProfile: minimax, agentName: courier-cloud }
    - { queueLane: escalated, laneProfile: frontier, agentName: courier-frontier }
```

Repeated queue lanes require distinct explicit identities. Without explicit
names, multiple bindings retain the historical `<base agentName>-<queueLane>`
default; a single binding and the `queueLane`/`laneProfile` shorthand retain
the base agent identity. Shorthand cannot be combined with `lanes`. All runners
materialize `spec.source: dispatch`; immutable `spec.sourceAgent` routes later
claim, release, and report calls to the same agent. The base Dispatch adapter
remains registered for retained legacy runs with an empty `sourceAgent`. Deploy
the CRD update before the operator/chart update so the API server accepts
`sourceAgent` on newly materialized runs. Each binding admits into its own
LaneProfile; bindings sharing a profile share its concurrency and suspend gate.
Dispatch uses the agent token for `next-task`, claim/status, unclaim, and
task-report requests.

A binding can also poll fallback queue lanes in order. Set
`fallbackQueueLanes` on a `dispatch.lanes` entry, or set
`dispatch.fallbackQueueLanes` with the shorthand `queueLane` and
`laneProfile`. The primary queue is always polled first. The binding polls a
fallback lane only when the previous queue returns an explicit idle answer. It
stops at the first assignment, and it stops on an error, refusal, or ambiguous
answer. All queues for the binding share its LaneProfile capacity, cooldown,
and suspend gate. A fallback list cannot name a blank queue lane, repeat a
queue lane, or repeat the primary queue lane. A dedicated rebase executor
(`rebaseExecutor: true`) cannot declare fallback lanes. For example:

```yaml
dispatch:
  lanes:
    - agentName: courier-cloud
      laneProfile: minimax
      queueLane: frontier
      fallbackQueueLanes: [local]
```

## Manual first run

Install the chart, then apply a lane and a manual run:

```sh
helm dependency build charts/courier
helm install courier charts/courier --namespace courier-system --create-namespace
```

Applying the LaneProfile directly works once the CRD is established. The
GitOps-safe paths never put a `LaneProfile` in the same render/apply set as
the release, where the CRD may not be established yet. The chart carries the
lanes natively: set `laneProfiles` in the chart values and the manager creates
and updates those LaneProfiles itself after install, labeled
`courier.misospace.dev/bootstrap-managed`; a values change updates the
manager's config ConfigMap and its pod-template checksum, so a normal
`helm upgrade` rolls the manager. Non-chart installs hand the manager the
same config as a plain file (`--bootstrap-lane-profiles-file`). A bad config
at startup prevents the manager from starting; a bad edit afterwards is
logged and retried on the next pass. The config's `resources` carries
requests and limits only — the same narrowed vocabulary as the LaneProfile
CRD — so a `claims` key is rejected at parse time rather than silently
ignored (#403). A lane's `skills` lists approved skill bundles from the
deployment's skill registry by logical name (e.g. `- simple-english`); names
must match registered bundles, and the selection is pinned per run at
admission so a later registry edit never silently alters a live run. The
optional `reasoning` field declares the reasoning effort the lane's model
requests carry (#1213): a lane-wide default `effort` and optional per-role
overrides under `roles` (`minimal`, `low`, `medium`, or `high`), so two roles
can run different effort levels against the same model and endpoint. Each
transport renders a declared level in its own wire format, and a transport
that cannot express a declared level reports it as unsupported instead of
dropping or downgrading it. Omitting the field leaves every request as it is
today. The optional `suspended` field declares whether the bootstrap
reconciler manages the lane's suspend annotation (#987): `true` sets the
annotation and pauses new work, `false` removes it, and omitting the field
leaves the annotation to operators. A declared value is authoritative: a
conflicting manual edit to the annotation is reverted on the next reconcile
pass. Runs already admitted finish normally in either case.

```yaml
# charts/courier values
laneProfiles:
  bootstrap:
    concurrency: 1
    runtimeImage: ghcr.io/misospace/courier-go:0.1.0
    roles:
      coordinator: litellm/your-model
    skills:
      - simple-english
    suspended: false
    framing: |
      keep parallelism modest and leave the pull request ready for review
```

A separately managed lane is instead applied directly, beside — never inside —
the release:

```yaml
apiVersion: courier.misospace.dev/v1alpha1
kind: LaneProfile
metadata:
  name: bootstrap
  namespace: courier-system
spec:
  concurrency: 1
  runtimeImage: ghcr.io/misospace/courier-go:0.1.0
  roles:
    coordinator: litellm/your-model
  framing: keep parallelism modest and leave the pull request ready for review
---
apiVersion: courier.misospace.dev/v1alpha1
kind: CoderRun
metadata:
  name: courier-issue-22
  namespace: courier-system
spec:
  mode: resolve-issue
  source: manual
  workItemID: github-issue-22
  repo: misospace/courier
  ref: 22
  lane: bootstrap
```

The operator derives the resolve branch, creates the coordinator pod, and
observes its exit. The goal gives the coordinator the exact outcome-file path in
executor-owned per-run scratch outside the checkout. Exit `0` (`changes`) moves
the run to `Verifying` only after the coordinator validates the integrated work
locally, fixes any failures, and committed work is verified on the run branch;
the operator then polls the external PR and CI state. Stable green observations
reach `AwaitingReview`; a failed check reaches `Failed` and is handled by the
source's failure policy, while missing or draft PR state reaches `NeedsHuman`.
Exit `2` (`needs_decision`) moves the run to `NeedsHuman`, and
`blocked_external` moves it to the terminal, recoverable `BlockedExternal`
phase, keeping the source item active and reporting a recoverable result so the
source can re-issue the work once the prerequisite is satisfied. The
recoverable signal must reach the source in a form it cannot mistake for a
normal failure: the Dispatch adapter publishes a dedicated `waiting-external`
task outcome and, for queue-backed follow-ups, a generation-fenced
`WAITING_EXTERNAL` queue mark, so the prerequisite wait does not advance the
issued generation or burn fix-attempt budget. Exit `3`
(`no_change_needed`) parks a resolve-issue run in `NeedsHuman` — an
incarnation-fenced grounded proposal upgrades the ending to `AlreadyDone`,
while an ungrounded ending, including every legacy shim ending, holds for a
human with the hold explained on the work item, never a PR-less `in-review`
state (#720) — and settles a fix-pr run against the world through
`Verifying`: a verified merge reaches `Done`, red CI reaches retryable `Failed`,
and an unobservable PR reaches `NeedsHuman`. Green CI cannot certify queued
review feedback was addressed: an open no-change attempt settles
`already_addressed` only on the controller's resolved forge-evidence reading
of the review state at the observed head, and every other reading —
unresolved, unknown, or unreadable — parks for an operator via `NeedsHuman`,
so no reading's cooldown re-offer consumes worker capacity without new
evidence. A retained pre-migration no-change report without an
evidence-verified settlement keeps its pre-upgrade `waiting-external` replay
instead of a park, and the attempt that replay re-offers is settled by this
same rule. A delayed already-addressed report is republished only after a
fresh resolved reading and a re-verified green CI observation on the settled
head. Neither claims a push. Recovery requires a fresh source attempt
identity; prior runs and evidence remain retained.
Outcome comments are limited to human-attention requests: `needs_decision` and
`blocked_external` post the question or missing explanation in full after
redaction. A `no_change_needed` run posts no executor comment — the executor cannot
authoritatively verify a success claim, so the evidence rides the redacted,
bounded termination reason and the controller's lifecycle settlement stays
authoritative (#474); the controller itself may announce a resolve-issue human
hold on the work item (#720). Comment posting is best-effort: failures are logged as
`outcome.comment` and do not change the ending.

When no outcome is declared, recoverable endings — uncommitted changes, commits
off the run branch, or no commit and no workspace changes — resume the same
session with a short state message, up to `COURIER_MAX_CONTINUATIONS` times
(default 3). Invalid, zero, or negative values use the default; any positive
value, including 1, is accepted. Without a captured session, these undeclared
endings fail as incomplete. A no-progress guard ends the run as `NeedsHuman` with
reason `looping`; reaching the continuation cap also ends it as `NeedsHuman` with
state history. A crash resumes the session with exponential backoff (default 5s,
`COURIER_RESUME_BACKOFF_SECONDS`), sharing the same continuation budget, before
the run moves to `Failed`; a crash before any session ID is observed moves it to
`Failed` immediately. A child exit code alone is not a declared outcome.

The OpenCode shim resumes a run's session only inside the running pod; it does
not survive pod/model restarts with conversational state. Git commits and the
remote branch are its durable floor until the custom harness replaces it.

## Model-gateway egress policy

In secure mode the operator renders a per-run NetworkPolicy for every run's
pods. The deployment's model gateway belongs to no run, so a secure install
needs a policy in the run namespace that lets the control pods reach it
whenever the operator's ipBlock slot (`secure.modelGateway.cidr` and
`secure.modelGateway.port`) does not cover the real path. That covers a
gateway in another namespace and a gateway in the same namespace reached
through a Service ClusterIP. The chart renders that policy from
`secure.modelGateway.networkPolicy`:

```yaml
# charts/courier values
secure:
  modelGateway:
    networkPolicy:
      namespace: courier-native
      podSelector:
        app: courier-native-model-gateway
      port: 4000
```

`namespace` is the namespace holding the gateway's pods, `podSelector` selects
those pods, and `port` is the gateway pod's target port — NetworkPolicy ports
match the post-DNAT destination port, so it is the pod's port.
`secure.modelGateway.port` is the operator's ipBlock pin and
`secure.modelGateway.networkPolicy.port` is this policy's port; both are
post-DNAT gateway ports, and the port in `secure.modelGateway.url` need not
equal either.

The policy's source selector is not configurable: the chart hardcodes the
operator's coordinator label keys (`courier.misospace.dev/component` and
`app.kubernetes.io/component` = `coordinator`). A chart test asserts the
rendered selector's key set is exactly those keys, that each key is stamped
on a coordinator pod with the same value, and that the selector matches no
worker, broker, or probe pod.

Leave the block unset and the chart renders no policy; set only part of it
and the render fails naming the missing field. Once the block is set, the
deployment's hand-authored copy of the same policy can be deleted — but only
after verifying that it grants no path beyond the model gateway.

This policy is one of the chart-owned NetworkPolicy roles, and the roles must
not be confused. Chart policies are opt-in. Two of them need secure mode:
this gateway block (`secure.enabled` plus the fully specified
`secure.modelGateway.networkPolicy` block), or the dependency-cache policy
(`secure.enabled` plus `secure.dependencyCache.enabled`). A third ships with
the console's header mode (docs/operator-console.md). With every value at its
default, a chart render contains zero NetworkPolicy objects, and a chart test
guards that default. The two secure-mode chart policies also behave
differently: the gateway policy only adds a path — control pods may reach the
gateway — while the dependency-cache policy constrains the cache pod itself,
denying it all egress and admitting ingress only from the run's workers and
control pods on the cache port. Per-run policies are the other role: in
secure mode the operator creates one NetworkPolicy for each run's control,
worker, and broker pods at launch, before any run pod exists. That isolation
is mandatory, not hardening you can decline, and no opt-in chart policy
weakens it.

A run namespace belongs to one release: two releases sharing one run
namespace render two policies whose egress grants union. In a secure release
every coordinator-labelled pod in the run namespace is a secure control pod
that a per-run policy also selects, so this policy only adds a path to that
pod's egress. The policy lives in the run namespace, so that namespace must
exist before the release installs. Helm applies the policy to that namespace
and fails the install when the namespace is missing.

The Cilium-specific companion policy for the broker's API-server path (#680)
stays deployment-specific: `CiliumNetworkPolicy` is a CNI-vendor CRD, so a
CNI-agnostic chart must not render it — it would fail to apply on non-Cilium
clusters.

## Skill bundles

Skill bundles are directories of operator-authored skill content — a
`SKILL.md` plus optional assets — registered under stable logical names at
manager startup. The deployment owns registration entirely: the manager reads
a YAML config file (`--skill-bundles-file`) that names each bundle and points
at a mounted absolute path, and resolves each entry to an immutable content
identity, a deterministic `sha256:` digest over the materialized tree. There
are no runtime network fetches; the digest is recomputed only at startup, so
the same bytes register the same identity on every restart. Each bundle must
be a plain directory tree (no symlinks inside; kubelet projection symlinks at
the mount root are handled by resolution), must carry a non-empty `SKILL.md`
at its root, and is bounded at 512 files and 8 MiB. A bad config or an
unavailable bundle prevents the manager from starting — registration fails
explicitly, never by silent omission.

Non-chart installs hand the manager the same config as a plain file:

```yaml
# --skill-bundles-file=/etc/courier/skill-bundles-config/bundles.yaml
bundles:
  - name: simple-english
    source: /etc/courier/skill-bundles/simple-english
```

The chart carries the same seam natively: set `skillBundles` values (an
omitted `source` defaults to `/etc/courier/skill-bundles/<name>`) and mount
each bundle's content yourself, e.g. via a `persistence` entry:

```yaml
# charts/courier values
skillBundles:
  simple-english: {}

persistence:
  simple-english-content:
    type: pvc
    existingClaim: skill-bundles
    globalMounts:
      - path: /etc/courier/skill-bundles/simple-english
        subPath: simple-english
        readOnly: true
```

Registration is deployment-controlled setup: CoderRun, source, issue,
pull-request, and model data can never register a bundle. Skill content is
untrusted data exposed to workers later (#658/#659); registration grants no
shell, forge, or Kubernetes authority.

A run whose lane selects skills loads its pinned bundles in the control pod
(#659). The operator renders the run's control and worker pods, so you cannot
mount bundle content into them. The operator does it for you: for each
pinned bundle it copies the registered bytes into a per-run ConfigMap and
mounts that ConfigMap read-only into the control pod and into the worker
pod, at the absolute `source` path the manager registered. The operator also
writes the run's bundle config into a per-run ConfigMap and mounts it at
`/etc/courier/skill-bundles-config/bundles.yaml`, the path it renders as
`COURIER_SKILL_BUNDLES_FILE` whenever the run carries pins.

Your part of the contract does not change. Mount the bundle content into the
manager pod at the absolute `source` path you registered. The manager reads
those bytes at startup, digests them, and hands the same bytes to the run.

The `source` path is also the absolute path the operator mounts the bundle at
inside the run's control and worker pods, so it has to be mountable. Do not
use a path the operator's own pods own: `/workspace`, `/courier-runtime`,
`/courier-toolchain`, `/courier-toolchain-cache`,
`/var/run/courier/signing`, `/var/run/courier/broker`,
`/var/run/courier/gateway`, `/var/run/secrets/tokens`,
`/etc/courier/skill-bundles-config`, `/usr/local/bin`, or `/usr/local/go`.
Do not use a path inside one of those, or a path above one of those, either,
and do not give two bundles the same `source`. A bundle at one of those paths
would shadow what the operator mounts, two bundles at one path would mount
twice, and a bundle over the image's tool directories would hide the binary
the pod runs. A colliding source fails manager startup with an explicit error.

The manager normalizes the path it registers, so a trailing separator or a `.`
element names one location in one spelling.

One bound applies. A ConfigMap holds at most 1 MiB of data. A pinned bundle
above that size fails the run closed with a named capability error before
the coordinator's first model request. The registry accepts a bundle of up to
8 MiB, so a bundle above 1 MiB registers but cannot run.

A run with no pinned skills needs none of this. The operator writes no
ConfigMap and mounts nothing extra.

### Canary a skill bundle

Two canaries cover the skill path. The first one runs from a checkout and
needs no cluster. The second one runs on a live cluster and proves the
kubelet's own projection. Run both.

#### Run the canary from a checkout

`hack/skill-canary` runs the chain a control pod runs, against a bundle the
deployment provides, and reports one check per claim the chain makes.

```
go run ./hack/skill-canary
```

By default the canary writes its own deployment tree into a temporary
directory. The tree holds one bundle whose `SKILL.md` carries a unique marker
and one supporting asset. The canary needs no credentials and no network. It
exits non-zero when a check fails.

To run the canary against a deployment, point it at the deployment's bundle
config and at the bundle the lane selects.

```
go run ./hack/skill-canary \
  --bundle-config /etc/courier/skill-bundles-config/bundles.yaml \
  --skill simple-english
```

Add `--run-config` with the per-run bundle config the operator rendered for a
run's pods. The canary then resolves the materialization form, which is the
document a run's control pod reads.

Add `--gateway-url` and `--gateway-key-file` to use a real model instead of
the built-in stub. The stub answers with the marker it read in the request
the harness sent, so a run against the stub shows that the harness delivered
the instruction into the model's context. A run against a real gateway shows
a real model quoting the instruction.

A bundle that the deployment provides must carry a `CANARY-MARKER-<hex>`
token in its `SKILL.md` body and at least one supporting asset. The marker is
what proves that the instruction body reached the model. The canary fails
closed when no loaded skill carries the token.

#### Canary a skill bundle on a live cluster

Use this procedure to prove that a deployment-provided skill loads and runs
on a live cluster. You need a cluster with the chart installed, one lane that
selects the skill, and one run on that lane.

1. Write a test bundle in the manager pod at a path you control. Give it a
   `SKILL.md` that names the skill and carries one instruction the run must
   follow. Add one supporting file, such as `assets/checklist.md`.
2. Register the bundle in `skillBundles` and mount its content into the
   manager pod at the registered `source` path. Reload the manager.
3. Set the lane's `skills` list to the bundle's name.
4. Start one run on that lane.
5. Read the control pod's log. The `skills.loaded` event names each visible
   skill, its origin, its digest, and its asset count. The event is at info
   level.
6. Read the run transcript. The role's system message carries the skill
   index, and the `skill` tool call returns the bundle's instructions.
7. Read the worker log. The model reads the supporting file at the path the
   tool named.

If the run fails with the `skills` capability, the operator's message names
the reason, such as a missing ConfigMap or a digest that does not match the
pin.

The cluster canary proves the kubelet's projection and the worker pod's read
of an asset. The checkout canary proves the chain and the model's use of the
instruction. Neither one replaces the other.

## External capacity admission (#981, #982, #983, #984, #985)

External capacity admission gates new work on a provider's reported
remaining quota instead of cluster resources. When enabled, the manager
polls each configured provider check and, for the capacity identity it
names, blocks new discovery and admission once the provider reports
remaining at or below `blockAtPercent`, resuming only once remaining is at
or above `resumeAtPercent`. Unknown, stale, or invalid observations fail
closed: the identity stays blocked until a fresh, valid reading says
otherwise. Runs already admitted finish — the gate stops new work, it never
cancels live work. An identity with no configured check is unrestricted.

The check's `capacityID` is the effective capacity identity of a lane: its
`capacityGroup` when set, otherwise its name. Point checks at the
identities your lanes actually use.

Credentials are Secret references only. The checks file carries
`credentialSecretName` and `credentialSecretKey` — the name of a Secret in
the operator's namespace and the entry within it — and never a token value.
For MiniMax the Secret entry must hold a **subscription-plan** key: the
provider's `token_plan/remains` endpoint refuses pay-as-you-go keys, so a
wrong key type shows up as a provider-error posture (blocked), not as
usable capacity.

```sh
kubectl -n <operator-namespace> create secret generic courier-minimax \
  --from-literal=token=<subscription key>
```

```yaml
# charts/courier values
externalCapacity:
  enabled: true
  checks:
    - capacityID: pool-a
      provider: minimax
      modelName: general
      credentialSecretName: courier-minimax
      credentialSecretKey: token
      blockAtPercent: 50
      resumeAtPercent: 60
```

A second provider, `prometheus`, gates a capacity identity on a serving pool
that other agents also draw from. You supply an instant `query` and point the
check at an operator-configured `baseURL`; Courier hardcodes no metric name,
engine label, model name, hardware topology, or Prometheus address, so a new
pool is a new check, never a code change. The query must return a single finite
value in [0,100] — the remaining percent of usable capacity, a recording rule
of healthy usable capacity minus busy slots, minus queue/deferred pressure,
minus headroom for interactive clients. Express a minimum-available floor as
`blockAtPercent`, a percent of usable capacity, with that headroom baked into
the rule. This provider requires `query`, `baseURL`, and `maxSampleAgeSeconds`.

`maxSampleAgeSeconds` bounds the age of the query result. Prometheus stamps
every instant-query result with the time it evaluated the query, never with the
time of the samples it read. The bound rejects a response document older than
itself, which is what a cached or replayed document looks like, and a result
stamped more than a minute ahead of the manager's clock. It cannot prove the
underlying series is recent: a bare `pool_busy_slots` query keeps answering with
a sample up to Prometheus's five-minute lookback window old, stamped as now.

The query owns source freshness. It must answer with no series once its inputs
are too old, and an empty result fails the identity closed like any other
missing reading. Guard it with a comparison on the samples' own timestamps:

```promql
100 * (sum(pool_usable_slots) - sum(pool_busy_slots) - sum(pool_waiting_requests)) / sum(pool_usable_slots)
and on() (time() - min(timestamp(pool_usable_slots)) < 90)
and on() (time() - min(timestamp(pool_busy_slots)) < 90)
and on() (time() - min(timestamp(pool_waiting_requests)) < 90)
```

`timestamp()` returns the timestamp of each sample, so `min()` over the raw
series names the oldest input. Once any guarded input ages past the bound the
comparison drops its series, `and` drops the reading, and Courier blocks the
identity. Guard every series the reading depends on, and keep the guard bound
equal to `maxSampleAgeSeconds`: Courier does not read the query.

If any required input series is absent (no samples in Prometheus's lookback
window), `sum(...)` and `min(timestamp(...))` evaluate to an empty vector and
the query returns no series, failing closed as `invalid-observation`. Do not
mask a missing input with `or vector(0)`. Because `min(timestamp(...))` only
inspects samples that exist, export zero-valued series for every expected
target (including zero waiting requests) and, if partial-pool disappearance
past lookback should block admission, add an explicit target-count guard such
as `and on() (count(pool_usable_slots) >= <expected_targets>)`.

`maxSampleAgeSeconds` is separate from `maxAgeSeconds`, which bounds Courier's
own time since the last successful fetch. An empty result, more than one result
series, a non-finite, negative, or over-100 value, a malformed response, a
Prometheus `error` status, a non-2xx HTTP status, a transport failure, or a
bounded request timeout (`timeoutSeconds`) all fail closed the same way. A
credential is optional: an unauthenticated in-cluster Prometheus needs none and
may use plain http, but a check that sets `credentialSecretName` and
`credentialSecretKey` sends `Authorization: Bearer <token>` and its `baseURL`
must be https or a loopback host.

```yaml
# charts/courier values — a prometheus contention check
externalCapacity:
  enabled: true
  checks:
    - capacityID: local-pool
      provider: prometheus
      baseURL: http://prometheus-operated.monitoring.svc:9090
      query: 100 * (sum(pool_usable_slots) - sum(pool_busy_slots) - sum(pool_waiting_requests)) / sum(pool_usable_slots) and on() (time() - min(timestamp(pool_usable_slots)) < 90) and on() (time() - min(timestamp(pool_busy_slots)) < 90) and on() (time() - min(timestamp(pool_waiting_requests)) < 90)
      maxSampleAgeSeconds: 90
      blockAtPercent: 15
      resumeAtPercent: 25
      pollIntervalSeconds: 30
```

A third provider, `codex`, gates a capacity identity on the remaining
ChatGPT-plan allowance of a Codex account. The allowance belongs to the
ChatGPT plan. It does not cover separately billed API usage.

Courier does not sign in to ChatGPT. A Codex app-server that you run holds the
ChatGPT sign-in. Courier reads the allowance from that app-server over a Unix
socket. The socket file is the whole capability: the app-server checks no
bearer token on a Unix connection, so the check references no Secret and
Courier sends no token.

Run the app-server so that it listens on a Unix socket, for example:

```sh
codex app-server --listen unix:///run/codex/app-server.sock
```

Mount the socket into the manager pod only. The chart mounts volumes through
the common library's `persistence` values, for example a `hostPath` volume
that a node-local app-server owns, with `advancedMounts` for the manager
container and nothing else. Courier never mounts the socket into a coordinator
pod, and no coordinator can reach it.

Access to the socket grants everything the app-server offers, far more than
the quota read. Keep the socket directory writable only by the account that
runs the app-server, readable by the manager, and invisible to every other
workload on the node.

The check points at the socket:

```yaml
# charts/courier values: a codex check
externalCapacity:
  enabled: true
  checks:
    - capacityID: codex-plan
      provider: codex
      baseURL: unix:///run/codex/app-server.sock
      accountId: acc_123          # required: pin the account the reading must belong to
      blockAtPercent: 20
      resumeAtPercent: 40
```

The check needs `baseURL`, and `baseURL` must use the `unix://` scheme with an
absolute path. It has no `modelName`, no `query`, and no `maxSampleAgeSeconds`
and it rejects `credentialSecretName` and `credentialSecretKey`: the provider
presents no bearer anywhere, so a configured credential would fake an
authentication that never happens. `accountId` is required. It pins the account
that every reading must belong to. The app-server names the account in each
rate-limits read. A missing pin, a missing response account, or a different
account fails the check closed. If the app-server signs in to a different
account, Courier blocks the identity instead of using that account's allowance.

The app-server refuses a WebSocket request that carries an `Origin` header,
and a Go client sends none, so the handshake matches what the app-server
expects. Courier's CI replays the handshake and the rate-limits read against a
pinned real app-server release with no ChatGPT sign-in, so the wire contract
is tested upstream and not only against mocks.

Courier sends three messages to the app-server. It initializes the connection,
it acknowledges the initialization, and it reads the rate limits. The
app-server's protocol is not JSON-RPC 2.0. The app-server neither sends nor
expects a `jsonrpc` member. The rate-limits read is not experimental, so
Courier asks for no experimental capability. The acknowledgement carries no
params.

The reading is the lowest remaining percentage across the Codex plan bucket's
quota windows and its individual spend cap. The response can also carry other
metered features, such as `codex_other`; their windows measure other surfaces
and never gate this identity. A response that carries several buckets but no
provable Codex plan bucket fails the check closed. The app-server also says
whether the account may use ordinary included usage, and Courier needs that
statement to be true: a missing statement is unknown, not permission, so the
identity fails closed. The plan bucket must name a known ChatGPT plan; a
bucket without one is not a ChatGPT-plan allowance and fails the check closed.
A reached limit, a reached spend cap, and a spend cap with nothing left report
no remaining allowance.

Upstream reports the spend cap in the bucket's `individualLimit` snapshot. That
snapshot carries the cap, the amount used, the percent left, and the reset
time. The bucket carries the reached flag beside it as `spendControlReached`.
A bucket can also carry a `credits` snapshot with the credit balance of the
account. That snapshot carries no percent of the plan allowance, so it never
lowers the reading.

Courier's CI replays this read against a pinned Codex app-server release. The
test starts the pinned app-server on a Unix socket and lets a local fake
ChatGPT backend serve the upstream usage payload. The pinned build turns that
payload into a real answer, and the test checks the fields Courier reads. No
live ChatGPT account is needed.

A quota window, or the individual spend cap's own reset time, that reset more
than a minute ago carries no current capacity, so the reading is stale and the
identity fails closed until the next poll. The one-minute tolerance exists
because the reset instant trails the live window by the app-server's own lag.
The reset time in the response is a Unix timestamp in seconds.

If the app-server signs in with an API key, it serves separately billed usage
instead of a ChatGPT plan, and the app-server refuses the rate-limits read
without a ChatGPT sign-in. The identity then fails closed and blocks new work.

OpenAI documents the app-server's Unix-socket WebSocket transport as
supported, and documents its TCP WebSocket listener as experimental and
unsupported. Courier uses only the Unix socket and never connects to a TCP
listener. The check stays opt-in, so you decide whether to use it.

A fourth provider, `zai`, gates a capacity identity on a Z.ai Coding Plan
subscription. The Secret entry must hold a Coding Plan API key. The adapter
reads the prompt-pool quota and gates on the lower of the 5-hour window and
the weekly window, so a fresh 5-hour window never hides a depleted weekly
window. It sends the key verbatim in the `authorization` header, without a
`Bearer` prefix, because the endpoint refuses a prefixed key. The check takes
no model name, because the coding-plan pool is shared across models.

```sh
kubectl -n <operator-namespace> create secret generic courier-zai \
  --from-literal=token=<coding plan key>
```

```yaml
# charts/courier values
externalCapacity:
  enabled: true
  checks:
    - capacityID: pool-zai
      provider: zai
      credentialSecretName: courier-zai
      credentialSecretKey: token
      blockAtPercent: 20
      resumeAtPercent: 40
```

The endpoint names the prompt pool `TOKENS_LIMIT` on older plans and
`CREDIT_LIMIT` on V3 plans and on team accounts. The two types carry the same
window semantics, so the adapter reads either and an unknown type fails
closed. Z.ai documents the tiers as Lite, Pro, and Max.

Both prompt windows must be reported. The endpoint omits the weekly prompt
row for some accounts, and a response missing either window fails closed, so
an identity on an account without a weekly row stays blocked.

The quota endpoint is not part of the public Z.ai OpenAPI. Its contract comes
from the Z.ai client source `zai-org/ZCode`, and it carries no public service
guarantee, so a shape change fails closed as well.

Z.ai resets the 5-hour credits 5 hours after consumption, and it resets the
weekly credits every 7 days from the order. The default origin is
`https://api.z.ai`. A China-region account needs its own host, so set `baseURL`
to `https://bigmodel.cn` for it.

A fifth provider, `neuralwatt`, gates a capacity identity on the remaining
included energy of a Neuralwatt Cloud subscription. The Secret entry must hold
the account's API key, which Courier sends as `Authorization: Bearer`. The
adapter reads the documented quota endpoint at `/v1/quota` and gates on the
remaining percent of the subscription's included energy, lowered by the
per-key spending allowance when the document states one: the lower of the two
wins, so a nearly exhausted key allowance blocks even while the subscription
still has energy. `in_overage`, or a blocked key, means no remaining
allowance. A subscription that states no `in_overage`, a document that omits
the key section or its allowance, or an allowance that states no `blocked`,
fails closed as an invalid observation. Only an explicit null key section or
allowance states that no spending limit is configured. The credit
balance is paid overage and never gates, so an account with no subscription
fails closed instead of gating on credits. The check takes no model name, no
`query`, and no `maxSampleAgeSeconds`, and the document names no account, so
it takes no `accountId`.

```sh
kubectl -n <operator-namespace> create secret generic courier-neuralwatt \
  --from-literal=token=<api key>
```

```yaml
# charts/courier values — a neuralwatt subscription check
externalCapacity:
  enabled: true
  checks:
    - capacityID: pool-neuralwatt
      provider: neuralwatt
      credentialSecretName: courier-neuralwatt
      credentialSecretKey: token
      blockAtPercent: 20
      resumeAtPercent: 40
```

The quota document contract comes from the Neuralwatt quota endpoint page
(`https://docs.neuralwatt.com/api/quota.md`), the allowance refresh rules
from the billing FAQ (`https://docs.neuralwatt.com/billing/faq.md`), and the
per-key allowance rules from the allowances guide
(`https://docs.neuralwatt.com/guides/allowances.md`).

The quota document carries a top-level `snapshot_at`, the ISO 8601 UTC
instant at which Neuralwatt generated the snapshot. Courier decodes that
field and validates it against Courier's clock before it returns any
capacity.

A snapshot older than one minute fails the reading closed as a stale
observation. That one-minute bound is Courier's own policy, not a vendor
guarantee. It covers the lag the docs describe, where the response can be up
to 30 seconds old, plus transport and clock slack. A reading can trail live
consumption by that much.

A document that states no snapshot time, or a snapshot time that is not an
RFC 3339 timestamp, is an invalid observation and fails closed. A snapshot
stamped more than one minute ahead of Courier's clock is an invalid
observation and fails closed. A snapshot up to one minute ahead is tolerated
as clock skew.

When a check sets `maxAgeSeconds` to a value stricter than one minute, that
stricter bound applies to the document's age. The snapshot-age check is
independent of the billing-period check and of `maxAgeSeconds`, which bounds
Courier's own time since the last successful fetch. Each of them can fail
the reading on its own.

A quota document whose billing period already closed more than a minute ago
fails closed as a stale observation, because it carries no current allowance.
The one-minute tolerance on that check is unchanged, so a document whose
billing period closed less than a minute before the fetch is still a current
reading. The tolerance forgives a period that closed just before the document
was fetched, because the upstream lag is measured directly by `snapshot_at`.

Because the document is at most one minute old and a closed period is
tolerated for at most one minute, the two tolerances compose into a bounded
exposure of about one minute. The document never carries an allowance of
unbounded age.

Neuralwatt sells four plans, Basic, Standard, Pro, and Max, each monthly or
annually. Every plan carries the same allowance shape, so Courier reads the
same fields on all of them, and neither the plan name nor the subscription
status changes what the reading means. The subscription's included energy is
measured in kWh (kilowatt-hours), and the per-key spending allowance is
measured in USD. The credit balance is paid overage and never gates, and the
daily free energy is a model-specific bonus that never gates either.

The included energy is a monthly allowance on every plan. On a monthly plan it
refreshes at the renewal, and the quota document reports that renewal as the
billing period end, so Courier reports the monthly cycle together with the
reset instant. On an annual plan the allowance still refreshes monthly, every
30 days from the billing start date, and the document reports only the annual
period end, so Courier reports the monthly cycle and no reset instant. The
per-key spending allowance states the period it refreshes on, `daily`,
`weekly`, or `monthly`. Courier reports that cycle and reads no reset instant
for it. Courier never derives a reset boundary of its own, and unused energy
does not roll over into the next cycle. The reset semantics Courier reports
belong to whichever limit bound the reading.

This admission is best-effort, not an atomic reservation shared with other
clients: it does not coordinate with other agents, Dispatch, the router, or the
inference server, and a residual race remains between an observation and a
launch. Courier's own already-admitted runs are still reserved by the
lane/group concurrency count — a run holds its entitlement even while it is
idle between tool calls. Each capacity identity has its own check and posture,
so a blocked local pool never gates an unrelated cloud lane, and lanes sharing
one `capacityGroup` share a single posture.

You never hand-write the checks file: the chart serializes `checks` into the
`<release>-external-capacity-checks` ConfigMap, mounts it read-only at
`/etc/courier/external-capacity`, and adds
`--external-capacity-checks-file=/etc/courier/external-capacity/checks.yaml`
to the manager. Omitted optional fields take the manager defaults
(`blockAtPercent: 50`, `resumeAtPercent: 60`, `pollIntervalSeconds: 60`,
`timeoutSeconds: 10`, `maxAgeSeconds` of twice the poll interval, and the
provider's default `baseURL`, which must be
https unless the host is loopback). A values change rolls the manager on a
normal `helm upgrade`. An explicit `--external-capacity-checks-file` arg
under `controllers.main.containers.main.args` takes precedence and disables
this transport.

This is a soft admission reserve, not a hard cross-client spending guarantee.
An observation is a point-in-time read of the provider's remaining quota, so
the value moves between the last fetch and the moment a task starts using the
API: another client can consume the allowance in that window
(observation-to-use race), and a task Courier already admitted keeps drawing
down the allowance until it finishes regardless of any later threshold breach
(in-flight consumption). The block/resume hysteresis band exists so that
in-flight drawdown does not make an identity flap between admitting and
pausing. Courier never claims to hold headroom for other clients; it only
stops taking new work once the provider reports the pool low, and it fails
closed whenever the reading is missing, stale, or invalid.

Gateway-owned ChatGPT subscription headroom through a LiteLLM gateway was
qualified and found not observable through any supported, zero-inference
endpoint or metric; see
[docs/gateway-subscription-capacity-qualification.md](./docs/gateway-subscription-capacity-qualification.md).
The `codex` provider above is the supported path for ChatGPT-plan allowance.

Kimi Code subscription headroom was qualified and found not exposed through any
supported, machine-readable, non-inference endpoint. The documented `/usage`
command is an interactive client feature. The managed client's internal
`/coding/v1/usages` endpoint uses an OAuth session token and has open reports
of incorrect values and a missing monthly quota. See
[docs/kimi-coding-capacity-qualification.md](./docs/kimi-coding-capacity-qualification.md).
No `kimi` provider exists.

