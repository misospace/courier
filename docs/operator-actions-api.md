# Operator actions API

The operator actions API (`--operator-api-bind`) is a small, authenticated
server that asks for two operations on one named `CoderRun`: an explicit retry
and a cooperative soft-stop. It is a safe front door, not a new engine. Each
action records the same operator-owned annotation that `kubectl` would set. The
controller translates that annotation and does all of the real work. See
[Explicit retry](./explicit-retry.md) and the operator-initiated soft-stop
design in `DESIGN.md` for how those contracts settle.

The API runs inside the manager, so it uses the operator's own
ServiceAccount. It never hands a cluster credential to a model, and it offers no
generic patch or delete endpoint for any Kubernetes resource.

## Endpoints

Both routes act on one named run and are `POST` only:

```text
POST /v1/runs/{name}/retry        # ask to retry a terminal Failed or NeedsHuman run
POST /v1/runs/{name}/soft-stop    # ask a Running run's coordinator to stop
GET  /healthz                     # unauthenticated liveness; carries no data
```

`{name}` must be a valid Kubernetes object name. A body looks like this:

```json
{ "namespace": "team-a", "requestId": "req-2026-12-08-1", "reason": "unblocked deps", "actor": "alice" }
```

`requestId` is required, opaque, and bounded to the value its controller stamp
enforces: 128 characters for retry, 128 bytes for soft-stop. A longer value is
a `400` shape refusal rather than a write the controller would silently skip.
It is the value the server writes onto the annotation, so the same `requestId`
twice is one request, not two. `namespace` is optional and defaults to the
served namespace. `reason` and `actor` are optional. The server records them
in its audit log as untrusted text. It never writes them onto the run and
never echoes them back.

`precondition` is optional. It carries the digest of the attempt state — the
run's phase, restart count, head, and phase-entry stamp — that the caller
confirmed against. When present, the server recomputes the same digest from its
own authoritative read before writing and refuses a run that moved on in the
interim, so a confirmation binds the target the operator reviewed even across
the gap between the caller's read and this one. The digest is a change detector,
not a credential: it is derived from state the operator can see, and the
server's own guards still decide every request.

The response reports the action and the controller-owned state as it stands. It
never claims the retry requeued or the stop happened, because that is the
controller's to decide:

```json
{
  "action": "retry",
  "namespace": "team-a",
  "run": "r1",
  "requestId": "req-2026-12-08-1",
  "phase": "Failed",
  "result": "requested",
  "retry": { "state": "Requested" }
}
```

`result` is one of `requested`, `already-requested`, `superseding`, or
`refused`. A refused request carries a short, fixed `reason` and a `409`. The
projected state omits the source attempt identity, the same redaction the read
API and console apply.

The projected record belongs to the request it answers. The controller stamps
records asynchronously, so a superseding call's response can precede the
projection of its own record; the response then carries no record rather than
the predecessor's, and the caller reports the new request's state as not yet
reported.

Replay detection keys on the current annotation value: a duplicate of the
recorded request id answers idempotently. A delayed duplicate of an older
request whose annotation has since been superseded is not a replay — its
precondition still matches while the attempt state is unchanged, so it can
re-arm the annotation with the older id. The outcome stays bounded: a request
that passes the attempt precondition carries the same action intent toward the
same attempt, so the run still receives one request toward that attempt's
coordinator, the controller's per-incarnation fencing and consumed-id memory
govern execution, and the run detail is the authority on what stands. The
durable request id may attribute to the re-armed value.

## What the server checks first

The server answers in order, and a failure at any step stops the action before
the cluster is changed:

1. **Authenticate.** A valid bearer token is required. A missing, malformed, or
   wrong token gets one `401` that names nothing about what failed.
2. **Rate limit.** An authenticated request beyond the per-listener token
   bucket gets a `429`; the bucket refills continuously, so steady callers are
   never blocked and a flood is shed before any cluster contact.
3. **Read the body.** `application/json` only, a bounded body, and exactly one
   object with the expected fields. A `delete` field or an unknown field is a
   `400`.
4. **Authorize the namespace.** A request for a namespace outside this
   deployment's owned namespaces gets `403`. It never reads or writes a run in
   another namespace.
5. **Read the run.** A run that does not exist, or a name that is not a valid
   object name, gets `404` and no cluster write.
6. **Check the phase.** A retry is accepted only for `Failed` or `NeedsHuman`.
   `BlockedExternal` is refused as `automatic-recovery-channel`; every other
   phase is refused as `not-retryable-phase`. A soft-stop is accepted only for
   `Running`; any other phase is refused as `not-running-phase`.
7. **Check the current request.** If the run already holds a settled `Requeued`
   retry, the matching `requestId` is idempotent (`200`) and any other value is
   refused as `already-requeued`, because one predecessor launches exactly one
   replacement. A pending or settled `Refused`/`Moot` record accepts a new value
   as a fresh or superseding request.
8. **Bind the confirmed target.** When the request carries a `precondition`, the
   server recomputes the digest from this authoritative read and refuses with a
   `409` and reason `stale-target` if the run's phase, restart count, head, or
   phase-entry stamp differs from the state the caller confirmed. Idempotent
   replays answer before this step, so a double submit still learns its request
   was recorded even after the run moves on.

Only then does the server write the annotation, and it does so under optimistic
concurrency: the write touches only that annotation and asserts the run's
current resource version. If the run changed in between, the write fails with a
`409` race instead of overwriting the change. A same-`requestId` retry converges,
because the write is idempotent.

The server never changes a run's phase, never writes a `status` record, and
never deletes a run. A retry does not resurrect a terminal run, and a soft-stop
never reports progress the harness has not made.

## Security posture

- **Bearer only.** The API authenticates with an `Authorization: bearer`
  header. There are no cookies, so a cross-site request carries no credentials
  and cannot act as the operator. A cookie-based frontend adds its own CSRF
  protection: the [operator console](./operator-console.md) does, as the
  guarded retry and soft-stop controls.
- **Rate limit.** A fixed budget of concurrent actions sheds in-flight overload
  with an immediate `503`, and a per-listener token bucket bounds the action
  rate with a `429` — the concurrency budget alone would let serial requests
  mutate continuously.
- **Bounded errors.** Cluster failures answer with a fixed message. Raw cluster
  error text never reaches the caller.
- **Audit.** Every authenticated action logs the authenticated principal, the
  action, namespace, run, `requestId`, the optional actor, and the outcome.
  Every audit field rides through the redactor, so even a credential sent as
  the `requestId` is stripped — the bearer token is never logged or echoed.
  The principal is the shared bearer token and `actor` is caller-asserted:
  per-person attribution is a deployment concern (token issuance and
  rotation), not an identity this API proves.
- **No privileged surface.** There is no run listing, no generic patch, and no
  delete. The listener can only set the two known annotations on a run it is
  authorized to act on.

The token is read once at startup from a Secret in the operator's namespace,
over the API, the same way the read API and contribution API read theirs. It is
never rendered into the pod spec.

## Enable it with Helm

The API is off by default, so a headless deployment renders exactly what it did
before. Turn it on with its token Secret reference, then create that Secret:

```sh
kubectl create secret generic courier-operator-api-token \
  --from-literal=token="$(head -c 32 /dev/urandom | base64)" \
  --namespace courier-ns

helm upgrade --install courier charts/courier \
  --namespace courier-ns \
  --set operatorAPI.enabled=true \
  --set operatorAPI.keySecret=courier-operator-api-token
```

Enabling it renders a ClusterIP-only Service named `<release>-operator-api` that
routes to the manager's operator-api port. No Ingress is rendered. Restricting
which workloads may reach it, with a NetworkPolicy or an ingress allowlist, is a
deployment concern, like the read API.

## Non-goals

This API does not merge a pull request, release a lane, run a handoff, mutate
Dispatch directly, or build any UI control. It reuses the settled retry and
soft-stop contracts and adds authorized ingress for them, nothing more.
