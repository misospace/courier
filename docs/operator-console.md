# Operator console

The operator console (`courier-console`) is a small, server-rendered web UI
for authenticated operators. It is a standalone Go binary, separate from the
manager. The overview page shows source health, lane capacity, and admission
wedges from the operator read API. The run explorer lists CoderRuns from the
operator read API with server-side search and pagination, and each run has a
read-only detail page with status and a bounded event timeline. The console
never talks to the Kubernetes API. It reads the operator read API over a fixed
allowlist of GET paths: the `/healthz` probe, and the overview, lane, source,
run-list, and named run-detail projections when `--backend-url` and a read API
token are both configured. In token mode it can also submit contributions to the
separate admission API, and record a guarded retry or soft-stop through the
operator actions API. Those are the only mutating surfaces.

## Authentication modes

The console serves authenticated operators only. There are no per-user
roles; `IsOperator` in `internal/console/auth.go` is the single seam where a
future per-identity policy would land.

**Token mode** (default). Operators POST a shared token to `/login`; a token
that matches one of the accepted operator tokens exchanges for a session
cookie (a random id, HMAC-signed with the session key, `HttpOnly`,
`SameSite=Lax`, `Secure`, 12-hour expiry). Sessions live in the console
process's memory: a restart signs everyone out. Unauthenticated requests to
any page are redirected to `/login`.

Wrong token attempts are throttled per client (#889): after five failed
attempts within a 15-minute window, `POST /login` answers `429` with a
`Retry-After` header and shows the sign-in form again with the wait, until
that window ends, without comparing the token at all. The throttle answers
before the sign-in form's CSRF token is checked, so a throttled client that is
already signed in also gets `429`, not `403`. Neither answer grants a session,
and a refused CSRF token does not add to the count. A successful login
clears the client's count, and concurrent attempts from one client cannot
reach the token together past the limit. The count table is bounded to 1,024
client windows (#966). It never drops a window it already tracks, so an
attacker who fills the table cannot reset a throttled client's window. While
it is full, new addresses share one count instead of getting their own: once
the limit of wrong attempts is spent, `POST /login` answers `429` for every
address it does not track, correct token included, until that shared window
ends. A correct token is refused only after those failures, never because
the table is full alone. The shared count does not reset when the table
frees room. If the table becomes full again within that window, new
addresses share the count already spent. The count keys on the direct TCP
peer address. If your proxy already throttles logins itself, pass
`--login-rate-limit=false` (add the arg to
`controllers.console.containers.console.args`).

The limit and the window are configuration, not fixed constants:
`--login-rate-limit-attempts` accepts 1..1000 (default 5) and
`--login-rate-limit-window` accepts 1s..24h (default 15m). Add both to
`controllers.console.containers.console.args`. A value outside its range
stops the console at startup rather than weakening the first window.

When the console sits behind a proxy, name it with `--trusted-proxy`
(comma-separated CIDRs or bare IPs, also via raw args). The console reads
`X-Forwarded-For` only from a peer in one of those networks. It keys on the
rightmost hop that is not itself a named proxy. That hop is the one your
proxy appends, so a client cannot move its own count by adding entries to
the header. Clients behind the proxy keep separate counts rather than one
shared bucket. Name only proxies you control, and only ones that strip a
client-supplied `X-Forwarded-For` or append the connecting peer's real
address: the throttle trusts the appended hop because the proxy, not the
client, wrote it. Every `X-Forwarded-For` header field on the request joins
one ordered list, so a repeated field cannot hide the real hop behind a
spoofed first one. The key is the canonical address, so two spellings of one
address share one count. An unnamed hop in front of the client becomes the
key for everyone behind it. When the header holds no usable address, the
count falls back to the TCP peer. The throttle raises the cost of guessing.
It is not an access control. While `--trusted-proxy` is unset and the throttle
is on, the console warns at startup that the throttle keys on the connecting
address, because in the chart's deployment that address is the proxy and every
login shares one bucket.

**Header mode**. The console trusts an upstream authenticating proxy and
takes the operator identity from one configured header
(`--trusted-header`, e.g. `X-Forwarded-User`). The mode is safe only when
the proxy is the only client that can reach the console, so the Helm chart
enforces that rule instead of documenting it. Header mode requires
`operatorConsole.auth.headerAllowedPeers`, and the chart renders a
NetworkPolicy named `courier-console-header-ingress` under the release's
fullname prefix. That policy selects the console pods, declares
`policyTypes: [Ingress]`, and admits only the peers you configured. A
workload elsewhere in the cluster has no admitted route to the console, so
a forged identity header never reaches it. NetworkPolicy enforcement needs
a CNI that enforces NetworkPolicy; verify your cluster enforces it before
you rely on the boundary. The render fails when the peer list is missing or
malformed. A request without the header gets a plain 403 page.

**OIDC mode**. Operators sign in through a standard OIDC provider
(`--auth-mode=oidc`) — Authentik or any provider that serves OIDC
discovery. The console runs an authorization-code flow with PKCE, state,
and nonce, verifies the returned ID token (issuer, audience, signature,
expiry) with a maintained OIDC library, and exchanges it for the same
HMAC-signed session cookie token mode mints. There is no fallback: a
failed OIDC authentication never drops back to token or header sign-in.

OIDC mode requires explicit configuration, and the console refuses to
start when anything is missing:

- `--oidc-issuer`: the provider's issuer URL. It must use https — the one
  exception is a loopback host, for local development against a local
  provider — and the authorization, token, and key endpoints the console
  discovers from it at startup are held to the same rule, because the
  client secret travels to the token endpoint and the signing keys come
  from the key endpoint. A discovery failure stops startup.
- `--oidc-client-id` and `--oidc-client-secret-file`: the client
  registered at the provider. The secret is read from a mounted file
  only and is never logged or rendered.
- `--oidc-callback-url`: this deployment's external callback URL,
  registered at the provider. Its path must be exactly
  `/auth/oidc/callback` — the console's fixed callback route. It must use
  https (loopback is the one exception): the provider redirects the browser
  here with the authorization code, and under Secure cookies the browser
  only sends the transaction cookie back over https — a plaintext callback
  could never complete the sign-in. The flow accepts no browser-controlled
  redirect target.
- An authorization source: `--oidc-allowed-subjects` (a subject
  allowlist), or `--oidc-group-claim` with `--oidc-allowed-groups`.
  Being authenticated does not by itself grant access: every configured
  source must pass — with both an allowlist and a group claim
  configured, the identity must be in the subject allowlist and its
  group claim must intersect the allowed groups. An identity failing
  any configured source gets the forbidden page, never a session. Each
  flag value is a comma-separated list, so an entry cannot be blank or
  contain a comma; the chart refuses such entries at render time.
  Group-claim authorization usually needs the provider's groups scope —
  Authentik's `groups` — added through `--oidc-scopes`.

The flow bounds its own state: pending authorizations are single-use and
expire after ten minutes, so a replayed or stale state is refused, and
the pending table is bounded. Each pending authorization is bound to the
browser that started it with a short-lived transaction cookie, checked
before the state is consumed, so a callback URL presented from another
browser cannot complete the sign-in; a provider denial from the bound
browser consumes its entry instead of holding a slot until the TTL
expires. The table also bounds how many pending authorizations one client
holds: a start beyond the bound evicts that client's oldest entry instead
of being refused, and a full table evicts its globally oldest entry, so
abandoned or adversarial sign-ins churn in-flight state instead of
locking everyone out until the TTL expires. The client key is the TCP peer
unless the deployment's proxies are named with `--trusted-proxy` (the
chart's `operatorConsole.auth.trustedProxy`): behind an unnamed proxy the
bound applies to the shared peer key, so name the proxy networks for
precise per-client fairness. The console warns at startup when the key
degenerates to the peer. Discovery, key fetches, and the code exchange
each run under a bounded timeout, and provider redirect targets are held
to the same https rule as the endpoints and pinned to the origin of the
endpoint they contacted. Sessions reuse the existing
boundary: signed
session cookie (`HttpOnly`, `SameSite=Lax`, `Secure` per
`--cookie-secure`), CSRF-verified sign-out, and the same twelve-hour
session lifetime; a console restart signs everyone out. The mutating
contribution form stays unavailable in OIDC mode — an OIDC console is
read-only — and the chart fails a render that pairs the contribution
credential with OIDC mode.

The Helm chart validates the same configuration at render time: an
incomplete OIDC set, a malformed issuer or callback URL (including a
non-numeric port), a plaintext issuer or callback, a scope set without
`openid`, a blank or comma-containing allowlist or scope entry in values,
a blank entry in a raw list argument, or a missing authorization source
fails the render instead of crash-looping the console. The chart mounts
the session key and the client secret into the console container only,
and renders no ingress NetworkPolicy: OIDC authenticates over the wire,
not the network position.

### OIDC provider setup (Authentik)

1. Create an Application/Provider in Authentik for the console with
   redirect URI `https://<console-host>/auth/oidc/callback` (the
   `--oidc-callback-url` value) and note the client ID and secret. When
   you authorize by group claim, make sure the application issues the
   `groups` claim (add the `groups` scope to `--oidc-scopes`).
2. Provision two Secrets in the release namespace: the session-signing
   key and the OIDC client secret (entry name defaults to
   `client-secret`).
3. Point the chart at them and enable OIDC mode. The issuer is the
   application's slug URL, for example
   `https://<authentik-host>/application/o/<slug>/`:

```sh
kubectl create secret generic courier-console-session \
  --from-literal=key="$(head -c 32 /dev/urandom | base64)" \
  --namespace courier-console-ns
kubectl create secret generic courier-console-oidc \
  --from-literal=client-secret="<authentik-client-secret>" \
  --namespace courier-console-ns

helm upgrade --install courier charts/courier \
  --namespace courier-console-ns \
  --set operatorConsole.enabled=true \
  --set operatorConsole.auth.mode=oidc \
  --set operatorConsole.auth.sessionKeySecret=courier-console-session \
  --set operatorConsole.auth.oidc.issuer="https://authentik.example.com/application/o/courier/" \
  --set operatorConsole.auth.oidc.clientID="<client-id>" \
  --set operatorConsole.auth.oidc.clientSecret=courier-console-oidc \
  --set operatorConsole.auth.oidc.callbackURL="https://console.example.com/auth/oidc/callback" \
  --set-json 'operatorConsole.auth.oidc.allowedSubjects=["<operator-subject>"]'
```

**Upgrading from token or header mode.** Switching
`operatorConsole.auth.mode` to `oidc` (or back) is a values change plus
an upgrade: the chart's guards validate the new mode's configuration
before it renders, and sessions are in-memory, so a mode switch signs
everyone out. Rotating the session key or the client secret is an
independent Secret update plus a console restart, and also signs everyone
out. Keep `--oidc-callback-url` stable across upgrades: the provider's
registered redirect URI must match what the console sends.

**Deployment follow-up (#1059).** After a compatible published chart,
migrate the home-ops console to Authentik through its existing
Terraform-managed provider/application and Secret conventions. This
implementation does not complete that step by itself.

CSRF groundwork is in place: each session's CSRF token is derived as
`HMAC(sessionKey, sessionID + ":csrf")`, embedded in rendered forms, and
verified on state-changing POSTs. Logout, the contribution form, and the guarded
run controls enforce it. The first login POST carries no CSRF token yet,
because a fresh browser session has none to present. Add login-CSRF
protection before the console gains state a login can change.

The session and contribution-intent cookies carry `Secure`. The console does
not infer the flag from its own listener. In every chart-supported deployment
the browser's TLS ends at a proxy, and the hop that reaches the console is
plaintext HTTP. An inference from the listener would leave the flag permanently
off, so the posture is configuration, not observation.
`--cookie-secure=false` (`operatorConsole.auth.cookieSecure=false` in the chart)
opts out explicitly. Do not run the console over a network you do not control
without that flag set to its default.

Every response carries `Content-Security-Policy: default-src 'self';
frame-ancestors 'none'; form-action 'self'; base-uri 'self'`,
`X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, and
`Referrer-Policy: no-referrer`; authenticated pages are
`Cache-Control: no-store`. There is no external CDN reference and no font
download; the only scripts are the same-origin theme files (see Theme).

## Submitting contributions (#829)

Token-mode consoles can render a bounded server-side form for approved one-off
contributions. The console submits `POST /v1/contributions` to the operator's
contribution admission API (#708). It does no authority validation; the same
server-side admission path used by `courierctl contribute` decides everything.

The form fields are lane, base repository (`owner/name`), base ref, approved
head/fork repository (`owner/name`), natural-language goal, and an optional
upstream issue URL or number as untrusted context. Supplying an issue is not an
ownership claim and never mutates the upstream issue. The form does not expose
target host, git or API credentials, namespace, or fresh/debug idempotency
escapes.

The form is available only in token mode, because the form needs the
session-bound CSRF token that only token mode has. A manually deployed
header-mode console renders an unavailable state; the chart goes further and
fails the render when the contribution pair is set with header mode, so a
header-mode release can never ship the unused write credential. All
state-changing requests are CSRF-verified. The bearer token is a file-mounted
Secret read only by the console process; it is never rendered or proxied to
the browser. The console's only client-side scripts are the same-origin theme
files, which make no authenticated requests.

A signed intent cookie carries the idempotency key per browser, bound to the
submitted content, across reloads, retries, and console restarts; once the
attempt definitively settles, a later page view re-signs the cookie so the
key stays in the browser instead of being dropped. Every submission that reaches the
admission call commits and flushes the cookie first, so even a lost response
or a console restart mid-submission leaves the browser holding the key. A submission
whose content differs from a still-unsettled attempt already in the cookie
is refused before a key is minted or the admission API is contacted, because
the browser's single durable key slot already belongs to that attempt. The
operator resubmits the earlier content unchanged, or abandons the attempt
with the explicit "start a new contribution" action, which clears the cookie
and frees this session's server-side key slot — settled or not — so
resubmitting that content afterwards mints a fresh key and requests
genuinely new work (an abandoned attempt that had been admitted keeps its
run: the action ends the browser's attempt, never the server-side work).
Retrying a settled attempt needs no action: the retained cookie replays its
key, so an accidental identical resubmission cannot duplicate a run, and the
explicit action is what distinguishes a deliberate new attempt from such a
retry. Key reuse is scoped to the authenticated operator session: identical
content arriving from a different session with no intent cookie is an
independent submission and mints its own key, so one operator's submission
can never resume another's admitted run. The
settled flag is signed while this console holds the settlement record; a
restart before that page view leaves the attempt looking
unsettled, and resubmitting the content unchanged replays the key and
re-settles it. The console supports exactly one replica because contribution attempt
state is per-process. The cookie signature uses the session key, so
rotating that key discards the browser's intent cookie, and the rotation's
pod restart also drops every in-memory session and minter slot: the operator
re-logs in under a new session id and an identical resubmission starts a
fresh attempt with a new key. (An earlier definitive outcome whose other key
record lived only in that restart-lost memory can therefore admit a
duplicate run on such a resubmission; the browser's signed cookie is the
key's durable home, and rotation destroys it.) A
timeout or server error has an uncertain outcome and is shown as "may have been
admitted"; while the key survives, resubmitting identical content retries with
the same key, so it cannot create a duplicate run. Different content stays
blocked until the earlier attempt settles or the operator abandons it with
the explicit "start a new contribution" action. A submission the console
cannot encode under its own 32 KiB request
bound is refused locally, before any network contact.

Outcomes stay distinct: created (`201`), resumed (`200`), policy or validation
refusal (`400`, `403`, or `409`, with the server's message), rejected
credentials (`401`), unreachable contribution API (nothing admitted only when
failure is proven to precede sending the request, such as DNS resolution or a
dial-phase network failure), and uncertain (may have been admitted). Timeouts
and server errors remain uncertain. Admission is never presented as PR success.
The result links to the run's status view at `/runs/<run>`. The bearer hop to the
admission API is plaintext when its configured URL uses `http`; configure a
cluster-internal Service URL.

Enable the manager's `contributeAPI.enabled` with its `keySecret`, then set
`operatorConsole.contribute.url` and `tokenSecret` together. The chart render
fails if only one is set; a raw `--contribute-url` or `--contribute-token-file`
arg in `controllers.console.containers.console.args` counts toward that pair,
and a raw `--contribute-token-file` arg must name the canonical mount path
`/etc/courier/console/contribute-token`, the only path the chart mounts the
contribution token Secret at — the render fails otherwise, and a raw
token-file arg also needs `operatorConsole.contribute.tokenSecret`, the Secret
the chart mounts that path from. The form is
off by default.

```sh
kubectl create secret generic courier-contribute-token \
  --from-literal=token="$(head -c 32 /dev/urandom | base64)" \
  --namespace courier-console-ns

helm upgrade --install courier charts/courier \
  --namespace courier-console-ns \
  --set contributeAPI.enabled=true \
  --set contributeAPI.keySecret=courier-contribute-api \
  --set operatorConsole.enabled=true \
  --set operatorConsole.auth.sessionKeySecret=courier-console-session \
  --set operatorConsole.auth.operatorTokensSecret=courier-console-tokens \
  --set operatorConsole.contribute.url=http://courier-contribute-api \
  --set operatorConsole.contribute.tokenSecret=courier-contribute-token
```

## Enabling via Helm

The console is disabled by default. Enabling it renders a second controller
Deployment and a ClusterIP-only Service named `courier-console` (port 80 →
the console port). No Ingress is rendered. In header mode the chart also
renders the `courier-console-header-ingress` NetworkPolicy described above;
token and oidc modes render no policy. Exposing the console is a deployment concern,
and the default posture is ClusterIP-only with no public ingress.

```sh
kubectl create namespace courier-console-ns  # or let --create-namespace do it

# Provision the secrets in the release namespace first.
kubectl create secret generic courier-console-session \
  --from-literal=key="$(head -c 32 /dev/urandom | base64)" \
  --namespace courier-console-ns
kubectl create secret generic courier-console-tokens \
  --from-literal=tokens="$(head -c 32 /dev/urandom | base64)" \
  --namespace courier-console-ns

helm upgrade --install courier charts/courier \
  --namespace courier-console-ns \
  --create-namespace \
  --set operatorConsole.enabled=true \
  --set operatorConsole.auth.sessionKeySecret=courier-console-session \
  --set operatorConsole.auth.operatorTokensSecret=courier-console-tokens
```

The rendered chart fails closed at upgrade time when the console is enabled
without the secret references its auth mode requires. The guards follow the
mode the binary will actually run: a raw `--auth-mode` override in
`controllers.console.containers.console.args` wins over
`operatorConsole.auth.mode`, and the secret requirements, mounts, and
injected flags follow that effective mode. In header mode, set
the mode, the header, and at least one proxy peer instead; no secret volumes
are mounted in that mode:

```sh
helm upgrade --install courier charts/courier \
  --namespace courier-console-ns \
  --set operatorConsole.enabled=true \
  --set operatorConsole.auth.mode=header \
  --set operatorConsole.auth.trustedHeader=X-Forwarded-User \
  --set-json 'operatorConsole.auth.headerAllowedPeers=[{"namespaceSelector":{"kubernetes.io/metadata.name":"proxy-ns"},"podSelector":{"app.kubernetes.io/name":"oauth2-proxy"}}]'
```

Point the peer selectors at the namespace and pods of your authenticating
proxy. A proxy that runs with hostNetwork cannot be a NetworkPolicy peer,
because NetworkPolicy cannot select node-traffic sources. Run that proxy as
pods, or add an ipBlock policy beside the chart's.

Secrets are read from files only. The binary takes `--session-key-file`,
`--operator-tokens-file`, and (for the explorer) `--readapi-token-file` paths,
never environment values. Rotate a session key by replacing the Secret and
rolling the console pod; rotating the tokens file signs nobody out (sessions
are independent of tokens).

## Overview

The Overview page reads three projections on the server: the namespace
summary (`GET /v1/overview`), the lane health list (`GET /v1/lanes`), and the
source health list (`GET /v1/sources`). It renders them as a run summary with
per-phase links, a lane table, and a source table. There is no Kubernetes
watch. The page reloads itself with a meta-refresh tag: every
60 seconds when the read API answers, every 300 seconds when any projection
call fails, and never when the console has no configured read API URL or
token.

Every state carries its own label and color. Stale, unavailable, blocked, and
unknown readings never look green. A source with no runs reads Empty, which
is distinct from Healthy. Data the read API cannot project, such as a
source's discovery polling state or a lane profile that does not exist, reads
Unknown or Unsupported. The page never shows it as a zero.

Each state links to the runs it covers. A phase chip opens the run explorer
filtered to that phase. A lane row opens the explorer filtered to that lane,
and a lane with a Pending run also links to `Pending` runs on that lane, so a
stale reservation or admission wedge is one click from the runs that hold it.
A source row opens the explorer filtered to that source.

The lane table shows configured concurrency, admitted runs, reserved runs, and
the age of the oldest Pending run. Reserved includes admitted, so the page
never adds the two. Cooldown and suspension appear as their own labels with
the cooldown detail (capacity id, reason, exhaustion count, and next eligible
time). When the operator configures external capacity checks (#981), each lane
also carries a bounded `externalCapacity` view from the manager's live
observation — state (`available`, `blocked`, or `unknown`), a closed-vocabulary
reason, the folded remaining percentage, the last successful observation time,
and the time the current hold began. A non-available posture holds the lane's
admission and shows as a tag on the lane row with its reason and age: a
confirmed threshold breach reads `Blocked` and an unknown observation (never
observed, provider failure, stale, or invalid) reads `Unavailable`, so a missing
reading never reads as capacity. The source table shows status, freshness,
last run activity, the last
recorded success (most recent `Done` or `AlreadyDone` run) and the last
recorded error (most recent `Failed` run), run count, and the oldest Pending
run, plus the notes the projection supplies, such as a forge-unavailable
diagnostic or an unsafe workspace hold. A source with runs but no recorded
outcome of a kind says so in words, and the healthy-empty source reads "no
runs yet" — a wording no source with runs gets. Success and error come from
run outcomes only: runs parked for review, waiting on a human, or blocked
externally are neither, and a source adapter's discovery polling state lives
in operator metrics, not the read API.

## Run explorer

The Run page lists CoderRuns from the operator read API. It reads the read
API's run projection (`GET /v1/runs`) on the server and renders it. The
filters (lane, source, phase) and the page number live in the URL. Every view
is a link an operator can share.

To turn the explorer on, point the console at the read API and give it the
read API's bearer token. The token Secret holds the same bearer token the read
API uses; its entry key defaults to `token`.

```sh
helm upgrade --install courier charts/courier \
  --namespace courier-console-ns \
  --set operatorConsole.enabled=true \
  --set operatorConsole.auth.sessionKeySecret=courier-console-session \
  --set operatorConsole.auth.operatorTokensSecret=courier-console-tokens \
  --set operatorConsole.backendURL=http://courier-read-api \
  --set operatorConsole.readAPITokenSecret=courier-read-api-token
```

The token Secret is optional. With no token, or with no `--backend-url`, the
Overview and Run pages say their data is not configured, and the console sends
no unauthenticated projection request. The token reaches the console only as a
file path read from a mounted Secret, and it never travels to the browser.

A raw `--readapi-token-file` arg in `controllers.console.containers.console.args`
must name the same path, `/etc/courier/console/readapi-token`, and needs
`operatorConsole.readAPITokenSecret` set: the chart mounts the token Secret at
that one path, so any other path fails the render instead of starting a console
that cannot read its token.

Rotate the read API token by replacing the Secret and rolling the console pod.
The console reads the token once at startup and mounts it with `subPath`, which
Kubernetes does not refresh in a running pod, so a rotated token takes effect
only after the pod restarts. Until then the Overview and Run pages report that
the read API refused the token.

A read API that is down, busy, or that rejects the token shows its own message.
An operator never reads an outage as an empty namespace.

Each row links to that run's detail page and shows the run's attempt class
(`current`, `parked`, `retained`, `reapable`, or `unknown`), phase with its
in-phase duration and the stamp it measures from, work identity (safe issue
and pull-request links when a forge origin is configured, plain numbers
otherwise, with withheld fields named), source, lane, age, last-activity and
heartbeat freshness, coordinator presence (the availability state, which is
heartbeat freshness only, and whether the run object records a coordinator pod
start), publication and CI-park state, any explicit-retry record, the compact
terminal cause, and the restart count. A fresh heartbeat reads Unknown because
a retained heartbeat does not prove that a coordinator pod is alive. An
absent value renders as a dash and an unknown state as its own word, so a row
never reads a missing fact as a healthy zero. The detail page shows the
allowlisted per-run status blocks, retention holds, and a bounded timeline of
recorded timestamps. Each timeline entry names the run-object field that holds
its timestamp and the authority that writes it — the operator, the run's
coordinator, or the API server — and the page states separately when the read
model observed the run, so a recorded event time and an observation time are
never the same claim. The retention block states the phase's retention window and
the instant it expires, and it names an unsafe-workspace or capacity-recovery
hold when the operator is still holding that attempt's partial work. The
per-repository audit floor is not a per-run fact, so the page mentions it only
for the phases that consume a floor slot and never implies it elsewhere. The
console
escapes every value the read API returns, including a name or label that a
repository or model authored. It links a run to its issue or pull request only
when `--forge-base-url` names this deployment's forge origin, and only from a
repository identity that passes the strict `owner/name` shape check; otherwise
it shows plain numbers. The run projection carries no forge URL, so a link
destination is always the configured origin, never projected text. See "What
the run list answers" below.

The detail page has a Source attempt block. It names the run's retry posture
with a closed derived vocabulary: no retry request, retry requested, retry
requeued, retry moot, retry refused, and unknown retry state. The block shows
when the run asked for a retry and when the request settled, and the refusal
reason when the retry was refused. It also shows the repair attempts the run has
used and the lane's repair budget, but only while the run still carries a CI
park or repair record. When the park ends or is abandoned, the controller clears
both records, so a run that has settled shows em dashes for those two figures
rather than the total it once used. A value the run never recorded renders as an
em dash, never as a zero. The lifecycle-report line says whether the source
report settled. It reads "outstanding" only for a run that has stopped and still
owes that report; a Done run is reaped through its source resolve instead and so
never reads as owing one. An unknown retry state means the record holds a state
the projection does not know, and the console shows that word instead of
guessing a friendlier one. The block never shows the source attempt identity or
any other source receipt. The detail projection also carries opaque
action-lineage digests under `actionLineage` for retry and soft-stop
confirmation binding, never the raw request ID. The rest of the console applies
the same redaction invariant.

The console reads a fixed set of GET paths on the configured backend:
`GET /healthz`, `GET /v1/overview`, `GET /v1/lanes`, `GET /v1/sources`,
`GET /v1/runs`, and `GET /v1/runs/{name}`. The detail name must pass
DNS-subdomain validation before it is composed into the path; it cannot add a
path segment or steer the request to another host. Only the query string of the
run-list request varies, and the console bounds it before it leaves.

### What the run list answers (#884)

`GET /v1/runs` answers the list-level questions an operator asks before opening
a run, so nobody has to read CoderRun objects to answer them. Besides `lane`,
`source`, and `phase` it filters on `repo`, `mode`, `ref`, `attempt`, and a
phase-age window (`phaseAgeSecondsGte` and `phaseAgeSecondsLte`, inclusive
seconds). Every filter matches a server-side value exactly. A value outside its
vocabulary — a repository that is not `owner/name`, a mode or attempt class the
API does not define, a `ref` that is not positive, an inverted or out-of-range
age bound — is a 400, never a quietly rewritten request.

Each row carries: the phase and whether it is terminal; creation and
phase-entry times, with the name of the stamp the phase age measured from; the
latest activity the object records, with a freshness judgment; repository and
work-item identity; the coordinator heartbeat plus a presence read derived from
heartbeat freshness only; publication and CI-park state; any explicit-retry
record; a compact terminal cause; and the attempt class. The presence read
never reports Healthy because the row cannot attest a live coordinator pod.

The attempt class answers "is this the live attempt, or a record of one that
ended": `current`, `parked`, `retained`, `reapable`, or `unknown`. Each row
states the controller-owned fact that decided it — the phase, a reaper hold, an
unsettled source report, outstanding CI work — never the object's age, and never
an assumed retention period. `parked` and `retained` use the same sentences the
detail page's retention block uses, so the two views cannot disagree.

Repository identity crosses only in a shape this read model can call safe: a
strict `owner/name`. The field's own schema check allows dot segments, so such a
value is left out and named in `withheld`. The read API serves no forge URL,
because nothing tells it which host serves a repository. A consumer that knows
its own forge host can build the issue or pull-request link from the repository
and number, and the console still shows a plain pull-request number.

Nothing else crosses. `spec.workItemID`, `spec.sourceContext`, source receipts,
pod names, UIDs, images and environments, condition and retry reasons, and model
text stay out of every row. Unknown stays unknown: a run with no phase-entry
stamp is left out of an age filter rather than guessed into it, and a missing
timestamp reads as unknown freshness, never as new. The row and the detail page
report the same heartbeat, publication, and retention-expiry values, because one
projection produces both. Detail also carries a coordinator-incarnation block
from durable run status only: a heartbeat is retained across pod loss, so it
names the last-heartbeat incarnation only — the state is `historical` when a
heartbeat is recorded and `unknown` when none is, and the note distinguishes no
heartbeat recorded, execution ended, and a heartbeat retained by a run awaiting
re-admission; neither state attests a current pod. It shows whether the
container ever started and the restart count, but the object records no
per-incarnation restart history and no pod UID crosses the surface.

The console run page offers every run-list filter as plain GET query state, so
any view is a shareable URL: `lane`, `source`, `phase`, `repo`, `mode`, `ref`,
`attempt`, and the inclusive phase-age window `phaseAgeSecondsGte` /
`phaseAgeSecondsLte`. The page rejects a value outside a filter's vocabulary
with an inline message and never forwards it, so the read API is never driven
by an unbounded or hostile query. The page renders the list-level triage fields
the read API supplies (see the row description above), including the attempt
class that tells an operator at a glance whether a row is the live attempt or a
retained record. Outbound issue and pull-request links are composed only from a
repository that passes the strict `owner/name` shape and, when `--forge-base-url`
(`operatorConsole.forgeURL` in the chart) is set, that configured forge origin;
without it the page shows plain numbers,
and a withheld or dot-segment identity never composes a link. Rendering the
wider run-list contract in the explorer is #885; per-run detail and the timeline
stay on the detail page (#826).

The console reaches the read API inside the cluster, so the read API Service
must accept traffic from the console pod. The chart's own NetworkPolicies do
not block this (the console policy is ingress-only, so the console's egress
stays open). If you restrict read API ingress with a NetworkPolicy of your own,
allow the console pod as a source, or the explorer reports that the read API
could not be reached.

## Guarded run controls: retry and soft-stop (#828)

The run detail page offers two guarded actions: a retry for a terminal `Failed`
or `NeedsHuman` run, and a soft-stop for a `Running` run. The retry offer also
follows the run's durable retry record: a run that already launched its one
replacement (`retry-requeued` in the read model) gets no retry offer and no
confirmation form, because the action API categorically refuses a second
replacement. The action API stays the sole authority on every submit. Each
records a request
through the operator's semantic action API (see [Operator actions
API](./operator-actions-api.md)). The console never edits a run object. The
operator decides whether a request is honored and answers with its own state.

The action API uses a credential separate from the read API token. An action
token cannot read, and a read token cannot act. The browser never sees the
action token, the action API URL, or a namespace field.

Each control is guarded:

- Confirm first. A control opens a confirmation page. The page shows the run's
  current namespace, phase, source, lane, restart count, and pull-request number.
  It states what the action does and what it never does. Nothing changes until
  you confirm.
- Authorized and CSRF-checked. Only a signed-in operator can reach a control.
  Each request carries the session CSRF token, and the console checks it before
  any call. The controls work only in token mode: the chart fails the render
  when the actions pair is set with header or oidc mode, and a manually
  deployed console in either mode renders the controls off.
- The target comes from the server. The console reads the run detail again and
  takes the namespace from that read. It never takes a namespace from the form,
  so a crafted request cannot aim at another namespace.
- The confirmation binds the target and request lineage it reviewed. The read
  model sends an opaque `actionLineage` digest for each action, and the console
  probes the action API's `GET /v1/capabilities` report before it mints a
  versioned token. When the read model offers the lineage and the action API
  reports precondition version `2` or higher, the form carries a versioned
  `v2:` token over the run's phase, restart count, head, phase-entry stamp, and
  that lineage. When either is definitively missing — an older read model that
  sends no lineage, or an action API that reports a lower version or lacks the
  route — the form keeps the legacy attempt-only token: a versioned token sent
  to an action API that never declared it would be refused as a precondition
  mismatch no reload recovers. A definitive probe answer is cached for the
  process. An inconclusive probe (connection refused, DNS failure, timeout,
  429, 5xx, or a malformed report) is not cached, and no form is offered
  while lineage is present and the version is unknown: a legacy token minted
  then would stay submittable after the API recovers, bound only to the
  attempt state. Reloading retries the probe. The submit re-verifies the
  submitted token against a fresh read, sends it verbatim, and refuses the
  request before any call when the run or its request lineage moved on,
  including a relaunch that keeps the phase. The token also rides to the
  action API, which refuses with `stale-target` when
  the run moved on in the gap. A delayed duplicate of a superseded request
  therefore cannot re-arm or replace the newer request. Reload the run and
  confirm again to act on the new state.
- One request is one request. Each confirmation carries one request id. A double
  submit sends the same id, and the operator records the request once. A new
  confirmation makes a new request.

After you confirm, the page shows the operator's authoritative answer, not a
guess:

- `requested`: the operator recorded the request.
- `already-requested`: the same request was already recorded.
- `superseding`: the request replaces one that had not settled.
- `refused`: the operator refused it and gives a reason, for example a run that
  already launched its one replacement, or a phase a retry does not apply to.

A reported record belongs to the request it answers: a superseding request
answered before the operator projects the new record reports no record, rather
than the predecessor's, and the run detail's control record tells you the state
on reload.

The page also states an answer the action API did not return. A refused
credential, a namespace outside the operator, a missing run, a rate limit, and an
unreachable or failed action API each read their own message. If the action API
does not answer, the page says the result is unknown and tells you to reload the
run to check its state before trying again; for a soft-stop, the run detail
reports the live control record — requested, acknowledged, or none — so the
reload tells you whether the request was recorded. It does not promise the page
resends the same request. The console never says a retry requeued a run or a
stop happened.

An optional note rides to the operator audit log. A note over the length bound or
that is not valid UTF-8 is refused on the confirmation page before any network
contact, rather than sent to an action API that would reject it.

To turn the controls on, the manager serves the operator action API
(`operatorAPI.enabled` with its `keySecret`) and the operator read API
(`readAPI.enabled` with its `keySecret`) — the controls read the target run
fresh, so the console needs the read API too. The console and the manager must
agree on each bearer value: the console's `tokenSecret` names the Secret holding
the token the manager's `keySecret` expects. One install shares one Secret per
credential; split deployments create both Secrets with the same value.

```sh
ACTION_TOKEN="$(head -c 32 /dev/urandom | base64)"
READ_TOKEN="$(head -c 32 /dev/urandom | base64)"

kubectl create secret generic courier-actions-token \
  --from-literal=token="$ACTION_TOKEN" \
  --namespace courier-console-ns
kubectl create secret generic courier-readapi-token \
  --from-literal=token="$READ_TOKEN" \
  --namespace courier-console-ns

helm upgrade --install courier charts/courier \
  --namespace courier-console-ns \
  --set operatorAPI.enabled=true \
  --set operatorAPI.keySecret=courier-actions-token \
  --set readAPI.enabled=true \
  --set readAPI.keySecret=courier-readapi-token \
  --set operatorConsole.enabled=true \
  --set operatorConsole.auth.sessionKeySecret=courier-console-session \
  --set operatorConsole.auth.operatorTokensSecret=courier-console-tokens \
  --set operatorConsole.backendURL=http://courier-read-api \
  --set operatorConsole.readAPITokenSecret=courier-readapi-token \
  --set operatorConsole.actions.url=http://courier-operator-api \
  --set operatorConsole.actions.tokenSecret=courier-actions-token
```

Set `operatorConsole.actions.url` and `operatorConsole.actions.tokenSecret`
together. Half a pair fails the render. A raw `--actions-url` or
`--actions-token-file` arg counts toward the pair, and the token file reaches the
console only from a mounted Secret. The chart fails the render when the actions
URL points at a manager that does not serve the operator action API, and when
header or oidc mode sets the pair. Header-mode and oidc-mode consoles render the
controls off.

The console runs no client-side JavaScript, so the confirmation is a page and the
confirm is a plain POST form. The `Content-Security-Policy` `form-action 'self'`
rule keeps the form pointed at the console itself.

## Contribution status

The console tracks one contribution run at a time. Two pages serve it.
`/contributions` looks a run up by name and lists the contributions this
browser viewed most recently. `/contributions/<run>` shows one run's status.
An operator adds `?namespace=` to pin the admission namespace; a successful
contribution submission links straight to its run's status page with the
namespace from the admission response pinned, so an admitted or resumed run
is one click from its status on any deployment that configures the status
backend. Every view is a
link, so a shared link opens the same view and a reload keeps it. The console
renders these pages on the server; its only client-side scripts are the
same-origin theme files. If a
read's `observedAt` sits far from the console's own clock — a cached or
stalled upstream, or badly skewed clocks — the page keeps the values but
labels the read stale; a same-name response from a different namespace, or a
stamp that does not parse, is treated as a misconfiguration rather than
rendered.

The status comes from the contribution status API, not the operator read API.
The console calls `GET /v1/contributions/<run>` on the manager's contribution
listener, the same listener that admits contributions when
`contributeAPI.enabled`. The call uses the status-read bearer token — the
same token the Secret named by `contributeAPI.readKeySecret` holds (see
[External contributions](./external-contributions.md)). The token is separate
on purpose. A status-read token cannot admit a contribution, and an admission
token cannot read status. The console sends the token server-side only, and it
never reaches the browser.

To turn the view on, the deployment already runs the contribution listener,
then you point the console at it. Set `contributeAPI.enabled` with its
`readKeySecret` first. Then set `operatorConsole.contributeStatus.url` and
`operatorConsole.contributeStatus.tokenSecret` together. The chart fails the
render when you set only one. A url also needs a manager that answers status
reads. The manager answers them only when it starts its listener with a bind,
an admission key, and a read key. If one is missing, the chart fails the
render. A raw `--contribute-read-key-secret`, `--contribute-admission-bind`,
or `--contribute-admission-key-secret` manager arg supplies one of the three,
and an explicit empty value does not. The read key must not name the same
Secret entry as the admission key. The same Secret is allowed only when the
two entry names differ: one entry authenticating both jobs makes the manager
exit at startup, and the chart fails the render on that pairing. The guard
reads only this release's manager args, so the url is expected to reach this
release's manager, directly or behind an ingress or proxy in front of it. A
host outside the release is not verified, and the same manager args must still
hold here. The token Secret holds the same bearer token that
`contributeAPI.readKeySecret` names, and its entry key defaults to
`token`. A raw `--contribute-status-url` or `--contribute-status-token-file`
arg in `controllers.console.containers.console.args` wins over these values.
The Secret is the only thing that puts the token file in the container, so a
raw `--contribute-status-token-file` arg also needs `tokenSecret` set and must
name `/etc/courier/console/contribute-status-token`, the only path the chart
mounts the Secret at; without `tokenSecret`, or with any other path, the chart
fails the render. With no URL or token the page says it is not
configured and sends no request.

```sh
helm upgrade --install courier charts/courier \
  --namespace courier-console-ns \
  --set operatorConsole.enabled=true \
  --set operatorConsole.auth.sessionKeySecret=courier-console-session \
  --set operatorConsole.auth.operatorTokensSecret=courier-console-tokens \
  --set contributeAPI.enabled=true \
  --set contributeAPI.readKeySecret=courier-contribute-read-key \
  --set operatorConsole.contributeStatus.url=http://courier-contribute \
  --set operatorConsole.contributeStatus.tokenSecret=courier-contribute-status-token
```

The page reports what the run recorded and never guesses a phase:

- `Pending`, `Claimed`, and `Running` show as admitted or executing.
- `Verifying` shows verifying. A `Verifying` run with a CI park says it waits
  on CI.
- `AwaitingReview` and `HandedOff` say a pull request awaits review.
- `NeedsHuman` says an operator must act.
- `BlockedExternal` says Courier waits on something outside Courier.
- `Done` and `AlreadyDone` say the run finished.
- `Failed` shows the bounded cause, category and outcome, when the run
  recorded one.
- An unrecognized phase renders as the raw word marked unknown, and a run
  with no phase stamped yet renders as unknown.

A published pull request and a `Done` run both mean one thing only: Courier
opened a pull request. The page never says "merged" or "successful". Courier
does not track merges. It shows the pull request as a link only when the value
is a plain `https` URL with no embedded credentials, and renders anything else
as escaped text. When the pull request links that way, the base repository, the
head repository, and the commit link too. The console builds these links only
from the pull request link's own host, a repository of the form `owner/name`,
and a hexadecimal commit SHA. The branch and any other value render as text.
The console builds every page with `html/template` and escapes every
string a user or a model wrote. Nothing from the API becomes markup or a URL
scheme.

The page tells how fresh its data is. It shows the read's `observedAt` time and
the controller's recorded admitted, started, phase-entered, and finished times.
It shows the age of the current phase, which is approximate and clamped.
Auto-refresh is a meta-refresh tag, not JavaScript. A fast interval applies
while the run is active. A slow interval applies while the run is parked for
review, for a human, for CI, or on something external. The tag is off once the run is
terminal, and off in a static state such as not configured, a refused
credential, not found, or a namespace outside Courier. A transient backend
failure retries on a slow backoff, so the page does not hammer the listener.

An error status renders honestly. A 404 covers three cases, and the page does
not say which: the run was never admitted, the run finished and retention
reaped it, or the run is not a contribution run. A run owned by another source
reads the same way. A 403 says the namespace is outside the namespaces Courier
owns. A 401 says the console's status credential was refused. A 503 says the
read is busy or timed out, and the page retries slowly. A `200` that does not
describe the requested run, such as an empty JSON object from a wrong status
URL, shows a static misconfiguration message. The page does not render its
fields as a run with blank values, and it stores no history entry for it.

A successful read stores a short history. The console sets a signed cookie
(HMAC with the session key, `HttpOnly`, `SameSite=Lax`) that holds up to a few
of the most recent namespace-and-run pairs for this browser. The cookie holds
links only, never lifecycle data. A cookie whose signature does not verify is
dropped whole, and a signed entry that is not a valid namespace-and-run pair is
skipped. The cookie is cleared on sign-out. It never carries the run's goal
text or any credential. A header-mode console has no session key, so it has no
history list, and its detail page still works.

The run explorer links an ad-hoc run's row, source `adhoc`, to its
contribution status page, pinned to the namespace the row names. The console's
other boundaries still hold: it uses the standard library and the shared
standard-library-only `internal/sourceoffer` helper, never talks to Kubernetes,
and reads tokens only from mounted files. Its only client-side scripts are the
vendored shared theme controller and a small switch that calls it; see
[Misospace design system](./misospace-ui.md).

## Headless Courier is preserved

The console block is additive. With `operatorConsole.enabled=false` (the
default) the chart renders exactly what it rendered before: one manager
Deployment, no console Service, no secret mounts, no new flags. Headless
deployments — operators driving Courier through `kubectl` and forge reviews —
change nothing.

## Theme

The console adopts the shared Misospace design system. It loads the vendored
tokens, primitives, and theme controller as same-origin files, and the nav
carries one compact theme control that cycles light → dark → system, so every
preference stays reachable. The shared controller is the only
theme preference writer; the preference persists in the browser and survives
sign-out, because it is not auth state. See
[Misospace design system](./misospace-ui.md) for the pin, the update and
verify commands, and the served-file allowlist.

## Non-goals

The console includes no frontend framework or Ingress. It reads the read API
and submits contributions. It records guarded retry and soft-stop requests
through the operator actions API. It cannot edit arbitrary Kubernetes
resources, delete runs, or merge pull requests.
