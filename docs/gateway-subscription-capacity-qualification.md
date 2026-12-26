# Gateway-owned ChatGPT subscription capacity observation (#1101)

Feasibility note for [#1101](https://github.com/misospace/courier/issues/1101),
the follow-up to #985 / #1097. It asks whether a stock LiteLLM gateway exposes a
**supported, authenticated, zero-inference** endpoint or documented metric that
reveals the **real ChatGPT subscription remaining allowance** for the exact
account/workspace the gateway uses for inference — so Courier could gate a
capacity identity on subscription headroom without a second Codex instance, a
second OAuth login, copied credentials, Prometheus, or Dispatch.

## Verdict

**Negative. Do not implement; defer.** No stock supported non-inference endpoint
or metric exposes a ChatGPT subscription's remaining allowance. The gateway
tracks **spend and usage counters** and **operator-configured cost accounting**,
and it exposes **virtual-key budget / RPM / TPM limits** — but the subscription's
shared remaining allowance is not observable through any supported,
zero-inference, point-in-time read. Scope item 5 applies: this note records the
negative result and proposes an upstream feature request. No adapter is shipped
and no API is invented.

The supported path for direct ChatGPT subscription observation remains the
**Codex app-server provider** (#985 / #1097), which reads the account's rate
limits from a Codex app-server the operator runs. See
[Supported alternative](#supported-alternative-codex-app-server-985--1097).

## Gateway version qualified

Qualified against **stock LiteLLM `v1.115.1`**, the latest stable release at the
time of writing (PyPI and GitHub release, published 2026-12-25). Source inspected
at tag `v1.115.1`; the public documentation
([ChatGPT provider](https://docs.litellm.ai/docs/providers/chatgpt),
[subscription tutorial](https://docs.litellm.ai/docs/tutorials/openai_codex_byok),
last updated 2026-12-25) was cross-referenced. The docs annotate some features
with newer in-development version numbers; the route inventory, endpoint schemas,
and metric names qualified here are the stable-release surface an operator
deploys. **Re-qualify before implementing** if a future stable release adds a
subscription-headroom endpoint or metric.

## Qualification fixture (sanitized local evidence)

The qualification is **source-backed at the pinned tag `v1.115.1`**. The
sanitized local fixture for this note is the set of excerpts below, re-read
from `BerriAI/litellm` at tag `v1.115.1`; they contain no credentials and no
live account data.

A **live end-to-end fixture is explicitly unavailable**: no stock gateway
deployment bound to a real ChatGPT subscription account was available in the
qualification environment, and the issue forbids live subscriptions in CI. No
live capture of `/subscription_accounts/usage`, `/user/daily/activity`, or
response headers exists for this note. The negative verdict therefore rests on
the pinned source and documentation only; re-qualify against a live deployment
before implementing any adapter.

Sanitized excerpts (all at tag `v1.115.1`):

1. The native Codex passthrough route is closed to `models` and `responses`
   (`litellm/proxy/pass_through_endpoints/codex_passthrough_endpoints.py`):

   ```python
   @router.get("/backend-api/codex/{endpoint}", ...)
   @router.post("/backend-api/codex/{endpoint}", ...)
   async def codex_passthrough_route(
       endpoint: Literal["models", "responses"],
       ...
   ```

2. The subscription usage response models have no remaining, allowance,
   quota-window, or reset field
   (`litellm/types/proxy/management_endpoints/subscription_accounts.py`):

   ```python
   class SubscriptionAccountUsage(BaseModel):
       custom_llm_provider: str
       account_id: str | None
       deployments: tuple[str, ...]
       fee: LiteLLM_SubscriptionAccountTable | None
       billing_periods: tuple[BillingPeriod, ...]
       fixed_cost: float | None

   class SubscriptionUsageResponse(BaseModel):
       start_date: date
       end_date: date
       subscription_providers: tuple[str, ...]
       accounts: tuple[SubscriptionAccountUsage, ...]
   ```

3. The upstream integration test
   (`tests/integration/spend/test_chatgpt_subscription_usage.py`) asserts, after
   two `/v1/responses` calls on a deployment login, that the usage report shows
   two requests at zero spend and subscription-covered:

   ```python
   assert (totals.api_requests, totals.successful_requests, totals.failed_requests, totals.spend) == (2, 2, 0, 0)
   assert all(bucket.metadata.get("subscription_covered") is True for bucket in buckets)
   ```

   The same test refuses an `internal_user` key with `401` on both
   `POST /subscription_accounts/new` and `GET /subscription_accounts/usage`,
   confirming the surface is admin-only.

## Credential model and identity attribution

The gateway-owned subscription is a single, process-wide login, which is why no
per-caller headroom read is possible:

- A `chatgpt/` deployment authenticates with one `auth.json` in
  `CHATGPT_TOKEN_DIR`, set once for the whole proxy process. Every request to a
  `chatgpt/` model goes upstream with that file's access token and
  `ChatGPT-Account-Id`; LiteLLM **ignores any ChatGPT token the client sends**.
  Every key, user, and team calling a `chatgpt/` model therefore draws on the
  **same** ChatGPT account and workspace, and users cannot bring their own
  subscription through the provider. Serving several accounts takes one proxy
  deployment per account.
- Subscription requests have **no metered API price** by default: `chatgpt/`
  models are not in the cost map, so recorded spend is `$0` and `max_budget`
  limits never trigger. The documented way to cap usage is `rpm_limit` /
  `tpm_limit` on keys and teams — LiteLLM's own counters, not the subscription's
  allowance.
- The native Codex route (`/backend-api/codex`) is a **client-owned-token**
  passthrough: the client sends its ChatGPT bearer in `Authorization` and its
  LiteLLM key in `x-litellm-api-key`. It is a different credential path from the
  gateway-owned `auth.json` login, and it does not expose a headroom read either
  (below).

Because the allowance is shared across every caller of the one login, and because
the gateway never receives a per-account subscription quota from upstream, there
is nothing account-resolved for Courier to bind a capacity identity to.

## Candidate observation surfaces and why each fails

| Candidate | What it actually is | Why it fails qualification |
| --- | --- | --- |
| `chatgpt/` provider endpoints | Inference only: `/v1/responses`, `/v1/chat/completions` | No non-inference endpoint exists on the provider. |
| Native Codex passthrough `/backend-api/codex/{endpoint}` | `endpoint` is a closed `Literal["models", "responses"]` | Only the model catalog and inference are routable; no `usage`/`rate-limit`/`quota` endpoint can be reached. |
| `GET /subscription_accounts/usage` | Cost/billing accounting report over a date range | Reports spend/tokens/requests and operator-configured `fee`/`fixed_cost`; **no remaining/allowance/headroom field**. Historical, not a current read. |
| `GET /user/daily/activity` | Per-day, per-provider usage aggregation | Same category: cumulative `spend`/`tokens`/`requests` + `subscription_covered` flag; not remaining allowance. |
| Prometheus `litellm_remaining_*` metrics | LiteLLM virtual-key/team/user/org **budget** and RPM/TPM counters | Subscription traffic is `$0`, so budget metrics never deplete; RPM/TPM are LiteLLM's own limits, not the subscription's. No subscription-headroom metric exists. |
| Passive response headers (`llm_provider-*`) | Raw upstream headers attached to an inference response | Only arrive **with an inference response** (violates zero-inference); a last-seen snapshot, not an authoritative recovery read. |
| Third-party `GET /v1/chatgpt/usage`, `x-codex-*` headers | Not part of stock LiteLLM | Zero matches in the `BerriAI/litellm` source at `v1.115.1`. Out of scope (no third-party plugin/private fork). |
| Codex app-server rate-limit RPC | Separate supported observation (#985) | Not a gateway endpoint; it is the alternative path below, not a qualification of the gateway. |

### `chatgpt/` provider and native passthrough are inference-only

The `chatgpt/` provider documents its supported endpoints as `/responses` and
`/chat/completions` only. The native Codex passthrough registers a single route
whose `endpoint` parameter is typed `Literal["models", "responses"]`
(`litellm/proxy/pass_through_endpoints/codex_passthrough_endpoints.py` at
`v1.115.1`); any other path segment is not routable. Neither surface offers a
quota, usage, or rate-limit read. The proxy's route inventory
(`litellm/proxy/control_plane/proxy/dataplane_routes.json`) lists no
subscription-quota route; its only usage-adjacent management routes are the
cost-accounting `/subscription_accounts/*` and unrelated guardrail, memory, and
policy usage reports.

### `/subscription_accounts/usage` is cost accounting, not headroom

The closest-looking candidate is `GET /subscription_accounts/usage`. Its response
schema (`litellm/types/proxy/management_endpoints/subscription_accounts.py` at
`v1.115.1`) is reproduced in the
[qualification fixture](#qualification-fixture-sanitized-local-evidence); it has
no remaining, allowance, quota-window, or reset field.

The `fee`/`monthly_fee`/`fixed_cost` values are **operator-entered billing
costs** set through `POST /subscription_accounts/new` — not anything the gateway
learned from ChatGPT. The paired usage aggregation (`GET /user/daily/activity`)
returns per-day `spend`, `prompt_tokens`, `completion_tokens`, `api_requests`,
`successful_requests`, `failed_requests`, and a `subscription_covered` boolean.
Upstream's own integration test
(`tests/integration/spend/test_chatgpt_subscription_usage.py`) asserts exactly
this: after two `/v1/responses` calls on a deployment login, the report shows
`api_requests == 2`, `spend == 0`, and `subscription_covered is True`.

There is **no remaining-percentage, remaining-requests, quota-window, or reset
field** anywhere in this surface. It answers "what was spent/used in this date
range," never "how much allowance is left now." It is also an admin-only
management endpoint (an `internal_user` key is refused with 401), and it requires
a `start_date`/`end_date` range — the opposite of a point-in-time observation.
This is precisely the "virtual-key spend counter" the issue warns is *not* the
subscription's shared remaining allowance.

### Prometheus exports no subscription-headroom metric

LiteLLM's Prometheus surface (`litellm/integrations/prometheus.py` at
`v1.115.1`) is the `litellm_*` metric families. Every "remaining" metric in it is
a **LiteLLM budget or virtual-key counter**, not a subscription allowance:

- `litellm_remaining_api_key_budget_metric`,
  `litellm_remaining_team_budget_metric`, `litellm_remaining_user_budget_metric`,
  `litellm_remaining_org_budget_metric`, `litellm_remaining_customer_budget_metric`,
  `litellm_provider_remaining_budget_metric` — remaining **dollar budget**.
- `litellm_remaining_api_key_requests_for_model`,
  `litellm_remaining_api_key_tokens_for_model`,
  `litellm_remaining_requests_metric`, `litellm_remaining_tokens_metric` —
  remaining **RPM/TPM** against LiteLLM's own key/team limits.
- `litellm_*_budget_remaining_hours_metric` — hours until a **budget** window
  resets, not subscription quota.

Because `chatgpt/` traffic is recorded at `$0`, the `remaining_*_budget` metrics
do not deplete for subscription usage, and the RPM/TPM counters measure
LiteLLM's configured limits, not the ChatGPT plan's allowance. No metric names a
subscription, quota window, or remaining plan percentage. Courier's generic
`prometheus` provider (#982) therefore has **no suitable series to query** for
subscription headroom; documenting a Prometheus configuration would be
documenting a metric that does not exist.

### Passive headers are inference-bound and not a recovery read

The `chatgpt` responses transformation attaches upstream response headers via
`process_response_headers` (`litellm/litellm_core_utils/core_helpers.py` at
`v1.115.1`), which prefixes raw provider headers with `llm_provider-`. These
headers:

- arrive **only alongside an inference response** — observing them requires
  sending a real completion, which violates the zero-inference requirement and
  the issue's ban on inference probes;
- are a **last-seen snapshot** on one response, with no authoritative freshness
  or reset semantics, so they cannot drive threshold gating after admission
  stops;
- are not a **non-inference recovery read**. The issue is explicit that a
  last-seen snapshot is not reliable autonomous quota recovery.

The only Codex-specific header in the transformation is
`x-openai-internal-codex-responses-lite`, a **request** flag for responses-lite
mode — not a rate-limit or usage signal. The `x-codex-*` headers referenced by
the third-party plugin have zero matches in stock LiteLLM.

## Why the disallowed inferences are also out

For completeness, the issue forbids inferring quota from token counts, spend, or
HTTP 429, and forbids querying undocumented ChatGPT backend endpoints. None of
those is a supported observation surface, and Courier does not adopt them: the
gateway's spend is `$0` for subscription traffic, 429s are not a quota read, and
the `chatgpt.com/backend-api` endpoints the gateway forwards to are private and
undocumented for quota purposes.

## Supported alternative: Codex app-server (#985 / #1097)

The supported way to observe a ChatGPT subscription's remaining allowance is the
**`codex` extcap provider** (#985 / #1097), already shipped. It reads the
account's rate limits from a **Codex app-server** the operator runs, over a Unix
socket, using the app-server's supported rate-limits read
([OpenAI app-server docs](https://learn.chatgpt.com/docs/app-server)). That read
is authoritative, names the account, carries the Codex plan bucket's quota
windows and spend cap with reset times, and fails closed on missing/stale/mismatched
data. It is independent of any gateway: Courier does not sign in to ChatGPT, and
the app-server holds the sign-in. Operators who already route subscription
inference through a gateway but want headroom gating run the app-server alongside
it; this note does not replace or duplicate that path.

## Proposed upstream feature request

If the LiteLLM project is asked to close this gap, the smallest contract that
would pass Courier's qualification is:

1. **A supported, authenticated, zero-inference endpoint** on the gateway-owned
   `chatgpt/` provider (or a documented metric) that returns the **remaining
   allowance** of the one subscription login — e.g. remaining percentage(s) per
   quota window and/or the spend cap, with the **reset time** for each window.
2. **Identity attribution**: the reading names the ChatGPT account/workspace it
   belongs to (the `account_id` from `auth.json`), so a check can pin it and a
   reading for another account fails closed.
3. **Freshness semantics**: the response carries an observation age or server
   timestamp, and the read is safe to repeat on a poll (no side effects, no
   inference), so Courier can gate on it and recover after admission stops.
4. **Exhaustion/reset semantics**: a reached limit and a reached spend cap
   report no remaining allowance; a stale or missing window fails closed.
5. **Least privilege**: an authenticated read scoped to the subscription account,
   with no secret leakage and bounded I/O.

Until such a contract exists and is documented, Courier ships no gateway
subscription adapter.

## Re-qualification triggers

Revisit this note — and only then consider an adapter — when any of these holds:

- A stock LiteLLM stable release documents a non-inference subscription-headroom
  endpoint or metric (re-run this qualification at that exact version).
- LiteLLM adopts the upstream feature request above with a documented contract.
- A gateway other than LiteLLM publishes a documented, supported subscription
  headroom contract (treated as an optional equivalent, never a requirement).

## Non-goals

- No new `internal/extcap/providers.go` entry, no adapter, no arbitrary JSONPath
  or command interface.
- No reading or copying of gateway auth files, no duplicated refresh ownership,
  no reuse of gateway master credentials, no undocumented ChatGPT backend calls,
  no inference probes, no quota inferred from spend/tokens/429, and no dependence
  on a third-party plugin or private fork.
- No change to existing inference routes, no live subscriptions in CI, no
  Dispatch dependency.
- This note does not gate or replace the Codex app-server provider; it records
  that the gateway-owned path is not observable today.
