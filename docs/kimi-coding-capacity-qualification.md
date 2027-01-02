# Kimi Coding subscription capacity observation (#986)

Feasibility note for [#986](https://github.com/misospace/courier/issues/986).
The issue asks whether Kimi Code exposes a supported, machine-readable,
non-inference interface for the remaining allowance of a Kimi Code
subscription. It also asks for the authentication method, the applicable
region and plan, the reset windows, and the boundary between included
allowance and paid Extra Usage.

## Verdict

Negative. Do not implement the adapter now. No officially documented
non-inference endpoint reports the remaining Kimi Code subscription allowance
with a supported authentication contract. The official documentation describes
`/usage` only as an interactive Kimi Code CLI command. It documents the public
API surface for third-party tools as inference endpoints only.

The official Kimi Code client does call `GET <managed-base>/usages`, but that
call uses the managed account's OAuth access token. It does not use a Kimi Code
API key. API-key access to this endpoint is an open policy and contract
question in
[MoonshotAI/kimi-code#2937](https://github.com/MoonshotAI/kimi-code/issues/2937).
The endpoint also has open reports of zeroed and contradictory quota values,
and it does not expose the shared monthly membership quota. Per the #986
done-condition, this note records the evidence and no adapter is shipped. No
`kimi` provider exists in `internal/extcap`, and the chart, CRD, and
configuration surface are unchanged.

## Official documentation reviewed

Reviewed on 2027-01-01:

- [Kimi Code Overview](https://www.kimi.com/code/docs/en/) documents third-party
  API access. It lists only inference protocols, base URLs, and endpoints:
  `/chat/completions`, `/responses`, and `/messages`. It does not document a
  quota endpoint or a quota response schema.
- [FAQ](https://www.kimi.com/code/docs/en/kimi-code/faq.html) tells users to
  run `/usage` to view quota and membership status. It separates Kimi Code
  membership keys and base URLs from Kimi Open Platform pay-as-you-go keys and
  base URLs.
- [Membership Benefits](https://www.kimi.com/code/docs/en/kimi-code/membership.html)
  and the [Help Center version](https://www.kimi.com/en/help/kimi-code/benefits)
  describe the shared membership quota. The quota is shared by the CLI, VS
  Code, Desktop, and third-party tools. The current notice says the weekly
  quota limit is removed for legacy and new plans, and that only the rolling
  5-hour rate window applies. The same page says the monthly total quota is
  shared across Kimi membership benefits. It says monthly usage is visible on
  the subscription page or in the Kimi Code Console. It also describes Extra
  Usage as a paid balance that takes over after the subscription quota is
  exhausted.
- [Slash Commands](https://www.kimi.com/code/docs/en/kimi-code-cli/reference/slash-commands.html)
  lists `/usage` as an interactive TUI command that shows token usage, context
  consumption, and quota information. It says Kimi Code login uses the OAuth
  device-code flow, while Kimi Platform login uses an API key.
- [Environment variables](https://www.kimi.com/code/docs/en/kimi-code-cli/configuration/env-vars.html)
  states that `KIMI_CODE_BASE_URL` is the OAuth-managed service base URL, and
  `KIMI_BASE_URL` is a direct API-key base URL. It calls these two distinct
  variables.

The public documentation does not name `/coding/v1/usages`. It does not define
its fields, its authentication method for API keys, its reset fields, or its
entitlement scope. It does not document any JSON or machine-readable output for
`/usage`.

## Authentication and entitlement scope

Kimi Code has three separate balance concepts:

- The included subscription allowance. The membership benefits page describes a
  shared quota with a rolling 5-hour rate window and a shared monthly total
  quota.
- Extra Usage. This is a paid credit balance. Kimi Code deducts it only after
  the subscription quota is exhausted. A non-zero Extra Usage balance or a
  successful request does not show fresh subscription headroom.
- Kimi Open Platform. This is a separate pay-as-you-go product. Its API keys
  and base URLs are not interchangeable with Kimi Code keys and base URLs.

The official Kimi Code login flow for the managed service is an OAuth
device-code flow. The official usage read uses the resulting OAuth access
token. The public API-key flow for third-party tools is documented for model
inference. The documentation does not state that a Kimi Code subscription API
key can call a quota endpoint, and it does not state the entitlement rules for
such a call.

## Why the client usage endpoint does not qualify

The official Kimi Code repository contains a usage reader at
`packages/account/src/managed-usage.ts`. It calls
`GET https://api.kimi.com/coding/v1/usages` by default, with
`https://api.kimi.ai/coding/v1/usages` as the global origin. The reader is
part of the managed OAuth account toolkit. Its request sends
`Authorization: Bearer <accessToken>`, and the token comes from the managed
OAuth session. The source has no API-key path for this read.

The endpoint has open correctness reports in the official repository:

- [MoonshotAI/kimi-code#3908](https://github.com/MoonshotAI/kimi-code/issues/3908)
  reports that `usages.limit_5h.used_ratio` and `usages.limit_7d.used_ratio`
  return zero during heavy usage on some accounts. The same response has
  non-zero enforced counters in `limits[].detail` and `usage`. The official CLI
  `/usage` panel reads the zeroed summary fields and shows incorrect values.
- [MoonshotAI/kimi-code#3951](https://github.com/MoonshotAI/kimi-code/issues/3951)
  reports a response where `usages.limit_7d.used_ratio` is `0` while the
  weekly quota is exhausted and inference returns a 403 error. The same payload
  has contradictory views of the same window.
- [MoonshotAI/kimi-code#4046](https://github.com/MoonshotAI/kimi-code/issues/4046)
  reports that `/coding/v1/usages` exposes only `limit_5h` and `limit_7d` for
  legacy monthly-billing plans. It does not expose the shared monthly pool
  (`monthTotal` and `monthCode`). The issue notes that reaching the monthly
  pool freezes Kimi Code quota. A 5-hour or 7-day reading can therefore show
  headroom while the shared monthly allowance is exhausted.
- [MoonshotAI/kimi-code#1569](https://github.com/MoonshotAI/kimi-code/issues/1569)
  reports that the `totalQuota` field always returns `99`.

The official client schema marks the quota entries as optional and accepts an
empty usage object. A response with missing or contradictory fields cannot
prove remaining subscription allowance. An adapter that reads this endpoint
would either fail closed on many valid accounts or report false headroom.

[MoonshotAI/kimi-code#2937](https://github.com/MoonshotAI/kimi-code/issues/2937)
asks the vendor to clarify whether a user's Kimi Code API key may call
`/coding/v1/usages`, whether the endpoint exposes a supported response schema,
and what refresh policy applies to third-party tools. The issue remains open
with no vendor answer. The public documentation also warns that tampering with
the client identifier (`User-Agent`) violates the terms and can suspend
membership benefits. The third-party clients that currently read this endpoint
present a Kimi Code CLI user agent or other first-party identity. Courier must
not copy that behavior.

## Candidate observation surfaces

| Candidate | What it is | Why it fails qualification |
| --- | --- | --- |
| `GET https://api.kimi.com/coding/v1/usages` and `GET https://api.kimi.ai/coding/v1/usages` | Internal managed-client endpoint used by the official Kimi Code client | Not in public API documentation. Official source uses an OAuth access token, not an API key. API-key access is unconfirmed (#2937). Open defects report zeroed and contradictory values (#3908, #3951), and the shared monthly quota is absent (#4046). It needs a session credential or an unsupported API-key use. |
| Kimi Code CLI `/usage` | Interactive TUI slash command | Not a machine-readable API. It needs an interactive client and OAuth login. The documentation defines no JSON output or stable contract. |
| Local `kimi web` daemon `GET /api/v1/oauth/usage` | Local daemon endpoint named in #4046 | It needs a local `kimi web` service and an OAuth device-code session credential. It is not a documented headless contract. The issue forbids extra services and session credential reuse. |
| Kimi Code Console and membership Subscription page | Web pages that show quota and Extra Usage | Browser scraping and session-cookie reuse are forbidden. The pages are not a machine-readable contract. |
| Kimi Open Platform account APIs | Pay-as-you-go billing and balance surface | A different product with different keys and base URLs. A paid balance is not subscription headroom. |
| Inference request or response headers | A model call on the coding API | Inference probes are forbidden. A successful request, including one paid from Extra Usage, does not prove fresh subscription headroom. |

## Sanitized source evidence

The excerpts below come from the official
[`MoonshotAI/kimi-code`](https://github.com/MoonshotAI/kimi-code) repository at
commit `e8e1daa3a5aee85b9a67415ffece9e7e5adab7d4` (2026-12-31). They contain no
credentials and no live account data.

`packages/account/src/managed-usage.ts`:

```ts
export const DEFAULT_KIMI_CODE_BASE_URL = 'https://api.kimi.com/coding/v1';
export const GLOBAL_KIMI_CODE_BASE_URL = 'https://api.kimi.ai/coding/v1';

export function kimiCodeUsageUrl(): string {
  return `${kimiCodeBaseUrl()}/usages`;
}
```

```ts
export const managedQuotaUsagesSchema = z.object({
  limit5h: managedQuotaEntrySchema.optional(),
  limit7d: managedQuotaEntrySchema.optional(),
  monthTotal: managedQuotaEntrySchema.optional(),
  monthCode: managedQuotaEntrySchema.optional(),
});
```

`packages/account/src/managed-fetch.ts`:

```ts
headers: {
  ...parseKimiCodeCustomHeaders(),
  ...opts.headers,
  Authorization: `Bearer ${accessToken}`,
  Accept: 'application/json',
},
```

`packages/account/src/toolkit.ts`:

```ts
async getManagedUsage(
  providerName?: string,
  options: {
    readonly oauthRef?: KimiOAuthTokenRef | undefined;
    readonly baseUrl?: string | undefined;
  } = {},
): Promise<AuthManagedUsageResult> {
  return this.withManagedAccessToken(providerName, options, async (accessToken) => {
    const result = await fetchManagedUsage(
      managedUsageUrl(options.baseUrl),
      accessToken,
      this.managedRequestInit(),
    );
```

`docs/en/reference/slash-commands.md`:

```markdown
| `/login` | — | Select an account or platform and log in: Kimi Code uses OAuth device-code flow; Kimi Platform uses API key login | No |
```

```markdown
| `/usage` | — | Show token usage, context consumption, and quota information | Yes |
```

`docs/en/configuration/env-vars.md`:

```markdown
`KIMI_CODE_BASE_URL` (OAuth-managed service, targeting `kimi.com`) and `KIMI_BASE_URL` (direct API key connection, targeting `moonshot.ai`) are two distinct variables.
```

A live end-to-end fixture is unavailable. The issue forbids live subscription
tests in CI, and this run had no Kimi Code subscription account. The verdict
rests on the public documentation, the official client source at the pinned
commit, and the open upstream issue reports above. Re-qualify against a live
account and a documented contract before implementing any adapter.

## Re-qualification conditions

Re-run this qualification if the vendor establishes a supported contract. A
qualifying contract must provide all of these items:

- A documented non-inference endpoint under the Kimi Code service, with a
  documented authentication method for a subscription credential that is not a
  browser cookie or an OAuth session token.
- A documented response schema for every meter that gates Kimi Code. This
  includes the rolling 5-hour window, the shared monthly membership total, and
  any plan-dependent weekly window. The schema must define used or remaining
  semantics and the reset time or reset cycle.
- A documented entitlement boundary that separates included subscription
  allowance from paid Extra Usage, inactive subscriptions, and Open Platform
  pay-as-you-go keys.
- Vendor resolution or documentation for the contradictory and zeroed quota
  responses (#3908, #3951), the missing monthly fields (#4046), and the
  third-party API-key policy (#2937).
- A policy statement that permits a third-party automation client to call the
  endpoint with its own identity.

If all conditions hold, implement a `kimi` provider through the existing
`internal/extcap` provider contract from #981, with reset semantics from the
#985 contract and sanitized fixtures for the failure cases in #986.
