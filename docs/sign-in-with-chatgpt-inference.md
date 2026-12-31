# Optional native Sign in with ChatGPT inference for standalone Courier

Status: design only. This document opens no implementation child issues and changes no production code, no API, no CRD, and no Helm chart. It implements no native OAuth in #1097 or here.

## 1. Summary and recommendation

The recommendation is a conditional go for a narrow, opt-in, standalone inference path.

The path calls the documented public OpenAI Responses API at `https://api.openai.com/v1/responses`. An operator-managed credential helper holds the Sign in with ChatGPT (SIWC) credential record and the rotating refresh token outside run pods and worker pods. Trusted control receives only a short-lived access token through a protected file, secret, or helper path.

Four things are a no-go.

- No embedded OAuth flow inside coordinator pods or control pods. A control pod holds the model credential today and it runs model-authored plans, so a refresh token and a browser-based authorization ceremony inside that pod widen the blast radius of a compromise.
- No Codex CLI and no Codex app-server as the inference transport or as the agent loop. The app-server owns its own local tools and agent loop, and its RPC inputs do not accept arbitrary Responses parameters. Courier's coordinator needs a flat trusted tool declaration and a trusted tool loop that the harness owns.
- No undocumented or private ChatGPT backend. The SIWC documentation says to use the public Responses endpoint and to not point at ChatGPT `backend-api` endpoints.
- No reverse-engineered protocol. Every interface comes from a public OpenAI document.

The existing Codex app-server capacity observation from #985 and #1097 stays separate and optional. It reads an allowance, and it does not carry inference.

The default path does not change. LiteLLM and the OpenAI-compatible Chat Completions transport remain the default, the Anthropic Messages transport stays as it is, and the new path is opt-in per deployment and per lane. It needs no Dispatch dependency and no change elsewhere.

Five qualification gates stand between this design and an implementation issue.

1. Terms and deployment coverage. ChatGPT-plan usage is for open-source or locally hosted applications. Paid or remotely hosted applications need the interest form, so a hosted or multi-tenant Courier needs written provider approval. No shared account across tenants, and the path is never on by default.
2. Tool-call and streaming contract. A documented SIWC tool-call shape and streaming contract must support Courier's flat trusted tool declarations and the harness tool loop. The SIWC preview limitations group supported function and custom tools in namespaces or in `additional_tools` input items, while the general Responses documentation shows top-level function tools. Make sure that the gap is closed against official documentation and fixtures first.
3. Credential and refresh design passes security review. The refresh token, the ID token, the client ID, and the host ID stay in the operator-owned helper. Refresh is serialized. Storage is atomic and mode 0600. Workers never see a credential. Per-run trusted control receives only a short-lived access token with a documented one-hour lifetime. The design also carries each refresh to a running control process, which reloads the token without a restart, and it handles expiry and revocation during a run. The design handles a rotating refresh token, an `invalid_grant` or revoked refresh error, a disconnect, a revocation endpoint, and OIDC back-channel logout and account security notification requirements. A missing public HTTPS logout endpoint is a blocker.
4. Enforced network egress. Egress to `https://api.openai.com`, and to the auth, token, and JWKS endpoints when the helper refreshes in the cluster, must fit Courier's NetworkPolicy and deny-probe model. A bearer must never go to an unreviewed proxy and must never follow a redirect. Vanilla NetworkPolicy cannot name a DNS host, so the design calls for an operator-supplied egress path or proxy, or a CNI FQDN policy, and it fails closed without one.
5. Documented usage and error mapping is implementable without guessing. The design below states the request constraints, the terminal stream event, the failure events, the documented error codes, and the usage fields, and each must come from the documented schema.

## 2. The current native model transport and the coordinator tool loop

`ModelTransport` in `internal/harness/transport.go:19` is the harness model boundary, with `StreamChat` at `internal/harness/transport.go:25` and `ModelInputLimit` at `internal/harness/transport.go:30`. A transport owns its provider wire format, and that format never rises above this interface.

The wire names are `openai` and `anthropic` at `internal/harness/transport.go:40` and `internal/harness/transport.go:45`. `ParseWire` at `internal/harness/transport.go:52` maps an empty declaration to `openai` and fails closed on an unknown value, and `NewModelTransport` at `internal/harness/transport.go:96` never falls back to another format. The default `openai` transport is the LiteLLM and OpenAI-compatible Chat Completions surface, and `Gateway` at `internal/harness/gateway.go:26` is its type. `post` at `internal/harness/gateway.go:292` sends the request to `BaseURL + "/chat/completions"`, and `gatewayModelID` at `internal/harness/gateway.go:172` sends the model half of a `provider/model` binding.

`StreamChat` at `internal/harness/gateway.go:232` normalizes the provider stream through `normalizeStream` at `internal/harness/gateway.go:821`. The normalizer turns `choices[].delta.content` into `KindDelta` events, assembles `choices[].delta.tool_calls` by index, and emits complete `KindToolRequest` events only after the whole stream is read. A `tool_calls` finish reason ends the turn with the assembled requests, and any other finish reason ends it with `KindFinal`. The transport asks for the usage report with the `include_usage` stream option, and it retries once without it when the provider rejects the request.

`AnthropicTransport` at `internal/harness/gateway_anthropic.go:27` is the precedent for a provider-native wire format. It maps messages, tools, and stop reasons into the same event vocabulary, and it carries provider-native thinking blocks through `Event.Blocks` so continuation keeps provider semantics. The event vocabulary is closed: `EventKind` lives at `internal/harness/events.go:23`, `Usage` at `internal/harness/events.go:81`, and `Event` at `internal/harness/events.go:119` define the fields above the transport, and usage records an explicit absence when the provider said nothing.

The coordinator tool loop runs in trusted control. `Session.Turn` at `internal/harness/session.go:320` sends one turn and retries transient gateway failures up to `maxStreamRetries` at `internal/harness/session.go:195`. `pump` at `internal/harness/coordinator.go:854` consumes the normalized events, runs each requested tool through `runTool` at `internal/harness/coordinator.go:1586`, and appends the assistant message and the tool results to the transcript. `runShell` at `internal/harness/coordinator.go:1638`, `runDelegate` at `internal/harness/coordinator.go:1716`, and `runForge` at `internal/harness/coordinator.go:2015` are trusted control paths, so the model names a tool and trusted control decides what runs it.

## 3. The SIWC documented interface and the Chat Completions transport

The SIWC documentation describes a direct inference path that differs from the current transport in every layer.

| Aspect | Current OpenAI-compatible transport | SIWC documented Responses interface |
|---|---|---|
| Endpoint | `BaseURL + "/chat/completions"` at `internal/harness/gateway.go:306` | `POST https://api.openai.com/v1/responses` |
| Credential | Mounted key file read by `gatewayKey` at `cmd/courier-control/main.go:1546` | Bearer SIWC access token |
| Transcript field | `messages` array | `input` array |
| System material | A `system` role message inside `messages` | `instructions` or a `developer` message only. A `system` role item is rejected |
| Stream flag | `stream: true` with `stream_options.include_usage` | `stream: true` and `store: false` are required |
| Tool declaration | Top-level `tools` array of `{"type":"function"}` objects at `internal/harness/gateway.go:206` | Grouped in namespaces or in `additional_tools` input items, while the general Responses documentation shows top-level function tools. Q1 |
| Stream events | `choices[]` deltas and a `finish_reason` | Typed events. Success needs the terminal `response.completed` event. `response.failed`, `response.incomplete`, `error`, and an interrupted stream are separate outcomes |
| Reasoning | Not represented on this transport | The Responses API carries reasoning content. Its rendering into the harness vocabulary is Q2 |
| Usage and spend | `prompt_tokens`, `completion_tokens`, a cached subset, a gateway `cost` at `internal/harness/gateway.go:663` | The fields must be read from the documented Responses schema. No `cost` field is documented for SIWC, so `SpendUSD` stays an explicit absence. Q3 |
| Model discovery and context limits | Gateway `/model/info` metadata read by `modelInfoInputLimit` at `internal/harness/gateway.go:396` | The documented `/v1/models` slug identifies a model. Whether it reports an input limit is Q4 |
| Error body | An `error` object with a `code` and a `type`, read by `structuredErrorSignal` at `internal/harness/availability.go:282` | A pre-stream direct admission rejection can return `{"detail":"..."}` with no stable code. Q5 |

A Responses streaming request for this path must carry `store: false`, `stream: true`, and an `input` array, and it must put system material in `instructions` or a `developer` message. The SIWC preview forbids a long list of fields over HTTP, including `background`, `conversation`, `max_output_tokens`, `max_tool_calls`, `metadata`, `moderation`, `multi_agent`, `prompt`, `prompt_cache_retention`, `safety_identifier`, `temperature`, `top_logprobs`, `top_p`, `truncation`, `user`, and `previous_response_id`. The transport therefore sends no output bound, no temperature, and no conversation identifier. That constrains the harness, because `ChatRequest.MaxTokens` at `internal/harness/gateway.go:162` is the lane's output reservation.

The preview has support limits beyond the request shape. Model choice is an account-specific catalog from `GET /v1/models`, not a global list. Plus usage is shared across apps in a five-hour total, so one deployment's use can consume the same account's allowance in another app. The documentation provides no inference-side subscription-headroom poll, and it does not notify the tool when a user disconnects. The design does not assume broader capacity, a dedicated allowance, or an automatic recovery signal.

The documented SIWC error codes map onto the existing fixed classes in `internal/harness/availability.go:24`. Only documented codes are classified, and no body is retained.

| Documented SIWC code | Status | Courier availability class |
|---|---|---|
| `subscription_sharing_usage_limit_exceeded` | 429 | `allowance-exhausted` |
| `subscription_sharing_usage_unavailable` | 503 | `provider-unavailable` |
| `subscription_sharing_user_not_eligible` | 403 | `authentication-failed` |
| `subscription_sharing_unsupported_capability` | 400 | `request-rejected` |
| `subscription_sharing_route_not_supported` | 403 | `authentication-failed` |
| `subscription_sharing_invalid_user` | 401 | `authentication-failed` |
| `subscription_sharing_user_unavailable` | 503 | `provider-unavailable` |
| `chatpass_v2_scope_not_authorized` | 403 | `authentication-failed` |
| `chatpass_v2_invalid_authorization_context` | 403 | `authentication-failed` |

The 401 and 403 classes are a proposal. The existing classifier maps 401 and 403 to `authentication-failed` at `internal/harness/availability.go:209`, and a deployment adds the SIWC codes to the provider-neutral exhaustion set at `internal/harness/availability.go:82`. A pre-stream rejection with only `{"detail":"..."}` has no stable code, so it stays `unknown` unless the status places it.

`subscription_sharing_usage_limit_exceeded` permits only the existing recoverable exhaustion path. The documentation says not to assume that the entire plan is empty, not to infer a reset time from this code alone, and that an app-specific limit can also apply. The design carries no invented reset time or percent headroom. A generic 429 stays `transient-rate-limit`. A confirmed usage-limit code must not become a subscription percentage or a recovery estimate from the capacity observer.

Five items are qualification questions, not assumptions, and each must be answered from official documentation or a recorded fixture before any implementation issue opens. Q1 asks whether the documented SIWC tool-call shape carries a top-level flat function tool that matches `ToolDef` at `internal/harness/gateway.go:140`, because the preview limitations and the general Responses documentation disagree on the surface. Q2 asks how a reasoning item reaches the harness, and the answer must keep reasoning out of `KindDelta`. Q3 asks what usage fields the stream carries and whether any names a price. Q4 asks whether `/v1/models` reports a per-model input limit. Q5 asks whether a documented stable code exists for a pre-stream direct admission rejection.

## 4. Auth and transport reuse analysis

The Codex CLI is a standalone application with its own agent loop and tool surface. Courier's coordinator needs to drive a fixed, trusted tool declaration and a trusted tool loop, and a CLI does not expose that seam.

The Codex app-server documents a stdio configuration with `model_provider=openai_chatgpt_plan`, `base_url=https://api.openai.com/v1`, `env_key=ACCESS_TOKEN`, `wire_api=responses`, `requires_openai_auth=false`, and `supports_websockets=false`, and it documents thread and turn RPC. Two documented facts rule it out as an inference transport for Courier. The app-server owns its own local tools and agent loop, and its RPC inputs do not accept arbitrary Responses parameters. A third cost is separate: token renewal requires a restart and a `thread/resume`, so the transport does not fit a continuous turn loop.

Courier already uses the app-server for something else, and that use stays. The `codex` provider in `internal/extcap/codex.go:67` talks to an operator-run app-server over a Unix-socket WebSocket, sends `initialize`, `initialized`, and `account/rateLimits/read`, and reads `rateLimits`, `rateLimitsByLimitId`, `ordinaryUsageAllowed`, and `accountId`. `internal/extcap/providers.go:68` sets `unixSocketEndpoint`, `forbidsCredential`, and `requiresAccountID` for it, and `internal/extcap/config.go:160` rejects a credential for it. The provider holds no secret, because the socket file is the whole capability. It reads an allowance and never reaches control or worker pods.

An embedded OAuth flow inside the control pod is a no-go for the reasons in section 1. It also breaks a property Courier already has. The model gateway key reaches trusted control as a mounted file, and the control pod reads it from that file at `cmd/courier-control/main.go:1546`. A browser-based authorization ceremony has no place in an unattended pod, and the refresh token it mints has a thirty-day life and a rotation rule that needs an owner.

The operator-managed credential helper is the recommendation. It owns the SIWC credential record and the refresh token. It performs the authorization ceremony once, outside the cluster, refreshes the token on a schedule it controls, and writes the result atomically with mode 0600. Trusted control reads only the access token. The self-hosted VM documentation describes the same flow, so the operator completes OAuth locally, transfers the protected credential file over a secure channel, preserves the host ID, and lets the VM manage refreshes. This is the documented headless provisioning path for a remote host. The helper is the single writer for the credential record. A deployment runs one active helper with a lease or lock, and every other replica must fail closed rather than start a second refresher. On restart, the helper reloads the latest record before any refresh, so it never reuses a superseded refresh token. A manager-side credential owner that issues short-lived access tokens does not broaden worker privileges because the worker still receives no token and cannot reach the helper.

Native harness delegation already works over any `ModelTransport`, so this path does not change delegation, budgets, or scheduling. The credential record is separate from every LiteLLM gateway key and from any OpenClaw or Codex credential store. The design does not import, copy, or reuse those stores, and it adds no generic OAuth framework, public proxy, compulsory app-server runtime, speculative provider abstraction, or duplicate scheduler.

| Option | Credential location | Agent loop owner | Wire surface Courier can use | Verdict |
|---|---|---|---|---|
| Codex CLI | CLI process | CLI | None documented for a flat trusted tool set | No-go |
| Codex app-server | Operator-run app-server, Unix socket | App-server | Thread and turn RPC without arbitrary Responses parameters | No-go for inference. Existing capacity observation stays |
| Embedded OAuth in control pod | Control pod | Harness | Documented Responses API | No-go |
| Operator-managed credential helper | Operator-owned helper, outside run pods | Harness | Documented Responses API | Recommended, conditional on the gates |

The terms posture matters as much as the mechanics. A hosted or multi-tenant Courier is a paid, remotely hosted application, so it needs written provider approval. The helper model does not change that requirement. It makes the approval question explicit, and it keeps the shared-account question answerable.

## 5. Proposed optional configuration

Every name in this section is a design proposal. None of it exists today, and the API, the CRD, and the chart stay untouched in this phase.

The new path is off by default, and a deployment that configures nothing keeps the current LiteLLM and Anthropic Messages paths.

The proposed lane-level switch is a new `LaneProfile.spec.transport` value. The enum today carries `openai` and `anthropic` at `api/v1alpha1/laneprofile_types.go:73`, and the proposed value is `siwc`. The lane declares its wire format explicitly, and the value is never inferred from a model name. `ParseWire` at `internal/harness/transport.go:52` fails closed on an unknown value.

The proposed deployment-level configuration block is a `secure.siwc` block in `charts/courier/values.yaml`, in the same style as `secure.modelGateway` at `charts/courier/values.yaml:370`. It carries the base URL, which defaults to `https://api.openai.com/v1`, the credential Secret reference, the token projection path, and the egress configuration. An unset block renders nothing.

The proposed transport reads the access token from a file, mounted the way the gateway key is mounted today. `ControlPod` at `internal/topology/render.go:938` mounts the per-run gateway key Secret as a read-only file in trusted control only. The SIWC path proposes the same mounting for the access token, in its own per-run Secret so that the two keys never share an object. The copy pattern cannot be reused as is. `ensureGatewayKeyCopy` at `internal/controller/secure_launcher.go:555` returns without updating an existing per-run Secret, and the control process reads its gateway key once at startup through `gatewayKey` at `cmd/courier-control/main.go:1546`. Those two properties are correct for the static gateway key, but the access token rotates with a documented one-hour lifetime. The design therefore adds an update leg to the copy and a reload leg to the transport. Section 6 describes the propagation, the reload, and the handling of expiry and revocation during a run.

The proposed model identifier is the slug from the documented `/v1/models` surface. `gatewayModelID` at `internal/harness/gateway.go:172` sends the model half of a `provider/model` binding, so a lane that binds `openai/gpt-5` sends `gpt-5`. The binding identity in telemetry and in the model surface stays the configured pair.

There is no fallback. The path never silently switches to an API key, to LiteLLM, or to another billing arrangement. A missing credential, an expired credential, or an unavailable endpoint ends the turn through the normal failure path. The path is standalone and needs no Dispatch grant.

## 6. Security and threat model

The assets are the SIWC access token, the SIWC refresh token, the SIWC ID token, the SIWC client ID, and the SIWC host ID. The access token is short-lived, and the refresh token is long-lived and rotates. The ID token identifies the account and validates against the OpenAI JWKS with the issuer `https://auth.openai.com`, and the client ID and host ID identify the registration. The trust boundaries are the operator and the helper, the manager, trusted control, the broker, the untrusted worker, and the model prompt and tool output.

The operator and the helper are the only holders of the refresh token. The SIWC documentation requires protected runtime storage, mode 0600, no logging, no URLs, and no browser storage, and it requires a serialized refresh. Trusted control holds the access token only, and the harness never reads the refresh token. The helper retains the credential record across restart, serializes refresh under one writer lease or compare-and-swap on the stored record, and replaces the access token, expiry, granted scopes, and rotating refresh token together. A replica that loses the writer lease must not refresh.

The worker holds no model credential of any kind. This is the property the design protects hardest. The worker already holds no secret, no service-account token, and no signing key, and it has no DNS egress. The access token must not appear in the worker pod spec, the worker environment, a worker file, a worker command line, a worker log, or a payload the worker can read. The helper stays outside the run pods, or it serves the token over a protected path the worker cannot reach.

The model prompt and the model tool output are an untrusted channel, so a token that reaches either one is a leaked token. The access token must stay out of the prompt, the transcript, the event details, the analytics, and support transcripts. It must also stay out of Kubernetes custom resources, annotations, checkpoints, and the read API. The refresh token, ID token, client ID, and host ID have the same rule. None of these values may reuse a LiteLLM or OpenClaw credential store.

Refresh is serialized and rotating. A refresh replaces the refresh token, and the helper writes the replacement atomically with mode 0600 before it uses the new token. Two concurrent refreshes must not happen, because the second presents a token the provider already replaced. The helper also handles `invalid_grant` and a revoked refresh error as a configuration fault instead of retrying.

Revocation and disconnect are separate paths. A user who disconnects the account, a revoked refresh token, and an OIDC back-channel logout all have to reach the helper and stop the access. A back-channel logout needs a public HTTPS endpoint the provider can reach, and if none is available, the design cannot satisfy the logout requirement. Account security notification requirements apply too. Without a public logout endpoint, the helper still stops requests when a refresh or inference confirms invalidation, and the operator uses the documented revocation endpoint during sign-out. Reauthentication after an unusable refresh token uses the saved issued client ID and host ID, and it must validate the new ID token before it replaces the record.

Refresh propagation and reload during a run. A running trusted control must present a non-expired, non-revoked access token for the whole life of the run. The helper remains the single writer of the credential record and replaces the access token, the expiry, the granted scopes, and the rotating refresh token together on each refresh. The manager copies the current access token from the helper's record into each active run's per-run Secret during reconciliation and updates that Secret when the value differs. The copy mirrors the one `ensureGatewayKeyCopy` at `internal/controller/secure_launcher.go:555` performs from a deployment-level Secret, but with an update leg instead of an early return. The manager only moves values between Secrets and never logs them, the same property the gateway key copy has. The Secret volume mount propagates the new value to the mounted file eventually, without a pod restart. The SIWC transport re-reads the projected file when the cached token reaches its expiry margin and once after an authentication-failed response, so a running control process picks up the refreshed token without a restart. It never sends a token past its documented expiry and it never falls back to another credential.

Expiry and revocation during a run. If the file still holds an expired token when the transport checks it, the turn ends through the normal failure path and the run's normal retry handling applies. A provider-side revocation arrives as a 401 with a documented code, which the table in section 3 maps to `authentication-failed`, and the transport re-reads the file once before it fails the turn. A helper-side revocation, an `invalid_grant` or a revoked refresh token, is a configuration fault: the helper stops issuing tokens and marks the record unusable, the per-run Secret carries no usable token, and control fails turns through the normal path until the operator reauthenticates through the path described above. A control pod restart re-reads the file at startup like today. That remains a recovery path, but a refresh never requires one.

Redaction and logging follow the existing rules. `internal/log/redact.go:38` registers literal secrets and secret-shaped environment names such as `*TOKEN`, `*SECRET`, `*API_KEY`, and `*KEY`, and it carries defensive patterns for URL userinfo, authorization headers, and credential query parameters. `terminationRedactor` at `cmd/courier-control/main.go:122` registers only environment-shaped secrets. The gateway key reaches control as a file and not as an environment value, so a file-read token needs an explicit registration.

URL and header handling needs care. A token must never travel in a URL, with one documented exception. The `id_token_hint` value may go to the OpenAI authorize endpoint, and that URL must be redacted. A bearer goes in the `Authorization` header only, to the reviewed destination, and redirects must not reach an unreviewed host.

Command, environment, and file leakage are the remaining paths. `--executor-environment-secret` at `cmd/main.go:206` becomes an `envFrom` source at `internal/executor/pod.go:401`, and legacy coordinator pods are model-controlled, so that Secret becomes model-readable environment. The SIWC path must never use that seam, because a credential in an environment variable is a credential in the process table and in a `/proc` read.

The compromise scenario is a control pod that runs a model-authored plan. The loss bound depends on whether the attacker keeps access. If the attacker steals the access token but loses access to the pod, the loss stays inside that token's remaining life, at most one hour, and the operator revokes it. If the attacker keeps access to a compromised pod, the one-hour bound does not hold. The design projects each refreshed token into that pod's Secret, so the attacker can obtain successive tokens until the account or the projection is revoked. The bound there is detection and revocation time, not the token lifetime. A compromised control pod that holds the refresh token loses the account, and revocation may need the account owner. The residual risks stay. The operator and the helper hold a credential that a multi-tenant deployment must not share, so a hosted deployment needs an account-per-tenant model that this design does not settle. An eager NetworkPolicy probe proves that a path is closed, but it cannot prove that a privileged actor cannot mutate pods.

## 7. Compatibility with the current contracts

Model bindings and role models. `LaneProfile.spec.roles` at `api/v1alpha1/laneprofile_types.go:65` maps a role to a model identifier. `internal/executor/executor.go:64` carries the role bindings and `internal/executor/executor.go:68` carries the transport, `internal/executor/executor.go:875` passes the transport through verbatim, and `internal/executor/executor.go:916` renders it as `COURIER_GATEWAY_TRANSPORT`. A SIWC lane declares the same kind of pair, so no binding changes shape.

The model-surface digest changes. `assembleModelSurface` at `internal/harness/modelsurface.go:202` records the effective wire transport in the canonical encoding, so the digest moves when the lane switches transport.

Capability probes and context budgets. `probeModelBindings` at `internal/harness/capability.go:418` sends one cheap completion per bound model, and `probeModel` at `cmd/courier-control/main.go:1567` asks the model to reply with one word. A SIWC transport answers the same way. `probeContextBudgets` at `internal/harness/capability.go:500` reads the input limit through `ModelInputLimit`. If the documented `/v1/models` surface names no input limit, the transport returns an explicit error and the lane proceeds in the documented degraded state.

Capacity observation and exhaustion classification stay separate. The #985 Codex app-server check remains the only reader of a ChatGPT-plan allowance, and it stays opt-in. The SIWC transport does not read the app-server, and the app-server does not carry inference. The SIWC transport classifies only the documented codes from section 3, into the same fixed `ProviderAvailability` classes at `internal/harness/availability.go:182` and `internal/harness/availability.go:433`. It does not derive a percent headroom from a 429 or an authentication error, and it does not open a second admission observer. The inference path does not require the #985 check, and the #985 check does not require inference.

The gateway Secret projection and the NetworkPolicy change in one specific way. `GatewaySecret` at `internal/topology/render.go:429` renders the per-run copy of the deployment's model-gateway key, and only trusted control mounts it. A SIWC access token needs the same mounting, and it needs its own Secret so that the two keys never share an object. The copy differs, because the gateway key is static while the access token rotates: the per-run Secret must update on each refresh and the transport must reload the file, as section 6 describes. The NetworkPolicy side is harder. `internal/topology/netpol.go:33` builds the per-run policies. The control pod's egress admits the broker, the worker, DNS, and an optional gateway CIDR and port, and the worker has no DNS. The chart adds one deployment-level model-gateway egress policy at `charts/courier/templates/networkpolicy.yaml.tpl`, and its destination is a namespace, a pod selector, and a port. None of these can name `api.openai.com`, because vanilla NetworkPolicy has no DNS-host expression. The design therefore requires an operator-supplied egress path, such as an outbound proxy the control pod reaches by pod selector, or a CNI-specific FQDN policy such as a CiliumNetworkPolicy. Without one of those, the path fails closed.

Dispatch optionality. Nothing in this path depends on Dispatch. A Courier release that carries the path works without a Dispatch deployment, and a Dispatch deployment works without the path. The path is a per-lane opt-in with its own capability gate.

## 8. Test strategy

The test strategy needs no live ChatGPT account in CI, and it follows the Codex app-server compatibility pattern.

Fixtures come from official documented examples and the documented schema. The `internal/extcap/codex_compat_test.go` and `internal/extcap/codex_compat_shape_test.go` files replay a pinned app-server against a local fake backend with no live account, and the `codex-compat` job in `.github/workflows/ci.yaml` runs them against the release pinned by `CODEX_APP_SERVER_VERSION` in the `Makefile`. The SIWC fixtures follow that pattern: pinned fixtures replayed against a fake Responses server.

The stream lifecycle tests cover the terminal event. A stream that ends with `response.completed` ends the turn with `KindFinal`. A stream that ends with `response.failed`, with `response.incomplete`, with an `error` event, or with no terminal event at all ends the turn with `KindError` and never with a partial success. No delta after an error may become a `KindDelta`.

The tool-call and continuation tests cover the tool loop. A documented function call becomes one complete `KindToolRequest` with an assembled argument string, and a partial call never becomes an executable request. The continuation test covers the assistant turn that carries provider-native blocks, so the next request re-renders them.

The error classification tests cover every branch. A pre-stream rejection that carries only `{"detail":"..."}` stays in a class the status alone decides. Each documented SIWC code maps to its class in the table in section 3, and a 429 without a code stays a transient rate limit. No provider body, message, or detail string may appear in an error, a diagnostic, or a telemetry label.

The usage tests cover the explicit absence. A stream with no usage object leaves the terminal event's usage nil, and a usage object that cannot be read as exact whole-token counts voids the report. With no documented price field, `SpendUSD` stays nil and never becomes zero.

The redaction tests cover the token paths. An access token that reaches a log line, a termination reason, an event detail, or a model-authored string comes back as `[REDACTED]`. A token in a URL is redacted.

The NetworkPolicy and secret projection tests cover the projection. The access token reaches trusted control as a read-only file and reaches no other pod, and the worker pod spec carries no credential. The rendered NetworkPolicy grants the control pod egress to the reviewed destination and no other path, and the chart fails the render when the egress block is half configured. The compatibility replay fixture covers the recorded stream. The projection tests also cover the refresh path. A helper refresh updates the per-run Secret, the control process re-reads the mounted file and uses the new token without a restart, an expired token in the file ends the turn through the normal failure path, and a revoked token maps to `authentication-failed` after one re-read.

Live verification stays out of CI. A manual check against a real ChatGPT-plan account is an operator procedure outside the test suite.

## 9. Decision

Go for a narrow, opt-in, standalone path that uses the documented public OpenAI Responses API with an operator-managed credential helper. No-go for embedded OAuth inside control pods, no-go for the Codex CLI and the Codex app-server as an inference transport or agent loop, and no-go for any private ChatGPT backend or any reverse-engineered protocol.

The conditions and the blockers are the same five gates.

- Blocked on the terms gate. A hosted or multi-tenant Courier needs written provider approval, and a shared account across tenants is not acceptable.
- Blocked on the tool-call and streaming gate. If no documented mapping carries a flat trusted function tool, the work stops.
- Blocked on the security review gate. If the logout requirement needs a public HTTPS endpoint that is not available, or if provider approval for the refresh design is missing, the work stops.
- Blocked on the egress gate. Without an operator-supplied egress path, a proxy, or a CNI FQDN policy, the path cannot reach `https://api.openai.com` under Courier's deny model, and it fails closed.
- Blocked on the usage and error mapping gate. If the documented schema does not answer the usage fields and the pre-stream error shape, the mapping must not be guessed.

What we cannot meet yet, stated plainly. The documented request constraints forbid `max_output_tokens`, so this path cannot carry the lane's output reservation the way the Anthropic transport does. The harness must accept that limit or state a different one. The SIWC preview description of tool grouping and the general Responses description of top-level function tools do not agree, and this design does not pick a winner by assumption. The documented surface for a per-model input limit is not established.

Decision gates. The design is reviewed first. Then the terms gate is answered with written provider approval, and the answer is recorded. Then the tool-call and streaming gate is answered from official documentation and recorded fixtures. Then the security review gate is passed, and the egress gate is answered with a reviewed deployment configuration. Then the usage and error mapping gate is answered from the documented schema. Only then does an implementation issue open.

If the gates pass, the small implementation plan has three independently reviewable slices. Each slice maps to an existing seam and opens only after design review and qualification.

1. Credential lifecycle slice. Add the operator-managed helper, single-writer refresh, protected storage, revocation and reauthentication handling, and fixtures with a fake authorization server. The security boundary is outside run pods, and no worker or control contract changes in this slice.
2. Responses transport slice. Add one `ModelTransport` implementation behind `ParseWire` and `NewModelTransport` for the documented Responses contract, including documented tool, stream, usage, and error handling, local fixtures, and redaction tests. The security boundary stays below the fixed event vocabulary, and trusted control remains the only model client.
3. Opt-in binding slice. Add the explicit lane transport value, separate SIWC credential projection with an update leg and a token reload, egress configuration with fail-closed probes, model-surface and capability coverage, and operator documentation. The default LiteLLM and Anthropic paths stay unchanged, and Dispatch remains optional.

This issue opens no child issues. Every implementation child issue waits for the design review and the qualification gates.

## 10. Source references

Repository sources and the role each one plays in this design:

- `internal/harness/transport.go`, `internal/harness/gateway.go`, `internal/harness/gateway_anthropic.go`, `internal/harness/events.go`, `internal/harness/session.go`, `internal/harness/coordinator.go`: the transport boundary, the default transport, the provider-native precedent, the event vocabulary, the turn loop, and the trusted tool loop.
- `internal/harness/modelsurface.go`, `internal/harness/capability.go`, `internal/harness/availability.go`: the provenance digest, the probes, and the availability classes.
- `cmd/courier-control/main.go`, `cmd/courier-executor/main.go`, `internal/executor/executor.go`, `internal/executor/pod.go`, `api/v1alpha1/laneprofile_types.go`: control assembly, the legacy path, the invocation contract, the legacy environment source, and the transport enum.
- `internal/extcap/codex.go`, `internal/extcap/providers.go`, `internal/extcap/config.go`: the capacity observation.
- `internal/topology/render.go`, `internal/topology/netpol.go`, `internal/controller/secure_launcher.go`, `charts/courier/values.yaml`, `charts/courier/templates/networkpolicy.yaml.tpl`: the control pod, the policies, the Secret copy, and the egress policy.
- `internal/log/redact.go`, `BOOTSTRAP.md`, `HARNESS.md` section 5, `DESIGN.md`: the redaction policy, the socket boundary, the harness contract, and the architecture.

Official OpenAI documentation:

- https://developers.openai.com/siwc/token-sharing-open-source
- https://developers.openai.com/siwc/sign-in
- https://developers.openai.com/siwc/profiles-and-sessions
- https://developers.openai.com/siwc/token-reference
- https://developers.openai.com/siwc/models-and-inference
- https://developers.openai.com/siwc/preview-limitations
- https://developers.openai.com/siwc/codex-app-server
- https://developers.openai.com/siwc/self-hosted-vms
- https://developers.openai.com/siwc/errors-and-recovery
- https://developers.openai.com/api/docs/guides/migrate-to-responses
- https://developers.openai.com/api/docs/guides/streaming-responses
- https://developers.openai.com/api/docs/guides/function-calling
- https://developers.openai.com/api/docs/guides/reasoning
