# Slack integration research for Dione

Date: 2026-10-26. Status: research draft. Implementation needs workspace entitlement checks and resolution of the documentation inconsistencies listed below. No Slack installation, API execution, or account inspection was performed.

Scope: official Slack developer documentation, starting at [AI in Slack](https://docs.slack.dev/ai/), with official Slack Help documentation for plan details. All engineering choices below are recommendations, not Slack requirements. This note plans a Rust transport integration that preserves Dione's personality, agent harness, and runtime.

## Integration choices

| Path | What Slack supplies | Fit for Dione |
| --- | --- | --- |
| Native agent app | Dedicated app identity, split view, app conversations, events, sessions, and streaming. These are interfaces around an application-owned response loop. | Recommendation: primary integration. Forward admitted Slack input to Dione's existing harness and route replies back through a Slack adapter. |
| Dione's harness connects to Slack's MCP server | Slack read/write tools through an MCP client. | Recommendation: optional user-authorized Slack tooling. This does not by itself provide Dione's native event ingress or app identity. |
| Slackbot connects to Dione's MCP server | Slackbot discovers and invokes Dione tools in its own conversation. | Recommendation: optional narrow capability endpoint. Slackbot controls tool selection and presentation, so this does not meet the full requirement that users converse directly with Dione under her own harness. |

Slack explicitly distinguishes these MCP directions in its [AI overview](https://docs.slack.dev/ai/). The native [development guide](https://docs.slack.dev/ai/developing-agents/) describes an app-owned input, reasoning, tools, and output loop. The ownership conclusions in the table are architectural inferences from those interfaces.

Rust does not require JavaScript or Python Bolt. The Web API publishes HTTP endpoints and JSON formats, and Slack documents [implementing Socket Mode without Bolt](https://docs.slack.dev/apis/events-api/using-socket-mode/#implementing-socket-mode-without-bolt) using any language with WebSocket support. Recommendation: use Rust HTTP/JSON and optional WebSocket adapters; treat Bolt examples as reference implementations, not deployment requirements. For example, [chat.startStream](https://docs.slack.dev/reference/methods/chat.startStream/) is an HTTP POST API.

## Current Agent messaging migration

The current migration is `assistant_view` to `agent_view`, with `assistant_description` becoming `agent_description`. Conversations move to the app's Messages tab with a thread timeline. Existing Assistant apps continue to work for now; no fixed deprecation date is stated. Switching is irreversible and a distributed app needs Marketplace review. [Migration guide](https://docs.slack.dev/ai/migrating-to-agent-messaging/).

For the Agent experience, use `app_home_opened` with `tab == "messages"` in place of `assistant_thread_started`. User messages become thread roots instead of synthetic `assistant_app_thread` roots. Suggested prompts move to the top of Messages. `agents.sessions.setStatus` replaces `assistant.threads.setStatus`; `agents.sessions.rename` replaces `assistant.threads.setTitle`. Legacy calls have a compatibility bridge. Recommendation: start a new app on `agent_view`, not the older Assistant event model. [Migration guide](https://docs.slack.dev/ai/migrating-to-agent-messaging/).

Sessions have `processing`, `active`, `suspended`, and `closed` states. The session guide requires an agent declaration, which adds `assistant:write`, and `chat:write` for thread sessions. With ordinary posts, explicitly clear processing when finished; posting alone does not clear it. Processing times out after one hour. Subscribe to `agent_session_stopped`, cancel the corresponding harness work, clean up, and leave processing. A stop click does not finish that lifecycle automatically. Subscribe to `agent_session_title_changed` if local titles are mirrored. [Agent sessions](https://docs.slack.dev/ai/agent-sessions/).

The actual endpoint is `agents.sessions.setStatus`, requiring a granular bot token with `chat:write`, channel membership, and `channel_id`/`thread_ts` for regular thread sessions. Its reference also describes session channels that omit `thread_ts`; these are distinct from ordinary app threads. Recommendation: implement ordinary DM/channel threads first. [setStatus reference](https://docs.slack.dev/reference/methods/agents.sessions.setStatus/).

## Threading, replies, and streaming

Recommendation: identify an ordinary conversation by installation/workspace, channel ID, and root timestamp. Preserve Slack timestamps as opaque strings. For an incoming reply, use `thread_ts`; for a root, use its `ts`. Route each accepted thread to an explicitly bound Dione harness conversation. Do not merge all workspace or DM traffic into one shared context. The thread APIs require a channel and existing message timestamp. [conversations.replies](https://docs.slack.dev/reference/methods/conversations.replies/).

Slack recommends thread replies, restrained channel output, and audience-aware handling of information learned elsewhere. Recommendation: retain Dione's identity through the configured bot name/icon; avoid `chat:write.customize` unless per-message overrides are a real requirement. [Agent design](https://docs.slack.dev/concepts/agent-design/), [session appearance](https://docs.slack.dev/ai/agent-sessions/).

Streaming uses `chat.startStream`, then `chat.appendStream`, then `chat.stopStream`. Start requires a thread, and outside the app's DM also needs `recipient_user_id` and `recipient_team_id`. Streams last at most ten minutes, regardless of appends. Timeout finalizes accumulated content and marks unfinished tasks as errors. Total markdown is limited to 12,000 characters per stream; there are also task, source, and block limits. A stream must consistently use either `markdown_text` or `chunks`. Media/link unfurling is disabled. [startStream reference](https://docs.slack.dev/reference/methods/chat.startStream/).

`chat.stopStream` can set `session_status`, defaulting to `active`. Recommendation: use ordinary `chat.postMessage` for long-running work or harnesses that only produce a final response. Add streaming only when incremental output is available, with bounded buffering and explicit failure/cancellation handling. Do not turn every model token into an API call. [stopStream](https://docs.slack.dev/reference/methods/chat.stopStream/), [response choices](https://docs.slack.dev/ai/developing-agents/).

## Context changes and privacy

`app_context_changed` requires `assistant:write` and `agent_view`. It describes the active view through relevance-ordered entities, and can supply an empty context. Its reference example does not include a thread identifier inside the event. Recommendation: do not reuse the old thread-scoped context schema or guess which active Dione thread owns an update. [Event reference](https://docs.slack.dev/reference/events/app_context_changed/).

Once subscribed, current context can also arrive as `app_context` on `message.im`, or `context` on `app_home_opened`. Empty context in the standalone change event corresponds to omitted context on those other events. The legacy `assistant_thread_context_changed` instead carries `assistant_thread.user_id`, conversation, thread, and context IDs. [Context management](https://docs.slack.dev/ai/agent-context-management/), [legacy event](https://docs.slack.dev/reference/events/assistant_thread_context_changed/).

Recommendation: treat context IDs as navigation hints, never grants to fetch content. Scope transient view state to the verified installation and user, clear stale state when context is empty, and reauthorize reads and reply destinations. Do not let a user's switch from a private view to a public channel release previously retrieved private material. Restrict shared session titles, status, and task descriptions too, since channel members can see session status/title. These choices implement Slack's documented audience boundaries. [Agent design](https://docs.slack.dev/concepts/agent-design/), [session visibility](https://docs.slack.dev/ai/agent-sessions/).

Optional Real-time Search requires separate policy. Public search needs `search:read.public`; private/DM/MPDM search needs corresponding user scopes and consent. Bot calls require an event `action_token`; user calls do not. Public-channel searches return public results; private-channel/MPDM searches are constrained to that conversation plus public channels; Slack Connect searches are constrained to the invoking channel. Guests cannot use platform AI apps/RTS. Semantic retrieval needs Slack AI Search entitlement; check `assistant.search.info`. The guide prohibits storing/copying retrieved data or training on it. Recommendation: keep RTS results out of Dione's durable transcripts, logs, recall, and personality memory until an implementation can satisfy that restriction. [Real-time Search guide](https://docs.slack.dev/apis/web-api/real-time-search-api/).

The search method exposes separate bot/user scope lists and a maximum of 20 results per request. Recommendation: defer search entirely for the initial chat integration; later add only user-requested retrieval and explicitly reviewed retention behavior. [assistant.search.context](https://docs.slack.dev/reference/methods/assistant.search.context/).

## Minimum permissions and authorization

Recommendation: begin with bot authorization, DM messages, and explicit channel mentions. Bot tokens represent the installed app and survive deactivation of the installing user; user tokens act on behalf of a person. Do not treat the installer's access as the authority of every sender. [Token types](https://docs.slack.dev/authentication/tokens/).

| Capability | Permission recommendation and documented basis |
| --- | --- |
| Receive explicit channel mentions | `app_mentions:read`, subscribe `app_mention`. This does not deliver every later unmentioned thread message. [Scope](https://docs.slack.dev/reference/scopes/app_mentions.read/), [event](https://docs.slack.dev/reference/events/app_mention/). |
| Receive DMs | `im:history`, subscribe `message.im`. [Event](https://docs.slack.dev/reference/events/message.im/). |
| Reply and manage sessions | `chat:write`; enable Agent features with `assistant:write`. [Sessions](https://docs.slack.dev/ai/agent-sessions/). |
| Active-view context | Add `app_context_changed` only if needed, with the privacy behavior above. [Event](https://docs.slack.dev/reference/events/app_context_changed/). |
| Socket Mode | Separate app-level token with `connections:write`, not another bot permission. [Scope](https://docs.slack.dev/reference/scopes/connections.write/). |
| Read channel/private/group-DM history | Add only needed `channels:history`, `groups:history`, or `mpim:history`; membership and token authority still apply. Broader message subscriptions should be a deliberate expansion for thread follow-ups. [History access](https://docs.slack.dev/reference/methods/conversations.history/), [Events API permission model](https://docs.slack.dev/apis/events-api/). |
| Read/upload files | Add `files:read` / `files:write` independently when enabled. [Files guide](https://docs.slack.dev/messaging/working-with-files/). |

Recommendation: omit user tokens, search scopes, `chat:write.public`, identity customization, email/profile reads, reactions, commands, channel creation, and Slack Connect management from the first release. Being addressed is an ingress signal, not authorization to run privileged Dione tools. Keep sender allowlists, tool permissions, and destination checks in Dione's existing policy boundary.

Current `conversations.replies` documentation lists both bot and user history scopes. Recommendation: do not import older blanket claims that bot tokens can never read channel threads. Verify the intended bot-token/channel case in a sandbox before deciding that user OAuth is necessary. [Current method reference](https://docs.slack.dev/reference/methods/conversations.replies/).

## HTTP, Socket Mode, distribution, and delivery reliability

HTTP Events API and Socket Mode are delivery alternatives for subscribed events. Recommendation: use HTTP for a publicly distributed deployment; consider Socket Mode for an internal Dione process without public ingress. Socket Mode needs a renewable WebSocket connection, receives interactive payloads too, and acknowledges by `envelope_id`. It is currently excluded from the public Slack Marketplace, though organization-wide internal deployment is supported. [Socket Mode](https://docs.slack.dev/apis/events-api/using-socket-mode/).

HTTP ingress must verify `X-Slack-Signature` against the unmodified body with the app signing secret. Slack's procedure uses HMAC-SHA256 over `v0:timestamp:body`, checks timestamp freshness with a five-minute example window, and uses constant-time comparison. Recommendation: verify before parsing/trusting identity, redact credentials, and implement the URL verification challenge separately from event admission. [Request verification](https://docs.slack.dev/authentication/verifying-requests-from-slack/).

HTTP events need a 2xx acknowledgement within three seconds. Failures normally get three retries, nearly immediately, after one minute, and after five minutes, with retry headers. Delayed Events optionally adds hourly retries for 24 hours. Delivery remains best effort. `event_id` is globally unique. Recommendation: persist/deduplicate admitted events before acknowledging, then process asynchronously; preserve cancellation and bounded backpressure. A Slack acknowledgement should mean durable local receipt, not completed inference or successful reply. [Events API](https://docs.slack.dev/apis/events-api/).

General limits are per method/workspace/app. Message posting is generally one per second per channel plus workspace constraints; Events API permits 30,000 deliveries per workspace/app/hour. HTTP 429 supplies `Retry-After`. Recommendation: use per-installation/method queues and honor that header. [Rate limits](https://docs.slack.dev/apis/web-api/rate-limits/).

Streaming method tiers differ: start/stop are Tier 2, 20+ per minute; append is Tier 4, 100+ per minute. These are not token-generation rates. [startStream](https://docs.slack.dev/reference/methods/chat.startStream/), [appendStream](https://docs.slack.dev/reference/methods/chat.appendStream/), [stopStream](https://docs.slack.dev/reference/methods/chat.stopStream/).

New commercially distributed, non-Marketplace apps/installations have `conversations.history`/`replies` limits of one request/minute and 15 objects. Internal customer-built and Marketplace apps retain higher limits. The updated changelog says existing unlisted installations are not subject to the new limits. Recommendation: do not apply the commercial restriction to an internal Dione app or assume all unlisted deployments have identical quotas. [Clarified rate-limit policy](https://docs.slack.dev/changelog/2025/05/29/rate-limit-changes-for-non-marketplace-apps/).

## Slack MCP server versus Dione MCP exposure

Slack's server is `https://mcp.slack.com/mcp`, JSON-RPC over Streamable HTTP. It does not support standalone SSE transport or DCR. A fixed registered Slack app ID and confidential OAuth are required; only internal or Marketplace apps qualify, not unlisted apps. User OAuth uses `/oauth/v2_user/authorize` and `/api/oauth.v2.user.access`. Tools require their corresponding user scopes: `chat:write` for sending, relevant history scopes for reads, and granular search scopes for search. MCP and Web API actions share applicable limits. Recommendation: connect only selected tools and authorization identities to Dione's harness, keeping app-bot sends separate from user-authorized actions. [Slack MCP server](https://docs.slack.dev/ai/slack-mcp-server/). Slack also documents [harness connections](https://docs.slack.dev/ai/slack-mcp-server/connect-to-harnesses/).

For the reverse direction, Slackbot needs an HTTPS Streamable HTTP Dione endpoint; stdio and legacy HTTP+SSE are unsupported. `mcp:connect` is the required bot scope. Supported authentication options are Slack identity, no auth, DCR, and manual OAuth. Verify signed requests before trusting `_meta.slack`; its user/team/enterprise identity is not supplied through tool arguments. Workspace ID can be null for Enterprise identities. Tools must return within 60 seconds; users can connect up to five servers. Tool permissions support allow once, always allow, and deny. Recommendation: expose a narrow authenticated facade, never Dione's unrestricted local stdio server. [Slackbot MCP client](https://docs.slack.dev/ai/slackbot-mcp-client/).

Recommendation: an asynchronous Dione task tool should return an accepted job handle within the timeout and expose bounded status/result tools, with owner checks on every call. Slack identity proves the caller, not permission to act as a Discord user or reuse an existing Dione conversation. Profile/email scopes shown in Slack's example are for its profile lookup, not inherently necessary for MCP connectivity. [Slackbot MCP client](https://docs.slack.dev/ai/slackbot-mcp-client/).

Workspace app approval applies, declared server URLs are visible during consent, and adding a server from another domain requires reapproval. [MCP admin approval](https://docs.slack.dev/ai/slackbot-mcp-client/admin-approval/).

## Workspace plans and Slack Connect

Some native AI features require a paid plan even when settings appear on every plan; the development guide offers a Developer Program sandbox. It does not give a complete feature-by-plan matrix. Recommendation: verify the target workspace can use `agent_view`, sessions, context events, and streaming before committing the release scope. [Developing an agent](https://docs.slack.dev/ai/developing-agents/).

Slack Help says MCP connections to Slackbot are available on all plans, subject to Slackbot access/limits. Fine-grained server/tool administration is available on Enterprise Grid/Enterprise+, not Pro, Business+, or Enterprise Select. [Connect Slackbot with MCP](https://slack.com/help/articles/52414744085139-Connect-Slackbot-to-other-apps-with-MCP).

The current usage page says Free/Pro normally have trial/preview access, Business+ gets 15 Slackbot messages per member per week, and Enterprise+ plus eligible Enterprise Grid/Select with the AI add-on have no weekly/lifetime message cap. Flex Credits can extend eligible usage. Recommendation: treat Slackbot plan limits as separate from Dione's own inference budget and native app API rate limits. [Slackbot limits](https://slack.com/help/articles/53579676130195-Slackbot-limits-and-credit-usage).

Slack Connect channels can contain external users; channel privacy, names, and retention can differ across workspaces. Use IDs and distinguish `is_ext_shared` from `is_org_shared`. Apps can receive events from external users; shared-channel presence is not an installation in their workspace. File events can contain `file_access: "check_file_info"`, requiring `files.info`. Slash commands/message actions have different external-user behavior from interactive messages. [Slack Connect guide](https://docs.slack.dev/apis/slack-connect/).

Recommendation: initially deny external principals and shared destinations unless explicitly configured. Qualify policy by installing workspace and external principal, re-check sharing state, and never infer authorization from display names or channel names. Do not request Connect invitation/management scopes simply to participate in an existing shared channel.

## Files

Upload with `files.getUploadURLExternal`, POST bytes to its returned upload URL, then `files.completeUploadExternal`; `files:write` is required. Slack scans uploaded files, so upload completion and processing may take time. Read metadata/content only with appropriate access and `files:read`. [Files guide](https://docs.slack.dev/messaging/working-with-files/). Do not build on `files.upload`; its documented sunset was November 12, 2025. [Deprecated method](https://docs.slack.dev/reference/methods/files.upload/).

Slack-hosted private download URLs require a bearer token. A remote file's `url_private` can instead be an arbitrary external URL. Recommendation: verify file type, HTTPS scheme, and exact expected Slack host before attaching credentials; disable redirects or validate every redirect and strip credentials on disallowed targets. Apply this to thumbnails too. Keep Dione's local path guard, download size/time limits, and per-conversation access policy. [File object access control](https://docs.slack.dev/reference/objects/file-object/), [download procedure](https://docs.slack.dev/messaging/working-with-files/#downloading-files).

## Open issues and recommended implementation order

1. Documentation drift needs a sandbox check. The session guide's opening calls the namespace `agent_sessions.*`, but its links and method references use `agents.sessions.*`. Agent design mentions `agents.sessions.create`, while the session guide directs creation through `setStatus`. Recommendation: use the concrete method references, not prose names, and verify creation/status/stop/title behavior. [Agent design](https://docs.slack.dev/concepts/agent-design/), [sessions](https://docs.slack.dev/ai/agent-sessions/), [method](https://docs.slack.dev/reference/methods/agents.sessions.setStatus/).
2. Target workspace plan, admin policy, guest/Connect requirements, and intended distribution are unknown. No live entitlement claims are made. Slack MCP server documentation does not state an explicit minimum plan in the pages reviewed. Recommendation: verify its eligibility independently of Slackbot's plan limits.
3. The new context event reference lacks a complete documented identity-to-active-conversation correlation contract. Recommendation: initially use context attached to an admitted message; defer background context updates until user/workspace correlation is proven. No guarantee of private-channel redaction was found in the current event reference. [app_context_changed](https://docs.slack.dev/reference/events/app_context_changed/), [context management](https://docs.slack.dev/ai/agent-context-management/).
4. RTS's no-storage rule conflicts with a straightforward durable harness transcript/recall design. Recommendation: ship without RTS first. Do not infer that a generic context-management example permits persistent storage of RTS results. [Context management](https://docs.slack.dev/ai/agent-context-management/), [RTS data privacy](https://docs.slack.dev/apis/web-api/real-time-search-api/#data-privacy).
5. Recommendation: implement a minimal internal native app with verified ingress, durable deduplication, explicit thread binding, bot-authorized text replies, and stop handling. Verify duplicate delivery, restart replay, permission rejection, cancellation, changed context, and cross-workspace isolation. Then add streaming, files, optional retrieval, and MCP capabilities separately. These are proposed engineering steps, not implemented work.

All source URLs appear beside the claims they support. The architecture built on this research is in [the integration design](slack-integration.md).
