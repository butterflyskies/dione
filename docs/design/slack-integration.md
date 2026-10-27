# Slack integration design

Status: draft for discussion. Date: 2026-10-26. Branch: `slack`.
Code baseline: `5df6e644cdd394873c107955fc767e2861e09f0f`.
This document preserves the researched architecture and product scope. Use the vertical PR execution plan for delivery order and the Forgejo issues for current adoption. No Slack runtime has been implemented or installed.

## Outcome and confirmed scope

Dione participates in Slack channels, responds to mentions and DMs, and appears in Slack's native agent panel. The first release supports multiple workspaces. Operator-managed installs come first. Self-service OAuth is committed project scope in a later milestone, using the same Slack domain and authorization rules.

The agent host continues to own inference, personality, and conversation state. Dione owns Slack transport, local access policy, delivery, and MCP actions. The proposed plugin is an in-tree Rust `slack` module composed at startup. A dynamic plugin loader is outside this plan.

The first release includes directed channel traffic and policy-approved channel participation, threaded text replies, bounded authorized context reads, native session status, and actual stop handling. File transfer, reactions, administration, workspace-wide search, ambient attention, and both MCP integration directions are separate extensions. Channel support does not mean automatic access to every channel or automatic ambient ingestion.

Sources and alternatives are in [Slack research](slack-research.md). The vertical PR plan is [tasks/plan.md](../../tasks/plan.md). Current adoption and handoff state belongs to [the Forgejo issue index](slack-coordination.md).

## What exists today

- [Startup](../../src/startup.rs) requires a Discord token and constructs Discord services. [MCP server construction](../../src/mcp/server.rs) also depends on Discord services. Slack-only startup requires changes to both.
- [Core identities](../../src/core/identity.rs) distinguish provider namespaces, module instances, and numeric or opaque local IDs. `ConversationRef` and `ActorRef` do not include `WorkspaceRef`. A stable module slot per installation can supply the required workspace isolation without changing those core types. Prove that mapping first.
- [Registered tools](../../src/mcp/tool_registry.rs) keep schemas and execution authority together. `with_module_tools` replaces optional registrations, so startup must combine Slack and Teams registrations before calling it.
- [HarnessConnection](../../src/harness/connection.rs) couples delivery and MCP capabilities from one adapter. [HarnessSession](../../src/harness/session.rs) owns the running connection and shutdown.
- [Teams admission composition](../../src/composition/teams_admission.rs) provides a second-provider example. Its reply handle owns the authenticated destination. Its codecs and [provider event keys](../../src/delivery.rs) remain Teams-specific.
- [Ordinary presentation](../../src/harness/presentation.rs) emits local coordinates. [Legacy Codex delivery](../../src/codex/legacy_delivery.rs) requires Discord numeric identities. Slack cannot use that path by changing a provider label.
- [DurableQueue](../../src/durable/queue.rs) supplies admission, replay, leases, and acknowledgment ownership. Ordinary Discord buffering is in memory and is insufficient as an acknowledged Slack intake boundary.
- Attention and the Discord lifecycle ledger remain Discord-specific. Rook offers useful context and publication contracts, but production startup leaves its observation ingress disabled. Slack will not enable Rook implicitly.

These are source observations at the baseline, not claims of existing Slack support. Older design notes and `CLAUDE.md` contain historical runtime descriptions. Current source and `ARCHITECTURE.md` govern this plan.

## Architecture decisions

### Start with a native Slack agent app

Use Slack Events API ingress and Web API actions around Dione's existing host. Slack's MCP server supplies Slack tools to an external agent. Slackbot's MCP client invokes Dione tools under Slackbot's conversation. Neither supplies the complete Dione-owned app experience. [Slack AI overview](https://docs.slack.dev/ai/)

Use Rust HTTP and WebSocket protocols. Evaluate a Rust Slack client against the required methods before adding it. Bolt is not required. Existing `reqwest`, `axum`, and WebSocket dependencies are candidates, but the current WebSocket dependency does not by itself establish production TLS support. [Socket Mode without Bolt](https://docs.slack.dev/apis/events-api/using-socket-mode/#implementing-socket-mode-without-bolt)

### Isolate installations before multiplexing processes

The proposed managed deployment uses one internal Slack app per workspace installation and isolated Dione worker profiles. Each profile has separate credentials, a stable module slot, state directory, inbox, control socket, and host context. At least one worker serves each workspace. Additional workers may be needed for private conversation isolation. Run at least two workspace deployments concurrently for the release test. This meets multiworkspace support without building a same-process host router first, at the cost of more worker processes and separately managed apps.

Socket Mode is the proposed managed-install transport. Each worker owns a distinct app connection. Do not run several workspace workers against the same app-level Socket Mode connection pool and assume workspace affinity. Slack can deliver a payload to any connection for that app. [Socket Mode](https://docs.slack.dev/apis/events-api/using-socket-mode/)

For the later shared-app OAuth milestone, use one authenticated HTTPS ingress that resolves the installation and forwards into its isolated durable intake. Add signature verification, challenge handling, and installation provisioning there. OAuth and managed provisioning must produce the same installation contract. This gateway is additional work, not merely an OAuth callback added to each worker. Socket Mode apps cannot currently be listed in the public Marketplace. [OAuth](https://docs.slack.dev/authentication/installing-with-oauth/), [transport limitations](https://docs.slack.dev/apis/events-api/using-socket-mode/)

Process isolation separates workspaces, not private conversations within one workspace. Bind private DMs and panel conversations to authorized host contexts. For the Codex-first proposal, every worker binds an explicit, distinct Codex thread. Where a single worker cannot own multiple private threads safely, allocate a worker per authorized conversation or explicit trust domain. Do not funnel private conversations into one thread. If the host exposes only one usable context, reject a configuration that requires isolation instead of claiming support. The early host-lifecycle investigation must verify this allocation model and its operating cost. Cross-workspace sharing requires an explicit operator-defined trust boundary.

### Define the Slack data shape before implementation

Proposed domain records and invariants:

- `SlackInstallation` owns app identity, enterprise identity when present, installing workspace, bot identity, credential reference, policy revision, and stable module instance. Reinstall replaces credentials without silently changing retained authority.
- `SlackConversation` distinguishes a channel, DM, and a thread within that conversation. Thread coordinates retain channel ID and root `thread_ts`. Thread-only access never becomes channel-wide access.
- `SlackPrincipal` retains the authenticated installing workspace and the sender's native identity. Display names, emails, message text, and navigation context do not grant authority.
- `SlackOccurrence` retains the exact message `ts` and lifecycle revision. Preserve Slack identifiers and timestamps as strings. Do not convert them to floats or Discord snowflakes.
- `SlackIngressKey` combines installation identity and Slack `event_id`. Transport retry identity is separate from message occurrence identity and Socket Mode `envelope_id`.
- `SlackReplyHandle` owns installation, conversation, thread, recipient, accepted source event, policy revision, and lifecycle generation. A tool caller cannot replace these coordinates.
- `SlackJob` records queued, running, waiting, completed, cancellation-requested, cancelled, or outcome-unknown work. These internal facts project to Slack session states. A transport acknowledgment never implies running or completed inference.

Names above are proposals. Keep transport DTOs private. Use constructor and persisted-decoder checks under `CODING_STANDARDS.md`. Reuse core identity types where their scoping invariants fit. Do not generalize every Discord API in advance.

### Keep authorization and output policy explicit

Each installation configures allowed conversations, senders, admins, DM admission, and external-user policy. Deny unknown workspaces and external Slack Connect principals by default. A shared channel is not an installation in its participants' other workspaces. [Slack Connect](https://docs.slack.dev/apis/slack-connect/)

Start with bot authorization. Scope native reads to the bot's access and Dione's recipient policy. Recheck policy and access before disclosure or send. Permission changes invalidate retained context grants and reply authority. Do not infer a Slack admin from OAuth installation alone.

Apply Dione's existing configured consent and pre-send semantics to Slack output through a platform-independent owner where needed. Preserve the distinction between observation and enforcement. Teams' separate reply path is not evidence that these policies already apply to Slack. Tool-approval relay is a separate capability; until implemented for Slack, expose the host's existing approval mechanism and never auto-approve.

Use `app_mentions:read`, `chat:write`, and `im:history` for the directed-message baseline, plus `assistant:write` for agent features. Add `channels:history`, `groups:history`, conversation metadata scopes, or `users:read` only for implemented capabilities. Validate exact token/method coverage in the sandbox. Group DMs, files, user-token access, and search require separate scope decisions. [Agent development](https://docs.slack.dev/ai/developing-agents/), [thread reads](https://docs.slack.dev/reference/methods/conversations.replies/)

### Use the current agent lifecycle

Create a new manifest with `agent_view`. Handle `app_home_opened` on Messages and `message.im`. Use `agents.sessions.setStatus` and `agents.sessions.rename`. Subscribe to `agent_session_stopped`. Use message-attached active-view context first. Treat it as a hint and reauthorize content reads. Defer unsolicited context hydration until correlation is proven. [Migration](https://docs.slack.dev/ai/migrating-to-agent-messaging/), [context](https://docs.slack.dev/ai/agent-context-management/)

Use complete text replies initially. Streaming is an optional later enhancement when the host exposes incremental output. Native panel support does not require streaming. Do not synthesize token streams from a final answer. [Response delivery choices](https://docs.slack.dev/ai/developing-agents/)

Native stop must correlate to the exact host job. Prevent cancelled or stale work from publishing later replies. Report running, waiting, or finished only from an explicit host or tool lifecycle event. Host request acceptance is insufficient. Investigate a Codex `turn/interrupt` capability and correlated completion events as candidates, not verified Dione capabilities. Claude Code and OMP need their own native mechanisms before their panel support is scheduled. Lack of a usable stop/completion mechanism is a release blocker for that harness's panel support. [Agent sessions](https://docs.slack.dev/ai/agent-sessions/)

### Acknowledge durable intake and preserve uncertain effects

Authenticate and cheaply reject ineligible ingress, then commit accepted work before acknowledging its envelope. Do context hydration and inference afterward. Unknown durability must not be reported as a definite commit. On retry, reuse the same intake identity. Unsupported or denied events can be acknowledged after their policy decision without persisting message bodies.

Keep separate evidence for Slack receipt, durable local intake, host transport acceptance, consumer completion, and Slack reply receipt. Preserve partial progress. A timeout after a message POST is an uncertain effect, not permission to send again. Resolve or expose uncertainty rather than claiming exactly-once end-to-end delivery.

Bound intake size, dedupe capacity, retries, context reads, and retention. Define exhaustion and replay behavior before enabling acknowledgment. Honor `Retry-After` and apply per-installation, per-method, and per-channel scheduling. [Events API](https://docs.slack.dev/apis/events-api/), [rate limits](https://docs.slack.dev/apis/web-api/rate-limits/)

## Delivery milestones

1. Prove host binding, completion, and stop behavior. Validate the current Slack agent APIs in an approved sandbox. Select the first supported host from evidence, with Codex as the initial candidate.
2. Deliver one Slack-only managed installation end to end. Prove durable duplicate handling and an event-bound reply without Discord credentials.
3. Complete channels, mentions, DMs, authorized thread reads, and the native panel. Verify output policy and host cancellation.
4. Prove two managed workspaces concurrently, with isolated host contexts, credentials, persistence, revocation, and shutdown. This is the first-release gate.
5. Add shared-app HTTP ingress and self-service OAuth using the same installation runtime. Handle state validation, reinstall, refresh when rotation is enabled, uninstall, and revocation.
6. Consider streaming, files, reactions, search, Slack approval relay, ambient attention, and MCP capabilities as separately reviewed extensions.

The vertical slices in [the execution plan](../../tasks/plan.md) have dependencies and behavioral checks. Provider codecs and host ownership changes are sequential. Slack API decoding and manifest documentation can proceed independently once their contracts are fixed. Each implementation task targets at most five files. Split a task again if the actual dependency changes exceed that scope.

## Verification and release gates

First reproduce the highest-risk cases with local fake Slack HTTP/WebSocket peers and fake host adapters. Automated tests must not call real Slack. Use `cargo nextest run` and deterministic barriers for races. Add allowed cases beside rejection cases.

The release matrix covers two workspaces, channel roots and threads, DMs, native panel sessions, duplicate and edited events, reconnect and restart, policy revocation during reads, wrong-installation handles, partial replies, ambiguous POST outcomes, rate limiting, cancellation, and queue exhaustion. Distinct channels can contain the same message timestamp without collision. Slack and Teams tools coexist in discovery.

Verify every supported host explicitly. The proposed first release targets Codex. Resident OMP and Claude Code support require separately planned implementation slices for their payloads, intake, and lifecycle. Do not advertise all-host panel support from a Codex-only test. Any unsupported combination fails clearly at configuration time.

After code changes, run `cargo xfmt`, `cargo clippy -- -W clippy::all`, `cargo nextest run`, and `cargo build --release`. Follow the repository's independent six-lens review and commit/push rules for implementation. Sandbox end-to-end checks and real installation changes require the intended workspace and operator authorization.

## Risks and open decisions

- Host cancellation and completion are not implemented as generic `HarnessConnection` capabilities today. Establish them before promising session UX.
- Workspace isolation alone cannot prevent private conversation data from leaking through a shared host transcript. Set recipient and host context boundaries before deployment.
- Shared-app Socket Mode needs an installation router. The managed first-release default uses separate internal apps to avoid accidental cross-workspace delivery.
- Slack documentation has inconsistent prose names for session methods. Concrete method references govern the implementation; verify behavior in a sandbox.
- Target workspace agent-feature entitlement remains unknown. Settings visibility is not proof of availability. Record the supported feature matrix for every initial workspace.
- Real-time Search storage restrictions may conflict with durable host transcripts and recall. Defer RTS until retention can satisfy its contract. [RTS documentation](https://docs.slack.dev/apis/web-api/real-time-search-api/)
- Exact first-release host coverage, private-channel participation, retention duration, and whether operators accept multiple worker processes and separate internal apps need discussion. Defaults are Codex first, explicit invitations and allowlists, bounded configurable retention, and separate internal managed apps. A requirement for one shared Slack app or one process changes the initial ingress and host-routing design.
- The pinned corpus is now readable through authenticated Forgejo API access. The vertical delivery plan was checked against [vertical-before-horizontal](https://forgejo.svc.echoes/lacuna/lacuna-marketplace/src/commit/d999379d1e62d6dfc9ff24086149503f51313bac/plugins/lacuna/design-principles/v2/vertical-before-horizontal.md), [compaction-safe external effects](https://forgejo.svc.echoes/lacuna/lacuna-marketplace/src/commit/d999379d1e62d6dfc9ff24086149503f51313bac/plugins/lacuna/design-principles/v2/compaction-safe-external-effects.md), and [cancellation correctness](https://forgejo.svc.echoes/lacuna/lacuna-marketplace/src/commit/d999379d1e62d6dfc9ff24086149503f51313bac/plugins/lacuna/design-principles/v2/rust-cancellation-is-a-correctness-path.md). These reads resolve the earlier access gap. They do not substitute for the repository's independent six-lens approval of implementation.

## Principles applied

Model the Domain shaped installation, conversation, retry, reply, and job identities. Boundary Discipline keeps Slack payload validation and native authorization in the Slack module. Laziness Protocol favors in-tree registration and isolated worker profiles over a plugin framework or premature process multiplexing. Prove It Works makes the two-workspace and actual host-stop demonstrations release gates.
