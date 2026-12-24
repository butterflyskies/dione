//! MCP protocol responses: initialize handshake and tool list.

use crate::{
    config::EvidenceMarkerVersion,
    discord::{
        presence::{ActivityType, OnlineStatus},
        tool_arguments::with_evidence_handles,
    },
    harness::HarnessConnection,
    mcp::tool_registry::{ToolDefinition, ToolName},
};
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::LazyLock};

const LATEST_PROTOCOL_VERSION: &str = "2025-11-25";
const SUPPORTED_PROTOCOL_VERSIONS: &[&str] = &[
    LATEST_PROTOCOL_VERSION,
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
];

/// Build the MCP `initialize` response.
pub(crate) fn initialize_response(
    harness: &HarnessConnection,
    requested_protocol_version: Option<&str>,
) -> Value {
    let protocol_version = requested_protocol_version
        .filter(|requested| SUPPORTED_PROTOCOL_VERSIONS.contains(requested))
        .unwrap_or(LATEST_PROTOCOL_VERSION);
    let capabilities = harness.protocol().capabilities();
    json!({
        "protocolVersion": protocol_version,
        "capabilities": capabilities,
        "serverInfo": {
            "name": "dione",
            "version": env!("CARGO_PKG_VERSION"),
        }
    })
}

/// Build the MCP `tools/list` response: the built-ins, then the harness tools.
pub(crate) fn tools_list(
    harness: &HarnessConnection,
    evidence_markers_enabled: bool,
    version: EvidenceMarkerVersion,
) -> Value {
    let mut tools = builtin_definitions(evidence_markers_enabled, version);
    tools.extend(harness.protocol().tools());
    json!({ "tools": tools })
}

/// The built-in tools the resident socket may call, computed once.
static BUILTIN_RESIDENT: LazyLock<BTreeSet<String>> = LazyLock::new(|| {
    builtin_definitions(false, EvidenceMarkerVersion::default())
        .iter()
        .filter(|definition| definition.resident())
        .map(|definition| definition.name().as_str().to_owned())
        .collect()
});

/// Whether the resident socket may call this built-in tool.
pub(crate) fn builtin_resident(name: &str) -> bool {
    BUILTIN_RESIDENT.contains(name)
}

/// The built-in tools. `send_dm` advertises evidence handles only while they are enabled.
pub(crate) fn builtin_definitions(
    evidence_markers_enabled: bool,
    version: EvidenceMarkerVersion,
) -> Vec<ToolDefinition> {
    vec![
            ToolDefinition::new(const { ToolName::fixed("attention") }, "Recipient-local attention controls: status/configure, authorized source review/retrieval and feedback, offline replay/fitting, held-out evaluation and explicit digest promotion/rollback. Configure replaces settings from status. No command is accepted from Discord message text; this authenticated seat supplies recipient identity.", crate::attention::control::schema()),
            ToolDefinition::new(const { ToolName::fixed("no_rly") }, "Release a message held by the contradictionary: sends the byte-identical held text with its original addressing. Handles are single-use — they die on release, rephrase, or expiry (default 3 minutes) and cannot be replayed; only a failed send leaves the handle live for a retry, and not when part of a long message has posted and the next part may have posted too. Ordering: the message lands when released, not at its original position in the conversation.", json!({
                "type": "object",
                "required": ["handle"],
                "properties": {
                    "handle": { "type": "string", "description": "The hold handle returned by the bounced send (e.g. nr-3f92-7)" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("rephrase") }, "Replace a held message with new text. The replacement is re-checked by the contradictionary: a clean verdict sends it (original addressing preserved) and journals the (original, reason, replacement) triple; a re-bounce kills the old handle and returns a NEW handle chained to it. An auto-tier match in the replacement is rewritten before the check, and the result lists each rewrite under auto_rewrites (`auto: <match> → <replace>`). A failed send keeps the replacement as written, or only the unsent remainder after a partial send. If any attempt posted a part and another part may have posted, the handle is retired. Like no_rly, the sent text lands when released, not at its original conversation position.", json!({
                "type": "object",
                "required": ["handle", "content"],
                "properties": {
                    "handle": { "type": "string", "description": "The hold handle returned by the bounced send" },
                    "content": { "type": "string", "description": "Replacement message text" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("no_rly_stats") }, "Query the no_rly audit journal: bounce counts by outcome (released/rephrased/expired) and by pattern, bounce-to-action latency (min/p50/mean/max), rephrase chains, plus validation counters (dangling chain parents, malformed lines) and the live held-message count.", json!({
                "type": "object",
                "properties": {
                    "since_days": { "type": "integer", "minimum": 0, "description": "Only bounces resolved within the last N days" },
                    "outcome": { "type": "string", "enum": ["released", "rephrased", "expired"], "description": "Only bounces with this outcome" },
                    "pattern": { "type": "string", "description": "Only bounces whose reason includes this pattern" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("no_rly_condense") }, "Fold raw no_rly journal records older than the cutoff into per-day/per-reason/per-outcome summaries (counts + latency aggregates). Message text and chain links are dropped for condensed records — that is the trade. Atomic rewrite; malformed lines are preserved (vacuum drops those).", json!({
                "type": "object",
                "properties": {
                    "older_than_days": { "type": "integer", "minimum": 0, "description": "Condense records resolved more than N days ago (default: configured journal_raw_retention_days, 365)" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("no_rly_vacuum") }, "Compact the no_rly journal: drop summary records older than the cutoff and any malformed lines, then rewrite the file atomically. Raw bounce records are never dropped by vacuum — condense them first. Reports bytes before/after.", json!({
                "type": "object",
                "properties": {
                    "older_than_days": { "type": "integer", "minimum": 0, "description": "Drop summaries older than N days (default: configured journal_summary_retention_days, 730)" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("react") }, "Add a reaction to a message", json!({
                "type": "object",
                "required": ["channel_id", "message_id", "emoji"],
                "properties": {
                    "channel_id": { "type": "string" },
                    "message_id": { "type": "string" },
                    "emoji": { "type": "string", "description": "Unicode emoji or emoji name" }
                }
            })).with_resident_access(),
            ToolDefinition::new(const { ToolName::fixed("edit_message") }, "Edit a bot message", json!({
                "type": "object",
                "required": ["channel_id", "message_id", "content"],
                "properties": {
                    "suppress_embeds": { "type": "boolean", "description": "Suppress Discord link previews; false restores previews, omission preserves the current setting" },
                    "channel_id": { "type": "string" },
                    "message_id": { "type": "string" },
                    "content": { "type": "string" },
                    "no_rly_hooks": { "type": "array", "items": { "type": "string" }, "description": "Names individual pre-send hooks to bypass; every bypass is audited." }
                }
            })).with_resident_access(),
            ToolDefinition::new(const { ToolName::fixed("send_file") }, "Upload a file as an attachment to a Discord channel", json!({
                "type": "object",
                "required": ["channel_id", "file_path"],
                "properties": {
                    "channel_id": { "type": "string", "description": "Discord channel ID" },
                    "file_path": { "type": "string", "description": "Absolute path to the file to upload" },
                    "caption": { "type": "string", "description": "Optional message text to accompany the file" },
                    "no_rly_hooks": { "type": "array", "items": { "type": "string" }, "description": "Names individual pre-send hooks to bypass for the caption; every bypass is audited." }
                }
            })).with_resident_access(),
            ToolDefinition::new(const { ToolName::fixed("send_dm") }, "Initiate a DM conversation with a Discord user and send a message. Contradictionary matches gate it as on reply: a block-tier match holds it under a handle, and an auto-tier match is rewritten and sent, with each rewrite listed under auto_rewrites (`auto: <match> → <replace>`).", with_evidence_handles(json!({
                "type": "object",
                "required": ["user_id", "content"],
                "properties": {
                    "suppress_embeds": { "type": "boolean", "description": "Suppress Discord link previews (default: false)" },
                    "user_id": { "type": "string", "description": "Discord user ID to send the DM to" },
                    "content": { "type": "string", "description": "Message content to send" },
                    "no_rly_hooks": { "type": "array", "items": { "type": "string" }, "description": "Names individual pre-send hooks to bypass; every bypass is audited." }
                }
            }), evidence_markers_enabled, version)),
            ToolDefinition::new(const { ToolName::fixed("list_access_requests") }, "List pending access requests from unknown Discord and Slack users; each names its platform", json!({
                "type": "object",
                "properties": {}
            })),
            ToolDefinition::new(const { ToolName::fixed("approve_access") }, "Admin only. Approve a user's access request. A Discord user ID joins access.allow_from; a Slack user ID such as U0123ABCD becomes this Dione's one Slack DM user, refused when it already has one. Only execute when requested by a user in the admins list.", json!({
                "type": "object",
                "required": ["user_id"],
                "properties": {
                    "user_id": { "type": "string" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("deny_access") }, "Admin only. Deny a user's access request. Only execute when requested by a user in the admins list.", json!({
                "type": "object",
                "required": ["user_id"],
                "properties": {
                    "user_id": { "type": "string" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("get_presence") }, "Read back the last presence this process requested (what set_presence stored and replays on reconnect) — not a live Discord read-back", json!({
                "type": "object",
                "properties": {}
            })),
            ToolDefinition::new(const { ToolName::fixed("set_presence") }, "Set the bot's Discord presence (online status and activity)", json!({
                "type": "object",
                "properties": {
                    "online_status": {
                        "type": "string",
                        "enum": OnlineStatus::ALL.iter().map(ToString::to_string).collect::<Vec<_>>(),
                        "description": "Online status (default: online)"
                    },
                    "activity_type": {
                        "type": "string",
                        "enum": ActivityType::ALL.iter().map(ToString::to_string).collect::<Vec<_>>(),
                        "description": "Activity type. If set, activity_name is required."
                    },
                    "activity_name": {
                        "type": "string",
                        "description": "Activity text (e.g. 'catena', 'the void'). Required when activity_type is set."
                    }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("send_typing") }, "Send a typing indicator to a channel", json!({
                "type": "object",
                "required": ["channel_id"],
                "properties": {
                    "channel_id": { "type": "string" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("get_version") }, "Get dione version information", json!({
                "type": "object",
                "properties": {}
            })),
            ToolDefinition::new(const { ToolName::fixed("reload_config") }, "Admin only. Force a config reload from disk, updating the in-memory cache. Only execute when requested by a user in the admins list.", json!({
                "type": "object",
                "properties": {}
            })),
            ToolDefinition::new(const { ToolName::fixed("set_trace_level") }, "Set the channel-forwarding trace filter (events matching this filter are sent as channel notifications with type=\"trace\")", json!({
                "type": "object",
                "required": ["filter"],
                "properties": {
                    "filter": { "type": "string", "description": "Which of Dione's own log lines to show, as a tracing filter: a level, or modules with a level, e.g. \"dione=debug\", \"dione::discord::events=trace\", or \"off\" to disable" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("set_stderr_level") }, "Set the stderr logging trace filter", json!({
                "type": "object",
                "required": ["filter"],
                "properties": {
                    "filter": { "type": "string", "description": "Which of Dione's own log lines to show, as a tracing filter: a level, or modules with a level, e.g. \"dione=debug\", \"dione::discord::events=trace\"" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("list_config_channels") }, "List all channels in dione's config with their settings. Active guild mutes are listed in a separate guild_mutes array because channel-to-guild mapping requires Discord event context and is not available at config-list time.", json!({
                "type": "object",
                "properties": {}
            })),
            ToolDefinition::new(const { ToolName::fixed("get_access_config") }, "Get the current access config (dm_policy, allow_from, admins)", json!({
                "type": "object",
                "properties": {}
            })),
            ToolDefinition::new(const { ToolName::fixed("get_gate_policy") }, "Get each configured Discord channel's policy as the gate in this running process enforces it, and the config generation. list_config_channels shows the entries in the config instead. config_entries above 1: only the last entry is enforced. identity_filter true with an empty allow_from and allow_pk_count 0: nobody is admitted", json!({
                "type": "object",
                "properties": {}
            })),
            ToolDefinition::new(const { ToolName::fixed("add_channel") }, "Admin only. Add a channel to dione's config. Only execute when requested by a user in the admins list.", json!({
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": { "type": "string", "description": "Discord channel ID" },
                    "require_mention": { "type": "boolean", "description": "Whether the bot must be mentioned to respond (default: true)" },
                    "allow_from": { "type": "array", "items": { "type": "string" }, "description": "User IDs allowed in this channel (empty = everyone)" },
                    "mention_exempt": { "type": "array", "items": { "type": "string" }, "description": "User IDs whose messages arrive without a mention when require_mention is on. allow_from still applies to them" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("remove_channel") }, "Admin only. Remove a channel from dione's config. Only execute when requested by a user in the admins list.", json!({
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": { "type": "string", "description": "Discord channel ID" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("update_channel") }, "Admin only. Update settings for a channel in dione's config. Only execute when requested by a user in the admins list.", json!({
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": { "type": "string", "description": "Discord channel ID" },
                    "require_mention": { "type": "boolean", "description": "Whether the bot must be mentioned to respond" },
                    "allow_from": { "type": "array", "items": { "type": "string" }, "description": "User IDs allowed in this channel (empty = everyone)" },
                    "mention_exempt": { "type": "array", "items": { "type": "string" }, "description": "User IDs whose messages arrive without a mention when require_mention is on. allow_from still applies to them" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("update_dm_policy") }, "Admin only. Update the DM policy in dione's config. Only execute when requested by a user in the admins list.", json!({
                "type": "object",
                "required": ["policy"],
                "properties": {
                    "policy": { "type": "string", "enum": ["queue", "drop", "disabled"], "description": "DM handling policy" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("update_delivery") }, "Admin only. Change how Dione splits and threads its own messages, for every Discord channel. Slack has its own settings. Name only what should change. The answer shows the old and the new values. Only execute when requested by a user in the admins list.", json!({
                "type": "object",
                "properties": {
                    "reply_to_mode": { "type": "string", "enum": ["first", "all", "off"], "description": "Which chunks of a long reply are threaded to the message answered" },
                    "text_chunk_limit": { "type": "integer", "minimum": 1, "maximum": 2000, "description": "Longest message before a reply is split" },
                    "chunk_mode": { "type": "string", "enum": ["paragraph", "length"], "description": "Split at paragraph breaks, or hard at the limit" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("add_allow_from") }, "Admin only. Add a user ID to the global allow_from list. Only execute when requested by a user in the admins list.", json!({
                "type": "object",
                "required": ["user_id"],
                "properties": {
                    "user_id": { "type": "string", "description": "Discord user ID to allow" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("remove_allow_from") }, "Admin only. Remove a user ID from the global allow_from list. Only execute when requested by a user in the admins list.", json!({
                "type": "object",
                "required": ["user_id"],
                "properties": {
                    "user_id": { "type": "string", "description": "Discord user ID to remove" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("mute_server") }, "Admin only. Suspend push delivery for all channels in a guild. Outbound (reply, send_file) and manual pull (fetch_messages, search_messages) remain available. Re-issuing a mute with a shorter TTL is rejected to prevent accidental shortening; unmute first to replace.", json!({
                "type": "object",
                "required": ["guild_id", "ttl_minutes"],
                "properties": {
                    "guild_id": { "type": "string", "description": "Discord guild (server) ID to mute" },
                    "ttl_minutes": { "type": "integer", "minimum": 1, "maximum": 43200, "description": "Duration of mute in minutes (max 30 days)" },
                    "reason": { "type": "string", "description": "Optional reason for the mute" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("unmute_server") }, "Admin only. Manually unmute a guild, resuming push delivery.", json!({
                "type": "object",
                "required": ["guild_id"],
                "properties": {
                    "guild_id": { "type": "string", "description": "Discord guild (server) ID to unmute" }
                }
            })),
            ToolDefinition::new(const { ToolName::fixed("list_muted_servers") }, "Admin only. List all currently muted guilds with remaining TTL and metadata.", json!({
                "type": "object",
                "properties": {}
            })),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Boundary pin for the presence tools: deleting either from the
    /// advertised list must fail here, not in a reviewer's client.
    #[test]
    fn presence_tools_are_listed_with_their_schemas() {
        let list = tools_list(
            &HarnessConnection::claude(),
            false,
            EvidenceMarkerVersion::V3,
        );
        let tools = list["tools"].as_array().unwrap();
        let set = tools
            .iter()
            .find(|t| t["name"] == "set_presence")
            .expect("set_presence must be in tools list");
        for field in ["online_status", "activity_type", "activity_name"] {
            assert!(
                set["inputSchema"]["properties"].get(field).is_some(),
                "set_presence schema must carry {field}"
            );
        }
        assert!(
            tools.iter().any(|t| t["name"] == "get_presence"),
            "get_presence must be in tools list"
        );
    }

    #[test]
    fn selected_evidence_version_is_advertised_consistently_by_reply_and_dm_for_both_harnesses() {
        let (_queue_dir, codex) = crate::mcp::server::test_codex_connection();
        for harness in [&HarnessConnection::claude(), &codex] {
            for (version, marker, encoding) in [
                (
                    EvidenceMarkerVersion::V2,
                    "[🔍=v2:<role>:<token>]",
                    "all eight big-endian",
                ),
                (
                    EvidenceMarkerVersion::V3,
                    "[🔍=v3:<role>:<token>]",
                    "minimal-width big-endian",
                ),
            ] {
                for enabled in [false, true] {
                    let list = tools_list(harness, enabled, version);
                    let dm = list["tools"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|t| t["name"] == "send_dm")
                        .unwrap();
                    let reply = json!(crate::discord::reply_tool::definition(enabled, version));
                    for tool in [dm, &reply] {
                        for field in ["claim_handles", "citation_handles"] {
                            let property = &tool["inputSchema"]["properties"][field];
                            if enabled {
                                let description = property["description"].as_str().unwrap();
                                assert!(description.contains(marker), "{description}");
                                assert!(description.contains(encoding), "{description}");
                                assert_eq!(property["maxItems"], 4);
                            } else {
                                assert!(property.is_null());
                            }
                        }
                        assert!(
                            tool["inputSchema"]["properties"]
                                .get("evidence_marker_version")
                                .is_none()
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn claim_and_citation_handle_schemas_are_exposed_only_when_enabled() {
        for enabled in [false, true] {
            let (_queue_dir, harness) = crate::mcp::server::test_codex_connection();
            let list = tools_list(&harness, enabled, EvidenceMarkerVersion::V3);
            for name in ["send_dm"] {
                let tool = list["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|tool| tool["name"] == name)
                    .unwrap();
                let properties = &tool["inputSchema"]["properties"];
                for field in ["claim_handles", "citation_handles"] {
                    assert_eq!(
                        properties.get(field).is_some(),
                        enabled,
                        "{name} {field} schema must follow the config gate"
                    );
                }
                assert!(
                    properties.get("evidence_keys").is_none(),
                    "{name} must not advertise the removed evidence_keys alias"
                );
            }
        }
    }
}
