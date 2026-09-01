//! Tool dispatch: routes `tools/call` requests to the correct handler.

use crate::{
    codex::{
        CodexThreadId, ConsumerId, DeliveryToken, EventId, PublicationAttemptResult, consumer_ttl,
        domain::QuarantineReason, lease_duration, timeout_response, wait_duration,
    },
    config_store::{ConfigStore, DiscordId},
    evidence::{EvidenceKeys, parse_tool_evidence_keys},
    mcp::{
        ids::Snowflake,
        server::DioneServer,
        tools::{
            access::{approve_access, deny_access, list_access_requests},
            bot_state::{get_presence, send_typing, set_presence},
            diagnostics::{get_version, set_stderr_level, set_trace_level},
            introspection::{
                get_channel, get_member, get_user, list_channels, list_emojis, list_guilds,
                list_roles,
            },
            management::{create_thread, delete_message, pin_message, unpin_message},
            messaging::{
                ReplyToolOptions, deliver_nonce_bound_event_reply, download_attachment,
                edit_message_with_hook_overrides, fetch_messages, fetch_new_since, fetch_pins,
                get_message, prepare_nonce_bound_event_reply, react as discord_react, release_held,
                rephrase_held, reply_with_evidence_and_hook_overrides,
                send_dm_with_evidence_and_hook_overrides, send_file_with_hook_overrides,
            },
            no_rly::{no_rly_condense, no_rly_stats, no_rly_vacuum},
            render::{render_latex, render_latex_to_channel_with_hook_overrides},
            search::{SearchParams, search_messages},
        },
    },
    pre_send::HookName,
};
use serde_json::{Value, json};

fn check_admin_gate(config: &crate::config::LoadedConfig) -> Result<(), String> {
    if config.access.admin_only_mutations {
        Err("admin_only_mutations is enabled; config mutation tools are disabled".to_string())
    } else {
        Ok(())
    }
}

fn mutation_receipt(outcome: crate::config::ConfigMutationOutcome) -> Value {
    match outcome.durability {
        crate::config::ConfigDurability::Durable => json!({
            "ok": true,
            "generation": outcome.generation,
            "durability": "durable",
        }),
        crate::config::ConfigDurability::Unknown { warning } => json!({
            "ok": true,
            "generation": outcome.generation,
            "durability": "unknown",
            "warning": warning,
        }),
    }
}

fn mutation_receipt_with(
    outcome: crate::config::ConfigMutationOutcome,
    key: &str,
    value: impl Into<Value>,
) -> Value {
    let mut receipt = mutation_receipt(outcome);
    receipt[key] = value.into();
    receipt
}

/// Dispatch a `tools/call` request to the appropriate handler.
///
/// Returns an MCP tool-result `Value` on success, or a `String` error message
/// that the caller wraps into a JSON-RPC error response.
pub(crate) async fn call_tool(
    server: &DioneServer,
    name: &str,
    args: Value,
) -> Result<Value, String> {
    let config = crate::config::load_config(&server.state_dir);

    let result = match name {
        // Durable Codex receive loop
        "bind_codex_thread" => {
            let binding = server
                .codex_thread_binding
                .as_ref()
                .ok_or_else(|| "bind_codex_thread is only available in Codex mode".to_string())?;
            let thread_id = CodexThreadId::parse(parse_str(&args, "thread_id")?)
                .map_err(|error| error.to_string())?;
            server
                .codex_queue
                .as_ref()
                .ok_or_else(|| "Codex queue is unavailable".to_string())?
                .bind_live_thread(Some(thread_id.clone()))
                .await
                .map_err(|error| error.to_string())?;
            if binding.receiver_count() == 0 {
                return Err("Codex live delivery worker is unavailable".to_string());
            }
            binding.send_if_modified(|current| {
                if current.as_ref() == Some(&thread_id) {
                    false
                } else {
                    *current = Some(thread_id.clone());
                    true
                }
            });
            json!({ "bound": true, "thread_id": thread_id })
        }
        "next_event" => {
            let queue = server
                .codex_queue
                .as_ref()
                .ok_or_else(|| "next_event is only available in Codex mode".to_string())?;
            let consumer_id = ConsumerId::parse(parse_str(&args, "consumer_id")?)
                .map_err(|error| error.to_string())?;
            let wait = wait_duration(args.get("wait_seconds").and_then(Value::as_u64));
            let lease = lease_duration(args.get("lease_seconds").and_then(Value::as_u64));
            match queue
                .next_event(&consumer_id, wait, lease)
                .await
                .map_err(|error| error.to_string())?
            {
                Some(event) => serde_json::to_value(event)
                    .map_err(|error| format!("failed to serialize leased event: {error}"))?,
                None => timeout_response(),
            }
        }
        "ack_event" => {
            let queue = server
                .codex_queue
                .as_ref()
                .ok_or_else(|| "ack_event is only available in Codex mode".to_string())?;
            let consumer_id = ConsumerId::parse(parse_str(&args, "consumer_id")?)
                .map_err(|error| error.to_string())?;
            let raw_token = parse_str(&args, "delivery_token")?;
            let token = DeliveryToken::parse(raw_token).map_err(|error| error.to_string())?;
            queue
                .acknowledge(&consumer_id, &token)
                .await
                .map_err(|error| error.to_string())?;
            json!({ "acknowledged": true })
        }
        "event_queue_status" => {
            let queue = server
                .codex_queue
                .as_ref()
                .ok_or_else(|| "event_queue_status is only available in Codex mode".to_string())?;
            serde_json::to_value(queue.status().await)
                .map_err(|error| format!("failed to serialize queue status: {error}"))?
        }
        "ensure_logical_consumer" => {
            let queue = server.codex_queue.as_ref().ok_or_else(|| {
                "ensure_logical_consumer is only available in Codex mode".to_string()
            })?;
            let logical_consumer = parse_str(&args, "logical_consumer")?;
            let renewal_secret = parse_str(&args, "renewal_secret")?;
            let ttl = consumer_ttl(args.get("ttl_seconds").and_then(Value::as_u64));
            let registration = queue
                .ensure_logical_consumer(logical_consumer, renewal_secret, ttl)
                .await
                .map_err(|error| error.to_string())?;
            serde_json::to_value(registration).map_err(|error| {
                format!("failed to serialize logical consumer registration: {error}")
            })?
        }
        "next_logical_event" => {
            let queue = server
                .codex_queue
                .as_ref()
                .ok_or_else(|| "next_logical_event is only available in Codex mode".to_string())?;
            let wait = wait_duration(args.get("wait_seconds").and_then(Value::as_u64));
            let lease = lease_duration(args.get("lease_seconds").and_then(Value::as_u64));
            match queue
                .next_logical_event(
                    parse_str(&args, "logical_consumer")?,
                    parse_str(&args, "renewal_secret")?,
                    parse_str(&args, "generation_id")?,
                    wait,
                    lease,
                )
                .await
                .map_err(|error| error.to_string())?
            {
                Some(event) => serde_json::to_value(event)
                    .map_err(|error| format!("failed to serialize leased event: {error}"))?,
                None => timeout_response(),
            }
        }
        "ack_silenced_event" => {
            let queue = server
                .codex_queue
                .as_ref()
                .ok_or_else(|| "ack_silenced_event is only available in Codex mode".to_string())?;
            queue
                .acknowledge_logical_silence(
                    parse_str(&args, "logical_consumer")?,
                    parse_str(&args, "renewal_secret")?,
                    parse_str(&args, "generation_id")?,
                    parse_str(&args, "delivery_token")?,
                )
                .await
                .map_err(|error| error.to_string())?;
            json!({ "acknowledged": true, "disposition": "silenced" })
        }
        "ack_published_event" => {
            let queue = server
                .codex_queue
                .as_ref()
                .ok_or_else(|| "ack_published_event is only available in Codex mode".to_string())?;
            let message_id = queue
                .acknowledge_logical_published(
                    parse_str(&args, "logical_consumer")?,
                    parse_str(&args, "renewal_secret")?,
                    parse_str(&args, "generation_id")?,
                    parse_str(&args, "delivery_token")?,
                )
                .await
                .map_err(|error| error.to_string())?;
            json!({
                "acknowledged": true,
                "disposition": "published",
                "message_id": message_id.get(),
            })
        }
        "logical_consumer_status" => {
            let queue = server.codex_queue.as_ref().ok_or_else(|| {
                "logical_consumer_status is only available in Codex mode".to_string()
            })?;
            serde_json::to_value(
                queue
                    .logical_consumer_status(
                        parse_str(&args, "logical_consumer")?,
                        parse_str(&args, "renewal_secret")?,
                        parse_str(&args, "generation_id")?,
                    )
                    .await
                    .map_err(|error| error.to_string())?,
            )
            .map_err(|error| format!("failed to serialize logical consumer status: {error}"))?
        }
        "enter_consumer_quarantine" => {
            let queue = server.codex_queue.as_ref().ok_or_else(|| {
                "enter_consumer_quarantine is only available in Codex mode".to_string()
            })?;
            if parse_str(&args, "reason")? != "parser_violation" {
                return Err("plugin quarantine reason must be parser_violation".to_string());
            }
            let event_id = args
                .get("event_id")
                .and_then(Value::as_u64)
                .map(EventId::new)
                .ok_or_else(|| "event_id must be a non-negative integer".to_string())?;
            queue
                .enter_logical_quarantine(
                    parse_str(&args, "logical_consumer")?,
                    parse_str(&args, "renewal_secret")?,
                    parse_str(&args, "generation_id")?,
                    event_id,
                    parse_str(&args, "delivery_token")?,
                    QuarantineReason::ParserViolation,
                    parse_str(&args, "terminal_output_digest")?,
                    parse_str(&args, "evidence_pointer")?,
                    parse_str(&args, "session")?,
                    parse_str(&args, "turn")?,
                )
                .await
                .map_err(|error| error.to_string())?;
            json!({ "quarantined": true, "event_id": event_id })
        }
        "reply_for_event" => reply_for_event(server, config.clone(), &args).await?,
        "register_event_consumer" => {
            let queue = server.codex_queue.as_ref().ok_or_else(|| {
                "register_event_consumer is only available in Codex mode".to_string()
            })?;
            let label = parse_str(&args, "label")?.trim();
            if label.is_empty() || label.len() > 120 {
                return Err("label must contain 1 to 120 characters".to_string());
            }
            let ttl = consumer_ttl(args.get("ttl_seconds").and_then(Value::as_u64));
            let make_primary = args
                .get("make_primary")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let claim_unassigned = args
                .get("claim_unassigned")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let registration = queue
                .register_consumer(label.to_owned(), ttl, make_primary, claim_unassigned)
                .await
                .map_err(|error| error.to_string())?;
            serde_json::to_value(registration)
                .map_err(|error| format!("failed to serialize consumer registration: {error}"))?
        }
        "handoff_event_consumer" => {
            let queue = server.codex_queue.as_ref().ok_or_else(|| {
                "handoff_event_consumer is only available in Codex mode".to_string()
            })?;
            let from = ConsumerId::parse(parse_str(&args, "from_consumer_id")?)
                .map_err(|error| error.to_string())?;
            let to = ConsumerId::parse(parse_str(&args, "to_consumer_id")?)
                .map_err(|error| error.to_string())?;
            let move_pending = args
                .get("move_pending")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let result = queue
                .handoff(&from, &to, move_pending)
                .await
                .map_err(|error| error.to_string())?;
            serde_json::to_value(result)
                .map_err(|error| format!("failed to serialize consumer handoff: {error}"))?
        }
        "claim_event_consumer" => {
            let queue = server.codex_queue.as_ref().ok_or_else(|| {
                "claim_event_consumer is only available in Codex mode".to_string()
            })?;
            let consumer_id = ConsumerId::parse(parse_str(&args, "consumer_id")?)
                .map_err(|error| error.to_string())?;
            let claim_orphaned = args
                .get("claim_orphaned")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let claimed_events = queue
                .claim_primary(&consumer_id, claim_orphaned)
                .await
                .map_err(|error| error.to_string())?;
            json!({
                "primary_consumer_id": consumer_id,
                "claimed_events": claimed_events
            })
        }

        // Messaging
        "reply" => {
            let ctx = server.messaging_ctx(config.clone());
            let channel_id = parse_id(&args, "channel_id")?.channel();
            let content = args
                .get("content")
                .and_then(Value::as_str)
                .ok_or_else(|| "missing content".to_string())?;
            let reply_to = parse_optional_id(&args, "reply_to_message_id")?.map(Snowflake::message);
            let suppress_ping = args
                .get("suppress_ping")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let no_rly_hooks = parse_hook_overrides(&args)?;
            let evidence_keys = if config.delivery.evidence_markers_enabled {
                parse_tool_evidence_keys(&args)?
            } else {
                EvidenceKeys::empty()
            };
            reply_with_evidence_and_hook_overrides(
                &ctx,
                channel_id,
                content,
                reply_to,
                ReplyToolOptions {
                    suppress_ping,
                    no_rly_hooks: &no_rly_hooks,
                    evidence_keys: &evidence_keys,
                },
            )
            .await
        }
        "no_rly" => {
            let ctx = server.messaging_ctx(config.clone());
            let handle = parse_str(&args, "handle")?;
            release_held(&ctx, handle).await
        }
        "rephrase" => {
            let ctx = server.messaging_ctx(config.clone());
            let handle = parse_str(&args, "handle")?;
            let content = args
                .get("content")
                .and_then(Value::as_str)
                .ok_or_else(|| "missing content".to_string())?;
            rephrase_held(&ctx, handle, content).await
        }
        "no_rly_stats" => {
            let ctx = server.no_rly_ctx(config.clone());
            // A present-but-wrong-type filter arg is a caller error, not a
            // silent "no filter" — otherwise `since_days: "7"` returns all-time
            // stats presented as if filtered.
            let since_days = optional_u64(&args, "since_days")?;
            let outcome = optional_str(&args, "outcome")?;
            let pattern = optional_str(&args, "pattern")?;
            no_rly_stats(&ctx, since_days, outcome, pattern).await
        }
        "no_rly_condense" => {
            let ctx = server.no_rly_ctx(config.clone());
            let older_than_days = args.get("older_than_days").and_then(Value::as_u64);
            no_rly_condense(&ctx, older_than_days).await
        }
        "no_rly_vacuum" => {
            let ctx = server.no_rly_ctx(config.clone());
            let older_than_days = args.get("older_than_days").and_then(Value::as_u64);
            no_rly_vacuum(&ctx, older_than_days).await
        }
        "react" => {
            let ctx = server.messaging_ctx(config.clone());
            let channel_id = parse_id(&args, "channel_id")?.channel();
            let message_id = parse_id(&args, "message_id")?.message();
            let emoji = args
                .get("emoji")
                .and_then(Value::as_str)
                .ok_or_else(|| "missing emoji".to_string())?;
            discord_react(&ctx, channel_id, message_id, emoji).await
        }
        "edit_message" => {
            let ctx = server.messaging_ctx(config.clone());
            let channel_id = parse_id(&args, "channel_id")?.channel();
            let message_id = parse_id(&args, "message_id")?.message();
            let content = args
                .get("content")
                .and_then(Value::as_str)
                .ok_or_else(|| "missing content".to_string())?;
            let no_rly_hooks = parse_hook_overrides(&args)?;
            edit_message_with_hook_overrides(&ctx, channel_id, message_id, content, &no_rly_hooks)
                .await
        }
        "fetch_messages" => {
            let ctx = server.messaging_ctx(config.clone());
            let channel_id = parse_id(&args, "channel_id")?.channel();
            let before = parse_strict_optional_id(&args, "before")?.map(|s| s.message());
            let after = parse_strict_optional_id(&args, "after")?.map(|s| s.message());
            let limit = parse_limit(&args, 20);
            fetch_messages(&ctx, channel_id, before, after, limit).await
        }
        "fetch_new_since" => {
            let ctx = server.messaging_ctx(config.clone());
            let channel_id = parse_id(&args, "channel_id")?.channel();
            let after_message_id = parse_id(&args, "after_message_id")?.message();
            let limit = parse_limit(&args, 20);
            fetch_new_since(&ctx, channel_id, after_message_id, limit).await
        }
        "fetch_pins" => {
            let ctx = server.messaging_ctx(config.clone());
            let channel_id = parse_id(&args, "channel_id")?.channel();
            fetch_pins(&ctx, channel_id).await
        }
        "download_attachment" => {
            let ctx = server.messaging_ctx(config.clone());
            let channel_id = parse_id(&args, "channel_id")?.channel();
            let message_id = parse_id(&args, "message_id")?.message();
            download_attachment(&ctx, channel_id, message_id).await
        }
        "get_message" => {
            let ctx = server.messaging_ctx(config.clone());
            let channel_id = parse_id(&args, "channel_id")?.channel();
            let message_id = parse_id(&args, "message_id")?.message();
            get_message(&ctx, channel_id, message_id).await
        }
        "search_messages" => {
            let ctx = server.messaging_ctx(config.clone());
            let guild_id = parse_id(&args, "guild_id")?.guild();
            let params: SearchParams =
                serde_json::from_value(args).map_err(|e| format!("invalid search params: {e}"))?;
            search_messages(&ctx, guild_id, params).await
        }

        "send_file" => {
            let ctx = server.messaging_ctx(config.clone());
            let channel_id = parse_id(&args, "channel_id")?.channel();
            let file_path = args
                .get("file_path")
                .and_then(Value::as_str)
                .ok_or_else(|| "missing file_path".to_string())?;
            let caption = args.get("caption").and_then(Value::as_str);
            let no_rly_hooks = parse_hook_overrides(&args)?;
            send_file_with_hook_overrides(&ctx, channel_id, file_path, caption, &no_rly_hooks).await
        }

        "send_dm" => {
            let ctx = server.messaging_ctx(config.clone());
            let user_id = parse_id(&args, "user_id")?.user();
            let content = args
                .get("content")
                .and_then(Value::as_str)
                .ok_or_else(|| "missing content".to_string())?;
            let no_rly_hooks = parse_hook_overrides(&args)?;
            let evidence_keys = if config.delivery.evidence_markers_enabled {
                parse_tool_evidence_keys(&args)?
            } else {
                EvidenceKeys::empty()
            };
            send_dm_with_evidence_and_hook_overrides(
                &ctx,
                user_id,
                content,
                &no_rly_hooks,
                &evidence_keys,
            )
            .await
        }

        // Introspection
        "list_guilds" => {
            let ctx = server.introspection_ctx(config.clone());
            list_guilds(&ctx).await
        }
        "list_channels" => {
            let ctx = server.introspection_ctx(config.clone());
            let guild_id = parse_id(&args, "guild_id")?.guild();
            list_channels(&ctx, guild_id).await
        }
        "get_channel" => {
            let ctx = server.introspection_ctx(config.clone());
            let channel_id = parse_id(&args, "channel_id")?.channel();
            get_channel(&ctx, channel_id).await
        }
        "get_user" => {
            let ctx = server.introspection_ctx(config.clone());
            let user_id = parse_id(&args, "user_id")?.user();
            get_user(&ctx, user_id).await
        }
        "get_member" => {
            let ctx = server.introspection_ctx(config.clone());
            let guild_id = parse_id(&args, "guild_id")?.guild();
            let user_id = parse_id(&args, "user_id")?.user();
            get_member(&ctx, guild_id, user_id).await
        }
        "list_roles" => {
            let ctx = server.introspection_ctx(config.clone());
            let guild_id = parse_id(&args, "guild_id")?.guild();
            list_roles(&ctx, guild_id).await
        }
        "list_emojis" => {
            let ctx = server.introspection_ctx(config.clone());
            let guild_id = parse_id(&args, "guild_id")?.guild();
            list_emojis(&ctx, guild_id).await
        }

        // Management
        "pin_message" => {
            let ctx = server.management_ctx(config.clone());
            let channel_id = parse_id(&args, "channel_id")?.channel();
            let message_id = parse_id(&args, "message_id")?.message();
            pin_message(&ctx, channel_id, message_id).await
        }
        "unpin_message" => {
            let ctx = server.management_ctx(config.clone());
            let channel_id = parse_id(&args, "channel_id")?.channel();
            let message_id = parse_id(&args, "message_id")?.message();
            unpin_message(&ctx, channel_id, message_id).await
        }
        "create_thread" => {
            let ctx = server.management_ctx(config.clone());
            let channel_id = parse_id(&args, "channel_id")?.channel();
            let message_id = parse_optional_id(&args, "message_id")?.map(Snowflake::message);
            let name = args
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| "missing name".to_string())?;
            create_thread(&ctx, channel_id, message_id, name).await
        }
        "delete_message" => {
            let ctx = server.management_ctx(config.clone());
            let channel_id = parse_id(&args, "channel_id")?.channel();
            let message_id = parse_id(&args, "message_id")?.message();
            delete_message(&ctx, channel_id, message_id).await
        }

        // Access
        "list_access_requests" => {
            let ctx = server.access_ctx(config.clone());
            list_access_requests(&ctx).await
        }
        "approve_access" => {
            check_admin_gate(&config)?;
            let ctx = server.access_ctx(config.clone());
            let user_id = parse_id(&args, "user_id")?.user();
            approve_access(&ctx, user_id).await
        }
        "deny_access" => {
            check_admin_gate(&config)?;
            let ctx = server.access_ctx(config.clone());
            let user_id = parse_id(&args, "user_id")?.user();
            deny_access(&ctx, user_id).await
        }

        // Config management — read-only (no ConfigStore mutation needed)
        "list_config_channels" => {
            let mut result = ConfigStore::list_channels(&server.state_dir);
            // Annotate with active guild mutes so the caller sees muted guilds
            // alongside the channel list (channels don't carry guild_id, so
            // per-channel annotation isn't possible).
            if let Some(store) = crate::mute_store::global() {
                let mutes: Vec<Value> = store
                    .list_muted()
                    .into_iter()
                    .map(|m| {
                        json!({
                            "guild_id": m.guild_id.to_string(),
                            "muted_until": m.muted_until.to_rfc3339(),
                            "remaining_seconds": m.remaining_seconds(),
                            "cutoff_event_id": m.cutoff_event_id,
                        })
                    })
                    .collect();
                if !mutes.is_empty() {
                    result["guild_mutes"] = json!(mutes);
                }
            }
            result
        }
        "get_access_config" => ConfigStore::get_access(&server.state_dir),

        // Config management — mutations (serialized through ConfigRuntime, admin-gated)
        "add_channel" => {
            check_admin_gate(&config)?;
            let id = parse_str(&args, "id")?.to_owned();
            let response_id = id.clone();
            DiscordId::parse(&id)?;
            let require_mention = args.get("require_mention").and_then(Value::as_bool);
            let allow_from = parse_string_array(&args, "allow_from").unwrap_or_default();
            for af in &allow_from {
                DiscordId::parse(af)?;
            }
            match crate::config::ConfigRuntime::new(server.state_dir.clone())
                .mutate(move |editor| {
                    editor.add_channel_entry(&id, require_mention.unwrap_or(true), allow_from)
                })
                .await
            {
                Ok(outcome) => mutation_receipt_with(outcome, "id", response_id),
                Err(e) => json!({ "error": e.to_string() }),
            }
        }
        "remove_channel" => {
            check_admin_gate(&config)?;
            let id = parse_str(&args, "id")?.to_owned();
            let response_id = id.clone();
            DiscordId::parse(&id)?;
            match crate::config::ConfigRuntime::new(server.state_dir.clone())
                .mutate(move |editor| editor.remove_channel_entry(&id))
                .await
            {
                Ok(outcome) => mutation_receipt_with(outcome, "id", response_id),
                Err(e) => json!({ "error": e.to_string() }),
            }
        }
        "update_channel" => {
            check_admin_gate(&config)?;
            let id = parse_str(&args, "id")?.to_owned();
            let response_id = id.clone();
            DiscordId::parse(&id)?;
            let require_mention = args.get("require_mention").and_then(Value::as_bool);
            let allow_from = parse_string_array(&args, "allow_from");
            if require_mention.is_none() && allow_from.is_none() {
                json!({ "error": "at least one of require_mention or allow_from must be provided" })
            } else {
                if let Some(ref af) = allow_from {
                    for entry in af {
                        DiscordId::parse(entry)?;
                    }
                }
                match crate::config::ConfigRuntime::new(server.state_dir.clone())
                    .mutate(move |editor| {
                        editor.update_channel_entry(&id, require_mention, allow_from)
                    })
                    .await
                {
                    Ok(outcome) => mutation_receipt_with(outcome, "id", response_id),
                    Err(e) => json!({ "error": e.to_string() }),
                }
            }
        }
        "update_dm_policy" => {
            check_admin_gate(&config)?;
            let policy = parse_str(&args, "policy")?.to_owned();
            let response_policy = policy.clone();
            if !matches!(policy.as_str(), "drop" | "queue" | "disabled") {
                json!({ "error": format!("invalid dm_policy: {policy}; must be one of: drop, queue, disabled") })
            } else {
                match crate::config::ConfigRuntime::new(server.state_dir.clone())
                    .mutate(move |editor| {
                        editor.set_dm_policy(&policy);
                        Ok(())
                    })
                    .await
                {
                    Ok(outcome) => mutation_receipt_with(outcome, "dm_policy", response_policy),
                    Err(e) => json!({ "error": e.to_string() }),
                }
            }
        }
        "add_allow_from" => {
            check_admin_gate(&config)?;
            let user_id = parse_str(&args, "user_id")?.to_owned();
            let response_user_id = user_id.clone();
            DiscordId::parse(&user_id)?;
            match crate::config::ConfigRuntime::new(server.state_dir.clone())
                .mutate(move |editor| editor.add_to_allow_from(&user_id))
                .await
            {
                Ok(outcome) => mutation_receipt_with(outcome, "user_id", response_user_id),
                Err(e) => json!({ "error": e.to_string() }),
            }
        }
        "remove_allow_from" => {
            check_admin_gate(&config)?;
            let user_id = parse_str(&args, "user_id")?.to_owned();
            let response_user_id = user_id.clone();
            DiscordId::parse(&user_id)?;
            match crate::config::ConfigRuntime::new(server.state_dir.clone())
                .mutate(move |editor| editor.remove_from_allow_from(&user_id))
                .await
            {
                Ok(outcome) => mutation_receipt_with(outcome, "user_id", response_user_id),
                Err(e) => json!({ "error": e.to_string() }),
            }
        }

        // Bot state
        "send_typing" => {
            let ctx = server.bot_state_ctx(config.clone());
            let channel_id = parse_id(&args, "channel_id")?.channel();
            send_typing(&ctx, channel_id).await
        }
        "get_presence" => {
            let ctx = server.bot_state_ctx(config.clone());
            get_presence(&ctx).await
        }
        "set_presence" => {
            let ctx = server.bot_state_ctx(config.clone());
            let online_status = args
                .get("online_status")
                .and_then(Value::as_str)
                .unwrap_or("online");
            let activity_type = args.get("activity_type").and_then(Value::as_str);
            let activity_name = args.get("activity_name").and_then(Value::as_str);
            set_presence(&ctx, online_status, activity_type, activity_name).await
        }

        // Rendering
        "render_latex" => {
            let latex = args
                .get("latex")
                .and_then(Value::as_str)
                .ok_or_else(|| "missing latex".to_string())?;
            render_latex(latex).await
        }
        "render_latex_to_channel" => {
            let ctx = server.messaging_ctx(config.clone());
            let channel_id = parse_id(&args, "channel_id")?.channel();
            let latex = args
                .get("latex")
                .and_then(Value::as_str)
                .ok_or_else(|| "missing latex".to_string())?;
            let caption = args.get("caption").and_then(Value::as_str);
            let no_rly_hooks = parse_hook_overrides(&args)?;
            render_latex_to_channel_with_hook_overrides(
                &ctx,
                channel_id,
                latex,
                caption,
                &no_rly_hooks,
            )
            .await
        }

        // Diagnostics
        "reload_config" => {
            check_admin_gate(&config)?;
            // Async entry: serialized under the config writer, file I/O on
            // the blocking pool — never blocks the async runtime.
            let (_, error) = crate::config::ConfigRuntime::new(server.state_dir.clone())
                .reload()
                .await;
            match error {
                Some(e) => json!({ "error": e }),
                None => json!({ "ok": true }),
            }
        }
        "get_version" => get_version().await,

        // Guild mute management (admin-gated)
        "mute_server" => {
            check_admin_gate(&config)?;
            let guild_id_str = parse_str(&args, "guild_id")?;
            DiscordId::parse(guild_id_str)?;
            let guild_id: u64 = guild_id_str
                .parse()
                .map_err(|_| format!("invalid guild_id: {guild_id_str}"))?;
            let ttl_minutes = args
                .get("ttl_minutes")
                .and_then(Value::as_u64)
                .ok_or_else(|| "missing or invalid ttl_minutes".to_string())?;
            if ttl_minutes == 0 {
                return Err("ttl_minutes must be at least 1".to_string());
            }
            if ttl_minutes > crate::mute_store::MAX_TTL_MINUTES {
                return Err(format!(
                    "ttl_minutes ({ttl_minutes}) exceeds maximum ({})",
                    crate::mute_store::MAX_TTL_MINUTES,
                ));
            }
            let reason = args.get("reason").and_then(Value::as_str).map(String::from);
            let store = crate::mute_store::global()
                .ok_or_else(|| "mute store not initialized".to_string())?;
            match store
                .mute_guild(guild_id, ttl_minutes, "admin".into(), reason)
                .await
            {
                Ok(mute) => json!({
                    "ok": true,
                    "guild_id": guild_id.to_string(),
                    "muted_until": mute.muted_until.to_rfc3339(),
                    "remaining_seconds": mute.remaining_seconds(),
                    "cutoff_event_id": mute.cutoff_event_id,
                }),
                Err(e) => json!({ "error": e }),
            }
        }
        "unmute_server" => {
            check_admin_gate(&config)?;
            let guild_id_str = parse_str(&args, "guild_id")?;
            DiscordId::parse(guild_id_str)?;
            let guild_id: u64 = guild_id_str
                .parse()
                .map_err(|_| format!("invalid guild_id: {guild_id_str}"))?;
            let store = crate::mute_store::global()
                .ok_or_else(|| "mute store not initialized".to_string())?;
            match store.unmute_guild(guild_id).await {
                Ok(mute) => json!({
                    "ok": true,
                    "guild_id": guild_id.to_string(),
                    "was_muted_until": mute.muted_until.to_rfc3339(),
                }),
                Err(e) => json!({ "error": e }),
            }
        }
        "list_muted_servers" => {
            check_admin_gate(&config)?;
            let store = crate::mute_store::global()
                .ok_or_else(|| "mute store not initialized".to_string())?;
            let mutes: Vec<Value> = store
                .list_muted()
                .into_iter()
                .map(|m| {
                    json!({
                        "guild_id": m.guild_id.to_string(),
                        "muted_until": m.muted_until.to_rfc3339(),
                        "muted_at": m.muted_at.to_rfc3339(),
                        "muted_by": m.muted_by,
                        "reason": m.reason,
                        "remaining_seconds": m.remaining_seconds(),
                        "cutoff_event_id": m.cutoff_event_id,
                    })
                })
                .collect();
            json!({ "muted_servers": mutes })
        }
        "set_trace_level" => {
            let ctx = server.diagnostics_ctx();
            let filter = args
                .get("filter")
                .and_then(Value::as_str)
                .ok_or_else(|| "missing filter".to_string())?;
            set_trace_level(&ctx, filter).await
        }
        "set_stderr_level" => {
            let ctx = server.diagnostics_ctx();
            let filter = args
                .get("filter")
                .and_then(Value::as_str)
                .ok_or_else(|| "missing filter".to_string())?;
            set_stderr_level(&ctx, filter).await
        }

        unknown => return Err(format!("unknown tool: {unknown}")),
    };

    // Wrap result in MCP tool result format.
    // If the result contains an "error" key, set isError: true per MCP spec.
    let is_error = result.get("error").is_some();
    let mut response = json!({
        "content": [
            { "type": "text", "text": result.to_string() }
        ]
    });
    if is_error {
        response["isError"] = json!(true);
    }
    Ok(response)
}

// ── Parameter parsing helpers ─────────────────────────────────────────────────

/// Publish one leased event through a durable, nonce-bound saga.
async fn reply_for_event(
    server: &DioneServer,
    config: std::sync::Arc<crate::config::LoadedConfig>,
    args: &Value,
) -> Result<Value, String> {
    let queue = server
        .codex_queue
        .as_ref()
        .ok_or_else(|| "reply_for_event is only available in Codex mode".to_string())?;
    let event_id = args
        .get("event_id")
        .and_then(Value::as_u64)
        .map(EventId::new)
        .ok_or_else(|| "event_id must be a non-negative integer".to_string())?;
    let channel_id = parse_id(args, "channel_id")?.channel();
    let reply_to_message_id = parse_id(args, "reply_to_message_id")?.message();
    let logical_consumer = parse_str(args, "logical_consumer")?;
    let renewal_secret = parse_str(args, "renewal_secret")?;
    let generation_id = parse_str(args, "generation_id")?;
    let delivery_token = parse_str(args, "delivery_token")?;
    let session = parse_str(args, "session")?;
    let turn = parse_str(args, "turn")?;
    let content = parse_str(args, "content")?;
    let suppress_ping = args
        .get("suppress_ping")
        .and_then(Value::as_bool)
        .unwrap_or(true);

    queue
        .validate_publication_authority(
            logical_consumer,
            renewal_secret,
            generation_id,
            event_id,
            delivery_token,
            channel_id.get(),
            reply_to_message_id.get(),
        )
        .await
        .map_err(|error| error.to_string())?;

    let ctx = server.messaging_ctx(config);
    let prepared = match prepare_nonce_bound_event_reply(
        &ctx,
        channel_id,
        content,
        Some(reply_to_message_id),
        suppress_ping,
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(policy_result) => return Ok(policy_result),
    };

    let mut attempt = queue
        .begin_publication(
            logical_consumer,
            renewal_secret,
            generation_id,
            event_id,
            delivery_token,
            channel_id.get(),
            reply_to_message_id.get(),
            &prepared.content,
            session,
            turn,
        )
        .await
        .map_err(|error| error.to_string())?;

    loop {
        match attempt {
            PublicationAttemptResult::Published { message_id } => {
                return Ok(json!({
                    "published": true,
                    "already_published": true,
                    "message_id": message_id.get(),
                    "event_id": event_id,
                }));
            }
            PublicationAttemptResult::Ambiguous => {
                return Ok(json!({
                    "error": "publication is durably ambiguous; consumer is quarantined",
                    "publish_ambiguous": true,
                    "event_id": event_id,
                }));
            }
            PublicationAttemptResult::InFlight => {
                return Ok(json!({
                    "published": false,
                    "publication_in_flight": true,
                    "event_id": event_id,
                }));
            }
            PublicationAttemptResult::Send {
                ref nonce,
                attempt: attempt_number,
                ..
            } => {
                match deliver_nonce_bound_event_reply(&ctx, prepared.clone(), nonce.as_str()).await
                {
                    Ok(message_id) => {
                        queue
                            .complete_publication(
                                event_id,
                                nonce.as_str(),
                                attempt_number,
                                message_id,
                            )
                            .await
                            .map_err(|error| error.to_string())?;
                        return Ok(json!({
                            "published": true,
                            "already_published": false,
                            "message_id": message_id,
                            "event_id": event_id,
                            "attempt": attempt_number,
                        }));
                    }
                    Err(_delivery_error) if attempt_number == 1 => {
                        let first_nonce = nonce.as_str().to_owned();
                        queue
                            .fail_publication_attempt(event_id, nonce.as_str(), attempt_number)
                            .await
                            .map_err(|error| error.to_string())?;
                        attempt = queue
                            .begin_publication(
                                logical_consumer,
                                renewal_secret,
                                generation_id,
                                event_id,
                                delivery_token,
                                channel_id.get(),
                                reply_to_message_id.get(),
                                &prepared.content,
                                session,
                                turn,
                            )
                            .await
                            .map_err(|error| error.to_string())?;
                        if let PublicationAttemptResult::Send { nonce, .. } = &attempt
                            && nonce.as_str() != first_nonce
                        {
                            return Err("publication retry changed its durable nonce".to_string());
                        }
                    }
                    Err(_delivery_error) => {
                        queue
                            .mark_publication_ambiguous(
                                logical_consumer,
                                generation_id,
                                event_id,
                                nonce.as_str(),
                                attempt_number,
                                session,
                                turn,
                            )
                            .await
                            .map_err(|error| error.to_string())?;
                        return Ok(json!({
                            "error": "publication remained unresolved after the bounded retry; consumer is quarantined",
                            "publish_ambiguous": true,
                            "event_id": event_id,
                        }));
                    }
                }
            }
        }
    }
}

pub(crate) fn parse_id(args: &Value, key: &str) -> Result<Snowflake, String> {
    // Accept both numeric and string IDs.
    let id = if let Some(n) = args.get(key).and_then(Value::as_u64) {
        n
    } else if let Some(s) = args.get(key).and_then(Value::as_str) {
        s.parse::<u64>()
            .map_err(|_| format!("invalid {key}: not a valid u64"))?
    } else if args.get(key).is_some() {
        return Err(format!("invalid {key}: expected a numeric or string ID"));
    } else {
        return Err(format!("missing {key}"));
    };
    Snowflake::new(id).ok_or_else(|| format!("invalid {key}: must be a nonzero Discord snowflake"))
}

/// Parses an optional `limit` argument, clamping it into Discord's accepted
/// `1..=100` range.
///
/// Clamping the lower bound matters for cursor-based pagination: a `limit` of
/// 0 would always satisfy `count == limit`, producing an empty page that
/// claims `has_more: true` — a pagination dead end.
pub(crate) fn parse_limit(args: &Value, default: u8) -> u8 {
    args.get("limit")
        .and_then(Value::as_u64)
        .map(|v| v.clamp(1, 100) as u8)
        .unwrap_or(default)
}

pub(crate) fn parse_optional_id(args: &Value, key: &str) -> Result<Option<Snowflake>, String> {
    // A value of zero is explicitly wrong — silently promoting it to "absent"
    // would hide the caller's bug; return an error so they know their ID is invalid.
    if let Some(n) = args.get(key).and_then(Value::as_u64) {
        return Snowflake::new(n)
            .map(Some)
            .ok_or_else(|| format!("invalid {key}: must be a nonzero Discord snowflake"));
    }
    if let Some(s) = args.get(key).and_then(Value::as_str) {
        if s.is_empty() {
            return Ok(None);
        }
        let n = s
            .parse::<u64>()
            .map_err(|_| format!("invalid {key}: not a valid u64"))?;
        return Snowflake::new(n)
            .map(Some)
            .ok_or_else(|| format!("invalid {key}: must be a nonzero Discord snowflake"));
    }
    Ok(None)
}

fn parse_strict_optional_id(args: &Value, key: &str) -> Result<Option<Snowflake>, String> {
    match args.get(key) {
        None => Ok(None),
        Some(v) if v.is_null() => Err(format!(
            "invalid {key}: null is not a valid snowflake; omit the field instead"
        )),
        Some(v) if v.is_u64() => {
            let n = v.as_u64().unwrap();
            Snowflake::new(n)
                .map(Some)
                .ok_or_else(|| format!("invalid {key}: must be a nonzero Discord snowflake"))
        }
        Some(v) if v.is_string() => {
            let s = v.as_str().unwrap();
            if s.is_empty() {
                return Err(format!(
                    "invalid {key}: empty string is not a valid snowflake"
                ));
            }
            let n = s
                .parse::<u64>()
                .map_err(|_| format!("invalid {key}: not a valid u64"))?;
            Snowflake::new(n)
                .map(Some)
                .ok_or_else(|| format!("invalid {key}: must be a nonzero Discord snowflake"))
        }
        Some(_) => Err(format!(
            "invalid {key}: expected a Discord snowflake (string or integer), got unexpected type"
        )),
    }
}

fn parse_str<'a>(args: &'a Value, key: &str) -> Result<&'a str, String> {
    args.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("missing {key}"))
}

/// An optional integer argument: absent or null yields `None`, a present value
/// of the wrong type is an error (rather than silently dropped).
fn optional_u64(args: &Value, key: &str) -> Result<Option<u64>, String> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .map(Some)
            .ok_or_else(|| format!("invalid {key}: expected an integer")),
    }
}

/// An optional string argument: absent or null yields `None`, a present value
/// of the wrong type is an error (rather than silently dropped).
fn optional_str<'a>(args: &'a Value, key: &str) -> Result<Option<&'a str>, String> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_str()
            .map(Some)
            .ok_or_else(|| format!("invalid {key}: expected a string")),
    }
}

fn parse_string_array(args: &Value, key: &str) -> Option<Vec<String>> {
    args.get(key).and_then(Value::as_array).map(|arr| {
        arr.iter()
            .filter_map(|v| v.as_str().map(str::to_owned))
            .collect()
    })
}

fn parse_hook_overrides(args: &Value) -> Result<Vec<HookName>, String> {
    let Some(value) = args.get("no_rly_hooks") else {
        return Ok(Vec::new());
    };
    let values = value
        .as_array()
        .ok_or_else(|| "no_rly_hooks must be an array of hook-name strings".to_owned())?;
    values
        .iter()
        .map(|value| {
            value
                .as_str()
                .map(|name| HookName::parse(name).map_err(|error| error.to_string()))
                .ok_or_else(|| "no_rly_hooks must contain only strings".to_owned())
                .and_then(std::convert::identity)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    /// Boundary pin for the presence tools: the round trip crosses the real
    /// dispatch match arms and the real `DioneServer → BotStateCtx`
    /// composition, and the server presence comes from the same production
    /// assembly (`wire_shared_presence`) that `main` uses — the
    /// gateway-side handle must observe every MCP-side write, so splitting
    /// the two consumers onto different stores fails here.
    #[tokio::test]
    async fn presence_round_trip_crosses_dispatch_and_composition() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let state_dir =
            camino::Utf8PathBuf::from_path_buf(dir.path().to_path_buf()).expect("utf-8 path");
        let (notification_tx, _notification_rx) = tokio::sync::mpsc::channel(1);
        let (gateway_handle, server_presence) = crate::discord::events::wire_shared_presence();
        let server_handle = server_presence
            .clone()
            .expect("assembly wires the MCP handle");
        assert!(gateway_handle.is_same_authority(&server_handle));
        let server = DioneServer::new(
            crate::state::new_state(),
            std::sync::Arc::new(tokio::sync::Mutex::new(crate::queue::AccessQueue::load(
                &state_dir,
            ))),
            std::sync::Arc::new(serenity::http::Http::new("fake")),
            state_dir.clone(),
            notification_tx,
            crate::tracing_channel::TraceLevelController::noop(),
            crate::codex::TransportMode::ClaudeCode,
            std::sync::Arc::new(crate::no_rly::consent::ConsentGate::new(&state_dir)),
            std::sync::Arc::new(crate::ingress_ledger::IngressLedger::new()),
        )
        .with_presence(server_presence);

        fn unwrap_tool_result(response: &Value) -> Value {
            assert!(
                response.get("isError").is_none(),
                "tool call must not error: {response}"
            );
            let text = response["content"][0]["text"]
                .as_str()
                .expect("tool result carries a text payload");
            serde_json::from_str(text).expect("tool result text is JSON")
        }

        let set = call_tool(
            &server,
            "set_presence",
            json!({
                "online_status": "dnd",
                "activity_type": "custom",
                "activity_name": "boundary proof"
            }),
        )
        .await
        .expect("set_presence dispatches");
        let set = unwrap_tool_result(&set);
        assert_eq!(set["ok"], true);
        assert_eq!(set["status"], "applied");

        let get = call_tool(&server, "get_presence", json!({}))
            .await
            .expect("get_presence dispatches");
        let get = unwrap_tool_result(&get);
        assert_eq!(get["set_this_process"], true);
        assert_eq!(get["online_status"], "dnd");
        assert_eq!(get["activity_name"], "boundary proof");
        assert_eq!(get["sink_installed"], false);

        // The gateway-side handle observes the MCP-side write: one
        // authority, not two stores that merely look alike.
        let observed = gateway_handle.snapshot().await;
        assert_eq!(
            observed.desired.map(|d| d.status),
            Some(serenity::model::user::OnlineStatus::DoNotDisturb)
        );
    }

    #[test]
    fn hook_override_boundary_parses_canonical_names() {
        let parsed = parse_hook_overrides(&serde_json::json!({
            "no_rly_hooks": ["tier-1", "contradictionary"]
        }))
        .unwrap();
        assert_eq!(
            parsed.iter().map(HookName::as_str).collect::<Vec<_>>(),
            ["tier-1", "contradictionary"]
        );
    }

    #[test]
    fn hook_override_boundary_rejects_invalid_names_and_shapes() {
        assert!(
            parse_hook_overrides(&serde_json::json!({ "no_rly_hooks": ["Not Valid"] })).is_err()
        );
        assert!(parse_hook_overrides(&serde_json::json!({ "no_rly_hooks": "tier-1" })).is_err());
        assert!(parse_hook_overrides(&serde_json::json!({ "no_rly_hooks": [1] })).is_err());
    }

    /// Edge-weighted snowflake strategy. A uniform `0u64..` hits 0 with
    /// probability ~1/2^64, so the zero arms in the tests below were dead
    /// code — the edge case the tests exist for was never exercised. This
    /// forces 0 in ~10% of cases.
    fn id_strategy() -> impl Strategy<Value = u64> {
        prop_oneof![1 => Just(0u64), 9 => 1u64..]
    }

    proptest! {
        /// Zero IDs are rejected before they can reach serenity's
        /// NonZeroU64-backed Id wrappers (which panic on 0); every other u64
        /// parses, in both numeric and string form.
        #[test]
        fn parse_id_rejects_zero_accepts_nonzero(id in id_strategy(), as_string: bool) {
            let args = if as_string {
                json!({ "id": id.to_string() })
            } else {
                json!({ "id": id })
            };
            let result = parse_id(&args, "id");
            if id == 0 {
                prop_assert!(result.is_err(), "zero must be rejected, got: {:?}", result);
            } else {
                prop_assert_eq!(result.map(|s| s.get()), Ok(id));
            }
        }

        /// Optional IDs: nonzero values parse successfully; zero is rejected
        /// (serenity's Id wrappers panic on NonZeroU64(0)).  Absent/empty
        /// values yield Ok(None).
        #[test]
        fn parse_optional_id_rejects_zero_accepts_nonzero(
            id in id_strategy(),
            as_string: bool,
        ) {
            let args = if as_string {
                json!({ "id": id.to_string() })
            } else {
                json!({ "id": id })
            };
            let result = parse_optional_id(&args, "id");
            if id == 0 {
                prop_assert!(
                    result.is_err(),
                    "zero must be an error, got: {:?}",
                    result
                );
            } else {
                prop_assert_eq!(result.map(|opt| opt.map(|s| s.get())), Ok(Some(id)));
            }
        }

        /// Absent key yields Ok(None); empty string also yields Ok(None).
        #[test]
        fn parse_optional_id_absent_yields_none(_id in id_strategy()) {
            // Completely absent key
            let args_absent = json!({});
            prop_assert_eq!(parse_optional_id(&args_absent, "id").map(|opt| opt.map(|s| s.get())), Ok(None));
            // Empty string
            let args_empty = json!({ "id": "" });
            prop_assert_eq!(parse_optional_id(&args_empty, "id").map(|opt| opt.map(|s| s.get())), Ok(None));
        }

        /// The parsed limit always lands in Discord's accepted 1..=100 window
        /// (a limit of 0 would make `has_more: count == limit` hold vacuously
        /// on an empty page), and an absent limit yields the default.
        #[test]
        fn parse_limit_always_in_range(
            // Edge-weighted for the same reason as id_strategy: uniform u64
            // almost never lands on 0 (clamp-to-1 branch) or in 1..=100
            // (exact passthrough branch), leaving both untested.
            limit in proptest::option::of(prop_oneof![
                1 => Just(0u64),
                5 => 1u64..=100,
                4 => 101u64..,
            ]),
            default in 1u8..=100,
        ) {
            let args = match limit {
                Some(l) => json!({ "limit": l }),
                None => json!({}),
            };
            let parsed = parse_limit(&args, default);
            prop_assert!((1..=100).contains(&parsed));
            match limit {
                None => prop_assert_eq!(parsed, default),
                Some(l) => prop_assert_eq!(u64::from(parsed), l.clamp(1, 100)),
            }
        }
    }

    #[test]
    fn strict_optional_id_absent_yields_none() {
        assert_eq!(
            parse_strict_optional_id(&json!({}), "id").map(|o| o.map(|s| s.get())),
            Ok(None)
        );
    }

    #[test]
    fn strict_optional_id_valid_snowflake() {
        let result = parse_strict_optional_id(&json!({"id": "1234567890"}), "id");
        assert_eq!(result.map(|o| o.map(|s| s.get())), Ok(Some(1234567890)));

        let result = parse_strict_optional_id(&json!({"id": 1234567890u64}), "id");
        assert_eq!(result.map(|o| o.map(|s| s.get())), Ok(Some(1234567890)));
    }

    #[test]
    fn strict_optional_id_rejects_null() {
        assert!(parse_strict_optional_id(&json!({"id": null}), "id").is_err());
    }

    #[test]
    fn strict_optional_id_rejects_bool() {
        assert!(parse_strict_optional_id(&json!({"id": true}), "id").is_err());
    }

    #[test]
    fn strict_optional_id_rejects_object() {
        assert!(parse_strict_optional_id(&json!({"id": {}}), "id").is_err());
    }

    #[test]
    fn strict_optional_id_rejects_array() {
        assert!(parse_strict_optional_id(&json!({"id": []}), "id").is_err());
    }

    #[test]
    fn strict_optional_id_rejects_empty_string() {
        assert!(parse_strict_optional_id(&json!({"id": ""}), "id").is_err());
    }

    #[test]
    fn strict_optional_id_rejects_zero() {
        assert!(parse_strict_optional_id(&json!({"id": 0}), "id").is_err());
        assert!(parse_strict_optional_id(&json!({"id": "0"}), "id").is_err());
    }

    #[test]
    fn strict_optional_id_rejects_non_numeric_string() {
        assert!(parse_strict_optional_id(&json!({"id": "abc"}), "id").is_err());
    }
}
