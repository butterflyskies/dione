//! Tool dispatch: routes `tools/call` requests to the correct handler.
use crate::{
    config::EvidenceMarkerVersion,
    config_store::ConfigStore,
    discord::{
        ids::Snowflake,
        messaging::{
            LinkPreviews, edit_message_with_embed_control, react as discord_react,
            release_held_through, rephrase_held_through, send_dm_with_evidence_and_hook_overrides,
            send_file_with_hook_overrides,
        },
        messaging_wire,
        tool_arguments::{
            parse_enabled_sentex_handles, parse_hook_overrides, parse_id, parse_optional_bool,
            refuse_unknown_arguments,
        },
        typing::send_typing,
    },
    mcp::{
        access_wire, presence_wire,
        protocol::builtin_definitions,
        server::DioneServer,
        tool_registry::{RegisteredTool, ToolDefinition, required_str},
        tools::{
            diagnostics::{get_version, set_stderr_level, set_trace_level},
            no_rly::{no_rly_condense, no_rly_stats, no_rly_vacuum},
        },
    },
    no_rly::queue::HoldHandle,
};
use serde_json::{Value, json};
use std::sync::LazyLock;

/// Every argument `add_channel` and `update_channel` read.
///
/// Their advertised schemas leave `additionalProperties` unset on purpose. Oh
/// My Pi deletes the keys that a schema forbids and then makes the call, so a
/// misspelled `allow_from` would never reach this check.
const CHANNEL_ARGUMENTS: &[&str] = &["id", "require_mention", "allow_from", "mention_exempt"];

/// Every argument `update_delivery` reads.
const DELIVERY_ARGUMENTS: &[&str] = &["reply_to_mode", "text_chunk_limit", "chunk_mode"];

/// Discord's limit on one message, which also caps `[delivery] text_chunk_limit`.
const DISCORD_MAX_CHUNK: u64 = 2000;

/// Every argument `no_rly_condense` and `no_rly_vacuum` read.
const CLEANUP_ARGUMENTS: &[&str] = &["older_than_days"];

/// The cutoff sent to a cleanup tool, or `None` when it is absent or null.
/// Every other call is refused, because the default cutoff deletes records.
fn parse_cleanup_cutoff(args: &Value) -> Result<Option<u64>, String> {
    if !(args.is_object() || args.is_null()) {
        return Err("invalid arguments: expected an object".to_owned());
    }
    refuse_unknown_arguments(args, CLEANUP_ARGUMENTS)?;
    optional(
        args,
        "older_than_days",
        Value::as_u64,
        "a whole number of days",
    )
}

/// The built-in tools with every argument any configuration advertises.
static BUILTIN_ARGUMENTS: LazyLock<Vec<ToolDefinition>> =
    LazyLock::new(|| builtin_definitions(true, EvidenceMarkerVersion::default()));

/// Tools that refuse unknown arguments themselves, under every harness.
const SELF_CHECKING_TOOLS: &[&str] = &[
    "add_channel",
    "update_channel",
    "update_delivery",
    "no_rly_condense",
    "no_rly_vacuum",
];

/// Refuses an argument the tool doesn't advertise, so that a misspelled one
/// can't silently take the default. Claude Code, Codex and Oh My Pi send a
/// tool only the arguments the model wrote.
fn refuse_unadvertised_arguments(
    server: &DioneServer,
    name: &str,
    args: &Value,
    evidence_markers_enabled: bool,
) -> Result<(), String> {
    if SELF_CHECKING_TOOLS.contains(&name) {
        return Ok(());
    }
    let harness_tools = server.harness().protocol().tools();
    let definition = server
        .module_tools
        .find(name)
        .map(RegisteredTool::definition)
        .or_else(|| {
            harness_tools
                .iter()
                .chain(BUILTIN_ARGUMENTS.iter())
                .find(|definition| definition.name().as_str() == name)
        });
    let (Some(expected), Some(args)) = (
        definition.and_then(ToolDefinition::argument_names),
        args.as_object(),
    ) else {
        return Ok(());
    };
    let expected: Vec<&str> = expected.collect();
    // `reply` and `send_dm` refuse the removed `evidence_keys` with a message
    // of their own that says what replaced it.
    let unknown: Vec<&str> = args
        .keys()
        .map(String::as_str)
        .filter(|key| !expected.contains(key))
        .filter(|key| !(*key == "evidence_keys" && matches!(name, "reply" | "send_dm")))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    // Without evidence markers the tools don't advertise these two.
    let expected: Vec<&str> = expected
        .into_iter()
        .filter(|key| {
            evidence_markers_enabled || !matches!(*key, "claim_handles" | "citation_handles")
        })
        .collect();
    let expected = if expected.is_empty() {
        "it takes no arguments".to_owned()
    } else {
        format!("expected only `{}`", expected.join("`, `"))
    };
    Err(format!(
        "tool call failed: invalid arguments: unknown argument `{}`; {expected}",
        unknown.join("`, `")
    ))
}

/// The `user_id` of an access decision: a Discord user ID, which is all
/// digits, or a Slack user ID such as `U0123ABCD`.
fn parse_requester(args: &Value) -> Result<crate::queue::AccessRequester, String> {
    if let Some(user) = args
        .get("user_id")
        .and_then(Value::as_str)
        .filter(|raw| !raw.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|raw| crate::slack::SlackUserId::parse(raw.to_owned()).ok())
    {
        return Ok(crate::queue::AccessRequester::Slack(user));
    }
    Ok(parse_id(args, "user_id")?.user().into())
}

/// Refuses text that is not a nonzero decimal Discord snowflake.
fn parse_snowflake(text: &str) -> Result<Snowflake, String> {
    text.parse::<Snowflake>()
        .map_err(|error| format!("invalid Discord ID: {error}"))
}

fn check_admin_gate(config: &crate::config::LoadedConfig) -> Result<(), String> {
    if config.access.admin_only_mutations {
        Err("admin_only_mutations is enabled; config mutation tools are disabled".to_string())
    } else {
        Ok(())
    }
}

pub(super) fn mutation_receipt(
    generation: u64,
    durability: &crate::config::ConfigDurability,
) -> Value {
    match durability {
        crate::config::ConfigDurability::Durable => json!({
            "ok": true,
            "generation": generation,
            "durability": "durable",
        }),
        crate::config::ConfigDurability::Unknown { warning } => json!({
            "ok": true,
            "generation": generation,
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
    let mut receipt = mutation_receipt(outcome.generation, &outcome.durability);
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
    let config = crate::config::load_config(server.state_dir());
    refuse_unadvertised_arguments(
        server,
        name,
        &args,
        config.delivery.evidence_markers_enabled,
    )?;

    let mut result = if let Some(tool) = server.module_tools.find(name) {
        tool.call(&args).await.map_err(|error| error.to_string())?
    } else if let Some(result) = server.harness().protocol().call(name, &args).await {
        result.map_err(|error| error.to_string())?
    } else {
        match name {
            // Messaging
            "no_rly" => {
                let ctx = server.messaging_ctx(config.clone());
                let deliver = server.held_platforms(&ctx);
                let handle = HoldHandle::new(required_str(&args, "handle")?);
                messaging_wire::release(
                    &handle,
                    release_held_through(&ctx, &deliver, &handle).await,
                )
            }
            "rephrase" => {
                let ctx = server.messaging_ctx(config.clone());
                let deliver = server.held_platforms(&ctx);
                let handle = HoldHandle::new(required_str(&args, "handle")?);
                let content = required_str(&args, "content")?;
                messaging_wire::rephrase(
                    &handle,
                    rephrase_held_through(&ctx, &deliver, &handle, content).await,
                )
            }
            "no_rly_stats" => {
                let ctx = server.no_rly_ctx(config.clone());
                // A present-but-wrong-type filter arg is a caller error, not a
                // silent "no filter" — otherwise `since_days: "7"` returns all-time
                // stats presented as if filtered.
                let since_days = optional(&args, "since_days", Value::as_u64, "an integer")?;
                let outcome = optional(&args, "outcome", Value::as_str, "a string")?;
                let pattern = optional(&args, "pattern", Value::as_str, "a string")?;
                no_rly_stats(&ctx, since_days, outcome, pattern).await
            }
            "no_rly_condense" => {
                let ctx = server.no_rly_ctx(config.clone());
                no_rly_condense(&ctx, parse_cleanup_cutoff(&args)?).await
            }
            "no_rly_vacuum" => {
                let ctx = server.no_rly_ctx(config.clone());
                no_rly_vacuum(&ctx, parse_cleanup_cutoff(&args)?).await
            }
            "react" => {
                let ctx = server.messaging_ctx(config.clone());
                let channel_id = parse_id(&args, "channel_id")?.channel();
                let message_id = parse_id(&args, "message_id")?.message();
                let emoji = required_str(&args, "emoji")?;
                messaging_wire::unit(discord_react(&ctx, channel_id, message_id, emoji).await)
            }
            "edit_message" => {
                let ctx = server.messaging_ctx(config.clone());
                let channel_id = parse_id(&args, "channel_id")?.channel();
                let message_id = parse_id(&args, "message_id")?.message();
                let content = required_str(&args, "content")?;
                let no_rly_hooks = parse_hook_overrides(&args)?;
                messaging_wire::message(
                    edit_message_with_embed_control(
                        &ctx,
                        channel_id,
                        message_id,
                        content,
                        &no_rly_hooks,
                        parse_optional_bool(&args, "suppress_embeds")?,
                    )
                    .await,
                )
            }
            "send_file" => {
                let ctx = server.messaging_ctx(config.clone());
                let channel_id = parse_id(&args, "channel_id")?.channel();
                let file_path = required_str(&args, "file_path")?;
                let caption = args.get("caption").and_then(Value::as_str);
                let no_rly_hooks = parse_hook_overrides(&args)?;
                messaging_wire::message(
                    send_file_with_hook_overrides(
                        &ctx,
                        channel_id,
                        file_path,
                        caption,
                        &no_rly_hooks,
                    )
                    .await,
                )
            }

            "send_dm" => {
                let ctx = server.messaging_ctx(config.clone());
                let user_id = parse_id(&args, "user_id")?.user();
                let content = required_str(&args, "content")?;
                let no_rly_hooks = parse_hook_overrides(&args)?;
                let sentex_handles =
                    parse_enabled_sentex_handles(&args, config.delivery.evidence_markers_enabled)?;
                messaging_wire::dm(
                    send_dm_with_evidence_and_hook_overrides(
                        &ctx,
                        user_id,
                        content,
                        &no_rly_hooks,
                        &sentex_handles,
                        LinkPreviews::from_suppressed(
                            parse_optional_bool(&args, "suppress_embeds")?.unwrap_or(false),
                        ),
                    )
                    .await,
                )
            }

            // Access
            "list_access_requests" => {
                let ctx = server.access_ctx(config.clone());
                access_wire::requests(ctx.list().await)
            }
            "approve_access" => {
                check_admin_gate(&config)?;
                let ctx = server.access_ctx(config.clone());
                let user_id = parse_requester(&args)?;
                access_wire::approval(ctx.approve(user_id).await)
            }
            "deny_access" => {
                check_admin_gate(&config)?;
                let ctx = server.access_ctx(config.clone());
                let user_id = parse_requester(&args)?;
                access_wire::denial(ctx.deny(user_id).await)
            }

            // Config management — read-only (no ConfigStore mutation needed)
            "list_config_channels" => {
                let mut result = ConfigStore::list_channels(server.state_dir());
                // Annotate with active guild mutes so the caller sees muted guilds
                // alongside the channel list (channels don't carry guild_id, so
                // per-channel annotation isn't possible).
                if let Some(store) = crate::mute_store::global() {
                    let now = store.now();
                    let mutes: Vec<Value> = store
                        .list_muted()
                        .iter()
                        .map(|mute| mute_json(mute, now))
                        .collect();
                    if !mutes.is_empty() {
                        result["guild_mutes"] = json!(mutes);
                    }
                }
                result
            }
            "get_access_config" => ConfigStore::get_access(server.state_dir()),
            "get_gate_policy" => access_wire::gate_policy(&config),
            "attention" => {
                let command: crate::attention::control::AttentionCommand =
                    serde_json::from_value(args.clone())
                        .map_err(|error| format!("invalid attention command: {error}"))?;
                crate::attention::control::execute(
                    server.attention.clone(),
                    command,
                    !config.access.admin_only_mutations,
                )
                .await?
            }

            // Config management — mutations (serialized through ConfigRuntime, admin-gated)
            "add_channel" => {
                refuse_unknown_arguments(&args, CHANNEL_ARGUMENTS)?;
                // Refused here because the read below takes a wrong type as "not sent".
                optional(&args, "require_mention", Value::as_bool, "a boolean")?;
                // Above 2^53 - 1 a client can round a number, and the entry
                // would be saved for another channel.
                if args
                    .get("id")
                    .and_then(Value::as_u64)
                    .is_some_and(|id| id > 9_007_199_254_740_991)
                {
                    return Err("invalid id: send an ID this long as a string".to_owned());
                }
                check_admin_gate(&config)?;
                let id = parse_id(&args, "id")?.to_string();
                let response_id = id.clone();
                let require_mention = args.get("require_mention").and_then(Value::as_bool);
                let allow_from = parse_user_ids(&args, "allow_from")?.unwrap_or_default();
                let mention_exempt = parse_user_ids(&args, "mention_exempt")?.unwrap_or_default();
                match crate::config::ConfigRuntime::new(server.state_dir().clone())
                    .mutate(move |editor| {
                        editor.add_channel_entry(
                            &id,
                            require_mention.unwrap_or(true),
                            allow_from,
                            mention_exempt,
                        )
                    })
                    .await
                {
                    Ok(outcome) => mutation_receipt_with(outcome, "id", response_id),
                    Err(e) => json!({ "error": e.to_string() }),
                }
            }
            "remove_channel" => {
                check_admin_gate(&config)?;
                let id = parse_id(&args, "id")?.to_string();
                let response_id = id.clone();
                match crate::config::ConfigRuntime::new(server.state_dir().clone())
                    .mutate(move |editor| editor.remove_channel_entry(&id))
                    .await
                {
                    Ok(outcome) => mutation_receipt_with(outcome, "id", response_id),
                    Err(e) => json!({ "error": e.to_string() }),
                }
            }
            "update_channel" => {
                refuse_unknown_arguments(&args, CHANNEL_ARGUMENTS)?;
                // Refused here because the read below takes a wrong type as "not sent".
                optional(&args, "require_mention", Value::as_bool, "a boolean")?;
                check_admin_gate(&config)?;
                let id = parse_id(&args, "id")?.to_string();
                let response_id = id.clone();
                let require_mention = args.get("require_mention").and_then(Value::as_bool);
                let allow_from = parse_user_ids(&args, "allow_from")?;
                let mention_exempt = parse_user_ids(&args, "mention_exempt")?;
                if require_mention.is_none() && allow_from.is_none() && mention_exempt.is_none() {
                    json!({ "error": "at least one of require_mention, allow_from or mention_exempt must be provided" })
                } else {
                    match crate::config::ConfigRuntime::new(server.state_dir().clone())
                        .mutate(move |editor| {
                            editor.update_channel_entry(
                                &id,
                                require_mention,
                                allow_from,
                                mention_exempt,
                            )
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
                let policy = required_str(&args, "policy")?.to_owned();
                let response_policy = policy.clone();
                if !matches!(policy.as_str(), "drop" | "queue" | "disabled") {
                    json!({ "error": format!("invalid dm_policy: {policy}; must be one of: drop, queue, disabled") })
                } else {
                    match crate::config::ConfigRuntime::new(server.state_dir().clone())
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
            "update_delivery" => {
                refuse_unknown_arguments(&args, DELIVERY_ARGUMENTS)?;
                check_admin_gate(&config)?;
                let reply_to_mode =
                    optional_choice(&args, "reply_to_mode", &["first", "all", "off"])?;
                let chunk_mode = optional_choice(&args, "chunk_mode", &["paragraph", "length"])?;
                let text_chunk_limit =
                    optional(&args, "text_chunk_limit", Value::as_u64, "a whole number")?;
                if let Some(limit) = text_chunk_limit
                    && !(1..=DISCORD_MAX_CHUNK).contains(&limit)
                {
                    return Err(format!(
                        "invalid text_chunk_limit: expected 1 to {DISCORD_MAX_CHUNK}"
                    ));
                }
                if reply_to_mode.is_none() && chunk_mode.is_none() && text_chunk_limit.is_none() {
                    json!({ "error": "at least one of reply_to_mode, text_chunk_limit or chunk_mode must be provided" })
                } else {
                    let text_chunk_limit = text_chunk_limit.map(|limit| limit as i64);
                    let change = std::sync::Arc::new(std::sync::OnceLock::new());
                    let recorded = change.clone();
                    match crate::config::ConfigRuntime::new(server.state_dir().clone())
                        .mutate(move |editor| {
                            // Both are read under the writer lock, so no other
                            // change can slip between them.
                            let shown = |document: String| {
                                crate::config::Config::parse(&document).map(|config| {
                                    let delivery = config.delivery;
                                    json!({
                                        "reply_to_mode": delivery.reply_to_mode,
                                        "text_chunk_limit": delivery.text_chunk_limit,
                                        "chunk_mode": delivery.chunk_mode,
                                    })
                                })
                            };
                            let old = shown(editor.document())?;
                            editor.set_delivery(reply_to_mode, text_chunk_limit, chunk_mode)?;
                            // The writer runs this once, so the cell is empty.
                            let _ = recorded.set((old, shown(editor.document())?));
                            Ok(())
                        })
                        .await
                    {
                        Ok(outcome) => {
                            let mut receipt =
                                mutation_receipt(outcome.generation, &outcome.durability);
                            if let Some((old, new)) = change.get() {
                                receipt["old"] = old.clone();
                                receipt["new"] = new.clone();
                            }
                            receipt
                        }
                        Err(e) => json!({ "error": e.to_string() }),
                    }
                }
            }
            "add_allow_from" => {
                check_admin_gate(&config)?;
                let user_id = required_str(&args, "user_id")?.to_owned();
                let response_user_id = user_id.clone();
                parse_snowflake(&user_id)?;
                match crate::config::ConfigRuntime::new(server.state_dir().clone())
                    .mutate(move |editor| editor.add_to_allow_from(&user_id))
                    .await
                {
                    Ok(outcome) => mutation_receipt_with(outcome, "user_id", response_user_id),
                    Err(e) => json!({ "error": e.to_string() }),
                }
            }
            "remove_allow_from" => {
                check_admin_gate(&config)?;
                let user_id = required_str(&args, "user_id")?.to_owned();
                let response_user_id = user_id.clone();
                parse_snowflake(&user_id)?;
                match crate::config::ConfigRuntime::new(server.state_dir().clone())
                    .mutate(move |editor| editor.remove_from_allow_from(&user_id))
                    .await
                {
                    Ok(outcome) => mutation_receipt_with(outcome, "user_id", response_user_id),
                    Err(e) => json!({ "error": e.to_string() }),
                }
            }

            // Bot state
            "send_typing" => {
                let ctx = server.typing_ctx(config.clone());
                let channel_id = parse_id(&args, "channel_id")?.channel();
                presence_wire::typing(send_typing(&ctx, channel_id).await)
            }
            "get_presence" => presence_wire::get(server.presence.snapshot().await),
            "set_presence" => match presence_wire::parse_request(&args) {
                Ok(request) => presence_wire::set(server.presence.set(request).await),
                Err(error) => json!({ "error": error.to_string() }),
            },

            // Diagnostics
            "reload_config" => {
                check_admin_gate(&config)?;
                // Async entry: serialized under the config writer, file I/O on
                // the blocking pool — never blocks the async runtime.
                let (_, error) = crate::config::ConfigRuntime::new(server.state_dir().clone())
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
                let guild_id_str = required_str(&args, "guild_id")?;
                let guild_id = parse_snowflake(guild_id_str)?.get();
                let ttl_minutes = args
                    .get("ttl_minutes")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| "missing or invalid ttl_minutes".to_string())?;
                crate::mute_store::ttl_duration(ttl_minutes)?;
                let reason = args.get("reason").and_then(Value::as_str).map(String::from);
                let store = crate::mute_store::global()
                    .ok_or_else(|| "mute store not initialized".to_string())?;
                match store
                    .mute_guild(guild_id, ttl_minutes, "admin".into(), reason)
                    .await
                {
                    Ok(mute) => {
                        let mut result = mute_json(&mute, store.now());
                        result["ok"] = json!(true);
                        result
                    }
                    Err(e) => json!({ "error": e }),
                }
            }
            "unmute_server" => {
                check_admin_gate(&config)?;
                let guild_id_str = required_str(&args, "guild_id")?;
                let guild_id = parse_snowflake(guild_id_str)?.get();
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
                let now = store.now();
                let mutes: Vec<Value> = store
                    .list_muted()
                    .iter()
                    .map(|mute| {
                        let mut result = mute_json(mute, now);
                        result["muted_at"] = json!(mute.muted_at.to_rfc3339());
                        result["muted_by"] = json!(mute.muted_by);
                        result["reason"] = json!(mute.reason);
                        result
                    })
                    .collect();
                json!({ "muted_servers": mutes })
            }
            "set_trace_level" => {
                let ctx = server.diagnostics_ctx();
                let filter = required_str(&args, "filter")?;
                set_trace_level(&ctx, filter).await
            }
            "set_stderr_level" => {
                let ctx = server.diagnostics_ctx();
                let filter = required_str(&args, "filter")?;
                set_stderr_level(&ctx, filter).await
            }

            unknown => return Err(format!("unknown tool: {unknown}")),
        }
    };
    if matches!(name, "get_version" | "event_queue_status")
        && let Some(live) = server.harness().live_delivery()
        && let Some(fields) = result.as_object_mut()
    {
        fields.insert("live_delivery".to_owned(), live.status());
    }
    if name == crate::harness::SESSION_START_TOOL
        && let Some(notice) = server
            .harness()
            .live_delivery()
            .and_then(|live| live.notice())
    {
        crate::harness::add_session_start_context(&mut result, &notice);
    }

    Ok(tool_result(&result))
}

/// The MCP tool result: one text item, with `isError` when the result has an `error` key.
pub(super) fn tool_result(result: &Value) -> Value {
    let mut response = json!({
        "content": [
            { "type": "text", "text": result.to_string() }
        ]
    });
    if result.get("error").is_some() {
        response["isError"] = json!(true);
    }
    response
}

/// One guild mute as the mute tools and `list_config_channels` report it.
fn mute_json(mute: &crate::mute_store::GuildMute, now: chrono::DateTime<chrono::Utc>) -> Value {
    json!({
        "guild_id": mute.guild_id.to_string(),
        "muted_until": mute.muted_until.to_rfc3339(),
        "remaining_seconds": mute.remaining_seconds(now),
        "cutoff_event_id": mute.cutoff_event_id,
    })
}

/// An optional argument: absent or null yields `None`, a present value
/// of the wrong type is an error (rather than silently dropped).
fn optional<'a, T>(
    args: &'a Value,
    key: &str,
    read: impl FnOnce(&'a Value) -> Option<T>,
    expected: &str,
) -> Result<Option<T>, String> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => read(value)
            .map(Some)
            .ok_or_else(|| format!("invalid {key}: expected {expected}")),
    }
}

/// The one of `choices` sent as `key`, or `None` when it wasn't sent.
fn optional_choice(
    args: &Value,
    key: &str,
    choices: &[&'static str],
) -> Result<Option<&'static str>, String> {
    let Some(sent) = optional(args, key, Value::as_str, "a string")? else {
        return Ok(None);
    };
    choices
        .iter()
        .find(|choice| **choice == sent)
        .map(|choice| Some(*choice))
        .ok_or_else(|| format!("invalid {key}: expected one of {}", choices.join(", ")))
}

/// The list of user IDs sent to a channel tool as `key`, or `None` when it is
/// absent or null.
///
/// One bad entry refuses the whole list. Dropping it could leave the list
/// empty, and a channel with an empty `allow_from` admits everyone.
fn parse_user_ids(args: &Value, key: &str) -> Result<Option<Vec<String>>, String> {
    let expected = "an array of user ID strings";
    let Some(entries) = optional(args, key, Value::as_array, expected)? else {
        return Ok(None);
    };
    entries
        .iter()
        .map(|entry| {
            let user_id = entry
                .as_str()
                .ok_or_else(|| format!("invalid {key}: expected {expected}"))?;
            parse_snowflake(user_id)?;
            Ok(user_id.to_owned())
        })
        .collect::<Result<Vec<_>, String>>()
        .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{discord::tool_arguments::parse_optional_id, pre_send::HookName};
    use proptest::prelude::*;

    /// Holds the lock on the process-wide config, which these tests change.
    fn scenario<F: std::future::Future<Output = ()>>(run: impl FnOnce() -> F) {
        let _configuration = crate::config::config_cache_guard();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(run());
    }

    #[tokio::test]
    async fn access_contract_dispatch_gate_parser_and_tool_error_envelopes() {
        let _configuration = crate::config::config_cache_guard_async().await;
        let (_dir, server) = presence_test_server().await;
        std::fs::write(
            server.state_dir().join("config.toml"),
            "[access]\nadmin_only_mutations = true\n",
        )
        .unwrap();
        assert!(
            crate::config::reload_config(server.state_dir())
                .await
                .1
                .is_none()
        );
        for tool in ["approve_access", "deny_access"] {
            assert_eq!(
                call_tool(&server, tool, json!({"user_id":"bad"}))
                    .await
                    .unwrap_err(),
                "admin_only_mutations is enabled; config mutation tools are disabled"
            );
        }
        assert_eq!(
            call_tool(&server, "list_access_requests", json!({}))
                .await
                .unwrap(),
            json!({"content":[{"type":"text","text":"{\"requests\":[]}"}]})
        );
        std::fs::write(
            server.state_dir().join("config.toml"),
            "[access]\nadmin_only_mutations = false\n",
        )
        .unwrap();
        assert!(
            crate::config::reload_config(server.state_dir())
                .await
                .1
                .is_none()
        );
        for tool in ["approve_access", "deny_access"] {
            for (args, error) in [
                (json!({}), "missing user_id"),
                (
                    json!({"user_id":0}),
                    "invalid user_id: must be a nonzero Discord snowflake",
                ),
                (json!({"user_id":"bad"}), "invalid user_id: not a valid u64"),
                (
                    json!({"user_id":false}),
                    "invalid user_id: expected a numeric or string ID",
                ),
            ] {
                assert_eq!(call_tool(&server, tool, args).await.unwrap_err(), error);
            }
            for args in [json!({"user_id":42}), json!({"user_id":"42"})] {
                assert_eq!(
                    call_tool(&server, tool, args).await.unwrap(),
                    json!({
                        "content":[{"type":"text","text":"{\"error\":\"no pending request for user 42\"}"}],
                        "isError":true
                    })
                );
            }
            assert_eq!(
                call_tool(&server, tool, json!({"user_id":"U0123ABCD"}))
                    .await
                    .unwrap(),
                json!({
                    "content":[{"type":"text","text":"{\"error\":\"no pending request for user U0123ABCD\"}"}],
                    "isError":true
                })
            );
        }
    }

    #[test]
    fn channel_tools_name_an_unknown_argument_and_save_nothing() {
        scenario(|| async {
            let (_dir, server) = presence_test_server().await;
            let config_path = server.state_dir().join("config.toml");
            for (tool, args) in [
                (
                    "add_channel",
                    json!({"id":"42","require_mention":true,"allow_from":["111"]}),
                ),
                (
                    "update_channel",
                    json!({"id":"42","require_mention":false,"allow_from":["222"]}),
                ),
            ] {
                let response = call_tool(&server, tool, args).await.unwrap();
                assert!(response.get("isError").is_none(), "{tool}: {response}");
            }
            let saved = std::fs::read_to_string(&config_path).unwrap();
            assert!(saved.contains("222"), "{saved}");
            for (tool, args, unknown) in [
                (
                    "add_channel",
                    json!({"id":"43","allowFrom":["111"]}),
                    "`allowFrom`",
                ),
                (
                    "add_channel",
                    json!({"id":"43","allow_from":["111"],"requireMention":null}),
                    "`requireMention`",
                ),
                (
                    "update_channel",
                    json!({"id":"42","require_mention":true,"allowFrom":["111"]}),
                    "`allowFrom`",
                ),
                ("update_channel", json!({"channel_id":"42"}), "`channel_id`"),
            ] {
                assert_eq!(
                    call_tool(&server, tool, args).await.unwrap_err(),
                    format!(
                        "unknown argument {unknown}; expected only `id`, `require_mention`, `allow_from`, `mention_exempt`"
                    ),
                    "{tool}"
                );
                assert_eq!(
                    std::fs::read_to_string(&config_path).unwrap(),
                    saved,
                    "{tool} {unknown}"
                );
            }
        });
    }

    #[test]
    fn add_channel_refuses_a_number_too_long_to_be_exact_and_saves_nothing() {
        scenario(|| async {
            let (_dir, server) = presence_test_server().await;
            let config_path = server.state_dir().join("config.toml");
            let saved = std::fs::read_to_string(&config_path).ok();
            let args = json!({"id":1_508_300_070_599_000_225_u64});
            assert_eq!(
                call_tool(&server, "add_channel", args).await.unwrap_err(),
                "invalid id: send an ID this long as a string"
            );
            assert_eq!(std::fs::read_to_string(&config_path).ok(), saved);
        });
    }

    #[test]
    fn channel_tools_refuse_a_require_mention_that_is_not_a_boolean_and_save_nothing() {
        scenario(|| async {
            let (_dir, server) = presence_test_server().await;
            let config_path = server.state_dir().join("config.toml");
            let response = call_tool(
                &server,
                "add_channel",
                json!({"id":"42","require_mention":false,"allow_from":["111"]}),
            )
            .await
            .unwrap();
            assert!(response.get("isError").is_none(), "{response}");
            let saved = std::fs::read_to_string(&config_path).unwrap();
            for require_mention in [json!("true"), json!(1), json!([true])] {
                for (tool, id) in [("add_channel", "43"), ("update_channel", "42")] {
                    assert_eq!(
                        call_tool(
                            &server,
                            tool,
                            json!({"id":id,"require_mention":require_mention,"allow_from":["222"]}),
                        )
                        .await
                        .unwrap_err(),
                        "invalid require_mention: expected a boolean",
                        "{tool} {require_mention}"
                    );
                    assert_eq!(
                        std::fs::read_to_string(&config_path).unwrap(),
                        saved,
                        "{tool} {require_mention}"
                    );
                }
            }
        });
    }

    #[tokio::test]
    async fn introspection_contract_registered_member_uses_reloaded_configuration() {
        let _configuration = crate::config::config_cache_guard_async().await;
        let member = json!({
            "user":{"id":"91","username":"returned"}, "nick":null,
            "roles":[], "joined_at":"2026-07-10T12:30:00Z",
            "deaf":false,"mute":false,"flags":0
        });
        let (ctx, requests) = crate::discord::introspection_wire::tests::fixture(vec![
            ("200 OK", member.clone()),
            ("200 OK", member),
        ])
        .await;
        let (_dir, server) = presence_test_server_with_http(ctx.http).await;
        for (timezone, expected) in [
            ("America/Chicago", "2026-07-10T07:30:00-05:00"),
            ("Asia/Tokyo", "2026-07-10T21:30:00+09:00"),
        ] {
            std::fs::write(
                server.state_dir().join("config.toml"),
                format!("timezone = \"{timezone}\"\n"),
            )
            .unwrap();
            assert!(
                crate::config::reload_config(server.state_dir())
                    .await
                    .1
                    .is_none()
            );
            let response = call_tool(
                &server,
                "get_member",
                json!({"guild_id":"7","user_id":"80"}),
            )
            .await
            .unwrap();
            let value: Value =
                serde_json::from_str(response["content"][0]["text"].as_str().unwrap()).unwrap();
            assert_eq!(
                value,
                json!({"user_id":"91","username":"returned","nick":null,"roles":[],"joined_at":expected})
            );
        }
        assert_eq!(
            requests.await.unwrap(),
            ["GET /api/v10/guilds/7/members/80 HTTP/1.1"; 2]
        );
    }

    #[tokio::test]
    async fn introspection_contract_dispatch_parsing_and_http_envelopes() {
        let (ctx, requests) = crate::discord::introspection_wire::tests::fixture(vec![
            ("200 OK", json!([])),
            ("200 OK", json!([])),
            ("200 OK", json!({"id":"91","guild_id":"7","type":0,"name":"returned-channel"})),
            ("200 OK", json!({"id":"92","username":"returned-user","discriminator":"7","bot":true})),
            ("200 OK", json!({"user":{"id":"93","username":"returned-member"},"nick":null,"roles":["9","2"],"joined_at":null,"deaf":false,"mute":false,"flags":0})),
            ("200 OK", json!([])),
            ("200 OK", json!([])),
            ("403 Forbidden", json!({"code":50013,"message":"Missing Permissions"})),
        ]).await;
        let (_dir, server) = presence_test_server_with_http(ctx.http).await;
        for (tool, args, expected) in [
            ("list_channels", json!({}), "missing guild_id"),
            (
                "list_roles",
                json!({"guild_id":null}),
                "invalid guild_id: expected a numeric or string ID",
            ),
            (
                "list_emojis",
                json!({"guild_id":0}),
                "invalid guild_id: must be a nonzero Discord snowflake",
            ),
            (
                "get_channel",
                json!({"channel_id":"bad"}),
                "invalid channel_id: not a valid u64",
            ),
            (
                "get_channel",
                json!({"channel_id":-1}),
                "invalid channel_id: expected a numeric or string ID",
            ),
            (
                "get_user",
                json!({"user_id":1.5}),
                "invalid user_id: expected a numeric or string ID",
            ),
            (
                "get_user",
                json!({"user_id":[]}),
                "invalid user_id: expected a numeric or string ID",
            ),
            (
                "get_user",
                json!({"user_id":{}}),
                "invalid user_id: expected a numeric or string ID",
            ),
            (
                "get_user",
                json!({"user_id":true}),
                "invalid user_id: expected a numeric or string ID",
            ),
            (
                "get_member",
                json!({"guild_id":0,"user_id":"bad"}),
                "invalid guild_id: must be a nonzero Discord snowflake",
            ),
            ("get_member", json!({"guild_id":7}), "missing user_id"),
            (
                "get_member",
                json!({"guild_id":7,"user_id":"bad"}),
                "invalid user_id: not a valid u64",
            ),
        ] {
            assert_eq!(call_tool(&server, tool, args).await.unwrap_err(), expected);
        }
        // Refused before any request, as the request list below shows.
        for (tool, args) in [
            ("list_guilds", json!({"guild_id":false,"ignored":[1,2]})),
            ("list_channels", json!({"guild_id":7,"ignored":true})),
        ] {
            let error = call_tool(&server, tool, args).await.unwrap_err();
            assert!(error.contains("`ignored`"), "{tool}: {error}");
        }
        for (tool, args, expected) in [
            (
                "list_guilds",
                json!({}),
                json!({"content":[{"type":"text","text":"{\"guilds\":[]}"}]}),
            ),
            (
                "list_channels",
                json!({"guild_id":7}),
                json!({"content":[{"type":"text","text":"{\"channels\":[]}"}]}),
            ),
            (
                "get_channel",
                json!({"channel_id":"42"}),
                json!({"content":[{"type":"text","text":"{\"guild_id\":\"7\",\"id\":\"91\",\"kind\":\"guild\",\"name\":\"returned-channel\",\"permission_overwrites\":[]}"}]}),
            ),
            (
                "get_user",
                json!({"user_id":"+80"}),
                json!({"content":[{"type":"text","text":"{\"bot\":true,\"discriminator\":\"7\",\"id\":\"92\",\"name\":\"returned-user\"}"}]}),
            ),
            (
                "get_member",
                json!({"guild_id":"+7","user_id":80}),
                json!({"content":[{"type":"text","text":"{\"joined_at\":null,\"nick\":null,\"roles\":[\"9\",\"2\"],\"user_id\":\"93\",\"username\":\"returned-member\"}"}]}),
            ),
            (
                "list_roles",
                json!({"guild_id":"7"}),
                json!({"content":[{"type":"text","text":"{\"roles\":[]}"}]}),
            ),
            (
                "list_emojis",
                json!({"guild_id":7}),
                json!({"content":[{"type":"text","text":"{\"emojis\":[]}"}]}),
            ),
            (
                "get_user",
                json!({"user_id":80}),
                json!({"content":[{"type":"text","text":"{\"error\":\"Missing Permissions\"}"}],"isError":true}),
            ),
        ] {
            assert_eq!(call_tool(&server, tool, args).await.unwrap(), expected);
        }
        assert_eq!(
            requests.await.unwrap(),
            [
                "GET /api/v10/users/@me/guilds? HTTP/1.1",
                "GET /api/v10/guilds/7/channels HTTP/1.1",
                "GET /api/v10/channels/42 HTTP/1.1",
                "GET /api/v10/users/80 HTTP/1.1",
                "GET /api/v10/guilds/7/members/80 HTTP/1.1",
                "GET /api/v10/guilds/7/roles HTTP/1.1",
                "GET /api/v10/guilds/7/emojis HTTP/1.1",
                "GET /api/v10/users/80 HTTP/1.1",
            ]
        );
    }
    #[tokio::test]
    async fn search_contract_dispatch_guild_then_arguments_and_tool_errors() {
        let (_dir, server) = presence_test_server().await;
        for (args, expected) in [
            (json!({"limit":0}), "missing guild_id"),
            (
                json!({"guild_id":0,"limit":0}),
                "invalid guild_id: must be a nonzero Discord snowflake",
            ),
            (
                json!({"guild_id":"bad","has":null}),
                "invalid guild_id: not a valid u64",
            ),
            (
                json!({"guild_id":"7","limit":0}),
                "invalid search params: search limit must be 1..=25, got 0",
            ),
            (
                json!({"guild_id":"7","before":"bad","after":"also-bad"}),
                "invalid search params: expected snowflake ID or YYYY-MM-DD, got 'also-bad'",
            ),
            (
                json!({"guild_id":"7","has":null}),
                "invalid search params: invalid type: null, expected a sequence",
            ),
        ] {
            assert_eq!(
                call_tool(&server, "search_messages", args)
                    .await
                    .unwrap_err(),
                expected
            );
        }
        for args in [
            json!({"guild_id":7}),
            json!({"guild_id":"7","sort_by":"timestamp","sort_order":"desc","author_id":null}),
        ] {
            assert_eq!(
                call_tool(&server, "search_messages", args).await.unwrap(),
                json!({
                    "content":[{"type":"text","text":"{\"error\":\"at least one search filter is required (content, author_id, mentions, has, before, after, or channel_id)\"}"}],
                    "isError":true
                })
            );
        }
        assert_eq!(
            call_tool(
                &server,
                "search_messages",
                json!({
                    "guild_id":"7","before":"2014-01-01","after":"2013-01-01"
                })
            )
            .await
            .unwrap(),
            json!({
                "content":[{"type":"text","text":"{\"error\":\"invalid date '2014-01-01: date is before Discord epoch (2015-01-01)': expected YYYY-MM-DD\"}"}],
                "isError":true
            })
        );
    }

    #[tokio::test]
    async fn management_contract_dispatch_parse_order_and_error_envelopes() {
        let (_dir, server) = presence_test_server().await;
        // Known not to be a thread, so its refusal needs no lookup.
        server.state().write().await.record_thread_parent(42, None);
        for tool in [
            "pin_message",
            "unpin_message",
            "delete_message",
            "create_thread",
        ] {
            for (args, expected) in [
                (json!({}), "missing channel_id"),
                (
                    json!({"channel_id":0,"message_id":"bad"}),
                    "invalid channel_id: must be a nonzero Discord snowflake",
                ),
                (
                    json!({"channel_id":"bad","message_id":0}),
                    "invalid channel_id: not a valid u64",
                ),
                (
                    json!({"channel_id":42,"message_id":0}),
                    "invalid message_id: must be a nonzero Discord snowflake",
                ),
                (
                    json!({"channel_id":"42","message_id":"bad"}),
                    "invalid message_id: not a valid u64",
                ),
            ] {
                assert_eq!(call_tool(&server, tool, args).await.unwrap_err(), expected);
            }
            let mut args = json!({"channel_id":42,"message_id":"9001"});
            if tool == "create_thread" {
                args["name"] = json!("");
            }
            let mut extra = args.clone();
            extra["extra"] = json!(true);
            let error = call_tool(&server, tool, extra).await.unwrap_err();
            assert!(
                error.contains("unknown argument `extra`"),
                "{tool}: {error}"
            );
            assert_eq!(
                call_tool(&server, tool, args).await.unwrap(),
                json!({
                    "content":[{"type":"text","text":"{\"error\":\"channel not in allowlist\"}"}], "isError":true
                })
            );
        }
        for tool in ["pin_message", "unpin_message", "delete_message"] {
            assert_eq!(
                call_tool(&server, tool, json!({"channel_id":42}))
                    .await
                    .unwrap_err(),
                "missing message_id"
            );
        }
        for message in [
            Value::Null,
            json!(""),
            json!(false),
            json!(-1),
            json!(1.5),
            json!([]),
            json!({}),
        ] {
            let args = json!({"channel_id":"42","message_id":message});
            assert_eq!(parse_optional_id(&args, "message_id").unwrap(), None);
            assert_eq!(
                call_tool(&server, "create_thread", args.clone())
                    .await
                    .unwrap_err(),
                "missing name"
            );
            let mut args = args;
            args["name"] = json!("");
            assert_eq!(
                call_tool(&server, "create_thread", args).await.unwrap(),
                json!({
                    "content":[{"type":"text","text":"{\"error\":\"channel not in allowlist\"}"}], "isError":true
                })
            );
        }
        assert_eq!(
            call_tool(
                &server,
                "create_thread",
                json!({"channel_id":"42","name":"","content":""}),
            )
            .await
            .unwrap(),
            json!({
                "content":[{"type":"text","text":"{\"error\":\"channel not in allowlist\"}"}], "isError":true
            }),
            "an empty content counts as none"
        );
        for tool in ["reply", "send_dm"] {
            let error = call_tool(&server, tool, json!({"extra":true}))
                .await
                .unwrap_err();
            assert!(
                error.contains("unknown argument `extra`") && !error.contains("_handles"),
                "{tool}: {error}"
            );
        }
        for (extra, expected) in [
            (json!({"content":7}), "content must be a string"),
            (
                json!({"content":"text","applied_tags":"bug"}),
                "applied_tags must be an array",
            ),
            (
                json!({"applied_tags":["bug"]}),
                "applied_tags needs content",
            ),
            (
                json!({"content":"text","message_id":"9001"}),
                "combined with message_id",
            ),
        ] {
            let mut args = json!({"channel_id":"42","name":"post"});
            args.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            let error = call_tool(&server, "create_thread", args).await.unwrap_err();
            assert!(error.contains(expected), "{error}");
        }
        for args in [
            json!({"channel_id":42}),
            json!({"channel_id":42,"name":7}),
            json!({"channel_id":42,"message_id":9001}),
        ] {
            assert_eq!(
                call_tool(&server, "create_thread", args).await.unwrap_err(),
                "missing name"
            );
        }
    }
    /// Each channel's ID and `allow_from` as `config.toml` holds them.
    fn saved_channels(server: &DioneServer) -> Vec<(String, Vec<String>)> {
        let saved =
            std::fs::read_to_string(server.state_dir().join("config.toml")).unwrap_or_default();
        toml::from_str::<crate::config::Config>(&saved)
            .unwrap()
            .channels
            .into_iter()
            .map(|channel| (channel.id, channel.allow_from))
            .collect()
    }

    #[test]
    fn channel_tools_refuse_a_malformed_allow_from_and_save_nothing() {
        scenario(|| async {
            let (_dir, server) = presence_test_server().await;
            call_tool(
                &server,
                "add_channel",
                json!({"id":"42","allow_from":["111"]}),
            )
            .await
            .unwrap();
            let restricted = [("42".to_owned(), vec!["111".to_owned()])];
            assert_eq!(saved_channels(&server), restricted);
            for allow_from in [
                json!([123]),
                json!(["123", 4]),
                json!([null]),
                json!("123"),
                json!(123),
                json!({"123":true}),
                json!(false),
            ] {
                for (tool, id) in [("add_channel", "43"), ("update_channel", "42")] {
                    let error = call_tool(
                        &server,
                        tool,
                        json!({"id":id,"require_mention":true,"allow_from":allow_from}),
                    )
                    .await
                    .unwrap_err();
                    assert!(
                        error.starts_with("invalid allow_from: "),
                        "{tool} {allow_from}: {error}"
                    );
                    assert_eq!(saved_channels(&server), restricted, "{tool} {allow_from}");
                }
            }
            // A string that is no user ID refuses the list too, with the ID check's own error.
            for (tool, id) in [("add_channel", "43"), ("update_channel", "42")] {
                let error = call_tool(
                    &server,
                    tool,
                    json!({"id":id,"require_mention":true,"allow_from":["123","abc"]}),
                )
                .await
                .unwrap_err();
                assert!(error.starts_with("invalid Discord ID: "), "{tool}: {error}");
                assert_eq!(saved_channels(&server), restricted, "{tool}");
            }
        });
    }

    #[test]
    fn update_channel_opens_to_everyone_only_on_an_explicit_empty_allow_from() {
        scenario(|| async {
            let (_dir, server) = presence_test_server().await;
            for (tool, args, expected) in [
                (
                    "add_channel",
                    json!({"id":"42","allow_from":["111","222"]}),
                    vec!["111".to_owned(), "222".to_owned()],
                ),
                (
                    "update_channel",
                    json!({"id":"42","require_mention":false}),
                    vec!["111".to_owned(), "222".to_owned()],
                ),
                (
                    "update_channel",
                    json!({"id":"42","require_mention":false,"allow_from":null}),
                    vec!["111".to_owned(), "222".to_owned()],
                ),
                (
                    "update_channel",
                    json!({"id":"42","allow_from":[]}),
                    Vec::new(),
                ),
            ] {
                let response = call_tool(&server, tool, args).await.unwrap();
                assert!(response.get("isError").is_none(), "{response}");
                assert_eq!(
                    saved_channels(&server),
                    [("42".to_owned(), expected)],
                    "{response}"
                );
            }
        });
    }

    #[test]
    fn channel_tools_accept_a_numeric_id_and_name_a_bad_one() {
        scenario(|| async {
            let (_dir, server) = presence_test_server().await;
            for (tool, args, expected) in [
                (
                    "add_channel",
                    json!({"id":42}),
                    vec![("42".to_owned(), Vec::new())],
                ),
                (
                    "update_channel",
                    json!({"id":42,"allow_from":["111"]}),
                    vec![("42".to_owned(), vec!["111".to_owned()])],
                ),
                ("remove_channel", json!({"id":42}), Vec::new()),
            ] {
                let response = call_tool(&server, tool, args).await.unwrap();
                assert!(response.get("isError").is_none(), "{tool}: {response}");
                let receipt: Value =
                    serde_json::from_str(response["content"][0]["text"].as_str().unwrap()).unwrap();
                assert_eq!(receipt["id"], "42", "{tool}");
                assert_eq!(saved_channels(&server), expected, "{tool}");
            }
            for tool in ["add_channel", "update_channel", "remove_channel"] {
                for (args, error) in [
                    (json!({}), "missing id"),
                    (
                        json!({"id":false}),
                        "invalid id: expected a numeric or string ID",
                    ),
                    (
                        json!({"id":0}),
                        "invalid id: must be a nonzero Discord snowflake",
                    ),
                ] {
                    assert_eq!(call_tool(&server, tool, args).await.unwrap_err(), error);
                }
            }
        });
    }

    async fn presence_test_server() -> (tempfile::TempDir, DioneServer) {
        presence_test_server_with_http(std::sync::Arc::new(serenity::http::Http::new("fake"))).await
    }
    async fn presence_test_server_with_http(
        http: std::sync::Arc<serenity::http::Http>,
    ) -> (tempfile::TempDir, DioneServer) {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let state_dir =
            camino::Utf8PathBuf::from_path_buf(dir.path().to_path_buf()).expect("utf-8 path");
        let server = DioneServer::new(
            crate::state::new_state(),
            std::sync::Arc::new(tokio::sync::Mutex::new(crate::queue::AccessQueue::load(
                &state_dir,
            ))),
            http,
            state_dir.clone(),
            crate::tracing_channel::TraceLevelController::noop(),
            crate::harness::HarnessConnection::claude(),
            std::sync::Arc::new(crate::no_rly::consent::ConsentGate::new(&state_dir)),
            std::sync::Arc::new(crate::ingress_ledger::IngressLedger::new()),
            crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            ),
            None,
        )
        .await
        .expect("Discord reply registration");
        (dir, server)
    }

    fn assert_presence_tool_result(response: Value, expected: Value, is_error: bool) {
        let expected = if is_error {
            json!({
                "content": [{"type": "text", "text": expected.to_string()}],
                "isError": true
            })
        } else {
            json!({"content": [{"type": "text", "text": expected.to_string()}]})
        };
        assert_eq!(response, expected);
    }

    #[tokio::test]
    async fn presence_wire_defaults_and_activity_text() {
        let (_dir, server) = presence_test_server().await;
        let (_, presence) = crate::discord::presence::wire_shared_presence();
        let server = server.with_presence(presence);
        assert_presence_tool_result(
            call_tool(&server, "get_presence", json!({})).await.unwrap(),
            json!({
                "set_this_process": false,
                "sink_installed": false,
                "note": "no presence has been requested since this process started; Discord is showing the gateway default. sink_installed reports whether a shard messenger has been installed since the last gateway ready — disconnects are not tracked"
            }),
            false,
        );

        for (args, status, kind, name) in [
            (json!({}), "online", Value::Null, Value::Null),
            (
                json!({"online_status": null, "activity_type": null, "activity_name": null}),
                "online",
                Value::Null,
                Value::Null,
            ),
            (
                json!({"online_status": 17, "activity_type": false, "activity_name": []}),
                "online",
                Value::Null,
                Value::Null,
            ),
            (
                json!({"activity_name": "ignored"}),
                "online",
                Value::Null,
                Value::Null,
            ),
            (
                json!({"online_status": "idle", "activity_type": "playing", "activity_name": ""}),
                "idle",
                json!("playing"),
                json!(""),
            ),
            (
                json!({"online_status": "dnd", "activity_type": "custom", "activity_name": "human text"}),
                "dnd",
                json!("custom"),
                json!("human text"),
            ),
            (
                json!({"online_status": "invisible", "activity_type": "watching", "activity_name": "  "}),
                "invisible",
                json!("watching"),
                json!("  "),
            ),
            (
                json!({"activity_type": "listening", "activity_name": "music"}),
                "online",
                json!("listening"),
                json!("music"),
            ),
            (
                json!({"activity_type": "competing", "activity_name": "chess"}),
                "online",
                json!("competing"),
                json!("chess"),
            ),
        ] {
            let before = chrono::Utc::now();
            assert_presence_tool_result(
                call_tool(&server, "set_presence", args).await.unwrap(),
                json!({"ok": true, "status": "applied"}),
                false,
            );
            let after = chrono::Utc::now();
            let mut response = call_tool(&server, "get_presence", json!({})).await.unwrap();
            let mut payload: Value =
                serde_json::from_str(response["content"][0]["text"].as_str().unwrap()).unwrap();
            let timestamp =
                chrono::DateTime::parse_from_rfc3339(payload["set_at"].as_str().unwrap())
                    .unwrap()
                    .with_timezone(&chrono::Utc);
            assert!(timestamp >= before && timestamp <= after);
            payload["set_at"] = json!("2026-10-10T00:00:00+00:00");
            response["content"][0]["text"] = json!(payload.to_string());
            assert_presence_tool_result(
                response,
                json!({
                    "set_this_process": true,
                    "online_status": status,
                    "activity_type": kind,
                    "activity_name": name,
                    "set_at": "2026-10-10T00:00:00+00:00",
                    "sink_installed": false,
                    "source": "last requested presence (replayed on reconnect), not a Discord read-back; sink_installed is not a live connection probe"
                }),
                false,
            );
        }
    }

    #[tokio::test]
    async fn presence_wire_validation_precedes_capability_and_preserves_state() {
        let (_dir, unavailable) = presence_test_server().await;
        let (_direct_dir, direct) = presence_test_server().await;
        let (_, presence) = crate::discord::presence::wire_shared_presence();
        let direct = direct.with_presence(presence);
        call_tool(&direct, "set_presence", json!({"online_status": "idle"}))
            .await
            .unwrap();
        let original = call_tool(&direct, "get_presence", json!({})).await.unwrap();
        for server in [&unavailable, &direct] {
            for (args, error) in [
                (
                    json!({"online_status": "bad", "activity_type": "bad"}),
                    "invalid online_status: bad; must be one of: online, idle, dnd, invisible",
                ),
                (
                    json!({"activity_type": "bad"}),
                    "invalid activity_type: bad; must be one of: playing, watching, listening, competing, custom",
                ),
                (
                    json!({"activity_type": "custom"}),
                    "activity_name is required when activity_type is set",
                ),
                (
                    json!({"activity_type": "custom", "activity_name": null}),
                    "activity_name is required when activity_type is set",
                ),
                (
                    json!({"activity_type": "custom", "activity_name": 7}),
                    "activity_name is required when activity_type is set",
                ),
            ] {
                assert_presence_tool_result(
                    call_tool(server, "set_presence", args)
                        .await
                        .expect("validation is a tool error"),
                    json!({"error": error}),
                    true,
                );
            }
        }
        assert_eq!(
            call_tool(&direct, "get_presence", json!({})).await.unwrap(),
            original
        );
        assert_presence_tool_result(
            call_tool(&unavailable, "set_presence", json!({}))
                .await
                .unwrap(),
            json!({"error": "presence updates require the discord gateway command channel"}),
            true,
        );
        assert_presence_tool_result(
            call_tool(&unavailable, "get_presence", json!({}))
                .await
                .unwrap(),
            json!({"error": "presence state is not wired on this transport"}),
            true,
        );
    }

    #[tokio::test]
    async fn presence_round_trip_crosses_dispatch_and_composition() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let state_dir =
            camino::Utf8PathBuf::from_path_buf(dir.path().to_path_buf()).expect("utf-8 path");
        let (gateway_handle, server_presence) = crate::discord::presence::wire_shared_presence();
        let crate::discord::presence::PresenceCapability::Direct(server_handle) = &server_presence
        else {
            panic!("assembly wires the direct MCP handle");
        };
        assert!(gateway_handle.is_same_authority(server_handle));
        let server = DioneServer::new(
            crate::state::new_state(),
            std::sync::Arc::new(tokio::sync::Mutex::new(crate::queue::AccessQueue::load(
                &state_dir,
            ))),
            std::sync::Arc::new(serenity::http::Http::new("fake")),
            state_dir.clone(),
            crate::tracing_channel::TraceLevelController::noop(),
            crate::harness::HarnessConnection::claude(),
            std::sync::Arc::new(crate::no_rly::consent::ConsentGate::new(&state_dir)),
            std::sync::Arc::new(crate::ingress_ledger::IngressLedger::new()),
            crate::core::ModuleInstanceId::new(
                crate::core::ProviderId::new("discord").unwrap(),
                crate::core::ModuleSlotId::new("primary").unwrap(),
            ),
            None,
        )
        .await
        .expect("Discord reply registration")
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

        let observed = gateway_handle.snapshot().await;
        assert_eq!(
            observed.desired().map(|d| d.request().status()),
            Some(crate::discord::presence::OnlineStatus::Dnd)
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
        assert_eq!(
            parse_hook_overrides(&serde_json::json!({ "no_rly_hooks": "tier-1" }))
                .unwrap_err()
                .to_string(),
            "no_rly_hooks must be an array of hook-name strings"
        );
        assert_eq!(
            parse_hook_overrides(&serde_json::json!({ "no_rly_hooks": [1] }))
                .unwrap_err()
                .to_string(),
            "no_rly_hooks must contain only strings"
        );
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
                prop_assert_eq!(result.unwrap().get(), id);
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
                prop_assert_eq!(result.unwrap().map(|s| s.get()), Some(id));
            }
        }

        /// Absent key yields Ok(None); empty string also yields Ok(None).
        #[test]
        fn parse_optional_id_absent_yields_none(_id in id_strategy()) {
            // Completely absent key
            let args_absent = json!({});
            prop_assert_eq!(parse_optional_id(&args_absent, "id").unwrap(), None);
            // Empty string
            let args_empty = json!({ "id": "" });
            prop_assert_eq!(parse_optional_id(&args_empty, "id").unwrap(), None);
        }
    }
}

#[cfg(test)]
mod embed_control_tests {
    use super::*;
    #[test]
    fn suppress_embeds_requires_boolean_when_present() {
        assert_eq!(
            parse_optional_bool(&json!({}), "suppress_embeds").unwrap(),
            None
        );
        for value in [true, false] {
            assert_eq!(
                parse_optional_bool(&json!({"suppress_embeds": value}), "suppress_embeds").unwrap(),
                Some(value)
            );
        }
        for value in [Value::Null, json!("true"), json!(1), json!([]), json!({})] {
            assert!(
                parse_optional_bool(&json!({"suppress_embeds": value}), "suppress_embeds").is_err()
            );
        }
    }
}
